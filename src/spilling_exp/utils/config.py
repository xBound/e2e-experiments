"""Validate this experiment's TOML and resolve benchmark input paths."""

import argparse
from global_utils.xbound_grid import xbound_argument_grid
import math
import os
from pathlib import Path
import re
import socket
import tomllib

from global_utils.global_paths import GlobalPaths
from global_utils.database_variants import database_name, database_scale, dataset_mode, is_variant, positive_count, require_variant_estimates, with_feather_args
from types import SimpleNamespace


def memory_bytes(value):
    pattern = r'\s*(\d+(?:\.\d+)?)\s*(B|[KMGT]I?B)\s*'
    match = re.fullmatch(pattern, value, re.I) if isinstance(value, str) else None
    if not match:
        raise ValueError(f'Invalid memory size: {value!r}; use e.g. 256MiB.')
    number, unit = match.groups()
    unit = unit.upper()
    size = float(number) * (1024 if 'I' in unit else 1000) ** 'BKMGT'.index(unit[0])
    if not math.isfinite(size) or size < 1:
        raise ValueError('Memory sizes must be finite and positive.')
    return int(size)


def reference_memory_bytes(value):
    """Resolve a percentage of total physical RAM, independent of free memory."""
    match = re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*%\s*', value) if isinstance(value, str) else None
    if not match:
        raise ValueError('reference_memory must be a percentage of physical RAM, e.g. "80%".')
    percent = float(match.group(1))
    if not math.isfinite(percent) or not 0 < percent <= 100:
        raise ValueError('reference_memory percentage must be greater than 0 and at most 100.')
    try:
        pages, page_size = os.sysconf('SC_PHYS_PAGES'), os.sysconf('SC_PAGE_SIZE')
        if pages <= 0 or page_size <= 0:
            raise ValueError('Nonpositive physical RAM size')
    except (AttributeError, OSError, ValueError) as exc:
        raise ValueError(f'Cannot determine total physical RAM: {exc}') from exc
    size = int(pages * page_size * (percent / 100))
    if size < 1:
        raise ValueError('reference_memory resolves to less than one byte.')
    return size


def validate_mode(mode):
    if mode not in ('base', 'feather'):
        raise ValueError('mode must be "base" or "feather".')
    return mode


def reference_hostname(host=None):
    """Use the machine hostname by default; keep host selectors inside one directory."""
    host = socket.gethostname() if host is None else host
    if (not isinstance(host, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*', host)):
        raise ValueError('host must be a hostname without path separators.')
    return host


def require_current_hostname(host):
    """Require an explicit execution host matching the current machine."""
    if host is None:
        raise ValueError('--host is required; supply this machine\'s hostname.')
    host = reference_hostname(host)
    current_host = reference_hostname()
    if host != current_host:
        raise ValueError(f'--host {host!r} does not match this machine\'s hostname {current_host!r}. '
                         f'Use --host {current_host!r} to run on this machine.')
    return host


def select_database(workload, name=None, feather=None):
    """Apply feather selection to the configured physical database, retaining scale."""
    if name is not None:
        if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', name):
            raise ValueError('database_name must contain only letters, digits, _ or -.')
    if feather is not None:
        feather = positive_count(feather)
        if name is not None:
            suffix = f'_feather{feather}'
            if re.search(r'_feather[1-9][0-9]*$', name) and not name.endswith(suffix):
                raise ValueError('database_name and feather select different feather databases.')
            if not name.endswith(suffix):
                name += suffix
    return SimpleNamespace(benchmark_name=Path(workload).stem.split('-')[0],
                           database_name=name, feather=feather)


def results_directory(workload, mode='base', host=None, *, feather=None, database=None):
    output = (GlobalPaths.PROJ_ROOT_DIR / 'results/spilling'
              / Path(workload).stem / reference_hostname(host))
    selected = select_database(workload, database, feather)
    if is_variant(selected):
        output /= database_name(selected)
        if feather is not None or dataset_mode(selected) == 'feather':
            return output
    return output / 'feather' if validate_mode(mode) == 'feather' else output


def subplan_workload_path(workload, host, *, database=None, feather=None):
    workload = Path(workload)
    selected = select_database(workload, database, feather)
    suffix = f'_database={database_name(selected)}' if is_variant(selected) else ''
    return workload.with_name(f'{selected.benchmark_name}-build_subplans_host={reference_hostname(host)}{suffix}.jsonl')



def read_config(path, references_only=False, mode=None, *, require_estimates=True, feather=None,
                xbound_index=None):
    path = Path(path).resolve(strict=True)
    with path.open('rb') as source:
        config = tomllib.load(source)
    required = {'workload', 'reference_memory', 'timeout'}
    optional = {'threads', 'memory_overhead', 'minimum_memory', 'limit', 'disabled_optimizers',
                'xbound_estimates', 'xbound_args', 'policies', 'mode', 'feather', 'database_name',
                'repeats'}
    if not references_only:
        required.add('policies')
    missing, unknown = required - config.keys(), config.keys() - required - optional
    if missing or unknown:
        raise ValueError(f'Config fields: missing={sorted(missing)}, unknown={sorted(unknown)}')
    args = argparse.Namespace(threads=1, memory_overhead=0.0, minimum_memory='1B', limit=None, policies=[],
                              disabled_optimizers=['join_filter_pushdown', 'statistics_propagation'],
                              xbound_estimates=None, xbound_args=None, mode='base', feather=None,
                              database_name=None, repeats=2)
    vars(args).update(config)
    args.mode = validate_mode(args.mode if mode is None else mode)
    args.config_path = path
    if not isinstance(args.workload, str) or not args.workload.strip():
        raise ValueError('workload must be a nonempty name or path.')
    args.workload_name = args.workload
    args.feather = args.feather if feather is None else feather
    if args.feather is not None:
        args.feather = positive_count(args.feather)
    explicit_database = args.database_name
    selected = select_database(args.workload, explicit_database, args.feather)
    args.database_name = database_name(selected)
    args.dataset = dataset_mode(selected)
    args.scale = database_scale(selected)
    args.is_variant = is_variant(selected)
    if type(args.threads) is not int or args.threads != 1:
        raise ValueError('The initial spilling experiment requires threads = 1.')
    if args.limit is not None and (type(args.limit) is not int or args.limit <= 0):
        raise ValueError('limit must be a positive integer.')
    for name in ('timeout', 'memory_overhead'):
        value = getattr(args, name)
        if (type(value) not in (int, float) or not math.isfinite(value)
                or (value <= 0 if name == 'timeout' else value < 0)):
            raise ValueError(f'{name} must be finite and {"positive" if name == "timeout" else "nonnegative"}.')
    args.reference_memory = reference_memory_bytes(args.reference_memory)
    args.minimum_memory = memory_bytes(args.minimum_memory)
    if type(args.repeats) is not int or args.repeats < 1:
        raise ValueError('repeats must be a positive integer.')
    if (not isinstance(args.disabled_optimizers, list)
            or any(not isinstance(name, str) or not name.strip() for name in args.disabled_optimizers)):
        raise ValueError('disabled_optimizers must be an array of nonempty optimizer names.')
    args.disabled_optimizers = sorted(set(name.strip() for name in args.disabled_optimizers))
    if references_only:
        # Reference collection does not load bounds or depend on replay policy selection.
        args.policies, args.xbound_estimates = [], None
        return args
    args.xbound_grid = xbound_argument_grid(args.xbound_args)
    if xbound_index is None:
        if len(args.xbound_grid) > 1:
            raise ValueError('xbound_args defines a grid; use run.sh to run all combinations '
                             'automatically.')
        xbound_index = 0
    if (type(xbound_index) is not int or xbound_index < 0
            or xbound_index >= max(1, len(args.xbound_grid))):
        raise ValueError('xbound_index is outside the configured argument grid.')
    args.xbound_index = xbound_index
    args.xbound_args = args.xbound_grid[xbound_index] if args.xbound_grid else None
    if len(args.xbound_grid) > 1 and '{xbound_suffix}' not in str(args.xbound_estimates):
        raise ValueError('A grid requires {xbound_suffix} in xbound_estimates to keep outputs distinct.')
    args.xbound_args = with_feather_args(args.xbound_args, args.feather)
    if args.xbound_args is not None and (explicit_database is not None or '--database-name' in args.xbound_args):
        args.xbound_args = list(args.xbound_args)
        if '--database-name' in args.xbound_args:
            index = args.xbound_args.index('--database-name')
            if index + 1 == len(args.xbound_args) or args.xbound_args[index + 1] != args.database_name:
                raise ValueError('xbound_args --database-name must match database_name.')
        else:
            args.xbound_args.extend(['--database-name', args.database_name])
    if (not isinstance(args.policies, list) or not args.policies
            or any(not isinstance(policy, str) for policy in args.policies)
            or len(args.policies) != len(set(args.policies))
            or set(args.policies) - {'estimated', 'actual', 'clipped'}):
        raise ValueError('policies must contain estimated, actual and/or clipped, without duplicates.')
    if 'clipped' in args.policies and not args.xbound_estimates:
        raise ValueError('The clipped policy requires xbound_estimates.')
    if args.mode == 'feather' and args.feather is None and 'clipped' in args.policies:
        raise ValueError('Feather mode supports estimated and actual policies. Base-database xBound '
                         'lower bounds are invalid after filtering; remove clipped from policies.')
    if args.xbound_estimates is not None:
        if not isinstance(args.xbound_estimates, str) or not args.xbound_estimates.strip():
            raise ValueError('xbound_estimates must be a nonempty file path.')
        estimates = (args.xbound_estimates.replace('{hostname}', reference_hostname())
                     .replace('{database}', args.database_name).replace('{dataset}', args.dataset)
                     .replace('{scale}', args.scale))
        if '{xbound_suffix}' in estimates:
            if not args.xbound_args:
                raise ValueError('{xbound_suffix} requires xbound_args.')
            from global_utils.bound_parameters import parameter_suffix
            try:
                estimates = estimates.replace('{xbound_suffix}', parameter_suffix(args.xbound_args))
            except SystemExit as exc:
                raise ValueError('Invalid xbound_args for the estimates filename.') from exc
        args.xbound_estimates = (GlobalPaths.PROJ_ROOT_DIR / Path(estimates).expanduser()).resolve()
        if args.is_variant:
            require_variant_estimates(args.xbound_estimates, args.database_name)
        if require_estimates and not args.xbound_estimates.is_file():
            raise ValueError(f'xbound_estimates file not found: {args.xbound_estimates}')
    return args


def resolve_workload_path(workload_name):
    name = Path(workload_name)
    path = GlobalPaths.PROJ_ROOT_DIR / name
    if path.is_file() or name.suffix or len(name.parts) > 1:
        return path.resolve(strict=True)
    return (GlobalPaths.WORKLOADS_DIR / name.stem.split('-')[0] / f'{name.stem}.jsonl').resolve(strict=True)


def resolve_database_path(global_config):
    """Use the base database, without benchmark-specific xBound tables."""
    path = Path(global_config.get_base_database_path())
    if not path.is_absolute():
        path = GlobalPaths.PROJ_ROOT_DIR / '.' / path
    path = path.resolve(strict=True)
    if not path.is_file():
        raise ValueError(f'database is not a file: {path}')
    return path
