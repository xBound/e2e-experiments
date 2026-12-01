"""Small TOML configurations; paths are relative to the repository root."""

from pathlib import Path
import os
import re
import socket
import tomllib

import duckdb

from build_probe_exp.utils.plans import MODES

from global_utils.xbound_grid import xbound_argument_grid

from global_utils.cross_join import ROOT, workload_path
from global_utils.global_config import GlobalConfig
from global_utils.database_variants import database_name, database_scale, dataset_mode, is_variant, positive_count, require_variant_estimates, with_feather_args


def available_threads():
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return os.cpu_count() or 1


def resolve(value):
    path = Path(str(value).replace('{hostname}', socket.gethostname())).expanduser()
    return path if path.is_absolute() else ROOT / path


def read_config(path, *, require_estimates=True, feather=None, xbound_index=None):
    with Path(path).open('rb') as source:
        config = tomllib.load(source)
    allowed = {'workload', 'database', 'database_name', 'threads', 'modes', 'warmups', 'repetitions',
               'timeout', 'subexpressions', 'xbound_estimates', 'output', 'limit', 'xbound_args', 'feather', 'engine'}
    if unknown := config.keys() - allowed:
        raise ValueError(f'Unknown config fields: {sorted(unknown)}')
    if config.get('engine', 'duckdb') != 'duckdb':
        raise ValueError('This backend requires a DuckDB configuration.')
    feather = feather if feather is not None else config.get('feather')
    config['feather'] = positive_count(feather) if feather is not None else None
    grid = xbound_argument_grid(config.get('xbound_args'))
    if xbound_index is None:
        if len(grid) > 1:
            raise ValueError('xbound_args defines a grid; use run.sh to run all combinations '
                             'automatically.')
        xbound_index = 0
    if type(xbound_index) is not int or not 0 <= xbound_index < max(1, len(grid)):
        raise ValueError('xbound_index is outside the configured argument grid.')
    config['xbound_grid'] = grid
    config['xbound_index'] = xbound_index
    config['xbound_args'] = with_feather_args(grid[xbound_index] if grid else None, config['feather'])
    suffix = None
    if config.get('xbound_args') is not None:
        args = config['xbound_args']
        if (not isinstance(args, list) or len(args) < 5 or
                any(not isinstance(arg, str) or not arg or
                    any(char in arg for char in '\r\n\0') for arg in args)):
            raise ValueError('xbound_args must contain at least five nonempty, single-line strings: '
                             'num_partitions, l0_theta_precision, heavy_limit (K), hh_theta_precision, max_p.')
        from global_utils.bound_parameters import parameter_suffix
        try:
            suffix = parameter_suffix(args)
        except SystemExit as exc:
            raise ValueError('Invalid xbound_args; supply a positive heavy_limit (K) before hh_theta_precision.') from exc
    config = {'engine': 'duckdb', 'threads': 8, 'modes': ['estimated'], 'warmups': 0, 'repetitions': 1,
              'timeout': 300.0, 'limit': None, **config}
    if config['threads'] == 'all':
        config['threads'] = available_threads()
    for key in ('threads', 'repetitions'):
        if type(config[key]) is not int or config[key] < 1:
            alternative = ' or "all"' if key == 'threads' else ''
            raise ValueError(f'{key} must be a positive integer{alternative}.')
    if type(config['warmups']) is not int or config['warmups'] < 0:
        raise ValueError('warmups must be a nonnegative integer.')
    if config['limit'] is not None and (type(config['limit']) is not int or config['limit'] < 1):
        raise ValueError('limit must be a positive integer.')
    if not isinstance(config['timeout'], (int, float)) or not 0 < config['timeout'] < float('inf'):
        raise ValueError('timeout must be finite and positive.')
    modes = config['modes']
    if not isinstance(modes, list) or not modes or len(set(modes)) != len(modes) or set(modes) - set(MODES):
        raise ValueError('modes must be a nonempty selection of estimated, actual, clipped, optimal.')
    config['workload'] = workload_path(config['workload']).resolve(strict=True)
    benchmark = config['workload'].stem.split('-')[0]
    explicit = config.get('database_name')
    if explicit is not None:
        if not isinstance(explicit, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', explicit):
            raise ValueError('database_name must contain only letters, digits, _ or -.')
        if config['feather'] is not None:
            feather_suffix = f'_feather{config["feather"]}'
            if re.search(r'_feather[1-9][0-9]*$', explicit) and not explicit.endswith(feather_suffix):
                raise ValueError('database_name and feather select different feather databases.')
            if not explicit.endswith(feather_suffix):
                explicit += feather_suffix
    selected = GlobalConfig(benchmark_name=benchmark, feather=config['feather'], database_name=explicit)
    label = database_name(selected)
    config['database_name'] = label
    config['dataset'] = dataset_mode(selected)
    config['scale'] = database_scale(selected)
    config['is_variant'] = is_variant(selected)
    if config['xbound_args'] is not None and (explicit is not None or '--database-name' in config['xbound_args']):
        args = list(config['xbound_args'])
        if '--database-name' in args:
            index = args.index('--database-name')
            if index + 1 == len(args) or args[index + 1] != label:
                raise ValueError('xbound_args --database-name must match database_name.')
        else:
            args.extend(['--database-name', label])
        config['xbound_args'] = args
    if config.get('database'):
        database = resolve(config['database'].replace('{database}', label))
        if (explicit is not None or config['feather'] is not None) and not database.name.startswith(label + '::'):
            database = database.with_name(f'{label}::base.duckdb')
    else:
        database = Path(selected.get_base_database_path())
        if not database.is_absolute():
            database = ROOT / '.' / database
    config['database'] = database.resolve(strict=True)
    output = config.get('output', 'results/build_probe/{benchmark}/{hostname}/'
                                 'stock-{duckdb_version}_threads={threads}/'
                                 + ('{xbound_suffix}' if suffix is not None else 'estimated'))
    if not isinstance(output, str) or not output.strip():
        raise ValueError('output must be a nonempty path template.')
    if '{xbound_suffix}' in output and suffix is None:
        raise ValueError('{xbound_suffix} in output requires xbound_args.')
    if len(grid) > 1:
        if '{xbound_suffix}' not in output:
            raise ValueError('A grid requires {xbound_suffix} in output to keep runs distinct.')
        estimates = str(config.get('xbound_estimates', ''))
        if estimates and not any(token in estimates for token in ('{output}', '{xbound_suffix}')):
            raise ValueError('A grid requires {output} or {xbound_suffix} in xbound_estimates.')
    output_template = output
    try:
        output = output.format(benchmark=benchmark, hostname=socket.gethostname(),
                               duckdb_version=duckdb.__version__, threads=config['threads'],
                               xbound_suffix=suffix, database=label, dataset=config['dataset'], scale=config['scale'])
    except (KeyError, ValueError) as exc:
        raise ValueError(f'Invalid output path template: {output}') from exc
    config['output'] = resolve(output)
    if config['is_variant'] and '{database}' not in output_template:
        config['output'] /= label
    if '{xbound_suffix}' in str(config.get('xbound_estimates', '')):
        if suffix is None:
            raise ValueError('{xbound_suffix} requires xbound_args.')
        config['xbound_estimates'] = config['xbound_estimates'].replace('{xbound_suffix}', suffix)
    if config.get('xbound_estimates'):
        config['xbound_estimates'] = (config['xbound_estimates'].replace('{output}', str(config['output']))
                                     .replace('{database}', label).replace('{benchmark}', benchmark)
                                     .replace('{dataset}', config['dataset']).replace('{scale}', config['scale']))
    for key in ('subexpressions', 'xbound_estimates'):
        strict = require_estimates if key == 'xbound_estimates' else True
        config[key] = resolve(config[key]).resolve(strict=strict) if config.get(key) else None
    if bool(config['subexpressions']) != bool(config['xbound_estimates']):
        raise ValueError('Supply both subexpressions and xbound_estimates, or neither.')
    if set(modes) - {'estimated'} and not config['subexpressions']:
        raise ValueError('actual/clipped/optimal modes require subexpressions and xbound_estimates.')
    if config['is_variant'] and config['xbound_estimates']:
        require_variant_estimates(config['xbound_estimates'], label)
    config['config_file'] = Path(path).resolve()
    return config
