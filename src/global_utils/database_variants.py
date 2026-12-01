"""Keep database files, statistics, and experiment artifacts on the same variant."""

from pathlib import Path
import re

from global_utils.global_paths import GlobalPaths


def positive_count(value):
    count = int(value)
    if count <= 0 or str(count) != str(value):
        raise ValueError('feather must be a positive integer (the removed heavy-key count).')
    return count


def dataset_name(config, paths=GlobalPaths):
    benchmark = config.benchmark_name
    return paths.CSV_DATA_DIR_MAP.get(benchmark, getattr(paths, 'BENCHMARK_TO_DB_MAP', {}).get(benchmark, benchmark).split('::')[0])


def database_name(config, paths=GlobalPaths):
    explicit = getattr(config, 'database_name', None)
    if explicit:
        if not re.fullmatch(r'[A-Za-z0-9_-]+', explicit):
            raise ValueError('database_name must contain only letters, digits, _ or -.')
        return explicit
    dataset = dataset_name(config, paths)
    feather = getattr(config, 'feather', None)
    if feather is not None:
        return f'{dataset}_feather{positive_count(feather)}'
    return dataset


def is_variant(config, paths=GlobalPaths):
    if not getattr(config, 'database_name', None) and getattr(config, 'feather', None) is None:
        return False
    return database_name(config, paths) != dataset_name(config, paths)


def metadata_directory(config, paths=GlobalPaths):
    return paths.JOIN_POOL_METADATA / database_name(config, paths) / config.benchmark_name


def dataset_mode(config, paths=GlobalPaths):
    """Comparison dataset; engine choice is independent of stock vs feather."""
    return 'feather' if re.search(r'_feather[1-9][0-9]*$', database_name(config, paths)) else 'stock'


def database_scale(config, paths=GlobalPaths):
    """Scale folder from the physical database label; historical bases are SF1."""
    match = re.search(r'-sf([1-9][0-9]*)(?:_feather[1-9][0-9]*)?$', database_name(config, paths))
    return f'sf{match[1]}' if match else 'sf1'


def estimates_directory(config, paths=GlobalPaths):
    return paths.ESTIMATES_DIR / config.benchmark_name / database_scale(config, paths) / dataset_mode(config, paths)


def estimates_file(config, estimator, workload, paths=GlobalPaths):
    return estimates_directory(config, paths) / f'{estimator}::{database_name(config, paths)}::{workload}.jsonl'


def dump_directory(config, paths=GlobalPaths):
    root = paths.DUMP_DIR
    if is_variant(config, paths):
        root = root / database_name(config, paths)
    return root / config.benchmark_name


def require_variant_estimates(path, database):
    """Reject base estimates when replaying on a selected database variant."""
    path = Path(path)
    if (not path.name.startswith(f'xbound::{database}::') and database not in path.parts):
        kind = 'Feather' if re.search(r'_feather[1-9][0-9]*$', database) else 'Database'
        raise ValueError(f'{kind} estimates must belong to {database}: use '
                         f'xbound::{database}::<workload>...jsonl or a {database}/ output directory.')


def with_feather_args(arguments, feather):
    if arguments is None or feather is None:
        return arguments
    arguments = list(arguments)
    if '--feather' in arguments:
        index = arguments.index('--feather')
        if index + 1 == len(arguments) or positive_count(arguments[index + 1]) != feather:
            raise ValueError('xbound_args --feather must match the selected feather database.')
    else:
        arguments.extend(['--feather', str(feather)])
    return arguments
