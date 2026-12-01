"""Dataset-specific actual counts, kept separate from workload definitions."""

import json
import math
from pathlib import Path
from types import SimpleNamespace

from global_utils.database_variants import estimates_file
from global_utils.global_paths import GlobalPaths


ACTUAL_FIELDS = ('act', 'query-time [ms]', 'query-time [ns]')


def definition(row):
    return {key: value for key, value in row.items() if key not in ACTUAL_FIELDS}


def has_actual(row):
    value = row.get('act')
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def query_key(row):
    aliases = row.get('config')
    if isinstance(aliases, list) and all(isinstance(alias, str) for alias in aliases):
        aliases = sorted(aliases)
    sql = row.get('sql') or row.get('tsql') or row.get('query') or ''
    return str(row['tag']), sql.strip(), json.dumps(aliases, sort_keys=True)


def benchmark_for_workload(workload):
    path = Path(workload).resolve()
    try:
        relative = path.relative_to(GlobalPaths.WORKLOADS_DIR.resolve())
        if len(relative.parts) > 1:
            return relative.parts[0]
    except ValueError:
        pass
    return path.stem.split('-')[0]


def actuals_file(workload, config=None, *, database=None):
    benchmark = getattr(config, 'benchmark_name', None) or benchmark_for_workload(workload)
    selected = (config if getattr(config, 'benchmark_name', None) else
                SimpleNamespace(benchmark_name=benchmark, feather=getattr(config, 'feather', None)))
    if database is not None:
        label = Path(database).stem.split('::')[0]
        selected = SimpleNamespace(benchmark_name=benchmark,
                                   database_name=label)
    stem = Path(workload).stem.removeprefix('act::').removesuffix('-working')
    return estimates_file(selected, 'act', stem)


def actual_record(row):
    keys = ('tag', 'sql', 'tsql', 'query', 'config', 'commented', *ACTUAL_FIELDS)
    return {key: row[key] for key in keys if key in row}


def write_actuals(path, rows, *, database=None, workload=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    with temporary.open('w', encoding='utf-8') as destination:
        for row in rows:
            if 'act' in row:
                destination.write(json.dumps(actual_record(row), ensure_ascii=False) + '\n')
    temporary.replace(path)
    return path


def attach_actuals(rows, workload, config=None, *, database=None, extra_paths=(),
                   allow_embedded=True, required=False):
    """Match counts by tag, SQL, and aliases; never fall back to another dataset.

    Legacy inline counts remain readable for explicitly stock callers. New
    workload writers use definition(), so persisted workloads stay neutral.
    """
    result = [dict(row) if allow_embedded else definition(row) for row in rows]
    if database is None and callable(getattr(config, 'get_base_database_path', None)):
        database = Path(config.get_base_database_path())
        if not database.is_absolute() and not database.is_file():
            database = GlobalPaths.PROJ_ROOT_DIR / '.' / database
    wanted = {query_key(row) for row in result}
    counts = {}
    paths = [actuals_file(workload, config, database=database), *map(Path, extra_paths)]
    for path in dict.fromkeys(paths):
        if not path.is_file():
            continue
        with Path(path).open(encoding='utf-8') as source:
            for number, line in enumerate(source, 1):
                if not line.strip() or line.lstrip().startswith('//'):
                    continue
                row = json.loads(line)
                if row.get('commented') or row.get('act') is None:
                    continue
                key = query_key(row)
                if key not in wanted:
                    continue
                if key in counts and counts[key]['act'] != row['act']:
                    raise ValueError(f'{path}:{number}: conflicting actuals for tag {row["tag"]!r}.')
                counts[key] = {field: row[field] for field in ACTUAL_FIELDS if field in row}
    for row in result:
        row.update(counts.get(query_key(row), {}))
    if required:
        missing = [str(row['tag']) for row in result if not has_actual(row)]
        if missing:
            raise ValueError(f'Missing dataset-specific actuals for {len(missing)} queries in '
                             f'{actuals_file(workload, config, database=database)}. '
                             'Run compute-acts.py for the selected database.')
    return result
