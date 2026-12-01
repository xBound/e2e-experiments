"""Extract canonical build/probe inputs from stock DuckDB's optimized plans."""

import hashlib
import json
from pathlib import Path
from urllib.parse import quote

import duckdb

from build_probe_exp.utils.data import read_jsonl
from build_probe_exp.utils.plans import extract, parse_query
from global_utils.cross_join import ROOT, explain, workload_path
from global_utils.global_config import GlobalConfig
from global_utils.actuals import actuals_file, attach_actuals, definition


def bound_inputs_path(path):
    path = Path(path)
    return path.with_name(path.stem + '-bounds.jsonl')


def extract_inputs(workload, *, database=None, limit=None, threads=8, output=None,
                   subexpressions=None, plans_output=None, reuse_actuals=True, optimal=False):
    if output is None:
        raise ValueError('Specify an experiment results path with --output for generated inputs.')
    workload = workload_path(workload).resolve(strict=True)
    benchmark = workload.stem.split('-')[0]
    queries = read_jsonl(workload, workload=True)
    if limit is not None:
        queries = queries[:limit]
    expressions_path = (Path(subexpressions) if subexpressions else
                        workload.with_name(benchmark + '-subexpressions.jsonl'))
    expressions = read_jsonl(expressions_path)
    index = {}
    for row in expressions:
        if not reuse_actuals:
            row = {key: value for key, value in row.items() if key != 'act'}
        key = str(row['tag']).split('->')[0], frozenset(row['config'])
        if key in index:
            raise ValueError(f'Duplicate canonical subexpression: {key}')
        index[key] = row
    if database is None:
        database = Path(GlobalConfig(benchmark_name=benchmark).get_base_database_path())
        if not database.is_absolute():
            database = ROOT / '.' / database
    database = Path(database).resolve(strict=True)
    if reuse_actuals:
        expressions = attach_actuals(expressions, expressions_path, database=database)
        index = {(str(row['tag']).split('->')[0], frozenset(row['config'])): row for row in expressions}
    schema_path = ROOT / 'schemas' / f'{benchmark}-schema.json'
    schema = json.loads(schema_path.read_text()) if schema_path.is_file() else None
    if plans_output is not None:
        plans_output = Path(plans_output)
        plans_output.mkdir(parents=True, exist_ok=True)
    selected, sides = {}, []
    with duckdb.connect(str(database), read_only=True) as connection:
        connection.execute('SET threads = ?', [threads])
        if connection.execute("SELECT current_setting('threads')").fetchone()[0] != threads:
            raise ValueError('DuckDB did not apply the requested thread count.')
        connection.execute("SET disabled_optimizers = ''")
        for query in queries:
            plan = explain(connection, query['sql'])
            if plans_output is not None:
                tag = quote(str(query['tag']), safe='')
                directory = plans_output / f'query_{tag}'
                directory.mkdir(exist_ok=True)
                (directory / 'optimized_plan.json').write_text(json.dumps(plan, indent=2) + '\n')
            tree = extract(plan, parse_query(query['sql'])[2], query['sql'], schema)

            def visit(node):
                if node.table is not None:
                    return
                for side, child in [('probe', node.left), ('build', node.right)]:
                    if child.proven_empty:
                        sides.append({'query': str(query['tag']), 'join_path': node.path, 'side': side,
                                      'tag': None, 'aliases': sorted(child.aliases),
                                      'estimated_rows': child.estimated_rows, 'known_rows': 0,
                                      'reason': 'EMPTY_RESULT'})
                        visit(child)
                        continue
                    key = str(query['tag']), child.aliases
                    if key not in index:
                        raise ValueError(f'No canonical subexpression for Q{key[0]}, aliases={sorted(key[1])}')
                    row = index[key]
                    selected[str(row['tag'])] = row
                    sides.append({'query': str(query['tag']), 'join_path': node.path, 'side': side,
                                  'tag': str(row['tag']), 'aliases': sorted(child.aliases),
                                  'estimated_rows': child.estimated_rows})
                    visit(child)

            visit(tree)
            if optimal:
                from build_probe_exp.utils.optimal import connected_subsets
                for names in connected_subsets(query['sql'], tree.aliases).values():
                    key = str(query['tag']), names
                    if key not in index:
                        raise ValueError(f'No canonical subexpression for optimal Q{key[0]}, '
                                         f'aliases={sorted(names)}')
                    row = index[key]
                    selected[str(row['tag'])] = row
    destination = Path(output)
    if destination.resolve() in (workload, expressions_path.resolve()):
        raise ValueError('Output must differ from the source workloads.')
    records = sorted(selected.values(), key=lambda r: tuple(int(p) for p in str(r['tag']).split('->')))
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(''.join(json.dumps(definition(row)) + '\n' for row in records))
    if optimal:
        # DP consumes actuals, so xBound still needs only the original plan's
        # input sides. Avoid evaluating bounds for every alternative join.
        bound_tags = {str(side['tag']) for side in sides if side['tag'] is not None}
        bound_inputs_path(destination).write_text(''.join(
            json.dumps(definition(row)) + '\n' for row in records if str(row['tag']) in bound_tags))
    manifest = {'database': str(database), 'duckdb_version': duckdb.__version__, 'threads': threads,
                'workload': str(workload), 'workload_sha256': hashlib.sha256(workload.read_bytes()).hexdigest(),
                'query_tags': [str(q['tag']) for q in queries], 'sides': sides}
    destination.with_suffix('.manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    scans = sum(len(row['config']) == 1 for row in records)
    print(f'{len(queries)} queries; {len(sides) // 2} hash joins; '
          f'{len(records)} distinct inputs ({scans} scans, {len(records) - scans} joins).')
    print(destination)
    return records
