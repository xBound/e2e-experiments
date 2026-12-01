"""Time fixed join trees using stock DuckDB and configurable intra-query threads."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import statistics
import socket
import sys
import threading
import time
from urllib.parse import quote

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import _duckdb
import duckdb

from build_probe_exp.utils.config import read_config
from build_probe_exp.utils.baselines import BaselineCache, MODES as BASELINE_MODES, fingerprint
from build_probe_exp.export_plot_results import plot_results
from build_probe_exp.prepare import actuals_path, input_path
from global_utils.cache import cache_policy, clear_caches, get_sudo_password
from build_probe_exp.utils.data import ExpressionIndex, read_jsonl
from build_probe_exp.utils.plans import MODES, prepare, join_tree, parse_query
from build_probe_exp.utils.optimal import reject_cross_products
from global_utils.cross_join import DISABLED, ROOT, explain
from global_utils.database_variants import positive_count
from global_utils.actuals import actuals_file, attach_actuals


def save(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def digest(rows):
    return hashlib.sha256(repr(rows).encode()).hexdigest()


def execute(connection, sql, timeout, expected=None):
    """Measure execute + fetchall only; planning checks and warmups are separate."""
    interrupted = threading.Event()

    def interrupt():
        interrupted.set()
        connection.interrupt()

    timer = threading.Timer(timeout, interrupt)
    timer.daemon = True
    timer.start()
    started = time.perf_counter()
    try:
        rows = connection.execute(sql).fetchall()
        elapsed = time.perf_counter() - started
        if expected is not None and rows != [(expected,)]:
            raise ValueError(f'COUNT result {rows!r} differs from saved actual {expected}.')
        return {'status': 'ok', 'execution_time_s': elapsed,
                'result_digest': digest(rows), 'result': rows}
    except Exception as exc:
        cancelled = (isinstance(exc, duckdb.InterruptException) or
                     isinstance(exc, RuntimeError) and str(exc) == 'Query interrupted')
        if cancelled and not interrupted.is_set():
            # This binding can expose SIGINT as RuntimeError instead of InterruptException.
            raise KeyboardInterrupt from exc
        return {'status': 'timeout' if interrupted.is_set() else 'error',
                'execution_time_s': time.perf_counter() - started, 'error': str(exc)}
    finally:
        timer.cancel()
        timer.join()


def summarize(results, run_key='runs'):
    queries, config = results['queries'], results['settings']
    summary = {}
    for mode in config['prepared_modes']:
        entries = [q['modes'][mode] for q in queries if mode in q['modes']]
        rounds = []
        for repetition in range(config['repetitions']):
            runs = [run for entry in entries for run in entry[run_key] if run['repetition'] == repetition]
            if (len(entries) == results['selected_queries'] and len(runs) == len(entries)
                    and all(run['status'] == 'ok' for run in runs)):
                rounds.append(sum(run['execution_time_s'] for run in runs))
        successful = sum(len(entry[run_key]) == config['repetitions'] and
                         all(run['status'] == 'ok' for run in entry[run_key]) for entry in entries)
        timed = config.get('timing_enabled', True) and mode in config['modes']
        warmup_failures = sum(run['status'] != 'ok' for e in entries for run in e['warmups'])
        complete = timed and len(rounds) == config['repetitions'] and not warmup_failures
        summary[mode] = {
            'prepared_queries': len(entries), 'hash_joins': sum(len(e['decisions']) for e in entries),
            'flips_vs_estimated': sum(e['flips'] for e in entries),
            'queries_with_flips': sum(e['flips'] > 0 for e in entries),
            'successful_queries': successful,
            'failed_runs': sum(run['status'] != 'ok' for e in entries for run in e[run_key]),
            'warmup_failures': warmup_failures,
            'time_status': 'complete' if complete else ('incomplete' if timed else 'not run'),
            'round_workload_times_s': rounds,
            'total_workload_time_s': statistics.median(rounds) if complete else None,
        }
    if run_key == 'runs' and config.get('cache_states'):
        warm = summarize(results, 'warm_runs')
        for mode in summary:
            summary[mode]['warm'] = warm[mode]
    return summary


def run(config, *, prepare_only=False, query=None, rerun_baselines=False):
    output = config['output']
    output.mkdir(parents=True, exist_ok=True)
    destination = output / 'results.json'
    if destination.exists():
        raise ValueError(f'{destination} already exists; choose a new output directory.')
    queries = read_jsonl(config['workload'], workload=True)
    variant = config.get('is_variant', config.get('feather') is not None)
    queries = attach_actuals(queries, config['workload'], database=config['database'],
                             allow_embedded=not variant)
    if len({str(q['tag']) for q in queries}) != len(queries):
        raise ValueError('Workload tags must be unique.')
    if query is not None:
        queries = [q for q in queries if str(q['tag']) == str(query)]
    if config['limit'] is not None:
        queries = queries[:config['limit']]
    if not queries:
        raise ValueError('No matching workload queries.')
    # Preparation materializes actuals only for the inputs this experiment uses.
    inputs = input_path(config)
    if variant and config['subexpressions'] and not inputs.is_file():
        raise ValueError('Prepare build/probe inputs on the selected database first '
                         '(prepare.py CONFIG). Base actuals cannot be reused.')
    expressions = inputs if inputs.is_file() else config['subexpressions']
    extra_actuals = ([actuals_path(config), actuals_file(config['subexpressions'], database=config['database'])]
                     if config['subexpressions'] else [])
    if config['subexpressions'] and not variant:
        extra_actuals.append(config['subexpressions'])  # Read-only compatibility for legacy external inputs.
    index = (ExpressionIndex(expressions, config['xbound_estimates'], database=config['database'],
                             extra_actuals=extra_actuals,
                             allow_embedded=not variant,
                             require_actuals=bool(set(config['modes']) & {'actual', 'optimal'}))
             if config['subexpressions'] else None)
    schema_path = ROOT / 'schemas' / (config['workload'].stem.split('-')[0] + '-schema.json')
    schema = json.loads(schema_path.read_text()) if schema_path.is_file() else None
    modes = [mode for mode in MODES if mode in config['modes']] if index else ['estimated']
    selected_modes = [mode for mode in modes if mode in config['modes']]
    results = {'summary': {}, 'status': 'preparing', 'selected_queries': len(queries),
               'settings': {key: str(value) if isinstance(value, Path) else value
                            for key, value in config.items()}, 'queries': []}
    settings = results['settings']
    settings['subexpressions'] = str(expressions) if expressions else None
    settings.update(experiment='build_probe_exp', prepared_modes=modes, modes=selected_modes,
                    timing_enabled=not prepare_only,
                    execution_order='mode, warmups/measured rounds, query, cold then warm',
                    cache_states=['cold', 'warm'],
                    cache_policy=f'fresh DuckDB connection per query; {cache_policy()} before each query; immediate warm repeat',
                    duckdb_version=duckdb.__version__, duckdb_native_module=_duckdb.__file__,
                    hostname=socket.gethostname(),
                    duckdb_native_sha256=hashlib.sha256(Path(_duckdb.__file__).read_bytes()).hexdigest(),
                    started_at=datetime.now(timezone.utc).isoformat(),
                    measurement='median of complete round sums; execute + fetchall; warmups excluded',
                    tie_rule='preserve original orientation',
                    statistics_propagation=True, join_filter_pushdown=True,
                    disabled_optimizers_reference=[], disabled_optimizers_replay=DISABLED.split(','),
                    orientation_rule='actual/clipped: flip if original build rows > original probe rows')
    for key in ('database', 'workload', 'subexpressions', 'xbound_estimates'):
        if config[key] is not None:
            path = expressions if key == 'subexpressions' else config[key]
            if key == 'database':
                settings['database_size_bytes'] = path.stat().st_size
                settings['database_mtime_ns'] = path.stat().st_mtime_ns
            else:
                settings[key + '_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    if inputs.is_file():
        settings['input_workload'] = str(inputs)
        settings['input_workload_sha256'] = hashlib.sha256(inputs.read_bytes()).hexdigest()
        if actuals_path(config).is_file():
            settings['input_actuals'] = str(actuals_path(config))
            settings['input_actuals_sha256'] = hashlib.sha256(actuals_path(config).read_bytes()).hexdigest()

    def checkpoint():
        results['summary'] = summarize(results)
        save(destination, results)
        save(output / 'plot_results.json', plot_results(results, output))

    def configure_connection(connection, phase):
        connection.execute('SET threads = ?', [config['threads']])
        settings['effective_threads'] = connection.execute("SELECT current_setting('threads')").fetchone()[0]
        if settings['effective_threads'] != config['threads']:
            raise ValueError('DuckDB did not apply the requested thread count.')
        settings['memory_limit'] = connection.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        print(f'[{phase}] DuckDB confirmed threads={settings["effective_threads"]} '
              '(parallelism limit per query)', flush=True)

    print(f'DuckDB {duckdb.__version__}; threads={config["threads"]}; '
          f'{len(queries)} queries; timed modes={selected_modes}', flush=True)
    checkpoint()
    sudo_password = None
    try:
        # Use the regular installed package, without spilling_exp's native bindings.
        with duckdb.connect(str(config['database']), read_only=True) as connection:
            configure_connection(connection, 'prepare')
            for query_row in queries:
                connection.execute("SET disabled_optimizers = ''")
                sql, tag = query_row['sql'], str(query_row['tag'])
                plan = explain(connection, sql)
                directory = output / 'plans' / f'query_{quote(tag, safe="")}'
                directory.mkdir(parents=True, exist_ok=True)
                optimized_path = directory / 'optimized_plan.json'
                optimized_sha256 = fingerprint(plan)
                if (optimized_path.is_file() and
                        fingerprint(json.loads(optimized_path.read_text())) != optimized_sha256):
                    raise ValueError(f'Q{tag}: optimized plan changed since input extraction. '
                                     'Rerun preparation and xBound before timing.')
                prepared = prepare(sql, plan, tag, index, schema=schema, modes=modes)
                save(optimized_path, plan)
                tables = parse_query(sql)[2]
                if index:
                    # The full query is not a hash-join input and need not have
                    # an oracle count in the extracted subset.
                    full = index.expressions.get((tag, frozenset(query_row['config'])))
                    if (full is not None and query_row.get('act') is not None
                            and full.get('act') is not None and full['act'] != query_row['act']):
                        raise ValueError(f'Q{tag}: workload and subexpression actuals differ.')
                for mode, entry in prepared.items():
                    tree = entry.pop('tree')
                    connection.execute('SET disabled_optimizers = ?', [DISABLED])
                    replay_plan = explain(connection, entry['sql'])
                    if mode == 'optimal':
                        reject_cross_products(replay_plan)
                    if join_tree(replay_plan, tables, sql, schema) != tree:
                        raise ValueError(f'Q{tag}/{mode}: replay plan changed the intended join tree.')
                    save(directory / f'{mode}_plan.json', replay_plan)
                    (directory / f'{mode}.sql').write_text(
                        f"SET disabled_optimizers = '{DISABLED}';\n{entry['sql']}\n")
                    entry.update(verified=True, plan_sha256=fingerprint(replay_plan), runs=[], warm_runs=[], warmups=[])
                results['queries'].append({'tag': tag, 'original_sql': sql,
                                           'optimized_plan_sha256': optimized_sha256,
                                           'expected_actual': query_row.get('act'), 'modes': prepared})
                checkpoint()
            results['status'] = 'prepared' if prepare_only else 'running'
            checkpoint()
        if not prepare_only:
            baselines = BaselineCache(results)
            settings.update(baseline_sources={}, measured_modes=[])
            reference_results = {}
            phases = [('warmups', i) for i in range(config['warmups'])]
            phases += [('runs', i) for i in range(config['repetitions'])]
            for mode in selected_modes:
                cached = baselines.load(mode) if mode in BASELINE_MODES and not rerun_baselines else None
                if cached is not None:
                    for row in results['queries']:
                        measurements = cached['queries'][row['tag']]
                        for phase in ('runs', 'warm_runs', 'warmups'):
                            for measured in measurements[phase]:
                                if measured['status'] != 'ok':
                                    continue
                                previous = reference_results.setdefault(row['tag'], measured['result_digest'])
                                if measured['result_digest'] != previous:
                                    raise ValueError(f'Q{row["tag"]}: cached baseline results differ across modes.')
                        row['modes'][mode].update(measurements)
                    settings['baseline_sources'][mode] = baselines.provenance(cached, mode, reused=True)
                    print(f'[{mode}] Reusing baseline measured at {cached["measured_at"]}: '
                          f'{cached["source_results"]}', flush=True)
                    checkpoint()
                    continue
                if not settings['measured_modes']:
                    sudo_password = get_sudo_password()
                settings['measured_modes'].append(mode)
                for phase, repetition in phases:
                    for row in results['queries']:
                        entry = row['modes'][mode]
                        log = output / f'{mode}_Q{quote(row["tag"], safe="")}_{phase}_{repetition}_drop_caches.log'
                        clear_caches(log, password=sudo_password)
                        with duckdb.connect(str(config['database']), read_only=True) as connection:
                            configure_connection(connection, mode)
                            connection.execute('SET disabled_optimizers = ?', [DISABLED])
                            for target in ([phase, 'warm_runs'] if phase == 'runs' else [phase]):
                                measured = execute(connection, entry['sql'], config['timeout'], row['expected_actual'])
                                measured['repetition'] = repetition
                                if measured['status'] == 'ok':
                                    previous = reference_results.setdefault(row['tag'], measured['result_digest'])
                                    if measured['result_digest'] != previous:
                                        measured.update(status='error', error='Results differ across modes/repetitions.')
                                entry[target].append(measured)
                                print(f'[{mode}] Q{row["tag"]} {target} {repetition + 1}: '
                                      f'{measured["status"]}; {measured["execution_time_s"]:.4f}s; '
                                      f'{entry["flips"]} flips', flush=True)
                            checkpoint()
                if mode in BASELINE_MODES:
                    cached = baselines.store(mode)
                    if cached is not None:
                        settings['baseline_sources'][mode] = baselines.provenance(cached, mode, reused=False)
                        checkpoint()
            complete = all(results['summary'][mode]['time_status'] == 'complete'
                           and results['summary'][mode]['warm']['time_status'] == 'complete'
                           for mode in selected_modes)
            results['status'] = 'complete' if complete else 'incomplete'
    except KeyboardInterrupt:
        results['status'] = 'interrupted'
        raise
    except Exception:
        results['status'] = 'error'
        checkpoint()
        raise
    finally:
        sudo_password = None
        settings['finished_at'] = datetime.now(timezone.utc).isoformat()
        checkpoint()
    print(json.dumps(results['summary'], indent=2), flush=True)
    print(f'Results: {destination}', flush=True)
    return results


def main(*, xbound_index=None):
    from build_probe_exp.utils.engines import engine_for_arguments
    if xbound_index is None and engine_for_arguments(sys.argv[1:]) == 'postgres':
        from build_probe_exp.postgres import main as postgres_main
        return postgres_main()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', help='TOML configuration path.')
    parser.add_argument('--modes', nargs='+', choices=MODES)
    parser.add_argument('--query', help='Select one exact query tag.')
    parser.add_argument('--output', type=Path, help='New output directory.')
    parser.add_argument('--feather', type=positive_count, metavar='H', help='Use the prepared <database>_featherH::base database.')
    parser.add_argument('--prepare-only', action='store_true', help='Save verified plans and flip counts without timing.')
    parser.add_argument('--rerun-baselines', action='store_true',
                        help='Measure Estimated/Actual again and replace matching shared baselines.')
    args = parser.parse_args()
    try:
        config = read_config(args.config, feather=args.feather, xbound_index=xbound_index)
        if args.modes:
            if len(set(args.modes)) != len(args.modes):
                raise ValueError('--modes must be unique.')
            if set(args.modes) - {'estimated'} and not config['subexpressions']:
                raise ValueError('actual/clipped/optimal require cardinality files in the config.')
            config['modes'] = args.modes
        if args.output:
            config['output'] = args.output.resolve()
        result = run(config, prepare_only=args.prepare_only, query=args.query,
                     rerun_baselines=args.rerun_baselines)
        if result['status'] in ('incomplete', 'error'):
            statuses = {measurement['status'] for query in result['queries']
                        for entry in query['modes'].values()
                        for phase in ('runs', 'warm_runs', 'warmups') for measurement in entry.get(phase, [])}
            if (result['status'] == 'incomplete' and 'timeout' in statuses
                    and statuses <= {'ok', 'timeout'}):
                # A distinct exit code lets the grid continue without hiding errors.
                parser.exit(3, 'Query timeouts; measurements saved in results.json.\n')
            parser.exit(1, 'One or more measurements failed; inspect results.json.\n')
    except KeyboardInterrupt:
        parser.exit(130, 'Interrupted.\n')
    except (ValueError, KeyError, OSError, duckdb.Error) as exc:
        parser.exit(1, f'Error: {exc}\n')


if __name__ == '__main__':
    main()
