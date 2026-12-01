import contextlib
import io
import itertools
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import duckdb

from build_probe_exp.utils.config import available_threads, read_config
from build_probe_exp.utils.baselines import fingerprint
from global_utils.cache import get_sudo_password
from build_probe_exp.utils.data import ExpressionIndex
from build_probe_exp.utils.plans import prepare, join_tree, parse_query, scan_plan
from build_probe_exp.run import clear_caches, execute as execute_query, main, run, summarize
from global_utils.cross_join import DISABLED, explain


def scan(table, rows):
    return {'name': 'SEQ_SCAN', 'children': [],
            'extra_info': {'Table': f'memory.main.{table}', 'Estimated Cardinality': str(rows)}}


def join(left, right, rows=20):
    return {'name': 'HASH_JOIN', 'children': [left, right],
            'extra_info': {'Join Type': 'INNER', 'Estimated Cardinality': str(rows)}}


class Counts:
    def __init__(self, rows):
        self.rows = rows

    def lookup(self, query_tag, aliases):
        actual, lower = self.rows[frozenset(aliases)]
        return actual, lower, 'subexpression'


class ExperimentTests(unittest.TestCase):
    def test_cli_distinguishes_timeouts_from_other_failures(self):
        for statuses, result_status, expected in [
            (['ok', 'timeout'], 'incomplete', 3),
            (['timeout'], 'incomplete', 3),
            (['timeout', 'error'], 'incomplete', 1),
            (['ok'], 'incomplete', 1),
            (['timeout'], 'error', 1),
        ]:
            with self.subTest(statuses=statuses, result_status=result_status):
                result = {'status': result_status, 'queries': [
                    {'modes': {'estimated': {'runs': [{'status': status} for status in statuses],
                                             'warmups': []}}}]}
                with patch.object(sys, 'argv', ['run.py', 'config.toml']), \
                        patch('build_probe_exp.run.read_config', return_value={}), \
                        patch('build_probe_exp.run.run', return_value=result), \
                        contextlib.redirect_stderr(io.StringIO()), \
                        self.assertRaises(SystemExit) as stopped:
                    main()
                self.assertEqual(stopped.exception.code, expected)

    def test_empty_probe_can_flip_without_any_saved_empty_input(self):
        empty = {'name': 'EMPTY_RESULT', 'extra_info': {}, 'children': []}
        plan = [join(empty, scan('b', 10), rows=50)]
        counts = Counts({frozenset(['b']): (10, 10)})
        prepared = prepare('SELECT count(*) FROM a,b WHERE a.id=b.id;', plan, '1', counts)
        self.assertEqual(prepared['estimated']['tree'], ('a', 'b'))
        for mode in ('actual', 'clipped'):
            self.assertEqual(prepared[mode]['tree'], ('b', 'a'))
            self.assertEqual(prepared[mode]['decisions'][0]['chosen_build_aliases'], ['a'])
        self.assertEqual(plan[0]['children'][0], empty)

    def test_empty_scan_recovery_does_not_guess_collapsed_or_repeated_tables(self):
        empty = {'name': 'EMPTY_RESULT', 'extra_info': {}, 'children': []}
        for sql, plan in [
            ('SELECT count(*) FROM a,b', [empty]),
            ('SELECT count(*) FROM a,b', [join(empty, empty)]),
            ('SELECT count(*) FROM a AS x,a AS y', [join(scan('a', 3), empty)]),
        ]:
            with self.subTest(sql=sql, plan=plan), self.assertRaisesRegex(ValueError, 'Cannot identify EMPTY_RESULT'):
                scan_plan(plan, parse_query(sql)[2])

    def test_cli_exits_130_on_cancellation(self):
        with patch('sys.argv', ['run.py', 'config.toml']), \
                patch('build_probe_exp.run.read_config', return_value={}), \
                patch('build_probe_exp.run.run', side_effect=KeyboardInterrupt), \
                contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(SystemExit) as stopped:
                main()
            self.assertEqual(stopped.exception.code, 130)
            self.assertIn('Interrupted.', stderr.getvalue())

    @patch('global_utils.cache.platform.system', return_value='Linux')
    def test_sudo_password_prompt_environment_and_root(self, _system):
        with patch('global_utils.cache.os.geteuid', return_value=1000), \
                patch.dict('os.environ', {}, clear=True), \
                patch('global_utils.cache.getpass.getpass', return_value='test-password') as prompt:
            self.assertEqual(get_sudo_password(), 'test-password')
            prompt.assert_called_once()
        with patch('global_utils.cache.os.geteuid', return_value=1000), \
                patch.dict('os.environ', {'SUDO_PASSWORD': 'from-environment'}, clear=True), \
                patch('global_utils.cache.getpass.getpass') as prompt:
            self.assertEqual(get_sudo_password(), 'from-environment')
            prompt.assert_not_called()
        with patch('global_utils.cache.os.geteuid', return_value=0), \
                patch('global_utils.cache.getpass.getpass') as prompt:
            self.assertIsNone(get_sudo_password())
            prompt.assert_not_called()

    @patch('global_utils.cache.platform.system', return_value='Linux')
    def test_cache_clear_uses_sync_and_drop_caches_and_propagates_failure(self, _system):
        with tempfile.TemporaryDirectory() as directory:
            log_path = Path(directory).resolve() / 'drop_caches.log'
            with patch('global_utils.cache.os.geteuid', return_value=1000), \
                    patch('global_utils.cache.subprocess.run') as command:
                clear_caches(log_path, password='test-password')
                self.assertEqual(command.call_args.args[0], [
                    'sudo', '-S', '-p', '', '--', 'sh', '-c',
                    'free && sync && echo 3 > /proc/sys/vm/drop_caches && free'])
                self.assertEqual(command.call_args.kwargs['input'], 'test-password\n')
                self.assertNotIn('test-password', repr(command.call_args.args[0]))
                self.assertTrue(command.call_args.kwargs['check'])
            with patch('global_utils.cache.os.geteuid', return_value=0), \
                    patch('global_utils.cache.subprocess.run',
                          side_effect=subprocess.CalledProcessError(1, 'sh')) as command:
                with self.assertRaisesRegex(OSError, 'Cache clearing failed'):
                    clear_caches(log_path)
                self.assertEqual(command.call_args.args[0][:2], ['sh', '-c'])

    def test_macos_skips_sudo_and_cache_commands(self):
        with (tempfile.TemporaryDirectory() as directory,
              patch('global_utils.cache.platform.system', return_value='Darwin'),
              patch('global_utils.cache.getpass.getpass') as prompt,
              patch('global_utils.cache.subprocess.run') as command):
            log = Path(directory).resolve() / 'drop_caches.log'
            self.assertIsNone(get_sudo_password())
            clear_caches(log)
            prompt.assert_not_called()
            command.assert_not_called()
            self.assertIn('skipped on macOS', log.read_text())

    def test_available_threads_respects_affinity_and_falls_back(self):
        with patch('build_probe_exp.utils.config.os.sched_getaffinity', return_value={2, 3}, create=True):
            self.assertEqual(available_threads(), 2)
        with patch('build_probe_exp.utils.config.os.sched_getaffinity', side_effect=OSError, create=True), \
                patch('build_probe_exp.utils.config.os.cpu_count', return_value=48):
            self.assertEqual(available_threads(), 48)

    def test_repeated_table_aliases_survive_flips(self):
        schema = {'relations': {
            'complete_cast': ['subject_id', 'status_id'],
            'comp_cast_type': ['id'],
        }}
        sql = ('SELECT count(*) FROM complete_cast cc, comp_cast_type cct1, comp_cast_type cct2 '
               'WHERE cc.subject_id=cct1.id AND cc.status_id=cct2.id')
        with duckdb.connect() as connection:
            connection.execute('CREATE TABLE comp_cast_type AS SELECT (range+1)::INTEGER id FROM range(4)')
            connection.execute('CREATE TABLE complete_cast AS SELECT 1 subject_id, 2 status_id FROM range(10)')
            counts = Counts({frozenset(['cc']): (10, 10), frozenset(['cct1']): (4, 4),
                             frozenset(['cct2']): (4, 4), frozenset(['cct1', 'cc']): (10, 10),
                             frozenset(['cct2', 'cc']): (10, 10)})
            prepared = prepare(sql, explain(connection, sql), '1', counts, schema=schema)
            connection.execute('SET disabled_optimizers = ?', [DISABLED])
            for entry in prepared.values():
                self.assertEqual(connection.execute(entry['sql']).fetchone(), (10,))
                self.assertEqual(join_tree(explain(connection, entry['sql']), parse_query(sql)[2], sql, schema),
                                 entry['tree'])

    def test_clip_both_inputs_and_preserve_estimated_baseline(self):
        plan = [join(scan('a', 100), scan('b', 10))]
        counts = Counts({frozenset('a'): (500, 0), frozenset('b'): (300, 200)})
        prepared = prepare('SELECT count(*) FROM a, b WHERE a.id=b.id;', plan, '1', counts)
        self.assertEqual(prepared['estimated']['tree'], ('a', 'b'))
        self.assertEqual(prepared['actual']['flips'], 0)
        self.assertEqual(prepared['clipped']['tree'], ('b', 'a'))
        decision = prepared['clipped']['decisions'][0]
        self.assertEqual(decision['original_probe']['clipped_rows'], 100)
        self.assertEqual(decision['original_build']['clipped_rows'], 200)
        # Raising the probe bound can prevent a flip that build-only clipping would make.
        raised_probe = Counts({frozenset('a'): (500, 500), frozenset('b'): (300, 300)})
        prepared = prepare('SELECT count(*) FROM a,b;', plan, '1', raised_probe)
        self.assertEqual(prepared['clipped']['flips'], 0)
        # Preserve the optimizer's orientation even if it chose a larger build.
        baseline = prepare('SELECT count(*) FROM a,b;', [join(scan('a', 1), scan('b', 2))], '1')
        self.assertEqual(baseline['estimated']['flips'], 0)

    def test_nested_flips_preserve_associations_and_ties(self):
        plan = [join(join(scan('a', 10), scan('b', 5)), scan('c', 2))]
        counts = Counts({frozenset('a'): (1, 1), frozenset('b'): (10, 10),
                         frozenset('ab'): (5, 5), frozenset('c'): (20, 20)})
        prepared = prepare('SELECT count(*) FROM a,b,c;', plan, '1', counts)
        self.assertEqual(prepared['actual']['tree'], ('c', ('b', 'a')))
        self.assertEqual(prepared['actual']['flips'], 2)
        tied = Counts({frozenset('a'): (4, 4), frozenset('b'): (4, 4)})
        prepared = prepare('SELECT count(*) FROM a,b;', [join(scan('a', 10), scan('b', 10))], '1', tied)
        for mode in prepared.values():
            self.assertEqual(mode['tree'], ('a', 'b'))

    def test_cardinality_index_rejects_missing_or_mismatched_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            actuals, bounds = [Path(directory).resolve() / name for name in ['actuals.jsonl', 'bounds.jsonl']]
            row = {'tag': '1->1', 'config': ['a'], 'sql': 'SELECT count(*) FROM a;', 'act': 3}
            actuals.write_text(json.dumps(row))
            bounds.write_text(json.dumps({**row, 'meta': {'best': {'val': 2}}}))
            index = ExpressionIndex(actuals, bounds)
            self.assertEqual(index.lookup('1', ['a']), (3, 2, '1->1'))
            with self.assertRaisesRegex(ValueError, 'Missing actual'):
                index.lookup('1', ['b'])
            bounds.write_text(json.dumps({**row, 'sql': 'SELECT count(*) FROM b;'}))
            with self.assertRaisesRegex(ValueError, 'does not match'):
                ExpressionIndex(actuals, bounds)

    def test_incomplete_round_never_looks_like_workload_speedup(self):
        entry = {'decisions': [], 'flips': 0, 'warmups': [],
                 'runs': [{'repetition': 0, 'status': 'timeout', 'execution_time_s': 3}]}
        results = {'selected_queries': 1, 'queries': [{'modes': {'estimated': entry}}],
                   'settings': {'prepared_modes': ['estimated'], 'modes': ['estimated'], 'repetitions': 1}}
        summary = summarize(results)['estimated']
        self.assertEqual(summary['time_status'], 'incomplete')
        self.assertIsNone(summary['total_workload_time_s'])

    def test_estimated_clipped_run_without_saved_actuals(self):
        from build_probe_exp.prepare import extract_config, require_actuals
        from build_probe_exp.bounds_diagnostic import diagnostic_rows, flip_summary
        from global_utils.global_paths import GlobalPaths
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            database = root / 'test.duckdb'
            definitions, bounds = [], []
            with duckdb.connect(str(database)) as connection:
                for table, size in [('a', 3), ('b', 7), ('c', 11)]:
                    connection.execute(f'CREATE TABLE {table} AS SELECT 1 id FROM range({size})')
                for size in range(1, 4):
                    for subset in itertools.combinations('abc', size):
                        sql = 'SELECT count(*) FROM ' + ','.join(subset)
                        conditions = [f'{a}.id={b}.id' for a, b in zip(subset, subset[1:])]
                        if conditions:
                            sql += ' WHERE ' + ' AND '.join(conditions)
                        row = dict(tag=f'1->{len(definitions) + 1}', config=list(subset), sql=sql + ';')
                        definitions.append(row)
                        count = connection.execute(sql).fetchone()[0]
                        # Scan and join lower bounds without saved actuals.
                        bounds.append({**row, 'meta': {'best': {'val': count}}})
            workload, expressions, estimates = [root / name for name in
                                                 ('test-queries.jsonl', 'inputs.jsonl', 'bounds.jsonl')]
            workload.write_text(json.dumps({**definitions[-1], 'tag': '1'}))
            expressions.write_text('\n'.join(map(json.dumps, definitions)))
            estimates.write_text('\n'.join(map(json.dumps, bounds)))
            config_file = root / 'config.toml'
            config_file.write_text(f'''workload = "{workload}"
database = "{database}"
subexpressions = "{expressions}"
xbound_estimates = "{estimates}"
output = "{root / 'results'}"
threads = 1
modes = ["estimated", "clipped"]
''')
            with (patch.object(GlobalPaths, 'ESTIMATES_DIR', root / 'est'),
                  patch('build_probe_exp.utils.baselines.CACHE_ROOT', root / 'baselines'),
                  patch('build_probe_exp.run.get_sudo_password', return_value=None),
                  patch('build_probe_exp.run.clear_caches'),
                  contextlib.redirect_stdout(io.StringIO())):
                config = read_config(config_file)
                records = extract_config(config)
                self.assertTrue(all('act' not in r for r in records))
                require_actuals(config, records)  # No actual-mode gate.
                needed = {r['tag'] for r in records}
                selected_bounds = [r for r in bounds if r['tag'] in needed]
                estimates.write_text('\n'.join(map(json.dumps, selected_bounds)))
                results = run(config)
                self.assertEqual(results['status'], 'complete')
                self.assertEqual(results['settings']['prepared_modes'], ['estimated', 'clipped'])
                query = results['queries'][0]
                self.assertIsNone(query['expected_actual'])
                self.assertEqual(set(query['modes']), {'estimated', 'clipped'})
                sides = json.loads((config['output'] / 'test-build_probe_inputs.manifest.json').read_text())['sides']
                diagnostic = diagnostic_rows(records, selected_bounds, sides)
                flips = flip_summary(diagnostic, sides)
                self.assertEqual(flips['flips'], query['modes']['clipped']['flips'])
                self.assertEqual(flips['checked'], len(query['modes']['clipped']['decisions']))
                self.assertGreater(flips['checked'], 0)
                with self.assertRaisesRegex(ValueError, 'compute-acts.py'):
                    require_actuals({**config, 'modes': ['actual']}, records)
                with self.assertRaisesRegex(ValueError, 'Missing dataset-specific actuals'):
                    run({**config, 'output': root / 'actual-mode', 'modes': ['actual'], 'is_variant': False})

    def test_stock_duckdb_end_to_end_all_modes(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch('build_probe_exp.utils.baselines.CACHE_ROOT', Path(directory).resolve() / 'baselines'):
            root = Path(directory).resolve()
            database = root / 'test.duckdb'
            with duckdb.connect(str(database)) as connection:
                for table, size in [('a', 12), ('b', 8), ('c', 4)]:
                    connection.execute(f'CREATE TABLE {table} AS SELECT range%3 id FROM range({size})')
                expressions = []
                for size in range(1, 4):
                    for subset in itertools.combinations('abc', size):
                        conditions = [f'{a}.id={b}.id' for a, b in itertools.combinations(subset, 2)]
                        sql = 'SELECT count(*) FROM ' + ','.join(subset)
                        sql += (' WHERE ' + ' AND '.join(conditions)) if conditions else ''
                        actual = connection.execute(sql).fetchone()[0]
                        expressions.append({'tag': f'1->{len(expressions) + 1}', 'config': list(subset),
                                            'sql': sql + ';', 'act': actual})
            workload = root / 'test-queries.jsonl'
            workload.write_text('\n'.join(json.dumps({**expressions[-1], 'tag': tag})
                                          for tag in ['1', '2']))
            expressions += [{**row, 'tag': row['tag'].replace('1->', '2->')}
                            for row in expressions]
            actuals = root / 'actuals.jsonl'
            actuals.write_text('\n'.join(map(json.dumps, expressions)))
            bounds = root / 'bounds.jsonl'
            bounds.write_text('\n'.join(json.dumps({**row, 'meta': {'best': {'val': row['act']}}})
                                         for row in expressions))
            config_file = root / 'config.toml'
            config_file.write_text(f'''workload = "{workload}"
database = "{database}"
subexpressions = "{actuals}"
xbound_estimates = "{bounds}"
output = "{root / 'results'}"
threads = "all"
modes = ["clipped", "actual", "estimated"]
warmups = 1
repetitions = 2
''')
            with patch('build_probe_exp.utils.config.available_threads', return_value=2):
                config = read_config(config_file)
            self.assertEqual(config['threads'], 2)
            connections, events, timed_connections = [], [], []
            connect = duckdb.connect

            def track_connection(*args, **kwargs):
                connection = connect(*args, **kwargs)
                connections.append(connection)
                return connection

            def reset_caches(log_path, *, password):
                self.assertEqual(password, 'test-password')
                # Preparation and the preceding mode must release their DuckDB cache.
                with self.assertRaises(duckdb.ConnectionException):
                    connections[-1].execute('SELECT 1')
                events.append(log_path.name)

            def track_execute(connection, *args):
                timed_connections.append(connection)
                return execute_query(connection, *args)

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout), \
                    patch('build_probe_exp.run.get_sudo_password', return_value='test-password') as password, \
                    patch('build_probe_exp.run.clear_caches', side_effect=reset_caches), \
                    patch('build_probe_exp.run.duckdb.connect', side_effect=track_connection), \
                    patch('build_probe_exp.run.execute', side_effect=track_execute):
                results = run(config)
            password.assert_called_once()
            self.assertNotIn('test-password', (config['output'] / 'results.json').read_text())
            self.assertEqual(events, [f'{mode}_Q{tag}_{phase}_{rep}_drop_caches.log'
                                      for mode in ['estimated', 'actual', 'clipped']
                                      for phase, rep in [('warmups', 0), ('runs', 0), ('runs', 1)]
                                      for tag in ['1', '2']])
            self.assertEqual(len(connections), 19)
            measured_pairs = [c for i, c in enumerate(timed_connections) if i % 10 >= 2]
            for cold, warm in zip(measured_pairs[::2], measured_pairs[1::2]):
                self.assertIs(cold, warm)
            self.assertEqual([line for line in stdout.getvalue().splitlines()
                              if 'DuckDB confirmed threads=' in line], [
                f'[{phase}] DuckDB confirmed threads=2 (parallelism limit per query)'
                for phase in ['prepare'] + [m for m in ['estimated', 'actual', 'clipped'] for _ in range(6)]])
            measurements = [line.split(':')[0] for line in stdout.getvalue().splitlines()
                            if '] Q' in line]
            self.assertEqual(measurements, [
                f'[{mode}] Q{tag} {target} {repetition}'
                for mode in ['estimated', 'actual', 'clipped']
                for phase, repetition in [('warmups', 1), ('runs', 1), ('runs', 2)]
                for tag in ['1', '2']
                for target in ([phase, 'warm_runs'] if phase == 'runs' else [phase])])
            self.assertEqual(results['status'], 'complete')
            self.assertFalse(list(config['output'].glob('query_*')))
            self.assertFalse((config['output'] / 'optimized_plans').exists())
            self.assertEqual({p.name for p in (config['output'] / 'plans').iterdir()},
                             {'query_1', 'query_2'})
            for tag in ('1', '2'):
                self.assertEqual(
                    {p.name for p in (config['output'] / 'plans' / f'query_{tag}').iterdir()},
                    {'optimized_plan.json'} |
                    {name for mode in ('estimated', 'actual', 'clipped')
                     for name in (f'{mode}_plan.json', f'{mode}.sql')})
            self.assertEqual(results['settings']['effective_threads'], 2)
            for mode, summary in results['summary'].items():
                self.assertEqual(summary['successful_queries'], 2)
                self.assertGreater(summary['total_workload_time_s'], 0)
                self.assertTrue(results['queries'][0]['modes'][mode]['verified'])
                self.assertEqual(summary['warm']['time_status'], 'complete')
                exported = json.loads((config['output'] / 'plot_results.json').read_text())
                for row in exported['queries']:
                    self.assertEqual(len(row['modes'][mode]['runs']), 2)
                    self.assertEqual(len(row['modes'][mode]['warm_runs']), 2)
            self.assertEqual(results['summary']['estimated']['flips_vs_estimated'], 0)
            # All xBound arguments and bounds paths may change without retiming
            # the baselines. Current decisions must keep the new bounds.
            changed_bounds = root / 'other-bounds.jsonl'
            changed_bounds.write_text('\n'.join(json.dumps({**row, 'meta': {'best': {'val': 0}}})
                                               for row in expressions))
            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('build_probe_exp.run.get_sudo_password', return_value='test-password'),
                  patch('build_probe_exp.run.clear_caches') as resets,
                  patch('build_probe_exp.run.execute', wraps=execute_query) as measured):
                changed = run({**config, 'output': root / 'changed-xbound',
                               'xbound_estimates': changed_bounds,
                               'xbound_args': ['16', '10', '1024', '14', '10', '--certify-lp']})
            self.assertEqual(changed['settings']['measured_modes'], ['clipped'])
            self.assertEqual(resets.call_count, 6)
            self.assertEqual(measured.call_count, 10)  # Two queries: one warmup and two cold/warm pairs.
            for mode in ('estimated', 'actual'):
                self.assertTrue(changed['settings']['baseline_sources'][mode]['reused'])
                self.assertEqual(changed['summary'][mode], results['summary'][mode])
                for current, previous in zip(changed['queries'], results['queries']):
                    self.assertEqual(current['tag'], previous['tag'])
                    self.assertEqual(current['optimized_plan_sha256'], previous['optimized_plan_sha256'])
                    self.assertEqual(current['modes'][mode]['plan_sha256'], previous['modes'][mode]['plan_sha256'])
                    for current_run, previous_run in zip(current['modes'][mode]['runs'], previous['modes'][mode]['runs']):
                        self.assertEqual(current_run['execution_time_s'], previous_run['execution_time_s'])
                    plans = root / 'changed-xbound/plans' / f'query_{current["tag"]}'
                    self.assertEqual(fingerprint(json.loads((plans / 'optimized_plan.json').read_text())),
                                     current['optimized_plan_sha256'])
                    self.assertEqual(fingerprint(json.loads((plans / f'{mode}_plan.json').read_text())),
                                     current['modes'][mode]['plan_sha256'])
                    self.assertEqual((plans / f'{mode}.sql').read_text().split('\n', 1)[1].strip(),
                                     current['modes'][mode]['sql'])
            for decision in changed['queries'][0]['modes']['actual']['decisions']:
                for side in ('original_build', 'original_probe'):
                    if len(decision[side]['aliases']) > 1:
                        self.assertEqual(decision[side]['lower_bound_rows'], 0)
            exported = json.loads((root / 'changed-xbound/plot_results.json').read_text())
            self.assertEqual(exported['settings']['measured_modes'], ['clipped'])
            self.assertTrue(exported['settings']['baseline_sources']['actual']['reused'])
            for saved, current in zip(exported['queries'], changed['queries']):
                self.assertEqual(saved['optimized_plan_sha256'], current['optimized_plan_sha256'])
                for mode in ('estimated', 'actual', 'clipped'):
                    self.assertEqual(saved['modes'][mode]['plan_sha256'], current['modes'][mode]['plan_sha256'])

            # A changed extraction plan must fail before workload execution,
            # without overwriting the artifact that identified the mismatch.
            stale_output = root / 'stale-plan'
            stale_plan = stale_output / 'plans/query_1/optimized_plan.json'
            stale_plan.parent.mkdir(parents=True)
            stale_plan.write_text('[{"name": "different plan"}]')
            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('build_probe_exp.run.execute') as measured,
                  self.assertRaisesRegex(ValueError, 'optimized plan changed since input extraction')):
                run({**config, 'output': stale_output})
            measured.assert_not_called()
            self.assertEqual(json.loads(stale_plan.read_text()), [{'name': 'different plan'}])

            # Reuse also works when only baselines are requested, without sudo.
            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('build_probe_exp.run.get_sudo_password') as password,
                  patch('build_probe_exp.run.clear_caches') as resets,
                  patch('build_probe_exp.run.execute') as measured):
                baseline_only = run({**config, 'output': root / 'baseline-only',
                                     'modes': ['estimated', 'actual']})
            self.assertEqual(baseline_only['status'], 'complete')
            password.assert_not_called()
            resets.assert_not_called()
            measured.assert_not_called()

            # Timeouts remain reusable outcomes, including warmups and both
            # cache states, even though the workload summary stays incomplete.
            timeout = {'status': 'timeout', 'execution_time_s': config['timeout'],
                       'error': 'Query interrupted'}
            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('build_probe_exp.run.get_sudo_password', return_value='test-password'),
                  patch('build_probe_exp.run.clear_caches'),
                  patch('build_probe_exp.run.execute', side_effect=lambda *args: dict(timeout)) as measured):
                timed_out = run({**config, 'output': root / 'timeouts',
                                 'modes': ['estimated', 'actual']}, rerun_baselines=True)
            self.assertEqual(timed_out['status'], 'incomplete')
            self.assertEqual(measured.call_count, 20)
            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('build_probe_exp.run.get_sudo_password', return_value='test-password'),
                  patch('build_probe_exp.run.clear_caches') as resets,
                  patch('build_probe_exp.run.execute', wraps=execute_query) as measured):
                reused_timeouts = run({**config, 'output': root / 'reused-timeouts'})
            self.assertEqual(reused_timeouts['status'], 'incomplete')
            self.assertEqual(reused_timeouts['settings']['measured_modes'], ['clipped'])
            self.assertEqual(resets.call_count, 6)
            self.assertEqual(measured.call_count, 10)
            for mode in ('estimated', 'actual'):
                self.assertTrue(reused_timeouts['settings']['baseline_sources'][mode]['reused'])
                self.assertEqual(reused_timeouts['summary'][mode], timed_out['summary'][mode])
                for current, previous in zip(reused_timeouts['queries'], timed_out['queries']):
                    for phase in ('warmups', 'runs', 'warm_runs'):
                        self.assertEqual(current['modes'][mode][phase], previous['modes'][mode][phase])

            # Explicit refresh and different execution settings require timing.
            for name, overrides, refresh in [('refresh', {}, True), ('threads', {'threads': 1}, False)]:
                with (contextlib.redirect_stdout(io.StringIO()),
                      patch('build_probe_exp.run.get_sudo_password', return_value='test-password'),
                      patch('build_probe_exp.run.clear_caches') as resets):
                    fresh = run({**config, **overrides, 'output': root / name}, rerun_baselines=refresh)
                self.assertEqual(fresh['settings']['measured_modes'], ['estimated', 'actual', 'clipped'])
                self.assertEqual(resets.call_count, 18)
                self.assertTrue(all(not source['reused']
                                    for source in fresh['settings']['baseline_sources'].values()))
            with self.assertRaisesRegex(ValueError, 'already exists'):
                run(config)
            with contextlib.redirect_stdout(io.StringIO()), \
                    patch('build_probe_exp.run.get_sudo_password') as password, \
                    patch('build_probe_exp.run.clear_caches') as reset:
                prepared = run({**config, 'output': root / 'prepared'}, prepare_only=True)
                reset.assert_not_called()
                password.assert_not_called()
                self.assertEqual(prepared['status'], 'prepared')
            with contextlib.redirect_stdout(io.StringIO()), \
                    patch('build_probe_exp.run.get_sudo_password', return_value='test-password'), \
                    patch('build_probe_exp.run.clear_caches', side_effect=OSError('denied')):
                with self.assertRaisesRegex(OSError, 'denied'):
                    run({**config, 'output': root / 'failed'}, rerun_baselines=True)
            failed = json.loads((root / 'failed/results.json').read_text())
            self.assertEqual(failed['status'], 'error')
            self.assertTrue(all(not entry['runs'] for row in failed['queries']
                                for entry in row['modes'].values()))
            partial_run = {'status': 'ok', 'execution_time_s': .01, 'result_digest': 'partial'}
            cancelled_config = {**config, 'output': root / 'cancelled', 'warmups': 0, 'repetitions': 1}
            with contextlib.redirect_stdout(io.StringIO()), \
                    patch('build_probe_exp.run.get_sudo_password', return_value='test-password'), \
                    patch('build_probe_exp.run.clear_caches') as resets, \
                    patch('build_probe_exp.run.execute', side_effect=[partial_run, KeyboardInterrupt]) as execute:
                with self.assertRaises(KeyboardInterrupt):
                    run(cancelled_config)
            saved = json.loads((root / 'cancelled/results.json').read_text())
            self.assertEqual(saved['status'], 'interrupted')
            self.assertIn('finished_at', saved['settings'])
            self.assertEqual(execute.call_count, 2)
            resets.assert_called_once()
            self.assertEqual(len(saved['queries'][0]['modes']['estimated']['runs']), 1)
            self.assertFalse(saved['queries'][1]['modes']['estimated']['runs'])
            self.assertTrue(all(not row['modes'][mode]['runs'] for row in saved['queries']
                                for mode in ['actual', 'clipped']))

            # Exercise real replay on macOS without mocking the cache helper.
            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('global_utils.cache.platform.system', return_value='Darwin'),
                  patch('global_utils.cache.getpass.getpass') as prompt,
                  patch('global_utils.cache.subprocess.run') as command):
                mac_config = {**config, 'output': root / 'macos', 'warmups': 0, 'repetitions': 1}
                mac_results = run(mac_config)
                self.assertEqual(mac_results['status'], 'complete')
                self.assertIn('cache clearing skipped on macOS', mac_results['settings']['cache_policy'])
                prompt.assert_not_called()
                command.assert_not_called()
                for mode in ('estimated', 'actual', 'clipped'):
                    self.assertEqual(mac_results['summary'][mode]['successful_queries'], 2)
                    self.assertIn('skipped on macOS',
                                  (mac_config['output'] / f'{mode}_Q1_runs_0_drop_caches.log').read_text())


if __name__ == '__main__':
    unittest.main()
