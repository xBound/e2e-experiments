"""Exercise three-policy suites, optional limits, isolation, and unbiased summaries."""

import contextlib
import copy
import csv
import hashlib
import io
import json
from pathlib import Path
import socket
import shutil
import tempfile
import unittest
from unittest.mock import patch

from spilling_exp import run, run_query_suite as suite
from spilling_exp.utils.worker import execute_in_process
from spilling_exp.utils.trial_cache import TrialCache


class QuerySuiteTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.source = self.root / 'saved.json'
        self.source.write_text(json.dumps({'settings': {'threads': 1, 'database': 'db.duckdb',
            'disabled_optimizers': [], 'spill_direct_io': True}, 'queries': [{'tag': '8', 'sql': 'SELECT 1',
                'reference': {'status': 'ok', 'plan_signature': 'saved-plan'},
                'runs': {policy: {'memory_limit_bytes': budget, 'status': 'oom' if policy == 'actual' else 'ok'}
                         for policy, budget in zip(suite.POLICIES, (100, 200, 150))}}]}))
        self.config = self.root / 'suite.toml'
        self.config.write_text('source_results = ' + json.dumps(str(self.source)) + '\n'
            'repeats = 1\ntimeout = 30\n')
        self.cases = suite.load_cases(self.config)

    def test_saved_budgets_are_used_even_when_previous_actual_was_killed(self):
        self.assertEqual(self.cases[0]['query']['budgets'], {'estimated': 100, 'actual': 200, 'clipped': 150})
        saved = json.loads(self.source.read_text())
        saved['queries'][0]['runs']['actual'].pop('memory_limit_bytes')
        self.source.write_text(json.dumps(saved))
        with self.assertRaisesRegex(ValueError, 'saved budgets'):
            suite.load_cases(self.config)


    def test_selection_uses_budget_increase_regardless_of_previous_outcome(self):
        saved = json.loads(self.source.read_text())
        template = saved['queries'][0]
        saved['queries'] = []
        # Include both slower and previously failed clipped executions; exclude
        # faster runs with identical budgets and queries whose budget decreased.
        for tag, estimated, clipped, status, seconds in (
                ('11', 100, 150, 'ok', 20), ('10', 100, 150, 'oom', None), ('2', 100, 101, 'ok', 20),
                ('3', 100, 100, 'ok', 1), ('4', 100, 90, 'ok', 1)):
            query = json.loads(json.dumps(template))
            query['tag'] = tag
            query['runs']['estimated'].update(memory_limit_bytes=estimated, status='ok', execution_time_s=10)
            query['runs']['clipped'].update(memory_limit_bytes=clipped, status=status, execution_time_s=seconds)
            saved['queries'].append(query)
        self.source.write_text(json.dumps(saved))
        cases = suite.load_cases(self.config)
        self.assertEqual([case['query']['tag'] for case in cases], ['10', '11', '2'])
        self.assertTrue(all(case['selection'] == 'clipped_budget_gt_estimated' for case in cases))
        # Explicit tags can still select unchanged-budget controls.
        cases = suite.load_cases(self.config, query_tags=['3'])
        self.assertEqual([case['query']['tag'] for case in cases], ['3'])
        self.assertEqual(cases[0]['selection'], 'explicit_query_tags')

    def test_empty_selection_and_invalid_explicit_tags_are_reported(self):
        saved = json.loads(self.source.read_text())
        saved['queries'][0]['runs']['clipped']['memory_limit_bytes'] = 100
        self.source.write_text(json.dumps(saved))
        with self.assertRaisesRegex(ValueError, 'No queries selected'):
            suite.load_cases(self.config)
        for tags in ([], ['8', '8'], ['']):
            with self.subTest(tags=tags), self.assertRaisesRegex(ValueError, 'unique nonempty'):
                suite.load_cases(self.config, query_tags=tags)
        with self.assertRaisesRegex(ValueError, 'unknown query tags'):
            suite.load_cases(self.config, query_tags=['99'])

    def test_prepared_predictions_select_without_any_saved_executions(self):
        saved = json.loads(self.source.read_text())
        saved.update(status='budgets_ready')
        saved['settings'].update(budgets_only=True, memory_overhead=.1, minimum_memory_bytes=120)
        query = saved['queries'][0]
        query.pop('runs')
        query['predicted_memory_bytes'] = dict(zip(suite.POLICIES, (100, 200, 150)))
        self.source.write_text(json.dumps(saved))
        cases = suite.load_cases(self.config)
        self.assertEqual(cases[0]['query']['budgets'], {'estimated': 120, 'actual': 221, 'clipped': 165})
        query['predicted_memory_bytes']['clipped'] = 101
        self.source.write_text(json.dumps(saved))
        with self.assertRaisesRegex(ValueError, 'No queries selected'):
            suite.load_cases(self.config)


    def test_workload_median_uses_repeat_totals_and_keeps_failures_unknown(self):
        cases = [{**self.cases[0], 'repeats': 3, 'query': {**self.cases[0]['query'], 'tag': tag}}
                 for tag in ('8', '9')]
        trials = [{'query_tag': tag, 'condition': 'direct_io', 'policy': policy, 'repeat': repeat,
                   'status': 'ok', 'execution_time_s': seconds, 'read_bytes': seconds * 10}
                  for tag, times in (('8', (1, 100, 2)), ('9', (100, 1, 2)))
                  for repeat, seconds in enumerate(times, 1) for policy in suite.POLICIES]
        totals, summaries = suite.workload_rows(trials, cases)
        self.assertEqual([row['execution_time_s'] for row in totals[:3]], [101, 101, 4])
        self.assertEqual(summaries[0]['median_execution_time_s'], 101)
        self.assertEqual(summaries[0]['median_read_bytes'], 1010)
        self.assertIsNone(summaries[0]['median_total_spill_bytes_written'])
        trials[0]['status'] = 'oom'
        totals, summaries = suite.workload_rows(trials, cases)
        self.assertFalse(summaries[0]['complete'])
        self.assertIsNone(summaries[0]['median_execution_time_s'])
        self.assertIsNone(totals[0]['read_bytes'])

    def test_dry_run_needs_no_sudo_engine_verification_or_execution(self):
        with (patch.object(suite, 'execute_suite') as execute, patch.object(suite, 'check_sources') as check,
              patch.object(run, 'get_sudo_password') as sudo, contextlib.redirect_stdout(io.StringIO()) as output):
            suite.cli([str(self.config), '--dry-run'])
        execute.assert_not_called()
        check.assert_not_called()
        sudo.assert_not_called()
        self.assertIn('3 trials; direct spill I/O', output.getvalue())
        self.assertIn('fixed policy order: estimated -> actual -> clipped.', output.getvalue())
        self.assertIn(str(suite.suite_directory(self.cases)), output.getvalue())

    def test_output_names_track_parameters_and_ignore_collection_metadata(self):
        case = self.cases[0]
        case['settings'].update(duckdb_version='1.5.6', memory_overhead=0.1,
            xbound_estimates='/est/joblight-build_subplans_host=hausberg_parts=16_ns=1.jsonl')
        original = suite.suite_directory(self.cases)
        self.assertIn('query-suite/duckdb-1.5.6_threads=1_direct-io/parts=16_ns=1/', str(original))
        self.assertIn('overhead=0.1_min=1B_repeats=1_timeout=30s_queries=increased_', original.name)
        case['source_sha256'] = 'new-source-collection'
        self.assertEqual(suite.suite_directory(self.cases), original)
        for field, value in (('repeats', 2), ('timeout', 60), ('selection', 'explicit_query_tags')):
            previous = case[field]
            case[field] = value
            self.assertNotEqual(suite.suite_directory(self.cases), original)
            case[field] = previous
        case['query']['budgets']['clipped'] += 1
        self.assertNotEqual(suite.suite_directory(self.cases), original)

    def test_replacement_protects_inputs_and_unrelated_directories(self):
        for directory in (self.root, self.root / 'unrelated'):
            directory.mkdir(exist_ok=True)
            with self.subTest(directory=directory), self.assertRaisesRegex(ValueError, 'Refusing'):
                suite.prepare_output(self.cases, directory)
        self.assertTrue(self.source.is_file())

    def test_rerun_replaces_previous_trials_and_stale_artifacts(self):
        output = suite.suite_directory(self.cases)
        with (patch.object(suite, 'check_sources', return_value={}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=self.fake_execute),
              contextlib.redirect_stdout(io.StringIO())):
            suite.execute_suite(self.cases, output)
            stale = output / 'q-old' / 'profile.json'
            stale.parent.mkdir()
            stale.write_text('{}')
            suite.execute_suite(self.cases, output)
        self.assertFalse(stale.exists())
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['status'], 'ok')
        self.assertEqual(len(saved['trials']), 3)
        self.assertTrue(self.source.is_file())


    def fake_execute(self, query, database, memory, threads, directory, timeout, optimizers, **kwargs):
        self.assertFalse(kwargs['capture_hash_memory'])
        self.assertTrue(kwargs['capture_result_hash'])
        self.assertEqual(kwargs['expected_plan_signature'], 'saved-plan')
        Path(directory).resolve().mkdir()
        return {'status': 'ok', 'execution_time_s': 10, 'process_cpu_time_s': 8,
                'plan_signature': 'saved-plan', 'result_sha256': 'same-answer',
                'total_spill_bytes_read': 20, 'total_spill_bytes_written': 30,
                'process_io_delta_query': {'read_bytes': 7, 'write_bytes': 9, 'cancelled_write_bytes': 0},
                'peak_temp_storage_bytes': 10, 'peak_rss_bytes': 1000, 'spill_direct_io': True, 'spilled': True}

    def execute_cached_suite(self, cases, output):
        with (patch.object(suite, 'check_sources', return_value={'native_sha256': 'engine-a'}),
              patch.object(run, 'get_sudo_password', return_value=None) as sudo,
              patch.object(run, 'clear_caches') as reset,
              patch.object(suite, 'execute_in_process', side_effect=self.fake_execute) as worker,
              contextlib.redirect_stdout(io.StringIO()) as messages):
            suite.execute_suite(cases, output)
        return worker, sudo, reset, messages.getvalue()

    def test_xbound_changes_reuse_estimated_actual_and_execute_changed_clipped(self):
        self.execute_cached_suite(self.cases, self.root / 'first')
        changed = copy.deepcopy(self.cases)
        changed[0]['settings'].update(xbound_estimates='parts=8_theta=16.jsonl',
                                     xbound_estimates_sha256='changed-estimates')
        changed[0]['query']['budgets']['clipped'] = 175
        worker, _, reset, messages = self.execute_cached_suite(changed, self.root / 'second')
        self.assertEqual(worker.call_count, 1)
        self.assertEqual(worker.call_args.args[2], 175)
        self.assertEqual(reset.call_count, 1)
        self.assertIn('[Q8 01 est] execution=10.00s; DuckDB=0.00 MiB; reused', messages)
        self.assertIn('[Q8 01 act] execution=10.00s; DuckDB=0.00 MiB; reused', messages)
        self.assertIn('[Q8 01 cli] execution=--; DuckDB=0.00 MiB; running', messages)
        saved = json.loads((self.root / 'second/results.json').read_text())
        self.assertEqual(saved['reused_trials'], 2)
        self.assertEqual(saved['executed_trials'], 1)
        self.assertTrue(all(row['complete'] for row in saved['summary']))

    def test_same_settings_reuse_every_trial_without_sudo_or_workers(self):
        output = self.root / 'same'
        self.execute_cached_suite(self.cases, output)
        worker, sudo, reset, _ = self.execute_cached_suite(self.cases, output)
        worker.assert_not_called()
        sudo.assert_not_called()
        reset.assert_not_called()
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['reused_trials'], 3)
        self.assertTrue(all(Path(row['directory']).is_dir() for row in saved['trials']))

    def test_legacy_cached_rows_and_fresh_rows_keep_new_csv_columns(self):
        self.execute_cached_suite(self.cases, self.root / 'first')
        cache = TrialCache(self.root / 'trial-cache')
        for policy in ('estimated', 'actual'):
            row = cache.lookup(self.cases[0], policy, 1, {'native_sha256': 'engine-a'})
            directory = Path(row['directory'])
            path = directory.parent / 'entry.json'
            entry = json.loads(path.read_text())
            entry['row'].pop('starting_budget_bytes')
            path.write_text(json.dumps(entry))
            path = directory / 'measurement.json'
            measurement = json.loads(path.read_text())
            measurement.pop('starting_budget_bytes')
            path.write_text(json.dumps(measurement))
        self.cases[0]['query']['budgets']['clipped'] = 175
        output = self.root / 'mixed'
        worker, _, _, _ = self.execute_cached_suite(self.cases, output)
        self.assertEqual(worker.call_count, 1)
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['status'], 'ok')
        self.assertEqual(saved['reused_trials'], 2)
        with (output / 'trials.csv').open(newline='') as file:
            rows = list(csv.DictReader(file))
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]['starting_budget_bytes'], '')
        self.assertEqual(rows[2]['starting_budget_bytes'], '175')
        self.assertEqual(rows[2]['budget_bytes'], '175')

    def test_more_repetitions_only_execute_missing_trials(self):
        self.execute_cached_suite(self.cases, self.root / 'first')
        self.cases[0]['repeats'] = 2
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'second')
        self.assertEqual(worker.call_count, 3)
        saved = json.loads((self.root / 'second/results.json').read_text())
        self.assertEqual(saved['reused_trials'], 3)
        self.assertEqual(len(saved['trials']), 6)
        self.assertTrue(all(row['complete'] for row in saved['summary']))

    def test_execution_identity_changes_invalidate_cache(self):
        self.execute_cached_suite(self.cases, self.root / 'first')
        engine = {'native_sha256': 'engine-a'}
        cache = TrialCache(self.root / 'trial-cache')
        self.assertIsNotNone(cache.lookup(self.cases[0], 'estimated', 1, engine))
        for section, key, value in (
                ('query', 'sql', 'SELECT 2'), ('query', 'plan_signature', 'changed'),
                ('settings', 'database', 'other.duckdb'),
                ('settings', 'database_mtime_ns', 12), ('settings', 'hostname', 'other-host'),
                ('settings', 'disabled_optimizers', ['other']),
                ('settings', 'memory_overhead', .1)):
            case = copy.deepcopy(self.cases[0])
            case[section][key] = value
            with self.subTest(key=key):
                self.assertIsNone(cache.lookup(case, 'estimated', 1, engine))
        case = copy.deepcopy(self.cases[0])
        case['timeout'] += 1
        self.assertIsNone(cache.lookup(case, 'estimated', 1, engine))
        case = copy.deepcopy(self.cases[0])
        case['reference_result_sha256'] = 'wrong-answer'
        self.assertIsNone(cache.lookup(case, 'estimated', 1, engine))
        self.assertIsNone(cache.lookup(self.cases[0], 'estimated', 1, {'native_sha256': 'other'}))

    def test_historical_suites_seed_collection_before_output_replacement(self):
        output = suite.suite_directory(self.cases)
        self.execute_cached_suite(self.cases, output)
        shutil.rmtree(self.root / 'trial-cache')
        worker, _, _, messages = self.execute_cached_suite(self.cases, output)
        worker.assert_not_called()
        self.assertIn('imported 3 successful historical trials', messages)

    def test_missing_cached_artifacts_rerun_only_that_trial(self):
        self.execute_cached_suite(self.cases, self.root / 'first')
        cache = TrialCache(self.root / 'trial-cache')
        row = cache.lookup(self.cases[0], 'actual', 1, {'native_sha256': 'engine-a'})
        (Path(row['directory']) / 'measurement.json').unlink()
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'second')
        self.assertEqual(worker.call_count, 1)
        self.assertEqual(worker.call_args.args[2], 200)

    def test_oom_doubles_budget_and_successful_retry_is_reused(self):
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            if args[2] == 100:
                result.update(status='oom', execution_time_s=None)
            return result
        with (patch.object(suite, 'check_sources', return_value={'native_sha256': 'engine-a'}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=execute),
              contextlib.redirect_stdout(io.StringIO())):
            suite.execute_suite(self.cases, self.root / 'first')
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'second')
        worker.assert_not_called()
        saved = json.loads((self.root / 'second/results.json').read_text())
        self.assertEqual(saved['status'], 'ok')
        self.assertEqual(saved['reused_trials'], 3)
        estimated = saved['trials'][0]
        self.assertEqual(estimated['initial_budget_bytes'], 100)
        self.assertEqual(estimated['budget_bytes'], 200)
        self.assertEqual(estimated['oom_retries'], 1)

    def test_multiple_ooms_report_only_success_metrics_and_keep_cache_resets_separate(self):
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            if 'estimated' in str(args[4]) and args[2] < 400:
                result.update(status='error', error_type='OutOfMemoryException',
                              execution_time_s=999, total_spill_bytes_written=999,
                              process_cpu_time_s=999, peak_rss_bytes=99999,
                              process_io_delta_query={'read_bytes': 999, 'write_bytes': 999})
            return result
        output = self.root / 'retry'
        with (patch.object(suite, 'check_sources', return_value={'native_sha256': 'engine-a'}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches') as reset,
              patch.object(suite, 'device_io', side_effect=[{'d': {'write_bytes': n}}
                  for n in (0, 999, 999, 1998, 1998, 2001, 2001, 2004, 2004, 2007)]),
              patch.object(suite, 'execute_in_process', side_effect=execute) as worker,
              contextlib.redirect_stdout(io.StringIO())):
            suite.execute_suite(self.cases, output)
        self.assertEqual([c.args[2] for c in worker.call_args_list], [100, 200, 400, 200, 150])
        self.assertEqual(reset.call_count, 5)
        self.assertEqual(len({c.args[4] for c in worker.call_args_list}), 5)
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(len(saved['trials']), 3)
        self.assertEqual(saved['executed_trials'], 3)
        estimated = saved['trials'][0]
        self.assertEqual(estimated['oom_retries'], 2)
        self.assertEqual(estimated['budget_bytes'], 400)
        for row in saved['trials']:
            self.assertEqual(row['status'], 'ok')
            self.assertEqual(row['execution_time_s'], 10)
            self.assertEqual(row['total_spill_bytes_written'], 30)
            self.assertEqual(row['read_bytes'], 7)
        measurement = json.loads((Path(estimated['directory']) / 'measurement.json').read_text())
        self.assertEqual(measurement['device_io_delta'], {'d': {'write_bytes': 3}})
        self.assertEqual(saved['summary'][0]['median_execution_time_s'], 10)
        self.assertEqual(saved['workload_summary'][0]['median_total_spill_bytes_written'], 30)
        portable = json.loads((output / 'plot_results.json').read_text())
        self.assertTrue(all(row['status'] == 'ok' for row in portable['trials']))
        self.assertEqual(portable['trials'][0]['budget_bytes'], 400)
        # Successful retry artifacts can be imported even after the cache is lost.
        shutil.rmtree(self.root / 'trial-cache')
        worker, _, _, _ = self.execute_cached_suite(self.cases, output)
        worker.assert_not_called()

    def test_timeout_is_not_doubled_or_reported_as_a_successful_trial(self):
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            result.update(status='timeout', error_type='WorkerTimeout', error='timed out')
            return result
        output = self.root / 'timeout'
        with (patch.object(suite, 'check_sources', return_value={}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=execute) as worker,
              contextlib.redirect_stdout(io.StringIO())):
            with self.assertRaisesRegex(RuntimeError, 'timed out'):
                suite.execute_suite(self.cases, output)
        self.assertEqual(worker.call_count, 1)
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['status'], 'failed')
        self.assertEqual(saved['trials'], [])

    def test_later_repetitions_start_at_successful_policy_budget(self):
        self.cases[0]['repeats'] = 3
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            if args[2] == 100:
                result.update(status='oom', error_type='OutOfMemoryException')
            return result
        with (patch.object(suite, 'check_sources', return_value={'native_sha256': 'engine-a'}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=execute) as worker,
              contextlib.redirect_stdout(io.StringIO())):
            suite.execute_suite(self.cases, self.root / 'repetitions')
        self.assertEqual([c.args[2] for c in worker.call_args_list],
                         [100, 200, 200, 150, 200, 200, 150, 200, 200, 150])
        saved = json.loads((self.root / 'repetitions/results.json').read_text())
        rows = [r for r in saved['trials'] if r['policy'] == 'estimated']
        self.assertEqual([r['budget_bytes'] for r in rows], [200, 200, 200])
        self.assertEqual([r['starting_budget_bytes'] for r in rows], [100, 200, 200])
        self.assertEqual([r['oom_retries'] for r in rows], [1, 0, 0])
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'reused-repetitions')
        worker.assert_not_called()

    def test_cached_success_sets_starting_limit_for_new_repetitions(self):
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            if args[2] == 100:
                result.update(status='oom', error_type='OutOfMemoryException')
            return result
        with (patch.object(suite, 'check_sources', return_value={'native_sha256': 'engine-a'}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=execute),
              contextlib.redirect_stdout(io.StringIO())):
            suite.execute_suite(self.cases, self.root / 'first')
        self.cases[0]['repeats'] = 3
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'extended')
        self.assertEqual([c.args[2] for c in worker.call_args_list], [200, 200, 150, 200, 200, 150])
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'extended-again')
        worker.assert_not_called()

    def test_later_oom_doubles_the_carried_limit_and_updates_next_repetition(self):
        self.cases[0]['repeats'] = 3
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            name = Path(args[4]).name
            if args[2] == 100 or (name.startswith('02-estimated') and args[2] == 200):
                result.update(status='oom', error_type='OutOfMemoryException')
            return result
        with (patch.object(suite, 'check_sources', return_value={'native_sha256': 'engine-a'}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=execute) as worker,
              contextlib.redirect_stdout(io.StringIO())):
            suite.execute_suite(self.cases, self.root / 'later-oom')
        self.assertEqual([c.args[2] for c in worker.call_args_list if 'estimated' in str(c.args[4])],
                         [100, 200, 200, 400, 400])
        saved = json.loads((self.root / 'later-oom/results.json').read_text())
        rows = [r for r in saved['trials'] if r['policy'] == 'estimated']
        self.assertEqual([r['starting_budget_bytes'] for r in rows], [100, 200, 400])
        self.assertEqual([r['oom_retries'] for r in rows], [1, 1, 0])
        self.assertEqual([r['budget_bytes'] for r in rows], [200, 400, 400])

    def test_cache_rejects_retry_budget_that_disagrees_with_measurement(self):
        self.execute_cached_suite(self.cases, self.root / 'first')
        cache = TrialCache(self.root / 'trial-cache')
        row = cache.lookup(self.cases[0], 'estimated', 1, {'native_sha256': 'engine-a'})
        path = Path(row['directory']).parent / 'entry.json'
        entry = json.loads(path.read_text())
        entry['row'].update(budget_bytes=200, oom_retries=1)
        path.write_text(json.dumps(entry))
        self.assertIsNone(cache.lookup(self.cases[0], 'estimated', 1, {'native_sha256': 'engine-a'}))

    def test_lower_budget_cached_repetitions_are_replaced_after_higher_success(self):
        self.cases[0]['repeats'] = 3
        self.execute_cached_suite(self.cases, self.root / 'first')
        cache = TrialCache(self.root / 'trial-cache')
        first = cache.lookup(self.cases[0], 'estimated', 1, {'native_sha256': 'engine-a'})
        directory = Path(first['directory'])
        path = directory.parent / 'entry.json'
        entry = json.loads(path.read_text())
        entry['row'].update(budget_bytes=200, oom_retries=1)
        path.write_text(json.dumps(entry))
        path = directory / 'measurement.json'
        measurement = json.loads(path.read_text())
        measurement.update(memory_limit_bytes=200, oom_retries=1)
        path.write_text(json.dumps(measurement))
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'higher')
        self.assertEqual([c.args[2] for c in worker.call_args_list], [200, 200])
        saved = json.loads((self.root / 'higher/results.json').read_text())
        estimated = [row for row in saved['trials'] if row['policy'] == 'estimated']
        self.assertEqual([row['budget_bytes'] for row in estimated], [200, 200, 200])
        worker, _, _, _ = self.execute_cached_suite(self.cases, self.root / 'higher-again')
        worker.assert_not_called()

    def test_suite_preserves_inputs_and_writes_all_policies_to_fresh_outputs(self):
        before = self.source.read_bytes()
        events = []
        def reset(*args, **kwargs):
            events.append('reset')
        def execute(*args, **kwargs):
            events.append('execute')
            return self.fake_execute(*args, **kwargs)
        with (patch.object(suite, 'check_sources', return_value={}),
              patch.object(run, 'get_sudo_password', return_value=None),
              patch.object(run, 'clear_caches', side_effect=reset),
              patch.object(suite, 'execute_in_process', side_effect=execute) as worker,
              contextlib.redirect_stdout(io.StringIO())):
            output = suite.execute_suite(self.cases, self.root / 'output')
        self.assertEqual(before, self.source.read_bytes())
        self.assertEqual(events, ['reset', 'execute'] * 3)
        self.assertEqual(worker.call_count, 3)
        self.assertEqual([call.args[2] for call in worker.call_args_list], [100, 200, 150])
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['status'], 'ok')
        self.assertTrue(all(row['complete'] for row in saved['summary']))
        self.assertTrue((output / 'trials.csv').exists())
        self.assertTrue((output / 'summary.csv').exists())
        portable = json.loads((output / 'plot_results.json').read_text())
        self.assertEqual(portable['status'], saved['status'])
        for key in ('summary', 'workload_trials', 'workload_summary'):
            self.assertEqual(portable[key], saved[key])
        self.assertEqual(portable['cases'][0]['query']['budgets'], self.cases[0]['query']['budgets'])
        self.assertNotIn('settings', portable['cases'][0])
        self.assertNotIn('sql', portable['cases'][0]['query'])
        for compact, original in zip(portable['trials'], saved['trials']):
            self.assertNotIn('directory', compact)
            self.assertEqual(compact['execution_time_s'], original['execution_time_s'])
            self.assertEqual(compact['total_spill_bytes_written'], original['total_spill_bytes_written'])


    def test_paired_ratio_is_median_of_pairs_and_failed_trials_are_not_dropped(self):
        self.cases[0]['repeats'] = 2
        rows = [{'query_tag': '8', 'condition': 'direct_io', 'repeat': repeat, 'policy': policy,
                 'status': 'ok', 'execution_time_s': seconds}
                for repeat, times in ((1, (10, 7, 8)), (2, (20, 12, 10)))
                for policy, seconds in zip(suite.POLICIES, times)]
        clipped = next(row for row in suite.summary_rows(rows, self.cases) if row['policy'] == 'clipped')
        self.assertEqual(clipped['median_paired_ratio_to_estimated'], .65)
        rows[-1]['status'] = 'oom'
        clipped = next(row for row in suite.summary_rows(rows, self.cases) if row['policy'] == 'clipped')
        self.assertFalse(clipped['complete'])
        self.assertIsNone(clipped['median_paired_ratio_to_estimated'])


    def test_answer_mismatch_stops_and_saves_the_failed_suite(self):
        def execute(*args, **kwargs):
            result = self.fake_execute(*args, **kwargs)
            if args[2] == 150:
                result['result_sha256'] = 'wrong-answer'
            return result
        output = self.root / 'mismatch'
        with (patch.object(suite, 'check_sources', return_value={}),
              patch.object(run, 'get_sudo_password', return_value=None), patch.object(run, 'clear_caches'),
              patch.object(suite, 'execute_in_process', side_effect=execute), contextlib.redirect_stdout(io.StringIO())):
            with self.assertRaisesRegex(RuntimeError, 'answers differ'):
                suite.execute_suite(self.cases, output)
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['status'], 'failed')
        self.assertEqual(len(saved['trials']), 2)
        self.assertTrue(all(row['status'] == 'ok' for row in saved['trials']))
        portable = json.loads((output / 'plot_results.json').read_text())
        self.assertEqual(portable['status'], 'failed')
        self.assertEqual(len(portable['trials']), 2)
        measurement = json.loads((output / 'q8/direct_io/01-clipped/measurement.json').read_text())
        self.assertEqual(measurement['error_type'], 'AnswerValidationError')

    def test_different_plan_is_rejected_before_execution_timing(self):
        database = self.root / 'plan.duckdb'
        with run.duckdb.connect(str(database)):
            pass
        result = run.execute_query({'sql': 'SELECT 42'}, str(database), 64 * 2**20, 1,
            str(self.root / 'bad-plan'), 30, expected_plan_signature='different-plan', capture_result_hash=True)
        self.assertEqual(result['status'], 'error')
        self.assertIn('differs from the saved plan', result['error'])
        self.assertIsNone(result['execution_time_s'])
        self.assertNotIn('result_sha256', result)


    def test_two_repeats_use_three_direct_io_policies(self):
        self.config.write_text(self.config.read_text().replace('repeats = 1', 'repeats = 2'))
        with (patch.object(suite, 'execute_suite') as execute,
              contextlib.redirect_stdout(io.StringIO()) as output):
            suite.cli([str(self.config), '--dry-run'])
        execute.assert_not_called()
        self.assertIn('6 trials; direct spill I/O', output.getvalue())
        self.assertEqual(suite.trial_order(), ['estimated', 'actual', 'clipped'])

    def test_unknown_config_is_rejected(self):
        original = self.config.read_text()
        for key in ('unsupported_option',):
            self.config.write_text(original + key + ' = "512MiB"\n')
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'unknown='):
                suite.load_cases(self.config)

    def test_experiment_and_shared_config_repeats(self):
        self.config.write_text('workload = "joblight-queries"\nreference_memory = "80%"\n'
            'policies = ["estimated", "actual", "clipped"]\nxbound_estimates = "/unused.jsonl"\n'
            'repeats = 2\ntimeout = 30\n')
        self.assertEqual(suite.load_cases(self.config, source_override=self.source)[0]['repeats'], 2)
        shared = self.config.parent / 'query_suite' / self.config.name
        shared.parent.mkdir()
        shared.write_text('source_results = "/unused.json"\nrepeats = 3\ntimeout = 40\n')
        case = suite.load_cases(self.config, source_override=self.source)[0]
        self.assertEqual((case['config'], case['repeats'], case['timeout']), (str(shared), 3, 40))

    @unittest.skipUnless((Path(run._duckdb.__file__).parent / 'hash_memory_build.json').is_file(), 'requires patched direct-I/O DuckDB')
    def test_source_requires_new_engine_and_io_mode(self):
        case = self.cases[0]
        case['settings'].update(hostname=socket.gethostname(), spill_direct_io=False)
        with self.assertRaisesRegex(ValueError, 'old I/O mode'):
            suite.check_sources([case])
        case['settings'].update(spill_direct_io=True, duckdb_native_sha256='old')
        with self.assertRaisesRegex(ValueError, 'engine differs'):
            suite.check_sources([case])

    @unittest.skipUnless((Path(run._duckdb.__file__).parent / 'hash_memory_build.json').is_file(), 'requires patched direct-I/O DuckDB')
    def test_real_suite_uses_two_repeats_fresh_workers_and_direct_spills(self):
        database = self.root / 'real.duckdb'
        with run.duckdb.connect(str(database)):
            pass
        sql = 'SELECT count(*) FROM range(2000000) a(i) JOIN range(2000000) b(j) ON i=j'
        reference = run.execute_query({'tag': '8', 'sql': sql}, str(database), 128 * 2**20,
            1, self.root / 'reference', 30, capture_result_hash=True, spill_direct_io=True)
        self.assertEqual(reference['status'], 'ok', reference.get('error'))
        digest = hashlib.sha256(Path(run._duckdb.__file__).read_bytes()).hexdigest()
        case = self.cases[0]
        case.update(repeats=2, reference_result_sha256=reference['result_sha256'],
            settings={'hostname': socket.gethostname(), 'threads': 1, 'spill_direct_io': True,
                      'database': str(database), 'disabled_optimizers': [], 'duckdb_native_sha256': digest})
        case['query'].update(sql=sql, plan_signature=reference['plan_signature'],
                             budgets={policy: 32 * 2**20 for policy in suite.POLICIES})
        with (patch.object(run, 'clear_caches'), patch.object(run, 'get_sudo_password', return_value=None),
              contextlib.redirect_stdout(io.StringIO())):
            output = suite.execute_suite([case], self.root / 'real-suite')
        saved = json.loads((output / 'results.json').read_text())
        self.assertEqual(saved['status'], 'ok')
        self.assertEqual(len(saved['trials']), 6)
        self.assertEqual([r['policy'] for r in saved['trials']], suite.trial_order() * 2)
        workers = []
        for row in saved['trials']:
            self.assertEqual(row['condition'], 'direct_io')
            self.assertTrue(row['spill_direct_io'])
            self.assertEqual(row['result_sha256'], reference['result_sha256'])
            self.assertGreater(row['total_spill_bytes_read'], 0)
            self.assertGreater(row['read_bytes'], 0)
            measurement = json.loads((Path(row['directory']) / 'measurement.json').read_text())
            workers.append(measurement['worker_pid'])
            self.assertEqual(measurement['native_sha256'], digest)
        self.assertEqual(len(set(workers)), 6)


if __name__ == '__main__':
    unittest.main()
