import contextlib
from copy import deepcopy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from build_probe_exp.utils.baselines import BaselineCache


class BaselineTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.enterContext(patch('build_probe_exp.utils.baselines.CACHE_ROOT', Path(temporary.name).resolve()))
        measurement = {'status': 'ok', 'execution_time_s': 1.5, 'repetition': 0, 'result_digest': 'same'}
        entry = {'sql': 'SELECT count(*) FROM a CROSS JOIN b WHERE a.id=b.id;',
                 'plan_sha256': 'verified-plan', 'flips': 0,
                 'decisions': [{'original_probe': {'aliases': ['a'], 'actual_rows': 10, 'lower_bound_rows': 5},
                                'original_build': {'aliases': ['b'], 'actual_rows': 20, 'lower_bound_rows': 3}}],
                 'runs': [measurement], 'warmups': []}
        self.results = {
            'settings': {'workload': '/inputs/stats_ceb-queries.jsonl', 'workload_sha256': 'workload',
                         'database': '/data/stats::base.duckdb', 'database_size_bytes': 123,
                         'database_mtime_ns': 456, 'database_name': 'stats', 'dataset': 'stock',
                         'scale': 'sf1', 'feather': None, 'hostname': 'host',
                         'duckdb_version': '1.5.6', 'duckdb_native_sha256': 'duckdb-binary',
                         'threads': 2, 'effective_threads': 2, 'memory_limit': '1 GiB',
                         'cache_policy': 'cold per mode', 'warmups': 0, 'repetitions': 1,
                         'timeout': 300, 'output': '/runs/first', 'started_at': 'today',
                         'xbound_args': ['1', '8', '256', '12', '2'], 'xbound_estimates_sha256': 'bounds'},
            'queries': [{'tag': '1', 'original_sql': 'SELECT count(*) FROM a,b WHERE a.id=b.id;',
                         'optimized_plan_sha256': 'optimized-plan',
                         'expected_actual': 10, 'modes': {m: deepcopy(entry) for m in ('estimated', 'actual')}}],
        }

    def test_bounds_arguments_paths_and_selected_modes_do_not_change_baselines(self):
        first = BaselineCache(self.results)
        for mode in ('estimated', 'actual'):
            self.assertIsNotNone(first.store(mode))
        changed = deepcopy(self.results)
        changed['settings'].update(xbound_args=['16', '10', '1024', '14', '10', '--two-pool-bounds'],
                                   xbound_estimates='/different/bounds.jsonl', xbound_estimates_sha256='new',
                                   output='/runs/second', config_file='/configs/new.toml',
                                   modes=['actual', 'estimated'], started_at='tomorrow',
                                   subexpressions='/second/inputs.jsonl', subexpressions_sha256='input',
                                   input_actuals='/second/actuals.jsonl', input_actuals_sha256='actuals')
        for entry in changed['queries'][0]['modes'].values():
            entry['decisions'][0]['original_probe']['lower_bound_rows'] = 9
        second = BaselineCache(changed)
        for mode in ('estimated', 'actual'):
            self.assertEqual(first.path(mode), second.path(mode))
            self.assertEqual(second.load(mode)['queries']['1']['runs'][0]['execution_time_s'], 1.5)

    def test_paired_cache_requires_both_cold_and_warm_measurements(self):
        self.results['settings']['cache_states'] = ['cold', 'warm']
        for entry in self.results['queries'][0]['modes'].values():
            entry['warm_runs'] = deepcopy(entry['runs'])
        cache = BaselineCache(self.results)
        self.assertIsNotNone(cache.store('actual'))
        self.assertEqual(cache.load('actual')['queries']['1']['warm_runs'][0]['execution_time_s'], 1.5)
        entry = self.results['queries'][0]['modes']['actual']
        entry['warm_runs'][0]['status'] = 'timeout'
        entry['warm_runs'][0].pop('result_digest')
        self.assertIsNotNone(cache.store('actual'))
        self.assertEqual(cache.load('actual')['queries']['1']['warm_runs'][0]['status'], 'timeout')
        entry['warm_runs'] = []
        self.assertIsNone(cache.store('actual'))

    def test_execution_data_machine_and_future_settings_invalidate_reuse(self):
        first = BaselineCache(self.results)
        overrides = {'workload_sha256': 'changed', 'database': '/data/other.duckdb',
                     'database_size_bytes': 124, 'database_mtime_ns': 457, 'scale': 'sf10',
                     'dataset': 'feather', 'feather': 64, 'hostname': 'other-host',
                     'duckdb_native_sha256': 'new-binary', 'threads': 4, 'memory_limit': '2 GiB',
                     'cache_policy': 'warm', 'warmups': 1, 'repetitions': 2, 'timeout': 600,
                     'future_execution_setting': True}
        for key, value in overrides.items():
            changed = deepcopy(self.results)
            changed['settings'][key] = value
            with self.subTest(key=key):
                second = BaselineCache(changed)
                for mode in ('estimated', 'actual'):
                    self.assertNotEqual(first.path(mode), second.path(mode))
        with patch('build_probe_exp.utils.baselines.implementation_fingerprint', return_value='new-code'):
            self.assertNotEqual(first.path('actual'), BaselineCache(self.results).path('actual'))

    def test_query_selection_plans_and_actual_counts_are_checked(self):
        first = BaselineCache(self.results)
        for key, value in [('tag', '2'), ('original_sql', 'SELECT 1;'), ('expected_actual', 11),
                           ('optimized_plan_sha256', 'other-optimized-plan')]:
            changed = deepcopy(self.results)
            changed['queries'][0][key] = value
            with self.subTest(key=key):
                self.assertNotEqual(first.path('actual'), BaselineCache(changed).path('actual'))
        changed = deepcopy(self.results)
        changed['queries'][0]['modes']['actual']['plan_sha256'] = 'different-plan'
        self.assertNotEqual(first.path('actual'), BaselineCache(changed).path('actual'))
        changed = deepcopy(self.results)
        changed['queries'][0]['modes']['actual']['decisions'][0]['original_probe']['actual_rows'] = 11
        second = BaselineCache(changed)
        self.assertNotEqual(first.path('actual'), second.path('actual'))
        self.assertEqual(first.path('estimated'), second.path('estimated'))

    def test_timeouts_are_reused_with_successful_measurements_and_without_digests(self):
        self.results['settings'].update(warmups=1, repetitions=2, cache_states=['cold', 'warm'])
        entry = self.results['queries'][0]['modes']['actual']
        timeout = {'status': 'timeout', 'execution_time_s': 300.1, 'repetition': 0,
                   'error': 'Query interrupted'}
        for mixed in (False, True):
            with self.subTest(mixed=mixed):
                second = deepcopy(entry['runs'][0] if mixed else timeout)
                second['repetition'] = 1
                entry.update(runs=[deepcopy(timeout), second], warm_runs=[deepcopy(timeout), second],
                             warmups=[deepcopy(timeout)])
                cache = BaselineCache(self.results)
                payload = cache.store('actual')
                self.assertIsNotNone(payload)
                self.assertEqual(cache.load('actual'), payload)
                for phase in ('runs', 'warm_runs', 'warmups'):
                    self.assertEqual(payload['queries']['1'][phase], entry[phase])

    def test_incomplete_failed_and_corrupt_measurements_are_never_reused(self):
        for status in ('error', 'interrupted'):
            changed = deepcopy(self.results)
            changed['queries'][0]['modes']['actual']['runs'][0]['status'] = status
            cache = BaselineCache(changed)
            with self.subTest(status=status):
                self.assertIsNone(cache.store('actual'))
                self.assertFalse(cache.path('actual').exists())
        for settings in ({'warmups': 1}, {'repetitions': 2}):
            changed = deepcopy(self.results)
            changed['settings'].update(settings)
            self.assertIsNone(BaselineCache(changed).store('actual'))
        cache = BaselineCache(self.results)
        payload = cache.store('actual')
        self.assertIsNotNone(cache.load('actual'))
        path = cache.path('actual')
        for content in ('{truncated', 'null', json.dumps({**payload, 'queries': {}})):
            path.write_text(content)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertIsNone(cache.load('actual'))
        payload['queries']['1']['runs'][0]['execution_time_s'] = -1
        path.write_text(json.dumps(payload))
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertIsNone(cache.load('actual'))

    def test_timeout_reuse_still_validates_times_and_successful_digests(self):
        entry = self.results['queries'][0]['modes']['actual']
        entry['runs'].append({**entry['runs'][0], 'repetition': 1})
        self.results['settings']['repetitions'] = 2
        entry['runs'][0].update(status='timeout', result_digest=None)
        for seconds in (-1, float('inf'), float('nan')):
            entry['runs'][0]['execution_time_s'] = seconds
            self.assertIsNone(BaselineCache(self.results).store('actual'))
        entry['runs'][0]['execution_time_s'] = 300
        entry['runs'][1]['result_digest'] = None
        self.assertIsNone(BaselineCache(self.results).store('actual'))
        entry['runs'][1]['result_digest'] = 'same'
        entry['runs'].append({**entry['runs'][1], 'repetition': 2, 'result_digest': 'different'})
        self.results['settings']['repetitions'] = 3
        self.assertIsNone(BaselineCache(self.results).store('actual'))


if __name__ == '__main__':
    unittest.main()
