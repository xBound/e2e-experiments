"""Keep OOMs visible and use paired successful queries for spill volumes."""

from copy import deepcopy
import unittest

from spilling_exp.utils.replay_outcomes import replay_outcomes


def attempt(status='ok', spill=0):
    return {'status': status, 'peak_temp_storage_bytes': spill,
            'spilled': spill > 0 if spill is not None else None}


def replay():
    return {'status': 'completed_with_oom', 'settings': {'policies': ['estimated', 'clipped']},
            'queries': [
                {'tag': '1', 'runs': {'estimated': attempt('oom', None), 'clipped': attempt(spill=1000)}},
                {'tag': '2', 'runs': {'estimated': attempt(spill=20), 'clipped': attempt('oom', 999)}},
                {'tag': '3', 'runs': {'estimated': attempt(spill=40), 'clipped': attempt(spill=10)}},
                {'tag': '4', 'runs': {'estimated': attempt(), 'clipped': attempt()}},
            ]}


class ReplayOutcomeTests(unittest.TestCase):
    def test_baseline_success_cohort_is_fixed_and_failed_policy_is_visible(self):
        data = replay()
        original = deepcopy(data)
        report = replay_outcomes(data)
        self.assertEqual(report['baseline_success_tags'], ['2', '3', '4'])
        self.assertEqual(report['common_success_tags'], ['3', '4'])
        self.assertEqual([row['oom'] for row in report['all_queries']], [1, 1])
        self.assertEqual([row['oom_tags'] for row in report['all_queries']], [['1'], ['2']])
        self.assertEqual(report['baseline_cohort'][1]['oom'], 1)
        self.assertEqual(report['excluded_from_common'],
                         [{'tag': '2', 'outcomes': {'estimated': 'ok', 'clipped': 'oom'}}])
        self.assertEqual(data, original)

    def test_volume_uses_same_queries_and_excludes_partial_or_rescued_runs(self):
        report = replay_outcomes(replay())
        self.assertEqual([row['sum_peak_spill_bytes'] for row in report['common_cohort']], [40, 10])
        self.assertEqual([row['spilling'] for row in report['common_cohort']], [1, 1])
        failed = next(row for row in report['runs'] if row['tag'] == '2' and row['policy'] == 'clipped')
        self.assertIsNone(failed['peak_temp_storage_bytes'])

    def test_empty_common_cohort_is_unavailable_instead_of_zero(self):
        data = replay()
        data['queries'] = data['queries'][:2]
        report = replay_outcomes(data)
        self.assertEqual(report['common_success_tags'], [])
        self.assertTrue(all(row['sum_peak_spill_bytes'] is None for row in report['common_cohort']))

    def test_missing_attempt_and_invalid_successful_measurement_are_rejected(self):
        for change in ('missing', 'unknown_spill', 'negative', 'inconsistent'):
            data = replay()
            run = data['queries'][2]['runs']['clipped']
            if change == 'missing':
                del data['queries'][2]['runs']['clipped']
            elif change == 'unknown_spill':
                run['peak_temp_storage_bytes'] = None
            elif change == 'negative':
                run['peak_temp_storage_bytes'] = -1
            else:
                run['spilled'] = False
            with self.subTest(change=change), self.assertRaises(ValueError):
                replay_outcomes(data)

    def test_legacy_oom_and_other_failures_remain_distinct(self):
        data = replay()
        data['queries'][0]['runs']['estimated'].update(status='error', error_type='OutOfMemoryException')
        data['queries'][1]['runs']['clipped'].update(status='timeout')
        report = replay_outcomes(data)
        self.assertEqual(report['all_queries'][0]['oom'], 1)
        self.assertEqual(report['baseline_cohort'][1]['oom'], 0)
        self.assertEqual(report['baseline_cohort'][1]['other_failed'], 1)


if __name__ == '__main__':
    unittest.main()
