"""Match host-scoped bounds to physical build inputs, including quoted tables."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spilling_exp.utils.bounds import clip_estimates, load_bounds
from global_utils.global_paths import GlobalPaths


class BoundMatchingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        folder = self.root / 'joblight'
        folder.mkdir()
        expressions = [
            {'tag': '1->1', 'config': ['t'], 'act': 100},
            {'tag': '1->2', 'config': ['mk'], 'act': 10},
            {'tag': '1->3', 'config': ['t', 'mk']},
        ]
        (folder / 'joblight-subexpressions.jsonl').write_text(
            ''.join(json.dumps(row) + '\n' for row in expressions))
        self.addCleanup(patch.stopall)
        patch.object(GlobalPaths, 'WORKLOADS_DIR', self.root).start()

    def bound_file(self, name):
        path = self.root / name
        path.write_text(json.dumps({'tag': '1->3', 'config': ['mk', 't'],
                                    'meta': {'best': {'val': 50}}}) + '\n')
        return path

    def test_host_scoped_bounds_match_replay_host(self):
        for host in ('hausberg', 'my_host.example'):
            path = self.bound_file(f'xbound::joblight-build_subplans_host={host}_parts=1_ns=1.jsonl')
            with self.subTest(host=host):
                _, bounds, _ = load_bounds('joblight', path, host=host)
                self.assertEqual(bounds['1->3'], 50)

    def test_bounds_collected_on_another_host_are_portable(self):
        path = self.bound_file('xbound::joblight-build_subplans_host=stoian_parts=1.jsonl')
        _, bounds, _ = load_bounds('joblight', path, host='reviewer')
        self.assertEqual(bounds['1->3'], 50)

    def test_quoted_table_names_match_canonical_subexpression_tags(self):
        data = load_bounds('joblight', self.bound_file('bounds.jsonl'))
        plans = [
            {'path': '0', 'operator': 'HASH_JOIN', 'estimated_rows': 2, 'extra_info': {}},
            {'path': '0.0', 'operator': 'SEQ_SCAN', 'estimated_rows': 1,
             'extra_info': {'Table': '"db.name".main."title"'}},
            {'path': '0.1', 'operator': 'SEQ_SCAN', 'estimated_rows': 1,
             'extra_info': {'Table': '"db.name".main.movie_keyword'}},
        ]
        result = clip_estimates({'tag': '1', 'config': ['t', 'mk']}, plans, *data)
        self.assertEqual(result[0]['subexpression_tag'], '1->3')
        self.assertEqual(result[0]['clipped_rows'], 50)
        self.assertNotIn('clipped_rows', plans[0])

    def test_scan_clipping_uses_bounds_even_when_actuals_are_present(self):
        for lower in (7, 0):
            with self.subTest(lower=lower):
                path = self.root / 'bounds.jsonl'
                path.write_text(json.dumps({'tag': '1->1', 'config': ['t'], 'act': 999,
                                            'meta': {'best': {'val': lower}}}) + '\n')
                data = load_bounds('joblight', path)
                self.assertEqual(data[1]['1->1'], lower)
                plan = [{'path': '0', 'operator': 'SEQ_SCAN', 'estimated_rows': 2,
                         'extra_info': {'Table': 'title'}}]
                clipped, = clip_estimates({'tag': '1', 'config': ['t']}, plan, *data)
                self.assertEqual(clipped['lower_bound_rows'], lower)
                self.assertEqual(clipped['clipped_rows'], max(2, lower))

    def test_scan_bound_does_not_require_an_actual(self):
        path = self.root / 'bounds.jsonl'
        path.write_text(json.dumps({'tag': '1->1', 'config': ['t'],
                                    'meta': {'best': {'val': 7}}}) + '\n')
        self.assertEqual(load_bounds('joblight', path)[1]['1->1'], 7)

    def test_missing_scan_bound_never_uses_canonical_actual(self):
        data = load_bounds('joblight', self.bound_file('bounds.jsonl'))
        self.assertNotIn('1->1', data[1])
        plan = [{'path': '0', 'operator': 'SEQ_SCAN', 'estimated_rows': 2,
                 'extra_info': {'Table': 'title'}}]
        clipped, = clip_estimates({'tag': '1', 'config': ['t']}, plan, *data)
        self.assertEqual(clipped['lower_bound_rows'], 0)
        self.assertEqual(clipped['clipped_rows'], 2)

    def test_old_actual_only_scan_export_requires_regeneration(self):
        path = self.root / 'bounds.jsonl'
        path.write_text(json.dumps({'tag': '1->1', 'config': ['t'], 'act': 100}) + '\n')
        with self.assertRaisesRegex(ValueError, 'Rerun xBound.*meta.best.val'):
            load_bounds('joblight', path)


if __name__ == '__main__':
    unittest.main()
