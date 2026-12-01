"""Scan clipping uses saved xBound lower bounds independently of actual counts."""

import json
from pathlib import Path
import tempfile
import unittest

from build_probe_exp.utils.data import ExpressionIndex
from build_probe_exp.utils.plans import prepare


class ScanBoundTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.expressions = self.root / 'inputs.jsonl'
        self.bounds = self.root / 'bounds.jsonl'
        self.rows = [dict(tag=f'1->{i}', config=[alias],
                          sql=f'SELECT count(*) FROM {alias};', act=actual)
                     for i, alias, actual in [(1, 'a', 100), (2, 'b', 200)]]
        self.write(self.expressions, self.rows)

    @staticmethod
    def write(path, rows):
        path.write_text(''.join(json.dumps(row) + '\n' for row in rows))

    def test_actual_and_clipped_policies_use_different_scan_cardinalities(self):
        self.write(self.bounds, [{**row, 'meta': {'best': {'val': lower}}}
                                 for row, lower in zip(self.rows, [5, 8])])
        index = ExpressionIndex(self.expressions, self.bounds)
        self.assertEqual(index.lookup('1', ['a']), (100, 5, '1->1'))
        self.assertEqual(index.lookup('1', ['b']), (200, 8, '1->2'))

        def scan(alias, estimated):
            return {'name': 'SEQ_SCAN', 'children': [],
                    'extra_info': {'Table': alias, 'Estimated Cardinality': str(estimated)}}

        plan = [{'name': 'HASH_JOIN', 'children': [scan('a', 20), scan('b', 10)],
                 'extra_info': {'Join Type': 'INNER', 'Estimated Cardinality': '20'}}]
        modes = prepare('SELECT count(*) FROM a,b WHERE a.id=b.id;', plan, '1', index)
        self.assertEqual(modes['actual']['flips'], 1)
        self.assertEqual(modes['clipped']['flips'], 0)
        build = modes['clipped']['decisions'][0]['original_build']
        self.assertEqual(build['actual_rows'], 200)
        self.assertEqual(build['lower_bound_rows'], 8)
        self.assertEqual(build['clipped_rows'], 10)

    def test_zero_bound_is_preserved_when_actual_is_positive(self):
        self.write(self.bounds, [{**self.rows[0], 'meta': {'best': {'val': 0}}}])
        index = ExpressionIndex(self.expressions, self.bounds)
        self.assertEqual(index.lookup('1', ['a']), (100, 0, '1->1'))

    def test_scan_bounds_work_without_saved_actuals(self):
        rows = [{key: value for key, value in row.items() if key != 'act'} for row in self.rows]
        self.write(self.expressions, rows)
        self.write(self.bounds, [{**row, 'meta': {'best': {'val': 5}}} for row in rows])
        index = ExpressionIndex(self.expressions, self.bounds, require_actuals=False)
        self.assertEqual(index.lookup('1', ['a']), (None, 5, '1->1'))

    def test_old_actual_only_scan_export_requires_regeneration(self):
        self.write(self.bounds, self.rows)
        with self.assertRaisesRegex(ValueError, 'Rerun xBound.*meta.best.val'):
            ExpressionIndex(self.expressions, self.bounds)

    def test_missing_scan_record_never_uses_canonical_actual(self):
        self.write(self.bounds, [{**self.rows[0], 'meta': {'best': {'val': 5}}}])
        index = ExpressionIndex(self.expressions, self.bounds)
        self.assertEqual(index.lookup('1', ['b']), (200, 0.0, '1->2'))

    def test_invalid_scan_bounds_never_fall_back_to_actuals(self):
        for lower in (None, -1, float('inf'), float('nan')):
            with self.subTest(lower=lower):
                self.write(self.bounds, [{**self.rows[0], 'meta': {'best': {'val': lower}}}])
                with self.assertRaisesRegex(ValueError, 'invalid xBound lower bound'):
                    ExpressionIndex(self.expressions, self.bounds)


if __name__ == '__main__':
    unittest.main()
