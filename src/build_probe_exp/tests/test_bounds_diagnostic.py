import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from build_probe_exp.bounds_diagnostic import diagnostic_rows, flip_summary, write_diagnostic


class BoundsDiagnosticTests(unittest.TestCase):
    def test_flip_counts_ties_empty_inputs_and_missing_bounds(self):
        records = [dict(tag='1->1', config=['a'], sql='SELECT 1'),
                   dict(tag='1->2', config=['b'], sql='SELECT 2')]
        bounds = [{**records[0], 'meta': {'best': {'val': 10}}}, {**records[1], 'meta': {'best': {'val': 20}}}]
        sides = []
        for path, estimates in [('0', (100, 1)), ('1', (20, 1)), ('2', (1, 1))]:
            for side, row, estimate in zip(('probe', 'build'), records, estimates):
                sides.append(dict(query='1', join_path=path, side=side, tag=row['tag'],
                                  aliases=row['config'], estimated_rows=estimate))
        sides += [dict(query='2', join_path='0', side='probe', tag=None,
                       aliases=['c'], estimated_rows=0, known_rows=0),
                  dict(query='2', join_path='0', side='build', tag='1->2',
                       aliases=['b'], estimated_rows=1)]
        summary = flip_summary(diagnostic_rows(records, bounds, sides), sides)
        self.assertEqual(summary['flips'], 2)
        self.assertEqual(summary['queries_with_flips'], 2)
        self.assertEqual(summary['checked'], 4)
        self.assertEqual(summary['by_join_count']['1']['flips'], 2)
        incomplete = flip_summary(diagnostic_rows(records, bounds[:1], sides), sides)
        self.assertEqual(incomplete['checked'], 0)
        self.assertTrue(all(d['flipped'] is None for d in incomplete['decisions']))

    def test_clipping_factors_without_actuals_and_join_counts(self):
        records = [dict(tag=str(i), config=list('abcd')[:i], sql=f'SELECT {i}')
                   for i in (1, 2, 3, 4)]
        bounds = [{**row, **{'meta': {'best': {'val': lower}}}}
                  for i, (row, lower) in enumerate(zip(records, [20, 200, 4, 10]))]
        sides = [dict(tag=row['tag'], query='1', estimated_rows=estimate)
                 for row, estimate in zip(records, [10, 10, 10, 0])]
        sides.append(dict(tag=None, query='1', estimated_rows=0))
        rows = diagnostic_rows(records, bounds, sides)
        self.assertEqual([r['joins'] for r in rows], [0, 1, 2, 3])
        self.assertEqual([r['clipping_factor'] for r in rows], [2, 20, 1, 10])
        self.assertIsNone(rows[1]['actual_rows'])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory).resolve()
            inputs = output / 'test-build_probe_inputs.jsonl'
            inputs.with_suffix('.manifest.json').write_text(json.dumps({'sides': sides}))
            estimates = output / 'bounds.jsonl'
            estimates.write_text('\n'.join(map(json.dumps, bounds)))
            config = dict(workload=output / 'test-queries.jsonl', output=output, xbound_estimates=estimates)
            self.assertEqual(write_diagnostic(config, records), rows)
            self.assertEqual(json.loads((output / 'bounds_diagnostic.json').read_text()), rows)
            # The actuals gate must fail only after saving the diagnostic.
            from build_probe_exp.prepare import main
            config.update(database=output / 'test.duckdb', subexpressions=inputs, modes=['actual'])
            inputs.write_text('\n'.join(map(json.dumps, records)))
            (output / 'bounds_diagnostic.json').unlink()
            errors = io.StringIO()
            with (patch('sys.argv', ['prepare.py', 'config.toml', '--check-actuals']),
                  patch('build_probe_exp.prepare.read_config', return_value=config),
                  patch('build_probe_exp.prepare.attach_actuals', return_value=records),
                  contextlib.redirect_stderr(errors), self.assertRaises(SystemExit) as stopped):
                main()
            self.assertEqual(stopped.exception.code, 1)
            self.assertIn('compute-acts.py', errors.getvalue())
            self.assertEqual(json.loads((output / 'bounds_diagnostic.json').read_text()), rows)
        with self.assertRaisesRegex(ValueError, 'do not match'):
            diagnostic_rows(records, [{**bounds[0], 'sql': 'different'}], sides)
        missing = diagnostic_rows(records, bounds[:1], sides)
        self.assertIsNone(missing[1]['clipping_factor'])
