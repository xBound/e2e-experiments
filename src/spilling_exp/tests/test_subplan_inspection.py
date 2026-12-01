"""Check relation matching and safe handling of incomplete physical references."""

import json
from pathlib import Path
import tempfile
import unittest

from spilling_exp.utils.subplan_inspection import (
    index_subexpressions, match_subplans, physical_subplans, subplan_workload,
)


SCHEMA = json.loads((Path(__file__).resolve().parents[3] /
                     'schemas/joblight-schema.json').read_text())


def scan(path, table):
    return {'path': path, 'operator': 'SEQ_SCAN', 'estimated_rows': 10, 'actual_rows': 7,
            'extra_info': {'Table': f'"imdb::base".main."{table}"'}}


def reference(status='ok'):
    return {'tag': '1', 'sql': 'SELECT count(*) FROM title t, movie_keyword mk '
                             'WHERE mk.movie_id = t.id',
            'reference': {'status': status},
            'subplans': [
                {'path': '0.0', 'operator': 'HASH_JOIN', 'estimated_rows': 10,
                 'actual_rows': 7, 'extra_info': {}},
                scan('0.0.0', 'title'), scan('0.0.1', 'movie_keyword'),
                # A sibling path must not be included under 0.0.
                scan('0.01', 'title'),
            ]}


class SubplanInspectionTests(unittest.TestCase):
    def test_subtree_relations_and_query_scoped_alias_match(self):
        rows = physical_subplans(reference(), SCHEMA)
        self.assertEqual(rows[0]['relations'], ['title', 'movie_keyword'])
        self.assertEqual(rows[0]['aliases'], ['mk', 't'])
        expression = {'tag': '1->3', 'config': ['t', 'mk'], 'sql': 'original SQL'}
        index = {('1', frozenset(['t', 'mk'])): [expression],
                 ('2', frozenset(['t'])): [{'tag': '2->1'}]}
        matches = match_subplans(rows, index)
        self.assertEqual(matches[0]['matches'], [expression])
        self.assertEqual(matches[1]['matches'], [])

    def test_failed_reference_keeps_relations_without_actual_counts(self):
        rows = physical_subplans(reference('timeout'), SCHEMA)
        self.assertTrue(all(row['actual_rows'] is None for row in rows))
        self.assertEqual(rows[0]['estimated_rows'], 10)
        self.assertEqual(len(rows[0]['relations']), 2)

    def test_more_scans_than_aliases_are_explicitly_unmatched(self):
        entry = reference()
        entry['sql'] = 'SELECT count(*) FROM title t1, title t2 WHERE t1.id=t2.id'
        entry['subplans'][2] = scan('0.0.1', 'title')
        rows = physical_subplans(entry, SCHEMA)
        self.assertIn('No consistent injective scan alias assignment', rows[0]['mapping_issue'])
        self.assertEqual(match_subplans(rows, {})[0]['matches'], [])

    def test_repeated_scan_does_not_collapse_to_one_alias(self):
        entry = reference()
        entry['subplans'].append(scan('0.0.2', 'title'))
        rows = physical_subplans(entry, SCHEMA)
        index = {('1', frozenset(['mk', 't'])): [{'tag': '1->3'}]}
        self.assertIn('Repeated relation scan', match_subplans(rows, index)[0]['match'])
        self.assertEqual(match_subplans(rows, index)[0]['matches'], [])

    def test_duplicate_alias_sets_are_ambiguous(self):
        rows = physical_subplans(reference(), SCHEMA)
        index = {('1', frozenset(['mk', 't'])): [{'tag': '1->3'}, {'tag': '1->4'}]}
        self.assertIn('Ambiguous', match_subplans(rows, index)[0]['match'])
        self.assertEqual(match_subplans(rows, index)[0]['matches'], [])

    def test_streaming_index_filters_keys_and_preserves_original_records(self):
        expression = {'tag': '1->3', 'config': ['mk', 't'], 'sql': 'SELECT count(*) FROM title t'}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory).resolve() / 'subexpressions.jsonl'
            path.write_text('// comment\n\n' + json.dumps(expression) + '\n'
                            + json.dumps({**expression, 'tag': '2->3'}) + '\n')
            key = ('1', frozenset(['mk', 't']))
            self.assertEqual(index_subexpressions(path, {key}), {key: [expression]})
            path.write_text('{invalid}\n')
            with self.assertRaisesRegex(ValueError, r':1: invalid subexpression'):
                index_subexpressions(path, {key})

    def test_subplan_workload_preserves_original_tags_and_deduplicates_paths(self):
        rows = physical_subplans(reference(), SCHEMA)
        expression = {'tag': '1->87', 'config': ['mk', 't'], 'sql': reference()['sql'],
                      'act': 999, 'duckdb-est': 999}
        expected = {key: value for key, value in expression.items() if key != 'act'}
        expected['duckdb-est'] = 10
        index = {('1', frozenset(['mk', 't'])): [expression]}
        records, unmatched = subplan_workload({'1': rows + [rows[0]]}, index)
        self.assertEqual(records, [expected])
        self.assertEqual(unmatched, [])
        self.assertEqual(expression['act'], 999)
        self.assertEqual(expression['duckdb-est'], 999)
        records, unmatched = subplan_workload({'1': rows}, index, include_scans=True)
        self.assertEqual(records, [expected])
        self.assertEqual(len(unmatched), 3)


if __name__ == '__main__':
    unittest.main()
