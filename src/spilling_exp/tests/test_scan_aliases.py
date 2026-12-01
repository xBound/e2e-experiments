"""Infer aliases from join topology and columns without trusting order or counts."""

from copy import deepcopy
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from global_utils.sql_aliases import parse_sql_query_to_join_graph
from spilling_exp.utils.scan_aliases import subtree_aliases
from spilling_exp.utils.subplan_inspection import physical_subplans, subplan_workload


SCHEMA = {'relations': {
    'movie_info': ['id', 'movie_id', 'info_type_id'],
    'movie_info_idx': ['id', 'movie_id', 'info_type_id'],
    'info_type': ['id'],
    'complete_cast': ['id', 'subject_id', 'status_id'],
    'comp_cast_type': ['id'],
    'title': ['id'],
}}


def scan(path, table):
    return {'path': path, 'operator': 'SEQ_SCAN', 'is_hash_build': path.endswith('.1'),
            'estimated_rows': 10, 'actual_rows': 9,
            'extra_info': {'Table': f'"db.with.dots".main."{table}"',
                           'Scan Storage Version': '1', 'Scan Storage Block IDs': '1',
                           'Scan Storage Block Count': '1',
                           'Scan Storage Block Allocation Bytes': '262144',
                           'Scan Storage Persistent Bytes': '262144'}}


def join(path, condition):
    return {'path': path, 'operator': 'HASH_JOIN', 'is_hash_build': path.endswith('.1'),
            'estimated_rows': 100, 'actual_rows': 90,
            'extra_info': {'Join Type': 'INNER', 'Conditions': condition,
                           'Hash Table Key Count': '1', 'Hash Table Tuple Width': '17'}}


def two_info_types():
    # Reordered like Q12: the it2 join is deep inside the build, and the it1
    # join is at the root. The root's unqualified info_type_id is ambiguous.
    sql = ('SELECT count(*) FROM movie_info mi, movie_info_idx mi_idx, '
           'info_type it1, info_type it2 WHERE mi.movie_id=mi_idx.movie_id '
           'AND mi.info_type_id=it1.id AND mi_idx.info_type_id=it2.id')
    plans = [join('0', 'info_type_id = id'), join('0.0', 'movie_id = movie_id'),
             scan('0.0.0', 'movie_info'), join('0.0.1', 'info_type_id = id'),
             scan('0.0.1.0', 'movie_info_idx'), scan('0.0.1.1', 'info_type'),
             scan('0.1', 'info_type')]
    return sql, plans


class ScanAliasTests(unittest.TestCase):
    def resolve(self, sql, plans):
        return subtree_aliases(plans, parse_sql_query_to_join_graph(sql, SCHEMA), SCHEMA)

    def test_join_adjacency_and_injectivity_resolve_reordered_self_joins(self):
        sql, plans = two_info_types()
        result = self.resolve(sql, plans)
        self.assertTrue(all(not row['mapping_issue'] for row in result.values()))
        self.assertEqual(result['0.0.1.1']['aliases'], ['it2'])
        self.assertEqual(result['0.1']['aliases'], ['it1'])
        self.assertEqual(result['0.0.1']['aliases'], ['it2', 'mi_idx'])
        self.assertEqual(result['0.0']['aliases'], ['it2', 'mi', 'mi_idx'])

    def test_same_neighbor_is_disambiguated_by_join_column_and_child_direction(self):
        sql = ('SELECT count(*) FROM complete_cast cc, comp_cast_type cct1, '
               'comp_cast_type cct2 WHERE cc.subject_id=cct1.id AND cc.status_id=cct2.id')
        plans = [join('0', 'subject_id = id'), join('0.0', 'status_id = id'),
                 scan('0.0.0', 'complete_cast'), scan('0.0.1', 'comp_cast_type'),
                 scan('0.1', 'comp_cast_type')]
        result = self.resolve(sql, plans)
        self.assertEqual(result['0.0.1']['aliases'], ['cct2'])
        self.assertEqual(result['0.1']['aliases'], ['cct1'])
        # Flip the inner join's sides and the corresponding condition operands.
        plans[1]['extra_info']['Conditions'] = 'id = status_id'
        plans[2]['extra_info']['Table'], plans[3]['extra_info']['Table'] = (
            plans[3]['extra_info']['Table'], plans[2]['extra_info']['Table'])
        result = self.resolve(sql, plans)
        self.assertEqual(result['0.0.0']['aliases'], ['cct2'])
        self.assertEqual(result['0.1']['aliases'], ['cct1'])

    def test_scan_order_parent_from_order_and_cardinalities_are_not_evidence(self):
        sql, plans = two_info_types()
        expected = self.resolve(sql, plans)
        sql = sql.replace('movie_info mi, movie_info_idx mi_idx, info_type it1, info_type it2',
                          'info_type it2, info_type it1, movie_info_idx mi_idx, movie_info mi')
        plans.reverse()
        for i, node in enumerate(plans):
            node.update(actual_rows=i * 10000, estimated_rows=None)
        actual = self.resolve(sql, plans)
        for path in expected:
            self.assertEqual(actual[path]['aliases'], expected[path]['aliases'])
            self.assertEqual(actual[path]['mapping_issue'], expected[path]['mapping_issue'])
            self.assertCountEqual(actual[path]['relations'], expected[path]['relations'])

    def test_symmetric_scans_are_ambiguous_but_whole_subtree_has_unique_alias_set(self):
        sql = 'SELECT count(*) FROM title a, title b WHERE a.id=b.id'
        plans = [join('0', 'id = id'), scan('0.0', 'title'), scan('0.1', 'title')]
        result = self.resolve(sql, plans)
        self.assertEqual(result['0']['aliases'], ['a', 'b'])
        self.assertFalse(result['0']['mapping_issue'])
        self.assertTrue(result['0.0']['mapping_issue'])
        self.assertTrue(result['0.1']['mapping_issue'])
        self.assertEqual(result['0.0']['aliases'], [])

    def test_transitively_implied_sql_equalities_are_valid_evidence(self):
        sql = ('SELECT count(*) FROM movie_info mi, info_type a, info_type b '
               'WHERE mi.info_type_id=a.id AND a.id=b.id')
        plans = [join('0', 'info_type_id = id'), join('0.0', 'info_type_id = id'),
                 scan('0.0.0', 'movie_info'), scan('0.0.1', 'info_type'), scan('0.1', 'info_type')]
        result = self.resolve(sql, plans)
        # Both scans can satisfy either alias through transitivity. Direct-edge
        # matching alone would incorrectly force the inner scan to alias a.
        self.assertTrue(result['0.0.1']['mapping_issue'])
        self.assertTrue(result['0.1']['mapping_issue'])
        self.assertFalse(result['0']['mapping_issue'])

    def test_filter_preserves_column_lineage(self):
        sql, plans = two_info_types()
        plans[4]['path'] = '0.0.1.0.0'
        plans.append({'path': '0.0.1.0', 'operator': 'FILTER', 'extra_info': {}})
        result = self.resolve(sql, plans)
        self.assertEqual(result['0.0.1.1']['aliases'], ['it2'])
        self.assertFalse(result['0.0.1']['mapping_issue'])

    def test_projections_and_complex_conditions_do_not_prove_alias_identity(self):
        for mode in ('projection', 'expression', 'missing', 'non_inner'):
            with self.subTest(mode=mode):
                sql, plans = two_info_types()
                if mode == 'projection':
                    plans[4]['path'] = '0.0.1.0.0'
                    plans.append({'path': '0.0.1.0', 'operator': 'PROJECTION',
                                  'extra_info': {'Projections': 'info_type_id'}})
                elif mode == 'expression':
                    plans[3]['extra_info']['Conditions'] = 'CAST(info_type_id AS INTEGER) = id'
                elif mode == 'missing':
                    del plans[3]['extra_info']['Conditions']
                else:
                    plans[3]['extra_info']['Join Type'] = 'LEFT'
                result = self.resolve(sql, plans)
                self.assertTrue(result['0.0.1.1']['mapping_issue'])
                self.assertTrue(result['0.1']['mapping_issue'])

    def test_internal_integer_codec_keeps_column_origins(self):
        sql, plans = two_info_types()
        plans[4]['path'] = '0.0.1.0.0'
        plans.append({'path': '0.0.1.0', 'operator': 'PROJECTION',
                      'extra_info': {'Projections': ['#0', '__internal_decompress_integral_integer(#1, 1)']}})
        result = self.resolve(sql, plans)
        self.assertEqual(result['0.0.1.1']['aliases'], ['it2'])
        self.assertEqual(result['0.1']['aliases'], ['it1'])

    def test_unqualified_column_with_multiple_origins_does_not_narrow_candidates(self):
        sql, plans = two_info_types()
        # Remove the only unambiguous inner equality. At the top both fact
        # tables could supply info_type_id, so no scan alias can be identified.
        plans[3]['extra_info']['Conditions'] = []
        result = self.resolve(sql, plans)
        self.assertTrue(result['0.0.1.1']['mapping_issue'])
        self.assertTrue(result['0.1']['mapping_issue'])

    def test_contradictory_join_evidence_is_rejected(self):
        sql, plans = two_info_types()
        plans[3]['extra_info']['Conditions'] = 'movie_id = id'
        result = self.resolve(sql, plans)
        self.assertIn('No consistent', result['0.0.1']['mapping_issue'])

    def test_search_limit_never_accepts_a_partial_enumeration(self):
        sql, plans = two_info_types()
        with patch('spilling_exp.utils.scan_aliases.MAX_ALIAS_SEARCH_STATES', 1):
            result = self.resolve(sql, plans)
        self.assertIn('search limit', result['0.0.1']['mapping_issue'])
        self.assertEqual(result['0.0.1']['aliases'], [])
        self.assertFalse(result['0.0.0']['mapping_issue'])

    def test_quoted_column_conditions_and_list_format(self):
        sql, plans = two_info_types()
        plans[3]['extra_info']['Conditions'] = ['"info_type_id" = "id"']
        result = self.resolve(sql, plans)
        self.assertEqual(result['0.0.1.1']['aliases'], ['it2'])

    def test_export_and_memory_audit_use_identical_resolved_aliases(self):
        sql, plans = two_info_types()
        entry = {'tag': '12', 'sql': sql, 'reference': {'status': 'ok'}, 'subplans': plans}
        before = deepcopy(entry)
        physical = physical_subplans(entry, SCHEMA, build_sides=True)
        expression = {'tag': '12->81', 'config': ['mi_idx', 'it2'], 'sql': 'saved canonical SQL'}
        records, unmatched = subplan_workload(
            {'12': physical}, {('12', frozenset(expression['config'])): [expression]}, build_sides=True)
        self.assertEqual(unmatched, [])
        self.assertEqual(records, [{**expression, 'duckdb-est': 100}])
        self.assertEqual(entry, before)


if __name__ == '__main__':
    unittest.main()
