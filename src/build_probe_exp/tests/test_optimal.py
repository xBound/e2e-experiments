import contextlib
import io
import itertools
import json
from pathlib import Path
import random
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import duckdb

from build_probe_exp.prepare import bounds_input_path, extract_config, require_actuals
from build_probe_exp.run import run
from build_probe_exp.utils.config import read_config
from build_probe_exp.utils.data import ExpressionIndex
from build_probe_exp.utils.optimal import connected_subsets, join_edges, optimize, reject_cross_products
from build_probe_exp.utils.plans import prepare
from global_utils.global_paths import GlobalPaths
from global_utils.cross_join import DISABLED, ROOT, explain
from build_probe_exp.utils.plans import join_tree, parse_query


def scan(table, rows):
    return dict(name='SEQ_SCAN', children=[], extra_info={
        'Table': table, 'Estimated Cardinality': str(rows)})


def join(left, right, rows):
    return dict(name='HASH_JOIN', children=[left, right], extra_info={
        'Join Type': 'INNER', 'Estimated Cardinality': str(rows)})


class OptimalTests(unittest.TestCase):
    def test_stats_different_join_keys_exclude_unrelated_tables(self):
        # STATS Q21 joins votes to posts on postid and to users on userid.
        # posts/users have no predicate: table-level reachability through votes
        # must not invent an equality between these different key domains.
        workload = ROOT / 'workloads/stats_ceb/stats_ceb-queries.jsonl'
        query = next(json.loads(line) for line in workload.read_text().splitlines()
                     if line.strip() and json.loads(line)['tag'] == '21')
        sql = query['sql']
        self.assertEqual(join_edges(sql, query['config']),
                         {frozenset(['v', 'p']), frozenset(['v', 'u'])})
        self.assertNotIn(frozenset(['p', 'u']), connected_subsets(sql, query['config']).values())
        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE posts AS SELECT range+101 id, 0 score, "
                               "TIMESTAMP '2012-01-01' creationdate FROM range(2)")
            connection.execute("CREATE TABLE users AS SELECT range+201 id, 0 upvotes, "
                               "TIMESTAMP '2012-01-01' creationdate FROM range(3)")
            connection.execute("CREATE TABLE votes AS SELECT range%2+101 postid, range%3+201 userid, "
                               "TIMESTAMP '2012-01-01' creationdate FROM range(4)")
            counts = {frozenset(names): count for names, count in [
                (['p'], 2), (['u'], 3), (['v'], 4),
                (['p', 'v'], 4), (['u', 'v'], 4), (['p', 'u', 'v'], 4)]}
            requested = []

            class Index:
                def lookup(self, tag, names):
                    requested.append(names)
                    return counts[names], None, '21->test'

            original = explain(connection, sql)
            entry = prepare(sql, original, '21', Index(), modes=['optimal'])['optimal']
            self.assertNotIn(frozenset(['p', 'u']), requested)
            expected = connection.execute(sql).fetchall()
            connection.execute('SET disabled_optimizers = ?', [DISABLED])
            replay = explain(connection, entry['sql'])
            reject_cross_products(replay)
            self.assertEqual(join_tree(replay, parse_query(sql)[2], sql), entry['tree'])
            self.assertEqual(connection.execute(entry['sql']).fetchall(), expected)
            self.assertEqual(expected, [(4,)])
            # A deliberately invalid order does produce a physical Cartesian
            # operator, and the same guard used before timing rejects it.
            prefix, suffix, _ = parse_query(sql)
            bad_sql = f'{prefix} ((posts p CROSS JOIN users u) CROSS JOIN votes v) {suffix}'
            with self.assertRaisesRegex(ValueError, 'CROSS_PRODUCT'):
                reject_cross_products(explain(connection, bad_sql))

    def test_large_integer_costs_keep_the_exact_optimum_without_bounds(self):
        sql = 'SELECT count(*) FROM a,b,c WHERE a.id=b.id AND b.id=c.id;'
        index = ExpressionIndex.__new__(ExpressionIndex)
        index.bounds = {}
        values = {'a': 100, 'b': 50, 'c': 10, 'ab': 2**54 + 1, 'bc': 2**54, 'abc': 3}
        index.expressions = {('1', frozenset(names)): dict(tag='1->' + names, act=count)
                             for names, count in values.items()}
        plan = [join(join(scan('a', 100), scan('b', 50), 1000), scan('c', 10), 3)]
        entry = prepare(sql, plan, '1', index, modes=['optimal'])['optimal']
        self.assertEqual(entry['optimization']['cost'], 2**54 + 3)
        self.assertEqual(entry['tree'], (('b', 'c'), 'a'))

    def test_bushy_optimum_changes_associations_and_ignores_disconnected_subset(self):
        sql = 'SELECT count(*) FROM a,b,c,d WHERE a.id=b.id AND b.id=c.id AND c.id=d.id;'
        counts = {frozenset(names): value for names, value in [
            ('a', 10), ('b', 20), ('c', 30), ('d', 40),
            ('ab', 1), ('bc', 50), ('cd', 2), ('abc', 100), ('bcd', 100), ('abcd', 7),
            ('ac', 0), ('ad', 0), ('bd', 0)]}
        requested = []

        def lookup(names):
            requested.append(names)
            return counts[names], None, ''.join(sorted(names))

        tree, cost, elapsed = optimize(sql, 'abcd', lookup)
        self.assertEqual(tree, (('d', 'c'), ('b', 'a')))
        self.assertEqual(cost, 10)
        self.assertGreaterEqual(elapsed, 0)
        self.assertNotIn(frozenset('ac'), requested)

        class Index:
            def lookup(self, tag, names):
                return lookup(names)

        plan = [join(join(join(scan('a', 10), scan('b', 20), 1), scan('c', 30), 100), scan('d', 40), 7)]
        entry = prepare(sql, plan, '1', Index(), modes=['optimal'])['optimal']
        self.assertEqual(entry['tree'], tree)
        self.assertEqual(entry['optimization']['cost'], 10)
        self.assertEqual(entry['optimization']['reordered_joins'], 2)
        # Only the unchanged AB split has a meaningful flip vs the old plan.
        self.assertEqual(entry['flips'], 1)
        self.assertEqual(len(entry['decisions']), 3)

    def test_dpsub_matches_exhaustive_bushy_enumeration(self):
        sql = ('SELECT count(*) FROM a,b,c,d,e WHERE a.id=b.id AND b.id=c.id '
               'AND c.id=d.id AND d.id=e.id AND a.id=e.id;')
        subsets = set(connected_subsets(sql, 'abcde').values())
        edges = join_edges(sql, 'abcde')
        rng = random.Random(17)
        for trial in range(8):
            counts = {names: rng.randrange(0, 100) for names in subsets}

            def exhaustive(names):
                if len(names) == 1:
                    return [0]
                costs = []
                for size in range(1, len(names)):
                    for subset in itertools.combinations(sorted(names), size):
                        left = frozenset(subset)
                        right = names - left
                        crossing = any(edge & left and edge & right for edge in edges)
                        if left in subsets and right in subsets and crossing:
                            costs.extend(a + b + counts[names]
                                         for a in exhaustive(left) for b in exhaustive(right))
                return costs

            tree, cost, _ = optimize(sql, 'abcde', lambda names: (counts[names], None, None))
            self.assertEqual(cost, min(exhaustive(frozenset('abcde'))), trial)

            def check(node):
                if isinstance(node, str):
                    return frozenset([node])
                left, right = check(node[0]), check(node[1])
                self.assertTrue(any(edge & left and edge & right for edge in edges))
                self.assertLessEqual(counts[right], counts[left])
                return left | right

            self.assertEqual(check(tree), frozenset('abcde'))

    def test_connectivity_uses_only_mandatory_equalities(self):
        sql = ("SELECT count(*) FROM a,b,c WHERE (a.id=b.id) AND "
               "(b.id=c.id OR a.kind='a.id=c.id') AND NOT (a.id=c.id);")
        self.assertEqual(join_edges(sql, 'abc'), {frozenset('ab')})
        with self.assertRaisesRegex(ValueError, 'Cartesian products are excluded'):
            connected_subsets(sql, 'abc')
        with self.assertRaisesRegex(ValueError, 'saved actuals'):
            optimize('SELECT count(*) FROM a,b WHERE a.id=b.id', 'ab', lambda names: (None, None, None))
        with self.assertRaisesRegex(ValueError, 'CROSS_PRODUCT'):
            reject_cross_products([dict(name='PROJECTION', children=[dict(name='CROSS_PRODUCT')])])

    def test_pipeline_exports_all_connected_counts_and_times_same_json_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            self.enterContext(patch.object(GlobalPaths, 'ESTIMATES_DIR', root / 'est'))
            self.enterContext(patch('build_probe_exp.utils.baselines.CACHE_ROOT', root / 'baselines'))
            database = root / 'test.duckdb'
            canonical = []
            with duckdb.connect(str(database)) as connection:
                for table, size in [('a', 30), ('b', 20), ('c', 10), ('d', 5)]:
                    connection.execute(f'CREATE TABLE {table} AS SELECT range id FROM range({size})')
                sql = ('SELECT count(*) FROM a,b,c,d WHERE a.id=b.id '
                       'AND b.id=c.id AND c.id=d.id;')
                connected = connected_subsets(sql, 'abcd')
                for names in connected.values():
                    query = 'SELECT count(*) FROM ' + ','.join(sorted(names))
                    predicates = [f'{a}.id={b}.id' for a, b in zip('abc', 'bcd') if a in names and b in names]
                    if predicates:
                        query += ' WHERE ' + ' AND '.join(predicates)
                    canonical.append(dict(tag=f'1->{len(canonical)+1}', config=sorted(names),
                                          sql=query + ';', act=connection.execute(query).fetchone()[0]))
            workload = root / 'synthetic-queries.jsonl'
            workload.write_text(json.dumps(dict(tag='1', config=list('abcd'), sql=sql)))
            expressions = root / 'canonical.jsonl'
            expressions.write_text('\n'.join(map(json.dumps, canonical)))
            config_file = root / 'config.toml'
            config_file.write_text(f'''workload = "{workload}"
database = "{database}"
subexpressions = "{expressions}"
xbound_estimates = "{{output}}/bounds.jsonl"
output = "{root / 'results'}"
threads = 1
modes = ["estimated", "actual", "clipped", "optimal"]
''')
            config = read_config(config_file, require_estimates=False)
            with contextlib.redirect_stdout(io.StringIO()):
                records = extract_config(config)
            self.assertEqual({frozenset(r['config']) for r in records}, set(connected.values()))
            self.assertEqual(len(records), 10)
            bound_records = [json.loads(line) for line in bounds_input_path(config).read_text().splitlines()]
            self.assertLess(len(bound_records), len(records))
            counts = {row['tag']: row['act'] for row in records}
            require_actuals(config, records)
            with self.assertRaisesRegex(ValueError, 'compute-acts.py'):
                require_actuals({**config, 'modes': ['optimal']}, [{**r, 'act': None} for r in records])
            config['xbound_estimates'].write_text('\n'.join(
                json.dumps({**r, 'meta': {'best': {'val': counts[r['tag']]}}}) for r in bound_records))
            def precompute(*args):
                tree, cost, _ = optimize(*args)
                # An artificial DP duration must never enter query measurements.
                return tree, cost, 12345

            with (contextlib.redirect_stdout(io.StringIO()),
                  patch('build_probe_exp.utils.optimal.optimize', side_effect=precompute) as planner,
                  patch('build_probe_exp.run.get_sudo_password', return_value=None),
                  patch('build_probe_exp.run.clear_caches')):
                result = run(read_config(config_file))
            self.assertEqual(result['status'], 'complete')
            entry = result['queries'][0]['modes']['optimal']
            planner.assert_called_once()
            self.assertEqual(entry['optimization']['time_s'], 12345)
            self.assertLess(result['summary']['optimal']['total_workload_time_s'], 12345)
            self.assertLess(result['summary']['optimal']['warm']['total_workload_time_s'], 12345)
            self.assertTrue(entry['verified'])
            self.assertEqual(entry['runs'][0]['result'], [(5,)])
            self.assertEqual(entry['warm_runs'][0]['result'], [(5,)])
            self.assertEqual(result['summary']['optimal']['time_status'], 'complete')
            self.assertEqual(result['summary']['optimal']['warm']['time_status'], 'complete')
            self.assertEqual(result['settings']['measured_modes'], ['estimated', 'actual', 'clipped', 'optimal'])
            saved = json.loads((config['output'] / 'results.json').read_text())
            exported = json.loads((config['output'] / 'plot_results.json').read_text())
            self.assertEqual(set(saved), set(exported) - {'plot_format_version'})
            self.assertEqual(exported['plot_format_version'], 1)
            self.assertEqual(exported['queries'][0]['modes']['optimal']['optimization'],
                             saved['queries'][0]['modes']['optimal']['optimization'])
            self.assertEqual(set(exported['queries'][0]['modes']['estimated']),
                             set(exported['queries'][0]['modes']['optimal']) - {'optimization'})
            reject_cross_products(json.loads((config['output'] / 'plans/query_1/optimal_plan.json').read_text()))
            self.assertTrue((config['output'] / 'plans/query_1/optimal.sql').is_file())


if __name__ == '__main__':
    unittest.main()
