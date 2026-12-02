import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, MagicMock

from build_probe_exp import mssql
from build_probe_exp.utils import showplan_plans as plans

SQL = 'SELECT COUNT(*) FROM a AS a, b AS b WHERE a.id = b.id'


def xml(build='a', probe='b'):
    def scan(alias):
        rows = 100 if alias == 'a' else 10
        return (f'<RelOp NodeId="{rows}" PhysicalOp="Table Scan" LogicalOp="Table Scan" EstimateRows="{rows}" '
                f'EstimatedExecutionMode="Row"><TableScan><Object Table="[{alias}]" Alias="[{alias}]"/>'
                '</TableScan></RelOp>')
    def key(alias):
        return f'<ColumnReference Table="[{alias}]" Alias="[{alias}]" Column="id"/>'
    return (f'<ShowPlanXML xmlns="{plans.NAMESPACE}"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>'
            '<RelOp NodeId="0" PhysicalOp="Hash Match" LogicalOp="Inner Join" EstimateRows="10" '
            f'EstimatedExecutionMode="Row"><Hash><HashKeysBuild>{key(build)}</HashKeysBuild>'
            f'<HashKeysProbe>{key(probe)}</HashKeysProbe>{scan(build)}{scan(probe)}</Hash></RelOp>'
            '</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>')


class MSSQLTests(unittest.TestCase):
    def test_saved_bound_changes_orientation(self):
        root = plans.extract(xml(), {'a': 'a', 'b': 'b'})
        query = plans.Query.parse(SQL, 'dbo')
        def lookup(node):
            return node.rows, node.rows, 1000 if node.alias == 'b' else 0, node.alias
        smaller = plans.prepare(query, root, 'min_estimate', lookup)
        clipped = plans.prepare(query, root, 'clipped', lookup)
        self.assertEqual(smaller['tree'], ('a', 'b'))
        self.assertEqual(clipped['tree'], ('b', 'a'))
        plans.verify(xml('a', 'b'), clipped['tree'], root, query.tables)
        with self.assertRaisesRegex(ValueError, 'join tree differs'):
            plans.verify(xml('b', 'a'), clipped['tree'], root, query.tables)

    def test_full_replay_uses_dump_and_verifies_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workload = root / 'queries.jsonl'
            expressions = root / 'inputs.jsonl'
            bounds = root / 'xbound::test::inputs.jsonl'
            workload.write_text(json.dumps(dict(tag='1', sql=SQL, config=['a', 'b']))+'\n')
            inputs = [dict(tag=f'1->{i}', sql=f'SELECT COUNT(*) FROM {a} AS {a}', config=[a])
                      for i, a in enumerate(('a','b'))]
            expressions.write_text(''.join(json.dumps(r)+'\n' for r in inputs))
            bounds.write_text(''.join(json.dumps(dict(r, meta={'best': {'val': 0}}))+'\n' for r in inputs))
            config = dict(engine='mssql', schema='dbo', database_name='test', workload=workload,
                          subexpressions=expressions, xbound_estimates=bounds, modes=['estimated', 'clipped'],
                          warmups=1, repetitions=3, timeout=30)
            from build_probe_exp import tsql
            with patch.object(mssql, 'ROOT', root), patch.object(tsql, 'run', return_value={'status': 'prepared'}) as replay, \
                 patch.dict(mssql.os.environ, {'MSSQL_SERVER': 'test-server', 'MSSQL_DATABASE': 'test-db'}):
                mssql.run(config, dry_run=True)
                replay.assert_not_called()
                mssql.run(config, prepare_only=True)
            arguments = replay.call_args
            self.assertEqual(arguments.kwargs['bounds_file'], bounds)
            self.assertTrue(arguments.kwargs['prepare_only'])
            self.assertNotIn('xbound_args', arguments.args[0])

    def test_dump_matching_and_null_aware_metadata(self):
        from build_probe_exp import tsql
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'bounds.jsonl'
            row = dict(tag='1->0', sql='SELECT COUNT(*) FROM a AS a', config=['a'],
                       meta={'best': {'val': 17}, 'not-null': {'case': 'scan'}})
            extra = dict(row, tag='2->0')
            path.write_text(json.dumps(row)+'\n'+json.dumps(extra)+'\n')
            self.assertEqual(tsql.load_bounds(path, [row]), {'1->0': 17})
            self.assertEqual(tsql.load_nn_bounds(path, [row]), {'1->0': (17, 'scan')})
            with self.assertRaisesRegex(ValueError, 'mismatch'):
                tsql.load_bounds(path, [dict(row, sql='SELECT COUNT(*) FROM b AS a')])
            with self.assertRaisesRegex(ValueError, 'cover exactly'):
                tsql.load_bounds(path, [row, dict(row, tag='3->0')])

    def test_supplied_configs_disable_feedback_in_reference_and_replay(self):
        from build_probe_exp import tsql
        configs = Path(__file__).resolve().parents[3] / 'experiments/build_probe/mssql/configs'
        for path in configs.glob('*.toml'):
            with self.subTest(config=path.name):
                config = mssql.read_config(path)
                reference, replay = tsql.statement_options(config, 'mssql')
                for options in (reference, replay):
                    clause = plans.option_clause(options)
                    for hint in ('DISALLOW_BATCH_MODE', 'DISABLE_ROW_MODE_MEMORY_GRANT_FEEDBACK',
                                 'DISABLE_CE_FEEDBACK'):
                        self.assertIn(hint, clause)
                self.assertNotIn('server', config)
                self.assertNotIn('catalog', config)

    def test_mssql_checkpoints_and_legacy_results_export_portably(self):
        from build_probe_exp import tsql
        from build_probe_exp.export_plot_results import plot_results
        from copy import deepcopy
        import subprocess
        import sys
        # Native source checkpoints have no summary and may include connection metadata.
        native = dict(status='complete', selected_queries=1,
                      settings=dict(engine='mssql', modes=['min_estimate', 'clipped'], repetitions=3,
                                    warmups=1, database_name='imdb-sf10', version='test-version',
                                    threads=1, server='private-server', catalog='private-catalog'),
                      queries=[dict(tag='1', modes={
                          mode: dict(flips=0, decisions=[], sql='private-sql', warmups=[],
                                     runs=[dict(status='ok', repetition=i, execution_time_s=seconds)
                                           for i in range(3)])
                          for mode, seconds in [('min_estimate', 2.0), ('clipped', 1.0)]})])
        original = deepcopy(native)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            tsql.summarize(output, native)
            normalized = json.loads((output / 'results.json').read_text())
            self.assertEqual(native, original)  # Checkpointing must not mutate active timing state.
            self.assertEqual(normalized['summary']['min_estimate']['total_workload_time_s'], 2.0)
            self.assertEqual(normalized['summary']['clipped']['total_workload_time_s'], 1.0)
            self.assertEqual(normalized['settings']['mssql_version'], 'test-version')
            self.assertEqual(plot_results(native, output), plot_results(normalized, output))
            portable = json.loads((output / 'plot_results.json').read_text())
            self.assertNotIn('private-', json.dumps(portable))
            # Exercise the documented command against both native and normalized files.
            for checkpoint in (native, normalized):
                (output / 'results.json').write_text(json.dumps(checkpoint))
                subprocess.run([sys.executable, '-m', 'build_probe_exp.export_plot_results',
                                str(output / 'results.json')], check=True, capture_output=True)
                self.assertEqual(json.loads((output / 'plot_results.json').read_text()), portable)

    def test_sql_server_validation_reads_executed_xml(self):
        from build_probe_exp import tsql
        query = plans.Query.parse(SQL, 'dbo')
        root = plans.extract(xml(), query.tables)
        rewrite = plans.prepare(query, root, 'estimated', lambda n: (n.rows, n.rows, 0, n.alias))
        result = dict(status='preparing', settings=dict(engine='mssql', database_name='test',
                      modes=['estimated'], repetitions=3, count_barrier=False, run_id='test'),
                      queries=[dict(tag='1', modes={'estimated': rewrite})])
        session = MagicMock()
        session.call.return_value = (1.0, [[10]], {}, xml())
        checked = dict(status='passed', checks={key: True for key in 'abcde'}, failures=[], unchecked=[])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            (output / 'plans/query_1').mkdir(parents=True)
            with patch.object(tsql, 'Session', return_value=session), \
                 patch.object(tsql, 'executed_checks', return_value=checked) as checks:
                tsql.validate_executed(dict(engine='mssql', executed_plans='statistics_xml'), result,
                                      {'1': root}, {'1': query}, {('1', 'estimated'): plans.tree(root)},
                                      {}, {}, {'1': 10}, output, check_modes=True)
            session.call.assert_called_once()
            self.assertIs(session.call.call_args.args[0], tsql.execute_watched)
            self.assertTrue(session.call.call_args.kwargs['statistics_xml'])
            checks.assert_called_once()
            self.assertEqual(result['queries'][0]['modes']['estimated']['executed']['status'], 'passed')
            self.assertEqual((output / 'plans/query_1/estimated_executed_plan.sqlplan').read_text(), xml())
            saved = json.loads((output / 'executed_validation.json').read_text())
            self.assertEqual(saved['failed'], 0)

    def test_sql_server_timing_retains_elapsed_and_cpu_measurements(self):
        from build_probe_exp import tsql
        modes = {}
        for mode, seconds in [('estimated', 4), ('min_estimate', 2), ('clipped', 1), ('actual', 1)]:
            modes[mode] = dict(flips=0, decisions=[], warmups=[], runs=[
                dict(status='ok', repetition=0, warm=True, execution_time_s=seconds,
                     server_cpu_ms=seconds * 1000)])
        report = tsql.timing_report(dict(settings={}, queries=[dict(tag='1', modes=modes)]))
        self.assertEqual(report['xbound']['all']['geomean_speedup'], 2)
        self.assertEqual(report['cpu']['xbound']['all']['geomean_speedup'], 2)


if __name__ == '__main__':
    unittest.main()
