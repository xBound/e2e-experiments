"""Check plain-process isolation, failed reports and engine identity."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from spilling_exp import run
from spilling_exp.utils import worker


class WorkerTests(unittest.TestCase):
    def test_launch_uses_exact_engine_and_strips_credentials(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary) / 'query'
            def launch(command, **options):
                self.assertEqual(command[0], sys.executable)
                self.assertEqual(command[1], str(Path(worker.__file__).resolve()))
                self.assertNotIn('SUDO_PASSWORD', options['env'])
                case = json.loads((directory / 'case.json').read_text())
                self.assertEqual(case['native_module'], str(Path(run._duckdb.__file__).resolve()))
                self.assertTrue(case['spill_direct_io'])
                (directory / 'worker_result.json').write_text(json.dumps({
                    'status': 'ok', 'total_spill_bytes_read': 123, 'spill_direct_io': True}))
                return SimpleNamespace(returncode=0)
            with (patch.object(worker.subprocess, 'run', side_effect=launch),
                  patch.dict(os.environ, {'SUDO_PASSWORD': 'secret'})):
                result = worker.execute_in_process({'tag': '1', 'sql': 'SELECT 1'}, 'db.duckdb',
                    64 * 2**20, 1, directory, 30)
            self.assertEqual(result['status'], 'ok')
            self.assertEqual(result['total_spill_bytes_read'], 123)
            self.assertNotIn('secret', (directory / 'case.json').read_text())

    def test_missing_killed_and_timed_out_reports_have_unknown_metrics(self):
        for failure in ('missing', 'killed', 'timeout'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary) / 'query'
                def launch(command, **options):
                    if failure == 'timeout':
                        raise subprocess.TimeoutExpired(command, options['timeout'])
                    if failure == 'killed':
                        (directory / 'worker_result.json').write_text(json.dumps({
                            'status': 'running', 'execution_time_s': 10,
                            'total_spill_bytes_read': 100, 'total_spill_bytes_written': 200}))
                    return SimpleNamespace(returncode=-9 if failure == 'killed' else 0)
                with patch.object(worker.subprocess, 'run', side_effect=launch):
                    result = worker.execute_in_process({'tag': '1', 'sql': 'SELECT 1'}, 'db.duckdb',
                        64 * 2**20, 1, directory, 30)
                self.assertEqual(result['status'], 'timeout' if failure == 'timeout' else 'error')
                for key in ('execution_time_s', 'total_spill_bytes_read', 'total_spill_bytes_written'):
                    self.assertIsNone(result[key])

    def test_engine_oom_is_recorded_but_timeout_is_not_misclassified(self):
        for status, expected in [('error', 'oom'), ('timeout', 'timeout')]:
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary) / 'query'
                def launch(*args, **kwargs):
                    (directory / 'worker_result.json').write_text(json.dumps({
                        'status': status, 'error_type': 'OutOfMemoryException'}))
                    return SimpleNamespace(returncode=0)
                with patch.object(worker.subprocess, 'run', side_effect=launch):
                    result = worker.execute_in_process({'tag': '1', 'sql': 'SELECT 1'}, 'db.duckdb',
                        64 * 2**20, 1, directory, 30)
                self.assertEqual(result['status'], expected)

    def test_worker_rejects_changed_native_module_before_query_execution(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(sys, 'path', list(sys.path)):
            case = Path(temporary) / 'case.json'
            case.write_text(json.dumps({'native_module': str(Path(run._duckdb.__file__).resolve()),
                                        'native_sha256': 'wrong'}))
            with self.assertRaisesRegex(RuntimeError, 'Native module changed'):
                worker.worker(case)


if __name__ == '__main__':
    unittest.main()
