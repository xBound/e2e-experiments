"""Share one sudo prompt across the public spilling runner's subprocesses."""

import contextlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location(
    'experiment_runner', Path(__file__).resolve().parents[3] / 'scripts/run_experiment.py')
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)


class RunnerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / 'bounds.jsonl').write_text(
            json.dumps({'tag': '1', 'meta': {'best': {'val': 1}}}) + '\n')
        self.config = self.root / 'spilling.toml'
        self.config.write_text('workload = "joblight-queries"\nxbound_estimates = "bounds.jsonl"\n')
        self.enterContext(patch.object(runner, 'ROOT', self.root))
        self.enterContext(patch.object(sys, 'path', list(sys.path)))
        self.enterContext(patch.object(sys, 'argv', ['run_experiment.py', 'spilling', str(self.config)]))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))

    def test_one_prompt_supplies_all_phases_without_persisting_password(self):
        calls, environments = [], []

        def launch(command, **options):
            calls.append((command, dict(options['env'])))
            environments.append(options['env'])

        with (patch('global_utils.cache.get_sudo_password', return_value='test-password') as password,
              patch.object(runner.subprocess, 'run', side_effect=launch)):
            runner.main()
        password.assert_called_once_with()
        self.assertEqual(len(calls), 3)
        self.assertEqual([call[0][-1] for call in calls[:2]], ['--references-only', '--budgets-only'])
        self.assertEqual(Path(calls[2][0][1]).name, 'run_query_suite.py')
        self.assertTrue(all(env['SUDO_PASSWORD'] == 'test-password' for _, env in calls))
        self.assertTrue(all('SUDO_PASSWORD' not in env for env in environments))
        for path in (self.root / '.runs').iterdir():
            self.assertNotIn('test-password', path.read_text())
            self.assertNotIn('SUDO_PASSWORD', path.read_text())

    def test_failed_phase_clears_password_and_stops_following_phases(self):
        environments = []

        def fail(command, **options):
            environments.append(options['env'])
            self.assertEqual(options['env']['SUDO_PASSWORD'], 'test-password')
            raise subprocess.CalledProcessError(1, command)

        with (patch('global_utils.cache.get_sudo_password', return_value='test-password'),
              patch.object(runner.subprocess, 'run', side_effect=fail) as launch,
              self.assertRaises(subprocess.CalledProcessError)):
            runner.main()
        self.assertEqual(launch.call_count, 1)
        self.assertNotIn('SUDO_PASSWORD', environments[0])

    def test_dry_run_does_not_prompt_or_launch_subprocesses(self):
        sys.argv.append('--dry-run')
        with (patch('global_utils.cache.get_sudo_password') as password,
              patch.object(runner.subprocess, 'run') as launch):
            runner.main()
        password.assert_not_called()
        launch.assert_not_called()
