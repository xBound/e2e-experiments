"""Exercise real DuckDB SIGINT and timer cancellation in disposable processes."""

from pathlib import Path
import signal
import subprocess
import sys
import time
import unittest


ROOT = Path(__file__).resolve().parents[3]
DRIVER = r'''
import json, sys
sys.path.insert(0, 'src')
import duckdb
from build_probe_exp.run import execute
with duckdb.connect(config={'threads': 1}) as connection:
    print('READY', flush=True)
    try:
        result = execute(connection,
            'SELECT sum(sin(i::DOUBLE)) FROM range(10000000000) t(i)', float(sys.argv[1]))
        print(json.dumps(result), flush=True)
        print('CONTINUED_AFTER_QUERY', flush=True)
    except KeyboardInterrupt:
        sys.exit(130)
'''


class CancellationTests(unittest.TestCase):
    def test_real_sigint_stops_instead_of_becoming_a_query_error(self):
        process = subprocess.Popen([sys.executable, '-u', '-c', DRIVER, '30'], cwd=ROOT,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.assertEqual(process.stdout.readline().strip(), 'READY')
            time.sleep(.2)
            process.send_signal(signal.SIGINT)
            stdout, stderr = process.communicate(timeout=5)
            self.assertEqual(process.returncode, 130, stdout + stderr)
            self.assertNotIn('CONTINUED_AFTER_QUERY', stdout)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()

    def test_query_timeout_remains_a_recorded_failure(self):
        process = subprocess.run([sys.executable, '-u', '-c', DRIVER, '.05'], cwd=ROOT,
                                 capture_output=True, text=True, timeout=5)
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertIn('"status": "timeout"', process.stdout)
        self.assertIn('CONTINUED_AFTER_QUERY', process.stdout)


if __name__ == '__main__':
    unittest.main()
