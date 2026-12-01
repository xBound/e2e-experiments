"""Run each query in a fresh process using the parent's exact native engine."""

import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time


def write_json(path, value):
    temporary = path.with_suffix('.json.tmp')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def execute_in_process(query, database, memory, threads, directory, timeout,
                       disabled_optimizers=(), *, capture_hash_memory=False,
                       expected_plan_signature=None, capture_result_hash=False,
                       spill_direct_io=True):
    import _duckdb
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    native = Path(_duckdb.__file__).resolve()
    with native.open('rb') as stream:
        native_hash = hashlib.file_digest(stream, 'sha256').hexdigest()
    case = {'query': {'tag': query['tag'], 'sql': query['sql']},
            'database': str(Path(database).resolve()), 'memory': memory,
            'threads': threads, 'directory': str(directory), 'timeout': timeout,
            'disabled_optimizers': list(disabled_optimizers),
            'capture_hash_memory': capture_hash_memory,
            'expected_plan_signature': expected_plan_signature,
            'capture_result_hash': capture_result_hash, 'spill_direct_io': spill_direct_io,
            'native_module': str(native), 'native_sha256': native_hash}
    write_json(directory / 'case.json', case)
    command = [sys.executable, str(Path(__file__).resolve()), '--worker', str(directory / 'case.json')]
    started = time.perf_counter()
    environment = {k: v for k, v in os.environ.items() if k != 'SUDO_PASSWORD'}
    with (directory / 'worker.log').open('w') as log:
        try:
            completed = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                                       timeout=timeout + 15, env=environment)
        except subprocess.TimeoutExpired:
            completed = None
    path = directory / 'worker_result.json'
    result = json.loads(path.read_text()) if path.exists() else {}
    if completed is None or completed.returncode or result.get('status') in (None, 'running'):
        result.update(status='timeout' if completed is None else 'error',
                      error_type='WorkerTimeout' if completed is None else 'WorkerError',
                      error=f'Worker did not finish normally; see {directory / "worker.log"}')
        for key in ('execution_time_s', 'total_spill_bytes_read', 'total_spill_bytes_written'):
            result[key] = None
    if result.get('status') == 'error' and result.get('error_type') == 'OutOfMemoryException':
        result['status'] = 'oom'
    result.setdefault('started_at', started)
    result.setdefault('finished_at', time.perf_counter())
    result.setdefault('plan_signature', None)
    result.update(worker_exit_code=None if completed is None else completed.returncode,
                  worker_log_path=str(directory / 'worker.log'))
    return result


def worker(case_path):
    case = json.loads(case_path.read_text())
    native = Path(case['native_module'])
    sys.path[:0] = [str(native.parent), str(Path(__file__).resolve().parents[2])]
    import _duckdb
    if Path(_duckdb.__file__).resolve() != native:
        raise RuntimeError(f'Worker loaded the wrong engine: {_duckdb.__file__}')
    with native.open('rb') as stream:
        if hashlib.file_digest(stream, 'sha256').hexdigest() != case['native_sha256']:
            raise RuntimeError('Native module changed between parent and worker startup')
    from spilling_exp.utils.execution import execute_query
    result = execute_query(case['query'], case['database'], case['memory'], case['threads'],
                           case['directory'], case['timeout'], case['disabled_optimizers'],
                           capture_hash_memory=case['capture_hash_memory'], directory_prepared=True,
                           expected_plan_signature=case['expected_plan_signature'],
                           capture_result_hash=case['capture_result_hash'],
                           spill_direct_io=case['spill_direct_io'])
    usage = resource.getrusage(resource.RUSAGE_SELF)
    result.update(worker_pid=os.getpid(), native_module=str(native), native_sha256=case['native_sha256'],
                  peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == 'darwin' else 1024))
    write_json(case_path.parent / 'worker_result.json', result)


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--worker':
        worker(Path(sys.argv[2]))
    else:
        raise SystemExit('Expected --worker CASE.json')
