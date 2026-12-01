"""Single-query DuckDB execution with profiling and private spill storage."""

import hashlib
import json
from pathlib import Path
import threading
import time

import duckdb

from spilling_exp.utils.model import (
    UNMODELED_OPERATORS, build_pipelines, native_tuple_widths, plan_signature, subplans,
)


def execute_query(query, database, memory, threads, directory, timeout, disabled_optimizers=(),
                  capture_hash_memory=False, directory_prepared=False, expected_plan_signature=None,
                  capture_result_hash=False, spill_direct_io=False):
    """One query per task, fresh connection and private spill/profile files."""
    started = time.perf_counter()
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=directory_prepared)
    profile_path = directory / 'profile.json'
    plan_path = directory / 'plan.json'
    con, timer, execution_started, io_before = None, None, None, None
    interrupted = threading.Event()
    result = {
        'status': 'error', 'error': None, 'error_type': None, 'started_at': started,
        'execution_time_s': None, 'peak_buffer_memory_bytes': None,
        'process_cpu_time_s': None, 'process_io_delta_query': None,
        'process_io_delta_including_close': None,
        'peak_temp_storage_bytes': None, 'spilled': None, 'plan_signature': None,
        'total_spill_bytes_read': None, 'total_spill_bytes_written': None,
        'profile_path': str(profile_path), 'plan_path': str(plan_path),
        'subplans': [], 'pipelines': [], 'rows_returned': None,
        'model_supported': True,
    }
    if capture_hash_memory:
        result['hash_memory'] = []
    try:
        config = {
            'memory_limit': f'{memory}B', 'threads': threads,
            'temp_directory': str(directory / 'spill'),
        }
        if spill_direct_io:
            config['spill_direct_io'] = True
        con = duckdb.connect(database, read_only=True, config=config)
        if spill_direct_io and con.execute("SELECT current_setting('spill_direct_io')").fetchone()[0] is not True:
            raise ValueError('Direct spill I/O was requested but is not enabled.')
        result['spill_direct_io'] = spill_direct_io
        con.execute('SET disabled_optimizers = ?', [','.join(disabled_optimizers)])
        if capture_hash_memory:
            con.execute("CALL enable_logging('PhysicalOperator')")
        statements = con.extract_statements(query['sql'])
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise ValueError('Only a single SELECT statement per workload entry is supported.')
        plan = json.loads(con.execute('EXPLAIN (FORMAT JSON) ' + query['sql']).fetchone()[1])
        plan_path.write_text(json.dumps(plan, indent=2, allow_nan=False) + '\n')
        result['plan_signature'] = plan_signature(plan)
        if expected_plan_signature is not None and result['plan_signature'] != expected_plan_signature:
            raise ValueError('The replay plan differs from the saved plan; refusing to time a different plan.')
        result['subplans'] = subplans(plan)
        unsupported = sorted({p['operator'] for p in result['subplans']} & UNMODELED_OPERATORS)
        if unsupported:
            result['model_supported'] = False
            raise ValueError(f'The hash-build memory model does not cover {unsupported}.')
        try:
            result['pipelines'] = build_pipelines(result['subplans'])
        except ValueError:
            result['model_supported'] = False
            raise
        native_tuple_widths(result['subplans'], result['pipelines'])
        con.execute("SET enable_profiling = 'json'")
        con.execute('SET profiling_output = ?', [str(profile_path)])

        def interrupt():
            interrupted.set()
            con.interrupt()

        timer = threading.Timer(timeout, interrupt)
        timer.daemon = True
        timer.start()
        def process_io():
            path = Path('/proc/self/io')
            if not path.exists():
                return None
            return {key.rstrip(':'): int(value) for key, value in
                    (line.split() for line in path.read_text().splitlines())}

        io_before = process_io()
        cpu_started = time.process_time()
        execution_started = time.perf_counter()
        cursor = con.execute(query['sql'])
        rows_returned = 0
        answer_hash = hashlib.sha256() if capture_result_hash else None
        while batch := cursor.fetchmany(8192):
            rows_returned += len(batch)
            if answer_hash is not None:
                for row in batch:
                    answer_hash.update(json.dumps(row, default=str, separators=(',', ':')).encode() + b'\n')
        result['execution_time_s'] = time.perf_counter() - execution_started
        result['process_cpu_time_s'] = time.process_time() - cpu_started
        io_after = process_io()
        if io_before is not None and io_after is not None:
            result['process_io_delta_query'] = {key: io_after[key] - io_before[key] for key in io_before}
        if answer_hash is not None:
            result['result_sha256'] = answer_hash.hexdigest()
        result.update(status='ok', rows_returned=rows_returned)
    except Exception as exc:
        result.update(status='timeout' if interrupted.is_set() else 'error',
                      error=str(exc), error_type=type(exc).__name__)
    finally:
        if timer is not None:
            timer.cancel()
            timer.join()
        if execution_started is not None and result['execution_time_s'] is None:
            result['execution_time_s'] = time.perf_counter() - execution_started
        if con is not None:
            if capture_hash_memory:
                try:
                    con.execute('PRAGMA disable_profiling')
                    con.execute('CALL disable_logging()')
                    logs = con.execute(
                        "SELECT class, event, parameters, info FROM duckdb_logs_parsed('PhysicalOperator') "
                        "WHERE class IN ('JoinHashTable', 'PhysicalHashJoin', 'MemoryUsage') ORDER BY timestamp"
                    ).fetchall()
                    result['hash_memory'] = [dict(zip(('class', 'event', 'parameters', 'info'), row)) for row in logs]
                except Exception as exc:
                    # Diagnostic failures must not replace the query's original outcome.
                    result['hash_memory_error'] = f'{type(exc).__name__}: {exc}'
            con.close()
        if io_before is not None:
            io_closed = process_io()
            if io_closed is not None:
                result['process_io_delta_including_close'] = {
                    key: io_closed[key] - io_before[key] for key in io_before}
    if profile_path.exists():
        profile = json.loads(profile_path.read_text())
        actuals = {p['path']: p for p in subplans(profile.get('children', []))}
        for node in result['subplans']:
            actual = actuals.get(node['path'], {})
            if actual.get('operator') == node['operator']:
                node['actual_rows'] = actual.get('actual_rows')
        result.update(
            peak_buffer_memory_bytes=profile.get('system_peak_buffer_memory'),
            peak_temp_storage_bytes=profile.get('system_peak_temp_dir_size'),
            total_spill_bytes_read=profile.get('system_total_spill_bytes_read'),
            total_spill_bytes_written=profile.get('system_total_spill_bytes_written'),
        )
        peak_temp = result['peak_temp_storage_bytes']
        result['spilled'] = peak_temp > 0 if peak_temp is not None else None
    result['finished_at'] = time.perf_counter()
    result['service_time_s'] = result['finished_at'] - started
    return result

