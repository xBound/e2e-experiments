"""Compare fixed-tree SQL Server hash-join build/probe orientations.

``engine = "mssql"`` targets the SQL Server engine (Fabric SQL Database, Azure SQL, SQL Server);
"""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import struct
import subprocess
import sys
import threading
import time
import tomllib
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]
for location in (ROOT / 'src',):
    if str(location) not in sys.path:
        sys.path.insert(0, str(location))

from build_probe_exp.utils.baselines import fingerprint
from build_probe_exp.utils.data import read_jsonl
from build_probe_exp.utils import showplan_plans as plans
from global_utils.actuals import actuals_file, attach_actuals, definition, has_actual, query_key, write_actuals

ENGINES = ('mssql',)
DRIVER = 'ODBC Driver 18 for SQL Server'
SQL_COPT_SS_ACCESS_TOKEN = 1256
TOKEN_SCOPE = 'https://database.windows.net/.default'
CONFIG_KEYS = {'engine', 'workload', 'subexpressions', 'database_name', 'schema', 'server', 'catalog', 'driver',
               'output', 'modes', 'warmups', 'repetitions', 'timeout', 'limit', 'query_tags',
               'options', 'force_hash', 'estimates', 'verify_access_paths', 'verify_execution_modes',
               'validate_executed', 'queryinsights_wait_s', 'count_barrier', 'bound_violations',
               'executed_plans', 'identifier_case',
               'reference_mismatches', 'replay_single_node', 'implied_not_null', 'nn_bounds',
               'cold_retries', 'cold_block_retries', 'warm_remote_storage_mb', 'timing_streams', 'timing_monitor_s',
               'timing_streams_override', 'timing_select', 'max_concurrent_queries'}
_TIMES = re.compile(r'CPU time = (\d+) ms,\s+elapsed time = (\d+) ms')
_IO_TABLE = re.compile(r"Table '([^']+)'\. Scan count (\d+), ([^.]*)\.")
_IO_COUNTER = re.compile(r'([a-z][a-z -]*?) (\d+)')
SPILL_TABLES = {'Worktable', 'Workfile'}
RESULT_CACHE_USED = 'Result set cache was used'
_IDS = {'statement_id': re.compile(r'Statement ID: \{([0-9A-Fa-f-]+)\}'),
        'distributed_request_id': re.compile(r'Distributed request ID: \{([0-9A-Fa-f-]+)\}'),
        'query_hash': re.compile(r'Query hash: (0x[0-9A-Fa-f]+)')}
DW_EXECUTED_ORIENTATION = ('executed orientation unverified on DW: STATISTICS XML, dm_exec_query_statistics_xml, '
                           'dm_exec_query_plan(_stats), dm_exec_cached_plans and distributed-request DMVs are '
                           'unsupported and Query Store is empty; compiled replay plans and results are checked')
DW_MEMORY_SIGNAL = ('none: sys.dm_exec_query_memory_grants is unsupported, dm_exec_requests.granted_query_memory '
                    'stays 0 and dm_exec_query_stats has no rows for distributed statements; '
                    'queryinsights gives allocated CPU and scanned MB only')
# Over-grant advisories (granted >> used) are recorded with the grant; they are not execution deviations.
ADVISORY_WARNINGS = {('MemoryGrantWarning', 'Excessive Grant')}
SPILL_WARNINGS = {'SpillToTempDb', 'HashSpillDetails'}
PAGE_KB = 8
LIVE_PLAN_LEAD_S = 60
MEMORY_COUNTERS = {'Target Server Memory (KB)': 'target_server_memory_kb',
                   'Total Server Memory (KB)': 'total_server_memory_kb',
                   'Database Cache Memory (KB)': 'database_cache_memory_kb'}


def natural_key(tag):
    """Sort key for query tags: digit runs compare numerically ('9' < '10', 'q_8_2' < 'q_8_148')."""
    return [(0, int(part), '') if part.isdigit() else (1, 0, part) for part in re.split(r'(\d+)', str(tag))]


def _classify_spill(join, row, profile, build_deviates):
    """One spilled inner Hash Match: a forcing problem only with evidence of role reversal or of a grant not
    sized for the intended build; otherwise an outcome of the orientation (recorded with spill I/O and grant).

    The optimizer sizes a hash join's memory from its build input estimate, so a grant that covers the
    estimated intended build means the spill comes from the actual build exceeding that estimate.
    """
    build = join['build']
    details = next((w for w in join['warnings'] if w['kind'] == 'HashSpillDetails'), {})
    level = next((w for w in join['warnings'] if w['kind'] == 'SpillToTempDb'), {})
    size = build.get('estimated_row_size')
    estimated_kb = build['estimated_rows'] * size / 1024 if build.get('estimated_rows') is not None and size else None
    granted = details.get('GrantedMemoryKb')
    covers = None if granted is None or estimated_kb is None else granted >= estimated_kb
    reasons = []
    if build_deviates:
        reasons.append('build rows differ from the committed intended build')
    if covers is False:
        reasons.append(f'operator grant {granted} KB below the estimated intended build {estimated_kb:.0f} KB')
    grant = profile.get('memory_grant') or {}
    shown = next((o for o in profile['operator_warnings'] if o['node_id'] == join['node_id']), {})
    return dict(node_id=join['node_id'], build_tag=row['build']['tag'], probe_tag=row['probe']['tag'],
                build_aliases=row['build']['aliases'], estimated_build_rows=build.get('estimated_rows'),
                actual_build_rows=build['actual_rows'], estimated_build_kb=estimated_kb,
                actual_build_kb=build['actual_rows'] * size / 1024 if build['actual_rows'] is not None and size
                else None,
                operator_granted_kb=granted, operator_used_kb=details.get('UsedMemoryKb'),
                grant_covers_estimated_build=covers, spill_level=level.get('SpillLevel'),
                spilled_threads=level.get('SpilledThreadCount'),
                tempdb_writes_kb=details['WritesToTempDb'] * PAGE_KB if 'WritesToTempDb' in details else None,
                tempdb_reads_kb=details['ReadsFromTempDb'] * PAGE_KB if 'ReadsFromTempDb' in details else None,
                tempdb_writes=details.get('WritesToTempDb'), tempdb_reads=details.get('ReadsFromTempDb'),
                # DW telemetry (MonSqlRuntimeStats writes_tempDb/reads_tempDb) does not state its unit.
                tempdb_unit='unknown; *_kb assume 8 KB pages' if 'topology' in profile else '8 KB pages',
                **({'mem_to_not_spill_kb': shown['mem_to_not_spill_kb']} if shown.get('mem_to_not_spill_kb') else {}),
                query_grant={k: grant[k] for k in ('RequestedMemory', 'GrantedMemory', 'MaxUsedMemory') if k in grant},
                reasons=reasons)
# Warm timing protocol (MSSQL.md); saved timing blocks are reused only under the same version.
TIMING_PROTOCOL_VERSION = 1




def statement_options(config, engine):
    """Reference and replay OPTION lists. `replay_single_node` (DW) pins replays to the single-node reference."""
    options = list(config.get('options', []))
    single_node = config.get('replay_single_node', False)
    if type(single_node) is not bool or (single_node and engine != 'dw'):
        raise ValueError('replay_single_node must be a boolean and applies to dw only.')
    reference = (['HASH JOIN'] if config.get('force_hash', engine == 'mssql') else []) + options
    return reference, ['FORCE ORDER', *(['FORCE SINGLE NODE PLAN'] if single_node else []), *options]


def distributed_reference(config, reference_xml):
    """A reference with DW moves cannot be replayed single-node without changing its distribution."""
    if config.get('replay_single_node') and (moved := plans.moves(reference_xml)):
        return f'distributed reference plan ({", ".join(moved)}); replay_single_node needs a single-node reference'
    return None


def save(path, data):
    # One temporary file per writer, so concurrent saves of the same file each replace it atomically.
    temporary = path.with_suffix(f'{path.suffix}.{os.getpid()}-{threading.get_ident()}.tmp')
    temporary.write_text(json.dumps(data, indent=2) + '\n')
    temporary.replace(path)


def access_token(attempts=4):
    # The az CLI fails transiently (e.g. right after the host resumes); retry before giving up.
    for attempt in range(attempts):
        try:
            try:
                from azure.identity import AzureCliCredential
                token = AzureCliCredential(process_timeout=60).get_token(TOKEN_SCOPE).token
            except ImportError:
                token = subprocess.run(['az', 'account', 'get-access-token', '--resource',
                                        'https://database.windows.net/', '--query', 'accessToken', '-o', 'tsv'],
                                       capture_output=True, text=True, check=True, timeout=60).stdout.strip()
            break
        except Exception:
            if attempt == attempts - 1:
                raise
            time.sleep(15 * (attempt + 1))
    raw = token.encode('utf-16-le')
    return struct.pack('<i', len(raw)) + raw


def connect(config):
    import pyodbc
    driver = config.get('driver', DRIVER)
    if driver not in pyodbc.drivers():
        raise RuntimeError(f'Install {driver}; see experiments/build_probe/mssql/README.md.')
    connection = pyodbc.connect(
        f'Driver={{{config.get("driver", DRIVER)}}};Server={config["server"]};Database={config["catalog"]};'
        'Encrypt=yes;TrustServerCertificate=no;APP=build_probe_exp_tsql',
        attrs_before={SQL_COPT_SS_ACCESS_TOKEN: access_token()}, autocommit=True, timeout=60)
    connection.timeout = int(config.get('timeout', 1800))
    return connection


def _lost(exc):
    state = exc.args[0] if exc.args else ''
    return state in ('08S01', '08001', '08003') or (state == 'HY000' and 'onnection' in str(exc))


def _timeout(exc):
    return bool(exc.args) and exc.args[0] == 'HYT00'


class Session:
    """One connection, reopened once if the service drops it (never after a query timeout)."""

    def __init__(self, config):
        self.config, self.connection, self.reconnects = config, None, 0

    def call(self, function, *args, **kwargs):
        import pyodbc
        for attempt in (0, 1):
            if self.connection is None:
                self.connection = connect(self.config)
            try:
                return function(self.connection, *args, **kwargs)
            except pyodbc.Error as exc:
                if attempt or not _lost(exc):
                    raise
                print(f'Connection lost ({exc}); reconnecting.', flush=True)
                self.close()
                self.reconnects += 1
                time.sleep(5)

    def close(self):
        if self.connection is not None:
            try:
                self.connection.close()
            except Exception:
                pass
            self.connection = None


def scalar_rows(connection, sql, *params):
    cursor = connection.cursor()
    try:
        cursor.execute(sql, *params)
        return [tuple(r) for r in cursor.fetchall()]
    finally:
        cursor.close()


def load_catalog(connection, schema):
    """Catalog spellings of the schema's tables and columns (case-sensitive DW collations)."""
    return plans.Catalog(schema, scalar_rows(
        connection, 'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS '
        'WHERE LOWER(TABLE_SCHEMA) = LOWER(?)', schema))


def showplan(connection, sql):
    cursor = connection.cursor()
    cursor.execute('SET SHOWPLAN_XML ON')
    try:
        cursor.execute(sql)
        return cursor.fetchone()[0]
    finally:
        cursor.execute('SET SHOWPLAN_XML OFF')
        cursor.close()


def execute(connection, sql, *, statistics_xml=False, statistics_io=False):
    """Execute and fetch all result sets; return client time, rows, server messages and executed plan."""
    import pyodbc
    cursor = connection.cursor()
    switches = ['XML'] if statistics_xml else ['TIME', *(['IO'] if statistics_io else [])]
    for switch in switches:
        cursor.execute(f'SET STATISTICS {switch} ON')
    try:
        start = time.perf_counter()
        cursor.execute(sql)
        rows, plan, messages = None, None, []
        while True:
            try:
                batch = cursor.fetchall()
            except pyodbc.ProgrammingError:
                batch = None
            messages += [m[1] for m in cursor.messages]
            if batch:
                value = batch[0][0]
                if isinstance(value, str) and value.startswith('<ShowPlanXML'):
                    plan = value
                else:
                    rows = [list(r) for r in batch]
            if not cursor.nextset():
                break
        client_ms = (time.perf_counter() - start) * 1000
        messages += [m[1] for m in cursor.messages]
    finally:
        for switch in switches:
            try:
                cursor.execute(f'SET STATISTICS {switch} OFF')
            except pyodbc.Error:
                pass
        cursor.close()
    return client_ms, rows, server_messages(messages), plan


def execute_watched(connection, sql, *, config, holder, **kwargs):
    """``execute`` that snapshots the in-flight plan shortly before the statement timeout (mssql gate).

    A second connection reads ``sys.dm_exec_query_statistics_xml`` for this session ``LIVE_PLAN_LEAD_S`` before
    the timeout, so a statement that times out still yields its executing plan with partial runtime counters.
    The snapshot (or its error) lands in ``holder``.
    """
    timeout = connection.timeout
    if not timeout:
        return execute(connection, sql, **kwargs)
    spid = scalar_rows(connection, 'SELECT @@SPID')[0][0]

    def capture():
        try:
            watcher = connect(config)
            try:
                rows = scalar_rows(watcher, 'SELECT query_plan FROM sys.dm_exec_query_statistics_xml(?)', spid)
            finally:
                watcher.close()
            holder.update(xml=rows[0][0] if rows else None, captured_at=datetime.now(timezone.utc).isoformat())
        except Exception as exc:
            holder['error'] = str(exc)

    timer = threading.Timer(max(timeout - LIVE_PLAN_LEAD_S, timeout / 2), capture)
    timer.daemon = True
    timer.start()
    try:
        return execute(connection, sql, **kwargs)
    finally:
        timer.cancel()
        timer.join(120)


def io_reads(messages):
    """SET STATISTICS IO counters: base-table storage reads decide warmth; worktables/workfiles are spills."""
    tables = {}
    for message in messages:
        for match in _IO_TABLE.finditer(message):
            counters = tables.setdefault(match[1], Counter())
            counters['scan_count'] += int(match[2])
            counters.update({name.replace(' ', '_').replace('-', '_'): int(value)
                             for name, value in _IO_COUNTER.findall(match[3])})
    if not tables:
        return {}

    def storage(counters):
        return sum(v for k, v in counters.items() if k != 'scan_count' and 'logical' not in k)

    base = {t: c for t, c in tables.items() if t not in SPILL_TABLES}
    return dict(logical_reads=sum(c['logical_reads'] for c in base.values()),
                storage_reads=sum(storage(c) for c in base.values()),
                cold_tables={t: storage(c) for t, c in base.items() if storage(c)},
                spill_logical_reads=sum(c['logical_reads'] for t, c in tables.items() if t in SPILL_TABLES),
                spill_storage_reads=sum(storage(c) for t, c in tables.items() if t in SPILL_TABLES))


def server_messages(messages):
    info = dict(compile_elapsed_ms=None, server_cpu_ms=None, server_elapsed_ms=None)
    if io := io_reads(messages):
        info['io'] = io
    if any(RESULT_CACHE_USED in message for message in messages):
        info['result_cache_used'] = True
    for message in messages:
        match = _TIMES.search(message)
        if match and 'parse and compile' in message:
            info['compile_elapsed_ms'] = (info['compile_elapsed_ms'] or 0) + int(match[2])
        elif match and 'Execution Times' in message:
            info['server_cpu_ms'] = (info['server_cpu_ms'] or 0) + int(match[1])
            info['server_elapsed_ms'] = (info['server_elapsed_ms'] or 0) + int(match[2])
        for key, pattern in _IDS.items():
            if found := pattern.search(message):
                info[key] = found[1]
    return info


def memory_state(connection):
    """mssql memory snapshot (timing_streams): Memory Manager counters (KB), memory grants waiting and granted,
    and the database's cumulative RESOURCE_SEMAPHORE waits. A DMV that is not readable becomes an ``*_error``."""
    import pyodbc
    state = {}
    queries = (
        ('memory', "SELECT RTRIM(counter_name), cntr_value FROM sys.dm_os_performance_counters "
                   "WHERE object_name LIKE '%Memory Manager%' AND RTRIM(counter_name) IN (?, ?, ?)",
         lambda rows: {MEMORY_COUNTERS[name]: int(value) for name, value in rows if name in MEMORY_COUNTERS}),
        ('grants', 'SELECT COUNT(CASE WHEN grant_time IS NULL THEN 1 END), COUNT(grant_time), '
                   'COALESCE(SUM(granted_memory_kb), 0) FROM sys.dm_exec_query_memory_grants',
         lambda rows: dict(zip(('grants_waiting', 'grants_active', 'granted_memory_kb'), map(int, rows[0])))),
        ('waits', "SELECT wait_time_ms, waiting_tasks_count FROM sys.dm_db_wait_stats "
                  "WHERE wait_type = 'RESOURCE_SEMAPHORE'",
         lambda rows: dict(zip(('resource_semaphore_wait_ms', 'resource_semaphore_waits'),
                               map(int, rows[0] if rows else (0, 0))))))
    for name, sql, read in queries:
        try:
            state.update(read(scalar_rows(connection, sql, *(MEMORY_COUNTERS if name == 'memory' else ()))))
        except pyodbc.Error as exc:
            state[f'{name}_error'] = str(exc).strip()
    return state


def dataset_bytes(connection, schema):
    """Reserved size of the schema's tables and indexes (timing_streams memory guard)."""
    rows = scalar_rows(connection, 'SELECT SUM(ps.reserved_page_count) FROM sys.dm_db_partition_stats ps '
                                   'JOIN sys.objects o ON o.object_id = ps.object_id '
                                   'JOIN sys.schemas s ON s.schema_id = o.schema_id '
                                   'WHERE LOWER(s.name) = LOWER(?) AND o.is_ms_shipped = 0', schema)
    return int(rows[0][0] or 0) * PAGE_KB * 1024


def session_semaphore(connection):
    """This session's cumulative RESOURCE_SEMAPHORE (memory grant) wait: (wait ms, waits)."""
    rows = scalar_rows(connection, "SELECT wait_time_ms, waiting_tasks_count FROM sys.dm_exec_session_wait_stats "
                                   "WHERE session_id = @@SPID AND wait_type = 'RESOURCE_SEMAPHORE'")
    return tuple(map(int, rows[0])) if rows else (0, 0)


def streams_guard(session, config, streams):
    """mssql memory guard of timing_streams and max_concurrent_queries: N > 1 only if the schema fits in the
    current Target Server Memory."""
    import pyodbc
    memory = session.call(memory_state)
    try:
        size = session.call(dataset_bytes, config['schema'])
    except pyodbc.Error as exc:
        size, memory['dataset_error'] = None, str(exc).strip()
    target = memory.get('target_server_memory_kb')
    guard = dict(streams=streams, schema=config['schema'], dataset_bytes=size,
                 checked_at=datetime.now(timezone.utc).isoformat(), **memory)
    if streams > 1 and (size is None or target is None or size > target * 1024):
        shown = lambda value, scale: 'unknown' if value is None else f'{value / scale:.1f} GiB'
        knob = 'max_concurrent_queries' if config.get('timing_streams') is None and 'max_concurrent_queries' in config \
            else 'timing_streams'
        message = (f"{knob} = {streams} refused: schema {config['schema']} is {shown(size, 2 ** 30)}, "
                   f"Target Server Memory {shown(target, 2 ** 20)}")
        if not config.get('timing_streams_override'):
            raise ValueError(message + '; time it serially (or set timing_streams_override for a calibration).')
        guard.update(refused=message, override=config['timing_streams_override'])
        print(f"{message}; overridden: {config['timing_streams_override']}", flush=True)
    return guard


def server_info(connection, engine):
    version, edition, product, database = scalar_rows(connection, (
        "SELECT @@VERSION, CAST(SERVERPROPERTY('EngineEdition') AS int), "
        "CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)), DB_NAME()"))[0]
    info = dict(version=version, engine_edition=edition, product_version=product, database=database)
    columns = (('compatibility_level', 'is_result_set_caching_on') if engine == 'dw' else
               ('compatibility_level', 'is_read_committed_snapshot_on'))
    row = scalar_rows(connection, 'SELECT ' + ', '.join(f'CAST({c} AS nvarchar(32))' for c in columns) +
                      ' FROM sys.databases WHERE name = DB_NAME()')
    info['database_settings'] = dict(zip(columns, row[0])) if row else {}
    if engine == 'mssql':
        info['scoped_configurations'] = dict(scalar_rows(connection, (
            'SELECT name, CAST(value AS nvarchar(256)) FROM sys.database_scoped_configurations')))
    return info




def load_bounds(path, inputs, with_meta=False):
    from build_probe_exp.utils.plans import cardinality
    expected = {str(r['tag']): r for r in inputs}
    result = {}
    for row in read_jsonl(path):
        tag = str(row['tag'])
        if tag not in expected:
            continue  # Full-subexpression dumps also contain inputs absent from this physical plan.
        if query_key(row) != query_key(expected[tag]):
            raise ValueError(f'xBound input SQL/aliases/tag mismatch: {tag}')
        if tag in result:
            raise ValueError(f'Duplicate bound: {tag}')
        try:
            result[tag] = cardinality(row['meta']['best']['val'])
        except (KeyError, TypeError) as exc:
            raise ValueError(f'Missing meta.best.val for {tag}; regenerate bounds, including scans.') from exc
        if with_meta:
            result[tag] = (result[tag], row['meta'])
    if result.keys() != expected.keys():
        raise ValueError('xBound output does not cover exactly the extracted inputs.')
    return result


def load_nn_bounds(path, inputs):
    """nn_bounds: {augmented tag: (xBound LB, case)} of the `:nn:` inputs (saved augmented-input exports).

    ``case`` is xBound's ``meta['not-null']['case']`` (scan, joined, derived, nn_fallback); "unsupported" when
    xBound could not parse the SQL (LB 0, ``meta.unsupported``); "null_free" when xBound dropped every
    IS NOT NULL column as NULL-free (no ``not-null`` meta; the LB is the original input's)."""
    def case(meta):
        if meta.get('unsupported'):
            return 'unsupported'
        return (meta.get('not-null') or {}).get('case', 'null_free')
    return {tag: (lower, case(meta)) for tag, (lower, meta) in load_bounds(path, inputs, with_meta=True).items()}


def scale(database_name):
    match = re.search(r'-sf(\d+)$', database_name)
    return f'sf{match[1]}' if match else 'sf1'


def threads(config, server):
    for option in config['options']:
        if match := re.fullmatch(r'\s*MAXDOP\s+(\d+)\s*', option, re.I):
            return int(match[1])
    if config['engine'] == 'mssql':
        value = (server or {}).get('scoped_configurations', {}).get('MAXDOP')
        return int(value) if value and value.isdigit() else None
    return None


def summarize(output, result):
    """Persist the common result schema and its portable measurements."""
    from build_probe_exp.utils.mssql_results import normalize_results
    from build_probe_exp.export_plot_results import plot_results
    settings = result['settings']
    standard = normalize_results(result, output, engine=settings['engine'], threads=settings.get('threads'),
                                 scale=scale(settings['database_name']), version=settings.get('version'))
    save(output / 'results.json', standard)
    save(output / 'plot_results.json', plot_results(standard, output))


def label(result, tag, mode, phase):
    return f"bpe-{result['settings']['run_id']}-{tag}-{mode}-{phase}"


def labelled(config, result, sql, tag, mode, phase):
    return plans.with_label(sql, label(result, tag, mode, phase)) if config['engine'] == 'dw' else sql


def executed_checks(profile, executed_root, expected, reference, entry, mode, *, actual_of, full_actual, answer,
                    check_modes=True, barrier=False, orientation_failures=(), replay=None, partial=False,
                    unaugmented_of=None, exact_not_null=frozenset()):
    """Checks a-e for one executed rewrite (see MSSQL.md).

    ``orientation_failures`` are check-a failures found outside this function (DW per-node build rows); they
    count as role-reversal evidence when classifying spills. With ``replay`` (the compiled replay of this mode;
    ``reference_mismatches = "record"``), check (b) compares the executed plan with that replay, and its
    access-path and execution-mode deviations from the reference are recorded under ``reference_mismatches``.
    ``partial`` checks the live plan of a statement that timed out: (a) and (b) as usual; (c) exact for inputs
    already fully read (a build is complete once its probe produced rows), at most the committed actual for
    inputs still running; (d) on the warnings so far; the Top barrier and (e) stay unverified. A partial
    report without failures has status ``timeout``.
    ``unaugmented_of`` (implied_not_null = "augment") gives the null-keeping actual of an augmented input; a side
    whose rows lie above the augmented actual but at most this one (the engine kept some or all NULL join keys)
    passes (c) and is listed under ``null_keys_kept``. ``exact_not_null`` (implied_not_null = "plan") lists
    inputs whose actual already counts the IS NOT NULL the plan applies: (c) is exact for them, also behind an
    implied IS NOT NULL Filter.
    """
    failures = {key: [] for key in 'abcde'}
    comparison = plans.compare(executed_root, expected, reference)
    against = comparison if replay is None else plans.compare(executed_root, expected, replay)
    suffix = '' if replay is None else ' (vs compiled replay)'
    if not comparison['tree']:
        failures['a'].append(f'executed tree {plans.tree(executed_root)} != intended {expected}')
    if against['access_paths']:
        failures['b'].append(f'access paths changed for {against["access_paths"]}{suffix}')
    if check_modes and against['execution_modes']:
        failures['b'].append(f'estimated join modes changed for {against["execution_modes"]}{suffix}')
    reference_modes = plans.join_modes(reference)
    intended_modes = reference_modes if replay is None else plans.join_modes(replay)
    deviations = dict(access_paths=comparison['access_paths'],
                      execution_modes=comparison['execution_modes'] if check_modes else [], executed_modes=[])
    not_null = plans.not_null_inputs(executed_root)
    joins, unchecked, gaps, reductions, spills, kept = [], [], [], [], [], []
    if comparison.get('filters'):
        unchecked.append(f'implied IS NOT NULL Filter moved for {comparison["filters"]}')
    for join in profile['hash_joins']:
        if join['logical_op'] != 'Inner Join' or 'build' not in join or join.get('index_intersection'):
            continue
        build, probe = join['build'], join['probe']
        aliases = frozenset(build['aliases']) | frozenset(probe['aliases'])
        executed_mode = (join['counters'] or {}).get('execution_mode')
        if check_modes and executed_mode != intended_modes.get(aliases):
            failures['b'].append(f'join {sorted(aliases)} executed in {executed_mode}, '
                                 f'{"reference" if replay is None else "compiled replay"} '
                                 f'{intended_modes.get(aliases)}')
        if check_modes and executed_mode != reference_modes.get(aliases):
            deviations['executed_modes'].append(dict(aliases=sorted(aliases), executed=executed_mode,
                                                     reference=reference_modes.get(aliases)))
        row = dict(node_id=join['node_id'], execution_mode=executed_mode,
                   used_memory_grant_kb=(join['counters'] or {}).get('used_memory_grant_kb'),
                   warnings=join['warnings'],
                   **{k: join[k] for k in ('task_group', 'rows', 'distribution', 'build_input_rows',
                                           'probe_input_rows', 'bailout_join_partitions', 'by_node') if k in join})
        for side_name, side in (('build', build), ('probe', probe)):
            c_failures = len(failures['c'])
            tag, expected_rows = actual_of(frozenset(side['aliases']))
            # implied_not_null = "augment": the engine may keep some or all NULL join keys of an augmented input,
            # so its rows lie between the augmented and the unaugmented (null-keeping) actual.
            upper = unaugmented_of(frozenset(side['aliases'])) if unaugmented_of else None
            ceiling = expected_rows if upper is None or expected_rows is None else max(expected_rows, upper)
            row[side_name] = dict(aliases=side['aliases'], tag=tag, actual_rows=side['actual_rows'],
                                  expected_rows=expected_rows, bitmap_reduced=side['bitmap_reduced'],
                                  **{k: side[k] for k in ('input_rows', 'remote', 'received_rows', 'distribution',
                                                          'partitioned_rows') if k in side})
            if expected_rows is None:
                unchecked.append(f'{side_name} {side["aliases"]}: no committed actual')
            elif partial and not (side.get('complete') or (side_name == 'build' and (probe['actual_rows'] or 0))):
                row[side_name]['in_flight'] = True
                if (side['actual_rows'] or 0) > ceiling:
                    failures['c'].append(f'{side_name} {side["aliases"]} ({tag}): {side["actual_rows"]} rows so far '
                                         f'exceed committed {ceiling}')
                else:
                    unchecked.append(f'{side_name} {side["aliases"]}: in flight at timeout '
                                     f'({side["actual_rows"]} of {expected_rows} rows)')
            elif frozenset(side['aliases']) in not_null and frozenset(side['aliases']) not in exact_not_null:
                # Hash input after an implied IS NOT NULL: at most the tagged (null-keeping) actual.
                runtime = side.get('input_rows', side['actual_rows'])
                row[side_name].update(implied_not_null=True, runtime_rows=runtime)
                if runtime is None:
                    unchecked.append(f'{side_name} {side["aliases"]}: implied IS NOT NULL, no runtime rows')
                elif runtime > ceiling:
                    failures['c'].append(f'{side_name} {side["aliases"]} ({tag}): {runtime} rows after implied '
                                         f'IS NOT NULL exceed committed {ceiling}')
                else:
                    gaps.append(dict(node_id=join['node_id'], side=side_name, aliases=side['aliases'], tag=tag,
                                     runtime_rows=runtime, tagged_rows=ceiling, gap_rows=ceiling - runtime,
                                     **({'augmented_rows': expected_rows} if upper is not None else {})))
            elif side.get('probe_reducible') and side['actual_rows'] is not None \
                    and side['actual_rows'] < expected_rows and side.get('partitioned_rows') != expected_rows:
                # DW: probe-subtree rows are counted after runtime bitmap filtering (at most the logical count).
                reductions.append(dict(node_id=join['node_id'], side=side_name, aliases=side['aliases'], tag=tag,
                                       runtime_rows=side['actual_rows'], committed_rows=expected_rows,
                                       factor=expected_rows / max(side['actual_rows'], 1),
                                       bitmap=side['bitmap_reduced']))
                row[side_name]['runtime_reduced'] = True
            elif side['bitmap_reduced'] and side['actual_rows'] is not None and side['actual_rows'] < expected_rows:
                unchecked.append(f'{side_name} {side["aliases"]}: bitmap-reduced')
            elif side_name == 'probe' and build['actual_rows'] == 0:
                unchecked.append(f'probe {side["aliases"]}: skipped after empty build')
            elif side['actual_rows'] != expected_rows and side.get('partitioned_rows') == expected_rows:
                # DW: equal per-node rows looked replicated, but the input is partitioned (sum over nodes).
                row[side_name].update(actual_rows=expected_rows, distribution='partitioned',
                                      distribution_resolved=True)
            elif (side['actual_rows'] is not None and upper is not None
                  and expected_rows < side['actual_rows'] <= upper):
                # The engine kept (some) NULL join keys of this augmented input up to the hash join.
                row[side_name]['null_keys_kept'] = True
                kept.append(dict(node_id=join['node_id'], side=side_name, aliases=side['aliases'], tag=tag,
                                 runtime_rows=side['actual_rows'], augmented_rows=expected_rows,
                                 unaugmented_rows=upper, all_kept=side['actual_rows'] == upper))
            elif side['actual_rows'] != expected_rows:
                failures['c'].append(f'{side_name} {side["aliases"]} ({tag}): {side["actual_rows"]} rows, '
                                     f'committed {expected_rows}')
            if side_name == 'build':
                build_deviates = len(failures['c']) > c_failures
        # Orientation decisions use committed actuals, never runtime (possibly bitmap-reduced) probe rows.
        committed = (row['build']['expected_rows'], row['probe']['expected_rows'])
        if mode == 'actual' and None not in committed and committed[0] > committed[1]:
            failures['c'].append(f'actual mode builds larger side {build["aliases"]}: '
                                 f'committed {committed[0]} > {committed[1]}')
        if any(w['kind'] in SPILL_WARNINGS for w in join['warnings']):
            spills.append(_classify_spill(join, row, profile, build_deviates))
        joins.append(row)
    if mode == 'actual':
        for decision in entry['decisions']:
            if (decision['original_build']['actual_rows'] == decision['original_probe']['actual_rows']
                    and decision['flipped']):
                failures['c'].append(f'tie flipped at {decision["path"]}')
    if len(joins) != len(entry['decisions']):
        failures['a'].append(f'{len(joins)} executed inner hash joins, {len(entry["decisions"])} intended')
    outcomes = set()
    for spill in spills:
        if failures['a'] or orientation_failures:
            spill['reasons'].insert(0, 'executed tree or build/probe sides differ from the intent')
        spill['classification'] = 'forcing' if spill['reasons'] else 'outcome'
        if spill['reasons']:
            failures['d'].append(f"spill at Hash Match {spill['node_id']} is a forcing problem: "
                                 f"{'; '.join(spill['reasons'])}")
        else:
            outcomes.add(spill['node_id'])
    warnings = profile['statement_warnings'] + [w for o in profile['operator_warnings'] for w in o['warnings']
                                                if not (o['node_id'] in outcomes and w['kind'] in SPILL_WARNINGS)]
    advisories = [w for w in warnings if (w['kind'], w.get('GrantWarningKind')) in ADVISORY_WARNINGS]
    if blocking := [w for w in warnings if w not in advisories]:
        failures['d'].append(f'warnings: {sorted({w["kind"] for w in blocking})}')
    if barrier and not profile['tops']:
        failures['a'].append('count barrier Top missing from the executed plan')
    for top in profile['tops'] if not partial else ():
        if top['actual_rows'] != top['input_rows']:
            failures['e'].append(f'Top {top["node_id"]} returned {top["actual_rows"]} of {top["input_rows"]} rows')
    if partial:
        unchecked.append('result and count barrier: statement timed out')
    elif full_actual is None:
        unchecked.append('result: no committed full-query actual')
    elif answer != [[full_actual]]:
        failures['e'].append(f'result {answer} != committed {full_actual}')
    checks = {k: not v for k, v in failures.items()}
    if partial:
        checks['e'] = None
    return dict(status='failed' if any(failures.values()) else 'timeout' if partial else 'passed',
                checks=checks,
                failures=[f'{k}: {m}' for k, v in failures.items() for m in v], unchecked=unchecked,
                advisories=advisories,
                memory_grant=profile['memory_grant'], query_time=profile['query_time'],
                degree_of_parallelism=profile['degree_of_parallelism'], spills=profile['spills'],
                statement_warnings=profile['statement_warnings'], tops=profile['tops'], hash_joins=joins,
                **({'hash_spills': spills} if spills else {}),
                **({'reference_mismatches': deviations} if replay is not None and any(deviations.values()) else {}),
                **({'implied_not_null': gaps} if gaps else {}),
                **({'null_keys_kept': kept} if kept else {}),
                **({'probe_reductions': reductions} if reductions else {}))


OVERLAP_FIELDS = ('overlap_count', 'overlap_max')


def overlaps(windows):
    """Per (start, end) window: (other windows overlapping it, most other windows running at one instant in it).

    Windows that only touch at an endpoint do not overlap.
    """
    windows = [(start, max(end, start + 1e-6)) for start, end in windows]
    starts, ends = sorted(s for s, _ in windows), sorted(e for _, e in windows)
    delta = Counter()
    for start, end in windows:
        delta[start] += 1
        delta[end] -= 1
    points, active, current = sorted(delta), [], 0
    for point in points:
        current += delta[point]
        active.append(current)  # running from this point to the next
    return [(bisect_left(starts, end) - bisect_right(ends, start) - 1,
             max(active[bisect_left(points, start):bisect_left(points, end)]) - 1) for start, end in windows]


def _instant(value):
    return (value if isinstance(value, datetime) else datetime.fromisoformat(value)).timestamp()


def record_overlaps(records):
    """Set ``overlap_count`` and ``overlap_max`` on records with started_at and ended_at.

    Records with the same window are one execution (a report or run shared by several modes or grid points).
    """
    windows = {}
    for record in records:
        if record.get('started_at') and record.get('ended_at'):
            windows.setdefault((record['started_at'], record['ended_at']), []).append(record)
    found = overlaps([(_instant(start), _instant(end)) for start, end in windows])
    for (count, peak), group in zip(found, windows.values()):
        for record in group:
            record.update(overlap_count=count, overlap_max=peak)


def concurrency_summary(records, workers):
    """Overlap distribution over executions (records with overlap fields; shared records counted once)."""
    unique = {(r['started_at'], r['ended_at']): r for r in records if 'overlap_max' in r}
    peaks = [r['overlap_max'] for r in unique.values()]
    counts = [r['overlap_count'] for r in unique.values()]
    return dict(max_concurrent_queries=workers, executions=len(unique), alone=sum(p == 0 for p in peaks),
                by_overlap_max=dict(sorted(Counter(peaks).items())),
                overlap_count_median=statistics.median(counts) if counts else None,
                overlap_count_max=max(counts, default=None))


def run_workers(config, items, work, count, *, state=None):
    """Run ``work(item, session, (worker, state))`` for every item on ``count`` threads with one Session each.

    Workers take whole items in the given order; ``state['active']`` counts items in progress. The first error
    stops the other workers after their current item and is re-raised. The main thread joins in short waits so
    signal handlers (resilient runner) still run; on an exception there it stops the workers and re-raises.
    """
    state = dict(active=0) if state is None else state
    state.setdefault('active', 0)
    queue, lock, stop, errors = list(reversed(items)), threading.Lock(), threading.Event(), []

    def worker(index):
        session = Session(config)
        try:
            while not stop.is_set():
                with lock:
                    if not queue:
                        return
                    item = queue.pop()
                    state['active'] += 1
                try:
                    work(item, session, (index, state))
                finally:
                    with lock:
                        state['active'] -= 1
        except BaseException as exc:
            errors.append(exc)
            stop.set()
        finally:
            session.close()

    threads = [threading.Thread(target=worker, args=(i,), name=f'bpe-worker-{i}', daemon=True)
               for i in range(max(1, min(count, len(items))))]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            while thread.is_alive():
                thread.join(1)
    except BaseException:
        stop.set()
        raise
    if errors:
        raise errors[0]


def validation_report(result):
    rows, totals = [], {}
    for query in result['queries']:
        for mode, entry in query['modes'].items():
            executed = entry.get('executed')
            if not executed:
                continue
            rows.append(dict(query=query['tag'], mode=mode, flips=entry['flips'], status=executed['status'],
                             checks=executed['checks'], failures=executed['failures'],
                             unchecked=executed.get('unchecked', []), result=executed.get('result'),
                             memory_grant=executed.get('memory_grant'), spills=executed.get('spills'),
                             tops=executed.get('tops'), hash_joins=executed.get('hash_joins'),
                             advisories=executed.get('advisories'), telemetry=executed.get('telemetry'),
                             reused_execution=executed.get('reused_execution'),
                             **({'reused_from': executed['reused_from']} if executed.get('reused_from') else {}),
                             **{k: executed[k] for k in ('started_at', 'ended_at', 'worker') + OVERLAP_FIELDS
                                if k in executed},
                             sql_sha256=executed.get('sql_sha256'),
                             **({k: executed[k] for k in ('timed_out', 'timeout_s', 'live_plan_captured_at',
                                                          'live_plan_error') if executed.get(k)}),
                             **({'implied_not_null': executed['implied_not_null']}
                                if executed.get('implied_not_null') else {}),
                             **({'null_keys_kept': executed['null_keys_kept']}
                                if executed.get('null_keys_kept') else {}),
                             **({'probe_reductions': executed['probe_reductions']}
                                if executed.get('probe_reductions') else {}),
                             **({'hash_spills': executed['hash_spills']} if executed.get('hash_spills') else {}),
                             **({'reference_mismatches': executed['reference_mismatches']}
                                if executed.get('reference_mismatches') else {})))
            for check, passed in executed['checks'].items():
                bucket = totals.setdefault(check, dict(passed=0, failed=0, unverified=0))
                bucket['unverified' if passed is None else 'passed' if passed else 'failed'] += 1
    return dict(engine=result['settings']['engine'], run_id=result['settings']['run_id'],
                checked=len(rows), failed=sum(r['status'] == 'failed' for r in rows),
                telemetry_incomplete=sum(r['status'] == 'telemetry_incomplete' for r in rows),
                timed_out=sum(r['status'] == 'timeout' for r in rows),
                checks=totals, concurrency=concurrency_summary(
                    rows, result['settings'].get('max_concurrent_queries') or 1), queries=rows)


def _lb_tag(side):
    """Tag of the xBound input whose LB the side's clipped decision used (nn_bounds: the `:nn:` input)."""
    return side['augmented_tag'] if side.get('lb_source') == 'nn' else side['subexpression_tag']


def annotate_violations(violations, queries, xbound_args):
    """Attach the clipped decisions each LB > actual input touches, and whether capping the LB changes them."""
    theta = xbound_args[1] if len(xbound_args) > 1 else None
    for violation in violations:
        violation.update(theta=theta, ratio=violation['lower_bound'] / max(violation['actual'], 1), decisions=[])
        for query in queries:
            entry = query['modes'].get('clipped')
            for decision in entry['decisions'] if entry else ():
                sides = [decision['original_probe'], decision['original_build']]
                hit = [s for s in sides if _lb_tag(s) == violation['tag']]
                if not hit:
                    continue
                capped = [max(s['estimated_rows'], min(s['lower_bound_rows'], s['actual_rows']))
                          if _lb_tag(s) == violation['tag'] else s['clipped_rows'] for s in sides]
                for s in hit:
                    s['lower_bound_exceeds_actual'] = True
                    violation['decisions'].append(dict(
                        query=query['tag'], path=decision['path'],
                        side='build' if s is decision['original_build'] else 'probe',
                        flipped=decision['flipped'], clipped_rows=s['clipped_rows'],
                        estimated_rows=s['estimated_rows'],
                        changed_if_capped=(capped[1] > capped[0]) != decision['flipped']))
    return violations


def run(config, output, *, audit_only=False, prepare_only=False, validate_only=False, bounds_file=None,
        count_cache=None, validation_cache=None, reuse_executed=False, timing_jobs=None, nn_bounds_file=None,
        selection=None):
    """Audit, prepare and gate one grid point, then queue it for timing.

    With ``timing_select``, ``selection`` (a list, from ``main``) collects the prepared state instead; ``main``
    selects over the whole sweep and calls ``gate``. Without it, the selection covers this grid point only.
    """
    engine = config['engine']
    if engine != 'mssql':
        raise ValueError('This artifact supports the mssql engine only.')
    queries = read_jsonl(ROOT / config['workload'], workload=True)
    if config.get('query_tags'):
        wanted = set(config['query_tags'])
        missing = wanted - {str(q['tag']) for q in queries}
        if missing:
            raise ValueError(f'Unknown query tags: {sorted(missing)}')
        queries = [q for q in queries if str(q['tag']) in wanted]
    if config.get('limit'):
        queries = queries[:config['limit']]
    expressions = read_jsonl(ROOT / config['subexpressions'])
    canonical = {(str(r['tag']).split('->')[0], frozenset(r['config'])): definition(r) for r in expressions}
    if len(canonical) != len(expressions):
        raise ValueError('Duplicate canonical subexpressions.')
    modes = config.get('modes', list(plans.MODES))
    if not modes or len(set(modes)) != len(modes) or set(modes) - set(plans.MODES):
        raise ValueError(f'Select unique modes of {plans.MODES}.')
    for key in ('repetitions', 'warmups'):
        value = config.get(key, 1 if key == 'repetitions' else 0)
        if type(value) is not int or value < (1 if key == 'repetitions' else 0):
            raise ValueError(f'Invalid {key}.')
        config[key] = value
    if config.get('timeout', 1800) <= 0:
        raise ValueError('timeout must be positive.')
    options = list(config.get('options', []))
    estimates = config.get('estimates', 'plan')
    if estimates not in ('plan', 'isolated'):
        raise ValueError('estimates must be "plan" or "isolated".')
    reference_options, replay_options = statement_options(config, engine)
    barrier = bool(config.get('count_barrier', False))
    check_paths = config.get('verify_access_paths', True)
    check_modes = config.get('verify_execution_modes', True)
    validate = config.get('validate_executed', True)
    violation_policy = config.get('bound_violations', 'error')
    if violation_policy not in ('error', 'record'):
        raise ValueError('bound_violations must be "error" or "record".')
    config['executed_plans'] = config.get('executed_plans', 'statistics_xml')
    if config['executed_plans'] not in {'statistics_xml'}:
        raise ValueError(f'executed_plans {config["executed_plans"]!r} is not supported for {engine}.')
    config['identifier_case'] = config.get('identifier_case', 'as_written')
    if config['identifier_case'] not in ('as_written', 'catalog'):
        raise ValueError('identifier_case must be "as_written" or "catalog".')
    config['reference_mismatches'] = config.get('reference_mismatches', 'fail')
    if config['reference_mismatches'] not in ('fail', 'record'):
        raise ValueError('reference_mismatches must be "fail" or "record".')
    # Not stored back into config when unset, so default runs keep byte-identical settings.
    not_null_mode = config.get('implied_not_null', 'off')
    if not_null_mode not in ('off', 'augment', 'plan'):
        raise ValueError('implied_not_null must be "off", "augment" or "plan".')
    augment_not_null = not_null_mode in ('augment', 'plan')
    nn_bounds = config.get('nn_bounds', False)
    if type(nn_bounds) is not bool:
        raise ValueError('nn_bounds must be true or false.')
    if nn_bounds and not_null_mode != 'plan':
        raise ValueError('nn_bounds = true needs implied_not_null = "plan".')
    if nn_bounds and bounds_file is not None and nn_bounds_file is None:
        raise ValueError('nn_bounds with --bounds also needs --nn-bounds (xBound export of the :nn: inputs).')
    timing = not (audit_only or prepare_only or validate_only)
    if timing and (config['warmups'] < 1 or config['repetitions'] < 3):
        raise ValueError('Warm timing needs warmups >= 1 and repetitions >= 3 (see MSSQL.md).')
    for key, default in (('cold_retries', 2), ('cold_block_retries', 1)):
        config[key] = config.get(key, default)
        if type(config[key]) is not int or config[key] < 0:
            raise ValueError(f'Invalid {key}.')
    config['warm_remote_storage_mb'] = float(config.get('warm_remote_storage_mb', 1.0))
    # Not stored back into config when unset, so serial runs keep byte-identical settings and resume compatibility.
    streams = config.get('timing_streams')
    if streams is not None:
        if type(streams) is not int or streams < 1:
            raise ValueError('timing_streams must be a positive integer.')
        if engine != 'mssql':
            raise ValueError('timing_streams is mssql only; DW timing stays serial.')
    concurrency = config.get('max_concurrent_queries')
    if concurrency is not None:
        if type(concurrency) is not int or concurrency < 1:
            raise ValueError('max_concurrent_queries must be a positive integer.')
        if streams is not None:
            raise ValueError('max_concurrent_queries replaces timing_streams; set only one of them.')
    concurrency = concurrency or 1
    guarded = streams is not None or (engine == 'mssql' and concurrency > 1)
    if guarded:
        config['timing_monitor_s'] = config.get('timing_monitor_s', 30)
        if type(config['timing_monitor_s']) not in (int, float) or config['timing_monitor_s'] <= 0:
            raise ValueError('timing_monitor_s must be positive.')
        override = config.get('timing_streams_override')
        if override is not None and (not isinstance(override, str) or not override.strip()):
            raise ValueError('timing_streams_override must be a non-empty reason.')
    elif config.keys() & {'timing_monitor_s', 'timing_streams_override'}:
        raise ValueError('timing_monitor_s and timing_streams_override need timing_streams or (mssql) '
                         'max_concurrent_queries > 1.')
    if timing and timing_jobs is None:
        raise ValueError('Timing runs through main(): all grid points share one warm, interleaved timing phase.')
    select = config.get('timing_select')
    if select is not None:
        if select not in TIMING_SELECTIONS:
            raise ValueError(f'timing_select must be one of {TIMING_SELECTIONS}.')
        if not {'min_estimate', 'clipped'} <= set(modes):
            raise ValueError('timing_select = "xbound_changed" needs the min_estimate and clipped modes.')
    output.mkdir(parents=True, exist_ok=True)
    print(f'Output: {output}', flush=True)
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')
    result = dict(status='preparing', settings={
        **config, 'modes': modes, 'run_id': run_id, 'query_options': replay_options,
        'reference_options': reference_options, 'estimates': estimates, 'count_barrier': barrier,
        'cache_policy': ('warm: per-query warmups immediately before its measured rounds; no cache reset; '
                         'warmth verified per run (mssql STATISTICS IO base-table storage reads = 0; '
                         'dw queryinsights remote storage ~0 MB and no result-cache hit)'),
        'timing': 'execution_time_s = server execution elapsed (SET STATISTICS TIME), compile excluded; '
                  'client_time_s = execute + fetch',
        'measurement': ('timing_report: per-query median of warm ok runs; summary: median of complete round sums '
                        'of server execution elapsed; warmups excluded'),
        'reference': ('comma-join SQL with OPTION (HASH JOIN, options)' if 'HASH JOIN' in reference_options
                      else 'comma-join SQL with OPTION (options)'),
        'replay': ('nested (build) INNER HASH JOIN (probe) with OPTION (FORCE ORDER, '
                   + ('FORCE SINGLE NODE PLAN, ' if 'FORCE SINGLE NODE PLAN' in replay_options else '')
                   + 'options)'),
        'hostname': platform.node(),
        'mode_order': ('interleaved per query and round: baseline (estimated), distinct clipped SQL of the grid, '
                       'actual; order rotated by round; byte-identical SQL timed once (shared_timing)'),
        'execution_order': ('per grid point: audit, prepare, executed-plan validation; then one timing phase over '
                            'the grid: per query compiled-plan check, warmups, measured rounds'),
        'started_at': datetime.now(timezone.utc).isoformat(), 'output': str(output),
        'experiment_sha256': hashlib.sha256(Path(__file__).read_bytes() +
                                            (Path(__file__).parent / 'utils/showplan_plans.py').read_bytes()).hexdigest(),
        'actual_source': f'dataset-specific act:: subexpressions cache; {engine} COUNT_BIG(*) for missing inputs',
        'executed_orientation': 'verified per Hash Match from SET STATISTICS XML executed plans'},
        selected_queries=len(queries), queries=[], audit=dict(queries=0, hash_joins=0))
    result['settings']['timing_enabled'] = timing
    result['settings']['timing_protocol'] = dict(
        version=TIMING_PROTOCOL_VERSION, warmups=config['warmups'], repetitions=config['repetitions'],
        order='rotate', cold_retries=config['cold_retries'],
        **(dict(cold_block_retries=config['cold_block_retries'],
                warm_remote_storage_mb=config['warm_remote_storage_mb']) if engine == 'dw' else {}),
        **(dict(streams=streams) if streams is not None else {}),
        **(dict(max_concurrent_queries=concurrency) if concurrency > 1 else {}))
    if concurrency > 1:
        result['settings']['concurrency_policy'] = (
            f'up to {concurrency} queries at once, one connection per worker; the executed-plan gate and timing '
            'hand out whole queries in workload order and a worker runs all modes of its query (gate: modes in '
            'order; timing: compiled-plan check, warmups, rotated measured rounds), so paired modes share the '
            'same load; per execution: started_at, ended_at, overlap_count (other executions overlapping it) and '
            'overlap_max (most other executions running at one instant)')
    if streams is not None:
        result['settings']['stream_policy'] = (
            f'{streams} connection(s); each owns whole query blocks (compiled-plan check, warmups, rotated '
            'measured rounds) taken from the workload-ordered queue; per run: stream, concurrent_streams, '
            'server CPU, session RESOURCE_SEMAPHORE wait; memory sampled every timing_monitor_s '
            '(timing_monitor.json)')
    # Load before this run overwrites results.json; siblings are the other grid points of the same target.
    archive = saved_executions(sorted(p for p in output.parent.iterdir() if p.is_dir()),
                               result['settings']) if reuse_executed else {}
    if reuse_executed:
        print(f'Reusable saved executions: {len(archive)}.', flush=True)
    # The result-level bound_violations list is copied into settings by normalize_results.
    result['settings']['bound_violation_policy'] = result['settings'].pop('bound_violations', violation_policy)
    roots, parsed, inputs, expected_trees, sides = {}, {}, {}, {}, []
    augmented, augment, nn_sources = {}, {}, ({} if not_null_mode == 'plan' else None)
    session = Session(config)
    try:
        info = session.call(server_info, engine)
        result['server'] = [info['version'], info['product_version'], info['database']]
        result['server_settings'] = info
        result['settings'].update(version=info['product_version'], threads=threads(config, info))
        if timing and streams is not None:
            result['settings']['timing_streams_guard'] = streams_guard(session, config, streams)
        elif streams is None and guarded and not (audit_only or prepare_only):
            result['settings']['timing_streams_guard'] = streams_guard(session, config, concurrency)
        catalog = session.call(load_catalog, config['schema']) if config['identifier_case'] == 'catalog' else None
        default_plans, failures = {}, []
        for query in queries:
            tag = str(query['tag'])
            q = parsed[tag] = plans.Query.parse(query['sql'], config['schema'], barrier=barrier, catalog=catalog)
            directory = output / 'plans' / ('query_' + quote(tag, safe=''))
            directory.mkdir(parents=True, exist_ok=True)
            if 'HASH JOIN' in reference_options:
                default = session.call(showplan, q.comma_sql(options))
                (directory / 'default_plan.sqlplan').write_text(default)
                try:
                    plans.extract(default, q.tables)
                    all_hash = True
                except ValueError:
                    all_hash = False
                default_plans[tag] = dict(all_hash=all_hash, joins=plans.join_operators(default, q.tables))
            reference_sql = q.comma_sql(reference_options)
            reference = session.call(showplan, reference_sql)
            (directory / 'optimized_plan.sqlplan').write_text(reference)
            (directory / 'optimized.sql').write_text(reference_sql + '\n')
            try:
                root = plans.extract(reference, q.tables)
            except ValueError as exc:
                failures.append(dict(query=tag, error=str(exc)))
                print(f'Q{tag}: extraction failed: {exc}', flush=True)
                continue
            if conflict := distributed_reference(config, reference):
                failures.append(dict(query=tag, error=conflict))
                print(f'Q{tag}: {conflict}', flush=True)
                continue
            if estimates == 'plan' and any(j.left.bitmap_reduced or j.right.bitmap_reduced
                                           for j in plans.joins(root)):
                raise ValueError(f'Q{tag}: bitmap-reduced join inputs; use estimates = "isolated".')
            roots[tag] = root
            properties = plans.plan_properties(reference)
            result['queries'].append(dict(tag=tag, sql=query['sql'], tsql=reference_sql,
                                          optimized_plan_sha256=fingerprint(plans.structure(root)),
                                          reference=dict(cost=properties['cost'], dop=properties['dop'],
                                                         batch_mode_on_rowstore=properties['batch_mode_on_rowstore'],
                                                         execution_modes=properties['execution_modes'],
                                                         bitmaps=properties['bitmaps'],
                                                         **({'moves': plans.moves(reference)} if engine == 'dw'
                                                            else {})), modes={}))
            for join in plans.joins(root):
                result['audit']['hash_joins'] += 1
                for side, child in (('probe', join.left), ('build', join.right)):
                    key = (tag, child.aliases)
                    if key not in canonical:
                        raise ValueError(f'No canonical input: {tag}, {sorted(child.aliases)}')
                    inputs[str(canonical[key]['tag'])] = canonical[key]
                    extra, plan_entry = {}, {}
                    if not_null_mode == 'plan':
                        columns, source, fallback = plan_not_null_columns(q, child)
                        nn_sources[key] = source
                        extra = dict(nn_source=source, **({'nn_fallback': fallback} if fallback else {}))
                        plan_entry = dict(nn_source=source, exact=not fallback)
                    elif augment_not_null:
                        columns = q.implied_not_null(child.aliases)
                    if augment_not_null and columns:
                        row = augmented_input(canonical[key], columns)
                        augmented[row['tag']] = row
                        augment[key] = dict(tag=row['tag'], base_tag=str(canonical[key]['tag']),
                                            columns=row['not_null'], **plan_entry)
                        extra.update(implied_not_null_columns=row['not_null'], augmented_tag=row['tag'])
                    sides.append(dict(query=tag, join_path=join.path, side=side,
                                      tag=str(canonical[key]['tag']), aliases=sorted(child.aliases),
                                      estimated_rows=child.rows, bitmap_reduced=child.bitmap_reduced,
                                      **({'implied_not_null': True} if child.implied_not_null else {}), **extra))
            result['audit']['queries'] += 1
        if not_null := [s for s in sides if s.get('implied_not_null')]:
            # Inputs behind an implied IS NOT NULL Filter: the tagged actual can exceed the runtime input.
            result['audit']['implied_not_null_inputs'] = [{k: s[k] for k in ('query', 'join_path', 'side', 'tag',
                                                                             'aliases')} for s in not_null]
            print(f'Implied IS NOT NULL inputs: {len(not_null)} '
                  f'''({"counted with the plan's IS NOT NULL" if not_null_mode == 'plan'
                       else 'tagged actuals may overcount'}).''', flush=True)
        if default_plans:
            result['audit']['default_plans'] = dict(
                all_hash=sum(p['all_hash'] for p in default_plans.values()),
                not_all_hash=sorted((t for t, p in default_plans.items() if not p['all_hash']), key=natural_key),
                join_operators=dict(sum((Counter(p['joins']) for p in default_plans.values()), Counter())),
                queries=default_plans)
        result['audit']['extraction_failures'] = failures
        print(f"Audit: {result['audit']['queries']}/{len(queries)} queries extracted, "
              f"{result['audit']['hash_joins']} INNER hash joins, {len(failures)} failures.", flush=True)
        if default_plans:
            d = result['audit']['default_plans']
            print(f"Default plans: {d['all_hash']}/{len(default_plans)} all-hash; join operators "
                  f"{d['join_operators']}.", flush=True)
        benchmark = Path(config['workload']).stem.split('-')[0]
        input_path = output / f'{benchmark}-build_probe_inputs.jsonl'
        input_path.write_text(''.join(json.dumps(r) + '\n' for r in inputs.values()))
        result['input_sha256'] = hashlib.sha256(input_path.read_bytes()).hexdigest()
        if augment_not_null:
            # Not xBound inputs (no IS NOT NULL support): their actuals come from the act:: cache or COUNT_BIG.
            augmented_path = output / f'{benchmark}-implied_not_null_inputs.jsonl'
            augmented_path.write_text(''.join(json.dumps(r) + '\n' for r in augmented.values()))
            result['audit']['implied_not_null_augment'] = dict(
                path=str(augmented_path), sides=sum('augmented_tag' in s for s in sides),
                inputs=len(augmented), **(plan_not_null_audit(sides) if not_null_mode == 'plan' else {}))
            print(f'Implied IS NOT NULL augmentation ({not_null_mode}): {len(augmented)} augmented inputs for '
                  f"{result['audit']['implied_not_null_augment']['sides']} decision sides.", flush=True)
            if not_null_mode == 'plan':
                report = result['audit']['implied_not_null_augment']
                print(f"IS NOT NULL sources per side: {report['nn_source']}; range fallback for "
                      f"{report['range_fallback_sides']} sides.", flush=True)
        save(input_path.with_suffix('.manifest.json'), dict(
            engine=engine, database=config['database_name'], schema=config['schema'],
            threads=result['settings']['threads'], workload=str(ROOT / config['workload']),
            query_tags=[q['tag'] for q in result['queries']], sides=sides))
        if audit_only:
            result['status'] = 'audit_complete'
            return result
        if failures:
            raise ValueError(f'{len(failures)} reference plans are not INNER hash-join trees.')
        isolated = {}
        if estimates == 'isolated':
            for t, row in inputs.items():
                isolated[t] = plans.input_estimate(session.call(
                    showplan, plans.Query.parse(row['sql'], config['schema'], barrier=barrier,
                                     catalog=catalog).comma_sql(reference_options)))
            print(f'Isolated estimates compiled for {len(isolated)} inputs.', flush=True)
        saved_actuals = {}
        source = ROOT / config['subexpressions']
        cached = attach_actuals(list(inputs.values()) + [canonical[q['tag'], frozenset(parsed[q['tag']].tables)]
                                                         for q in result['queries']
                                                         if (q['tag'], frozenset(parsed[q['tag']].tables)) in canonical]
                                + list(augmented.values()),
                                source, database=config['database_name'], allow_embedded=False)
        saved_actuals = {query_key(row): row['act'] for row in cached if has_actual(row)}
        result['actuals_cache'] = dict(path=str(actuals_file(source, database=config['database_name'])),
                                       reused_inputs=sum(query_key(r) in saved_actuals for r in inputs.values()),
                                       missing_inputs=sum(query_key(r) not in saved_actuals for r in inputs.values()))
        if augment_not_null:
            result['actuals_cache'].update(
                reused_augmented=sum(query_key(r) in saved_actuals for r in augmented.values()),
                missing_augmented=sum(query_key(r) not in saved_actuals for r in augmented.values()))
        print(f"Saved actuals: {result['actuals_cache']['reused_inputs']}/{len(inputs)} inputs.", flush=True)
        bounds, nn_lower = {}, None
        if 'clipped' in modes:
            if bounds_file is None:
                raise ValueError('Select a saved lower-bound dump with --bounds.')
            bounds = load_bounds(bounds_file, inputs.values())
            result['settings']['xbound_estimates'] = str(bounds_file)
            result['bounds_sha256'] = hashlib.sha256(bounds_file.read_bytes()).hexdigest()
            if nn_bounds:
                # Clipped uses the NULL-aware LB of each plan-augmented side's `:nn:` input (MSSQL.md).
                nn_lower = {}
                if augmented:
                    if nn_bounds_file is None:
                        raise ValueError('Select the saved augmented dump with --nn-bounds.')
                    nn_lower = load_nn_bounds(nn_bounds_file, augmented.values())
                    result['settings']['xbound_nn_estimates'] = str(nn_bounds_file)
                    result['nn_bounds_sha256'] = hashlib.sha256(nn_bounds_file.read_bytes()).hexdigest()

        def estimate_of(tag, child):
            return isolated[tag] if estimates == 'isolated' else child.rows

        def side_lower(tag, aliases):
            """(xBound LB used by clipped, nn case or None) of one decision side."""
            t = str(canonical[tag, aliases]['tag'])
            if nn_lower and (tag, aliases) in augment:
                return nn_lower[augment[tag, aliases]['tag']]
            return bounds[t], None

        if bounds:
            affected, tag_lb_flips = [], 0
            for query in result['queries']:
                tag = query['tag']

                def lower_lookup(child, tag_lb=False):
                    t = str(canonical[tag, child.aliases]['tag'])
                    return estimate_of(t, child), None, bounds[t] if tag_lb else side_lower(tag, child.aliases)[0], t

                entry = plans.prepare(parsed[tag], roots[tag], 'clipped', lower_lookup, options=replay_options)
                if entry['flips']:
                    affected.append(dict(query=tag, flips=entry['flips']))
                if nn_lower is not None:
                    tag_lb_flips += plans.prepare(parsed[tag], roots[tag], 'clipped',
                                                  lambda child: lower_lookup(child, tag_lb=True),
                                                  options=replay_options)['flips']
            flips = dict(flips=sum(q['flips'] for q in affected), queries_with_flips=len(affected),
                         affected_queries=affected)
            if nn_lower is not None:
                lb_sides = [(s, augment.get((s['query'], frozenset(s['aliases'])))) for s in sides]
                cases = Counter(nn_lower[a['tag']][1] for s, a in lb_sides if a)
                changed = sorted(t for t, r in augmented.items() if nn_lower[t][0] != bounds[r['base_tag']])
                flips['nn_bounds'] = dict(
                    lb_source=dict(sorted(Counter('nn' if a else 'tag' for _, a in lb_sides).items())),
                    nn_case=dict(sorted(cases.items())), nn_inputs=len(nn_lower),
                    nn_input_cases=dict(sorted(Counter(c for _, c in nn_lower.values()).items())),
                    lb_changed_inputs=len(changed), lb_changed_tags=changed, flips_with_tag_lb=tag_lb_flips)
                print(f"nn_bounds: LB source per side {flips['nn_bounds']['lb_source']}, cases {dict(cases)}; "
                      f"{len(changed)}/{len(nn_lower)} :nn: LBs differ from the tag LB; clipped flips "
                      f"{flips['flips']} (tag LBs: {tag_lb_flips}).", flush=True)
            result['audit']['clipped'] = flips
            print(f"Clipped: {flips['flips']} flips across {flips['queries_with_flips']} queries.", flush=True)
        actuals, violations, computed = {}, [], 0
        checked_bounds = {**bounds, **{t: lower for t, (lower, _) in (nn_lower or {}).items()}}
        count_cache = {} if count_cache is None else count_cache
        count_options = [o for o in reference_options if o != 'HASH JOIN'] + ['HASH JOIN']
        for i, (tag, row) in enumerate([*inputs.items(), *augmented.items()], 1):
            key = query_key(row)
            if key in saved_actuals:
                count_cache[row['sql']] = saved_actuals[key]
            elif row['sql'] not in count_cache:
                sql = plans.Query.parse(row['sql'], config['schema'], barrier=barrier,
                                        catalog=catalog).comma_sql(count_options)
                _, answer, _, _ = session.call(execute, labelled(config, result, sql, tag.replace('>', ''),
                                                                 'count', 'c'))
                count_cache[row['sql']] = int(answer[0][0])
                computed += 1
            actuals[tag] = count_cache[row['sql']]
            if tag in checked_bounds and checked_bounds[tag] > actuals[tag] * (1 + 1e-9) + 1e-9:
                violations.append(dict(tag=tag, lower_bound=checked_bounds[tag], actual=actuals[tag], sql=row['sql']))
            if computed and i % 25 == 0:
                print(f'Input actuals resolved: {i}/{len(inputs) + len(augmented)}; {computed} counted on {engine}.',
                      flush=True)
        result['actuals_cache']['computed_inputs'] = computed
        write_actuals(output / actuals_file(input_path, database=config['database_name']).name,
                      [{**row, 'act': actuals[tag]} for tag, row in inputs.items()])
        if augment_not_null:
            write_actuals(output / actuals_file(augmented_path, database=config['database_name']).name,
                          [{**row, 'act': actuals[tag]} for tag, row in augmented.items()])
        result['bound_violations'] = violations
        save(output / 'bound_validation.json', dict(checked=len(checked_bounds), violations=violations))
        if bounds:
            result['audit']['clipped']['bound_validation'] = 'failed' if violations else 'passed'
        full_actuals = {}
        for query in result['queries']:
            key = (query['tag'], frozenset(parsed[query['tag']].tables))
            if key in canonical and query_key(canonical[key]) in saved_actuals:
                full_actuals[query['tag']] = saved_actuals[query_key(canonical[key])]
                query['expected_actual'] = full_actuals[query['tag']]
        mismatches, replay_moved = [], []
        for query in result['queries']:
            tag, root, q = query['tag'], roots[query['tag']], parsed[query['tag']]
            lookup = decision_lookup(tag, canonical, estimate_of, actuals, bounds, augment, nn_sources, nn_lower)
            for mode in plans.MODES:
                if mode not in modes:
                    continue
                entry = plans.prepare(q, root, mode, lookup, options=replay_options)
                replay_xml = session.call(showplan, entry['sql'])
                expected_trees[tag, mode] = entry.pop('tree')
                replay = plans.extract(replay_xml, q.tables)
                if not_null_mode == 'plan':
                    for aliases in not_null_moved(q, root, replay):
                        replay_moved.append(dict(query=tag, mode=mode, aliases=sorted(aliases)))
                        if (tag, aliases) in augment:
                            # Gate (c) cannot be exact when the replay applies other IS NOT NULL columns.
                            augment[tag, aliases]['exact'] = False
                checks = plans.compare(replay, expected_trees[tag, mode], root)
                if not checks['tree']:
                    raise ValueError(f'Q{tag} {mode}: forced join tree differs: '
                                     f'{plans.tree(replay)} != {expected_trees[tag, mode]}')
                flagged = dict(access_paths=checks['access_paths'] if check_paths else [],
                               execution_modes=checks['execution_modes'] if check_modes else [],
                               **({'filters': checks['filters']} if 'filters' in checks else {}))
                if any(flagged.values()):
                    mismatches.append(dict(query=tag, mode=mode, **flagged))
                    print(f'Q{tag} {mode}: replay mismatch {flagged}', flush=True)
                directory = output / 'plans' / ('query_' + quote(tag, safe=''))
                (directory / f'{mode}_plan.sqlplan').write_text(replay_xml)
                (directory / f'{mode}.sql').write_text(entry['sql'] + '\n')
                entry.update(times_ms=[], runs=[], warmups=[], verified=True,
                             plan_sha256=fingerprint(plans.structure(replay)),
                             verification=checks)
                query['modes'][mode] = entry
        result['audit']['verification_mismatches'] = mismatches
        if augment_not_null:
            result['audit']['implied_not_null_augment'].update(augment_report(result['queries'], augmented, actuals))
            report = result['audit']['implied_not_null_augment']
            if not_null_mode == 'plan':
                report.update(replay_moved=replay_moved,
                              exact_augmented_sides=sum(a.get('exact', False) for a in augment.values()))
                if replay_moved:
                    print(f'Replays apply other IS NOT NULL columns than the reference for {len(replay_moved)} '
                          f'sides; gate (c) uses the range rule for augmented ones.', flush=True)
            print(f"Augmented actuals differ for {report['changed_inputs']}/{report['inputs']} inputs; "
                  f"LB > augmented actual for {report['lb_gt_augmented_actual']} inputs; larger-runtime builds "
                  f"{ {m: r['decisions'] for m, r in report['larger_runtime_builds'].items()} }; actual-mode "
                  f"decisions changed by augmentation: {report['actual_decisions_changed']}.", flush=True)
        for mode in ('min_estimate', 'actual'):
            if mode in modes:
                result['audit'][mode] = dict(
                    flips=sum(q['modes'][mode]['flips'] for q in result['queries']),
                    queries_with_flips=sum(q['modes'][mode]['flips'] > 0 for q in result['queries']))
                print(f"{dict(min_estimate='Min-estimate', actual='Actual')[mode]}: {result['audit'][mode]['flips']} "
                      f"flips across {result['audit'][mode]['queries_with_flips']} queries.", flush=True)
        if 'clipped' in modes:
            for query in result['queries']:
                query['decision_categories'] = decision_categories(query)
            result['audit']['decision_categories'] = category_totals(result['queries'])
            totals = result['audit']['decision_categories']
            print(f"Decision categories: rule_flip {totals['rule_flip']}, xbound_flip {totals['xbound_flip']}, "
                  f"xbound_cancelled {totals['xbound_cancelled']} of {totals['decisions']} decisions.", flush=True)
        print(f'Replay plans verified: {sum(len(q["modes"]) for q in result["queries"])} exact join trees; '
              f'{len(mismatches)} access-path/execution-mode mismatches flagged.', flush=True)
        if violations:
            annotate_violations(violations, result['queries'], [])
            result['audit'].setdefault('clipped', {}).update(
                bound_violation_count=len(violations),
                bound_validation='recorded' if violation_policy == 'record' else 'failed',
                bound_violation_decisions=sum(len(v['decisions']) for v in violations),
                bound_violation_changed_decisions=sum(d['changed_if_capped'] for v in violations
                                                      for d in v['decisions']))
            save(output / 'bound_validation.json', dict(checked=len(checked_bounds), policy=violation_policy,
                                                        violations=violations))
            if violation_policy == 'error':
                raise ValueError(f'xBound exceeds actual for {len(violations)} inputs; see bound_validation.json.')
            print(f'Recorded {len(violations)} xBound > actual violations touching '
                  f"{result['audit']['clipped']['bound_violation_decisions']} clipped decisions "
                  f"({result['audit']['clipped']['bound_violation_changed_decisions']} would change if capped).",
                  flush=True)
        state = dict(config=config, result=result, roots=roots, parsed=parsed, expected_trees=expected_trees,
                     canonical=canonical, actuals=actuals, full_actuals=full_actuals, output=output, modes=modes,
                     archive=archive, augment=augment, check_modes=check_modes, validate=validate,
                     prepare_only=prepare_only, validate_only=validate_only, cache=validation_cache,
                     timing_jobs=timing_jobs)
        if select is not None:
            if selection is None:
                select_timing([state], select)
            else:
                # main() selects over all grid points of the sweep, then gates and times the selected queries.
                result['status'] = 'selection_pending'
                selection.append(state)
                return result
        session.close()
        return gate(state)
    except BaseException as exc:
        result['status'] = 'interrupted' if isinstance(exc, KeyboardInterrupt) else 'failed'
        result['error'] = str(exc)
        raise
    finally:
        session.close()
        if 'server' in result:
            result['settings']['finished_at'] = datetime.now(timezone.utc).isoformat()
            summarize(output, result)


def gate(state):
    """Executed-plan gate of one prepared grid point (``run`` state), then queue it for the shared timing phase."""
    result, output = state['result'], state['output']
    try:
        if state['prepare_only']:
            result['status'] = 'prepared'
            return result
        if state['validate'] or state['validate_only']:
            validate_executed(state['config'], result, state['roots'], state['parsed'], state['expected_trees'],
                              state['canonical'], state['actuals'], state['full_actuals'], output,
                              check_modes=state['check_modes'], cache=state['cache'], archive=state['archive'],
                              augment=state['augment'])
            failed = sum(e.get('executed', {}).get('status') == 'failed'
                         for q in result['queries'] for e in q['modes'].values())
            if state['validate_only']:
                result['status'] = 'validated'
                return result
            if failed:
                raise ValueError(f'Executed-plan validation failed for {failed} query/mode pairs; '
                                 'see executed_validation.json. Nothing was timed.')
        result['status'] = 'timing_pending'
        state['timing_jobs'].append({k: state[k] for k in ('config', 'result', 'roots', 'parsed', 'expected_trees',
                                                           'output', 'modes')})
        return result
    except BaseException as exc:
        result['status'] = 'interrupted' if isinstance(exc, KeyboardInterrupt) else 'failed'
        result['error'] = str(exc)
        raise
    finally:
        result['settings']['finished_at'] = datetime.now(timezone.utc).isoformat()
        summarize(output, result)


TIMING_SELECTIONS = ('xbound_changed',)
SELECTED_MODES = ('min_estimate', 'clipped', 'actual')
CATEGORY_KEYS = ('rule_flip', 'xbound_flip', 'xbound_cancelled')


def select_timing(states, policy):
    """``timing_select = "xbound_changed"``: gate and time only the queries xBound changes (MSSQL.md).

    A query is selected when some decision is an xbound_flip or xbound_cancelled (clipped orients it differently
    from min_estimate) at any grid point of the sweep (``states``, one ``run`` state per grid point; union).
    Unselected queries leave ``result['queries']``; every query's categories per grid point are recorded in
    ``result['timing_selection']``. The timed modes are min_estimate (baseline), clipped (xBound) and actual
    (oracle); estimated (native) stays only where its SQL is byte-identical to one of their rewrites at some grid
    point (a shared timing unit, no extra execution) and is marked ``timing_skipped`` otherwise.
    """
    if policy not in TIMING_SELECTIONS:
        raise ValueError(f'timing_select must be one of {TIMING_SELECTIONS}.')
    names = [state['output'].name for state in states]
    tags = [query['tag'] for query in states[0]['result']['queries']]
    if any([query['tag'] for query in state['result']['queries']] != tags for state in states):
        raise ValueError('Grid points must prepare the same queries.')
    changed = {}
    for name, state in zip(names, states):
        for query in state['result']['queries']:
            categories = query.get('decision_categories')
            if categories is None:
                raise ValueError(f"Q{query['tag']}: timing_select needs the min_estimate and clipped modes.")
            if categories['xbound_flip'] or categories['xbound_cancelled']:
                changed.setdefault(query['tag'], []).append(name)
    selected = [tag for tag in tags if tag in changed]
    timed_sql = {tag: set() for tag in selected}
    for state in states:
        for query in state['result']['queries']:
            if query['tag'] in timed_sql:
                timed_sql[query['tag']] |= {query['modes'][m]['sql'] for m in SELECTED_MODES if m in query['modes']}
    for name, state in zip(names, states):
        result, native = state['result'], dict(timed=[], skipped=[])
        rows = [dict(tag=query['tag'], selected=query['tag'] in changed,
                     decisions=len(query['decision_categories']['decisions']),
                     **{k: query['decision_categories'][k] for k in CATEGORY_KEYS},
                     xbound_changed_at=changed.get(query['tag'], [])) for query in result['queries']]
        result['queries'] = [query for query in result['queries'] if query['tag'] in changed]
        for query in result['queries']:
            entry = query['modes'].get('estimated')
            if entry is None:
                continue
            if entry['sql'] in timed_sql[query['tag']]:
                native['timed'].append(query['tag'])
            else:
                entry['timing_skipped'] = 'timing_select: native SQL differs from every timed rewrite'
                native['skipped'].append(query['tag'])
        result['selected_queries'] = len(result['queries'])
        result['timing_selection'] = dict(
            policy=policy,
            definition=('queries with >= 1 decision where clipped orients differently from min_estimate '
                        '(xbound_flip or xbound_cancelled) at any grid point of the sweep'),
            grid_points=names, total_queries=len(tags), selected_queries=len(selected),
            xbound_changed_queries_here=sum(name in at for at in changed.values()), selected=selected,
            timed_modes=[m for m in SELECTED_MODES if m in state['modes']],
            native=dict(native, rule=('estimated is timed only where its SQL is byte-identical to a timed rewrite '
                                      '(shared timing unit)')),
            queries=rows)
    return selected


def decision_categories(query):
    """xBound's effect per decision: clipped vs the min-estimate rule (None without a clipped mode).

    ``rule_flip``: the min-estimate rule flips; ``xbound_flip``: clipped flips where the rule does not;
    ``xbound_cancelled``: the rule flips but clipped does not (a subset of ``rule_flip``). ``category`` labels a
    decision with the most specific of xbound_flip, xbound_cancelled and rule_flip (rule and clipped flip).
    """
    clipped = query['modes'].get('clipped')
    if clipped is None:
        return None
    rule_entry = query['modes'].get('min_estimate')
    decisions = []
    for i, d in enumerate(clipped.get('decisions', [])):
        rule = d['original_build']['estimated_rows'] > d['original_probe']['estimated_rows']
        if rule_entry is not None and (rule_entry['decisions'][i]['path'] != d['path']
                                       or rule_entry['decisions'][i]['flipped'] != rule):
            raise ValueError(f"Q{query['tag']}: min_estimate decision at {d['path']} disagrees with the rule.")
        xbound_flip, cancelled = d['flipped'] and not rule, rule and not d['flipped']
        decisions.append(dict(path=d['path'], rule_flip=rule, clipped_flip=d['flipped'], xbound_flip=xbound_flip,
                              xbound_cancelled=cancelled,
                              category=('xbound_flip' if xbound_flip else 'xbound_cancelled' if cancelled
                                        else 'rule_flip' if rule else None)))
    return dict(**{k: sum(d[k] for d in decisions) for k in ('rule_flip', 'xbound_flip', 'xbound_cancelled')},
                decisions=decisions)


def category_totals(queries):
    """Per grid point: decision category counts and the queries xBound changed (>= 1 xbound_flip/cancelled)."""
    rows = [(q['tag'], q['decision_categories']) for q in queries if q.get('decision_categories')]
    keys = ('rule_flip', 'xbound_flip', 'xbound_cancelled')
    return dict(decisions=sum(len(c['decisions']) for _, c in rows), **{k: sum(c[k] for _, c in rows) for k in keys},
                **{f'queries_with_{k}': sum(c[k] > 0 for _, c in rows) for k in keys},
                xbound_affected_queries=[t for t, c in rows if c['xbound_flip'] or c['xbound_cancelled']])


def _actual_lookup(canonical, actuals, full_actuals, tag, tables, augment=None):
    def actual_of(aliases):
        key = (tag, aliases)
        if key not in canonical:
            return None, None
        if augment and key in augment:
            return augment[key]['tag'], actuals.get(augment[key]['tag'])
        t = str(canonical[key]['tag'])
        return t, actuals.get(t, full_actuals.get(tag) if aliases == frozenset(tables) else None)
    return actual_of


def decision_lookup(tag, canonical, estimate_of, actuals, bounds, augment, nn_sources=None, nn_lower=None):
    """``prepare`` lookup of one query: (estimate, actual, xBound LB, subexpression tag[, extras]) per input.

    ``nn_sources`` (implied_not_null = "plan") adds each side's ``nn_source``. ``nn_lower`` (nn_bounds = true:
    {augmented tag: (LB, case)}) gives plan-augmented sides the xBound LB of their `:nn:` input; every side then
    records ``lb_source`` ("tag" or "nn"), and nn sides ``nn_case`` and the original ``tag_lower_bound_rows``."""
    def lookup(child):
        t = str(canonical[tag, child.aliases]['tag'])
        source = {'nn_source': nn_sources[tag, child.aliases]} if nn_sources else {}
        if nn_lower is not None:
            source['lb_source'] = 'tag'
        if (tag, child.aliases) not in augment:
            return (estimate_of(t, child), actuals.get(t), bounds.get(t), t) + ((source,) if source else ())
        # implied_not_null = "augment"/"plan": decisions and gate (c) use the null-rejecting input's actual;
        # clipped keeps the xBound LB of the original tag unless nn_bounds gives the `:nn:` input's LB.
        a = augment[tag, child.aliases]
        rows, lower = actuals.get(a['tag']), bounds.get(t)
        if nn_lower and a['tag'] in nn_lower:
            lower, case = nn_lower[a['tag']]
            source.update(lb_source='nn', nn_case=case, tag_lower_bound_rows=bounds.get(t))
        return estimate_of(t, child), rows, lower, t, dict(
            **source, augmented_tag=a['tag'], implied_not_null_columns=a['columns'],
            unaugmented_actual_rows=actuals.get(t),
            lb_gt_augmented_actual=None if lower is None or rows is None else lower > rows * (1 + 1e-9) + 1e-9)
    return lookup


def _unaugmented_lookup(actuals, tag, augment):
    """Null-keeping actual of an augmented input checked by the range rule, else None.

    Every "augment" input uses the range rule; "plan" inputs only when ``exact`` is false (range fallback)."""
    if not augment:
        return None
    return lambda aliases: (actuals.get(augment[tag, aliases]['base_tag'])
                            if (tag, aliases) in augment and not augment[tag, aliases].get('exact') else None)


def _exact_not_null(tag, augment):
    """Alias sets of one query whose plan-applied IS NOT NULL augmentation is checked exactly (gate c)."""
    return frozenset(aliases for (t, aliases), a in (augment or {}).items() if t == tag and a.get('exact'))


def plan_not_null_columns(query, child):
    """implied_not_null = "plan": (columns, nn_source, fallback reasons) of one decision side.

    Candidates are the side's join-implied columns (Query.implied_not_null); a candidate is augmented only if
    the reference plan applies `column IS NOT NULL` at or below the side (scan/seek predicate or Filter). Any
    IS NOT NULL the plan text leaves ambiguous for a candidate (under OR/NOT, unresolved column, other
    operator), or an implied IS NOT NULL Filter on no candidate, falls back to all candidates and the range
    rule (nn_source "ambiguous")."""
    candidates = query.implied_not_null(child.aliases)
    names = {(a.lower(), c.lower()) for a, c in candidates}
    applied = {}
    for a, c, source in child.not_null_applied:
        applied.setdefault((a.lower(), c.lower()), set()).add(source)
    reasons = sorted({f'{a}.{c}: {r}' if a else r for a, c, r in child.not_null_ambiguous
                      if a is None or (a.lower(), c.lower()) in names})
    if child.implied_not_null and not names & applied.keys():
        reasons.append('implied IS NOT NULL Filter on no candidate column')
    if reasons:
        return candidates, 'ambiguous', reasons
    columns = [x for x in candidates if (x[0].lower(), x[1].lower()) in applied]
    return columns, '+'.join(sorted({s for a, c in columns for s in applied[a.lower(), c.lower()]})) or 'none', []


def plan_not_null_audit(sides):
    """Per-side IS NOT NULL sources and range-fallback sides of implied_not_null = "plan"."""
    fallback = [dict(query=s['query'], join_path=s['join_path'], side=s['side'], aliases=s['aliases'],
                     reasons=s['nn_fallback']) for s in sides if s.get('nn_fallback')]
    return dict(mode='plan', nn_source=dict(sorted(Counter(s['nn_source'] for s in sides).items())),
                range_fallback_sides=len(fallback), range_fallback=fallback)


def not_null_moved(query, reference, replay):
    """Input alias sets whose plan-applied candidate IS NOT NULL columns differ between reference and replay."""
    def applied(root):
        out = {}
        for join in plans.joins(root):
            for side in (join.left, join.right):
                names = {(a.lower(), c.lower()) for a, c in query.implied_not_null(side.aliases)}
                out[side.aliases] = frozenset(k for a, c, _ in side.not_null_applied
                                              if (k := (a.lower(), c.lower())) in names)
        return out
    before, after = applied(reference), applied(replay)
    return sorted((aliases for aliases in before if after.get(aliases, frozenset()) != before[aliases]), key=sorted)


def augmented_input(row, columns):
    """Subexpression ``row`` plus `alias.column IS NOT NULL` for each join-implied column, with a stable tag."""
    names = [f'{a}.{c}' for a, c in columns]
    base = plans.Query.parse(row['sql'])
    if unknown := [n for n, (a, _) in zip(names, columns) if a not in base.tables]:
        raise ValueError(f"Subexpression {row['tag']} has no alias for {unknown}.")
    text = row['sql'].rstrip()
    end = ';' if text.endswith(';') else ''
    text = text.removesuffix(';').rstrip()
    keyword = 'AND' if base.joins or any(base.filters.values()) else 'WHERE'
    return {**definition(row), 'tag': f"{row['tag']}:nn:{'-'.join(names)}", 'base_tag': str(row['tag']),
            'not_null': names, 'sql': f"{text} {keyword} {' AND '.join(f'{n} IS NOT NULL' for n in names)}{end}"}


def augment_report(queries, augmented, actuals):
    """implied_not_null = "augment" audit: changed actuals, LB > augmented actual, builds of the larger runtime
    (augmented) side in the estimated and clipped modes, and actual-mode decisions the augmentation changed."""
    def unaugmented(side):
        return side['unaugmented_actual_rows'] if 'augmented_tag' in side else side['actual_rows']

    changed = sorted(t for t, r in augmented.items() if actuals.get(t) != actuals.get(r['base_tag']))
    lb_gt, larger, decisions_changed = set(), {}, []
    for query in queries:
        for mode, entry in query['modes'].items():
            if mode != 'actual':
                larger.setdefault(mode, [])
            for d in entry['decisions']:
                for side in (d['original_build'], d['original_probe']):
                    if side.get('lb_gt_augmented_actual'):
                        lb_gt.add(side['augmented_tag'])
                build, probe = ((d['original_probe'], d['original_build']) if d['flipped']
                                else (d['original_build'], d['original_probe']))
                if None in (build['actual_rows'], probe['actual_rows'], unaugmented(build), unaugmented(probe)):
                    continue
                if mode == 'actual':
                    if (unaugmented(d['original_build']) > unaugmented(d['original_probe'])) != d['flipped']:
                        decisions_changed.append(dict(query=query['tag'], path=d['path'], flipped=d['flipped']))
                elif build['actual_rows'] > probe['actual_rows']:
                    larger[mode].append(dict(query=query['tag'], path=d['path'], flipped=d['flipped'],
                                             build_tag=build.get('augmented_tag', build['subexpression_tag']),
                                             build_rows=build['actual_rows'],
                                             probe_tag=probe.get('augmented_tag', probe['subexpression_tag']),
                                             probe_rows=probe['actual_rows'],
                                             larger_unaugmented=unaugmented(build) > unaugmented(probe)))
    return dict(changed_inputs=len(changed), changed_tags=changed, lb_gt_augmented_actual=len(lb_gt),
                lb_gt_augmented_tags=sorted(lb_gt),
                larger_runtime_builds={m: dict(decisions=len(v), joins=v) for m, v in larger.items()},
                actual_decisions_changed=len(decisions_changed), actual_decisions_changed_joins=decisions_changed)




SAVED_EXECUTION_SETTINGS = ('engine', 'catalog', 'database_name', 'schema', 'query_options', 'count_barrier',
                            'executed_plans')


def _execution_setting(settings, key):
    if key == 'executed_plans' and settings.get(key) is None:  # Runs before the key existed used the default.
        return 'statistics_xml'
    return settings.get(key)


def saved_executions(directories, settings):
    """Gate executions recorded in earlier results.json files, keyed by rewrite SQL (``--reuse-executed``).

    Only runs against the same target with the same replay options qualify. An mssql execution also needs its
    saved STATISTICS XML plan whose StatementText is the rewrite. A gate timeout is reused
    (with its live plan, if any) unless the
    statement timeout has grown since.
    """
    found = {}
    for directory in directories:
        path = Path(directory) / 'results.json'
        if not path.is_file():
            continue
        saved = json.loads(path.read_text())
        if any(_execution_setting(saved['settings'], k) != _execution_setting(settings, k)
               for k in SAVED_EXECUTION_SETTINGS):
            continue
        for query in saved['queries']:
            for mode, entry in query['modes'].items():
                report, sql = entry.get('executed') or {}, entry.get('sql', '')
                if (sql in found or report.get('sql_sha256') != hashlib.sha256(sql.encode()).hexdigest()):
                    continue
                window = ((datetime.fromisoformat(report['started_at']), datetime.fromisoformat(report['ended_at']))
                          if 'started_at' in report else None)
                source = f"{saved['settings'].get('run_id')}:{Path(directory).name}"
                if report.get('timed_out'):
                    # Not rerun unless the statement timeout has grown since.
                    if report.get('timeout_s', 0) < int(settings.get('timeout', 1800)):
                        continue
                    live = Path(directory) / 'plans' / ('query_' + quote(str(query['tag']), safe='')) / \
                        f'{mode}_live_plan.sqlplan'
                    found[sql] = dict(timeout=dict(error=report.get('error'), timeout_s=report['timeout_s'],
                                                   live_plan=live.read_text() if live.is_file() else None,
                                                   live_plan_captured_at=report.get('live_plan_captured_at')),
                                      window=window, source=source,
                                      overlap={k: report[k] for k in OVERLAP_FIELDS if k in report})
                    continue
                if report.get('result') is None:
                    continue
                xml = None
                if settings['engine'] == 'mssql':
                    plan = Path(directory) / 'plans' / ('query_' + quote(str(query['tag']), safe='')) / \
                        f'{mode}_executed_plan.sqlplan'
                    if not plan.is_file():
                        continue
                    xml = plan.read_text()
                    if sql.strip() not in {s.strip() for s in plans.statement_texts(xml)}:
                        continue
                elif not report.get('statement_id') or 'started_at' not in report:
                    continue
                server = {k: report.get(k) for k in ('compile_elapsed_ms', 'server_cpu_ms', 'server_elapsed_ms')}
                server.update({k: report[k] for k in _IDS if report.get(k)})
                found[sql] = dict(execution=(report['client_time_s'] * 1000, report['result'], server, xml),
                                  window=window, source=source,
                                  overlap={k: report[k] for k in OVERLAP_FIELDS if k in report})
    return found


def validate_executed(config, result, roots, parsed, expected_trees, canonical, actuals, full_actuals, output, *,
                      check_modes=True, cache=None, archive=None, augment=None):
    """Untimed executed-plan gate: one STATISTICS XML run per distinct rewrite (mssql).

    Identical rewrite SQL (estimated == actual without flips, or repeated across xBound grid points) runs once;
    its executed plan is re-checked against each mode's intent and marked ``reused_execution``. ``archive``
    (from ``saved_executions``) also reuses executions of earlier, possibly interrupted, runs; those reports
    carry ``reused_from``. A statement that hits the timeout is not run again for identical SQL; on mssql its
    live plan (``execute_watched``) is checked with ``executed_checks(partial=True)`` and the pair gets status
    ``timeout``, which does not block timing (the timed runs are censored at the same timeout).

    ``max_concurrent_queries`` > 1 hands whole queries to that many workers (one connection each), which run
    the query's modes in order; a statement another worker is executing is awaited and reused, and reports,
    prints and saves go through one lock. Serial runs keep the mode-major order.
    """
    cache = {} if cache is None else cache
    archive = archive or {}
    engine = config['engine']
    workers = config.get('max_concurrent_queries') or 1
    source = 'STATISTICS XML'
    print(f'Executed-plan validation ({source})' + (f', up to {workers} queries at once.' if workers > 1 else '.'),
          flush=True)
    lock, inflight, closed = threading.Lock(), {}, threading.Event()

    def refresh_overlaps():
        """Overlaps among this process's gate executions (all grid points; call under ``lock``)."""
        keys = [k[1] for k in list(cache)
                if isinstance(k, tuple) and k[0] == 'window' and ('source', k[1]) not in cache]
        found = overlaps([(cache['window', k][0].timestamp(), cache['window', k][1].timestamp()) for k in keys])
        for key, (count, peak) in zip(keys, found):
            cache['overlap', key] = dict(overlap_count=count, overlap_max=peak)
        for query in result['queries']:
            for entry in query['modes'].values():
                report = entry.get('executed')
                if report and 'reused_from' not in report and ('overlap', entry['sql']) in cache:
                    report.update(cache['overlap', entry['sql']])

    def claim(key):
        """Whether ``key`` is already executed (restoring archived executions); else claim it for this worker."""
        while True:
            with lock:
                if key not in cache and ('timeout', key) not in cache and key in archive:
                    saved = archive[key]
                    if 'timeout' in saved:
                        cache['timeout', key] = saved['timeout']
                    else:
                        cache[key] = saved['execution']
                    if saved['window']:
                        cache['window', key] = saved['window']
                    cache['source', key] = saved['source']
                    if saved.get('overlap'):
                        cache['overlap', key] = saved['overlap']
                if key in cache or ('timeout', key) in cache:
                    return True
                running = inflight.get(key)
                if running is None:
                    inflight[key] = threading.Event()
                    return False
            running.wait()

    def check(session, query, mode, worker=None):
        if mode not in query['modes'] or query['modes'][mode].get('timing_skipped'):
            return
        tag, entry, q = query['tag'], query['modes'][mode], parsed[query['tag']]
        actual_of = _actual_lookup(canonical, actuals, full_actuals, tag, q.tables, augment)
        sql = labelled(config, result, entry['sql'], tag, mode, 'v')
        key = entry['sql']
        reused = claim(key)
        if not reused:
            try:
                started, holder = datetime.now(timezone.utc), {}
                try:
                    if engine == 'mssql':
                        execution = session.call(execute_watched, sql, config=config, holder=holder,
                                                 statistics_xml=True)
                    else:
                        execution = session.call(execute, sql)
                    window = (started, datetime.now(timezone.utc))
                    published = {key: execution}
                except Exception as exc:
                    if not _timeout(exc):
                        raise
                    window = (started, datetime.now(timezone.utc))
                    session.close()
                    # Identical SQL (other modes, grid points, --reuse-executed reruns) is not run again.
                    published = {('timeout', key): dict(
                        error=str(exc).strip(), timeout_s=int(config.get('timeout', 1800)),
                        live_plan=holder.get('xml'), live_plan_captured_at=holder.get('captured_at'),
                        **({'live_plan_error': holder['error']} if 'error' in holder else {}))}
                # Published with its window and worker at once: a waiting worker reuses it as soon as it appears.
                with lock:
                    cache.update(published)
                    cache['window', key] = window
                    if worker is not None:
                        cache['worker', key] = worker
            finally:
                with lock:
                    inflight.pop(key).set()
        timed_out = cache.get(('timeout', key))
        if timed_out:
            client_ms, answer, server, xml = None, None, {}, timed_out['live_plan']
        else:
            client_ms, answer, server, xml = cache[key]
        if xml is not None:
            directory = output / 'plans' / ('query_' + quote(tag, safe=''))
            kind = 'live' if timed_out else 'executed'
            (directory / f'{mode}_{kind}_plan.sqlplan').write_text(xml)
            profile = plans.runtime_profile(xml, q.tables)
            try:
                executed_root = plans.extract(xml, q.tables)
            except ValueError as exc:
                report = dict(status='failed', checks=dict(a=False, b=None, c=None, d=None, e=None),
                              failures=[f'a: {kind} plan is not the intended hash-join tree: {exc}'],
                              unchecked=['b-e: executed tree not extracted'],
                              memory_grant=profile['memory_grant'], spills=profile['spills'],
                              tops=profile['tops'])
            else:
                replay = (plans.extract((directory / f'{mode}_plan.sqlplan').read_text(), q.tables)
                          if config.get('reference_mismatches') == 'record' else None)
                report = executed_checks(profile, executed_root, expected_trees[tag, mode], roots[tag],
                                         entry, mode, actual_of=actual_of, full_actual=full_actuals.get(tag),
                                         answer=answer, check_modes=check_modes,
                                         barrier=result['settings']['count_barrier'], replay=replay,
                                         partial=bool(timed_out),
                                         unaugmented_of=_unaugmented_lookup(actuals, tag, augment),
                                         exact_not_null=_exact_not_null(tag, augment))
        elif timed_out:
            report = dict(status='timeout', checks={k: None for k in 'abcde'}, failures=[],
                          unchecked=['a-e: statement timed out without a live plan'])
        else:
            passed = full_actuals.get(tag) is None or answer == [[full_actuals[tag]]]
            report = dict(status='passed' if passed else 'failed',
                          checks=dict(a=None, b=None, c=None, d=None, e=passed),
                          failures=[] if passed else [f'e: result {answer} != committed {full_actuals[tag]}'],
                          unchecked=['a-d: ' + DW_EXECUTED_ORIENTATION])
        window = cache.get(('window', key))
        if window:
            report.update(started_at=window[0].isoformat(), ended_at=window[1].isoformat())
        report.update(result=answer, client_time_s=None if client_ms is None else client_ms / 1000,
                      reused_execution=reused,
                      sql_sha256=hashlib.sha256(key.encode()).hexdigest(), **server)
        if timed_out:
            report.update(timed_out=True, timeout_s=timed_out['timeout_s'], error=timed_out['error'],
                          live_plan_captured_at=timed_out.get('live_plan_captured_at'),
                          **({'live_plan_error': timed_out['live_plan_error']}
                             if timed_out.get('live_plan_error') else {}))
        if ('source', key) in cache:
            report['reused_from'] = cache['source', key]
            report.update(cache.get(('overlap', key), {}))
        if ('worker', key) in cache:
            report['worker'] = cache['worker', key]
        with lock:
            if closed.is_set():
                raise RuntimeError(f'Q{tag} {mode}: gate interrupted; report not recorded.')
            entry['executed'] = report
            refresh_overlaps()
            if not timed_out:
                if 'answer' in query and query['answer'] != answer:
                    report['status'] = 'failed'
                    report['failures'].append(f'result differs from other modes: {answer} != {query["answer"]}')
                query.setdefault('answer', answer)
            grant = (report.get('memory_grant') or {})
            print(f"{'' if worker is None else f'[w{worker}] '}Q{tag} {mode} validation {report['status']}: "
                  f"flips={entry['flips']} granted={grant.get('GrantedMemory')}KB "
                  f"used={grant.get('MaxUsedMemory')}KB spills={report.get('spills')} "
                  f"{'; '.join(report['failures'])}", flush=True)
            save(output / 'executed_validation.json', validation_report(result))
            summarize(output, result)

    if workers == 1:
        session = Session(config)
        try:
            for mode in plans.MODES:
                for query in result['queries']:
                    check(session, query, mode)
        finally:
            session.close()
    else:
        gated = [q for q in result['queries']
                 if any(m in q['modes'] and not q['modes'][m].get('timing_skipped') for m in plans.MODES)]
        try:
            run_workers(config, gated, lambda query, session, slot: [check(session, query, mode, slot[0])
                                                                     for mode in plans.MODES], workers)
        except BaseException:
            # An interrupted main thread leaves workers in their current query; once closed they no longer touch
            # result, which the caller then records and saves without the lock.
            with lock:
                closed.set()
            raise
    report = validation_report(result)
    save(output / 'executed_validation.json', report)
    passed = report['checked'] - report['failed'] - report['telemetry_incomplete'] - report['timed_out']
    print(f"Executed-plan validation: {passed}/{report['checked']} passed, {report['failed']} failed, "
          f"{report['telemetry_incomplete']} telemetry incomplete, {report['timed_out']} timed out (live plan "
          f"checked); checks {report['checks']}.", flush=True)


def block_schedule(names, warmups, repetitions):
    """Run order of one query block: its warmup rounds, then its measured rounds.

    Every round runs each distinct statement once; the order rotates by round so no mode always runs first.
    """
    order = []
    for phase, rounds in (('warmup', warmups), ('run', repetitions)):
        for number in range(rounds):
            order += [(phase, number, position, names[(number + position) % len(names)])
                      for position in range(len(names))]
    return order


def timing_units(jobs, tag):
    """Distinct statements of one query over the timed grid points, each attributed to all (grid, mode) pairs.

    The baseline (estimated) comes first, then min_estimate, the clipped rewrites in grid order, then actual.
    Byte-identical SQL (the baseline at every grid point, a clipped rewrite equal to min_estimate or without
    flips, ...) is one unit, timed once.
    """
    units, names = {}, set()
    for mode in ('estimated', 'min_estimate', 'clipped', 'actual'):
        for index, job in enumerate(jobs):
            query = job['queries'].get(tag)
            if (query is None or mode not in job['modes'] or mode not in query['modes']
                    or query['modes'][mode].get('timing_skipped')):
                continue
            sql = query['modes'][mode]['sql']
            if sql not in units:
                name = f'{mode}-g{index}' if mode == 'clipped' or mode in names else mode
                names.add(mode)
                units[sql] = dict(name=name, sql=sql, sql_sha256=hashlib.sha256(sql.encode()).hexdigest(),
                                  attributions=[], expected_tree=job['expected_trees'][tag, mode],
                                  root=job['roots'][tag], tables=job['parsed'][tag].tables)
            units[sql]['attributions'].append((index, mode))
            gate = query['modes'][mode].get('executed') or {}
            if gate.get('timed_out'):
                # Timed out in the executed-plan gate: not timed (censored_by_gate), see MSSQL.md.
                units[sql]['gate_timeout_s'] = gate.get('timeout_s')
    return list(units.values())


def dw_warm(record, threshold_mb):
    """DW warmth: no result-cache hit and ~0 MB read from remote storage (queryinsights, which lags)."""
    if record.get('result_cache_used'):
        return False
    insights = record.get('queryinsights')
    if not insights or insights.get('data_scanned_remote_storage_mb') is None:
        return None
    return float(insights['data_scanned_remote_storage_mb']) <= threshold_mb and not insights.get('result_cache_hit')


def _semaphore(session):
    """(session RESOURCE_SEMAPHORE wait ms, waits, reconnects), or None once the DMV proved unreadable."""
    import pyodbc
    if getattr(session, 'semaphore_error', None):
        return None
    try:
        return (*session.call(session_semaphore), getattr(session, 'reconnects', 0))
    except pyodbc.Error as exc:
        session.semaphore_error = str(exc).strip()
        print(f'Per-session RESOURCE_SEMAPHORE waits unavailable: {session.semaphore_error}', flush=True)
        return None


def _measure(session, config, timing_id, tag, unit, phase, number, position, expected, stream=None):
    """One timed execution. ``stream`` (timing_streams, max_concurrent_queries > 1): (worker index, shared state
    with the active query count); mssql then also samples the session's RESOURCE_SEMAPHORE waits around it."""
    import pyodbc
    engine = config['engine']
    name = f"bpe-{timing_id}-{tag}-{unit['name']}-{phase}"
    sql = plans.with_label(unit['sql'], name) if engine == 'dw' else unit['sql']
    record = dict(repetition=number, unit=unit['name'], position=position,
                  started_at=datetime.now(timezone.utc).isoformat(), **({'label': name} if engine == 'dw' else {}))
    semaphore = stream is not None and engine == 'mssql'
    if stream is not None:
        index, state = stream
        record.update(stream=index, concurrent_streams=state['active'])
    if semaphore:
        before = _semaphore(session)
    record['started_at'] = datetime.now(timezone.utc).isoformat()
    started = time.perf_counter()
    try:
        client_ms, answer, server, _ = session.call(execute, sql, statistics_io=engine == 'mssql')
    except pyodbc.Error as exc:
        if not _timeout(exc):
            raise
        record['ended_at'] = datetime.now(timezone.utc).isoformat()
        session.close()
        record.update(status='timeout', execution_time_s=time.perf_counter() - started, error=str(exc).strip())
        return record
    record['ended_at'] = datetime.now(timezone.utc).isoformat()
    if expected.setdefault('answer', answer) != answer:
        raise ValueError(f"Query result mismatch: Q{tag} {unit['name']} returned {answer}, expected "
                         f"{expected['answer']}.")
    elapsed = server['server_elapsed_ms']
    record.update(status='ok', execution_time_s=(elapsed if elapsed is not None else client_ms) / 1000,
                  client_time_s=client_ms / 1000, result=answer,
                  result_digest=hashlib.sha256(json.dumps(answer).encode()).hexdigest(), **server)
    if engine == 'mssql':
        record['warm'] = (record.get('io') or {}).get('storage_reads') == 0
    else:
        record['warm'] = dw_warm(record, config['warm_remote_storage_mb'])
    if semaphore:
        after = _semaphore(session)
        same = before is not None and after is not None and before[2] == after[2]
        record.update(concurrent_streams_end=state['active'],
                      resource_semaphore_wait_ms=after[0] - before[0] if same else None,
                      resource_semaphore_waits=after[1] - before[1] if same else None)
    return record


def time_query(session, config, timing_id, tag, units, expected, *, block=0, stream=None):
    """One warm block: compiled-plan check, warmups, then interleaved measured rounds of every unit."""
    engine = config['engine']
    prefix = f'b{block}' if block else ''
    who = (f"[{'s' if config.get('timing_streams') is not None else 'w'}{stream[0]}] " if stream is not None
           else '')
    for unit in units:
        replay = plans.extract(session.call(showplan, unit['sql']), unit['tables'])
        checks = plans.compare(replay, unit['expected_tree'], unit['root'])
        if not checks['tree']:
            raise ValueError(f"Q{tag} {unit['name']}: replay tree changed before timing.")
        # A re-timed (DW cold) block keeps the warmups of the block it replaces, like its runs in cold_runs.
        for record in unit.get('warmups', []):
            record['superseded'] = True
        if unit.get('warmups'):
            unit['superseded_warmups'] = unit.get('superseded_warmups', []) + unit['warmups']
        unit.update(runs=[], warmups=[], timed_out=False,
                    replay_mismatches={k: v for k, v in checks.items() if k != 'tree' and v})
        unit.setdefault('cold_runs', [])
        if 'gate_timeout_s' in unit:
            print(f"Q{tag} {unit['name']}: censored_by_gate (>{unit['gate_timeout_s']} s); not timed.", flush=True)
    by_name = {u['name']: u for u in units}
    for phase, number, position, name in block_schedule(list(by_name), config['warmups'], config['repetitions']):
        unit = by_name[name]
        if unit['timed_out'] or 'gate_timeout_s' in unit:
            if phase == 'run':
                unit['runs'].append(dict(
                    repetition=number, unit=name, position=position, status='timeout', censored=True,
                    **(dict(censored_by_gate=True, error=f"censored_by_gate (>{unit['gate_timeout_s']} s): timed out "
                                                         'in the executed-plan gate; not timed')
                       if 'gate_timeout_s' in unit else
                       dict(error='not run: an earlier run of this statement timed out'))))
            continue
        label = f"{prefix}{phase[0]}{number}"
        record = _measure(session, config, timing_id, tag, unit, label, number, position, expected, stream)
        if phase == 'warmup':
            unit['warmups'].append(record)
        else:
            retries = 0
            # mssql reports warmth inline: a cold measured run counts as one more warmup and is remeasured.
            while (engine == 'mssql' and record['status'] == 'ok' and record['warm'] is False
                   and retries < config['cold_retries']):
                retries += 1
                unit['cold_runs'].append(record)
                print(f"{who}Q{tag} {name} run {number + 1}: cold ({record['io'].get('cold_tables')}); "
                      'remeasuring.', flush=True)
                record = _measure(session, config, timing_id, tag, unit, f'{label}x{retries}', number, position,
                                  expected, stream)
            record['cold_retries'] = retries
            unit['runs'].append(record)
        unit['timed_out'] = record['status'] == 'timeout'
        server = record.get('server_elapsed_ms')
        print(f"{who}Q{tag} {name} {phase} {number + 1}: {record['status']}, server {server} ms, "
              f"warm={record.get('warm')}", flush=True)


def attribute(jobs, tag, units):
    """Copy each unit's records to every (grid point, mode) it stands for."""
    for unit in units:
        shared = len(unit['attributions']) > 1
        superseded = unit.get('superseded_warmups', [])
        for record in unit['runs'] + unit['warmups'] + unit['cold_runs'] + superseded:
            record['shared_timing'] = shared
        timeouts = [r for r in unit['runs'] + unit['warmups'] if r['status'] == 'timeout']
        for index, mode in unit['attributions']:
            entry = jobs[index]['queries'][tag]['modes'][mode]
            entry.update(runs=list(unit['runs']), warmups=list(unit['warmups']), cold_runs=list(unit['cold_runs']),
                         times_ms=[r['execution_time_s'] * 1000 for r in unit['runs'] if r['status'] == 'ok'],
                         timing_unit=dict(unit=unit['name'], shared_timing=shared, sql_sha256=unit['sql_sha256'],
                                          attributions=[f'g{i}:{m}' for i, m in unit['attributions']],
                                          replay_mismatches=unit['replay_mismatches']))
            if superseded:
                entry['superseded_warmups'] = list(superseded)
            if timeouts:
                entry.update(status='timeout', error=timeouts[0].get('error'))
            if 'gate_timeout_s' in unit:
                entry['censored_by_gate'] = f">{unit['gate_timeout_s']} s"


def _timing_signature(settings):
    # settings['server'] is the host in run() but the version triple after normalize_results; catalog and schema
    # identify the target.
    keys = ('engine', 'catalog', 'schema', 'database_name', 'query_options', 'timing_protocol', 'version')
    return json.dumps({k: settings.get(k) for k in keys}, sort_keys=True, default=str)


def saved_timing(previous, settings):
    """Complete per-query timing blocks of earlier runs ({directory: results}) with the same target and protocol."""
    signature, saved = _timing_signature(settings), {}
    repetitions = settings['timing_protocol']['repetitions']
    for directory, result in previous.items():
        if _timing_signature(result.get('settings', {})) != signature:
            continue
        for query in result.get('queries', []):
            for entry in query.get('modes', {}).values():
                unit = entry.get('timing_unit')
                if (unit and len(entry.get('runs', [])) == repetitions
                        and all(r['status'] in ('ok', 'timeout') for r in entry['runs'])):
                    saved.setdefault((str(query['tag']), unit['sql_sha256']), dict(
                        runs=entry['runs'], warmups=entry.get('warmups', []),
                        cold_runs=entry.get('cold_runs', []), replay_mismatches=unit.get('replay_mismatches', {}),
                        **({'superseded_warmups': entry['superseded_warmups']}
                           if entry.get('superseded_warmups') else {}),
                        source=str(directory)))
    return saved


def backfill_queryinsights(config, records):
    """Attach queryinsights.exec_requests_history rows (they appear with a delay) by label; return missing."""
    wanted = {r['label']: r for r in records if r.get('label') and r['status'] == 'ok' and 'queryinsights' not in r}
    # Labels are bpe-<timing id>-<query>-<unit>-<phase>; poll once per timing id.
    prefixes = sorted({'-'.join(label.split('-', 2)[:2]) + '-' for label in wanted})
    deadline = time.monotonic() + config.get('queryinsights_wait_s', 180)
    columns = ('label', 'distributed_statement_id', 'total_elapsed_time_ms', 'allocated_cpu_time_ms',
               'data_scanned_remote_storage_mb', 'data_scanned_memory_mb', 'data_scanned_disk_mb',
               'result_cache_hit', 'status', 'row_count')
    session = Session(config)
    try:
        while wanted:
            for prefix in prefixes:
                rows = session.call(scalar_rows, f'SELECT {", ".join(columns)} FROM '
                                                 'queryinsights.exec_requests_history WHERE label LIKE ?', prefix + '%')
                for row in rows:
                    if row[0] in wanted:
                        values = dict(zip(columns[1:], row[1:]))
                        wanted.pop(row[0])['queryinsights'] = {k: float(v) if hasattr(v, 'as_tuple') else v
                                                               for k, v in values.items()}
            if not wanted or time.monotonic() > deadline:
                break
            print(f'queryinsights: waiting for {len(wanted)} rows.', flush=True)
            time.sleep(15)
    finally:
        session.close()
    for record in records:
        if record.get('label') and record['status'] == 'ok':
            record['warm'] = dw_warm(record, config['warm_remote_storage_mb'])
    return sorted(wanted)




def _spread(values):
    if not values:
        return None
    median = statistics.median(values)
    return dict(min_s=min(values), max_s=max(values), mad_s=statistics.median(abs(v - median) for v in values),
                relative_range=(max(values) - min(values)) / median if median else None)


def _geomean(ratios):
    return math.exp(sum(math.log(r) for r in ratios) / len(ratios)) if ratios else None


def _percentile(values, q):
    """Linearly interpolated percentile (numpy's default), or None without values."""
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * q
    low = math.floor(position)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


REPORT_NAMES = dict(estimated='native', min_estimate='baseline', clipped='xbound', actual='actual')
SPEEDUPS = dict(xbound=('baseline', 'xbound'), oracle=('baseline', 'actual'), native_xbound=('native', 'xbound'),
                native_actual=('native', 'actual'), rule=('native', 'baseline'))
STREAM_FIELDS = ('stream', 'concurrent_streams', 'concurrent_streams_end', 'resource_semaphore_wait_ms',
                 'resource_semaphore_waits')


def _cpu_s(record):
    """Server CPU seconds: DW queryinsights allocated CPU, else the mssql STATISTICS TIME CPU time."""
    cpu = (record.get('queryinsights') or {}).get('allocated_cpu_time_ms', record.get('server_cpu_ms'))
    return cpu / 1000 if cpu is not None else None




def _orientation_differs(query, mode, other):
    """Whether ``mode`` builds a different side than ``other`` in some decision (None if either is missing)."""
    modes = query['modes']
    if mode not in modes or other not in modes:
        return None
    flipped = {m: {d['path']: d['flipped'] for d in modes[m]['decisions']} for m in (mode, other)}
    if flipped[mode].keys() != flipped[other].keys():
        raise ValueError(f"Q{query['tag']}: {mode} and {other} decide different joins.")
    return flipped[mode] != flipped[other]


def timing_report(result):
    """Per-query warm medians and per-benchmark geomean speedups (MSSQL.md, Timing report).

    Every mode applies the "build the smaller cardinality" rule except ``native`` (estimated: the engine's own
    orientation). Primary, over the ``baseline`` (min_estimate: the rule on engine estimates): ``xbound``
    (clipped: the rule on max(estimate, LB)) and ``oracle`` (actual: the rule on true cardinalities), over all
    queries and over the queries where that mode orients some join differently from the baseline. Secondary,
    ``native``: the same speedups over the engine's orientation, plus the decomposition rule (baseline over
    native), xBound effect (xbound over baseline) and oracle (actual over native), over all queries and over the
    queries with at least one xbound_flip or xbound_cancelled decision (see ``decision_categories``).
    """
    names = REPORT_NAMES
    rows, excluded = [], []
    for query in result['queries']:
        categories = decision_categories(query)
        row = dict(tag=query['tag'], flips={m: e['flips'] for m, e in query['modes'].items()}, modes={},
                   reference_mismatch=any((e.get('verification') or {}).get(k) for e in query['modes'].values()
                                          for k in ('access_paths', 'execution_modes')),
                   categories=categories and {k: v for k, v in categories.items() if k != 'decisions'},
                   differs_from_baseline={names[m]: _orientation_differs(query, m, 'min_estimate')
                                          for m in ('clipped', 'actual')})
        for mode, entry in query['modes'].items():
            runs = entry.get('runs', [])
            used = [r for r in runs if r['status'] == 'ok' and r.get('warm') is not False]
            times = [r['execution_time_s'] for r in used]
            cpu = [_cpu_s(r) for r in used]
            dropped = [dict(repetition=r['repetition'], status=r['status'], warm=r.get('warm'),
                            execution_time_s=r.get('execution_time_s'),
                            **({'censored_by_gate': True} if r.get('censored_by_gate') else {}))
                       for r in runs if r not in used]
            row['modes'][names[mode]] = dict(
                median_s=statistics.median(times) if times else None,
                median_cpu_s=statistics.median(cpu) if cpu and None not in cpu else None,
                warm_runs=len(used),
                warm_unverified=sum(r.get('warm') is None for r in used), spread=_spread(times),
                runs=[dict(repetition=r['repetition'], status=r['status'], warm=r.get('warm'),
                           execution_time_s=r.get('execution_time_s'), cpu_s=_cpu_s(r),
                           shared_timing=r.get('shared_timing'),
                           **{k: r[k] for k in STREAM_FIELDS + OVERLAP_FIELDS if k in r})
                      for r in runs],
                excluded_runs=dropped,
                cold_runs=[dict(repetition=r['repetition'], execution_time_s=r.get('execution_time_s'),
                                cold_tables=(r.get('io') or {}).get('cold_tables'),
                                superseded=r.get('superseded', False)) for r in entry.get('cold_runs', [])],
                shared_timing=(entry.get('timing_unit') or {}).get('shared_timing'),
                unit=(entry.get('timing_unit') or {}).get('unit'),
                **({'censored_by_gate': entry['censored_by_gate']} if entry.get('censored_by_gate') else {}),
                **({'timing_skipped': entry['timing_skipped']} if entry.get('timing_skipped') else {}))
            if dropped:
                excluded.append(dict(query=query['tag'], mode=names[mode], runs=dropped))
        median = {m: row['modes'].get(m, {}).get('median_s') for m in names.values()}
        cpu = {m: row['modes'].get(m, {}).get('median_cpu_s') for m in names.values()}
        row['cpu_speedups'] = {}
        for key, (before, after) in SPEEDUPS.items():
            row[f'{key}_speedup'] = median[before] / median[after] if median[before] and median[after] else None
            row['cpu_speedups'][key] = cpu[before] / cpu[after] if cpu[before] and cpu[after] else None
        rows.append(row)

    def summary(mode, selected, metric='elapsed'):
        ratio = ((lambda r: r[f'{mode}_speedup']) if metric == 'elapsed' else
                 (lambda r: r[f'{metric}_speedups'][mode]))
        ratios = [ratio(r) for r in selected if ratio(r)]
        return dict(geomean_speedup=_geomean(ratios), p50_speedup=_percentile(ratios, .5),
                    p75_speedup=_percentile(ratios, .75), min_speedup=min(ratios, default=None),
                    max_speedup=max(ratios, default=None), queries=len(ratios),
                    missing=[r['tag'] for r in selected if not ratio(r)])

    changed = {m: [r for r in rows if r['differs_from_baseline'][m]] for m in ('xbound', 'actual')}
    flipped = [r for r in rows if r['flips'].get('clipped')]
    oracle = [r for r in rows if r['flips'].get('actual')]
    exact = [r for r in rows if not r['reference_mismatch']]
    affected = [r for r in rows if r['categories'] and (r['categories']['xbound_flip']
                                                        or r['categories']['xbound_cancelled'])]
    measured = [run for r in rows for m in r['modes'].values() for run in m['runs']]
    extra = {}
    if any(run['cpu_s'] is not None for run in measured):
        extra['cpu'] = dict(
            metric='server CPU (mssql STATISTICS TIME CPU time; DW queryinsights allocated_cpu_time_ms); median '
                   'of the same warm ok runs',
            xbound=dict(all=summary('xbound', rows, 'cpu'), changed=summary('xbound', changed['xbound'], 'cpu')),
            oracle=dict(all=summary('oracle', rows, 'cpu'), changed=summary('oracle', changed['actual'], 'cpu')),
            native=dict(xbound=dict(all=summary('native_xbound', rows, 'cpu'),
                                    flipped=summary('native_xbound', flipped, 'cpu')),
                        actual=dict(all=summary('native_actual', rows, 'cpu'),
                                    flipped=summary('native_actual', oracle, 'cpu'))))
    executions, timed = {}, {}  # each once, though shared runs appear under every mode they stand for
    for query in result['queries']:
        for mode, entry in query['modes'].items():
            for kind in ('runs', 'warmups', 'cold_runs', 'superseded_warmups'):
                for run in entry.get(kind, []):
                    if 'overlap_max' in run:
                        executions.setdefault((run['started_at'], run['ended_at']), run)
                        if kind == 'runs' and run['status'] == 'ok':
                            timed.setdefault((run['started_at'], run['ended_at']), run)
    if executions:
        settings = result['settings']
        extra['concurrency'] = dict(
            concurrency_summary(executions.values(), settings.get('max_concurrent_queries')
                                or settings.get('timing_streams') or 1),
            definitions=dict(executions='timed executions of this run (warmups, measured and cold runs, and the '
                                        'warmups of superseded DW blocks; resumed blocks keep their recorded '
                                        'overlap)',
                             overlap_count='other executions overlapping it in time',
                             overlap_max='most other executions running at one instant during it'),
            timed_runs_by_overlap_max=dict(sorted(Counter(r['overlap_max'] for r in timed.values()).items())),
            median_overlap_max={m: statistics.median(found) for m in names.values()
                                if (found := [run['overlap_max'] for r in rows if m in r['modes']
                                              for run in r['modes'][m]['runs'] if 'overlap_max' in run
                                              and run['status'] == 'ok'])})
    streamed = {}  # measured runs once each, though shared runs appear under every mode they stand for
    for query in result['queries']:
        for entry in query['modes'].values():
            for run in entry.get('runs', []):
                if 'stream' in run:
                    streamed.setdefault((query['tag'], run.get('unit'), run['repetition']), run)
    if streamed:
        extra['streams'] = dict(
            runs_per_stream=dict(sorted(Counter(run['stream'] for run in streamed.values()).items())),
            concurrent_streams=dict(sorted(Counter(run['concurrent_streams'] for run in streamed.values()).items())),
            semaphore_unmeasured=sum(run.get('resource_semaphore_wait_ms') is None for run in streamed.values()),
            contention_runs=[dict(query=tag, unit=unit, repetition=number, stream=run['stream'],
                                  resource_semaphore_wait_ms=run['resource_semaphore_wait_ms'])
                             for (tag, unit, number), run in streamed.items()
                             if (run.get('resource_semaphore_wait_ms') or 0) > 0])
    return dict(metric='server execution elapsed; median of warm ok runs; cold and timed-out runs excluded',
                baseline='min_estimate', queries=rows, excluded_runs=excluded,
                censored_by_gate=[dict(query=r['tag'], mode=m, timeout=v['censored_by_gate'])
                                  for r in rows for m, v in r['modes'].items() if v.get('censored_by_gate')],
                definitions=dict(
                    baseline='min_estimate: build the side with the smaller engine estimate (ties keep the original)',
                    xbound='clipped: the same rule on max(engine estimate, xBound LB); speedup baseline/xbound',
                    oracle='actual: the same rule on true cardinalities; speedup baseline/actual',
                    changed='queries where the mode builds a different side than the baseline in some join',
                    native='estimated: the engine\'s own orientation (reference; secondary block)',
                    distribution=('every block: geomean, P50 and P75 (linear interpolation), min and max of the '
                                  'per-query speedups'),
                    **({'all': 'the timed queries = the timing_select selection (union over the grid points); '
                               'changed: xBound-changed at this grid point'}
                       if result.get('timing_selection') else {})),
                xbound=dict(all=summary('xbound', rows), changed=summary('xbound', changed['xbound']),
                            reference_exact=summary('xbound', exact)),
                oracle=dict(all=summary('oracle', rows), changed=summary('oracle', changed['actual']),
                            reference_exact=summary('oracle', exact)),
                changed_queries={m: [r['tag'] for r in v] for m, v in changed.items()},
                native=dict(
                    definitions=dict(xbound='native/xbound; flipped: clipped flips some native decision',
                                     actual='native/actual; flipped: actual flips some native decision',
                                     rule='baseline (min_estimate) over native',
                                     xbound_effect='xbound over baseline (= primary xbound)',
                                     oracle='actual over native',
                                     xbound_affected='queries with >= 1 xbound_flip or xbound_cancelled decision'),
                    xbound=dict(all=summary('native_xbound', rows), flipped=summary('native_xbound', flipped),
                                reference_exact=summary('native_xbound', exact)),
                    actual=dict(all=summary('native_actual', rows), flipped=summary('native_actual', oracle),
                                reference_exact=summary('native_actual', exact)),
                    decomposed=dict(
                        **{name: dict(all=summary(key, rows), xbound_affected=summary(key, affected))
                           for name, key in (('rule', 'rule'), ('xbound_effect', 'xbound'),
                                             ('oracle', 'native_actual'))},
                        xbound_affected_queries=[r['tag'] for r in affected])),
                decision_categories={k: sum((r['categories'] or {}).get(k, 0) for r in rows)
                                     for k in ('rule_flip', 'xbound_flip', 'xbound_cancelled')},
                reference_mismatch_queries=[r['tag'] for r in rows if r['reference_mismatch']],
                **({'selection': result['timing_selection']} if result.get('timing_selection') else {}), **extra)


def run_streams(config, tags, time_block, samples, count=None):
    """``count`` (default timing_streams) connections each take whole query blocks from the workload-ordered queue.

    A query's compiled-plan check, warmups and rotated measured rounds stay on one connection, so its modes share
    conditions. On mssql a monitor connection samples ``memory_state`` every ``timing_monitor_s`` into ``samples``.
    """
    state, finished = dict(active=0), threading.Event()

    def monitor():
        session = Session(config)

        def sample():
            try:
                values = session.call(memory_state)
            except Exception as exc:
                values = dict(error=str(exc).strip())
            samples.append(dict(at=datetime.now(timezone.utc).isoformat(), active_streams=state['active'], **values))
        try:
            sample()
            while not finished.wait(config['timing_monitor_s']):
                sample()
            sample()
        finally:
            session.close()

    watcher = (threading.Thread(target=monitor, name='timing-monitor', daemon=True)
               if config['engine'] == 'mssql' else None)
    if watcher:
        watcher.start()
    try:
        run_workers(config, tags, time_block, count or config['timing_streams'], state=state)
    finally:
        finished.set()
        if watcher:
            watcher.join(120)


def monitor_summary(samples, interval_s):
    """Ranges of the sampled memory counters, peak waiting grants and RESOURCE_SEMAPHORE waits over the window."""
    def values(key):
        return [s[key] for s in samples if s.get(key) is not None]
    summary = dict(file='timing_monitor.json', interval_s=interval_s, samples=len(samples),
                   window=[samples[0]['at'], samples[-1]['at']] if samples else None)
    for key in MEMORY_COUNTERS.values():
        found = values(key)
        summary[key] = dict(min=min(found), max=max(found)) if found else None
    waiting = values('grants_waiting')
    summary['max_grants_waiting'] = max(waiting) if waiting else None
    for key in ('resource_semaphore_wait_ms', 'resource_semaphore_waits'):
        found = values(key)
        summary[f'{key}_delta'] = found[-1] - found[0] if found else None
    summary['errors'] = sorted({f'{k}: {v}' for s in samples for k, v in s.items() if k.endswith('error')})
    return summary


def time_grid(jobs, *, saved=None, provisional=None, concurrent_activity=None):
    """Warm, interleaved timing of all prepared grid points (see MSSQL.md, Timing protocol)."""
    config, saved = jobs[0]['config'], saved or {}
    engine = config['engine']
    timing_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')
    for index, job in enumerate(jobs):
        job['queries'] = {q['tag']: q for q in job['result']['queries']}
        job['result']['status'] = 'timing'
        job['result']['settings'].update(timing_id=timing_id, timing_grid_index=index,
                                         timing_grid=[str(j['output'].name) for j in jobs],
                                         timing_started_at=datetime.now(timezone.utc).isoformat(),
                                         **({'provisional': provisional} if provisional else {}),
                                         **({'concurrent_activity': concurrent_activity}
                                            if concurrent_activity else {}))
    tags = list(jobs[0]['queries'])
    if any(list(job['queries']) != tags for job in jobs):
        raise ValueError('Grid points must time the same queries.')
    blocks, lock, executions = {}, threading.Lock(), {}
    workers = config.get('timing_streams') or config.get('max_concurrent_queries') or 1

    def save_all():
        # Overlaps among this process's executions so far (also those of superseded DW blocks), refreshed on every
        # save so an interrupted run keeps them.
        for units in blocks.values():
            for unit in units:
                for record in unit['runs'] + unit['warmups'] + unit['cold_runs'] + unit.get('superseded_warmups', []):
                    if 'resumed_from' not in record:
                        executions.setdefault(id(record), record)
        record_overlaps(list(executions.values()))
        for job in jobs:
            summarize(job['output'], job['result'])

    def time_block(tag, session, stream=None):
        units = timing_units(jobs, tag)
        expected = next(({'answer': j['queries'][tag]['answer']} for j in jobs
                         if 'answer' in j['queries'][tag]), {})
        if all((tag, u['sql_sha256']) in saved for u in units):
            for unit in units:
                unit.update({k: v for k, v in saved[tag, unit['sql_sha256']].items() if k != 'source'})
                for record in unit['runs'] + unit['warmups'] + unit['cold_runs'] + unit.get('superseded_warmups', []):
                    record.setdefault('resumed_from', saved[tag, unit['sql_sha256']]['source'])
            print(f'Q{tag}: reusing the saved timing block ({len(units)} statements).', flush=True)
        else:
            time_query(session, config, timing_id, tag, units, expected, stream=stream)
        with lock:
            blocks[tag] = units
            answers = [r['result'] for u in units for r in u['runs'] if r['status'] == 'ok']
            for job in jobs:
                if answers:
                    job['queries'][tag]['answer'] = answers[0]
            attribute(jobs, tag, units)
            save_all()

    try:
        if workers == 1 and config.get('timing_streams') is None:
            session = Session(config)
            try:
                for tag in tags:
                    time_block(tag, session)
            finally:
                session.close()
        else:
            samples = []
            try:
                run_streams(config, tags, time_block, samples, workers)
            finally:
                if engine == 'mssql':
                    summary = monitor_summary(samples, config['timing_monitor_s'])
                    for job in jobs:
                        save(job['output'] / 'timing_monitor.json',
                             dict(timing_id=timing_id, interval_s=config['timing_monitor_s'], samples=samples))
                        job['result']['settings']['timing_monitor'] = summary
        if engine == 'dw':
            for attempt in range(config['cold_block_retries'] + 1):
                records = [r for units in blocks.values() for u in units for r in u['runs'] + u['warmups']]
                missing = backfill_queryinsights(config, records)
                cold = [tag for tag, units in blocks.items()
                        if any(r['status'] == 'ok' and r['warm'] is False for u in units for r in u['runs'])]
                with lock:
                    for tag, units in blocks.items():
                        attribute(jobs, tag, units)
                    save_all()
                if not cold or attempt == config['cold_block_retries']:
                    break
                print(f'Cold DW runs in {len(cold)} queries; re-timing their whole blocks.', flush=True)

                def retime(tag, session, stream=None):
                    with lock:
                        for unit in blocks[tag]:
                            for record in unit['runs']:
                                record['superseded'] = True
                            unit['cold_runs'] = unit.get('cold_runs', []) + unit['runs']
                    expected = {k: v for k, v in jobs[0]['queries'][tag].items() if k == 'answer'}
                    time_query(session, config, timing_id, tag, blocks[tag], expected, block=attempt + 1,
                               stream=stream)
                    with lock:
                        attribute(jobs, tag, blocks[tag])
                        save_all()

                if workers > 1:
                    run_workers(config, cold, retime, workers)
                else:
                    session = Session(config)
                    try:
                        for tag in cold:
                            retime(tag, session)
                    finally:
                        session.close()
            for job in jobs:
                job['result']['settings']['queryinsights_missing'] = missing
    except BaseException as exc:
        with lock:
            for job in jobs:
                job['result']['status'] = 'interrupted' if isinstance(exc, KeyboardInterrupt) else 'failed'
                job['result']['error'] = str(exc)
                job['result']['settings']['timing_finished_at'] = datetime.now(timezone.utc).isoformat()
            save_all()
        raise
    for job in jobs:
        result = job['result']
        result['timing_report'] = timing_report(result)
        save(job['output'] / 'timing_report.json', result['timing_report'])
        result['status'] = ('complete_with_timeouts' if any(e.get('status') == 'timeout'
                            for q in result['queries'] for e in q['modes'].values()) else 'complete')
        result['settings']['timing_finished_at'] = datetime.now(timezone.utc).isoformat()
        result['settings']['finished_at'] = result['settings']['timing_finished_at']
        report = result['timing_report']
        native = report['native']
        print(f"{job['output'].name}: xBound/baseline geomean speedup (baseline = min_estimate) "
              f"{report['xbound']['all']['geomean_speedup']} over {report['xbound']['all']['queries']} queries, "
              f"{report['xbound']['changed']['geomean_speedup']} over {report['xbound']['changed']['queries']} "
              f"changed (P50 {report['xbound']['changed']['p50_speedup']}, P75 "
              f"{report['xbound']['changed']['p75_speedup']}); oracle {report['oracle']['all']['geomean_speedup']} "
              f"({report['oracle']['changed']['geomean_speedup']} over {report['oracle']['changed']['queries']} "
              f"changed); native: xBound {native['xbound']['all']['geomean_speedup']}, rule "
              f"{native['decomposed']['rule']['all']['geomean_speedup']}; "
              f"{len(report['excluded_runs'])} query/modes with excluded runs.", flush=True)
        if 'cpu' in report:
            cpu = report['cpu']
            print(f"{job['output'].name}: CPU geomean speedup xBound/baseline {cpu['xbound']['all']['geomean_speedup']} "
                  f"({cpu['xbound']['changed']['geomean_speedup']} changed), oracle "
                  f"{cpu['oracle']['all']['geomean_speedup']} ({cpu['oracle']['changed']['geomean_speedup']} "
                  f"changed).", flush=True)
        if report.get('concurrency', {}).get('max_concurrent_queries', 1) > 1:
            concurrency = report['concurrency']
            print(f"{job['output'].name}: {concurrency['executions']} executions with up to "
                  f"{concurrency['max_concurrent_queries']} queries at once; by overlap_max "
                  f"{concurrency['by_overlap_max']}, {concurrency['alone']} alone.", flush=True)
        if 'streams' in report:
            print(f"{job['output'].name}: streams {report['streams']['runs_per_stream']}, "
                  f"{len(report['streams']['contention_runs'])} runs with RESOURCE_SEMAPHORE waits.", flush=True)
    save_all()
