"""Replay increased-budget queries with direct spill I/O in fresh processes."""

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import socket
import shutil
import statistics
import sys
import tomllib
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'src'))
# Select the same instrumented engine as the main replay runner.
from spilling_exp import run
from spilling_exp.utils.worker import execute_in_process
from spilling_exp.utils.config import read_config, resolve_workload_path, results_directory
from spilling_exp.utils.results import save_results
from spilling_exp.utils.query_suite_results import plot_results
from spilling_exp.utils.trial_cache import CACHE_POLICY, TrialCache, trial_identity, trial_key

POLICIES = ('estimated', 'actual', 'clipped')
OOM_RETRY_POLICY = 'double-memory-carry-success-v2'
DEFAULT_CONFIG = ROOT / 'experiments/spilling/configs/joblight_sf10.toml'


def load_cases(config_path, source_override=None, query_tags=None, *, xbound_index=None):
    path = Path(config_path).resolve(strict=True)
    config = tomllib.loads(path.read_text())
    if 'workload' in config:
        selection = {'xbound_index': xbound_index} if xbound_index is not None else {}
        args = read_config(path, require_estimates=False, **selection)
        workload = resolve_workload_path(args.workload_name)
        source = results_directory(workload, args.mode, feather=args.feather,
                                   database=args.database_name) / 'budgets.json'
        suite_config = path.parent / 'query_suite' / path.name
        if suite_config.is_file():
            path = suite_config
            config = {**tomllib.loads(path.read_text()), 'source_results': str(source)}
        else:
            config = {'source_results': str(source), 'repeats': args.repeats, 'timeout': args.timeout}
    required = {'source_results', 'repeats', 'timeout'}
    unknown = config.keys() - required
    if required - config.keys() or unknown:
        raise ValueError(f'{path}: missing={sorted(required - config.keys())}, unknown={sorted(unknown)}')
    if type(config['repeats']) is not int or config['repeats'] < 1:
        raise ValueError(f'{path}: repeats must be a positive integer.')
    timeout = config['timeout']
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f'{path}: timeout must be positive and finite.')
    source = (Path(source_override) if source_override else
              ROOT / config['source_results'].replace('{hostname}', socket.gethostname())).resolve(strict=True)
    saved = json.loads(source.read_text())
    with source.open('rb') as file:
        digest = hashlib.file_digest(file, 'sha256').hexdigest()
    if saved['settings']['threads'] != 1:
        raise ValueError('The suite requires saved single-thread query executions.')
    requested = None if query_tags is None else [str(tag) for tag in query_tags]
    if requested is not None and (not requested or any(not tag.strip() for tag in requested)
                                  or len(requested) != len(set(requested))):
        raise ValueError('--queries must contain unique nonempty query tags.')
    cases, seen = [], set()
    for original in saved['queries']:
        tag = str(original['tag'])
        if not tag.strip() or tag in seen:
            raise ValueError(f'{source}: query tags must be nonempty and unique.')
        seen.add(tag)
        budgets = {policy: original.get('runs', {}).get(policy, {}).get('memory_limit_bytes')
                   for policy in POLICIES}
        if saved['settings'].get('budgets_only'):
            if saved.get('status') != 'budgets_ready':
                raise ValueError(f'{source}: budget preparation did not finish successfully.')
            budgets = {policy: run.memory_limit(original['predicted_memory_bytes'].get(policy),
                       saved['settings']['memory_overhead'], saved['settings']['minimum_memory_bytes'])
                       for policy in POLICIES}
        if requested is not None:
            if tag not in requested:
                continue
        elif not (type(budgets['estimated']) is int and type(budgets['clipped']) is int
                  and budgets['clipped'] > budgets['estimated']):
            continue
        reference = original.get('reference', {})
        if reference.get('status') != 'ok' or not reference.get('plan_signature'):
            raise ValueError(f'{path}: Q{tag} needs a successful saved reference and plan signature.')
        if any(type(value) is not int or value < 1 for value in budgets.values()):
            raise ValueError(f'{path}: Q{tag}: saved budgets are required for estimated, actual, and clipped.')
        query = {'tag': tag, 'sql': original['sql'], 'reference_status': reference['status'],
                 'plan_signature': reference['plan_signature'], 'budgets': budgets}
        increase = (budgets['clipped'] - budgets['estimated']) / 2**20
        cases.append({'config': str(path), 'source_results': str(source), 'source_sha256': digest,
                      'description': f'Saved clipped budget increase: {increase:g} MiB.', 'query': query,
                      'selection': 'explicit_query_tags' if requested is not None else 'clipped_budget_gt_estimated',
                      'settings': saved['settings'], 'repeats': config['repeats'], 'timeout': timeout,
                      'reference_result_sha256': reference.get('result_sha256')})
    if requested is not None and set(requested) - seen:
        raise ValueError(f'{source}: unknown query tags: {sorted(set(requested) - seen)}')
    if not cases:
        raise ValueError('No queries selected: no saved clipped budget exceeds its estimated budget; '
                         'use --queries to select explicit query tags.')
    return sorted(cases, key=lambda case: (
        case['query']['budgets']['estimated'] - case['query']['budgets']['clipped'],
        (0, int(case['query']['tag'])) if case['query']['tag'].isdigit() else (1, case['query']['tag'])))


def trial_order():
    return list(POLICIES)


def trial_message(tag, repeat, policy, status, seconds, budget):
    elapsed = '--' if seconds is None else f'{seconds:.2f}s'
    return (f'[Q{tag} {repeat:02d} {policy[:3]}] execution={elapsed}; '
            f'DuckDB={budget / 2**20:.2f} MiB; {status}')


def suite_directory(cases):
    """Name a suite by its effective settings, independent of collection time."""
    case = cases[0]
    settings = case['settings']
    engine = f"duckdb-{settings.get('duckdb_version', run.duckdb.__version__)}_threads=1_direct-io"
    estimates = Path(settings.get('xbound_estimates') or 'estimated').stem
    # Keep the familiar xBound parameter suffix without repeating workload/host.
    if '_host=' in estimates:
        estimates = estimates.split('_host=', 1)[1].partition('_')[2] or estimates
    estimates = quote(estimates, safe='=-_')[:180]
    tags = sorted(item['query']['tag'] for item in cases)
    selection = ('increased' if case['selection'] == 'clipped_budget_gt_estimated'
                 else '-'.join(quote(tag, safe='') for tag in tags))
    if len(selection) > 60:
        selection = f"{len(tags)}-selected"
    # Distinguish inputs that cannot reasonably be spelled out in a folder name
    # (SQL, plans, budgets, model, optimizers), without hashing collection timestamps.
    identity = {
        'oom_retry_policy': OOM_RETRY_POLICY,
        'settings': {key: settings.get(key) for key in (
            'database', 'database_size_bytes', 'database_mtime_ns', 'duckdb_native_sha256',
            'disabled_optimizers', 'model', 'xbound_estimates_sha256')},
        'cases': [{key: item[key] for key in ('query', 'repeats', 'timeout', 'selection')}
                  for item in sorted(cases, key=lambda item: item['query']['tag'])],
    }
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:12]
    parameters = (f"overhead={settings.get('memory_overhead', 0):g}"
                  f"_min={settings.get('minimum_memory_bytes', 1)}B"
                  f"_repeats={case['repeats']}_timeout={case['timeout']:g}s"
                  f"_queries={selection}_{digest}")
    return Path(case['source_results']).parent / 'query-suite' / engine / estimates / parameters


def prepare_output(cases, output):
    """Replace suite artifacts while protecting source inputs and unrelated folders."""
    path = Path(output)
    output = path.resolve()
    protected = [ROOT, ROOT / '.git', Path.home(), Path('/tmp')]
    for case in cases:
        protected.extend(Path(case[key]).resolve() for key in ('config', 'source_results'))
        protected.append(Path(case['source_results']).resolve().parent / 'trial-cache')
        protected.append(Path(case['settings']['database']).resolve())
        if case['settings'].get('xbound_estimates'):
            protected.append(Path(case['settings']['xbound_estimates']).resolve())
    if path.is_symlink() or output.is_relative_to(ROOT / '.git') or any(
            output == item or output in item.parents for item in protected):
        raise ValueError(f'Refusing to replace protected directory {output}.')
    if output.exists():
        # Only a previous suite is eligible for automatic replacement.
        manifest = output / 'results.json'
        if not manifest.is_file() or 'cases' not in json.loads(manifest.read_text()):
            raise ValueError(f'Refusing to replace a directory without suite results: {output}.')
        shutil.rmtree(output)
    output.mkdir(parents=True)
    return output


def check_sources(cases):
    native = Path(run._duckdb.__file__).resolve()
    with native.open('rb') as file:
        digest = hashlib.file_digest(file, 'sha256').hexdigest()
    manifest_path = native.parent / 'hash_memory_build.json'
    build = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    if build.get('native_module_sha256') != digest or build.get('spill_direct_io_version') != 1:
        raise ValueError('Load a verified direct-spill build; see duckdb/build.sh and DUCKDB_MEMORY_BUILD_DIR.')
    compatible = build.get('reference_compatible_native_sha256', []) if build.get('native_module_sha256') == digest else []
    for case in cases:
        settings = case['settings']
        if settings.get('spill_direct_io') is not True:
            raise ValueError('Saved references use the old I/O mode. Run run.sh to refresh references and budgets.')
        if settings.get('hostname') != socket.gethostname():
            raise ValueError(f"Run on source host {settings.get('hostname')!r}; use --dry-run for offline inspection.")
        if settings['duckdb_native_sha256'] != digest and settings['duckdb_native_sha256'] not in compatible:
            raise ValueError('The loaded engine differs from the saved references. Run run.sh to refresh them.')
        database = Path(settings['database']).resolve(strict=True)
        stat = database.stat()
        for key, value in [('database_size_bytes', stat.st_size), ('database_mtime_ns', stat.st_mtime_ns)]:
            if key in settings and settings[key] != value:
                raise ValueError('The source database changed. Run run.sh to refresh references and budgets.')
    return {'native_module': str(native), 'native_sha256': digest, 'spill_direct_io': True}


def device_io():
    path = Path('/proc/diskstats')
    if not path.exists():
        return {}
    return {fields[2]: {'read_bytes': int(fields[5]) * 512, 'write_bytes': int(fields[9]) * 512}
            for fields in (line.split() for line in path.read_text().splitlines())}


def execute_trial(case, policy, repeat, directory, password, *, starting_budget=None):
    """Fresh, cold attempts; return only the final attempt's measurements."""
    query = case['query']
    budget = query['budgets'][policy] if starting_budget is None else starting_budget
    starting_budget = budget
    retries = 0
    while True:
        attempt = directory if not retries else directory.with_name(directory.name + f'_retry={retries}')
        run.clear_caches(attempt.with_name(attempt.name + '_drop_caches.log'), password=password)
        print(trial_message(query['tag'], repeat, policy, 'running', None, budget), flush=True)
        before = device_io()
        result = execute_in_process(query, case['settings']['database'], budget,
            1, str(attempt), case['timeout'], case['settings']['disabled_optimizers'],
            capture_hash_memory=False, spill_direct_io=True,
            expected_plan_signature=query['plan_signature'], capture_result_hash=True)
        after = device_io()
        result['device_io_delta'] = {device: {key: values[key] - before[device][key] for key in values}
            for device, values in after.items() if device in before
            and any(values[key] != before[device][key] for key in values)}
        if result['status'] == 'error' and result.get('error_type') == 'OutOfMemoryException':
            result['status'] = 'oom'
        result.update(initial_budget_bytes=query['budgets'][policy], memory_limit_bytes=budget,
                      starting_budget_bytes=starting_budget, oom_retries=retries)
        if result['status'] != 'oom':
            return result, budget, retries, attempt
        # Failed attempts remain diagnostic files; reports and cache use success only.
        save_results(attempt / 'measurement.json', result)
        if budget > ((1 << 63) - 1) // 2:
            raise RuntimeError(f'Q{query["tag"]} {policy}: cannot double DuckDB memory limit {budget}.')
        print(f'[Q{query["tag"]} {repeat:02d} {policy[:3]}] OOM; '
              f'doubling DuckDB limit to {budget * 2 / 2**20:.2f} MiB', flush=True)
        budget *= 2
        retries += 1


def summary_rows(trials, cases):
    summaries = []
    conditions = ('direct_io',)
    metrics = ('execution_time_s', 'process_cpu_time_s', 'total_spill_bytes_read',
               'total_spill_bytes_written', 'read_bytes', 'write_bytes', 'cancelled_write_bytes',
               'peak_temp_storage_bytes', 'peak_rss_bytes')
    for case in cases:
        tag = case['query']['tag']
        for condition in conditions:
            selected = [row for row in trials if row['query_tag'] == tag and row['condition'] == condition]
            for policy in POLICIES:
                rows = [row for row in selected if row['policy'] == policy]
                complete = len(rows) == case['repeats'] and all(row['status'] == 'ok' for row in rows)
                item = {'query_tag': tag, 'condition': condition, 'policy': policy,
                        'expected_trials': case['repeats'], 'completed_trials': len(rows),
                        'successful_trials': sum(row['status'] == 'ok' for row in rows),
                        'oom_trials': sum(row['status'] == 'oom' for row in rows), 'complete': complete,
                        'spilling_trials': sum(row.get('spilled') is True for row in rows)}
                for key in metrics:
                    values = [row.get(key) for row in rows]
                    item['median_' + key] = (statistics.median(values)
                        if complete and all(value is not None for value in values) else None)
                ratios = []
                for row in rows:
                    match = next((other for other in selected if other['repeat'] == row['repeat']
                                  and other['policy'] == 'estimated'), None)
                    if row['status'] == 'ok' and match and match['status'] == 'ok':
                        ratios.append(row['execution_time_s'] / match['execution_time_s'])
                item['median_paired_ratio_to_estimated'] = (statistics.median(ratios)
                    if complete and len(ratios) == case['repeats'] else None)
                summaries.append(item)
    return summaries


def write_csv(path, rows):
    if not rows:
        return
    with path.open('w', newline='') as file:
        # Cached historical rows can predate columns added to fresh trials.
        fields = list(dict.fromkeys(key for row in rows for key in row))
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def workload_rows(trials, cases):
    """Sum the same query cohort per repetition, then take medians of those totals."""
    metrics = ('execution_time_s', 'total_spill_bytes_read', 'total_spill_bytes_written',
               'read_bytes', 'write_bytes', 'cancelled_write_bytes')
    conditions = ('direct_io',)
    repeats = {case['repeats'] for case in cases}
    if len(repeats) != 1:
        raise ValueError('Workload summaries require the same repeats for every query.')
    count = repeats.pop()
    tags = {case['query']['tag'] for case in cases}
    totals, summaries = [], []
    for condition in conditions:
        for policy in POLICIES:
            group = []
            for repeat in range(1, count + 1):
                rows = [row for row in trials if row['condition'] == condition
                        and row['policy'] == policy and row['repeat'] == repeat]
                complete = (len(rows) == len(tags) and {row['query_tag'] for row in rows} == tags
                            and all(row['status'] == 'ok' for row in rows))
                item = {'condition': condition, 'policy': policy, 'repeat': repeat,
                        'expected_queries': len(tags), 'completed_queries': len(rows),
                        'successful_queries': sum(row['status'] == 'ok' for row in rows),
                        'oom_queries': sum(row['status'] == 'oom' for row in rows), 'complete': complete}
                for metric in metrics:
                    values = [row.get(metric) for row in rows]
                    item[metric] = (sum(values) if complete and all(value is not None for value in values)
                                    else None)
                group.append(item)
            totals.extend(group)
            complete = all(row['complete'] for row in group)
            summary = {'condition': condition, 'policy': policy, 'expected_queries': len(tags),
                       'expected_repeats': count, 'complete_repeats': sum(row['complete'] for row in group),
                       'complete': complete}
            for metric in metrics:
                values = [row[metric] for row in group]
                summary['median_' + metric] = (statistics.median(values)
                    if complete and all(value is not None for value in values) else None)
            summaries.append(summary)
    return totals, summaries


def execute_suite(cases, output):
    engine = check_sources(cases)
    base = Path(cases[0]['source_results']).parent
    cache = TrialCache(base / 'trial-cache')
    imported = cache.import_suites(base, extra=[output])
    print(f'[trial collection] imported {imported} successful historical trials; {cache.root}', flush=True)
    output = prepare_output(cases, output)
    manifest = {'status': 'running', 'hostname': socket.gethostname(), 'engine': engine,
                'allocation_logging': False, 'profiling': 'json', 'spill_direct_io': True,
                'trial_order': 'estimated, actual, clipped; all repetitions together per query',
                'cache_policy': CACHE_POLICY,
                'trial_collection': str(cache.root),
                'worker_isolation': 'fresh process per trial',
                'memory_policy': 'DuckDB memory_limit only',
                'oom_retry_policy': OOM_RETRY_POLICY,
                'cases': cases, 'trials': [], 'summary': []}

    def checkpoint():
        manifest['reused_trials'] = sum(row['reused'] for row in manifest['trials'])
        manifest['executed_trials'] = len(manifest['trials']) - manifest['reused_trials']
        manifest['summary'] = summary_rows(manifest['trials'], cases)
        manifest['workload_trials'], manifest['workload_summary'] = workload_rows(manifest['trials'], cases)
        save_results(output / 'results.json', manifest)
        save_results(output / 'plot_results.json', plot_results(manifest))
        write_csv(output / 'trials.csv', manifest['trials'])
        write_csv(output / 'summary.csv', manifest['summary'])
        write_csv(output / 'workload_trials.csv', manifest['workload_trials'])
        write_csv(output / 'workload_summary.csv', manifest['workload_summary'])

    checkpoint()
    password = None
    authenticated = False
    answer_hashes = {case['query']['tag']: case['reference_result_sha256'] for case in cases
                     if case.get('reference_result_sha256')}
    try:
        for case_index, case in enumerate(cases):
            if case_index:
                print('-----', flush=True)
            query = case['query']
            tag = query['tag']
            successful_budgets = dict(query['budgets'])
            for repeat in range(case['repeats']):
                for policy in trial_order():
                    cached = cache.lookup(case, policy, repeat + 1, engine)
                    if (cached and cached['budget_bytes'] >= successful_budgets[policy]
                            and answer_hashes.get(tag, cached['result_sha256']) == cached['result_sha256']):
                        answer_hashes.setdefault(tag, cached['result_sha256'])
                        successful_budgets[policy] = cached['budget_bytes']
                        manifest['trials'].append(cached)
                        print(trial_message(tag, repeat + 1, policy, 'reused',
                                            cached['execution_time_s'], cached['budget_bytes']), flush=True)
                        checkpoint()
                        continue
                    if not authenticated:
                        password = run.get_sudo_password()
                        authenticated = True
                    directory = output / f'q{quote(tag, safe="")}' / 'direct_io' / f'{repeat + 1:02d}-{policy}'
                    directory.parent.mkdir(parents=True, exist_ok=True)
                    result, budget, retries, directory = execute_trial(
                        case, policy, repeat + 1, directory, password,
                        starting_budget=successful_budgets[policy])
                    if result['status'] == 'ok':
                        answer = result.get('result_sha256')
                        error = (f'Q{tag}: worker did not enable direct spill I/O.'
                                 if result.get('spill_direct_io') is not True else
                                 f'Q{tag}: worker did not report the query answer hash.' if not answer else
                                 f'Q{tag}: answers differ from the reference or across policies/repetitions.'
                                 if answer_hashes.setdefault(tag, answer) != answer else None)
                        if error:
                            result.update(status='error', error_type='AnswerValidationError', error=error)
                    result.pop('subplans', None)
                    result.pop('pipelines', None)
                    save_results(directory / 'measurement.json', result)
                    if result['status'] != 'ok':
                        raise RuntimeError(f'Q{tag} {policy}: {result.get("error")}; see {directory}')
                    successful_budgets[policy] = budget
                    io = result.get('process_io_delta_including_close') or result.get('process_io_delta_query') or {}
                    row = {'query_tag': tag, 'condition': 'direct_io', 'repeat': repeat + 1, 'policy': policy,
                           'status': result['status'], 'budget_bytes': budget,
                           'initial_budget_bytes': query['budgets'][policy], 'oom_retries': retries,
                           'starting_budget_bytes': result['starting_budget_bytes'],
                           'spill_direct_io': result.get('spill_direct_io'),
                           'execution_time_s': result.get('execution_time_s'),
                           'process_cpu_time_s': result.get('process_cpu_time_s'), 'spilled': result.get('spilled'),
                           'total_spill_bytes_read': result.get('total_spill_bytes_read'),
                           'total_spill_bytes_written': result.get('total_spill_bytes_written'),
                           **{key: io.get(key) for key in ('read_bytes', 'write_bytes', 'cancelled_write_bytes', 'rchar', 'wchar')},
                           'peak_temp_storage_bytes': result.get('peak_temp_storage_bytes'),
                           'peak_rss_bytes': result.get('peak_rss_bytes'),
                           'reused': False, 'cache_key': trial_key(trial_identity(case, policy, engine)),
                           'result_sha256': result.get('result_sha256'), 'directory': str(directory)}
                    cache.store(case, row, engine)
                    manifest['trials'].append(row)
                    checkpoint()
                    print(trial_message(tag, repeat + 1, policy, result['status'],
                                        row['execution_time_s'], budget), flush=True)
        manifest['status'] = 'ok'
    except BaseException as exc:
        manifest.update(status='failed', error=f'{type(exc).__name__}: {exc}')
        raise
    finally:
        password = None
        checkpoint()
        print(f'Trials: {manifest["reused_trials"]} reused, {manifest["executed_trials"]} executed.', flush=True)
        print(f'Results: {output}', flush=True)
    return output


def cli(argv=None, *, xbound_index=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', type=Path, nargs='?', default=DEFAULT_CONFIG,
                        help='Experiment or shared suite TOML; defaults to the SF10 suite.')
    parser.add_argument('--queries', nargs='+', metavar='TAG',
                        help='Override automatic selection with explicit query tags, including controls.')
    parser.add_argument('--dry-run', action='store_true', help='Inspect inputs and trial counts; execute nothing and request no sudo.')
    parser.add_argument('--source-results', type=Path,
                        help='Use another saved budgets.json or replay results.json, including for offline dry runs.')
    parser.add_argument('--output', type=Path, help='Override the parameter-based output directory; previous suite outputs are replaced.')
    options = parser.parse_args(argv)
    try:
        selection = {'xbound_index': xbound_index} if xbound_index is not None else {}
        cases = load_cases(options.config, options.source_results, options.queries, **selection)
        count = 0
        for case in cases:
            trials = case['repeats'] * 3
            count += trials
            print(f'Q{case["query"]["tag"]}: {case["description"]}\n'
                  f'  budgets MiB: ' + ', '.join(f'{policy}={case["query"]["budgets"][policy] / 2**20:g}' for policy in POLICIES)
                  + f'; {trials} trials; direct spill I/O')
        print(f'Total: {len(cases)} queries, {count} trials; cold scan caches; allocation logging off; '
              'fixed policy order: estimated -> actual -> clipped.')
        if any(case['settings'].get('spill_direct_io') is not True for case in cases):
            print('References/budgets need refreshing for direct spill I/O; run run.sh before execution.')
        output = options.output or suite_directory(cases)
        print(f'Output: {output} (replaces previous suite results for these settings).')
        if options.dry_run:
            return None
        return execute_suite(cases, output)
    except (OSError, ValueError, TypeError, RuntimeError, KeyError) as exc:
        parser.exit(1, f'{exc}\n')


if __name__ == '__main__':
    cli()
