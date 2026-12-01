"""Run a FIFO queue one query at a time, with estimated memory and disk spilling."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sys
import time
from urllib.parse import quote

# Prefer this experiment's instrumented DuckDB before importing it.
_bindings = Path(os.environ.get(
    'DUCKDB_MEMORY_BINDINGS', Path(__file__).resolve().parents[2] / 'duckdb/.build/bindings'))
_native_directory = Path(os.environ.get('DUCKDB_MEMORY_BUILD_DIR', _bindings / 'build/spill-direct-io'))
if (_native_directory / 'hash_memory_build.json').is_file():
    sys.path.insert(0, str(_native_directory.resolve()))

import _duckdb
import duckdb

from global_utils import common
from global_utils.cache import cache_policy, clear_caches, get_sudo_password
from global_utils.global_config import GlobalConfig
from global_utils.global_paths import GlobalPaths
from global_utils.database_variants import database_name, positive_count
from spilling_exp.utils.bounds import clip_estimates, load_bounds
from spilling_exp.utils.config import (read_config, resolve_database_path, resolve_workload_path,
                                      reference_hostname, require_current_hostname, results_directory)
from spilling_exp.utils.worker import execute_in_process
from spilling_exp.utils.execution import execute_query

from spilling_exp.utils.model import model_settings, predict_memory
from spilling_exp.utils.results import cached_reference, load_reference_cache, reference_query, save_results


def memory_limit(predicted, overhead, minimum=1):
    """Round the prediction plus overhead, then apply the execution minimum."""
    if predicted is None or not math.isfinite(predicted) or predicted < 0:
        raise ValueError(f'Invalid memory prediction: {predicted!r}')
    return max(minimum, math.ceil(predicted * (1 + overhead)))


def prepare_query(query, args, cache, reference_settings, bounds):
    reference = cached_reference(query, cache, reference_settings,
                                 compatible_native_hashes=args.reference_compatible_native_hashes)
    if reference is None:
        return None
    plans, pipelines = reference.pop('subplans'), reference.pop('pipelines')
    predictions = dict.fromkeys(args.policies)
    if reference['model_supported']:
        if bounds is not None:
            plans = clip_estimates(query, plans, *bounds)
        predictions = {policy: predict_memory(plans, pipelines, f'{policy}_rows')
                       for policy in args.policies}
    return {**query, 'subplans': plans, 'pipelines': pipelines, 'reference': reference,
            'predicted_memory_bytes': predictions, 'runs': {}}


def summarize(queries, policy):
    runs = [query['runs'][policy] for query in queries if policy in query['runs']]
    return {
        'queries': len(queries), 'completed': len(runs),
        'successful': sum(run['status'] == 'ok' for run in runs),
        'failed': sum(run['status'] != 'ok' for run in runs),
        'oom_queries': sum(run['status'] == 'oom' for run in runs),
        'oom_query_tags': [query['tag'] for query in queries
                           if query['runs'].get(policy, {}).get('status') == 'oom'],
        'spilling_queries': sum(run.get('spilled') is True for run in runs),
        **{metric: (sum(run[metric] for run in runs)
                    if runs and all(run.get(metric) is not None for run in runs) else None)
           for metric in ('total_spill_bytes_read', 'total_spill_bytes_written')},
        'execution_time_s': sum(run.get('execution_time_s') or 0 for run in runs),
        'successful_execution_time_s': sum(run.get('execution_time_s') or 0 for run in runs
                                           if run['status'] == 'ok'),
        'oom_execution_time_s': sum(run.get('execution_time_s') or 0 for run in runs
                                    if run['status'] == 'oom'),
        'workload_time_s': max((run['response_time_s'] for run in runs), default=0),
    }


def spill_totals(run):
    def amount(key):
        value = run.get(key)
        return 'unknown' if value is None else f'{value / 2**20:.1f} MiB'
    return f'spill read={amount("total_spill_bytes_read")}, written={amount("total_spill_bytes_written")}'


def replay(policy, results, args, output, *, sudo_password=None):
    """Execute once in workload order; record OOMs and continue without retrying."""
    origin = time.perf_counter()
    for query in results['queries']:
        predicted_budget = memory_limit(query['predicted_memory_bytes'][policy], args.memory_overhead)
        budget = memory_limit(query['predicted_memory_bytes'][policy], args.memory_overhead,
                              args.minimum_memory)
        directory = output / policy / f'query_{quote(str(query["tag"]), safe="")}'
        directory.parent.mkdir(parents=True, exist_ok=True)
        clear_caches(directory.with_name(directory.name + '_drop_caches.log'), password=sudo_password)
        run = execute_in_process(query, str(args.database), budget, args.threads,
                                str(directory), args.timeout, args.disabled_optimizers,
                                capture_hash_memory=args.capture_hash_memory, spill_direct_io=True)
        if run['status'] == 'error' and run.get('error_type') == 'OutOfMemoryException':
            run['status'] = 'oom'
        run.pop('subplans', None)
        run.pop('pipelines', None)
        started, finished = run.pop('started_at'), run.pop('finished_at')
        signature, reference = run['plan_signature'], query['reference']['plan_signature']
        run.update(memory_limit_bytes=budget, minimum_memory_applied=budget > predicted_budget,
                   started_at_s=started - origin,
                   finished_at_s=finished - origin, queue_time_s=started - origin,
                   response_time_s=finished - origin,
                   matches_reference_plan=signature == reference if signature and reference else None)
        query['runs'][policy] = run
        results['summary'][policy] = summarize(results['queries'], policy)
        print(f'[{policy}] Q{query["tag"]}: {budget / 2**20:g} MiB; '
              f'{run["status"]}; spilled={run.get("spilled")}; '
              f'execution={run.get("execution_time_s")}s; {spill_totals(run)}', flush=True)
        if run['status'] == 'oom':
            print(f'[{policy}] Q{query["tag"]}: OOM recorded; continuing without retry. '
                  f'Diagnostics: {output / "results.json"}', flush=True)
        elif run['status'] != 'ok':
            raise AssertionError(
                f'[{policy}] Q{query["tag"]} failed at memory_limit={budget}B: '
                f'{run.get("error_type")}: {run.get("error")}. No retries. '
                f'Diagnostics: {output / "results.json"}')


def main(args, references_only=False, prepare_only=False, *, host, budgets_only=False):
    host = require_current_hostname(host)
    selected_feather = getattr(args, 'feather', None)
    if prepare_only and args.mode != 'feather' and selected_feather is None:
        raise ValueError('--prepare-only requires mode = "feather" or --mode feather.')
    workload_path = resolve_workload_path(args.workload_name)
    global_config = GlobalConfig(benchmark_name=workload_path.stem.split('-')[0],
                                 workload_file_path=str(workload_path), feather=selected_feather,
                                 database_name=getattr(args, 'database_name', None))
    args.database = resolve_database_path(global_config)
    feather = None
    if selected_feather is not None:
        feather = {'settings': {'database_name': database_name(global_config),
                                'removed_heavy_keys': selected_feather}}
    elif args.mode == 'feather':
        raise ValueError('Use a prepared feather database with --feather H.')
    if prepare_only:
        return args.database
    native_module = Path(_duckdb.__file__)
    native_hash = hashlib.sha256(native_module.read_bytes()).hexdigest()
    manifest_path = native_module.parent / 'hash_memory_build.json'
    manifest = json.loads(manifest_path.read_text()) if manifest_path.is_file() else None
    if manifest and manifest['native_module_sha256'] != native_hash:
        raise ValueError('DuckDB build manifest does not match the native module; rebuild the engine.')
    args.reference_compatible_native_hashes = tuple(
        manifest.get('reference_compatible_native_sha256', []) if manifest else [])
    if not manifest or manifest.get('spill_direct_io_version') != 1:
        raise ValueError('Build the direct-spill DuckDB engine first: see duckdb/build.sh and DUCKDB_MEMORY_BUILD_DIR.')
    args.capture_hash_memory = True
    args.spill_direct_io = True
    workload = common.filter_workload(common.read_jsonl(workload_path), limit=args.limit)
    if not workload:
        raise ValueError('The workload is empty.')
    if len({str(query['tag']) for query in workload}) != len(workload):
        raise ValueError('Workload query tags must be unique.')
    print(f'Reference memory: {args.reference_memory / 2**30:.2f} GiB ({args.reference_memory} bytes)', flush=True)
    output = results_directory(workload_path, args.mode, host, feather=selected_feather,
                               database=getattr(args, 'database_name', None))
    print(f'Host: {host}; output: {output}', flush=True)
    (output / 'reference').mkdir(parents=True, exist_ok=True)
    stat = args.database.stat()
    reference_settings = {
        'hostname': host,
        'database': str(args.database), 'duckdb_version': duckdb.__version__,
        'duckdb_native_sha256': native_hash, 'capture_hash_memory': args.capture_hash_memory,
        'database_size_bytes': stat.st_size, 'database_mtime_ns': stat.st_mtime_ns,
        'reference_memory_bytes': args.reference_memory, 'threads': args.threads,
        'timeout_s': args.timeout,
        'disabled_optimizers': args.disabled_optimizers,
        'spill_direct_io': True,
    }
    if feather is not None:
        reference_settings['feather'] = feather['settings']
    if references_only:
        print(f'Reference profiling only: threads={args.threads}; DuckDB {native_module}', flush=True)
        cache = load_reference_cache(output, reference_settings)
        failed = 0
        sudo_password = get_sudo_password()
        try:
            print(f'[reference] Cache policy: {cache_policy()} before reference collection', flush=True)
            clear_caches(output / 'reference/drop_caches.log', password=sudo_password)
            for query in workload:
                reference = reference_query(query, args, output, cache, reference_settings)
                if reference['status'] != 'ok':
                    failed += 1
                    print(f'[reference] Q{query["tag"]}: {reference["status"]}: '
                          f'{reference["error"]}; continuing with next query', flush=True)
        finally:
            sudo_password = None
        source = output / 'reference/references.json'
        print(f'References complete: {len(workload) - failed} successful, {failed} failed', flush=True)
        print(f'References: {source}', flush=True)
        return source
    results = {'status': 'preparing', 'summary': {}, 'queries': [], 'skipped_queries': [], 'settings': {
        **reference_settings, 'experiment': 'spilling_exp', 'scheduler': 'sequential_fifo',
        'config_file': str(args.config_path), 'workload': str(workload_path),
        'mode': args.mode, 'feather_database': feather,
        'workload_sha256': hashlib.sha256(workload_path.read_bytes()).hexdigest(),
        'policies': args.policies, 'limit': args.limit, 'retry_on_oom': False,
        'oom_handling': 'record_and_continue',
        'memory_overhead': args.memory_overhead,
        'minimum_memory_bytes': args.minimum_memory,
        'memory_limit_formula': 'max(minimum_memory, ceil(predicted_memory * (1 + memory_overhead)))',
        'duckdb_native_module': str(native_module), 'duckdb_build_manifest': manifest,
        'python_executable': sys.executable, 'output_directory': str(output),
        'xbound_estimates': str(args.xbound_estimates) if args.xbound_estimates else None,
        'xbound_estimates_sha256': (hashlib.sha256(args.xbound_estimates.read_bytes()).hexdigest()
                                    if args.xbound_estimates else None),
        'model': model_settings(),
        'cache_policy': f'{cache_policy()} before each query, outside query timing',
        'worker_isolation': 'fresh process per query',
    }}
    destination = output / ('budgets.json' if budgets_only else 'results.json')
    if budgets_only:
        results['settings']['budgets_only'] = True
    checkpoint = lambda: save_results(destination, results)
    print(f'Spilling experiment: saved references only, one query at a time, '
          f'threads={args.threads}, minimum_memory={args.minimum_memory / 2**20:g} MiB, no retries', flush=True)
    print(f'DuckDB {duckdb.__version__}: {native_module}', flush=True)
    sudo_password = None
    try:
        started = time.perf_counter()
        cache = load_reference_cache(output, reference_settings, persist=False,
                                     compatible_native_hashes=args.reference_compatible_native_hashes)
        bounds = (load_bounds(global_config.benchmark_name, args.xbound_estimates, host=host)
                  if 'clipped' in args.policies else None)
        for query in workload:
            prepared = prepare_query(query, args, cache, reference_settings, bounds)
            if prepared is None:
                reason = 'No compatible successful saved reference'
                results['skipped_queries'].append({'tag': query['tag'], 'reason': reason})
                print(f'[skip] Q{query["tag"]}: {reason}', flush=True)
                continue
            results['queries'].append(prepared)
            # Preparation only reads cached data. Save the assembled results at
            # completion (or on failure in finally), avoiding a growing JSON
            # rewrite after every cache hit.
            for policy, predicted in prepared['predicted_memory_bytes'].items():
                memory_limit(predicted, args.memory_overhead, args.minimum_memory)  # Validate before any replay.
        print(f'Replay selection: {len(results["queries"])} queries; '
              f'{len(results["skipped_queries"])} skipped', flush=True)
        if not results['queries']:
            raise ValueError(f'No queries have compatible successful saved references for hostname {host!r}. '
                             f'Expected references in {output / "reference"}. '
                             'Collect references with --references-only first.')
        results['settings']['preparation_time_s'] = time.perf_counter() - started
        if budgets_only:
            results['status'] = 'budgets_ready'
            print(f'Budgets prepared without query execution: {destination}', flush=True)
            return destination
        sudo_password = get_sudo_password()
        # Only replace this experiment's previous replay artifacts; retain references.
        for policy in ('estimated', 'actual', 'clipped'):
            directory = output / policy
            if directory.exists():
                shutil.rmtree(directory)
        results['status'] = 'running'
        checkpoint()
        for policy in args.policies:
            print(f'[{policy}] Cache policy: {cache_policy()} before each query; '
                  'direct spill I/O', flush=True)
            replay(policy, results, args, output, sudo_password=sudo_password)
            checkpoint()
            summary = results['summary'][policy]
            print(f'[{policy}] Complete: {summary["successful"]} successful; '
                  f'{summary["oom_queries"]} OOM; {spill_totals(summary)}', flush=True)
        results['status'] = ('completed_with_oom' if any(summary['oom_queries']
                             for summary in results['summary'].values()) else 'ok')
    except Exception as exc:
        results.update(status='failed', error=str(exc), error_type=type(exc).__name__)
        raise
    finally:
        sudo_password = None
        checkpoint()
    print(f'Experiment status: {results["status"]}; results: {output / "results.json"}', flush=True)
    return output / 'results.json'


def cli(argv=None, *, xbound_index=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config', type=Path, help='Experiment TOML config, e.g. experiments/spilling/configs/joblight_sf10.toml.')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--references-only', action='store_true',
                        help='Collect/retry reference profiles. Without this flag, replay saved references '
                             'only and skip queries without a compatible successful reference.')
    parser.add_argument('--mode', choices=('base', 'feather'),
                        help='Override TOML mode. Feather removes recorded heavy hitters in a reusable database.')
    parser.add_argument('--heavy-limit', type=int, help='Select feather metadata for this per-column heavy-key cap.')
    parser.add_argument('--feather', type=positive_count, metavar='H',
                        help='Use the prepared <database>_featherH::base database; keep references/results separate.')
    modes.add_argument('--budgets-only', action='store_true',
                       help='Calculate policy budgets from saved references and bounds; write budgets.json without replay.')
    modes.add_argument('--prepare-only', action='store_true',
                        help='Build/reuse the feather database and exit without collecting references or replaying.')
    try:
        options = parser.parse_args(argv)
        if options.heavy_limit is not None and options.heavy_limit <= 0:
            parser.error('--heavy-limit must be positive.')
        selection = {'feather': options.feather} if options.feather is not None else {}
        if xbound_index is not None:
            selection['xbound_index'] = xbound_index
        args = read_config(options.config, references_only=options.references_only or options.prepare_only,
                           mode=options.mode, **selection)
        args.heavy_limit = options.heavy_limit
        budget_options = {'budgets_only': True} if options.budgets_only else {}
        return main(args, host=reference_hostname(),
                    references_only=options.references_only, prepare_only=options.prepare_only, **budget_options)
    except (OSError, ValueError, TypeError, argparse.ArgumentTypeError, AssertionError) as exc:
        parser.exit(1, f'{exc}\n')


if __name__ == '__main__':
    cli()
