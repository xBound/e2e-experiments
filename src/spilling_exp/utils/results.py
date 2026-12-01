"""Atomic result checkpoints and reference profiling for the spilling experiment."""

import json
from pathlib import Path
import shutil
from urllib.parse import quote

from spilling_exp.utils.execution import execute_query
from spilling_exp.utils.worker import execute_in_process
from spilling_exp.utils.model import build_pipelines


def save_results(path, results):
    temporary = path.with_suffix('.json.tmp')
    temporary.write_text(json.dumps(results, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def save_reference_cache(path, cache):
    """Retain full diagnostics locally and export a portable reference cache."""
    save_results(path, cache)
    compact = {'queries': [
        {**entry, 'reference': {key: value for key, value in entry['reference'].items()
                               if key != 'hash_memory'}}
        for entry in cache['queries']
    ]}
    save_results(path.with_name('plot_references.json'), compact)


def reference_cache_miss_reason(entry, settings, *, compatible_native_hashes=()):
    reference = entry['reference']
    if reference['status'] != 'ok':
        return f"cached status is {reference['status']}"
    if not Path(reference['profile_path']).is_file():
        return f"profile is missing: {reference['profile_path']}"
    # Timing/logging diagnostics do not change the saved plan or model inputs.
    ignored = {'timeout_s', 'spill_limit_bytes', 'capture_hash_memory'}
    cached_settings = {key: value for key, value in entry['settings'].items() if key not in ignored}
    current_settings = {key: value for key, value in settings.items() if key not in ignored}
    if cached_settings.get('duckdb_native_sha256') in compatible_native_hashes:
        cached_settings['duckdb_native_sha256'] = current_settings.get('duckdb_native_sha256')
    changed = sorted(key for key in cached_settings.keys() | current_settings.keys()
                     if key not in cached_settings or key not in current_settings
                     or cached_settings[key] != current_settings[key])
    return f"settings changed: {', '.join(changed)}" if changed else None


def reusable_reference(entry, settings, *, compatible_native_hashes=()):
    return reference_cache_miss_reason(entry, settings, compatible_native_hashes=compatible_native_hashes) is None


def load_reference_cache(output, settings, *, persist=True, compatible_native_hashes=()):
    path = output / 'reference/references.json'
    # Recover compact references when the full cache is absent or incomplete.
    # Prefer compatible full entries, which also retain allocation logs.
    compatible, sources, misses = {}, {}, {}
    for source in (path.with_name('plot_references.json'), path):
        if not source.is_file():
            continue
        for entry in json.loads(source.read_text())['queries']:
            sql = entry['sql']
            reason = reference_cache_miss_reason(entry, settings, compatible_native_hashes=compatible_native_hashes)
            if reason is None:
                compatible[sql], sources[sql] = entry, source
                misses.pop(sql, None)
            elif sql not in compatible:
                misses[sql] = (entry['tag'], reason)
    for tag, reason in misses.values():
        print(f'[reference] {tag}: cache miss: {reason}', flush=True)
    restored = sum(source != path for source in sources.values())
    if restored:
        print(f'[reference cache] restored {restored} entries from plot_references.json', flush=True)
    if not compatible:
        print(f'[warning] No compatible successful saved references for hostname '
              f'{settings.get("hostname", "unknown")!r}. Expected references in {path.parent}. '
              'Run with --references-only '
              'to collect references on this host.', flush=True)
    cache = {'queries': list(compatible.values())}
    if persist:
        save_reference_cache(path, cache)
    return cache


def cached_reference(query, cache, settings, *, compatible_native_hashes=()):
    """Return a reusable reference, or None; never execute or change the cache."""
    for entry in reversed(cache['queries']):
        if entry['sql'] == query['sql'] and reusable_reference(
                entry, settings, compatible_native_hashes=compatible_native_hashes):
            native = entry['settings'].get('duckdb_native_sha256')
            provenance = ({'reference_native_sha256': native}
                          if native != settings.get('duckdb_native_sha256') else {})
            suffix = f' (compatible build {native[:12]})' if provenance else ''
            print(f"[reference] {query['tag']}: reused{suffix}", flush=True)
            return {**entry['reference'], 'subplans': entry['subplans'],
                    'pipelines': build_pipelines(entry['subplans']), 'reused': True, **provenance}
    return None


def reference_query(query, args, output, cache, settings):
    reference = cached_reference(query, cache, settings)
    if reference is not None:
        return reference
    print(f"[reference] {query['tag']}: profiling", flush=True)
    directory = output / 'reference' / f'query_{quote(str(query["tag"]), safe="")}'
    cache['queries'] = [entry for entry in cache['queries']
                        if entry.get('tag') != query['tag']
                        and not Path(entry['reference']['profile_path']).is_relative_to(directory)]
    save_reference_cache(output / 'reference/references.json', cache)
    if directory.exists():
        shutil.rmtree(directory)
    if getattr(args, 'spill_direct_io', False):
        reference = execute_in_process(query, str(args.database), args.reference_memory, args.threads,
                                       str(directory), args.timeout, args.disabled_optimizers,
                                       capture_hash_memory=args.capture_hash_memory, capture_result_hash=True,
                                       spill_direct_io=True)
    else:
        reference = execute_query(query, str(args.database), args.reference_memory, args.threads,
                                  str(directory), args.timeout, args.disabled_optimizers,
                                  capture_hash_memory=args.capture_hash_memory)
    plans, pipelines = reference.pop('subplans', []), reference.pop('pipelines', [])
    reference.pop('started_at', None)
    reference.pop('finished_at', None)
    cache['queries'].append({'tag': query['tag'], 'sql': query['sql'], 'settings': settings,
                             'reference': reference, 'subplans': plans})
    save_reference_cache(output / 'reference/references.json', cache)
    return {**reference, 'subplans': plans, 'pipelines': pipelines, 'reused': False}
