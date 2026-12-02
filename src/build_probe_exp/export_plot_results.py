"""Export portable measurements without requiring databases, SQL, or raw query results.

Backfill an existing run: python -m build_probe_exp.export_plot_results RESULTS_JSON
"""

import argparse
import json
from pathlib import Path


def plot_results(results, directory):
    # Also backfill native checkpoints produced before MSSQL normalization was restored.
    if results['settings'].get('engine') == 'mssql' and 'summary' not in results:
        from build_probe_exp.utils.mssql_results import normalize_results
        settings = results['settings']
        results = normalize_results(results, directory, threads=settings.get('threads'),
                                    version=settings.get('version'))
    settings_keys = (
        'threads', 'effective_threads', 'modes', 'prepared_modes', 'warmups',
        'repetitions', 'timing_enabled', 'memory_limit', 'duckdb_version',
        'hostname', 'database_name', 'dataset', 'scale', 'feather', 'xbound_args',
        'started_at', 'finished_at', 'cache_policy', 'measurement',
        'workload_sha256', 'subexpressions_sha256', 'xbound_estimates_sha256',
        'baseline_sources', 'measured_modes',
        'engine', 'postgres_version', 'mssql_version', 'work_mem', 'cache_states',
    )
    settings = {key: results['settings'][key] for key in settings_keys
                if key in results['settings']}
    # Paths describe provenance; portable results do not require these inputs.
    for key in ('workload', 'database', 'subexpressions', 'xbound_estimates'):
        value = results['settings'].get(key)
        settings[key] = Path(value).name if value else None
    queries = []
    for query in results['queries']:
        modes = {}
        for mode, entry in query['modes'].items():
            modes[mode] = {
                'flips': entry['flips'], 'decisions': entry['decisions'],
                'runs': [{key: run[key] for key in ('status', 'execution_time_s', 'repetition')
                          if key in run} for run in entry['runs']],
            }
            if 'warm_runs' in entry:
                modes[mode]['warm_runs'] = [
                    {key: run[key] for key in ('status', 'execution_time_s', 'repetition') if key in run}
                    for run in entry['warm_runs']]
            if 'plan_sha256' in entry:
                modes[mode]['plan_sha256'] = entry['plan_sha256']
            if 'optimization' in entry:
                modes[mode]['optimization'] = entry['optimization']
        exported_query = {'tag': query['tag'], 'modes': modes}
        if 'optimized_plan_sha256' in query:
            exported_query['optimized_plan_sha256'] = query['optimized_plan_sha256']
        queries.append(exported_query)
    exported = {key: results[key] for key in ('summary', 'status', 'selected_queries')}
    exported.update(plot_format_version=1, settings=settings, queries=queries)
    coverage = Path(directory) / 'bounds_coverage.json'
    if coverage.is_file():
        exported['coverage'] = json.loads(coverage.read_text())
    return exported


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path, help='Existing results.json to export.')
    args = parser.parse_args()
    destination = args.results.parent / 'plot_results.json'
    exported = plot_results(json.loads(args.results.read_text()), args.results.parent)
    temporary = destination.with_suffix('.json.tmp')
    temporary.write_text(json.dumps(exported, indent=2, allow_nan=False) + '\n')
    temporary.replace(destination)
    print(destination)


if __name__ == '__main__':
    main()
