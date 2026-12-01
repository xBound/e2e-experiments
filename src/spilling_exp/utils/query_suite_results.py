"""Portable query-suite measurements without worker files or a database."""


def plot_results(manifest):
    """Keep raw trials and summaries, omitting SQL, plans and machine-local paths."""
    return {
        **{key: manifest[key] for key in (
            'status', 'hostname', 'spill_direct_io', 'trial_order', 'cache_policy',
            'worker_isolation', 'memory_policy', 'oom_retry_policy', 'summary', 'workload_trials',
            'workload_summary', 'reused_trials', 'executed_trials') if key in manifest},
        'cases': [
            {**{key: case[key] for key in ('repeats', 'timeout', 'selection', 'description',
                                          'source_sha256') if key in case},
             'query': {key: case['query'][key] for key in ('tag', 'budgets')}}
            for case in manifest['cases']
        ],
        'trials': [{key: value for key, value in row.items()
                    if key not in ('directory', 'result_sha256')}
                   for row in manifest['trials']],
    }
