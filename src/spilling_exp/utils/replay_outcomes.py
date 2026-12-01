"""Offline OOM counts and paired spilling comparisons from completed replays."""

import math


def replay_outcomes(results, baseline='estimated'):
    """Keep baseline successes fixed; never substitute zero spill for a failed run."""
    if results.get('status') not in {'ok', 'completed_with_oom'}:
        raise ValueError('A completed replay is required, including recorded OOM outcomes.')
    policies = results['settings']['policies']
    queries = results['queries']
    if not queries or not policies or len(set(policies)) != len(policies) or baseline not in policies:
        raise ValueError('Expected nonempty queries and unique policies including the baseline.')
    tags = [str(query['tag']) for query in queries]
    if len(set(tags)) != len(tags):
        raise ValueError('Query tags must be unique.')
    rows, by_query = [], {}
    for query, tag in zip(queries, tags):
        by_query[tag] = {}
        for policy in policies:
            run = query.get('runs', {}).get(policy)
            if run is None:
                raise ValueError(f'Q{tag}: missing {policy} attempt; replay is incomplete.')
            status = run['status']
            if status == 'error' and run.get('error_type') == 'OutOfMemoryException':
                status = 'oom'
            spill = run.get('peak_temp_storage_bytes')
            if status == 'ok':
                if (type(spill) not in (int, float) or not math.isfinite(spill) or spill < 0):
                    raise ValueError(f'Q{tag} {policy}: successful run has invalid spill measurement.')
                if run.get('spilled') is not None and run['spilled'] != (spill > 0):
                    raise ValueError(f'Q{tag} {policy}: spill flag disagrees with measured footprint.')
            row = {
                'tag': tag, 'policy': policy, 'status': status,
                'memory_limit_bytes': run.get('memory_limit_bytes'),
                'predicted_memory_bytes': query.get('predicted_memory_bytes', {}).get(policy),
                'execution_time_s': run.get('execution_time_s'),
                # Failed attempts may have partial profiles, but these are not completed-query footprints.
                'peak_temp_storage_bytes': spill if status == 'ok' else None,
                'error_type': run.get('error_type'), 'error': run.get('error'),
            }
            rows.append(row)
            by_query[tag][policy] = row
    baseline_tags = [tag for tag in tags if by_query[tag][baseline]['status'] == 'ok']
    common_tags = [tag for tag in baseline_tags
                   if all(by_query[tag][policy]['status'] == 'ok' for policy in policies)]
    baseline_set, common_set = set(baseline_tags), set(common_tags)
    for row in rows:
        row.update(baseline_success=row['tag'] in baseline_set,
                   common_success=row['tag'] in common_set)

    def summarize(selected, policy):
        runs = [by_query[tag][policy] for tag in selected]
        ok = [run for run in runs if run['status'] == 'ok']
        return {
            'policy': policy, 'queries': len(runs), 'successful': len(ok),
            'oom': sum(run['status'] == 'oom' for run in runs),
            'other_failed': sum(run['status'] not in {'ok', 'oom'} for run in runs),
            'spilling': sum(run['peak_temp_storage_bytes'] > 0 for run in ok),
            'non_spilling': sum(run['peak_temp_storage_bytes'] == 0 for run in ok),
            # No common successes means an unavailable measurement, rather than zero spilling.
            'sum_peak_spill_bytes': (sum(run['peak_temp_storage_bytes'] for run in ok)
                                     if ok else None),
            'oom_tags': [run['tag'] for run in runs if run['status'] == 'oom'],
        }

    return {
        'baseline': baseline, 'policies': policies, 'total_queries': len(tags),
        'baseline_success_tags': baseline_tags, 'common_success_tags': common_tags,
        'excluded_from_common': [
            {'tag': tag, 'outcomes': {policy: by_query[tag][policy]['status'] for policy in policies}}
            for tag in baseline_tags if tag not in common_set],
        'all_queries': [summarize(tags, policy) for policy in policies],
        'baseline_cohort': [summarize(baseline_tags, policy) for policy in policies],
        'common_cohort': [summarize(common_tags, policy) for policy in policies],
        'runs': rows,
    }
