"""Normalize SQL Server checkpoints to the shared build/probe result schema."""
from copy import deepcopy
import json
from pathlib import Path
import re

from build_probe_exp.run import summarize as summarize_results
from build_probe_exp.utils.baselines import fingerprint


def normalize_results(result, directory, *, engine='mssql', threads=1, scale=None, version=None):
    """Adapt PostgreSQL and T-SQL (mssql/dw) checkpoints to the shared experiment schema."""
    if 'summary' in result and 'selected_queries' in result:
        return deepcopy(result)
    settings = deepcopy(result['settings'])
    if scale is None:
        match = re.search(r'-sf(\d+)$', settings.get('database_name', ''))
        scale = f'sf{match[1]}' if match else 'sf1'
    modes = settings['modes']
    settings.update(engine=engine, threads=threads, effective_threads=threads, prepared_modes=modes,
                    timing_enabled=settings.get('timing_enabled', result['status'] not in ('prepared', 'audit_complete')),
                    database_name=settings.get('database_name', settings.get('database')), dataset='stock',
                    scale=scale, feather=None,
                    measurement=settings.get('measurement',
                                             'median of complete round sums; execute + fetchall; warmups excluded'))
    for key in ('server', 'server_settings', 'audit', 'bound_violations', 'actuals_cache',
                'hint_extension', 'input_sha256', 'bounds_sha256', 'error'):
        if key in result:
            settings[key] = deepcopy(result[key])
    if engine == 'postgres':
        server = result.get('server', [''])[0]
        match = re.search(r'PostgreSQL ([\d.]+)', server)
        if match:
            settings['postgres_version'] = match[1]
    elif version:
        settings[f'{engine}_version'] = version
    exported = dict(settings=settings, queries=[],
                    selected_queries=result.get('selected_queries', len(result['queries'])),
                    status={'failed': 'error', 'timing': 'running', 'complete_with_timeouts': 'incomplete',
                            'audit_complete': 'prepared', 'validated': 'prepared'}.get(result['status'],
                                                                                       result['status']))
    for query in result['queries']:
        tag = str(query['tag'])
        row = dict(tag=tag, original_sql=query.get('sql'), expected_actual=query.get('expected_actual'), modes={})
        plan_dir = Path(directory) / 'plans' / ('query_' + tag)
        optimized = plan_dir / 'optimized_plan.json'
        if query.get('optimized_plan_sha256'):
            row['optimized_plan_sha256'] = query['optimized_plan_sha256']
        elif optimized.is_file():
            row['optimized_plan_sha256'] = fingerprint(json.loads(optimized.read_text()))
        for mode, entry in query.get('modes', {}).items():
            runs = deepcopy(entry.get('runs', [dict(status='ok', execution_time_s=ms / 1000,
                         repetition=i) for i, ms in enumerate(entry.get('times_ms', []))]))
            if 'runs' not in entry and entry.get('status') == 'timeout':
                runs.append(dict(status='timeout', repetition=len(runs)))
            converted = dict(sql=entry.get('sql'), flips=entry['flips'],
                             decisions=deepcopy(entry.get('decisions', [])),
                             runs=runs, warmups=deepcopy(entry.get('warmups', [])),
                             verified=entry.get('verified', False))
            for decision in converted['decisions']:
                for side in ('original_probe', 'original_build'):
                    if side in decision:
                        decision[side].setdefault('proven_empty', False)
            replay = plan_dir / f'{mode}_plan.json'
            if entry.get('plan_sha256'):
                converted['plan_sha256'] = entry['plan_sha256']
            elif replay.is_file():
                converted.update(verified=True, plan_sha256=fingerprint(json.loads(replay.read_text())))
            # T-SQL extras: replay checks, the executed-plan (memory/spill) validation run and timing attribution.
            for key in ('verification', 'executed', 'timing_unit', 'cold_runs', 'superseded_warmups',
                        'censored_by_gate', 'timing_skipped'):
                if key in entry:
                    converted[key] = deepcopy(entry[key])
            row['modes'][mode] = converted
        if query.get('decision_categories'):
            row['decision_categories'] = deepcopy(query['decision_categories'])
        exported['queries'].append(row)
    exported['summary'] = summarize_results(exported)
    if 'timing_selection' in result:
        exported['timing_selection'] = deepcopy(result['timing_selection'])
    if 'timing_report' in result:
        exported['timing_report'] = deepcopy(result['timing_report'])
    return exported
