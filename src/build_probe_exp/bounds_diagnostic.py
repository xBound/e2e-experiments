"""Compact bounds diagnostic available before expensive join actuals are computed."""

import json
from collections import defaultdict

from build_probe_exp.utils.data import read_jsonl
from build_probe_exp.utils.plans import cardinality
from global_utils.actuals import has_actual, query_key


def diagnostic_rows(records, bounds, sides):
    inputs = {str(row['tag']): row for row in records}
    estimates = {}
    for row in bounds:
        original = inputs.get(str(row['tag']))
        if original is None or query_key(original) != query_key(row):
            raise ValueError(f'Bounds do not match extracted input: {row["tag"]}')
        estimates[str(row['tag'])] = row
    rows = []
    for side in sides:
        tag = side.get('tag')
        if tag is None:  # Proven-empty plan branches need no estimation.
            continue
        original = inputs[str(tag)]
        bound = estimates.get(str(tag))
        lower = None
        if bound is not None:
            value = bound.get('meta', {}).get('best', {}).get('val')
            if value is not None:
                lower = cardinality(value)
        estimate = cardinality(side['estimated_rows'])
        actual = cardinality(original['act']) if has_actual(original) else None
        clipped = max(estimate, lower) if lower is not None else None
        rows.append(dict(tag=str(tag), query=side['query'], join_path=side.get('join_path'),
                         side=side.get('side'), joins=len(original['config']) - 1,
                         estimated_rows=estimate, lower_bound_rows=lower, actual_rows=actual,
                         clipping_factor=max(clipped, 1) / max(estimate, 1) if clipped is not None else None))
    return rows


def flip_summary(rows, sides):
    """Apply the replay orientation rule to paired original plan inputs."""
    values = {(r['query'], r['join_path'], r['side']): r for r in rows}
    joins = defaultdict(dict)
    for side in sides:
        if 'join_path' not in side or 'side' not in side:
            continue
        key = side['query'], side['join_path']
        row = values.get((*key, side['side']))
        if side.get('tag') is None:
            count = 0.0 if side.get('known_rows') == 0 else None
        else:
            count = (max(row['estimated_rows'], row['lower_bound_rows'])
                     if row and row['lower_bound_rows'] is not None else None)
        joins[key][side['side']] = dict(rows=count, aliases=side['aliases'])
    decisions = []
    for (query, path), inputs in sorted(joins.items()):
        probe, build = inputs.get('probe'), inputs.get('build')
        complete = (probe is not None and build is not None and
                    probe['rows'] is not None and build['rows'] is not None)
        decisions.append(dict(query=query, join_path=path,
                              joins=len(probe['aliases']) + len(build['aliases']) - 1
                              if probe and build else None,
                              flipped=build['rows'] > probe['rows'] if complete else None))
    checked = [d for d in decisions if d['flipped'] is not None]
    by_count = {}
    for count in sorted({d['joins'] for d in decisions if d['joins'] is not None}):
        group = [d for d in decisions if d['joins'] == count]
        by_count[str(count)] = dict(total=len(group), checked=sum(d['flipped'] is not None for d in group),
                                    flips=sum(d['flipped'] is True for d in group))
    return dict(total=len(decisions), checked=len(checked),
                flips=sum(d['flipped'] for d in checked),
                queries_with_flips=len({d['query'] for d in checked if d['flipped']}),
                by_join_count=by_count, decisions=decisions)


def write_diagnostic(config, records):
    from build_probe_exp.prepare import input_path
    manifest = json.loads(input_path(config).with_suffix('.manifest.json').read_text())
    rows = diagnostic_rows(records, read_jsonl(config['xbound_estimates']), manifest['sides'])
    flips = flip_summary(rows, manifest['sides'])
    output = config['output']
    (output / 'bounds_flips.json').write_text(json.dumps(flips, indent=2) + '\n')
    (output / 'bounds_diagnostic.json').write_text(json.dumps(rows, indent=2, allow_nan=False) + '\n')
    groups = defaultdict(list)
    for row in rows:
        groups[row['joins']].append(row)
    print(f'Clipped flips vs estimated: {flips["flips"]}/{flips["checked"]} checked hash joins; '
          f'{flips["queries_with_flips"]} queries; {flips["total"] - flips["checked"]} unchecked', flush=True)
    for joins, entries in sorted(groups.items()):
        known = sum(r['actual_rows'] is not None for r in entries)
        lifted = sum(r['lower_bound_rows'] is not None and r['lower_bound_rows'] > r['estimated_rows'] for r in entries)
        bounded = sum(r['lower_bound_rows'] is not None for r in entries)
        print(f'  {joins} joins: {lifted}/{bounded} bounded sides raised; '
              f'actuals {known}/{len(entries)} sides', flush=True)
    return rows
