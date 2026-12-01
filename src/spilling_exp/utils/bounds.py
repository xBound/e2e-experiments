"""Match physical subplans to benchmark tags and clip estimates from below."""

import json
import math
from pathlib import Path
import re

from global_utils.global_paths import GlobalPaths
from spilling_exp.utils.scan_aliases import _table_name


def read_jsonl(path):
    """Fail on malformed input instead of silently skipping bounds."""
    rows = []
    with Path(path).open(encoding='utf-8') as source:
        for number, line in enumerate(source, 1):
            if not line.strip() or line.lstrip().startswith('//'):
                continue
            try:
                row = json.loads(line)
                if not isinstance(row, dict):
                    raise ValueError('Expected a JSON object.')
                rows.append(row)
            except ValueError as exc:
                raise ValueError(f'{path}:{number}: {exc}') from exc
    if not rows:
        raise ValueError(f'{path}: no JSONL records found.')
    return rows


def load_bounds(benchmark, estimates_path, *, host=None):
    """Load xBound estimates for scans and joins; workload actuals are not bounds."""
    expressions_path = GlobalPaths.WORKLOADS_DIR / benchmark / f'{benchmark}-subexpressions.jsonl'
    expressions = read_jsonl(expressions_path)
    tags = {(str(row['tag']).split('->')[0], frozenset(row['config'])): str(row['tag'])
            for row in expressions}
    expression_aliases = {str(row['tag']): set(row['config']) for row in expressions}
    bounds = {}
    for row in read_jsonl(estimates_path):
        try:
            tag = str(row['tag'])
            assert set(row['config']) == expression_aliases[tag], f'Alias mismatch for xBound tag {tag}'
            bounds[tag] = float(row['meta']['best']['val'])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                f'{estimates_path}: invalid bound record {row.get("tag")!r}: {exc}. '
                'Rerun xBound to generate meta.best.val for scans and joins.') from exc
    if any(not math.isfinite(value) or value < 0 for value in bounds.values()):
        raise ValueError('xBound lower bounds must be finite and nonnegative.')
    aliases = json.loads((Path(__file__).parent / 'alias_mapping' / f'{benchmark}.json').read_text())
    return tags, bounds, aliases


def clip_estimates(query, plans, tags, bounds, alias_mapping):
    """Return annotated copies; cached references and DuckDB estimates stay intact."""
    relations = {}
    for alias in query['config']:
        relations.setdefault(alias_mapping[alias], []).append(alias)
    inputs = {}
    result = [dict(node) for node in plans]
    for node in reversed(result):
        path, info = node['path'], node['extra_info']
        aliases = inputs.pop(path, set())
        if 'Table' in info:
            candidates = relations.get(_table_name(info['Table']), [])
            if len(candidates) != 1:
                raise ValueError(f"Cannot identify scan alias for {info['Table']}: {candidates}")
            aliases = {candidates[0]}
        # Aggregates do not have the cardinality of the underlying subexpression.
        if node['operator'] not in {'SEQ_SCAN', 'TABLE_SCAN', 'INDEX_SCAN', 'HASH_JOIN',
                                    'FILTER', 'PROJECTION'}:
            aliases = set()
        inputs.setdefault(path.rpartition('.')[0], set()).update(aliases)
        tag = tags.get((str(query['tag']), frozenset(aliases)))
        lower = bounds.get(tag, 0.0)
        estimated = node['estimated_rows']
        node.update(subexpression_tag=tag, lower_bound_rows=lower,
                    clipped_rows=max(estimated, lower) if estimated is not None else None)
    return result
