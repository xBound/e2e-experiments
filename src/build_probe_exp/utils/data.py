"""Match both join inputs to saved, query-scoped subexpression cardinalities."""

import json
from pathlib import Path
import warnings

from build_probe_exp.utils.plans import cardinality
from global_utils.actuals import attach_actuals, has_actual


def read_jsonl(path, *, workload=False):
    rows = []
    for number, line in enumerate(Path(path).read_text().splitlines(), 1):
        line = line.strip()
        if not line or line.startswith('//'):
            continue
        # Match the existing workload reader for pasted SQL outside JSONL records.
        if workload and not line.startswith('{'):
            warnings.warn(f'{path}:{number}: ignoring non-JSON workload text.', stacklevel=2)
            continue
        try:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError('Expected a JSON object.')
            rows.append(row)
        except ValueError as exc:
            raise ValueError(f'{path}:{number}: {exc}') from exc
    if not rows:
        raise ValueError(f'No records in {path}')
    return rows


class ExpressionIndex:
    def __init__(self, expressions, bounds, *, database=None, extra_actuals=(), allow_embedded=True, require_actuals=True):
        self.expressions, self.bounds = {}, {}
        by_tag = {}
        rows = read_jsonl(expressions)
        if database is not None or extra_actuals:
            rows = attach_actuals(rows, expressions, database=database, extra_paths=extra_actuals,
                                  allow_embedded=allow_embedded, required=require_actuals)
        for row in rows:
            tag = str(row['tag'])
            key = (tag.split('->')[0], frozenset(row['config']))
            if key in self.expressions or tag in by_tag:
                raise ValueError(f'Duplicate subexpression: {tag}')
            if require_actuals or row.get('act') is not None:
                cardinality(row.get('act'))
            self.expressions[key] = row
            by_tag[tag] = row
        for row in read_jsonl(bounds):
            tag = str(row['tag'])
            original = by_tag.get(tag)
            if (original is None or set(row['config']) != set(original['config'])
                    or row['sql'].strip() != original['sql'].strip()):
                raise ValueError(f'xBound record does not match subexpression SQL/config: {tag}')
            if tag in self.bounds:
                raise ValueError(f'Duplicate xBound record: {tag}')
            try:
                lower = cardinality(row['meta']['best']['val'])
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                raise ValueError(
                    f'{bounds}: invalid xBound lower bound for {tag}: {exc}. '
                    'Rerun xBound to generate meta.best.val for scans and joins.') from exc
            if has_actual(original) and lower > cardinality(original['act']) * (1 + 1e-9) + 1e-9:
                raise ValueError(f'xBound exceeds saved actual for {tag}: {lower} > {original["act"]}')
            self.bounds[tag] = lower

    def lookup(self, query_tag, aliases):
        row = self.expression(query_tag, aliases)
        tag = str(row['tag'])
        return (cardinality(row['act']) if has_actual(row) else None), self.bounds.get(tag, 0.0), tag

    def lookup_actual(self, query_tag, aliases):
        """DP needs exact integer counts, independently of bound coverage."""
        row = self.expression(query_tag, aliases)
        if not has_actual(row):
            raise ValueError(f'Missing actual for Q{query_tag}, aliases={sorted(aliases)}')
        tag = str(row['tag'])
        return row['act'], self.bounds.get(tag), tag

    def expression(self, query_tag, aliases):
        key = str(query_tag), frozenset(aliases)
        if key not in self.expressions:
            raise ValueError(f'Missing actual for Q{query_tag}, aliases={sorted(aliases)}')
        return self.expressions[key]
