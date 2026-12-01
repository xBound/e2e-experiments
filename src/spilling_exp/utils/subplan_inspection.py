"""Offline relation-set matching between physical subplans and workload SQL."""

from collections import defaultdict
import json
from pathlib import Path

from global_utils.sql_aliases import parse_sql_query_to_join_graph
from spilling_exp.utils.scan_aliases import subtree_aliases


def physical_subplans(entry, schema, build_sides=False):
    """List join/scan subtrees or build roots with proven query-scoped alias sets."""
    graph = parse_sql_query_to_join_graph(entry['sql'], schema)
    rows = []
    nodes = entry.get('subplans', [])
    mappings = subtree_aliases(nodes, graph, schema)
    for node in nodes:
        if build_sides:
            if not node.get('is_hash_build', False):
                continue
        elif node['operator'] != 'HASH_JOIN' and 'Table' not in node.get('extra_info', {}):
            continue
        path = node['path']
        rows.append({
            'query': str(entry['tag']), 'path': path, 'operator': node['operator'],
            'is_hash_build_input': node.get('is_hash_build', False),
            **mappings[path],
            'estimated_rows': node.get('estimated_rows'),
            'actual_rows': (node.get('actual_rows')
                            if entry.get('reference', {}).get('status') == 'ok' else None),
        })
    return rows


def index_subexpressions(path, needed_keys):
    """Stream JSONL and retain only requested (query tag, alias set) records."""
    index = defaultdict(list)
    with Path(path).open(encoding='utf-8') as source:
        for number, line in enumerate(source, 1):
            if not line.strip() or line.lstrip().startswith('//'):
                continue
            try:
                row = json.loads(line)
                key = (str(row['tag']).split('->')[0], frozenset(row['config']))
                if key in needed_keys:
                    index[key].append(row)
            except (ValueError, KeyError, TypeError) as exc:
                raise ValueError(f'{path}:{number}: invalid subexpression: {exc}') from exc
    return dict(index)


def match_subplans(rows, index):
    """Match only within the original query; keep unmatched and ambiguous rows."""
    result = []
    for row in rows:
        candidates = index.get((row['query'], frozenset(row['aliases'])), [])
        if row['mapping_issue']:
            status, matches = row['mapping_issue'], []
        elif len(candidates) > 1:
            status, matches = 'Ambiguous: multiple workload subexpressions', []
        elif candidates:
            status, matches = 'Matched query + alias set', candidates
        else:
            status, matches = 'No workload subexpression for this alias set', []
        result.append({**row, 'match': status, 'matches': matches,
                       'subexpression_tag': ', '.join(str(m['tag']) for m in matches)})
    return result


def selected_subplans(rows, include_scans=False, build_sides=False):
    """Select joins or multi-table build inputs, optionally including single tables."""
    return [row for row in rows
            if (not build_sides or row['is_hash_build_input'])
            and (include_scans or row['operator'] == 'HASH_JOIN'
                 or (build_sides and len(row['relations']) > 1))]


def subplan_workload(plans_by_query, index, include_scans=False, build_sides=False):
    """Return unique workload records with physical estimates and unmatched diagnostics."""
    expressions, unmatched = {}, []
    for rows in plans_by_query.values():
        for row in match_subplans(selected_subplans(rows, include_scans, build_sides), index):
            if not row['matches']:
                unmatched.append({key: row[key] for key in
                                  ('query', 'path', 'relations', 'aliases', 'match')})
            for expression in row['matches']:
                tag = str(expression['tag'])
                record = {**expression, 'duckdb-est': row['estimated_rows']}
                record.pop('act', None)
                if tag in expressions and expressions[tag] != record:
                    raise ValueError(f'Conflicting workload records for subexpression {tag}')
                expressions[tag] = record
    return list(expressions.values()), unmatched
