"""Print a workload query with DuckDB's optimized join tree fixed by CROSS JOINs.


Supports comma-separated base tables with unique table names (no self joins).
Only EXPLAIN is executed; the database is opened read-only.
"""

from collections import Counter
import json
from pathlib import Path
import re

import duckdb
import sqlparse
from sqlparse.sql import Identifier, IdentifierList
from sqlparse.tokens import Keyword

ROOT = Path(__file__).resolve().parents[2]
DISABLED = 'join_order,build_side_probe_side'
IDENTIFIER = r'(?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z_0-9$]*)'
TABLE = re.compile(
    rf'(?P<relation>{IDENTIFIER}(?:\s*\.\s*{IDENTIFIER}){{0,2}})'
    rf'(?:\s+(?:AS\s+)?{IDENTIFIER})?', re.I)


def relation_name(qualified):
    name = re.findall(IDENTIFIER, qualified)[-1]
    return (name[1:-1].replace('""', '"') if name.startswith('"') else name).casefold()


def workload_path(name):
    path = Path(name).expanduser()
    if path.is_file():
        return path
    if len(path.parts) != 1:
        raise FileNotFoundError(path)
    stem = path.stem
    if '-' not in stem:
        stem += '-queries'
    return ROOT / 'workloads' / stem.split('-')[0] / f'{stem}.jsonl'


def read_query(workload, tag):
    matches = []
    with workload_path(workload).open() as source:
        for line in source:
            if line.strip():
                row = json.loads(line)
                if str(row['tag']) == str(tag):
                    matches.append(row)
    if len(matches) != 1:
        raise ValueError(f'Expected one query with tag {tag!r}; found {len(matches)}.')
    return matches[0]['sql']


def parse_query(sql, *, by_alias=False):
    statements = sqlparse.parse(sql)
    if len(statements) != 1 or statements[0].get_type() != 'SELECT':
        raise ValueError('Expected one SELECT statement.')
    statement = statements[0]
    tokens = statement.tokens
    if any(t.ttype is Keyword.CTE for t in tokens):
        raise ValueError('CTEs are not supported.')
    start = next((i for i, t in enumerate(tokens) if t.match(Keyword, 'FROM')), None)
    if start is None:
        raise ValueError('Expected a FROM clause.')
    end = start + 1
    while end < len(tokens) and tokens[end].is_whitespace:
        end += 1
    tables = tokens[end]
    identifiers = list(tables.get_identifiers()) if isinstance(tables, IdentifierList) else [tables]
    by_table = {}
    for identifier in identifiers:
        match = TABLE.fullmatch(str(identifier))
        if not isinstance(identifier, Identifier) or not match:
            raise ValueError('Expected comma-separated base tables, optionally with aliases.')
        name = relation_name(match['relation'])
        if by_alias:
            name = identifier.get_alias() or name
        if name in by_table:
            raise ValueError(f'Self joins or repeated table names/aliases are not supported: {name}.')
        by_table[name] = str(identifier)
    suffix = tokens[end + 1:]
    # These require more than replacing the top-level FROM clause.
    selects = sum(t.ttype in Keyword.DML and t.normalized == 'SELECT'
                  for t in statement.flatten())
    joins_or_sets = any(t.ttype in Keyword and (
        'JOIN' in t.normalized or t.normalized.startswith(('UNION', 'INTERSECT', 'EXCEPT')))
        for t in suffix)
    if selects != 1 or joins_or_sets:
        raise ValueError('Explicit joins, set operations and subqueries are not supported.')
    prefix = ''.join(str(t) for t in tokens[:start + 1])
    suffix = ''.join(str(t) for t in suffix).strip().rstrip(';')
    return prefix, suffix, by_table


def join_tree(plan, tables, *, scan_aliases=None):
    if len(plan) != 1:
        raise ValueError('Expected one physical plan root.')
    seen = []

    def visit(node, path):
        children = node.get('children', [])
        name = node['name'].strip()
        info = node.get('extra_info', {})
        if name in ('SEQ_SCAN', 'COLUMN_DATA_SCAN') and not children and 'Table' in info:
            table = relation_name(info['Table'])
            if scan_aliases is not None:
                table = scan_aliases[path]
            if table not in tables:
                raise ValueError(f'Cannot map plan scan {info["Table"]!r} to a query table.')
            seen.append(table)
            return table
        if len(children) == 1 and name in (
                'UNGROUPED_AGGREGATE', 'HASH_GROUP_BY', 'PERFECT_HASH_GROUP_BY',
                'PROJECTION', 'FILTER', 'ORDER_BY', 'TOP_N', 'LIMIT', 'STREAMING_LIMIT'):
            return visit(children[0], path + '.0')
        if len(children) == 2 and (name == 'CROSS_PRODUCT' or (
                name in ('HASH_JOIN', 'NESTED_LOOP_JOIN', 'PIECEWISE_MERGE_JOIN', 'BLOCKWISE_NL_JOIN')
                and info.get('Join Type') == 'INNER')):
            return visit(children[0], path + '.0'), visit(children[1], path + '.1')
        raise ValueError(f'Unsupported physical operator: {name} ({info.get("Join Type", "")}).')

    tree = visit(plan[0], '0')
    if Counter(seen) != Counter(tables.keys()):
        raise ValueError('Plan scans do not match the query tables exactly.')
    return tree


def explain(connection, sql):
    return json.loads(connection.execute('EXPLAIN (FORMAT JSON) ' + sql).fetchone()[1])


def rewrite(connection, sql):
    prefix, suffix, tables = parse_query(sql)
    tree = join_tree(explain(connection, sql), tables)

    def render(node):
        if isinstance(node, str):
            return tables[node]
        return f'({render(node[0])} CROSS JOIN {render(node[1])})'

    rewritten = f'{prefix} {render(tree)} {suffix}'.strip() + ';'
    previous = connection.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    disabled = ','.join(dict.fromkeys(filter(None, (previous + ',' + DISABLED).split(','))))
    try:
        connection.execute('SET disabled_optimizers = ?', [disabled])
        if join_tree(explain(connection, rewritten), tables) != tree:
            raise ValueError('Rewritten SQL did not reproduce the optimized join tree.')
    finally:
        connection.execute('SET disabled_optimizers = ?', [previous])
    return rewritten
