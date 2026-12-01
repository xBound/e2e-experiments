"""Read aliases and equijoin equivalence classes for physical scan matching."""
from types import SimpleNamespace
import re
import sqlparse
from sqlparse.sql import Comparison, Where
from sqlparse.tokens import Keyword
from global_utils.cross_join import parse_query, relation_name, TABLE

COLUMN = r'("(?:[^"]|"")+"|[A-Za-z_]\w*)\s*\.\s*("(?:[^"]|"")+"|[A-Za-z_]\w*)'
EQUALITY = re.compile(r'\s*' + COLUMN + r'\s*=\s*' + COLUMN + r'\s*', re.I)

def unquote(name):
    return name[1:-1].replace('""', '"') if name.startswith('"') else name

def parse_sql_query_to_join_graph(sql, schema=None):
    tables = parse_query(sql, by_alias=True)[2]
    vertices = {alias: SimpleNamespace(relation_name=relation_name(TABLE.fullmatch(table)['relation']))
                for alias, table in tables.items()}
    parent = {}
    def root(key):
        parent.setdefault(key, key)
        if parent[key] != key:
            parent[key] = root(parent[key])
        return parent[key]
    def visit(group):
        # Equalities under OR are not globally true and supply no scan evidence.
        if any(t.match(Keyword, 'OR') for t in group.tokens):
            return
        for token in group.tokens:
            if isinstance(token, Comparison):
                match = EQUALITY.fullmatch(str(token))
                if match:
                    a, c, b, d = map(unquote, match.groups())
                    if a in vertices and b in vertices:
                        parent[root((a, c))] = root((b, d))
            elif token.is_group:
                visit(token)
    for token in sqlparse.parse(sql)[0].tokens:
        if isinstance(token, Where):
            visit(token)
    return SimpleNamespace(vertices=vertices, join_pool_map={key: root(key) for key in list(parent)})
