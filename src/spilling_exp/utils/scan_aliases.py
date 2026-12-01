"""Recover scan aliases from table names and physical INNER equijoin evidence.

Only simple column names with unique origins are used as evidence. Enumerate
injective assignments for repeated tables, then accept a subtree only when all
consistent assignments give it the same alias set. Counts and scan order never
participate in matching. Unsupported expressions/lineage provide no evidence.
"""

from collections import defaultdict
from functools import lru_cache
import re


MAX_ALIAS_SEARCH_STATES = 20000
_IDENTIFIER = r'(?:"(?:[^"]|"")+"|[A-Za-z_]\w*)'
_EQUALITY = re.compile(rf'\s*({_IDENTIFIER})\s*=\s*({_IDENTIFIER})\s*')
_POSITIONAL_PROJECTION = re.compile(
    r'\s*(?:#\d+|__internal_(?:compress|decompress)_integral_[a-z0-9_]+'
    r'\(\s*#\d+\s*,\s*-?\d+\s*\))\s*', re.I)


def _table_name(raw):
    parts = re.findall(r'"(?:[^"]|"")*"|[^.]+', raw)
    return _unquote(parts[-1])


def _unquote(name):
    name = name.strip()
    return name[1:-1].replace('""', '"') if name.startswith('"') and name.endswith('"') else name


def _assignments(nodes, tables, graph, schema):
    by_table = defaultdict(list)
    for alias, vertex in graph.vertices.items():
        by_table[vertex.relation_name].append(alias)
    domains = {path: set(by_table[table]) for path, table in tables.items()}
    variables = {path for path in domains if len(domains[path]) > 1}
    fixed = {path: next(iter(aliases)) for path, aliases in domains.items() if len(aliases) == 1}
    if not variables:
        return [fixed], None, domains

    children = defaultdict(set)
    for path in nodes:
        parent, _, _ = path.rpartition('.')
        children[parent].add(path)

    @lru_cache(None)
    def origins(path, column):
        node = nodes.get(path)
        if node is None:
            return None
        if path in tables:
            if children[path] or node['operator'] not in {'SEQ_SCAN', 'TABLE_SCAN', 'INDEX_SCAN'}:
                return None
            return frozenset({path}) if column in schema['relations'].get(tables[path], {}) else frozenset()
        # Projections may rename columns. Without binding IDs they are a
        # lineage barrier, even if an output name resembles a base column.
        if node['operator'] == 'FILTER' and children[path] == {path + '.0'}:
            return origins(path + '.0', column)
        if node['operator'] == 'PROJECTION' and children[path] == {path + '.0'}:
            expressions = node.get('extra_info', {}).get('Projections', [])
            if isinstance(expressions, str):
                expressions = [expressions]
            # DuckDB's positional references and internal lossless integer codecs
            # retain column origins. Named expressions/aliases remain a barrier.
            if expressions and all(_POSITIONAL_PROJECTION.fullmatch(e) for e in expressions):
                return origins(path + '.0', column)
        if (node['operator'] == 'HASH_JOIN'
                and node.get('extra_info', {}).get('Join Type') == 'INNER'
                and children[path] == {path + '.0', path + '.1'}):
            left, right = origins(path + '.0', column), origins(path + '.1', column)
            return None if left is None or right is None else left | right
        return None

    constraints = []
    for path, node in nodes.items():
        info = node.get('extra_info', {})
        if (node['operator'] != 'HASH_JOIN' or info.get('Join Type') != 'INNER'
                or children[path] != {path + '.0', path + '.1'}):
            continue
        conditions = info.get('Conditions') or []
        if isinstance(conditions, str):
            conditions = conditions.splitlines()
        if not isinstance(conditions, list):
            continue
        for condition in conditions:
            if not isinstance(condition, str):
                continue
            match = _EQUALITY.fullmatch(condition)
            if match is None:
                continue
            left_col, right_col = map(_unquote, match.groups())
            left, right = origins(path + '.0', left_col), origins(path + '.1', right_col)
            # An unqualified name with several possible origins supplies no
            # binding evidence. DuckDB prints left-input = right-input here.
            if left is None or right is None or len(left) != 1 or len(right) != 1:
                continue
            left, right = next(iter(left)), next(iter(right))
            if not ({left, right} & variables):
                continue
            allowed = {(a, b) for a in domains[left] for b in domains[right]
                       if a != b and (pool := graph.join_pool_map.get((a, left_col))) is not None
                       and pool == graph.join_pool_map.get((b, right_col))}
            constraints.append((left, right, allowed))

    neighbors = defaultdict(list)
    for constraint in constraints:
        for path in constraint[:2]:
            neighbors[path].append(constraint)
    order = sorted(variables, key=lambda path: (len(domains[path]), -len(neighbors[path]), path))
    solutions, assignment, used = [], dict(fixed), set()
    states = 0

    def search(index):
        nonlocal states
        states += 1
        if states > MAX_ALIAS_SEARCH_STATES:
            raise OverflowError
        if index == len(order):
            solutions.append(dict(assignment))
            return
        path = order[index]
        for alias in sorted(domains[path] - used):
            assignment[path] = alias
            if all((assignment[left], assignment[right]) in allowed
                   for left, right, allowed in neighbors[path]
                   if left in assignment and right in assignment):
                used.add(alias)
                search(index + 1)
                used.remove(alias)
            del assignment[path]

    try:
        search(0)
    except OverflowError:
        return [], 'Scan alias search limit exceeded; no self-join mapping inferred', domains
    issue = None if solutions else 'No consistent injective scan alias assignment'
    return solutions, issue, domains


def subtree_aliases(plans, graph, schema):
    """Map every saved subtree to relations, a proven alias set, and diagnostics."""
    nodes = {node['path']: node for node in plans}
    tables = {node['path']: _table_name(node['extra_info']['Table']) for node in plans
              if 'Table' in node.get('extra_info', {})}
    solutions, assignment_issue, domains = _assignments(nodes, tables, graph, schema)
    result = {}
    for path in nodes:
        scans = [scan for scan in tables if scan == path or scan.startswith(path + '.')]
        relations = [tables[scan] for scan in scans]
        problems = []
        if not scans:
            problems.append('No relation scans in saved subtree')
        for scan in scans:
            if not domains[scan]:
                problems.append(f'Cannot identify scan alias for {tables[scan]}: []')
        ambiguous = any(len(domains[scan]) > 1 for scan in scans)
        if ambiguous and assignment_issue:
            problems.append(assignment_issue)
        assignments = solutions if ambiguous else [{}]
        possibilities = set()
        for solution in assignments:
            aliases = [solution[scan] if scan in solution else next(iter(domains[scan]))
                       for scan in scans if domains[scan]]
            if len(aliases) != len(set(aliases)):
                problems.append('Repeated relation scan; alias-set matching is unsafe')
            possibilities.add(frozenset(aliases))
        if len(possibilities) > 1:
            problems.append('Cannot identify scan alias set uniquely from saved join conditions')
        aliases = sorted(next(iter(possibilities))) if len(possibilities) == 1 else []
        result[path] = {'relations': relations, 'aliases': aliases,
                        'mapping_issue': '; '.join(dict.fromkeys(problems))}
    return result
