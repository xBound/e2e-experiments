"""Prepare fixed-tree orientations or an optimal connected INNER join tree."""

from dataclasses import dataclass
from collections import Counter, defaultdict
import math

from global_utils.cross_join import (TABLE, join_tree as base_join_tree,
                                     parse_query as base_parse_query, relation_name)

MODES = ('estimated', 'actual', 'clipped', 'optimal')


def cardinality(value):
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f'Invalid cardinality: {value!r}')
    return number


@dataclass
class Node:
    path: str
    aliases: frozenset
    estimated_rows: float
    table: str | None = None
    left: 'Node | None' = None
    right: 'Node | None' = None
    proven_empty: bool = False


def parse_query(sql):
    return base_parse_query(sql, by_alias=True)


def scan_plan(plan, tables):
    """Recover a single erased scan only when its identity is unambiguous.

    EMPTY_RESULT carries no table metadata. Keep the saved physical plan intact;
    this view lets extraction and replay validation treat its missing scan as zero.
    Never guess identities for multiple erased scans or a collapsed join subtree.
    """
    from spilling_exp.utils.model import subplans

    nodes = subplans(plan)
    empty = [node for node in nodes if node['operator'] == 'EMPTY_RESULT']
    if not empty:
        return plan
    expected = [relation_name(TABLE.fullmatch(reference)['relation'])
                for reference in tables.values()]
    present = [relation_name(node['extra_info']['Table']) for node in nodes
               if 'Table' in node['extra_info']]
    missing = Counter(expected) - Counter(present)
    if len(empty) != 1 or sum(missing.values()) != 1:
        raise ValueError('Cannot identify EMPTY_RESULT inputs unambiguously: '
                         f'{len(empty)} empty branches, {sum(missing.values())} missing scans.')
    table = next(iter(missing))
    if expected.count(table) != 1:
        raise ValueError(f'Cannot identify EMPTY_RESULT alias for repeated table {table}.')
    reference = next(reference for reference in tables.values()
                     if relation_name(TABLE.fullmatch(reference)['relation']) == table)
    relation = TABLE.fullmatch(reference)['relation']

    def restore(node):
        if node['name'].strip() == 'EMPTY_RESULT':
            return {**node, 'name': 'SEQ_SCAN', 'extra_info': {
                'Table': relation, 'Estimated Cardinality': '0', 'Empty Result': True}}
        return {**node, 'children': [restore(child) for child in node.get('children', [])]}

    return [restore(node) for node in plan]


def resolve_aliases(plan, tables, sql=None, schema=None):
    """Use proven join-column lineage for repeated base tables, as in spilling_exp."""
    from spilling_exp.utils.model import subplans

    domains = defaultdict(list)
    for alias, reference in tables.items():
        domains[relation_name(TABLE.fullmatch(reference)['relation'])].append(alias)
    nodes = subplans(plan)
    if all(len(values) == 1 for values in domains.values()):
        return {n['path']: domains[relation_name(n['extra_info']['Table'])][0]
                for n in nodes if 'Table' in n['extra_info']}
    if schema is None or sql is None:
        raise ValueError('Repeated tables require SQL and a benchmark schema for alias resolution.')
    from global_utils.sql_aliases import parse_sql_query_to_join_graph
    from spilling_exp.utils.scan_aliases import subtree_aliases

    mappings = subtree_aliases(nodes, parse_sql_query_to_join_graph(sql, schema), schema)
    result = {}
    for node in nodes:
        if 'Table' not in node['extra_info']:
            continue
        mapping = mappings[node['path']]
        if mapping['mapping_issue'] or len(mapping['aliases']) != 1:
            raise ValueError(f'Cannot identify scan alias at {node["path"]}: {mapping}')
        result[node['path']] = mapping['aliases'][0]
    return result


def join_tree(plan, tables, sql=None, schema=None):
    plan = scan_plan(plan, tables)
    return base_join_tree(plan, tables, scan_aliases=resolve_aliases(plan, tables, sql, schema))


def extract(plan, tables, sql=None, schema=None):
    plan = scan_plan(plan, tables)
    # Also checks unsupported operators, missing scans and repeated tables.
    aliases = resolve_aliases(plan, tables, sql, schema)
    base_join_tree(plan, tables, scan_aliases=aliases)

    def visit(node, path, root=False):
        name = node['name'].strip()
        info, children = node.get('extra_info', {}), node.get('children', [])
        if not children:
            table = aliases[path]
            return Node(path, frozenset([table]),
                        cardinality(info['Estimated Cardinality']), table=table,
                        proven_empty=info.get('Empty Result', False))
        if len(children) == 1:
            if name not in ('FILTER', 'PROJECTION') and not root:
                raise ValueError(f'Unsupported join input: {name}')
            result = visit(children[0], path + '.0', root=root)
            if not result.proven_empty and name in ('FILTER', 'PROJECTION') and 'Estimated Cardinality' in info:
                result.estimated_rows = cardinality(info['Estimated Cardinality'])
            return result
        if name != 'HASH_JOIN' or info.get('Join Type') != 'INNER':
            raise ValueError(f'Expected an INNER HASH_JOIN, got {name}.')
        left, right = [visit(child, f'{path}.{i}') for i, child in enumerate(children)]
        return Node(path, left.aliases | right.aliases, cardinality(info['Estimated Cardinality']),
                    left=left, right=right, proven_empty=left.proven_empty or right.proven_empty)

    return visit(plan[0], '0', root=True)


def prepare(sql, plan, query_tag, index=None, *, schema=None, modes=None):
    """Estimated preserves the baseline; optimal also chooses associations."""
    prefix, suffix, tables = parse_query(sql)
    root = extract(plan, tables, sql, schema)
    modes = ([mode for mode in MODES if mode in modes] if modes is not None else
             MODES[:3] if index is not None else ('estimated',))
    prepared = {}
    for mode in modes:
        if mode == 'optimal':
            if index is None:
                raise ValueError('Optimal mode requires subexpression actuals.')
            prepared[mode] = prepare_optimal(prefix, suffix, tables, sql, root, query_tag, index)
            continue
        decisions = []

        def rows(node):
            actual, lower, tag = ((0.0, 0.0, None) if node.proven_empty else
                                  index.lookup(query_tag, node.aliases) if index else (None, None, None))
            return {'aliases': sorted(node.aliases), 'subexpression_tag': tag,
                    'proven_empty': node.proven_empty,
                    'estimated_rows': node.estimated_rows, 'actual_rows': actual,
                    'lower_bound_rows': lower,
                    'clipped_rows': max(node.estimated_rows, lower) if lower is not None else None}

        def visit(node):
            if node.table is not None:
                return tables[node.table], node.table
            left_sql, left_tree = visit(node.left)
            right_sql, right_tree = visit(node.right)
            left, right = rows(node.left), rows(node.right)
            key = f'{mode}_rows'
            flipped = mode != 'estimated' and right[key] > left[key]
            decisions.append({'path': node.path, 'flipped': flipped,
                              'original_probe': left, 'original_build': right,
                              'chosen_build_aliases': (left if flipped else right)['aliases']})
            if flipped:
                left_sql, right_sql, left_tree, right_tree = right_sql, left_sql, right_tree, left_tree
            return f'({left_sql} CROSS JOIN {right_sql})', (left_tree, right_tree)

        from_sql, tree = visit(root)
        prepared[mode] = {'sql': f'{prefix} {from_sql} {suffix}'.strip() + ';',
                          'tree': tree, 'decisions': decisions,
                          'flips': sum(row['flipped'] for row in decisions)}
    return prepared


def prepare_optimal(prefix, suffix, tables, sql, root, query_tag, index):
    from build_probe_exp.utils.optimal import describe, optimize

    nodes, original = {}, {}

    def collect(node):
        nodes[node.aliases] = node
        if node.table is None:
            original[node.aliases] = (node.left.aliases, node.right.aliases, node.path)
            collect(node.left)
            collect(node.right)

    collect(root)
    empty = frozenset(alias for names, node in nodes.items() if node.proven_empty
                      for alias in names if len(names) == 1)

    def lookup(names):
        if names & empty:
            return 0, 0, None
        return getattr(index, 'lookup_actual', index.lookup)(query_tag, names)

    tree, cost, elapsed = optimize(sql, tables, lookup)

    def rows(names):
        actual, lower, tag = lookup(names)
        node = nodes.get(names)
        estimate = node.estimated_rows if node else None
        return dict(aliases=sorted(names), subexpression_tag=tag, proven_empty=bool(names & empty),
                    estimated_rows=estimate, actual_rows=actual, lower_bound_rows=lower,
                    clipped_rows=max(estimate, lower) if estimate is not None and lower is not None else None)

    decisions, reordered = describe(tree, original, rows)

    def render(node):
        return tables[node] if isinstance(node, str) else f'({render(node[0])} CROSS JOIN {render(node[1])})'

    return dict(sql=f'{prefix} {render(tree)} {suffix}'.strip() + ';', tree=tree,
                decisions=decisions, flips=sum(d['flipped'] for d in decisions),
                optimization=dict(algorithm='DPsub', cost_model='sum_actual_intermediate_cardinalities',
                                  cost=cost, time_s=elapsed, join_order=tree, reordered_joins=reordered,
                                  cartesian_products=False))
