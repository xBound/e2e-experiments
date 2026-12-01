"""DPsub over connected subsets, with actual intermediate cardinalities."""

import math
import re
import time

import sqlparse
from sqlparse.sql import Comparison, Parenthesis, Where
from sqlparse.tokens import Keyword, Operator

from global_utils.cross_join import IDENTIFIER


def join_edges(sql, aliases):
    """Extract mandatory alias.column equalities, never equalities under OR/NOT.

    Only these predicates can justify an INNER hash join. Other predicates stay
    in the original SQL. Conservative extraction avoids inventing connectivity.
    """
    column = re.compile(rf'(?P<alias>{IDENTIFIER})\s*\.\s*{IDENTIFIER}')
    edges = set()

    def alias(token):
        match = column.fullmatch(str(token).strip())
        if not match:
            return None
        name = match['alias']
        name = name[1:-1].replace('""', '"') if name.startswith('"') else name.lower()
        return name if name in aliases else None

    def visit(group):
        tokens = [t for t in group.tokens if not t.is_whitespace]
        if any(t.ttype in Keyword and t.normalized == 'OR' for t in tokens):
            return
        if isinstance(group, Comparison):
            operators = [t.value for t in tokens if t.ttype in Operator.Comparison]
            if operators == ['=']:
                left, right = alias(group.left), alias(group.right)
                if left and right and left != right:
                    edges.add(frozenset((left, right)))
            return
        # Only a whole conjunct can justify a join. In particular, don't pick
        # an equality out of NOT(...), CASE, or an IS FALSE expression.
        conjuncts = [[]]
        for token in tokens:
            if token.ttype in Keyword and token.normalized == 'AND':
                conjuncts.append([])
            elif token.value not in ('(', ')', ';') and not token.match(Keyword, 'WHERE'):
                conjuncts[-1].append(token)
        for conjunct in conjuncts:
            if len(conjunct) == 1 and isinstance(conjunct[0], (Comparison, Parenthesis)):
                visit(conjunct[0])

    for token in sqlparse.parse(sql)[0].tokens:
        if isinstance(token, Where):
            visit(token)
    return edges


def connected_subsets(sql, aliases):
    """Return bitmask -> aliases for every connected induced subset."""
    names = sorted(aliases)
    positions = {name: 1 << i for i, name in enumerate(names)}
    neighbors = [0] * len(names)
    for edge in join_edges(sql, aliases):
        a, b = sorted(edge)
        neighbors[names.index(a)] |= positions[b]
        neighbors[names.index(b)] |= positions[a]
    connected = {}
    for mask in range(1, 1 << len(names)):
        reached = mask & -mask
        frontier = reached
        while frontier:
            bit = frontier & -frontier
            frontier ^= bit
            added = neighbors[bit.bit_length() - 1] & mask & ~reached
            reached |= added
            frontier |= added
        if reached == mask:
            connected[mask] = frozenset(name for name in names if positions[name] & mask)
    if (1 << len(names)) - 1 not in connected:
        raise ValueError('Optimal join order requires a connected equality-join graph; '
                         'Cartesian products are excluded.')
    return connected


def optimize(sql, aliases, lookup):
    """C(S) = |S|actual + min(C(A) + C(S\\A)); C(scan) = 0.

    Enumerate unordered proper splits once, in O(3^n) time and O(2^n) space.
    Connected children and parent ensure a crossing predicate at every join.
    The final output cardinality is included (constant across all candidates).
    """
    started = time.perf_counter()
    subsets = connected_subsets(sql, aliases)
    counts, costs, trees = {}, {}, {}
    for mask, names in subsets.items():
        value = lookup(names)[0]
        if value is None or not math.isfinite(float(value)) or value < 0:
            raise ValueError(f'Optimal join order requires saved actuals for {sorted(names)}.')
        counts[mask] = value
        if mask & (mask - 1) == 0:
            costs[mask], trees[mask] = 0, next(iter(names))
            continue
        best, split = math.inf, None
        left = (mask - 1) & mask
        while left:
            right = mask ^ left
            if left < right and left in costs and right in costs:
                candidate = costs[left] + costs[right] + counts[mask]
                if candidate < best:
                    best, split = candidate, (left, right)
            left = (left - 1) & mask
        if split is None:
            raise ValueError(f'No connected join order for {sorted(names)}.')
        left, right = split
        # DuckDB places the hash build on the right.
        if counts[right] > counts[left]:
            left, right = right, left
        costs[mask], trees[mask] = best, (trees[left], trees[right])
    full = max(subsets)
    return trees[full], costs[full], time.perf_counter() - started


def describe(tree, original, lookup):
    """Keep the existing decision schema; flips count only matching old splits.

    original maps alias sets to (probe aliases, build aliases, path). New splits
    use their chosen orientation, and are counted separately as reordered joins.
    """
    decisions = []
    reordered = 0

    def visit(node, path):
        nonlocal reordered
        if isinstance(node, str):
            return frozenset([node])
        left, right = visit(node[0], path + '.0'), visit(node[1], path + '.1')
        previous = original.get(left | right)
        if previous and {left, right} == {previous[0], previous[1]}:
            probe, build, decision_path = previous
            flipped = right == probe
        else:
            probe, build, decision_path = left, right, path
            flipped = False
            reordered += 1
        decisions.append(dict(path=decision_path, flipped=flipped,
                              original_probe=lookup(probe), original_build=lookup(build),
                              chosen_build_aliases=sorted(right)))
        return left | right

    visit(tree, '0')
    return decisions, reordered


def reject_cross_products(plan):
    for node in plan:
        if node['name'].strip() == 'CROSS_PRODUCT':
            raise ValueError('Optimal replay plan contains a CROSS_PRODUCT.')
        reject_cross_products(node.get('children', []))
