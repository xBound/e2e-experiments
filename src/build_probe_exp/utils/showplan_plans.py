"""Extract, force and verify SQL Server / Fabric DW ShowPlan INNER hash-join trees.

ShowPlan lists a Hash Match's build input first and its probe input second.
``Node.left`` is the probe and ``Node.right`` the build, as in ``postgres_plans``.
"""

from collections import Counter
from dataclasses import dataclass
import math
import re
import xml.etree.ElementTree as ET

from global_utils.cross_join import parse_query

NAMESPACE = 'http://schemas.microsoft.com/sqlserver/2004/07/showplan'
NS = {'p': NAMESPACE}
_RELOP = f'{{{NAMESPACE}}}RelOp'
# Row-preserving operators between joins. Fabric DW data movement uses LogicalOp="Move".
PASS_THROUGH = {'Parallelism', 'Compute Scalar', 'Bitmap'}
AGGREGATES = {'Aggregate', 'Partial Aggregate', 'Global Aggregate', 'Local Aggregate'}
BIGINT_MAX = 9223372036854775807
# Replay modes; min_estimate is the clipped rule without xBound (build on the smaller engine estimate).
MODES = ('estimated', 'min_estimate', 'actual', 'clipped')
# Single-table access paths may combine indexes (key lookups, index intersection).
LEAF_OPERATORS = {'Index Scan', 'Clustered Index Scan', 'Index Seek', 'Clustered Index Seek',
                  'Table Scan', 'Key Lookup', 'RID Lookup', 'Columnstore Index Scan',
                  'Nested Loops', 'Hash Match', 'Merge Join', 'Parallelism', 'Compute Scalar',
                  'Bitmap', 'Filter', 'Sort'}
_NAME = r'[A-Za-z_][A-Za-z_0-9]*'
_IDENTIFIER = re.compile(_NAME)
_COLUMN = re.compile(rf'({_NAME})\.({_NAME})')
# Single-quoted string/date literal; '' escapes a quote. Emitted unchanged (T-SQL converts it to the column type).
_LITERAL = r"'(?:[^']|'')*'"
_COMPARISON = re.compile(rf"({_NAME})\.({_NAME})\s*(=|<|>|<=|>=|<>|!=)\s*(-?\d+(?:\.\d+)?|{_LITERAL})")
_EQUI_JOIN = re.compile(rf'({_NAME})\.({_NAME})\s*=\s*({_NAME})\.({_NAME})')
# Only `alias.column IS NOT NULL` (implied_not_null = "augment" counts); other IS/NOT forms stay rejected.
_NOT_NULL = re.compile(rf'({_NAME})\.({_NAME})\s+IS\s+NOT\s+NULL', re.I)
_SEGMENTS = re.compile(rf"({_LITERAL})|([^']+)")


def _segments(text):
    """(is_literal, text) pieces; raises on an unterminated quote."""
    pieces = [(bool(q), q or t) for q, t in _SEGMENTS.findall(text)]
    if ''.join(t for _, t in pieces) != text:
        raise ValueError(f'Unterminated string literal: {text}')
    return pieces


def _conjuncts(body):
    """Split on AND outside string literals."""
    parts, current = [], ''
    for literal, text in _segments(body):
        if literal:
            current += text
            continue
        head, *rest = re.split(r'\s+AND\s+', text, flags=re.I)
        current += head
        for piece in rest:
            parts.append(current)
            current = piece
    parts.append(current)
    return [p.strip() for p in parts if p.strip()]


class Catalog:
    """Case-insensitive schema.table.column resolution against a case-sensitive catalog (e.g. Fabric DW)."""

    def __init__(self, schema, rows):
        """rows: (TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME) for the schema, matched case-insensitively."""
        schemas = {s for s, _, _ in rows if s.lower() == schema.lower()}
        if not schemas:
            raise ValueError(f'Schema {schema!r} not found in the catalog.')
        if len(schemas) > 1:
            raise ValueError(f'Schema {schema!r} is ambiguous in the catalog: {sorted(schemas)}.')
        self.schema = schemas.pop()
        self._tables, self._columns = {}, {}
        for s, table, column in rows:
            if s == self.schema:
                self._tables.setdefault(table.lower(), set()).add(table)
                self._columns.setdefault((table, column.lower()), set()).add(column)

    @staticmethod
    def _one(spellings, what):
        if not spellings:
            raise ValueError(f'{what} not found in the catalog.')
        if len(spellings) > 1:
            raise ValueError(f'{what} is ambiguous in the catalog: {sorted(spellings)}.')
        return next(iter(spellings))

    def table(self, name):
        return self._one(self._tables.get(name.lower()), f'Table {self.schema}.{name}')

    def column(self, table, name):
        table = self.table(table)
        return self._one(self._columns.get((table, name.lower())), f'Column {self.schema}.{table}.{name}')


@dataclass
class Node:
    aliases: frozenset
    rows: float
    path: str
    alias: str | None = None
    scan: tuple | None = None
    left: 'Node | None' = None
    right: 'Node | None' = None
    mode: str | None = None
    node_id: int | None = None
    # A PROBE() predicate uses a bitmap built outside this subtree: rows are semijoin-reduced.
    bitmap_reduced: bool = False
    # Hash join whose build creates a bitmap applied to its probe subtree (DW: <Hash BitmapCreator="1">).
    bitmap_creator: bool = False
    # Leaf scan output column names (identity check for executed telemetry trees).
    columns: frozenset = frozenset()
    # Output passes a Filter implied by hash-join keys (rows = the Filter's estimate).
    implied_filter: bool = False
    # That Filter drops NULL keys of a join above (IS NOT NULL): runtime rows can be below the tagged actual.
    implied_not_null: bool = False
    # Hash-join inputs only: `column IS NOT NULL` conjuncts the plan applies at or below this input, as sorted
    # (alias, column, source) with source filter / scan_predicate / seek_predicate (implied_not_null = "plan").
    not_null_applied: tuple = ()
    # IS NOT NULL tests at or below this input that are not plain conjuncts: (alias, column or None, reason).
    not_null_ambiguous: tuple = ()


@dataclass
class Query:
    """A conjunctive COUNT(*) query: base tables, single-table filters and column equalities."""
    tables: dict
    filters: dict
    joins: list
    schema: str
    # Count through SELECT TOP (BIGINT_MAX): a barrier against pushing COUNT below joins (eager aggregation).
    barrier: bool = False
    # Optional Catalog: emit catalog spellings of schema, table and column names (identifier_case = "catalog").
    catalog: Catalog | None = None

    @classmethod
    def parse(cls, sql, schema='imdb', barrier=False, catalog=None):
        prefix, suffix, by_alias = parse_query(sql, by_alias=True)
        if not re.fullmatch(r'SELECT\s+COUNT\(\*\)(::BIGINT)?\s+FROM', prefix.strip(), re.I):
            raise ValueError('Expected SELECT COUNT(*) FROM ...')
        tables = {}
        for alias, identifier in by_alias.items():
            match = re.fullmatch(rf'\s*({_NAME})(?:\s+AS)?\s+({_NAME})\s*', identifier, re.I)
            if not match or match[2] != alias or not _IDENTIFIER.fullmatch(alias):
                raise ValueError(f'Expected "table AS alias": {identifier}')
            tables[alias] = match[1]
        filters, joins = {a: [] for a in tables}, []
        where = re.fullmatch(r'\s*WHERE\s+(.*)', suffix, re.I | re.S)
        if suffix.strip() and not where:
            raise ValueError('Expected only a WHERE clause after FROM.')
        body = where[1] if where else ''
        masked = ''.join("''" if literal else text for literal, text in _segments(body))
        masked = re.sub(rf'(?<![\w.]){_NOT_NULL.pattern}(?!\w)', "''", masked, flags=re.I)
        if re.search(r'\b(OR|BETWEEN|NOT|IN|LIKE|IS|NULL)\b|[()]', masked, re.I):
            raise ValueError('Only AND-ed column equalities, comparisons with literals and IS NOT NULL are supported.')
        columns = []
        for conjunct in _conjuncts(body):
            if match := _EQUI_JOIN.fullmatch(conjunct):
                (a, x), (b, y) = match.group(1, 2), match.group(3, 4)
                if a not in tables or b not in tables:
                    raise ValueError(f'Unknown alias in {conjunct}')
                if a == b:
                    filters[a].append(conjunct)
                else:
                    joins.append(((a, x), (b, y)))
                columns += [(a, x), (b, y)]
            elif (match := _COMPARISON.fullmatch(conjunct)) and match[1] in tables:
                filters[match[1]].append(conjunct)
                columns.append((match[1], match[2]))
            elif (match := _NOT_NULL.fullmatch(conjunct)) and match[1] in tables:
                filters[match[1]].append(conjunct)
                columns.append((match[1], match[2]))
            else:
                raise ValueError(f'Unsupported predicate: {conjunct}')
        if catalog is not None:
            for alias, column in columns:
                catalog.column(tables[alias], column)
            for table in tables.values():
                catalog.table(table)
        return cls(tables, filters, joins, schema, barrier, catalog)

    def _column(self, alias, column):
        name = self.catalog.column(self.tables[alias], column) if self.catalog else column
        return f'{alias}.{name}'

    def _render(self, predicate):
        """Predicate text with catalog column spellings; literals unchanged."""
        if self.catalog is None:
            return predicate
        return ''.join(text if literal else _COLUMN.sub(
            lambda m: self._column(m[1], m[2]) if m[1] in self.tables else m[0], text)
            for literal, text in _segments(predicate))

    def source(self, alias, hint=None):
        if self.catalog:
            text = f'{self.catalog.schema}.{self.catalog.table(self.tables[alias])} AS {alias}'
        else:
            text = f'{self.schema}.{self.tables[alias]} AS {alias}'
        return f'{text} WITH ({hint})' if hint else text

    def where(self, aliases=None):
        aliases = self.tables if aliases is None else aliases
        conjuncts = [self._render(f) for a in self.tables if a in aliases for f in self.filters[a]]
        return ' WHERE ' + ' AND '.join(conjuncts) if conjuncts else ''

    def classes(self):
        parent = {}

        def find(c):
            parent.setdefault(c, c)
            while parent[c] != c:
                parent[c] = parent[parent[c]]
                c = parent[c]
            return c

        for left, right in self.joins:
            parent[find(left)] = find(right)
        groups = {}
        for column in list(parent):
            groups.setdefault(find(column), []).append(column)
        return [sorted(g) for g in groups.values()]

    def implied_not_null(self, aliases):
        """Columns of the input over ``aliases`` that an equality class equates to a column outside it.

        Joining the input to the rest of the query rejects NULLs in these columns, and engines may drop them
        before the hash join (DW pushes IS NOT NULL into the scans; see implied_not_null = "augment").
        """
        return sorted(c for members in self.classes() if any(m[0] not in aliases for m in members)
                      for c in members if c[0] in aliases)

    def on(self, build, probe):
        """One equality per equivalence class spanning both sides; prefer a written predicate."""
        predicates = []
        for members in self.classes():
            b = [c for c in members if c[0] in build]
            p = [c for c in members if c[0] in probe]
            if not b or not p:
                continue
            direct = [(x, y) for x, y in self.joins if {x, y} <= set(members)
                      and {x[0], y[0]} & build and {x[0], y[0]} & probe]
            x, y = direct[0] if direct else (b[0], p[0])
            if x[0] in probe:
                x, y = y, x
            predicates.append(f'{self._column(*x)} = {self._column(*y)}')
        if not predicates:
            raise ValueError(f'No join predicate connects {sorted(build)} and {sorted(probe)}.')
        return ' AND '.join(predicates)

    def comma_sql(self, options=()):
        """Original-style T-SQL with comma joins (used for reference plans)."""
        predicates = [f'{self._column(*x)} = {self._column(*y)}' for x, y in self.joins]
        predicates += [self._render(f) for a in self.tables for f in self.filters[a]]
        where = ' WHERE ' + ' AND '.join(predicates) if predicates else ''
        return self._count(f'{", ".join(self.source(a) for a in self.tables)}{where}') + option_clause(options)

    def _count(self, body):
        if self.barrier:
            return f'SELECT COUNT_BIG(*) FROM (SELECT TOP ({BIGINT_MAX}) 1 AS one FROM {body}) AS q'
        return f'SELECT COUNT_BIG(*) FROM {body}'

    def tree_sql(self, tree, options=(), hints=None):
        """Nested T-SQL with the build input written on the left of each INNER HASH JOIN."""
        hints = hints or {}

        def render(t, top=False):
            if isinstance(t, str):
                return self.source(t, hints.get(t))
            probe, build = t
            text = f'{render(build)} INNER HASH JOIN {render(probe)} ON {self.on(leaves(build), leaves(probe))}'
            return text if top else f'({text})'

        return self._count(f'{render(tree, True)}{self.where()}') + option_clause(options)


def option_clause(options):
    return f' OPTION ({", ".join(options)})' if options else ''


def with_label(sql, label):
    if not re.fullmatch(r'[A-Za-z0-9_.:\-]+', label):
        raise ValueError(f'Unsafe label: {label}')
    if ' OPTION (' in sql:
        return sql.replace(' OPTION (', f" OPTION (LABEL = '{label}', ", 1)
    return sql + f" OPTION (LABEL = '{label}')"


def leaves(tree):
    return frozenset([tree]) if isinstance(tree, str) else leaves(tree[0]) | leaves(tree[1])


def _strip(name):
    return name[1:-1] if name and name[0] == '[' and name[-1] == ']' else name


def statement(xml):
    root = ET.fromstring(xml) if isinstance(xml, (str, bytes)) else xml
    statements = root.findall('.//p:StmtSimple', NS)
    if len(statements) != 1:
        raise ValueError(f'Expected one ShowPlan statement; found {len(statements)}.')
    return statements[0]


def statement_texts(xml):
    root = ET.fromstring(xml) if isinstance(xml, (str, bytes)) else xml
    return [s.get('StatementText') or '' for s in root.iterfind('.//p:StmtSimple', NS)]


def children(relop):
    return [c for operator in relop for c in operator if c.tag == _RELOP]


def _objects(relop):
    for op in relop.iter(_RELOP):
        for operator in op:
            for item in operator.findall('p:Object', NS):
                yield op, item


def plan_properties(xml):
    stmt = statement(xml)
    plan = stmt.find('p:QueryPlan', NS)
    ops = Counter(r.get('PhysicalOp') for r in stmt.iter(_RELOP))
    modes = Counter(r.get('EstimatedExecutionMode') for r in stmt.iter(_RELOP))
    return dict(cost=float(stmt.get('StatementSubTreeCost', 'nan')),
                batch_mode_on_rowstore=stmt.get('BatchModeOnRowStoreUsed') == 'true',
                ce_model=stmt.get('CardinalityEstimationModelVersion'),
                dop=plan.get('DegreeOfParallelism') if plan is not None else None,
                non_parallel_reason=plan.get('NonParallelPlanReason') if plan is not None else None,
                operators=dict(ops), execution_modes=dict(modes),
                bitmaps=sum(1 for _ in stmt.iter(f'{{{NAMESPACE}}}Intrinsic')
                            if _.get('FunctionName') == 'PROBE'))


def extract(xml, tables):
    """Return the INNER hash-join tree; each single-alias subtree becomes one leaf."""
    stmt = statement(xml)
    top = stmt.find('p:QueryPlan/p:RelOp', NS)
    if top is None:
        raise ValueError('ShowPlan has no RelOp tree.')
    by_table = {t.lower(): a for a, t in tables.items()}

    def alias(item):
        name = _strip(item.get('Alias') or '') or by_table.get(_strip(item.get('Table') or '').lower())
        if name not in tables:
            raise ValueError(f'Unknown plan object {item.attrib}')
        return name

    def column_alias(ref):
        if ref.get('Alias'):
            return _strip(ref.get('Alias'))
        return by_table.get(_strip(ref.get('Table') or '').lower())

    def subtree_aliases(r):
        return frozenset(alias(o) for _, o in _objects(r))

    reduced = _bitmap_reduced

    def signature(r):
        kind = r.get('PhysicalOp')
        if (kind not in LEAF_OPERATORS and r.get('LogicalOp') != 'Move') or r.get('LogicalOp') in AGGREGATES:
            raise ValueError(f'Unsupported single-table operator {kind} ({r.get("LogicalOp")}).')
        kids = tuple(signature(c) for c in children(r))
        if kind in ('Parallelism', 'Compute Scalar', 'Bitmap', 'Filter', 'Sort'):
            return kids[0] if len(kids) == 1 else kids
        index = None
        for operator in r:
            item = operator.find('p:Object', NS)
            if item is not None:
                index = _strip(item.get('Index') or '') or None
        return (kind, index, kids) if kids else (kind, index)

    seen = []

    def scan_columns(r):
        # Every base-table column the leaf references (outputs and pushed predicates); executed scans output a subset.
        return frozenset(c.get('Column') for c in r.iter(f'{{{NAMESPACE}}}ColumnReference') if c.get('Table'))

    def column_key(ref):
        alias_name = column_alias(ref)
        return (alias_name, ref.get('Column')) if alias_name and ref.get('Table') else None

    def conjuncts(r):
        predicate = r.find('p:Filter/p:Predicate/p:ScalarOperator', NS)
        if predicate is None:
            return []
        logical = predicate.find('p:Logical', NS)
        return (logical.findall('p:ScalarOperator', NS) if logical is not None and logical.get('Operation') == 'AND'
                else [predicate])

    def not_null_key(conjunct):
        """(alias, column) of a `column IS NOT NULL` conjunct, else None."""
        compare = conjunct.find('p:Compare', NS)
        operands = compare.findall('p:ScalarOperator', NS) if compare is not None else []
        if compare is None or compare.get('CompareOp') != 'IS NOT' or len(operands) != 2:
            return None
        ref, const = operands[0].find('p:Identifier/p:ColumnReference', NS), operands[1].find('p:Const', NS)
        return column_key(ref) if ref is not None and const is not None and const.get('ConstValue') == 'NULL' else None

    def hash_keys(op):
        hash_op = op.find('p:Hash', NS)
        if op.get('PhysicalOp') != 'Hash Match' or op.get('LogicalOp') != 'Inner Join' or hash_op is None:
            return [], []
        return ([column_key(c) for c in hash_op.findall(f'p:{element}/p:ColumnReference', NS)]
                for element in ('HashKeysBuild', 'HashKeysProbe'))

    def implied_filter(r, keys_above):
        """Classify a Filter between joins: 'exact', 'not_null' or None (unsupported).

        'exact': every conjunct follows from the hash-join keys below it, so no row is dropped. SQL Server may
        re-apply a written equality (t.id = mk.movie_id) after joining on transitive ones (t.id = ci.movie_id,
        mk.movie_id = ci.movie_id), or test IS NOT NULL on a key a join below already matched.
        'not_null': additionally some `column IS NOT NULL` is implied only by a hash join above on that column
        (null rejection of a nullable foreign key); the input then drops rows its tagged subexpression keeps.
        """
        parts = conjuncts(r)
        if not parts or len(children(r)) != 1:
            return None
        parent, keyed = {}, set()

        def find(c):
            parent.setdefault(c, c)
            while parent[c] != c:
                c = parent[c]
            return c

        for op in r.iter(_RELOP):
            build, probe = hash_keys(op)
            keyed.update(k for k in build + probe if k)
            for x, y in zip(build, probe) if len(build) == len(probe) else ():
                if x and y:
                    parent[find(x)] = find(y)
        kind = 'exact'
        for conjunct in parts:
            if (key := not_null_key(conjunct)) is not None:
                if key not in keyed:
                    if key not in keys_above:
                        return None
                    kind = 'not_null'
                continue
            compare = conjunct.find('p:Compare', NS)
            sides = compare.findall('p:ScalarOperator/p:Identifier/p:ColumnReference', NS) if compare is not None else []
            if compare is None or compare.get('CompareOp') != 'EQ' or len(sides) != 2 or \
                    len(compare.findall('p:ScalarOperator', NS)) != 2:
                return None
            x, y = map(column_key, sides)
            if not x or not y or find(x) != find(y):
                return None
        return kind

    parent = {c: p for p in stmt.iter() for c in p}

    def applied_not_null(r):
        """IS NOT NULL conjuncts applied at or below ``r`` (see Node.not_null_applied / not_null_ambiguous)."""
        applied, ambiguous = set(), set()
        for compare in r.iter(f'{{{NAMESPACE}}}Compare'):
            operands = compare.findall('p:ScalarOperator', NS)
            if compare.get('CompareOp') == 'IS NOT' and len(operands) == 2:
                const = operands[1].find('p:Const', NS)
                if const is None or const.get('ConstValue') != 'NULL':
                    continue
            elif compare.get('CompareOp') != 'IS NOT NULL' or len(operands) != 1:
                continue
            ref = operands[0].find('p:Identifier/p:ColumnReference', NS)
            key = column_key(ref) if ref is not None else None
            column = (key[0], key[1]) if key else (None, None)
            element, source = parent[compare], None
            while element.tag != _RELOP:
                name = element.tag.split('}')[1]
                if name == 'Logical' and element.get('Operation') != 'AND':
                    source = f'under {element.get("Operation")}'
                    break
                if name == 'Predicate':
                    owner = parent[element].tag.split('}')[1]
                    source = dict(Filter='filter', IndexScan='scan_predicate', TableScan='scan_predicate').get(
                        owner, f'{owner} predicate')
                    break
                if name in ('DefinedValue', 'DefinedValues'):
                    source = 'value'
                    break
                if name not in ('ScalarOperator', 'Logical'):
                    source = f'in {name}'
                    break
                element = parent[element]
            if source == 'value':
                continue
            if key is None:
                ambiguous.add((*column, 'unresolved column'))
            elif source in ('filter', 'scan_predicate'):
                applied.add((*column, source))
            else:
                ambiguous.add((*column, source or 'outside a predicate'))
        for scan_range in r.iter(f'{{{NAMESPACE}}}StartRange'):
            if scan_range.get('ScanType') == 'IS NOT NULL':
                for ref in scan_range.findall('p:RangeColumns/p:ColumnReference', NS):
                    key = column_key(ref)
                    if key is None:
                        ambiguous.add((None, None, 'unresolved seek column'))
                    else:
                        applied.add((*key, 'seek_predicate'))
        return tuple(sorted(applied)), tuple(sorted(ambiguous, key=str))

    def leaf_not_null(r, keys_above):
        # A Filter operator inside a leaf testing IS NOT NULL on a key of a join above (pushed scan predicates,
        # as on DW, are not Filter operators and stay unflagged).
        return any(not_null_key(c) in keys_above for f in r.iter(_RELOP) if f.get('PhysicalOp') == 'Filter'
                   for c in conjuncts(f))

    def visit(r, path, above_joins, keys_above=frozenset()):
        kind, logical = r.get('PhysicalOp'), r.get('LogicalOp')
        rows = float(r.get('EstimateRows', 'nan'))
        if not math.isfinite(rows) or rows < 0:
            raise ValueError(f'Invalid row estimate at {path}.')
        names = subtree_aliases(r)
        kids = children(r)
        if len(names) == 1 and not above_joins:
            name = next(iter(names))
            seen.append(name)
            return Node(names, rows, path, name, signature(r), bitmap_reduced=reduced(r), columns=scan_columns(r),
                        implied_not_null=leaf_not_null(r, keys_above))
        if len(names) == 1 and above_joins and len(tables) == 1:
            raise ValueError('Single-table queries have no joins.')
        if kind == 'Hash Match' and logical == 'Inner Join' and len(kids) == 2 and len(names) > 1:
            below = keys_above | {k for side in hash_keys(r) for k in side if k}
            build, probe = (visit(c, f'{path}.{i}', False, below) for i, c in enumerate(kids))
            if build.aliases & probe.aliases:
                raise ValueError(f'Overlapping hash inputs at {path}.')
            for side, c in zip((build, probe), kids):
                side.not_null_applied, side.not_null_ambiguous = applied_not_null(c)
            hash_op = next(op for op in r if op.tag == f'{{{NAMESPACE}}}Hash')
            for element, side in (('HashKeysBuild', build), ('HashKeysProbe', probe)):
                keys = {column_alias(c) for c in hash_op.findall(f'p:{element}/p:ColumnReference', NS)}
                if not hash_op.findall(f'p:{element}/p:ColumnReference', NS):
                    raise ValueError(f'Hash Match without {element} at {path}.')
                if keys - {None} - side.aliases:
                    raise ValueError(f'{element} {sorted(keys - {None})} not in {sorted(side.aliases)} at {path}.')
            return Node(build.aliases | probe.aliases, rows, path, left=probe, right=build,
                        mode=r.get('EstimatedExecutionMode'), node_id=int(r.get('NodeId')),
                        bitmap_reduced=reduced(r), bitmap_creator=hash_op.get('BitmapCreator') in ('1', 'true'))
        if len(kids) == 1 and (kind in PASS_THROUGH or logical == 'Move'):
            return visit(kids[0], path + '.0', above_joins, keys_above)
        if kind == 'Filter' and (filtered := implied_filter(r, keys_above)):
            node = visit(kids[0], path + '.0', above_joins, keys_above)
            node.rows, node.implied_filter = rows, True
            node.implied_not_null |= filtered == 'not_null'
            return node
        if len(kids) == 1 and above_joins and (logical in AGGREGATES or kind == 'Top'):
            return visit(kids[0], path + '.0', True, keys_above)
        raise ValueError(f'Expected only INNER hash joins; found {kind} ({logical}) at {path}.')

    root = visit(top, '0', True)
    if root.alias is not None:
        raise ValueError('Plan has no hash joins.')
    if Counter(seen) != Counter(list(tables)):
        raise ValueError(f'Plan aliases {seen} differ from query aliases {sorted(tables)}.')
    return root


def moves(xml):
    """DW data redistribution (LogicalOp Move: Broadcast, Shuffle, ...) of a ShowPlan; none on SQL Server.

    Every DW plan returns its result through one Compute To Control Node move; that one is not a redistribution.
    """
    return sorted({op.get('PhysicalOp') for op in statement(xml).iter(_RELOP)
                   if op.get('LogicalOp') == 'Move' and op.get('PhysicalOp') != 'Compute To Control Node'})


def joins(root):
    if root.alias is None:
        yield root
        yield from joins(root.left)
        yield from joins(root.right)


def tree(root):
    return root.alias if root.alias else (tree(root.left), tree(root.right))


def scan_signature(root):
    if root.alias:
        return {root.alias: root.scan}
    return scan_signature(root.left) | scan_signature(root.right)


def join_modes(root):
    return {n.aliases: n.mode for n in joins(root)}


def leaf_hint(signature):
    """Table hint reproducing a leaf access path: seek/scan through the same index set."""
    indexes, seek = [], False

    def walk(s):
        nonlocal seek
        kind, index = s[0], s[1]
        if kind in ('Key Lookup', 'RID Lookup'):
            pass
        elif index:
            if index not in indexes:
                indexes.append(index)
            seek |= 'Seek' in kind
        for c in (s[2] if len(s) > 2 else ()):
            walk(c)

    if isinstance(signature, tuple) and signature and isinstance(signature[0], tuple):
        for s in signature:
            walk(s)
    else:
        walk(signature)
    if not indexes:
        return None
    return f'INDEX({", ".join(indexes)}), {"FORCESEEK" if seek else "FORCESCAN"}'


def prepare(query, root, mode, lookup, *, options=(), hints=None):
    """Forced rewrite of ``root`` for one mode.

    ``min_estimate`` builds on the side with the smaller engine estimate (the clipped rule without xBound);
    ties keep the original orientation in every mode.
    """
    if mode not in MODES:
        raise ValueError(f'Unknown mode {mode}')
    key = 'estimated' if mode == 'min_estimate' else mode
    decisions = []

    def visit(n):
        if n.alias:
            return n.alias
        left, right = visit(n.left), visit(n.right)
        sides = []
        for child in (n.left, n.right):
            estimate, actual, lower, tag, *extra = lookup(child)
            sides.append(dict(aliases=sorted(child.aliases), proven_empty=False, estimated_rows=estimate,
                              plan_rows=child.rows, actual_rows=actual, lower_bound_rows=lower,
                              clipped_rows=max(estimate, lower) if lower is not None else None,
                              subexpression_tag=tag, **({'implied_not_null': True} if child.implied_not_null else {}),
                              **(extra[0] if extra else {})))
        flip = mode != 'estimated' and sides[1][key + '_rows'] > sides[0][key + '_rows']
        decisions.append(dict(path=n.path, flipped=flip, original_probe=sides[0],
                              original_build=sides[1],
                              chosen_build_aliases=sides[0 if flip else 1]['aliases']))
        return (right, left) if flip else (left, right)

    chosen = visit(root)
    return dict(sql=query.tree_sql(chosen, options, hints), tree=chosen,
                decisions=decisions, flips=sum(d['flipped'] for d in decisions))


def not_null_inputs(root):
    """Alias sets of inputs whose rows pass an implied IS NOT NULL Filter (see Node.implied_not_null)."""
    out = {root.aliases} if root.implied_not_null else set()
    return out if root.alias else out | not_null_inputs(root.left) | not_null_inputs(root.right)


def compare(replay, expected, original):
    """Replay checks: intended tree, plus per-leaf access paths and per-join modes of the reference.

    `filters` (only when non-empty) lists inputs whose implied IS NOT NULL Filter moved relative to the reference.
    """
    scans, reference_scans = scan_signature(replay), scan_signature(original)
    modes, reference_modes = join_modes(replay), join_modes(original)
    checks = dict(tree=tree(replay) == expected,
                  access_paths=sorted(a for a in reference_scans if scans.get(a) != reference_scans[a]),
                  execution_modes=sorted(sorted(k) for k in reference_modes if modes.get(k) != reference_modes[k]))
    if moved := not_null_inputs(replay) ^ not_null_inputs(original):
        checks['filters'] = sorted(sorted(a) for a in moved)
    return checks


def verify(xml, expected, original, tables, *, access_paths=True, execution_modes=True):
    replay = extract(xml, tables)
    checks = compare(replay, expected, original)
    if not checks['tree']:
        raise ValueError(f'Forced join tree differs: {tree(replay)} != {expected}')
    if access_paths and checks['access_paths']:
        raise ValueError(f'Forced plan changed access paths of {checks["access_paths"]}.')
    if execution_modes and checks['execution_modes']:
        raise ValueError(f'Forced plan changed execution modes of joins {checks["execution_modes"]}.')
    return replay


def structure(root):
    """JSON-serializable plan identity: tree, leaf access paths and join execution modes."""
    return dict(tree=tree(root), scans=sorted([a, s] for a, s in scan_signature(root).items()),
                modes=sorted([sorted(k), v] for k, v in join_modes(root).items()))


def _value(text):
    for kind in (int, float):
        try:
            return kind(text)
        except ValueError:
            pass
    return text


def _attributes(element):
    return None if element is None else {k: _value(v) for k, v in element.attrib.items()}


def _warnings(element):
    return [dict(kind=w.tag.split('}')[1], **_attributes(w)) for w in element.findall('p:Warnings/*', NS)]


def _aliases(relop, tables):
    by_table = {t.lower(): a for a, t in tables.items()}
    return sorted({_strip(o.get('Alias') or '') or by_table.get(_strip(o.get('Table') or '').lower())
                   for _, o in _objects(relop)} - {None, ''})


def _bitmap_reduced(relop):
    """True if a PROBE() predicate in this subtree uses a bitmap built outside it."""
    own = {c.get('Column') for d in relop.iter(f'{{{NAMESPACE}}}DefinedValue')
           for c in d.findall('p:ColumnReference', NS)}
    for probe in relop.iter(f'{{{NAMESPACE}}}Intrinsic'):
        if probe.get('FunctionName') == 'PROBE':
            ref = probe.find('.//p:ColumnReference', NS)
            if ref is None or ref.get('Column') not in own:
                return True
    return False


def runtime_counters(relop):
    """Sum per-thread actual counters of one executed operator (None for compiled plans)."""
    threads = relop.findall('p:RunTimeInformation/p:RunTimeCountersPerThread', NS)
    if not threads:
        return None

    def total(key):
        values = [int(t.get(key)) for t in threads if t.get(key) is not None]
        return sum(values) if values else None

    return dict(actual_rows=total('ActualRows'), executions=total('ActualExecutions'),
                end_of_scans=total('ActualEndOfScans'),
                execution_mode=threads[0].get('ActualExecutionMode'), threads=len(threads),
                input_memory_grant_kb=total('InputMemoryGrant'),
                output_memory_grant_kb=total('OutputMemoryGrant'), used_memory_grant_kb=total('UsedMemoryGrant'))


def _broadcast_input_rows(relop):
    """Producer-side actual rows of a Broadcast exchange among the pass-through operators above an input, else None."""
    node = relop
    while node is not None and node.get('PhysicalOp') in PASS_THROUGH:
        kids = children(node)
        exchange = node.find('p:Parallelism', NS)
        if exchange is not None and exchange.get('PartitioningType') == 'Broadcast' and len(kids) == 1:
            counters = runtime_counters(kids[0])
            return counters and counters['actual_rows']
        node = kids[0] if len(kids) == 1 else None
    return None


def runtime_profile(xml, tables):
    """Memory grant, timings, warnings and per-Hash-Match actuals of an executed (STATISTICS XML) plan."""
    stmt = statement(xml)
    plan = stmt.find('p:QueryPlan', NS)
    hashes, operator_warnings, tops = [], [], []
    for r in stmt.iter(_RELOP):
        if warnings := _warnings(r):
            operator_warnings.append(dict(node_id=int(r.get('NodeId')), physical_op=r.get('PhysicalOp'),
                                          warnings=warnings))
        if r.get('PhysicalOp') == 'Top':
            counters, kids = runtime_counters(r), children(r)
            below = runtime_counters(kids[0]) if len(kids) == 1 else None
            tops.append(dict(node_id=int(r.get('NodeId')), actual_rows=counters and counters['actual_rows'],
                             input_rows=below and below['actual_rows']))
        if r.get('PhysicalOp') != 'Hash Match':
            continue
        kids = children(r)
        entry = dict(node_id=int(r.get('NodeId')), logical_op=r.get('LogicalOp'), aliases=_aliases(r, tables),
                     estimated_rows=float(r.get('EstimateRows')), estimated_mode=r.get('EstimatedExecutionMode'),
                     counters=runtime_counters(r), memory_fractions=_attributes(r.find('p:MemoryFractions', NS)),
                     warnings=warnings)
        if len(kids) == 2:
            for side, child in (('build', kids[0]), ('probe', kids[1])):
                counters = runtime_counters(child)
                entry[side] = dict(aliases=_aliases(child, tables), estimated_rows=float(child.get('EstimateRows')),
                                   estimated_row_size=_value(child.get('AvgRowSize')) if child.get('AvgRowSize')
                                   else None,
                                   actual_rows=counters and counters['actual_rows'],
                                   bitmap_reduced=_bitmap_reduced(child),
                                   # Input fully read (matters for live, in-flight plans only).
                                   complete=bool(counters and counters['end_of_scans'] is not None
                                                 and counters['end_of_scans'] >= max(counters['executions'] or 0,
                                                                                     1)))
                if (broadcast := _broadcast_input_rows(child)) is not None and counters:
                    # Every consumer thread receives all rows: the thread sum counts the input once per thread.
                    entry[side].update(actual_rows=broadcast, received_rows=counters['actual_rows'],
                                       distribution='broadcast')
            if set(entry['build']['aliases']) & set(entry['probe']['aliases']):
                # Index intersection (two indexes of one table): an access path, not a join of the tree.
                entry['index_intersection'] = True
        hashes.append(entry)
    return dict(memory_grant=_attributes(plan.find('p:MemoryGrantInfo', NS)),
                query_time=_attributes(plan.find('p:QueryTimeStats', NS)),
                degree_of_parallelism=_value(plan.get('DegreeOfParallelism', '0')),
                statement_warnings=_warnings(plan), operator_warnings=operator_warnings,
                spills=spilled_operators(operator_warnings), hash_joins=hashes,
                tops=tops)


SPILL_KINDS = ('SpillToTempDb', 'HashSpillDetails')


def spilled_operators(operator_warnings):
    """Operators with a spill warning (one spilled Hash Match reports both SpillToTempDb and HashSpillDetails)."""
    return sum(any(w['kind'] in SPILL_KINDS for w in o['warnings']) for o in operator_warnings)


def join_operators(xml, tables):
    """Count physical join operators whose inputs cover disjoint alias sets (key/RID lookups excluded)."""
    counts = Counter()
    for r in statement(xml).iter(_RELOP):
        sides = [frozenset(_aliases(c, tables)) for c in children(r)]
        if len(sides) >= 2 and all(sides) and sum(map(len, sides)) == len(frozenset().union(*sides)):
            counts[f'{r.get("PhysicalOp")}/{r.get("LogicalOp")}'] += 1
    return dict(counts)


def input_estimate(xml):
    """Estimated rows entering the top aggregate of a COUNT(*) plan."""
    node = statement(xml).find('p:QueryPlan/p:RelOp', NS)
    while node is not None and (node.get('PhysicalOp') in PASS_THROUGH | {'Top'} or node.get('LogicalOp') == 'Move'
                                or node.get('LogicalOp') in AGGREGATES):
        kids = children(node)
        if len(kids) != 1:
            break
        node = kids[0]
    if node is None or node.get('LogicalOp') in AGGREGATES:
        raise ValueError('COUNT(*) plan has no aggregate input.')
    return float(node.get('EstimateRows'))
