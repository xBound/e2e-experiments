"""Native scan-cache footprints and live hash-table memory by execution pipeline."""

import hashlib
import json
import math
import re


# Native defaults for JoinHashTable::INITIAL_RADIX_BITS and the temporary
# TupleDataAllocator row blocks in this experiment's DuckDB build. The 8-byte
# block header consumes allocation space but cannot hold tuples.
HASH_PARTITIONS = 16
HASH_BLOCK_ALLOCATION_BYTES = 262144
HASH_BLOCK_PAYLOAD_BYTES = 262136


UNMODELED_OPERATORS = {
    'ORDER_BY', 'TOP_N', 'HASH_GROUP_BY', 'PERFECT_HASH_GROUP_BY',
    'WINDOW', 'STREAMING_WINDOW', 'LEFT_DELIM_JOIN', 'RIGHT_DELIM_JOIN', 'CTE',
}


def operator_name(node):
    return node.get('name', node.get('operator_name', '')).strip()


def estimated_rows(node):
    value = node.get('extra_info', {}).get('Estimated Cardinality')
    if value is not None:
        return float(value)
    children = node.get('children', [])
    if len(children) == 1 and operator_name(node) == 'PROJECTION':
        return estimated_rows(children[0])
    if operator_name(node) == 'EMPTY_RESULT':
        return 0.0
    return None


def subplans(nodes, parent='', is_build=False):
    result = []
    for index, node in enumerate(nodes):
        path = f'{parent}.{index}' if parent else str(index)
        name = operator_name(node)
        result.append({
            'path': path, 'operator': name, 'is_hash_build': is_build and index == 1,
            'estimated_rows': estimated_rows(node),
            'actual_rows': node.get('operator_cardinality'),
            'extra_info': node.get('extra_info', {}),
        })
        result.extend(subplans(node.get('children', []), path, name == 'HASH_JOIN'))
    return result


def plan_signature(plan):
    # Runtime profiling adds fields; compare the EXPLAIN plans across budgets.
    return hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()


def build_pipelines(plans):
    """Serial build-before-probe execution; paths identify retained hash tables."""
    nodes = {node['path']: node for node in plans}
    children = {path: [] for path in nodes}
    roots = []
    for path in nodes:
        if '.' in path:
            children[path.rsplit('.', 1)[0]].append(path)
        else:
            roots.append(path)
    for paths in children.values():
        paths.sort(key=lambda path: int(path.rsplit('.', 1)[1]))
    pipelines, resident = [], set()

    def emit(path, sink=None):
        operators, probes, dependencies = [], [], []
        while True:
            node = nodes[path]
            operators.append(path)
            inputs = children[path]
            if node['operator'] == 'HASH_JOIN':
                if (len(inputs) == 2 and node['extra_info'].get('Join Type') == 'MARK'
                        and nodes[inputs[1]]['operator'] == 'COLUMN_DATA_SCAN'
                        and not children[inputs[1]]):
                    # IN-list lookup stays in the probe pipeline. Its tiny constant
                    # hash table is excluded from the modeled build inputs.
                    path = inputs[0]
                    continue
                if len(inputs) != 2 or node['extra_info'].get('Join Type', 'INNER') != 'INNER':
                    raise ValueError('Pipeline model supports binary INNER hash joins and constant-list MARK joins.')
                dependencies.append(emit(inputs[1], sink=path))
                probes.append(inputs[1])
                path = inputs[0]
            elif len(inputs) == 1:
                path = inputs[0]
            elif not inputs:
                break
            else:
                raise ValueError(f"Pipeline model does not cover {node['operator']}.")
        building = f'{sink}.1' if sink is not None else None
        if building is not None:
            resident.add(building)
        pipeline_id = len(pipelines)
        pipelines.append({
            'id': pipeline_id, 'operators': list(reversed(operators)),
            'depends_on': dependencies, 'building_hash_input': building,
            'probe_hash_inputs': list(reversed(probes)),
            'live_hash_inputs': sorted(resident),
        })
        resident.difference_update(probes)
        return pipeline_id

    for root in roots:
        emit(root)
    return pipelines


def native_tuple_widths(plans, pipelines):
    """Require the native row layout for every modeled hash-build input."""
    nodes = {node['path']: node for node in plans}
    builds = {path for pipeline in pipelines for path in pipeline['live_hash_inputs']}
    widths = {}
    for path in sorted(builds):
        parent = nodes.get(path.rpartition('.')[0], {})
        raw = parent.get('extra_info', {}).get('Hash Table Tuple Width')
        try:
            width = float(raw)
        except (TypeError, ValueError):
            raise AssertionError(f'Missing or invalid native tuple width for build input {path}: {raw!r}. '
                                 'Use the custom DuckDB from spilling_exp/duckdb/.') from None
        if not math.isfinite(width) or width <= 0 or not width.is_integer():
            raise AssertionError(f'Invalid native tuple width for build input {path}: {raw!r}')
        widths[path] = int(width)
    return widths


def native_scan_blocks(plans):
    """Read native storage inventories, identifying blocks by database and block ID."""
    scans = {}
    for node in plans:
        info = node.get('extra_info', {})
        if 'Table' not in info and node.get('operator') not in {'SEQ_SCAN', 'INDEX_SCAN'}:
            continue
        try:
            if info['Scan Storage Version'] != '1':
                raise ValueError('Unsupported inventory version')
            # Native Table names include catalog/schema/table; quoted names may contain dots.
            names = re.findall(r'"(?:[^"]|"")*"|[^.]+', info['Table'])
            if len(names) != 3:
                raise ValueError('Expected a fully qualified table name')
            catalog = names[0].removeprefix('"').removesuffix('"').replace('""', '"')
            raw_blocks = info['Scan Storage Block IDs']
            if not isinstance(raw_blocks, str):
                raise ValueError('Expected comma-separated native block IDs')
            blocks = [int(value) for value in raw_blocks.split(',') if value]
            allocation = int(info['Scan Storage Block Allocation Bytes'])
            count = int(info['Scan Storage Block Count'])
            size = int(info['Scan Storage Persistent Bytes'])
            if (allocation <= 0 or any(block < 0 for block in blocks)
                    or len(set(blocks)) != len(blocks) or count != len(blocks)
                    or size != count * allocation):
                raise ValueError('Inconsistent block inventory')
        except (KeyError, TypeError, ValueError) as exc:
            table = info.get('Table', f'operator {node["path"]}')
            raise AssertionError(f'Missing or invalid native scan storage for {table}: {exc}. '
                                 'Refresh references with the custom DuckDB and --references-only.') from None
        scans[node['path']] = {(catalog, block): allocation for block in blocks}
    return scans


def hash_table_memory(rows, width):
    """Partition row-block allocations and buckets for one hash-build input.

    With only a cardinality available, assume rows are evenly distributed over
    the 16 initial radix partitions. Round each partition independently, using
    whole tuples per block; do not round the combined logical byte count. This
    models fixed-width row storage, not variable-length heaps or workspace.
    """
    count = math.ceil(rows)
    rows_per_block = HASH_BLOCK_PAYLOAD_BYTES // width
    if rows_per_block < 1:
        raise ValueError(f'Hash tuple width {width} exceeds the native row-block payload.')
    partition_rows, extra_rows = divmod(count, HASH_PARTITIONS)
    blocks_per_partition = (partition_rows + rows_per_block - 1) // rows_per_block
    blocks_with_extra_row = (partition_rows + rows_per_block) // rows_per_block
    row_blocks = ((HASH_PARTITIONS - extra_rows) * blocks_per_partition
                  + extra_rows * blocks_with_extra_row)
    capacity = max(16384, 1 << (max(1, 2 * count) - 1).bit_length())
    return row_blocks * HASH_BLOCK_ALLOCATION_BYTES + 8 * capacity


def memory_components(plans, pipelines, cardinality):
    """Accumulate scanned blocks and combine them with hash tables live in each phase."""
    widths = native_tuple_widths(plans, pipelines)
    scans = native_scan_blocks(plans)
    nodes = {node['path']: node for node in plans}
    tables = {}
    for path, width in widths.items():
        rows = nodes[path].get(cardinality)
        if rows is None or not math.isfinite(rows) or rows < 0:
            return None
        tables[path] = hash_table_memory(rows, width)
    cached, visited, phases = {}, set(), []
    for index, pipeline in enumerate(pipelines):
        for path in pipeline.get('operators', []):
            if path not in scans:
                continue
            visited.add(path)
            for block, allocation in scans[path].items():
                if block in cached and cached[block] != allocation:
                    raise AssertionError(f'Inconsistent native allocation size for block {block}')
                cached[block] = allocation
        scan_bytes = sum(cached.values())
        hash_bytes = sum(tables[path] for path in pipeline['live_hash_inputs'])
        phases.append({'pipeline_id': pipeline.get('id', index),
                       'scan_cache_bytes': scan_bytes, 'live_hash_table_bytes': hash_bytes,
                       'predicted_memory_bytes': scan_bytes + hash_bytes})
    if scans.keys() - visited:
        raise AssertionError(f'Scans missing from pipeline execution order: {sorted(scans.keys() - visited)}')
    peak = max(phases, key=lambda phase: phase['predicted_memory_bytes'], default=None)
    return {
        'predicted_memory_bytes': peak['predicted_memory_bytes'] if peak else 0,
        'peak_pipeline_id': peak['pipeline_id'] if peak else None,
        'scan_inventory_bytes': sum(cached.values()),
        'hash_only_peak_bytes': max((phase['live_hash_table_bytes'] for phase in phases), default=0),
        'pipelines': phases,
    }


def predict_memory(plans, pipelines, cardinality):
    components = memory_components(plans, pipelines, cardinality)
    return components['predicted_memory_bytes'] if components is not None else None


def model_settings():
    return {
        'version': 'native-scans-and-live-hash-tables-v3',
        'tuple_width_source': 'Native Hash Table Tuple Width; required for every modeled build.',
        'bucket_entry_bytes': 8, 'minimum_bucket_capacity': 16384, 'bucket_load_factor': 2,
        'hash_initial_partitions': HASH_PARTITIONS,
        'hash_block_allocation_bytes': HASH_BLOCK_ALLOCATION_BYTES,
        'hash_block_payload_bytes': HASH_BLOCK_PAYLOAD_BYTES,
        'hash_partition_distribution': 'Evenly distribute ceil(n) rows over 16 initial radix partitions; no observed key distribution.',
        'table_formula': 'sum_partitions(ceil(partition_rows / floor(262136 / w)) * 262144) + 8 * max(16384, next_power_of_two(2 * ceil(n)))',
        'formula': 'max_pipeline(cumulative_distinct_scan_block_bytes + sum_live_tables(H(build_input_rows, native_tuple_width)))',
        'scan_formula': 'sum(block_allocation_bytes for distinct (database, block_id) visited through each pipeline)',
        'scan_scope': 'All stored segments of bound columns before pruning; retain scanned blocks without eviction.',
        'hash_allocation_rounding_modeled': True,
        'hash_variable_length_heaps_modeled': False,
        'batching_modeled': False,
        'target': 'Reference footprint with an unpruned scan cache and live hash tables with partition row-block rounding; not minimum required memory.',
    }

