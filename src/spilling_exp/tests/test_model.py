"""Verify per-build native widths and reject missing engine metadata."""

import unittest

from spilling_exp.utils.model import (
    hash_table_memory, memory_components, model_settings, native_scan_blocks, predict_memory,
)


def scan(path, table, blocks):
    return {'path': path, 'operator': 'SEQ_SCAN', 'extra_info': {
        'Table': table, 'Scan Storage Version': '1',
        'Scan Storage Block IDs': ','.join(str(block) for block in blocks),
        'Scan Storage Block Count': str(len(blocks)),
        'Scan Storage Block Allocation Bytes': '262144',
        'Scan Storage Persistent Bytes': str(len(blocks) * 262144),
    }}


class NativeModelTests(unittest.TestCase):
    def test_deduplicates_blocks_across_columns_and_repeated_scans_but_not_databases(self):
        plans = [scan('0', 'db.main.a', [1, 2]), scan('1', 'db.main.b', [2, 3]),
                 scan('2', 'db.main.a', [1, 2]), scan('3', 'other.main.a', [1])]
        pipelines = [{'operators': [str(i)], 'live_hash_inputs': []} for i in range(4)]
        parts = memory_components(plans, pipelines, 'actual_rows')
        self.assertEqual([phase['scan_cache_bytes'] for phase in parts['pipelines']],
                         [2 * 262144, 3 * 262144, 3 * 262144, 4 * 262144])
        self.assertEqual(parts['predicted_memory_bytes'], 4 * 262144)

    def test_pairs_scan_cache_with_hash_tables_live_in_the_same_pipeline(self):
        plans = [{'path': '0', 'extra_info': {'Hash Table Tuple Width': '17'}},
                 {'path': '0.1', 'actual_rows': 100}, scan('1', 'db.main.a', list(range(17)))]
        pipelines = [{'operators': [], 'live_hash_inputs': ['0.1']},
                     {'operators': ['1'], 'live_hash_inputs': []}]
        parts = memory_components(plans, pipelines, 'actual_rows')
        self.assertEqual(parts['hash_only_peak_bytes'], 4325376)
        self.assertEqual(parts['predicted_memory_bytes'], 17 * 262144)
        self.assertEqual(parts['peak_pipeline_id'], 1)

    def test_missing_or_inconsistent_scan_metadata_asserts(self):
        for key, value in [('Scan Storage Version', None), ('Table', None),
                           ('Scan Storage Block Count', '99'), ('Scan Storage Persistent Bytes', '1'),
                           ('Scan Storage Block IDs', '1,1'), ('Scan Storage Block IDs', [])]:
            node = scan('0', 'db.main.a', [1])
            if value is None:
                del node['extra_info'][key]
            else:
                node['extra_info'][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(AssertionError, 'native scan storage'):
                native_scan_blocks([node])

    def test_database_names_with_dots_and_escaped_quotes_share_the_same_block_namespace(self):
        plans = [scan('0', '"my.db".main.a', [1]), scan('1', '"my.db".other.a', [1]),
                 scan('2', '"my""db".main.a', [1])]
        pipelines = [{'operators': ['0', '1', '2'], 'live_hash_inputs': []}]
        self.assertEqual(predict_memory(plans, pipelines, 'actual_rows'), 2 * 262144)

    def test_each_live_table_uses_its_own_native_width(self):
        plans = [
            {'path': '0', 'extra_info': {'Hash Table Tuple Width': '17'}},
            {'path': '0.1', 'actual_rows': 200000, 'estimated_rows': 100000,
             'extra_info': {'Hash Table Tuple Width': '25'}},
            {'path': '0.1.1', 'actual_rows': 200000, 'estimated_rows': 100000},
        ]
        pipelines = [{'live_hash_inputs': ['0.1.1']},
                     {'live_hash_inputs': ['0.1.1', '0.1']},
                     {'live_hash_inputs': ['0.1']}]
        self.assertEqual(predict_memory(plans, pipelines, 'actual_rows'), 20971520)
        self.assertEqual(predict_memory(plans, pipelines, 'estimated_rows'), 12582912)
        self.assertEqual(predict_memory(plans, [pipelines[0], pipelines[2]], 'actual_rows'), 12582912)

    def test_missing_or_invalid_native_width_raises_assertion(self):
        for width in (None, 'bad', 'nan', 'inf', '0', '-1', '17.5'):
            info = {} if width is None else {'Hash Table Tuple Width': width}
            plans = [{'path': '0', 'extra_info': info}, {'path': '0.1', 'estimated_rows': 100}]
            with self.subTest(width=width), self.assertRaisesRegex(AssertionError, 'native tuple width'):
                predict_memory(plans, [{'live_hash_inputs': ['0.1']}], 'estimated_rows')

    def test_bucket_minimum_and_power_of_two_boundary(self):
        plans = [{'path': '0', 'extra_info': {'Hash Table Tuple Width': '17'}}, {'path': '0.1'}]
        pipelines = [{'live_hash_inputs': ['0.1']}]
        for rows, expected in ((0, 131072), (.1, 393216), (8192, 4325376), (8193, 4456448)):
            plans[1]['estimated_rows'] = rows
            with self.subTest(rows=rows):
                self.assertEqual(predict_memory(plans, pipelines, 'estimated_rows'), expected)

    def test_q1_actual_tuple_allocation_matches_observed_sixteen_blocks(self):
        # STATS Q1: 40,325 native 13-byte rows occupy one block in each
        # partition. Logical bytes (524,225), even globally rounded, miss this.
        self.assertEqual(hash_table_memory(40325, 13), 16 * 262144 + 1048576)

    def test_only_nonempty_assumed_partitions_allocate_blocks(self):
        for rows, blocks in ((0, 0), (.1, 1), (2, 2), (15, 15), (16, 16), (17, 16)):
            with self.subTest(rows=rows):
                self.assertEqual(hash_table_memory(rows, 13), blocks * 262144 + 131072)

    def test_partition_boundaries_respect_payload_and_whole_tuple_capacity(self):
        # A 17-byte tuple fits 15,419 times in a 262,136-byte payload. Rounding
        # bytes using the allocation size would incorrectly fit a 15,420th.
        boundary = 16 * 15419
        for additional, blocks in ((-1, 16), (0, 16), (1, 17), (15, 31), (16, 32)):
            with self.subTest(additional=additional):
                self.assertEqual(hash_table_memory(boundary + additional, 17),
                                 blocks * 262144 + 4194304)

    def test_same_cardinality_uses_same_allocation_for_every_policy(self):
        plans = [{'path': '0', 'extra_info': {'Hash Table Tuple Width': '13'}},
                 {'path': '0.1', 'estimated_rows': 40325, 'actual_rows': 40325,
                  'clipped_rows': 40325}]
        pipelines = [{'live_hash_inputs': ['0.1']}]
        for policy in ('estimated', 'actual', 'clipped'):
            with self.subTest(policy=policy):
                self.assertEqual(predict_memory(plans, pipelines, f'{policy}_rows'), 5242880)

    def test_tuple_wider_than_native_payload_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'exceeds the native row-block payload'):
            hash_table_memory(1, 262137)

    def test_settings_record_rounding_and_occupancy_assumption(self):
        settings = model_settings()
        self.assertEqual(settings['version'], 'native-scans-and-live-hash-tables-v3')
        self.assertTrue(settings['hash_allocation_rounding_modeled'])
        self.assertEqual(settings['hash_initial_partitions'], 16)
        self.assertIn('Evenly distribute', settings['hash_partition_distribution'])


if __name__ == '__main__':
    unittest.main()
