import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from l2_range_reader import RangeReader, extract
from l2_range_reader.synthetic import make_fixture, range_server


class RangeTests(unittest.TestCase):
    def test_default_session_ignores_environment_proxy_and_credentials(self):
        environment = {'HTTP_PROXY': 'http://127.0.0.1:1', 'NO_PROXY': ''}
        with patch.dict(os.environ, environment), range_server(b'0123456789') as (url, _):
            with RangeReader(url, 10, budget=10) as reader:
                self.assertFalse(reader.session.trust_env)
                self.assertEqual(b'012', reader.read(3))

    def test_seek_and_readinto_match_original_bytes(self):
        payload = bytes(range(200))
        with range_server(payload) as (url, calls), RangeReader(url, len(payload), budget=30) as reader:
            self.assertEqual(payload[:7], reader.read(7))
            reader.seek(-5, os.SEEK_END)
            buffer = bytearray(9)
            self.assertEqual(5, reader.readinto(buffer))
            self.assertEqual(payload[-5:], bytes(buffer[:5]))
            self.assertEqual(b'', reader.read())
            self.assertEqual(12, reader.transferred)
            self.assertEqual([(0, 6), (195, 199)], calls)

    def test_budget_rejects_before_an_extra_request(self):
        with range_server(b'0123456789') as (url, calls), RangeReader(url, 10, budget=6) as reader:
            self.assertEqual(b'012345', reader.read(6))
            with self.assertRaisesRegex(ValueError, 'budget'):
                reader.read(1)
            self.assertEqual(1, len(calls))
            self.assertEqual(6, reader.transferred)

    def test_server_ignoring_ranges_is_rejected(self):
        with range_server(b'0123456789', mode='ignore-range') as (url, _), RangeReader(url, 10, budget=20) as reader:
            with self.assertRaises(OSError):
                reader.read(3)
            self.assertEqual(0, reader.tell())

    def test_incorrect_content_range_is_rejected(self):
        with range_server(b'0123456789', mode='wrong-range') as (url, _), RangeReader(url, 10, budget=20) as reader:
            with self.assertRaises(OSError):
                reader.read(3)

    def test_denied_request_stops_without_retry(self):
        with range_server(b'0123456789', mode='denied') as (url, calls), RangeReader(url, 10, budget=20) as reader:
            with self.assertRaises(PermissionError):
                reader.read(3)
            self.assertEqual(1, len(calls))

    def test_failed_requests_also_consume_the_reserved_budget(self):
        with range_server(b'0123456789', mode='denied') as (url, calls), RangeReader(url, 10, budget=5) as reader:
            with self.assertRaises(PermissionError):
                reader.read(5)
            with self.assertRaises(ValueError):
                reader.read(1)
            self.assertEqual(5, reader.budget_used)
            self.assertEqual(1, len(calls))

    def test_truncated_response_is_not_a_successful_seek(self):
        with range_server(b'0123456789', mode='truncated') as (url, _), RangeReader(url, 10, budget=20) as reader:
            with self.assertRaises(OSError):
                reader.read(5)
            self.assertEqual(0, reader.tell())
            self.assertEqual(4, reader.transferred)

    def test_invalid_offsets_sizes_and_embedded_credentials(self):
        with self.assertRaises(ValueError):
            RangeReader('https://user:secret@example.invalid/data', 10, budget=10)
        with self.assertRaises(ValueError):
            RangeReader('file:///tmp/data', 10, budget=10)
        with self.assertRaises(ValueError):
            RangeReader('http://localhost/data', 2, budget=10)
        with RangeReader('http://localhost/data', 10, budget=0) as reader:
            with self.assertRaises(ValueError):
                reader.seek(-1)
            with self.assertRaises(ValueError):
                reader.seek(0, 999)


class ParquetTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def test_remote_filter_uses_statistics_and_checks_every_output_row(self):
        source = make_fixture(self.root / 'source.parquet')
        payload = source.read_bytes()
        with range_server(payload) as (url, _), RangeReader(url, len(payload), budget=2 * len(payload)) as reader:
            result = extract(reader, self.root / 'result.parquet', day=20240102, symbol='000003.SZ')
            transferred = reader.transferred
        rows = pq.read_table(self.root / 'result.parquet').to_pylist()
        self.assertEqual(300, len(rows))
        self.assertTrue(all(r['wind_code'] == '000003.SZ' and r['date'] == 20240102 for r in rows))
        self.assertEqual(1, result['row_groups_scanned'])
        self.assertEqual(11, result['row_groups_skipped'])
        self.assertLess(transferred, len(payload))

    def test_no_match_leaves_no_output_or_partial_file(self):
        source = make_fixture(self.root / 'source.parquet', groups=2, rows_per_group=10)
        with self.assertRaisesRegex(ValueError, 'No rows'):
            extract(source, self.root / 'result.parquet', day=20240102, symbol='999999.SZ')
        self.assertFalse((self.root / 'result.parquet').exists())
        self.assertFalse(list(self.root.glob('.part-*')))

    def test_existing_target_is_never_overwritten(self):
        source = make_fixture(self.root / 'source.parquet', groups=2, rows_per_group=10)
        target = self.root / 'result.parquet'
        target.write_bytes(b'existing-content')
        with self.assertRaises(FileExistsError):
            extract(source, target, day=20240102, symbol='000001.SZ')
        self.assertEqual(b'existing-content', target.read_bytes())

    def test_missing_schema_rejected_before_output(self):
        source = self.root / 'bad.parquet'
        pq.write_table(pa.table({'x': [1]}), source)
        with self.assertRaisesRegex(ValueError, 'Missing required field'):
            extract(source, self.root / 'result.parquet', day=20240102, symbol='000001.SZ')
        self.assertFalse((self.root / 'result.parquet').exists())

    def test_invalid_selector(self):
        with self.assertRaises(ValueError):
            extract(None, self.root / 'out.parquet', day='bad', symbol='000001.SZ')
        with self.assertRaises(ValueError):
            extract(None, self.root / 'out.parquet', day=20240102, symbol='not-a-code')


if __name__ == '__main__':
    unittest.main()
