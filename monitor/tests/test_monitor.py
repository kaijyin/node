import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('monitor', Path(__file__).resolve().parents[1] / 'monitor.py')
M = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(M)
NS = M.NS
DAY = 86400 * NS
BASE = M.parse_ns('2026-09-28T12:00:00.000000000Z')


class MetricsTests(unittest.TestCase):
    def test_disk_rates_latency_and_counter_reset(self):
        before = [100] * 11
        after = before.copy()
        for i, value in {0: 2, 2: 4000, 3: 10, 4: 4, 6: 6000, 7: 8, 9: 1200, 10: 3000}.items():
            after[i] += value
        result = M.disk_delta(after, before, 2)
        self.assertAlmostEqual(result['read_MB_s'], 1.024)
        self.assertAlmostEqual(result['write_MB_s'], 1.536)
        self.assertAlmostEqual(result['total_MB_s'], 2.56)
        self.assertEqual(result['read_iops'], 1)
        self.assertEqual(result['write_iops'], 2)
        self.assertEqual(result['r_await_ms'], 5)
        self.assertEqual(result['w_await_ms'], 2)
        self.assertEqual(result['aqu_sz'], 1.5)
        self.assertEqual(result['util_pct'], 60)
        after[8] = 0  # A falling in-flight gauge must not invalidate counters.
        self.assertEqual(M.disk_delta(after, before, 2)['util_pct'], 60)
        after[2] = 0
        self.assertIsNone(M.disk_delta(after, before, 2)['read_MB_s'])

    def test_pressure_uses_microsecond_delta_not_rounded_average(self):
        old = M.pressure('some avg10=0.00 avg60=0.00 avg300=0.00 total=100\n')
        new = M.pressure('some avg10=0.00 avg60=0.00 avg300=0.00 total=226\n')
        self.assertAlmostEqual(M.pressure_delta(new, old, 1, 'some'), .0126)
        self.assertIsNone(M.pressure_delta(old, new, 1, 'some'))
        self.assertIsNone(M.pressure_delta(new, old, 1, 'full'))

    def test_process_pid_reuse_and_newly_visible_old_process(self):
        def proc(pid, start, written):
            return {'pid': pid, 'name': 'writer', 'start_ticks': start,
                    'io': {'write_bytes': written, 'read_bytes': 0, 'cancelled_write_bytes': 0}}
        before = {7: proc(7, 10, 900_000_000), 8: proc(8, 20, 5_000_000)}
        after = {7: proc(7, 110, 3_000_000), 8: proc(8, 20, 7_000_000),
                 9: proc(9, 30, 800_000_000)}
        result = M.process_writers(after, before, 1, 100, 5)
        self.assertEqual([v['pid'] for v in result], [7, 8])
        self.assertEqual([v['write_MB_s'] for v in result], [3, 2])
        self.assertTrue(result[0]['new_process'])

    def test_timestamp_keeps_nanoseconds_and_percentile(self):
        self.assertEqual(M.parse_ns('2026-09-28T12:00:00.123456789'), BASE + 123456789)
        self.assertEqual(M.utc(BASE + 123456789), '2026-09-28T12:00:00.123456789Z')
        self.assertAlmostEqual(M.percentile([100, 200, 300], .95), 290)


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'monitor.sqlite'
        self.store = M.Store(self.path)

    def tearDown(self):
        self.store.connection.close()
        self.temp.cleanup()

    def test_late_block_repairs_original_window_and_deduplicates(self):
        self.store.append(BASE, BASE + NS, {}, [], DAY)
        late = (BASE + NS // 2, 100, 100_000_000, 10_000_000)
        current = (BASE + NS + NS // 2, 101, 200_000_000, 20_000_000)
        self.store.append(BASE + NS, BASE + 2 * NS, {}, [late, current, late], DAY)
        self.store.append(BASE + 2 * NS, BASE + 3 * NS, {}, [late], DAY)
        rows = self.store.connection.execute('SELECT * FROM samples ORDER BY end_ns').fetchall()
        self.assertEqual([r['block_count'] for r in rows], [1, 1, 0])
        self.assertEqual([r['ingress_p50_ms'] for r in rows], [100, 200, None])
        self.assertEqual(rows[0]['timing_updated_ns'], BASE + 2 * NS)
        self.assertEqual(self.store.connection.execute('SELECT count(*) FROM blocks').fetchone()[0], 2)

    def test_future_block_is_used_when_its_sample_arrives(self):
        future = (BASE + NS + NS // 2, 100, 100_000_000, 10_000_000)
        self.store.append(BASE, BASE + NS, {}, [future], DAY)
        self.store.append(BASE + NS, BASE + 2 * NS, {}, [], DAY)
        self.assertEqual(self.store.connection.execute('SELECT block_count FROM samples WHERE end_ns=?',
                                                       (BASE + 2 * NS,)).fetchone()[0], 1)

    def test_cleanup_runs_only_on_five_minute_boundary(self):
        self.store.cleanup(BASE, 0, DAY, 300)
        old = BASE - DAY + NS
        self.store.append(old - NS, old, {}, [(old - 1, 1, 1, 1)], DAY)
        traced = []
        self.store.connection.set_trace_callback(traced.append)
        for second in (1, 2, 60, 299):
            self.store.append(BASE + (second - 1) * NS, BASE + second * NS, {}, [], DAY)
            self.assertIsNone(self.store.cleanup(BASE + second * NS, second * NS, DAY, 300))
        self.assertFalse(any(s.startswith('DELETE') for s in traced))
        result = self.store.cleanup(BASE + 300 * NS, 300 * NS, DAY, 300)
        self.assertEqual(result['samples_deleted'], 1)
        self.assertEqual(result['blocks_deleted'], 1)
        self.assertEqual(self.store.connection.execute('SELECT count(*) FROM samples').fetchone()[0], 4)
        self.assertIsNone(self.store.cleanup(BASE + 301 * NS, 301 * NS, DAY, 300))

    def test_startup_cleanup_after_downtime_preserves_recent_rows(self):
        self.store.append(BASE, BASE + NS, {}, [(BASE, 1, 1, 1)], DAY)
        self.store.append(BASE + DAY, BASE + DAY + NS, {}, [(BASE + DAY, 2, 2, 2)], DAY)
        result = self.store.cleanup(BASE + DAY + 2 * NS, 1, DAY, 300)
        self.assertEqual(result['samples_deleted'], 1)
        self.assertEqual(result['blocks_deleted'], 1)

    def test_csv_export_handles_node_disappearing(self):
        def metrics(present):
            return {'interval_s': 1, 'collection_ms': 1, 'device': 'nvme0n1',
                    'disk': {}, 'system': {}, 'node': {'pid': 123 if present else None,
                    'io_pressure': {'some': {}} if present else None,
                    'cpu_pressure': {'some': {}} if present else None},
                    'top_writers': [], 'health': {}}
        self.store.append(BASE, BASE + NS, metrics(True), [], DAY)
        self.store.append(BASE + NS, BASE + 2 * NS, metrics(False), [], DAY)
        out = Path(self.temp.name) / 'export.csv'
        with patch.object(M.time, 'time_ns', return_value=BASE + 3 * NS):
            M.export_csv(self.path, out, 60)
        with out.open() as f:
            rows = list(M.csv.DictReader(f))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]['node_pid'], '123')
        self.assertEqual(rows[1]['node_pid'], '')


class TailTests(unittest.TestCase):
    def test_partial_lines_midnight_and_replacement(self):
        def line(height, stamp):
            return json.dumps({'height': height, 'block_time': stamp,
                'begin_block_wall_time': stamp, 'apply_duration': .025}).encode()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            yesterday = root / '20260928'
            stamp = '2026-09-28T23:59:59.500000000'
            yesterday.write_bytes(line(1, stamp))
            reader = M.BlockTail(root)
            self.assertEqual(reader.read(M.parse_ns(stamp))[0], [])
            with yesterday.open('ab') as f:
                f.write(b'\n')
            first, _ = reader.read(M.parse_ns(stamp))
            self.assertEqual(first[0][1], 1)
            self.assertEqual(reader.read(M.parse_ns(stamp))[0], [])
            today = root / '20260929'
            stamp = '2026-09-29T00:00:00.500000000'
            today.write_bytes(b'invalid\n' + line(2, stamp) + b'\n')
            second, health = reader.read(M.parse_ns(stamp))
            self.assertEqual(second[0][1], 2)
            self.assertEqual(health['invalid_lines'], 1)
            replacement = root / 'replacement'
            replacement.write_bytes(line(3, stamp) + b'\n')
            replacement.replace(today)
            self.assertEqual(reader.read(M.parse_ns(stamp))[0][0][1], 3)


if __name__ == '__main__':
    unittest.main()
