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


def stat_line(pid=7, name='worker (main)', start=10, user=120, system=30, ppid=1):
    fields = ['0'] * 20
    fields[0], fields[1] = 'R', str(ppid)
    fields[11], fields[12] = str(user), str(system)
    fields[13], fields[14] = '99999', '99999'  # Reaped child CPU is not this process's CPU.
    fields[19] = str(start)
    return f'{pid} ({name}) ' + ' '.join(fields)


def process(pid, cpu, read=0, write=0, start=10):
    return {'pid': pid, 'ppid': 1, 'name': 'worker', 'start_ticks': start, 'cpu_ticks': cpu,
            'io': {'read_bytes': read, 'write_bytes': write, 'cancelled_write_bytes': 0}}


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

    def test_cpu_and_io_rank_deltas_not_lifetime_totals_or_only_writes(self):
        before = {1: process(1, 90000, write=900_000_000),
                  2: process(2, 100), 3: process(3, 100)}
        after = {1: process(1, 90002, write=902_000_000),
                 2: process(2, 600, read=20_000_000),
                 3: process(3, 200, write=4_000_000)}
        with patch.object(M, 'CLOCK_TICKS', 100):
            activity = M.process_activity(after, before, 2, 1000)
        self.assertEqual(M.rank_processes(activity, 'cpu_usage_pct', 1)[0]['pid'], 2)
        self.assertEqual(M.rank_processes(activity, 'cpu_usage_pct', 1)[0]['cpu_usage_pct'], 250)
        self.assertEqual(M.rank_processes(activity, 'total_MB_s', 1)[0]['pid'], 2)
        self.assertEqual(M.rank_processes(activity, 'total_MB_s', 1)[0]['total_MB_s'], 10)
        self.assertEqual(M.rank_processes(activity, 'write_MB_s', 1)[0]['pid'], 3)

    def test_new_process_cpu_pid_reuse_missing_io_and_counter_reset(self):
        before = {7: process(7, 90000), 8: process(8, 100), 9: process(9, 100)}
        before[8]['io'] = None
        after = {7: process(7, 30, start=110), 8: process(8, 150, read=999_000_000),
                 9: process(9, 90, write=2_000_000), 10: process(10, 999999, start=20)}
        with patch.object(M, 'CLOCK_TICKS', 100):
            rows = {r['pid']: r for r in M.process_activity(after, before, 1, 100)}
        self.assertEqual(set(rows), {7, 8, 9})
        self.assertEqual(rows[7]['cpu_usage_pct'], 30)
        self.assertTrue(rows[7]['new_process'])
        self.assertEqual(rows[8]['cpu_usage_pct'], 50)
        self.assertIsNone(rows[8]['total_MB_s'])
        self.assertIsNone(rows[9]['cpu_usage_pct'])
        self.assertEqual(rows[9]['write_MB_s'], 2)

    def test_commands_only_read_for_unique_winners_and_refresh_after_exec(self):
        before = {i: process(i, 0) for i in (1, 2, 3)}
        after = {1: process(1, 100, read=20_000_000), 2: process(2, 1, write=10_000_000),
                 3: process(3, 0)}
        with patch.object(M, 'process_details', return_value={'command': 'first'}) as details:
            ranked = M.process_rankings(after, before, 1, 100, 1)
            self.assertEqual(details.call_count, 2)
            self.assertEqual({call.args[0]['pid'] for call in details.call_args_list}, {1, 2})
            self.assertEqual(ranked['top_cpu'][0]['command'], 'first')
        with patch.object(M, 'process_details', return_value={'command': 'after-exec'}):
            ranked = M.process_rankings(after, before, 1, 100, 1)
            self.assertEqual(ranked['top_cpu'][0]['command'], 'after-exec')


class ProcessDetailsTests(unittest.TestCase):
    def test_stat_scan_keeps_cpu_when_io_disappears(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / '7'
            root.mkdir()
            (root / 'stat').write_text(stat_line())
            rows, denied, vanished = M.scan_processes(folder)
            self.assertEqual(rows[7]['cpu_ticks'], 150)
            self.assertEqual(rows[7]['name'], 'worker (main)')
            self.assertEqual(rows[7]['ppid'], 1)
            self.assertEqual(rows[7]['start_ticks'], 10)
            self.assertIsNone(rows[7]['io'])
            self.assertEqual((denied, vanished), (0, 1))

    def test_command_identity_parent_scope_and_pid_reuse(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / '7'
            root.mkdir()
            (root / 'stat').write_text(stat_line())
            (root / 'cmdline').write_bytes(b'python3\0script with spaces.py\0--coin\0BTC\0')
            (root / 'exe').symlink_to('/usr/bin/python3')
            (root / 'cgroup').write_text('0::/system.slice/test.service\n')
            result = M.process_details(process(7, 1), folder)
            self.assertEqual(result['command'], "python3 'script with spaces.py' --coin BTC")
            self.assertEqual(result['exe'], '/usr/bin/python3')
            self.assertEqual(result['name'], 'python3')
            self.assertEqual(result['cgroup'], '/system.slice/test.service')
            self.assertEqual(result['command_status'], 'ok')
            # Reuse during the extra lookups must not associate a new command.
            with patch.object(M, 'process_stat', side_effect=[{'start_ticks': 10}, {'start_ticks': 11}]):
                reused = M.process_details(process(7, 1), folder)
            self.assertEqual(reused['command_status'], 'pid_reused')
            self.assertIsNone(reused['command'])
            self.assertIsNone(reused['exe'])
            with patch.object(M, 'process_stat', side_effect=[{'start_ticks': 10}, PermissionError()]):
                denied = M.process_details(process(7, 1), folder)
            self.assertEqual(denied['command_status'], 'permission_denied')
            self.assertIsNone(denied['command'])
            self.assertIsNone(denied['exe'])

    def test_empty_exited_truncated_and_redacted_commands(self):
        with tempfile.TemporaryDirectory() as folder:
            missing = M.process_details(process(7, 1), folder)
            self.assertEqual(missing['command_status'], 'exited_or_unreadable')
            root = Path(folder) / '7'
            root.mkdir()
            (root / 'stat').write_text(stat_line())
            (root / 'cmdline').write_bytes(b'')
            result = M.process_details(process(7, 1), folder)
            self.assertEqual(result['command_status'], 'empty')
            self.assertIsNone(result['command'])
        raw = b'worker\0--private-key\0very-secret\0--token=also-secret\0Authorization: Bearer hidden\0'
        command, truncated, redacted = M.format_command(raw)
        self.assertTrue(redacted)
        self.assertFalse(truncated)
        for secret in ('very-secret', 'also-secret', 'hidden'):
            self.assertNotIn(secret, command)
        self.assertEqual(M.format_command(b'tool\0\0')[0], "tool ''")
        command, truncated, _ = M.format_command(b'x' * (M.COMMAND_BYTES + 1))
        self.assertTrue(truncated)
        self.assertEqual(len(command), M.COMMAND_BYTES)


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

    def test_csv_export_mixes_old_and_new_process_metrics(self):
        old = {'interval_s': 1, 'collection_ms': 2, 'device': 'nvme0n1',
               'disk': {}, 'system': {}, 'node': {}, 'top_writers': [], 'health': {}}
        new = {**old, 'metrics_version': 2, 'process_scan_ms': 1,
               'top_cpu': [{'pid': 7, 'command': 'worker --coin BTC', 'cpu_usage_pct': 150}],
               'top_io': [{'pid': 8, 'command': 'reader', 'total_MB_s': 100}],
               'monitor': {'pid': 9, 'cpu_usage_pct': 3}}
        self.store.append(BASE, BASE + NS, old, [], DAY)
        self.store.append(BASE + NS, BASE + 2 * NS, new, [], DAY)
        out = Path(self.temp.name) / 'mixed.csv'
        with patch.object(M.time, 'time_ns', return_value=BASE + 3 * NS):
            M.export_csv(self.path, out, 60)
        with out.open() as f:
            rows = list(M.csv.DictReader(f))
        self.assertEqual(json.loads(rows[0]['top_cpu_json']), [])
        self.assertEqual(json.loads(rows[1]['top_cpu_json'])[0]['cpu_usage_pct'], 150)
        self.assertEqual(json.loads(rows[1]['top_io_json'])[0]['pid'], 8)
        self.assertEqual(json.loads(rows[1]['monitor_json'])['cpu_usage_pct'], 3)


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
