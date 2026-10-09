import datetime as dt
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location(
    "wait_node_ready", Path(__file__).resolve().parents[1] / "wait_node_ready.py")
ready = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = ready
SPEC.loader.exec_module(ready)


def record(height, timestamp="2026-10-09T00:00:00.123456789"):
    return json.dumps({"height": height, "block_time": timestamp,
                       "begin_block_wall_time": timestamp}).encode()


class ReadBlockTests(unittest.TestCase):
    def test_missing_directory_is_not_ready(self):
        with tempfile.TemporaryDirectory() as root:
            self.assertIsNone(ready.latest_block(Path(root) / "missing"))

    def test_partial_and_malformed_records_are_skipped(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            (directory / "20261009").write_bytes(
                record(10) + b"\ninvalid\n" + record(True) + b"\n" + record(11))
            block = ready.latest_block(directory)
            self.assertEqual(block.height, 10)
            expected = dt.datetime(2026, 10, 9, microsecond=123456,
                                   tzinfo=dt.timezone.utc).timestamp()
            self.assertAlmostEqual(block.block_time, expected)

    def test_midnight_rollover_uses_last_complete_record(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            (directory / "20261008").write_bytes(record(10) + b"\n")
            (directory / "20261009").write_bytes(record(11))
            self.assertEqual(ready.latest_block(directory).height, 10)
            with (directory / "20261009").open("ab") as output:
                output.write(b"\n")
            self.assertEqual(ready.latest_block(directory).height, 11)

    def test_large_file_tail_ignores_cut_first_line_and_other_files(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            (directory / "20261009").write_bytes(
                b"x" * 100000 + b"\n" + record(12) + b"\n")
            (directory / "latest.backup").write_bytes(record(999) + b"\n")
            self.assertEqual(ready.latest_block(directory).height, 12)


class WaitBlockTests(unittest.TestCase):
    def wait_on(self, records):
        ticks = [0.0]
        sequence = iter(records)

        def advance(seconds):
            ticks[0] += seconds

        with patch.object(ready, "latest_block", side_effect=lambda _p: next(sequence, records[-1])), \
             patch.object(ready.time, "time", side_effect=lambda: 1000 + ticks[0]), \
             patch.object(ready.time, "monotonic", side_effect=lambda: ticks[0]), \
             patch.object(ready.time, "sleep", side_effect=advance):
            return ready.wait_for_blocks(Path("unused"), timeout=3, max_age=30, poll=1)

    def test_accepts_fresh_progress_after_check_started(self):
        first = ready.Block(1, 999, 999)
        latest = ready.Block(2, 1001, 1001)
        self.assertEqual(self.wait_on([first, first, latest]), latest)

    def test_static_recent_file_is_not_readiness(self):
        with self.assertRaisesRegex(TimeoutError, "height=1"):
            self.wait_on([ready.Block(1, 999, 999)])

    def test_catchup_of_old_blocks_is_not_readiness(self):
        with self.assertRaisesRegex(TimeoutError, "block_age="):
            self.wait_on([ready.Block(1, 800, 999), ready.Block(2, 801, 1000),
                          ready.Block(3, 802, 1001)])

    def test_precheck_or_future_processing_times_do_not_pass(self):
        for wall_time in (999.5, 1100):
            with self.subTest(wall_time=wall_time), self.assertRaises(TimeoutError):
                self.wait_on([ready.Block(1, 999, 999),
                              ready.Block(2, 1000, wall_time)])

    def test_missing_stream_times_out(self):
        with self.assertRaisesRegex(TimeoutError, "no complete block records"):
            self.wait_on([None])

    def test_stream_created_during_wait_needs_observed_progress(self):
        current = ready.Block(2, 1002, 1002)
        self.assertEqual(self.wait_on([None, None, ready.Block(1, 1001, 1001), current]), current)


if __name__ == "__main__":
    unittest.main()
