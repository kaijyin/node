import json
from pathlib import Path
import sys
import tempfile
import unittest


MODULE_DIR = str(Path(__file__).resolve().parent)
if MODULE_DIR not in sys.path:
    sys.path.insert(0, MODULE_DIR)

from run_peer_latency_experiment import (
    DateJsonlTail,
    ExperimentConfig,
    ExperimentError,
    ExperimentRunner,
    FastBlock,
    RunJournal,
    StabilityGate,
    build_parser,
    config_from_args,
    parse_utc_ns,
    summarize_ingress,
)


def block(height, begin_seconds, ingress_ms):
    absolute_seconds = 10 + begin_seconds
    whole = int(absolute_seconds)
    fraction_ns = round((absolute_seconds - whole) * 1_000_000_000)
    begin = f"2026-09-02T00:00:{whole:02d}.{fraction_ns:09d}"
    block_ns = (
        whole * 1_000_000_000
        + fraction_ns
        - round(ingress_ms * 1_000_000)
    )
    block_whole, block_fraction = divmod(block_ns, 1_000_000_000)
    block_time = f"2026-09-02T00:00:{block_whole:02d}.{block_fraction:09d}"
    return FastBlock(
        height=height,
        block_time=block_time,
        begin_block_wall_time=begin,
        begin_ns=parse_utc_ns(begin),
        ingress_ns=round(ingress_ms * 1_000_000),
    )


class StabilityGateTest(unittest.TestCase):
    def test_requires_contiguous_time_and_minimum_samples(self):
        gate = StabilityGate(500, 60, 3, 40)
        self.assertIsNone(gate.add(block(1, 0, 100)))
        self.assertIsNone(gate.add(block(2, 30, 200)))
        result = gate.add(block(3, 60, 500))
        self.assertIsNotNone(result)
        self.assertEqual(result.samples, 3)
        self.assertEqual(result.first_height, 1)
        self.assertEqual(result.last_height, 3)

    def test_threshold_violation_and_large_gap_reset_window(self):
        gate = StabilityGate(500, 10, 2, 5)
        self.assertIsNone(gate.add(block(1, 0, 100)))
        self.assertIsNone(gate.add(block(2, 4, 501)))
        self.assertIsNone(gate.add(block(3, 5, 100)))
        self.assertIsNone(gate.add(block(4, 20, 100)))
        self.assertIsNone(gate.add(block(5, 25, 100)))
        result = gate.add(block(6, 30, 100))
        self.assertIsNotNone(result)
        self.assertEqual(result.first_height, 4)


class DistributionTest(unittest.TestCase):
    def test_reports_exact_window_including_post_gate_spikes(self):
        samples = [
            block(1, 0, 1),
            block(2, 1, 2),
            block(3, 2, 3),
            block(4, 3, 1000),
        ]
        result = summarize_ingress(samples, 500)
        self.assertEqual(result["count"], 4)
        self.assertAlmostEqual(result["mean_ms"], 251.5)
        self.assertAlmostEqual(result["p50_ms"], 2.5)
        self.assertAlmostEqual(result["p95_ms"], 850.45)
        self.assertEqual(result["min_ms"], 1)
        self.assertEqual(result["max_ms"], 1000)
        self.assertEqual(result["over_stability_threshold_count"], 1)
        self.assertEqual(result["over_stability_threshold_percent"], 25)


class FormalConfigurationTest(unittest.TestCase):
    def test_defaults_are_twenty_peers_and_fifteen_minutes(self):
        config = config_from_args(build_parser().parse_args([]))
        self.assertEqual(config.target_peers, 20)
        self.assertEqual(config.sample_seconds, 900)
        self.assertEqual(config.stability_threshold_ms, 500)
        self.assertEqual(config.stability_seconds, 60)
        self.assertEqual(config.stability_min_samples, 30)

    def test_short_formal_run_is_rejected(self):
        args = build_parser().parse_args(["--target-peers", "19"])
        with self.assertRaisesRegex(ExperimentError, "target-peers"):
            config_from_args(args)

        args = build_parser().parse_args(["--sample-seconds", "899"])
        with self.assertRaisesRegex(ExperimentError, "sample-seconds"):
            config_from_args(args)


class DateJsonlTailTest(unittest.TestCase):
    def test_starts_at_end_handles_partial_lines_and_date_rollover(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = root / "20260902"
            first.write_text('{"old":1}\n', encoding="utf-8")
            tail = DateJsonlTail(root, start_at_end=True)
            self.assertEqual(tail.poll(), [])

            with first.open("ab") as destination:
                destination.write(b'{"new":2}\n{"partial":')
            self.assertEqual(tail.poll(), [{"new": 2}])
            with first.open("ab") as destination:
                destination.write(b"3}\n")
            self.assertEqual(tail.poll(), [{"partial": 3}])

            second = root / "20260903"
            second.write_text(json.dumps({"rollover": 4}) + "\n", encoding="utf-8")
            self.assertEqual(tail.poll(), [{"rollover": 4}])

    def test_snapshot_retains_an_existing_partial_line(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "20260902"
            path.write_bytes(b'{"complete":1}\n{"partial":')
            tail = DateJsonlTail(root, start_at_end=True)
            self.assertEqual(tail.poll(), [])
            with path.open("ab") as destination:
                destination.write(b"2}\n")
            self.assertEqual(tail.poll(), [{"partial": 2}])


class ExperimentRunnerTest(unittest.TestCase):
    def test_monitor_completes_one_stable_measurement_window(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data_dir = root / "data"
            session_dir = data_dir / "node_abci_peer_sessions"
            fast_dir = data_dir / "node_fast_block_times"
            session_tail = DateJsonlTail(session_dir, start_at_end=True)
            fast_tail = DateJsonlTail(fast_dir, start_at_end=True)

            blocks = [
                block(10, 0.00, 100),
                block(11, 0.01, 200),
                block(12, 0.02, 300),
                block(13, 0.03, 200),
                block(14, 0.04, 300),
                block(15, 0.06, 700),
            ]
            session_dir.mkdir(parents=True)
            session_record = {
                "event_id": "session-a",
                "peer_ip": "10.0.0.1",
                "connected_at": "2026-09-02T00:00:00.000000000Z",
                "connected_at_ns": parse_utc_ns(
                    "2026-09-02T00:00:00.000000000Z"
                ),
                "first_height": 10,
                "first_begin_block_wall_time": blocks[0].begin_block_wall_time,
                "first_begin_block_wall_time_ns": blocks[0].begin_ns,
                "container_id": "container-a",
            }
            (session_dir / "20260902").write_text(
                json.dumps(session_record) + "\n", encoding="utf-8"
            )
            fast_dir.mkdir(parents=True)
            with (fast_dir / "20260902").open("w", encoding="utf-8") as destination:
                for item in blocks:
                    destination.write(
                        json.dumps(
                            {
                                "height": item.height,
                                "block_time": item.block_time,
                                "begin_block_wall_time": item.begin_block_wall_time,
                            }
                        )
                        + "\n"
                    )

            config = ExperimentConfig(
                target_peers=1,
                sample_seconds=0.02,
                stability_threshold_ms=500,
                stability_seconds=0.01,
                stability_min_samples=2,
                max_sample_gap_seconds=0.1,
                poll_seconds=0.001,
                peer_timeout_seconds=1,
                stability_timeout_seconds=1,
                measurement_grace_seconds=1,
                session_settle_seconds=0,
                orderbook_host="127.0.0.1",
                orderbook_port=8000,
                orderbook_check_seconds=0.01,
                orderbook_outage_grace_seconds=1,
                orderbook_connect_timeout_seconds=0.01,
                deploy_timeout_seconds=1,
                max_attempts=1,
                max_buffered_blocks=100,
                data_dir=str(data_dir),
                gossip_config=str(root / "gossip.json"),
                deploy_command=["true"],
            )
            journal = RunJournal(root / "run", config)
            runner = ExperimentRunner(config, journal)
            runner.orderbook_available = lambda: True
            result = runner.monitor_attempt(
                {"attempt": 1}, 0, blocks[2].begin_ns, session_tail, fast_tail
            )

            self.assertEqual(result["status"], "completed")
            self.assertEqual(result["peer_ip"], "10.0.0.1")
            self.assertEqual(result["node_ingress_ms"]["count"], 2)
            self.assertEqual(result["node_ingress_ms"]["max_ms"], 700)
            self.assertEqual(result["node_ingress_ms"]["over_stability_threshold_count"], 1)
            self.assertEqual(result["stability_gate"]["first_height"], 12)
            self.assertEqual(result["measurement"]["first_height"], 14)
            self.assertTrue((root / "run" / result["raw_samples_file"]).is_file())
            journal.append_attempt(result)
            summary = json.loads(
                (root / "run" / "summary.json").read_text(encoding="utf-8")
            )
            self.assertEqual(summary["completed_peers"], 1)
            self.assertIn("min_ms", (root / "run" / "summary.csv").read_text())

    def test_monitor_rejects_an_unavailable_orderbook(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data_dir = root / "data"
            config = ExperimentConfig(
                target_peers=10,
                sample_seconds=3600,
                stability_threshold_ms=500,
                stability_seconds=60,
                stability_min_samples=30,
                max_sample_gap_seconds=5,
                poll_seconds=0.001,
                peer_timeout_seconds=1,
                stability_timeout_seconds=1,
                measurement_grace_seconds=1,
                session_settle_seconds=0,
                orderbook_host="127.0.0.1",
                orderbook_port=8000,
                orderbook_check_seconds=0.01,
                orderbook_outage_grace_seconds=0,
                orderbook_connect_timeout_seconds=0.01,
                deploy_timeout_seconds=1,
                max_attempts=1,
                max_buffered_blocks=100,
                data_dir=str(data_dir),
                gossip_config=str(root / "gossip.json"),
                deploy_command=["true"],
            )
            journal = RunJournal(root / "run", config)
            runner = ExperimentRunner(config, journal)
            runner.orderbook_available = lambda: False

            result = runner.monitor_attempt(
                {"attempt": 1},
                0,
                0,
                DateJsonlTail(data_dir / "node_abci_peer_sessions"),
                DateJsonlTail(data_dir / "node_fast_block_times"),
            )

            self.assertEqual(result["status"], "orderbook_unavailable")
            self.assertEqual(result["orderbook_monitor"]["checks"], 1)
            self.assertEqual(result["orderbook_monitor"]["failed_checks"], 1)


if __name__ == "__main__":
    unittest.main()
