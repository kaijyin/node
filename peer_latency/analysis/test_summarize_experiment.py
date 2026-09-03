import csv
import gzip
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path


MODULE_DIR = str(Path(__file__).resolve().parent)
if MODULE_DIR not in sys.path:
    sys.path.insert(0, MODULE_DIR)

from summarize_experiment import (
    VerificationError,
    latency_class,
    summarize_values,
    verify_run,
    write_outputs,
)


def iso(value):
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def create_run(root, peer_ips=("10.0.0.1",)):
    run_dir = root / "run_test"
    samples_dir = run_dir / "samples"
    samples_dir.mkdir(parents=True)
    start = datetime(2026, 9, 2, tzinfo=timezone.utc)
    peers = []

    for sequence, peer_ip in enumerate(peer_ips, 1):
        raw_name = f"samples/{sequence:02d}.csv.gz"
        values = []
        with gzip.open(run_dir / raw_name, "wt", encoding="utf-8", newline="") as destination:
            writer = csv.writer(destination)
            writer.writerow(("height", "block_time", "begin_block_wall_time", "node_ingress_ms"))
            for offset in range(0, 901, 2):
                timestamp = start + timedelta(seconds=offset)
                latency = 100.0 + (offset % 7)
                values.append(latency)
                writer.writerow((1000 + offset, iso(timestamp), iso(timestamp), latency))

        stats = summarize_values(values)
        peers.append(
            {
                "status": "completed",
                "attempt": sequence,
                "peer_ip": peer_ip,
                "session_event_id": f"session-{sequence}",
                "connected_at": iso(start - timedelta(minutes=2)),
                "stability_gate": {
                    "threshold_ms": 500,
                    "duration_seconds": 60,
                    "samples": 31,
                },
                "measurement": {
                    "started_at": iso(start),
                    "finished_at": iso(start + timedelta(seconds=900)),
                    "duration_seconds": 900,
                    "first_height": 1000,
                    "last_height": 1900,
                },
                "node_ingress_ms": {
                    "count": stats["count"],
                    "mean_ms": stats["mean_ms"],
                    "stdev_ms": stats["stdev_ms"],
                    "p50_ms": stats["p50_ms"],
                    "p95_ms": stats["p95_ms"],
                    "p99_ms": stats["p99_ms"],
                    "min_ms": stats["min_ms"],
                    "max_ms": stats["max_ms"],
                    "over_stability_threshold_count": stats["over_500ms_count"],
                    "over_stability_threshold_percent": stats["over_500ms_percent"],
                },
                "orderbook_monitor": {"checks": 180, "failed_checks": 0},
                "raw_samples_file": raw_name,
            }
        )

    config = {
        "target_peers": len(peer_ips),
        "sample_seconds": 900,
        "stability_threshold_ms": 500,
        "stability_seconds": 60,
        "stability_min_samples": 30,
        "max_sample_gap_seconds": 5,
    }
    (run_dir / "state.json").write_text(
        json.dumps({"status": "completed", "completed_peers": len(peers)}),
        encoding="utf-8",
    )
    (run_dir / "summary.json").write_text(
        json.dumps({"config": config, "completed_peers": len(peers), "peers": peers}),
        encoding="utf-8",
    )
    return run_dir


class SummarizeExperimentTest(unittest.TestCase):
    def test_mean_latency_classification_boundary(self):
        self.assertEqual(latency_class(164.999), "low_latency")
        self.assertEqual(latency_class(165.0), "high_latency")

    def test_recomputes_raw_samples_and_writes_all_formats(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            run_dir = create_run(root)
            result = verify_run(run_dir, minimum_peers=1)
            self.assertEqual(result["verification_status"], "passed")
            self.assertEqual(result["completed_peers"], 1)
            self.assertEqual(result["peers"][0]["count"], 451)
            self.assertEqual(result["peers"][0]["measurement_duration_seconds"], 900)
            self.assertEqual(result["peers"][0]["latency_class"], "low_latency")
            self.assertEqual(
                result["peer_groups"]["low_latency"][0]["peer_ip"], "10.0.0.1"
            )
            self.assertEqual(len(result["peers"][0]["raw_samples_sha256"]), 64)

            output_dir = root / "analysis"
            write_outputs(result, output_dir)
            self.assertTrue((output_dir / "peer_latency_20x15m.json").is_file())
            self.assertTrue((output_dir / "peer_latency_20x15m.csv").is_file())
            self.assertIn("10.0.0.1", (output_dir / "peer_latency_20x15m.md").read_text())

    def test_rejects_duplicate_peer_ips(self):
        with tempfile.TemporaryDirectory() as directory:
            run_dir = create_run(Path(directory), ("10.0.0.1", "10.0.0.1"))
            with self.assertRaisesRegex(VerificationError, "not unique"):
                verify_run(run_dir, minimum_peers=2)

    def test_rejects_incomplete_run(self):
        with tempfile.TemporaryDirectory() as directory:
            run_dir = create_run(Path(directory))
            (run_dir / "state.json").write_text(
                json.dumps({"status": "running", "completed_peers": 1}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(VerificationError, "not completed"):
                verify_run(run_dir, minimum_peers=1)


if __name__ == "__main__":
    unittest.main()
