import json
from pathlib import Path
import sys
import tempfile
import unittest


MODULE_DIR = str(Path(__file__).resolve().parent)
if MODULE_DIR not in sys.path:
    sys.path.insert(0, MODULE_DIR)

from analyze_peer_latency import analyze, iso_utc_to_ns


def write_jsonl(path, records, partial_tail=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as destination:
        for record in records:
            destination.write(json.dumps(record, separators=(",", ":")).encode())
            destination.write(b"\n")
        if partial_tail is not None:
            destination.write(partial_tail)


def session(event_id, peer_ip, first_height, connected_at_ns):
    return {
        "event_id": event_id,
        "peer_ip": peer_ip,
        "connected_at": "2026-09-01T00:00:00Z",
        "connected_at_ns": connected_at_ns,
        "first_height": first_height,
    }


def timing(height, block_time, begin_time, apply_duration=0.01):
    return {
        "height": height,
        "block_time": block_time,
        "begin_block_wall_time": begin_time,
        "apply_duration": apply_duration,
    }


class PeerLatencyAnalysisTest(unittest.TestCase):
    def test_nanosecond_timestamp_parser(self):
        first = iso_utc_to_ns("2026-09-02T01:02:03.123456789Z")
        second = iso_utc_to_ns("2026-09-02T01:02:04.000000001")
        self.assertEqual(second - first, 876_543_212)

    def test_height_join_threshold_and_duplicate_session_boundary(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            peer_dir = root / "node_abci_peer_sessions"
            fast_dir = root / "node_fast_block_times"
            write_jsonl(
                peer_dir / "20260901",
                [
                    session("a", "10.0.0.1", 10, 1),
                    session("b", "10.0.0.2", 13, 2),
                    session("c", "10.0.0.3", 13, 3),
                ],
            )
            write_jsonl(
                fast_dir / "20260901",
                [
                    timing(
                        10,
                        "2026-09-01T00:00:00.000000000",
                        "2026-09-01T00:00:00.100000000",
                    ),
                    timing(
                        11,
                        "2026-09-01T00:00:01.000000000",
                        "2026-09-01T00:00:03.500000000",
                    ),
                    timing(
                        12,
                        "2026-09-01T00:00:04.000000000",
                        "2026-09-01T00:00:04.200000000",
                    ),
                    timing(
                        13,
                        "2026-09-01T00:00:05.000000000",
                        "2026-09-01T00:00:05.300000000",
                    ),
                    timing(
                        14,
                        "2026-09-01T00:00:06.000000000",
                        "2026-09-01T00:00:06.400000000",
                    ),
                ],
                partial_tail=b'{"height":15',
            )

            result = analyze(peer_dir, fast_dir, read_mbps=0)
            peers = {row["peer_ip"]: row for row in result["peers"]}

            self.assertEqual(result["coverage"]["associated_blocks"], 5)
            self.assertEqual(result["coverage"]["association_coverage_percent"], 100)
            self.assertEqual(peers["10.0.0.1"]["blocks"], 3)
            self.assertEqual(peers["10.0.0.1"]["near_sync_blocks"], 2)
            self.assertAlmostEqual(
                peers["10.0.0.1"]["near_sync_ingress"]["mean_seconds"],
                0.15,
            )
            self.assertAlmostEqual(
                peers["10.0.0.1"]["near_sync_ingress"]["min_seconds"],
                0.1,
            )
            self.assertEqual(peers["10.0.0.2"]["blocks"], 0)
            self.assertEqual(peers["10.0.0.2"]["sessions_total"], 1)
            self.assertEqual(peers["10.0.0.3"]["blocks"], 2)
            self.assertEqual(peers["10.0.0.3"]["near_sync_blocks"], 2)

    def test_date_filter_keeps_session_carried_from_previous_day(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            peer_dir = root / "node_abci_peer_sessions"
            fast_dir = root / "node_fast_block_times"
            write_jsonl(
                peer_dir / "20260901", [session("a", "10.0.0.1", 10, 1)]
            )
            write_jsonl(
                peer_dir / "20260902", [session("b", "10.0.0.2", 20, 2)]
            )
            write_jsonl(
                fast_dir / "20260901",
                [
                    timing(
                        10,
                        "2026-09-01T23:59:59.000000000",
                        "2026-09-01T23:59:59.100000000",
                    )
                ],
            )
            write_jsonl(
                fast_dir / "20260902",
                [
                    timing(
                        18,
                        "2026-09-02T00:00:00.000000000",
                        "2026-09-02T00:00:00.100000000",
                    ),
                    timing(
                        19,
                        "2026-09-02T00:00:01.000000000",
                        "2026-09-02T00:00:01.100000000",
                    ),
                    timing(
                        20,
                        "2026-09-02T00:00:02.000000000",
                        "2026-09-02T00:00:02.100000000",
                    ),
                ],
            )

            result = analyze(
                peer_dir,
                fast_dir,
                start_date="20260902",
                end_date="20260902",
                read_mbps=0,
            )
            peers = {row["peer_ip"]: row for row in result["peers"]}

            self.assertEqual(result["coverage"]["associated_blocks"], 3)
            self.assertEqual(peers["10.0.0.1"]["blocks"], 2)
            self.assertEqual(peers["10.0.0.2"]["blocks"], 1)


if __name__ == "__main__":
    unittest.main()
