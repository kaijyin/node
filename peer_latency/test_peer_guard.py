import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from peer_guard import (
    BaselineCatalog,
    FastBlock,
    GuardConfig,
    NodeNetwork,
    SummaryJournal,
    classify_peer,
    exact_trailing_window,
    load_blocks_since,
    max_gap_seconds,
    parse_utc_ns,
    reverse_lines,
    summarize,
)


def block(second: int, ingress_ms: float, height: int = 1) -> FastBlock:
    begin_ns = parse_utc_ns("2026-09-03T00:01:00.000000000") + second * 1_000_000_000
    begin = f"synthetic-{second}"
    return FastBlock(
        height=height,
        block_time=begin,
        begin_block_wall_time=begin,
        begin_ns=begin_ns,
        ingress_ns=round(ingress_ms * 1_000_000),
    )


def config(root: Path) -> GuardConfig:
    return GuardConfig(
        data_dir=root / "data",
        gossip_config=root / "gossip.json",
        baseline_summaries_dir=root / "summaries",
        summary_dir=root / "automatic",
        compose_file=root / "compose.yml",
        lock_path=root / "guard.lock",
        stability_seconds=60,
        stability_p50_ms=400,
        stability_min_samples=30,
        measurement_seconds=600,
        accept_p50_ms=165,
        max_sample_gap_seconds=5,
        sample_freshness_seconds=15,
        peer_wait_seconds=900,
        stability_wait_seconds=1800,
        measurement_grace_seconds=180,
        deployment_timeout_seconds=21600,
        minimum_session_age_seconds=1800,
        hourly_minimum_interval_seconds=3300,
        poll_seconds=2,
    )


class TimestampAndFileTest(unittest.TestCase):
    def test_parse_nanoseconds(self) -> None:
        self.assertEqual(
            parse_utc_ns("1970-01-01T00:00:01.123456789Z"), 1_123_456_789
        )

    def test_reverse_lines_handles_chunks_and_no_final_newline(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "data"
            path.write_bytes(b"first\nsecond-longer\nthird")
            self.assertEqual(
                list(reverse_lines(path, chunk_size=5)),
                [b"third", b"second-longer", b"first"],
            )

    def test_recent_block_reader_stops_at_lower_bound(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            path = directory / "20260903"
            records = []
            for second in (1, 2, 3):
                timestamp = f"2026-09-03T00:00:0{second}.000000000"
                records.append(
                    json.dumps(
                        {
                            "height": second,
                            "block_time": timestamp,
                            "begin_block_wall_time": timestamp,
                        }
                    )
                )
            path.write_text("\n".join(records) + "\n", encoding="utf-8")
            values = load_blocks_since(
                directory, parse_utc_ns("2026-09-03T00:00:02.000000000")
            )
            self.assertEqual([item.height for item in values], [2, 3])


class StatisticsTest(unittest.TestCase):
    def test_exact_window_and_distribution(self) -> None:
        values = [block(second, latency, second) for second, latency in ((0, 100), (30, 200), (60, 300))]
        window = exact_trailing_window(values, 60)
        self.assertIsNotNone(window)
        assert window is not None
        result = summarize(window, (165, 400))
        self.assertEqual(result["count"], 3)
        self.assertEqual(result["mean_ms"], 200)
        self.assertEqual(result["p50_ms"], 200)
        self.assertEqual(result["p95_ms"], 290)
        self.assertEqual(result["min_ms"], 100)
        self.assertEqual(result["max_ms"], 300)
        self.assertEqual(result["over_165ms_count"], 2)
        self.assertEqual(max_gap_seconds(window), 30)

    def test_window_requires_full_duration(self) -> None:
        self.assertIsNone(exact_trailing_window([block(1, 100), block(59, 100)], 60))


class PolicyTest(unittest.TestCase):
    def test_reserved_wins_and_baseline_nonreserved_is_rejected(self) -> None:
        self.assertEqual(classify_peer("a", {"a"}, {"a"}, None), "reserved")
        self.assertEqual(classify_peer("a", {"a"}, {"a"}, "rejected"), "rejected")
        self.assertEqual(classify_peer("b", set(), {"b"}, None), "rejected")
        self.assertEqual(classify_peer("c", set(), set(), "accepted"), "accepted")
        self.assertEqual(classify_peer("d", set(), set(), None), "unknown")

    def test_baseline_catalog_only_reads_fixed_run_summaries(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            formal = root / "run_one"
            automatic = root / "automatic_peer_guard"
            formal.mkdir()
            automatic.mkdir()
            (formal / "summary.json").write_text(
                json.dumps({"peers": [{"peer_ip": "1.2.3.4"}]}), encoding="utf-8"
            )
            (automatic / "summary.json").write_text(
                json.dumps({"observations": [{"peer_ip": "5.6.7.8"}]}),
                encoding="utf-8",
            )
            self.assertEqual(BaselineCatalog(root).peer_ips, {"1.2.3.4"})


class JournalAndNetworkTest(unittest.TestCase):
    def test_journal_writes_json_and_csv_and_remembers_decision(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            journal = SummaryJournal(root / "automatic", config(root))
            latency = summarize([block(0, 150), block(1, 160)], ())
            latency.update(
                {
                    "over_accept_threshold_count": 0,
                    "over_accept_threshold_percent": 0.0,
                    "over_stability_threshold_count": 0,
                    "over_stability_threshold_percent": 0.0,
                }
            )
            journal.append(
                {
                    "trigger": "hourly",
                    "decision": "accepted",
                    "peer_ip": "1.2.3.4",
                    "session_event_id": "event",
                    "connected_at": "2026-09-03T00:00:00Z",
                    "container_id": "container",
                    "evaluated_at": "2026-09-03T01:00:00Z",
                    "measurement": {
                        "started_at": "start",
                        "finished_at": "finish",
                        "duration_seconds": 600,
                        "first_height": 1,
                        "last_height": 2,
                        "max_sample_gap_seconds": 1,
                    },
                    "node_ingress_ms": latency,
                    "thresholds": {"accept_p50_ms": 165, "stability_p50_ms": 400},
                }
            )
            self.assertEqual(journal.latest_decision("1.2.3.4"), "accepted")
            saved = json.loads((root / "automatic" / "summary.json").read_text())
            self.assertEqual(saved["observation_count"], 1)
            csv_text = (root / "automatic" / "summary.csv").read_text()
            self.assertIn("1.2.3.4", csv_text)

    def test_socket_parser_returns_exact_outbound_peer(self) -> None:
        network = object.__new__(NodeNetwork)
        network.host_prefix = []
        network._run = lambda command: subprocess.CompletedProcess(  # type: ignore[method-assign]
            command, 0, "0 0 172.19.0.4:34056 74.63.207.14:4001\n", ""
        )
        self.assertEqual(network.peer_ip(123), "74.63.207.14")


if __name__ == "__main__":
    unittest.main()
