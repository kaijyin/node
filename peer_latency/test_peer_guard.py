import configparser
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

from peer_guard import (
    DockerLogScanner,
    FastBlock,
    FastBlockMatcher,
    GuardConfig,
    NodeNetwork,
    PeerContext,
    PeerEvent,
    PeerGuard,
    PeerSession,
    PeerSessionJournal,
    PeerSessionRecorder,
    SummaryJournal,
    exact_trailing_window,
    load_blocks_since,
    max_gap_seconds,
    parse_peer_event,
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
        summary_dir=root / "automatic",
        compose_file=root / "compose.yml",
        deploy_script=root / "deploy_node.sh",
        lock_path=root / "guard.lock",
        minimum_samples=30,
        warmup_seconds=300,
        measurement_seconds=60,
        accept_p50_ms=165,
        fresh_deploy_p50_ms=30_000,
        max_sample_gap_seconds=5,
        sample_freshness_seconds=15,
        peer_wait_seconds=900,
        measurement_grace_seconds=180,
        check_timeout_seconds=21600,
        poll_seconds=2,
    )


class TimerConfigurationTest(unittest.TestCase):
    def test_systemd_timer_checks_every_fifteen_minutes(self) -> None:
        path = Path(__file__).parent / "systemd" / "hyperliquid-peer-guard.timer"
        unit = configparser.ConfigParser()
        self.assertEqual(unit.read(path), [str(path)])
        self.assertEqual(unit["Timer"]["OnActiveSec"], "15min")
        self.assertEqual(unit["Timer"]["OnUnitActiveSec"], "15min")
        self.assertEqual(unit["Timer"]["AccuracySec"], "1s")
        self.assertEqual(unit["Timer"]["Unit"], "hyperliquid-peer-guard.service")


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

    def test_only_live_abci_greetings_are_parsed(self) -> None:
        initial = {
            "time": "2026-09-01T17:08:50.555370345Z",
            "log": "successfully received greeting from peer, send_abci=true Ip(1.2.3.4)\n",
        }
        live = {
            "time": "2026-09-01T17:10:57.329304572Z",
            "log": "successfully received greeting from peer, send_abci=false Ip(18.177.48.91)\n",
        }
        self.assertIsNone(parse_peer_event(initial, "abc"))
        event = parse_peer_event(live, "abc")
        self.assertIsNotNone(event)
        assert event is not None
        self.assertEqual(event.peer_ip, "18.177.48.91")

    def test_matcher_waits_for_complete_first_record_after_greeting(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fast_dir = Path(temporary)
            path = fast_dir / "20260901"
            before = {
                "height": 10,
                "begin_block_wall_time": "2026-09-01T17:10:57.300000000",
            }
            after = {
                "height": 11,
                "begin_block_wall_time": "2026-09-01T17:10:57.400000000",
            }
            path.write_bytes((json.dumps(before) + "\n").encode() + b'{"height":11')
            event = PeerEvent(
                "event",
                "2026-09-01T17:10:57.329304572Z",
                parse_utc_ns("2026-09-01T17:10:57.329304572Z"),
                "18.177.48.91",
                "c",
            )
            matcher = FastBlockMatcher(fast_dir)
            self.assertIsNone(matcher.find(event))
            with path.open("ab") as handle:
                handle.write(
                    b',"begin_block_wall_time":"2026-09-01T17:10:57.400000000"}\n'
                )
            self.assertEqual(matcher.find(event), after)

    def test_recorder_scans_docker_log_and_appends_session(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            containers = root / "containers"
            fast = root / "fast"
            output = root / "sessions"
            container_id = "a" * 64
            container_dir = containers / container_id
            container_dir.mkdir(parents=True)
            fast.mkdir()
            docker_config = {
                "Config": {
                    "Labels": {
                        "com.docker.compose.project": "hyperliquid-mainnet",
                        "com.docker.compose.service": "node",
                    }
                }
            }
            (container_dir / "config.v2.json").write_text(
                json.dumps(docker_config), encoding="utf-8"
            )
            docker_record = {
                "time": "2026-09-01T17:10:57.329304572Z",
                "stream": "stdout",
                "log": "successfully received greeting from peer, send_abci=false Ip(18.177.48.91)\n",
            }
            log_path = container_dir / f"{container_id}-json.log"
            log_path.write_text(json.dumps(docker_record) + "\n", encoding="utf-8")
            first_block = {
                "height": 1131850001,
                "begin_block_wall_time": "2026-09-01T17:10:57.900000000",
            }
            (fast / "20260901").write_text(
                json.dumps(first_block) + "\n", encoding="utf-8"
            )

            recorder = PeerSessionRecorder(
                DockerLogScanner(containers, "hyperliquid-mainnet", "node"),
                FastBlockMatcher(fast),
                PeerSessionJournal(output, os.getuid(), os.getgid()),
            )
            written = recorder.poll()
            self.assertEqual(len(written), 1)
            self.assertEqual(written[0]["peer_ip"], "18.177.48.91")
            self.assertEqual(written[0]["first_height"], 1131850001)
            self.assertEqual(len(recorder.poll()), 0)
            self.assertEqual(len((output / "20260901").read_text().splitlines()), 1)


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


class PeerGuardFlowTest(unittest.TestCase):
    @staticmethod
    def context(peer_ip: str, event_id: str) -> PeerContext:
        session = PeerSession(
            event_id=event_id,
            peer_ip=peer_ip,
            connected_at="2026-09-03T00:00:00Z",
            connected_at_ns=parse_utc_ns("2026-09-03T00:00:00Z"),
            first_height=1,
            first_begin_block_wall_time="2026-09-03T00:00:00Z",
            first_begin_ns=parse_utc_ns("2026-09-03T00:00:00Z"),
            container_id="container",
        )
        return PeerContext(peer_ip, "container", 123, session)

    def test_replacement_peer_is_checked_without_another_warmup(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guard = object.__new__(PeerGuard)
            guard.config = config(root)
            contexts = iter(
                (
                    self.context("1.1.1.1", "first"),
                    self.context("2.2.2.2", "second"),
                )
            )
            guard.wait_for_context = lambda _deadline, _minimum=0: next(contexts)
            warmups = []
            guard.wait_for_warmup = lambda peer_context, _deadline: (
                warmups.append(peer_context.peer_ip) or True
            )
            guard.wait_for_measurement = lambda _context, _deadline: [
                block(0, 100),
                block(60, 100),
            ]
            guard.context_is_current = lambda _context: True

            observations = []

            def observe(trigger, peer_context, _blocks):
                observations.append((trigger, peer_context.peer_ip))
                decision = "rejected" if peer_context.peer_ip == "1.1.1.1" else "accepted"
                latency_ms = 200 if decision == "rejected" else 100
                action = "switch_peer" if decision == "rejected" else "keep_peer"
                return {
                    "decision": decision,
                    "action": action,
                    "node_ingress_ms": {
                        "p50_ms": latency_ms,
                        "mean_ms": latency_ms,
                    },
                }

            guard.observation = observe

            class FakeNetwork:
                def __init__(self) -> None:
                    self.closed = []

                def close_peer(self, peer_ip: str) -> bool:
                    self.closed.append(peer_ip)
                    return True

            guard.network = FakeNetwork()
            guard.journal = type(
                "FakeJournal", (), {"latest_observation": lambda _self: None}
            )()
            guard.config = GuardConfig(**{**guard.config.__dict__, "poll_seconds": 0.0001})

            self.assertEqual(guard.hourly(initial=True), 0)
            self.assertEqual(guard.network.closed, ["1.1.1.1"])
            self.assertEqual(warmups, ["1.1.1.1"])
            self.assertEqual(
                observations,
                [("deployment_initial", "1.1.1.1"), ("deployment_initial", "2.2.2.2")],
            )

    def test_observation_uses_p50_instead_of_mean(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))

            class FakeJournal:
                @staticmethod
                def append(record):
                    return record

            guard.journal = FakeJournal()
            result = guard.observation(
                "hourly",
                self.context("1.1.1.1", "event"),
                [block(index, latency) for index, latency in enumerate((100, 100, 100, 400))],
            )
            self.assertEqual(result["node_ingress_ms"]["p50_ms"], 100)
            self.assertEqual(result["node_ingress_ms"]["mean_ms"], 175)
            self.assertEqual(result["decision"], "accepted")
            self.assertEqual(result["action"], "keep_peer")
            self.assertEqual(
                result["thresholds"],
                {"accept_p50_ms": 165, "fresh_deploy_p50_ms": 30_000},
            )

    def test_observation_requests_fresh_deploy_when_p50_exceeds_thirty_seconds(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            guard.journal = type(
                "FakeJournal", (), {"append": lambda _self, record: record}
            )()
            result = guard.observation(
                "hourly",
                self.context("1.1.1.1", "event"),
                [block(0, 31_000), block(60, 31_000)],
            )
            self.assertEqual(result["decision"], "rejected")
            self.assertEqual(result["action"], "fresh_deploy")

    def test_measurement_uses_latest_complete_minute(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            current = self.context("1.1.1.1", "event")
            values = [block(second, 100, second) for second in range(121)]
            guard.context_is_current = lambda _context: True
            guard.blocks_since = lambda _context, _lower: values
            guard.fresh = lambda _block: True

            result = guard.wait_for_measurement(current, time.monotonic() + 1)
            self.assertIsNotNone(result)
            assert result is not None
            self.assertEqual(result[0].height, 60)
            self.assertEqual(result[-1].height, 120)

    def test_regular_hourly_check_never_warms_up(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            current = self.context("1.1.1.1", "accepted-session")
            guard.wait_for_context = lambda _deadline, _minimum=0: current
            warmups = []
            guard.wait_for_warmup = lambda _context, _deadline: (
                warmups.append("unexpected") or True
            )
            guard.wait_for_measurement = lambda _context, _deadline: [
                block(0, 100),
                block(60, 100),
            ]
            guard.context_is_current = lambda _context: True
            guard.observation = lambda _trigger, _context, _blocks: {
                "decision": "accepted",
                "action": "keep_peer",
                "node_ingress_ms": {"p50_ms": 100, "mean_ms": 100},
            }
            guard.network = type("FakeNetwork", (), {})()

            self.assertEqual(guard.hourly(), 0)
            self.assertEqual(warmups, [])

    def test_extreme_mean_runs_fresh_deploy_then_warms_up(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            contexts = iter(
                (
                    self.context("1.1.1.1", "stale"),
                    self.context("2.2.2.2", "fresh"),
                )
            )
            guard.wait_for_context = lambda _deadline, _minimum=0: next(contexts)
            warmups = []
            guard.wait_for_warmup = lambda peer_context, _deadline: (
                warmups.append(peer_context.peer_ip) or True
            )
            guard.wait_for_measurement = lambda _context, _deadline: [
                block(0, 100),
                block(60, 100),
            ]
            guard.context_is_current = lambda _context: True
            observations = []

            def observe(trigger, peer_context, _blocks):
                observations.append((trigger, peer_context.peer_ip))
                if peer_context.peer_ip == "1.1.1.1":
                    return {
                        "decision": "rejected",
                        "action": "fresh_deploy",
                        "node_ingress_ms": {"p50_ms": 31_000, "mean_ms": 31_000},
                    }
                return {
                    "decision": "accepted",
                    "action": "keep_peer",
                    "node_ingress_ms": {"p50_ms": 100, "mean_ms": 100},
                }

            guard.observation = observe
            fresh_deploys = []
            guard.run_fresh_deploy = lambda _deadline: fresh_deploys.append(True)
            guard.network = type("FakeNetwork", (), {})()

            self.assertEqual(guard.hourly(), 0)
            self.assertEqual(fresh_deploys, [True])
            self.assertEqual(warmups, ["2.2.2.2"])
            self.assertEqual(
                observations,
                [("hourly", "1.1.1.1"), ("fresh_redeploy", "2.2.2.2")],
            )

    def test_fresh_deploy_forces_state_and_skips_recursive_guard(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "deploy_node.sh"
            script.write_text(
                "#!/bin/sh\n"
                "test \"$HL_DEPLOY_FORCE_FRESH_STATE\" = 1 &&\n"
                "test \"$HL_DEPLOY_RECREATE\" = 1 &&\n"
                "test \"$HL_PEER_GUARD_ENABLED\" = 1 &&\n"
                "test \"$HL_PEER_GUARD_DEPLOY_CHECK\" = 0\n",
                encoding="utf-8",
            )
            script.chmod(0o755)
            guard = object.__new__(PeerGuard)
            guard.config = config(root)

            class FakeNetwork:
                invalidated = False

                def invalidate_identity(self):
                    self.invalidated = True

            guard.network = FakeNetwork()
            guard.run_fresh_deploy(time.monotonic() + 5)
            self.assertTrue(guard.network.invalidated)


class JournalAndNetworkTest(unittest.TestCase):
    def test_journal_writes_only_json_and_preserves_history(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            journal = SummaryJournal(root / "automatic", config(root))
            latency = summarize([block(0, 150), block(1, 160)], ())
            latency.update(
                {
                    "over_accept_threshold_count": 0,
                    "over_accept_threshold_percent": 0.0,
                    "over_fresh_deploy_threshold_count": 0,
                    "over_fresh_deploy_threshold_percent": 0.0,
                }
            )
            record = journal.append(
                {
                    "trigger": "hourly",
                    "decision": "accepted",
                    "action": "keep_peer",
                    "peer_ip": "1.2.3.4",
                    "session_event_id": "event",
                    "connected_at": "2026-09-03T00:00:00Z",
                    "container_id": "container",
                    "evaluated_at": "2026-09-03T01:00:00Z",
                    "measurement": {
                        "started_at": "start",
                        "finished_at": "finish",
                        "duration_seconds": 60,
                        "first_height": 1,
                        "last_height": 2,
                        "max_sample_gap_seconds": 1,
                    },
                    "node_ingress_ms": latency,
                    "thresholds": {
                        "accept_p50_ms": 165,
                        "fresh_deploy_p50_ms": 30_000,
                    },
                }
            )
            saved = json.loads((root / "automatic" / "summary.json").read_text())
            self.assertEqual(saved["schema_version"], 5)
            self.assertEqual(saved["observation_count"], 1)
            self.assertEqual(saved["observations"], [record])
            reopened = SummaryJournal(root / "automatic", config(root))
            self.assertEqual(reopened.latest_observation(), record)
            next_record = reopened.append(
                {key: value for key, value in record.items() if key != "sequence"}
            )
            saved = json.loads((root / "automatic" / "summary.json").read_text())
            self.assertEqual(next_record["sequence"], 2)
            self.assertEqual(saved["observation_count"], 2)
            self.assertEqual(saved["observations"], [record, next_record])
            self.assertEqual(
                {path.name for path in (root / "automatic").iterdir()},
                {"summary.json"},
            )

    def test_socket_parser_returns_exact_outbound_peer(self) -> None:
        network = object.__new__(NodeNetwork)
        network.host_prefix = []
        network._run = lambda command: subprocess.CompletedProcess(  # type: ignore[method-assign]
            command, 0, "0 0 172.19.0.4:34056 74.63.207.14:4001\n", ""
        )
        self.assertEqual(network.peer_ip(123), "74.63.207.14")

    def test_cached_node_identity_checks_namespace_with_host_privileges(self) -> None:
        network = object.__new__(NodeNetwork)
        network.host_prefix = ["sudo", "-n"]
        network._cached_identity = ("container", 123)
        commands = []

        def run(command, check=True):
            commands.append((command, check))
            return subprocess.CompletedProcess(command, 0, "", "")

        network._run = run  # type: ignore[method-assign]
        self.assertEqual(network.node_identity(), ("container", 123))
        self.assertEqual(
            commands,
            [(["sudo", "-n", "test", "-e", "/proc/123/ns/net"], False)],
        )


if __name__ == "__main__":
    unittest.main()
