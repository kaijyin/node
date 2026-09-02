import json
import os
import tempfile
import unittest
from pathlib import Path

from peer_recorder.peer_recorder import (
    DockerLogScanner,
    FastBlockMatcher,
    PeerEvent,
    PeerRecorder,
    SessionJournal,
    parse_peer_event,
    parse_utc_ns,
)


class PeerRecorderTests(unittest.TestCase):
    def test_timestamp_parser_preserves_nanoseconds(self):
        self.assertEqual(
            parse_utc_ns("1970-01-01T00:00:01.123456789Z"), 1_123_456_789
        )
        self.assertEqual(
            parse_utc_ns("1970-01-01T00:00:01.123456789"), 1_123_456_789
        )

    def test_only_live_abci_greetings_are_parsed(self):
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
        self.assertEqual(event.peer_ip, "18.177.48.91")

    def test_matcher_waits_for_complete_first_record_after_greeting(self):
        with tempfile.TemporaryDirectory() as temporary_dir:
            fast_dir = Path(temporary_dir)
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
                "event", "2026-09-01T17:10:57.329304572Z",
                parse_utc_ns("2026-09-01T17:10:57.329304572Z"), "18.177.48.91", "c"
            )
            matcher = FastBlockMatcher(fast_dir)
            self.assertIsNone(matcher.find(event))
            with path.open("ab") as handle:
                handle.write(
                    (',"begin_block_wall_time":"2026-09-01T17:10:57.400000000"}\n').encode()
                )
            self.assertEqual(matcher.find(event), after)

    def test_end_to_end_scans_docker_log_and_appends_session(self):
        with tempfile.TemporaryDirectory() as temporary_dir:
            root = Path(temporary_dir)
            containers = root / "containers"
            fast = root / "fast"
            output = root / "sessions"
            container_id = "a" * 64
            container_dir = containers / container_id
            container_dir.mkdir(parents=True)
            fast.mkdir()
            config = {
                "Config": {"Labels": {
                    "com.docker.compose.project": "hyperliquid-mainnet",
                    "com.docker.compose.service": "node",
                }}
            }
            (container_dir / "config.v2.json").write_text(json.dumps(config))
            docker_record = {
                "time": "2026-09-01T17:10:57.329304572Z",
                "stream": "stdout",
                "log": "successfully received greeting from peer, send_abci=false Ip(18.177.48.91)\n",
            }
            log_path = container_dir / f"{container_id}-json.log"
            log_path.write_text(json.dumps(docker_record) + "\n")
            block = {
                "height": 1131850001,
                "begin_block_wall_time": "2026-09-01T17:10:57.900000000",
            }
            (fast / "20260901").write_text(json.dumps(block) + "\n")

            recorder = PeerRecorder(
                DockerLogScanner(containers, "hyperliquid-mainnet", "node"),
                FastBlockMatcher(fast),
                SessionJournal(output, os.getuid(), os.getgid()),
            )
            written = recorder.poll()
            self.assertEqual(len(written), 1)
            self.assertEqual(written[0]["peer_ip"], "18.177.48.91")
            self.assertEqual(written[0]["first_height"], 1131850001)
            self.assertEqual(
                written[0]["connected_at_ns"],
                parse_utc_ns("2026-09-01T17:10:57.329304572Z"),
            )
            self.assertEqual(len(recorder.poll()), 0)
            self.assertEqual(len((output / "20260901").read_text().splitlines()), 1)


if __name__ == "__main__":
    unittest.main()
