#!/usr/bin/env python3
"""Record the live ABCI peer associated with ranges of fast-applied blocks.

The Hyperliquid node binary does not put a peer address in
node_fast_block_times.  This sidecar reads Docker's json-file logs, keeps only
successful ``send_abci=false`` greetings, and binds each greeting to the first
fast-block record whose begin_block_wall_time is at or after the greeting.

The original timing files are read-only.  The output is append-only JSONL in
node_abci_peer_sessions/YYYYMMDD.
"""

import argparse
import calendar
import fcntl
import hashlib
import json
import os
import re
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple


PEER_RE = re.compile(
    r"successfully received greeting from peer,\s*"
    r"send_abci=(true|false)\s+Ip\(([^)]+)\)"
)
TIMESTAMP_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})"
    r"(?:\.(\d{1,9}))?(?:Z|\+00:00)?$"
)
DATE_FILE_RE = re.compile(r"^\d{8}$")


def log(message: str) -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    print(f"{now} {message}", flush=True)


def parse_utc_ns(value: str) -> int:
    """Parse the node/Docker UTC timestamp formats without losing nanoseconds."""
    match = TIMESTAMP_RE.fullmatch(value)
    if not match:
        raise ValueError(f"unsupported UTC timestamp: {value!r}")
    year, month, day, hour, minute, second = map(int, match.groups()[:6])
    fraction = (match.group(7) or "").ljust(9, "0")
    whole_seconds = calendar.timegm((year, month, day, hour, minute, second))
    return whole_seconds * 1_000_000_000 + int(fraction or "0")


def utc_date_key(timestamp_ns: int) -> str:
    seconds = timestamp_ns // 1_000_000_000
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y%m%d")


@dataclass(frozen=True)
class PeerEvent:
    event_id: str
    connected_at: str
    connected_at_ns: int
    peer_ip: str
    container_id: str


def parse_peer_event(log_record: dict, container_id: str) -> Optional[PeerEvent]:
    message = log_record.get("log")
    docker_time = log_record.get("time")
    if not isinstance(message, str) or not isinstance(docker_time, str):
        return None
    match = PEER_RE.search(message)
    if not match or match.group(1) != "false":
        return None

    connected_at_ns = parse_utc_ns(docker_time)
    peer_ip = match.group(2)
    identity = "\0".join((container_id, docker_time, peer_ip, "send_abci=false"))
    event_id = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]
    return PeerEvent(
        event_id=event_id,
        connected_at=docker_time,
        connected_at_ns=connected_at_ns,
        peer_ip=peer_ip,
        container_id=container_id,
    )


class DockerLogScanner:
    """Poll node json-file logs while surviving rotation and container recreation."""

    def __init__(self, containers_dir: Path, project: str, service: str) -> None:
        self.containers_dir = containers_dir
        self.project = project
        self.service = service
        self.offsets: Dict[Tuple[str, int, int], int] = {}

    def _node_container_dirs(self) -> Iterable[Path]:
        try:
            candidates = list(self.containers_dir.iterdir())
        except (FileNotFoundError, PermissionError) as exc:
            log(f"cannot inspect Docker container metadata: {exc}")
            return []

        matches: List[Path] = []
        for container_dir in candidates:
            config_path = container_dir / "config.v2.json"
            try:
                with config_path.open("r", encoding="utf-8") as handle:
                    config = json.load(handle)
                labels = config.get("Config", {}).get("Labels") or {}
            except (FileNotFoundError, PermissionError, json.JSONDecodeError, OSError):
                continue
            if (
                labels.get("com.docker.compose.project") == self.project
                and labels.get("com.docker.compose.service") == self.service
            ):
                matches.append(container_dir)
        return matches

    @staticmethod
    def _rotation_order(path: Path) -> Tuple[int, int]:
        # Docker rotates foo-json.log -> .1 -> .2.  Read the largest suffix first.
        name = path.name
        if name.endswith("-json.log"):
            return (1, 0)
        suffix = name.rsplit(".", 1)[-1]
        if suffix.isdigit():
            return (0, -int(suffix))
        return (0, 0)

    def _log_paths(self, container_dir: Path) -> List[Path]:
        container_id = container_dir.name
        paths = [
            path
            for path in container_dir.glob(f"{container_id}-json.log*")
            if not path.name.endswith(".gz")
        ]
        return sorted(paths, key=self._rotation_order)

    def scan(self) -> List[PeerEvent]:
        events: List[PeerEvent] = []
        for container_dir in self._node_container_dirs():
            container_id = container_dir.name
            for path in self._log_paths(container_dir):
                try:
                    stat_result = path.stat()
                except (FileNotFoundError, PermissionError, OSError):
                    continue
                cursor_key = (container_id, stat_result.st_dev, stat_result.st_ino)
                offset = self.offsets.get(cursor_key, 0)
                if stat_result.st_size < offset:
                    offset = 0
                try:
                    with path.open("rb") as handle:
                        handle.seek(offset)
                        while True:
                            line_start = handle.tell()
                            line = handle.readline()
                            if not line:
                                break
                            if not line.endswith(b"\n"):
                                # Docker has not completed this JSON record yet.
                                handle.seek(line_start)
                                break
                            try:
                                record = json.loads(line)
                                event = parse_peer_event(record, container_id)
                            except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
                                event = None
                            if event is not None:
                                events.append(event)
                        self.offsets[cursor_key] = handle.tell()
                except (FileNotFoundError, PermissionError, OSError):
                    continue
        return events


class FastBlockMatcher:
    """Incrementally find the first complete fast-block record after an event."""

    def __init__(self, fast_block_dir: Path) -> None:
        self.fast_block_dir = fast_block_dir
        self.positions: Dict[str, Dict[str, int]] = {}

    def _candidate_files(self, event: PeerEvent) -> List[Path]:
        event_date = utc_date_key(event.connected_at_ns)
        try:
            paths = list(self.fast_block_dir.iterdir())
        except (FileNotFoundError, PermissionError):
            return []
        return sorted(
            path
            for path in paths
            if path.is_file()
            and DATE_FILE_RE.fullmatch(path.name)
            and path.name >= event_date
        )

    def find(self, event: PeerEvent) -> Optional[dict]:
        event_positions = self.positions.setdefault(event.event_id, {})
        for path in self._candidate_files(event):
            path_key = str(path)
            offset = event_positions.get(path_key, 0)
            try:
                size = path.stat().st_size
                if size < offset:
                    offset = 0
                with path.open("rb") as handle:
                    handle.seek(offset)
                    while True:
                        line_start = handle.tell()
                        line = handle.readline()
                        if not line:
                            break
                        if not line.endswith(b"\n"):
                            handle.seek(line_start)
                            break
                        event_positions[path_key] = handle.tell()
                        try:
                            record = json.loads(line)
                            begin_time = record["begin_block_wall_time"]
                            begin_ns = parse_utc_ns(begin_time)
                            height = int(record["height"])
                        except (
                            json.JSONDecodeError,
                            KeyError,
                            TypeError,
                            ValueError,
                            UnicodeDecodeError,
                        ):
                            continue
                        if begin_ns >= event.connected_at_ns:
                            return {
                                "height": height,
                                "begin_block_wall_time": begin_time,
                            }
                    event_positions[path_key] = handle.tell()
            except (FileNotFoundError, PermissionError, OSError):
                continue
        return None

    def forget(self, event_id: str) -> None:
        self.positions.pop(event_id, None)


class SessionJournal:
    def __init__(self, output_dir: Path, owner_uid: int, owner_gid: int) -> None:
        self.output_dir = output_dir
        self.owner_uid = owner_uid
        self.owner_gid = owner_gid
        self.output_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self.output_dir, 0o755)
        self._chown(self.output_dir)
        self.known_event_ids = self._load_known_event_ids()

    def _chown(self, path: Path) -> None:
        try:
            os.chown(path, self.owner_uid, self.owner_gid)
        except PermissionError:
            pass

    def _load_known_event_ids(self) -> set:
        known = set()
        for path in sorted(self.output_dir.glob("[0-9]" * 8)):
            try:
                with path.open("r", encoding="utf-8") as handle:
                    for line in handle:
                        try:
                            event_id = json.loads(line).get("event_id")
                        except json.JSONDecodeError:
                            continue
                        if isinstance(event_id, str):
                            known.add(event_id)
            except (FileNotFoundError, PermissionError, OSError):
                continue
        return known

    def append(self, event: PeerEvent, first_block: dict) -> dict:
        record = {
            "schema_version": 1,
            "event_id": event.event_id,
            "connected_at": event.connected_at,
            "connected_at_ns": event.connected_at_ns,
            "peer_ip": event.peer_ip,
            "send_abci": False,
            "mode": "live_abci",
            "container_id": event.container_id,
            "first_height": first_block["height"],
            "first_begin_block_wall_time": first_block["begin_block_wall_time"],
            "first_begin_block_wall_time_ns": parse_utc_ns(
                first_block["begin_block_wall_time"]
            ),
            "boundary_method": "first_fast_block_at_or_after_peer_greeting",
            "recorded_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
                "+00:00", "Z"
            ),
        }
        date_key = utc_date_key(event.connected_at_ns)
        output_path = self.output_dir / date_key
        payload = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
        descriptor = os.open(output_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            os.write(descriptor, payload)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        os.chmod(output_path, 0o644)
        self._chown(output_path)
        self.known_event_ids.add(event.event_id)
        return record


class PeerRecorder:
    def __init__(
        self,
        scanner: DockerLogScanner,
        matcher: FastBlockMatcher,
        journal: SessionJournal,
    ) -> None:
        self.scanner = scanner
        self.matcher = matcher
        self.journal = journal
        self.pending: Dict[str, PeerEvent] = {}

    def poll(self) -> List[dict]:
        for event in self.scanner.scan():
            if event.event_id in self.journal.known_event_ids or event.event_id in self.pending:
                continue
            self.pending[event.event_id] = event
            log(
                "detected live ABCI peer "
                f"peer_ip={event.peer_ip} connected_at={event.connected_at} "
                f"container={event.container_id[:12]}"
            )

        written = []
        for event_id, event in sorted(
            list(self.pending.items()), key=lambda item: item[1].connected_at_ns
        ):
            first_block = self.matcher.find(event)
            if first_block is None:
                continue
            record = self.journal.append(event, first_block)
            written.append(record)
            del self.pending[event_id]
            self.matcher.forget(event_id)
            log(
                "recorded live ABCI peer session "
                f"peer_ip={event.peer_ip} first_height={first_block['height']} "
                f"first_begin_block_wall_time={first_block['begin_block_wall_time']}"
            )
        return written


def positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--containers-dir",
        type=Path,
        default=Path(os.environ.get("DOCKER_CONTAINERS_DIR", "/docker-containers")),
    )
    parser.add_argument(
        "--fast-block-dir",
        type=Path,
        default=Path(os.environ.get("FAST_BLOCK_DIR", "/fast-block-times")),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(os.environ.get("PEER_SESSION_DIR", "/peer-sessions")),
    )
    parser.add_argument(
        "--project",
        default=os.environ.get("COMPOSE_PROJECT", "hyperliquid-mainnet"),
    )
    parser.add_argument(
        "--service",
        default=os.environ.get("NODE_SERVICE", "node"),
    )
    parser.add_argument(
        "--poll-seconds",
        type=positive_float,
        default=float(os.environ.get("POLL_SECONDS", "0.5")),
    )
    parser.add_argument(
        "--owner-uid",
        type=int,
        default=int(os.environ.get("OUTPUT_UID", "10000")),
    )
    parser.add_argument(
        "--owner-gid",
        type=int,
        default=int(os.environ.get("OUTPUT_GID", "10000")),
    )
    parser.add_argument("--once", action="store_true")
    return parser.parse_args(argv)


def acquire_process_lock(output_dir: Path) -> int:
    output_dir.mkdir(parents=True, exist_ok=True)
    lock_path = output_dir / ".peer_recorder.lock"
    descriptor = os.open(lock_path, os.O_WRONLY | os.O_CREAT, 0o644)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(descriptor)
        raise RuntimeError(f"another peer recorder holds {lock_path}")
    return descriptor


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    lock_descriptor = acquire_process_lock(args.output_dir)
    # Keep this local descriptor open for the lifetime of main().  Its advisory
    # lock prevents overlapping recorder containers during a Compose recreate.

    stop_requested = False

    def request_stop(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    journal = SessionJournal(args.output_dir, args.owner_uid, args.owner_gid)
    recorder = PeerRecorder(
        scanner=DockerLogScanner(args.containers_dir, args.project, args.service),
        matcher=FastBlockMatcher(args.fast_block_dir),
        journal=journal,
    )
    log(
        "peer recorder started "
        f"project={args.project} service={args.service} "
        f"fast_block_dir={args.fast_block_dir} output_dir={args.output_dir}"
    )
    while not stop_requested:
        recorder.poll()
        if args.once:
            break
        time.sleep(args.poll_seconds)
    log("peer recorder stopped")
    os.close(lock_descriptor)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        log(f"fatal error: {exc}")
        raise
