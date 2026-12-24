#!/usr/bin/env python3
"""Record and keep the Hyperliquid node on a low-latency live ABCI peer.

With a single configured root, no reserved alternatives and discovery disabled,
the guard only records health. Peer selection and redeployment rules below
apply when alternatives are configured.

The ``record`` command continuously associates peer greetings with the first
subsequent fast block. Only a fresh node deployment receives five minutes of
free catch-up. Every normal check reads the latest complete, unfiltered window
directly from node_fast_block_times. Each observation also records all blocks
since the previous check, normally fifteen minutes, including apply latency.
Root peers participate in latency selection when enforcement is enabled. Once blocks are
stable, missing/stale raw mempool receipts rotate any peer, including roots,
unless override_peer_guard_config.json makes mempool optional.
When fresh deployment is enabled, consensus lag of at least twelve minutes
triggers recovery even if block output has stopped.
"""

from __future__ import annotations

import argparse
import calendar
import fcntl
import hashlib
import ipaddress
import json
import math
import os
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple


NS_PER_SECOND = 1_000_000_000
NS_PER_MILLISECOND = 1_000_000
DEFAULT_CHECK_INTERVAL_SECONDS = 900
DATE_FILE_RE = re.compile(r"^\d{8}$")
IPV4_ENDPOINT_RE = re.compile(r"^(?P<host>\d{1,3}(?:\.\d{1,3}){3}):(?P<port>\d+)$")
PEER_GREETING_RE = re.compile(
    r"successfully received greeting from peer,\s*"
    r"send_abci=(true|false)\s+Ip\(([^)]+)\)"
)

SCRIPT_DIR = Path(__file__).resolve().parent
NODE_DIR = SCRIPT_DIR.parent
WORKSPACE_DIR = NODE_DIR.parent
DEFAULT_GOSSIP_CONFIG = WORKSPACE_DIR / "override_gossip_config.json"
DEPLOY_LOCK_PATH = Path("/tmp/hyperliquid-node-deploy.lock")


class GuardError(RuntimeError):
    """A condition that prevents a safe peer decision."""


class ConsensusLagExceeded(GuardError):
    def __init__(self, snapshot: Dict[str, Any]) -> None:
        self.snapshot = snapshot
        super().__init__(f"local consensus lag reached {snapshot['lag_seconds']:.1f}s")


def log(message: str) -> None:
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    print(f"{timestamp} {message}", flush=True)


def utc_iso(timestamp_ns: Optional[int] = None) -> str:
    if timestamp_ns is None:
        value = datetime.now(timezone.utc)
    else:
        value = datetime.fromtimestamp(timestamp_ns / NS_PER_SECOND, timezone.utc)
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def parse_utc_ns(value: str) -> int:
    """Parse the node's UTC timestamps without losing nanoseconds."""
    if len(value) < 19 or value[4] != "-" or value[7] != "-" or value[10] != "T":
        raise ValueError(f"unsupported UTC timestamp: {value!r}")
    whole_seconds = calendar.timegm(
        (
            int(value[0:4]),
            int(value[5:7]),
            int(value[8:10]),
            int(value[11:13]),
            int(value[14:16]),
            int(value[17:19]),
        )
    )
    fraction = ""
    if len(value) > 19 and value[19] == ".":
        for character in value[20:]:
            if not character.isdigit():
                break
            fraction += character
    return whole_seconds * NS_PER_SECOND + int(fraction[:9].ljust(9, "0") or "0")


def utc_date_key(timestamp_ns: int) -> str:
    seconds = timestamp_ns // NS_PER_SECOND
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y%m%d")


@dataclass(frozen=True)
class PeerEvent:
    event_id: str
    connected_at: str
    connected_at_ns: int
    peer_ip: str
    container_id: str


def parse_peer_event(log_record: Dict[str, Any], container_id: str) -> Optional[PeerEvent]:
    message = log_record.get("log")
    docker_time = log_record.get("time")
    if not isinstance(message, str) or not isinstance(docker_time, str):
        return None
    match = PEER_GREETING_RE.search(message)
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


def env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    value = default if raw is None else float(raw)
    if value <= 0:
        raise GuardError(f"{name} must be positive, got {value}")
    return value


def env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    value = default if raw is None else int(raw)
    if value <= 0:
        raise GuardError(f"{name} must be positive, got {value}")
    return value


def env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name, "1" if default else "0")
    if raw not in {"0", "1"}:
        raise GuardError(f"{name} must be 0 or 1")
    return raw == "1"


def load_peer_policy(path: Path) -> Tuple[frozenset[str], bool]:
    """Determine configured alternatives, not just the currently connected peer."""
    try:
        with path.open("r", encoding="utf-8") as source:
            payload = json.load(source)
    except FileNotFoundError as exc:
        raise GuardError(f"gossip configuration is missing: {path}") from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise GuardError(f"cannot read gossip configuration {path}: {exc}") from exc

    roots = payload.get("root_node_ips") if isinstance(payload, dict) else None
    if not isinstance(roots, list) or not roots:
        raise GuardError(
            f"gossip configuration must contain a non-empty root_node_ips array: {path}"
        )

    peer_ips: set[str] = set()
    for index, item in enumerate(roots):
        peer_ip = item.get("Ip") if isinstance(item, dict) else None
        if not isinstance(peer_ip, str) or not peer_ip.strip():
            raise GuardError(
                f"invalid root_node_ips[{index}].Ip in gossip configuration: {path}"
            )
        peer_ips.add(peer_ip.strip())
    pinned = (len(peer_ips) == 1 and payload.get("try_new_peers") is False
              and not payload.get("reserved_peer_ips"))
    return frozenset(peer_ips), pinned


def load_root_peer_ips(path: Path) -> frozenset[str]:
    return load_peer_policy(path)[0]


def load_guard_policy(path: Path) -> Tuple[bool, bool]:
    """Return require_mempool and record_only, preserving defaults on older hosts."""
    try:
        settings = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return True, False
    except (OSError, ValueError) as exc:
        raise GuardError(f"cannot read guard configuration {path}: {exc}") from exc
    required = settings.get("require_mempool", True) if isinstance(settings, dict) else None
    if not isinstance(required, bool):
        raise GuardError(f"require_mempool must be a boolean in {path}")
    record_only = settings.get("record_only", False)
    if not isinstance(record_only, bool):
        raise GuardError(f"record_only must be a boolean in {path}")
    return required, record_only


@dataclass(frozen=True)
class GuardConfig:
    data_dir: Path
    summary_dir: Path
    compose_file: Path
    deploy_script: Path
    lock_path: Path
    minimum_samples: int
    warmup_seconds: float
    measurement_seconds: float
    accept_p50_ms: float
    fresh_deploy_p50_ms: float
    max_sample_gap_seconds: float
    sample_freshness_seconds: float
    peer_wait_seconds: float
    measurement_grace_seconds: float
    check_timeout_seconds: float
    poll_seconds: float
    accept_p50_strict: bool = False
    accept_mean_ms: Optional[float] = None
    switch_only: bool = False
    gossip_config: Path = DEFAULT_GOSSIP_CONFIG
    root_peer_ips: frozenset[str] = frozenset()
    pinned_root: bool = False
    consensus_state_path: Optional[Path] = None
    max_consensus_lag_seconds: float = 720.0
    fresh_deploy_cooldown_seconds: float = 900.0
    mempool_stale_seconds: float = 30.0
    enforce_root_latency: bool = False
    stability_p50_ms: Optional[float] = None
    stability_seconds: float = 60.0
    stability_timeout_seconds: float = 120.0
    persist_rejections: bool = False
    rejected_peers_path: Optional[Path] = None
    require_mempool: bool = True
    record_only: bool = False

    def __post_init__(self) -> None:
        if self.accept_mean_ms is not None and (
            not math.isfinite(self.accept_mean_ms) or self.accept_mean_ms <= 0
        ):
            raise GuardError("mean acceptance threshold must be positive and finite")
        if self.fresh_deploy_p50_ms <= self.accept_p50_ms:
            raise GuardError(
                "fresh-deploy latency threshold must be greater than the "
                "accepted-peer threshold"
            )
        if (
            not math.isfinite(self.max_consensus_lag_seconds)
            or self.max_consensus_lag_seconds <= 0
        ):
            raise GuardError("consensus lag threshold must be positive and finite")
        if (
            not math.isfinite(self.fresh_deploy_cooldown_seconds)
            or self.fresh_deploy_cooldown_seconds <= 0
        ):
            raise GuardError("fresh-deploy cooldown must be positive and finite")
        if not math.isfinite(self.mempool_stale_seconds) or self.mempool_stale_seconds <= 0:
            raise GuardError("mempool freshness threshold must be positive and finite")
        for value in (self.stability_seconds, self.stability_timeout_seconds):
            if not math.isfinite(value) or value <= 0:
                raise GuardError("stability durations must be positive and finite")
        if self.stability_p50_ms is not None and (
            not math.isfinite(self.stability_p50_ms) or self.stability_p50_ms <= 0
        ):
            raise GuardError("stability P50 must be positive and finite")

    @property
    def monitor_only(self) -> bool:
        return self.pinned_root or self.record_only

    @property
    def root_peer_mode(self) -> str:
        if self.monitor_only:
            return "monitor_only"
        if self.enforce_root_latency or self.persist_rejections:
            return "latency_enforced"
        return "measure_and_keep"

    def rejects_mempool(self, status: Optional[str]) -> bool:
        return self.require_mempool and (
            status in {"missing", "stale"} or
            (self.stability_p50_ms is not None and status not in {None, "healthy"})
        )

    @classmethod
    def from_environment(cls) -> "GuardConfig":
        gossip_config = Path(
            os.environ.get("HL_GOSSIP_CONFIG", DEFAULT_GOSSIP_CONFIG)
        )
        roots, pinned = load_peer_policy(gossip_config)
        require_mempool, record_only = load_guard_policy(
            gossip_config.with_name("override_peer_guard_config.json")
        )
        return cls(
            data_dir=Path(os.environ.get("HL_DATA_DIR", NODE_DIR / "data")),
            summary_dir=Path(
                os.environ.get(
                    "HL_PEER_GUARD_SUMMARY_DIR",
                    SCRIPT_DIR / "analysis" / "summaries" / "automatic_peer_guard",
                )
            ),
            compose_file=Path(
                os.environ.get("HL_PEER_GUARD_COMPOSE_FILE", NODE_DIR / "docker-compose.yml")
            ),
            gossip_config=gossip_config,
            root_peer_ips=roots,
            pinned_root=pinned,
            require_mempool=require_mempool,
            record_only=record_only,
            switch_only=env_bool("HL_PEER_GUARD_SWITCH_ONLY", False),
            deploy_script=Path(
                os.environ.get("HL_PEER_GUARD_DEPLOY_SCRIPT", NODE_DIR / "deploy_node.sh")
            ),
            lock_path=Path(
                os.environ.get(
                    "HL_PEER_GUARD_LOCK_PATH", "/tmp/hyperliquid-peer-guard.lock"
                )
            ),
            minimum_samples=env_int("HL_PEER_GUARD_MINIMUM_SAMPLES", 30),
            warmup_seconds=env_float("HL_PEER_GUARD_WARMUP_SECONDS", 300.0),
            measurement_seconds=env_float(
                "HL_PEER_GUARD_MEASUREMENT_SECONDS", 60.0
            ),
            accept_p50_ms=env_float("HL_PEER_GUARD_ACCEPT_P50_MS", 165.0),
            fresh_deploy_p50_ms=env_float(
                "HL_PEER_GUARD_FRESH_DEPLOY_P50_MS", 30_000.0
            ),
            max_sample_gap_seconds=env_float(
                "HL_PEER_GUARD_MAX_SAMPLE_GAP_SECONDS", 5.0
            ),
            sample_freshness_seconds=env_float(
                "HL_PEER_GUARD_SAMPLE_FRESHNESS_SECONDS", 15.0
            ),
            peer_wait_seconds=env_float("HL_PEER_GUARD_PEER_WAIT_SECONDS", 900.0),
            measurement_grace_seconds=env_float(
                "HL_PEER_GUARD_MEASUREMENT_GRACE_SECONDS", 180.0
            ),
            check_timeout_seconds=env_float(
                "HL_PEER_GUARD_CHECK_TIMEOUT_SECONDS", 21600.0
            ),
            poll_seconds=env_float("HL_PEER_GUARD_POLL_SECONDS", 2.0),
            consensus_state_path=Path(
                os.environ.get(
                    "HL_PEER_GUARD_CONSENSUS_STATE_PATH",
                    NODE_DIR / "hyperliquid_data" / "visor_abci_state.json",
                )
            ),
            max_consensus_lag_seconds=env_float(
                "HL_PEER_GUARD_MAX_CONSENSUS_LAG_SECONDS", 720.0
            ),
            fresh_deploy_cooldown_seconds=env_float(
                "HL_PEER_GUARD_FRESH_DEPLOY_COOLDOWN_SECONDS", 900.0
            ),
            mempool_stale_seconds=env_float("HL_PEER_GUARD_MEMPOOL_STALE_SECONDS", 30.0),
            accept_p50_strict=env_bool("HL_PEER_GUARD_ACCEPT_P50_STRICT", False),
            enforce_root_latency=env_bool("HL_PEER_GUARD_ENFORCE_ROOT_LATENCY", False),
            stability_p50_ms=(env_float("HL_PEER_GUARD_STABILITY_P50_MS", 300.0)
                if "HL_PEER_GUARD_STABILITY_P50_MS" in os.environ else None),
            stability_seconds=env_float("HL_PEER_GUARD_STABILITY_SECONDS", 60.0),
            stability_timeout_seconds=env_float("HL_PEER_GUARD_STABILITY_TIMEOUT_SECONDS", 120.0),
            persist_rejections=env_bool("HL_PEER_GUARD_PERSIST_REJECTIONS", False),
            rejected_peers_path=(Path(os.environ["HL_PEER_GUARD_REJECTED_PEERS_PATH"])
                if "HL_PEER_GUARD_REJECTED_PEERS_PATH" in os.environ else None),
        )


@dataclass(frozen=True)
class PeerSession:
    event_id: str
    peer_ip: str
    connected_at: str
    connected_at_ns: int
    first_height: int
    first_begin_block_wall_time: str
    first_begin_ns: int
    container_id: str

    @classmethod
    def from_record(cls, record: Dict[str, Any]) -> "PeerSession":
        first_time = str(record["first_begin_block_wall_time"])
        return cls(
            event_id=str(record["event_id"]),
            peer_ip=str(record["peer_ip"]),
            connected_at=str(record["connected_at"]),
            connected_at_ns=int(record["connected_at_ns"]),
            first_height=int(record["first_height"]),
            first_begin_block_wall_time=first_time,
            first_begin_ns=int(
                record.get("first_begin_block_wall_time_ns")
                or parse_utc_ns(first_time)
            ),
            container_id=str(record.get("container_id", "")),
        )


@dataclass(frozen=True)
class FastBlock:
    height: int
    block_time: str
    begin_block_wall_time: str
    begin_ns: int
    ingress_ns: int
    apply_ns: Optional[int] = None

    @classmethod
    def from_record(cls, record: Dict[str, Any]) -> "FastBlock":
        block_time = str(record["block_time"])
        begin_time = str(record["begin_block_wall_time"])
        begin_ns = parse_utc_ns(begin_time)
        # Older records can lack apply_duration. Keep their ingress sample and
        # report missing apply samples instead of inventing zero latency.
        apply_ns = None
        try:
            apply_seconds = float(record["apply_duration"])
            if math.isfinite(apply_seconds) and apply_seconds >= 0:
                apply_ns = round(apply_seconds * NS_PER_SECOND)
        except (KeyError, TypeError, ValueError, OverflowError):
            pass
        return cls(
            height=int(record["height"]),
            block_time=block_time,
            begin_block_wall_time=begin_time,
            begin_ns=begin_ns,
            ingress_ns=begin_ns - parse_utc_ns(block_time),
            apply_ns=apply_ns,
        )


@dataclass(frozen=True)
class PeerContext:
    peer_ip: str
    container_id: str
    node_pid: int
    session: PeerSession


def json_date_paths(directory: Path) -> List[Path]:
    try:
        entries = list(directory.iterdir())
    except FileNotFoundError:
        return []
    return sorted(
        path for path in entries if path.is_file() and DATE_FILE_RE.fullmatch(path.name)
    )


def reverse_lines(path: Path, chunk_size: int = 1024 * 1024) -> Iterator[bytes]:
    """Yield complete lines from an append-only file, newest first."""
    with path.open("rb") as source:
        source.seek(0, os.SEEK_END)
        position = source.tell()
        suffix = b""
        while position > 0:
            read_size = min(chunk_size, position)
            position -= read_size
            source.seek(position)
            payload = source.read(read_size) + suffix
            parts = payload.split(b"\n")
            suffix = parts[0]
            for raw in reversed(parts[1:]):
                if raw.strip():
                    yield raw
        if suffix.strip():
            yield suffix


def load_blocks_since(
    fast_block_dir: Path, lower_ns: int, upper_ns: Optional[int] = None
) -> List[FastBlock]:
    """Read only the recent suffix needed for a latency window."""
    blocks: List[FastBlock] = []
    stop_older_files = False
    for path in reversed(json_date_paths(fast_block_dir)):
        if stop_older_files:
            break
        saw_older = False
        for raw in reverse_lines(path):
            try:
                record = json.loads(raw)
                block = FastBlock.from_record(record)
            except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError):
                continue
            if upper_ns is not None and block.begin_ns > upper_ns:
                continue
            if block.begin_ns < lower_ns:
                saw_older = True
                break
            blocks.append(block)
        if saw_older:
            stop_older_files = True
    blocks.sort(key=lambda item: (item.begin_ns, item.height))
    return blocks


def load_sessions(session_dir: Path) -> List[PeerSession]:
    sessions: List[PeerSession] = []
    for path in json_date_paths(session_dir):
        try:
            source = path.open("r", encoding="utf-8")
        except OSError:
            continue
        with source:
            for line in source:
                if not line.strip():
                    continue
                try:
                    value = json.loads(line)
                    sessions.append(PeerSession.from_record(value))
                except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                    continue
    sessions.sort(key=lambda item: (item.connected_at_ns, item.first_height, item.event_id))
    return sessions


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
        # Docker rotates foo-json.log -> .1 -> .2. Read the largest suffix first.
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

    def find(self, event: PeerEvent) -> Optional[Dict[str, Any]]:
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
                            begin_time = str(record["begin_block_wall_time"])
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


class PeerSessionJournal:
    """Append deduplicated peer-to-first-block boundaries for latency attribution."""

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

    def _load_known_event_ids(self) -> set[str]:
        known: set[str] = set()
        for path in json_date_paths(self.output_dir):
            try:
                source = path.open("r", encoding="utf-8")
            except (FileNotFoundError, PermissionError, OSError):
                continue
            with source:
                for line in source:
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    event_id = record.get("event_id") if isinstance(record, dict) else None
                    if isinstance(event_id, str):
                        known.add(event_id)
        return known

    def append(self, event: PeerEvent, first_block: Dict[str, Any]) -> Dict[str, Any]:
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
                str(first_block["begin_block_wall_time"])
            ),
            "boundary_method": "first_fast_block_at_or_after_peer_greeting",
            "recorded_at": utc_iso(),
        }
        output_path = self.output_dir / utc_date_key(event.connected_at_ns)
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


class PeerSessionRecorder:
    def __init__(
        self,
        scanner: DockerLogScanner,
        matcher: FastBlockMatcher,
        journal: PeerSessionJournal,
    ) -> None:
        self.scanner = scanner
        self.matcher = matcher
        self.journal = journal
        self.pending: Dict[str, PeerEvent] = {}

    def poll(self) -> List[Dict[str, Any]]:
        for event in self.scanner.scan():
            if event.event_id in self.journal.known_event_ids or event.event_id in self.pending:
                continue
            self.pending[event.event_id] = event
            log(
                "detected live ABCI peer "
                f"peer_ip={event.peer_ip} connected_at={event.connected_at} "
                f"container={event.container_id[:12]}"
            )

        written: List[Dict[str, Any]] = []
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


def linear_quantile(sorted_values: Sequence[float], probability: float) -> float:
    if not sorted_values:
        raise GuardError("cannot calculate a quantile without samples")
    position = (len(sorted_values) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    fraction = position - lower
    return sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * fraction


def summarize_values(values_ms: Iterable[float], thresholds_ms: Sequence[float] = ()) -> Dict[str, Any]:
    values = sorted(values_ms)
    if not values:
        return {
            "count": 0,
            **{key: None for key in (
                "mean_ms", "stdev_ms", "p50_ms", "p90_ms", "p95_ms", "p99_ms",
                "min_ms", "max_ms",
            )},
        }
    result: Dict[str, Any] = {
        "count": len(values),
        "mean_ms": math.fsum(values) / len(values),
        "stdev_ms": statistics.pstdev(values),
        "p50_ms": linear_quantile(values, 0.50),
        "p90_ms": linear_quantile(values, 0.90),
        "p95_ms": linear_quantile(values, 0.95),
        "p99_ms": linear_quantile(values, 0.99),
        "min_ms": values[0],
        "max_ms": values[-1],
    }
    for threshold in thresholds_ms:
        label = f"over_{threshold:g}ms"
        count = sum(value > threshold for value in values)
        result[f"{label}_count"] = count
        result[f"{label}_percent"] = 100.0 * count / len(values)
    return result


def summarize(blocks: Sequence[FastBlock], thresholds_ms: Sequence[float]) -> Dict[str, Any]:
    if not blocks:
        raise GuardError("latency window contains no samples")
    return summarize_values(
        (block.ingress_ns / NS_PER_MILLISECOND for block in blocks), thresholds_ms
    )


def summarize_window(
    blocks: Sequence[FastBlock], start_ns: int, end_ns: int, *, start_inclusive: bool
) -> Dict[str, Any]:
    heights = sorted({block.height for block in blocks})
    apply_stats = summarize_values(
        block.apply_ns / NS_PER_MILLISECOND for block in blocks
        if block.apply_ns is not None
    )
    apply_stats["missing_count"] = len(blocks) - apply_stats["count"]
    return {
        "window": {
            "started_at": utc_iso(start_ns),
            "finished_at": utc_iso(end_ns),
            "start_ns": start_ns,
            "end_ns": end_ns,
            "duration_seconds": (end_ns - start_ns) / NS_PER_SECOND,
            "start_inclusive": start_inclusive,
            "end_inclusive": True,
        },
        "measurement": {
            "started_at": blocks[0].begin_block_wall_time if blocks else None,
            "finished_at": blocks[-1].begin_block_wall_time if blocks else None,
            "duration_seconds": (
                (blocks[-1].begin_ns - blocks[0].begin_ns) / NS_PER_SECOND
                if blocks else 0.0
            ),
            "first_height": blocks[0].height if blocks else None,
            "last_height": blocks[-1].height if blocks else None,
            "max_sample_gap_seconds": max_gap_seconds(blocks),
            "unique_heights": len(heights),
            "duplicate_height_count": len(blocks) - len(heights),
            "missing_height_count": sum(
                current - previous - 1 for previous, current in zip(heights, heights[1:])
            ),
            "leading_gap_seconds": (
                (blocks[0].begin_ns - start_ns) / NS_PER_SECOND if blocks else None
            ),
            "trailing_gap_seconds": (
                (end_ns - blocks[-1].begin_ns) / NS_PER_SECOND if blocks else None
            ),
        },
        "node_ingress_ms": summarize_values(
            block.ingress_ns / NS_PER_MILLISECOND for block in blocks
        ),
        "apply_time_ms": apply_stats,
    }


def max_gap_seconds(blocks: Sequence[FastBlock]) -> float:
    if len(blocks) < 2:
        return 0.0
    return max(
        (current.begin_ns - previous.begin_ns) / NS_PER_SECOND
        for previous, current in zip(blocks, blocks[1:])
    )


def exact_trailing_window(
    blocks: Sequence[FastBlock], duration_seconds: float
) -> Optional[List[FastBlock]]:
    """Return a trailing window spanning at least duration_seconds."""
    if not blocks:
        return None
    required_ns = round(duration_seconds * NS_PER_SECOND)
    cutoff = blocks[-1].begin_ns - required_ns
    start_index: Optional[int] = None
    for index, block in enumerate(blocks):
        if block.begin_ns <= cutoff:
            start_index = index
        else:
            break
    if start_index is None:
        return None
    return list(blocks[start_index:])


def atomic_write(path: Path, payload: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as destination:
            destination.write(payload)
            destination.flush()
            os.fsync(destination.fileno())
        os.chmod(temporary, 0o644)
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


class SummaryJournal:
    def __init__(self, directory: Path, config: GuardConfig) -> None:
        self.directory = directory
        self.json_path = directory / "summary.json"
        self.config = config
        self.observations = self._load()

    def _load(self) -> List[Dict[str, Any]]:
        try:
            with self.json_path.open("r", encoding="utf-8") as source:
                value = json.load(source)
        except FileNotFoundError:
            return []
        except (OSError, json.JSONDecodeError) as exc:
            raise GuardError(f"cannot read {self.json_path}: {exc}") from exc
        observations = value.get("observations") if isinstance(value, dict) else None
        if not isinstance(observations, list):
            raise GuardError(f"invalid automatic peer summary: {self.json_path}")
        return [item for item in observations if isinstance(item, dict)]

    def append(self, observation: Dict[str, Any]) -> Dict[str, Any]:
        record = {"sequence": len(self.observations) + 1, **observation}
        self.observations.append(record)
        self.write()
        return record

    def latest_observation(self) -> Optional[Dict[str, Any]]:
        return self.observations[-1] if self.observations else None

    def previous_check_boundary(self) -> Optional[Tuple[int, str, Optional[int]]]:
        for record in reversed(self.observations):
            interval = record.get("check_interval", {})
            end_ns = interval.get("data_cutoff_ns", interval.get("window", {}).get("end_ns"))
            if isinstance(end_ns, int):
                return end_ns, "previous_check", record.get("sequence")
            # Upgrade in place without losing the interval after the last old
            # observation. Use the raw block boundary, not JSON write time.
            finished_at = record.get("measurement", {}).get("finished_at")
            if isinstance(finished_at, str):
                try:
                    return parse_utc_ns(finished_at), "legacy_measurement", record.get("sequence")
                except ValueError:
                    continue
        return None

    def write(self) -> None:
        accepted = sum(item.get("decision") == "accepted" for item in self.observations)
        rejected = sum(item.get("decision") == "rejected" for item in self.observations)
        peer_switches = sum(item.get("action") == "switch_peer" for item in self.observations)
        fresh_deploys = sum(item.get("action") == "fresh_deploy" for item in self.observations)
        summary = {
            "schema_version": 6,
            "updated_at": utc_iso(),
            "metric": {
                "name": "node_ingress",
                "definition": "begin_block_wall_time - block_time",
                "units": "milliseconds",
            },
            "additional_metrics": {
                "apply_time_ms": {
                    "definition": "node_fast_block_times.apply_duration * 1000",
                    "units": "milliseconds",
                    "missing_samples": "excluded from apply distribution; counted in missing_count",
                },
            },
            "policy": {
                "warmup_seconds": self.config.warmup_seconds,
                "measurement_seconds": self.config.measurement_seconds,
                "measurement_source": str(self.config.data_dir / "node_fast_block_times"),
                "decision_window": "recent_window",
                "check_interval_seconds": DEFAULT_CHECK_INTERVAL_SECONDS,
                "check_interval_scope": "all raw blocks since previous recorded check",
                "window_clock": "begin_block_wall_time; latest complete block is the inclusive end",
                "accept_p50_ms": self.config.accept_p50_ms,
                "accept_p50_comparison": "<" if self.config.accept_p50_strict else "<=",
                "fresh_deploy_p50_ms": self.config.fresh_deploy_p50_ms,
                "max_consensus_lag_seconds": self.config.max_consensus_lag_seconds,
                "consensus_state_path": str(
                    self.config.consensus_state_path
                    or self.config.data_dir.parent / "hyperliquid_data" / "visor_abci_state.json"
                ),
                "fresh_deploy_cooldown_seconds": self.config.fresh_deploy_cooldown_seconds,
                "consensus_lag_applies_to_root_peers": not (self.config.monitor_only or self.config.switch_only),
                "gossip_config": str(self.config.gossip_config),
                "root_peer_ips": sorted(self.config.root_peer_ips),
                "root_peer_mode": self.config.root_peer_mode,
                "pinned_root": self.config.pinned_root, "record_only": self.config.record_only,
                "stability_p50_ms": self.config.stability_p50_ms,
                "stability_seconds": self.config.stability_seconds,
                "measurement_after_stability": self.config.stability_p50_ms is not None,
                "mempool_stale_seconds": self.config.mempool_stale_seconds,
                "require_mempool": self.config.require_mempool,
                "mempool_failure_applies_to_root_peers": self.config.require_mempool and not self.config.monitor_only,
                "mempool_source": str(self.config.data_dir / "mempool_txs" / "hourly"),
                "minimum_samples": self.config.minimum_samples,
                "maximum_sample_gap_seconds": self.config.max_sample_gap_seconds,
                "warmup_only_after_fresh_deploy": True,
                "retry_after_rejection": not (self.config.persist_rejections or self.config.monitor_only),
                "persistent_rejections": self.config.persist_rejections,
                "rejected_peers_path": str(self.config.rejected_peers_path or self.config.summary_dir / "rejected_peers.json"),
            },
            "observation_count": len(self.observations),
            "observed_only_count": sum(row.get("decision") == "observed" for row in self.observations),
            "accepted_count": accepted,
            "rejected_count": rejected,
            "peer_switch_count": peer_switches,
            "fresh_deploy_count": fresh_deploys,
            "observations": self.observations,
        }
        if self.config.accept_mean_ms is not None:
            summary["policy"].update(
                accept_mean_ms=self.config.accept_mean_ms, accept_mean_comparison="<",
                initial_settle_seconds=self.config.measurement_seconds,
            )
        if self.config.switch_only or self.config.monitor_only:
            summary["policy"]["fresh_deploy_enabled"] = False
        atomic_write(
            self.json_path,
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
        )


class RejectedPeerStore:
    """An append-only decision ledger. Successful checks and restarts never clear it."""
    def __init__(self, path: Path) -> None:
        self.path = path
        try:
            self.value = json.loads(path.read_text())
        except FileNotFoundError:
            self.value = {"schema_version": 1, "policy": "reject_until_explicitly_removed", "peers": {}}
        if (not isinstance(self.value, dict) or self.value.get("schema_version") != 1
                or not isinstance(self.value.get("peers"), dict)):
            raise GuardError(f"invalid rejected-peer ledger: {path}")
        for peer, entry in self.value["peers"].items():
            if (str(ipaddress.IPv4Address(peer)) != peer or not isinstance(entry, dict)
                    or not isinstance(entry.get("results"), dict)):
                raise GuardError(f"invalid rejected-peer entry: {peer}")

    @property
    def peers(self) -> frozenset[str]:
        return frozenset(self.value["peers"])

    def reject(self, peer: str, reason: str, evidence: Dict[str, Any]) -> bool:
        peer = str(ipaddress.IPv4Address(peer))
        payload = {"reason": reason, "evidence": evidence}
        key = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
        previous = self.value["peers"].get(peer)
        if previous is not None and key in previous["results"]:
            return False
        now = utc_iso()
        entry = self.value["peers"].setdefault(peer,
            {"first_rejected_at": now, "results": {}})
        entry["last_recorded_at"] = now
        entry["results"][key] = payload
        self.value["updated_at"] = now
        self.path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(prefix=self.path.name+".", dir=self.path.parent)
        try:
            with os.fdopen(descriptor, "w") as output:
                json.dump(self.value, output, indent=2, sort_keys=True)
                output.write("\n")
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, self.path)
            directory = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        return True


def failed_bootstrap_attempts(output: str) -> Dict[str, List[Dict[str, Any]]]:
    """Completed native connection attempts, before a successful ABCI greeting.

    TCP connection refusal, one early EOF, and an unfinished attempt are not
    completed tests. Keep the node's terminal stream-timeout evidence instead.
    """
    events = []
    for line in output.splitlines():
        match = re.match(r"^(\S+)\s+(.*)$", line)
        if not match:
            continue
        try:
            observed_ns = parse_utc_ns(match[1])
        except (ValueError, GuardError):
            continue
        events.append((observed_ns, match[2]))
    starts: Dict[str, int] = {}
    failures: Dict[str, List[Dict[str, Any]]] = {}
    for observed_ns, message in sorted(events):
        greeting = PEER_GREETING_RE.search(message)
        if greeting and greeting[1] == "true":
            starts.pop(greeting[2], None)
            failures.pop(greeting[2], None)
            continue
        started = re.search(r" connecting to peer: Ip\(([0-9.]+)\)", message)
        if started:
            starts[started[1]] = observed_ns
            continue
        failed = re.search(r" abci_stream from ([0-9.]+) timed out:", message)
        if not failed or failed[1] not in starts:
            continue
        peer = failed[1]
        began_ns = starts.pop(peer)
        if observed_ns <= began_ns:
            continue
        try:
            ipaddress.IPv4Address(peer)
        except ValueError:
            continue
        failures.setdefault(peer, []).append({"started_at": utc_iso(began_ns),
            "finished_at": utc_iso(observed_ns),
            "duration_seconds": (observed_ns-began_ns)/NS_PER_SECOND})
    return failures


class NodeNetwork:
    def __init__(self, compose_file: Path) -> None:
        self.compose_file = compose_file
        self.docker_prefix = self._docker_prefix()
        self.host_prefix = [] if os.geteuid() == 0 else ["sudo", "-n"]
        self._cached_identity: Optional[Tuple[str, int]] = None

    @staticmethod
    def _run(command: Sequence[str], check: bool = True) -> subprocess.CompletedProcess[str]:
        try:
            return subprocess.run(
                list(command),
                check=check,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=15,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise GuardError(f"command failed: {' '.join(command)}: {exc}") from exc

    def _docker_prefix(self) -> List[str]:
        direct = self._run(["docker", "info"], check=False)
        if direct.returncode == 0:
            return ["docker"]
        privileged = self._run(["sudo", "-n", "docker", "info"], check=False)
        if privileged.returncode == 0:
            return ["sudo", "-n", "docker"]
        raise GuardError("cannot access Docker directly or through passwordless sudo")

    def node_identity(self) -> Tuple[str, int]:
        if self._cached_identity is not None:
            _, cached_pid = self._cached_identity
            namespace = f"/proc/{cached_pid}/ns/net"
            live = self._run(
                self.host_prefix + ["test", "-e", namespace], check=False
            )
            if live.returncode == 0:
                return self._cached_identity
            self._cached_identity = None
        compose = self.docker_prefix + [
            "compose",
            "-f",
            str(self.compose_file),
            "ps",
            "-q",
            "node",
        ]
        container_id = self._run(compose).stdout.strip()
        if not container_id:
            raise GuardError("node container is not running")
        inspect = self.docker_prefix + [
            "inspect",
            "--format",
            "{{.State.Pid}}",
            container_id,
        ]
        raw_pid = self._run(inspect).stdout.strip()
        try:
            node_pid = int(raw_pid)
        except ValueError as exc:
            raise GuardError(f"invalid node container PID: {raw_pid!r}") from exc
        if node_pid <= 0:
            raise GuardError("node container has no live network namespace")
        self._cached_identity = (container_id, node_pid)
        return self._cached_identity

    def invalidate_identity(self) -> None:
        self._cached_identity = None
        self._rejected_rules_key = None

    def enforce_rejected_peers(self, peers: Iterable[str]) -> None:
        """Persist rejection of TCP/4001 on this Compose bridge across node recreation.

        Only this bridge's forwarded block-stream traffic is matched. Discovery
        on 4002, host traffic, and unrelated Docker bridges are unaffected.
        Rules are never flushed on stop, success, or a smaller input set.
        """
        peers = frozenset(str(ipaddress.IPv4Address(peer)) for peer in peers)
        if not peers:
            return
        container_id, _ = self.node_identity()
        key = (container_id, peers)
        if getattr(self, "_rejected_rules_key", None) == key:
            return
        container = json.loads(self._run(self.docker_prefix + ["inspect", container_id]).stdout)[0]
        networks = container["NetworkSettings"]["Networks"]
        if len(networks) != 1:
            raise GuardError("rejected-peer rules require exactly one node Docker network")
        network_id = next(iter(networks.values()))["NetworkID"]
        network = json.loads(self._run(self.docker_prefix + ["network", "inspect", network_id]).stdout)[0]
        if network.get("Driver") != "bridge" or network.get("Name") == "bridge":
            raise GuardError("refusing rejected-peer rules on a shared/default Docker network")
        bridge = (network.get("Options") or {}).get("com.docker.network.bridge.name", "br-"+network["Id"][:12])
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,15}", bridge):
            raise GuardError(f"invalid node bridge: {bridge}")
        chain = "HL_PG_REJECTED"
        prefix = self.host_prefix + ["iptables", "-w", "10"]
        created = self._run(prefix + ["-N", chain], check=False)
        if created.returncode:
            self._run(prefix + ["-S", chain])
        for peer in sorted(peers):
            rule = ["-d", peer+"/32", "-p", "tcp", "-j", "REJECT", "--reject-with", "tcp-reset"]
            if self._run(prefix + ["-C", chain] + rule, check=False).returncode:
                self._run(prefix + ["-A", chain] + rule)
        hook = ["-i", bridge, "-p", "tcp", "--dport", "4001", "-j", chain]
        if self._run(prefix + ["-C", "DOCKER-USER"] + hook, check=False).returncode:
            self._run(prefix + ["-I", "DOCKER-USER", "1"] + hook)
        self._rejected_rules_key = key
        log(f"enforcing {len(peers)} persistent rejected peers on {bridge} outbound TCP/4001")

    def peer_ip(self, node_pid: int) -> Optional[str]:
        command = self.host_prefix + [
            "nsenter",
            "-t",
            str(node_pid),
            "-n",
            "ss",
            "-Htn",
            "state",
            "established",
            "dport",
            "=",
            "4001",
        ]
        result = self._run(command)
        peers: set[str] = set()
        for line in result.stdout.splitlines():
            fields = line.split()
            if len(fields) < 4:
                continue
            match = IPV4_ENDPOINT_RE.fullmatch(fields[3])
            if match and match.group("port") == "4001":
                peers.add(match.group("host"))
        if len(peers) > 1:
            raise GuardError(f"multiple outbound ABCI peers are established: {sorted(peers)}")
        return next(iter(peers), None)

    def bootstrap_failures(self) -> Tuple[str, Dict[str, List[Dict[str, Any]]]]:
        container_id, _ = self.node_identity()
        result = self._run(self.docker_prefix + ["logs", "--tail", "12000", container_id])
        return container_id, failed_bootstrap_attempts(result.stdout+"\n"+result.stderr)

    def close_peer(self, expected_ip: str) -> bool:
        _, node_pid = self.node_identity()
        current = self.peer_ip(node_pid)
        if current != expected_ip:
            log(f"peer changed from {expected_ip} to {current}; no stale socket was closed")
            return False
        command = self.host_prefix + [
            "nsenter",
            "-t",
            str(node_pid),
            "-n",
            "ss",
            "-K",
            "dst",
            expected_ip,
            "dport",
            "=",
            "4001",
        ]
        self._run(command)
        log(f"closed outbound TCP/4001 session to {expected_ip}")
        return True


def latest_mempool_receipt(data_dir: Path, now_ns: int) -> Optional[Dict[str, Any]]:
    """Read bounded hourly tails; mtime/touch and partial writes are not receipts.

    The node writes [local_receive_time, {tx_hash, signed_actions}] JSONL.
    Check the current and two preceding UTC hours, including midnight rollover.
    The raw full-market stream avoids confusing a quiet coin with a dead peer.
    """
    root = data_dir / "mempool_txs" / "hourly"
    for hours_ago in range(3):
        hour = datetime.fromtimestamp(now_ns // NS_PER_SECOND - hours_ago * 3600, timezone.utc)
        path = root / hour.strftime("%Y%m%d") / str(hour.hour)
        try:
            with path.open("rb") as source:
                end = source.seek(0, os.SEEK_END)
                start = max(0, end - 8 * 1024 * 1024)
                source.seek(start)
                tail = source.read(end - start)
        except FileNotFoundError:
            continue
        except OSError as exc:
            # Permissions/disk failures are not evidence against this peer.
            raise GuardError(f"cannot read raw mempool receipts {path}: {exc}") from exc
        lines = tail.split(b"\n")
        # Last element may be a partial record; first may start mid-record.
        for line in reversed(lines[1 if start else 0:-1]):
            try:
                row = json.loads(line)
                if (not isinstance(row, list) or len(row) != 2
                    or not isinstance(row[0], str) or not isinstance(row[1], dict)
                    or not isinstance(row[1].get("tx_hash"), str) or not row[1]["tx_hash"]
                    or not isinstance(row[1].get("signed_actions"), list)
                    or not row[1]["signed_actions"]):
                    continue
                received_ns = parse_utc_ns(row[0])
            except (ValueError, TypeError, OverflowError):
                continue
            if received_ns > now_ns + 2 * NS_PER_SECOND:
                raise GuardError(f"raw mempool receipt is in the future: {path}")
            return {"path": str(path), "received_at": row[0], "received_at_ns": received_ns}
        if start and len(lines) < 3:
            raise GuardError(f"no complete raw mempool record within bounded tail: {path}")
    return None


class PeerGuard:
    def __init__(self, config: GuardConfig) -> None:
        self.config = config
        self.fast_block_dir = config.data_dir / "node_fast_block_times"
        self.session_dir = config.data_dir / "node_abci_peer_sessions"
        self.journal = SummaryJournal(config.summary_dir, config)
        self.network = NodeNetwork(config.compose_file)
        self.rejections = (RejectedPeerStore(config.rejected_peers_path or config.summary_dir / "rejected_peers.json")
                           if config.persist_rejections else None)

    def enforce_rejections(self) -> int:
        if self.config.persist_rejections and not self.config.monitor_only:
            self.network.enforce_rejected_peers(self.rejections.peers)
        return 0

    def remember_rejected_observation(self, record: Dict[str, Any]) -> bool:
        if not self.config.persist_rejections or record.get("decision") != "rejected" or record.get("action") != "switch_peer":
            return False
        measured = record.get("measurement") or {}
        stats = record.get("node_ingress_ms") or {}
        p50 = stats.get("p50_ms")
        # Import only a completed continuous test, not a local outage/redeploy
        # decision or an interrupted sample from another controller.
        if (not isinstance(p50, (float, int)) or not math.isfinite(p50) or p50 < 0
                or measured.get("duration_seconds", 0) < self.config.measurement_seconds-1
                or measured.get("duration_seconds", 0) > self.config.measurement_seconds+1
                or stats.get("count", 0) < self.config.minimum_samples
                or measured.get("missing_height_count") != 0
                or measured.get("duplicate_height_count") != 0):
            return False
        latency_failed = (p50 >= self.config.accept_p50_ms if self.config.accept_p50_strict
                          else p50 > self.config.accept_p50_ms)
        if self.config.accept_mean_ms is not None:
            mean = stats.get("mean_ms")
            latency_failed |= (isinstance(mean, (float, int)) and math.isfinite(mean)
                               and mean >= self.config.accept_mean_ms)
        mempool_failed = self.config.rejects_mempool(record.get("mempool", {}).get("status"))
        if not latency_failed and not mempool_failed:
            return False
        reason = "latency_and_mempool_failed" if latency_failed and mempool_failed else "latency_failed" if latency_failed else "mempool_failed"
        evidence = {key: record.get(key) for key in ("peer_ip", "evaluated_at", "container_id", "session_event_id",
                    "measurement", "node_ingress_ms", "mempool", "thresholds", "stability", "origin")}
        changed = self.rejections.reject(record["peer_ip"], reason, evidence)
        if changed:
            log(f"permanently rejected peer {record['peer_ip']}: {reason}, P50={p50:.3f}ms; no automatic retest")
        return changed

    def remember_failed_session(self, context: PeerContext, reason: str, **details: Any) -> None:
        if not self.config.persist_rejections:
            return
        evidence = {"peer_ip": context.peer_ip, "session_event_id": context.session.event_id,
                    "container_id": context.container_id, "evaluated_at": utc_iso(), **details}
        self.rejections.reject(context.peer_ip, reason, evidence)
        log(f"permanently rejected peer {context.peer_ip}: {reason}; no automatic retest")
        self.enforce_rejections()

    def remember_bootstrap_failures(self) -> None:
        if not self.config.persist_rejections:
            return
        container_id, failures = self.network.bootstrap_failures()
        if self.network.node_identity()[0] != container_id:
            return
        changed = False
        for peer, attempts in failures.items():
            if peer in self.rejections.peers:
                continue
            # Require repeated completed attempts totaling the existing 120s
            # stability budget. Do not blacklist a peer from one brief EOF.
            completed = [attempt for attempt in attempts if attempt["duration_seconds"] >= 60]
            duration = sum(attempt["duration_seconds"] for attempt in completed)
            if len(completed) < 2 or duration < self.config.stability_timeout_seconds:
                continue
            changed |= self.rejections.reject(peer, "bootstrap_stream_timeout", {
                "peer_ip": peer, "container_id": container_id, "evaluated_at": utc_iso(),
                "source": "current_node_container_native_abci_stream_attempts",
                "attempts": completed, "total_failure_seconds": duration,
                "required_failure_seconds": self.config.stability_timeout_seconds})
            log(f"permanently rejected bootstrap peer {peer}: {len(completed)} completed "
                f"stream failures, {duration:.1f}s total; no automatic retest")
        if changed:
            self.enforce_rejections()

    def mempool_health(self, context: PeerContext, blocks: Sequence[FastBlock]) -> Dict[str, Any]:
        now_ns = time.time_ns()
        window_ns = round(self.config.measurement_seconds * NS_PER_SECOND)
        gap_ns = round(self.config.max_sample_gap_seconds * NS_PER_SECOND)
        fresh_ns = round(self.config.sample_freshness_seconds * NS_PER_SECOND)
        stable = (
            len(blocks) >= self.config.minimum_samples
            and blocks[0].begin_ns >= context.session.first_begin_ns
            and blocks[-1].begin_ns - blocks[0].begin_ns >= window_ns - gap_ns
            and -2 * NS_PER_SECOND <= now_ns - blocks[-1].begin_ns <= fresh_ns
            # Do not blame absent pending data while still applying old blocks.
            and (all(b.ingress_ns >= 0 for b in blocks)
                 and statistics.median(b.ingress_ns for b in blocks) / NS_PER_MILLISECOND <= self.config.stability_p50_ms
                 if self.config.stability_p50_ms is not None
                 else all(0 <= b.ingress_ns <= min(fresh_ns, NS_PER_SECOND) for b in blocks))
            and all(b.height == a.height + 1 and 0 < b.begin_ns - a.begin_ns <= gap_ns
                    for a, b in zip(blocks, blocks[1:]))
        )
        result: Dict[str, Any] = {
            "status": "deferred_until_stable", "stable_block_window": stable,
            "stale_after_seconds": self.config.mempool_stale_seconds,
            "stable_max_block_lag_seconds": 1.0,
            "source": str(self.config.data_dir / "mempool_txs" / "hourly"),
            "scope": "raw full-market nonempty bundles; not collector/strategy delivery",
        }
        if not stable:
            return result
        receipt = latest_mempool_receipt(self.config.data_dir, now_ns)
        result["last_receipt"] = receipt
        if receipt is None:
            result["status"] = "missing"
        else:
            age = (now_ns - receipt["received_at_ns"]) / NS_PER_SECOND
            result["age_seconds"] = age
            current_session = receipt["received_at_ns"] >= context.session.connected_at_ns
            result["current_session"] = current_session
            result["status"] = ("healthy" if current_session and age <= self.config.mempool_stale_seconds
                                else "stale")
        return result

    def consensus_lag(self) -> Optional[Dict[str, Any]]:
        path = self.config.consensus_state_path or (
            self.config.data_dir.parent / "hyperliquid_data" / "visor_abci_state.json"
        )
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            # Expected while a fresh node has not yet received its first state.
            return None
        except (OSError, json.JSONDecodeError) as exc:
            raise GuardError(f"cannot read local consensus state {path}: {exc}") from exc
        if not isinstance(state, dict) or not isinstance(state.get("consensus_time"), str):
            raise GuardError(f"local consensus state has no consensus_time: {path}")
        try:
            height = int(state["height"])
            consensus_ns = parse_utc_ns(state["consensus_time"])
        except (KeyError, TypeError, ValueError) as exc:
            raise GuardError(f"invalid local consensus state {path}: {exc}") from exc
        now_ns = time.time_ns()
        return {
            "height": height,
            "consensus_time": state["consensus_time"],
            "observed_at": utc_iso(now_ns),
            "lag_seconds": max(0.0, (now_ns - consensus_ns) / NS_PER_SECOND),
            "source": str(path),
        }

    def raise_if_consensus_lagged(self) -> None:
        if not getattr(self, "_enforce_consensus_lag", True) or self.config.switch_only:
            return
        snapshot = self.consensus_lag()
        if snapshot and snapshot["lag_seconds"] >= self.config.max_consensus_lag_seconds:
            raise ConsensusLagExceeded(snapshot)

    def fresh_deploy_cooldown_remaining(self) -> float:
        observations = getattr(getattr(self, "journal", None), "observations", [])
        for record in reversed(observations):
            completed_at = record.get("deployment_completed_at")
            if not isinstance(completed_at, str):
                continue
            elapsed = (time.time_ns() - parse_utc_ns(completed_at)) / NS_PER_SECOND
            return max(0.0, self.config.fresh_deploy_cooldown_seconds - elapsed)
        return 0.0

    def mark_fresh_deploy_completed(self) -> None:
        journal = getattr(self, "journal", None)
        record = None if journal is None else journal.latest_observation()
        if record is not None and record.get("action") == "fresh_deploy":
            record["deployment_completed_at"] = utc_iso()
            journal.write()

    def record_consensus_lag_deploy(self, snapshot: Dict[str, Any]) -> None:
        peer_ip = None
        try:
            _, node_pid = self.network.node_identity()
            peer_ip = self.network.peer_ip(node_pid)
        except GuardError:
            pass
        end_ns = parse_utc_ns(snapshot["observed_at"])
        recent_blocks = load_blocks_since(
            self.config.data_dir / "node_fast_block_times",
            end_ns - round(self.config.measurement_seconds * NS_PER_SECOND),
            end_ns,
        )
        self.journal.append({
            "trigger": "consensus_lag",
            "decision": "rejected",
            "action": "fresh_deploy",
            "peer_ip": peer_ip,
            "evaluated_at": snapshot["observed_at"],
            "consensus_lag": snapshot,
            **self.distribution_windows(recent_blocks, end_ns=end_ns),
            "peer_policy": {
                "is_root_peer": peer_ip in self.config.root_peer_ips,
                "mode": "consensus_lag_enforced",
                "action_overridden": False,
            },
            "thresholds": {
                "max_consensus_lag_seconds": self.config.max_consensus_lag_seconds,
            },
        })

    def current_context(self) -> Optional[PeerContext]:
        container_id, node_pid = self.network.node_identity()
        peer_ip = self.network.peer_ip(node_pid)
        if peer_ip is None:
            return None
        matches = [
            session
            for session in load_sessions(self.session_dir)
            if session.peer_ip == peer_ip and session.container_id == container_id
        ]
        if not matches:
            return None
        return PeerContext(peer_ip, container_id, node_pid, matches[-1])

    def wait_for_context(
        self, deadline: float, minimum_connected_at_ns: int = 0
    ) -> PeerContext:
        peer_deadline = min(deadline, time.monotonic() + self.config.peer_wait_seconds)
        next_bootstrap_check = 0.0
        while time.monotonic() < peer_deadline:
            self.raise_if_consensus_lagged()
            context = self.current_context()
            if (
                context is not None
                and context.session.connected_at_ns >= minimum_connected_at_ns
            ):
                return context
            if self.config.persist_rejections and time.monotonic() >= next_bootstrap_check:
                self.remember_bootstrap_failures()
                next_bootstrap_check = time.monotonic() + 30.0
            time.sleep(self.config.poll_seconds)
        raise GuardError("no recorded live ABCI peer appeared before the peer timeout")

    def context_is_current(self, expected: PeerContext) -> bool:
        current = self.current_context()
        return current is not None and current.session.event_id == expected.session.event_id

    def blocks_since(self, context: PeerContext, lower_ns: int) -> List[FastBlock]:
        now_ns = time.time_ns()
        # A long-lived peer can have days of history. Read just enough tail to
        # establish the latest full minute and verify its left boundary.
        lookback_ns = round((
            self.config.measurement_seconds + self.config.sample_freshness_seconds
            + self.config.max_sample_gap_seconds
        ) * NS_PER_SECOND)
        lower = max(context.session.first_begin_ns, lower_ns, now_ns - lookback_ns)
        return [
            block
            for block in load_blocks_since(self.fast_block_dir, lower, now_ns)
            if block.height >= context.session.first_height
            and block.begin_ns >= context.session.first_begin_ns
        ]

    def fresh(self, block: FastBlock) -> bool:
        age = (time.time_ns() - block.begin_ns) / NS_PER_SECOND
        return -2.0 <= age <= self.config.sample_freshness_seconds

    def wait_for_warmup(self, context: PeerContext, deadline: float) -> bool:
        warmup_finished_at = min(
            deadline, time.monotonic() + self.config.warmup_seconds
        )
        log(
            f"peer {context.peer_ip} reset: allowing "
            f"{self.config.warmup_seconds:g}s of free block catch-up"
        )
        next_status = time.monotonic() + 60.0
        while time.monotonic() < warmup_finished_at:
            if not self.context_is_current(context):
                return False
            now = time.monotonic()
            if now >= next_status:
                remaining = max(0.0, warmup_finished_at - now)
                log(f"peer {context.peer_ip} warm-up remaining: {remaining:.0f}s")
                next_status = now + 60.0
            time.sleep(min(self.config.poll_seconds, max(0.01, warmup_finished_at - now)))
        if time.monotonic() >= deadline:
            raise GuardError("peer check timed out during the warm-up period")
        return self.context_is_current(context)

    def wait_for_measurement(
        self, context: PeerContext, deadline: float
    ) -> Optional[List[FastBlock]]:
        stable_since = None
        if self.config.stability_p50_ms is not None:
            stable_since = self.wait_for_stability(context, deadline)
            if stable_since is None:
                return None
        settle_seconds = (
            self.config.measurement_seconds
            if self.config.accept_mean_ms is not None else 0.0
        )
        complete_window_deadline = (time.monotonic()
            + settle_seconds
            + self.config.measurement_seconds
            + self.config.measurement_grace_seconds)
        measurement_deadline = min(deadline, complete_window_deadline)
        next_status = 0.0
        lower_ns = context.session.first_begin_ns
        if stable_since is not None:
            lower_ns = max(lower_ns, stable_since)
        if self.config.accept_mean_ms is not None:
            # The optional initial mean gate evaluates a full window after one
            # window of settling. Budget time for both; keep all measured samples.
            # Subsequent automatic P50 checks have no such settling delay.
            lower_ns += round(settle_seconds * NS_PER_SECOND)
        while time.monotonic() < measurement_deadline:
            self.raise_if_consensus_lagged()
            if not self.context_is_current(context):
                return None
            blocks = self.blocks_since(context, lower_ns)
            window = exact_trailing_window(blocks, self.config.measurement_seconds)
            candidates = blocks if window is None else window
            gap = max_gap_seconds(candidates)
            if window is not None:
                cutoff_ns = window[-1].begin_ns - round(
                    self.config.measurement_seconds * NS_PER_SECOND
                )
                # The preceding sample proves coverage but is outside the
                # requested minute unless it lies exactly on the boundary.
                window = [block for block in window if block.begin_ns >= cutoff_ns]
            duration = 0.0
            if blocks:
                duration = (blocks[-1].begin_ns - blocks[0].begin_ns) / NS_PER_SECOND
            if (
                window is not None
                and len(window) >= self.config.minimum_samples
                and gap <= self.config.max_sample_gap_seconds
                and self.fresh(window[-1])
            ):
                return window

            if time.monotonic() >= next_status:
                distribution_text = "unavailable"
                if candidates:
                    current_stats = summarize(candidates, ())
                    distribution_text = (
                        f"p50={current_stats['p50_ms']:.3f}ms "
                        f"mean={current_stats['mean_ms']:.3f}ms"
                    )
                log(
                    f"waiting for {context.peer_ip} latest unfiltered window: "
                    f"{min(duration, self.config.measurement_seconds):.1f}/"
                    f"{self.config.measurement_seconds:g}s "
                    f"{distribution_text} max_gap={gap:.3f}s"
                )
                next_status = time.monotonic() + 30.0
            time.sleep(self.config.poll_seconds)
        if self.config.stability_p50_ms is not None:
            if self.config.persist_rejections:
                if not self.context_is_current(context):
                    return None
                if measurement_deadline == complete_window_deadline:
                    self.remember_failed_session(context, "continuous_measurement_timeout",
                        measurement_seconds=self.config.measurement_seconds)
            log(f"{context.peer_ip} did not complete the post-stability window; selecting another peer")
            self.switch_peer(expected_ip=context.peer_ip)
            return None
        raise GuardError(
            f"{context.peer_ip} did not produce a continuous "
            f"{self.config.measurement_seconds:g}s measurement window"
        )

    def wait_for_stability(self, context: PeerContext, deadline: float) -> Optional[int]:
        """Require a complete fresh minute, then start a separate full sample."""
        duration = self.config.stability_seconds
        stability_deadline = time.monotonic() + self.config.stability_timeout_seconds
        stop = min(deadline, stability_deadline)
        minimum = max(1, math.ceil(self.config.minimum_samples * duration / self.config.measurement_seconds))
        last_sample = None
        while time.monotonic() < stop:
            self.raise_if_consensus_lagged()
            if not self.context_is_current(context):
                return None
            now = time.time_ns()
            lower = max(context.session.first_begin_ns,
                now - round((duration + self.config.max_sample_gap_seconds + self.config.sample_freshness_seconds) * NS_PER_SECOND))
            rows = load_blocks_since(self.fast_block_dir, lower, now)
            window = exact_trailing_window(rows, duration)
            last_sample = {"count": len(rows), "p50_ms": statistics.median(row.ingress_ns for row in rows)/NS_PER_MILLISECOND if rows else None}
            if window is not None:
                cutoff = window[-1].begin_ns - round(duration * NS_PER_SECOND)
                continuous = all(b.height == a.height + 1 and 0 < b.begin_ns - a.begin_ns <= self.config.max_sample_gap_seconds * NS_PER_SECOND
                                 for a, b in zip(window, window[1:]))
                window = [row for row in window if row.begin_ns >= cutoff]
                if (len(window) >= minimum and continuous and self.fresh(window[-1])
                        and all(row.ingress_ns >= 0 for row in window)):
                    p50 = statistics.median(row.ingress_ns for row in window) / NS_PER_MILLISECOND
                    if p50 <= self.config.stability_p50_ms:
                        started_ns = time.time_ns()
                        self._stability_record = {
                            "peer_ip": context.peer_ip, "session_event_id": context.session.event_id,
                            "container_id": context.container_id,
                            "stability_seconds": duration, "p50_ms": p50, "count": len(window),
                            "measurement_started_ns": started_ns,
                            "measurement_started_at": utc_iso(started_ns),
                            "measurement_seconds": self.config.measurement_seconds,
                        }
                        atomic_write(self.config.summary_dir / "stability.json",
                            json.dumps(self._stability_record, indent=2) + "\n")
                        log(f"peer {context.peer_ip} stable {duration:g}s P50={p50:.3f}ms; "
                            f"starting a new complete {self.config.measurement_seconds:g}s measurement")
                        self._enforce_consensus_lag = True
                        return started_ns
            time.sleep(self.config.poll_seconds)
        if self.config.persist_rejections:
            if not self.context_is_current(context):
                return None
            if stop == stability_deadline:
                self.remember_failed_session(context, "stability_timeout",
                    stability_seconds=duration, stability_p50_ms=self.config.stability_p50_ms,
                    timeout_seconds=self.config.stability_timeout_seconds, last_sample=last_sample)
        log(f"peer {context.peer_ip} failed the stability gate; selecting another peer")
        self.switch_peer(expected_ip=context.peer_ip)
        return None

    def distribution_windows(
        self, blocks: Sequence[FastBlock], *, end_ns: Optional[int] = None
    ) -> Dict[str, Any]:
        if end_ns is None:
            end_ns = blocks[-1].begin_ns
        recent_start_ns = end_ns - round(self.config.measurement_seconds * NS_PER_SECOND)
        recent = summarize_window(blocks, recent_start_ns, end_ns, start_inclusive=True)
        previous = self.journal.previous_check_boundary()
        if previous is None:
            start_ns = end_ns - DEFAULT_CHECK_INTERVAL_SECONDS * NS_PER_SECOND
            boundary_source, previous_sequence = "bootstrap_15m", None
        else:
            start_ns, boundary_source, previous_sequence = previous
            if start_ns > end_ns:
                raise GuardError("latest block precedes the previous check boundary")
        # Never constrain this interval to the current session or remove spikes,
        # catch-up blocks, or blocks around gaps. Every raw record is counted.
        interval_blocks = load_blocks_since(
            self.config.data_dir / "node_fast_block_times", start_ns + 1, end_ns
        )
        interval = summarize_window(
            interval_blocks, start_ns, end_ns, start_inclusive=False
        )
        interval.update(
            boundary_source=boundary_source,
            previous_sequence=previous_sequence,
            scope="all_peer_sessions",
            # A consensus-lag check can end at wall-clock now with no recent
            # blocks. Do not advance past a record that is still being applied
            # and will only be appended after this snapshot.
            data_cutoff_ns=interval_blocks[-1].begin_ns if interval_blocks else start_ns,
        )
        return {"recent_window": recent, "check_interval": interval}

    def observation(
        self,
        trigger: str,
        context: PeerContext,
        blocks: Sequence[FastBlock],
        excluded_peer_ip: Optional[str] = None,
    ) -> Dict[str, Any]:
        if self.config.record_only:
            # Write the two raw distributions without evaluating any selection thresholds.
            windows = self.distribution_windows(blocks)
            recent = windows["recent_window"]
            return self.journal.append({
                "trigger": trigger, "decision": "observed", "action": "keep_peer",
                "peer_ip": context.peer_ip, "session_event_id": context.session.event_id,
                "connected_at": context.session.connected_at, "container_id": context.container_id,
                "evaluated_at": utc_iso(), "mempool": self.mempool_health(context, blocks),
                "measurement": recent["measurement"], "node_ingress_ms": recent["node_ingress_ms"],
                "apply_time_ms": recent["apply_time_ms"], **windows,
                "peer_policy": {
                    "mode": "monitor_only", "record_only": True,
                    "is_root_peer": context.peer_ip in self.config.root_peer_ips,
                    "require_mempool": False, "action_overridden": False,
                },
            })
        stats = summarize(blocks, ())
        values_ms = [block.ingress_ns / NS_PER_MILLISECOND for block in blocks]
        accept_threshold = (
            self.config.accept_mean_ms
            if self.config.accept_mean_ms is not None else self.config.accept_p50_ms
        )
        over_accept = sum(value > accept_threshold for value in values_ms)
        over_fresh_deploy = sum(
            value > self.config.fresh_deploy_p50_ms for value in values_ms
        )
        stats.update(
            {
                "over_accept_threshold_count": over_accept,
                "over_accept_threshold_percent": 100.0 * over_accept / len(values_ms),
                "over_fresh_deploy_threshold_count": over_fresh_deploy,
                "over_fresh_deploy_threshold_percent": 100.0
                * over_fresh_deploy
                / len(values_ms),
            }
        )
        p50_ms = stats["p50_ms"]
        accepted = (
            p50_ms < self.config.accept_p50_ms
            if self.config.accept_p50_strict
            else p50_ms <= self.config.accept_p50_ms
        )
        if self.config.accept_mean_ms is not None:
            accepted = accepted and stats["mean_ms"] < self.config.accept_mean_ms
        if accepted:
            latency_decision = "accepted"
            latency_action = "keep_peer"
        elif p50_ms > self.config.fresh_deploy_p50_ms and not self.config.switch_only:
            latency_decision = "rejected"
            latency_action = "fresh_deploy"
        else:
            latency_decision = "rejected"
            latency_action = "switch_peer"

        is_root_peer = context.peer_ip in self.config.root_peer_ips
        decision = latency_decision
        keep_root = is_root_peer and not (self.config.enforce_root_latency or self.config.persist_rejections)
        if keep_root:
            action = "keep_peer"
        else:
            action = latency_action
        mempool = self.mempool_health(context, blocks)
        mempool_failed = self.config.rejects_mempool(mempool["status"])
        if mempool_failed:
            # Root retention is only a latency exemption. A stable node with no
            # actual pending bundles must rotate too, without a fresh deploy.
            decision, action = "rejected", "switch_peer"
        windows = self.distribution_windows(blocks)
        windows["recent_window"]["node_ingress_ms"] = stats
        record: Dict[str, Any] = {
            "trigger": trigger,
            "decision": decision,
            "action": action,
            "mempool": mempool,
            "peer_ip": context.peer_ip,
            "session_event_id": context.session.event_id,
            "connected_at": context.session.connected_at,
            "container_id": context.container_id,
            "evaluated_at": utc_iso(),
            "measurement": windows["recent_window"]["measurement"],
            "node_ingress_ms": stats,
            "apply_time_ms": windows["recent_window"]["apply_time_ms"],
            **windows,
            "peer_policy": {
                "is_root_peer": is_root_peer,
                "require_mempool": self.config.require_mempool,
                "mode": "measure_and_keep" if keep_root else "latency_enforced",
                "latency_decision": latency_decision,
                "latency_action": latency_action,
                "action_overridden": keep_root and not mempool_failed and latency_action != "keep_peer",
            },
            "thresholds": {
                "accept_p50_ms": self.config.accept_p50_ms,
                "fresh_deploy_p50_ms": self.config.fresh_deploy_p50_ms,
            },
        }
        if self.config.accept_p50_strict:
            record["thresholds"]["accept_p50_comparison"] = "<"
        if self.config.stability_p50_ms is not None:
            record["stability"] = getattr(self, "_stability_record", None)
        if self.config.accept_mean_ms is not None:
            record["thresholds"].update(
                accept_mean_ms=self.config.accept_mean_ms, accept_mean_comparison="<",
                initial_settle_seconds=self.config.measurement_seconds,
            )
        if self.config.monitor_only:
            # Keep the failed measurement visible without counting a switch.
            record["peer_policy"].update(
                mode="monitor_only", action_overridden=record["action"] != "keep_peer"
                or latency_action != "keep_peer",
            )
            record["action"] = "keep_peer"
        if self.config.switch_only or self.config.monitor_only:
            record["thresholds"]["fresh_deploy_enabled"] = False
        if excluded_peer_ip is not None:
            record["selection"] = {"excluded_peer_ip": excluded_peer_ip}
        record = self.journal.append(record)
        if self.remember_rejected_observation(record):
            self.enforce_rejections()
        return record

    def run_fresh_deploy(self, deadline: float, reason: Optional[str] = None) -> None:
        if self.config.monitor_only:
            raise GuardError("automatic redeployment disabled in monitor-only mode")
        script = self.config.deploy_script
        if not script.is_file() or not os.access(script, os.X_OK):
            raise GuardError(f"fresh deployment script is not executable: {script}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise GuardError("peer check timed out before the fresh deployment")

        environment = os.environ.copy()
        environment.update(
            {
                "HL_DEPLOY_FORCE_FRESH_STATE": "1",
                "HL_DEPLOY_RECREATE": "1",
                # Peer recovery must preserve the deployed release. The runtime
                # Dockerfile copies a local binary that can predate live fixes.
                "HL_DEPLOY_BUILD": "0",
                "HL_PEER_GUARD_ENABLED": "1",
                # This peer-guard process remains responsible for the post-deploy
                # warm-up/check. Avoid a recursive initial guard inside deploy.
                "HL_PEER_GUARD_DEPLOY_CHECK": "0",
            }
        )
        log(
            f"{reason or f'node_ingress P50 exceeded {self.config.fresh_deploy_p50_ms:g}ms'}; "
            f"starting full fresh deployment via {script}"
        )
        try:
            result = subprocess.run(
                [str(script)],
                cwd=str(script.parent),
                env=environment,
                check=False,
                timeout=remaining,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise GuardError(f"fresh deployment failed: {exc}") from exc
        if result.returncode != 0:
            raise GuardError(
                f"fresh deployment exited with status {result.returncode}"
            )
        self.network.invalidate_identity()
        self.enforce_rejections()
        log("full fresh deployment completed; starting the fresh-deploy warm-up")

    def switch_peer(self, expected_ip: Optional[str] = None) -> Tuple[int, Optional[str]]:
        """Force one disconnect while the caller holds the peer-guard lock."""
        if self.config.monitor_only:
            log("monitor only; disconnect skipped")
            return 0, None
        descriptor = os.open(DEPLOY_LOCK_PATH, os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise GuardError("a node deployment is active; no manual switch was performed") from exc
            _, node_pid = self.network.node_identity()
            peer_ip = self.network.peer_ip(node_pid)
            if expected_ip is not None and peer_ip != expected_ip:
                log(f"peer changed from {expected_ip} to {peer_ip}; skipping stale manual disconnect")
                return 0, peer_ip
            if peer_ip is None:
                log("manual switch: no outbound ABCI peer is connected; waiting for a new session")
                return time.time_ns(), None
            log(f"manual switch: disconnecting {peer_ip} regardless of latency")
            disconnected_at = time.time_ns()
            if not self.network.close_peer(peer_ip):
                return 0, peer_ip
            # Require a greeting after this disconnect, even if the node selects
            # the same IP. Never evaluate the previous session's window.
            return disconnected_at, peer_ip
        finally:
            os.close(descriptor)

    def _hourly_check(
        self, initial: bool = False, force_switch: bool = False,
        require_different_ip: bool = False,
        overall_deadline: Optional[float] = None,
    ) -> int:
        if overall_deadline is None:
            overall_deadline = time.monotonic() + self.config.check_timeout_seconds
        minimum_connected_ns, starting_ip = self.switch_peer() if force_switch else (0, None)
        if require_different_ip and starting_ip is None:
            raise GuardError("no starting peer IP is available for --different-ip")
        excluded_peer_ip = starting_ip if require_different_ip else None
        trigger = "manual_switch" if force_switch else "deployment_initial" if initial else "hourly"
        warmup_required = initial
        if force_switch:
            comparison = "<" if self.config.accept_p50_strict else "<="
            requirement = f"P50 {comparison} {self.config.accept_p50_ms:g}ms"
            if self.config.accept_mean_ms is not None:
                requirement += f" and mean < {self.config.accept_mean_ms:g}ms"
                log(f"initial mean selection: allow {self.config.measurement_seconds:g}s "
                    "to settle, then measure one complete unfiltered window")
            log(
                f"manual selection: excluded_ip={excluded_peer_ip or 'none'}, "
                f"required {requirement}, switch_only={self.config.switch_only}"
            )

        while time.monotonic() < overall_deadline:
            self.raise_if_consensus_lagged()
            context = self.wait_for_context(overall_deadline, minimum_connected_ns)
            minimum_connected_ns = 0
            if self.config.persist_rejections and context.peer_ip in self.rejections.peers:
                log(f"skipping permanently rejected peer {context.peer_ip} immediately; no warm-up or measurement")
                self.enforce_rejections()
                minimum_connected_ns, _ = self.switch_peer(expected_ip=context.peer_ip)
                time.sleep(self.config.poll_seconds)
                continue
            if context.peer_ip == excluded_peer_ip:
                log(f"starting IP {excluded_peer_ip} reconnected; switching again without measuring it")
                minimum_connected_ns, _ = self.switch_peer(expected_ip=context.peer_ip)
                time.sleep(self.config.poll_seconds)
                continue
            if warmup_required and self.config.stability_p50_ms is None:
                if not self.wait_for_warmup(context, overall_deadline):
                    log(
                        f"peer changed during fresh-deploy warm-up for "
                        f"{context.peer_ip}; restarting the warm-up"
                    )
                    continue
                log(f"peer {context.peer_ip} completed the free catch-up period")
                warmup_required = False

            log(
                f"checking peer {context.peer_ip}: evaluating the latest complete "
                f"{self.config.measurement_seconds:g}s node_ingress window"
            )
            blocks = self.wait_for_measurement(context, overall_deadline)
            if blocks is None:
                log(
                    f"peer changed while measuring {context.peer_ip}; "
                    "checking the replacement without a catch-up delay"
                )
                warmup_required = False
                continue
            if not self.context_is_current(context):
                log(
                    f"peer changed after measuring {context.peer_ip}; "
                    "checking the replacement without a catch-up delay"
                )
                warmup_required = False
                continue

            self.raise_if_consensus_lagged()

            if excluded_peer_ip is None:
                record = self.observation(trigger, context, blocks)
            else:
                record = self.observation(
                    trigger, context, blocks, excluded_peer_ip=excluded_peer_ip
                )
            mean = record["node_ingress_ms"]["mean_ms"]
            p50 = record["node_ingress_ms"]["p50_ms"]
            policy = record.get("peer_policy", {})
            root_policy_text = ""
            if policy.get("is_root_peer"):
                root_policy_text = (
                    f", root_peer=true, latency_action={policy['latency_action']}"
                )
            log(
                f"recorded {context.peer_ip}: p50={p50:.3f}ms, "
                f"mean={mean:.3f}ms, "
                f"decision={record['decision']}, action={record['action']}"
                f", mempool={record.get('mempool', {}).get('status', 'unavailable')}"
                f"{root_policy_text}"
            )
            interval = record.get("check_interval")
            if interval:
                log(
                    f"since previous check: {interval['window']['duration_seconds']:.3f}s, "
                    f"blocks={interval['node_ingress_ms']['count']}, "
                    f"ingress_p50={interval['node_ingress_ms']['p50_ms']}ms, "
                    f"ingress_p99={interval['node_ingress_ms']['p99_ms']}ms, "
                    f"apply_p50={interval['apply_time_ms']['p50_ms']}ms, "
                    f"apply_p99={interval['apply_time_ms']['p99_ms']}ms"
                )
            if record["action"] == "keep_peer":
                return 0

            if record["action"] == "fresh_deploy":
                deployment_started_ns = time.time_ns()
                self.run_fresh_deploy(overall_deadline)
                self.mark_fresh_deploy_completed()
                self._enforce_consensus_lag = False
                minimum_connected_ns = deployment_started_ns - NS_PER_SECOND
                warmup_required = True
                trigger = "fresh_redeploy"
                continue

            if force_switch or (self.config.require_mempool and
                                record.get("mempool", {}).get("status") in {"missing", "stale"}):
                minimum_connected_ns, _ = self.switch_peer(expected_ip=context.peer_ip)
            else:
                disconnected_at = time.time_ns()
                closed = self.network.close_peer(context.peer_ip)
                minimum_connected_ns = (
                    disconnected_at - NS_PER_SECOND if closed else 0
                )
            warmup_required = False
            log(
                "rejected peer disconnected; waiting for the node to select "
                f"another peer, then checking {self.config.measurement_seconds:g}s "
                "without a catch-up delay"
            )
            time.sleep(self.config.poll_seconds)

        raise GuardError("no acceptable peer was found before the peer-check timeout")

    def monitor_peer(self, initial: bool = False) -> int:
        """Take one passive snapshot, outside all selection and recovery loops."""
        context = self.current_context()
        if context is None:
            log("monitor only; no recorded live session")
            return 0
        blocks = self.blocks_since(context, context.session.first_begin_ns)
        window = exact_trailing_window(blocks, self.config.measurement_seconds)
        if window is None or not self.fresh(window[-1]):
            log(f"monitor only; no fresh full window ({len(blocks)} samples)")
            return 0
        cutoff = window[-1].begin_ns - round(self.config.measurement_seconds * NS_PER_SECOND)
        samples = [b for b in window if b.begin_ns >= cutoff]
        if len(samples) < self.config.minimum_samples or not self.context_is_current(context):
            log("monitor only; insufficient samples or session changed")
            return 0
        # Gaps are diagnostic. Never enter the retry/rotation loop to clear them.
        record = self.observation("deployment_initial" if initial else "hourly", context, samples)
        stats = record["node_ingress_ms"]
        log(f"monitor only; recorded {context.peer_ip}: "
            f"p50={stats['p50_ms']:.3f}ms, mean={stats['mean_ms']:.3f}ms, "
            f"max_gap={max_gap_seconds(window):.3f}s, "
            f"mempool={record['mempool']['status']}, decision={record['decision']}, "
            f"action={record['action']}")
        return 0

    def hourly(
        self, initial: bool = False, force_switch: bool = False,
        require_different_ip: bool = False,
    ) -> int:
        if self.config.monitor_only:
            if force_switch:
                log("--switch ignored in monitor-only mode")
            return self.monitor_peer(initial)
        overall_deadline = time.monotonic() + self.config.check_timeout_seconds
        if self.config.persist_rejections:
            for record in self.journal.observations:
                self.remember_rejected_observation(record)
            self.enforce_rejections()
        self._enforce_consensus_lag = not initial
        if not initial and not force_switch:
            remaining = self.fresh_deploy_cooldown_remaining()
            if remaining > 0:
                if self.config.stability_p50_ms is None:
                    log(f"fresh deployment completed recently; allowing {remaining:.0f}s more catch-up")
                    return 0
                # The explicit stability gate proves recovery before enforcing
                # lag again; do not spend the cooldown idle without measuring.
                self._enforce_consensus_lag = False
        try:
            return self._hourly_check(
                initial=initial, force_switch=force_switch,
                require_different_ip=require_different_ip,
                overall_deadline=overall_deadline,
            )
        except ConsensusLagExceeded as exc:
            snapshot = exc.snapshot
            self.record_consensus_lag_deploy(snapshot)
            self.run_fresh_deploy(
                overall_deadline,
                reason=(
                    f"local consensus lag {snapshot['lag_seconds']:.1f}s reached "
                    f"{self.config.max_consensus_lag_seconds:g}s"
                ),
            )
            self.mark_fresh_deploy_completed()
            if self.config.stability_p50_ms is not None:
                self._enforce_consensus_lag = False
                return self._hourly_check(overall_deadline=overall_deadline)
            return 0

    def status(self) -> int:
        context = self.current_context()
        current_peer = None if context is None else context.peer_ip
        value = {
            "current_peer": current_peer,
            "current_peer_is_root": (
                None if current_peer is None else current_peer in self.config.root_peer_ips
            ),
            "session_event_id": None if context is None else context.session.event_id,
            "gossip_config": str(self.config.gossip_config),
            "root_peer_ips": sorted(self.config.root_peer_ips),
            "root_peer_mode": self.config.root_peer_mode,
            "pinned_root": self.config.pinned_root, "record_only": self.config.record_only,
            "persistent_rejections": self.config.persist_rejections,
            "rejected_peer_count": len(self.rejections.peers) if self.config.persist_rejections else 0,
            "rejected_peers_path": str(self.config.rejected_peers_path or self.config.summary_dir / "rejected_peers.json"),
            "accept_p50_comparison": "<" if self.config.accept_p50_strict else "<=",
            "stability_p50_ms": self.config.stability_p50_ms,
            "stability_seconds": self.config.stability_seconds,
            "mempool_stale_seconds": self.config.mempool_stale_seconds,
            "require_mempool": self.config.require_mempool,
            "mempool_failure_applies_to_root_peers": self.config.require_mempool and not self.config.monitor_only,
            "switch_only": self.config.switch_only,
            "warmup_seconds": self.config.warmup_seconds,
            "measurement_seconds": self.config.measurement_seconds,
            "measurement_source": str(self.fast_block_dir),
            "check_interval_seconds": DEFAULT_CHECK_INTERVAL_SECONDS,
            "accept_p50_ms": self.config.accept_p50_ms,
            "fresh_deploy_p50_ms": self.config.fresh_deploy_p50_ms,
            "max_consensus_lag_seconds": self.config.max_consensus_lag_seconds,
            "deploy_script": str(self.config.deploy_script),
            "automatic_observations": len(self.journal.observations),
            "summary_json": str(self.journal.json_path),
        }
        json.dump(value, sys.stdout, indent=2, ensure_ascii=False)
        sys.stdout.write("\n")
        return 0


def recorder_environment() -> Tuple[Path, Path, Path, str, str, float, int, int]:
    containers_dir = Path(os.environ.get("DOCKER_CONTAINERS_DIR", "/docker-containers"))
    fast_block_dir = Path(
        os.environ.get("HL_PEER_GUARD_FAST_BLOCK_DIR", "/fast-block-times")
    )
    session_dir = Path(os.environ.get("HL_PEER_GUARD_SESSION_DIR", "/peer-sessions"))
    project = os.environ.get("COMPOSE_PROJECT", "hyperliquid-mainnet")
    service = os.environ.get("NODE_SERVICE", "node")
    poll_seconds = env_float(
        "HL_PEER_GUARD_RECORD_POLL_SECONDS",
        float(os.environ.get("POLL_SECONDS", "0.5")),
    )
    owner_uid = int(os.environ.get("OUTPUT_UID", "10000"))
    owner_gid = int(os.environ.get("OUTPUT_GID", "10000"))
    if owner_uid < 0 or owner_gid < 0:
        raise GuardError("OUTPUT_UID and OUTPUT_GID must be non-negative")
    return (
        containers_dir,
        fast_block_dir,
        session_dir,
        project,
        service,
        poll_seconds,
        owner_uid,
        owner_gid,
    )


def record_peer_sessions() -> int:
    (
        containers_dir,
        fast_block_dir,
        session_dir,
        project,
        service,
        poll_seconds,
        owner_uid,
        owner_gid,
    ) = recorder_environment()

    session_dir.mkdir(parents=True, exist_ok=True)
    lock_path = session_dir / ".peer_guard_recorder.lock"
    lock_descriptor = os.open(lock_path, os.O_WRONLY | os.O_CREAT, 0o644)
    try:
        try:
            fcntl.flock(lock_descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise GuardError(f"another peer session recorder holds {lock_path}") from exc

        stop_requested = False

        def request_stop(_signum: int, _frame: object) -> None:
            nonlocal stop_requested
            stop_requested = True

        signal.signal(signal.SIGTERM, request_stop)
        signal.signal(signal.SIGINT, request_stop)

        recorder = PeerSessionRecorder(
            DockerLogScanner(containers_dir, project, service),
            FastBlockMatcher(fast_block_dir),
            PeerSessionJournal(session_dir, owner_uid, owner_gid),
        )
        log(
            "peer guard recorder started "
            f"project={project} service={service} "
            f"fast_block_dir={fast_block_dir} session_dir={session_dir}"
        )
        while not stop_requested:
            recorder.poll()
            time.sleep(poll_seconds)
        log("peer guard recorder stopped")
        return 0
    finally:
        os.close(lock_descriptor)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("hourly", "status", "record", "enforce-rejections"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--initial",
        action="store_true",
        help="mark an hourly check as the deployment-start check",
    )
    mode.add_argument(
        "--switch",
        dest="force_switch",
        action="store_true",
        help="disconnect the current peer regardless of latency, then check the replacement",
    )
    parser.add_argument(
        "--different-ip",
        action="store_true",
        help="with --switch, reject every reconnect to the starting peer IP",
    )
    target = parser.add_mutually_exclusive_group()
    target.add_argument(
        "--p50-below",
        type=float,
        metavar="MS",
        help="with --switch, accept only P50 strictly below this value for this run",
    )
    target.add_argument(
        "--mean-below", type=float, metavar="MS",
        help="with --switch, additionally require the full-window mean strictly below this value",
    )
    parser.add_argument(
        "--switch-only", action="store_true",
        help="with --switch, rotate rejected peers without triggering a fresh deployment",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.initial and args.command != "hourly":
        raise SystemExit("--initial is valid only with the hourly command")
    if args.force_switch and args.command != "hourly":
        raise SystemExit("--switch is valid only with the hourly command")
    if (args.different_ip or args.p50_below is not None or
        args.mean_below is not None or args.switch_only) and not args.force_switch:
        raise SystemExit("--different-ip, --p50-below, --mean-below and --switch-only require --switch")
    if args.p50_below is not None and (
        not math.isfinite(args.p50_below) or args.p50_below <= 0
    ):
        raise SystemExit("--p50-below must be a positive finite number")
    if args.mean_below is not None and (
        not math.isfinite(args.mean_below) or args.mean_below <= 0
    ):
        raise SystemExit("--mean-below must be a positive finite number")
    try:
        if args.command == "record":
            return record_peer_sessions()
        config = GuardConfig.from_environment()
        if args.p50_below is not None:
            config = replace(config, accept_p50_ms=args.p50_below, accept_p50_strict=True)
        config = replace(config, accept_mean_ms=args.mean_below,
                         switch_only=config.switch_only or args.switch_only)
        config.lock_path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(config.lock_path, os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            flags = fcntl.LOCK_EX
            if args.command in {"hourly", "enforce-rejections"} and not args.initial:
                flags |= fcntl.LOCK_NB
            try:
                fcntl.flock(descriptor, flags)
            except BlockingIOError:
                if args.force_switch:
                    raise GuardError("a peer_guard check is already active; no manual switch was performed")
                log(f"{args.command} check skipped because another peer check is active")
                return 0
            guard = PeerGuard(config)
            if args.command == "hourly":
                return guard.hourly(
                    initial=args.initial, force_switch=args.force_switch,
                    require_different_ip=args.different_ip,
                )
            return int(getattr(guard, args.command.replace("-", "_"))())
        finally:
            os.close(descriptor)
    except (GuardError, OSError, ValueError) as exc:
        log(f"peer guard failed: {exc}")
        return 1
    except KeyboardInterrupt:
        log("peer guard interrupted")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
