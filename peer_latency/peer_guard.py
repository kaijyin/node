#!/usr/bin/env python3
"""Keep the normal Hyperliquid node on a low-latency live ABCI peer.

The deployment command uses ``deploy`` as a blocking admission gate.  A user
systemd timer runs ``hourly`` for continuous re-evaluation.  Both commands only
close the current outbound TCP/4001 socket; they never restart the node or the
orderbook service.
"""

from __future__ import annotations

import argparse
import calendar
import csv
import fcntl
import json
import math
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple


NS_PER_SECOND = 1_000_000_000
NS_PER_MILLISECOND = 1_000_000
DATE_FILE_RE = re.compile(r"^\d{8}$")
IPV4_ENDPOINT_RE = re.compile(r"^(?P<host>\d{1,3}(?:\.\d{1,3}){3}):(?P<port>\d+)$")

SCRIPT_DIR = Path(__file__).resolve().parent
NODE_DIR = SCRIPT_DIR.parent
WORKSPACE_DIR = NODE_DIR.parent


class GuardError(RuntimeError):
    """A condition that prevents a safe peer decision."""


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


@dataclass(frozen=True)
class GuardConfig:
    data_dir: Path
    gossip_config: Path
    baseline_summaries_dir: Path
    summary_dir: Path
    compose_file: Path
    lock_path: Path
    stability_seconds: float
    stability_p50_ms: float
    stability_min_samples: int
    measurement_seconds: float
    accept_p50_ms: float
    max_sample_gap_seconds: float
    sample_freshness_seconds: float
    peer_wait_seconds: float
    stability_wait_seconds: float
    measurement_grace_seconds: float
    deployment_timeout_seconds: float
    minimum_session_age_seconds: float
    hourly_minimum_interval_seconds: float
    poll_seconds: float

    @classmethod
    def from_environment(cls) -> "GuardConfig":
        return cls(
            data_dir=Path(os.environ.get("HL_DATA_DIR", NODE_DIR / "data")),
            gossip_config=Path(
                os.environ.get(
                    "HL_GOSSIP_CONFIG", WORKSPACE_DIR / "override_gossip_config.json"
                )
            ),
            baseline_summaries_dir=Path(
                os.environ.get(
                    "HL_PEER_GUARD_BASELINE_SUMMARIES_DIR",
                    SCRIPT_DIR / "analysis" / "summaries",
                )
            ),
            summary_dir=Path(
                os.environ.get(
                    "HL_PEER_GUARD_SUMMARY_DIR",
                    SCRIPT_DIR / "analysis" / "summaries" / "automatic_peer_guard",
                )
            ),
            compose_file=Path(
                os.environ.get("HL_PEER_GUARD_COMPOSE_FILE", NODE_DIR / "docker-compose.yml")
            ),
            lock_path=Path(
                os.environ.get(
                    "HL_PEER_GUARD_LOCK_PATH", "/tmp/hyperliquid-peer-guard.lock"
                )
            ),
            stability_seconds=env_float("HL_PEER_GUARD_STABILITY_SECONDS", 60.0),
            stability_p50_ms=env_float("HL_PEER_GUARD_STABILITY_P50_MS", 400.0),
            stability_min_samples=env_int("HL_PEER_GUARD_STABILITY_MIN_SAMPLES", 30),
            measurement_seconds=env_float(
                "HL_PEER_GUARD_MEASUREMENT_SECONDS", 600.0
            ),
            accept_p50_ms=env_float("HL_PEER_GUARD_ACCEPT_P50_MS", 165.0),
            max_sample_gap_seconds=env_float(
                "HL_PEER_GUARD_MAX_SAMPLE_GAP_SECONDS", 5.0
            ),
            sample_freshness_seconds=env_float(
                "HL_PEER_GUARD_SAMPLE_FRESHNESS_SECONDS", 15.0
            ),
            peer_wait_seconds=env_float("HL_PEER_GUARD_PEER_WAIT_SECONDS", 900.0),
            stability_wait_seconds=env_float(
                "HL_PEER_GUARD_STABILITY_WAIT_SECONDS", 1800.0
            ),
            measurement_grace_seconds=env_float(
                "HL_PEER_GUARD_MEASUREMENT_GRACE_SECONDS", 180.0
            ),
            deployment_timeout_seconds=env_float(
                "HL_PEER_GUARD_DEPLOYMENT_TIMEOUT_SECONDS", 21600.0
            ),
            minimum_session_age_seconds=env_float(
                "HL_PEER_GUARD_MINIMUM_SESSION_AGE_SECONDS", 1800.0
            ),
            hourly_minimum_interval_seconds=env_float(
                "HL_PEER_GUARD_HOURLY_MINIMUM_INTERVAL_SECONDS", 3300.0
            ),
            poll_seconds=env_float("HL_PEER_GUARD_POLL_SECONDS", 2.0),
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

    @classmethod
    def from_record(cls, record: Dict[str, Any]) -> "FastBlock":
        block_time = str(record["block_time"])
        begin_time = str(record["begin_block_wall_time"])
        begin_ns = parse_utc_ns(begin_time)
        return cls(
            height=int(record["height"]),
            block_time=block_time,
            begin_block_wall_time=begin_time,
            begin_ns=begin_ns,
            ingress_ns=begin_ns - parse_utc_ns(block_time),
        )


@dataclass(frozen=True)
class PeerContext:
    peer_ip: str
    container_id: str
    node_pid: int
    session: PeerSession


@dataclass(frozen=True)
class GateResult:
    first_height: int
    last_height: int
    started_at: str
    finished_at: str
    started_ns: int
    finished_ns: int
    duration_seconds: float
    count: int
    p50_ms: float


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


def linear_quantile(sorted_values: Sequence[float], probability: float) -> float:
    if not sorted_values:
        raise GuardError("cannot calculate a quantile without samples")
    position = (len(sorted_values) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    fraction = position - lower
    return sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * fraction


def summarize(blocks: Sequence[FastBlock], thresholds_ms: Sequence[float]) -> Dict[str, Any]:
    values = sorted(block.ingress_ns / NS_PER_MILLISECOND for block in blocks)
    if not values:
        raise GuardError("latency window contains no samples")
    result: Dict[str, Any] = {
        "count": len(values),
        "mean_ms": math.fsum(values) / len(values),
        "stdev_ms": statistics.pstdev(values),
        "p50_ms": linear_quantile(values, 0.50),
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
    CSV_FIELDS = (
        "sequence",
        "trigger",
        "decision",
        "peer_ip",
        "session_event_id",
        "connected_at",
        "evaluated_at",
        "measurement_started_at",
        "measurement_finished_at",
        "measurement_duration_seconds",
        "first_height",
        "last_height",
        "count",
        "mean_ms",
        "stdev_ms",
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "min_ms",
        "max_ms",
        "max_sample_gap_seconds",
        "over_accept_threshold_count",
        "over_accept_threshold_percent",
        "over_stability_threshold_count",
        "over_stability_threshold_percent",
    )

    def __init__(self, directory: Path, config: GuardConfig) -> None:
        self.directory = directory
        self.json_path = directory / "summary.json"
        self.csv_path = directory / "summary.csv"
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

    def latest_decision(self, peer_ip: str) -> Optional[str]:
        for item in reversed(self.observations):
            if item.get("peer_ip") == peer_ip:
                decision = item.get("decision")
                return str(decision) if decision in ("accepted", "rejected") else None
        return None

    def latest_for_session(self, event_id: str) -> Optional[Dict[str, Any]]:
        for item in reversed(self.observations):
            if item.get("session_event_id") == event_id:
                return item
        return None

    def append(self, observation: Dict[str, Any]) -> Dict[str, Any]:
        record = {"sequence": len(self.observations) + 1, **observation}
        self.observations.append(record)
        self.write()
        return record

    def write(self) -> None:
        accepted = sum(item.get("decision") == "accepted" for item in self.observations)
        rejected = sum(item.get("decision") == "rejected" for item in self.observations)
        summary = {
            "schema_version": 1,
            "updated_at": utc_iso(),
            "metric": {
                "name": "node_ingress",
                "definition": "begin_block_wall_time - block_time",
                "units": "milliseconds",
            },
            "policy": {
                "deployment_unknown_stability_seconds": self.config.stability_seconds,
                "deployment_unknown_stability_p50_ms": self.config.stability_p50_ms,
                "measurement_seconds": self.config.measurement_seconds,
                "accept_p50_ms": self.config.accept_p50_ms,
                "hourly_minimum_session_age_seconds": self.config.minimum_session_age_seconds,
                "maximum_sample_gap_seconds": self.config.max_sample_gap_seconds,
            },
            "observation_count": len(self.observations),
            "accepted_count": accepted,
            "rejected_count": rejected,
            "observations": self.observations,
        }
        atomic_write(
            self.json_path,
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
        )

        rows: List[str] = []
        from io import StringIO

        output = StringIO()
        writer = csv.DictWriter(output, fieldnames=self.CSV_FIELDS)
        writer.writeheader()
        for item in self.observations:
            measurement = item["measurement"]
            latency = item["node_ingress_ms"]
            writer.writerow(
                {
                    "sequence": item["sequence"],
                    "trigger": item["trigger"],
                    "decision": item["decision"],
                    "peer_ip": item["peer_ip"],
                    "session_event_id": item["session_event_id"],
                    "connected_at": item["connected_at"],
                    "evaluated_at": item["evaluated_at"],
                    "measurement_started_at": measurement["started_at"],
                    "measurement_finished_at": measurement["finished_at"],
                    "measurement_duration_seconds": measurement["duration_seconds"],
                    "first_height": measurement["first_height"],
                    "last_height": measurement["last_height"],
                    **latency,
                    "max_sample_gap_seconds": measurement["max_sample_gap_seconds"],
                }
            )
        rows.append(output.getvalue())
        atomic_write(self.csv_path, "".join(rows))


class BaselineCatalog:
    """Known experiment peers; non-reserved entries are a fixed reject set."""

    def __init__(self, summaries_dir: Path) -> None:
        self.peer_ips: set[str] = set()
        try:
            paths = sorted(summaries_dir.glob("run_*/summary.json"))
        except OSError:
            paths = []
        for path in paths:
            try:
                with path.open("r", encoding="utf-8") as source:
                    value = json.load(source)
            except (OSError, json.JSONDecodeError):
                continue
            peers = value.get("peers", []) if isinstance(value, dict) else []
            for peer in peers:
                if isinstance(peer, dict) and isinstance(peer.get("peer_ip"), str):
                    self.peer_ips.add(peer["peer_ip"])


def load_reserved_peers(path: Path) -> set[str]:
    try:
        with path.open("r", encoding="utf-8") as source:
            value = json.load(source)
    except (OSError, json.JSONDecodeError) as exc:
        raise GuardError(f"cannot read gossip config {path}: {exc}") from exc
    peers = value.get("reserved_peer_ips") if isinstance(value, dict) else None
    if not isinstance(peers, list) or not all(isinstance(item, str) for item in peers):
        raise GuardError(f"invalid reserved_peer_ips in {path}")
    return set(peers)


def classify_peer(
    peer_ip: str,
    reserved: set[str],
    baseline_known: set[str],
    previous_decision: Optional[str],
) -> str:
    """Classify a deployment peer without conflating fixed and live summaries."""
    # A recent failed ten-minute measurement overrides even a reserved entry;
    # otherwise a degraded reserved peer could be selected forever after each
    # forced reconnect.  A reserved peer with no such failure remains trusted.
    if previous_decision == "rejected":
        return "rejected"
    if peer_ip in reserved:
        return "reserved"
    if peer_ip in baseline_known:
        return "rejected"
    if previous_decision == "accepted":
        return "accepted"
    return "unknown"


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
            if Path(f"/proc/{cached_pid}/ns/net").exists():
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


class PeerGuard:
    def __init__(self, config: GuardConfig) -> None:
        self.config = config
        self.fast_block_dir = config.data_dir / "node_fast_block_times"
        self.session_dir = config.data_dir / "node_abci_peer_sessions"
        self.reserved = load_reserved_peers(config.gossip_config)
        self.baseline = BaselineCatalog(config.baseline_summaries_dir)
        self.journal = SummaryJournal(config.summary_dir, config)
        self.network = NodeNetwork(config.compose_file)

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
        while time.monotonic() < peer_deadline:
            context = self.current_context()
            if (
                context is not None
                and context.session.connected_at_ns >= minimum_connected_at_ns
            ):
                return context
            time.sleep(self.config.poll_seconds)
        raise GuardError("no recorded live ABCI peer appeared before the peer timeout")

    def context_is_current(self, expected: PeerContext) -> bool:
        current = self.current_context()
        return current is not None and current.session.event_id == expected.session.event_id

    def recent_blocks(self, context: PeerContext, seconds: float) -> List[FastBlock]:
        lower = max(
            context.session.first_begin_ns,
            time.time_ns() - round((seconds + self.config.max_sample_gap_seconds) * NS_PER_SECOND),
        )
        return [
            block
            for block in load_blocks_since(self.fast_block_dir, lower)
            if block.height >= context.session.first_height
            and block.begin_ns >= context.session.first_begin_ns
        ]

    def fresh(self, block: FastBlock) -> bool:
        age = (time.time_ns() - block.begin_ns) / NS_PER_SECOND
        return -2.0 <= age <= self.config.sample_freshness_seconds

    def wait_for_stability(self, context: PeerContext, deadline: float) -> Optional[GateResult]:
        stability_deadline = min(
            deadline, time.monotonic() + self.config.stability_wait_seconds
        )
        next_status = 0.0
        while time.monotonic() < stability_deadline:
            if not self.context_is_current(context):
                return None
            blocks = self.recent_blocks(context, self.config.stability_seconds)
            window = exact_trailing_window(blocks, self.config.stability_seconds)
            if window is not None and self.fresh(window[-1]):
                gap = max_gap_seconds(window)
                stats = summarize(window, (self.config.stability_p50_ms,))
                if (
                    len(window) >= self.config.stability_min_samples
                    and gap <= self.config.max_sample_gap_seconds
                    and stats["p50_ms"] <= self.config.stability_p50_ms
                ):
                    return GateResult(
                        first_height=window[0].height,
                        last_height=window[-1].height,
                        started_at=window[0].begin_block_wall_time,
                        finished_at=window[-1].begin_block_wall_time,
                        started_ns=window[0].begin_ns,
                        finished_ns=window[-1].begin_ns,
                        duration_seconds=(window[-1].begin_ns - window[0].begin_ns)
                        / NS_PER_SECOND,
                        count=len(window),
                        p50_ms=float(stats["p50_ms"]),
                    )
            if time.monotonic() >= next_status:
                p50_text = "unavailable"
                if window:
                    current_p50 = summarize(window, ())["p50_ms"]
                    p50_text = f"{current_p50:.3f}ms"
                log(f"waiting for {context.peer_ip} stability: trailing-1m p50={p50_text}")
                next_status = time.monotonic() + 30.0
            time.sleep(self.config.poll_seconds)
        return None

    def collect_after_gate(
        self, context: PeerContext, gate: GateResult, deadline: float
    ) -> Optional[List[FastBlock]]:
        measurement_deadline = min(
            deadline,
            time.monotonic()
            + self.config.measurement_seconds
            + self.config.measurement_grace_seconds,
        )
        first_sample_ns: Optional[int] = None
        next_status = 0.0
        while time.monotonic() < measurement_deadline:
            if not self.context_is_current(context):
                return None
            blocks = [
                block
                for block in load_blocks_since(self.fast_block_dir, gate.finished_ns + 1)
                if block.height >= context.session.first_height
                and block.begin_ns > gate.finished_ns
            ]
            if blocks and first_sample_ns is None:
                first_sample_ns = blocks[0].begin_ns
            if blocks and max_gap_seconds(blocks) > self.config.max_sample_gap_seconds:
                raise GuardError(
                    f"{context.peer_ip} measurement has a sample gap greater than "
                    f"{self.config.max_sample_gap_seconds:g}s"
                )
            if (
                blocks
                and first_sample_ns is not None
                and blocks[-1].begin_ns - first_sample_ns
                >= round(self.config.measurement_seconds * NS_PER_SECOND)
                and self.fresh(blocks[-1])
            ):
                return blocks
            if time.monotonic() >= next_status:
                duration = 0.0
                if blocks:
                    duration = (blocks[-1].begin_ns - blocks[0].begin_ns) / NS_PER_SECOND
                log(
                    f"monitoring unknown peer {context.peer_ip}: "
                    f"{duration:.1f}/{self.config.measurement_seconds:g}s"
                )
                next_status = time.monotonic() + 60.0
            time.sleep(self.config.poll_seconds)
        raise GuardError(f"{context.peer_ip} did not produce a continuous measurement window")

    def observation(
        self,
        trigger: str,
        context: PeerContext,
        blocks: Sequence[FastBlock],
        gate: Optional[GateResult] = None,
    ) -> Dict[str, Any]:
        stats = summarize(blocks, ())
        values_ms = [block.ingress_ns / NS_PER_MILLISECOND for block in blocks]
        over_accept = sum(value > self.config.accept_p50_ms for value in values_ms)
        over_stability = sum(value > self.config.stability_p50_ms for value in values_ms)
        stats.update(
            {
                "over_accept_threshold_count": over_accept,
                "over_accept_threshold_percent": 100.0 * over_accept / len(values_ms),
                "over_stability_threshold_count": over_stability,
                "over_stability_threshold_percent": 100.0
                * over_stability
                / len(values_ms),
            }
        )
        decision = "accepted" if stats["p50_ms"] <= self.config.accept_p50_ms else "rejected"
        record: Dict[str, Any] = {
            "trigger": trigger,
            "decision": decision,
            "peer_ip": context.peer_ip,
            "session_event_id": context.session.event_id,
            "connected_at": context.session.connected_at,
            "container_id": context.container_id,
            "evaluated_at": utc_iso(),
            "measurement": {
                "started_at": blocks[0].begin_block_wall_time,
                "finished_at": blocks[-1].begin_block_wall_time,
                "duration_seconds": (blocks[-1].begin_ns - blocks[0].begin_ns)
                / NS_PER_SECOND,
                "first_height": blocks[0].height,
                "last_height": blocks[-1].height,
                "max_sample_gap_seconds": max_gap_seconds(blocks),
            },
            "node_ingress_ms": stats,
            "thresholds": {
                "accept_p50_ms": self.config.accept_p50_ms,
                "stability_p50_ms": self.config.stability_p50_ms,
            },
        }
        if gate is not None:
            record["stability_gate"] = asdict(gate)
        return self.journal.append(record)

    def deploy(self) -> int:
        overall_deadline = time.monotonic() + self.config.deployment_timeout_seconds
        minimum_connected_ns = 0
        while time.monotonic() < overall_deadline:
            context = self.wait_for_context(overall_deadline, minimum_connected_ns)
            minimum_connected_ns = 0
            peer_ip = context.peer_ip
            previous_decision = self.journal.latest_decision(peer_ip)
            classification = classify_peer(
                peer_ip, self.reserved, self.baseline.peer_ips, previous_decision
            )
            if classification == "reserved":
                log(f"accepted reserved peer {peer_ip} without delaying normal deployment")
                return 0

            if classification == "rejected":
                source = "baseline summary" if peer_ip in self.baseline.peer_ips else "automatic summary"
                log(f"rejecting known non-reserved peer {peer_ip} from {source}")
                disconnected_at = time.time_ns()
                self.network.close_peer(peer_ip)
                minimum_connected_ns = disconnected_at - NS_PER_SECOND
                time.sleep(self.config.poll_seconds)
                continue
            if classification == "accepted":
                log(f"accepted previously measured peer {peer_ip}; hourly checks remain enabled")
                return 0

            log(
                f"qualifying unknown peer {peer_ip}: require trailing 1m p50 <= "
                f"{self.config.stability_p50_ms:g}ms, then monitor "
                f"{self.config.measurement_seconds:g}s"
            )
            gate = self.wait_for_stability(context, overall_deadline)
            if gate is None:
                if not self.context_is_current(context):
                    log(f"peer changed while waiting for {peer_ip} stability")
                    continue
                log(f"rejecting {peer_ip}: stability gate timed out")
                disconnected_at = time.time_ns()
                self.network.close_peer(peer_ip)
                minimum_connected_ns = disconnected_at - NS_PER_SECOND
                continue
            log(
                f"{peer_ip} passed stability gate: p50={gate.p50_ms:.3f}ms; "
                "starting unfiltered 10-minute window"
            )
            try:
                blocks = self.collect_after_gate(context, gate, overall_deadline)
            except GuardError as exc:
                log(f"rejecting {peer_ip}: {exc}")
                disconnected_at = time.time_ns()
                self.network.close_peer(peer_ip)
                minimum_connected_ns = disconnected_at - NS_PER_SECOND
                continue
            if blocks is None:
                log(f"peer changed during {peer_ip} measurement; discarding the partial window")
                continue
            if not self.context_is_current(context):
                log(f"peer changed as {peer_ip} measurement finished; discarding the window")
                continue
            record = self.observation("deployment_unknown", context, blocks, gate)
            p50 = record["node_ingress_ms"]["p50_ms"]
            log(
                f"recorded {peer_ip}: p50={p50:.3f}ms, decision={record['decision']}, "
                f"summary={self.journal.json_path}"
            )
            if record["decision"] == "accepted":
                return 0
            disconnected_at = time.time_ns()
            self.network.close_peer(peer_ip)
            minimum_connected_ns = disconnected_at - NS_PER_SECOND
        raise GuardError("no acceptable peer was found before the deployment timeout")

    def hourly(self) -> int:
        context = self.current_context()
        if context is None:
            log("hourly check skipped: no recorded live ABCI peer is established")
            return 0
        peer_ip = context.peer_ip
        previous_decision = self.journal.latest_decision(peer_ip)
        classification = classify_peer(
            peer_ip, self.reserved, self.baseline.peer_ips, previous_decision
        )
        if classification == "rejected":
            log(f"hourly check rejected known non-reserved peer {peer_ip} immediately")
            self.network.close_peer(peer_ip)
            return 0

        session_age = (time.time_ns() - context.session.connected_at_ns) / NS_PER_SECOND
        if session_age < self.config.minimum_session_age_seconds:
            log(
                f"hourly check deferred for {peer_ip}: session age {session_age:.0f}s < "
                f"{self.config.minimum_session_age_seconds:g}s"
            )
            return 0

        previous = self.journal.latest_for_session(context.session.event_id)
        if previous is not None:
            previous_ns = parse_utc_ns(str(previous["evaluated_at"]))
            elapsed = (time.time_ns() - previous_ns) / NS_PER_SECOND
            if elapsed < self.config.hourly_minimum_interval_seconds:
                log(f"hourly check already recorded this session {elapsed:.0f}s ago")
                return 0

        lookback = self.config.measurement_seconds + self.config.max_sample_gap_seconds
        blocks = self.recent_blocks(context, lookback)
        window = exact_trailing_window(blocks, self.config.measurement_seconds)
        if window is None or len(window) < self.config.stability_min_samples:
            raise GuardError(f"not enough fresh samples for {peer_ip}'s trailing 10-minute window")
        if not self.fresh(window[-1]):
            raise GuardError(f"latest fast-block sample for {peer_ip} is stale")
        gap = max_gap_seconds(window)
        if gap > self.config.max_sample_gap_seconds:
            raise GuardError(
                f"{peer_ip} trailing window has a {gap:.3f}s sample gap; refusing a biased result"
            )
        if not self.context_is_current(context):
            log("hourly check discarded because the peer changed while samples were read")
            return 0
        record = self.observation("hourly", context, window)
        p50 = record["node_ingress_ms"]["p50_ms"]
        log(
            f"hourly check recorded {peer_ip}: p50={p50:.3f}ms, "
            f"decision={record['decision']}"
        )
        if record["decision"] == "rejected":
            self.network.close_peer(peer_ip)
        return 0

    def status(self) -> int:
        context = self.current_context()
        value = {
            "current_peer": None if context is None else context.peer_ip,
            "session_event_id": None if context is None else context.session.event_id,
            "reserved_peer_ips": sorted(self.reserved),
            "baseline_known_peer_ips": sorted(self.baseline.peer_ips),
            "automatic_observations": len(self.journal.observations),
            "summary_json": str(self.journal.json_path),
        }
        json.dump(value, sys.stdout, indent=2, ensure_ascii=False)
        sys.stdout.write("\n")
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("deploy", "hourly", "status"))
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = GuardConfig.from_environment()
        config.lock_path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(config.lock_path, os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            flags = fcntl.LOCK_EX
            if args.command == "hourly":
                flags |= fcntl.LOCK_NB
            try:
                fcntl.flock(descriptor, flags)
            except BlockingIOError:
                log("hourly check skipped because a deployment qualification is active")
                return 0
            guard = PeerGuard(config)
            return int(getattr(guard, args.command)())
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
