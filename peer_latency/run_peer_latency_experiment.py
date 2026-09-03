#!/usr/bin/env python3
"""Repeatedly redeploy a Hyperliquid node and benchmark unique live ABCI peers."""

from __future__ import annotations

import argparse
import base64
import calendar
import csv
import fcntl
import gzip
import hashlib
import json
import math
import os
import re
import shlex
import signal
import socket
import statistics
import subprocess
import sys
import time
from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, Iterable, List, Optional, Sequence, Tuple


DATE_FILE_RE = re.compile(r"^\d{8}$")
NS_PER_SECOND = 1_000_000_000
NS_PER_MILLISECOND = 1_000_000
SCRIPT_DIR = Path(__file__).resolve().parent
NODE_DIR = SCRIPT_DIR.parent
WORKSPACE_DIR = NODE_DIR.parent
DEFAULT_DATA_DIR = NODE_DIR / "data"
DEFAULT_DEPLOY_COMMAND = (
    "env HL_DEPLOY_BUILD=0 HL_DEPLOY_RECREATE=0 HL_DEPLOY_FRESH_STATE=1 "
    "HL_PEER_GUARD_ENABLED=0 "
    f"HL_DEPLOY_READY_TIMEOUT_SECONDS=1800 {NODE_DIR / 'deploy_node.sh'}"
)
DEFAULT_GOSSIP_CONFIG = WORKSPACE_DIR / "override_gossip_config.json"
DEFAULT_LOCK_PATH = Path("/tmp/hyperliquid-peer-latency-experiment.lock")


class ExperimentError(RuntimeError):
    """Raised when the experiment cannot safely continue."""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso() -> str:
    return utc_now().isoformat(timespec="microseconds").replace("+00:00", "Z")


def utc_ns() -> int:
    return time.time_ns()


def parse_utc_ns(value: str) -> int:
    """Parse node timestamps without losing nanosecond precision."""
    if len(value) < 19 or value[4] != "-" or value[7] != "-" or value[10] != "T":
        raise ValueError(f"unsupported timestamp: {value!r}")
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


def atomic_write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as destination:
            json.dump(value, destination, indent=2, ensure_ascii=False)
            destination.write("\n")
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def append_jsonl(path: Path, value: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(value, separators=(",", ":"), ensure_ascii=False) + "\n").encode(
        "utf-8"
    )
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        os.write(descriptor, payload)
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class DateJsonlTail:
    """Incrementally read append-only YYYYMMDD JSONL files, including rollover."""

    def __init__(self, directory: Path, start_at_end: bool = True) -> None:
        self.directory = directory
        self.positions: Dict[str, Tuple[int, int, int]] = {}
        if start_at_end:
            self.snapshot_end()

    def paths(self) -> List[Path]:
        try:
            entries = list(self.directory.iterdir())
        except FileNotFoundError:
            return []
        return sorted(
            path
            for path in entries
            if path.is_file() and DATE_FILE_RE.fullmatch(path.name)
        )

    def snapshot_end(self) -> None:
        for path in self.paths():
            stat_result = path.stat()
            self.positions[str(path)] = (
                stat_result.st_dev,
                stat_result.st_ino,
                self.last_complete_line_offset(path, stat_result.st_size),
            )

    @staticmethod
    def last_complete_line_offset(path: Path, size: int) -> int:
        """Return EOF when complete, or the start of an unfinished final line."""
        if size == 0:
            return 0
        with path.open("rb") as source:
            source.seek(size - 1)
            if source.read(1) == b"\n":
                return size
            cursor = size
            while cursor > 0:
                read_size = min(cursor, 64 * 1024)
                cursor -= read_size
                source.seek(cursor)
                chunk = source.read(read_size)
                last_newline = chunk.rfind(b"\n")
                if last_newline >= 0:
                    return cursor + last_newline + 1
        return 0

    def poll(self) -> List[Dict[str, Any]]:
        records: List[Dict[str, Any]] = []
        for path in self.paths():
            key = str(path)
            stat_result = path.stat()
            previous = self.positions.get(key)
            if (
                previous is None
                or previous[:2] != (stat_result.st_dev, stat_result.st_ino)
                or stat_result.st_size < previous[2]
            ):
                offset = 0
            else:
                offset = previous[2]

            with path.open("rb") as source:
                source.seek(offset)
                while True:
                    line_start = source.tell()
                    raw = source.readline()
                    if not raw:
                        break
                    if not raw.endswith(b"\n"):
                        source.seek(line_start)
                        break
                    if not raw.strip():
                        continue
                    try:
                        record = json.loads(raw)
                    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                        raise ExperimentError(f"invalid JSON in {path}: {exc}") from exc
                    if not isinstance(record, dict):
                        raise ExperimentError(f"expected JSON object in {path}")
                    records.append(record)
                new_offset = source.tell()
                current_stat = os.fstat(source.fileno())
            self.positions[key] = (
                current_stat.st_dev,
                current_stat.st_ino,
                new_offset,
            )
        return records


@dataclass(frozen=True)
class PeerSession:
    event_id: str
    peer_ip: str
    connected_at: str
    connected_at_ns: int
    first_height: int
    first_begin_block_wall_time: str
    first_begin_block_wall_time_ns: int
    container_id: str

    @classmethod
    def from_record(cls, record: Dict[str, Any]) -> "PeerSession":
        try:
            return cls(
                event_id=str(record["event_id"]),
                peer_ip=str(record["peer_ip"]),
                connected_at=str(record["connected_at"]),
                connected_at_ns=int(record["connected_at_ns"]),
                first_height=int(record["first_height"]),
                first_begin_block_wall_time=str(record["first_begin_block_wall_time"]),
                first_begin_block_wall_time_ns=int(
                    record.get("first_begin_block_wall_time_ns")
                    or parse_utc_ns(str(record["first_begin_block_wall_time"]))
                ),
                container_id=str(record.get("container_id", "")),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ExperimentError(f"invalid peer-session record: {exc}") from exc


@dataclass(frozen=True)
class FastBlock:
    height: int
    block_time: str
    begin_block_wall_time: str
    begin_ns: int
    ingress_ns: int

    @classmethod
    def from_record(cls, record: Dict[str, Any]) -> "FastBlock":
        try:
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
        except (KeyError, TypeError, ValueError) as exc:
            raise ExperimentError(f"invalid fast-block record: {exc}") from exc


@dataclass(frozen=True)
class StableWindow:
    first_height: int
    last_height: int
    first_begin_block_wall_time: str
    last_begin_block_wall_time: str
    duration_seconds: float
    samples: int


class StabilityGate:
    """Require a contiguous all-under-threshold interval for one peer."""

    def __init__(
        self,
        threshold_ms: float,
        duration_seconds: float,
        min_samples: int,
        max_sample_gap_seconds: float,
    ) -> None:
        self.threshold_ns = round(threshold_ms * NS_PER_MILLISECOND)
        self.duration_ns = round(duration_seconds * NS_PER_SECOND)
        self.min_samples = min_samples
        self.max_gap_ns = round(max_sample_gap_seconds * NS_PER_SECOND)
        self.first: Optional[FastBlock] = None
        self.previous: Optional[FastBlock] = None
        self.samples = 0

    def reset(self) -> None:
        self.first = None
        self.previous = None
        self.samples = 0

    def add(self, block: FastBlock) -> Optional[StableWindow]:
        gap_too_large = (
            self.previous is not None
            and block.begin_ns - self.previous.begin_ns > self.max_gap_ns
        )
        if block.ingress_ns > self.threshold_ns or gap_too_large:
            self.reset()
            if block.ingress_ns > self.threshold_ns:
                return None

        if self.first is None:
            self.first = block
        self.previous = block
        self.samples += 1
        duration_ns = block.begin_ns - self.first.begin_ns
        if duration_ns < self.duration_ns or self.samples < self.min_samples:
            return None
        return StableWindow(
            first_height=self.first.height,
            last_height=block.height,
            first_begin_block_wall_time=self.first.begin_block_wall_time,
            last_begin_block_wall_time=block.begin_block_wall_time,
            duration_seconds=duration_ns / NS_PER_SECOND,
            samples=self.samples,
        )


def linear_quantile(sorted_values: Sequence[float], probability: float) -> float:
    if not sorted_values:
        raise ValueError("cannot calculate a quantile of no values")
    position = (len(sorted_values) - 1) * probability
    lower_index = math.floor(position)
    upper_index = math.ceil(position)
    fraction = position - lower_index
    return sorted_values[lower_index] + (
        sorted_values[upper_index] - sorted_values[lower_index]
    ) * fraction


def summarize_ingress(
    samples: Sequence[FastBlock], threshold_ms: float
) -> Dict[str, Any]:
    values_ms = sorted(block.ingress_ns / NS_PER_MILLISECOND for block in samples)
    if not values_ms:
        raise ExperimentError("measurement window contains no samples")
    over_threshold = sum(value > threshold_ms for value in values_ms)
    return {
        "count": len(values_ms),
        "mean_ms": math.fsum(values_ms) / len(values_ms),
        "stdev_ms": statistics.pstdev(values_ms),
        "p50_ms": linear_quantile(values_ms, 0.50),
        "p95_ms": linear_quantile(values_ms, 0.95),
        "p99_ms": linear_quantile(values_ms, 0.99),
        "min_ms": values_ms[0],
        "max_ms": values_ms[-1],
        "over_stability_threshold_count": over_threshold,
        "over_stability_threshold_percent": 100.0 * over_threshold / len(values_ms),
    }


@dataclass(frozen=True)
class ExperimentConfig:
    target_peers: int
    sample_seconds: float
    stability_threshold_ms: float
    stability_seconds: float
    stability_min_samples: int
    max_sample_gap_seconds: float
    poll_seconds: float
    peer_timeout_seconds: float
    stability_timeout_seconds: float
    measurement_grace_seconds: float
    session_settle_seconds: float
    orderbook_host: str
    orderbook_port: int
    orderbook_check_seconds: float
    orderbook_outage_grace_seconds: float
    orderbook_connect_timeout_seconds: float
    deploy_timeout_seconds: float
    max_attempts: int
    max_buffered_blocks: int
    data_dir: str
    gossip_config: str
    deploy_command: List[str]


SUMMARY_CSV_FIELDS = (
    "sequence",
    "attempt",
    "peer_ip",
    "session_event_id",
    "connected_at",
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
    "over_stability_threshold_count",
    "over_stability_threshold_percent",
    "raw_samples_file",
)


class RunJournal:
    RESUME_MUTABLE_CONFIG_FIELDS = {"target_peers", "max_attempts"}

    def __init__(
        self, run_dir: Path, config: ExperimentConfig, resume: bool = False
    ) -> None:
        self.run_dir = run_dir
        self.attempts_path = run_dir / "attempts.jsonl"
        self.state_path = run_dir / "state.json"
        self.summary_json_path = run_dir / "summary.json"
        self.summary_csv_path = run_dir / "summary.csv"
        self.samples_dir = run_dir / "samples"
        self.deploy_logs_dir = run_dir / "deploy_logs"
        self.config = config
        self.attempts: List[Dict[str, Any]] = []

        if resume:
            if not run_dir.is_dir():
                raise ExperimentError(f"resume directory does not exist: {run_dir}")
            self._load_attempts()
            state = self._read_json_if_present(self.state_path)
            self._validate_resume_config(state)
            self.started_at = str(state.get("started_at") or utc_iso())
        else:
            if run_dir.exists() and any(run_dir.iterdir()):
                raise ExperimentError(
                    f"output directory is not empty (use --resume): {run_dir}"
                )
            run_dir.mkdir(parents=True, exist_ok=True)
            self.started_at = utc_iso()

        self.samples_dir.mkdir(parents=True, exist_ok=True)
        self.deploy_logs_dir.mkdir(parents=True, exist_ok=True)
        self.write_state("starting", None)
        self.write_summary()

    @staticmethod
    def _read_json_if_present(path: Path) -> Dict[str, Any]:
        try:
            with path.open("r", encoding="utf-8") as source:
                value = json.load(source)
        except FileNotFoundError:
            return {}
        if not isinstance(value, dict):
            raise ExperimentError(f"expected JSON object in {path}")
        return value

    def _validate_resume_config(self, state: Dict[str, Any]) -> None:
        saved = state.get("config")
        if not isinstance(saved, dict):
            return
        requested = asdict(self.config)
        mismatches = sorted(
            key
            for key in set(saved) | set(requested)
            if key not in self.RESUME_MUTABLE_CONFIG_FIELDS
            and saved.get(key) != requested.get(key)
        )
        if mismatches:
            raise ExperimentError(
                "resume configuration differs for: " + ", ".join(mismatches)
            )

    def _load_attempts(self) -> None:
        try:
            with self.attempts_path.open("r", encoding="utf-8") as source:
                for line_number, line in enumerate(source, 1):
                    if not line.strip():
                        continue
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError as exc:
                        raise ExperimentError(
                            f"invalid JSON in {self.attempts_path}:{line_number}: {exc}"
                        ) from exc
                    if not isinstance(record, dict):
                        raise ExperimentError(
                            f"expected object in {self.attempts_path}:{line_number}"
                        )
                    self.attempts.append(record)
        except FileNotFoundError:
            pass

    @property
    def completed(self) -> List[Dict[str, Any]]:
        return [record for record in self.attempts if record.get("status") == "completed"]

    @property
    def tested_peers(self) -> set:
        return {str(record["peer_ip"]) for record in self.completed}

    def append_attempt(self, record: Dict[str, Any]) -> None:
        append_jsonl(self.attempts_path, record)
        self.attempts.append(record)
        self.write_summary()

    def write_state(
        self, status: str, current_attempt: Optional[int], message: Optional[str] = None
    ) -> None:
        state = {
            "schema_version": 1,
            "status": status,
            "message": message,
            "started_at": self.started_at,
            "updated_at": utc_iso(),
            "current_attempt": current_attempt,
            "attempts_finished": len(self.attempts),
            "target_peers": self.config.target_peers,
            "completed_peers": len(self.completed),
            "tested_peer_ips": sorted(self.tested_peers),
            "config": asdict(self.config),
        }
        atomic_write_json(self.state_path, state)

    def write_summary(self) -> None:
        completed = self.completed
        summary = {
            "schema_version": 1,
            "started_at": self.started_at,
            "updated_at": utc_iso(),
            "target_peers": self.config.target_peers,
            "completed_peers": len(completed),
            "total_measurement_duration_seconds": math.fsum(
                float(record["measurement"]["duration_seconds"])
                for record in completed
            ),
            "unique_peer_ips": sorted(self.tested_peers),
            "metric": {
                "name": "node_ingress",
                "definition": "begin_block_wall_time - block_time",
                "units": "milliseconds",
                "measurement_distribution_includes_post_gate_spikes": True,
            },
            "config": asdict(self.config),
            "peers": completed,
            "failed_attempts": [
                record for record in self.attempts if record.get("status") != "completed"
            ],
        }
        atomic_write_json(self.summary_json_path, summary)

        temporary = self.summary_csv_path.with_name(
            f".{self.summary_csv_path.name}.{os.getpid()}.tmp"
        )
        try:
            with temporary.open("w", encoding="utf-8", newline="") as destination:
                writer = csv.DictWriter(destination, fieldnames=SUMMARY_CSV_FIELDS)
                writer.writeheader()
                for sequence, record in enumerate(completed, 1):
                    latency = record["node_ingress_ms"]
                    writer.writerow(
                        {
                            "sequence": sequence,
                            "attempt": record["attempt"],
                            "peer_ip": record["peer_ip"],
                            "session_event_id": record["session_event_id"],
                            "connected_at": record["connected_at"],
                            "measurement_started_at": record["measurement"][
                                "started_at"
                            ],
                            "measurement_finished_at": record["measurement"][
                                "finished_at"
                            ],
                            "measurement_duration_seconds": record["measurement"][
                                "duration_seconds"
                            ],
                            "first_height": record["measurement"]["first_height"],
                            "last_height": record["measurement"]["last_height"],
                            **latency,
                            "raw_samples_file": record["raw_samples_file"],
                        }
                    )
            os.replace(temporary, self.summary_csv_path)
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass

    def write_samples(
        self, sequence: int, attempt: int, peer_ip: str, samples: Sequence[FastBlock]
    ) -> str:
        safe_peer = re.sub(r"[^A-Za-z0-9_.-]+", "_", peer_ip)
        name = f"{sequence:02d}_attempt_{attempt:03d}_{safe_peer}.csv.gz"
        path = self.samples_dir / name
        temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        try:
            with gzip.open(temporary, "wt", encoding="utf-8", newline="") as destination:
                writer = csv.writer(destination)
                writer.writerow(
                    (
                        "height",
                        "block_time",
                        "begin_block_wall_time",
                        "node_ingress_ms",
                    )
                )
                for block in samples:
                    writer.writerow(
                        (
                            block.height,
                            block.block_time,
                            block.begin_block_wall_time,
                            block.ingress_ns / NS_PER_MILLISECOND,
                        )
                    )
            os.replace(temporary, path)
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
        return str(path.relative_to(self.run_dir))


class ExperimentRunner:
    def __init__(self, config: ExperimentConfig, journal: RunJournal) -> None:
        self.config = config
        self.journal = journal
        self.data_dir = Path(config.data_dir)
        self.session_dir = self.data_dir / "node_abci_peer_sessions"
        self.fast_block_dir = self.data_dir / "node_fast_block_times"
        self.gossip_config_path = Path(config.gossip_config)

    def orderbook_available(self) -> bool:
        connection: Optional[socket.socket] = None
        try:
            connection = socket.create_connection(
                (self.config.orderbook_host, self.config.orderbook_port),
                timeout=self.config.orderbook_connect_timeout_seconds,
            )
            connection.settimeout(self.config.orderbook_connect_timeout_seconds)
            websocket_key = base64.b64encode(os.urandom(16)).decode("ascii")
            request = (
                "GET /ws HTTP/1.1\r\n"
                f"Host: {self.config.orderbook_host}:{self.config.orderbook_port}\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {websocket_key}\r\n"
                "Sec-WebSocket-Version: 13\r\n\r\n"
            )
            connection.sendall(request.encode("ascii"))
            response = bytearray()
            while b"\r\n\r\n" not in response and len(response) < 16 * 1024:
                chunk = connection.recv(4096)
                if not chunk:
                    return False
                response.extend(chunk)
            header_lines = bytes(response).split(b"\r\n")
            if not header_lines or b" 101 " not in header_lines[0]:
                return False
            headers: Dict[bytes, bytes] = {}
            for line in header_lines[1:]:
                if b":" not in line:
                    continue
                name, value = line.split(b":", 1)
                headers[name.strip().lower()] = value.strip()
            expected_accept = base64.b64encode(
                hashlib.sha1(
                    (websocket_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode(
                        "ascii"
                    )
                ).digest()
            )
            return (
                headers.get(b"upgrade", b"").lower() == b"websocket"
                and b"upgrade" in headers.get(b"connection", b"").lower()
                and headers.get(b"sec-websocket-accept") == expected_accept
            )
        except (OSError, ValueError):
            return False
        finally:
            if connection is not None:
                connection.close()

    @staticmethod
    def log(message: str) -> None:
        print(f"{utc_iso()} {message}", flush=True)

    def run(self) -> int:
        self.log(
            f"experiment started: completed={len(self.journal.completed)} "
            f"target={self.config.target_peers}"
        )
        while len(self.journal.completed) < self.config.target_peers:
            if len(self.journal.attempts) >= self.config.max_attempts:
                message = (
                    f"max attempts reached ({self.config.max_attempts}) before target"
                )
                self.journal.write_state("failed", None, message)
                self.log(message)
                return 1

            attempt = len(self.journal.attempts) + 1
            self.journal.write_state("running", attempt)
            self.log(
                f"attempt {attempt}: redeploying node; "
                f"unique peers={len(self.journal.completed)}/{self.config.target_peers}"
            )
            record = self.run_attempt(attempt)
            self.journal.append_attempt(record)
            if record["status"] == "deploy_failed":
                self.log(
                    f"attempt {attempt}: deployment failed; recorded and retrying "
                    "with a new deployment"
                )
                continue
            if record["status"] == "completed":
                stats = record["node_ingress_ms"]
                self.log(
                    f"attempt {attempt}: completed peer={record['peer_ip']} "
                    f"samples={stats['count']} mean={stats['mean_ms']:.3f}ms "
                    f"p95={stats['p95_ms']:.3f}ms p99={stats['p99_ms']:.3f}ms"
                )
            else:
                self.log(f"attempt {attempt}: {record['status']} ({record['reason']})")

        self.journal.write_state("completed", None)
        self.log(f"experiment completed: {len(self.journal.completed)} unique peers")
        return 0

    def run_deploy(self, attempt: int, log_path: Path) -> Tuple[int, float, bool]:
        started = time.monotonic()
        with log_path.open("w", encoding="utf-8") as destination:
            destination.write(
                f"started_at={utc_iso()}\ncommand={shlex.join(self.config.deploy_command)}\n"
            )
            destination.flush()
            try:
                process = subprocess.Popen(
                    self.config.deploy_command,
                    cwd=str(NODE_DIR),
                    stdout=destination,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            except OSError as exc:
                destination.write(f"failed to start deployment: {exc}\n")
                return 127, time.monotonic() - started, False

            next_heartbeat = started + 30
            try:
                while process.poll() is None:
                    elapsed = time.monotonic() - started
                    if elapsed >= self.config.deploy_timeout_seconds:
                        os.killpg(process.pid, signal.SIGTERM)
                        try:
                            process.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            os.killpg(process.pid, signal.SIGKILL)
                            process.wait()
                        destination.write("deployment timed out\n")
                        return process.returncode or 124, elapsed, True
                    if time.monotonic() >= next_heartbeat:
                        self.log(
                            f"attempt {attempt}: deployment still running "
                            f"({elapsed:.0f}s; log={log_path})"
                        )
                        next_heartbeat += 30
                    time.sleep(1)
            except BaseException:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                raise
            return process.returncode, time.monotonic() - started, False

    def read_gossip_config(self) -> Optional[Dict[str, Any]]:
        try:
            with self.gossip_config_path.open("r", encoding="utf-8") as source:
                value = json.load(source)
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return None
        return value if isinstance(value, dict) else None

    def run_attempt(self, attempt: int) -> Dict[str, Any]:
        session_tail = DateJsonlTail(self.session_dir, start_at_end=True)
        fast_tail = DateJsonlTail(self.fast_block_dir, start_at_end=True)
        deployment_started_at = utc_iso()
        deployment_started_ns = utc_ns()
        log_path = self.journal.deploy_logs_dir / f"attempt_{attempt:03d}.log"
        return_code, deploy_duration, timed_out = self.run_deploy(attempt, log_path)
        deployment_finished_at = utc_iso()
        deployment_finished_ns = utc_ns()
        base: Dict[str, Any] = {
            "schema_version": 1,
            "attempt": attempt,
            "deployment_started_at": deployment_started_at,
            "deployment_finished_at": deployment_finished_at,
            "deployment_duration_seconds": deploy_duration,
            "deploy_command": self.config.deploy_command,
            "deploy_log": str(log_path.relative_to(self.journal.run_dir)),
            "gossip_config": self.read_gossip_config(),
            "orderbook_endpoint": (
                f"{self.config.orderbook_host}:{self.config.orderbook_port}"
            ),
            "measurement_eligible_at": deployment_finished_at,
            "finished_at": None,
        }
        if return_code != 0:
            return {
                **base,
                "status": "deploy_failed",
                "reason": (
                    "deployment timed out"
                    if timed_out
                    else f"deployment exited with status {return_code}"
                ),
                "finished_at": utc_iso(),
            }

        return self.monitor_attempt(
            base,
            deployment_started_ns,
            deployment_finished_ns,
            session_tail,
            fast_tail,
        )

    def failure(
        self,
        base: Dict[str, Any],
        status: str,
        reason: str,
        session: Optional[PeerSession] = None,
        peer_events: Optional[Sequence[PeerSession]] = None,
    ) -> Dict[str, Any]:
        result = {
            **base,
            "status": status,
            "reason": reason,
            "finished_at": utc_iso(),
        }
        if session is not None:
            result.update(
                {
                    "peer_ip": session.peer_ip,
                    "session_event_id": session.event_id,
                    "connected_at": session.connected_at,
                }
            )
        if peer_events:
            result["peer_events"] = [asdict(event) for event in peer_events]
        return result

    def monitor_attempt(
        self,
        base: Dict[str, Any],
        deployment_started_ns: int,
        measurement_not_before_ns: int,
        session_tail: DateJsonlTail,
        fast_tail: DateJsonlTail,
    ) -> Dict[str, Any]:
        attempt = int(base["attempt"])
        buffered: Deque[FastBlock] = deque(maxlen=self.config.max_buffered_blocks)
        peer_events: List[PeerSession] = []
        current: Optional[PeerSession] = None
        gate: Optional[StabilityGate] = None
        stable: Optional[StableWindow] = None
        samples: List[FastBlock] = []
        peer_deadline = time.monotonic() + self.config.peer_timeout_seconds
        stability_deadline: Optional[float] = None
        measurement_deadline: Optional[float] = None
        sample_duration_ns = round(self.config.sample_seconds * NS_PER_SECOND)
        checked_sample_count = 0
        next_orderbook_check = 0.0
        orderbook_unavailable_since: Optional[float] = None
        orderbook_outage_started_at: Optional[str] = None
        orderbook_monitor = {
            "endpoint": f"{self.config.orderbook_host}:{self.config.orderbook_port}",
            "check_interval_seconds": self.config.orderbook_check_seconds,
            "outage_grace_seconds": self.config.orderbook_outage_grace_seconds,
            "checks": 0,
            "failed_checks": 0,
            "recovered_outages": [],
        }
        base["orderbook_monitor"] = orderbook_monitor

        self.log(f"attempt {attempt}: waiting for a live ABCI peer")
        while True:
            now = time.monotonic()
            if now >= next_orderbook_check:
                orderbook_monitor["checks"] += 1
                if self.orderbook_available():
                    if orderbook_unavailable_since is not None:
                        orderbook_monitor["recovered_outages"].append(
                            {
                                "started_at": orderbook_outage_started_at,
                                "recovered_at": utc_iso(),
                                "duration_seconds": (
                                    now - orderbook_unavailable_since
                                ),
                            }
                        )
                        self.log(f"attempt {attempt}: orderbook connection restored")
                    orderbook_unavailable_since = None
                    orderbook_outage_started_at = None
                else:
                    orderbook_monitor["failed_checks"] += 1
                    if orderbook_unavailable_since is None:
                        orderbook_unavailable_since = now
                        orderbook_outage_started_at = utc_iso()
                        self.log(
                            f"attempt {attempt}: orderbook unavailable at "
                            f"{self.config.orderbook_host}:"
                            f"{self.config.orderbook_port}"
                        )
                    if (
                        now - orderbook_unavailable_since
                        >= self.config.orderbook_outage_grace_seconds
                    ):
                        orderbook_monitor["unrecovered_outage"] = {
                            "started_at": orderbook_outage_started_at,
                            "detected_at": utc_iso(),
                            "duration_seconds": now - orderbook_unavailable_since,
                        }
                        return self.failure(
                            base,
                            "orderbook_unavailable",
                            f"cannot connect to {self.config.orderbook_host}:"
                            f"{self.config.orderbook_port} for "
                            f"{now - orderbook_unavailable_since:.3f}s",
                            current,
                            peer_events,
                        )
                next_orderbook_check = now + self.config.orderbook_check_seconds

            new_sessions = [
                PeerSession.from_record(record) for record in session_tail.poll()
            ]
            new_sessions = [
                session
                for session in new_sessions
                if session.connected_at_ns >= deployment_started_ns
            ]
            if new_sessions:
                peer_events.extend(new_sessions)
                current_order = (
                    self.session_order(current) if current is not None else None
                )
                newer_sessions = [
                    session
                    for session in new_sessions
                    if current_order is None
                    or self.session_order(session) > current_order
                ]
                if newer_sessions:
                    latest = max(newer_sessions, key=self.session_order)
                    if stable is not None:
                        return self.failure(
                            base,
                            "peer_changed_during_measurement",
                            f"peer changed from {current.peer_ip} to {latest.peer_ip}",
                            current,
                            peer_events,
                        )
                    current = latest
                    if current.peer_ip in self.journal.tested_peers:
                        return self.failure(
                            base,
                            "duplicate_peer",
                            f"peer {current.peer_ip} was already measured",
                            current,
                            peer_events,
                        )
                    gate = StabilityGate(
                        self.config.stability_threshold_ms,
                        self.config.stability_seconds,
                        self.config.stability_min_samples,
                        self.config.max_sample_gap_seconds,
                    )
                    if stability_deadline is None:
                        stability_deadline = (
                            time.monotonic() + self.config.stability_timeout_seconds
                        )
                    samples = []
                    checked_sample_count = 0
                    self.log(
                        f"attempt {attempt}: peer={current.peer_ip} "
                        f"session={current.event_id}; waiting for "
                        f"{self.config.stability_seconds:g}s continuously <= "
                        f"{self.config.stability_threshold_ms:g}ms"
                    )
                    historical = list(buffered)
                    stable = self.consume_blocks(
                        historical,
                        current,
                        gate,
                        stable,
                        samples,
                        measurement_not_before_ns,
                    )
                    if stable is not None:
                        measurement_deadline = (
                            time.monotonic()
                            + self.config.sample_seconds
                            + self.config.measurement_grace_seconds
                        )
                        self.log(
                            f"attempt {attempt}: stability gate passed; "
                            f"collecting {self.config.sample_seconds:g}s"
                        )

            new_blocks = [FastBlock.from_record(record) for record in fast_tail.poll()]
            buffered.extend(new_blocks)
            if current is not None and gate is not None:
                previous_stable = stable
                stable = self.consume_blocks(
                    new_blocks,
                    current,
                    gate,
                    stable,
                    samples,
                    measurement_not_before_ns,
                )
                if previous_stable is None and stable is not None:
                    measurement_deadline = (
                        time.monotonic()
                        + self.config.sample_seconds
                        + self.config.measurement_grace_seconds
                    )
                    self.log(
                        f"attempt {attempt}: stability gate passed at "
                        f"height={stable.last_height}; collecting "
                        f"{self.config.sample_seconds:g}s"
                    )

            if stable is not None and len(samples) > checked_sample_count:
                previous_time = (
                    parse_utc_ns(stable.last_begin_block_wall_time)
                    if checked_sample_count == 0
                    else samples[checked_sample_count - 1].begin_ns
                )
                new_sample_times = [
                    block.begin_ns for block in samples[checked_sample_count:]
                ]
                maximum_gap_ns = max(
                    current_time - previous_time
                    for previous_time, current_time in zip(
                        [previous_time, *new_sample_times], new_sample_times
                    )
                )
                checked_sample_count = len(samples)
                if maximum_gap_ns > round(
                    self.config.max_sample_gap_seconds * NS_PER_SECOND
                ):
                    return self.failure(
                        base,
                        "measurement_gap",
                        f"measurement samples were interrupted for "
                        f"{maximum_gap_ns / NS_PER_SECOND:.3f}s",
                        current,
                        peer_events,
                    )

            if stable is not None and samples:
                measured_ns = samples[-1].begin_ns - samples[0].begin_ns
                if (
                    measured_ns >= sample_duration_ns
                    and orderbook_unavailable_since is None
                ):
                    changed = self.wait_for_late_session(
                        session_tail, current, deployment_started_ns
                    )
                    if changed is not None:
                        peer_events.append(changed)
                        return self.failure(
                            base,
                            "peer_changed_during_measurement",
                            f"peer changed from {current.peer_ip} to {changed.peer_ip}",
                            current,
                            peer_events,
                        )
                    return self.success(base, current, stable, samples, peer_events)

            now = time.monotonic()
            if current is None and now >= peer_deadline:
                return self.failure(
                    base,
                    "peer_timeout",
                    f"no live ABCI peer within {self.config.peer_timeout_seconds:g}s",
                    peer_events=peer_events,
                )
            if (
                stable is None
                and stability_deadline is not None
                and now >= stability_deadline
            ):
                return self.failure(
                    base,
                    "stability_timeout",
                    f"peer did not remain <= {self.config.stability_threshold_ms:g}ms "
                    f"for {self.config.stability_seconds:g}s",
                    current,
                    peer_events,
                )
            if (
                stable is not None
                and measurement_deadline is not None
                and now >= measurement_deadline
            ):
                return self.failure(
                    base,
                    "measurement_timeout",
                    f"did not capture a {self.config.sample_seconds:g}s window before timeout",
                    current,
                    peer_events,
                )
            time.sleep(self.config.poll_seconds)

    @staticmethod
    def session_order(session: PeerSession) -> Tuple[int, int, str]:
        return (session.connected_at_ns, session.first_height, session.event_id)

    @staticmethod
    def eligible(block: FastBlock, session: PeerSession) -> bool:
        return block.height >= session.first_height

    def consume_blocks(
        self,
        blocks: Iterable[FastBlock],
        session: PeerSession,
        gate: StabilityGate,
        stable: Optional[StableWindow],
        samples: List[FastBlock],
        measurement_not_before_ns: int,
    ) -> Optional[StableWindow]:
        for block in blocks:
            if (
                not self.eligible(block, session)
                or block.begin_ns < session.first_begin_block_wall_time_ns
                or block.begin_ns < measurement_not_before_ns
            ):
                continue
            if stable is None:
                stable = gate.add(block)
                continue
            stable_end_ns = parse_utc_ns(stable.last_begin_block_wall_time)
            if block.begin_ns > stable_end_ns:
                samples.append(block)
        return stable

    def wait_for_late_session(
        self,
        session_tail: DateJsonlTail,
        current: PeerSession,
        deployment_started_ns: int,
    ) -> Optional[PeerSession]:
        deadline = time.monotonic() + self.config.session_settle_seconds
        while True:
            sessions = [PeerSession.from_record(record) for record in session_tail.poll()]
            newer = [
                session
                for session in sessions
                if session.connected_at_ns >= deployment_started_ns
                and session.event_id != current.event_id
                and self.session_order(session) > self.session_order(current)
            ]
            if newer:
                return max(newer, key=self.session_order)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            time.sleep(min(self.config.poll_seconds, remaining))

    def success(
        self,
        base: Dict[str, Any],
        session: PeerSession,
        stable: StableWindow,
        samples: Sequence[FastBlock],
        peer_events: Sequence[PeerSession],
    ) -> Dict[str, Any]:
        attempt = int(base["attempt"])
        sequence = len(self.journal.completed) + 1
        duration_seconds = (samples[-1].begin_ns - samples[0].begin_ns) / NS_PER_SECOND
        raw_path = self.journal.write_samples(
            sequence, attempt, session.peer_ip, samples
        )
        return {
            **base,
            "status": "completed",
            "reason": None,
            "finished_at": utc_iso(),
            "peer_ip": session.peer_ip,
            "session_event_id": session.event_id,
            "connected_at": session.connected_at,
            "container_id": session.container_id,
            "stability_gate": {
                **asdict(stable),
                "threshold_ms": self.config.stability_threshold_ms,
            },
            "measurement": {
                "started_at": samples[0].begin_block_wall_time,
                "finished_at": samples[-1].begin_block_wall_time,
                "duration_seconds": duration_seconds,
                "first_height": samples[0].height,
                "last_height": samples[-1].height,
            },
            "node_ingress_ms": summarize_ingress(
                samples, self.config.stability_threshold_ms
            ),
            "raw_samples_file": raw_path,
            "peer_events": [asdict(event) for event in peer_events],
        }


def positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def nonnegative_float(value: str) -> float:
    parsed = float(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be zero or positive")
    return parsed


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def default_run_dir() -> Path:
    stamp = utc_now().strftime("%Y%m%dT%H%M%SZ")
    return SCRIPT_DIR / "results" / f"run_{stamp}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-peers", type=positive_int, default=20)
    parser.add_argument("--sample-seconds", type=positive_float, default=900.0)
    parser.add_argument(
        "--stability-threshold-ms", type=positive_float, default=500.0
    )
    parser.add_argument("--stability-seconds", type=positive_float, default=60.0)
    parser.add_argument("--stability-min-samples", type=positive_int, default=30)
    parser.add_argument(
        "--max-sample-gap-seconds", type=positive_float, default=5.0
    )
    parser.add_argument("--poll-seconds", type=positive_float, default=0.5)
    parser.add_argument("--peer-timeout-seconds", type=positive_float, default=900.0)
    parser.add_argument(
        "--stability-timeout-seconds", type=positive_float, default=1800.0
    )
    parser.add_argument(
        "--measurement-grace-seconds", type=nonnegative_float, default=300.0
    )
    parser.add_argument(
        "--session-settle-seconds", type=nonnegative_float, default=3.0
    )
    parser.add_argument("--orderbook-host", default="127.0.0.1")
    parser.add_argument("--orderbook-port", type=positive_int, default=8000)
    parser.add_argument(
        "--orderbook-check-seconds", type=positive_float, default=5.0
    )
    parser.add_argument(
        "--orderbook-outage-grace-seconds", type=nonnegative_float, default=15.0
    )
    parser.add_argument(
        "--orderbook-connect-timeout-seconds", type=positive_float, default=1.0
    )
    parser.add_argument("--deploy-timeout-seconds", type=positive_float, default=2700.0)
    parser.add_argument("--max-attempts", type=positive_int, default=400)
    parser.add_argument("--max-buffered-blocks", type=positive_int, default=1_000_000)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--gossip-config", type=Path, default=DEFAULT_GOSSIP_CONFIG)
    parser.add_argument(
        "--deploy-command",
        default=DEFAULT_DEPLOY_COMMAND,
        help="command parsed with shell-like quoting but executed without a shell",
    )
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument(
        "--resume", action="store_true", help="continue an existing --output-dir"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="validate and print config only"
    )
    parser.add_argument(
        "--allow-short-run",
        action="store_true",
        help="allow fewer than 20 peers or less than 15 minutes per peer for testing",
    )
    return parser


def config_from_args(args: argparse.Namespace) -> ExperimentConfig:
    command = shlex.split(args.deploy_command)
    if not command:
        raise ExperimentError("--deploy-command must not be empty")
    if not args.allow_short_run and args.sample_seconds < 900:
        raise ExperimentError(
            "formal runs require --sample-seconds >= 900; "
            "use --allow-short-run only for development checks"
        )
    if not args.allow_short_run and args.target_peers < 20:
        raise ExperimentError(
            "formal runs require --target-peers >= 20; "
            "use --allow-short-run only for development checks"
        )
    return ExperimentConfig(
        target_peers=args.target_peers,
        sample_seconds=args.sample_seconds,
        stability_threshold_ms=args.stability_threshold_ms,
        stability_seconds=args.stability_seconds,
        stability_min_samples=args.stability_min_samples,
        max_sample_gap_seconds=args.max_sample_gap_seconds,
        poll_seconds=args.poll_seconds,
        peer_timeout_seconds=args.peer_timeout_seconds,
        stability_timeout_seconds=args.stability_timeout_seconds,
        measurement_grace_seconds=args.measurement_grace_seconds,
        session_settle_seconds=args.session_settle_seconds,
        orderbook_host=args.orderbook_host,
        orderbook_port=args.orderbook_port,
        orderbook_check_seconds=args.orderbook_check_seconds,
        orderbook_outage_grace_seconds=args.orderbook_outage_grace_seconds,
        orderbook_connect_timeout_seconds=args.orderbook_connect_timeout_seconds,
        deploy_timeout_seconds=args.deploy_timeout_seconds,
        max_attempts=args.max_attempts,
        max_buffered_blocks=args.max_buffered_blocks,
        data_dir=str(args.data_dir.resolve()),
        gossip_config=str(args.gossip_config.resolve()),
        deploy_command=command,
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.resume and args.output_dir is None:
        parser.error("--resume requires --output-dir")
    try:
        config = config_from_args(args)
    except ExperimentError as exc:
        parser.exit(2, f"error: {exc}\n")

    output_dir = (args.output_dir or default_run_dir()).resolve()
    if args.dry_run:
        json.dump(
            {"output_dir": str(output_dir), "config": asdict(config)},
            sys.stdout,
            indent=2,
            ensure_ascii=False,
        )
        sys.stdout.write("\n")
        return 0

    lock_descriptor = os.open(DEFAULT_LOCK_PATH, os.O_WRONLY | os.O_CREAT, 0o644)
    try:
        try:
            fcntl.flock(lock_descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ExperimentError("another peer-latency experiment is running") from exc
        journal = RunJournal(output_dir, config, resume=args.resume)
        runner = ExperimentRunner(config, journal)
        try:
            return runner.run()
        except KeyboardInterrupt:
            journal.write_state("interrupted", None, "interrupted by user")
            runner.log(f"interrupted; resume with --output-dir {output_dir} --resume")
            return 130
        except (ExperimentError, OSError) as exc:
            journal.write_state("failed", None, str(exc))
            runner.log(f"fatal error: {exc}")
            return 1
    except ExperimentError as exc:
        parser.exit(1, f"error: {exc}\n")
    finally:
        os.close(lock_descriptor)


if __name__ == "__main__":
    raise SystemExit(main())
