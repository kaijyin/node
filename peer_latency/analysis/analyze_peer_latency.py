#!/usr/bin/env python3
"""Analyze near-sync Hyperliquid node ingress latency by live ABCI peer.

Peer sessions are joined to ``node_fast_block_times`` by height.  A session
owns heights from its ``first_height`` through the height immediately before
the next session.  If several sessions have the same first height, the latest
session owns that height and the earlier sessions have an empty range.

The primary distribution intentionally contains only blocks whose ingress
latency is at or below a configurable near-sync threshold.  This removes node
catch-up periods from the steady-state comparison, but the result is still not
a pure network RTT measurement: ingress also includes peer delivery, local
queueing, and clock skew between the block timestamp and this host.
"""

from __future__ import annotations

import argparse
import bisect
import calendar
import csv
import json
import math
import os
import re
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence, TextIO


DATE_FILE_RE = re.compile(r"^\d{8}$")
NS_PER_SECOND = 1_000_000_000
NS_PER_MILLISECOND = 1_000_000
MIB = 1024 * 1024
DEFAULT_DATA_DIR = Path(__file__).resolve().parents[3] / "node" / "data"


class AnalysisError(RuntimeError):
    """Raised when source data cannot produce a trustworthy analysis."""


@dataclass(frozen=True)
class PeerSession:
    event_id: str
    peer_ip: str
    connected_at: str
    connected_at_ns: int
    first_height: int
    source_date: str


class ReadThrottle:
    """Limit sequential source reads to reduce interference with the node."""

    def __init__(self, mebibytes_per_second: float) -> None:
        self.bytes_per_second = mebibytes_per_second * MIB
        self.started_at = time.monotonic()
        self.bytes_read = 0
        self.next_check = MIB

    def consume(self, byte_count: int) -> None:
        if self.bytes_per_second <= 0:
            return
        self.bytes_read += byte_count
        if self.bytes_read < self.next_check:
            return
        expected_elapsed = self.bytes_read / self.bytes_per_second
        actual_elapsed = time.monotonic() - self.started_at
        if expected_elapsed > actual_elapsed:
            time.sleep(expected_elapsed - actual_elapsed)
        self.next_check = self.bytes_read + MIB


class HistogramDistribution:
    """Bounded-memory distribution with exact mean and binned quantiles."""

    def __init__(self, bin_width_ns: int) -> None:
        if bin_width_ns <= 0:
            raise ValueError("bin_width_ns must be positive")
        self.bin_width_ns = bin_width_ns
        self.count = 0
        self.total_ns = 0
        self.minimum_ns: Optional[int] = None
        self.maximum_ns: Optional[int] = None
        self.bins: dict[int, int] = defaultdict(int)

    def add(self, value_ns: int) -> None:
        self.count += 1
        self.total_ns += value_ns
        self.minimum_ns = (
            value_ns if self.minimum_ns is None else min(self.minimum_ns, value_ns)
        )
        self.maximum_ns = (
            value_ns if self.maximum_ns is None else max(self.maximum_ns, value_ns)
        )
        bin_index = round(value_ns / self.bin_width_ns)
        self.bins[bin_index] += 1

    def _values_at_ranks(self, ranks: Sequence[int]) -> list[int]:
        if not ranks:
            return []
        sorted_requests = sorted(enumerate(ranks), key=lambda item: item[1])
        answers = [0] * len(ranks)
        request_index = 0
        cumulative = 0
        for bin_index, bin_count in sorted(self.bins.items()):
            next_cumulative = cumulative + bin_count
            while (
                request_index < len(sorted_requests)
                and sorted_requests[request_index][1] < next_cumulative
            ):
                original_index, _ = sorted_requests[request_index]
                answers[original_index] = bin_index * self.bin_width_ns
                request_index += 1
            cumulative = next_cumulative
            if request_index == len(sorted_requests):
                break
        return answers

    def quantiles_seconds(self, probabilities: Sequence[float]) -> list[Optional[float]]:
        if self.count == 0:
            return [None] * len(probabilities)
        positions = [(self.count - 1) * probability for probability in probabilities]
        lower_ranks = [math.floor(position) for position in positions]
        upper_ranks = [math.ceil(position) for position in positions]
        values = self._values_at_ranks(lower_ranks + upper_ranks)
        lower_values = values[: len(probabilities)]
        upper_values = values[len(probabilities) :]
        result: list[Optional[float]] = []
        for position, lower_rank, lower_value, upper_value in zip(
            positions, lower_ranks, lower_values, upper_values
        ):
            fraction = position - lower_rank
            interpolated = lower_value + (upper_value - lower_value) * fraction
            result.append(interpolated / NS_PER_SECOND)
        return result

    def summary(self) -> dict[str, Optional[float] | int]:
        if self.count == 0:
            return {
                "count": 0,
                "mean_seconds": None,
                "p50_seconds": None,
                "p95_seconds": None,
                "p99_seconds": None,
                "min_seconds": None,
                "max_seconds": None,
            }
        p50, p95, p99 = self.quantiles_seconds((0.50, 0.95, 0.99))
        return {
            "count": self.count,
            "mean_seconds": self.total_ns / self.count / NS_PER_SECOND,
            "p50_seconds": p50,
            "p95_seconds": p95,
            "p99_seconds": p99,
            "min_seconds": self.minimum_ns / NS_PER_SECOND,
            "max_seconds": self.maximum_ns / NS_PER_SECOND,
        }


@dataclass
class PeerAccumulator:
    peer_ip: str
    bin_width_ns: int
    total_session_ids: set[str] = field(default_factory=set)
    active_session_ids: set[str] = field(default_factory=set)
    all_blocks: int = 0
    all_ingress_total_ns: int = 0
    all_ingress_min_ns: Optional[int] = None
    all_ingress_max_ns: Optional[int] = None
    first_height: Optional[int] = None
    last_height: Optional[int] = None
    first_begin_block_wall_time: Optional[str] = None
    last_begin_block_wall_time: Optional[str] = None
    near_sync_ingress: HistogramDistribution = field(init=False)
    near_sync_apply: HistogramDistribution = field(init=False)
    near_sync_completion: HistogramDistribution = field(init=False)

    def __post_init__(self) -> None:
        self.near_sync_ingress = HistogramDistribution(self.bin_width_ns)
        self.near_sync_apply = HistogramDistribution(self.bin_width_ns)
        self.near_sync_completion = HistogramDistribution(self.bin_width_ns)

    def add_block(
        self,
        session_id: str,
        height: int,
        begin_block_wall_time: str,
        ingress_ns: int,
        apply_ns: int,
        threshold_ns: int,
    ) -> None:
        self.active_session_ids.add(session_id)
        self.all_blocks += 1
        self.all_ingress_total_ns += ingress_ns
        self.all_ingress_min_ns = (
            ingress_ns
            if self.all_ingress_min_ns is None
            else min(self.all_ingress_min_ns, ingress_ns)
        )
        self.all_ingress_max_ns = (
            ingress_ns
            if self.all_ingress_max_ns is None
            else max(self.all_ingress_max_ns, ingress_ns)
        )
        if self.first_height is None:
            self.first_height = height
            self.first_begin_block_wall_time = begin_block_wall_time
        self.last_height = height
        self.last_begin_block_wall_time = begin_block_wall_time
        if ingress_ns <= threshold_ns:
            self.near_sync_ingress.add(ingress_ns)
            self.near_sync_apply.add(apply_ns)
            self.near_sync_completion.add(ingress_ns + apply_ns)

    def as_dict(self, associated_blocks: int) -> dict[str, Any]:
        near_sync = self.near_sync_ingress.summary()
        all_mean = (
            self.all_ingress_total_ns / self.all_blocks / NS_PER_SECOND
            if self.all_blocks
            else None
        )
        return {
            "peer_ip": self.peer_ip,
            "sessions_total": len(self.total_session_ids),
            "sessions_with_blocks": len(self.active_session_ids),
            "blocks": self.all_blocks,
            "block_share_percent": (
                100 * self.all_blocks / associated_blocks if associated_blocks else 0.0
            ),
            "first_height": self.first_height,
            "last_height": self.last_height,
            "first_begin_block_wall_time": self.first_begin_block_wall_time,
            "last_begin_block_wall_time": self.last_begin_block_wall_time,
            "all_ingress_mean_seconds": all_mean,
            "all_ingress_min_seconds": (
                self.all_ingress_min_ns / NS_PER_SECOND
                if self.all_ingress_min_ns is not None
                else None
            ),
            "all_ingress_max_seconds": (
                self.all_ingress_max_ns / NS_PER_SECOND
                if self.all_ingress_max_ns is not None
                else None
            ),
            "near_sync_blocks": near_sync["count"],
            "near_sync_share_percent": (
                100 * int(near_sync["count"]) / self.all_blocks
                if self.all_blocks
                else 0.0
            ),
            "near_sync_ingress": near_sync,
            "near_sync_apply": self.near_sync_apply.summary(),
            "near_sync_completion": self.near_sync_completion.summary(),
        }


def parse_date(value: str) -> str:
    if not DATE_FILE_RE.fullmatch(value):
        raise argparse.ArgumentTypeError("date must use YYYYMMDD format")
    try:
        datetime.strptime(value, "%Y%m%d")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def iso_utc_to_ns(value: str) -> int:
    """Parse the node's UTC timestamp without discarding nanoseconds."""
    if len(value) < 19 or value[4] != "-" or value[7] != "-" or value[10] != "T":
        raise ValueError(f"unsupported timestamp: {value!r}")
    year = int(value[0:4])
    month = int(value[5:7])
    day = int(value[8:10])
    hour = int(value[11:13])
    minute = int(value[14:16])
    second = int(value[17:19])
    fraction = ""
    if len(value) > 19 and value[19] == ".":
        for character in value[20:]:
            if not character.isdigit():
                break
            fraction += character
    fraction_ns = int(fraction[:9].ljust(9, "0")) if fraction else 0
    whole_seconds = calendar.timegm((year, month, day, hour, minute, second))
    return whole_seconds * NS_PER_SECOND + fraction_ns


def date_files(directory: Path) -> list[Path]:
    if not directory.is_dir():
        raise AnalysisError(f"source directory does not exist: {directory}")
    return sorted(
        path
        for path in directory.iterdir()
        if path.is_file() and DATE_FILE_RE.fullmatch(path.name)
    )


def iter_complete_json_lines(path: Path) -> Iterable[tuple[int, bytes, dict[str, Any]]]:
    with path.open("rb") as source:
        for line_number, raw in enumerate(source, 1):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
            except json.JSONDecodeError as exc:
                if not raw.endswith(b"\n"):
                    break
                raise AnalysisError(f"invalid JSON in {path}:{line_number}: {exc}") from exc
            if not isinstance(record, dict):
                raise AnalysisError(f"expected JSON object in {path}:{line_number}")
            yield line_number, raw, record


def first_complete_json(path: Path) -> dict[str, Any]:
    for _, _, record in iter_complete_json_lines(path):
        return record
    raise AnalysisError(f"no complete JSON records in {path}")


def last_complete_json(path: Path) -> dict[str, Any]:
    size = path.stat().st_size
    if size == 0:
        raise AnalysisError(f"empty source file: {path}")
    read_size = min(size, 64 * 1024)
    while True:
        with path.open("rb") as source:
            source.seek(size - read_size)
            chunk = source.read(read_size)
        lines = chunk.splitlines()
        if size > read_size and lines:
            lines = lines[1:]
        for raw in reversed(lines):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(record, dict):
                return record
        if read_size == size:
            break
        read_size = min(size, read_size * 2)
    raise AnalysisError(f"no complete JSON records in {path}")


def load_sessions(paths: Sequence[Path]) -> list[PeerSession]:
    sessions: list[PeerSession] = []
    for path in paths:
        for line_number, _, record in iter_complete_json_lines(path):
            try:
                session = PeerSession(
                    event_id=str(record["event_id"]),
                    peer_ip=str(record["peer_ip"]),
                    connected_at=str(record["connected_at"]),
                    connected_at_ns=int(record["connected_at_ns"]),
                    first_height=int(record["first_height"]),
                    source_date=path.name,
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise AnalysisError(
                    f"invalid peer session in {path}:{line_number}: {exc}"
                ) from exc
            sessions.append(session)
    sessions.sort(key=lambda session: (session.first_height, session.connected_at_ns))
    if not sessions:
        raise AnalysisError("no peer sessions found")
    event_ids = [session.event_id for session in sessions]
    if len(event_ids) != len(set(event_ids)):
        raise AnalysisError("duplicate peer session event_id found")
    return sessions


def relevant_sessions(
    sessions: Sequence[PeerSession], lower_height: int, upper_height: int
) -> list[PeerSession]:
    selected: list[PeerSession] = []
    for index, session in enumerate(sessions):
        next_height = (
            sessions[index + 1].first_height
            if index + 1 < len(sessions)
            else upper_height + 1
        )
        end_height = next_height - 1
        has_nonempty_overlap = (
            session.first_height <= upper_height and end_height >= lower_height
        )
        is_empty_duplicate_in_range = (
            end_height < session.first_height
            and lower_height <= session.first_height <= upper_height
        )
        if has_nonempty_overlap or is_empty_duplicate_in_range:
            selected.append(session)
    return selected


def analyze(
    peer_sessions_dir: Path,
    fast_block_times_dir: Path,
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    start_height: Optional[int] = None,
    end_height: Optional[int] = None,
    sync_threshold_seconds: float = 2.0,
    quantile_bin_ms: float = 0.1,
    read_mbps: float = 25.0,
    progress: Optional[Callable[[str], None]] = None,
) -> dict[str, Any]:
    if sync_threshold_seconds <= 0:
        raise AnalysisError("sync threshold must be positive")
    if quantile_bin_ms <= 0:
        raise AnalysisError("quantile bin width must be positive")
    if read_mbps < 0:
        raise AnalysisError("read rate must be zero or positive")

    all_fast_paths = date_files(fast_block_times_dir)
    all_session_paths = date_files(peer_sessions_dir)
    if not all_fast_paths:
        raise AnalysisError("no fast-block date files found")
    if not all_session_paths:
        raise AnalysisError("no peer-session date files found")

    effective_end_date = end_date or all_fast_paths[-1].name
    session_paths = [path for path in all_session_paths if path.name <= effective_end_date]
    sessions = load_sessions(session_paths)
    effective_start_date = start_date or sessions[0].source_date
    if effective_start_date > effective_end_date:
        raise AnalysisError("start date is after end date")
    fast_paths = [
        path
        for path in all_fast_paths
        if effective_start_date <= path.name <= effective_end_date
    ]
    if not fast_paths:
        raise AnalysisError("no fast-block files in the selected date range")

    first_record = first_complete_json(fast_paths[0])
    last_record = last_complete_json(fast_paths[-1])
    try:
        first_data_height = int(first_record["height"])
        captured_end_height = int(last_record["height"])
    except (KeyError, TypeError, ValueError) as exc:
        raise AnalysisError(f"fast-block boundary record has no valid height: {exc}") from exc

    lower_height = max(first_data_height, sessions[0].first_height)
    if start_height is not None:
        lower_height = max(lower_height, start_height)
    upper_height = captured_end_height
    if end_height is not None:
        upper_height = min(upper_height, end_height)
    if lower_height > upper_height:
        raise AnalysisError("selected height range contains no peer-recorded blocks")

    selected_sessions = relevant_sessions(sessions, lower_height, upper_height)
    session_starts = [session.first_height for session in sessions]
    bin_width_ns = max(1, round(quantile_bin_ms * NS_PER_MILLISECOND))
    threshold_ns = round(sync_threshold_seconds * NS_PER_SECOND)
    peers: dict[str, PeerAccumulator] = {}
    for session in selected_sessions:
        accumulator = peers.setdefault(
            session.peer_ip, PeerAccumulator(session.peer_ip, bin_width_ns)
        )
        accumulator.total_session_ids.add(session.event_id)

    throttle = ReadThrottle(read_mbps)
    scanned_blocks = 0
    associated_blocks = 0
    unassigned_blocks = 0
    first_associated_wall_time: Optional[str] = None
    last_associated_wall_time: Optional[str] = None
    first_associated_height: Optional[int] = None
    last_associated_height: Optional[int] = None

    for path in fast_paths:
        file_scanned = 0
        file_associated = 0
        for line_number, raw, record in iter_complete_json_lines(path):
            throttle.consume(len(raw))
            try:
                height = int(record["height"])
            except (KeyError, TypeError, ValueError) as exc:
                raise AnalysisError(
                    f"invalid height in {path}:{line_number}: {exc}"
                ) from exc
            if height < lower_height:
                continue
            if height > upper_height:
                break
            scanned_blocks += 1
            file_scanned += 1
            session_index = bisect.bisect_right(session_starts, height) - 1
            if session_index < 0:
                unassigned_blocks += 1
                continue
            session = sessions[session_index]
            try:
                block_time = str(record["block_time"])
                begin_wall_time = str(record["begin_block_wall_time"])
                ingress_ns = iso_utc_to_ns(begin_wall_time) - iso_utc_to_ns(block_time)
                apply_ns = round(float(record["apply_duration"]) * NS_PER_SECOND)
            except (KeyError, TypeError, ValueError) as exc:
                raise AnalysisError(
                    f"invalid block timing in {path}:{line_number}: {exc}"
                ) from exc
            accumulator = peers.setdefault(
                session.peer_ip, PeerAccumulator(session.peer_ip, bin_width_ns)
            )
            accumulator.total_session_ids.add(session.event_id)
            accumulator.add_block(
                session.event_id,
                height,
                begin_wall_time,
                ingress_ns,
                apply_ns,
                threshold_ns,
            )
            associated_blocks += 1
            file_associated += 1
            if first_associated_height is None:
                first_associated_height = height
                first_associated_wall_time = begin_wall_time
            last_associated_height = height
            last_associated_wall_time = begin_wall_time
        if progress is not None:
            progress(
                f"scanned {path.name}: rows={file_scanned:,}, "
                f"associated={file_associated:,}"
            )

    peer_rows = [peer.as_dict(associated_blocks) for peer in peers.values()]
    peer_rows.sort(
        key=lambda row: (
            -int(row["near_sync_blocks"]),
            -int(row["blocks"]),
            str(row["peer_ip"]),
        )
    )
    return {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "metric": {
            "ingress": "begin_block_wall_time - block_time",
            "near_sync_rule": f"ingress <= {sync_threshold_seconds:g} seconds",
            "sync_threshold_seconds": sync_threshold_seconds,
            "quantile_bin_milliseconds": quantile_bin_ms,
            "quantile_max_rounding_error_milliseconds": quantile_bin_ms / 2,
        },
        "sources": {
            "peer_sessions_dir": str(peer_sessions_dir.resolve()),
            "fast_block_times_dir": str(fast_block_times_dir.resolve()),
        },
        "coverage": {
            "start_date": effective_start_date,
            "end_date": effective_end_date,
            "captured_end_height": captured_end_height,
            "first_height": first_associated_height,
            "last_height": last_associated_height,
            "first_begin_block_wall_time": first_associated_wall_time,
            "last_begin_block_wall_time": last_associated_wall_time,
            "sessions": len(selected_sessions),
            "sessions_with_blocks": len(
                {session_id for peer in peers.values() for session_id in peer.active_session_ids}
            ),
            "unique_peers": len(peers),
            "scanned_blocks": scanned_blocks,
            "associated_blocks": associated_blocks,
            "unassigned_blocks": unassigned_blocks,
            "association_coverage_percent": (
                100 * associated_blocks / scanned_blocks if scanned_blocks else 0.0
            ),
        },
        "peers": peer_rows,
    }


def format_seconds(value: Optional[float]) -> str:
    return "-" if value is None else f"{value:.3f}s"


def print_table(result: dict[str, Any], min_stable_samples: int, output: TextIO) -> None:
    coverage = result["coverage"]
    metric = result["metric"]
    print("Peer near-sync ingress latency", file=output)
    print(
        f"Range: {coverage['first_begin_block_wall_time']} .. "
        f"{coverage['last_begin_block_wall_time']} UTC",
        file=output,
    )
    print(
        f"Heights: {coverage['first_height']} .. {coverage['last_height']} | "
        f"blocks={coverage['associated_blocks']:,} | sessions={coverage['sessions']} | "
        f"peers={coverage['unique_peers']} | "
        f"coverage={coverage['association_coverage_percent']:.2f}%",
        file=output,
    )
    print(
        f"Filter: {metric['near_sync_rule']} | quantile bin="
        f"{metric['quantile_bin_milliseconds']:g}ms",
        file=output,
    )
    print(file=output)

    headers = (
        "Peer",
        "Sessions",
        "Stable blocks",
        "Stable %",
        "Mean",
        "P50",
        "P95",
        "P99",
        "Min",
        "Max",
    )
    rows: list[tuple[str, ...]] = []
    excluded: list[str] = []
    for peer in result["peers"]:
        stable = int(peer["near_sync_blocks"])
        if stable < min_stable_samples:
            excluded.append(
                f"{peer['peer_ip']} ({stable:,}/{int(peer['blocks']):,} stable blocks)"
            )
            continue
        ingress = peer["near_sync_ingress"]
        rows.append(
            (
                str(peer["peer_ip"]),
                f"{peer['sessions_with_blocks']}/{peer['sessions_total']}",
                f"{stable:,}",
                f"{peer['near_sync_share_percent']:.2f}%",
                format_seconds(ingress["mean_seconds"]),
                format_seconds(ingress["p50_seconds"]),
                format_seconds(ingress["p95_seconds"]),
                format_seconds(ingress["p99_seconds"]),
                format_seconds(ingress["min_seconds"]),
                format_seconds(ingress["max_seconds"]),
            )
        )
    widths = [len(header) for header in headers]
    for row in rows:
        widths = [max(width, len(value)) for width, value in zip(widths, row)]
    print(
        "  ".join(header.ljust(width) for header, width in zip(headers, widths)),
        file=output,
    )
    print("  ".join("-" * width for width in widths), file=output)
    for row in rows:
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)), file=output)
    if excluded:
        print(file=output)
        print(
            f"Below --min-stable-samples={min_stable_samples}: " + "; ".join(excluded),
            file=output,
        )


CSV_FIELDS = (
    "peer_ip",
    "sessions_total",
    "sessions_with_blocks",
    "blocks",
    "block_share_percent",
    "near_sync_blocks",
    "near_sync_share_percent",
    "near_sync_ingress_mean_seconds",
    "near_sync_ingress_p50_seconds",
    "near_sync_ingress_p95_seconds",
    "near_sync_ingress_p99_seconds",
    "near_sync_ingress_min_seconds",
    "near_sync_ingress_max_seconds",
    "near_sync_apply_mean_seconds",
    "near_sync_completion_mean_seconds",
    "all_ingress_mean_seconds",
    "all_ingress_min_seconds",
    "all_ingress_max_seconds",
    "first_height",
    "last_height",
    "first_begin_block_wall_time",
    "last_begin_block_wall_time",
)


def flatten_peer_for_csv(peer: dict[str, Any]) -> dict[str, Any]:
    ingress = peer["near_sync_ingress"]
    apply = peer["near_sync_apply"]
    completion = peer["near_sync_completion"]
    return {
        "peer_ip": peer["peer_ip"],
        "sessions_total": peer["sessions_total"],
        "sessions_with_blocks": peer["sessions_with_blocks"],
        "blocks": peer["blocks"],
        "block_share_percent": peer["block_share_percent"],
        "near_sync_blocks": peer["near_sync_blocks"],
        "near_sync_share_percent": peer["near_sync_share_percent"],
        "near_sync_ingress_mean_seconds": ingress["mean_seconds"],
        "near_sync_ingress_p50_seconds": ingress["p50_seconds"],
        "near_sync_ingress_p95_seconds": ingress["p95_seconds"],
        "near_sync_ingress_p99_seconds": ingress["p99_seconds"],
        "near_sync_ingress_min_seconds": ingress["min_seconds"],
        "near_sync_ingress_max_seconds": ingress["max_seconds"],
        "near_sync_apply_mean_seconds": apply["mean_seconds"],
        "near_sync_completion_mean_seconds": completion["mean_seconds"],
        "all_ingress_mean_seconds": peer["all_ingress_mean_seconds"],
        "all_ingress_min_seconds": peer["all_ingress_min_seconds"],
        "all_ingress_max_seconds": peer["all_ingress_max_seconds"],
        "first_height": peer["first_height"],
        "last_height": peer["last_height"],
        "first_begin_block_wall_time": peer["first_begin_block_wall_time"],
        "last_begin_block_wall_time": peer["last_begin_block_wall_time"],
    }


def atomic_write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as destination:
            json.dump(value, destination, indent=2, ensure_ascii=False)
            destination.write("\n")
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def atomic_write_csv(path: Path, peers: Sequence[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="") as destination:
            writer = csv.DictWriter(destination, fieldnames=CSV_FIELDS)
            writer.writeheader()
            for peer in peers:
                writer.writerow(flatten_peer_for_csv(peer))
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Analyze near-sync node ingress latency by live ABCI peer."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=f"node data root (default: {DEFAULT_DATA_DIR})",
    )
    parser.add_argument("--peer-sessions-dir", type=Path)
    parser.add_argument("--fast-block-times-dir", type=Path)
    parser.add_argument("--start-date", type=parse_date, help="inclusive YYYYMMDD")
    parser.add_argument("--end-date", type=parse_date, help="inclusive YYYYMMDD")
    parser.add_argument("--start-height", type=int)
    parser.add_argument("--end-height", type=int)
    parser.add_argument("--sync-threshold-seconds", type=float, default=2.0)
    parser.add_argument(
        "--quantile-bin-ms",
        type=float,
        default=0.1,
        help="quantile histogram resolution in milliseconds (default: 0.1)",
    )
    parser.add_argument(
        "--read-mbps",
        type=float,
        default=25.0,
        help="sequential read limit in MiB/s; 0 disables throttling (default: 25)",
    )
    parser.add_argument(
        "--min-stable-samples",
        type=int,
        default=100,
        help="minimum near-sync samples shown in the console table (default: 100)",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        help="write peer_latency_summary.json and peer_latency_near_sync.csv",
    )
    parser.add_argument(
        "--format", choices=("table", "json"), default="table", dest="output_format"
    )
    parser.add_argument("--quiet", action="store_true", help="hide per-file progress")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.min_stable_samples < 0:
        parser.error("--min-stable-samples must be zero or positive")
    peer_sessions_dir = args.peer_sessions_dir or args.data_dir / "node_abci_peer_sessions"
    fast_block_times_dir = (
        args.fast_block_times_dir or args.data_dir / "node_fast_block_times"
    )
    progress = None if args.quiet else lambda message: print(message, file=sys.stderr)
    try:
        result = analyze(
            peer_sessions_dir,
            fast_block_times_dir,
            start_date=args.start_date,
            end_date=args.end_date,
            start_height=args.start_height,
            end_height=args.end_height,
            sync_threshold_seconds=args.sync_threshold_seconds,
            quantile_bin_ms=args.quantile_bin_ms,
            read_mbps=args.read_mbps,
            progress=progress,
        )
    except (AnalysisError, OSError) as exc:
        parser.exit(1, f"error: {exc}\n")

    if args.output_dir is not None:
        json_path = args.output_dir / "peer_latency_summary.json"
        csv_path = args.output_dir / "peer_latency_near_sync.csv"
        atomic_write_json(json_path, result)
        atomic_write_csv(csv_path, result["peers"])
        if not args.quiet:
            print(f"wrote {json_path}", file=sys.stderr)
            print(f"wrote {csv_path}", file=sys.stderr)

    if args.output_format == "json":
        json.dump(result, sys.stdout, indent=2, ensure_ascii=False)
        sys.stdout.write("\n")
    else:
        print_table(result, args.min_stable_samples, sys.stdout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
