#!/usr/bin/env python3
"""Verify and publish the completed 20-peer latency experiment."""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence


ANALYSIS_DIR = Path(__file__).resolve().parent
PEER_LATENCY_DIR = ANALYSIS_DIR.parent
if str(PEER_LATENCY_DIR) not in sys.path:
    sys.path.insert(0, str(PEER_LATENCY_DIR))

from run_peer_latency_experiment import linear_quantile, parse_utc_ns


MEAN_LATENCY_THRESHOLD_MS = 165.0


class VerificationError(RuntimeError):
    """Raised when a run does not meet the formal experiment contract."""


OUTPUT_FIELDS = (
    "sequence",
    "attempt",
    "peer_ip",
    "latency_class",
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
    "over_500ms_count",
    "over_500ms_percent",
    "raw_samples_file",
    "raw_samples_sha256",
)


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def read_json_object(path: Path) -> Dict[str, Any]:
    try:
        with path.open("r", encoding="utf-8") as source:
            value = json.load(source)
    except (OSError, json.JSONDecodeError) as exc:
        raise VerificationError(f"cannot read {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise VerificationError(f"expected a JSON object in {path}")
    return value


def require_number(value: Any, label: str) -> float:
    if isinstance(value, bool):
        raise VerificationError(f"{label} is not numeric")
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise VerificationError(f"{label} is not numeric") from exc
    if not math.isfinite(number):
        raise VerificationError(f"{label} is not finite")
    return number


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while True:
            chunk = source.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def summarize_values(values_ms: Sequence[float]) -> Dict[str, float | int]:
    if not values_ms:
        raise VerificationError("raw sample file contains no samples")
    ordered = sorted(values_ms)
    count = len(ordered)
    mean = math.fsum(ordered) / count
    variance = math.fsum((value - mean) ** 2 for value in ordered) / count
    over = sum(value > 500.0 for value in ordered)
    return {
        "count": count,
        "mean_ms": mean,
        "stdev_ms": math.sqrt(variance),
        "p50_ms": linear_quantile(ordered, 0.50),
        "p95_ms": linear_quantile(ordered, 0.95),
        "p99_ms": linear_quantile(ordered, 0.99),
        "min_ms": ordered[0],
        "max_ms": ordered[-1],
        "over_500ms_count": over,
        "over_500ms_percent": 100.0 * over / count,
    }


def latency_class(mean_ms: float) -> str:
    return (
        "low_latency"
        if mean_ms < MEAN_LATENCY_THRESHOLD_MS
        else "high_latency"
    )


def peer_groups(peers: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    ordered = sorted(peers, key=lambda row: (float(row["mean_ms"]), row["peer_ip"]))

    def compact(group: str) -> List[Dict[str, Any]]:
        selected = [row for row in ordered if row["latency_class"] == group]
        return [
            {
                "latency_rank": rank,
                "sequence": row["sequence"],
                "peer_ip": row["peer_ip"],
                "mean_ms": row["mean_ms"],
            }
            for rank, row in enumerate(selected, 1)
        ]

    return {
        "classification_metric": "mean_ms",
        "threshold_ms": MEAN_LATENCY_THRESHOLD_MS,
        "low_latency_rule": "mean_ms < 165",
        "high_latency_rule": "mean_ms >= 165",
        "low_latency": compact("low_latency"),
        "high_latency": compact("high_latency"),
    }


def resolve_raw_path(run_dir: Path, relative_name: Any) -> Path:
    if not isinstance(relative_name, str) or not relative_name:
        raise VerificationError("missing raw_samples_file")
    run_root = run_dir.resolve()
    candidate = (run_root / relative_name).resolve()
    try:
        candidate.relative_to(run_root)
    except ValueError as exc:
        raise VerificationError(f"raw sample path leaves run directory: {relative_name}") from exc
    if not candidate.is_file():
        raise VerificationError(f"raw sample file is missing: {candidate}")
    return candidate


def read_samples(path: Path, max_gap_seconds: float) -> Dict[str, Any]:
    values_ms: List[float] = []
    heights: List[int] = []
    begin_times: List[str] = []
    begin_ns: List[int] = []
    try:
        with gzip.open(path, "rt", encoding="utf-8", newline="") as source:
            reader = csv.DictReader(source)
            required = {
                "height",
                "block_time",
                "begin_block_wall_time",
                "node_ingress_ms",
            }
            if reader.fieldnames is None or not required.issubset(reader.fieldnames):
                raise VerificationError(f"unexpected columns in {path}")
            for line_number, row in enumerate(reader, 2):
                try:
                    height = int(row["height"])
                    begin_time = row["begin_block_wall_time"]
                    timestamp_ns = parse_utc_ns(begin_time)
                    latency_ms = require_number(
                        row["node_ingress_ms"], f"{path}:{line_number} latency"
                    )
                except (KeyError, TypeError, ValueError) as exc:
                    raise VerificationError(
                        f"invalid sample in {path}:{line_number}: {exc}"
                    ) from exc
                if heights and height <= heights[-1]:
                    raise VerificationError(f"non-increasing height in {path}:{line_number}")
                if begin_ns and timestamp_ns <= begin_ns[-1]:
                    raise VerificationError(f"non-increasing timestamp in {path}:{line_number}")
                if begin_ns:
                    gap = (timestamp_ns - begin_ns[-1]) / 1_000_000_000
                    if gap > max_gap_seconds + 1e-9:
                        raise VerificationError(
                            f"sample gap {gap:.6f}s exceeds {max_gap_seconds:g}s in {path}"
                        )
                heights.append(height)
                begin_times.append(begin_time)
                begin_ns.append(timestamp_ns)
                values_ms.append(latency_ms)
    except (OSError, UnicodeError, csv.Error) as exc:
        raise VerificationError(f"cannot read {path}: {exc}") from exc

    stats = summarize_values(values_ms)
    stats.update(
        {
            "first_height": heights[0],
            "last_height": heights[-1],
            "started_at": begin_times[0],
            "finished_at": begin_times[-1],
            "duration_seconds": (begin_ns[-1] - begin_ns[0]) / 1_000_000_000,
        }
    )
    return stats


def assert_close(actual: Any, expected: Any, label: str) -> None:
    actual_number = require_number(actual, f"{label} (raw)")
    expected_number = require_number(expected, f"{label} (summary)")
    if not math.isclose(actual_number, expected_number, rel_tol=1e-9, abs_tol=1e-6):
        raise VerificationError(
            f"{label} mismatch: raw={actual_number!r}, summary={expected_number!r}"
        )


def verify_peer(
    run_dir: Path,
    record: Dict[str, Any],
    sequence: int,
    minimum_duration_seconds: float,
    maximum_gap_seconds: float,
) -> Dict[str, Any]:
    peer_ip = str(record.get("peer_ip") or "")
    if not peer_ip:
        raise VerificationError(f"peer {sequence} has no IP")
    if record.get("status") != "completed":
        raise VerificationError(f"peer {peer_ip} is not completed")

    gate = record.get("stability_gate")
    if not isinstance(gate, dict):
        raise VerificationError(f"peer {peer_ip} has no stability gate")
    if require_number(gate.get("threshold_ms"), f"peer {peer_ip} gate threshold") > 500:
        raise VerificationError(f"peer {peer_ip} gate threshold exceeds 500ms")
    if require_number(gate.get("duration_seconds"), f"peer {peer_ip} gate duration") < 60:
        raise VerificationError(f"peer {peer_ip} stability gate is shorter than 60s")
    if int(gate.get("samples") or 0) < 30:
        raise VerificationError(f"peer {peer_ip} stability gate has fewer than 30 samples")

    measurement = record.get("measurement")
    stored_stats = record.get("node_ingress_ms")
    if not isinstance(measurement, dict) or not isinstance(stored_stats, dict):
        raise VerificationError(f"peer {peer_ip} has incomplete measurement metadata")
    if (
        require_number(
            measurement.get("duration_seconds"), f"peer {peer_ip} duration"
        )
        < minimum_duration_seconds
    ):
        raise VerificationError(
            f"peer {peer_ip} measurement is shorter than {minimum_duration_seconds:g}s"
        )

    raw_path = resolve_raw_path(run_dir, record.get("raw_samples_file"))
    raw = read_samples(raw_path, maximum_gap_seconds)
    if raw["duration_seconds"] < minimum_duration_seconds:
        raise VerificationError(
            f"peer {peer_ip} raw window is only {raw['duration_seconds']:.6f}s"
        )
    for key in ("first_height", "last_height", "started_at", "finished_at"):
        if raw[key] != measurement.get(key):
            raise VerificationError(
                f"peer {peer_ip} {key} mismatch: raw={raw[key]!r}, "
                f"summary={measurement.get(key)!r}"
            )
    assert_close(raw["duration_seconds"], measurement.get("duration_seconds"), f"peer {peer_ip} duration")

    stored_to_raw = {
        "count": "count",
        "mean_ms": "mean_ms",
        "stdev_ms": "stdev_ms",
        "p50_ms": "p50_ms",
        "p95_ms": "p95_ms",
        "p99_ms": "p99_ms",
        "min_ms": "min_ms",
        "max_ms": "max_ms",
        "over_stability_threshold_count": "over_500ms_count",
        "over_stability_threshold_percent": "over_500ms_percent",
    }
    for stored_key, raw_key in stored_to_raw.items():
        assert_close(raw[raw_key], stored_stats.get(stored_key), f"peer {peer_ip} {stored_key}")

    monitor = record.get("orderbook_monitor")
    if not isinstance(monitor, dict) or int(monitor.get("checks") or 0) <= 0:
        raise VerificationError(f"peer {peer_ip} has no orderbook availability checks")
    if "unrecovered_outage" in monitor:
        raise VerificationError(f"peer {peer_ip} has an unrecovered orderbook outage")

    mean_ms = raw["mean_ms"]
    return {
        "sequence": sequence,
        "attempt": record.get("attempt"),
        "peer_ip": peer_ip,
        "latency_class": latency_class(mean_ms),
        "session_event_id": record.get("session_event_id"),
        "connected_at": record.get("connected_at"),
        "measurement_started_at": raw["started_at"],
        "measurement_finished_at": raw["finished_at"],
        "measurement_duration_seconds": raw["duration_seconds"],
        "first_height": raw["first_height"],
        "last_height": raw["last_height"],
        "count": raw["count"],
        "mean_ms": mean_ms,
        "stdev_ms": raw["stdev_ms"],
        "p50_ms": raw["p50_ms"],
        "p95_ms": raw["p95_ms"],
        "p99_ms": raw["p99_ms"],
        "min_ms": raw["min_ms"],
        "max_ms": raw["max_ms"],
        "over_500ms_count": raw["over_500ms_count"],
        "over_500ms_percent": raw["over_500ms_percent"],
        "raw_samples_file": str(raw_path.relative_to(run_dir.resolve())),
        "raw_samples_sha256": sha256_file(raw_path),
    }


def verify_run(
    run_dir: Path,
    minimum_peers: int = 20,
    minimum_duration_seconds: float = 900.0,
) -> Dict[str, Any]:
    run_dir = run_dir.resolve()
    state = read_json_object(run_dir / "state.json")
    summary = read_json_object(run_dir / "summary.json")
    if state.get("status") != "completed":
        raise VerificationError(
            f"experiment is not completed (state={state.get('status')!r})"
        )
    config = summary.get("config")
    peers = summary.get("peers")
    if not isinstance(config, dict) or not isinstance(peers, list):
        raise VerificationError("summary.json has no config or peer list")
    if int(config.get("target_peers") or 0) < minimum_peers:
        raise VerificationError(f"configured target is below {minimum_peers} peers")
    if require_number(config.get("sample_seconds"), "configured sample duration") < minimum_duration_seconds:
        raise VerificationError("configured sample duration is below the formal minimum")
    if require_number(config.get("stability_threshold_ms"), "configured stability threshold") > 500:
        raise VerificationError("configured stability threshold exceeds 500ms")
    if require_number(config.get("stability_seconds"), "configured stability duration") < 60:
        raise VerificationError("configured stability duration is below 60s")
    if int(config.get("stability_min_samples") or 0) < 30:
        raise VerificationError("configured stability minimum is below 30 samples")
    if len(peers) < minimum_peers:
        raise VerificationError(f"only {len(peers)} completed peers; need {minimum_peers}")
    if int(summary.get("completed_peers") or 0) != len(peers):
        raise VerificationError("completed_peers does not match the peer list")
    if int(state.get("completed_peers") or 0) != len(peers):
        raise VerificationError("state.json completed_peers does not match summary.json")

    maximum_gap = require_number(config.get("max_sample_gap_seconds"), "maximum sample gap")
    verified = [
        verify_peer(run_dir, record, index, minimum_duration_seconds, maximum_gap)
        for index, record in enumerate(peers, 1)
    ]
    peer_ips = [row["peer_ip"] for row in verified]
    if len(peer_ips) != len(set(peer_ips)):
        raise VerificationError("completed peer IPs are not unique")

    return {
        "schema_version": 1,
        "verification_status": "passed",
        "verified_at": utc_iso(),
        "source_run_dir": str(run_dir),
        "minimum_contract": {
            "unique_peers": minimum_peers,
            "measurement_seconds_per_peer": minimum_duration_seconds,
            "stability_seconds": 60,
            "stability_threshold_ms": 500,
            "stability_min_samples": 30,
        },
        "completed_peers": len(verified),
        "unique_peer_ips": sorted(peer_ips),
        "total_verified_measurement_seconds": math.fsum(
            row["measurement_duration_seconds"] for row in verified
        ),
        "peer_groups": peer_groups(verified),
        "peers": verified,
    }


def atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="") as destination:
            destination.write(content)
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def write_outputs(result: Dict[str, Any], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    atomic_write(
        output_dir / "peer_latency_20x15m.json",
        json.dumps(result, indent=2, ensure_ascii=False) + "\n",
    )

    csv_path = output_dir / "peer_latency_20x15m.csv"
    temporary = csv_path.with_name(f".{csv_path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="") as destination:
            writer = csv.DictWriter(destination, fieldnames=OUTPUT_FIELDS)
            writer.writeheader()
            writer.writerows(result["peers"])
            destination.flush()
            os.fsync(destination.fileno())
        os.replace(temporary, csv_path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass

    lines = [
        "# Peer latency 20 × 15 分钟正式结果",
        "",
        f"- 校验状态：`{result['verification_status']}`",
        f"- 唯一 peer：{result['completed_peers']}",
        f"- 有效采样总时长：{result['total_verified_measurement_seconds'] / 3600:.3f} 小时",
        f"- 原始 run：`{result['source_run_dir']}`",
        "- 延迟分类：`mean_ms < 165` 为 low_latency，`mean_ms >= 165` 为 high_latency",
        "",
        "| # | Peer | 分类 | 样本 | 均值 ms | P50 ms | P95 ms | P99 ms | 最小 ms | 最大 ms | >500ms |",
        "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in result["peers"]:
        lines.append(
            f"| {row['sequence']} | {row['peer_ip']} | {row['latency_class']} | "
            f"{row['count']} | "
            f"{row['mean_ms']:.3f} | {row['p50_ms']:.3f} | {row['p95_ms']:.3f} | "
            f"{row['p99_ms']:.3f} | {row['min_ms']:.3f} | {row['max_ms']:.3f} | "
            f"{row['over_500ms_count']} ({row['over_500ms_percent']:.2f}%) |"
        )
    atomic_write(output_dir / "peer_latency_20x15m.md", "\n".join(lines) + "\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--minimum-peers", type=int, default=20)
    parser.add_argument("--minimum-duration-seconds", type=float, default=900.0)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.minimum_peers <= 0 or args.minimum_duration_seconds <= 0:
        raise SystemExit("minimums must be positive")
    output_dir = (
        args.output_dir
        if args.output_dir is not None
        else ANALYSIS_DIR / "results" / args.run_dir.resolve().name
    ).resolve()
    try:
        result = verify_run(
            args.run_dir, args.minimum_peers, args.minimum_duration_seconds
        )
        write_outputs(result, output_dir)
    except VerificationError as exc:
        print(f"verification failed: {exc}", file=sys.stderr)
        return 1
    print(
        f"verified {result['completed_peers']} unique peers; outputs={output_dir}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
