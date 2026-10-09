#!/usr/bin/env python3
"""Wait for fresh node blocks to advance, without calling a local HTTP API."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class Block:
    height: int
    block_time: float
    begin_time: float


def utc_seconds(value: str) -> float:
    # Python 3.9 needs at most six fractional digits; readiness uses seconds.
    value = re.sub(r"(\.\d{6})\d+", r"\1", value)
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.timestamp()


def latest_block(directory: Path) -> Optional[Block]:
    """Read a bounded tail, ignoring unfinished writes and malformed records."""
    try:
        paths = sorted(p for p in directory.iterdir()
                       if re.fullmatch(r"\d{8}", p.name) and p.is_file())
    except FileNotFoundError:
        return None
    # At UTC rollover the new day's file may still be empty or incomplete.
    for path in reversed(paths[-2:]):
        try:
            with path.open("rb") as source:
                size = source.seek(0, os.SEEK_END)
                offset = max(0, size - 65536)
                source.seek(offset)
                rows = source.read(size - offset).split(b"\n")[:-1]
                if offset:
                    rows = rows[1:]
        except FileNotFoundError:
            continue
        for raw in reversed(rows):
            try:
                row = json.loads(raw)
                height = row["height"]
                if type(height) is not int or height <= 0:
                    continue
                return Block(height, utc_seconds(row["block_time"]),
                             utc_seconds(row["begin_block_wall_time"]))
            except (ValueError, TypeError, KeyError, OverflowError):
                continue
    return None


def wait_for_blocks(directory: Path, timeout: float, max_age: float, poll: float) -> Block:
    started = time.time()
    deadline = time.monotonic() + timeout
    previous = latest_block(directory)
    observed = "no complete block records"
    while True:
        current = latest_block(directory)
        now = time.time()
        if current is not None:
            block_age = now - current.block_time
            wall_age = now - current.begin_time
            observed = (f"height={current.height}, block_age={block_age:.3f}s, "
                        f"wall_age={wall_age:.3f}s")
            if (previous is not None and current.height > previous.height
                    and current.begin_time >= started
                    and 0 <= block_age <= max_age and 0 <= wall_age <= max_age):
                return current
        previous = current
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Node blocks did not become fresh and advance within "
                               f"{timeout:g}s ({directory}; {observed})")
        time.sleep(min(poll, remaining))


def positive_seconds(value: str) -> float:
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise argparse.ArgumentTypeError("must be a finite positive number")
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocks-dir", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=positive_seconds, default=600)
    parser.add_argument("--max-age-seconds", type=positive_seconds, default=30)
    parser.add_argument("--poll-seconds", type=positive_seconds, default=1)
    args = parser.parse_args()
    try:
        block = wait_for_blocks(args.blocks_dir, args.timeout_seconds,
                                args.max_age_seconds, args.poll_seconds)
    except (OSError, TimeoutError) as error:
        print(f"Node readiness failed: {error}", file=sys.stderr)
        return 1
    print(f"Node blocks are fresh and advancing: height={block.height}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
