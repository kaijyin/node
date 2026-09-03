#!/usr/bin/env python3
"""Mirror live node file appends into the block ring for non-invasive testing.

This relay is deliberately labelled shadow-only: it observes data after the
filesystem notification and therefore validates correctness/failover, not the
latency saving of the real in-process LD_PRELOAD producer.
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import os
from pathlib import Path
import select
import signal
import struct
import sys
import time


IN_MODIFY = 0x00000002
IN_CREATE = 0x00000100
IN_MOVED_TO = 0x00000080
IN_ISDIR = 0x40000000
IN_Q_OVERFLOW = 0x00004000
WATCH_MASK = IN_MODIFY | IN_CREATE | IN_MOVED_TO
EVENT_HEADER = struct.Struct("iIII")

SOURCES = {
    "node_fills_by_block": 1,
    "node_order_statuses_by_block": 2,
    "node_raw_book_diffs_by_block": 3,
    "node_twap_statuses_by_block": 4,
    "node_fast_block_times": 5,
}


class Relay:
    def __init__(self, data_dir: Path, library: Path, ring: Path, capacity: int) -> None:
        os.environ["HL_BLOCK_RING_PATH"] = str(ring)
        os.environ["HL_BLOCK_RING_CAPACITY_BYTES"] = str(capacity)
        self.library = ctypes.CDLL(str(library), use_errno=True)
        self.library.hl_block_ring_publish.argtypes = [
            ctypes.c_ubyte,
            ctypes.c_void_p,
            ctypes.c_size_t,
        ]
        self.library.hl_block_ring_publish.restype = ctypes.c_int
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.libc.inotify_init1.argtypes = [ctypes.c_int]
        self.libc.inotify_init1.restype = ctypes.c_int
        self.libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        self.libc.inotify_add_watch.restype = ctypes.c_int
        self.inotify_fd = self.libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.inotify_fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        self.data_dir = data_dir
        self.watches: dict[int, tuple[Path, int]] = {}
        self.inputs: dict[int, tuple[Path, object]] = {}
        self.running = True

    def add_tree(self, root: Path, source: int) -> None:
        for directory, child_dirs, _ in os.walk(root):
            self.add_watch(Path(directory), source)
            child_dirs.sort()

    def add_watch(self, directory: Path, source: int) -> None:
        descriptor = self.libc.inotify_add_watch(
            self.inotify_fd, os.fsencode(directory), WATCH_MASK
        )
        if descriptor < 0:
            error = ctypes.get_errno()
            if error not in (errno.ENOENT, errno.ENOTDIR):
                raise OSError(error, f"inotify_add_watch({directory})")
            return
        self.watches[descriptor] = (directory, source)

    @staticmethod
    def newest_file(root: Path) -> Path | None:
        candidates = [path for path in root.rglob("*") if path.is_file()]
        if not candidates:
            return None
        return max(candidates, key=lambda path: (path.stat().st_mtime_ns, str(path)))

    def initialize(self) -> None:
        for directory_name, source in SOURCES.items():
            root = self.data_dir / directory_name
            self.add_tree(root, source)
            latest = self.newest_file(root)
            if latest is not None:
                stream = latest.open("rb", buffering=0)
                stream.seek(0, os.SEEK_END)
                self.inputs[source] = (latest, stream)

    def publish(self, source: int, data: bytes) -> None:
        if not data:
            return
        buffer = ctypes.create_string_buffer(data)
        if self.library.hl_block_ring_publish(source, buffer, len(data)) != 0:
            error = ctypes.get_errno()
            raise OSError(error, "hl_block_ring_publish")

    def drain_stream(self, source: int, stream: object) -> None:
        while True:
            chunk = stream.read(1024 * 1024)
            if not chunk:
                return
            self.publish(source, chunk)

    def process_file(self, path: Path, source: int) -> None:
        current = self.inputs.get(source)
        if current is None or current[0] != path:
            if current is not None:
                self.drain_stream(source, current[1])
                current[1].close()
            try:
                stream = path.open("rb", buffering=0)
            except FileNotFoundError:
                return
            self.inputs[source] = (path, stream)
        self.drain_stream(source, self.inputs[source][1])

    def handle_events(self) -> None:
        try:
            payload = os.read(self.inotify_fd, 1024 * 1024)
        except BlockingIOError:
            return
        offset = 0
        while offset < len(payload):
            watch, mask, _cookie, name_length = EVENT_HEADER.unpack_from(payload, offset)
            offset += EVENT_HEADER.size
            raw_name = payload[offset : offset + name_length]
            offset += name_length
            if mask & IN_Q_OVERFLOW:
                raise RuntimeError("inotify queue overflow")
            watched = self.watches.get(watch)
            if watched is None or not raw_name:
                continue
            name = os.fsdecode(raw_name.split(b"\0", 1)[0])
            path = watched[0] / name
            source = watched[1]
            if mask & IN_ISDIR:
                if mask & (IN_CREATE | IN_MOVED_TO):
                    self.add_tree(path, source)
                continue
            self.process_file(path, source)

    def run(self) -> None:
        self.initialize()
        poller = select.poll()
        poller.register(self.inotify_fd, select.POLLIN)
        print(
            f"shadow relay active ring={os.environ['HL_BLOCK_RING_PATH']} "
            f"sources={len(SOURCES)}",
            flush=True,
        )
        while self.running:
            for _fd, events in poller.poll(1000):
                if events & (select.POLLERR | select.POLLHUP | select.POLLNVAL):
                    raise RuntimeError(f"invalid inotify poll events: {events}")
                if events & select.POLLIN:
                    self.handle_events()

    def stop(self, *_unused: object) -> None:
        self.running = False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--ring", type=Path, required=True)
    parser.add_argument("--capacity", type=int, default=32 * 1024 * 1024)
    arguments = parser.parse_args()
    relay = Relay(arguments.data_dir, arguments.library, arguments.ring, arguments.capacity)
    signal.signal(signal.SIGINT, relay.stop)
    signal.signal(signal.SIGTERM, relay.stop)
    try:
        relay.run()
    finally:
        os.close(relay.inotify_fd)
        for _path, stream in relay.inputs.values():
            stream.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
