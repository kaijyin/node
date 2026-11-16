"""Prune only closed, expired node market files; never follow data symlinks.

Run without --apply to inspect the plan. In production, --proc-root is a
read-only bind of host /proc, with SYS_PTRACE for cross-UID fd/maps inspection.
An incomplete process inspection aborts before any unlink.
"""
import argparse
import json
import os
from pathlib import Path
import stat
import time


STREAMS = frozenset({
    "node_fills_by_block", "node_twap_statuses_by_block",
    "node_order_statuses_by_block", "node_raw_book_diffs_by_block",
    "node_fills_streaming", "node_twap_statuses_streaming",
    "node_order_statuses_streaming", "node_raw_book_diffs_streaming",
    "misc_events_streaming",
    "mempool_txs", "replica_cmds",
})


def emit(**values):
    print(json.dumps(values, sort_keys=True), flush=True)


def inode(st):
    return st.st_dev, st.st_ino


def fingerprint(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, st.st_nlink


def referenced_inodes(proc_root):
    if not (proc_root / "1" / "fd").is_dir():
        raise RuntimeError(f"process inspection root is unavailable: {proc_root}")
    used = set()
    for process in proc_root.iterdir():
        if not process.name.isdigit():
            continue
        try:
            for fd in (process / "fd").iterdir():
                try:
                    used.add(inode(fd.stat()))
                except FileNotFoundError:
                    pass  # Descriptor closed during inspection.
            for line in (process / "maps").read_text().splitlines():
                fields = line.split(None, 5)
                major, minor = fields[3].split(":")
                number = int(fields[4])
                if number:
                    used.add((os.makedev(int(major, 16), int(minor, 16)), number))
        except FileNotFoundError:
            pass  # Process exited during inspection.
        except (OSError, ValueError) as exc:
            raise RuntimeError(f"incomplete process inspection for pid {process.name}: {exc}") from exc
    return used


def collect(root, settings, now_ns):
    files = []
    for stream, minutes in settings.items():
        directory = root / stream
        if directory.is_symlink():
            raise RuntimeError(f"refusing symlink stream directory: {directory}")
        if not directory.exists():
            continue
        # Match find -mmin +N: retain one extra minute and complete boundary files.
        cutoff = now_ns - (minutes + 1) * 60 * 1_000_000_000
        for parent, directories, names in os.walk(directory, followlinks=False,
                                                  onerror=lambda error: (_ for _ in ()).throw(error)):
            directories[:] = [n for n in directories if not (Path(parent) / n).is_symlink()]
            for name in names:
                path = Path(parent) / name
                try:
                    st = path.lstat()
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(st.st_mode):
                    files.append((stream, path.relative_to(root), st, cutoff))
    return files


def unlink_unchanged(root_fd, relative, before, cutoff, used):
    """Resolve each directory without following links, then recheck the file."""
    directory_fd = os.dup(root_fd)
    try:
        for part in relative.parts[:-1]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                              dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = next_fd
        current = os.stat(relative.name, dir_fd=directory_fd, follow_symlinks=False)
        if not stat.S_ISREG(current.st_mode) or fingerprint(current) != fingerprint(before):
            return "changed"
        if current.st_mtime_ns > cutoff:
            return "recent"
        if current.st_nlink != 1:
            return "hardlinked"
        if inode(current) in used:
            return "in_use"
        os.unlink(relative.name, dir_fd=directory_fd)
        return "deleted"
    except FileNotFoundError:
        return "disappeared"
    finally:
        os.close(directory_fd)


def prune(root, settings, proc_root, apply=False):
    root = root.resolve(strict=True)
    now_ns = time.time_ns()
    files = collect(root, settings, now_ns)
    used = referenced_inodes(proc_root)
    # A lagging reader may need later closed files which it has not opened yet.
    # Preserve the entire stream if any expired file is still referenced.
    blocked = {stream for stream, _, st, cutoff in files
               if st.st_mtime_ns <= cutoff and inode(st) in used}
    candidates = []
    skips = {"recent": 0, "in_use_stream": 0, "hardlinked": 0}
    for stream, relative, st, cutoff in files:
        if st.st_mtime_ns > cutoff:
            skips["recent"] += 1
        elif stream in blocked:
            skips["in_use_stream"] += 1
        elif st.st_nlink != 1:
            skips["hardlinked"] += 1
        else:
            candidates.append((stream, relative, st, cutoff))
    deleted = allocated = logical = 0
    failures = []
    root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for stream, relative, st, cutoff in candidates:
            action = "planned"
            try:
                if apply:
                    # Refresh references immediately before each unlink. Abort
                    # the remaining work if process inspection becomes incomplete.
                    used = referenced_inodes(proc_root)
                    blocked.update(s for s, _, old, limit in files
                                   if old.st_mtime_ns <= limit and inode(old) in used)
                    action = "in_use_stream" if stream in blocked else unlink_unchanged(
                        root_fd, relative, st, cutoff, used)
                if action in ("planned", "deleted"):
                    allocated += st.st_blocks * 512
                    logical += st.st_size
                    deleted += 1
                else:
                    skips[action] = skips.get(action, 0) + 1
                emit(event="node_market_file", action=action, path=str(root / relative),
                     allocated_bytes=st.st_blocks * 512, logical_bytes=st.st_size)
            except OSError as exc:
                failures.append({"path": str(root / relative), "error": str(exc)})
    finally:
        os.close(root_fd)
    summary = dict(event="node_market_cleanup_completed", apply=apply,
                   retention_minutes=settings, files=deleted, allocated_bytes=allocated,
                   logical_bytes=logical, skipped=skips, blocked_streams=sorted(blocked),
                   failures=failures)
    emit(**summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--proc-root", type=Path, default=Path("/proc"))
    parser.add_argument("--stream", action="append", required=True, metavar="NAME=MINUTES")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    settings = {}
    for setting in args.stream:
        name, separator, minutes = setting.partition("=")
        if name not in STREAMS or not separator or not minutes.isascii() or not minutes.isdigit() or int(minutes) <= 0:
            parser.error(f"invalid stream retention: {setting}")
        if name in settings:
            parser.error(f"duplicate stream: {name}")
        settings[name] = int(minutes)
    try:
        result = prune(args.root, settings, args.proc_root, args.apply)
        return bool(result["failures"])
    except (OSError, RuntimeError) as exc:
        emit(event="node_market_cleanup_aborted", error=str(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
