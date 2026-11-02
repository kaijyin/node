"""Safety boundaries of the raw-data helper, independent of archive pruning."""
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "prune_live_data.py"
spec = importlib.util.spec_from_file_location("live_data", SCRIPT)
live_data = importlib.util.module_from_spec(spec)
spec.loader.exec_module(live_data)


class LiveDataSafetyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.proc = self.root / "proc"
        (self.proc / "1" / "fd").mkdir(parents=True)
        (self.proc / "1" / "maps").write_text("")
        self.path = self.root / "replica_cmds/start/123"
        self.path.parent.mkdir(parents=True)
        self.path.write_text("old data\n")
        t = time.time() - 90 * 60
        os.utime(self.path, (t, t))

    def test_dry_run_and_unlisted_data(self):
        archive = self.root / "market-data/BTC/old"
        archive.parent.mkdir(parents=True)
        archive.write_text("preserve archive\n")
        result = live_data.prune(self.root, {"replica_cmds": 60}, self.proc)
        self.assertEqual(result["files"], 1)
        self.assertTrue(self.path.exists())
        self.assertTrue(archive.exists())
        result = live_data.prune(self.root, {"replica_cmds": 60}, self.proc, True)
        self.assertEqual(result["files"], 1)
        self.assertFalse(self.path.exists())
        self.assertTrue(archive.exists())

    def test_changed_file_is_rechecked_before_unlink(self):
        before = self.path.stat()
        with self.path.open("a") as f:
            f.write("new live record\n")
        root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            result = live_data.unlink_unchanged(root_fd, self.path.relative_to(self.root),
                before, time.time_ns() - 61 * 60 * 10**9, set())
        finally:
            os.close(root_fd)
        self.assertEqual(result, "changed")
        self.assertTrue(self.path.exists())

    def test_permission_error_in_process_scan_aborts_without_deletion(self):
        real = Path.read_text
        def read(path, *args, **kwargs):
            if path == self.proc / "1" / "maps":
                raise PermissionError("test process inspection denied")
            return real(path, *args, **kwargs)
        with patch.object(Path, "read_text", read):
            with self.assertRaisesRegex(RuntimeError, "incomplete process inspection"):
                live_data.prune(self.root, {"replica_cmds": 60}, self.proc, True)
        self.assertTrue(self.path.exists())

    def test_archive_stream_cannot_be_requested(self):
        result = subprocess.run(["python3", str(SCRIPT), "--root", str(self.root),
            "--proc-root", str(self.proc), "--stream", "market-data=60", "--apply"],
            capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertTrue(self.path.exists())

    def test_stream_directory_symlink_is_rejected(self):
        (self.root / "mempool_txs").symlink_to(self.path.parent, target_is_directory=True)
        with self.assertRaisesRegex(RuntimeError, "symlink stream directory"):
            live_data.prune(self.root, {"mempool_txs": 60}, self.proc, True)
        self.assertTrue(self.path.exists())


if __name__ == "__main__":
    unittest.main()
