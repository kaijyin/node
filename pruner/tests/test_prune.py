"""Exercise retention against real temporary files, without production mounts."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "prune.sh"


class MempoolRetentionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def file(self, relative, age_minutes):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("retention fixture\n")
        stamp = time.time() - age_minutes * 60
        os.utime(path, (stamp, stamp))
        return path

    def run_pruner(self, **settings):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("NODE_", "MARKET_DATA_"))}
        env.update(NODE_DATA_PATH=str(self.root), **settings)
        return subprocess.run(["bash", str(SCRIPT)], env=env,
                              text=True, capture_output=True, timeout=10)

    def test_default_keeps_recent_and_active_hour_and_removes_expired_file(self):
        expired = self.file("mempool_txs/hourly/20261008/15", 722)
        recent = self.file("mempool_txs/hourly/20261009/2", 719)
        active = self.file("mempool_txs/hourly/20261009/4", 0)
        result = self.run_pruner()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(expired.parent.is_dir())
        self.assertTrue(recent.exists())
        self.assertTrue(active.exists())
        self.assertIn("mempool_txs=720", result.stdout)

    def test_mempool_is_independent_of_other_stream_and_legacy_retention(self):
        mempool = self.file("mempool_txs/hourly/20261009/1", 180)
        stream = self.file("node_fills_streaming/hourly/20261009/1", 180)
        result = self.run_pruner(NODE_STREAMING_RETENTION_MINUTES="120",
                                 NODE_RETENTION_MINUTES="60")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(mempool.exists())
        self.assertFalse(stream.exists())

    def test_mempool_retention_override(self):
        expired = self.file("mempool_txs/hourly/20261009/1", 62)
        recent = self.file("mempool_txs/hourly/20261009/2", 59)
        result = self.run_pruner(NODE_MEMPOOL_RETENTION_MINUTES="60")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(recent.exists())

    def test_invalid_retention_exits_before_deleting_any_files(self):
        expired = self.file("mempool_txs/hourly/20261008/1", 2000)
        for value in ("0", "-1", "12h", "1.5"):
            with self.subTest(value=value):
                result = self.run_pruner(NODE_MEMPOOL_RETENTION_MINUTES=value)
                self.assertEqual(result.returncode, 2)
                self.assertTrue(expired.exists())


if __name__ == "__main__":
    unittest.main()
