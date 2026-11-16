"""Exercise retention against real temporary files, without production mounts."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "prune.sh"


class NodeRetentionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.proc = self.root / "test-proc"
        (self.proc / "1" / "fd").mkdir(parents=True)
        (self.proc / "1" / "maps").write_text("")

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
        env.update(NODE_DATA_PATH=str(self.root), NODE_PROC_PATH=str(self.proc))
        env.update(settings)
        return subprocess.run(["bash", str(SCRIPT)], env=env,
                              text=True, capture_output=True, timeout=10)

    def test_default_keeps_recent_and_active_hour_and_removes_expired_file(self):
        expired = self.file("mempool_txs/hourly/20261008/15", 62)
        recent = self.file("mempool_txs/hourly/20261009/2", 59)
        boundary = self.file("mempool_txs/hourly/20261009/3", 60.5)
        active = self.file("mempool_txs/hourly/20261009/4", 0)
        result = self.run_pruner()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(expired.parent.is_dir())
        self.assertTrue(recent.exists())
        self.assertTrue(boundary.exists())
        self.assertTrue(active.exists())
        self.assertIn("mempool_txs=60", result.stdout)

    def test_mempool_is_independent_of_other_stream_and_legacy_retention(self):
        mempool = self.file("mempool_txs/hourly/20261009/1", 90)
        stream = self.file("node_fills_streaming/hourly/20261009/1", 90)
        result = self.run_pruner(NODE_MEMPOOL_RETENTION_MINUTES="120",
                                 NODE_STREAMING_RETENTION_MINUTES="60",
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

    def test_misc_uses_streaming_retention_and_keeps_whole_boundary_files(self):
        expired = self.file("misc_events_streaming/hourly/20261009/1", 122)
        recent = self.file("misc_events_streaming/hourly/20261009/2", 119)
        boundary = self.file("misc_events_streaming/hourly/20261009/3", 120.5)
        active = self.file("misc_events_streaming/hourly/20261009/4", 0)
        result = self.run_pruner(NODE_STREAMING_RETENTION_MINUTES="120")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(expired.parent.is_dir())
        self.assertTrue(recent.exists())
        self.assertTrue(boundary.exists())
        self.assertTrue(active.exists())
        self.assertIn('"misc_events_streaming": 120', result.stdout)

    def test_misc_reader_backlog_and_hardlinks_are_protected(self):
        opened = self.file("misc_events_streaming/hourly/20261009/1", 240)
        following = self.file("misc_events_streaming/hourly/20261009/2", 180)
        shared = self.file("misc_events_streaming/hourly/20261009/3", 150)
        backup = self.root / "misc-backup"
        os.link(shared, backup)
        reader = self.proc / "1" / "fd" / "7"
        reader.symlink_to(opened)
        result = self.run_pruner(NODE_STREAMING_RETENTION_MINUTES="120")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(opened.exists())
        self.assertTrue(following.exists())
        self.assertTrue(shared.exists())
        self.assertIn('"blocked_streams": ["misc_events_streaming"]', result.stdout)

        reader.unlink()
        result = self.run_pruner(NODE_STREAMING_RETENTION_MINUTES="120")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(opened.exists())
        self.assertFalse(following.exists())
        self.assertTrue(shared.exists())
        self.assertTrue(backup.exists())

    def test_replica_default_preserves_recent_shards_and_other_stream_policy(self):
        expired = self.file("replica_cmds/start/20261030/1000", 62)
        recent = self.file("replica_cmds/start/20261030/2000", 59)
        active = self.file("replica_cmds/current/20261030/3000", 0)
        fills = self.file("node_fills_by_block/hourly/20261030/1", 122)
        state = self.file("periodic_abci_states/20261030/2000.rmp", 90)
        marker = self.file("periodic_abci_state_statuses/20261030/2000", 90)
        incomplete = self.file("periodic_abci_states/20261030/1000.rmp", 2000)
        empty = self.root / "replica_cmds/new-start/20261030"
        empty.mkdir(parents=True)
        result = self.run_pruner()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(expired.parent.is_dir())
        self.assertTrue(empty.is_dir())
        self.assertTrue(recent.exists())
        self.assertTrue(active.exists())
        self.assertFalse(fills.exists())
        self.assertTrue(state.exists())
        self.assertTrue(marker.exists())
        self.assertTrue(incomplete.exists())
        self.assertIn("replica_cmds=60", result.stdout)
        self.assertIn("periodic_abci_states=120", result.stdout)

    def test_in_use_expired_file_preserves_entire_stream_backlog(self):
        opened = self.file("replica_cmds/start/20261030/1000", 90)
        following = self.file("replica_cmds/start/20261030/2000", 75)
        other = self.file("mempool_txs/hourly/20261030/1", 90)
        (self.proc / "1" / "fd" / "7").symlink_to(opened)
        result = self.run_pruner()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(opened.exists())
        self.assertTrue(following.exists())
        self.assertFalse(other.exists())
        self.assertIn('"blocked_streams": ["replica_cmds"]', result.stdout)

    def test_mapped_file_is_preserved_without_an_open_descriptor(self):
        mapped = self.file("node_raw_book_diffs_streaming/hourly/20261030/1", 90)
        st = mapped.stat()
        dev = f"{os.major(st.st_dev):02x}:{os.minor(st.st_dev):02x}"
        (self.proc / "1" / "maps").write_text(
            f"1000-2000 r--p 00000000 {dev} {st.st_ino} {mapped}\n")
        result = self.run_pruner()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(mapped.exists())

    def test_symlink_and_hardlinked_files_are_preserved(self):
        target = self.file("unlisted-database/source", 90)
        directory = self.root / "mempool_txs"
        directory.mkdir()
        (directory / "alias").symlink_to(target)
        (directory / "outside").symlink_to(target.parent, target_is_directory=True)
        shared = directory / "hardlink"
        os.link(target, shared)
        result = self.run_pruner()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(target.exists())
        self.assertTrue(shared.exists())
        self.assertTrue((directory / "alias").is_symlink())

    def test_missing_process_visibility_aborts_before_unlink(self):
        expired = self.file("replica_cmds/start/20261030/1000", 90)
        result = self.run_pruner(NODE_PROC_PATH=str(self.root / "missing-proc"))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertTrue(expired.exists())
        self.assertIn("node_market_cleanup_aborted", result.stdout)

    def test_replica_explicit_retention_overrides_legacy(self):
        expired = self.file("replica_cmds/start/20261030/1000", 62)
        recent = self.file("replica_cmds/start/20261030/2000", 59)
        result = self.run_pruner(NODE_REPLICA_RETENTION_MINUTES="60",
                                 NODE_RETENTION_MINUTES="240")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(recent.exists())

    def test_replica_legacy_retention_remains_supported(self):
        expired = self.file("replica_cmds/start/20261030/1000", 242)
        recent = self.file("replica_cmds/start/20261030/2000", 122)
        result = self.run_pruner(NODE_RETENTION_MINUTES="240")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired.exists())
        self.assertTrue(recent.exists())

    def test_invalid_retention_exits_before_deleting_any_files(self):
        expired = self.file("mempool_txs/hourly/20261008/1", 2000)
        replica = self.file("replica_cmds/start/20261030/1000", 2000)
        for setting in ("NODE_MEMPOOL_RETENTION_MINUTES",
                        "NODE_REPLICA_RETENTION_MINUTES"):
            for value in ("0", "-1", "12h", "1.5"):
                with self.subTest(setting=setting, value=value):
                    result = self.run_pruner(**{setting: value})
                    self.assertEqual(result.returncode, 2)
                    self.assertTrue(expired.exists())
                    self.assertTrue(replica.exists())

    def test_invalid_coin_extension_exits_before_any_live_or_state_deletion(self):
        expired = self.file('mempool_txs/hourly/20261008/1', 2000)
        state = self.file('periodic_abci_states/20261030/2000.rmp', 2000)
        marker = self.file('periodic_abci_state_statuses/20261030/2000', 2000)
        for value in ('BTC=0', 'BTC=6', 'BTC=14,BTC=15', '../BTC=14', 'BTC=14,'):
            with self.subTest(value=value):
                result = self.run_pruner(MARKET_DATA_RETENTION_COIN_DAYS=value)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertTrue(expired.exists())
                self.assertTrue(state.exists())
                self.assertTrue(marker.exists())


if __name__ == "__main__":
    unittest.main()
