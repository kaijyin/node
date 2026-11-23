"""Exercise archive discovery through the production entry points on temp data."""
import importlib.util
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import time
import unittest


SCRIPTS = Path(__file__).resolve().parents[1] / 'scripts'
spec = importlib.util.spec_from_file_location('archive_pruner', SCRIPTS / 'prune_market_data.py')
pruner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pruner)


class ArchiveDiscoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = {k: v for k, v in os.environ.items()
                    if not k.startswith(('NODE_', 'MARKET_DATA_'))}
        self.env['NODE_DATA_PATH'] = str(self.root)
        proc = self.root / 'test-proc'
        (proc / '1' / 'fd').mkdir(parents=True)
        (proc / '1' / 'maps').write_text('')
        self.env['NODE_PROC_PATH'] = str(proc)

    def archive(self, name, schema=10):
        root = self.root / name
        (root / '.sessions').mkdir(parents=True)
        (root / 'manifest.json').write_text(json.dumps({
            'schema_version': schema, 'journal_layout': 'time-bucket-v3', 'shards': []}))
        old = root / 'replica/markPx/20000101T000000Z/BTC.jsonl.zst'
        old.parent.mkdir(parents=True)
        old.write_bytes(b'expired auxiliary payload')
        stamp = time.time() - 20 * 86400
        os.utime(old, (stamp, stamp))
        recent = root / 'replica/markPx/20990101T000000Z/BTC.jsonl.zst'
        recent.parent.mkdir(parents=True)
        recent.write_bytes(b'recent auxiliary payload')
        return root, old, recent

    def run_cli(self, *flags):
        return subprocess.run([sys.executable, str(SCRIPTS / 'prune_market_data.py'),
            '--root', str(self.root / 'market-data'), '--data-root', str(self.root),
            '--all-versions', '--days', '7', *flags], env=self.env,
            text=True, capture_output=True, timeout=10)

    def test_cron_entrypoint_rebases_host_alias_and_cleans_old_versions(self):
        old_root, expired_old, recent_old = self.archive('market-data-v5-20260921T114528Z', 5)
        current, expired_current, recent_current = self.archive('market-data-v10-20261010T165946Z')
        (self.root / 'market-data').symlink_to('/host-only/data/' + current.name)
        result = subprocess.run(['bash', str(SCRIPTS / 'prune.sh')], env=self.env,
                                text=True, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(expired_old.exists())
        self.assertFalse(expired_current.exists())
        self.assertTrue(recent_old.exists())
        self.assertTrue(recent_current.exists())
        self.assertTrue(old_root.is_dir())
        self.assertIn('rebased_alias', result.stdout)
        self.assertIn('"archive_roots": 2', result.stdout)
        self.assertIn('"failures": []', result.stdout)

    def test_plan_deduplicates_relative_alias_and_does_not_delete(self):
        root, old, recent = self.archive('market-data-v10-20261010T165946Z')
        (self.root / 'market-data').symlink_to(root.name)
        result = self.run_cli('--plan-output', str(self.root / 'plan.json'))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        plan = json.loads((self.root / 'plan.json').read_text())
        self.assertEqual(plan['summary']['archive_roots'], 1)
        self.assertEqual(plan['summary']['files'], 1)
        self.assertIsNone(plan['rebased_alias'])
        self.assertTrue(old.exists())
        self.assertTrue(recent.exists())

    def test_missing_or_unrecognized_alias_fails_without_archive_deletion(self):
        _, old, _ = self.archive('market-data-v5-20260921T114528Z', 5)
        alias = self.root / 'market-data'
        for target in ['/host-only/data/market-data-v10-20261010T165946Z',
                       '/host-only/data/unrelated', 'missing-relative-target']:
            with self.subTest(target=target):
                alias.symlink_to(target)
                result = self.run_cli('--apply')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('unresolvable market archive alias', result.stderr)
                self.assertTrue(old.exists())
                alias.unlink()

    def test_discovery_does_not_include_unrelated_or_backup_directories(self):
        current, old, _ = self.archive('market-data-v10-20261010T165946Z')
        (self.root / 'market-data').symlink_to(current.name)
        _, protected, _ = self.archive('market-data-v5-20260921T114528Z-backup', 5)
        result = self.run_cli('--apply')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(old.exists())
        self.assertTrue(protected.exists())

    def test_symlinked_version_or_bad_manifest_fails_before_archive_deletion(self):
        current, old, _ = self.archive('market-data-v10-20261010T165946Z')
        (self.root / 'market-data').symlink_to(current.name)
        other = self.root / 'market-data-v5-20260921T114528Z'
        other.symlink_to(current.name)
        result = self.run_cli('--apply')
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(old.exists())
        other.unlink()
        other.mkdir()
        (other / 'manifest.json').write_text('{"journal_layout":"unknown"}')
        result = self.run_cli('--apply')
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(old.exists())

    def test_single_root_interface_still_works(self):
        root, old, recent = self.archive('standalone')
        result = subprocess.run([sys.executable, str(SCRIPTS / 'prune_market_data.py'),
            '--root', str(root), '--days', '7', '--apply'], env=self.env,
            text=True, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(old.exists())
        self.assertTrue(recent.exists())


class ArchiveSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.library = Path(cls.temp.name) / 'archive_crc32c.so'
        subprocess.run(['cc', '-O2', '-shared', '-fPIC', str(SCRIPTS / 'archive_crc32c.c'),
                        '-o', str(cls.library)], check=True, capture_output=True)
        cls.previous_library = os.environ.get('ARCHIVE_CRC32C_LIBRARY')
        os.environ['ARCHIVE_CRC32C_LIBRARY'] = str(cls.library)
        cls.addClassCleanup(cls.restore_library)

    @classmethod
    def restore_library(cls):
        if cls.previous_library is None:
            os.environ.pop('ARCHIVE_CRC32C_LIBRARY', None)
        else:
            os.environ['ARCHIVE_CRC32C_LIBRARY'] = cls.previous_library

    def test_v11_frame_identity_and_checksum_and_future_version_rejection(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / '.sessions/42'
            directory.mkdir(parents=True)
            (directory / 'session.json').write_text(json.dumps(dict(
                layout='time-bucket-v3', session_id=42, coins=['BTC'])))
            (directory / 'commit.json').write_text(json.dumps(dict(session_id=42, last_segment=1)))
            session = pruner.Session(root, directory)
            path = root / 'BTC/19700101T000500Z/binance_bbo.42.1.hmd'
            path.parent.mkdir(parents=True)
            for version in (5, 9, 10, 11, 12, 13, 14, 15):
                with self.subTest(version=version):
                    data = struct.pack('<IQQQqqqI', version, 42, 1, 1, 100, 101, 102, 3) + b'BTC\x01'
                    wire = (struct.pack('<QII', pruner.FILE_MAGIC, 1, 1) +
                            struct.pack('<IIQQ', len(data), pruner.crc(data), 1, 42) + data)
                    path.write_bytes(wire)
                    loc = dict(sequence=1, bucket=300, offset=16, size=len(data), coin=0,
                               kind=1, periodic=False, segment=1)
                    if version == 15:
                        with self.assertRaisesRegex(ValueError, 'invalid event identity'):
                            session.event(loc, verify=True)
                    else:
                        self.assertEqual(session.event(loc, verify=True), (102, (0, 1, None)))
                        path.write_bytes(wire[:-1] + b'\x02')
                        with self.assertRaisesRegex(ValueError, 'payload CRC mismatch'):
                            session.event(loc, verify=True)

    def test_v11_retention_preserves_mark_at_checkpoint_and_removes_older_mark(self):
        self.check_v11_retention(False)

    def test_compressed_v11_retention_preserves_checkpoints(self):
        self.check_v11_retention(True)

    def test_extended_v11_retention_preserves_checkpoint_and_sparse_context(self):
        self.check_v11_retention(True, days=7, coin_days={'BTC': 14}, elapsed_days=14)

    def check_v11_retention(self, compressed, days=1, coin_days=None, elapsed_days=1):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / '.sessions/42'
            (directory / 'index').mkdir(parents=True)
            (root / 'manifest.json').write_text(json.dumps(dict(
                schema_version=11, journal_layout='time-bucket-v3', shards=[dict(session_id=42)])))
            (directory / 'session.json').write_text(json.dumps(dict(
                layout='time-bucket-v3', session_id=42, coins=['BTC'], saveInterval_s=300,
                mark_px_enabled=True)))
            (directory / 'commit.json').write_text(json.dumps(dict(
                session_id=42, last_segment=3, sequence=5)))
            session = pruner.Session(root, directory)

            def event(sequence, seconds, kind, segment, periodic=False):
                bucket = seconds // 300 * 300
                tag = {1: 1, 4: 0, 6: 2, 8: 7}[kind]
                stamp = seconds * pruner.SECOND
                data = struct.pack('<IQQQqqqI', 11, 42, sequence, 1,
                                   stamp, stamp, stamp, 3) + b'BTC' + bytes([tag])
                if kind == 8:
                    data += struct.pack('<qqQBB', 10000000000, stamp, sequence, 0, 0)
                loc = dict(sequence=sequence, bucket=bucket, offset=16, size=len(data),
                           coin=0, kind=kind, periodic=periodic, segment=segment)
                path = session.path(loc)
                path.parent.mkdir(parents=True, exist_ok=True)
                encoded_size = len(data) | (0x80000000 if periodic else 0)
                wire = (struct.pack('<QII', pruner.FILE_MAGIC, 1, kind) +
                        struct.pack('<IIQQ', encoded_size, pruner.crc(data), sequence, 42) + data)
                if compressed and kind in (0, 1, 2, 4):
                    from test_archive_codec import encode
                    wire = encode(wire)
                path.write_bytes(wire)
                return loc

            old_mark = event(1, 100, 8, 1)
            checkpoint_mark = event(2, 400, 8, 2)
            boundary = event(3, 600, 1, 2)
            new_mark = event(4, 900, 8, 3)
            final = event(5, 1000, 1, 3)
            for segment, rows in ((1, [old_mark]), (2, [checkpoint_mark, boundary]), (3, [new_mark, final])):
                header = struct.pack('<QIIQ', pruner.INDEX_MAGIC, 2, 0, rows[0]['sequence'])
                wire = header + struct.pack('<II', pruner.crc(header), 0)
                for loc in rows:
                    record = (struct.pack('<QQQIHHHH', loc['sequence'], loc['bucket'],
                                         loc['offset'], loc['size'], 0, loc['kind'], 0, 1) +
                              b'\x00' + segment.to_bytes(7, 'little'))
                    wire += record + struct.pack('<I', pruner.crc(record))
                footer = struct.pack('<QQQ', pruner.FOOTER_MAGIC, rows[-1]['sequence'], len(wire))
                wire += footer + struct.pack('<II', pruner.crc(footer), 0)
                session.index_path(segment).write_bytes(wire)
            older_book = event(3, 600, 4, 2, True)
            older_positions = event(3, 600, 6, 2, True)
            latest_book = event(5, 1000, 4, 3, True)
            latest_positions = event(5, 1000, 6, 3, True)
            (directory / 'latest_snapshot.json').write_text(json.dumps(dict(
                session_id=42, cutoff_sequence=5, locations=[latest_book],
                positions=[latest_positions], context=[new_mark])))
            summary, _ = pruner.run(root, days, (elapsed_days * 86400 + 700) * pruner.SECOND, True, coin_days)
            self.assertEqual(summary['sessions_skipped'], [])
            self.assertEqual(summary['sessions_pruned'], 1)
            retained = json.loads((directory / 'retention.json').read_text())
            self.assertEqual(retained['checkpoint']['context'], [checkpoint_mark])
            self.assertEqual(retained['checkpoint']['locations'], [older_book])
            self.assertEqual(retained['checkpoint']['positions'], [older_positions])
            self.assertFalse(session.path(old_mark).exists())
            self.assertTrue(session.path(checkpoint_mark).exists())
            self.assertTrue(session.path(new_mark).exists())
            reopened = pruner.Session(root, directory)
            self.assertEqual(reopened.event(checkpoint_mark, verify=True)[0], 400 * pruner.SECOND)


if __name__ == '__main__':
    unittest.main()
