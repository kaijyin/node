"""Independent standard-frame fixtures for compressed HMD retention reads."""
import importlib.util
import fcntl
from pathlib import Path
import random
import struct
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('prune_market_data_codec_tests', Path(__file__).resolve().parents[1] / 'scripts/prune_market_data.py')
pruner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pruner)
ArchiveFile = pruner.ArchiveFile


def encode(data):
    parts, entries = [], []
    for at in range(0, len(data), 256 * 1024):
        raw = data[at:at + 256 * 1024]
        with tempfile.NamedTemporaryFile() as source:
            source.write(raw)
            source.flush()
            frame = subprocess.check_output(['zstd', '-q', '-1', '--check', '-c', source.name])
        parts.append(frame)
        entries.append(struct.pack('<II', len(frame), len(raw)))
    table = b''.join(entries) + struct.pack('<IBI', len(entries), 0, 0x8F92EAB1)
    return b''.join(parts) + struct.pack('<II', 0x184D2A5E, len(table)) + table


class ArchiveCodecTests(unittest.TestCase):
    def tearDown(self):
        for reader in pruner._archive_readers.values():
            reader.close()
        pruner._archive_readers.clear()

    def test_migration_lock_defers_archive_without_blocking_node_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (root / '.archive-maintenance.lock').open('w') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                summary, plans = pruner.run(root, 7, 1, True)
                self.assertEqual(summary['deferred'], 'archive maintenance running')
                self.assertEqual(summary['files'], 0)
                self.assertEqual(plans, {})

    def test_cross_block_random_and_retention_header(self):
        raw = bytes(range(256)) * 2500
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'l4_full.42.1.hmd'
            path.write_bytes(encode(raw))
            with ArchiveFile(path) as reader:
                self.assertTrue(reader.compressed)
                self.assertEqual(reader.read(), raw)
                rng = random.Random(41)
                for _ in range(200):
                    at = rng.randrange(len(raw))
                    size = min(rng.randrange(100000), len(raw) - at)
                    self.assertEqual(reader.read_at(at, size), raw[at:at + size])
                self.assertEqual(pruner.read_at(path, 16, 24), raw[16:40])
                with self.assertRaises(ValueError):
                    reader.read_at(len(raw), 1)
            path2 = path.with_suffix('.snapshot')
            path2.write_bytes(raw)
            self.assertEqual(pruner.read_at(path2, 0, 16), raw[:16])

    def test_corruption_is_not_accepted(self):
        raw = b'archive test data' * 20000
        compressed = encode(raw)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'l4_full.42.1.snapshot'
            for data in (compressed[:-1], compressed[:-4] + b'BAD!'):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    ArchiveFile(path)
            damaged = bytearray(compressed)
            damaged[20] ^= 1
            path.write_bytes(damaged)
            with ArchiveFile(path) as reader:
                with self.assertRaises(ValueError):
                    reader.read()


if __name__ == '__main__':
    unittest.main()
