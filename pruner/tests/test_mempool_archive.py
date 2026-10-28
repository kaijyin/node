"""Validate the new indexed compressed payload without production archives."""
import ctypes
import importlib.util
import json
import struct
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('prune_market_data', Path(__file__).resolve().parents[1] / 'scripts/prune_market_data.py')
pruner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pruner)


def compress(row):
    data = row if isinstance(row, bytes) else (json.dumps(row) + '\n').encode()
    lib = ctypes.CDLL('libzstd.so.1')
    lib.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
    lib.ZSTD_compressBound.restype = ctypes.c_size_t
    lib.ZSTD_compress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
    lib.ZSTD_compress.restype = ctypes.c_size_t
    out = ctypes.create_string_buffer(lib.ZSTD_compressBound(len(data)))
    size = lib.ZSTD_compress(out, len(out), data, len(data), 3)
    return out.raw[:size]


class IndexedMempoolTests(unittest.TestCase):
    def tearDown(self):
        for reader in pruner._archive_readers.values():
            reader.close()
        pruner._archive_readers.clear()

    def test_binary_header_crc_and_compressed_seek(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / '.sessions/42'
            directory.mkdir(parents=True)
            (directory/'session.json').write_text(json.dumps(dict(layout='time-bucket-v3', session_id=42, coins=['BTC'])))
            (directory/'commit.json').write_text(json.dumps(dict(session_id=42, last_segment=1)))
            session = pruner.Session(root, directory)
            # Minimal blockBundles event with optional capture absent.
            event = struct.pack('<IQQQqqqI', 11, 42, 1, 2, 0, 300000000000, 301000000000, 3) + b'BTC\x06' + struct.pack('<QI?', 12, 0, False)
            payload = struct.pack('<QII', 0x31434552434D4848, 1, len(event)) + event
            frame = struct.pack('<IIQQ', len(payload), pruner.crc(payload), 1, 42) + payload
            raw = struct.pack('<QII', pruner.FILE_MAGIC, 1, 9) + frame
            compressed = compress(raw)
            table = struct.pack('<IIIBI', len(compressed), len(raw), 1, 0, 0x8F92EAB1)
            encoded = compressed + struct.pack('<II', 0x184D2A5E, len(table)) + table
            path = root/'BTC/19700101T000500Z/mempool_txn.42.1.hmd'
            path.parent.mkdir(parents=True)
            loc = dict(sequence=1, bucket=300, offset=16, size=len(payload), coin=0, kind=9, periodic=False, segment=1)
            self.assertEqual(session.path(loc), path)
            self.assertIsNotNone(pruner.DATA.fullmatch(path.name))
            for data in (raw, encoded):
                self.tearDown()
                path.write_bytes(data)
                self.assertEqual(session.event(loc), (301000000000, (0, 9, None)))
                self.assertEqual(session.event(loc, verify=True), (301000000000, (0, 9, None)))
            for offset in (40, 48, 52, 56, 112):
                self.tearDown()
                damaged = bytearray(raw)
                damaged[offset] ^= 0x40
                path.write_bytes(damaged)
                with self.assertRaises(ValueError):
                    session.event(loc, verify=True)

    def test_retention_keeps_bucket_overlapping_first_retained_index_segment(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / '.sessions/42'
            directory.mkdir(parents=True)
            (root / 'manifest.json').write_text(json.dumps(dict(journal_layout='time-bucket-v3', shards=[dict(session_id=42)])))
            old = root / 'BTC/19700101T000500Z/mempool_txn.42.jsonl.zst'
            boundary = root / 'BTC/19700101T001000Z/mempool_txn.42.jsonl.zst'
            unknown = old.with_name('mempool_txn.99.jsonl.zst')
            binary_old = old.with_name('mempool_txn.42.1.hmd')
            binary_boundary = boundary.with_name('mempool_txn.42.2.hmd')
            binary_unknown = old.with_name('mempool_txn.99.1.hmd')
            for path in (old, boundary, unknown, binary_old, binary_boundary, binary_unknown):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'payload')

            class PlannedSession:
                def __init__(self, root, directory):
                    self.directory = directory
                    self.id, self.last, self.coins, self.meta = 42, 3, ['BTC'], {'saveInterval_s': 300}

                def plan(self, cutoff, active):
                    return dict(version=1, session_id=42, first_segment=2, first_sequence=10,
                        context_segments=[], cleanup_context_segments=[], cleanup_from_segment=1,
                        protected_files=[], checkpoint={'locations': [{'segment': 1}]})

                def index_path(self, segment):
                    return self.directory / 'index' / f'{segment}.idx'

                def location(self, sequence):
                    return {'sequence': sequence}

                def event(self, location):
                    return 650 * pruner.SECOND, (0, 7, None)

            with patch.object(pruner, 'Session', PlannedSession):
                summary, _ = pruner.run(root, 1, (86400 + 1200) * pruner.SECOND, False)
                self.assertEqual(summary['files'], 2)
                self.assertTrue(old.exists())
                pruner.run(root, 1, (86400 + 1200) * pruner.SECOND, True)
            self.assertFalse(old.exists())
            self.assertTrue(boundary.exists())
            self.assertTrue(unknown.exists())
            self.assertFalse(binary_old.exists())
            self.assertTrue(binary_boundary.exists())
            self.assertTrue(binary_unknown.exists())

    def test_zero_offset_and_multiple_index_segments_in_one_bucket(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            session_dir = root / '.sessions/42'
            session_dir.mkdir(parents=True)
            (session_dir / 'session.json').write_text(json.dumps(dict(layout='time-bucket-v3', session_id=42, coins=['BTC'])))
            (session_dir / 'commit.json').write_text(json.dumps(dict(session_id=42, last_segment=2)))
            session = pruner.Session(root, session_dir)
            row = dict(schema_version=1, session_id=42, sequence=1, coin='BTC', receive_time_ns=300000000000, publish_time_ns=301000000000)
            first = compress(row)
            row.update(sequence=2, publish_time_ns=302000000000)
            second = compress(row)
            path = root / 'BTC/19700101T000500Z/mempool_txn.42.jsonl.zst'
            path.parent.mkdir(parents=True)
            path.write_bytes(first + second)
            loc = dict(sequence=1, bucket=300, offset=0, size=len(first), coin=0, kind=7, periodic=False, segment=1)
            self.assertEqual(session.path(loc), path)
            self.assertEqual(session.event(loc), (301000000000, (0, 7, None)))
            loc.update(sequence=2, segment=2, offset=len(first), size=len(second))
            self.assertEqual(session.path(loc), path)
            self.assertEqual(session.event(loc, verify=True), (302000000000, (0, 7, None)))
            loc['sequence'] = 1
            with self.assertRaises(ValueError):
                session.event(loc)
            with self.assertRaises(ValueError):
                pruner.mempool_frame(b'invalid frame')


if __name__ == '__main__':
    unittest.main()
