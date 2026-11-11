"""Native price state must outlive the start of the seven-day replay window."""
import datetime as dt
import importlib.util
import json
from pathlib import Path
import tempfile
import subprocess
import unittest
from test_mempool_archive import compress

spec = importlib.util.spec_from_file_location('pruner', Path(__file__).resolve().parents[1]/'scripts/prune_market_data.py')
pruner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pruner)


class NativeMarkRetentionTest(unittest.TestCase):
    def test_boundary_keeps_seed_and_updates_from_seed_before_requested_window(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            p=root/'replica/markPx/20261008T115500Z/__native_state__.jsonl.zst'
            p.parent.mkdir(parents=True)
            row=dict(data=dict(replay=dict(schema=1,kind='state',state=dict(ctx=dict(
                height=100,time='2026-10-08T11:54:59.123456789')))))
            p.write_bytes(compress(row)+compress(row))
            cutoff=int(dt.datetime(2026,10,8,12,tzinfo=dt.timezone.utc).timestamp())*pruner.SECOND
            effective,seed=pruner.native_replay_cutoff(root,cutoff)
            self.assertEqual(cutoff-effective,301*pruner.SECOND)
            self.assertEqual(seed['height'],100)
            removed=[]
            pruner.prune_auxiliary(root,effective,removed.append,{})
            self.assertNotIn(p,removed)

    def test_invalid_seed_stops_before_any_deletion(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            p=root/'replica/markPx/19700101T000000Z/__native_state__.jsonl.zst'
            p.parent.mkdir(parents=True);p.write_bytes(b'broken zstd')
            with self.assertRaisesRegex(ValueError,'invalid native'):
                pruner.native_replay_cutoff(root,600*pruner.SECOND)

    def test_stopped_capture_does_not_pin_a_later_window(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            seed = root/'replica/markPx/20261008T115500Z/__native_state__.jsonl.zst'
            seed.parent.mkdir(parents=True)
            seed.write_bytes(compress(dict(data=dict(replay=dict(schema=1, kind='state',
                state=dict(ctx=dict(height=100, time='2026-10-08T11:54:59')))))))
            cutoff = int(dt.datetime(2026, 10, 8, 12, 6, tzinfo=dt.timezone.utc).timestamp())*pruner.SECOND
            self.assertEqual(pruner.native_replay_cutoff(root, cutoff), (cutoff, None))
            # Updates still overlapping the window require the preceding seed.
            replay = root/'replica/markPx/20261008T120500Z/__native_replay__.jsonl.zst'
            replay.parent.mkdir(parents=True)
            replay.write_bytes(b'fixture')
            effective, anchor = pruner.native_replay_cutoff(root, cutoff)
            self.assertLess(effective, cutoff)
            self.assertEqual(anchor['height'], 100)

    def test_old_archives_keep_existing_boundary(self):
        with tempfile.TemporaryDirectory() as temp:
            self.assertEqual(pruner.native_replay_cutoff(Path(temp),123),(123,None))

    def test_one_json_record_can_span_compression_frames(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            row=dict(data=dict(replay=dict(schema=1,kind='state',state=dict(ctx=dict(
                height=100,time='1970-01-01T00:00:05.000000000')))))
            text=(json.dumps(row)+'\n').encode()
            path=root/'replica/markPx/19700101T000000Z/__native_state__.jsonl.zst'
            path.parent.mkdir(parents=True)
            frames=[]
            for part in (text[:53],text[53:]):
                raw=root/'part';raw.write_bytes(part)
                frames.append(subprocess.run(['zstd','-qc',str(raw)],check=True,capture_output=True).stdout)
            path.write_bytes(b''.join(frames))
            effective,seed=pruner.native_replay_cutoff(root,20*pruner.SECOND)
            self.assertEqual(effective,5*pruner.SECOND)
            self.assertEqual(seed['height'],100)


if __name__=='__main__':unittest.main()
