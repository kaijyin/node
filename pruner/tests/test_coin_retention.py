"""Selective retention must keep complete sessions and shared dependencies."""
import datetime as dt
import json
import os
from pathlib import Path
import struct
import tempfile
import unittest
import test_archive_roots as archive_tests
from test_mempool_archive import compress

pruner = archive_tests.pruner

DAY = 86400
NOW = int(dt.datetime(2026, 11, 4, 12, tzinfo=dt.timezone.utc).timestamp())
POLICY = {'BTC': 14, 'ETH': 14, 'HYPE': 14}


class CoinRetentionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        archive_tests.ArchiveSchemaTests.setUpClass.__func__(cls)

    restore_library = classmethod(archive_tests.ArchiveSchemaTests.restore_library.__func__)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root/'.sessions').mkdir()
        (self.root/'manifest.json').write_text(json.dumps(dict(journal_layout='time-bucket-v3', shards=[])))

    def stamp(self, age):
        return dt.datetime.fromtimestamp(NOW-age*DAY, dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')

    def payload(self, relative, age):
        path = self.root/relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'fixture')
        os.utime(path, (NOW-age*DAY, NOW-age*DAY))
        return path

    def session(self, sid, coins, age, version=11, kind=1, mode=None, positions=False):
        directory = self.root/'.sessions'/str(sid)
        (directory/'index').mkdir(parents=True)
        (directory/'session.json').write_text(json.dumps(dict(
            layout='time-bucket-v3', session_id=sid, coins=coins, saveInterval_s=300,
            **(dict(capture_mode=mode, positions_enabled=positions) if mode else {}))))
        (directory/'commit.json').write_text(json.dumps(dict(session_id=sid, last_segment=1, sequence=1)))
        t = NOW-age*DAY
        coin = coins[0].encode()
        event = struct.pack('<IQQQqqqI', version, sid, 1, 1, t*pruner.SECOND,
                            t*pruner.SECOND, t*pruner.SECOND, len(coin)) + coin + bytes([{10: 8, 11: 9, 12: 10}.get(kind, 1)])
        stem = {10: 'binance_trades', 11: 'alo_request_latency', 12: 'hyper_bbo'}.get(kind, 'binance_bbo')
        path = self.payload(f'{coins[0]}/{self.stamp(age)}/{stem}.{sid}.1.hmd', age)
        path.write_bytes(struct.pack('<QII', pruner.FILE_MAGIC, 1, kind) +
                         struct.pack('<IIQQ', len(event), pruner.crc(event), 1, sid) + event)
        header = struct.pack('<QIIQ', pruner.INDEX_MAGIC, 2, 0, 1)
        wire = header + struct.pack('<II', pruner.crc(header), 0)
        record = struct.pack('<QQQIHHHH', 1, t, 16, len(event), 0, kind, 0, 1) + b'\0' + (1).to_bytes(7, 'little')
        wire += record + struct.pack('<I', pruner.crc(record))
        footer = struct.pack('<QQQ', pruner.FOOTER_MAGIC, 1, len(wire))
        index = directory/'index/1.idx'
        index.write_bytes(wire + footer + struct.pack('<II', pruner.crc(footer), 0))
        files = [path, index]
        for c in coins:
            for stem in (f'l4_full.{sid}.1.hmd', f'l4_full.{sid}.checkpoint-1.snapshot',
                         f'fills.{sid}.1.hmd', f'mempool_txn.{sid}.1.hmd', f'mempool_txn.{sid}.jsonl.zst'):
                files.append(self.payload(f'{c}/{self.stamp(age)}/{stem}', age))
        return files

    def test_lite_extension_only_applies_to_lite_shards(self):
        policy = {'BTC': 60, 'ETH': 7, 'SOL': 7}
        kept = self.session(30, ['BTC'], 59) + self.session(31, ['ETH'], 6)
        kept += self.session(32, ['SOL', 'XMR'], 29, 15, 12, 'lite', True)
        expired = self.session(33, ['ETH'], 8) + self.session(34, ['SOL'], 8)
        expired += self.session(35, ['SOL', 'XMR'], 31, 15, 12, 'lite', True)
        expired += self.session(36, ['XMR'], 6, 15, 12, 'bbo')
        expired.append(self.payload(f'replica/markPx/{self.stamp(8)}/SOL.jsonl.zst', 8))
        for apply in (False, True):
            result, plans = pruner.run(self.root, 5, NOW*pruner.SECOND, apply, policy, lite_days=30)
            self.assertEqual(result['lite_retention_days'], 30)
            self.assertFalse(result['sessions_skipped'] or result['failures'])
            self.assertEqual(set(plans), {33, 34, 35, 36})
            self.assertTrue(all(p.exists() for p in kept))
            self.assertTrue(all(p.exists() != apply for p in expired))
        with self.assertRaises(ValueError):
            pruner.run(self.root, 5, NOW*pruner.SECOND, False, policy, lite_days=4)

    def test_compact_hyper_bbo_expires_without_requiring_fills(self):
        keep = self.session(21, ['SOL'], 3, version=15, kind=12, mode='lite')
        expired = self.session(22, ['SOL'], 10, version=15, kind=12, mode='bbo')
        summary, plans = pruner.run(self.root, 7, NOW*pruner.SECOND, True, POLICY)
        self.assertFalse(summary['sessions_skipped'])
        self.assertFalse(summary['failures'])
        self.assertEqual(set(plans), {22})
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(all(not p.exists() for p in expired))

    def test_derived_events_follow_btc_retention_only_for_known_coin_and_session(self):
        policy = {'BTC': 30}
        keep = self.session(20, ['BTC'], 29) + self.session(22, ['SOL'], 2)
        expire = self.session(21, ['BTC'], 31)
        for lane in ('trigger', 'liquidation', 'twap', 'bbo'):
            keep.append(self.payload(f'BTC/{self.stamp(29)}/derived.{lane}.20.jsonl.zst', 29))
            expire.append(self.payload(f'BTC/{self.stamp(31)}/derived.{lane}.21.jsonl.zst', 31))
        old = f'BTC/{self.stamp(31)}'
        for name in ('derived.trigger.99.jsonl.zst', 'derived.other.21.jsonl.zst',
                     'derived.bbo.21.jsonl.zst.pending', 'derived.twap.21.1.jsonl.zst'):
            keep.append(self.payload(f'{old}/{name}', 31))
        keep.append(self.payload(f'SOL/{self.stamp(31)}/derived.bbo.21.jsonl.zst', 31))
        outside = self.payload('unrelated', 31)
        link = self.root / 'BTC' / self.stamp(32) / 'derived.trigger.21.jsonl.zst'
        link.parent.mkdir()
        link.symlink_to(outside)
        before = {p: p.read_bytes() for p in keep + expire}
        dry, plans = pruner.run(self.root, 7, NOW*pruner.SECOND, False, policy)
        self.assertEqual(set(plans), {21})
        self.assertEqual(dry['files'], len(expire))
        self.assertEqual(before, {p: p.read_bytes() for p in keep + expire})
        summary, _ = pruner.run(self.root, 7, NOW*pruner.SECOND, True, policy)
        self.assertFalse(summary['sessions_skipped'])
        self.assertEqual(summary['files'], len(expire))
        self.assertTrue(all(not p.exists() for p in expire))
        self.assertTrue(all(p.read_bytes() == before[p] for p in keep))
        self.assertTrue(link.is_symlink() and outside.exists())

    def test_v13_original_binance_trades_follow_coin_retention(self):
        keep = self.session(21, ['BTC'], 10, version=13, kind=10)
        expire = self.session(22, ['BTC'], 15, version=13, kind=10)
        summary, _ = pruner.run(self.root, 7, NOW*pruner.SECOND, True, POLICY)
        self.assertFalse(summary['sessions_skipped'])
        self.assertFalse(summary['failures'])
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(all(not p.exists() for p in expire))

    def test_v14_btc_probe_follows_recipient_coin_retention(self):
        keep = self.session(21, ['ETH'], 10, version=14, kind=11)
        expire = self.session(22, ['ETH'], 15, version=14, kind=11)
        summary, _ = pruner.run(self.root, 7, NOW*pruner.SECOND, True, POLICY)
        self.assertFalse(summary['sessions_skipped'])
        self.assertFalse(summary['failures'])
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(all(not p.exists() for p in expire))

    def test_full_selected_sessions_and_mixed_indexes_keep_14_days_other_sessions_keep_7(self):
        keep = sum([self.session(i, coins, 10) for i, coins in enumerate(
            (['BTC'], ['ETH'], ['HYPE'], ['BTC', 'SOL']), 1)], [])
        expire = self.session(5, ['SOL'], 10) + self.session(6, ['BTC'], 15)
        before = {p: p.read_bytes() for p in keep+expire}
        summary, plans = pruner.run(self.root, 7, NOW*pruner.SECOND, False, POLICY)
        self.assertFalse(summary['sessions_skipped'])
        self.assertEqual(set(plans), {5, 6})
        self.assertEqual(before, {p: p.read_bytes() for p in keep+expire})
        summary, _ = pruner.run(self.root, 7, NOW*pruner.SECOND, True, POLICY)
        self.assertFalse(summary['failures'])
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(all(not p.exists() for p in expire))

    def test_auxiliary_per_coin_and_shared_native_seed_follow_longest_policy(self):
        keep, expire = [], []
        for age in (10, 15):
            for channel in ('markPx', 'markPx_computed', 'replicaActions'):
                for coin in ('BTC', 'ETH', 'HYPE', 'SOL', '__native_replay__'):
                    p = self.payload(f'replica/{channel}/{self.stamp(age)}/{coin}.jsonl.zst', age)
                    (keep if age == 10 and coin != 'SOL' else expire).append(p)
        seed = self.payload(f'replica/markPx/{self.stamp(14)}/__native_state__.jsonl.zst', 14)
        timestamp = dt.datetime.fromtimestamp(NOW-14*DAY-60, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        seed.write_bytes(compress(dict(data=dict(replay=dict(schema=1, kind='state',
                                    state=dict(ctx=dict(height=123, time=timestamp)))))))
        keep.append(seed)
        recent_seed = self.payload(f'replica/markPx/{self.stamp(7)}/__native_state__.jsonl.zst', 7)
        timestamp = dt.datetime.fromtimestamp(NOW-7*DAY-60, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        recent_seed.write_bytes(compress(dict(data=dict(replay=dict(schema=1, kind='state',
                                    state=dict(ctx=dict(height=456, time=timestamp)))))))
        keep.append(recent_seed)
        summary, _ = pruner.run(self.root, 7, NOW*pruner.SECOND, True, POLICY)
        self.assertEqual(summary['native_mark_seeds'][14]['height'], 123)
        self.assertEqual(summary['native_mark_seeds'][7]['height'], 456)
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(all(not p.exists() for p in expire))

    def test_auxiliary_and_monitor_coin_boundaries_without_native_seed(self):
        address = '0x'+'a'*40
        expected = {}
        for coin in ('BTC','ETH','HYPE','SOL'):
            for age in (16,15,10,8,6):
                p = self.payload(f'replica/markPx/{self.stamp(age)}/{coin}.jsonl.zst', age)
                expected[p] = age <= (14 if coin in POLICY else 7)
                for suffix in ('snapshot','jsonl'):
                    p = self.payload(f'monitor_address/{coin}/{self.stamp(age)}/{address}.{suffix}', age)
                    if suffix == 'snapshot':
                        p.write_text(json.dumps(dict(schema_version=1, channel='monitorSnapshot',
                            coin=coin, monitor_address=address, position={}, openOrders=[],
                            local_time_ns=(NOW-age*DAY)*pruner.SECOND)))
                        os.utime(p, (NOW-age*DAY, NOW-age*DAY))
                    expected[p] = age <= (15 if coin in POLICY else 8)
        summary, _ = pruner.run(self.root,7,NOW*pruner.SECOND,True,POLICY)
        self.assertEqual(summary['failures'], [])
        for path, exists in expected.items():
            self.assertEqual(path.exists(), exists, str(path))

    def test_policy_parser_fails_closed(self):
        self.assertEqual(pruner.parse_coin_days('BTC=14,ETH=14,HYPE=14',7),POLICY)
        self.assertEqual(pruner.parse_coin_days('',7),{})
        for bad in ('BTC=6','BTC=0','BTC=14,BTC=15','BTC=14,',' BTC=14','../BTC=14','BTC=1.4','x:y=14,x_y=14'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                pruner.parse_coin_days(bad,7)

    def test_eth_five_days_btc_twenty_after_native_capture_stops(self):
        keep = self.session(1, ['BTC'], 19) + self.session(2, ['ETH'], 4)
        expire = self.session(3, ['ETH'], 6)
        commit_path = self.root/'.sessions/3/commit.json'
        commit = json.loads(commit_path.read_text())
        commit['closed'] = True
        commit_path.write_text(json.dumps(commit))
        (self.root/'manifest.json').write_text(json.dumps(dict(
            journal_layout='time-bucket-v3', shards=[{'session_id': 3}])))
        seed = self.payload(f'replica/markPx/{self.stamp(6)}/__native_state__.jsonl.zst', 6)
        timestamp = dt.datetime.fromtimestamp(NOW-6*DAY, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        seed.write_bytes(compress(dict(data=dict(replay=dict(schema=1, kind='state',
            state=dict(ctx=dict(height=123, time=timestamp)))))))
        keep += [seed, self.payload(f'replica/markPx/{self.stamp(6)}/BTC.jsonl.zst', 6)]
        expire += [self.payload(f'replica/markPx/{self.stamp(6)}/ETH.jsonl.zst', 6)]
        summary, plans = pruner.run(self.root, 5, NOW*pruner.SECOND, True, {'BTC': 20})
        self.assertFalse(summary['sessions_skipped'])
        self.assertFalse(summary['failures'])
        self.assertEqual(summary['effective_cutoffs_ns'][5], (NOW-5*DAY)*pruner.SECOND)
        self.assertEqual(set(plans), {3})
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(all(not p.exists() for p in expire))
        # The old manifest can still refer to this already expired closed shard.
        again, _ = pruner.run(self.root, 5, NOW*pruner.SECOND, True, {'BTC': 20})
        self.assertFalse(again['sessions_skipped'])
        self.assertFalse(again['failures'])


if __name__ == '__main__':
    unittest.main()
