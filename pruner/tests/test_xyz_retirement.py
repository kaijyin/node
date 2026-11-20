"""XYZ retirement must not remove live or shared archive dependencies."""
import json
import os
from pathlib import Path
import subprocess
import unittest

import test_coin_retention as fixtures

pruner = fixtures.pruner
KEEP = {'xyz:NVDA', 'xyz:SKHX'}


class XyzRetirementTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixtures.archive_tests.ArchiveSchemaTests.setUpClass.__func__(cls)

    restore_library = classmethod(fixtures.archive_tests.ArchiveSchemaTests.restore_library.__func__)
    setUp = fixtures.CoinRetentionTests.setUp
    stamp = fixtures.CoinRetentionTests.stamp

    def payload(self, relative, age):
        return fixtures.CoinRetentionTests.payload(self, relative.replace(':', '_'), age)

    def session(self, sid, coins, age=1, closed=True):
        files = fixtures.CoinRetentionTests.session(self, sid, coins, age)
        path = self.root / '.sessions' / str(sid) / 'commit.json'
        commit = json.loads(path.read_text())
        commit['closed'] = closed
        path.write_text(json.dumps(commit))
        return files

    def run_policy(self, apply):
        return pruner.run(self.root, 5, fixtures.NOW * pruner.SECOND, apply,
                          {'BTC': 14}, KEEP)

    def test_closed_excluded_session_retires_even_in_current_bucket(self):
        removed = self.session(1, ['xyz:ANT'], age=0)
        keep = sum([self.session(i, [c], age=0) for i, c in enumerate(
            ['xyz:NVDA', 'xyz:SKHX', 'BTC', 'other:ANT'], 2)], [])
        # Historical manifests can still name a cleanly closed session.
        (self.root / 'manifest.json').write_text(json.dumps(dict(
            journal_layout='time-bucket-v3', shards=[{'session_id': 1}])))
        before = {p: p.read_bytes() for p in removed + keep}
        summary, plans = self.run_policy(False)
        self.assertEqual(set(plans), {1})
        self.assertTrue(plans[1]['expired'])
        self.assertEqual(before, {p: p.read_bytes() for p in removed + keep})
        self.assertFalse((self.root / '.sessions/1/retention.json').exists())
        summary, _ = self.run_policy(True)
        self.assertFalse(summary['sessions_skipped'])
        self.assertTrue(all(not p.exists() for p in removed))
        self.assertEqual({p: before[p] for p in keep}, {p: p.read_bytes() for p in keep})
        again, _ = self.run_policy(True)
        self.assertEqual(again['files'], 0)
        self.assertFalse(again['sessions_skipped'])

    def test_mixed_native_and_kept_xyz_sessions_remain_complete(self):
        keep = self.session(1, ['BTC', 'xyz:ANT']) + self.session(2, ['xyz:SKHX', 'xyz:CL'])
        before = {p: p.read_bytes() for p in keep}
        summary, plans = self.run_policy(True)
        self.assertFalse(plans)
        self.assertEqual(set(summary['xyz_mixed_sessions_retained']), {1, 2})
        self.assertEqual(before, {p: p.read_bytes() for p in keep})

    def test_mixed_session_expires_normally_after_default_retention(self):
        removed = self.session(1, ['SOL', 'xyz:ANT'], age=6)
        summary, plans = self.run_policy(True)
        self.assertTrue(plans[1]['expired'])
        self.assertFalse(summary['xyz_mixed_sessions_retained'])
        self.assertTrue(all(not p.exists() for p in removed))

    def test_open_session_and_its_auxiliary_data_are_not_retired(self):
        keep = self.session(1, ['xyz:ANT'], closed=False)
        keep.append(self.payload(f'replica/markPx/{self.stamp(0)}/xyz_ANT.jsonl.zst', 0))
        summary, plans = self.run_policy(True)
        self.assertFalse(plans)
        self.assertFalse(summary['xyz_sessions_retired'])
        self.assertTrue(all(p.exists() for p in keep))

    def test_auxiliary_and_monitor_scope_preserves_native_and_selected_symbols(self):
        removed, keep = [], []
        for coin in ['xyz:ANT', 'xyz:NVDA', 'xyz:SKHX', 'BTC', 'other:ANT', '__native_state__']:
            for channel in ['markPx', 'markPx_computed']:
                p = self.payload(f'replica/{channel}/{self.stamp(0)}/{coin}.jsonl.zst', 0)
                (removed if coin == 'xyz:ANT' else keep).append(p)
            for suffix in ['snapshot', 'jsonl']:
                p = self.payload(f'monitor_address/{coin}/{self.stamp(0)}/0x{"a"*40}.{suffix}', 0)
                (removed if coin == 'xyz:ANT' else keep).append(p)
        protected = self.payload(f'replica/replicaActions/{self.stamp(0)}/0x{"b"*40}.jsonl.zst', 0)
        keep.append(protected)
        outside = self.payload('outside', 0)
        link = self.root / f'replica/markPx/{self.stamp(0)}/xyz_CL.jsonl.zst'
        link.symlink_to(outside)
        summary, _ = self.run_policy(True)
        self.assertFalse(summary['failures'])
        self.assertTrue(all(not p.exists() for p in removed))
        self.assertTrue(all(p.exists() for p in keep))
        self.assertTrue(link.is_symlink())
        self.assertTrue(outside.exists())

    def test_unknown_session_state_blocks_early_auxiliary_deletion(self):
        broken = self.root / '.sessions/1'
        broken.mkdir()
        (broken / 'session.json').write_text('{}')
        keep = self.payload(f'replica/markPx/{self.stamp(0)}/xyz_ANT.jsonl.zst', 0)
        summary, _ = self.run_policy(True)
        self.assertTrue(summary['sessions_skipped'])
        self.assertTrue(keep.exists())

    def test_policy_parser_requires_explicit_unique_xyz_names(self):
        self.assertIsNone(pruner.parse_xyz_keep(''))
        self.assertEqual(pruner.parse_xyz_keep('xyz:NVDA,xyz:SKHX'), KEEP)
        for value in ['BTC', 'xyz_NVDA', 'xyz:NVDA,', 'xyz:NVDA,xyz:NVDA',
                      ' xyz:NVDA', 'xyz:../NVDA', 'other:NVDA']:
            with self.subTest(value=value), self.assertRaises(ValueError):
                pruner.parse_xyz_keep(value)

    def test_invalid_shell_policy_fails_before_any_raw_deletion(self):
        old = self.payload('replica_cmds/old', 10)
        env = {k: v for k, v in os.environ.items() if not k.startswith(('NODE_', 'MARKET_DATA_'))}
        env.update(NODE_DATA_PATH=str(self.root), MARKET_DATA_XYZ_KEEP_COINS='BTC')
        result = subprocess.run(['bash', str(Path(pruner.__file__).with_name('prune.sh'))],
                                env=env, capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('--xyz-keep', result.stderr)
        self.assertTrue(old.exists())


if __name__ == '__main__':
    unittest.main()
