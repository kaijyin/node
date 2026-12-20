import json
import os
import unittest

import test_coin_retention as fixtures

pruner = fixtures.pruner
ADDRESS = '0x' + 'a' * 40
OTHER = '0x' + 'b' * 40


class AddressRetentionTests(unittest.TestCase):
    setUp = fixtures.CoinRetentionTests.setUp
    stamp = fixtures.CoinRetentionTests.stamp
    payload = fixtures.CoinRetentionTests.payload

    def run_policy(self, apply):
        return pruner.run(self.root, 5, fixtures.NOW * pruner.SECOND, apply,
                          coin_days={'BTC': 14}, xyz_keep={'xyz:NVDA'}, address_days={ADDRESS: 30})[0]

    def test_requests_use_the_address_window_and_market_data_uses_the_coin_window(self):
        expected = {}
        for age in (4, 6, 15, 29, 30, 31):
            for address, days in ((ADDRESS, 30), (OTHER, 5)):
                path = self.payload(f'replica/replicaActions/{self.stamp(age)}/{address}.jsonl.zst', age)
                expected[path] = age <= days
            for coin, days in (('BTC', 14), ('ETH', 5)):
                path = self.payload(f'replica/markPx/{self.stamp(age)}/{coin}.jsonl.zst', age)
                expected[path] = age <= days
        late = self.payload(f'replica/replicaActions/{self.stamp(32)}/{ADDRESS}.jsonl.zst', 1)
        expected[late] = True

        preview = self.run_policy(False)
        self.assertTrue(all(path.exists() for path in expected))
        result = self.run_policy(True)
        self.assertEqual(preview['files'], result['files'])
        self.assertEqual(result['address_retention_days'], {ADDRESS: 30})
        self.assertEqual(set(result['effective_cutoffs_ns']), {5, 14})
        self.assertEqual(result['failures'], [])
        self.assertEqual({path: path.exists() for path in expected}, expected)
        self.assertEqual(self.run_policy(True)['files'], 0)

    def monitor_file(self, coin, address, age, suffix):
        path = self.payload(f'monitor_address/{pruner.coin_dir(coin)}/{self.stamp(age)}/{address}.{suffix}', age)
        if suffix == 'snapshot':
            timestamp = fixtures.NOW - age * fixtures.DAY
            path.write_text(json.dumps(dict(schema_version=1, channel='monitorSnapshot', coin=coin,
                           monitor_address=address, position={}, openOrders=[], local_time_ns=timestamp * pruner.SECOND)))
            os.utime(path, (timestamp, timestamp))
        return path

    def test_monitor_baselines_and_retired_xyz_contracts_follow_each_address(self):
        expected = {}
        # Include the first pre-window snapshot and an older, removable snapshot.
        for coin, other_anchor in (('BTC', 15), ('SOL', 6), ('xyz:ANT', 0)):
            for age in (34, 31, 30, 15, 14, 10, 6, 5, 2):
                for address, anchor in ((ADDRESS, 31), (OTHER, other_anchor)):
                    for suffix in ('jsonl', 'snapshot'):
                        expected[self.monitor_file(coin, address, age, suffix)] = age <= anchor
        for suffix in ('jsonl', 'snapshot'):
            expected[self.monitor_file('xyz:CL', ADDRESS, 31, suffix)] = False

        preview = self.run_policy(False)
        self.assertTrue(all(path.exists() for path in expected))
        result = self.run_policy(True)
        self.assertEqual(preview['files'], result['files'])
        self.assertEqual(result['failures'], [])
        self.assertEqual({path: path.exists() for path in expected}, expected)
        self.assertEqual(self.run_policy(True)['files'], 0)

    def test_invalid_address_checkpoint_preserves_its_earlier_events(self):
        corrupt = self.payload(f'monitor_address/SOL/{self.stamp(31)}/{ADDRESS}.snapshot', 31)
        older = self.monitor_file('SOL', ADDRESS, 35, 'jsonl')
        ordinary_anchor = self.monitor_file('SOL', OTHER, 6, 'snapshot')
        ordinary_old = self.monitor_file('SOL', OTHER, 8, 'jsonl')
        result = self.run_policy(True)
        self.assertEqual(result['failures'], ['invalid monitor checkpoint: ' + str(corrupt)])
        self.assertTrue(older.exists())
        self.assertTrue(ordinary_anchor.exists())
        self.assertFalse(ordinary_old.exists())

    def test_file_and_inline_rules_apply_together(self):
        policy = self.root / 'address_days.txt'
        addresses = [f'0x{i:040x}' for i in range(58)]
        policy.write_text('# BTC makers\n\n' + ''.join(f'{addr}=20\n' for addr in addresses))
        days = pruner.parse_address_days(f'{ADDRESS}=60', 5, policy)
        self.assertEqual(days, {ADDRESS: 60, **dict.fromkeys(addresses, 20)})

    def test_missing_empty_invalid_and_conflicting_files_fail_closed(self):
        policy = self.root / 'address_days.txt'
        with self.assertRaises(FileNotFoundError):
            pruner.parse_address_days('', 5, policy)
        for bad in ('', '   # no rules\n', 'bad=20', f'{OTHER}=4',
                    f'{OTHER}=20\n{OTHER.upper()}=30', f'{ADDRESS.upper()}=20'):
            with self.subTest(value=bad):
                policy.write_text(bad)
                with self.assertRaises(ValueError):
                    pruner.parse_address_days(f'{ADDRESS}=60', 5, policy)

    def test_address_parser_checks_the_full_address_and_window(self):
        self.assertEqual(pruner.parse_address_days('', 5), {})
        self.assertEqual(pruner.parse_address_days(f'{ADDRESS.upper()}=30,{OTHER}=5', 5), {ADDRESS: 30, OTHER: 5})
        for bad in ('55d6=30', '0x' + 'x' * 40 + '=30', f'{ADDRESS}=4', f'{ADDRESS}=0',
                    f'{ADDRESS}=30,', f'{ADDRESS}=30,{ADDRESS.upper()}=31'):
            with self.subTest(value=bad), self.assertRaises(ValueError):
                pruner.parse_address_days(bad, 5)
