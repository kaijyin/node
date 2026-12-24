"""Regression tests for a fixed upstream, independent of local deployment settings."""
import json
import os
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

import peer_guard as pg
import test_peer_guard as fixtures


class SingleUpstreamTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.peer = "192.0.2.1"
        self.context = fixtures.PeerGuardFlowTest.context(self.peer, "fixed")
        self.cfg = replace(fixtures.config(self.root), root_peer_ips=frozenset([self.peer]),
                           pinned_root=True, enforce_root_latency=True,
                           persist_rejections=True, measurement_seconds=300)

    def test_fixed_only_without_alternatives(self):
        path = self.cfg.gossip_config
        for ips, discovery, reserved, fixed in [
            ([self.peer], False, [], True),
            ([self.peer, self.peer], False, [], True),
            ([self.peer, "192.0.2.2"], False, [], False),
            ([self.peer], True, [], False),
            ([self.peer], False, [{"Ip": "192.0.2.2"}], False),
        ]:
            with self.subTest(ips=ips, discovery=discovery, reserved=reserved):
                path.write_text(json.dumps(dict(root_node_ips=[{"Ip": ip} for ip in ips],
                                                try_new_peers=discovery, reserved_peer_ips=reserved)))
                with patch.dict(os.environ, {"HL_GOSSIP_CONFIG": str(path)}, clear=True):
                    cfg = pg.GuardConfig.from_environment()
                self.assertEqual(cfg.pinned_root, fixed)
                self.assertEqual(cfg.root_peer_mode == "monitor_only", fixed)

    def make_guard(self, config):
        with patch("peer_guard.NodeNetwork"):
            guard = pg.PeerGuard(config)
        guard.current_context = Mock(return_value=self.context)
        guard.run_fresh_deploy = Mock(side_effect=AssertionError("unexpected deployment"))
        guard.wait_for_context = Mock(side_effect=AssertionError("unexpected peer selection"))
        guard.raise_if_consensus_lagged = Mock(side_effect=AssertionError("unexpected recovery"))
        return guard

    def test_failed_checks_are_recorded_without_switch_or_redeployment(self):
        for latency, status in [(150, "missing"), (200, "healthy"), (31000, "stale")]:
            with self.subTest(latency=latency, status=status):
                guard = self.make_guard(self.cfg)
                data = [fixtures.block(i, latency, i + 1) for i in range(301)]
                guard.blocks_since = Mock(return_value=data)
                guard.mempool_health = Mock(return_value={"status": status, "session_passed": status == "healthy"})
                with patch("peer_guard.time.time_ns", return_value=data[-1].begin_ns):
                    self.assertEqual(guard.hourly(), 0)
                guard.enforce_rejections()
                guard.network.close_peer.assert_not_called()
                guard.network.enforce_rejected_peers.assert_not_called()
                guard.run_fresh_deploy.assert_not_called()
                self.assertFalse(guard.rejections.peers)
                entry = guard.journal.latest_observation()
                self.assertEqual(entry["action"], "keep_peer")
                self.assertEqual(entry["decision"], "rejected")
                self.assertEqual(entry["peer_policy"]["mode"], "monitor_only")
                self.assertEqual(entry["mempool"]["status"], status)
                self.assertEqual(entry["node_ingress_ms"]["p50_ms"], latency)
                summary = json.loads(guard.journal.json_path.read_text())
                self.assertFalse(summary["policy"]["mempool_failure_applies_to_root_peers"])
                self.assertEqual(summary["policy"]["root_peer_mode"], "monitor_only")

    def test_no_session_incomplete_samples_and_manual_command_are_passive(self):
        guard = self.make_guard(self.cfg)
        guard.current_context.return_value = None
        self.assertEqual(guard.hourly(initial=True), 0)
        guard.current_context.return_value = self.context
        guard.blocks_since = Mock(return_value=[fixtures.block(1, 500)])
        self.assertEqual(guard.hourly(force_switch=True, require_different_ip=True), 0)
        self.assertEqual(guard.switch_peer(expected_ip=self.peer), (0, None))
        guard.network.close_peer.assert_not_called()
        guard.run_fresh_deploy.assert_not_called()

    def test_record_only_is_explicit_and_strict(self):
        gossip = self.cfg.gossip_config
        gossip.write_text(json.dumps({"root_node_ips": [{"Ip": self.peer}]}))
        policy = gossip.with_name("override_peer_guard_config.json")
        with patch.dict(os.environ, {"HL_GOSSIP_CONFIG": str(gossip)}, clear=True):
            policy.write_text('{"record_only":true}')
            self.assertTrue(pg.GuardConfig.from_environment().record_only)
            policy.write_text('{"record_only":"true"}')
            with self.assertRaisesRegex(pg.GuardError, "record_only"):
                pg.GuardConfig.from_environment()

    def test_record_only_does_not_classify_or_rotate_on_high_latency(self):
        for pinned in (False, True):
            with self.subTest(pinned=pinned):
                cfg = replace(self.cfg, record_only=True, pinned_root=pinned)
                guard = self.make_guard(cfg)
                blocks = [fixtures.block(i, 31000, i + 1) for i in range(301)]
                guard.blocks_since = Mock(return_value=blocks)
                guard.mempool_health = Mock(return_value={"status": "missing"})
                with patch("peer_guard.time.time_ns", return_value=blocks[-1].begin_ns), patch.object(
                    pg.GuardConfig, "rejects_mempool", side_effect=AssertionError("no screening")
                ):
                    self.assertEqual(guard.hourly(force_switch=True), 0)
                guard.enforce_rejections()
                self.assertEqual(guard.switch_peer(), (0, None))
                guard.network.close_peer.assert_not_called()
                guard.network.enforce_rejected_peers.assert_not_called()
                guard.run_fresh_deploy.assert_not_called()
                record = guard.journal.latest_observation()
                self.assertEqual(record["decision"], "observed")
                self.assertEqual(record["action"], "keep_peer")
                self.assertEqual(record["peer_policy"]["mode"], "monitor_only")
                self.assertEqual(record["node_ingress_ms"]["p50_ms"], 31000)
                self.assertNotIn("thresholds", record)
                self.assertNotIn("latency_decision", record["peer_policy"])
                summary = json.loads(guard.journal.json_path.read_text())
                self.assertEqual(summary["rejected_count"], 0)
                self.assertEqual(summary["accepted_count"], 0)
                self.assertEqual(summary["observed_only_count"], summary["observation_count"])

    def test_multiple_roots_still_select_peers(self):
        cfg = replace(self.cfg, root_peer_ips=frozenset([self.peer, "192.0.2.2"]),
                      pinned_root=False, persist_rejections=False)
        guard = self.make_guard(cfg)
        guard.mempool_health = Mock(return_value={"status": "missing", "session_passed": False})
        data = [fixtures.block(i, 200, i + 1) for i in range(301)]
        entry = guard.observation("hourly", self.context, data)
        self.assertEqual(entry["action"], "switch_peer")
        self.assertNotEqual(entry["peer_policy"]["mode"], "monitor_only")
