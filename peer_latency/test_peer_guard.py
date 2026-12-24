import configparser
import contextlib
import fcntl
import io
import json
import os
import subprocess
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

from peer_guard import (
    DockerLogScanner,
    FastBlock,
    FastBlockMatcher,
    GuardConfig,
    GuardError,
    ConsensusLagExceeded,
    NodeNetwork,
    PeerContext,
    PeerEvent,
    PeerGuard,
    PeerSession,
    PeerSessionJournal,
    PeerSessionRecorder,
    RejectedPeerStore,
    SummaryJournal,
    exact_trailing_window,
    failed_bootstrap_attempts,
    load_blocks_since,
    load_root_peer_ips,
    latest_mempool_receipt,
    max_gap_seconds,
    main,
    parse_peer_event,
    parse_utc_ns,
    reverse_lines,
    summarize,
    summarize_window,
    utc_date_key,
)


def timestamp(timestamp_ns: int) -> str:
    whole, fraction = divmod(timestamp_ns, 1_000_000_000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(whole)) + f".{fraction:09d}"


def block(second: int, ingress_ms: float, height: int = 1) -> FastBlock:
    begin_ns = parse_utc_ns("2026-09-03T00:01:00.000000000") + second * 1_000_000_000
    begin = timestamp(begin_ns)
    return FastBlock(
        height=height,
        block_time=begin,
        begin_block_wall_time=begin,
        begin_ns=begin_ns,
        ingress_ns=round(ingress_ms * 1_000_000),
    )


def write_blocks(directory: Path, blocks) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for value in blocks:
        record = {
            "height": value.height,
            "block_time": timestamp(value.begin_ns - value.ingress_ns),
            "begin_block_wall_time": timestamp(value.begin_ns),
        }
        if value.apply_ns is not None:
            record["apply_duration"] = value.apply_ns / 1_000_000_000
        with (directory / utc_date_key(value.begin_ns)).open("a") as handle:
            handle.write(json.dumps(record) + "\n")


def config(root: Path) -> GuardConfig:
    return GuardConfig(
        data_dir=root / "data",
        summary_dir=root / "automatic",
        compose_file=root / "compose.yml",
        gossip_config=root / "override_gossip_config.json",
        root_peer_ips=frozenset(),
        deploy_script=root / "deploy_node.sh",
        lock_path=root / "guard.lock",
        minimum_samples=30,
        warmup_seconds=300,
        measurement_seconds=60,
        accept_p50_ms=165,
        fresh_deploy_p50_ms=30_000,
        max_sample_gap_seconds=5,
        sample_freshness_seconds=15,
        peer_wait_seconds=900,
        measurement_grace_seconds=180,
        check_timeout_seconds=21600,
        poll_seconds=2,
    )


class GuardConfigurationTest(unittest.TestCase):
    def test_optional_mempool_and_switch_only_for_multiple_roots(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            gossip = Path(directory) / "override_gossip_config.json"
            policy = gossip.with_name("override_peer_guard_config.json")
            gossip.write_text(json.dumps({
                "root_node_ips": [{"Ip": "192.0.2.1"}, {"Ip": "192.0.2.2"}],
                "try_new_peers": False
            }))
            with patch.dict(os.environ, {"HL_GOSSIP_CONFIG": str(gossip),
                                         "HL_PEER_GUARD_SWITCH_ONLY": "1"}, clear=True):
                self.assertTrue(GuardConfig.from_environment().require_mempool)
                policy.write_text('{"require_mempool":false}')
                settings = GuardConfig.from_environment()
                self.assertFalse(settings.pinned_root)
                self.assertFalse(settings.require_mempool)
                self.assertTrue(settings.switch_only)
                with patch("peer_guard.PeerGuard") as factory, patch.dict(os.environ, {
                    "HL_PEER_GUARD_LOCK_PATH": str(Path(directory) / "guard.lock")
                }):
                    factory.return_value.hourly.return_value = 0
                    self.assertEqual(main(["hourly"]), 0)
                    active = factory.call_args.args[0]
                    self.assertTrue(active.switch_only)
                    self.assertFalse(active.require_mempool)
                policy.write_text('{"require_mempool":"false"}')
                with self.assertRaisesRegex(GuardError, "require_mempool"):
                    GuardConfig.from_environment()

    def test_default_window_is_one_minute_and_can_be_overridden(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            gossip_config = Path(temporary) / "override_gossip_config.json"
            gossip_config.write_text(
                json.dumps({"root_node_ips": [{"Ip": "1.2.3.4"}]}),
                encoding="utf-8",
            )
            with patch.dict(
                os.environ, {"HL_GOSSIP_CONFIG": str(gossip_config)}, clear=True
            ):
                settings = GuardConfig.from_environment()
                self.assertEqual(settings.measurement_seconds, 60)
                self.assertEqual(settings.max_consensus_lag_seconds, 720)
                self.assertEqual(settings.root_peer_ips, frozenset({"1.2.3.4"}))
                with patch.dict(
                    os.environ, {"HL_PEER_GUARD_MEASUREMENT_SECONDS": "120"}
                ):
                    self.assertEqual(
                        GuardConfig.from_environment().measurement_seconds, 120
                    )

    def test_root_peer_loader_rejects_missing_or_malformed_roots(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "override_gossip_config.json"
            with self.assertRaisesRegex(GuardError, "missing"):
                load_root_peer_ips(path)
            for payload in ({}, {"root_node_ips": []}, {"root_node_ips": [{}]}):
                with self.subTest(payload=payload):
                    path.write_text(json.dumps(payload), encoding="utf-8")
                    with self.assertRaises(GuardError):
                        load_root_peer_ips(path)


class TimerConfigurationTest(unittest.TestCase):
    def test_systemd_timer_checks_every_fifteen_minutes(self) -> None:
        path = Path(__file__).parent / "systemd" / "hyperliquid-peer-guard.timer"
        unit = configparser.ConfigParser()
        self.assertEqual(unit.read(path), [str(path)])
        self.assertEqual(unit["Timer"]["OnActiveSec"], "15min")
        self.assertEqual(unit["Timer"]["OnUnitActiveSec"], "15min")
        self.assertEqual(unit["Timer"]["AccuracySec"], "1s")
        self.assertEqual(unit["Timer"]["Unit"], "hyperliquid-peer-guard.service")


class StablePeerPolicyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        with patch("peer_guard.NodeNetwork"):
            self.guard = PeerGuard(replace(config(Path(self.tmp.name)),
                accept_p50_ms=160, accept_p50_strict=True,
                enforce_root_latency=True, stability_p50_ms=300))
        self.context = PeerGuardFlowTest.context("1.1.1.1", "stable-session")

    def test_environment_enables_strict_root_and_stability_policy(self) -> None:
        path = Path(self.tmp.name) / "gossip.json"
        path.write_text(json.dumps({"root_node_ips": [{"Ip": "1.1.1.1"}]}))
        with patch.dict(os.environ, {"HL_GOSSIP_CONFIG": str(path)}, clear=True):
            defaults = GuardConfig.from_environment()
            self.assertFalse(defaults.enforce_root_latency)
            self.assertFalse(defaults.accept_p50_strict)
            self.assertIsNone(defaults.stability_p50_ms)
            with patch.dict(os.environ, {
                "HL_PEER_GUARD_ACCEPT_P50_STRICT": "1",
                "HL_PEER_GUARD_ENFORCE_ROOT_LATENCY": "1",
                "HL_PEER_GUARD_STABILITY_P50_MS": "300",
                "HL_PEER_GUARD_MEASUREMENT_SECONDS": "900",
            }):
                settings = GuardConfig.from_environment()
                self.assertTrue(settings.accept_p50_strict)
                self.assertTrue(settings.enforce_root_latency)
                self.assertEqual(settings.stability_p50_ms, 300)
                self.assertEqual(settings.measurement_seconds, 900)

    def test_root_is_rejected_at_exact_target_and_kept_below_it(self) -> None:
        self.guard.config = replace(self.guard.config, root_peer_ips=frozenset({"1.1.1.1"}))
        self.guard.mempool_health = Mock(return_value={"status": "healthy"})
        for latency, action in [(160, "switch_peer"), (159.999, "keep_peer")]:
            result = self.guard.observation("hourly", self.context,
                [block(i, latency, i+1) for i in range(61)])
            self.assertEqual(result["action"], action)
            self.assertFalse(result["peer_policy"]["action_overridden"])

    def test_stability_requires_a_complete_fresh_continuous_minute(self) -> None:
        rows = [block(i, 300, i+1) for i in range(61)]
        cases = [rows[:-1], rows[:30]+rows[31:], rows[:30]+[rows[29]]+rows[30:],
                 [replace(b, ingress_ns=300_000_001) for b in rows], rows]
        self.guard.context_is_current = Mock(return_value=True)
        self.guard.switch_peer = Mock()
        with patch("peer_guard.load_blocks_since", side_effect=cases) as read, \
                patch("peer_guard.time.time_ns", return_value=rows[-1].begin_ns), \
                patch("peer_guard.time.sleep"):
            started = self.guard.wait_for_stability(self.context, time.monotonic()+5)
        self.assertEqual(started, rows[-1].begin_ns)
        self.assertEqual(read.call_count, len(cases))
        self.guard.switch_peer.assert_not_called()

    def test_stability_timeout_switches_without_fresh_deploy(self) -> None:
        self.guard.switch_peer = Mock()
        with patch("peer_guard.time.monotonic", side_effect=[0, 121]):
            self.assertIsNone(self.guard.wait_for_stability(self.context, 1000))
        self.guard.switch_peer.assert_called_once_with(expected_ip="1.1.1.1")

    def test_full_fifteen_minutes_start_after_stability_and_keep_spikes(self) -> None:
        self.guard.config = replace(self.guard.config, measurement_seconds=900, minimum_samples=900)
        rows = [block(i, 2500 if i == 750 else 150, i+1) for i in range(961)]
        write_blocks(self.guard.fast_block_dir, rows)
        self.guard.wait_for_stability = Mock(return_value=rows[60].begin_ns)
        self.guard.context_is_current = Mock(return_value=True)
        with patch("peer_guard.time.time_ns", return_value=rows[-1].begin_ns):
            result = self.guard.wait_for_measurement(self.context, time.monotonic()+5)
        self.assertEqual(len(result), 901)
        self.assertEqual(result[0].begin_ns, rows[60].begin_ns)
        self.assertEqual(result[-1].begin_ns-result[0].begin_ns, 900_000_000_000)
        self.assertEqual([b.ingress_ns for b in result if b.height == rows[750].height], [2_500_000_000])

    def test_stability_mode_requires_confirmed_mempool(self) -> None:
        self.guard.mempool_health = Mock(return_value={"status": "deferred_until_stable"})
        result = self.guard.observation("hourly", self.context,
            [block(i, 100, i+1) for i in range(61)])
        self.assertEqual(result["decision"], "rejected")
        self.assertEqual(result["action"], "switch_peer")

    def test_successful_recovery_enters_stability_without_idle_cooldown(self) -> None:
        self.guard.fresh_deploy_cooldown_remaining = Mock(return_value=800)
        self.guard._hourly_check = Mock(return_value=0)
        self.assertEqual(self.guard.hourly(), 0)
        self.guard._hourly_check.assert_called_once()
        self.assertFalse(self.guard._enforce_consensus_lag)

    def test_lag_recovery_resumes_measurement_in_same_guard_run(self) -> None:
        self.guard.fresh_deploy_cooldown_remaining = Mock(return_value=0)
        self.guard.record_consensus_lag_deploy = Mock()
        self.guard.run_fresh_deploy = Mock()
        self.guard.mark_fresh_deploy_completed = Mock()
        self.guard._hourly_check = Mock(side_effect=[ConsensusLagExceeded({"lag_seconds": 800}), 0])
        self.assertEqual(self.guard.hourly(), 0)
        self.assertEqual(self.guard._hourly_check.call_count, 2)
        self.guard.run_fresh_deploy.assert_called_once()


class PersistentRejectionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.settings = replace(config(self.root), persist_rejections=True,
            rejected_peers_path=self.root/'persistent'/'rejected.json',
            enforce_root_latency=True, accept_p50_strict=True, accept_p50_ms=160,
            stability_p50_ms=300)
        with patch('peer_guard.NodeNetwork'):
            self.guard = PeerGuard(self.settings)
        self.context = PeerGuardFlowTest.context('1.1.1.1', 'rejected-session')

    def record(self, p50=170, mempool='healthy'):
        return {'peer_ip': '1.1.1.1', 'decision': 'rejected', 'action': 'switch_peer',
                'evaluated_at': '2026-11-04T00:00:00Z', 'session_event_id': 'failed',
                'node_ingress_ms': {'p50_ms': p50, 'count': 61},
                'measurement': {'duration_seconds': 60, 'missing_height_count': 0,
                                'duplicate_height_count': 0},
                'mempool': {'status': mempool}}

    def test_ledger_survives_reload_and_deduplicates_evidence(self):
        self.assertTrue(self.guard.remember_rejected_observation(self.record()))
        before = self.settings.rejected_peers_path.read_bytes()
        self.assertFalse(self.guard.remember_rejected_observation(self.record()))
        self.assertEqual(self.settings.rejected_peers_path.read_bytes(), before)
        loaded = RejectedPeerStore(self.settings.rejected_peers_path)
        self.assertEqual(loaded.peers, frozenset({'1.1.1.1'}))
        self.assertEqual(self.settings.rejected_peers_path.stat().st_mode & 0o777, 0o600)

    def test_corrupt_ledger_is_not_silently_replaced(self):
        self.settings.rejected_peers_path.parent.mkdir()
        self.settings.rejected_peers_path.write_text('{bad')
        with self.assertRaises(ValueError):
            RejectedPeerStore(self.settings.rejected_peers_path)
        self.assertEqual(self.settings.rejected_peers_path.read_text(), '{bad')

    def test_incomplete_or_local_recovery_is_not_imported(self):
        invalid = []
        for change in [{'action': 'fresh_deploy'}, {'decision': 'accepted'},
                       {'node_ingress_ms': {'p50_ms': float('nan'), 'count': 61}},
                       {'measurement': {'duration_seconds': 20, 'missing_height_count': 0, 'duplicate_height_count': 0}},
                       {'measurement': {'duration_seconds': 60, 'missing_height_count': 1, 'duplicate_height_count': 0}}]:
            invalid.append({**self.record(), **change})
        for record in invalid:
            self.assertFalse(self.guard.remember_rejected_observation(record))
        self.assertFalse(self.guard.rejections.peers)

    def test_missing_mempool_rejects_even_with_good_latency(self):
        self.assertTrue(self.guard.remember_rejected_observation(self.record(150, 'missing')))
        entry = self.guard.rejections.value['peers']['1.1.1.1']
        self.assertEqual(next(iter(entry['results'].values()))['reason'], 'mempool_failed')

    def test_latency_only_skips_prior_receipt_failures(self):
        self.guard.config = replace(self.settings, require_mempool=False)
        self.assertFalse(self.guard.remember_rejected_observation(self.record(150, 'missing')))
        self.assertTrue(self.guard.remember_rejected_observation(self.record(170, 'stale')))
        entry = self.guard.rejections.value['peers']['1.1.1.1']
        self.assertEqual(next(iter(entry['results'].values()))['reason'], 'latency_failed')

    def test_later_success_does_not_remove_a_prior_rejection(self):
        self.guard.remember_rejected_observation(self.record())
        self.assertFalse(self.guard.remember_rejected_observation({**self.record(100), 'decision': 'accepted', 'action': 'keep_peer'}))
        self.assertIn('1.1.1.1', RejectedPeerStore(self.settings.rejected_peers_path).peers)

    def test_completed_window_with_unhealthy_mempool_is_not_retested(self):
        self.assertTrue(self.guard.remember_rejected_observation(self.record(150, 'unstable_blocks')))
        self.assertIn('1.1.1.1', self.guard.rejections.peers)

    def test_reconnected_rejected_peer_is_skipped_before_measurement(self):
        self.guard.remember_rejected_observation(self.record())
        good = PeerGuardFlowTest.context('2.2.2.2', 'new-peer')
        self.guard.wait_for_context = Mock(side_effect=[self.context, good])
        self.guard.context_is_current = Mock(return_value=True)
        self.guard.wait_for_measurement = Mock(return_value=[block(0, 100), block(60, 100)])
        self.guard.observation = Mock(return_value={'decision': 'accepted', 'action': 'keep_peer',
            'node_ingress_ms': {'mean_ms': 100, 'p50_ms': 100}})
        self.guard.switch_peer = Mock(return_value=(0, '1.1.1.1'))
        with patch('peer_guard.time.sleep'):
            self.assertEqual(self.guard._hourly_check(overall_deadline=time.monotonic()+5), 0)
        self.guard.switch_peer.assert_called_once_with(expected_ip='1.1.1.1')
        self.assertEqual(self.guard.wait_for_measurement.call_count, 1)
        self.assertEqual(self.guard.wait_for_measurement.call_args.args[0], good)

    def test_restart_imports_old_results_and_restores_exclusions(self):
        self.guard.journal.observations = [self.record()]
        self.guard._hourly_check = Mock(return_value=0)
        self.guard.hourly()
        with patch('peer_guard.NodeNetwork'):
            restarted = PeerGuard(self.settings)
        restarted.enforce_rejections()
        restarted.network.enforce_rejected_peers.assert_called_once_with(frozenset({'1.1.1.1'}))

    def test_decision_is_durable_before_firewall_failure(self):
        self.guard.mempool_health = Mock(return_value={'status': 'healthy'})
        self.guard.network.enforce_rejected_peers.side_effect = GuardError('firewall failed')
        with self.assertRaisesRegex(GuardError, 'firewall failed'):
            self.guard.observation('hourly', self.context, [block(i, 170, i+1) for i in range(61)])
        self.assertIn('1.1.1.1', RejectedPeerStore(self.settings.rejected_peers_path).peers)

    def test_full_stability_timeout_is_persisted(self):
        self.guard.context_is_current = Mock(return_value=True)
        self.guard.switch_peer = Mock()
        with patch('peer_guard.time.monotonic', side_effect=[0, 121]):
            self.assertIsNone(self.guard.wait_for_stability(self.context, 1000))
        self.assertIn('1.1.1.1', self.guard.rejections.peers)

    def test_overall_timeout_or_peer_change_does_not_blame_peer(self):
        self.guard.context_is_current = Mock(return_value=True)
        self.guard.switch_peer = Mock()
        with patch('peer_guard.time.monotonic', side_effect=[0, 21]):
            self.assertIsNone(self.guard.wait_for_stability(self.context, 20))
        self.assertFalse(self.guard.rejections.peers)
        self.guard.context_is_current.return_value = False
        with patch('peer_guard.time.monotonic', side_effect=[0, 121]):
            self.assertIsNone(self.guard.wait_for_stability(self.context, 1000))
        self.assertFalse(self.guard.rejections.peers)

    def test_enforce_command_only_restores_rules(self):
        with patch('peer_guard.GuardConfig.from_environment', return_value=self.settings), \
                patch('peer_guard.PeerGuard') as factory:
            factory.return_value.enforce_rejections.return_value = 0
            self.assertEqual(main(['enforce-rejections']), 0)
            factory.return_value.enforce_rejections.assert_called_once()
            factory.return_value.hourly.assert_not_called()


class PersistentRejectionNetworkTest(unittest.TestCase):
    def setUp(self):
        self.network = object.__new__(NodeNetwork)
        self.network.docker_prefix = ['docker']
        self.network.host_prefix = ['sudo', '-n']
        self.network.node_identity = Mock(return_value=('node1', 123))
        self.commands = []
        self.driver = 'bridge'
        def run(command, check=True):
            self.commands.append(command)
            if command[:2] == ['docker', 'inspect']:
                return subprocess.CompletedProcess(command, 0, json.dumps([{'NetworkSettings': {'Networks': {'hl': {'NetworkID': 'abcdef0123456789'}}}}]), '')
            if command[:3] == ['docker', 'network', 'inspect']:
                return subprocess.CompletedProcess(command, 0, json.dumps([{'Id': 'abcdef0123456789', 'Name': 'hyperliquid-mainnet_default', 'Driver': self.driver, 'Options': {}}]), '')
            return subprocess.CompletedProcess(command, 1 if '-C' in command else 0, '', '')
        self.network._run = Mock(side_effect=run)

    def test_block_rules_are_scoped_to_node_bridge_and_stream_port(self):
        self.network.enforce_rejected_peers({'1.1.1.1'})
        hook = [c for c in self.commands if '-I' in c][0]
        self.assertEqual(hook[hook.index('-i')+1], 'br-abcdef012345')
        self.assertEqual(hook[hook.index('--dport')+1], '4001')
        self.assertIn('DOCKER-USER', hook)
        self.assertFalse(any('4002' in c or 'OUTPUT' in c or '-F' in c or '-D' in c for c in self.commands))
        count = len(self.commands)
        self.network.enforce_rejected_peers({'1.1.1.1'})
        self.assertEqual(len(self.commands), count)

    def test_node_recreation_reapplies_without_clearing_host_rules(self):
        self.network.enforce_rejected_peers({'1.1.1.1'})
        self.commands.clear()
        self.network.node_identity.return_value = ('node2', 456)
        self.network.enforce_rejected_peers({'1.1.1.1'})
        self.assertTrue(any('-I' in c for c in self.commands))
        self.assertFalse(any('-F' in c or '-D' in c or '-X' in c for c in self.commands))

    def test_non_bridge_network_is_rejected_before_firewall_mutation(self):
        self.driver = 'host'
        with self.assertRaisesRegex(GuardError, 'refusing rejected-peer rules'):
            self.network.enforce_rejected_peers({'1.1.1.1'})
        self.assertFalse(any('iptables' in c for c in self.commands))


class BootstrapRejectionTest(unittest.TestCase):
    def logs(self, peer='1.1.1.1'):
        return '\n'.join([
            f'2026-11-04T02:00:00Z WARN >>> hl-node @@ connecting to peer: Ip({peer})',
            f'2026-11-04T02:00:05Z WARN >>> hl-node @@ could not read abci state from {peer}: early eof',
            f'2026-11-04T02:01:00Z WARN >>> hl-node @@ abci_stream from {peer} timed out: deadline elapsed',
            f'2026-11-04T02:02:00Z WARN >>> hl-node @@ connecting to peer: Ip({peer})',
            f'2026-11-04T02:03:00Z WARN >>> hl-node @@ abci_stream from {peer} timed out: deadline elapsed'])

    def test_only_completed_native_attempts_are_counted(self):
        result=failed_bootstrap_attempts(self.logs())
        self.assertEqual([r['duration_seconds'] for r in result['1.1.1.1']],[60,60])
        self.assertEqual(failed_bootstrap_attempts('\n'.join(self.logs().splitlines()[:2])),{})
        self.assertEqual(failed_bootstrap_attempts(self.logs().splitlines()[-1]),{})

    def test_successful_greeting_clears_bootstrap_failure_history(self):
        log=self.logs()+'\n2026-11-04T02:04:00Z WARN >>> hl-node @@ successfully received greeting from peer, send_abci=true Ip(1.1.1.1)'
        self.assertEqual(failed_bootstrap_attempts(log),{})

    def test_failed_attempts_do_not_cross_peer_boundaries(self):
        log=self.logs().replace('02:02:00Z WARN >>> hl-node @@ connecting to peer: Ip(1.1.1.1)',
            '02:02:00Z WARN >>> hl-node @@ connecting to peer: Ip(2.2.2.2)')
        self.assertEqual(len(failed_bootstrap_attempts(log)['1.1.1.1']),1)

    def test_repeated_bootstrap_failure_is_durable_without_a_block_session(self):
        with tempfile.TemporaryDirectory() as temporary:
            settings=replace(config(Path(temporary)),persist_rejections=True,
                rejected_peers_path=Path(temporary)/'rejected.json')
            with patch('peer_guard.NodeNetwork'):
                guard=PeerGuard(settings)
            guard.network.node_identity.return_value=('node',123)
            attempts=failed_bootstrap_attempts(self.logs())
            guard.network.bootstrap_failures.return_value=('node',{'1.1.1.1':attempts['1.1.1.1'][:1]})
            guard.remember_bootstrap_failures()
            self.assertFalse(guard.rejections.peers)
            guard.network.bootstrap_failures.return_value=('node',attempts)
            guard.remember_bootstrap_failures()
            saved=settings.rejected_peers_path.read_bytes()
            guard.remember_bootstrap_failures()
            self.assertEqual(settings.rejected_peers_path.read_bytes(),saved)
            self.assertIn('1.1.1.1',RejectedPeerStore(settings.rejected_peers_path).peers)
            guard.network.enforce_rejected_peers.assert_called_once()

    def test_old_container_failure_is_not_assigned_to_replacement(self):
        with tempfile.TemporaryDirectory() as temporary:
            with patch('peer_guard.NodeNetwork'):
                guard=PeerGuard(replace(config(Path(temporary)),persist_rejections=True))
            guard.network.node_identity.return_value=('replacement',456)
            guard.network.bootstrap_failures.return_value=('old',failed_bootstrap_attempts(self.logs()))
            guard.remember_bootstrap_failures()
            self.assertFalse(guard.rejections.peers)

    def test_wait_without_recorded_session_checks_bootstrap_failures(self):
        with tempfile.TemporaryDirectory() as temporary:
            with patch('peer_guard.NodeNetwork'):
                guard=PeerGuard(replace(config(Path(temporary)),persist_rejections=True))
            context=PeerGuardFlowTest.context('2.2.2.2','new')
            guard.current_context=Mock(side_effect=[None,context])
            guard.remember_bootstrap_failures=Mock()
            with patch('peer_guard.time.sleep'):
                self.assertEqual(guard.wait_for_context(time.monotonic()+5),context)
            guard.remember_bootstrap_failures.assert_called_once()


class TimestampAndFileTest(unittest.TestCase):
    def test_parse_nanoseconds(self) -> None:
        self.assertEqual(
            parse_utc_ns("1970-01-01T00:00:01.123456789Z"), 1_123_456_789
        )

    def test_reverse_lines_handles_chunks_and_no_final_newline(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "data"
            path.write_bytes(b"first\nsecond-longer\nthird")
            self.assertEqual(
                list(reverse_lines(path, chunk_size=5)),
                [b"third", b"second-longer", b"first"],
            )

    def test_recent_block_reader_stops_at_lower_bound(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            path = directory / "20260903"
            records = []
            for second in (1, 2, 3):
                timestamp = f"2026-09-03T00:00:0{second}.000000000"
                records.append(
                    json.dumps(
                        {
                            "height": second,
                            "block_time": timestamp,
                            "begin_block_wall_time": timestamp,
                        }
                    )
                )
            path.write_text("\n".join(records) + "\n", encoding="utf-8")
            values = load_blocks_since(
                directory, parse_utc_ns("2026-09-03T00:00:02.000000000")
            )
            self.assertEqual([item.height for item in values], [2, 3])

    def test_only_live_abci_greetings_are_parsed(self) -> None:
        initial = {
            "time": "2026-09-01T17:08:50.555370345Z",
            "log": "successfully received greeting from peer, send_abci=true Ip(1.2.3.4)\n",
        }
        live = {
            "time": "2026-09-01T17:10:57.329304572Z",
            "log": "successfully received greeting from peer, send_abci=false Ip(18.177.48.91)\n",
        }
        self.assertIsNone(parse_peer_event(initial, "abc"))
        event = parse_peer_event(live, "abc")
        self.assertIsNotNone(event)
        assert event is not None
        self.assertEqual(event.peer_ip, "18.177.48.91")

    def test_matcher_waits_for_complete_first_record_after_greeting(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            fast_dir = Path(temporary)
            path = fast_dir / "20260901"
            before = {
                "height": 10,
                "begin_block_wall_time": "2026-09-01T17:10:57.300000000",
            }
            after = {
                "height": 11,
                "begin_block_wall_time": "2026-09-01T17:10:57.400000000",
            }
            path.write_bytes((json.dumps(before) + "\n").encode() + b'{"height":11')
            event = PeerEvent(
                "event",
                "2026-09-01T17:10:57.329304572Z",
                parse_utc_ns("2026-09-01T17:10:57.329304572Z"),
                "18.177.48.91",
                "c",
            )
            matcher = FastBlockMatcher(fast_dir)
            self.assertIsNone(matcher.find(event))
            with path.open("ab") as handle:
                handle.write(
                    b',"begin_block_wall_time":"2026-09-01T17:10:57.400000000"}\n'
                )
            self.assertEqual(matcher.find(event), after)

    def test_recorder_scans_docker_log_and_appends_session(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            containers = root / "containers"
            fast = root / "fast"
            output = root / "sessions"
            container_id = "a" * 64
            container_dir = containers / container_id
            container_dir.mkdir(parents=True)
            fast.mkdir()
            docker_config = {
                "Config": {
                    "Labels": {
                        "com.docker.compose.project": "hyperliquid-mainnet",
                        "com.docker.compose.service": "node",
                    }
                }
            }
            (container_dir / "config.v2.json").write_text(
                json.dumps(docker_config), encoding="utf-8"
            )
            docker_record = {
                "time": "2026-09-01T17:10:57.329304572Z",
                "stream": "stdout",
                "log": "successfully received greeting from peer, send_abci=false Ip(18.177.48.91)\n",
            }
            log_path = container_dir / f"{container_id}-json.log"
            log_path.write_text(json.dumps(docker_record) + "\n", encoding="utf-8")
            first_block = {
                "height": 1131850001,
                "begin_block_wall_time": "2026-09-01T17:10:57.900000000",
            }
            (fast / "20260901").write_text(
                json.dumps(first_block) + "\n", encoding="utf-8"
            )

            recorder = PeerSessionRecorder(
                DockerLogScanner(containers, "hyperliquid-mainnet", "node"),
                FastBlockMatcher(fast),
                PeerSessionJournal(output, os.getuid(), os.getgid()),
            )
            written = recorder.poll()
            self.assertEqual(len(written), 1)
            self.assertEqual(written[0]["peer_ip"], "18.177.48.91")
            self.assertEqual(written[0]["first_height"], 1131850001)
            self.assertEqual(len(recorder.poll()), 0)
            self.assertEqual(len((output / "20260901").read_text().splitlines()), 1)


class StatisticsTest(unittest.TestCase):
    def test_exact_window_and_distribution(self) -> None:
        values = [block(second, latency, second) for second, latency in ((0, 100), (30, 200), (60, 300))]
        window = exact_trailing_window(values, 60)
        self.assertIsNotNone(window)
        assert window is not None
        result = summarize(window, (165, 400))
        self.assertEqual(result["count"], 3)
        self.assertEqual(result["mean_ms"], 200)
        self.assertEqual(result["p50_ms"], 200)
        self.assertEqual(result["p95_ms"], 290)
        self.assertEqual(result["min_ms"], 100)
        self.assertEqual(result["max_ms"], 300)
        self.assertEqual(result["over_165ms_count"], 2)
        self.assertEqual(max_gap_seconds(window), 30)

    def test_window_requires_full_duration(self) -> None:
        self.assertIsNone(exact_trailing_window([block(1, 100), block(59, 100)], 60))


class DistributionWindowsTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.guard = object.__new__(PeerGuard)
        self.guard.config = config(Path(temporary.name))
        self.guard.fast_block_dir = self.guard.config.data_dir / "node_fast_block_times"
        self.guard.journal = SummaryJournal(self.guard.config.summary_dir, self.guard.config)

    def test_apply_seconds_are_converted_without_dropping_ingress_samples(self) -> None:
        base = {
            "height": 1,
            "block_time": "2026-09-03T00:00:00.000000000",
            "begin_block_wall_time": "2026-09-03T00:00:00.150000123",
        }
        value = FastBlock.from_record({**base, "apply_duration": 0.012345678})
        self.assertEqual(value.apply_ns, 12_345_678)
        self.assertEqual(value.ingress_ns, 150_000_123)
        self.assertIsNone(FastBlock.from_record(base).apply_ns)
        for invalid in (None, "bad", -1, float("nan"), float("inf")):
            with self.subTest(invalid=invalid):
                value = FastBlock.from_record({**base, "apply_duration": invalid})
                self.assertIsNone(value.apply_ns)
                self.assertEqual(value.ingress_ns, 150_000_123)

    def test_missing_apply_and_empty_windows_are_explicit(self) -> None:
        values = [replace(block(0, 100, 1), apply_ns=10_000_000), block(1, 200, 3)]
        result = summarize_window(values, values[0].begin_ns, values[-1].begin_ns,
                                  start_inclusive=True)
        self.assertEqual(result["node_ingress_ms"]["count"], 2)
        self.assertEqual(result["apply_time_ms"]["count"], 1)
        self.assertEqual(result["apply_time_ms"]["missing_count"], 1)
        self.assertEqual(result["apply_time_ms"]["mean_ms"], 10)
        self.assertEqual(result["measurement"]["missing_height_count"], 1)
        empty = summarize_window([], 0, 1, start_inclusive=False)
        self.assertEqual(empty["node_ingress_ms"]["count"], 0)
        self.assertIsNone(empty["node_ingress_ms"]["p50_ms"])
        self.assertIsNone(empty["apply_time_ms"]["mean_ms"])

    def test_full_interval_keeps_other_sessions_and_spikes_but_only_recent_decides(self) -> None:
        for old_ms, recent_ms, action in ((400, 100, "keep_peer"), (100, 400, "switch_peer")):
            with self.subTest(action=action):
                self.guard.journal.observations.clear()
                for path in self.guard.fast_block_dir.glob("*"):
                    path.unlink()
                values = [replace(
                    block(second, old_ms if second < -60 else recent_ms, second + 902),
                    apply_ns=1_000_000_000 if second == -450 else 10_000_000,
                ) for second in range(-901, 2)]
                write_blocks(self.guard.fast_block_dir, values)
                legacy = self.guard.journal.append({
                    "evaluated_at": timestamp(values[1].begin_ns + 123),
                    "measurement": {"finished_at": timestamp(values[1].begin_ns)},
                })
                context = PeerGuardFlowTest.context("1.1.1.1", "new-session")
                context = replace(context, session=replace(
                    context.session, first_begin_ns=block(-70, 0).begin_ns, first_height=832,
                ))
                recent = load_blocks_since(self.guard.fast_block_dir,
                                           block(-60, 0).begin_ns, block(0, 0).begin_ns)
                record = self.guard.observation("hourly", context, recent)
                interval = record["check_interval"]
                self.assertEqual(record["action"], action)
                self.assertEqual(record["recent_window"]["node_ingress_ms"]["count"], 61)
                self.assertEqual(record["node_ingress_ms"]["p50_ms"], recent_ms)
                self.assertEqual(interval["node_ingress_ms"]["count"], 900)
                self.assertEqual(interval["node_ingress_ms"]["p50_ms"], old_ms)
                self.assertAlmostEqual(interval["node_ingress_ms"]["mean_ms"],
                                       (839 * old_ms + 61 * recent_ms) / 900)
                self.assertEqual(interval["apply_time_ms"]["count"], 900)
                self.assertEqual(interval["apply_time_ms"]["max_ms"], 1000)
                self.assertEqual(record["apply_time_ms"]["max_ms"], 10)
                self.assertEqual(interval["window"]["duration_seconds"], 900)
                self.assertEqual(interval["boundary_source"], "legacy_measurement")
                self.assertEqual(record["measurement"], record["recent_window"]["measurement"])
                saved = json.loads(self.guard.journal.json_path.read_text())
                self.assertEqual(saved["observations"][0], legacy)

    def test_restart_resumes_exact_nanosecond_boundary_even_after_a_delayed_check(self) -> None:
        values = []
        for second in range(-900, 1001):
            value = block(second, 100, second + 901)
            begin_ns = value.begin_ns + 123
            values.append(replace(value, begin_ns=begin_ns,
                                  begin_block_wall_time=timestamp(begin_ns), apply_ns=20_000_000))
        write_blocks(self.guard.fast_block_dir, values)
        first = self.guard.distribution_windows(values[840:901])
        self.guard.journal.append(first)
        self.assertEqual(first["check_interval"]["node_ingress_ms"]["count"], 900)
        self.assertEqual(first["check_interval"]["boundary_source"], "bootstrap_15m")
        self.guard.journal = SummaryJournal(self.guard.config.summary_dir, self.guard.config)
        second = self.guard.distribution_windows(values[-61:])
        interval = second["check_interval"]
        self.assertEqual(interval["window"]["start_ns"], values[900].begin_ns)
        self.assertEqual(interval["window"]["duration_seconds"], 1000)
        self.assertEqual(interval["node_ingress_ms"]["count"], 1000)
        self.assertEqual(interval["measurement"]["first_height"], values[901].height)
        self.assertEqual(interval["measurement"]["last_height"], values[-1].height)
        self.assertEqual(interval["previous_sequence"], 1)

    def test_interval_reads_both_utc_dates_and_keeps_gap_samples(self) -> None:
        values = [replace(block(second, second + 500, second + 500), apply_ns=30_000_000)
                  for second in (-181, -180, -100, -50, 60, 61)]
        write_blocks(self.guard.fast_block_dir, values)
        self.guard.journal.append({"measurement": {"finished_at": timestamp(values[1].begin_ns)}})
        result = self.guard.distribution_windows([values[-2]])["check_interval"]
        self.assertEqual(sorted(p.name for p in self.guard.fast_block_dir.iterdir()),
                         ["20260902", "20260903"])
        self.assertEqual(result["node_ingress_ms"]["count"], 3)
        self.assertEqual(result["node_ingress_ms"]["max_ms"], 560)
        self.assertEqual(result["measurement"]["max_sample_gap_seconds"], 110)
        self.assertEqual(result["apply_time_ms"]["count"], 3)

    def test_stopped_output_does_not_advance_past_a_late_appended_block(self) -> None:
        first = block(0, 100)
        write_blocks(self.guard.fast_block_dir, [first])
        self.guard.journal.append(self.guard.distribution_windows([first]))
        stopped = self.guard.distribution_windows([], end_ns=block(60, 0).begin_ns)
        self.assertEqual(stopped["recent_window"]["node_ingress_ms"]["count"], 0)
        self.assertEqual(stopped["check_interval"]["node_ingress_ms"]["count"], 0)
        self.assertEqual(stopped["check_interval"]["data_cutoff_ns"], first.begin_ns)
        self.guard.journal.append(stopped)
        delayed, latest = block(30, 500, 2), block(120, 100, 3)
        write_blocks(self.guard.fast_block_dir, [delayed, latest])
        resumed = self.guard.distribution_windows([latest])["check_interval"]
        self.assertEqual(resumed["window"]["start_ns"], first.begin_ns)
        self.assertEqual(resumed["node_ingress_ms"]["count"], 2)
        self.assertEqual(resumed["node_ingress_ms"]["max_ms"], 500)

    def test_latest_minute_reads_a_bounded_tail_and_excludes_older_boundary_sample(self) -> None:
        values = [block(-61, 10_000, 1)] + [block(s, 100, s + 62) for s in range(-59, 1)]
        write_blocks(self.guard.fast_block_dir, [block(-86_400, 50, 0)] + values)
        context = PeerGuardFlowTest.context("1.1.1.1", "old-session")
        context = replace(context, session=replace(context.session,
                          first_begin_ns=block(-86_400, 0).begin_ns))
        self.guard.context_is_current = Mock(return_value=True)
        with patch("peer_guard.time.time_ns", return_value=values[-1].begin_ns), patch(
            "peer_guard.load_blocks_since", wraps=load_blocks_since
        ) as reader, patch("peer_guard.time.sleep", side_effect=AssertionError("should not wait")):
            result = self.guard.wait_for_measurement(context, time.monotonic() + 5)
        self.assertEqual([b.height for b in result], [b.height for b in values[1:]])
        self.assertEqual(reader.call_count, 1)
        self.assertEqual(reader.call_args.args[1], values[-1].begin_ns - 80_000_000_000)
        self.assertEqual(reader.call_args.args[2], values[-1].begin_ns)
        self.assertEqual(summarize(result, ())["max_ms"], 100)

    def test_stale_minute_is_never_accepted(self) -> None:
        values = [block(second, 100, second + 1) for second in range(61)]
        write_blocks(self.guard.fast_block_dir, values)
        self.guard.context_is_current = Mock(return_value=True)
        elapsed = [0.0]
        def sleep(seconds):
            elapsed[0] += seconds
        with patch("peer_guard.time.time_ns", return_value=block(90, 0).begin_ns), patch(
            "peer_guard.time.monotonic", side_effect=lambda: elapsed[0]
        ), patch("peer_guard.time.sleep", side_effect=sleep), patch("peer_guard.log"):
            with self.assertRaisesRegex(GuardError, "did not produce a continuous"):
                self.guard.wait_for_measurement(PeerGuardFlowTest.context("1.1.1.1", "stale"), 1)


class PeerGuardFlowTest(unittest.TestCase):
    @staticmethod
    def context(peer_ip: str, event_id: str) -> PeerContext:
        session = PeerSession(
            event_id=event_id,
            peer_ip=peer_ip,
            connected_at="2026-09-03T00:00:00Z",
            connected_at_ns=parse_utc_ns("2026-09-03T00:00:00Z"),
            first_height=1,
            first_begin_block_wall_time="2026-09-03T00:00:00Z",
            first_begin_ns=parse_utc_ns("2026-09-03T00:00:00Z"),
            container_id="container",
        )
        return PeerContext(peer_ip, "container", 123, session)

    def test_five_minute_window_waits_and_absorbs_a_bad_final_minute(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = replace(config(Path(temporary)), measurement_seconds=300,
                                   poll_seconds=0.0001)
            guard.journal = SummaryJournal(Path(temporary) / "summary", guard.config)
            guard.context_is_current = Mock(return_value=True)
            guard.fresh = Mock(return_value=True)
            values = [block(second, 300 if second >= 240 else 100, second + 1)
                      for second in range(301)]
            guard.blocks_since = Mock(side_effect=[values[:61], values])
            context = self.context("1.1.1.1", "five-minutes")
            window = guard.wait_for_measurement(context, time.monotonic() + 10)
            self.assertEqual(guard.blocks_since.call_count, 2)
            self.assertEqual(window, values)
            self.assertEqual(summarize(exact_trailing_window(values, 60), ())["p50_ms"], 300)
            result = guard.observation("hourly", context, window)
            self.assertEqual(result["measurement"]["duration_seconds"], 300)
            self.assertEqual(result["node_ingress_ms"]["p50_ms"], 100)
            self.assertEqual(result["action"], "keep_peer")

    def test_five_minute_mean_selection_budgets_settling_and_measurement(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = replace(config(Path(temporary)), measurement_seconds=300,
                                   accept_mean_ms=165, poll_seconds=60)
            guard.context_is_current = Mock(return_value=True)
            guard.fresh = Mock(return_value=True)
            values = [block(second, 160, second + 1) for second in range(601)]
            context = self.context("1.1.1.1", "five-minute-mean")
            context = replace(context, session=replace(
                context.session, first_begin_ns=values[0].begin_ns
            ))
            elapsed = [0.0]
            def sleep(seconds):
                elapsed[0] += seconds
            guard.blocks_since = lambda _context, lower: [
                value for value in values[:int(elapsed[0]) + 1] if value.begin_ns >= lower
            ]
            with patch("peer_guard.time.monotonic", side_effect=lambda: elapsed[0]), patch(
                "peer_guard.time.sleep", side_effect=sleep
            ), patch("peer_guard.log"):
                window = guard.wait_for_measurement(context, 1000)
            self.assertEqual(elapsed[0], 600)
            self.assertEqual(window, values[300:])

    def test_manual_switch_checks_new_session_even_when_same_ip_reconnects(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            deploy_lock = root / "deploy.lock"
            guard = object.__new__(PeerGuard)
            guard.config = replace(config(root), poll_seconds=0.0001)
            old = self.context("1.1.1.1", "old")
            disconnected_at = old.session.connected_at_ns + 1_000_000_000
            new = replace(old, session=replace(
                old.session, event_id="new", connected_at_ns=disconnected_at + 1
            ))
            guard.network = Mock()
            guard.network.node_identity.return_value = ("container", 123)
            guard.network.peer_ip.return_value = old.peer_ip
            guard.network.close_peer.return_value = True
            # The recorder initially still exposes the old session at the same IP.
            guard.current_context = Mock(side_effect=[old, new, new])
            guard.wait_for_measurement = Mock(return_value=[block(0, 100), block(60, 100)])
            guard.wait_for_warmup = Mock(side_effect=AssertionError("unexpected warm-up"))
            guard.journal = SummaryJournal(guard.config.summary_dir, guard.config)
            guard.journal.append = Mock(wraps=guard.journal.append)

            with patch("peer_guard.DEPLOY_LOCK_PATH", deploy_lock), patch(
                "peer_guard.time.time_ns", return_value=disconnected_at
            ):
                self.assertEqual(guard.hourly(force_switch=True), 0)

            guard.network.close_peer.assert_called_once_with(old.peer_ip)
            self.assertEqual(guard.wait_for_measurement.call_args.args[0], new)
            guard.wait_for_warmup.assert_not_called()
            record = guard.journal.append.call_args.args[0]
            self.assertEqual(record["trigger"], "manual_switch")
            self.assertEqual(record["session_event_id"], "new")
            self.assertEqual(record["action"], "keep_peer")
            # A later policy-driven fresh deploy must be able to acquire this lock.
            with deploy_lock.open("w") as handle:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_manual_switch_refuses_to_disconnect_during_deployment(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            deploy_lock = Path(temporary) / "deploy.lock"
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            guard.network = Mock()
            with deploy_lock.open("w") as handle, patch("peer_guard.DEPLOY_LOCK_PATH", deploy_lock):
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaisesRegex(GuardError, "deployment is active"):
                    guard.switch_peer()
            guard.network.node_identity.assert_not_called()
            guard.network.close_peer.assert_not_called()

    def test_manual_switch_without_connected_peer_waits_for_new_session(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            guard.network = Mock()
            guard.network.node_identity.return_value = ("container", 123)
            guard.network.peer_ip.return_value = None
            with patch("peer_guard.DEPLOY_LOCK_PATH", Path(temporary) / "deploy.lock"), patch(
                "peer_guard.time.time_ns", return_value=123456789
            ):
                self.assertEqual(guard.switch_peer(), (123456789, None))
            guard.network.close_peer.assert_not_called()

    def test_manual_switch_reports_busy_guard_as_failure(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            settings = config(Path(temporary))
            with settings.lock_path.open("w") as handle, patch(
                "peer_guard.GuardConfig.from_environment", return_value=settings
            ), patch("peer_guard.PeerGuard") as guard:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.assertEqual(main(["hourly", "--switch"]), 1)
                guard.assert_not_called()

    def test_manual_switch_rejects_incompatible_arguments(self) -> None:
        cases = [
            ["hourly", "--initial", "--switch"],
            ["status", "--switch"], ["record", "--switch"],
            ["hourly", "--different-ip"], ["hourly", "--p50-below", "160"],
            ["hourly", "--mean-below", "165"], ["hourly", "--switch-only"],
            ["hourly", "--switch", "--p50-below", "160", "--mean-below", "165"],
        ] + [["hourly", "--switch", option, value]
             for option in ("--p50-below", "--mean-below")
             for value in ("nan", "inf", "0", "-1")]
        for args in cases:
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()), patch(
                "peer_guard.PeerGuard"
            ) as guard:
                with self.assertRaises(SystemExit):
                    main(args)
                guard.assert_not_called()

    def test_initial_mean_selection_keeps_p50_gate_and_switches_without_redeploy(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guard = object.__new__(PeerGuard)
            guard.config = replace(config(root), accept_mean_ms=165, switch_only=True,
                                   poll_seconds=0.0001)
            contexts = [self.context(f"1.1.1.{i}", str(i)) for i in range(1, 6)]
            guard.switch_peer = Mock(return_value=(1, "2.2.2.2"))
            guard.wait_for_context = Mock(side_effect=contexts)
            guard.context_is_current = Mock(return_value=True)
            guard.wait_for_measurement = Mock(side_effect=[
                # Low median alone cannot hide a spike in the initial selection.
                [block(0, 150), block(30, 150), block(60, 300)],
                [block(0, 150), block(30, 150), block(60, 195)],  # mean == 165
                [block(0, 100), block(30, 170), block(60, 170)],  # low mean, P50 fails
                [block(0, 31_000), block(60, 31_000)],
                [block(0, 150), block(30, 150), block(60, 194.997)],
            ])
            guard.wait_for_warmup = Mock(side_effect=AssertionError("unexpected warm-up"))
            guard.run_fresh_deploy = Mock(side_effect=AssertionError("unexpected deployment"))
            guard.journal = SummaryJournal(root / "summary", guard.config)
            self.assertEqual(guard.hourly(force_switch=True), 0)
            records = guard.journal.observations
            self.assertEqual([r["decision"] for r in records], ["rejected"] * 4 + ["accepted"])
            self.assertEqual([r["action"] for r in records], ["switch_peer"] * 4 + ["keep_peer"])
            self.assertEqual(guard.switch_peer.call_count, 5)
            for r in records:
                self.assertEqual(r["thresholds"]["accept_mean_ms"], 165)
                self.assertEqual(r["thresholds"]["accept_mean_comparison"], "<")
                self.assertEqual(r["thresholds"]["accept_p50_ms"], 165)
                self.assertFalse(r["thresholds"]["fresh_deploy_enabled"])
            saved = json.loads(guard.journal.json_path.read_text())
            self.assertEqual(saved["policy"]["accept_mean_ms"], 165)

    def test_mean_gate_is_manual_only_and_future_p50_check_accepts_mean_spikes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            settings = config(Path(temporary))
            with patch("peer_guard.GuardConfig.from_environment", return_value=settings), patch(
                "peer_guard.PeerGuard"
            ) as factory:
                factory.return_value.hourly.return_value = 0
                self.assertEqual(main(["hourly", "--switch", "--mean-below", "165", "--switch-only"]), 0)
                used = factory.call_args.args[0]
                self.assertEqual(used.accept_mean_ms, 165)
                self.assertTrue(used.switch_only)
                self.assertEqual(main(["hourly"]), 0)
                future = factory.call_args.args[0]
                self.assertIsNone(future.accept_mean_ms)
                self.assertFalse(future.switch_only)
            guard = object.__new__(PeerGuard)
            guard.config = future
            guard.journal = SummaryJournal(Path(temporary) / "summary", future)
            record = guard.observation("hourly", self.context("1.1.1.1", "future"),
                                       [block(0, 150), block(30, 150), block(60, 300)])
            self.assertEqual(record["node_ingress_ms"]["mean_ms"], 200)
            self.assertEqual(record["decision"], "accepted")
            self.assertNotIn("accept_mean_ms", record["thresholds"])

    def test_only_initial_mean_selection_waits_for_full_window_after_settling(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = self.context("1.1.1.1", "new")
            blocks = [block(second, 31_000 if second < 60 else 160, second + 1)
                      for second in range(121)]
            context = replace(context, session=replace(
                context.session, first_begin_ns=blocks[0].begin_ns
            ))
            for mean_target in (165, None):
                with self.subTest(mean_target=mean_target):
                    guard = object.__new__(PeerGuard)
                    guard.config = replace(config(Path(temporary)), accept_mean_ms=mean_target,
                                           poll_seconds=0.0001)
                    guard.fast_block_dir = Path(temporary)
                    guard.context_is_current = Mock(return_value=True)
                    guard.fresh = Mock(return_value=True)
                    available = [blocks[:91], blocks]
                    def read_blocks(_directory, lower_ns, upper_ns):
                        return [b for b in available.pop(0) if lower_ns <= b.begin_ns <= upper_ns]
                    with patch("peer_guard.load_blocks_since", side_effect=read_blocks) as reader, patch(
                        "peer_guard.time.time_ns", side_effect=lambda: available[0][-1].begin_ns
                    ):
                        window = guard.wait_for_measurement(context, time.monotonic() + 10)
                    if mean_target is not None:
                        # Ninety seconds after connection is too soon: wait for
                        # all sixty seconds after settling, including every sample.
                        self.assertEqual(reader.call_count, 2)
                        self.assertEqual(window, blocks[60:121])
                        self.assertEqual(summarize(window, ())["mean_ms"], 160)
                    else:
                        self.assertEqual(reader.call_count, 1)
                        self.assertEqual(window, blocks[30:91])
                        self.assertGreater(summarize(window, ())["mean_ms"], 165)

    def test_selection_skips_starting_ip_and_rejects_p50_equal_to_target(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = replace(
                config(Path(temporary)), accept_p50_ms=160,
                accept_p50_strict=True, poll_seconds=0.0001,
            )
            starting = self.context("1.1.1.1", "reconnected")
            slow = self.context("2.2.2.2", "equal-to-target")
            fast = self.context("3.3.3.3", "below-target")
            guard.switch_peer = Mock(side_effect=[
                (10, starting.peer_ip), (20, starting.peer_ip),
                (30, slow.peer_ip), (40, starting.peer_ip),
            ])
            guard.wait_for_context = Mock(side_effect=[starting, slow, starting, fast])
            guard.context_is_current = Mock(return_value=True)
            guard.wait_for_measurement = Mock(side_effect=[
                [block(0, 160), block(60, 160)],
                [block(0, 159.999), block(60, 159.999)],
            ])
            guard.wait_for_warmup = Mock(side_effect=AssertionError("unexpected warm-up"))
            guard.journal = SummaryJournal(guard.config.summary_dir, guard.config)
            guard.journal.append = Mock(wraps=guard.journal.append)

            self.assertEqual(guard.hourly(force_switch=True, require_different_ip=True), 0)
            self.assertEqual(guard.switch_peer.call_count, 4)
            self.assertEqual(
                [call.args[1] for call in guard.wait_for_context.call_args_list],
                [10, 20, 30, 40],
            )
            self.assertEqual(
                [call.args[0] for call in guard.wait_for_measurement.call_args_list],
                [slow, fast],
            )
            records = [call.args[0] for call in guard.journal.append.call_args_list]
            self.assertEqual([record["decision"] for record in records], ["rejected", "accepted"])
            for record in records:
                self.assertEqual(record["selection"], {"excluded_peer_ip": starting.peer_ip})
                self.assertEqual(record["thresholds"]["accept_p50_ms"], 160)
                self.assertEqual(record["thresholds"]["accept_p50_comparison"], "<")
            guard.wait_for_warmup.assert_not_called()

    def test_selection_keeps_excluded_ip_and_target_after_fresh_deploy(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = replace(
                config(Path(temporary)), accept_p50_ms=160,
                accept_p50_strict=True, poll_seconds=0.0001,
            )
            starting = self.context("1.1.1.1", "reconnected-after-deploy")
            slow = self.context("2.2.2.2", "stale")
            fast = self.context("3.3.3.3", "fast")
            guard.switch_peer = Mock(side_effect=[(10, starting.peer_ip), (20, starting.peer_ip)])
            guard.wait_for_context = Mock(side_effect=[slow, starting, fast])
            guard.context_is_current = Mock(return_value=True)
            guard.wait_for_measurement = Mock(side_effect=[
                [block(0, 31_000), block(60, 31_000)],
                [block(0, 159), block(60, 159)],
            ])
            guard.wait_for_warmup = Mock(return_value=True)
            guard.run_fresh_deploy = Mock()
            guard.journal = SummaryJournal(guard.config.summary_dir, guard.config)
            guard.journal.append = Mock(wraps=guard.journal.append)

            self.assertEqual(guard.hourly(force_switch=True, require_different_ip=True), 0)
            guard.run_fresh_deploy.assert_called_once()
            self.assertEqual(guard.wait_for_warmup.call_args.args[0], fast)
            records = [call.args[0] for call in guard.journal.append.call_args_list]
            self.assertEqual(records[0]["action"], "fresh_deploy")
            self.assertEqual(records[1]["trigger"], "fresh_redeploy")
            self.assertEqual(records[1]["selection"]["excluded_peer_ip"], starting.peer_ip)
            self.assertEqual(records[1]["thresholds"]["accept_p50_ms"], 160)
            self.assertEqual(records[1]["decision"], "accepted")

    def test_different_ip_requires_a_known_starting_peer(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            guard.switch_peer = Mock(return_value=(10, None))
            guard.wait_for_context = Mock()
            with self.assertRaisesRegex(GuardError, "no starting peer IP"):
                guard.hourly(force_switch=True, require_different_ip=True)
            guard.wait_for_context.assert_not_called()

    def test_manual_selection_does_not_close_an_unexpected_peer(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            guard.network = Mock()
            guard.network.node_identity.return_value = ("container", 123)
            guard.network.peer_ip.return_value = "2.2.2.2"
            with patch("peer_guard.DEPLOY_LOCK_PATH", Path(temporary) / "deploy.lock"):
                self.assertEqual(guard.switch_peer(expected_ip="1.1.1.1"), (0, "2.2.2.2"))
            guard.network.close_peer.assert_not_called()

    def test_target_override_only_applies_to_current_manual_run(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            settings = config(Path(temporary))
            with patch("peer_guard.GuardConfig.from_environment", return_value=settings), patch(
                "peer_guard.PeerGuard"
            ) as factory:
                factory.return_value.hourly.return_value = 0
                self.assertEqual(main(["hourly", "--switch", "--different-ip", "--p50-below", "160"]), 0)
                used = factory.call_args.args[0]
                self.assertEqual(used.accept_p50_ms, 160)
                self.assertTrue(used.accept_p50_strict)
                factory.return_value.hourly.assert_called_with(
                    initial=False, force_switch=True, require_different_ip=True
                )
                self.assertEqual(main(["hourly"]), 0)
                used = factory.call_args.args[0]
                self.assertEqual(used.accept_p50_ms, 165)
                self.assertFalse(used.accept_p50_strict)

    def test_replacement_peer_is_checked_without_another_warmup(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guard = object.__new__(PeerGuard)
            guard.config = config(root)
            contexts = iter(
                (
                    self.context("1.1.1.1", "first"),
                    self.context("2.2.2.2", "second"),
                )
            )
            guard.wait_for_context = lambda _deadline, _minimum=0: next(contexts)
            warmups = []
            guard.wait_for_warmup = lambda peer_context, _deadline: (
                warmups.append(peer_context.peer_ip) or True
            )
            guard.wait_for_measurement = lambda _context, _deadline: [
                block(0, 100),
                block(60, 100),
            ]
            guard.context_is_current = lambda _context: True

            observations = []

            def observe(trigger, peer_context, _blocks):
                observations.append((trigger, peer_context.peer_ip))
                decision = "rejected" if peer_context.peer_ip == "1.1.1.1" else "accepted"
                latency_ms = 200 if decision == "rejected" else 100
                action = "switch_peer" if decision == "rejected" else "keep_peer"
                return {
                    "decision": decision,
                    "action": action,
                    "node_ingress_ms": {
                        "p50_ms": latency_ms,
                        "mean_ms": latency_ms,
                    },
                }

            guard.observation = observe

            class FakeNetwork:
                def __init__(self) -> None:
                    self.closed = []

                def close_peer(self, peer_ip: str) -> bool:
                    self.closed.append(peer_ip)
                    return True

            guard.network = FakeNetwork()
            guard.journal = type(
                "FakeJournal", (), {"latest_observation": lambda _self: None}
            )()
            guard.config = GuardConfig(**{**guard.config.__dict__, "poll_seconds": 0.0001})

            self.assertEqual(guard.hourly(initial=True), 0)
            self.assertEqual(guard.network.closed, ["1.1.1.1"])
            self.assertEqual(warmups, ["1.1.1.1"])
            self.assertEqual(
                observations,
                [("deployment_initial", "1.1.1.1"), ("deployment_initial", "2.2.2.2")],
            )

    def test_observation_uses_p50_instead_of_mean(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))

            guard.journal = SummaryJournal(guard.config.summary_dir, guard.config)
            result = guard.observation(
                "hourly",
                self.context("1.1.1.1", "event"),
                [block(index, latency) for index, latency in enumerate((100, 100, 100, 400))],
            )
            self.assertEqual(result["node_ingress_ms"]["p50_ms"], 100)
            self.assertEqual(result["node_ingress_ms"]["mean_ms"], 175)
            self.assertEqual(result["decision"], "accepted")
            self.assertEqual(result["action"], "keep_peer")
            self.assertEqual(
                result["thresholds"],
                {"accept_p50_ms": 165, "fresh_deploy_p50_ms": 30_000},
            )

    def test_observation_requests_fresh_deploy_when_p50_exceeds_thirty_seconds(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            guard.journal = SummaryJournal(guard.config.summary_dir, guard.config)
            result = guard.observation(
                "hourly",
                self.context("1.1.1.1", "event"),
                [block(0, 31_000), block(60, 31_000)],
            )
            self.assertEqual(result["decision"], "rejected")
            self.assertEqual(result["action"], "fresh_deploy")

    def test_root_peer_is_measured_but_never_switched_or_redeployed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guard = object.__new__(PeerGuard)
            guard.config = replace(
                config(root), root_peer_ips=frozenset({"1.1.1.1"})
            )
            guard.journal = SummaryJournal(root / "summary", guard.config)
            current = self.context("1.1.1.1", "root-peer")
            guard.wait_for_context = Mock(return_value=current)
            guard.wait_for_measurement = Mock(
                return_value=[block(0, 31_000), block(60, 31_000)]
            )
            guard.wait_for_warmup = Mock(
                side_effect=AssertionError("unexpected warm-up")
            )
            guard.context_is_current = Mock(return_value=True)
            guard.network = Mock()
            guard.run_fresh_deploy = Mock(
                side_effect=AssertionError("unexpected deployment")
            )

            self.assertEqual(guard.hourly(), 0)

            guard.network.close_peer.assert_not_called()
            guard.run_fresh_deploy.assert_not_called()
            record = guard.journal.observations[-1]
            self.assertEqual(record["decision"], "rejected")
            self.assertEqual(record["action"], "keep_peer")
            self.assertEqual(record["node_ingress_ms"]["p50_ms"], 31_000)
            self.assertEqual(
                record["peer_policy"],
                {
                    "is_root_peer": True,
                    "require_mempool": True,
                    "mode": "measure_and_keep",
                    "latency_decision": "rejected",
                    "latency_action": "fresh_deploy",
                    "action_overridden": True,
                },
            )
            saved = json.loads(guard.journal.json_path.read_text())
            self.assertEqual(saved["policy"]["root_peer_ips"], ["1.1.1.1"])
            self.assertEqual(saved["policy"]["root_peer_mode"], "measure_and_keep")
            self.assertEqual(saved["accepted_count"], 0)
            self.assertEqual(saved["rejected_count"], 1)
            self.assertEqual(saved["peer_switch_count"], 0)
            self.assertEqual(saved["fresh_deploy_count"], 0)

    def test_twelve_minute_consensus_lag_deploys_root_without_fresh_blocks(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_dir = root / "hyperliquid_data"
            state_dir.mkdir()
            state_path = state_dir / "visor_abci_state.json"
            state_path.write_text(json.dumps({
                "height": 1234,
                "consensus_time": "2026-09-23T00:00:00.000000000",
            }), encoding="utf-8")
            guard = object.__new__(PeerGuard)
            guard.config = replace(
                config(root), root_peer_ips=frozenset({"1.1.1.1"})
            )
            guard.journal = SummaryJournal(root / "summary", guard.config)
            guard.network = Mock()
            guard.network.node_identity.return_value = ("container", 123)
            guard.network.peer_ip.return_value = "1.1.1.1"
            guard.wait_for_context = Mock(side_effect=AssertionError("no peer wait expected"))
            guard.run_fresh_deploy = Mock()
            fixed_now = parse_utc_ns("2026-09-23T00:12:00.000000000")
            with patch("peer_guard.time.time_ns", return_value=fixed_now):
                self.assertEqual(guard.hourly(), 0)

            guard.wait_for_context.assert_not_called()
            guard.run_fresh_deploy.assert_called_once()
            record = guard.journal.observations[-1]
            self.assertEqual(record["action"], "fresh_deploy")
            self.assertEqual(record["trigger"], "consensus_lag")
            self.assertEqual(record["consensus_lag"]["lag_seconds"], 720)
            self.assertTrue(record["peer_policy"]["is_root_peer"])
            self.assertIn("deployment_completed_at", record)

    def test_lag_is_checked_while_waiting_for_a_continuous_window(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_dir = root / "hyperliquid_data"
            state_dir.mkdir()
            (state_dir / "visor_abci_state.json").write_text(json.dumps({
                "height": 1234,
                "consensus_time": "2026-09-23T00:00:00.000000000",
            }), encoding="utf-8")
            guard = object.__new__(PeerGuard)
            guard.config = config(root)
            current = self.context("1.1.1.1", "event")
            guard.context_is_current = Mock(return_value=True)
            guard.blocks_since = Mock(return_value=[])
            fixed_now = parse_utc_ns("2026-09-23T00:12:00.000000000")
            with patch("peer_guard.time.time_ns", return_value=fixed_now):
                with self.assertRaises(ConsensusLagExceeded):
                    guard.wait_for_measurement(current, time.monotonic() + 10)
            guard.blocks_since.assert_not_called()

    def test_consensus_lag_deploys_without_a_connected_peer(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_dir = root / "hyperliquid_data"
            state_dir.mkdir()
            (state_dir / "visor_abci_state.json").write_text(json.dumps({
                "height": 1234,
                "consensus_time": "2026-09-23T00:00:00.000000000",
            }), encoding="utf-8")
            guard = object.__new__(PeerGuard)
            guard.config = config(root)
            guard.journal = SummaryJournal(root / "summary", guard.config)
            guard.network = Mock()
            guard.network.node_identity.side_effect = GuardError("no node peer")
            guard.run_fresh_deploy = Mock()
            fixed_now = parse_utc_ns("2026-09-23T00:12:00.000000000")
            with patch("peer_guard.time.time_ns", return_value=fixed_now):
                self.assertEqual(guard.hourly(), 0)
            self.assertIsNone(guard.journal.observations[-1]["peer_ip"])
            guard.run_fresh_deploy.assert_called_once()

    def test_recent_successful_fresh_deploy_prevents_bootstrap_loop(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guard = object.__new__(PeerGuard)
            guard.config = config(root)
            guard.journal = SummaryJournal(root / "summary", guard.config)
            guard.journal.append({
                "action": "fresh_deploy",
                "decision": "rejected",
                "deployment_completed_at": "2026-09-23T00:00:00.000000Z",
            })
            guard.wait_for_context = Mock(side_effect=AssertionError("cooldown should skip checks"))
            guard.run_fresh_deploy = Mock(side_effect=AssertionError("cooldown should skip deploy"))
            fixed_now = parse_utc_ns("2026-09-23T00:01:00.000000000")
            with patch("peer_guard.time.time_ns", return_value=fixed_now):
                self.assertEqual(guard.hourly(), 0)
            guard.wait_for_context.assert_not_called()
            guard.run_fresh_deploy.assert_not_called()

    def test_measurement_uses_latest_complete_minute(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            current = self.context("1.1.1.1", "event")
            values = [block(second, 100, second) for second in range(121)]
            guard.context_is_current = lambda _context: True
            guard.blocks_since = lambda _context, _lower: values
            guard.fresh = lambda _block: True

            result = guard.wait_for_measurement(current, time.monotonic() + 1)
            self.assertIsNotNone(result)
            assert result is not None
            self.assertEqual(result[0].height, 60)
            self.assertEqual(result[-1].height, 120)

    def test_regular_hourly_check_never_warms_up(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            current = self.context("1.1.1.1", "accepted-session")
            guard.wait_for_context = lambda _deadline, _minimum=0: current
            warmups = []
            guard.wait_for_warmup = lambda _context, _deadline: (
                warmups.append("unexpected") or True
            )
            guard.wait_for_measurement = lambda _context, _deadline: [
                block(0, 100),
                block(60, 100),
            ]
            guard.context_is_current = lambda _context: True
            guard.observation = lambda _trigger, _context, _blocks: {
                "decision": "accepted",
                "action": "keep_peer",
                "node_ingress_ms": {"p50_ms": 100, "mean_ms": 100},
            }
            guard.network = type("FakeNetwork", (), {})()

            self.assertEqual(guard.hourly(), 0)
            self.assertEqual(warmups, [])

    def test_extreme_mean_runs_fresh_deploy_then_warms_up(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            guard = object.__new__(PeerGuard)
            guard.config = config(Path(temporary))
            contexts = iter(
                (
                    self.context("1.1.1.1", "stale"),
                    self.context("2.2.2.2", "fresh"),
                )
            )
            guard.wait_for_context = lambda _deadline, _minimum=0: next(contexts)
            warmups = []
            guard.wait_for_warmup = lambda peer_context, _deadline: (
                warmups.append(peer_context.peer_ip) or True
            )
            guard.wait_for_measurement = lambda _context, _deadline: [
                block(0, 100),
                block(60, 100),
            ]
            guard.context_is_current = lambda _context: True
            observations = []

            def observe(trigger, peer_context, _blocks):
                observations.append((trigger, peer_context.peer_ip))
                if peer_context.peer_ip == "1.1.1.1":
                    return {
                        "decision": "rejected",
                        "action": "fresh_deploy",
                        "node_ingress_ms": {"p50_ms": 31_000, "mean_ms": 31_000},
                    }
                return {
                    "decision": "accepted",
                    "action": "keep_peer",
                    "node_ingress_ms": {"p50_ms": 100, "mean_ms": 100},
                }

            guard.observation = observe
            fresh_deploys = []
            guard.run_fresh_deploy = lambda _deadline: fresh_deploys.append(True)
            guard.network = type("FakeNetwork", (), {})()

            self.assertEqual(guard.hourly(), 0)
            self.assertEqual(fresh_deploys, [True])
            self.assertEqual(warmups, ["2.2.2.2"])
            self.assertEqual(
                observations,
                [("hourly", "1.1.1.1"), ("fresh_redeploy", "2.2.2.2")],
            )

    def test_fresh_deploy_forces_state_and_skips_recursive_guard(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "deploy_node.sh"
            script.write_text(
                "#!/bin/sh\n"
                "test \"$HL_DEPLOY_FORCE_FRESH_STATE\" = 1 &&\n"
                "test \"$HL_DEPLOY_RECREATE\" = 1 &&\n"
                "test \"$HL_DEPLOY_BUILD\" = 0 &&\n"
                "test \"$HL_PEER_GUARD_ENABLED\" = 1 &&\n"
                "test \"$HL_PEER_GUARD_DEPLOY_CHECK\" = 0\n",
                encoding="utf-8",
            )
            script.chmod(0o755)
            guard = object.__new__(PeerGuard)
            guard.config = config(root)

            class FakeNetwork:
                invalidated = False

                def invalidate_identity(self):
                    self.invalidated = True

            guard.network = FakeNetwork()
            with patch.dict(os.environ, {"HL_DEPLOY_BUILD": "1"}):
                guard.run_fresh_deploy(time.monotonic() + 5)
            self.assertTrue(guard.network.invalidated)


class JournalAndNetworkTest(unittest.TestCase):
    def test_close_peer_targets_only_expected_outbound_connection(self) -> None:
        network = object.__new__(NodeNetwork)
        network.host_prefix = ["sudo", "-n"]
        network.node_identity = Mock(return_value=("container", 123))
        network.peer_ip = Mock(return_value="1.2.3.4")
        network._run = Mock()
        self.assertTrue(network.close_peer("1.2.3.4"))
        network._run.assert_called_once_with([
            "sudo", "-n", "nsenter", "-t", "123", "-n", "ss", "-K",
            "dst", "1.2.3.4", "dport", "=", "4001",
        ])

    def test_close_peer_does_not_disconnect_an_unexpected_replacement(self) -> None:
        network = object.__new__(NodeNetwork)
        network.node_identity = Mock(return_value=("container", 123))
        network.peer_ip = Mock(return_value="5.6.7.8")
        network._run = Mock()
        self.assertFalse(network.close_peer("1.2.3.4"))
        network._run.assert_not_called()

    def test_journal_writes_only_json_and_preserves_history(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            journal = SummaryJournal(root / "automatic", config(root))
            latency = summarize([block(0, 150), block(1, 160)], ())
            latency.update(
                {
                    "over_accept_threshold_count": 0,
                    "over_accept_threshold_percent": 0.0,
                    "over_fresh_deploy_threshold_count": 0,
                    "over_fresh_deploy_threshold_percent": 0.0,
                }
            )
            record = journal.append(
                {
                    "trigger": "hourly",
                    "decision": "accepted",
                    "action": "keep_peer",
                    "peer_ip": "1.2.3.4",
                    "session_event_id": "event",
                    "connected_at": "2026-09-03T00:00:00Z",
                    "container_id": "container",
                    "evaluated_at": "2026-09-03T01:00:00Z",
                    "measurement": {
                        "started_at": "start",
                        "finished_at": "finish",
                        "duration_seconds": 60,
                        "first_height": 1,
                        "last_height": 2,
                        "max_sample_gap_seconds": 1,
                    },
                    "node_ingress_ms": latency,
                    "thresholds": {
                        "accept_p50_ms": 165,
                        "fresh_deploy_p50_ms": 30_000,
                    },
                }
            )
            saved = json.loads((root / "automatic" / "summary.json").read_text())
            self.assertEqual(saved["schema_version"], 6)
            self.assertEqual(saved["observation_count"], 1)
            self.assertEqual(saved["observations"], [record])
            reopened = SummaryJournal(root / "automatic", config(root))
            self.assertEqual(reopened.latest_observation(), record)
            next_record = reopened.append(
                {key: value for key, value in record.items() if key != "sequence"}
            )
            saved = json.loads((root / "automatic" / "summary.json").read_text())
            self.assertEqual(next_record["sequence"], 2)
            self.assertEqual(saved["observation_count"], 2)
            self.assertEqual(saved["observations"], [record, next_record])
            self.assertEqual(
                {path.name for path in (root / "automatic").iterdir()},
                {"summary.json"},
            )

    def test_socket_parser_returns_exact_outbound_peer(self) -> None:
        network = object.__new__(NodeNetwork)
        network.host_prefix = []
        network._run = lambda command: subprocess.CompletedProcess(  # type: ignore[method-assign]
            command, 0, "0 0 172.19.0.4:34056 74.63.207.14:4001\n", ""
        )
        self.assertEqual(network.peer_ip(123), "74.63.207.14")

    def test_cached_node_identity_checks_namespace_with_host_privileges(self) -> None:
        network = object.__new__(NodeNetwork)
        network.host_prefix = ["sudo", "-n"]
        network._cached_identity = ("container", 123)
        commands = []

        def run(command, check=True):
            commands.append((command, check))
            return subprocess.CompletedProcess(command, 0, "", "")

        network._run = run  # type: ignore[method-assign]
        self.assertEqual(network.node_identity(), ("container", 123))
        self.assertEqual(
            commands,
            [(["sudo", "-n", "test", "-e", "/proc/123/ns/net"], False)],
        )


class MempoolHealthTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        with patch("peer_guard.NodeNetwork"):
            self.guard = PeerGuard(config(Path(self.tmp.name)))
        self.context = PeerGuardFlowTest.context("1.1.1.1", "mempool-session")
        self.blocks = [block(i, 100, i + 1) for i in range(61)]
        self.now = self.blocks[-1].begin_ns
        self.clock = patch("peer_guard.time.time_ns", return_value=self.now)
        self.clock.start()
        self.addCleanup(self.clock.stop)

    def receipt(self, at: int, *, actions=None, newline=True) -> Path:
        stamp = timestamp(at)
        path = self.guard.config.data_dir / "mempool_txs" / "hourly" / utc_date_key(at) / str(int(stamp[11:13]))
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = [stamp, {"tx_hash": "bundle", "signed_actions": [{}] if actions is None else actions}]
        with path.open("a") as output:
            output.write(json.dumps(payload) + ("\n" if newline else ""))
        return path

    def test_missing_mempool_rotates_even_root_with_good_latency(self) -> None:
        self.guard.config = replace(self.guard.config, root_peer_ips=frozenset({"1.1.1.1"}))
        result = self.guard.observation("hourly", self.context, self.blocks)
        self.assertEqual(result["mempool"]["status"], "missing")
        self.assertEqual((result["decision"], result["action"]), ("rejected", "switch_peer"))
        self.assertEqual(result["peer_policy"]["latency_action"], "keep_peer")
        self.assertFalse(result["peer_policy"]["action_overridden"])

    def test_mempool_optional_preserves_health_and_only_latency_rotates_roots(self) -> None:
        self.guard.config = replace(
            self.guard.config, require_mempool=False, enforce_root_latency=True,
            root_peer_ips=frozenset({"1.1.1.1", "2.2.2.2"}), switch_only=True,
        )
        for status in ("missing", "stale", "deferred_until_stable", "healthy"):
            self.guard.mempool_health = Mock(return_value={"status": status})
            for latency, action in [(164, "keep_peer"), (165, "keep_peer"),
                                    (166, "switch_peer"), (31000, "switch_peer")]:
                with self.subTest(status=status, latency=latency):
                    result = self.guard.observation("hourly", self.context,
                        [block(i, latency, i + 1) for i in range(61)])
                    self.assertEqual(result["mempool"]["status"], status)
                    self.assertEqual(result["action"], action)
                    self.assertEqual(result["decision"], "accepted" if latency <= 165 else "rejected")
                    self.assertFalse(result["peer_policy"]["require_mempool"])

    def test_latency_only_ends_selection_on_fast_root_with_no_receipts(self) -> None:
        self.guard.config = replace(
            self.guard.config, require_mempool=False, enforce_root_latency=True,
            root_peer_ips=frozenset({"1.1.1.1", "2.2.2.2"}), switch_only=True,
        )
        other = replace(self.context, peer_ip="2.2.2.2",
                        session=replace(self.context.session, event_id="new", peer_ip="2.2.2.2"))
        self.guard.wait_for_context = Mock(side_effect=[self.context, other])
        self.guard.wait_for_measurement = Mock(side_effect=[
            [block(i, 220, i + 1) for i in range(61)], self.blocks,
        ])
        self.guard.context_is_current = Mock(return_value=True)
        self.guard.switch_peer = Mock(side_effect=AssertionError("unexpected mempool switch"))
        with patch("peer_guard.time.sleep"):
            self.assertEqual(self.guard.hourly(), 0)
        self.guard.network.close_peer.assert_called_once_with("1.1.1.1")
        self.assertEqual([r["action"] for r in self.guard.journal.observations],
                         ["switch_peer", "keep_peer"])

    def test_recent_real_bundle_accepts_then_stale_timestamp_rejects_despite_touch(self) -> None:
        path = self.receipt(self.now - 30_000_000_000)
        self.assertEqual(self.guard.mempool_health(self.context, self.blocks)["status"], "healthy")
        path.write_text("")
        self.receipt(self.now - 30_000_000_001)
        os.utime(path, None)
        result = self.guard.observation("hourly", self.context, self.blocks)
        self.assertEqual(result["mempool"]["status"], "stale")
        self.assertEqual(result["action"], "switch_peer")

    def test_empty_malformed_and_partial_rows_do_not_renew_receipt(self) -> None:
        path = self.receipt(self.now - 31_000_000_000)
        with path.open("a") as output:
            output.write("not json\n")
        self.receipt(self.now, actions=[])
        self.receipt(self.now, newline=False)
        result = self.guard.mempool_health(self.context, self.blocks)
        self.assertEqual(result["status"], "stale")
        self.assertEqual(result["last_receipt"]["received_at_ns"], self.now - 31_000_000_000)

    def test_hour_and_midnight_rotation_uses_previous_complete_receipt(self) -> None:
        now = parse_utc_ns("2026-09-04T00:00:01Z")
        self.receipt(now - 2_000_000_000)
        self.receipt(now, newline=False)
        self.assertEqual(latest_mempool_receipt(self.guard.config.data_dir, now)["received_at_ns"], now - 2_000_000_000)

    def test_old_session_receipt_cannot_accept_new_session(self) -> None:
        self.receipt(self.now - 10_000_000_000)
        # A configured long receipt threshold must still not reuse old peers.
        self.guard.config = replace(self.guard.config, mempool_stale_seconds=300)
        context = replace(self.context, session=replace(self.context.session,
                          connected_at_ns=self.now - 5_000_000_000))
        self.assertEqual(self.guard.mempool_health(context, self.blocks)["status"], "stale")

    def test_unstable_catchup_gaps_duplicates_and_short_windows_defer(self) -> None:
        cases = [self.blocks[:30], self.blocks[:-1],
                 [replace(b, ingress_ns=20_000_000_000) for b in self.blocks],
                 self.blocks[:30] + self.blocks[31:],
                 self.blocks[:30] + [self.blocks[29]] + self.blocks[31:]]
        # The shortened final window is stale at this later check time.
        for index, values in enumerate(cases):
            with self.subTest(index=index), patch("peer_guard.latest_mempool_receipt") as read:
                with patch("peer_guard.time.time_ns", return_value=self.now + (20_000_000_000 if index == 1 else 0)):
                    result = self.guard.mempool_health(self.context, values)
                self.assertEqual(result["status"], "deferred_until_stable")
                read.assert_not_called()

    def test_unreadable_input_does_not_accuse_peer(self) -> None:
        with patch("pathlib.Path.open", side_effect=PermissionError("denied")):
            with self.assertRaisesRegex(GuardError, "cannot read raw mempool"):
                self.guard.mempool_health(self.context, self.blocks)

    def test_failure_uses_locked_switch_and_rechecks_replacement(self) -> None:
        other = replace(self.context, peer_ip="2.2.2.2", session=replace(self.context.session, event_id="replacement", peer_ip="2.2.2.2"))
        self.guard.wait_for_context = Mock(side_effect=[self.context, other])
        self.guard.wait_for_measurement = Mock(return_value=self.blocks)
        self.guard.context_is_current = Mock(return_value=True)
        self.guard.network = Mock()
        def switch(expected_ip):
            self.receipt(self.now)
            return self.now, expected_ip
        self.guard.switch_peer = Mock(side_effect=switch)
        self.guard.run_fresh_deploy = Mock(side_effect=AssertionError("mempool failure must not fresh-deploy"))
        with patch("peer_guard.time.sleep"):
            self.assertEqual(self.guard.hourly(), 0)
        self.guard.switch_peer.assert_called_once_with(expected_ip="1.1.1.1")
        self.guard.network.close_peer.assert_not_called()
        self.assertEqual([r["mempool"]["status"] for r in self.guard.journal.observations], ["missing", "healthy"])

    def test_timeout_validation(self) -> None:
        for timeout in [0, -1, float("nan"), float("inf")]:
            with self.assertRaises(GuardError):
                replace(self.guard.config, mempool_stale_seconds=timeout)


if __name__ == "__main__":
    unittest.main()
