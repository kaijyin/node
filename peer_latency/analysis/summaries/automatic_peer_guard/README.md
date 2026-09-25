# Normal node automatic peer summary

This directory is updated by `peer_latency/peer_guard.py`. Only `summary.json`
is written; it contains the latest complete, unfiltered one-minute `node_ingress`
distributions used by the initial deployment check and checks every 15 minutes. It is
deliberately separate from the fixed-duration peer-exploration run summaries.
The command and audit trigger retain the legacy name `hourly`; systemd controls
the actual check interval.

Every peer is measured and written to `summary.json`. Peers listed in
`/home/ec2-user/hl/override_gossip_config.json` under `root_node_ips` are always
retained for latency-based decisions: their `decision` records the real latency
result and `action` is `keep_peer`.
`peer_policy.latency_action` preserves the action that the thresholds would otherwise
have selected. Root peers are never automatically disconnected and never trigger a
fresh deployment because of latency alone. A local consensus state at least 720
seconds behind triggers fresh deployment regardless of peer, even if block output
has stopped. Successful fresh deployments have a 15-minute cooldown so the new
node can bootstrap before another deployment decision.

For non-root peers, the decision uses the window P50: at most 165 ms is accepted;
above 165 ms and at most 30 seconds rotates the live peer and checks its latest one
minute without a catch-up delay. Above 30 seconds triggers a full fresh deployment.
Only a fresh deployment receives five minutes of catch-up before evaluating the
latest one-minute window.
