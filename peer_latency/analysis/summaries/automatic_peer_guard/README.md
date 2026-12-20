# Normal node automatic peer summary

This directory is updated by `peer_latency/peer_guard.py`. Only `summary.json`
is written. Schema version 6 records two distributions for every observation,
read directly from the dated files in `data/node_fast_block_times`:

- `recent_window`: the latest complete, unfiltered minute (60 seconds by default,
  configurable with `HL_PEER_GUARD_MEASUREMENT_SECONDS`). This window supplies the
  latency decision. Only a bounded suffix is read, even for a long-lived peer.
- `check_interval`: every raw block since the previous recorded check, normally
  15 minutes. This includes other peer sessions, catch-up blocks, gaps and spikes.
  The start is exclusive and the end inclusive, so adjacent intervals do not
  double-count their shared boundary. Delayed checks cover the actual elapsed
  interval instead of dropping everything older than 15 minutes.

Both contain `node_ingress_ms` and `apply_time_ms`, with count, mean, population
standard deviation, P50/P90/P95/P99, minimum and maximum. Ingress is
`(begin_block_wall_time - block_time)` in milliseconds. Apply time is the raw
`apply_duration` in seconds multiplied by 1000. Missing or invalid apply values
are excluded only from the apply distribution and reported in `missing_count`;
they are never replaced by zero. Empty distributions have count zero and null
statistics. `measurement` reports the observed block span, heights, gaps,
duplicate heights and missing heights; all raw records contribute to the
distributions, including duplicate-height executions after a replay.

Window membership uses `begin_block_wall_time`. A normal check ends at the latest
complete block visible when sampled, with the existing freshness, continuity
and current-session checks. This boundary avoids losing a block that is still
being applied at check time. Exact nanosecond boundaries are persisted in the
JSON and survive process restarts. A consensus-lag observation can end at wall
time with no recent blocks; `check_interval.data_cutoff_ns` retains the last raw
block boundary so a late append is still included in the next interval.
On upgrade, the interval resumes from the previous observation's
`measurement.finished_at`. With no usable history it starts 900 seconds before
the current cutoff (`boundary_source: bootstrap_15m`). Each retry after a switch
also records an interval since its preceding observation.

The top-level observation fields `measurement` and `node_ingress_ms` remain
aliases of `recent_window` for existing readers; `apply_time_ms` is also exposed
there. Historical observations are preserved without fabricating new fields.
These summaries remain separate from the fixed-duration peer-exploration runs.
New observations also include `mempool`: stable-window eligibility, the latest
complete nonempty raw full-market bundle's receipt time/path, age and status.

When there is one distinct root IP, no reserved peer, and `try_new_peers` is
false, `peer_policy.mode` is `monitor_only`. Health checks can still report
`rejected`, but the recorded action is always `keep_peer`. An incomplete or
stale sample window produces a log entry. The guard skips peer selection,
rejection enforcement and redeployment, including on a manual switch request.

The following rotation and recovery rules apply outside this mode.

After a continuous current-session minute with every block's ingress at most
one second, a missing receipt or one older than 30 seconds rejects the peer,
including a root peer. `HL_PEER_GUARD_MEMPOOL_STALE_SECONDS` changes that timeout.
Only completed raw JSONL records count; file mtime and partial/empty records do
not. Catch-up/incomplete windows defer this rule, and read errors fail the check
without blaming the peer. A mempool rejection rotates the peer using the existing
deployment/switch locks, then rechecks the replacement; it never fresh-deploys.
This uses the existing 15-minute timer, not a continuous mempool watchdog.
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
The full check interval and apply-time distributions are descriptive; neither
changes the ingress thresholds used for peer selection.
