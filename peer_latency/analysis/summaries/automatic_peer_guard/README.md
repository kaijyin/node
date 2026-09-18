# Normal node automatic peer summary

This directory is updated by `peer_latency/peer_guard.py`. Only `summary.json`
is written; it contains the latest complete, unfiltered five-minute `node_ingress`
distributions used by the initial deployment check and checks every 15 minutes. It is
deliberately separate from the fixed-duration peer-exploration run summaries.
The command and audit trigger retain the legacy name `hourly`; systemd controls
the actual check interval.

The decision uses the window P50: at most 165 ms is accepted; above 165 ms and
at most 30 seconds rotates the live peer and checks its latest five minutes without a
catch-up delay. Above 30 seconds triggers a full fresh deployment. Only a fresh
deployment receives five minutes of catch-up before evaluating the latest
five-minute window.
