# Normal node automatic peer summary

This directory is updated by `peer_latency/peer_guard.py`. `summary.json` and
`summary.csv` contain the latest complete, unfiltered one-minute `node_ingress`
distributions used by the initial deployment check and hourly checks. It is
deliberately separate from the fixed-duration peer-exploration run summaries.

The decision uses the window P50: at most 165 ms is accepted; above 165 ms and
at most 30 seconds rotates the live peer and checks its latest minute without a
catch-up delay. Above 30 seconds triggers a full fresh deployment. Only a fresh
deployment receives five minutes of unmeasured catch-up before the one-minute
check begins.
