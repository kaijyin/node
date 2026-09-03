# Normal node automatic peer summary

This directory is updated by `peer_latency/peer_guard.py`. `summary.json` and
`summary.csv` contain the unfiltered ten-minute `node_ingress` distributions
used by normal-deployment admission and hourly checks. It is deliberately
separate from the fixed-duration peer-exploration run summaries.

The decision is `accepted` when the window P50 is at most 165 ms and
`rejected` otherwise. A deployment-time unknown peer must first pass a full
one-minute window whose P50 is at most 400 ms. Hourly evaluation starts only
after a peer session has been connected for at least 30 minutes.

