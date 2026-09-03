# Peer latency summary: run_20260902T172100Z

This is the commit-friendly summary extracted from the ignored runtime directory
`analysis/runs/run_20260902T172100Z/`.

- Status: stopped by user
- Requested unique peers: 20
- Completed unique peers: 14
- Stability gate: `node_ingress <= 500ms` continuously for at least 60 seconds
- Measurement window: at least 900 seconds per peer
- Total measurement duration: 12,603.178237408 seconds
- Total samples: 176,033
- Metric: `begin_block_wall_time - block_time`, in milliseconds
- Post-gate latency spikes are included in every distribution

Peers are classified by the 15-minute mean: `mean_ms < 165` is
`low_latency`; `mean_ms >= 165` is `high_latency`.

### Low latency (default reserved order)

| Rank | Peer | Mean ms |
|---:|---|---:|
| 1 | 13.193.242.113 | 158.257 |
| 2 | 13.196.40.155 | 158.480 |
| 3 | 52.196.104.31 | 159.064 |
| 4 | 13.115.55.131 | 159.461 |
| 5 | 88.216.188.14 | 160.678 |
| 6 | 47.74.35.125 | 161.540 |
| 7 | 18.178.238.234 | 164.587 |

### High latency

| Rank | Peer | Mean ms |
|---:|---|---:|
| 1 | 57.180.5.1 | 170.726 |
| 2 | 52.193.94.222 | 177.780 |
| 3 | 34.104.243.246 | 179.332 |
| 4 | 156.59.230.159 | 209.712 |
| 5 | 178.249.213.169 | 210.497 |
| 6 | 46.250.255.17 | 234.320 |
| 7 | 109.94.99.207 | 264.734 |

The full-precision peer-level statistics are available as
[`summary.json`](summary.json) and [`summary.csv`](summary.csv).
Runtime logs, state snapshots, attempts, and compressed raw samples remain local
under the ignored `analysis/runs/` directory.
