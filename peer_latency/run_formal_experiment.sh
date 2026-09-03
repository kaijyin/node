#!/usr/bin/env bash
set -Eeuo pipefail

readonly RUN_DIR="${1:?usage: run_formal_experiment.sh RUN_DIR}"
readonly RUNNER="/home/ec2-user/hl/node/peer_latency/run_peer_latency_experiment.py"

arguments=(--output-dir "$RUN_DIR")
if [ -f "$RUN_DIR/state.json" ]; then
    arguments+=(--resume)
fi

exec /usr/bin/python3 -u "$RUNNER" "${arguments[@]}"
