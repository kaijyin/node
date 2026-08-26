#!/usr/bin/env bash
set -euo pipefail

readonly node_container="hyperliquid-mainnet-node-1"
node_pid=$(/usr/bin/docker inspect --format '{{.State.Pid}}' "$node_container")

if [[ ! "$node_pid" =~ ^[1-9][0-9]*$ ]]; then
    echo "invalid PID for $node_container: $node_pid" >&2
    exit 1
fi

exec /usr/bin/nsenter --target "$node_pid" --net /usr/bin/ncat -n 127.0.0.1 8000
