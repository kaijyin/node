#!/usr/bin/env bash
set -Eeuo pipefail

readonly WORKSPACE_DIR="/home/ec2-user/hl"
readonly SELECTOR_PATH="${WORKSPACE_DIR}/select_seed.sh"
readonly GOSSIP_CONFIG_PATH="${WORKSPACE_DIR}/override_gossip_config.json"
readonly COMPOSE_FILE="${WORKSPACE_DIR}/node/docker-compose.yml"
readonly NODE_STATE_DIR="${WORKSPACE_DIR}/node/hyperliquid_data"
readonly NETWORK_BOOTSTRAP_MARKER="${NODE_STATE_DIR}/.network_bootstrap_verified"
readonly PEER_GUARD_PATH="${WORKSPACE_DIR}/node/peer_latency/peer_guard.py"
readonly PEER_GUARD_SYSTEMD_DIR="${WORKSPACE_DIR}/node/peer_latency/systemd"
readonly USER_SYSTEMD_DIR="/home/ec2-user/.config/systemd/user"
readonly DEPLOY_LOCK_FILE="/tmp/hyperliquid-node-deploy.lock"
readonly SEED_COUNT=3
# 15-minute mean node_ingress < 165ms, ordered by mean ascending.
readonly DEFAULT_RESERVED_PEER_IPS_JSON='[
  "13.193.242.113",
  "13.196.40.155",
  "52.196.104.31",
  "13.115.55.131",
  "88.216.188.14",
  "47.74.35.125",
  "18.178.238.234"
]'
readonly READY_TIMEOUT_SECONDS="${HL_DEPLOY_READY_TIMEOUT_SECONDS:-600}"
readonly ORDERBOOK_STABLE_SECONDS=60
readonly NODE_STOP_TIMEOUT_SECONDS=120
readonly BUILD_IMAGES="${HL_DEPLOY_BUILD:-1}"
readonly RECREATE_CONTAINERS="${HL_DEPLOY_RECREATE:-1}"
readonly FRESH_STATE="${HL_DEPLOY_FRESH_STATE:-0}"
readonly FORCE_FRESH_STATE="${HL_DEPLOY_FORCE_FRESH_STATE:-0}"
readonly PEER_GUARD_ENABLED="${HL_PEER_GUARD_ENABLED:-1}"
readonly PEER_GUARD_DEPLOY_CHECK="${HL_PEER_GUARD_DEPLOY_CHECK:-1}"

log() {
    printf '%s: %s\n' "$(date --iso-8601=seconds)" "$*"
}

# A peer-exploration round intentionally bootstraps from the selected network
# roots.  Keeping any one of ABCI, fast EVM, or slow EVM while clearing the
# others can produce a mixed state (or collide with an already-present remote
# checkpoint), so fresh mode removes this exact, reconstructible state set only.
# Stream outputs under node/data are deliberately retained.
prepare_fresh_bootstrap_state() {
    if [ "$NODE_STATE_DIR" != "/home/ec2-user/hl/node/hyperliquid_data" ]; then
        printf 'Refusing to clear unexpected node state path: %s\n' \
            "$NODE_STATE_DIR" >&2
        return 1
    fi

    log "Clearing reconstructible ABCI/EVM state for a fresh peer bootstrap"
    "${host_command[@]}" rm -rf -- \
        "${NODE_STATE_DIR}/abci_state.rmp" \
        "${NODE_STATE_DIR}/visor_abci_state.json" \
        "${NODE_STATE_DIR}/evm_db_hub_fast" \
        "${NODE_STATE_DIR}/evm_db_hub_slow"
    log "Fresh peer bootstrap state is ready"
}

if [ ! -x "$SELECTOR_PATH" ]; then
    printf 'Seed selector is missing or not executable: %s\n' "$SELECTOR_PATH" >&2
    exit 1
fi

for command_name in curl jq flock; do
    if ! command -v "$command_name" >/dev/null 2>&1; then
        printf 'Required command is unavailable: %s\n' "$command_name" >&2
        exit 1
    fi
done

if [ "$PEER_GUARD_ENABLED" = "1" ]; then
    for command_name in install python3 systemctl; do
        if ! command -v "$command_name" >/dev/null 2>&1; then
            printf 'Required peer guard command is unavailable: %s\n' \
                "$command_name" >&2
            exit 1
        fi
    done
    if [ ! -x "$PEER_GUARD_PATH" ]; then
        printf 'Peer guard is missing or not executable: %s\n' \
            "$PEER_GUARD_PATH" >&2
        exit 1
    fi
fi

if [ "$BUILD_IMAGES" != "0" ] && [ "$BUILD_IMAGES" != "1" ]; then
    printf 'HL_DEPLOY_BUILD must be 0 or 1, got: %s\n' "$BUILD_IMAGES" >&2
    exit 1
fi
if [ "$RECREATE_CONTAINERS" != "0" ] && [ "$RECREATE_CONTAINERS" != "1" ]; then
    printf 'HL_DEPLOY_RECREATE must be 0 or 1, got: %s\n' \
        "$RECREATE_CONTAINERS" >&2
    exit 1
fi
if [ "$FRESH_STATE" != "0" ] && [ "$FRESH_STATE" != "1" ]; then
    printf 'HL_DEPLOY_FRESH_STATE must be 0 or 1, got: %s\n' "$FRESH_STATE" >&2
    exit 1
fi
if [ "$FORCE_FRESH_STATE" != "0" ] && [ "$FORCE_FRESH_STATE" != "1" ]; then
    printf 'HL_DEPLOY_FORCE_FRESH_STATE must be 0 or 1, got: %s\n' \
        "$FORCE_FRESH_STATE" >&2
    exit 1
fi
if [ "$PEER_GUARD_ENABLED" != "0" ] && [ "$PEER_GUARD_ENABLED" != "1" ]; then
    printf 'HL_PEER_GUARD_ENABLED must be 0 or 1, got: %s\n' \
        "$PEER_GUARD_ENABLED" >&2
    exit 1
fi
if [ "$PEER_GUARD_DEPLOY_CHECK" != "0" ] \
    && [ "$PEER_GUARD_DEPLOY_CHECK" != "1" ]; then
    printf 'HL_PEER_GUARD_DEPLOY_CHECK must be 0 or 1, got: %s\n' \
        "$PEER_GUARD_DEPLOY_CHECK" >&2
    exit 1
fi
if ! [[ "$READY_TIMEOUT_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
    printf 'HL_DEPLOY_READY_TIMEOUT_SECONDS must be a positive integer, got: %s\n' \
        "$READY_TIMEOUT_SECONDS" >&2
    exit 1
fi

exec 9>"$DEPLOY_LOCK_FILE"
if ! flock -n 9; then
    printf 'Another Hyperliquid node deployment is already running\n' >&2
    exit 1
fi

temporary_config=$(mktemp "${WORKSPACE_DIR}/.override_gossip_config.XXXXXX")
temporary_merged_config=$(mktemp "${WORKSPACE_DIR}/.override_gossip_config.merged.XXXXXX")
cleanup() {
    rm -f -- "$temporary_config" "$temporary_merged_config"
}
trap cleanup EXIT

log "Selecting the ${SEED_COUNT} lowest-scoring Mainnet root nodes"
"$SELECTOR_PATH" -n "$SEED_COUNT" -o "$temporary_config"

log "Ensuring the default reserved peers are retained"
jq --argjson reserved "$DEFAULT_RESERVED_PEER_IPS_JSON" '
    .reserved_peer_ips = (
        reduce ($reserved + (.reserved_peer_ips // []))[] as $ip
            ([]; if index($ip) == null then . + [$ip] else . end)
    )
' "$temporary_config" >"$temporary_merged_config"
mv -f -- "$temporary_merged_config" "$temporary_config"

if ! jq -e \
    --argjson expected "$SEED_COUNT" \
    --argjson reserved "$DEFAULT_RESERVED_PEER_IPS_JSON" '
    .chain == "Mainnet"
    and .try_new_peers == true
    and (.reserved_peer_ips | type == "array")
    and (.reserved_peer_ips | all(.[]; type == "string" and length > 0))
    and (
        (.reserved_peer_ips) as $configured
        | ($reserved - $configured | length == 0)
    )
    and (
        .root_node_ips
        | type == "array"
        and length == $expected
        and all(.[]; (.Ip | type == "string") and (.Ip | length > 0))
    )
' "$temporary_config" >/dev/null; then
    printf 'Generated gossip configuration failed validation\n' >&2
    exit 1
fi

chmod 0644 "$temporary_config"
mv -f -- "$temporary_config" "$GOSSIP_CONFIG_PATH"
trap - EXIT
log "Installed generated gossip configuration at ${GOSSIP_CONFIG_PATH}"

docker_command=(docker)
if ! docker info >/dev/null 2>&1; then
    if sudo -n docker info >/dev/null 2>&1; then
        docker_command=(sudo -n docker)
    else
        printf 'Cannot access the Docker daemon directly or through passwordless sudo\n' >&2
        exit 1
    fi
fi

effective_fresh_state="$FRESH_STATE"
force_live_reconnect=0
if [ "$FRESH_STATE" = "1" ] \
    && [ "$FORCE_FRESH_STATE" = "0" ] \
    && [ -f "$NETWORK_BOOTSTRAP_MARKER" ]; then
    if curl --silent --fail --max-time 3 \
        --request POST \
        --header 'Content-Type: application/json' \
        --data '{"type":"meta"}' \
        http://127.0.0.1:3001/info >/dev/null; then
        effective_fresh_state=0
        force_live_reconnect=1
        log "Verified network bootstrap marker found; preserving the running node state"
    else
        log "Verified marker exists but the node API is unavailable; rebuilding state"
    fi
fi

host_command=()
if { [ "$effective_fresh_state" = "1" ] || [ "$force_live_reconnect" = "1" ]; } \
    && [ "$(id -u)" -ne 0 ]; then
    if sudo -n true >/dev/null 2>&1; then
        host_command=(sudo -n)
    else
        printf 'Passwordless sudo is required to manage the node state/session\n' >&2
        exit 1
    fi
fi

if [ "$effective_fresh_state" = "1" ]; then
    log "Stopping the node before the fresh peer bootstrap"
    "${docker_command[@]}" compose -f "$COMPOSE_FILE" stop \
        --timeout "$NODE_STOP_TIMEOUT_SECONDS" node
    prepare_fresh_bootstrap_state
fi

if [ "$RECREATE_CONTAINERS" = "0" ]; then
    if [ "$effective_fresh_state" = "1" ]; then
        log "Starting the existing node container to select a new peer"
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" start node
    elif [ "$force_live_reconnect" = "1" ]; then
        node_container=$(
            "${docker_command[@]}" compose -f "$COMPOSE_FILE" ps -q node
        )
        if [ -z "$node_container" ]; then
            printf 'Cannot force a peer reconnect: node container is missing\n' >&2
            exit 1
        fi
        node_pid=$(
            "${docker_command[@]}" inspect --format '{{.State.Pid}}' "$node_container"
        )
        if ! [[ "$node_pid" =~ ^[1-9][0-9]*$ ]]; then
            printf 'Cannot force a peer reconnect: invalid node PID %s\n' \
                "$node_pid" >&2
            exit 1
        fi
        log "Closing the current outbound TCP/4001 session to select a new peer"
        # There is one live outbound ABCI connection.  Do not match sport 4001:
        # inbound gossip clients must remain connected.  `ss -K` exits zero even
        # when no live peer is present, in which case the node is already searching.
        "${host_command[@]}" nsenter -t "$node_pid" -n \
            ss -K dport = 4001 >/dev/null
    else
        log "Restarting the existing node container to select a new peer"
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" restart node
    fi
    if [ "$force_live_reconnect" = "1" ]; then
        log "Keeping orderbook, pruner, and peer recorder running across the peer handoff"
    else
        # orderbook shares node's network namespace.  Recreate these lightweight
        # service containers so Docker resolves the current node container ID;
        # restarting an older container can leave NetworkMode pointing at a node
        # container that no longer exists.
        log "Recreating orderbook, pruner, and peer recorder without rebuilding images"
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" up \
            -d --force-recreate --no-build orderbook pruner peer-recorder
    fi
else
    compose_up=(
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" up
        -d
        --force-recreate
    )
    if [ "$BUILD_IMAGES" = "1" ]; then
        log "Building and deploying node, orderbook, pruner, and peer recorder"
        compose_up+=(--build)
    else
        log "Redeploying node, orderbook, pruner, and peer recorder without rebuilding images"
    fi
    compose_up+=(node orderbook pruner peer-recorder)
    "${compose_up[@]}"
fi

log "Waiting for the node info API"
ready_deadline=$((SECONDS + READY_TIMEOUT_SECONDS))
until curl --silent --fail --max-time 3 \
    --request POST \
    --header 'Content-Type: application/json' \
    --data '{"type":"meta"}' \
    http://127.0.0.1:3001/info >/dev/null; do
    if [ "$SECONDS" -ge "$ready_deadline" ]; then
        printf 'Node info API did not become ready within %d seconds\n' \
            "$READY_TIMEOUT_SECONDS" >&2
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" logs \
            --no-color --tail=100 node orderbook >&2
        exit 1
    fi
    sleep 5
done
log "Node info API is ready"

log "Waiting for orderbook to remain running"
orderbook_stable_since=0
orderbook_deadline=$((SECONDS + READY_TIMEOUT_SECONDS))
while true; do
    orderbook_container=$(
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" ps -q orderbook
    )
    orderbook_status=""
    if [ -n "$orderbook_container" ]; then
        orderbook_status=$(
            "${docker_command[@]}" inspect \
                --format '{{.State.Status}}' "$orderbook_container"
        )
    fi

    if [ "$orderbook_status" = "running" ]; then
        if [ "$orderbook_stable_since" -eq 0 ]; then
            orderbook_stable_since=$SECONDS
        elif [ $((SECONDS - orderbook_stable_since)) -ge "$ORDERBOOK_STABLE_SECONDS" ]; then
            break
        fi
    else
        orderbook_stable_since=0
    fi

    if [ "$SECONDS" -ge "$orderbook_deadline" ]; then
        printf 'Orderbook did not stabilize before the deployment timeout\n' >&2
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" logs \
            --no-color --tail=100 orderbook >&2
        exit 1
    fi
    sleep 2
done

if [ "$PEER_GUARD_ENABLED" = "1" ]; then
    log "Installing and enabling the hourly peer latency guard"
    install -d -m 0755 "$USER_SYSTEMD_DIR"
    install -m 0644 \
        "${PEER_GUARD_SYSTEMD_DIR}/hyperliquid-peer-guard.service" \
        "${USER_SYSTEMD_DIR}/hyperliquid-peer-guard.service"
    install -m 0644 \
        "${PEER_GUARD_SYSTEMD_DIR}/hyperliquid-peer-guard.timer" \
        "${USER_SYSTEMD_DIR}/hyperliquid-peer-guard.timer"
    systemctl --user daemon-reload
    systemctl --user enable --now hyperliquid-peer-guard.timer

    if [ "$PEER_GUARD_DEPLOY_CHECK" = "1" ]; then
        log "Applying the normal-deployment peer admission policy"
        /usr/bin/python3 -u "$PEER_GUARD_PATH" deploy
    fi
fi

log "Deployment completed; node API, orderbook, and peer policy are ready"
"${docker_command[@]}" compose -f "$COMPOSE_FILE" ps
