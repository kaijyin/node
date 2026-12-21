#!/usr/bin/env bash
set -Eeuo pipefail

WORKSPACE_DIR="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
readonly WORKSPACE_DIR
readonly GOSSIP_CONFIG_PATH="${WORKSPACE_DIR}/override_gossip_config.json"
readonly COMPOSE_FILE="${WORKSPACE_DIR}/node/docker-compose.yml"
readonly NO_SWAP_SETUP="${WORKSPACE_DIR}/node/install_no_swap.sh"
readonly NODE_STATE_DIR="${WORKSPACE_DIR}/node/hyperliquid_data"
readonly NODE_DATA_DIR="${HL_DATA_DIR:-${WORKSPACE_DIR}/node/data}"
readonly NODE_READY_CHECK="${WORKSPACE_DIR}/node/wait_node_ready.py"
readonly PEER_GUARD_PATH="${WORKSPACE_DIR}/node/peer_latency/peer_guard.py"
readonly PEER_GUARD_SYSTEMD_DIR="${WORKSPACE_DIR}/node/peer_latency/systemd"
readonly USER_SYSTEMD_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
readonly DEPLOY_LOCK_FILE="/tmp/hyperliquid-node-deploy.lock"
readonly READY_TIMEOUT_SECONDS="${HL_DEPLOY_READY_TIMEOUT_SECONDS:-600}"
readonly ORDERBOOK_STABLE_SECONDS=60
readonly NODE_STOP_TIMEOUT_SECONDS=120
readonly MAX_LOCAL_LAG_SECONDS="${HL_DEPLOY_MAX_LOCAL_LAG_SECONDS:-900}"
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
    if { [ "$NODE_STATE_DIR" != "/home/ec2-user/hl/node/hyperliquid_data" ] &&
         [ "$NODE_STATE_DIR" != "/root/hl/node/hyperliquid_data" ]; } ||
       [ "$(realpath -m -- "$NODE_STATE_DIR")" != "$NODE_STATE_DIR" ]; then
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

local_state_lag_seconds() {
    local state_path="${NODE_STATE_DIR}/visor_abci_state.json"
    local consensus_time
    local consensus_epoch
    local current_epoch

    [ -f "$state_path" ] || return 2
    consensus_time=$(jq -er \
        '.consensus_time | select(type == "string" and length > 0)' \
        "$state_path") || return 3
    consensus_epoch=$(date -u --date="${consensus_time} UTC" +%s) || return 3
    current_epoch=$(date -u +%s)

    if [ "$consensus_epoch" -gt "$current_epoch" ]; then
        printf '0\n'
    else
        printf '%d\n' "$((current_epoch - consensus_epoch))"
    fi
}

if [ ! -r "$GOSSIP_CONFIG_PATH" ]; then
    printf 'Gossip configuration is missing or unreadable: %s\n' \
        "$GOSSIP_CONFIG_PATH" >&2
    exit 1
fi

for command_name in python3 jq flock; do
    if ! command -v "$command_name" >/dev/null 2>&1; then
        printf 'Required command is unavailable: %s\n' "$command_name" >&2
        exit 1
    fi
done

if [ ! -r "$NODE_READY_CHECK" ]; then
    printf 'Node readiness check is missing or unreadable: %s\n' \
        "$NODE_READY_CHECK" >&2
    exit 1
fi

if [ "$PEER_GUARD_ENABLED" = "1" ]; then
    for command_name in install systemctl; do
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
if ! [[ "$MAX_LOCAL_LAG_SECONDS" =~ ^[1-9][0-9]*$ ]]; then
    printf 'HL_DEPLOY_MAX_LOCAL_LAG_SECONDS must be a positive integer, got: %s\n' \
        "$MAX_LOCAL_LAG_SECONDS" >&2
    exit 1
fi

exec 9>"$DEPLOY_LOCK_FILE"
if ! flock -n 9; then
    printf 'Another Hyperliquid node deployment is already running\n' >&2
    exit 1
fi

if ! jq -e \
    'type == "object"
    and .chain == "Mainnet"
    and (.try_new_peers | type == "boolean")
    and (.reserved_peer_ips | type == "array")
    and (.reserved_peer_ips | all(.[]; type == "string" and length > 0))
    and (
        .root_node_ips
        | type == "array"
        and length > 0
        and all(.[]; type == "object" and (.Ip | type == "string" and length > 0))
    )
' "$GOSSIP_CONFIG_PATH" >/dev/null; then
    printf 'Existing gossip configuration failed validation: %s\n' \
        "$GOSSIP_CONFIG_PATH" >&2
    exit 1
fi

root_count=$(jq '.root_node_ips | length' "$GOSSIP_CONFIG_PATH")
try_new_peers=$(jq -r '.try_new_peers' "$GOSSIP_CONFIG_PATH")
log "Using existing gossip configuration at ${GOSSIP_CONFIG_PATH} (roots=${root_count}, try_new_peers=${try_new_peers})"

docker_command=(docker)
if ! docker info >/dev/null 2>&1; then
    if sudo -n docker info >/dev/null 2>&1; then
        docker_command=(sudo -n docker)
    else
        printf 'Cannot access the Docker daemon directly or through passwordless sudo\n' >&2
        exit 1
    fi
fi

# Explicit Compose targets bypass profiles. Keep a host-managed pruner exclusive.
auxiliary_services=(orderbook peer-guard)
if systemctl is-active --quiet hyperliquid-live-prune.timer ||
   systemctl is-enabled --quiet hyperliquid-live-prune.timer 2>/dev/null; then
    log "Keeping the system pruner as the only retention job"
else
    auxiliary_services+=(pruner)
fi

# Apply before creating containers or preserving the existing running node.
# This installs the no-swap parent slice and updates legacy scopes in place.
bash "$NO_SWAP_SETUP"

node_container=$("${docker_command[@]}" compose -f "$COMPOSE_FILE" ps -q node)
node_running=0
if [ -n "$node_container" ] \
    && [ "$("${docker_command[@]}" inspect --format '{{.State.Status}}' "$node_container")" = "running" ]; then
    node_running=1
fi

effective_fresh_state=0
force_live_reconnect=0
preserve_running_node=0
local_lag_seconds=""

if [ "$FORCE_FRESH_STATE" = "1" ]; then
    effective_fresh_state=1
    log "Forcing a fresh peer bootstrap by explicit request"
elif local_lag_seconds=$(local_state_lag_seconds); then
    log "Local consensus state is ${local_lag_seconds}s behind (fresh threshold=${MAX_LOCAL_LAG_SECONDS}s)"
    if [ "$local_lag_seconds" -ge "$MAX_LOCAL_LAG_SECONDS" ]; then
        effective_fresh_state=1
        log "Local state is at least ${MAX_LOCAL_LAG_SECONDS}s behind; forcing a fresh peer bootstrap"
    elif [ "$node_running" = "1" ] && [ "$FRESH_STATE" = "1" ]; then
        force_live_reconnect=1
        log "Local state is fresh; preserving the running node and selecting a new peer"
    elif [ "$node_running" = "1" ]; then
        preserve_running_node=1
        log "Local state is fresh; preserving the running node without a restart"
    else
        log "Local state is fresh but the node is stopped; starting it without clearing state"
    fi
else
    state_status=$?
    if [ "$state_status" -eq 2 ]; then
        effective_fresh_state=1
        log "No local consensus state exists; starting a fresh peer bootstrap"
    else
        printf 'Cannot determine local consensus lag from %s\n' \
            "${NODE_STATE_DIR}/visor_abci_state.json" >&2
        exit 1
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

if [ "$preserve_running_node" = "1" ]; then
    auxiliary_up=(
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" up
        -d
        --no-deps
    )
    if [ "$RECREATE_CONTAINERS" = "1" ]; then
        auxiliary_up+=(--force-recreate)
        if [ "$BUILD_IMAGES" = "1" ]; then
            log "Building and deploying auxiliary services without restarting node"
            auxiliary_up+=(--build)
        else
            log "Deploying auxiliary services without rebuilding images or restarting node"
            auxiliary_up+=(--no-build)
        fi
    else
        log "Ensuring auxiliary services are running without restarting node"
        auxiliary_up+=(--no-build)
    fi
    auxiliary_up+=("${auxiliary_services[@]}")
    "${auxiliary_up[@]}"
elif [ "$RECREATE_CONTAINERS" = "0" ]; then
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
        log "Keeping auxiliary services running across the peer handoff"
    else
        # orderbook shares node's network namespace.  Recreate these lightweight
        # service containers so Docker resolves the current node container ID;
        # restarting an older container can leave NetworkMode pointing at a node
        # container that no longer exists.
        log "Recreating ${auxiliary_services[*]} without rebuilding images"
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" up \
            -d --force-recreate --no-build "${auxiliary_services[@]}"
    fi
else
    compose_up=(
        "${docker_command[@]}" compose -f "$COMPOSE_FILE" up
        -d
        --force-recreate
    )
    if [ "$BUILD_IMAGES" = "1" ]; then
        log "Building and deploying node and ${auxiliary_services[*]}"
        compose_up+=(--build)
    else
        log "Redeploying node and ${auxiliary_services[*]} without rebuilding images"
    fi
    compose_up+=(node "${auxiliary_services[@]}")
    "${compose_up[@]}"
fi

log "Waiting for fresh, advancing node blocks"
if ! python3 "$NODE_READY_CHECK" \
    --blocks-dir "${NODE_DATA_DIR}/node_fast_block_times" \
    --timeout-seconds "$READY_TIMEOUT_SECONDS"; then
    "${docker_command[@]}" compose -f "$COMPOSE_FILE" logs \
        --no-color --tail=100 node orderbook >&2
    exit 1
fi
log "Node block stream is ready"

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

if [ "$PEER_GUARD_ENABLED" = "1" ] && systemctl is-active --quiet hyperliquid-peer-guard.timer; then
    log "Keeping the existing system peer guard timer without adding a user timer"
elif [ "$PEER_GUARD_ENABLED" = "1" ]; then
    log "Installing the 15-minute peer latency guard"
    install -d -m 0755 "$USER_SYSTEMD_DIR"
    install -m 0644 \
        "${PEER_GUARD_SYSTEMD_DIR}/hyperliquid-peer-guard.service" \
        "${USER_SYSTEMD_DIR}/hyperliquid-peer-guard.service"
    install -m 0644 \
        "${PEER_GUARD_SYSTEMD_DIR}/hyperliquid-peer-guard.timer" \
        "${USER_SYSTEMD_DIR}/hyperliquid-peer-guard.timer"
    systemctl --user daemon-reload

    if [ "$PEER_GUARD_DEPLOY_CHECK" = "1" ]; then
        peer_guard_args=(hourly)
        if [ "$effective_fresh_state" = "1" ]; then
            log "Running the post-fresh-deploy five-minute warm-up and one-minute peer check"
            peer_guard_args+=(--initial)
        else
            log "Running the one-minute peer check without a catch-up delay"
        fi
        /usr/bin/python3 -u "$PEER_GUARD_PATH" "${peer_guard_args[@]}"
    fi

    log "Enabling peer latency checks every 15 minutes"
    systemctl --user enable --now hyperliquid-peer-guard.timer
    systemctl --user restart hyperliquid-peer-guard.timer
fi

log "Deployment completed; node block stream, orderbook, and peer checks are ready"
"${docker_command[@]}" compose -f "$COMPOSE_FILE" ps
