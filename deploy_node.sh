#!/usr/bin/env bash
set -Eeuo pipefail

readonly WORKSPACE_DIR="/home/ec2-user/hl"
readonly SELECTOR_PATH="${WORKSPACE_DIR}/select_seed.sh"
readonly GOSSIP_CONFIG_PATH="${WORKSPACE_DIR}/override_gossip_config.json"
readonly COMPOSE_FILE="${WORKSPACE_DIR}/node/docker-compose.yml"
readonly DEPLOY_LOCK_FILE="/tmp/hyperliquid-node-deploy.lock"
readonly SEED_COUNT=3
readonly RESERVED_PEER_IP="18.177.48.91"
readonly READY_TIMEOUT_SECONDS=600
readonly ORDERBOOK_STABLE_SECONDS=60

log() {
    printf '%s: %s\n' "$(date --iso-8601=seconds)" "$*"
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

log "Ensuring reserved peer ${RESERVED_PEER_IP} is retained"
jq --arg reserved "$RESERVED_PEER_IP" '
    .reserved_peer_ips = ((.reserved_peer_ips // []) + [$reserved] | unique)
' "$temporary_config" >"$temporary_merged_config"
mv -f -- "$temporary_merged_config" "$temporary_config"

if ! jq -e \
    --argjson expected "$SEED_COUNT" \
    --arg reserved "$RESERVED_PEER_IP" '
    .chain == "Mainnet"
    and .try_new_peers == true
    and (.reserved_peer_ips | type == "array")
    and (.reserved_peer_ips | index($reserved) != null)
    and (.reserved_peer_ips | all(.[]; type == "string" and length > 0))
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

log "Building and deploying node, orderbook, pruner, and peer recorder"
"${docker_command[@]}" compose -f "$COMPOSE_FILE" up \
    -d \
    --build \
    --force-recreate \
    node orderbook pruner peer-recorder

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

log "Deployment completed; node API and orderbook are ready"
"${docker_command[@]}" compose -f "$COMPOSE_FILE" ps
