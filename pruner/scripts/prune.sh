#!/bin/bash
set -uo pipefail

DATA_PATH="${NODE_DATA_PATH:-/home/hluser/hl/data}"
LOCK_FILE="/tmp/hyperliquid-node-data-prune.lock"

LEGACY_RETENTION_MINUTES="${NODE_RETENTION_MINUTES:-}"
FILLS_RETENTION_MINUTES="${NODE_FILLS_RETENTION_MINUTES:-${LEGACY_RETENTION_MINUTES:-1440}}"
TWAP_RETENTION_MINUTES="${NODE_TWAP_RETENTION_MINUTES:-${LEGACY_RETENTION_MINUTES:-1440}}"
ORDER_STATUS_RETENTION_MINUTES="${NODE_ORDER_STATUS_RETENTION_MINUTES:-${LEGACY_RETENTION_MINUTES:-1440}}"
BOOK_DIFF_RETENTION_MINUTES="${NODE_BOOK_DIFF_RETENTION_MINUTES:-${LEGACY_RETENTION_MINUTES:-1440}}"
REPLICA_RETENTION_MINUTES="${NODE_REPLICA_RETENTION_MINUTES:-${LEGACY_RETENTION_MINUTES:-1440}}"
ABCI_RETENTION_MINUTES="${NODE_ABCI_RETENTION_MINUTES:-${LEGACY_RETENTION_MINUTES:-120}}"
STREAMING_RETENTION_MINUTES="${NODE_STREAMING_RETENTION_MINUTES:-120}"
MEMPOOL_RETENTION_MINUTES="${NODE_MEMPOOL_RETENTION_MINUTES:-120}"
MARKET_DATA_PATH="${MARKET_DATA_PATH:-${DATA_PATH}/market-data}"
MARKET_DATA_RETENTION_DAYS="${MARKET_DATA_RETENTION_DAYS:-7}"

validate_retention() {
    local variable_name=$1
    local value=$2

    if ! [[ "$value" =~ ^[1-9][0-9]*$ ]]; then
        printf '%s must be a positive integer\n' "$variable_name" >&2
        exit 2
    fi
}

validate_retention NODE_FILLS_RETENTION_MINUTES "$FILLS_RETENTION_MINUTES"
validate_retention NODE_TWAP_RETENTION_MINUTES "$TWAP_RETENTION_MINUTES"
validate_retention NODE_ORDER_STATUS_RETENTION_MINUTES "$ORDER_STATUS_RETENTION_MINUTES"
validate_retention NODE_BOOK_DIFF_RETENTION_MINUTES "$BOOK_DIFF_RETENTION_MINUTES"
validate_retention NODE_REPLICA_RETENTION_MINUTES "$REPLICA_RETENTION_MINUTES"
validate_retention NODE_ABCI_RETENTION_MINUTES "$ABCI_RETENTION_MINUTES"
validate_retention NODE_STREAMING_RETENTION_MINUTES "$STREAMING_RETENTION_MINUTES"
validate_retention NODE_MEMPOOL_RETENTION_MINUTES "$MEMPOOL_RETENTION_MINUTES"
validate_retention MARKET_DATA_RETENTION_DAYS "$MARKET_DATA_RETENTION_DAYS"

log() {
    printf '%s: %s\n' "$(date --iso-8601=seconds)" "$*"
}

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
    log "Another cleanup run is still active; skipping this run"
    exit 0
fi

if [ ! -d "$DATA_PATH" ]; then
    log "Data directory does not exist: $DATA_PATH"
    exit 1
fi

deleted_source_files=0
deleted_source_bytes=0
failed_files=0

delete_source() {
    local source=$1
    local source_bytes

    if [ ! -f "$source" ]; then
        log "Source disappeared before it could be deleted: $source"
        return 1
    fi
    source_bytes=$(stat -c '%s' -- "$source") || return 1
    log "Deleting expired live source $source"
    if ! rm -f -- "$source"; then
        log "Unable to delete source: $source"
        return 1
    fi
    deleted_source_files=$((deleted_source_files + 1))
    deleted_source_bytes=$((deleted_source_bytes + source_bytes))
    return 0
}

log "Cleanup run started"
log "Retention minutes: fills=${FILLS_RETENTION_MINUTES}, twap=${TWAP_RETENTION_MINUTES}, order_statuses=${ORDER_STATUS_RETENTION_MINUTES}, book_diffs=${BOOK_DIFF_RETENTION_MINUTES}, replica_cmds=${REPLICA_RETENTION_MINUTES}, periodic_abci_states=${ABCI_RETENTION_MINUTES}, mempool_txs=${MEMPOOL_RETENTION_MINUTES}"

# Stream files are live-only. Each stream has an independent retention window.
prune_stream() {
    local directory=$1
    local retention_minutes=$2
    source_root="${DATA_PATH}/${directory}"
    [ -d "$source_root" ] || return 0

    while IFS= read -r -d '' source; do
        if ! delete_source "$source"; then
            failed_files=$((failed_files + 1))
        fi
    done < <(find "$source_root" -type f -mmin +"$retention_minutes" -print0)
}

prune_stream "node_fills_by_block" "$FILLS_RETENTION_MINUTES"
prune_stream "node_twap_statuses_by_block" "$TWAP_RETENTION_MINUTES"
prune_stream "node_order_statuses_by_block" "$ORDER_STATUS_RETENTION_MINUTES"
prune_stream "node_raw_book_diffs_by_block" "$BOOK_DIFF_RETENTION_MINUTES"
prune_stream "node_fills_streaming" "$STREAMING_RETENTION_MINUTES"
prune_stream "node_twap_statuses_streaming" "$STREAMING_RETENTION_MINUTES"
prune_stream "node_order_statuses_streaming" "$STREAMING_RETENTION_MINUTES"
prune_stream "node_raw_book_diffs_streaming" "$STREAMING_RETENTION_MINUTES"
# Hourly mempool files expire by their last write, preserving the active file
# and any boundary-hour file that still contains data within the retention window.
prune_stream "mempool_txs" "$MEMPOOL_RETENTION_MINUTES"

# actions-and-responses creates immutable replica shards. These are also
# live-only and use their own retention window.
REPLICA_DIR="${DATA_PATH}/replica_cmds"
if [ -d "$REPLICA_DIR" ]; then
    while IFS= read -r -d '' source; do
        if ! delete_source "$source"; then
            failed_files=$((failed_files + 1))
        fi
    done < <(find "$REPLICA_DIR" -type f -mmin +"$REPLICA_RETENTION_MINUTES" -print0)

    # Do not remove empty directories below replica_cmds. The node creates a
    # new start/date directory before opening its first shard, so deleting an
    # apparently empty directory here can race that open and crash the node.
fi

# periodic_abci_state_statuses acts as the completion marker for an RMP file.
# Completed states use their own retention window, based on the marker's
# modification time. An in-progress RMP without a completion marker is never
# touched.
ABCI_DIR="${DATA_PATH}/periodic_abci_states"
ABCI_STATUS_DIR="${DATA_PATH}/periodic_abci_state_statuses"

if [ -d "$ABCI_DIR" ] && [ -d "$ABCI_STATUS_DIR" ]; then
    while IFS= read -r -d '' marker_source; do
        relative_status_path=${marker_source#"${ABCI_STATUS_DIR}/"}
        state_source="${ABCI_DIR}/${relative_status_path}.rmp"

        state_deleted=false
        if [ -f "$state_source" ]; then
            if delete_source "$state_source"; then
                state_deleted=true
            else
                failed_files=$((failed_files + 1))
            fi
        else
            log "Completed ABCI marker has no live state; deleting stale marker: $marker_source"
            state_deleted=true
        fi

        if [ "$state_deleted" = true ] && [ -f "$marker_source" ]; then
            if ! delete_source "$marker_source"; then
                failed_files=$((failed_files + 1))
            fi
        fi
    done < <(find "$ABCI_STATUS_DIR" -type f -mmin +"$ABCI_RETENTION_MINUTES" -print0)

fi

# Live directory trees are deliberately left in place. The node creates date
# and start directories immediately before opening output files; pruning an
# apparently empty live directory can race that open. Empty directories are
# harmless and are removed naturally when the entire data root is replaced.

log "Market archive cleanup: retaining ${MARKET_DATA_RETENTION_DAYS} days across all versions plus checkpoint dependencies"
# Discover versions even when the active alias uses a host-absolute path that
# is unavailable inside this container. Never silently skip a broken alias.
if ! python3 "$(dirname -- "${BASH_SOURCE[0]}")/prune_market_data.py" \
    --root "$MARKET_DATA_PATH" --data-root "$DATA_PATH" --all-versions \
    --days "$MARKET_DATA_RETENTION_DAYS" --apply; then
    log "Market archive cleanup failed"
    failed_files=$((failed_files + 1))
fi

log "Cleanup run completed: ${deleted_source_files} expired live files deleted, ${deleted_source_bytes} source bytes deleted, ${failed_files} failures"

if [ "$failed_files" -ne 0 ]; then
    exit 1
fi
