#!/bin/bash
set -uo pipefail

DATA_PATH="${NODE_DATA_PATH:-/home/hluser/hl/data}"
RETENTION_MINUTES="${NODE_RETENTION_MINUTES:-2880}"
SHORT_RETENTION_MINUTES="${NODE_SHORT_RETENTION_MINUTES:-120}"
LOCK_FILE="/tmp/hyperliquid-node-data-prune.lock"

if ! [[ "$RETENTION_MINUTES" =~ ^[1-9][0-9]*$ ]]; then
    printf 'NODE_RETENTION_MINUTES must be a positive integer\n' >&2
    exit 2
fi

if ! [[ "$SHORT_RETENTION_MINUTES" =~ ^[1-9][0-9]*$ ]]; then
    printf 'NODE_SHORT_RETENTION_MINUTES must be a positive integer\n' >&2
    exit 2
fi

LONG_RETENTION_STREAM_DIRS=(
    "node_fills_by_block"
    "node_twap_statuses_by_block"
)

SHORT_RETENTION_STREAM_DIRS=(
    "node_order_statuses_by_block"
    "node_raw_book_diffs_by_block"
)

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

log "Cleanup run started; long live retention is ${RETENTION_MINUTES} minutes and short live retention is ${SHORT_RETENTION_MINUTES} minutes"

# Fills and TWAP statuses are live-only and retained for 48 hours by default.
for directory in "${LONG_RETENTION_STREAM_DIRS[@]}"; do
    source_root="${DATA_PATH}/${directory}"
    [ -d "$source_root" ] || continue

    while IFS= read -r -d '' source; do
        if ! delete_source "$source"; then
            failed_files=$((failed_files + 1))
        fi
    done < <(find "$source_root" -type f -mmin +"$RETENTION_MINUTES" -print0)

done

# Order statuses and raw book diffs are live-only and retained for two hours
# by default.
for directory in "${SHORT_RETENTION_STREAM_DIRS[@]}"; do
    source_root="${DATA_PATH}/${directory}"
    [ -d "$source_root" ] || continue

    while IFS= read -r -d '' source; do
        if ! delete_source "$source"; then
            failed_files=$((failed_files + 1))
        fi
    done < <(find "$source_root" -type f -mmin +"$SHORT_RETENTION_MINUTES" -print0)

done

# actions-and-responses creates immutable replica shards. These are also
# live-only and are deleted after the same retention window.
REPLICA_DIR="${DATA_PATH}/replica_cmds"
if [ -d "$REPLICA_DIR" ]; then
    while IFS= read -r -d '' source; do
        if ! delete_source "$source"; then
            failed_files=$((failed_files + 1))
        fi
    done < <(find "$REPLICA_DIR" -type f -mmin +"$RETENTION_MINUTES" -print0)

    # Do not remove empty directories below replica_cmds. The node creates a
    # new start/date directory before opening its first shard, so deleting an
    # apparently empty directory here can race that open and crash the node.
fi

# periodic_abci_state_statuses acts as the completion marker for an RMP file.
# Keep the two greatest completed heights in the live data directory. Older
# binary MessagePack states and their markers are deleted without backup. An
# in-progress RMP without a completion marker is never touched.
ABCI_DIR="${DATA_PATH}/periodic_abci_states"
ABCI_STATUS_DIR="${DATA_PATH}/periodic_abci_state_statuses"

if [ -d "$ABCI_DIR" ] && [ -d "$ABCI_STATUS_DIR" ]; then
    mapfile -t completed_snapshots < <(
        find "$ABCI_STATUS_DIR" -type f -printf '%f\t%P\n' |
            sort -t $'\t' -k1,1nr
    )

    if [ "${#completed_snapshots[@]}" -gt 2 ]; then
        for record in "${completed_snapshots[@]:2}"; do
            relative_status_path=${record#*$'\t'}
            state_source="${ABCI_DIR}/${relative_status_path}.rmp"
            marker_source="${ABCI_STATUS_DIR}/${relative_status_path}"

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
        done
    fi

fi

# Live directory trees are deliberately left in place. The node creates date
# and start directories immediately before opening output files; pruning an
# apparently empty live directory can race that open. Empty directories are
# harmless and are removed naturally when the entire data root is replaced.

log "Cleanup run completed: ${deleted_source_files} expired live files deleted, ${deleted_source_bytes} source bytes deleted, ${failed_files} failures"

if [ "$failed_files" -ne 0 ]; then
    exit 1
fi
