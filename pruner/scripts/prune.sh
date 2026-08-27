#!/bin/bash
set -uo pipefail

DATA_PATH="${NODE_DATA_PATH:-/home/hluser/hl/data}"
BACKUP_PATH="${NODE_BACKUP_PATH:-/home/hluser/backup_data/node_data}"
RETENTION_MINUTES="${NODE_RETENTION_MINUTES:-120}"
BACKUP_RETENTION_MINUTES="${NODE_BACKUP_RETENTION_MINUTES:-1440}"
LOCK_FILE="/tmp/hyperliquid-node-data-archive.lock"

if ! [[ "$BACKUP_RETENTION_MINUTES" =~ ^[1-9][0-9]*$ ]]; then
    printf 'NODE_BACKUP_RETENTION_MINUTES must be a positive integer\n' >&2
    exit 2
fi

DEFAULT_STREAM_DIRS=(
    "node_order_statuses_by_block"
    "node_raw_book_diffs_by_block"
    "node_fills_by_block"
    "node_twap_statuses_by_block"
)

STREAM_DIRS=()
if [ -n "${NODE_ARCHIVE_STREAMS:-}" ]; then
    IFS=',' read -r -a requested_streams <<< "$NODE_ARCHIVE_STREAMS"
    for requested_stream in "${requested_streams[@]}"; do
        case "$requested_stream" in
            node_order_statuses_by_block|node_raw_book_diffs_by_block|node_fills_by_block|node_twap_statuses_by_block)
                STREAM_DIRS+=("$requested_stream")
                ;;
            *)
                printf 'Unsupported NODE_ARCHIVE_STREAMS entry: %s\n' "$requested_stream" >&2
                exit 2
                ;;
        esac
    done
else
    STREAM_DIRS=("${DEFAULT_STREAM_DIRS[@]}")
fi

ARCHIVE_ABCI="${NODE_ARCHIVE_ABCI:-true}"
if [ "$ARCHIVE_ABCI" != true ] && [ "$ARCHIVE_ABCI" != false ]; then
    printf 'NODE_ARCHIVE_ABCI must be true or false\n' >&2
    exit 2
fi

log() {
    printf '%s: %s\n' "$(date --iso-8601=seconds)" "$*"
}

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
    log "Another archive run is still active; skipping this run"
    exit 0
fi

if [ ! -d "$DATA_PATH" ]; then
    log "Data directory does not exist: $DATA_PATH"
    exit 1
fi

if ! mkdir -p "$BACKUP_PATH"; then
    log "Unable to create backup directory: $BACKUP_PATH"
    exit 1
fi

archived_files=0
archived_bytes=0
failed_files=0
deleted_backup_files=0
deleted_backup_bytes=0

# Compress one stable source file into a temporary file on the backup volume,
# verify the gzip stream, atomically publish it, and only then remove the
# source. If the source changes while being compressed, it is left untouched.
archive_gzip() {
    local source=$1
    local destination=$2
    local destination_directory
    local temporary
    local before
    local after
    local source_bytes

    if [ ! -f "$source" ]; then
        log "Source disappeared before it could be archived: $source"
        return 1
    fi

    destination_directory=$(dirname -- "$destination") || return 1
    if ! mkdir -p "$destination_directory"; then
        log "Unable to create archive directory: $destination_directory"
        return 1
    fi

    before=$(stat -c '%s:%y' -- "$source") || return 1
    source_bytes=$(stat -c '%s' -- "$source") || return 1
    temporary="${destination}.tmp.$$"
    rm -f -- "$temporary"

    log "Archiving $source -> $destination"
    if ! ionice -c 3 nice -n 19 gzip -1 -c -- "$source" > "$temporary"; then
        log "Compression failed; source retained: $source"
        rm -f -- "$temporary"
        return 1
    fi

    after=$(stat -c '%s:%y' -- "$source") || {
        log "Unable to re-stat source; source retained: $source"
        rm -f -- "$temporary"
        return 1
    }
    if [ "$before" != "$after" ]; then
        log "Source changed during compression; source retained for retry: $source"
        rm -f -- "$temporary"
        return 1
    fi

    if ! gzip -t -- "$temporary"; then
        log "Archive verification failed; source retained: $source"
        rm -f -- "$temporary"
        return 1
    fi

    if ! mv -f -- "$temporary" "$destination"; then
        log "Unable to publish archive; source retained: $source"
        rm -f -- "$temporary"
        return 1
    fi
    if ! touch -r "$source" "$destination"; then
        log "Unable to preserve archive timestamp; source retained: $source"
        return 1
    fi
    if ! rm -f -- "$source"; then
        log "Archive was written but source could not be removed: $source"
        return 1
    fi

    archived_files=$((archived_files + 1))
    archived_bytes=$((archived_bytes + source_bytes))
    return 0
}

log "Archive run started; stream retention is ${RETENTION_MINUTES} minutes"

# Node batch files contain one JSON object per line, so archived stream files
# use the .jsonl.gz suffix while retaining their original directory layout.
for directory in "${STREAM_DIRS[@]}"; do
    source_root="${DATA_PATH}/${directory}"
    [ -d "$source_root" ] || continue

    while IFS= read -r -d '' source; do
        relative_path=${source#"${DATA_PATH}/"}
        destination="${BACKUP_PATH}/${relative_path}.jsonl.gz"
        if ! archive_gzip "$source" "$destination"; then
            failed_files=$((failed_files + 1))
        fi
    done < <(find "$source_root" -type f -mmin +"$RETENTION_MINUTES" -print0)

    find "$source_root" -mindepth 1 -depth -type d -empty -delete
done

# periodic_abci_state_statuses acts as the completion marker for an RMP file.
# Keep the two greatest completed heights in the live data directory. Older
# binary MessagePack states are archived as .rmp.gz rather than mislabeled as
# JSONL. An in-progress RMP without a completion marker is never touched.
ABCI_DIR="${DATA_PATH}/periodic_abci_states"
ABCI_STATUS_DIR="${DATA_PATH}/periodic_abci_state_statuses"

if [ "$ARCHIVE_ABCI" = true ] && [ -d "$ABCI_DIR" ] && [ -d "$ABCI_STATUS_DIR" ]; then
    mapfile -t completed_snapshots < <(
        find "$ABCI_STATUS_DIR" -type f -printf '%f\t%P\n' |
            sort -t $'\t' -k1,1nr
    )

    if [ "${#completed_snapshots[@]}" -gt 2 ]; then
        for record in "${completed_snapshots[@]:2}"; do
            relative_status_path=${record#*$'\t'}
            state_source="${ABCI_DIR}/${relative_status_path}.rmp"
            state_destination="${BACKUP_PATH}/periodic_abci_states/${relative_status_path}.rmp.gz"
            marker_source="${ABCI_STATUS_DIR}/${relative_status_path}"
            marker_destination="${BACKUP_PATH}/periodic_abci_state_statuses/${relative_status_path}"

            state_archived=false
            if [ -f "$state_source" ]; then
                if archive_gzip "$state_source" "$state_destination"; then
                    state_archived=true
                else
                    failed_files=$((failed_files + 1))
                fi
            elif [ -f "$state_destination" ] && gzip -t -- "$state_destination"; then
                # Recover cleanly if a previous run archived the RMP but was
                # interrupted before moving its completion marker.
                state_archived=true
            else
                log "Completed ABCI marker has no readable state: $marker_source"
                failed_files=$((failed_files + 1))
            fi

            if [ "$state_archived" = true ]; then
                marker_directory=$(dirname -- "$marker_destination")
                if mkdir -p "$marker_directory" && cp -p -- "$marker_source" "$marker_destination"; then
                    rm -f -- "$marker_source"
                else
                    log "Unable to archive ABCI completion marker: $marker_source"
                    failed_files=$((failed_files + 1))
                fi
            fi
        done
    fi

    find "$ABCI_DIR" -mindepth 1 -depth -type d -empty -delete
    find "$ABCI_STATUS_DIR" -mindepth 1 -depth -type d -empty -delete
fi

# Keep only the most recent backup data. GNU find rounds file ages down to
# whole minutes, so subtract one to delete files as soon as they reach the
# configured retention period (24 hours by default).
backup_age_minutes=$((BACKUP_RETENTION_MINUTES - 1))
while IFS= read -r -d '' backup_file; do
    backup_bytes=$(stat -c '%s' -- "$backup_file") || {
        log "Unable to stat expired backup: $backup_file"
        failed_files=$((failed_files + 1))
        continue
    }

    if rm -f -- "$backup_file"; then
        deleted_backup_files=$((deleted_backup_files + 1))
        deleted_backup_bytes=$((deleted_backup_bytes + backup_bytes))
    else
        log "Unable to delete expired backup: $backup_file"
        failed_files=$((failed_files + 1))
    fi
done < <(find "$BACKUP_PATH" -type f -mmin +"$backup_age_minutes" -print0)

find "$BACKUP_PATH" -mindepth 1 -depth -type d -empty -delete

log "Archive run completed: ${archived_files} archived files, ${archived_bytes} source bytes, ${deleted_backup_files} expired backup files deleted, ${deleted_backup_bytes} backup bytes deleted, ${failed_files} failures"

if [ "$failed_files" -ne 0 ]; then
    exit 1
fi
