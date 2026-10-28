#!/usr/bin/env bash
set -Eeuo pipefail

readonly SERVICE_NAME="hyperliquid-peer-guard.service"
readonly DEPLOY_LOCK_FILE="/tmp/hyperliquid-node-deploy.lock"
readonly PEER_GUARD_LOCK_FILE="/tmp/hyperliquid-peer-guard.lock"

usage() {
    cat <<'EOF'
Usage: check_peer_now.sh [--switch [--different-ip] [--p50-below MS | --mean-below MS] [--switch-only]]

Immediately ask peer_guard to evaluate the current live ABCI peer using its
latest complete one-minute node_ingress window from node_fast_block_times by default.
The summary also records all blocks since the previous check (normally 15 minutes),
including both node_ingress and apply-time distributions. With --switch, first disconnect
the current outbound ABCI peer regardless of latency, then check the new session.
The node selects the replacement and may reconnect to the same IP.
peer_guard decides the action from P50:

  P50 <= 165ms             keep the current peer
  165ms < P50 <= 30000ms   switch peer and check the replacement
  P50 > 30000ms            run a full fresh deployment, warm up, and recheck

After a complete stable minute, missing/stale raw mempool bundles also rotate
the peer, including root peers (default receipt timeout: 30 seconds). Catch-up
defers this check. This failure never triggers a fresh deployment.

Without --switch, the check starts asynchronously. Follow it with:
  journalctl --user -fu hyperliquid-peer-guard.service

With --switch, the check runs in the foreground and prints progress until a peer
is accepted or the check fails. An active deployment or check is never interrupted.

  --different-ip   Keep switching whenever the starting IP reconnects.
  --p50-below MS   Accept only P50 strictly below MS for this manual run.
  --mean-below MS  Also require the full-window mean strictly below MS for this run.
                  Allow one window to settle, then measure another (1 minute each by default).
  --switch-only   Rotate rejected peers without a fresh deployment.

Example: check_peer_now.sh --switch --different-ip --p50-below 160
Example: check_peer_now.sh --switch --mean-below 165 --switch-only
EOF
}

log() {
    printf '%s: %s\n' "$(date --iso-8601=seconds)" "$*"
}

die() {
    printf 'Error: %s\n' "$*" >&2
    exit 1
}

switch_requested=0
selection_args=()
while [ "$#" -gt 0 ]; do
    case "$1" in
    -h|--help)
        [ "$#" -eq 1 ] || die "--help takes no additional arguments"
        usage
        exit 0
        ;;
    --switch)
        switch_requested=1
        ;;
    --different-ip|--switch-only)
        selection_args+=("$1")
        ;;
    --p50-below|--mean-below)
        [ "$#" -ge 2 ] || die "$1 requires a value in milliseconds"
        selection_args+=("$1" "$2")
        shift
        ;;
    *)
        die "unknown argument: $1 (see --help)"
        ;;
    esac
    shift
done
[ "$switch_requested" = "1" ] || [ "${#selection_args[@]}" -eq 0 ] \
    || die "--different-ip, --p50-below, --mean-below and --switch-only require --switch"

for command_name in date flock systemctl; do
    command -v "$command_name" >/dev/null 2>&1 \
        || die "required command is unavailable: ${command_name}"
done

if [ "$switch_requested" = "1" ]; then
    command -v python3 >/dev/null 2>&1 || die "required command is unavailable: python3"
    script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
    [ -r "${script_dir}/peer_latency/peer_guard.py" ] || die "peer_guard.py is missing"
fi

load_state=$(systemctl --user show "$SERVICE_NAME" --property=LoadState --value)
[ "$load_state" = "loaded" ] || die "${SERVICE_NAME} is not loaded"

# Do not start a check while deploy_node.sh is changing the node state.
exec 9>"$DEPLOY_LOCK_FILE"
flock -n 9 || die "a node deployment is active; its own peer check will run when ready"

# This also detects direct peer_guard invocations that are not represented by
# the systemd unit state. Never interrupt an active check or fresh deployment.
exec 8>"$PEER_GUARD_LOCK_FILE"
if ! flock -n 8; then
    [ "$switch_requested" = "0" ] || die "a peer_guard check is already active; no manual switch was performed"
    log "A peer_guard check is already active; leaving it running"
    exit 0
fi
flock -u 8
exec 8>&-
flock -u 9
exec 9>&-

if [ "$switch_requested" = "1" ]; then
    log "Requesting a forced peer disconnect, followed by peer selection and latency checks"
    # peer_guard rechecks both locks before disconnecting, closing the race after
    # the shell's preflight. It releases the deploy lock before any fresh deploy.
    exec python3 -u "${script_dir}/peer_latency/peer_guard.py" hourly --switch "${selection_args[@]}"
fi

if systemctl --user is-failed --quiet "$SERVICE_NAME"; then
    systemctl --user reset-failed "$SERVICE_NAME"
fi
systemctl --user start --no-block "$SERVICE_NAME" \
    || die "could not start ${SERVICE_NAME}"

log "Peer check started asynchronously"
log "peer_guard will decide whether to keep, switch, or fresh-deploy"
