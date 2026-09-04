#!/usr/bin/env bash
set -Eeuo pipefail

readonly SERVICE_NAME="hyperliquid-peer-guard.service"
readonly DEPLOY_LOCK_FILE="/tmp/hyperliquid-node-deploy.lock"
readonly PEER_GUARD_LOCK_FILE="/tmp/hyperliquid-peer-guard.lock"

usage() {
    cat <<'EOF'
Usage: check_peer_now.sh

Immediately ask peer_guard to evaluate the current live ABCI peer using its
latest complete one-minute node_ingress window. The script itself never closes
a connection or restarts the node. peer_guard decides the action from P50:

  P50 <= 165ms             keep the current peer
  165ms < P50 <= 30000ms   switch peer and check the replacement
  P50 > 30000ms            run a full fresh deployment, warm up, and recheck

The check starts asynchronously. Follow it with:
  journalctl --user -fu hyperliquid-peer-guard.service
EOF
}

log() {
    printf '%s: %s\n' "$(date --iso-8601=seconds)" "$*"
}

die() {
    printf 'Error: %s\n' "$*" >&2
    exit 1
}

case "${1:-}" in
    "")
        ;;
    -h|--help)
        usage
        exit 0
        ;;
    *)
        die "this command takes no arguments"
        ;;
esac
[ "$#" -le 1 ] || die "this command takes no arguments"

for command_name in date flock systemctl; do
    command -v "$command_name" >/dev/null 2>&1 \
        || die "required command is unavailable: ${command_name}"
done

load_state=$(systemctl --user show "$SERVICE_NAME" --property=LoadState --value)
[ "$load_state" = "loaded" ] || die "${SERVICE_NAME} is not loaded"

# Do not start a check while deploy_node.sh is changing the node state.
exec 9>"$DEPLOY_LOCK_FILE"
flock -n 9 || die "a node deployment is active; its own peer check will run when ready"

# This also detects direct peer_guard invocations that are not represented by
# the systemd unit state. Never interrupt an active check or fresh deployment.
exec 8>"$PEER_GUARD_LOCK_FILE"
if ! flock -n 8; then
    log "A peer_guard check is already active; leaving it running"
    exit 0
fi
flock -u 8
exec 8>&-
flock -u 9
exec 9>&-

if systemctl --user is-failed --quiet "$SERVICE_NAME"; then
    systemctl --user reset-failed "$SERVICE_NAME"
fi
systemctl --user start --no-block "$SERVICE_NAME" \
    || die "could not start ${SERVICE_NAME}"

log "Peer check started asynchronously"
log "peer_guard will decide whether to keep, switch, or fresh-deploy"
