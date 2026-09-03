#!/usr/bin/env bash
set -u

# Keep hl-visor out of PID 1's command line.  hl-visor searches /proc for its
# own binary name and otherwise mistakes Docker's init wrapper for a duplicate
# process.  This wrapper also waits for (and therefore reaps) the visor child.
child_pid=""

forward_signal() {
    local signal_name="$1"
    if [ -n "$child_pid" ]; then
        kill -s "$signal_name" "$child_pid" 2>/dev/null || true
    fi
}

trap 'forward_signal TERM' TERM
trap 'forward_signal INT' INT
trap 'forward_signal HUP' HUP

/home/hluser/hl-visor run-non-validator "$@" &
child_pid=$!

while kill -0 "$child_pid" 2>/dev/null; do
    wait "$child_pid"
    child_status=$?
done

wait "$child_pid" 2>/dev/null
child_status=${child_status:-$?}
exit "$child_status"
