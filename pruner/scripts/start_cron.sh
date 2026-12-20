#!/bin/bash
set -euo pipefail
# cron does not reliably inherit the container environment. Export only the
# retention settings used by this job, including non-default Compose values.
job=$(mktemp)
trap 'rm -f "$job"' EXIT
for variable in NODE_DATA_PATH NODE_PROC_PATH NODE_RETENTION_MINUTES NODE_FILLS_RETENTION_MINUTES \
    NODE_TWAP_RETENTION_MINUTES NODE_ORDER_STATUS_RETENTION_MINUTES \
    NODE_BOOK_DIFF_RETENTION_MINUTES NODE_REPLICA_RETENTION_MINUTES \
    NODE_ABCI_RETENTION_MINUTES NODE_STREAMING_RETENTION_MINUTES NODE_MEMPOOL_RETENTION_MINUTES \
    MARKET_DATA_PATH MARKET_DATA_RETENTION_DAYS MARKET_DATA_RETENTION_COIN_DAYS \
    MARKET_DATA_RETENTION_ADDRESS_DAYS MARKET_DATA_RETENTION_ADDRESS_DAYS_FILE \
    MARKET_DATA_XYZ_KEEP_COINS; do
    value=${!variable-}
    [ -n "$value" ] || continue
    if [[ "$value" == *$'\n'* || "$value" == *$'\r'* || "$value" == *'"'* || "$value" == *'\'* ]]; then
        printf 'Invalid cron environment value for %s\n' "$variable" >&2
        exit 2
    fi
    printf '%s="%s"\n' "$variable" "$value" >> "$job"
done
cat /etc/cron.d/prune >> "$job"
crontab "$job"
rm -f "$job"
trap - EXIT
exec /usr/sbin/cron -f -L 15
