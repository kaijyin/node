#!/usr/bin/env bash
# Install the persistent parent policy and protect existing containers in place.
set -Eeuo pipefail

if [ "$(id -u)" -ne 0 ]; then
    exec sudo -n bash "${BASH_SOURCE[0]}" "$@"
fi

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
readonly SLICE=hyperliquid-noswap.slice
readonly PROJECT=hyperliquid-mainnet

if [ "$(docker info --format '{{.CgroupDriver}} {{.CgroupVersion}}')" != "systemd 2" ]; then
    printf 'No-swap policy requires Docker with systemd and cgroup v2\n' >&2
    exit 1
fi

install -m 0644 "${SCRIPT_DIR}/systemd/${SLICE}" "/etc/systemd/system/${SLICE}"

# Containers created before cgroup_parent was configured keep their old scope.
# Explicit /etc drop-ins survive docker restart. set-property alone only writes
# to /run for transient Docker scopes, so it does not survive their recreation.
scopes=()
for service in node orderbook; do
    containers=$(docker ps --all --quiet --no-trunc \
        --filter "label=com.docker.compose.project=${PROJECT}" \
        --filter "label=com.docker.compose.service=${service}")
    while IFS= read -r container; do
        [ -n "$container" ] || continue
        if ! [[ "$container" =~ ^[0-9a-f]{64}$ ]]; then
            printf 'Unexpected container ID: %s\n' "$container" >&2
            exit 1
        fi
        parent=$(docker inspect --format '{{.HostConfig.CgroupParent}}' "$container")
        [ "$parent" != "$SLICE" ] || continue
        scope="docker-${container}.scope"
        install -d -m 0755 "/etc/systemd/system/${scope}.d"
        printf '[Scope]\nMemorySwapMax=0\n' >"/etc/systemd/system/${scope}.d/20-no-swap.conf"
        chmod 0644 "/etc/systemd/system/${scope}.d/20-no-swap.conf"
        scopes+=("$scope")
    done <<<"$containers"
done

systemctl daemon-reload
systemctl enable --now "$SLICE"
for scope in "${scopes[@]}"; do
    if systemctl is-active --quiet "$scope"; then
        systemctl set-property --runtime "$scope" MemorySwapMax=0
        group=$(systemctl show --property=ControlGroup --value "$scope")
        [ "$(cat "/sys/fs/cgroup${group}/memory.swap.max")" = 0 ]
        printf '%s: memory.swap.max=0 (persistent scope drop-in)\n' "$scope"
    fi
done
group=$(systemctl show --property=ControlGroup --value "$SLICE")
[ "$(cat "/sys/fs/cgroup${group}/memory.swap.max")" = 0 ]
printf '%s: memory.swap.max=0 (parent for future containers)\n' "$SLICE"
