#!/bin/bash
#
# Select optimal Hyperliquid Mainnet seed nodes by testing latency and stability.
# Outputs the best nodes and optionally writes override_gossip_config.json.
#

set -euo pipefail

API_URL="https://api.hyperliquid.xyz/info"
PING_COUNT=10
GOSSIP_PORT=4001
TOP_N=3
OUTPUT_FILE=""
# 15-minute mean node_ingress < 165ms, ordered by mean ascending.
RESERVED_PEER_IPS=(
    "13.193.242.113"
    "13.196.40.155"
    "52.196.104.31"
    "13.115.55.131"
    "88.216.188.14"
    "47.74.35.125"
    "18.178.238.234"
)

usage() {
    echo "Usage: $0 [-n top_n] [-c ping_count] [-o output_file]"
    echo "  -n  Number of best nodes to select (default: $TOP_N)"
    echo "  -c  Ping count per node (default: $PING_COUNT)"
    echo "  -o  Write result to override_gossip_config.json path"
    exit 1
}

while getopts "n:c:o:h" opt; do
    case $opt in
        n) TOP_N=$OPTARG ;;
        c) PING_COUNT=$OPTARG ;;
        o) OUTPUT_FILE=$OPTARG ;;
        h) usage ;;
        *) usage ;;
    esac
done

echo "=== Fetching available seed nodes from API ==="
RESPONSE=$(curl -sf -X POST --header "Content-Type: application/json" \
    --data '{"type":"gossipRootIps"}' "$API_URL")

if [ -z "$RESPONSE" ]; then
    echo "Error: Failed to fetch seed nodes from API"
    exit 1
fi

IPS=$(echo "$RESPONSE" | jq -r '.[] | if type == "object" then .Ip // empty else . end' 2>/dev/null)

if [ -z "$IPS" ]; then
    # Try alternate response format
    IPS=$(echo "$RESPONSE" | jq -r '.[]' 2>/dev/null)
fi

if [ -z "$IPS" ]; then
    echo "Error: No IPs parsed from API response"
    echo "Raw response: $RESPONSE"
    exit 1
fi

NODE_COUNT=$(echo "$IPS" | wc -l)
echo "Found $NODE_COUNT seed nodes"
echo ""

RESULTS_FILE=$(mktemp)
trap "rm -f $RESULTS_FILE" EXIT

echo "=== Testing nodes (ping x${PING_COUNT} + port ${GOSSIP_PORT} check) ==="
echo ""
printf "%-18s %8s %8s %8s %6s %7s\n" "IP" "AVG(ms)" "MIN(ms)" "LOSS(%)" "PORT" "SCORE"
printf "%-18s %8s %8s %8s %6s %7s\n" "---" "---" "---" "---" "---" "---"

test_node() {
    local ip=$1
    local avg="N/A"
    local min="N/A"
    local loss="100"
    local port_ok="NO"
    local score=99999

    # ICMP ping test
    ping_output=$(ping -c "$PING_COUNT" -W 2 -q "$ip" 2>/dev/null) || true

    if echo "$ping_output" | grep -q "rtt"; then
        avg=$(echo "$ping_output" | tail -1 | awk -F'/' '{printf "%.1f", $5}')
        min=$(echo "$ping_output" | tail -1 | awk -F'/' '{printf "%.1f", $4}')
        loss=$(echo "$ping_output" | grep -oP '\d+(?=% packet loss)')
    fi

    # TCP port connectivity + latency test (gossip port 4001)
    # Many nodes block ICMP, so use TCP handshake time as fallback latency
    local tcp_times=()
    for i in $(seq 1 3); do
        tcp_ms=$(timeout 3 bash -c "
            start=\$(date +%s%N)
            echo >/dev/tcp/$ip/$GOSSIP_PORT 2>/dev/null && \
            end=\$(date +%s%N) && \
            echo \$(( (end - start) / 1000000 ))
        " 2>/dev/null) || true
        if [ -n "$tcp_ms" ]; then
            tcp_times+=("$tcp_ms")
        fi
    done

    if [ ${#tcp_times[@]} -gt 0 ]; then
        port_ok="OK"
        # If ICMP ping failed, use TCP latency instead
        if [ "$avg" = "N/A" ]; then
            local tcp_sum=0
            local tcp_min=99999
            for t in "${tcp_times[@]}"; do
                tcp_sum=$((tcp_sum + t))
                if [ "$t" -lt "$tcp_min" ]; then
                    tcp_min=$t
                fi
            done
            avg=$(awk "BEGIN {printf \"%.1f\", $tcp_sum / ${#tcp_times[@]}}")
            min=$(printf "%.1f" "$tcp_min")
            loss=$(awk "BEGIN {printf \"%d\", (1 - ${#tcp_times[@]} / 3) * 100}")
        fi
    fi

    # Calculate score: lower is better
    # score = avg_latency * (1 + loss/100) + port_penalty
    if [ "$avg" != "N/A" ]; then
        port_penalty=0
        if [ "$port_ok" = "NO" ]; then
            port_penalty=500
        fi
        score=$(awk "BEGIN {printf \"%.1f\", $avg * (1 + $loss/100) + $port_penalty}")
    fi

    printf "%-18s %8s %8s %8s %6s %7s\n" "$ip" "$avg" "$min" "$loss" "$port_ok" "$score"
    echo "$score $ip $avg $min $loss $port_ok" >> "$RESULTS_FILE"
}

for ip in $IPS; do
    test_node "$ip" &
    # Limit parallel jobs to 20
    while [ "$(jobs -r | wc -l)" -ge 20 ]; do
        wait -n 2>/dev/null || true
    done
done
wait

echo ""
echo "=== Top $TOP_N nodes ==="
echo ""

BEST=$(sort -n "$RESULTS_FILE" | head -n "$TOP_N")
printf "%-18s %8s %8s %8s %6s %7s\n" "IP" "AVG(ms)" "MIN(ms)" "LOSS(%)" "PORT" "SCORE"
printf "%-18s %8s %8s %8s %6s %7s\n" "---" "---" "---" "---" "---" "---"

BEST_IPS=()
while IFS= read -r line; do
    ip=$(echo "$line" | awk '{print $2}')
    avg=$(echo "$line" | awk '{print $3}')
    min=$(echo "$line" | awk '{print $4}')
    loss=$(echo "$line" | awk '{print $5}')
    port=$(echo "$line" | awk '{print $6}')
    score=$(echo "$line" | awk '{print $1}')
    printf "%-18s %8s %8s %8s %6s %7s\n" "$ip" "$avg" "$min" "$loss" "$port" "$score"
    BEST_IPS+=("$ip")
done <<< "$BEST"

# Build JSON
IP_JSON=$(printf ',{"Ip": "%s"}' "${BEST_IPS[@]}")
IP_JSON="[${IP_JSON:1}]"
RESERVED_IP_JSON=$(printf ',"%s"' "${RESERVED_PEER_IPS[@]}")
RESERVED_IP_JSON="[${RESERVED_IP_JSON:1}]"
CONFIG="{\"root_node_ips\": $IP_JSON, \"try_new_peers\": true, \"chain\": \"Mainnet\", \"reserved_peer_ips\": $RESERVED_IP_JSON}"

echo ""
echo "=== Generated config ==="
echo "$CONFIG" | jq .

if [ -n "$OUTPUT_FILE" ]; then
    echo "$CONFIG" | jq . > "$OUTPUT_FILE"
    echo ""
    echo "Written to $OUTPUT_FILE"
fi
