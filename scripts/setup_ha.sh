#!/usr/bin/env bash
# Bootstrap a single-shard Rudis HA group (1 master + 2 or more replicas)
# using built-in `cluster-replica-votes yes` + Sentinel discovery API.
#
# Usage:
#   scripts/setup_ha.sh [--auth <password>] <master-host:port> <replica1-host:port> <replica2-host:port> [...]
#
# Example:
#   scripts/setup_ha.sh 127.0.0.1:7000 127.0.0.1:7001 127.0.0.1:7002
set -euo pipefail

AUTH_ARGS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --auth|-a)
            AUTH_ARGS=(-a "$2" --no-auth-warning)
            shift 2
            ;;
        -h|--help)
            sed -n '2,10p' "$0"
            exit 0
            ;;
        *)
            break
            ;;
    esac
done

if [[ $# -lt 3 ]]; then
    echo "Usage: $0 [--auth <password>] <master-host:port> <replica1-host:port> <replica2-host:port> [...]" >&2
    exit 1
fi

CLI=""
if command -v redis-cli >/dev/null 2>&1; then
    CLI="redis-cli"
elif command -v valkey-cli >/dev/null 2>&1; then
    CLI="valkey-cli"
else
    echo "Error: neither redis-cli nor valkey-cli found in PATH" >&2
    exit 1
fi

NODES=("$@")
MASTER="${NODES[0]}"
M_HOST="${MASTER%:*}"
M_PORT="${MASTER##*:}"

run_cli() {
    local addr="$1"; shift
    local h="${addr%:*}"
    local p="${addr##*:}"
    "$CLI" -h "$h" -p "$p" "${AUTH_ARGS[@]}" "$@"
}

echo "==> Checking connectivity and enabling cluster-replica-votes on all ${#NODES[@]} nodes"
for n in "${NODES[@]}"; do
    run_cli "$n" PING >/dev/null
    run_cli "$n" CONFIG SET cluster-replica-votes yes >/dev/null
done

echo "==> Assigning slots 0..16383 on master $MASTER"
SLOTS_OUT=$(run_cli "$MASTER" CLUSTER SLOTS)
if [[ -z "$SLOTS_OUT" ]]; then
    run_cli "$MASTER" CLUSTER ADDSLOTSRANGE 0 16383 >/dev/null
fi
MASTER_ID=$(run_cli "$MASTER" CLUSTER MYID | tr -d '\r')
echo "    Master ID: $MASTER_ID"

echo "==> Joining replicas via CLUSTER MEET"
for n in "${NODES[@]:1}"; do
    R_HOST="${n%:*}"
    R_PORT="${n##*:}"
    run_cli "$MASTER" CLUSTER MEET "$R_HOST" "$R_PORT" >/dev/null
done

echo "==> Waiting for gossip discovery"
for _ in $(seq 1 30); do
    KNOWN=$(run_cli "$MASTER" CLUSTER INFO | awk -F: '/^cluster_known_nodes:/{gsub(/\r/,"",$2); print $2}')
    if [[ "${KNOWN:-0}" -ge "${#NODES[@]}" ]]; then
        break
    fi
    sleep 0.2
done

echo "==> Configuring replicas to follow $MASTER_ID"
for n in "${NODES[@]:1}"; do
    run_cli "$n" CLUSTER REPLICATE "$MASTER_ID" >/dev/null
done

echo "==> Verifying Sentinel discovery & quorum"
sleep 0.5
run_cli "$MASTER" SENTINEL CKQUORUM mymaster
echo "Active master: $(run_cli "$MASTER" SENTINEL GET-MASTER-ADDR-BY-NAME mymaster | tr '\n' ' ')"
echo "HA group ready! Clients can connect via:"
echo "  - Cluster-aware SDKs (CLUSTER SLOTS / MOVED)"
echo "  - Sentinel SDKs (master name: mymaster, sentinels: ${NODES[*]})"
echo "  - Load balancers polling GET /readyz/master on --metrics-port"
