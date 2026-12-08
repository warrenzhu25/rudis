#!/usr/bin/env bash
# Auto-detects host CPU count, splits cores evenly between server and client,
# and runs a fair standard memtier_benchmark comparison against whichever
# engines are available on this machine (Rudis, Valkey, Redis, Dragonfly).
#
# Usage:
#   ./scripts/quick_compare.sh
#   TEST_TIME=15 ./scripts/quick_compare.sh
#   VALKEY_BIN=/path/to/valkey-server DRAGONFLY_BIN=/path/to/dragonfly ./scripts/quick_compare.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

TOTAL_CPUS="$(nproc 2>/dev/null || echo 4)"
if (( TOTAL_CPUS < 2 )); then
  THREADS=1
  SERVER_CPUS=""
  CLIENT_CPUS=""
else
  HALF=$(( TOTAL_CPUS / 2 ))
  # Cap default benchmark threads at 8 for predictable local comparison
  if (( HALF > 8 )); then
    THREADS=8
  else
    THREADS="${HALF}"
  fi
  SERVER_CPUS="0-$(( THREADS - 1 ))"
  CLIENT_CPUS="${THREADS}-$(( THREADS * 2 - 1 ))"
fi

TEST_TIME="${TEST_TIME:-10}"
echo "Detected ${TOTAL_CPUS} logical CPUs -> running ${THREADS} server threads"
if [[ -n "${SERVER_CPUS}" ]]; then
  echo "CPU pinning: server=[${SERVER_CPUS}], client=[${CLIENT_CPUS}]"
fi

ARGS=(
  --mode native
  --threads "${THREADS}"
  --client-threads "${THREADS}"
  --clients-per-thread 8
  --test-time "${TEST_TIME}"
  --output "${TMPDIR:-/tmp}/rudis_quick_compare.json"
)
if [[ -n "${SERVER_CPUS}" ]]; then
  ARGS+=(--server-cpus "${SERVER_CPUS}" --client-cpus "${CLIENT_CPUS}")
fi

exec "${REPO_ROOT}/benchmarks/run_standard_memtier.sh" "${ARGS[@]}" "$@"
