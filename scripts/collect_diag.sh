#!/usr/bin/env bash
# Collects a sanitized diagnostic bundle for Rudis bug reports.
# Safe to paste directly into a GitHub issue (never prints requirepass/ACL secrets).
#
# Usage:
#   ./scripts/collect_diag.sh                  # defaults to 127.0.0.1:6379
#   ./scripts/collect_diag.sh -h 127.0.0.1 -p 6379
set -euo pipefail

HOST="127.0.0.1"
PORT="6379"
RUDIS_BIN="${RUDIS_BIN:-$(command -v rudis 2>/dev/null || echo ./target/release/rudis)}"
CLI_BIN="${REDIS_CLI:-$(command -v redis-cli 2>/dev/null || command -v valkey-cli 2>/dev/null || true)}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--host) HOST="$2"; shift 2 ;;
    -p|--port) PORT="$2"; shift 2 ;;
    *) echo "Usage: $0 [-h HOST] [-p PORT]" >&2; exit 1 ;;
  esac
done

echo "=== Rudis Diagnostic Report ==="
echo "timestamp_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "uname:         $(uname -a)"
echo "cpus:          $(nproc 2>/dev/null || echo unknown)"
echo "ulimit_nofile: $(ulimit -n 2>/dev/null || echo unknown)"
echo "ulimit_memlock:$(ulimit -l 2>/dev/null || echo unknown)"
if [[ -r /proc/sys/kernel/io_uring_disabled ]]; then
  echo "io_uring_disabled: $(cat /proc/sys/kernel/io_uring_disabled)"
fi
if [[ -r /sys/kernel/mm/transparent_hugepage/enabled ]]; then
  echo "thp:           $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
fi
if [[ -x "${RUDIS_BIN}" ]]; then
  echo "binary:        $("${RUDIS_BIN}" --version 2>&1 | head -n 1)"
fi

if [[ -n "${CLI_BIN}" ]]; then
  echo ""
  echo "=== INFO server / memory / stats / errorstats (${HOST}:${PORT}) ==="
  for sec in server memory stats errorstats; do
    echo "--- INFO ${sec} ---"
    "${CLI_BIN}" -h "${HOST}" -p "${PORT}" INFO "${sec}" 2>&1 | grep -vE "^(requirepass|masterauth)" || true
  done
else
  echo ""
  echo "(redis-cli / valkey-cli not found in PATH; skipped live INFO query)"
fi
