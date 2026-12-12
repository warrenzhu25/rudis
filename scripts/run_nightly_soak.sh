#!/usr/bin/env bash
set -euo pipefail

# Unattended nightly soak runner:
#   1) 3-way Rudis vs Dragonfly vs Valkey comparative soak (4 phases)
#   2) Rudis full-stack multi-scenario chaos soak (Collections, Lua/TX,
#      Full-Text Search + HNSW Vector + JSON, TSDB + Bloom + HLL,
#      Serverless HTTP + Scale-to-Zero, BGSAVE + Connection Churn)
#
# Uses SERVER_CPUS=0-7 and CLIENT_CPUS=8-15 (disjoint from any continuous
# cluster soak daemon pinned to higher cores).

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_BASE="${SOAK_OUT_DIR:-/tmp/rudis-nightly-soak}/${STAMP}"
COMPARE_SECS="${SOAK_COMPARE_SECS:-120}"
FULLSTACK_SECS="${SOAK_FULLSTACK_SECS:-300}"

mkdir -p "${OUT_BASE}"
cd "${REPO_DIR}"

echo "[nightly-soak] Building release binary..."
cargo build --release

echo "[nightly-soak] Running 3-way Rudis vs Dragonfly vs Valkey soak (${COMPARE_SECS}s/phase)..."
python3 scripts/soak_vs_dragonfly_valkey.py \
  --duration-per-phase "${COMPARE_SECS}" \
  --threads 8 \
  --server-cpus "${SERVER_CPUS:-0-7}" \
  --client-cpus "${CLIENT_CPUS:-8-15}" \
  --base-port "${SOAK_COMPARE_PORT:-16379}" \
  --out-dir "${OUT_BASE}/compare"

echo "[nightly-soak] Running Rudis full-stack multi-scenario chaos soak (${FULLSTACK_SECS}s)..."
python3 scripts/soak_full_scenarios.py \
  --duration "${FULLSTACK_SECS}" \
  --threads 8 \
  --server-cpus "${SERVER_CPUS:-0-7}" \
  --base-port "${SOAK_FULLSTACK_PORT:-16479}" \
  --out-dir "${OUT_BASE}/fullstack"

echo "[nightly-soak] COMPLETE -> ${OUT_BASE}"
