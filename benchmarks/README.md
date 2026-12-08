# Turnkey Standard Benchmark Suite

This directory provides a zero-hardcoded-path, industry-standard benchmark suite so anyone can independently reproduce fair head-to-head comparisons across **Rudis**, **Valkey**, **Redis 8**, and **Dragonfly**.

## 1. Quick Start — Docker Mode (Zero Local Setup)

Pulls official upstream images (`ghcr.io/warrenzhu25/rudis:latest`, `valkey/valkey:8`, `redis:8`, `docker.dragonflydb.io/dragonflydb/dragonfly:latest`, and `redislabs/memtier_benchmark:latest`) and runs every engine one at a time against the exact same `memtier_benchmark` workloads:

```bash
./benchmarks/run_standard_memtier.sh --mode docker --threads 8 --test-time 15
```

## 2. Native Mode (Local Binaries + CPU Pinning)

If you already have native binaries installed (or compiled locally) and want strict `taskset` core isolation between server and client:

```bash
RUDIS_BIN=./target/release/rudis \
VALKEY_BIN=/path/to/valkey-server \
REDIS_BIN=/path/to/redis-server \
DRAGONFLY_BIN=/path/to/dragonfly \
MEMTIER_BIN=/path/to/memtier_benchmark \
./benchmarks/run_standard_memtier.sh \
  --mode native \
  --threads 8 \
  --server-cpus 8-15 \
  --client-cpus 0-7 \
  --test-time 15
```

Any engine whose binary is not found is skipped cleanly.

## 3. Standard Workloads Included

1. **`cache_1to10_1kb_p16`** — `1:10` SET:GET, 1 KB, pipeline 16, uniform 200K keys (classic read-heavy cache).
2. **`cache_skewed_1to10_256b_p16`** — `1:10` SET:GET, 256 B, pipeline 16, Gaussian skewed distribution (`--key-pattern=G:G --key-stddev=10000`).
3. **`mixed_1to1_1kb_p16`** — `1:1` SET:GET, 1 KB, pipeline 16, uniform 200K keys (write-heavy mixed).
4. **`low_latency_p1_256b`** — `1:10` SET:GET, 256 B, **pipeline 1** (unpipelined low-latency RTT).
5. **`set_100_64b_p16`** — `100%` SET, 64 B, pipeline 16, 500K keys.
6. **`get_100_64b_p16`** — `100%` GET, 64 B, pipeline 16, 500K keys.

Results are saved as structured JSON (default: `docs/benchmarks/results/standard_memtier_results.json`) along with a Markdown comparison table printed to stdout.
