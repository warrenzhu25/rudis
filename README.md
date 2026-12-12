<p align="center">
  <img src="docs/assets/rudis-logo.png" alt="Rudis Logo" width="120">
</p>

<h1 align="center">Rudis</h1>

<p align="center">
  <b>A thread-per-core, Redis-compatible in-memory database in Rust, built on Linux <code>io_uring</code>.</b>
</p>

<p align="center">
  <a href="https://github.com/warrenzhu25/rudis/actions/workflows/ci.yml"><img src="https://github.com/warrenzhu25/rudis/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License"></a>
  <a href="rust-toolchain.toml"><img src="https://img.shields.io/badge/rust-1.99-orange.svg" alt="Rust 1.99"></a>
</p>

<p align="center">
  <b>English</b> | <a href="README.zh-CN.md">中文</a>
</p>

---

Rudis speaks RESP2, RESP3, Redis Cluster, and Memcached text protocol, so existing Redis clients
(`redis-cli`, `redis-py`, `go-redis`, `ioredis`, `lettuce`, `valkey-glide`) work unchanged. Each CPU
core owns a shard of the keyspace and its own `io_uring` event loop — no global lock, no shared hash
table on the request path, and no `fork()` for snapshots.

> [!NOTE]
> Rudis is young (`0.2.0`) and maintained by one person. The core Redis feature set is tested hard
> against 89 Redis/Valkey TCL suites and an 8-scenario live cluster chaos harness, and now includes
> a native Kafka `9092` wire-protocol gateway (WAL-as-Segment, KIP-345/KIP-848, `franz-go` verified).
> See the full [Feature Matrix & Reference](docs/reference.md#subsystem--feature-matrix).

---

## Highlights

- **Thread-per-core, shared-nothing.** One shard per core with lock-free per-core-pair SPSC rings,
  kernel `SO_REUSEPORT` ingress, and 1,024-stripe key seqlocks for cross-shard `MGET`/`MSET`.
- **Broad Redis compatibility.** Strings, hashes (with field TTLs), lists, sets, sorted sets,
  streams & consumer groups, bitmaps, HyperLogLog, geo, `MULTI`/`EXEC`, sandboxed Lua & functions,
  pub/sub (including sharded), ACLs, TLS, client-side caching, and Memcached text on the same port.
- **Zero-downtime Redis / Valkey migration.** Zero-disk streaming incremental RDB loading
  (**658.9 MB/s**, **1.06× Dragonfly**, **0.39 ms** cutover;
  [Migration Guide](docs/migration-from-redis.md)), plus `rdb-skip-unsupported-modules` for Redis
  Stack.
- **High-speed persistence & HA.** Fork-less RDB, AOF, `PSYNC2`, native per-shard `DFLY FLOW`
  parallel replication (**789.5 MiB/s** on 1M × 512 B), built-in 1M+2R Sentinel-compatible HA, and
  Redis Cluster with live atomic slot migration (ASM).
- **Memory efficiency & adaptive compression.** 40-byte entries (`CompactKey` 24 B + `CompactStr`
  16 B) with pure-Rust adaptive LZF string compression (**−80.8% `used_memory`**, **−66.0% RSS** on
  1 KiB JSON).
- **Zero-config gray-failure self-healing.** Hardware-aware Auto-Config (`SMT`/NUMA/IRQ/cgroup) and
  zero-hot-path `AUTOTUNE` + `TS.*` self-monitoring running on a dedicated low-priority
  `rudis-autotune` OS thread (off Shard 0's `io_uring` loop), with `USER_OVERRIDDEN_PARAMS`
  override protection and symmetric recovery (protect-master slow-replica disconnect, per-core
  hypervisor CPU steal `sched_setaffinity` avoidance, and slow-disk `no-appendfsync-on-rewrite`
  auto-reverted after 60 s healthy disk).
- **Unified Kafka gateway + Chunked NVMe/S3 Tiering.** Native Kafka wire-protocol gateway
  (`--kafka-port 9092`, `--kafka-per-shard-ports`, RecordBatch v2 + CRC32C + LZ4, Idempotent
  Producer dedup, EOS transactions with `READ_COMMITTED` LSO barrier + `KTXN` WAL, Multi-Replica
  `acks=-1`, KIP-848 two-phase sticky rebalance + epoch fencing, 3-phase async log compaction with
  atomic `KCMP` WAL & `delete.retention.ms`, 64-shard lock-free `HotPartitionTracker` skew
  detection + Produce micro-batch coalescing + Ops MCP hotspot alerts, zero-spin `BlockHub`
  long-poll, live Redis Stream & Durable Pub/Sub interop) with immutable chunked `O_DIRECT` NVMe
  tiering (**4.35M msgs/s Produce** / **5.74M msgs/s Fetch** on 4 cores — **3.08× / 5.74×** vs.
  official Apache Iggy `v0.10.0`; **10.90M msgs/s Fetch** on 8 cores; **1.63×–2.83×** vs. Dragonfly
  `v2.1` on NVMe tiered KV) and zero-dependency AWS SigV4 S3 backup/archival (`--s3-snapshot-uri`).
- **Built-in TSDB v2 & 3-in-1 Observability (Metrics + Logs + Traces).** 32-shard Gorilla-compressed
  TSDB (11.8× compression, 2-level label index, reverse single-chunk instant lookup, cardinality
  limits with HTTP `429`, **Top-K cardinality diagnostics**, idle-series GC) + `hash(trace_id)`
  colocated Spans & Logs speaking native **OTLP** (HTTP JSON/Protobuf+gzip/chunked + pure-Rust gRPC
  `:4317` with RFC 7541 HPACK & HTTP/2 `CONTINUATION`, verified with official OpenTelemetry Go SDK),
  **Prometheus Remote Write / PromQL**, **Grafana Loki**, **Grafana Tempo**, and single-call
  `/api/v1/correlate`, backed by a **2.25M events/s** binary WAL, **Trace Tail-Based Sampling**
  (100% error/slow retention + tunable healthy rate), TTL GC + async S3 cold-trace offload,
  **symmetric auto-flushed GZIP Apache Parquet v1 cold tiering across Logs, Traces & TSDB Metrics**
  (**21.1×** vs JSON, `parquet-go` verified, 512-bit Bloom filters + transparent hot-RAM/cold-Parquet
  hybrid LogQL / Tempo / TraceQL / `TS.RANGE` / `TS.MRANGE` / PromQL queries), Parquet OLAP export
  (`/api/v1/export/parquet` for DuckDB / ClickHouse), and a one-command Grafana 3-in-1 demo stack
  (`deploy/observability/`).
- **Native Database CDC (PostgreSQL & MySQL).** Zero-middleware `CDC.*` engine (`src/cdc.rs`)
  speaking PostgreSQL `pgoutput` v1 and MySQL v10 Row-Based Binlog v4 (both with **native `rustls`
  TLS** `sslmode=require|verify-ca|verify-full` + `sslrootcert` and **`SNAPSHOT yes`** initial table
  snapshots, plus MySQL 8 **`caching_sha2_password`**, `COM_BINLOG_DUMP`, and `COLUMNS` mapping)
  over a shared `CdcChange` IR with transaction-level pipelined loopback apply (**90,840 rows/s**
  sustained), `MODE hash | invalidate`, `CDC.WAIT` read-your-writes consistency, and atomic LSN
  checkpoint resume.
- **Built-in Ops MCP & Runtime Guards.** Native 7-tool Ops Model Context Protocol server
  (`src/mcp.rs`; [3-Minute Ops MCP Guide](docs/ops-mcp-guide.md)) exposing zero-hop diagnostics and
  allowlisted `dry_run`-by-default remediation via RESP (`MCP.TOOLS`/`MCP.CALL`/`MCP.RPC`),
  Streamable HTTP (`POST /mcp` on `--metrics-port`), and zero-dependency
  `scripts/rudis_mcp_stdio.py` (Claude Desktop, Gemini CLI, Cursor, Windsurf), alongside
  `max-new-conns-per-sec` connection-storm rate limiting and `max-keys-scan-limit` O(N) `KEYS`
  scan guards.
- **Native Lakehouse Query Accelerator (`LH.*`, `--features lakehouse-sql`).** Zero-dependency
  Delta Lake (`_delta_log/*.json`) & Apache Iceberg (`metadata.json` / REST Catalog + Avro OCF)
  accelerator (`src/lakehouse.rs`) with SQL subset pruning, Parquet column projection, 3-tier
  snapshot-aware cache (**209 µs** L1 inline fast path vs. **2,880 µs** cold = **13.8× speedup**),
  and `LH.MATERIALIZE` incremental Redis Hash materialization; opt-in `--features lakehouse-sql`
  (`src/lakehouse_sql.rs`) adds Apache DataFusion 54 on an isolated 2-thread Tokio pool + 256 MiB
  `GreedyMemoryPool` for multi-table `JOIN` / `WITH` CTEs and ZSTD/Snappy/Dictionary Parquet.
- **Rudis Serverless Mode (`TENANT.*`, Upstash REST, Scale-to-Zero & Online Migration).**
  4-phase multi-tenant serverless engine (`src/serverless.rs`; [Serverless Architecture Design](docs/serverless-design.md)):
  6-byte binary namespace isolation (`[0xFE, tid_be4, 0x00]`), constant-time SHA-256 Bearer auth +
  readonly RBAC, per-tenant QPS/memory quotas & lock-free metering, Upstash-compatible HTTP REST
  `POST /` & `POST /pipeline` (**35,839 cmds/sec**, `p50=2.65ms`), Scale-to-Zero segmented freeze
  with `<100ms` lazy hydration (**7.44 ms** for 500 keys) & Single-Flight cold-start hold queue,
  shared group-commit `RWL1`+CRC32 WAL + atomic `lease.json` Fencing Epoch + sub-second
  `TENANT.TAKEOVER` (**3.00 ms RTO**, **RPO=0**), and 3-phase online zero-downtime
  **`TENANT.MIGRATE`** with non-blocking chunked big-key streaming (`43.4 ms` total, **`1.46 ms`
  cutover**) + HTTP `307 Temporary Redirect` (`X-Rudis-Owner`).
- **One-command DX & K8s Operator.** Built-in `rudis doctor` / `rudis support-bundle`, one-command
  `docker compose -f docker-compose.dev.yml up` (Rudis + Kafka + MinIO S3 + Prometheus + Grafana),
  Homebrew formula (`deploy/homebrew/rudis.rb`), and a minimalist single-CRD Kubernetes Operator
  (`deploy/k8s/operator/`).

---

## Quick Start

### Docker (multi-arch `amd64` / `arm64`)

```bash
docker run --rm -p 127.0.0.1:6379:6379 -p 127.0.0.1:9121:9121 ghcr.io/warrenzhu25/rudis:v0.2.0
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
```

This quick start runs on **epoll**: Docker's default seccomp profile blocks `io_uring`, and the image
disables protected mode, so publish the port beyond `127.0.0.1` only after setting a password. To run on
`io_uring` in Docker on a Linux host, allow the three `io_uring` syscalls with the bundled profile and
raise the locked-memory limit:

```bash
curl -LO https://raw.githubusercontent.com/warrenzhu25/rudis/main/deploy/seccomp/rudis-io-uring.json
docker run --rm -p 127.0.0.1:6379:6379 \
  --security-opt seccomp=rudis-io-uring.json --ulimit memlock=-1 \
  ghcr.io/warrenzhu25/rudis:v0.2.0
redis-cli -p 6379 INFO server | grep multiplexing_api   # io_uring or epoll
```

Docker Desktop on macOS/Windows may block `io_uring` inside its VM regardless of the profile. Benchmark
the native binary rather than a container; see
[`docs/reference.md`](docs/reference.md#io_uring-in-containers-and-kubernetes) for Kubernetes.

### Prebuilt Linux Binaries (`x86_64` / `aarch64`)

Download from [GitHub Releases](https://github.com/warrenzhu25/rudis/releases/latest):

```bash
tar xzf rudis-v0.2.0-x86_64-linux-gnu.tar.gz && cd rudis-v0.2.0-x86_64-linux-gnu
./rudis --port 6379
```

### Build from Source

```bash
git clone https://github.com/warrenzhu25/rudis.git && cd rudis
cargo build --release
./target/release/rudis --port 6379
```

> **Notes:**
> - **Durability defaults:** The native binary enables Redis's default RDB schedule (`save 3600 1 300 100 60 10000`) with `appendonly no` (pass `--aof true` for `appendfsync everysec`, up to ~1 s of writes at risk on hard crash). The Docker image sets `--aof true` (`appendfsync everysec`) by default.
> - **Scripting & I/O:** Multi-key Lua scripts across shards return `CROSSSLOT` under Cluster mode or `--cross-shard-strict` (use `{hash_tags}` or `--threads 1`). On Linux, Rudis uses `io_uring` by default and falls back to `epoll` where `io_uring` is unavailable; `INFO server` reports the active backend as `multiplexing_api`.
> - **Quick local benchmark:** Run `./scripts/quick_compare.sh` to auto-detect your CPU count and compare Rudis against any locally installed Redis/Valkey/Dragonfly using standard `memtier_benchmark`.

---

## Architecture

<p align="center">
  <img src="docs/assets/rudis-architecture.png" alt="Rudis Thread-per-Core Architecture" width="100%">
</p>

Each core runs an independent Monoio `io_uring` reactor owning its `DashTable` shard, Lua VM, and
optional HNSW/NVMe tiering state. Cross-shard requests traverse lock-free per-core-pair SPSC rings
without a global lock.

---

## Benchmarks

16 physical cores (`0-15` on a 32-physical-core Linux VM), 64 connections, 1 KB values, `memtier_benchmark`
(medians of 3 interleaved 5 s rounds via
[`scripts/benchmark_multicore_suite.py`](scripts/benchmark_multicore_suite.py)):

| Workload (16 cores) | Rudis | Dragonfly v2.1 | Valkey 9.2.0 | Rudis vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: |
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, no pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, no pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 random keys, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | +141.2% |
| `DEL` 10 random keys, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | +111.1% |

- **Engine flags:** Rudis `--threads 16`; Dragonfly `--proactor_threads=16 --cache_mode=false`; Valkey
  `--io-threads 16 --io-threads-do-reads yes`, persistence off. All bound to `127.0.0.1`, server and client on
  disjoint physical cores of the same VM. Single-host numbers; your hardware and workload will differ.
- **Memory (1M × 1 KiB random values):** **1,142 B/key** (−15% vs. Valkey 9.2.0's 1,346 B/key, within 2.3% of Dragonfly's 1,116 B/key); with adaptive LZF on 1 KiB JSON: **−80.8% `used_memory` / −66.0% RSS**.
- **Migration & Replication:** Live Valkey → Rudis streaming RDB at **658.9 MB/s** (**0.39 ms** cutover; vs. Dragonfly 620.0 MB/s / 29.2 ms); native Rudis↔Rudis `DFLY FLOW` parallel sync at **789.5 MiB/s**.
- **Where Valkey / Dragonfly lead (trade-offs):** At 8 cores without pipelining, Valkey 9.2 beats Rudis on unpipelined `SET` and 10-key `DEL` (single main thread avoids cross-shard hops); on 32 B incompressible values, Rudis uses ~6 B/key more RSS than Valkey (95 B vs. 89 B) and ~8 B/key more than Dragonfly (87 B); cross-shard Lua scripts require `{hash_tags}`.
- **Reproduce yourself:**
  ```bash
  # 16-core throughput (full report: docs/benchmark_multicore_results.md)
  python3 scripts/benchmark_multicore_suite.py
  # Live Valkey -> Rudis zero-downtime migration (docs/migration-from-redis.md)
  python3 scripts/test_valkey_migration.py --rudis-bin target/release/rudis --valkey-bin /path/to/valkey-server
  # 8-scenario cluster chaos suite (36s, zero root)
  python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
  ```

---

## How It's Tested

- **89 unmodified Redis/Valkey TCL suites** gate every merge via [`scripts/ci_local.sh`](scripts/ci_local.sh)
  (and core suites on every GitHub Actions push), alongside a 7-SDK client compatibility matrix.
- **8-scenario live Cluster Chaos suite** ([`scripts/chaos_cluster.py`](scripts/chaos_cluster.py),
  36 s, nightly CI): Master `SIGKILL`, `SIGSTOP` split-brain demotion, live ASM + mid-ASM target
  `SIGKILL`, asymmetric disconnect `PSYNC2 +CONTINUE`, eviction storm, slow-replica protect-master,
  and 80 ms WAN jitter proxy — each run asserts **0 lost `WAIT 1` writes, 0 split-brain, 0 panics**.
- **Continuous cluster soak** ([`scripts/soak_continuous.sh`](scripts/soak_continuous.sh) +
  [`scripts/soak_cluster.py`](scripts/soak_cluster.py)) on a self-hosted machine (not GitHub Actions):
  it follows `main` and runs the 6-node cluster soak in 6-hour segments.
- **Fuzzing & A/B performance gate** on untrusted RESP/RDB/AOF/cluster-bus inputs and `memtier`
  throughput regressions.

---

## Documentation

| Guide | Description |
| :--- | :--- |
| **[15-Part Engineering Blog (EN \| 中文)](docs/blog/README.md)** | Single-topic deep dives (incl. Kafka, TSDB & 3-in-1 Observability) + Kindle EPUBs (`rudis-blog-*.epub`) |
| **[Grafana 3-in-1 Observability Demo](deploy/observability/README.md)** | One-command `docker compose up` with pre-configured Prometheus, Loki, Tempo & correlated dashboard |
| **[10-Part Source Code Reading & Audit Guide (中文)](docs/source-guide/README.md)** | Line-by-line Rust walkthroughs, syntax lessons, risk audits & Kindle EPUB |
| **[Zero-Downtime Migration from Redis / Valkey](docs/migration-from-redis.md)** | Step-by-step live replication cutover and verification |
| **[Configuration, Deployment & Feature Matrix](docs/reference.md)** | Full CLI flags, `rudis.conf`, systemd/Docker/K8s/Helm, design decisions, and TCL compatibility |
| **[Operations & Built-in HA](docs/operations.md)** | 1M+2R Sentinel-compatible HA (`scripts/setup_ha.sh`), TLS reload, Prometheus & Grafana (`deploy/monitoring/`) |
| **[Ops MCP Quickstart Guide](docs/ops-mcp-guide.md)** | 3-minute setup for Claude Desktop, Gemini CLI, Cursor & HTTP `POST /mcp` with 7 Ops diagnostic tools |
| **[AI / LLM Examples](examples/)** | Runnable HNSW semantic cache and vLLM / LMCache KV-cache benchmarks |
| **[Contributor's Map](docs/blog/13-contributing-guide-and-codebase-map.md)** | Codebase layout, adding a command end-to-end, and engineering invariants |

---

## License

MIT — see [LICENSE](LICENSE). The vendored Redis/Valkey TCL test suites in
[`tests/redis-tests/`](tests/redis-tests/NOTICE.md) keep their upstream licenses and are not part of any
Rudis build; see [NOTICE](NOTICE).
