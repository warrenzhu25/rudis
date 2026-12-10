> **Language:** **English** | [中文](zh-CN/14-time-series-engine-and-tsdb-protocols.md)

# Part 14: Time-Series Engine — Gorilla Compression, Inverted Label Indexing, and Prometheus/InfluxDB Protocols

*Part 14 of [How Rudis Works Internally](README.md).*

In operational monitoring, IoT telemetry, and market-data pipelines, workloads are rarely plain key-value pairs — they are **time series**: a metric name, a set of key-value **labels** (e.g., `env="prod", host="web-1"`), and an append-only stream of `(timestamp, f64)` samples.

Rudis embeds **TSDB v2** (`src/timeseries/`) directly into the binary so teams can ingest and query high-throughput metrics over **`TS.*` (RESP)**, **Prometheus Remote Write**, **InfluxDB Line Protocol**, and **PromQL** without operating a separate time-series cluster.

---

## 1. Core TSDB Concepts & Trade-Offs

Four mechanisms govern any practical time-series engine:

1. **High cardinality:** Combining dynamic labels such as `pod_id` or `user_id` can easily produce tens or hundreds of thousands of distinct series. Full-table scans on label queries collapse latency, and unbounded series creation can exhaust memory.
2. **Gorilla compression (delta-of-delta + XOR):** Facebook's VLDB 2015 Gorilla encoding shrinks each 16-byte raw sample (`i64` timestamp + `f64` value) down to **1–2 bytes** on typical telemetry by encoding timestamp second-order deltas (usually `0`, stored in 1 bit) and XORing consecutive IEEE-754 floats (stripping leading/trailing zero bits).
3. **Inverted label indexing:** Mapping `label_name=label_value` to matching series IDs turns multi-label selectors (`env="prod", service="api"`) into set intersections whose cost scales with the number of *matching* series rather than total series count.
4. **Streaming downsampling:** Maintaining rolling bucket aggregates (`TS.CREATERULE`) on the write path derives 1-minute or 1-hour rollups in constant memory per rule, avoiding periodic full-history scans.

| Dimension | RedisTimeSeries | Prometheus / VictoriaMetrics | InfluxDB / QuestDB | Rudis TSDB v2 |
|---|---|---|---|---|
| **Protocols** | `TS.*` (RESP) | Remote Write + PromQL | Line Protocol + SQL/Flux | `TS.*` + Remote Write + Line Protocol + PromQL (CNCF 23/23) |
| **Compression** | Gorilla chunks | Gorilla / Zstd chunks | Columnar + Delta/RLE | Pure-Rust Gorilla (DoD + XOR) chunks |
| **Concurrency** | Single-threaded | Multi-core | Multi-core | 32-shard lock-striped concurrent writes |
| **Persistence & Tiering** | RDB / AOF | Local TSDB blocks + object store | Local columnar + Parquet/S3 | Chunk binary WAL (`TSCH`) + async S3 cold-read fallback |
| **Best fit** | Embedded Redis metrics | Large-scale K8s monitoring | Multi-year OLAP analytics | Single-binary zero-ops, sub-ms hot queries, multi-protocol |

---

## 2. Architecture: Rudis TSDB v2 (`src/timeseries/`)

Rudis's original `timeseries` module was a single global `RwLock<BTreeMap>` holding uncompressed `VecDeque<Sample>` points for internal self-monitoring. TSDB v2 replaces it with a 32-shard, compressed, protocol-native engine:

```text
  Redis Clients (TS.ADD/MADD/RANGE)    Prometheus / Grafana Agent       Telegraf / IoT Collectors
               │                      (POST /api/v1/write Snappy)      (POST /api/v2/write)
               │                                   │                             │
               └───────────────────┬───────────────┴─────────────────────────────┘
                                   ▼
                 ┌──────────────────────────────────────────────────┐
                 │           Rudis TSDB v2 (32-Shard Engine)        │
                 │                                                  │
                 │  ┌────────────────────┐  ┌────────────────────┐  │
                 │  │ 32 Lock-Striped    │  │ 2-Level Inverted   │  │
                 │  │ TsShard            │  │ Label Index        │  │
                 │  │  ├─ active tail    │  │ by_pair[k][v]      │  │
                 │  │  ├─ Gorilla chunks │  │ + cardinality GC   │  │
                 │  │  └─ TS.CREATERULE  │  └────────────────────┘  │
                 │  └─────────┬──────────┘                          │
                 └────────────┼─────────────────────────────────────┘
                              │ Seal every 256 samples (Gorilla)
                              ▼
             ┌───────────────────────────────────────────────────┐
             │ Chunk Binary WAL (TSCH) + Async S3 Cold Fallback  │
             └───────────────────────────────────────────────────┘
```

### 2.1 32-Shard Lock Striping, Gorilla Chunks, and Reverse Instant Lookup

Series are hashed across **32 independent lock-striped shards** (`TsShard`), eliminating global write contention. Each series keeps a small `active` tail buffer and a list of immutable `SealedTsChunk` Gorilla blocks:

- New samples append to `active` in timestamp order (overwriting duplicate timestamps).
- When `active` reaches **256 samples**, a zero-dependency pure-Rust Gorilla encoder seals it into an immutable compressed chunk and resets `active`.
- Range queries (`TS.RANGE`, `TS.MRANGE`, PromQL `query_range`) prune non-overlapping chunks in $O(1)$ using each chunk's `[min_ts, max_ts]` bounds and decode only intersecting blocks.
- **Reverse single-chunk instant lookup:** Point-in-time queries (`TS.GET` and PromQL instant `/api/v1/query`) walk chunks in reverse order and decode only the single newest chunk covering the target timestamp, avoiding full-history Gorilla decoding.

### 2.2 2-Level Inverted Label Index, Cardinality Guardrails, and Idle-Series GC

Every series creation or `TS.ALTER` updates `InvertedLabelIndex`, which maintains a **2-level `by_pair` map** (`by_pair[label_name][label_value] -> series set`) alongside `by_key[label_name] -> series set`. The two-level layout lets label-value enumeration (`/api/v1/label/<name>/values`) and regex matchers (`=~`, `!~`) scan only the values belonging to that label name rather than the full index. Query evaluation intersects positive matchers first and subtracts negative matchers (`!=`, `!~`).

To protect production nodes from high-cardinality label explosions:
- **Cardinality limits:** Enforces `max_series` (default **100,000**) and `max_labels_per_series` (default **64**). HTTP ingestion endpoints return **`429 Too Many Requests`** when a limit is exceeded.
- **Idle-series retention GC:** Series that age past their retention window without new samples are automatically reclaimed and removed from the inverted label index, freeing both RAM and cardinality quota.

Streaming downsampling (`TS.CREATERULE src dst AGGREGATION avg 60000`) maintains running bucket accumulators (`sum`, `min`, `max`, `first`, `last`, `count`) on each source series and flushes completed buckets to the destination series in $O(1)$ memory per rule.

### 2.3 Chunk-Level Binary WAL & S3 Cold-Read Fallback

Each sealed Gorilla chunk is appended as a `TSCH` binary record (key, retention, labels, time bounds, compressed payload) to `rudis_ts_wal_{port}.log`. On graceful shutdown, partially filled `active` tails are flushed as sealed chunks; on restart, Shard 0 replays the WAL to rebuild series and label indices.

When `--s3-snapshot-uri` is configured, sealed chunks are uploaded asynchronously via `s3::enqueue_chunk_upload` with their `s3_key` recorded on `SealedTsChunk`. When a historical chunk's bytes have been evicted from RAM, `TS.RANGE` and PromQL queries transparently fetch and decode the Gorilla chunk from S3 (`prometheus_tsdb_s3_cold_reads_total`).

### 2.4 Zero-Dependency Prometheus, InfluxDB, and PromQL Support

Reusing `--metrics-port` (`src/telemetry.rs`, `src/timeseries/http.rs`), Rudis implements pure-Rust Snappy decompression, Protobuf wire decoding, and a recursive-descent PromQL AST (`PromExpr`):

- **Prometheus Remote Write (`POST /api/v1/write`):** Accepts Snappy-compressed Protobuf `WriteRequest` directly from Prometheus, Grafana Agent, `vmagent`, and OpenTelemetry Collector.
- **InfluxDB Line Protocol (`POST /api/v2/write`, `POST /write`):** Parses `measurement,tag=v field=1.0 [ts]` with `ns`/`us`/`ms`/`s` precision for Telegraf and IoT agents.
- **PromQL & Grafana metadata APIs:** `/api/v1/query`, `/api/v1/query_range`, `/api/v1/labels`, `/api/v1/label/<name>/values`, and `/api/v1/series` pass **23 / 23 (100%)** of the core CNCF `prometheus/compliance` test queries — covering label matchers (`=`, `!=`, `=~`, `!~`), `rate()`/`irate()`/`increase()` with counter-reset handling, `histogram_quantile()`, binary arithmetic (`*`, `/`, `+`, `-`), `by(...)`/`without(...)`, `topk`/`bottomk`, `offset`, and subqueries (`expr[range:step]` + `*_over_time`).

---

## 3. Benchmarks, Trade-Offs, and Reproduction

Measured on a 32-physical-core Linux VM (`taskset -c 0-15`, release build, `examples/tsdb_bench.rs`):

| Benchmark | Workload | Measured Result | vs. Raw 16 B/sample |
|---|---|---:|---:|
| Gorilla compression (Gauge) | 1,000,000 samples (256/chunk) | **1.36 B/sample** | **11.8× smaller** |
| Gorilla compression (Counter) | 1,000,000 samples (256/chunk) | **2.14 B/sample** | **7.5× smaller** |
| Gorilla encode throughput | 2,000,000 samples | **58.59M samples/s** | — |
| Inverted label index build | 10,000 labeled series | **37.5 ms** | — |
| Multi-label intersection (100 hits) | Across 10,000 series | **71.8 µs/query** | — |
| 8-thread ingest + live Gorilla seal | 800 series × 2,000 pts (1.6M pts) | **14.58M samples/s** | 0.11 s total |

**End-to-end HTTP API benchmark (8 cores, 500 series × 200 samples = 100K samples, 2-level `by_pair` index + reverse single-chunk lookup):**

| HTTP Workload | Throughput / P50 | P99 |
|---|---:|---:|
| InfluxDB Line Protocol ingest (`POST /api/v2/write`) | **388K samples/s** (0.26 s) | — |
| PromQL `sum(rate(http_req_total{env="prod"}[1m]))` | **0.34 ms** | **0.54 ms** |
| PromQL regex matcher `{service=~"svc_1.*"}` | **0.31 ms** | **0.50 ms** |
| 2-level `GET /api/v1/label/service/values` | **0.30 ms** | **0.44 ms** |
| Zero-decode `GET /api/v1/series` | **0.29 ms** | **0.49 ms** |

**Honest scope:** Rudis TSDB v2 is designed for high-throughput real-time ingestion, sub-millisecond hot-window queries, and single-binary operational simplicity. For multi-year petabyte-scale ad-hoc SQL/Parquet scans across billions of rows, a dedicated columnar OLAP store (ClickHouse, GreptimeDB, or QuestDB) remains the right tool.

```bash
# Unit & E2E tests (Gorilla, cardinality limits, idle GC, WAL recovery, Remote Write, InfluxDB, PromQL)
cargo test --lib timeseries
cargo test --test e2e_timeseries

# Compression, inverted index, and 8-thread ingest benchmark
cargo run --release --example tsdb_bench
```

---

*Previous: [Part 13: Contributor's Guide and Codebase Map](13-contributing-guide-and-codebase-map.md) | [Series Index](README.md) | Next: [Part 15: Unified Observability — Metrics, Logs, and Traces](15-unified-observability-metrics-logs-traces.md)*
