> **Language:** **English** | [中文](zh-CN/15-unified-observability-metrics-logs-traces.md)

# Part 15: Unified Observability — Colocating Metrics, Logs, and Traces in One Binary

*Part 15 of [How Rudis Works Internally](README.md).*

Production incident triage relies on three telemetry signals: **Metrics** (aggregated curves to detect anomalies), **Traces** (distributed span trees to pinpoint slow or failing hops), and **Logs** (discrete events to explain why a hop failed). Operating separate Prometheus/Thanos, Loki/ELK, and Tempo/Jaeger clusters multiplies infrastructure overhead and forces engineers to jump between tools with copied timestamps and `trace_id`s.

Rudis implements a native **3-in-1 observability engine** (`src/observability/`) colocated with its TSDB v2 engine — speaking **OTLP** (HTTP & gRPC), **Prometheus**, **Grafana Loki**, and **Grafana Tempo** out of a single binary while keeping the `monoio` hot path free of heavy SQL/OLAP runtimes.

---

## 1. Architectural Choice: Keeping Heavy OLAP Out of the `monoio` Main Process

Recent Rust observability systems such as OpenObserve and GreptimeDB embed **Apache Arrow / DataFusion** on top of multi-threaded **`tokio`**. Rudis deliberately keeps DataFusion out of the main process for two reasons:

1. **Runtime isolation:** Rudis runs on single-threaded `monoio` (`io_uring`) per core. Embedding a work-stealing `tokio` + DataFusion runtime would run two competing schedulers in one process and pull in hundreds of crates.
2. **Separating real-time triage from ad-hoc analytics:** Over 90% of live incident triage correlates along fixed keys (`trace_id` → spans + logs + service metrics in the trace time window), which direct Rust indexing resolves in tens of microseconds. For the remaining ad-hoc cross-day SQL analytics, Rudis exports standard **Apache Parquet v1** files directly to **DuckDB** or **ClickHouse** without bloating the serving binary.

| Dimension | Grafana Stack (Prom + Loki + Tempo) | OpenObserve | Rudis Unified Observability |
|---|---|---|---|
| **Deployment & RSS** | 3+ separate clusters, hundreds of MB–GB | Rust + S3 Parquet | **Single binary (~30 MB RSS), zero extra runtime** |
| **`trace_id` correlation** | Cross-cluster fan-out | Cross-table index join | **Single-shard zero-hop `hash(trace_id)` (~70 µs)** |
| **WAL throughput** | Per-system disks | Batched object-store writes | **2.25M events/s (`64 KiB BufWriter`)** |
| **OTLP ingest** | HTTP + gRPC (`:4317`) | HTTP + gRPC (`:4317`) | **HTTP Protobuf/JSON + Gzip (`:9121`) + pure-Rust gRPC (`:4317`)** |
| **Cold tier & OLAP** | Separate object-store backends | S3 Parquet | **Async S3 `OBSB` cold read + pure-Rust Parquet v1 export** |

---

## 2. Partitioning Design: `hash(trace_id)` Colocation

In a shared-nothing engine, partition-key selection determines both correlation speed and hot-spot resistance:

```text
   OTLP / Prometheus / Influx / Loki Ingest (--metrics-port / --otlp-grpc-port 4317)
   ├─ /v1/traces ───────────────────────┐
   ├─ /v1/logs & /loki/push (trace_id) ─┼─► hash(trace_id) % 32 ──► Single-Shard Colocation
   │                                    │    (ObsShard: traces + trace_logs)
   └─ /v1/metrics & /api/v1/write ──────┼─► hash(series_key) % 32 ──► Gorilla TSDB v2
                                        │    (TsShard + 2-level label index)
                                        ▼
                      GET /api/v1/correlate?trace_id=abc123
                      1. Single shard, zero cross-core hops -> all Spans + correlated Logs
                      2. Extract {services, [start_ms, end_ms]}
                      3. Query TSDB inverted label index for matching service metrics
```

- **Spans + correlated Logs share `hash(trace_id) % 32`:** Every span and log line carrying the same random `trace_id` lands on the same `ObsShard`, so `GET /api/v1/correlate?trace_id=...` fetches the full trace and its logs under one shard read lock with uniform distribution.
- **Metrics stay sharded by `series_key`:** Metrics are long-lived curves unrelated to a single trace; pinning all signals by `service` would create single-core hotspots on high-traffic services and scatter multi-service traces across cores.

---

## 3. Zero-Dependency Protocol & Storage Engineering

### 3.1 Pure-Rust OTLP HTTP & OTLP gRPC (`:4317`)

- **OTLP HTTP (`src/observability/http.rs`):** Zero-dependency Protobuf wire decoder supporting `ExportTraceServiceRequest`, `ExportLogsServiceRequest`, and `ExportMetricsServiceRequest` in both `application/json` and `application/x-protobuf`, with `Content-Encoding: gzip` and RFC 7230 `Transfer-Encoding: chunked`.
- **OTLP gRPC (`--otlp-grpc-port 4317`, `src/observability/grpc.rs`):** Pure-Rust **RFC 7540 HTTP/2 `h2c`** implementation with zero `tonic`/`h2` crates, supporting multi-frame **`CONTINUATION` header reassembly**, an **RFC 7541 byte-size-bounded HPACK dynamic table** (with static table and Huffman decoding), and `grpc-encoding: gzip`.
- Verified end-to-end with the official **OpenTelemetry Go SDK `v1.48.0`** (`otlptracegrpc`, `otlptracehttp`, `otlpmetrichttp`, `otlploghttp`).

### 3.2 Buffered WAL, Async S3 Cold-Trace Offload, and Pure-Rust Parquet v1 Export

1. **64 KiB `BufWriter<File>` binary WAL (99.8× faster):** Replacing per-event `open/write/close` (22.5K events/s) with a persistent 64 KiB buffered WAL appending `OBSS` (Span) and `OBSL` (Log) frames lifted durable ingest to **2.25M events/s**, with sequential replay on startup.
2. **TTL retention GC (`RUDIS_OBS_RETENTION_SECS`, default 24h):** Bounds in-memory hot-window size per shard.
3. **Async S3 `OBSB` cold-trace offload (off Shard 0):** When S3 is configured, evicted traces and their correlated logs are serialized into compact `OBSB` archive bundles and uploaded asynchronously off Shard 0's `io_uring` event loop (`obs/traces/{trace_id}.bin`), keeping a lightweight `cold_trace_index` in memory. Tempo `GET /api/traces/{id}` and `GET /api/v1/correlate` transparently fetch and decode cold traces from S3.
4. **Zero-dependency pure-Rust Apache Parquet v1 exporter (`src/parquet_export.rs`):** Generates spec-compliant `.parquet` files (`PAR1` magic, uncompressed `PLAIN` DataPage v1, Thrift Compact Protocol `FileMetaData` footer) with zero Arrow/Parquet crate dependencies. Exposes **`GET/POST /api/v1/export/parquet?dataset=spans|logs|kafka`** (with optional `POST ...&dest=s3` archival) for direct offline OLAP querying in **DuckDB** (`read_parquet(...)`) or **ClickHouse**.

### 3.3 Grafana Prometheus, Loki, Tempo & Upstream `/metrics`

- **Prometheus:** PromQL (23/23 CNCF compliance) + metadata discovery endpoints.
- **Loki:** `POST /loki/api/v1/push` (JSON and Snappy Protobuf `logproto.PushRequest` for Promtail / Grafana Alloy) and `GET /loki/api/v1/query_range` with LogQL pipelines (`|=`, `!=`, `| json`, `| logfmt`, `| k="v"`, `count_over_time`/`rate`) backed by a per-shard **token inverted index**.
- **Tempo:** `GET /api/traces/{id}` (with S3 cold fallback), **TraceQL** `GET /api/search?q={...}`, and automatic **RED** (`traces_spanmetrics_*`) + **Service Graph** (`traces_service_graph_request_total`) metric generation into TSDB.
- **Upstream-aligned `/metrics` (`src/telemetry.rs`):** Exposes `kafka_server_*`, `prometheus_tsdb_*`, and `otelcol_*` metric names for drop-in Grafana dashboard compatibility.

### 3.4 Symmetric GZIP Parquet Cold Tiering (Logs, Traces & TSDB Metrics), Trace Tail-Based Sampling & TSDB Cardinality Diagnostics

For long-running production clusters, Rudis achieves full **3-signal cold-tiering symmetry** across Logs, Traces, and TSDB Metrics alongside tail sampling and cardinality diagnostics (`src/observability/mod.rs`, `src/parquet_export.rs`, `src/timeseries/mod.rs`):

1. **Auto-Flushed GZIP Parquet Cold Tiering + 512-Bit Bloom Pruning + Transparent Hot/Cold Hybrid Queries:**
   - **Cold Logs:** Cold log chunks flush in the background to standard **GZIP Apache Parquet v1** (**21.1×** compression vs. JSON, verified by **`parquet-go v0.25.0`**) with timestamp min/max bounds, service set, and a **512-bit 2-hash xxh3 token Bloom filter** for zero-I/O pruning and transparent hybrid LogQL (`GET /loki/api/v1/query_range`).
   - **Cold Traces:** Evicted spans flush symmetrically to GZIP Parquet segments (`ColdParquetSpanSegment`) indexed by timestamp bounds and dual 512-bit Bloom filters (**`trace_id_bloom`** and **`service_bloom`**). Both `get_trace_spans` (`GET /api/traces/{id}`) and `search_traces_traceql` (`GET /api/search?q={...}`) prune non-matching segments and transparently merge hot RAM spans with cold Parquet spans.
   - **Cold TSDB Metrics:** Samples spilling past the per-series chunk cap or cold cutoff flush to GZIP Parquet segments (`ColdParquetTsSegment`) guarded by timestamp bounds and a **512-bit `series_bloom`**. `TS.RANGE`, `TS.MRANGE`, and PromQL (`/api/v1/query`, `/api/v1/query_range`) transparently prune cold segments and merge cold Parquet samples with hot Gorilla-compressed RAM samples (`merge_hot_and_cold_samples`).
2. **Trace Tail-Based Sampling:**
   - Head-based sampling randomly drops requests at ingress and frequently discards the exact error or slow traces needed for incident triage.
   - Rudis implements live-tunable tail-based sampling (`GET/POST /api/v1/observability/sampling` for `rate_pct` and `slow_threshold_ms`, plus `obs-tail-sample-rate-pct` via `rudis_safe_remediate`): it **always retains 100% of error traces (`status == "ERROR"`) and slow traces exceeding `slow_threshold_ms`**, while deterministically sampling healthy traces at `rate_pct` (`0..=100`).
3. **TSDB Top-K Cardinality Diagnostics:**
   - Unbounded labels (e.g., accidentally putting `user_id` or `request_id` into metric labels) are the #1 cause of TSDB memory blowups. Rudis computes a **`TsCardinalityReport`** ranking the **Top-K metric names (`top_metrics`)** and **Top-K high-cardinality label keys (`top_labels`)** against `max_series`, surfaced through `/api/v1/observability/health` and the Ops MCP tools (`rudis_inspect_memory` / `rudis_diagnose_all`).

### 3.5 Lakehouse Query Accelerator & 3-Tier Snapshot Cache (`src/lakehouse.rs`, `src/lakehouse_sql.rs`)

Beyond exporting observability data to Parquet, Rudis now ships a native **Lakehouse Query Accelerator** (`LH.*`) for **Delta Lake** and **Apache Iceberg** tables:

1. **Stage 1 — Zero-New-Dependency Native Accelerator (`src/lakehouse.rs`):**
   - **Delta Lake & Iceberg metadata resolution:** Reads Delta Lake (`_delta_log/*.json`) and Apache Iceberg (`metadata.json` / REST Catalog + JSON/Avro OCF manifests) with snapshot-version tracking.
   - **Pruning & projection:** Built-in SQL subset parser (`parse_simple_sql`), file-level Min/Max statistics pruning (`file_may_match_predicate`), and Parquet column projection skip irrelevant files and columns before decoding.
   - **3-tier snapshot-aware cache:** Snapshot-versioned L1 result cache + L2/L3 metadata & Parquet byte caches automatically invalidate on new table commits — measured at **209 µs** on the L1 inline fast path vs. **2,880 µs** cold (**13.8× speedup**).
   - **Incremental Redis Hash materialization (`LH.MATERIALIZE`):** Streams lakehouse query results into native Redis Hashes over a pipelined loopback connection for sub-millisecond online serving.

2. **Stage 2 — Opt-in Full SQL Backend (`--features lakehouse-sql`, `src/lakehouse_sql.rs`):**
   - Compiles in **Apache DataFusion 54** only when explicitly opted in, keeping default builds lean.
   - **Strict isolation:** Runs on a dedicated **2-thread Tokio pool** bounded by a **256 MiB `GreedyMemoryPool`**, completely isolated from Rudis's `io_uring` shard threads.
   - **Complex analytics & multi-table invalidation:** Supports multi-table `JOIN`, `WITH` CTEs, and ZSTD/Snappy/Dictionary Parquet encodings, with multi-table snapshot-aware L1 cache invalidation.

---

## 4. Endpoints, Benchmarks, and Reproduction

| Signal | Ingest Endpoints | Query / Export Endpoints | Ecosystem |
|---|---|---|---|
| **Metrics** | OTLP gRPC `:4317`, `POST /v1/metrics`, `/api/v1/write`, `/api/v2/write`, `TS.*` | `/api/v1/query`, `query_range`, `labels`, `series` | OTel Go SDK `v1.48.0`, Prometheus, Grafana, Telegraf |
| **Logs** | OTLP gRPC `:4317`, `POST /v1/logs`, `POST /loki/api/v1/push` (JSON/Snappy PB) | `/loki/api/v1/query_range` (LogQL + token index) | OTel, Grafana Loki, Promtail, Grafana Alloy |
| **Traces** | OTLP gRPC `:4317`, `POST /v1/traces` | `/api/traces/{id}` (S3 cold read), `/api/search?q={...}` (TraceQL) | OTel Go `otlptracegrpc v1.48.0`, Grafana Tempo |
| **Correlation** | Automatic `hash(trace_id)` colocation | `GET /api/v1/correlate?trace_id=...` | Single-call Spans + Logs + Metrics |
| **Parquet OLAP** | Reuses ingested Spans / Logs / Kafka records | `GET/POST /api/v1/export/parquet?dataset=spans\|logs\|kafka` | Zero-dependency Parquet v1 → DuckDB / ClickHouse |

```bash
# 1. Start the one-command Rudis + Grafana 3-in-1 stack (pre-wired Prometheus, Loki, Tempo)
docker compose -f deploy/observability/docker-compose.yml up -d --build
python3 deploy/observability/demo_traffic.py http://127.0.0.1:9121

# 2. Run E2E observability & Parquet export tests + WAL benchmark
cargo test --test e2e_observability
cargo run --release --example obs_bench
```

---

*Previous: [Part 14: Time-Series Engine — Gorilla Compression, Inverted Label Indexing, and Prometheus/InfluxDB Protocols](14-time-series-engine-and-tsdb-protocols.md) | [Series Index](README.md)*
