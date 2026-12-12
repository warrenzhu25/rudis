# Changelog

All notable changes to Rudis are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0, a minor version may change behavior
or the persistence format; such changes are called out under **Breaking**.

## [Unreleased]

### Added
- **Kafka High-Throughput, EOS & Compaction Upgrades (`src/kafka/`)**:
  - **Per-Shard Virtual Brokers (`--kafka-per-shard-ports`)** with deterministic `(hash(topic) + partition) % num_shards` partition placement and **Single-Port Sticky Connection Migration** (`AdoptKafkaConnection`): **4.35M msgs/s Produce (3.08× Apache Iggy)** and **5.74M msgs/s Fetch (5.74× Iggy)** on 4 cores; **10.90M msgs/s Fetch (+59%)** on 8 cores over a single port.
  - **Idempotent Producer Deduplication** (WAL-recovered `producer_states`), **O(log N) Timestamp `ListOffsets`**, **Multi-Replica HA (`acks=-1`)** via `PSYNC2` `KAFKA.REPLICATE` + `ERR_REQUEST_TIMED_OUT (7)`, and **S3 Cold WAL LRU Cache** with local disk reclamation (`--kafka-local-wal-segments`).
  - **KIP-848 Two-Phase Incremental Sticky Rebalance & Epoch Fencing**: server-side `ConsumerGroupHeartbeat` (API Key 68) with two-phase incremental sticky assignment and strict `ERR_FENCED_MEMBER_EPOCH (110)` enforcement.
  - **EOS Transactions & `READ_COMMITTED` Isolation**: `AddPartitionsToTxn`, `AddOffsetsToTxn`, `EndTxn`, and `TxnOffsetCommit` with producer zombie fencing, persistent **`KTXN` WAL markers**, real **Last Stable Offset (LSO) barrier**, and `aborted_transactions` metadata in `Fetch` responses.
  - **3-Phase Background Async Log Compaction**: offloads `cleanup.policy=compact` onto a dedicated `rudis-kafka-compact` background thread with atomic **`KCMP` WAL frames** and **`delete.retention.ms`** tombstone grace period.
  - **Kafka Hot Partition Governance (`src/kafka/governance.rs`, `src/mcp.rs`)**: 64-shard lock-free `HotPartitionTracker` per `(topic, partition)` (`skew_ratio >= 3.0` → `HOT_PARTITION`), Produce micro-batch coalescing (`coalesce_produce_batches` with recomputed CRC32C), and Ops MCP `rudis_inspect_hotspots` / `rudis_diagnose_all` `WARN` alerts.
  - Verified with both `twmb/franz-go v1.22.4` (single-port + per-shard) and `segmentio/kafka-go v0.4.51`.
- **TSDB v2 Engine (`src/timeseries/`)**:
  - 32-shard storage with pure-Rust **Gorilla compression** (11.8× smaller chunks), **2-level `by_pair` Inverted Label Index**, **reverse single-chunk instant lookup** (avoiding full-history Gorilla decode), **cardinality guardrails** (`max_series` default 100K, `max_labels_per_series` default 64, HTTP `429`), **idle-series retention GC**, `TS.MADD`/`TS.ALTER`/`TS.CREATERULE`, binary WAL + S3 cold-read fallback, and native HTTP **Prometheus Remote Write (Snappy Protobuf)**, **InfluxDB Line Protocol**, and **PromQL** (`rate()`, `by(label)`, `=~`, `/api/v1/query`, `/api/v1/query_range`, `/api/v1/labels`, `/api/v1/series`).
- **Direction-1 Unified 3-in-1 Observability Engine & Parquet Export (`src/observability/`, `src/parquet_export.rs`)**:
  - Metrics + Logs + Traces colocated in one binary (`hash(trace_id) % 32` single-shard zero-hop trace+log lookup) with native **OTLP HTTP** (`application/json` & `application/x-protobuf`, raw or `Content-Encoding: gzip`, `Transfer-Encoding: chunked`), **pure-Rust OTLP gRPC (`:4317`)** with **RFC 7541 byte-size HPACK dynamic table** and HTTP/2 **`CONTINUATION` header reassembly**, **Grafana Loki** (`/loki/api/v1/push`, `/loki/api/v1/query_range`), **Grafana Tempo** (`/api/traces/{id}`, `/api/search`), and single-call **`GET /api/v1/correlate?trace_id=...`**.
  - Persistent 64 KiB `BufWriter` binary WAL (**2.25M events/s**, 99.8× faster than per-record open/close), **TTL retention GC + async S3 cold-trace offload (off Shard 0) & transparent cold-read fallback**, zero-dependency pure-Rust **Apache Parquet v1 exporter** (`GET/POST /api/v1/export/parquet?dataset=spans|logs|kafka`, optional `POST ...&dest=s3` for DuckDB / ClickHouse OLAP), upstream-aligned Prometheus `/metrics` (`kafka_server_*`, `prometheus_tsdb_*`, `otelcol_*`), and one-command **Grafana + Rudis 3-in-1 Docker Compose stack** (`deploy/observability/`).
  - Verified end-to-end with the official **OpenTelemetry Go SDK `v1.48.0`** (`otlptracegrpc`, `otlptracehttp`, `otlpmetrichttp`, `otlploghttp`, both raw and gzip-compressed).
- **AutoTune & Gray-Failure Self-Healing Hardening (`src/autotune.rs`)**:
  - Moved self-monitoring and `AUTOTUNE` ticks onto a dedicated low-priority **`rudis-autotune` background OS thread** completely off Shard 0's `io_uring` event loop.
  - Added **`USER_OVERRIDDEN_PARAMS`** bitmask so `AUTOTUNE` never overwrites explicit CLI or `CONFIG SET` overrides, and **symmetric recovery** (`tiered-offload-threshold`, `cross-shard-spin` back to `0`, and end-to-end wired `no-appendfsync-on-rewrite` auto-reverted after 60 s of healthy disk I/O).
- **Native Database CDC (`src/cdc.rs`)**:
  - Zero-middleware `CDC.CREATE` / `CDC.STATUS` / `CDC.LIST` / `CDC.PAUSE` / `CDC.RESUME` / `CDC.DROP` / `CDC.WAIT` engine supporting **PostgreSQL `pgoutput` v1** and **MySQL v10 Row-Based Binlog v4** (`mysql_native_password`, MySQL 8 **`caching_sha2_password`** via `ring::digest::SHA256`, `COM_BINLOG_DUMP`, `TABLE_MAP_EVENT`, `WRITE/UPDATE/DELETE_ROWS_EVENT_V2`, `XID_EVENT`, optional `COLUMNS` mapping), both with **native `rustls` TLS** (`CdcStream`, PG `SSLRequest` & MySQL `CLIENT_SSL`, `sslmode=require|verify-ca|verify-full` + `sslrootcert`) and optional **`SNAPSHOT yes`** initial table snapshot (MySQL via `COM_QUERY` + `ColumnDefinition41`, exposing `snapshot_rows` in `CDC.STATUS`).
  - Shared transport-agnostic `CdcChange` IR + `BufReader` + transaction-level pipelined loopback RESP apply (**90,840 rows/s** sustained), `MODE hash | invalidate`, `CDC.WAIT <name> <lsn> [timeout_ms]` read-your-writes consistency, and atomic LSN checkpoint persistence (`rudis_cdc_checkpoints_<port>.json`).
- **Symmetric Auto-Flushed GZIP Parquet Cold Tiering (Logs, Traces & TSDB Metrics), Trace Tail Sampling & TSDB Cardinality Diagnostics (`src/observability/`, `src/parquet_export.rs`, `src/timeseries/`)**:
  - Background cold flush to standard **GZIP-compressed Apache Parquet v1** across all three signals (**21.1×** compression vs. JSON, verified readable by `parquet-go v0.25.0`) with **512-bit 2-hash xxh3 Bloom filters** (`token` Bloom for Logs, `trace_id_bloom` + `service_bloom` for Traces, `series_bloom` for TSDB Metrics) + timestamp min/max pruning and transparent hot-RAM + cold-Parquet hybrid queries across LogQL, `get_trace_spans`/`search_traces_traceql`, and `TS.RANGE`/`TS.MRANGE`/PromQL.
  - Live-tunable **Trace Tail-Based Sampling** (`GET/POST /api/v1/observability/sampling`, `obs-tail-sample-rate-pct`): retains 100% of error traces and slow traces over `slow_threshold_ms`, deterministically sampling healthy traces.
  - **TSDB Top-K Cardinality Diagnostics** (`TsCardinalityReport`) ranking top metric names and label keys driving series explosion against `max_series`.
- **7-Tool Ops MCP Server & Runtime Guards (`src/mcp.rs`, `scripts/rudis_mcp_stdio.py`, `docs/ops-mcp-guide.md`)**:
  - Added 7 in-process Ops MCP tools (`rudis_diagnose_all`, `rudis_inspect_hotspots`, `rudis_inspect_slowlog`, `rudis_inspect_memory`, `rudis_inspect_observability`, `rudis_inspect_cdc_and_replication`, and allowlisted `dry_run`-by-default `rudis_safe_remediate`) exposed via RESP (`MCP.TOOLS`/`MCP.CALL`/`MCP.RPC`), standard Streamable HTTP (`POST /mcp` on `--metrics-port`), and zero-dependency `scripts/rudis_mcp_stdio.py` (Claude Desktop, Gemini CLI, Cursor, Windsurf).
  - Added live-tunable **connection storm rate limiter** (`max-new-conns-per-sec`) and **O(N) `KEYS` scan budget guard** (`max-keys-scan-limit`) to protect foreground latency from reconnect floods and accidental `KEYS *` scans.
- **Native Lakehouse Query Accelerator (`src/lakehouse.rs`, `src/lakehouse_sql.rs`, `LH.*`)**:
  - **Stage 1 (zero new dependencies):** Native Delta Lake (`_delta_log/*.json`) & Apache Iceberg (`metadata.json` / REST Catalog + JSON/Avro OCF) metadata resolver, SQL subset parser with file-level Min/Max pruning & Parquet column projection, 3-tier snapshot-aware cache (**209 µs** L1 inline fast path vs. **2,880 µs** cold = **13.8× speedup**), and `LH.MATERIALIZE` incremental Redis Hash materialization.
  - **Stage 2 (opt-in `--features lakehouse-sql`):** Apache DataFusion 54 running on an isolated 2-thread Tokio pool with a 256 MiB `GreedyMemoryPool`, supporting multi-table `JOIN` / `WITH` CTEs, ZSTD/Snappy/Dictionary Parquet, and multi-table snapshot L1 invalidation.
- **Rudis Serverless Mode (`src/serverless.rs`, `docs/serverless-design.md`, `TENANT.*`)**:
  - **Phase 1:** 6-byte binary tenant namespace (`[0xFE, tid_be4, 0x00]`), constant-time SHA-256 Bearer auth + readonly RBAC (`401`/`403`), per-tenant QPS token bucket (`429`) & memory quota (`507`), lock-free metering, and Upstash-compatible HTTP REST `POST /` & `POST /pipeline` (**35,839 cmds/sec**, `p50=2.65ms`).
  - **Phase 2:** Scale-to-Zero segmented freeze (`TENANT.FREEZE`/`TENANT.WAKE`, `manifest.json + key_index.bin + 64 KiB GZIP data_blocks.bin`), `<100ms` lazy hydration (**7.44 ms** for 500 keys), Single-Flight cold-start hold queue (16 concurrent cold requests = 1 wakeup, **23.06 ms**), and write-safe `dirty_keys` protection.
  - **Phase 3:** Shared group-commit WAL (`RWL1` + CRC32, `TENANT.FLUSHWAL`, optional `SYNC_WAL yes` RPO=0), atomic `lease.json` Fencing Epoch (stale node self-demotes to `FENCED` / HTTP `409 FENCED_EPOCH`), and sub-second cross-node `TENANT.TAKEOVER` (**3.00 ms RTO**, **RPO=0**).
  - **Phase 4:** 3-phase online zero-downtime `TENANT.MIGRATE <slug> TO <host>:<port> [CHUNK_SIZE <n>]` with 64 KiB `RESTORE` batches for normal keys, non-blocking chunked streaming (`HSCAN`/`LRANGE`/`SSCAN`/`ZSCAN`) for big collections, delta WAL catch-up, millisecond atomic cutover (**1.46 ms** cutover, **43.4 ms** total for 100 Strings + 600-field Hash + 500-elem List), and HTTP `307 Temporary Redirect` + `X-Rudis-Owner`.

### Changed
- Extracted the 2,086-line cross-shard mailbox dispatch loop out of `src/server.rs` into `src/server_mailbox.rs` (`src/server.rs` reduced from 4,246 to 2,163 lines, −49%).

## [0.2.0] - 2026-12-09

### Added
- **Native Kafka Wire-Protocol Gateway (`--kafka-port 9092`)** with `ApiVersions` (including KIP-511 downgrade), `Metadata`, `Produce`, `Fetch` (+ `BlockHub` long-poll), `ListOffsets`, `CreateTopics`, `DeleteTopics`, `InitProducerId`, Consumer Groups (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`), pure-Rust LZ4 compression, hardware SSE4.2 CRC32C, and zero-overhead replica `XADD` propagation. Verified out-of-the-box with `franz-go v1.22.4` (including idempotent producer & LZ4).
- **Zero-Deserialization Raw RecordBatch v2 Pass-Through & WAL-as-Segment (`--kafka-wal-sync none|write|fsync`)** (`src/kafka/log.rs`): single-syscall `writev()` per-shard WAL, zero-double-write cold segment `pread` with 24-byte `WalBatchRef` pointers, startup crash recovery with torn-tail truncation, and on-demand Redis `XLEN`/`XRANGE`/`DEL` interoperability.
  - Strict apples-to-apples 4-core benchmarks vs. official Apache Iggy `v0.10.0`:
    - **200K × 256 B (`wal=write`)**: **3.00M msgs/s Produce (2.13× Iggy)**, **3.63M msgs/s Fetch (3.63× Iggy)** at **26.8 MB RSS (9.33× less)**.
    - **200K × 256 B (`wal=fsync`)**: **2.58M msgs/s Produce**, **2.91M msgs/s Fetch** at **26.6 MB RSS**.
    - **60K × 4 KB (~245 MB cold NVMe, `wal=write`)**: **364K msgs/s Produce (1.42 GB/s, tying Iggy)**, **586K msgs/s cold Fetch (2.29 GB/s, 1.84× Iggy)** at **28.0 MB RSS (9.20× less)**.
- **Durable Pub/Sub (`--durable-pubsub-prefix`)**: pipelined cross-shard fanout persisting `PUBLISH` streams to chunked NVMe/S3 (`645K ops/s` at `20.2 MB` ΔRSS) with live Redis Stream & Kafka `9092` replay.
- **Zero-Dependency AWS SigV4 S3 Client (`src/s3.rs`)**: RDB cold-start restore/backup, 4-worker parallel cold-chunk archival (`−66.1%` ΔRSS), HTTPS system CA root loader, and retention GC.
- **Cloud-Native Ops & DX**: minimalist Go Kubernetes Operator (`deploy/k8s/operator/`), `rudis doctor` & `rudis support-bundle`, `docker-compose.dev.yml`, and Homebrew formula (`deploy/homebrew/rudis.rb`).
- **Refactored 14-Part Single-Topic Engineering Blog & Embedded-Font Kindle EPUBs** (`docs/blog/rudis-blog-zh-CN.epub`, `docs/blog/rudis-blog-en.epub`).

## [0.1.0] - 2026-12-07

The first release. (First tagged on 2026-11-23, updated on 2026-11-27 and 2026-12-03, and re-cut on 2026-12-07 with streaming incremental RDB loading, native per-shard `DFLY FLOW` parallel replication, adaptive LZF compression, hardware-aware Auto-Config, gray-failure self-healing, and an 8-scenario cluster chaos suite.)

### Added (since 2026-12-03)

- **Zero-disk Streaming Incremental RDB loading** (`StreamingRdbDemuxer` + `ShardMessage::StreamLoadRdb`) and vectorized LZF decompression: live Valkey -> Rudis migration of 201K keys (132.6 MB) completes in **0.201 s (658.9 MB/s, 1.06x faster than Dragonfly, 0.39 ms cutover)**; 501K keys (332.9 MB) in **0.536 s (620.6 MB/s)**. Includes zero-downtime migration guide (`docs/migration-from-redis.md`) and live CI comparator (`scripts/test_valkey_migration.py`).
- **Native per-shard `DFLY FLOW` parallel replication** (`CONFIG SET repl-parallel-flows yes`, auto-fallback to `PSYNC2` on Redis/Valkey): each shard's TCP flow runs natively on its owning `io_uring` core, replicating 1M x 512 B (544.4 MiB) in **0.690 s (789.5 MiB/s)**.
- **Pure-Rust adaptive LZF string compression** (`CompactStr::HeapCompressed`, staying 16 bytes, `CONFIG SET string-compression` / auto-enabled at >=80% RAM): **-80.8% `used_memory`** and **-66.0% RSS** on 100K x 1 KiB JSON payloads.
- **Default-on hardware-aware Auto-Configure** (`src/autoconfig.rs`, `--no-auto-configure` opt-out): probes SMT/NUMA/IRQ/cgroup limits, applies Linux `MPOL_PREFERRED` NUMA policy, `SO_INCOMING_CPU`, `somaxconn`, and `RLIMIT_NOFILE`.
- **Zero-config Gray-Failure Self-Healing & `TS.*` Self-Monitoring** (`src/autotune.rs`, `src/timeseries.rs`):
  - Slow-replica backpressure detection (`SLOW_REPLICA`) + automatic protect-master disconnect when master memory >= 85% (zero impact on healthy replicas);
  - Per-core `/proc/stat` hypervisor CPU steal detection (`NOISY_NEIGHBOR_CORE`) + automatic `sched_setaffinity` migration to clean spare cores;
  - Slow disk / AOF `fsync` & Linux `/proc/pressure/io` PSI detection (`SLOW_DISK_IO`) + automatic `no-appendfsync-on-rewrite yes`;
  - Zero-hot-path-overhead `AUTOTUNE DIAGNOSE` slow-query root-cause breakdown, Prometheus alerts, and Grafana panels (`deploy/monitoring/`).
- **`CONFIG GET/SET rdb-skip-unsupported-modules`** (default `no`) to skip `TYPE_MODULE_2` / `OP_MODULE_AUX` records during Redis Stack migrations.
- **8-Scenario Cluster Chaos Engineering Harness** (`scripts/chaos_cluster.py`, wired into nightly `extended.yml` CI): Master `SIGKILL`, `SIGSTOP` split-brain demotion, live ASM + mid-ASM target `SIGKILL`, asymmetric disconnect `PSYNC2 +CONTINUE`, maxmemory eviction storm, slow-replica gray-failure protect-master, and high-RTT jitter network proxy recovery.

### Security & Fixed (since 2026-12-03)

- **Lua sandbox hardening:** Scripts and functions now load only `coroutine`, `table`, `os` (reduced to `os.clock`), `string`, `utf8`, and `math`, and `load` accepts text chunks only (blocking `io`, `package`, and raw bytecode).
- Upgraded `serde_json` to `1.0.157` (resolving `RUSTSEC-2026-0650`).
- Hardened cascading `DFLY FLOW` full-sync sub-replica detachment (Dragonfly #7913) and stream consumer PEL validation against shared NACKs and duplicate consumer PEL entries (Valkey #4073).
- Added cross-shard client pause barrier to `rebalance_slot_intra_node` to prevent single-key writes from hitting a drained source shard during slot moves, and enforced `cross-shard-strict` on the pipelined batch path.

### Added (since 2026-11-27)

- Unix domain socket listener (`--unixsocket` / `unixsocketperm`), including Linux `/proc/self/fd` binding for long socket paths.
- HTTP observability probes (`/healthz`, `/readyz`, `/readyz/master`, `/readyz/replica`) on `--metrics-port`, plus Grafana overview dashboard and Prometheus alerting rules (`deploy/monitoring/`).
- Built-in single-shard HA (1M+2R) with `cluster-replica-votes yes`, Sentinel discovery API (`SENTINEL GET-MASTER-ADDR-BY-NAME/MASTERS/MASTER/REPLICAS/SENTINELS/CKQUORUM/MYID` in RESP2 & RESP3), `+switch-master` Pub/Sub on failover, `scripts/setup_ha.sh`, and `scripts/soak_ha.py` chaos test (~3.4s failover RTO, zero lost `WAIT 1` writes).
- `SIGHUP` TLS certificate hot-reload and atomic multi-parameter `CONFIG SET`.
- Helm v2 chart (`deploy/helm/rudis/` supporting `standalone`, `ha`, and `cluster` modes), Kubernetes StatefulSet (`deploy/k8s/`), and multi-arch (`linux/amd64`, `linux/arm64`) GHCR Docker image publishing.
- 6-SDK client compatibility matrix (`redis-py`, `go-redis`, `ioredis`, `node-redis`, `jedis`, `lettuce`) including `unixsocket` and built-in Sentinel HA.
- `repl-rdb-channel` (Redis 8's name for `dual-channel-replication-enabled`) and `repl-diskless-sync` handling.
- True in-memory diskless full-sync spooling via Linux `memfd_create` + `MappedFile::from_file` when `repl-diskless-load` is enabled.

### Changed (since 2026-11-27)

- 3x faster full sync via parallel per-shard RDB snapshots, SIMD `memchr::memmem` EOF-mark scanning, and streaming CRC64 verification (~1.25 s for 1M × 512 B, ~0.52 s for 2M × 64 B).
- Tuned jemalloc decay (`dirty_decay_ms=1000, muzzy_decay_ms=0`), tcache flush after lazyfree/large query buffer release, and `QUERY_BUF_KEEP_BYTES=512 KiB`, cutting 32-byte key RSS to ~95 B/key and 1 KiB key RSS to 1,142 B/key (−15% vs Valkey).
- Stepped copy-on-write atomic slot migration (ASM) snapshots (at most 64 MB ahead of destination) so source shards stay responsive during live migrations.

### Fixed (since 2026-11-27)

- `slowlog` truncated `argv` before copying and shrank `Vec` capacity, fixing a 3.5 MiB/entry capacity leak.
- Guarded ASM slot-migration RESP streams against stray RDB `SELECTDB` bytes.
- Atomic `0600` permissions on `ACL SAVE` and `CONFIG REWRITE`; bounded global `SCRIPT_CACHE` (10k entries / 64 MB); Lua VM memory limit; `nodes.conf` `sync_all` + parent dir `fsync`.
- `FT.ALTER ... SCHEMA ADD` vector validation, CR/LF quoting in rejected `CONFIG SET`, `BGREWRITEAOF` queueing, `mem_not_counted_for_evict` accounting for AOF/repl buffers, and `CLUSTER SETSLOT` persistence.

### Server

- Thread-per-core, shared-nothing engine on `io_uring` (Monoio): one shard per core, a
  lock-free per-core-pair mesh for cross-shard requests, `SO_REUSEPORT` ingress.
- Redis protocol (RESP2, and RESP3 via `HELLO 3`) and the Memcached text protocol on the same
  port.
- Data types: strings, hashes (with field TTLs), lists, sets, sorted sets, streams and consumer
  groups, bitmaps and bitfields, HyperLogLog, geo.
- `MULTI`/`EXEC`/`WATCH`, Lua scripting (`EVAL`) and functions (`FCALL`), pub/sub including
  sharded pub/sub, keyspace notifications, client-side caching (`CLIENT TRACKING`), blocking
  commands.
- ACLs, `AUTH`, protected mode, TLS (including client certificates and the cluster bus).
- Memory: `maxmemory` with the Redis eviction policies, `maxmemory-clients` client eviction,
  per-client memory in `CLIENT LIST`, output and query buffer limits.

### Persistence and high availability

- RDB snapshots without `fork()`, loading Redis-written RDB files; AOF with rewrite.
- `PSYNC` replication with partial resync, diskless sync, `WAIT`/`WAITAOF`.
- Redis Cluster: gossip bus, automatic failover, manual `CLUSTER FAILOVER`, live slot
  migration and resharding.

### Experimental (off by default)

- JSON, search and vector search (`FT.*`, Vector Sets), probabilistic types (Bloom, Cuckoo,
  Count-Min, Top-K), NVMe tiering; enabled with `enable-experimental-commands yes`.

### Testing

- 81 of the Redis/Valkey TCL test suites run in CI, with every skipped test listed with its
  reason in `scripts/tcl_skips/`.
- A continuous 6-hour chaos soak of a 6-node cluster (failovers, resharding, `kill -9`,
  snapshots) checks for lost writes and replica divergence on every change to `main`.
- A per-commit performance gate and nightly fuzzing of every untrusted input.

### Added since 2026-11-23

- `aof-multipart yes` (startup option, off by default): the per-shard AOF files are kept in
  Redis 7's multi-part layout, `appendonlydir/` with an `appendonly.aof.manifest` naming one
  incr file per shard (`appenddirname` and `appendfilename` are honoured). Redis and Valkey
  can load the directory directly. Existing flat `appendonly-<i>.aof` files move into the
  layout at startup; a thread-count change reshards as before; turning the option off imports
  the layout back into flat files.
- `INFO keysizes`: Redis 8's per-type key size histograms (`db0_distrib_strings_sizes`,
  `..._lists_items`, and so on), computed when asked for.
- `CLUSTER SLOT-STATS` (Valkey 8): per-slot `key-count`, and with `cluster-slot-stats-enabled`
  `cpu-usec`, `network-bytes-in`/`-out` and `memory-bytes`.
- `repl-diskless-load swapdb` loads a full sync asynchronously (Redis's `async_loading`)
  when the master's replication id is the replica's own: the old dataset keeps being
  served until the new one has loaded, and a failed load keeps it.
- `repl-diskless-sync-delay` is honoured: a master waits that long before starting a
  replica's full sync (default 0; Redis's is 5).
- While a master sends a replica its full-sync snapshot, `INFO replication` shows the replica
  as `state=wait_bgsave` and `INFO persistence` shows `rdb_bgsave_in_progress:1`, as Redis
  does during a diskless sync.

- Atomic slot migration (Redis 8.4's `CLUSTER MIGRATION IMPORT|CANCEL|STATUS` and
  `TRIMSLOTS`) between rudis nodes: the destination imports a set of slots as one unit (their
  keys, then the writes to them, then a short write pause on the source while it hands the
  slots over). Keys of slots being imported are hidden and never expire or get evicted until
  the destination serves them; failed imports are retried; failovers, flushes, client pauses
  and slot changes cancel tasks as in Redis; the slots' keys left behind are trimmed in the
  background or actively. CLUSTER INFO and INFO report tasks, trims and buffers.
- `INFO keyspace` reports `subexpiry` (keys with hash fields that expire).
- In cluster mode KEYS and SCAN return keys slot by slot, as Redis does.
- `HOTKEYS START|STOP|RESET|GET` (Redis 8.4): samples the keys commands touch and reports the
  top keys by CPU time and network bytes.
- `INFO replication` on a replica reports `master_link_down_since_seconds`,
  `master_current_sync_attempts`, `master_total_sync_attempts` and
  `total_disconnect_time_sec`; `INFO memory` reports `mem_clients_slaves` and
  `mem_clients_normal`.
- `replica-lazy-flush`: a replica drops its old dataset in the background before loading a
  full sync.
- `CLIENT LIST TYPE normal|master|replica|pubsub`; subscribed clients show the `P` flag.

### Changed since 2026-11-23

- A replica loading a full sync (not asynchronously) keeps serving its clients `-LOADING`
  and `INFO` throughout: the old dataset is dropped a piece at a time and the new one loads
  in steps, rather than stalling every thread until the load ends. With `repl-diskless-load`
  `swapdb`, `flush-before-load` or `flushdb` it is loading from the moment the RDB starts
  arriving, as in Redis, and a transfer that breaks off leaves the old dataset in place.
- A replica keeps its cached master (for a partial resync) until the new dataset loads, so
  a full sync that breaks off can still continue with a partial one.
- A master disconnects a replica that sends anything but `REPLCONF` on its link, and logs a
  `PSYNC` with an invalid offset, as Redis does.
- `CLUSTER MEET` with a node the cluster forgot (`CLUSTER FORGET`) lifts the ban on every
  node, so it rejoins the whole cluster at once rather than after the minute-long ban.

### Fixed since 2026-11-23

- The check for keys of slots other nodes serve (at startup, or when a replica is promoted)
  trimmed the keys of a slot open for import with `CLUSTER SETSLOT IMPORTING`, so keys a `MIGRATE`
  had just moved could be deleted. It skips those slots now, as Redis does.
- A cluster node restarted with keys of slots other nodes serve dropped them only at its first
  cron tick, 100 ms after it started serving, so the first commands (`DBSIZE`, `INFO keyspace`,
  `SCAN`) still saw them. They are now scheduled for trimming before the node ends `-LOADING`, as
  Redis deletes them before it serves.
- On the epoll driver (no io_uring, e.g. in Docker), a dual-channel full sync could fail over
  and over: while the master sent the RDB faster than the replica took it, the replica never
  read the stream channel, and the master dropped it at `client-output-buffer-limit replica`.
  The replica now reads the stream between each megabyte of the RDB.
- An accept error no longer makes a shard spin: on a listener that was shut down or closed the
  shard stops accepting (logged once, silently during SHUTDOWN), and on transient errors such
  as running out of file descriptors it waits 10 ms and logs at most once a second.
- A replica's full sync could fail over and over with "CRC64 checksum mismatch" on a busy
  master: socket writes of 10 MB or more went out with `MSG_ZEROCOPY`, and the kernel read the
  buffer after the write returned, while rudis was already filling it with the next part of the
  snapshot. Zero-copy sends are off (monoio's `zero-copy` feature).
- A bulk length near 2^64 in the AOF or the replication stream (which skip
  `proto-max-bulk-len`) overflowed the parser; it is now refused as an invalid bulk length.
- An atomic slot migration of more data than `client-output-buffer-limit replica` (256 MB by
  default) failed as the first write after the snapshot was queued, and again on every retry:
  the snapshot counted against the limit. It no longer does, as in Redis.
- After a migration, the source's trim of the slots it handed over asked for each slot's keys
  in turn, scanning its whole table once per slot, and in `bg` mode never let the shard do
  anything else: with a million keys, migrating half the slots stalled the source for minutes
  (and it ignored SIGTERM meanwhile). The trim now makes passes over the table in bounded steps
  between clients' commands. A `TRIMSLOTS` replayed from the AOF uses the same passes.
- CRC64 (DUMP payloads, RDB files, full syncs) is computed eight bytes at a time; it was half
  of a migration's dump time.
- An RDB with a vector set element whose stored key (`vec:<set>:<element>`) had a length of
  252 to 255 modulo 256 could not be loaded: restarts refused the file and replicas failed
  every full sync. Such files load now.
