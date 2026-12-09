> **Language:** **English** | [中文](zh-CN/13-contributing-guide-and-codebase-map.md)

# Part 13: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants

*Part 13 (Series Finale) of [How Rudis Works Internally](README.md).*

Parts 1–12 covered *why* Rudis is built the way it is — from its thread-per-core `io_uring` engine, 40-byte entries, and bit-packed collections to fork-less snapshots, live cluster autoscaling, NVMe/S3 tiering, native Kafka gateway, self-driving `AUTOTUNE`, Kubernetes Operator, and 5-layer verification pyramid. This final chapter is designed to get your hands on the keyboard.

Whether you want to fix a subtle bug, implement a missing Redis or Kafka command, or shave nanoseconds off a hot path, reading a large systems codebase cold can feel intimidating. Here is the exact mental model, end-to-end command trace, full module map, 6-step wiring checklist, and five engineering invariants you need to land a clean first PR.

---

## 1. Guided Tour: The Lifecycle of a Single Command

The fastest way to understand Rudis's codebase is to follow a single request from the moment its bytes arrive on a TCP socket to the moment its reply leaves the NIC.

Imagine a client sends either a single `SET foo bar` or a pipelined `MGET k1 k2` (where `k1` lives on Shard 0 and `k2` lives on Shard 3). Here is the exact path those bytes take through `src/`:

```text
  Client TCP Socket (io_uring / epoll)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. Connection Loop  —  src/connection/client_loop.rs                │
  │    Reads raw bytes into the connection's Monoio buffer              │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. Zero-Copy Parser  —  src/resp.rs & src/resp/                     │
  │    Parses RESP2 / RESP3 / Memcached frames → enum Command           │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Pipeline Squasher  —  src/connection/squash.rs                   │
  │    Groups consecutive pipelined commands by target shard into       │
  │    per-shard `remote_batches` (flushes on special/blocking cmds)    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. Shard Router & Mesh  —  src/router.rs                            │
  │    Hashes key (`target_shard_and_hash`) → local fast path OR        │
  │    lock-free cross-shard mesh (`execute_remote*`, XShardWriteGuard) │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. Shard Actor & Storage  —  src/shard.rs → src/table.rs (& table/) │
  │    `ShardDb` actor processes `ShardMessage` on its pinned core      │
  │    Mutates/reads `RudisTable` / `RudisFlatTable` (zero mutexes!)    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. Durability & Replication   │  │ 6b. Compact Reply Return        │
  │     src/aof/encode.rs          │  │     64-byte `CompactResp`       │
  │     src/aof.rs, replication.rs │  │     (inline <=30 B, zero alloc) │
  │     Deterministic re-encoding  │  └─────────────────────────────────┘
  │     (`command_to_resp`)        │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 Write & Flush    │
                                      │    src/connection/resp_write.rs │
                                      │    Batched io_uring socket write│
                                      └─────────────────────────────────┘
```

1. **Socket read (`src/connection/client_loop.rs`, the per-connection TCP loop):** Each accepted TCP connection is owned by one pinned shard thread running a Monoio (`io_uring`) async task — zero cross-thread locking.
2. **Zero-copy parsing (`src/resp.rs`, `src/resp/`):** Decodes **RESP2/RESP3** (versions 2 and 3 of Redis's TCP wire protocol; RESP3 adds native maps, sets, doubles, and typed nulls) or Memcached frames directly into `enum Command` variants, slicing `Bytes` views over the read buffer.
3. **Pipeline squashing (`src/connection/squash.rs`):** When a client **pipelines** (sends multiple commands back-to-back without waiting for each reply), the squasher checks barrier commands (`is_special_pipeline_cmd` for `MULTI`/`EXEC`, `BLPOP`, `SUBSCRIBE`, `SELECT`, `WAIT`) and folds normal commands into per-shard `remote_batches`.
4. **Routing (`src/router.rs`, Rudis's `Router` and shard mesh, plus `src/connection/cmd_meta.rs`):** Extracts key(s), computes hash and owning shard (`target_shard_and_hash`), and either executes locally or dispatches across the lock-free shard mesh (`execute_remote*`) using `XShardWriteGuard` (a cross-shard write barrier backed by striped **seqlocks** — lock-free sequence counters that let readers detect concurrent writes and retry without taking a mutex).
5. **Shard execution & storage (`src/shard.rs` → `src/table.rs`, `src/table/`):** Each core's `ShardDb` (the per-core shard actor owning one partition of keys) owns its `RudisFlatTable` (Rudis's flat DashTable hash table) exclusively — no `Mutex`, no `RwLock`, no false sharing.
6. **Deterministic AOF & replication (`src/aof/encode.rs`, `src/aof.rs`, `src/replication.rs`):** Re-encodes every mutation via `command_to_resp` (the deterministic wire re-encoder) before appending to **AOF** (Append-Only File durability log) and shipping to replicas.
7. **Compact reply & batched write (`CompactResp` → `src/connection/resp_write.rs`):** Returns replies up to 30 bytes inline in a 64-byte `CompactResp` (the fixed-size inline reply envelope), then flushes the entire pipeline batch in one `io_uring` write.

---

## 2. Module Map: Navigating `src/` and `deploy/`

| Module(s) | Responsibility | Typical PRs |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI parsing, shard thread pinning, `io_uring`/epoll boot, cron ticks, `SIGHUP` TLS reload | Startup flags or background maintenance |
| `src/autoconfig.rs`, `src/autotune.rs`, `src/timeseries.rs` | Hardware auto-config (SMT/NUMA/IRQ/cgroup), closed-loop `AUTOTUNE`, `TS.*` self-metrics, gray-failure safeguards | Topology probes, tuning heuristics, alerts |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parsing, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding or fixing a config knob |
| `src/resp.rs`, `src/resp/` | Zero-copy RESP2/RESP3/Memcached parser (`spec.rs`, `parse/`) & `enum Command` | Adding a command variant or flags |
| `src/command_info.rs`, `src/command_docs.rs`, `src/connection/cmd_meta.rs` | `COMMAND` / `INFO` / `DOCS` metadata, key extraction (`cmd_single_key`, `for_each_cmd_key`) | Registering metadata & key specs |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Socket loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Batching fast paths, RESP3 framing |
| `src/router.rs`, `src/block.rs` | Key hashing, cross-shard mesh (`execute_remote*`), 1,024-stripe seqlocks, zero-spin `BlockHub` (waiter registry for blocking commands like `BLPOP`) | Multi-key or blocking orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardDb`, `ShardMessage`), 64-byte `CompactResp`, command dispatch | Wiring a `Command` into shard execution |
| `src/table.rs`, `src/table/`, `src/compact.rs`, `src/smallhash.rs`, `src/packed*.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), packed collections (`SmallHash`, `PackedHash`, `PackedList`, `PackedSet`, `PackedZSet`, `ZIndex`) | Data-structure commands, TTLs, memory layout |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | **RDB** v11 binary snapshot save/load, streaming RDB demuxer, AOF persistence, deterministic `command_to_resp` | Any new mutating command or RDB/AOF change |
| `src/replication.rs` | `PSYNC2`, parallel `DFLY FLOW` full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync |
| `src/cluster.rs`, `src/asm.rs` | Gossip, `CLUSTER *`, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands & HA |
| `src/pubsub.rs`, `src/kafka/mod.rs`, `src/kafka/protocol.rs` | Striped-bitmask Pub/Sub & `SPUBLISH`, native Kafka wire gateway (`--kafka-port 9092`), RecordBatch v2 + CRC32C, Consumer Groups | Messaging, Kafka APIs, Stream interop |
| `src/tiering.rs`, `src/s3.rs` | Per-shard `O_DIRECT` NVMe tiering (`ShardTierManager`), chunked Stream/Kafka offload, zero-dep AWS SigV4 S3 client (4-worker pool, RDB restore/backup, chunk archival) | Tiered storage, S3 object storage |
| `src/search.rs`, `src/vector.rs`, `src/scripting.rs`, `src/acl.rs`, `src/telemetry.rs` | Native `FT.*` / **HNSW** (graph vector index) / **PQ** (Product Quantization) / `SEMANTIC.*`, Lua 5.4 VM & **VLL** (Very Lightweight Locking), **ACL** (per-user permissions), `/metrics` & `/healthz`/`/readyz` | Search, vector AI, Lua, security, HTTP |
| `src/doctor.rs` | `rudis doctor` (host/live preflight check) & redacted `rudis support-bundle` (diagnostic exporter) | Diagnostics and developer UX |
| `deploy/k8s/operator/` | Go Kubernetes Operator (`rudis.io/v1alpha1`, `kind: Rudis` **CRD**) with highest-offset `REPLICAOF` failover & `io_uring` seccomp | K8s CRD, reconciler, **RBAC** (role permissions) |

---

## 3. Walkthrough: Adding a Redis Command End-to-End

Every new command touches the same **six checkpoints** in order:

1. **Parse the Wire Command (`src/resp.rs` & `src/resp/`):** Add a variant to `enum Command` and wire parsing in `parse_command` / `build_command`. Validate arity and argument types up front using Redis's exact error prefixes (`ERR wrong number of arguments for '<cmd>' command`, `ERR value is not an integer or out of range`), which official **TCL test suites** (Redis/Valkey's Tcl-scripted compatibility tests) and SDKs assert verbatim.
2. **Register Metadata, Key Specs, and ACLs (`src/connection/cmd_meta.rs`, `src/command_info.rs`, `src/acl_categories.rs`):** Add your variant to `cmd_single_key` / `cmd_primary_key` / `for_each_cmd_key` for shard routing and per-key **ACL** (Access Control List) checks. Because `command_info.rs` dynamically probes `crate::resp::build_command`, standard upstream commands automatically surface in `COMMAND`, `COMMAND INFO`, `COMMAND DOCS`, and ACL categories — verify flags (`readonly`, `write`, `fast`, `noscript`).
3. **Route and Execute (`src/connection/`, `src/router.rs`, `src/shard.rs`, `src/table.rs`):**
   - *Single-key:* Route via `target_shard_and_hash(key)`, dispatch through `ShardDb`, implement logic on `RudisTable` / `src/table/<type>.rs`, and check `is_special_pipeline_cmd` in `squash.rs`.
   - *Key-less server/cluster command:* Handle directly in `src/connection/command.rs` / `local_command.rs` or `src/cluster.rs`.
   - *Multi-key:* Respect `cross-shard-strict` (`docs/differences.md`) and batch per shard via `execute_remote_many` or `squash.rs`.
4. **Encode Mutations Deterministically (`src/aof/encode.rs`):** **Rudis has no generic fallback serializer for AOF or replication.** Every mutating command must have an explicit arm in `command_to_resp` encoding its deterministic effect (e.g., absolute `PEXPIREAT <ms>` instead of relative `EX 10`, `SREM` instead of random `SPOP`).
5. **Respect RESP2 vs. RESP3 (`src/connection/resp_write.rs`):** Check `CURRENT_CLIENT_RESP3` whenever returning maps (`%N`), sets (`~N`), doubles (`,`), or nulls (`_\r\n` vs. `$-1\r\n`).
6. **Test at the Right Layer:** Add unit tests in `<module>/tests.rs`, an E2E TCP test in `tests/e2e_*.rs`, and run the matching upstream Redis TCL suite against your release build.

---

## 4. Five Engineering Invariants That Reviewers Enforce

1. **Never block a Monoio shard event loop.** Every shard thread multiplexes hundreds or thousands of connections on one `io_uring`/epoll loop. Calling `std::thread::sleep`, blocking `std::net` I/O, or synchronous disk I/O inside a shard task stalls every client on that core. Use `monoio::time::sleep` and async I/O (or a dedicated background worker pool like `src/s3.rs`).
2. **Document every `unsafe` block with `// SAFETY:`.** `#![deny(clippy::undocumented_unsafe_blocks)]` is enabled crate-wide. Changes to `src/compact.rs` or `src/smallhash.rs` must pass `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh` (**Miri** is Rust's interpreter for detecting Undefined Behavior in `unsafe` code).
3. **Protect compile-time struct sizes.** `RudisEntry == 40 B`, `RudisValue == 16 B`, `CompactKey == 24 B`, and `CompactResp == 64 B` (the core in-memory key/value/reply structs) are enforced by compile-time assertions. Adding 8 bytes to `RudisEntry` adds **+80 MB** across 10M keys; pushing `CompactResp` past 64 bytes spills a second **CPU cache line** (the 64-byte chunk a CPU fetches from RAM into L1/L2 cache at once) on every cross-shard reply.
4. **Never hide a real bug in `scripts/tcl_skips/`.** Skip entries in `scripts/tcl_skips/` (our architectural TCL skip list) are strictly reserved for documented architectural differences with an explicit comment.
5. **One logical change per commit, Conventional Commit headers.** Using **Conventional Commits** (prefixes like `feat:`, `fix:`, `perf:`) alongside `scripts/ci_local.sh --pre-push` (which validates every commit individually) keeps `git bisect` fast and clean.

---

## 5. Your Local Dev & Verification Loop

Work from the fastest feedback loop outward:

```bash
# 1. Fast inner loop (~10 s: formatting, clippy, 811 unit tests)
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. Targeted E2E TCP tests
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. Single official Redis TCL suite against release build
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. Exact pre-push gate before opening a PR
bash scripts/ci_local.sh --pre-push origin/main HEAD

# 5. K8s Operator Go unit tests (if touching deploy/k8s/operator/)
(cd deploy/k8s/operator && go test ./...)
```

> **Tip:** `e2e_*` binaries bind fixed local ports within a single binary, so pass `--test-threads=1` when running them directly via `cargo test`. `scripts/ci_local.sh` wraps each binary in its own **Linux network namespace** (`unshare -rn`, giving each process an isolated `localhost` port space) so multiple binaries run in parallel safely.

Ready to pick up your first issue? Browse [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) and [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) on GitHub — every PR automatically runs the pre-review checks and CI pipeline.

---

*Previous: [Part 12: Testing, Chaos Engineering, and Engineering Discipline](12-testing-chaos-and-engineering-discipline.md) | [Series Index](README.md)*
