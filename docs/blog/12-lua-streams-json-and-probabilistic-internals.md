> **Language:** **English** | [中文](zh-CN/12-lua-streams-json-and-probabilistic-internals.md)

# Part 12: Lua Without Global Locks, Streams, Native JSON, Probabilistic Structures, and Streaming RDB

*Part 12 of [How Rudis Works Internally](README.md).*

In [Part 11](11-search-vector-and-pubsub-internals.md) we explored Search/Vector, Pub/Sub, and
self-driving Auto-Tune. This final subsystem deep-dive covers four more high-value modules where
Rudis's shared-nothing Rust architecture diverges sharply from single-threaded Redis/Valkey and
C++ Dragonfly:

1. **Per-Shard Lua VMs, No-Convoy Cross-Shard VLL, and Sandbox Hardening** (`src/scripting.rs`)
2. **Streams (`XADD` / `XREADGROUP` / `XREAD BLOCK`) on `io_uring`** (`src/table.rs`)
3. **Native JSON (`JSON.*`) & Probabilistic Structures (`BF.*` / `CF.*` / `CMS.*` / `TOPK.*`)** (`src/json.rs`, `src/probabilistic.rs`)
4. **Zero-Disk Streaming Incremental RDB & Parallel Shard-to-Shard `DFLY FLOW`** (`src/redis_rdb.rs`, `src/replication.rs`)

---

## 1. Per-Shard Lua VMs & Cross-Shard Atomicity (`src/scripting.rs`)

### How Rudis Differs from Redis/Valkey and Dragonfly

| Design Axis | Redis / Valkey | Dragonfly | Rudis (`src/scripting.rs`) |
|---|---|---|---|
| **Lua VM Ownership** | 1 global Lua 5.1 VM on the single main thread | Per-shard VMs; multi-shard scripts take a global coordinator barrier | **1 private Lua VM per shard core** (zero global VM lock) |
| **Single-Shard `EVAL`** | Serializes behind every other command | Local on owning shard | **100% local on owning core**, scaling linearly across all physical cores |
| **Multi-Shard `EVAL`** | Trivially atomic (1 thread) | Global hop / barrier across shards | **No-convoy VLL** key-stripe reservations (`KeyTxLocksGuard`, **89K/s**, **7.00× Dragonfly** on 8 cores) |
| **Sandbox Hardening** | Basic `os`/`io` removal | Basic sandbox | Strict sandbox: strips `os`/`io`/`debug`/`dofile`/`loadfile`, enforces instruction & memory ceilings, isolates panics |

### Trade-Offs

- **Single-shard fast path vs. undeclared keys**: When all declared `KEYS[1..n]` map to one shard
  (the 99% case with `{hash_tag}`), Rudis runs the script directly against `LocalDb` with zero
  cross-core hops. For multi-shard scripts, Rudis acquires sorted per-key stripe locks (`VLL`)
  across only the touched keys — avoiding global stop-the-world barriers while preserving full
  serializability.
- **Deterministic replication**: Like Redis 7+, Rudis replicates the **deterministic write effects**
  of a Lua script wrapped in a single `MULTI ... EXEC` block rather than re-running non-deterministic
  script bodies on replicas.

---

## 2. Streams (`XADD` / `XREAD` / `XREADGROUP`) on `io_uring`

In single-threaded Redis, blocking `XREAD BLOCK` simply parks client file descriptors on a global
wait-list keyed by stream name. In a thread-per-core engine, a blocked reader may live on Shard 2
while `XADD` arrives on Shard 5.

- **Ownership & Routing**: Each stream key lives on its owning shard (`target_shard(key)`).
  Non-blocking `XADD` / `XRANGE` / `XACK` / `XCLAIM` run lock-free on the owning core.
- **Blocking `XREAD BLOCK` / `XREADGROUP BLOCK`**: Waiters register lightweight async notification
  channels with the owning shard(s) and suspend as Monoio coroutines on their own `io_uring` loop
  (**zero OS thread-per-waiter**). The moment `XADD` appends an entry, the owning shard signals only
  the waiting channels for that stream key, waking clients in microseconds.
- **Trade-Off**: Multi-stream `XREAD BLOCK` across keys on different shards registers a tiny waiter
  handle per touched shard and cancels sibling handles on first wakeup — slightly more bookkeeping
  than single-threaded Redis, in exchange for full multi-core throughput on independent streams.

---

## 3. Native JSON & Probabilistic Data Structures (`src/json.rs`, `src/probabilistic.rs`)

In Redis, `JSON.*`, Bloom Filters (`BF.*`), Cuckoo Filters (`CF.*`), Count-Min Sketch (`CMS.*`),
and Top-K (`TOPK.*`) are **separate external C modules** (`RedisJSON`, `RedisBloom`), each adding
FFI marshalling overhead, separate build/deployment artifacts, and module-specific RDB/AOF glue.

Rudis compiles all of them **natively in Rust** directly inside the core engine:
- **Zero module boundary**: Values live directly in the shard's `ShardDb`, serialize natively into
  RDB snapshots and AOF logs, and replicate identically across `PSYNC2`, `DFLY FLOW`, and `ASM` slot
  migrations.
- **Hardened against adversarial inputs**: `JSON.*` enforces `MAX_JSON_PATH_SEGMENTS = 128` and
  bounded recursion depth to prevent stack-overflow DoS on deeply nested JSONPath queries;
  probabilistic filters validate capacity/error-rate bounds up front so hostile parameters cannot
  trigger multi-gigabyte OOM allocations.
- **Trade-Off**: Compiling these families into one binary slightly increases binary size (~2 MB),
  and they are gated behind `--enable-experimental-commands yes` when strict vanilla-Redis-only
  surface area is desired.

---

## 4. Zero-Disk Streaming Incremental RDB & Parallel `DFLY FLOW` (`src/redis_rdb.rs`, `src/replication.rs`)

When migrating from Valkey/Redis or bootstrapping a new replica, classic full-sync pays two stacked
penalties:
1. Spool the entire RDB to a temp file on disk and sit idle until EOF;
2. Have every shard scan 100% of the RDB from byte 0, skipping $(N-1)/N$ of the keys.

Rudis eliminates both with two complementary paths:

```text
External Migration (Valkey / Redis -> Rudis via PSYNC2):
  TCP chunks -> StreamingRdbDemuxer (incremental CRC64, ZERO LZF decompression on shard 0)
                  ├──► Shard 0: decompress LZF (SIMD memset/memcpy) + insert into staging ShardDb
                  ├──► Shard 1: decompress LZF + insert in parallel
                  └──► ... Shard N-1  ──► OP_EOF + CRC64 OK ──► atomic swap!

Internal Replication (Rudis <-> Rudis via DFLY FLOW, `CONFIG SET repl-parallel-flows yes`):
  Master Shard 0 ──TCP flow 0──► Replica Shard 0 (direct load into staging ShardDb, zero re-hash!)
  Master Shard 1 ──TCP flow 1──► Replica Shard 1 (direct load into staging ShardDb, zero re-hash!)
  ...
  Master Shard N-1 ─TCP flow N-1─► Replica Shard N-1 (100% parallel full sync + parallel live stream!)
```

- **Vectorized LZF decompression**: Replacing byte-by-byte `Vec::push` with safe Rust SIMD
  `resize` (`memset` for `back == 1`), `extend_from_within` (`memcpy` for `back >= len`), and
  exponential doubling cut RDB load CPU by **>3×** and dropped Adaptive LZF `GET` overhead to just
  +8% while saving **−80.8% `used_memory` / −64.4% RSS** on JSON workloads.
- **Real measured outcome**:
  - **Valkey → Rudis live migration (`201K` keys / `132.6 MB`, 8T release)**: dropped from **`0.331 s` (400.6 MB/s)** → **`0.201 s` (658.9 MB/s, 1.06× faster than Dragonfly)** with **`0.39 ms` cutover (75× faster)** and verified reverse-replication rollback!
  - **Rudis → Rudis full sync (`1M × 512 B` / `544.4 MiB`, 8T→8T release)**: streaming incremental `PSYNC2` dropped from `1.25 s` (436 MiB/s) → **`0.850 s` (640.7 MiB/s)**, and true 8-core native `DFLY FLOW` (each TCP flow running directly on its owning shard's `io_uring` reactor) reached **`0.690 s` (789.5 MiB/s, 1.81× faster than buffered `PSYNC2`, +23.2% over streaming `PSYNC2`)**.

### Trade-Offs & How to Reproduce

- **Trade-offs:**
  - `DFLY FLOW` parallel replication requires both master and replica to be Rudis (when replicating from Redis/Valkey, Rudis automatically falls back to standard `PSYNC2` + streaming incremental RDB).
  - Cross-shard Lua scripts cannot run transparently without `{hash_tags}` on multi-shard deployments (whereas single-threaded Redis/Valkey runs arbitrary multi-key Lua out of the box).
- **Reproduce yourself:**
  ```bash
  cargo build --release
  # Live Valkey -> Rudis migration vs. Dragonfly (docs/migration-from-redis.md)
  python3 scripts/test_valkey_migration.py \
    --rudis-bin target/release/rudis \
    --valkey-bin /path/to/valkey-server \
    --dragonfly-bin /path/to/dragonfly
  # Subsystem benchmarks (Lua, Streams, JSON, Probabilistic, AOF/RDB)
  python3 scripts/benchmark_subsystems.py
  # End-to-end replication & DFLY FLOW test suite (88 tests)
  cargo test --release --test e2e_replication -- --test-threads=1
  ```
