> **Language:** **English** | [中文](zh-CN/08-profiling-and-optimizing-subsystems.md)

# Part 8: Profiling & Optimizing Every Subsystem with Linux `perf`

*Part 8 of [How Rudis Works Internally](README.md).*

Benchmarking only `SET` and `GET` hides half of a real database. Once Rudis `v0.1.0` shipped, we
audited **every remaining user-facing subsystem** — RDB snapshots (including 8-process single-VM
Valkey), AOF persistence, Pub/Sub & Sharded Pub/Sub, RediSearch & HNSW vector search, Lua
scripting, Streams, JSON, Probabilistic structures, Blocking `BLPOP`, and ACL / TLS 1.3 — on 8
physical cores (`[8-15]` server, `[0-7]` client) against **Valkey 8.1.9** and **Dragonfly v1.39.0**.

Wherever Rudis trailed, we refused to guess: we attached Linux `perf record -e task-clock:u`, read
the exact CPU symbols, fixed the root cause, and re-ran the paired A/B benchmark. Four profiling
cycles turned two lagging subsystems (**Pub/Sub** and **RediSearch/HNSW**) into **2.1×–19.6×
speedups** that overtook both competitors across every query and fan-out workload.

---

## Full-Subsystem Baseline: Where Rudis Already Led

Before touching a single line of hot-path code, the new subsystem suites
([`rdb_snapshot.md`](../benchmarks/rdb_snapshot.md), [`aof_persistence.md`](../benchmarks/aof_persistence.md),
[`subsystems.md`](../benchmarks/subsystems.md)) established where Rudis's thread-per-core `io_uring`
architecture already won decisively:

| Subsystem (8 Physical Cores) | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | Rudis Headline |
|---|---:|---:|---:|---|
| **RDB Active `BGSAVE` CoW Spike** (1M × 1 KB) | **+52.5 MB (+4.8%)** | +224 MB (1×8) / **+941 MB (8×1!)** | +729 MB (RDB) / +29 MB (DFS) | **18× smaller CoW spike** than 8-proc Valkey; 90.5% write retention |
| **AOF `everysec` / Cold Replay** (500K × 1 KB) | **520.5K/s · 0.54 s** | 235.2K/s · 7.63 s | Unsupported | **2.21× write, 2.92× active rewrite, 14.2× faster cold replay** |
| **Lua `EVAL` / `EVALSHA` / `FCALL`** (P8) | **332K / 342K / 341K /s** | 299K / 328K / 346K /s | 134K / 142K / N/A | **2.4× Dragonfly**, beats Valkey on `EVAL`/`EVALSHA` |
| **Streams `XADD` / `XREAD`** (P16) | **1.41M / 894K /s** | 322K / 189K /s | 1.13M / 250K /s | **4.4–4.7× Valkey**, **3.57× Dragonfly** on `XREAD` |
| **JSON `JSON.SET` / `JSON.GET`** (P16) | **1.67M / 1.91M /s** | Unsupported | 22.9K / 22.0K /s | Multi-million ops/s native JSON |
| **HyperLogLog `PFADD` / `PFCOUNT`** (P16) | **1.63M / 2.27M /s** | 728K / 949K /s | 1.47M / 476K /s | **2.2–2.4× Valkey**, **4.78× Dragonfly** on `PFCOUNT` |
| **Probabilistic (`BF`/`CMS`/`TOPK`, P16)** | **2.24M–2.50M /s** | Unsupported | Unsupported | All >2.2M ops/s on 8 cores |
| **ACL & TLS 1.3 Overhead** (P16) | **1.05M → 1.12M / 1.13M /s** | — | — | Negligible overhead at >1M ops/s |

Two areas clearly lagged on the initial runs: **Pub/Sub fan-out/multi-channel throughput** and
**RediSearch / HNSW**. Below is the exact `perf` trail for each.

---

## Cycle 1: Pub/Sub & Sharded Pub/Sub (+115% to +248%, `6740198`)

- **Background:** Rudis's `PubSubHub` lives per-shard (`Rc<RefCell<PubSubHub>>`) and uses a
  lock-free `presence_table` bitmap to skip shards with zero subscribers on a channel. On the
  no-subscriber fast path, Rudis already hit **3.38M pub/s** (3.95× Valkey). Yet on 1→100 fan-out
  (P8), Rudis delivered only **2.66M msg/s** vs. Dragonfly's **6.14M msg/s**, and on 64ch/64sub
  `PUBLISH` (P16) it trailed both Valkey and Dragonfly (`394K` vs. `556K` / `511K pub/s`).
- **Problem (`perf record -e task-clock:u`, 6K samples, 0 lost):** Over **22% of CPU** sat inside
  `flume` responder channels (`<flume::Sender<usize>>::send`, `RecvFut::poll_inner`, `Waker`
  queues) and `IoUringDriver::inner_park`. Why? `Command::Publish` and `Command::Spublish` were
  not handled in `src/connection/squash.rs`, so every single command inside a P8/P16 pipeline fell
  back to `Router::publish` / `Router::spublish`, executing **8–16 sequential cross-shard
  round-trips** instead of one batched round-trip — which also prevented subscriber sockets from
  coalescing the burst into a single `io_uring` write. Meanwhile, `PubSubHub::publish` checked
  `self.client_resp3.contains(client_id)` and `CURRENT_COMMAND_CLIENT_ID.get()` on every subscriber.
- **Fix:**
  1. Folded `Command::Publish` (using `presence_table` + `folded_int_sums`) and `Command::Spublish`
     (routed by `target_shard_for_slot`) directly into `src/connection/squash.rs`'s
     `remote_batches`.
  2. Handled `Command::Publish` and `Command::Spublish` directly inside `ShardMessage::Batch`
     (`src/server.rs`), delivering to `cross_shard_pubsub` and writing the integer count straight
     into the lock-free `BatchResponder` slot (zero `flume` responder allocation).
  3. Hoisted `self_cid` and `has_resp3` outside `PubSubHub::publish`'s subscriber loop
     (`src/pubsub.rs`).
- **Outcome ([`docs/benchmarks/pubsub.md`](../benchmarks/pubsub.md)):**

| Pub/Sub Workload (8 Cores, 64 B) | Rudis Before | **Rudis After** | Speedup | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **No-Sub `PUBLISH` (P16)** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 Fan-Out (P8)** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH` (P16)** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH` (P16)** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 E2E p99.9 Latency** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

---

## Cycle 2: RediSearch Algorithmic & HNSW `perf` Optimizations (`155710b`, `74cd336`)

- **Background:** Benchmarking **20,000 × 128D clustered FLOAT32 embeddings** (50 semantic
  clusters, exact brute-force ground truth over 100 queries) revealed a stark contrast: Rudis
  delivered **99.1% Recall@10** vs. Dragonfly's **72.9%**, but trailed sharply in QPS (`2,779` vs.
  `15,517` KNN-10; `1,217` vs. `4,463` TAG+KNN) and memory (`12,124` vs. `2,815 B/doc`).
- **Problem:** Code inspection plus `perf record -e task-clock:u` (10K samples, 0 lost) exposed two
  layers of waste:
  1. **O(N) hidden scans & duplicate vector storage (`src/search.rs`):** `knn_search` scanned all
     20,000 `DocMeta` entries on *every* KNN query just to compute `has_multi_chunks: bool`;
     `QueryAst::TagFilter` had no inverted index (O(N) scan of all 20,000 docs); `bm25_score`
     re-hashed the term and recomputed `ln()` on every posting; and `add_hash_document` converted
     each 512 B binary vector into a ~1.5 KB UTF-8 lossy `\u{FFFD}` string in `doc.fields` *and*
     duplicated single-chunk vectors into `multi_vector_fields`.
  2. **HNSW inner-loop CPU (`src/vector.rs`):** `cosine_distance_avx2` alone consumed **49.8% of
     CPU** (recomputing 3 dot products + `sqrt` on every edge comparison), and
     `HnswIndex::search_layer`'s per-query `HashSet<usize>` (`Sip13Rounds` + `reserve_rehash` +
     `do_rallocx`) consumed **10.1% of CPU**.
- **Fix:**
  - Added O(1) `multi_chunk_counts`, an inverted `tag_index`, hoisted `idf`/`inv_avgdl`,
    smallest-first posting-list `And` intersection, `select_nth_unstable_by` top-K selection, and
    eliminated binary vector UTF-8 conversion and duplicate `multi_vector_fields` storage.
  - Precomputed `inv_norm: f32` on `HnswNode` (reducing Cosine distance to a single SIMD
    `dot_product` with zero `sqrt` and zero `Cow`), and replaced `HashSet<usize>` with a
    thread-local generation-stamped `VisitedTable` (`Vec<u32>` + `epoch` — zero allocation, zero
    `memset`, zero SipHash).
- **Outcome:** `Pure HNSW KNN-10` jumped **4.1×–5.4×** (`2,779 → 11.4K–15.1K QPS`, keeping **99.1%
  Recall@10**), `TAG+KNN` jumped **6.33×** (`1,217 → 7,700 QPS`, **+72.5% faster than Dragonfly**),
  RAM dropped **−30.1%** (`12,124 → 8,479 B/doc`), and ingestion rose **+40.4%**.

---

## Cycle 3: Full-Text BM25 & `evaluate_ast` (8.86× to 18,464 QPS, `29246bf`)

- **Background:** Even after Cycle 2, Full-Text BM25 (`@title:(topic_k engine)`) sat at 7,718 QPS vs.
  Dragonfly's 16,180 QPS.
- **Problem (`perf record -e task-clock:u`, 38K samples, 0 lost):** **>77% of CPU** was spent inside
  `evaluate_ast` (47.3%), `std::collections::HashMap` SipHash on `u32` `DocId`s (16.2%), and
  `QueryAst::FieldScope` allocating a second `HashMap` and re-hashing every matching doc (13.7%).
- **Fix (`src/search.rs`):**
  1. Added a dense `doc_lens: Vec<u32>` array indexed directly by `DocId` (O(1) L2 array load
     instead of SipHash `id_to_meta` lookup in every posting loop).
  2. Switched `DocScoreMap`, `id_to_meta`, and `key_to_id` to `hashbrown::HashMap` (foldhash).
  3. Changed `QueryAst::FieldScope` to mutate `sub_scores.retain(...)` in place.
- **Outcome ([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md)):**
  - **Full-Text BM25:** `2,083 → 7,718 → 18,464 QPS` (**8.86× vs. baseline**, p50 **1.47 ms**,
    **+14.1% faster than Dragonfly's 16,180 QPS**).
  - **Text Pre-Filter KNN-10:** `1,378 → 7,238 → 11,735 QPS` (**8.52× vs. baseline**).

---

## Cycle 4: Eliminating Global `SEARCH_INDICES` Double-Indexing (14.0× Faster Ingestion, Beats Dragonfly on All 4 Queries)

- **Background:** After Cycle 3, Rudis led Dragonfly on BM25 and `TAG+KNN`, yet 20K-doc HNSW+TEXT+TAG
  ingestion still crawled at **1,491 docs/s** (13.42 s vs. Dragonfly's 0.56 s) and consumed
  **8,479 B/doc** (181.6 MB PSS vs. Dragonfly's 109.5 MB).
- **Problem:** Auditing `src/connection/cmd_meta.rs`, `src/connection/local_command/json.rs`, and
  `src/shard.rs::init_search_index` revealed a costly legacy hangover: every `ShardDb` *already*
  maintained its own lock-free per-shard `search_indices` map and `Router::ft_search` *already*
  scattered queries across shards — yet every `HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill
  *also* called `crate::search::index_document_hook` / `delete_document_hook` on the legacy global
  `SEARCH_INDICES` `RwLock<InvertedIndex>`. That serialized all 8 cores onto one global write lock
  during ingestion *and* built a second unused 20,000-node HNSW graph in RAM (~63 MB of dead memory
  polluting L3 cache and TLB).
- **Fix:**
  1. Added `SearchIndexStats` + `ShardMessage::SearchInfo` / `Router::ft_info` (scatter-gather stats
     across shards) and `ShardMessage::SearchAddDoc` / `Router::ft_add` (routed to `doc_id`'s owning
     shard), so zero read or write command needs documents in the global `SEARCH_INDICES`.
  2. Removed all global `index_document_hook` / `delete_document_hook` / `global_idx.write()` calls
     from `reindex_hash_for_search`, JSON mutations, `DEL`/`UNLINK`, and `init_search_index` —
     leaving `SEARCH_INDICES` strictly as a lightweight schema registry.
- **Outcome ([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md)):**

| Search / HNSW Workload (20K × 128D, 8 Cores) | Rudis Baseline | Rudis Cycle 3 | **Rudis Cycle 4** | Total Gain | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Ingestion (20K HNSW+TEXT+TAG)** | 1,062 docs/s | 1,491 docs/s | **20,831 docs/s (0.96 s)** | **19.62×** | 35,880 docs/s (0.56 s) |
| **Memory Footprint** | 12,124 B/doc | 8,479 B/doc | **4,791 B/doc (111.4 MB)** | **−60.5%** | 2,930 B/doc (109.5 MB) |
| **Pure HNSW KNN-10** | 2,779 QPS | 11,426 QPS | **19,742 QPS (99.3% Recall)** | **7.10×** | 17,517 QPS (74.5% Recall) |
| **TAG Pre-Filter KNN-10** | 1,217 QPS | 7,700 QPS | **11,585 QPS** | **9.52×** | 4,795 QPS |
| **Full-Text BM25** | 2,083 QPS | 18,464 QPS | **21,769 QPS** | **10.45×** | 16,206 QPS |
| **Text Pre-Filter KNN-10** | 1,378 QPS | 11,735 QPS | **15,647 QPS** | **11.35×** | 13,384 QPS |

---

## Security Bonus: Closing the Lua Sandbox Gap (`0f0d483`)

- **Background:** While auditing scripting performance, we inspected `src/scripting.rs` and found
  that `ScriptVm::new()` initialized VMs with `mlua::Lua::new()` (`StdLib::ALL_SAFE`).
- **Problem:** Although `dofile`, `loadfile`, `print`, and most of `os` were stripped, `io`
  (`io.open`/`io.popen`), `package` (`package.loadlib`/`require`), and binary `load()` remained
  reachable in `EVAL` and `FCALL`.
- **Fix:** Switched VM creation to `new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8
  | MATH | COROUTINE | OS)` so `IO`, `PACKAGE`, and `DEBUG` are never loaded into the C Lua state,
  and wrapped `load` to enforce text-only (`"t"`) chunks.
- **Outcome:** `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` verifies that `io`,
  `package`, `require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are blocked in
  both `EVAL` and `FCALL`, with zero regression across all 30 `e2e_scripting` tests.

---

## Takeaways

Every major speedup in this pass followed the same discipline: **measure on realistic workloads,
profile with `perf`, fix the exact top symbol, and verify with a paired A/B run**. Eliminating
per-command cross-shard `flume` hops gave Pub/Sub a **3.5×** jump; precomputing `inv_norm`,
replacing `HashSet` + SipHash with dense arrays and foldhash, and removing redundant global
`SEARCH_INDICES` double-indexing gave Search/HNSW a **7.1×–19.6×** jump — overtaking Dragonfly v1.39
on all four query workloads while matching its memory footprint and delivering **99.3% vs. 74.5%
Recall@10**.
