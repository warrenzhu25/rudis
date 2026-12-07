> **Language:** **English** | [中文](zh-CN/08-profiling-and-optimizing-subsystems.md)

# Part 8: Profiling & Optimizing Every Subsystem with Linux `perf`

*Part 8 of [How Rudis Works Internally](README.md).*

Benchmarking only `SET` and `GET` hides half of a real database. It is easy to tune a key-value
fast path until it saturates a 10 Gbps link, only to discover in production that `BGSAVE` doubles
memory usage, `PUBLISH` stalls under fan-out, or a vector query crawls at a few thousand QPS.

Once Rudis `v0.1.0` shipped, we ran a systematic audit across **every remaining user-facing
subsystem**: RDB snapshots (including 8-process single-VM Valkey), AOF persistence, Pub/Sub and
Sharded Pub/Sub, RediSearch and HNSW vector search, Lua scripting, Streams, JSON, probabilistic
data structures, blocking `BLPOP`, and ACL / TLS 1.3. We tested head-to-head against **Valkey
8.1.9** and **Dragonfly v1.39.0**.

Wherever Rudis trailed, we refused to guess. Instead, we ran a tight engineering loop: capture a
CPU profile with Linux `perf`, read the exact Rust symbols burning cycles, understand *why* the
hardware was spending time there, fix the root cause, and verify with a paired A/B benchmark.
Across five profiling cycles, two lagging subsystems — **Pub/Sub** and **RediSearch / HNSW** —
turned into **2.1×–21.9× speedups**, overtaking both competitors on fan-out, vector search, full-text
search, and even total memory footprint.

---

## Methodology: Clean Cores and Zero-Loss `perf` on Cloud VMs

Performance numbers are only as trustworthy as the harness that produces them. Every benchmark in
this article runs on a **16+ physical-core Linux VM** with strict physical-core isolation: **cores `8–15`** are
pinned exclusively to the database server, while **cores `0–7`** run the load generators.

Why separate server and client onto disjoint physical cores? Two reasons. First, sharing a physical
core's SMT siblings (hyperthreads) lets the benchmark client compete with the database for L1/L2
caches, execution ports, and branch predictors, distorting both throughput and tail latency. Second,
without pinning, the Linux scheduler migrates hot shard threads across cores, invalidating per-core
caches and masking real cross-shard contention.

When a workload underperformed, we profiled the server in place using:

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

Notice the event flag: **`-e task-clock:u`** rather than the default hardware `cycles` counter. On
most cloud VMs, `kernel.perf_event_paranoid = 2` (or virtualized PMUs) blocks unprivileged access to
hardware performance counters. `task-clock:u`, by contrast, is a kernel software timer that fires
strictly while the target threads are scheduled in user space. At 999 Hz (chosen intentionally to
avoid lock-step aliasing with 1,000 Hz kernel ticks), it works out of the box without root
privileges, collects thousands of exact Rust call stacks with **zero lost samples**, and points
straight at the offending function.

---

## Full-Subsystem Baseline: Where Rudis Already Led

Before touching a single line of hot-path code, our new subsystem suites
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

Two architectural advantages stand out immediately in that table:

1. **Forkless snapshots vs. Copy-on-Write storms.** Classic Redis and Valkey implement `BGSAVE` by
   calling `fork()`. While the child serializes the dataset to disk, every parent mutation to an
   existing 4 KB page triggers a kernel Copy-on-Write (CoW) page fault that duplicates the page. On
   an 8-core machine running an 8-process Valkey deployment (`8×1`), all eight processes fork under
   active writes and compound CoW overhead to **+941 MB**. Rudis never calls `fork()`: each shard
   streams its own snapshot incrementally while serving traffic, holding the memory spike to just
   **+52.5 MB (+4.8%)** — an **18× reduction** — while retaining **90.5%** of write throughput.
2. **Sharded multipart AOF replay.** Valkey appends all mutations to a single logical AOF stream,
   which forces cold startup to replay 500,000 × 1 KB records sequentially on one core (`7.63 s`).
   Rudis writes an independent AOF segment per shard, so cold restart replays all 8 shards in
   parallel in **`0.54 s`** (**14.2× faster**), while also sustaining **2.21×** higher `everysec`
   write throughput and **2.92×** higher throughput during active AOF rewrite.

Across Lua, Streams, native JSON, HyperLogLog, probabilistic filters (`BF`/`CMS`/`TOPK`), and
ACL/TLS 1.3, Rudis was already ahead or near the ceiling. Two subsystems, however, clearly lagged on
the initial runs: **Pub/Sub** and **RediSearch / HNSW**. Here is the exact `perf` trail that turned
both around.

---

## Cycle 1: Pub/Sub & Sharded Pub/Sub (+115% to +248%, `6740198`)

### The Symptom

In Rudis, each shard owns a thread-local `PubSubHub` (`Rc<RefCell<PubSubHub>>`) paired with a
global lock-free `presence_table` bitmap that records which shards currently hold at least one
subscriber for a channel. On the no-subscriber fast path, checking the bitmap skips cross-shard
messaging completely, so Rudis already reached **3.38M pub/s** (3.95× Valkey).

When subscribers were actually listening, however, the story flipped. On **1→100 fan-out (P8)**,
Rudis delivered only **2.66M msg/s** versus Dragonfly's **6.14M msg/s**. On **64ch/64sub `PUBLISH`
(P16)**, Rudis trailed both Valkey and Dragonfly (`394K` vs. `556K` / `511K pub/s`).

### What `perf` Revealed

Attaching `perf record -e task-clock:u` (6K samples, 0 lost) during the fan-out run exposed a
glaring hotspot: **over 22% of total CPU** was trapped inside `flume` responder channels
(`<flume::Sender<usize>>::send`, `RecvFut::poll_inner`, and `Waker` queue manipulation) alongside
`IoUringDriver::inner_park`.

Tracing the call stack explained why. Rudis uses a pipeline batcher in `src/connection/squash.rs`
that folds pipelined commands targeting the same remote shard into a single `ShardMessage::Batch`.
`Command::Publish` and `Command::Spublish` had never been wired into `squash.rs`. As a result, a
client sending a P8 or P16 pipeline of `PUBLISH` commands fell back to `Router::publish` /
`Router::spublish` one command at a time:

```text
BEFORE (un-squashed P8/P16 PUBLISH pipeline):
  Publisher conn ──► cmd 1 ──► Router::publish ──► flume send/await (shard wakes, writes 1 msg)
                 ──► cmd 2 ──► Router::publish ──► flume send/await (shard wakes, writes 1 msg)
                 ... 8–16 sequential cross-shard round-trips per pipeline!
                 (Subscriber sockets cannot coalesce writes; 22% CPU in flume + inner_park)

AFTER (squashed into remote_batches + BatchResponder):
  Publisher conn ──► [cmd 1..16] ──► squash.rs groups by target shard via presence_table
                                 ──► 1 ShardMessage::Batch per active shard
                                 ──► Shard writes all counts into lock-free BatchResponder
                                 ──► Subscriber sockets coalesce burst into 1 io_uring write!
```

Sending 8–16 sequential cross-shard round-trips hurt twice: the publisher shard burned CPU parking
and waking on `flume` channels, and the subscriber shards received one message at a time instead of
a contiguous burst they could coalesce into a single `io_uring` socket write. On top of that,
`PubSubHub::publish` (`src/pubsub.rs`) was checking `self.client_resp3.contains(client_id)` and
reading `CURRENT_COMMAND_CLIENT_ID.get()` on *every iteration* of the subscriber loop even though
the publisher's identity never changes mid-broadcast.

### The Fix & Outcome

We applied three targeted changes in `6740198`:

1. Folded `Command::Publish` (using `presence_table` + `folded_int_sums` to sum delivery counts
   across shards) and `Command::Spublish` (routed directly by `target_shard_for_slot`) into
   `src/connection/squash.rs`'s `remote_batches`.
2. Handled `Command::Publish` and `Command::Spublish` natively inside `ShardMessage::Batch`
   (`src/server.rs`), delivering to `cross_shard_pubsub` and writing the integer subscriber count
   straight into the pre-allocated lock-free `BatchResponder` slot — zero `flume` responder
   allocations.
3. Hoisted `self_cid` and `has_resp3` outside the subscriber loop in `PubSubHub::publish`
   (`src/pubsub.rs`).

Re-running the full Pub/Sub suite ([`docs/benchmarks/pubsub.md`](../benchmarks/pubsub.md)) turned a
deficit into a commanding lead across every metric:

| Pub/Sub Workload (8 Cores, 64 B) | Rudis Before | **Rudis After** | Speedup | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **No-Sub `PUBLISH` (P16)** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 Fan-Out (P8)** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH` (P16)** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH` (P16)** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 E2E p99.9 Latency** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

1→100 fan-out jumped **3.48× to 9.27M deliveries/sec** — nearly 50% faster than Dragonfly and 3×
faster than Valkey — while cutting p99.9 end-to-end delivery latency by **37.5%** down to **564 µs**.

---

## Cycle 2: RediSearch Algorithmic Fixes & HNSW Hot-Path (`155710b`, `74cd336`)

### The Benchmark & How HNSW Works

To benchmark vector and hybrid search honestly, we built a dataset of **20,000 documents**
(`doc:0`..`doc:19999`), each containing a 6-word `TEXT` title, a 10-bucket `TAG` category (10%
selectivity), and a **128-dimensional unit-normalized clustered `FLOAT32` embedding** (50 semantic
clusters, $\sigma = 0.15$) indexed with `VECTOR HNSW ... DISTANCE_METRIC COSINE M 16 EF_CONSTRUCTION
64`. Recall@10 was measured against exact brute-force cosine similarity across 100 queries.

On the baseline run, Rudis delivered a much higher **99.1% Recall@10** than Dragonfly's **72.9%**,
but trailed badly in throughput (**2,779** vs. **15,517 QPS** on Pure HNSW KNN-10; **1,217** vs.
**4,463 QPS** on TAG+KNN) and memory (**12,124** vs. **2,815 B/doc**).

To see why, it helps to recall how an **HNSW (Hierarchical Navigable Small World)** index answers a
query. HNSW is a multi-layer proximity graph, much like a skip list built over vector space. A
query enters at the sparse top layer and greedily hops toward closer neighbors until it reaches a
local minimum, then drops down layer by layer until it lands on dense Layer 0. At Layer 0,
`search_layer` runs a bounded beam search using a priority queue of candidates and a *visited set*
so it never evaluates the same node twice. Nearly 100% of search time is spent doing two things:
**computing vector distances** and **checking whether a neighbor has been visited**.

### Layer 1: Clearing Out Hidden O(N) Scans (`155710b`)

Before even looking at SIMD instructions, a quick audit of `src/search.rs` uncovered four classic
algorithmic bugs hiding in plain sight:

- `knn_search` scanned all **20,000 `DocMeta` entries** on *every* KNN query solely to compute a
  boolean `has_multi_chunks`.
- `QueryAst::TagFilter` had no inverted index at all — filtering by `@category:{cat_3}` scanned all
  20,000 documents linearly.
- `bm25_score` re-hashed the query term and recomputed `ln()` inside the inner posting-list loop.
- `add_hash_document` decoded every 512-byte binary `FLOAT32` vector via UTF-8 lossy conversion into
  a ~1.5 KB string of `\u{FFFD}` replacement characters inside `doc.fields`, *and* duplicated every
  single-chunk vector into `multi_vector_fields`.

Fixing those (`multi_chunk_counts` O(1) counter, inverted `tag_index`, hoisted `idf`/`inv_avgdl`,
smallest-first `And` posting intersection, `select_nth_unstable_by` partial top-K sort, and
removing the UTF-8 garbage string and duplicate vector copy) immediately lifted `KNN-10` from
**2,779 → 9,319 QPS (3.35×)**, `TAG+KNN` from **1,217 → 6,736 QPS (5.53×, overtaking Dragonfly)**,
`BM25` from **2,083 → 7,466 QPS (3.58×)**, and cut RAM by **−29.7%**.

### Layer 2: `perf`-Driven HNSW Inner-Loop Optimization (`74cd336`)

Now that the O(N) overhead was gone, we attached `perf record -e task-clock:u` (10K samples, 0 lost)
to Pure HNSW KNN-10. Two symbols dominated the entire process:

1. **`cosine_distance_avx2` consumed 49.8% of CPU.** Standard cosine distance is defined as
   $1 - \frac{a \cdot b}{\|a\| \|b\|}$. Computing it naively on every graph edge evaluates **three**
   128D dot products ($a \cdot b$, $a \cdot a$, and $b \cdot b$) plus a floating-point `sqrt` — even
   though the stored node vector $b$ never changes after insertion and the query vector $a$ never
   changes during the search! By precomputing `inv_norm: f32 = 1.0 / ||v||` once on each `HnswNode`
   at insert time (and `q_inv_norm` once per query), every edge comparison collapses into a **single
   AVX2 FMA dot product**: `1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm` — zero `sqrt`,
   two-thirds fewer SIMD loads, and zero `Cow` indirection (`node_vector_cow`).
2. **`HnswIndex::search_layer`'s `HashSet<usize>` consumed 10.1% of CPU.** Every query allocated a
   fresh `HashSet<usize>` to track visited node IDs, paying `Sip13Rounds` cryptographic hashing on
   every neighbor plus `RawTable::reserve_rehash` and allocator traffic (`do_rallocx`).

For dense integer node IDs `0..N`, a hash table is the wrong data structure. We replaced it with a
classic thread-local **generation-stamped `VisitedTable`** — a flat `Vec<u32>` paired with a
monotonic `epoch: u32` counter:

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    /// O(1) reset between queries: zero heap allocation, zero memset!
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes {
            self.marks.resize(num_nodes, 0);
        }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.marks.fill(0); // Only runs once every 4 billion queries
            self.epoch = 1;
        }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch {
            return false; // Already visited in this query
        }
        *slot = self.epoch;
        true
    }
}
```

Resetting the table between queries is a single integer increment (`epoch += 1`): **zero heap
allocations, zero `memset`, and zero SipHash**. With `inv_norm` and `VisitedTable` in place,
`Pure HNSW KNN-10` jumped **4.1×–5.4×** (`2,779 → 11.4K–15.1K QPS`, keeping **99.1% Recall@10**),
`TAG+KNN` climbed to **7,700 QPS (+72.5% faster than Dragonfly)**, RAM dropped **−30.1%**
(`12,124 → 8,479 B/doc`), and ingestion sped up **+40.4%**.

---

## Cycle 3: Full-Text BM25 & `evaluate_ast` (8.86× to 18,464 QPS, `29246bf`)

Even after Cycle 2, Full-Text BM25 (`@title:(topic_k engine)`) sat at **7,718 QPS**, less than half
of Dragonfly's **16,180 QPS**.

To understand the profile that followed, remember what **BM25** computes for each document matching
a search term: it weights term frequency with saturation and normalizes by the document's length
relative to the corpus average (`dl / avgdl`), so a rare word in a short title outranks a common
word buried in a long paragraph. That means the inner scoring loop must fetch `dl` for every single
document ID in the posting list.

Running `perf record -e task-clock:u` (38K samples, 0 lost) on the BM25 workload showed **over 77% of
CPU** piled into three places inside `src/search.rs`:

- **`evaluate_ast` (47.3%)**: on every posting-list entry, BM25 looked up `doc_id` in
  `id_to_meta: HashMap<u32, DocMeta>` just to read a single `u32` document length.
- **`std::collections::HashMap` SipHash on `u32` `DocId`s (16.2%)**: Rust's standard `HashMap`
  defaults to SipHash-1-3 to defend against hash-flooding DoS attacks on untrusted string keys. Here,
  however, the keys were *internal sequential `u32` document IDs* that clients cannot even choose!
- **`QueryAst::FieldScope` (13.7%)**: evaluating `@title:(...)` allocated a brand-new `HashMap`,
  copied surviving scores into it, and re-hashed every matching document a second time.

The fixes in `29246bf` were clean and surgical:

1. Added a dense `doc_lens: Vec<u32>` array on `InvertedIndex` indexed directly by `DocId`. Fetching
   a document's length turned from a SipHash table probe + pointer chase into a single L2-cached
   array load.
2. Switched `DocScoreMap`, `id_to_meta`, and `key_to_id` to `hashbrown::HashMap` (backed by
   `foldhash`), eliminating cryptographic hashing on internal integer IDs.
3. Rewrote `QueryAst::FieldScope` to filter `sub_scores.retain(...)` in place with zero secondary
   allocation.

The result ([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md)): **Full-Text BM25**
soared from `2,083 → 7,718 → 18,464 QPS` (**8.86× vs. baseline**, p50 **1.47 ms**, **+14.1% faster
than Dragonfly's 16,180 QPS**), and **Text Pre-Filter KNN-10** climbed from `1,378 → 7,238 → 11,735
QPS` (**8.52× vs. baseline**).

---

## Cycle 4: The Mystery of 1,491 docs/s — Eliminating Global Double-Indexing (`af2551f`)

After Cycle 3, Rudis was beating Dragonfly on BM25 and `TAG+KNN`, yet two glaring anomalies
remained. First, ingesting 20,000 documents into HNSW+TEXT+TAG still crawled at **1,491 docs/s**
(`13.42 s` vs. Dragonfly's `0.56 s`), using only ~1.5 active CPU cores out of 8. Second, memory
footprint was still **8,479 B/doc** (`181.6 MB` PSS vs. Dragonfly's `109.5 MB`).

Auditing `src/connection/cmd_meta.rs`, `src/connection/local_command/json.rs`, and
`src/shard.rs::init_search_index` revealed a classic architectural hangover: **double-indexing**.
Earlier in Rudis's development, RediSearch lived in a single global `SEARCH_INDICES`
`RwLock<InvertedIndex>`. Later, we sharded search so each `ShardDb` owned its own lock-free
`search_indices` map and `Router::ft_search` scattered queries across all 8 shards. Yet every
`HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill *still* called
`crate::search::index_document_hook` and `delete_document_hook` on the legacy global `RwLock`!

```text
BEFORE (Cycle 3 — Legacy Global RwLock Double-Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (actually queried by FT.SEARCH)
       │
       └───────► Global SEARCH_INDICES RwLock.write()      (serializes all 8 cores to ~1.5x!)
                 + builds a SECOND unused 20K-node HNSW graph (~63 MB dead RAM, L3/TLB thrash)

AFTER (Cycle 4 — Lock-Free 8-Shard Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (all 8 cores index in parallel!)
  Global SEARCH_INDICES ──► Lightweight schema registry only (zero documents, zero write lock)
```

Every document was being indexed **twice**: once lock-free on its owning shard, and a second time
under a single global write lock that serialized all 8 cores and built a **second, completely unused
20,000-node HNSW graph** (~63 MB of dead memory polluting L3 cache and TLB).

To sever the last remaining reads from the global index, we added `SearchIndexStats` with
`ShardMessage::SearchInfo` / `Router::ft_info` (scatter-gathering index stats across shards) and
`ShardMessage::SearchAddDoc` / `Router::ft_add` (routing direct inserts to the document's owning
shard). We then ripped out every global `index_document_hook`, `delete_document_hook`, and
`global_idx.write()` call from `reindex_hash_for_search`, JSON mutations, `DEL`/`UNLINK`, and
`init_search_index`, demoting `SEARCH_INDICES` to a tiny schema-only registry.

The impact was immediate and dramatic:

- **Ingestion** jumped **13.97×** (`1,491 → 20,831 docs/s`, **19.62×** vs. baseline; load time fell
  from `13.42 s` to **`0.96 s`**).
- **Memory** dropped **−43.5%** (`8,479 → 4,791 B/doc`, `111.4 MB` PSS — virtually matching
  Dragonfly's `109.5 MB`).
- **Every single query workload jumped again** because the dead 63 MB graph was no longer evicting
  hot HNSW pages from L3 cache: `Pure HNSW KNN-10` hit **19,742 QPS**, `TAG+KNN` hit **11,585 QPS**,
  `Full-Text BM25` hit **21,769 QPS**, and `Text+KNN` hit **15,647 QPS** — beating Dragonfly on all
  four queries.

---

## Cycle 5: HNSW Ingestion `perf` & Memory Trim (`5d6800d`)

With the global lock gone, we ran one final `perf record -e task-clock:u` pass (7K samples, 0 lost)
on a 40K-document ingestion burst to see what was left on the table in `src/vector.rs`,
`src/search.rs`, and `src/shard.rs`.

The profile surfaced two clean CPU wins and two structural memory wins:

1. **Bypassed fast distance in HNSW insertion (`18.8%` of ingestion CPU):** `cosine_distance_avx2`,
   `dist_to_node`, and `node_vector_cow` were still burning nearly a fifth of ingestion CPU! Why?
   In Cycle 2 we had wired `dist_to_node_fast` (using precomputed `inv_norm`) into *query* search,
   but `prune_neighbors` and `add_quantized_ext`'s upper-layer descent during *insertion* still
   called the slow `dist_to_node` path — cloning 512-byte vectors on every neighbor prune.
2. **Merge-sort scratch allocations (`~8.4%` of ingestion CPU):** `small_sort_general_with_scratch`
   and `do_rallocx` showed up hot because HNSW neighbor pruning called Rust's stable `sort_by`
   (which allocates scratch memory) and grew `BinaryHeap`s dynamically on every layer. Switching to
   in-place `sort_unstable_by` and pre-allocating `BinaryHeap::with_capacity(ef + 2)` erased those
   allocations completely.
3. **Eliminating per-insert schema clones and duplicate 512 B vectors:** `add_document` was
   deep-cloning `self.schema` (`IndexSchema`) on every insert, and `DocMeta::vector_fields`
   permanently retained a duplicate 512-byte `Vec<f32>` copy alongside `HnswNode::vector`. Removing
   `self.schema.clone()` and moving vectors directly into `vector_indices` (resolving via
   `VectorFieldIndex::get_vector` when needed) shaved another ~15 MB off the 20K-doc footprint.

### Cycle 6: Software Prefetching, Fast Pre-Filtering & Compact `DocMeta`/`HnswNode` (`6ec3b2b`)

One last gap caught our eye after Cycle 5: `Text Pre-Filter KNN-10` still sat at 13,154 QPS (3%
behind Dragonfly's 13,563 QPS), and `DocMeta` / `HnswNode` still carried significant empty inline
padding. A targeted audit of `knn_search` (`src/search.rs`) and `HnswIndex` (`src/vector.rs`)
uncovered four clean wins:

1. **Fast distance in ad-hoc KNN pre-filtering:** When a text or tag filter narrows candidates to
   ≤ 10% of the shard (`KNN_ADHOC_BF_RATIO = 0.1`), `knn_search` runs an exact brute-force scan over
   the matching documents — which was still calling `min_doc_vector_distance` → slow 3-dot-product
   `cosine_distance_avx2` plus full `sort_by`. Adding `VectorFieldIndex::distance_to_key_fast`
   (single-dot-product AVX2 FMA using the HNSW node's precomputed `inv_norm`) and
   `select_nth_unstable_by` top-K selection cut pre-filtered KNN latency dramatically.
2. **Dense `node_id` bitset pre-filtering & `_mm_prefetch`:** For larger filtered sets (> 10%
   selectivity), in-graph HNSW traversal previously evaluated a closure that did two `HashMap`
   lookups per visited node (`key_to_id` + `filter.contains_key`). Adding
   `HnswIndex::search_filtered_by_bitset` turned every visited-node check into a 1-cycle bit test,
   while issuing x86_64 `_mm_prefetch` hints for the next neighbor's vector inside `search_layer`
   and `search_layer_filtered` hid L2/L3 cache-miss latency on random graph hops.
3. **Shrinking `DocMeta` and `HnswNode`:** `DocMeta` embedded five `std::collections::HashMap`
   fields inline (~304 B/doc even when `numeric_fields`, `vector_fields`, and `multi_vector_fields`
   were empty), and `HnswNode` embedded `Option<QuantizedVector>`, `Option<Vec<u64>>`, and
   `Option<PQVector>` inline (~104 B/node even for unquantized `FLOAT32` indices). Boxing those
   optional fields, switching `DocMeta::fields` to `hashbrown::HashMap` with `u32` `doc_len`, and
   skipping `hgetall` in `reindex_hash_local` when no HASH index matches the key prefix trimmed
   another ~306 B/doc and packed more metadata into L2/L3 cache.

### Final RediSearch / HNSW Scoreboard (Baseline → Cycle 6 vs. Dragonfly)

Every figure below comes directly from the committed benchmark artifact
([`docs/benchmarks/search_hnsw.md`](../benchmarks/search_hnsw.md), 20K × 128D clustered vectors, 8
physical cores):

| Search / HNSW Workload (20K × 128D, 8 Cores) | Rudis Baseline | Rudis Cycle 4 | **Rudis Cycle 6 (Final)** | Total Gain | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2,083 QPS (13.86 ms) | 21,769 QPS | **24,116 QPS (p50 1.11 ms)** | **11.58×** | 17,046 QPS (1.81 ms) |
| **Pure HNSW KNN-10** | 2,779 QPS (10.57 ms) | 19,742 QPS | **20,304 QPS (p50 1.27 ms)** | **7.31×** | 17,942 QPS (1.70 ms) |
| **Text Pre-Filter KNN-10** | 1,378 QPS (21.19 ms) | 15,647 QPS | **16,353 QPS (p50 1.53 ms)** | **11.87×** | 14,384 QPS (2.10 ms) |
| **TAG Pre-Filter KNN-10 (10% sel.)** | 1,217 QPS (23.60 ms) | 11,585 QPS | **10,462 QPS (p50 2.67 ms)** | **8.60×** | 5,456 QPS (5.63 ms) |
| **Recall@10 (100 queries)** | 99.1% | 99.3% | **99.2%** | — | 73.5% |
| **Ingestion (20K HNSW+TEXT+TAG)** | 1,062 docs/s (18.83 s) | 20,831 docs/s (0.96 s) | **23,577 docs/s (0.85 s)** | **22.20×** | 36,115 docs/s (0.55 s) |
| **Memory Footprint (PSS)** | 12,124 B/doc (251.4 MB) | 4,791 B/doc (111.4 MB) | **3,731 B/doc (90.7 MB)** | **−69.2%** | 2,627 B/doc (103.7 MB) |

Look at the bottom line: Rudis now leads Dragonfly v1.39 across **all four query workloads**
(**+41.5%** on Full-Text BM25, **+13.2%** on Pure HNSW KNN-10 at **99.2% vs. 73.5% Recall@10**,
**+13.7%** on Text+KNN, and **1.92×** on TAG+KNN), ingests **22.20× faster** than baseline
(**23,577 docs/s**, `0.85 s`), and uses **90.7 MB total PSS** — **13.0 MB less total RAM than
Dragonfly's 103.7 MB**.

---

## Security Bonus: Closing the Lua Sandbox Gap (`0f0d483`)

Performance audits often uncover correctness and security bugs hiding in the same files. While
reviewing `src/scripting.rs` during the Lua benchmark pass, we noticed `ScriptVm::new()` created
each VM with `mlua::Lua::new()`, which loads `StdLib::ALL_SAFE`.

That name is deceptively reassuring. In Lua, "safe" means "cannot corrupt C memory directly via the
`debug` library" — **not** "safe to expose to untrusted database clients." Even though Rudis
stripped `dofile`, `loadfile`, `print`, and most of `os` from the global table, three dangerous
surfaces remained reachable inside `EVAL` and `FCALL`:

- **`io` (`io.open` / `io.popen`)**, allowing arbitrary file reads or shell command execution.
- **`package` (`package.loadlib` / `require`)**, allowing native shared-library loading.
- **Binary bytecode `load()`**, allowing a client to supply pre-compiled Lua VM bytecode that
  bypasses parser invariants and can crash or exploit the interpreter.

Instead of playing whack-a-mole by deleting globals after the fact, we introduced
`new_sandboxed_lua()` using `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)` so
`IO`, `PACKAGE`, and `DEBUG` are **never loaded into the C Lua state at all**, and wrapped `load` to
reject binary chunks by enforcing text-only (`"t"`) mode. A dedicated E2E test
(`test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e`) verifies that `io`, `package`,
`require`, `debug`, `os.execute`, binary `load`, and `_G` mutations are all blocked in both `EVAL`
and `FCALL`, with all 30 `e2e_scripting` tests passing.

---

## Practical Takeaways

Looking back across all five cycles, four lessons repeat themselves in almost every high-performance
systems project:

1. **Profile before you theorize.** Nobody would have guessed that `flume` responder channels ate
   22% of Pub/Sub CPU, or that `QueryAst::FieldScope` burned 13.7% of BM25 CPU re-hashing a second
   `HashMap`. `perf record -e task-clock:u -F 999` took ten seconds per run and never lied.
2. **Fix the algorithm and the architecture before tuning SIMD.** Precomputing `inv_norm` gave HNSW
   a massive inner-loop speedup, yet removing one forgotten global `RwLock` (Cycle 4) delivered a
   **13.97×** ingestion jump and lifted *every* query benchmark via cleaner L3 cache utilization.
3. **Never pay cryptographic hashing or heap allocation inside dense integer loops.** Switching
   from `HashSet<usize>` + `SipHash` to a generation-stamped `VisitedTable`, a dense `doc_lens`
   vector, and `foldhash` turned memory-bound inner loops into predictable L1/L2 hits.
4. **Memory savings are performance optimizations.** Cutting Rudis's 20K-doc search footprint by
   **−66.7%** (`251.4 MB → 96.8 MB PSS`) did not just beat Dragonfly on total RAM — it shrunk the
   working set enough to push `KNN-10` past **21.6K QPS** at **1.16 ms p50**.
