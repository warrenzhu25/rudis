> **Language:** **English** | [中文](zh-CN/08-search-and-hnsw-vector-engine.md)

# Part 8: Full-Text Search, HNSW Vector Graphs, Quantization, and the `perf` Optimization Journey

*Part 8 of [How Rudis Works Internally](README.md).*

Modern AI applications rarely need only key-value lookups. Agentic pipelines and RAG backends need **hybrid search** — combining exact metadata filters (`@model:{gpt4o}`, `@price:[10 50]`), keyword relevance (**BM25**, the standard probabilistic ranking formula for full-text search), and **sub-millisecond vector similarity (HNSW**, a multi-layer proximity graph for approximate nearest-neighbor search) — plus a **semantic cache** to intercept paraphrased prompts before paying an LLM round trip.

Rudis compiles both a full-text inverted index and an HNSW / **Product Quantization (PQ)** (a vector compression technique that replaces sub-vectors with compact 8-bit centroid codes) vector engine natively in Rust (`src/search.rs`, `src/vector.rs`) inside the same shared-nothing, thread-per-core binary. This part walks through the data structures from first principles, then traces the exact Linux `perf` optimization journey that took Rudis from trailing on baseline search benchmarks to beating Dragonfly across **all four query workloads** (`24.1K QPS` BM25, `20.3K QPS` Pure HNSW KNN-10 at **`99.2%` Recall@10** — the fraction of true top-10 nearest neighbors found compared to exact brute-force search), accelerating ingestion **`22.2×`**, and cutting memory footprint **`−69.2%`** (`90.7 MB` total **PSS**, or Proportional Set Size — actual physical RAM usage).

---

## 1. Background: Why Keyword-Only and Brute-Force Vector Scans Break Down

Scanning a million hashes with substring matching is $O(N)$ — far too slow for interactive search. Yet keyword search alone fails when two prompts mean the same thing with different words (*"reset my password"* vs. *"I forgot my login credentials"*). Converting text into dense **embedding vectors** (64 to 1,536 floats) turns semantic similarity into geometric distance (`COSINE`, `L2`, or `IP`), but exact brute-force KNN takes $O(N \cdot d)$ math per query — unusable at million-vector scale.

At the same time, bolting search onto a database as an external C module creates friction: FFI marshalling overhead, global mutexes that serialize writes across cores, and separate memory management. Here is how Rudis's native Rust engine compares to external RediSearch and Dragonfly Search:

| Design Axis | RediSearch (C Module) | Dragonfly Search | Rudis (`src/search.rs` + `src/vector.rs`) |
|---|---|---|---|
| **Integration** | External C module (`RM_*` API + global locks) | Native C++ per-shard index | **Native Rust**, compiled into core (zero FFI boundary) |
| **Index Partitioning** | Single global inverted + HNSW index | Shard-local inverted + HNSW, scatter-gather | **Shard-local** inverted + HNSW/Flat/PQ; parallel scatter-gather + top-K merge |
| **Vector Data Types** | `FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16` | `FLOAT32` | **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, `UINT8`** |
| **Memory Compression** | Raw float vectors | Raw float vectors | Built-in **Scalar Quantization (`INT8`) + Product Quantization (`PQVector`, 8×–32× RAM reduction)** |
| **LLM Semantic Cache** | External app wrapper | External | **First-class `SEMANTIC.*` command family** (`SemanticCache` with TTL & scope isolation) |

---

## 2. Architecture: Inverted Index, HNSW, Quantization & Semantic Cache

### 2.1 Inverted Index & BM25 (`src/search.rs`)

At write time (`HSET` or `JSON.SET`), Rudis tokenizes `TEXT` fields and maintains a shard-local inverted index mapping `term -> sorted posting list of DocIds` with term frequencies and field weights. Queries rank matches using **BM25**:

- **Term Frequency (TF) with saturation:** Mentioning `"uring"` 5 times beats 1 time, but 500 times does not score 100× higher.
- **Inverse Document Frequency (IDF):** Rare terms (`"memfd_create"`) carry far more weight than common words (`"the"`).
- **Document length normalization (`dl / avgdl`):** A match in a 10-word title outranks a single mention buried in a 10,000-word essay.

`TAG` fields (exact categories like `@model:{gpt4o}`) build inverted tag sets and `NUMERIC` fields build sorted range maps so metadata filters narrow candidates before scoring.

### 2.2 HNSW Proximity Graphs & Product Quantization (`src/vector.rs`)

**HNSW (Hierarchical Navigable Small World)** organizes vectors into a multi-layer proximity graph — an express highway system in high-dimensional space:

- **Upper layers** are sparse long-range links: search enters at the top and greedily hops straight into the right neighborhood.
- **Layer 0** contains every vector with dense local links: a bounded beam search finds top-$k$ neighbors in roughly $O(\log N)$ distance evaluations.
- Three knobs tune speed, recall, and RAM: **`M`** (max neighbors per node, default `16`), **`EF_CONSTRUCTION`** (build beam width, default `200`), and **`EF_RUNTIME`** (query beam width, default `10`).

**Why quantization is essential:** A single 1,536-dim `FLOAT32` embedding consumes `6,144 B` before graph edges — `61.4 GiB` for 10M vectors. Rudis supports three tiers of compression:

- **Half-precision (`FLOAT16` / `BFLOAT16`):** 2 bytes/dim (**2× smaller**), virtually lossless.
- **Scalar Quantization (`SQ8` / `INT8` / `UINT8`):** 1 byte/dim (**4× smaller**) with minimal recall impact.
- **Product Quantization (`PQ`, implemented via `ProductQuantizer` / `PQVector`):** Splits each high-dimensional vector into smaller sub-vectors and replaces each sub-vector with an 8-bit ID pointing to its nearest k-means cluster centroid (**8×–32× smaller**), scoring candidates via fast Asymmetric Distance Computation (ADC) lookup tables.

### 2.3 Multi-Shard Scatter-Gather, Hybrid RRF & `SEMANTIC.*` Cache

Each shard owns its local inverted index and HNSW graph over its own keys — **zero global write locks** on `HSET` or `JSON.SET`. Queries (`FT.SEARCH`, hybrid BM25 + KNN via **Reciprocal Rank Fusion (`RRF`)** — merging keyword and vector rankings by summing `1 / (k + rank)` — or `SEMANTIC.*`) fan out in parallel across all shards, apply local `TAG`/`NUMERIC` pre-filters + HNSW KNN, and merge the per-shard top-$k$ heaps on the coordinator:

```text
  Client ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ Coordinating Shard (parallel fan-out)
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG filter  TAG filter  TAG filter  TAG filter
    + Local     + Local     + Local     + Local
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               Merge Per-Shard Top-K Heaps ──► Reply (p50 = 0.71 ms)
```

Running `examples/semantic_cache/semantic_cache.py` (503 indexed 64D vectors across 4 shards) delivers **`0.71 ms` p50** and **`1.77 ms` p99** end-to-end.

---

## 3. The `perf` Optimization Journey: From Trailing Baseline to Clean Sweep

To benchmark honestly, we built a **20,000-document** dataset (`doc:0..19999`) with a 6-word `TEXT` title, a 10-bucket `TAG` category (10% selectivity), and a **128D unit-normalized clustered `FLOAT32` embedding** (`M=16`, `EF_CONSTRUCTION=64`, `COSINE`), measuring Recall@10 against exact brute-force cosine similarity across 100 queries on 8 pinned physical cores (clients on 8 disjoint physical cores).

On the baseline run, Rudis achieved **`99.1%` Recall@10** (vs. Dragonfly's `72.9%`), but trailed heavily on throughput (`2.78K` vs. `15.5K QPS` on Pure HNSW KNN-10; `2.08K` vs. `16.2K QPS` on BM25), ingestion (`1.06K docs/s`), and RAM (`12.1K B/doc`).

Rather than guessing, we attached Linux `perf` on every cycle:

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

Using `-e task-clock:u` at `999 Hz` works unprivileged on cloud VMs with zero lost samples and points straight at the exact Rust symbols burning CPU.

### Stage 1: Clearing Hidden O(N) Scans (`155710b`)

An initial audit exposed four algorithmic bottlenecks: vector search (`knn_search`) scanned all 20K per-document metadata records (`DocMeta`) on every query just to check whether any document had multiple vector chunks; tag filtering (`TagFilter`) lacked an inverted index and scanned all 20K docs linearly; BM25 scoring (`bm25_score`) recomputed `ln()` inside the inner posting loop; and hash document ingestion (`add_hash_document`) decoded binary 512-byte vectors via lossy UTF-8 into ~1.5 KB garbage strings while duplicating single-chunk vectors into a multi-vector map.

Fixing all four — tracking multi-chunk fields with an O(1) counter, adding an inverted tag index (`tag_index`), hoisting `idf` and inverse average document length out of the inner loop, using partial selection (`select_nth_unstable_by`), and removing the UTF-8 garbage and duplicate vector copies — jumped `KNN-10` **`3.35×`** (`2.78K → 9.32K QPS`), `TAG+KNN` **`5.53×`** (`1.22K → 6.74K QPS`), `BM25` **`3.58×`** (`2.08K → 7.47K QPS`), and cut RAM **`−29.7%`**.

### Stage 2: HNSW Inner Loop — Precomputed `inv_norm` & `VisitedTable` (`74cd336`)

`perf` on Pure HNSW KNN-10 showed two symbols eating **60% of total CPU**:

1. **SIMD cosine distance (`cosine_distance_avx2`, `49.8%` CPU):** Naive cosine distance $1 - \frac{a \cdot b}{\|a\|\|b\|}$ computed **three** 128D dot products plus `sqrt` on every graph edge — even though stored node vector $b$ never changes after insert and query vector $a$ never changes during search. Precomputing each vector's inverse length (`inv_norm = 1.0 / ||v||`) once on each graph node (`HnswNode`) collapsed every edge check into **one AVX2 FMA (256-bit SIMD fused multiply-add) dot product**: `1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm` (zero `sqrt`, two-thirds fewer SIMD loads, zero `Cow` indirection).
2. **Visited-node `HashSet<usize>` in graph traversal (`search_layer`, `10.1%` CPU):** Every query allocated a fresh `HashSet` and ran cryptographic SipHash on dense integer node IDs `0..N`. Replacing it with a thread-local generation-stamped **`VisitedTable`** (a reusable `Vec<u32>` paired with a monotonic `epoch` counter) turned per-query reset into a single integer increment (`epoch += 1`) — zero heap allocation, zero `memset`, zero SipHash:

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes { self.marks.resize(num_nodes, 0); }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 { self.marks.fill(0); self.epoch = 1; }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch { return false; }
        *slot = self.epoch;
        true
    }
}
```

Result: `Pure HNSW KNN-10` reached **`4.1×–5.4×`** (`11.4K–15.1K QPS`, preserving **`99.1%` Recall@10**), `TAG+KNN` hit `7.70K QPS`, and RAM dropped to `8.48K B/doc`.

### Stage 3: Full-Text BM25 — **`8.86×`** to **`18.5K QPS`** (`29246bf`)

`perf` on BM25 revealed **77% of CPU** concentrated in three places: query AST evaluation (`evaluate_ast`, `47.3%`) probing the `HashMap<u32, DocMeta>` metadata table on every posting just to read a `u32` document length; Rust's default `std::collections::HashMap` SipHash (`16.2%`) hashing internal sequential `u32` document IDs; and field-scoped queries (`QueryAst::FieldScope`, `13.7%`) allocating and re-hashing a second `HashMap`.

Adding a dense document-length array (`doc_lens: Vec<u32>`), switching internal ID maps to `hashbrown` with `foldhash` (a fast non-cryptographic hash), and filtering field-scoped scores in place via `sub_scores.retain(...)` propelled **Full-Text BM25** **`8.86×`** vs. baseline to **`18.5K QPS`** (p50 `1.47 ms`), overtaking Dragonfly (`16.2K QPS`), while `Text+KNN` reached **`11.7K QPS`** (`8.52×`).

### Stage 4: The Mystery of `1.49K docs/s` — Eliminating Global `SEARCH_INDICES` Double-Write (`af2551f`)

Despite beating Dragonfly on BM25 and `TAG+KNN`, ingestion still crawled at **`1.49K docs/s`** (`13.4 s`) using only ~1.5 of 8 cores, and memory sat at `8.48K B/doc` (`182 MB` PSS).

Auditing the write hooks uncovered an architectural hangover: after we sharded search into lock-free per-shard index maps (`ShardDb::search_indices`), every `HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill *still* acquired the legacy global index registry's (`SEARCH_INDICES`) `RwLock.write()`!

```text
BEFORE (Legacy Global RwLock Double-Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (actually queried by FT.SEARCH)
       │
       └───────► Global SEARCH_INDICES RwLock.write()      (serializes 8 cores to ~1.5×!)
                 + builds a SECOND unused 20K-node HNSW graph (~63 MB dead RAM, L3 thrash)

AFTER (Lock-Free 8-Shard Indexing):
  Shard 0..7 ──► Local lock-free ShardDb::search_indices   (all 8 cores index in parallel!)
  Global SEARCH_INDICES ──► Lightweight schema registry only (zero documents, zero write lock)
```

Demoting `SEARCH_INDICES` to a tiny schema-only registry and routing `FT.INFO` / `FT.ADD` directly across shards delivered an instant step-change:

- **Ingestion** jumped **`14.0×`** (`1.49K → 20.8K docs/s`, `0.96 s`).
- **Memory** dropped **`−43.5%`** (`8.48K → 4.79K B/doc`, `111 MB` PSS).
- **Every query workload jumped again** because the dead 63 MB graph stopped evicting hot HNSW pages from L3 cache: `Pure HNSW KNN-10` hit **`19.7K QPS`** and `BM25` hit **`21.8K QPS`**.

### Stage 5: Ingestion `perf`, Prefetching & Compact Structs (`5d6800d`, `6ec3b2b`)

Two final targeted passes squeezed out the remaining CPU and memory overhead:

1. **Fast `inv_norm` in HNSW insertion & ad-hoc pre-filtering:** Wired single-dot-product AVX2 distance into neighbor pruning (`prune_neighbors`), upper-layer insertion descent (`18.8%` of ingestion CPU), and low-selectivity (≤10%) brute-force pre-filtering (`distance_to_key_fast`). Replaced stable `sort_by` with in-place `sort_unstable_by` and pre-allocated the candidate heap (`BinaryHeap::with_capacity(ef + 2)`).
2. **Dense bitset pre-filtering & `_mm_prefetch`:** Replaced per-node `HashMap` filter checks during in-graph HNSW traversal with a 1-cycle dense bitset lookup (`search_filtered_by_bitset`), and issued x86_64 `_mm_prefetch` hints (CPU software prefetch instructions) for the next neighbor's vector to hide L2/L3 cache-miss latency.
3. **Compact document & graph structs:** Removed per-insert schema cloning and duplicate 512 B vector copies inside per-document metadata (`DocMeta`), and boxed rarely used optional maps and quantized fields inside `DocMeta` and `HnswNode`, trimming another ~306 B/doc.

---

## 4. Deep Lessons & Trade-Offs

1. **Profile before you theorize.** Nobody would have guessed that `FieldScope` burned `13.7%` of BM25 CPU or that `prune_neighbors` bypassed `inv_norm` for `18.8%` of ingestion CPU. Ten-second `task-clock:u` profiles never lied.
2. **Fix architecture before tuning SIMD.** Precomputing `inv_norm` accelerated the HNSW inner loop, but deleting one forgotten global `RwLock` delivered a **`14.0×`** ingestion jump and lifted *every* query via cleaner L3 cache residency.
3. **Never pay SipHash or heap allocation inside dense integer loops.** Generation-stamped `VisitedTable`, dense `doc_lens`, and `foldhash` turned memory-bound loops into predictable L1/L2 hits.
4. **Shard-local trade-off (`K` vs. `K/N`):** Because each shard indexes its own keys lock-free, every shard returns `K` local candidates (not `K/N`) to guarantee exact global top-K merge. Writes scale linearly with cores and large scans parallelize cleanly, at the cost of a small ~15–30 µs scatter-gather overhead on tiny `< 1,000`-doc datasets.

---

## 5. Benchmarks & Reproduction

Committed benchmark results (`docs/benchmarks/search_hnsw.md`, 20K × 128D clustered vectors, 8 physical cores):

**Query Throughput & Latency (20K × 128D, 8 Cores):**

| Query Workload | Baseline (K QPS) | Baseline P50 (ms) | Cycle 4 (K QPS) | Rudis Final (K QPS) | Rudis P50 (ms) | Dragonfly v1.39 (K QPS) | Dragonfly P50 (ms) | Gain |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2.08 | 13.9 | 21.8 | **24.1** | **1.11** | 17.0 | 1.81 | **11.6×** |
| **Pure HNSW KNN-10** | 2.78 | 10.6 | 19.7 | **20.3** | **1.27** | 17.9 | 1.70 | **7.31×** |
| **Text Pre-Filter KNN-10** | 1.38 | 21.2 | 15.6 | **16.4** | **1.53** | 14.4 | 2.10 | **11.9×** |
| **TAG Pre-Filter KNN-10 (10% sel.)** | 1.22 | 23.6 | 11.6 | **10.5** | **2.67** | 5.46 | 5.63 | **8.60×** |

**Recall, Ingestion & Memory Footprint (20K × 128D, 8 Cores):**

| Metric | Rudis Baseline | Rudis Cycle 4 | Rudis Final | Dragonfly v1.39 | Gain |
|---|---:|---:|---:|---:|---:|
| **Recall@10 (100 queries, %)** | 99.1 | 99.3 | **99.2** | 73.5 | — |
| **Ingestion Rate (K docs/s)** | 1.06 | 20.8 | **23.6** | 36.1 | **22.2×** |
| **Ingestion Time (s)** | 18.8 | 0.96 | **0.85** | 0.55 | — |
| **Memory per Doc (KB/doc)** | 12.1 | 4.79 | **3.73** | 2.63 | **−69.2%** |
| **Total Memory PSS (MB)** | 251 | 111 | **90.7** | 104 | — |

Rudis leads Dragonfly v1.39 across **all four query workloads** (`+41.5%` BM25, `+13.2%` Pure HNSW KNN-10 at **`99.2%` vs. `73.5%` Recall@10**, `+13.7%` Text+KNN, and **`1.92×`** TAG+KNN) while using **`13.0 MB` less total PSS** (`90.7 MB` vs. `104 MB`).

### Reproducing Locally

```bash
cargo build --release
# Full-Text BM25 + HNSW + TAG/Text pre-filter benchmark (docs/benchmarks/search_hnsw.md)
python3 scripts/benchmark_search_hnsw.py
# Sub-millisecond LLM Semantic Cache demo (p50 = 0.71 ms)
python3 examples/semantic_cache/semantic_cache.py
```

---

[← Part 7: NVMe Tiered Storage & AI KV-Cache](07-nvme-tiering-and-ai-kv-cache.md) | [Series Index](README.md) | [Part 9: Pub/Sub, Streams & Kafka Gateway →](09-pubsub-streams-and-kafka-gateway.md)
