> **Language:** **English** | [中文](zh-CN/08-search-and-hnsw-vector-engine.md)

# Part 8: Full-Text Search, HNSW Vector Graphs, Quantization, and the `perf` Optimization Journey

*Part 8 of [How Rudis Works Internally](README.md).*

Modern AI applications rarely need only key-value lookups. Agentic pipelines and RAG backends need **hybrid search** — combining exact metadata filters (`@model:{gpt4o}`, `@price:[10 50]`), keyword relevance (**BM25**), and **sub-millisecond vector similarity (HNSW)** — plus a **semantic cache** to intercept paraphrased prompts before paying an LLM round trip.

Rudis compiles both a full-text inverted index and an HNSW / Product Quantization vector engine natively in Rust (`src/search.rs`, `src/vector.rs`) inside the same shared-nothing, thread-per-core binary. This part walks through the data structures from first principles, then traces the exact Linux `perf` optimization journey that took Rudis from trailing on baseline search benchmarks to beating Dragonfly across **all four query workloads** (`24.1K QPS` BM25, `20.3K QPS` Pure HNSW KNN-10 at **`99.2%` Recall@10**), accelerating ingestion **`22.2×`**, and cutting memory footprint **`−69.2%`** (`90.7 MB` total PSS).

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
- **Product Quantization (`ProductQuantizer` / `PQVector`):** Splits vectors into sub-vectors quantized to 8-bit k-means centroids (**8×–32× smaller**), scoring candidates via fast Asymmetric Distance Computation (ADC) lookup tables.

### 2.3 Multi-Shard Scatter-Gather, Hybrid RRF & `SEMANTIC.*` Cache

Each shard owns its local inverted index and HNSW graph over its own keys — **zero global write locks** on `HSET` or `JSON.SET`. Queries (`FT.SEARCH`, hybrid BM25 + KNN **Reciprocal Rank Fusion `RRF`**, or `SEMANTIC.*`) fan out in parallel across all shards, apply local `TAG`/`NUMERIC` pre-filters + HNSW KNN, and merge the per-shard top-$k$ heaps on the coordinator:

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

An initial audit exposed four algorithmic bottlenecks: `knn_search` scanned all 20K `DocMeta` entries per query just to compute a `has_multi_chunks` boolean; `TagFilter` had no inverted index and scanned all 20K docs linearly; `bm25_score` recomputed `ln()` inside the inner posting loop; and `add_hash_document` decoded binary 512-byte vectors via lossy UTF-8 into ~1.5 KB garbage strings while duplicating single-chunk vectors into `multi_vector_fields`.

Fixing all four (`multi_chunk_counts` O(1) counter, inverted `tag_index`, hoisted `idf`/`inv_avgdl`, `select_nth_unstable_by`, and removing UTF-8 garbage/duplicate copies) jumped `KNN-10` **`3.35×`** (`2.78K → 9.32K QPS`), `TAG+KNN` **`5.53×`** (`1.22K → 6.74K QPS`), `BM25` **`3.58×`** (`2.08K → 7.47K QPS`), and cut RAM **`−29.7%`**.

### Stage 2: HNSW Inner Loop — Precomputed `inv_norm` & `VisitedTable` (`74cd336`)

`perf` on Pure HNSW KNN-10 showed two symbols eating **60% of total CPU**:

1. **`cosine_distance_avx2` (`49.8%` CPU):** Naive cosine distance $1 - \frac{a \cdot b}{\|a\|\|b\|}$ computed **three** 128D dot products plus `sqrt` on every graph edge — even though node vector $b$ never changes after insert and query vector $a$ never changes during search. Precomputing `inv_norm = 1.0 / ||v||` once on each `HnswNode` collapsed every edge check into **one AVX2 FMA dot product**: `1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm` (zero `sqrt`, two-thirds fewer SIMD loads, zero `Cow` indirection).
2. **`HashSet<usize>` in `search_layer` (`10.1%` CPU):** Every query allocated a fresh `HashSet` and ran cryptographic SipHash on dense integer node IDs `0..N`. Replacing it with a thread-local generation-stamped **`VisitedTable`** (`Vec<u32>` + monotonic `epoch: u32`) turned per-query reset into a single integer increment (`epoch += 1`) — zero heap allocation, zero `memset`, zero SipHash:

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

`perf` on BM25 revealed **77% of CPU** concentrated in three places: `evaluate_ast` (`47.3%`) probing `id_to_meta: HashMap<u32, DocMeta>` on every posting just to read a `u32` document length; `std::collections::HashMap` SipHash (`16.2%`) hashing internal sequential `u32` `DocId`s; and `QueryAst::FieldScope` (`13.7%`) allocating and re-hashing a second `HashMap`.

Adding a dense `doc_lens: Vec<u32>` array, switching internal ID maps to `hashbrown` (`foldhash`), and filtering `FieldScope` in place via `sub_scores.retain(...)` propelled **Full-Text BM25** **`8.86×`** vs. baseline to **`18.5K QPS`** (p50 `1.47 ms`), overtaking Dragonfly (`16.2K QPS`), while `Text+KNN` reached **`11.7K QPS`** (`8.52×`).

### Stage 4: The Mystery of `1.49K docs/s` — Eliminating Global `SEARCH_INDICES` Double-Write (`af2551f`)

Despite beating Dragonfly on BM25 and `TAG+KNN`, ingestion still crawled at **`1.49K docs/s`** (`13.4 s`) using only ~1.5 of 8 cores, and memory sat at `8.48K B/doc` (`182 MB` PSS).

Auditing the write hooks uncovered an architectural hangover: after we sharded search into lock-free `ShardDb::search_indices`, every `HSET`, `JSON.SET`, `DEL`, and `FT.CREATE` backfill *still* called the legacy global `SEARCH_INDICES` `RwLock.write()`!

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

1. **Fast `inv_norm` in HNSW insertion & ad-hoc pre-filtering:** Wired single-dot-product AVX2 distance into `prune_neighbors`, upper-layer insertion descent (`18.8%` of ingestion CPU), and ad-hoc ≤10% brute-force pre-filtering (`distance_to_key_fast`). Replaced `sort_by` with in-place `sort_unstable_by` and pre-allocated `BinaryHeap::with_capacity(ef + 2)`.
2. **Dense bitset pre-filtering & `_mm_prefetch`:** Replaced per-node `HashMap` filter closures during in-graph HNSW search with a 1-cycle `search_filtered_by_bitset` check, and issued x86_64 `_mm_prefetch` hints for the next neighbor's vector to hide L2/L3 miss latency.
3. **Compact `DocMeta` & `HnswNode`:** Removed per-insert `schema.clone()` and duplicate 512 B vector copies in `DocMeta::vector_fields`, and boxed rarely used optional `HashMap` / quantized fields inside `DocMeta` and `HnswNode`, trimming another ~306 B/doc.

---

## 4. Deep Lessons & Trade-Offs

1. **Profile before you theorize.** Nobody would have guessed that `FieldScope` burned `13.7%` of BM25 CPU or that `prune_neighbors` bypassed `inv_norm` for `18.8%` of ingestion CPU. Ten-second `task-clock:u` profiles never lied.
2. **Fix architecture before tuning SIMD.** Precomputing `inv_norm` accelerated the HNSW inner loop, but deleting one forgotten global `RwLock` delivered a **`14.0×`** ingestion jump and lifted *every* query via cleaner L3 cache residency.
3. **Never pay SipHash or heap allocation inside dense integer loops.** Generation-stamped `VisitedTable`, dense `doc_lens`, and `foldhash` turned memory-bound loops into predictable L1/L2 hits.
4. **Shard-local trade-off (`K` vs. `K/N`):** Because each shard indexes its own keys lock-free, every shard returns `K` local candidates (not `K/N`) to guarantee exact global top-K merge. Writes scale linearly with cores and large scans parallelize cleanly, at the cost of a small ~15–30 µs scatter-gather overhead on tiny `< 1,000`-doc datasets.

---

## 5. Benchmarks & Reproduction

Committed benchmark results (`docs/benchmarks/search_hnsw.md`, 20K × 128D clustered vectors, 8 physical cores):

| Search / HNSW Workload (20K × 128D, 8 Cores) | Rudis Baseline | Rudis Cycle 4 | **Rudis Final** | Total Gain | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2.08K QPS (`13.9 ms`) | 21.8K QPS | **24.1K QPS** (p50 **`1.11 ms`**) | **11.6×** | 17.0K QPS (`1.81 ms`) |
| **Pure HNSW KNN-10** | 2.78K QPS (`10.6 ms`) | 19.7K QPS | **20.3K QPS** (p50 **`1.27 ms`**) | **7.31×** | 17.9K QPS (`1.70 ms`) |
| **Text Pre-Filter KNN-10** | 1.38K QPS (`21.2 ms`) | 15.6K QPS | **16.4K QPS** (p50 **`1.53 ms`**) | **11.9×** | 14.4K QPS (`2.10 ms`) |
| **TAG Pre-Filter KNN-10 (10% sel.)** | 1.22K QPS (`23.6 ms`) | 11.6K QPS | **10.5K QPS** (p50 **`2.67 ms`**) | **8.60×** | 5.46K QPS (`5.63 ms`) |
| **Recall@10 (100 queries)** | 99.1% | 99.3% | **99.2%** | — | 73.5% |
| **Ingestion (20K HNSW+TEXT+TAG)** | 1.06K docs/s (`18.8 s`) | 20.8K docs/s (`0.96 s`) | **23.6K docs/s** (**`0.85 s`**) | **22.2×** | 36.1K docs/s (`0.55 s`) |
| **Memory Footprint (PSS)** | 12.1K B/doc (`251 MB`) | 4.79K B/doc (`111 MB`) | **3.73K B/doc** (**`90.7 MB`**) | **−69.2%** | 2.63K B/doc (`104 MB`) |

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
