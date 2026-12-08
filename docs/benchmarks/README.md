# Rudis Performance & Benchmark Suite

This directory contains the performance evaluations, scalability analyses, and architectural benchmark
reports for **Rudis v0.1.0**, an in-memory data structure store written in Rust around a shared-nothing,
thread-per-core, Linux `io_uring` (Monoio) architecture. Every report below states its own methodology,
hardware, and — where one exists — the raw result file it was checked against; several reports explicitly
correct numbers from earlier revisions once fresher data became available; read each report's own data
provenance note before quoting a figure from it.

> **Dragonfly version caveat:** the headline 16-core comparison
> ([`../benchmark_multicore_results.md`](../benchmark_multicore_results.md)) was rerun against
> **Dragonfly v2.1** after we found that v1.39 answers pipelined `GET`s of values over ~64 bytes about 5×
> slower than v2.1. Every report below that names **Dragonfly v1.39 / v1.39.0** was run against that older
> release, so its Dragonfly figures — read-heavy and pipelined workloads in particular — may understate
> current Dragonfly. Treat Rudis-vs-Dragonfly ratios in those reports as provisional until rerun on v2.1.

---

## Benchmark Index

| Report | Focus | Headline, As Currently Verified |
| :--- | :--- | :--- |
| **[`baseline.md`](baseline.md)** | Pre-optimization 1-32 thread scaling baseline (unbatched response writes). First entry in the baseline -> write-batching -> squashing optimization sequence. | Peaks at **297,049 ops/sec** (16 threads); write-serialization bottleneck at pipeline depth 100 motivates the next two reports. |
| **[`write_batching.md`](write_batching.md)** | Effect of coalescing all responses from one read cycle into a single `io_uring` write. Second entry in the sequence. | Single-thread throughput rises **13.5x** (60,487 -> 816,937 ops/sec); p99 latency falls from 80.90 ms to 7.30 ms. |
| **[`squashed_scaling.md`](squashed_scaling.md)** | Full 1-32 thread sweep after adding cross-shard pipeline squashing, pre-allocated responders, and `mimalloc`. Third and final entry in the sequence. | Peaks at **2,904,558 ops/sec** (16 threads), a further **4.1x** over write-batching alone. |
| **[`pipeline_squashing.md`](pipeline_squashing.md)** | 16-thread deep dive on the squashed architecture, with a same-configuration Dragonfly comparison. | Rudis **2,634,081 ops/sec** vs. Dragonfly **1,910,371 ops/sec** (**+37.9%**) at 16 threads. |
| **[`benchmark_vs_dragonfly_valkey.md`](benchmark_vs_dragonfly_valkey.md)** | Rudis vs. Dragonfly v1.39.0 across 9 single- and multi-key workloads (8 physical cores). Historical 3-way Valkey data is called out as stale and not reproduced. | Matches or beats Dragonfly on all 9 workloads: pipelined `SET` (+51%), `GET` (+120%), `Mixed` (+91%); unpipelined `P=1` (+0.3% to +6.7%); scattered `MGET` (+17.7%), `MSET` (+33.7%), and co-located `MGET` (+21.2%). |
| **[`multi_command_comparison.md`](multi_command_comparison.md)** | Rudis vs. Dragonfly v1.39.0 across 16 common Redis commands at 8 and 16 physical cores (strict physical-core isolation). | Rudis leads all 16 commands at **8 cores** (+29.1% to +170.9%) and widens its lead at **16 cores** (+43.9% to +210.8%, up to **4.61M ops/sec**) with lower `p99` on every command. |
| **[`geospatial_benchmark_vs_dragonfly.md`](geospatial_benchmark_vs_dragonfly.md)** | Rudis vs. Dragonfly v1.39.0 on `GEOADD`/`GEODIST`/`GEORADIUS`/`GEOSEARCH` (8 physical cores). | Rudis leads all 5 geospatial workloads, from **+137.5%** (`GEODIST`) to **+222.9%** (`GEOADD`). No committed raw JSON for this run; only the reported deltas' internal arithmetic was verified. |
| **[`tiered_storage.md`](tiered_storage.md)** | NVMe/SSD cold-data offloading: DRAM-vs-tiered comparison, thread-count scaling (4/8/16), and a Dragonfly tiered-mode comparison. | Sustains **827,826 GET ops/sec** at 0.66 ms p50 with ~72.4x memory expansion (32 MB DRAM ceiling, 2.43 GB resident on NVMe); leads Dragonfly's tiered mode by 2.1x-4.5x. |
| **[`vector_search.md`](vector_search.md)** | In-memory HNSW approximate nearest-neighbor search with 8-bit scalar quantization (SQ8). | SQ8 gives a **75% DRAM reduction** (512 B -> 128 B/vector) for a ~1.8-point Recall@10 cost (53.0% vs. 54.8%). Single-run figures; no committed result file. |
| **[`comprehensive_performance_guide.md`](comprehensive_performance_guide.md)** | Master whitepaper: payload-size sweep, pipeline-depth sweep, specialized engines (JSON, Streams, probabilistic, geo, vector, transactions), tail-latency SLAs, and a competitor summary. | Up to **8.40 GB/s (67.2 Gbps)** on 64 KB payload writes; competitor section (Section 6) is corrected in this revision to match `benchmark_common_commands_results.json` and `benchmark_multicore_results.json`. |
| **[`production_benchmark_validation.md`](production_benchmark_validation.md)** | Regression check of steady-state SET/GET throughput after landing panic isolation, signal handling, `maxclients` limits, telemetry, and multi-key ACL enforcement. | **1,551,947 ops/sec** `SET` / **886,960 ops/sec** `GET` (8 physical cores, pipeline 16, 1 KB). `SET` shows no regression against the comparable configuration in `benchmark_vs_dragonfly_valkey.md`; `GET` reads 40.8% below that baseline's mean but within its documented high-variance band, and is flagged as inconclusive rather than confirmed. |
| **[`scaling_and_profiling_report.md`](scaling_and_profiling_report.md)** | 1-32 core scaling curve for `SET`/`GET`/50:50 Mixed, plus a Linux `perf` CPU hotspot profile at 16 cores. | `GET` peaks at **4,251,151 ops/sec** (8 cores); no `pthread_mutex`/`futex`/CAS symbols appear in the top-30 profiled hotspots, consistent with the shared-nothing design. |
| **[`rdb_snapshot.md`](rdb_snapshot.md)** | 5-way RDB snapshot & cold-load benchmark (1M × 1 KB random data, 8 cores): Rudis vs. Valkey (1×8 and 8×1 multi-process) vs. Dragonfly (RDB and Native DFS). | **1.97 s** idle `BGSAVE` (503.5 MB/s), **90.5%** write retention at **2.72 ms p99.9**, and only **+52.5 MB** active PSS spike (vs. **+941.4 MB** CoW spike on Valkey 8×1 multi-process and **+729.1 MB** on Dragonfly RDB). |
| **[`pubsub.md`](pubsub.md)** | 5-workload Pub/Sub & Sharded Pub/Sub benchmark (8 cores, 64 B): Rudis vs. Valkey 8.1.9 vs. Dragonfly v1.39. | Leads all throughput workloads: **3.55M pub/s** no-sub (4.16× Valkey), **9.27M deliv/s** on 1→100 fan-out (+48% Dragonfly, 2.99× Valkey), **1.01M pub/s** on 64ch `PUBLISH` (2.09× Dragonfly), **1.06M pub/s** on 64ch `SPUBLISH` (2.07× Dragonfly), and **564 µs p99.9** E2E latency. |
| **[`subsystems.md`](subsystems.md)** | Full subsystem coverage (8 cores): Lua (`EVAL`/`EVALSHA`/`FCALL`), Streams (`XADD`/`XREAD`), JSON, Probabilistic (`PFADD`/`PFCOUNT`/`BF`/`CMS`/`TOPK`), `BLPOP`, and ACL/TLS 1.3 overhead. | Beats Valkey & Dragonfly on Lua (332K–342K/s), Streams (4.4–4.7× Valkey), JSON (1.67–1.91M/s), and HLL (2.2–4.8×); `BF`/`CMS`/`TOPK` 2.2–2.5M/s; ~0% ACL/TLS 1.3 overhead. |
| **[`aof_persistence.md`](aof_persistence.md)** | AOF `everysec`, active `BGREWRITEAOF`, and cold AOF replay (500K × 1 KB, 8 cores, real NVMe): Rudis vs. Valkey 8.1.9. | **2.21×** steady AOF throughput (520K vs. 235K/s), **2.92×** active rewrite throughput (84.4% retention), **2.7×** smaller PSS spike (+39.9 vs. +108 MB), and **14.2×** faster cold AOF replay (0.54 s vs. 7.63 s). |
| **[`search_hnsw.md`](search_hnsw.md)** | End-to-end RediSearch & HNSW benchmark (20K × 128D clustered vectors, 8 cores): Rudis vs. Dragonfly v1.39. | After 6 `perf`-driven waves + lock-free per-shard indexing: leads Dragonfly on **all 4 query workloads** and **total RAM** — **24,116 QPS** BM25 (+41.5%), **20,304 QPS** KNN-10 (+13.2%, **99.2% vs. 73.5% Recall@10**), **16,353 QPS** `Text+KNN` (+13.7%), **10,462 QPS** `TAG+KNN` (1.92×); ingestion **23,577 docs/s** (22.2× vs. baseline) and **90.7 MB PSS** (13.0 MB less RAM than Dragonfly's 103.7 MB). |
| **[`vector_sets.md`](vector_sets.md)** | Redis 8 native Vector Set (`VADD` / `VSIM`) across `NOQUANT`, `Q8`, `BIN`, `FILTER`, and 8-key sharded scaling (8 cores). | After quantization & filter optimizations: **14,370 vec/s** 8-key `Q8` ingest (**3.03×**, −15.6% PSS), **7,281 vec/s** `BIN` ingest (**5.85×**), **13,062–14,183 QPS** `VSIM` (<1 ms p50; **94.5%** `Q8` / **100.0%** `NOQUANT` Recall@10), and **2.32×–2.73×** faster `FILTER`. |
| **[`cluster_asm.md`](cluster_asm.md)** | Real 6-node **3M+3R** Cluster throughput & live **Atomic Slot Migration** (`CLUSTER MIGRATION IMPORT`) under continuous load. | **1,061,574 ops/sec** steady-state 3M+3R cluster throughput (P16, 1 KB, p99 2.29 ms); migrates **3,000 slots / 18,297 keys** live in **0.345 s** (53K keys/s, 51.8 MB/s) with **79.5%** retention, **0.743 ms p50**, **29.92 ms max** cutover pause, and **0 errors / 0 lost keys**. |
| **[`standard_memtier.md`](standard_memtier.md)** | Turnkey industry-standard `memtier_benchmark` suite (Docker + native) across 6 workloads: Rudis 0.1.0 vs. Valkey 9.2.0 vs. Dragonfly v2.1 (8 cores). | Rudis leads Dragonfly v2.1 on all 6 workloads (+19% to +58%) and leads both on 64 B `SET`/`GET` (**2.24M / 2.22M/s**), 256 B skewed `1:10` (**2.02M/s**), and 1 KB `1:1` (**1.25M/s**); Valkey 9.2.0 leads 1 KB `1:10` (**1.09M/s**) and unpipelined `P=1` (**323K/s**, 0.65 ms p99). |
| **[`memory_footprint.md`](memory_footprint.md)** | Static kernel PSS/RSS memory footprint across 5 core data-structure workloads (1M Strings, 100K Hashes, 50K ZSets, 50K Lists): Rudis vs. Valkey 9.2.0 vs. Dragonfly v2.1. | Rudis beats Valkey by **−14.8%** on 1 KB Strings (`1.10×` vs `1.29×`), beats Dragonfly v2.1 by **−7.0%** on Lists (`1.56×` vs `1.68×`), and matches Dragonfly v2.1 on small ZSets (`1.47×` vs `1.45×`, down **−28.5%** after `#20` `PackedZSet`); Valkey `listpack` remains leanest on small ZSets (`1.01×`) and Lists (`1.25×`). |
| **[`ycsb.md`](ycsb.md)** | Industry-standard upstream `go-ycsb` Workloads **A, B, C, D, F** (Zipfian 0.99 / Latest, unpipelined `P=1` 1 KB Hashes): Rudis vs. Valkey 9.2.0 vs. Dragonfly v2.1. | Rudis beats Dragonfly v2.1 on all 5 run workloads (+4.9% to +15.4%) while trailing Valkey 9.2.0 by 3.3%–23.2% (and ~2× higher p99) on unpipelined `P=1` Zipfian Hash workloads. |
| **[`ann_benchmarks.md`](ann_benchmarks.md)** | Vector evaluation on INRIA Texmex **SIFT-128-Euclidean** (`siftsmall`, 10K) QPS vs. Recall@10 Pareto curve (`FT.SEARCH` HNSW + Rudis Vector Sets `NOQUANT`/`Q8`/`BIN`): Rudis vs. Dragonfly v2.1. | At ≥99.7% Recall@10, Rudis HNSW (`EF=16`) reaches **21,407 QPS** (0.57 ms p50, **25.07 MB** ΔPSS) vs. Dragonfly v2.1 (`EF=64`) **11,382 QPS** (1.22 ms p50, 29.49 MB) — **1.88× higher QPS** and 15% less RAM. |
| **[`realworld_scenarios.md`](realworld_scenarios.md)** | 7 production stress scenarios (512 conns P=1/P=8, active `allkeys-lru` eviction at 256 MB, 1–5 s TTL churn, 16 KB/64 KB payloads, connection churn): Rudis vs. Valkey 9.2.0 vs. Dragonfly v2.1. | Rudis leads **512 conns P=8** (**1.71M/s**, +17% Valkey / +91% Dragonfly v2.1), **TTL churn** (**1.47M/s**, +19% Dragonfly / +79% Valkey), and **connection churn** (**257K/s**); Valkey 9.2.0 leads active LRU eviction (**804K** vs 724K) and 16–64 KB payloads (+6–9%). |

### Reading order

New readers evaluating Rudis's raw throughput should read the optimization sequence first
(`baseline.md` -> `write_batching.md` -> `squashed_scaling.md` / `pipeline_squashing.md`), then the
competitive comparisons (`benchmark_vs_dragonfly_valkey.md`, `multi_command_comparison.md`,
`geospatial_benchmark_vs_dragonfly.md`), then the subsystem-specific reports (`tiered_storage.md`,
`vector_search.md`), and finally the two whitepaper-style summaries
(`comprehensive_performance_guide.md`, `scaling_and_profiling_report.md`) and the production regression
check (`production_benchmark_validation.md`).

---

## Data Provenance

Reports differ in how their figures can be independently re-verified. Each report states its own
provenance in an introductory note; the summary below is for quick reference only — defer to the
individual report when the two disagree.

| Backed by a committed result file | Not backed by a committed result file (single-run or illustrative) |
| :--- | :--- |
| `multi_command_comparison.md` (`benchmark_common_commands_results.json`) | `comprehensive_performance_guide.md` Sections 3-5 (payload/pipeline/engine sweeps write to an uncommitted `benchmark_logs/` directory) |
| `benchmark_vs_dragonfly_valkey.md` (`benchmark_comparison_results.json`) | `geospatial_benchmark_vs_dragonfly.md` (writes to an uncommitted `benchmark_logs/geo_rudis_vs_dragonfly.json`) |
| `tiered_storage.md` (`tiered_benchmark_results.json`, `tier_scaling_results.json`, `tier_dragonfly_comparison.json`) | `vector_search.md` (`vector_bench` prints to stdout only; no result file) |
| `rdb_snapshot.md` (`benchmark_rdb_results.json`) | |
| `pubsub.md` (`benchmark_pubsub_results.json`) | |
| `subsystems.md` (`benchmark_subsystems_results.json`) | |
| `aof_persistence.md` (`benchmark_aof_results.json`) | |
| `search_hnsw.md` (`benchmark_search_hnsw_results.json`) | |
| `vector_sets.md` (`benchmark_vset_results.json`) | |
| `cluster_asm.md` (`benchmark_cluster_asm_results.json`) | |
| `standard_memtier.md` (`standard_memtier_results.json`) | |
| `memory_footprint.md` (`memory_footprint_results.json`) | |
| `ycsb.md` (`ycsb_results.json`) | |
| `ann_benchmarks.md` (`ann_benchmarks_results.json`) | |
| `realworld_scenarios.md` (`realworld_scenarios_results.json`) | |
| | `baseline.md`, `write_batching.md`, `squashed_scaling.md`, `pipeline_squashing.md` (console output transcribed directly into the report; no JSON artifact) |
| | `production_benchmark_validation.md` (raw `memtier_benchmark` console output is reproduced verbatim in the report itself, but no separate result file exists) |
| | `scaling_and_profiling_report.md` (`scripts/profile_and_benchmark.py` writes this Markdown file directly; there is no intermediate JSON to diff against) |

---

## Reproducing Benchmarks

All automation lives in [`scripts/`](../../scripts/). Rebuild Rudis in release mode first:

```bash
cargo build --release
```

Then run the script(s) for the report you want to regenerate:

```bash
# baseline.md — pre-optimization 1-32 thread sweep
python3 scripts/benchmark_baseline.py

# write_batching.md / squashed_scaling.md — same harness pattern as benchmark_baseline.py,
# run against a build with write-batching / squashing enabled (see each report's
# "Reproducing This Benchmark" section for the exact invocation)

# pipeline_squashing.md — single 16-thread, 60-second run
scripts/run_16t_benchmark.sh

# benchmark_vs_dragonfly_valkey.md — 8-core Rudis vs. Dragonfly (vs. optional Valkey) comparison
python3 scripts/benchmark_vs_dragonfly_valkey.py --df-only    # matches the committed JSON
python3 scripts/benchmark_vs_dragonfly_valkey.py              # full 3-way, requires a Valkey build

# multi_command_comparison.md — 16 common commands at 16 and/or 32 physical cores
python3 scripts/benchmark_common_commands_vs_dragonfly.py 16,32

# geospatial_benchmark_vs_dragonfly.md
python3 scripts/benchmark_geo_vs_dragonfly.py

# tiered_storage.md — DRAM-vs-tiered, thread scaling, and the Dragonfly tiered comparison
python3 scripts/benchmark_tiering.py
python3 scripts/benchmark_tier_scaling.py
python3 scripts/compare_tier_dragonfly.py

# vector_search.md — standalone HNSW + SQ8 benchmark binary
cargo run --release --bin vector_bench

# comprehensive_performance_guide.md — payload/pipeline sweeps and specialized-engine suite
python3 scripts/benchmark_payload_pipeline.py
python3 scripts/benchmark_specialized_engines.py

# scaling_and_profiling_report.md — regenerates that report file directly, including the
# Linux `perf` CPU hotspot section (requires perf and sufficient privileges to profile
# the server process)
python3 scripts/profile_and_benchmark.py
```

`production_benchmark_validation.md` has no dedicated script; it records a manual
`memtier_benchmark` invocation against a release build, documented inline in that report so the exact
command can be copied and re-run.

Most scripts assume `memtier_benchmark` (v2.2.1+) is installed and that the invoking user can `taskset`
pin processes to specific CPU cores; several also assume a locally built Dragonfly (and, for the historical
Valkey path, a Valkey 8.1.9 build) binary. Absolute paths to these binaries are hardcoded at the top of each
script and must be adjusted for your environment before running.
