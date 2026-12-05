> **语言：** [English](../08-profiling-and-optimizing-subsystems.md) | **中文**

# 第 8 篇：用 Linux `perf` 全量体检与压榨每一个子系统

*本文是[《Rudis 内部原理深度解析》](README.md)第 8 篇。*

只跑 `SET` 和 `GET` 的基准测试会掩盖一半真实数据库的性能短板。在 `v0.1.0` 发布后，我们对 Rudis 支持的**所有剩余核心子系统**做了一次全面体检——涵盖 RDB 快照（含 8 进程单机 Valkey）、AOF 持久化、Pub/Sub 与分片 Pub/Sub、RediSearch 与 HNSW 向量检索、Lua 脚本、Streams、JSON、概率结构、阻塞 `BLPOP` 以及 ACL / TLS 1.3——统一在 8 物理核（`[8-15]` 服务端、`[0-7]` 客户端）上正面对比 **Valkey 8.1.9** 与 **Dragonfly v1.39.0**。

凡是落后的地方，我们绝不靠猜：直接上 `perf record -e task-clock:u` 抓热点符号、定位根因、外科手术式修复，再跑同轮 A/B 复测。三轮集中 Profile 优化下来，原本落后的 **Pub/Sub** 与 **RediSearch / HNSW** 直接拿到 **2.1×–8.9×** 提速，反超两位竞品。

---

## 全子系统基线：Rudis 已经大幅领先的领域

在动第一行热路径代码前，新增的全套子系统基准（[`rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)、[`aof_persistence.md`](../../benchmarks/aof_persistence.md)、[`subsystems.md`](../../benchmarks/subsystems.md)）先验证了 Rudis thread-per-core + `io_uring` 架构天然领跑的板块：

| 子系统（8 物理核） | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | Rudis 核心优势 |
|---|---:|---:|---:|---|
| **RDB 写入下 `BGSAVE` CoW 尖峰**（1M × 1 KB） | **+52.5 MB (+4.8%)** | +224 MB (1×8) / **+941 MB (8×1!)** | +729 MB (RDB) / +29 MB (DFS) | 比 8 进程 Valkey 省 **18 倍** CoW 尖峰，吞吐保留 90.5% |
| **AOF `everysec` / 冷启动回放**（500K × 1 KB） | **520.5K/s · 0.54 s** | 235.2K/s · 7.63 s | 不支持 | **写入 2.21×、重写下吞吐 2.92×、冷启动回放快 14.2×** |
| **Lua `EVAL` / `EVALSHA` / `FCALL`**（P8） | **332K / 342K / 341K /s** | 299K / 328K / 346K /s | 134K / 142K / 不支持 | **2.4× Dragonfly**，`EVAL`/`EVALSHA` 领先 Valkey |
| **Streams `XADD` / `XREAD`**（P16） | **1.41M / 894K /s** | 322K / 189K /s | 1.13M / 250K /s | **4.4–4.7× Valkey**，`XREAD` **3.57× Dragonfly** |
| **JSON `JSON.SET` / `JSON.GET`**（P16） | **1.67M / 1.91M /s** | 不支持 | 22.9K / 22.0K /s | 原生多核 JSON 接近 200 万 ops/s |
| **HyperLogLog `PFADD` / `PFCOUNT`**（P16） | **1.63M / 2.27M /s** | 728K / 949K /s | 1.47M / 476K /s | **2.2–2.4× Valkey**，`PFCOUNT` **4.78× Dragonfly** |
| **概率结构（`BF`/`CMS`/`TOPK`，P16）** | **2.24M–2.50M /s** | 不支持 | 不支持 | 8 核全线突破 220 万 ops/s |
| **ACL & TLS 1.3 开销**（P16） | **1.05M → 1.12M / 1.13M /s** | — | — | 百万级吞吐下额外开销几乎为 0 |

初测明确暴露出两块短板：**Pub/Sub 扇出与多通道吞吐**，以及 **RediSearch / HNSW**。下面按「背景 → 瓶颈 → 修复 → 结果」逐轮复盘。

---

## 第一轮：Pub/Sub & Sharded Pub/Sub 提速 +115% ~ +248%（`6740198`）

- **背景：** Rudis 的 `PubSubHub` 按 shard 局部持有（`Rc<RefCell<PubSubHub>>`），并用无锁 `presence_table` 位图跳过无订阅者的 shard。无订阅者快路径已经跑到 **3.38M pub/s**（3.95× Valkey），但 1→100 扇出（P8）仅 **2.66M deliv/s**（落后 Dragonfly 的 6.14M），64ch/64sub `PUBLISH`（P16）也落后于 Valkey 和 Dragonfly（`394K` vs `556K` / `511K pub/s`）。
- **问题（`perf record -e task-clock:u`，6K 样本，0 丢样本）：** **超过 22% 的 CPU** 烧在 `flume` 逐条回执通道（`<flume::Sender<usize>>::send`、`RecvFut::poll_inner`、`Waker` 队列）与 `IoUringDriver::inner_park` 上。根因在于 `Command::Publish` 与 `Command::Spublish` 没进 `src/connection/squash.rs` 的 pipeline 合并路径——P8/P16 下每条发布命令都要单独发起跨 shard 往返并顺序 `await`，不仅多出 8–16 倍跨核同步，还让订阅端无法把同一批消息合并成一次 `io_uring` 写；同时 `PubSubHub::publish` 在订阅者循环内重复查 `client_resp3` 与 TLS。
- **修复：**
  1. 在 `src/connection/squash.rs` 中将 `Command::Publish`（复用 `presence_table` + `folded_int_sums`）与 `Command::Spublish`（按 `target_shard_for_slot` 路由）直接折叠进 `remote_batches`。
  2. 在 `src/server.rs` 的 `ShardMessage::Batch` 中直通 `cross_shard_pubsub`，结果直接写入无锁 `BatchResponder` 槽位（零 `flume` 回执分配）。
  3. 在 `src/pubsub.rs` 中将 `self_cid` 与 `has_resp3` 提到订阅者循环外。
- **结果（[`docs/benchmarks/pubsub.md`](../../benchmarks/pubsub.md)）：**

| Pub/Sub 场景（8 物理核，64 B） | Rudis 优化前 | **Rudis 优化后** | 提升 | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`（P16）** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 扇出（P8）** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH`（P16）** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH`（P16）** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 端到端 p99.9 延迟** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

---

## 第二轮：RediSearch 算法排雷 + HNSW `perf` 热路径优化（`155710b`、`74cd336`）

- **背景：** 在 **20,000 × 128D 聚类 FLOAT32 向量**（50 个语义簇，100 条查询暴力精确真值）上，Rudis 的 **Recall@10 高达 99.1%**（远超 Dragonfly 的 **72.9%**），但初始 QPS 与内存显著落后（KNN-10 `2,779` vs `15,517`、TAG+KNN `1,217` vs `4,463`、单文档 `12,124 B` vs `2,815 B`）。
- **问题：** 代码审查叠加 `perf record -e task-clock:u`（10K 样本，0 丢样本）抓出两层硬伤：
  1. **隐性 O(N) 全表扫描与向量重复存储（`src/search.rs`）：** `knn_search` 每次查询竟全表扫描 20,000 条 `DocMeta` 只为判断 `has_multi_chunks: bool`；`TagFilter` 缺少倒排索引导致每次全表扫描；`bm25_score` 在每条 posting 循环内重复哈希词项并计算 `ln()`；`add_hash_document` 还把 512 B 二进制向量转成 ~1.5 KB UTF-8 乱码 `\u{FFFD}` 塞进 `doc.fields`，并把单块向量多拷贝一份进 `multi_vector_fields`。
  2. **HNSW 内循环 CPU 热点（`src/vector.rs`）：** `cosine_distance_avx2` 独占 **49.8% CPU**（每次边比较重复算 3 次点积 + `sqrt`），`search_layer` 每次新建 `HashSet<usize>`（`Sip13Rounds` + `reserve_rehash` + `do_rallocx`）再吃掉 **10.1% CPU**。
- **修复：**
  - 增加 O(1) `multi_chunk_counts` 计数器、`tag_index` 倒排索引、把 `idf`/`inv_avgdl` 提到循环外、`And` 从小倒排链出发直接交集、`select_nth_unstable_by` Top-K 局部排序，并彻底移除向量 UTF-8 转换与冗余拷贝。
  - 在 `HnswNode` 预存 `inv_norm: f32`（余弦距离退化为单次 SIMD `dot_product`、0 `sqrt`、0 `Cow`），并用线程局部零分配代际表 `VisitedTable`（`Vec<u32>` + `epoch`，仅 `epoch += 1` 复位）替换 `HashSet<usize>`。
- **结果：** `Pure HNSW KNN-10` 飙升 **4.1×–5.4×**（`2,779 → 11.4K–15.1K QPS`，保持 **99.1% Recall@10**），`TAG+KNN` 飙升 **6.33×**（`1,217 → 7,700 QPS`，**反超 Dragonfly +72.5%**），单文档内存下降 **−30.1%**（`12,124 → 8,479 B/doc`），写入提速 **+40.4%**。

---

## 第三轮：Full-Text BM25 & `evaluate_ast` 提速 8.86× 到 18,464 QPS（`29246bf`）

- **背景：** 第二轮后，全文检索 BM25（`@title:(topic_k engine)`）停在 7,718 QPS，仍落后 Dragonfly 的 16,180 QPS。
- **问题（`perf record -e task-clock:u`，38K 样本，0 丢样本）：** **超过 77% 的 CPU** 消耗在 `evaluate_ast`（47.3%）、`std::collections::HashMap` 在 `u32` `DocId` 上的 SipHash（16.2%）以及 `QueryAst::FieldScope` 新建第二份 `HashMap` 并逐条重哈希（13.7%）。
- **修复（`src/search.rs`）：**
  1. 在 `InvertedIndex` 新增按 `DocId` 稠密索引的 `doc_lens: Vec<u32>`，BM25 循环从 SipHash 查表改为 O(1) L2 数组直读。
  2. 将 `DocScoreMap`、`id_to_meta`、`key_to_id` 统一切换为 `hashbrown::HashMap`（foldhash）。
  3. `QueryAst::FieldScope` 改为原地 `sub_scores.retain(...)`，零二次分配。
- **结果（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)）：**
  - **Full-Text BM25：** `2,083 → 7,718 → 18,464 QPS`（相比基线 **8.86×**，p50 **1.47 ms**，**反超 Dragonfly +14.1%!**）。
  - **Text Pre-Filter KNN-10：** `1,378 → 7,238 → 11,735 QPS`（相比基线 **8.52×**）。

---

## 安全加固彩蛋：堵死 Lua 沙箱逃逸口（`0f0d483`）

- **背景：** 顺手审计 `src/scripting.rs` 时发现，`ScriptVm::new()` 用的是 `mlua::Lua::new()`（`StdLib::ALL_SAFE`）。
- **问题：** 虽然清掉了 `dofile`、`loadfile`、`print` 和大部分 `os`，但 `io`（`io.open`/`io.popen`）、`package`（`package.loadlib`/`require`）以及接受二进制字节码的 `load()` 在 `EVAL` 与 `FCALL` 中仍可访问。
- **修复：** 改用 `new_sandboxed_lua()` 调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)`，从根源**不加载** `IO`、`PACKAGE`、`DEBUG` 到 C Lua 状态机，并包装 `load` 强制纯文本 `"t"` 模式。
- **结果：** 新增 `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 覆盖 `EVAL` 与 `FCALL` 全部逃逸向量，30/30 `e2e_scripting` 测试全绿。

---

## 小结

这轮优化再次印证了一条朴素的工程铁律：**跑真实全量基准 → `perf` 定位头号符号 → 精准修复 → 同轮 A/B 复测**。消灭逐条跨核 `flume` 往返让 Pub/Sub 飙升 **3.5×**；预计算 `inv_norm` 并用稠密数组 + foldhash 替换 `HashSet` 与 SipHash 让 Search/HNSW 飙升 **4×–8.9×**。下一阶段最明确的架构红利，是将 `SEARCH_INDICES` 的全局 `RwLock<InvertedIndex>` 分片到每个 shard，解锁 8 核并行 HNSW 写入建索引。
