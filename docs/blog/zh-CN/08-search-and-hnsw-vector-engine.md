> **语言：** [English](../08-search-and-hnsw-vector-engine.md) | **中文**

# 第 8 篇：全文检索、HNSW 向量图、向量量化与 `perf` 性能攻坚

*《[Rudis 内部原理](README.md)》系列第 8 篇。*

现代 AI 应用早已不再只需要简单的键值读写。Agent 流水线与 RAG 后端普遍要求**混合检索**——把精确元数据过滤（`@model:{gpt4o}`、`@price:[10 50]`）、关键词相关性排序（**BM25**，全文检索最经典的概率相关性打分公式）和**亚毫秒级向量相似度检索（HNSW**，用于近似最近邻搜索的多层近邻图）融为一体，并用**语义缓存**在昂贵的大模型推理之前拦截语义等价的 prompt。

Rudis 直接在同一个 shared-nothing、thread-per-core 二进制中用纯 Rust 实现了全文倒排索引与 HNSW / **乘积量化（PQ**，将高维向量切分为子向量并以紧凑的 8-bit 聚类中心编码替代的压缩技术）向量引擎（`src/search.rs`、`src/vector.rs`）。本篇从第一性原理讲透核心数据结构，再完整复盘如何借助 Linux `perf` 一步步把 Rudis 从基线落后优化到**四大查询负载全面反超 Dragonfly**（BM25 `24.1K QPS`、纯 HNSW KNN-10 `20.3K QPS` 且保持 **`99.2%` Recall@10**——即近似索引命中的真实 Top-10 近邻占比）、索引写入提速 **`22.2×`**、内存占用骤降 **`−69.2%`**（总 **PSS** 仅 `90.7 MB`，PSS 即 Proportional Set Size，衡量进程实际占用的物理内存）。

---

## 1. 背景：为什么纯关键词匹配与暴力向量扫描都行不通

对百万级文档逐条做子串扫描是 $O(N)$，远满足不了交互式检索；但纯关键词匹配又无法识别“用词不同、语义相同”的表达（例如 *“重置我的密码”* 与 *“我忘记登录凭证了”*）。把文本映射成稠密**嵌入向量**（64–1,536 维浮点）后，语义相似性就转化为几何距离（`COSINE`、`L2`、`IP`），但精确暴力 KNN 每次查询需要 $O(N \cdot d)$ 次浮点运算，在百万级规模下同样不可用。

另一方面，以外部 C 模块挂接检索会带来 FFI 序列化开销、全局写锁串行化以及割裂的内存管理。以下是 Rudis 原生 Rust 引擎与 RediSearch、Dragonfly Search 的架构对比：

| 设计维度 | RediSearch（C 模块） | Dragonfly Search | Rudis（`src/search.rs` + `src/vector.rs`） |
|---|---|---|---|
| **集成方式** | 外部 C 模块（`RM_*` API + 全局锁） | 原生 C++ 分片索引 | **纯 Rust 原生内置**，零 FFI / 模块边界 |
| **索引分片** | 单一全局倒排 + HNSW 索引 | 分片本地倒排 + HNSW，scatter-gather | **分片本地**倒排 + HNSW/Flat/PQ；并行 scatter-gather + Top-K 归并 |
| **向量数据类型** | `FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16` | `FLOAT32` | **`FLOAT32`, `FLOAT64`, `FLOAT16`, `BFLOAT16`, `INT8`, `UINT8`** |
| **内存压缩** | 原始浮点向量 | 原始浮点向量 | 内置 **标量量化（`INT8`）+ 乘积量化（`PQVector`，8×–32× 内存压缩）** |
| **大模型语义缓存** | 外部应用层封装 | 外部封装 | **一等公民 `SEMANTIC.*` 命令族**（内置 TTL 与作用域隔离） |

---

## 2. 架构设计：倒排索引、HNSW、向量量化与语义缓存

### 2.1 倒排索引与 BM25（`src/search.rs`）

在写入（`HSET` 或 `JSON.SET`）时，Rudis 对 `TEXT` 字段分词并更新分片本地倒排索引（`term -> 有序 DocId 倒排链`，附带词频与字段权重），查询阶段用 **BM25** 计算相关性：

- **带饱和度的词频（TF）：** 出现 5 次比 1 次更相关，但出现 500 次不会得分高 100 倍。
- **逆文档频率（IDF）：** 罕见词（`"memfd_create"`）权重远高于高频停用词（`"the"`）。
- **文档长度归一化（`dl / avgdl`）：** 10 字标题命中一次，排名高于万字长文命中一次。

`TAG` 字段构建精确标签倒排集合，`NUMERIC` 字段构建有序范围映射，用于在打分前高速预过滤候选集。

### 2.2 HNSW 近邻图与乘积量化（`src/vector.rs`）

**HNSW（Hierarchical Navigable Small World）**把向量组织成多层近邻图，如同高维空间里的“跳表高速公路网”：

- **高层稀疏图**提供长距离快速跳跃，迅速逼近目标邻域；
- **底层（Layer 0）**包含全部节点与稠密局部连边，通过有界束搜索（beam search）在近似 $O(\log N)$ 次距离计算内找出 Top-$k$ 近邻；
- 三个核心旋钮权衡速度、召回与内存：**`M`**（每节点最大连边，默认 `16`）、**`EF_CONSTRUCTION`**（建图束宽，默认 `200`）与 **`EF_RUNTIME`**（查询束宽，默认 `10`）。

**为什么量化至关重要：** 单条 1,536 维 `FLOAT32` 向量不含图连边就占 `6,144 B`，1,000 万条即需 `61.4 GiB`。Rudis 提供三档压缩：

- **半精度（`FLOAT16` / `BFLOAT16`）：** 每维 2 字节（**2× 压缩**），几乎无损。
- **标量量化（`SQ8` / `INT8` / `UINT8`）：** 每维 1 字节（**4× 压缩**），召回损失极小。
- **乘积量化（`PQ`，由 `ProductQuantizer` / `PQVector` 实现）：** 将高维向量切分为多个子向量，并用 8-bit 编号指向最近的 k-means 聚类中心（**8×–32× 压缩**），查询时通过非对称距离查表（ADC）高速估算距离。

### 2.3 多 Shard 并行 Scatter-Gather、混合 RRF 与 `SEMANTIC.*` 缓存

每个 shard 仅维护归属本核 key 的本地倒排与 HNSW 图——写入路径**零全局锁**。执行 `FT.SEARCH`、BM25 + KNN **倒数排名融合（`RRF`**，通过累加 `1 / (k + rank)` 融合关键词与向量两路排序）或 `SEMANTIC.*` 时，协调 shard 并行广播到全部核心，各核独立完成本地过滤与 HNSW 搜索后回传 Top-$k$ 堆归并：

```text
  Client ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ 协调 Shard（并行广播）
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG 预过滤   TAG 预过滤   TAG 预过滤   TAG 预过滤
    + 本地      + 本地      + 本地      + 本地
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               归并各 Shard Top-K 堆 ──► 返回客户端（p50 = 0.71 ms）
```

运行 `examples/semantic_cache/semantic_cache.py`（4 shard、503 条 64 维向量），端到端延迟达到 **`0.71 ms` p50**、**`1.77 ms` p99**。

---

## 3. `perf` 性能攻坚：从基线落后到全面反超

为保证压测客观，我们构造了 **20,000 条文档**（6 词 `TEXT` 标题 + 10 桶 10% 选择率 `TAG` + **128 维单位归一化聚类 `FLOAT32` 向量**，`M=16`、`EF_CONSTRUCTION=64`、`COSINE`），在 8 个独占物理核上运行服务端（客户端绑定在另外 8 个物理核），以 100 条查询对比精确暴力余弦检索验证 Recall@10。

基线跑分中，Rudis 的 **`99.1%` Recall@10** 远高于 Dragonfly 的 `72.9%`，但吞吐明显落后（纯 HNSW KNN-10 `2.78K` vs. `15.5K QPS`；BM25 `2.08K` vs. `16.2K QPS`），写入仅 `1.06K docs/s`，内存高达 `12.1K B/doc`。

我们拒绝盲猜，每一轮优化都直接挂上 Linux `perf`：

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

`-e task-clock:u` 在云主机上无需 root 权限、零丢样，`999 Hz` 避开与 1,000 Hz 内核时钟共振，精准定位热点 Rust 符号。

### 阶段 1：清除隐藏的 O(N) 扫描（`155710b`）

首轮审计就揪出四个算法缺陷：向量检索（`knn_search`）每次查询都线性扫描全部 20K 条文档元数据（`DocMeta`），只为判断是否存在多块向量文档；标签过滤器（`TagFilter`）没有倒排索引、每次全表扫 20K 文档；BM25 打分（`bm25_score`）在倒排内循环重复计算 `ln()`；哈希写入（`add_hash_document`）把 512 字节二进制向量按 UTF-8 有损解码成 ~1.5 KB 乱码字符串，还把单块向量重复拷进了多向量映射表。

修复这四处——用 O(1) 计数器追踪多块字段、补建标签倒排索引（`tag_index`）、把 `idf` 和平均文档长度倒数提到循环外、改用局部选择算法（`select_nth_unstable_by`）并删掉乱码与冗余拷贝——后，`KNN-10` 立刻飙升 **`3.35×`**（`2.78K → 9.32K QPS`）、`TAG+KNN` **`5.53×`**（`1.22K → 6.74K QPS`）、`BM25` **`3.58×`**（`2.08K → 7.47K QPS`），内存下降 **`−29.7%`**。

### 阶段 2：HNSW 内循环 — 预计算 `inv_norm` 与 `VisitedTable`（`74cd336`）

对纯 HNSW KNN-10 采样的 `perf` 显示两大热点吞掉了 **60% CPU**：

1. **SIMD 余弦距离（`cosine_distance_avx2`，`49.8%` CPU）：** 朴素余弦距离 $1 - \frac{a \cdot b}{\|a\|\|b\|}$ 每条边都要算**三次** 128 维点积加一次 `sqrt`——但节点向量 $b$ 入库后永不改变，查询向量 $a$ 在整次检索中也不变。在图节点（`HnswNode`）入库时预存向量长度倒数 `inv_norm = 1.0 / ||v||`，每条边瞬间坍缩为**单次 AVX2 FMA（256-bit SIMD 融合乘加）点积**：`1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm`（零 `sqrt`、SIMD 加载量砍掉三分之二）。
2. **图遍历中的 `HashSet<usize>`（`search_layer`，`10.1%` CPU）：** 每次查询都新建 `HashSet` 并对稠密整数节点 ID `0..N` 跑密码学 SipHash。改用线程局部**版本号标记表 `VisitedTable`**（复用的 `Vec<u32>` + 单调 `epoch` 计数器），查询间重置退化为一次整数自增（`epoch += 1`）——零堆分配、零 `memset`、零 SipHash：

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

结果：纯 HNSW KNN-10 提升 **`4.1×–5.4×`**（`11.4K–15.1K QPS`，保持 **`99.1%` Recall@10**），`TAG+KNN` 升至 `7.70K QPS`，内存降至 `8.48K B/doc`。

### 阶段 3：全文 BM25 — **`8.86×`** 冲上 **`18.5K QPS`**（`29246bf`）

BM25 的 `perf` 火焰图把 **77% CPU** 锁定在三处：查询语法树求值（`evaluate_ast`，`47.3%`）每条倒排都要查 `HashMap<u32, DocMeta>` 元数据表只为读一个 `u32` 文档长度；Rust 默认 `std::collections::HashMap` 的 SipHash（`16.2%`）在给内部顺序 `u32` 文档 ID 做防哈希碰撞加密；字段限定查询（`QueryAst::FieldScope`，`13.7%`）每次新建第二个 `HashMap` 并重新哈希拷贝。

引入稠密文档长度数组（`doc_lens: Vec<u32>`）、将内部整数表切换为 `hashbrown` 搭配快速非加密哈希 `foldhash`，并用 `sub_scores.retain(...)` 原地过滤字段得分后，**全文 BM25** 较基线暴涨 **`8.86×`** 达到 **`18.5K QPS`**（p50 `1.47 ms`），反超 Dragonfly（`16.2K QPS`）；`Text+KNN` 升至 **`11.7K QPS`**（`8.52×`）。

### 阶段 4：`1.49K docs/s` 悬案 — 消灭全局 `SEARCH_INDICES` 双写（`af2551f`）

尽管查询已反超，但 20K 文档索引写入仍卡在 **`1.49K docs/s`**（`13.4 s`），8 核仅跑满 ~1.5 核，内存仍高达 `8.48K B/doc`（`182 MB` PSS）。

排查写入钩子揭开了历史包袱：**双写**。早年检索迁移到分片无锁索引表（`ShardDb::search_indices`）后，`HSET`、`JSON.SET`、`DEL` 与 `FT.CREATE` 回填居然*仍然*在抢占旧版全局索引注册表（`SEARCH_INDICES`）的 `RwLock.write()`！

```text
优化前（遗留全局 RwLock 双写）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices   （FT.SEARCH 真正查询的索引）
       │
       └───────► 全局 SEARCH_INDICES RwLock.write() （把 8 核串行化成 ~1.5 核！）
                 + 额外构建一份完全没用的 20K HNSW 图（~63 MB 死内存，污染 L3/TLB）

优化后（8 Shard 全无锁并行索引）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices   （8 核满速并行索引！）
  全局 SEARCH_INDICES ──► 仅保留轻量 schema 注册表（零文档、零写锁）
```

将 `SEARCH_INDICES` 降级为纯 schema 注册表并将 `FT.INFO` / `FT.ADD` 改为分片路由后，效果立竿见影：

- **写入吞吐**暴涨 **`14.0×`**（`1.49K → 20.8K docs/s`，耗时 `0.96 s`）；
- **内存占用**骤降 **`−43.5%`**（`8.48K → 4.79K B/doc`，PSS `111 MB`）；
- **所有查询再次跃升**：少了 63 MB 死图抢占 L3 缓存，纯 HNSW KNN-10 升至 **`19.7K QPS`**，BM25 达 **`21.8K QPS`**。

### 阶段 5：写入 `perf`、软件预取与结构体瘦身（`5d6800d`、`6ec3b2b`）

最后两轮精准打磨榨干了剩余的 CPU 与内存红利：

1. **写入与预过滤接入快速距离：** 将预计算 `inv_norm` 接入 HNSW 邻居剪枝（`prune_neighbors`，原占写入 CPU `18.8%`）与 ≤10% 低选择率的暴力预过滤（`distance_to_key_fast`）；把稳定排序 `sort_by` 换为原地 `sort_unstable_by` 并预分配候选堆（`BinaryHeap::with_capacity(ef + 2)`）。
2. **稠密 Bitset 预过滤与 `_mm_prefetch`：** 将图内过滤从每节点两次 `HashMap` 查找换为单周期稠密位图测试（`search_filtered_by_bitset`），并在 `search_layer` 内为下一个邻居向量发出 x86_64 `_mm_prefetch` 软件预取指令，提前把数据拉进 L1/L2 缓存以掩盖 L2/L3 延迟。
3. **瘦身文档与图节点结构体：** 去掉每次写入的 schema 克隆与文档元数据（`DocMeta`）里的 512 B 冗余向量拷贝，将很少用到的可选 `HashMap` 与量化字段装箱（`Box`），每文档再省 ~306 B。

---

## 4. 经验总结与权衡

1. **先采样，别臆测。** 没人会凭空猜到 `FieldScope` 吃掉 BM25 `13.7%` CPU，或 `prune_neighbors` 绕过 `inv_norm` 吃掉写入 `18.8%` CPU。10 秒一次的 `task-clock:u` 采样从不说谎。
2. **先修架构，再调 SIMD。** `inv_norm` 让 HNSW 内循环快了数倍，但删掉一把遗忘的全局 `RwLock` 直接带来 **`14.0×`** 写入飞跃，还靠更干净的 L3 缓存把所有查询一并拉高。
3. **稠密整数内循环绝不付 SipHash 或堆分配代价。** 版本号 `VisitedTable`、稠密 `doc_lens` 与 `foldhash` 把内存密集型循环变成了可预测的 L1/L2 命中。
4. **分片本地索引的权衡（`K` vs. `K/N`）：** 每个 shard 必须返回本地 `K` 条候选（而非 `K/N`）才能保证全局精确 Top-K 归并；这换来了写入随核心线性扩展与大扫描并行加速，代价是对 `< 1,000` 条极小数据集存在 ~15–30 µs 的 scatter-gather 固定开销。

---

## 5. 基准测试与复现

完整压测报告见 `docs/benchmarks/search_hnsw.md`（20K × 128 维聚类向量，8 物理核）：

**查询吞吐与延迟（20K × 128D，8 核）：**

| 查询负载 | 基线 (K QPS) | 基线 P50 (ms) | 第 4 轮 (K QPS) | Rudis 最终版 (K QPS) | Rudis P50 (ms) | Dragonfly v1.39 (K QPS) | Dragonfly P50 (ms) | 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **全文 BM25** | 2.08 | 13.9 | 21.8 | **24.1** | **1.11** | 17.0 | 1.81 | **11.6×** |
| **纯 HNSW KNN-10** | 2.78 | 10.6 | 19.7 | **20.3** | **1.27** | 17.9 | 1.70 | **7.31×** |
| **文本预过滤 KNN-10** | 1.38 | 21.2 | 15.6 | **16.4** | **1.53** | 14.4 | 2.10 | **11.9×** |
| **TAG 预过滤 KNN-10（10% 选择率）** | 1.22 | 23.6 | 11.6 | **10.5** | **2.67** | 5.46 | 5.63 | **8.60×** |

**召回率、索引写入与内存占用（20K × 128D，8 核）：**

| 指标 | Rudis 基线 | Rudis 第 4 轮 | Rudis 最终版 | Dragonfly v1.39 | 提升 |
|---|---:|---:|---:|---:|---:|
| **Recall@10（100 次查询，%）** | 99.1 | 99.3 | **99.2** | 73.5 | — |
| **索引写入速率 (K docs/s)** | 1.06 | 20.8 | **23.6** | 36.1 | **22.2×** |
| **索引写入耗时 (s)** | 18.8 | 0.96 | **0.85** | 0.55 | — |
| **单文档内存 (KB/doc)** | 12.1 | 4.79 | **3.73** | 2.63 | **−69.2%** |
| **总内存 PSS (MB)** | 251 | 111 | **90.7** | 104 | — |

Rudis 在**全部四项查询负载**上均领先 Dragonfly v1.39（BM25 `+41.5%`、纯 HNSW KNN-10 `+13.2%` 且 Recall@10 为 **`99.2%` vs. `73.5%`**、Text+KNN `+13.7%`、TAG+KNN **`1.92×`**），同时总 PSS 内存比 Dragonfly 还低 **`13.0 MB`**（`90.7 MB` vs. `104 MB`）。

### 本地复现

```bash
cargo build --release
# 全文 BM25 + HNSW + TAG/Text 预过滤压测（docs/benchmarks/search_hnsw.md）
python3 scripts/benchmark_search_hnsw.py
# 亚毫秒级 LLM 语义缓存示例（p50 = 0.71 ms）
python3 examples/semantic_cache/semantic_cache.py
```

---

[← 第 7 篇：Per-Shard NVMe 分层存储与 AI KV-Cache 卸载](07-nvme-tiering-and-ai-kv-cache.md) | [系列目录](README.md) | [第 9 篇：Pub/Sub、Streams 与原生 Kafka 网关 →](09-pubsub-streams-and-kafka-gateway.md)
