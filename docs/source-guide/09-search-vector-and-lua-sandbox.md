# 第 9 章：全文检索、HNSW 向量引擎与 Lua 5.4 沙箱

> 本章精读目标：`src/search.rs`、`src/vector.rs`、`src/scripting.rs`  
> 核心问题：在单核无锁的 Thread-per-Core 引擎之上，Rudis 如何实现兼容 RediSearch 的 **BM25 全文倒排 + 混合预过滤 KNN 检索**、支持 **AVX-512/AVX2 SIMD + SQ8/PQ/BIN 量化** 的 HNSW 向量引擎，以及基于 **`mlua` (Lua 5.4) 单核复用 VM + 协作式让出 + 跨核 VLL 原子锁** 的安全脚本沙箱？

---

## 1. 模块地图与调用全景

本章覆盖 Rudis 引擎中“计算最密集、语义最复杂”的三大高级子系统：`FT.*` 全文与混合检索、`HNSW`/`FLAT`/Redis 8 `VSET`/语义缓存向量引擎，以及 `EVAL`/`EVALSHA`/`FCALL` Lua 5.4 脚本沙箱。它们在请求主路径中的位置与协作关系如下：

```text
                       ┌─────────────────────────────────────────────────────────────┐
                       │  Client Command (client_loop / router / shard_worker)       │
                       └───────────┬──────────────────────────┬──────────────────────┘
                                   │                          │
        ┌──────────────────────────┘                          └──────────────────────────┐
        ▼                                                                                ▼
┌─────────────────────────────────────────────────────────┐   ┌──────────────────────────────────────────────────┐
│  1. 全文与混合检索 (src/search.rs)                       │   │  3. Lua 5.4 脚本与函数沙箱 (src/scripting.rs)    │
│  • 全局注册表 SEARCH_INDICES (RwLock<HashMap<...>>)      │   │  • SCRIPT_CACHE (有界 10k 条 / 64 MiB)           │
│  • 写旁路 Hook: HSET / JSON.SET / DEL 同步更新倒排与向量  │   │  • FUNCTION_LIBS (Redis 7 Function 库注册表)      │
│  • parse_query ──► QueryAst (递归深度 <= 64)             │   │  • 跨核原子锁: lock_cross_shard_if_needed (VLL)   │
│  • evaluate_ast:                                        │   │  • 每核 thread-local ScriptVm (零重建 ~50us 省去) │
│     - 倒排表 BM25 (K1=1.2, B=0.75) + 最小链交集          │   │     ├─ new_sandboxed_lua (无 io/package/debug,   │
│     - RangeTree (BTreeMap<OrderedF64, Vec<DocId>>)      │   │     │   堆内存上限 256 MiB)                       │
│     - TagIndex (tag -> sorted Vec<DocId>)               │   │     ├─ setup_redis_lua_env (_G/std 只读代理)      │
│     - 混合查询: ADHOC_BF (<=10%) / Bitset HNSW 预过滤    │   │     ├─ install_script_hook (每 10k 指令检查       │
│  • RRF / Linear 融合 + FT.AGGREGATE 流水线               │   │     │   SCRIPT KILL & busy-reply-threshold)      │
└──────────────────────────┬──────────────────────────────┘   │     └─ drive_script (超时后每 10ms Yield 1ms     │
                           │ VectorFieldIndex (Flat / Hnsw)   │        交还 monoio 事件循环答复 -BUSY)           │
                           ▼                                  └────────────────────────┬─────────────────────────┘
┌─────────────────────────────────────────────────────────┐                            │ redis.call / pcall
│  2. 向量检索与量化引擎 (src/vector.rs)                    │                            ▼
│  • 运行时 SIMD 分派: AVX-512F ──► AVX2+FMA ──► Portable │   ┌──────────────────────────────────────────────────┐
│  • HnswIndex (多层小世界图 + Algorithm 4 多样性启发剪枝)  │   │  script_execute:                                 │
│     ├─ VisitedTable (thread-local epoch 零分配防重)      │   │  • 单核: 直接 execute_local_command(ShardDb)     │
│     ├─ _mm_prefetch 预取下一邻居向量缓存行                │   │  • 跨核: 经已加锁的 Router 发往远端核同步执行      │
│     ├─ 量化: NoQuant(f32) / SQ8(u8) / BIN(u64) / PQ(ADC)│   │  • 门禁: ACL / noscript / RO / CrossSlot / OOM   │
│     └─ 扩展: Redis 8 VSET FILTER + SemanticCache        │   └──────────────────────────────────────────────────┘
│  • FlatIndex (紧凑连续 Vec<f32> 暴力精确检索)             │
└─────────────────────────────────────────────────────────┘
```

### 三条核心调用链一眼看懂

1. **写入与实时索引同步（`HSET`/`JSON.SET` → `FT.SEARCH`）**：`HSET` 或 `JSON.SET` 落库后调用 `index_document_hook` / `index_json_document_hook`（`src/search.rs:1433, 1593`），命中前缀的 `InvertedIndex` 同步完成分词、词干提取（`simple_stem`）、`RangeTree` 插入、`tag_index` 维护以及二进制/文本向量解码入库（`VectorFieldIndex::add`）。查询时 `parse_query` 生成 `QueryAst`，由 `execute_search` 调度 BM25 倒排评估、混合预过滤 KNN 或 RRF/Linear 双路融合，再走 `select_nth_unstable_by` 部分排序分页。
2. **HNSW 图检索与 SIMD 加速**：`HnswIndex::search_filtered` / `search_filtered_by_bitset`（`src/vector.rs:2453, 2507`）先从 `max_layer` 贪心速降到 Layer 1，再在 Layer 0 用最小堆 `candidates` + 最大堆 `w` + `thread_local!` 代际数组 `VisitedTable` 做波束搜索（Beam Search）；每步用 `_mm_prefetch` 预取下一邻居的向量缓存行，距离计算通过 `is_x86_feature_detected!` 动态落到 AVX-512F 或 AVX2+FMA 核函数。
3. **Lua 脚本执行、隔离与慢脚本协作让出**：`run_script_command`（`src/scripting.rs:2210`）在多键跨核场景下先通过 `lock_cross_shard_if_needed` 按核 ID 升序获取 VLL 跨核锁（`CrossShardScriptGuard`），再从本核 `thread_local!` 借出复用虚拟机 `ScriptVm`（通过 RAII `VmLease` 归还）。脚本运行在独立 `mlua::Thread` 协程中：正常情况下同步一口气跑完；一旦超过 `busy-reply-threshold`，每 10,000 条指令触发的全局 hook 会每 10ms 返回 `VmState::Yield`，`drive_script` 保存本核 `thread_local!` 状态并 `monoio::time::sleep(1ms)` 让出事件循环，使其他连接能收到 `-BUSY` 或投递 `SCRIPT KILL`，同时靠 `SCRIPT_SUSPENDED` 锁住本核数据访问以维持脚本原子性。

---

## 2. 核心数据结构逐字段拆解

### 2.1 全文倒排与混合索引：`InvertedIndex`、`DocMeta` 与 `RangeTree`

源码位置：`src/search.rs:423-474`、`src/search.rs:574-599`

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Posting {
    pub doc_id: DocId,      // u32 稠密文档 ID（从 1 起分配，删除后经 free_ids 复用）
    pub term_freq: u32,     // 该词项在当前文档中的出现次数 (TF)
}

#[derive(Debug, Clone)]
pub struct DocMeta {
    pub key: Bytes,
    pub doc_len: u32,                                          // 文档总 token 数，用于 BM25 长度归一化
    pub fields: hashbrown::HashMap<String, String>,            // 原始/提取后的字段文本，供 RETURN / AGGREGATE 使用
    pub numeric_fields: Option<Box<hashbrown::HashMap<String, f64>>>,
    pub tag_fields: Option<Box<hashbrown::HashMap<String, HashSet<String>>>>,
    pub vector_fields: Option<Box<hashbrown::HashMap<String, Vec<f32>>>>,       // 未建索引时的兜底向量存储
    pub multi_vector_fields: Option<Box<hashbrown::HashMap<String, Vec<Vec<f32>>>>>, // JSON 多段向量 (chunk)
    pub terms: Vec<String>,                                    // 反向记录该文档包含的所有词项，用于定向删除
}

#[derive(Debug, Default, Clone)]
pub struct RangeTree {
    pub entries: std::collections::BTreeMap<OrderedF64, Vec<DocId>>,
    pub total_entries: usize,
}
```

**字段设计与取舍要点：**
- **冷字段 `Option<Box<...>>` 瘦身**：大多数纯文本文档没有数值/标签/多向量字段，用 `Option<Box<HashMap>>` 将空字段压缩为单个 8 字节空指针，大幅降低 `DocMeta` 结构体本体体积。
- **定向删除 `terms: Vec<String>`**：删除文档时（`remove_document`，`src/search.rs:1221`）无需扫描整张 `inverted` 哈希表，只需沿着 `meta.terms` 精确访问对应倒排链执行 `retain(|p| p.doc_id != doc_id)`。
- **`doc_lens: Vec<u32>` 稠密侧表（`src/search.rs:590`）**：`InvertedIndex` 除了 `id_to_meta` 外额外维护了一个按 `DocId` 下标直访的 `doc_lens` 向量（存 `doc_len + 1`，`0` 表示已删除）。BM25 打分循环只需一次数组索引即可拿到文档长度，彻底避开高频 HashMap 查找。
- **`RangeTree` 与 `OrderedF64`（`src/search.rs:451-540`）**：使用 `f64::total_cmp` 包装浮点键，放进 `BTreeMap` 实现 $O(\log N + K)$ 区间扫描；每个数值对应的 `Vec<DocId>` 按 `doc_id` 有序维护，插入/删除均走 `binary_search`。

### 2.2 向量索引核心：`HnswNode`、`HnswIndex`、`QuantizedVector` 与 `VisitedTable`

源码位置：`src/vector.rs:627-635`、`src/vector.rs:1056-1059`、`src/vector.rs:1144-1157`、`src/vector.rs:1258-1294`

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct QuantizedVector {
    pub min_val: f32,       // 向量分量最小值
    pub scale: f32,         // (max_val - min_val) / 255.0
    pub sum_q: f32,         // Σ q_i，用于快速展开反量化范数 ||x||^2
    pub sum_q_sq: f32,      // Σ q_i^2
    pub inv_norm: f32,      // 预计算 1.0 / ||dequantized||_2，Cosine 距离热路径免开方
    pub data: Vec<u8>,      // SQ8 量化字节（1 B/dim，比 f32 省 75% 内存）
}

#[derive(Debug, Clone)]
pub struct HnswNode {
    pub id: usize,
    pub key: Bytes,
    pub vector: Vec<f32>,                        // NOQUANT 存原向量；Q8/BIN/TIERED 下可置空省内存
    pub inv_norm: f32,                           // 预计算 1.0 / ||vector||_2，Cosine 只需单次点积
    pub quantized: Option<Box<QuantizedVector>>, // SQ8 标量量化
    pub binary: Option<Box<Vec<u64>>>,           // 1-bit 符号位打包（每 64 维 1 个 u64）
    pub pq: Option<Box<PQVector>>,               // M 字节乘积量化编码
    pub is_tiered: bool,                         // 是否已将 FP32 溢出到 .vtier 磁盘文件
    pub tier_offset: Option<u64>,                // .vtier 文件中的字节偏移
    pub neighbors: Vec<Vec<usize>>,              // neighbors[layer] 存储该层邻接节点 ID
}

struct VisitedTable {
    marks: Vec<u32>,        // marks[node_id] == epoch 即表示本次查询已访问
    epoch: u32,             // 每次查询递增，回绕到 0 时才整表清零
}
```

**为什么这样设计：**
- **预计算 `inv_norm` 与 `sum_q` / `sum_q_sq`**：在 Cosine 距离中，$\text{dist}(q, x) = 1 - \frac{q \cdot x}{\|q\|\|x\|}$。把 `1 / ||x||` 提前存在节点里，查询前只算一次 `q_inv_norm`，图遍历时每个邻居只需算 1 次 `dot_product`（而不是同时算 `dot`、`||q||^2`、`||x||^2` 三个累加器），吞吐直接提升近 3 倍。SQ8 同样利用代数展开 $q \cdot (\text{min} + s \cdot d) = \text{min}\sum q_i + s \sum q_i d_i$，把 `q_sum` 提到查询级预计算。
- **`VisitedTable` 代际（Epoch）零分配防重（`src/vector.rs:1056-1100`）**：每次 HNSW 搜索都要记录已访问节点，如果每次新建 `HashSet<usize>` 会产生大量堆分配与 SipHash 开销。Rudis 把 `VisitedTable` 放进 `thread_local! static HNSW_VISITED`，每次查询只执行 `epoch += 1`（$O(1)$ 重置），把防重成本降到一次 L1 缓存数组读写。
- **`HnswIndex` 的全功能扩展字段（`src/vector.rs:1258-1294`）**：除标准 HNSW 参数（`m`、`m0 = 2*m`、`ml = 1/ln(m)`、`ef_construction`、`ef_search`、`entry_point`、`max_layer`、`nodes: Vec<Option<HnswNode>>`、`free_ids`）外，还内嵌了 Redis 8 Vector Sets 所需的 `quant: VQuant`、`attributes` + 预解析 `parsed_attributes: hashbrown::HashMap<Bytes, serde_json::Value>`（避免 `VSIM ... FILTER` 逐节点反序列化 JSON），以及 `VADD ... REDUCE` 用的随机高斯投影矩阵 `projection: Option<Vec<f32>>`。

### 2.3 Lua 5.4 单核虚拟机与脚本生命周期控制：`ScriptVm`、`RunningScript` 与 `ScriptRun`

源码位置：`src/scripting.rs:155-175`、`src/scripting.rs:630-641`、`src/scripting.rs:1690-1741`、`src/scripting.rs:2088-2101`

```rust
pub struct RunningScript {
    port: u16,
    is_eval: bool,                              // true=EVAL(SCRIPT KILL), false=FCALL(FUNCTION KILL)
    function: Option<(String, Vec<Bytes>)>,     // 供 FUNCTION STATS 汇报
    start: std::time::Instant,
    killed: std::sync::atomic::AtomicBool,      // 跨核 SCRIPT KILL / SHUTDOWN NOSAVE 置位
    wrote: std::sync::atomic::AtomicBool,       // 一旦执行过写命令，拒绝 SCRIPT KILL（防半写状态）
    busy: std::sync::atomic::AtomicBool,        // 超过 busy-reply-threshold 后置位，驱动 -BUSY 门禁
    slot: std::sync::atomic::AtomicI32,         // 集群模式单槽约束：SLOT_UNSET(-1) / SLOT_ANY(-2) / 0..16383
}

struct ScriptVm {
    lua: Lua,                                               // 独立沙箱化 Lua 5.4 C 状态机
    ctx: Rc<ScriptCtx>,                                     // 当前运行的 ShardDb / AofWriter / read_only / resp_ver
    runner: mlua::RegistryKey,                              // 预编译的 xpcall 包装器（统一格式化 Lua table 错误）
    evals: RefCell<HashMap<String, mlua::RegistryKey>>,     // 编译后 chunk 缓存（上限 10,000 条）
    functions: RefCell<HashMap<String, mlua::RegistryKey>>, // 已加载的 Redis 7 Function 回调句柄
    loaded_libs: RefCell<HashMap<String, String>>,          // 库名 -> 源码，检测 FUNCTION LOAD REPLACE 变更
    script_generation: u64,                                 // 对比全局 SCRIPT_GENERATION，SCRIPT FLUSH 时触发重建
    in_use: std::cell::Cell<bool>,                          // 防止本核脚本 Yield 挂起期间被重入复用
}

struct ScriptRun {
    thread: mlua::Thread,                       // 独立 Lua 协程，支持从 C hook 中途 Yield/Resume
    first_args: Option<MultiValue>,             // 首次 resume 传入的 chunk 或 (KEYS, ARGV)
    resp_ver: Rc<RefCell<u8>>,                  // redis.setresp(2|3)
    kind: ScriptKind,
    ctl: Rc<YieldControl>,                      // 记录主协程指针与上次 resume 时间，防止误挂起用户子协程
    run: ScriptRunGuard,                        // RAII：Drop 时从全局 RUNNING_SCRIPTS 注销并递减 BUSY_SCRIPTS
    vm: VmLease,                                // RAII：Drop 时清 hook、清空 KEYS/ARGV/db 指针并释放 in_use
    frozen: (std::time::Instant, std::time::SystemTime), // 冻结脚本执行期间看到的时钟
    _blocked: Option<crate::connection::BlockedServingPause>,
}
```

**架构亮点：**
- **注释中实测的收益（`src/scripting.rs:1723-1726`）**：每次重新创建沙箱并编译 Lua 脚本耗时约 **50 µs**（比 `SET` 慢 100 倍）。通过 `thread_local! static SCRIPT_VM` + `evals` 注册表缓存，单核热路径将复用成本压到接近零；`SCRIPT FLUSH` 时只需原子递增 `SCRIPT_GENERATION`，各核下次 `acquire` 自动重建干净的 Lua 状态。
- **`ScriptRun` 的字段顺序即析构顺序（`src/scripting.rs:2086-2101`）**：`thread` 与 `first_args` 排在 `run` 和 `vm` 之前，确保 Rust 按声明顺序依次 drop Lua 协程句柄 → 注销 `RUNNING_SCRIPTS` → 清理 `VmLease` 中的全局 hook 与数据库引用。

---

## 3. 关键热路径逐段精读

### 3.1 倒排最小链交集与混合预过滤 KNN（`src/search.rs:2273-2327`、`2613-2648`）

**① 纯词项 `AND` 查询的零中间 Map 交集快速路径（`src/search.rs:2273-2327`）：**

```rust
            if sub_asts
                .iter()
                .all(|s| matches!(s, QueryAst::Term(_) | QueryAst::Exact(_)))
            {
                let mut lists: Vec<&[Posting]> = Vec::with_capacity(sub_asts.len());
                for s in sub_asts {
                    let term = match s {
                        QueryAst::Term(t) | QueryAst::Exact(t) => t,
                        _ => unreachable!(),
                    };
                    match index.inverted.get(term) {
                        Some(p) if !p.is_empty() => lists.push(p.as_slice()),
                        _ => return DocScoreMap::new(),
                    }
                }
                lists.sort_unstable_by_key(|l| l.len());
                let inv_avgdl = 1.0 / index.avg_doc_len().max(1.0);
                let first = lists[0];
                let idf0 = index.bm25_term_idf(first.len());
                let mut current = DocScoreMap::with_capacity(first.len());
                for p in first {
                    if let Some(doc_len) = index.doc_len_of(p.doc_id) {
                        current.insert(
                            p.doc_id,
                            InvertedIndex::bm25_score_with_idf(idf0, inv_avgdl, p.term_freq, doc_len),
                        );
                    }
                }
                for postings in &lists[1..] {
                    if current.is_empty() {
                        break;
                    }
                    let idf = index.bm25_term_idf(postings.len());
                    let mut next = DocScoreMap::with_capacity(current.len().min(postings.len()));
                    for p in *postings {
                        if let Some(&prev_score) = current.get(&p.doc_id)
                            && let Some(doc_len) = index.doc_len_of(p.doc_id)
                        {
                            let s = InvertedIndex::bm25_score_with_idf(idf, inv_avgdl, p.term_freq, doc_len);
                            next.insert(p.doc_id, prev_score + s);
                        }
                    }
                    current = next;
                }
                return current;
            }
```

- **核心优化**：按倒排链长度升序排列（`lists.sort_unstable_by_key(|l| l.len())`），从**最短链**初始化 `DocScoreMap`（`hashbrown` + foldhash），后续只对交集内的文档计算 BM25 分数；`idf` 与 `inv_avgdl` 全部提到循环外预计算，循环体内仅做一次 `doc_lens[doc_id]` 数组直访和浮点乘除。

**② 混合查询预过滤：ADHOC_BF 与 Bitset HNSW 自适应切换（`src/search.rs:2613-2648`）：**

```rust
        (Some(vi), Some(f)) => {
            let small = (f.len() as f64) <= (vi.len() as f64 * KNN_ADHOC_BF_RATIO).max(k as f64);
            if small || matches!(vi, crate::vector::VectorFieldIndex::Flat(_)) {
                brute_force(&mut f.keys().copied())
            } else {
                let raw_hits =
                    if !has_multi_chunks && let crate::vector::VectorFieldIndex::Hnsw(hnsw) = vi {
                        let mut bits = vec![0u64; hnsw.node_capacity().div_ceil(64)];
                        for &doc_id in f.keys() {
                            if let Some(doc) = index.id_to_meta.get(&doc_id)
                                && let Some(nid) = hnsw.node_id_of(&doc.key)
                            {
                                bits[nid >> 6] |= 1u64 << (nid & 63);
                            }
                        }
                        hnsw.search_filtered_by_bitset(&effective_vec, k_fetch, ef, &bits)
                    } else {
                        let pred = |key: &Bytes| {
                            resolve_vec_key_doc_id(index, key).is_some_and(|id| f.contains_key(&id))
                        };
                        vi.search_filtered(&effective_vec, k_fetch, ef, Some(&pred))
                    };
                let mut found =
                    dedup_min_distance(raw_hits.into_iter().filter_map(|(key, d)| {
                        resolve_vec_key_doc_id(index, &key).map(|id| (id, d))
                    }));
                found.truncate(k);
                if found.len() < k.min(f.len()) {
                    brute_force(&mut f.keys().copied())
                } else {
                    found
                }
            }
        }
```

- **两级自适应策略**：借鉴 RediSearch 的 `ADHOC_BF` 启发式——当过滤后集合占比 `<= 10%`（`KNN_ADHOC_BF_RATIO = 0.1`）或不足 `k` 条时，直接对过滤集跑 `brute_force`（内部用 `select_nth_unstable_by(k)` $O(N)$ 选 Top-K）；占比更高时，把允许的 `node_id` 压成紧凑 `Vec<u64>` 位图交给 HNSW 图内过滤（单节点判定仅需一次移位与掩码，零哈希查找）；如果图内连通性不足导致召回 `< k.min(f.len())`，自动兜底回退到精确暴力搜索，保证召回完整性。

### 3.2 AVX2+FMA 量化非对称点积与运行时 SIMD 分派（`src/vector.rs:394-440`、`486-502`）

```rust
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn dot_f32_u8_avx2(query: &[f32], u8_data: &[u8]) -> f32 {
    use core::arch::x86_64::*;
    unsafe {
        let len = query.len().min(u8_data.len());
        let mut i = 0;
        let mut acc0 = _mm256_setzero_ps();
        let mut acc1 = _mm256_setzero_ps();

        while i + 16 <= len {
            let raw8_0 = _mm_loadl_epi64(u8_data.as_ptr().add(i) as *const __m128i);
            let i32_0 = _mm256_cvtepu8_epi32(raw8_0);
            let f32_0 = _mm256_cvtepi32_ps(i32_0);
            let q0 = _mm256_loadu_ps(query.as_ptr().add(i));
            acc0 = _mm256_fmadd_ps(q0, f32_0, acc0);

            let raw8_1 = _mm_loadl_epi64(u8_data.as_ptr().add(i + 8) as *const __m128i);
            let i32_1 = _mm256_cvtepu8_epi32(raw8_1);
            let f32_1 = _mm256_cvtepi32_ps(i32_1);
            let q1 = _mm256_loadu_ps(query.as_ptr().add(i + 8));
            acc1 = _mm256_fmadd_ps(q1, f32_1, acc1);

            i += 16;
        }
        // ... 8-lane 与标量尾部处理 ...
        let acc = _mm256_add_ps(acc0, acc1);
        let mut sum = hsum256_ps(acc);
        while i < len {
            sum += *query.get_unchecked(i) * (*u8_data.get_unchecked(i) as f32);
            i += 1;
        }
        sum
    }
}
```

- **指令级并行（ILP）与零反量化内存分配**：主循环每次处理 **16 个维度**并拆成 `acc0`/`acc1` 两条独立 FMA 依赖链，充分喂饱现代 x86 CPU 的双 256-bit FMA 执行单元；`_mm_loadl_epi64` → `_mm256_cvtepu8_epi32` → `_mm256_cvtepi32_ps` 直接在寄存器内完成 `u8 -> i32 -> f32` 拓宽，全程无需把 SQ8 向量反量化到堆上。
- **三级运行时分派（`src/vector.rs:486-502`）**：`dot_product` / `l2_distance_sq` / `cosine_distance` 均先用 `is_x86_feature_detected!("avx512f")`（注意 `hsum512_ps` 特意选用只需 AVX-512F 的 `_mm512_reduce_add_ps`，避免误依赖 AVX-512DQ），其次 `avx2 + fma`，最终平滑降级到 `as_chunks::<8>()` 的纯安全可移植实现（便于 LLVM 自动向量化到 NEON/SSE）。

### 3.3 HNSW Layer-0 位图预过滤波束搜索与缓存行预取（`src/vector.rs:2373-2435`）

```rust
        HNSW_VISITED.with(|cell| {
            let mut visited = cell.borrow_mut();
            visited.reset(self.nodes.len());
            visited.insert(entry_point);
            candidates.push(Candidate { id: entry_point, distance: initial_dist });
            if bit_allowed(allowed_bits, entry_point) {
                w.push(FurthestCandidate { id: entry_point, distance: initial_dist });
            }

            while let Some(curr) = candidates.pop() {
                if w.len() >= ef
                    && let Some(furthest) = w.peek()
                    && curr.distance > furthest.distance
                {
                    break;
                }
                if let Some(node) = &self.nodes[curr.id]
                    && !node.neighbors.is_empty()
                {
                    let nbrs = &node.neighbors[0];
                    for (pos, &nbr_id) in nbrs.iter().enumerate() {
                        if let Some(&next_id) = nbrs.get(pos + 1)
                            && let Some(Some(next_node)) = self.nodes.get(next_id)
                        {
                            prefetch_vector(&next_node.vector);
                        }
                        if visited.insert(nbr_id)
                            && let Some(nbr_node) = &self.nodes[nbr_id]
                        {
                            let d = self.dist_to_node_prepared(
                                query, q_inv_norm, q_sum, q_bin.as_deref(), nbr_node,
                            );
                            let furthest_dist = w.peek().map(|f| f.distance).unwrap_or(f32::MAX);
                            if w.len() < ef || d < furthest_dist {
                                candidates.push(Candidate { id: nbr_id, distance: d });
                                if bit_allowed(allowed_bits, nbr_id) {
                                    w.push(FurthestCandidate { id: nbr_id, distance: d });
                                    if w.len() > ef {
                                        w.pop();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });
```

- **图内过滤（In-Graph Pre-Filtering）的精髓**：被 `allowed_bits` 拒绝的节点**仍然会进入 `candidates` 被继续遍历**（L2417），但只有通过 `bit_allowed` 的节点才会进入结果集 `w`（L2421）。这样可以防止高选择性过滤把小世界图“割裂”成孤岛。
- **隐藏 DRAM 延迟的软件预取**：HNSW 遍历是典型的随机指针跳跃（每访问一个邻居都会 L3 Cache Miss）。在计算 `nbr_id` 距离前，先用 `prefetch_vector(&next_node.vector)`（`src/vector.rs:1114-1138`，最多预取前 4 条 64B 缓存行 = 256B = 64 维 FP32）把下一个邻居的数据拉入 L1，使内存延迟与当前节点的 SIMD 距离计算重叠。

### 3.4 Lua 5.4 单核沙箱隔离与只读代理（`src/scripting.rs:2627-2697`）

```lua
        local function readonly(tbl)
            local proxy = {}
            setmetatable(proxy, {
                __index = tbl,
                __newindex = readonly_error,
                __pairs = function() return pairs(tbl) end,
                __len = function() return #tbl end
            })
            return proxy
        end
        for _, name in ipairs({ "string", "table", "math", "os", "coroutine", "utf8" }) do
            if type(real_g[name]) == "table" then
                real_g[name] = readonly(real_g[name])
            end
        end
        for _, v in pairs(real_g) do
            if type(v) == "table" then protected[v] = true end
        end
        -- ...
        local orig_rawset = real_g.rawset
        real_g.rawset = function(t, k, v)
            if t == globals or protected[t] then
                error("Attempt to modify a readonly table", 2)
            end
            return orig_rawset(t, k, v)
        end
        -- 清空真实 _G，挂上 __index/__newindex 元表禁止定义隐式全局变量
        for k in pairs(globals) do globals[k] = nil end
        local g_mt = {
            __index = function(t, k)
                if k == "_G" then return globals end
                local v = real_g[k]
                if v ~= nil then return v end
                error(string.format("Script attempted to access nonexistent global variable '%s'", tostring(k)), 2)
            end,
            __newindex = function(t, k, v)
                error("Attempt to modify a readonly table", 2)
            end
        }
        setmetatable(globals, g_mt)
```

- **四层纵深防御**：
  1. **C 级裁剪（`new_sandboxed_lua`，`src/scripting.rs:18-28`）**：根本不向 Lua 状态加载 `StdLib::IO`、`StdLib::PACKAGE`（杜绝 `require`/`package.loadlib`）与 `StdLib::DEBUG`，并设置 256 MiB 堆内存上限 `lua.set_memory_limit(LUA_VM_MEMORY_LIMIT)`。
  2. **字节码注入阻断（`src/scripting.rs:2520-2562`）**：包装 `load` / `loadstring` 强制 `mode = "t"`（仅文本），阻断通过预编译 Lua 5.4 二进制字节码逃逸沙箱的经典攻击；`os` 表除 `os.clock` 外全部置 `nil`。
  3. **跨脚本防污染（`src/scripting.rs:2611-2676`）**：因为 `ScriptVm` 被同核所有脚本复用，所有标准库表与 `redis`/`bit`/`cjson`/`cmsgpack` 都套上只读 proxy，且重写了 `getmetatable`/`setmetatable`/`rawset` 拦截对受保护表的绕过修改。
  4. **禁止全局泄漏**：清空 `_G` 并挂载元表，读写未声明全局变量直接报错（与 Redis 7 严格模式一致）。

### 3.5 慢脚本协作式让出与 `SCRIPT KILL` 防吞错（`src/scripting.rs:660-701`、`2316-2335`）

```rust
fn install_script_hook(
    lua: &Lua,
    run: &std::sync::Arc<RunningScript>,
    ctl: &Rc<YieldControl>,
) -> Result<(), String> {
    let run = run.clone();
    let ctl = ctl.clone();
    lua.set_global_hook(
        mlua::HookTriggers::new().every_nth_instruction(SCRIPT_HOOK_INSTRUCTIONS),
        move |lua, _| {
            use std::sync::atomic::Ordering;
            if run.was_stopped() {
                // 切换为每行/每条指令触发，防止脚本用 `while true do pcall(...) end` 吞掉错误继续跑
                let err_run = run.clone();
                let _ = lua.set_global_hook(
                    mlua::HookTriggers::new()
                        .every_line()
                        .every_nth_instruction(1),
                    move |_, _| Err(err_run.killed_error()),
                );
                return Err(run.killed_error());
            }
            if !run.busy.load(Ordering::Relaxed) {
                let limit_ms = crate::connection::busy_reply_threshold_ms();
                if limit_ms == 0 || run.start.elapsed().as_millis() < limit_ms as u128 {
                    return Ok(mlua::VmState::Continue);
                }
                run.mark_busy();
            }
            ctl.hook_yielded.set(false);
            if ctl.enabled
                && ctl.resumed_at.get().elapsed() >= SCRIPT_YIELD_INTERVAL
                && lua.current_thread().to_pointer() == ctl.main.get()
            {
                ctl.hook_yielded.set(true);
                return Ok(mlua::VmState::Yield);
            }
            Ok(mlua::VmState::Continue)
        },
    )
    .map_err(|e| e.to_string())
}
```

配合外层异步驱动 `drive_script`（`src/scripting.rs:2316-2335`）：

```rust
async fn drive_script(
    mut run: ScriptRun,
    db: &Rc<RefCell<crate::shard::ShardDb>>,
) -> Result<Vec<u8>, String> {
    let mut suspended: Option<ShardSuspended> = None;
    loop {
        match run.step() {
            ScriptStep::Done(res) => {
                drop(suspended);
                return res;
            }
            ScriptStep::Yielded => {
                suspended.get_or_insert_with(ShardSuspended::enter);
                let state = ScriptThreadState::save(db);
                monoio::time::sleep(SCRIPT_YIELD_PAUSE).await;
                state.restore(db);
            }
        }
    }
}
```

- **两个精妙细节**：
  1. **只挂起主协程（`lua.current_thread().to_pointer() == ctl.main.get()`）**：如果脚本内部创建了用户态 `coroutine.create`，在子协程内触发 `VmState::Yield` 会把控制权交还给脚本自己的 `coroutine.resume`，破坏脚本语义；因此必须比对当前协程指针等于 `ctl.main` 才允许让出。
  2. **上下文保存与原子隔离**：`Yield` 后 `ShardSuspended::enter()` 置位 `SCRIPT_SUSPENDED`，本核其他连接、mailbox、cron 看到该标志后会主动退避或回 `-BUSY`；同时 `ScriptThreadState::save/restore` 保护 `CURRENT_DB`、`CURRENT_AUTH_USER`、`CURRENT_CLIENT_RESP3` 等 11 个 thread-local 变量不被期间处理的 `-BUSY` / `SCRIPT KILL` 连接覆写。

---

## 4. Rust 语法与惯用法小课堂

### 4.1 `#[target_feature]` + `is_x86_feature_detected!` + `_mm_prefetch`

在 Rust 中，直接调用 AVX2/AVX-512 intrinsic（如 `_mm256_fmadd_ps`）要求所在函数标注 `#[target_feature(enable = "avx2,fma")]`，且该标注会使函数在默认编译目标下必须声明为 `unsafe fn`（防止在不支持该指令集的 CPU 上触发 `SIGILL`）。调用点必须先用标准库宏 `is_x86_feature_detected!` 在运行时检测 CPUID（底层带缓存，几乎零开销），再进入 `unsafe` 块调用，并写明 `// SAFETY:` 注释说明边界与特性前提（如 `src/vector.rs:489-499`）。  
`_mm_prefetch::<_MM_HINT_T0>(ptr)`（`src/vector.rs:1121`）使用了 Rust 的 const generics 传递缓存层级提示（`T0` 表示预取到所有层级含 L1），硬件架构保证预取指令对非法地址也不会触发段错误（non-faulting）。

### 4.2 `BinaryHeap` 反转 `Ord` 实现双堆波束搜索

Rust 标准库的 `std::collections::BinaryHeap` **只有最大堆**。HNSW 的 `search_layer` 同时需要：
- 一个**最小堆** `candidates`（每次弹出距离最近的待扩展节点）→ `Candidate::cmp`（`src/vector.rs:1193-1199`）将 `other.distance` 放在左边反转比较；
- 一个**最大堆** `w`（堆顶维护当前 Top-`ef` 中最远的节点，便于 $O(1)$ 判断剪枝与淘汰）→ `FurthestCandidate::cmp`（`src/vector.rs:1217-1222`）保持正向比较。

由于 `f32` 包含 `NaN` 未实现 `Eq`/`Ord`，两者都手动 `impl Eq` 并用 `partial_cmp(...).unwrap_or(Ordering::Equal)` 兜底；而 `RangeTree`（`src/search.rs:451-467`）则采用了更严格的 `OrderedF64(f64)` + `f64::total_cmp`，给出全序关系的同时仍在 `RangeTree::range` 里显式拦截 `NaN`（`src/search.rs:519`），避免 `BTreeMap::range` 触发范围倒置 panic。

### 4.3 紧凑位图 `Vec<u64>` 与位运算寻址

在 `src/search.rs:2620-2628` 与 `src/vector.rs:2350-2354` 中，Rudis 没有引入外部 crate，直接用 `vec![0u64; cap.div_ceil(64)]` 构造紧凑位图：
- **置位**：`bits[nid >> 6] |= 1u64 << (nid & 63);`
- **检测**：`bits.get(id >> 6).is_some_and(|&w| ((w >> (id & 63)) & 1) != 0)`

`id >> 6` 等价于 `id / 64`，`id & 63` 等价于 `id % 64`。对 100 万节点，整张过滤位图仅占 **125 KB**（完全装进 L2 缓存），在 HNSW 内循环中比 `HashMap::contains_key` 快一个数量级。

### 4.4 `mlua` 句柄、`RegistryKey` 与 RAII 生命周期管理

`mlua::Function` / `mlua::Table` 内部持有指向 Lua C 栈或注册表的引用。为了在 `ScriptVm` 结构体中长期缓存已编译的 Lua 函数（跨请求存活），Rudis 通过 `lua.create_registry_value(f)` 把函数存入 Lua 全局注册表，返回轻量可存储的 `mlua::RegistryKey`（`src/scripting.rs:1731-1738`），缓存超限时调用 `lua.expire_registry_values()` 通知 Lua GC 回收。  
而 `VmLease`（`src/scripting.rs:1748-1772`）与 `ScriptRunGuard`（`src/scripting.rs:290-323`）则是经典的 RAII 守卫模式：无论脚本是正常返回、抛出 Lua 异常还是被 `SCRIPT KILL` 中止，只要栈展开离开作用域，`Drop` 必定执行——摘除全局 hook、清空 `KEYS`/`ARGV`、归还 `in_use`、清理 `RUNNING_SCRIPTS`，彻底杜绝异常路径上的状态泄漏。

### 4.5 `std::borrow::Cow<'a, [f32]>` 零拷贝统一抽象

`HnswIndex::node_vector_cow(&self, node: &'a HnswNode) -> Cow<'a, [f32]>`（`src/vector.rs:1351-1386`）优雅地统一了 4 种存储形态：内存 FP32 节点直接返回 `Cow::Borrowed(&node.vector)`（零分配、零拷贝）；而从 `.vtier` 磁盘读出、SQ8 反量化或 BIN 还原的向量则返回 `Cow::Owned(Vec<f32>)`，调用方统一按 `&[f32]` 消费即可。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以 Human Reviewer 视角对 `src/search.rs`、`src/vector.rs`、`src/scripting.rs` 逐行核查，确认以下 **真实 Bug 与架构隐患**（均已精确核实到源码行号）：

### 5.1 真实 Bug 与高风险隐患

| 级别 | 位置 | 问题描述与影响 | 建议修复 |
|---|---|---|---|
| **P0（安全 / DoS）** | `src/scripting.rs:3442-3569` (`unpack_msgpack_val` / `unpack_msgpack_array` / `unpack_msgpack_map`) | **`cmsgpack.unpack` 完全没有递归深度限制，可一键打崩进程**：与 `pack_lua_val` 有 `depth > 16` 保护（L3299）不同，`unpack_msgpack_val` 在遇到 `0x90..=0x9f`/`0x80..=0x8f` 时无限递归调用自身。客户端只需执行 `EVAL "return cmsgpack.unpack(string.rep('\x91', 50000))" 0` 即可触发原生 Rust 栈溢出，瞬间崩溃整个服务进程。同理 `parse_resp3_value`（L4144）与 `parse_resp_element`（L4343）亦缺少深度上限，且 `parse_resp_element` L4397 直接 `&buf[..ulen]` 未校验剩余长度。 | 给 `unpack_msgpack_val` 传入 `depth` 参数并限制上限（如 64 或 128）；`read_bytes` L3400 改用 `checked_add`；`parse_resp_element` 校验 `buf.len() >= ulen + 2`。 |
| **P0（正确性 Bug）** | `src/vector.rs:1665-1679` (`dist_to_node_prepared`)、`2577-2585` (`search_filtered`)、`2631-2664` (`range_filtered`) | **`VectorMetric::L2` 在 HNSW 路径下混用「平方 L2」与「真实 L2」**：`dist_to_node_prepared` 对普通未量化节点返回 `l2_distance_sq`（**未开方**），而 `dist_to_node` / `compute_distance` / `QuantizedVector::compute_distance_fast` 返回开方后的**真实 L2**。后果：① `HnswIndex::search_filtered(..., rerank=false)`（`FT.SEARCH` 默认路径）返回平方 L2，与 `rerank=true` / `FlatIndex` / `search_exact` 不一致；② `range_filtered` L2631 用 `search_layer` 生成 `seed`（平方 L2）并直接拿 `curr.distance <= radius` 过滤，而 L2656 扩展邻居却调用 `dist_to_node`（开方 L2），同一优先队列混装了两种量纲！ | 在 `search_filtered` 返回结果及 `range_filtered` 读取 `seed` 距离前，对未量化 `VectorMetric::L2` 统一 `.sqrt()`（或让 `range_filtered` 统一使用 `dist_to_node`）。 |
| **P1（安全 / DoS）** | `src/vector.rs:3078-3088` (`FilterParser::parse_pow`) | **幂运算递归遗漏 `enter_depth()`，可绕过 `MAX_FILTER_DEPTH` 栈溢出**：`parse_or` / `parse_not` / `parse_unary` 均调用了 `self.enter_depth()?` 限制递归深度 64，但右结合的 `parse_pow` 在遇到 `^` 或 `**` 时直接递归调用 `self.parse_pow()?`，未递增/检查 `self.depth`。客户端传入 `VSIM ... FILTER "1^1^1^..."` 可绕过深度限制打爆线程栈。 | 在 `parse_pow` 递归前加入 `self.enter_depth()?`，递归返回后 `self.depth -= 1`。 |
| **P1（安全 / 状态泄漏）** | `src/scripting.rs:1818-1847` (`ScriptVm::acquire`)、`2905-2998` (`register_cjson_module`) | **复用 `ScriptVm` 时 `CJsonConfig` 状态跨脚本污染**：`acquire` 每次复用 VM 会重置 `resp_ver`、`KEYS`/`ARGV` 等，但 `cjson` 的 `Rc<RefCell<CJsonConfig>>`（`encode_max_depth`、`decode_max_depth`、`encode_invalid_numbers`、`decode_array_with_array_mt`）从未重置。任意脚本调用 `cjson.encode_max_depth(1)` 会永久破坏同核后续所有客户端脚本的 JSON 编码。 | 将 `Rc<RefCell<CJsonConfig>>` 存入 `ScriptCtx`，在 `ScriptVm::acquire` 时重置为 `CJsonConfig::default()`。 |
| **P1（安全 / 阻塞）** | `src/scripting.rs:1416-1428` (`load_function`) & `560-585` (`script_info`) | ① **`FUNCTION LOAD` 500ms 超时可被 `pcall` 循环绕过**：`load_function` 仅设置了 `every_nth_instruction(1000)`，超时抛出错误后未像 `install_script_hook`（L675）那样切到 `every_line() + every_nth_instruction(1)`，恶意库可用 `while true do pcall(function() while true do end end) end` 吞掉超时错误卡死核线程；② **`script_info` 在 `monoio` 核线程同步 `sleep(50us)` 忙等**：最长阻塞 1 秒，期间本核无法驱动 I/O 或响应其他分片，双分片互调 `INFO` 会互相撑满 1 秒超时。 | `load_function` 超时后升级 hook 为 `every_nth_instruction(1)` 并使用 `set_global_hook`；`script_info` 避免在同步 FFI 中阻塞事件循环或缩短超时/改用无锁快照。 |
| **P1（性能退化）** | `src/vector.rs:911-914`、`1657-1709` (`dist_to_node_prepared` / `dist_to_node`) | **PQ（乘积量化）在 HNSW 遍历热路径未复用 ADC 查表**：`dist_to_node_prepared` 未接收预计算的 `Vec<[f32; 256]>` 距离表，导致每个 PQ 节点都回退到 `compute_distance_with_vec`，在**每一个访问节点上重复构建整张 `M × 256` 距离表**，比直接算 AVX2 FP32 点积还慢几十倍。 | 在 `search_layer` 入口为 PQ 索引预计算一次 `compute_distance_table(query)`，传入 `dist_to_node_prepared` 直接调 `compute_distance_adc`。 |
| **P1（资源泄漏 & 阻塞）** | `src/vector.rs:1351-1369` (`node_vector_cow`)、`1411-1439` (`spill_node_to_tier`) | **`TIERED` 向量模式同步文件 I/O 阻塞核线程且永久泄漏 `.vtier` 文件**：`node_vector_cow` 每次按节点调用 `std::fs::File::open` + 同步 `read_exact_at`；`spill_node_to_tier` 往 `/tmp/rudis-vtier-{pid}-{uid}.bin` 只追加不回收，且 `HnswIndex` 未实现 `Drop` 删除临时文件，节点删除/索引销毁后磁盘持续泄漏。 | 复用持久化的文件句柄（或接入 `io_uring` 异步分层引擎），为 `HnswIndex` 实现 `Drop` 清理 `.vtier` 文件并引入空闲页回收/压缩。 |
| **P1（架构锁竞争）** | `src/search.rs:1361-1362`、`1433-1451`、`1593-1621` | **全局 `SEARCH_INDICES` 双层 `RwLock` 破坏 Thread-per-Core 无锁隔离**：`index_document_hook` / `index_json_document_hook` / `delete_document_hook` 在每次写操作时遍历全部索引并直接拿 `idx_lock.write()`（甚至在检查 `on_type` 和 `prefixes` 是否匹配之前就抢写锁），多核并发写时会在同一把写锁上严重串行化。 | 优先先读锁检查 `on_type`/`prefixes`（或缓存不可变元数据）再升写锁；长期应将倒排/向量索引下沉到各核 `ShardDb` 内局部维护，查询时 scatter-gather 归并。 |
| **P2（功能语义缺陷）** | `src/search.rs:2185-2195` (`FieldScope`)、`11-15` (`weight`)、`2089` (`timeout_ms`) | ① `@field:term`（`QueryAst::FieldScope`）只检查文档是否包含该字段名，未按字段分桶存储倒排词项，导致 `@title:banana` 会误命中 `title="apple", body="banana"` 的文档；② `FieldType::Text { weight, .. }` 与 `SearchOptions::timeout_ms` 均只做解析/存储，在评分与查询执行中完全未生效。 | 倒排键改为 `(field, term)` 或在 `Posting` 中记录字段位掩码；BM25 乘以字段 `weight`；在 `evaluate_ast` 主循环定期检查 `timeout_ms`。 |
| **P2（UTF-8 损坏）** | `src/vector.rs:3153-3167` (`FilterParser::parse_primary`) | `VSIM ... FILTER` 解析字符串字面量时逐字节执行 `s.push(b as char)`，任何非 ASCII UTF-8 字符（如中文标签）都会被破坏为 Latin-1 乱码，导致过滤永远不匹配。 | 收集字节到 `Vec<u8>` 后用 `String::from_utf8`（或直接对原 `&str` 按 UTF-8 切片）构造字符串。 |
| **P2（可维护性）** | `src/scripting.rs:3589-3970`、`2507-2509` | `redis.call` 与 `redis.pcall` 复制粘贴了约 180 行完全相同的安全检查（ACL/OOM/CrossSlot/ReadOnly/MONITOR），极易在后续修改中产生安全策略漂移；此外 L2508 `SystemTime::now().duration_since(UNIX_EPOCH).unwrap()` 在系统时钟回拨早于 1970 年时会 panic。 | 抽取公共执行函数 `exec_redis_cmd(...) -> Result<Value, String>`，`call` 直接返回 `Err`，`pcall` 包装为 `{err = ...}`；时钟改用 `.unwrap_or_default()`。 |

### 5.2 `unsafe` 专项审计结论

- **`src/vector.rs`**：全部 `unsafe` 集中在 x86_64 SIMD 距离核函数（`hsum256_ps`、`dot_product_avx512/avx2`、`l2_distance_sq_avx512/avx2`、`cosine_distance_avx512/avx2`、`dot_f32_u8_avx2`、`l2_f32_u8_avx2`，L57-L482）与缓存预取 `prefetch_vector`（L1120-L1137）。经逐一核验：
  - 所有调用入口均由 `is_x86_feature_detected!` 运行时门控保护；
  - 所有非对齐加载（`_mm256_loadu_ps` / `_mm512_loadu_ps` / `_mm_loadl_epi64`）与标量尾部 `get_unchecked(i)` 均严格受 `len = a.len().min(b.len())` 与 `i + W <= len` 边界约束；
  - `_mm512_reduce_add_ps` 仅依赖已检测的 `avx512f`；
  - **未发现内存越界或未定义行为（UB）**。
- **`src/search.rs` & `src/scripting.rs`**：两文件均为 100% Safe Rust，零 `unsafe` 块（Lua C FFI 边界安全完全由 `mlua` 封装承担）。

---

## 6. 验证入口

在仓库根目录执行以下命令，可分别验证全文检索、向量引擎（含 SIMD 与量化一致性）以及 Lua 沙箱/脚本治理的全部单元测试与端到端测试：

```bash
# 1. 运行全文倒排、RangeTree、BM25、RRF/Linear 融合与 FT.AGGREGATE 单元测试（16 项）
cargo test --lib search::tests

# 2. 运行 HNSW、SQ8/PQ/BIN 量化、SIMD 精度一致性、Redis 8 VSET FILTER 与 SemanticCache 单元测试（11 项）
cargo test --lib vector::tests

# 3. 运行 Lua 5.4 沙箱、ACL/DEBUG 门禁、SCRIPT KILL 防 pcall 吞错、Function 库管理单元测试（13 项）
cargo test --lib scripting::tests

# 4. 运行脚本端到端集成测试（含 EVAL/EVALSHA/FCALL/跨核锁/慢脚本 -BUSY 与 SCRIPT KILL）
cargo test --test e2e_scripting

# 5. 运行全文与向量/语义缓存等实验特性端到端测试
cargo test --test e2e_experimental
```
