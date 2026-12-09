# 第 9 章：全文检索、HNSW 向量引擎与 Lua 5.4 沙箱

> **本章回答的问题**
>
> 1. 全文检索的查询树怎样求值？什么时候改用位图预过滤？
> 2. HNSW 向量检索怎样用 SIMD 计算量化距离，搜索时又怎样预取缓存行？
> 3. 每个核一个 Lua VM，怎样做沙箱隔离？慢脚本怎样主动让出 CPU？
>
> **配套阅读**：建议先读[博客第 8 篇](../blog/zh-CN/08-search-and-hnsw-vector-engine.md)、[博客第 6 篇](../blog/zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/search.rs`（约 4,640 行）：RediSearch 兼容 `FT.*` 全文倒排与 BM25 打分、`RangeTree` 数值区间、`TagIndex`、混合预过滤 KNN、RRF/Linear 双路融合与 `FT.AGGREGATE`
> - `src/vector.rs`（约 4,200 行）：AVX-512F / AVX2+FMA 三级运行时 SIMD 距离核、HNSW 多层小世界图与 `FlatIndex`、SQ8/BIN/PQ 量化、Redis 8 `VSET FILTER` 与语义缓存
> - `src/scripting.rs`（约 4,990 行）：基于 `mlua`（Lua 5.4）的每核复用虚拟机、四层安全沙箱、跨核 VLL 原子锁、`EVAL`/`FCALL` 与慢脚本协作式让出

---

## 一、文件职责与完整流程

本章覆盖 Rudis 引擎里计算最密集、语义最复杂的三大高级子系统：全文与混合检索、HNSW 向量引擎以及 Lua 5.4 脚本沙箱。三者在查询、写入与跨核协调上都围绕 Thread-per-Core 做了大量内存瘦身与热路径优化。

### 1. `src/search.rs` 做了什么？

`src/search.rs` 负责 `FT.CREATE`、`FT.SEARCH`、`FT.AGGREGATE` 等全文与混合检索能力，核心流程分为写入同步与查询执行两段：

1. **写入旁路同步与元数据瘦身**：客户端执行 `HSET`、`JSON.SET` 或 `DEL` 落库后，会同步调用 `index_document_hook` / `index_json_document_hook` / `delete_document_hook`，把命中前缀的文档更新进对应的 `InvertedIndex`。每个文档对应一条 `DocMeta`：多数纯文本文档没有数值、标签或多段向量字段，因此这些冷字段统一用 `Option<Box<...>>` 包装成 8 字节空指针以大幅压缩内存占用；同时反向记录该文档包含的所有词项列表 `terms`，删除文档时只需定向清理对应倒排链，不必扫描整张倒排表。此外，索引还维护了一张按稠密文档 ID 下标直访的 `doc_lens` 数组，让 BM25 打分循环避开高频哈希表查找；数值字段则通过包装 `f64::total_cmp` 的 `OrderedF64` 存入 `BTreeMap` 组成 `RangeTree`，支持 $O(\log N + K)$ 区间扫描。
2. **查询解析、最小链交集与混合预过滤 KNN**：收到 `FT.SEARCH` 后，`parse_query` 将查询语句解析为深度上限 64 的 `QueryAst`。对于纯词项 `AND` 查询，`evaluate_ast` 会把各词项的倒排链按长度升序排列，从最短链出发做交集并提前把 `idf` 和 `1 / avgdl` 提到循环外，零中间冗余计算。遇到「过滤条件 + 向量 KNN」混合查询时，采用两级自适应策略：当过滤结果占比 ≤ 10%（`ADHOC_BF`）或不足 `k` 条时，直接对过滤集跑精确暴力搜索并用 `select_nth_unstable_by` $O(N)$ 选出 Top-K；占比更高时，把允许的节点编号压进紧凑的 `Vec<u64>` 位图交给 HNSW 做图内过滤，如果图连通性不足导致召回不够 `k` 条，再自动兜底回退暴力搜索保证召回完整。最终支持 RRF 或线性加权融合排序与聚合流水线。

### 2. `src/vector.rs` 做了什么？

`src/vector.rs` 同时支撑 `FT.SEARCH` 的向量字段索引、Redis 8 风格 `VSET` 向量集合以及 `SemanticCache` 语义缓存：

1. **三级运行时 SIMD 分派与代数预计算**：距离计算函数（点积、L2、Cosine）在运行时通过 `is_x86_feature_detected!` 依次探测 `AVX-512F`、`AVX2 + FMA`，并平滑降级到可由编译器自动向量化的纯安全分块实现。为了加速 Cosine 距离与 SQ8 标量量化，每个 `HnswNode` 都会预存 `inv_norm`（`1 / ||x||`）和量化累加和 `sum_q` / `sum_q_sq`，把每次邻居计算从三次累加压缩为单次点积，吞吐提升近 3 倍。内存 FP32、SQ8、1-bit BIN 和磁盘溢出 `.vtier` 四种存储形态通过 `Cow<'a, [f32]>` 统一抽象，内存 FP32 零拷贝直接借用。
2. **HNSW 双堆波束搜索与零分配防重**：`HnswIndex` 在上层贪心速降到 Layer 1 后，在 Layer 0 用一对反向比较的 `BinaryHeap`（最小堆 `candidates` 扩展最近候选，最大堆 `w` 维护当前 Top-`ef` 最远边界）做波束搜索。为了避免每次查询新建 `HashSet` 产生大量堆分配，Rudis 用 `thread_local!` 维护代际数组 `VisitedTable`，每次查询只需把 `epoch` 加 1 即可 $O(1)$ 重置；遍历邻居列表时，还会提前用 `_mm_prefetch` 把下一个邻居的向量缓存行预取进 L1，把随机 DRAM 延迟隐藏在当前节点的 SIMD 计算里。图内过滤时，被位图拒绝的节点仍会进入 `candidates` 保持图连通，但不会进入结果堆 `w`。

### 3. `src/scripting.rs` 做了什么？

`src/scripting.rs` 实现了 `EVAL`/`EVALSHA` 与 Redis 7 `FCALL`/`FUNCTION` 引擎，兼顾执行速度、安全隔离和慢脚本治理：

1. **跨核 VLL 原子锁与每核复用虚拟机**：执行前若脚本涉及多个跨核键，`lock_cross_shard_if_needed` 会按 Shard ID 升序获取跨核锁（`CrossShardScriptGuard`）保证分布式原子性且避免死锁。单核内每次从头创建沙箱并编译 Lua 脚本耗时约 50 微秒（比 `SET` 慢百倍），因此每个核通过 `thread_local! static SCRIPT_VM` 长期复用一个 `ScriptVm`，并把编译后的 chunk 存进 Lua 注册表（`mlua::RegistryKey`，上限 10,000 条），借出与归还由 RAII 守卫 `VmLease` 托管；执行 `SCRIPT FLUSH` 时只需原子递增全局 `SCRIPT_GENERATION`，各核下次借用时自动重建干净 VM。
2. **四层纵深沙箱防御**：第一层在 C 级初始化时根本不加载 `io`、`package`、`debug` 标准库并设 256 MiB 堆内存上限；第二层包装 `load`/`loadstring` 强制文本模式阻断预编译字节码逃逸，裁剪 `os` 仅留 `os.clock`；第三层给所有标准库及 `redis`/`cjson`/`cmsgpack` 套上只读代理元表，并拦截 `rawset`/`getmetatable`/`setmetatable` 防止跨脚本污染；第四层清空 `_G` 并挂载元表，禁止隐式读写全局变量。
3. **慢脚本协作式让出与 `SCRIPT KILL` 防吞错**：脚本运行在独立 `mlua::Thread` 协程中，全局指令 hook 每 10,000 条指令触发一次。未超 `busy-reply-threshold` 前一口气同步跑完；超时后标记 `busy`，每跑 10 毫秒且确认当前处于主协程（不误挂起脚本内部自建的 `coroutine.create`）时返回 `VmState::Yield`。外层 `drive_script` 随即置位 `SCRIPT_SUSPENDED` 保护本核数据原子性，保存 11 个线程局部连接状态后休眠 1 毫秒把事件循环还给 `monoio`，让其他连接能收到 `-BUSY` 或投递 `SCRIPT KILL`。一旦收到 `SCRIPT KILL`（仅允许尚未执行过写命令的脚本），hook 会立即升级为每行/每条指令抛错，彻底堵死脚本用 `while true do pcall(...) end` 吞错逃避查杀的漏洞。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/search.rs:L1433`, `L1593` | `index_document_hook` / `index_json_document_hook` | `HSET`/`JSON.SET` 写旁路实时更新倒排、数值树、标签与向量索引 |
| `src/search.rs:L2113-L2369` | `evaluate_ast`（AND 快速路径） | 按最短倒排链做 BM25 交集，避开中间冗余 HashMap |
| `src/search.rs:L2740-L2904` | `execute_search`（混合 KNN） | `ADHOC_BF`（≤10%）与紧凑位图 HNSW 预过滤自适应切换与兜底 |
| `src/vector.rs:L394-L440` | `dot_f32_u8_avx2` | AVX2+FMA 双累加链 SQ8 非对称点积（寄存器内零分配拓宽） |
| `src/vector.rs:L1056-L1095` | `VisitedTable` | 线程局部代际（Epoch）数组，实现 HNSW $O(1)$ 零分配防重 |
| `src/vector.rs:L1351-L1386` | `HnswIndex::node_vector_cow` | 通过 `Cow<'a, [f32]>` 零拷贝统一内存 FP32、量化与磁盘向量访问 |
| `src/vector.rs:L2342-L2450` | `HnswIndex::search_layer_filtered_bitset` | Layer-0 位图预过滤双堆波束搜索与 `_mm_prefetch` 缓存行预取 |
| `src/scripting.rs:L660-L702` | `install_script_hook` | 每 10k 指令检查超时让出与 `SCRIPT KILL`（防 `pcall` 吞错升级） |
| `src/scripting.rs:L1748-L1772` | `VmLease` | RAII 借还单核复用 `ScriptVm`，异常展开自动清理 hook 与上下文 |
| `src/scripting.rs:L2210-L2335` | `run_script_command` / `drive_script` | 跨核 VLL 加锁、协程驱动、保存 11 个 TLS 状态与协作让出 |
| `src/scripting.rs:L2497-L2708` | `setup_redis_lua_env` | 构建只读代理元表、`rawset` 拦截与严格 `_G` 隔离环境 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`evaluate_ast` 与混合 KNN — 最短倒排链交集与位图预过滤切换

**源码位置**：`src/search.rs:L2275-L2327` & `src/search.rs:L2613-L2643`

```rust
            // --- 1. 纯词项 AND 查询快速路径：从最短倒排链起步做交集 ---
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
                    // 任意一个词项倒排链为空，AND 结果必然为空，直接短路返回。
                    match index.inverted.get(term) {
                        Some(p) if !p.is_empty() => lists.push(p.as_slice()),
                        _ => return DocScoreMap::new(),
                    }
                }
                // 按倒排链长度升序排列，把交集起点压到最小，大幅减少后续哈希探查次数。
                lists.sort_unstable_by_key(|l| l.len());
                // 把 inv_avgdl 和每条链的 idf 提到循环外预计算，热循环内只剩数组直访与浮点乘除。
                let inv_avgdl = 1.0 / index.avg_doc_len().max(1.0);
                let first = lists[0];
                let idf0 = index.bm25_term_idf(first.len());
                let mut current = DocScoreMap::with_capacity(first.len());
                for p in first {
                    // doc_len_of 直接下标访问稠密数组 doc_lens[doc_id]，避开 HashMap 查询。
                    if let Some(doc_len) = index.doc_len_of(p.doc_id) {
                        current.insert(
                            p.doc_id,
                            InvertedIndex::bm25_score_with_idf(idf0, inv_avgdl, p.term_freq, doc_len),
                        );
                    }
                }
                for postings in &lists[1..] {
                    if current.is_empty() { break; }
                    let idf = index.bm25_term_idf(postings.len());
                    let mut next = DocScoreMap::with_capacity(current.len().min(postings.len()));
                    for p in *postings {
                        // Rust 2024 `if let ... && let ...` 链式模式匹配，把多层嵌套拍平。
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

        // --- 2. 混合查询预过滤：ADHOC_BF 与紧凑位图 HNSW 自适应切换 ---
        (Some(vi), Some(f)) => {
            // 过滤后集合占比 <= 10% 或本身不足 k 条时，直接暴力算距离比走图遍历更快更准。
            let small = (f.len() as f64) <= (vi.len() as f64 * KNN_ADHOC_BF_RATIO).max(k as f64);
            if small || matches!(vi, crate::vector::VectorFieldIndex::Flat(_)) {
                brute_force(&mut f.keys().copied())
            } else {
                let raw_hits =
                    if !has_multi_chunks && let crate::vector::VectorFieldIndex::Hnsw(hnsw) = vi {
                        // 紧凑位图：100 万节点仅占 125 KB（常驻 L2 缓存）；
                        // `nid >> 6` 等价于 nid / 64，`nid & 63` 等价于 nid % 64。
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
                // 召回兜底：若图内过滤因连通性受限未找齐 k 条，自动回退精确暴力搜索补齐。
                if found.len() < k.min(f.len()) {
                    brute_force(&mut f.keys().copied())
                } else {
                    found
                }
            }
        }
```

### 片段 2：`dot_f32_u8_avx2` — AVX2+FMA 双累加链 SQ8 非对称点积

**源码位置**：`src/vector.rs:L375-L417`

```rust
// 仅在 x86_64 架构编译；`#[target_feature]` 强制标记为 unsafe fn，
// 调用方必须先通过 is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") 探测通过，
// 防止在不支持该指令集的旧 CPU 上触发 SIGILL 非法指令崩溃。
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn dot_f32_u8_avx2(query: &[f32], u8_data: &[u8]) -> f32 {
    use core::arch::x86_64::*;
    unsafe {
        // 取两切片较短长度作为统一边界，确保下面所有非对齐加载和 get_unchecked 绝不越界。
        let len = query.len().min(u8_data.len());
        let mut i = 0;
        // 拆成 acc0 / acc1 两条独立的 8-lane 累加链：
        // 打破单条 FMA 指令的写后读数据依赖，同时喂饱现代 CPU 的双 256-bit FMA 执行端口。
        let mut acc0 = _mm256_setzero_ps();
        let mut acc1 = _mm256_setzero_ps();

        // 每次迭代推进 16 维：全程在向量寄存器内完成 u8 -> i32 -> f32 拓宽，零堆分配反量化。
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

### 片段 3：`HnswIndex` Layer-0 位图预过滤波束搜索与缓存行预取

**源码位置**：`src/vector.rs:L2373-L2426`

```rust
        // 借用线程局部代际防重表 HNSW_VISITED：每次查询只需 epoch += 1 即可 O(1) 清空，
        // 省掉反复新建 HashSet 的堆分配与 SipHash 开销。
        HNSW_VISITED.with(|cell| {
            let mut visited = cell.borrow_mut();
            visited.reset(self.nodes.len());
            visited.insert(entry_point);
            // Rust 标准库 BinaryHeap 只有最大堆：
            // - candidates 存 Candidate（手动反转 Ord），作为最小堆每次弹出距离最近的待扩展节点；
            // - w 存 FurthestCandidate（正向 Ord），作为最大堆 O(1) 查看当前 Top-ef 的最远剪枝边界。
            candidates.push(Candidate { id: entry_point, distance: initial_dist });
            if bit_allowed(allowed_bits, entry_point) {
                w.push(FurthestCandidate { id: entry_point, distance: initial_dist });
            }

            while let Some(curr) = candidates.pop() {
                // 剪枝终止：当候选堆最近的节点都比结果集第 ef 远节点更远时，不可能再有更优解。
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
                        // 软件预取隐藏 DRAM 延迟：算当前邻居 nbr_id 的 SIMD 距离前，
                        // 先用 _mm_prefetch::<_MM_HINT_T0> 把下一个邻居向量（前 4 条 64B 缓存行）拉进 L1。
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
                                // 图内预过滤精髓：哪怕被位图拒绝的节点也照常入 candidates 保持图连通，
                                // 只有通过 bit_allowed 的节点才进最终结果集 w，防止高选择性过滤割裂图。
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

### 片段 4：Lua 5.4 单核沙箱只读代理与 `_G` 隔离

**源码位置**：`src/scripting.rs:L2627-L2697`

```lua
        -- 因为单核 ScriptVm 会在所有客户端脚本之间长期复用，
        -- 必须把标准库与 redis/cjson/cmsgpack 全部包在只读 proxy 里，杜绝跨脚本篡改污染。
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
        -- 拦截 Lua 原生 rawset：防止恶意脚本绕过 __newindex 元表直接往 _G 或标准库表里写字段。
        local orig_rawset = real_g.rawset
        real_g.rawset = function(t, k, v)
            if t == globals or protected[t] then
                error("Attempt to modify a readonly table", 2)
            end
            return orig_rawset(t, k, v)
        end
        -- 清空真实 _G 并挂载严格元表：任何读写未声明全局变量的行为都会立刻报错（对齐 Redis 7）。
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

### 片段 5：`install_script_hook` 与 `drive_script` — 慢脚本协作让出与防 `pcall` 吞错

**源码位置**：`src/scripting.rs:L621-L701` & `src/scripting.rs:L2316-L2331`

```rust
fn install_script_hook(
    lua: &Lua,
    run: &std::sync::Arc<RunningScript>,
    ctl: &Rc<YieldControl>,
) -> Result<(), String> {
    let run = run.clone();
    let ctl = ctl.clone();
    // 每执行 10,000 条 Lua 虚拟机字节码指令触发一次全局 hook，稳态开销几乎可忽略。
    lua.set_global_hook(
        mlua::HookTriggers::new().every_nth_instruction(SCRIPT_HOOK_INSTRUCTIONS),
        move |lua, _| {
            use std::sync::atomic::Ordering;
            if run.was_stopped() {
                // 收到 SCRIPT KILL 后立刻把 hook 升级为「每行 + 每条指令」抛错：
                // 彻底堵死脚本用 `while true do pcall(...) end` 吞掉异常继续空转的逃逸手段。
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
                // 超过 busy-reply-threshold：点亮 busy 标志，通知其他核/连接进入 -BUSY 模式。
                run.mark_busy();
            }
            ctl.hook_yielded.set(false);
            // 关键校验：必须比对当前协程指针 == ctl.main（主协程）才允许 Yield！
            // 如果脚本内部用了 coroutine.create，在子协程里 Yield 会误把控制权交回脚本自己而非事件循环。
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

// --- 外层异步驱动：把挂起的 Lua 协程接入单核 monoio 事件循环 ---
async fn drive_script(
    mut run: ScriptRun,
    db: &Rc<RefCell<crate::shard::ShardDb>>,
) -> Result<Vec<u8>, String> {
    // RAII 守卫：一旦进入挂起态，置位 SCRIPT_SUSPENDED 阻断本核普通数据读写以维持脚本原子性；
    // 函数无论正常返回还是出错，drop(suspended) 都会自动解除挂起并唤醒等待者。
    let mut suspended: Option<ShardSuspended> = None;
    loop {
        match run.step() {
            ScriptStep::Done(res) => {
                drop(suspended);
                return res;
            }
            ScriptStep::Yielded => {
                suspended.get_or_insert_with(ShardSuspended::enter);
                // 保存本核 11 个 thread-local 连接上下文（当前 DB、认证用户、RESP 版本等），
                // 防止让出 1ms 期间处理 -BUSY 或 SCRIPT KILL 连接时把脚本上下文覆写脏。
                let state = ScriptThreadState::save(db);
                monoio::time::sleep(SCRIPT_YIELD_PAUSE).await;
                state.restore(db);
            }
        }
    }
}
```

---

## 三、动手验证

```bash
# 1. 运行全文倒排、RangeTree、BM25、RRF/Linear 融合与 FT.AGGREGATE 单元测试
cargo test --lib search::tests

# 2. 运行 HNSW、SQ8/PQ/BIN 量化、SIMD 精度一致性、VSET FILTER 与 SemanticCache 单元测试
cargo test --lib vector::tests

# 3. 运行 Lua 5.4 沙箱、ACL/DEBUG 门禁、SCRIPT KILL 防 pcall 吞错、Function 库单元测试
cargo test --lib scripting::tests

# 4. 运行脚本端到端集成测试（EVAL/EVALSHA/FCALL/跨核锁/慢脚本 -BUSY 与 SCRIPT KILL）
cargo test --test e2e_scripting

# 5. 运行全文与向量/语义缓存端到端测试
cargo test --test e2e_experimental
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **P0 待修** | `src/scripting.rs:L3442-L3569`, `L4144`, `L4343` | `cmsgpack.unpack`（以及 `parse_resp3_value` / `parse_resp_element`）无递归深度上限，构造嵌套 `\x91` 可一键触发原生 Rust 栈溢出打崩进程；`parse_resp_element` 切片未校验剩余长度 |
| **P0 待修** | `src/vector.rs:L1665-L1679`, `L2577-L2585`, `L2631-L2664` | `VectorMetric::L2` 在 HNSW 路径下混用「平方 L2」与「开方真实 L2」，导致 `rerank=false` 与 `FlatIndex` 距离量纲不一致，且 `range_filtered` 同一优先队列混装两种量纲 |
| **P1 待修** | `src/vector.rs:L3078-L3088` | `FilterParser::parse_pow` 右结合递归遗漏 `enter_depth()`，构造 `1^1^1^...` 可绕过 `MAX_FILTER_DEPTH` 导致栈溢出 |
| **P1 待修** | `src/scripting.rs:L1818-L1847`, `L2905-L2998` | 复用 `ScriptVm` 时未重置 `CJsonConfig`，任意脚本调用 `cjson.encode_max_depth(1)` 会永久污染同核后续所有脚本 |
| **P1 待修** | `src/scripting.rs:L1416-L1428`, `L560-L585` | `FUNCTION LOAD` 500ms 超时未升级为逐指令 hook 可被 `pcall` 死循环绕过；`script_info` 在 `monoio` 核线程同步 `sleep(50us)` 忙等最长 1 秒 |
| **P1 待优化** | `src/vector.rs:L911-L914`, `L1657-L1709` | PQ 乘积量化在 HNSW 遍历热路径未预计算并复用 `M × 256` ADC 距离表，每访问一个节点都重复建表 |
| **P1 待修** | `src/vector.rs:L1351-L1369`, `L1411-L1439` | `TIERED` 向量模式每次按节点同步 `File::open` + `read_exact_at` 阻塞核线程，且 `.vtier` 临时文件只追加不回收、`HnswIndex` 缺 `Drop` 清理 |
| **P1 架构债** | `src/search.rs:L1361-L1362`, `L1433-L1451`, `L1593-L1621` | 全局 `SEARCH_INDICES` 双层 `RwLock` 在检查 `on_type`/前缀前就抢写锁，多核并发写时串行化 |
| **P2 待修** | `src/search.rs:L2185-L2195`, `src/vector.rs:L3153-L3167` | `@field:term` 未按字段分桶倒排可能跨字段误命中，`weight`/`timeout_ms` 未生效；`VSIM FILTER` 逐字节 `b as char` 会破坏非 ASCII UTF-8 字符串 |
| **P2 待清理** | `src/scripting.rs:L3589-L3970`, `L2507-L2509` | `redis.call` 与 `redis.pcall` 复制粘贴约 180 行相同安全检查易漂移；系统时钟回拨早于 1970 年时 `.unwrap()` 会 panic |

> **`unsafe` 专项核查备注**：`src/search.rs` 与 `src/scripting.rs` 为 100% Safe Rust；`src/vector.rs` 的全部 `unsafe` 集中在 SIMD 距离核与 `_mm_prefetch`，均受运行时 `is_x86_feature_detected!` 门控与 `a.len().min(b.len())` 边界约束，未发现越界或未定义行为。
