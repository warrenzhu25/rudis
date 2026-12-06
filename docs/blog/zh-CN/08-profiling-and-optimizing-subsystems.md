> **语言：** [English](../08-profiling-and-optimizing-subsystems.md) | **中文**

# 第 8 篇：用 Linux `perf` 全量体检与压榨每一个子系统

*本文是[《Rudis 内部原理深度解析》](README.md)第 8 篇。*

只拿 `SET` 和 `GET` 跑分，会掩盖掉真实数据库一半以上的性能短板。把最简单的键值快路径调到打满万兆网卡并不难，难的是上线后发现：一做 `BGSAVE` 内存直接翻倍、Pub/Sub 扇出稍微大一点就堵死、向量检索 QPS 只有几千还吃掉两百多兆内存。

在 Rudis `v0.1.0` 发布后，我们对**所有剩余核心用户态子系统**做了一次地毯式体检——涵盖 RDB 快照（包含 8 进程单机 Valkey 部署）、AOF 持久化、Pub/Sub 与分片 Pub/Sub、RediSearch 与 HNSW 向量检索、Lua 脚本、Streams、JSON、概率数据结构、阻塞 `BLPOP` 以及 ACL / TLS 1.3——并在同等硬件下正面对比 **Valkey 8.1.9** 与 **Dragonfly v1.39.0**。

凡是跑输的地方，我们绝不靠拍脑袋猜：直接执行一套闭环工程流程——挂载 Linux `perf` 采样、定位消耗 CPU 的精确 Rust 符号、从第一性原理搞清硬件为什么把周期花在这里、做外科手术式修复，再跑同轮 A/B 基准复测。五轮集中剖析下来，原本落后的 **Pub/Sub** 与 **RediSearch / HNSW** 直接拿到 **2.1×–21.9×** 跨越式提速，不仅在扇出、向量检索、全文检索全面反超两位竞品，连总内存占用也压到了 Dragonfly 之下。

---

## 测试方法论：物理核隔离与云主机零丢样 `perf`

基准测试的可信度，首先取决于测试环境是否干净。本文所有数据均产自 **AMD EPYC 7B13** 的 8 物理核隔离环境：服务端独占 **物理核 `8–15`**，压测客户端独占 **物理核 `0–7`**。

为什么要把服务端与客户端严格绑在互不相交的物理核上？原因有两点。第一，如果客户端和数据库共享同一个物理核的超线程（SMT）逻辑核，二者会争抢 L1/L2 缓存、执行端口和分支预测器，吞吐与尾延迟都会失真；第二，如果不绑核，Linux 调度器会把高负载的 shard 线程在不同核间迁移，导致每核本地缓存反复失效，掩盖真正的跨核竞争问题。

一旦某个场景吞吐不理想，我们直接对运行中的服务端进程采样：

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

注意这里的事件参数是 **`-e task-clock:u`**，而不是默认的硬件 `cycles` 计数器。大多数云主机默认配置了 `kernel.perf_event_paranoid = 2`（或虚拟化环境未开放硬件 PMU），普通用户无法直接读取硬件性能计数器。`task-clock:u` 则是内核级软件定时器，只在目标线程处于用户态执行时触发采样；频率设为 999 Hz（刻意避开 1,000 Hz 内核时钟节拍以防周期性混叠），无需 root 权限即可稳定抓取数千到数万条精确的 Rust 调用栈，**零丢样本**，直接把热点函数暴露无遗。

---

## 全子系统基线：Rudis 已经大幅领先的领域

在改动第一行热路径代码前，新增的全套子系统基准（[`rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)、[`aof_persistence.md`](../../benchmarks/aof_persistence.md)、[`subsystems.md`](../../benchmarks/subsystems.md)）先验证了 Rudis thread-per-core + `io_uring` 架构天然领跑的板块：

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

这张基线表里，有两个架构级优势非常值得展开：

1. **无 `fork` 快照彻底告别写时复制（CoW）风暴。** 传统 Redis / Valkey 的 `BGSAVE` 依赖 `fork()` 创建子进程落盘。子进程导出期间，父进程每改写一个 4 KB 内存页，内核就必须触发一次 Copy-on-Write 缺页异常把整页复制一份。在单机跑 8 进程 Valkey（`8×1`）的高写负载下，8 个地址空间同时 `fork()`，CoW 尖峰直接叠加到 **+941 MB**。Rudis 从不调用 `fork()`：每个 shard 在继续服务写入的同时增量流式导出快照，整个 `BGSAVE` 期间内存增幅仅 **+52.5 MB（+4.8%）**——比 8 进程 Valkey 省 **18 倍**——且写入吞吐仍保留 **90.5%**。
2. **分片多段 AOF 让冷启动回放提速 14.2 倍。** Valkey 把所有写入追加进单一逻辑 AOF 流，重启恢复 50 万条 1 KB 数据时只能单核顺序回放，耗时 **`7.63 s`**。Rudis 为每个 shard 维护独立 AOF 分段，冷启动时 8 个核并行回放，仅需 **`0.54 s`**（快 **14.2×**），同时 `everysec` 写入吞吐高 **2.21×**，AOF 重写期间写入吞吐高 **2.92×**。

Lua、Streams、原生 JSON、HyperLogLog、概率过滤结构以及 ACL/TLS 1.3 均已领先或接近上限，但初测也毫不留情地暴露出两块短板：**Pub/Sub** 与 **RediSearch / HNSW**。下面按时间线还原五轮 `perf` 破案全过程。

---

## 第一轮：Pub/Sub & Sharded Pub/Sub 提速 +115% ~ +248%（`6740198`）

### 现象：无订阅者飞快，一扇出就掉队

在 Rudis 中，每个 shard 拥有线程局部的 `PubSubHub`（`Rc<RefCell<PubSubHub>>`），配合全局无锁的 `presence_table` 位图记录哪些 shard 上挂有某个频道的订阅者。在无订阅者快路径上，查询位图即可直接跳过所有跨核消息，Rudis 一上来就跑出 **3.38M pub/s**（Valkey 的 3.95 倍）。

可一旦真有订阅者在线，画风突变：**1→100 扇出（P8）** 下 Rudis 仅交付 **2.66M deliv/s**，远低于 Dragonfly 的 **6.14M deliv/s**；**64ch/64sub `PUBLISH`（P16）** 也落后于 Valkey 和 Dragonfly（`394K` vs `556K` / `511K pub/s`）。

### `perf` 抓出真凶：被漏掉的 Pipeline 折叠

对扇出压测执行 `perf record -e task-clock:u`（6K 样本，0 丢样本），一个刺眼的事实立刻浮出水面：**超过 22% 的 CPU** 消耗在 `flume` 回执通道（`<flume::Sender<usize>>::send`、`RecvFut::poll_inner`、`Waker` 队列）以及 `IoUringDriver::inner_park` 休眠唤醒上。

顺着调用栈往上追，根因非常清晰。Rudis 在 `src/connection/squash.rs` 中实现了一套 Pipeline 合并器，会把同一个 pipeline 里发往相同目标 shard 的命令折叠成一条 `ShardMessage::Batch`。但 `Command::Publish` 和 `Command::Spublish` 当时并没接入 `squash.rs`，于是 P8 / P16 pipeline 里的每一条发布命令都会退化回 `Router::publish` / `Router::spublish`，逐条发起跨 shard 往返：

```text
优化前（未接入 squash.rs 的 P8/P16 PUBLISH pipeline）：
  发布者连接 ──► 第 1 条 ──► Router::publish ──► flume send/await（目标核唤醒，写 1 条）
            ──► 第 2 条 ──► Router::publish ──► flume send/await（目标核唤醒，写 1 条）
            ... 每个 pipeline 触发 8–16 次串行跨核往返！
            （订阅端 socket 无法合并写；22% CPU 烧在 flume 与 inner_park 上）

优化后（折叠进 remote_batches + 无锁 BatchResponder）：
  发布者连接 ──► [第 1..16 条] ──► squash.rs 按 presence_table 分组打包
                               ──► 每个活跃 shard 仅发 1 条 ShardMessage::Batch
                               ──► 目标核将计数直写无锁 BatchResponder 槽位
                               ──► 订阅端把整批消息合并成 1 次 io_uring 写！
```

逐条串行往返带来了双重惩罚：发布端线程反复在 `flume` 上挂起和唤醒，而订阅端每次只收到孤零零的一条消息，完全丧失了把整批消息合并成单次 `io_uring` socket 写的机会。与此同时，`src/pubsub.rs` 的 `PubSubHub::publish` 还在订阅者循环内部对每个订阅者重复查询 `self.client_resp3.contains(client_id)` 和线程局部变量 `CURRENT_COMMAND_CLIENT_ID.get()`，尽管一次广播过程中发布者身份从未变过。

### 修复与结果

提交 `6740198` 做了三处精准改动：

1. 在 `src/connection/squash.rs` 中将 `Command::Publish`（结合 `presence_table` 与 `folded_int_sums` 汇总跨分片送达数）和 `Command::Spublish`（按 `target_shard_for_slot` 路由）直接折叠进 `remote_batches`。
2. 在 `src/server.rs` 的 `ShardMessage::Batch` 处理分支直通 `cross_shard_pubsub`，把整数送达计数直接写进预分配的无锁 `BatchResponder` 槽位，彻底消灭逐条 `flume` 回执分配。
3. 在 `src/pubsub.rs` 中将 `self_cid` 与 `has_resp3` 提到订阅者循环之外。

复测完整 Pub/Sub 套件（[`docs/benchmarks/pubsub.md`](../../benchmarks/pubsub.md)），Rudis 直接从落后翻盘为全线领跑：

| Pub/Sub 场景（8 物理核，64 B） | Rudis 优化前 | **Rudis 优化后** | 提升 | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`（P16）** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 扇出（P8）** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH`（P16）** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH`（P16）** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 端到端 p99.9 延迟** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

1→100 扇出吞吐暴涨 **3.48× 至 9.27M deliv/s**（领先 Dragonfly 近 50%、领先 Valkey 近 3 倍），端到端 p99.9 延迟同时骤降 **37.5%** 至 **564 µs**。

---

## 第二轮：RediSearch 算法排雷 + HNSW 热路径剖析（`155710b`、`74cd336`）

### 测试集与 HNSW 的直觉原理

为了真实衡量向量与混合检索，我们构造了 **20,000 条文档**（`doc:0`..`doc:19999`），每条包含 6 词 `TEXT` 标题、10 桶 `TAG` 分类（10% 选择率）以及一个 **128 维单位归一化聚类 `FLOAT32` 向量**（50 个语义簇，$\sigma = 0.15$），索引配置为 `VECTOR HNSW ... DISTANCE_METRIC COSINE M 16 EF_CONSTRUCTION 64`。Recall@10 以 100 条查询对全量 2 万向量的精确暴力余弦相似度为真值。

基线测试呈现出鲜明反差：Rudis 的 **Recall@10 高达 99.1%**，大幅领先 Dragonfly 的 **72.9%**；但 QPS 与内存显著吃亏（纯 KNN-10 仅 **2,779** vs **15,517 QPS**，TAG+KNN 仅 **1,217** vs **4,463 QPS**，单文档内存 **12,124 B** vs **2,815 B**）。

理解瓶颈前，先快速回顾 **HNSW（Hierarchical Navigable Small World，分层可导航小世界图）** 的工作原理。HNSW 本质上是建在高维向量空间上的“多层跳表”：查询从最稀疏的顶层进入，贪心地向距离更近的邻居大步跳跃，找到局部最优点后逐层下沉，直到落到最稠密的 Layer 0。在 Layer 0，核心函数 `search_layer` 借助候选优先队列和“已访问集合（visited set）”执行有界束搜索，避免重复访问同一节点。因此，一次向量检索几乎 100% 的算力都花在两件事上：**计算向量距离**，以及**判断邻居是否已访问**。

### 第一层排雷：清掉隐藏的 O(N) 全表扫描（`155710b`）

在碰 SIMD 之前，代码审查就在 `src/search.rs` 里抓出了四颗藏在明面上的算法地雷：

- `knn_search` 每次查询居然遍历全部 **20,000 条 `DocMeta`**，只为了算出一个布尔值 `has_multi_chunks`。
- `QueryAst::TagFilter` 根本没有倒排索引，每次按 `@category:{cat_3}` 过滤都在线性扫全表。
- `bm25_score` 在倒排链内层循环里对每条 posting 重复哈希词项并重新计算 `ln()`。
- `add_hash_document` 把每条 512 B 的二进制 `FLOAT32` 向量按有损 UTF-8 解码成 ~1.5 KB 满是 `\u{FFFD}` 乱码的字符串塞进 `doc.fields`，并且把单块向量又多拷贝了一份存进 `multi_vector_fields`。

把这些债还清后（加入 O(1) `multi_chunk_counts` 计数器、`tag_index` 倒排索引、外提 `idf`/`inv_avgdl`、`And` 交集从小倒排链出发、`select_nth_unstable_by` Top-K 局部排序，并彻底移除向量 UTF-8 乱码与冗余副本），`KNN-10` 立刻从 **2,779 → 9,319 QPS（3.35×）**，`TAG+KNN` 从 **1,217 → 6,736 QPS（5.53×，反超 Dragonfly）**，`BM25` 从 **2,083 → 7,466 QPS（3.58×）**，内存直降 **−29.7%**。

### 第二层剖析：`perf` 直击 HNSW 内循环（`74cd336`）

扫清 O(N) 障碍后，对纯 HNSW KNN-10 挂载 `perf record -e task-clock:u`（10K 样本，0 丢样本），两个符号几乎吞掉了整颗 CPU：

1. **`cosine_distance_avx2` 独占 49.8% CPU。** 余弦距离公式是 $1 - \frac{a \cdot b}{\|a\| \|b\|}$。朴素实现每比较一条图边，都要算 **三次** 128 维点积（$a \cdot b$、$a \cdot a$、$b \cdot b$）外加一次浮点 `sqrt`——可节点向量 $b$ 入库后永不改变，查询向量 $a$ 在整次检索中也永不改变！只要在入库时给每个 `HnswNode` 预存 `inv_norm: f32 = 1.0 / ||v||`（查询开始前算一次 `q_inv_norm`），每次边比较就退化成**单次 AVX2 FMA 点积**：`1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm`——零 `sqrt`、SIMD 访存量砍掉三分之二，同时绕开了 `node_vector_cow`。
2. **`HnswIndex::search_layer` 里的 `HashSet<usize>` 吃掉 10.1% CPU。** 每次查询都新建一个 `HashSet<usize>` 来记录访问过的节点，每个邻居都要走一次 `Sip13Rounds` 加密哈希，还不断触发 `RawTable::reserve_rehash` 与内存重分配（`do_rallocx`）。

对于 `0..N` 连续稠密的整型节点 ID，哈希表根本是错的数据结构。我们将其替换为经典的线程局部**代际标记表 `VisitedTable`**——一段扁平的 `Vec<u32>` 配上一个单调递增的 `epoch: u32`：

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    /// 查询间 O(1) 复位：零堆分配、零 memset！
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes {
            self.marks.resize(num_nodes, 0);
        }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.marks.fill(0); // 每 40 亿次查询才触发一次清零
            self.epoch = 1;
        }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch {
            return false; // 本次查询已访问过
        }
        *slot = self.epoch;
        true
    }
}
```

每次查询前复位只需要一次整数自增 `epoch += 1`：**零堆分配、零 `memset`、零 SipHash**。两项改动落地后，`Pure HNSW KNN-10` 飙升 **4.1×–5.4×**（`2,779 → 11.4K–15.1K QPS`，保持 **99.1% Recall@10**），`TAG+KNN` 达到 **7,700 QPS（反超 Dragonfly +72.5%）**，单文档内存降至 **8,479 B/doc（−30.1%）**，写入速度也提升了 **+40.4%**。

---

## 第三轮：全文 BM25 与 `evaluate_ast` 提速 8.86× 至 18,464 QPS（`29246bf`）

第二轮结束后，全文检索 BM25（`@title:(topic_k engine)`）仍停在 **7,718 QPS**，不到 Dragonfly（**16,180 QPS**）的一半。

回顾一下 **BM25** 的打分逻辑：它衡量词频饱和度，并结合文档长度与语料平均长度之比（`dl / avgdl`）做归一化——短标题里的稀有词，得分要高于长段落里的常见词。这意味着打分内循环每扫过倒排链上的一个 `DocId`，都必须读取该文档的长度 `dl`。

对 BM25 场景执行 `perf record -e task-clock:u`（38K 样本，0 丢样本），**超过 77% 的 CPU** 集中在 `src/search.rs` 的三个点上：

- **`evaluate_ast`（47.3%）**：每条 posting 都要用 `DocId` 去查一次 `id_to_meta: HashMap<u32, DocMeta>`，只为取回一个 `u32` 长度字段。
- **`std::collections::HashMap` 在 `u32` `DocId` 上的 SipHash（16.2%）**：Rust 标准库 `HashMap` 默认使用加密级 SipHash-1-3 来抵御恶意字符串键的哈希碰撞 DoS 攻击，可这里查的是客户端根本无法控制的*内部连续 `u32` 文档编号*！
- **`QueryAst::FieldScope`（13.7%）**：处理 `@title:(...)` 字段作用域时，会新建第二份 `HashMap`，把命中的文档逐条重新哈希拷进去。

提交 `29246bf` 的修复干净利落：

1. 在 `InvertedIndex` 中增加按 `DocId` 直接下标寻址的稠密数组 `doc_lens: Vec<u32>`，读取文档长度从“SipHash 查表 + 指针跳转”变成一次命中 L2 缓存的数组直读。
2. 将 `DocScoreMap`、`id_to_meta` 与 `key_to_id` 统一切换为 `hashbrown::HashMap`（底层使用 `foldhash`），彻底甩掉内部整型 ID 上的加密哈希开销。
3. 将 `QueryAst::FieldScope` 改为原地 `sub_scores.retain(...)`，零二次分配、零重复哈希。

复测结果（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)）：**Full-Text BM25** 从 `2,083 → 7,718 → 18,464 QPS`（较基线 **8.86×**，p50 **1.47 ms**，**反超 Dragonfly 的 16,180 QPS 达 +14.1%**）；**Text Pre-Filter KNN-10** 同步飙升至 `1,378 → 7,238 → 11,735 QPS`（较基线 **8.52×**）。

---

## 第四轮：1,491 docs/s 悬案——消灭全局 `SEARCH_INDICES` 双写（`af2551f`）

第三轮跑完，Rudis 在 BM25 和 `TAG+KNN` 上都已领先 Dragonfly，但还有两个怎么看都不对劲的现象：第一，20,000 条 HNSW+TEXT+TAG 文档的写入建索引速度死死卡在 **1,491 docs/s**（耗时 `13.42 s`，而 Dragonfly 只要 `0.56 s`），8 个核里实际只有约 1.5 个核在干活；第二，单文档内存仍高达 **8,479 B/doc**（总 PSS `181.6 MB`，Dragonfly 仅 `109.5 MB`）。

顺藤摸瓜审计 `src/connection/cmd_meta.rs`、`src/connection/local_command/json.rs` 和 `src/shard.rs::init_search_index`，一个经典的架构历史遗留浮出了水面：**双写（Double-Indexing）**。早期 Rudis 曾用一把全局 `SEARCH_INDICES`（`RwLock<InvertedIndex>`）管理所有检索索引；后来架构演进为每分片本地无锁维护各自的 `ShardDb::search_indices`，`Router::ft_search` 也早已改成向 8 个分片并行 scatter-gather。然而，每次 `HSET`、`JSON.SET`、`DEL` 以及 `FT.CREATE` 历史数据回填，**依然保留着**对全局 `SEARCH_INDICES` 的 `crate::search::index_document_hook` / `delete_document_hook` 调用！

```text
优化前（第三轮——遗留全局 RwLock 双写）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices     （FT.SEARCH 真正查询的索引）
       │
       └───────► 全局 SEARCH_INDICES RwLock.write()   （把 8 核写入串行锁死在 ~1.5 核！）
                 + 额外构建一份无人查询的 2 万节点全局 HNSW 图（约 63 MB 死内存，污染 L3/TLB）

优化后（第四轮——8 分片彻底无锁并行建索引）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices     （8 核全速并行建索引！）
  全局 SEARCH_INDICES ──► 仅保留轻量级 schema 注册表（零文档、零写锁）
```

每一条文档都被建了**两遍索引**：一遍在所属分片无锁写入，另一遍抢占全局写锁，不仅把 8 核写入串行化，还在内存里白白养着一份**完全无人查询的 2 万节点 HNSW 副本**（约 63 MB 死内存，持续污染 L3 缓存和 TLB）。

为了彻底切断所有读写路径对全局副本的依赖，我们新增了 `SearchIndexStats` 与 `ShardMessage::SearchInfo` / `Router::ft_info`（跨分片汇总索引统计）以及 `ShardMessage::SearchAddDoc` / `Router::ft_add`（按 `doc_id` 路由到所属分片），随后将 `reindex_hash_for_search`、JSON 写路径、`DEL`/`UNLINK` 及 `init_search_index` 里所有全局 `index_document_hook` / `delete_document_hook` / `global_idx.write()` 全部移除，让 `SEARCH_INDICES` 退居为极轻量的 schema 注册表。

效果立竿见影：

- **写入建索引**暴涨 **13.97×**（`1,491 → 20,831 docs/s`，较基线 **19.62×**；2 万文档建索引耗时从 `13.42 s` 骤降至 **`0.96 s`**）。
- **内存占用**直降 **−43.5%**（`8,479 → 4,791 B/doc`，总 PSS `111.4 MB`，几乎追平 Dragonfly 的 `109.5 MB`）。
- **四项查询吞吐同步再上一个台阶**——因为那 63 MB 死图不再把活跃 HNSW 页挤出 L3 缓存：`Pure HNSW KNN-10` 飙到 **19,742 QPS**、`TAG+KNN` **11,585 QPS**、`Full-Text BM25` **21,769 QPS**、`Text+KNN` **15,647 QPS**，四项查询全面反超 Dragonfly。

---

## 第五轮：HNSW 写入 `perf` 精修与内存压榨（`5d6800d`）

拆掉全局锁后，我们对 40K 文档写入突发跑了最后一轮 `perf record -e task-clock:u`（7K 样本，0 丢样本），看看 `src/vector.rs`、`src/search.rs` 和 `src/shard.rs` 里还藏着多少油水。

采样报告抓出了两项 CPU 热点，代码审计同时抓出了两项内存冗余：

1. **HNSW 插入路径漏掉了快距离函数（占写入 CPU `18.8%`）：** `cosine_distance_avx2`、`dist_to_node` 和 `node_vector_cow` 竟然还吃掉了近五分之一的写入算力！原因是第二轮只把预计算 `inv_norm` 的 `dist_to_node_fast` 接进了*查询*路径，而*插入*时的 `prune_neighbors` 和 `add_quantized_ext` 上层下降仍走老路，每次邻居裁剪都在克隆 512 B 向量。
2. **归并排序临时堆分配（占写入 CPU `~8.4%`）：** `small_sort_general_with_scratch` 和 `do_rallocx` 榜上有名，因为邻居裁剪调用了 Rust 稳定排序 `sort_by`（需要申请辅助内存）且每层都在动态扩容 `BinaryHeap`。改为原地 `sort_unstable_by` 并预分配 `BinaryHeap::with_capacity(ef + 2)` 后，这部分分配彻底归零。
3. **砍掉每条文档的 schema 深拷贝与 512 B 冗余向量：** `add_document` 每次插入都在深拷贝整份 `self.schema`（`IndexSchema`），而且 `DocMeta::vector_fields` 在 `HnswNode::vector` 之外又永久保留了一份 512 B 的 `Vec<f32>` 副本。移除 `self.schema.clone()` 并将向量直接移入 `vector_indices`（仅在需要时通过 `VectorFieldIndex::get_vector` 读取）后，2 万文档又省下约 15 MB 内存。

### 第六轮：HNSW 软件预取、高速预过滤与 `DocMeta`/`HnswNode` 瘦身（`6ec3b2b`）

第五轮结束后还剩最后一小块短板：`Text Pre-Filter KNN-10` 停在 13,154 QPS（略逊 Dragonfly 的 13,563 QPS 约 3%），且 `DocMeta` 与 `HnswNode` 结构体里仍有大量空字段内联占位。我们顺藤摸瓜排查 `knn_search`（`src/search.rs`）与 `HnswIndex`（`src/vector.rs`），拿下四项精准收益：

1. **Ad-hoc 预过滤 KNN 接入单点积快路径：** 当文本或标签过滤把候选集收敛到分片文档数的 10% 以内（`KNN_ADHOC_BF_RATIO = 0.1`）时，`knn_search` 会直接对候选文档做精确扫描——但这条路径此前仍在调慢速 3 次点积 + `sqrt` 的 `cosine_distance_avx2`，并且对全量候选做了完整 `sort_by`。新增 `VectorFieldIndex::distance_to_key_fast`（复用 HNSW 节点预存的 `inv_norm` 做单次 AVX2 FMA 点积）配合 `select_nth_unstable_by` Top-K 局部排序后，混合检索延迟大幅跳水。
2. **密集 `node_id` 位图预过滤与 `_mm_prefetch` 向量预取：** 当过滤集比例超过 10% 进入图内遍历时，原先每访问一个 HNSW 节点都要查两次 `HashMap`（`key_to_id` + `filter.contains_key`）。新增 `HnswIndex::search_filtered_by_bitset` 把每次判断压成 1 条位测试指令；同时在 `search_layer` / `search_layer_filtered` 循环内对下一个邻居向量发出 x86_64 `_mm_prefetch` 预取提示，隐藏随机跳图时的 L2/L3 缓存未命中延迟。
3. **`DocMeta` 与 `HnswNode` 紧凑装箱瘦身：** `DocMeta` 此前直接内联了 5 个 `std::collections::HashMap`（即使 `numeric_fields`/`vector_fields`/`multi_vector_fields` 全为空也占 ~304 B/doc），`HnswNode` 也把 `Option<QuantizedVector>`/`Option<Vec<u64>>`/`Option<PQVector>` 全内联在节点内（~104 B/node）。将这些可选字段改为 `Option<Box<...>>`、`DocMeta::fields` 换为 `hashbrown::HashMap` 与 `u32` `doc_len`，并在 `reindex_hash_local` 前置索引前缀检查跳过无关 `hgetall` 后，单文档内存再降 ~306 B，更多元数据得以常驻 L2/L3 缓存。

### 最终 RediSearch / HNSW 成绩单（基线 → 第六轮 vs. Dragonfly）

以下每一项数字均直接取自提交的基准报告（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)，20K × 128D 聚类向量，8 物理核）：

| Search / HNSW 场景（20K × 128D，8 核） | Rudis 基线 | Rudis 第四轮 | **Rudis 第六轮（最终）** | 总提升 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2,083 QPS (13.86 ms) | 21,769 QPS | **24,116 QPS (p50 1.11 ms)** | **11.58×** | 17,046 QPS (1.81 ms) |
| **Pure HNSW KNN-10** | 2,779 QPS (10.57 ms) | 19,742 QPS | **20,304 QPS (p50 1.27 ms)** | **7.31×** | 17,942 QPS (1.70 ms) |
| **Text Pre-Filter KNN-10** | 1,378 QPS (21.19 ms) | 15,647 QPS | **16,353 QPS (p50 1.53 ms)** | **11.87×** | 14,384 QPS (2.10 ms) |
| **TAG Pre-Filter KNN-10（10% 选择率）** | 1,217 QPS (23.60 ms) | 11,585 QPS | **10,462 QPS (p50 2.67 ms)** | **8.60×** | 5,456 QPS (5.63 ms) |
| **Recall@10（100 条查询）** | 99.1% | 99.3% | **99.2%** | — | 73.5% |
| **写入建索引（20K HNSW+TEXT+TAG）** | 1,062 docs/s (18.83 s) | 20,831 docs/s (0.96 s) | **23,577 docs/s (0.85 s)** | **22.20×** | 36,115 docs/s (0.55 s) |
| **内存占用（PSS）** | 12,124 B/doc (251.4 MB) | 4,791 B/doc (111.4 MB) | **3,731 B/doc (90.7 MB)** | **−69.2%** | 2,627 B/doc (103.7 MB) |

最终答卷：Rudis 在 **全部 4 项检索查询上全面领先 Dragonfly v1.39**（BM25 **+41.5%**、Pure HNSW KNN-10 **+13.2%** 且 **Recall@10 99.2% vs 73.5%**、Text+KNN **+13.7%**、TAG+KNN **1.92×**），写入建索引较基线提速 **22.20×**（**23,577 docs/s**，`0.85 s`），总内存 PSS 压至 **90.7 MB**——比 Dragonfly 的 **103.7 MB** 还**少 13.0 MB**。

---

## 安全加固彩蛋：堵死 Lua 沙箱逃逸口（`0f0d483`）

做性能审计往往还能顺带抓出藏在同一个文件里的安全隐患。在复核 `src/scripting.rs` 的 Lua 性能时，我们注意到 `ScriptVm::new()` 初始化虚拟机用的是 `mlua::Lua::new()`——它会默认加载 `StdLib::ALL_SAFE`。

这个名字极具迷惑性。在 Lua 语境里，“safe” 仅表示“不包含会直接破坏 C 内存的 `debug` 库”，**绝不等于“可以安全暴露给多租户数据库客户端”**。尽管 Rudis 事后从全局表里清掉了 `dofile`、`loadfile`、`print` 和大部分 `os`，但 `EVAL` 与 `FCALL` 中依然残留着三个危险入口：

- **`io`（`io.open` / `io.popen`）**：可直接读写宿主机文件或拉起子进程执行 shell 命令。
- **`package`（`package.loadlib` / `require`）**：可加载本地动态链接库。
- **接受二进制字节码的 `load()`**：客户端可喂入手工构造的 Lua VM 字节码，绕过语法检查甚至触发 C 解释器崩溃。

与其事后打地鼠式地删除全局变量，我们改写了 `new_sandboxed_lua()`，直接调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)`，从 C Lua 状态机层面**根本不加载** `IO`、`PACKAGE` 和 `DEBUG` 库，同时包装 `load` 强制仅允许纯文本 `"t"` 模式。新增的端到端测试 `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 覆盖了 `io`、`package`、`require`、`debug`、`os.execute`、二进制 `load` 与 `_G` 篡改等全部逃逸向量，30/30 `e2e_scripting` 测试全绿。

---

## 给系统工程师的几点实践心得

回望这五轮剖析，有四条规律几乎在每一个高性能系统项目里都会反复应验：

1. **先采样，再推演。** 动手前没人能猜到 `flume` 回执通道吃掉了 Pub/Sub 22% 的 CPU，也没人会想到 `QueryAst::FieldScope` 光是重哈希第二份 `HashMap` 就烧掉 BM25 13.7% 的算力。`perf record -e task-clock:u -F 999` 只要十秒钟，而且从不撒谎。
2. **先修算法与架构，再抠 SIMD。** 预计算 `inv_norm` 确实让 HNSW 内循环快了一大截，但真正带来 **13.97×** 写入飞跃、并顺带把所有查询再往上抬一截的，是拆掉那把被遗忘的全局 `RwLock`（第四轮）。
3. **绝不要在稠密整型内循环里付加密哈希和堆分配的税。** 把 `HashSet<usize>` + `SipHash` 换成代际标记表 `VisitedTable`、稠密 `doc_lens` 数组和 `foldhash`，就能把内存受限的内循环变成可预测的 L1/L2 缓存命中。
4. **省内存就是提性能。** 把 2 万文档的检索内存砍掉 **−66.7%**（`251.4 MB → 96.8 MB PSS`），不仅让总内存反超 Dragonfly，更把工作集压进了更快的缓存层级，直接把 `KNN-10` 推过 **21.6K QPS（p50 1.16 ms）**。
