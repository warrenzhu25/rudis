> **语言：** [English](../05-nvme-tiering-and-ai-workloads.md) | **中文**

# 第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

过去十几年里，Redis 的典型负载高度可预测：几百万个几十字节的小 key（用户会话、限流计数器、排行榜），稳稳放进 DRAM。但现代 AI 推理基础设施彻底颠覆了这个假设——跑 **vLLM + LMCache** 的推理集群会产生海量 **1–4 MiB 的 KV-Cache 张量块**，迅速打爆 GPU 显存和主机内存；而 Agent 与大模型网关则需要**亚毫秒级向量相似度检索**配合元数据预过滤，把语义相同的 prompt 拦在昂贵的模型推理之前。

Rudis 没有让团队去拼凑三套独立系统（缓存 + NVMe 溢出库 + 向量库），而是把 per-shard NVMe 分层存储和多 shard HNSW 向量检索直接做进了同一个 thread-per-core 引擎。本篇先从 DRAM 与 NVMe SSD 的成本和物理现实出发，打开 `src/tiering.rs` 看 Rudis 如何在不阻塞热内存请求、不产生 4 KiB 写放大、不触发内存抖动的前提下，通过 `io_uring` 把冷数据无缝下沉到 NVMe；接着拆解 16 核无锁全局 `maxmemory` 记账与 vLLM KV-Cache 实测表现；然后从零讲清楚 RediSearch（倒排索引 + BM25）与 HNSW 向量图 + 向量量化的核心概念，再落回 `src/search.rs` 的多 shard 实现；最后分享 `v0.1.0` 前后封堵的三个多租户 OOM 与安全加固案例。

---

## 为什么纯内存扛不住——以及为什么 OS Swap 行不通

看看现代云主机或物理机的硬件经济学：**每 GB DRAM 的成本大约是企业级 NVMe SSD 的 10–20 倍**，且单机内存插槽容量上限很低；与此同时，一块 Gen4/Gen5 NVMe SSD 就能提供 **5–14 GB/s** 的吞吐与数十万随机 IOPS、微秒级延迟。对于典型的“热工作集 + 庞大冷长尾”场景（用户会话、特征库、LLM 前缀 KV-Cache），把所有冷数据死死钉在 DRAM 里纯粹是在烧钱。

那为什么不直接靠 Linux Swap 把冷内存换到 NVMe 上呢？因为 **OS Swap 对内存数据库来说是灾难性的**：
1. **缺页中断卡死整条工作线程：** 一旦线程访问到被换出的内存页，整个 OS 线程都会同步阻塞在内核里等 SSD 读盘。在 thread-per-core 架构下，卡死一条工作线程就意味着把复用到该核心上的**成千上万条热内存连接**全部连坐拖死！
2. **Page Cache 变相双倍占内存：** 如果你用普通的缓冲文件 I/O（而非 `O_DIRECT`）把冷值写到磁盘，Linux 内核会把这些“冷”文件块重新缓存在 OS page cache 里——冷数据转了一圈又占回 DRAM，完全失去分层意义。

Rudis 给出的答案，是在 `src/tiering.rs` 里实现**应用层自主管控的异步 `io_uring` NVMe 分层存储**。

---

## Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开一份私有的 NVMe 数据文件并运行独立的 `TierManager`——从网络、内存一直到 NVMe 队列，全程 shared-nothing，零共享磁盘锁。

```text
  Shard 工作线程（单核，独占 1 个 io_uring 环）
  ──────────────────────────────────────────────────────────────────────────
  热 Key GET ──► RudisFlatTable（内存）──► CompactStr ──► 立即返回
                                                         （绝不等待 NVMe！）

  冷 Key GET ──► RudisFlatTable（内存）──► TieredPointer（文件偏移 + 长度）
                        │
                        ▼（非阻塞 io_uring SQE，O_DIRECT）
                  私有 NVMe 文件：
                    ├── SmallBins（4 KiB 打包页，<= 2 KiB 小值，带 "TIER" 头）
                    └── 直接 Extent（多页对齐，> 2 KiB / 1–4 MiB KV-Cache 块）
                        │
                        ▼（io_uring CQE 返回；期间同核其他连接零停顿）
                  内存 < 80%？  ──► 提回内存 + 返回客户端
                  内存 >= 80%？ ──► streaming_reads：直出 socket（不提回内存！）
```

### 用 `SmallBins` 消灭 4 KiB 写放大

高性能 NVMe 分层必须走 **`O_DIRECT` I/O**，绕过 OS page cache，避免冷数据在内核页缓存里变相再占一遍内存。但 `O_DIRECT` 要求每次读写严格按 `PAGE_SIZE = 4096` 字节对齐：如果把一个 400 字节的冷 value 单独写进 4 KiB 磁盘块，90% 的 SSD 容量和写入带宽就白白浪费了。

Rudis 以 `SMALL_VALUE_LIMIT = 2048`（`src/tiering.rs:20`）一刀切分：
- **小冷值（`<= 2 KiB`）：** 打包进 4 KiB **`SmallBins`** 页（带 4 字节 `TIER` magic header）批量刷盘，保住 SSD 空间利用率并摊薄 IOPS；
- **大冷值（`> 2 KiB`，如 1–4 MiB KV-Cache 块）：** 直接按多页对齐 extent 写入，零额外打包拷贝。

Value 下沉到 NVMe 后，key 本身依然留在内存 `RudisFlatTable` 里，16 字节 `RudisValue` 从 `CompactStr` 切换为紧凑的 `TieredPointer`（文件偏移 + 字节长度）。正因 key 留在内存里，元数据命令（`EXISTS`、`TTL`、`EXPIRE`、`SCAN`）全程都是纯内存操作；只有真正读值（`GET`）时才向本 shard 的 `io_uring` 环提交异步 `O_DIRECT` 读盘请求，期间当前核心照常高速处理同核所有其他连接的热内存请求，绝不阻塞。`DEL`/`UNLINK` 会标记死块交由后台 GC 回收，`BGSAVE` 则透明回源拉取冷值写出标准 RDB，保证备份 100% 可移植。

### 双水位防抖动：彻底杜绝“读一个挤一个”的磁盘风暴

朴素分层存储最怕**晋升抖动（promotion thrashing）**。假设 `maxmemory` 为 64 GiB、当前内存已经吃到 99%。此时客户端读了一个 NVMe 上的冷 key，服务端把它提回内存，瞬间把内存顶破 100%，迫使*另一个* key 立刻被挤回 NVMe——每一次读都演变成一读一写的写放大风暴，迅速磨穿 SSD 寿命并拖垮吞吐。

Rudis 用两条独立水位线（`src/tiering.rs:47-48`）彻底化解：
1. **`offload_threshold_pct`（默认 `60%`）：** 内存越过 `maxmemory` 的 60% 时，后台温和启动冷降，提前把冷 value 写到 NVMe 并释放 RAM，不等到顶满内存才手忙脚乱。
2. **`upload_threshold_pct`（默认 `80%`）：** 一旦内存超过 `maxmemory` 的 80%，冷 `GET` 自动切为**流式冷读（`streaming_reads`）**——直接从 NVMe 读出并流式发进客户端 socket，**不再提回内存**！热工作集纹丝不动，冷扫描既不会冲垮内存，也不会把 SSD 写爆。

### 16 核无锁全局 `maxmemory` 记账（`CachePadded<ShardRealMem>`）

Shared-nothing 下 `maxmemory` 是*全局*上限，但每次 `SET` 显然不可能发 7–15 次跨核 RPC 去汇总内存。更微妙的是：入口 Core 0 分配的 `Bytes` 往往在归属 Core 5 释放，单个 shard 的净分配值甚至可能是**负数**！

Rudis 的解法是一张每 shard 独占一条 64 字节 cache line（零伪共享）的原子记账数组（`src/tiering.rs:61-94`）：

```rust
pub struct ShardRealMem {
    /// 本 shard 线程累计分配减去释放的字节数（allocator::thread_net_bytes）。
    /// 当入口线程分配的内存被本线程释放时，该值可以为负！
    pub net: AtomicI64,
    /// 本 shard 哈希表内已分配但可立即复用的空洞/冗余字节；扣除后
    /// 驱逐 key 立刻腾出额度，不必干等 jemalloc 异步衰减归还。
    pub slack: AtomicI64,
}
```

各 shard 在写批次和 cron tick 后只更新自己的槽位；任意 shard 把 `N` 条 cache line 的 `net - slack` 求和，加上每 100 ms 与 jemalloc 全局 `stats.allocated` 校准一次的 `unattributed`，再扣除 `aof_buffer_bytes`（对齐 Redis，AOF 缓冲不触发驱逐），即可拿到 **O(1)、无锁、不漂移** 的全局真实内存视图——且驱逐或冷降一个 key 立刻腾出额度，不必等 jemalloc 把脏页还给操作系统。

---

## vLLM / LMCache KV-Cache 卸载实战

在大模型推理中，为长 prompt 计算 Key-Value（KV）注意力张量（即 prefill 阶段）极其耗费算力。**LMCache** 通过标准 Redis `SET`/`GET` 卸载前缀 KV-Cache 块（通常每块 **1–4 MiB**），让多台 vLLM 推理机跨请求复用预填充状态，免去重复计算。

Rudis 的两项特性正好切中要害：
1. **大值零拷贝（`CompactStr::Shared(Box<Bytes>)`）：** `>= SHARE_MIN` 的大块采用引用计数而非深拷贝，`GET`、`BGSAVE` 和主从复制路径上彻底消灭数 MB 的 `memcpy` 抖动；
2. **多核带宽扩展：** 4 MiB `SET` 实测达 **5.26 GB/s**，反超 Valkey 的 **5.03 GB/s（1.05×）**。即便只用零依赖单进程 Python 压测脚本（`examples/lmcache_bench/kv_cache_bench.py`，8 线程、1 MiB 块），依然跑出 **SET 2.77 GB/s（p50 = 1.80 ms）** 与 **GET 2.31 GB/s（p50 = 2.39 ms）**。

完整的 L2（内存）+ L3（NVMe）容量规划、K8s HA 与 `SIGHUP` TLS 无中断证书轮换（`3631ea2`）见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

---

## 全文检索、HNSW 向量图与语义缓存（`src/search.rs`）

在拆解 Rudis 如何在 shared-nothing 多 shard 上运行检索之前，先用最直观的方式把 `src/search.rs` 里的两套检索引擎——**RediSearch 全文检索**和 **HNSW 向量检索**——以及现代向量库的**量化压缩**原理讲透。

### 1. RediSearch：倒排索引与 BM25
假设你在 Redis Hash 或 JSON 里存了一百万条商品描述或 Agent 文档，每次查询都全表扫描做子串匹配是 O(N)，根本跑不动。

全文检索靠**倒排索引（Inverted Index）**破局：写文档时就先分词，维护一张从 `词项 -> 有序 DocId 倒排链（posting list）`（附带词频和字段权重）的映射表。查同时包含 `"rust"` 和 `"uring"` 的文档，就变成了两条有序倒排链的高速求交。

为了给命中的文档按相关性打分，搜索引擎普遍采用 **BM25** 算法，融合了三个符合直觉的因子：
- **词频饱和（TF Saturation）：** 文档里出现 5 次 `"uring"` 比出现 1 次更相关，但出现 500 次绝不该比出现 5 次高 100 倍——BM25 会让高频词的边际收益迅速趋平；
- **逆文档频率（IDF）：** 越稀有的词（如 `"memfd_create"`）权重越高，高频虚词（如 `"the"`）权重越低；
- **文档长度归一化：** 在 20 字标题里命中关键词，权重高于在一万字长文里顺带提到一次。

元数据字段（`TAG` 用于精确枚举过滤如 `@model:{gpt4o}`，`NUMERIC` 用于范围过滤如 `@timestamp:[1700000000 +inf]`）则会维护紧凑的索引集合，在打分前先把候选集迅速收窄。

### 2. HNSW 向量图与向量量化
关键词检索遇到“同义不同词”（比如 *"重置密码"* 与 *"忘记登录口令"*）就会失灵。现代 AI 流水线把文本编码成高维**语义向量（Embedding）**（例如 64 到 1,536 维浮点数），语义越接近，向量在空间里的几何距离越近（`COSINE` 余弦、`L2` 欧氏距离或 `IP` 内积）。

如果暴力遍历所有向量算精确最近邻（KNN），复杂度是 $O(N \cdot d)$——一千条向量轻松搞定，一千万条向量就彻底超时。**HNSW（Hierarchical Navigable Small World，分层可导航小世界图）**通过构建多层邻近图，像高维空间里的**跳表 / 高速公路网**一样解决这个问题：
- **高层图**是稀疏的长途高速：查询从顶层出发，几大步贪心跳跃就直抵目标所在的大致区域；
- **底层图（Layer 0）**包含所有向量和稠密的局部连接：落到第 0 层后做有界束搜索（beam search），只需约 $O(\log N)$ 次距离计算就能找出 Top-K 近似最近邻；
- 三个核心旋钮平衡速度、召回率与内存：**`M`**（每个节点最大邻居数，默认 `16`）、**`EF_CONSTRUCTION`**（建图时的搜索宽度，默认 `200`）以及 **`EF_RUNTIME`**（查询时的搜索宽度，默认 `10`）。

**为什么量化对向量内存至关重要：** 一条 1,536 维的 `FLOAT32` 向量，光原始数据就占 $1536 \times 4 = 6,144$ 字节（6 KiB），还不算图连接开销——1,000 万条向量仅原始浮点就要吃掉约 60 GiB 内存。向量引擎通常借助**量化（Quantization）**大幅瘦身：
- **半精度（`FLOAT16` / `BFLOAT16`）：** 每维 2 字节（**省 2× 内存**），对现代神经网络 embedding 几乎无损；
- **标量量化（`SQ8` / `INT8` / `UINT8`）：** 把每个浮点映射到 8 位整数（**省 4× 内存**），召回率损失极小；
- **乘积量化（`PQ`）与二值量化（`BQ`）：** `PQ` 把向量切分成子段映射到码本中心（省 8×–32× 内存），`BQ` 甚至把每维压缩成 1 个符号位（省 32× 内存），以一定召回率换取极限压缩（常配合精排使用）。

### 3. Rudis 的多 Shard HNSW 与混合检索实现（`src/search.rs`）

开启 `--enable-experimental-commands yes` 后，Rudis 内建 `FT.CREATE`、`FT.SEARCH`、完整的 `TEXT`（BM25）/`NUMERIC`/`TAG` 索引、HNSW 向量索引（`COSINE`/`L2`/`IP`，原生支持 **`FLOAT32`、`FLOAT64`、`FLOAT16`、`BFLOAT16`、`INT8`、`UINT8`** 向量元素类型）、`TAG` 预过滤以及 BM25 + KNN **倒数排名融合（`RRF`）**混合排序。

延续 shared-nothing 设计，**每个 shard 只为本地 key 维护自己的 HNSW 图与倒排索引**（`Hash`/`JSON`），`HSET` 写入建索引全程在本核无锁完成——零全局索引锁！

```text
  客户端 ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ 协调 Shard（并行扇出）
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG 预过滤  TAG 预过滤  TAG 预过滤  TAG 预过滤
    + 本地      + 本地      + 本地      + 本地
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               归并各 Shard Top-K 堆 ──► 返回结果（p50 = 0.71 ms）
```

收到如下带过滤条件的语义检索请求时：

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

协调 shard 并行扇出到全部 shard，各核先执行 `TAG` 预过滤再在本地图上跑 HNSW，最后由协调 shard 归并各核 Top-K 堆。运行零依赖示例 `examples/semantic_cache/semantic_cache.py`（503 条 64 维向量、4 shard）端到端延迟低至 **p50 = 0.71 ms、p99 = 1.77 ms**。

---

## 多租户防 OOM 与 Lua 沙箱加固

当同一套集群同时承载多个业务线的缓存、KV-Cache 卸载与向量检索时，异常或恶意客户端输入就成了头号稳定性威胁。在 `v0.1.0` 发布前后，生产安全审计与 Fuzzing 陆续封堵了三个高危多租户风险点：

### Bug 1：全局 `SCRIPT_CACHE` 无界膨胀（`74ff0d9`）

Rudis 按 SHA-1 在进程级 `SCRIPT_CACHE` 中缓存 `EVAL` 脚本源码，避免后续 `EVALSHA` 重复传输。但在真实业务里，开发偶尔会把动态用户 ID 或时间戳直接拼进 `EVAL` 源码（而不是走 `ARGV` 传参），结果源源不断生成上百万个不同 SHA-1，导致 `SCRIPT_CACHE` 无限膨胀直至触发 OOM。

为 `SCRIPT_CACHE` 加上 **10,000 条 / 64 MiB** 的 FIFO 硬上限后，异常动态 `EVAL` 流量被死死锁在 64 MiB 以内，热点 `EVALSHA` 脚本依然常驻缓存。

### Bug 2：Lua 暴走分配与沙箱逃逸缺口（`src/scripting.rs`）

`EVAL` 和 `FCALL` 通过 `mlua` 内嵌 Lua 5.4；早期代码用 `Lua::new()`（`StdLib::ALL_SAFE`）建 VM，只手动清掉了 `dofile`、`loadfile`、`print` 和 `os.*`（保留 `os.clock`）。安全审计发现了两处致命隐患：
1. 仅靠 `lua-time-limit` 挡不住在 200 ms 超时触发前就狂拼几 GB 字符串的脚本；
2. `mlua` 的 `StdLib::ALL_SAFE` 仍暴露了 `io`（`io.open`/`io.popen`）、`package`（`package.loadlib`/`require`）以及接受二进制字节码的原生 `load()`（预编译 Lua 5.4 字节码可能绕过 VM 安全不变量）。

我们改为通过 `new_sandboxed_lua()` 调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)`，从根源上**不加载** `IO`、`PACKAGE`、`DEBUG` 到 C Lua 状态机；包装 `load` 强制纯文本 `"t"` 模式拦截字节码；并加上 **256 MiB** 硬堆上限 `set_memory_limit`。如今失控脚本只会返回干净的 Lua OOM 报错而不会触发内核 OOM Killer；`test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 也端到端验证了 `EVAL` 与 `FCALL` 均彻底封堵 `io`、`package`、`require`、`debug`、`os.execute`、二进制 `load` 及 `_G` 篡改。

### Bug 3：Fuzzing 抓出的 `FT.SEARCH KNN 9223372036854775807` OOM（`e2e_commands.rs`）

`FT.SEARCH` 解析 `[KNN <K> @vec $param]` 后会按 `K` 预分配 Top-K 结果堆。Fuzzing 一上来就构造出 `KNN 9223372036854775807`（`i64::MAX`），直接触发超大堆分配崩溃。我们在解析期、任何内存分配发生前对 `K` 施加严格上限，确保恶意或畸形 `KNN` 查询在入口即返回标准 RESP 错误，零多余内存分配。

---

## 小结

Shared-nothing 并不止步于内存。把同样的每核隔离向下贯通到 `io_uring` NVMe 文件（配合 `SmallBins`、60%/80% 双水位和 cache-line 隔离全局记账），向上延伸到多 shard 倒排索引与 HNSW 向量图，让同一套 Rudis 集群能同时承接传统缓存、1–4 MiB vLLM KV-Cache 卸载与亚毫秒语义缓存。

下一篇[第 6 篇](06-testing-and-engineering-discipline.md)我们揭开守护这一切正确性的 5 层测试金字塔：89 套官方 Redis TCL、7 大 SDK、24/7 混沌 Soak、16 分钟并行 CI，以及 6 分钟原生多架构发版。
