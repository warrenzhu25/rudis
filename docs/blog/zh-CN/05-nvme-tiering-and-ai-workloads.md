> **语言：** [English](../05-nvme-tiering-and-ai-workloads.md) | **中文**

# 第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

过去十几年里，Redis 的典型负载高度可预测：几百万个几十字节的小 key（用户会话、限流计数器、排行榜），稳稳放进内存。但现代 AI 推理基础设施彻底颠覆了这个假设——跑 **vLLM + LMCache** 的推理集群会产生海量 **1–4 MiB 的 KV-Cache 张量块**，迅速打爆 GPU 显存和主机内存；而 Agent 与大模型网关则需要**亚毫秒级向量相似度检索**配合元数据预过滤，把语义相同的 prompt 拦在昂贵的模型推理之前。

Rudis 没有让团队去拼凑三套独立系统（缓存 + NVMe 溢出库 + 向量库），而是把 per-shard NVMe 分层存储和多 shard HNSW 向量检索直接做进了同一个 thread-per-core 引擎。这一篇拆解 `src/tiering.rs` 与 `src/search.rs`：Rudis 如何在不产生 4 KiB 写放大和内存抖动的前提下把冷数据下沉到 NVMe、如何在 16 核下无锁精确统计全局 `maxmemory`，以及 vLLM KV-Cache 和语义缓存的真实表现。

---

## Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开一份私有的 NVMe 数据文件并运行独立的 `TierManager`——从网络、内存一直到 NVMe 队列，全程 shared-nothing，零共享磁盘锁。

### 用 `SmallBins` 消灭 4 KiB 写放大
高性能 NVMe 分层必须走 `O_DIRECT`（绕过 OS page cache，避免冷数据在内核页缓存里变相再占一遍内存！）。但 `O_DIRECT` 要求每次读写严格按 `PAGE_SIZE = 4096` 字节对齐：如果把一个 400 字节的冷 value 单独写进 4 KiB 磁盘块，90% 的 SSD 空间和写入带宽就白白浪费了。

Rudis 以 `SMALL_VALUE_LIMIT = 2048`（`src/tiering.rs:20`）一刀切分：
- **小冷值（`<= 2 KiB`）**：打包进 4 KiB **`SmallBins`** 页（带 4 字节 `TIER` magic header）批量刷盘，保住 SSD 空间利用率并摊薄 IOPS；
- **大冷值（`> 2 KiB`，如 1–4 MiB KV-Cache 块）**：直接按多页对齐 extent 写入，零打包拷贝。

Value 下沉到 NVMe 后，key 仍留在内存 `RudisFlatTable` 里，16 字节 `RudisValue` 切换为紧凑的 `TieredPointer`（文件偏移 + 长度）。因此 `EXISTS`、`TTL`、`EXPIRE`、`SCAN` 依然是纯内存操作；只有真正读值（`GET`）时才通过 `io_uring` 异步读盘，绝不阻塞同核其他连接。`DEL`/`UNLINK` 回收死块交由后台 GC 整理，`BGSAVE` 则透明回源写出标准 RDB，保证备份 100% 可移植。

### 双水位防抖动：彻底杜绝“读一个挤一个”的磁盘风暴
朴素分层存储最怕**晋升抖动（thrashing）**：当内存逼近 `maxmemory`（比如 99%）时，客户端读一个冷 key 被提回内存，立刻把内存顶破 100%，迫使另一个 key 立刻被挤回 NVMe——每次读都变成一读一写的写放大风暴。

Rudis 用两条独立水位线（`src/tiering.rs:47-48`）彻底化解：
1. **`offload_threshold_pct`（默认 `60%`）**：内存越过 60% 时，后台温和启动冷降，提前把冷 value 写到 NVMe 并释放 RAM；
2. **`upload_threshold_pct`（默认 `80%`）**：一旦内存超过 80%，冷 `GET` 自动切为**流式冷读（`streaming_reads`）**——直接从 NVMe 读出送进客户端 socket，**不再提回内存**！热工作集纹丝不动，冷扫描也不会冲垮内存或写爆 SSD。

### 16 核无锁全局 `maxmemory` 记账（`CachePadded<ShardRealMem>`）
Shared-nothing 下 `maxmemory` 是*全局*上限，但每次 `SET` 显然不可能发 7–15 次跨核 RPC 汇总内存。更微妙的是：入口 Core 0 分配的 `Bytes` 往往在归属 Core 5 释放，单个 shard 的净分配值甚至可能是**负数**！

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

各 shard 在写批次和 cron tick 后只更新自己的槽位；任意 shard 把 `N` 条 cache line 的 `net - slack` 求和，加上每 100 ms 与 jemalloc 全局 `stats.allocated` 校准一次的 `unattributed`，再扣除 `aof_buffer_bytes`（对齐 Redis，AOF 缓冲不触发驱逐），即可拿到 **O(1)、无锁、不漂移** 的全局真实内存视图——且驱逐一个 key 立刻腾出额度。

---

## vLLM / LMCache KV-Cache 卸载实战

LMCache 通过标准 Redis `SET`/`GET` 卸载 1–4 MiB 的 prefix KV-Cache 块，让多台 vLLM 推理机复用预填充结果。Rudis 的两项特性正好切中要害：
1. **大值零拷贝（`CompactStr::Shared(Box<Bytes>)`）**：`>= SHARE_MIN` 的大块采用引用计数，`GET`、`BGSAVE` 和主从复制均零拷贝；
2. **多核带宽扩展**：4 MiB `SET` 实测达 **5.26 GB/s**，反超 Valkey 的 **5.03 GB/s（1.05×）**。即便只用零依赖单进程 Python 压测脚本（`examples/lmcache_bench/kv_cache_bench.py`，8 线程、1 MiB 块），依然跑出 **SET 2.77 GB/s（p50 = 1.80 ms）** 与 **GET 2.31 GB/s（p50 = 2.39 ms）**。

完整的 L2（内存）+ L3（NVMe）容量规划、K8s HA 与 `SIGHUP` TLS 无中断证书轮换见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

---

## 多 Shard HNSW 向量检索与 LLM 语义缓存（`src/search.rs`）

开启 `--enable-experimental-commands yes` 后，Rudis 内建 `FT.CREATE`、`FT.SEARCH`、HNSW 向量索引（`FLOAT32`、`COSINE`/`L2`/`IP`）、`TAG` 预过滤以及 BM25 + KNN RRF 混合排序。

延续 shared-nothing 设计，每个 shard 只为本地 key 维护自己的 HNSW 图，`HSET` 写入全程无锁。收到带过滤条件的语义检索：

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

协调 shard 并行扇出到全部 shard，各核在本地图上跑预过滤 HNSW，最后归并 Top-K。运行零依赖示例 `examples/semantic_cache/semantic_cache.py`（503 条 64 维向量、4 shard）端到端延迟 **p50 = 0.71 ms、p99 = 1.77 ms**。

---

## 多租户与恶意输入防 OOM 加固

`v0.1.0` 发布前，生产审计顺手封堵了三个高危 OOM 入口：
1. **全局 `SCRIPT_CACHE` 设硬上限（`74ff0d9`）**：最多 10,000 条 / 64 MiB，防随机 `EVAL` 无限膨胀；
2. **Lua VM 硬内存上限（`set_memory_limit`）**：仅靠 `lua-time-limit` 挡不住 200 ms 内狂拼几 GB 字符串的脚本，加内存上限后直接返回干净报错而不触发内核 OOM Killer；
3. **`FT.SEARCH` KNN 解析期限幅（`e2e_commands.rs`）**：Fuzzing 抓出 `KNN 9223372036854775807` 试图超大分配，已在解析期严格限幅。

---

## 小结

Shared-nothing 并不止步于内存。把同样的每核隔离向下贯通到 `io_uring` NVMe 文件（配合 `SmallBins`、60%/80% 双水位和 cache-line 隔离全局记账），向上延伸到多 shard HNSW 向量图，让同一套 Rudis 集群能同时承接传统缓存、1–4 MiB vLLM KV-Cache 卸载与亚毫秒语义缓存。

下一篇[第 6 篇](06-testing-and-engineering-discipline.md)我们揭开守护这一切正确性的 5 层测试金字塔：89 套官方 Redis TCL、7 大 SDK、24/7 混沌 Soak、16 分钟并行 CI，以及 6 分钟原生多架构发版。
