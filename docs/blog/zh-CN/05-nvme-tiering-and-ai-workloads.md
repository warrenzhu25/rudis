> **语言：** [English](../05-nvme-tiering-and-ai-workloads.md) | **中文**

# 第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

传统 Redis/Valkey 负载是能全放进内存的小 key；现代 AI 推理则完全相反：**1–4 MiB 的 vLLM / LMCache KV-Cache 张量块**很快撑爆主机内存，同时还需要**亚毫秒级向量相似度检索**支撑 LLM 语义缓存与 Agent 记忆。

这篇深入 `src/tiering.rs`（每 shard `io_uring` NVMe 分层、4 KB `SmallBins`、双水位防抖动、以及 `CachePadded<ShardRealMem>` 无锁全局内存记账）和 `src/search.rs`（多 shard HNSW 扇出 + RRF 混合检索）。

---

## 1. Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开一份 NVMe 数据文件并运行独立的 `TierManager`——把 shared-nothing 一直贯彻到 NVMe 队列层。

### 用 `SmallBins` 消除 4 KB 写放大
NVMe `O_DIRECT` 要求 4 KB 对齐 I/O（`PAGE_SIZE = 4096`）。如果把 500 字节冷 value 单独写一个 4 KB 块，会浪费 87% 的 SSD 空间和带宽。Rudis 以 `SMALL_VALUE_LIMIT = 2048` 切分：
- **小 value（`<= 2 KiB`）**：打包进 4 KB **`SmallBins`** 页（带 `TIER` magic header）批量落盘；
- **大 value（`> 2 KiB`，如 1–4 MiB KV-Cache 块）**：直接按对齐 extent 写入，零打包开销。

### 双水位防抖动：后台冷降 vs. 流式冷读
如果内存逼近 `maxmemory` 时每次读冷 key 都重新提回内存，就会陷入“读一个、挤出去一个”的磁盘抖动。Rudis 用两条水位线（`src/tiering.rs:47-48`）彻底避免：
- **`offload_threshold_pct`（默认 `60%`）**：达到 60% 时后台开始将冷 key 溢出到 NVMe 并释放 RAM；
- **`upload_threshold_pct`（默认 `80%`）**：内存高于 80% 时，冷 `GET` 自动切换为**流式读取（`streaming_reads`）**——直接从 NVMe 读出返回给客户端，**不再晋升回内存**！

### 无锁精确全局 `maxmemory` 记账（`ShardRealMem`）
Shard 0 怎么在不发 7 次跨核 RPC 的前提下知道整机 8 个 shard 的真实内存？每个 shard 往自己独占的 **`CachePadded<ShardRealMem>`**（每 shard 独立 64 字节 cache line，零伪共享）发布记账值：

```rust
pub struct ShardRealMem {
    /// 本线程累计分配减去释放字节（allocator::thread_net_bytes）。
    /// 当入口线程分配的内存被本 shard 释放时，该值可为负！
    pub net: AtomicI64,
    /// 本 shard 哈希表内可复用的空洞/冗余字节；减去后驱逐 key 立刻生效，
    /// 无需等待 jemalloc 异步回收。
    pub slack: AtomicI64,
}
```

每 100 ms 再与 jemalloc 全局 `stats.allocated` 校准一次 `unattributed` 并扣除 `aof_buffer_bytes`（对齐 Redis，AOF 缓冲不触发驱逐）。结果：O(1) 无锁 `maxmemory` 判定，且绝不漂移。

---

## 2. vLLM / LMCache KV-Cache 卸载

LMCache 通过 Redis `SET`/`GET` 卸载 1–4 MiB prefix KV-Cache 块。Rudis 的 `CompactStr::Shared(Box<Bytes>)`（`>= SHARE_MIN`）保证大块在读取和主从复制中零拷贝。
- **4 MiB `SET` 吞吐**：Rudis **5.26 GB/s** vs. Valkey **5.03 GB/s（1.05×）**。
- **可运行压测（`examples/lmcache_bench/kv_cache_bench.py`）**：零依赖单进程 Python（8 线程）下 1 MiB 块实测 **SET 2.77 GB/s（p50 = 1.80 ms）**、**GET 2.31 GB/s（p50 = 2.39 ms）**。
- **生产部署指南**：[`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md) 涵盖 RAM + NVMe L2/L3 配比、K8s HA 与 `SIGHUP` TLS 无中断证书轮换（`3631ea2`）。

---

## 3. 多 Shard HNSW 向量检索与 LLM 语义缓存（`src/search.rs`）

开启 `--enable-experimental-commands yes` 后支持 `FT.CREATE`、`FT.SEARCH`、HNSW 索引（`FLOAT32`、`COSINE`/`L2`/`IP`）、`TAG` 预过滤与 BM25 + KNN RRF 混合排序：
- 每个 shard 独立维护本地 key 的向量索引，写入全程无锁；
- 查询如 `FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"` 并行扇出到全部 shard，各自做预过滤 HNSW 后在协调 shard 归并 Top-K。
- **实测（`examples/semantic_cache/semantic_cache.py`，503 条 64 维向量，4 shard）**：**p50 = 0.71 ms**、**p99 = 1.77 ms**。

---

## 4. 多租户与恶意输入防 OOM 加固

1. **全局 `SCRIPT_CACHE` 上限（`74ff0d9`）**：最多 10,000 条 / 64 MiB。
2. **Lua VM 硬内存上限（`set_memory_limit`）**：恶意拼接大字符串的脚本直接报错返回，不触发 OOM Killer。
3. **`FT.SEARCH` KNN `K` 解析期限幅（`e2e_commands.rs`）**：Fuzzing 抓出 `KNN 9223372036854775807` 试图超大分配，已在解析期拦截。

---

*下一篇：[第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版](06-testing-and-engineering-discipline.md)。*
