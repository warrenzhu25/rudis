> **语言：** [English](../07-nvme-tiering-and-ai-kv-cache.md) | **中文**

# 第 7 篇：超越内存 — Per-Shard NVMe 分层存储与 AI KV-Cache 卸载

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

过去十几年里，Redis 的典型负载高度可预测：几百万个几十字节的小 key（会话、限流计数器、排行榜），稳稳放进 DRAM。现代 AI 推理基础设施彻底打破了这个假设——运行 **vLLM + LMCache** 的集群会产生海量 **1–4 MiB 的 KV-Cache 张量块**（大模型在 prompt 预填充阶段算出的 Key-Value 注意力缓存，由 LMCache 在多台 vLLM worker 之间共享以避免重复计算），迅速打爆 GPU 显存和主机内存；而大规模特征库与会话缓存则带着庞大的冷长尾，把每个字节都死死钉在 DRAM 里会多烧 10–20 倍的硬件成本。

Rudis 不需要团队额外维护第二套存储系统。通过把 shared-nothing、thread-per-core 的 **`io_uring`** 架构（Linux 异步 I/O 环形队列接口，可在不阻塞工作线程的前提下提交和收割磁盘读写）一路延伸到 NVMe SSD（`src/tiering.rs`），每个 shard 都能通过 **`O_DIRECT`**（绕过操作系统 page cache、让用户态缓冲区直连 SSD 的文件标志）异步下沉冷数据——既不阻塞热内存请求，也不产生 4 KiB 写放大或晋升抖动。

---

## 1. 背景：为什么纯内存扛不住——以及为什么 OS Swap 更糟

看看现代云主机或物理机的硬件经济学：**每 GB DRAM 的成本大约是企业级 NVMe SSD 的 10–20 倍**，且单机内存容量上限很低；与此同时，一块 Gen4 或 Gen5 NVMe SSD 就能提供 **5–14 GB/s** 的顺序带宽与数十万随机 IOPS、微秒级延迟。

那为什么不直接靠 Linux Swap 把冷页换出到 NVMe？因为 **OS Swap 对 thread-per-core 数据库来说是灾难性的**：

1. **同步缺页中断卡死整条工作线程：** 一旦访问到被换出的内存页，整个 OS 线程都会同步阻塞在内核里等待 SSD 返回。在 thread-per-core 引擎里，卡死一条工作线程等于把复用到该核心上的**成千上万条热内存连接**全部连坐拖死。
2. **Page Cache 变相双倍占内存：** 若用普通缓冲文件 I/O 而非 `O_DIRECT` 下沉冷数据，Linux 会把这些“冷”文件块重新缓存进 OS page cache——刚刚省出来的 DRAM 转一圈又被内核吃回去。
3. **4 KiB 写放大：** `O_DIRECT` 绕过了 page cache，但要求每次读写严格按 `PAGE_SIZE = 4,096` 字节对齐。把一个 400 字节的冷值单独写进 4 KiB 磁盘块，会直接浪费 90% 的 SSD 容量与写入寿命。

Rudis 的答案是**应用层自主管控的 per-shard 异步 `io_uring` NVMe 分层存储**。

---

## 2. 架构设计：Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开私有 NVMe 数据文件，并运行两个线程局部组件：负责管理本 shard 冷文件、打包页与磁盘 extent 的 **`ShardTierManager`**，以及负责追踪和去重在途异步磁盘 I/O 的 **`OpManager`**。从网络、内存到 NVMe 队列，全程 shared-nothing，零共享磁盘锁。

```text
  Shard 工作线程（1 个物理核，1 个私有 io_uring 环）
  ──────────────────────────────────────────────────────────────────────────
  热 Key GET ──► RudisFlatTable（内存）──► CompactStr ──► 立即返回
                                                         （绝不等待 NVMe！）

  冷 Key GET ──► RudisFlatTable（内存）──► TieredPointer（文件偏移 + 长度）
                        │
                        ▼ OpManager::read_page_coalesced（单飞 4 KiB 读合并）
                  非阻塞 io_uring SQE（O_DIRECT）
                        │
                        ▼ 私有 NVMe 文件
                    ├── SmallBins（4 KiB 打包页，<= 2 KiB 小值，带 "TIER" 头）
                    └── Direct Extents（多页对齐，> 2 KiB / 1–4 MiB KV-Cache 块）
                        │
                        ▼ io_uring CQE 返回（期间同核其他连接零停顿）
                  内存 < 80%？  ──► 提回内存 + 返回客户端
                  内存 >= 80%？ ──► streaming_reads：直出 socket（不提回内存！）
```

### 2.1 `SmallBins` 与 Direct Extents

Rudis 以 `2,048` 字节（`src/tiering.rs` 中的 `SMALL_VALUE_LIMIT`）切分冷值：

- **小冷值（`<= 2 KiB`）：** 聚合进内存中的 4 KiB 暂存页（`SmallBins` 打包器内的 **`ActiveBin`**），附带 4 字节 `TIER` magic header 后一次对齐 `O_DIRECT` 刷盘，保住 SSD 空间利用率并摊薄 IOPS。
- **大冷值（`> 2 KiB`，例如 1–4 MiB KV-Cache 张量块）：** 直接作为多页对齐 extent 落盘，零额外打包拷贝。

Value 下沉到 NVMe 后，key 本身依然留在内存哈希表（`RudisFlatTable`）中，16 字节的值槽位（`RudisValue`）则从内存字符串（`CompactStr`）切换为紧凑的磁盘指针（`TieredPointer`，记录文件偏移与字节长度）。因此元数据命令（`EXISTS`、`TTL`、`EXPIRE`、`SCAN`）全程仍是纯内存操作；只有真正读值（`GET`）时才向本 shard 的 `io_uring` 环提交异步 `O_DIRECT` 读盘请求，期间当前核心照常高速处理同核所有热内存连接。`DEL`/`UNLINK` 会标记死块交由后台打洞 GC 回收，`BGSAVE` 则透明回源拉取冷值写出标准 RDB，保证备份完全可移植。

### 2.2 `OpManager`：单飞读合并与写入背压

当数百个并发客户端同时请求落在同一个 4 KiB `SmallBins` 页中的冷 key（或同一个热点冷 key）时，朴素异步分层会对同一磁盘页发起大量重复 `O_DIRECT` 读盘，白白浪费 IOPS 和 DMA 缓冲区。

每个 shard 内置的 `OpManager`（`src/tiering.rs`）同时解决读风暴与写泛洪：

- **单飞 4 KiB 页读合并（`read_page_coalesced`）：** 按对齐页偏移（`page_start`）维护在途读表。只有首个协程提交 `io_uring` DMA 读盘（`read_exact_at`）；其余并发等待者挂载到同一等待队列，待单个完成事件（CQE）返回时直接共享引用计数缓冲区（`Rc<Vec<u8>>`）——零重复 IOPS、零重复 DMA 分配。
- **在途下沉背压（`pending_stash_bytes`）：** 实时统计在途写入 NVMe 的总字节数，单 shard 超过 `16 MiB` 时触发背压，防止后台冷降打满 `io_uring` 提交队列（SQ）或撑爆 DMA 缓冲内存。

### 2.3 双水位防抖动与 `streaming_reads`

朴素分层存储极易陷入**晋升抖动（promotion thrashing）**：当内存停在 `maxmemory` 的 99% 时，每次冷 `GET` 把 key 提回内存，都会把内存顶破 100% 并立刻挤出另一个 key——把读负载变成一读一写的磁盘风暴。

Rudis 用两条独立水位线把“下沉”和“提回”彻底解耦：

1. **`offload_threshold_pct`（默认 `60%`）：** 全局内存越过 60% 时，后台温和启动冷降，提前留出充裕余量。
2. **`upload_threshold_pct`（默认 `80%`）：** 内存超过 80% 后，冷 `GET` 自动切为 **`streaming_reads`**——从 NVMe 读出后直接流式写入客户端 socket，**不再提回内存**。热工作集稳如磐石，冷扫描不会触发驱逐风暴。

### 2.4 面向 1–4 MiB vLLM / LMCache 的零拷贝大值共享

在大模型推理中，长 prompt 的 KV 注意力张量计算（prefill）开销高昂。**LMCache** 通过标准 Redis `SET`/`GET` 卸载前缀 KV-Cache 块（每块 **1–4 MiB**），让多台 vLLM worker 共享已预填充的状态。

Rudis 的两项设计让 1–4 MiB 大值端到端保持高速：

1. **零拷贝大值（`CompactStr::Shared(Box<Bytes>)`）：** 超过大值共享阈值（`SHARE_MIN`）的载荷存入引用计数共享缓冲区，在 `GET`、`BGSAVE` 和复制路径上零拷贝复用，彻底消除热路径上的多 MB `memcpy` 尖刺。
2. **NVMe 直接对齐 Extent：** 当 L2 DRAM 写满时，1–4 MiB KV-Cache 块直接以多页对齐 extent 下沉到 L3 NVMe，不经过 `SmallBins` 二次打包。

---

## 3. 工程攻坚：跨核无锁全局 `maxmemory` 记账

在 shared-nothing 引擎中，`maxmemory` 是*全局*上限，但每次 `SET` 绝不可能发跨核 RPC 汇总内存。更棘手的是：入口核分配的 `Bytes` 往往在归属核释放，单个 shard 的净分配值甚至可以为**负数**。

Rudis 在 `src/tiering.rs` 中用每 shard 独占 64 字节 cache line（零伪共享）的 `CachePadded<ShardRealMem>` 原子数组解决这一问题：

```rust
pub struct ShardRealMem {
    /// 本 shard 线程累计分配减去释放的字节数（allocator::thread_net_bytes）。
    /// 当入口线程分配的内存被本线程释放时，该值可以为负。
    pub net: AtomicI64,
    /// 本 shard 哈希表内已分配但可立即复用的空洞/冗余字节；扣除后
    /// 驱逐或下沉 key 立刻腾出额度，不必干等 jemalloc 异步衰减归还。
    pub slack: AtomicI64,
}
```

每个 shard 仅在批写入与周期性维护 tick 后更新自己的 cache line。将各 shard 的 `net - slack` 求和，加上每 `100 ms` 对齐一次 jemalloc `stats.allocated` 的 `unattributed` 修正项，再减去待刷盘的 AOF 缓冲字节（`aof_buffer_bytes`），每个核心都能以 **O(1)、无锁、无漂移** 拿到全局内存视图——并且冷值一旦下沉到 NVMe，释放出的额度**立刻生效**，不必等待 jemalloc 异步归还脏页。

---

## 4. 经验总结与权衡

1. **Key 留内存、仅 Value 下沉。** 把 key 和元数据留在 `RudisFlatTable` 中，保证 `EXISTS`、`TTL`、`EXPIRE`、`SCAN` 永远不碰盘，且冷 `GET` 一次内存查找即可拿到精确 `(offset, len)`。代价是分层收益在平均 value 大小超过 ~256 B 时最显著；若全是 8 字节极小值，key 元数据本身仍会限制内存容量。
2. **读合并与防抖动比裸盘带宽更关键。** 现代 NVMe 的顺序带宽很少是瓶颈，真正拖垮尾延迟的是晋升抖动与重复 4 KiB 读盘。`OpManager` 单飞读合并与 60%/80% 双水位滞回让混合读写下的 p99 保持平稳。
3. **扣除分配器空洞可避免误驱逐风暴。** 若不计入 `slack`，jemalloc 的惰性衰减会滞后于高速下沉，导致引擎误判内存压力而过度驱逐热 key。

---

## 5. 基准测试与复现

### 5.1 内存压力下的 NVMe 分层存储：Rudis vs. Dragonfly `v2.1`

在 32 物理核 Linux VM 上测试，服务端绑定 **4 个物理核**、`maxmemory = 1,024 MB`，写入 **350K × 4 KB key（`1.43 GB` 数据集）** 强制持续触发 NVMe 下沉与冷读（`docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`）：

| 负载（`350K × 4 KB`，4 核） | Rudis 吞吐 (K/s) | Dragonfly 吞吐 (K/s) | Rudis 带宽 (GB/s) | Dragonfly 带宽 (GB/s) | Rudis P99 (ms) | Dragonfly P99 (ms) | 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`SET`（活跃 NVMe 下沉）** | **352** | 217 | **1.39** | 0.856 | — | — | **1.63×** |
| **`GET`（分层冷读）** | **354** | 158 | **1.40** | 0.625 | **5.54** | 12.9 | **2.24×** |
| **`MIX 1:1`（混合 `SET`/`GET`）** | **414** | 146 | **1.63** | 0.578 | **7.81** | 14.3 | **2.83×** |

在混合读写压力下，Rudis 达到 **`414K ops/s`（Dragonfly v2.1 的 `2.83×`）**，同时把 `GET` p99 延迟压低了一半以上（`5.54 ms` vs. `12.9 ms`）。

### 5.2 vLLM / LMCache KV-Cache 吞吐实测

- **4 MiB `SET` 带宽：** Rudis 达到 **`5.26 GB/s`**，对比 Valkey **`5.03 GB/s`（`1.05×`）**。
- **1 MiB KV-Cache 压测（`examples/lmcache_bench/kv_cache_bench.py`，8 并发线程）：** **`2.77 GB/s` `SET`**（p50 `1.80 ms`）、**`2.31 GB/s` `GET`**（p50 `2.39 ms`）。

生产环境 L2（RAM）+ L3（NVMe）容量规划与 Kubernetes 部署指南详见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

### 本地复现

```bash
cargo build --release
# 以 1 GB 内存上限 + NVMe 分层启动 Rudis
./target/release/rudis --threads 4 --maxmemory 1024mb --tier-path /mnt/nvme/rudis
# 运行零依赖 1 MiB vLLM/LMCache KV-Cache 压测
python3 examples/lmcache_bench/kv_cache_bench.py --host 127.0.0.1 --port 6379
```

---

[← 第 6 篇：驯服热点倾斜、分布式事务与 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md) | [系列目录](README.md) | [第 8 篇：全文检索与 HNSW 向量引擎 →](08-search-and-hnsw-vector-engine.md)
