> **语言：** [English](../07-nvme-tiering-and-ai-kv-cache.md) | **中文**

# 第 7 篇：超越内存 — Per-Shard NVMe 分层存储与 AI KV-Cache 卸载

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

> 对照代码阅读：源码导读[第 8 章](../../source-guide/08-nvme-tiering-s3-and-kafka-gateway.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景：为什么纯内存扛不住，以及为什么不能靠 OS Swap

过去十几年里，Redis 的典型负载非常规整：几百万个几十字节的小 key（会话、限流计数器、排行榜），稳稳装在服务器物理内存（DRAM）里。但两类现代业务彻底打破了这个假设：

1. **大模型推理的 KV-Cache 卸载**：在运行 **vLLM + LMCache** 的推理集群里，长提示词（prompt）在预填充阶段算出的注意力缓存（**KV-Cache**）非常大，单个张量块往往就有 1–4 MiB。为了不让多台推理节点重复计算同一段前缀，LMCache 用标准的 Redis `SET`/`GET` 共享这些大块张量，GPU 显存和主机内存很快就不够用了。
2. **海量冷长尾的特征库与会话缓存**：业务总容量往往高达数 TB，但真正高频访问的热数据只占很小一部分。按硬件经济学来看，每 GB 物理内存的采购成本大约是企业级 NVMe 固态硬盘（SSD）的十到二十倍，而现代 NVMe 盘已经能提供每秒数 GB 的顺序带宽与微秒级延迟。

既然内存贵、NVMe 便宜，为什么不直接依赖操作系统的 **Linux Swap**（虚拟内存交换分区）把冷数据换到 SSD 上？对于 Thread-per-Core 内存数据库而言，OS Swap 是灾难性的：

1. **同步缺页中断连坐全核**：一旦访问到被换出到磁盘的内存页，操作系统会挂起整条工作线程去等 SSD 返回。在 Thread-per-Core 引擎里，卡死一条线程等于把复用在这颗核心上的成千上万条热内存连接全部拖死。
2. **操作系统 Page Cache 变相双倍占内存**：如果应用用普通文件读写去下沉冷数据，Linux 内核会把这些刚写进磁盘的「冷」数据又顺手缓存在操作系统的 **Page Cache**（内存页缓存）里——省出来的内存转一圈又被内核吃回去了。
3. **4 KiB 块对齐带来的写放大**：绕过 Page Cache 需要打开 **`O_DIRECT`**（直接磁盘 I/O）标志，但硬件要求每次读写必须按 4 KiB 磁盘块对齐。把一个几百字节的小冷值单独写进 4 KiB 块里，会白白浪费绝大部分 SSD 空间与擦写寿命。

| 方案对比 | 纯内存（Valkey / Redis） | 操作系统 Swap | Dragonfly 分层存储 | Rudis Per-Shard NVMe 分层 |
|---|---|---|---|---|
| **容量与成本** | 受限于昂贵 DRAM | 可扩展至 SSD | 可扩展至 SSD | 可扩展至每核私有 NVMe 文件 |
| **热连接隔离性** | 无磁盘阻塞 | 缺页中断卡死整条工作线程 | 异步 `io_uring` 隔离 | **每核私有 `io_uring` + `O_DIRECT` 零阻塞** |
| **小冷值写放大控制** | 无 | 按 4 KiB 整页换入换出 | 分页打包 | **`SmallBins` 4 KiB 聚合打包 + Direct Extents** |
| **防晋升抖动与读风暴** | 无 | 颠簸（thrashing）严重 | 水位控制 | **60%/80% 双水位滞回 + 单飞读合并 + 流式直出** |

---

## 2. 架构设计：把 Shared-Nothing 一路延伸到 NVMe

配置 `--maxmemory` 和 `--tier-path` 后，Rudis 把第 1 篇“各核不共享数据”的原则从网络和内存延伸到了固态硬盘（`src/tiering.rs`）：每个工作核打开一个自己的 NVMe 数据文件，内部有两个只属于本线程的组件：

- **`ShardTierManager`**：管理冷数据文件、打包好的页和磁盘上的连续区间（extent）；
- **`OpManager`**：跟踪正在进行的异步磁盘请求，并合并重复的请求。

全程没有共享的磁盘锁。

```text
  Shard 工作线程（独占 1 个物理核、1 个私有 io_uring 环）
  ──────────────────────────────────────────────────────────────────────────
  热 Key GET ──► RudisFlatTable（内存）──► CompactStr ──► 立即返回（绝不碰盘）

  冷 Key GET ──► RudisFlatTable（内存）──► TieredPointer（文件偏移 + 长度）
                        │
                        ▼ OpManager::read_page_coalesced（单飞 4 KiB 读合并）
                  非阻塞 io_uring O_DIRECT 读请求
                        │
                        ▼ 本核私有 NVMe 文件
                        ├── SmallBins（<= 2 KiB 小冷值打包进 4 KiB 对齐页）
                    └── Direct Extents（> 2 KiB 大值 / 1–4 MiB KV-Cache 直接多页落盘）
                        │
                        ▼ io_uring 完成返回（等待期间同核其他热连接照常高速服务）
                  内存 < 80%？  ──► 提回内存 + 返回客户端
                  内存 >= 80%？ ──► streaming_reads：直出 socket（不再提回内存）
```

### 2.1 `SmallBins` 与 Direct Extents：大小值分道扬镳

Rudis 以 2 KiB 作为分界线处理下沉的冷值：
- **小冷值（`<= 2 KiB`）**：先聚合进内存里的 4 KiB 暂存页（`ActiveBin`），加上 `TIER` 魔数头后一次性按 `O_DIRECT` 对齐刷盘，既保住 SSD 空间利用率，又大幅摊薄磁盘 IOPS。
- **大冷值（`> 2 KiB`，例如 1–4 MiB 的 AI KV-Cache 张量块）**：绕过打包缓冲，直接作为多页对齐的连续磁盘区间（Direct Extent）落盘，零额外拷贝。

值写到 NVMe 后，key 仍然留在内存的哈希表 `RudisFlatTable` 里，原来存值的 16 字节换成一个磁盘指针 `TieredPointer`（记录文件偏移和长度）。所以 `EXISTS`、`TTL`、`EXPIRE`、`SCAN` 这些只看元数据的操作仍然完全在内存里完成，只有真正读取值的时候才发起异步读盘。`DEL`/`UNLINK` 把对应的磁盘块标记为废弃，交给后台在文件里“打洞”回收；`BGSAVE` 会自动把冷值读回来，写出标准的 RDB 文件，保证备份可以拿到别处用。

### 2.2 `OpManager`：单飞读合并与下沉背压

如果几百个并发客户端同时请求落在同一个 4 KiB 打包页里的冷 key，朴素实现会向磁盘发起几百次重复读盘，白白打爆 SSD IOPS 和内存缓冲区。`OpManager` 用两个机制同时守住读写两端的稳定性：

- **同一页只读一次（`read_page_coalesced`）**：按对齐后的页偏移记录正在进行的读请求。只有第一个到达的协程向 `io_uring` 提交读盘，其他同时要读这一页的协程排在同一个等待队列里；读完后，通过本线程的引用计数缓冲区（`Rc<Vec<u8>>`）共享结果。不会重复读盘，也不会重复分配缓冲区。
- **在途下沉背压（`pending_stash_bytes`）**：实时统计尚未落盘的在途写入字节数，单分片超过 16 MiB 上限即触发背压，防止后台冷降打满 `io_uring` 提交队列或撑爆 DMA 内存。

### 2.3 双水位防抖动与 `streaming_reads`

朴素分层存储最容易掉进**晋升抖动（promotion thrashing）**的恶性循环：内存一直顶在上限边缘，每次冷 `GET` 把数据提回内存，就会顶破上限并立刻逼着引擎把另一个 key 踢去磁盘——把纯读请求活生生变成了「一读一写」的磁盘风暴。

Rudis 用两条分离的水位线彻底解耦「下沉」与「提回」：
1. **温和下沉水位（默认 60%）**：全局内存越过该水位时，后台平滑启动冷降，提前留出充裕缓冲带。
2. **停止提回水位（默认 80%）**：一旦全局内存越过该水位，冷 `GET` 自动切换为 **`streaming_reads`** 模式——数据从 NVMe 读出后直接流式写回客户端 socket，**不再提回内存**。热工作集稳如磐石，大规模冷扫描绝不会触发驱逐风暴。

### 2.4 面向 vLLM / LMCache 的大值零拷贝通路

对 1–4 MiB 的 KV-Cache 张量块，Rudis 还做了两项针对大值的优化：

- 超过共享阈值的值，存进带引用计数的共享缓冲区（`CompactStr::Shared(Box<Bytes>)`）。`GET`、`BGSAVE` 和主从复制都直接复用它，不再有几 MB 的 `memcpy` 造成的延迟尖峰；
- 内存层满了之后，这些大块以多页对齐的“直接区间”（Direct Extent）写到 NVMe，形成内存（L2）加 NVMe（L3）的两级缓存。

---

## 3. 核心优化：跨核无锁全局 `maxmemory` 记账

在 shared-nothing 引擎中，`maxmemory` 是一个**全局**内存上限，但每次 `SET` 绝不可能发跨核消息去汇总所有核心的内存。更棘手的是：连接接入核分配的缓冲区，往往在数据归属核被覆盖释放，导致单个核心的净分配字节数甚至可以是**负数**！

Rudis 在 `src/tiering.rs` 中用每核独占一条 64 字节 CPU 缓存行（通过 `CachePadded` 隔离，彻底消除核间缓存行伪共享）的原子结构数组，实现了 O(1)、无锁、零漂移的全局内存记账：

```rust
// src/tiering.rs — 每个核心独占一条 64 字节缓存行，避免跨核更新引发伪共享
pub struct ShardRealMem {
    /// 本核心累计分配减去释放的净字节数。
    /// 当其他核心分配的内存被本核心释放时，该值可以为负，汇总全核后恰好抵消。
    pub net: AtomicI64,
    /// 本核心哈希表内已腾出、可立即复用的空洞与冗余字节；
    /// 扣除该值后，冷降或驱逐释放的额度立刻生效，不必干等 jemalloc 异步归还脏页。
    pub slack: AtomicI64,
}
```

每个核心只在批写入与周期维护时更新自己的缓存行。计算全局内存时，把所有核心的 `net - slack` 求和，加上周期对齐底层 `jemalloc` 统计的修正项，再扣掉待刷盘的 AOF 缓冲，任意核心都能无锁瞬间拿到精确的全局水位——而且冷数据一旦下沉到 NVMe，腾出的内存额度**立刻生效**。

---

## 4. 两个深度工程教训

### 教训 1：不扣除分配器空洞（`slack`），会在高速下沉时触发误驱逐风暴

初版记账只统计了 `jemalloc` 报告的活跃分配字节数。在高速持续写入同时疯狂向 NVMe 下沉冷数据的压测里，我们发现明明已经把大量冷数据写进了磁盘，内存水位却迟迟不降，反而触发了恐慌性的热数据驱逐。

根因在于底层分配器的延迟衰减机制：冷值虽然已经从哈希表释放，但 `jemalloc` 会先把这些空闲页留在内部缓存里延迟归还给操作系统，导致全局分配统计滞后于真实可用空间。引入上面的 `slack` 扣除项后，冷降与驱逐释放出的可复用空间立刻反映到水位计算中，彻底消除了误驱逐风暴。

### 教训 2：在混合冷热负载下，读合并与防抖动比裸盘带宽更重要

压测现代 NVMe SSD 时我们很快意识到：裸盘的顺序带宽很少是第一瓶颈，真正把尾延迟拖爆的，是高并发对同一 4 KiB 页的重复 `O_DIRECT` 读盘，以及在内存上限边缘来回「下沉—提回—再驱逐」的晋升抖动。

通过 `OpManager` 的单飞读合并把并发同页读压成单次磁盘请求，再用双水位滞回的 `streaming_reads` 切断高水位下的无意义提回，混合读写下的尾延迟立刻腰斩：

```rust
// src/tiering.rs — 双水位滞回决策：高水位下冷读直接流式返回，绝不触发晋升抖动
let should_promote = global_mem_pct < config.upload_threshold_pct;
if should_promote {
    // 内存尚有充足余量（< 80%）：将刚从 NVMe 读出的冷值提回热内存表
    local_db.promote_from_nvme(key, value.clone());
}
// 内存吃紧（>= 80%）时走 streaming_reads：直接写出给客户端 socket，热工作集纹丝不动
write_resp_bulk(conn_buf, &value);
```

---

## 5. 基准测试与坦诚权衡

### 5.1 测试环境与配置

| 配置项 | 参数 |
|---|---|
| 硬件规格 | 32 物理核 Linux 虚拟机 + NVMe SSD |
| 分层压测配置 | 服务端绑定 4 物理核、`maxmemory = 1,024 MB`，写入 `350K × 4 KB`（`1.43 GB` 数据集）强制持续触发 NVMe 下沉与冷读 |
| KV-Cache 压测配置 | `4 MiB SET` 对比 Valkey；`1 MiB KV-Cache` 使用 `examples/lmcache_bench/kv_cache_bench.py`（8 并发线程） |

### 5.2 内存压力下 NVMe 分层存储对比（Rudis vs. Dragonfly `v2.1`）

原始结果见 `docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`。

| 负载类型（`350K × 4 KB`，4 核） | Rudis 吞吐 (K/s) | Dragonfly 吞吐 (K/s) | Rudis 带宽 (GB/s) | Dragonfly 带宽 (GB/s) | Rudis P99 (ms) | Dragonfly P99 (ms) | 吞吐提升 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `SET`（活跃 NVMe 下沉） | **352** | 217 | **1.39** | 0.856 | — | — | **1.63×** |
| `GET`（分层冷读） | **354** | 158 | **1.40** | 0.625 | **5.54** | 12.9 | **2.24×** |
| `MIX 1:1`（混合 `SET`/`GET`） | **414** | 146 | **1.63** | 0.578 | **7.81** | 14.3 | **2.83×** |

### 5.3 vLLM / LMCache AI KV-Cache 吞吐实测

| 压测场景 | Rudis 带宽 (GB/s) | 对比基线 / 延迟 | 提升 / 说明 |
|---|---:|---:|---:|
| `4 MiB SET` 写入带宽 | **5.26** | Valkey `5.03 GB/s` | **1.05×** |
| `1 MiB KV-Cache SET`（8 并发线程） | **2.77** | P50 `1.80 ms` | LMCache 模拟写入 |
| `1 MiB KV-Cache GET`（8 并发线程） | **2.31** | P50 `2.39 ms` | LMCache 模拟读取 |

生产环境 L2（RAM）+ L3（NVMe）容量规划与 Kubernetes 部署指南详见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

### 5.4 坦诚权衡：Key 留内存、仅 Value 下沉的适用边界

Rudis 选择把所有 key 与元数据常驻内存、仅把 value 下沉到 NVMe。这换来了两大优势：元数据命令永远不碰盘，且冷读只需一次内存查表就能拿到精确的磁盘偏移与长度，一次磁盘 I/O 即可读回。

它的现实边界在于 **value 的平均体积**：当平均 value 达到数百字节乃至数 MiB（例如特征向量、文档缓存、AI KV-Cache）时，分层存储能带来数倍乃至十倍的成本节省；但如果整个数据库装的都是极小的几字节计数器，key 元数据本身依然会占据绝大部分内存，此时分层下沉的边际收益就非常有限。

### 5.5 本地复现

```bash
cargo build --release
# 以 1 GB 内存上限 + NVMe 分层启动 Rudis
./target/release/rudis --threads 4 --maxmemory 1024mb --tier-path /mnt/nvme/rudis
# 运行零依赖 1 MiB vLLM/LMCache KV-Cache 压测
python3 examples/lmcache_bench/kv_cache_bench.py --host 127.0.0.1 --port 6379
```

---

[← 第 6 篇：驯服热点倾斜、分布式事务与 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md) | [系列目录](README.md) | [第 8 篇：全文检索与 HNSW 向量引擎 →](08-search-and-hnsw-vector-engine.md)
