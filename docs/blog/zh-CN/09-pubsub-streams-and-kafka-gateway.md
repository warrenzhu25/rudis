> **语言：** [English](../09-pubsub-streams-and-kafka-gateway.md) | **中文**

# 第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka `9092`（分块 NVMe/S3 分层）

*《[Rudis 内部原理](README.md)》系列第 9 篇。*

现代后端往往要同时维护两套有状态消息集群：用 Redis/Valkey 跑亚毫秒级 Pub/Sub 与 Streams，再额外维护一套 Kafka、Redpanda 或 Apache Iggy 承接持久化分区日志。但揭开底层看，**Rudis 跑的本就是与 Apache Iggy / Redpanda 同源的 shared-nothing、thread-per-core `monoio`（`io_uring`）运行时**（基于 Linux 异步 I/O 环形队列接口的 Rust 异步运行时）——自带 **`SO_REUSEPORT`** 入口（允许每个核心在同一端口直接 `accept` 连接，消除中心接入瓶颈）、原生流引擎（`RudisStream`）、零自旋 **`BlockHub`** 长轮询唤醒（每 shard 的异步等待注册表，用协程而非 OS 线程挂起阻塞读请求）以及 **`O_DIRECT`** NVMe 分层存储（绕过操作系统 page cache 的直通磁盘 I/O）。

本篇将 **内存 Pub/Sub（1→100 扇出 `9.27M deliv/s`，4 核 `1.88M ops/s`）**、**持久化 Pub/Sub（`645K ops/s`，`20.2 MB` ΔRSS）**、**Redis Streams（`1.41M ops/s` `XADD`）**与**原生 Kafka `9092` 网关 + Apache Iggy 风格不可变分块 NVMe/S3 分层**串成一条完整技术主线——在同配置 4 核压测中，Rudis 在 **Produce（`1.33M msgs/s`，`1.14×`）与 Fetch（`1.55M msgs/s`，`1.63×`）上双杀官方 Apache Iggy `v0.10.0`**，同时 **RSS 内存低 `5.1×–8.4×`**。

---

## 1. 背景：为什么多核消息扇出与持久化日志很难兼得

把实时消息与流日志搬进 shared-nothing 多核架构，会立刻撞上两道硬墙：

1. **跨 Shard Pub/Sub 扇出难题：** 单线程 Redis 里 `PUBLISH` 只需查一张全局订阅表。但在 $N$ 核 shared-nothing 架构中，发布者在 Shard 0，订阅者却散落在 Shard 3 和 Shard 7。若每次发布都无条件广播到全部 $N$ 核，吞吐会随核数增长崩塌；若退回全局 `RwLock<HashMap>`，又会在每次命令上引发跨核缓存行抖动。
2. **整 Key 分层不适配追加日志：** 普通 KV 的 NVMe 分层把整个 key 当作单个对象下沉。但对追加写入的 Stream 或 Kafka 分区而言，要么整条日志永远赖在内存里直到 OOM，要么下沉后下一次 `XADD`/`Produce` 就被迫把整条日志重新读回内存。

Rudis 的解法分别是**分段无锁存在位图 + 流水线合并（squash）**，以及**不可变分块 NVMe/S3 分层日志**。

---

## 2. 架构设计：Pub/Sub、Streams、Kafka `9092` 与分块分层

### 2.1 Thread-per-Core Pub/Sub 与分片 Pub/Sub（`src/pubsub.rs`、`src/router.rs`）

每个 shard 的订阅表（线程局部的 `PubSubHub`，分别保存精确频道、通配符模式与分片频道）**100% 线程局部（`RefCell`，零锁）**。为了让发布者跳过根本没有订阅者的 shard，Rudis 维护一张极小的**分段原子存在位图（presence bitmask）**——由一组 64 位整数组成，若第 `i` 个 shard 在某哈希分段下存在活跃订阅者，则对应第 `i` 位为 `1`，发布者只需一次原子读即可跳过所有空闲核心：

```text
PUBLISH "orders:us" payload   （到达 Shard 0）
   │
   ├── 1. 对频道哈希 -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. 1 次原子读 u64: mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      假设 mask = 0b0000_1000_0001  （仅 Shard 0 和 Shard 7 有订阅者！）
   ├── 3. Shard 0 本地直接投递（Bytes 引用计数零拷贝）
   └── 4. 仅向 Shard 7 发送 SPSC 邮箱消息！
          （Shard 1–6 全程零唤醒！）
```

（跨核投递走无锁单生产者/单消费者 **SPSC 邮箱**环形队列。）对于 **Redis 7 分片 Pub/Sub（`SPUBLISH` / `SSUBSCRIBE`）**——把每个频道严格绑定到单个集群哈希槽（`CRC16(channel) % 16384`）而非全局广播——消息点对点直达**唯一归属 shard**，零位图扫描、零 `PSUBSCRIBE` 干扰。

### 2.2 `io_uring` 上的 Redis Streams（`src/table.rs`、`src/block.rs`）

每条 Stream key 归属唯一 shard，非阻塞 `XADD`/`XRANGE`/`XACK`/`XCLAIM` 全程在归属核无锁执行。阻塞式 `XREAD BLOCK` / `XREADGROUP BLOCK` 在 **`BlockHub`**（每 shard 的长轮询等待表）注册轻量异步通知句柄后，以 Monoio 协程挂起在各自的 `io_uring` 环上（**零 OS 线程开销**）。一旦 `XADD` 写入新条目，归属 shard 在微秒级精准唤醒等待协程。

### 2.3 原生 Kafka `9092` 网关与 Redis Stream 实时互通（`src/kafka/`）

```mermaid
flowchart LR
    KC["Kafka 客户端 (9092)<br/>Produce / Fetch / Consumer Groups"] --> KGW["Kafka 二进制网关<br/>Per-Shard SO_REUSEPORT"]
    RC["Redis 客户端 (6379)<br/>XADD / XREAD / XRANGE / XLEN"] --> RGW["RESP2/3 网关<br/>Per-Shard SO_REUSEPORT"]
    KGW -->|"__kafka:{topic}:{partition}"| SHARD["归属 Rudis Shard（单核无锁）"]
    RGW --> SHARD
    SHARD --> TAIL["热内存尾部（RudisStream）"]
    SHARD -->|"封存 >= 256 KB"| NVME["O_DIRECT NVMe 分层（ShardTierManager）"]
    NVME -->|"异步 PutObject"| S3["S3 / MinIO / R2 归档"]
    SHARD <-->|"max_wait_ms / XREAD BLOCK"| HUB["BlockHub（零自旋唤醒）"]
```

- **分区到 Shard 确定性绑定：** 每个 Kafka `(topic, partition)` 映射为 Stream key `__kafka:{topic}:{partition}`，该分区的所有 `Produce`、`Fetch`、`ListOffsets` 全部落在同一核无锁执行。
- **$O(1)$ Offset 映射：** Kafka 整数 offset（`0, 1, 2, ...`）直接映射为合法的 Redis `StreamId { ms: 0, seq: offset + 1 }`（`0-1`、`0-2`…），范围读取直接走 `BTreeMap::range`。
- **零自旋长轮询：** 带 `max_wait_ms > 0`（Kafka 协议等待新消息到达的长轮询超时参数）的 Kafka `Fetch` 直接复用 `BlockHub`，无论是 Kafka `Produce` 还是 Redis `XADD` 追加新消息都能瞬间唤醒等待中的消费者。
- **双协议实时互通与 `ConsumerGroup` 支持：** 9092 端口写入的消息可立刻在 6379 端口用 `XLEN`/`XRANGE` 读取；Kafka **`ConsumerGroup`（消费者组）**协议——负责在多个消费者之间分配分区并持久化消费进度（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`OffsetCommit`、`OffsetFetch`）——把 offset 存成标准 KV key（`__kafka_offset:{group}:{topic}:{partition}`），天然继承 RDB、AOF 与主从复制。**Kafka `RecordBatch v2`**（Kafka 标准线缆与落盘二进制容器，将多条消息与帧头、起始 `base_offset` 和校验和打包在一起）编解码与 **Castagnoli `CRC32C`** 校验全部原生 Rust 实现，零外部 Kafka crate 依赖。

### 2.4 不可变分块 NVMe 与 S3 分层（Streams / Kafka / 持久化 Pub/Sub）

借鉴 Apache Iggy 的分段日志模型，Rudis 的流引擎（`RudisStream`）将日志拆为两层：

- **热内存尾部（`entries`）：** 仅最新写入驻留 DRAM。
- **已封存冷分块（`sealed_chunks`）：** 活跃尾部达到 `stream_chunk_bytes`（默认 `256 KB`）时，排空最旧条目编码为紧凑不可变分块，经每 shard 的 NVMe 分层管理器（`ShardTierManager::stash_record`）异步写入 `io_uring` `O_DIRECT` 4 KB 对齐 extent（附 XXH3-64 校验和）。
- **透明冷读与空间回收：** Kafka `Fetch`（二分查找每个冷分块的 `first_offset`）和 Redis `XRANGE`/`XLEN` 透明拼接 NVMe 冷分块与热尾部。过期清理通过 Linux 原地打洞系统调用 `fallocate(FALLOC_FL_PUNCH_HOLE)` 回收本地磁盘块，并在开启 `--s3-snapshot-uri` 时异步触发 S3 `DELETE`。**持久化 Pub/Sub** 直接复用同一套分块 NVMe 引擎，实现低内存持久化发布。

---

## 3. 性能优化实战：`perf` 与热路径逐项攻坚

### 3.1 Pub/Sub 流水线合并（`6740198`）

优化前，Rudis 在无订阅者 `PUBLISH` 上已达 `3.38M ops/s`，但 **1→100 扇出**仅 `2.66M deliv/s`（落后 Dragonfly 的 `6.14M`），**64ch/64sub `PUBLISH`** 仅 `394K ops/s`。

`perf record -e task-clock:u` 揪出元凶：**超过 22% CPU** 耗在跨线程 `flume` 响应通道与 `io_uring` 事件循环挂起（`IoUringDriver::inner_park`）。原来 `PUBLISH` 和 `SPUBLISH` 尚未接入 Rudis 的流水线合批层（`src/connection/squash.rs`，按目标 shard 聚合流水线命令），导致 P8/P16 流水线里的每条 `PUBLISH` 都在逐条走跨核 `flume` 往返，未能合并为单次跨核批消息（`ShardMessage::Batch`），订阅端 socket 也无法合并写入。

```text
优化前（未合并的 P8/P16 PUBLISH 流水线）：
  发布连接 ──► cmd 1 ──► Router::publish ──► flume send/await（每条唤醒一次）
          ──► cmd 2 ──► Router::publish ──► flume send/await（22% CPU 烧在 flume！）

优化后（合并进 remote_batches + BatchResponder）：
  发布连接 ──► [cmd 1..16] ──► squash.rs 按 presence_table 分组目标 shard
                           ──► 每个活跃 shard 仅 1 个 ShardMessage::Batch
                           ──► 无锁 BatchResponder + 订阅端合并为 1 次 io_uring write！
```

将 `Publish` / `Spublish` 接入 `squash.rs` 及其无锁 `BatchResponder`，并把连接 ID 与 RESP3 协议判断提至订阅者循环外后，**1→100 扇出暴涨 `3.48×` 至 `9.27M deliv/s`**（端到端 p99.9 延迟骤降 `−37.5%` 至 **`564 µs`**），**64ch/64sub `PUBLISH` 提升 `2.56×` 至 `1.01M ops/s`**，**`SPUBLISH` 提升 `2.15×` 至 `1.06M ops/s`**。

### 3.2 Kafka `9092`、持久化 Pub/Sub 与 S3 热路径优化

在与官方 Apache Iggy `v0.10.0` 对标压测过程中，我们定位并完成了六项核心热路径优化（覆盖 Kafka 编解码、冷读、S3 归档内存以及 WAL 落盘持久性）：

| 优化项 | 指标 | 优化前 | 优化后 | 提升 |
|---|---|---:|---:|---:|
| **1. 批量时间戳缓存**（`src/kafka/mod.rs`） | Produce (K msgs/s) | 662 | **967** | **+46.0%** |
| | Produce P99 (ms) | 3.69 | **0.91** | **−75.4%** |
| **2. `pread` 文件句柄缓存 + 4 槽分块 LRU**（`tiering.rs`） | 冷 Fetch (K msgs/s) | 604 | **773** | **+28.0%** |
| | 冷 Fetch P50 (ms) | 5.51 | **4.55** | **−17.4%** |
| **3. 硬件 SSE4.2 CRC32C + 零拷贝组帧**（`protocol.rs`） | Produce (M msgs/s) | 0.966 | **1.33** | **+37.6%** |
| | Fetch (M msgs/s) | 0.956 | **1.55** | **+61.9%** |
| **4. 持久化 Pub/Sub 并行跨核扇出**（`squash.rs`） | Durable `PUBLISH` (K ops/s) | 435 | **645** | **+48.2%** |
| | Durable `PUBLISH` P99 (ms) | 8.38 | **4.51** | **−46.2%** |
| **5. 4 Worker 并行 S3 上传池**（`s3.rs`） | NVMe + S3 ΔRSS (MB) | 26.3 | **8.91** | **−66.1%** |
| | NVMe + S3 P99 (ms) | 2.92 | **2.27** | **−22.4%** |
| **6. Raw RecordBatch v2 +「WAL 即冷段」**（`log.rs`，`wal=none → write`） | Produce (M msgs/s) | 1.33 | **3.00** | **2.26×** |
| | Fetch (M msgs/s) | 1.55 | **3.63** | **2.34×** |

这些优化在 Kafka 热路径上环环相扣：

- **零拷贝解析与硬件校验：** 批量时间戳缓存消除了逐条取系统时钟的开销；每 shard 缓存 `pread()` 文件句柄（`pread` 是按显式偏移读取文件的 POSIX 系统调用，无需移动共享文件游标也无需加锁）替代了反复 `open()`/`close()`；零拷贝切片（`Bytes::slice_ref`，直接引用网络收包缓冲区而不重新分配）与硬件 **SSE4.2 `CRC32C`** 指令（`_mm_crc32_u64`）消除了逐条拷贝与软件校验瓶颈。
- **Raw `RecordBatch v2` 直通 +「WAL 即冷段」（`src/kafka/log.rs`）：** **WAL（预写日志，Write-Ahead Log）** 是磁盘上的追加式持久化日志——在 `write` 模式下通过单次向量写系统调用 `writev()`（一次把帧头与载荷合并写出，免拷贝）刷进 OS page cache（进程崩溃不丢数据，对齐 Apache Iggy 默认模式）；在 `fdatasync` 模式下每批额外执行 `fdatasync()` 强制落盘到物理 SSD（机器断电不丢数据）。Rudis 不再把每条 Kafka 消息拆包再二次编码写入分层文件，而是只做一次 `CRC32C` 校验，原地回填 8 字节 **`base_offset`**（该批次的起始分区偏移，位于帧头 `[0..8]`，恰好落在 CRC 覆盖范围 `[21..]` 之外，校验和无需重算），单次 `writev()` 写入每分片 WAL；热尾超限时直接把内存字节淘汰为 24 字节 WAL 指针（**`WalBatchRef`**，记录文件偏移与长度），**零二次写盘**；冷读直接通过 `pread()` 透传 socket；重启自动扫描恢复并截断断电撕裂尾帧。
- **主流第三方 SDK 与生产级运维能力：** 默认开箱即用的 Go Kafka SDK `franz-go v1.22.4` 零特殊参数全链路通过，涵盖 **KIP-511** `ApiVersions` 协商、**`InitProducerId`**、LZ4 压缩、**KIP-345** 静态成员（`group.instance.id` 滚动重启零 Rebalance）+ `cooperative-sticky` 优先协商，以及 Kafka 4.0 **KIP-848** 服务端协调 `ConsumerGroupHeartbeat`（API Key 68）。每分片滚动 WAL（默认 `64 MiB`）封存后自动异步归档 S3 并落盘冷段清单，支持 `retention_bytes` 无写放大 `unlink` 回收与 `KDEL` 删除墓碑（重启防复活）、单帧多分区并行跨核扇出（$O(1)$ RTT），以及不可变冷段无锁跨核直读（读热点扇出线性扩展到全核）。

---

## 4. 经验总结与权衡

1. **分段存在位图以极低误报换取零锁。** 两个不相关频道偶尔可能哈希到同一位，最多多做一次空操作检查，**绝不丢消息**（零漏报）。
2. **批合并永远胜过单条微调。** 无论是 Pub/Sub 流水线合并（`3.48×` 扇出）还是 Kafka 原地组帧（`+61.9%` Fetch），最大收益都来自跨批次摊薄系统调用、跨核唤醒与内存分配。
3. **Kafka 网关的适用边界与「WAL 即冷段」复盘：** Rudis 原生 Kafka `9092` 网关面向单节点及主从复制的 Redis+Kafka 融合场景，不追求替代数百 TB 级别的多节点 Raft/KRaft 分布式集群。初版 WAL 在 4 KB 大包持久写上曾落后 Iggy `1.47×`（`196K` vs. `288K msgs/s`），根因是同一份大包先写 WAL 又封段进 `O_DIRECT` 分层文件造成了双写放大；将 WAL 直接统一为冷段（24 字节 `WalBatchRef` + 直接 `pread`，零二次写盘）后，4 KB 持久写 Produce 直接暴涨 **`+85.6%`** 达 `364K msgs/s`（与 Iggy 持平），同时总 RSS 压低至 **`28.0 MB`**（比 Iggy 低 `9.20×`）。对于服务级或边缘侧事件总线，Rudis 已能将两套集群直接收敛为一个二进制。
4. **跨分片 `XREAD BLOCK` 的取舍：** 阻塞监听跨 shard 的多条 Stream 时，会在涉及的 shard 上各挂一个轻量等待句柄并在首次唤醒时取消其余句柄——以极小的登记开销换取独立 Stream 的全核并行吞吐。

---

## 5. 基准测试与复现

全部 4 核 Kafka、Pub/Sub 与 Streams 数据来自 `docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`（32 物理核 Linux VM，服务端绑定 4 物理核，客户端绑定独立核）；8 核扇出数据来自 `docs/benchmarks/pubsub.md`。

### 5.1 Rudis Kafka（`9092`）vs. 官方 Apache Iggy `v0.10.0`（同口径持久性对测，4 核，4 分区）

**场景 A — 小消息（`200K × 256 B`，100 条/批，同口径 WAL 持久性对比）：**

| 引擎与模式 | Produce (M msgs/s) | Produce 带宽 (MB/s) | Produce P50 (ms) | Fetch (M msgs/s) | Fetch 带宽 (MB/s) | Fetch P50 (ms) | RSS (MB) | Fetch 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0（`wal=none`）** | 1.93 | 471 | **0.078** | 2.22 | 543 | 0.099 | 56.1 | **2.22×** |
| **Rudis 0.2.0（`wal=write`，对齐 Iggy）** | **3.00** | **732** | 0.114 | **3.63** | **886** | **0.072** | 26.8 | **3.63×** |
| **Rudis 0.2.0（`wal=fsync`，每批落盘）** | 2.58 | 631 | 0.115 | 2.91 | 710 | 0.110 | **26.6** | **2.90×** |
| **Apache Iggy `v0.10.0`（默认 WAL）** | 1.41 | 360 | — | 1.00 | 256 | — | 250 | 1.00× |

在对齐 OS 缓存 WAL 持久性（`--kafka-wal-sync write`）后，Rudis 领先 Apache Iggy `v0.10.0` **Produce `2.13×`**、**Fetch `3.63×`**，且总 RSS 低 **`9.33×`**。即便开启最严苛的每批 `fdatasync()` + 崩溃恢复（`--kafka-wal-sync fsync`），Rudis 依然以 **Produce `1.84×` / Fetch `2.90×`** 跑赢 Iggy 的默认 WAL 模式。

**场景 B — 大消息与冷盘 NVMe 回放（`60K × 4 KB` ≈ `245 MB` 原始载荷，50 条/批）：**

| 引擎与模式 | Produce (K msgs/s) | Produce 带宽 (GB/s) | Produce P50 (ms) | 冷 Fetch (K msgs/s) | Fetch 带宽 (GB/s) | Fetch P50 (ms) | RSS (MB) | Fetch 提升 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.2.0（`wal=none`）** | 275 | 1.07 | **0.287** | 367 | 1.43 | 0.268 | 67.7 | **1.29×** |
| **Rudis 0.2.0（`wal=write`，零拷贝 WAL 即冷段）** | **398** | **1.55** | 0.417 | **601** | **2.35** | **0.255** | **30.8** | **2.11×** |
| **Apache Iggy `v0.10.0`（默认 WAL）** | 343 | 1.40 | — | 285 | 1.17 | — | 209 | 1.00× |

结合零拷贝 `Bytes::try_into_mut()` 原地回填 `base_offset` 与「WAL 即冷段」消除双写后，Rudis 在 4 KB 持久写 Produce 上**反超 Apache Iggy `v0.10.0` `1.16×`（`398K` vs. `343K msgs/s`）**，冷盘 Fetch 领先 **`2.11×`（`2.35` vs. `1.17 GB/s`）**，且 245 MB 全量数据仅占 **`30.8 MB` RSS（内存低 `6.79×`）**！

开启 S3 归档（`nvme_plus_s3_4_workers`）后，Rudis 仍维持 **`439K msgs/s`**（p50 `0.66 ms`、p99 `2.27 ms`），并发上传 424 个分块（`62.4 MB`）且 `ΔRSS` 仅 **`8.91 MB`**。

### 5.2 内存 Pub/Sub、持久化 Pub/Sub 与 Streams（4 核，64 频道/流，128 B）

| 负载与指标（`memtier` `-t 4 -c 16 -P 16`） | Rudis 0.1.0 | Valkey 9.2 | Dragonfly v2.1 | 提升（对比 Valkey） |
|---|---:|---:|---:|---:|
| **内存 `PUBLISH` (M ops/s)** | **1.88** | 1.20 | 1.72 | **1.57×** |
| **内存 `PUBLISH` P99 (ms)** | **1.15** | 2.13 | 1.34 | **−46.0%** |
| **持久化 `PUBLISH` (K ops/s)** | **645** | 不支持 | 不支持 | — |
| **持久化 `PUBLISH` P99 (ms)** | **4.51** | 不支持 | 不支持 | — |
| **持久化 `PUBLISH` ΔRSS (MB)** | **20.2** | 不支持 | 不支持 | — |
| **Stream `XADD` (K ops/s)** | **983** | 488 | 943 | **2.01×** |
| **Stream `XADD` ΔRSS (MB)** | — | 434 | 830 | — |

持久化 `PUBLISH` 在 6 秒内将 **3.87M 条消息**落盘 NVMe，仅消耗 **`20.2 MB` ΔRSS**——内存比 Valkey `XADD` 低 **`21.5×`**，比 Dragonfly `XADD` 低 **`41.2×`**。

### 5.3 8 核 Pub/Sub 扇出与 Streams（`docs/benchmarks/pubsub.md`、`subsystems.md`）

| 负载（8 物理核） | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | 提升（对比 Valkey） |
|---|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`，P16 (M ops/s)** | **3.55** | 0.854 | 1.82 | **4.16×** |
| **1→100 扇出，P8 (K ops/s)** | **104** | 34.9 | 63.1 | **2.98×** |
| **1→100 扇出投递，P8 (M deliv/s)** | **9.27** | 3.10 | 6.25 | **2.99×** |
| **1→100 端到端 P99.9 延迟 (ms)** | **0.564** | 0.961 | 1.07 | **−41.3%** |
| **64ch/64sub `PUBLISH`，P16 (M ops/s)** | **1.01** | 0.558 | 0.481 | **1.81×** |
| **64ch/64sub `SPUBLISH`，P16 (M ops/s)** | **1.06** | 0.567 | 0.513 | **1.87×** |
| **Streams `XADD`，P16 (M ops/s)** | **1.41** | 0.322 | 1.13 | **4.38×** |
| **Streams `XREAD`，P16 (M ops/s)** | **0.894** | 0.189 | 0.250 | **4.73×** |

### 本地复现

```bash
cargo build --release --example kafka_bench
# 启动 Rudis：Redis (6379) + Kafka (9092) + 同口径 WAL 持久性 + NVMe 分块分层
./target/release/rudis --threads 4 --kafka-port 9092 --kafka-wal-sync write --dir /mnt/nvme/rudis --aof false
# 运行原生 Rust Kafka Produce + Fetch 压测（4 分区 x 500 批 x 100 条 x 256 B）
./target/release/examples/kafka_bench 127.0.0.1:9092 4 500 100 256
# 运行 4 KB 冷盘 NVMe 回放压测（约 245 MB 原始载荷）
./target/release/examples/kafka_bench 127.0.0.1:9092 4 300 50 4096
# 运行 Pub/Sub 扇出压测
python3 scripts/benchmark_pubsub.py
```

---

[← 第 8 篇：全文检索与 HNSW 向量引擎](08-search-and-hnsw-vector-engine.md) | [系列目录](README.md) | [第 10 篇：自适应调优与灰故障自愈 →](10-autotune-and-gray-failure-self-healing.md)
