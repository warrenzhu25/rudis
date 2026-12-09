> **语言：** [English](../09-pubsub-streams-and-kafka-gateway.md) | **中文**

# 第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka `9092`（分块 NVMe/S3 分层）

*《[Rudis 内部原理](README.md)》系列第 9 篇。*

现代后端往往要同时维护两套有状态消息集群：用 Redis/Valkey 跑亚毫秒级 Pub/Sub 与 Streams，再额外维护一套 Kafka、Redpanda 或 Apache Iggy 承接持久化分区日志。但揭开底层看，**Rudis 跑的本就是与 Apache Iggy / Redpanda 同源的 shared-nothing、thread-per-core `monoio`（`io_uring`）运行时**——自带 `SO_REUSEPORT` 入口、完整的 `RudisStream` 引擎、零自旋 `BlockHub` 唤醒以及 `O_DIRECT` NVMe 分层存储。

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

每个 shard 的订阅表（`PubSubHub.channels`、`.patterns`、`.shard_channels`）**100% 线程局部（`RefCell`，零锁）**。为了让发布者跳过根本没有订阅者的 shard，Rudis 维护一张极小的**分段原子存在位图**：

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

对于 **Redis 7 分片 Pub/Sub（`SPUBLISH` / `SSUBSCRIBE`）**，频道严格绑定到单个哈希槽（`CRC16(channel) % 16384`），点对点直达**唯一归属 shard**，零位图扫描、零 `PSUBSCRIBE` 干扰。

### 2.2 `io_uring` 上的 Redis Streams（`src/table.rs`、`src/block.rs`）

每条 Stream key 归属唯一 shard，非阻塞 `XADD`/`XRANGE`/`XACK`/`XCLAIM` 全程在归属核无锁执行。阻塞式 `XREAD BLOCK` / `XREADGROUP BLOCK` 在 `BlockHub` 注册轻量异步通知句柄后，以 Monoio 协程挂起在各自的 `io_uring` 环上（**零 OS 线程开销**）。一旦 `XADD` 写入新条目，归属 shard 在微秒级精准唤醒等待协程。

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
- **零自旋长轮询：** 带 `max_wait_ms > 0` 的 Kafka `Fetch` 直接复用 `BlockHub`，无论是 Kafka `Produce` 还是 Redis `XADD` 追加新消息都能瞬间唤醒等待中的消费者。
- **双协议实时互通与消费者组：** 9092 端口写入的消息可立刻在 6379 端口用 `XLEN`/`XRANGE` 读取；消费者组协议（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`LeaveGroup`、`OffsetCommit`、`OffsetFetch`）把 offset 存成标准 KV key（`__kafka_offset:{group}:{topic}:{partition}`），天然继承 RDB、AOF 与主从复制。RecordBatch v2 编解码与 Castagnoli CRC32C 全部原生 Rust 实现，零外部 Kafka crate 依赖。

### 2.4 不可变分块 NVMe 与 S3 分层（Streams / Kafka / 持久化 Pub/Sub）

借鉴 Apache Iggy 的分段日志模型，`RudisStream` 将日志拆为两层：

- **热内存尾部（`entries`）：** 仅最新写入驻留 DRAM。
- **已封存冷分块（`sealed_chunks: Vec<SealedStreamChunk>`）：** 活跃尾部达到 `stream_chunk_bytes`（默认 `256 KB`）时，排空最旧条目编码为紧凑不可变分块（`TIER_TYPE_STREAM_CHUNK`），经 `ShardTierManager::stash_record` 异步写入 `io_uring` `O_DIRECT` 4 KB 对齐 extent（附 XXH3-64 校验和）。
- **透明冷读与空间回收：** Kafka `Fetch`（二分查找 `first_offset`）和 Redis `XRANGE`/`XLEN` 透明拼接 NVMe 冷分块与热尾部。过期清理对本地 NVMe 执行 `fallocate(FALLOC_FL_PUNCH_HOLE)` 并异步触发 S3 `DELETE`（开启 `--s3-snapshot-uri` 时）。**持久化 Pub/Sub** 直接复用同一套分块 NVMe 引擎，实现低内存持久化发布。

---

## 3. 性能优化实战：`perf` 与热路径逐项攻坚

### 3.1 Pub/Sub 流水线合并（`6740198`）

优化前，Rudis 在无订阅者 `PUBLISH` 上已达 `3.38M ops/s`，但 **1→100 扇出**仅 `2.66M deliv/s`（落后 Dragonfly 的 `6.14M`），**64ch/64sub `PUBLISH`** 仅 `394K ops/s`。

`perf record -e task-clock:u` 揪出元凶：**超过 22% CPU** 耗在 `flume` 响应通道与 `IoUringDriver::inner_park`。原来 `Command::Publish` 和 `Command::Spublish` 尚未接入 `src/connection/squash.rs`，导致 P8/P16 流水线里的每条 `PUBLISH` 都在逐条走跨核 `flume` 往返，订阅端 socket 也无法合并写入。

```text
优化前（未合并的 P8/P16 PUBLISH 流水线）：
  发布连接 ──► cmd 1 ──► Router::publish ──► flume send/await（每条唤醒一次）
          ──► cmd 2 ──► Router::publish ──► flume send/await（22% CPU 烧在 flume！）

优化后（合并进 remote_batches + BatchResponder）：
  发布连接 ──► [cmd 1..16] ──► squash.rs 按 presence_table 分组目标 shard
                           ──► 每个活跃 shard 仅 1 个 ShardMessage::Batch
                           ──► 无锁 BatchResponder + 订阅端合并为 1 次 io_uring write！
```

接入 `squash.rs` + `BatchResponder` 并将 `self_cid` / `has_resp3` 提至循环外后，**1→100 扇出暴涨 `3.48×` 至 `9.27M deliv/s`**（端到端 p99.9 延迟骤降 `−37.5%` 至 **`564 µs`**），**64ch/64sub `PUBLISH` 提升 `2.56×` 至 `1.01M ops/s`**，**`SPUBLISH` 提升 `2.15×` 至 `1.06M ops/s`**。

### 3.2 Kafka `9092`、持久化 Pub/Sub 与 S3 热路径优化

在与官方 Apache Iggy `v0.10.0` 对标压测过程中，我们定位并消除了四项核心热路径瓶颈（外加 S3 归档内存尖峰）：

| 优化项 | 优化前 | 优化后 | 收益 |
|---|---:|---:|---:|
| **1. 批量时间戳缓存**（`src/kafka/mod.rs`）— Kafka Produce | `662K msgs/s`（p99 `3.69 ms`） | **`967K msgs/s`**（p99 **`0.91 ms`**） | **`+46.0%` / p99 `−75.4%`** |
| **2. `pread` 文件句柄缓存 + 4 槽分块 LRU**（`tiering.rs`, `kafka/mod.rs`）— 冷 Fetch | `604K msgs/s`（p50 `5.51 ms`） | **`773K msgs/s`**（p50 **`4.55 ms`**） | **`+28.0%` / p50 `−17.4%`** |
| **3. 硬件 SSE4.2 CRC32C + `Bytes::slice_ref` 零拷贝解码 + 原地组帧**（`protocol.rs`, `kafka/mod.rs`）— Produce / Fetch | `966K` / `956K msgs/s` | **`1.33M`** / **`1.55M msgs/s`** | **Produce `+37.6%` / Fetch `+61.9%`** |
| **4. 持久化 Pub/Sub 并行跨核扇出**（`squash.rs`）— Durable `PUBLISH` | `435K ops/s`（p99 `8.38 ms`） | **`645K ops/s`**（p99 **`4.51 ms`**） | **`+48.2%` / p99 `−46.2%`** |
| **5. 4 Worker 并行 S3 上传池**（`s3.rs`）— NVMe + S3（424 块 / `62.4 MB`） | `ΔRSS 26.3 MB`（p99 `2.92 ms`） | **`ΔRSS 8.91 MB`**（p99 **`2.27 ms`**） | **内存 `−66.1%` / p99 `−22.4%`** |
| **6. Raw RecordBatch v2 直通 + 「WAL 即冷段」（`writev()` + 直接 `pread` + 启动崩溃恢复）**（`src/kafka/log.rs`）— 同口径 WAL Produce / Fetch | `1.33M` / `1.55M msgs/s`（`wal=none`） | **`3.00M`** / **`3.63M msgs/s`**（`wal=write`） | **Produce `2.26×` / Fetch `2.34×`（且开启 WAL 落盘！）** |

消除逐条取系统时钟、用 per-shard `pread` fd 缓存替代反复 `open()`/`close()`、把 RecordBatch v2 校验切到硬件 SSE4.2 `_mm_crc32_u64`，并最终将 **零反序列化 Raw RecordBatch v2 直通与「WAL 即冷段」彻底统一**（`src/kafka/log.rs`：`Produce` 仅做一次 SSE4.2 CRC32C 校验，原地回填不参与 CRC 的 `[0..8]` `base_offset`，单次 `writev()` 写入每分片 WAL；热尾超限时直接淘汰内存字节为 24 字节 `WalBatchRef` 指针，**零二次写盘**；冷读直接 `pread` 透传 socket；重启自动扫描恢复并截断断电撕裂尾帧），使 Rudis 在大小消息双场景下均正面跑赢或打平 Apache Iggy `v0.10.0`。实测默认开箱即用的第三方 Go Kafka SDK `franz-go v1.22.4`（含 KIP-511 `ApiVersions` 降级、`InitProducerId`、LZ4 压缩与完整 `ConsumerGroup` 生命周期）零特殊参数全链路通过。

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

| 引擎与持久性模式 | Produce 吞吐 | Fetch / Consume 吞吐 | 服务端 RSS |
|---|---:|---:|---:|
| **Rudis 0.2.0（`--kafka-wal-sync none`）** | **1.93M msgs/s**（`471 MB/s`，p50 `0.078 ms`） | **2.22M msgs/s**（`543 MB/s`，p50 `0.099 ms`） | **`56.1 MB`** |
| **Rudis 0.2.0（`--kafka-wal-sync write`，对齐 Iggy 默认 WAL）** | **3.00M msgs/s**（`732 MB/s`，p50 `0.114 ms`） | **3.63M msgs/s**（`886 MB/s`，p50 `0.072 ms`） | **`26.8 MB`** |
| **Rudis 0.2.0（`--kafka-wal-sync fsync`，每批 `fdatasync`）** | **2.58M msgs/s**（`631 MB/s`，p50 `0.115 ms`） | **2.91M msgs/s**（`710 MB/s`，p50 `0.110 ms`） | **`26.6 MB`** |
| **Apache Iggy `v0.10.0`（默认 OS 缓存 WAL）** | 1.41M msgs/s（`360 MB/s`） | 1.00M msgs/s（`256 MB/s`） | `250 MB` |

在对齐 OS 缓存 WAL 持久性（`--kafka-wal-sync write`）后，Rudis 领先 Apache Iggy `v0.10.0` **Produce `2.13×`**、**Fetch `3.63×`**，且总 RSS 低 **`9.33×`**。即便开启最严苛的每批 `fdatasync()` + 崩溃恢复（`--kafka-wal-sync fsync`），Rudis 依然以 **Produce `1.84×` / Fetch `2.90×`** 跑赢 Iggy 的默认 WAL 模式。

**场景 B — 大消息与冷盘 NVMe 回放（`60K × 4 KB` ≈ `245 MB` 原始载荷，50 条/批）：**

| 引擎与持久性模式 | Produce 吞吐 | 冷盘 Fetch 吞吐 | 服务端 RSS |
|---|---:|---:|---:|
| **Rudis 0.2.0（`--kafka-wal-sync none`）** | 257K msgs/s（`1.00 GB/s`，p50 `0.290 ms`） | 399K msgs/s（`1.56 GB/s`，p50 `0.266 ms`） | **`68.2 MB`** |
| **Rudis 0.2.0（`--kafka-wal-sync write`，WAL 即冷段）** | **364K msgs/s**（`1.42 GB/s`，p50 `0.460 ms`） | **586K msgs/s**（**`2.29 GB/s`**，p50 `0.318 ms`） | **`28.0 MB`** |
| **Apache Iggy `v0.10.0`（默认 OS 缓存 WAL）** | **364K msgs/s**（`1.49 GB/s`） | 319K msgs/s（`1.31 GB/s`） | `258 MB` |

「WAL 即冷段」消除双写后，Rudis 在 4 KB 持久写 Produce 上**打平 Apache Iggy `v0.10.0`（`364K` vs. `364K msgs/s`）**，冷盘 Fetch 领先 **`1.84×`（`2.29` vs. `1.31 GB/s`）**，且 245 MB 全量数据仅占 **`28.0 MB` RSS（内存低 `9.20×`）**！

开启 S3 归档（`nvme_plus_s3_4_workers`）后，Rudis 仍维持 **`439K msgs/s`**（p50 `0.66 ms`、p99 `2.27 ms`），并发上传 424 个分块（`62.4 MB`）且 `ΔRSS` 仅 **`8.91 MB`**。

### 5.2 内存 Pub/Sub、持久化 Pub/Sub 与 Streams（4 核，64 频道/流，128 B）

| 负载（`memtier` `-t 4 -c 16 -P 16`） | **Rudis 0.1.0** | **Valkey 9.2** | **Dragonfly v2.1** |
|---|---:|---:|---:|
| **内存 `PUBLISH`** | **1.88M ops/s**（p99 **`1.15 ms`**） | 1.20M ops/s（`2.13 ms`） | 1.72M ops/s（`1.34 ms`） |
| **持久化 `PUBLISH`（分块 NVMe）** | **645K ops/s**（p99 `4.51 ms`，**`20.2 MB` ΔRSS**） | 不支持 | 不支持 |
| **Stream `XADD`** | **983K ops/s** | 488K ops/s（`434 MB` ΔRSS） | 943K ops/s（`830 MB` ΔRSS） |

持久化 `PUBLISH` 在 6 秒内将 **3.87M 条消息**落盘 NVMe，仅消耗 **`20.2 MB` ΔRSS**——内存比 Valkey `XADD` 低 **`21.5×`**，比 Dragonfly `XADD` 低 **`41.2×`**。

### 5.3 8 核 Pub/Sub 扇出与 Streams（`docs/benchmarks/pubsub.md`、`subsystems.md`）

| 负载（8 物理核） | **Rudis 0.1.0** | **Valkey 8.1.9** | **Dragonfly v1.39** |
|---|---:|---:|---:|
| **无订阅者 `PUBLISH`（P16）** | **3.55M ops/s** | 854K ops/s | 1.82M ops/s |
| **1→100 扇出（P8）** | **104K ops/s（`9.27M deliv/s`）** | 34.9K ops/s（`3.10M deliv/s`） | 63.1K ops/s（`6.25M deliv/s`） |
| **1→100 端到端 p99.9 延迟** | **`564 µs`** | `961 µs` | `1.07 ms` |
| **64ch/64sub `PUBLISH` / `SPUBLISH`（P16）** | **1.01M / 1.06M ops/s** | 558K / 567K ops/s | 481K / 513K ops/s |
| **Streams `XADD` / `XREAD`（P16）** | **1.41M / 894K ops/s** | 322K / 189K ops/s | 1.13M / 250K ops/s |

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
