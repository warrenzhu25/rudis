> **语言：** [English](../09-pubsub-streams-and-kafka-gateway.md) | **中文**

# 第 9 篇：消息与流处理 — Thread-per-Core Pub/Sub、Streams 与原生 Kafka 网关

*《[Rudis 内部原理](README.md)》系列第 9 篇。*

> 对照代码阅读：源码导读[第 8 章](../../source-guide/08-nvme-tiering-s3-and-kafka-gateway.md)、[第 5 章](../../source-guide/05-collections-and-streams.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景扫盲：Redis Pub/Sub、Redis Streams 与 Kafka 到底有什么区别？

现代后端经常同时运维两套有状态消息系统：一边用 Redis/Valkey 跑亚毫秒级实时通知，另一边再维护一套 Kafka 或 Redpanda 集群承接持久化事件流。在深入 Rudis 的架构之前，先用大白话理清这三种消息模型的本质区别：

1. **Redis Pub/Sub（发布/订阅 — 发完即忘的“广播电台”）**：
   - 发布者往某个频道（channel）喊一嗓子，此刻在线的订阅者立刻收到；**不落盘、不持久化、没有历史回放**。如果某个消费者重启了三秒钟，这三秒的消息就永远丢了。它最适合实时状态推送、聊天室广播、缓存失效通知。
2. **Redis Streams（流 — 轻量级持久化日志）**：
   - 本质是一条只追加的有序日志，每条消息带有时间戳加序号组成的唯一 ID，支持按范围回放，也支持简单的消费者组（`XREADGROUP`）和消息确认（`XACK`）。但传统 Redis 把整条 Stream 塞在内存里，数据一多就容易触发 OOM，也不具备 Kafka 生态庞大的客户端、连接器与分区协议。
3. **Kafka Topic / Partition / Consumer Group（分区持久化日志 + 协同消费）**：
   - Kafka 把一个主题（Topic）水平切分成多个**分区（Partition）**，每个分区是一条严格有序、持久化到磁盘的追加日志，每条消息有一个单调递增的整数编号叫 **Offset（偏移量）**。
   - **Consumer（消费者）**按 Offset 拉取数据，想从头重放只需把 Offset 拨回零；**Consumer Group（消费组）**把同一组里的多个消费者协调起来，让每个分区在同一时刻只被组内一个消费者处理，实现水平扩展；当有消费者加入或宕机时，触发 **Rebalance（重平衡）**，重新分配分区归属。

### 传统 Kafka 的核心痛点与竞品演进

Apache Kafka 奠定了现代流处理的工业标准，但在中小规模或极致低延迟场景下，传统 Kafka 集群的痛点同样突出：

- **JVM GC 停顿与高内存税**：Kafka 运行在 Java 虚拟机上，堆内存与操作系统页缓存（Page Cache）并存，垃圾回收（GC）停顿容易拉高尾延迟，空载进程内存占用动辄数百 MB 到数 GB。
- **重运维与多组件依赖**：早期需要额外部署 ZooKeeper，即便切到 KRaft 模式，部署、监控、调优一整套独立集群对服务级事件总线而言依然过重。
- **Rebalance 停顿（Stop-the-World）**：经典消费组协议在成员滚动升级或网络抖动时会短暂暂停全组消费，重新分配分区。
- **热分区与单机多核跨核转发税**：即使换成现代 C++/Rust 引擎，如果在单机多核上把所有 Kafka 客户端都接入同一个监听端口，入口核心收到请求后往往还要跨核转发给分区真正所在的 CPU 核心，大包和高并发下跨核拷贝与唤醒会吃掉可观吞吐；而朴素哈希映射又可能因为**生日悖论**把多个热分区撞到同一个核上。

下面把消息与流领域四款代表性引擎放在一起对比：

| 对比维度 | Apache Kafka | Redpanda | Apache Iggy | Rudis（原生 Kafka `9092`） |
|---|---|---|---|---|
| **实现语言与运行时** | Java / JVM（GC 停顿） | C++ / Seastar（thread-per-core） | Rust / `monoio`（thread-per-core） | **Rust / `monoio`（`io_uring` thread-per-core）** |
| **定位与生态** | 大规模分布式流平台 | Kafka 线协议兼容替代品 | 高性能自研二进制协议流引擎 | **Redis + Kafka 双协议融合单二进制** |
| **存储与冷热分层** | 本地磁盘段 + 分层插件 | 本地盘 + 对象存储分层 | 不可变分段 WAL 落盘 | **热内存尾 +「WAL 即冷段」NVMe + 原生 S3 归档** |
| **单机多核路由** | 线程池共享 broker | 每核分片内部转发 | 分片本地日志 | **每核虚拟 Broker 直连 + 单端口粘性连接迁移** |
| **高可用与多副本** | ISR 多副本复制 | Raft 多副本 | 规划中 | **基于 `PSYNC2` 的 `acks=-1` 主从复制 + S3 冷段缓存** |
| **Redis 实时互通** | 无（需独立集群） | 无（需独立集群） | 无（需独立集群） | **与 Redis Streams 共享底层数据，6379/9092 实时互通** |

Rudis 跑的本就是与 Redpanda / Apache Iggy 同源的 shared-nothing、thread-per-core 架构（基于 Linux `io_uring` 异步 I/O 环形队列的 Rust 运行时 `monoio`）。既然底层基因一致，我们在同一个二进制里同时打通了内存 Pub/Sub、持久化 Pub/Sub、Redis Streams 和原生 Kafka `9092` 协议网关。

---

## 2. 架构设计：Pub/Sub、Streams 与原生 Kafka 网关

### 2.1 Thread-per-Core Pub/Sub：分段无锁存在位图（`src/pubsub.rs`）

在多核 shared-nothing 架构里，`PUBLISH` 面临一个经典难题：发布者在 Shard 0，订阅者却可能散落在 Shard 3 和 Shard 7。如果每次发布都广播给全部核心，吞吐会随核数增长而崩塌；如果用全局读写锁（`RwLock`）保护一张公共订阅表，又会在热路径上引发跨核缓存行抖动。

Rudis 的解法是：每个核心的订阅表保持纯本地无锁（`RefCell`，Rust 单线程运行时借用检查，零互斥锁），再额外维护一组极小的**分段原子存在位图（presence bitmask）**——本质是一组 64 位整数，如果第 `i` 个核在某个哈希分段下有订阅者，对应第 `i` 位就是 `1`。发布者只需做一次普通原子读，就能精准跳过所有空闲核心，只往真正有订阅者的核心发送跨核消息：

```text
PUBLISH "orders:us" payload   （到达 Shard 0）
   │
   ├── 1. 计算频道哈希分段：stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. 一次原子读 u64：mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      假设 mask = 0b0000_1000_0001  （仅 Shard 0 和 Shard 7 有订阅者）
   ├── 3. Shard 0 本地直接投递（Bytes 引用计数零拷贝）
   └── 4. 仅向 Shard 7 发送 SPSC 无锁邮箱消息
          （Shard 1–6 全程零唤醒）
```

对于 Redis 7 引入的**分片 Pub/Sub（`SPUBLISH` / `SSUBSCRIBE`）**，每个频道直接绑定到唯一哈希槽，消息点对点直达归属核心，连位图扫描都省了。

### 2.2 `io_uring` 上的 Redis Streams 与零自旋唤醒（`src/block.rs`）

每条 Stream key 归属唯一核心，非阻塞的 `XADD` / `XRANGE` / `XACK` 全程在本地无锁执行。阻塞读取（`XREAD BLOCK` / `XREADGROUP BLOCK`）则在每核私有的 **`BlockHub`**（异步等待注册表）挂起一个轻量 `monoio` 协程，不占用操作系统线程也不轮询空转；一旦新消息写入，归属核心立即精准唤醒等待协程。

### 2.3 原生 Kafka `9092` 网关与双协议互通（`src/kafka/`）

Rudis 用纯 Rust 原生实现了 Kafka 二进制线协议、**`RecordBatch v2`**（Kafka 将多条消息打包传输与落盘的标准二进制帧格式）编解码以及 **Castagnoli `CRC32C`** 硬件校验，不依赖任何外部 Kafka 库：

```text
  Kafka 客户端 (9092)                       Redis 客户端 (6379)
  Produce / Fetch / ConsumerGroup           XADD / XREAD / XRANGE / XLEN
          │                                         │
          ▼                                         ▼
  Kafka 二进制网关                           RESP2/3 网关
  (支持每核虚拟 Broker 直连)                 (每核 SO_REUSEPORT)
          │                                         │
          └──────► 统一映射到 "__kafka:{topic}:{partition}" ◄──────┘
                                   │
                                   ▼
                        归属 Rudis Shard（单核无锁）
                        ├── 热内存尾部（最新写入）
                        ├── 不可变 WAL / NVMe 冷段（O_DIRECT / pread）
                        ├── 异步 S3 / MinIO / R2 归档
                        └── BlockHub（同时唤醒 Kafka 长轮询与 XREAD BLOCK）
```

这一设计带来几个天然优势：
- **常数时间 Offset 映射**：Kafka 整数 Offset 直接映射为合法的 Redis Stream ID，范围查询直接复用有序索引。
- **双协议实时互通**：9092 端口写入的 Kafka 消息，6379 端口立刻就能用 `XLEN`/`XRANGE` 查到；Kafka 长轮询（`max_wait_ms`）直接复用 `BlockHub`，无论是 Kafka `Produce` 还是 Redis `XADD` 都能瞬间唤醒消费者。
- **完整消费组与双主流 SDK 兼容**：消费组协议（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`OffsetCommit` 等）把进度存成标准 KV 键，自动继承 RDB/AOF 与主从复制。已通过 Go 生态两大主流客户端 **`twmb/franz-go v1.22.4`** 与 **`segmentio/kafka-go v0.4.51`** 端到端验证，开箱支持 **KIP-345 静态成员**（滚动重启免 Rebalance 停顿）、`cooperative-sticky` 渐进式重平衡，以及 Kafka 4.0 **KIP-848** 服务端协调心跳。

---

## 3. 核心演进：从单端口转发到零跨核虚拟 Broker 与「WAL 即冷段」

把双协议跑通只是起点。我们在与 Apache Iggy 和主流内存引擎对标压测时，顺着 `perf` 火焰图攻克了三道硬骨头。

### 3.1 Pub/Sub 流水线合并（Squashing）

早期高扇出 Pub/Sub 压测里，火焰图显示大量 CPU 浪费在跨线程通道与事件循环挂起上。原因是 `PUBLISH` 和 `SPUBLISH` 当时尚未接入 Rudis 的流水线聚合器（`src/connection/squash.rs`），客户端流水线里的每条发布命令都在逐条做跨核往返，订阅端也没办法合并回包。

把 `PUBLISH` / `SPUBLISH` 接入聚合器后，同一批流水线命令会按存在位图归组，向每个活跃核心只发一条批量消息，订阅端也合并成单次 `io_uring` 写回，扇出吞吐与尾延迟立刻迎来质的飞跃。

### 3.2 Raw `RecordBatch v2` 直通与「WAL 即冷段」（`src/kafka/log.rs`）

普通 KV 的 NVMe 分层是把整个 key 当作单个对象下沉，但追加日志如果也这么做，要么整条日志永远赖在内存里直到 OOM，要么下沉后下一次追加又得把整条日志读回内存。

更隐蔽的坑出在大包持久写上：初版我们为 Kafka 既写了 **WAL（Write-Ahead Log，预写日志，用于进程崩溃或断电后恢复数据）**，又在内存尾部满时把旧数据重新打包封存进 `O_DIRECT`（绕过操作系统页缓存的直通磁盘 I/O）分层文件——同一份大包写了两次盘，造成严重的**双写放大**。

最终我们落地了**「Raw RecordBatch 直通 + WAL 即冷段」**设计：
1. **零拆包、原地回填**：收到 Kafka 客户端发来的 `RecordBatch v2` 字节帧后，只用 CPU 的 **SSE4.2 硬件 `CRC32C`** 指令校验一次完整性，再利用 Kafka 协议帧头里 8 字节 `base_offset` 恰好落在 CRC 校验范围之外的特性，零拷贝原地回填起始偏移量，完全无需重算校验和，也不拆包再重组。
2. **单次向量写落盘**：通过单次 `writev()`（POSIX 向量写系统调用，一次把帧头与载荷合并写出，免拷贝）追加进分片滚动 WAL（支持 `none` 纯内存、`write` 刷进操作系统页缓存防止进程崩溃丢数、`fdatasync` 每批强刷物理盘防止整机断电丢数）。
3. **淘汰即降级为指针，零二次写盘**：当热内存尾部超出水位时，直接释放载荷字节，只在内存里留下一个 24 字节的 `WalBatchRef` 指针（记录文件偏移和长度）。冷读时直接通过缓存文件句柄调用 `pread()`（按显式偏移读取文件的无锁系统调用）把原始字节透传给 socket；滚动封存的旧段则由 4 线程并行上传池异步归档到 S3，过期时直接 `unlink` 整段回收空间，零写放大。

### 3.3 零跨核路由双保险：每核虚拟 Broker 与单端口粘性连接迁移

做到「WAL 即冷段」后，单机 4 核、8 核压测暴露出最后一层隐形天花板：

1. **单端口跨核转发税**：所有 Kafka 客户端都连向同一个 `9092` 端口，Linux 内核通过 `SO_REUSEPORT` 把连接随机落在某个核心上，但该连接读写的分区往往归属另一个核心。结果绝大多数请求都必须走一遍跨核通道拷贝与唤醒，在 4 KB 大包和高核数下开销尤为显著。
2. **生日悖论导致的分区热点**：早期把 `__kafka:{topic}:{partition}` 直接做通用哈希映射分片。按照概率论的**生日悖论**，把 4 个分区随机哈希到 4 个核上，大概率会出现某个核挤了 2–3 个分区、另一个核彻底空转的偏斜。

我们用一套三管齐下的组合拳彻底消灭了这两笔开销：

- **确定性轮询分区放置（`src/router.rs`）**：对 Kafka 分区键改用 `(hash(topic) + partition) % num_shards`。同一个多分区 Topic 的所有分区严格均匀铺满全部物理核，彻底告别生日悖论热点；同时不同单分区 Topic 仍由 `hash(topic)` 均匀打散到各核。
- **每核虚拟 Broker 直连（`--kafka-per-shard-ports`）**：开启该开关后，每个核心 `i` 监听专属端口 `kafka_port + i` 作为一个虚拟 Broker（`node_id = i`）。当标准 Kafka 客户端首次握手拉取 `Metadata` 时，Rudis 返回全部 `N` 个虚拟 Broker，并把每个分区的 `leader_id` 精确填成该分区归属的核心编号。任何标准 Kafka SDK 拿到元数据后，都会**自动把每个分区的读写连接直连到对应的归属核心端口**——客户端零改动、服务端零跨核转发。
- **单端口粘性连接迁移（`AdoptKafkaConnection`）**：在防火墙或 Kubernetes Service 只能暴露单个 `9092` 端口的场景下，也不必白交跨核转发税。当一条单端口连接发来第一笔 `Produce` 或 `Fetch` 请求后，当前核心会识别出目标分区的归属核；若不在本核，立刻通过跨核消息 **`AdoptKafkaConnection`** 将活跃 TCP 连接的描述符所有权无缝移交给归属核心的事件循环。从此该连接后续所有请求都在归属核本地无锁直达，单端口 8 核 Fetch 吞吐借此大幅跃升。

```rust
// src/router.rs — 确定性轮询分区放置：既消除单 Topic 生日悖论热点，又打散多 Topic
#[inline(always)]
fn kafka_partition_shard(key: &[u8], num_shards: usize) -> Option<usize> {
    if !key.starts_with(b"__kafka:") {
        return None;
    }
    let rest = &key[8..];
    let colon = rest.iter().rposition(|&b| b == b':')?;
    let topic = &rest[..colon];
    let part_bytes = &rest[colon + 1..];
    // 解析十进制分区号（无堆分配）
    let mut part: usize = 0;
    for &b in part_bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        part = part.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    // 同一 Topic 的分区从 hash(topic) 起依次轮询铺满所有核心
    let base = shard_of_hash(crate::table::hash_key(topic), num_shards);
    Some((base + part) % num_shards)
}
```

```text
两种零跨核直连模式对比（以 4 核、起始端口 9092 为例）：

模式 A：开启 --kafka-per-shard-ports（多端口虚拟 Broker）
  Kafka 客户端 ──Metadata──► 返回 4 个虚拟 Broker (9092..9095) + leader_id = 归属核
  Partition 0..3 ──► 分别直连 9092..9095（首次即零跨核）

模式 B：默认单端口 9092（粘性连接迁移 AdoptKafkaConnection）
  客户端连入 9092（落在 Core 0）──首包 Produce/Fetch (Partition 2)──► 发现归属 Core 2
  Core 0 ──AdoptKafkaConnection(TcpStream)──► Core 2 接管连接
  后续全部 Produce/Fetch ──► Core 2 本地无锁执行（零跨核转发！）
```

### 3.4 生产级加固：幂等去重、O(log N) 时间戳索引、多副本 HA、S3 冷段缓存与日志压缩

为了满足真实生产链路对可靠性、延迟与磁盘成本的要求，我们在近期版本中补齐了六项关键能力：

1. **幂等 Producer 去重与重启恢复（`producer_states`）**：每个分区按 `(producer_id, producer_epoch)` 维护已提交的最大序列号（`last_sequence`）。当客户端因网络抖动重试同一批次时，服务端识别出重复序列号并直接返回原始 `base_offset`，避免消息重复落盘；进程重启重放 WAL 时同步重建 `producer_states`，确保宕机切换后依然保持幂等语义。
2. **`O(log N)` 时间戳索引（`ListOffsets`）**：每个分区在写入批次时维护单调时间戳索引，消费者按时间点回溯消费位点（`ListOffsets`）从线性扫描降为 `O(log N)` 二分查找。
3. **零清零复用的读缓冲（`slice_mut`）**：Kafka 协议连接循环复用同一块接收缓冲区，每次调用 `io_uring` 读入时通过 `slice_mut` 精确传递有效切片，彻底消除了每帧分配前对缓冲区的整块零填充（zero-fill）开销。
4. **多副本高可用（`acks=-1` via `PSYNC2`）**：复用 Rudis 现有的 `PSYNC2` 主从复制通道，主节点在本地落盘后向副本推送内部 `KAFKA.REPLICATE` 帧。当客户端指定 `acks=-1`（等待副本确认）且在超时窗口内未凑齐副本回执时，服务端规范返回 Kafka 错误码 **`ERR_REQUEST_TIMED_OUT (7)`**，触发客户端按标准流程安全重试。
5. **S3 冷 WAL LRU 缓存与本地磁盘回收（`--kafka-local-wal-segments`）**：通过 `--kafka-local-wal-segments` 限制本地 NVMe 保留的最新滚动 WAL 段数；已成功归档至 S3 的更早段文件会被自动删除以回收本地磁盘空间。当历史回放命中远端 S3 冷段时，引擎通过本地 LRU 缓存透明拉取并复用，兼顾低磁盘占用与冷读性能。
6. **Kafka 日志压缩（Log Compaction，`cleanup.policy=compact`）**：在 `CreateTopics` 线协议中原生解析主题配置的 `cleanup.policy=compact`（亦支持通过环境变量 `RUDIS_KAFKA_COMPACT_TOPICS` 静态启用）。分区归属核通过 `compact_partition_on_shard()` 在本地无锁执行压缩：对带 key 的消息仅保留最高 Offset 的最新记录，清除墓碑记录（Tombstone，`value == None`），同时完整保留无 key 消息与分区高水位（High Watermark，保证后续写入 Offset 严格递增）；压缩结果滚动写入新的 WAL 段文件并自动回收淘汰旧段。当分区脏批次（dirty batches）数量超过阈值时自动触发后台压缩，并递增 `KAFKA_COMPACTIONS_TOTAL` 计数器。

---

## 4. 工程教训与坦诚权衡

1. **分段存在位图以极低误报换取零锁**：不同频道偶尔可能哈希到同一位，最坏情况只是多做一次空检查，绝不会漏投消息。
2. **批合并与零跨核直连永远胜过单条微调**：无论是 Pub/Sub 流水线合并、Raw RecordBatch 直通，还是每核虚拟 Broker 直连，真正拉开数量级差距的都是消灭系统调用、消除双写和绕开跨核转发。
3. **原生 Kafka 网关的适用边界**：Rudis 的原生 Kafka 网关面向单节点及主从复制的 Redis + Kafka 融合场景（如服务级事件总线、边缘节点、实时特征流），不追求替代数百 TB 级的多节点分布式 Raft/KRaft 集群。
4. **每核虚拟端口与单端口迁移的权衡**：开启 `--kafka-per-shard-ports` 需要防火墙或容器开放连续的 `N` 个端口（`kafka_port .. kafka_port + N - 1`），适合追求极限首包直连的场景；在端口受限的环境里，默认单端口 `9092` 模式依托 `AdoptKafkaConnection` 粘性迁移，同样能在首包之后做到零跨核直达，协议与功能完全一致。

---

## 5. 基准测试与复现

### 5.1 测试环境与口径

| 配置项 | 参数 |
|---|---|
| 硬件环境 | 32 物理核 Linux 虚拟机，服务端与压测客户端绑定互不重叠的独占物理核 |
| WAL 持久性口径 | `wal=write`（单次 `writev()` 写入 OS 页缓存，进程崩溃不丢数据，与 Apache Iggy `v0.10.0` 默认 WAL 模式同口径）；另附 `wal=none` 纯内存与 `wal=fsync` 每批落盘对比 |
| 负载规格 | 小消息：`256 B`（100 条/批）；大消息冷盘 NVMe 回放：`4 KB`（50 条/批，约 245 MB 原始载荷） |
| 客户端兼容验证 | Go 双主流 SDK 端到端通过：`twmb/franz-go v1.22.4` 与 `segmentio/kafka-go v0.4.51` |

### 5.2 4 核 Kafka 压测：单端口 vs. 每核虚拟 Broker vs. Apache Iggy `v0.10.0`

**场景 A — 小消息（4 核，4 分区，256 B，`wal=write` 同口径对比）：**

| 引擎与模式 | Produce (M msgs/s) | Fetch (M msgs/s) | Produce 相对 Iggy | Fetch 相对 Iggy |
|---|---:|---:|---:|---:|
| **Rudis（`--kafka-per-shard-ports`，`wal=write`）** | **4.35** | **5.74** | **3.08×** | **5.74×** |
| Rudis（单端口 `9092`，`wal=write`） | 3.00 | 3.63 | 2.13× | 3.63× |
| Rudis（单端口 `9092`，`wal=fsync` 每批落盘） | 2.58 | 2.91 | 1.84× | 2.90× |
| Apache Iggy `v0.10.0`（默认 WAL） | 1.41 | 1.00 | 1.00× | 1.00× |

**场景 B — 大消息冷盘 NVMe 回放（4 核，4 分区，4 KB，`wal=write`）：**

| 引擎与模式 | Produce (K msgs/s) | Produce 带宽 (GB/s) | Produce P99 (ms) | Fetch (K msgs/s) | Fetch 带宽 (GB/s) | Fetch P99 (ms) | 相对 Iggy |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Rudis（`--kafka-per-shard-ports`，`wal=write`）** | **725** | **2.83** | **0.447** | **1,150** | **4.47** | **0.292** | **2.11× / 4.02×** |
| Rudis（单端口 `9092`，`wal=write`） | 398 | 1.55 | 0.90 | 732 | 2.35 | 0.58 | 1.16× / 2.57× |
| Apache Iggy `v0.10.0`（默认 WAL） | 343 | 1.40 | — | 285 | 1.17 | — | 1.00× |

*注：在 4 核 245 MB 原始载荷下，Rudis 稳态 RSS 仅 **30.8 MB**（Apache Iggy 为 **209 MB**，内存低 **6.79×**）；开启 S3 4-Worker 并行归档后，并发上传 424 个分块（62.4 MB）时增量 RSS 仅 **8.91 MB**。*

### 5.3 8 核扩展性对比（8 核，8 分区，256 B）

| 模式 | Produce (M msgs/s) | Fetch (M msgs/s) | Fetch 增益 |
|---|---:|---:|---:|
| **Rudis 8 核单端口 `9092`（粘性迁移 + `slice_mut`）** | — | **10.90** | **+59%（相对迁移前）** |
| **Rudis 8 核（`--kafka-per-shard-ports`，`wal=write`）** | **7.05** | **11.06** | **1.49×（相对旧单端口）** |
| **Rudis 8 核（`--kafka-per-shard-ports`，`wal=none`）** | **9.03** | **12.34** | **1.80×（相对旧单端口）** |

### 5.4 Pub/Sub、持久化 Pub/Sub 与 Redis Streams 对比

**4 核（64 频道/流，128 B，`memtier -t 4 -c 16 -P 16`）：**

| 负载与指标 | Rudis | Valkey 9.2 | Dragonfly v2.1 | 相对 Valkey |
|---|---:|---:|---:|---:|
| **内存 `PUBLISH` (M ops/s)** | **1.88** | 1.20 | 1.72 | **1.57×** |
| **内存 `PUBLISH` P99 (ms)** | **1.15** | 2.13 | 1.34 | **−46.0%** |
| **持久化 `PUBLISH` (K ops/s / ΔRSS)** | **645 / 20.2 MB** | 不支持 | 不支持 | — |
| **Stream `XADD` (K ops/s)** | **983** | 488 | 943 | **2.01×** |

**8 核 Pub/Sub 扇出与 Streams：**

| 负载（8 物理核） | Rudis | Valkey 8.1.9 | Dragonfly v1.39 | 相对 Valkey |
|---|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`，P16 (M ops/s)** | **3.55** | 0.854 | 1.82 | **4.16×** |
| **1→100 扇出投递，P8 (M deliv/s)** | **9.27** | 3.10 | 6.25 | **2.99×** |
| **1→100 端到端 P99.9 延迟 (ms)** | **0.564** | 0.961 | 1.07 | **−41.3%** |
| **64ch/64sub `PUBLISH`，P16 (M ops/s)** | **1.01** | 0.558 | 0.481 | **1.81×** |
| **64ch/64sub `SPUBLISH`，P16 (M ops/s)** | **1.06** | 0.567 | 0.513 | **1.87×** |
| **Streams `XADD`，P16 (M ops/s)** | **1.41** | 0.322 | 1.13 | **4.38×** |
| **Streams `XREAD`，P16 (M ops/s)** | **0.894** | 0.189 | 0.250 | **4.73×** |

### 5.5 本地复现

```bash
cargo build --release --example kafka_bench
# 启动 Rudis：开启每核虚拟 Broker + 同口径 WAL 持久性 + NVMe 分块分层
./target/release/rudis --threads 4 --kafka-port 9092 --kafka-per-shard-ports --kafka-wal-sync write --dir /mnt/nvme/rudis --aof false
# 运行原生 Rust Kafka Produce + Fetch 压测（4 分区 x 500 批 x 100 条 x 256 B）
./target/release/examples/kafka_bench 127.0.0.1:9092 4 500 100 256
# 运行 4 KB 冷盘 NVMe 回放压测
./target/release/examples/kafka_bench 127.0.0.1:9092 4 300 50 4096
# 运行 Pub/Sub 扇出压测
python3 scripts/benchmark_pubsub.py
```

---

## 6. 原生协议合规测试与竞品 Gap 分析（对比 Apache Kafka / Redpanda / Apache Iggy）

### 6.1 上游客户端与协议合规实测

| 验证客户端 / 工具 | 覆盖场景 | 当前状态 |
|---|---|---|
| **`twmb/franz-go v1.22.4`** | 单端口与每核虚拟 Broker、幂等 Producer、LZ4 压缩、消费组、KIP-345 静态成员 | **已通过** |
| **`segmentio/kafka-go v0.4.51`** | `CreateTopics`、批量 `Produce`、`Fetch`、`ListOffsets` | **已通过** |
| **`kafka-producer-perf-test` / `kafka-consumer-perf-test` / `kcat`** | 官方 Java/C 压测与运维 CLI 兼容性 | 路线图持续扩充 |

### 6.2 与头部竞品能力对比

| 维度 | Apache Kafka | Redpanda | Apache Iggy | Rudis 原生 Kafka 网关 |
|---|---|---|---|---|
| **4 核小包 Produce / Fetch (M msgs/s)** | — | 高 | 1.41 / 1.00 | **4.35 / 5.74（3.08× / 5.74× Iggy）** |
| **8 核单端口 Fetch (M msgs/s)** | — | 高 | — | **10.90（粘性迁移 + `slice_mut`）** |
| **稳态内存占用（4 核冷盘场景）** | 数百 MB–数 GB | 中 | ~209 MB | **~27–31 MB（低 6.8×–9×）** |
| **Redis Streams 实时互通** | 不支持 | 不支持 | 不支持 | **原生共享存储，6379 / 9092 实时互通** |
| **多副本一致性模型** | ISR / KRaft | Raft | 规划中 | 主从 `PSYNC2` + `acks=-1` |
| **日志压缩（Log Compaction）** | 完整支持 | 完整支持 | 不支持 | **已实现（`cleanup.policy=compact`）** |
| **精准一次事务（EOS）** | 完整支持 | 完整支持 | 不支持 | 路线图待补齐 |

### 6.3 坦诚的 Gap 与演进路线图

为了帮助架构师准确判断选型边界，以下是当前尚未覆盖、列在演进路线图上的关键 Gap：

| 优先级 | 能力 Gap | 当前现状 | 影响场景 |
|---|---|---|---|
| **P1** | **精准一次事务（EOS）** | 尚未实现 `AddPartitionsToTxn` / `EndTxn` / `TxnOffsetCommit` | 跨分区原子写入、Kafka Streams 事务流处理 |
| **已实现** | **日志压缩（Log Compaction）** | **已实现**（`cleanup.policy=compact`、`compact_partition_on_shard()`、墓碑清理与自动脏批次阈值压缩） | 按 key 保留最新状态的变更日志（CDC / 状态表） |
| **P1** | **完整 KIP-848 服务端重平衡状态机** | 消费组以经典 `JoinGroup` / `SyncGroup` 为主（仅提供基础心跳兼容） | 超大规模消费组零停顿渐进式重平衡 |
| **P2** | **SASL/SCRAM、Kafka ACL 与 Schema Registry** | 当前依赖网络隔离与 TLS 传输加密 | 多租户细粒度权限管控与强 Schema 演进 |
| **P2** | **多 Broker Raft 分区领导权迁移** | 当前采用 Primary + Replica `PSYNC2` `acks=-1` | 跨可用区自动多主分区漂移与百 TB 集群扩展 |

---

*上一篇：[第 8 篇：全文检索、HNSW 向量图、向量量化与 `perf` 性能攻坚](08-search-and-hnsw-vector-engine.md) · [返回系列目录](README.md) · 下一篇：[第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md)*
