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
   - **Consumer（消费者）**按 offset 拉取数据，想从头重放，只要把 offset 调回 0。**Consumer Group（消费组）**协调组里的多个消费者，让每个分区同一时刻只被组里的一个消费者处理，从而水平扩展。有消费者加入或宕机时，触发 **Rebalance（重平衡）**，重新分配分区。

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

Rudis 用的本来就是和 Redpanda、Apache Iggy 同一类的“每核一线程、不共享数据”架构（运行时是基于 `io_uring` 的 `monoio`）。底层既然一样，我们就在同一个程序里同时提供了内存 Pub/Sub、持久化 Pub/Sub、Redis Streams，以及原生的 Kafka `9092` 协议网关。

---

## 2. 架构设计：Pub/Sub、Streams 与原生 Kafka 网关

### 2.1 Thread-per-Core Pub/Sub：分段无锁存在位图（`src/pubsub.rs`）

在多核 shared-nothing 架构里，`PUBLISH` 面临一个经典难题：发布者在 Shard 0，订阅者却可能散落在 Shard 3 和 Shard 7。如果每次发布都广播给全部核心，吞吐会随核数增长而崩塌；如果用全局读写锁（`RwLock`）保护一张公共订阅表，又会在热路径上引发跨核缓存行抖动。

Rudis 的做法是：每个核的订阅表只在本核使用，用 `RefCell` 管理，不需要互斥锁；另外维护一组很小的**分段原子位图**（presence bitmask）——其实就是一组 64 位整数，第 `i` 个核在某个哈希分段下有订阅者，对应的第 `i` 位就是 1。发布者读一次原子变量，就能跳过所有没有订阅者的核，只给真正有订阅者的核发跨核消息：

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

每个 Stream key 只属于一个核，非阻塞的 `XADD` / `XRANGE` / `XACK` 都在本核执行，不加锁。阻塞读（`XREAD BLOCK` / `XREADGROUP BLOCK`）在每核私有的 **`BlockHub`**（异步等待表）上挂起一个轻量的 `monoio` 协程，不占操作系统线程，也不轮询；有新消息写入时，所属的核立即唤醒等待的协程。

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
- **完整的消费组，兼容两个主流 Go 客户端**：消费组协议（`FindCoordinator`、`JoinGroup`、`SyncGroup`、`Heartbeat`、`OffsetCommit` 等）把消费进度存成普通的 KV，因此自动有了 RDB/AOF 持久化和主从复制。已经用 Go 生态的两个主流客户端 **`twmb/franz-go v1.22.4`** 和 **`segmentio/kafka-go v0.4.51`** 做过端到端验证，支持 **KIP-345 静态成员**（滚动重启时不触发 Rebalance）、`cooperative-sticky` 渐进式重平衡，以及 Kafka 4.0 的 **KIP-848** 服务端协调心跳。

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
1. **不拆包，原地回填**：收到客户端发来的 `RecordBatch v2` 后，只用 CPU 的 **SSE4.2 硬件 `CRC32C`** 指令校验一次。Kafka 帧头里 8 字节的 `base_offset` 正好不在 CRC 校验范围之内，所以可以原地写入起始偏移量，不用重算校验和，也不用拆包再重组。
2. **单次向量写落盘**：通过单次 `writev()`（POSIX 向量写系统调用，一次把帧头与载荷合并写出，免拷贝）追加进分片滚动 WAL（支持 `none` 纯内存、`write` 刷进操作系统页缓存防止进程崩溃丢数、`fdatasync` 每批强刷物理盘防止整机断电丢数）。
3. **淘汰时只留一个指针，不再写第二次盘**：内存里的热数据超过水位后，直接释放数据本身，只留一个 24 字节的 `WalBatchRef`（记录文件偏移和长度）。冷读时，用缓存的文件句柄调用 `pread()`（按指定偏移读文件，不需要锁），把原始字节直接发给 socket。写满封存的旧段由 4 个线程的上传池异步归档到 S3，过期时整段 `unlink` 回收。没有写放大。

### 3.3 零跨核路由双保险：每核虚拟 Broker 与单端口粘性连接迁移

做到「WAL 即冷段」后，单机 4 核、8 核压测暴露出最后一层隐形天花板：

1. **单端口跨核转发税**：所有 Kafka 客户端都连向同一个 `9092` 端口，Linux 内核通过 `SO_REUSEPORT` 把连接随机落在某个核心上，但该连接读写的分区往往归属另一个核心。结果绝大多数请求都必须走一遍跨核通道拷贝与唤醒，在 4 KB 大包和高核数下开销尤为显著。
2. **生日悖论导致的分区热点**：早期把 `__kafka:{topic}:{partition}` 直接做通用哈希映射分片。按照概率论的**生日悖论**，把 4 个分区随机哈希到 4 个核上，大概率会出现某个核挤了 2–3 个分区、另一个核彻底空转的偏斜。

我们用一套三管齐下的组合拳彻底消灭了这两笔开销：

- **确定性的分区放置（`src/router.rs`）**：Kafka 分区键改用 `(hash(topic) + partition) % num_shards` 决定所在的核。一个多分区 Topic 的所有分区均匀分布到全部物理核上，不会因为随机哈希碰撞而扎堆；不同的单分区 Topic 也靠 `hash(topic)` 均匀分散到各个核。
- **每核一个虚拟 Broker（`--kafka-per-shard-ports`）**：开启后，核 `i` 监听自己的端口 `kafka_port + i`，作为一个虚拟 Broker（`node_id = i`）。客户端第一次拉取 `Metadata` 时，Rudis 返回全部 N 个虚拟 Broker，并把每个分区的 `leader_id` 填成它所在的核号。标准的 Kafka SDK 拿到元数据后，**会自动把每个分区的读写连到对应核的端口**。客户端不用改，服务端也不用跨核转发。
- **只开一个端口时迁移连接（`AdoptKafkaConnection`）**：防火墙或 Kubernetes Service 只能暴露一个 `9092` 端口时，也不必一直跨核转发。连接上的请求会记录目标分区所在的核；如果连续 3 帧都发往同一个其他核，当前核就通过跨核消息 **`AdoptKafkaConnection`** 把这条 TCP 连接的文件描述符交给那个核的事件循环。之后这条连接的请求都在目标核本地处理。单端口、8 核时的 Fetch 吞吐因此大幅提高。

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

为了满足真实生产链路对可靠性、延迟与磁盘成本的要求，我们在近期版本中补齐了八项关键能力：

1. **幂等生产者的去重与重启恢复（`producer_states`）**：每个分区按 `(producer_id, producer_epoch)` 记录已经写入的最大序列号（`last_end_seq`）。客户端因网络抖动重发同一批数据时，服务端认出序列号重复，直接返回当初分配的 `base_offset`，不会重复写入。进程重启回放 WAL 时同时重建 `producer_states`，所以重启后幂等性依然有效。
2. **`O(log N)` 时间戳索引（`ListOffsets`）**：每个分区在写入批次时维护单调时间戳索引，消费者按时间点回溯消费位点（`ListOffsets`）从线性扫描降为 `O(log N)` 二分查找。
3. **零清零复用的读缓冲（`slice_mut`）**：Kafka 协议连接循环复用同一块接收缓冲区，每次调用 `io_uring` 读入时通过 `slice_mut` 精确传递有效切片，彻底消除了每帧分配前对缓冲区的整块零填充（zero-fill）开销。
4. **多副本（通过 `PSYNC2` 支持 `acks=-1`）**：复用 Rudis 已有的 `PSYNC2` 主从复制通道。主节点写完本地后，向从节点发送内部的 `KAFKA.REPLICATE` 帧。客户端指定 `acks=-1`（等待副本确认）、而超时前没有收到足够的副本确认时，服务端返回 Kafka 标准错误码 **`ERR_REQUEST_TIMED_OUT (7)`**，客户端按标准流程安全重试。
5. **S3 冷数据的 LRU 缓存与本地磁盘回收（`--kafka-local-wal-segments`）**：用 `--kafka-local-wal-segments` 限制本地 NVMe 上保留最新的几个 WAL 段；已经归档到 S3 的更早的段会被自动删除，回收本地磁盘。回看历史数据读到 S3 上的段时，通过本地的 LRU 缓存拉取和复用，既省磁盘，冷读也不至于太慢。
6. **Kafka 异步日志压缩与原子 `KCMP` 帧（`cleanup.policy=compact`）**：`CreateTopics` 请求里的 `cleanup.policy=compact` 会被识别（也可以用环境变量 `RUDIS_KAFKA_COMPACT_TOPICS` 静态指定）。分区的“脏批次”数超过阈值时，不再阻塞分片热循环，而是采用**三阶段后台异步卸载**（由独立的 `rudis-kafka-compact` 后台线程执行快照、压缩与切回），并将压缩结果以原子 **`KCMP` WAL 帧**落盘（避免崩溃清库或 `next_offset` 回退），同时更新 `KAFKA_COMPACTIONS_TOTAL`。压缩规则如下：
   - 带 key 的消息，每个 key 只保留 offset 最大的那条；
   - 删除标记（墓碑，`value == None`）遵守 **`delete.retention.ms`**（默认 24 小时）宽限期，确保下游消费者在宽限期内能看到删除事件，期满后再随 key 一起清除；
   - 没有 key 的消息原样保留，分区的高水位（High Watermark）保持不变，保证后续写入的 offset 严格递增。
7. **`READ_COMMITTED` 隔离与持久化 `KTXN` 标记**：实现了真实的 `READ_COMMITTED` 读取隔离——通过 **LSO（Last Stable Offset）屏障**截断未决事务之后的数据，在 `Fetch` 响应中携带 `aborted_transactions` 列表，并将事务控制标记以持久化 **`KTXN` WAL 帧**落盘，进程重启后事务边界依然准确。
8. **严格 KIP-848 成员纪元栅栏（Epoch Fencing）**：消费组心跳与协调路径严格校验成员纪元，对过期纪元请求直接返回 Kafka 标准错误码 **`ERR_FENCED_MEMBER_EPOCH (110)`**，防止旧成员在重平衡后继续误提交消费位移。

---

## 4. 工程教训与坦诚权衡

1. **分段存在位图以极低误报换取零锁**：不同频道偶尔可能哈希到同一位，最坏情况只是多做一次空检查，绝不会漏投消息。
2. **批合并与零跨核直连永远胜过单条微调**：无论是 Pub/Sub 流水线合并、Raw RecordBatch 直通，还是每核虚拟 Broker 直连，真正拉开数量级差距的都是消灭系统调用、消除双写和绕开跨核转发。
3. **原生 Kafka 网关的适用边界**：Rudis 的原生 Kafka 网关面向单节点及主从复制的 Redis + Kafka 融合场景（如服务级事件总线、边缘节点、实时特征流），不追求替代数百 TB 级的多节点分布式 Raft/KRaft 集群。
4. **每核端口与单端口迁移怎么选**：开启 `--kafka-per-shard-ports` 需要防火墙或容器开放连续的 N 个端口（`kafka_port` 到 `kafka_port + N - 1`），适合希望从第一个请求起就直连的场景。端口受限的环境用默认的单端口 `9092`，靠 `AdoptKafkaConnection` 迁移连接，迁移之后同样不需要跨核转发；两种方式的协议和功能完全一样。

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

**官方 Go 客户端 `franz-go v1.18.1` 实测（8 核，8 并发协程，256 B，200,000 条消息，消除 `publish_cold_wal_snapshot` 全量克隆后）：**

| WAL 模式 | Produce 吞吐 | Produce 带宽 | Fetch 吞吐 | Fetch 带宽 |
|---|---:|---:|---:|---:|
| `wal=none`（纯内存） | **881K msg/s** | 215 MB/s | **1.84M msg/s** | 450 MB/s |
| **`wal=os-cache`（写穿 WAL 落盘）** | **917K msg/s** | **224 MB/s** | **2.00M msg/s** | **489 MB/s** |

*注：移除每次 `Produce` 的 O(N) 全量 WAL 历史克隆与全局写锁后，开启 `wal=os-cache` 持久化与纯内存模式吞吐完全持平，零性能回退；同套 `franz-go` 客户端同步验证了 EOS `Commit`/`Abort` 与 `ReadCommitted` 精准过滤。*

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

### 6.3 热点分区治理、微批合并与 Ops MCP 联动（`src/kafka/governance.rs`、`src/mcp.rs`）

在真实 Kafka 集群里，单一热点分区（Hot Partition）往往会拖垮整个 Broker 节点：单核 `Produce` 写入打满、小包频繁落盘触发写放大、消费者积压（Lag）飙升。Rudis 在网关层内建了低开销的热点治理链路：

1. **64 分片无锁 `HotPartitionTracker`**：按 `(topic, partition)` 哈希映射到 64 个分片槽位，使用 `AtomicU64` 实时统计每个分区的 `produce_reqs`、`produce_records`、`produce_bytes`、`coalesced_batches`、`fetch_reqs`、`fetch_bytes`、`high_watermark` 与 `max_consumer_lag`。当某分区相对同主题均值的写入偏斜比达到 **`skew_ratio >= 3.0`** 时，自动标记为 **`HOT_PARTITION`**。
2. **Produce 微批合并（`coalesce_produce_batches`）**：针对发往同一 `(topic, partition)` 的多个非压缩 RecordBatch v2 帧，在 4 MiB 上限内合并为单一 RecordBatch v2 帧并重算合法的 **CRC32C** 校验和（事务或压缩批次保持原帧边界），显著降低单分区热点写入的元数据与 WAL 落盘开销。
3. **Ops MCP 自动告警联动**：`rudis_inspect_hotspots` 直接暴露热点分区排行与偏斜比，`rudis_diagnose_all` 在检测到 `HOT_PARTITION` 时自动输出 **`WARN`** 级告警与治理建议，方便 AI 运维助手或值班工程师秒级定位偏斜分区。

### 6.4 坦诚的 Gap 与演进路线图

为了帮助架构师准确判断选型边界，以下是当前尚未覆盖、列在演进路线图上的关键 Gap：

| 优先级 | 能力 Gap | 当前现状 | 影响场景 |
|---|---|---|---|
| **P1** | **精准一次事务（EOS）** | 已实现 `READ_COMMITTED` LSO 屏障、`aborted_transactions` 与持久化 `KTXN` WAL 标记；完整跨分区事务协调持续补齐中 | 跨分区原子写入、Kafka Streams 事务流处理 |
| **已实现** | **日志压缩（Log Compaction）** | **已实现**（`cleanup.policy=compact`、`rudis-kafka-compact` 三阶段后台异步压缩、原子 `KCMP` WAL 帧与 `delete.retention.ms` 24h 墓碑宽限期） | 按 key 保留最新状态的变更日志（CDC / 状态表） |
| **P1** | **完整 KIP-848 服务端重平衡状态机** | 已实现严格纪元栅栏（`ERR_FENCED_MEMBER_EPOCH = 110`），消费组仍以经典 `JoinGroup` / `SyncGroup` 为主 | 超大规模消费组零停顿渐进式重平衡 |
| **P2** | **SASL/SCRAM、Kafka ACL 与 Schema Registry** | 当前依赖网络隔离与 TLS 传输加密 | 多租户细粒度权限管控与强 Schema 演进 |
| **P2** | **多 Broker Raft 分区领导权迁移** | 当前采用 Primary + Replica `PSYNC2` `acks=-1` | 跨可用区自动多主分区漂移与百 TB 集群扩展 |

---

*上一篇：[第 8 篇：全文检索、HNSW 向量图、向量量化与 `perf` 性能攻坚](08-search-and-hnsw-vector-engine.md) · [返回系列目录](README.md) · 下一篇：[第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md)*
