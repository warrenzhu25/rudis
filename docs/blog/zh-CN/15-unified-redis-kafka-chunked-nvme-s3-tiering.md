> **语言：** [English](../15-unified-redis-kafka-chunked-nvme-s3-tiering.md) | **中文**

# 第 15 篇：单引擎统一 Redis + Kafka — `io_uring` 分块 NVMe/S3 分层、零依赖 S3 客户端与极简 K8s Operator

现代后端往往同时维护两套有状态集群：一套 Redis/Valkey 做亚毫秒 KV / Streams / PubSub，另一套 Kafka / Redpanda / Apache Iggy 做分区追加日志。但往底层看，**Rudis 本身就跑在与 Apache Iggy / Redpanda 同源的 Shared-Nothing、Thread-per-Core `monoio` (`io_uring`) 引擎上**——自带 `SO_REUSEPORT` 多核接入、完整的 `RudisStream`、`BlockHub` 零轮询阻塞唤醒，以及 `O_DIRECT` NVMe 分层存储。

这一篇记录我们如何在**不重写一个庞大 KRaft/Raft 分布式巨兽**的前提下，把这两条路线优雅地融合进 Rudis：

1. 原生 **Kafka 二进制协议网关（`--kafka-port 9092`）**：Partition-to-Shard 绑核、完整 Consumer Group，以及 **Redis Stream 实时互通**。
2. 借鉴 Apache Iggy 分段日志的 **不可变分块 NVMe Tiering**：写入 **48.83 MB** 原始 Kafka 消息负载仅增长 **6.99 MB ΔRSS（省 85.7% 内存）**，4 分片实测 **661.9K msgs/s Produce** 与 **640.1K msgs/s Fetch**。
3. **零新增依赖的 AWS SigV4 S3 客户端（`--s3-snapshot-uri`）**：统一打通 RDB 冷启动恢复/异步备份 与 Kafka/Stream 冷分块归档 + 过期 GC。
4. 开箱即用的运维与开发体验（`rudis doctor`、`rudis support-bundle`、`docker-compose.dev.yml`、Homebrew）以及借鉴 Dragonfly Operator 极简 CRD 思路的 **Rudis Kubernetes Operator**。

---

## 1. 架构：Partition-to-Shard 绑核与 Redis / Kafka 互通

```mermaid
flowchart LR
    KC["Kafka 客户端 (9092)<br/>Produce / Fetch / Consumer Groups"] --> KGW["Kafka 二进制网关<br/>每 Shard SO_REUSEPORT"]
    RC["Redis 客户端 (6379)<br/>XADD / XREAD / XRANGE / XLEN"] --> RGW["RESP2/3 网关<br/>每 Shard SO_REUSEPORT"]
    KGW -->|"__kafka:{topic}:{partition}"| SHARD["归属 Shard（单核无锁执行）"]
    RGW --> SHARD
    SHARD --> TAIL["热内存尾部 (RudisStream)"]
    SHARD -->|"满 256 KB 封口"| NVME["O_DIRECT NVMe 分层 (ShardTierManager)"]
    NVME -->|"后台异步 PutObject"| S3["S3 / MinIO / R2 归档"]
    SHARD <-->|"max_wait_ms / XREAD BLOCK"| HUB["BlockHub（零轮询唤醒）"]
```

### 为什么天然契合？
- **Partition-to-Shard 绑核**：每个 Kafka `(topic, partition)` 确定性映射到 Rudis Stream Key `__kafka:{topic}:{partition}`，哈希固定落在同一个核上，单分区所有 `Produce`/`Fetch`/`ListOffsets` 零跨核锁。
- **$O(1)$ Offset 映射**：Kafka 整数位点 `0, 1, 2, ...` 直接映射为 `StreamId { ms: 0, seq: offset + 1 }`（`0-1`、`0-2`...），既满足 Redis Stream 严格递增规范，又让按位点拉取直接走 `BTreeMap::range`。
- **零轮询长轮询**：`Fetch` 携带 `max_wait_ms > 0` 且暂无新消息时，直接挂载到现成的 `BlockHub`（[block.rs](../../src/block.rs)）；任意核上的 `Produce` 或 Redis `XADD` 写入瞬间触发 `notify_stream` 立刻唤醒。
- **Unified Redis + Kafka 互通**：Kafka Producer 往 `9092` 写的消息，`redis-cli` 可以直接在 `6379` 用 `XLEN __kafka:orders:0` / `XRANGE __kafka:orders:0 - +` 读出来；Consumer Group 的位点（`OffsetCommit`/`OffsetFetch`）直接存在 Rudis KV `__kafka_offset:{group}:{topic}:{partition}` 中，自动享受 AOF、RDB 与主从复制。

### 支持的 Kafka 协议面（`src/kafka/`）
- **核心数据面**：`ApiVersions (18)` v0–v3、`Metadata (3)` v0–v9、`Produce (0)` v0–v9（含 `acks=0`）、`Fetch (1)` v4–v12、`ListOffsets (2)` v1–v7、`CreateTopics (19)` v0–v5、`DeleteTopics (20)` v0–v4。
- **Consumer Group**：`FindCoordinator (10)` v0–v3、`JoinGroup (11)` v0–v7、`SyncGroup (14)` v0–v5、`Heartbeat (12)` v0–v4、`LeaveGroup (13)` v0–v4、`OffsetCommit (8)` v0–v8、`OffsetFetch (9)` v0–v7。
- **记录格式**：原生 **RecordBatch v2**（magic = 2）+ 查表法 Castagnoli **CRC32C**（`0x82F63B78`）+ ZigZag Varint，零第三方 Kafka crate 依赖。

---

## 2. 借鉴 Apache Iggy 的不可变分块 NVMe Tiering

传统的整 Key 落盘并不适合持续追加的 Stream：要么整条流长期占满内存，要么落盘后下次写入卡顿。我们在 `RudisStream` 上引入了分段模型：
- **热尾常驻内存（`entries`）**：只保留最近一批活跃消息。
- **冷块不可变封口（`sealed_chunks: Vec<SealedStreamChunk>`）**：活跃尾部达到阈值（默认 **256 KB**）时，抽离最老一批条目编码为不可变 Chunk（`TIER_TYPE_STREAM_CHUNK`），异步走 `ShardTierManager::stash_record`（`io_uring` `O_DIRECT`，4 KB 对齐 + XXH3-64 校验）落入 NVMe。
- **冷热透明读取**：Kafka `Fetch`（按 `first_offset` 二分定位冷块）与 Redis `XRANGE`/`XLEN` 自动无缝拼接冷 NVMe 分块与热内存尾部。
- **即时打洞与 Retention GC**：删除 Topic 或超出 `stream_retention_bytes` 时，调用 `fallocate(FALLOC_FL_PUNCH_HOLE)` 立即回收本地 NVMe 空间，并异步向 S3 发送 `DELETE`。

---

## 3. 实测 Benchmark：正面对比 Apache Iggy `v0.10.0`、Valkey `9.2` 与 Dragonfly `v2.1`

以下全部数据均在同一台 32 物理核 Linux VM 上实测（服务端绑 4 核、客户端绑独立核，原始 JSON 见 `docs/benchmarks/results/kafka_pubsub_iggy_s3_results.json`）。

### 3.1 Rudis Kafka（`9092`）vs 官方 Apache Iggy `v0.10.0`（4 核、4 分区、20 万 × 256 B、100 条/批，原生 Rust 客户端同条件）

| 指标 | **Rudis 0.1.0**（Kafka `9092` + 分块 NVMe） | **Apache Iggy `v0.10.0`**（原生 Rust SDK） | 对比 |
|---|---:|---:|---:|
| **Produce 吞吐** | **1,330,146 msgs/s**（**324.7 MB/s**） | 1,168,772 msgs/s（299.2 MB/s） | **1.14×（+13.8%）** |
| **Produce 批次 P50 / P99** | **0.142 ms** / **0.592 ms** | 0.260 ms / 0.750 ms | **P50 −45.4% / P99 −21.1%** |
| **Fetch / Consume 吞吐** | **1,548,257 msgs/s**（**378.0 MB/s**） | 949,298 msgs/s（243.0 MB/s） | **1.63×（+63.1%）** |
| **Fetch / Consume P50 / P99** | **0.166 ms** / **0.879 ms** | 0.390 ms / 0.920 ms | **P50 −57.4% / P99 −4.5%** |
| **进程 RSS（空载 → 活跃）** | **22.0 MB → 29.5 MB**（**ΔRSS = 6.5 MB**） | 137.8 MB → 149.5 MB（Consume 后 **247.5 MB**） | **总 RSS 省 5.1×–8.4×** |

在原生 Rust 客户端（`examples/kafka_bench.rs`）同条件驱动下，配合 **SSE4.2 硬件 CRC32C**、**零拷贝 `Bytes::slice_ref` 记录解码** 与 **原地 `KafkaWriter::finish_framed` 帧长度回填**，Rudis 在 **Produce（+13.8%、P50 −45.4%）与 Fetch（+63.1%、P50 −57.4%）全面反超专用引擎 Apache Iggy `v0.10.0`**，同时总内存占用低 **5.1×–8.4×**、原生兼容标准 Kafka 与 Redis 双生态。

### 3.2 内存 Pub/Sub 与持久化流：Rudis vs Valkey `9.2` vs Dragonfly `v2.1`（4 核、64 频道/流、128 B）

| 场景（`memtier` `-t 4 -c 16 -P 16`） | **Rudis 0.1.0** | **Valkey 9.2** | **Dragonfly v2.1** |
|---|---:|---:|---:|
| **纯内存 `PUBLISH`** | **1,879,279 ops/s**（p99 `1.15 ms`） | 1,201,845 ops/s（`2.13 ms`） | 1,724,393 ops/s（`1.34 ms`） |
| **Durable `PUBLISH`（分块 NVMe）** | **644,979 ops/s**（p99 `4.51 ms`，**ΔRSS 20.15 MB**） | — | — |
| **Stream `XADD`** | **983,177 ops/s** | 487,962 ops/s（`ΔRSS 433.7 MB`） | 943,443 ops/s（`ΔRSS 830.1 MB`） |

Rudis Durable `PUBLISH` 在 6 秒内落盘 **387 万条消息**仅增 **20.15 MB ΔRSS**——内存比 Valkey `XADD` 省 **21.5×**、比 Dragonfly `XADD` 省 **41.2×**，吞吐同时反超 Valkey `XADD` **+32.2%**。

### 3.3 内存受限下的 NVMe 分层存储：Rudis vs Dragonfly `v2.1`（4 核、1.43 GB / 1024 MB 上限）

| 场景（35 万 × 4 KB） | **Rudis 0.1.0** | **Dragonfly v2.1** | 加速比 |
|---|---:|---:|---:|
| **SET（写入 + 主动落盘 NVMe）** | **352,335 ops/s**（`1,392.3 MB/s`） | 216,510 ops/s（`855.6 MB/s`） | **1.63×（+62.7%）** |
| **GET（内存压力下分层读）** | **354,298 ops/s**（`1,398.4 MB/s`，p99 `5.54 ms`） | 158,331 ops/s（`624.9 MB/s`，p99 `12.93 ms`） | **2.24×（+123.8%）** |
| **MIX 1:1（读写混合）** | **413,549 ops/s**（`1,633.2 MB/s`，p99 `7.81 ms`） | 146,227 ops/s（`577.5 MB/s`，p99 `14.34 ms`） | **2.83×（+182.8%）** |

### 3.4 压测驱动的 4 项关键优化（优化前后对比）

实测第一时间帮我们抓出了一个流水线 Durable `PUBLISH` 绕过持久化的真实 Bug（`src/connection/squash.rs`）以及 4 个明显瓶颈：

| 优化项 | 优化前 | 优化后 | 收益 |
|---|---:|---:|---:|
| **批次时间戳缓存**（`kafka/mod.rs`）— Kafka Produce | `661.9K msgs/s`（p99 `3.69 ms`） | **`966.6K msgs/s`**（p99 **`0.91 ms`**） | **+46.0% / p99 −75.4%** |
| **缓存 `pread` fd + 4 槽冷块 LRU**（`tiering.rs`、`kafka/mod.rs`）— 冷块 Fetch | `604.1K msgs/s`（p50 `5.51 ms`） | **`772.9K msgs/s`**（p50 **`4.55 ms`**） | **+28.0% / p50 −17.4%** |
| **硬件 SSE4.2 CRC32C + 零拷贝 `Bytes::slice_ref` + 原地帧回填**（`protocol.rs`、`kafka/mod.rs`）— Produce / Fetch | `966.4K` / `956.1K msgs/s` | **`1,330.1K`** / **`1,548.3K msgs/s`** | **Produce +37.6% / Fetch +61.9%** |
| **跨核并行 fanout**（`squash.rs`）— Durable `PUBLISH` | `435.3K ops/s`（p99 `8.38 ms`） | **`645.0K ops/s`**（p99 **`4.51 ms`**） | **+48.2% / p99 −46.2%** |
| **4 并发 S3 上传线程池**（`s3.rs`）— NVMe + S3 归档（424 块 / 62.4 MB） | `ΔRSS 26.32 MB`（p99 `2.92 ms`） | **`ΔRSS 8.91 MB`**（p99 **`2.27 ms`**） | **内存 −66.1% / p99 −22.4%** |

---

## 4. 零依赖 S3 存储、一键排障 DX 与 Rudis K8s Operator

- **S3 对象存储（`src/s3.rs`）**：复用仓库已有的 `ring` + `rustls` 实现 **AWS SigV4** 客户端（自动加载系统 CA 根证书支持 AWS S3 / Cloudflare R2 HTTPS，也支持本地 MinIO HTTP）。只需一个 `--s3-snapshot-uri s3://bucket/prefix`：
  - 空 Pod 冷启动自动从 S3 拉取最新 RDB 恢复；
  - `SAVE`/`BGSAVE` 成功后后台异步上传；
  - 封口的 Kafka/Stream 冷分块后台异步归档（不阻塞 `monoio` 线程），本地 NVMe miss 时自动回源 S3。
- **一键部署与排查（`src/doctor.rs`、`docker-compose.dev.yml`、`deploy/homebrew/rudis.rb`）**：
  - `rudis doctor`：一键检测 `io_uring`/seccomp、`ulimit -n`、`vm.overcommit_memory`、THP 与线上实例指标。
  - `rudis support-bundle`：一键导出自动脱敏后的 `INFO ALL`、`SLOWLOG`、`LATENCY`、`CONFIG GET *`。
  - `docker compose -f docker-compose.dev.yml up`：一键拉起 Rudis（`6379` + `9092` + `9121` + `io_uring` seccomp）、MinIO S3、Prometheus 与 Grafana。
- **Rudis Kubernetes Operator（`deploy/k8s/operator/`）**：沿用 Dragonfly Operator 极简单 CRD 体验（`kind: Rudis`），底层对接标准 Redis/Rudis `INFO replication` 与 `REPLICAOF`（按最高复制偏移量自动选主、自动打 `role=master|replica` 标签、支持 `--kafka-port` / `--s3-snapshot-uri` 与 `io_uring` seccomp）。

---

[← 第 14 篇：集合数据结构、位压缩小字符串与极致内存紧缩实战](14-collection-data-structures-and-memory-packing.md) | [返回系列目录](README.md)
