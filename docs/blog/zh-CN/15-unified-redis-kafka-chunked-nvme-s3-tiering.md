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

## 3. 实测 Benchmark：4 分片 Kafka 吞吐 + 分块 NVMe 省内存效果

测试环境：32 物理核 Linux VM（`taskset -c 0-23`，release 编译，`--threads 4 --kafka-port 19099 --aof false`），使用 `scripts/benchmark_kafka.py` 4 并发纯 Python 客户端跨 4 分片收发 200,000 × 256 B 消息（原始净负载 **48.83 MB**，每批 100 条）：

| 指标 | Rudis（4 分片，分块 NVMe Tiering 开启） |
|---|---:|
| **Produce 吞吐** | **661,924.5 msgs/sec**（**161.60 MB/s**） |
| **Produce 批次延迟（P50 / P99）** | **0.349 ms** / **3.690 ms** |
| **Fetch 吞吐（跨冷 NVMe + 热 RAM）** | **640,059.5 msgs/sec**（**156.26 MB/s**） |
| **Fetch 批次延迟（P50 / P99）** | **5.792 ms** / **8.612 ms** |
| **原始消息净负载** | **48.83 MB** |
| **进程 RSS（写入前 → 写入后）** | `20.56 MB` → `27.55 MB`（**ΔRSS = 6.99 MB**） |
| **相对原始负载的内存节省** | **−85.7%** |

即便在纯 Python 客户端驱动且每批做完整 RecordBatch v2 CRC32C 校验的情况下，4 个 shard 依然跑出 **66 万+/s Produce**、**64 万+/s Fetch**，同时靠分块落盘把 **85.7%** 的历史消息体积从内存中卸载到 NVMe。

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
