# Rudis 源码阅读与解读系列（Source Code Deep-Dive Guide）

本系列面向想**真正读懂并参与贡献 Rudis Rust 源码**的开发者。与偏重架构权衡和压测结果的 [工程技术博客（`docs/blog/zh-CN/`）](../blog/zh-CN/README.md) 不同，本系列直接下沉到真实 `.rs` 源码文件，全系列 **11 篇完结**，每篇严格遵循「先纯文字讲清模块职责与完整执行流，再精选核心真实源码附行内中文注释与 Rust 语法拆解，最后附可直接运行的 `cargo test` 验证命令」的统一体例。

- **Kindle / 电子书版（全 11 篇合集，内嵌等宽英文字体 + 中文字体）**：[rudis-source-guide-zh-CN.epub](rudis-source-guide-zh-CN.epub)

---

## 全系列目录（共 11 篇，已完结）

1. **[第 1 篇：启动与单核无锁世界是怎么建起来的](01-startup-and-thread-per-core.md)**
   `src/main.rs`、`src/server.rs` — 线程绑核、`SO_REUSEPORT`、`monoio` `io_uring` 事件循环、`ShardDb` 零锁隔离。
2. **[第 2 篇：从 TCP 字节流到命令对象 — RESP 解析与连接主循环](02-resp-parser-and-client-loop.md)**
   `src/resp.rs`、`src/connection/client_loop.rs`、`src/connection/squash.rs` — 零拷贝解析、Pipeline 合并与回包复用。
3. **[第 3 篇：跨核路由与 Mailbox 无锁通信](03-router-and-cross-shard-mailbox.md)**
   `src/router.rs`（含 `router_tiering.rs`、`router_pubsub_search.rs`、`router_persistence.rs` 模块化拆分）、`src/mailbox.rs`、`src/server_mailbox.rs` — `N×N` 无锁 SPSC 队列、Dekker 唤醒协议、`MGET`/`MSET` 防撕裂读、`ShardTxLock` 与 `spawn_mailbox_worker` 独立编译单元抽离。
4. **[第 4 篇：核心存储引擎 — 40 字节对象布局与 DashTable](04-compact-memory-and-dashtable.md)**
   `src/compact.rs`、`src/table.rs`、`src/shard.rs` — `CompactKey`/`CompactStr` 位压缩、DashTable 可扩展哈希与全库核心内存布局精读。
5. **[第 5 篇：集合数据结构与 Streams 内部实现](05-collections-and-streams.md)**
   `src/table/hash.rs`、`src/table/stream.rs`、`src/table.rs` — `SmallHash`/`PackedHash`/`PackedList`/`PackedSet`/`PackedZSet`/`ZIndex` 与 `RudisStream` 底层实现。
6. **[第 6 篇：无 `fork()` 持久化（RDB / AOF）与主从复制](06-persistence-and-replication.md)**
   `src/redis_rdb.rs`、`src/aof.rs`、`src/replication.rs` — 流式增量 RDB、`memfd_create` 无盘加载、每分片 AOF、`PSYNC2` 与 `DFLY FLOW` 并行复制。
7. **[第 7 篇：集群、选主与原子槽迁移（ASM）](07-cluster-ha-and-autoscaling.md)**
   `src/cluster.rs`、`src/asm.rs` — 16384 槽路由、Gossip、内建 Sentinel 投票与零停机在线扩缩容状态机。
8. **[第 8 篇：NVMe 分层、零依赖 S3 与原生 Kafka `9092` 网关](08-nvme-tiering-s3-and-kafka-gateway.md)**
   `src/tiering.rs`、`src/s3.rs`、`src/kafka/log.rs`、`src/kafka/mod.rs`、`src/kafka/protocol.rs` — `io_uring` `O_DIRECT` 分层、AWS SigV4、Raw RecordBatch v2、WAL-as-Segment、每核虚拟 Broker 与确定性分区放置、单端口粘性连接迁移、幂等生产者与重启恢复、O(log N) 时间戳 `ListOffsets`、`PSYNC2` `KAFKA.REPLICATE` 多副本 `acks=-1` 与 S3 冷 WAL LRU 缓存。
9. **[第 9 篇：全文检索、HNSW 向量图与 Lua 5.4 沙箱](09-search-vector-and-lua-sandbox.md)**
   `src/search.rs`、`src/vector.rs`、`src/scripting.rs` — BM25 倒排索引、AVX2/AVX-512 HNSW 与乘积量化、每核 Lua VM 沙箱与协作式让出。
10. **[第 10 篇：硬件自配置、Auto-Tune 灰故障自愈与诊断运维](10-autoconfig-autotune-and-ops.md)**
    `src/autoconfig.rs`、`src/autotune.rs`、`src/doctor.rs` — SMT/NUMA 拓扑探测、1 秒闭环自愈（慢从节点/CPU Steal/慢磁盘）与 `rudis doctor`。
11. **[第 11 篇：原生时序引擎（TSDB v2）与三合一统一可观测性](11-timeseries-tsdb-and-unified-observability.md)**
    `src/timeseries/`、`src/observability/`、`src/telemetry.rs` — 32 分片 Gorilla Delta-of-Delta + XOR 位压缩、倒排标签索引、流式降采样、`hash(trace_id) % 32` Span+Log 共置、64 KiB `BufWriter` 二进制 WAL、纯 Rust OTLP Protobuf/Gzip/Chunked 解码、`OBSB` S3 冷归档与 `/api/v1/correlate` 三合一关联查询。
