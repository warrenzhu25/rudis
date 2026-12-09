# Rudis 源码阅读与解读系列（Source Code Deep-Dive & Audit Guide）

本系列面向想**真正读懂、审查并参与贡献 Rudis Rust 源码**的开发者。与偏重架构权衡和压测结果的 [工程技术博客（`docs/blog/zh-CN/`）](../blog/zh-CN/README.md) 不同，本系列直接下沉到真实 `.rs` 源码文件，全系列 **10 篇完结**，每篇严格遵循统一的 **6 段式「精读 + 排雷」结构**：

1. **模块地图与调用全景**：在整条请求链路中的位置与边界。
2. **核心数据结构逐字段拆解**：真实 `struct` / `enum` 源码、字节布局与设计原因。
3. **关键热路径逐段精读**：精选 3–5 段最核心的代码（附精确行号），讲清逻辑主线与取舍。
4. **Rust 语法与惯用法小课堂**：大白话拆解本章用到的难懂 Rust 语法（`Rc<RefCell<T>>`、`thread_local!`、`unsafe` 内存布局、原子内存序、SIMD intrinsics、`monoio` 协作式异步等）。
5. **代码质量与风险审计清单**：以人类 Code Reviewer 视角列出源码里的真实隐患（`.unwrap()`、`unsafe` 安全前提、并发竞态、DoS 边界等）。
6. **验证入口**：对应模块可直接运行的 `cargo test` 命令。

- **Kindle / 电子书版（全 10 篇合集，内嵌等宽英文字体 + 中文字体）**：[rudis-source-guide-zh-CN.epub](rudis-source-guide-zh-CN.epub)

---

## 全系列目录（共 10 篇，已完结）

1. **[第 1 篇：启动与单核无锁世界是怎么建起来的](01-startup-and-thread-per-core.md)**
   `src/main.rs`、`src/server.rs` — 线程绑核、`SO_REUSEPORT`、`monoio` `io_uring` 事件循环、`ShardDb` 零锁隔离。
2. **[第 2 篇：从 TCP 字节流到命令对象 — RESP 解析与连接主循环](02-resp-parser-and-client-loop.md)**
   `src/resp.rs`、`src/connection/client_loop.rs`、`src/connection/squash.rs` — 零拷贝解析、Pipeline 合并与回包复用。
3. **[第 3 篇：跨核路由与 Mailbox 无锁通信](03-router-and-cross-shard-mailbox.md)**
   `src/router.rs`、`src/mailbox.rs` — `N×N` 无锁 SPSC 队列、Dekker 唤醒协议、`MGET`/`MSET` 防撕裂读与 `ShardTxLock`。
4. **[第 4 篇：核心存储引擎 — 40 字节对象布局与 DashTable](04-compact-memory-and-dashtable.md)**
   `src/compact.rs`、`src/table.rs`、`src/shard.rs` — `CompactKey`/`CompactStr` 位压缩、DashTable 可扩展哈希与全库核心 `unsafe` 内存安全审计。
5. **[第 5 篇：集合数据结构与 Streams 内部实现](05-collections-and-streams.md)**
   `src/table/hash.rs`、`src/table/stream.rs`、`src/table.rs` — `SmallHash`/`PackedHash`/`PackedList`/`PackedSet`/`PackedZSet`/`ZIndex` 与 `RudisStream` 底层实现。
6. **[第 6 篇：无 `fork()` 持久化（RDB / AOF）与主从复制](06-persistence-and-replication.md)**
   `src/redis_rdb.rs`、`src/aof.rs`、`src/replication.rs` — 流式增量 RDB、`memfd_create` 无盘加载、每分片 AOF、`PSYNC2` 与 `DFLY FLOW` 并行复制。
7. **[第 7 篇：集群、选主与原子槽迁移（ASM）](07-cluster-ha-and-autoscaling.md)**
   `src/cluster.rs`、`src/asm.rs` — 16384 槽路由、Gossip、内建 Sentinel 投票与零停机在线扩缩容状态机。
8. **[第 8 篇：NVMe 分层、零依赖 S3 与原生 Kafka `9092` 网关](08-nvme-tiering-s3-and-kafka-gateway.md)**
   `src/tiering.rs`、`src/s3.rs`、`src/kafka/log.rs`、`src/kafka/mod.rs`、`src/kafka/protocol.rs` — `io_uring` `O_DIRECT` 分层、AWS SigV4 签名与 Raw RecordBatch v2 + WAL-as-Segment。
9. **[第 9 篇：全文检索、HNSW 向量图与 Lua 5.4 沙箱](09-search-vector-and-lua-sandbox.md)**
   `src/search.rs`、`src/vector.rs`、`src/scripting.rs` — BM25 倒排索引、AVX2/AVX-512 HNSW 与乘积量化、每核 Lua VM 沙箱与协作式让出。
10. **[第 10 篇：硬件自配置、Auto-Tune 灰故障自愈与诊断运维](10-autoconfig-autotune-and-ops.md)**
    `src/autoconfig.rs`、`src/autotune.rs`、`src/doctor.rs` — SMT/NUMA 拓扑探测、1 秒闭环自愈（慢从节点/CPU Steal/慢磁盘）与 `rudis doctor`。

---

> **全库源码审计已同步修复的 14 处真实 Bug / 隐患：**
> - **核心路径（Ch01–04）**：`RUDIS_FLAGS` 漏登记 4 个 CLI 参数、`Kafka` accept 循环缺少优雅关停与 `catch_unwind_async` 隔离、Pipeline `PUBLISH` 多订阅者计数错误、`SUBSCRIBE` 抢占 `MULTI` 事务、`volatile-ttl` 淘汰退化为 O(N) 扫描、`ShardTxLock` 取消竞态死锁。
> - **子系统与安全边界（Ch05–10）**：`hset_single_field_with_hash` / `hgetdel` / `hpersist` 的 `hash_field_expires` 清理与 fast-path 恢复、Cluster `PUB`/`SPUB` 整数溢出防 DoS、`FAILOVER_AUTH_REQUEST` 原子 CAS 防双投、`cmsgpack.unpack` 递归深度限制防栈溢出 DoS、`FilterParser::parse_pow` 深度限制补齐、S3 HTTPS `rustls::ClientConfig` 全局缓存、`KafkaReader`/`log.rs` 负数长度与加法溢出防护、`rudis doctor` `$-1` 脱敏状态机修复。
