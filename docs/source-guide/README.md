# Rudis 源码阅读与解读系列（Source Code Deep-Dive & Audit Guide）

本系列面向想**真正读懂、审查并参与贡献 Rudis Rust 源码**的开发者。与偏重架构权衡和压测结果的 [工程技术博客（`docs/blog/zh-CN/`）](../blog/zh-CN/README.md) 不同，本系列直接下沉到真实 `.rs` 源码文件，每篇严格遵循统一的 **6 段式「精读 + 排雷」结构**：

1. **模块地图与调用全景**：在整条请求链路中的位置与边界。
2. **核心数据结构逐字段拆解**：真实 `struct` / `enum` 源码、字节布局与设计原因。
3. **关键热路径逐段精读**：精选 3–5 段最核心的代码（附精确行号），讲清逻辑主线与取舍。
4. **Rust 语法与惯用法小课堂**：大白话拆解本章用到的难懂 Rust 语法（`Rc<RefCell<T>>`、`thread_local!`、`unsafe` 内存布局、原子内存序、`monoio` 协作式异步等）。
5. **代码质量与风险审计清单**：以人类 Code Reviewer 视角列出源码里的真实隐患（`.unwrap()`、`unsafe` 安全前提、并发竞态等）。
6. **验证入口**：对应模块可直接运行的 `cargo test` 命令。

---

## 首批核心主干（已完结，覆盖「一条请求从进来到落库」完整路径）

1. **[第 1 篇：启动与单核无锁世界是怎么建起来的](01-startup-and-thread-per-core.md)**
   `src/main.rs`、`src/server.rs` — 线程绑核、`SO_REUSEPORT`、`monoio` `io_uring` 事件循环、`ShardDb` 零锁隔离。
2. **[第 2 篇：从 TCP 字节流到命令对象 — RESP 解析与连接主循环](02-resp-parser-and-client-loop.md)**
   `src/resp.rs`、`src/connection/client_loop.rs`、`src/connection/squash.rs` — 零拷贝解析、Pipeline 合并与回包复用。
3. **[第 3 篇：跨核路由与 Mailbox 无锁通信](03-router-and-cross-shard-mailbox.md)**
   `src/router.rs`、`src/mailbox.rs` — `N×N` 无锁 SPSC 队列、Dekker 唤醒协议、`MGET`/`MSET` 防撕裂读与 `ShardTxLock`。
4. **[第 4 篇：核心存储引擎 — 40 字节对象布局与 DashTable](04-compact-memory-and-dashtable.md)**
   `src/compact.rs`、`src/table.rs`、`src/shard.rs` — `CompactKey`/`CompactStr` 位压缩、DashTable 可扩展哈希与全库核心 `unsafe` 内存安全审计。

---

## 后续规划（格式定稿后持续扩展）

- **第 5 篇**：集合数据结构（`src/table/hash.rs`、`src/table/stream.rs` 等）
- **第 6 篇**：持久化与主从复制（`src/redis_rdb.rs`、`src/aof.rs`、`src/replication.rs`）
- **第 7 篇**：集群、选主与在线扩缩容（`src/cluster.rs`）
- **第 8 篇**：NVMe 分层、S3 与 Kafka 网关（`src/tiering.rs`、`src/s3.rs`、`src/kafka/log.rs`、`src/kafka/mod.rs`）
- **第 9 篇**：全文检索、HNSW 向量与 Lua 沙箱（`src/search.rs`、`src/vector.rs`、`src/scripting.rs`）
- **第 10 篇**：硬件自配置、Auto-Tune 与灰故障自愈（`src/autoconfig.rs`、`src/autotune.rs`）

---

> **首轮源码审计已顺手修复的 6 处真实隐患（随本系列同期提交）：**
> 1. `src/main.rs`：`RUDIS_FLAGS` 补齐 `--kafka-wal-sync` / `--cross-shard-strict` / `--dual-channel-replication-enabled` / `--repl-rdb-channel`，启动 banner 改用 `env!("CARGO_PKG_VERSION")`。
> 2. `src/server.rs`：Kafka accept 循环接入 `accept_until_shutdown`、`accept_error_ends_listener` 与 `catch_unwind_async` panic 隔离。
> 3. `src/connection/squash.rs`：修复 Pipeline `PUBLISH` 跨核聚合只认 `:1\r\n` 导致单核多订阅者被误计为 `0` 的 Bug。
> 4. `src/connection/client_loop.rs`：防止 `SUBSCRIBE` 抢占活跃 `MULTI` 事务、传播 `QUIT` 并补齐 `PubsubCleanup::drop` 的 `unwatch_keys`。
> 5. `src/table.rs`：补齐 `volatile-ttl` 淘汰路径缺失的 `checked += 1`，修复退化为全表 O(N) 扫描的性能 Bug。
> 6. `src/router.rs`：修复 `ShardTxLock::acquire_with_id` 中 `CancelGuard` 取消竞态窗口（在持 `waiters` 锁期间 drop `rx`），消除极端取消场景下的永久死锁风险。
