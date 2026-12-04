> **语言：** [English](../07-contributing-guide-and-codebase-map.md) | **中文**

# 第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

前 6 篇讲的是 Rudis **怎么工作**；这篇直接给你**提交第一个 PR 所需的全部实战上下文**，不需要在十万行 Rust 代码里大海捞针。

---

## 1. 代码目录速查（`src/`）

| 路径 | 职责 | 什么时候改这里 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 参数、shard 线程启动、`io_uring`/epoll 初始化、定时任务、TLS `SIGHUP` | 新增启动参数或服务生命周期逻辑 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 新增或修复配置项（如 Issue #1） |
| `src/resp.rs` | 零拷贝 RESP2/RESP3/Memcached 解析器与 `Command` 枚举 | 新增命令或参数选项 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | 客户端读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 编码 | 批处理优化、RESP3 编解码、客户端限流 |
| `src/router.rs` | Key 哈希路由、跨 shard Mesh（`execute_remote*`）、无锁 `MGET`/`MSET`、Pub/Sub 扇出 | 多 key 或跨 shard 命令编排 |
| `src/shard.rs` | Per-shard actor 循环（`ShardMessage`）、`CompactResp` (64 B)、命令分发 | 将新 `Command` 接到 shard 执行 |
| `src/table.rs`、`src/compact.rs`、`src/packedset.rs`、`src/zindex.rs` | `RudisFlatTable` (DashTable)、`CompactKey` (24 B)、`CompactStr` (16 B)、数据结构与 LRU/LFU | 数据类型逻辑、TTL、内存布局（如 Issue #5） |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | RDB v11 读写、AOF 持久化、确定性写命令重编码（`command_to_resp`） | 任何新写命令或持久化格式 |
| `src/replication.rs` | `PSYNC2`、并行全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 主从复制协议与同步逻辑（如 Issue #4） |
| `src/cluster.rs` | Gossip、`CLUSTER *` 命令、`MOVED`/`ASK`、ASM（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令或高可用（如 Issue #2、#3） |
| `src/scripting.rs`、`src/acl.rs`、`src/telemetry.rs` | Lua 5.4 VM & Function、ACL 权限、`/metrics` 与 `/healthz`/`/readyz` 探针 | 脚本、安全、HTTP 观测 |
| `src/tiering.rs`、`src/search.rs` | Per-shard NVMe 分层（`TierManager`）、HNSW 向量检索（`FT.*`） | 分层存储或 AI/向量功能 |

---

## 2. 实战清单：端到端新增一条 Redis 命令

如果你想新增一条命令（或者实现像 Issue #2 `CLUSTER MYSHARDID` 这样的子命令），按这 6 步改即可：

1. **解析（`src/resp.rs`）**：在 `enum Command` 加分支，并在 `parse_command` 校验参数个数与类型（报错文案对齐 Redis：`ERR wrong number of arguments for '<cmd>' command`）。
2. **元数据与 ACL（`src/command_table.rs` / `src/acl.rs`）**：补齐 arity、flags（`readonly`/`write`/`fast`）、key 位置与 ACL 分类，保证 `COMMAND` / `ACL` 自动识别。
3. **路由与执行（`src/connection/squash.rs`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）**：
   - **单 key 命令**：用 `router.target_shard_and_hash(key)` 路由，在 `RudisTable` / `shard.rs` 实现；
   - **无 key 服务端/集群命令**：直接在 `src/connection/` 或 `src/cluster.rs` 处理；
   - **多 key 命令**：注意 `cross-shard-strict` 语义（见 `docs/differences.md`），用 `execute_remote_many` 或 `squash.rs` 按 shard 聚合。
4. **写命令持久化与复制（`src/aof/encode.rs`）**：每条写命令**必须**在 `command_to_resp` 里做确定性重编码（例如把相对过期 `EX 10` 转为绝对 `PEXPIREAT`）。Rudis 没有通用兜底序列化——漏掉这一步会导致 AOF 和从节点静默丢写！
5. **兼顾 RESP2 与 RESP3 回复（`src/connection/resp_write.rs`）**：返回 map（`%N`）、set（`~N`）、double（`,`）或 null（`_\r\n` vs `$-1\r\n`）时检查 `CURRENT_CLIENT_RESP3`。
6. **补齐测试**：在对应模块 `tests.rs` 加单测、在 `tests/e2e_*.rs` 加 TCP 端到端测试；若 Redis 官方 TCL 有覆盖，直接跑对应套件验证。

---

## 3. 五条工程红线（Review 与 CI 强门禁）

1. **禁止阻塞 Monoio shard 事件循环**：不要在请求处理协程里用 `std::thread::sleep`、阻塞 `std::net` 或重同步磁盘 I/O，统一用 `monoio::time::sleep` 与异步 I/O。
2. **每个 `unsafe` 块必须带 `// SAFETY:` 注释**：全 crate 启用 `#![deny(clippy::undocumented_unsafe_blocks)]`；改 `compact.rs`/`smallhash.rs` 需额外跑 `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh`。
3. **守住编译期结构体尺寸**：`RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B`（多 8 字节在千万 key 下就是 +80 MB）。
4. **不要把 Bug 藏进 `scripts/tcl_skips/`**：仅允许因架构差异（如无 `fork()`）跳过 TCL 用例，且必须在条目上方写明原因。
5. **一个逻辑改动一个 Commit，遵循 Conventional Commits**：如 `feat(cluster): ...`、`fix(commands): ...`、`perf(table): ...`。

---

## 4. 本地常用测试命令

```bash
# 1. 快速开发循环（格式化、clippy、811 个单测，约 10 秒）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 跑指定端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- test_name
cargo test --test e2e_replication -- --test-threads=1

# 3. 跑单个 Redis 官方 TCL 测试套
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提 PR 前跑一次完整 pre-push 检查
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

准备动手？可以直接去 GitHub 认领 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 或 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) —— **Issue #1**（`CONFIG GET` 补全）和 **Issue #2**（`CLUSTER MYSHARDID`）非常适合作为第一个 PR。
