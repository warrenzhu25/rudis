> **语言：** [English](../07-contributing-guide-and-codebase-map.md) | **中文**

# 第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

前 6 篇讲的是 Rudis **为什么**这样设计。这最后一篇面向动手：如果你想修一个 Bug、补一条缺失的 Redis 命令（比如 Issue #1 `CONFIG GET` 或 Issue #2 `CLUSTER MYSHARDID`），或者优化一条热路径，这里给出了提交第一个高质量 PR 所需的全部代码地图、6 步接入清单和工程红线。

---

## 快速定位 `src/` 模块

Rudis 的请求链路非常清晰：从网络字节流自上而下穿过解析、路由，落到目标 shard 的本地哈希表再原路返回。记住下面这张纵向地图，几秒钟就能找到任何功能的归属文件：

| 模块路径 | 核心职责 | 常见 PR 场景 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 解析、shard 绑核启动、`io_uring`/epoll 初始化、cron 定时任务、`SIGHUP` TLS 热重载 | 新增启动参数或后台维护协程 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 补全或修复配置项（如 Issue #1） |
| `src/resp.rs` | 零拷贝 RESP2/RESP3/Memcached 解析器与 `enum Command` | 新增命令分支或解析新参数 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | Socket 读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 回复编码 | 批处理快路径、RESP3 编解码、客户端限流 |
| `src/router.rs` | Key 哈希路由（`target_shard_and_hash`）、跨核 Mesh（`execute_remote*`）、`XShardWriteGuard` seqlock | 多 key 或跨 shard 编排 |
| `src/shard.rs` | Per-shard actor 循环（`ShardMessage`）、64 字节 `CompactResp`、命令分发 | 把新 `Command` 接到 shard 执行 |
| `src/table.rs`、`src/compact.rs`、`src/packedset.rs`、`src/zindex.rs` | `RudisFlatTable`（DashTable）、`CompactKey`（24 B）、`CompactStr`（16 B）、数据结构与 LRU/LFU | 数据类型命令、TTL、内存布局（Issue #5） |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | RDB v11 读写、AOF 持久化、确定性写命令重编码（`command_to_resp`） | 任何新写命令或 RDB/AOF 变更 |
| `src/replication.rs` | `PSYNC2`、并行全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 主从复制协议与同步逻辑（Issue #4） |
| `src/cluster.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、ASM（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令与高可用（Issue #2、#3） |
| `src/scripting.rs`、`src/acl.rs`、`src/telemetry.rs` | Lua 5.4 VM & Function、ACL 权限、`/metrics` 与 `/healthz`/`/readyz` 探针 | 脚本、安全、HTTP 观测 |
| `src/tiering.rs`、`src/search.rs` | Per-shard NVMe 分层（`TierManager`）、多 shard HNSW 向量检索（`FT.*`） | 分层存储或 AI/向量功能 |

---

## 实战演练：端到端新增一条 Redis 命令

假设你要实现一条集群子命令（如 `CLUSTER MYSHARDID`）或一条新的写命令，完整链路会经过以下 6 个位置：

**第 1 步 — 线级解析（`src/resp.rs`）。** 在 `enum Command`（或子命令枚举）里加分支，并在 `parse_command` 校验参数个数与类型。报错文案请严格对齐 Redis 习惯（如 `ERR wrong number of arguments for '<cmd>' command`），官方 TCL 套件经常断言错误前缀。

**第 2 步 — 注册元数据与 ACL 分类（`src/command_table.rs`、`src/acl.rs`）。** 声明 arity、flags（`readonly`/`write`/`fast`/`noscript`）、key 位置和 ACL 分类（`@read`/`@write`/`@keyspace`/`@admin` 等），保证 `COMMAND`、`COMMAND INFO`、`COMMAND DOCS` 与 ACL 自动同步。

**第 3 步 — 路由与执行（`src/connection/`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）。**
- **单 key 命令**：通过 `router.target_shard_and_hash(key)` 路由并在 `RudisTable`（或 `src/shard.rs`）实现；若是高频单 key 命令，顺便确认能否直接融入 `src/connection/squash.rs` 的 `remote_batches`。
- **无 key 服务端/集群命令**（如 `CLUSTER MYSHARDID`）：直接在 `src/connection/` 或 `src/cluster.rs` 响应，无需跨核转发。
- **多 key 命令**：注意 `cross-shard-strict` 语义（见 `docs/differences.md`），用 `router.execute_remote_many` 或 `squash.rs` 按 shard 聚合。

**第 4 步 — 写命令确定性重编码（`src/aof/encode.rs`）。** 这是写命令最容易踩的坑：**Rudis 对 AOF 和复制没有通用兜底序列化。** 每条写命令都必须在 `command_to_resp` 里显式编成确定性效果（例如把相对过期 `EX 10` 转成绝对 `PEXPIREAT <ms>`，把随机 `SPOP` 转成 `SREM <被弹出元素>`）。如果漏掉这一步，单机单测全绿，但 AOF 重启恢复和主从复制会静默丢写！

**第 5 步 — 兼顾 RESP2 与 RESP3 回复（`src/connection/resp_write.rs`）。** 凡是返回 map（`%N`）、set（`~N`）、double（`,`）或 null（`_\r\n` vs `$-1\r\n`），务必检查 `CURRENT_CLIENT_RESP3`，让 `redis-py 8` 和 `valkey-glide` 原生解码。

**第 6 步 — 在合适层级补测试。** 在对应模块 `tests.rs` 补单测、在 `tests/e2e_commands.rs`（或 `e2e_cluster.rs` / `e2e_replication.rs`）补 TCP 端到端测试；若 Redis 官方 TCL 有对应套件，直接跑一遍确认。

---

## Review 与 CI 严格守卫的 5 条工程红线

理解这五条红线背后的原因，能帮你省下好几轮 CR 往返：

1. **绝不阻塞 Monoio shard 事件循环。** 每条 shard 线程在同一条 `io_uring`/epoll 循环上复用成百上千条连接，一旦在请求协程里调用 `std::thread::sleep`、阻塞 `std::net` 或重同步磁盘 I/O，整核所有连接都会卡死。请统一使用 `monoio::time::sleep` 与异步 I/O。
2. **每个 `unsafe` 块必须带 `// SAFETY:` 注释。** 全 crate 开启 `#![deny(clippy::undocumented_unsafe_blocks)]`，漏注释直接过不了 clippy。若改动涉及 `src/compact.rs` 或 `src/smallhash.rs`，请额外跑 `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh` 验证零 UB。
3. **守住编译期结构体尺寸。** `RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B` 都有编译期断言；`RudisEntry` 多 8 字节在千万 key 下就是 +80 MB。
4. **绝不把真 Bug 藏进 `scripts/tcl_skips/`。** 只有确属架构差异（如无 `fork()`）的用例才允许跳过，且必须在条目上方写明原因。
5. **一个逻辑改动一个 Commit，使用 Conventional Commits 标题。** 如 `feat(cluster): ...`、`fix(commands): ...`、`perf(table): ...`，方便 `git bisect` 和 `--pre-push` 逐 commit 检查。

---

## 本地开发与验证命令

```bash
# 1. 快速开发循环（约 10 秒：格式化、clippy、811 个单测）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 定向跑 TCP 端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. 跑单个 Redis 官方 TCL 测试套
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提 PR 前跑一次完整 pre-push 门禁
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

准备好动手了吗？欢迎直接去 GitHub 认领 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 和 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) —— **Issue #1**（`CONFIG GET` 补全）和 **Issue #2**（`CLUSTER MYSHARDID`）范围清晰、非常适合作为第一个 PR，提完 PR 后自动化 Pre-Review 与 CI 会立刻帮你验证。
