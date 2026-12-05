> **语言：** [English](../07-contributing-guide-and-codebase-map.md) | **中文**

# 第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

前 6 篇讲的是 Rudis **为什么**这样设计——从 thread-per-core `io_uring` 引擎、40 字节紧凑哈希条目，到无 `fork()` 快照、内建高可用、NVMe 分层存储以及 5 层测试金字塔。这第 7 篇面向真正动手写代码的你。

无论你是想修一个隐蔽 Bug、补一条缺失的 Redis 命令（比如 Issue #1 `CONFIG GET` 或 Issue #2 `CLUSTER MYSHARDID`），还是想从热路径里再抠出几十纳秒，直接空降一个体量不小的系统级 Rust 仓库往往无从下手。这篇指南给出完整的心智模型、单条命令的全链路追踪、模块地图、6 步接入清单以及 5 条工程红线，帮你干净利落地合入第一个 PR。

---

## 代码导览：一条命令的完整生命周期

熟悉 Rudis 代码库最快的方法，是跟着一条请求走完它从 TCP 字节流进入网卡、落盘/改表，再把响应写回客户端的全过程。

假设客户端发来一条单 key 写命令 `SET foo bar`，或者一条 pipeline 批处理里的 `MGET k1 k2`（其中 `k1` 落在 Shard 0，`k2` 落在 Shard 3）。这些字节在 `src/` 里的完整流转路径如下：

```text
  客户端 TCP Socket (io_uring / epoll)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. 连接读写循环  —  src/connection/client_loop.rs                    │
  │    将原始网络字节读入当前连接的 Monoio 缓冲区                         │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. 零拷贝解析器  —  src/resp.rs 与 src/resp/                         │
  │    将 RESP2 / RESP3 / Memcached 帧解析为 enum Command                │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Pipeline 聚合器（Squasher） —  src/connection/squash.rs           │
  │    把连续的 pipeline 命令按目标 shard 折叠成 `remote_batches`        │
  │    （遇到阻塞或状态变更类特殊命令时先刷出当前批次）                    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. Shard 路由与跨核 Mesh  —  src/router.rs                           │
  │    哈希定位（`target_shard_and_hash`）→ 本核快路径 或                 │
  │    无锁跨核 Mesh（`execute_remote*`、`XShardWriteGuard` 顺序锁）     │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. Shard Actor 与存储表  —  src/shard.rs → src/table.rs (& table/)   │
  │    绑核运行的 `ShardDb` 消费 `ShardMessage`                          │
  │    独占访问本地 `RudisTable` / `RudisFlatTable`（全程零互斥锁！）     │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. 持久化与主从复制            │  │ 6b. 紧凑回复回传                 │
  │     src/aof/encode.rs          │  │     64 字节 `CompactResp`        │
  │     src/aof.rs, replication.rs │  │     （≤30 字节内联，零堆分配）   │
  │     确定性重编码               │  └─────────────────────────────────┘
  │     （`command_to_resp`）      │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 编码与批量刷写    │
                                      │    src/connection/resp_write.rs │
                                      │    单次 io_uring 批量写出响应    │
                                      └─────────────────────────────────┘
```

下面逐跳拆解每一层在做什么，以及**为什么边界要划在这里**：

1. **Socket 读取（`src/connection/client_loop.rs`）：** 每条接入的 TCP 连接归属某一条绑核 shard 线程上的 Monoio 异步任务。读缓冲完全线程私有，没有任何跨线程锁开销。
2. **零拷贝解析（`src/resp.rs` 与 `src/resp/`）：** 解析器把 RESP2、RESP3 或 Memcached 帧直接解成 `enum Command` 枚举变体，参数尽量以 `Bytes` 切片复用读缓冲，而不是给每个参数新分配 `String`。参数个数不对或语法非法会在这里立刻拦截，不浪费后续 shard 调度。
3. **Pipeline 聚合（`src/connection/squash.rs`）：** 如果客户端在一个 TCP 包里塞了 32 条命令，逐条发跨核消息会把 mailbox 淹没在原子操作开销里。`squash.rs` 会检查每条命令（通过 `is_special_pipeline_cmd` 识别 `MULTI`/`EXEC`、`BLPOP`、`SUBSCRIBE`、`SELECT`、`WAIT` 等必须充当屏障的命令），把普通命令按目标 shard 折叠进 `remote_batches`，每个目标 shard 只发一次批次消息。
4. **路由与跨核转发（`src/router.rs` 与 `src/connection/cmd_meta.rs`）：** `cmd_meta.rs` 负责从 `Command` 里提取 key，`router.target_shard_and_hash(key)` 一次算出哈希值和归属 shard 编号。如果 key 就在**当前** shard 线程，直接本地执行；若落在别的核，则通过 `router.rs` 的无锁跨核 Mesh（`execute_remote*`）派发。对于 `MGET k1 k2` 这类跨 shard 多 key 命令，路由层向 Shard 0 和 Shard 3 扇出子请求，并用 `XShardWriteGuard` 顺序锁协调跨核一致性。
5. **Shard 执行与查表（`src/shard.rs` → `src/table.rs` 与 `src/table/`）：** 每个物理核独占自己的 `ShardDb`（`src/shard.rs`），以单线程 actor 循环消费 `ShardMessage`，并独占本地的 `RudisTable` / `RudisFlatTable`（DashTable）——没有 `RwLock`，没有 `Mutex`，没有伪共享。各数据类型的具体实现按类型拆在 `src/table/` 子目录下（`string.rs`、`hash.rs`、`list.rs`、`set.rs`、`zset.rs`、`stream.rs`、`bitmap.rs`、`hyperloglog.rs`）。
6. **确定性 AOF 与主从复制（`src/aof/encode.rs`、`src/aof.rs`、`src/replication.rs`）：** 所有写命令都会先经 `command_to_resp` 重编码为确定性线级命令，再追加到 AOF 缓冲并广播给从节点。
7. **紧凑回复与批量写出（`CompactResp` → `src/connection/resp_write.rs`）：** 远端 shard 通过 64 字节的 `CompactResp` 返回结果，30 字节以内的回复（如 `OK`、整数、简单错误、短字符串）全部内联存放，跨核传递零堆分配。最后 `resp_write.rs` 按当前连接的 RESP2/RESP3 模式写入发送缓冲，把整批 pipeline 的回复合并成一次 `io_uring` 写提交刷回客户端。

把这 7 步刻进脑子里，整个代码库的结构就会瞬间清晰。

---

## 模块地图：快速定位 `src/` 下的任何功能

顺着上面这条纵向数据流，几秒钟就能定位到任何功能的归属文件：

| 模块路径 | 核心职责 | 常见 PR 场景 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 解析、shard 绑核启动、`io_uring`/epoll 初始化、cron 定时任务、`SIGHUP` TLS 热重载 | 新增启动参数或后台维护协程 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 补全或修复配置项（如 Issue #1） |
| `src/resp.rs`、`src/resp/` | 零拷贝 RESP2/RESP3/Memcached 解析器（`spec.rs`、`parse/`）与 `enum Command` | 新增命令分支或解析新参数 |
| `src/command_info.rs`、`src/command_docs.rs`、`src/connection/cmd_meta.rs` | `COMMAND` / `INFO` / `DOCS` 元数据、key 提取（`cmd_single_key`、`for_each_cmd_key`） | 为新命令注册元数据与 key 位置 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | Socket 读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 回复编码 | 批处理快路径、RESP3 编解码、客户端限流 |
| `src/router.rs` | Key 哈希路由（`target_shard_and_hash`）、跨核 Mesh（`execute_remote*`）、`XShardWriteGuard` 顺序锁 | 多 key 或跨 shard 编排 |
| `src/shard.rs` | Per-shard actor 循环（`ShardDb`、`ShardMessage`）、64 字节 `CompactResp`、命令分发 | 把新 `Command` 接到 shard 执行 |
| `src/table.rs`、`src/table/`、`src/compact.rs`、`src/packedset.rs`、`src/zindex.rs` | `RudisFlatTable`（DashTable）、`CompactKey`（24 B）、`CompactStr`（16 B）、数据结构与 LRU/LFU | 数据类型命令、TTL、内存布局（Issue #5） |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | RDB v11 读写、AOF 持久化、确定性写命令重编码（`command_to_resp`） | 任何新写命令或 RDB/AOF 变更 |
| `src/replication.rs` | `PSYNC2`、并行全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 主从复制协议与同步逻辑（Issue #4） |
| `src/cluster.rs`、`src/asm.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、ASM（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令与高可用（Issue #2、#3） |
| `src/scripting.rs`、`src/acl.rs`、`src/acl_categories.rs`、`src/telemetry.rs` | Lua 5.4 VM & Function、ACL 权限与分类、`/metrics` 与 `/healthz`/`/readyz` 探针 | 脚本、安全、HTTP 观测 |
| `src/tiering.rs`、`src/search.rs`、`src/vector.rs` | Per-shard NVMe 分层（`TierManager`）、多 shard HNSW 向量与全文检索（`FT.*`） | 分层存储或 AI/向量功能 |

---

## 实战演练：端到端新增一条 Redis 命令

假设你要实现一条无 key 的集群子命令（例如 Issue #2 的 `CLUSTER MYSHARDID`），或者一条全新的单 key 写命令。完整接入会依次经过以下 **6 个检查点**：

### 第 1 步 — 线级解析（`src/resp.rs` 与 `src/resp/`）
在 `enum Command`（或 `ClusterSubcommand` 等子命令枚举）里新增变体，并在 `parse_command` / `build_command` 中完成解析。

**避坑提示：** 务必在解析阶段就完成参数个数与类型校验，并严格对齐 Redis 的报错文案（如 `ERR wrong number of arguments for '<cmd>' command`、`ERR value is not an integer or out of range`）。Redis 官方 TCL 套件和不少客户端 SDK 会直接断言错误前缀，而不仅仅检查是否返回了错误。

### 第 2 步 — 注册元数据、Key 位置与 ACL 分类（`src/connection/cmd_meta.rs`、`src/command_info.rs`、`src/acl.rs`）
解析器认出命令后，需要让所有外围子系统同步知道它的属性：
- 在 **`src/connection/cmd_meta.rs`** 里，把新变体加入 `cmd_single_key` / `cmd_primary_key` / `for_each_cmd_key`（只要它涉及 key）以及命令名/标志辅助函数。它同时驱动 shard 路由和 key 级 ACL 权限校验。
- 检查 **`src/command_info.rs`** 与 **`src/acl_categories.rs`**（分别由 `scripts/gen_command_docs.py` 和 `scripts/gen_acl_categories.py` 基于上游 Valkey 命令表生成）。由于 `command_info.rs` 会动态探测 `crate::resp::build_command` 来决定暴露哪些命令，标准 Redis/Valkey 命令只要被解析器支持，就会自动同步出现在 `COMMAND`、`COMMAND INFO`、`COMMAND DOCS` 与 ACL 分类（`@read`、`@write`、`@keyspace`、`@admin`）中——你只需确认 flags（`readonly`、`write`、`fast`、`noscript`）与 ACL 分类符合预期即可。

### 第 3 步 — 路由与执行（`src/connection/`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）
按命令的作用域选择对应执行路径：
- **单 key 命令：** 通过 `router.target_shard_and_hash(key)` 路由，经由 `src/shard.rs` 的 `ShardDb` 分发，把核心数据结构逻辑写在 `RudisTable`（`src/table.rs` 或对应 `src/table/<类型>.rs`）。如果是高频单 key 命令，顺便确认它能否直接融入 `src/connection/squash.rs` 的 `remote_batches` 而无需打断批处理；反过来，如果它会改变连接状态或阻塞连接，务必加进 `is_special_pipeline_cmd` 让聚合器先刷出前序批次。
- **无 key 服务端/集群命令（如 `CLUSTER MYSHARDID`）：** 直接在 `src/connection/command.rs` / `src/connection/local_command.rs` 或 `src/cluster.rs` 响应，无需跨 shard mailbox 跳转。
- **多 key 命令：** 对照 [`docs/differences.md`](../../differences.md) 确认 `cross-shard-strict` 语义，使用 `router.execute_remote_many` 或 `squash.rs` 按目标 shard 聚合批处理，不要在循环里逐个 key 串行跨核往返。

### 第 4 步 — 写命令确定性重编码（`src/aof/encode.rs`）
这是所有写命令最容易踩、也最致命的坑：**Rudis 对 AOF 和主从复制没有通用兜底序列化。**

每一条会修改状态的写命令，都必须在 `command_to_resp`（`src/aof/encode.rs`）里显式写一条分支，把命令重编码为**确定性**的状态变更。例如：
- 带相对过期时间的 `SET k v EX 10`，必须改写为绝对毫秒时间戳（`PEXPIREAT <ms>`），否则一小时后重放 AOF 会把本该过期的 key 复活。
- 带随机性的 `SPOP myset`，必须改写为 `SREM myset <实际弹出的元素>`，确保从节点删掉的与主节点是同一个元素。

如果漏掉这一步，单机单测和基础 E2E 都会全绿，但一跑 AOF 重启恢复测试或主从 `DEBUG DIGEST` 校验就会静默漂移！

### 第 5 步 — 兼顾 RESP2 与 RESP3 回复（`src/connection/resp_write.rs`）
凡是返回 map（`%N`）、set（`~N`）、浮点数 double（`,`）或空值（RESP3 的 `_\r\n` vs. RESP2 的 `$-1\r\n`），务必在 `src/connection/resp_write.rs` 中检查 `CURRENT_CLIENT_RESP3`。把这里写对，默认协商 RESP3 的 `redis-py 8` 和 `valkey-glide` 才能原生解码，而不会抛出协议解析异常。

### 第 6 步 — 在合适层级补齐测试
测试范围应与改动匹配：
- 在对应模块的 `tests.rs` 里补快速单测（如 `src/resp/tests.rs`、`src/table/tests.rs`、`src/aof/tests.rs`）；
- 在 `tests/e2e_commands.rs`（或 `e2e_cluster.rs` / `e2e_replication.rs` / `e2e_persistence.rs`）补 TCP 端到端测试；
- 如果上游 Redis 官方 TCL 有覆盖该特性的测试套，直接对着 release 构建跑一遍，往往能顺手扫清你想不到的边界情况。

---

## Review 与 CI 严格守卫的 5 条工程红线

理解这五条红线背后的原因，能帮你省下好几轮 Code Review 往返：

1. **绝不阻塞 Monoio shard 事件循环。** 每条 shard 线程在同一条 `io_uring`/epoll 循环上协作复用成百上千条连接。一旦在请求协程里调用 `std::thread::sleep`、阻塞式 `std::net` 或重同步磁盘 I/O，绑在该核上的所有连接都会一起卡死，整核 p99 尾延迟瞬间失控。请统一使用 `monoio::time::sleep` 和 Monoio 异步 I/O 原语。
2. **每个 `unsafe` 块必须带 `// SAFETY:` 注释。** 全 crate 开启了 `#![deny(clippy::undocumented_unsafe_blocks)]`，漏写安全证明直接过不了 `cargo clippy`。如果改动涉及 `src/compact.rs` 或 `src/smallhash.rs`，请额外运行 `scripts/miri_compact.sh` 或 `scripts/miri_smallhash.sh`，证明零未定义行为。
3. **守住编译期结构体尺寸。** `RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B` 都有编译期断言兜底。这些预算来之不易：`RudisEntry` 多 8 字节在千万 key 下就是 **+80 MB** 内存；`CompactResp` 一旦超过 64 字节，每次跨 shard 回传都会多踩一条 CPU cache line。
4. **绝不把真 Bug 藏进 `scripts/tcl_skips/`。** Skip 清单只收容有据可查的架构差异（比如 Rudis 无 `fork()`），且必须在条目上方写明原因。已支持特性对应的 TCL 用例挂了，那是需要修的 Bug，不是该加的 skip。
5. **一个逻辑改动一个 Commit，使用 Conventional Commits 标题。** 保持 commit 原子且可二分（`feat(cluster): ...`、`fix(commands): ...`、`perf(table): ...`）。因为 `ci_local.sh --pre-push` 会逐个 commit 校验你的分支，干净的原子提交能让 `git bisect` 和推送前检查都又快又省心。

---

## 本地开发与验证循环

从最快的反馈环往外逐层验证——能 10 秒查出的笔误，没必要等 20 分钟全量 CI：

```bash
# 1. 快速内循环（约 10 秒：格式化、clippy、811 个单测）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 定向跑 TCP 端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. 对着 release 构建跑单个 Redis 官方 TCL 测试套
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提 PR 前跑一次完整 pre-push 门禁
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

> **提示：** 单个 `e2e_*` 集成测试二进制内部会绑定固定本地端口，因此直接用 `cargo test` 跑 `e2e_replication` 等套件时需要加 `--test-threads=1`。而在 `scripts/ci_local.sh` 里，每个测试二进制都会被包在独立的 Linux 网络命名空间（`unshare -rn`）中，所以多个二进制可以安全并行。

---

## 准备好认领你的第一个 Issue 了吗？

欢迎直接前往 GitHub 浏览 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 与 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted)。**Issue #1**（`CONFIG GET` 补全）和 **Issue #2**（`CLUSTER MYSHARDID`）边界清晰、无需大动存储引擎，正好能完整走一遍上面这套开发与验证流程——提完 PR 后，自动化 PR Pre-Review 与 CI 会立刻帮你验证。
