> **语言：** [English](../13-contributing-guide-and-codebase-map.md) | **中文**

# 第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 13 篇（终章）。*

前 12 篇讲的是 Rudis **为什么**这样设计——从 thread-per-core `io_uring` 引擎、40 字节条目与紧凑集合结构，到无 `fork()` 快照、在线集群扩缩容、NVMe/S3 分层、原生 Kafka 网关、自动驾驶式 `AUTOTUNE`、Kubernetes Operator 以及 5 层验证金字塔。这最后一篇面向真正动手写代码的你。

无论你是想修一个隐蔽 Bug、补一条缺失的 Redis 或 Kafka 命令，还是想从热路径里再抠出几十纳秒，直接空降一个体量不小的系统级 Rust 仓库往往无从下手。这篇终章给出完整的心智模型、单条命令全链路追踪、最新模块地图、6 步接入清单以及 5 条工程红线，帮你干净利落地合入第一个 PR。

---

## 1. 代码导览：一条命令的完整生命周期

熟悉 Rudis 代码库最快的方法，是跟着一条请求走完它从 TCP 字节流进入网卡、改表落盘，再把响应写回客户端的全过程。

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
  │    把连续 pipeline 命令按目标 shard 折叠成 `remote_batches`           │
  │    （遇到阻塞或状态变更类特殊命令时先刷出当前批次）                    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 分片路由与跨核 Mesh  —  src/router.rs                             │
  │    计算 key 哈希（`target_shard_and_hash`）→ 本地快路径 或           │
  │    无锁跨分片 Mesh（`execute_remote*`、`XShardWriteGuard`）          │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. 分片 Actor 与存储引擎  —  src/shard.rs → src/table.rs (& table/)  │
  │    `ShardDb` 在绑定核心上处理 `ShardMessage`                         │
  │    独占访问 `RudisTable` / `RudisFlatTable`（零互斥锁！）             │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. 持久化与复制                │  │ 6b. 紧凑响应返回                │
  │     src/aof/encode.rs          │  │     64 字节 `CompactResp`       │
  │     src/aof.rs, replication.rs │  │     （<=30 B 零堆内联）         │
  │     确定性重编码               │  └─────────────────────────────────┘
  │     （`command_to_resp`）      │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 编码与批量回写   │
                                      │    src/connection/resp_write.rs │
                                      │    单次 `io_uring` 批量写回     │
                                      └─────────────────────────────────┘
```

1. **网络读取（`src/connection/client_loop.rs`，单连接 TCP 读写循环）：** 每条 TCP 连接归属单个绑核分片线程上的 Monoio（`io_uring`）异步任务，零跨线程锁。
2. **零拷贝解析（`src/resp.rs`、`src/resp/`）：** 将 **RESP2/RESP3**（Redis TCP 线协议第 2/3 版；RESP3 原生支持 Map、Set、浮点数与带类型 Null）或 Memcached 帧直接解析为 `enum Command`，基于读缓冲切片 `Bytes`。
3. **Pipeline 聚合（`src/connection/squash.rs`）：** 当客户端使用 **Pipeline**（在单条连接上连续发送多条命令而不逐条等待响应）时，聚合器会检查屏障命令（`is_special_pipeline_cmd`，如 `MULTI`/`EXEC`、`BLPOP`、`SUBSCRIBE`、`SELECT`、`WAIT`），将其余普通命令按目标分片折叠为 `remote_batches`。
4. **分片路由（`src/router.rs`——Rudis 的 `Router` 与跨核 Mesh，配合 `src/connection/cmd_meta.rs`）：** 提取 key、计算哈希与归属分片（`target_shard_and_hash`），本地直接执行或通过无锁跨核 Mesh（`execute_remote*`）配合 `XShardWriteGuard`（基于条纹 **Seqlock**——一种让读者无需加互斥锁即可检测并发写并重试的无锁序列号计数器——的跨分片写屏障）协调执行。
5. **分片执行与存储（`src/shard.rs` → `src/table.rs`、`src/table/`）：** 每个核心的 `ShardDb`（独占一份 key 分区的单核分片 Actor）独占自己的 `RudisFlatTable`（Rudis 的扁平 DashTable 哈希表），无 `Mutex`、无 `RwLock`、无伪共享。
6. **确定性 AOF 与复制（`src/aof/encode.rs`、`src/aof.rs`、`src/replication.rs`）：** 每条写命令经由 `command_to_resp`（确定性线协议重编码器）重编码后再写入 **AOF**（Append-Only File 持久化日志）并发送给副本。
7. **紧凑响应与批量回写（`CompactResp` → `src/connection/resp_write.rs`）：** 30 字节以内响应直接内联在 64 字节 `CompactResp`（固定尺寸内联响应信封）中零分配返回，再经单次 `io_uring` 批量刷回客户端。

---

## 2. 模块地图：速查 `src/` 与 `deploy/`

| 模块路径 | 核心职责 | 常见 PR 类型 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 参数解析、分片绑核、`io_uring`/epoll 启动、定时心跳、`SIGHUP` TLS 热重载 | 新增启动参数或后台维护任务 |
| `src/autoconfig.rs`、`src/autotune.rs`、`src/timeseries.rs` | 硬件自动配置（SMT/NUMA/IRQ/cgroup）、闭环 `AUTOTUNE`、`TS.*` 自监控、三大灰故障保护 | 拓扑探测、调优策略、告警规则 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 新增或修复配置项 |
| `src/resp.rs`、`src/resp/` | 零拷贝 RESP2/RESP3/Memcached 解析器（`spec.rs`、`parse/`）与 `enum Command` | 新增命令变体或选项解析 |
| `src/command_info.rs`、`src/command_docs.rs`、`src/connection/cmd_meta.rs` | `COMMAND`/`INFO`/`DOCS` 元数据、key 提取（`cmd_single_key`、`for_each_cmd_key`） | 注册命令元数据与 key 规格 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | 连接读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 响应编码 | 批处理快路径、RESP3 协议格式 |
| `src/router.rs`、`src/block.rs` | key 哈希、跨分片 Mesh（`execute_remote*`）、1,024 条带 Seqlock、零轮询 `BlockHub`（`BLPOP` 等阻塞命令的等待注册表） | 多键编排或阻塞唤醒 |
| `src/shard.rs` | 单分片 Actor 循环（`ShardDb`、`ShardMessage`）、64 字节 `CompactResp`、命令分发 | 将 `Command` 接入分片执行 |
| `src/table.rs`、`src/table/`、`src/compact.rs`、`src/smallhash.rs`、`src/packed*.rs`、`src/zindex.rs` | `RudisFlatTable`（DashTable）、`CompactKey`（24 B）、`CompactStr`（16 B）、紧凑集合（`SmallHash`、`PackedHash`、`PackedList`、`PackedSet`、`PackedZSet`、`ZIndex`） | 数据结构命令、TTL、内存布局 |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | **RDB** v11 二进制快照读写、流式增量 RDB 解析、AOF 持久化、确定性 `command_to_resp` | 新增写命令或 RDB/AOF 改动 |
| `src/replication.rs` | `PSYNC2`、并行 `DFLY FLOW` 全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 复制协议与故障切换同步 |
| `src/cluster.rs`、`src/asm.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、原子槽迁移（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令与高可用 |
| `src/pubsub.rs`、`src/kafka/mod.rs`、`src/kafka/protocol.rs` | 分段位图 Pub/Sub 与 `SPUBLISH`、原生 Kafka 二进制网关（`--kafka-port 9092`）、RecordBatch v2 + CRC32C、Consumer Group | 消息路由、Kafka API、Stream 互通 |
| `src/tiering.rs`、`src/s3.rs` | 每分片 `O_DIRECT` NVMe 分层（`ShardTierManager`）、Stream/Kafka 分块卸载、零依赖 AWS SigV4 S3 客户端（4-Worker 池、RDB 恢复/备份、冷分块归档） | 分层存储、S3 对象存储 |
| `src/search.rs`、`src/vector.rs`、`src/scripting.rs`、`src/acl.rs`、`src/telemetry.rs` | 原生 `FT.*` / **HNSW**（图向量索引）/ **PQ**（乘积量化）/ `SEMANTIC.*`、Lua 5.4 VM 与 **VLL**（超轻量锁）、**ACL**（按用户权限控制）、`/metrics` 与 `/healthz`/`/readyz` | 检索、向量 AI、Lua、安全与可观测 |
| `src/doctor.rs` | `rudis doctor`（主机/在线体检）与自动脱敏 `rudis support-bundle`（诊断包导出） | 排障诊断与开发者体验 |
| `deploy/k8s/operator/` | Go Kubernetes Operator（`rudis.io/v1alpha1`、`kind: Rudis` **CRD**），支持最高偏移量 `REPLICAOF` 切换与 `io_uring` seccomp | K8s CRD、Reconciler 与 **RBAC**（角色权限） |

---

## 3. 实战清单：端到端新增一条 Redis 命令

每一条新命令都会依次经过同样的 **6 个检查点**：

1. **线协议解析（`src/resp.rs` 与 `src/resp/`）：** 在 `enum Command` 新增变体并接入 `parse_command` / `build_command`。入口即校验参数数量与类型，严格对齐 Redis 原生错误前缀（`ERR wrong number of arguments for '<cmd>' command`、`ERR value is not an integer or out of range`），官方 **TCL 测试套件**（Redis/Valkey 官方 Tcl 集成兼容测试）与多个 SDK 会逐字断言错误前缀。
2. **注册元数据、Key 规格与 ACL（`src/connection/cmd_meta.rs`、`src/command_info.rs`、`src/acl_categories.rs`）：** 在 `cmd_single_key` / `cmd_primary_key` / `for_each_cmd_key` 中补齐变体，驱动分片路由与按 key **ACL**（访问控制列表）鉴权。`command_info.rs` 会动态探测 `crate::resp::build_command`，标准上游命令接入解析器后会自动出现在 `COMMAND`、`COMMAND INFO`、`COMMAND DOCS` 与 ACL 分类中——只需核对标志位（`readonly`、`write`、`fast`、`noscript`）。
3. **路由与执行（`src/connection/`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）：**
   - *单 key 命令：* 经 `target_shard_and_hash(key)` 路由，在 `ShardDb` 分发并在 `RudisTable` / `src/table/<type>.rs` 实现，同时核对 `squash.rs` 的 `is_special_pipeline_cmd`。
   - *无 key 管理/集群命令：* 直接在 `src/connection/command.rs` / `local_command.rs` 或 `src/cluster.rs` 处理。
   - *多 key 命令：* 遵守 `cross-shard-strict`（见 `docs/differences.md`），通过 `execute_remote_many` 或 `squash.rs` 按分片合批。
4. **确定性 AOF 与复制编码（`src/aof/encode.rs`）：** **Rudis 没有通用的 AOF/复制兜底序列化器。** 每条写命令必须在 `command_to_resp` 中显式编码其确定性状态效果（例如相对过期 `EX 10` 转为绝对 `PEXPIREAT <ms>`，随机 `SPOP` 转为 `SREM`）。
5. **区分 RESP2 与 RESP3（`src/connection/resp_write.rs`）：** 返回 Map（`%N`）、Set（`~N`）、Double（`,`）或 Null（`_\r\n` vs. `$-1\r\n`）时务必检查 `CURRENT_CLIENT_RESP3`。
6. **分层补齐测试：** 在对应模块 `tests.rs` 加单元测试，在 `tests/e2e_*.rs` 加 TCP 端到端测试，并对 Release 构建跑对应的官方 Redis TCL 套件。

---

## 4. Reviewer 严格把关的 5 条工程红线

1. **绝不阻塞 Monoio 分片事件循环。** 每个分片线程在单个 `io_uring`/epoll 循环上复用成百上千条连接。在分片任务里调用 `std::thread::sleep`、阻塞 `std::net` 或同步磁盘 I/O 会直接卡死该核所有客户端。一律使用 `monoio::time::sleep` 与异步 I/O（或像 `src/s3.rs` 一样交给独立后台线程池）。
2. **每处 `unsafe` 必须附带 `// SAFETY:` 证明。** 整个 crate 开启了 `#![deny(clippy::undocumented_unsafe_blocks)]`。改动 `src/compact.rs` 或 `src/smallhash.rs` 时必须跑通 `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh`（**Miri** 是专门检测 `unsafe` Rust 未定义行为的解释器）。
3. **守住编译期结构体尺寸红线。** `RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B`（核心内存键值与响应结构体）均有编译期断言保护。`RudisEntry` 多 8 字节在 1,000 万 key 下就是 **+80 MB** 内存；`CompactResp` 超过 64 字节会让每次跨分片响应多跨一条 **CPU Cache Line**（CPU 每次从内存加载到 L1/L2 缓存的 64 字节最小单位）。
4. **绝不用 `scripts/tcl_skips/` 遮盖真实 Bug。** `scripts/tcl_skips/`（架构差异 TCL 跳过清单）中的条目仅限有明确注释说明的架构差异（如无 `fork()`）。
5. **每次提交只做一件事，遵循 Conventional Commits。** 使用 **Conventional Commits**（如 `feat:`、`fix:`、`perf:` 前缀）配合 `scripts/ci_local.sh --pre-push` 逐提交校验，保持 `git bisect` 快速干净。

---

## 5. 本地开发与验证循环

从最快的反馈循环由内向外推进：

```bash
# 1. 极速内循环（约 10 s：格式、clippy、811 项单元测试）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 定向 TCP 端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. 针对 Release 构建跑单套官方 Redis TCL 套件
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提交 PR 前跑与门禁完全一致的预推检查
bash scripts/ci_local.sh --pre-push origin/main HEAD

# 5. 若改动 deploy/k8s/operator/，运行 Go 单元测试
(cd deploy/k8s/operator && go test ./...)
```

> **提示：** 单个 `e2e_*` 测试二进制内部绑定固定本地端口，因此直接 `cargo test` 时需加 `--test-threads=1`。使用 `scripts/ci_local.sh` 时，每个二进制都会被包在独立 **Linux 网络命名空间**（`unshare -rn`，为每个进程提供隔离的 `localhost` 端口空间）中安全并行。

准备好认领第一个 Issue 了吗？欢迎逛逛 GitHub 上的 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 与 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted)——提交 PR 后自动化预审与 CI 会立即帮你完成验证。

---

*上一篇：[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md) | [系列目录](README.md)*
