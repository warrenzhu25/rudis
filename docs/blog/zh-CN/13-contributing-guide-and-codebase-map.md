> **语言：** [English](../13-contributing-guide-and-codebase-map.md) | **中文**

# 第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 13 篇（终章）。*

> 对照代码阅读：[源码导读](../../source-guide/README.md)（含推荐阅读路线）· [术语表](../../source-guide/glossary.md)

---

## 1. 背景：如何快速上手一个系统级 Rust 数据库仓库？

前十二篇讲的是 Rudis **为什么**这样设计：每核一线程的 `io_uring` 引擎、紧凑的内存结构、不用 `fork()` 的快照、集群在线扩缩容、NVMe/S3 分层、全文检索与 HNSW 向量引擎、原生 Kafka 网关、自动调优运维、Kubernetes Operator，以及五层验证体系。这一篇写给准备动手改代码的人。

直接空降一个体量不小的系统级 Rust 仓库往往容易迷路：不知道一条命令怎么从网卡走到哈希表，不清楚新增一条命令要改哪些地方，也不确定哪些“看起来无害”的写法会踩到性能或安全红线。这篇终章给你三件趁手的工具：**一条命令的全链路心智模型**、**完整模块速查地图**，以及**端到端新增命令清单与五条工程红线**。

---

## 2. 代码导览：一条命令的完整生命周期

熟悉数据库源码最快的方法，是跟着一条请求（例如单键 `SET foo bar`，或者一条流水线里的多键 `MGET k1 k2`）走完它从进入网卡到写回客户端的全过程：

```text
  客户端 TCP Socket（Linux io_uring / epoll）
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. 连接读写循环 — src/connection/client_loop.rs                     │
  │    每条连接绑定在单核 Monoio 异步任务上，读取原始网络字节           │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. 零拷贝协议解析 — src/resp.rs 与 src/resp/                        │
  │    将 RESP2 / RESP3 / Memcached 字节流解析为 enum Command           │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. 流水线聚合器（Squasher）— src/connection/squash.rs               │
  │    将连续普通命令按目标分片折叠成批量消息（遇到特殊屏障命令先刷出） │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 分片路由与跨核 Mesh — src/router.rs                              │
  │    计算 key 哈希 → 本地快路径直达，或经无锁 SPSC 跨核网格转发       │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. 分片 Actor 与存储引擎 — src/shard.rs → src/table.rs (& table/)   │
  │    绑核分片独占访问本地哈希表（零 Mutex、零 RwLock）                │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. 持久化与主从复制           │  │ 6b. 紧凑内联响应                │
  │     src/aof/encode.rs          │  │     固定尺寸 CompactResp        │
  │     src/aof.rs, replication.rs │  │     （短响应零堆分配内联）      │
  │     确定性重编码               │  └─────────────────────────────────┘
  └────────────────────────────────┘                 │
                                                     ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. 协议编码与批量回写           │
                                      │    src/connection/resp_write.rs │
                                      │    单次 io_uring 写回客户端     │
                                      └─────────────────────────────────┘
```

沿着这条链路记住七个关键节点：
1. **单核连接循环（`src/connection/client_loop.rs`）**：每条连接归属接入核心的 `monoio`（单线程 `io_uring` 异步运行时）任务，全程不跨线程迁移。
2. **解析，尽量不拷贝（`src/resp.rs`、`src/resp/`）**：把 **RESP2/RESP3**（Redis 协议的第 2、3 版；RESP3 原生支持 Map、Set、浮点数和带类型的 Null）或 Memcached 的报文解析成统一的命令结构，尽量直接引用读缓冲区里的字节（`Bytes` 是带引用计数的切片，不需要拷贝）。
3. **合并 pipeline（`src/connection/squash.rs`）**：客户端使用 **pipeline**（在一条连接上连续发送多条命令，不等每条的回复）时，先找出必须单独处理的“屏障”命令（如 `MULTI`/`EXEC`、阻塞的 `BLPOP`、`SUBSCRIBE`、`WAIT`），其余普通命令按目标分片合并成批，减少跨核通信的次数。
4. **分片路由与跨核协调（`src/router.rs`）**：算出 key 的哈希与归属分片；本核命令直接同步执行，远端命令通过无锁单生产者/单消费者环形通道发送，多键写由 **Seqlock**（一种让读者无需加互斥锁、只需比对版本号即可检测并发写并重试的无锁协调机制）守护一致性。
5. **分片执行与存储（`src/shard.rs` → `src/table.rs`）**：每个核心独占自己的 `RudisFlatTable` 哈希表，彻底告别互斥锁与伪共享。
6. **确定性的持久化与复制（`src/aof/encode.rs`、`src/aof.rs`、`src/replication.rs`）**：写命令先改写成**确定性**的状态变更（例如相对过期时间改成绝对时间戳，随机弹出改成删除某个具体元素），再写进 **AOF**（追加日志）和复制流。这样从节点和重启后的状态才会和主节点一致。
7. **紧凑响应与批量回写（`CompactResp` → `src/connection/resp_write.rs`）**：短响应直接内联在固定大小的栈信封里零堆分配返回，最后由单次 `io_uring` 系统调用批量刷回客户端。

---

## 3. 模块速查地图（`src/` 与 `deploy/`）

| 模块路径 | 核心职责 | 常见 PR 场景 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 参数解析、分片绑核、事件循环启动、定时心跳、`SIGHUP` 证书热重载 | 新增启动参数或后台维护任务 |
| `src/autoconfig.rs`、`src/autotune.rs`、`src/timeseries.rs` | 硬件拓扑探测（SMT/NUMA/IRQ/cgroup）、闭环 `AUTOTUNE`、`TS.*` 自监控、灰故障保护 | 拓扑探测、自调优策略、告警规则 |
| `src/config.rs`、`src/connection/config.rs` | 配置文件解析与 `CONFIG GET/SET/REWRITE` | 新增或修复运行时配置项 |
| `src/resp.rs`、`src/resp/` | 零拷贝 RESP2/RESP3/Memcached 解析器与命令枚举 | 新增命令变体或选项解析 |
| `src/command_info.rs`、`src/command_docs.rs`、`src/connection/cmd_meta.rs` | `COMMAND`/`INFO`/`DOCS` 元数据与 key 提取规格 | 注册命令元数据与路由规格 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | 连接读写循环、流水线聚合与 RESP2/RESP3 响应编码 | 批处理快路径、协议格式兼容 |
| `src/router.rs`、`src/block.rs` | key 哈希与 Kafka 轮询分区放置、跨核 Mesh、Seqlock、零自旋阻塞等待表 `BlockHub` | 多键编排或阻塞唤醒机制 |
| `src/shard.rs` | 单核分片 Actor 循环、紧凑响应信封、命令分发 | 将新命令接入分片执行 |
| `src/table.rs`、`src/compact.rs`、`src/smallhash.rs`、`src/packed*.rs`、`src/zindex.rs` | 扁平哈希表、紧凑字符串与集合底层内存布局 | 数据结构命令、过期策略、内存优化 |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | RDB 快照读写、AOF 持久化与确定性命令重编码 | 新增写命令或快照格式变动 |
| `src/replication.rs` | `PSYNC2`、并行 `DFLY FLOW`、双通道复制、`WAIT`/`WAITAOF` | 复制协议与故障切换同步 |
| `src/cluster.rs`、`src/asm.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、原子槽迁移与内建 Sentinel | 集群命令与高可用状态机 |
| `src/pubsub.rs`、`src/kafka/` | 分段位图 Pub/Sub、原生 Kafka 网关（每核虚拟 Broker、WAL 即冷段、消费组） | 消息路由、Kafka 协议、Stream 互通 |
| `src/tiering.rs`、`src/s3.rs` | 每核 `O_DIRECT` NVMe 分层、零依赖 AWS SigV4 S3 客户端与 4-Worker 上传池 | 分层存储、对象存储归档 |
| `src/search.rs`、`src/vector.rs`、`src/scripting.rs`、`src/acl.rs`、`src/telemetry.rs` | 原生 `FT.*` / HNSW / 量化 / `SEMANTIC.*`、Lua 5.4 与 **VLL（超轻量锁）**、ACL、可观测端点 | 检索、向量 AI、Lua、安全与监控 |
| `src/doctor.rs` | `rudis doctor` 主机体检与自动脱敏 `rudis support-bundle` | 诊断工具与开发者体验 |
| `deploy/k8s/operator/` | Go Kubernetes Operator（单 CRD、最高偏移量选主、`io_uring` seccomp） | K8s 控制器与权限配置 |

---

## 4. 实战清单：端到端新增一条 Redis 命令

在 Rudis 里新增任何一条命令，都会按顺序经过同样的六个检查点：

1. **线协议解析（`src/resp.rs`、`src/resp/`）**：在 `enum Command` 中添加新变体并接入解析器。在入口处严格校验参数个数与类型，错误信息前缀须与上游 Redis 保持逐字一致——官方 TCL 测试套件和主流 SDK 会直接按前缀断言报错文本。
2. **元数据、key 规格和 ACL（`src/connection/cmd_meta.rs`、`src/command_info.rs`、`src/acl_categories.rs`）**：写好从命令里取出 key 的逻辑（单 key 或多 key），分片路由和按 key 的 **ACL**（访问控制列表）权限检查都依赖它；核对命令的标志位（`readonly`、`write`、`fast`、`noscript`）。
3. **路由与执行（`src/router.rs`、`src/shard.rs`、`src/table.rs`）**：
   - *单键命令*：按 key 哈希路由到归属分片并在对应数据结构模块实现，同时确认是否属于 `squash.rs` 中的特殊屏障命令；
   - *无键管理/集群命令*：在本地连接命令或集群模块处理；
   - *多键命令*：遵守 `cross-shard-strict` 语义，通过批量跨核路由按分片聚合执行。
4. **确定性 AOF 与复制重编码（`src/aof/encode.rs`）**：Rudis 没有通用的黑盒序列化兜底，每条写命令都必须在 `command_to_resp` 中显式写出它的确定性状态效果。
5. **兼容 RESP2 与 RESP3（`src/connection/resp_write.rs`）**：返回 Map、Set、浮点数或 Null 时，务必检查当前连接是否处于 RESP3 模式，输出对应格式。
6. **分层补齐测试**：在模块内部加单元测试，在 `tests/e2e_*.rs` 加真实 TCP 端到端测试，并用 Release 构建跑通对应的上游官方 TCL 套件。

---

## 5. Reviewer 严格把关的五条工程红线

提交 PR 前，请务必对照这五条不可逾越的底线：

1. **绝不阻塞分片事件循环**：每个分片线程在单一异步事件循环上同时服务成百上千条连接。在分片任务里调用标准库的同步休眠、阻塞网络或同步磁盘读写，会直接卡死整个核心上的所有客户端。务必使用异步接口，或像 S3 上传那样交给独立后台线程池。
2. **每处 `unsafe` 必须写明安全证明**：整个代码库强制启用了“禁止无注释 `unsafe` 块”编译规则，每处 `unsafe` 都必须附带 `// SAFETY:` 说明不变量。凡涉及底层紧凑内存布局的改动，必须跑通 **Miri**（Rust 官方未定义行为检测解释器）校验脚本。
3. **不要突破编译期的结构体大小断言**：核心的内存条目和跨核响应结构体都有编译期的大小断言。哈希表的每个条目哪怕只大几个字节，上千万个 key 就会多占几十 MB 内存；跨核响应一旦超过一条 **CPU 缓存行**（CPU 从内存加载到缓存的最小单位，通常 64 字节），每次跨核通信就要多搬一条缓存行。
4. **绝不用跳过清单遮盖真实 Bug**：`scripts/tcl_skips/` 只允许记录有清晰架构理由的上游差异（如无 `fork()`），绝不允许为了省事跳过已支持功能的失败用例。
5. **单次提交只做一件事**：遵循 **Conventional Commits**（约定式提交规范，如 `feat:`、`fix:`、`perf:` 前缀），并配合预推脚本逐提交验证，保证日后二分排查（`git bisect`）干净利落。

---

## 6. 核心红线参数与本地开发循环

### 6.1 编译期核心结构体尺寸红线

| 结构体 | 编译期严格尺寸上限 | 守住它的原因 |
|---|---:|---|
| `RudisEntry` | **40 B** | 每多 8 B，1,000 万 key 就额外多占 80 MB 内存 |
| `CompactKey` | **24 B** | 短 key 内联零堆分配，控制单条目总体积 |
| `RudisValue` | **16 B** | 标签联合体直接内联整数与短字符串 |
| `CompactResp` | **64 B** | 严格对齐单条 CPU 缓存行，30 B 内响应零堆分配返回 |

### 6.2 本地开发与验证循环（由快到慢）

```bash
# 1. 极速内循环（格式检查、Clippy 静态检查、全量单元测试）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 定向 TCP 端到端测试（单个 e2e 二进制绑定固定端口，直接跑需加 --test-threads=1）
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. 针对 Release 构建跑单套官方 Redis TCL 套件
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提交 PR 前跑与门禁一致的逐提交预推检查
bash scripts/ci_local.sh --pre-push origin/main HEAD

# 5. 若改动 Kubernetes Operator，运行 Go 单元测试
(cd deploy/k8s/operator && go test ./...)
```

*提示：使用 `scripts/ci_local.sh` 时，每个测试二进制会自动包裹在独立的 **Linux 网络命名空间**（`unshare -rn`，免 root 为每个进程隔离 `localhost` 端口）中安全并行。*

想找第一个 Issue，可以看看 GitHub 上的 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 和 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) 标签。提交 PR 后，自动预审和 CI 会运行验证。

---

*上一篇：[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md) · [返回系列目录](README.md)*
