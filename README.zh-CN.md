<p align="center">
  <img src="docs/assets/rudis-logo.png" alt="Rudis Logo" width="120">
</p>

<h1 align="center">Rudis</h1>

<p align="center">
  <b>基于 Rust 与 Linux <code>io_uring</code> 的 Thread-per-Core 高性能 Redis 兼容内存数据库</b>
</p>

<p align="center">
  <a href="https://github.com/warrenzhu25/rudis/actions/workflows/ci.yml"><img src="https://github.com/warrenzhu25/rudis/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License"></a>
  <a href="rust-toolchain.toml"><img src="https://img.shields.io/badge/rust-1.99-orange.svg" alt="Rust 1.99"></a>
</p>

<p align="center">
  <a href="README.md">English</a> | <b>中文</b>
</p>

---

Rudis 原生兼容 RESP2、RESP3、Redis Cluster 与 Memcached 文本协议，现有的 `redis-cli`、`redis-py`、
`go-redis`、`ioredis`、`lettuce`、`valkey-glide` 等客户端无需任何改动即可直连。每个 CPU 核心独占
一份分片数据与 `io_uring` 事件循环——请求路径无全局锁、无共享哈希表、快照无需 `fork()`。

> [!NOTE]
> Rudis 目前处于 `0.2.0` 快速演进阶段。核心功能已通过 89 套官方 Redis/Valkey TCL 测试套件与
> 8 场景集群混沌工程验证，现已内置原生 Kafka `9092` 二进制网关（零拷贝 WAL 即冷段、KIP-345/KIP-848、
> `franz-go` 全链路实测通过）。完整支持矩阵请见
> [功能矩阵与配置参考](docs/reference.md#subsystem--feature-matrix)。

---

## 核心亮点

- **Thread-per-Core 无共享架构**：单核单分片 + 无锁 SPSC 跨核环形队列 + 内核 `SO_REUSEPORT` 分流，
  跨分片 `MGET`/`MSET` 采用 1,024 条带键级 Seqlock 无全局锁并发。
- **全面 Redis 生态兼容**：支持 String、Hash（含字段 TTL）、List、Set、ZSet、Streams 与消费者组、
  Bitmap、HyperLogLog、Geo、`MULTI`/`EXEC`、沙箱化 Lua & Functions、Pub/Sub（含 Sharded）、ACL、
  TLS、客户端缓存，以及同端口 Memcached 文本协议。
- **零停机从 Redis / Valkey 在线迁移**：零落盘流式增量 RDB 加载（**658.9 MB/s**、对比 Dragonfly
  `620.0 MB/s` 为 **1.06×**、**0.39 ms** 切流；[迁移指南](docs/migration-from-redis.md)），并支持
  `rdb-skip-unsupported-modules` 跳过 Redis Stack 模块键。
- **高速持久化与高可用**：无 `fork()` 一致性 RDB、AOF、`PSYNC2`、原生 per-shard 并行 `DFLY FLOW`
  复制（1M × 512 B 达 **789.5 MiB/s**）、零 Sentinel 内建 1M+2R 高可用，以及支持在线原子槽迁移
  （ASM）的 Redis Cluster。
- **极致内存与自适应压缩**：40 字节条目布局（`CompactKey` 24 B + `CompactStr` 16 B），内嵌纯 Rust
  自适应 LZF 字符串压缩（1 KiB JSON 实测 **`used_memory` −80.8% / RSS −66.0%**）。
- **零配置云上灰故障自愈**：启动自动感知 SMT / NUMA / IRQ / cgroup，内建零热路径开销的 `AUTOTUNE`
  与 `TS.*` 自监控，自动应对慢 Replica 反压（精准保主）、单核物理机 CPU Steal（`sched_setaffinity`
  自动核避让）与慢盘 AOF `fsync` 抖动。
- **原生 Kafka 网关 + 分块 NVMe/S3 分层存储**：内建 Kafka 二进制协议网关（`--kafka-port 9092`，支持
  RecordBatch v2 / CRC32C / LZ4、Consumer Group、`BlockHub` 零轮询长轮询，并与 Redis Stream /
  Durable Pub/Sub 实时互通）；不可变分块 `O_DIRECT` NVMe 分层 4 核实测 **1.33M msgs/s Produce**、
  **1.55M msgs/s Fetch**（对比官方 Apache Iggy `v0.10.0` 领先 **1.14× / 1.63×**，总 RSS 省
  **5.1×–8.4×**；NVMe 分层 KV 对比 Dragonfly `v2.1` 领先 **1.63×–2.83×**），并内建零依赖 AWS SigV4
  S3 RDB 恢复与冷分块归档（`--s3-snapshot-uri`）。
- **一键部署排障与 K8s Operator**：内置 `rudis doctor` / `rudis support-bundle`、一键全栈
  `docker compose -f docker-compose.dev.yml up`（Rudis + Kafka + MinIO S3 + Prometheus + Grafana）、
  Homebrew Formula（`deploy/homebrew/rudis.rb`），以及极简单 CRD 的 Rudis Kubernetes Operator
  （`deploy/k8s/operator/`）。

---

## 快速开始

### Docker（多架构 `amd64` / `arm64`）

```bash
docker run --rm -p 127.0.0.1:6379:6379 -p 127.0.0.1:9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
```

这条快速体验命令跑的是 **epoll**：Docker 默认的 seccomp 配置会拦掉 `io_uring`。另外镜像关闭了 protected mode，
如果要把端口开放到 `127.0.0.1` 以外，请先设置密码。在 Linux 主机的 Docker 里使用 `io_uring`，需要用仓库自带的
profile 放行三个 `io_uring` 系统调用，并调高 locked memory 上限：

```bash
curl -LO https://raw.githubusercontent.com/warrenzhu25/rudis/main/deploy/seccomp/rudis-io-uring.json
docker run --rm -p 127.0.0.1:6379:6379 \
  --security-opt seccomp=rudis-io-uring.json --ulimit memlock=-1 \
  ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 INFO server | grep multiplexing_api   # 输出 io_uring 或 epoll
```

macOS / Windows 上的 Docker Desktop 可能在其虚拟机里直接禁用 `io_uring`，profile 也无效。性能测试请使用原生二进制，
不要用容器；Kubernetes 部署见 [`docs/reference.md`](docs/reference.md#io_uring-in-containers-and-kubernetes)。

### 预编译 Linux 二进制（`x86_64` / `aarch64`）

前往 [GitHub Releases](https://github.com/warrenzhu25/rudis/releases/latest) 下载：

```bash
tar xzf rudis-v0.1.0-x86_64-linux-gnu.tar.gz && cd rudis-v0.1.0-x86_64-linux-gnu
./rudis --port 6379
```

### 源码编译

```bash
git clone https://github.com/warrenzhu25/rudis.git && cd rudis
cargo build --release
./target/release/rudis --port 6379
```

> **提示**：
> - **持久化默认值**：原生二进制默认开启与 Redis 相同的 RDB 定时快照（`save 3600 1 300 100 60 10000`）、关闭 AOF（传 `--aof true` 开启 `appendfsync everysec`，极端宕机最多丢失约 1 秒写入）；Docker 镜像默认开启 `--aof true`（`appendfsync everysec`）。
> - **脚本与 I/O**：Cluster 模式或 `--cross-shard-strict` 下跨分片多 Key Lua 脚本会返回 `CROSSSLOT`（请使用 `{hash_tag}` 或 `--threads 1`）。Linux 下默认启用 `io_uring`，不可用时回落至 `epoll`，`INFO server` 中的 `multiplexing_api` 会显示实际后端。
> - **一键本机跑分**：运行 `./scripts/quick_compare.sh` 可自动识别核数，使用标准 `memtier_benchmark` 与本机已安装的 Redis/Valkey/Dragonfly 公平对比。

---

## 架构总览

<p align="center">
  <img src="docs/assets/rudis-architecture.png" alt="Rudis Thread-per-Core 架构图" width="100%">
</p>

每个核心运行独立的 Monoio `io_uring` 事件循环，独占各自的 `DashTable` 分片、Lua VM 及可选的
HNSW / NVMe 分层状态；跨分片请求通过无锁 SPSC 环形队列路由，全程零全局锁。

---

## 核心基准数据

16 物理核（32 物理核 Linux 虚拟机，服务端独占 16 核、压测客户端独占 16 核）、64 连接、1 KB Value、`memtier_benchmark`（3 轮 5 秒交替取中位数，脚本：
[`scripts/benchmark_multicore_suite.py`](scripts/benchmark_multicore_suite.py)）：

| 16 核场景 | Rudis | Dragonfly v2.1 | Valkey 9.2.0 | Rudis 对比 Dragonfly |
| :--- | ---: | ---: | ---: | ---: |
| `SET`（pipeline 16） | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`（pipeline 16） | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`（无 pipeline） | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`（无 pipeline） | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 随机键（pipeline 8） | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | +141.2% |
| `DEL` 10 随机键（pipeline 8） | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | +111.1% |

- **引擎参数**：Rudis `--threads 16`；Dragonfly `--proactor_threads=16 --cache_mode=false`；Valkey
  `--io-threads 16 --io-threads-do-reads yes`，均关闭持久化、绑定 `127.0.0.1`，服务端与客户端位于同一台 VM
  的不同物理核上。以上为单机测试数据，实际结果取决于硬件与负载。
- **内存占用（1M × 1 KiB 随机值）**：**1,142 B/key**（比 Valkey 9.2.0 的 1,346 B/key 省 15%，比 Dragonfly 的 1,116 B/key 略多 2.3%）；1 KiB JSON 开启自适应 LZF 压缩后 **`used_memory` −80.8% / RSS −66.0%**。
- **迁移与复制**：Valkey → Rudis 实时流式 RDB 加载 **658.9 MB/s**（切流 **0.39 ms**，对比 Dragonfly `620.0 MB/s` / `29.2 ms`）；Rudis 间原生 per-shard `DFLY FLOW` 并行全量复制 **789.5 MiB/s**。
- **客观边界与竞品优势**：在 8 核无 pipeline 的 `SET` 和 10 键 `DEL` 上，Valkey 9.2 表现更优（单主线程无跨核跳转开销）；在 32 B 不可压缩小值上，Rudis 单键 RSS（95 B）比 Valkey（89 B）多约 6 B、比 Dragonfly（87 B）多约 8 B；跨分片多 Key Lua 需要 `{hash_tag}`。
- **一键本地复现**：
  ```bash
  # 16 核多核基准（完整报告：docs/benchmark_multicore_results.md）
  python3 scripts/benchmark_multicore_suite.py
  # Valkey -> Rudis 零停机在线迁移实测（docs/migration-from-redis.md）
  python3 scripts/test_valkey_migration.py --rudis-bin target/release/rudis --valkey-bin /path/to/valkey-server
  # 8 场景实时集群混沌工程套件（36 秒、零 root）
  python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
  ```

---

## 质量保障与混沌测试

- **89 套官方 Redis/Valkey TCL 测试套件**：每次合并均经 [`scripts/ci_local.sh`](scripts/ci_local.sh)
  门禁验证，并覆盖 7 大主流客户端 SDK 矩阵。
- **8 场景实时集群混沌工程套件**（[`scripts/chaos_cluster.py`](scripts/chaos_cluster.py)，36 秒全绿、
  夜间 CI）：Master `SIGKILL`、`SIGSTOP` 脑裂降级、ASM 在线槽迁移与中途杀目标节点、非对称断连
  `PSYNC2 +CONTINUE`、Maxmemory 淘汰风暴、慢 Replica 灰故障保主、80 ms WAN 抖动代理——严格验证
  **0 丢 `WAIT 1` 确认写、0 脑裂、0 panic**。
- **持续集群 Soak 压测**（[`scripts/soak_continuous.sh`](scripts/soak_continuous.sh) + [`scripts/soak_cluster.py`](scripts/soak_cluster.py)）：在一台自托管机器上（不在 GitHub Actions 中）跟随 `main` 分支，以 6 小时为一段持续运行 6 节点集群 Soak。
- **Fuzzing 与 `memtier` A/B 性能回归门禁**：覆盖 RESP / RDB / AOF / Cluster Bus 全部外部输入。

---

## 文档导航

| 文档 | 说明 |
| :--- | :--- |
| **[内部原理深度博客（中文 14 篇 \| English 13 篇 + Kindle EPUB）](docs/blog/zh-CN/README.md)** | 单主题五段式深度拆解、同口径实测与内嵌等宽字体 Kindle EPUB |
| **[源码阅读与解读系列（中文 10 篇完结 + Kindle EPUB）](docs/source-guide/README.md)** | 逐行精读 17 万行 Rust 源码、语法小课堂与真实风险排雷清单 |
| **[Redis / Valkey 零停机迁移指南](docs/migration-from-redis.md)** | 在线复制切流步骤与一键验证脚本 |
| **[配置、部署与功能矩阵参考](docs/reference.md)** | 完整 CLI 参数、`rudis.conf`、systemd / Docker / K8s / Helm 与 TCL 兼容清单 |
| **[运维手册与内建 HA](docs/operations.md)** | 1M+2R 零 Sentinel 高可用（`scripts/setup_ha.sh`）、TLS 热重载、Prometheus & Grafana |
| **[AI / LLM 实战示例](examples/)** | HNSW 语义缓存与 vLLM / LMCache KV-Cache 基准示例 |
| **[贡献者地图](docs/blog/zh-CN/13-contributing-guide-and-codebase-map.md)** | 源码结构、端到端新增命令步骤与工程红线 |

---

## 开源协议

MIT License — 详见 [LICENSE](LICENSE)。仓库内的 Redis/Valkey TCL 测试套件
（[`tests/redis-tests/`](tests/redis-tests/NOTICE.md)）保留上游原有许可证，不属于 MIT 范围，也不包含在任何 Rudis
构建产物中；详见 [NOTICE](NOTICE)。
