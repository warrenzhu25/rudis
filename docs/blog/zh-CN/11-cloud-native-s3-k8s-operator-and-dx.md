> **语言：** [English](../11-cloud-native-s3-k8s-operator-and-dx.md) | **中文**

# 第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验

*《[Rudis 内部原理](README.md)》系列第 11 篇。*

> 对照代码阅读：源码导读[第 8 章](../../source-guide/08-nvme-tiering-s3-and-kafka-gateway.md)、[第 10 章](../../source-guide/10-autoconfig-autotune-and-ops.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景：为什么很多数据库一上云就变得臃肿难管？

再快的存储引擎，如果开发者本机跑不起来、云上备份一团糟、Kubernetes（K8s）里部署要写几百行配置，也很难真正进入生产。

但数据库周边的云原生生态往往容易走向另一个极端——过度复杂：
1. **引入庞大的云 SDK**：只为了把快照备份到对象存储，就往基于 `monoio`（基于 `io_uring` 的单线程异步运行时）的引擎里加进官方 AWS SDK——它会带来几百个 Rust **crate**（第三方包），还有第二套运行时 `tokio`（多线程）。编译变慢不说，还可能阻塞分片的事件循环。
2. **CRD 很多的重型 Operator**：**CRD（Custom Resource Definition）**是 Kubernetes 用来定义新对象类型的机制；**Operator** 是运行在集群里的控制器，不断比较 YAML 里声明的期望状态和 Pod 的实际状态，并自动修正差异。不少 Redis Operator 有十几个 CRD，还要另外运维一套 Sentinel 集群。
3. **糟糕的首次体验**：新开发者在敲下第一条 `SET` 命令之前，先要手工折腾容器权限、**seccomp（Linux 内核用于限制容器可用系统调用的安全沙箱过滤器）**、`io_uring` 开关、Prometheus 与对象存储模拟器。

针对这三个痛点，Rudis 的云原生层坚持同一条极简原则：**零冗余运行时依赖、最小化运维活动部件**。下面对比 Dragonfly Operator 与 Rudis Operator 的设计：

| 对比维度 | Dragonfly Operator | Rudis Operator |
|---|---|---|
| **CRD 设计** | 单 CRD：`dragonflydb.io/v1alpha1` `Dragonfly` | **单 CRD：`rudis.io/v1alpha1` `Rudis`（简写 `rd`）** |
| **启动参数** | 专属参数（`--proactor_threads` 等） | 标准参数（`--port`、`--threads`、`--maxmemory`、`--kafka-port`、`--s3-snapshot-uri`） |
| **主从切换协议** | Dragonfly 专属命令与集群协议 | **标准 `INFO replication` + `REPLICAOF`** |
| **对象存储备份与分层** | 专属加载命令 / S3 | **单参数 `--s3-snapshot-uri` 统一 RDB 快照恢复/备份与冷分块归档** |
| **Linux `io_uring` 安全配置** | 默认容器配置 | 支持 `Unconfined` 或最小权限 `deploy/seccomp/rudis-io-uring.json` |

---

## 2. 架构总览：一套 S3 层、一个 CRD、一条本地启动命令

```text
  开发者本机                                 Kubernetes 集群
  ┌─────────────────────────┐               ┌─────────────────────────────┐
  │ rudis doctor            │               │ Rudis K8s Operator (Go)     │
  │ rudis support-bundle    │               │ 单 CRD: kind: Rudis         │
  │ docker-compose.dev.yml  │               │ 最高偏移量 REPLICAOF 选主   │
  └───────────┬─────────────┘               └──────────────┬──────────────┘
              │                                            │ 协调 Pod 与角色标签
              ▼                                            ▼
        ┌───────────────────────────────────────────────────────────┐
        │ Rudis 实例（6379 RESP + 9092 Kafka + 9121 Prometheus）    │
        │ 最小权限 io_uring Seccomp 沙箱                            │
        └────────────────────────────┬──────────────────────────────┘
                                     │ 冷启动 RDB 恢复 / 异步备份 / 冷分块归档与 GC
                                     ▼
        ┌───────────────────────────────────────────────────────────┐
        │ 零依赖 AWS SigV4 S3 客户端（src/s3.rs，4 并发上传池）     │
        │ 复用已有 ring + rustls 加密栈，零额外异步运行时           │
        └────────────────────────────┬──────────────────────────────┘
                                     │ HTTPS / HTTP
                                     ▼
                       AWS S3 / Cloudflare R2 / MinIO
```

---

## 3. 核心能力拆解

### 3.1 零依赖 AWS SigV4 S3 客户端（`src/s3.rs`）

为了支持客户端 TLS，Rudis 本来就依赖了 `ring`（密码学库）和 `rustls`（纯 Rust 的 TLS 实现）。所以我们没有引入 AWS SDK，而是在这两个依赖之上写了一个精简的 S3 客户端（HTTP/1.1 和 HTTPS），实现了 **AWS SigV4** 签名（基于 HMAC-SHA256 的请求签名规范，AWS S3、Cloudflare R2、Google Cloud Storage 的兼容接口和 MinIO 都用它），并自动加载操作系统自带的 CA 根证书。

只需一个启动参数 `--s3-snapshot-uri s3://bucket/prefix`，即可打通三条核心链路：
1. **RDB 冷启动自动恢复**：**RDB** 是 Redis 的二进制时间点快照文件。当新 Pod 挂着一块空磁盘启动时，Rudis 会在对外开放端口前先从对象存储拉取最新快照，经临时文件原子重命名后再加载，避免半截文件损坏数据。
2. **异步快照备份**：`SAVE` / `BGSAVE` 完成后交给独立后台线程异步上传，绝不阻塞前台分片事件循环。
3. **Kafka / Stream 冷分块归档与过期清理**：封存的 NVMe 冷分块通过有界内存通道非阻塞入队上传；过期分块异步触发对象存储 `DELETE`；本地缓存缺失时冷读自动回源 S3。

**真实工程教训 — 从单线程上传到 4-Worker 并行上传池**：
第一版 S3 归档只有一个后台上传线程。持续高频写入的压测中，多个分片不断封存冷分块，一个 HTTP 上传线程处理不过来，待上传的数据在内存里越积越多，进程常驻内存（RSS）上升，前台写入的尾延迟也跟着变高。改成 **4 个线程、共享一个有界队列的上传池**之后，分块封存后很快就能上传，后台不再积压，多占的内存和写入尾延迟都明显下降。

### 3.2 极简 Rudis Kubernetes Operator（`deploy/k8s/operator/`）

我们参考了 Dragonfly Operator 只有一个 CRD 的设计，用 Go 写了一个轻量的控制器 `deploy/k8s/operator/`。每一轮协调（Reconcile）中，控制器用一个简单的 **RESP**（Redis 协议）辅助函数，向每个就绪的 Pod 发送 `INFO replication`，读取节点的角色和复制偏移量（`slave_repl_offset`）：
- 如果集群里已经有健康的 `master`，保持其为主节点，并让其余尚未指向它的就绪 Pod 执行 `REPLICAOF <master-ip> 6379`；
- 如果没有就绪的 `master`，就从就绪的副本里选**复制偏移量最大**的那个（偏移量相同时按 Pod 名字的字典序选），发送 `REPLICAOF NO ONE` 让它成为主节点，再把其余副本指向新主，同时更新 Pod 的 `role=master|replica` 标签，Kubernetes Service 的流量随即切到新主。

声明一套带 Kafka 网关与 S3 备份的高可用三节点集群，只需短短十几行 YAML：

```yaml
apiVersion: rudis.io/v1alpha1
kind: Rudis
metadata:
  name: rudis-sample
spec:
  image: ghcr.io/warrenzhu25/rudis:latest
  replicas: 3
  threads: 4
  maxmemory: 2gb
  kafkaPort: 9092
  s3SnapshotUri: s3://rudis-backups/prod
  seccompProfile: Unconfined
```

### 3.3 一键开发者体验（`src/doctor.rs`、`docker-compose.dev.yml` 与 Homebrew）

为了让排查环境和本地联调不再痛苦，Rudis 把诊断工具直接做进了二进制子命令里：
- **`rudis doctor`**：一条命令检查宿主机和正在运行的实例：CPU 核数；`io_uring` 是否可用（如果被容器默认的 seccomp 拦截，会提示使用最小权限的 seccomp 配置）；进程能打开的最大文件数；内存过量分配（overcommit）策略；`THP`（透明大页，Linux 的一个机制，容易让数据库出现延迟毛刺）；以及能否连上实例、慢查询有多少。
- **`rudis support-bundle`**：一键打包宿主机信息、`INFO ALL`、慢查询、延迟记录与运行时配置为单个可分享文件，并在落盘前自动把密码、密钥口令与 S3 路径等敏感字段脱敏为 `<REDACTED>`。
- **一条命令拉起本地环境**：`docker compose -f docker-compose.dev.yml up --build` 会同时启动 Rudis（开放 RESP、Kafka 和监控端口，已加载 `io_uring` 的 seccomp 配置）、自动建好桶的 MinIO、Prometheus，以及装好仪表盘的 Grafana。macOS 和 Linux 上也可以用 Homebrew 安装。

### 3.4 Rudis Serverless 模式：多租户隔离、Scale-to-Zero 与在线零停机迁移（`src/serverless.rs`）

针对云原生 Serverless 缓存（类似 Upstash Redis）场景，Rudis 在单二进制内实现了完整的四阶段 Serverless 架构（详设见 [`docs/serverless-design.md`](../../serverless-design.md)）：

1. **Phase 1：多租户隔离、配额计量与 Upstash 兼容 HTTP REST API**
   - **6 字节二进制命名空间**：每个租户的键自动编码为 `[0xFE, tid_be4, 0x00] || user_key`，在共享 `DashTable` 内存池中零冲突隔离，无需为每个租户拉起独立进程或分片。
   - **常量时间认证与配额护栏**：基于 SHA-256 常量时间比较的 Bearer Token 鉴权与只读 RBAC（返回 HTTP `401` / `403`）、每租户令牌桶 QPS 限流（`429`）、内存配额上限（`507`）以及无锁原子计量（`TENANT.*` 命令族）。
   - **Upstash 兼容 HTTP REST 接口**：监控/HTTP 端口直接提供 `POST /` 单命令与 `POST /pipeline` 批量流水线接口，实测吞吐 **35,839 cmds/sec**、`p50 = 2.65 ms`。

2. **Phase 2：Scale-to-Zero 分段冻结、亚百毫秒懒加载与 Single-Flight 冷启动**
   - **分段快照冻结（`TENANT.FREEZE` / `TENANT.WAKE`）**：空闲租户可按 256 键分批扫描并写入 `manifest.json` + `key_index.bin`（`RKI1` 索引）+ 64 KiB GZIP 压缩 `data_blocks.bin`，释放热内存实现缩容到零。
   - **亚 100 ms 懒加载恢复（Lazy Hydration）**：唤醒时只加载轻量索引 stub，按需读取 64 KiB 块并在后台渐进水合；实测 500 键冷唤醒仅需 **7.44 ms**。
   - **Single-Flight 排队与写安全保护**：通过 `WakeupCoordinator` 合并并发冷启动（实测 16 路并发冷请求仅触发 1 次唤醒，耗时 **23.06 ms**），并由 `dirty_keys` 集合保证后台水合绝不覆盖前台新写入或已删除的键。

3. **Phase 3：共享组提交 WAL、Fencing Epoch 租约与毫秒级跨节点接管**
   - **共享组提交 WAL（`RWL1` + CRC32）**：写命令按批次刷盘为带 CRC32 校验的 `RWL1` 段文件（支持 `TENANT.FLUSHWAL` 手动刷盘，以及可选 `SYNC_WAL yes` 实现 RPO=0）。
   - **原子 `lease.json` Fencing Epoch 防脑裂**：租户所有权由单调递增的 Fencing Epoch 保护；一旦共享目录中出现更高 epoch 的租约，旧节点在下一次请求或刷盘时自动降级为 `FENCED` 并返回 HTTP `409 FENCED_EPOCH`，彻底杜绝双写脑裂。
   - **亚秒级跨节点 `TENANT.TAKEOVER`**：新节点 CAS 推进 `lease.json` epoch、加载最新分段快照并顺序重放其后的 `RWL1` WAL 段，实测跨节点故障切换 RTO 仅 **3.00 ms**、**RPO=0**。

4. **Phase 4：在线零停机租户迁移（`TENANT.MIGRATE` 与 HTTP `307` 重定向）**
   - **三阶段在线迁移（`TENANT.MIGRATE <slug> TO <host>:<port> [CHUNK_SIZE <n>]`）**：在租户保持读写服务的前提下，通过增量缓冲（`migration_delta`）完成跨节点热迁移，无需停服或先冻结到冷存储。
   - **普通键 64 KiB `RESTORE` 批流水线 + 大集合非阻塞分块流式传输**：普通键按 64 KiB 批次打包 `DUMP`/`RESTORE` 流水线发送；超过 `CHUNK_SIZE` 的大型 Hash/List/Set/ZSet 自动切换至非阻塞分块流式传输（`HSCAN` / `LRANGE` / `SSCAN` / `ZSCAN`），避免单次 `DUMP` 阻塞事件循环或触发大包尖刺。
   - **Delta WAL 追平与毫秒级原子切换**：第一阶段扫描结束后循环追平并发增量写（`replay_delta_records_to_dst`），待增量收敛后进入短暂写屏障完成原子切换与 `lease.json` 租约推进，并向旧节点 HTTP 客户端返回 **`307 Temporary Redirect`** 与 **`X-Rudis-Owner`** 响应头引导透明重定向。实测迁移 100 个 String + 600 字段 Hash + 500 元素 List 总耗时仅 **43.4 ms**，其中原子切换停顿低至 **1.46 ms**。

---

## 4. 坦诚权衡与适用边界

1. **精简 S3 客户端的限制**：为了不增加依赖，`src/s3.rs` 只实现了单次的 SigV4 `PUT`/`GET`/`DELETE`（短连接），还不支持分片上传（Multipart Upload），也不会自动轮换云厂商 STS 的短期凭证。如果单个 RDB 快照非常大，或者用的是短期凭证，建议控制快照大小，或者用 sidecar 刷新环境变量。
2. **Operator 只管主从高可用**：第一版 Operator 只处理基于 **StatefulSet**（Kubernetes 里给有状态服务提供稳定主机名和独立持久卷的控制器）的主从高可用。多分片的 Redis Cluster 要在线扩缩容，建议用 Rudis 自带的 `CLUSTER MIGRATION` 配合 Helm Chart。

---

## 5. 实测数据与复现

### 5.1 S3 归档上传池优化对比（持续写入 424 个封存分块 / 62.4 MB）

| S3 归档模式 | 增量内存 ΔRSS (MB) | 写入 P99 延迟 (ms) | 相对基线改善 |
|---|---:|---:|---|
| 单线程后台上传 | 26.3 | 2.92 | 基线 |
| **4-Worker 并行上传池** | **8.91** | **2.27** | **ΔRSS −66.1%，P99 −22.4%** |

### 5.2 本地复现

```bash
# 1. 主机体检与 S3 / doctor 单元测试
cargo run --release -- doctor --no-connect
cargo test --lib s3::tests
cargo test --lib doctor::tests

# 2. Rudis Kubernetes Operator 协调器 Go 单元测试
(cd deploy/k8s/operator && go test ./...)

# 3. 一键拉起本地全栈开发环境（Rudis + MinIO + Prometheus + Grafana）
docker compose -f docker-compose.dev.yml up --build
```

---

*上一篇：[第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md) · [返回系列目录](README.md) · 下一篇：[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md)*
