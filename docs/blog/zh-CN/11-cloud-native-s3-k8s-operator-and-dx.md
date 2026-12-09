> **语言：** [English](../11-cloud-native-s3-k8s-operator-and-dx.md) | **中文**

# 第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验

*《[Rudis 内部原理](README.md)》系列第 11 篇。*

> 对照代码阅读：源码导读[第 8 章](../../source-guide/08-nvme-tiering-s3-and-kafka-gateway.md)、[第 10 章](../../source-guide/10-autoconfig-autotune-and-ops.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景：为什么很多数据库一上云就变得臃肿难管？

再快的存储引擎，如果开发者本机跑不起来、云上备份一团糟、Kubernetes（K8s）里部署要写几百行配置，也很难真正进入生产。

但数据库周边的云原生生态往往容易走向另一个极端——过度复杂：
1. **引入重型云 SDK 拖垮引擎纯洁性**：为了给对象存储写个快照备份功能，往基于 `monoio`（Linux `io_uring` 单线程异步运行时）的引擎里硬塞进庞大的官方 AWS SDK（附带数百个 Rust **crate**——即 Rust 生态里的第三方代码包——外加第二套 `tokio` 多线程异步运行时），不仅拉长编译时间，还可能埋下阻塞分片事件循环的隐患。
2. **多 CRD 重型 Operator**：**CRD（Custom Resource Definition，Kubernetes 自定义资源定义）**是 K8s 用来扩展自定义对象类型的机制，**Operator** 则是运行在集群里持续比对“声明的 YAML 期望状态”与“实际 Pod 状态”并自动修补差异的控制器。不少传统 Redis Operator 暴露十几个 CRD，还要额外运维一套独立 Sentinel 哨兵集群。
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

Rudis 为了支持客户端 TLS 加密，本身已经链接了 `ring`（底层密码学库）和 `rustls`（纯 Rust TLS 实现）。因此我们没有引入庞大的外部 AWS SDK，而是直接基于这两个已有依赖手写了一套精简的纯 Rust HTTP/1.1 + HTTPS S3 客户端，完整实现 **AWS SigV4（AWS Signature Version 4，AWS S3、Cloudflare R2、Google Cloud Storage 兼容接口与 MinIO 通用的 HMAC-SHA256 请求签名规范）**，并自动加载操作系统内置 CA 根证书。

只需一个启动参数 `--s3-snapshot-uri s3://bucket/prefix`，即可打通三条核心链路：
1. **RDB 冷启动自动恢复**：**RDB** 是 Redis 的二进制时间点快照文件。当新 Pod 挂着一块空磁盘启动时，Rudis 会在对外开放端口前先从对象存储拉取最新快照，经临时文件原子重命名后再加载，避免半截文件损坏数据。
2. **异步快照备份**：`SAVE` / `BGSAVE` 完成后交给独立后台线程异步上传，绝不阻塞前台分片事件循环。
3. **Kafka / Stream 冷分块归档与过期清理**：封存的 NVMe 冷分块通过有界内存通道非阻塞入队上传；过期分块异步触发对象存储 `DELETE`；本地缓存缺失时冷读自动回源 S3。

**真实工程教训 — 从单线程上传到 4-Worker 并行上传池**：
初版 S3 归档只开了一条后台上传线程。在持续高频写入压测下，多核分片源源不断地封存冷分块，单条 HTTP 上传线程根本来不及消化，导致待上传的字节缓冲区在内存里越积越多，不仅推高了进程常驻内存（RSS），还连带抬高了前台写入的尾延迟。改为共享有界队列的 **4-Worker 并行上传池** 后，分块随封随传，后台积压被彻底打平，增量内存与写入尾延迟同步大幅回落。

### 3.2 极简 Rudis Kubernetes Operator（`deploy/k8s/operator/`）

我们借鉴 Dragonfly Operator 的单 CRD 极简设计，用 Go 编写了轻量级控制器 `deploy/k8s/operator/`。在每一轮协调循环（Reconcile）中，控制器直接通过极简原生 **RESP（Redis 线协议）** 辅助函数向每个就绪 Pod 发送 `INFO replication`，读取节点角色与复制偏移量（`slave_repl_offset`）：
- 如果集群里已经有健康的 `master`，保持其为主节点，并让其余尚未指向它的就绪 Pod 执行 `REPLICAOF <master-ip> 6379`；
- 如果当前没有就绪的 `master`，自动选举**复制偏移量最高**的就绪副本（偏移量相同时按 Pod 名称字典序确定性决胜），下发 `REPLICAOF NO ONE` 升主，再把其余副本指向新主，并同步刷新 Pod 的 `role=master|replica` 标签，让 Kubernetes Service 流量瞬间切到新主。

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
- **`rudis doctor`**：一键完成宿主机与在线实例体检——检查 CPU 核数、Linux `io_uring` 是否可用（若被容器默认 seccomp 拦截，直接给出最小权限 seccomp 配置提示）、进程最大文件句柄上限、虚拟内存过量分配策略、`THP`（透明大页，容易引发数据库内存延迟毛刺的 Linux 内核机制），以及在线连通性与慢查询数量。
- **`rudis support-bundle`**：一键打包宿主机信息、`INFO ALL`、慢查询、延迟记录与运行时配置为单个可分享文件，并在落盘前自动把密码、密钥口令与 S3 路径等敏感字段脱敏为 `<REDACTED>`。
- **全栈本地环境与包管理**：执行一条 `docker compose -f docker-compose.dev.yml up --build` 即可同时拉起 Rudis（开放 RESP、Kafka 与监控端口，预载 `io_uring` seccomp 配置）、自动建桶的 MinIO、Prometheus 和预装仪表盘的 Grafana；macOS / Linux 开发者也可以通过 Homebrew 直接安装。

---

## 4. 坦诚权衡与适用边界

1. **极简 S3 客户端的功能边界**：为了保持零冗余依赖，`src/s3.rs` 有意只实现了单段 SigV4 `PUT`/`GET`/`DELETE`（短连接），暂未内置分片上传（Multipart Upload）或云厂商 STS 短期凭证自动轮转。如果单份 RDB 快照极大或使用短期临时凭证，建议控制单快照体积或通过 sidecar 刷新环境变量。
2. **Operator 的拓扑定位**：初版 Operator 聚焦主从高可用 **StatefulSet**（Kubernetes 中为有状态服务提供稳定主机名与独立持久卷的控制器）；如果是多分片水平扩展的 Redis Cluster 在线扩缩容，建议直接使用 Rudis 原生 `CLUSTER MIGRATION` 配合 Helm Chart。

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
