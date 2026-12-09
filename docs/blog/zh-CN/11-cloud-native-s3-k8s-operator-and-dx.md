> **语言：** [English](../11-cloud-native-s3-k8s-operator-and-dx.md) | **中文**

# 第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验

*《[Rudis 内部原理](README.md)》系列第 11 篇。*

再快的存储引擎，如果本机难跑、云上难备、K8s 难管，也很难进入真实生产。但数据库周边的云原生生态往往容易走向臃肿：为了写个对象存储备份往 `monoio`（基于 Linux `io_uring` 的 thread-per-core Rust 异步运行时）引擎里塞进 400 个 crate 的 AWS SDK（外加第二套 `tokio` 工作窃取异步运行时）、维护十几个 **CRD**（Custom Resource Definition，Kubernetes 自定义资源定义）的重型 Operator，或者让新开发者在执行第一条 `SET` 前先手工拼 Docker、Prometheus 和 **seccomp**（容器用于限制系统调用的 Linux 内核过滤器）配置。

本篇拆解让 Rudis 开箱即用、贴近云原生的三块核心能力：

1. **零依赖 AWS SigV4 S3 客户端（`src/s3.rs`）：** Rudis 内置的对象存储客户端，统一 **RDB**（Redis 二进制时间点快照）冷启动恢复/备份与 Kafka/Stream 冷分块归档和保留期 GC。
2. **极简 Rudis Kubernetes Operator（`deploy/k8s/operator/`）：** 轻量级 Go 控制器，借鉴 Dragonfly Operator 的单 CRD 极简体验，适配标准 `INFO replication` 与最高偏移量 `REPLICAOF` 故障切换。
3. **一键开发者体验（`src/doctor.rs`、`docker-compose.dev.yml`、`deploy/homebrew/rudis.rb`）：** 内置诊断 CLI，涵盖主机体检、自动脱敏诊断包与全栈本地开发环境。

---

## 1. 架构：一套 S3 层、一个 CRD、一条本地启动命令

```mermaid
flowchart LR
    K8S["Rudis K8s Operator (Go)<br/>单 CRD: kind: Rudis"] -->|协调 Pod 与 REPLICAOF| PODS["Rudis Pods (6379 + 9092 + 9121)<br/>io_uring Seccomp 配置"]
    PODS -->|冷启动恢复与异步 BGSAVE| S3["零依赖 SigV4 S3 客户端 (src/s3.rs)<br/>4 并发上传池 · ring + rustls"]
    PODS -->|封存分块与保留期 GC| S3
    S3 -->|系统 CA HTTPS / HTTP| OBJ["AWS S3 / Cloudflare R2 / MinIO"]
    DEV["开发者本机<br/>rudis doctor · support-bundle · compose"] --> PODS
```

三块能力遵循同一原则：**零冗余运行时依赖、最小化运维活动部件**。

---

## 2. 零依赖 AWS SigV4 S3 客户端（`src/s3.rs`）

### 为什么不引入 `aws-sdk-s3`
Rudis 已经为 TLS 1.3 链接了 `ring` 与 `rustls`，并在分片线程运行 `monoio`（`io_uring`）运行时。引入 `aws-sdk-s3` 会额外拖入 `tokio`、`hyper` 与数百个传递依赖，拉长编译时间并增加阻塞分片循环的风险。因此，`src/s3.rs`（Rudis 内置的对象存储客户端）直接基于 `ring` 与 `rustls` 实现了 **约 720 行纯 Rust HTTP/1.1 + HTTPS S3 客户端**，使用 **AWS SigV4**（AWS Signature Version 4，AWS S3、Cloudflare R2 与 MinIO 通用的 HMAC-SHA256 请求签名规范）：

- **系统 CA 根证书加载（`load_system_root_certs`）：** 自动读取 `/etc/ssl/certs/ca-certificates.crt`、`/etc/pki/tls/certs/ca-bundle.crt`、`/etc/ssl/cert.pem` 或 `/etc/ssl/ca-bundle.pem` 以支持 AWS S3、Cloudflare R2 与 GCS S3 兼容 HTTPS 端点，同时支持本地 MinIO 明文 HTTP。
- **单个参数打通全链路（`--s3-snapshot-uri s3://bucket/prefix`）：**
  1. **RDB 冷启动恢复（`restore_rdb_if_missing`）：** 空卷新 Pod 启动时，在对外开放端口前原子下载 `{prefix}/rdb/latest.rdb`（通过 `.rdb.s3tmp` 原子重命名）。
  2. **异步 RDB 备份（`upload_rdb_async`）：** `SAVE`/`BGSAVE` 完成后由独立后台线程上传，零阻塞分片事件循环。
  3. **冷 Stream/Kafka 分块归档与保留期 GC（`enqueue_chunk_upload`、`enqueue_chunk_delete`、`get_chunk_from_s3`）：** 封存的 256 KB NVMe 分块通过有界队列（`flume::bounded(2048)`）非阻塞入队上传至 `{prefix}/kafka/{stream}/{offset:020}.seg`；过期分块异步入队 `DELETE`；本地 NVMe 缓存缺失时冷读自动回源 S3。

### 4-Worker 并行上传池将 S3 归档 ΔRSS 压降 −66.1%
初版 S3 上传仅使用单条后台线程。在持续 Kafka/Stream 写入压测下（**424 个封存分块 / 62.4 MB**），单条 HTTP/1.1 线程消化速度追不上 4 个分片封存分块的速度，导致待上传的 `Vec<u8>` 在内存中积压（`ΔRSS = 26.3 MB`）。

改为共享有界队列的 **4-Worker 并行上传池**（`rudis-s3-<port>-0..3`）后，分块随封随传，服务端 **ΔRSS 直降 −66.1%**，写入 P99 延迟同步下降 **−22.4%**：

| S3 归档模式（424 分块 / 62.4 MB） | ΔRSS (MB) | 写入 P99 (ms) | 提升 |
|---|---:|---:|---|
| 单线程上传 | 26.3 | 2.92 | 基线 |
| **4-Worker 并行上传池** | **8.91** | **2.27** | **ΔRSS −66.1%，P99 −22.4%** |

---

## 3. 极简 Rudis Kubernetes Operator（`deploy/k8s/operator/`）

**Kubernetes Operator** 是运行在集群内的控制器，通过持续执行**协调循环（reconciliation loop）**观察实际 Pod 状态并下发指令，直到集群收敛到你声明的 YAML 期望状态。许多 Redis Operator 暴露十余个 CRD 且依赖独立 Sentinel 集群。我们借鉴 **Dragonfly Operator 的单 CRD 极简体验**（`rudis.io/v1alpha1`、`kind: Rudis`、简写 `rd`），并将协调器（`internal/controller/reconciler.go`，Go 协调循环核心）适配到 Rudis 的标准协议与启动参数：

| 对比维度 | Dragonfly Operator | Rudis Operator |
|---|---|---|
| **CRD** | `dragonflydb.io/v1alpha1` `Dragonfly` | `rudis.io/v1alpha1` `Rudis`（`rd`） |
| **容器启动参数** | `--alsologtostderr`、`--proactor_threads`、`--admin_port` | `--port 6379`、`--threads`、`--maxmemory`、`--kafka-port`、`--s3-snapshot-uri` |
| **主从切换与拓扑** | Dragonfly `REPLICAOF` + `DFLYCLUSTER` | 标准 `INFO replication`、`REPLICAOF <master> 6379`、`REPLICAOF NO ONE` |
| **快照与分层** | `DFLY LOAD` / S3 | `--s3-snapshot-uri s3://...`（RDB 冷启动恢复 + 冷分块归档） |
| **Linux `io_uring`** | 默认 seccomp | `seccompProfile: Unconfined` 或 `deploy/seccomp/rudis-io-uring.json` |

### 最高复制偏移量选主（`PlanTopology`）
每次 Reconcile 循环中，`PlanTopology`（`reconciler.go` 中的主从选主规划器）通过 `SendRESP`（极简原生 **RESP**——Redis 序列化线协议——客户端辅助函数）向就绪 Pod 发送 `INFO replication` 并解析 `role`、`master_host` 与 `slave_repl_offset`：
1. 若已存在就绪的 `master`，保持其为主节点，并向所有尚未指向它的就绪 Pod 下发 `REPLICAOF <master-ip> 6379`。
2. 若当前无就绪 `master`，选举 **`slave_repl_offset` 最高**的就绪副本（同偏移量按 Pod 名称字典序确定性决胜），下发 `REPLICAOF NO ONE` 升主，将其余副本指向新主 IP，并更新 Pod 的 `role=master|replica` 标签让 Kubernetes Service 立即切流。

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

---

## 4. 一键开发者体验

### `rudis doctor` 与 `rudis support-bundle`（`src/doctor.rs`）
这两个子命令实现在 `src/doctor.rs`（Rudis 内置诊断工具模块）中：
- **`rudis doctor [--addr host:port] [--no-connect]`：** 1 秒完成主机与在线实例体检——检查平台/CPU 核数、Linux `io_uring` 是否可用（若被容器 seccomp 拦截则直接给出 `--security-opt seccomp=./deploy/seccomp/rudis-io-uring.json` 提示）、`RLIMIT_NOFILE`（进程最大文件句柄上限，建议 `>= 10,000`）、`vm.overcommit_memory`（Linux 虚拟内存分配策略）、**透明大页（THP）**（容易引发内存延迟毛刺的内核大页合并机制），以及在线 `PING`、`INFO` 与 `SLOWLOG LEN`。
- **`rudis support-bundle [--addr host:port] [-o file]`：** 一键收集主机信息、`INFO ALL`、`SLOWLOG GET 20`、`LATENCY LATEST` 与 `CONFIG GET *` 到单个可分享诊断文件，并在落盘前自动将敏感字段（`requirepass`、`masterauth`、`tls-key-file-pass`、`s3-snapshot-uri`）脱敏为 `<REDACTED>`。

### `docker-compose.dev.yml` 与 Homebrew（`deploy/homebrew/rudis.rb`）
- **一条命令拉起全栈本地环境：** `docker compose -f docker-compose.dev.yml up --build` 同时启动 Rudis（`6379` RESP + `9092` Kafka + `9121` Prometheus `/metrics`，预载 `deploy/seccomp/rudis-io-uring.json`）、MinIO S3（自动创建 `rudis` 桶）、Prometheus 与预装仪表盘的 Grafana。
- **macOS / Linux Homebrew：** `brew tap warrenzhu25/tap && brew install rudis` 安装二进制及后台服务（开放 `6379`/`9092`/`9121`），安装校验直接运行 `rudis doctor --no-connect`。

---

## 5. 权衡取舍、局限与复现方式

- **极简 S3 客户端边界：** `src/s3.rs` 有意只实现单段 SigV4 `PUT`/`GET`/`DELETE`（每请求 `Connection: close`），不包含分片上传或 STS AssumeRole 临时凭证刷新；超大 RDB 或 IRSA/OIDC 短期凭证场景建议控制单快照体积或通过 sidecar 刷新环境变量。
- **Operator 拓扑范围：** 初版 `rudis.io/v1alpha1` Operator 聚焦主从高可用 **StatefulSet**（为有状态 Pod 提供稳定网络名与持久卷的 Kubernetes 控制器，对标 Dragonfly Operator 核心模型）；多分片 Redis Cluster 在线扩缩容可直接使用 Rudis 原生 `CLUSTER MIGRATION` 与 Helm Chart。

```bash
# 1. 主机体检与 S3 / doctor 单元测试
cargo run --release -- doctor --no-connect
cargo test --lib s3::tests
cargo test --lib doctor::tests

# 2. Rudis K8s Operator 协调器单元测试
(cd deploy/k8s/operator && go test ./...)

# 3. 一键本地开发全家桶（Rudis + MinIO + Prometheus + Grafana）
docker compose -f docker-compose.dev.yml up --build
```

---

*上一篇：[第 10 篇：自动驾驶式运维 — 硬件自动配置、`AUTOTUNE` 与云上灰故障自愈](10-autotune-and-gray-failure-self-healing.md) | 下一篇：[第 12 篇：测试、混沌工程与工程纪律](12-testing-chaos-and-engineering-discipline.md) | [系列目录](README.md)*
