> **语言：** [English](../05-cluster-ha-and-live-autoscaling.md) | **中文**

# 第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

在生产环境用 Redis 或 Valkey 跑一套经典的“1 主 + 2 从”（**1M+2R**）高可用架构，SRE 必须面对一笔众所周知的运维税：要么在 3 个数据节点外再额外部署 **3 个独立 Redis Sentinel 进程**（Redis 的外部监控守护进程，负责监测主节点故障并提升从节点，使进程数、配置语法、监控告警与 TLS 证书轮换全部翻倍），要么直接上 **6 节点 Redis Cluster**（3 主 3 从，因为 Redis Cluster 规定只有持槽主节点才有投票权）。

即便上了分片集群，在线弹性扩缩容也是下一个痛点：流量洪峰需要在线**扩容（`3M → 4M`，即 3 主扩至 4 主）**，低谷期需要在线**缩容（`4M → 3M`）**降本，但传统逐 Key `MIGRATE` 每迁 25 MB 动辄耗时数十秒，还会用 `-TRYAGAIN` 撕裂多 Key 命令并引发 `ASK` 重定向风暴。

本篇按五段式结构拆解 Rudis 的高可用与集群弹性扩缩容体系：

1. **背景原理：** Redis Cluster 四大基石、1M+2R 为何被迫依赖 Sentinel，以及传统 `MIGRATE` 的痛点。
2. **核心架构：** 零 Sentinel 1M+2R 高可用（`cluster-replica-votes yes`，在主节点少于 3 个时允许从节点参与故障切换投票的配置项）、少数派 `CLUSTERDOWN` 脑裂隔离，以及无 `fork()` 步进式 CoW 原子槽迁移（ASM）。
3. **瓶颈与优化：** 将 ASM `PING` 卡顿从 `2.40 s` 压至 `<0.50 s`、`250 µs / 128 KiB` 协作式节流，以及从写暂停窗口摘除同步 `fsync()`（强制将缓冲数据刷入物理磁盘的系统调用）。
4. **深度工程教训：** 不阻塞 `io_uring` 的掉电安全 `nodes.conf` 持久化，以及步进式 CoW 迁移中的协作式分片与 64 MiB 背压。
5. **基准实测：** 3 轮 `SIGKILL` 混沌切主（`3.42 s` **RTO**——恢复时间目标，即主节点宕机到新主恢复可写的耗时；零 **`WAIT 1`** 丢写，其中 `WAIT 1` 要求每条写入阻塞至至少 1 个从节点确认）与三方在线扩缩容实测（扩容 `0.24 s`，**3.66×** Dragonfly / **107×** Valkey；缩容 `0.23 s`，**1.36×** Dragonfly / **360×** Valkey）。

---

## 1. 背景原理：Redis Cluster 基石与传统重分片痛点

### Redis Cluster 的四个核心原语

Redis Cluster 不依赖 ZooKeeper 或 etcd，完全靠四个机制自洽运转：

1. **16,384 哈希槽与 Hash Tag：** Redis Cluster 将整个键空间划分为 16,384 个固定逻辑分区（**哈希槽**），任意 Key 通过 `slot = CRC16(key) mod 16384` 映射归属槽。包含花括号（如 `user:{42}:profile`、`user:{42}:cart`）时仅哈希第一对 `{...}` 内子串，确保关联 Key 落入同一槽以支持原子多 Key 命令。
2. **Gossip 协议（`PING`/`PONG`、`PFAIL` → `FAIL`）：** 节点通过集群总线端口（`client_port + 10000`）交换心跳。超时未回 `PONG` 标为主观下线 `PFAIL`，超过半数投票节点达成共识后升级为客观下线 `FAIL` 并全网广播。
3. **Epoch 与按复制进度选举：** 单调递增的 `currentEpoch` / `configEpoch` 为拓扑变更定序。主节点 `FAIL` 后，从节点递增 `currentEpoch` 发起 `FAILOVER_AUTH_REQUEST`，投票者每 epoch 仅投一票且优先选复制偏移量最新者。
4. **`MOVED` 与 `ASK` 客户端重定向：**

```text
  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（不拥有 slot 1042）
     ▲                                        │
     │  -MOVED 1042 10.0.0.2:6379             │  （永久变更：slot 1042 已归节点 B；
     └────────────────────────────────────────┘   客户端更新本地槽位路由表）

  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（slot 1042 正迁往节点 B，该 Key 已迁走）
     ▲                                        │
     │  -ASK 1042 10.0.0.2:6379               │  （临时跳转：客户端向节点 B 发送 ASKING + GET
     └────────────────────────────────────────┘   仅此一次，暂不覆盖本地槽位路由表）
```

### 1M+2R 的投票死结与传统 `MIGRATE` 的瓶颈

标准 Redis Cluster 中**只有持槽主节点有投票权**。1 主 2 从场景下主节点一死，剩余投票者为 0，两个存活从节点永远凑不够**法定多数派（quorum，批准切主所需的严格过半票数）**，只能外挂 3 个 Sentinel 进程。

同时，传统逐 Key 迁移（`CLUSTER SETSLOT MIGRATING/IMPORTING` + `MIGRATE`）存在三大顽疾：逐 Key 同步往返阻塞事件循环、半迁移槽上的多 Key 命令报 `-TRYAGAIN`，以及持续的 `ASK` 重定向风暴。Redis 8.4 引入**原子槽迁移（ASM）**（`CLUSTER MIGRATION IMPORT/CANCEL/STATUS`），以整段槽为原子单位执行快照、增量追赶与瞬间交接，彻底消除半迁移态。

---

## 2. 核心架构：零 Sentinel 高可用与步进式 CoW ASM

### 零 Sentinel 1M+2R 高可用（`src/cluster.rs`）

给 3 个 Rudis 节点加上 `--cluster-enabled yes --cluster-replica-votes yes`，把 `0..16383` 全槽分给 `n0`，让 `n1`/`n2` 执行 `CLUSTER REPLICATE`（或运行 `scripts/setup_ha.sh`）。无需任何 Sentinel 进程，3 个节点即组成原生兼容 Sentinel 协议（`SENTINEL MASTERS`/`REPLICAS`/`GET-MASTER-ADDR-BY-NAME`、`+switch-master` Pub/Sub 及 HTTP `/readyz/master`）的自愈高可用组。

核心逻辑浓缩在 `ClusterHub::replicas_vote`（`src/cluster.rs` 中的集群投票资格判断）一行代码中：

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

当开启 `cluster-replica-votes` 且持槽主节点少于 3 个时，所有节点（主+从）均参与投票，多数派阈值为 `3 / 2 + 1 = 2`；一旦未来扩容至 3 主以上标准分片集群，`replicas_vote` 自动关闭，零配置切回标准主节点投票语义。

### 毫秒级 `SIGKILL` 切主与脑裂隔离

```text
  t=0.00 s       t≈2.00 s           t≈2.50–3.20 s         t≈3.29 s             t≈3.38 s
  ────────       ────────           ─────────────         ────────             ────────
  n0 被 SIGKILL  n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 推送
  复制 TCP 断开  pfail+me >= 2 ──►  按复制 offset 投票    接管 0..16383 全槽   +switch-master
  PONG 中断      广播 FAIL <n0_id>  n1 胜出（票数 >= 2）  /readyz/master=200   Sentinel SDK 切流
```

1. **`t = 0.00 s`：** `n0` 骤死，`n1`/`n2` 复制链路断开且停止收到 `PONG`。
2. **`t ≈ 2.00 s`：** 超过 `cluster-node-timeout`（`2000 ms`）后双方标 `PFAIL`，满足 `pfail_reports + me >= 2` 升级为 `FAIL` 并全网广播。
3. **`t ≈ 2.50–3.20 s`：** 从节点递增 `current_epoch` 按复制进度投票，数据最新者拿到 `votes >= 2` 胜出。
4. **`t ≈ 3.29 s`：** 胜出者 `n1` 提升为新主（`repl.make_master()`）、接管全槽、广播 `FAILOVER_ANNOUNCE`、将 HTTP 就绪探针 `/readyz/master` 翻为 `200`，并更新 Sentinel 发现接口。
5. **`t ≈ 3.38 s`：** Shard 0 每 100 ms 排空待发切主事件并推送 `+switch-master`，触发 Sentinel SDK 毫秒级切流。
6. **旧主自动降级回流（`0.16–0.53 s`）：** `n0` 恢复后见 `n1` 更高 `config_epoch`，自动降级为从节点追赶新主。

**少数派脑裂隔离（`update_cluster_state`，Rudis 的集群健康度评估器）：** 网络分区导致的**脑裂**（被孤立的旧主在多数派选出新主后仍继续接收写入）比 `SIGKILL` 更危险。持槽主节点一旦发现 `reachable_voters < total_voters / 2 + 1`（1M+2R 即 `1 < 2`），立即标记集群不可用、拒绝所有写入（`-CLUSTERDOWN`）并将 `/readyz/master` 翻为 `503`。即便网络恢复，旧主仍维持 `rejoin_delay = node_timeout.clamp(500, 5000)` ms 隔离窗口，确保通过 gossip 学到新主 epoch 并降级后才重新接流。

### 无 `fork()` 步进式 CoW 原子槽迁移

Rudis 的 ASM 直接复用[第 4 篇](04-persistence-replication-and-zero-downtime-migration.md)中的用户态 Key 级 CoW 快照引擎（`AofImage`）：

```text
  源节点（N Shard）                                       目标节点
  ────────────────                                        ────────
  1. 步进式 CoW 快照（250 µs / 128 KiB 切片，
     与正常客户端命令穿插执行）─────────────────────────►  批量 RESTORE 流
     [64 MiB 背压上限防止源节点 OOM]                       （每应用 32 条命令主动让出）
  2. 尚未导出 Key 的实时写入：
     先导出旧值快照 + 写入追加进增量缓冲 ───────────────►  严格保序的增量流
  3. 尾段极短写暂停（窗口内零 fsync！）─────────────────►  原子槽位交接
                                                          （零多 Key 撕裂！）
```

---

## 3. 瓶颈与优化

### 从 2.40 s 卡顿压到 <0.50 s：步进式 CoW 重构

初版 ASM 采用单次同步遍历导出迁移槽，虽然严格原子，但在 **100K × 1 KB** 压测下把源节点 `PING` 卡死了 **2.40 s**（约 5 s/GB）。重构为步进式用户态 CoW（`AofImage`）后，即便在 Debug 构建下最慢 `PING` 也降至 **<0.50 s**，并发 `INCR` 保持严格精确一次。

### 摘除在线扩缩容（`3M → 4M → 3M`）中的两大隐性瓶颈

首次三方在线扩缩容压测（`scripts/benchmark_autoscaling.py`）中，Rudis 扩容已领先 Valkey 约 93×（`0.27 s` vs. `25.2 s`），但 Profile 暴露了两个延迟瓶颈：

1. **快照步长过粗（`1 ms / 1 MB`）：** 每分片快照步进函数（`migration_image_step`，位于 `src/shard.rs`）单步占用 `io_uring` 事件循环长达 `1 ms` / `1 MB`，将前台 p99 推高至 `8.87–12.6 ms`。
2. **写暂停窗口内触发同步 `fsync()`：** 目标端接管槽位的 `take_slots()` 与源端 `DONE` 均同步调用 `save_config()`，两次 `sync_all()` 磁盘刷盘直接在客户端写暂停窗口里卡住 **40–50 ms**！

三处精准修复（`src/shard.rs`、`src/asm.rs`、`src/cluster.rs`）：
- **细粒度 ASM 协作预算：** 将单步快照预算收紧至 **`250 µs` / `128 KiB`**（`ASM_SAVE_STEP` / `ASM_IMAGE_PIECE_BYTES`，收发双端让出粒度细化 4×，目标端每应用 32 条命令主动 yield）。
- **合并式异步落盘（`save_config_async()`）：** `take_slots()` 与 `DONE` 立即解除写暂停，由单条合并后台线程异步落盘 `nodes.conf`——**`io_uring` 线程零 `fsync()`**。
- **低延迟交接与 3 路并发缩容：** 交接排空循环先 `8 × yield_now()` 再 `100 µs` 休眠，缩容阶段开启 `M3 → M0/M1/M2` 三路并发排空。

优化后扩容耗时从 `0.27 s`（`90.2 MB/s`，max `33.4 ms`）降至 **`0.24 s`（`103 MB/s`，max `24.0 ms`）**；缩容耗时直接砍半，从 `0.51 s`（`48.0 MB/s`，max `38.9 ms`）降至 **`0.23 s`（`108 MB/s`，max `18.5 ms`）**。

---

## 4. 深度工程教训

### 教训 1：掉电安全的 `nodes.conf` 持久化与 `io_uring` 解耦

`nodes.conf` 记录节点的持久化集群身份（`currentEpoch`、`configEpoch`、节点 ID、主从关系与槽位图）。上线前持久性审计发现 `src/cluster.rs` 原本直接 `std::fs::write(&tmp)` 后立刻 `rename`，既未对临时文件 `sync_all()` 也未 `fsync` 父目录——在 `ext4`/`xfs` 延迟分配下，若 `rename` 后瞬间掉电，重启后会得到 **0 字节 `nodes.conf`**。

改为标准掉电安全序列（`write tmp → file.sync_all() → rename → sync_parent_dir()`）后彻底堵住了数据丢失隐患，但若在 `take_slots()` / `DONE` 里同步执行，立刻会给 ASM 交接注入 40–50 ms 磁盘刷盘卡顿。正确的系统设计必须兼顾两半：**完整 `sync_all() + sync_parent_dir()` 掉电一致性，配合单线程合并式异步队列（`save_config_async()`）**，让崩溃安全永远不阻塞 `io_uring` 主事件循环。

### 教训 2：步进式 CoW 迁移中的协作式分片与背压边界

即便彻底消灭了 `fork()`，不受约束的用户态快照迭代器依然可能饿死前台协程或撑爆源节点内存。两条硬不变量守住了可预测性：
- **亚毫秒级协作切片（`250 µs / 128 KiB`）：** 同时约束单步 CPU 时间与字节数，让正常 `GET`/`SET` 协程公平共享 `io_uring` 循环，将最大交接尖峰压低最高 52%。
- **64 MiB 强背压上限：** 发送流水线最多领先目标端确认进度 `64 MiB`，慢网络或高负载目标节点绝不会拖垮源节点内存。

---

## 5. 基准实测与取舍

### 零 Sentinel 1M+2R 高可用混沌演练（`scripts/soak_ha.py`）

连续 3 轮强杀当前主节点（`SIGKILL`，`cluster-node-timeout 2000`），全程持续 `WAIT 1` 确认写入：

```text
[Round 1] killed n0 -> elected n1 | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1 -> elected n2 | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2 -> elected n1 | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42 s max=3.54 s
```

### 三方在线集群扩缩容对比（`3M → 4M → 3M`，历史对比：Dragonfly v1.39 与 Valkey 8.1.9）

测试环境：**32 物理核 Linux VM**（Master 绑核 `[8-15]`、HA 模式 Replica 绑核 `[16-23]`、压测端 `[0-7]`；数据集 `100K × 1 KB`，在线持续 50:50 `SET`/`GET` 流量下迁移 **4,096 槽 / 24.9K Keys / 24.4 MB**；完整报告见 [`docs/benchmarks/autoscaling.md`](../../benchmarks/autoscaling.md)）。全部四组测试均实现 **0 丢 Key、0 报错**。

#### 在线扩容（`3M → 4M`，4,096 槽 / 24.4 MB）

| 引擎 | 耗时 (s) | 带宽 (MB/s) | 吞吐保留 (%) | P99 (ms) | 最大尖峰 (ms) | 相对 Valkey 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9（`MIGRATE`） | 25.2 | 1.0 | 56.7 | 15.4 | 31.0 | 1.00× |
| Dragonfly v1.39（`DFLYCLUSTER`） | 0.87 | 28.1 | **86.8** | **3.99** | 53.2 | 29.0× |
| Rudis 0.1.0（优化前） | 0.27 | 90.2 | 76.2 | 8.87 | 33.4 | 93.3× |
| **Rudis 0.1.0（优化后）** | **0.24** | **103** | 79.7 | 8.05 | **24.0** | **107×** |

#### 在线缩容（`4M → 3M`，4,096 槽 / 24.4 MB）与 4M 稳态

| 引擎 | 耗时 (s) | 带宽 (MB/s) | 吞吐保留 (%) | P99 (ms) | 最大尖峰 (ms) | 4M 稳态 (ops/s) | 相对 Valkey 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Valkey 8.1.9（`MIGRATE`） | 80.9 | 0.3 | 62.0 | 13.8 | 32.7 | 965K | 1.00× |
| Dragonfly v1.39（`DFLYCLUSTER`） | 0.31 | 79.5 | 83.3 | **4.16** | 55.6 | 388K | 261× |
| Rudis 0.1.0（优化前） | 0.51 | 48.0 | 74.8 | 12.6 | 38.9 | 1.01M | 159× |
| **Rudis 0.1.0（优化后）** | **0.23** | **108** | **83.4** | 8.18 | **18.5** | **981K** | **360×** |

- **对比 Dragonfly v1.39：** 扩容快 **3.66×**（`0.24 s` vs. `0.87 s`），缩容快 **1.36×**（`0.23 s` vs. `0.31 s`），4M 稳态集群吞吐高 **2.53×**，最大延迟尖峰低 **2.22×–3.00×**。
- **对比 Valkey 8.1.9：** 扩容快 **107×**、缩容快 **360×**，吞吐保留率高 **+23.0 pp**，p99 低 **−47.6%**。
- **坦诚取舍：** Dragonfly 通过更保守的迁移速率（`28.1 MB/s` vs. `103 MB/s`）在迁移期间维持了更低的稳态 p99（`3.99–4.16 ms` vs. `8.05–8.18 ms`）；Rudis 则快 **3.66×** 完成扩缩容，且最大交接延迟尖峰显著更低（`24.0 ms` vs. `53.2 ms`）。

### 生产 HA 副本同步与多核节点扩缩容

| 拓扑（`4,096` 槽 / `24.4 MB`） | 阶段 | 耗时 (s) | 带宽 (MB/s) | P99 (ms) | 稳态吞吐 (ops/s) | 丢 Key |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **HA（`3M+3R ↔ 4M+4R`）** | 在线扩容 | **0.35** | 69.1 | 6.41 | 1.10M | 0 |
| **HA（`3M+3R ↔ 4M+4R`）** | 在线缩容 | **0.25** | 98.1 | —\* | 1.10M | 0 |
| **多核节点（`3M×4T ↔ 4M×4T`）** | 在线扩容 | **0.17** | 147 | 7.51 | 1.64M | 0 |
| **多核节点（`3M×4T ↔ 4M×4T`）** | 在线缩容 | **0.16** | 153 | 6.40 | 1.64M | 0 |

> \* HA 扩容前台吞吐保留 **82.0%**，缩容最大延迟尖峰 **26.0 ms**；多核节点（`12 → 16` 核）迁移速率 **150K–156K keys/s**；主从全检 **0 丢 Key**。

### 自行复现

```bash
cargo build --release
# 三方在线扩缩容基准（Rudis vs. Dragonfly vs. Valkey）
python3 scripts/benchmark_autoscaling.py
# 零 Sentinel 1M+2R 高可用混沌测试（3 轮 SIGKILL + WAIT 1 校验）
python3 scripts/soak_ha.py
```

---

*上一篇：[第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移](04-persistence-replication-and-zero-downtime-migration.md) | 下一篇：[第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱](06-taming-skew-transactions-and-lua-sandbox.md) | [系列目录](README.md)*
