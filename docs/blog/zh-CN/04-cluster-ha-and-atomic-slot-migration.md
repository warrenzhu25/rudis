> **语言：** [English](../04-cluster-ha-and-atomic-slot-migration.md) | **中文**

# 第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

如果你在生产上想跑一套最经典的“1 主 + 2 从”高可用架构，传统 Redis/Valkey 会立刻向你收一笔每位 SRE 都深恶痛绝的运维税：要么在 3 个数据节点之外再额外部署 **3 个独立 Redis Sentinel 进程**（进程数翻倍、两套配置语法、两套监控告警、两套 TLS 证书轮换），要么咬牙上 **6 节点 Redis Cluster**（3 主 3 从，因为 Redis Cluster 规定只有持槽主节点才有投票权）。

Rudis 既完整实现了分片 Redis Cluster（含 Redis 8.4 原子槽迁移），也把 1M+2R 高可用直接内建进了 3 个 Rudis 节点本身，彻底省掉 Sentinel 集群。本篇先从第一性原理拆解 Redis Cluster 的四大基石——16,384 哈希槽、Gossip 协议、故障转移投票以及 `MOVED`/`ASK` 重定向——让后续架构水到渠成；接着以毫秒为单位跟踪一次 `SIGKILL` 切主在 `src/cluster.rs` 里的完整状态流转，拆解少数派 `CLUSTERDOWN` 脑裂隔离；然后解释为什么朴素槽迁移会丢写或卡死客户端，复盘步进式 CoW 如何把原子槽迁移的 `PING` 卡顿从 **2.4 秒压到 <0.5 秒**；最后分享 `redis-py 8` 和 `kind` Kubernetes 实机测试抓出的三个真实生产 Bug。

---

## 从第一性原理看 Redis Cluster

在深入 Rudis 源码之前，先建立一个清晰的全局心智模型：Redis Cluster 不依赖 ZooKeeper 或 etcd 等外部协调器，全靠四个核心机制运转。

### 1. 16,384 哈希槽与 Hash Tag
Redis Cluster 没有把 key 直接哈希到节点 IP（否则一增删节点就会大面积雪崩），而是引入了一层恰好 **16,384 个逻辑哈希槽（hash slot）**（`0..16383`）的间接层。任意 key 都通过下面的公式确定归属槽位：

```text
slot = CRC16(key) mod 16384
```

如果 key 中包含花括号——例如 `user:{42}:profile` 和 `user:{42}:cart`——集群只会对第一对 `{...}` 里的子串（`42`）计算哈希。这种 **Hash Tag** 机制能保证相关联的 key 必然落进同一个槽，从而让多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）在单节点内原子执行。每个主节点掌管一部分槽位，所有主节点合起来完整覆盖全部 16,384 个槽。

### 2. Gossip 协议（`PING`/`PONG` 与 `PFAIL` → `FAIL`）
每个节点都会在客户端端口加 10000 的位置监听**集群总线（cluster bus）**端口，周期性地与其他节点交换二进制 `PING`/`PONG` 心跳包。每条心跳都会顺带八卦（gossip）几个其他节点的健康状态、角色和 epoch 信息。

为了防止单条网络链路抖动引发误切主，故障检测采用两阶段仲裁：
- **`PFAIL`（主观下线）：** 如果节点 A 超过 `cluster-node-timeout` 没收到节点 B 的 `PONG`，A 在本地把 B 标为 `PFAIL` 并通过 gossip 向外广播这个判断。
- **`FAIL`（客观下线）：** 一旦**超过半数的投票节点**都认为 B 处于 `PFAIL`，B 就会升级为全网公认的 `FAIL`，并广播 `FAIL` 包，正式授权 B 的从节点发起切主选举。

### 3. Epoch 与故障转移投票
集群里的拓扑变更由单调递增的逻辑时钟 **epoch** 排序：`currentEpoch` 是节点见过的全集群最大纪元，`configEpoch` 则是某主节点宣称当前槽位归属时的纪元。主节点进入 `FAIL` 后，其从节点递增 `currentEpoch` 并广播 `FAILOVER_AUTH_REQUEST`。每个投票者在同一 epoch 内最多投一票，且优先投给复制偏移量（offset）最新的候选者。胜出者抬高自己的 `configEpoch`、接管故障主的槽位并全网通告。

### 4. 客户端重定向：`MOVED` 与 `ASK`
支持 Cluster 的客户端会在本地缓存一份 16,384 槽位路由表，平时一跳直达目标主节点。当拓扑发生变化时，服务端用两种不同的重定向错误引导客户端：

```text
  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（不拥有 slot 1042）
     ▲                                        │
     │  -MOVED 1042 10.0.0.2:6379             │  （永久变更：slot 1042 已归节点 B；
     └────────────────────────────────────────┘   客户端更新本地槽位路由表）

  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（slot 1042 正迁往节点 B，该 key 已迁走）
     ▲                                        │
     │  -ASK 1042 10.0.0.2:6379               │  （临时跳转：客户端向节点 B 发送 ASKING + GET
     └────────────────────────────────────────┘   仅此一次，暂不覆盖本地槽位路由表）
```

二者的区别非常关键：**`MOVED`** 表示“槽位已经永久归节点 B 了，请更新本地路由缓存”；**`ASK`** 则表示“这个槽*正在迁移中*，请带上 `ASKING` 前缀去问一次节点 B，但迁移彻底完成前不要改写本地路由表”。

---

## 零 Sentinel 的 1M+2R 高可用（`src/cluster.rs`）

理解了上面的原理，你立刻就明白为什么标准 Redis Cluster 逼着你至少起 **6 个节点**（3 主 3 从）：在标准 Redis Cluster 里，**只有持槽主节点才有投票权**。如果你只有 1 主 2 从，全集群就只有 1 个投票者（主节点自己），一旦主节点宕机，剩余投票者数量为 0——两个存活从节点永远凑不够多数派，根本选不出新主！这也是单分片业务不得不额外搭 3 个 Sentinel 进程的根源。

Rudis 干净利落地消灭了这笔 Sentinel 运维税。只需给 3 个 Rudis 节点加上 `--cluster-enabled yes --cluster-replica-votes yes`，把 `0..16383` 全槽分给节点 0，让节点 1 和节点 2 执行 `CLUSTER REPLICATE`（或者直接跑 `scripts/setup_ha.sh`）。没有任何 Sentinel 进程，但这 3 个节点已经组成了一套自愈且原生兼容 Sentinel 协议的高可用组。

整套机制的核心就藏在 `ClusterHub::replicas_vote` 这一行判断里（`src/cluster.rs:4385`）：

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

只要开启 `cluster-replica-votes` **且当前持槽主节点少于 3 个**（如 1M+2R），组内所有节点（主+从）都拥有投票权，多数派仲裁阈值为 `3 / 2 + 1 = 2`。更妙的是，一旦未来业务扩容成 3 主以上的标准分片集群，`masters_serving` 达到 3，`replicas_vote` 自动关闭，无缝切回标准 Redis Cluster 的仅主节点投票语义——完全不需要改配置！

### 毫秒级时间线：当 `n0` 吃下一记 `SIGKILL`

我们跟着 `scripts/soak_ha.py` 的真实混沌演练（`cluster-node-timeout 2000`、持续 `WAIT 1` 确认写入）走一遍完整切主链路：

```text
  t=0.00s        t≈2.00s            t≈2.50–3.20s          t≈3.29s              t≈3.38s
  ───────        ───────            ────────────          ───────              ───────
  n0 被 SIGKILL  n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 推送
  复制 TCP 断开  pfail+me >= 2 ──►  按复制 offset 投票    接管 0..16383 全槽   +switch-master
  PONG 中断      广播 FAIL <n0_id>  n1 胜出（票数 >= 2）  /readyz/master=200   Sentinel SDK 切流
```

1. **`t = 0.00 s` — 主节点骤死：** `n0` 瞬间被 `SIGKILL` 干掉。`n1` 和 `n2` 与 `n0` 的复制 TCP 连接立刻断开并开始重连，同时集群总线 gossip 循环不再收到 `n0` 的 `PONG`。
2. **`t ≈ 2.00 s` — `PFAIL` → `FAIL` 仲裁（`note_unreachable`，`src/cluster.rs:4705`）：** 一旦 `now - node.pong_recv > cluster_node_timeout`，存活的 `n1` 与 `n2` 各自把 `n0` 标为 `PFAIL` 并通过 gossip 互相通告。当 `pfail_reports + me >= 2`（两个存活投票者达成共识），`n0` 升级为 `FAIL` 并全网广播 `FAIL <n0_id>`。
3. **`t ≈ 2.50–3.20 s` — 按复制进度选举：** 存活从节点递增 `current_epoch`，携带自己的复制 offset 广播 `FAILOVER_AUTH_REQUEST`。每个投票者在同一 epoch 内只投一票，且只投给复制进度不落后于自己的候选者。在 `n1` 和 `n2` 的投票下，数据最新的从节点拿到 `votes >= 2` 胜出。
4. **`t ≈ 3.29 s` — 原子晋升与全网宣告：** 胜出者（`n1`）停掉旧同步线程、调用 `repl.make_master()`、将自身角色切为 `"master"`、接管 `0..16383` 全槽、往 `+switch-master` 队列压入事件，并广播 `FAILOVER_ANNOUNCE <n1_id> <epoch> 0-16383`。与此同时，`n1` 的 HTTP `/readyz/master` 从 `503` 翻成 `200`，所有存活节点上的 `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` 全部指向 `n1`。
5. **`t ≈ 3.38 s` — `+switch-master` Pub/Sub 推送：** Shard 0 上每 100 ms 运行一次的后台协程（`src/server.rs:2937`）排空 `hub.take_switch_master_events()`，向 `+switch-master` 频道发布 `mymaster <old_ip> <old_port> <new_ip> <new_port>`。订阅该频道的 Sentinel SDK 毫秒级切流，无需干等轮询周期。
6. **旧主复活自动降级回流（`rejoin = 0.16–0.53 s`）：** `n0` 重启（或网络恢复）后看到 `n1` 带着更高的 `config_epoch` 掌管着 `0..16383`，自动通过 `take_follow()` 降级为从节点追赶 `n1`，并把 `/readyz/replica` 翻为 `200`。

### 脑裂怎么办？少数派分区隔离（`update_cluster_state`）

`SIGKILL` 其实是最简单的故障形态；真正会让数据库悄悄丢数据的，是**网络分区把 `n0` 孤立却没杀掉它的进程**。如果 `n0` 在少数派分区里继续接收写入，而多数派那边已经选出 `n1` 当新主，两边数据就会彻底分叉；等网络恢复 `n0` 降级成从节点时，它在分区期间接收的写入会全部蒸发。

Rudis 严格执行少数派隔离规则（`src/cluster.rs:4746`）：只要持槽主节点发现 `reachable_voters < total_voters / 2 + 1`（1M+2R 下即 `1 < 2`），立刻置位 `cluster_down = true`。从那一刻起，`n0` 拒绝一切写命令返回 `-CLUSTERDOWN`，并把 `/readyz/master` 翻为 `503` 让 Kubernetes Service 和负载均衡立刻摘流。哪怕网络恢复，旧主还会维持 `rejoin_delay = node_timeout.clamp(500, 5000)` ms 的隔离窗口，确保通过 gossip 学到新主的更高 epoch 并干净降级后，才重新对外接流。

`scripts/soak_ha.py` 3 轮连续强杀实测输出如下：

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 为什么朴素槽迁移伤筋动骨——以及步进式 CoW 原子槽迁移（ASM）

在业务不停服的前提下把哈希槽从一个分片搬到另一个分片，是所有分布式数据库里最棘手的操作之一。

在经典 Redis Cluster 里，扩缩容靠 `CLUSTER SETSLOT MIGRATING`/`IMPORTING` 配合 `MIGRATE` **逐个 key 搬运**。这套老方案有三大顽疾：
1. **逐 key 往返与事件循环阻塞：** 每次 `MIGRATE` 都要序列化单个 key、同步发给目标端、等对方回 `OK` 再本地删除——遇到大 key 会直接卡死事件循环，百万级 key 动辄搬上几分钟。
2. **多 key 命令撕裂失败：** 当同一个槽里一半 key 还在节点 A、另一半已经搬到节点 B 时，任何同时访问两边 key 的多 key 命令（`MGET`、`MULTI/EXEC`、Lua）都会直接报错 `-TRYAGAIN`，直到整个槽搬完。
3. **`ASK` 重定向风暴：** 凡是已经搬走的 key，客户端都要在两个节点之间来回折腾 `-ASK` 重定向。

为了彻底解决这些痛点，**Redis 8.4 引入了原子槽迁移（Atomic Slot Migration，ASM）**（`CLUSTER MIGRATION IMPORT/CANCEL/STATUS`）：不再逐个 key 零敲碎打，而是把整段槽位当作一个原子单元迁移——源节点先发一份时间点快照，边导入边流式推送期间的增量写入，最后极短暂地暂停写入完成交接并一次性切换槽位归属，客户端永远不会看到“搬了一半的槽”。

### 不用 `fork()` 也能做到不卡顿

因为 Rudis 不用 `fork()`，我们的第一版 ASM 采用了一次性同步遍历待迁槽位所有 key 的方式。它在小数据单测里原子性 100% 没问题，但一跑真实压测——**10 万 × 1 KB key**——源节点 `PING` 直接被卡死 **2.4 秒**（约 5 秒/GB），在线扩缩容完全不可接受。

我们随即将 ASM 重构为复用第 3 篇的**步进式用户态写时复制快照引擎**（`AofImage`）：

```text
  源节点（N 个 Shard）                                    目标节点
  ──────────────────────                                  ────────────────
  1. 步进式 CoW 快照（每 shard ~1 ms 切片，
     与正常客户端请求穿插执行） ───────────────────────►  批量 RESTORE 流
     [64 MiB 背压上限，防止慢目标撑爆源节点 OOM]
  2. 写入尚未导出的 key：
     先导出旧值进快照 + 将新写按序追加进增量缓冲 ──────►  有序增量流
  3. 尾部极短写暂停 ───────────────────────────────────►  原子切换槽归属
                                                          （0 次多 key 撕裂！）
```

- **~1 ms 协作式步进：** 每个 shard 以约 1 ms 的小步长在正常客户端请求的间隙遍历待迁槽位，常规 `GET`/`SET`/`PING` 顺滑放行。
- **64 MiB 背压硬顶：** 快照流水线领先目标端已消费进度的在途缓冲绝不超过 **64 MiB**，即使目标端或网络很慢，也绝不会把源节点撑爆 OOM。
- **精准一次（Exact-Once）的实时写入：** 迁移期间若客户端改写尚未导出的 key，shard 先把该 key 的旧值吐进快照流，再把本次新写入按序送入目标同步缓冲。临近尾声、增量缓冲几乎排空时，Rudis 短暂暂停待迁槽位的写入、排干最后几个字节，并在所有 shard 上原子切换槽位归属。

在完全相同的 10 万 × 1 KB 迁移压测下，源节点最慢 `PING` 从 **2.4 秒骤降到 <0.5 秒**（甚至是在 debug 构建下！），期间并发 `INCR` 全部精准落地，零丢失、零重复。

---

## 真实 SDK 与 `kind` 实测抓出的 3 个生产 Bug

只靠单元测试测高可用永远会漏网——单测只能验证*你自己*写进去的假设。下面三个货真价实的生产 Bug，全是在真实外部 SDK、掉电持久性审计与 Kubernetes 实机集群里浮出水面的：

### Bug 1：`redis-py 8.1` RESP3 Sentinel 崩溃（`a0dc8f8`）

Rudis 在服务端内建了 Redis Sentinel 发现命令（`SENTINEL MASTERS`、`SENTINEL REPLICAS`、`SENTINEL GET-MASTER-ADDR-BY-NAME`），让现有 Sentinel 客户端无需部署独立 Sentinel 进程即可开箱即用。

然而首次跑 7-SDK 兼容矩阵的 Sentinel 场景时，`redis-py 8.1` 当场抛出 `AttributeError: 'list' object has no attribute 'items'`。排查原因：与老版本 RESP2 客户端不同，`redis-py 8` 默认协商 **RESP3**（`HELLO 3`），要求每条 Sentinel 元数据记录返回 RESP3 `%N` map；而我们原先的处理函数无论连接协商了什么协议版本，都一律吐 RESP2 `*2N` 扁平数组。

在 `write_kv_map` 里检查 `CURRENT_CLIENT_RESP3`——RESP3 连接吐 `%N` map、RESP2 连接吐 `*2N` 数组——只花了 6 行代码。修复后，`redis-py 8.1` 以及全部 7 个 SDK 的 13 项兼容场景全线绿灯。

### Bug 2：`nodes.conf` 掉电 0 字节截断风险（`src/cluster.rs:997`）

无论 Redis Cluster 还是 Rudis HA，`nodes.conf` 都保存着节点最关键的持久化集群身份：`currentEpoch`、`configEpoch`、节点 ID、主从关系和持槽位图。如果重启丢了 `nodes.conf`，节点会带着 epoch 0 和空白拓扑重新入群，极易引发集群混乱。

上线前的持久性审计中，我们发现 `nodes.conf` 的落盘逻辑只是 `std::fs::write(&tmp)` 后立刻 `std::fs::rename(&tmp, &path)`——既没有对临时文件调用 `file.sync_all()`，也没有对父目录做 `fsync`。在开启延迟分配的 `ext4`/`xfs` 文件系统上，如果 `rename` 之后瞬间掉电，目录项可能先于数据块落盘，导致重启后磁盘上只剩一个 **0 字节的 `nodes.conf`**。

我们将其替换为与 `aof.rs` 一致的崩溃安全落盘流：写临时文件 → `file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`。至此，集群拓扑状态获得了与 RDB / AOF 完全同等级别的掉电一致性保障。

### Bug 3：Docker `-p 9121:9121` 健康探针被拒（`8fa36c5`）

Rudis 在 `9121` 端口提供 `/healthz`、`/readyz`、`/readyz/master` 与 Prometheus `/metrics`，供 Docker 和 Kubernetes 探活并把客户端流量精准路由到当前主节点。

但 `.github/workflows/release.yml` 首次跑通实机 `docker run -p 6379:6379 -p 9121:9121` 冒烟测试（`smoke-e2e`）时，`curl http://127.0.0.1:9121/healthz` 直接报 `exit 56`（Connection reset by peer）。原来 `Dockerfile:67` 的默认 `CMD` 写了 `--metrics-bind 127.0.0.1` 而非 `0.0.0.0`，导致容器内的 HTTP 监听器把所有宿主机端口转发进来的探测连接统统拒之门外！

将 `Dockerfile:67` 的默认 `--metrics-bind` 从 `127.0.0.1` 改为 `0.0.0.0` 后，问题迎刃而解。实机 `docker run` 探针校验与 3-Pod `kind` Kubernetes `mode=ha` `kubectl delete pod --grace-period=0 --force` 强杀主 Pod 自动切主冒烟测试，在任何一个外部用户拉取 `v0.1.0` 镜像之前全部一次绿灯通过。

---

## 小结

高可用并不一定意味着多养一套 Sentinel 集群。通过“少于 3 主时开放从节点投票 + 原生兼容 RESP2/RESP3 的 Sentinel 发现 API + 角色感知 `/readyz/master` HTTP 探针”，3 个 Rudis 节点就能在零额外进程下跑出 ~3.4 s 自动切主与零 `WAIT 1` 丢写。而当业务真正需要横向扩展到多分片集群时，复用我们的步进式用户态 CoW 快照引擎，还能在零 `fork()` 的前提下让 Redis 8.4 原子槽迁移顺滑无阻塞。

下一篇[第 5 篇](05-nvme-tiering-and-ai-workloads.md)我们走出纯内存边界：聊聊 DRAM 与 NVMe SSD 的成本与物理特性，看 Rudis 如何用 `io_uring` + 4 KiB `SmallBins` + 双水位防抖动把冷数据无缝下沉到 NVMe，如何以 5.26 GB/s 承载 1–4 MiB vLLM KV-Cache，以及 RediSearch BM25 和多 shard HNSW 向量检索如何做到 0.71 ms p50 语义缓存。
