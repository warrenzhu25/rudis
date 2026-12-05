> **语言：** [English](../04-cluster-ha-and-atomic-slot-migration.md) | **中文**

# 第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

如果你在生产上想跑一套最经典的“1 主 + 2 从”高可用架构，传统 Redis/Valkey 会立刻向你收一笔每个 SRE 都深恶痛绝的运维税：要么在 3 个数据节点之外再额外部署 **3 个独立 Redis Sentinel 进程**（进程数翻倍、两套配置语法、两套监控告警、两套 TLS 证书轮换），要么咬牙上 **6 节点 Redis Cluster**（3 主 3 从，因为 Redis Cluster 规定只有持槽主节点才有投票权）。

Rudis 既完整实现了分片 Redis Cluster（含 Redis 8.4 原子槽迁移），也把 1M+2R 高可用直接内建进了 3 个 Rudis 节点本身，彻底省掉 Sentinel 集群。这一篇我们以毫秒为单位跟踪一次 `SIGKILL` 切主在 `src/cluster.rs` 里的完整状态流转，拆解少数派 `CLUSTERDOWN` 脑裂隔离，复盘步进式 CoW 如何把原子槽迁移的 `PING` 卡顿从 **2.4 秒压到 <0.5 秒**，并分享 `redis-py 8` 和 `kind` Kubernetes 实机测试抓出的三个真实生产 Bug。

---

## 零 Sentinel 的 1M+2R 高可用（`src/cluster.rs`）

只需给 3 个 Rudis 节点加上 `--cluster-enabled yes --cluster-replica-votes yes`，把 `0..16383` 全槽分给节点 0，让节点 1 和节点 2 执行 `CLUSTER REPLICATE`（或者直接跑 `scripts/setup_ha.sh`）。没有任何 Sentinel 进程，但这 3 个节点已经组成了一套自愈且原生兼容 Sentinel 协议的高可用组。

整套机制的核心就藏在 `ClusterHub::replicas_vote` 这一行判断里（`src/cluster.rs:4385`）：

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

只要开启 `cluster-replica-votes` **且当前持槽主节点少于 3 个**（如 1M+2R），组内所有节点（主+从）都拥有投票权，多数派仲裁阈值为 `3 / 2 + 1 = 2`。而一旦未来业务扩容成 3 主以上的标准分片集群，`masters_serving` 达到 3，`replicas_vote` 自动关闭，无缝切回标准 Redis Cluster 的仅主节点投票语义——完全不需要改配置！

### 毫秒级时间线：当 `n0` 吃下一记 `SIGKILL`

我们跟着 `scripts/soak_ha.py` 的真实混沌演练（`cluster-node-timeout 2000`、持续 `WAIT 1` 确认写入）走一遍：

1. **`t = 0.00 s` — 主节点骤死**：`n0` 瞬间被 `SIGKILL` 干掉。`n1` 和 `n2` 与 `n0` 的复制 TCP 连接立刻断开并开始重连，同时集群总线 gossip 循环不再收到 `n0` 的 `PONG`。
2. **`t ≈ 2.00 s` — `PFAIL` → `FAIL` 仲裁（`note_unreachable`，`src/cluster.rs:4705`）**：一旦 `now - node.pong_recv > cluster_node_timeout`，存活的 `n1` 与 `n2` 各自把 `n0` 标为 `PFAIL` 并通过 gossip 互相通告。当 `pfail_reports + me >= 2`（两个存活投票者达成共识），`n0` 升级为 `FAIL` 并全网广播 `FAIL <n0_id>`。
3. **`t ≈ 2.50–3.20 s` — 按复制进度选举**：存活从节点递增 `current_epoch`，携带自己的复制 offset 广播 `FAILOVER_AUTH_REQUEST`。每个投票者在同一 epoch 内只投一票，且只投给复制进度不落后于自己的候选者。数据最新的从节点拿到 `votes >= 2` 胜出。
4. **`t ≈ 3.29 s` — 原子晋升与全网宣告**：胜出者（`n1`）停掉旧同步线程、调用 `repl.make_master()`、将自身角色切为 `"master"`、接管 `0..16383` 全槽、往 `+switch-master` 队列压入事件，并广播 `FAILOVER_ANNOUNCE <n1_id> <epoch> 0-16383`。与此同时，`n1` 的 HTTP `/readyz/master` 从 `503` 翻成 `200`，所有存活节点上的 `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` 全部指向 `n1`。
5. **`t ≈ 3.38 s` — `+switch-master` Pub/Sub 推送**：Shard 0 上每 100 ms 运行一次的后台协程（`src/server.rs:2937`）排空 `hub.take_switch_master_events()`，向 `+switch-master` 频道发布 `mymaster <old_ip> <old_port> <new_ip> <new_port>`。订阅该频道的 Sentinel SDK 毫秒级切流，无需干等轮询周期。
6. **旧主复活自动降级回流（`rejoin = 0.16–0.53 s`）**：`n0` 重启（或网络恢复）后看到 `n1` 带着更高的 `config_epoch` 掌管着 `0..16383`，自动通过 `take_follow()` 降级为从节点追赶 `n1`，并把 `/readyz/replica` 翻为 `200`。

### 脑裂怎么办？少数派分区隔离（`update_cluster_state`）
`SIGKILL` 只是最简单的故障，真正会丢数据的是**网络分区把 `n0` 孤立却没杀掉它**。Rudis 严格执行少数派隔离规则（`src/cluster.rs:4746`）：当持槽主节点发现 `reachable_voters < total_voters / 2 + 1`（1M+2R 下即 `1 < 2`），立刻置位 `cluster_down = true`，拒绝一切写命令返回 `-CLUSTERDOWN`，并把 `/readyz/master` 翻为 `503` 让负载均衡立刻摘流。网络恢复后，旧主还会维持 `rejoin_delay = node_timeout.clamp(500, 5000)` ms 的隔离窗口，确保学到新主的更高 epoch 并自动降级后才重新接流。

`scripts/soak_ha.py` 3 轮连续强杀实测输出如下：

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 步进式 CoW 原子槽迁移（ASM）

在多分片集群里，Redis 8.4 引入了 `CLUSTER MIGRATION IMPORT/CANCEL/STATUS`，通过“槽快照 + 增量流 + 短暂写暂停交接”实现整段槽位的原子迁移。

由于没有 `fork()`，初版 ASM 一次性同步序列化待迁槽位的所有 key——迁移 10 万 × 1 KB key 时曾把源节点 `PING` 卡死 **2.4 秒**（约 5 秒/GB），在线扩缩容完全不可接受。

我们将其重构为复用第 3 篇的步进式用户态 CoW 快照引擎：
- 每 shard 以 **~1 ms 步长**穿插在正常客户端请求之间导出待迁槽位；
- 背压严格限制领先目标节点的在途快照不超过 **64 MiB**，慢目标绝不会把源节点撑爆 OOM；
- 迁移期间改到未导出 key 时先吐出旧值再写入，同时把增量写按序送进目标同步缓冲。

同样 10 万 × 1 KB 迁移，源节点最慢 `PING` 从 **2.4 秒降到 <0.5 秒**（甚至是在 debug 构建下！），期间并发 `INCR` 零丢失、零重复。

---

## 真实 SDK 与 `kind` 实测抓出的 3 个生产 Bug

只靠单测测高可用永远会漏网。下面三个货真价实的生产 Bug，全是在真实外部 SDK、掉电审计与 Kubernetes 冒烟测试里浮出水面的：

### Bug 1：`redis-py 8.1` RESP3 Sentinel 崩溃（`a0dc8f8`）

- **背景：** Rudis 在服务端内建了 `SENTINEL MASTERS`、`SENTINEL REPLICAS`、`SENTINEL GET-MASTER-ADDR-BY-NAME` 发现接口，让现有 Sentinel 客户端无需独立 Sentinel 进程即可自动切主。
- **问题：** 首次跑 7-SDK 兼容矩阵的 Sentinel 场景时，`redis-py 8.1` 当场抛出 `AttributeError: 'list' object has no attribute 'items'`。原因是 `redis-py 8` 默认协商 RESP3（`HELLO 3`），要求每条 Sentinel 元数据返回 RESP3 `%N` map，而我们原先无论连接协议版本都吐 RESP2 `*2N` 扁平数组。
- **修复：** 在 `write_kv_map` 里检查 `CURRENT_CLIENT_RESP3`，对 RESP3 连接吐 `%N` map、对 RESP2 连接吐 `*2N` 数组（仅 6 行代码）。
- **结果：** `redis-py 8.1` 及全部 7 个 SDK 的 13 项兼容场景全线通过。

### Bug 2：`nodes.conf` 掉电 0 字节截断风险（`src/cluster.rs:997`）

- **背景：** 在 Redis Cluster 与 Rudis HA 中，`nodes.conf` 持久化保存节点身份、`currentEpoch`、`configEpoch`、主从关系与槽位位图；重启丢文件会导致节点以 epoch 0 回归并忘记拓扑。
- **问题：** 上线前持久性审计发现，`nodes.conf` 先 `std::fs::write(&tmp)` 再立刻 `std::fs::rename`，既没对临时文件调 `file.sync_all()`，也没对父目录做 `fsync`。在 ext4/xfs 延迟分配下，`rename` 后瞬间掉电会留下 0 字节 `nodes.conf`。
- **修复：** 对齐 `aof.rs` 的崩溃安全落盘流：写临时文件 → `file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`。
- **结果：** 集群拓扑持久化获得了与 RDB / AOF 同等级别的掉电一致性保障。

### Bug 3：Docker `-p 9121:9121` 健康探针被拒（`8fa36c5`）

- **背景：** Rudis 在 `9121` 端口提供 `/healthz`、`/readyz`、`/readyz/master` 与 Prometheus `/metrics`，供 Docker 和 Kubernetes 探活并把流量路由到当前主节点。
- **问题：** `.github/workflows/release.yml` 首次跑通实机 `docker run -p 6379:6379 -p 9121:9121` 冒烟（`smoke-e2e`）时，`curl http://127.0.0.1:9121/healthz` 直接报 `exit 56`（Connection reset by peer）。排查发现 `Dockerfile:67` 默认 `CMD` 写了 `--metrics-bind 127.0.0.1` 而非 `0.0.0.0`，拦死了所有宿主机转发进容器的探测连接。
- **修复：** 将 `Dockerfile:67` 默认参数改为 `--metrics-bind 0.0.0.0`。
- **结果：** 实机 `docker run` 探针校验与 3-Pod `kind` Kubernetes `mode=ha` 强杀主 Pod 自动切主冒烟在 `v0.1.0` 发布前全部一次绿灯。

---

## 小结

高可用并不一定意味着多养一套 Sentinel 集群。通过“少于 3 主时开放从节点投票 + 内建 Sentinel 发现 API + 角色感知 `/readyz/master` HTTP 探针”，3 个 Rudis 节点就能在零额外进程下跑出 ~3.4 s 自动切主与零 `WAIT 1` 丢写。

下一篇[第 5 篇](05-nvme-tiering-and-ai-workloads.md)我们走出纯内存边界：看 Rudis 如何用 `io_uring` + 4 KB `SmallBins` + 双水位防抖动把冷数据无缝下沉到 NVMe，如何以 5.26 GB/s 承载 1–4 MiB vLLM KV-Cache，以及多 shard HNSW 语义缓存如何做到 0.71 ms p50 延迟。
