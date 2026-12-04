> **语言：** [English](../04-cluster-ha-and-atomic-slot-migration.md) | **中文**

# 第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

用 Redis/Valkey 跑 1 主 2 从高可用一直有运维税：要么多维护 **3 个独立 Sentinel 进程**（共 6 个进程、两套配置与监控），要么上 **6 节点 Cluster**（3 主 3 从，因为 Redis Cluster 只有主节点有投票权）。

Rudis 既完整实现了分片 Redis Cluster（含 Redis 8.4 原子槽迁移），也把 1M+2R 高可用直接内建进了 3 个 Rudis 节点中。这篇拆解 `src/cluster.rs` 里的仲裁公式、脑裂隔离、`+switch-master` 推送循环和步进式 CoW 原子槽迁移。

---

## 1. 零 Sentinel 1M+2R 高可用：仲裁公式与脑裂隔离（`src/cluster.rs`）

开启 `--cluster-enabled yes --cluster-replica-votes yes` 后，3 节点组（1 主持有 `0..16383` 全槽 + 2 从）自主完成故障转移：

### 投票权激活条件（`ClusterHub::replicas_vote`，`src/cluster.rs:4385`）
```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```
- **当持槽主节点 `< 3` 个时**（如 1M+2R）：主从全员具备投票权，`failure_quorum = 3 / 2 + 1 = 2`。
- **当持槽主节点 `>= 3` 个时**（标准分片 Cluster）：自动退回标准 Redis Cluster 仅主节点投票语义！

### 自动切主状态机
1. **故障判定（`note_unreachable`，`src/cluster.rs:4705`）**：当 `now - node.pong_recv > cluster_node_timeout` 时，存活从节点标记旧主 `PFAIL` 并通过 gossip 扩散；一旦 `pfail_reports + me >= 2`（两个存活从节点达成共识），升级为 `FAIL` 并广播 `FAIL <id>`。
2. **按复制进度选举**：从节点递增 `current_epoch` 发起 `FAILOVER_AUTH_REQUEST`，投票者在同一 epoch 内只投一票且仅投给数据不落后的候选者。胜出者停掉旧同步链、调用 `repl.make_master()` 接管 `0..16383` 槽、写入 `+switch-master` 队列并广播 `FAILOVER_ANNOUNCE <my_id> <epoch> 0-16383`。
3. **少数派脑裂隔离（`update_cluster_state`，`src/cluster.rs:4746`）**：若旧主只是网络分区而非宕机，它会立刻发现 `reachable_voters < size / 2 + 1`（1 < 2），置位 `cluster_down = true`（拒绝写入返回 `CLUSTERDOWN`），并把 HTTP `/readyz/master` 从 `200` 翻为 `503`。网络恢复后保持隔离 `rejoin_delay = node_timeout.clamp(500, 5000)` ms，学到更高 epoch 的新主后自动降级为从节点（`take_follow()`）。

### 内建 Sentinel 发现 + `+switch-master` 推送
- `ClusterHub::handle_sentinel` 直接基于实时拓扑响应 `GET-MASTER-ADDR-BY-NAME`、`MASTERS`、`MASTER`、`REPLICAS`/`SLAVES`、`SENTINELS`、`CKQUORUM`、`MYID`（RESP3 客户端自动返回 `%N` map）。
- Shard 0 每 100 ms 排空 `hub.take_switch_master_events()`（`src/server.rs:2937`），向 `+switch-master` 通道广播 `mymaster <old_ip> <old_port> <new_ip> <new_port>`，让 Sentinel SDK 毫秒级切流。

### 混沌切主 RTO 实测（`scripts/soak_ha.py`，`cluster-node-timeout 2000`）

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 2. 步进式 CoW 原子槽迁移（ASM）

Redis 8.4 的 `CLUSTER MIGRATION` 通过“快照 + 增量流 + 短暂写暂停交接”实现槽范围原子迁移。

由于没有 `fork()`，初版 ASM 一次性序列化整个待迁槽位，迁移 10 万 × 1 KB key 时曾把源节点 `PING` 卡死 **2.4 秒**（~5 s/GB）。重构后复用步进式 CoW 快照：
- 每 shard 以 ~1 ms 步长穿插在正常请求间导出；
- 背压上限控制在领先目标节点 **64 MiB** 以内；
- 迁移期间对未导出 key 的写操作先吐出旧值再写，增量流有序送入目标同步缓冲。
- 10 万 × 1 KB 迁移期间最慢 `PING` 从 **2.4 s 降至 <0.5 s**（debug 构建实测），并发 `INCR` 零丢失、零重复。

---

## 3. 真实 SDK 与 `kind` 冒烟揪出的 3 个生产 Bug

1. **`redis-py 8.1` RESP3 Sentinel 崩溃（`a0dc8f8`）**：`redis-py 8` 默认 RESP3，要求 `SENTINEL MASTERS`/`REPLICAS` 返回 RESP3 `%N` map 而非 RESP2 `*2N` 数组。检查 `CURRENT_CLIENT_RESP3` 后 7 大 SDK 全绿。
2. **`nodes.conf` 掉电丢元数据（`src/cluster.rs:997`）**：原先 `fs::write` + `fs::rename` 缺 `sync_all()` 与父目录 `fsync`，ext4/xfs 掉电可能产生 0 字节 `nodes.conf`。已对齐 `aof.rs` 的完整双 `sync_all` 流程。
3. **Docker `-p 9121:9121` 探针被拒（`8fa36c5`）**：在 `release.yml` 加上实机 `docker run` + `kind` `helm install` 冒烟后，当场抓出 `Dockerfile:67` 写了 `--metrics-bind 127.0.0.1` 导致宿主机 `curl` 报 `exit 56`。改为 `0.0.0.0` 后 Docker 与 K8s 探针一次全绿。

---

*下一篇：[第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景](05-nvme-tiering-and-ai-workloads.md)。*
