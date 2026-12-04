> **语言：** [English](../04-cluster-ha-and-atomic-slot-migration.md) | **中文**

# 第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

生产里跑“1 主 + 2 从”高可用，传统 Redis/Valkey 一直有个两难：要么额外多部署 **3 个独立的 Redis Sentinel 进程**（共 6 个进程、两套配置与监控），要么直接上 **3 主 3 从 Cluster**（至少 6 节点，因为 Redis Cluster 只有主节点有投票权）。

Rudis 既完整实现了分片 Redis Cluster（含 Redis 8.4 原子槽迁移），也用**零额外进程**解决了 1M+2R 高可用。

---

## 1. 零 Sentinel 的 1M+2R 内建高可用

只需两个参数 —— `cluster-enabled yes` 和 `cluster-replica-votes yes` —— 3 个 Rudis 节点（1 主承载 `0..16383` 全槽 + 2 从）就能自主完成故障检测与自动选主：

- **全员投票（`cluster-replica-votes yes`）**：当集群持槽主节点少于 3 个时，从节点也参与 `PFAIL` → `FAIL` 仲裁与选举投票。主节点挂掉后，2 个存活从节点形成 2/3 多数派，直接推举复制 offset 最高的从节点晋升新主。
- **内建 Sentinel 发现 API（`1cbf89e`）**：Rudis 直接基于实时 `ClusterHub` 状态响应标准 Sentinel 命令（`SENTINEL GET-MASTER-ADDR-BY-NAME`、`MASTERS`、`MASTER`、`REPLICAS`/`SLAVES`、`SENTINELS`、`CKQUORUM`、`MYID`），切主时自动向 `+switch-master` 通道发布 Pub/Sub 通知。现有 `redis-py` / `go-redis` / `ioredis` Sentinel 客户端无需部署任何 Sentinel 进程即可直连。
- **角色感知 HTTP 探针（`872c918`）**：`--metrics-port 9121` 提供 `/readyz/master`（仅当主节点且未被 `CLUSTERDOWN` 隔离时返回 200，否则 503）与 `/readyz/replica`（仅当已同步从节点时返回 200），任何四层/七层 LB 或 K8s Service 可自动切流。

### 混沌切主 RTO 实测（`scripts/soak_ha.py`）

持续写入 `WAIT 1` 确认数据、`cluster-node-timeout 2000` 下循环 `SIGKILL` 主节点：

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 2. 完整 Redis Cluster 与步进式原子槽迁移（ASM）

多分片集群下，Rudis 完整支持 gossip、`CLUSTER SLOTS` / `SHARDS`、`MOVED` / `ASK` 重定向、在线 resharding 和 Redis 8.4 的 `CLUSTER MIGRATION IMPORT/CANCEL/STATUS`。

由于没有 `fork()`，初版 ASM 一次性序列化整个待迁槽位，迁移 10 万 × 1 KB key 时曾导致源节点 `PING` 卡顿 **2.4 秒**（约 5 s/GB）。我们将其重构为**步进式写时复制快照**（每次 ~1 ms 穿插在正常请求间，领先目标最多 64 MB，写前先拷贝旧值），最慢 `PING` 即使在 debug 构建下也降至 **<0.5 秒**，且迁移期间并发 `INCR` 零丢失、零重复。

---

## 3. 真实 SDK 与 `kind` 冒烟揪出的 3 个生产级 Bug

1. **`redis-py 8.1` RESP3 Sentinel 报错（`a0dc8f8`）**：`redis-py 8` 默认 RESP3，要求 `SENTINEL MASTERS`/`REPLICAS` 返回 RESP3 `%N` map 而非 RESP2 `*2N` 扁平数组。根据 `CURRENT_CLIENT_RESP3` 动态输出 map 后，7 大 SDK 全绿。
2. **`nodes.conf` 掉电丢元数据风险（`src/cluster.rs`）**：原本 `fs::write` + `fs::rename` 未对临时文件和父目录 `sync_all()`，ext4/xfs 掉电可能产生 0 字节 `nodes.conf`。已对齐 `aof.rs` 的完整 `sync_all` + rename + 父目录 `fsync`。
3. **Docker `-p 9121:9121` 探针被拒（`8fa36c5`）**：在 `release.yml` 加上实机 `docker run` + `kind` `helm install` 冒烟后，立刻抓出 `Dockerfile` 默认 `CMD` 写了 `--metrics-bind 127.0.0.1` 导致容器外访问 9121 端口报 `exit 56`。改为 `0.0.0.0` 后 Docker 和 K8s 实机冒烟一次全绿。

---

*下一篇：[第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景](05-nvme-tiering-and-ai-workloads.md)。*
