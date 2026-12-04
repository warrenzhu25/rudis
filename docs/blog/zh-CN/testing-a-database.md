> **语言：** [English](../testing-a-database.md) | **中文**

# 像欠债一样测试一个 Redis 兼容数据库

给数据库做速度演示其实最简单：拉起 `memtier_benchmark`、跑满 16 核、贴一张柱状图，然后评论区就开始争论编译参数。

真正决定生死的门槛是**正确性**。如果切主会丢已确认写入、槽迁移后主从悄悄漂移、或者客户端发一条大 `SADD` 就让慢日志漏掉 3.5 MiB 内存，没人关心你能跑 500 万 QPS。

我开始用 Rust + Linux `io_uring` 写 [Rudis](https://github.com/warrenzhu25/rudis)（一个 thread-per-core Redis 兼容内存数据库）后，最终花在测试框架、混沌压测和性能门禁上的工程时间，比写好几个数据结构加起来还多。这篇复盘一下我们踩过的坑、测试系统怎么揪出它们，以及如果重来第一天就会搭好的基础设施。

---

## 1. 直接借用 Redis 官方测试套（并且拒绝作弊）

自己给自己写单测有个天然盲区：你测的往往只是“你以为你实现的逻辑”，而不是客户端依赖了 15 年的边角语义。

我最早做的最值钱的决定，就是原封不动跑 **89 套 Redis/Valkey 官方 TCL 测试套**（数据类型、Stream、Lua、Function、ACL、客户端驱逐、`WAITAOF`、RDB/AOF、PSYNC2、Redis Cluster 切主、Redis 8.4 原子槽迁移 `CLUSTER MIGRATION`）。

两条铁律守住底线：
- **每条跳过的用例都必须在 `scripts/tcl_skips/` 写明架构原因**（比如 Rudis 不 `fork()`）。凡是 Rudis 自己不对的，绝不跳过，必须修。
- **拒绝“调大 sleep 糊弄过去”**。CI 里 `unit/lazyfree` 曾有 ~30% 偶发失败，深挖下去抓出**两个货真价实的内存 Bug**：
  1. `slowlog` 把 10 万参数的慢 `SADD` 整份克隆进 `Vec` 后只 `truncate(31)` 没 `shrink_to_fit()`，每条慢日志钉死 **3.5 MiB**；
  2. 2 MiB 客户端读缓冲切走 1.04 MiB 后剩 984 KiB，刚好卡在 1 MiB 收缩阈值（`QUERY_BUF_KEEP_BYTES`）下方长期驻留。降到 512 KiB 并配合 jemalloc tcache 刷新后，`unit/lazyfree` 彻底 100% 稳定。

### 真实客户端 SDK 抓出 TCL 测不到的坑

我们维护了覆盖 **7 大主流 SDK**（`redis-py 8.1`、`go-redis v9`、`ioredis 5`、`node-redis 5`、`valkey-glide 1.3`、`Jedis 5`、`Lettuce 6`）× 13 类场景的兼容矩阵。第一回跑 Sentinel 场景时 `redis-py 8.1` 直接报错 `AttributeError: 'list' object has no attribute 'items'`——因为 `redis-py 8` 默认 RESP3，要求 `SENTINEL MASTERS`/`REPLICAS` 返回 RESP3 `%N` map 而非 RESP2 扁平数组。补上 5 行 RESP3 map 编码后，7 大 SDK 100% 全绿。

---

## 2. 24/7 混沌 Soak 与 HA 切主 RTO

每次合入 `main` 都要经受 6 节点集群混沌压测（`scripts/soak_cluster.py`）：稳态流量 + 追踪每条已确认 `INCR` 的计数器 + 大 value 校验，后台不断触发切主、reshard、ASM、`BGSAVE` 与 `kill -9`，结束时全量比对主从 `DEBUG DIGEST`，断言 **0 丢写**。

针对内建 1M+2R 零 Sentinel HA，我们还写了 `scripts/soak_ha.py`，在持续 `WAIT 1` 写入下循环 `SIGKILL` 主节点：

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 3. 一切以实测为准，包括你自己的“优化”

1. **全量同步 3.14× 提速**：Profile 100 万 × 512 B（524 MB RDB）全量同步（3.05s）揪出三大瓶颈（串行 shard 快照、5.24 亿次 `windows(40)` EOF 扫描、8× 重复 CRC64），改为并行分片快照 + SIMD `memchr::memmem` + 流式 CRC64 后降至 **0.97s（594 MB/s）**。
2. **`Vec<u8>` 翻车反杀**：接着给 `repl-diskless-load=on-empty-db` 写了纯内存 `Vec<u8>` 缓冲，测试全绿，结果一测 545 MiB 反而比写临时文件 + `mmap` **慢了 35%**（1.52s vs 1.13s），原因是未知长度反复倍增拷贝了 ~1.5 GB！改用 Linux `libc::memfd_create` + `MappedFile::from_file` 后回到 **1.25s**，**0 磁盘 I/O 且不输落盘速度**。
3. **诚实对比竞品**：早期 README 拿 Dragonfly v1.39 对比夸大了领先幅度；换到 Dragonfly v2.1 与 Valkey 9.2 重新交错压测后，16 核下 Rudis 在 pipeline `SET`（+10%）、`GET`（+47%）、10-key `MGET`/`DEL`（~2×）领先 Dragonfly，8 核下更胶着且 Valkey 赢两项。内存方面，10M×32B 为 **94.1 B/key RSS**（Valkey 89 B），1M×1KiB 为 **1,142 B/key RSS（比 Valkey 省 15%）**。

---

## 4. 把 CI 和发版做到快得愿意天天跑

- 本地全量 CI 通过 5 条并行流水线 + 独立网络/PID 命名空间从 **85 分钟压到 ~16–20 分钟**。
- 多架构发版从 QEMU 模拟（**1 小时 26 分钟**）切到原生 `ubuntu-22.04` + `ubuntu-24.04-arm` 后降至 **6 分 32 秒**，并自动在 `ubuntu-latest` 实跑 `docker run` 与 `kind` 集群 `helm install` 冒烟。

---

## 5. 5 秒试用（欢迎来踩坑）

```bash
docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello world
```

- **仓库**：https://github.com/warrenzhu25/rudis
- **Releases**：https://github.com/warrenzhu25/rudis/releases/tag/v0.1.0
- **内部原理连载**：[Rudis 内部原理（6 篇系列）](README.md)
