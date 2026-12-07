> **语言：** [English](../10-250ms-live-cluster-autoscaling-and-striped-transactions.md) | **中文**

# 第 10 篇：250ms 在线集群扩缩容、1,024 条带 VLL 事务锁，以及一次真实撕裂读 Bug 复盘

*上一篇：[第 9 篇：驯服数据倾斜 — Hot Slot、Single Hot Key、跨核原子 Lua 与混合 `MGET`/`MSET`](09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md) | [系列目录](README.md)*

绝大多数 Redis 兼容数据库的基准测试都停留在单节点稳态 `GET`/`SET`。但真实生产集群从不处于永恒稳态：业务高峰需要在线**扩容（Scale-Out `3M → 4M`）**，低谷需要在线**缩容（Scale-In `4M → 3M`）**压缩成本，而跨分片事务（`MULTI/EXEC`）与流水线 `MGET`/`MSET` 始终在后台并发奔跑。

这一篇记录 Rudis `0.1.0` 在集群弹性、跨分片事务和正确性防线上的三个硬核工程里程碑：
1. **250ms 级在线集群扩缩容（`3M → 4M → 3M` 及全主从 HA `3M+3R → 4M+4R`）**：Scale-Out 比 **Dragonfly 快 `3.66×`**（`0.237 s` vs `0.868 s`）、比 **Valkey 快 `106.5×`**；Scale-In 比 **Dragonfly 快 `1.36×`**（`0.225 s` vs `0.306 s`）、比 **Valkey 快 `359.5×`**——以及我们如何把两个藏在写暂停关键路径里的同步 `fsync()` 摘掉，将长尾延迟直接腰斩。
2. **1,024 条带键级 VLL 锁**：把跨分片 `MULTI/EXEC` 从 `58.5K` 推到 **`179.2K tx/s`（+3.06×）**。
3. **回归门禁的价值**：发版前全量 E2E + 第二轮安全审计直接拦下一处 100% 可复现的跨分片流水线 `MSET` 撕裂读 Bug 与并行 `EXEC` ACL 绕过隐患。

---

## 1. 在线集群扩缩容：Rudis ASM vs Dragonfly vs Valkey

### 测试环境与方法

三方引擎运行在完全一致的独占物理核（主节点 `[8-15]`，HA 模式副本 `[16-23]`，压测端 `[0-7]`），统一由 [`scripts/benchmark_autoscaling.py`](../../../scripts/benchmark_autoscaling.py) 驱动（接入公共挂死检测模块 [`scripts/bench_watchdog.py`](../../../scripts/bench_watchdog.py)）：

- **数据集：** `100,000 × 1 KB`（~100 MB），均匀分布在 16,384 个槽。
- **在线扩容（`3M → 4M`）：** 加入空节点 `M3`，在持续 50:50 `SET`/`GET` 流量下把 **4,096 个槽（占 25% 键空间 = 24,941 keys / 24.4 MB）** 并发从 `M0/M1/M2` 迁入 `M3`，校验 0 丢数。
- **在线缩容（`4M → 3M`）：** 在持续 50:50 流量下把 `M3` 全部 **4,096 个槽（24.4 MB）** 排空回 `M0/M1/M2` 并下线 `M3`，校验 0 丢数。

### 我们在 Rudis ASM 中定位并消灭的两个隐形瓶颈

首轮实测 Rudis Scale-Out 就已比 Valkey 快 ~93×（`0.270 s` vs `25.25 s`），但对照 Dragonfly 暴露出两个精准短板：
1. **快照步长偏粗（`1 ms / 1 MB`）**：`src/shard.rs` 的 `migration_image_step` 单步最多占用 `io_uring` 事件循环 `1 ms` / `1 MB`，把在线请求 `p99` 顶到 `8.87–12.56 ms`。
2. **写暂停窗口里的同步 `fsync()`**：目标端 `ClusterHub::take_slots()` 与源端 `DONE` 在持 `pause_slots` 写暂停期间各自同步调用了 `save_config()`（每次两次磁盘 `sync_all()` = **40–50 ms** 的 `writes_paused`！），直接卡顿单线程事件循环。

**修复方案（`src/shard.rs`、`src/asm.rs`、`src/cluster.rs`）：**
- 新增 ASM 专用步长预算：`ASM_SAVE_STEP = 250 µs`、`ASM_IMAGE_PIECE_BYTES = 128 KiB`，目标端每应用 32 条导入命令主动 `yield_now()`，把单次事件循环占用压低 `4×`。
- 新增合并式后台异步落盘 `ClusterHub::save_config_async()`：`take_slots()` 与 `DONE` 立刻恢复客户端写入，把 `nodes.conf` 落盘交给后台合并线程——`io_uring` 主线程零 `fsync()` 阻塞。
- handoff 排空循环先自旋 `8 × yield_now()` 再 `sleep(100 µs)`，并开启 `M3 → M0/M1/M2` 三路并发 Scale-In 排空。

### 前后 A/B 与三方实测对比

| 阶段（4,096 槽 / 24.4 MB） | Rudis 优化前 | **Rudis 优化后** | Dragonfly (`DFLYCLUSTER`) | Valkey (`MIGRATE`) |
| :--- | :---: | :---: | :---: | :---: |
| **Scale-Out (`3M→4M`)** | 0.270 s (`90.2 MB/s`)<br>保持 76.2% / p99 8.87 ms / max 33.35 ms | **0.237 s (`102.9 MB/s`)**<br>保持 79.7% / p99 8.05 ms / **max 23.95 ms** | 0.868 s (`28.1 MB/s`)<br>保持 **86.8%** / p99 **3.99 ms** / max 53.21 ms | 25.247 s (`1.0 MB/s`)<br>保持 56.7% / p99 15.37 ms / max 31.01 ms |
| **Scale-In (`4M→3M`)** | 0.508 s (`48.0 MB/s`)<br>保持 74.8% / p99 12.56 ms / max 38.90 ms | **0.225 s (`108.1 MB/s`)**<br>保持 **83.4%** / p99 8.18 ms / **max 18.52 ms** | 0.306 s (`79.5 MB/s`)<br>保持 83.3% / p99 **4.16 ms** / max 55.59 ms | 80.880 s (`0.3 MB/s`)<br>保持 62.0% / p99 13.80 ms / max 32.65 ms |
| **4M 稳态 `memtier` (P16)** | 1,012,227 ops/s | **981,069 ops/s** | 388,221 ops/s | 965,386 ops/s |
| **丢数 / 报错** | 0 / 0 | **0 / 0** | 0 / 0 | 0 / 0 |

### 生产级 HA 全主从在线扩缩容（`3M+3R → 4M+4R → 3M+3R`）

在 8 节点全主从复制（`M0..M3` + `R0..R3`）下同样完成实测验证：
- **HA Scale-Out (`3M3R → 4M4R`)**：`M3 + R3` 加入并建链仅 `0.40 s`，4,096 槽在线迁移并实时同步到新副本 `R3` 耗时 **`0.353 s`（`69.1 MB/s`，吞吐保持 `82.0%`，`p99 6.41 ms`）**，**`M3` 丢数 `0`、`R3` 丢数 `0`**，4M+4R 稳态吞吐 **`1,100,140 ops/s`**。
- **HA Scale-In (`4M4R → 3M3R`)**：排空 4,096 槽回 `M0/M1/M2` 及副本 `R0/R1/R2` 耗时 **`0.248 s`（`98.1 MB/s`，`max 26.00 ms`）**，**主节点丢数 `0`、副本节点丢数 `0`**。

---

## 2. 1,024 条带键级 VLL 锁：跨分片 `MULTI/EXEC` 提速 +3.06×

在 `22debe8` 引入无锁 `ShardTxLock` 与并行 `EXEC` 批处理后，跨分片 `MULTI/EXEC` 从 `58,487` 升至 `112,886 tx/s`。但 `perf` 立刻指出了天花板：**65% 的 CPU 时间空转在 `IoUringDriver::inner_park`**——8 把分片级锁从数学上把 2-shard 事务并发度卡死在 **4 路**（`4 / 35 µs ≈ 114K tx/s`）。

**重构方案（`src/router.rs` & `src/connection/tx.rs`）：**
- 引入 **1,024 条带键级非阻塞 VLL 锁表（`KeyTxLocksGuard`）**：即便落在同一对分片上，只要键集合不相交，就按升序条带在 ~5 ns 内无冲突加锁并行执行。
- 通过 **每分片独立 cache line 的 Dekker 计数器**（`KEY_TX_ACTIVE[64]` ↔ `SHARD_TX_ACTIVE`）与分片级锁（跨分片 Lua、`pause_cross_shard_writes`、槽重平衡）安全互斥，热路径零跨核 cache-line 乒乓。
- 用 `HAS_WATCHED_KEYS` 快速守卫 `unwatch_keys`，无 `WATCH` 事务彻底跳过全局监听表。

**结果：** 跨分片 `MULTI/EXEC` 跃升至 **`179,192 tx/s`（+3.06×）**，且完整通过官方 `unit/multi` TCL 套件。

---

## 3. 回归门禁抓出的真实 Bug：流水线 `MSET` 撕裂读与 ACL 绕过

发版前跑全量 E2E 与第二轮安全审计直接拦截了两处高危问题：

1. **100% 可复现的跨分片流水线 `MSET` 撕裂读（`test_cross_shard_mget_sees_mset_and_exec_whole_e2e`）：**
   - **根因：** 单条 `MSET` 走 `router.mset_atomic()`（持有 `XShardKeyWriteGuard`），而测试辅助函数发送 `[MSET, PING]` 两命令流水线时，命中了 `src/connection/squash.rs` 的 `write_fast_path && Command::Mset` 分支——**漏拿了 `XShardKeyWriteGuard`**，导致并发 `MGET` 出现 40%–99% 撕裂读。
   - **修复：** 在 1-RTT 折叠路径里用 `folded_mset_guards: SmallVec<[XShardKeyWriteGuard; 4]>` 持锁直至 `flush_remote_batches_for` 完成，增加与待校验 `MGET` 的条带重叠检测；同时将 `KEY_STRIPES` 扩容至 **65,536 条带**（512 KiB，仍用 `u16` 索引）消除生日悖论假冲突，并把 `XSHARD_LOCKFREE_WRITERS` 按核分桶。
   - **结果：** 撕裂读从 `~6,000 / 13,000` 归零至 **`0 / 13,000`（`MSET` 与 `EXEC` 双双 100% 通过）**。
2. **第二轮安全加固：**
   - 在 `src/connection/tx.rs` 的 `can_parallel` 补上 `&& !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)`，封堵 `default` 用户配置自定义 ACL 时的并行 `EXEC` 绕过。
   - 在 `src/json.rs` 增加 `MAX_JSON_PATH_SEGMENTS = 128` 深度上限及单测，防范恶意超深 JSONPath 攻击。

---

*延伸阅读：[系列目录](README.md) | [Cluster Autoscaling 完整基准报告](../../benchmarks/autoscaling.md)*
