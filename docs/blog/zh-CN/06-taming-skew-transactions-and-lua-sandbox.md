> **语言：** [English](../06-taming-skew-transactions-and-lua-sandbox.md) | **中文**

# 第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

在均匀随机 Key 分布下，任何 thread-per-core 数据库都能轻松跑出漂亮的线性扩展曲线。但真实生产流量从来不是均匀的，它总会在四个经典场景下击穿朴素的 shared-nothing 架构：

1. **Hot-Slot 热点槽倾斜（`{tenant_a}:*`）：** 在 Redis Cluster 中，`{hash_tag}` 会把带相同标签的 Key 固定到 16,384 个哈希槽中的同一个槽；单个热门标签把 100K 个 Key 全部打进 1 个核，另外 7 个核围观，同时把同核上所有“吵闹邻居”槽的 p99 尾延迟拖爆。
2. **Single Hot Key 单极热 Key（`config:global`）：** 单个字符串 Key 吃掉 50%+ 的 `GET` 流量，7/8 的连接每次读都要跨核发 mailbox。
3. **跨分片原子 Lua 与 `MULTI/EXEC`：** Key 分布在不同核心上，脚本与事务既要严格原子性，又不能在逆序并发下死锁或形成 **2PL（两阶段锁）锁护航**（事务拿着一把锁干等另一把锁，导致多核退化为串行排队）。
4. **80% `MGET` / 20% `MSET` 混合流水线：** 全局乐观版本号在纯读或纯写下表现优异，一旦读写并发立刻雪崩退化。

本篇按五段式结构复盘 Rudis 如何在守住**线性一致性**（每次读取都能按统一全局顺序看到最新完成的写入）的同时逐一攻克这四大难题：

1. **背景原理：** 为什么朴素 shared-nothing 在倾斜与跨核原子场景下会崩盘。
2. **核心架构：** 每核独立无锁 **Lua VM**（在数据库内部原子执行用户 `EVAL` 脚本的嵌入式 Lua 虚拟机）与沙箱加固、`ShardTxLock` 无护航 **VLL**（Very Lightweight Locking，按序获取分片/Key 锁的极轻量事务锁协议）、两层自动热点槽打散、每核强一致热 Key 阴影缓存，以及 Key 分条**顺序锁（seqlock**，读者在读写前后校验版本号、仅在并发写入递增版本时重试）+ 流水线 VLL `MULTI/EXEC`。
3. **瓶颈与优化：** 跨核原子 Lua 提速 **+7.00×**（`89.0K ops/s`）、混合 `MGET`/`MSET` 提速 **+7.40×**（`377K ops/s`）、流水线 `MULTI/EXEC` 冲上 **`1.19M tx/s`**（**4.61×** Dragonfly）。
4. **深度工程教训：** 发版前捕获 100% 可复现的流水线跨核 `MSET` **撕裂读**（读者看到只写了一半的多 Key 原子写入）Bug，以及并发 `EXEC` ACL 绕过与多线程 Cluster 快路径路由回归。
5. **基准实测：** 8 物理核正面对比 Valkey 8.1.9 与 Dragonfly v1.39，并给出坦诚的架构取舍。

---

## 1. 背景原理：Shared-Nothing 引擎的四大软肋

单线程 Redis/Valkey 天然具备跨 Key 原子性，代价是撞上单核 CPU 天花板；thread-per-core 释放了多核线性扩展，却引入四个结构性挑战：

- **多核事务的 2PL 锁护航：** 在 $N = 8$ 核、每脚本 2 把分片锁下，利特尔法则直接锁死吞吐上限 $\text{Throughput} \le N / (2 \times T_{\text{hold}})$。只要持着 `s0` 空等 `s1`，或每次加解锁触发 `eventfd` + `io_uring_enter` 唤醒，峰值吞吐就会断崖下跌。
- **Hash Tag 热点槽：** Cluster 模式下 `{hot}:user_1 .. {hot}:user_100000` 全落同一个 CRC16 槽（`6093`），把 CPU 密集型 Lua 全部压在 1 个核上。
- **单 Key 扇入瓶颈：** 即便开启流水线合并，100% 读 `hotkey:1` 仍有 7/8 的连接必须跨核访问。
- **全局版本号伪冲突：** 50K Key 上的 10-Key `MGET` 与 10-Key `MSET` 实际 Key 重叠率仅 **0.2%**，但单个全局写版本号计数器（`XSHARD_EPOCH`）会导致几乎每次 `MGET` 乐观校验失败并回退独占锁。

---

## 2. 核心架构：每核 Lua、无锁 VLL、抗倾斜体系与分条事务

### 每核独立无锁 Lua VM 与沙箱加固（`src/scripting.rs`）

| 设计维度 | Redis / Valkey | Dragonfly | Rudis（`src/scripting.rs`） |
| :--- | :--- | :--- | :--- |
| **Lua VM 归属** | 主线程 1 个全局 Lua 5.1 VM | 每核独立 VM；跨核脚本走全局协调屏障 | **每核 1 个私有 Lua 5.1 VM**（零全局 VM 锁） |
| **单核 `EVAL`** | 与所有其他命令串行排队 | 归属核本地执行 | **100% 归属核本地执行**，随物理核线性扩展 |
| **跨核 `EVAL`** | 单线程天然原子 | 跨核全局屏障 | **无护航 VLL**（`ShardTxLock` / `KeyTxLocksGuard`，**89.0K ops/s**） |
| **沙箱加固** | 基础移除 `os`/`io` | 基础沙箱 | 严格沙箱：剥离 `os`/`io`/`debug`/`dofile`/`loadfile`，强制指令与内存上限、隔离 panic |

当声明的 `KEYS[1..n]` 全落同一分片时（带 `{hash_tag}` 的 99% 场景），脚本直接操作本地 `LocalDb` 零跨核跳转。与 Redis 7+ 一致，Rudis 将 Lua 脚本的**确定性写入副作用**包装在单个 `MULTI ... EXEC` 块中复制给从节点，而非在从节点重跑脚本。

### 无锁 `ShardTxLock` 与无护航 2-Shard Try-Lock（`src/router.rs`）

```text
客户端所在核 c  ──(若 c ∈ {s0, s1}: 零跳转!)──► Coordinator（8 核均匀分布）
                                                      │
                     1. Try-lock s0（~5 ns AtomicBool）│  彻底省掉 mailbox 唤醒！
                     2. Try-lock s1（~5 ns AtomicBool）│  若 s1 忙：立即释放 s0，
                                                      │  异步等 s1 再试拿 s0（消除护航！）
                     3. 本地跑 Lua，远程 redis.call 走 ScriptExec（8,192 次自旋）
                     4. 释放 s1, s0（~5 ns AtomicBool，FIFO 直接交接所有权）
```

- **~5 ns 无竞争快路径（`ShardTxLock`，Rudis 的每分片事务锁）：** 无竞争时仅一次 `AtomicBool` 操作（零堆分配、零 `io_uring` 唤醒）；有竞争时通过无锁原子交接进入 cancel-safe FIFO 等待队列，释放时直接交接所有权。
- **无护航 2-Shard Try-Lock：** 拿到 `s0` 但 `s1` 忙时立即释放 `s0` 再等 `s1`；4 次重试后回退严格升序加锁（`s0 < s1 < ...`），数学上保证零死锁、零饥饿。
- **8 核均匀 Coordinator 放置：** 客户端连接核在脚本涉及集合内时本地协调，否则按 `(s0 + s_last) % len` 均匀分摊至全部核心。

### 两层自动 Hot-Slot 打散与核间再均衡

复用 `Router::slot_owners`（跨核同步的 16,384 项槽位路由表）、跨核 `MGET`/`MSET` 与无护航 VLL Lua，节点内零客户端改动、零拓扑变更治理热点槽：

```text
普通槽（99.9%）        : slot_owners[s] = shard_id        ──► 单核零开销快路径
Tier 2（吵闹邻居隔离）  : rebalance_slot_intra_node(s, id) ──► 原子搬槽到空闲核
Tier 1（单槽多核打散）  : slot_owners[s] = SUBSHARDED_SLOT ──► 绕开 {...} 整 Key 哈希打散至全部 8 核！
                                                              （同槽 Lua 走 VLL 保持原子；
                                                               不同槽依然严格返回 -CROSSSLOT）
```

- **零竞争采样：** 每核维护线程本地 `[u64; 16384]` 计数器，每 100 ms 上报热点槽。
- **Tier 1（自动 Hot-Slot Sub-Sharding）：** 单槽超 `50.0K ops/s` 且占本核 ≥50% 负载时，Shard 0 加 `ShardTxLock` 抽干该槽（完整保留 RDB 编码与毫秒 TTL），按完整原始 Key 哈希（忽略 `{...}`）打散至全部核心并原子标记为子分片状态（`SUBSHARDED_SLOT`）。
- **Tier 2（吵闹邻居核间均衡）：** 当 `max_shard >= 1.5 × avg_shard`（≥`10.0K ops/s`）时自动将最忙核的热槽迁至最闲核。由 `CONFIG GET/SET hot-slot-rebalance yes|no`（默认 `yes`）控制。

### 每核强一致 Hot-Key 阴影缓存（`src/hot_cache.rs`）

针对单个极热 Key（`hotkey:1`），Rudis 内建 64 桶强一致阴影缓存（`CONFIG GET/SET hot-key-cache yes|no`，默认 `yes`）：

- **冷负载零开销：** 全局原子开关（`HOT_KEY_CACHE_ANY`）默认为 `false`（冷路径仅 ~0.3 ns relaxed 读取）。
- **1/64 远程 `GET` 采样：** 采样命中 16 次（约 1,024 次远程读）后晋升，直接缓存预编码好的 RESP 批量字符串（`$N\r\n<val>\r\n`）。
- **零锁 L1 读 + 线性一致：** 各核从本地 64 槽线程本地 L1 数组读取并用对应桶的原子版本号校验。`SET` 原地更新缓存并递增版本号后才返回 `+OK`；`DEL`/`INCR`/`EXPIRE`/`FLUSH`/淘汰先递增版本号清桶。晋升前记录版本号防陈旧写覆盖，且带 TTL 的 Key 绝不晋升以彻底消除惰性过期竞态。

### Key 分条顺序锁与流水线 VLL 事务（`src/connection/tx.rs`）

- **Key 分条顺序锁（`KEY_STRIPES`）：** 最初 1,024 条，后扩展至 **65,536 条（512 KiB）**以彻底消除生日悖论哈希碰撞；每条高 16 位存活跃写计数、低 48 位存单调写版本号。互不相交的 `MGET`/`MSET` 跨全核 100% 无锁并行。
- **1,024 条 Key 级 VLL 锁（`KeyTxLocksGuard`）+ 流水线事务合并（`try_execute_tx_pipeline_squashed`）：** 配合每核缓存行对齐原子计数消除 8 核锁护航；对包含 `≥2` 个完整 `[MULTI, <GET/SET/INCRBY>, EXEC]` 的干净流水线，按升序一次性获取所有涉及 Key 条锁并将 `K` 个事务合并为 **1 次跨核 RTT** 下发（严格保持同核 FIFO 读己之写语义）。

---

## 3. 瓶颈与优化

1. **跨核原子 Lua（`12.7K` → `89.0K ops/s`，`+7.00×`）：** 对初版 Shard-0 协调器做 4 秒 `perf` 采样发现 8 核仅跑满 2.0 核且每次锁耗时 ~45 µs `eventfd` 唤醒。历经分布式 VLL（`46.2K`）→ 无锁 `ShardTxLock` + 均匀 Coordinator（`55.6K`）→ 无护航 2-Shard Try-Lock，最终达到 **`89.0K ops/s`**，领先 Dragonfly v1.39（`82.4K ops/s`）**+8.0%**；单核 Lua 保持 **`354K–378K ops/s`**（**2.19×–2.38×** Dragonfly）。
2. **80% `MGET` / 20% `MSET` 混合流水线（`50.9K` → `377K ops/s`，`+7.40×`）：** 此前流水线合并器（`src/connection/squash.rs`）对 83.2% 的混合 P=8 批次禁用了合并，叠加全局 `XSHARD_EPOCH` 伪冲突把 `MGET` 逼进 20 µs 休眠重试循环。引入 Key 分条顺序锁 + 混合流水线折叠后，p50 延迟从 `4.77 ms` 降至 **`0.50 ms`**，吞吐飙升至 **`377K ops/s`**（**1.73×** Valkey 8.1.9，**1.56×** Dragonfly v1.39）。
3. **流水线跨核 `MULTI/EXEC`（`1.19M tx/s`，`4.61×` Dragonfly）：** `perf` 显示流水线 `MULTI/EXEC` 有 **60% CPU 闲置在 `io_uring` 事件循环等待**逐事务跨核 RTT。实现流水线事务合并（`try_execute_tx_pipeline_squashed`）并修正并行执行守卫（`can_parallel`）仅在真正超出 `maxmemory` 时回退后，`32c, P=4` 达 **`696K tx/s`**（**3.22×** Dragonfly），`32c, P=16` 达 **`1.19M tx/s`**（**4.61×** Dragonfly）。

---

## 4. 深度工程教训

### 教训 1：发版门禁拦截 100% 可复现的流水线 `MSET` 撕裂读 Bug

晋升前全量跨核原子性 E2E 门禁抓出了一个单命令测试永远测不出的严重并发 Bug：

- **根因：** 单条 `MSET` 走 `router.mset_atomic()`（受 `XShardKeyWriteGuard`——Key 分条顺序锁的写守卫保护），但流水线里的 `[MSET, PING]` 命中了 `src/connection/squash.rs` 中的写入快路径却**漏加写守卫**，导致并发 `MGET` 出现 **40%–99% 撕裂读**（约 `6,000 / 13,000` 次读到写了一半的 `MSET`）。
- **修复：** 保留 1-RTT `MSET` 流水线折叠，同时持锁至远端分片批次全部刷出完成；补充与在途 `MGET` 快照的条锁重叠检查；将 `KEY_STRIPES` 扩至 **65,536 条**（512 KiB）消灭生日悖论伪冲突，并将无锁写者计数按核分片。
- **结果：** `MSET` 与 `EXEC` 撕裂读双双从 `~6,000 / 13,000` 归零至 **`0 / 13,000`（100% 通过）**，且零性能回退。

### 教训 2：每一条快路径都必须守住慢路径的安全与路由不变量

另外两次上线前拦截印证了同一条铁律：
- **并行 `EXEC` ACL 绕过（`src/connection/tx.rs`）：** 安全审计发现 `default` 用户配置自定义 ACL 时并行事务快路径（`can_parallel`）存在绕过风险，补加 `HAS_CUSTOM_ACL` 原子检查后在默认配置零开销下彻底封堵。
- **多线程 Cluster 快路径路由回归（`88a413d`）：** 编写 `scripts/benchmark_hot_slot.py` 跑基线时第一时间发现单端口多线程 Cluster 模式下 `GET`/`SET`/`INCREX` 与 `squash.rs` 误调了单机哈希路由而非集群感知的 `router.target_shard`，导致 7/8 连接读不到其他核写入的 Key。快路径绝不能绕开统一的路由与权限守卫。

---

## 5. 基准实测与取舍

以下基准均在 **32 物理核 Linux VM**（Server 绑 8 个独占物理核 `[8-15]`，Client 绑 `[0-7]`）上实测，历史对比 **Valkey 8.1.9**（`--io-threads 8`）与 **Dragonfly v1.39**（`--proactor_threads=8`）。下文中 `32c, P=16` 表示 32 个并发客户端连接、每批流水线深度 16。

### 流水线跨核 `MULTI/EXEC` 事务（每事务 2 个互不相交跨核 Key，8 物理核）

| 并发 / 流水线 | Dragonfly v1.39 (tx/s) | **Rudis 0.1.0 (tx/s)** | 相对 Dragonfly 提升 |
| :--- | ---: | ---: | ---: |
| `1c, P=1` | 4.90K | **9.20K** | **1.88×** |
| `8c, P=1` | 50.0K | **124K** | **2.48×** |
| `32c, P=4` | 216K | **696K** | **3.22×** |
| `32c, P=16` | 258K | **1.19M** | **4.61×** |

### 跨核原子 Lua 演进（P=8，2-Key `DECR+INCR`，87.5% 跨核，8 物理核）

| 阶段 / 引擎 | 吞吐 (ops/s) | 相对基线提升 |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask 协调器 | 12.7K | 1.00× |
| Rudis — 分布式 VLL（mailbox 锁） | 46.2K | 3.63× |
| Rudis — 无锁 `ShardTxLock` + 均匀 Coordinator | 55.6K | 4.37× |
| **Rudis — 无护航 2-Shard Try-Lock（最终版）** | **89.0K** | **7.00×** |
| Dragonfly v1.39（8 核） | 82.4K | — |
| Valkey 8.1.9（单核执行引擎） | 280K | — |

> 最终版 Rudis 在任意 2-Key 跨核 Lua 上领先 8 核 Dragonfly v1.39 **+8.0%**。

### 热点槽、单热 Key 与 80/20 混合 `MGET`/`MSET` 总览（8 物理核）

下表中 `HOT-GET` 读取集中在单个 `{hot}` 槽的 Key；`NOISY-NEIGHBOR` 衡量与该热槽同核的无关槽位尾延迟；`HOT-LUA-1K` / `HOT-LUA-2K` 分别在热槽上执行单 Key / 双 Key 原子 Lua 脚本。

#### 吞吐 (ops/s)

| 压测模式 | Rudis 基线 (ops/s) | **Rudis 0.1.0 (ops/s)** | Valkey 8.1.9 (ops/s) | Dragonfly v1.39 (ops/s) | 相对 Dragonfly 提升 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 热点槽 `GET`（`HOT-GET`，P16） | 4.10M | **3.87M** | 1.03M | 1.30M | **2.97×** |
| 热点槽单 Key Lua（`HOT-LUA-1K`，P8） | 77.1K | **371K** | 327K | 223K | **1.67×** |
| 热点槽双 Key Lua（`HOT-LUA-2K`，P8） | 64.4K | **86.5K** | 244K | 164K | 0.53× |
| 单热 Key `100% GET`（P16） | 3.29M | **4.17M** | 1.06M | 911K | **4.58×** |
| 单热 Key `95:5 GET:SET`（P16） | 3.34M | **4.01M** | 1.04M | 903K | **4.44×** |
| 混合 80/20 `MGET`/`MSET`（P8） | 50.9K | **377K** | 218K | 241K | **1.56×** |

#### 延迟 (ms)

| 压测模式（指标） | Rudis 基线 (ms) | **Rudis 0.1.0 (ms)** | Valkey 8.1.9 (ms) | Dragonfly v1.39 (ms) | 相对 Dragonfly 改善 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 热点槽 `GET`（P99，P16） | 0.49 | **0.54** | 1.71 | 4.80 | **8.9×** |
| 吵闹邻居槽（P99，P1） | 0.37 | **0.22** | 0.95 | 3.12 | **14.2×** |
| 单热 Key `100% GET`（P99，P16） | 1.74 | **0.46** | 1.59 | 5.02 | **11×** |
| 单热 Key `95:5 GET:SET`（P99，P16） | 1.71 | **0.55** | 1.63 | 5.12 | **9.3×** |
| 混合 80/20 `MGET`/`MSET`（P50，P8） | 4.77 | **0.50** | 1.14 | 0.97 | **1.94×** |

- **相对 Rudis 基线自身提升：** `HOT-LUA-1K` 提升 **+4.82×**（领先 Valkey **+13.5%**），`HOT-LUA-2K` 提升 **+34.3%**（跨 8 核严格原子），`NOISY-NEIGHBOR` P99 降低 **−40.5%**（优于 Valkey **4.3×**），混合 80/20 `MGET`/`MSET` 提升 **+7.40×**（领先 Valkey **1.73×**）。

### 坦诚取舍

- **任意 2-Key 跨核 Lua 仍由单线程 Valkey 领跑**（`280K ops/s` vs. Rudis `89.0K ops/s`、Dragonfly `82.4K ops/s`），因为单线程无需任何核间加锁或远程执行协调；生产中尽可能用 `{hash_tag}` 将同一 Lua 脚本的 Key 共置同核，即可释放 Rudis `354K–378K ops/s` 单核快路径。
- **热 Key 阴影缓存不缓存带 TTL 的 Key**，以彻底避免读到已过期的惰性清理 Key。

### 自行复现

```bash
cargo build --release
# 热点槽、单热 Key、跨核 Lua 与混合 MGET/MSET 压测套件
python3 scripts/benchmark_hot_slot.py
# 跨核 MSET 与 MULTI/EXEC 撕裂读 E2E 回归验证
cargo test --release --test e2e_transactions -- test_cross_shard_mget_sees_mset_and_exec_whole_e2e
```

---

*上一篇：[第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容](05-cluster-ha-and-live-autoscaling.md) | 下一篇：[第 7 篇：NVMe 分层存储与 AI KV-Cache 引擎](07-nvme-tiering-and-ai-kv-cache.md) | [系列目录](README.md)*
