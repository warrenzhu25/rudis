> **语言：** [English](../06-taming-skew-transactions-and-lua-sandbox.md) | **中文**

# 第 6 篇：驯服数据倾斜、1.19M tx/s 分片事务与每核无锁 Lua 沙箱

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

在均匀随机 Key 分布下，任何 thread-per-core 数据库都能轻松跑出漂亮的线性扩展曲线。但真实生产流量从来不是均匀的，它总会在四个经典场景下击穿朴素的 shared-nothing 架构：

1. **Hot Slot 热点槽（`{tenant_a}:*`）：** 单个 hash tag 把 100K 个 Key 全部打进同一个 Cluster 槽，1 个核 CPU 100% 而另外 7 个核围观，同时把同核上所有“吵闹邻居”槽的 p99 尾延迟拖爆。
2. **Single Hot Key 单极热 Key（`config:global`）：** 单个字符串 Key 吃掉 50%+ 的 `GET` 流量，7/8 的连接每次读都要跨核发 mailbox。
3. **跨分片原子 Lua 与 `MULTI/EXEC`：** Key 分布在不同核心上，脚本与事务既要严格原子性，又不能在逆序并发下死锁或形成 2PL 锁护航。
4. **80% `MGET` / 20% `MSET` 混合流水线：** 全局乐观版本号在纯读或纯写下表现优异，一旦读写并发立刻雪崩退化。

本篇按五段式结构复盘 Rudis 如何在守住线性一致性的同时逐一攻克这四大难题：

1. **背景原理：** 为什么朴素 shared-nothing 在倾斜与跨核原子场景下会崩盘。
2. **核心架构：** 每核独立无锁 Lua VM 与沙箱加固、`ShardTxLock` 无护航 VLL、两层自动热点槽打散、每核强一致热 Key 阴影缓存，以及 Key 分条顺序锁 + 流水线 VLL `MULTI/EXEC`。
3. **瓶颈与优化：** 跨核原子 Lua 提速 **+7.00×**（`89.0K ops/s`）、混合 `MGET`/`MSET` 提速 **+7.40×**（`377K ops/s`）、流水线 `MULTI/EXEC` 冲上 **`1.19M tx/s`**（**4.61×** Dragonfly）。
4. **深度工程教训：** 发版前捕获 100% 可复现的流水线跨核 `MSET` 撕裂读 Bug，以及并发 `EXEC` ACL 绕过与多线程 Cluster 快路径路由回归。
5. **基准实测：** 8 物理核正面对比 Valkey 8.1.9 与 Dragonfly v1.39，并给出坦诚的架构取舍。

---

## 1. 背景原理：Shared-Nothing 引擎的四大软肋

单线程 Redis/Valkey 天然具备跨 Key 原子性，代价是撞上单核 CPU 天花板；thread-per-core 释放了多核线性扩展，却引入四个结构性挑战：

- **多核事务的 2PL 锁护航：** 在 $N = 8$ 核、每脚本 2 把分片锁下，利特尔法则直接锁死吞吐上限 $\text{Throughput} \le N / (2 \times T_{\text{hold}})$。只要持着 `s0` 空等 `s1`，或每次加解锁触发 `eventfd` + `io_uring_enter` 唤醒，峰值吞吐就会断崖下跌。
- **Hash Tag 热点槽：** Cluster 模式下 `{hot}:user_1 .. {hot}:user_100000` 全落同一个 CRC16 槽（`6093`），把 CPU 密集型 Lua 全部压在 1 个核上。
- **单 Key 扇入瓶颈：** 即便开启流水线合并，100% 读 `hotkey:1` 仍有 7/8 的连接必须跨核访问。
- **全局版本号伪冲突：** 50K Key 上的 10-Key `MGET` 与 10-Key `MSET` 实际 Key 重叠率仅 **0.2%**，但全局 `XSHARD_EPOCH` 会导致几乎每次 `MGET` 乐观校验失败并回退独占锁。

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

- **~5 ns 无竞争快路径（`ShardTxLock`）：** 无竞争时仅一次 `AtomicBool` 操作（零堆分配、零 `io_uring` 唤醒）；有竞争时通过 Dekker `SeqCst` 协议进入 cancel-safe FIFO 队列，释放时直接交接所有权。
- **无护航 2-Shard Try-Lock：** 拿到 `s0` 但 `s1` 忙时立即释放 `s0` 再等 `s1`；4 次重试后回退严格升序加锁（`s0 < s1 < ...`），数学上保证零死锁、零饥饿。
- **8 核均匀 Coordinator 放置：** 客户端连接核在脚本涉及集合内时本地协调，否则按 `(s0 + s_last) % len` 均匀分摊至全部核心。

### 两层自动 Hot-Slot 打散与核间再均衡

复用 `Router::slot_owners`（`16,384` 项 + `sync_slot_tables()` 屏障）、跨核 `MGET`/`MSET` 与无护航 VLL Lua，节点内零客户端改动、零拓扑变更治理热点槽：

```text
普通槽（99.9%）        : slot_owners[s] = shard_id        ──► 单核零开销快路径
Tier 2（吵闹邻居隔离）  : rebalance_slot_intra_node(s, id) ──► 原子搬槽到空闲核
Tier 1（单槽多核打散）  : slot_owners[s] = SUBSHARDED_SLOT ──► 绕开 {...} 整 Key 哈希打散至全部 8 核！
                                                              （同槽 Lua 走 VLL 保持原子；
                                                               不同槽依然严格返回 -CROSSSLOT）
```

- **零竞争采样：** 每核维护线程本地 `[u64; 16384]` 计数器，每 100 ms 上报热点槽。
- **Tier 1（自动 Hot-Slot Sub-Sharding）：** 单槽超 `50.0K ops/s` 且占本核 ≥50% 负载时，Shard 0 加 `ShardTxLock` 抽干该槽（完整保留 RDB 编码与毫秒 TTL），按 `subshard_for_key`（完整原始 Key 哈希，忽略 `{...}`）打散至全部核心并原子切换 `slot_owners[slot] = SUBSHARDED_SLOT`。
- **Tier 2（吵闹邻居核间均衡）：** 当 `max_shard >= 1.5 × avg_shard`（≥`10.0K ops/s`）时自动将最忙核的热槽迁至最闲核。由 `CONFIG GET/SET hot-slot-rebalance yes|no`（默认 `yes`）控制。

### 每核强一致 Hot-Key 阴影缓存（`src/hot_cache.rs`）

针对单个极热 Key（`hotkey:1`），Rudis 内建 64 桶强一致阴影缓存（`CONFIG GET/SET hot-key-cache yes|no`，默认 `yes`）：

- **冷负载零开销：** 全局 `HOT_KEY_CACHE_ANY: AtomicBool` 默认为 `false`（冷路径仅 ~0.3 ns relaxed 读取）。
- **1/64 远程 `GET` 采样：** 采样命中 16 次（约 1,024 次远程读）后晋升，直接缓存预编码好的 `CompactResp::RawBytes`（`$N\r\n<val>\r\n`）。
- **零锁 L1 读 + 线性一致：** 各核从本地 64 槽 TLS L1 数组读取并用 `BUCKETS[idx].epoch.load(Acquire)` 校验。`SET` 原地更新缓存并 `Release` 递增 `epoch` 后才返回 `+OK`；`DEL`/`INCR`/`EXPIRE`/`FLUSH`/淘汰先递增 `epoch` 清桶。晋升前记录 `before_epoch` 防陈旧写覆盖，且带 TTL 的 Key 绝不晋升以彻底消除惰性过期竞态。

### Key 分条顺序锁与流水线 VLL 事务（`src/connection/tx.rs`）

- **Key 分条顺序锁（`KEY_STRIPES`）：** 最初 1,024 条，后扩展至 **65,536 条（`u16` 索引，512 KiB）**以彻底消除生日悖论伪冲突；每条高 16 位存活跃写计数、低 48 位存单调写版本号。互不相交的 `MGET`/`MSET` 跨全核 100% 无锁并行。
- **1,024 条 Key 级 VLL 锁（`KeyTxLocksGuard`）+ `try_execute_tx_pipeline_squashed()`：** 配合每核缓存行对齐 Dekker 计数（`KEY_TX_ACTIVE[64]` ↔ `SHARD_TX_ACTIVE`）消除 8 核锁护航；对包含 `≥2` 个完整 `[MULTI, <GET/SET/INCRBY>, EXEC]` 的干净流水线，按升序一次性获取所有涉及 Key 条锁并将 `K` 个事务合并为 **1 次跨核 RTT** 下发（严格保持同核 FIFO 读己之写语义）。

---

## 3. 瓶颈与优化

1. **跨核原子 Lua（`12.7K` → `89.0K ops/s`，`+7.00×`）：** 对初版 Shard-0 协调器做 4 秒 `perf` 采样发现 8 核仅跑满 2.0 核且每次锁耗时 ~45 µs `eventfd` 唤醒。历经分布式 VLL（`46.2K`）→ 无锁 `ShardTxLock` + 均匀 Coordinator（`55.6K`）→ 无护航 2-Shard Try-Lock，最终达到 **`89.0K ops/s`**，领先 Dragonfly v1.39（`82.4K ops/s`）**+8.0%**；单核 Lua 保持 **`354K–378K ops/s`**（**2.19×–2.38×** Dragonfly）。
2. **80% `MGET` / 20% `MSET` 混合流水线（`50.9K` → `377K ops/s`，`+7.40×`）：** 此前 `squash.rs` 对 83.2% 的混合 P=8 批次禁用了合并，叠加全局 `XSHARD_EPOCH` 伪冲突把 `MGET` 逼进 20 µs 休眠重试循环。引入 Key 分条顺序锁 + 混合流水线折叠后，p50 延迟从 `4.77 ms` 降至 **`0.50 ms`**，吞吐飙升至 **`377K ops/s`**（**1.73×** Valkey 8.1.9，**1.56×** Dragonfly v1.39）。
3. **流水线跨核 `MULTI/EXEC`（`1.19M tx/s`，`4.61×` Dragonfly）：** `perf` 显示流水线 `MULTI/EXEC` 有 **60% CPU 闲置在 `IoUringDriver::inner_park`** 等待逐事务跨核 RTT。实现 `try_execute_tx_pipeline_squashed()` 并修正 `can_parallel` 仅在真正 `router.over_maxmemory()` 时回退后，`32c, P=4` 达 **`696K tx/s`**（**3.22×** Dragonfly），`32c, P=16` 达 **`1.19M tx/s`**（**4.61×** Dragonfly）。

---

## 4. 深度工程教训

### 教训 1：发版门禁拦截 100% 可复现的流水线 `MSET` 撕裂读 Bug

晋升前全量 E2E 原子性门禁（`test_cross_shard_mget_sees_mset_and_exec_whole_e2e`）抓出了一个单命令测试永远测不出的严重并发 Bug：

- **根因：** 单条 `MSET` 走 `router.mset_atomic()`（受 `XShardKeyWriteGuard` 保护），但流水线里的 `[MSET, PING]` 命中了 `src/connection/squash.rs` 中的 `write_fast_path && Command::Mset` 却**漏加 `XShardKeyWriteGuard`**，导致并发 `MGET` 出现 **40%–99% 撕裂读**（约 `6,000 / 13,000` 次读到写了一半的 `MSET`）。
- **修复：** 保留 1-RTT `MSET` 流水线折叠，同时以 `folded_mset_guards: SmallVec<[XShardKeyWriteGuard; 4]>` 持锁直至 `flush_remote_batches_for` 完成；补充与 `pending_mget_snaps` 的条锁重叠检查；将 `KEY_STRIPES` 扩至 **65,536 条**（512 KiB）消灭生日悖论伪冲突，并将 `XSHARD_LOCKFREE_WRITERS` 按核分片。
- **结果：** `MSET` 与 `EXEC` 撕裂读双双从 `~6,000 / 13,000` 归零至 **`0 / 13,000`（100% 通过）**，且零性能回退。

### 教训 2：每一条快路径都必须守住慢路径的安全与路由不变量

另外两次上线前拦截印证了同一条铁律：
- **并行 `EXEC` ACL 绕过（`src/connection/tx.rs`）：** 安全审计发现 `default` 用户配置自定义 ACL 时 `can_parallel` 存在绕过风险，补加 `&& !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)` 在默认配置零开销下彻底封堵。
- **多线程 Cluster 快路径路由回归（`88a413d`）：** 编写 `scripts/benchmark_hot_slot.py` 跑基线时第一时间发现单端口多线程 Cluster 模式下 `GET`/`SET`/`INCREX` 与 `squash.rs` 误调了单机 `target_shard` 而非 `router.target_shard`，导致 7/8 连接读不到其他核写入的 Key。快路径绝不能绕开统一的路由与权限守卫。

---

## 5. 基准实测与取舍

以下基准均在 **32 物理核 Linux VM**（Server 绑 8 个独占物理核 `[8-15]`，Client 绑 `[0-7]`）上实测，历史对比 **Valkey 8.1.9**（`--io-threads 8`）与 **Dragonfly v1.39**（`--proactor_threads=8`）。

### 流水线跨核 `MULTI/EXEC` 事务（每事务 2 个互不相交跨核 Key，8 物理核）

| 并发 / 流水线 | Dragonfly v1.39（8 核） | **Rudis 0.1.0（8 核）** | 相对 Dragonfly 提速 |
| :--- | ---: | ---: | :---: |
| **`1c, P=1`** | 4.90K tx/s | **9.20K tx/s** | **1.88×** |
| **`8c, P=1`** | 50.0K tx/s | **124K tx/s** | **2.48×** |
| **`32c, P=4`** | 216K tx/s | **696K tx/s** | **3.22×** |
| **`32c, P=16`** | 258K tx/s | **1.19M tx/s** | **4.61×** |

### 跨核原子 Lua 演进（P=8，2-Key `DECR+INCR`，87.5% 跨核，8 物理核）

| 阶段 / 引擎 | 吞吐量 | 相对基线提升 |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask 协调器 | 12.7K ops/s | 1.00× |
| Rudis — 分布式 VLL（mailbox `ScriptLock`） | 46.2K ops/s | +3.63× |
| Rudis — 无锁 `ShardTxLock` + 均匀 Coordinator | 55.6K ops/s | +4.37× |
| **Rudis — 无护航 2-Shard Try-Lock（最终版）** | **89.0K ops/s** | **+7.00×（领先 Dragonfly +8.0%）** |
| Dragonfly v1.39（8 核） | 82.4K ops/s | — |
| Valkey 8.1.9（单核执行引擎） | 280K ops/s | — |

### 热点槽、单热 Key 与 80/20 混合 `MGET`/`MSET` 总览（8 物理核）

| 压测模式 | Rudis 基线 | **Rudis 0.1.0 最终版** | Valkey 8.1.9 | Dragonfly v1.39 | Rudis 优势 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`HOT-GET`**（`{hot}` 槽，P16） | 4.10M ops/s (0.49 ms) | **3.87M ops/s (0.54 ms)** | 1.03M ops/s (1.71 ms) | 1.30M ops/s (4.80 ms) | **2.97×** Dragonfly（p99 低 **8.9×**） |
| **`NOISY-NEIGHBOR` p99**（P1） | 0.37 ms | **0.22 ms (−40.5%)** | 0.95 ms | 3.12 ms | **4.3×** 优于 Valkey、**14.2×** 优于 Dragonfly |
| **`HOT-LUA-1K`**（P8，单 Key） | 77.1K ops/s | **371K ops/s (+4.82×)** | 327K ops/s | 223K ops/s | 领先 Valkey **+13.5%**、Dragonfly **1.67×** |
| **`HOT-LUA-2K`**（P8，双 Key 原子） | 64.4K ops/s | **86.5K ops/s (+34.3%)** | 244K ops/s | 164K ops/s | 跨 8 核严格原子 |
| **单热 Key（`100% GET`，P16）** | 3.29M ops/s (1.74 ms) | **4.17M ops/s (0.46 ms)** | 1.06M ops/s (1.59 ms) | 911K ops/s (5.02 ms) | **4.58×** Dragonfly（p99 低 **11×**） |
| **单热 Key（`95:5 GET:SET`）** | 3.34M ops/s (1.71 ms) | **4.01M ops/s (0.55 ms)** | 1.04M ops/s (1.63 ms) | 903K ops/s (5.12 ms) | **4.44×** Dragonfly（p99 低 **9.3×**） |
| **混合 80/20 `MGET`/`MSET`**（P8） | 50.9K ops/s (p50 4.77 ms) | **377K ops/s (p50 0.50 ms)** | 218K ops/s (1.14 ms) | 241K ops/s (0.97 ms) | **+7.40×** 基线；**1.56×** Dragonfly |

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
