> **语言：** [English](../09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md) | **中文**
>
> **系列导航：** [← 第 8 篇：用 Linux `perf` 全量体检与压榨子系统](08-profiling-and-optimizing-subsystems.md) | [目录](README.md)

# 第 9 篇：驯服数据倾斜 — Hot Slot、Single Hot Key、跨核原子 Lua 与混合 `MGET`/`MSET`

在均匀随机 Key 分布下，任何 Thread-per-Core 数据库都能轻松跑出漂亮的线性扩展曲线。但真实生产流量从来不是均匀的，它往往在四个经典场景下暴露出共享无状态架构的软肋：

1. **Hot Slot（热点槽 `{tenant_a}:*`）**：业务用 hash tag 把 10 万个 Key 全打进同一个 Cluster Slot，1 个核 CPU 100%，另外 7 个核围观，同时把同核上几百个普通邻居槽的 p99 尾延迟拖爆。
2. **Single Hot Key（单 Key 极热读 `config:global`）**：单个 Key 吃掉 50%+ 的 `GET` 流量，即使独占 1 个核，7/8 的连接依然每次都要跨核发 mailbox。
3. **跨分片原子 Lua（`DECR KEYS[1]; INCR KEYS[2]`）**：两个 Key 分布在不同核上，既要严格原子性，又要在逆序并发下零死锁。
4. **80% `MGET` / 20% `MSET` 混合流水线**：纯 `MGET` 或纯 `MSET` 都能跑飞，但读写一混合，全局乐观版本号立刻引发雪崩式锁退化。

本文复盘我们在 8 物理核（Linux 虚拟机，Server 绑核 `8-15`，Client 绑核 `0-7`）上逐一攻克这四大难题的剖析过程与同机实测结果（正面对比 **Valkey 8.1.9** 与 **Dragonfly v1.39.0**）。

---

## 一、跨分片原子 Lua：12.7K/s → 89K/s（+7.00×，对比 Dragonfly）

### 瓶颈：Shard-0 单协调器 + 2PL 锁护航效应

初版单机跨分片原子 Lua 将所有跨核脚本路由到 Shard 0，并通过 `io_uring` mailbox 给远程核加锁。即便给 Shard 0 加上了每核 bitmask 并行调度，2-key 原子转账（`DECR KEYS[1]; INCR KEYS[2]`，32 客户端 P=8，87.5% 跨核）依然只有 **12,714 ops/s**，远低于 Dragonfly 的 **82,404 ops/s**。

用 `perf` 采样 4 秒后，两个根因一目了然：
1. **8 核仅跑满 2.0 核**：Shard 0 串行协调，且每次 `ScriptLock`/`ScriptUnlock` 都要支付两次 `eventfd` + `io_uring_enter` 跨线程唤醒（约 45 µs）。
2. **2PL 锁护航（Hold-While-Waiting Convoy）**：8 核 2 锁并发下，系统理论吞吐上限由利特尔法则直接锁死：
   $$\text{Throughput} \le \frac{N}{2 \times T_{\text{hold}}}$$
   只要事务拿到 `s0` 锁后持锁空等繁忙的 `s1`，就会形成级联阻塞链，把大量本可并行的互不冲突脚本挡在门外。

### 优化：无锁快路径 `ShardTxLock` + 无护航 2-Shard Try-Lock

我们在 [`src/router.rs`](../../../src/router.rs) 与 [`src/connection/command/scripting.rs`](../../../src/connection/command/scripting.rs) 中彻底重构了锁层：

```text
客户端所在核 c  ──(若 c ∈ {s0, s1}: 零跳转!)──► Coordinator（8 核均匀分布）
                                                      │
                     1. Try-lock s0（~5 ns AtomicBool）│  彻底省掉 ScriptLock/Unlock mailbox！
                     2. Try-lock s1（~5 ns AtomicBool）│  若 s1 忙：立即释放 s0，
                                                      │  异步等 s1 再试拿 s0（消除护航！）
                     3. 本地跑 Lua，远程 redis.call 走 ScriptExec（8192 次自旋防 futex 睡眠）
                     4. 释放 s1, s0（~5 ns AtomicBool，FIFO 直接交接所有权）
```

- **`ShardTxLock`**：无竞争加锁/解锁退化为单次 `AtomicBool` 操作（~5 ns，零堆分配、零 `io_uring` 唤醒）；有竞争时用 Dekker `SeqCst` 协议进入 cancel-safe FIFO 队列，释放时直接交接所有权（零惊群）。
- **2-Shard 无护航 Try-Lock**：拿不到第二把锁立即释放第一把锁再等待，彻底消灭持锁空等链；4 次重试后回退严格升序加锁（`s0 < s1 < ...`），数学上保证零死锁、零饥饿。
- **8 核均匀 Coordinator 分布**：客户端连接核在脚本涉及集合内时直接本地执行（零 `RunScript` 跳转），否则均匀哈希到涉及分片。

### 实测演进（8 核，P=8，2-Key `DECR+INCR`，87.5% 跨核）

| 阶段 / 引擎 | 吞吐量 | 相对基线提升 |
| :--- | ---: | ---: |
| Rudis — Shard-0 bitmask 协调器 | 12,714 /s | 1.00× |
| Rudis — 分布式 VLL（mailbox `ScriptLock`） | 46,208 /s | +3.63× |
| Rudis — 无锁 `ShardTxLock` + 均匀 Coordinator | 55,614 /s | +4.37× |
| **Rudis — 无护航 2-Shard Try-Lock（最终版）** | **88,973 /s** | **+7.00×（领先 Dragonfly +8.0%）** |
| Dragonfly v1.39.0（8 核） | 82,404 /s | — |
| Valkey 8.1.9（单核执行引擎） | 279,555 /s | — |

单分片 Lua 性能丝毫未损，继续保持 **354K–378K ops/s**（**2.19×–2.38× Dragonfly**）。

---

## 二、Hot Slot 热点槽：两层自动打散与核间再均衡

Cluster 模式下，`{hot}:user_1` .. `{hot}:user_100000` 全落同一个 CRC16 槽（`6093`）。传统按槽绑核架构只能让这 10 万个 Key 挤在 1 个核上。

### 先跑基线，顺手抓出真实 Bug

动手优化前，我们先写了 3 方热点槽压测脚本 [`scripts/benchmark_hot_slot.py`](../../../scripts/benchmark_hot_slot.py)，结果第一时间抓出一个真实的 Cluster 多线程路由 Bug（`88a413d`）：单端口多线程 Cluster 模式下，`GET`/`SET`/`INCREX` 与 `squash.rs` 流水线快路径误走了单机 `target_shard` 而非 `router.target_shard`，导致 7/8 连接读不到其他核写入的 Key。先修 Bug 再测基线，保证每一组数据 100% 可信。

### 两层全自动治理架构（零客户端改动、零拓扑变更）

复用 Rudis 现成的 `Router::slot_owners`（16,384 槽动态归属表 + `sync_slot_tables()` 全核屏障）、跨核 `MGET`/`MSET` 以及刚造好的 89K/s 跨核原子 VLL Lua，我们在节点内实现两层自动治理：

```text
普通槽（99.9%）        : slot_owners[s] = shard_id        ──► 单核零开销快路径
Tier 2（吵闹邻居隔离）  : rebalance_slot_intra_node(s, id) ──► 原子搬槽到空闲核
Tier 1（单槽多核打散）  : slot_owners[s] = SUBSHARDED_SLOT ──► 绕开 {...} 整 Key 哈希打散至全部 8 核！
                                                              （同槽 Lua 走 VLL 保持原子；
                                                               不同槽依然严格返回 -CROSSSLOT）
```

- **零竞争采样**：各核用线程本地 `[u64; 16384]` 数组计数，每 100 ms 汇总到 Shard 0。
- **Tier 1（自动 Hot-Slot Sub-Sharding）**：单槽超 50K ops/s 且占所属核 ≥50% 负载时，Shard 0 自动加 `ShardTxLock` 抽干该槽数据（完整保留 RDB 编码与毫秒级 TTL），按 `subshard_for_key`（完整原始 Key 哈希）打散到 8 个核并原子切换路由表。
- **Tier 2（自动核间均衡）**：当 `max_shard >= 1.5 × avg_shard`（≥10K ops/s）时，自动将最忙核上的热点/邻居槽搬至最空闲核。
- **运维控制**：`CONFIG GET/SET hot-slot-rebalance yes|no`（默认 `yes`）及 `DEBUG REBALANCE-SLOT <slot> <shard_id|SUBSHARD>`。

### 前后 A/B 实测（8 物理核，100% `{hot}` 单槽 `6093`）

| 压测项 | Rudis 基线 (`rebalance=no`) | **Rudis 自动打散 (`rebalance=yes`)** | Valkey 8.1.9 | Dragonfly v1.39 | Rudis 优势 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`HOT-GET`**（P16, 8 线程） | 4,096,676 /s (p99 0.49 ms) | **3,866,922 /s (p99 0.54 ms)** | 1,028,809 /s (p99 1.71 ms) | 1,303,042 /s (p99 4.80 ms) | **2.97× Dragonfly（p99 低 8.9×）、3.76× Valkey** |
| **`HOT-MIX`**（1:10 SET:GET） | 3,640,534 /s | **3,721,503 /s** | 988,367 /s | 1,157,773 /s | **3.21× Dragonfly、3.77× Valkey** |
| **`NOISY-NEIGHBOR` p99** | 0.37 ms | **0.22 ms (−40.5%)** | 0.95 ms | 3.12 ms | **4.3× 优于 Valkey、14.2× 优于 Dragonfly** |
| **`HOT-LUA-1K`**（P8, 单 Key） | 77,118 /s | **371,384 /s (+4.82×)** | 327,114 /s | 223,051 /s | **+4.82× 基线；对比 Valkey (+13.5%) 与 Dragonfly (1.67×)** |
| **`HOT-LUA-2K`**（P8, 双 Key 原子） | 64,383 /s | **86,492 /s (+34.3%)** | 244,160 /s | 163,702 /s | **+34.3% 基线**，跨 8 核严格原子 |

---

## 三、Single Hot Key：Per-Shard 强一致只读阴影缓存（4.17M/s，p99 降 73.9%）

Sub-Sharding 解决了“单槽多 Key”的倾斜，但如果**单个 Key（`hotkey:1`）**扛住 100% 的 `GET`，7/8 的连接依然需要跨核发 mailbox 到唯一 owner 核（基线 3.29M/s，p99 1.74 ms）。

我们在 [`src/hot_cache.rs`](../../../src/hot_cache.rs) 实现了 **Per-Shard Coherent Shadow Cache**（`CONFIG GET/SET hot-key-cache yes|no`，默认 `yes`）：

- **冷路径零开销**：全局门控 `HOT_KEY_CACHE_ANY` 默认 `false`，无热 Key 时读写路径仅多 1 次 relaxed `AtomicBool` 读（~0.3 ns）。
- **无锁无原子 RMW 读**：1/64 采样远程 `GET`，命中 16 次后将预编码的 `CompactResp::RawBytes` 晋升到 64 槽共享桶；每个核在自己的 TLS L1 数组中校验 `BUCKETS[idx].epoch.load(Acquire)` 直接零拷贝返回。
- **100% 线性一致性**：
  - `SET` 原地更新缓存并递增 `epoch`（`Release`）后才返回 `+OK`，确保 `95:5 GET:SET` 混合场景下依然全 8 核命中缓存；
  - `DEL`/`INCR`/`APPEND`/`SETRANGE`/`EXPIRE`/`FLUSH`/驱逐同步失效；
  - `begin_promote`/`finish_promote` 校验 `before_epoch` 防止并发写期间脏晋升；带 TTL 的 Key 自动跳过缓存防惰性过期脏读；
  - **写多自适应退避**：如果某个已缓存的热 Key 在 1 秒内收到 ≥ 16 次写入（说明它转成了写热点），自动将其从阴影缓存驱逐并进入 5 秒冷却期，避免写放大、写锁争抢和跨核 L1 抖动（读热路径 0 额外开销）。

### 前后 A/B 实测（单热 Key `hotkey:1`，64 B，P=16，8 核）

| 场景 | Rudis 基线 (`cache=no`) | **Rudis 阴影缓存 (`cache=yes`)** | Valkey 8.1.9 | Dragonfly v1.39 | Rudis 优势 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`100% GET`** | 3,286,130 /s (p99 1.74 ms) | **4,172,454 /s (p99 0.455 ms)** | 1,062,795 /s (p99 1.59 ms) | 910,540 /s (p99 5.02 ms) | **+27.0% QPS、p99 −73.9%；4.58× Dragonfly（p99 低 11×）** |
| **`95:5 GET:SET`** | 3,338,720 /s (p99 1.71 ms) | **4,005,690 /s (p99 0.551 ms)** | 1,039,955 /s (p99 1.63 ms) | 902,546 /s (p99 5.12 ms) | **+20.0% QPS、p99 −67.8%；4.44× Dragonfly（p99 低 9.3×）** |

---

## 四、80% `MGET` / 20% `MSET` 混合压测：键级条纹 Seqlock（51K/s → 377K/s，+7.40×）

复盘多 Key 基准时我们发现一个盲区：以前只测了纯 100% `MGET` 和纯 100% `MSET`，一旦跑 **80% `MGET` + 20% `MSET`（10-key 跨分片，P=8）**，Rudis 暴跌至 **50,894 ops/s**（Valkey 217.9K/s，Dragonfly 241.5K/s）。

原因很直接：
1. `squash.rs` 遇到混合 `MGET`+`MSET` 批次（P=8 下占比 83.2%）直接 `can_squash = false` 退化为逐条执行；
2. 每次 `MSET` 都递增全局 `XSHARD_WRITERS` / `XSHARD_EPOCH`，导致 99.8% 键集完全不相交的并发 `MGET` 全部误判冲突，退化进 `XShardLockedRead`（每次循环 `sleep(20µs)` + 抢 8 核排他大锁）！

### 优化：1,024 键级条纹 Seqlock + 混合流水线压平

在 [`src/router.rs`](../../../src/router.rs) 与 [`src/connection/squash.rs`](../../../src/connection/squash.rs) 中：
- **1,024 槽 `KEY_STRIPES`（8 KiB 常驻 L1/L2）**：高 16 位存活跃写者计数，低 48 位存单调写版本号。`XShardKeyWriteGuard` 只递增自身 Key 对应条纹（若检测到写-写撞条纹则回退 VLL 锁，连并发重叠 `MSET` 也保证严格可串行化）；`XShardKeyReadSnap` 只校验自身 Key 条纹 + 全局 `EXEC` 版本号，不相交的 `MGET` 与 `MSET` **全 8 核 100% 无锁并行**。
- **混合流水线压平**：`squash.rs` 不再放弃混合批次，连续 `MGET` 合并单轮往返，前置 `MSET` 在后续非 `MSET` 命令前排空以保持严格 FIFO，极少数（~1%）条纹冲突仅重试该单条 `MGET`。

### 前后 A/B 实测（80% `MGET` / 20% `MSET`，10-Key 跨分片，P=8，8 核）

| 引擎 | 总吞吐 | `MGET` /s | `MSET` /s | p50 延迟 | 提速与对比 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| Rudis 优化前（全局 epoch，禁压平） | 50,894 /s | 40,716 /s | 10,177 /s | 4.77 ms | 1.00× |
| Valkey 8.1.9（`io-threads=8`） | 217,943 /s | 174,356 /s | 43,588 /s | 1.14 ms | — |
| Dragonfly v1.39.0（8 核） | 241,483 /s | 193,188 /s | 48,295 /s | 0.97 ms | — |
| **Rudis 优化后（键级条纹 + 混合压平）** | **376,859 /s** | **301,489 /s** | **75,370 /s** | **0.50 ms** | **+7.40× 基线；1.73× Valkey、1.56× Dragonfly** |

---

## 总结：全面攻克数据倾斜与跨核并发短板

| 瓶颈场景 | 核心机制 | 优化前 | 优化后 | 对比 Dragonfly v1.39 |
| :--- | :--- | ---: | ---: | :--- |
| **跨分片双键原子 Lua** | 无锁 `ShardTxLock` + 无护航 Try-Lock | 12,714 /s | **88,973 /s (+7.00×)** | **领先 +8.0%**（82.4K/s） |
| **Hot Slot（`{hot}:*` 单 Key Lua）** | Tier-1 自动热点槽多核打散 | 77,118 /s | **371,384 /s (+4.82×)** | **1.67×**（223K/s） |
| **Hot Slot 同核邻居 p99** | Tier-1/2 自动均衡与隔离 | 0.37 ms | **0.22 ms (−40.5%)** | **p99 低 14.2×**（3.12 ms） |
| **Single Hot Key（`100% GET`）** | Per-Shard 强一致只读阴影缓存 | 3.29M /s (1.74 ms) | **4.17M /s (0.455 ms)** | **4.58× QPS、p99 低 11×** |
| **80/20 混合 `MGET`/`MSET`** | 1,024 键级条纹 Seqlock + 混合压平 | 50,894 /s | **376,859 /s (+7.40×)** | **1.56×**（241K/s） |
