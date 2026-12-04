> **语言：** [English](../02-storage-engine-and-memory.md) | **中文**

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对内存数据库而言，**每 key 的字节数就是云账单**。吞吐再快 4 倍，如果内存多占 30%，生产上依然算不过账。

这篇直接把 `src/table.rs` 和 `src/compact.rs` 拆到 bit 级：16 路 SIMD 探测的 `RawSegment` 怎么组织、24 字节 `CompactKey` 如何内联 40-bit TTL、16 字节 `CompactStr` 如何做 SWAR 7-bit 位压缩、2 字节 `last_access` 如何零开销兼顾 LRU/LFU，以及我们怎么揪出 **3.5 MiB/条的 `slowlog` 泄漏**和 **150+ MiB 的 `Vec` 倍增尖峰**。

---

## 1. 可扩展哈希（`RudisFlatTable`）vs. Redis `dict`

传统 Redis/Valkey 用全局 2 倍扩容的链式哈希表（`ht[0]`/`ht[1]` 渐进式 rehash），每个链表节点单独堆分配，cache 局部性差且有 allocator 头开销。

Rudis 参考 Dragonfly DashTable，每个 shard 维护一张 `RudisFlatTable`（`src/table.rs:2604`）：
- 顶层 `directory: Vec<u32>` 按哈希高 `global_depth` 位索引；
- 固定 **1,024 槽 SIMD `RawSegment`**（`SEG_CAP = 1 << 10`，约 48 KiB，常驻 L1/L2）+ **4 个溢出 stash 槽**（`STASH_CAP = 4`）吸收局部哈希冲突；
- Segment 内部用 5 个紧凑并行数组：
  - `ctrl: Vec<u8>`：每槽 1 字节（`EMPTY` / `DELETED` / 7-bit H2 指纹），每次 16 字节 SIMD 并行比对（`GROUP_SIZE = 16`，`probe_group_match_del_empty`）；
  - `slot_idx: Vec<u16>`：2 字节索引指向稠密 `entries` arena（探测期只扫热数组，命中指纹才读 40 字节条目）；
  - `entries: Vec<RudisEntry>`：40 字节条目稠密数组；
  - `last_access: Vec<u16>`：每条目 2 字节 LRU/LFU 双模时钟；
  - `holes: Vec<u64>`：位图追踪已删空洞，O(1) 复用。

写满时**只分裂单个 1,024 槽 segment**（微秒级，无全局停顿）；删除后若一对 buddy segment 合并总条目 `<= MERGE_MAX_ITEMS (256)`（远低于 7/8 分裂线，避免反复抖动），`shrink_step` 自动合并回收。

---

## 2. Bit 级内存布局：编译期锁死 40 字节的 `RudisEntry`

Rudis 在编译期硬断言核心结构体尺寸（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`）：

```rust
const _: () = assert!(size_of::<CompactKey>() == 24);
const _: () = assert!(size_of::<Option<CompactKey>>() == 24); // niche 优化！
const _: () = assert!(size_of::<CompactStr>() == 16);
const _: () = assert!(size_of::<RudisValue>() == 16);
const _: () = assert!(size_of::<RudisEntry>() == 40);
```

### `CompactKey`（24 字节，内联 TTL，省掉独立 `expires` 表）
Valkey 用独立的 `expires` 哈希表存过期时间（每个带 TTL 的 key 多一条 dict entry + 指针）。Rudis 把过期时间**直接塞进 `CompactKey`**：
- `Inline` / `Inline23`：≤23 字节无 TTL key → **0 堆分配、0 TTL 开销**。
- `InlineTtl` / `InlineTtl18`：≤18 字节**带 TTL** key，把 40-bit 毫秒级过期时间戳（`pack_ttl_ms`，覆盖 ~34.8 年，精确到 Redis 1 ms 粒度）直接塞进 5 字节尾槽——依然 **0 堆分配**！
- `Heap` / `HeapTtl`：长 key 在堆内存前置 8 字节纳秒时间戳，查找时一次 cache miss 同时读出 key 和 TTL。

### `CompactStr`（16 字节，内联 + SWAR 5/6/7-bit 位压缩 + 惰性 `Bytes`）
- **纯内联**：最长 15 字节原始二进制（`Inline15`）。
- **5-bit / 6-bit 内联 ASCII 压缩**：`Packed6A/B`（18–20 B）和 `Packed5A/B`（21–24 B）把最长 **24 字节** ASCII 直接塞进 16 字节句柄，0 堆分配。
- **7-bit SWAR 堆压缩（`HeapPacked`）**：`pack7_u64` 用 3 次无分支位运算把 8 字节 ASCII 压成 7 字节，但**仅当 `alloc_class(packed_len(n)) < alloc_class(n)`（真正掉进更小的 jemalloc size class）时才启用**。
- **惰性 `Shared(Box<Bytes>)`**：`>= SHARE_MIN` 的大 value 引用计数共享，`GET` 与复制零拷贝。

### 2 字节双模 `last_access` 时钟（`src/table.rs:1821-1860`）
每条目只花 **2 字节**（Valkey 为 3 字节 / 24-bit）：
- **LRU 模式**：16-bit 粗粒度秒表（`lru_now().wrapping_sub(last)`，精确覆盖 ~18.2 小时）。
- **LFU 模式（`LFU_ACTIVE = true`）**：高 8 位存上次衰减分钟（mod 256）、低 8 位存对数计数器（初始 `LFU_INIT_VAL = 5`，完全对齐 Redis `LFUDecrAndReturn`）。切换淘汰策略 **0 字节额外开销**。

---

## 3. 内存实测：Rudis vs. Valkey 9.2 vs. Dragonfly

使用 `scripts/benchmark_memory.py`（8 线程，填充**不可压缩随机字节**，避免 `DEBUG POPULATE` 单字节重复失真）：

| 数据集 | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **1,000 万 key × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **100 万 key × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

**10M × 32 B 逐字节拆解（RSS `94.1 B/key`，`used_memory 85.3 B/key`）：**
- `RudisEntry` (40 B) + `last_access` (2 B) = **42 B**
- `ctrl` (1 B) + `slot_idx` (2 B)（~65–70% 装载率）= **~4.5 B**
- `entries` arena 冗余（步进扩容 + `trim_step` 后约 4–6%）= **~2.5 B**
- 32 B 随机 value（`Box<[u8]>`，jemalloc 32 B bin）= **32 B**
- 目录/segment 头/jemalloc 页元数据 = **~13 B**。

**为何 1 KiB 场景比 Valkey 省 15%**：Valkey 的 `sds` 头 + `\0` + `robj` 把 1,024 字节顶出 1 KiB 边界，掉进 jemalloc **1,280 字节 size class**（每 key 多浪费 256 B）；Rudis 裸 `Box<[u8]>` 刚好落在 1,024 B bin。

---

## 4. 两个真实内存 Bug 与分配器调优

### Bug 1：`unit/lazyfree` 30% 偶发失败背后的 3.5 MiB/条 `slowlog` 泄漏
Redis 官方 `unit/lazyfree` 先 `SADD` 10 万元素再 `UNLINK` 检查 RSS 下降，CI 里 30% 失败。深挖抓出两个真 Bug：
1. 10 万参数的 `SADD` 进了慢日志，`src/slowlog.rs` 克隆完 10 万个参数后只 `truncate(31)` 没 `shrink_to_fit()`，每条慢日志钉死 **3.5 MiB**！改为克隆前先截断（`2819ba4`）。
2. jemalloc tcache 释放后滞留脏页。在 lazyfree `UNLINK`/`FLUSH` 后刷新 tcache（`df147da`）并设 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`），`unit/lazyfree` 100% 稳定，10M key RSS 直降 ~10%。

### Bug 2：Segment 分裂后的 `Vec` 2× 倍增尖峰（`5326374`）
`RawSegment` 在 ~896 项分裂后子段精准预留 ~448，但下一次 `entries.push` 直接 2× 倍增到 896，每段多浪费 ~18 KiB（10M key 下 >150 MiB）。改为 **64 槽有界 `reserve_exact` 步进扩容** 并将 `trim_step` 阈值从 12.5% 收紧到 6.25%，彻底消除峰值尖峰并把 10M×32B RSS 压到 **94.1 B/key**（导入 1,000 万 key 仅 **4.9 s，Valkey 需 14.3 s**）。

---

*下一篇：[第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`](03-forkless-persistence-and-3x-full-sync.md)。*
