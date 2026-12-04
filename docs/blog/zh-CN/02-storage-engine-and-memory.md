> **语言：** [English](../02-storage-engine-and-memory.md) | **中文**

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对内存数据库而言，**每个 key 多花 10 字节就是真金白银的云账单**。哪怕吞吐快一倍，如果内存多花 30%，用户依然会被成本劝退。

这篇拆解 Rudis 的存储引擎（`src/table.rs`、`src/compact.rs`），直面对比 Valkey 和 Dragonfly 的内存布局，并复盘我们如何揪出藏在“偶发测试失败”背后的 3.5 MiB 内存泄漏。

---

## 1. 可扩展哈希（Extendible Hashing）：告别全局 Rehash

经典 Redis/Valkey 使用 2 倍扩容的链式哈希表，需要维护 `ht[0]`/`ht[1]` 双表渐进式 rehash。

Rudis 参考 Dragonfly 的 DashTable，每个 shard 维护一张 **可扩展哈希表（`RudisFlatTable`）**：
- 顶层 `directory` 按哈希高位指向若干固定大小的 **1,024 槽 SIMD `RawSegment`**（约 48 KiB，常驻 L1/L2 缓存）+ 4 个溢出 stash 槽。
- 每个 segment 用 1 字节 H2 指纹数组（`ctrl: Vec<u8>`）做 16 路 SIMD 并行探测，再用 2 字节索引（`slot_idx: Vec<u16>`）指向紧凑的 `entries: Vec<RudisEntry>` arena 和 `last_access: Vec<u16>` LRU/LFU 时钟。

当某个 segment 写满时，**只分裂这一个 1,024 槽 segment**（微秒级），永远没有 GB 级全表扩容抖动。

---

## 2. 编译期锁死 40 字节的 `RudisEntry`

Rudis 在编译期硬断言每条记录严格占 **40 字节**（`assert!(size_of::<RudisEntry>() == 40)`）：

```text
┌────────────────────────────────────────────────────────────────┐
│                     RudisEntry (40 字节)                        │
├────────────────────────────────────┬───────────────────────────┤
│         CompactKey (24 B)          │      RudisValue (16 B)    │
│ • 纯内联：最长 23 B（0 堆分配）      │ • CompactStr (16 B)：      │
│ • 内联+TTL：最长 18 B + 5 B 40-bit │   - 纯内联：最长 15 B      │
│   毫秒级过期时间戳                  │   - 5/6/7-bit ASCII 压缩： │
│ • 堆上：Box<[u8]>（TTL 前置 8 B）   │     最长 24 B 直接内联！    │
│                                    │   - Heap / HeapPacked     │
│                                    │   - Shared(Box<Bytes>)    │
└────────────────────────────────────┴───────────────────────────┘
```

两个关键收益：
1. **TTL 直接塞进 `CompactKey`**，不再像 Valkey 那样另开一张 `expires` 哈希表。无 TTL 的 key **0 字节额外开销**；≤18 字节且带 TTL 的 key 用 5 字节存 40-bit 毫秒时间戳（覆盖 ~34.8 年），依然 **0 堆分配**。
2. **`CompactStr` 对短 ASCII 做 5/6/7-bit 位压缩**，最多把 24 字节字符串塞进 16 字节句柄；大 value（`>= SHARE_MIN`）惰性转为引用计数 `Bytes`，读取和复制零拷贝。

---

## 3. 内存实测：Rudis vs. Valkey 9.2 vs. Dragonfly

使用 `scripts/benchmark_memory.py` 实测（8 线程，全部填充**不可压缩的随机二进制字节**）：

| 数据集 | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **1,000 万 key × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **100 万 key × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

**为什么两行数据呈现相反格局？**
- **1 KiB 场景 Rudis 比 Valkey 省 15%**：Valkey 的 `sds` 头部 + `robj` 让 1,024 字节 value 越过 1 KiB 边界，掉进 jemalloc 的 **1,280 字节 size class**（每个 key 白白多花 256 字节）。Rudis 的裸 `Box<[u8]>` 刚好严丝合缝落在 1,024 字节 bin。
- **32 B 随机二进制场景**：32 字节放不进 16 字节内联也无法 ASCII 压缩，需要一次 32 B 堆分配，总 RSS 94.1 B/key（比 Valkey 多约 5 B，但 1,000 万 key 导入仅需 **3.7–4.9 s，Valkey 需 14.3 s**）。

---

## 4. 踩过的内存坑与修复

### 坑 1：30% 偶发失败的 `unit/lazyfree` 藏着 3.5 MiB/条的 `slowlog` 泄漏
**问题**：Redis 官方 `unit/lazyfree` 测试在 CI 里约 30% 概率失败，报错称 `UNLINK` 10 万元素集合后 RSS 降幅不够。

**根因**：根本不是测试抖动！测试里构造 10 万元素集合的 `SADD` 触发了慢日志，`src/slowlog.rs` 把 10 万个参数全克隆进 `Vec` 后只调了 `truncate(31)` 却没 `shrink_to_fit()`，导致每条慢日志死死钉住 **3.5 MiB 容量**！

**修复**：克隆前先截断（`2819ba4`）、lazyfree `UNLINK`/`FLUSH` 后刷新 jemalloc tcache（`df147da`），并将 jemalloc 衰减调为 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`）。`unit/lazyfree` 彻底 100% 稳定，10M key RSS 同步下降约 10%。

### 坑 2：Segment 分裂后的 2× `Vec` 倍增尖峰
**问题**：`RawSegment` 在 ~896 项分裂后，子 segment 精准预留 ~448 容量；但下一次插入触发 Rust `Vec::push` **直接 2× 倍增至 896**，瞬间多出 448 个空槽（~18 KiB/segment，1,000 万 key 下峰值多占 >150 MiB）。

**修复**：改为 **64 槽有界步进扩容（`reserve_exact`）**，并将 `trim_step` 空闲回收阈值从 12.5% 收紧到 6.25%（`5326374`），消除批量导入峰值尖峰并将 10M×32B RSS 压至 **94.1 B/key**。

---

*下一篇：[第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`](03-forkless-persistence-and-3x-full-sync.md)。*
