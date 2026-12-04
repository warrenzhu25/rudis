> **语言：** [English](../02-storage-engine-and-memory.md) | **中文**

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便吞吐领先竞品两倍，如果存 1 亿个 key 要多花 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题往往不会在 5 秒压测里暴露——它们会伪装成凌晨三点的 RSS 缓涨、全表扩容引发的长尾毛刺，或者一个差点被当成“时序抖动”放过去的 30% CI 偶发失败。

在[第 1 篇](01-thread-per-core-and-io-uring.md)里，我们看到每个 Rudis 核心独占一份无锁的 `Rc<RefCell<LocalDb>>`。这一篇直接把 `src/table.rs` 和 `src/compact.rs` 拆到比特级：可扩展哈希 `RudisFlatTable` 如何消灭全局 rehash、单次 `GET` 如何并行探测 16 个控制字节、`CompactKey` 与 `CompactStr` 怎么把 key、40-bit 过期时间和 SWAR 压缩字符串严丝合缝塞进编译期锁死的 **40 字节 `RudisEntry`**，为什么 1 KiB 场景 Rudis 比 Valkey 9.2 **省 15% 内存**，以及我们在测试里揪出的两个真实内存 Bug。

---

## 为什么放弃 Redis `dict`，改用可扩展哈希

经典 Redis 与 Valkey 用一张全局 2 倍扩容的链式哈希表（`dict`）存数据。表满时分配双倍大小的 `ht[1]`，随后在每次命令间渐进式迁移。这套设计稳健跑了十五年，但有两个结构性开销：每个链表节点（`dictEntry`）都是一次独立堆分配，指针跳转破坏缓存局部性；而且 5,000 万 key 扩容期间，新旧两张表长期并存会拉高内存峰值。

Rudis 参考 Dragonfly 的 DashTable，每个 shard 维护一张**可扩展哈希表**（`RudisFlatTable`，`src/table.rs:2604`）。整片 keyspace 被切分成一张按哈希高 `global_depth` 位索引的扁平目录 `directory: Vec<u32>`，指向若干固定大小的 **1,024 槽 SIMD `RawSegment`**（`SEG_CAP = 1 << 10`，约 48 KiB——刚好常驻单核 L1/L2 缓存）。每个 segment 还配有 **4 个溢出 stash 槽**（`STASH_CAP = 4`），防止极少数哈希冲突提前触发分裂。

某个 segment 写满时，**只需要分裂这一个 1,024 槽 segment**（微秒级完成，零全局停顿、零双表并存）。反过来，大规模删除后只要一对 buddy segment 的存活条目降到 `<= MERGE_MAX_ITEMS`（256 项，仅为单段的 1/4，远低于 7/8 分裂线以避免反复抖动），`shrink_step` 会自动将它们合并回收。

---

## 跟踪一次 `GET` 如何穿过 `RawSegment`

在每个 `RawSegment` 内部，Rudis 把高频探测元数据与 40 字节的 key-value 实体彻底拆开，组织成 5 个紧凑的并行数组：

```text
RawSegment (1,024 主槽 + 4 溢出 stash 槽)
┌──────────────────────────────────────────────────────────┐
│ ctrl:        [u8; 1024 + 16]   1 B/槽 (EMPTY / DEL / H2)  │  <-- 16 字节 SIMD 并行探测！
│ slot_idx:    [u16; 1028]       2 B/槽 -> arena 下标       │
├──────────────────────────────────────────────────────────┤
│ entries:     Vec<RudisEntry>   40 B/存活条目（稠密存放）   │
│ last_access: Vec<u16>          2 B/存活条目（LRU / LFU）   │
│ holes:       Vec<u64>          已删空洞位图（O(1) 复用）   │
└──────────────────────────────────────────────────────────┘
```

来看一条带着预计算 64 位哈希 `h` 的 `GET "user:42"` 如何落地：

1. **目录定位（1 次数组访问）**：取 `h` 的高 `global_depth` 位索引 `self.directory`，直接拿到归属 `RawSegment`。
2. **16 路 SIMD 指纹探测（`probe_group_match_del_empty`，`src/table.rs:1796`）**：取 `h` 低 7 位作为 1 字节 H2 指纹 `tag`，中段位定出 `ctrl` 里的 16 槽起始组。一次并行比对 16 个控制字节，产出 `match_mask` 与 `empty_mask`。只有 `match_mask` 置位的槽才会继续检查；一旦 `empty_mask != 0`，立即确认 key 不存在并结束探测。
3. **间接寻址到稠密 Arena**：对命中的候选槽读 2 字节 `i = self.slot_idx[slot] as usize`，再比对 `self.entries[i].key`。因为 `entries` 是稠密存放的（删除留下的空洞通过 `holes` 位图 O(1) 复用），空哈希槽只浪费 **3 字节**（`ctrl` + `slot_idx`），而不是 42 字节！
4. **原地打访问时钟**：命中后原地更新 2 字节 `self.last_access[i]` 并返回——如果 key 和 value 都在内联范围内，全程甚至不解引用任何堆指针。

---

## 比特级压榨：编译期锁死 40 字节的 `RudisEntry`

Rudis 用编译期断言把每个核心结构体的尺寸死死钉住（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`），任何无意多出的 1 字节对齐填充都会直接编译报错：

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche 优化
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

### `CompactKey`（24 字节）：内联 Key，同时内联 40-Bit 过期时间
Redis 和 Valkey 给 key 设置 TTL 时，会在独立的 `expires` 哈希表里再插一条记录——多付一个桶指针、一个 key 指针和 8 字节时间戳。Rudis 彻底取消了 `expires` 表，把过期时间直接嵌进 `CompactKey`：
- 不带 TTL 且长度 **≤23 字节**的 key 直接内联（`Inline23([u8; 23])` + 1 字节枚举 tag）：**0 堆分配、0 TTL 开销**。
- **带 TTL 且长度 ≤18 字节**的 key 走 `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`，尾部 5 字节存 40-bit 毫秒级过期时间戳（`pack_ttl_ms`，覆盖约 34.8 年，精确匹配 Redis 1 ms 精度）。像 `"session:9f82a1"` 配 `EX 3600` 依然是 **0 堆分配**！
- 更长的 key 退回 `Heap(Box<[u8]>)` 或 `HeapTtl(Box<[u8]>)`，后者在同一块堆内存前置 8 字节纳秒时间戳，查找时一次 cache miss 同时读出 key 与过期时间。

### `CompactStr`（16 字节）：内联 + SWAR 5/6/7-Bit 压缩 + 惰性 `Bytes`
16 字节的 `RudisValue` 封装了 `CompactStr`（以及 Hash/List/Set/ZSet/Stream/NVMe `TieredPointer`）。字符串按长度分四档：
1. **原始内联（≤15 字节）**：任意二进制直接进 `Inline15([u8; 15])`，0 堆分配。
2. **内联 6-bit / 5-bit ASCII 压缩（16–24 字节）**：常见短 ASCII 文本（UUID 片段、JSON 键、数字串）按每字符 5 或 6 bit 压缩进 `Packed6A/B`、`Packed5A/B`，**最长 24 字节直接塞进 16 字节栈句柄，0 堆分配**！
3. **SWAR 7-bit 堆压缩（`HeapPacked`）**：对更长 ASCII（`25..SHARE_MIN`），`pack7_u64` 用三次无分支移位掩码把 8 字节压成 7 字节。但 `heap_pack_pays` 会先校验 `alloc_class(packed_len(n)) < alloc_class(n)`——**只有压缩后真正掉进更小的 jemalloc size class 时才启用**（例如 40 B → 35 B 都在 48 B bin，不值得解包 CPU；而 36 B → 32 B 从 48 B 降到 32 B，每 key 实打实省 16 字节！）。
4. **惰性 `Shared(Box<Bytes>)`**：`>= SHARE_MIN` 的大 value 引用计数共享，`GET` 与复制零拷贝。

### 2 字节时钟同时服务 LRU 与 LFU（`src/table.rs:1821-1860`）
每条存活记录在 `last_access` 里只花 **2 字节**（Valkey 为 24-bit / 3 字节）。LRU 策略下它存 16-bit 粗粒度秒表（`lru_now().wrapping_sub(last)`，精确覆盖 ~18.2 小时）；切到 `*-lfu`（`LFU_ACTIVE = true`）后，同一份 2 字节无缝切换为 Redis 风格拆分：高 8 位存上次衰减分钟（mod 256），低 8 位存对数计数器（初始 `LFU_INIT_VAL = 5`，衰减公式对齐 `LFUDecrAndReturn`）。切换淘汰策略 **0 字节额外开销**。

---

## 内存实测：为何 1 KiB 省 15%，而 32 B 多花 5 字节

使用 `scripts/benchmark_memory.py`（8 线程，全部填充**不可压缩随机二进制字节**，拒绝用 `DEBUG POPULATE` 单字节重复失真）实测结果：

| 数据集 | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **1,000 万 key × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **100 万 key × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

这两行数据背后是非常直观的分配器算术。

在 **1 KiB** 场景，Rudis 每 key 比 Valkey 省下 **204 字节（−15.2%）**，距 Dragonfly 仅差 2.3%。原因在于 Valkey 会给 1,024 字节字符串包一层 `sds` 头部（5–9 B）+ `\0` 终止符 + `robj`，把总大小顶到 `~1,034 B`——刚好越过 1,024 B 边界，迫使 jemalloc 向上取整到 **1,280 字节 size class**，每个 key 白白浪费 246 字节！而 Rudis 的裸 `Box<[u8]>` 不带任何前缀或 `\0`，严丝合缝落在 1,024 B bin。

在 **32 B 随机二进制**场景，Rudis 的 `94.1 B/key` RSS（`used_memory 85.3 B/key`）账本非常透明：`40 B`（`RudisEntry`）+ `2 B`（`last_access`）+ `~4.5 B`（~65–70% 装载率下的 `ctrl`+`slot_idx`）+ `~2.5 B`（arena 冗余）+ `32 B`（jemalloc 32 B bin）+ `~13 B`（目录/段头与 jemalloc 页元数据）。比 Valkey 多约 5 字节，但导入 1,000 万 key 仅需 **3.7–4.9 秒（Valkey 需 14.3 秒）**。

---

## 两个真实的内存排障故事

### 故事 1：30% 偶发失败的 `unit/lazyfree` 背后竟是 3.5 MiB/条的泄漏
连续几周，Redis 官方 `unit/lazyfree` 测试在 CI 里约 30% 概率挂掉：用例先用一条 10 万参数的巨型 `SADD` 建集合，再 `UNLINK` 检查 RSS 下降幅度。换作偷懒的做法，把 sleep 调大或者跳过就算了。

但拉出 `UNLINK` 后的分配器统计一看，10 万元素集合确实删掉了，进程里却死死钉着 **3.5 MiB**！顺着分配点一路追到 `src/slowlog.rs`：原来那条 10 万参数的 `SADD` 太慢进了慢日志，我们的代码把 10 万个参数全克隆进 `Vec<Bytes>` 后只调了 `argv.truncate(31)`，**忘了 `shrink_to_fit()`**——于是每条慢日志都拖着一块 3.5 MiB 的空壳容量不放，直到被后续 128 条慢日志挤出去！

改为克隆前先截断（`2819ba4`）、在 lazyfree `UNLINK`/`FLUSH` 后主动刷新 jemalloc tcache（`df147da`），并将 jemalloc 衰减设为 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`）后，`unit/lazyfree` 彻底 100% 稳定，10M key RSS 同步降了约 10%。

### 故事 2：消灭 Segment 分裂后的 150+ MiB `Vec` 倍增尖峰（`5326374`）
审计 10M × 32 B 批量导入时的峰值 RSS 时，我们在 `RawSegment::insert_at` 发现了一个隐蔽的默认行为：segment 在 ~896 项分裂后，子段精准调用 `reserve_entries_exact(448)`；紧接着下一次插入触发 `self.entries.push(entry)` 时，Rust `Vec` **直接 2× 倍增 `448 → 896`**——瞬间多出 448 个空 40 字节槽（每段浪费 ~18 KiB，1,000 万 key 下峰值多占 >150 MiB！）。

将 2× 倍增改为 **64 槽有界 `reserve_exact` 步进扩容**（每次仅 ~2.5 KiB），同时把 `trim_step` 空闲回收阈值从 12.5% 收紧到 6.25% 后，峰值尖峰消失，稳态 10M×32B RSS 进一步压到 **94.1 B/key**，吞吐零回退。

---

## 小结

内存优化归根结底是对分配器 size class 的敬畏，以及绝不放过任何一个“看起来像抖动”的测试失败。可扩展哈希消灭了全局 rehash 停顿，内联 40-bit TTL 干掉了 `expires` 哈希表，裸 `Box<[u8]>` 让我们在 1 KiB 场景比 Valkey 省 15% 内存。

下一篇[第 3 篇](03-forkless-persistence-and-3x-full-sync.md)我们走出内存，看持久化和主从复制：Rudis 如何在零 `fork()` 下生成时间点一致的 RDB、如何把全量同步提速 **3.14×** 到 594 MB/s，以及为什么纯内存 `Vec<u8>` 无盘缓冲反而比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。
