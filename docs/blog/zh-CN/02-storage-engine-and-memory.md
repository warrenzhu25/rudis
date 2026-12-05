> **语言：** [English](../02-storage-engine-and-memory.md) | **中文**

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便吞吐领先竞品两倍，如果存 1 亿个 key 要多花 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题往往不会在 5 秒压测里暴露——它们会伪装成凌晨三点的 RSS 缓涨、全表扩容引发的长尾毛刺，或者一个差点被当成“时序抖动”放过去的 30% CI 偶发失败。

在[第 1 篇](01-thread-per-core-and-io-uring.md)里，我们看到每个 Rudis 核心独占一份无锁的 `Rc<RefCell<LocalDb>>`。这一篇直接把 `src/table.rs` 和 `src/compact.rs` 拆到比特级：可扩展哈希 `RudisFlatTable` 如何消灭全局 rehash、单次 `GET` 如何并行探测 16 个控制字节、`CompactKey` 与 `CompactStr` 怎么把 key、40-bit 过期时间和 SWAR 压缩字符串严丝合缝塞进编译期锁死的 **40 字节 `RudisEntry`**，为什么 1 KiB 场景 Rudis 比 Valkey 9.2 **省 15% 内存**，以及我们在测试里揪出的两个真实内存 Bug。

---

## 为什么选择 `RudisFlatTable`：对比 Valkey `dict` 与 Dragonfly `DashTable`

设计单 shard 哈希表时，摆在我们面前有三条路：照搬 Redis/Valkey 经典的链式 `dict`、复刻 Dragonfly 基于位移（displacement）的 `DashTable`，或者结合 Rust 所有权模型与无 `fork()` 快照需求，设计一套混合结构。把三者并排拆开，就能一眼看懂为什么我们最终选了 **`RudisFlatTable`**（`src/table.rs:2604`）：

| 对比维度 | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **扩容机制** | 全局 2 倍扩容（`ht[0]` → `ht[1]` 双表渐进式 rehash） | 可扩展哈希：单段分裂（~48 KiB） | 可扩展哈希：单个 1,024 槽 `RawSegment` 分裂（~48 KiB）+ buddy 自动合并 |
| **冲突与探测** | 堆分配链表指针跳转（`dictEntry*`） | 2-choice 14 槽桶 + 类 Cuckoo **displacement 位移** + 4 stash 桶 | **16 字节 SwissTable SIMD** 线性组探测 + 4 stash 槽（零位移） |
| **条目存放** | 独立堆分配 `dictEntry` + `robj` + `sds` | 直接**内联**在桶槽位里 | **探测与存储解耦**：3 B 探测元数据（`ctrl`+`slot_idx`）+ 稠密 `entries` arena |
| **空槽内存成本** | 8 B 桶指针 + 分配器碎片 | 整个桶槽宽度（~16–24 B） | **仅 3 字节**（`1 B ctrl + 2 B slot_idx`） |
| **快照遍历** | 链表指针跳转 + OS `fork()` | 跨段扫描稀疏桶槽 | **连续遍历 `Vec<RudisEntry>`**（天然跳过空哈希槽！） |

### 为什么不用 Valkey 的 `dict`？
经典 Redis/Valkey 的链式哈希表稳健跑了十五年，但每个 `dictEntry` 都是独立堆分配，查一次 key 要追好几次跨 cache line 的指针；5,000 万 key 扩容时 `ht[0]` 与 `ht[1]` 长期并存也会显著抬高内存水位。

### `RudisFlatTable` 与 Dragonfly `DashTable` 的本质差异（以及为何这样选）
Dragonfly 和 Rudis 都采用了**可扩展哈希**（顶层 `directory` 按 64 位哈希高 `global_depth` 位索引，指向常驻 L1/L2 的固定大小 segment，分裂只在微秒级局部发生，彻底告别全局停顿）。但**在 segment 内部，两者的设计完全分道扬镳**：

Dragonfly 的 `DashTable` 把 key/value *直接塞进* 固定 14 槽桶里，靠 2-choice 探测加 **displacement 位移**（插入满桶时把已有 key 腾挪到备选桶）把装载率推到 ~85–90%。这让它在极小 key 场景下非常紧凑，但代价是插入路径的位移逻辑更复杂、桶扫描更稀疏。

Rudis 则在每个 `RawSegment`（`SEG_CAP = 1024`、`STASH_CAP = 4`）里把**探测元数据**与**数据本体**彻底解耦，带来四个实打实的工程收益：

1. **零位移复杂度，最坏插入延迟可预测**：采用 16 字节 SwissTable SIMD 线性组探测（`ctrl: [u8; 1024 + 16]`）配 4 个溢出 stash 槽。插入永远不需要把已有 key 在桶间搬来搬去，代码更简洁，也让用户态写时复制快照游标干净得多。
2. **空哈希槽只花 3 字节，轻松跑在 1.05 次平均探测的甜蜜点**：因为 40 字节 `RudisEntry` 和 2 字节 `last_access` 全部稠密排在 `entries` arena 里（删掉的位置通过 `holes: Vec<u64>` 位图 O(1) 复用），哈希槽层可以安稳运行在 **65–70% 装载率**——此时线性 SIMD 探测平均只需 **~1.05 组**（几乎总是一次 16 字节 L1 读取搞定！）——而 40 字节 `entries` arena 依然保持 **~95% 稠密**，根本不需要 displacement！
3. **探测期极致缓存友好**：一次检查 16 个候选槽只读同一条 cache line 里的 16 个连续 `u8` 指纹，只有 7-bit H2 真的命中才去碰 40 字节 `RudisEntry`。
4. **连续内存遍历，天生契合无 `fork()` 快照（`BGSAVE` / `FULLRESYNC` / `ASM`）**：导出快照或 `SCAN` 时直接线性扫稠密 `Vec<RudisEntry>`，既不追链表指针（Valkey），也不必跳过稀疏空桶；大规模删除后只要一对 buddy segment 合计降到 `<= MERGE_MAX_ITEMS`（256 项，远低于 7/8 分裂线，绝不反复抖动），`shrink_step` 自动合并回收。

**坦诚说明与 Dragonfly 的取舍**：在 32 B 极小 key 上，Dragonfly 的内联 DashTable + LZF 压缩依然略占优势（不可压缩随机字节下 **87 B/key vs. Rudis 94.1 B/key**，高度可压缩重复文本差距更大）；而 Rudis 的解耦 arena 换来了更快的 pipeline `GET`/`MGET`（16 核 +47% / +141%）以及更干净的无 `fork()` 快照遍历。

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

### 什么是 `RawSegment`？

如果你第一次翻开 Rudis 的存储源码（`src/table.rs`），**`RawSegment`** 是最核心的结构体。可以把 `RudisFlatTable` 想象成一本两级目录的书：
- **目录数组 `directory`**（长度 $2^{\text{global\_depth}}$）是总目录；在某个分段还没装满前，多个相邻目录项会共享指向同一个 `RawSegment`。
- 每个 **`RawSegment`** 就是一个自包含、容量封顶的迷你哈希表，最多存放约 ~896 个存活 key（底层配 `1,024` 个 SwissTable 探测槽 + 小型溢出区）。在 `RawSegment` 内部，定长探测元数据（`ctrl` + `slot_idx`）与真正存数据的动态数组（`entries: Vec<RudisEntry>` 与并行 `last_access: Vec<u16>`）彻底解耦。
- 当某个 `RawSegment` 触达装载上限时，Rudis 只新分配**一个**兄弟 `RawSegment`，将两者的 `local_depth` 加 1，按下一位哈希比特把这 ~896 个 key 一分为二并更新目录指针。分片里其余上万个 `RawSegment` 纹丝不动——这既消灭了全局 rehash 停顿，也意味着 `RawSegment` 内部哪怕一点点 `Vec` 过度预分配，都会被上万个分段放大（见下方故事 2）。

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

- **背景：** Redis 官方 `unit/lazyfree` TCL 用例用来验证 `UNLINK` 删除大集合后内存是否真正归还给操作系统：用例先用一条 10 万参数的巨型 `SADD` 建集合，再执行 `UNLINK`，最后断言进程 RSS 显著下降。
- **问题：** 连续几周，该用例在 CI 里约 30% 概率失败。拉出 `UNLINK` 后的分配器统计一看，10 万元素集合确实已释放，进程里却死死钉着 **3.5 MiB** 降不下去！顺着分配点追到 `src/slowlog.rs` 才真相大白：那条 10 万参数的 `SADD` 太慢进了慢日志，慢日志代码把 10 万个参数全克隆进 `Vec<Bytes>` 后只调了 `argv.truncate(31)`，**忘了 `shrink_to_fit()`**——每条慢日志都拖着一块 3.5 MiB 的空壳数组容量，直到被后续 128 条慢日志挤出去！
- **修复：** 改为克隆前先截断（`2819ba4`），在 lazyfree `UNLINK`/`FLUSH` 后主动刷新 jemalloc `thread.tcache.flush`（`df147da`），并将 jemalloc 衰减调为 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`）。
- **结果：** `unit/lazyfree` 从 30% 偶发挂掉变为 **100% 稳定通过**，1,000 万 key 稳态 RSS 同步下降约 10%。

### 故事 2：消灭 `RawSegment` 分裂后的 150+ MiB `Vec` 倍增尖峰（`5326374`）

- **背景：** 在 1,000 万 key 规模下，`RudisFlatTable` 会切出约 15,000 个独立的 `RawSegment`，每个 `RawSegment` 里的 `entries: Vec<RudisEntry>`（40 B/槽）和 `last_access: Vec<u16>`（2 B/槽）都会被放大 15,000 倍。批量导入压测时，我们观察到峰值 RSS 远高于稳态 `used_memory`。
- **问题：** 审计 `RawSegment::insert_at` 发现了一个隐蔽的 Rust `Vec` 默认行为：当 `RawSegment` 在 ~896 项分裂成两个 ~448 项的子段时，子段精准调用 `reserve_entries_exact(448)`；紧接着下一次插入触发 `self.entries.push(entry)` 时，`len == capacity == 448`，Rust `Vec` **直接 2× 倍增 `448 → 896`**——瞬间多分配 448 个空 40 字节槽（每段浪费 ~18 KiB，1,000 万 key 下白白多占 **>150 MiB**！）。
- **修复：** 将 `entries` 和 `last_access` 的 2× 倍增改为 **64 槽有界 `reserve_exact` 步进扩容**（每次仅 ~2.5 KiB，上限 `SEG_CAP + STASH_CAP`），同时把 `trim_step` 空闲回收阈值从 12.5% 收紧到 6.25%。
- **结果：** 批量导入峰值倍增尖峰彻底消失，1,000 万 × 32 B 稳态 RSS 压至 **94.1 B/key**（`used_memory` **85.3 B/key**），全量导入耗时保持 **4.9 s**、吞吐零回退。

---

## 小结

内存优化归根结底是对分配器 size class 的敬畏，以及绝不放过任何一个“看起来像抖动”的测试失败。可扩展哈希消灭了全局 rehash 停顿，内联 40-bit TTL 干掉了 `expires` 哈希表，裸 `Box<[u8]>` 让我们在 1 KiB 场景比 Valkey 省 15% 内存。

下一篇[第 3 篇](03-forkless-persistence-and-3x-full-sync.md)我们走出内存，看持久化和主从复制：Rudis 如何在零 `fork()` 下生成时间点一致的 RDB、如何把全量同步提速 **3.14×** 到 594 MB/s，以及为什么纯内存 `Vec<u8>` 无盘缓冲反而比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。
