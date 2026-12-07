> **语言：** [English](../02-storage-engine-and-memory.md) | **中文**

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便你的吞吐领先竞品两倍，如果存 1 亿个 key 要多烧 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题往往不会在 5 秒微基准测试里露头——它们会伪装成凌晨三点的 RSS 缓慢爬升、全表扩容引发的长尾延迟毛刺，或者一个差点被当成“时序抖动”放过去的 30% CI 偶发失败。

更重要的是，内存布局不仅是“容量”问题，它同样是**速度**问题。在现代硬件上，一次 L1 缓存命中大约只需 1 纳秒，而一次未命中去读主存（DRAM）需要 50–100 纳秒。哈希表每沿着堆指针多跳一次，CPU 就要停下来再等一条 64 字节的缓存行从内存搬回来。把元数据压紧、让查找路径连续，就能**同时赢下内存占用和查询吞吐**。

在[第 1 篇](01-thread-per-core-and-io-uring.md)里，我们看到每个 Rudis 核心独占一份无锁的 `Rc<RefCell<LocalDb>>`。这一篇直接把 `src/table.rs` 和 `src/compact.rs` 拆到比特级：
- 为什么经典链式哈希表同时伤害 CPU 缓存与内存水位，以及**可扩展哈希（extendible hashing）**如何消灭全局 rehash。
- Rudis 的 **`RudisFlatTable`** 与 Dragonfly `DashTable` 的本质分歧，以及一次 `GET` 如何用 SIMD 并行探测 16 个控制字节。
- `CompactKey` 与 `CompactStr` 如何把 key、40-bit 毫秒级过期时间和 SWAR 压缩字符串严丝合缝塞进编译期锁死的 **40 字节 `RudisEntry`**。
- 为什么 1 KiB 场景下 Rudis 比 Valkey 9.2 **少用 15.2% 内存**（一个关于 jemalloc size class 的故事），以及在 32 B 场景下为何多花约 5 字节。
- 两个真实的生产级排障故事：30% CI 偶发失败背后藏着的 3.5 MiB/条慢日志泄漏，以及批量导入时 Rust `Vec` 2× 倍增烧掉 150+ MiB 内存的陷阱。

---

## 为什么选择 `RudisFlatTable`：对比 Valkey `dict` 与 Dragonfly `DashTable`

设计单 shard 哈希表时，摆在我们面前有三条现实路线：照搬 Redis/Valkey 经典的链式 `dict`、复刻 Dragonfly 基于位移（displacement）的 `DashTable`，或者结合 Rust 所有权模型与无 `fork()` 快照需求，设计一套混合结构。把三者并排拆开，就能一眼看懂我们为什么选择了 **`RudisFlatTable`**（`src/table.rs:2604`）：

| 对比维度 | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **扩容机制** | 全局 2 倍扩容（`ht[0]` → `ht[1]` 双表渐进式 rehash） | 可扩展哈希：单段分裂（~48 KiB） | 可扩展哈希：单个 1,024 槽 `RawSegment` 分裂（~48 KiB）+ buddy 自动合并 |
| **冲突与探测** | 堆分配链表指针跳转（`dictEntry*`） | 2-choice 14 槽桶 + 类 Cuckoo **displacement 位移** + 4 stash 桶 | **16 字节 SwissTable SIMD** 线性组探测 + 4 stash 槽（零位移） |
| **条目存放** | 独立堆分配 `dictEntry` + `robj` + `sds` | 直接**内联**在桶槽位里 | **探测与存储解耦**：3 B 探测元数据（`ctrl` + `slot_idx`）+ 稠密 `entries` arena |
| **空槽内存成本** | 8 B 桶指针 + 分配器碎片 | 整个桶槽宽度（~16–24 B） | **仅 3 字节**（`1 B ctrl + 2 B slot_idx`） |
| **快照遍历** | 链表指针跳转 + OS `fork()` | 跨段扫描稀疏桶槽 | **连续遍历 `Vec<RudisEntry>`**（天然跳过空哈希槽！） |

### 为什么不用 Valkey 的 `dict`？

经典 Redis 与 Valkey 用一张 2 的幂次**链式哈希表**存储整个数据库：顶层是桶指针数组，冲突的桶挂成一条由独立堆分配的 `dictEntry` 组成的单链表。这套结构简单、历经十五年实战检验，但在现代硬件上要交两笔很重的税：

1. **指针跳转（pointer chasing）摧毁 L1/L2 缓存**：一次 `GET` 要依次解引用桶数组 → `dictEntry` → `sds` key 字符串 → `robj` 值包装 → `sds` value 本体。每一跳都可能落在不同的缓存行上，把一次查表变成一连串相互依赖的 DRAM 等待。
2. **全局倍增扩容拉高内存峰值**：当 5,000 万 key 的表装满时，Redis 必须分配一张两倍大的新桶数组 `ht[1]`，并在随后数百万条命令中渐进式把 `ht[0]` 搬到 `ht[1]`。整个扩容期间两张表同时驻留内存。

### 第一性原理：什么是可扩展哈希（Extendible Hashing）？

Dragonfly 和 Rudis 都用**可扩展哈希**绕开了全局 rehash。它不再维护一张铺平的巨型桶数组，而是拆成两级结构：

- 一张很小的顶层**目录数组 `directory`**，长度为 $2^{\text{global\_depth}}$，用 64 位 key 哈希的**高 `global_depth` 位**索引；
- 若干个容量封顶的叶节点小表——在 Rudis 里叫做 **`RawSegment`**（每个约 ~48 KiB，恰好能舒适地待在 L1/L2 缓存里）。

在某个 `RawSegment` 还没装满之前，多个相邻目录项可以共享指向同一个 `RawSegment`。当该分段达到装载上限时，Rudis 只新分配**一个**兄弟 `RawSegment`，把两者的 `local_depth` 各加 1，按下一位哈希比特把这 ~896 个 key 一分为二，再更新目录指针：

```text
分裂前 (global_depth = 2):                 Segment A 分裂后 (local_depth 1 → 2):

directory (4 槽)                           directory (4 槽)
┌────┐                                     ┌────┐
│ 00 ├──────┐                              │ 00 ├─────► RawSegment A0 (local_depth=2)
├────┤      ▼                              ├────┤
│ 01 ├───► RawSegment A (local_depth=1)    │ 01 ├─────► RawSegment A1 (local_depth=2)
├────┤                                     ├────┤
│ 10 ├──────┐                              │ 10 ├──────┐
├────┤      ▼                              ├────┤      ▼
│ 11 ├───► RawSegment B (local_depth=1)    │ 11 ├───► RawSegment B  (完全不动！)
└────┘                                     └────┘
```

只有当分裂发生在 `local_depth == global_depth` 时，顶层 `directory` 才会翻倍（翻倍的只是极小的 `Rc` 指针数组，而不是 key 本身）。分片里其余上万个分段纹丝不动，每次分裂在几微秒内完成，彻底告别全局停顿。

### `RudisFlatTable` 与 Dragonfly `DashTable` 的本质差异（以及为何这样选）

虽然 Dragonfly 和 Rudis 在顶层都采用可扩展哈希，但**在 segment 内部，两者的设计完全分道扬镳**。

Dragonfly 的 `DashTable` 把 key 和 value *直接内联*在固定 14 槽的桶里，靠 2-choice 探测加上**displacement 位移**（类似 Cuckoo 哈希：主桶满时把已有 key 腾挪到它的备选桶腾位置）把桶装载率推到 ~85–90%。这让它在极小 value 上非常紧凑，但代价是插入路径的位移变更更复杂，快照遍历时也得扫过稀疏桶槽。

Rudis 则在每个 `RawSegment`（`SEG_CAP = 1024`、`STASH_CAP = 4`）里把**探测元数据**与**数据存储本体**彻底解耦。这一刀切下去，换来了四个相互叠加的工程收益：

1. **零位移复杂度，最坏插入延迟稳如磐石**：探测采用 16 字节 **SwissTable SIMD** 线性组扫描（`ctrl: [u8; 1024 + 16]`）配合 4 个溢出 stash 槽。插入永远不需要把已有 key 在桶间搬来搬去，最坏写入延迟可预测，也让用户态写时复制（CoW）快照游标简单得多。
2. **空哈希槽只花 3 字节，而非 42 字节**：在传统内联开放寻址表里，留出 30% 空槽就意味着浪费 30% 完整的 42 字节键值对槽位。由于 Rudis 把 40 字节 `RudisEntry` 与 2 字节 `last_access` 稠密存放在 `entries` arena 中（删掉的空位通过 `holes: Vec<u64>` 位图 O(1) 复用），哈希探测层可以舒舒服服运行在 **65–70% 装载率**——此时线性 SIMD 探测平均只需 **~1.05 组**（几乎总是一次 16 字节 L1 读取搞定！）——与此同时，40 字节的 `entries` arena 依然保持 **~95% 稠密**，根本不需要 displacement。
3. **探测期极致缓存友好**：检查 16 个候选槽只读同一条缓存行里连续的 16 个 `u8` 指纹字节，只有 7-bit H2 指纹真正命中时才去碰 40 字节的 `RudisEntry`。
4. **连续内存遍历，天生契合无 `fork()` 快照（`BGSAVE` / `FULLRESYNC` / `ASM`）**：做快照导出或 `SCAN` 时直接线性扫描稠密 `Vec<RudisEntry>`，既不追链表指针（Valkey），也不必跳过稀疏空桶。大规模删除后，只要一对 buddy segment 合计条目降到 `<= MERGE_MAX_ITEMS`（`256` 项，远低于 7/8 分裂线，绝不会反复分裂/合并抖动），`shrink_step` 就会自动将它们合并回收。

**坦诚说明与 Dragonfly 的取舍**：在 32 B 极小随机不可压缩 key 上，Dragonfly 的内联 DashTable 依然略占优势（**87 B/key vs. Rudis 的 94.1 B/key**）；而 Rudis 的解耦 arena 换来了更快的 pipeline `GET`/`MGET`（16 核 +47% / +141%）以及更干净的无 `fork()` 快照遍历。对于 `>= 256 B` 的可压缩大字符串（JSON / HTML / 日志），Rudis 现已内置 **自适应 LZF 压缩**（`CompactStr::HeapCompressed`，支持 `CONFIG SET string-compression yes`，且在内存压力达到 `>=80%` 时由 `AUTOTUNE` 自动开启），仅在压缩后能跨过 jemalloc size class 真正省下内存时才存压缩态——短 key 与不可压缩二进制 0 额外开销。

---

## 端到端完整数字推演：逐比特跟踪一次 `GET "user:42"`

如果你第一次打开 `src/table.rs`，**`RawSegment`** 是最值得吃透的核心结构体。每个 `RawSegment` 都是一个自包含、容量封顶的迷你哈希表，最多存放约 ~896 个存活 key（底层配 `1,024` 个 SwissTable 探测槽 + 4 个 stash 溢出槽），由 5 个紧凑并行数组把高频探测元数据与 key-value 实体隔开：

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

*（注意 `ctrl` 长度里的 `+ 16` 镜像填充：把 `ctrl[0..16]` 复制到 `ctrl[1024..1040]`，让任意起始偏移 `0..1023` 的 16 字节 SIMD 读取都能直接读出连续 16 字节，无需任何回绕判断分支。）*

下面我们用一组**具体十六进制数字**，严格对照 `src/table.rs:2295-2340` 和 `src/table.rs:2777-2895`，把一条 **`GET "user:42"`** 从 64 位哈希一路走到返回值：

假设当前 shard 的 `global_depth = 3`（`directory` 有 $2^3 = 8$ 项，`dir_mask = 0b111 = 7`），对 `"user:42"` 做 `mix_hash(hash)` 后得到 64 位混合哈希：

```text
h = 0x5A00_0000_0000_1694

64 位混合哈希 h 的精确比特切分（高位 -> 低位）：
┌─────────────────────────┬──────────────────────────────┬─────────────────────────┐
│  高 7 位 (bits 63..57)  │  中段 global_depth 位(12..10)│   低 10 位 (bits 9..0)  │
│  (h >> 57) & 0x7F       │  (h >> 10) & dir_mask (7)    │   h & 1023 (SEG_CAP-1)  │
│  = 0x2D (45)            │  = 5                         │   = 660                 │
└────────────┬────────────┴──────────────┬───────────────┴────────────┬────────────┘
             │                           │                            │
             ▼                           ▼                            ▼
    1 字节 H2 指纹                 directory[5] -> seg_id=3     ctrl 里的起始槽位
    tag = 0x2D                    -> &self.segments[3]         idx = 660
```

接下来逐步看 CPU 执行的每一步：

1. **定位到具体的 `RawSegment`（1 次数组读取，`src/table.rs:2890`）**：
   - 算目录下标：`dir_idx = (h >> 10) & 7 = 5`；
   - 查 `seg_id = self.directory[5]` → 假设拿到 `seg_id = 3`；
   - 直接定位到 `&self.segments[3]`，shard 里的其他所有 segment 完全不碰。

2. **提取 1 字节指纹与起始 16 槽窗口（`src/table.rs:2299`）**：
   - `tag = (h >> 57) as u8 & 0x7F = 0x2D`（最高位恒为 `0`，因此存活指纹 `0x00..=0x7F` 天然与 `EMPTY = 0xFF`、`DELETED = 0x80` 互斥）；
   - `idx = (h as usize) & 1023 = 660`；
   - 顺手对 `seg.slot_idx[660]` 发一条硬件预取指令（`prefetch_read`）。

3. **2 条 CPU 指令完成 16 路 SIMD 并行筛选（`probe_group_match_or_empty`，`src/table.rs:1784`）**：
   - 一次性把 `seg.ctrl[660..676]` 连续 16 个字节读进 128 位 XMM 寄存器（同一条 L1 缓存行）。假设这 16 个字节是：
     ```text
     组内偏移:   0    1    2    3    4    5    6    7    8    9   10   11   12   13   14   15
     实际槽号: 660  661  662  663  664  665  666  667  668  669  670  671  672  673  674  675
     ctrl 值: [0x11,0x7A,0x80,0x2D,0x05,0xFF,0xFF,0x19,0x2D,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF]
                              ^^^^                     ^^^^
                          指纹命中！               指纹命中！(1/128 偶发碰撞)
     ```
   - LLVM 把纯 Rust 16 次循环直接编译为 `pcmpeqb`（把 16 字节同时与 `[0x2D; 16]` 比较）+ `pmovmskb`（把 16 个结果压成一个 16 位整数）：
     - `match_mask = 0b0000_0001_0000_1000`（第 **3** 位和第 **8** 位为 1）
     - `empty_mask = 0b1111_1110_0110_0000`（第 **5、6、9..15** 位是 `0xFF` = `EMPTY`）
   - **16 个槽里瞬间排除了 14 个**，这 14 个槽连 `slot_idx` 和 40 字节的 `entries` 都完全没读！

4. **从 `match_mask` 精确定位到具体槽位和稠密 Arena（`src/table.rs:2307`）**：
   - 取最低位的 1：`offset = match_mask.trailing_zeros() = 3`（单条 `tzcnt` 指令）；
   - 算出它在 1,024 槽中的精确编号：`slot = (idx + offset) & 1023 = (660 + 3) & 1023 = 663`；
   - 读 2 字节间接下标：`arena_i = seg.slot_idx[663] as usize` → 假设是 `412`；
   - 比对 `seg.entries[412].key` 是否等于 `"user:42"`：
     - **相等（绝大多数情况）**：原地更新 2 字节 `seg.last_access[412] = lru_now()`，直接返回 `&seg.entries[412].value`！整次查询结束！
     - **万一碰到 1/128 指纹碰撞**：清掉第 3 位（`bits &= bits - 1`），下一轮 `trailing_zeros()` 跳到 `offset = 8` → `slot = 668` → 查 `seg.slot_idx[668]`。

5. **遇到 `EMPTY` 立即终止，否则跳到下一组 16 槽（`src/table.rs:2318-2338`）**：
   - 如果 `match_mask` 里所有置位候选都没匹配上，就看 `empty_mask != 0`；
   - 本例中 `empty_mask != 0`（665 号槽是 `EMPTY`）：说明如果当初插入过 `"user:42"`，探测链到 665 号槽就一定会落位，不可能跑到后面去——**立刻返回 `None`**！
   - 只有当 16 个槽全满（`empty_mask == 0`，全是别的指纹或 `DELETED` 墓碑）时，才按三角探测 `step += 16; idx = (idx + step) & 1023` 跳到下一组 16 槽继续扫（并在第 2 组后顺便检查 4 个 `stash_ctrl` 溢出槽）。在 65–70% 装载率下，**约 95% 的查询在第一组 16 字节里一步命中或终止**。

---

## 比特级压榨：编译期锁死 40 字节的 `RudisEntry`

一旦查表落到 `entries[i]`，结构体里每多出 1 字节都在乘以千万级放大——1,000 万 key 下哪怕无意多出 8 字节对齐填充，就会白白吃掉 80 MB 内存。Rudis 用编译期断言把核心结构体尺寸死死钉住（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`）；未来任何重构只要多引入 1 字节填充，代码直接拒绝编译：

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche 优化
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

留意第二行：`Option<CompactKey>` 依然是 **24 字节**而非 32 字节。这得益于 Rust 编译器的 **niche 优化**——由于 `CompactKey` 内部枚举标签并没有用满 256 个字节值，编译器直接借用一个未使用的标签值来表示 `Option::None`，零额外字节开销。

### `CompactKey`（24 字节）：内联 Key，同时内联 40-Bit 过期时间

在 Redis 和 Valkey 里，只要给 key 设置了 TTL（`EX` / `PX`），引擎就必须在另一张独立的 `expires` 哈希表里再插一条记录——多付一个桶指针、一个 key 指针和 8 字节时间戳，读写删除时还要多查一次哈希表。

Rudis 彻底取消了 `expires` 表，把过期截止时间直接嵌进 24 字节的 `CompactKey` 里：

- **不带 TTL 且长度 ≤23 字节的 key** 直接内联在 `Inline23([u8; 23])` + 1 字节枚举标签里：**0 堆分配、0 TTL 开销**。
- **带 TTL 且长度 ≤18 字节的 key** 走 `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`。尾部 5 字节存一个 **40-bit 毫秒级过期时间戳**（`pack_ttl_ms`，覆盖约 34.8 年，精确对齐 Redis 1 ms 过期精度）。像 `"session:9f82a1"` 加上 `EX 3600` 依然是 **0 堆分配、0 额外哈希表项**。
- **更长的 key** 退回 `Heap(Box<[u8]>)` 或 `HeapTtl(Box<[u8]>)`。其中 `HeapTtl` 把 8 字节纳秒时间戳直接前置在同一块堆内存头部，查找时一次缓存未命中就能把 key 字节和过期时间一起带回来。

### `CompactStr`（16 字节）：内联 + SWAR 5/6/7-Bit 压缩 + 惰性 `Bytes`

16 字节的 `RudisValue` 封装了 `CompactStr`（以及 Hash/List/Set/ZSet/Stream 和 NVMe `TieredPointer` 的带标签句柄）。为了在不拖慢 CPU 的前提下把字符串压到极致，`CompactStr` 按长度分成四档，并引入了 **SWAR（SIMD Within A Register，寄存器内并行）** 位压缩——利用无分支移位与掩码，在单个 64 位整数寄存器里一次打包或解包 8 个字节：

1. **原始内联（≤15 字节）**：任意二进制字节直接存进 `Inline15([u8; 15])`，0 堆分配。
2. **内联 6-bit / 5-bit ASCII 压缩（16–24 字节）**：现实里的短字符串（UUID 片段、JSON 键、数字串、短 ID）很少用到全部 256 个字节值。`CompactStr` 按每字符 5 或 6 bit 压缩进 `Packed6A/B`、`Packed5A/B`，**最长 24 字节直接塞进 16 字节栈句柄，0 堆分配**。
3. **SWAR 7-bit 堆压缩（`HeapPacked`）**：标准 ASCII 字节的最高位永远是 `0`——等于每 8 位里白白浪费了 1 位。对更长的 ASCII 字符串（`25..SHARE_MIN`），`pack7_u64` 用三次无分支移位掩码把 8 字节压成 7 字节。最关键的一步是 `heap_pack_pays` 会先检查 `alloc_class(packed_len(n)) < alloc_class(n)`。为什么？因为 **jemalloc** 这类分配器会把每次分配向上取整到固定的 **size class**（例如 32 B、48 B、64 B 等档位）。把 40 字节压成 35 字节省不下 1 字节内存，因为 40 B 和 35 B 都会落进 jemalloc 的 48 B bin，不值得付出解包 CPU；但把 36 字节压成 32 字节就能从 48 B bin 掉进 32 B bin，每个 key 实打实省下 16 字节！
4. **惰性 `Shared(Box<Bytes>)`**：`>= SHARE_MIN` 的大 value 采用引用计数共享，`GET` 与主从复制零拷贝。
5. **自适应 LZF 压缩（`HeapCompressed`）**：开启 `CONFIG SET string-compression yes`（或当内存压力达到 `>=80%` 由 `AUTOTUNE` 自动触发）后，对 `>= 256 B` 的字符串尝试标准 LZF 压缩，且**仅当压缩后至少节省 20% 并且落入更小的 jemalloc size class 时才存储压缩态**。不可压缩的随机二进制提前中止保持原始 `Heap`（0 膨胀），可压缩 JSON/HTML/日志内存直接节省 **40%–95%**，且 `CompactStr` 依然锁死 **16 字节**。

### 2 字节时钟同时服务 LRU 与 LFU（`src/table.rs:1821-1860`）

当内存触达 `maxmemory` 上限时，Redis 兼容服务会按 **LRU**（最近最少使用，记录*何时*访问）或 **LFU**（最不经常使用，按对数衰减记录*访问频次*）淘汰 key。Valkey 为每个对象留了 24-bit（3 字节）的淘汰时钟。

Rudis 在 `last_access` 里每条存活记录只花 **2 字节**（`u16`），并且让这 16 位无缝服务两套策略：
- **LRU 策略**下，`last_access[i]` 存 16-bit 粗粒度秒表（`lru_now().wrapping_sub(last)`，精确覆盖约 18.2 小时）；
- 切换到 **`*-lfu` 策略**（`LFU_ACTIVE = true`）后，同一份 2 字节原地切换为 Redis 风格拆分：高 8 位存上次衰减分钟（`mod 256`），低 8 位存对数计数器（初始 `LFU_INIT_VAL = 5`，衰减公式对齐 Redis 的 `LFUDecrAndReturn`）。

切换淘汰策略的额外内存成本是 **0 字节**。

---

## 内存实测：为何 1 KiB 省 15%，而 32 B 多花 5 字节

内存基准测试是最容易被“玩坏”的。例如 Redis 自带的 `DEBUG POPULATE` 会用同一个重复字节填满所有 value，这会让 Dragonfly 的 LZF 压缩把 1 KiB 数据压成寥寥几个字节，彻底扭曲对比结果。

我们用 `scripts/benchmark_memory.py`（8 线程，全部填充**不可压缩的随机二进制字节**）做了公平实测：

| 数据集 | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **1,000 万 key × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **100 万 key × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

这两行数字背后是一笔极其直观的分配器算术。

### 为什么 1 KiB 场景下 Rudis 每 key 比 Valkey 省 204 字节（−15.2%）

在 **1 KiB** 场景，Rudis 的占用是 **1,142 B/key**，而 Valkey 9.2 是 **1,346 B/key**——每个 key 实打实少花 **204 字节（−15.2%）**，距 Dragonfly 仅差 2.3%。

原因全在 jemalloc 的分档边界上：

```text
Valkey 9.2 (1,024 B value):
  [sds 头 (5–9 B)] + [1,024 B 数据] + ['\0' (1 B)] = ~1,034 B
  └── 刚好越过 jemalloc 1,024 B 边界！
      jemalloc 向上取整到 1,280 B bin ──► 每个 key 白白浪费 246 B！（另加 robj）

Rudis (1,024 B value):
  Box<[u8]> = 精确 1,024 B（无前缀头、无 '\0' 终止符）
  └── 严丝合缝落进 jemalloc 1,024 B bin ──► 0 B 分档浪费！
```

因为 Valkey 会给每个字符串套上 `sds` 头部（5–9 字节）与 C 风格 `\0` 终止符（外加独立的 `robj` 结构体），原本整齐的 1,024 字节被顶到了 `~1,034 B`——刚好跨过 jemalloc 1,024 B 门槛，被强行向上取整到 **1,280 字节 size class**，每个 key 凭空浪费 246 字节。而 Rudis 的裸 `Box<[u8]>` 不带任何头部和 `\0`，严丝合缝落进 1,024 B bin。

### 32 B 场景的逐字节账本

在 **32 B 随机二进制**场景下，Rudis `94.1 B/key` RSS（`used_memory` 为 `85.3 B/key`）的每一字节去向都清清楚楚：
- `40 B` — `RudisEntry`（`24 B` `CompactKey` + `16 B` `RudisValue`）
- `2 B` — `last_access` LRU/LFU 时钟
- `~4.5 B` — 约 65–70% 装载率摊薄后的 `ctrl` + `slot_idx`
- `~2.5 B` — `entries` arena 冗余空间
- `32 B` — 堆上 `Box<[u8]>`，正好落入 jemalloc 32 B bin
- `~13 B` — 目录数组、段头以及 jemalloc 页元数据

这比 Valkey 每 key 多花约 5 字节，但导入全部 1,000 万 key 仅需 **3.7–4.9 秒（Valkey 需 14.3 秒）**。

---

## 两个真实的生产级排障故事

没有任何内存架构能在第一次直面真实负载时全身而退。我们最宝贵的两次内存优化，都始于拒绝把“看起来有点怪”的数字当成正常抖动放过去。

### 故事 1：30% 偶发失败的 `unit/lazyfree` 背后竟是 3.5 MiB/条的泄漏

Redis 官方的 `unit/lazyfree` TCL 用例用来验证异步删除（`UNLINK`）是否真的把内存归还给了操作系统：用例先用一条包含 10 万参数的巨型 `SADD` 建一个大集合，再对它执行 `UNLINK`，最后断言服务端进程 RSS 显著下降。

连续好几周，`unit/lazyfree` 在 CI 里有大约 30% 的概率失败。最省事的做法本来是把锅甩给 jemalloc 后台衰减时序、然后把测试里的等待时间调长。但我们没有妥协，而是在 `UNLINK` 后立刻拉出了分配器统计——结果看到一个诡异现象：那 10 万元素的集合**确实已经彻底释放了**，但进程里却死死钉着 **3.5 MiB** 怎么都降不下去。

顺着分配调用栈一路追查，线索直指 `src/slowlog.rs`。因为那条 10 万参数的 `SADD` 执行耗时超过了慢日志阈值，触发了慢日志记录；而在记录函数里，代码先把全部 10 万个参数克隆进了 `Vec<Bytes>`，再按 Redis 的 31 参数展示上限调了一句 `argv.truncate(31)`——**忘了调用 `shrink_to_fit()`**。在 Rust 中，`Vec::truncate` 只会 drop 尾部元素并减小 `len`，**底层 `capacity` 纹丝不动**。于是每一条带巨量参数的慢命令，都在慢日志环形队列里拖着一块 3.5 MiB 的空壳数组容量，直到后面再进来 128 条新慢日志把它挤掉为止！

我们用三处精准改动彻底根治了问题：
1. 在克隆*之前*先截断 `argv`（`2819ba4`），让慢日志从源头就不会分配超过 31 个槽；
2. 在 lazyfree `UNLINK`/`FLUSH` 完成后主动刷新 jemalloc 的线程本地缓存（`thread.tcache.flush`，`df147da`），避免刚释放的页滞留在线程缓存里；
3. 将 jemalloc 页衰减参数调为 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`），让空闲页更快归还操作系统。

改完之后，`unit/lazyfree` 从 30% 偶发挂掉变为 **100% 稳定全绿**，这套 jemalloc 衰减调优还顺带把 1,000 万 key 稳态 RSS 压低了约 10%。

### 故事 2：消灭 `RawSegment` 分裂后的 150+ MiB `Vec` 倍增尖峰（`5326374`）

在 1,000 万 key 规模下，`RudisFlatTable` 会切出大约 **15,000 个独立的 `RawSegment`**，这意味着每个分段里哪怕一点点过度预分配，都会被乘以 15,000 倍。批量导入压测时，我们注意到进程峰值 RSS 远高于稳态 `used_memory`，尽管按条目算的账本严丝合缝。

逐行审计 `RawSegment::insert_at` 后，我们揪出了一个 Rust `Vec` 默认扩容策略带来的昂贵陷阱。当一个 `RawSegment` 涨到 ~896 个存活 key 并分裂成两个 ~448 key 的子段时，每个子段精打细算地调用 `reserve_entries_exact(448)`。听起来很节俭——直到**紧接着的下一条**插入落到这个子段里：`self.entries.push(entry)` 看到 `len == capacity == 448`，立刻触发 Rust `Vec` 标准的 **2× 倍增策略**，容量直接从 `448 → 896`！

就这一记 `push`，每个刚分裂完的子段瞬间凭空多分配了 **448 个空的 40 字节槽（每段白白浪费 ~18 KiB）**。在 1,000 万 key 导入期间乘以上万个分段，这一步倍增就烧掉了**超过 150 MiB** 的闲置内存。

我们把 `entries` 和 `last_access` 的 2× 倍增改成了有界的 **64 槽 `reserve_exact` 步进扩容**（每次只多申请 ~2.5 KiB，上限封顶为 `SEG_CAP + STASH_CAP`），同时把 `trim_step` 的空闲回收阈值从 12.5% 收紧到 6.25%。改完后，批量导入的倍增尖峰彻底消失，1,000 万 × 32 B 稳态 RSS 稳稳落在 **94.1 B/key**（`used_memory` **85.3 B/key**），全量导入耗时保持 **4.9 s**、吞吐零回退。

---

## 小结

内存优化归根结底是对 CPU 缓存行与分配器 size class 的敬畏，以及绝不把任何“看起来像偶发抖动”的测试失败轻易放过。可扩展哈希消灭了全局 rehash 停顿，把 3 字节 SIMD 探测元数据与稠密 40 字节 `entries` arena 解耦既保住了查询速度又免去了位移复杂度，内联 40-bit TTL 干掉了 `expires` 哈希表，裸 `Box<[u8]>` 让我们在 1 KiB 场景比 Valkey 少用 15.2% 内存。

下一篇[第 3 篇](03-forkless-persistence-and-3x-full-sync.md)我们走出内存，看持久化和主从复制：Rudis 如何在零 `fork()` 下生成时间点一致的 RDB、如何把全量同步提速 **3.14×** 到 594 MB/s，以及为什么纯内存 `Vec<u8>` 无盘缓冲反而比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。
