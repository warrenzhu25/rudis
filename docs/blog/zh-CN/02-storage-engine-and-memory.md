> **语言：** [English](../02-storage-engine-and-memory.md) | **中文**

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

---

## 1. 背景：每 Key 字节数既是云账单，也是延迟预算

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便吞吐领先竞品 2×，如果存 100M key 要多烧 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题很少在 5 s 微基准里露头——它们会伪装成凌晨三点的 **RSS**（Resident Set Size，进程实际占用的物理内存）缓慢爬升、全表 **rehash**（哈希表扩容搬迁）的长尾抖动，或一个藏着 3.5 MiB 泄漏的 CI 偶发失败。

内存布局同样是**速度**问题。L1 缓存命中仅 ~1 ns，而未命中访问主存 DRAM 需要 50–100 ns。哈希表每沿着堆指针多跳一次，CPU 就要停下来再等一条 64 字节缓存行。压紧元数据、保持查找路径连续，就能同时赢下内存与吞吐。

设计单分片哈希表（`src/table.rs:2604`）时，我们在三条路线中权衡：照搬 Valkey 链式 `dict`、复刻 Dragonfly 基于桶内位移（displacement）的 **`DashTable`**（分段式哈希表），或结合 Rust 所有权与无 `fork()` 快照打造解耦混合结构 **`RudisFlatTable`**（Rudis 自研的单分片平铺哈希表）：

| 对比维度 | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **扩容机制** | 全局 2× 倍增（`ht[0]` → `ht[1]` 渐进式 rehash） | 可扩展哈希：单段分裂（~48 KiB） | 可扩展哈希：单个 1,024 槽叶分段分裂（~48 KiB）+ buddy 自动合并 |
| **冲突与探测** | 堆分配链表指针跳转（`dictEntry*`） | 2-choice 14 槽桶 + 类 Cuckoo **displacement 位移** + 4 stash 桶 | **16 字节 SwissTable SIMD** 线性组探测 + 4 stash 槽（零位移） |
| **条目存放** | 独立堆分配 `dictEntry` + `robj` + `sds` | 直接**内联**在桶槽位里 | **探测与存储解耦**：3 B 探测元数据 + 稠密 `entries` arena |
| **空槽内存成本** | 8 B 桶指针 + 分配器碎片 | 整个桶槽宽度（~16–24 B） | **仅 3 B**（1 B 指纹 + 2 B 下标） |
| **快照遍历** | 链表指针跳转 + OS `fork()` | 跨段扫描稀疏桶槽 | **连续遍历条目数组**（天然跳过空哈希槽） |

经典链式哈希表要交两笔重税：`bucket -> dictEntry -> sds -> robj -> sds`（链表节点、字符串头与对象包装层）的多层指针跳转摧毁缓存局部性，全局倍增扩容期间 `ht[0]` 与 `ht[1]` 同时驻留拉高内存峰值。

---

## 2. 架构与数据结构：`RudisFlatTable` 与 40 字节 `RudisEntry`

### 2.1 可扩展哈希：告别全局 Rehash

Rudis 与 Dragonfly 一样采用**可扩展哈希（Extendible Hashing）**两级索引：
- 顶层小**目录数组 `directory`**（长度 $2^{\text{global\_depth}}$），由哈希高位索引；
- 容量封顶的叶节点小表 **`RawSegment`**（每段 ~48 KiB，恰好待在 L1/L2 缓存里）。

相邻目录项可共享同一个 `RawSegment`；当分段填满（约 ~896 存活 key）时，仅分配**一个**兄弟 `RawSegment`，将两者 `local_depth` 加 1，只拆分这 ~896 个 key 并更新目录指针：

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

仅当 `local_depth == global_depth` 时顶层 `directory` 才翻倍（只是极小的指针数组）。每次分裂微秒级完成，彻底消除全局停顿。

### 2.2 解耦 `RawSegment` 与 `GET "user:42"` 逐比特推演

与 Dragonfly 将条目内联在 14 槽桶里做位移不同，Rudis 在每个 **`RawSegment`**（固定容量的叶节点小表，含 1,024 主槽与 4 个溢出 stash 槽）中将**探测元数据与数据本体彻底解耦**：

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

*（将 `ctrl[0..16]` 镜像复制到 `ctrl[1024..1040]`，让任意偏移 `0..1023` 的 16 字节 **SIMD**——单指令多数据向量指令——读取零回绕分支。）*

这一刀解耦换来四个复利收益：
1. **零位移复杂度**：插入从不搬迁已有 key，最坏写入延迟可预测，用户态写时复制（CoW）快照游标极简。
2. **空哈希槽仅花 3 B 而非 42 B**：探测层可运行在舒适的 **65–70% 装载率**（平均仅 ~1.05 组 SIMD 探测），同时 40 B `entries` **arena**（稠密连续的存活条目数组）保持 **~95% 稠密**（借助 `holes` 位图 O(1) 复用已删空位）。
3. **缓存友好 SIMD 探测**：单次 L1 读出 16 个 1 字节指纹（`ctrl`），仅在 7-bit H2 指纹命中时才读 40 B **`RudisEntry`**（单条键值记录）。
4. **连续快照遍历**：`BGSAVE`/`FULLRESYNC`/`SCAN` 直接线性扫稠密 `entries`，不追链表也不跳空桶。

对照源码（`src/table.rs:2295-2340, 2777-2895`）推演一次 **`GET "user:42"`**（设 `global_depth = 3`、`dir_mask = 7`、混合哈希 `h = 0x5A00_0000_0000_1694`）：

```text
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

1. **定位分段**：`self.directory[5]` → `&self.segments[3]`。
2. **2 条指令完成 16 路 SIMD 筛选（`pcmpeqb` + `pmovmskb`）**：一次性把 `seg.ctrl[660..676]` 读入 128 位 XMM 寄存器，与 `0x2D` 并行比对：
   ```text
   组内偏移:   0    1    2    3    4    5    6    7    8    9   10   11   12   13   14   15
   实际槽号: 660  661  662  663  664  665  666  667  668  669  670  671  672  673  674  675
   ctrl 值: [0x11,0x7A,0x80,0x2D,0x05,0xFF,0xFF,0x19,0x2D,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF]
                             ^^^^                     ^^^^
                         指纹命中！               指纹命中！(1/128 偶发碰撞)
   ```
   `match_mask` 仅第 3、8 位为 1，**瞬间排除 14/16 槽**，完全不碰 `slot_idx` 与 `entries`。
3. **验证稠密 Arena**：`trailing_zeros()` → `offset = 3` → `slot = 663` → `arena_i = seg.slot_idx[663] = 412`。核对 `seg.entries[412].key == "user:42"`，命中即原地更新 `seg.last_access[412]` 并返回。
4. **遇 `EMPTY` 立即终止**：若候选均未匹配且 `empty_mask != 0`（665 号槽为 `0xFF`），直接返回 `None`。在 65–70% 装载率下，**约 95% 查询在第一组 16 字节内一步结束**。

### 2.3 编译期锁死 40 字节的 `RudisEntry`

在 10M key 规模下，8 字节意外填充就会多吃 80 MB 内存。Rudis 用编译期断言锁死核心尺寸（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`）：

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche 优化
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

*（Rust 的 **niche 优化**会复用类型内部未使用的比特模式来表示 `Option::None`，因此 `Option<CompactKey>` 不多占 1 字节。）*

- **`CompactKey`（24 B，内联 TTL 的键结构）**：Redis/Valkey 为带过期时间的键单独维护一张 `expires` 哈希表，Rudis 直接把过期时间嵌进键本身：
  - 不带 TTL 且 `<= 23 B` 的 key 内联于 `Inline23([u8; 23])`（0 堆分配）；
  - 带 TTL 且 `<= 18 B` 的 key 走 `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`——尾部 5 B 存 **40-bit 毫秒级过期时间戳**（覆盖约 34.8 年，1 ms 精度），依然 0 堆分配；
  - 更长 key 退回 `Heap` / `HeapTtl`（将 8 B 截止时间前置在同一堆块头部，一次缓存未命中同时取回 key 与 TTL）。
- **`CompactStr`（16 B，位压缩字符串值结构）**：任意二进制 `<= 15 B` 直接内联，受限 ASCII/十六进制最长内联至 30 B（详见[第 3 篇](03-collection-data-structures-and-memory-packing.md)），跨 jemalloc 分档时触发 **SWAR**（寄存器内并行位打包，用普通 64 位整数位移打包多字节）堆压缩，`>= 256 B` 惰性晋升为 `Shared(Box<Bytes>)` 实现零拷贝 `GET`/复制，并支持可选**自适应 LZF**（快速无损压缩，内存 `>= 80%` 时 `AUTOTUNE` 可自动开启，JSON/日志省 40%–95%）。
- **2 字节双模 LRU/LFU 时钟（`src/table.rs:1821-1860`）**：`last_access: Vec<u16>` 仅花 2 B（Valkey 需 3 B），原地切换 16-bit **LRU**（最近最少使用）秒表（约 18.2 h）或 Redis 风格高 8 位分钟 + 低 8 位对数 **LFU**（最不经常使用）计数器（`LFU_INIT_VAL = 5`），切换零额外内存。

---

## 3. 瓶颈与优化：分配器分档边界与 Buddy 自动合并

### 3.1 为什么 1 KiB 场景比 Valkey 省 204 B/key（−15.2%）

真实 RSS 往往由 **jemalloc 分档（size class）** 决定：内存分配器会把每次堆申请向上取整到固定规格的档位（如 32 B、48 B、1,024 B、1,280 B），只要多出 1 字节就会白白浪费整个尾部。在 **1 KiB** 随机二进制场景下，Rudis 为 **1,142 B/key**，Valkey 9.2 为 **1,346 B/key**（−15.2%）：

```text
Valkey 9.2 (1,024 B value):
  [sds 头 (5–9 B)] + [1,024 B 数据] + ['\0' (1 B)] = ~1,034 B
  └── 刚好越过 jemalloc 1,024 B 边界！
      jemalloc 向上取整到 1,280 B bin ──► 每个 key 白白浪费 246 B！（另加 robj）

Rudis (1,024 B value):
  Box<[u8]> = 精确 1,024 B（无前缀头、无 '\0' 终止符）
  └── 严丝合缝落进 jemalloc 1,024 B bin ──► 0 B 分档浪费！
```

我们在判断堆压缩是否划算的函数（`CompactStr::heap_pack_pays`）中贯彻同样纪律：把 40 B 压成 35 B 省不下 1 字节（都落入 jemalloc 48 B bin），故跳过压缩省 CPU；把 36 B 压成 32 B 能从 48 B bin 掉进 32 B bin，每 key 实省 16 B。

### 3.2 Buddy 自动合并与空闲紧缩

大规模删除后，一对相邻的兄弟分段（buddy segments）合计条目降至 `<= 256`（远低于 ~896 分裂线防止反复抖动）时，后台收缩步骤（`shrink_step`）自动将其合并回收。

---

## 4. 深度工程教训

### 教训 1：30% 偶发失败的 `unit/lazyfree` 背后藏着 3.5 MiB/条 `slowlog` 泄漏

Redis 官方 `unit/lazyfree` TCL 用例先用一条 100K 参数的 `SADD` 建大集合，再调用 `UNLINK`（异步后台删除）并断言 RSS 显著下降。连续数周它在 CI 中有 ~30% 失败率。我们没有调大 sleep 糊弄过去，而是在 `UNLINK` 后拉出分配器统计：100K 集合确实已释放，却有 **3.5 MiB 永久钉在进程里**。

追查调用栈直指 `src/slowlog.rs`（记录超时慢命令的环形缓冲）：那条巨型 `SADD` 触发了慢日志，记录函数先把全部 100K 参数克隆进 `Vec<Bytes>`，再调用 `argv.truncate(31)`——**忘了缩容**。Rust 的 `Vec::truncate` 只降 `len` 不降 `capacity`，导致每条大参数慢命令都在慢日志环形队列里拖着 3.5 MiB 空壳容量，直到被 128 条新慢日志挤掉。

三处精准改动彻底根治：
1. 克隆*之前*先截断 `argv`（`2819ba4`），源头不超过 31 槽；
2. lazyfree `UNLINK`/`FLUSH` 后主动刷新 jemalloc 线程缓存（`thread.tcache.flush`，`df147da`）；
3. 调整 jemalloc 归还空闲页的衰减计时器 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`），顺带把 10M key 稳态 RSS 压低 ~10%。

### 教训 2：消灭 `RawSegment` 分裂后 150+ MiB 的 `Vec` 倍增尖峰（`5326374`）

10M key 规模下 `RudisFlatTable` 有 ~15,000 个独立 `RawSegment`，任何单段过度分配都会被放大 15,000×。批量导入时我们发现峰值 RSS 远高于稳态 `used_memory`。

审计分段插入逻辑（`RawSegment::insert_at`）揪出了 Rust `Vec` 默认倍增陷阱：分段从 ~896 key 分裂成两个 ~448 key 子段后，子段恰好按 448 槽精确预留容量。紧接着**下一条** `self.entries.push(entry)` 看到 `len == capacity == 448`，立刻触发 **2× 倍增**，容量瞬间跳到 `896`——每段白白多分配 **448 个空 40 B 槽（~18 KiB/段）**，全表烧掉 **150+ MiB**！

改为有界 **64 槽 `reserve_exact` 步进扩容**（后续在[第 3 篇](03-collection-data-structures-and-memory-packing.md)进一步升级为 jemalloc 分档精确对齐）并把空闲回收（`trim_step`）阈值从 12.5% 收紧到 6.25% 后，倍增尖峰彻底消失，10M key 导入耗时仍稳定在 **4.9 s**。

---

## 5. 基准测试、坦诚权衡与复现

使用 `scripts/benchmark_memory.py`（8 线程，填充**不可压缩随机二进制字节**，避开 `DEBUG POPULATE` 用全同占位符扭曲压缩对比）：

| 数据集 | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v1.39 (B/key) | vs. Valkey |
|---|---:|---:|---:|---:|
| **10M × 32 B** | **94.1** | 89.0 | **87.0** | +5.7% |
| **1M × 1 KiB** | **1.14K** | 1.35K | **1.12K** | **−15.2%** |

*（进程总 RSS：10M × 32 B 为 Rudis 0.90 GiB、Valkey 0.85 GiB、Dragonfly 0.87 GiB；1M × 1 KiB 为 Rudis 1.09 GiB、Valkey 1.27 GiB、Dragonfly 1.10 GiB。1 KiB 精确单键均值为 1,142 vs. 1,346 vs. 1,116 B/key。）*

### 坦诚权衡：32 B 场景的逐字节账本

32 B 随机二进制下 `94.1 B/key` RSS（`used_memory` `85.3 B/key`）的精确拆解：
- `40 B` — `RudisEntry`（`24 B` `CompactKey` + `16 B` `RudisValue`）
- `2 B` — `last_access` LRU/LFU 时钟
- `~4.5 B` — 65–70% 装载率摊薄后的 `ctrl` + `slot_idx`
- `~2.5 B` — `entries` arena 冗余
- `32 B` — 堆上 `Box<[u8]>`（精确落入 jemalloc 32 B bin）
- `~13 B` — 目录数组、段头与 jemalloc 页元数据

Dragonfly 的内联 DashTable 在极小 32 B 不可压缩值上仍领先 ~7 B/key；作为回报，Rudis 导入 10M key 仅需 **3.7–4.9 s（Valkey 需 14.3 s，快 2.92×–3.86×）**，并在 1 KiB 场景比 Valkey 省 **15.2%**（204 B/key）。

### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_memory.py
```

---

*上一篇：[第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh](01-thread-per-core-and-io-uring.md) · [返回系列目录](README.md) · 下一篇：[第 3 篇：集合数据结构、位压缩小字符串与原生扩展](03-collection-data-structures-and-memory-packing.md)*
