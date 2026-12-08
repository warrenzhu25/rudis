> **语言：** [English](../14-collection-data-structures-and-memory-packing.md) | **中文**

# 第 14 篇：集合数据结构、位压缩小字符串与极致内存紧缩实战

*《[Rudis 内部原理](README.md)》系列第 14 篇。*

在[第 2 篇](02-storage-engine-and-memory.md)里，我们拆解了 `RudisFlatTable` 如何靠可扩展哈希和编译期锁死的 40 字节 `RudisEntry` 让顶层键空间既快又省内存。但真实生产环境远不止 `GET` 和 `SET`：业务缓存和队列里塞满了**小字符串**（UUID、十六进制摘要、短 Token）、带字段级 TTL 的 **Hash**、当作有界队列使用的 **List**、**Set** 以及撑起排行榜与限流器的 **Sorted Set（ZSet）**——还有横跨其上的**阻塞弹出**与 **`SORT`**。

每一种集合数据结构，本质上都是在两股相反的力量之间走钢丝：
1. **小对象密度**：面对数千万个 10 字段 Hash、20 元素 List 或 64 字节字符串，哪怕多套一层 `Box`、多一次 `Vec` 2× 倍增，或者踩中 jemalloc size class 边界，都会悄无声息地让内存账单暴涨 20–50%。
2. **大集合扩展性**：当单个 Hash、Set 或 ZSet 膨胀到几十万成员时，`HSET`、`SPOP`、`ZADD` 绝不能退化成 `O(N)` 的延迟悬崖。

这一篇我们把 Rudis 的字符串位压缩与五大集合数据结构逐一拆到源码级，结合 `/proc/<pid>/smaps_rollup` 实测 ΔPSS 数据正面对比 **Valkey 9.2.0** 与 **Dragonfly v2.1**，并在文末坦诚剖析 Valkey 的 `listpack` + `kvobj` 至今依然领先的原因与取舍。

---

## 1. 小字符串位压缩与分段内存对齐（`src/compact.rs`、`src/table.rs`）

`RudisValue`（`src/table.rs:1381`）在编译期被严格锁死在 **16 字节**（`src/table.rs:1405`），与 `CompactStr`（`src/compact.rs:713`，`src/compact.rs:858` 断言 16 字节）严丝合缝。加上 24 字节的 `CompactKey`（`src/compact.rs:61-85`），`RudisFlatTable` 中每条记录恰好占 40 字节。

早期版本里，超过 17 字节 ASCII 的字符串就会退化到堆上的 `Box<[u8]>`，导致 64 字节字符串场景下 Rudis 达到 **137.9–139.4 B/key**，落后于 Valkey 9.2 的 **117.0 B/key** 与 Dragonfly v2.1 的 **119.1 B/key**。在不把 `RudisValue` 撑破 16 字节的前提下填平这段差距，靠的是两把手术刀：**`CompactStr` 多字母表位压缩**，以及 **`RawSegment::grow_arena` jemalloc size class 对齐**。

### 1.1 `CompactStr` 的多层内联与堆上位压缩

16 字节枚举里去掉 1 字节判别标签还剩 15 字节可用负载；能**零堆分配直接内联**多少字符，取决于字符集宽度：

| 内部变体 | 长度范围 | 位宽 | 字符集与编码说明 | 堆分配 |
| :--- | :--- | :--- | :--- | :--- |
| `Inline` / `Inline15` | `0..=15 B` | 8-bit | 任意二进制字节 | **0 B** |
| `Packed` / `Packed17` | `16..=17 B` | 7-bit | 全 ASCII（`0x00..=0x7F`），SWAR `pack7_u64` / `unpack7_u64`（`src/compact.rs:871-883`） | **0 B** |
| `Packed6A18..20` / `Packed6B18..20` | `18..=20 B` | 6-bit | 两套 64 字符表：`ALPHABET_6A`（字母数字 + `:-`）与 `ALPHABET_6B`（字母数字 + `_.`）（`src/compact.rs:389-390`） | **0 B** |
| `Packed5A21..24` / `Packed5B21..24` | `21..=24 B` | 5-bit | 两套 32 字符表：`ALPHABET_5A`（十六进制、ISO 时间戳与常用符）与 `ALPHABET_5B`（小写字母 + `:-_./ `）（`src/compact.rs:391-392`） | **0 B** |
| `Packed4_25..30` | `25..=30 B` | 4-bit | 小写十六进制 `0-9a-f`（`ALPHABET_4`，`STR_MAX_PACKED_CAP = 30`，`src/compact.rs:387, 393`） | **0 B** |
| `HeapPacked4` / `5A` / `5B` / `6A` / `6B` / `HeapPacked`（7-bit） | `25..=255 B` | 4 / 5 / 6 / 7-bit | 仅在压缩后落入**更小一级 jemalloc size class** 时才启用（`try_pack_heap_small`，`src/compact.rs:911-976`） | 紧凑压缩 `Box<[u8]>` |
| `HeapCompressed` | `256 B..=16 MiB` | 自适应 LZF | 可选（`CONFIG SET string-compression yes` 或内存吃紧时由 `AUTOTUNE` 开启）；仅当节省 `>= 20%` **且**跨过 jemalloc size class 才存储（`src/compact.rs:787-856`） | `[clen: u32][lzf...]` |
| `Heap` / `Shared` | 任意 / `>= 256 B` | 8-bit 原始 | `Shared(Box<Bytes>)` 在首次读取时原地晋升（`SHARE_MIN = 256`），实现零拷贝跨分片 `GET` | 原始字节 |

为了让位压缩只省内存不拖慢热路径，我们在读写两侧各做了一处关键优化：
- **零分配原地覆写（`try_overwrite_in_place`，`src/compact.rs:1870-1935`）**：当 `SET` 覆盖已有 `Heap` 或 `HeapPacked*` 且新值长度相同、字符集兼容时，直接原地重打包写回原堆块，零 `malloc`、零 `free`。
- **直写 RESP 输出缓冲（`write_resp_bulk`，`src/compact.rs:1341-1363`）**：`GET` 命中 `HeapPacked*` 时直接写出 `$<len>\r\n` 并将解码字节写入连接发送缓冲区，不经过任何临时 `Vec<u8>` 或 `Bytes`。

### 1.2 `RawSegment::grow_arena` 消除分段内部取整浪费

每个 `RawSegment` 用稠密 `Vec<RudisEntry>` 存放 40 字节条目。过去按固定步长扩容时，经常向 jemalloc 申请尴尬的字节数（例如 25,000 B），被 jemalloc 向上取整到 28 KiB 或 32 KiB——导致**每个 segment 白白浪费高达 8 KiB 的不可用尾部空洞**。

`RawSegment::grow_arena`（`src/table.rs:2111-2136`）现在会把目标字节数直接对齐到 jemalloc 的精确 size class（512 B / 2 KiB / 4 KiB / 8 KiB 阶梯），再除以 `size_of::<RudisEntry>()`（40）调用 `reserve_exact`。jemalloc 给出的每一字节都能装条目，同时显著减少了写入阶段的扩容次数。

### 1.3 Issue `#5` 优化后小字符串 ΔPSS 实测

测试环境：32 物理核 Linux VM，500,000 个 key，4 分片，等待 jemalloc dirty-page decay 后采集 `/proc/<pid>/smaps_rollup` ΔPSS：

| 负载（500K keys） | Rudis（`#5` 后） | Valkey 9.2.0 | Dragonfly v2.1 | 说明 |
| :--- | ---: | ---: | ---: | :--- |
| **15 B ASCII** | **69.6 B/key** | — | — | 100% 内联（`Inline15`），零堆分配 |
| **30 B hex** | **69.4 B/key** | — | — | 100% 内联（`Packed4_30`），**零堆分配** |
| **32 B hex** | **86.0 B/key** | — | — | `HeapPacked4`（16 B 堆档位，而非 32 B） |
| **48 B ASCII** | **102.9 B/key** | 101.9 B/key | — | 基本打平 Valkey 9.2（仅差 1.0 B/key） |
| **64 B ASCII** | **117.9 B/key** | 116.7 B/key | 119.1 B/key | 较优化前 139.4 B/key 下降 **15.4%**；打平 Valkey，优于 Dragonfly |
| **64 B hex** | **102.5 B/key** | 116.7 B/key | — | `HeapPacked4`（32 B 堆档位），**比 Valkey 省 14.2 B/key** |

---

## 2. Hash：`SmallHash` → 基于 `PageStore` 的 `PackedHash`（`src/smallhash.rs`、`src/packedhash.rs`、`src/table/hash.rs`）

Hash 采用两层存储，晋升阈值遵循 Redis/Valkey 配置 `hash-max-listpack-entries`（默认 **512**，`src/connection/mod.rs:2559`）与 `hash-max-listpack-value`（默认 **64 B**，`src/connection/mod.rs:2561`）：

1. **小 Hash 层 — `RudisValue::SmallHash(SmallHash)`（`src/smallhash.rs:86`）**：
   `SmallHash` 仅持有一个 8 字节 `NonNull<u8>`，指向单次精确分配的连续堆块：`[count: u32][len: u32][pairs...]`，每对键值按 `[varint flen][field][varint vlen][value]` 紧挨排布。把 `count` 与 `len` 放进分配头后，省掉了额外的 32 字节 `Box<Vec<...>>` 包装和一次指针跳转；一个 5 字节 field + 5 字节 value 总共只占 **12 字节**。
2. **大 Hash 层 — `RudisValue::Hash(Box<RudisHashMap>)`（`src/table.rs:7, 1385`）**：
   `RudisHashMap` 即 `PackedHash`（`src/packedhash.rs:60`），将 `[varint flen][field][value]` 打包进 4 KiB 的 `PageStore` 页中（`src/pagestore.rs:21`），由 `hashbrown::HashTable<H>` 存放 4 字节 `u32` 句柄（`page << 12 | offset`，超过 $2^{20}$ 页时自动一次性升级为 `u64`）。第 0 页直接内联在 `PageStore` 结构体里（`src/pagestore.rs:138`），避免中等 Hash 多跳一次页表。等长 `HSET` 更新直接原地覆写；当某页超过一半被删除标记为 dead（varint 最低位）时，`PageStore::compact` 原地前移存活条目并重指哈希桶。

### 字段级 TTL（`HEXPIRE`）与零分配 `HGETALL`

- **不用则零开销（`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`，`src/table/hash.rs:344`）**：字段过期时间存放在独立的稀疏侧表 `hash_field_expires: HashMap<Bytes, HashMap<Bytes, Instant>>`（`src/table.rs:3583`）中。未设置字段 TTL 的 Hash 不付任何额外字段内存，读取路径只需一次 `self.hash_field_expires.is_empty()` 分支即可跳过；过期字段通过惰性清理 + 后台主动清理回收，并完整触发 `hexpired` 与 `del` 键空间通知（`src/table/hash.rs:329-342`）。
- **零分配 `HGETALL`（`write_hgetall_resp`，`src/table/hash.rs:1219-1280`）**：旧实现返回 10 字段 Hash 时，需要分配 1 个 `Vec` + 20 个 field/value `Bytes` 拷贝 + 格式化临时缓冲——**单次 `HGETALL` 产生 41 次堆分配**。`write_hgetall_resp` 直接把 `SmallHash` 或 `PackedHash` 中的 `&[u8]` 切片流式写入 RESP 发送缓冲，实现**零堆分配**。

| 引擎 | 小 Hash | 大 Hash | 100K × 10 字段 ΔPSS |
| :--- | :--- | :--- | ---: |
| **Valkey 9.2.0** | `listpack`（内联整数编码） | `dict`（链式哈希表） | **47.1 MB**（1.21×） |
| **Dragonfly v2.1** | `listpack` | `DenseSet`（开放寻址） | 51.9 MB（1.33×） |
| **Rudis 0.1.0** | `SmallHash`（单次精确分配） | `PackedHash`（`PageStore` + 4 B 句柄） | 53.2 MB（1.36×） |

---

## 3. List：`PackedList` 与 `SmallCollectionArena`（`src/packedlist.rs`、`src/table/list.rs`、`src/allocator.rs`）

如果直接用 Rust 的 `VecDeque<Bytes>`，无论元素多短每个句柄都要花 32 字节。`PackedList`（`src/packedlist.rs:367`）采用类似 Redis `quicklist` 的分块字节双端队列 `VecDeque<Chunk>`，同时针对 jemalloc size class 和大元素零拷贝做了专门调优：

```text
PackedList { chunks: VecDeque<Chunk>, len: usize }
  ├── Chunk::Packed(Vec<u8>)   // <= 63 B 短元素，最大 4,092 B 负载 + 4 B 头 = 精确 4,096 B
  │     [count: u16][head: u16][ ... 头部预留空隙 ... ][len][bytes][rev_len][len][bytes][rev_len]
  │                                                    ▲ buf[head..]
  └── Chunk::Big(Bytes)        // > 63 B 长元素：直接零拷贝共享 Bytes
```

- **块内双向字节队列**：每条打包元素编码为 `[varint len][bytes][reversed varint len]`（`src/packedlist.rs:68-130`），两端均可 O(1) 遍历。`RPUSH` 往尾部追加；`LPUSH` 往 `head` 之前的空隙写入，空隙用完才整体挪动一次，避免每次头插都 `memmove` 整块；`LPOP` 只需前移 `head`。
- **精确卡齐 4 KiB 档位（`CHUNK_MAX = 4096 - 4`，`src/packedlist.rs:33`）**：把 4 字节 `[count: u16][head: u16]` 塞进 `Vec<u8>` 头部后，`Chunk::Packed` 本体保持 24 字节（无需 `Box` 即可与 `Bytes` 并列放进 32 字节 `Chunk` 枚举），满块正好 **4,096 字节**（避免跨进 5,120 B jemalloc 档位浪费 20%）。超过 `PACK_MAX = 63 B`（`src/packedlist.rs:29`）的元素独占零拷贝 `Bytes` 块。
- **批量精确预分配（`reserve_for_back` / `reserve_for_front`，`src/packedlist.rs:411-418`）**：当 `RPUSH`/`LPUSH`（`src/table/list.rs:73, 162`）向空 List 写入单块放得下的一批元素时，一次性按精确字节长度分配，消除 `VecDeque` 富余容量和渐进扩容。
- **每分片对象回收池（`SmallCollectionArena`，`src/allocator.rs:374-478`）**：当 `LPOP`/`RPOP`/`LMOVE`（`src/table/list.rs:426-1098`）清空一个 List 时，`PackedList` 外壳（以及 `SmallSetEntry` `Vec` 和 `<= 4 KiB` 的 `PackedZSet` 缓冲）会回收到本分片线程私有的 `SmallCollectionArena`，避免高频队列场景反复撞击分配器。

**横向对比**：在 50K×20 List 基准测试中，Valkey `quicklist` 为 **38.7 MB（1.25×）**，Dragonfly `QList` 为 **51.9 MB（1.68×）**，而 Rudis `PackedList` 达到 **48.3 MB（1.56×）**——**比 Dragonfly v2.1 省 7.0%**。

---

## 4. Set：`SmallSetEntry` → `Box<PackedSet>`（`src/table.rs`、`src/table/set.rs`、`src/packedset.rs`）

Set 在 `SMALL_SET_LIMIT = 64`（`src/table.rs:629`）处切换编码：

```rust
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),               // <= 64 成员：{ hash: u64, member: CompactKey }
    Full(Box<crate::packedset::PackedSet>),  // > 64 成员：加 Box 将 RudisSet 枚举压在 24 B
}
```

两个关键工程细节：
1. **为何必须给 `Full` 套 `Box`（`src/table.rs:640-642`）**：Rust 枚举大小由最大变体决定。若不加 `Box`，每个只有 3 个元素的小 Set 也要背负完整的 `size_of::<PackedSet>()` 内联空间；套上 `Box` 后，`RudisSet` 本体牢牢锁在 **24 字节**。
2. **小 Set 哈希预过滤与大 Set 游标式 `SPOP`**：
   - `Small` 中缓存 64 位 `hash`，`SADD` / `SISMEMBER` / `SINTER`（`src/table/set.rs:8, 443`）线性扫描时先比对一次 `u64` 整数，绝大部分不匹配项根本不碰成员字节。
   - `Full` 使用 `PackedSet`（`src/packedset.rs:24`），与 Dragonfly `DenseSet` 思路相近：成员打包进 `PageStore`，哈希表桶直接存 4 字节 `u32` 句柄。压测中我们曾发现用 `SPOP 200` 排空 20 万成员 Set 会把同核其他客户端的 p99 拉到 **1.5 ms**——根因是每次 `SPOP` 都从 0 号桶重头扫过已经挖空的前半张表。引入持久化的 `pop_cursor`（`src/packedset.rs:30, 108-120`）后，整个排空过程大约只扫描哈希表一遍。

**横向对比**：Valkey 采用三层结构（`intset` → `listpack` → `dict`），Dragonfly 采用 `IntSet` → `DenseSet`。Rudis 目前没有单独的纯整数 `IntSet` 特化，在纯整数 Set 场景下牺牲了一点密度，换取 `SINTER`/`SRANDMEMBER`/`SPOP` 路径的简洁统一。

---

## 5. Sorted Set（ZSet）：`PackedZSet` → `Box<ZIndex>`（`src/packedzset.rs`、`src/zindex.rs`、`src/table/zset.rs`）

Sorted Set 是最容易吃内存的结构——如果把成员在哈希表和有序树/跳表里各存一份，内存和分配次数会直接翻倍。Rudis 同样采用两层设计（`src/table.rs:165-177`）：

### 5.1 小 ZSet 层 — `PackedZSet`（`src/packedzset.rs:73`）

在 `SMALL_ZSET_LIMIT = 128` 且单成员 `<= SMALL_ZSET_MAX_VALUE = 64 B`（`src/table.rs:165-169`，对齐 Redis/Valkey 默认值）以内，整个 ZSet 压进一块按 `(OrderedScore(score), member)` 严格升序排列的连续字节缓冲：

```text
entry := [score: 8 B f64 LE][mlen: varint][member: mlen bytes]
```

此前 `RudisZSet::Small` 使用 `Vec<(OrderedScore, CompactKey)>`（每元素 32 B + 2 的幂次富余 = 20 元素占 1,024 B）。换成 `PackedZSet` 后，20 个 16 字节成员总共只占 **500 字节**（正好落入 512 B jemalloc 档位）；同时将 `RudisZSet::Full(Box<ZIndex>)` 装箱，让 `Small` 枚举从 ~256 B 降回 **32 字节**。两项改动合计把 50K×20 ZSet ΔPSS 从 **48.0 MB（2.06×）** 砍到 **34.3 MB（1.47×）**，直降 **−28.5%**，与 Dragonfly v2.1 的 **33.9 MB（1.45×）** 基本持平。

### 5.2 大 ZSet 层 — 单拷贝 `ZIndex`（`src/zindex.rs:52`）

超过阈值后晋升为 `Box<ZIndex>`：

- **成员全表只存一份**：每条 `(score, member)` 作为 `[score: 8 B f64 LE][member bytes]` 存在 `PageStore<H>` 中，5 字节成员仅占 14 字节页空间。
- **两套轻量 4 字节 `u32` 句柄索引**：
  1. `dict: hashbrown::HashTable<H>`：O(1) 完成 `ZSCORE` 与存在性判断。
  2. `runs: VecDeque<VecDeque<H>>`：两级有序句柄段双端队列（每段上限 `CHUNK_MAX = 127`，`src/zindex.rs:34`，预分配 128 个 `u32` = 精确 **512 B** jemalloc 档位）。
- **全操作友好（`src/table/zset.rs:408-990`）**：
  - `ZADD` 更新分数直接原地改写 8 字节 `f64`，仅挪动 4 字节句柄；
  - `ZPOPMIN` / `ZPOPMAX` 从双端队列两头 O(1) 弹出，无整段平移；
  - `ZRANK` 与按位次 `ZRANGE` 先按段长跳跃 `O(len / 127)`，再直接定位到目标段内。

| 引擎 | 小 ZSet | 大 ZSet | 50K × 20 成员 ΔPSS |
| :--- | :--- | :--- | ---: |
| **Valkey 9.2.0** | `listpack`（变长整数分数编码） | `zskiplist` + `dict` | **23.5 MB**（1.01×） |
| **Dragonfly v2.1** | `listpack` | `B+Tree` + `DenseSet` | 33.9 MB（1.45×） |
| **Rudis 0.1.0** | `PackedZSet`（`[f64][varint][member]`） | `ZIndex`（`PageStore` + 有序句柄段 + `HashTable`） | 34.3 MB（1.47×） |

---

## 6. 跨分片阻塞唤醒（`BlockHub`）与 `SORT`（`src/block.rs`、`src/connection/command/keys.rs`）

### 6.1 `BlockHub`：零开销快路径与跨分片唤醒（`src/block.rs`）

在 Thread-per-Core 架构下，连在分片 0 上的客户端可能执行 `BLPOP k1 k2 5`（`k1` 在分片 1、`k2` 在分片 3），而分片 2 上的客户端随后 `RPUSH k2 item`。Rudis 用每端口一个 `BlockHub`（`src/block.rs:111`）统一协调 `BLPOP`/`BRPOP`/`BLMPOP`、`BLMOVE`/`BRPOPLPUSH`、`BZPOPMIN`/`BZPOPMAX`/`BZMPOP` 与 `XREAD BLOCK`：

- **无阻塞时零锁开销**：`has_blocked_waiters()`（`src/block.rs:135-137`）仅做一次 `Ordering::Relaxed` 原子读（`TOTAL_BLOCKED_WAITERS`）。没有客户端阻塞时，`LPUSH`/`RPUSH`/`ZADD`/`XADD` 完全不碰互斥锁。
- **FIFO 通道直达**：等待者按 `(db_idx, key)` 挂入 `list_waiters` / `zset_waiters` / `stream_waiters` 队列。写入发生时，`notify_list` / `notify_zset` / `notify_stream`（`src/block.rs:495, 766, 865`）直接从本分片 `RudisTable` 弹出元素并通过 `flume` 通道推给队首等待者。
- **跨分片 `BLMOVE` 原子性（`WaiterOp::Wake`，`src/block.rs:80-84`）**：当源 key 与目标 key 分属不同分片时，写入方不能直接改目标分片的表；`WaiterOp::Wake` 会先为该客户端保留元素并唤醒它，再由客户端在双分片锁保护下完成原子搬运。
- **集群槽迁移防永久挂起（`unblock_lost_slots`，`src/block.rs:144-152`）**：在线扩缩容或故障切换导致槽位迁走时，Rudis 立即以 `-MOVED <slot> <host>:<port>` 唤醒所有等待该槽 key 的阻塞客户端，杜绝 `timeout = 0` 客户端永久死等。

### 6.2 `SORT` 与 `SORT_RO`（`src/connection/command/keys.rs:153-290`）

`SORT` / `SORT_RO` 统一支持 List、Set 与 ZSet：
1. **集群槽位校验（167–197 行）**：检查 `STORE`、`BY <pattern>` 与 `GET <pattern>` 的 hash tag 是否与源 key 同槽，否则按 Redis 协议精确返回 `CROSSSLOT` 或模式错误。
2. **`BY` 权重解析（213–241 行）**：通过 `pattern_subst_and_field` 将 `*` 替换为元素值，同时支持字符串键（`weight_*`）与 Hash 字段（`obj_*->score`）。当 `BY` 不含 `*`（如 `BY nosort`）时跳过排序（Set 场景对齐 Redis 的字典序回退规则）。
3. **数值 / `ALPHA` 排序与 `LIMIT`（243–255 行）**：按 `f64` 数值或 `ALPHA` 字典序排序（`sort_by_pairs`），随后执行 `DESC` 与 `LIMIT offset count`（`apply_sort_limit`）。
4. **多 `GET` 投影与 `STORE`（258–290 行）**：支持 `#` 自引用与任意多个外部字符串/Hash `GET` 模式，最后流式返回或原子覆盖 `STORE` 目标 List。

---

## 7. 全量静态内存占用对比与坦诚权衡分析

下表汇总了 [`docs/benchmarks/memory_footprint.md`](../../benchmarks/memory_footprint.md) 的 8 线程全量实测（每个场景独立冷启动进程、关闭持久化、`/proc/<pid>/smaps_rollup` ΔPSS）与 Issue `#5` 后的小字符串最新数据：

| 场景（原始净负载） | Rudis 0.1.0 | Valkey 9.2.0 | Dragonfly v2.1 | 结论 |
| :--- | ---: | ---: | ---: | :--- |
| **1M Strings × 64 B ASCII**（69.6 MB） | **117.9 B/k**\* *（优化前 137.9 B/k）* | **117.0 B/k**（1.60×） | 119.1 B/k（1.63×） | `#5` 位压缩 + 档位对齐后**打平 Valkey**，优于 Dragonfly |
| **500K Strings × 64 B hex** | **102.5 B/k**\* | 116.7 B/k | — | `HeapPacked4` **比 Valkey 省 14.2 B/k** |
| **200K Strings × 1 KB**（197.0 MB） | 216.5 MB（1.10×，1,134.8 B/k） | 254.2 MB（1.29×，1,332.5 B/k） | **193.1 MB**（0.98×）\*\* | Rudis **比 Valkey 省 14.8%**（避开 jemalloc 1,280 B 进位） |
| **100K Hashes × 10 字段**（39.0 MB） | 53.2 MB（1.36×，557.7 B/k） | **47.1 MB**（1.21×，494.2 B/k） | 51.9 MB（1.33×，544.6 B/k） | Valkey 领先 12.9%；Rudis 与 Dragonfly 仅差 2.4% |
| **50K ZSets × 20 成员**（23.3 MB） | 34.3 MB（1.47×，719.6 B/k） | **23.5 MB**（1.01×，493.6 B/k） | 33.9 MB（1.45×，710.2 B/k） | `PackedZSet` 帮 Rudis 直降 **−28.5%**，追平 Dragonfly |
| **50K Lists × 20 元素**（30.9 MB） | 48.3 MB（1.56×，1,013.0 B/k） | **38.7 MB**（1.25×，811.9 B/k） | 51.9 MB（1.68×，1,089.2 B/k） | Rudis **比 Dragonfly v2.1 省 7.0%** |

*\* Issue `#5` 后 4 分片、500K keys 在 32 物理核 Linux VM 上 jemalloc decay 后的实测值。*
*\*\* 1 KB 基准写入的是全同字符（`"v" * 1024`），Dragonfly 的 `CompactObj` 触发了内联压缩；面对不可压缩随机 1 KB 数据时，Dragonfly 会回到 1.0× 以上，而 Rudis 始终稳定在 1.10×（默认关闭 `string-compression`）。*

### Valkey 至今仍占优势的地方——以及背后的原因

工程上把结构性权衡讲透，比只挑好看的数字更有价值：

1. **Valkey `listpack` 的变长整数编码胜过定长 8 字节 `f64`**：在 `50K ZSets × 20`（**23.5 MB / 1.01×** vs. Rudis **34.3 MB / 1.47×**）中，Valkey `listpack` 把小整数分数编码成 **1–4 字节**，短整数字符串甚至能直接塞进 1 字节。Rudis 的 `PackedZSet` 保留定长 8 字节 IEEE-754 `f64` 以换取无分支比较与精确浮点往返，在小整数分数场景下每个成员多花约 4–6 字节。
2. **Valkey `kvobj` + 单表 `dict` 没有多分片空段富余**：Valkey 9.2 把 key、对象头和短 `sds` 融合为紧凑 `kvobj` 放进单张全局表；而 Rudis 为了无锁多核扩展与无 `fork()` 快照，将键空间切分到多个独立分片的 `RawSegment` 与 `SmallCollectionArena` 中，存在少量每分片固定余量。
3. **纯整数 Set**：由于缺少专门的 `int16`/`int32`/`int64` `IntSet` 编码，100% 整数成员的 Set 在 Rudis 中会比 Valkey 更占内存。

作为回报，Rudis 在 **48–64 B 字符串上追平 Valkey**、**64 B 十六进制比 Valkey 省 14.2 B/key**、**1 KiB 字符串比 Valkey 省 14.8%**、**List 比 Dragonfly 省 7.0%**、**ZSet 与 Hash 追平 Dragonfly**——同时完整保留了安全 Rust 所有权边界、零分配 `HGETALL`/`GET` 热路径与 Thread-per-Core 多核吞吐优势。

---

*上一篇：[第 13 篇：混沌工程、云上灰故障自愈，以及上游生产 Bug 挖掘实战](13-chaos-engineering-gray-failures-and-upstream-bug-mining.md) · [返回系列目录](README.md)*
