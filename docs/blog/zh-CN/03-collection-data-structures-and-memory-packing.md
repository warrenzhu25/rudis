> **语言：** [English](../03-collection-data-structures-and-memory-packing.md) | **中文**

# 第 3 篇：集合数据结构、位压缩小字符串与原生扩展

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

---

## 1. 背景：小对象密度与大集合扩展性的钢丝

在[第 2 篇](02-storage-engine-and-memory.md)里，我们拆解了 `RudisFlatTable` 如何用可扩展哈希与 40 字节 `RudisEntry` 让顶层键空间既快又紧凑。但真实生产远不止 `GET` 和 `SET`：业务缓存和队列塞满了**小字符串**（UUID、十六进制摘要、短 Token）、带字段级 TTL 的 **Hash**、有界队列 **List**、**Set**、**Sorted Set（ZSet）**、**阻塞弹出**与 **`SORT`**，以及越来越多的 **JSON 文档**与**概率过滤器**。

每一种集合数据结构都是在两股相反力量间走钢丝：
1. **小对象密度**：千万级 10 字段 Hash、20 元素 List 或 64 B 字符串中，多套一层 `Box`、一次 `Vec` 倍增或踩中 jemalloc size-class 边界，都会让内存暴涨 20%–50%。
2. **大集合扩展性**：单个 Hash、Set 或 ZSet 膨胀到几十万成员时，`HSET`、`SPOP`、`ZADD` 绝不能退化成 `O(N)` 延迟悬崖。

---

## 2. 架构与数据结构

### 2.1 多字母表位压缩小字符串（`CompactStr`，`src/compact.rs`）

`RudisValue`（`src/table.rs:1381`）与 `CompactStr`（`src/compact.rs:713`）在编译期均锁死在 **16 字节**（1 B 标签 + 15 B 负载）。能**零堆分配直接内联**多少字符，取决于字符集宽度：

| 内部变体 | 长度范围 | 位宽 | 字符集与编码说明 | 堆分配 |
| :--- | :--- | :--- | :--- | :--- |
| `Inline` / `Inline15` | `0..=15 B` | 8-bit | 任意二进制字节 | **0 B** |
| `Packed` / `Packed17` | `16..=17 B` | 7-bit | 全 ASCII（`0x00..=0x7F`），SWAR `pack7_u64` / `unpack7_u64` | **0 B** |
| `Packed6A18..20` / `Packed6B18..20` | `18..=20 B` | 6-bit | `ALPHABET_6A`（字母数字 + `:-`）/ `ALPHABET_6B`（字母数字 + `_.`） | **0 B** |
| `Packed5A21..24` / `Packed5B21..24` | `21..=24 B` | 5-bit | `ALPHABET_5A`（十六进制、ISO 时间戳）/ `ALPHABET_5B`（小写 + `:-_./ `） | **0 B** |
| `Packed4_25..30` | `25..=30 B` | 4-bit | 小写十六进制 `0-9a-f`（`STR_MAX_PACKED_CAP = 30`） | **0 B** |
| `HeapPacked4/5A/5B/6A/6B` / `HeapPacked` | `25..=255 B` | 4–7-bit | 仅在压缩后落入**更小一级 jemalloc 档位**时启用 | 紧凑 `Box<[u8]>` |
| `HeapCompressed` | `256 B..=16 MiB` | 自适应 LZF | 可选（`string-compression yes` 或 `AUTOTUNE`）；需省 `>= 20%` 且跨档位 | `[clen: u32][lzf...]` |
| `Heap` / `Shared` | 任意 / `>= 256 B` | 8-bit 原始 | `Shared(Box<Bytes>)` 首次读取惰性晋升（`SHARE_MIN = 256`） | 原始字节 |

### 2.2 Hash：`SmallHash` → 基于 `PageStore` 的 `PackedHash`（`src/smallhash.rs`、`src/packedhash.rs`）

遵循 `hash-max-listpack-entries`（默认 **512**）与 `hash-max-listpack-value`（默认 **64 B**）两层切换：

- **小 Hash 层（`SmallHash`）**：仅持一个 8 B `NonNull<u8>`，指向单次精确堆分配 `[count: u32][len: u32][pairs...]`（每对 `[varint flen][field][varint vlen][value]`）。去掉 `Box<Vec<...>>` 省下 32 B 与一次指针跳转，5 B field + 5 B value 总计 **12 B**。
- **大 Hash 层（`PackedHash`）**：打包进 4 KiB `PageStore` 页（`src/pagestore.rs:21`），由 `hashbrown::HashTable<H>` 存放 4 B `u32` 句柄（`page << 12 | offset`，超过 $2^{20}$ 页自动升级 `u64`），第 0 页直接内联。等长 `HSET` 原地覆写；半页失效时 `PageStore::compact` 原地紧缩并重指桶。
- **零开销字段 TTL（`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`）**：存放在稀疏侧表 `hash_field_expires`。无字段 TTL 的 Hash 付 0 字节，读取仅一次 `is_empty()` 短路，过期触发标准 `hexpired`/`del` 键空间通知。

### 2.3 List：`PackedList` 与 `SmallCollectionArena`（`src/packedlist.rs`、`src/allocator.rs`）

相比 `VecDeque<Bytes>` 每元素 32 B 句柄，`PackedList` 采用针对 jemalloc 调优的分块双端字节队列 `VecDeque<Chunk>`：

```text
PackedList { chunks: VecDeque<Chunk>, len: usize }
  ├── Chunk::Packed(Vec<u8>)   // <= 63 B 短元素，最大 4,092 B 负载 + 4 B 头 = 精确 4,096 B
  │     [count: u16][head: u16][ ... 头部预留空隙 ... ][len][bytes][rev_len][len][bytes][rev_len]
  │                                                    ▲ buf[head..]
  └── Chunk::Big(Bytes)        // > 63 B 长元素：直接零拷贝共享 Bytes
```

每条短元素编码为 `[varint len][bytes][reversed varint len]`，支持两端 O(1) 遍历；`LPUSH` 写向 `head` 前空隙，`LPOP` 前移 `head`。4 B 头嵌在 `Vec<u8>` 内部让 `Chunk::Packed` 保持 24 B（免装箱放入 32 B 枚举），满块精确卡在 **4,096 B**（避开 5,120 B 进位）。

### 2.4 Set：`SmallSetEntry` → `Box<PackedSet>`（`src/table/set.rs`、`src/packedset.rs`）

在 `SMALL_SET_LIMIT = 64` 处晋升：

```rust
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),               // <= 64 成员：{ hash: u64, member: CompactKey }
    Full(Box<crate::packedset::PackedSet>),  // > 64 成员：加 Box 将 RudisSet 锁在 24 B
}
```

`Small` 缓存 64 位 `hash` 做整数预过滤；`Full` 将成员打包进 `PageStore` 并以 4 B `u32` 句柄索引。

### 2.5 Sorted Set（ZSet）：`PackedZSet` → `Box<ZIndex>`（`src/packedzset.rs`、`src/zindex.rs`）

- **小 ZSet 层（`PackedZSet`，`<= 128` 项且成员 `<= 64 B`）**：按 `(OrderedScore(score), member)` 严格升序压进单块连续缓冲：`[score: 8 B f64 LE][mlen: varint][member: mlen bytes]`。20 个 16 B 成员仅占 **500 B**（精确落入 512 B 档位）。
- **大 ZSet 层（单拷贝 `ZIndex`）**：每条 `(score, member)` 在 `PageStore<H>` 中**只存一份**，配两套 4 B 句柄索引：`dict: hashbrown::HashTable<H>`（O(1) `ZSCORE`）与 `runs: VecDeque<VecDeque<H>>`（两级有序句柄段，`CHUNK_MAX = 127`，预分配 128 × `u32` = 精确 **512 B** jemalloc 档位）。`ZADD` 改分原地写 8 B 并只挪 4 B 句柄，`ZPOPMIN`/`ZPOPMAX` O(1)，`ZRANK`/`ZRANGE` 按段跳跃 `O(len / 127)`。

### 2.6 跨分片阻塞唤醒（`BlockHub`）与 `SORT`（`src/block.rs`、`src/connection/command/keys.rs`）

所有阻塞命令（`BLPOP`/`BRPOP`/`BLMPOP`、`BLMOVE`、`BZPOPMIN`/`BZPOPMAX`、`XREAD BLOCK`）由每端口 `BlockHub` 统一协调：
- **无阻塞零锁快路径**：`has_blocked_waiters()` 仅一次 `Relaxed` 原子读，空闲时 `LPUSH`/`RPUSH`/`ZADD`/`XADD` 完全不碰互斥锁。
- **FIFO 唤醒与跨分片 `BLMOVE`**：等待者挂入按 `(db_idx, key)` 组织的 `flume` 通道；跨分片 `BLMOVE` 通过 `WaiterOp::Wake` 预留元素并唤醒客户端在双分片锁下原子搬运。
- **集群槽迁移防死等（`unblock_lost_slots`）**：槽位迁走时立刻以 `-MOVED` 唤醒阻塞客户端，杜绝 `timeout = 0` 永久挂起。

`SORT` / `SORT_RO` 统一支持 List、Set、ZSet，完整实现集群槽校验、`BY` 字符串/Hash 模式解析、数值/`ALPHA` 排序、`LIMIT`、多 `GET` 投影与原子 `STORE`。

### 2.7 原生 Rust JSON 与概率数据结构（`src/json.rs`、`src/probabilistic.rs`）

在 Redis 生态里，`JSON.*`、布隆过滤器（`BF.*`）、布谷鸟过滤器（`CF.*`）、Count-Min Sketch（`CMS.*`）与 Top-K（`TOPK.*`）是**外部 C 模块**（`RedisJSON`、`RedisBloom`），带来 FFI 开销与额外持久化适配。Rudis 将它们**原生编译进 Rust 核心引擎**：
- **零模块边界**：直接存于 `LocalDb`，原生支持 RDB/AOF、`PSYNC2` / `DFLY FLOW` 复制与 `ASM` 在线槽迁移。
- **抗恶意输入加固**：`JSON.*` 强制 `MAX_JSON_PATH_SEGMENTS = 128` 与递归深度上限防止栈溢出 DoS；概率结构提前校验容量与误判率边界，防止恶意参数触发数 GB OOM。
- **取舍**：内置编译使二进制略增 ~2 MB；需要严格标准 Redis 命令面时可通过 `--enable-experimental-commands no` 关闭。

---

## 3. 瓶颈与优化

1. **`RawSegment::grow_arena` jemalloc size-class 精确对齐（`src/table.rs:2111-2136`）**：固定步长扩容常向 jemalloc 申请尴尬字节数（如 25,000 B），被向上取整到 28 KiB/32 KiB 造成**每段高达 8 KiB 尾部浪费**。将目标字节数直接对齐到 jemalloc 档位（512 B / 2 KiB / 4 KiB / 8 KiB 阶梯）再除以 `40`（`size_of::<RudisEntry>()`），使 64 B ASCII 字符串 ΔPSS 从 `139.4 B/key` 降至 **`117.9 B/key`（−15.4%）**。
2. **零分配 `HGETALL` 与 `CompactStr` 直写 RESP**：
   - 旧 `HGETALL` 返回 10 字段 Hash 需 **41 次堆分配**（1 个 `Vec` + 20 个 `Bytes` 拷贝 + 临时缓冲）；`write_hgetall_resp` 直接流式写出借用的 `&[u8]` 切片，实现 **0 堆分配**。
   - `GET` 命中 `HeapPacked*` 由 `write_resp_bulk` 直接解码写入连接发送缓冲；`SET` 等长覆写由 `try_overwrite_in_place` 原地重打包，零 `malloc`/`free`。
3. **`PackedList` 精确预分配与 `SmallCollectionArena` 回收**：`reserve_for_back`/`reserve_for_front` 为单块批量写入精确分配；清空集合时外壳回收到分片私有的 `SmallCollectionArena`，避免高频队列撞击分配器。

---

## 4. 深度工程教训

### 教训 1：Rust 枚举膨胀与 `PackedZSet`（ZSet ΔPSS 直降 −28.5%）

Rust 枚举体积由**最大变体**决定。给 `RudisSet::Full` 和 `RudisZSet::Full` 装箱之前，每个 3 元素小 Set 或 20 元素小 ZSet 都背负着完整的 `size_of::<ZIndex>()`（~256 B）空壳！装箱 `Full(Box<ZIndex>)` 将 `RudisZSet` 压回 **32 B**，叠加用连续 `PackedZSet`（500 B）替代 `Vec<(OrderedScore, CompactKey)>`（1,024 B），把 50K×20 ZSet ΔPSS 从 `48.0 MB` 砍到 **`34.3 MB`（−28.5%）**，追平 Dragonfly v2.1（`33.9 MB`）。

### 教训 2：`PackedSet::spop` 的 1.50 ms p99 尾延迟悬崖

压测中用 `SPOP 200` 排空 200K 成员 Set 时，同核其他客户端的 p99 飙升至 **1.50 ms**。根因是每次 `SPOP` 都从开放寻址表的 0 号桶重头扫过已被挖空的前半张表！引入持久化 `pop_cursor`（`src/packedset.rs:30, 108-120`）后，整个排空过程大约只扫描表一遍。

---

## 5. 基准测试、坦诚权衡与复现

测试环境：**32 物理核 Linux 虚拟机**（独立冷启动进程、关闭持久化、jemalloc dirty-page decay 后采集 `/proc/<pid>/smaps_rollup` ΔPSS）：

### 5.1 小字符串 ΔPSS（500K Keys，4 分片）

| 负载（500K keys） | Rudis | Valkey 9.2.0 | Dragonfly v2.1 | 说明 |
| :--- | ---: | ---: | ---: | :--- |
| **15 B ASCII** | **69.6 B/key** | — | — | 100% 内联（`Inline15`），0 堆分配 |
| **30 B hex** | **69.4 B/key** | — | — | 100% 内联（`Packed4_30`），**0 堆分配** |
| **32 B hex** | **86.0 B/key** | — | — | `HeapPacked4`（16 B 档位，而非 32 B） |
| **48 B ASCII** | **102.9 B/key** | 101.9 B/key | — | 打平 Valkey 9.2（仅差 1.0 B/key） |
| **64 B ASCII** | **117.9 B/key** | 116.7 B/key | 119.1 B/key | 较 139.4 B/key 降 −15.4%；打平 Valkey，优于 Dragonfly |
| **64 B hex** | **102.5 B/key** | 116.7 B/key | — | `HeapPacked4`（32 B 档位），**比 Valkey 省 14.2 B/key** |

### 5.2 全量集合 ΔPSS（8 线程，[`docs/benchmarks/memory_footprint.md`](../../benchmarks/memory_footprint.md)）

| 场景（原始净负载） | Rudis 0.1.0 | Valkey 9.2.0 | Dragonfly v2.1 | 结论 |
| :--- | ---: | ---: | ---: | :--- |
| **200K Strings × 1 KiB**（197 MB） | 217 MB (1.10×) | 254 MB (1.29×) | **193 MB** (0.98×)\* | Rudis **比 Valkey 省 14.8%**（避开 1,280 B 档位） |
| **100K Hashes × 10 字段**（39.0 MB） | 53.2 MB (1.36×) | **47.1 MB** (1.21×) | 51.9 MB (1.33×) | Valkey 领先 12.9%；Rudis 距 Dragonfly 仅 2.4% |
| **50K ZSets × 20 成员**（23.3 MB） | 34.3 MB (1.47×) | **23.5 MB** (1.01×) | 33.9 MB (1.45×) | `PackedZSet` 直降 **−28.5%**，追平 Dragonfly |
| **50K Lists × 20 元素**（30.9 MB） | 48.3 MB (1.56×) | **38.7 MB** (1.25×) | 51.9 MB (1.68×) | Rudis **比 Dragonfly v2.1 省 7.0%** |

*\* 1 KiB 场景写入全同字符 `"v" * 1024`，触发 Dragonfly 内联压缩；面对不可压缩随机 1 KiB 数据时 Dragonfly 回到 1.0× 以上，Rudis 稳定 1.10×。*

### 坦诚权衡：Valkey 至今占优势的三个结构原因

1. **`listpack` 变长整数编码**：在 `50K ZSets × 20`（**23.5 MB** vs. Rudis **34.3 MB**）中，Valkey 用 1–4 B 编码小整数分数；Rudis 保留定长 8 B `f64` 换取无分支比较与精确浮点往返。
2. **单表 `kvobj` vs. 每分片段余量**：Valkey 9.2 将元数据融合进单张全局表；Rudis 付出少量每分片 `RawSegment` + `SmallCollectionArena` 余量，换取无锁多核扩展与无 `fork()` 快照。
3. **纯整数 Set**：Rudis 暂未特化 `intset`，在 100% 整数 Set 上牺牲少许内存换取统一的集合操作路径。

### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_memory.py
python3 scripts/benchmark_subsystems.py
```

---

*上一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md) · [返回系列目录](README.md) · 下一篇：[第 4 篇：无 `fork()` 持久化、并行复制与零停机在线迁移](04-persistence-replication-and-zero-downtime-migration.md)*
