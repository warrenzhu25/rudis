> **语言：** [English](../03-collection-data-structures-and-memory-packing.md) | **中文**

# 第 3 篇：集合数据结构、位压缩小字符串与原生扩展

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

---

## 1. 背景：小对象密度与大集合扩展性的钢丝

在[第 2 篇](02-storage-engine-and-memory.md)里，我们拆解了 `RudisFlatTable` 如何用可扩展哈希与 40 字节 `RudisEntry` 让顶层键空间既快又紧凑。但真实生产远不止 `GET` 和 `SET`：业务缓存和队列塞满了**小字符串**（UUID、十六进制摘要、短 Token）、带字段级 TTL 的 **Hash**、有界队列 **List**、**Set**、**Sorted Set（ZSet）**、**阻塞弹出**与 **`SORT`**，以及越来越多的 **JSON 文档**与**概率过滤器**。

每一种集合数据结构都是在两股相反力量间走钢丝：
1. **小对象密度**：千万级 10 字段 Hash、20 元素 List 或 64 B 字符串中，多套一层 `Box`、一次 `Vec` 倍增或踩中 **jemalloc 分档（size class）** 边界（分配器会把每次堆申请向上取整到固定规格，浪费多余尾部），都会让内存暴涨 20%–50%。
2. **大集合扩展性**：单个 Hash、Set 或 ZSet 膨胀到几十万成员时，`HSET`、`SPOP`、`ZADD` 绝不能退化成 `O(N)` 延迟悬崖。

---

## 2. 架构与数据结构

### 2.1 多字母表位压缩小字符串（`CompactStr`，`src/compact.rs`）

`RudisValue`（Rudis 统一的值枚举，`src/table.rs:1381`）与 **`CompactStr`**（Rudis 字符串值结构，`src/compact.rs:713`）在编译期均锁死在 **16 字节**（1 B 标签 + 15 B 负载）。通过**位压缩（bit-packing）**——把受限字符集中的每个字符压进 4–7 比特而非完整的 8 比特字节——Rudis 最多能**零堆分配直接内联** 30 个字符：

| 编码层级 | 长度 (B) | 位宽 (bit/字符) | 字符集与说明 | 堆分配 |
| :--- | :--- | :--- | :--- | :--- |
| 内联原始 (`Inline15`) | `0..=15` | 8 | 任意二进制字节 | **0 B** |
| 内联 7-bit (`Packed17`) | `16..=17` | 7 | 全 ASCII（`0x00..=0x7F`），64 位寄存器并行打包（SWAR） | **0 B** |
| 内联 6-bit (`Packed6A`/`6B`) | `18..=20` | 6 | 字母数字 + `:-` 或 `_.` | **0 B** |
| 内联 5-bit (`Packed5A`/`5B`) | `21..=24` | 5 | 十六进制/ISO 时间戳，或小写 + `:-_./ ` | **0 B** |
| 内联 4-bit (`Packed4`) | `25..=30` | 4 | 小写十六进制 `0-9a-f` | **0 B** |
| 堆上位压缩 (`HeapPacked*`) | `25..=255` | 4–7 | 仅在压缩后落入**更小一级 jemalloc 档位**时启用 | 紧凑堆块 |
| 自适应 LZF (`HeapCompressed`) | `256..=16 MiB` | LZF | 可选（`string-compression yes` 或 `AUTOTUNE`）；需省 `>= 20%` 且跨档位 | 压缩堆块 |
| 原始堆 / 共享 (`Heap`/`Shared`) | 任意 / `>= 256` | 8 | `Shared(Box<Bytes>)` 首次读取惰性晋升以支持零拷贝回包 | 原始字节 |

### 2.2 Hash：`SmallHash` → 基于 `PageStore` 的 `PackedHash`（`src/smallhash.rs`、`src/packedhash.rs`）

遵循 `hash-max-listpack-entries`（默认 **512**）与 `hash-max-listpack-value`（默认 **64 B**）两层切换：

- **小 Hash 层（`SmallHash`，Rudis 的单块紧凑小哈希）**：仅持一个 8 B 裸指针（`NonNull<u8>`），指向单次精确堆分配 `[count: u32][len: u32][pairs...]`（每对用 **varint** 变长整数——小长度仅占 1 B——编码为 `[varint flen][field][varint vlen][value]`）。去掉 `Box<Vec<...>>` 省下 32 B 与一次指针跳转，5 B field + 5 B value 总计 **12 B**。
- **大 Hash 层（`PackedHash`，Rudis 的分页大哈希）**：打包进 4 KiB **`PageStore`**（Rudis 的分页内存池，`src/pagestore.rs:21`）页，由 `hashbrown::HashTable<H>` 存放 4 B `u32` 句柄（`page << 12 | offset`，超过 $2^{20}$ 页自动升级 `u64`），第 0 页直接内联。等长 `HSET` 原地覆写；半页失效时 `PageStore::compact` 原地紧缩并重指桶。
- **零开销字段 TTL（`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`）**：存放在稀疏侧表（`hash_field_expires`）。无字段 TTL 的 Hash 付 0 字节，读取仅一次 `is_empty()` 短路，过期触发标准 `hexpired`/`del` 键空间通知。

### 2.3 List：`PackedList` 与 `SmallCollectionArena`（`src/packedlist.rs`、`src/allocator.rs`）

相比 `VecDeque<Bytes>` 每元素 32 B 句柄，**`PackedList`**（Rudis 的分块双端列表）采用针对 jemalloc 调优的 `VecDeque<Chunk>`：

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

- **小 ZSet 层（`PackedZSet`，Rudis 的单块连续有序集合，`<= 128` 项且成员 `<= 64 B`）**：按 `(score, member)` 严格升序压进单块连续缓冲：`[score: 8 B f64 LE][mlen: varint][member: mlen bytes]`。20 个 16 B 成员仅占 **500 B**（精确落入 512 B 档位）。
- **大 ZSet 层（`ZIndex`，Rudis 的单拷贝大有序集合索引）**：每条 `(score, member)` 在 `PageStore<H>` 中**只存一份**，配两套 4 B 句柄索引：哈希表支持 O(1) `ZSCORE`，两级有序句柄段（每段最多 127 个句柄，预分配 128 × `u32` = 精确 **512 B** jemalloc 档位）支持范围查询。`ZADD` 改分原地写 8 B 并只挪 4 B 句柄，`ZPOPMIN`/`ZPOPMAX` O(1)，`ZRANK`/`ZRANGE` 按段跳跃 `O(len / 127)`。

### 2.6 跨分片阻塞唤醒（`BlockHub`）与 `SORT`（`src/block.rs`、`src/connection/command/keys.rs`）

所有阻塞命令（`BLPOP`/`BRPOP`/`BLMPOP`、`BLMOVE`、`BZPOPMIN`/`BZPOPMAX`、`XREAD BLOCK`）由每端口 **`BlockHub`**（Rudis 的阻塞等待注册表）统一协调：
- **无阻塞零锁快路径**：检查是否存在等待者仅需一次最轻量的 `Relaxed` 原子读（无内存屏障），空闲时 `LPUSH`/`RPUSH`/`ZADD`/`XADD` 完全不碰互斥锁。
- **FIFO 唤醒与跨分片 `BLMOVE`**：等待者挂入按 `(db_idx, key)` 组织的 `flume`（Rust 多生产者通道库）通道；跨分片 `BLMOVE` 先预留元素再唤醒客户端在双分片锁下原子搬运。
- **集群槽迁移防死等（`unblock_lost_slots`）**：槽位迁走时立刻以 `-MOVED` 唤醒阻塞客户端，杜绝 `timeout = 0` 永久挂起。

`SORT` / `SORT_RO` 统一支持 List、Set、ZSet，完整实现集群槽校验、`BY` 字符串/Hash 模式解析、数值/`ALPHA` 排序、`LIMIT`、多 `GET` 投影与原子 `STORE`。

### 2.7 原生 Rust JSON 与概率数据结构（`src/json.rs`、`src/probabilistic.rs`）

在 Redis 生态里，`JSON.*`、**布隆过滤器**（`BF.*`，无假阴性的紧凑成员检测结构）、**布谷鸟过滤器**（`CF.*`，支持删除的概率成员过滤器）、**Count-Min Sketch**（`CMS.*`，流式频次估算结构）与 **Top-K**（`TOPK.*`，有界内存热项追踪器）是**外部 C 模块**（`RedisJSON`、`RedisBloom`），带来 **FFI**（跨语言调用接口）开销与额外持久化适配。Rudis 将它们**原生编译进 Rust 核心引擎**：
- **零模块边界**：直接存于 `LocalDb`，原生支持 RDB/AOF、`PSYNC2` / `DFLY FLOW` 复制与 `ASM` 在线槽迁移。
- **抗恶意输入加固**：`JSON.*` 强制 128 层路径段数与递归深度上限防止栈溢出 DoS；概率结构提前校验容量与误判率边界，防止恶意参数触发数 GB OOM。
- **取舍**：内置编译使二进制略增 ~2 MB；需要严格标准 Redis 命令面时可通过 `--enable-experimental-commands no` 关闭。

---

## 3. 瓶颈与优化

1. **分段扩容函数 `RawSegment::grow_arena` 的 jemalloc 分档精确对齐（`src/table.rs:2111-2136`）**：该函数负责扩容哈希分段的稠密条目数组。固定步长常向 jemalloc 申请尴尬字节数（如 25,000 B），被向上取整到 28 KiB/32 KiB 造成**每段高达 8 KiB 尾部浪费**。将目标字节数直接对齐到 jemalloc 档位（512 B / 2 KiB / 4 KiB / 8 KiB 阶梯）再除以 `40`（`size_of::<RudisEntry>()`），使 64 B ASCII 字符串 **ΔPSS**（加载数据后进程实际新增的按比例分摊物理内存）从 `139 B/key` 降至 **`118 B/key`（−15.4%）**。
2. **零分配 `HGETALL` 与 `CompactStr` 直写 RESP**：
   - 旧 `HGETALL` 返回 10 字段 Hash 需 **41 次堆分配**（1 个 `Vec` + 20 个 `Bytes` 拷贝 + 临时缓冲）；流式序列化函数（`write_hgetall_resp`）直接写出借用的 `&[u8]` 切片，实现 **0 堆分配**。
   - `GET` 命中堆上位压缩字符串时由 `write_resp_bulk` 直接解码写入连接发送缓冲；`SET` 等长覆写由 `try_overwrite_in_place` 原地重打包，零 `malloc`/`free`。
3. **`PackedList` 精确预分配与 `SmallCollectionArena` 回收**：两端写入辅助函数为单块批量写入精确预分配；清空集合时外壳回收到分片私有的 **`SmallCollectionArena`**（空集合外壳复用池），避免高频队列撞击分配器。

---

## 4. 深度工程教训

### 教训 1：Rust 枚举膨胀与 `PackedZSet`（ZSet ΔPSS 直降 −28.5%）

Rust 枚举体积由**最大变体**决定。给 `RudisSet::Full` 和 `RudisZSet::Full` 装箱之前，每个 3 元素小 Set 或 20 元素小 ZSet 都背负着完整的 `size_of::<ZIndex>()`（~256 B）空壳！装箱 `Full(Box<ZIndex>)` 将 `RudisZSet` 压回 **32 B**，叠加用连续 `PackedZSet`（500 B）替代 `Vec<(OrderedScore, CompactKey)>`（1,024 B），把 50K×20 ZSet ΔPSS 从 `48.0 MB` 砍到 **`34.3 MB`（−28.5%）**，追平 Dragonfly v2.1（`33.9 MB`）。

### 教训 2：`PackedSet::spop` 的 1.50 ms p99 尾延迟悬崖

压测中用 `SPOP 200` 排空 200K 成员 Set 时，同核其他客户端的 p99 飙升至 **1.50 ms**。根因是每次 `SPOP` 都从开放寻址表的 0 号桶重头扫过已被挖空的前半张表！引入持久化扫描游标（`pop_cursor`，`src/packedset.rs:30, 108-120`）后，整个排空过程大约只扫描表一遍。

---

## 5. 基准测试、坦诚权衡与复现

测试环境：**32 物理核 Linux 虚拟机**（独立冷启动进程、关闭持久化、jemalloc dirty-page decay 后采集 Linux `/proc/<pid>/smaps_rollup` 的 ΔPSS）：

### 5.1 小字符串 ΔPSS（500K Keys，4 分片）

| 负载（500K keys） | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v2.1 (B/key) | 编码方式 | vs. Valkey |
| :--- | ---: | ---: | ---: | :--- | ---: |
| **15 B ASCII** | **69.6** | — | — | 内联（0 堆分配） | — |
| **30 B hex** | **69.4** | — | — | 4-bit 内联（0 堆分配） | — |
| **32 B hex** | **86.0** | — | — | 4-bit 堆压缩（16 B 档） | — |
| **48 B ASCII** | **103** | 102 | — | 7-bit 堆压缩 | +1.0% |
| **64 B ASCII** | **118** | 117 | 119 | 7-bit 堆压缩 | +1.0% |
| **64 B hex** | **103** | 117 | — | 4-bit 堆压缩（32 B 档） | **−12.2%** |

*（64 B ASCII 在 `grow_arena` 档位对齐后由 139 B/key 降至 118 B/key；64 B hex 比 Valkey 9.2 省 14.2 B/key。）*

### 5.2 全量集合 ΔPSS（8 线程，[`docs/benchmarks/memory_footprint.md`](../../benchmarks/memory_footprint.md)）

| 场景 | 净负载 (MB) | Rudis (MB) | Valkey 9.2 (MB) | Dragonfly v2.1 (MB) | vs. Valkey | vs. Dragonfly |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **200K Strings × 1 KiB** | 197 | 217 | 254 | **193**\* | **−14.8%** | +12.4% |
| **100K Hashes × 10 字段** | 39.0 | 53.2 | **47.1** | 51.9 | +12.9% | +2.4% |
| **50K ZSets × 20 成员** | 23.3 | 34.3 | **23.5** | 33.9 | +46.0% | +1.2% |
| **50K Lists × 20 元素** | 30.9 | 48.3 | **38.7** | 51.9 | +24.8% | **−7.0%** |

*\* 1 KiB 场景写入全同字符 `"v" * 1024`，触发 Dragonfly 内联压缩；面对不可压缩随机 1 KiB 数据时 Dragonfly 回到 1.0× 以上，Rudis 稳定 1.10×。*

### 坦诚权衡：Valkey 至今占优势的三个结构原因

1. **`listpack`（Valkey 用于小集合的紧凑字节数组）变长整数编码**：在 `50K ZSets × 20`（**23.5 MB** vs. Rudis **34.3 MB**）中，Valkey 用 1–4 B 编码小整数分数；Rudis 保留定长 8 B `f64` 换取无分支比较与精确浮点往返。
2. **单表 `kvobj`（Valkey 融合键/值的对象头）vs. 每分片段余量**：Valkey 9.2 将元数据融合进单张全局表；Rudis 付出少量每分片 `RawSegment` + `SmallCollectionArena` 余量，换取无锁多核扩展与无 `fork()` 快照。
3. **纯整数 Set**：Rudis 暂未特化 `intset`（Redis 专为纯整数集合设计的有序数组），在 100% 整数 Set 上牺牲少许内存换取统一的集合操作路径。

### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_memory.py
python3 scripts/benchmark_subsystems.py
```

---

*上一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md) · [返回系列目录](README.md) · 下一篇：[第 4 篇：无 `fork()` 持久化、并行复制与零停机在线迁移](04-persistence-replication-and-zero-downtime-migration.md)*
