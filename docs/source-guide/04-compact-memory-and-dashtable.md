# 第 4 章：极致紧凑内存与 DashTable 可扩展哈希引擎

> 本章精读目标：`src/compact.rs`、`src/table.rs`、`src/table/string.rs`、`src/shard.rs`  
> 核心问题：Rudis 如何把一条 Key-Value 条目（含内联短键、短值、甚至过期时间）压缩到 **40 字节**，又如何在单核无锁的 `ShardDb` 里借助 **DashTable 可扩展哈希 + SwissTable 16B 控制组** 彻底消灭传统 Redis 渐进式 Rehash 的双表查询与尾延迟抖动？

---

## 1. 模块地图与调用全景

在 Rudis 的 Thread-per-Core（单核独享）架构里，每个 CPU 核心独立持有一个 `ShardDb`，**全程无 `Mutex`、无原子锁竞争**。一条 Key-Value 从命令进入单核到落盘/读写/扩容/淘汰的完整层次如下：

```text
                        ┌──────────────────────────────────────────────┐
                        │  ShardDb (src/shard.rs:1167, 单核 thread-local) │
                        │  • table: RudisTable (当前热 DB 直嵌，零间接跳转) │
                        │  • tables: Vec<Option<RudisTable>> (其余 DB)   │
                        │  • tier_manager / sticky_keys / search_indices │
                        └───────────────────────┬──────────────────────┘
                                                │ get / set / del / active_expire_cycle / try_evict_one_key
                                                ▼
                        ┌──────────────────────────────────────────────┐
                        │  RudisTable (src/table.rs:3666)               │
                        │  • table: RudisFlatTable (核心哈希表)          │
                        │  • num_expires / sample_cursor (过期与淘汰游标) │
                        │  • data_bytes (增量内存账本)                   │
                        │  • hash_field_expires / dropped_tier          │
                        └───────────────────────┬──────────────────────┘
                                                │ find_entry / find_or_prepare_insert / insert_prepared / remove
                                                ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│  RudisFlatTable — DashTable 可扩展哈希 (src/table.rs:2711)                                        │
│                                                                                                 │
│   key ──► hash64(fxhash) ──► mix_hash(h)                                                        │
│                                  │                                                              │
│       ┌──────────────────────────┼─────────────────────────────┐                                │
│       │ 高位 (h >> 57) & 0x7F     │ 中位 (h >> 10) & dir_mask    │ 低 10 位 h & mask              │
│       ▼                          ▼                             ▼                                │
│   7-bit tag (指纹)        directory: Vec<u32>           RawSegment (每段上限 1024 主槽 + 4 Stash) │
│   (0x00..=0x7F)           [0..2^global_depth]          ┌─────────────────────────────────────┐  │
│                                  │                     │ ctrl: Vec<u8> (cap+16, 尾部镜像 16B) │  │
│                                  └────► seg_id ───────►│ stash_ctrl: [u8; 4] (溢出暂存区)     │  │
│                                                        │ slot_idx: Vec<u16> (空槽仅占 3B!)    │  │
│   global_idx = (seg_id << 11) | local_idx              │         │                           │  │
│                                                        │         ▼ 2B 索引指向密集 Arena       │  │
│   扩容: growth_left == 0                                │ entries: Vec<RudisEntry> (40 B/项)  │  │
│     1) 有效率 <50% → 原地 rebuild 清墓碑                │ last_access: Vec<u16> (LRU/LFU 2B)  │  │
│     2) 单段 <1024 → 原地翻倍                           │ holes: Vec<u64> (删除空洞位图 1b/项) │  │
│     3) 满 1024 → 单段一分为二 (d -> d+1)，              └─────────────────┬───────────────────┘  │
│        仅必要时翻倍 directory (无全局 stop-the-world)                      │                      │
│   缩容: shrink_step 增量合并伙伴段 (<= 256 项)                             ▼                      │
└──────────────────────────────────────────────────────────────────────────┼──────────────────────┘
                                                                           │
                          ┌────────────────────────────────────────────────┴────────────────┐
                          │              RudisEntry — 严格 40 字节 (src/table.rs:1731)       │
                          ├──────────────────────────────────┬──────────────────────────────┤
                          │  key: CompactKey (24 B)          │  val: RudisValue (16 B)      │
                          │  src/compact.rs:61               │  src/table.rs:1474           │
                          │  • 无 TTL: <=23 B 全内联          │  • String(CompactStr) (16 B): │
                          │  • 有 TTL: <=18 B 键 + 5B 毫秒TTL │    - <=15 B 原始字节内联      │
                          │  • 超长: Box<[u8]> (含 8B TTL头)  │    - 16..=30 B 7/6/5/4-bit压缩│
                          │                                  │    - 25..=255 B 堆上位压缩    │
                          │                                  │    - >=256 B LZF / 读时共享   │
                          │                                  │  • Int(i64) / Box<集合/冷数据>│
                          └──────────────────────────────────┴──────────────────────────────┘
```

### 四条核心生命周期一眼看懂

1. **写入（`SET`）**：`ShardDb::set` → `RudisTable::set_extended_with_hash` → `RudisFlatTable::find_or_prepare_insert`。若 Key 已存在且新旧均为等长堆字符串，直接走 `CompactStr::try_overwrite_in_place` **零 `malloc`/`free` 原地覆写**；若目标段 `growth_left == 0`，仅分裂这一个 1024 槽的 `RawSegment`。
2. **读取（`GET`）**：`ShardDb::get` / `get_compact` → `RudisTable::get_with_hash` → `RawSegment::find_entry`。先用 16 字节 SIMD 控制组筛出指纹命中槽位，再用 `fast_slice_eq` 核对 Key；若已过期则当场触发**惰性过期** `expire_slot`；若值是大字符串（`>= 256 B` 且仍为独占 `Heap`），首次读取时通过 `make_shared()` 零拷贝转为 `Shared(Box<Bytes>)`，后续读取只增引用计数。
3. **扩容与缩容**：完全抛弃了 Redis 的 `dict[0]` / `dict[1]` 双表渐进 Rehash（`is_rehashing()` 恒返回 `false`）。单段满 `7/8`（含 4 个 Stash 槽）时只分裂单段；大量删除后由后台 `shrink_step` 增量合并一对伙伴段（`a + b <= 256`）并按需减半 `directory`。
4. **过期与内存淘汰**：TTL 直接塞在 `CompactKey` 内部（无 TTL 的键零额外开销）；读取时惰性检查，后台定时执行 `ShardDb::active_expire_cycle`（每轮抽样最多 20 个带 TTL 的槽位）；超内存时 `try_evict_one_key_with` 基于 `last_access: Vec<u16>` 做近似 LRU / LFU 或 `volatile-ttl` 采样淘汰。

---

## 2. 核心数据结构逐字段拆解

Rudis **没有**用 C 风格的 `#[repr(C)] union` 手撸 tagged pointer，而是把 Rust 的 **enum 判别式（discriminant）优化 + niche（空洞值）利用 + 胖指针手动拆包 + 多级位压缩** 发挥到了极致，并在代码里用编译期断言锁死内存尺寸。

### 2.1 `CompactKey`（24 字节，含 40-bit 内联 TTL）

源码位置：`src/compact.rs:60-85`

```rust
#[derive(Clone)]
pub enum CompactKey {
    Inline {
        len: u8,
        data: [u8; INLINE_SHORT_CAP],      // 22 B
    },
    Inline23([u8; INLINE_CAP]),            // 23 B
    InlineTtl {
        len: u8,
        data: [u8; INLINE_TTL_SHORT_CAP],  // 17 B
        ttl: [u8; 5],                      // 40-bit 毫秒级截止时间
    },
    InlineTtl18 {
        data: [u8; INLINE_TTL_CAP],        // 18 B
        ttl: [u8; 5],
    },
    Heap(Box<[u8]>),                       // 16 B 胖指针
    HeapTtl(Box<[u8]>),                    // [..8] 为精确 u64 TTL，[8..] 为 key
}

const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24);
```

**字节布局图（总计 24 字节，8 字节对齐）：**

```text
变体            字节 0    字节 1      字节 2..18        字节 19..23
──────────────  ────────  ──────────  ────────────────  ──────────────────
Inline (<=22B)  [tag:1B]  [len:1B]    [     data: 22 B (字节 2..23)      ]
Inline23 (23B)  [tag:1B]  [             data: 23 B (字节 1..23)          ]
InlineTtl(<=17) [tag:1B]  [len:1B]    [ data: 17 B ]    [  ttl: 5 B LE   ]
InlineTtl18(18) [tag:1B]  [       data: 18 B       ]    [  ttl: 5 B LE   ]
Heap (>23B)     [tag:1B]  [pad: 7B ]  [ ptr: 8 B ]      [  len: 8 B      ]
HeapTtl         [tag:1B]  [pad: 7B ]  [ ptr: 8 B ]      [  len: 8 B      ]
                                          └─► 堆内存: [ttl: u64 NE (8B)][key bytes...]
```

- **为什么连 `Option<CompactKey>` 也是 24 字节？** `CompactKey` 只有 6 个变体（tag 仅占 `0..=5`），`u8` 判别式还有 250 个未用值（niche），编译器直接拿其中一个值表示 `Option::None`，零额外空间。
- **为什么把 TTL 塞进 Key 里？** 传统做法是在 `RudisEntry` 里放一个 `Option<Instant>`（16 B）或 `Expiry`（8 B），即便 90% 的 Key 没有 TTL 也要白交 8 B/Key。塞进 `CompactKey` 后：
  - 无 TTL 的短 Key（`<= 23 B`）**0 堆分配、0 TTL 空间开销**；
  - 有 TTL 的短 Key（`<= 18 B`）用 `pack_ttl_ms`（`src/compact.rs:36-44`）把相对 `expiry_base()` 的纳秒时间戳四舍五入压缩成 **40-bit 毫秒数（5 字节）**，可覆盖 $2^{40} \text{ ms} \approx 34.8\text{ 年}$；且 `expiry_base()` 在启动时对齐到整壁钟毫秒（`src/table.rs:1655-1665`），保证 `PXAT`/`PEXPIREAT` 往返无误差；
  - 超过 34.8 年或 Key 超过 18 字节时，无缝回退到 `HeapTtl`，把精确 8 字节 `u64` 放在堆切片前缀 `[..8]` 中。

---

### 2.2 `CompactStr`（16 字节，多级位压缩 + 拆包胖指针）

源码位置：`src/compact.rs:711-790`、`src/compact.rs:856`

```rust
pub enum CompactStr {
    Inline { len: u8, data: [u8; 14] },
    Inline15([u8; 15]),
    Packed { len: u8, data: [u8; 14] },    // 16 B 7-bit ASCII -> 14 B
    Packed17([u8; 15]),                    // 17 B 7-bit ASCII -> 15 B
    Packed6A18([u8; 15]) .. Packed6B20([u8; 15]), // 18..=20 B 6-bit -> 15 B
    Packed5A21([u8; 15]) .. Packed5B24([u8; 15]), // 21..=24 B 5-bit -> 15 B
    Packed4_25([u8; 15]) .. Packed4_30([u8; 15]), // 25..=30 B 4-bit hex -> 15 B
    Heap           { len: u32, ptr: NonNull<u8> }, // 原始字节堆切片
    HeapPacked     { len: u32, ptr: NonNull<u8> }, // 25..=255 B 7-bit 堆压缩
    HeapPacked6A/B { len: u32, ptr: NonNull<u8> }, // 25..=255 B 6-bit 堆压缩
    HeapPacked5A/B { len: u32, ptr: NonNull<u8> }, // 25..=255 B 5-bit 堆压缩
    HeapPacked4    { len: u32, ptr: NonNull<u8> }, // 25..=255 B 4-bit 堆压缩
    HeapCompressed { len: u32, ptr: NonNull<u8> }, // >=256 B LZF 压缩 [clen:u32][payload]
    Shared(Box<Bytes>),                            // >=256 B 读时升级 / >=32KB 写时零拷贝
}
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
```

**字节布局图（总计 16 字节，8 字节对齐）：**

```text
变体类别            字节 0    字节 1..3       字节 4..7       字节 8..15
──────────────────  ────────  ──────────────  ──────────────  ──────────────────────────
Inline (<=14B)      [tag:1B]  [len:1B][          data: 14 B (字节 2..15)               ]
Inline15 / Packed*  [tag:1B]  [              15 B 内联原始或位压缩载荷 (120 bits)        ]
Heap / HeapPacked*  [tag:1B]  [ pad: 3 B ]    [ len: u32 ]    [  ptr: NonNull<u8> (8B) ]
Shared(Box<Bytes>)  [tag:1B]  [          pad: 7 B          ]  [  Box<Bytes> 指针 (8B)  ]
```

**三大精妙设计：**

1. **为什么 `Heap` 不用 `Box<[u8]>` 而要拆成 `(u32, NonNull<u8>)`？**  
   `Box<[u8]>` 是 16 字节胖指针（8B ptr + 8B usize len），放进 `enum` 再加 1B tag 和对齐填充会直接膨胀到 **24 字节**！而 Redis 协议单值上限远小于 4 GiB，把长度缩成 `u32`（4 B），就能和 1 B tag + 3 B padding 凑成 8 B，加上 8 B `NonNull<u8>` 刚好严丝合缝塞进 **16 字节**。
2. **15 字节（120 bit）内联空间的极致榨干：**  
   借助不同变体名隐式编码“长度 + 字符集”，连 `len` 字节都省掉了：
   - 15 B 原始字节：`Inline15`（120 bit）
   - 16..=17 B 7-bit ASCII：`Packed` / `Packed17`（17×7 = 119 bit ≤ 120 bit）
   - 18..=20 B 6-bit 常见字符（`0-9A-Za-z:-` 或 `_.`）：20×6 = 120 bit
   - 21..=24 B 5-bit（时间戳/UUID 字符/小写路径）：24×5 = 120 bit
   - 25..=30 B 4-bit 小写十六进制（如 MD5/短哈希）：30×4 = 120 bit
3. **jemalloc 尺寸类感知的堆压缩（`try_pack_heap_small`、`try_compress_heap_inner`）：**  
   对于 `25..=255 B` 的值，代码先用 `alloc_class(n)`（`src/compact.rs:898-904`）模拟 jemalloc 的 16B/32B 分级档位，**只有当位压缩后能真正降到更小的 jemalloc size class 时才压缩**，避免白耗 CPU 却不省物理内存。对于 `>= 256 B` 的值，若开启 `string-compression`，仅当 LZF 压缩节省 `>= 20%` 且降档时才存为 `HeapCompressed`。

---

### 2.3 `RudisValue`（16 B）与 `RudisEntry`（40 B）

源码位置：`src/table.rs:1474-1498`、`src/table.rs:1672`、`src/table.rs:1731-1736`

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RudisValue {
    String(crate::compact::CompactStr),    // 16 B (33 个变体，仍有 223 个 niche!)
    Int(i64),                              // 8 B
    SmallHash(crate::smallhash::SmallHash),// 8 B
    Hash(Box<RudisHashMap>),               // 8 B
    List(Box<crate::packedlist::PackedList>),
    Set(Box<RudisSet>),
    ZSet(Box<RudisZSet>),
    HyperLogLog(Box<[u8; 16384]>),
    Stream(Box<RudisStream>),
    Tiered(Box<TieredPointer>),            // Box 化以保住 16 B
    Cooled(Box<CooledValue>),
}
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);

#[derive(Clone, Debug)]
pub struct RudisEntry {
    pub key: crate::compact::CompactKey,   // 24 B
    pub val: RudisValue,                   // 16 B
}
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

- **嵌套 Niche 优化**：`CompactStr` 占满 16 B，但它内部 tag 只用了 33 个值；`RudisValue` 只有 11 个变体且其余变体都不超过 8 B，Rust 编译器把 `RudisValue` 的外层 tag 复用到 `CompactStr` 未使用的 tag 空间里，因此 **`RudisValue` 也是 16 B**，`RudisEntry = 24 + 16 = 40 B`！
- 对比传统基于 `Bytes`（32 B）+ `Option<Instant>`（16 B）的条目（动辄 80~96 B + 2 次堆分配），Rudis 对短 KV 实现了 **40 字节全内联、0 次堆分配**。

---

### 2.4 `RawSegment` 与 `RudisFlatTable`（DashTable + 分离式 Arena）

源码位置：`src/table.rs:2037-2059`、`src/table.rs:2711-2737`

```rust
pub struct RawSegment {
    pub ctrl: Vec<u8>,          // len = cap + 16，尾部 16B 为头部镜像，支持无回绕 16B 组读取
    slot_idx: Vec<u16>,         // len = cap + 4 (主槽 + Stash)，指向 entries 下标或 NO_ENTRY(u16::MAX)
    entries: Vec<RudisEntry>,   // 密集 Arena，仅存放实际存活条目 (40 B/项)
    last_access: Vec<u16>,      // 与 entries 平行：LRU 16-bit 秒表 或 LFU [高8b分钟|低8b对数计数]
    holes: Vec<u64>,            // 1 bit/项位图，标记删除留下的 Arena 空洞，下次插入优先复用
    pub capacity: usize,        // 16..=1024 (2 的幂)
    mask: usize,                // capacity - 1
    pub items: usize,           // 当前存活键数
    pub growth_left: usize,     // 剩余可消耗空槽数，初值 (cap * 7)/8 + stash_bonus
    pub local_depth: u8,        // 可扩展哈希局部深度 (u8::MAX 表示合并后留下的空段占位符)
    pub stash_ctrl: [u8; 4],    // DashTable 4 槽溢出暂存区控制字节
    pub stash_count: u8,
    data_est: usize,            // 本段数据字节估算（O(1) 增量维护，cron 定期校正）
}

pub struct RudisFlatTable {
    pub segments: Vec<RawSegment>,
    pub directory: Vec<u32>,    // 长度 2^global_depth，映射目录槽 -> segments 下标
    pub global_depth: u8,
    dir_mask: usize,            // directory.len() - 1
    pub capacity: usize,
    pub items: usize,
    pub slot_counts: Option<Box<[u32; crate::router::NUM_SLOTS]>>, // 懒初始化的 Cluster 16384 槽计数
    layout_epoch: u64,          // 段重排版本号（供 SCAN/全量同步判断布局是否变化）
    seg_heap_bytes: usize,      // 所有段堆结构总字节 (O(1) 维护)
    seg_fixed_bytes: usize,     // 其中不含 entries/last_access 的固定部分
    trim_cursor: usize,         // 后台 trim_step 轮询游标
    data_est_total: usize,      // 全表数据字节估算
    data_cursor: usize,         // 后台 refresh_data_step 轮询游标
}
```

**为什么要做 `slot_idx` + `entries` 分离式 Arena？**  
可扩展哈希中，各段负载均匀时往往在 `7/8` 附近同时分裂，分裂后全表平均装载率落回 **45%~60%**。如果把 40 B 的 `RudisEntry` 直接平铺在哈希槽里，一半空槽会白白浪费 20 B/Key；分离之后，**每个空槽只占 1 B `ctrl` + 2 B `slot_idx` = 3 字节**，`entries` 只按实际存活键数以 `reserve_exact` 小步增长（并按 jemalloc 尺寸类取整，`grow_arena` `src/table.rs:2204-2229`），删除留下的空洞记在 `holes` 位图中直接复用，省掉了反向指针，半数以上为空洞时再通过 `trim_arena` 紧凑回收。

---

### 2.5 `RudisTable` 与 `ShardDb`

源码位置：`src/table.rs:3666-3678`、`src/shard.rs:1167-1191`

- **`RudisTable`** 在 `RudisFlatTable` 之上封装了 Redis 语义：`num_expires`（无 TTL 时跳过一切过期检查的快路径开关）、`sample_cursor`（主动过期与淘汰的循环游标）、`data_bytes`、`hash_field_expires`（Hash 字段级 TTL）、`dropped_tier`（待通知冷存储层释放的磁盘偏移队列）。
- **`ShardDb`** 是每个核心线程的私有数据库实例：把当前选中的 DB（默认 DB 0）直接内嵌在 `pub table: RudisTable`，其余 DB 懒创建在 `tables: Vec<Option<RudisTable>>` 里，切换 DB 时用 `std::mem::replace` 交换（`switch_db_slow`，`src/shard.rs:1225-1235`），让 99% 只用 DB 0 的热路径完全免除 `Vec` 索引与 `Option` 解包。

---

## 3. 关键热路径逐段精读

### 3.1 `CompactStr` 构造、所有权回收与 `Drop`

**① 拆包与回收（`src/compact.rs:1381-1424`）：**

```rust
    #[inline]
    fn from_box(b: Box<[u8]>) -> Self {
        let Ok(len) = u32::try_from(b.len()) else {
            return CompactStr::Shared(Box::new(Bytes::from(b)));
        };
        let ptr = NonNull::from(Box::leak(b)).cast::<u8>();
        CompactStr::Heap { len, ptr }
    }

    #[inline]
    fn take_box(&mut self) -> Option<Box<[u8]>> {
        if !matches!(self, CompactStr::Heap { .. }) {
            return None;
        }
        let taken = std::mem::ManuallyDrop::new(std::mem::take(self));
        match &*taken {
            CompactStr::Heap { len, ptr } => {
                let raw = std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), *len as usize);
                // SAFETY: `raw` is exactly the pointer and length leaked
                // from a `Box<[u8]>` in `from_box`. `taken` is never dropped
                // (`ManuallyDrop`) and `self` no longer holds the pointer,
                // so the box is rebuilt exactly once.
                Some(unsafe { Box::from_raw(raw) })
            }
            _ => None,
        }
    }
```

- `from_box` 先检查长度是否超过 `u32::MAX`（超过则降级 `Shared`），再用 `Box::leak(b)` 交出堆切片所有权、拿到 `&'static mut [u8]`，转为薄指针 `NonNull<u8>`。
- `take_box` 是 `Drop`、`make_shared` 和 `From<CompactStr> for Bytes` 的共同核心：先用 `std::mem::take(self)` 把 `self` 替换为空的 `CompactStr::Inline { len: 0, .. }`，立刻包进 `ManuallyDrop` 阻止 `taken` 离开作用域时再触发 `CompactStr::drop`，随后用 `slice_from_raw_parts_mut` + `Box::from_raw` 精确重建原胖指针 `Box<[u8]>`。这样一来，`make_shared()`（`src/compact.rs:1638-1644`）就能直接把 `Box<[u8]>` 零拷贝转成 `Bytes::from(b)` 包装为 `Shared`。

**② 自定义 `Drop`（`src/compact.rs:1682-1726`）：**

```rust
impl Drop for CompactStr {
    #[inline]
    fn drop(&mut self) {
        match *self {
            CompactStr::HeapCompressed { ptr, .. } => {
                let total = self.compressed_raw_slice().len();
                let raw = std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), total);
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            CompactStr::HeapPacked { len, ptr } => {
                let raw =
                    std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), packed_len(len as usize));
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            // HeapPacked6A/6B, HeapPacked5A/5B, HeapPacked4 同理按各自 packed*_len 还原长度并释放
            ...
            _ => {}
        }
        drop(self.take_box());
    }
}
```

- 因为不同压缩变体存入 `len` 字段的是**解压前逻辑长度**，释放时必须分别按 `4 + clen` 或 `packed{,6,5,4}_len(len)` 算出**当初 `Box::leak` 时的精确分配字节数**，才能保证 `Box::from_raw` 传给全局分配器的 `Layout` 完全一致。

---

### 3.2 `RawSegment::find_entry`：16B 控制组探测 + 4 槽 Stash

源码位置：`src/table.rs:1859-1867`、`src/table.rs:2387-2432`

```rust
#[inline(always)]
fn probe_group_match_or_empty(group: &[u8; GROUP_SIZE], tag: u8) -> (u16, u16) {
    let mut match_mask = 0u16;
    let mut empty_mask = 0u16;
    for (i, &b) in group.iter().enumerate() {
        match_mask |= ((b == tag) as u16) << i;
        empty_mask |= ((b == EMPTY) as u16) << i;
    }
    (match_mask, empty_mask)
}
```

```rust
    #[inline(always)]
    pub fn find_entry(&self, key: &[u8], h: u64) -> Option<(usize, &RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;

        loop {
            let (match_mask, empty_mask) = probe_group_match_or_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return Some((slot_idx, entry));
                }
                bits &= bits - 1;
            }

            if empty_mask != 0 {
                return None;
            }

            step += GROUP_SIZE;
            if step == 2 * GROUP_SIZE && self.stash_count > 0 {
                for s in 0..STASH_CAP {
                    if self.stash_ctrl[s] == tag {
                        let slot_idx = self.capacity + s;
                        if let Some(entry) = self.slot_entry(slot_idx)
                            && fast_slice_eq(entry.key.as_ref(), key)
                        {
                            return Some((slot_idx, entry));
                        }
                    }
                }
            }
            if step >= self.capacity {
                return None;
            }
            idx = (idx + step) & self.mask;
        }
    }
```

**逐行拆解亮点：**
- **缓存行重叠预取**：第 2393 行 `prefetch_read(&self.slot_idx[idx])` 在读取控制组前就触发 `slot_idx[idx]` 的缓存行加载，把两次串行 cache miss 并行化。
- **三角步长探测（Triangular Probing）**：`step` 按 `16, 32, 48...` 递增，`idx = (idx + step) & mask`。在容量为 2 的幂的表中，该序列保证不重复遍历每一个 16B 组。
- **遇到 `EMPTY` 立即止步**：`DELETED`（`0xFE`）不中断探测链，只有 `EMPTY`（`0xFF`）才说明 Key 不可能出现在更后面的组中。
- **Stash 溢出槽检查**：在探测完前 2 个组（`step == 2 * GROUP_SIZE`）且仍未遇到 `EMPTY` 时，顺手检查 4 字节的 `stash_ctrl`（高负载下少数冲突键会被放进 Stash，减少长探测链并推迟分裂）。
- **位遍历技巧**：`bits.trailing_zeros()` 找最低位 1，`bits &= bits - 1` 清掉该位，搭配 `fast_slice_eq`（`src/table.rs:2351-2383` 用重叠的 4B/8B 整数比较代替逐字节循环）极快完成 Key 核对。

---

### 3.3 `RudisFlatTable::split_or_grow_segment`：DashTable 单段分裂

源码位置：`src/table.rs:2874-2974`（节选核心分裂分支）

```rust
    fn split_or_grow_segment(&mut self, mut dir_idx: usize, mut seg_id: usize, mixed_hash: u64) {
        while self.segments[seg_id].growth_left == 0 {
            let seg_items = self.segments[seg_id].items;
            let seg_cap = self.segments[seg_id].capacity;
            ...
            // 1. 有效条目 < 50%（墓碑占多数）-> 原地重建清 DELETED，不分裂
            if seg_items * 2 < seg_cap {
                self.segments[seg_id].rebuild(seg_cap);
                ...
                break;
            }
            // 2. 初始单段尚未达到 SEG_CAP (1024) -> 原地翻倍
            if seg_cap < SEG_CAP {
                let new_cap = (seg_cap * 2).min(SEG_CAP);
                self.segments[seg_id].rebuild(new_cap);
                ...
                break;
            }
            // 3. 可扩展哈希分裂：1024 槽段 -> 两个 1024 槽段
            let d = self.segments[seg_id].local_depth;
            if d == self.global_depth {
                let len = self.directory.len();
                self.directory.reserve(len);
                for i in 0..len {
                    self.directory.push(self.directory[i]); // 目录翻倍，前后两半镜像
                }
                self.global_depth += 1;
                self.dir_mask = self.directory.len() - 1;
                dir_idx = self.dir_index(mixed_hash);
            }

            let mut seg_zero = RawSegment::new(SEG_CAP, d + 1);
            let mut seg_one = RawSegment::new(SEG_CAP, d + 1);
            let bit_shift = SEG_SHIFT + (d as usize);

            // 先哈希统计两边条目数，精确预分配 Arena（零多余内存）
            let moved: Vec<(RudisEntry, u16, u64)> = self.segments[seg_id]
                .drain_entries()
                .map(|(entry, acc)| (entry, acc, mix_hash(hash_key(&entry.key))))
                .collect();
            let ones = moved.iter().filter(|(_, _, h)| (h >> bit_shift) & 1 == 1).count();
            seg_zero.reserve_entries_exact(moved.len() - ones);
            seg_one.reserve_entries_exact(ones);
            for (entry, acc, h) in moved {
                let cost = entry_cost(&entry);
                if ((h >> bit_shift) & 1) == 0 {
                    seg_zero.data_est += cost;
                    seg_zero.insert_migrated(entry, h, acc);
                } else {
                    seg_one.data_est += cost;
                    seg_one.insert_migrated(entry, h, acc);
                }
            }
            ...
            self.segments[seg_id] = seg_zero;
            let new_seg_id = self.segments.len();
            self.segments.push(seg_one);
            self.capacity = self.segments.len() << SEG_SHIFT;

            // 把所有“低 d 位相同、第 d 位为 1”的目录槽改指向 new_seg_id
            let base = dir_idx & ((1usize << d) - 1);
            let step = 1usize << (d + 1);
            let mut i = base | (1usize << d);
            while i < self.directory.len() {
                self.directory[i] = new_seg_id as u32;
                i += step;
            }

            dir_idx = self.dir_index(mixed_hash);
            seg_id = self.directory[dir_idx] as usize;
        }
    }
```

- **为什么单次分裂延迟极低？** 无论全表有 100 万还是 1 亿个 Key，每次分裂**只迁移这 1 个段里的 ~900 个条目**（约 40 KB，完全驻留 L2 Cache），耗时微秒级；即使触发 `directory` 翻倍，也只是复制一个 `Vec<u32>`（1000 万 Key 对应目录也才几十 KB）。
- **低位目录路由的妙处**：`dir_index` 取 `mix_hash(h) >> 10` 的低 `global_depth` 位，因此目录翻倍时只需把旧目录完整追加一份到末尾（第 `global_depth` 位为 0 和为 1 暂时指向同一段），分裂段时只需按步长 `1 << (d + 1)` 改写“第 `d` 位为 1”的那些目录项即可。

---

### 3.4 `ShardDb` / `RudisTable` 读写热路径与双轨过期清理

**① 读路径（`src/table/string.rs:13-57`）：**

```rust
    #[inline(always)]
    pub fn get_with_hash(&mut self, key: &[u8], h: u64) -> Result<Option<Bytes>, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
            {
                if !crate::connection::access_expired_allowed() && crate::clock::now() >= expire_at
                {
                    self.expire_slot(idx);
                    crate::server_stats::note_key_lookup(false);
                    return Ok(None);
                }
                crate::hot_cache::invalidate_hash(h);
            }
            crate::server_stats::note_key_lookup(true);
            let entry = if entry.val.string_needs_share() {
                if let Some(e) = self.table.get_slot_mut_no_touch(idx) {
                    e.val.share_string(); // >=256B 的 Heap 首次读取时原地升级为 Shared
                }
                match self.table.get_slot(idx) {
                    Some(e) => e,
                    None => return Ok(None),
                }
            } else {
                entry
            };
            let val_ref = match &entry.val {
                RudisValue::Cooled(cv) => &cv.val,
                other => other,
            };
            let res = match val_ref {
                RudisValue::String(b) => Ok(Some(b.to_bytes())),
                RudisValue::Int(n) => Ok(Some(Self::format_i64(*n))),
                RudisValue::HyperLogLog(regs) => Ok(Some(Bytes::copy_from_slice(&regs[..]))),
                _ => Err(errors::WRONGTYPE),
            };
            if !crate::connection::CLIENT_NO_TOUCH.get() {
                self.table.touch_slot(idx); // 更新 16-bit LRU/LFU
            }
            res
        } else {
            crate::server_stats::note_key_lookup(false);
            Ok(None)
        }
    }
```

**② 写路径原地覆写快路径（`src/table.rs:4647-4673`）：**

```rust
        let (existing, candidate_idx) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && let Some(entry) = self.table.get_slot_mut(idx)
            && Self::parse_i64_bytes(&value).is_none()
            && let RudisValue::String(ref mut cs) = entry.val
            && cs.try_overwrite_in_place(&value)
        {
            if !keepttl {
                Self::update_entry_expiry(
                    &mut self.num_expires,
                    &mut self.data_bytes,
                    entry,
                    expire_in,
                );
            }
            return None;
        }
        let val = if let Some(int_val) = Self::parse_i64_bytes(&value) {
            RudisValue::Int(int_val)
        } else {
            RudisValue::String(CompactStr::from(value))
        };
        self.set_prepared_with_hash(&key, h, existing, candidate_idx, val, expire_in, keepttl)
```

- 对于频繁更新定长 Value（如 memtier/YCSB 基准中的固定 100B/1KB payload）的 `SET`，`try_overwrite_in_place`（`src/compact.rs:1873-1947`）直接往已有独占堆缓冲区里 `memcpy` 或重新位压缩，**省去一次 `malloc` + 一次 `free`**，连 `data_bytes` 都不用重算。

**③ 主动过期抽样循环（`src/table.rs:6308-6345`）：**

```rust
    pub fn active_expire_cycle(&mut self) -> usize {
        if crate::connection::is_client_paused().is_some()
            || crate::connection::PAUSE_CRON.load(atomic::Ordering::Relaxed)
        {
            return 0;
        }
        let mut expired_count = 0;
        if !self.hash_field_expires.is_empty() {
            expired_count += self.evict_expired_hash_fields_sample(8);
        }
        if self.num_expires == 0 || self.table.is_empty() {
            return expired_count;
        }
        let bound = self.table.cursor_bound();
        if bound == 0 {
            return expired_count;
        }

        let mut checked = 0;
        let mut slots_scanned = 0;
        let max_scan = bound.min(512);
        while checked < 20 && slots_scanned < max_scan && self.num_expires > 0 {
            let cur = self.sample_cursor % bound;
            self.sample_cursor = (self.sample_cursor + 1) % bound;
            let idx = self.table.cursor_to_global_idx(cur);
            if let Some(entry) = self.table.get_slot(idx)
                && entry.expire_at().is_some()
            {
                if self.check_expired_slot(idx) {
                    expired_count += 1;
                    inc_expired_keys_active();
                }
                checked += 1;
            }
            slots_scanned += 1;
        }
        expired_count
    }
```

- `ShardDb::active_expire_cycle`（`src/shard.rs:3287-3313`）遍历当前 DB 与其余含过期键的 DB，每次最多扫描 512 个槽位、检查 20 个带 TTL 的 Key，严格限制单次 cron 的时间片，并在之后 `drain_dropped_tier()` 清理关联冷存储。

---

## 4. Rust 语法与惯用法小课堂

本章代码几乎是一本“现代高性能 Rust 内存布局与底层优化教科书”，拆解 5 个最硬核的知识点：

### 4.1 编译期尺寸断言与 Niche 优化
```rust
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```
- `const _: () = ...` 定义一个匿名常量，强制编译器在编译期求值。如果某天有人往 `RudisValue` 里不小心加了一个 24 字节的未 `Box` 变体，**编译会直接报错**，彻底杜绝内存膨胀回退。
- **Niche（空洞值）**：像 `NonZeroU64`（不可能为 0）、`NonNull<u8>`（不可能为空指针）、只有少量变体的 `enum`（tag 字节有大量未用值），编译器会把外层 `Option` 或外层 `enum` 的判别式直接塞进这些“合法范围内不可能出现的值”里，从而实现 `size_of::<Expiry>() == 8`、`size_of::<Option<CompactKey>>() == 24`、`size_of::<RudisValue>() == 16`。

### 4.2 拆包胖指针 + `ManuallyDrop` 防 Double-Free
Rust 的 `Box<[u8]>` 是 16 B 胖指针。`CompactStr::from_box` 用 `Box::leak` 暂时“放弃” Rust 的自动释放，把指针存进 `NonNull<u8>`，长度存进 `u32`，自己承担释放责任（自定义 `Drop`）。  
在 `take_box(&mut self)` 里，为什么必须写：
```rust
let taken = std::mem::ManuallyDrop::new(std::mem::take(self));
```
因为一旦我们把 `taken` 里的裸指针交给了 `Box::from_raw(raw)`，这块内存就归新返回的 `Box<[u8]>` 管了。如果不用 `ManuallyDrop` 包住 `taken`，函数返回时 `taken` 会触发 `CompactStr::drop`，把同一块内存再释放一次——**立刻 Double-Free（严重 UB）**！  
同时，由于结构体里包含了裸指针 `NonNull<u8>`，编译器默认不再自动实现 `Send` 和 `Sync`，因此需要开发者审查独占所有权不变式后手写 `unsafe impl Send/Sync for CompactStr`（`src/compact.rs:861-864`）。

### 4.3 SWAR 位并行、BMI2 运行时硬件分派与 `write_unaligned`
`pack7_u64`（`src/compact.rs:869-873`）把 8 个 7-bit ASCII 字节挤进 56 bit，用的是 **SWAR（SIMD Within A Register）** 三步蝴蝶归并：
- 第 1 步：把相邻 2 个 7-bit 拼成 4 组 14-bit；
- 第 2 步：把相邻 2 组 14-bit 拼成 2 组 28-bit；
- 第 3 步：把 2 组 28-bit 拼成 1 组 56-bit。

而在支持 BMI2 的 x86_64 CPU 上，`pack7_heap_into_ptr`（`src/compact.rs:985-1001`）在运行时用 `std::is_x86_feature_detected!("bmi2")` 动态跳转到 `#[target_feature(enable = "bmi2")]` 函数，用单条硬件指令 `_pext_u64(w, 0x7f7f_...)` 一步到位！  
写出时，因为目标地址每次步进 7 字节（`at += 7`），**几乎肯定不是 8 字节对齐的**，直接解引用 `*mut u64` 写入在 Rust 里属于未定义行为（UB），所以必须使用 `dst.add(at).cast::<u64>().write_unaligned(p)`（`src/compact.rs:1016`）。

### 4.4 “零 `unsafe` SIMD” 与 `black_box` 安全预取
- `probe_group_match_or_empty`（`src/table.rs:1859-1867`）没有写一行 `unsafe` 汇编或 `_mm_cmpeq_epi8`，而是对定长数组 `&[u8; 16]` 写了个极简循环。因为 x86_64 默认启用 SSE2，LLVM 的自动向量化器会把它精准编译为 `pcmpeqb` + `pmovmskb` 两条指令，既享受 SIMD 性能又保持 100% safe Rust。
- `prefetch_read<T: Copy>(r: &T)`（`src/table.rs:2016-2018`）用 `std::hint::black_box(*r)` 防止编译器优化掉一次普通加载，无需 `_mm_prefetch` 就能触发硬件缓存行预取（而在 `src/shard.rs:16-34` 批量预取多条缓存行时，则仍显式使用了 `x86_64::_mm_prefetch`）。

### 4.5 Rust 2024 的 `+ use<>` 精确生命周期捕获
看 `src/table.rs:2178`：
```rust
fn drain_entries(&mut self) -> impl Iterator<Item = (RudisEntry, u16)> + use<>
```
`Cargo.toml` 使用的是 `edition = "2024"`。在 Rust 2024 中，`impl Trait` 返回值默认会捕获函数签名里的所有生命周期（包括 `&mut self` 的匿名生命周期），导致调用者在迭代器存活期间无法再访问 `self`。但 `drain_entries` 内部已经用 `std::mem::take` 把 `Vec` 偷出来了，返回的迭代器根本不借用 `self`！加上 `+ use<>` 明确告诉编译器“不捕获任何生命周期”，调用者才能在 `split_or_grow_segment` 里边遍历边自由修改 `self`。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以严格 Human Reviewer 视角逐行审计 `src/compact.rs`、`src/table.rs` 和 `src/shard.rs` 后，核实到以下 **真实缺陷与风险**（按严重程度排序）：

### 5.1 真实 Bug 与高风险隐患

| 级别 | 位置 | 问题描述与影响 | 建议修复 |
|---|---|---|---|
| **高（性能退化 Bug）** | `src/table.rs:4378-4385` (`RudisTable::try_evict_one_key_with`) | **`volatile-ttl` 策略遗漏了 `checked += 1`！** 对比同函数的 `by_age` 分支（L4398）和 `else` 分支（L4402）均有 `checked += 1`，但 `policy_lower.contains("ttl")` 分支从未递增 `checked`。导致在 `volatile-ttl` 淘汰策略下，`while checked < samples && attempts < bound` **每次淘汰都退化为遍历全表 `bound` 个槽位的 $O(N)$ 扫描**，百万键规模下会严重卡死事件循环。 | 在 `src/table.rs:4384` 的 `if policy_lower.contains("ttl")` 分支内补上 `checked += 1;`。 |
| **中（死代码 / 账本隐患）** | `src/table.rs:2566-2570` 与 `2589-2603` (`RawSegment::insert_at`) | **重复的 Arena 扩容逻辑导致死代码**：`hole.is_none()` 时 L2567 已调用 `self.reserve_entry()` → `grow_arena()`，保证 `entries.len() < entries.capacity()`；因此 L2589 处的 `if self.entries.len() == self.entries.capacity()` **永远不可达**（明显是两次修改策略叠加留下的残余）。且万一该分支被触发，它未将新增字节计入 `grown`，会导致 `seg_heap_bytes` 统计漂移。 | 删除 L2589-2603 的死代码分支，统一由 `reserve_entry()` / `grow_arena()` 负责 Arena 扩容与字节记账。 |
| **中（HashDoS / 溢出）** | `src/table.rs:1786-1788`、`2908-2934` (`hash_key` + `split_or_grow_segment`) | **`fxhash::hash64` 无随机种子 + 分裂无深度上限**：`fxhash` 是非加密确定性哈希，攻击者可离线构造 ~900 个同哈希 Key 迫使 `split_or_grow_segment` 不断倍增 `directory` 直至 OOM；若局部深度 `d >= 54`，`bit_shift = 10 + d >= 64` 还会触发 `h >> bit_shift` 移位溢出 panic（debug）或死循环（release）。 | 为不可信网络暴露场景提供可选随机种子（如 `ahash`/`foldhash`），并在 `split_or_grow_segment` 限制最大 `global_depth` 或增加防死循环保护。 |
| **低（公有契约风险）** | `src/table.rs:2552-2554` (`RawSegment::find_or_prepare_insert_raw`) | 该方法为 `pub`，当探测走完 `step >= self.capacity` 仍无空位时返回 `(None, first_free.unwrap_or(idx))`。如果外部调用者未先确保 `growth_left > 0`，`unwrap_or(idx)` 会返回一个**已占用槽位**，在 release 模式下造成静默覆写与条目泄露。 | 收窄可见性为 `pub(crate)` 或在 `first_free` 为 `None` 时 `unreachable!` / 返回 `Option<usize>`。 |
| **低（反序列化 `.unwrap()` 与 OOM）** | `src/table.rs:1180-1203` (`decode_stream_chunk`)、`src/table.rs:5598, 5667`、`src/compact.rs:1136` | ① `decode_stream_chunk` 在 `L1182`、`L1191` 直接按未校验上限的 `count`/`num_fields` 执行 `Vec::with_capacity`，损坏数据可瞬间 OOM；② `rename`（L5598）和 `copy_with_hydrated`（L5667）的 `.unwrap()` 隐式依赖 `check_expired_slot` 不会搬移 `slot_idx` 槽位号，耦合较脆弱；③ `compact.rs:1136` 的 `data[..14].try_into().unwrap()` 可改为 `first_chunk::<14>()`。 | 对反序列化 `with_capacity` 做剩余字节上限裁剪（如 `.min(remaining / min_entry_size)`）；将关键 `.unwrap()` 替换为 `.expect("...")` 或安全匹配。 |
| **极低（冗余字段/注释陈旧）** | `src/compact.rs:717-720`、`1099-1100` | `CompactStr::Packed { len: u8, data: [u8; 14] }` 仅在 `n == 16` 时构造（15 B 已被 `Inline15` 截走），`len` 恒为 16，但 `pack7` 注释仍写 “Packs 15 or 16 ASCII bytes”。 | 清理注释，必要时简化为 `Packed16([u8; 14])` 省去无意义字段匹配。 |

### 5.2 `unsafe` 专项审计结论（未发现 UB）

- **`src/compact.rs`**：全部 `unsafe` 块（`Send`/`Sync` 实现 L861/L864；`pack7_heap_into_ptr*` 的 `write_unaligned` 与 `Vec::set_len` L985-1053；`BMI2` 特性门控 L987/L1058；`Heap`/`HeapPacked*`/`HeapCompressed` 的 `slice::from_raw_parts` L1263-1297, L1398；`take_box` 的 `ManuallyDrop` + `Box::from_raw` L1412-1420；`Drop` L1686-1725；`try_overwrite_in_place` 的 `copy_nonoverlapping` L1877-1942）经逐一核验，**无未对齐读写、无 aliasing 冲突、无 double-free、无内存泄漏**。需要注意一处行为细节：`HeapCompressed::extend_into`（L1327）与 `view`（L1533）在 LZF 解压出错时会静默忽略/返回空 `Vec`。
- **`src/table.rs`**：全文件仅 `coarse_now_ms`（L1992）与 `coarse_now_secs`（L2005）两处 `unsafe`，调用 Linux `libc::clock_gettime(CLOCK_MONOTONIC_COARSE, &mut ts)`，局部变量已初始化且指针有效，无 UB（注意仅支持 Linux 目标平台）。

---

## 6. 验证入口

在仓库根目录执行以下命令，可分别验证紧凑字符串、DashTable 核心引擎、单核 `ShardDb` 及端到端内存行为：

```bash
# 1. 运行 CompactKey / CompactStr（含 4/5/6/7-bit 位压缩、BMI2/portable 一致性、LZF、原地覆写）全部单元测试
cargo test --lib compact::tests

# 2. 运行 RudisFlatTable（DashTable 分裂/合并/Arena 不变式）与 RudisTable 单元测试
cargo test --lib table::tests

# 3. 运行 ShardDb（含打包响应 slab、过期清理、淘汰日志）单元测试
cargo test --lib shard::tests

# 4. 运行内存核算与淘汰相关端到端测试
cargo test --test e2e_memory

# 5. 使用 Miri 检查 src/compact.rs 中的 unsafe 指针、对齐、Stacked Borrows 与内存泄漏
#    (需要 nightly 工具链及 miri 组件；Miri 下会自动跳过 x86 BMI2 路径并检验纯 Rust 路径与 Drop/take_box)
cargo +nightly miri test --lib compact::tests
```
