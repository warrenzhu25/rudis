# 第 5 章：紧凑集合数据结构与 Stream 引擎

> 本章精读目标：`src/table/hash.rs`、`src/table/stream.rs`、`src/table.rs`（`RudisSet` / `RudisZSet` / `RudisStream`），以及底层紧致容器 `src/smallhash.rs`、`src/packedhash.rs`、`src/packedlist.rs`、`src/packedset.rs`、`src/packedzset.rs`、`src/zindex.rs`、`src/pagestore.rs`  
> 核心问题：Rudis 如何用一套共享的 **4 KiB `PageStore` + 窄/宽句柄自适应升级** 体系，把 Hash / List / Set / ZSet 全部压到接近 Valkey `listpack` 的内存密度，同时支持 Redis 7.4/8.0 的 **Hash 字段级 TTL（`HEXPIRE`）**、**Stream 消费者组 PEL / 幂等生产者（IDMP）** 与 **冷热分块卸载（`SealedStreamChunk`）**？

---

## 1. 模块地图与调用全景

在第 4 章我们看到，`RudisEntry` 的值字段 `RudisValue` 严格锁定在 **16 字节**。除了 `String` 和 `Int` 外，所有集合与流类型都通过“小集合内联紧致打包、大集合自动晋升为 `PageStore` 索引或 BTree”的分层架构挂在 `RudisValue` 之下：

```text
                       ┌────────────────────────────────────────────────────┐
                       │         RudisValue (16 B, src/table.rs:1474)       │
                       └──────────────────────────┬─────────────────────────┘
         ┌──────────────────┬─────────────────────┼────────────────────┬──────────────────┐
         ▼                  ▼                     ▼                    ▼                  ▼
  ┌─────────────┐    ┌─────────────┐       ┌─────────────┐      ┌─────────────┐    ┌─────────────┐
  │    Hash     │    │    List     │       │     Set     │      │    ZSet     │    │   Stream    │
  │ (hash.rs)   │    │ (list.rs)   │       │  (set.rs)   │      │  (zset.rs)  │    │ (stream.rs) │
  └──────┬──────┘    └──────┬──────┘       └──────┬──────┘      └──────┬──────┘    └──────┬──────┘
         │                  │                     │                    │                  │
   ┌─────┴─────┐            ▼                     ▼              ┌─────┴─────┐            ▼
   ▼           ▼     ┌─────────────┐       ┌─────────────┐       ▼           ▼     ┌─────────────┐
SmallHash  Box<...>  │ PackedList  │       │  RudisSet   │  PackedZSet  Box<...>   │ RudisStream │
(8B 裸指针) PackedHash│ (VecDeque   │       │ • Small:    │  (单块有序   ZIndex     │ • entries:  │
单块堆内存  HashTable │  <Chunk>)   │       │   Vec<Entry>│   字节缓冲)  HashTable │   BTreeMap  │
varint打包  +PageStore│ • Packed4KB │       │ • Full(>64):│  <=128项     +有序Runs │ • groups:   │
<=max_entries         │ • Big(Bytes)│       │   PackedSet │  且<=64B     +PageStore│   PEL+Cons  │
且<=max_value         └─────────────┘       │   HashTable │  (src/       (src/     │ • idmp_*    │
(smallhash.rs)        (packedlist.rs)       │   +PageStore│   packedzset  zindex.rs│ • nodes     │
                                            └──────┬──────┘   .rs)        )        │ • sealed_*  │
         │                                         │                    │          └─────────────┘
         └──────────────► 共享底层页存储 ◄─────────┴────────────────────┘
                   ┌────────────────────────────────────────────────────────┐
                   │   PageStore<H: Handle> (src/pagestore.rs:183)          │
                   │   • Page 0 内联在所有者中，省一次指针跳转                │
                   │   • 4 KiB 页对齐 jemalloc 尺寸类，>1 KiB 独占一页       │
                   │   • u32 句柄 (page<<12|off, 2^20 页) -> 自动宽化 u64   │
                   │   • 删除置 dead bit，死字节 >=50% 时原地紧凑并重指句柄  │
                   └────────────────────────────────────────────────────────┘

  旁路元数据（挂在 RudisTable 上，src/table.rs:3676）：
  • hash_field_expires: HashMap<Bytes, HashMap<Bytes, Instant>>
    └─► 惰性清理 (purge_expired_hash_fields) + 副本隐藏视图 (replica_hidden_fields)
        + 后台主动抽样 (evict_expired_hash_fields_sample)
```

### 五大集合的共性设计哲学

1. **小大双态无缝晋升（Small → Full）**：
   - **Hash**：`SmallHash`（单块堆内存线性扫描）→ 超过 `HASH_MAX_ENTRIES` 或字段/值长度超过 `HASH_MAX_VALUE` 时晋升为 `Box<PackedHash>`（`hashbrown::HashTable<H>` + `PageStore<H>`）。
   - **Set**：`RudisSet::Small(Vec<SmallSetEntry>)`（预存 `u64` hash + `CompactKey`）→ 超过 `SMALL_SET_LIMIT = 64` 晋升为 `Box<PackedSet>`。
   - **ZSet**：`RudisZSet::Small(PackedZSet)`（单块有序字节缓冲）→ 超过 `SMALL_ZSET_LIMIT = 128` 或单成员 `> SMALL_ZSET_MAX_VALUE = 64 B` 晋升为 `Box<ZIndex>`。
   - **List**：统一由 `PackedList` 管理，`<= 63 B` 的短元素打包进 4 KiB `Chunk::Packed`，长元素直接零拷贝共享 `Chunk::Big(Bytes)`。
2. **绝不给每个元素单独分配堆内存**：传统的 `HashMap<Bytes, Bytes>` 或 `BTreeSet<(OrderedScore, Bytes)>` 每个元素要付 32–64 B 句柄 + 额外堆分配（或钉住整个请求缓冲区）。`PageStore` 把多个成员紧密拼进 4 KiB 页，哈希表或有序数组里只存 **4 字节 `u32` 句柄**。
3. **窄句柄起步、按需宽化（Narrow `u32` → Wide `u64`）**：`PackedHash`、`PackedSet`、`ZIndex` 均以 `Inner<u32>` 起步（可寻址 $2^{20}$ 页 ≈ 4 GiB），超限时通过冷路径 `widen()` 一次性切换到 `Inner<u64>`，既省 50% 索引内存又无硬上限。
4. **单核无锁的副本与过期一致性**：Hash 字段级 TTL 与 Stream 消费者组 PEL 都在单核 `RudisTable` 内原地完成；同时考虑了 Redis 主从复制语义——只读副本不主动删过期字段，而是通过 `HiddenFields` 视图在读路径屏蔽，等主库同步 `HDEL`。

---

## 2. 核心数据结构逐字段拆解

### 2.1 `PageStore<H>`：大 Hash / Set / ZSet 共享的紧凑页引擎

源码位置：`src/pagestore.rs:68-190`

```rust
pub trait Handle: Copy + Eq + Default + std::fmt::Debug {
    fn max_pages() -> usize;
    fn pack(page: usize, off: usize) -> Self;
    fn page(self) -> usize;
    fn off(self) -> usize;
}
// u32: ((page as u32) << 12) | off as u32   (支持 2^20 个 4 KiB 页)
// u64: ((page as u64) << 32) | off as u64   (支持近 2^32 页)

#[derive(Clone, Debug, Default)]
struct Page {
    buf: Vec<u8>,   // 条目格式: [varint(len << 1 | dead)][payload...]
    dead: usize,    // 本页已删除条目的累计字节数
}

#[derive(Clone, Debug, Default)]
struct Pages {
    first: Page,    // Page 0 内联在所有者结构体里，省一次 Vec 堆跳转
    rest: Vec<Page>,
    n: usize,
}

#[derive(Clone, Debug)]
pub struct PageStore<H> {
    pages: Pages,
    free_pages: Vec<u32>,            // 全空页复用栈
    current: u32,                    // 当前接收追加的页号，无则为 u32::MAX
    _h: std::marker::PhantomData<H>,
}
```

- **单条记录零额外标记位**：每条记录头部的 varint 存的是 `(len << 1) | dead`（`src/pagestore.rs:52-65`），最低位 `bit 0` 就是墓碑位！删除一条记录只需 `p.buf[h.off()] |= 1` 并累加 `p.dead`（`src/pagestore.rs:292-293`）。
- **两段式原地压缩协议**：当一页的 `dead * 2 >= used`（死字节过半）时，`PageStore::release` 返回该页号。所有者先调用只读的 `store.moves(page)`（`src/pagestore.rs:314-337`）拿到所有存活条目的 `(old_handle, new_handle, payload)`，趁页面还未改动算好哈希/二分位置；再调用 `store.compact(page)`（`src/pagestore.rs:341-363`）用 `copy_within` 原地前移并 `shrink_to_fit()` 归还尾部内存；最后把哈希表/有序块里的旧句柄批量改成新句柄。
- **jemalloc 尺寸类对齐**：`PAGE_BYTES = 4096`，超 `OWN_PAGE_MIN = 1024` 的大负载独占一页（偏移为 0），避免大对象把普通页切碎。

---

### 2.2 Hash 双态引擎：`SmallHash` 与 `PackedHash`

**① `SmallHash`（8 字节指针直指单块堆内存）**  
源码位置：`src/smallhash.rs:80-95`

```rust
const HDR: usize = 8; // [count: u32][len: u32]

pub struct SmallHash {
    ptr: std::ptr::NonNull<u8>, // 指向 [count: u32][len: u32][pairs...]
}
```

```text
SmallHash 堆内存布局（4 字节对齐，精确分配，零 Vec capacity 浪费）：
┌────────────┬────────────┬──────────────┬─────────┬──────────────┬─────────┬─────┐
│ count: u32 │  len: u32  │ varint(flen) │ field 0 │ varint(vlen) │ value 0 │ ... │
└────────────┴────────────┴──────────────┴─────────┴──────────────┴─────────┴─────┘
◄──────── 8 B 头 ────────►◄──────────────────── len 字节 ────────────────────────►
```

- **为什么手写 `NonNull<u8>` 而不是 `Box<Vec<u8>>`？** `RudisValue` 只有 16 B，放一个 `Vec<u8>`（24 B）会撑爆 enum，若包一层 `Box<SmallHashInner>` 则每次查找都要跳两次指针并多付一次 32 B 堆分配。把 `[count: u32][len: u32]` 直接塞进分配块头部后，`SmallHash` 本体只有 **8 字节**，可直接内嵌在 `RudisValue::SmallHash(SmallHash)` 里，**一次分配、一次解引用**。

**② `PackedHash`（`src/packedhash.rs:59-64`, `212-219`）**

```rust
struct Inner<H> {
    dict: hashbrown::HashTable<H>, // 每个槽仅存 4 B (u32) 或 8 B (u64) 句柄
    store: PageStore<H>,           // payload = [varint flen][field][value]
    len: usize,
}

enum Repr { Narrow(Inner<u32>), Wide(Inner<u64>) }
pub struct PackedHash(Repr);
```

- 注意 `PackedHash` 的 payload 里**不存 `vlen`**！因为 `PageStore` 本身已经记录了整条 payload 总长度，所以只需编码 `varint(flen)`，剩下的字节全是 `value`（`src/packedhash.rs:33-52`）。
- 更新已有字段时，若新旧 `value` 等长，直接在 `PageStore::get_mut(old)` 原地 `copy_from_slice`（`src/packedhash.rs:104-108`），零分配、零碎片。

---

### 2.3 `PackedList`：类 Redis Quicklist 的双向字节块队列

源码位置：`src/packedlist.rs:29-35`, `135-142`, `343-370`

```rust
pub const PACK_MAX: usize = 63;        // <=63 B 打包进 Packed；更长则零拷贝共享 Bytes
pub const CHUNK_MAX: usize = 4096 - 4; // 含 4 B 头刚好 4096 B，对齐分配器尺寸类
const HDR: usize = 4;                  // buf[0..2]=count: u16 LE, buf[2..4]=head: u16 LE

struct Packed {
    buf: Vec<u8>,                      // 仅 24 B，使 Chunk 保持 32 B 无须 Box
}

enum Chunk {
    Packed(Packed),                    // 存多个短元素: [varint len][bytes][rev varint len]
    Big(Bytes),                        // 存单个长元素 (>63 B)，零拷贝共享
}
const _: () = assert!(std::mem::size_of::<Chunk>() == 32);

pub struct PackedList {
    chunks: VecDeque<Chunk>,
    len: usize,
}
```

```text
Packed Chunk 内部结构（小号字节双端队列，双向可遍历）：
┌───────────┬──────────┬─────────────┬─────────────────────────────────────┐
│ count:u16 │ head:u16 │  前向空隙    │ [len][elem0][rev_len][len][elem1].. │
└───────────┴──────────┴─────────────┴─────────────────────────────────────┘
0           2          4            head                                buf.len()
                       ◄─ LPUSH 往左写 ─►                       ◄─ RPUSH 往右写 ─►
```

- **前后双编码 varint**：每个元素首尾各存一份长度（尾部是反转的 LEB128），使得 `RPOP` 和反向遍历可以从 `buf.len()` 往回精确步进（`entry_before`，`src/packedlist.rs:126-130`）。
- **`LPUSH` 不再 $O(N)$ 搬移**：预留 `buf[HDR..head]` 空隙，`push_front` 直接往 `head` 左侧写入，空隙耗尽才一次性腾挪 1/4 大小的新空隙；队列模式（`RPUSH` + `LPOP`）下当死前缀占满一半时自动 `copy_within` 回收（`src/packedlist.rs:213-219`）。

---

### 2.4 `RudisSet` & `PackedSet`

源码位置：`src/table.rs:629-643`、`src/packedset.rs:23-31`, `167-174`

```rust
const SMALL_SET_LIMIT: usize = 64;

pub struct SmallSetEntry {
    pub hash: u64,          // 预计算 fxhash，线性扫描先比 8B hash + 长度再比字节
    pub member: CompactKey, // 短成员直接内联
}

pub enum RudisSet {
    Small(Vec<SmallSetEntry>),
    Full(Box<crate::packedset::PackedSet>), // Box 化保持 RudisSet 仅 24 B
}
```

`PackedSet` 内部同样是 `Repr::Narrow(Inner<u32>) | Repr::Wide(Inner<u64>)`，其中 `Inner<H>` 除了 `dict` 和 `store` 外多了一个关键字段 **`pop_cursor: usize`**（`src/packedset.rs:30`）：
- 为什么需要 `pop_cursor`？如果每次 `SPOP` 都从哈希表 bucket 0 开始扫，排空一个 20 万成员的 Set 时会反复重扫前半段空桶，导致尾延迟飙到 1.5 ms（源码注释 `src/packedset.rs:112-116`）。记录上次停下的桶号后，完整排空只需把整张表扫一遍，均摊 $O(1)$。

---

### 2.5 `RudisZSet`：`PackedZSet` 与 `ZIndex`（替代跳表的分段有序句柄）

源码位置：`src/table.rs:36-53`, `165-177`、`src/packedzset.rs:72-76`、`src/zindex.rs:34`, `51-59`

```rust
// src/table.rs:36-53
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OrderedScore(pub f64);
impl Eq for OrderedScore {}
impl Ord for OrderedScore {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

// src/table.rs:165-177
const SMALL_ZSET_LIMIT: usize = 128;
const SMALL_ZSET_MAX_VALUE: usize = 64;

pub enum RudisZSet {
    Small(crate::packedzset::PackedZSet), // 单块有序字节: [f64 LE][varint mlen][member]
    Full(Box<crate::zindex::ZIndex>),     // 每个成员仅存一份，无双份拷贝
}
```

**`ZIndex` 核心结构（`src/zindex.rs:34`, `51-59`）：**

```rust
const CHUNK_MAX: usize = 127; // 每段预分配 128 个 u32 = 512 B，严格对齐尺寸类

struct Inner<H> {
    store: PageStore<H>,                    // payload = [score: f64 LE][member bytes]
    dict: hashbrown::HashTable<H>,          // member -> handle (O(1) 查分)
    runs: VecDeque<VecDeque<H>>,            // 按 (score, member) 排序的句柄分段队列
    len: usize,
}
```

- **为什么用 `VecDeque<VecDeque<H>>` 取代 Redis 的跳表（Skiplist）？**
  - **内存减半**：Redis 跳表每个节点平均要 1.33 层前向指针 + 后向指针 + span + dict 指针；`ZIndex` 里每个成员只在 `PageStore` 存一份，有序索引仅存 **4 字节句柄**，每 127 个句柄组成一个 512 B 连续块，缓存局部性远胜随机指针跳跃。
  - **双层 `VecDeque`**：`ZPOPMIN`/`ZPOPMAX` 直接从首/尾 run 两端弹出，既不搬移 run 内元素，删空首 run 也不搬移后续 runs。
  - **定位复杂度**：`lower_bound` 先对 `runs` 二分（比每段尾元素），再在命中段内二分，$O(\log N)$；`rank` 只需累加前面各段的 `.len()`，步数是 $N / 127$。

---

### 2.6 `RudisStream`：消息日志、消费者组 PEL、幂等表与冷分块

源码位置：`src/table.rs:873-877`, `1085-1109`, `1138-1148`, `1217-1236`

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

pub struct StreamPelEntry {
    pub consumer: Bytes,      // 为空表示已被 XNACK 归还给组等待重新认领
    pub delivery_time_ms: u64,// 为 0 表示已 NACK，优先被 XREADGROUP CLAIM 捞取
    pub delivery_count: usize,
    pub nack_seq: u64,        // NACK 递增序号，保证多条 NACK 消息按 FIFO 重投
}

pub struct StreamConsumer {
    pub name: Bytes,
    pub seen_time_ms: u64,
    pub active_time_ms: Option<u64>,
    pub pel: BTreeMap<StreamId, u64>, // 消费者私有 PEL 索引 (id -> delivery_time_ms)
}

pub struct StreamGroup {
    pub name: Bytes,
    pub last_delivered_id: StreamId,
    pub entries_read: Option<u64>,
    pub consumers: HashMap<Bytes, StreamConsumer>,
    pub pel: BTreeMap<StreamId, StreamPelEntry>, // 组级权威 PEL
    pub next_nack_seq: u64,
}

pub struct RudisStream {
    pub entries: BTreeMap<StreamId, Vec<(Bytes, Bytes)>>, // 活跃热消息
    pub last_id: StreamId,
    pub entries_added: u64,
    pub max_deleted_entry_id: StreamId,
    pub groups: HashMap<Bytes, StreamGroup>,
    pub idmp_duration: Option<u64>,       // Redis 8.0 幂等窗口时长(秒)
    pub idmp_maxsize: Option<usize>,      // 单 Producer 最大记录 IID 数
    pub idmp_producers: HashMap<Bytes, IdmpProducer>,
    pub iids_added: u64,
    pub iids_duplicates: u64,
    pub nodes: VecDeque<Vec<StreamId>>,   // 模拟 Radix Tree 宏节点，用于 XTRIM ~ 与 XINFO
    pub sealed_chunks: Vec<SealedStreamChunk>, // 已卸载到 NVMe/S3 的不可变冷块
    pub sealed_entries_count: usize,
    pub active_bytes: usize,
}
```

- **为什么组和消费者各维护一份 `pel`？** `grp.pel` 用于 `XAUTOCLAIM` / `XPENDING` 的全局范围扫描，而 `cons.pel` 让 `XREADGROUP ... 0`（读取单个消费者自己的待确认消息）和 `XGROUP DELCONSUMER` 只需遍历该消费者名下的条目。
- **幂等生产（IDMP）**：每个 `IdmpProducer`（`src/table.rs:1051-1054`）同时持有一个 `HashMap<Bytes, (StreamId, u64)>` 做 $O(1)$ 查重，以及一个 `VecDeque<Bytes>` 按插入顺序做过期/超容 FIFO 淘汰。

---

## 3. 关键热路径逐段精读

### 3.1 Hash 写入晋升与字段级 TTL 清理（`src/table/hash.rs:94-157`）

```rust
    pub(super) fn hset_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            if let Some(fmap) = self.hash_field_expires.get_mut(key) {
                for (f, _) in fields {
                    fmap.remove(f);
                }
                if fmap.is_empty() {
                    self.hash_field_expires.remove(key);
                }
            }
        }
        if let Some((idx, entry)) = self.table.find_entry_mut(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
            } else {
                if let Some(ptr) = entry.uncool() {
                    self.data_bytes = self.data_bytes.saturating_sub(24);
                    self.dropped_tier.push((ptr, true));
                }
                match &mut entry.val {
                    RudisValue::SmallHash(pairs) => {
                        let mut added = 0;
                        for (f, v) in fields {
                            if pairs.set(f, v) {
                                added += 1;
                            }
                        }
                        if pairs.len() > max_entries
                            || fields
                                .iter()
                                .any(|(k, v)| k.len() > max_value || v.len() > max_value)
                        {
                            entry.val = RudisValue::Hash(Box::new(pairs.to_map()));
                        }
                        return Ok(added);
                    }
                    RudisValue::Hash(map) => {
                        let mut added = 0;
                        for (f, v) in fields {
                            if map.insert(f, v) {
                                added += 1;
                            }
                        }
                        return Ok(added);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }
```

**精读要点：**
1. **快路径守卫**：`if !self.hash_field_expires.is_empty()`（L103）是零成本开关——只要整个 DB 没人用过 `HEXPIRE`，`HSET` 完全不碰字段过期表。
2. **先清理再覆盖**：若存在字段 TTL，先 `purge_expired_hash_fields(key)` 把已过期的字段删掉（确保覆盖过期字段时 `added` 计为 1 而不是 0），再把本次写入的字段从 `fmap` 中移除；若 `fmap` 变空则立即从外层 `hash_field_expires` 删掉该 key，恢复零开销快路径。
3. **冷数据解冻**：`entry.uncool()`（L122）处理分层存储中的 `Cooled` 状态——原地修改内存副本时，作废磁盘上的旧快照并把指针塞进 `dropped_tier` 延迟回收。
4. **原地晋升**：先在 `SmallHash` 里完成批量 `set`，再一次性检查是否超 `max_entries` 或 `max_value`，超限就调用 `pairs.to_map()` 转为 `Box<PackedHash>`。
5. **警惕对照**：紧挨在上面的单字段快路径 `hset_single_field_with_hash`（L27-82）却**完全漏掉了 L103-113 的 `hash_field_expires` 逻辑**——详见第 5 节审计！

---

### 3.2 `PackedHash` 变长更新与页压缩重指（`src/packedhash.rs:99-158`）

```rust
    fn insert(&mut self, f: &[u8], v: &[u8]) -> Result<bool, ()> {
        let hash = hash_field(f);
        if let Some(old) = self.find(f, hash) {
            let p = self.store.get_mut(old);
            let (_, cur) = split(p);
            if cur.len() == v.len() {
                let at = p.len() - v.len();
                p[at..].copy_from_slice(v);
                return Ok(false);
            }
            // Re-append first (it may fail), then retire the old entry.
            let new = self.append(f, v).ok_or(())?;
            // `append` may have compacted a page: look the bucket up again.
            let store = &self.store;
            let slot = self
                .dict
                .find_mut(hash, |&h| h != new && field_of(store.get(h)) == f)
                .expect("updated field has a bucket");
            let old = std::mem::replace(slot, new);
            if let Some(page) = self.store.release(old) {
                self.compact(page);
            }
            return Ok(false);
        }
        let h = self.append(f, v).ok_or(())?;
        let store = &self.store;
        self.dict
            .insert_unique(hash, h, |&x| hash_field(field_of(store.get(x))));
        self.len += 1;
        Ok(true)
    }

    fn compact(&mut self, page: usize) {
        let fixes: Vec<(H, H, u64)> = self
            .store
            .moves(page)
            .map(|(old, new, p)| (old, new, hash_field(field_of(p))))
            .collect();
        self.store.compact(page);
        for (old, new, hash) in fixes {
            if let Some(slot) = self.dict.find_mut(hash, |&x| x == old) {
                *slot = new;
            } else {
                debug_assert!(false, "live entry without a bucket");
            }
        }
    }
```

**精读要点：**
1. **异常安全（宽化不丢数据）**：变长更新时，故意**先 `append(f, v)` 再退休旧条目**（L110）。因为当 `u32` 页号用满时 `append` 会返回 `None`，此时旧条目和 `dict` 毫发无损，外层 `PackedHash::insert`（L278）可以安全地触发 `widen()` 把整张表升级为 `u64` 句柄再重试。
2. **精妙的 `h != new` 判据**：由于 `append` 内部可能触发退役页压缩，导致原来的 `old` 句柄已经改写成了新位置，所以不能直接拿旧 `old` 值找槽位，而是按 `h != new && field_of(...) == f` 重新定位旧槽位（L115），再用 `std::mem::replace(slot, new)` 原子替换并拿到最新旧句柄去 `release`。
3. **压缩三步曲**：`moves()`（页面未动，安全读取 field 算 hash）→ `store.compact()`（原地 `copy_within` 压缩并 `shrink_to_fit`）→ 按 `(old, new, hash)` 更新 `dict`。

---

### 3.3 `ZIndex` 分段有序插入、分裂与二分定位（`src/zindex.rs:94-183`）

```rust
    fn lower_bound(&self, score: OrderedScore, member: &[u8]) -> (usize, usize) {
        let ri = self.runs.partition_point(|r| {
            self.cmp_h(*r.back().expect("runs are never empty"), score, member) == Ordering::Less
        });
        if ri == self.runs.len() {
            return (ri, 0);
        }
        let pos =
            self.runs[ri].partition_point(|&h| self.cmp_h(h, score, member) == Ordering::Less);
        (ri, pos)
    }

    fn place(&mut self, h: H) {
        if self.runs.is_empty() {
            let mut run = Self::new_run();
            run.push_back(h);
            self.runs.push_back(run);
            return;
        }
        let (score, member) = self.entry(h);
        let (mut ri, mut pos) = self.lower_bound(score, member);
        if ri == self.runs.len() {
            ri -= 1;
            pos = self.runs[ri].len();
        }
        let run = &mut self.runs[ri];
        run.insert(pos, h);
        if run.len() > CHUNK_MAX {
            // Split into fresh exact-size runs rather than letting a run grow.
            let mut tail = Self::new_run();
            tail.extend(run.range(CHUNK_MAX / 2..));
            run.truncate(CHUNK_MAX / 2);
            self.runs.insert(ri + 1, tail);
        }
    }

    fn insert(&mut self, member: &[u8], score: f64) -> Result<Option<f64>, ()> {
        if let Some(h) = self.find(member) {
            let old = self.entry(h).0.0;
            if old.total_cmp(&score) != Ordering::Equal {
                self.unplace(h);
                self.store.get_mut(h)[..8].copy_from_slice(&score.to_le_bytes());
                self.place(h);
            }
            return Ok(Some(old));
        }
        let (h, retired) = self
            .store
            .insert(&[&score.to_le_bytes(), member])
            .ok_or(())?;
        let store = &self.store;
        self.dict
            .insert_unique(hash_member(member), h, |&x| hash_member(&store.get(x)[8..]));
        self.place(h);
        self.len += 1;
        if let Some(page) = retired {
            self.compact(page);
        }
        Ok(None)
    }
```

**精读要点：**
1. **分数更新零页分配**：当 `member` 已存在时，不删不插 `PageStore`，而是先 `unplace(h)` 摘掉有序句柄，原地改写 `PageStore` 前 8 字节 `score`（L165），再 `place(h)` 重新挂入有序位置，连 `dict` 哈希表都不用动！
2. **永不扩容的 512 B 定长 Run**：每个 `VecDeque<H>` 初始容量就是 `CHUNK_MAX + 1 = 128`（512 B）。一旦插满第 128 个元素（`run.len() > 127`），立刻一分为二（前 63 个 + 后 65 个），彻底杜绝 `VecDeque` 翻倍扩容浪费内存；删除时若某段缩到 `< CHUNK_MAX / 4` 且与后段之和 `<= CHUNK_MAX`，则在 `unplace_at`（L148-155）自动合并防碎片。

---

### 3.4 `XREADGROUP`：CLAIM 抢占、新消息投递与 Lag 估算（`src/table/stream.rs:1453-1621`）

```rust
                if id_str == ">" {
                    let mut results = Vec::new();

                    if let Some(min_idle) = claim {
                        let mut candidates: Vec<(StreamId, u64, usize, u64, Bytes)> = Vec::new();
                        for (&id, pe) in &grp.pel {
                            if !stream.entries.contains_key(&id) {
                                continue;
                            }
                            let eligible = if pe.delivery_time_ms == 0 {
                                true
                            } else {
                                now >= pe.delivery_time_ms.saturating_add(min_idle)
                            };
                            if eligible {
                                candidates.push((
                                    id,
                                    pe.delivery_time_ms,
                                    pe.delivery_count,
                                    pe.nack_seq,
                                    pe.consumer.clone(),
                                ));
                            }
                        }
                        candidates.sort_by(|a, b| {
                            if a.1 != b.1 {
                                a.1.cmp(&b.1)
                            } else if a.1 == 0 {
                                a.3.cmp(&b.3)
                            } else {
                                a.0.cmp(&b.0)
                            }
                        });
                        // ... 依次认领 candidates，更新 grp.pel / cons.pel，最多取 limit 条
                    }

                    let remaining_limit = limit.saturating_sub(results.len());
                    if remaining_limit > 0 && (*total_entries == 0 || *total_bytes < max_bytes) {
                        let mut new_entries = Vec::new();
                        let range = stream.entries.range((
                            std::ops::Bound::Excluded(grp.last_delivered_id),
                            std::ops::Bound::Unbounded,
                        ));
                        for (&id, fields) in range {
                            if new_entries.len() >= remaining_limit {
                                break;
                            }
                            let entry_bytes: usize = 20
                                + fields
                                    .iter()
                                    .map(|(f, v)| f.len() + v.len() + 10)
                                    .sum::<usize>();
                            if *total_entries > 0 && *total_bytes >= max_bytes {
                                break;
                            }
                            let claim_info = if claim.is_some() { Some((0u64, 0usize)) } else { None };
                            new_entries.push((id, fields.clone(), claim_info));
                            *total_entries += 1;
                            *total_bytes += entry_bytes;
                        }
                        // ... 推进 grp.last_delivered_id 与 grp.entries_read，非 noack 时写入 PEL
                    }
```

**精读要点：**
1. **三段式优先级排序（L1477-1485）**：当启用 `CLAIM min-idle` 时，优先抢占已被 `XNACK` 的消息（`delivery_time_ms == 0` 最小，内部按 `nack_seq` FIFO 排序）；其次按 `delivery_time_ms` 升序抢占最久未确认的超期消息；剩余额度 `remaining_limit` 才从 `Excluded(grp.last_delivered_id)` 之后读取全新消息。
2. **精确维护 `entries_read` 与 `lag`（L1568-1598）**：如果流前部没有墓碑（`!has_tombstones_ahead`）且游标在首条消息之后，每读一条直接 `entries_read += 1`；否则回退到 `estimate_distance_from_fields`（`src/table.rs:1310-1343`）根据 `entries_added`、`last_id`、`max_deleted_entry_id` 估算逻辑偏移，与 Redis `XINFO GROUPS` 的 `lag` 语义对齐。

---

### 3.5 `XTRIM` 近似与精确裁剪（`src/table.rs:6436-6520`）

```rust
        let max_limit = if approx {
            limit.unwrap_or_else(|| {
                let def = 100 * chunk_size;
                if def == 0 { 10000 } else { def.min(1000000) }
            })
        } else {
            limit.unwrap_or(usize::MAX)
        };
        let mut trimmed = 0;

        if let Some(max) = maxlen {
            if trim_strategy == StreamTrimStrategy::Acked {
                let mut to_remove = Vec::new();
                for &id in stream.entries.keys() {
                    if stream.entries.len() - to_remove.len() <= max
                        || trimmed + to_remove.len() >= max_limit
                    {
                        break;
                    }
                    if Self::is_entry_acked(&stream.groups, &id) {
                        to_remove.push(id);
                    }
                }
                for id in to_remove {
                    stream.entries.remove(&id);
                    stream.remove_entry_from_nodes(&id);
                    trimmed += 1;
                }
            } else if approx {
                while let Some(front_node) = stream.nodes.front() {
                    let node_len = front_node.len();
                    if stream.entries.len() - node_len < max {
                        break;
                    }
                    if trimmed + node_len > max_limit {
                        break;
                    }
                    let ids = stream.nodes.pop_front().unwrap();
                    for id in ids {
                        stream.entries.remove(&id);
                        // 若策略为 DelRef，则同步清理各消费者组 PEL 中的悬空引用
                        trimmed += 1;
                    }
                }
            } else {
                // 精确裁剪：逐条从 entries 头部删除并同步从 nodes 移除
```

**精读要点：**
- `RudisStream` 底层用 `BTreeMap` 存消息，并没有真正实现 Redis 的 Radix Tree + Listpack 宏节点，因此用 `nodes: VecDeque<Vec<StreamId>>` 模拟宏节点粒度（默认每节点 `STREAM_NODE_MAX_ENTRIES = 100` 条）。
- `XTRIM ~`（`approx == true`）按整块 `pop_front()` 批量删掉整个宏节点，避免单次裁剪破坏节点或超时；同时支持 Redis 8.2 引入的三种引用策略：`KeepRef`（保留 PEL 引用）、`DelRef`（级联清理 PEL）、`Acked`（仅删所有组都已 ACK 的条目）。

---

## 4. Rust 语法与惯用法小课堂

### 4.1 泛型内部实现 + 枚举窄/宽分发 + `macro_rules!` 去重

看 `src/packedhash.rs:212-243` 和 `src/zindex.rs:309-348`：
```rust
enum Repr {
    Narrow(Inner<u32>),
    Wide(Inner<u64>),
}
macro_rules! with {
    ($self:expr, $z:ident => $e:expr) => {
        match &$self.0 {
            Repr::Narrow($z) => $e,
            Repr::Wide($z) => $e,
        }
    };
}
```
- **为什么不用 `Box<dyn Trait>` 做动态分发？** `Inner<u32>` 和 `Inner<u64>` 的所有核心算法（哈希查找、页压缩、二分定位）代码完全一样，只是句柄宽度不同。用 `Inner<H: Handle>` 写一份泛型代码，外层用 2 变体 `enum Repr` 静态单态化，再配合 6 行 `with!` / `with_mut!` 宏做模式匹配派发，**零虚表开销、零重复代码、零堆装箱**。

### 4.2 `PhantomData<H>`：零大小的类型标记

看 `src/pagestore.rs:183-190`：
```rust
pub struct PageStore<H> {
    pages: Pages,
    free_pages: Vec<u32>,
    current: u32,
    _h: std::marker::PhantomData<H>,
}
```
`PageStore<H>` 的字段里其实根本没有存任何 `H` 值（页内容全是 `Vec<u8>`），但方法签名 `get(&self, h: H)` 和 `insert() -> Option<(H, ...)>` 需要绑定到特定的句柄类型 `u32` 或 `u64`。Rust 不允许结构体声明“未使用的泛型参数”，放一个 `PhantomData<H>` 既满足类型检查、防止拿 `u32` 句柄误查 `u64` 的 `PageStore`，编译后又占 **0 字节**。

### 4.3 `hashbrown::HashTable<H>` 的“外部存储”零重复键模式

标准库 `HashMap<Bytes, Bytes>` 必须把 Key 存进哈希表桶里；而 `hashbrown::HashTable<H>` 允许桶里**只存一个 4 字节句柄 `H`**，在每次查找/插入/扩容时通过闭包把 `store` 借进去算哈希和判等：
```rust
let store = &self.store;
self.dict.insert_unique(hash, h, |&x| hash_member(store.get(x)));
```
注意这里的 `let store = &self.store;` 并非多此一举！这是经典的 **Rust 字段拆分借用（Split Borrow）**：如果闭包里直接写 `self.store.get(x)`，闭包会捕获整个 `&self`，与外层 `&mut self.dict` 冲突报错；先把 `&self.store` 绑到局部变量 `store`，编译器就能证明 `&mut self.dict` 与 `&self.store` 借用的是互不相交的两个字段，顺利通过借用检查。

### 4.4 `std::iter::from_fn` 构造无样板惰性迭代器

看 `src/pagestore.rs:314-337`：
```rust
pub fn moves(&self, page: usize) -> impl Iterator<Item = (H, H, &[u8])> + '_ {
    let buf = &self.pages[page].buf;
    let (mut off, mut dst) = (0, 0);
    std::iter::from_fn(move || { ... })
}
```
无需专门定义一个 `struct MovesIter<'a, H>` 再手写 `impl Iterator`，用 `std::iter::from_fn` 配合捕获局部状态 `(off, dst)` 的闭包，十几行就能写出零开销、惰性求值的流式迭代器。

### 4.5 `let` 链（Rust 2024 `if let ... && ...`）

本章在 `hash.rs` 和 `stream.rs` 中大量使用了 Rust 2024 稳定的 `if let` 链语法，例如 `src/table/hash.rs:37-40`：
```rust
if self.num_expires > 0
    && let Some(expire_at) = entry.expire_at()
    && !crate::connection::access_expired_allowed()
    && crate::clock::now() >= expire_at
```
把原本需要 3 层缩进的嵌套 `if` 压平为单一条件链，同时保持短路求值与模式绑定作用域清晰。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

逐行核验 `src/table/hash.rs`、`src/table/stream.rs`、`src/table.rs` 及底层容器后，确认以下 **真实 Bug 与架构隐患**（均已核实调用链与精确行号）：

### 5.1 真实 Bug 与高风险隐患

| 级别 | 位置 | 问题描述与影响 | 建议修复 |
|---|---|---|---|
| **高（数据丢失 Bug）** | `src/table/hash.rs:27-82` (`hset_single_field_with_hash`) | **单字段 `HSET` 热路径完全遗漏 `hash_field_expires` 处理！** 该函数被 `src/connection/squash.rs:595` 和 `src/server.rs:1559` 直接用于所有单字段 `HSET`。若某字段已通过 `HEXPIRE` 设了 TTL：① 字段已过截止时间时，单字段 `HSET` 不会先 purge，误把覆盖当更新返回 `0`（应返回 `1`），且旧过期时间留在 `hash_field_expires` 中，导致**紧接着的 `HGET` 会把刚写入的新值当场删掉**！② 即使未过期，单字段 `HSET` 也不清除旧 TTL，与多字段 `HSET`（`hset_slice_internal:103-113`）语义矛盾。 | 在 `hset_single_field_with_hash` 开头补上与 `hset_slice_internal:103-113` 一致的 `if !self.hash_field_expires.is_empty()` 清理逻辑（或非空时直接委派给 `hset_slice_internal`）。 |
| **高（状态残留 Bug）** | `src/table/hash.rs:1383-1438` (`hgetdel`) | **`HGETDEL` 删除字段或删空 Hash 时，完全没有清理 `self.hash_field_expires`！**（对比 `hdel_with_hash:1067-1082` 有完整清理）。残留的 `Instant` 不仅内存泄漏，还会在同名字段被重新 `HSET`（尤其是走上述单字段路径）后意外触发提前过期。此外 L1432 `self.table.remove(idx)` 也漏掉了 `self.recycle_value(entry.val)`。 | 在 `hgetdel` 中比照 `hdel_with_hash:1067-1082` 清理 `self.hash_field_expires` 并回收 `entry.val`。 |
| **高（协议语义 Bug）** | `src/table/stream.rs:978, 1087` (`xdelex` / `xackdel`) 及 `src/connection/local_command/keys.rs:412, 470` | **`XDELEX` 和 `XACKDEL` 吞掉 `WRONGTYPE` 错误！** 两个方法在匹配到非 Stream 类型时返回 `(vec![-1; ids.len()], 0)` 而非 `Result<..., WRONGTYPE>`，且上层 `exec_xdelex`/`exec_xackdel` 未预先检查 key 类型，导致对 String/Hash 键执行 `XDELEX`/`XACKDEL` 静默返回 `[-1, ...]`。此外 `exec_xackdel`（`keys.rs:471-473`）遗漏了 `crate::snapshot::note_changes(dirty_count as u64)`（对比 `exec_xdelex:414`）。 | 将 `xdelex`/`xackdel` 返回类型改为 `Result<(Vec<i64>, usize), &'static str>`，非 Stream 返回 `Err(errors::WRONGTYPE)`，并在 `exec_xackdel` 补上 `note_changes`。 |
| **中（Trait 契约违背）** | `src/table.rs:36-53` (`OrderedScore`) | **`PartialEq` 与 `Ord` 不一致！** `OrderedScore(pub f64)` 派生了 `PartialEq`（`-0.0 == 0.0` 为 `true`），但 `Ord` 实现用了 `f64::total_cmp`（`(-0.0).total_cmp(&0.0) == Ordering::Less`），违反了 Rust `Ord` 要求 `a == b <=> a.cmp(b) == Equal` 的核心契约；且在 ZSet 中 `-0.0` 会排在 `+0.0` 之前而不按成员字典序 tie-break。 | 在写入 ZSet 时将 `-0.0` 归一化为 `+0.0`（或让 `PartialEq` 与 `Ord` 统一逻辑，并明确按 Redis 语义归一化 `-0.0`）。 |
| **中（性能退化）** | `src/table.rs:1294-1308` (`RudisStream::remove_entry_from_nodes`) | **每次删除 Stream 条目都对 `nodes` 做全量 $O(N)$ 线性扫描！** `nodes: VecDeque<Vec<StreamId>>` 本身严格按 `StreamId` 递增有序，却用 `for` + `iter().position()` 从头扫到尾。百万条消息的流执行批量 `XDEL` 或精确 `XTRIM` 时会退化为 $O(K \cdot N)$，阻塞单核事件循环。 | 用 `nodes.partition_point(\|n\| n.last() < Some(id))` 二分定位节点，再在节点内 `binary_search(id)`，降至 $O(\log N)$。 |
| **中（快路径永久失效）** | `src/table/hash.rs:548-558` (`hpersist`) | `HPERSIST` 把某个 key 下最后一个字段 TTL 移除后，**未将空的内部 `HashMap` 从 `self.hash_field_expires` 中删除**（对比 `hgetex:628-630` 和 `hdel_with_hash:1074-1076`）。导致 `!self.hash_field_expires.is_empty()` 长期保持 `true`，拖慢同分片所有 Hash 命令。 | 在 `m.remove(f)` 后检查 `if m.is_empty() { self.hash_field_expires.remove(key); }`。 |
| **中（副本读不一致）** | `src/table/hash.rs:1160-1181` (`hlen`) | 只读副本开启 `hide_expired_keys()` 时，`purge_expired_hash_fields` 是空操作；`hget`/`hmget`/`hgetall`/`hkeys`/`hvals`/`hexists`/`hstrlen`/`httl` 均用 `replica_hidden_fields(key)` 过滤过期字段，唯独 **`hlen` 未扣除隐藏字段数**，导致副本上 `HLEN` 与 `HKEYS` 数量对不上。 | 在 `hlen` 中获取 `hidden = self.replica_hidden_fields(key)` 并扣除实际存在于 Hash 中的隐藏字段数。 |
| **中（边界偏差）** | `src/table/stream.rs:706-717` (`xread`)、`1495-1502, 1542-1549, 1633-1640` (`xreadgroup`) | `MAXSIZE` 字节上限判断写成了 `total_entries > 0 && total_bytes >= max_bytes` 而非 `total_bytes + entry_bytes > max_bytes`（对比 `xread` 的 `+` 分支 L667），导致跨过阈值的那条消息仍被装入返回，实际输出可超出 `MAXSIZE` 最多一整条大消息。 | 统一改为 `total_entries > 0 && total_bytes.saturating_add(entry_bytes) > max_bytes`。 |
| **低（精度/回放/冗余克隆）** | ① `src/table/hash.rs:633-660, 754-770` (`hgetex`/`hsetex`)；② `src/table/stream.rs:211, 236` (`xautoclaim`)；③ `src/table.rs:265-272, 408-423, 556-564` (`RudisZSet`) | ① `hgetex`/`hsetex` 用截断毫秒算 `delta_ms`（存在 `hexpire:371-373` 注释提到的 1ms 误差），且 `delta_ms <= 0` 时未检查 `access_expired_allowed()`；② `xautoclaim` 即使在 `justid == true` 或条目未达 `min_idle_time` 时仍先 `fields.clone()` 整条消息；③ `RudisZSet::Full` 的 `count`/`rem_range_by_score` 未用 `iter_from_score`，按 rank 切片未按 `runs` 块跳，均为 $O(N)$。 | ① 复用 `hexpire` 的 `now_pair()` + `unix_ms_to_instant()`；② `xautoclaim` 延迟到确认认领且 `!justid` 时再 clone；③ `ZIndex` 补齐 `iter_from_score` 与按块跳 rank。 |

### 5.2 `unsafe` 专项审计结论（未发现 UB）

本章涉及的所有底层容器里，**只有 `src/smallhash.rs` 包含 `unsafe` 代码**（`packedhash.rs`、`packedlist.rs`、`packedset.rs`、`packedzset.rs`、`zindex.rs`、`pagestore.rs`、`table/hash.rs`、`table/stream.rs` 均为 100% safe Rust！）：

- **`src/smallhash.rs`**：全部 `unsafe` 块位于 `Send`/`Sync`（L92/L94）、`Drop`（L105）、`new`（L148）、`header`/`set_header`（L160/L169）、`bytes`/`bytes_mut`（L185/L191）、`resize`（L204/L209）。经逐一核验：分配布局恒为 `(HDR + len, align = 4)` 且 `HDR = 8 > 0`（无 ZST 分配风险）；`u32` 头部读写满足 4 字节对齐；`realloc` 失败走 `handle_alloc_error` 不会置空悬垂指针；扩容新增字节先 `write_bytes(0, ...)` 再更新头部 `len`，**无未初始化读、无 double-free、无 aliasing 冲突**。唯一值得加固的边界：`varint_len`（`src/smallhash.rs:24-32` 与 `src/pagestore.rs:30-38`）对 `>= 1 << 35` 只返回 5（64 位 `usize` 理论最大 10 字节，目前受 `< 4 GiB` 限制不会触发，但建议加 `debug_assert!(n < (1 << 35))` 或像 `packedzset.rs:20-27` 一样循环计算）。

---

## 6. 验证入口

在仓库根目录运行以下命令，可独立验证本章所有紧致集合底层容器以及 Hash / Stream 协议层行为：

```bash
# 1. 验证底层页存储 PageStore（含页压缩、当前页高换手、窄/宽句柄切换）
cargo test --lib pagestore::tests

# 2. 验证 Hash 紧致容器（SmallHash 的手动 alloc/realloc 内存布局 + PackedHash）
cargo test --lib smallhash::tests
cargo test --lib packedhash::tests

# 3. 验证 List / Set / ZSet 紧致容器（PackedList 双向块、PackedSet、PackedZSet、ZIndex）
cargo test --lib packedlist::tests
cargo test --lib packedset::tests
cargo test --lib packedzset::tests
cargo test --lib zindex::tests

# 4. 验证 RudisTable 的 Hash（含 HEXPIRE/HGETEX/HSETEX）与 Stream（含 XGROUP/XCLAIM/XTRIM/IDMP）集成单测
cargo test --lib table::tests

# 5. 使用 Miri 对 src/smallhash.rs 的手写 NonNull<u8> + alloc/realloc/Drop 做严格内存安全检测
cargo +nightly miri test --lib smallhash::tests
```
