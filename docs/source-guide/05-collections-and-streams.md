# 第 5 章：紧凑集合数据结构与 Stream 引擎

> **本章回答的问题**
>
> 1. Hash、List、Set、ZSet 在元素少和元素多时各用什么结构？什么时候切换？
> 2. `PageStore` 和 `ZIndex` 怎样代替传统的指针链表和跳表？
> 3. Stream 的消费者组、PEL 和 `XREADGROUP` 是怎样实现的？
>
> **配套阅读**：建议先读[博客第 3 篇](../blog/zh-CN/03-collection-data-structures-and-memory-packing.md)、[博客第 9 篇](../blog/zh-CN/09-pubsub-streams-and-kafka-gateway.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/pagestore.rs`（约 470 行）：大 Hash / Set / ZSet 共享的 4 KiB 紧凑页存储、窄/宽句柄抽象与两段式原地压缩
> - `src/smallhash.rs` & `src/packedhash.rs` & `src/table/hash.rs`（合计约 2,100 行）：8 字节单块堆内存 `SmallHash`、大 Hash 晋升与 Redis 7.4/8.0 字段级 TTL（`HEXPIRE`）
> - `src/packedlist.rs` & `src/packedset.rs` & `src/packedzset.rs` & `src/zindex.rs`（合计约 1,700 行）：双向字节块 List、带游标防退化的 Set、以及取代跳表的分段有序句柄 `ZIndex`
> - `src/table/stream.rs` & `src/table.rs`（Stream 相关部分）：`RudisStream` 活跃消息、双索引 PEL、`XREADGROUP CLAIM`、幂等生产（IDMP）与宏节点近似裁剪

---

## 一、文件职责与完整流程

第 4 章里 `RudisValue` 被限定为 16 字节，集合类型（Hash、List、Set、ZSet）要放进这 16 字节里，同时内存密度要接近 Valkey 的 listpack，大集合还要保持 O(1) / O(log N) 的性能。所有集合遵循同样三条原则：

- **小集合打包成一整块**，一次分配、一次指针跳转就能访问；
- **大集合换成 `PageStore` 紧凑页**，不再给每个元素单独分配堆内存；
- **索引句柄先用 4 字节的 `u32`**，不够用时才整体升级为 `u64`。

### 1. `src/pagestore.rs`：大集合共用的页存储

大 Hash、大 Set、大 ZSet 都建在 `PageStore` 上。它替代了 `HashMap<Bytes, Bytes>` 那种“每个元素一次堆分配”的做法。

1. **4 KiB 的页，第一页内联。** 多个变长元素紧挨着放进 4 KiB 的页里（4 KiB 正好是 jemalloc 的一个尺寸档位）。超过 1 KiB 的大元素单独占一页，免得把普通页切碎。第 0 页直接内嵌在 `Pages` 结构体里，元素不多的大集合可以少一次指针跳转。完全空了的页放进 `free_pages` 栈，供以后复用。
2. **删除只改一个位，删多了再压缩。** 每条记录开头是一个 varint，内容是 `(长度 << 1) | dead`，最低位就是删除标记。删除一个元素只要把这个位置 1，并累加本页的“已删除字节数” `dead`。
   当一页的已删除字节达到已用空间的一半时，分两步压缩：
   1. 拥有者用只读迭代器 `moves(page)` 算出每个存活条目的“旧句柄 → 新句柄”和哈希；
   2. 调用 `compact(page)`，用 `copy_within` 把存活数据往前挪并缩小页，再把外层哈希表或有序索引里的旧句柄批量换成新句柄。
3. **句柄先窄后宽。** `Handle` trait 统一了两种句柄：`u32`（高 20 位页号 + 低 12 位页内偏移，可寻址约 4 GiB）和 `u64`。外层容器一律从 `Inner<u32>` 开始，索引内存省一半；只有页号用完时，才走一次 `widen()`，整体无损升级成 `Inner<u64>`。

### 2. Hash、List、Set、ZSet

四种集合都是“小的时候尽量紧凑，超过阈值原地升级为大结构”。

1. **Hash**（`smallhash.rs`、`packedhash.rs`、`table/hash.rs`）
   - 小 Hash 是 `SmallHash`：一块按需精确分配的堆内存，开头是 `[count: u32][len: u32]`，后面是 varint 编码的字段和值。`SmallHash` 本身只是一个 8 字节的 `NonNull<u8>` 指针，可以直接放进 16 字节的 `RudisValue`。
   - 字段数或长度超过阈值后，升级为 `Box<PackedHash>`：`hashbrown::HashTable<H>` 里只存 4 字节句柄，字段和值存在 `PageStore` 里，格式是 `[varint flen][field][value]`（值的长度不用存，因为 `PageStore` 记录了整条的长度）。更新为等长的值时直接原地覆写。
   - 字段级 TTL（`HEXPIRE`）记在旁路表 `RudisTable.hash_field_expires` 里，没用过 `HEXPIRE` 的 Hash 完全不受影响。只读从库不主动删除过期字段，而是在读的时候通过 `replica_hidden_fields` 把它们隐藏，等主库同步过来的 `HDEL`。
2. **List**（`packedlist.rs`）
   结构类似 Redis 的 quicklist：一个由字节块组成的双端队列 `VecDeque<Chunk>`，每个 `Chunk` 控制在 32 字节以内，不需要再装箱。
   - 不超过 63 字节的短元素打包进 4 KiB 的 `Chunk::Packed`。每个元素前后各存一次长度（后面那份是反向的 LEB128），所以既能正向也能反向遍历，`RPOP` 很快。块的开头预留空隙，`LPUSH` 直接往左写，不必把整块往后挪。
   - 超过 63 字节的长元素直接存成 `Chunk::Big(Bytes)`，零拷贝共享。
3. **Set**（`packedset.rs`、`table.rs`）
   - 64 个成员以内用 `RudisSet::Small(Vec<SmallSetEntry>)`：每项存 8 字节哈希和内联的 `CompactKey`，查找时线性扫描，先比哈希再比字节。
   - 超过 64 个升级为 `Box<PackedSet>`（`HashTable<H>` + `PageStore<H>`）。`PackedSet` 维护一个桶游标 `pop_cursor`：连续 `SPOP` 掏空几十万个成员时，不用每次都从 0 号桶开始扫空桶，避免尾延迟越来越高。
4. **ZSet**（`packedzset.rs`、`zindex.rs`）
   - 不超过 128 个成员、且每个成员不超过 64 字节时，用一整块有序字节缓冲 `PackedZSet`。
   - 超过后升级为 `Box<ZIndex>`。`ZIndex` 不用 Redis 的跳表，由三部分组成：
     - `PageStore` 里存唯一一份 `[score: f64][member]`；
     - `HashTable<H>` 按成员查分数，O(1)；
     - 一个“段的队列” `VecDeque<VecDeque<H>>`，按 `(score, member)` 排好序存放 4 字节句柄。每段最多 127 个句柄，正好 512 字节，满了就分段，不会整体翻倍扩容。

     相比跳表，内存少一半，缓存局部性也好得多。`ZPOPMIN`/`ZPOPMAX` 直接从首尾段弹出，不用搬移数据。更新分数时，从有序段里摘下句柄，原地改写页里的 8 字节分数，再插回新位置；哈希表不用动。

### 3. `src/table/stream.rs`：Stream

`RudisStream` 实现 Redis Stream 的消息日志、消费者组和冷热分层，分四部分。

1. **热数据、宏节点和冷数据块。**
   - 活跃消息按 `StreamId(ms, seq)` 存在 `BTreeMap` 里。
   - Redis 的近似裁剪 `XTRIM ~` 和 `XINFO` 里的节点数，都以“每 100 条一个宏节点”为单位。Rudis 用 `nodes: VecDeque<Vec<StreamId>>` 模拟这个粒度。
   - 已经写到 NVMe/S3 的历史数据块记录在 `sealed_chunks` 里，读取时和内存里的数据接在一起。
2. **两份 PEL，以及 `XREADGROUP` 的 `CLAIM`。** 每个消费者组 `StreamGroup` 和每个消费者 `StreamConsumer` 各有一份“已投递、未确认”的消息表（PEL）：
   - 组级 PEL 供 `XAUTOCLAIM`、`XPENDING` 全组扫描；
   - 消费者级 PEL 供快速列出某个消费者自己的未确认消息，以及删除消费者时清理。

   执行带 `CLAIM min-idle` 的 `XREADGROUP >` 时，按优先级依次取消息：先取被 `XNACK` 退回的（`delivery_time_ms == 0`，按 `nack_seq` 先进先出）；再取已投递但空闲最久的；还有名额，才从 `last_delivered_id` 之后读新消息。同时算出 `entries_read` 和 `lag`（能精确就精确，否则按墓碑距离估算）。
3. **Redis 8.0 的幂等生产（IDMP）。** 每个 `IdmpProducer` 同时维护一个哈希表（O(1) 判断某个 IID 是否已经写过）和一个双端队列（按时间窗口 `idmp_duration` 或条数上限 `idmp_maxsize` 先进先出地过期）。网络重试造成的重复写入会被拦下。
4. **`XTRIM` 的几种裁剪方式。** 支持逐条精确裁剪，也支持按宏节点整块 `pop_front()` 的近似裁剪；并实现了 Redis 8.2 的三种引用策略：
   - `KeepRef`：保留 PEL 里对被裁消息的引用；
   - `DelRef`：同时从各消费者组的 PEL 里删除；
   - `Acked`：只裁剪所有消费者组都已确认（ACK）的消息。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/pagestore.rs:L68-L114, L183-L373, L314-L337, L341-L363` | `Handle` / `PageStore<H>` / `moves` / `compact` | 4 KiB 紧凑页存储、窄/宽句柄抽象、惰性流式搬移与原地压缩 |
| `src/smallhash.rs:L86-L94` | `SmallHash` | 8 字节单块堆内存 Hash（手工 4 字节对齐布局、零 `Vec` 容量浪费） |
| `src/packedhash.rs:L99-L129, L144-L158, L219-L225` | `PackedHash` / `Inner<H>::insert` / `compact` | 窄/宽泛型 Hash、等长原地覆写、异常安全宽化与页压缩重指 |
| `src/packedlist.rs:L344-L348, L367-L757` | `PackedList` / `Chunk` | 32 字节双态 List 块、前后双编码 varint 与前向空隙 `LPUSH` 优化 |
| `src/packedset.rs:L174-L293` | `PackedSet` | 窄/宽泛型 Set 与 `pop_cursor` 游标（防连续 `SPOP` 尾延迟退化） |
| `src/zindex.rs:L94-L104, L112-L134, L160-L183, L316-L328` | `ZIndex` / `lower_bound` / `place` / `insert` | 512 B 定长句柄分段队列取代跳表、零页分配原地改分与二分定位 |
| `src/table/hash.rs:L27-L198` | `hset_single_field_with_hash` / `hset_slice_internal` | Hash 写入、字段级 TTL 清理、冷数据解冻与 `SmallHash` 原地晋升 |
| `src/table/stream.rs:L1387-L1669` | `xreadgroup` | `CLAIM` 三段优先级抢占、新消息投递、PEL 更新与 `lag` 维护 |
| `src/table/stream.rs:L763-L798` | `xtrim` | 宏节点近似整块裁剪、精确裁剪与 `KeepRef`/`DelRef`/`Acked` 策略 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`PageStore<H>` 紧凑页引擎与 `std::iter::from_fn` 两段式压缩

**源码位置**：`src/pagestore.rs:L182-L189, L314-L345`

```rust
#[derive(Clone, Debug)]
pub struct PageStore<H> {
    pages: Pages,            // 内部把 Page 0 直接内联在字段里，省去小集合的一次 Vec 堆跳转
    free_pages: Vec<u32>,    // 全空页复用栈
    current: u32,            // 当前接收追加的页号，无则为 u32::MAX
    // PhantomData<H> 是编译期零字节（0 B）类型标记：
    // PageStore 字段里实际存的全是 Vec<u8>，并不存 H，但方法签名绑定了 u32 或 u64 句柄。
    // 放一个 PhantomData 既满足 Rust 泛型检查，又防止拿 u32 句柄误查 u64 的 PageStore。
    _h: std::marker::PhantomData<H>,
}

// 两段式原地压缩第 1 步（只读）：在页面尚未被改动前，流式产出所有存活项的 (旧句柄, 新句柄, payload)，
// 供上层提前算好哈希或二分位置。
// 返回值 `+ '_` 绑定到 &self 生命周期，使用 std::iter::from_fn 无需专门定义迭代器结构体。
pub fn moves(&self, page: usize) -> impl Iterator<Item = (H, H, &[u8])> + '_ {
    let buf = &self.pages[page].buf;
    let (mut off, mut dst) = (0, 0);
    std::iter::from_fn(move || {
        while off < buf.len() {
            // 每条记录头部 varint 编码为 (len << 1) | dead：最低位 bit 0 就是删除墓碑位！
            let (tag, hlen) = decode_varint(&buf[off..]);
            let dead = (tag & 1) != 0;
            let len = tag >> 1;
            let rec_len = hlen + len;
            let old_off = off;
            off += rec_len;
            if !dead {
                let new_off = dst;
                dst += rec_len;
                let payload = &buf[old_off + hlen..old_off + rec_len];
                return Some((H::pack(page, old_off), H::pack(page, new_off), payload));
            }
        }
        None
    })
}
```

### 片段 2：`PackedHash` 窄/宽静态分发、字段拆分借用与异常安全更新

**源码位置**：`src/packedhash.rs:L92-L139, L214-L215`

```rust
// 用 2 变体枚举 + 泛型 Inner<H> 做静态单态化分发，再配合 macro_rules! with! 去重，
// 相比 Box<dyn Trait> 零虚表开销、零堆装箱，且稳态下每个索引槽仅占 4 字节（u32）。
enum Repr {
    Narrow(Inner<u32>),
    Wide(Inner<u64>),
}

fn insert(&mut self, f: &[u8], v: &[u8]) -> Result<bool, ()> {
    let hash = hash_field(f);
    if let Some(old) = self.find(f, hash) {
        let p = self.store.get_mut(old);
        let (_, cur) = split(p);
        // 新旧 value 等长：直接原地 copy_from_slice 覆写，0 分配、0 碎片。
        if cur.len() == v.len() {
            let at = p.len() - v.len();
            p[at..].copy_from_slice(v);
            return Ok(false);
        }
        // 变长更新的异常安全顺序：故意「先 append 新值，再退休旧值」。
        // 如果 u32 页号耗尽导致 append 返回 None，原数据毫发无损，外层可安全 widen() 到 u64 后重试！
        let new = self.append(f, v).ok_or(())?;
        // Rust 经典「字段拆分借用（Split Borrow）」：
        // 先把 &self.store 绑到局部变量 store，闭包就不会捕获整个 &self，
        // 从而允许与下面 &mut self.dict 同时合法存在。
        let store = &self.store;
        // append 内部可能触发退役页压缩导致 old 句柄已变化，所以用 `h != new && field == f` 重定位旧槽。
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
    // hashbrown::HashTable 允许桶里只存 4 字节句柄，扩容重哈希时通过闭包从外部 store 读字段。
    self.dict
        .insert_unique(hash, h, |&x| hash_field(field_of(store.get(x))));
    self.len += 1;
    Ok(true)
}
```

### 片段 3：`ZIndex` 512 B 定长句柄分段队列（取代跳表）与零页分配改分

**源码位置**：`src/zindex.rs:L94-L138`

```rust
    // 两级二分定位：先对 runs（每段尾元素）二分，再在命中段内二分，复杂度 O(log N)。
    // partition_point 是 Rust 标准库内置二分：返回首个使谓词为 false 的下标（即 C++ lower_bound）。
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
        // 永不翻倍扩容的 512 B 定长 Run：
        // 每段预分配 128 个 u32 = 512 B；插满第 128 项立刻一分为二（63 + 65），
        // 既有极佳的 L1 缓存局部性，又彻底杜绝 VecDeque 翻倍扩容浪费内存。
        if run.len() > CHUNK_MAX {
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
                // 分数更新零页分配：先摘掉有序句柄 -> 原地覆写页内前 8 字节 score -> 重新插入有序段，
                // 全程不分配新页、连 dict 哈希表都不用动！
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

### 片段 4：Hash 写入、字段级 TTL 清理、冷数据解冻与 `SmallHash` 晋升

**源码位置**：`src/table/hash.rs:L96-L159`

```rust
    pub(super) fn hset_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>,
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        // 零成本快路径守卫：只要当前 DB 没人用过 HEXPIRE，完全跳过字段过期表。
        if !self.hash_field_expires.is_empty() {
            // 先把已过期字段摘除（确保覆盖已过期字段时 added 正确计为 1），再移除本次覆写字段的旧 TTL。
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
            // Rust 2024 `if let` 链语法：把多层嵌套的 if + if let 压平为单层短路条件链。
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
            } else {
                // 若该键处于分层存储 Cooled 状态，原地修改内存副本前作废磁盘旧快照并登记延迟回收。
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
                        // 超出条目数或字段/值长度阈值：原地无缝晋升为 Box<PackedHash>。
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
                    _ => return Err(errors::WRONGTYPE),
                }
            }
        }
        // ... Key 不存在时新建 SmallHash 或 PackedHash ...
```

### 片段 5：`XREADGROUP` 的 `CLAIM` 三段优先级抢占与新消息投递

**源码位置**：`src/table/stream.rs:L1453-L1557`

```rust
                if id_str == ">" {
                    let mut results = Vec::new();

                    // 阶段 1：若指定了 CLAIM min-idle，先从组级 PEL 捞取符合抢占条件的消息。
                    if let Some(min_idle) = claim {
                        let mut candidates: Vec<(StreamId, u64, usize, u64, Bytes)> = Vec::new();
                        for (&id, pe) in &grp.pel {
                            if !stream.entries.contains_key(&id) {
                                continue;
                            }
                            // delivery_time_ms == 0 表示该消息已被 XNACK 主动退回，无条件优先抢占；
                            // 否则用 saturating_add 防溢出检查是否超过 min_idle 空闲阈值。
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
                        // 三段式优先级排序：
                        // 1) delivery_time_ms == 0（已 NACK）排最前，内部按 nack_seq FIFO 重投；
                        // 2) 其余超期消息按 delivery_time_ms 升序（最久未确认优先），再按 StreamId 打破平手。
                        candidates.sort_by(|a, b| {
                            if a.1 != b.1 {
                                a.1.cmp(&b.1)
                            } else if a.1 == 0 {
                                a.3.cmp(&b.3)
                            } else {
                                a.0.cmp(&b.0)
                            }
                        });
                        // ... 依次认领 candidates，更新 grp.pel 与新旧消费者的 cons.pel ...
                    }

                    // 阶段 2：用剩余配额从 BTreeMap 中拉取严格大于 last_delivered_id 的全新消息。
                    let remaining_limit = limit.saturating_sub(results.len());
                    if remaining_limit > 0 && (*total_entries == 0 || *total_bytes < max_bytes) {
                        let mut new_entries = Vec::new();
                        // Bound::Excluded(last_delivered_id) 开区间范围迭代，精准跳过已投递边界。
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
                            let claim_info =
                                if claim.is_some() { Some((0u64, 0usize)) } else { None };
                            new_entries.push((id, fields.clone(), claim_info));
                            *total_entries += 1;
                            *total_bytes += entry_bytes;
                        }
                        // ... 推进 grp.last_delivered_id / entries_read，非 NOACK 时写入 PEL ...
                    }
```

---

## 三、动手验证

```bash
# 1. 验证底层页存储 PageStore（页压缩、当前页高换手、窄/宽句柄切换）
cargo test --lib pagestore::tests

# 2. 验证 Hash 紧致容器（SmallHash 手动布局 + PackedHash）
cargo test --lib smallhash::tests
cargo test --lib packedhash::tests

# 3. 验证 List / Set / ZSet 紧致容器（PackedList、PackedSet、PackedZSet、ZIndex）
cargo test --lib packedlist::tests
cargo test --lib packedset::tests
cargo test --lib packedzset::tests
cargo test --lib zindex::tests

# 4. 验证 RudisTable 的 Hash（HEXPIRE/HGETEX/HSETEX）与 Stream（XGROUP/XCLAIM/XTRIM/IDMP）
cargo test --lib table::tests

# 5. 使用 Miri 对 src/smallhash.rs 的手写 NonNull<u8> + alloc/realloc/Drop 做严格内存安全检测
cargo +nightly miri test --lib smallhash::tests
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **已修复** | `src/table/hash.rs:L27-L95` | `hset_single_field_with_hash` 曾遗漏 `hash_field_expires` 清理，导致覆盖带 TTL 字段后被旧 TTL 误删；已补齐与多字段路径一致的清理逻辑 |
| **已修复** | `src/table/hash.rs:L1397-L1462` | `hgetdel` 删字段/删空 Hash 时曾漏清 `hash_field_expires` 与 `recycle_value`；已补齐清理与回收 |
| **已修复** | `src/table/hash.rs:L529-L575` | `hpersist` 移除最后一个字段 TTL 后曾留下空内层 `HashMap` 拖慢全局 Hash 快路径；已补齐空表摘除 |
| **高危待修** | `src/table/stream.rs:L978, L1087` / `keys.rs:L412, L470` | `XDELEX`/`XACKDEL` 对非 Stream 键吞掉 `WRONGTYPE` 返回 `-1`，且 `exec_xackdel` 漏调 `note_changes` |
| **中危待修** | `src/table.rs:L36-L53` | `OrderedScore` 派生 `PartialEq`（`-0.0 == 0.0`）但 `Ord` 用 `total_cmp`（`-0.0 < 0.0`），违反 Rust `Ord` 契约，应归一化 `-0.0` |
| **中危待修** | `src/table.rs:L1294-L1308` | `RudisStream::remove_entry_from_nodes` 对有序 `nodes` 做 $O(N)$ 线性扫描，应改为 `partition_point` + `binary_search` 降至 $O(\log N)$ |
| **中危待修** | `src/table/hash.rs:L1174-L1195` / `stream.rs:L706, L1495` | 只读副本 `hlen` 未扣除 `replica_hidden_fields`；`XREAD`/`XREADGROUP` 的 `MAXSIZE` 判断未计入当前条 `entry_bytes` |
| **已核验安全** | `src/smallhash.rs` 全部 `unsafe` | 本章所有底层容器中仅 `smallhash.rs` 含 `unsafe`，经核验 4B 对齐、`realloc` 与零初始化均无 UB（其余 8 个文件均为 100% Safe Rust） |
