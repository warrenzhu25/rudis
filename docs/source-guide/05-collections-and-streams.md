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

第 4 章中 `RudisValue` 被严格锁定在 **16 字节**。为了把 Hash、List、Set、ZSet 的内存密度压到接近 Valkey `listpack` 的水平，同时不牺牲大集合的 $O(1)$ / $O(\log N)$ 性能，Rudis 为所有集合贯彻了三条统一原则：**小集合单块内联打包、大集合无缝晋升为 `PageStore` 紧凑页存储、索引句柄从 4 字节 `u32` 起步按需宽化到 `u64`**。

### 1. `src/pagestore.rs` 做了什么？

`src/pagestore.rs` 是大 Hash、大 Set 和大 ZSet 共同依赖的底层内存页引擎，彻底消灭了传统 `HashMap<Bytes, Bytes>` 为每个元素单独分配堆内存的开销：

1. **4 KiB 紧凑页与内联首页**：多个变长元素紧密拼进 4 KiB 页（对齐 `jemalloc` 尺寸类；超过 1 KiB 的大负载独占一页避免切碎普通页）。Page 0 直接内联在 `Pages` 结构体里，小规模大集合少跳一次 `Vec` 指针；全空页压入 `free_pages` 栈复用。
2. **零额外空间的墓碑位与两段式原地压缩**：每条记录头部只有一个 varint 整数，编码 `(长度 << 1) | dead`，最低位 `bit 0` 就是删除标记——删元素只需把该字节按位或 `1` 并累加本页死字节数 `dead`。当一页死字节达到已用空间一半时，触发两段式压缩：所有者先通过只读迭代器 `moves(page)` 算出所有存活条目的「旧句柄 → 新句柄」映射和哈希，再调用 `compact(page)` 用 `copy_within` 原地前移并缩容，最后把外层哈希表或有序块里的旧句柄批量更新为新句柄。
3. **窄句柄起步、按需宽化**：通过 `Handle` trait 统一抽象 `u32`（高 20 位页号 + 低 12 位页内偏移，可寻址约 4 GiB）与 `u64` 两种句柄。外层容器全部以 `Inner<u32>` 起步省去一半索引内存，只有页号用满时才走冷路径 `widen()` 一次性无损升级为 `Inner<u64>`。

### 2. Hash / List / Set / ZSet 各自做了什么？

四大集合均按「小集合极致紧致 → 超阈值原地晋升大集合」的路线组织：

1. **Hash（`smallhash.rs`、`packedhash.rs`、`table/hash.rs`）**：小 Hash 用 `SmallHash`，把 `[count: u32][len: u32]` 头部和所有 varint 打包的字段值放进一整块手工精确分配的堆内存，本体仅 1 个 8 字节 `NonNull<u8>` 指针，可直接内嵌在 16 字节 `RudisValue` 里，一次分配、一次解引用。超过字段数或长度阈值后，原地晋升为 `Box<PackedHash>`：由 `hashbrown::HashTable<H>` 仅存 4 字节句柄，`PageStore` 里存 `[varint flen][field][value]`（连 `vlen` 都省掉，因为 `PageStore` 已知总长），更新等长值直接原地覆写。字段级 TTL（`HEXPIRE`）挂在 `RudisTable.hash_field_expires` 旁路表中，未用过 `HEXPIRE` 时零开销跳过；只读副本不主动删过期字段，而是通过 `replica_hidden_fields` 视图在读路径屏蔽，等主库同步 `HDEL`。
2. **List（`packedlist.rs`）**：采用类似 Redis Quicklist 的双向字节块队列 `VecDeque<Chunk>`（`Chunk` 严控 32 字节免装箱）。长度不超过 63 字节的短元素打包进 4 KiB `Chunk::Packed`，每个元素首尾各存一份长度（尾部为反转 LEB128），支持高效反向遍历与 `RPOP`；块头预留前向空隙，`LPUSH` 直接往左写不再 $O(N)$ 搬移。超过 63 字节的长元素直接以 `Chunk::Big(Bytes)` 零拷贝共享。
3. **Set（`packedset.rs`、`table.rs`）**：64 个成员以内用 `RudisSet::Small(Vec<SmallSetEntry>)`，每项预存 8 字节哈希和内联 `CompactKey`，线性扫描先比哈希再比字节；超过 64 项晋升为 `Box<PackedSet>`（`HashTable<H>` + `PageStore<H>`）。`PackedSet` 专门维护了一个 `pop_cursor` 桶游标，避免连续 `SPOP` 排空几十万成员时每次都从 0 号桶重扫空桶导致尾延迟飙升。
4. **ZSet（`packedzset.rs`、`zindex.rs`）**：128 项以内且单成员不超过 64 字节时，用单块有序字节缓冲 `PackedZSet` 存放；超限后晋升为 `Box<ZIndex>`。`ZIndex` **没有使用 Redis 传统的跳表**，而是用 `PageStore` 存唯一一份 `[score: f64][member]`，`HashTable<H>` 做 $O(1)$ 查分，再用双层双端队列 `VecDeque<VecDeque<H>>` 存按 `(score, member)` 排序的 4 字节句柄分段（每段严格封顶 127 个句柄，恰好 512 字节，绝不翻倍扩容）。这样内存直接减半、缓存局部性远胜随机指针跳表，`ZPOPMIN`/`ZPOPMAX` 从首尾段直接弹出零搬移，更新分数时只需摘掉句柄、原地改写页内 8 字节 score 再重新插入有序位置，连哈希表都不用动。

### 3. `src/table/stream.rs` 与 `RudisStream` 做了什么？

`RudisStream` 承载 Redis Stream 消息日志、消费者组与冷热分层，流程分为四个环节：

1. **热消息、宏观节点与冷分块**：活跃消息按 `StreamId(ms, seq)` 存在 `BTreeMap` 里；为了支持 Redis 风格的 `XTRIM ~` 近似裁剪和 `XINFO` 节点数统计，另用 `nodes: VecDeque<Vec<StreamId>>` 模拟每块 100 条的宏节点粒度。已经落盘 NVMe/S3 的历史不可变区块记录在 `sealed_chunks` 中，与活跃内存无缝衔接。
2. **双索引 PEL 与三段式 `XREADGROUP CLAIM`**：每个消费者组 `StreamGroup` 和每个消费者 `StreamConsumer` 各维护一份待确认消息表（PEL）：组级 PEL 用于 `XAUTOCLAIM`/`XPENDING` 全局扫描，消费者私有 PEL 用于快速拉取个人未确认消息和删除消费者。执行带 `CLAIM min-idle` 的 `XREADGROUP >` 时，按三段优先级排序抢占：先捞已被 `XNACK` 退回的消息（`delivery_time_ms == 0`，内部按 `nack_seq` FIFO），再捞超期最久的在途消息，剩余额度才从 `last_delivered_id` 之后读取新消息，并精确或按墓碑距离估算 `entries_read` 与 `lag`。
3. **Redis 8.0 幂等生产者（IDMP）**：每个 `IdmpProducer` 同时维护哈希表（$O(1)$ 判断重复 IID）与双端队列（按窗口时长 `idmp_duration` 或最大条数 `idmp_maxsize` 做 FIFO 过期淘汰），拦截网络重试导致的重复写入。
4. **多种策略的 `XTRIM` 裁剪**：支持精确逐条裁剪与按宏节点整块 `pop_front()` 的近似裁剪，并完整实现 Redis 8.2 的三种引用语义：`KeepRef`（保留 PEL 引用）、`DelRef`（级联清理各组 PEL）、`Acked`（仅裁剪所有消费者组都已 ACK 的消息）。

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
