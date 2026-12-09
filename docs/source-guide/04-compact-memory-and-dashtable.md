# 第 4 章：极致紧凑内存与 DashTable 可扩展哈希引擎

> **本章回答的问题**
>
> 1. 一条 KV 记录怎样压进 40 字节？`CompactKey` 和 `CompactStr` 里分别存了什么？
> 2. 堆上字符串的所有权如何手工管理，才不会重复释放？
> 3. DashTable 如何只分裂一个段来扩容，避免整表 rehash 的停顿？
> 4. 读路径怎样惰性删除过期 key？写路径怎样原地覆写、不重新分配内存？
>
> **配套阅读**：建议先读[博客第 2 篇](../blog/zh-CN/02-storage-engine-and-memory.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/compact.rs`（约 2,450 行）：24 字节 `CompactKey`（含 40-bit 内联 TTL）、16 字节 `CompactStr`（多级位压缩、LZF 压缩、拆包胖指针、读时共享与原地覆写）
> - `src/table.rs`（约 5,590 行）：40 字节 `RudisEntry`、DashTable 可扩展哈希引擎（`RudisFlatTable` / `RawSegment` / 分离式 Arena）、单段分裂与伙伴段缩容、`RudisTable` 过期与淘汰
> - `src/table/string.rs`（约 1,120 行）：字符串读写热路径、惰性过期检查与读时零拷贝共享升级
> - `src/shard.rs`（约 4,200 行）：单核私有 `ShardDb` 数据库包装、DB 0 内嵌零跳转、定时主动过期循环

---

## 一、文件职责与完整流程

每个核独占一份 `ShardDb`，本核读写不需要锁。在此基础上，决定内存占用和尾延迟的是两项设计：

- **紧凑的记录布局**：一条记录（key、value，甚至过期时间）压进 40 字节，短的 key 和 value 不需要堆分配；
- **按段扩容的哈希表**：用 DashTable（可扩展哈希）加 SwissTable 式的 16 字节控制组，取代 Redis 的“双表渐进式 rehash”。扩容时只动一个段，耗时在微秒级。

### 1. `src/compact.rs`：key 和字符串值的紧凑表示

这里没有用 C 风格手写的带标签指针，而是靠 Rust 枚举的判别值、Niche 优化（借用类型里不可能出现的位模式来存枚举标签）和位运算来压缩。

1. **24 字节的 `CompactKey`，过期时间也放在里面。** 常见做法是每条记录单独放一个 8–16 字节的过期时间字段，即使九成 key 没有 TTL 也要付这份空间。`CompactKey` 按情况分几种表示：
   - 没有 TTL、长度不超过 23 字节：key 直接内联，不分配堆内存，也不占 TTL 空间；
   - 有 TTL、长度不超过 18 字节：过期时间换算成相对进程启动时刻的毫秒数，存成 40 位（5 字节），可覆盖约 34.8 年。启动时刻对齐到整毫秒，所以 `PEXPIREAT` 写进去再读出来没有误差；
   - 更长的 key，或过期时间超出 34.8 年：存成堆上的切片 `HeapTtl`，前 8 字节放完整的 `u64` 过期时间。

   这个枚举只用了 6 个变体，编译器可以拿没用到的标签值表示 `None`，所以 `Option<CompactKey>` 也只占 24 字节。
2. **16 字节的 `CompactStr`。** 普通的 `Box<[u8]>` 是 16 字节（指针 + 长度），放进枚举再加个标签就变成 24 字节。`CompactStr` 把它拆成 4 字节的 `u32` 长度和 8 字节的 `NonNull<u8>` 指针，加 1 字节标签，正好 16 字节；内存由 `ManuallyDrop` 加自定义的 `Drop` 负责释放。
   内联存储时有 15 字节（120 位）可用，按内容的字符集和长度分档：
   - 15 字节以内：原样存放；
   - 16–17 字节的 ASCII：每字符压成 7 位（用 SWAR 位并行实现，x86 上可用 BMI2 的 `_pext_u64` 指令）；
   - 18–20 字节压成 6 位，21–24 字节压成 5 位，25–30 字节的十六进制串压成 4 位。

   长度本身也不占字节，而是由枚举变体隐含。
3. **只在真能省内存时压缩；读时共享；原地覆写。**
   - 25–255 字节的堆字符串，只有压缩后能落进 jemalloc 更小的分配档位时才压缩，否则白费 CPU 却省不了物理内存。超过 256 字节且开启了压缩时，只有 LZF 能省 20% 以上、并且能降一档，才会压缩。
   - 大字符串第一次被读时，原地升级成引用计数共享的 `Shared(Box<Bytes>)`，之后的读取只加引用计数，不复制。
   - 反复覆写同样长度的字符串时（比如压测里固定长度的值），`try_overwrite_in_place` 直接写进原来的堆缓冲区，省掉一次 `malloc` 和一次 `free`。

### 2. `src/table.rs`、`src/table/flat.rs` 与 `src/table/string.rs`：哈希表与字符串语义

这几个文件组成哈希表本身以及 Redis 字符串命令的语义层，分四点。

1. **40 字节的 `RudisEntry`，条目和槽位分开存放。** `RudisValue` 靠嵌套的 Niche 优化，把自己的标签塞进 `CompactStr` 没用到的标签值里，所以仍是 16 字节；加上 24 字节的 `CompactKey`，`RudisEntry` 正好 40 字节。
   在段 `RawSegment`（每段最多 1,024 个主槽，外加 4 个 Stash 溢出槽）里，槽位并不直接存 40 字节的条目，只存 1 字节的指纹 `ctrl` 和 2 字节的下标 `slot_idx`。条目紧密地放在另一个数组 `entries` 里；删除留下的空位记在每项 1 位的 `holes` 位图里，插入时优先复用。
   好处是：可扩展哈希在段分裂后装载率可能只有一半左右，这时每个空槽只浪费 3 字节，而不是 40 字节。
2. **一次比较 16 个槽，冲突的 key 先进 Stash。** 查找时对 key 的哈希做混合，再分三段使用：高 7 位做指纹，中间几位在目录 `directory` 里定位到哪个段，低 10 位是段内的起始槽位。
   接着预取 `slot_idx` 所在的缓存行，以 16 个槽为一组比较指纹。这段比较是普通的 safe Rust 循环，由 LLVM 自动向量化成 SSE2 字节比较指令。探测按三角数步长前进；前两组没找到、也没遇到空槽时，顺带检查 4 个 Stash 槽（负载高时用来暂放冲突的 key，推迟段分裂）；一旦遇到空槽就停止。
3. **扩容只分裂一个段，缩容按需进行。** Redis 扩容时要建一张两倍大的新表，再渐进地把旧表数据搬过去。Rudis 不这样做。某个段的可写空槽 `growth_left` 用完时，分三种情况：
   - 存活条目不到一半（被删除的墓碑太多）：原地重建，清掉墓碑；
   - 这个段还不到 1,024 槽：原地扩成两倍；
   - 已经 1,024 槽：只把这一个段一分为二，大约搬 900 个条目，数据都在 L2 缓存里，微秒级完成。只有当这个段的局部深度追上全局深度时，才把 `directory` 这个整数数组翻倍。

   大量删除 key 之后，后台定时调用 `shrink_step`，把两个加起来不超过 256 个条目的“伙伴段”合并，必要时把目录减半。
4. **读写路径、两种过期和采样淘汰。**
   - 读：`get_with_hash` 命中后先检查是否过期（本表没有带 TTL 的 key 时跳过这一步），需要的话把大字符串升级为共享，最后更新 16 位的 LRU/LFU 访问时间戳。
   - 写：先尝试原地覆写，不行再插入到准备好的槽位。
   - 主动过期：后台定时调用 `active_expire_cycle`，沿着一个循环游标每次最多扫 512 个槽、检查 20 个带 TTL 的 key。
   - 淘汰：内存达到上限时，`try_evict_one_key_with` 按 `last_access` 或 TTL 采样，选一个 key 淘汰。

### 3. `src/shard.rs`：把哈希表包装成一个核的数据库

`src/shard.rs` 把一个核的 `RudisTable` 包装成本线程私有的 `ShardDb`。

- 当前使用的库（默认 DB 0）直接放在 `ShardDb.table` 字段里；其他逻辑库按需创建，放在 `tables: Vec<Option<RudisTable>>` 中。`SELECT` 切换库时用 `std::mem::replace` 交换。这样绝大多数只用 DB 0 的请求，不需要数组下标和 `Option` 解包。
- 统一调度本核所有库的 `active_expire_cycle`；清理过期 key 后，把失效的冷数据指针交给分层存储，回收磁盘空间。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/compact.rs:L61-L82` | `CompactKey` | 24 字节紧凑 Key，内置 40-bit 毫秒级 TTL 与 Niche 优化 |
| `src/compact.rs:L711-L790` | `CompactStr` | 16 字节紧凑字符串，支持 4/5/6/7-bit 位压缩、LZF 与拆包胖指针 |
| `src/compact.rs:L1381-L1387, L1408-L1424, L1682-L1726` | `from_box` / `take_box` / `Drop` | 拆包 `Box<[u8]>` 为 `(u32, NonNull<u8>)` 与 `ManuallyDrop` 防双重释放 |
| `src/compact.rs:L1873-L1947` | `try_overwrite_in_place` | 等长堆字符串零 `malloc`/`free` 原地覆写 |
| `src/table.rs:L49-L309` | `RudisValue` / `RudisEntry` | 嵌套 Niche 16 字节值枚举与严格 40 字节 KV 条目 |
| `src/table.rs:L434-L442` | `probe_group_match_or_empty` | 零 `unsafe` 自动向量化 16B 控制组探测 |
| `src/table/flat.rs:L367-L412` | `find_entry` | 段内控制组探测与 4 槽 Stash 查找 |
| `src/table/flat.rs:L17-L39, L692-L1480` | `RawSegment` / `RudisFlatTable` | 分离式 Arena（空槽仅 3B）与 DashTable 目录结构 |
| `src/table/flat.rs:L855-L955` | `RudisFlatTable::split_or_grow_segment` | 单段微秒级分裂、墓碑清理与目录翻倍 |
| `src/table/string.rs:L13-L57` | `RudisTable::get_with_hash` | 字符串读热路径、惰性过期、大串读时共享升级与 LRU/LFU 更新 |
| `src/table.rs:L1734-L1773, L3408-L3445` | `set_extended_with_hash` / `active_expire_cycle` | 原地覆写写路径与时间片受限的主动过期抽样循环 |
| `src/shard.rs:L18-L4193, L76-L86, L2142-L2168` | `ShardDb` / `switch_db_slow` / `active_expire_cycle` | 单核数据库封装、DB 0 零跳转内嵌与全库过期调度 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：编译期锁死 40 字节条目与嵌套 Niche 优化

**源码位置**：`src/compact.rs:L60-L85` & `src/table.rs:L49-L73, L305-L311`

```rust
// --- 24 字节 CompactKey（src/compact.rs） ---
#[derive(Clone)]
pub enum CompactKey {
    Inline { len: u8, data: [u8; INLINE_SHORT_CAP] },            // <=22B 无 TTL：0 堆分配
    Inline23([u8; INLINE_CAP]),                                  // 恰好 23B 无 TTL：变体名即长度
    InlineTtl { len: u8, data: [u8; INLINE_TTL_SHORT_CAP], ttl: [u8; 5] }, // <=17B + 5B 毫秒 TTL
    InlineTtl18 { data: [u8; INLINE_TTL_CAP], ttl: [u8; 5] },    // 恰好 18B + 5B 毫秒 TTL
    Heap(Box<[u8]>),                                             // >23B 堆切片（16B 胖指针）
    HeapTtl(Box<[u8]>),                                          // 堆切片前缀 [..8] 存精确 u64 TTL
}
// Niche（空洞值）优化验证：CompactKey 只用掉 6 个枚举 tag，u8 判别式还剩 250 个空洞值，
// Rust 编译器直接拿一个空洞值代表 Option::None，所以 Option<CompactKey> 也是严格 24 字节。
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24);

// --- 16 字节 RudisValue 与 40 字节 RudisEntry（src/table.rs） ---
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RudisValue {
    // 嵌套 Niche 奇迹：CompactStr 自身占满 16 字节但只用了 33 个 tag，
    // 其余变体都 <= 8 字节（重型集合全部 Box 化），编译器把 RudisValue 的外层 tag
    // 塞进 CompactStr 未使用的 tag 空间里，使整个 RudisValue 保持 16 字节！
    String(crate::compact::CompactStr),
    Int(i64),
    SmallHash(crate::smallhash::SmallHash),
    Hash(Box<RudisHashMap>),
    List(Box<crate::packedlist::PackedList>),
    Set(Box<RudisSet>),
    ZSet(Box<RudisZSet>),
    HyperLogLog(Box<[u8; 16384]>),
    Stream(Box<RudisStream>),
    Tiered(Box<TieredPointer>),
    Cooled(Box<CooledValue>),
}
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);

#[derive(Clone, Debug)]
pub struct RudisEntry {
    pub key: crate::compact::CompactKey, // 24 B
    pub val: RudisValue,                 // 16 B
}
// 编译期断言门卫：只要有人往 RudisValue 里漏 Box 一个大字段导致膨胀，编译直接失败。
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

### 片段 2：`CompactStr` 拆包胖指针、`ManuallyDrop` 防双重释放与自定义 `Drop`

**源码位置**：`src/compact.rs:L1381-L1420, L1682-L1724`

```rust
    // 为什么不直接存 Box<[u8]>？因为 Box<[u8]> 是 16B 胖指针，放进枚举加 1B tag 会膨胀到 24B！
    // 这里手工把长度压成 u32（4B）+ NonNull<u8> 薄指针（8B），加上 1B tag 严丝合缝塞进 16B。
    #[inline]
    fn from_box(b: Box<[u8]>) -> Self {
        let Ok(len) = u32::try_from(b.len()) else {
            return CompactStr::Shared(Box::new(Bytes::from(b)));
        };
        // Box::leak 暂时交出 Rust 的自动释放权，返回 &'static mut [u8]，再转成非空薄指针。
        // 从此刻起，由 CompactStr 自己的 Drop 承担精确释放责任。
        let ptr = NonNull::from(Box::leak(b)).cast::<u8>();
        CompactStr::Heap { len, ptr }
    }

    #[inline]
    fn take_box(&mut self) -> Option<Box<[u8]>> {
        if !matches!(self, CompactStr::Heap { .. }) {
            return None;
        }
        // std::mem::take 把 self 替换为空内联串，把原值搬进 ManuallyDrop：
        // 必须用 ManuallyDrop 包住 taken，否则下面把裸指针交给 Box::from_raw 后，
        // taken 离开作用域又会触发一次 CompactStr::drop，导致致命的 Double-Free！
        let taken = std::mem::ManuallyDrop::new(std::mem::take(self));
        match &*taken {
            CompactStr::Heap { len, ptr } => {
                // 用原指针 + 原长度精确拼回胖指针，供 Drop 或 make_shared() 零拷贝转成 Bytes。
                let raw = std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), *len as usize);
                Some(unsafe { Box::from_raw(raw) })
            }
            _ => None,
        }
    }

impl Drop for CompactStr {
    #[inline]
    fn drop(&mut self) {
        // 压缩变体里存的 len 是「解压前逻辑长度」，释放时必须按各自算法还原
        // 当初 Box::leak 时的真实分配字节数，确保归还分配器的 Layout 完全一致。
        match *self {
            CompactStr::HeapCompressed { ptr, .. } => {
                let total = self.compressed_raw_slice().len();
                let raw = std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), total);
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            CompactStr::HeapPacked { len, ptr } => {
                // 7-bit 压缩（含 SWAR 位并行 / BMI2 _pext_u64 与 write_unaligned 写出）的真实字节数
                let raw =
                    std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), packed_len(len as usize));
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            // HeapPacked6A/6B, HeapPacked5A/5B, HeapPacked4 同理按各自 packed*_len 释放 ...
            _ => {}
        }
        drop(self.take_box());
    }
}
```

### 片段 3：零 `unsafe` 自动向量化 16 字节控制组与 Stash 探测

**源码位置**：`src/table.rs:L434-L453` & `src/table/flat.rs:L367-L410`

```rust
// 「零 unsafe SIMD」技巧：对定长 16 字节数组写极简循环，
// LLVM 自动向量化器会把它精准编译为 x86 SSE2 的 pcmpeqb + pmovmskb 指令，
// 既享受 16 路并行指纹比对，又保持 100% Safe Rust。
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

#[inline(always)]
pub fn find_entry(&self, key: &[u8], h: u64) -> Option<(usize, &RudisEntry)> {
    if self.items == 0 {
        return None;
    }
    let tag = fingerprint(h);
    let mut idx = (h as usize) & self.mask;
    // 用 std::hint::black_box(*r) 触发安全硬件预取，把 slot_idx 与 ctrl 的两次 cache miss 重叠。
    prefetch_read(&self.slot_idx[idx]);
    let mut step = 0;

    loop {
        let (match_mask, empty_mask) = probe_group_match_or_empty(self.group(idx), tag);
        let mut bits = match_mask;
        // 经典位图遍历：trailing_zeros() 找最低位 1，bits &= bits - 1 清除该位。
        while bits != 0 {
            let offset = bits.trailing_zeros() as usize;
            let slot_idx = (idx + offset) & self.mask;
            // slot_idx 里仅存 2B Arena 下标（空槽仅占 1B ctrl + 2B slot_idx = 3B），
            // 找到真实 RudisEntry 后用重叠 4B/8B 整数比较 fast_slice_eq 核对 Key。
            if let Some(entry) = self.slot_entry(slot_idx)
                && fast_slice_eq(entry.key.as_ref(), key)
            {
                return Some((slot_idx, entry));
            }
            bits &= bits - 1;
        }

        // 遇到 EMPTY(0xFF) 立刻止步（DELETED 墓碑不会中断探测链）。
        if empty_mask != 0 {
            return None;
        }

        // 三角步长探测（16, 32, 48...）：在 2 的幂容量下保证不重不漏遍历全段；
        // 探完前两组后顺手查 4 槽 Stash 溢出暂存区，吸收冲突推迟分裂。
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

### 片段 4：DashTable 单段微秒级分裂与 Rust 2024 `+ use<>` 生命周期控制

**源码位置**：`src/table/flat.rs:L158, L855-L955`（节选）

```rust
// Rust 2024 关键语法：fn drain_entries(&mut self) -> impl Iterator<Item = (RudisEntry, u16)> + use<>
// Rust 2024 中 impl Trait 返回值默认会捕获 &mut self 的生命周期；但 drain_entries 内部已用
// std::mem::take 把 Vec 偷出，根本不借用 self。加上 `+ use<>` 显式声明「不捕获任何生命周期」，
// 外层循环才能在迭代的同时自由修改 self。
fn split_or_grow_segment(&mut self, mut dir_idx: usize, mut seg_id: usize, mixed_hash: u64) {
    while self.segments[seg_id].growth_left == 0 {
        let seg_items = self.segments[seg_id].items;
        let seg_cap = self.segments[seg_id].capacity;
        // 1. 存活率 < 50%（墓碑太多）：原地重建清 DELETED，不扩容也不分裂。
        if seg_items * 2 < seg_cap {
            self.segments[seg_id].rebuild(seg_cap);
            break;
        }
        // 2. 初始小段尚未长到 1024 槽上限：原地翻倍。
        if seg_cap < SEG_CAP {
            let new_cap = (seg_cap * 2).min(SEG_CAP);
            self.segments[seg_id].rebuild(new_cap);
            break;
        }
        // 3. 可扩展哈希单段分裂：无论全表有 1 亿个 Key，每次只迁移这 1 个段里的 ~900 条记录！
        let d = self.segments[seg_id].local_depth;
        if d == self.global_depth {
            // 目录翻倍：直接把旧目录原样追加镜像一份，前后两半暂时指向同一批段。
            let len = self.directory.len();
            self.directory.reserve(len);
            for i in 0..len {
                self.directory.push(self.directory[i]);
            }
            self.global_depth += 1;
            self.dir_mask = self.directory.len() - 1;
            dir_idx = self.dir_index(mixed_hash);
        }

        let mut seg_zero = RawSegment::new(SEG_CAP, d + 1);
        let mut seg_one = RawSegment::new(SEG_CAP, d + 1);
        let bit_shift = SEG_SHIFT + (d as usize);

        // 先按新的第 d 位统计两边数量，精确预分配 Arena（零多余内存浪费）。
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
        self.segments[seg_id] = seg_zero;
        let new_seg_id = self.segments.len();
        self.segments.push(seg_one);
        self.capacity = self.segments.len() << SEG_SHIFT;

        // 按步长 1 << (d + 1) 把所有「低 d 位相同、第 d 位为 1」的目录项改指向新段。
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

### 片段 5：读路径惰性过期 + 读时共享升级，与写路径零分配原地覆写

**源码位置**：`src/table/string.rs:L13-L54` & `src/table.rs:L1711-L1757`

```rust
// --- 读热路径（src/table/string.rs） ---
#[inline(always)]
pub fn get_with_hash(&mut self, key: &[u8], h: u64) -> Result<Option<Bytes>, &'static str> {
    if let Some((idx, entry)) = self.table.find_entry(key, h) {
        // num_expires == 0 时完全跳过过期检查与时钟读取。
        if self.num_expires > 0
            && let Some(expire_at) = entry.expire_at()
        {
            if !crate::connection::access_expired_allowed() && crate::clock::now() >= expire_at {
                // 惰性过期：读到已过期 Key 时当场摘除并更新统计。
                self.expire_slot(idx);
                crate::server_stats::note_key_lookup(false);
                return Ok(None);
            }
            crate::hot_cache::invalidate_hash(h);
        }
        crate::server_stats::note_key_lookup(true);
        // 大字符串（>=256B）写时保持独占 Heap 省去 Arc 头开销；
        // 首次被读时原地零拷贝升级为 Shared(Box<Bytes>)，后续读取只需原子引用计数 +1。
        let entry = if entry.val.string_needs_share() {
            if let Some(e) = self.table.get_slot_mut_no_touch(idx) {
                e.val.share_string();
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
            self.table.touch_slot(idx); // 更新 16-bit LRU/LFU 时间戳
        }
        res
    } else {
        crate::server_stats::note_key_lookup(false);
        Ok(None)
    }
}

// --- 写热路径原地覆写（src/table.rs） ---
let (existing, candidate_idx) = self.table.find_or_prepare_insert(&key, h);
if let Some(idx) = existing
    && let Some(entry) = self.table.get_slot_mut(idx)
    && Self::parse_i64_bytes(&value).is_none()
    && let RudisValue::String(ref mut cs) = entry.val
    // 等长独占堆字符串直接 memcpy / 原地重压缩覆写：0 次 malloc、0 次 free、无需重算 data_bytes。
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
```

---

## 三、动手验证

```bash
# 1. 运行 CompactKey / CompactStr（4/5/6/7-bit 位压缩、BMI2 一致性、LZF、原地覆写）全部单元测试
cargo test --lib compact::tests

# 2. 运行 RudisFlatTable（DashTable 分裂/合并/Arena 不变式）与 RudisTable 单元测试
cargo test --lib table::tests

# 3. 运行 ShardDb（过期清理、DB 切换、淘汰日志）单元测试
cargo test --lib shard::tests

# 4. 运行内存核算与淘汰相关端到端测试
cargo test --test e2e_memory

# 5. 使用 Miri 检查 src/compact.rs 中的 unsafe 指针、对齐、Stacked Borrows 与内存泄漏
cargo +nightly miri test --lib compact::tests
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **高危待修** | `src/table.rs:L4378-L4385` | `try_evict_one_key_with` 的 `volatile-ttl` 分支遗漏 `checked += 1`，导致每次淘汰退化为遍历全表 `bound` 个槽位的 $O(N)$ 扫描 |
| **中危待修** | `src/table.rs:L1786-L1788, L2908-L2934` | `fxhash::hash64` 无随机种子且单段分裂无 `global_depth` 上限，恶意同哈希 Key 可打爆目录并在 `d >= 54` 时触发移位溢出 |
| **中危待修** | `src/table.rs:L2566-L2570, L2589-L2603` | `RawSegment::insert_at` 存在重复的不可达 Arena 扩容死代码分支，且该分支未将扩容字节计入 `grown` |
| **低危待修** | `src/table.rs:L1180-L1203, L2552-L2554` | `decode_stream_chunk` 未校验上限直接 `Vec::with_capacity` 有损坏输入 OOM 风险；`find_or_prepare_insert_raw` 为 `pub` 但未守卫 `growth_left > 0` |
| **已核验安全** | `src/compact.rs` / `src/table.rs` 全部 `unsafe` | 拆包指针、BMI2、`write_unaligned`、`Drop` 与 `clock_gettime` 逐一核验无 UB、无 Double-Free；仅 `HeapCompressed` 解压出错时静默返回空 `Vec` 需留意 |
