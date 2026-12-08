> **Language:** **English** | [中文](zh-CN/14-collection-data-structures-and-memory-packing.md)

# Part 14: Collection Data Structures, Bit-Packed Strings, and Memory Packing

*Part 14 of [How Rudis Works Internally](README.md).*

In [Part 2](02-storage-engine-and-memory.md), we opened up `RudisFlatTable` and showed how
extendible hashing and a compile-time-enforced 40-byte `RudisEntry` keep the top-level keyspace
fast and compact. Real Redis workloads, however, rarely stop at `GET` and `SET`. Production caches
and queues are packed with **small strings** (UUIDs, hex digests, short JSON tokens), **hashes**
with field-level TTLs, **lists** used as bounded queues, **sets**, and **sorted sets** powering
leaderboards and rate limiters — plus **blocking pops** and **`SORT`** across all of them.

Every one of those data structures is a battle between two competing forces:
1. **Small-object density** — millions of 10-field hashes, 20-element lists, or 64-byte strings
   where a single extra `Box`, an unaligned `Vec` doubling, or a jemalloc size-class boundary can
   quietly add 20–50% to your RAM bill.
2. **Large-collection scalability** — a single hash, set, or sorted set growing to hundreds of
   thousands of members without turning `HSET`, `SPOP`, or `ZADD` into an `O(N)` latency cliff.

In this part, we walk through every collection and string-packing layer in Rudis — grounded in
actual source files, struct sizes, and fresh `/proc/<pid>/smaps_rollup` ΔPSS measurements against
**Valkey 9.2.0** and **Dragonfly v2.1** — and conclude with an honest breakdown of where Valkey's
`listpack` + `kvobj` still wins and why.

---

## 1. Small String & Table Memory Packing (`src/compact.rs`, `src/table.rs`)

A `RudisValue` (`src/table.rs:1381`) is compile-time asserted to **16 bytes**
(`src/table.rs:1405`), matching `CompactStr` (`src/compact.rs:713`, asserted 16 bytes at
`src/compact.rs:858`). Paired with a 24-byte `CompactKey` (`src/compact.rs:61-85`), every entry in
`RudisFlatTable` occupies exactly 40 bytes.

Initially, any string value longer than 17 ASCII bytes spilled onto the heap as a raw `Box<[u8]>`.
On 64-byte strings, that put Rudis at **137.9–139.4 B/key** versus Valkey 9.2's **117.0 B/key**
and Dragonfly v2.1's **119.1 B/key**. Closing that gap without bloating `RudisValue` beyond 16
bytes required two complementary optimizations: **multi-alphabet bit-packing** in `CompactStr` and
**jemalloc size-class snapping** in `RawSegment::grow_arena`.

### 1.1 Tiered Inline & Heap Bit-Packing in `CompactStr`

Because `CompactStr` has 15 payload bytes inside its 16-byte enum (1 byte discriminant + 15 bytes
data), how many characters fit *inline with zero heap allocation* depends on the alphabet:

| Representation | Length | Bits / Char | Alphabet / Notes | Heap Alloc |
| :--- | :--- | :--- | :--- | :--- |
| `Inline` / `Inline15` | `0..=15 B` | 8-bit | Arbitrary binary bytes | **0 B** |
| `Packed` / `Packed17` | `16..=17 B` | 7-bit | All ASCII (`0x00..=0x7F`), SWAR `pack7_u64` / `unpack7_u64` (`src/compact.rs:871-883`) | **0 B** |
| `Packed6A18..20` / `Packed6B18..20` | `18..=20 B` | 6-bit | Two 64-char alphabets: `ALPHABET_6A` (alphanumeric + `:-`) and `ALPHABET_6B` (alphanumeric + `_.`) (`src/compact.rs:389-390`) | **0 B** |
| `Packed5A21..24` / `Packed5B21..24` | `21..=24 B` | 5-bit | Two 32-char alphabets: `ALPHABET_5A` (hex, ISO timestamps, common tokens) and `ALPHABET_5B` (lowercase + `:-_./ `) (`src/compact.rs:391-392`) | **0 B** |
| `Packed4_25..30` | `25..=30 B` | 4-bit | Lowercase hex `0-9a-f` (`ALPHABET_4`, `STR_MAX_PACKED_CAP = 30`, `src/compact.rs:387, 393`) | **0 B** |
| `HeapPacked4` / `5A` / `5B` / `6A` / `6B` / `HeapPacked` (7-bit) | `25..=255 B` | 4 / 5 / 6 / 7-bit | Only used if packed length drops to a **strictly smaller jemalloc size class** (`try_pack_heap_small`, `src/compact.rs:911-976`) | Exact packed `Box<[u8]>` |
| `HeapCompressed` | `256 B..=16 MiB` | Adaptive LZF | Optional (`CONFIG SET string-compression yes` or `AUTOTUNE` under memory pressure); stored only if `>= 20%` savings **and** smaller jemalloc size class (`src/compact.rs:787-856`) | `[clen: u32][lzf...]` |
| `Heap` / `Shared` | Any / `>= 256 B` | 8-bit raw | `Shared(Box<Bytes>)` promotes on first read (`SHARE_MIN = 256`) for zero-copy cross-shard `GET` | Exact raw bytes |

Two hot-path details keep bit-packing fast rather than CPU-bound:
- **Zero-allocation in-place overwrite (`try_overwrite_in_place`, `src/compact.rs:1870-1935`):**
  When `SET` overwrites an existing `Heap` or `HeapPacked*` value with a string of the exact same
  length and compatible alphabet, Rudis packs directly into the existing allocation — zero `malloc`
  and zero `free`.
- **Direct RESP bulk serialization (`write_resp_bulk`, `src/compact.rs:1341-1363`):** On `GET`,
  `HeapPacked*` variants write `$<len>\r\n` and unpack straight into the connection's output buffer
  without allocating an intermediate `Vec<u8>` or `Bytes`.

### 1.2 Eliminating Internal Segment Rounding in `RawSegment::grow_arena`

Each `RawSegment` stores its 40-byte `RudisEntry` structs in a dense `Vec<RudisEntry>` arena.
Previously, growing the arena in fixed steps frequently asked jemalloc for awkward byte counts
(e.g., 25,000 bytes), which jemalloc rounded up to the next size class (28 KiB or 32 KiB) —
leaving up to **8 KiB of unusable slack per segment**.

`RawSegment::grow_arena` (`src/table.rs:2111-2136`) now snaps the target byte size up to fill
jemalloc's exact size class (512 B, 2 KiB, 4 KiB, and 8 KiB steps) and divides by
`size_of::<RudisEntry>()` (`40`) before calling `reserve_exact`. Every byte jemalloc hands out is
usable for entries, and segments reallocate fewer times while populating.

### 1.3 Post-Issue-#5 Small-String ΔPSS Results

Measured on a 32-physical-core Linux VM (500,000 keys, 4 shards, after jemalloc dirty-page decay,
`/proc/<pid>/smaps_rollup` ΔPSS):

| Workload (500K keys) | Rudis (Post-`#5`) | Valkey 9.2.0 | Dragonfly v2.1 | Notes |
| :--- | ---: | ---: | ---: | :--- |
| **15 B ASCII** | **69.6 B/key** | — | — | 100% inline (`Inline15`), 0 heap allocs |
| **30 B hex** | **69.4 B/key** | — | — | 100% inline (`Packed4_30`), **0 heap allocs** |
| **32 B hex** | **86.0 B/key** | — | — | `HeapPacked4` (16 B heap class vs. 32 B raw) |
| **48 B ASCII** | **102.9 B/key** | 101.9 B/key | — | Effectively ties Valkey 9.2 (+1.0 B/key) |
| **64 B ASCII** | **117.9 B/key** | 116.7 B/key | 119.1 B/key | Down from 139.4 B/key (−15.4%); ties Valkey, beats Dragonfly |
| **64 B hex** | **102.5 B/key** | 116.7 B/key | — | `HeapPacked4` (32 B heap); **beats Valkey by 14.2 B/key** |

---

## 2. Hash: `SmallHash` → `PackedHash` on `PageStore` (`src/smallhash.rs`, `src/packedhash.rs`, `src/table/hash.rs`)

Hashes use a two-tier representation controlled by `hash-max-listpack-entries` (default **512**,
`src/connection/mod.rs:2559`) and `hash-max-listpack-value` (default **64 B**,
`src/connection/mod.rs:2561`):

1. **Small tier — `RudisValue::SmallHash(SmallHash)` (`src/smallhash.rs:86`):**
   A `SmallHash` is a single 8-byte `NonNull<u8>` pointing to one exact-sized heap allocation laid
   out as `[count: u32][len: u32][pairs...]`, where each pair is
   `[varint flen][field][varint vlen][value]`. Keeping `count` and `len` inside the allocation
   header eliminates the extra 32-byte `Box<Vec<...>>` wrapper and removes a pointer chase on every
   `HGET`. A 5-byte field and 5-byte value cost **12 bytes total** in one contiguous buffer.
2. **Large tier — `RudisValue::Hash(Box<RudisHashMap>)` (`src/table.rs:7, 1385`):**
   `RudisHashMap` is an alias for `PackedHash` (`src/packedhash.rs:60`), which stores pairs as
   `[varint flen][field][value]` inside 4 KiB `PageStore` pages (`src/pagestore.rs:21`), indexed by
   a `hashbrown::HashTable<H>` holding 4-byte `u32` handles (`page << 12 | offset`, upgrading once
   to `u64` beyond $2^{20}$ pages). Page 0 lives inline inside `PageStore` (`src/pagestore.rs:138`)
   so moderate hashes avoid an extra page-table indirection. Same-length `HSET` updates overwrite in
   place; when deletions mark half a page dead (bit 0 of the entry varint), `PageStore::compact`
   slides live entries down and repoints their hash buckets.

### Field-Level TTL (`HEXPIRE`) and Zero-Allocation `HGETALL`

- **Zero overhead when unused (`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`, `src/table/hash.rs:344`):**
  Field expirations live in a side table `hash_field_expires: HashMap<Bytes, HashMap<Bytes, Instant>>`
  (`src/table.rs:3583`). Hashes without per-field TTLs pay **zero** per-field metadata bytes, and
  reads short-circuit with a single `self.hash_field_expires.is_empty()` branch. Expired fields are
  purged lazily on read and actively in the background, emitting Redis-compatible `hexpired` (and
  `del` if the hash empties) keyspace notifications (`src/table/hash.rs:329-342`).
- **Zero-allocation `HGETALL` (`write_hgetall_resp`, `src/table/hash.rs:1219-1280`):**
  Previously, returning a 10-field hash allocated a `Vec<(Bytes, Bytes)>` plus 20 field/value
  `Bytes::copy_from_slice` copies and formatting buffers — **41 heap allocations per `HGETALL`**.
  `write_hgetall_resp` now streams borrowed `&[u8]` slices straight from `SmallHash` or `PackedHash`
  into the RESP output buffer with **zero heap allocations**.

| Engine | Small Hash | Large Hash | 100K × 10 Fields ΔPSS |
| :--- | :--- | :--- | ---: |
| **Valkey 9.2.0** | `listpack` (inline integer encoding) | `dict` (chained hash table) | **47.1 MB** (1.21×) |
| **Dragonfly v2.1** | `listpack` | `DenseSet` (open-addressed) | 51.9 MB (1.33×) |
| **Rudis 0.1.0** | `SmallHash` (single exact allocation) | `PackedHash` (`PageStore` + 4 B handles) | 53.2 MB (1.36×) |

---

## 3. List: `PackedList` and `SmallCollectionArena` (`src/packedlist.rs`, `src/table/list.rs`, `src/allocator.rs`)

A naive Rust `VecDeque<Bytes>` spends 32 bytes per element handle regardless of payload size.
`PackedList` (`src/packedlist.rs:367`) replaces it with a `VecDeque<Chunk>` inspired by Redis's
`quicklist`, tuned for jemalloc size classes and zero-copy large elements:

```text
PackedList { chunks: VecDeque<Chunk>, len: usize }
  ├── Chunk::Packed(Vec<u8>)   // <= 63 B items, max 4,092 B payload + 4 B hdr = 4,096 B exact
  │     [count: u16][head: u16][ ... free gap ... ][len][bytes][rev_len][len][bytes][rev_len]
  │                                                ▲ buf[head..]
  └── Chunk::Big(Bytes)        // > 63 B items: shared zero-copy without copying
```

- **Bidirectional byte deque inside each chunk:** Every packed entry is encoded as
  `[varint len][bytes][reversed varint len]` (`src/packedlist.rs:68-130`), enabling O(1) walking
  from either end. `RPUSH` appends to the tail; `LPUSH` writes into the gap before `head`
  (`buf[head..]`), growing the gap in amortized O(1) instead of shifting the chunk on every push.
  `LPOP` simply advances `head`.
- **Exact 4 KiB size-class alignment (`CHUNK_MAX = 4096 - 4`, `src/packedlist.rs:33`):** Putting
  the 4-byte `[count: u16][head: u16]` header *inside* the `Vec<u8>` keeps `Chunk::Packed` at 24
  bytes (fitting alongside `Bytes` in a 32-byte `Chunk` enum without boxing) and caps full chunks
  at exactly **4,096 bytes** (avoiding a 5,120-byte jemalloc round-up). Elements larger than
  `PACK_MAX = 63 B` (`src/packedlist.rs:29`) get their own zero-copy `Bytes` chunk.
- **Exact-fit bulk pre-sizing (`reserve_for_back` / `reserve_for_front`, `src/packedlist.rs:411-418`):**
  When `RPUSH` or `LPUSH` (`src/table/list.rs:73, 162`) populates an empty list whose items fit in
  one chunk, Rudis allocates the exact byte length up front — eliminating both `VecDeque` slack and
  incremental chunk growth.
- **Per-shard recycling (`SmallCollectionArena`, `src/allocator.rs:374-478`):** When `LPOP`, `RPOP`,
  or `LMOVE` (`src/table/list.rs:426-1098`) empties a list, its `PackedList` shell (and similarly
  `SmallSetEntry` `Vec`s and `PackedZSet` buffers up to 4 KiB) is returned to the shard's
  thread-local `SmallCollectionArena` instead of thrashing the allocator on high-churn queues.

**Comparison:** Valkey uses `quicklist` (a doubly-linked list of `listpack` nodes, **38.7 MB /
1.25×** on 50K×20 lists); Dragonfly uses `QList` (**51.9 MB / 1.68×**). Rudis's `PackedList` with
exact-fit reservation lands at **48.3 MB (1.56×)** — **7.0% leaner than Dragonfly v2.1**.

---

## 4. Set: `SmallSetEntry` → `Box<PackedSet>` (`src/table.rs`, `src/table/set.rs`, `src/packedset.rs`)

Sets switch representation at `SMALL_SET_LIMIT = 64` (`src/table.rs:629`):

```rust
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),               // <= 64 members: { hash: u64, member: CompactKey }
    Full(Box<crate::packedset::PackedSet>),  // > 64 members: boxed to keep RudisSet at 24 B!
}
```

Two engineering details matter here:
1. **Why `Full` is boxed (`src/table.rs:640-642`):** Without `Box`, Rust sizes an enum to its
   largest variant — meaning every 3-member `RudisSet::Small` would carry `size_of::<PackedSet>()`
   bytes of dead inline space. Boxing `Full` keeps `RudisSet` at **24 bytes**.
2. **Fast `Small` scans and O(1)-amortized `SPOP` on `Full`:**
   - In `Small`, caching `hash: u64` alongside `CompactKey` lets `SADD`, `SISMEMBER`, and `SINTER`
     (`src/table/set.rs:8, 443`) reject non-matching entries with a single 64-bit integer compare
     before touching member bytes.
   - In `Full`, `PackedSet` (`src/packedset.rs:24`) packs members into `PageStore` pages indexed by
     4-byte `u32` handles — similar to Dragonfly's `DenseSet`. During benchmarking, draining a
     200K-member set with `SPOP 200` initially spiked other clients' p99 to **1.5 ms** because each
     call rescanned empty buckets from index 0. Adding a persistent `pop_cursor`
     (`src/packedset.rs:30, 108-120`) lets a full drain scan the table roughly once total.

**Comparison:** Valkey has a 3-tier ladder (`intset` for pure integers → `listpack` → `dict`), and
Dragonfly uses `IntSet` → `DenseSet`. Rudis currently omits a dedicated integer-only `IntSet`
encoding (storing integer members as `CompactKey` in `Small` or bytes in `PackedSet`), trading
extra RAM on pure-integer sets for simpler unified `SINTER`/`SRANDMEMBER`/`SPOP` code paths.

---

## 5. Sorted Set (ZSet): `PackedZSet` → `Box<ZIndex>` (`src/packedzset.rs`, `src/zindex.rs`, `src/table/zset.rs`)

Sorted sets are notoriously memory-hungry in naive implementations: storing each member twice (once
in a hash map, once in a balanced tree or skiplist) doubles both memory and allocations. Rudis uses
a two-tier design (`src/table.rs:165-177`):

### 5.1 Small Tier — `PackedZSet` (`src/packedzset.rs:73`)

Up to `SMALL_ZSET_LIMIT = 128` entries and `SMALL_ZSET_MAX_VALUE = 64 B` max member length
(`src/table.rs:165-169`, matching Redis/Valkey's `zset-max-listpack-entries` /
`zset-max-listpack-value`), Rudis packs the entire sorted set into a single contiguous byte buffer
kept in strictly ascending `(OrderedScore(score), member)` order:

```text
entry := [score: 8 B f64 LE][mlen: varint][member: mlen bytes]
```

Previously, `RudisZSet::Small` used `Vec<(OrderedScore, CompactKey)>` (32 B/element + power-of-2
slack = 1,024 B for 20 members). `PackedZSet` packs a 20-member ZSet with 16-byte members into
**500 bytes** (one 512 B jemalloc size class), and boxing `RudisZSet::Full(Box<ZIndex>)` keeps the
`Small` enum at **32 bytes** instead of `size_of::<ZIndex>()` (~256 B). Together, this cut 50K×20
ZSet ΔPSS by **−28.5%** — from **48.0 MB (2.06×)** down to **34.3 MB (1.47×)**, matching
Dragonfly v2.1's **33.9 MB (1.45×)**.

### 5.2 Large Tier — Single-Copy `ZIndex` (`src/zindex.rs:52`)

Once a sorted set exceeds 128 entries or a 64-byte member, it promotes to `Box<ZIndex>`:

- **Single-copy member storage:** Each `(score, member)` is stored *once* in a `PageStore<H>` as
  `[score: 8 B f64 LE][member bytes]`. A 5-byte member costs 14 bytes of page storage.
- **Two lightweight indices of 4-byte `u32` handles:**
  1. `dict: hashbrown::HashTable<H>` — maps `member → handle` for O(1) `ZSCORE` and duplicate checks.
  2. `runs: VecDeque<VecDeque<H>>` — a two-level deque of sorted handle runs (`CHUNK_MAX = 127`,
     `src/zindex.rs:34`, allocated at 128 `u32` handles = an exact **512-byte** jemalloc size class).
- **Fast operations across the board (`src/table/zset.rs:408-990`):**
  - `ZADD` score update rewrites the 8 score bytes in place and moves only the 4-byte handle.
  - `ZPOPMIN` / `ZPOPMAX` pop from the ends of the outer/inner `VecDeque`s in O(1) without shifting.
  - `ZRANK` and `ZRANGE` by index walk run lengths in `O(len / 127)` before jumping directly into
    the target run.

| Engine | Small ZSet | Large ZSet | 50K × 20 Members ΔPSS |
| :--- | :--- | :--- | ---: |
| **Valkey 9.2.0** | `listpack` (variable-width numeric scores) | `zskiplist` + `dict` | **23.5 MB** (1.01×) |
| **Dragonfly v2.1** | `listpack` | `B+Tree` + `DenseSet` | 33.9 MB (1.45×) |
| **Rudis 0.1.0** | `PackedZSet` (`[f64][varint][member]`) | `ZIndex` (`PageStore` + sorted handle runs + `HashTable`) | 34.3 MB (1.47×) |

---

## 6. Cross-Shard Blocking Pop (`BlockHub`) & `SORT` (`src/block.rs`, `src/connection/command/keys.rs`)

### 6.1 `BlockHub`: Zero-Cost Fast Path + Cross-Shard Wakeup (`src/block.rs`)

In a thread-per-core database, a client connected to shard 0 can run `BLPOP k1 k2 5` where `k1`
lives on shard 1 and `k2` lives on shard 3, and another client on shard 2 can `RPUSH k2 item`.
Rudis coordinates all blocking commands (`BLPOP`/`BRPOP`/`BLMPOP`, `BLMOVE`/`BRPOPLPUSH`,
`BZPOPMIN`/`BZPOPMAX`/`BZMPOP`, and `XREAD BLOCK`) through a per-port `BlockHub`
(`src/block.rs:111`):

- **Zero-overhead unblocked path:** `has_blocked_waiters()` (`src/block.rs:135-137`) checks a single
  `AtomicUsize` (`TOTAL_BLOCKED_WAITERS`) with `Ordering::Relaxed`. When no clients are blocked,
  `LPUSH`/`RPUSH`/`ZADD`/`XADD` never touch a mutex.
- **FIFO wakeup via `flume` channels:** Waiters register under `(db_idx, key)` queues
  (`list_waiters`, `zset_waiters`, `stream_waiters`). When a shard pushes to a watched key,
  `notify_list` / `notify_zset` / `notify_stream` (`src/block.rs:495, 766, 865`) pops directly from
  the shard's `RudisTable` and sends the item straight to the waiting client's channel.
- **Cross-shard `BLMOVE` atomicity (`WaiterOp::Wake`, `src/block.rs:80-84`):** If source and
  destination keys live on different shards, the pusher cannot mutate the destination shard's table.
  Instead, `WaiterOp::Wake` wakes the blocked client while reserving one element from later waiters
  so the client executes the move atomically under both shards' locks.
- **Cluster safety (`unblock_lost_slots`, `src/block.rs:144-152`):** If a slot migrates away during
  resharding or failover, Rudis immediately unblocks every client waiting on keys in that slot with
  `-MOVED <slot> <host>:<port>`, preventing infinite hangs on `timeout = 0` blockers.

### 6.2 `SORT` and `SORT_RO` (`src/connection/command/keys.rs:153-290`)

`SORT` and `SORT_RO` work uniformly across Lists, Sets, and Sorted Sets:
1. **Cluster slot enforcement (`lines 167-197`):** Validates that `STORE`, `BY <pattern>`, and
   `GET <pattern>` hash tags match the source key's slot (returning `CROSSSLOT` or Redis's exact
   cluster pattern error otherwise).
2. **`BY` pattern resolution (`lines 213-241`):** Substitutes `*` with each element via
   `pattern_subst_and_field`, supporting both string keys (`weight_*`) and hash fields
   (`obj_*->score`). If `BY` contains no `*` (e.g., `BY nosort`), sorting is skipped (except for
   Sets, which match Redis's alphabetical fallback).
3. **Numeric vs. `ALPHA` sort & `LIMIT` (`lines 243-255`):** Parses `f64` scores (or compares
   lexicographically under `ALPHA`), applies `DESC` and `LIMIT offset count` (`apply_sort_limit`).
4. **Multi-`GET` projection & `STORE` (`lines 258-290`):** Resolves `#` (self) plus any number of
   external `GET` string/hash patterns, then either streams the RESP array or atomically replaces
   the `STORE` destination list.

---

## 7. Full Memory Footprint Comparison & Honest Trade-Off Analysis

The table below combines the full 8-thread static memory benchmark from
[`docs/benchmarks/memory_footprint.md`](../benchmarks/memory_footprint.md) with our post-Issue-#5
small-string measurements (ΔPSS via `/proc/<pid>/smaps_rollup`, persistence disabled, fresh process
per scenario):

| Scenario (Raw Payload) | Rudis 0.1.0 | Valkey 9.2.0 | Dragonfly v2.1 | Takeaway |
| :--- | ---: | ---: | ---: | :--- |
| **1M Strings × 64 B ASCII** (69.6 MB) | **117.9 B/k**\* *(was 137.9 B/k)* | **117.0 B/k** (1.60×) | 119.1 B/k (1.63×) | Post-`#5` bit-packing + arena snapping **ties Valkey**, beats Dragonfly |
| **500K Strings × 64 B hex** | **102.5 B/k**\* | 116.7 B/k | — | `HeapPacked4` **beats Valkey by 14.2 B/k** |
| **200K Strings × 1 KB** (197.0 MB) | 216.5 MB (1.10×, 1,134.8 B/k) | 254.2 MB (1.29×, 1,332.5 B/k) | **193.1 MB** (0.98×)\*\* | Rudis **−14.8% vs. Valkey** (avoids jemalloc 1,280 B round-up) |
| **100K Hashes × 10 fields** (39.0 MB) | 53.2 MB (1.36×, 557.7 B/k) | **47.1 MB** (1.21×, 494.2 B/k) | 51.9 MB (1.33×, 544.6 B/k) | Valkey wins by 12.9%; Rudis within 2.4% of Dragonfly |
| **50K ZSets × 20 members** (23.3 MB) | 34.3 MB (1.47×, 719.6 B/k) | **23.5 MB** (1.01×, 493.6 B/k) | 33.9 MB (1.45×, 710.2 B/k) | `PackedZSet` cut Rudis by **−28.5%**, matching Dragonfly |
| **50K Lists × 20 items** (30.9 MB) | 48.3 MB (1.56×, 1,013.0 B/k) | **38.7 MB** (1.25×, 811.9 B/k) | 51.9 MB (1.68×, 1,089.2 B/k) | Rudis **−7.0% leaner than Dragonfly v2.1** |

*\* Post-Issue-#5 4-shard measurement after jemalloc decay (500K keys on a 32-physical-core Linux VM).*
*\*\* The 1 KB benchmark writes a constant-byte string (`"v" * 1024`), which Dragonfly's `CompactObj` compresses inline; on incompressible 1 KB payloads Dragonfly rises above 1.0× while Rudis stays flat at 1.10× (with `string-compression` off by default).*

### Where Valkey Still Wins — and Why

Being honest about structural trade-offs is more useful than cherry-picking benchmarks:

1. **Valkey's `listpack` integer encoding beats 8-byte `f64` and raw ASCII:** In `50K ZSets × 20`
   (**23.5 MB / 1.01×** vs. Rudis's **34.3 MB / 1.47×**), Valkey's `listpack` encodes small integer
   scores in **1–4 bytes** instead of an 8-byte IEEE-754 `f64`, and embeds short integer strings
   inside a single byte. Rudis's `PackedZSet` keeps fixed 8-byte `f64` scores for branchless
   comparison and exact float round-tripping, which costs ~4–6 bytes per member on small integer
   scores.
2. **Valkey's `kvobj` + single-threaded `dict` avoids per-shard empty-segment slack:** Valkey 9.2
   fuses key, value metadata, and small `sds` into compact `kvobj` allocations inside one shared
   table. Rudis's thread-per-core architecture partitions keys across independent shards, each with
   its own `RudisFlatTable` segments (`RawSegment`) and `SmallCollectionArena` — a small fixed
   overhead per shard that buys lock-free multi-core scaling and fork-less snapshots.
3. **Pure-integer Sets:** Without an `IntSet` specialization, a set of 100% 64-bit integers uses
   more RAM in Rudis than in Valkey's packed `int16`/`int32`/`int64` `intset`.

In return, Rudis achieves **near-parity with Valkey on 48–64 B strings**, **beats Valkey by
14.2 B/key on 64 B hex and 14.8% on 1 KiB strings**, **beats Dragonfly by 7.0% on Lists**, and
**matches Dragonfly on ZSets and Hashes** — all while preserving safe-Rust ownership boundaries,
zero-allocation `HGETALL`/`GET` fast paths, and multi-core thread-per-core throughput.

---

*Previous: [Part 13: Chaos Engineering, Cloud Gray-Failure Self-Healing, and Mining Upstream Production Bugs](13-chaos-engineering-gray-failures-and-upstream-bug-mining.md) · [Back to Series Index](README.md)*
