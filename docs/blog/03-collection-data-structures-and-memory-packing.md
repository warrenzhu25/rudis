> **Language:** **English** | [中文](zh-CN/03-collection-data-structures-and-memory-packing.md)

# Part 3: Collection Data Structures, Bit-Packed Strings, and Native Extensions

*Part 3 of [How Rudis Works Internally](README.md).*

---

## 1. Background: Small-Object Density vs. Large-Collection Scalability

In [Part 2](02-storage-engine-and-memory.md), we opened up `RudisFlatTable` and showed how
extendible hashing and a compile-time-enforced 40-byte `RudisEntry` keep the top-level keyspace
fast and compact. Real Redis workloads, however, rarely stop at `GET` and `SET`. Production caches
and queues are packed with **small strings** (UUIDs, hex digests, short tokens), **hashes** with
field-level TTLs, **lists** used as bounded queues, **sets**, **sorted sets**, **blocking pops**,
**`SORT`**, and increasingly **JSON documents** and **probabilistic filters**.

Every collection data structure is a tug-of-war between two competing forces:
1. **Small-object density:** Millions of 10-field hashes, 20-element lists, or 64-byte strings
   where one extra `Box`, an unaligned `Vec` doubling, or a jemalloc size-class boundary quietly
   adds 20%–50% to your RAM bill.
2. **Large-collection scalability:** A single hash, set, or sorted set growing to hundreds of
   thousands of members without turning `HSET`, `SPOP`, or `ZADD` into an `O(N)` latency cliff.

---

## 2. Architecture & Data Structures

### 2.1 Multi-Alphabet Bit-Packed Strings (`CompactStr`, `src/compact.rs`)

A `RudisValue` (`src/table.rs:1381`) and `CompactStr` (`src/compact.rs:713`) are both compile-time
asserted to **16 bytes** (1-byte discriminant + 15 payload bytes). How many characters fit *inline
with zero heap allocation* depends on the alphabet width:

| Representation | Length | Bits / Char | Alphabet / Notes | Heap Alloc |
| :--- | :--- | :--- | :--- | :--- |
| `Inline` / `Inline15` | `0..=15 B` | 8-bit | Arbitrary binary bytes | **0 B** |
| `Packed` / `Packed17` | `16..=17 B` | 7-bit | All ASCII (`0x00..=0x7F`), SWAR `pack7_u64` / `unpack7_u64` | **0 B** |
| `Packed6A18..20` / `Packed6B18..20` | `18..=20 B` | 6-bit | `ALPHABET_6A` (alnum + `:-`) / `ALPHABET_6B` (alnum + `_.`) | **0 B** |
| `Packed5A21..24` / `Packed5B21..24` | `21..=24 B` | 5-bit | `ALPHABET_5A` (hex, ISO timestamps) / `ALPHABET_5B` (lower + `:-_./ `) | **0 B** |
| `Packed4_25..30` | `25..=30 B` | 4-bit | Lowercase hex `0-9a-f` (`STR_MAX_PACKED_CAP = 30`) | **0 B** |
| `HeapPacked4/5A/5B/6A/6B` / `HeapPacked` | `25..=255 B` | 4–7-bit | Enabled only if packed size drops to a **strictly smaller jemalloc class** | Exact packed `Box<[u8]>` |
| `HeapCompressed` | `256 B..=16 MiB` | Adaptive LZF | Optional (`string-compression yes` or `AUTOTUNE`); requires `>= 20%` savings + smaller bin | `[clen: u32][lzf...]` |
| `Heap` / `Shared` | Any / `>= 256 B` | 8-bit raw | `Shared(Box<Bytes>)` promotes lazily on first read (`SHARE_MIN = 256`) | Exact raw bytes |

### 2.2 Hash: `SmallHash` → `PackedHash` on `PageStore` (`src/smallhash.rs`, `src/packedhash.rs`)

Hashes use a two-tier representation controlled by `hash-max-listpack-entries` (default **512**)
and `hash-max-listpack-value` (default **64 B**):

- **Small tier (`SmallHash`):** A single 8-byte `NonNull<u8>` pointing to one exact-sized heap
  block laid out as `[count: u32][len: u32][pairs...]`, where each pair is
  `[varint flen][field][varint vlen][value]`. Eliminating `Box<Vec<...>>` removes 32 bytes and one
  pointer chase; a 5 B field + 5 B value costs **12 B total**.
- **Large tier (`PackedHash`):** Packs `[varint flen][field][value]` into 4 KiB `PageStore` pages
  (`src/pagestore.rs:21`) indexed by a `hashbrown::HashTable<H>` holding 4-byte `u32` handles
  (`page << 12 | offset`, upgrading once to `u64` beyond $2^{20}$ pages). Page 0 lives inline
  inside `PageStore`. Same-length `HSET` overwrites in place; when half a page is marked dead,
  `PageStore::compact` slides live entries down and repoints their buckets.
- **Zero-overhead field TTL (`HEXPIRE` / `HPEXPIRE` / `HTTL` / `HPERSIST`):** Stored in a sparse
  side table `hash_field_expires`. Hashes without field TTLs pay zero bytes and short-circuit on a
  single `is_empty()` check. Expired fields emit Redis-compatible `hexpired` / `del` notifications.

### 2.3 List: `PackedList` & `SmallCollectionArena` (`src/packedlist.rs`, `src/allocator.rs`)

Instead of `VecDeque<Bytes>` (32 B per element handle), `PackedList` stores a `VecDeque<Chunk>`
tuned for jemalloc and zero-copy large items:

```text
PackedList { chunks: VecDeque<Chunk>, len: usize }
  ├── Chunk::Packed(Vec<u8>)   // <= 63 B items, max 4,092 B payload + 4 B hdr = 4,096 B exact
  │     [count: u16][head: u16][ ... free gap ... ][len][bytes][rev_len][len][bytes][rev_len]
  │                                                ▲ buf[head..]
  └── Chunk::Big(Bytes)        // > 63 B items: shared zero-copy without copying
```

Each packed entry stores `[varint len][bytes][reversed varint len]` for O(1) bidirectional walking.
`LPUSH` writes into the gap before `head` in amortized O(1); `LPOP` simply advances `head`. Putting
the 4-byte header inside the `Vec<u8>` keeps `Chunk::Packed` at 24 B (fitting alongside `Bytes` in
a 32 B enum without boxing) and caps full chunks at exactly **4,096 B** (avoiding a 5,120 B
jemalloc round-up).

### 2.4 Set: `SmallSetEntry` → `Box<PackedSet>` (`src/table/set.rs`, `src/packedset.rs`)

Sets promote at `SMALL_SET_LIMIT = 64`:

```rust
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),               // <= 64 members: { hash: u64, member: CompactKey }
    Full(Box<crate::packedset::PackedSet>),  // > 64 members: boxed to keep RudisSet at 24 B
}
```

In `Small`, caching a 64-bit `hash` lets `SADD`/`SISMEMBER`/`SINTER` reject mismatches with one
integer compare before touching member bytes. `Full` packs members into `PageStore` pages indexed
by 4-byte `u32` handles.

### 2.5 Sorted Set (ZSet): `PackedZSet` → `Box<ZIndex>` (`src/packedzset.rs`, `src/zindex.rs`)

- **Small tier (`PackedZSet`, `<= 128` entries and `<= 64 B` members):** Packs the entire ZSet in
  strictly ascending `(OrderedScore(score), member)` order inside one contiguous byte buffer:
  `[score: 8 B f64 LE][mlen: varint][member: mlen bytes]`. A 20-member ZSet with 16 B members fits
  in **500 B** (one 512 B jemalloc class).
- **Large tier (Single-Copy `ZIndex`):** Stores each `(score, member)` *once* in `PageStore<H>`,
  indexed by two lightweight 4-byte handle structures: `dict: hashbrown::HashTable<H>` (O(1)
  `ZSCORE`) and `runs: VecDeque<VecDeque<H>>` (two-level sorted handle runs with `CHUNK_MAX = 127`,
  allocating 128 × `u32` = exact **512 B** jemalloc class). `ZADD` score updates rewrite 8 bytes in
  place and move only a 4-byte handle; `ZPOPMIN`/`ZPOPMAX` are O(1); `ZRANK`/`ZRANGE` skip runs in
  `O(len / 127)`.

### 2.6 Cross-Shard Blocking (`BlockHub`) & `SORT` (`src/block.rs`, `src/connection/command/keys.rs`)

All blocking commands (`BLPOP`/`BRPOP`/`BLMPOP`, `BLMOVE`, `BZPOPMIN`/`BZPOPMAX`, `XREAD BLOCK`)
coordinate through a per-port `BlockHub`:
- **Zero-overhead unblocked fast path:** `has_blocked_waiters()` checks one `Relaxed`
  `AtomicUsize`; when idle, `LPUSH`/`RPUSH`/`ZADD`/`XADD` never touch a mutex.
- **FIFO wakeup & cross-shard `BLMOVE`:** Waiters park on `flume` channels keyed by `(db_idx,
  key)`. For cross-shard `BLMOVE`, `WaiterOp::Wake` reserves an element and wakes the client to
  execute the move atomically across both shards.
- **Cluster safety (`unblock_lost_slots`):** Migrating a slot immediately unblocks waiting clients
  with `-MOVED`, preventing infinite hangs on `timeout = 0` blockers.

`SORT` / `SORT_RO` work uniformly across Lists, Sets, and ZSets — enforcing cluster slot rules,
resolving `BY` string/hash patterns, numeric/`ALPHA` sorting, `LIMIT`, multi-`GET` projections, and
atomic `STORE`.

### 2.7 Native JSON & Probabilistic Data Structures (`src/json.rs`, `src/probabilistic.rs`)

In Redis, `JSON.*`, Bloom Filters (`BF.*`), Cuckoo Filters (`CF.*`), Count-Min Sketch (`CMS.*`),
and Top-K (`TOPK.*`) are **external C modules** (`RedisJSON`, `RedisBloom`) with FFI marshalling
overhead and separate build/persistence glue. Rudis compiles all of them **natively in Rust** inside
the core engine:
- **Zero module boundary:** Values live directly in `LocalDb`, serialize natively into RDB and AOF,
  and replicate identically across `PSYNC2`, `DFLY FLOW`, and `ASM` slot migrations.
- **Adversarial input hardening:** `JSON.*` enforces `MAX_JSON_PATH_SEGMENTS = 128` and bounded
  recursion depth to block stack-overflow DoS; probabilistic filters validate capacity and
  error-rate bounds up front so hostile parameters cannot trigger multi-gigabyte OOM allocations.
- **Trade-off:** Compiling them natively adds ~2 MB to the binary; deployments wanting a strict
  vanilla-Redis command surface can disable them via `--enable-experimental-commands no`.

---

## 3. Bottlenecks & Optimizations

1. **`RawSegment::grow_arena` jemalloc size-class snapping (`src/table.rs:2111-2136`):** Fixed
   arena growth steps frequently requested awkward byte counts (e.g., 25,000 B) that jemalloc
   rounded up to 28 KiB or 32 KiB — wasting up to **8 KiB per segment**. Snapping the target size
   up to jemalloc's exact size class (512 B, 2 KiB, 4 KiB, 8 KiB steps) and dividing by `40`
   (`size_of::<RudisEntry>()`) made every allocated byte usable and cut 64 B ASCII string ΔPSS from
   `139.4 B/key` down to **`117.9 B/key` (−15.4%)**.
2. **Zero-allocation `HGETALL` & direct `CompactStr` RESP serialization:**
   - Old `HGETALL` on a 10-field hash allocated a `Vec<(Bytes, Bytes)>`, 20 `Bytes` copies, and
     formatting buffers (**41 heap allocations per call**). `write_hgetall_resp` streams borrowed
     `&[u8]` slices straight from `SmallHash` or `PackedHash` into the output buffer with **0 heap
     allocations**.
   - On `GET`, `CompactStr::write_resp_bulk` unpacks `HeapPacked*` straight into the connection
     output buffer; on `SET`, `try_overwrite_in_place` repacks same-length compatible strings into
     the existing heap block with zero `malloc`/`free`.
3. **Exact-fit `PackedList` pre-sizing & `SmallCollectionArena` recycling:** `reserve_for_back` /
   `reserve_for_front` pre-size single-chunk pushes exactly; when `LPOP`/`RPOP`/`LMOVE` empties a
   collection, its shell returns to the shard's thread-local `SmallCollectionArena` instead of
   thrashing the allocator on high-churn queues.

---

## 4. Deep Engineering Lessons

### Lesson 1: Rust Enum Sizing & `PackedZSet` (−28.5% ZSet ΔPSS)

In Rust, an `enum` is always sized to its **largest variant**. Before we boxed `RudisSet::Full` and
`RudisZSet::Full`, every 3-member small set or 20-member small ZSet carried `size_of::<ZIndex>()`
(~256 B) of dead inline space! Boxing `Full(Box<ZIndex>)` shrank `RudisZSet` to **32 B**, and
replacing `Vec<(OrderedScore, CompactKey)>` (1,024 B for 20 members) with contiguous `PackedZSet`
(500 B) cut 50K×20 ZSet ΔPSS by **−28.5%** (`48.0 MB` → **`34.3 MB`**), matching Dragonfly v2.1
(`33.9 MB`).

### Lesson 2: The `PackedSet::spop` 1.50 ms p99 Tail-Latency Cliff

During benchmarking, draining a 200K-member set with `SPOP 200` spiked *other* clients' p99 on the
same core to **1.50 ms**. Because `PackedSet` uses an open-addressed `HashTable`, every `SPOP`
call restarted its scan from bucket `0` — repeatedly walking tens of thousands of already-emptied
buckets! Adding a persistent `pop_cursor` (`src/packedset.rs:30, 108-120`) turned a full drain into
a single linear pass across the table.

---

## 5. Benchmarks, Honest Trade-Offs & Reproduction

Measured on a **32-physical-core Linux VM** (ΔPSS via `/proc/<pid>/smaps_rollup`, persistence
disabled, fresh process per scenario, after jemalloc dirty-page decay):

### 5.1 Small-String ΔPSS (500K Keys, 4 Shards)

| Workload (500K keys) | Rudis | Valkey 9.2.0 | Dragonfly v2.1 | Notes |
| :--- | ---: | ---: | ---: | :--- |
| **15 B ASCII** | **69.6 B/key** | — | — | 100% inline (`Inline15`), 0 heap allocs |
| **30 B hex** | **69.4 B/key** | — | — | 100% inline (`Packed4_30`), **0 heap allocs** |
| **32 B hex** | **86.0 B/key** | — | — | `HeapPacked4` (16 B bin vs. 32 B raw) |
| **48 B ASCII** | **102.9 B/key** | 101.9 B/key | — | Ties Valkey 9.2 (+1.0 B/key) |
| **64 B ASCII** | **117.9 B/key** | 116.7 B/key | 119.1 B/key | Down from 139.4 B/key (−15.4%); ties Valkey, beats Dragonfly |
| **64 B hex** | **102.5 B/key** | 116.7 B/key | — | `HeapPacked4` (32 B bin); **beats Valkey by 14.2 B/key** |

### 5.2 Full Collection ΔPSS (8 Threads, [`docs/benchmarks/memory_footprint.md`](../benchmarks/memory_footprint.md))

| Scenario (Raw Payload) | Rudis 0.1.0 | Valkey 9.2.0 | Dragonfly v2.1 | Takeaway |
| :--- | ---: | ---: | ---: | :--- |
| **200K Strings × 1 KiB** (197 MB) | 217 MB (1.10x) | 254 MB (1.29x) | **193 MB** (0.98x)\* | Rudis **−14.8% vs. Valkey** (avoids 1,280 B bin) |
| **100K Hashes × 10 fields** (39.0 MB) | 53.2 MB (1.36x) | **47.1 MB** (1.21x) | 51.9 MB (1.33x) | Valkey leads 12.9%; Rudis within 2.4% of Dragonfly |
| **50K ZSets × 20 members** (23.3 MB) | 34.3 MB (1.47x) | **23.5 MB** (1.01x) | 33.9 MB (1.45x) | `PackedZSet` cut Rudis **−28.5%**, matching Dragonfly |
| **50K Lists × 20 items** (30.9 MB) | 48.3 MB (1.56x) | **38.7 MB** (1.25x) | 51.9 MB (1.68x) | Rudis **−7.0% leaner than Dragonfly v2.1** |

*\* The 1 KiB scenario writes repeated `"v" * 1024`, triggering Dragonfly's inline compression; on
incompressible 1 KiB bytes Dragonfly rises above 1.0x while Rudis stays flat at 1.10x.*

### Honest Trade-Offs: Where Valkey Still Wins

1. **Variable-width integer encoding in `listpack`:** On `50K ZSets × 20` (**23.5 MB** vs. Rudis's
   **34.3 MB**), Valkey encodes small integer scores in 1–4 B; Rudis keeps fixed 8 B IEEE-754 `f64`
   for branchless comparisons and exact float round-tripping.
2. **Single-table `kvobj` vs. per-shard segment slack:** Valkey 9.2 fuses key/value metadata inside
   one shared table; Rudis pays a small per-shard `RawSegment` + `SmallCollectionArena` overhead in
   exchange for lock-free multi-core scaling and fork-less snapshots.
3. **Pure-integer Sets:** Rudis omits a specialized `intset`, trading extra RAM on 100% integer
   sets for unified `SINTER`/`SRANDMEMBER`/`SPOP` code paths.

### Reproduce Yourself

```bash
cargo build --release
python3 scripts/benchmark_memory.py
python3 scripts/benchmark_subsystems.py
```

---

*Previous: [Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte](02-storage-engine-and-memory.md) · [Back to Series Index](README.md) · Next: [Part 4: Fork-less Persistence, Parallel Replication, and Zero-Downtime Migration](04-persistence-replication-and-zero-downtime-migration.md)*
