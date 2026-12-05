> **Language:** **English** | [中文](zh-CN/02-storage-engine-and-memory.md)

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte

*Part 2 of [How Rudis Works Internally](README.md).*

In an in-memory database, **bytes per key is literally your cloud bill**. You can beat every
competitor by 2× on throughput, and production teams will still walk away if storing 100 million
keys costs 30% more RAM. Worse, memory problems rarely show up in a 5-second microbenchmark — they
ambush you at 3 AM as a slow RSS climb, a sudden stop-the-world rehash spike, or a "flaky" test
that turns out to be a 3.5 MiB leak hiding in plain sight.

In [Part 1](01-thread-per-core-and-io-uring.md), we saw how each Rudis core owns a private
`Rc<RefCell<LocalDb>>` with zero locking on the hot path. In this second part, we open up
`src/table.rs` and `src/compact.rs` down to the bit level: how Rudis's extendible-hashing
`RudisFlatTable` eliminates global rehashes, how a single `GET` probes 16 control bytes at once,
how `CompactKey` and `CompactStr` pack keys, 40-bit millisecond TTLs, and SWAR-compressed ASCII
into a compile-time-enforced **40-byte `RudisEntry`**, why Rudis uses **15% less RAM than Valkey
9.2 on 1 KiB values**, and the two real memory bugs we hunted down along the way.

---

## Why Rudis Chose `RudisFlatTable`: Valkey `dict` vs. Dragonfly `DashTable` vs. Rudis

When designing the per-shard hash table, we had three real options on the table: port Redis /
Valkey's classic chained `dict`, clone Dragonfly's displacement-based `DashTable`, or build a
hybrid tailored to Rust's ownership model and fork-less snapshots. Comparing all three side by side
makes it obvious why we chose the hybrid **`RudisFlatTable`** (`src/table.rs:2604`):

| Design Axis | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **Growth / Resize** | Global power-of-two doubling (`ht[0]` → `ht[1]` incremental rehash) | Extendible hashing: split one fixed segment (~48 KiB) | Extendible hashing: split one 1,024-slot `RawSegment` (~48 KiB) + buddy merge |
| **Collision / Probing** | Heap-allocated linked-list chains (`dictEntry*` pointer chasing) | 2-choice 14-slot buckets + cuckoo-like **displacement** + 4 stash buckets | **16-byte SwissTable SIMD** linear group probing + 4 stash slots (no displacement) |
| **Entry Storage** | Separate heap `dictEntry` + `robj` + `sds` allocations | Stored **inline** inside bucket slots | **Decoupled**: 3 B probe metadata (`ctrl` + `slot_idx`) + dense `entries` arena |
| **Empty-Slot Cost** | 8 B bucket pointer + allocator fragmentation | Full bucket slot width (~16–24 B) | **Only 3 bytes** (`1 B ctrl + 2 B slot_idx`) |
| **Snapshot Walk** | Pointer chasing + OS `fork()` | Sparse bucket scan across segments | **Contiguous `Vec<RudisEntry>` scan** (skips zero empty hash slots!) |

### Why Not Valkey's `dict`?
Classic Redis and Valkey store every database in a power-of-two chained hash table. That design is
simple and battle-tested, but every key-value node (`dictEntry`) is a separate heap allocation
chasing pointers across cache lines, and doubling a 50-million-key table keeps both `ht[0]` and
`ht[1]` alive in RAM simultaneously while rehashing slowly drains across millions of commands.

### How `RudisFlatTable` Differs from Dragonfly's `DashTable` — and Why
Both Dragonfly and Rudis use **extendible hashing** (`directory` indexed by the top `global_depth`
bits of the 64-bit hash, pointing to L1/L2-cache-resident segments so splits happen locally in
microseconds with zero global pause). Where they diverge sharply is **inside each segment**:

Dragonfly's `DashTable` stores keys and values *directly inside* fixed-size 14-slot buckets and
uses 2-choice probing plus **displacement** (evicting an existing key to its alternate bucket on
insert) to push bucket load factors up to ~85–90%. That gives DashTable slightly tighter memory on
tiny values — but at the cost of complex displacement mutations and sparser bucket scanning.

Rudis instead decouples **probing** from **storage** inside every `RawSegment` (`SEG_CAP = 1024`,
`STASH_CAP = 4`):

1. **Zero displacement complexity & rock-solid worst-case insert latency:** Probing uses 16-byte
   SwissTable SIMD linear group scanning (`ctrl: [u8; 1024 + 16]`) with 4 overflow stash slots. An
   insert never shuffles existing keys between buckets, which keeps insert latency predictable and
   makes userspace copy-on-write snapshot cursors drastically simpler.
2. **Empty hash slots cost only 3 bytes instead of 42 bytes:** Because the 40-byte `RudisEntry`
   and 2-byte `last_access` live in a **dense `entries` arena** (with freed slots recycled in O(1)
   via a `holes: Vec<u64>` bitset), we can run the hash table at a comfortable **65–70% load
   factor** — where linear SIMD probing averages **~1.05 groups per lookup** (almost always a
   single 16-byte L1 cache read!) — while the 40-byte `entries` arena stays **~95% dense** without
   needing displacement!
3. **Cache-hot SIMD probing:** Checking 16 candidate slots reads 16 contiguous `u8` fingerprint
   bytes in one cache line and never touches a single 40-byte `RudisEntry` until a 7-bit H2 tag
   actually matches.
4. **Contiguous iteration for fork-less snapshots (`BGSAVE` / `FULLRESYNC` / `ASM`):** Walking live
   keys for a snapshot or `SCAN` iterates the dense `entries` vector linearly rather than chasing
   linked-list pointers (Valkey) or stepping over empty bucket slots. And after mass deletes, when
   two buddy segments drop to `<= MERGE_MAX_ITEMS` (`256` combined entries, far below the 7/8 split
   point so they never ping-pong), `shrink_step` merges them back into one segment automatically.

**The honest trade-off vs. Dragonfly:** Dragonfly's inline DashTable + LZF compression still edges
out Rudis on tiny 32 B keys (**87 B/key vs. Rudis's 94.1 B/key** on incompressible random bytes,
and more on highly compressible repeated text), whereas Rudis's decoupled arena gives faster
pipelined `GET`/`MGET` (+47% / +141% on 16 cores) and simpler fork-less snapshot iteration.

---

## Tracing a Single `GET` Through a `RawSegment`

Inside each `RawSegment`, Rudis separates hot probing metadata from the 40-byte key-value payload
into five parallel compact arrays:

```text
RawSegment (1,024 main slots + 4 stash slots)
┌──────────────────────────────────────────────────────────┐
│ ctrl:        [u8; 1024 + 16]   1 B/slot (EMPTY / DEL / H2)│  <-- probed 16 B at a time!
│ slot_idx:    [u16; 1028]       2 B/slot -> index in arena │
├──────────────────────────────────────────────────────────┤
│ entries:     Vec<RudisEntry>   40 B/live entry (dense!)   │
│ last_access: Vec<u16>          2 B/live entry (LRU / LFU) │
│ holes:       Vec<u64>          bitset of freed arena slots│
└──────────────────────────────────────────────────────────┘
```

### What Is a `RawSegment`?

If you are reading Rudis's storage code (`src/table.rs`) for the first time, **`RawSegment`** is the
single most important struct to understand. Think of `RudisFlatTable` as a two-level book:
- The **directory** (`Vec<Rc<RefCell<RawSegment>>>`, length $2^{\text{global\_depth}}$) is the
  table of contents. Multiple adjacent directory slots can point to the same `RawSegment` until that
  segment fills up.
- Each **`RawSegment`** is one self-contained, fixed-ceiling mini hash table holding up to ~896 live
  keys (backed by `1,024` SwissTable probe slots plus a small stash). Inside a `RawSegment`, probe
  metadata (`ctrl` + `slot_idx`, fixed-size arrays) is separated from the actual payload storage
  (`entries: Vec<RudisEntry>` and parallel `last_access: Vec<u16>`, which grow dynamically as keys
  arrive).
- When a `RawSegment` hits its load limit, Rudis allocates **one** new sibling `RawSegment`, bumps
  both segments' `local_depth` by 1, re-distributes only those ~896 keys by their next hash bit, and
  updates the directory pointers. The other 10,000 segments in the shard are never touched — which
  is why Rudis has zero stop-the-world rehashes, and also why even a tiny per-segment `Vec`
  over-allocation multiplies across thousands of segments (as we will see in Story 2 below).

Watch what happens when `GET "user:42"` arrives with its precomputed 64-bit hash `h`:

1. **Directory lookup (1 array load):** The top `global_depth` bits of `h` index `self.directory`,
   giving the owning `RawSegment`.
2. **16-way SIMD fingerprint probe (`probe_group_match_del_empty`, `src/table.rs:1796`):** The
   bottom 7 bits of `h` form a 1-byte H2 fingerprint `tag`, and the middle bits choose a starting
   16-slot group inside `ctrl`. Rudis compares `tag` against all 16 bytes of `ctrl[group..group+16]`
   simultaneously, producing a 16-bit `match_mask` and `empty_mask`. Only slots whose bit is set in
   `match_mask` are even inspected; if `empty_mask != 0`, probing terminates immediately — the key
   cannot exist.
3. **Indirection to the dense arena:** For each candidate bit in `match_mask`, Rudis reads
   `i = self.slot_idx[slot] as usize` (2 bytes) and compares `self.entries[i].key` against
   `"user:42"`. Because `entries` is packed densely (with freed positions recycled in O(1) via the
   `holes` bitset), empty hash slots waste only **3 bytes** (`ctrl` + `slot_idx`) instead of 42
   bytes!
4. **Access clock stamp:** On a hit, Rudis updates `self.last_access[i]` in place (2 bytes) and
   returns the value — often without touching a single heap pointer if both key and value are
   inline.

---

## Bit-Level Packing: Fitting Every Entry into 40 Bytes

Every byte inside `RudisEntry` is guarded by compile-time assertions (`src/table.rs:1426, 1661`,
`src/compact.rs:84, 496`). If a future refactor accidentally adds even one padding byte, the crate
refuses to compile:

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche optimization
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

### `CompactKey` (24 bytes): Inline Keys *and* Inline 40-Bit TTLs
In Redis and Valkey, setting a TTL on a key inserts a second entry into a separate `expires` hash
table — paying another bucket pointer, key pointer, and 8-byte timestamp. Rudis eliminates the
`expires` table entirely by embedding the deadline directly inside `CompactKey`:

- Keys up to **23 bytes** without a TTL live inline (`Inline23([u8; 23])` + 1-byte enum tag):
  **zero heap allocations, zero TTL overhead**.
- Keys up to **18 bytes with a TTL** use `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`. The 5-byte
  tail stores a 40-bit millisecond deadline (`pack_ttl_ms`, covering ~34.8 years at Redis's exact
  1 ms expiry precision). A key like `"session:9f82a1"` with `EX 3600` still takes **zero heap
  allocations**!
- Longer keys fall back to `Heap(Box<[u8]>)` or `HeapTtl(Box<[u8]>)`, where `HeapTtl` prefixes the
  8-byte nanosecond deadline onto the front of the same heap allocation so a single cache miss
  fetches both the key bytes and its expiry.

### `CompactStr` (16 bytes): Inline + SWAR 5/6/7-Bit Packing + Lazy `Bytes`
The 16-byte `RudisValue` wraps `CompactStr` (plus tagged handles for hashes, lists, sets, sorted
sets, streams, and NVMe `TieredPointer`s). For strings, `CompactStr` uses four tiers:

1. **Raw inline (≤15 bytes):** `Inline15([u8; 15])` — zero heap allocation for arbitrary binary
   bytes.
2. **Inline 6-bit and 5-bit ASCII packing (16–24 bytes):** Short ASCII values like UUID fragments,
   JSON tokens, or decimal strings pack at 5 or 6 bits per character (`Packed6A/B`, `Packed5A/B`),
   fitting up to **24 bytes** directly inside the 16-byte stack handle with zero heap allocation!
3. **SWAR 7-bit heap packing (`HeapPacked`):** For longer ASCII strings (`25..SHARE_MIN`),
   `pack7_u64` squeezes 8 ASCII bytes into 7 bytes using three branchless shifts and masks.
   Crucially, `heap_pack_pays` checks `alloc_class(packed_len(n)) < alloc_class(n)` first — Rudis
   only pays the tiny unpack CPU cost when 7-bit packing actually drops the allocation into a
   **smaller jemalloc size class** (for example, packing 40 B → 35 B wouldn't save a jemalloc bin
   since both land in 48 B, whereas packing 36 B → 32 B drops from 48 B to 32 B and saves 16 bytes
   per key!).
4. **Lazy `Shared(Box<Bytes>)`:** Values `>= SHARE_MIN` are reference-counted so `GET` and
   replication never copy megabyte payloads.

### One 2-Byte Clock for Both LRU and LFU (`src/table.rs:1821-1860`)
Each live entry pays only **2 bytes** (`u16`) in `last_access` (Valkey pays 24 bits). Under LRU
policies, those 16 bits hold coarse seconds (`lru_now().wrapping_sub(last)`, exact up to ~18.2
hours). When a `*-lfu` policy is enabled (`LFU_ACTIVE = true`), the exact same 2 bytes switch to
Redis's split layout: the high byte stores the last decrement minute (`mod 256`), and the low byte
holds the logarithmic access counter (initialized to `LFU_INIT_VAL = 5` and decayed identically to
Redis's `LFUDecrAndReturn`). Switching policies adds **zero bytes**.

---

## Memory Benchmarks: Why Rudis Beats Valkey by 15% at 1 KiB (and Trails by 5 B at 32 B)

We measure memory honestly with `scripts/benchmark_memory.py` on 8 threads using **random,
incompressible binary bytes** (never `DEBUG POPULATE`, which repeats a single byte and lets
Dragonfly's LZF compression distort the table):

| Dataset | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **10,000,000 keys × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **1,000,000 keys × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

The two rows tell a fascinating allocator story.

At **1 KiB**, Rudis beats Valkey by **204 bytes per key (−15.2%)** and comes within 2.3% of
Dragonfly. Why? In Valkey, a 1,024-byte string is wrapped in an `sds` header (5–9 bytes) plus a
null terminator plus a `robj` struct. Those few extra bytes push the allocation from `1,024 B` to
`~1,034 B` — forcing jemalloc to round it up to the **1,280-byte size class**, wasting 246 bytes on
every single key! Rudis stores the 1,024 bytes as an exact `Box<[u8]>` with no prefix header or
null byte, landing cleanly inside jemalloc's 1,024-byte bin.

At **32 B random binary values**, the exact byte budget for Rudis's `94.1 B/key` RSS
(`85.3 B/key` `used_memory`) breaks down cleanly: `40 B` (`RudisEntry`) + `2 B` (`last_access`) +
`~4.5 B` (`ctrl` + `slot_idx` at ~65–70% load) + `~2.5 B` (arena slack) + `32 B` (`Box<[u8]>`
in jemalloc's 32 B bin) + `~13 B` (directory, segment headers, and jemalloc page metadata). That is
~5 bytes more than Valkey, while filling 10 million keys in **3.7–4.9 seconds vs. Valkey's 14.3
seconds**.

---

## Two War Stories from Production Testing

### Story 1: The 30% `unit/lazyfree` CI Flake That Was Really a 3.5 MiB/Entry Leak

- **Background:** Redis's official `unit/lazyfree` TCL test verifies that deleting a large collection
  with `UNLINK` genuinely returns memory to the OS. The test builds a 100,000-element set with a
  single massive `SADD` command, runs `UNLINK`, and asserts that process RSS drops substantially.
- **Problem:** For weeks, `unit/lazyfree` failed ~30% of the time in CI. It was tempting to dismiss
  it as jemalloc decay timing noise, but dumping allocator stats right after `UNLINK` showed
  something bizarre: the 100,000-element set *had* been freed, yet **3.5 MiB remained permanently
  pinned inside the server**. Tracing the allocation site led straight to `src/slowlog.rs`: the
  100,000-argument `SADD` was slow enough to trigger the slowlog, and our slowlog recorder cloned
  all 100,000 arguments into a `Vec<Bytes>` before calling `argv.truncate(31)` — **without calling
  `shrink_to_fit()`**. That left a 3.5 MiB backing array trapped inside every slowlog entry until 128
  newer slow commands evicted it!
- **Fix:** Truncated `argv` *before* cloning (`2819ba4`), flushed jemalloc's thread-local cache
  (`thread.tcache.flush`) after lazyfree `UNLINK`/`FLUSH` (`df147da`), and tuned jemalloc decay
  (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`).
- **Outcome:** `unit/lazyfree` flipped from 30% flaky to **100% green**, and the same jemalloc decay
  tuning cut 10M-key steady-state RSS by ~10%.

### Story 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After `RawSegment` Splits (`5326374`)

- **Background:** Because `RudisFlatTable` stores 10 million keys across ~15,000 independent
  `RawSegment`s, every `RawSegment`'s dynamic `entries: Vec<RudisEntry>` (40 B/slot) and
  `last_access: Vec<u16>` (2 B/slot) vectors are multiplied 15,000×. During bulk-load profiling, we
  noticed peak RSS surging far above steady-state `used_memory`.
- **Problem:** Auditing `RawSegment::insert_at` exposed an expensive Rust `Vec` default. When a
  `RawSegment` split at ~896 live keys into two ~448-key children, each child called
  `reserve_entries_exact(448)`. On the **very next** insert into that child, `self.entries.push(entry)`
  hit `len == capacity == 448` and Rust's `Vec` **doubled** capacity straight from `448 → 896` —
  instantly allocating 448 empty 40-byte slots (**~18 KiB wasted per segment**, or **>150 MiB** of
  unused RAM across 10M keys!).
- **Fix:** Replaced `Vec`'s 2× doubling with bounded **64-entry `reserve_exact` step growth**
  (~2.5 KiB per step, capped at `SEG_CAP + STASH_CAP`) for both `entries` and `last_access`, and
  tightened `trim_step`'s idle compaction threshold from 12.5% to 6.25%.
- **Outcome:** Bulk-load doubling spikes disappeared completely, settled 10M × 32 B RSS dropped to
  **94.1 B/key** (`used_memory` **85.3 B/key**), and 10M-key fill time stayed at **4.9 s** with zero
  throughput regression.

---

## Takeaways

Winning on memory is a game of respecting allocator size classes and refusing to trust "flaky"
memory tests. Extendible hashing eliminates stop-the-world rehashes, embedding 40-bit TTLs in
`CompactKey` eliminates the `expires` dictionary, and exact `Box<[u8]>` sizing beats Valkey by 15%
on 1 KiB payloads.

In [Part 3](03-forkless-persistence-and-3x-full-sync.md), we move from RAM to the wire and disk:
how Rudis produces point-in-time RDB snapshots with zero `fork()` calls, how we sped up full sync
by **3.14×** (to 594 MB/s), and why a naive in-memory `Vec<u8>` diskless buffer lost to disk by
35% until we replaced it with Linux `memfd_create`.
