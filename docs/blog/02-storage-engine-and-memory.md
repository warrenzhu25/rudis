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

## Why We Replaced Redis's `dict` with Extendible Hashing

Classic Redis and Valkey store every database in a single power-of-two chained hash table (`dict`).
When the table fills up, it allocates a second bucket array twice as large (`ht[1]`) and
incrementally rehashes buckets from `ht[0]` into `ht[1]` across subsequent commands. That design
worked remarkably well for fifteen years, but it carries two structural costs: every key-value node
(`dictEntry`) is a separate heap allocation chasing pointers across cache lines, and doubling a
50-million-key table still creates a long memory-overhead tail while both tables coexist.

Following Dragonfly's DashTable architecture, each Rudis shard instead stores its keys in an
**extendible hash table** (`RudisFlatTable`, `src/table.rs:2604`). Rather than one giant hash
table, the keyspace is broken into a flat `directory: Vec<u32>` indexed by the top `global_depth`
bits of each key's 64-bit hash, pointing to fixed-size **1,024-slot SIMD `RawSegment`s**
(`SEG_CAP = 1 << 10`, ~48 KiB each — small enough to sit comfortably inside a core's L1/L2 cache).
Each segment also keeps **4 overflow stash slots** (`STASH_CAP = 4`) so an unlucky local collision
never triggers a premature split.

When a single segment fills up, **only that 1,024-slot segment splits into two** — a few
microseconds of local work with zero global pause and zero second table. Conversely, after a mass
delete, when two buddy segments drop to `<= MERGE_MAX_ITEMS` (`256` combined entries, a quarter
of a segment — far below the 7/8 split point so they never ping-pong), `shrink_step` merges them
back into one segment and reclaims the directory/segment overhead.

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
For weeks, Redis's official `unit/lazyfree` TCL test failed roughly 30% of the time in CI. The test
inserts 100,000 elements into a set with a single massive `SADD`, runs `UNLINK`, and checks that
process RSS drops substantially. It would have been tempting to blame timing noise and bump a
sleep.

Instead, dumping allocator stats after the `UNLINK` showed something bizarre: the 100,000-element
set *had* been freed, yet **3.5 MiB was still pinned inside the server**. Tracing the allocation
site led straight to `src/slowlog.rs`! The 100,000-argument `SADD` was slow enough to trigger the
slowlog. Our slowlog code cloned all 100,000 arguments into a `Vec<Bytes>` and then called
`argv.truncate(31)` **without calling `shrink_to_fit()`** — leaving a 3.5 MiB backing array pinned
inside every slowlog entry until 128 newer slow commands evicted it!

Truncating *before* cloning (`2819ba4`), flushing jemalloc's thread-local cache after lazyfree
`UNLINK`/`FLUSH` (`df147da`), and tuning jemalloc decay (`dirty_decay_ms=1000, muzzy_decay_ms=0`,
`d6eb604`) turned `unit/lazyfree` 100% green and simultaneously cut 10M-key RSS by ~10%.

### Story 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After Segment Splits (`5326374`)
When we audited why 10M × 32 B peak RSS spiked during bulk loads, we found an embarrassing default
in `RawSegment::insert_at`. When a segment split at ~896 items, each child segment called
`reserve_entries_exact(448)`. On the **very next** insert into that child, `self.entries.push(entry)`
hit `len == capacity == 448` and Rust's `Vec` **doubled** capacity straight from `448 → 896` —
instantly allocating 448 empty 40-byte slots (**~18 KiB wasted per segment**, or >150 MiB across
10M keys!).

Replacing 2× doubling with bounded **64-entry `reserve_exact` steps** (~2.5 KiB per step, capped at
`SEG_CAP + STASH_CAP`) and tightening `trim_step`'s idle compaction threshold from 12.5% to 6.25%
eliminated bulk-load doubling spikes and dropped settled 10M × 32 B RSS to **94.1 B/key** with
zero throughput regression.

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
