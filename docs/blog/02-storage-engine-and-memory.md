> **Language:** **English** | [中文](zh-CN/02-storage-engine-and-memory.md)

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte

*Part 2 of [How Rudis Works Internally](README.md).*

In an in-memory database, **bytes per key is literally your cloud bill**. You can beat every
competitor by 2× on throughput, and production teams will still walk away if storing 100 million
keys costs 30% more RAM. Worse, memory problems rarely announce themselves in a 5-second
microbenchmark — they ambush you at 3 AM as a slow RSS climb, a sudden stop-the-world rehash spike,
or a "flaky" CI test that turns out to be a 3.5 MiB leak hiding in plain sight.

Memory layout is also a **speed** problem, not just a capacity problem. On modern hardware, reading
a byte from L1 cache takes roughly 1 nanosecond, whereas a cache miss to main RAM takes 50–100
nanoseconds. Every time a hash table chases a pointer across heap allocations, the CPU stalls
waiting for another 64-byte cache line from DRAM. Pack your metadata tightly and keep your lookup
path contiguous, and you win on *both* RAM footprint and throughput at the same time.

In [Part 1](01-thread-per-core-and-io-uring.md), we saw how each Rudis core owns a private
`Rc<RefCell<LocalDb>>` with zero locking on the hot path. In this second part, we open up
`src/table.rs` and `src/compact.rs` down to the bit level:
- Why classic chained hash tables hurt both CPU caches and RAM headroom, and how **extendible
  hashing** eliminates global rehashes.
- How Rudis's **`RudisFlatTable`** differs from Dragonfly's `DashTable`, and how a single `GET`
  probes 16 control bytes at once with SIMD.
- How `CompactKey` and `CompactStr` pack keys, 40-bit millisecond TTLs, and SWAR-compressed ASCII
  into a compile-time-enforced **40-byte `RudisEntry`**.
- Why Rudis uses **15.2% less RAM than Valkey 9.2 on 1 KiB values** (a story about jemalloc size
  classes) and trails by ~5 bytes at 32 B.
- Two real production-testing war stories: a 30% CI flake that exposed a 3.5 MiB/entry slowlog
  leak, and a Rust `Vec` doubling trap that burned over 150 MiB during bulk loads.

---

## Why Rudis Chose `RudisFlatTable`: Valkey `dict` vs. Dragonfly `DashTable` vs. Rudis

When designing the per-shard hash table, we had three real options: port Redis / Valkey's classic
chained `dict`, clone Dragonfly's displacement-based `DashTable`, or build a hybrid tailored to
Rust's ownership model and fork-less snapshots. Putting all three side by side makes it clear why
we built **`RudisFlatTable`** (`src/table.rs:2604`):

| Design Axis | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **Growth / Resize** | Global power-of-two doubling (`ht[0]` → `ht[1]` incremental rehash) | Extendible hashing: split one fixed segment (~48 KiB) | Extendible hashing: split one 1,024-slot `RawSegment` (~48 KiB) + buddy merge |
| **Collision / Probing** | Heap-allocated linked-list chains (`dictEntry*` pointer chasing) | 2-choice 14-slot buckets + cuckoo-like **displacement** + 4 stash buckets | **16-byte SwissTable SIMD** linear group probing + 4 stash slots (no displacement) |
| **Entry Storage** | Separate heap `dictEntry` + `robj` + `sds` allocations | Stored **inline** inside bucket slots | **Decoupled**: 3 B probe metadata (`ctrl` + `slot_idx`) + dense `entries` arena |
| **Empty-Slot Cost** | 8 B bucket pointer + allocator fragmentation | Full bucket slot width (~16–24 B) | **Only 3 bytes** (`1 B ctrl + 2 B slot_idx`) |
| **Snapshot Walk** | Pointer chasing + OS `fork()` | Sparse bucket scan across segments | **Contiguous `Vec<RudisEntry>` scan** (skips zero empty hash slots!) |

### Why Not Valkey's `dict`?

Classic Redis and Valkey store every database in a power-of-two **chained hash table**: an array of
bucket pointers where each colliding bucket is a singly linked list of heap-allocated `dictEntry`
nodes. That design is simple and battle-tested, but it pays two steep taxes on modern hardware:

1. **Pointer chasing kills L1/L2 cache:** A single `GET` dereferences the bucket array → `dictEntry`
   → `sds` key string → `robj` value wrapper → `sds` value payload. Each hop can land on a
   different cache line, turning one lookup into a chain of dependent RAM stalls.
2. **Global table doubling spikes memory:** When a 50-million-key table fills up, Redis allocates a
   second bucket array twice the size (`ht[1]`) and incrementally rehashes from `ht[0]` to `ht[1]`
   across millions of subsequent commands. Both tables remain alive in RAM throughout the resize.

### First Principles: What Is Extendible Hashing?

Both Dragonfly and Rudis avoid global rehashes by using **extendible hashing**. Instead of one
giant flat bucket array, the hash table is split into two levels:

- A small top-level **`directory`** array of length $2^{\text{global\_depth}}$, indexed by the
  **top `global_depth` bits** of the 64-bit key hash.
- A collection of fixed-ceiling leaf tables — in Rudis, **`RawSegment`**s (~48 KiB each, fitting
  comfortably inside L1/L2 cache).

Multiple adjacent directory slots can point to the *same* `RawSegment` until that segment fills up.
When a segment reaches its load limit, Rudis allocates **one** new sibling `RawSegment`, increments
both segments' `local_depth` by 1, redistributes only those ~896 keys using their next hash bit,
and rewires the directory pointers:

```text
Before split (global_depth = 2):           After Segment A splits (local_depth 1 → 2):

directory (4 slots)                        directory (4 slots)
┌────┐                                     ┌────┐
│ 00 ├──────┐                              │ 00 ├─────► RawSegment A0 (local_depth=2)
├────┤      ▼                              ├────┤
│ 01 ├───► RawSegment A (local_depth=1)    │ 01 ├─────► RawSegment A1 (local_depth=2)
├────┤                                     ├────┤
│ 10 ├──────┐                              │ 10 ├──────┐
├────┤      ▼                              ├────┤      ▼
│ 11 ├───► RawSegment B (local_depth=1)    │ 11 ├───► RawSegment B  (untouched!)
└────┘                                     └────┘
```

If a segment splits when `local_depth == global_depth`, the `directory` pointer array doubles (a
tiny array of `Rc` pointers, not the keys themselves). The other 10,000 segments in the shard are
never touched. Every split finishes in a few microseconds with zero global pause.

### How `RudisFlatTable` Differs from Dragonfly's `DashTable` — and Why

While Dragonfly and Rudis share extendible hashing at the top level, they diverge sharply **inside
each segment**.

Dragonfly's `DashTable` stores keys and values *directly inside* fixed-size 14-slot buckets and
uses 2-choice probing plus **displacement** (similar to cuckoo hashing: when a bucket is full, it
evicts an existing key to its alternate bucket to make room). That pushes bucket load factors up to
~85–90%, giving Dragonfly very tight memory on tiny values — at the cost of more complex
displacement mutations and sparser bucket scanning during snapshots.

Rudis instead **decouples probing from storage** inside every `RawSegment` (`SEG_CAP = 1024`,
`STASH_CAP = 4`). That single architectural choice gives us four compounding benefits:

1. **Zero displacement complexity and predictable insert latency:** Probing uses 16-byte
   **SwissTable SIMD** linear group scanning (`ctrl: [u8; 1024 + 16]`) with 4 overflow stash slots.
   An insert never evicts or shuffles existing keys between buckets, which keeps worst-case insert
   latency rock-solid and makes userspace copy-on-write snapshot cursors dramatically simpler.
2. **Empty hash slots cost only 3 bytes instead of 42 bytes:** In an inline open-addressed table,
   leaving 30% of hash slots empty wastes 30% of full 42-byte key-value slots. Because Rudis stores
   the 40-byte `RudisEntry` and 2-byte `last_access` in a **dense `entries` arena** (recycling
   freed slots in O(1) via a `holes: Vec<u64>` bitset), we can run the hash layer at a comfortable
   **65–70% load factor** — where linear SIMD probing averages **~1.05 groups per lookup** (almost
   always a single 16-byte L1 cache read!) — while the 40-byte `entries` arena stays **~95% dense**
   without needing displacement.
3. **Cache-hot SIMD probing:** Checking 16 candidate slots reads 16 contiguous `u8` fingerprint
   bytes in one cache line and never touches a single 40-byte `RudisEntry` until a 7-bit H2 tag
   actually matches.
4. **Contiguous iteration for fork-less snapshots (`BGSAVE` / `FULLRESYNC` / `ASM`):** Walking live
   keys for a snapshot or `SCAN` iterates the dense `entries` vector linearly rather than chasing
   linked-list pointers (Valkey) or stepping over empty bucket slots. And after mass deletes, when
   two buddy segments drop to `<= MERGE_MAX_ITEMS` (`256` combined entries — far below the 7/8
   split point so they never ping-pong), `shrink_step` automatically merges them back into one
   segment.

**The honest trade-off vs. Dragonfly:** Dragonfly's inline DashTable + LZF compression still edges
out Rudis on tiny 32 B keys (**87 B/key vs. Rudis's 94.1 B/key** on incompressible random bytes),
whereas Rudis's decoupled arena gives faster pipelined `GET`/`MGET` (+47% / +141% on 16 cores) and
simpler fork-less snapshot iteration. For compressible payloads `>= 256 B` (JSON, HTML, logs), Rudis
now also includes **adaptive LZF compression** (`CompactStr::HeapCompressed`, controlled via
`CONFIG SET string-compression yes` and auto-activated by `AUTOTUNE` at `>=80%` memory pressure)
that compresses only when the compressed payload drops to a strictly smaller jemalloc size class —
keeping incompressible binary payloads and short strings at zero CPU overhead.

---

## End-to-End Numerical Walkthrough: Tracing `GET "user:42"` Bit by Bit

If you open `src/table.rs` for the first time, **`RawSegment`** is the single most important struct
to understand. Each `RawSegment` is a self-contained mini hash table holding up to ~896 live keys
(backed by `1,024` SwissTable probe slots plus 4 stash slots), organized as five parallel compact
arrays separating hot probing metadata from the key-value payload:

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

*(Note the `+ 16` mirror tail on `ctrl`: duplicating `ctrl[0..16]` at `ctrl[1024..1040]` lets a
16-byte SIMD load at any starting offset `0..1023` read 16 contiguous bytes with zero wrap-around
branches.)*

Let's walk a real **`GET "user:42"`** all the way from its 64-bit hash to the returned value using
concrete numbers (matching `src/table.rs:2295-2340` and `src/table.rs:2777-2895` line for line):

Suppose our shard currently has `global_depth = 3` (`directory` has $2^3 = 8$ slots, `dir_mask = 0b111 = 7`),
and after `mix_hash(hash("user:42"))` we get the 64-bit mixed hash:

```text
h = 0x5A00_0000_0000_1694

Bit slicing of h (64 bits, MSB -> LSB):
┌─────────────────────────┬──────────────────────────────┬─────────────────────────┐
│  bits 63..57 (7 bits)   │  bits 12..10 (global_depth)  │   bits 9..0 (10 bits)   │
│  (h >> 57) & 0x7F       │  (h >> 10) & dir_mask (7)    │   h & 1023 (SEG_CAP-1)  │
│  = 0x2D (45)            │  = 5                         │   = 660                 │
└────────────┬────────────┴──────────────┬───────────────┴────────────┬────────────┘
             │                           │                            │
             ▼                           ▼                            ▼
    1-byte H2 fingerprint         directory[5] -> seg_id=3     starting ctrl offset
    tag = 0x2D                    -> &self.segments[3]         idx = 660
```

Now follow every CPU step from start to finish:

1. **Locate the owning `RawSegment` (1 array load, `src/table.rs:2890`):**
   - `dir_idx = (h >> 10) & 7 = 5`.
   - Read `seg_id = self.directory[5]` → say `seg_id = 3`.
   - Take `&self.segments[3]`. All other segments in the shard are untouched.

2. **Compute the 1-byte fingerprint and starting 16-slot window (`src/table.rs:2299`):**
   - `tag = (h >> 57) as u8 & 0x7F = 0x2D` (high bit is always `0`, distinguishing live tags `0x00..=0x7F` from `EMPTY = 0xFF` and `DELETED = 0x80`).
   - `idx = (h as usize) & 1023 = 660`.
   - Issue a hardware prefetch for `seg.slot_idx[660]` while we probe `ctrl`.

3. **16-way SIMD probe in 2 instructions (`probe_group_match_or_empty`, `src/table.rs:1784`):**
   - Load 16 contiguous control bytes `seg.ctrl[660..676]` into one 128-bit XMM register (a single L1 cache line read). Suppose those 16 bytes are:
     ```text
     offset:   0    1    2    3    4    5    6    7    8    9   10   11   12   13   14   15
     slot:   660  661  662  663  664  665  666  667  668  669  670  671  672  673  674  675
     ctrl: [0x11,0x7A,0x80,0x2D,0x05,0xFF,0xFF,0x19,0x2D,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF]
                           ^^^^                     ^^^^
                       tag match!               tag match! (e.g. 1/128 false positive)
     ```
   - LLVM lowers our loop to `pcmpeqb` (compare all 16 bytes against `[0x2D; 16]` in 1 cycle) + `pmovmskb` (pack the 16 results into a 16-bit integer):
     - `match_mask = 0b0000_0001_0000_1000` (bits **3** and **8** are set!)
     - `empty_mask = 0b1111_1110_0110_0000` (bits **5, 6, 9..15** are `0xFF` = `EMPTY`)
   - Notice that **14 out of 16 slots are eliminated immediately** without ever touching `slot_idx` or `entries`!

4. **Turn each set bit into the exact slot and dense arena entry (`src/table.rs:2307`):**
   - First candidate: `offset = match_mask.trailing_zeros() = 3`.
   - Exact slot inside the segment: `slot = (idx + offset) & 1023 = (660 + 3) & 1023 = 663`.
   - Read the 2-byte arena pointer: `arena_i = seg.slot_idx[663] as usize` → say `412`.
   - Compare `seg.entries[412].key` against `"user:42"`:
     - **If it matches (the common case)**: stamp `seg.last_access[412] = lru_now()` and return `&seg.entries[412].value`! Done!
     - **If it was a 1/128 tag collision**: clear bit 3 (`bits &= bits - 1`), next `trailing_zeros()` gives `offset = 8` → `slot = 668` → `seg.slot_idx[668]` → check that entry.

5. **Early stop on `EMPTY` vs. next group probe (`src/table.rs:2318-2338`):**
   - If none of the bits in `match_mask` matched `"user:42"`, check `empty_mask != 0`.
   - Here `empty_mask != 0` (slot 665 is `EMPTY`): an insert of `"user:42"` would have stopped at slot 665, so `"user:42"` **cannot exist** anywhere further → immediately return `None`!
   - Only if `empty_mask == 0` (all 16 slots were occupied or tombstones) do we advance `step += 16; idx = (idx + step) & 1023` and probe the next 16-byte group (plus the 4 overflow `stash_ctrl` slots after 2 groups). At 65–70% load, **~95% of lookups finish in the very first 16-byte group**.

---

## Bit-Level Packing: Fitting Every Entry into 40 Bytes

Once a lookup lands on `entries[i]`, every byte inside `RudisEntry` matters — at 10 million keys,
even 8 bytes of accidental struct padding costs 80 MB of RAM. Rudis guards its core structs with
compile-time size assertions (`src/table.rs:1426, 1661`, `src/compact.rs:84, 496`). If a future
refactor accidentally adds even one padding byte, the crate refuses to compile:

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche optimization
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

Notice that second line: `Option<CompactKey>` is still **24 bytes**, not 32 bytes. That is Rust's
**niche optimization** at work: because `CompactKey`'s internal enum discriminant does not use all
256 possible byte values, the Rust compiler encodes `Option::None` using one of the unused tag
values for free.

### `CompactKey` (24 bytes): Inline Keys *and* Inline 40-Bit TTLs

In Redis and Valkey, setting a TTL (`EX` / `PX`) on a key inserts a second entry into a completely
separate `expires` hash table — paying another bucket pointer, another key pointer, and an 8-byte
timestamp, plus a second hash lookup whenever the key is read or deleted.

Rudis eliminates the `expires` table entirely by embedding the expiration deadline directly inside
the 24-byte `CompactKey`:

- **Keys ≤23 bytes without a TTL** live inline in `Inline23([u8; 23])` plus a 1-byte enum tag:
  **zero heap allocations, zero TTL overhead**.
- **Keys ≤18 bytes *with* a TTL** use `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`. The 5-byte
  tail stores a **40-bit millisecond deadline** (`pack_ttl_ms`, covering ~34.8 years at Redis's
  exact 1 ms expiry precision). A realistic session key like `"session:9f82a1"` with `EX 3600`
  still takes **zero heap allocations** and zero extra hash-table entries.
- **Longer keys** fall back to `Heap(Box<[u8]>)` or `HeapTtl(Box<[u8]>)`. In `HeapTtl`, the 8-byte
  nanosecond deadline is prefixed onto the front of the *same* heap allocation as the key bytes, so
  a single cache miss fetches both the key and its expiry together.

### `CompactStr` (16 bytes): Inline + SWAR 5/6/7-Bit Packing + Lazy `Bytes`

The 16-byte `RudisValue` wraps `CompactStr` (alongside tagged handles for hashes, lists, sets,
sorted sets, streams, and NVMe `TieredPointer`s). To squeeze maximum density out of string values
without hurting CPU speed, `CompactStr` uses four length tiers — including **SWAR (SIMD Within A
Register)** bit packing, a technique that packs or unpacks 8 bytes at once inside a single 64-bit
integer register using branchless bit shifts and masks:

1. **Raw inline (≤15 bytes):** `Inline15([u8; 15])` stores arbitrary binary bytes directly inside
   the 16-byte value with zero heap allocation.
2. **Inline 6-bit and 5-bit ASCII packing (16–24 bytes):** Real-world short strings (UUID
   fragments, JSON tokens, decimal numbers, short identifiers) rarely use all 256 byte values.
   `CompactStr` packs restricted ASCII alphabets at 5 or 6 bits per character (`Packed6A/B`,
   `Packed5A/B`), fitting up to **24 bytes** directly inside the 16-byte stack handle with zero
   heap allocation.
3. **SWAR 7-bit heap packing (`HeapPacked`):** Standard ASCII bytes always have their top bit set
   to `0` — meaning 1 out of every 8 bits is wasted. For longer ASCII strings (`25..SHARE_MIN`),
   `pack7_u64` squeezes 8 ASCII bytes into 7 bytes using three branchless shifts and masks.
   Crucially, `heap_pack_pays` checks `alloc_class(packed_len(n)) < alloc_class(n)` *before*
   packing. Why? Memory allocators like **jemalloc** round every allocation up to fixed **size
   classes** (bins such as 32 B, 48 B, 64 B, etc.). Packing a 40-byte string down to 35 bytes saves
   zero RAM because *both* 40 B and 35 B land in jemalloc's 48-byte bin — so Rudis skips packing
   and avoids the unpack CPU cost. Packing a 36-byte string down to 32 bytes, however, drops the
   allocation from the 48 B bin to the 32 B bin, saving a real 16 bytes per key!
4. **Lazy `Shared(Box<Bytes>)`:** Values `>= SHARE_MIN` are reference-counted so `GET` and
   replication never copy megabyte payloads.
5. **Adaptive LZF compression (`HeapCompressed`):** When enabled (`CONFIG SET string-compression yes`,
   or auto-activated by `AUTOTUNE` when memory pressure reaches `>=80%`), values `>= 256 B` are
   compressed in-place with standard LZF *only* if `4 + compressed_len` saves `>=20%` **and** drops
   to a strictly smaller jemalloc size class. Incompressible random binary payloads abort early and
   stay raw `Heap` with zero bloat, while compressible JSON/HTML/logs shrink by **40%–95%** in RAM —
   all while keeping `CompactStr` locked at **16 bytes**.

### One 2-Byte Clock for Both LRU and LFU (`src/table.rs:1821-1860`)

When memory reaches `maxmemory`, Redis-compatible servers evict keys using either **LRU** (Least
Recently Used, tracking *when* a key was last touched) or **LFU** (Least Frequently Used, tracking
*how often* a key is accessed with logarithmic decay). Valkey pays 24 bits (3 bytes) per object for
its eviction clock.

Rudis pays only **2 bytes** (`u16`) per live entry in `last_access`, and reuses those exact same
16 bits for both policies:
- Under **LRU** policies, `last_access[i]` stores a coarse 16-bit second counter
  (`lru_now().wrapping_sub(last)`, exact up to ~18.2 hours).
- When a `*-lfu` policy is active (`LFU_ACTIVE = true`), those same 2 bytes switch to Redis's split
  layout: the high byte stores the last decrement minute (`mod 256`), and the low byte holds the
  logarithmic access counter (initialized to `LFU_INIT_VAL = 5` and decayed identically to Redis's
  `LFUDecrAndReturn`).

Switching eviction policies adds **zero bytes** per key.

---

## Memory Benchmarks: Why Rudis Beats Valkey by 15% at 1 KiB (and Trails by 5 B at 32 B)

Memory benchmarks are notoriously easy to game. For example, Redis's `DEBUG POPULATE` fills every
value with a single repeated byte, which lets Dragonfly's LZF compression shrink 1 KiB values down
to a few bytes and completely distort the table.

We measure memory honestly with `scripts/benchmark_memory.py` on 8 threads using **random,
incompressible binary bytes**:

| Dataset | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **10,000,000 keys × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **1,000,000 keys × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

Those two rows tell a revealing story about allocator size classes.

### Why Rudis Beats Valkey by 204 Bytes per Key (−15.2%) at 1 KiB

At **1 KiB**, Rudis uses **1,142 B/key** compared to Valkey 9.2's **1,346 B/key** — saving **204
bytes on every single key (−15.2%)** and landing within 2.3% of Dragonfly.

The explanation is pure jemalloc bin arithmetic:

```text
Valkey 9.2 (1,024 B value):
  [sds header (5–9 B)] + [1,024 B payload] + ['\0' (1 B)] = ~1,034 B
  └── Crosses jemalloc's 1,024 B boundary!
      jemalloc rounds up to 1,280 B bin ──► 246 B wasted per key! (+ robj)

Rudis (1,024 B value):
  Box<[u8]> = exact 1,024 B (no prefix header, no null terminator)
  └── Lands cleanly inside jemalloc's 1,024 B bin ──► 0 B bin waste!
```

Because Valkey wraps every string in an `sds` header (5–9 bytes) plus a trailing C null terminator
(plus a separate `robj` struct), a 1,024-byte value balloons to `~1,034 B` — pushing it just over
jemalloc's 1,024-byte threshold into the **1,280-byte size class** and wasting 246 bytes on every
key. Rudis stores the payload as an exact `Box<[u8]>` with no prefix header and no null byte, so it
fits flush inside jemalloc's 1,024-byte bin.

### The Exact Byte Budget at 32 B

At **32 B random binary values**, Rudis's `94.1 B/key` RSS (`85.3 B/key` `used_memory`) breaks down
transparently:
- `40 B` — `RudisEntry` (`24 B` `CompactKey` + `16 B` `RudisValue`)
- `2 B` — `last_access` LRU/LFU clock
- `~4.5 B` — `ctrl` + `slot_idx` amortized at ~65–70% hash load
- `~2.5 B` — `entries` arena slack
- `32 B` — heap `Box<[u8]>` landing cleanly in jemalloc's 32 B bin
- `~13 B` — directory, segment headers, and jemalloc page metadata

That is ~5 bytes more per key than Valkey, while populating all 10 million keys in **3.7–4.9
seconds vs. Valkey's 14.3 seconds**.

---

## Two War Stories from Production Testing

No memory architecture survives first contact with real workloads unscathed. Two of our most
instructive fixes came from refusing to shrug off "slightly weird" memory numbers.

### Story 1: The 30% `unit/lazyfree` CI Flake That Was Really a 3.5 MiB/Entry Leak

Redis's official `unit/lazyfree` TCL test verifies that asynchronous deletion (`UNLINK`) genuinely
returns memory to the operating system. The test builds a 100,000-element set using a single
massive `SADD` command, calls `UNLINK` on the key, and asserts that the server's process RSS drops
substantially.

For weeks, `unit/lazyfree` failed roughly 30% of the time in CI. It would have been easy to blame
jemalloc background decay timing and bump the test's sleep interval. Instead, we dumped allocator
statistics right after `UNLINK` — and saw something bizarre. The 100,000-element set *had* been
completely freed, yet **3.5 MiB remained permanently pinned inside the server**.

Tracing the allocation site led straight to `src/slowlog.rs`. Because the 100,000-argument `SADD`
took long enough to exceed the slowlog threshold, our slowlog recorder logged it. Inside the
recorder, we cloned all 100,000 arguments into a `Vec<Bytes>` and then trimmed it to Redis's
31-argument display cap with `argv.truncate(31)` — **without calling `shrink_to_fit()`**. In Rust,
`Vec::truncate` drops the tail elements and lowers `len`, but leaves `capacity` untouched. Every
slow command with a huge argument list trapped a 3.5 MiB empty backing array inside the slowlog ring
buffer until 128 newer slow commands evicted it!

The fix took three targeted changes:
1. Truncate `argv` *before* cloning (`2819ba4`) so the slowlog never allocates more than 31 slots.
2. Explicitly flush jemalloc's thread-local cache (`thread.tcache.flush`) after lazyfree `UNLINK`
   and `FLUSH` (`df147da`) so freed pages don't linger in thread caches.
3. Tune jemalloc's page decay (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`) so unused pages
   return promptly to the OS.

`unit/lazyfree` went from 30% flaky to **100% green**, and the jemalloc decay tuning cut
10M-key steady-state RSS by ~10% as a bonus.

### Story 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After `RawSegment` Splits (`5326374`)

Because `RudisFlatTable` distributes 10 million keys across roughly **15,000 independent
`RawSegment`s**, any per-segment over-allocation gets multiplied 15,000×. During bulk-load
profiling, we noticed peak RSS surging far above steady-state `used_memory`, even though our
per-entry byte math looked airtight.

Auditing `RawSegment::insert_at` exposed an expensive interaction with Rust's default `Vec` growth
strategy. When a `RawSegment` reached ~896 live keys and split into two ~448-key children, each
child allocated its arena tightly with `reserve_entries_exact(448)`. That sounded thrifty — until
the **very next** insert arrived at that child. On `self.entries.push(entry)`, `Vec` saw
`len == capacity == 448` and immediately applied its standard **2× doubling policy**, jumping
straight from `448 → 896`!

In a single push, every freshly split segment allocated **448 empty 40-byte slots (~18 KiB wasted
per segment)**. Multiplied across thousands of segments during a 10M-key load, that single doubling
step burned **over 150 MiB** of unused RAM.

We replaced `Vec`'s 2× doubling with bounded **64-entry `reserve_exact` step growth** (~2.5 KiB per
step, capped at `SEG_CAP + STASH_CAP`) for both `entries` and `last_access`, and tightened
`trim_step`'s idle compaction threshold from 12.5% to 6.25%. Bulk-load doubling spikes vanished
completely, settled 10M × 32 B RSS dropped to **94.1 B/key** (`used_memory` **85.3 B/key**), and
the 10M-key fill time stayed at **4.9 s** with zero throughput regression.

---

## Takeaways

Winning on memory is a game of respecting CPU cache lines, allocator size classes, and refusing to
trust "flaky" memory tests. Extendible hashing eliminates stop-the-world rehashes, decoupling
3-byte SIMD probe metadata from a dense 40-byte `entries` arena gives fast lookups without
displacement complexity, embedding 40-bit TTLs in `CompactKey` eliminates the `expires` dictionary,
and exact `Box<[u8]>` sizing beats Valkey by 15.2% on 1 KiB payloads.

In [Part 3](03-forkless-persistence-and-3x-full-sync.md), we move from RAM to the wire and disk:
how Rudis produces point-in-time RDB snapshots with zero `fork()` calls, how we sped up full sync
by **3.14×** (to 594 MB/s), and why a naive in-memory `Vec<u8>` diskless buffer lost to disk by
35% until we replaced it with Linux `memfd_create`.
