> **Language:** **English** | [中文](zh-CN/02-storage-engine-and-memory.md)

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte

*Part 2 of [How Rudis Works Internally](README.md).*

---

## 1. Background: Why Bytes-Per-Key Is Both Your Cloud Bill and Your Latency

In an in-memory database, **bytes per key is literally your cloud bill**. You can beat every
competitor by 2x on throughput, and production teams will still walk away if storing 100M keys
costs 30% more RAM. Worse, memory problems rarely appear in a 5 s microbenchmark — they ambush you
at 3 AM as a slow **RSS** (Resident Set Size — actual physical RAM held by the process) climb, a
stop-the-world **rehash** (resizing a hash table and moving existing keys) spike, or a "flaky" CI
test hiding a 3.5 MiB leak in plain sight.

Memory layout is also a **speed** problem. Reading from L1 cache takes ~1 ns, whereas a miss to
main DRAM takes 50–100 ns. Every pointer chase across heap allocations stalls the CPU waiting for
another 64-byte cache line. Pack metadata tightly and keep lookups contiguous, and you win on both
RAM footprint and throughput simultaneously.

When designing Rudis's per-shard hash table (`src/table.rs:2604`), we weighed three options:
porting Redis/Valkey's chained `dict`, cloning Dragonfly's **`DashTable`** (a segment-based hash
table that resolves collisions by displacing entries inside fixed buckets), or building a decoupled
hybrid (**`RudisFlatTable`**, Rudis's own flat per-shard hash table) tailored to Rust ownership and
fork-less snapshots:

| Design Axis | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **Growth / Resize** | Global 2x doubling (`ht[0]` → `ht[1]` incremental rehash) | Extendible hashing: split one fixed segment (~48 KiB) | Extendible hashing: split one 1,024-slot leaf segment (~48 KiB) + buddy merge |
| **Collision / Probing** | Heap-allocated linked-list chains (`dictEntry*` pointer chasing) | 2-choice 14-slot buckets + cuckoo-like **displacement** + 4 stash buckets | **16-byte SwissTable SIMD** linear group probing + 4 stash slots (no displacement) |
| **Entry Storage** | Separate heap `dictEntry` + `robj` + `sds` allocations | Stored **inline** inside bucket slots | **Decoupled**: 3 B probe metadata + dense `entries` arena |
| **Empty-Slot Cost** | 8 B bucket pointer + allocator fragmentation | Full bucket slot width (~16–24 B) | **Only 3 B** (1 B fingerprint + 2 B index) |
| **Snapshot Walk** | Pointer chasing + OS `fork()` | Sparse bucket scan across segments | **Contiguous entry-array scan** (skips zero empty hash slots) |

Classic chained hash tables pay two steep hardware taxes: pointer chasing across `bucket ->
dictEntry -> sds -> robj -> sds` (Redis's linked-list node, string header, and object wrapper)
destroys L1/L2 cache locality, and global table doubling keeps both `ht[0]` and `ht[1]` alive in
RAM during resizes.

---

## 2. Architecture & Data Structures: `RudisFlatTable` and the 40-Byte `RudisEntry`

### 2.1 Extendible Hashing Without Global Rehashes

Like Dragonfly, Rudis eliminates global rehashes via **extendible hashing** — a two-level index:
- A small top-level **`directory`** array of length $2^{\text{global\_depth}}$, indexed by hash bits.
- Fixed-ceiling leaf tables (**`RawSegment`**, ~48 KiB each, fitting cleanly inside L1/L2 cache).

Multiple adjacent directory entries share a `RawSegment` until it fills up (~896 live keys). When
it splits, Rudis allocates **one** sibling `RawSegment`, increments both `local_depth`s by 1,
redistributes only those ~896 keys, and rewires the directory pointers:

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

Only when `local_depth == global_depth` does `directory` double (a tiny pointer array, not the keys
themselves). Every split completes in microseconds with zero global pause.

### 2.2 Decoupled `RawSegment` + Bit-by-Bit `GET "user:42"` Walkthrough

Where Dragonfly stores entries *inline* inside 14-slot buckets using cuckoo-like displacement,
Rudis **decouples probing metadata from storage** inside each **`RawSegment`** (a fixed-capacity
leaf hash table with 1,024 main slots and 4 overflow stash slots):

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

*(Duplicating `ctrl[0..16]` at `ctrl[1024..1040]` lets a 16-byte **SIMD** — Single Instruction,
Multiple Data — load at any offset `0..1023` read 16 contiguous bytes with zero wrap-around
branches.)*

Decoupling delivers four compounding wins:
1. **Zero displacement complexity:** Inserts never evict or shuffle existing keys, keeping
   worst-case insert latency predictable and fork-less copy-on-write (CoW) snapshot cursors simple.
2. **Empty hash slots cost only 3 B instead of 42 B:** The hash layer runs at a comfortable
   **65–70% load factor** (~1.05 SIMD groups per lookup) while the 40-byte `entries` **arena** (a
   dense contiguous array storing live key-value records) stays **~95% dense**, recycling freed
   slots in O(1) via the `holes` bitset (a compact bitmap of deleted positions).
3. **Cache-hot SIMD probing:** Checking 16 candidate slots reads 16 contiguous 1-byte fingerprint
   tags (`ctrl`) in one L1 cache line and never touches a 40-byte **`RudisEntry`** (Rudis's
   key-value record) until a 7-bit H2 fingerprint matches.
4. **Contiguous snapshot iteration:** `BGSAVE`, `FULLRESYNC`, and `SCAN` walk the dense `entries`
   vector linearly without chasing pointers or stepping over empty buckets.

Tracing a concrete **`GET "user:42"`** (`src/table.rs:2295-2340`, `2777-2895`) with
`global_depth = 3` (`dir_mask = 7`) and mixed hash `h = 0x5A00_0000_0000_1694`:

```text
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

1. **Locate segment:** `self.directory[5]` -> `&self.segments[3]`.
2. **16-way SIMD probe (`pcmpeqb` + `pmovmskb`):** Load `seg.ctrl[660..676]` into one 128-bit x86
   vector register (XMM) and compare all 16 bytes against `0x2D` in 2 CPU instructions:
   ```text
   offset:   0    1    2    3    4    5    6    7    8    9   10   11   12   13   14   15
   slot:   660  661  662  663  664  665  666  667  668  669  670  671  672  673  674  675
   ctrl: [0x11,0x7A,0x80,0x2D,0x05,0xFF,0xFF,0x19,0x2D,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF]
                         ^^^^                     ^^^^
                     tag match!               tag match! (1/128 false positive)
   ```
   `match_mask` has bits 3 and 8 set; **14 of 16 slots are eliminated immediately** without reading
   `slot_idx` or `entries`.
3. **Verify arena entry:** `trailing_zeros()` -> `offset = 3` -> `slot = 663` ->
   `arena_i = seg.slot_idx[663] = 412`. Compare `seg.entries[412].key == "user:42"`; on hit, stamp
   `seg.last_access[412] = lru_now()` and return `&seg.entries[412].value`.
4. **Early stop:** If no candidate matches and `empty_mask != 0` (slot 665 is `0xFF`), return
   `None` immediately. At 65–70% load, **~95% of lookups finish in the first 16-byte group**.

### 2.3 Compile-Time-Enforced 40-Byte `RudisEntry`

At 10M keys, 8 bytes of accidental struct padding costs 80 MB of RAM. Rudis enforces exact sizes at
compile time (`src/table.rs:1426, 1661`, `src/compact.rs:84, 496`):

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche optimization
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

*(Rust's **niche optimization** reuses an unused bit pattern inside `CompactKey` to represent
`Option::None` at zero extra bytes.)*

- **`CompactKey` (24 B) — Rudis's Inline-TTL Key Representation:** Redis/Valkey maintain a separate
  `expires` hash table for TTL keys. Rudis embeds expiry directly inside `CompactKey`:
  - Keys `<= 23 B` without TTL live inline in `Inline23([u8; 23])` (0 heap allocs).
  - Keys `<= 18 B` *with* TTL use `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }` — a **40-bit
    millisecond deadline** (~34.8 years at 1 ms precision) with zero heap allocations.
  - Longer keys fall back to `Heap` / `HeapTtl` (prefixing an 8-byte deadline onto the same heap
    allocation so one cache miss fetches both key and TTL).
- **`CompactStr` (16 B) — Rudis's Bit-Packed String Value Representation:** Fits arbitrary binary
  `<= 15 B` inline, packs restricted ASCII/hex alphabets inline up to 30 B (covered in detail in
  [Part 3](03-collection-data-structures-and-memory-packing.md)), applies **SWAR** (SIMD Within A
  Register — packing multiple bit-fields inside a standard 64-bit integer) 7-bit heap packing when
  it crosses a jemalloc size class, promotes `>= 256 B` values lazily to `Shared(Box<Bytes>)` for
  zero-copy `GET`/replication, and supports optional **Adaptive LZF** (fast lossless compression,
  auto-enabled by `AUTOTUNE` at `>= 80%` memory pressure) for 40%–95% savings on compressible
  JSON/HTML/logs.
- **2-Byte Dual LRU/LFU Clock (`src/table.rs:1821-1860`):** `last_access: Vec<u16>` spends 2 B per
  entry (vs. Valkey's 3 B) to track eviction metadata, reusing those 16 bits for either a 16-bit
  **LRU** (Least Recently Used) second counter (~18.2 h wrap) or Redis's split 8-bit minute + 8-bit
  logarithmic **LFU** (Least Frequently Used) counter (`LFU_INIT_VAL = 5`).

---

## 3. Bottlenecks & Optimizations: Allocator Size Classes & Buddy Merging

### 3.1 Why Rudis Beats Valkey by 204 B/Key (−15.2%) on 1 KiB Values

**Jemalloc size classes** dominate real-world RSS: like most high-performance allocators, jemalloc
rounds every heap allocation up to fixed bucket sizes (e.g., 32 B, 48 B, 1,024 B, 1,280 B), so
exceeding a boundary by even 1 byte wastes the entire unused tail. At **1 KiB** random binary
values, Rudis uses **1,142 B/key** vs. Valkey 9.2's **1,346 B/key** (−15.2%):

```text
Valkey 9.2 (1,024 B value):
  [sds header (5–9 B)] + [1,024 B payload] + ['\0' (1 B)] = ~1,034 B
  └── Crosses jemalloc's 1,024 B boundary!
      jemalloc rounds up to 1,280 B bin ──► 246 B wasted per key! (+ robj)

Rudis (1,024 B value):
  Box<[u8]> = exact 1,024 B (no prefix header, no null terminator)
  └── Lands cleanly inside jemalloc's 1,024 B bin ──► 0 B bin waste!
```

We apply the exact same jemalloc-bin discipline inside `CompactStr::heap_pack_pays` (the helper
that decides whether bit-packing a heap string is worthwhile): packing a 40 B string down to 35 B
saves zero RAM because *both* land in jemalloc's 48 B bin, so Rudis skips packing and avoids unpack
CPU. Packing a 36 B string to 32 B drops from the 48 B bin to the 32 B bin, saving a real 16 B per
key.

### 3.2 Automatic Buddy Merging & Idle Compaction

After mass deletions, when two adjacent buddy segments drop to `<= 256` combined entries (far below
the ~896 split threshold to prevent ping-ponging), Rudis's background shrink pass (`shrink_step`)
automatically merges them back into one segment and frees the unused `RawSegment` metadata.

---

## 4. Deep Engineering Lessons

### Lesson 1: The 30% `unit/lazyfree` CI Flake That Exposed a 3.5 MiB/Entry `slowlog` Leak

Redis's `unit/lazyfree` TCL test builds a 100K-element set via one giant `SADD`, calls `UNLINK`
(asynchronous background deletion), and asserts that RSS drops substantially. For weeks, it flaked
~30% of the time in CI. Rather than blaming jemalloc decay timing and lengthening the sleep, we
dumped allocator stats right after `UNLINK`: the 100K-element set *was* completely freed, yet
**3.5 MiB stayed permanently pinned**.

Tracing the allocation site led directly to `src/slowlog.rs` (Redis's ring buffer that records
commands exceeding a latency threshold). Because the 100K-argument `SADD` exceeded the slowlog
threshold, the recorder cloned all 100K arguments into a `Vec<Bytes>` and then trimmed it to
Redis's 31-argument cap with `argv.truncate(31)` — **without shrinking capacity**. In Rust,
`Vec::truncate` lowers `len` while leaving `capacity` untouched, trapping a 3.5 MiB empty backing
array in the slowlog ring until 128 newer slow commands evicted it.

Three targeted fixes solved it permanently:
1. Truncate `argv` *before* cloning (`2819ba4`) so slowlog never allocates >31 slots.
2. Flush jemalloc's thread-local cache (`thread.tcache.flush`, `df147da`) after lazyfree `UNLINK`
   and `FLUSH`.
3. Tune jemalloc's page-return timers (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`) so freed
   pages return promptly to the OS — cutting 10M-key steady-state RSS by ~10% as a bonus.

### Lesson 2: Eliminating 150+ MiB of `Vec` Doubling Spikes After `RawSegment` Splits (`5326374`)

At 10M keys, `RudisFlatTable` holds ~15,000 independent `RawSegment`s — any per-segment
over-allocation multiplies 15,000x. During bulk-load profiling, peak RSS spiked far above
`used_memory`.

Auditing segment insertion (`RawSegment::insert_at`) revealed a trap in Rust's default `Vec` growth:
when a segment split from ~896 keys into two ~448-key children, each child pre-allocated exact room
for those 448 entries. On the **very next** `self.entries.push(entry)`, `Vec` saw
`len == capacity == 448` and applied its default **2x doubling**, jumping straight from
`448 → 896` — allocating **448 empty 40 B slots (~18 KiB wasted per segment)**, or **>150 MiB**
across the table!

Replacing 2x doubling with bounded **64-entry `reserve_exact` step growth** (~2.5 KiB per step,
later enhanced with jemalloc size-class snapping in
[Part 3](03-collection-data-structures-and-memory-packing.md)) and tightening idle arena compaction
(`trim_step`) from 12.5% to 6.25% slack eliminated the spike completely while keeping 10M-key fill
time at **4.9 s**.

---

## 5. Benchmarks, Honest Trade-Offs & Reproduction

Measured on 8 threads with `scripts/benchmark_memory.py` using **incompressible random binary
bytes** (avoiding `DEBUG POPULATE`'s repeated-byte placeholder values that inflate compression
benchmarks):

| Dataset | Rudis (B/key) | Valkey 9.2 (B/key) | Dragonfly v1.39 (B/key) | vs. Valkey |
|---|---:|---:|---:|---:|
| **10M × 32 B** | **94.1** | 89.0 | **87.0** | +5.7% |
| **1M × 1 KiB** | **1.14K** | 1.35K | **1.12K** | **−15.2%** |

*(Total process RSS: 10M × 32 B — Rudis 0.90 GiB, Valkey 0.85 GiB, Dragonfly 0.87 GiB; 1M × 1 KiB —
Rudis 1.09 GiB, Valkey 1.27 GiB, Dragonfly 1.10 GiB. Exact 1 KiB averages: 1,142 vs. 1,346 vs.
1,116 B/key.)*

### Honest Trade-Off: Exact Byte Budget at 32 B

At 32 B random binary values, Rudis's `94.1 B/key` RSS (`85.3 B/key` `used_memory`) breaks down as:
- `40 B` — `RudisEntry` (`24 B` `CompactKey` + `16 B` `RudisValue`)
- `2 B` — `last_access` LRU/LFU clock
- `~4.5 B` — `ctrl` + `slot_idx` amortized at 65–70% hash load
- `~2.5 B` — `entries` arena slack
- `32 B` — heap `Box<[u8]>` in jemalloc's 32 B bin
- `~13 B` — directory, segment headers, and jemalloc page metadata

Dragonfly's inline DashTable still leads by ~7 B/key on tiny incompressible 32 B values, while
Rudis populates 10M keys in **3.7–4.9 s vs. Valkey's 14.3 s** (**2.92x–3.86x** faster) and beats
Valkey by **15.2%** (−204 B/key) at 1 KiB.

### Reproduce Yourself

```bash
cargo build --release
python3 scripts/benchmark_memory.py
```

---

*Previous: [Part 1: Thread-per-Core, `io_uring`, and the Cross-Shard Mesh](01-thread-per-core-and-io-uring.md) · [Back to Series Index](README.md) · Next: [Part 3: Collection Data Structures, Bit-Packed Strings, and Native Extensions](03-collection-data-structures-and-memory-packing.md)*
