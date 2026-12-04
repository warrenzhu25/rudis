> **Language:** **English** | [中文](zh-CN/02-storage-engine-and-memory.md)

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte

*Part 2 of [How Rudis Works Internally](README.md).*

For an in-memory database, **bytes per key is literally your cloud bill**. If your storage engine
uses 30% more RAM than Valkey, users will pay 30% more for instances even if your CPU throughput is
2× higher.

This post walks through Rudis's storage engine (`src/table.rs` and `src/compact.rs`), compares its
memory layout directly against Valkey and Dragonfly, and shares the memory leaks and allocator
traps we caught in testing.

---

## 1. Extendible Hashing: No Stop-the-World Rehashes

Classic Redis/Valkey uses a power-of-two chained hash table that doubles in size (`dict`) and
incrementally rehashes two tables (`ht[0]` + `ht[1]`) on every command.

Following Dragonfly's DashTable design, each Rudis shard uses **Extendible Hashing**
(`RudisFlatTable`):
- A flat `directory` of segment pointers indexed by the top `global_depth` hash bits.
- Fixed-size **1,024-slot SIMD `RawSegment`s** (~48 KiB each, L1/L2 cache resident) with 4 overflow
  stash slots (`STASH_CAP = 4`).
- Each segment stores 1-byte H2 fingerprints (`ctrl: Vec<u8>`) probed 16 at a time with SIMD, plus
  a compact 2-byte indirection (`slot_idx: Vec<u16>`) into a dense `entries: Vec<RudisEntry>` arena
  and a parallel `last_access: Vec<u16>` LRU/LFU clock array.

When a single segment fills up, **only that 1,024-slot segment splits in two** — taking
microseconds instead of triggering a gigabyte-scale table resize.

---

## 2. Fitting Every Entry into 40 Bytes

Every key/value entry in Rudis is strictly asserted at compile time to be **40 bytes**
(`const _: () = assert!(size_of::<RudisEntry>() == 40)`):

```text
┌────────────────────────────────────────────────────────────────┐
│                     RudisEntry (40 bytes)                      │
├────────────────────────────────────┬───────────────────────────┤
│         CompactKey (24 B)          │      RudisValue (16 B)    │
│ • Inline: up to 23 B (0 heap)      │ • CompactStr (16 B):      │
│ • Inline + TTL: up to 18 B + 5 B   │   - Inline: up to 15 B    │
│   packed 40-bit ms deadline        │   - 5/6/7-bit ASCII pack: │
│ • Heap: Box<[u8]> (TTL prefixed)   │     up to 24 B inline!    │
│                                    │   - Heap / HeapPacked     │
│                                    │   - Shared(Box<Bytes>)    │
└────────────────────────────────────┴───────────────────────────┘
```

Two tricks pay for themselves on almost every real workload:
1. **TTL lives inside `CompactKey`**, not in a separate `expires` hash table (Valkey's approach).
   Keys without a TTL pay **0 extra bytes**. Keys ≤18 bytes with a TTL pack a 40-bit millisecond
   deadline (good for ~34.8 years) directly into the 24-byte inline key — still **0 heap
   allocations**.
2. **`CompactStr` packs short ASCII strings** at 5, 6, or 7 bits per byte so up to **24-byte**
   strings fit inline inside the 16-byte value handle. Larger values (`>= SHARE_MIN`) are lazily
   wrapped in reference-counted `Bytes` so `GET` and replication don't copy megabyte payloads.

---

## 3. Memory Benchmarks: Rudis vs. Valkey 9.2 vs. Dragonfly

Measured with `scripts/benchmark_memory.py` (8 threads, random **incompressible** bytes so nobody
cheats with repeated-byte compression):

| Dataset | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **10,000,000 keys × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **1,000,000 keys × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

**Why the two rows tell opposite stories:**
- **At 1 KiB, Rudis uses 15% LESS RAM than Valkey.** Valkey wraps every string in an `sds` header
  + `robj`, pushing a 1,024-byte value over the 1,024-byte boundary into jemalloc's **1,280-byte
  size class** (+256 B wasted per key!). Rudis stores the raw 1,024 bytes in an exact `Box<[u8]>`
  that lands cleanly in the 1,024-byte bin.
- **At 32 B random binary values**, 32 bytes can't fit inline in 16-byte `CompactStr` and isn't
  ASCII-packable, so it takes a 32 B heap allocation on top of the 40 B entry + ~22 B table/jemalloc
  overhead = 94.1 B/key (~5 B more than Valkey, while filling 10M keys in **3.7–4.9 s vs. Valkey's
  14.3 s**).

---

## 4. Memory Challenges We Hit & How We Fixed Them

### Challenge 1: The 3.5 MiB/Entry `slowlog` Leak Hidden Behind a "Flaky" Test
**Problem:** Redis's official `unit/lazyfree` TCL test failed ~30% of the time in CI, complaining
that RSS didn't drop enough after `UNLINK` of a 100,000-element set.

**Root cause:** It wasn't a test flake at all. The test's setup `SADD` of 100k elements was slow
enough to hit the slowlog. `src/slowlog.rs` cloned all 100,000 arguments into a `Vec`, then called
`argv.truncate(31)` **without `shrink_to_fit()`** — leaving a **3.5 MiB capacity allocation**
pinned inside every slowlog entry!

**Fix:** Truncate before cloning (`2819ba4`), flush jemalloc's thread cache after lazyfree
`UNLINK`/`FLUSH` (`df147da`), and tune jemalloc decay (`dirty_decay_ms=1000, muzzy_decay_ms=0`,
`d6eb604`). Result: `unit/lazyfree` went 100% deterministic AND 10M-key RSS dropped ~10%.

### Challenge 2: `Vec` Doubling Spikes After Segment Splits
**Problem:** When a `RawSegment` split at ~896 items, each child reserved exact capacity (~448
entries). On the very next insert, Rust's `Vec::push` **doubled** `448 → 896` — instantly
allocating 448 empty 40-byte slots (~18 KiB wasted per segment, >150 MiB across 10M keys).

**Fix:** Replaced 2× doubling with bounded **64-entry `reserve_exact` steps** (~2.5 KiB) and
tightened `trim_step`'s idle compaction threshold from 12.5% to 6.25% (`5326374`), cutting peak
bulk-load RSS and bringing settled 10M × 32 B RSS down to **94.1 B/key**.

---

*Next up: [Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`](03-forkless-persistence-and-3x-full-sync.md).*
