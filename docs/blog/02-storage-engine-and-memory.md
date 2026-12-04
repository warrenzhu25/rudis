> **Language:** **English** | [中文](zh-CN/02-storage-engine-and-memory.md)

# Part 2: Inside the Storage Engine — DashTable, 40-Byte Entries, and Fighting for Every Byte

*Part 2 of [How Rudis Works Internally](README.md).*

For an in-memory database, **bytes per key is literally your cloud bill**. Even if you beat
Valkey by 4× on throughput, costing 30% more RAM per million keys is a deal-breaker.

This post opens up `src/table.rs` and `src/compact.rs` down to the bit level: how Rudis's
extendible-hashing `RawSegment` probes 16 slots at once, how `CompactKey` packs a 40-bit TTL into
a 24-byte inline key, how `CompactStr` uses SWAR 7-bit bit-packing (`pack7_u64`), how a 2-byte
`last_access` word serves both LRU and LFU, and how we tracked down a **3.5 MiB/entry `slowlog`
leak** and a **150+ MiB `Vec` doubling spike**.

---

## 1. Extendible Hashing (`RudisFlatTable`) vs. Redis `dict`

Classic Redis/Valkey uses a single power-of-two chained hash table that doubles (`ht[0]` → `ht[1]`)
and incrementally rehashes buckets on every command. Every node in the chain is a separate heap
allocation (poor cache locality + allocator overhead).

Following Dragonfly's DashTable, each Rudis shard owns a `RudisFlatTable` (`src/table.rs:2604`):
- A flat **`directory: Vec<u32>`** indexed by the top `global_depth` hash bits.
- Fixed-size **1,024-slot SIMD `RawSegment`s** (`SEG_CAP = 1 << 10`, ~48 KiB — fits in L1/L2
  cache) plus **4 overflow stash slots** (`STASH_CAP = 4`) so a rare bucket collision doesn't force
  a premature split.
- Parallel compact arrays inside each `RawSegment`:
  - `ctrl: Vec<u8>` — 1 byte per slot (`EMPTY`, `DELETED`, or 7-bit H2 hash tag), probed 16 bytes
    at a time (`GROUP_SIZE = 16`, `probe_group_match_del_empty`).
  - `slot_idx: Vec<u16>` — 2-byte index into the dense `entries` arena (indirection keeps `ctrl`
    and `slot_idx` hot in L1 during probing while `RudisEntry` is only touched on a tag match).
  - `entries: Vec<RudisEntry>` — dense arena of 40-byte entries.
  - `last_access: Vec<u16>` — 2-byte dual-mode LRU/LFU clock per entry.
  - `holes: Vec<u64>` — bitset tracking freed arena indices for O(1) reuse.

When one segment fills up, **only that 1,024-slot segment splits in two** (microseconds, zero
stop-the-world pause). Conversely, when two buddy segments shrink below `MERGE_MAX_ITEMS = 256`
(1/4 of a segment, well below the 7/8 split point to prevent ping-ponging), `shrink_step` merges
them back together.

---

## 2. Bit-Level Layout: The 40-Byte `RudisEntry`

Rudis enforces exact sizes at compile time (`src/table.rs:1426, 1661`, `src/compact.rs:84, 496`):

```rust
const _: () = assert!(size_of::<CompactKey>() == 24);
const _: () = assert!(size_of::<Option<CompactKey>>() == 24); // niche optimization!
const _: () = assert!(size_of::<CompactStr>() == 16);
const _: () = assert!(size_of::<RudisValue>() == 16);
const _: () = assert!(size_of::<RudisEntry>() == 40);
```

### `CompactKey` (24 bytes, inline TTL — zero separate `expires` table)
Valkey stores TTLs in a separate `expires` hash table (extra dict entry + pointer per expiring
key). Rudis packs the expiry deadline **directly inside `CompactKey`**:
- `Inline { len: u8, data: [u8; 22] }` / `Inline23([u8; 23])`: keys ≤23 B with no TTL → **0 heap
  allocations, 0 TTL overhead**.
- `InlineTtl { len: u8, data: [u8; 17], ttl: [u8; 5] }` / `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`:
  keys ≤18 B **with a TTL** pack a 40-bit millisecond deadline (`pack_ttl_ms`, valid for ~34.8
  years at Redis's exact 1 ms precision) right inside the 24-byte enum — still **0 heap
  allocations!**
- `Heap(Box<[u8]>)` / `HeapTtl(Box<[u8]>)`: longer keys store an 8-byte nanosecond deadline prefix
  inside the same heap allocation, so a lookup reads key + TTL in one cache miss.

### `CompactStr` (16 bytes, inline + SWAR 5/6/7-bit ASCII packing + lazy `Bytes`)
- **Inline:** up to 15 raw bytes (`Inline15([u8; 15])`, 1 B enum tag + 15 B data).
- **5-bit & 6-bit inline ASCII packing:** `Packed6A/B` (18–20 B) and `Packed5A/B` (21–24 B) fit up
  to **24-byte** ASCII strings inside the 16-byte stack handle with zero heap allocation!
- **7-bit SWAR heap packing (`HeapPacked`):** For longer ASCII strings (`HEAP_PACK_MIN..=HEAP_PACK_MAX`),
  `pack7_u64` squeezes 8 ASCII bytes into 7 bytes in 3 shifts/masks (branchless SWAR), **only when**
  `alloc_class(packed_len(n)) < alloc_class(n)` (i.e. when packing actually drops into a smaller
  jemalloc size class!).
- **Lazy `Shared(Box<Bytes>)`:** Values `>= SHARE_MIN` are reference-counted so `GET` and
  replication never copy megabyte values.

### Dual-Mode 2-Byte `last_access` Clock (`src/table.rs:1821-1860`)
Each entry pays only **2 bytes** (`u16`) for eviction metadata (Valkey uses 3 bytes / 24 bits):
- **LRU mode:** 16-bit coarse seconds (`lru_now().wrapping_sub(last)`, exact up to ~18.2 hours).
- **LFU mode (`LFU_ACTIVE = true`):** `[high byte: last decrement minute mod 256 | low byte: log counter]`,
  initialized to `LFU_INIT_VAL = 5` and decayed identically to Redis's `LFUDecrAndReturn`. Switching
  `maxmemory-policy` between LRU and LFU adds **0 bytes**.

---

## 3. Memory Benchmarks: Rudis vs. Valkey 9.2 vs. Dragonfly

Measured with `scripts/benchmark_memory.py` (8 threads, random **incompressible** bytes — not
`DEBUG POPULATE`, which repeats one byte and lets Dragonfly compress):

| Dataset | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **10,000,000 keys × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **1,000,000 keys × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

**Exact byte accounting for 10M × 32 B (`94.1 B/key` RSS, `85.3 B/key` `used_memory`):**
- `RudisEntry` (40 B) + `last_access` (2 B) = **42 B**
- `ctrl` (1 B) + `slot_idx` (2 B) at ~65–70% load = **~4.5 B**
- `entries` arena slack (~4–6% after step growth & `trim_step`) = **~2.5 B**
- 32 B random binary value (`Box<[u8]>`, jemalloc 32 B bin) = **32 B**
- Directory / segment headers / jemalloc page metadata = **~13 B** (`~85.3 B` `used_memory`, `94.1 B` RSS).

**Why Rudis beats Valkey by 15% on 1 KiB values:** Valkey wraps a 1,024-byte string in an `sds`
header + null terminator + `robj`, pushing it over 1,024 B into jemalloc's **1,280-byte size class**
(+256 B wasted per key). Rudis's exact `Box<[u8]>` lands cleanly in the 1,024-byte bin.

---

## 4. Two Real Memory Bugs & One Allocator Fix

### Bug 1: The 3.5 MiB/Entry `slowlog` Leak Hidden Behind a 30% `unit/lazyfree` Flake
Redis's `unit/lazyfree` test builds a 100,000-element set with `SADD`, runs `UNLINK`, and asserts
RSS drops. It failed ~30% of the time in CI. Digging in revealed two real bugs:
1. `SADD` with 100k args triggered `slowlog`. `src/slowlog.rs` cloned all 100k args into a `Vec`,
   then called `argv.truncate(31)` **without `shrink_to_fit()`** — pinning **3.5 MiB per slowlog
   entry**! Fixed in `2819ba4` by truncating *before* copying.
2. jemalloc's thread-local cache (tcache) held onto freed pages after `UNLINK`/`FLUSH`. Flushing
   tcache (`df147da`) and tuning jemalloc (`dirty_decay_ms=1000, muzzy_decay_ms=0`, `d6eb604`)
   made `unit/lazyfree` 100% deterministic and cut 10M-key RSS by ~10%.

### Bug 2: Segment Split `Vec` Doubling Spikes (`5326374`)
When a `RawSegment` split at ~896 items, each child reserved exact capacity (~448 entries). On the
very next insert, `self.entries.push(entry)` doubled `448 → 896` — wasting **~18 KiB per segment**
(>150 MiB across 10M keys). Replacing 2× doubling with bounded **64-entry `reserve_exact` steps**
and tightening `trim_step` from 12.5% to 6.25% slack eliminated bulk-load spikes and brought
10M × 32 B RSS down to **94.1 B/key** (while filling 10M keys in **4.9 s vs. Valkey's 14.3 s**).

---

*Next up: [Part 3: Fork-less Snapshots, 3× Faster Full Sync, and Why `Vec<u8>` Lost to `memfd_create`](03-forkless-persistence-and-3x-full-sync.md).*
