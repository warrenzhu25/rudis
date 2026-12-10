//! Low-level SwissTable/DashTable segment (`RawSegment`) and extendible hashing table (`RudisFlatTable`).

use super::*;

/// Fixed-size SwissTable segment with a 4-slot DashTable-style overflow stash,
/// managed by `RudisFlatTable`'s extendible hashing directory.
///
/// Slots only hold a control byte and a 2-byte index; the entries live in
/// the `entries` arena. Segments split
/// at 7/8 full, and with uniform hashing they all split together, so the
/// table is often only ~45-60% full: keeping empty slots at 3 B instead of a
/// full entry is what makes that cheap. `last_access` runs parallel to
/// `entries`. A delete leaves a hole (marked in the `holes` bitmap) that the
/// next insert reuses, so no entry moves and no per-entry back-pointer to its
/// slot is needed (2 B/key saved; the bitmap is 1 bit per arena entry). The
/// arena is compacted once less than half of it is live.
pub struct RawSegment {
    pub ctrl: Vec<u8>,
    /// Slot -> index into `entries`, or `NO_ENTRY`.
    pub(super) slot_idx: Vec<u16>,
    pub(super) entries: Vec<RudisEntry>,
    /// Access clock per entry (parallel to `entries`).
    pub(super) last_access: Vec<u16>,
    /// Bit `i` set: `entries[i]` is a hole (a dead placeholder);
    /// `entries.len() - items` bits are set. Sized with the segment, so it
    /// never reallocates and `heap_bytes` only changes with the arena.
    pub(super) holes: Vec<u64>,
    pub capacity: usize,
    pub(super) mask: usize,
    pub items: usize,
    pub growth_left: usize,
    pub local_depth: u8,
    pub stash_ctrl: [u8; STASH_CAP],
    pub stash_count: u8,
    /// Estimated bytes of this segment's entries (see [`entry_cost`]):
    /// kept current on insert/remove, refreshed by
    /// [`RudisFlatTable::refresh_data_step`] to pick up in-place growth.
    pub(super) data_est: usize,
}

/// Bytes an entry adds to the dataset estimate: its key's and value's heap
/// bytes plus the per-entry overhead (as `RudisTable::recalculate_used_memory`).
#[inline]
fn entry_cost(e: &RudisEntry) -> usize {
    e.key.heap_bytes() + e.val.mem_bytes() + ENTRY_OVERHEAD
}

impl RawSegment {
    pub fn new(capacity: usize, local_depth: u8) -> Self {
        let cap = capacity.next_power_of_two().clamp(GROUP_SIZE, SEG_CAP);
        let ctrl = vec![EMPTY; cap + GROUP_SIZE];
        let slot_idx = vec![NO_ENTRY; cap + STASH_CAP];
        let stash_bonus = if cap == SEG_CAP { STASH_CAP } else { 0 };

        Self {
            ctrl,
            slot_idx,
            entries: Vec::new(),
            last_access: Vec::new(),
            holes: vec![0; (cap + STASH_CAP).div_ceil(64)],
            capacity: cap,
            mask: cap - 1,
            items: 0,
            growth_left: (cap * 7) / 8 + stash_bonus,
            local_depth,
            stash_ctrl: [EMPTY; STASH_CAP],
            stash_count: 0,
            data_est: 0,
        }
    }

    /// The control group starting at `idx`. `ctrl` has `GROUP_SIZE` mirror
    /// bytes past `capacity`, so any `idx <= mask` has a full group.
    #[inline(always)]
    fn group(&self, idx: usize) -> &[u8; GROUP_SIZE] {
        self.ctrl[idx..idx + GROUP_SIZE]
            .try_into()
            .expect("control group in bounds")
    }

    #[inline(always)]
    fn set_ctrl(&mut self, idx: usize, byte: u8) {
        self.ctrl[idx] = byte;
        if idx < GROUP_SIZE {
            self.ctrl[self.capacity + idx] = byte;
        }
    }

    /// Number of slots (main table plus stash), i.e. the positional range.
    #[inline(always)]
    pub fn slot_count(&self) -> usize {
        self.slot_idx.len()
    }

    #[inline(always)]
    pub fn slot_entry(&self, slot: usize) -> Option<&RudisEntry> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.entries.get(i)
    }

    #[inline(always)]
    pub fn slot_entry_mut(&mut self, slot: usize) -> Option<&mut RudisEntry> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.entries.get_mut(i)
    }

    #[inline(always)]
    pub fn slot_access(&self, slot: usize) -> Option<u16> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.last_access.get(i).copied()
    }

    #[inline(always)]
    pub fn slot_access_mut(&mut self, slot: usize) -> Option<&mut u16> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.last_access.get_mut(i)
    }

    /// Stamps the slot's access clock and returns its entry.
    #[inline(always)]
    pub fn touch_entry_mut(&mut self, slot: usize) -> Option<&mut RudisEntry> {
        let i = *self.slot_idx.get(slot)? as usize;
        let acc = self.last_access.get_mut(i)?;
        *acc = access_word_touched(*acc);
        self.entries.get_mut(i)
    }

    /// Whether arena index `i` holds a live entry (not a hole).
    #[inline(always)]
    fn is_live(holes: &[u64], i: usize) -> bool {
        holes.get(i / 64).is_none_or(|w| w & (1 << (i % 64)) == 0)
    }

    /// Live entries (arena order, not slot order).
    #[inline]
    pub fn iter_entries(&self) -> impl Iterator<Item = &RudisEntry> {
        let holes = &self.holes;
        self.entries
            .iter()
            .enumerate()
            .filter(move |(i, _)| Self::is_live(holes, *i))
            .map(|(_, e)| e)
    }

    #[inline]
    pub fn iter_entries_mut(&mut self) -> impl Iterator<Item = &mut RudisEntry> {
        let holes = &self.holes;
        self.entries
            .iter_mut()
            .enumerate()
            .filter(move |(i, _)| Self::is_live(holes, *i))
            .map(|(_, e)| e)
    }

    /// Takes every entry with its access stamp, leaving the segment empty
    /// but with stale control bytes: callers replace the segment afterwards.
    #[inline]
    fn drain_entries(&mut self) -> impl Iterator<Item = (RudisEntry, u16)> + use<> {
        let entries = std::mem::take(&mut self.entries);
        let access = std::mem::take(&mut self.last_access);
        let holes = std::mem::take(&mut self.holes);
        self.items = 0;
        entries
            .into_iter()
            .zip(access)
            .enumerate()
            .filter(move |(i, _)| Self::is_live(&holes, *i))
            .map(|(_, ea)| ea)
    }

    /// Makes room for one more entry. Grows the arena by a sixteenth (at
    /// least 16) with `reserve_exact`, so slack stays bounded instead of
    /// doubling. Returns the heap bytes added.
    #[inline(always)]
    fn reserve_entry(&mut self) -> usize {
        if self.entries.len() < self.entries.capacity() {
            return 0;
        }
        self.grow_arena()
    }

    #[cold]
    #[inline(never)]
    fn grow_arena(&mut self) -> usize {
        let before = self.heap_bytes();
        let len = self.entries.len();
        let max = self.slot_idx.len();
        let min_target = (len + (len / 16).max(16)).min(max).max(len + 1);
        // Snap the entry arena capacity up to fill jemalloc's size class for
        // `RudisEntry` (40 B/entry), eliminating up to 8 KiB of internal
        // rounding waste per segment and reducing reallocations during growth.
        let bytes = min_target * std::mem::size_of::<RudisEntry>();
        let class_bytes = if bytes <= 4096 {
            bytes.div_ceil(512) * 512
        } else if bytes <= 16384 {
            bytes.div_ceil(2048) * 2048
        } else if bytes <= 32768 {
            bytes.div_ceil(4096) * 4096
        } else {
            bytes.div_ceil(8192) * 8192
        };
        let target = (class_bytes / std::mem::size_of::<RudisEntry>())
            .max(min_target)
            .min(max);
        let extra = target.saturating_sub(len).max(1);
        self.entries.reserve_exact(extra);
        self.last_access.reserve_exact(extra);
        self.heap_bytes() - before
    }

    /// Reserves exactly `n` more entries (used when building a segment
    /// whose final size is known).
    fn reserve_entries_exact(&mut self, n: usize) {
        self.entries.reserve_exact(n);
        self.last_access.reserve_exact(n);
    }

    /// Compacts the arena (dropping holes and slack) after deletes once less
    /// than half of it is live. Returns the heap bytes freed.
    #[inline(always)]
    fn maybe_trim_arena(&mut self) -> usize {
        let cap = self.entries.capacity();
        if cap < 32 || self.items * 2 >= cap {
            return 0;
        }
        self.trim_arena()
    }

    #[cold]
    #[inline(never)]
    fn trim_arena(&mut self) -> usize {
        let before = self.heap_bytes();
        let keep = self.items + self.items / 16;
        let mut entries = Vec::with_capacity(keep);
        let mut access = Vec::with_capacity(keep);
        // Walk slots, not the arena, so each live entry's slot is repointed
        // as it moves.
        for slot in 0..self.slot_idx.len() {
            let i = self.slot_idx[slot];
            if i == NO_ENTRY {
                continue;
            }
            self.slot_idx[slot] = entries.len() as u16;
            entries.push(std::mem::replace(
                &mut self.entries[i as usize],
                Self::hole(),
            ));
            access.push(self.last_access[i as usize]);
        }
        self.entries = entries;
        self.last_access = access;
        self.holes.fill(0);
        before - self.heap_bytes()
    }

    /// The placeholder left in a deleted entry's arena position.
    #[inline(always)]
    fn hole() -> RudisEntry {
        RudisEntry {
            key: crate::compact::CompactKey::default(),
            val: RudisValue::Int(0),
        }
    }

    /// Removes the entry at arena index `i` (owned by `slot`). The last
    /// entry is popped; any other leaves a hole for the next insert. Call
    /// after `mark_slot_free` (which updates `items`). Returns the entry
    /// and any heap bytes freed.
    #[inline(always)]
    fn take_entry(&mut self, slot: usize, i: usize) -> (RudisEntry, usize) {
        self.slot_idx[slot] = NO_ENTRY;
        let entry = if i + 1 == self.entries.len() {
            self.last_access.pop();
            self.entries.pop().expect("arena entry")
        } else {
            self.holes[i / 64] |= 1 << (i % 64);
            std::mem::replace(&mut self.entries[i], Self::hole())
        };
        if self.items == 0 {
            self.entries.clear();
            self.last_access.clear();
            self.holes.fill(0);
        }
        (entry, self.maybe_trim_arena())
    }

    /// Takes the lowest hole, if any, for reuse.
    #[inline(always)]
    fn take_hole(&mut self) -> Option<usize> {
        if self.entries.len() == self.items {
            return None;
        }
        for (w, word) in self.holes.iter_mut().enumerate() {
            if *word != 0 {
                let b = word.trailing_zeros() as usize;
                *word &= !(1 << b);
                return Some(w * 64 + b);
            }
        }
        None
    }

    /// Checks the slot/arena cross-links. Test and debug use only: O(slots).
    #[cfg(test)]
    pub fn check_invariants(&self) {
        let holes: usize = self.holes.iter().map(|w| w.count_ones() as usize).sum();
        assert_eq!(self.entries.len(), self.items + holes);
        assert_eq!(self.last_access.len(), self.entries.len());
        let mut seen = vec![false; self.entries.len()];
        for &i in self.slot_idx.iter().filter(|&&i| i != NO_ENTRY) {
            let i = i as usize;
            assert!(Self::is_live(&self.holes, i), "slot points at hole {i}");
            assert!(!seen[i], "arena index {i} linked twice");
            seen[i] = true;
        }
        let linked = self.slot_idx.iter().filter(|&&i| i != NO_ENTRY).count();
        assert_eq!(linked, self.items);
        for (slot, &i) in self.slot_idx.iter().enumerate() {
            if slot < self.capacity {
                let full = self.ctrl[slot] != EMPTY && self.ctrl[slot] != DELETED;
                assert_eq!(full, i != NO_ENTRY, "ctrl/slot mismatch at {slot}");
            } else {
                let full = self.stash_ctrl[slot - self.capacity] != EMPTY;
                assert_eq!(full, i != NO_ENTRY, "stash/slot mismatch at {slot}");
            }
        }
    }
}

#[inline(always)]
pub fn fast_slice_eq(a: &[u8], b: &[u8]) -> bool {
    // Overlapping fixed-width loads for short keys. The slice-to-array
    // conversions are bounds checked, and LLVM drops the checks because each
    // branch has already pinned `len`.
    #[inline(always)]
    fn w4(s: &[u8], at: usize) -> u32 {
        u32::from_ne_bytes(s[at..at + 4].try_into().unwrap_or_default())
    }
    #[inline(always)]
    fn w8(s: &[u8], at: usize) -> u64 {
        u64::from_ne_bytes(s[at..at + 8].try_into().unwrap_or_default())
    }
    let len = a.len();
    if len != b.len() {
        return false;
    }
    if len <= 8 {
        if len >= 4 {
            return w4(a, 0) == w4(b, 0) && w4(a, len - 4) == w4(b, len - 4);
        }
        return a == b;
    }
    if len <= 16 {
        return w8(a, 0) == w8(b, 0) && w8(a, len - 8) == w8(b, len - 8);
    }
    if len <= 32 {
        return w8(a, 0) == w8(b, 0)
            && w8(a, len - 8) == w8(b, len - 8)
            && w8(a, 8) == w8(b, 8)
            && w8(a, len - 16) == w8(b, len - 16);
    }
    a == b
}

impl RawSegment {
    #[inline(always)]
    pub fn find_entry(&self, key: &[u8], h: u64) -> Option<(usize, &RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;

        loop {
            let (match_mask, empty_mask) = probe_group_match_or_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return Some((slot_idx, entry));
                }
                bits &= bits - 1;
            }

            if empty_mask != 0 {
                return None;
            }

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

    #[inline(always)]
    pub fn contains(&self, key: &[u8], h: u64) -> bool {
        self.find_entry(key, h).is_some()
    }

    #[inline(always)]
    pub fn find_entry_mut(&mut self, key: &[u8], h: u64) -> Option<(usize, &mut RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;

        loop {
            let (match_mask, empty_mask) = probe_group_match_or_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return self.slot_entry_mut(slot_idx).map(|e| (slot_idx, e));
                }
                bits &= bits - 1;
            }

            if empty_mask != 0 {
                return None;
            }

            step += GROUP_SIZE;
            if step == 2 * GROUP_SIZE && self.stash_count > 0 {
                for s in 0..STASH_CAP {
                    if self.stash_ctrl[s] == tag {
                        let slot_idx = self.capacity + s;
                        if let Some(entry) = self.slot_entry(slot_idx)
                            && fast_slice_eq(entry.key.as_ref(), key)
                        {
                            return self.slot_entry_mut(slot_idx).map(|e| (slot_idx, e));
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

    #[inline(always)]
    pub fn find_or_prepare_insert_raw(&self, key: &[u8], h: u64) -> (Option<usize>, usize) {
        if self.items == 0 {
            return (None, (h as usize) & self.mask);
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;
        let mut first_free: Option<usize> = None;

        loop {
            let (match_mask, del_mask, empty_mask) =
                probe_group_match_del_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return (Some(slot_idx), slot_idx);
                }
                bits &= bits - 1;
            }

            if first_free.is_none() && del_mask != 0 {
                let offset = del_mask.trailing_zeros() as usize;
                first_free = Some((idx + offset) & self.mask);
            }

            if empty_mask != 0 {
                let free_idx = match first_free {
                    Some(f) => f,
                    None => {
                        let offset = empty_mask.trailing_zeros() as usize;
                        (idx + offset) & self.mask
                    }
                };
                return (None, free_idx);
            }

            step += GROUP_SIZE;
            if step == 2 * GROUP_SIZE {
                if self.stash_count > 0 {
                    for s in 0..STASH_CAP {
                        if self.stash_ctrl[s] == tag {
                            let slot_idx = self.capacity + s;
                            if let Some(entry) = self.slot_entry(slot_idx)
                                && fast_slice_eq(entry.key.as_ref(), key)
                            {
                                return (Some(slot_idx), slot_idx);
                            }
                        }
                    }
                }
                if first_free.is_none() && (self.stash_count as usize) < STASH_CAP {
                    for s in 0..STASH_CAP {
                        if self.stash_ctrl[s] == EMPTY {
                            first_free = Some(self.capacity + s);
                            break;
                        }
                    }
                }
            }
            if step >= self.capacity {
                return (None, first_free.unwrap_or(idx));
            }
            idx = (idx + step) & self.mask;
        }
    }

    /// Places `entry` in the free slot `insert_idx` (from
    /// `find_or_prepare_insert_raw`). Returns heap bytes added by arena
    /// growth, for the table's `seg_heap_bytes`.
    #[inline(always)]
    pub fn insert_at(&mut self, entry: RudisEntry, h: u64, insert_idx: usize) -> usize {
        let tag = fingerprint(h);
        let hole = self.take_hole();
        let grown = if hole.is_none() {
            self.reserve_entry()
        } else {
            0
        };
        if insert_idx < self.capacity {
            let was_empty = self.ctrl[insert_idx] == EMPTY;
            self.set_ctrl(insert_idx, tag);
            if was_empty {
                self.growth_left = self.growth_left.saturating_sub(1);
            }
        } else {
            let s = insert_idx - self.capacity;
            self.stash_ctrl[s] = tag;
            self.stash_count += 1;
            self.growth_left = self.growth_left.saturating_sub(1);
        }
        debug_assert_eq!(self.slot_idx[insert_idx], NO_ENTRY);
        let i = if let Some(i) = hole {
            self.entries[i] = entry;
            self.last_access[i] = access_word_new();
            i
        } else {
            if self.entries.len() == self.entries.capacity() {
                // Grow in bounded 64-entry steps (~2.5 KiB) instead of 2x
                // doubling (which jumps ~448 -> ~896 on the first insert after
                // a segment split, wasting ~18 KiB per segment and inflating
                // peak/settled RSS on small-value datasets).
                let max_cap = self.capacity + STASH_CAP;
                let cur = self.entries.len();
                let step = if cur < 64 {
                    cur.max(8)
                } else {
                    64.min(max_cap.saturating_sub(cur)).max(1)
                };
                self.entries.reserve_exact(step);
                self.last_access.reserve_exact(step);
            }
            self.entries.push(entry);
            self.last_access.push(access_word_new());
            self.entries.len() - 1
        };
        self.slot_idx[insert_idx] = i as u16;
        self.items += 1;
        grown
    }

    #[inline(always)]
    fn insert_migrated(&mut self, entry: RudisEntry, h: u64, access: u16) {
        let (_, idx) = self.find_or_prepare_insert_raw(&entry.key, h);
        self.insert_at(entry, h, idx);
        if let Some(a) = self.slot_access_mut(idx) {
            *a = access;
        }
    }

    /// Replaces the entry in an occupied slot, stamping its access clock.
    #[inline(always)]
    pub fn replace_at(&mut self, slot: usize, entry: RudisEntry) -> Option<RudisEntry> {
        let e = self.touch_entry_mut(slot)?;
        Some(std::mem::replace(e, entry))
    }

    #[inline(always)]
    fn mark_slot_free(&mut self, slot_idx: usize) {
        if slot_idx < self.capacity {
            self.set_ctrl(slot_idx, DELETED);
        } else {
            self.stash_ctrl[slot_idx - self.capacity] = EMPTY;
            self.stash_count = self.stash_count.saturating_sub(1);
            self.growth_left += 1;
        }
        self.items -= 1;
        if self.items == 0 {
            self.ctrl.fill(EMPTY);
            self.stash_ctrl = [EMPTY; STASH_CAP];
            self.stash_count = 0;
            let stash_bonus = if self.capacity == SEG_CAP {
                STASH_CAP
            } else {
                0
            };
            self.growth_left = (self.capacity * 7) / 8 + stash_bonus;
        }
    }

    /// Removes the entry in `slot_idx`, if any. Also returns heap bytes
    /// freed by trimming the arena.
    #[inline(always)]
    pub fn remove(&mut self, slot_idx: usize) -> Option<(RudisEntry, usize)> {
        let i = *self.slot_idx.get(slot_idx)? as usize;
        if i >= self.entries.len() {
            return None;
        }
        self.mark_slot_free(slot_idx);
        Some(self.take_entry(slot_idx, i))
    }

    #[inline(always)]
    pub fn remove_present(&mut self, slot_idx: usize) -> (RudisEntry, usize) {
        let i = self.slot_idx[slot_idx] as usize;
        assert!(
            i < self.entries.len(),
            "remove_present: slot must be occupied"
        );
        self.mark_slot_free(slot_idx);
        self.take_entry(slot_idx, i)
    }

    pub fn rebuild(&mut self, new_cap: usize) {
        let mut next = RawSegment::new(new_cap, self.local_depth);
        next.data_est = self.data_est;
        next.reserve_entries_exact(self.items);
        for (entry, access) in self.drain_entries() {
            let h = mix_hash(hash_key(&entry.key));
            next.insert_migrated(entry, h, access);
        }
        *self = next;
    }

    /// Heap bytes owned by this segment's arrays (ctrl, slot index, entry
    /// arena and its parallel arrays). Entries' own key/value allocations
    /// are not included.
    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.ctrl.capacity()
            + self.slot_idx.capacity() * std::mem::size_of::<u16>()
            + self.entries.capacity() * std::mem::size_of::<RudisEntry>()
            + self.last_access.capacity() * std::mem::size_of::<u16>()
            + self.holes.capacity() * std::mem::size_of::<u64>()
    }

    /// The part of [`RawSegment::heap_bytes`] that doesn't change as entries
    /// come and go: everything but the entry arena and its access array.
    #[inline]
    pub fn fixed_heap_bytes(&self) -> usize {
        self.heap_bytes() - self.entries.capacity() * ARENA_SLOT_BYTES
    }
}

/// Heap bytes per entry arena position (the entry plus its access clock).
pub(super) const ARENA_SLOT_BYTES: usize =
    std::mem::size_of::<RudisEntry>() + std::mem::size_of::<u16>();

/// Dragonfly-style Extendible Hashing Table (`Directory` + Fixed-Size SIMD `RawSegment`s).
/// Eliminates monolithic stop-the-world resizes and `old_table` double-lookup overhead.
pub struct RudisFlatTable {
    pub segments: Vec<RawSegment>,
    pub directory: Vec<u32>,
    pub global_depth: u8,
    dir_mask: usize,
    pub capacity: usize,
    pub items: usize,
    pub slot_counts: Option<Box<[u32; crate::router::NUM_SLOTS]>>,
    /// Bumped when segments are renumbered (`clear`, `defrag` collapsing to
    /// one segment). Splits only append segments and in-place rebuilds keep
    /// a segment's entries in it, so walking segment ids in order sees every
    /// entry that stays put for the whole walk unless this changes.
    layout_epoch: u64,
    /// Sum of `RawSegment::heap_bytes` over `segments`, kept current by every
    /// path that adds, replaces or rebuilds a segment.
    pub(super) seg_heap_bytes: usize,
    /// Sum of `RawSegment::fixed_heap_bytes` over `segments`. Entry inserts
    /// and deletes only change the arenas, so this moves only when a
    /// segment is added, replaced or rebuilt.
    pub(super) seg_fixed_bytes: usize,
    /// Next segment [`Self::trim_step`] looks at.
    trim_cursor: usize,
    /// Sum of every segment's `data_est`.
    pub(super) data_est_total: usize,
    /// Next segment [`Self::refresh_data_step`] recounts.
    data_cursor: usize,
}

impl RudisFlatTable {
    pub fn new(capacity: usize) -> Self {
        let init_cap = capacity.next_power_of_two().clamp(GROUP_SIZE, SEG_CAP);
        let seg = RawSegment::new(init_cap, 0);
        let seg_heap_bytes = seg.heap_bytes();
        let seg_fixed_bytes = seg.fixed_heap_bytes();
        Self {
            segments: vec![seg],
            directory: vec![0],
            global_depth: 0,
            dir_mask: 0,
            capacity: init_cap,
            items: 0,
            slot_counts: None,
            layout_epoch: 0,
            seg_heap_bytes,
            seg_fixed_bytes,
            trim_cursor: 0,
            data_est_total: 0,
            data_cursor: 0,
        }
    }

    /// Bytes the table structure itself occupies: every segment's slot,
    /// ctrl and access arrays, the directory, the segment vector and the
    /// cluster slot counters. O(1).
    #[inline]
    pub fn struct_bytes(&self) -> usize {
        self.seg_heap_bytes
            + self.segments.capacity() * std::mem::size_of::<RawSegment>()
            + self.directory.capacity() * std::mem::size_of::<u32>()
            + self.slot_counts.as_ref().map_or(0, |_| {
                std::mem::size_of::<[u32; crate::router::NUM_SLOTS]>()
            })
    }

    /// Compacts the entry arenas of up to `budget` segments (round robin)
    /// whose free share (holes left by deletes and eviction, plus growth
    /// slack) is over an eighth, down to a sixteenth of slack. Deletes only
    /// trim an arena once it is under half live, so without this a table
    /// under steady eviction keeps ~1/5 of its arenas empty: real memory
    /// `used_memory` (and so `maxmemory`) does not count, since evicting
    /// can't free it. Returns the heap bytes freed.
    pub fn trim_step(&mut self, budget: usize) -> usize {
        let n = self.segments.len();
        let mut freed = 0;
        for _ in 0..budget.min(n) {
            let i = self.trim_cursor % n;
            self.trim_cursor = (i + 1) % n;
            let seg = &mut self.segments[i];
            let cap = seg.entries.capacity();
            if cap >= 64 && (cap - seg.items) * 16 > cap {
                freed += seg.trim_arena();
            }
        }
        // Trimming changes only the arenas, never the fixed part.
        self.seg_heap_bytes -= freed;
        freed
    }

    /// Moves segment `seg_id`'s data estimate (and the total) by `add - sub`.
    #[inline(always)]
    fn adjust_data(&mut self, seg_id: usize, add: usize, sub: usize) {
        let seg = &mut self.segments[seg_id];
        seg.data_est = (seg.data_est + add).saturating_sub(sub);
        self.data_est_total = (self.data_est_total + add).saturating_sub(sub);
    }

    /// Estimated bytes of every entry (keys, values, per-entry overhead):
    /// exact for inserts and removes, refreshed for in-place changes by
    /// [`Self::refresh_data_step`]. O(1).
    #[inline]
    pub fn dataset_estimate(&self) -> usize {
        self.data_est_total
    }

    /// Recounts segments' data estimates round robin until about `budget`
    /// units of work (an entry, plus a collection's length) are done, so
    /// values that grew or shrank in place (HSET on an existing hash, APPEND,
    /// LPUSH...) are reflected within a few cron ticks. Returns the number
    /// of segments recounted.
    pub fn refresh_data_step(&mut self, budget: usize) -> usize {
        let n = self.segments.len();
        let (mut work, mut done) = (0usize, 0usize);
        while done < n && work < budget {
            let i = self.data_cursor % n;
            self.data_cursor = (i + 1) % n;
            let seg = &mut self.segments[i];
            let mut fresh = 0;
            for e in seg.iter_entries() {
                fresh += entry_cost(e);
                work += 1 + e.val.collection_len();
            }
            self.data_est_total = (self.data_est_total + fresh).saturating_sub(seg.data_est);
            seg.data_est = fresh;
            done += 1;
        }
        done
    }

    /// [`Self::struct_bytes`] recomputed from every segment instead of the
    /// incremental counter (O(segments)).
    pub fn struct_bytes_exact(&self) -> usize {
        self.segments
            .iter()
            .map(RawSegment::heap_bytes)
            .sum::<usize>()
            + self.segments.capacity() * std::mem::size_of::<RawSegment>()
            + self.directory.capacity() * std::mem::size_of::<u32>()
            + self.slot_counts.as_ref().map_or(0, |_| {
                std::mem::size_of::<[u32; crate::router::NUM_SLOTS]>()
            })
    }

    /// Bytes of entry arena allocated but not holding a live entry (holes
    /// left by deletes and growth slack). Inserts reuse them, so they are
    /// free memory as far as the dataset is concerned even though the
    /// allocator still counts them. O(1).
    #[inline]
    pub fn free_arena_bytes(&self) -> usize {
        (self.seg_heap_bytes - self.seg_fixed_bytes).saturating_sub(self.items * ARENA_SLOT_BYTES)
    }

    fn recompute_seg_heap_bytes(&mut self) {
        self.data_est_total = self.segments.iter().map(|s| s.data_est).sum();
        self.seg_heap_bytes = self.segments.iter().map(RawSegment::heap_bytes).sum();
        self.seg_fixed_bytes = self.segments.iter().map(RawSegment::fixed_heap_bytes).sum();
    }

    #[inline(always)]
    fn dir_index(&self, mixed_hash: u64) -> usize {
        ((mixed_hash >> SEG_SHIFT) as usize) & self.dir_mask
    }

    /// Splits or grows `segments[seg_id]` when `growth_left == 0`.
    fn split_or_grow_segment(&mut self, mut dir_idx: usize, mut seg_id: usize, mixed_hash: u64) {
        while self.segments[seg_id].growth_left == 0 {
            let seg_items = self.segments[seg_id].items;
            let seg_cap = self.segments[seg_id].capacity;
            let old_heap = self.segments[seg_id].heap_bytes();
            let old_fixed = self.segments[seg_id].fixed_heap_bytes();

            // 1. If < 50% full (dominated by DELETED tombstones), compact segment in-place.
            if seg_items * 2 < seg_cap {
                self.segments[seg_id].rebuild(seg_cap);
                self.seg_heap_bytes =
                    self.seg_heap_bytes - old_heap + self.segments[seg_id].heap_bytes();
                self.seg_fixed_bytes =
                    self.seg_fixed_bytes - old_fixed + self.segments[seg_id].fixed_heap_bytes();
                break;
            }

            // 2. If single initial segment hasn't reached SEG_CAP (1024) yet, double in-place.
            if seg_cap < SEG_CAP {
                let new_cap = (seg_cap * 2).min(SEG_CAP);
                self.segments[seg_id].rebuild(new_cap);
                self.seg_heap_bytes =
                    self.seg_heap_bytes - old_heap + self.segments[seg_id].heap_bytes();
                self.seg_fixed_bytes =
                    self.seg_fixed_bytes - old_fixed + self.segments[seg_id].fixed_heap_bytes();
                self.capacity = if self.segments.len() == 1 {
                    new_cap
                } else {
                    self.segments.len() << SEG_SHIFT
                };
                break;
            }

            // 3. Extendible Hashing Segment Split (1024-slot segment -> two 1024-slot segments)
            let d = self.segments[seg_id].local_depth;
            if d == self.global_depth {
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

            // Size each half's arena exactly: hash once, count, then move.
            let moved: Vec<(RudisEntry, u16, u64)> = self.segments[seg_id]
                .drain_entries()
                .map(|(entry, acc)| {
                    let h = mix_hash(hash_key(&entry.key));
                    (entry, acc, h)
                })
                .collect();
            let ones = moved
                .iter()
                .filter(|(_, _, h)| (h >> bit_shift) & 1 == 1)
                .count();
            seg_zero.reserve_entries_exact(moved.len() - ones);
            seg_one.reserve_entries_exact(ones);
            let old_data = self.segments[seg_id].data_est;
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
            // The halves are recounted exactly; the old figure may have lagged.
            self.data_est_total =
                self.data_est_total.saturating_sub(old_data) + seg_zero.data_est + seg_one.data_est;

            self.seg_heap_bytes =
                self.seg_heap_bytes - old_heap + seg_zero.heap_bytes() + seg_one.heap_bytes();
            self.seg_fixed_bytes = self.seg_fixed_bytes - old_fixed
                + seg_zero.fixed_heap_bytes()
                + seg_one.fixed_heap_bytes();
            self.segments[seg_id] = seg_zero;
            let new_seg_id = self.segments.len();
            self.segments.push(seg_one);
            self.capacity = self.segments.len() << SEG_SHIFT;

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

    #[inline(always)]
    pub fn find_entry(&self, key: &[u8], hash: u64) -> Option<(usize, &RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let h = mix_hash(hash);
        let dir_idx = self.dir_index(h);
        let seg_id = self.directory[dir_idx] as usize;
        let seg = &self.segments[seg_id];
        seg.find_entry(key, h)
            .map(|(local_idx, entry)| ((seg_id << GLOBAL_IDX_SHIFT) | local_idx, entry))
    }

    #[inline(always)]
    pub fn contains(&self, key: &[u8], hash: u64) -> bool {
        if self.items == 0 {
            return false;
        }
        let h = mix_hash(hash);
        let dir_idx = self.dir_index(h);
        let seg_id = self.directory[dir_idx] as usize;
        let seg = &self.segments[seg_id];
        seg.contains(key, h)
    }

    #[inline(always)]
    pub fn find_entry_mut(&mut self, key: &[u8], hash: u64) -> Option<(usize, &mut RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let h = mix_hash(hash);
        let dir_idx = self.dir_index(h);
        let seg_id = self.directory[dir_idx] as usize;
        let seg = &mut self.segments[seg_id];
        let (local_idx, _) = seg.find_entry(key, h)?;
        let entry = seg.touch_entry_mut(local_idx)?;
        Some(((seg_id << GLOBAL_IDX_SHIFT) | local_idx, entry))
    }

    #[inline(always)]
    pub fn find(&mut self, key: &[u8], hash: u64) -> Option<usize> {
        self.find_entry(key, hash).map(|(idx, _)| idx)
    }

    #[inline(always)]
    pub fn find_or_prepare_insert(&mut self, key: &[u8], hash: u64) -> (Option<usize>, usize) {
        let h = mix_hash(hash);
        let mut dir_idx = self.dir_index(h);
        let mut seg_id = self.directory[dir_idx] as usize;

        if self.segments[seg_id].growth_left == 0 {
            if let Some((local_idx, _)) = self.segments[seg_id].find_entry(key, h) {
                let global_idx = (seg_id << GLOBAL_IDX_SHIFT) | local_idx;
                return (Some(global_idx), global_idx);
            }
            self.split_or_grow_segment(dir_idx, seg_id, h);
            dir_idx = self.dir_index(h);
            seg_id = self.directory[dir_idx] as usize;
        }

        let (existing, local_idx) = self.segments[seg_id].find_or_prepare_insert_raw(key, h);
        let base = seg_id << GLOBAL_IDX_SHIFT;
        (existing.map(|i| base | i), base | local_idx)
    }

    #[inline(always)]
    pub fn is_rehashing(&self) -> bool {
        false
    }

    #[inline(always)]
    pub fn migrate_key_if_in_old(&mut self, _key: &[u8], _hash: u64) {}

    #[inline(always)]
    pub fn rehash_step(&mut self, _n: usize) -> bool {
        false
    }

    #[inline(always)]
    pub fn finish_rehash(&mut self) {}

    pub fn insert(&mut self, entry: RudisEntry) -> Option<RudisEntry> {
        let h = hash_key(&entry.key);
        let (existing, global_idx) = self.find_or_prepare_insert(&entry.key, h);
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;

        let cost = entry_cost(&entry);
        if existing.is_some() {
            let old = self.segments[seg_id].replace_at(local_idx, entry);
            let old_cost = old.as_ref().map_or(0, entry_cost);
            self.adjust_data(seg_id, cost, old_cost);
            old
        } else {
            if let Some(counts) = self.slot_counts.as_mut() {
                let slot = crate::router::key_slot(&entry.key) as usize;
                counts[slot] += 1;
            }
            self.seg_heap_bytes += self.segments[seg_id].insert_at(entry, mix_hash(h), local_idx);
            self.adjust_data(seg_id, cost, 0);
            self.items += 1;
            None
        }
    }

    #[inline(always)]
    pub fn insert_prepared(&mut self, entry: RudisEntry, hash: u64, global_idx: usize) {
        if let Some(counts) = self.slot_counts.as_mut() {
            let slot = crate::router::key_slot(&entry.key) as usize;
            counts[slot] += 1;
        }
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        let cost = entry_cost(&entry);
        self.seg_heap_bytes += self.segments[seg_id].insert_at(entry, mix_hash(hash), local_idx);
        self.adjust_data(seg_id, cost, 0);
        self.items += 1;
    }

    #[inline(always)]
    pub fn remove_key(&mut self, key: &[u8], hash: u64) -> Option<RudisEntry> {
        if self.items == 0 {
            return None;
        }
        let (idx, _) = self.find_entry(key, hash)?;
        Some(self.remove_present(idx))
    }

    #[inline(always)]
    pub fn remove(&mut self, global_idx: usize) -> Option<RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        let (entry, freed) = self.segments.get_mut(seg_id)?.remove(local_idx)?;
        self.seg_heap_bytes -= freed;
        self.adjust_data(seg_id, 0, entry_cost(&entry));
        self.items -= 1;
        crate::hot_cache::invalidate_hash(hash_key(&entry.key));
        if let Some(counts) = self.slot_counts.as_mut() {
            let slot = crate::router::key_slot(&entry.key) as usize;
            counts[slot] = counts[slot].saturating_sub(1);
        }
        Some(entry)
    }

    #[inline(always)]
    pub fn remove_present(&mut self, global_idx: usize) -> RudisEntry {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        let (entry, freed) = self.segments[seg_id].remove_present(local_idx);
        self.seg_heap_bytes -= freed;
        self.adjust_data(seg_id, 0, entry_cost(&entry));
        self.items -= 1;
        crate::hot_cache::invalidate_hash(hash_key(&entry.key));
        if let Some(counts) = self.slot_counts.as_mut() {
            let slot = crate::router::key_slot(&entry.key) as usize;
            counts[slot] = counts[slot].saturating_sub(1);
        }
        entry
    }

    /// Number of entries in `slot` (including any not-yet-reaped expired keys),
    /// populating `slot_counts` lazily on first cluster-slot query.
    pub fn slot_count(&mut self, slot: u16) -> u32 {
        let counts = self.slot_counts.get_or_insert_with(|| {
            let mut boxed: Box<[u32; crate::router::NUM_SLOTS]> =
                vec![0u32; crate::router::NUM_SLOTS]
                    .into_boxed_slice()
                    .try_into()
                    .unwrap();
            for seg in &self.segments {
                for entry in seg.iter_entries() {
                    boxed[crate::router::key_slot(&entry.key) as usize] += 1;
                }
            }
            boxed
        });
        counts[slot as usize]
    }

    #[inline(always)]
    pub fn get_slot(&self, global_idx: usize) -> Option<&RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments.get(seg_id)?.slot_entry(local_idx)
    }

    /// Like [`Self::get_slot_mut`] but leaves `last_access` alone, for
    /// internal representation changes that aren't client accesses.
    #[inline(always)]
    pub fn get_slot_mut_no_touch(&mut self, global_idx: usize) -> Option<&mut RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments.get_mut(seg_id)?.slot_entry_mut(local_idx)
    }

    #[inline(always)]
    pub fn get_slot_mut(&mut self, global_idx: usize) -> Option<&mut RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments.get_mut(seg_id)?.touch_entry_mut(local_idx)
    }

    #[inline(always)]
    pub fn touch_slot(&mut self, global_idx: usize) {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        if let Some(seg) = self.segments.get_mut(seg_id)
            && let Some(acc) = seg.slot_access_mut(local_idx)
        {
            *acc = access_word_touched(*acc);
        }
    }

    #[inline(always)]
    pub fn get_slot_last_access(&self, global_idx: usize) -> u16 {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments
            .get(seg_id)
            .and_then(|s| s.slot_access(local_idx))
            .unwrap_or(0)
    }

    pub fn set_slot_last_access(&mut self, global_idx: usize, access: u16) {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        if let Some(seg) = self.segments.get_mut(seg_id)
            && let Some(a) = seg.slot_access_mut(local_idx)
        {
            *a = access;
        }
    }

    #[cfg(test)]
    pub fn check_invariants(&self) {
        for seg in &self.segments {
            seg.check_invariants();
        }
        assert_eq!(
            self.segments.iter().map(|s| s.items).sum::<usize>(),
            self.items
        );
    }

    #[inline]
    pub fn entries(&self) -> impl Iterator<Item = &RudisEntry> {
        self.segments.iter().flat_map(|s| s.iter_entries())
    }

    pub fn layout_epoch(&self) -> u64 {
        self.layout_epoch
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn segment_entries(&self, seg: usize) -> impl Iterator<Item = &RudisEntry> {
        self.segments
            .get(seg)
            .into_iter()
            .flat_map(|s| s.iter_entries())
    }

    /// The directory pattern `(local depth, low directory bits)` that every
    /// key of segment `seg` matches (extendible hashing), or `None` if the
    /// segment is empty. A split only refines patterns, so a key whose bits
    /// match a pattern keeps matching it until the table is renumbered.
    pub fn segment_pattern(&self, seg: usize) -> Option<(u8, u64)> {
        let s = self.segments.get(seg)?;
        let entry = s.iter_entries().next()?;
        let d = s.local_depth;
        Some((d, key_dir_bits(&entry.key) & dir_bits_mask(d)))
    }

    #[inline]
    pub fn entries_mut(&mut self) -> impl Iterator<Item = &mut RudisEntry> {
        self.segments.iter_mut().flat_map(|s| s.iter_entries_mut())
    }

    #[inline]
    pub fn enumerate_slots(&self) -> impl Iterator<Item = (usize, Option<&RudisEntry>)> {
        self.segments.iter().enumerate().flat_map(|(seg_id, seg)| {
            let base = seg_id << GLOBAL_IDX_SHIFT;
            (0..seg.slot_count())
                .map(move |local_idx| (base | local_idx, seg.slot_entry(local_idx)))
        })
    }

    #[inline]
    pub fn has_deleted(&self) -> bool {
        self.segments.iter().any(|s| s.ctrl.contains(&DELETED))
    }

    #[inline]
    pub fn ctrl_bytes(&self) -> usize {
        self.segments.iter().map(|s| s.ctrl.len()).sum::<usize>()
            + self.directory.len() * std::mem::size_of::<u32>()
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.items
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.items == 0
    }

    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[inline(always)]
    pub fn cursor_bound(&self) -> usize {
        if self.segments.len() == 1 {
            self.segments[0].slot_count()
        } else {
            self.segments.len() * (SEG_CAP + STASH_CAP)
        }
    }

    #[inline(always)]
    pub fn cursor_to_global_idx(&self, cursor: usize) -> usize {
        if self.segments.len() == 1 {
            cursor
        } else {
            let stride = SEG_CAP + STASH_CAP;
            let seg_id = cursor / stride;
            let local_idx = cursor % stride;
            (seg_id << GLOBAL_IDX_SHIFT) | local_idx
        }
    }

    /// Scans live entries matching `pattern`, stopping after `limit` visited
    /// entries when `limit > 0`. Returns `(matched_keys, truncated)`.
    pub fn keys_matching_bounded(&self, pattern: &[u8], limit: usize) -> (Vec<Bytes>, bool) {
        let mut res = Vec::new();
        let mut scanned = 0usize;
        for seg in &self.segments {
            if Self::is_hole(seg) {
                continue;
            }
            for entry in seg.iter_entries() {
                if limit > 0 && scanned >= limit {
                    return (res, true);
                }
                scanned += 1;
                if !crate::asm::is_importing_key(&entry.key)
                    && crate::pubsub::glob_match(pattern, &entry.key)
                {
                    res.push(entry.key.to_bytes());
                }
            }
        }
        (res, false)
    }

    /// Scans live entries matching `pattern`, honoring the global
    /// `max-keys-scan-limit` budget guard and incrementing
    /// `KEYS_SCAN_GUARD_TRIPS` when the scan is capped.
    pub fn keys_matching(&self, pattern: &[u8]) -> Vec<Bytes> {
        let limit = crate::connection::max_keys_scan_limit();
        let (res, truncated) = self.keys_matching_bounded(pattern, limit);
        if truncated {
            crate::connection::KEYS_SCAN_GUARD_TRIPS
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }

    #[inline(always)]
    pub fn clear(&mut self) {
        let seg = RawSegment::new(64, 0);
        self.layout_epoch += 1;
        self.segments.clear();
        self.segments.push(seg);
        self.segments.shrink_to_fit();
        self.directory.clear();
        self.directory.push(0);
        self.directory.shrink_to_fit();
        self.global_depth = 0;
        self.dir_mask = 0;
        self.capacity = 64;
        self.items = 0;
        self.slot_counts = None;
        self.recompute_seg_heap_bytes();
        crate::hot_cache::invalidate_all();
    }

    pub fn defrag(&mut self) -> usize {
        let before_cap = self.capacity;
        let optimal_cap = (self.items * 2).next_power_of_two().max(64);
        let has_del = self.has_deleted();

        if optimal_cap <= SEG_CAP
            && (self.segments.len() > 1 || optimal_cap < before_cap || has_del)
        {
            let target_cap = optimal_cap.clamp(64, SEG_CAP);
            let mut single = RawSegment::new(target_cap, 0);
            single.data_est = self.segments.iter().map(|s| s.data_est).sum();
            single.reserve_entries_exact(self.items);
            for seg in &mut self.segments {
                for (entry, access) in seg.drain_entries() {
                    let h = mix_hash(hash_key(&entry.key));
                    single.insert_migrated(entry, h, access);
                }
            }
            self.layout_epoch += 1;
            self.segments.clear();
            self.segments.push(single);
            self.directory.clear();
            self.directory.push(0);
            self.global_depth = 0;
            self.dir_mask = 0;
            self.capacity = target_cap;
            self.recompute_seg_heap_bytes();
            before_cap.saturating_sub(self.capacity)
        } else if has_del {
            for seg in &mut self.segments {
                if seg.ctrl.contains(&DELETED) {
                    let cap = seg.capacity;
                    seg.rebuild(cap);
                }
            }
            self.recompute_seg_heap_bytes();
            0
        } else {
            0
        }
    }

    /// Whether `seg` is a hole left by [`RudisFlatTable::shrink_step`]: an
    /// empty placeholder no directory entry points to.
    #[inline]
    pub(super) fn is_hole(seg: &RawSegment) -> bool {
        seg.local_depth == HOLE_DEPTH
    }

    /// Undoes segment splits after mass deletes, a bounded amount of work at
    /// a time (meant for a periodic tick): merges up to `max_merges` pairs of
    /// buddy segments whose combined live entries fit comfortably in one
    /// segment, then halves the directory while no segment needs its full
    /// depth. Returns the number of merges.
    ///
    /// The merged segment takes the higher of the two ids and the lower one
    /// becomes a tiny hole, so a positional SCAN cursor that already passed
    /// the lower id still meets the moved entries. Holes are compacted away
    /// once they make up most of the segment vector. Bumps `layout_epoch`
    /// whenever entries move between segments.
    pub fn shrink_step(&mut self, max_merges: usize) -> usize {
        if self.segments.len() <= 1 || max_merges == 0 {
            return 0;
        }
        let mut merges = 0;
        let mut i = 0;
        while i < self.directory.len() && merges < max_merges {
            let a = self.directory[i] as usize;
            let d = self.segments[a].local_depth;
            // Visit each pair from the half whose bit d-1 is clear.
            if d == 0 || i & (1usize << (d - 1)) != 0 {
                i += 1;
                continue;
            }
            let pattern = i & ((1usize << d) - 1);
            let b = self.directory[pattern | (1usize << (d - 1))] as usize;
            if b != a
                && self.segments[b].local_depth == d
                && self.segments[a].items + self.segments[b].items <= MERGE_MAX_ITEMS
            {
                self.merge_buddies(a, b, d, pattern & ((1usize << (d - 1)) - 1));
                merges += 1;
            }
            i += 1;
        }
        if merges > 0 {
            self.layout_epoch += 1;
            self.shrink_directory();
            let holes = self.segments.iter().filter(|s| Self::is_hole(s)).count();
            if holes * 2 >= self.segments.len() {
                self.compact_holes();
            }
            self.recompute_seg_heap_bytes();
            let live =
                self.segments.len() - self.segments.iter().filter(|s| Self::is_hole(s)).count();
            self.capacity = if self.segments.len() == 1 {
                self.segments[0].capacity
            } else {
                live << SEG_SHIFT
            };
        }
        merges
    }

    /// Merges buddy segments `a` and `b` (both at local depth `d`) into one
    /// at depth `d - 1`, repointing every directory entry whose low `d - 1`
    /// bits equal `pattern`.
    fn merge_buddies(&mut self, a: usize, b: usize, d: u8, pattern: usize) {
        let (keep, hole) = if a > b { (a, b) } else { (b, a) };
        let mut merged = RawSegment::new(SEG_CAP, d - 1);
        merged.data_est = self.segments[a].data_est + self.segments[b].data_est;
        merged.reserve_entries_exact(self.segments[a].items + self.segments[b].items);
        for id in [hole, keep] {
            for (entry, access) in self.segments[id].drain_entries() {
                let h = mix_hash(hash_key(&entry.key));
                merged.insert_migrated(entry, h, access);
            }
        }
        self.segments[keep] = merged;
        let mut placeholder = RawSegment::new(GROUP_SIZE, 0);
        placeholder.local_depth = HOLE_DEPTH;
        self.segments[hole] = placeholder;
        let low_mask = (1usize << (d - 1)) - 1;
        for (j, slot) in self.directory.iter_mut().enumerate() {
            if j & low_mask == pattern {
                *slot = keep as u32;
            }
        }
    }

    /// Halves the directory while every segment's local depth is below the
    /// global depth (each segment then appears in both halves).
    fn shrink_directory(&mut self) {
        while self.global_depth > 0 {
            let max_depth = self
                .directory
                .iter()
                .map(|&s| self.segments[s as usize].local_depth)
                .max()
                .unwrap_or(0);
            if max_depth >= self.global_depth {
                break;
            }
            let half = self.directory.len() / 2;
            self.directory.truncate(half);
            self.directory.shrink_to_fit();
            self.global_depth -= 1;
            self.dir_mask = self.directory.len() - 1;
        }
    }

    /// Drops hole segments and renumbers the rest (directory included).
    fn compact_holes(&mut self) {
        let mut remap = vec![u32::MAX; self.segments.len()];
        let mut kept = Vec::with_capacity(self.segments.len());
        for (old_id, seg) in std::mem::take(&mut self.segments).into_iter().enumerate() {
            if !Self::is_hole(&seg) {
                remap[old_id] = kept.len() as u32;
                kept.push(seg);
            }
        }
        kept.shrink_to_fit();
        self.segments = kept;
        for slot in &mut self.directory {
            *slot = remap[*slot as usize];
        }
        self.layout_epoch += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_flat_table_keys_matching_budget_guard() {
        static TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
        let _guard = TEST_LOCK.lock();

        let prev = crate::connection::max_keys_scan_limit();
        let mut table = RudisFlatTable::new(64);
        for i in 0..20 {
            let k = Bytes::from(format!("user:{i}"));
            let entry =
                RudisEntry::new(CompactKey::new(&k), RudisValue::Int(i as i64), Expiry::NONE);
            table.insert(entry);
        }

        // Unlimited (limit = 0): returns all 20 keys, not truncated.
        let (all, truncated) = table.keys_matching_bounded(b"user:*", 0);
        assert_eq!(all.len(), 20);
        assert!(!truncated);

        // Bounded (limit = 7): stops after scanning 7 entries and reports truncated.
        let (capped, truncated) = table.keys_matching_bounded(b"user:*", 7);
        assert_eq!(capped.len(), 7);
        assert!(truncated);

        // Via global config + keys_matching(): increments KEYS_SCAN_GUARD_TRIPS.
        let trips_before = crate::connection::keys_scan_guard_trips();
        crate::connection::set_max_keys_scan_limit(5);
        let matched = table.keys_matching(b"user:*");
        assert_eq!(matched.len(), 5);
        assert_eq!(crate::connection::keys_scan_guard_trips(), trips_before + 1);

        crate::connection::set_max_keys_scan_limit(prev);
    }
}
