//! Fork-less copy-on-write snapshot images (`AofImage`, sync/save/migration steps) and keysize stats.

use super::*;

/// "Now" for one serialization step: expiries are written as absolute unix
/// milliseconds.
pub(super) struct RdbClock {
    pub(super) now: std::time::Instant,
    /// Wall-clock time at `now`, for [`crate::table::instant_to_unix_ms`].
    pub(super) unix: std::time::Duration,
    /// Write keys that already expired too, like Redis: a master with a
    /// replication history has not told its replicas about them yet, and
    /// after a restart it propagates their deletion (see
    /// `replication::propagate_expired_on_load`).
    pub(super) keep_expired: bool,
}

impl RdbClock {
    pub(super) fn now(port: u16) -> Self {
        let (now, unix) = crate::clock::now_pair();
        RdbClock {
            keep_expired: crate::replication::snapshots_keep_expired(port),
            now,
            unix,
        }
    }
}

/// How long one step of a snapshot image (see [`AofImage::step`]) may hold
/// the shard.
pub(crate) const RDB_SAVE_STEP: std::time::Duration = std::time::Duration::from_millis(1);

/// Directory patterns (see [`crate::table::RudisFlatTable::segment_pattern`])
/// of the segments an [`AofImage`] walk has written. Keys matching one were
/// already written: Redis and Valkey refuse an RDB with a key twice, so a
/// segment split off a written one (or, after a renumbering, any such key)
/// is skipped.
#[derive(Default)]
pub(super) struct WrittenPatterns {
    patterns: std::collections::HashSet<(u8, u64)>,
    /// Bit `d` set: some pattern has depth `d`.
    depths: u128,
}

impl WrittenPatterns {
    pub(super) fn insert(&mut self, depth: u8, bits: u64) {
        self.patterns.insert((depth, bits));
        self.depths |= 1u128 << depth.min(127);
    }

    /// Whether directory bits `bits`, known to depth `max_depth`, match a
    /// written pattern.
    pub(super) fn covers(&self, max_depth: u8, bits: u64) -> bool {
        (0..=max_depth.min(127)).any(|d| {
            self.depths & (1u128 << d) != 0
                && self
                    .patterns
                    .contains(&(d, bits & crate::table::dir_bits_mask(d)))
        })
    }
}

/// A tiered record's value payload read from `tm` (see
/// [`ShardDb::read_tiered_payload`]).
pub(super) fn read_tiered_payload_from(
    tm: &crate::tiering::ShardTierManager,
    ptr: crate::table::TieredPointer,
) -> Option<Vec<u8>> {
    let (_, raw) = tm.read_ptr_sync(ptr).ok()?;
    (raw.first() == Some(&ptr.value_type)).then_some(raw)
}

/// A tiered value read back from `tm` and decoded (see
/// [`ShardDb::hydrate_tiered`]).
fn hydrate_tiered_from(
    tm: &crate::tiering::ShardTierManager,
    ptr: crate::table::TieredPointer,
) -> Option<crate::table::RudisValue> {
    let raw = read_tiered_payload_from(tm, ptr)?;
    let (val, used) = crate::table::RudisTable::deserialize_val_payload(&raw).ok()?;
    (used == raw.len()).then_some(val)
}

/// An extended structure an AOF image writes on its own (see
/// [`ShardDb::ext_item_keys`]).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ExtKind {
    Json,
    Bloom,
    Vector,
    Cuckoo,
    Cms,
    Topk,
}

/// A point-in-time RDB image of a shard, built a few table segments at a
/// time between commands: the base of an AOF rewrite (the AOF tail written
/// since its start follows it), like the image Redis's forked child writes.
///
/// Every DB is walked segment by segment, then the larger extended
/// structures (JSON documents, probabilistic structures, vector indexes,
/// [`ExtKind`]) one at a time; the function libraries and the rest of the
/// extended state are taken when it starts. To keep the image as of the
/// start, the first write to a key not written yet first writes the key's
/// unchanged state ([`before_write`]), and the walk skips it later. Writes
/// that are idempotent (SET, DEL, PEXPIREAT...) need no hook: the image
/// then holds their result, which the AOF tail repeats harmlessly.
pub struct AofImage {
    /// Which of SAVE (0) or the AOF rewrite (1) this image counts its keys
    /// for (see `asm::snapshot_counts`): keys of slots being trimmed are
    /// left out.
    stats: Option<usize>,
    /// One walk per DB that had keys at the start, in DB order.
    walks: Vec<DbWalk>,
    /// The walk in progress.
    cur: usize,
    /// Extended structures not written yet, in order.
    ext_pending: std::collections::VecDeque<(ExtKind, bytes::Bytes)>,
    /// Their keys, for [`before_write`].
    ext_keys: std::collections::HashSet<bytes::Bytes>,
    /// Extended structures written early (by [`before_write`]).
    ext_done: std::collections::HashSet<(ExtKind, bytes::Bytes)>,
    buf: Vec<u8>,
    /// The DB the last `SELECTDB` in the image selected.
    selected_db: usize,
    /// Hash field deadlines of DBs other than 0 (each after its
    /// `SELECTDB`), then the rest of the extended state, as of the start:
    /// written last, as a snapshot writes them (loading a hash after its
    /// field deadlines would drop them).
    deferred_dbs: Vec<u8>,
    deferred_ext: Vec<u8>,
    done: bool,
    /// The shard's port (for its snapshot clock) and tier, to read spilled
    /// values back where only a table is at hand ([`before_write_table`]).
    port: u16,
    tier: Option<std::rc::Rc<crate::tiering::ShardTierManager>>,
    /// Why the image can no longer be trusted (e.g. SWAPDB, a spilled value
    /// that can't be read back): the rewrite then falls back to a blocking
    /// pass.
    poisoned: Option<String>,
    /// A shard's part of a multi-shard RDB (a full sync): no file header
    /// and no `OP_EOF`, like [`ShardDb::save_rdb_chunk`]'s output.
    chunk: bool,
    /// A slot migration's image ([`AofImage::start_migration`]): the
    /// migrating slots, as a bit set. The image then holds `RESTORE` (and
    /// `CLUSTER SYNCSLOTS EXT`) commands for their keys, not RDB records.
    migration: Option<Box<[u64; 256]>>,
    /// Keys written so far (a migration paces its sends by them).
    pub(crate) written_keys: u64,
    /// At most one key per step (a migration paced by
    /// `rdb-key-save-delay`, whose keys go out one at a time).
    one_key_steps: bool,
    /// A buffer handed back once its piece was sent (see
    /// [`Self::give_buffer`]), reused for the next piece.
    spare: Option<Vec<u8>>,
    /// This full-sync image's share of [`SYNC_IMAGE_BYTES`].
    held: SyncImageHeld,
}

/// Bytes of replication buffers: the shards' full-sync images (their
/// buffers, pre-images included), pieces in flight to a replica, and
/// replicas' output buffers. Like Redis's replication buffers, they don't
/// count toward maxmemory: [`crate::tiering::TieringStats::real_used_total`] leaves them
/// out, so a replica attaching to a master at its limit doesn't make it
/// evict.
pub static SYNC_IMAGE_BYTES: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Held by unit tests that build full-sync images, which all move the
/// process-wide [`SYNC_IMAGE_BYTES`] some of them assert on.
#[cfg(test)]
pub(crate) static SYNC_IMAGE_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// A share of [`SYNC_IMAGE_BYTES`] (an image's buffers, or a piece in
/// flight to the replica), given back when dropped.
#[derive(Default)]
pub struct SyncImageHeld(i64);

impl SyncImageHeld {
    pub fn set(&mut self, bytes: i64) {
        // Usually unchanged (a replica's buffer between growths): skip the
        // write to the counter every shard shares.
        if bytes != self.0 {
            SYNC_IMAGE_BYTES.fetch_add(bytes - self.0, Ordering::Relaxed);
            self.0 = bytes;
        }
    }
}

impl Drop for SyncImageHeld {
    fn drop(&mut self) {
        self.set(0);
    }
}

/// Initial buffer of a full-sync image: about one piece
/// (`SYNC_IMAGE_PIECE_BYTES`) rather than the 8 MB a rewrite image starts
/// with, since a master holds one per shard while a sync runs.
const SYNC_IMAGE_BUF: usize = (1 << 20) + (256 << 10);

/// An [`AofImage`]'s walk over one DB's table.
struct DbWalk {
    /// The database its keys were in when the image started (what the
    /// image writes them under).
    db_idx: usize,
    /// Where that table is now: SWAPDB moves it (see [`images_swap_dbs`]).
    src: usize,
    epoch: u64,
    seg: usize,
    written: WrittenPatterns,
    /// Keys written out of order (by [`before_write`]): skipped.
    skip: std::collections::HashSet<bytes::Bytes>,
    done: bool,
}

impl AofImage {
    /// Starts an image of `db` as of now: the RDB header (with the function
    /// libraries) and what is written last (see [`Self::finish`]).
    pub fn start(db: &ShardDb) -> Result<Self, TieredReadError> {
        Self::start_inner(db, false)
    }

    /// [`Self::start`] for one shard's part of a multi-shard RDB: it starts
    /// and ends with DB 0 selected, and the caller writes the file header,
    /// `OP_EOF` and checksum around the parts.
    pub fn start_chunk(db: &ShardDb) -> Result<Self, TieredReadError> {
        Self::start_inner(db, true)
    }

    /// A slot migration's image of this shard's keys of `ranges` (DB 0, the
    /// only one in cluster mode), as of now: `RESTORE ... REPLACE [ABSTTL]`
    /// per key and `CLUSTER SYNCSLOTS EXT` per extended structure, built a
    /// step at a time like the other images and kept point-in-time by the
    /// same write hooks.
    pub fn start_migration(db: &ShardDb, ranges: &[(u16, u16)]) -> Self {
        let mut set = Box::new([0u64; 256]);
        for &(lo, hi) in ranges {
            for slot in lo..=hi.min(16383) {
                set[slot as usize >> 6] |= 1 << (slot & 63);
            }
        }
        let mut walks = Vec::new();
        if let Some(table) = db.table_for_db(0)
            && !table.is_empty()
        {
            walks.push(DbWalk {
                db_idx: 0,
                src: 0,
                epoch: table.layout_epoch(),
                seg: 0,
                written: WrittenPatterns::default(),
                skip: Default::default(),
                done: false,
            });
        }
        let ext_pending: std::collections::VecDeque<_> = db
            .ext_item_keys()
            .into_iter()
            .filter(|(_, k)| in_slot_set(&set, k))
            .collect();
        let ext_keys = ext_pending.iter().map(|(_, k)| k.clone()).collect();
        let mut img = AofImage {
            stats: None,
            walks,
            cur: 0,
            ext_pending,
            ext_keys,
            ext_done: Default::default(),
            buf: Vec::with_capacity(SYNC_IMAGE_BUF),
            selected_db: 0,
            deferred_dbs: Vec::new(),
            deferred_ext: Vec::new(),
            done: false,
            port: db.port,
            tier: db.tier_manager.clone(),
            poisoned: None,
            chunk: true,
            migration: Some(set),
            written_keys: 0,
            one_key_steps: false,
            spare: None,
            held: SyncImageHeld::default(),
        };
        img.report_held();
        img
    }

    /// Writes `entry` into `buf`: an RDB record, or for a migration image
    /// (`migration`) a `RESTORE` command if its slot migrates. Returns
    /// whether it wrote one.
    fn write_entry(
        migration: Option<&[u64; 256]>,
        table: &crate::table::RudisTable,
        entry: &crate::table::RudisEntry,
        clock: &RdbClock,
        buf: &mut Vec<u8>,
        hydrate: impl FnOnce(crate::table::TieredPointer) -> Option<crate::table::RudisValue>,
    ) -> Result<bool, TieredReadError> {
        let Some(set) = migration else {
            ShardDb::save_rdb_entry_with(entry, clock, buf, hydrate)?;
            return Ok(true);
        };
        if !in_slot_set(set, &entry.key) {
            return Ok(false);
        }
        if entry.expire_at().is_some_and(|exp| exp <= clock.now) {
            return Ok(false);
        }
        let hydrated = match &entry.val {
            crate::table::RudisValue::Tiered(ptr) => match hydrate(**ptr) {
                Some(val) => Some(val),
                None => {
                    return Err(TieredReadError {
                        key: bytes::Bytes::copy_from_slice(&entry.key),
                    });
                }
            },
            _ => None,
        };
        let val = hydrated.as_ref().unwrap_or(&entry.val);
        let Some(payload) = table.dump_entry_value(&entry.key, val) else {
            return Ok(false);
        };
        let expire = entry
            .expire_at()
            .map(|exp| crate::table::instant_to_unix_ms(exp, clock.now, clock.unix));
        let ttl = expire.unwrap_or(0).to_string();
        let mut args: Vec<&[u8]> =
            vec![b"RESTORE", &entry.key, ttl.as_bytes(), &payload, b"REPLACE"];
        if expire.is_some() {
            args.push(b"ABSTTL");
        }
        crate::connection::write_resp_command(buf, &args);
        Ok(true)
    }

    /// Writes extended structure `key`'s `records` (from
    /// [`ShardDb::save_ext_item`]) into the image.
    fn write_ext(&mut self, key: &[u8], records: &[u8]) {
        if records.is_empty() {
            return;
        }
        if self.migration.is_some() {
            self.buf
                .extend_from_slice(&crate::asm::syncslots(&[b"EXT", key, records]));
        } else {
            crate::redis_rdb::write_ext_aux(&mut self.buf, records);
        }
    }

    fn start_inner(db: &ShardDb, chunk: bool) -> Result<Self, TieredReadError> {
        let mut buf = Vec::with_capacity(if chunk {
            SYNC_IMAGE_BUF
        } else {
            RDB_FLUSH_BYTES * 2
        });
        if !chunk {
            crate::redis_rdb::write_file_header(&mut buf, db.total_used_memory() as u64);
        }
        let clock = RdbClock::now(db.port);
        let mut walks = Vec::new();
        let mut deferred_dbs = Vec::new();
        for db_idx in 0..db.max_db_len() {
            let Some(table) = db.table_for_db(db_idx) else {
                continue;
            };
            if !table.is_empty() {
                walks.push(DbWalk {
                    db_idx,
                    src: db_idx,
                    epoch: table.layout_epoch(),
                    seg: 0,
                    written: WrittenPatterns::default(),
                    skip: Default::default(),
                    done: false,
                });
            }
            if db_idx != 0 && !table.hash_field_expires.is_empty() {
                crate::redis_rdb::write_selectdb(&mut deferred_dbs, db_idx);
                let mut records = Vec::new();
                ShardDb::write_hash_field_expires_legacy(
                    &table.hash_field_expires,
                    &clock,
                    &mut records,
                );
                crate::redis_rdb::write_ext_aux(&mut deferred_dbs, &records);
            }
        }
        let mut records = Vec::new();
        db.save_extended_small_records(&mut records);
        let mut deferred_ext = Vec::new();
        crate::redis_rdb::write_ext_aux(&mut deferred_ext, &records);
        let ext_pending: std::collections::VecDeque<_> = db.ext_item_keys().into();
        let ext_keys = ext_pending.iter().map(|(_, k)| k.clone()).collect();
        Ok(AofImage {
            stats: None,
            walks,
            cur: 0,
            ext_pending,
            ext_keys,
            ext_done: Default::default(),
            buf,
            selected_db: if chunk { usize::MAX } else { 0 },
            deferred_dbs,
            deferred_ext,
            done: false,
            port: db.port,
            tier: db.tier_manager.clone(),
            poisoned: None,
            chunk,
            migration: None,
            written_keys: 0,
            one_key_steps: false,
            spare: None,
            held: SyncImageHeld::default(),
        })
        .map(|mut img| {
            img.report_held();
            img
        })
    }

    /// Updates a full-sync image's share of [`SYNC_IMAGE_BYTES`].
    fn report_held(&mut self) {
        if self.chunk {
            let bytes = self.buf.capacity() + self.spare.as_ref().map_or(0, Vec::capacity);
            self.held.set(bytes as i64);
        }
    }

    /// Hands back the buffer of a piece [`Self::step`] returned, once sent,
    /// to hold the next piece: a full sync's pieces are sent from another
    /// thread, and freeing them there skews the per-thread memory counts
    /// eviction reads.
    pub fn give_buffer(&mut self, buf: Vec<u8>) {
        if buf.capacity() > 0 {
            self.spare = Some(buf);
            self.report_held();
        }
    }

    fn select(&mut self, db_idx: usize) {
        // Slot-migration images carry RESP commands (RESTORE / SYNCSLOTS),
        // never raw RDB opcodes like SELECTDB.
        if self.migration.is_none() && self.selected_db != db_idx {
            crate::redis_rdb::write_selectdb(&mut self.buf, db_idx);
            self.selected_db = db_idx;
        }
    }

    /// Writes more of the image (at least one segment or structure, then
    /// until `budget` has passed or `flush_bytes` are buffered). Returns the
    /// bytes to write out once that many are buffered, and whether all but
    /// [`Self::finish`]'s part is written.
    pub fn step(
        &mut self,
        db: &ShardDb,
        budget: Duration,
        flush_bytes: usize,
    ) -> Result<(Option<Vec<u8>>, bool), String> {
        if let Some(why) = &self.poisoned {
            return Err(why.clone());
        }
        let clock = RdbClock::now(db.port);
        let mut first = true;
        while !self.done
            && (first || (clock.now.elapsed() < budget && self.buf.len() < flush_bytes))
        {
            first = false;
            if self.cur < self.walks.len() {
                // No deadline for an unbounded budget (a one-pass rewrite).
                let deadline = clock.now.checked_add(budget);
                self.step_walk(db, &clock, deadline)
                    .map_err(|e| e.to_string())?;
            } else if let Some((kind, key)) = self.ext_pending.pop_front() {
                if !self.ext_done.remove(&(kind, key.clone())) {
                    let mut records = Vec::new();
                    db.save_ext_item(kind, &key, &mut records);
                    self.write_ext(&key, &records);
                }
            } else {
                self.done = true;
            }
        }
        let piece = (self.buf.len() >= flush_bytes).then(|| {
            let next = match self.spare.take() {
                Some(mut b) => {
                    b.clear();
                    b
                }
                None if self.chunk => Vec::with_capacity(SYNC_IMAGE_BUF),
                None => Vec::with_capacity(RDB_FLUSH_BYTES * 2),
            };
            if self.chunk && self.migration.is_none() {
                // Re-emit SELECTDB on the next piece so pieces from different
                // shards can be interleaved on the wire in parallel full sync.
                self.selected_db = usize::MAX;
            }
            std::mem::replace(&mut self.buf, next)
        });
        self.report_held();
        Ok((piece, self.done))
    }

    /// Writes one segment of the current DB walk (or, if its table was
    /// renumbered, all its keys not written yet).
    fn step_walk(
        &mut self,
        db: &ShardDb,
        clock: &RdbClock,
        deadline: Option<std::time::Instant>,
    ) -> Result<(), TieredReadError> {
        let w = &self.walks[self.cur];
        let db_idx = w.db_idx;
        let Some(table) = db.table_for_db(w.src) else {
            self.walks[self.cur].done = true;
            self.cur += 1;
            return Ok(());
        };
        self.select(db_idx);
        let w = &mut self.walks[self.cur];
        if table.layout_epoch() != w.epoch {
            // Renumbered (FLUSHDB / FLUSHALL, collapsing defrag): what is
            // left is small; write the keys no written segment covered.
            for entry in table.entries() {
                let bits = crate::table::key_dir_bits(&entry.key);
                if !w.written.covers(u8::MAX, bits) && !w.skip.contains(&entry.key[..]) {
                    if crate::asm::trimming_any() && crate::asm::is_trimming_key(&entry.key) {
                        crate::asm::snapshot_count(self.stats, false);
                        continue;
                    }
                    if Self::write_entry(
                        self.migration.as_deref(),
                        table,
                        entry,
                        clock,
                        &mut self.buf,
                        |ptr| db.hydrate_tiered(ptr),
                    )? {
                        crate::asm::snapshot_count(self.stats, true);
                        self.written_keys += 1;
                    }
                }
            }
            w.done = true;
        } else if w.seg < table.segment_count() {
            if let Some((depth, bits)) = table.segment_pattern(w.seg) {
                let mut written = 0usize;
                // Entries this step went past (written, or left out as
                // trimmed or, in a migration image, of another slot).
                let mut passed = 0usize;
                let mut paused = false;
                if !w.written.covers(depth, bits) {
                    for entry in table.segment_entries(w.seg) {
                        if w.skip.contains(&entry.key[..]) {
                            continue;
                        }
                        // A spilled value is read back from disk, on this
                        // thread: past the step's budget, stop at one and
                        // finish the segment in a later step.
                        if written > 0
                            && (self.one_key_steps
                                || (matches!(entry.val, crate::table::RudisValue::Tiered(_))
                                    && deadline.is_some_and(|d| crate::clock::now() >= d)))
                        {
                            paused = true;
                            break;
                        }
                        passed += 1;
                        // Keys a slot trim deletes are gone already for
                        // the snapshot.
                        if crate::asm::trimming_any() && crate::asm::is_trimming_key(&entry.key) {
                            crate::asm::snapshot_count(self.stats, false);
                            continue;
                        }
                        if Self::write_entry(
                            self.migration.as_deref(),
                            table,
                            entry,
                            clock,
                            &mut self.buf,
                            |ptr| db.hydrate_tiered(ptr),
                        )? {
                            crate::asm::snapshot_count(self.stats, true);
                            self.written_keys += 1;
                            written += 1;
                        }
                    }
                }
                if paused {
                    // What this step went past counts as written out of
                    // order (the segment is not covered yet). Nothing
                    // changed since, so the same iteration yields the same
                    // keys.
                    let done: Vec<bytes::Bytes> = table
                        .segment_entries(w.seg)
                        .filter(|e| !w.skip.contains(&e.key[..]))
                        .take(passed)
                        .map(|e| bytes::Bytes::copy_from_slice(&e.key))
                        .collect();
                    w.skip.extend(done);
                    return Ok(());
                }
                w.written.insert(depth, bits);
            }
            w.seg += 1;
        } else {
            w.done = true;
        }
        if w.done {
            self.cur += 1;
        }
        Ok(())
    }

    /// The rest of the image once [`Self::step`] reported it done: what is
    /// still buffered, the deferred part, then `OP_EOF` (the writer adds
    /// the CRC64).
    pub fn finish(mut self) -> Result<Vec<u8>, String> {
        if let Some(why) = self.poisoned {
            return Err(why);
        }
        debug_assert!(self.done);
        if !self.deferred_dbs.is_empty() {
            self.buf.append(&mut self.deferred_dbs);
            self.selected_db = usize::MAX;
        }
        self.select(0);
        self.buf.append(&mut self.deferred_ext);
        if !self.chunk {
            self.buf.push(crate::redis_rdb::OP_EOF);
        }
        Ok(self.buf)
    }

    /// Before `key` in DB `db_idx` changes: writes its current state if
    /// the image does not hold it yet, and makes the walk skip it.
    fn cover_key(
        &mut self,
        db_idx: usize,
        table: &crate::table::RudisTable,
        key: &[u8],
        clock: &RdbClock,
        hydrate: impl FnOnce(crate::table::TieredPointer) -> Option<crate::table::RudisValue>,
    ) {
        if self.poisoned.is_some() {
            return;
        }
        // A migration image holds its slots' keys only.
        if let Some(set) = &self.migration
            && !in_slot_set(set, key)
        {
            return;
        }
        let Some(wi) = self.walks.iter().position(|w| w.src == db_idx) else {
            // The DB was empty at the start: its keys are all newer.
            return;
        };
        let w = &self.walks[wi];
        if w.done || table.layout_epoch() != w.epoch {
            // A renumbered table (FLUSHDB) is finished by the walk; the AOF
            // tail holds the flush.
            return;
        }
        if w.written.covers(u8::MAX, crate::table::key_dir_bits(key)) || w.skip.contains(key) {
            return;
        }
        if let Some(entry) = table.peek_entry(key) {
            self.select(self.walks[wi].db_idx);
            match Self::write_entry(
                self.migration.as_deref(),
                table,
                entry,
                clock,
                &mut self.buf,
                hydrate,
            ) {
                Ok(true) => self.written_keys += 1,
                Ok(false) => {}
                Err(e) => {
                    self.poisoned = Some(e.to_string());
                    return;
                }
            }
        }
        // Also when absent: a key created from now on is not in the image.
        self.walks[wi]
            .skip
            .insert(bytes::Bytes::copy_from_slice(key));
    }

    /// Before extended structures named `key` change: writes those not
    /// written yet.
    fn cover_ext(&mut self, db: &ShardDb, key: &[u8]) {
        if !self.ext_keys.remove(key) {
            return;
        }
        let mut records = Vec::new();
        for (kind, k) in &self.ext_pending {
            if k.as_ref() == key && self.ext_done.insert((*kind, k.clone())) {
                db.save_ext_item(*kind, key, &mut records);
            }
        }
        self.write_ext(key, &records);
    }
}

/// What a shard's point-in-time [`AofImage`] is for. A shard can build
/// several at once (an AOF rewrite and full syncs to replicas); the write
/// hooks keep every one of them point-in-time.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ImageOwner {
    /// The live AOF rewrite.
    AofRewrite,
    /// The full sync to the replica with this client id.
    FullSync(u64),
    /// SAVE / BGSAVE (one at a time: `Router::is_saving`).
    Save,
    /// The slot migration whose stream goes to this client id.
    Migration(u64),
}

thread_local! {
    /// The images this shard thread is building.
    static IMAGES: std::cell::RefCell<Vec<(ImageOwner, AofImage)>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static IMAGES_ACTIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Installs `image` for `owner` (replacing any it had), which
/// [`before_write`] keeps point-in-time.
pub fn install_image(owner: ImageOwner, mut image: AofImage) {
    image.stats = match owner {
        ImageOwner::Save => Some(0),
        ImageOwner::AofRewrite => Some(1),
        ImageOwner::FullSync(_) | ImageOwner::Migration(_) => None,
    };
    if let Some(k) = image.stats {
        crate::asm::snapshot_counts_reset(k);
    }
    IMAGES.with(|i| {
        let mut images = i.borrow_mut();
        images.retain(|(o, _)| *o != owner);
        images.push((owner, image));
    });
    IMAGES_ACTIVE.set(true);
}

/// Removes `owner`'s image (when done or abandoned).
pub fn take_image(owner: ImageOwner) -> Option<AofImage> {
    IMAGES.with(|i| {
        let mut images = i.borrow_mut();
        let pos = images.iter().position(|(o, _)| *o == owner)?;
        let (_, image) = images.remove(pos);
        IMAGES_ACTIVE.set(!images.is_empty());
        Some(image)
    })
}

/// Runs `f` on `owner`'s image.
pub fn with_image<R>(owner: ImageOwner, f: impl FnOnce(&mut AofImage) -> R) -> Option<R> {
    IMAGES.with(|i| {
        i.borrow_mut()
            .iter_mut()
            .find(|(o, _)| *o == owner)
            .map(|(_, img)| f(img))
    })
}

/// Runs `f` on every image this thread is building.
fn for_each_image(mut f: impl FnMut(&mut AofImage)) {
    IMAGES.with(|i| {
        for (_, img) in i.borrow_mut().iter_mut() {
            f(img);
        }
    });
}

/// Installs `image` as this shard thread's live AOF rewrite image.
pub fn install_aof_image(image: AofImage) {
    install_image(ImageOwner::AofRewrite, image);
}

/// Removes this thread's live AOF rewrite image (when done or abandoned).
pub fn take_aof_image() -> Option<AofImage> {
    take_image(ImageOwner::AofRewrite)
}

/// Runs `f` on this thread's live AOF rewrite image.
pub fn with_aof_image<R>(f: impl FnOnce(&mut AofImage) -> R) -> Option<R> {
    with_image(ImageOwner::AofRewrite, f)
}

/// Whether any image (an AOF rewrite's or a full sync's) is being built on
/// this thread: the write hooks are a single flag test otherwise.
#[inline(always)]
pub fn aof_image_active() -> bool {
    IMAGES_ACTIVE.get()
}

/// SWAPDB `db1` `db2` on this shard: every image being built keeps writing
/// each table's keys under the database it was in when the image started,
/// reading them from where it is now.
pub fn images_swap_dbs(db1: usize, db2: usize) {
    if aof_image_active() {
        for_each_image(|img| {
            for w in &mut img.walks {
                if w.src == db1 {
                    w.src = db2;
                } else if w.src == db2 {
                    w.src = db1;
                }
            }
        });
    }
}

/// Makes every image being built unusable: its rewrite or full sync falls
/// back to a blocking pass. For changes an image cannot follow (SWAPDB, a
/// full resync replacing the dataset).
pub fn poison_aof_image(why: &str) {
    if aof_image_active() {
        for_each_image(|img| {
            img.poisoned.get_or_insert_with(|| why.to_string());
        });
    }
}

/// Starts this shard's part of a streamed full sync to replica `replica`:
/// a point-in-time chunk image (see [`AofImage::start_chunk`]), and the
/// replica's stream cut armed right then, so the stream it gets after the
/// snapshot starts exactly where the image stands.
pub fn start_sync_image(
    db: &ShardDb,
    shard_id: usize,
    replica: u64,
) -> Result<(), TieredReadError> {
    install_image(ImageOwner::FullSync(replica), AofImage::start_chunk(db)?);
    crate::replication::get_replication_hub(db.port).arm_full_sync(replica, shard_id);
    Ok(())
}

/// Bytes a full-sync image step hands out at most (it may hand out less,
/// or nothing, when its time budget runs out first).
const SYNC_IMAGE_PIECE_BYTES: usize = 1 << 20;
/// Finer step budget for live ASM slot migration so concurrent client reads/writes
/// keep sub-5ms p99 latency while streaming snapshots at full wire speed.
const ASM_SAVE_STEP: std::time::Duration = std::time::Duration::from_micros(250);
const ASM_IMAGE_PIECE_BYTES: usize = 128 * 1024;

/// Whether `key`'s slot is in `set` (a 16384-bit set).
#[inline]
fn in_slot_set(set: &[u64; 256], key: &[u8]) -> bool {
    let slot = crate::router::key_slot(key) as usize;
    set[slot >> 6] & (1 << (slot & 63)) != 0
}

/// Starts this shard's part of slot migration `task` (its stream's client
/// id): a point-in-time image of its keys of `ranges`
/// ([`AofImage::start_migration`]), and the migration's stream armed right
/// then, so the writes it carries after the image start where the image
/// stands.
pub fn start_migration_image(db: &ShardDb, shard_id: usize, task: u64, ranges: &[(u16, u16)]) {
    install_image(
        ImageOwner::Migration(task),
        AofImage::start_migration(db, ranges),
    );
    crate::replication::get_replication_hub(db.port).arm_migration(task, shard_id, &[]);
}

/// More of migration `task`'s image on this shard (about [`RDB_SAVE_STEP`]
/// of work, at most [`SYNC_IMAGE_PIECE_BYTES`], or one key with `one_key`,
/// handed out at once): the commands, whether this
/// shard's part is done (the image is then removed), and the keys written
/// so far. An error (a spilled value that can't be read back, a dataset
/// replaced meanwhile) removes the image: the migration fails.
pub fn migration_image_step(
    db: &ShardDb,
    task: u64,
    one_key: bool,
) -> Result<(Vec<u8>, bool, u64), String> {
    let owner = ImageOwner::Migration(task);
    let step = with_image(owner, |img| {
        img.one_key_steps = one_key;
        let flush = if one_key { 1 } else { ASM_IMAGE_PIECE_BYTES };
        img.step(db, ASM_SAVE_STEP, flush)
            .map(|step| (step, img.written_keys))
    })
    .ok_or_else(|| "the slots snapshot is gone".to_string())?;
    let ((piece, done), keys) = match step {
        Ok(step) => step,
        Err(e) => {
            take_image(owner);
            return Err(e);
        }
    };
    let mut out = piece.unwrap_or_default();
    if done {
        let image = take_image(owner).expect("present above");
        out.extend(image.finish()?);
    }
    Ok((out, done, keys))
}

/// Drops migration `task`'s image on this shard (the migration ended).
pub fn abort_migration_image(task: u64) {
    take_image(ImageOwner::Migration(task));
}

/// Writes about [`RDB_SAVE_STEP`] more of replica `replica`'s image.
/// Returns the bytes to send and whether this shard's part is complete (the
/// image is then removed). An error (the image was poisoned, or a spilled
/// value could not be read) removes it too: the sync must start over.
///
/// The piece comes with its share of [`SYNC_IMAGE_BYTES`], taken as the
/// image lets go of it: the caller holds it until the buffer comes back
/// (or is freed). The caller used to count the piece itself once the step
/// reached it, so while the piece crossed from another shard's thread (a
/// wait that grows on a busy host) it counted as data: ~1.25 MB, enough
/// to make a master near maxmemory evict hundreds of keys when a replica
/// attached.
pub fn sync_image_step(
    db: &ShardDb,
    replica: u64,
    recycle: Option<Vec<u8>>,
) -> Result<SyncPiece, String> {
    let (piece, done) = image_step(db, ImageOwner::FullSync(replica), recycle)?;
    let mut held = SyncImageHeld::default();
    held.set(piece.capacity() as i64);
    Ok((piece, done, held))
}

/// A full-sync piece: its bytes, whether its shard's part is done, and its
/// share of [`SYNC_IMAGE_BYTES`] (see [`sync_image_step`]).
pub type SyncPiece = (Vec<u8>, bool, SyncImageHeld);

/// Starts this shard's part of a point-in-time SAVE / BGSAVE (see
/// [`AofImage::start_chunk`]): the keys as they are now, whatever is
/// written while the save runs.
pub fn start_save_image(db: &ShardDb) -> Result<(), TieredReadError> {
    install_image(ImageOwner::Save, AofImage::start_chunk(db)?);
    Ok(())
}

/// [`sync_image_step`] for the SAVE / BGSAVE image, publishing this shard's
/// memory state with the change (see [`publish_after_image_change`]).
pub fn save_image_step(router: &crate::router::Router) -> Result<(Vec<u8>, bool), String> {
    let step = image_step(&router.local_db.borrow(), ImageOwner::Save, None);
    publish_after_image_change(router);
    step
}

/// Writes about [`RDB_SAVE_STEP`] more of `owner`'s image (see
/// [`sync_image_step`]).
pub(super) fn image_step(
    db: &ShardDb,
    owner: ImageOwner,
    recycle: Option<Vec<u8>>,
) -> Result<(Vec<u8>, bool), String> {
    let step = with_image(owner, |img| {
        if let Some(buf) = recycle {
            img.give_buffer(buf);
        }
        img.step(db, RDB_SAVE_STEP, SYNC_IMAGE_PIECE_BYTES)
    })
    .ok_or_else(|| "the snapshot image is gone".to_string())?;
    let (piece, done) = match step {
        Ok(step) => step,
        Err(e) => {
            take_image(owner);
            return Err(e);
        }
    };
    let mut out = piece.unwrap_or_default();
    if done {
        let image = take_image(owner).expect("present above");
        out.extend(image.finish()?);
    }
    Ok((out, done))
}

/// After a full-sync image grew, shrank or went away on this shard:
/// eviction sums the shards' published allocator counts and subtracts
/// `SYNC_IMAGE_BYTES`, which changes at once. Until this shard published
/// again, freed image buffers left `SYNC_IMAGE_BYTES` but still sat in its
/// published count (and new ones the other way round), so the total read
/// up to ~1.25 MB per shard high and writes evicted (on a busy host, where
/// the next publish came later).
pub fn publish_after_image_change(router: &crate::router::Router) {
    router.publish_memory_state();
}

/// [`sync_image_step`] on `router`'s shard, publishing its memory state
/// with the change (see [`publish_after_image_change`]).
pub fn sync_image_step_published(
    router: &crate::router::Router,
    replica: u64,
    recycle: Option<Vec<u8>>,
) -> Result<SyncPiece, String> {
    let step = sync_image_step(&router.local_db.borrow(), replica, recycle);
    publish_after_image_change(router);
    step
}

/// Call before a command may change `key` in the current DB (see
/// [`AofImage`]). A single flag test when no AOF rewrite is running.
#[inline(always)]
pub fn before_write(db: &ShardDb, key: &[u8]) {
    if aof_image_active() {
        before_write_slow(db, key);
    }
}

#[cold]
fn before_write_slow(db: &ShardDb, key: &[u8]) {
    before_write_in(db, crate::connection::CURRENT_DB.get(), key);
}

/// [`before_write`] for `key` in DB `db_idx` (MOVE and COPY ... DB write
/// to another DB than the current one).
pub fn before_write_in(db: &ShardDb, db_idx: usize, key: &[u8]) {
    if !aof_image_active() {
        return;
    }
    let clock = RdbClock::now(db.port);
    for_each_image(|img| {
        if let Some(table) = db.table_for_db(db_idx) {
            img.cover_key(db_idx, table, key, &clock, |ptr| db.hydrate_tiered(ptr));
        }
        img.cover_ext(db, key);
        img.report_held();
    });
}

/// [`before_write`] where only DB `db_idx`'s table is at hand (serving a
/// blocked client); spilled values are read back through the image's own
/// handle on the shard's tier.
pub fn before_write_table(table: &crate::table::RudisTable, db_idx: usize, key: &[u8]) {
    if !aof_image_active() {
        return;
    }
    for_each_image(|img| {
        let clock = RdbClock::now(img.port);
        let tier = img.tier.clone();
        img.cover_key(db_idx, table, key, &clock, |ptr| {
            hydrate_tiered_from(tier.as_deref()?, ptr)
        });
        img.report_held();
    });
}

/// Piece size [`save_rdb_chunk_yielding`] streams to its sink.
const RDB_FLUSH_BYTES: usize = 4 << 20;

/// `INFO keysizes` histograms by db: per type (see
/// [`crate::table::KEYSIZES_TYPES`]), size bucket -> keys.
pub type KeysizesByDb =
    std::collections::BTreeMap<usize, [std::collections::BTreeMap<u64, u64>; 6]>;

/// Adds another shard's [`ShardDb::keysizes_part`] to `into`.
pub fn merge_keysizes_part(into: &mut KeysizesByDb, part: &[u8]) {
    for item in part.split(|&b| b == b';') {
        let mut f = std::str::from_utf8(item).unwrap_or("").split(',');
        let (Some(db), Some(ty), Some(bucket), Some(n)) = (
            f.next().and_then(|v| v.parse::<usize>().ok()),
            f.next()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&t| t < 6),
            f.next().and_then(|v| v.parse::<u64>().ok()),
            f.next().and_then(|v| v.parse::<u64>().ok()),
        ) else {
            continue;
        };
        *into.entry(db).or_default()[ty].entry(bucket).or_insert(0) += n;
    }
}

/// The `# Keysizes` INFO section: one line per db and type that has keys,
/// `db0_distrib_strings_sizes:1=2,4=1,1K=3`, sizes in K/M/G/T/P (powers
/// of 1024) from 1024 up, as Redis prints them.
pub fn format_keysizes(all: &KeysizesByDb) -> String {
    fn size(b: u64) -> String {
        let mut b = b;
        for unit in ["", "K", "M", "G", "T", "P"] {
            if b < 1024 || !b.is_multiple_of(1024) {
                return format!("{b}{unit}");
            }
            b /= 1024;
        }
        format!("{b}E")
    }
    let mut s = String::from("# Keysizes\r\n");
    for (db, hist) in all {
        for (ty, buckets) in hist.iter().enumerate() {
            if buckets.is_empty() {
                continue;
            }
            let items: Vec<String> = buckets
                .iter()
                .map(|(b, n)| format!("{}={n}", size(*b)))
                .collect();
            s.push_str(&format!(
                "db{db}_{}:{}\r\n",
                crate::table::KEYSIZES_TYPES[ty],
                items.join(",")
            ));
        }
    }
    s
}
