//! NVMe tiering, memory accounting, and eviction methods for `Router`.

use super::*;

impl Router {
    pub async fn spill_local(&self, key: &[u8]) -> bool {
        self.spill_local_internal(key, true).await
    }

    pub async fn spill_local_internal(&self, key: &[u8], flush_bin: bool) -> bool {
        if self.local_db.borrow().is_sticky(key) {
            return false;
        }
        if self.local_db.borrow_mut().table.is_cooled(key).is_some() {
            return self.decommit_local(Some(key)) > 0;
        }

        let (entry_data, val_type) = match self.local_db.borrow_mut().table.get_value_for_spill(key)
        {
            Some(p) => p,
            None => return false,
        };

        let tm = match self.local_db.borrow().tier_manager.clone() {
            Some(tm) => tm,
            None => return false,
        };

        let key_bytes = Bytes::copy_from_slice(key);
        let ptr = match tm.stash_record(&key_bytes, &entry_data, val_type).await {
            Ok(p) => p,
            Err(_) => return false,
        };

        let updated = {
            let mut db = self.local_db.borrow_mut();
            let stats = db.tier_manager.as_ref().map(|tm| tm.stats.clone());
            if db
                .table
                .set_spilled_pointer_if_unchanged(key, &entry_data, ptr, false)
            {
                if let Some(stats) = stats {
                    stats.tiered_keys.fetch_add(1, Ordering::Relaxed);
                    stats
                        .tiered_bytes
                        .fetch_add(ptr.length as u64, Ordering::Relaxed);
                    stats
                        .ram_saved_bytes
                        .fetch_add(entry_data.len() as u64, Ordering::Relaxed);
                }
                true
            } else {
                false
            }
        };

        if updated {
            if flush_bin {
                let _ = tm.flush_active_bin().await;
            }
            true
        } else {
            // The key changed during the I/O: the stashed copy is garbage.
            tm.on_key_deleted(ptr);
            false
        }
    }

    pub async fn load_local(&self, key: &[u8]) -> bool {
        let ptr = self.local_db.borrow_mut().table.is_tiered(key);
        let ptr = match ptr {
            Some(p) => p,
            None => return false,
        };

        let tm = {
            let db = self.local_db.borrow();
            db.tier_manager.clone()
        };
        let tm = match tm {
            Some(tm) => tm,
            None => return false,
        };

        let (_record_key, val_payload) = match crate::tiering::read_tiered_record(
            &tm.file,
            &tm.op_manager,
            Some(&tm.small_bins),
            ptr,
            &tm.stats,
        )
        .await
        {
            Ok(pair) => pair,
            Err(_) => return false,
        };

        let (val, _) = match crate::table::RudisTable::deserialize_val_payload(&val_payload) {
            Ok(v) => v,
            Err(_) => return false,
        };

        let mut db = self.local_db.borrow_mut();
        if db.table.restore_tiered_value(key, val) {
            tm.stats.total_fetches.fetch_add(1, Ordering::Relaxed);
            tm.stats.tiered_keys.fetch_sub(1, Ordering::Relaxed);
            tm.stats.cooled_keys.fetch_add(1, Ordering::Relaxed);
            tm.stats
                .ram_saved_bytes
                .fetch_sub(val_payload.len() as u64, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    pub async fn cool_local(&self, key: &[u8]) -> bool {
        if self.local_db.borrow().is_sticky(key) {
            return false;
        }
        if self.local_db.borrow_mut().table.is_tiered(key).is_some()
            || self.local_db.borrow_mut().table.is_cooled(key).is_some()
        {
            return false;
        }

        let (entry_data, val_type) = match self.local_db.borrow_mut().table.get_value_for_spill(key)
        {
            Some(p) => p,
            None => return false,
        };

        let tm = match self.local_db.borrow().tier_manager.clone() {
            Some(tm) => tm,
            None => return false,
        };

        let key_bytes = Bytes::copy_from_slice(key);
        let ptr = match tm.stash_record(&key_bytes, &entry_data, val_type).await {
            Ok(p) => p,
            Err(_) => return false,
        };

        let updated = {
            let mut db = self.local_db.borrow_mut();
            let stats = db.tier_manager.as_ref().map(|tm| tm.stats.clone());
            if db
                .table
                .set_spilled_pointer_if_unchanged(key, &entry_data, ptr, true)
            {
                if let Some(stats) = stats {
                    stats.cooled_keys.fetch_add(1, Ordering::Relaxed);
                    stats
                        .tiered_bytes
                        .fetch_add(ptr.length as u64, Ordering::Relaxed);
                }
                true
            } else {
                false
            }
        };

        if updated {
            let _ = tm.flush_active_bin().await;
            true
        } else {
            tm.on_key_deleted(ptr);
            false
        }
    }

    pub async fn stream_cold_read_local(&self, key: &[u8]) -> Option<Bytes> {
        let ptr = self.local_db.borrow_mut().table.is_tiered(key)?;
        let tm = {
            let db = self.local_db.borrow();
            db.tier_manager.clone()?
        };

        let (_, val_payload) = crate::tiering::read_tiered_record(
            &tm.file,
            &tm.op_manager,
            Some(&tm.small_bins),
            ptr,
            &tm.stats,
        )
        .await
        .ok()?;
        let (val, _) = crate::table::RudisTable::deserialize_val_payload(&val_payload).ok()?;
        match val {
            crate::table::RudisValue::String(s) => Some(s.to_bytes()),
            crate::table::RudisValue::Int(n) => Some(crate::table::RudisTable::format_i64(n)),
            crate::table::RudisValue::HyperLogLog(regs) => Some(Bytes::copy_from_slice(&regs[..])),
            _ => None,
        }
    }

    pub fn decommit_local(&self, key: Option<&[u8]>) -> usize {
        let mut db = self.local_db.borrow_mut();
        let stats = match &db.tier_manager {
            Some(tm) => tm.stats.clone(),
            None => return 0,
        };

        if let Some(k) = key {
            if let Some((_, freed)) = db.table.decommit_cooled_key(k) {
                stats.cooled_keys.fetch_sub(1, atomic::Ordering::Relaxed);
                stats.tiered_keys.fetch_add(1, atomic::Ordering::Relaxed);
                stats
                    .ram_saved_bytes
                    .fetch_add(freed as u64, atomic::Ordering::Relaxed);
                stats.decommit_count.fetch_add(1, atomic::Ordering::Relaxed);
                1
            } else {
                0
            }
        } else {
            // decommit_all_cooled walks the whole table, and this runs on
            // every over-budget write; skip it when nothing is cooled. The
            // counter is per port, so it is conservative for multi-shard.
            if stats.cooled_keys.load(atomic::Ordering::Relaxed) == 0 {
                return 0;
            }
            let (count, freed) = db.table.decommit_all_cooled();
            if count > 0 {
                stats
                    .cooled_keys
                    .fetch_sub(count as u64, atomic::Ordering::Relaxed);
                stats
                    .tiered_keys
                    .fetch_add(count as u64, atomic::Ordering::Relaxed);
                stats
                    .ram_saved_bytes
                    .fetch_add(freed, atomic::Ordering::Relaxed);
                stats
                    .decommit_count
                    .fetch_add(count as u64, atomic::Ordering::Relaxed);
            }
            count
        }
    }

    pub async fn cool_key(&self, key: &[u8]) -> bool {
        let target = self.target_shard(key);
        if target == self.shard_id {
            self.cool_local(key).await
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::TierCool {
                key: Bytes::copy_from_slice(key),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn decommit(&self, key: Option<&[u8]>) -> usize {
        if let Some(k) = key {
            let target = self.target_shard(k);
            if target == self.shard_id {
                self.decommit_local(Some(k))
            } else {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::TierDecommit {
                    key: Some(Bytes::copy_from_slice(k)),
                    responder: tx.clone(),
                };
                let res = if self.senders[target].send(msg).is_ok() {
                    rx.recv_async().await.unwrap_or(0)
                } else {
                    0
                };
                self.release_pubsub_responder(tx, rx);
                res
            }
        } else {
            let mut total = 0;
            for s in 0..self.num_shards {
                if s == self.shard_id {
                    total += self.decommit_local(None);
                } else {
                    let (tx, rx) = self.acquire_pubsub_responder();
                    let msg = ShardMessage::TierDecommit {
                        key: None,
                        responder: tx.clone(),
                    };
                    if self.senders[s].send(msg).is_ok() {
                        total += rx.recv_async().await.unwrap_or(0);
                    }
                    self.release_pubsub_responder(tx, rx);
                }
            }
            total
        }
    }

    /// Server-wide used memory by the allocator's count, after every shard
    /// republished its usage (a mesh round trip per shard; for INFO).
    pub async fn get_total_used_memory(&self) -> usize {
        for s in 0..self.num_shards {
            if s != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::GetUsedMemory {
                    responder: tx.clone(),
                };
                if self.senders[s].send(msg).is_ok()
                    && let Ok(used) = rx.recv_async().await
                {
                    self.tier_stats.publish_shard_used(s, used);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        self.publish_memory_state();
        self.calibrate_real_memory();
        let used = self.real_used_total();
        self.tier_stats.note_used_memory(used as u64);
        used
    }

    /// Server-wide used memory by the allocator's count, from what every
    /// shard last published (see [`crate::tiering::TieringStats::real_used_total`]).
    #[inline]
    pub fn real_used_total(&self) -> usize {
        self.tier_stats.real_used_total(None).max(0) as usize
    }

    /// This shard's share of `maxmemory`, or `None` when no limit is set.
    #[inline]
    pub fn shard_memory_budget(&self) -> Option<usize> {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed);
        (max_mem > 0).then(|| (max_mem / self.num_shards.max(1) as u64).max(1) as usize)
    }

    /// Publishes this shard's usage for the other shards (the table's
    /// estimate, for splitting eviction between shards, and the allocator's
    /// count) and returns whether the server as a whole is over `maxmemory`
    /// (Redis semantics: the limit is global, not per shard), judged by the
    /// allocator's count.
    #[inline]
    pub fn publish_memory_state(&self) -> bool {
        let (estimate, (net, slack)) = {
            let db = self.local_db.borrow();
            (
                shard_size_for_eviction(&self.tier_stats, &db),
                local_real_parts(&self.tier_stats, &db),
            )
        };
        self.tier_stats.publish_shard_used(self.shard_id, estimate);
        self.tier_stats
            .publish_shard_real(self.shard_id, net, slack);
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as i64;
        max_mem > 0 && self.tier_stats.real_used_total(None) > max_mem
    }

    /// Recalibrates the memory not charged to any shard thread against
    /// jemalloc's process-wide count (~15 µs; one shard calls this from its
    /// cron). Skipped when other servers share the process, whose memory
    /// the process-wide count would include.
    pub fn calibrate_real_memory(&self) {
        if crate::tiering::sole_server_in_process()
            && let Some(global) = crate::allocator::global_allocated()
        {
            self.tier_stats.calibrate_unattributed(global);
        }
    }

    /// Clears the eviction/spill back-offs if `maxmemory`, the policy or the
    /// dataset was reset since they were set.
    #[inline]
    fn sync_backoff_epoch(&self) {
        let epoch = crate::tiering::maxmemory_epoch();
        if self.backoff_epoch.get() != epoch {
            self.backoff_epoch.set(epoch);
            self.spill_backoff_until.set(None);
            self.remote_spill_backoff.set(None);
            self.remote_evict_backoff.set(None);
        }
    }

    /// Evicts local keys under `policy` while the server is over `maxmemory`,
    /// this shard holds more than `floor` bytes, and something is evictable;
    /// publishes this shard's usage and returns whether the server ended
    /// within the limit. Any key frees memory toward the global limit, so
    /// with `floor == 0` a shard evicts even when it is under its own share
    /// (otherwise writes here would be refused while the shard holding the
    /// excess sees no writes).
    pub fn evict_local_until_under(&self, policy: &str, floor: usize) -> bool {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as usize;
        if max_mem == 0 {
            self.publish_memory_state();
            return true;
        }
        if policy != "noeviction" && !self.tier_stats.eviction_paused() {
            // Once over the limit, evict a little below it so the next
            // writes don't each trigger another (possibly remote) round.
            // The limit is checked by the allocator's count, which drops as
            // soon as a key is evicted (its heap memory goes back to the
            // allocator, its arena position becomes reusable slack); `floor`
            // is about this shard's fair share, by the table's estimate.
            let target = eviction_target(max_mem) as i64;
            let others = self.tier_stats.real_used_total(Some(self.shard_id));
            let mut db = self.local_db.borrow_mut();
            loop {
                let local = local_real_used(&self.tier_stats, &db);
                if others + local <= target
                    || shard_size_for_eviction(&self.tier_stats, &db) <= floor
                {
                    break;
                }
                if db
                    .try_evict_one_key(policy, self.aof().as_deref())
                    .is_none()
                {
                    break;
                }
            }
        }
        !self.publish_memory_state()
    }

    /// Whether the server is over `maxmemory`, using this shard's fresh
    /// usage (which it also publishes) and the others' published usage.
    #[inline]
    pub fn over_maxmemory(&self) -> bool {
        self.publish_memory_state()
    }

    /// Re-reads every other shard's `used_memory` over the mesh and publishes
    /// it on their behalf (each shard overwrites its slot again with fresher
    /// values). Used before acting on a published "over the limit", since a
    /// shard that shrank (DEL, FLUSH, decommit) republishes only on its cron.
    /// Rate-limited to once per millisecond per shard.
    pub async fn refresh_published_usage(&self) {
        if self.num_shards <= 1 {
            return;
        }
        let now = std::time::Instant::now();
        if self
            .last_usage_refresh
            .get()
            .is_some_and(|t| now.duration_since(t) < std::time::Duration::from_millis(1))
        {
            return;
        }
        self.last_usage_refresh.set(Some(now));
        for s in 0..self.num_shards {
            if s != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                if self.senders[s]
                    .send(ShardMessage::GetUsedMemory {
                        responder: tx.clone(),
                    })
                    .is_ok()
                    && let Ok(used) = rx.recv_async().await
                {
                    self.tier_stats.publish_shard_used(s, used);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
    }

    /// Like [`Router::over_maxmemory`], but confirms a positive answer with
    /// fresh numbers from the other shards.
    pub async fn over_maxmemory_checked(&self) -> bool {
        if !self.over_maxmemory() {
            return false;
        }
        self.refresh_published_usage().await;
        self.over_maxmemory()
    }

    /// Asks shard `s` to evict down to `floor` while the server is over the
    /// limit, appending the invalidations owed to `client_id` to `track_out`.
    async fn evict_remote(
        &self,
        s: usize,
        policy: &str,
        floor: usize,
        client_id: u64,
        track_out: &mut Vec<u8>,
    ) {
        let (tx, rx) = flume::bounded(1);
        if self.senders[s]
            .send(ShardMessage::EvictUntilUnder {
                policy: policy.to_string(),
                floor,
                client_id,
                responder: tx,
            })
            .is_ok()
            && let Ok((used, track)) = rx.recv_async().await
        {
            self.tier_stats.publish_shard_used(s, used);
            track_out.extend_from_slice(&track);
        }
    }

    /// Enforces `maxmemory` before a command runs, evicting while the server
    /// is over the limit. Other shards are judged by the usage they publish
    /// (after every write batch and every 100 ms), refreshed over the mesh
    /// when that says "over". Returns whether the server is within its limit.
    ///
    /// Shards first shed what they hold beyond their fair share
    /// (`maxmemory / shards`): this shard locally, then the others from the
    /// most loaded down, so one connection's shard is not drained while the
    /// excess sits elsewhere. Only if that is not enough (e.g. under
    /// volatile-* the keys with a TTL live on a few shards) do shards evict
    /// below their share. Tracking invalidations owed to `client_id` are
    /// appended to `track_out`, ahead of the command's reply.
    pub async fn evict_until_under_maxmemory(
        &self,
        max_mem: usize,
        policy: &str,
        client_id: u64,
        track_out: &mut Vec<u8>,
    ) -> bool {
        self.sync_backoff_epoch();
        if self.tier_stats.eviction_paused() {
            return true;
        }
        if !self.over_maxmemory_checked().await {
            return true;
        }
        let target = eviction_target(max_mem);
        // Each shard's fair share, in the units shards report their size in
        // (the table's estimate). Estimates leave out memory no shard owns
        // (connection buffers, shared structures), so `target / shards`
        // would let every shard keep more than fits together: one shard sat
        // at that share while the shard running the command evicted its own
        // keys, hot ones included, to cover the rest. Instead scale the
        // current estimates by `target / real total`, so the excess comes off
        // every shard alike, and recompute with fresh numbers if a round
        // wasn't enough. Only then may shards go below an even split (e.g.
        // volatile-* with TTL keys on a few shards).
        let fair_share = || {
            let real_total = self.real_used_total().max(1);
            let mut sizes: Vec<usize> = (0..self.num_shards.max(1))
                .map(|s| self.tier_stats.published_shard_used(s))
                .collect();
            let est_total: usize = sizes.iter().sum();
            let est_target = (est_total as u128 * target as u128 / real_total as u128) as usize;
            water_level(&mut sizes, est_target.min(target))
        };
        const FAIR_ROUNDS: usize = 3;
        let rounds = if self.num_shards <= 1 {
            1
        } else {
            FAIR_ROUNDS + 1
        };
        let regrowth = (max_mem / 1024).max(1024);
        let total = || self.real_used_total();
        for round in 0..rounds {
            let floor = if round + 1 < rounds { fair_share() } else { 0 };
            let (under, track) = crate::connection::with_evict_capture(client_id, || {
                self.evict_local_until_under(policy, floor)
            });
            track_out.extend_from_slice(&track);
            if self.num_shards <= 1 || policy == "noeviction" {
                return under;
            }
            if total() <= target {
                return true;
            }
            // A fan-out that ended over the limit backs off (like the
            // cross-shard spill), so commands don't each pay a mesh round
            // trip per shard while nothing evictable is left.
            if let Some((until, at_total)) = self.remote_evict_backoff.get()
                && total() < at_total.saturating_add(regrowth)
                && std::time::Instant::now() < until
            {
                return under;
            }
            let mut order: Vec<usize> = (0..self.num_shards)
                .filter(|&s| s != self.shard_id)
                .collect();
            order.sort_unstable_by_key(|&s| {
                std::cmp::Reverse(self.tier_stats.published_shard_used(s))
            });
            for s in order {
                if self.tier_stats.published_shard_used(s) <= floor {
                    break;
                }
                self.evict_remote(s, policy, floor, client_id, track_out)
                    .await;
                if total() <= target {
                    self.remote_evict_backoff.set(None);
                    return true;
                }
            }
            if !self.over_maxmemory() {
                self.remote_evict_backoff.set(None);
                return true;
            }
        }
        self.remote_evict_backoff.set(Some((
            std::time::Instant::now() + std::time::Duration::from_secs(1),
            total(),
        )));
        false
    }

    #[inline(always)]
    pub fn is_memory_constrained(&self) -> bool {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed);
        if max_mem == 0 {
            return false;
        }
        let offload_pct = self
            .tier_stats
            .offload_threshold_pct
            .load(Ordering::Relaxed);
        // Server-wide, by the allocator's count as last published.
        self.real_used_total() as u64 >= max_mem / 100 * offload_pct
    }

    /// Decommit cooled keys, then spill hot keys to NVMe while the server is
    /// over `maxmemory`: this shard first, then (the limit being global) the
    /// other shards, since the excess may live where this shard cannot free
    /// it. Returns whether the server ended within the limit (also `true`
    /// when no limit is set).
    pub async fn check_auto_tier(&self) -> bool {
        if self.check_auto_tier_local().await || self.num_shards <= 1 {
            return !self.over_maxmemory();
        }
        // Fanning out costs a round trip per shard; after one that ends over
        // the limit, wait a second (or for the total to grow) before the next.
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as usize;
        let regrowth = (max_mem / 1024).max(1024);
        let total = || self.real_used_total();
        if let Some((until, at_total)) = self.remote_spill_backoff.get()
            && total() < at_total.saturating_add(regrowth)
            && std::time::Instant::now() < until
        {
            return false;
        }
        for s in 0..self.num_shards {
            if s == self.shard_id {
                continue;
            }
            let (tx, rx) = self.acquire_pubsub_responder();
            if self.senders[s]
                .send(ShardMessage::TierAutoSpill {
                    responder: tx.clone(),
                })
                .is_ok()
                && let Ok(used) = rx.recv_async().await
            {
                self.tier_stats.publish_shard_used(s, used);
            }
            self.release_pubsub_responder(tx, rx);
            if !self.over_maxmemory() {
                self.remote_spill_backoff.set(None);
                return true;
            }
        }
        self.remote_spill_backoff.set(Some((
            std::time::Instant::now() + std::time::Duration::from_secs(1),
            total(),
        )));
        false
    }

    /// [`Router::check_auto_tier`] restricted to this shard's own keys.
    /// Returns whether the server ended within the limit.
    pub async fn check_auto_tier_local(&self) -> bool {
        let max_mem = self.tier_stats.max_memory.load(Ordering::Relaxed) as usize;
        if max_mem == 0 {
            return true;
        }
        // With an eviction policy, maxmemory is enforced by evicting keys
        // before commands (Redis semantics); the tier stands in for eviction
        // only under noeviction, where data must not be dropped.
        if !crate::connection::max_memory_policy_is_noeviction() {
            return !self.over_maxmemory();
        }
        self.sync_backoff_epoch();
        if self.over_maxmemory() {
            self.refresh_published_usage().await;
        }
        let under = || !self.over_maxmemory();
        // Another task on this shard is already spilling: wait (bounded) for
        // it to finish rather than reporting "over" while it is about to
        // make room, which would fail a noeviction write with OOM.
        let mut waits = 0;
        while self.is_auto_tiering.get() && !under() && waits < 100 {
            monoio::time::sleep(std::time::Duration::from_millis(1)).await;
            waits += 1;
        }
        // Without a tier there is nothing to spill to; the scan below would
        // walk every key and fail on each one.
        if self.is_auto_tiering.get() || under() || self.local_db.borrow().tier_manager.is_none() {
            return under();
        }
        self.is_auto_tiering.set(true);
        // Cleared however this ends (also if the future is dropped part-way,
        // which would otherwise stop auto-tiering on this shard for good).
        struct ClearOnDrop<'a>(&'a std::cell::Cell<bool>);
        impl Drop for ClearOnDrop<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        let _clear = ClearOnDrop(&self.is_auto_tiering);

        // Phase 1: Instant Zero-I/O Decommit of all Cooled keys
        let decommitted = self.decommit_local(None);
        if decommitted > 0 && under() {
            self.is_auto_tiering.set(false);
            return true;
        }

        // Phase 2: Spill Hot keys to NVMe disk in 64-key slices until under target_mem.
        // Work per call is bounded (this runs inline on the write path when
        // over budget), progress is judged by used_memory actually dropping
        // (spilling small values can grow it: the tier pointer outweighs the
        // value), and after a pass that frees nothing we back off for a
        // second instead of rescanning the table on every write.
        let regrowth = (max_mem / 1024).max(1024);
        if self.local_db.borrow().table.used_memory()
            < self.spill_backoff_used.get().saturating_add(regrowth)
            && self
                .spill_backoff_until
                .get()
                .is_some_and(|t| std::time::Instant::now() < t)
        {
            self.is_auto_tiering.set(false);
            return under();
        }
        // Spill until the table's estimate has dropped by the server's
        // excess (by the allocator's count) over a target a little below the
        // limit. The estimate, not the allocator count, measures progress:
        // spilled values sit in the tier's write buffer until it flushes.
        let target_total = max_mem.saturating_sub((max_mem / 20).max(128 * 1024));
        let excess = self.real_used_total().saturating_sub(target_total);
        let start_used = self.local_db.borrow().table.used_memory();
        let target_mem = start_used.saturating_sub(excess);
        let mut attempts = 0usize;
        let mut exhausted = false;
        while attempts < MAX_SPILL_ATTEMPTS_PER_CALL {
            if self.local_db.borrow().table.used_memory() <= target_mem {
                break;
            }
            let hot_keys = self.local_db.borrow_mut().table.get_hot_keys_for_spill(64);
            if hot_keys.is_empty() {
                exhausted = true;
                break;
            }
            for k in hot_keys {
                attempts += 1;
                self.spill_local_internal(&k, false).await;
                if self.local_db.borrow().table.used_memory() <= target_mem {
                    break;
                }
            }
        }
        let end_used = self.local_db.borrow().table.used_memory();
        let freed_nothing = end_used >= start_used;
        self.spill_backoff_used.set(end_used);
        self.spill_backoff_until.set(
            (exhausted || freed_nothing)
                .then(|| std::time::Instant::now() + std::time::Duration::from_secs(1)),
        );

        let tm = self.local_db.borrow().tier_manager.clone();
        if let Some(tm) = tm {
            let _ = tm.flush_active_bin().await;
        }

        self.is_auto_tiering.set(false);
        under()
    }

    pub async fn spill_key(&self, key: &[u8]) -> bool {
        let target = self.target_shard(key);
        if target == self.shard_id {
            self.spill_local(key).await
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::TierSpill {
                key: Bytes::copy_from_slice(key),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn ensure_loaded(&self, key: &[u8]) -> bool {
        if self.is_memory_constrained() {
            return false;
        }

        let target = self.target_shard(key);
        if target == self.shard_id {
            self.load_local(key).await
        } else {
            let (tx, rx) = self.acquire_bool_responder();
            let msg = ShardMessage::TierLoad {
                key: Bytes::copy_from_slice(key),
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(false)
            } else {
                false
            };
            self.release_bool_responder(tx, rx);
            res
        }
    }

    pub async fn spill_all(&self) -> usize {
        let mut count = 0;
        let keys = self.local_db.borrow_mut().table.keys(b"*");
        for k in keys {
            if self.spill_local(&k).await {
                count += 1;
            }
        }
        count
    }

    pub fn gc_local(&self) -> usize {
        let tm = self.local_db.borrow().tier_manager.clone();
        if let Some(tm) = tm { tm.run_gc() } else { 0 }
    }

    pub async fn gc_all(&self) -> usize {
        let mut total = self.gc_local();
        for s in 0..self.num_shards {
            if s != self.shard_id {
                let (tx, rx) = self.acquire_pubsub_responder();
                if self.senders[s]
                    .send(ShardMessage::TierGc {
                        responder: tx.clone(),
                    })
                    .is_ok()
                {
                    total += rx.recv_async().await.unwrap_or(0);
                }
                self.release_pubsub_responder(tx, rx);
            }
        }
        total
    }
}
