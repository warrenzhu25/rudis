//! RDB/AOF persistence, streaming sync, replica apply, and Cluster wrappers for `Router`.

use super::*;

impl Router {
    /// Unix time of the last successful save, shared by all shards.
    pub fn lastsave(&self) -> u64 {
        crate::snapshot::state(self.base_port).last_save_unix()
    }

    pub async fn save_rdb(&self) -> Result<(), String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Background save already in progress".to_string());
        }
        let dirty_before = crate::snapshot::state(self.base_port).begin();
        crate::connection::RDB_BGSAVE_ABORTED.store(false, Ordering::SeqCst);
        let guard = SaveFlagGuard::new(self, Some(dirty_before));
        self.sync_aof().await;
        let res = self.perform_save_rdb(dirty_before).await;
        guard.disarm();
        res
    }

    /// The save step of `SHUTDOWN [SAVE|NOSAVE]` and SIGTERM. Returns an
    /// error if a snapshot was required and failed; callers must then keep
    /// running rather than exit and lose the data, as Redis does.
    ///
    /// First quiesces the server (`own_batches`: command batches of the
    /// caller's own still running, 1 from the SHUTDOWN command, 0 from a
    /// signal), so the snapshot holds every acknowledged write and none is
    /// acknowledged after it; a failed save lets commands run again.
    pub async fn save_before_shutdown(
        &self,
        save: Option<bool>,
        own_batches: usize,
    ) -> Result<(), String> {
        crate::asm::cancel_on_shutdown(self.base_port);
        crate::shutdown::quiesce(own_batches, crate::shutdown::CLIENT_DRAIN_TIMEOUT).await;
        let has_points = !crate::config::save_points(self.base_port).is_empty();
        if !crate::config::should_save_on_shutdown(save, has_points) {
            return Ok(());
        }
        let res = self.save_before_shutdown_inner().await;
        if res.is_err() {
            crate::shutdown::unquiesce();
        }
        res
    }

    async fn save_before_shutdown_inner(&self) -> Result<(), String> {
        // Let an in-flight BGSAVE finish rather than fail on "in progress".
        while self.is_saving.load(Ordering::SeqCst) {
            monoio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        crate::log_notice!("Saving the final RDB snapshot before exiting.");
        // `perform_save_rdb` logs "DB saved on disk".
        self.save_rdb().await?;
        Ok(())
    }

    pub async fn bgsave(&self) -> Result<(), String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Background save already in progress".to_string());
        }
        self.start_bgsave_locked();
        Ok(())
    }

    /// `BGSAVE [SCHEDULE]`, with Redis's replies: an RDB save already
    /// running is an error; so is an AOF rewrite, unless `schedule`, which
    /// queues the save to start once the rewrite ends. Returns the status
    /// line to reply.
    pub async fn bgsave_command(&self, schedule: bool) -> Result<&'static str, String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.start_bgsave_locked();
            return Ok("Background saving started");
        }
        if !crate::snapshot::aof_rewrite_state(self.base_port).in_progress() {
            return Err("Background save already in progress".to_string());
        }
        if !schedule {
            return Err(BGSAVE_BUSY_ERR.to_string());
        }
        let scheduled = crate::snapshot::bgsave_scheduled(self.base_port);
        if !scheduled.swap(true, Ordering::SeqCst) {
            let router = self.clone();
            monoio::spawn(async move {
                while router
                    .is_saving
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    if crate::shutdown::is_shutting_down() {
                        scheduled.store(false, Ordering::SeqCst);
                        return;
                    }
                    monoio::time::sleep(Duration::from_millis(10)).await;
                }
                scheduled.store(false, Ordering::SeqCst);
                router.start_bgsave_locked();
            });
        }
        Ok("Background saving scheduled")
    }

    /// Starts a background save; the caller holds `is_saving`.
    fn start_bgsave_locked(&self) {
        // Begin before replying so INFO right after +OK shows the save.
        let dirty_before = crate::snapshot::state(self.base_port).begin();
        crate::connection::RDB_BGSAVE_ABORTED.store(false, Ordering::SeqCst);
        let router_clone = self.clone();
        crate::log_notice!("Background saving started");
        monoio::spawn(async move {
            let guard = SaveFlagGuard::new(&router_clone, Some(dirty_before));
            router_clone.sync_aof().await;
            match router_clone.perform_save_rdb(dirty_before).await {
                Ok(()) => crate::log_notice!("Background saving terminated with success"),
                Err(_) => crate::log_warning!("Background saving error"),
            }
            guard.disarm();
        });
    }

    /// `BGREWRITEAOF`, with Redis's replies: a rewrite already running is
    /// an error; during a background save the rewrite is scheduled, to
    /// start once the save ends (INFO aof_rewrite_scheduled:1 meanwhile).
    /// Returns the status line to reply.
    pub async fn bgrewriteaof(&self) -> Result<&'static str, String> {
        if self
            .is_saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.start_rewrite_aof_locked();
            return Ok("Background append only file rewriting started");
        }
        if crate::snapshot::aof_rewrite_state(self.base_port).refuses_new_rewrite() {
            return Err("Background append only file rewriting already in progress".to_string());
        }
        let scheduled = crate::snapshot::aof_rewrite_scheduled(self.base_port);
        if !scheduled.swap(true, Ordering::SeqCst) {
            let router = self.clone();
            monoio::spawn(async move {
                while router
                    .is_saving
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    if crate::shutdown::is_shutting_down() {
                        scheduled.store(false, Ordering::SeqCst);
                        return;
                    }
                    monoio::time::sleep(Duration::from_millis(10)).await;
                }
                scheduled.store(false, Ordering::SeqCst);
                router.start_rewrite_aof_locked();
            });
        }
        Ok("Background append only file rewriting scheduled")
    }

    /// Starts a background AOF rewrite; the caller holds `is_saving`.
    fn start_rewrite_aof_locked(&self) {
        // Begin before replying so INFO right after +OK shows the rewrite
        // instead of the previous one's status.
        crate::snapshot::aof_rewrite_state(self.base_port).begin();
        crate::log_notice!("Background append only file rewriting started");
        let router_clone = self.clone();
        monoio::spawn(async move {
            let guard = SaveFlagGuard::new(&router_clone, None);
            let _ = router_clone.perform_rewrite_aof().await;
            guard.disarm();
        });
    }

    /// Sends `SetAppendonly` to every shard (this one directly).
    async fn set_appendonly_everywhere(&self, on: bool) -> Result<(), String> {
        let mut errors = Vec::new();
        if let Err(e) = crate::server::set_shard_appendonly(
            &self.aof_slot,
            &self.db_dir,
            self.shard_id,
            self.base_port,
            on,
        )
        .await
        {
            errors.push(e);
        }
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid == self.shard_id {
                continue;
            }
            let (tx, rx) = flume::bounded(1);
            let sent = sender
                .send(ShardMessage::SetAppendonly {
                    on,
                    dir: self.db_dir.clone(),
                    responder: tx,
                })
                .is_ok();
            match rx.recv_async().await {
                Ok(Ok(())) if sent => {}
                Ok(Err(e)) => errors.push(e),
                _ => errors.push(format!("shard {sid}: no reply")),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    /// `CONFIG SET appendonly yes` on a running server, as Redis does it:
    /// every shard starts logging writes at once, and a background rewrite
    /// writes the initial AOF (the dataset, then what was logged since).
    /// Until it ends INFO shows the rewrite and SHUTDOWN refuses to exit
    /// ("Writing initial AOF, can't exit."); if it fails AOF is turned off
    /// again. Waits for a save or rewrite already running to end first.
    pub async fn enable_aof(&self) -> Result<(), String> {
        if self.aof().is_some() {
            return Ok(());
        }
        if let Err(e) = self.set_appendonly_everywhere(true).await {
            let _ = self.set_appendonly_everywhere(false).await;
            return Err(e);
        }
        crate::aof::set_aof_on(self.base_port, true);
        crate::aof::set_aof_enabling(self.base_port, true);
        let router = self.clone();
        monoio::spawn(async move {
            // After a save or rewrite already running (Redis schedules it
            // the same way: INFO aof_rewrite_scheduled meanwhile).
            while router
                .is_saving
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                if !crate::aof::aof_enabling(router.base_port) {
                    return; // turned off meanwhile
                }
                monoio::time::sleep(Duration::from_millis(10)).await;
            }
            if !crate::aof::aof_enabling(router.base_port) {
                router.is_saving.store(false, Ordering::SeqCst);
                return;
            }
            let guard = SaveFlagGuard::new(&router, None);
            crate::snapshot::aof_rewrite_state(router.base_port).begin();
            crate::log_notice!("Background append only file rewriting started");
            let res = router.perform_rewrite_aof().await;
            guard.disarm();
            crate::aof::set_aof_enabling(router.base_port, false);
            if let Err(e) = res {
                crate::log_warning!(
                    "Writing the initial AOF failed ({}); turning AOF off again",
                    e
                );
                let _ = router.set_appendonly_everywhere(false).await;
                crate::aof::set_aof_on(router.base_port, false);
            }
        });
        Ok(())
    }

    /// `CONFIG SET appendonly no`: every shard makes what it logged durable
    /// and stops logging. An initial rewrite still running finishes on its
    /// own but is no longer used.
    pub async fn disable_aof(&self) -> Result<(), String> {
        if self.aof().is_none() {
            return Ok(());
        }
        crate::aof::set_aof_enabling(self.base_port, false);
        crate::aof::set_aof_on(self.base_port, false);
        // As Redis kills its rewrite child: the rewrite would only produce
        // a file nobody uses, and kept BGREWRITEAOF refused meanwhile.
        if crate::snapshot::aof_rewrite_state(self.base_port).cancel() {
            crate::log_notice!(
                "Killing running AOF rewrite child: stopping the background AOF rewrite"
            );
        }
        self.set_appendonly_everywhere(false).await
    }

    /// Rewrites every shard's AOF. Clears `is_saving` (set by
    /// `bgrewriteaof`) however it ends, and records the outcome for INFO.
    /// The flag is cleared first: once INFO shows the rewrite finished, a
    /// new BGREWRITEAOF must be accepted.
    pub async fn perform_rewrite_aof(&self) -> Result<usize, String> {
        let res = self.rewrite_all_shard_aofs().await;
        match &res {
            Ok(_) => {
                let (saved, skipped) = crate::asm::snapshot_counts(1);
                if skipped > 0 {
                    crate::log_notice!(
                        "AOF rewrite done, {} keys saved, {} keys skipped (slots being trimmed)",
                        saved,
                        skipped
                    );
                }
                crate::log_notice!("Background AOF rewrite terminated with success");
                crate::log_notice!("Background AOF rewrite finished successfully");
            }
            Err(e) => crate::log_warning!("[Shard {}] BGREWRITEAOF failed: {}", self.shard_id, e),
        }
        let state = crate::snapshot::aof_rewrite_state(self.base_port);
        if res.is_ok() {
            state.set_base_size(crate::aof::aof_files_size(&self.db_dir, self.num_shards));
        }
        self.is_saving.store(false, Ordering::SeqCst);
        state.finish(res.is_ok());
        res
    }

    async fn rewrite_all_shard_aofs(&self) -> Result<usize, String> {
        self.sync_aof().await;
        let mut total_rewritten = crate::aof::rewrite_shard_aof_live(
            &self.local_db,
            &self.db_dir,
            self.shard_id,
            self.aof().as_ref(),
            crate::aof::appendfsync_is_always(self.base_port),
        )
        .await
        .map_err(|e| format!("shard {}: {}", self.shard_id, e))?;

        // Remote shards rewritten sequentially one-by-one to eliminate concurrent 15-shard I/O and memory spikes
        let mut errors = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let sent = sender
                    .send(ShardMessage::RewriteAof {
                        dir: self.db_dir.clone(),
                        shard_id: sid,
                        responder: tx,
                    })
                    .is_ok();
                match rx.recv_async().await {
                    Ok(Ok(count)) if sent => total_rewritten += count,
                    Ok(Err(e)) => errors.push(format!("shard {}: {}", sid, e)),
                    _ => errors.push(format!("shard {}: no reply", sid)),
                }
            }
        }
        if errors.is_empty() {
            Ok(total_rewritten)
        } else {
            Err(errors.join("; "))
        }
    }

    /// Serializes every shard into one RDB. With `arm_replica`, each shard
    /// arms that replica's stream cut right after serializing (see
    /// `replication::FullSyncCut`). Fails if any shard can't serialize all
    /// its keys (a tiered value unreadable) or doesn't answer: a replica must
    /// never load a partial dataset.
    pub async fn generate_full_rdb(&self, arm_replica: Option<u64>) -> Result<Vec<u8>, String> {
        let mut full_rdb = Vec::new();
        let used_mem = self.local_db.borrow().total_used_memory() as u64;
        crate::redis_rdb::write_file_header(&mut full_rdb, used_mem);

        // Local shard chunk. Held replication bytes predate it: stream
        // them before the cut is armed, or the replica gets them twice.
        crate::replication::flush_stream_batch();
        let mut first_err = self
            .local_db
            .borrow_mut()
            .save_rdb_chunk(&mut full_rdb)
            .err()
            .map(|e| format!("shard {}: {}", self.shard_id, e));
        if let Some(id) = arm_replica
            && first_err.is_none()
        {
            crate::replication::get_replication_hub(self.base_port)
                .arm_full_sync(id, self.shard_id);
        }

        // Remote shard chunks. Every shard is waited for even after a
        // failure, so none is still serializing when the caller gives up.
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::SaveRdbChunk {
                        responder: tx,
                        arm_replica,
                    })
                    .is_ok()
                {
                    responders.push((sid, rx));
                } else if first_err.is_none() {
                    first_err = Some(format!("shard {} is not reachable", sid));
                }
            }
        }
        for (sid, rx) in responders {
            let err = match rx.recv_async().await {
                Ok(Ok(chunk)) => {
                    full_rdb.extend_from_slice(&chunk);
                    continue;
                }
                Ok(Err(e)) => format!("shard {}: {}", sid, e),
                Err(_) => format!("shard {} did not return its data", sid),
            };
            first_err.get_or_insert(err);
        }
        if let Some(e) = first_err {
            return Err(e);
        }

        if let Some((replid, offset, stream_db)) =
            crate::replication::get_replication_hub(self.base_port).saved_history()
        {
            crate::redis_rdb::write_repl_aux(&mut full_rdb, &replid, offset, stream_db);
        }
        full_rdb.push(0xFF);
        let crc = crate::table::crc64(&full_rdb);
        full_rdb.extend_from_slice(&crc.to_le_bytes());
        Ok(full_rdb)
    }

    /// Replaces the whole dataset with a master's full-sync RDB. If any
    /// shard fails to load it, every shard is left empty and the error is
    /// returned, so nothing half loaded is served as in sync.
    pub async fn restore_rdb_bytes(&self, data: Bytes) -> Result<(), String> {
        self.restore_rdb_bytes_verified(data, false).await
    }

    pub async fn restore_rdb_bytes_verified(
        &self,
        data: Bytes,
        crc_verified: bool,
    ) -> Result<(), String> {
        match self
            .load_full_sync_rdb_on_all_shards(data, crc_verified)
            .await
        {
            Ok(loaded) => {
                crate::server::set_rdb_last_load_keys_loaded(self.base_port, loaded);
                Ok(())
            }
            Err(e) => {
                // Shards that did load drop their part too.
                let _ = self
                    .load_full_sync_rdb_on_all_shards(Bytes::new(), false)
                    .await;
                Err(e)
            }
        }
    }

    /// Whether [`Self::restore_rdb_bytes_async`] can load `data`: the Redis
    /// encoding every rudis and Redis master sends. A file that may be in
    /// the legacy rudis encoding takes the blocking path.
    pub fn can_load_async(data: &[u8]) -> bool {
        data.starts_with(b"REDIS")
            && matches!(
                crate::redis_rdb::classify(data),
                crate::redis_rdb::FileKind::Redis
            )
    }

    /// Like [`Self::restore_rdb_bytes`], but asynchronously (a replica's
    /// `async_loading`): every shard loads its part into a fresh dataset
    /// between serving its clients from the old one, and only once all of
    /// them have loaded are the new datasets swapped in and the RDB's
    /// function libraries installed. If any shard fails, every shard keeps
    /// its old dataset. Each shard swaps on its own thread, so for a moment
    /// some shards serve the new dataset and others the old one.
    pub async fn restore_rdb_bytes_async(&self, data: Bytes) -> Result<(), String> {
        self.restore_rdb_bytes_async_verified(data, false).await
    }

    /// Starts an incremental streaming RDB load across all shards. Each shard
    /// spawns `run_stream_load` immediately and processes shard-owned raw RDB
    /// chunks in parallel as TCP bytes arrive from the primary.
    pub fn begin_stream_rdb_load(&self) -> Result<StreamRdbSession, String> {
        let aof_dir = self.aof().as_ref().map(|_| self.db_dir.clone());
        let mut chunk_txs = Vec::with_capacity(self.num_shards);
        let mut jobs = Vec::with_capacity(self.num_shards);
        let mut local_job = None;

        for (sid, sender) in self.senders.iter().enumerate() {
            let (chunk_tx, chunk_rx) = flume::bounded::<Vec<u8>>(64);
            let (loaded_tx, loaded_rx) = flume::bounded(1);
            let (commit_tx, commit_rx) = flume::bounded(1);
            let (done_tx, done_rx) = flume::bounded(1);
            let job = crate::shard::StreamLoad {
                chunk_rx,
                aof_dir: aof_dir.clone(),
                loaded: loaded_tx,
                commit: commit_rx,
                done: done_tx,
            };
            if sid == self.shard_id {
                local_job = Some(job);
            } else {
                sender
                    .send(ShardMessage::StreamLoadRdb(Box::new(job)))
                    .map_err(|_| format!("shard {sid} is gone"))?;
            }
            chunk_txs.push(chunk_tx);
            jobs.push((loaded_rx, commit_tx, done_rx));
        }

        if let Some(job) = local_job {
            let db = self.local_db.clone();
            let slot = self.aof_slot.clone();
            let sid = self.shard_id;
            monoio::spawn(async move {
                crate::shard::run_stream_load(&db, &slot, sid, job).await;
            });
        }

        Ok(StreamRdbSession { chunk_txs, jobs })
    }

    pub async fn restore_rdb_bytes_async_verified(
        &self,
        data: Bytes,
        crc_verified: bool,
    ) -> Result<(), String> {
        let aof_dir = self.aof().as_ref().map(|_| self.db_dir.clone());
        let mut jobs = Vec::new();
        let mut local_job = None;
        for (sid, sender) in self.senders.iter().enumerate() {
            let (loaded_tx, loaded_rx) = flume::bounded(1);
            let (commit_tx, commit_rx) = flume::bounded(1);
            let (done_tx, done_rx) = flume::bounded(1);
            let job = crate::shard::AsyncLoad {
                data: data.clone(),
                aof_dir: aof_dir.clone(),
                crc_verified,
                loaded: loaded_tx,
                commit: commit_rx,
                done: done_tx,
            };
            if sid == self.shard_id {
                local_job = Some(job);
            } else {
                sender
                    .send(ShardMessage::AsyncLoadRdb(Box::new(job)))
                    .map_err(|_| format!("shard {sid} is gone"))?;
            }
            jobs.push((loaded_rx, commit_tx, done_rx));
        }
        drop(data);
        if let Some(job) = local_job {
            let db = self.local_db.clone();
            let slot = self.aof_slot.clone();
            let (sid, n) = (self.shard_id, self.num_shards);
            monoio::spawn(async move {
                crate::shard::run_async_load(&db, &slot, sid, n, job).await;
            });
        }
        let mut result: Result<(u64, Vec<String>), String> = Ok((0, Vec::new()));
        for (loaded_rx, _, _) in &jobs {
            let shard_result = loaded_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the load".to_string()));
            result = match (result, shard_result) {
                (Ok((n, mut f)), Ok((m, g))) => {
                    f.extend(g);
                    Ok((n + m, f))
                }
                (Err(e), _) | (_, Err(e)) => Err(e),
            };
        }
        let commit = result.is_ok();
        if let Ok((_, functions)) = &result {
            self.forget_global_search_indices();
            for code in functions {
                if let Err(e) = crate::scripting::load_function(code, true) {
                    tracing::warn!("RDB load: skipping function library: {e}");
                }
            }
        }
        for (_, commit_tx, _) in &jobs {
            let _ = commit_tx.send(commit);
        }
        let mut swapped = Ok(());
        for (_, _, done_rx) in &jobs {
            let r = done_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the load".to_string()));
            swapped = swapped.and(r);
        }
        let (loaded, _) = result?;
        if let Err(e) = swapped {
            // Some shards may have swapped: drop every part, as a failed
            // blocking load does.
            let _ = self
                .load_full_sync_rdb_on_all_shards(Bytes::new(), false)
                .await;
            return Err(e);
        }
        crate::server::set_rdb_last_load_keys_loaded(self.base_port, loaded);
        Ok(())
    }

    /// Commits or aborts an incremental streaming RDB load started with
    /// [`Self::begin_stream_rdb_load`].
    pub async fn finish_stream_rdb_load(
        &self,
        session: StreamRdbSession,
        commit_requested: bool,
        staged_functions: &[String],
    ) -> Result<u64, String> {
        let StreamRdbSession { chunk_txs, jobs } = session;
        // Close all chunk channels so every shard exits its `chunk_rx` loop.
        drop(chunk_txs);

        let mut result: Result<u64, String> = Ok(0);
        for (loaded_rx, _, _) in &jobs {
            let shard_result = loaded_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the stream load".to_string()));
            result = match (result, shard_result) {
                (Ok(n), Ok(m)) => Ok(n + m),
                (Err(e), _) | (_, Err(e)) => Err(e),
            };
        }
        let commit = commit_requested && result.is_ok();
        if commit {
            self.forget_global_search_indices();
            for code in staged_functions {
                if let Err(e) = crate::scripting::load_function(code, true) {
                    tracing::warn!("Streaming RDB load: skipping function library: {e}");
                }
            }
        }
        for (_, commit_tx, _) in &jobs {
            let _ = commit_tx.send(commit);
        }
        let mut swapped = Ok(());
        for (_, _, done_rx) in &jobs {
            let r = done_rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the stream load".to_string()));
            swapped = swapped.and(r);
        }
        if !commit_requested {
            return Ok(0);
        }
        let loaded = result?;
        if let Err(e) = swapped {
            let _ = self
                .load_full_sync_rdb_on_all_shards(Bytes::new(), false)
                .await;
            return Err(e);
        }
        crate::server::set_rdb_last_load_keys_loaded(self.base_port, loaded);
        Ok(loaded)
    }

    /// Loads `data` on every shard; the keys loaded in all.
    /// A replica's full sync: every shard drops its dataset before the
    /// load, without blocking its clients for long (see
    /// [`flush_shard_for_full_sync`]).
    pub async fn flush_for_full_sync(&self) {
        let mut waits = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::FlushForFullSync { responder: tx })
                    .is_ok()
                {
                    waits.push(rx);
                }
            }
        }
        flush_shard_for_full_sync(&self.local_db).await;
        for rx in waits {
            let _ = rx.recv_async().await;
        }
    }

    async fn load_full_sync_rdb_on_all_shards(
        &self,
        data: Bytes,
        crc_verified: bool,
    ) -> Result<u64, String> {
        let aof_dir = self.aof().as_ref().map(|_| self.db_dir.clone());
        self.forget_global_search_indices();
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                sender
                    .send(ShardMessage::RestoreRdbChunk {
                        data: data.clone(),
                        aof_dir: aof_dir.clone(),
                        crc_verified,
                        responder: tx,
                    })
                    .map_err(|_| format!("shard {sid} is gone"))?;
                responders.push(rx);
            }
        }
        let local_writer = self.aof();
        let local_aof = aof_dir.as_deref().zip(local_writer.as_ref());
        let mut result = self.local_db.borrow_mut().load_full_sync_rdb(
            &data,
            self.shard_id,
            self.num_shards,
            local_aof,
            crc_verified,
        );
        for rx in responders {
            let shard_result = rx
                .recv_async()
                .await
                .unwrap_or_else(|_| Err("shard dropped the load".to_string()));
            result = result.and_then(|n| shard_result.map(|m| n + m));
        }
        result
    }

    /// Applies a replicated command, deferring commands for other shards
    /// into `batch` (one Vec per shard) until `flush_replica_batch`. Each
    /// shard still applies its commands in stream order; commands that span
    /// shards flush the batch first, so they see every earlier change.
    pub async fn apply_replica_command_batched(&self, cmd: Command, batch: &mut [Vec<Command>]) {
        if crate::asm::trimming_any() {
            crate::asm::wait_trim_for(self, &cmd, batch).await;
        }
        match crate::connection::target_shard_of_cmd(&cmd, self.num_shards) {
            Some(target) if target == self.shard_id => {
                let mut dummy_out = Vec::new();
                crate::connection::apply_replicated_command(
                    &cmd,
                    &mut self.local_db.borrow_mut(),
                    &mut dummy_out,
                    self.aof().as_deref(),
                );
            }
            Some(target) if target < batch.len() => batch[target].push(cmd),
            _ => {
                self.flush_replica_batch(batch).await;
                self.execute_replica_command(cmd).await;
            }
        }
    }

    /// Sends each shard its deferred replicated commands in one message and
    /// waits until all of them are applied.
    pub async fn flush_replica_batch(&self, batch: &mut [Vec<Command>]) {
        self.send_replica_batch(batch).wait().await;
    }

    /// Sends each shard its deferred replicated commands in one message,
    /// without waiting: the returned batch completes once every shard
    /// applied its part. A shard applies its messages in order, so later
    /// commands for it still follow.
    pub fn send_replica_batch(&self, batch: &mut [Vec<Command>]) -> ReplicaBatchInFlight {
        let cur_db = crate::connection::CURRENT_DB.get();
        let (tx, rx) = flume::unbounded();
        let mut pending = 0;
        for (target, cmds) in batch.iter_mut().enumerate() {
            if cmds.is_empty() {
                continue;
            }
            let msg = ShardMessage::ExecuteReplicaCmds {
                db: cur_db,
                cmds: std::mem::take(cmds),
                responder: tx.clone(),
            };
            // Counted before it can be applied (see
            // `ReplicationHub::replica_batches_in_flight`).
            let hub = crate::replication::cached_hub(self.base_port);
            hub.replica_batches_in_flight
                .fetch_add(1, atomic::Ordering::AcqRel);
            if self.senders[target].send(msg).is_ok() {
                pending += 1;
            } else {
                hub.replica_batches_in_flight
                    .fetch_sub(1, atomic::Ordering::AcqRel);
            }
        }
        ReplicaBatchInFlight { rx, pending }
    }

    /// Applies a replicated command on shard `target` and waits for it.
    async fn apply_replica_on(&self, target: usize, cmd: Command) {
        if target == self.shard_id {
            let mut dummy_out = Vec::new();
            crate::connection::apply_replicated_command(
                &cmd,
                &mut self.local_db.borrow_mut(),
                &mut dummy_out,
                self.aof().as_deref(),
            );
        } else {
            let (tx, rx) = self.acquire_notify_channel();
            let msg = ShardMessage::ExecuteReplicaCmd {
                db: crate::connection::CURRENT_DB.get(),
                cmd: Box::new(cmd),
                responder: tx.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = rx.recv_async().await;
            }
            self.release_notify_channel(tx, rx);
        }
    }

    /// The shard owning every key of `cmd`, if it has keys and one shard owns
    /// them all.
    pub(super) fn sole_key_owner(&self, cmd: &Command) -> Option<usize> {
        let mut owner = None;
        let mut mixed = false;
        crate::connection::for_each_cmd_key(cmd, |k| {
            let t = self.target_shard(k);
            match owner {
                None => owner = Some(t),
                Some(o) if o != t => mixed = true,
                _ => {}
            }
        });
        if mixed { None } else { owner }
    }

    pub async fn execute_replica_command(&self, cmd: Command) {
        if let Some(target) = crate::connection::target_shard_of_cmd(&cmd, self.num_shards) {
            self.apply_replica_on(target, cmd).await;
        } else {
            match cmd {
                // The master's slot import markers.
                Command::SyncSlots(args) => {
                    if args.first().is_some_and(|a| a.eq_ignore_ascii_case(b"EXT")) {
                        crate::asm::load_ext(self, &args).await;
                    } else {
                        crate::asm::apply_replicated_syncslots(self.base_port, &args);
                    }
                }
                // The master trims slots: so do we.
                Command::Trimslots(ranges) => crate::asm::trim_slots(self, &ranges),
                // Delivered to this replica's subscribers on every shard.
                Command::Publish { .. } | Command::Spublish { .. } => {
                    let mut dummy_out = Vec::new();
                    crate::connection::apply_replicated_command(
                        &cmd,
                        &mut self.local_db.borrow_mut(),
                        &mut dummy_out,
                        self.aof().as_deref(),
                    );
                }
                Command::Select(idx) => {
                    let start = std::time::Instant::now();
                    let db_idx = idx as usize;
                    crate::connection::CURRENT_DB.set(db_idx);
                    self.local_db.borrow_mut().select_db(db_idx);
                    crate::connection::record_replica_cmd_stats(
                        &Command::Select(idx),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Flushdb => {
                    let start = std::time::Instant::now();
                    let cur_db = crate::connection::CURRENT_DB.get();
                    {
                        let mut db = self.local_db.borrow_mut();
                        db.select_db(cur_db);
                        db.flushdb();
                    }
                    crate::connection::touch_watched_keys_on_flushdb(self.port, cur_db);
                    for (sid, sender) in self.senders.iter().enumerate() {
                        if sid != self.shard_id {
                            let (tx, rx) = self.acquire_notify_channel();
                            if sender
                                .send(ShardMessage::FlushDb {
                                    db: cur_db,
                                    responder: tx.clone(),
                                })
                                .is_ok()
                            {
                                let _ = rx.recv_async().await;
                            }
                            self.release_notify_channel(tx, rx);
                        }
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Flushdb,
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Flushall => {
                    let start = std::time::Instant::now();
                    self.local_db.borrow_mut().flushall();
                    crate::connection::touch_watched_keys_on_flushall(self.port);
                    for (sid, sender) in self.senders.iter().enumerate() {
                        if sid != self.shard_id {
                            let (tx, rx) = self.acquire_notify_channel();
                            if sender
                                .send(ShardMessage::FlushAll {
                                    responder: tx.clone(),
                                })
                                .is_ok()
                            {
                                let _ = rx.recv_async().await;
                            }
                            self.release_notify_channel(tx, rx);
                        }
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Flushall,
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Swapdb { db1, db2 } => {
                    let start = std::time::Instant::now();
                    let (d1, d2) = (db1.max(0) as usize, db2.max(0) as usize);
                    self.local_db.borrow_mut().swap_dbs(d1, d2);
                    crate::connection::touch_watched_keys_on_swapdb(self.port, d1, d2);
                    for (sid, sender) in self.senders.iter().enumerate() {
                        if sid != self.shard_id {
                            let (tx, rx) = self.acquire_notify_channel();
                            if sender
                                .send(ShardMessage::SwapDb {
                                    db1: d1,
                                    db2: d2,
                                    responder: tx.clone(),
                                })
                                .is_ok()
                            {
                                let _ = rx.recv_async().await;
                            }
                            self.release_notify_channel(tx, rx);
                        }
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Swapdb { db1, db2 },
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Mset(pairs) => {
                    let start = std::time::Instant::now();
                    for (k, v) in pairs {
                        self.set(k, v, None).await;
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Mset(Vec::new()),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                // Multi-key deletes route each key to its owner: the shard
                // applying the stream does not own them all (master shards
                // log `UNLINK` batches of their own keys).
                Command::Del(keys) => {
                    let start = std::time::Instant::now();
                    for k in keys {
                        self.del(k).await;
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Del(smallvec::SmallVec::new()),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                Command::Unlink(keys) => {
                    let start = std::time::Instant::now();
                    for k in keys {
                        self.del(k).await;
                    }
                    crate::connection::record_replica_cmd_stats(
                        &Command::Unlink(smallvec::SmallVec::new()),
                        start.elapsed().as_nanos() as u64,
                    );
                }
                // The master logs CRDT changes per shard, but they arrive
                // here on one stream: hand each shard the keys it owns.
                Command::CrdtMerge(payload) => {
                    if let Ok(parts) = self.split_crdt_payload(&payload) {
                        for (sid, part) in parts {
                            self.apply_replica_on(sid, Command::CrdtMerge(part)).await;
                        }
                    }
                }
                // Every master shard logs the same absolute cutoff, so
                // applying it to every shard is exact (and idempotent).
                Command::CrdtGc(horizon) => {
                    for sid in 0..self.num_shards {
                        self.apply_replica_on(sid, Command::CrdtGc(horizon)).await;
                    }
                }
                _ => {
                    // A command whose keys one other shard owns must run
                    // there, not on the shard reading the stream.
                    if let Some(owner) = self.sole_key_owner(&cmd)
                        && owner != self.shard_id
                    {
                        self.apply_replica_on(owner, cmd).await;
                        return;
                    }
                    crate::connection::execute_cross_shard_replica_command(self, cmd).await;
                }
            }
        }
    }

    /// Writes the RDB for a save whose state the caller began with
    /// `snapshot::state(..).begin()`, which returned `dirty_before`.
    pub async fn perform_save_rdb(&self, dirty_before: u64) -> Result<(), String> {
        static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let tmp_id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_filename = self
            .db_dir
            .join(format!("temp-{}-{}.rdb", std::process::id(), tmp_id));
        let res = self.write_rdb_file(&tmp_filename).await;
        match res {
            Ok(()) => {
                let (saved, skipped) = crate::asm::snapshot_counts(0);
                if skipped > 0 {
                    crate::log_notice!(
                        "BGSAVE done, {} keys saved, {} keys skipped (slots being trimmed)",
                        saved,
                        skipped
                    );
                }
                crate::log_notice!("DB saved on disk")
            }
            Err(ref e) => {
                crate::log_warning!("Error saving DB on disk: {}", e);
                let _ = std::fs::remove_file(&tmp_filename);
            }
        }
        // Clear the flag on every path, or one failed save blocks all later ones.
        // Clear it before `finish` so a save seen as finished is not still
        // holding the flag.
        self.is_saving.store(false, Ordering::SeqCst);
        let state = crate::snapshot::state(self.base_port);
        match &res {
            Err(e) if e == SAVE_ABORTED => state.abandon(),
            _ => state.finish(dirty_before, res.is_ok()),
        }
        res
    }

    async fn write_rdb_file(&self, tmp_filename: &std::path::Path) -> Result<(), String> {
        let filename = self.db_dir.join(crate::config::dbfilename(self.base_port));

        // CRC64 and write/fsync of a large dump take hundreds of ms; doing them
        // here would stall every client on this shard. A writer thread does them
        // instead. Shards stream ~4 MB pieces through a rendezvous channel,
        // so only a few pieces are alive at once, however big the dataset.
        let (chunk_tx, chunk_rx) = flume::bounded::<Option<Vec<u8>>>(0);
        let (done_tx, done_rx) = flume::bounded::<Result<(), String>>(1);
        let tmp_path = tmp_filename.to_path_buf();
        let mut header = Vec::new();
        let used_mem = self.local_db.borrow().total_used_memory() as u64;
        crate::redis_rdb::write_file_header(&mut header, used_mem);
        std::thread::Builder::new()
            .name("rdb-writer".into())
            .spawn(move || {
                let _ = done_tx.send(Self::rdb_writer(&tmp_path, &filename, &header, chunk_rx));
            })
            .map_err(|e| e.to_string())?;

        let mut produced = self.produce_rdb_chunks(&chunk_tx).await;
        if let Ok(Some((replid, offset, stream_db))) = &produced {
            let (replid, offset, stream_db) = (replid.clone(), *offset, *stream_db);
            let mut aux = Vec::new();
            crate::redis_rdb::write_repl_aux(&mut aux, &replid, offset, stream_db);
            if chunk_tx.send_async(Some(aux)).await.is_err() {
                produced = Err(WRITER_GONE.to_string());
            }
        }
        if produced.is_ok() {
            // If the writer already failed it has hung up; its error is
            // reported below.
            let _ = chunk_tx.send_async(None).await;
        }
        drop(chunk_tx);
        // Always wait for the writer, so the caller's cleanup of the temp file
        // cannot race with the writer still creating or writing it.
        let written = done_rx
            .recv_async()
            .await
            .unwrap_or_else(|_| Err("rdb writer thread died".to_string()));
        match produced {
            Err(e) if e != WRITER_GONE => Err(e),
            _ => written,
        }
    }

    /// Streams every shard's keyspace, one shard after another, into
    /// `chunk_tx`, as it was at one point in time: every shard starts a
    /// copy-on-write image (see [`crate::shard::AofImage`]) with cross-shard
    /// writes held back, so a write spanning shards is in the file whole or
    /// not at all, as with Redis's forked child. Returns the replication
    /// history the file may carry (see `ReplicationHub::saved_history`):
    /// only if it matches the images, i.e. it did not move while they
    /// started (on a replica, no batch of the master's stream applies then).
    async fn produce_rdb_chunks(
        &self,
        chunk_tx: &flume::Sender<Option<Vec<u8>>>,
    ) -> Result<Option<(String, u64, usize)>, String> {
        let stats_by_db = self.keyspace_stats_by_db().await;
        if !stats_by_db.is_empty() {
            let mut resize_buf = Vec::new();
            let mut db_ids: Vec<usize> = stats_by_db.keys().copied().collect();
            db_ids.sort_unstable();
            for db_idx in db_ids {
                if let Some(&(keys, expires, _)) = stats_by_db.get(&db_idx)
                    && keys > 0
                {
                    if db_idx != 0 {
                        crate::redis_rdb::write_selectdb(&mut resize_buf, db_idx);
                    }
                    crate::redis_rdb::write_resizedb(&mut resize_buf, keys as u64, expires as u64);
                }
            }
            if stats_by_db.keys().any(|&d| d != 0) {
                crate::redis_rdb::write_selectdb(&mut resize_buf, 0);
            }
            if !resize_buf.is_empty() && chunk_tx.send_async(Some(resize_buf)).await.is_err() {
                return Err(WRITER_GONE.to_string());
            }
        }
        let history = self.start_save_images().await?;
        let mut guard = SaveImagesGuard {
            router: self,
            armed: true,
        };
        // Shards stream in turn (each finishes before the next starts), so
        // pieces from different shards never interleave.
        for sid in 0..self.num_shards {
            loop {
                if crate::connection::RDB_BGSAVE_ABORTED.load(Ordering::SeqCst) {
                    return Err(SAVE_ABORTED.to_string());
                }
                let step = if sid == self.shard_id {
                    let step = crate::shard::save_image_step(self);
                    crate::mailbox::yield_now().await;
                    step
                } else {
                    let (tx, rx) = flume::bounded(1);
                    self.senders[sid]
                        .send(ShardMessage::SaveImageStep { responder: tx })
                        .map_err(|_| format!("shard {sid} is not reachable"))?;
                    rx.recv_async()
                        .await
                        .unwrap_or_else(|_| Err(format!("shard {sid} did not return its data")))
                };
                let (piece, done) = step.map_err(|e| format!("shard {sid}: {e}"))?;
                if !piece.is_empty() && chunk_tx.send_async(Some(piece)).await.is_err() {
                    return Err(WRITER_GONE.to_string());
                }
                // `rdb-key-save-delay`: lets tests act while a save runs,
                // however fast this build walks the images.
                crate::aof::rewrite_key_save_delay().await;
                if done {
                    break;
                }
            }
        }
        // Every shard removed its image with its last piece.
        guard.armed = false;
        if crate::connection::RDB_BGSAVE_ABORTED.load(Ordering::SeqCst) {
            return Err(SAVE_ABORTED.to_string());
        }
        Ok(history)
    }

    /// Starts every shard's SAVE image at one point (see
    /// [`Self::produce_rdb_chunks`]); returns the replication history that
    /// matches them, if any. On an error no image is left installed.
    async fn start_save_images(&self) -> Result<Option<(String, u64, usize)>, String> {
        let hub = crate::replication::get_replication_hub(self.base_port);
        let apply = if hub.is_slave() {
            Some(hub.lock_apply().await)
        } else {
            None
        };
        let history_before = hub.saved_history();
        let paused = self.pause_cross_shard_writes().await;
        let mut guard = SaveImagesGuard {
            router: self,
            armed: true,
        };
        let mut first_err = crate::shard::start_save_image(&self.local_db.borrow())
            .err()
            .map(|e| format!("shard {}: {}", self.shard_id, e));
        let mut responders = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid == self.shard_id {
                continue;
            }
            let (tx, rx) = flume::bounded(1);
            if sender
                .send(ShardMessage::StartSaveImage { responder: tx })
                .is_ok()
            {
                responders.push((sid, rx));
            } else {
                first_err.get_or_insert(format!("shard {sid} is not reachable"));
            }
        }
        for (sid, rx) in responders {
            match rx.recv_async().await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    first_err.get_or_insert(format!("shard {sid}: {e}"));
                }
                Err(_) => {
                    first_err.get_or_insert(format!("shard {sid} did not start its image"));
                }
            }
        }
        drop(paused);
        let history_after = hub.saved_history();
        drop(apply);
        if let Some(e) = first_err {
            return Err(e);
        }
        guard.armed = false;
        Ok(history_before.filter(|h| Some(h) == history_after.as_ref()))
    }

    /// Body of the `rdb-writer` thread: header, chunks, EOF + CRC64, fsync,
    /// atomic rename. A channel closed without the `None` terminator aborts.
    fn rdb_writer(
        tmp_filename: &std::path::Path,
        filename: &std::path::Path,
        header: &[u8],
        chunks: flume::Receiver<Option<Vec<u8>>>,
    ) -> Result<(), String> {
        use std::io::Write;
        let file = std::fs::File::create(tmp_filename).map_err(|e| e.to_string())?;
        let mut out = std::io::BufWriter::with_capacity(1 << 20, file);

        out.write_all(header).map_err(|e| e.to_string())?;
        let mut crc = crate::table::crc64(header);
        loop {
            match chunks.recv() {
                Ok(Some(chunk)) => {
                    if !chunk.is_empty() {
                        crc = crate::table::crc64_update(crc, &chunk);
                        out.write_all(&chunk).map_err(|e| e.to_string())?;
                    }
                }
                Ok(None) => break,
                Err(_) => return Err("save aborted".to_string()),
            }
        }

        let eof = [0xFF];
        crc = crate::table::crc64_update(crc, &eof);
        out.write_all(&eof).map_err(|e| e.to_string())?;
        out.write_all(&crc.to_le_bytes())
            .map_err(|e| e.to_string())?;
        let file = out.into_inner().map_err(|e| e.error().to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        std::fs::rename(tmp_filename, filename).map_err(|e| e.to_string())?;
        let _ = crate::aof::sync_parent_dir(filename);
        Ok(())
    }

    pub fn my_id(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).my_id()
    }

    pub fn my_shard_id(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).my_shard_id()
    }

    pub fn cluster_meet(&self, ip: String, port: u16) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_meet(&ip, port)
    }

    pub fn cluster_nodes(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).cluster_nodes()
    }

    pub fn cluster_info(&self) -> String {
        crate::cluster::get_cluster_hub(self.base_port).cluster_info()
    }

    pub fn cluster_failover(&self, force: bool) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_failover(force)
    }

    pub fn cluster_reset(&self, hard: bool) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_reset(hard)
    }

    pub fn cluster_forget(&self, node_id: &str) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_forget(node_id)
    }

    pub fn cluster_replicate(&self, node_id: &str) -> Result<(String, u16), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_replicate(node_id)
    }

    pub fn cluster_slots(&self, out: &mut Vec<u8>) {
        crate::cluster::get_cluster_hub(self.base_port).cluster_slots(out, self.num_shards);
    }

    pub fn cluster_shards(&self, out: &mut Vec<u8>) {
        crate::cluster::get_cluster_hub(self.base_port).cluster_shards(out);
    }

    pub fn cluster_links(&self, out: &mut Vec<u8>) {
        crate::cluster::get_cluster_hub(self.base_port).cluster_links(out);
    }

    pub fn cluster_addslots(&self, slots: &[u16]) -> Result<(), String> {
        let res = crate::cluster::get_cluster_hub(self.base_port).cluster_addslots(slots);
        if res.is_ok() {
            for &s in slots {
                self.set_slot_state(s, crate::shard::SlotState::Stable);
                self.set_slot_owner(s, slot_to_shard(s, self.num_shards));
            }
        }
        res
    }

    pub fn cluster_delslots(&self, slots: &[u16]) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_delslots(slots)
    }

    pub fn cluster_addslotsrange(&self, ranges: &[(u16, u16)]) -> Result<(), String> {
        let res = crate::cluster::get_cluster_hub(self.base_port).cluster_addslotsrange(ranges);
        if res.is_ok() {
            for &(start, end) in ranges {
                for s in start..=end {
                    self.set_slot_state(s, crate::shard::SlotState::Stable);
                    self.set_slot_owner(s, slot_to_shard(s, self.num_shards));
                }
            }
        }
        res
    }

    pub fn cluster_delslotsrange(&self, ranges: &[(u16, u16)]) -> Result<(), String> {
        crate::cluster::get_cluster_hub(self.base_port).cluster_delslotsrange(ranges)
    }
}
