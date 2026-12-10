//! Pipelines executed as batches per shard (squashing).

use super::*;

#[inline(always)]
pub(crate) fn is_special_pipeline_cmd(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Subscribe(_)
            | Command::Psubscribe(_)
            | Command::Ssubscribe(_)
            | Command::Psync { .. }
            | Command::Sync
            | Command::DflyFlow { .. }
            | Command::SyncSlots(_)
            | Command::Multi
            | Command::Exec
            | Command::Discard
            | Command::Watch(_)
            | Command::Unwatch
            | Command::Blpop { .. }
            | Command::Brpop { .. }
            | Command::Blmove { .. }
            | Command::Blmovem { .. }
            | Command::Blmpop { .. }
            | Command::Bzpopmin { .. }
            | Command::Bzpopmax { .. }
            | Command::Bzmpop { .. }
            | Command::Hello { .. }
            | Command::Reset
            | Command::Auth { .. }
            | Command::Acl(_)
            | Command::Tier(_)
            | Command::Autotune(_)
            | Command::TimeSeries { .. }
            | Command::KafkaReplicate { .. }
            | Command::ConfigGet(_)
            | Command::ConfigSet(_)
            | Command::Xread {
                block_ms: Some(_),
                ..
            }
            | Command::Xreadgroup {
                block_ms: Some(_),
                ..
            }
            | Command::DflyCluster(_)
            | Command::DflyMigrate(_)
            | Command::Stick(_)
            | Command::Unstick(_)
            | Command::MemcachedStats
            | Command::MemcachedVersion
            | Command::MemcachedQuit
            | Command::Quit
            | Command::Wait { .. }
            | Command::WaitAof { .. }
            // Changes whether the commands after it reply; the squashed path
            // only applies the reply mode in effect when the batch started.
            | Command::Client(ClientSubcommand::Reply(_))
            | Command::Select(_)
            | Command::Move { .. }
            | Command::Swapdb { .. }
            | Command::Flushdb
            | Command::Flushall
            | Command::Copy {
                destination_db: Some(_),
                ..
            }
    )
}

/// Per-connection state and reusable scratch passed into
/// [`execute_commands_squashed`].
pub(crate) struct SquashCtx<'a> {
    pub(crate) router: &'a Router,
    pub(crate) responders: &'a [std::sync::Arc<crate::mailbox::BatchResponder>],
    pub(crate) remote_batches: &'a mut [Vec<(usize, u64, Command)>],
    pub(crate) items_pool: &'a mut Vec<Vec<(usize, u64, Command)>>,
    pub(crate) responses: &'a mut Vec<CompactResp>,
    pub(crate) client_id: u64,
    pub(crate) client_registry: &'a RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    pub(crate) out: &'a mut Vec<u8>,
    pub(crate) asking: &'a mut bool,
    pub(crate) authenticated: &'a mut bool,
    pub(crate) auth_user: &'a mut String,
    /// Commands handed to `execute_command`, which counts them itself.
    pub(crate) fallbacks: &'a mut u64,
}

pub(crate) async fn execute_commands_squashed(
    commands: &mut Vec<Command>,
    has_special: bool,
    ctx: SquashCtx<'_>,
) -> bool {
    let initial_db = ctx
        .client_registry
        .borrow()
        .get(&ctx.client_id)
        .map(|c| c.db)
        .unwrap_or_else(|| CURRENT_DB.get());
    let router = ctx.router;
    let fut = execute_commands_squashed_inner(commands, has_special, ctx);
    #[cfg(debug_assertions)]
    let fut = Box::pin(fut);
    WithCurrentDb {
        router,
        db: initial_db,
        fut,
    }
    .await
    .1
}

// `local_db` is explicitly dropped before every `.await` and re-borrowed
// afterward; clippy flags the binding because it stays in scope across the
// loop. Keeping it borrowed across synchronous commands avoids a RefCell
// borrow per command in the hot pipeline loop.
#[allow(clippy::await_holding_refcell_ref)]
pub(crate) async fn execute_commands_squashed_inner(
    commands: &mut Vec<Command>,
    has_special: bool,
    ctx: SquashCtx<'_>,
) -> bool {
    let SquashCtx {
        router,
        responders,
        remote_batches,
        items_pool,
        responses,
        client_id,
        client_registry,
        out,
        asking,
        authenticated,
        auth_user,
        fallbacks,
    } = ctx;
    if let Some(c) = client_registry.borrow_mut().get_mut(&client_id) {
        CURRENT_CLIENT_RESP3.set(c.is_resp3);
        CURRENT_DB.set(c.db);
        c.last_active = crate::cycleclock::approx_instant();
        if let Some(last_cmd) = commands.last() {
            c.last_cmd = get_cmd_name(last_cmd);
        }
    }
    let mut _rb_guard = Some(crate::router::acquire_rebalance_inflight(router.shard_id).await);
    let mut can_squash = *authenticated;
    // During a full-sync load, `execute_command` answers -LOADING.
    if can_squash && crate::replication::is_loading(router.base_port) {
        can_squash = false;
    }
    // On a read-only replica `execute_command` answers writes -READONLY;
    // batched, pipelined writes were applied (and the replica diverged).
    if can_squash
        && crate::replication::HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
        && REPLICA_READ_ONLY.load(Ordering::Relaxed)
        && crate::replication::cached_hub(router.base_port).is_slave()
        && batch_has_writes(commands)
    {
        can_squash = false;
    }
    // On a writable replica, `execute_command` notes the keys clients
    // write so the replica can expire them (batched writes would skip it).
    if can_squash
        && crate::replication::HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
        && !REPLICA_READ_ONLY.load(Ordering::Relaxed)
        && crate::replication::cached_hub(router.base_port).is_slave()
        && batch_has_writes(commands)
    {
        can_squash = false;
    }
    // While persistence fails, `execute_command` answers writes -MISCONF.
    if can_squash && persistence_misconf(router).is_some() {
        can_squash = false;
    }
    // While a script runs past its time limit, `execute_command` answers
    // -BUSY; batched, the commands would also run on a shard whose script
    // is only suspended, breaking its atomicity.
    if can_squash && crate::scripting::script_busy(router.port) {
        can_squash = false;
    }
    // With keyspace notifications on, a pipeline is batched only if every
    // command emits its events the same way when batched.
    if can_squash && NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) != 0 {
        can_squash = commands.iter().all(notifies_same_when_batched);
    }
    if can_squash {
        let acl = if crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed) || auth_user != "default" {
            Some(crate::acl::get_acl_for_port(router.port))
        } else {
            None
        };
        let acl_guard = acl.as_ref().map(|a| a.read());
        let user = acl_guard.as_ref().and_then(|g| g.users.get(auth_user));

        let hub = if crate::cluster::has_active_cluster(router.base_port) {
            let h = crate::cluster::get_cluster_hub(router.base_port);
            if !h.nodes.read().is_empty() {
                Some(h)
            } else {
                None
            }
        } else {
            None
        };
        let my_slots_guard = hub.as_ref().map(|h| h.my_slots.read());
        let is_cluster = router.cluster_enabled || my_slots_guard.is_some();
        let has_dynamic_owners = !router.slot_owners.borrow().is_empty();
        if has_special || user.is_some() || is_cluster || has_dynamic_owners {
            for cmd in commands.iter() {
                if is_special_pipeline_cmd(cmd) {
                    can_squash = false;
                    break;
                }
                if let Some(user) = &user
                    && acl_check_user_cmd(user, cmd).is_some()
                {
                    can_squash = false;
                    break;
                }
                if is_cluster || has_dynamic_owners {
                    let mut first_slot: Option<u16> = None;
                    let mut first_shard: Option<usize> = None;
                    let mut invalid_slot = false;
                    let mut has_keys = false;
                    for_each_cmd_key(cmd, |k| {
                        has_keys = true;
                        let slot = key_slot(k);
                        if let Some(fs) = first_slot {
                            if is_cluster && fs != slot {
                                invalid_slot = true;
                            }
                        } else {
                            first_slot = Some(slot);
                        }
                        if has_dynamic_owners {
                            let shard = router.target_shard(k);
                            if let Some(fsh) = first_shard {
                                if fsh != shard
                                    && !matches!(
                                        cmd,
                                        Command::Mget(_)
                                            | Command::Mset(_)
                                            | Command::Del(_)
                                            | Command::Unlink(_)
                                            | Command::Exists(_)
                                            | Command::Touch(_)
                                    )
                                {
                                    invalid_slot = true;
                                }
                            } else {
                                first_shard = Some(shard);
                            }
                        }
                        if is_cluster {
                            if router.get_slot_state(slot) != crate::shard::SlotState::Stable {
                                invalid_slot = true;
                            }
                            if let Some(my_slots) = &my_slots_guard {
                                let owns_slot =
                                    my_slots.iter().any(|&(s, e)| slot >= s && slot <= e);
                                if !owns_slot {
                                    invalid_slot = true;
                                }
                            }
                        }
                    });
                    if invalid_slot {
                        can_squash = false;
                        break;
                    }
                    if is_cluster
                        && !has_keys
                        && !matches!(
                            cmd,
                            Command::Ping(_)
                                | Command::Quit
                                | Command::Time
                                | Command::Echo(_)
                                | Command::Readonly
                                | Command::Readwrite
                                | Command::CommandCount
                                | Command::CommandList
                                | Command::Latency(_)
                                | Command::PubsubHelp
                                | Command::FunctionStats
                                | Command::FunctionKill
                        )
                    {
                        can_squash = false;
                        break;
                    }
                }
            }
        }
    }

    // Cross-shard MSET / MGET are atomic via key-striped epoch seqlocks
    // (`router::XShardKeyWriteGuard` / `router::XShardKeyReadSnap`), so even
    // mixed MGET + MSET pipelines stay squashed and run lock-free across all
    // cores whenever their key stripes are disjoint.
    let mut mixed_mget_active = false;
    if can_squash && router.num_shards > 1 {
        for cmd in commands.iter() {
            if let Command::Mget(keys) = cmd
                && keys_span_shards(keys, |k| router.target_shard(k))
            {
                mixed_mget_active = true;
                break;
            }
        }
    }

    if !can_squash {
        drop(_rb_guard.take());
        let mut should_close = false;
        for cmd in commands.drain(..) {
            *fallbacks += 1;
            if execute_command(
                cmd,
                router,
                client_id,
                client_registry,
                out,
                asking,
                authenticated,
                auth_user,
            )
            .await
            {
                should_close = true;
            }
        }
        return should_close;
    }

    *asking = false;

    let n = commands.len();
    responses.clear();
    responses.resize(n, CompactResp::empty());
    let mut local_buf = Vec::new();
    let mut should_close = false;
    // Cross-shard MSETs are dispatched without awaiting so that every command in
    // the pipeline is in flight before we pay a single round-trip stall. These hold
    // the handles until the gather phase below.
    // MGETs and multi-key DEL/EXISTS are folded into the per-shard batches: (pipeline idx, first slot, keys).
    let mut folded_mgets: Vec<(usize, usize, usize)> = Vec::new();
    let mut folded_int_sums: Vec<(usize, usize, usize)> = Vec::new();
    let mut durable_pub_batches: std::collections::HashMap<
        Bytes,
        Vec<crate::kafka::protocol::KafkaRecord>,
    > = std::collections::HashMap::new();
    let mut inflight_msets: Vec<(
        usize,
        crate::router::MsetInFlight,
        Option<crate::router::XShardKeyWriteGuard>,
    )> = Vec::new();
    let mut pending_mget_snaps: Vec<(usize, Vec<bytes::Bytes>, crate::router::XShardKeyReadSnap)> =
        Vec::new();
    let mut folded_mset_guards: smallvec::SmallVec<[crate::router::XShardKeyWriteGuard; 4]> =
        smallvec::SmallVec::new();
    let mut local_cold_gets: smallvec::SmallVec<[(usize, bytes::Bytes); 8]> =
        smallvec::SmallVec::new();
    let mut pending_promotes: smallvec::SmallVec<[(usize, bytes::Bytes, u64, u64); 2]> =
        smallvec::SmallVec::new();
    let mut has_remote_write = false;

    // Shards with queued remote commands in the current flush window, and
    // union of all shards flushed during this pipeline (for slowlog harvest).
    let mut remote_targets = crate::shardset::ShardSet::new();
    let mut flushed_targets = crate::shardset::ShardSet::new();

    // 1. Process local shard commands immediately in-place; bucket remote commands by shard
    let mut has_local_writes = false;
    let is_resp3 = CURRENT_CLIENT_RESP3.get();
    // Write fast paths skip AOF, replication and keyspace notifications; when
    // any of those is needed, writes go through `execute_local_command`.
    let write_fast_path = router.aof().is_none()
        && !crate::replication::has_connected_replicas(router.base_port)
        && NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) == 0;
    let mut local_db = router.local_db.borrow_mut();
    local_db.select_db(CURRENT_DB.get());
    // Commands handed to `execute_command` below record their own stats; the
    // time spent awaiting other shards is left out of the batch segments.
    let mut stat_run = CmdStatBatch::new();
    // Commands run here rather than through `execute_command` are timed one
    // by one for SLOWLOG (and LATENCY's "command" event) the same way.
    let slow_threshold = batch_slow_threshold();
    for (idx, cmd) in commands.drain(..).enumerate() {
        if !inflight_msets.is_empty() && !matches!(cmd, Command::Mset(_)) {
            local_db.drain_dropped_tier();
            drop(local_db);
            stat_run.flush();
            for (m_idx, inflight, _guard) in inflight_msets.drain(..) {
                router.finish_mset(inflight).await;
                responses[m_idx] = crate::shard::CompactResp::OK;
            }
            stat_run.restart();
            local_db = router.local_db.borrow_mut();
            local_db.select_db(CURRENT_DB.get());
        }
        if cmd.is_write_command() && !dirty_counted_on_change(&cmd) {
            crate::snapshot::note_write();
        }
        // A reply a RESP3 client gets reshaped (see `crate::resp3`) takes the
        // per-command path below, through `execute_command`, which does it.
        let reshaped = is_resp3 && crate::resp3::reshape_for(&cmd).is_some();
        if let Some((mut target, key_hash)) = target_shard_and_hash_of_cmd(&cmd, router.num_shards)
            && !reshaped
        {
            if (router.cluster_enabled
                || !router.slot_owners.borrow().is_empty()
                || crate::cluster::has_active_cluster(router.base_port))
                && let Some(k) = cmd_primary_key(&cmd)
            {
                target = router.target_shard(k);
            }
            stat_run.note(stat_cmd_name(&cmd));
            if target == router.shard_id {
                let slow_t0 = slow_threshold.map(|_| crate::cycleclock::now());
                'local: {
                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                        for_each_read_key(&cmd, |k| record_client_read(router.port, client_id, k));
                    }
                    // The fast paths below write straight to the table: a
                    // snapshot image being built takes the keys' state first.
                    if crate::shard::aof_image_active() {
                        images_before_command(&local_db, &cmd);
                    }
                    local_buf.clear();
                    local_db.hydrate_cmd_keys(&cmd);
                    if let Command::Get(ref key) = cmd {
                        let compact_res =
                            local_db.table.get_compact_with_hash(key.as_ref(), key_hash);
                        match compact_res {
                            Ok(Some(resp)) => {
                                responses[idx] = resp;
                                break 'local;
                            }
                            Ok(None) => {
                                let is_tiered = local_db.tier_manager.is_some()
                                    && local_db.table.is_tiered(key).is_some();
                                if is_tiered {
                                    local_cold_gets.push((idx, key.clone()));
                                } else {
                                    responses[idx] = crate::shard::CompactResp::null(is_resp3);
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && let Command::Set {
                            ref key,
                            ref value,
                            expire_in,
                            condition: crate::resp::SetCondition::None,
                            get: false,
                            keepttl: false,
                            past_expired: false,
                        } = cmd
                    {
                        has_local_writes = true;
                        if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                            touch_watched_key(router.port, key.as_ref());
                        }
                        if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                            notify_key_invalidation(router.port, key.as_ref(), client_id);
                        }
                        // Borrowed, not moved: the command stays whole for the
                        // slowlog check after the block.
                        local_db.table.set_with_hash(
                            key.clone(),
                            key_hash,
                            value.clone(),
                            expire_in,
                        );
                        responses[idx] = crate::shard::CompactResp::OK;
                        break 'local;
                    } else if write_fast_path && let Command::IncrBy(ref key, delta, _) = cmd {
                        has_local_writes = true;
                        match local_db.table.incr_by_slice_with_hash(key, key_hash, delta) {
                            Ok(val) => {
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                if val == 1 {
                                    responses[idx] = crate::shard::CompactResp::INT_1;
                                } else if val == 0 {
                                    responses[idx] = crate::shard::CompactResp::INT_0;
                                } else {
                                    responses[idx] = crate::shard::CompactResp::from_integer(val);
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if let Command::Exists(ref keys) = cmd
                        && keys.len() == 1
                    {
                        let exists = local_db.table.exists_with_hash(keys[0].as_ref(), key_hash);
                        crate::server_stats::note_key_lookup(exists);
                        responses[idx] = if exists {
                            crate::shard::CompactResp::INT_1
                        } else {
                            crate::shard::CompactResp::INT_0
                        };
                        break 'local;
                    } else if let Command::Touch(ref keys) = cmd
                        && keys.len() == 1
                    {
                        let touched = local_db.table.touch_with_hash(keys[0].as_ref(), key_hash);
                        responses[idx] = if touched {
                            crate::shard::CompactResp::INT_1
                        } else {
                            crate::shard::CompactResp::INT_0
                        };
                        break 'local;
                    } else if write_fast_path
                        && !crate::search::has_active_search_indices()
                        && let Command::Del(ref keys) | Command::Unlink(ref keys) = cmd
                        && keys.len() == 1
                    {
                        let is_unlink = matches!(cmd, Command::Unlink(_));
                        let lazy = is_unlink && local_db.table.is_lazyfree_worthy(keys[0].as_ref());
                        let deleted = local_db.del_with_hash(keys[0].as_ref(), key_hash);
                        if deleted {
                            if lazy {
                                crate::table::add_lazyfreed_objects(1);
                                crate::allocator::flush_thread_cache();
                            }
                            has_local_writes = true;
                            if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                touch_watched_key(router.port, keys[0].as_ref());
                            }
                            if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                notify_key_invalidation(router.port, keys[0].as_ref(), client_id);
                            }
                            responses[idx] = crate::shard::CompactResp::INT_1;
                        } else {
                            responses[idx] = crate::shard::CompactResp::INT_0;
                        }
                        break 'local;
                    } else if let Command::Hget { ref key, ref field } = cmd {
                        match local_db.table.hget_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            field.as_ref(),
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if let Command::Hmget {
                        ref key,
                        ref fields,
                    } = cmd
                    {
                        match local_db.table.hmget_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            fields,
                            &mut local_buf,
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && !crate::search::has_active_search_indices()
                        && let Command::Hset {
                            ref key,
                            ref fields,
                        } = cmd
                    {
                        has_local_writes = true;
                        let res = if fields.len() == 1 {
                            let (ref f, ref v) = fields[0];
                            local_db
                                .table
                                .hset_single_field_with_hash(key, key_hash, f, v)
                        } else {
                            local_db.table.hset_slice_with_hash(key, key_hash, fields)
                        };
                        match res {
                            Ok(count) => {
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                if count == 1 {
                                    responses[idx] = crate::shard::CompactResp::INT_1;
                                } else if count == 0 {
                                    responses[idx] = crate::shard::CompactResp::INT_0;
                                } else {
                                    responses[idx] =
                                        crate::shard::CompactResp::from_integer(count as i64);
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if let Command::Sismember {
                        ref key,
                        ref member,
                    } = cmd
                    {
                        match local_db.table.sismember_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            member.as_ref(),
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if let Command::Smismember {
                        ref key,
                        ref members,
                    } = cmd
                    {
                        match local_db.table.smismember_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            members,
                            &mut local_buf,
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if let Command::Zmscore {
                        ref key,
                        ref members,
                    } = cmd
                    {
                        match local_db.table.zmscore_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            members,
                            &mut local_buf,
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && let Command::Sadd {
                            ref key,
                            ref members,
                        } = cmd
                    {
                        has_local_writes = true;
                        let res = if members.len() == 1 {
                            local_db
                                .table
                                .sadd_single_member_with_hash(key, key_hash, &members[0])
                        } else {
                            local_db.table.sadd_slice_with_hash(key, key_hash, members)
                        };
                        match res {
                            Ok(count) => {
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                if count == 1 {
                                    responses[idx] = crate::shard::CompactResp::INT_1;
                                } else if count == 0 {
                                    responses[idx] = crate::shard::CompactResp::INT_0;
                                } else {
                                    responses[idx] =
                                        crate::shard::CompactResp::from_integer(count as i64);
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && !crate::block::has_blocked_waiters(router.port)
                        && let Command::Zadd {
                            ref key,
                            ref elements,
                            flags,
                        } = cmd
                    {
                        has_local_writes = true;
                        match local_db
                            .table
                            .zadd_slice_with_hash(key, key_hash, elements, flags)
                        {
                            Ok((count, incr_score)) => {
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                if flags.incr {
                                    local_buf.clear();
                                    if let Some(score) = incr_score {
                                        write_resp_score(&mut local_buf, score);
                                    } else {
                                        write_resp_null(&mut local_buf);
                                    }
                                    responses[idx] = CompactResp::from_slice(&local_buf);
                                } else if count == 1 {
                                    responses[idx] = crate::shard::CompactResp::INT_1;
                                } else if count == 0 {
                                    responses[idx] = crate::shard::CompactResp::INT_0;
                                } else {
                                    responses[idx] =
                                        crate::shard::CompactResp::from_integer(count as i64);
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && !crate::block::has_blocked_waiters(router.port)
                        && let Command::Lpush {
                            ref key,
                            ref values,
                        } = cmd
                    {
                        has_local_writes = true;
                        match local_db.table.lpush_slice_with_hash(key, key_hash, values) {
                            Ok(len) => {
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                if len == 1 {
                                    responses[idx] = crate::shard::CompactResp::INT_1;
                                } else if len == 0 {
                                    responses[idx] = crate::shard::CompactResp::INT_0;
                                } else {
                                    responses[idx] =
                                        crate::shard::CompactResp::from_integer(len as i64);
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && !crate::block::has_blocked_waiters(router.port)
                        && let Command::Rpush {
                            ref key,
                            ref values,
                        } = cmd
                    {
                        has_local_writes = true;
                        match local_db.table.rpush_slice_with_hash(key, key_hash, values) {
                            Ok(len) => {
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                responses[idx] =
                                    crate::shard::CompactResp::from_integer(len as i64);
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && let Command::Spop {
                            ref key,
                            count: None,
                        } = cmd
                    {
                        match local_db.table.spop_one_with_hash(key.as_ref(), key_hash) {
                            Ok(Some(v)) => {
                                has_local_writes = true;
                                if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                    touch_watched_key(router.port, key.as_ref());
                                }
                                if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                                }
                                responses[idx] = CompactResp::from_owned_bulk(v);
                                break 'local;
                            }
                            Ok(None) => {
                                responses[idx] =
                                    crate::shard::CompactResp::null(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && let Command::Zpopmin {
                            ref key,
                            count: None,
                        } = cmd
                    {
                        match local_db.table.zpopmin_with_hash(key.as_ref(), key_hash, 1) {
                            Ok(popped) => {
                                if let Some((m, s)) = popped.into_iter().next() {
                                    has_local_writes = true;
                                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                        touch_watched_key(router.port, key.as_ref());
                                    }
                                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                        notify_key_invalidation(
                                            router.port,
                                            key.as_ref(),
                                            client_id,
                                        );
                                    }
                                    local_buf.extend_from_slice(b"*2\r\n");
                                    write_resp_bulk(&mut local_buf, &m);
                                    write_resp_score(&mut local_buf, s);
                                    responses[idx] =
                                        CompactResp::from_vec(std::mem::take(&mut local_buf));
                                } else {
                                    responses[idx] = crate::shard::CompactResp::EMPTY_ARRAY;
                                }
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path
                        && let Some((key, items, kind)) = match &cmd {
                            // HDEL stays on the slow path while search indexes
                            // exist, like HSET.
                            Command::Hdel { key, fields }
                                if !crate::search::has_active_search_indices() =>
                            {
                                Some((key, fields, RemKind::Hash))
                            }
                            Command::Srem { key, members } => Some((key, members, RemKind::Set)),
                            Command::Zrem { key, members } => Some((key, members, RemKind::ZSet)),
                            _ => None,
                        }
                    {
                        let res = match kind {
                            RemKind::Hash => local_db.table.hdel_with_hash(key, key_hash, items),
                            RemKind::Set => local_db.table.srem_with_hash(key, key_hash, items),
                            RemKind::ZSet => local_db.table.zrem_with_hash(key, key_hash, items),
                        };
                        match res {
                            Ok(count) => {
                                if count > 0 {
                                    has_local_writes = true;
                                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                        touch_watched_key(router.port, key.as_ref());
                                    }
                                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                        notify_key_invalidation(
                                            router.port,
                                            key.as_ref(),
                                            client_id,
                                        );
                                    }
                                }
                                responses[idx] =
                                    crate::shard::CompactResp::from_integer(count as i64);
                                break 'local;
                            }
                            Err(err) => {
                                write_resp_err(&mut local_buf, err);
                            }
                        }
                    } else if write_fast_path && let Command::Lpop { ref key, count } = cmd {
                        if count.is_none() {
                            match local_db.table.lpop_one_with_hash(key.as_ref(), key_hash) {
                                Ok(Some(v)) => {
                                    has_local_writes = true;
                                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                        touch_watched_key(router.port, key.as_ref());
                                    }
                                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                        notify_key_invalidation(
                                            router.port,
                                            key.as_ref(),
                                            client_id,
                                        );
                                    }
                                    responses[idx] = CompactResp::from_owned_bulk(v);
                                    break 'local;
                                }
                                Ok(None) => {
                                    responses[idx] = crate::shard::CompactResp::null(is_resp3);
                                    break 'local;
                                }
                                Err(err) => {
                                    write_resp_err(&mut local_buf, err);
                                }
                            }
                        } else {
                            match local_db.write_lpop_resp_with_hash(
                                key.as_ref(),
                                key_hash,
                                count,
                                &mut local_buf,
                            ) {
                                Ok(has_pop) => {
                                    if has_pop {
                                        has_local_writes = true;
                                        if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                            touch_watched_key(router.port, key.as_ref());
                                        }
                                        if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                            notify_key_invalidation(
                                                router.port,
                                                key.as_ref(),
                                                client_id,
                                            );
                                        }
                                    }
                                }
                                Err(err) => {
                                    write_resp_err(&mut local_buf, err);
                                }
                            }
                        }
                    } else if let Command::Lrange {
                        ref key,
                        start,
                        stop,
                    } = cmd
                    {
                        match local_db.table.lrange_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            start,
                            stop,
                            &mut local_buf,
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => write_resp_err(&mut local_buf, err),
                        }
                    } else if let Command::Zrange { ref key, ref opts } = cmd {
                        match local_db.table.zrange_compact_with_hash(
                            key.as_ref(),
                            key_hash,
                            opts,
                            is_resp3,
                            &mut local_buf,
                        ) {
                            Ok(resp) => {
                                responses[idx] = resp.for_proto(CURRENT_CLIENT_RESP3.get());
                                break 'local;
                            }
                            Err(err) => write_resp_err(&mut local_buf, err),
                        }
                    } else if write_fast_path && let Command::Rpop { ref key, count } = cmd {
                        if count.is_none() {
                            match local_db.table.rpop_one_with_hash(key.as_ref(), key_hash) {
                                Ok(Some(v)) => {
                                    has_local_writes = true;
                                    if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                        touch_watched_key(router.port, key.as_ref());
                                    }
                                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                        notify_key_invalidation(
                                            router.port,
                                            key.as_ref(),
                                            client_id,
                                        );
                                    }
                                    responses[idx] = CompactResp::from_owned_bulk(v);
                                    break 'local;
                                }
                                Ok(None) => {
                                    responses[idx] = crate::shard::CompactResp::null(is_resp3);
                                    break 'local;
                                }
                                Err(err) => {
                                    write_resp_err(&mut local_buf, err);
                                }
                            }
                        } else {
                            match local_db.write_rpop_resp_with_hash(
                                key.as_ref(),
                                key_hash,
                                count,
                                &mut local_buf,
                            ) {
                                Ok(has_pop) => {
                                    if has_pop {
                                        has_local_writes = true;
                                        if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                                            touch_watched_key(router.port, key.as_ref());
                                        }
                                        if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                                            notify_key_invalidation(
                                                router.port,
                                                key.as_ref(),
                                                client_id,
                                            );
                                        }
                                    }
                                }
                                Err(err) => {
                                    write_resp_err(&mut local_buf, err);
                                }
                            }
                        }
                    } else {
                        if matches!(
                            cmd,
                            Command::Set { .. }
                                | Command::Del(_)
                                | Command::Unlink(_)
                                | Command::IncrBy { .. }
                        ) {
                            has_local_writes = true;
                        }
                        if execute_local_command(
                            &cmd,
                            &mut local_db,
                            &mut local_buf,
                            router.aof().as_deref(),
                        ) {
                            should_close = true;
                        }
                    }
                    responses[idx] = CompactResp::from_vec(std::mem::take(&mut local_buf));
                }
                if let (Some(t0), Some(thr)) = (slow_t0, slow_threshold) {
                    let us = crate::cycleclock::micros_since(t0);
                    if us >= thr {
                        log_batched_slow(&cmd, us, client_id, client_registry);
                    }
                }
            } else {
                if !has_remote_write && let Command::Get(ref key) = cmd {
                    if let Some(cached) = crate::hot_cache::lookup_resp(
                        router.base_port,
                        CURRENT_DB.get(),
                        key.as_ref(),
                        key_hash,
                    ) {
                        responses[idx] = CompactResp::RawBytes(cached);
                        continue;
                    }
                    if crate::hot_cache::sample_remote_get(key_hash) {
                        let epoch = crate::hot_cache::begin_promote(key_hash);
                        pending_promotes.push((idx, key.clone(), key_hash, epoch));
                    }
                } else if cmd.is_write_command() {
                    has_remote_write = true;
                }
                remote_batches[target].push((idx, key_hash, cmd));
                remote_targets.insert(target);
            }
        } else if let Command::Spublish { channel, message } = cmd {
            stat_run.note("SPUBLISH");
            propagate_publish(b"SPUBLISH", &channel, &message);
            let slot = crate::router::key_slot(&channel);
            let raw_target = router.target_shard_for_slot(slot);
            let target = if raw_target == crate::router::SUBSHARDED_SLOT {
                crate::router::subshard_for_key(&channel, router.num_shards)
            } else {
                raw_target
            };
            if target == router.shard_id {
                let count = router.pubsub.borrow().spublish(&channel, &message);
                responses[idx] = CompactResp::from_integer(count as i64);
            } else {
                remote_batches[target].push((idx, 0, Command::Spublish { channel, message }));
                remote_targets.insert(target);
            }
        } else if let Command::Publish { channel, message } = cmd {
            stat_run.note("PUBLISH");
            if let Some(stream_key) =
                crate::kafka::durable_pubsub_stream_key(router.base_port(), &channel)
            {
                durable_pub_batches.entry(stream_key).or_default().push(
                    crate::kafka::protocol::KafkaRecord {
                        offset: 0,
                        timestamp_ms: 0,
                        key: Some(channel.clone()),
                        value: Some(message.clone()),
                    },
                );
            }
            propagate_publish(b"PUBLISH", &channel, &message);
            let local_count = router.pubsub.borrow().publish(&channel, &message);
            let mut has_remote = false;
            for sid in 0..router.num_shards {
                if sid != router.shard_id
                    && router.presence_table.is_shard_interested(sid, &channel)
                {
                    has_remote = true;
                    break;
                }
            }
            if !has_remote {
                responses[idx] = CompactResp::from_integer(local_count as i64);
            } else {
                let start = responses.len();
                responses.push(CompactResp::from_integer(local_count as i64));
                for (sid, batch) in remote_batches
                    .iter_mut()
                    .enumerate()
                    .take(router.num_shards)
                {
                    if sid != router.shard_id
                        && router.presence_table.is_shard_interested(sid, &channel)
                    {
                        let slot = responses.len();
                        responses.push(CompactResp::INT_0);
                        batch.push((
                            slot,
                            0,
                            Command::Publish {
                                channel: channel.clone(),
                                message: message.clone(),
                            },
                        ));
                        remote_targets.insert(sid);
                    }
                }
                folded_int_sums.push((idx, start, responses.len() - start));
            }
        } else if let Command::Mget(keys) = cmd {
            stat_run.note("MGET");
            if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                for key in &keys {
                    record_client_read(router.port, client_id, key.as_ref());
                }
            }
            let is_cross_mget =
                mixed_mget_active && keys_span_shards(&keys, |k| router.target_shard(k));
            let snap_opt = if is_cross_mget {
                match crate::router::XShardKeyReadSnap::begin(&keys) {
                    Some(snap) => Some(snap),
                    None => {
                        // Contended stripe: flush earlier batches, verify earlier
                        // MGETs, then execute this MGET atomically on its own.
                        local_db.drain_dropped_tier();
                        drop(local_db);
                        stat_run.flush();
                        if !remote_targets.is_empty() {
                            let targets = std::mem::take(&mut remote_targets);
                            for s in targets.iter() {
                                flushed_targets.insert(s);
                            }
                            flush_remote_batches_for(
                                router,
                                responders,
                                remote_batches,
                                targets,
                                items_pool,
                                responses,
                                is_resp3,
                            )
                            .await;
                        }
                        folded_mset_guards.clear();
                        for (m_idx, m_keys, m_snap) in pending_mget_snaps.drain(..) {
                            if !m_snap.is_consistent() {
                                let mut tmp = Vec::new();
                                router.write_mget_resp_atomic(m_keys, &mut tmp).await;
                                responses[m_idx] = CompactResp::from_vec(tmp);
                                folded_mgets.retain(|&(fi, _, _)| fi != m_idx);
                            }
                        }
                        let mut tmp = Vec::new();
                        router.write_mget_resp_atomic(keys, &mut tmp).await;
                        responses[idx] = CompactResp::from_vec(tmp);
                        stat_run.restart();
                        local_db = router.local_db.borrow_mut();
                        local_db.select_db(CURRENT_DB.get());
                        continue;
                    }
                }
            } else {
                None
            };
            if let Some(snap) = snap_opt {
                pending_mget_snaps.push((idx, keys.clone(), snap));
            }
            let start = responses.len();
            for key in keys {
                let slot = responses.len();
                responses.push(CompactResp::empty());
                let (target, key_hash) = router.target_shard_and_hash(key.as_ref());
                if target == router.shard_id {
                    match local_db.table.get_compact_with_hash(key.as_ref(), key_hash) {
                        Ok(Some(resp)) => responses[slot] = resp,
                        Ok(None)
                            if local_db.tier_manager.is_some()
                                && local_db.table.is_tiered(&key).is_some() =>
                        {
                            local_cold_gets.push((slot, key));
                        }
                        _ => responses[slot] = CompactResp::null(is_resp3),
                    }
                } else {
                    remote_batches[target].push((slot, key_hash, Command::Get(key)));
                    remote_targets.insert(target);
                }
            }
            folded_mgets.push((idx, start, responses.len() - start));
        } else if let Command::Exists(keys) = cmd {
            stat_run.note("EXISTS");
            if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                for key in &keys {
                    record_client_read(router.port, client_id, key.as_ref());
                }
            }
            let start = responses.len();
            for key in keys {
                let slot = responses.len();
                responses.push(CompactResp::INT_0);
                let (target, key_hash) = router.target_shard_and_hash(key.as_ref());
                if target == router.shard_id {
                    let exists = local_db.table.exists_with_hash(key.as_ref(), key_hash);
                    crate::server_stats::note_key_lookup(exists);
                    if exists {
                        responses[slot] = CompactResp::INT_1;
                    }
                } else {
                    remote_batches[target].push((
                        slot,
                        key_hash,
                        Command::Exists(smallvec::smallvec![key]),
                    ));
                    remote_targets.insert(target);
                }
            }
            folded_int_sums.push((idx, start, responses.len() - start));
        } else if let Command::Touch(keys) = cmd {
            stat_run.note("TOUCH");
            let start = responses.len();
            for key in keys {
                let slot = responses.len();
                responses.push(CompactResp::INT_0);
                let (target, key_hash) = router.target_shard_and_hash(key.as_ref());
                if target == router.shard_id {
                    if local_db.table.touch_with_hash(key.as_ref(), key_hash) {
                        responses[slot] = CompactResp::INT_1;
                    }
                } else {
                    remote_batches[target].push((
                        slot,
                        key_hash,
                        Command::Touch(smallvec::smallvec![key]),
                    ));
                    remote_targets.insert(target);
                }
            }
            folded_int_sums.push((idx, start, responses.len() - start));
        } else if write_fast_path
            && !crate::search::has_active_search_indices()
            && matches!(cmd, Command::Del(_) | Command::Unlink(_))
        {
            let (is_unlink, keys) = match cmd {
                Command::Del(keys) => (false, keys),
                Command::Unlink(keys) => (true, keys),
                _ => unreachable!(),
            };
            stat_run.note(if is_unlink { "UNLINK" } else { "DEL" });
            let start = responses.len();
            for key in keys {
                let slot = responses.len();
                responses.push(CompactResp::INT_0);
                let (target, key_hash) = router.target_shard_and_hash(key.as_ref());
                if target == router.shard_id {
                    local_db.hydrate_key(key.as_ref());
                    let lazy = is_unlink && local_db.table.is_lazyfree_worthy(key.as_ref());
                    if local_db.del_with_hash(key.as_ref(), key_hash) {
                        if lazy {
                            crate::table::add_lazyfreed_objects(1);
                            crate::allocator::flush_thread_cache();
                        }
                        has_local_writes = true;
                        if HAS_WATCHED_KEYS.load(Ordering::Relaxed) {
                            touch_watched_key(router.port, key.as_ref());
                        }
                        if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                            notify_key_invalidation(router.port, key.as_ref(), client_id);
                        }
                        responses[slot] = CompactResp::INT_1;
                    }
                } else {
                    if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                        notify_key_invalidation(router.port, key.as_ref(), client_id);
                    }
                    let single_cmd = if is_unlink {
                        Command::Unlink(smallvec::smallvec![key])
                    } else {
                        Command::Del(smallvec::smallvec![key])
                    };
                    remote_batches[target].push((slot, key_hash, single_cmd));
                    remote_targets.insert(target);
                }
            }
            folded_int_sums.push((idx, start, responses.len() - start));
        } else if let Command::Mset(pairs) = cmd {
            let is_cross_mset = router.num_shards > 1
                && pairs
                    .first()
                    .map(|(k, _)| router.target_shard(k))
                    .is_some_and(|first| {
                        pairs.iter().any(|(k, _)| router.target_shard(k) != first)
                    });
            // Fold MSET into the pipeline's per-shard batches with zero extra RTTs
            // when `write_fast_path` is active. Cross-shard MSETs hold a key-striped
            // `XShardKeyWriteGuard` until `flush_remote_batches_for` completes, and
            // fall through to the flush path below if they overlap a pending MGET or
            // contend on a stripe.
            let folded_guard = if write_fast_path {
                if !is_cross_mset {
                    Some(None)
                } else if !pending_mget_snaps
                    .iter()
                    .any(|(_, _, snap)| snap.overlaps_pairs(&pairs))
                {
                    crate::router::XShardKeyWriteGuard::lock_free_for_pairs(router.shard_id, &pairs)
                        .map(Some)
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(guard_opt) = folded_guard {
                if let Some(guard) = guard_opt {
                    folded_mset_guards.push(guard);
                }
                stat_run.note("MSET");
                let watched = HAS_WATCHED_KEYS.load(Ordering::Relaxed);
                let tracking = HAS_TRACKING_CLIENTS.load(Ordering::Relaxed);
                for (key, value) in pairs {
                    let (target, key_hash) = router.target_shard_and_hash(key.as_ref());
                    if target == router.shard_id {
                        has_local_writes = true;
                        if watched {
                            touch_watched_key(router.port, key.as_ref());
                        }
                        if tracking {
                            notify_key_invalidation(router.port, key.as_ref(), client_id);
                        }
                        local_db.table.set_with_hash(key, key_hash, value, None);
                    } else {
                        let slot = responses.len();
                        responses.push(CompactResp::empty());
                        remote_batches[target].push((
                            slot,
                            key_hash,
                            Command::Set {
                                key,
                                value,
                                expire_in: None,
                                condition: crate::resp::SetCondition::None,
                                get: false,
                                keepttl: false,
                                past_expired: false,
                            },
                        ));
                        remote_targets.insert(target);
                    }
                }
                responses[idx] = crate::shard::CompactResp::OK;
                continue;
            }
            local_db.drain_dropped_tier();
            drop(local_db);
            if !remote_targets.is_empty() {
                stat_run.flush();
                let targets = std::mem::take(&mut remote_targets);
                for s in targets.iter() {
                    flushed_targets.insert(s);
                }
                flush_remote_batches_for(
                    router,
                    responders,
                    remote_batches,
                    targets,
                    items_pool,
                    responses,
                    is_resp3,
                )
                .await;
                folded_mset_guards.clear();
                for (m_idx, m_keys, m_snap) in pending_mget_snaps.drain(..) {
                    if !m_snap.is_consistent() {
                        let mut tmp = Vec::new();
                        router.write_mget_resp_atomic(m_keys, &mut tmp).await;
                        responses[m_idx] = CompactResp::from_vec(tmp);
                        folded_mgets.retain(|&(fi, _, _)| fi != m_idx);
                    }
                }
                stat_run.restart();
            } else {
                folded_mset_guards.clear();
                if !pending_mget_snaps.is_empty() {
                    for (m_idx, m_keys, m_snap) in pending_mget_snaps.drain(..) {
                        if !m_snap.is_consistent() {
                            let mut tmp = Vec::new();
                            router.write_mget_resp_atomic(m_keys, &mut tmp).await;
                            responses[m_idx] = CompactResp::from_vec(tmp);
                            folded_mgets.retain(|&(fi, _, _)| fi != m_idx);
                        }
                    }
                }
            }
            stat_run.note("MSET");
            if HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
                for (key, _) in &pairs {
                    notify_key_invalidation(router.port, key.as_ref(), client_id);
                }
            }
            if is_cross_mset {
                if let Some(guard) =
                    crate::router::XShardKeyWriteGuard::lock_free_for_pairs(router.shard_id, &pairs)
                {
                    match router.begin_mset(pairs) {
                        Some(inflight) => inflight_msets.push((idx, inflight, Some(guard))),
                        None => responses[idx] = crate::shard::CompactResp::OK,
                    }
                } else {
                    router.mset_atomic(pairs).await;
                    responses[idx] = crate::shard::CompactResp::OK;
                }
            } else {
                match router.begin_mset(pairs) {
                    Some(inflight) => inflight_msets.push((idx, inflight, None)),
                    None => responses[idx] = crate::shard::CompactResp::OK,
                }
            }
            local_db = router.local_db.borrow_mut();
            local_db.select_db(CURRENT_DB.get());
        } else if !matches!(
            cmd,
            Command::Ping(_)
                | Command::Quit
                | Command::Time
                | Command::Echo(_)
                | Command::PubsubHelp
                | Command::FunctionStats
                | Command::FunctionKill
        ) {
            local_db.drain_dropped_tier();
            drop(local_db);
            stat_run.flush();
            if !remote_targets.is_empty() {
                let targets = std::mem::take(&mut remote_targets);
                for s in targets.iter() {
                    flushed_targets.insert(s);
                }
                flush_remote_batches_for(
                    router,
                    responders,
                    remote_batches,
                    targets,
                    items_pool,
                    responses,
                    is_resp3,
                )
                .await;
            }
            folded_mset_guards.clear();
            local_buf.clear();
            drop(_rb_guard.take());
            *fallbacks += 1;
            if execute_command(
                cmd,
                router,
                client_id,
                client_registry,
                &mut local_buf,
                asking,
                authenticated,
                auth_user,
            )
            .await
            {
                should_close = true;
            }
            _rb_guard = Some(crate::router::acquire_rebalance_inflight(router.shard_id).await);
            responses[idx] = CompactResp::from_vec(std::mem::take(&mut local_buf));
            local_db = router.local_db.borrow_mut();
            local_db.select_db(CURRENT_DB.get());
            stat_run.restart();
        } else {
            stat_run.note(stat_cmd_name(&cmd));
            local_buf.clear();
            if execute_local_command(&cmd, &mut local_db, &mut local_buf, None) {
                should_close = true;
            }
            responses[idx] = CompactResp::from_vec(std::mem::take(&mut local_buf));
        }
    }
    local_db.drain_dropped_tier();
    drop(local_db);
    stat_run.flush();

    if has_local_writes {
        router.check_auto_tier_after_write();
    }

    // 2-3. Dispatch the remaining per-shard batches and wait for them.
    let cold_gets = std::mem::take(&mut local_cold_gets);
    if !remote_targets.is_empty() {
        let targets = std::mem::take(&mut remote_targets);
        for s in targets.iter() {
            flushed_targets.insert(s);
        }
        flush_remote_batches_for(
            router,
            responders,
            remote_batches,
            targets,
            items_pool,
            responses,
            is_resp3,
        )
        .await;
    }
    folded_mset_guards.clear();
    for (cold_idx, cold_key) in cold_gets {
        if let Some(v) = router.stream_cold_read_local(&cold_key).await {
            responses[cold_idx] = CompactResp::Bulk(v);
        } else {
            responses[cold_idx] = crate::shard::CompactResp::null(is_resp3);
        }
    }
    // Log batch items that ran slow on other shards. Slots past the
    // pipeline's are per-key parts of folded multi-key commands, not
    // commands of their own, and are skipped.
    if slow_threshold.is_some() && !flushed_targets.is_empty() {
        for s in flushed_targets.iter() {
            for (slot, micros, cmd) in responders[s].take_slow() {
                if slot < n {
                    log_batched_slow(&cmd, micros, client_id, client_registry);
                }
            }
        }
    }

    if !pending_promotes.is_empty() {
        let cur_db = CURRENT_DB.get();
        for (slot_idx, key, key_hash, before_gen) in pending_promotes.drain(..) {
            if let Some(resp) = responses.get(slot_idx) {
                crate::hot_cache::finish_promote(
                    router.base_port,
                    cur_db,
                    key,
                    key_hash,
                    resp,
                    before_gen,
                );
            }
        }
    }

    if !durable_pub_batches.is_empty() {
        let mut remote_rxs = Vec::new();
        let mut local_batches = Vec::new();
        for (stream_key, records) in durable_pub_batches {
            let target = router.target_shard(&stream_key);
            if target == router.shard_id {
                local_batches.push((stream_key, records));
            } else {
                let (tx, rx) = flume::bounded(1);
                let msg = crate::shard::ShardMessage::KafkaProduce {
                    key: stream_key,
                    records,
                    responder: tx,
                };
                if router.senders[target].send(msg).is_ok() {
                    remote_rxs.push(rx);
                }
            }
        }
        for (stream_key, records) in local_batches {
            let _ = crate::kafka::produce_and_seal_async(
                &router.local_db,
                &stream_key,
                records,
                router.base_port(),
            )
            .await;
        }
        for rx in remote_rxs {
            let _ = rx.recv_async().await;
        }
    }

    // 4. Sum multi-key DEL/EXISTS/TOUCH and cross-shard PUBLISH integer replies
    //    from their per-key/per-shard slots, then gather cross-shard MSETs.
    for (idx, start, len) in folded_int_sums.drain(..) {
        let mut sum = 0i64;
        for slot in &responses[start..start + len] {
            let bytes = slot.as_slice();
            if bytes == b":1\r\n" {
                sum += 1;
            } else if bytes.len() > 3
                && bytes[0] == b':'
                && bytes.ends_with(b"\r\n")
                && let Ok(s) = std::str::from_utf8(&bytes[1..bytes.len() - 2])
                && let Ok(v) = s.parse::<i64>()
            {
                sum += v;
            }
        }
        responses[idx] = match sum {
            0 => CompactResp::INT_0,
            1 => CompactResp::INT_1,
            n => CompactResp::from_integer(n),
        };
    }
    let batch_len = n;
    if inflight_msets.len() == batch_len {
        out.reserve(batch_len * 5);
        for (_idx, inflight, _guard) in inflight_msets.drain(..) {
            router.finish_mset(inflight).await;
            out.extend_from_slice(b"+OK\r\n");
        }
        return should_close;
    }
    if !inflight_msets.is_empty() {
        for (idx, inflight, _guard) in inflight_msets.drain(..) {
            router.finish_mset(inflight).await;
            responses[idx] = crate::shard::CompactResp::OK;
        }
    }

    if !pending_mget_snaps.is_empty() {
        for (m_idx, m_keys, m_snap) in pending_mget_snaps.drain(..) {
            if !m_snap.is_consistent() {
                let mut tmp = Vec::new();
                router.write_mget_resp_atomic(m_keys, &mut tmp).await;
                responses[m_idx] = CompactResp::from_vec(tmp);
                folded_mgets.retain(|&(fi, _, _)| fi != m_idx);
            }
        }
    }

    // 5. Append responses in exact FIFO pipeline order with pre-reserved
    //    capacity. A folded MGET's array is written directly from its
    //    per-key slots (in `responses` past the pipeline's), so its values
    //    are copied once rather than into an intermediate array first.
    let total_len: usize = responses
        .iter()
        .map(|r| {
            r.prefetch();
            r.estimated_len()
        })
        .sum();
    out.reserve(total_len + folded_mgets.len() * 16);
    let mut mgets = folded_mgets.iter().peekable();
    for (i, resp) in responses[..n].iter().enumerate() {
        if let Some(&&(idx, start, len)) = mgets.peek()
            && idx == i
        {
            write_mget_reply(out, &responses[start..start + len], is_resp3);
            mgets.next();
            continue;
        }
        resp.write_to(out);
    }
    folded_mgets.clear();
    responses.truncate(n);

    should_close
}

/// True when a command emits the same keyspace notifications inside a batched
/// pipeline as when run on its own. Reads emit none; the listed writes were
/// checked event for event against unbatched execution (per-key order
/// included). Other writes keep the whole pipeline unbatched.
pub(crate) fn notifies_same_when_batched(cmd: &Command) -> bool {
    !cmd.is_write_command()
        || matches!(
            cmd,
            Command::Set { .. }
                | Command::Setnx { .. }
                | Command::Getset { .. }
                | Command::Getdel(_)
                | Command::Getex { .. }
                | Command::Append { .. }
                | Command::IncrBy(..)
                | Command::Incrbyfloat { .. }
                | Command::Setrange { .. }
                | Command::Setbit { .. }
                | Command::Del(_)
                | Command::Unlink(_)
                | Command::Expire { .. }
                | Command::Persist(_)
                | Command::Hset { .. }
                | Command::Hsetnx { .. }
                | Command::Hdel { .. }
                | Command::Hincrby { .. }
                | Command::Hincrbyfloat { .. }
                | Command::Lpush { .. }
                | Command::Rpush { .. }
                | Command::Lpop { .. }
                | Command::Rpop { .. }
                | Command::Lset { .. }
                | Command::Lrem { .. }
                | Command::Linsert { .. }
                | Command::Ltrim { .. }
                | Command::Sadd { .. }
                | Command::Srem { .. }
                | Command::Spop { .. }
                | Command::Zadd { .. }
                | Command::Zincrby { .. }
                | Command::Zrem { .. }
                | Command::Zpopmin { .. }
                | Command::Zpopmax { .. }
                | Command::Xadd { .. }
                | Command::Pfadd { .. }
        )
}

/// Builds an MGET array from per-key GET replies. MGET answers nil for a key
/// holding a non-string value, where GET answers WRONGTYPE.
/// Writes a folded MGET's reply array from its per-key GET replies; an error
/// for a key (e.g. WRONGTYPE) reads as nil, as MGET reports it.
pub(crate) fn write_mget_reply(out: &mut Vec<u8>, items: &[CompactResp], is_resp3: bool) {
    write_resp_array_header(out, items.len());
    for item in items {
        let is_error = matches!(
            item,
            CompactResp::Small { .. } | CompactResp::Big(_) | CompactResp::RawBytes(_)
        ) && item.as_slice().first() == Some(&b'-');
        if is_error {
            CompactResp::null(is_resp3).write_to(out);
        } else {
            item.write_to(out);
        }
    }
}

/// The SLOWLOG threshold in microseconds, or `None` when logging is off.
#[inline(always)]
pub(crate) fn batch_slow_threshold() -> Option<u64> {
    let t = crate::slowlog::SLOWLOG_LOG_SLOWER_THAN.load(Ordering::Relaxed);
    (t >= 0).then_some(t as u64)
}

/// Logs a command that ran inside a batched pipeline (on this shard or,
/// reported back, on another) for `micros` µs, at or over the threshold:
/// what `execute_command`'s tracker does for commands run one at a time.
#[cold]
pub(crate) fn log_batched_slow(
    cmd: &Command,
    micros: u64,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
) {
    if matches!(cmd, Command::Quit | Command::Exec | Command::Commandlog(_)) {
        return;
    }
    let ms = micros / 1000;
    if ms > 0 {
        record_latency_event("command", ms);
    }
    let (addr, name) = client_registry
        .borrow()
        .get(&client_id)
        .map(|c| (c.addr.to_string(), c.name.clone().unwrap_or_default()))
        .unwrap_or_default();
    crate::slowlog::log_command_if_slow(cmd, micros, &addr, &name);
}

/// Sends the per-shard batches built so far and waits until every shard has
/// written its replies into `responses`. Commands that are not batched must
/// call this first so they cannot overtake earlier commands of the same
/// pipeline (e.g. `SET k v` to a remote shard followed by `MGET k x`).
#[cfg(test)]
pub(crate) async fn flush_remote_batches(
    router: &Router,
    responders: &[std::sync::Arc<crate::mailbox::BatchResponder>],
    remote_batches: &mut [Vec<(usize, u64, Command)>],
    items_pool: &mut Vec<Vec<(usize, u64, Command)>>,
    responses: &mut [CompactResp],
    is_resp3: bool,
) {
    let mut targets = crate::shardset::ShardSet::new();
    for (s, b) in remote_batches.iter().enumerate() {
        if !b.is_empty() {
            targets.insert(s);
        }
    }
    flush_remote_batches_for(
        router,
        responders,
        remote_batches,
        targets,
        items_pool,
        responses,
        is_resp3,
    )
    .await;
}

pub(crate) async fn flush_remote_batches_for(
    router: &Router,
    responders: &[std::sync::Arc<crate::mailbox::BatchResponder>],
    remote_batches: &mut [Vec<(usize, u64, Command)>],
    targets: crate::shardset::ShardSet,
    items_pool: &mut Vec<Vec<(usize, u64, Command)>>,
    responses: &mut [CompactResp],
    is_resp3: bool,
) {
    // Dispatch batched hops only to shards present in `targets` (O(active)
    // instead of O(num_shards), saving 8-16 scans on P1 and local hits).
    let resp_base_ptr = responses.as_mut_ptr();
    let mut pending = crate::shardset::ShardSet::new();
    for target_shard in targets.iter() {
        let items = &mut remote_batches[target_shard];
        if !items.is_empty() {
            let responder = &responders[target_shard];
            responder.prepare(resp_base_ptr, responses.len());
            let next_items = items_pool.pop().unwrap_or_else(|| Vec::with_capacity(64));
            let msg = ShardMessage::Batch {
                db: CURRENT_DB.get(),
                items: std::mem::replace(items, next_items),
                responder: responder.clone(),
                is_resp3,
                client_id: requesting_client_id(),
                no_touch: CLIENT_NO_TOUCH.get(),
                defer_bcast: DEFER_BCAST_FLUSH.get(),
                replicate_as: None,
            };
            if router.senders[target_shard].send(msg).is_ok() {
                pending.insert(target_shard);
            }
        }
    }

    // Await the replies; optionally poll first (`cross-shard-spin`, default 0)
    // before parking so the event loop can serve other connections meanwhile.
    for _spin in 0..crate::mailbox::cross_shard_spin() {
        if pending.is_empty() {
            break;
        }
        for target_shard in pending.iter() {
            let responder = &responders[target_shard];
            if let Some(mut recycled_items) = responder.try_take() {
                // The remote shard leaves the commands in place; dropping them
                // here keeps their key refcounts on this core.
                recycled_items.clear();
                items_pool.push(recycled_items);
                pending.remove(target_shard);
            }
        }
        if pending.is_empty() {
            break;
        }
        std::hint::spin_loop();
    }
    while let Some(target_shard) = pending.first() {
        let responder = &responders[target_shard];
        if let Some(mut recycled_items) = responder.wait_take().await {
            recycled_items.clear();
            items_pool.push(recycled_items);
        }
        pending.remove(target_shard);
    }
}

/// Error returned when a script's declared keys live on different shards.
pub(crate) const SCRIPT_CROSS_SHARD_ERR: &[u8] = RESP_ERR_CROSSSLOT;

/// True when the declared keys of a script (EVAL/EVALSHA/FCALL) are owned by
/// more than one shard. A script runs against a single shard's database, so
/// such a script would silently read and write the wrong data for the keys
/// owned elsewhere; it must be rejected instead.
pub(crate) fn keys_span_shards(keys: &[Bytes], shard_of: impl Fn(&[u8]) -> usize) -> bool {
    match keys.split_first() {
        Some((first, rest)) => {
            let owner = shard_of(first);
            rest.iter().any(|k| shard_of(k) != owner)
        }
        None => false,
    }
}

/// Runs `cmd` on `shard`, locally or through its mailbox, and returns the
/// RESP reply.
pub(crate) async fn exec_on_shard(router: &Router, shard: usize, cmd: Command) -> Vec<u8> {
    if shard == router.shard_id {
        let mut out = Vec::new();
        execute_local_command(
            &cmd,
            &mut router.local_db.borrow_mut(),
            &mut out,
            router.aof().as_deref(),
        );
        out
    } else {
        router.execute_remote(shard, cmd).await
    }
}
