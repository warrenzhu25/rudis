//! Pub/Sub, sharded Pub/Sub, RediSearch (`FT.*`), and keyspace scan methods for `Router`.

use super::*;

impl Router {
    pub async fn publish(&self, channel: Bytes, message: Bytes) -> usize {
        if let Some(stream_key) = crate::kafka::durable_pubsub_stream_key(self.base_port, &channel)
        {
            let rec = crate::kafka::protocol::KafkaRecord {
                offset: 0,
                timestamp_ms: 0,
                key: Some(channel.clone()),
                value: Some(message.clone()),
            };
            let _ = self.kafka_produce(stream_key, vec![rec]).await;
        }
        let mut total = self.pubsub.borrow().publish(&channel, &message);
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id && self.presence_table.is_shard_interested(sid, &channel) {
                let (tx, rx) = self.acquire_pubsub_responder();
                let msg = ShardMessage::Publish {
                    channel: channel.clone(),
                    message: message.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    pending.push((tx, rx));
                } else {
                    self.release_pubsub_responder(tx, rx);
                }
            }
        }
        for (tx, rx) in pending {
            if let Ok(count) = rx.recv_async().await {
                total += count;
            }
            self.release_pubsub_responder(tx, rx);
        }
        total
    }

    pub async fn pubsub_channels(&self, pattern: Option<Bytes>) -> Vec<Bytes> {
        let mut set = hashbrown::HashSet::new();
        for ch in self.pubsub.borrow().channels(pattern.as_deref()) {
            set.insert(ch);
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubChannels {
                    pattern: pattern.clone(),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(channels) = rx.recv_async().await {
                for ch in channels {
                    set.insert(ch);
                }
            }
        }
        let mut list: Vec<Bytes> = set.into_iter().collect();
        list.sort();
        list
    }

    pub async fn pubsub_numsub(&self, channels: Vec<Bytes>) -> Vec<(Bytes, usize)> {
        let mut counts: hashbrown::HashMap<Bytes, usize> = hashbrown::HashMap::new();
        {
            let hub = self.pubsub.borrow();
            for ch in &channels {
                counts.insert(ch.clone(), hub.numsub(ch));
            }
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubNumsub {
                    channels: channels.clone(),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(shard_counts) = rx.recv_async().await {
                for (ch, cnt) in shard_counts {
                    *counts.entry(ch).or_default() += cnt;
                }
            }
        }
        channels
            .into_iter()
            .map(|ch| {
                let cnt = counts.get(&ch).copied().unwrap_or(0);
                (ch, cnt)
            })
            .collect()
    }

    /// Clients subscribed to anything, on any shard (INFO clients'
    /// `pubsub_clients`). A client's subscriptions can sit on several shards
    /// (shard channels live with their slot): counted once.
    pub async fn pubsub_clients(&self) -> usize {
        let mut unique: hashbrown::HashSet<u64> = self
            .pubsub
            .borrow()
            .subscribed_client_ids()
            .into_iter()
            .collect();
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                if sender
                    .send(ShardMessage::PubsubClientIds { responder: tx })
                    .is_ok()
                {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(ids) = rx.recv_async().await {
                unique.extend(ids);
            }
        }
        unique.len()
    }

    pub async fn pubsub_numpat(&self) -> usize {
        let mut unique: hashbrown::HashSet<Bytes> =
            self.pubsub.borrow().patterns.keys().cloned().collect();
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubNumpat { responder: tx };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(pats) = rx.recv_async().await {
                for p in pats {
                    unique.insert(p);
                }
            }
        }
        unique.len()
    }

    pub async fn spublish(&self, channel: Bytes, message: Bytes) -> usize {
        let slot = key_slot(&channel);
        let raw_target = self.target_shard_for_slot(slot);
        let target = if raw_target == SUBSHARDED_SLOT {
            subshard_for_key(&channel, self.num_shards)
        } else {
            raw_target
        };
        if target == self.shard_id {
            self.pubsub.borrow().spublish(&channel, &message)
        } else {
            let (tx, rx) = self.acquire_pubsub_responder();
            let msg = ShardMessage::Spublish {
                channel,
                message,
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
    }

    pub async fn ssubscribe(
        &self,
        client_id: u64,
        channel: Bytes,
        tx: crate::pubsub::SubscriberTx,
        is_resp3: bool,
    ) -> usize {
        let slot = key_slot(&channel);
        let raw_target = self.target_shard_for_slot(slot);
        let target = if raw_target == SUBSHARDED_SLOT {
            subshard_for_key(&channel, self.num_shards)
        } else {
            raw_target
        };
        if target == self.shard_id {
            self.pubsub
                .borrow_mut()
                .ssubscribe(client_id, channel, tx, is_resp3)
        } else {
            let (resp_tx, resp_rx) = self.acquire_notify_channel();
            let msg = ShardMessage::Ssubscribe {
                client_id,
                channel: channel.clone(),
                sender: tx,
                is_resp3,
                responder: resp_tx.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = resp_rx.recv_async().await;
            }
            self.release_notify_channel(resp_tx, resp_rx);
            let mut hub = self.pubsub.borrow_mut();
            hub.client_shard_channels
                .entry(client_id)
                .or_default()
                .insert(channel);
            hub.total_subscriptions(client_id)
        }
    }

    pub async fn sunsubscribe(&self, client_id: u64, channel: Bytes) -> usize {
        let slot = key_slot(&channel);
        let raw_target = self.target_shard_for_slot(slot);
        let target = if raw_target == SUBSHARDED_SLOT {
            subshard_for_key(&channel, self.num_shards)
        } else {
            raw_target
        };
        if target == self.shard_id {
            self.pubsub.borrow_mut().sunsubscribe(client_id, &channel)
        } else {
            let (resp_tx, resp_rx) = self.acquire_notify_channel();
            let msg = ShardMessage::Sunsubscribe {
                client_id,
                channel: channel.clone(),
                responder: resp_tx.clone(),
            };
            if self.senders[target].send(msg).is_ok() {
                let _ = resp_rx.recv_async().await;
            }
            self.release_notify_channel(resp_tx, resp_rx);
            let mut hub = self.pubsub.borrow_mut();
            if let Some(ch_set) = hub.client_shard_channels.get_mut(&client_id) {
                ch_set.remove(&channel);
                if ch_set.is_empty() {
                    hub.client_shard_channels.remove(&client_id);
                }
            }
            hub.total_subscriptions(client_id)
        }
    }

    pub async fn sunsubscribe_all(&self, client_id: u64) -> Vec<(Bytes, usize)> {
        let channels: Vec<Bytes> = self
            .pubsub
            .borrow()
            .client_shard_channels
            .get(&client_id)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        let mut res = Vec::new();
        for ch in channels {
            let remaining = self.sunsubscribe(client_id, ch.clone()).await;
            res.push((ch, remaining));
        }
        res
    }

    pub async fn pubsub_shardchannels(&self, pattern: Option<Bytes>) -> Vec<Bytes> {
        let mut set = hashbrown::HashSet::new();
        for ch in self.pubsub.borrow().shard_channels(pattern.as_deref()) {
            set.insert(ch);
        }
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::PubsubShardchannels {
                    pattern: pattern.clone(),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(channels) = rx.recv_async().await {
                for ch in channels {
                    set.insert(ch);
                }
            }
        }
        let mut list: Vec<Bytes> = set.into_iter().collect();
        list.sort();
        list
    }

    pub async fn pubsub_shardnumsub(&self, channels: Vec<Bytes>) -> Vec<(Bytes, usize)> {
        let mut counts: hashbrown::HashMap<Bytes, usize> = hashbrown::HashMap::new();
        let mut shard_channels: hashbrown::HashMap<usize, Vec<Bytes>> = hashbrown::HashMap::new();
        for ch in &channels {
            let slot = key_slot(ch);
            let raw_target = self.target_shard_for_slot(slot);
            let target = if raw_target == SUBSHARDED_SLOT {
                subshard_for_key(ch, self.num_shards)
            } else {
                raw_target
            };
            if target == self.shard_id {
                counts.insert(ch.clone(), self.pubsub.borrow().shard_numsub(ch));
            } else {
                shard_channels.entry(target).or_default().push(ch.clone());
            }
        }
        let mut pending = Vec::new();
        for (target, chs) in shard_channels {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::PubsubShardnumsub {
                channels: chs,
                responder: tx,
            };
            if self.senders[target].send(msg).is_ok() {
                pending.push(rx);
            }
        }
        for rx in pending {
            if let Ok(shard_counts) = rx.recv_async().await {
                for (ch, cnt) in shard_counts {
                    counts.insert(ch, cnt);
                }
            }
        }
        channels
            .into_iter()
            .map(|ch| {
                let cnt = counts.get(&ch).copied().unwrap_or(0);
                (ch, cnt)
            })
            .collect()
    }

    pub fn has_search_index(&self, name: &str) -> bool {
        self.local_db.borrow().search_indices.contains_key(name)
            || crate::search::get_search_index(name).is_some()
    }

    /// The RESP of `cmd` for the other shards' AOFs, if the AOF is on (all
    /// shards share the setting).
    fn search_aof_record(&self, cmd: &Command) -> Option<Bytes> {
        self.aof().as_ref()?;
        crate::aof::command_to_resp(cmd).map(Bytes::from)
    }

    /// Drops the global registry entries of this server's indexes (every
    /// shard has all of them) before the shards reload in parallel: each
    /// shard then registers the reloaded definitions and backfills its keys
    /// into a fresh entry, without stale documents.
    pub(super) fn forget_global_search_indices(&self) {
        let names: Vec<String> = self
            .local_db
            .borrow()
            .search_indices
            .keys()
            .cloned()
            .collect();
        for name in names {
            let _ = crate::search::drop_search_index(&name);
        }
    }

    /// Defines `schema` on every shard (each backfills its own keys) and
    /// logs the `FT.CREATE`: to this shard's AOF and the replicas, and to
    /// every other shard's AOF, since each shard replays only its own file.
    pub async fn create_search_index(
        &self,
        schema: crate::search::IndexSchema,
    ) -> Result<(), String> {
        let name = schema.name.clone();
        if self.has_search_index(&name) {
            return Err(format!("Index already exists: {}", name));
        }
        let cmd = || Command::FtCreate {
            index: schema.name.clone(),
            on_type: schema.on_type.clone(),
            prefixes: schema.prefixes.clone(),
            fields: Box::new(schema.fields.clone()),
            schema_fields: Box::new(schema.schema_fields.clone()),
        };
        let aof_record = self.search_aof_record(&cmd());

        // Register in global search registry first so per-shard backfill also populates the mirror
        let _ = crate::search::create_search_index(schema.clone());

        // Initialize and backfill on local shard
        self.local_db.borrow_mut().init_search_index(schema.clone());
        self.log_mutation(cmd);

        // Broadcast to all other shards
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::InitSearchIndex {
                    schema: Box::new(schema.clone()),
                    aof_record: aof_record.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }

        Ok(())
    }

    /// Drops index `name` on every shard; logged like
    /// [`Self::create_search_index`], by the shards that had it.
    pub async fn drop_search_index(&self, name: &str, dd: bool) -> Result<(), String> {
        let cmd = || Command::FtDropIndex {
            index: name.to_string(),
            dd,
        };
        let aof_record = self.search_aof_record(&cmd());
        let mut any_dropped = self.local_db.borrow_mut().drop_search_index(name);

        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_bool_responder();
                let msg = ShardMessage::DropSearchIndex {
                    name: name.to_string(),
                    aof_record: aof_record.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok()
                    && let Ok(dropped) = rx.recv_async().await
                {
                    any_dropped = any_dropped || dropped;
                }
                self.release_bool_responder(tx, rx);
            }
        }

        let _ = crate::search::drop_search_index(name);

        if any_dropped {
            self.log_mutation(cmd);
            Ok(())
        } else {
            Err(format!("Unknown Index name: {}", name))
        }
    }

    /// Adds fields to index `index` on every shard (each re-indexes its own
    /// keys); logged like [`Self::create_search_index`].
    pub async fn alter_search_index(
        &self,
        index: &str,
        new_fields: std::collections::HashMap<String, crate::search::FieldType>,
        new_schema_fields: Vec<crate::search::SchemaField>,
    ) -> Result<(), String> {
        let mut schema = {
            let db = self.local_db.borrow();
            if let Some(idx) = db.search_indices.get(index)
                && let Some(s) = &idx.schema
            {
                s.clone()
            } else if let Some(idx_arc) = crate::search::get_search_index(index) {
                let idx = idx_arc.read();
                idx.schema
                    .clone()
                    .ok_or_else(|| format!("Unknown Index name: {}", index))?
            } else {
                return Err(format!("Unknown Index name: {}", index));
            }
        };
        let cmd = || Command::FtAlter {
            index: index.to_string(),
            fields: new_fields.clone(),
            schema_fields: new_schema_fields.clone(),
        };
        let aof_record = self.search_aof_record(&cmd());

        crate::search::merge_schema_fields(
            &mut schema,
            new_fields.clone(),
            new_schema_fields.clone(),
        );

        crate::search::reset_search_index(schema.clone());
        self.local_db.borrow_mut().init_search_index(schema.clone());
        self.log_mutation(cmd);

        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = self.acquire_notify_channel();
                let msg = ShardMessage::InitSearchIndex {
                    schema: Box::new(schema.clone()),
                    aof_record: aof_record.clone(),
                    responder: tx.clone(),
                };
                if sender.send(msg).is_ok() {
                    let _ = rx.recv_async().await;
                }
                self.release_notify_channel(tx, rx);
            }
        }

        Ok(())
    }

    pub async fn ft_info(&self, index: &str) -> Option<crate::search::SearchIndexStats> {
        let mut combined: Option<crate::search::SearchIndexStats> = {
            let db = self.local_db.borrow();
            db.search_indices.get(index).map(|idx| idx.stats())
        };
        if self.num_shards > 1 {
            let mut pending = Vec::new();
            for (sid, sender) in self.senders.iter().enumerate() {
                if sid != self.shard_id {
                    let (tx, rx) = flume::bounded(1);
                    let msg = ShardMessage::SearchInfo {
                        index: index.to_string(),
                        responder: tx,
                    };
                    if sender.send(msg).is_ok() {
                        pending.push(rx);
                    }
                }
            }
            for rx in pending {
                if let Ok(Some(st)) = rx.recv_async().await {
                    match &mut combined {
                        Some(acc) => acc.merge(st),
                        None => combined = Some(st),
                    }
                }
            }
        }
        if combined.is_none()
            && let Some(idx_arc) = crate::search::get_search_index(index)
        {
            combined = Some(idx_arc.read().stats());
        }
        combined
    }

    pub async fn ft_add(
        &self,
        index: &str,
        doc_id: String,
        fields: Vec<(String, String)>,
    ) -> Result<(), String> {
        let target = self.target_shard(doc_id.as_bytes());
        if target == self.shard_id {
            let mut db = self.local_db.borrow_mut();
            if let Some(idx) = db.search_indices.get_mut(index) {
                let map: std::collections::HashMap<String, String> = fields.into_iter().collect();
                idx.add_document(&doc_id, map, None);
                Ok(())
            } else {
                Err(format!("Unknown Index name: {}", index))
            }
        } else {
            let (tx, rx) = flume::bounded(1);
            let msg = ShardMessage::SearchAddDoc {
                index: index.to_string(),
                doc_id,
                fields,
                responder: tx,
            };
            if self.senders[target].send(msg).is_err() {
                return Err("Internal shard routing error".to_string());
            }
            rx.recv_async()
                .await
                .unwrap_or_else(|_| Err("Internal shard routing error".to_string()))
        }
    }

    pub async fn ft_search(
        &self,
        index: &str,
        ast: &crate::search::QueryAst,
        opts: &crate::search::SearchOptions,
    ) -> (usize, Vec<crate::search::SearchHit>) {
        if (opts.rrf_k.is_some() || opts.linear_weights.is_some())
            && let Some((bm25_ast, knn_ast)) = ast.as_hybrid_rrf()
        {
            let knn_limit = knn_ast.knn_k(opts).unwrap_or(10);
            let sub_opts = crate::search::SearchOptions {
                offset: 0,
                limit: opts
                    .offset
                    .saturating_add(opts.limit)
                    .max(knn_limit)
                    .max(100),
                rrf_k: None,
                linear_weights: None,
                ..opts.clone()
            };
            let (_bm25_total, bm25_hits) =
                Box::pin(self.ft_search(index, &bm25_ast, &sub_opts)).await;
            let (_knn_total, vector_hits) =
                Box::pin(self.ft_search(index, &knn_ast, &sub_opts)).await;
            let fused = if let Some((alpha, beta)) = opts.linear_weights {
                crate::search::linear_score_fusion(&bm25_hits, &vector_hits, alpha, beta)
            } else {
                crate::search::reciprocal_rank_fusion(
                    &bm25_hits,
                    &vector_hits,
                    opts.rrf_k.unwrap_or(60.0),
                )
            };
            let total = fused.len();
            let paged = fused
                .into_iter()
                .skip(opts.offset)
                .take(opts.limit)
                .collect();
            return (total, paged);
        }

        let scatter_opts = crate::search::SearchOptions {
            offset: 0,
            limit: opts.offset.saturating_add(opts.limit),
            ..opts.clone()
        };

        let (local_total, local_hits) = {
            let db = self.local_db.borrow();
            if let Some(idx) = db.search_indices.get(index) {
                crate::search::execute_search(idx, ast, &scatter_opts)
            } else if let Some(idx_arc) = crate::search::get_search_index(index) {
                let idx = idx_arc.read();
                crate::search::execute_search(&idx, ast, &scatter_opts)
            } else {
                (0, Vec::new())
            }
        };

        let mut all_totals = local_total;
        let mut all_hits = local_hits;

        if self.num_shards > 1 {
            let mut pending = Vec::new();
            for (sid, sender) in self.senders.iter().enumerate() {
                if sid != self.shard_id {
                    let (tx, rx) = flume::bounded(1);
                    let msg = ShardMessage::SearchQuery {
                        index: index.to_string(),
                        ast: Box::new(ast.clone()),
                        options: Box::new(scatter_opts.clone()),
                        responder: tx,
                    };
                    if sender.send(msg).is_ok() {
                        pending.push(rx);
                    }
                }
            }

            for rx in pending {
                if let Ok((remote_total, remote_hits)) = rx.recv_async().await {
                    all_totals += remote_total;
                    all_hits.extend(remote_hits);
                }
            }
        }

        // Sort combined hits from all shards
        if let Some((_sort_field, asc)) = &opts.sortby {
            if *asc {
                all_hits.sort_by(|a, b| {
                    a.sort_val
                        .partial_cmp(&b.sort_val)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            } else {
                all_hits.sort_by(|a, b| {
                    b.sort_val
                        .partial_cmp(&a.sort_val)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
            }
        } else {
            all_hits.sort_by(|a, b| {
                b.score
                    .partial_cmp(&a.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
        }

        let effective_limit = if let Some(k) = ast.knn_k(opts) {
            opts.limit.min(k)
        } else {
            opts.limit
        };

        let reported_total = if let Some(k) = ast.knn_k(opts) {
            all_totals.min(k)
        } else {
            all_totals
        };

        let paged: Vec<crate::search::SearchHit> = all_hits
            .into_iter()
            .skip(opts.offset)
            .take(effective_limit)
            .collect();

        (reported_total, paged)
    }

    pub async fn ft_aggregate(
        &self,
        index: &str,
        query: &str,
        options: crate::search::AggregateOptions,
    ) -> Vec<crate::search::AggregateRow> {
        let ast = crate::search::parse_query(query);
        let search_opts = crate::search::SearchOptions {
            limit: 100_000,
            offset: 0,
            nocontent: false,
            return_fields: if options.load_fields.is_empty() {
                None
            } else {
                Some(options.load_fields.clone())
            },
            sortby: None,
            ..Default::default()
        };
        let (_total, hits) = self.ft_search(index, &ast, &search_opts).await;
        crate::search::execute_aggregate_pipeline(hits, &options)
    }

    pub async fn keys(&self, pattern: &[u8]) -> Vec<Bytes> {
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut all_keys = self.local_db.borrow_mut().keys(pattern);
        let mut pending = Vec::new();
        for (sid, sender) in self.senders.iter().enumerate() {
            if sid != self.shard_id {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::Keys {
                    db: cur_db,
                    pattern: Bytes::copy_from_slice(pattern),
                    responder: tx,
                };
                if sender.send(msg).is_ok() {
                    pending.push(rx);
                }
            }
        }
        for rx in pending {
            if let Ok(shard_keys) = rx.recv_async().await {
                all_keys.extend(shard_keys);
            }
        }
        // Slot by slot in cluster mode, as Redis lists them.
        if self.cluster_enabled {
            all_keys.sort_by_key(|k| key_slot(k));
        }
        all_keys
    }

    pub async fn scan(
        &self,
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
        key_type: Option<&[u8]>,
    ) -> (u64, Vec<Bytes>) {
        let cur_db = crate::connection::CURRENT_DB.get();
        let mut shard_id = (cursor >> 32) as usize;
        let mut slot_idx = (cursor & 0xFFFF_FFFF) as usize;
        if shard_id >= self.num_shards {
            return (0, Vec::new());
        }

        let mut all_keys = Vec::new();
        while shard_id < self.num_shards {
            let needed = count.saturating_sub(all_keys.len()).max(1);
            let (next_slot, keys) = if shard_id == self.shard_id {
                self.local_db
                    .borrow_mut()
                    .scan(slot_idx, pattern, needed, key_type)
            } else {
                let (tx, rx) = flume::bounded(1);
                let msg = ShardMessage::Scan {
                    db: cur_db,
                    params: Box::new(crate::shard::ScanParams {
                        slot: slot_idx,
                        pattern: pattern.map(Bytes::copy_from_slice),
                        count: needed,
                        key_type: key_type.map(Bytes::copy_from_slice),
                    }),
                    responder: tx,
                };
                if self.senders[shard_id].send(msg).is_ok() {
                    rx.recv_async().await.unwrap_or((0, Vec::new()))
                } else {
                    (0, Vec::new())
                }
            };

            all_keys.extend(keys);

            if next_slot == 0 {
                shard_id += 1;
                slot_idx = 0;
                if all_keys.len() >= count || shard_id >= self.num_shards {
                    let next_cursor = if shard_id >= self.num_shards {
                        0
                    } else {
                        (shard_id as u64) << 32
                    };
                    return (next_cursor, all_keys);
                }
            } else {
                let next_cursor = ((shard_id as u64) << 32) | (next_slot as u64);
                return (next_cursor, all_keys);
            }
        }

        (0, all_keys)
    }

    pub async fn random_key(&self) -> Option<Bytes> {
        let cur_db = crate::connection::CURRENT_DB.get();
        let num_shards = self.senders.len();
        if num_shards <= 1 {
            return self.local_db.borrow_mut().random_key();
        }
        let start = self.local_db.borrow_mut().next_rand() % num_shards;
        for i in 0..num_shards {
            let sid = (start + i) % num_shards;
            if sid == self.shard_id {
                if let Some(k) = self.local_db.borrow_mut().random_key() {
                    return Some(k);
                }
            } else {
                let (tx, rx) = flume::bounded(1);
                if self.senders[sid]
                    .send(ShardMessage::RandomKey {
                        db: cur_db,
                        responder: tx,
                    })
                    .is_ok()
                    && let Ok(Some(k)) = rx.recv_async().await
                {
                    return Some(k);
                }
            }
        }
        None
    }

    pub async fn expiretime(&self, key: Bytes, in_millis: bool) -> i64 {
        let target = self.target_shard(&key);
        if target == self.shard_id {
            self.local_db.borrow_mut().expiretime(&key, in_millis)
        } else {
            let (tx, rx) = self.acquire_i64_responder();
            let msg = ShardMessage::ExpireTime {
                db: crate::connection::CURRENT_DB.get(),
                key,
                in_millis,
                responder: tx.clone(),
            };
            let res = if self.senders[target].send(msg).is_ok() {
                rx.recv_async().await.unwrap_or(-2)
            } else {
                -2
            };
            self.release_i64_responder(tx, rx);
            res
        }
    }
}
