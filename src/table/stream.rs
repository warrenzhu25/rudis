//! `RudisTable` operations on stream values.

use super::*;

impl RudisTable {
    /// XCLAIM, with Redis's semantics (`xclaimCommand` in t_stream.c): the
    /// IDs are claimed for `consumer` if idle for at least `min_idle_time`
    /// (FORCE also creates missing PEL entries, but does not skip the idle
    /// check of existing ones), PEL entries whose stream entry is gone are
    /// dropped, and `lastid` raises the group's last-delivered-id.
    #[allow(clippy::too_many_arguments)]
    pub fn xclaim(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: Bytes,
        min_idle_time: u64,
        ids: &[Bytes],
        idle: Option<u64>,
        time: Option<u64>,
        retrycount: Option<usize>,
        force: bool,
        justid: bool,
        lastid: Option<StreamId>,
    ) -> Result<StreamClaimOutcome, String> {
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Err("NOGROUP No such key or consumer group".to_string());
        };
        if self.check_expired_slot(idx) {
            return Err("NOGROUP No such key or consumer group".to_string());
        }
        let Some(entry) = self.table.get_slot_mut(idx) else {
            return Err("NOGROUP No such key or consumer group".to_string());
        };
        let RudisValue::Stream(stream) = &mut entry.val else {
            return Err(errors::WRONGTYPE.to_string());
        };
        let Some(grp) = stream.groups.get_mut(group) else {
            return Err("NOGROUP No such key or consumer group".to_string());
        };
        // Parse every ID first: the command is all or nothing.
        let mut sids = Vec::with_capacity(ids.len());
        for raw_id in ids {
            let s = std::str::from_utf8(raw_id)
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            sids.push(StreamId::parse_exact(s).map_err(|e| e.to_string())?);
        }

        let now_ms = crate::clock::system_now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        // A delivery time in the future (or before the epoch) means now.
        let delivery_time = match (time, idle) {
            (Some(t), _) if t <= now_ms => t,
            (None, Some(i)) => now_ms.checked_sub(i).unwrap_or(now_ms),
            _ => now_ms,
        };

        let mut outcome = StreamClaimOutcome::default();
        if let Some(l) = lastid
            && l > grp.last_delivered_id
        {
            grp.last_delivered_id = l;
            outcome.last_id_advanced = true;
        }

        outcome.consumer_created = !grp.consumers.contains_key(&consumer);
        grp.consumers
            .entry(consumer.clone())
            .and_modify(|c| c.seen_time_ms = now_ms)
            .or_insert_with(|| StreamConsumer {
                name: consumer.clone(),
                seen_time_ms: now_ms,
                active_time_ms: None,
                pel: std::collections::BTreeMap::new(),
            });

        for sid in sids {
            let existing = grp.pel.get(&sid).cloned();
            let Some(fields) = stream.entries.get(&sid) else {
                // The entry is gone: drop its PEL entry.
                if let Some(pe) = existing {
                    grp.pel.remove(&sid);
                    if let Some(old_c) = grp.consumers.get_mut(&pe.consumer) {
                        old_c.pel.remove(&sid);
                    }
                    outcome.deleted.push((sid, pe));
                }
                continue;
            };
            let prev_count = match &existing {
                Some(pe) => {
                    if min_idle_time > 0
                        && now_ms.saturating_sub(pe.delivery_time_ms) < min_idle_time
                    {
                        continue;
                    }
                    if pe.consumer != consumer
                        && let Some(old_c) = grp.consumers.get_mut(&pe.consumer)
                    {
                        old_c.pel.remove(&sid);
                    }
                    pe.delivery_count
                }
                // Like a NACK created by Redis, a forced entry starts at 1.
                None if force => 1,
                None => continue,
            };
            let delivery_count = match retrycount {
                Some(r) => r,
                None if justid => prev_count,
                None => prev_count.saturating_add(1),
            };
            grp.pel.insert(
                sid,
                StreamPelEntry {
                    consumer: consumer.clone(),
                    delivery_time_ms: delivery_time,
                    delivery_count,
                    nack_seq: 0,
                },
            );
            if let Some(new_c) = grp.consumers.get_mut(&consumer) {
                new_c.pel.insert(sid, delivery_time);
            }
            let fields = if justid { Vec::new() } else { fields.clone() };
            outcome.claimed.push((sid, fields));
        }

        if !outcome.claimed.is_empty()
            && let Some(new_c) = grp.consumers.get_mut(&consumer)
        {
            new_c.active_time_ms = Some(now_ms);
        }

        Ok(outcome)
    }

    pub fn xautoclaim(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: Bytes,
        min_idle_time: u64,
        start: &[u8],
        count: usize,
        justid: bool,
    ) -> Result<(String, StreamClaimOutcome), String> {
        let start_s = std::str::from_utf8(start)
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let start_id = if start_s == "-" || start_s == "0" || start_s == "0-0" {
            StreamId::new(0, 0)
        } else {
            StreamId::parse_exact(start_s).map_err(|e| e.to_string())?
        };

        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Err("NOGROUP No such key or consumer group".to_string());
        };
        if self.check_expired_slot(idx) {
            return Err("NOGROUP No such key or consumer group".to_string());
        }
        let Some(entry) = self.table.get_slot_mut(idx) else {
            return Err("NOGROUP No such key or consumer group".to_string());
        };
        let RudisValue::Stream(stream) = &mut entry.val else {
            return Err(errors::WRONGTYPE.to_string());
        };
        let Some(grp) = stream.groups.get_mut(group) else {
            return Err("NOGROUP No such key or consumer group".to_string());
        };

        let now_ms = crate::clock::system_now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let consumer_created = !grp.consumers.contains_key(&consumer);
        grp.consumers
            .entry(consumer.clone())
            .and_modify(|c| c.seen_time_ms = now_ms)
            .or_insert_with(|| StreamConsumer {
                name: consumer.clone(),
                seen_time_ms: now_ms,
                active_time_ms: None,
                pel: std::collections::BTreeMap::new(),
            });

        let candidates: Vec<(StreamId, StreamPelEntry)> = grp
            .pel
            .range(start_id..)
            .take(count.saturating_add(1))
            .map(|(k, v)| (*k, v.clone()))
            .collect();

        let next_cursor = if candidates.len() > count {
            candidates[count].0.to_string()
        } else {
            "0-0".to_string()
        };

        let mut outcome = StreamClaimOutcome {
            consumer_created,
            ..Default::default()
        };

        for (sid, pel_entry) in candidates.into_iter().take(count) {
            let Some(fields) = stream.entries.get(&sid).cloned() else {
                grp.pel.remove(&sid);
                if let Some(old_c) = grp.consumers.get_mut(&pel_entry.consumer) {
                    old_c.pel.remove(&sid);
                }
                outcome.deleted.push((sid, pel_entry));
                continue;
            };

            let elapsed = now_ms.saturating_sub(pel_entry.delivery_time_ms);
            if elapsed >= min_idle_time {
                if let Some(old_c) = grp.consumers.get_mut(&pel_entry.consumer) {
                    old_c.pel.remove(&sid);
                }
                if let Some(pe) = grp.pel.get_mut(&sid) {
                    pe.consumer = consumer.clone();
                    pe.delivery_time_ms = now_ms;
                    pe.nack_seq = 0;
                    if !justid {
                        pe.delivery_count = pe.delivery_count.saturating_add(1);
                    }
                }
                if let Some(new_c) = grp.consumers.get_mut(&consumer) {
                    new_c.pel.insert(sid, now_ms);
                }
                outcome.claimed.push((sid, fields));
            }
        }

        if !outcome.claimed.is_empty()
            && let Some(new_c) = grp.consumers.get_mut(&consumer)
        {
            new_c.active_time_ms = Some(now_ms);
        }

        Ok((next_cursor, outcome))
    }

    pub(super) fn stream_group_ref(
        &mut self,
        key: &[u8],
        group: &[u8],
    ) -> Option<(&RudisStream, &StreamGroup)> {
        let idx = self.table.find(key, hash_key(key))?;
        match &self.table.get_slot(idx)?.val {
            RudisValue::Stream(s) => Some((s, s.groups.get(group)?)),
            _ => None,
        }
    }

    /// The group's last-delivered-id, entries-read and the PEL entries of
    /// `ids` (skipping IDs not pending or no longer in the stream), or None
    /// if the stream or group does not exist.
    pub fn stream_group_snapshot(
        &mut self,
        key: &[u8],
        group: &[u8],
        ids: &[StreamId],
    ) -> Option<StreamGroupSnapshot> {
        let (stream, grp) = self.stream_group_ref(key, group)?;
        let pel = ids
            .iter()
            .filter(|id| stream.entries.contains_key(id))
            .filter_map(|id| grp.pel.get(id).map(|pe| (*id, pe.clone())))
            .collect();
        Some(StreamGroupSnapshot {
            last_delivered_id: grp.last_delivered_id,
            entries_read: grp.entries_read,
            pel,
        })
    }

    /// Whether `group` of the stream at `key` has a consumer named `consumer`.
    pub fn stream_has_consumer(&mut self, key: &[u8], group: &[u8], consumer: &[u8]) -> bool {
        self.stream_group_ref(key, group)
            .is_some_and(|(_, grp)| grp.consumers.contains_key(consumer))
    }

    /// The exact `(MAXLEN, MINID)` thresholds that make an exact trim (no
    /// `~`, no LIMIT) of the stream as it was reproduce the trim that just
    /// left it as it is now, given the trim's original thresholds. Like
    /// Redis's `streamRewriteTrimArgument`, MAXLEN becomes the stream's
    /// length and MINID its first ID (the maximum ID if it is empty). An
    /// ACKED MINID trim only removes acknowledged entries, so it becomes the
    /// first remaining acknowledged entry below the original MINID, if any.
    pub fn stream_exact_trim_args(
        &mut self,
        key: &[u8],
        maxlen: Option<usize>,
        minid: Option<StreamId>,
        strategy: StreamTrimStrategy,
    ) -> (Option<usize>, Option<StreamId>) {
        let stream = self.table.find(key, hash_key(key)).and_then(|idx| {
            match &self.table.get_slot(idx)?.val {
                RudisValue::Stream(s) => Some(s.as_ref()),
                _ => None,
            }
        });
        let Some(stream) = stream else {
            return (maxlen, minid);
        };
        let exact_maxlen = maxlen.map(|_| stream.entries.len());
        let exact_minid = minid.map(|orig| {
            if strategy == StreamTrimStrategy::Acked {
                stream
                    .entries
                    .keys()
                    .take_while(|id| **id < orig)
                    .find(|id| Self::is_entry_acked(&stream.groups, id))
                    .copied()
                    .unwrap_or(orig)
            } else {
                stream
                    .entries
                    .keys()
                    .next()
                    .copied()
                    .unwrap_or(StreamId::new(u64::MAX, u64::MAX))
            }
        });
        (exact_maxlen, exact_minid)
    }

    pub fn xadd(
        &mut self,
        key: Bytes,
        add_id: StreamAddId,
        fields: Vec<(Bytes, Bytes)>,
        nomkstream: bool,
        maxlen: Option<usize>,
        minid: Option<StreamId>,
        approx: bool,
        trim_strategy: StreamTrimStrategy,
        idmp: Option<StreamIdmpOption>,
        limit: Option<usize>,
    ) -> Result<StreamAddResult, &'static str> {
        let now_ms = crate::clock::system_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let (pid, iid_opt) = match &idmp {
            Some(StreamIdmpOption::Manual { producer, iid }) => {
                (Some(producer.clone()), Some(iid.clone()))
            }
            Some(StreamIdmpOption::Auto { producer }) => (
                Some(producer.clone()),
                Some(compute_stream_auto_iid(&fields)),
            ),
            None => (None, None),
        };

        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h) {
            if self.check_expired_slot(idx) {
                if nomkstream {
                    return Ok(StreamAddResult::NoMkStream);
                }
                let mut stream = RudisStream::new();
                let final_id = Self::compute_stream_id(&mut stream, add_id)?;
                stream.last_id = final_id;
                stream.entries_added = 1;
                stream.entries.insert(final_id, fields);
                stream.add_entry_to_nodes(final_id);
                if let (Some(p), Some(iid)) = (pid, iid_opt) {
                    stream.record_idmp(p, iid, final_id, now_ms);
                }
                Self::apply_stream_trim(&mut stream, maxlen, minid, approx, trim_strategy, limit);

                let entry = RudisEntry::new(
                    CompactKey::new(&key),
                    RudisValue::Stream(Box::new(stream)),
                    Expiry::from(None),
                );
                self.table.insert(entry);
                return Ok(StreamAddResult::Added(final_id));
            }

            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => {
                        if let (Some(p), Some(iid)) = (&pid, &iid_opt)
                            && let Some(dup_id) = stream.find_unexpired_idmp(p, iid, now_ms)
                        {
                            stream.iids_duplicates += 1;
                            return Ok(StreamAddResult::Duplicate(dup_id));
                        }
                        let final_id = Self::compute_stream_id(stream, add_id)?;
                        stream.last_id = final_id;
                        stream.entries_added += 1;
                        stream.entries.insert(final_id, fields);
                        stream.add_entry_to_nodes(final_id);
                        if let (Some(p), Some(iid)) = (pid, iid_opt) {
                            stream.record_idmp(p, iid, final_id, now_ms);
                        }
                        Self::apply_stream_trim(
                            stream,
                            maxlen,
                            minid,
                            approx,
                            trim_strategy,
                            limit,
                        );
                        return Ok(StreamAddResult::Added(final_id));
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        if nomkstream {
            return Ok(StreamAddResult::NoMkStream);
        }

        let mut stream = RudisStream::new();
        let final_id = Self::compute_stream_id(&mut stream, add_id)?;
        stream.last_id = final_id;
        stream.entries_added = 1;
        stream.entries.insert(final_id, fields);
        stream.add_entry_to_nodes(final_id);
        if let (Some(p), Some(iid)) = (pid, iid_opt) {
            stream.record_idmp(p, iid, final_id, now_ms);
        }
        Self::apply_stream_trim(&mut stream, maxlen, minid, approx, trim_strategy, limit);

        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::Stream(Box::new(stream)),
            Expiry::from(None),
        );
        self.table.insert(entry);
        Ok(StreamAddResult::Added(final_id))
    }

    pub fn get_stream(&mut self, key: &[u8]) -> Result<Option<&RudisStream>, &'static str> {
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Ok(None);
        };
        if let Some(entry) = self.table.get_slot(idx) {
            if entry
                .expire_at()
                .is_some_and(|exp| exp <= crate::clock::now())
            {
                return Ok(None);
            }
            match &entry.val {
                RudisValue::Stream(stream) => Ok(Some(stream)),
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            Ok(None)
        }
    }

    pub fn get_or_create_stream_mut(
        &mut self,
        key: &Bytes,
    ) -> Result<&mut RudisStream, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                let entry = RudisEntry::new(
                    CompactKey::new(key),
                    RudisValue::Stream(Box::default()),
                    Expiry::from(None),
                );
                self.table.insert(entry);
            } else if let Some(entry) = self.table.get_slot_mut(idx)
                && !matches!(entry.val, RudisValue::Stream(_))
            {
                return Err(errors::WRONGTYPE);
            }
        } else {
            let entry = RudisEntry::new(
                CompactKey::new(key),
                RudisValue::Stream(Box::default()),
                Expiry::from(None),
            );
            self.table.insert(entry);
        }
        let idx = self
            .table
            .find(key, h)
            .ok_or("failed to locate inserted stream")?;
        let entry = self
            .table
            .get_slot_mut(idx)
            .ok_or("failed to access stream slot")?;
        match &mut entry.val {
            RudisValue::Stream(stream) => Ok(stream),
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xlen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Stream(stream) => Ok(stream.len()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn xrange(
        &mut self,
        key: &[u8],
        start: &str,
        end: &str,
        count: Option<usize>,
    ) -> Result<Vec<(StreamId, Vec<(Bytes, Bytes)>)>, &'static str> {
        let start_bound = parse_range_bound(start, true)?;
        let end_bound = parse_range_bound(end, false)?;
        if is_stream_range_empty(&start_bound, &end_bound) {
            return Ok(Vec::new());
        }

        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Stream(stream) => {
                        let limit = count.unwrap_or(usize::MAX);
                        let mut items = Vec::new();
                        for (id, fields) in
                            stream.entries.range((start_bound, end_bound)).take(limit)
                        {
                            items.push((*id, fields.clone()));
                        }
                        Ok(items)
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    pub fn xrevrange(
        &mut self,
        key: &[u8],
        end: &str,
        start: &str,
        count: Option<usize>,
    ) -> Result<Vec<(StreamId, Vec<(Bytes, Bytes)>)>, &'static str> {
        let start_bound = parse_range_bound(start, true)?;
        let end_bound = parse_range_bound(end, false)?;
        if is_stream_range_empty(&start_bound, &end_bound) {
            return Ok(Vec::new());
        }

        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Stream(stream) => {
                        let limit = count.unwrap_or(usize::MAX);
                        let mut items = Vec::new();
                        for (id, fields) in stream
                            .entries
                            .range((start_bound, end_bound))
                            .rev()
                            .take(limit)
                        {
                            items.push((*id, fields.clone()));
                        }
                        Ok(items)
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    pub fn stream_last_id(&mut self, key: &[u8]) -> Option<StreamId> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return None;
            }
            if let Some(entry) = self.table.get_slot(idx)
                && let RudisValue::Stream(s) = &entry.val
            {
                return Some(s.last_id);
            }
        }
        None
    }

    pub fn xread(
        &mut self,
        keys: &[Bytes],
        ids: &[String],
        count: Option<usize>,
        maxcount: Option<usize>,
        maxsize: Option<usize>,
    ) -> Result<Vec<(Bytes, Vec<(StreamId, Vec<(Bytes, Bytes)>)>)>, &'static str> {
        if keys.len() != ids.len() {
            return Err("ERR Unbalanced XREAD list of streams and IDs");
        }
        let mut results = Vec::new();
        let per_stream_limit = count.unwrap_or(usize::MAX);
        let max_total = maxcount.unwrap_or(usize::MAX);
        let max_bytes = maxsize.unwrap_or(usize::MAX);
        let mut total_entries = 0;
        let mut total_bytes = 0;

        for (k, id_str) in keys.iter().zip(ids.iter()) {
            if total_entries >= max_total {
                break;
            }
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    match &entry.val {
                        RudisValue::Stream(stream) => {
                            let mut entries = Vec::new();
                            if id_str == "+" {
                                if let Some((&last_id, fields)) = stream.entries.iter().next_back()
                                    && entries.len() < per_stream_limit
                                    && total_entries < max_total
                                {
                                    let entry_bytes: usize = 20
                                        + fields
                                            .iter()
                                            .map(|(f, v)| f.len() + v.len() + 10)
                                            .sum::<usize>();
                                    if total_entries == 0
                                        || total_bytes + entry_bytes <= max_bytes
                                        || entries.is_empty()
                                    {
                                        entries.push((last_id, fields.clone()));
                                        total_entries += 1;
                                        total_bytes += entry_bytes;
                                    }
                                }
                            } else {
                                let lower_bound = if id_str == "$" {
                                    std::ops::Bound::Excluded(stream.last_id)
                                } else {
                                    let bound_id =
                                        if let Some((ms_s, seq_s)) = id_str.split_once('-') {
                                            let ms: u64 = ms_s.parse().map_err(|_| {
                                            "Invalid stream ID specified as stream command argument"
                                        })?;
                                            let seq: u64 = seq_s.parse().map_err(|_| {
                                            "Invalid stream ID specified as stream command argument"
                                        })?;
                                            StreamId::new(ms, seq)
                                        } else {
                                            let ms: u64 = id_str.parse().map_err(|_| {
                                            "Invalid stream ID specified as stream command argument"
                                        })?;
                                            StreamId::new(ms, 0)
                                        };
                                    std::ops::Bound::Excluded(bound_id)
                                };

                                for (id, fields) in stream
                                    .entries
                                    .range((lower_bound, std::ops::Bound::Unbounded))
                                {
                                    if entries.len() >= per_stream_limit
                                        || total_entries >= max_total
                                    {
                                        break;
                                    }
                                    let entry_bytes: usize = 20
                                        + fields
                                            .iter()
                                            .map(|(f, v)| f.len() + v.len() + 10)
                                            .sum::<usize>();
                                    if total_entries > 0 && total_bytes >= max_bytes {
                                        break;
                                    }
                                    entries.push((*id, fields.clone()));
                                    total_entries += 1;
                                    total_bytes += entry_bytes;
                                }
                            }
                            if !entries.is_empty() {
                                results.push((k.clone(), entries));
                            }
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                }
            }
        }
        Ok(results)
    }

    pub fn xdel(&mut self, key: &[u8], ids: &[StreamId]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => {
                        let mut count = 0;
                        for id in ids {
                            if stream.entries.remove(id).is_some() {
                                stream.remove_entry_from_nodes(id);
                                stream.max_deleted_entry_id =
                                    std::cmp::max(stream.max_deleted_entry_id, *id);
                                count += 1;
                            }
                        }
                        Ok(count)
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn xtrim(
        &mut self,
        key: &[u8],
        maxlen: Option<usize>,
        minid: Option<StreamId>,
        approx: bool,
        trim_strategy: StreamTrimStrategy,
        limit: Option<usize>,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => {
                        let trimmed = Self::apply_stream_trim(
                            stream,
                            maxlen,
                            minid,
                            approx,
                            trim_strategy,
                            limit,
                        );
                        Ok(trimmed)
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn xcfgset(
        &mut self,
        key: &[u8],
        duration: Option<u64>,
        maxsize: Option<usize>,
    ) -> Result<(), &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(s) => {
                if let Some(dur) = duration {
                    if s.get_idmp_duration() != dur {
                        s.idmp_producers.clear();
                    }
                    s.idmp_duration = Some(dur);
                }
                if let Some(ms) = maxsize {
                    if s.get_idmp_maxsize() != ms {
                        s.idmp_producers.clear();
                    }
                    s.idmp_maxsize = Some(ms);
                }
                Ok(())
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xsetid(
        &mut self,
        key: &[u8],
        last_id: StreamId,
        entries_added: Option<u64>,
        max_deleted_id: Option<StreamId>,
    ) -> Result<(), &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(s) => {
                if last_id < s.max_deleted_entry_id {
                    return Err(
                        "ERR The ID specified in XSETID is smaller than current max_deleted_entry_id",
                    );
                }
                if !s.entries.is_empty() {
                    let top_id = *s.entries.keys().next_back().unwrap();
                    if last_id < top_id {
                        return Err(
                            "ERR The ID specified in XSETID is smaller than the target stream top item",
                        );
                    }
                    if let Some(ea) = entries_added
                        && (s.entries.len() as u64) > ea
                    {
                        return Err(
                            "ERR The entries_added specified in XSETID is smaller than the target stream length",
                        );
                    }
                }
                s.last_id = last_id;
                if let Some(ea) = entries_added {
                    s.entries_added = ea;
                    // A group can't have read more entries than were ever
                    // added: lowering entries_added below a group's
                    // entries_read left a negative lag, and an RDB the
                    // loader refuses (entries_read past entries_added).
                    for g in s.groups.values_mut() {
                        if g.entries_read.is_some_and(|r| r > ea) {
                            g.entries_read = Some(ea);
                        }
                    }
                }
                if let Some(md) = max_deleted_id
                    && md != StreamId::default()
                {
                    s.max_deleted_entry_id = md;
                }
                Ok(())
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xdelex(
        &mut self,
        key: &[u8],
        strategy: StreamTrimStrategy,
        ids: &[StreamId],
    ) -> (Vec<i64>, usize) {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return (vec![-1; ids.len()], 0);
                }
                i
            }
            None => return (vec![-1; ids.len()], 0),
        };
        let entry = match self.table.get_slot_mut(idx) {
            Some(e) => e,
            None => return (vec![-1; ids.len()], 0),
        };
        match &mut entry.val {
            RudisValue::Stream(s) => {
                let mut results = Vec::with_capacity(ids.len());
                let mut dirty_count = 0;
                for id in ids {
                    match strategy {
                        StreamTrimStrategy::Acked => {
                            if !s.entries.contains_key(id) {
                                results.push(-1);
                            } else if !Self::is_entry_acked(&s.groups, id) {
                                results.push(2);
                            } else {
                                s.entries.remove(id);
                                s.remove_entry_from_nodes(id);
                                s.max_deleted_entry_id = std::cmp::max(s.max_deleted_entry_id, *id);
                                results.push(1);
                                dirty_count += 1;
                            }
                        }
                        StreamTrimStrategy::DelRef => {
                            let in_stream = s.entries.remove(id).is_some();
                            if in_stream {
                                s.remove_entry_from_nodes(id);
                                s.max_deleted_entry_id = std::cmp::max(s.max_deleted_entry_id, *id);
                            }
                            let mut in_pel = false;
                            for grp in s.groups.values_mut() {
                                if let Some(pe) = grp.pel.remove(id) {
                                    in_pel = true;
                                    if let Some(cons) = grp.consumers.get_mut(&pe.consumer) {
                                        cons.pel.remove(id);
                                    }
                                }
                            }
                            if in_stream || in_pel {
                                dirty_count += 1;
                            }
                            if in_stream {
                                results.push(1);
                            } else {
                                results.push(-1);
                            }
                        }
                        StreamTrimStrategy::KeepRef => {
                            if s.entries.remove(id).is_some() {
                                s.remove_entry_from_nodes(id);
                                s.max_deleted_entry_id = std::cmp::max(s.max_deleted_entry_id, *id);
                                results.push(1);
                                dirty_count += 1;
                            } else {
                                results.push(-1);
                            }
                        }
                    }
                }
                (results, dirty_count)
            }
            _ => (vec![-1; ids.len()], 0),
        }
    }

    pub fn xackdel(
        &mut self,
        key: &[u8],
        group: &[u8],
        strategy: StreamTrimStrategy,
        ids: &[StreamId],
    ) -> (Vec<i64>, usize) {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return (vec![-1; ids.len()], 0);
                }
                i
            }
            None => return (vec![-1; ids.len()], 0),
        };
        let entry = match self.table.get_slot_mut(idx) {
            Some(e) => e,
            None => return (vec![-1; ids.len()], 0),
        };
        match &mut entry.val {
            RudisValue::Stream(s) => {
                if !s.groups.contains_key(group) {
                    return (vec![-1; ids.len()], 0);
                }
                let mut results = Vec::with_capacity(ids.len());
                let mut dirty_count = 0;
                for id in ids {
                    let in_pel = if let Some(grp) = s.groups.get_mut(group) {
                        if let Some(pe) = grp.pel.remove(id) {
                            if let Some(cons) = grp.consumers.get_mut(&pe.consumer) {
                                cons.pel.remove(id);
                            }
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };

                    match strategy {
                        StreamTrimStrategy::Acked => {
                            if !s.entries.contains_key(id) {
                                if in_pel {
                                    results.push(1);
                                    dirty_count += 1;
                                } else {
                                    results.push(-1);
                                }
                            } else if !Self::is_entry_acked(&s.groups, id) {
                                results.push(2);
                                if in_pel {
                                    dirty_count += 1;
                                }
                            } else {
                                s.entries.remove(id);
                                s.remove_entry_from_nodes(id);
                                s.max_deleted_entry_id = std::cmp::max(s.max_deleted_entry_id, *id);
                                results.push(1);
                                dirty_count += 1;
                            }
                        }
                        StreamTrimStrategy::DelRef => {
                            let in_stream = s.entries.remove(id).is_some();
                            if in_stream {
                                s.remove_entry_from_nodes(id);
                                s.max_deleted_entry_id = std::cmp::max(s.max_deleted_entry_id, *id);
                            }
                            let mut any_pel = in_pel;
                            for other_grp in s.groups.values_mut() {
                                if let Some(pe) = other_grp.pel.remove(id) {
                                    any_pel = true;
                                    if let Some(cons) = other_grp.consumers.get_mut(&pe.consumer) {
                                        cons.pel.remove(id);
                                    }
                                }
                            }
                            if in_stream || any_pel {
                                dirty_count += 1;
                            }
                            if in_stream || in_pel {
                                results.push(1);
                            } else {
                                results.push(-1);
                            }
                        }
                        StreamTrimStrategy::KeepRef => {
                            let in_stream = s.entries.remove(id).is_some();
                            if in_stream {
                                s.remove_entry_from_nodes(id);
                                s.max_deleted_entry_id = std::cmp::max(s.max_deleted_entry_id, *id);
                            }
                            if in_stream || in_pel {
                                dirty_count += 1;
                                results.push(1);
                            } else {
                                results.push(-1);
                            }
                        }
                    }
                }
                (results, dirty_count)
            }
            _ => (vec![-1; ids.len()], 0),
        }
    }

    pub fn xidmprecord(
        &mut self,
        key: &[u8],
        pid: Bytes,
        iid: Bytes,
        id_raw: &[u8],
    ) -> Result<(), &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(s) => {
                let id_str = match std::str::from_utf8(id_raw) {
                    Ok(s) => s,
                    Err(_) => {
                        return Err("ERR Invalid stream ID specified as stream command argument");
                    }
                };
                let stream_id = match StreamId::parse_exact(id_str) {
                    Ok(id) => id,
                    Err(_) => {
                        return Err("ERR Invalid stream ID specified as stream command argument");
                    }
                };
                if pid.is_empty() {
                    return Err("ERR producer ID must be non-empty");
                }
                if iid.is_empty() {
                    return Err("ERR idempotent ID must be non-empty");
                }
                if !s.entries.contains_key(&stream_id) {
                    return Err("ERR No such message in stream");
                }
                let now_ms = crate::clock::system_now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                s.purge_expired_idmp(now_ms);
                if let Some(prod) = s.idmp_producers.get(&pid)
                    && let Some((existing_sid, _)) = prod.iids.get(&iid)
                {
                    if *existing_sid == stream_id {
                        return Ok(());
                    }
                    return Err(
                        "ERR IID already exists for this producer with a different stream ID",
                    );
                }
                s.record_idmp(pid, iid, stream_id, now_ms);
                Ok(())
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    /// The stream stored at `key`, for loaders that attach extra state.
    pub fn stream_for_load(&mut self, key: &[u8]) -> Option<&mut RudisStream> {
        let h = hash_key(key);
        let (_, entry) = self.table.find_entry_mut(key, h)?;
        match &mut entry.val {
            RudisValue::Stream(s) => Some(s),
            _ => None,
        }
    }

    // REDIS STREAMS CONSUMER GROUPS
    pub fn xgroup_create(
        &mut self,
        key: Bytes,
        group: Bytes,
        id_str: &str,
        mkstream: bool,
        entries_read_opt: Option<u64>,
    ) -> Result<(), &'static str> {
        let h = hash_key(&key);
        let idx_opt = self.table.find(&key, h);
        let stream_slot = idx_opt.filter(|&idx| !self.check_expired_slot(idx));

        if stream_slot.is_none() {
            if !mkstream {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            let stream = RudisStream::new();
            let entry = RudisEntry::new(
                CompactKey::new(&key),
                RudisValue::Stream(Box::new(stream)),
                Expiry::from(None),
            );
            self.table.insert(entry);
        }

        let idx = self.table.find(&key, h).unwrap();
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(stream) => {
                if stream.groups.contains_key(&group) {
                    return Err("BUSYGROUP Consumer Group name already exists");
                }
                let last_delivered_id = if id_str == "$" {
                    stream.last_id
                } else if id_str == "-" {
                    StreamId::default()
                } else if id_str == "+" {
                    stream.last_id
                } else {
                    StreamId::parse(id_str)?
                };
                let entries_read = match entries_read_opt {
                    Some(er) => Some(er.min(stream.entries_added)),
                    None => {
                        if id_str == "$" {
                            Some(stream.entries_added)
                        } else {
                            None
                        }
                    }
                };
                let grp = StreamGroup {
                    name: group.clone(),
                    last_delivered_id,
                    entries_read,
                    consumers: HashMap::new(),
                    pel: std::collections::BTreeMap::new(),
                    next_nack_seq: 0,
                };
                stream.groups.insert(group, grp);
                Ok(())
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xgroup_destroy(&mut self, key: &[u8], group: &[u8]) -> Result<bool, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => Ok(stream.groups.remove(group).is_some()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Err("ERR The XGROUP subcommand requires the key to exist")
            }
        } else {
            Err("ERR The XGROUP subcommand requires the key to exist")
        }
    }

    pub fn xgroup_setid(
        &mut self,
        key: &[u8],
        group: &[u8],
        id_str: &str,
        entries_read_opt: Option<u64>,
    ) -> Result<(), &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => {
                        let grp = stream
                            .groups
                            .get_mut(group)
                            .ok_or("NOGROUP No such consumer group for key name")?;
                        let last_delivered_id = if id_str == "$" {
                            stream.last_id
                        } else if id_str == "-" {
                            StreamId::default()
                        } else if id_str == "+" {
                            stream.last_id
                        } else {
                            StreamId::parse(id_str)?
                        };
                        let entries_read = match entries_read_opt {
                            Some(er) => Some(er.min(stream.entries_added)),
                            None => {
                                if id_str == "$" {
                                    Some(stream.entries_added)
                                } else {
                                    None
                                }
                            }
                        };
                        grp.last_delivered_id = last_delivered_id;
                        grp.entries_read = entries_read;
                        Ok(())
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Err("ERR The XGROUP subcommand requires the key to exist")
            }
        } else {
            Err("ERR The XGROUP subcommand requires the key to exist")
        }
    }

    pub fn xgroup_createconsumer(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: Bytes,
    ) -> Result<bool, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => {
                        let grp = stream
                            .groups
                            .get_mut(group)
                            .ok_or("NOGROUP No such consumer group for key name")?;
                        if grp.consumers.contains_key(&consumer) {
                            Ok(false)
                        } else {
                            let now = crate::clock::system_now()
                                .duration_since(UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_millis() as u64;
                            grp.consumers.insert(
                                consumer.clone(),
                                StreamConsumer {
                                    name: consumer,
                                    seen_time_ms: now,
                                    active_time_ms: None,
                                    pel: std::collections::BTreeMap::new(),
                                },
                            );
                            Ok(true)
                        }
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Err("ERR The XGROUP subcommand requires the key to exist")
            }
        } else {
            Err("ERR The XGROUP subcommand requires the key to exist")
        }
    }

    pub fn xgroup_delconsumer(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: &[u8],
    ) -> Result<Option<usize>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Err("ERR The XGROUP subcommand requires the key to exist");
            }
            if let Some(entry) = self.table.get_slot_mut(idx) {
                match &mut entry.val {
                    RudisValue::Stream(stream) => {
                        let grp = stream
                            .groups
                            .get_mut(group)
                            .ok_or("NOGROUP No such consumer group for key name")?;
                        if let Some(cons) = grp.consumers.remove(consumer) {
                            let pending = cons.pel.len();
                            for id in cons.pel.keys() {
                                grp.pel.remove(id);
                            }
                            Ok(Some(pending))
                        } else {
                            Ok(None)
                        }
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Err("ERR The XGROUP subcommand requires the key to exist")
            }
        } else {
            Err("ERR The XGROUP subcommand requires the key to exist")
        }
    }

    pub fn xreadgroup(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: Bytes,
        id_str: &str,
        count: Option<usize>,
        noack: bool,
        claim: Option<u64>,
        max_bytes: usize,
        total_entries: &mut usize,
        total_bytes: &mut usize,
    ) -> Result<
        (
            Vec<(StreamId, Vec<(Bytes, Bytes)>, Option<(u64, usize)>)>,
            bool,
        ),
        &'static str,
    > {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err(
                        "NOGROUP No such key or consumer group in XREADGROUP with GROUP option",
                    );
                }
                i
            }
            None => {
                return Err(
                    "NOGROUP No such key or consumer group in XREADGROUP with GROUP option",
                );
            }
        };

        let now = crate::clock::system_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let limit = count.unwrap_or(usize::MAX);

        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(stream) => {
                let stream_entries_added = stream.entries_added;
                let stream_entries_len = stream.entries.len();
                let stream_last_id = stream.last_id;
                let stream_max_deleted = stream.max_deleted_entry_id;
                let stream_first_id = stream.entries.keys().next().copied();

                let grp = stream.groups.get_mut(group).ok_or(
                    "NOGROUP No such key or consumer group in XREADGROUP with GROUP option",
                )?;
                let consumer_created = !grp.consumers.contains_key(&consumer);
                let cons =
                    grp.consumers
                        .entry(consumer.clone())
                        .or_insert_with(|| StreamConsumer {
                            name: consumer.clone(),
                            seen_time_ms: now,
                            active_time_ms: None,
                            pel: std::collections::BTreeMap::new(),
                        });
                cons.seen_time_ms = now;

                if id_str == ">" {
                    let mut results = Vec::new();

                    if let Some(min_idle) = claim {
                        let mut candidates: Vec<(StreamId, u64, usize, u64, Bytes)> = Vec::new();
                        for (&id, pe) in &grp.pel {
                            if !stream.entries.contains_key(&id) {
                                continue;
                            }
                            let eligible = if pe.delivery_time_ms == 0 {
                                true
                            } else {
                                now >= pe.delivery_time_ms.saturating_add(min_idle)
                            };
                            if eligible {
                                candidates.push((
                                    id,
                                    pe.delivery_time_ms,
                                    pe.delivery_count,
                                    pe.nack_seq,
                                    pe.consumer.clone(),
                                ));
                            }
                        }
                        candidates.sort_by(|a, b| {
                            if a.1 != b.1 {
                                a.1.cmp(&b.1)
                            } else if a.1 == 0 {
                                a.3.cmp(&b.3)
                            } else {
                                a.0.cmp(&b.0)
                            }
                        });

                        for (id, del_time, del_cnt, _, old_consumer) in candidates {
                            if results.len() >= limit {
                                break;
                            }
                            let fields = match stream.entries.get(&id) {
                                Some(f) => f.clone(),
                                None => continue,
                            };
                            let entry_bytes: usize = 20
                                + fields
                                    .iter()
                                    .map(|(f, v)| f.len() + v.len() + 10)
                                    .sum::<usize>();
                            if *total_entries > 0 && *total_bytes >= max_bytes {
                                break;
                            }
                            let idle_ms = if del_time == 0 {
                                0
                            } else {
                                now.saturating_sub(del_time)
                            };
                            results.push((id, fields, Some((idle_ms, del_cnt))));
                            *total_entries += 1;
                            *total_bytes += entry_bytes;

                            if !old_consumer.is_empty()
                                && old_consumer != consumer
                                && let Some(old_c) = grp.consumers.get_mut(&old_consumer)
                            {
                                old_c.pel.remove(&id);
                            }
                            let new_delivery_count = del_cnt.saturating_add(1);
                            if let Some(pe) = grp.pel.get_mut(&id) {
                                pe.consumer = consumer.clone();
                                pe.delivery_time_ms = now;
                                pe.delivery_count = new_delivery_count;
                                pe.nack_seq = 0;
                            }
                            let cons = grp.consumers.get_mut(&consumer).unwrap();
                            cons.pel.insert(id, now);
                            cons.active_time_ms = Some(now);
                        }
                    }

                    let remaining_limit = limit.saturating_sub(results.len());
                    if remaining_limit > 0 && (*total_entries == 0 || *total_bytes < max_bytes) {
                        let mut new_entries = Vec::new();
                        let range = stream.entries.range((
                            std::ops::Bound::Excluded(grp.last_delivered_id),
                            std::ops::Bound::Unbounded,
                        ));
                        for (&id, fields) in range {
                            if new_entries.len() >= remaining_limit {
                                break;
                            }
                            let entry_bytes: usize = 20
                                + fields
                                    .iter()
                                    .map(|(f, v)| f.len() + v.len() + 10)
                                    .sum::<usize>();
                            if *total_entries > 0 && *total_bytes >= max_bytes {
                                break;
                            }
                            let claim_info = if claim.is_some() {
                                Some((0u64, 0usize))
                            } else {
                                None
                            };
                            new_entries.push((id, fields.clone(), claim_info));
                            *total_entries += 1;
                            *total_bytes += entry_bytes;
                        }

                        if !new_entries.is_empty()
                            && let Some(cons) = grp.consumers.get_mut(&consumer)
                        {
                            cons.active_time_ms = Some(now);
                        }

                        for (id, _, _) in &new_entries {
                            if id > &grp.last_delivered_id {
                                if let Some(er) = grp.entries_read {
                                    let has_tombstones_ahead = stream_entries_len > 0
                                        && stream_max_deleted != StreamId::default()
                                        && grp.last_delivered_id <= stream_max_deleted;
                                    if stream_first_id
                                        .is_some_and(|fid| grp.last_delivered_id >= fid)
                                        && !has_tombstones_ahead
                                    {
                                        grp.entries_read = Some(er + 1);
                                    } else if stream_entries_added > 0 {
                                        grp.entries_read =
                                            RudisStream::estimate_distance_from_fields(
                                                stream_entries_added,
                                                stream_entries_len,
                                                stream_last_id,
                                                stream_max_deleted,
                                                stream_first_id,
                                                id,
                                            );
                                    }
                                } else if stream_entries_added > 0 {
                                    grp.entries_read = RudisStream::estimate_distance_from_fields(
                                        stream_entries_added,
                                        stream_entries_len,
                                        stream_last_id,
                                        stream_max_deleted,
                                        stream_first_id,
                                        id,
                                    );
                                }
                                grp.last_delivered_id = *id;
                            }
                            if !noack {
                                if let Some(prev) = grp.pel.insert(
                                    *id,
                                    StreamPelEntry {
                                        consumer: consumer.clone(),
                                        delivery_time_ms: now,
                                        delivery_count: 1,
                                        nack_seq: 0,
                                    },
                                ) && prev.consumer != consumer
                                    && let Some(old_c) = grp.consumers.get_mut(&prev.consumer)
                                {
                                    old_c.pel.remove(id);
                                }
                                let cons = grp.consumers.get_mut(&consumer).unwrap();
                                cons.pel.insert(*id, now);
                            }
                        }
                        results.extend(new_entries);
                    }
                    let modified = consumer_created || !results.is_empty();
                    Ok((results, modified))
                } else {
                    let start_id = StreamId::parse(id_str)?;
                    let mut results = Vec::new();
                    for (&id, _) in cons.pel.range((
                        std::ops::Bound::Excluded(start_id),
                        std::ops::Bound::Unbounded,
                    )) {
                        if results.len() >= limit {
                            break;
                        }
                        let fields = stream.entries.get(&id).cloned().unwrap_or_default();
                        let entry_bytes: usize = 20
                            + fields
                                .iter()
                                .map(|(f, v)| f.len() + v.len() + 10)
                                .sum::<usize>();
                        if *total_entries > 0 && *total_bytes >= max_bytes {
                            break;
                        }
                        results.push((id, fields, None));
                        *total_entries += 1;
                        *total_bytes += entry_bytes;
                    }
                    if !results.is_empty()
                        && let Some(cons) = grp.consumers.get_mut(&consumer)
                    {
                        cons.active_time_ms = Some(now);
                    }
                    for (id, _, _) in &results {
                        // Like Redis, an entry deleted from the stream is
                        // reported but its delivery metadata is untouched.
                        if !stream.entries.contains_key(id) {
                            continue;
                        }
                        if let Some(pel_entry) = grp.pel.get_mut(id) {
                            pel_entry.delivery_time_ms = now;
                            pel_entry.delivery_count = pel_entry.delivery_count.saturating_add(1);
                        }
                        if let Some(cons) = grp.consumers.get_mut(&consumer) {
                            cons.pel.insert(*id, now);
                        }
                    }
                    Ok((results, consumer_created))
                }
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xnack(
        &mut self,
        key: &[u8],
        group: &[u8],
        mode: crate::resp::XnackMode,
        ids: &[StreamId],
        retrycount: Option<usize>,
        force: bool,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("NOGROUP No such key or consumer group in XNACK with GROUP option");
                }
                i
            }
            None => return Err("NOGROUP No such key or consumer group in XNACK with GROUP option"),
        };

        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(stream) => {
                let grp = stream
                    .groups
                    .get_mut(group)
                    .ok_or("NOGROUP No such key or consumer group in XNACK with GROUP option")?;
                let mut count = 0;
                for &id in ids {
                    if let Some(pe) = grp.pel.get_mut(&id) {
                        if !pe.consumer.is_empty() {
                            if let Some(cons) = grp.consumers.get_mut(&pe.consumer) {
                                cons.pel.remove(&id);
                            }
                            pe.consumer = Bytes::new();
                        }
                        if let Some(rc) = retrycount {
                            pe.delivery_count = rc;
                        } else {
                            match mode {
                                crate::resp::XnackMode::Silent => {
                                    pe.delivery_count = pe.delivery_count.saturating_sub(1);
                                }
                                crate::resp::XnackMode::Fail => {}
                                crate::resp::XnackMode::Fatal => {
                                    pe.delivery_count = 9223372036854775807;
                                }
                            }
                        }
                        pe.delivery_time_ms = 0;
                        grp.next_nack_seq += 1;
                        pe.nack_seq = grp.next_nack_seq;
                        count += 1;
                    } else if force && stream.entries.contains_key(&id) {
                        let new_count = retrycount.unwrap_or(match mode {
                            crate::resp::XnackMode::Silent => 0,
                            crate::resp::XnackMode::Fail => 0,
                            crate::resp::XnackMode::Fatal => 9223372036854775807,
                        });
                        grp.next_nack_seq += 1;
                        grp.pel.insert(
                            id,
                            StreamPelEntry {
                                consumer: Bytes::new(),
                                delivery_time_ms: 0,
                                delivery_count: new_count,
                                nack_seq: grp.next_nack_seq,
                            },
                        );
                        count += 1;
                    }
                }
                Ok(count)
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xack(
        &mut self,
        key: &[u8],
        group: &[u8],
        ids: &[StreamId],
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Ok(0);
                }
                i
            }
            None => return Ok(0),
        };

        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(stream) => {
                let grp = match stream.groups.get_mut(group) {
                    Some(g) => g,
                    None => return Ok(0),
                };
                let mut acked = 0;
                for id in ids {
                    if let Some(pel_entry) = grp.pel.remove(id) {
                        if let Some(cons) = grp.consumers.get_mut(&pel_entry.consumer) {
                            cons.pel.remove(id);
                        }
                        acked += 1;
                    }
                }
                Ok(acked)
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xpending_summary(
        &mut self,
        key: &[u8],
        group: &[u8],
    ) -> Result<
        (
            usize,
            Option<StreamId>,
            Option<StreamId>,
            Vec<(Bytes, usize)>,
        ),
        &'static str,
    > {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("NOGROUP No such key or consumer group");
                }
                i
            }
            None => return Err("NOGROUP No such key or consumer group"),
        };

        let entry = self.table.get_slot_mut(idx).unwrap();
        match &entry.val {
            RudisValue::Stream(stream) => {
                let grp = stream
                    .groups
                    .get(group)
                    .ok_or("NOGROUP No such key or consumer group")?;
                let count = grp.pel.len();
                let min_id = grp.pel.keys().next().copied();
                let max_id = grp.pel.keys().next_back().copied();
                let mut consumer_counts = Vec::new();
                for (name, cons) in &grp.consumers {
                    if !cons.pel.is_empty() {
                        consumer_counts.push((name.clone(), cons.pel.len()));
                    }
                }
                Ok((count, min_id, max_id, consumer_counts))
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xpending_range(
        &mut self,
        key: &[u8],
        group: &[u8],
        start: std::ops::Bound<StreamId>,
        end: std::ops::Bound<StreamId>,
        count: usize,
        consumer: Option<&[u8]>,
        min_idle: Option<u64>,
    ) -> Result<Vec<(StreamId, Bytes, i64, usize)>, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("NOGROUP No such key or consumer group");
                }
                i
            }
            None => return Err("NOGROUP No such key or consumer group"),
        };

        let now = crate::clock::system_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let entry = self.table.get_slot_mut(idx).unwrap();
        match &entry.val {
            RudisValue::Stream(stream) => {
                let grp = stream
                    .groups
                    .get(group)
                    .ok_or("NOGROUP No such key or consumer group")?;
                let mut results = Vec::new();
                if is_stream_range_empty(&start, &end) {
                    return Ok(results);
                }
                for (&id, pel_entry) in grp.pel.range((start, end)) {
                    if let Some(c) = consumer
                        && pel_entry.consumer.as_ref() != c
                    {
                        continue;
                    }
                    let idle = if pel_entry.delivery_time_ms == 0 {
                        -1i64
                    } else {
                        now.saturating_sub(pel_entry.delivery_time_ms) as i64
                    };
                    if let Some(min_idle) = min_idle
                        && idle < min_idle as i64
                    {
                        continue;
                    }
                    results.push((
                        id,
                        pel_entry.consumer.clone(),
                        idle,
                        pel_entry.delivery_count,
                    ));
                    if results.len() >= count {
                        break;
                    }
                }
                Ok(results)
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xinfo_stream(&mut self, key: &[u8]) -> Result<StreamInfo, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(s) => {
                let first_entry = s.entries.iter().next().map(|(id, f)| (*id, f.clone()));
                let last_entry = s.entries.iter().next_back().map(|(id, f)| (*id, f.clone()));
                let now_ms = crate::clock::system_now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                s.purge_expired_idmp(now_ms);
                let pids_tracked = s.idmp_producers.len();
                let iids_tracked = s.idmp_producers.values().map(|p| p.iids.len()).sum();
                let iids_added = s.iids_added;
                let iids_duplicates = s.iids_duplicates;
                let idmp_duration = s.get_idmp_duration();
                let idmp_maxsize = s.get_idmp_maxsize();
                let radix_tree_keys = s.nodes.len();
                let radix_tree_nodes = if s.nodes.is_empty() {
                    0
                } else {
                    s.nodes.len() + 1
                };
                Ok(StreamInfo {
                    length: s.entries.len(),
                    radix_tree_keys,
                    radix_tree_nodes,
                    last_generated_id: s.last_id,
                    max_deleted_entry_id: s.max_deleted_entry_id,
                    entries_added: s.entries_added,
                    recorded_first_entry_id: first_entry.as_ref().map(|(id, _)| *id),
                    groups: s.groups.len(),
                    first_entry,
                    last_entry,
                    pids_tracked,
                    iids_tracked,
                    iids_added,
                    iids_duplicates,
                    idmp_duration,
                    idmp_maxsize,
                })
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xinfo_groups(&mut self, key: &[u8]) -> Result<Vec<StreamGroupInfo>, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &entry.val {
            RudisValue::Stream(s) => {
                let mut res = Vec::with_capacity(s.groups.len());
                for (name, grp) in &s.groups {
                    let lag = s.compute_cg_lag(grp);
                    res.push(StreamGroupInfo {
                        name: name.clone(),
                        consumers: grp.consumers.len(),
                        pending: grp.pel.len(),
                        last_delivered_id: grp.last_delivered_id,
                        entries_read: grp.entries_read,
                        lag,
                    });
                }
                Ok(res)
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xinfo_consumers(
        &mut self,
        key: &[u8],
        group: &[u8],
    ) -> Result<Vec<StreamConsumerInfo>, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &entry.val {
            RudisValue::Stream(s) => {
                let grp = s
                    .groups
                    .get(group)
                    .ok_or("NOGROUP No such key or consumer group")?;
                let now = crate::clock::system_now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let mut res = Vec::with_capacity(grp.consumers.len());
                for (name, cons) in &grp.consumers {
                    let idle = now.saturating_sub(cons.seen_time_ms);
                    let inactive_ms = cons
                        .active_time_ms
                        .map(|a| now.saturating_sub(a) as i64)
                        .unwrap_or(-1);
                    res.push(StreamConsumerInfo {
                        name: name.clone(),
                        pending: cons.pel.len(),
                        idle_ms: idle,
                        inactive_ms,
                    });
                }
                Ok(res)
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn xinfo_stream_full(
        &mut self,
        key: &[u8],
        count: Option<usize>,
    ) -> Result<StreamFullInfo, &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Err("ERR no such key");
                }
                i
            }
            None => return Err("ERR no such key"),
        };
        let entry = self.table.get_slot_mut(idx).unwrap();
        match &mut entry.val {
            RudisValue::Stream(s) => {
                let now_ms = crate::clock::system_now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                s.purge_expired_idmp(now_ms);
                let pids_tracked = s.idmp_producers.len();
                let iids_tracked = s.idmp_producers.values().map(|p| p.iids.len()).sum();
                let iids_added = s.iids_added;
                let iids_duplicates = s.iids_duplicates;
                let idmp_duration = s.get_idmp_duration();
                let idmp_maxsize = s.get_idmp_maxsize();
                let radix_tree_keys = s.nodes.len();
                let radix_tree_nodes = if s.nodes.is_empty() {
                    0
                } else {
                    s.nodes.len() + 1
                };
                let recorded_first_entry_id = s.entries.keys().next().copied();
                let count_limit = count.unwrap_or(10);
                let entries: Vec<_> = if count_limit == 0 {
                    s.entries.iter().map(|(id, f)| (*id, f.clone())).collect()
                } else {
                    s.entries
                        .iter()
                        .take(count_limit)
                        .map(|(id, f)| (*id, f.clone()))
                        .collect()
                };

                let mut group_keys: Vec<_> = s.groups.keys().cloned().collect();
                group_keys.sort();

                let mut groups = Vec::with_capacity(group_keys.len());
                for grp_name in group_keys {
                    let grp = s.groups.get(&grp_name).unwrap();
                    let lag = s.compute_cg_lag(grp);
                    let pel_count = grp.pel.len();
                    let nacked_count = grp
                        .pel
                        .values()
                        .filter(|e| e.consumer.is_empty() || e.delivery_time_ms == 0)
                        .count();

                    let pending: Vec<_> = if count_limit == 0 {
                        grp.pel
                            .iter()
                            .map(|(id, e)| {
                                (
                                    *id,
                                    e.consumer.clone(),
                                    e.delivery_time_ms,
                                    e.delivery_count,
                                )
                            })
                            .collect()
                    } else {
                        grp.pel
                            .iter()
                            .take(count_limit)
                            .map(|(id, e)| {
                                (
                                    *id,
                                    e.consumer.clone(),
                                    e.delivery_time_ms,
                                    e.delivery_count,
                                )
                            })
                            .collect()
                    };

                    let mut consumer_keys: Vec<_> = grp.consumers.keys().cloned().collect();
                    consumer_keys.sort();

                    let mut consumers = Vec::with_capacity(consumer_keys.len());
                    for c_name in consumer_keys {
                        let cons = grp.consumers.get(&c_name).unwrap();
                        let pel_count = cons.pel.len();
                        let pending: Vec<_> = if count_limit == 0 {
                            cons.pel
                                .iter()
                                .map(|(&id, _)| {
                                    let (deliv_time, deliv_count) = grp
                                        .pel
                                        .get(&id)
                                        .map(|e| (e.delivery_time_ms, e.delivery_count))
                                        .unwrap_or((0, 0));
                                    (id, deliv_time, deliv_count)
                                })
                                .collect()
                        } else {
                            cons.pel
                                .iter()
                                .take(count_limit)
                                .map(|(&id, _)| {
                                    let (deliv_time, deliv_count) = grp
                                        .pel
                                        .get(&id)
                                        .map(|e| (e.delivery_time_ms, e.delivery_count))
                                        .unwrap_or((0, 0));
                                    (id, deliv_time, deliv_count)
                                })
                                .collect()
                        };

                        consumers.push(StreamFullConsumerInfo {
                            name: c_name,
                            seen_time_ms: cons.seen_time_ms,
                            active_time_ms: cons.active_time_ms,
                            pel_count,
                            pending,
                        });
                    }

                    groups.push(StreamFullGroupInfo {
                        name: grp_name,
                        last_delivered_id: grp.last_delivered_id,
                        entries_read: grp.entries_read,
                        lag,
                        pel_count,
                        nacked_count,
                        pending,
                        consumers,
                    });
                }

                Ok(StreamFullInfo {
                    length: s.entries.len(),
                    radix_tree_keys,
                    radix_tree_nodes,
                    last_generated_id: s.last_id,
                    max_deleted_entry_id: s.max_deleted_entry_id,
                    entries_added: s.entries_added,
                    recorded_first_entry_id,
                    entries,
                    groups,
                    pids_tracked,
                    iids_tracked,
                    iids_added,
                    iids_duplicates,
                    idmp_duration,
                    idmp_maxsize,
                })
            }
            _ => Err(errors::WRONGTYPE),
        }
    }
}
