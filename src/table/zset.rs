//! `RudisTable` operations on zset values.

use super::*;

impl RudisTable {
    pub fn zunionstore(
        &mut self,
        dest: Bytes,
        keys: &[Bytes],
        weights: &[f64],
        agg: Aggregate,
    ) -> Result<usize, &'static str> {
        let items = self.zunion(keys, weights, agg, true)?;
        let count = items.len();
        self.del(dest.as_ref());
        if count > 0 {
            let mut zset = RudisZSet::new();
            for (m, s) in items {
                zset.insert(s, m);
            }
            let entry = RudisEntry::new(
                CompactKey::new(&dest),
                RudisValue::ZSet(Box::new(zset)),
                Expiry::from(None),
            );
            self.table.insert(entry);
        }
        Ok(count)
    }

    pub fn zinterstore(
        &mut self,
        dest: Bytes,
        keys: &[Bytes],
        weights: &[f64],
        agg: Aggregate,
    ) -> Result<usize, &'static str> {
        let items = self.zinter(keys, weights, agg, true)?;
        let count = items.len();
        self.del(dest.as_ref());
        if count > 0 {
            let mut zset = RudisZSet::new();
            for (m, s) in items {
                zset.insert(s, m);
            }
            let entry = RudisEntry::new(
                CompactKey::new(&dest),
                RudisValue::ZSet(Box::new(zset)),
                Expiry::from(None),
            );
            self.table.insert(entry);
        }
        Ok(count)
    }

    pub fn zdiffstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        let items = self.zdiff(keys, true)?;
        let count = items.len();
        self.del(dest.as_ref());
        if count > 0 {
            let mut zset = RudisZSet::new();
            for (m, s) in items {
                zset.insert(s, m);
            }
            let entry = RudisEntry::new(
                CompactKey::new(&dest),
                RudisValue::ZSet(Box::new(zset)),
                Expiry::from(None),
            );
            self.table.insert(entry);
        }
        Ok(count)
    }

    pub fn zunion(
        &mut self,
        keys: &[Bytes],
        weights: &[f64],
        agg: Aggregate,
        _with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        let mut acc: hashbrown::HashMap<Bytes, f64> = hashbrown::HashMap::new();
        for (i, k) in keys.iter().enumerate() {
            let weight = weights.get(i).copied().unwrap_or(1.0);
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    match &entry.val {
                        RudisValue::ZSet(zs) => {
                            zs.for_each(|m, s| {
                                let val = if agg == Aggregate::Count {
                                    1.0 * weight
                                } else {
                                    s * weight
                                };
                                acc.entry(Bytes::copy_from_slice(m))
                                    .and_modify(|cur| {
                                        *cur = match agg {
                                            Aggregate::Sum | Aggregate::Count => {
                                                let res = *cur + val;
                                                if res.is_nan() { 0.0 } else { res }
                                            }
                                            Aggregate::Min => cur.min(val),
                                            Aggregate::Max => cur.max(val),
                                        };
                                    })
                                    .or_insert(if val.is_nan() { 0.0 } else { val });
                            });
                        }
                        RudisValue::Set(s) => {
                            for m in s.iter() {
                                let val = 1.0 * weight;
                                acc.entry(Bytes::copy_from_slice(m))
                                    .and_modify(|cur| {
                                        *cur = match agg {
                                            Aggregate::Sum | Aggregate::Count => {
                                                let res = *cur + val;
                                                if res.is_nan() { 0.0 } else { res }
                                            }
                                            Aggregate::Min => cur.min(val),
                                            Aggregate::Max => cur.max(val),
                                        };
                                    })
                                    .or_insert(if val.is_nan() { 0.0 } else { val });
                            }
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                }
            }
        }
        let mut res: Vec<(Bytes, f64)> = acc.into_iter().collect();
        res.sort_by(|(m1, s1), (m2, s2)| {
            s1.partial_cmp(s2)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| m1.cmp(m2))
        });
        Ok(res)
    }

    pub fn zinter(
        &mut self,
        keys: &[Bytes],
        weights: &[f64],
        agg: Aggregate,
        _with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        let mut missing = false;
        let mut key_maps: Vec<hashbrown::HashMap<Bytes, f64>> = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            let weight = weights.get(i).copied().unwrap_or(1.0);
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    missing = true;
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    let mut map = hashbrown::HashMap::new();
                    match &entry.val {
                        RudisValue::ZSet(zs) => {
                            zs.for_each(|m, s| {
                                let val = if agg == Aggregate::Count {
                                    1.0 * weight
                                } else {
                                    s * weight
                                };
                                map.insert(
                                    Bytes::copy_from_slice(m),
                                    if val.is_nan() { 0.0 } else { val },
                                );
                            });
                        }
                        RudisValue::Set(s) => {
                            for m in s.iter() {
                                map.insert(Bytes::copy_from_slice(m), 1.0 * weight);
                            }
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                    key_maps.push(map);
                } else {
                    missing = true;
                }
            } else {
                missing = true;
            }
        }
        if missing || key_maps.is_empty() {
            return Ok(Vec::new());
        }
        key_maps.sort_by_key(|m| m.len());
        let first = &key_maps[0];
        let mut result = Vec::new();
        for (m, initial_score) in first {
            let mut score = *initial_score;
            let mut present = true;
            for other in &key_maps[1..] {
                if let Some(other_score) = other.get(m) {
                    score = match agg {
                        Aggregate::Sum | Aggregate::Count => {
                            let res = score + *other_score;
                            if res.is_nan() { 0.0 } else { res }
                        }
                        Aggregate::Min => score.min(*other_score),
                        Aggregate::Max => score.max(*other_score),
                    };
                } else {
                    present = false;
                    break;
                }
            }
            if present {
                result.push((m.clone(), score));
            }
        }
        result.sort_by(|(m1, s1), (m2, s2)| {
            s1.partial_cmp(s2)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| m1.cmp(m2))
        });
        Ok(result)
    }

    pub fn zintercard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut missing = false;
        let mut slot_indices: smallvec::SmallVec<[usize; 8]> =
            smallvec::SmallVec::with_capacity(keys.len());
        for k in keys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    missing = true;
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    if !matches!(entry.val, RudisValue::ZSet(_) | RudisValue::Set(_)) {
                        return Err(errors::WRONGTYPE);
                    }
                    slot_indices.push(idx);
                } else {
                    missing = true;
                }
            } else {
                missing = true;
            }
        }
        if missing || slot_indices.is_empty() {
            return Ok(0);
        }
        #[derive(Clone, Copy)]
        enum SetOrZSetRef<'a> {
            Set(&'a RudisSet),
            ZSet(&'a RudisZSet),
        }
        impl<'a> SetOrZSetRef<'a> {
            #[inline]
            fn len(self) -> usize {
                match self {
                    SetOrZSetRef::Set(s) => s.len(),
                    SetOrZSetRef::ZSet(zs) => zs.len(),
                }
            }
            #[inline]
            fn contains_with_hash(self, m: &[u8], mh: u64) -> bool {
                match self {
                    SetOrZSetRef::Set(s) => s.contains_with_hash(m, mh),
                    SetOrZSetRef::ZSet(zs) => zs.get_score(m).is_some(),
                }
            }
        }
        let mut collections: smallvec::SmallVec<[SetOrZSetRef<'_>; 8]> =
            smallvec::SmallVec::with_capacity(slot_indices.len());
        for &idx in &slot_indices {
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zs) => collections.push(SetOrZSetRef::ZSet(zs.as_ref())),
                    RudisValue::Set(s) => collections.push(SetOrZSetRef::Set(s.as_ref())),
                    _ => {}
                }
            }
        }
        collections.sort_unstable_by_key(|c| c.len());
        if collections[0].len() == 0 {
            return Ok(0);
        }
        let rest = &collections[1..];
        if rest.is_empty() {
            let len = collections[0].len();
            return Ok(if limit > 0 { len.min(limit) } else { len });
        }
        let mut count = 0;
        match collections[0] {
            SetOrZSetRef::Set(s) => {
                for m in s {
                    let mh = hash64(m);
                    if rest.iter().all(|c| c.contains_with_hash(m.as_ref(), mh)) {
                        count += 1;
                        if limit > 0 && count >= limit {
                            return Ok(limit);
                        }
                    }
                }
            }
            SetOrZSetRef::ZSet(zs) => {
                let mut early_exit = false;
                zs.for_each(|m, _| {
                    if early_exit {
                        return;
                    }
                    let mh = hash64(m);
                    if rest.iter().all(|c| c.contains_with_hash(m, mh)) {
                        count += 1;
                        if limit > 0 && count >= limit {
                            early_exit = true;
                        }
                    }
                });
            }
        }
        Ok(count)
    }

    pub fn zdiff(
        &mut self,
        keys: &[Bytes],
        _with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut first_missing = false;
        let mut first: Option<Vec<(Bytes, f64)>> = None;
        let mut other_members = hashbrown::HashSet::new();
        for (i, k) in keys.iter().enumerate() {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    if i == 0 {
                        first_missing = true;
                    }
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    match &entry.val {
                        RudisValue::ZSet(zs) => {
                            if i == 0 {
                                let mut items = Vec::new();
                                zs.for_each(|m, s| items.push((Bytes::copy_from_slice(m), s)));
                                first = Some(items);
                            } else {
                                zs.for_each(|m, _| {
                                    other_members.insert(CompactKey::new(m));
                                });
                            }
                        }
                        RudisValue::Set(s) => {
                            if i == 0 {
                                let mut items = Vec::new();
                                for m in s.iter() {
                                    items.push((Bytes::copy_from_slice(m), 1.0));
                                }
                                first = Some(items);
                            } else {
                                for m in s.iter() {
                                    other_members.insert(CompactKey::new(m));
                                }
                            }
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                } else if i == 0 {
                    first_missing = true;
                }
            } else if i == 0 {
                first_missing = true;
            }
        }
        if first_missing || first.is_none() {
            return Ok(Vec::new());
        }
        let first = first.unwrap();
        let mut diff: Vec<(Bytes, f64)> = first
            .into_iter()
            .filter(|(m, _)| !other_members.contains(m.as_ref()))
            .collect();
        diff.sort_by(|(m1, s1), (m2, s2)| {
            s1.partial_cmp(s2)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| m1.cmp(m2))
        });
        Ok(diff)
    }

    #[inline(always)]
    pub fn zadd_slice_fast(
        &mut self,
        key: &Bytes,
        elements: &[(f64, Bytes)],
        flags: ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        let h = hash_key(key);
        self.zadd_slice_internal(key.as_ref(), h, Some(key), elements, flags)
    }

    #[inline(always)]
    pub fn zadd_slice_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        elements: &[(f64, Bytes)],
        flags: ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        self.zadd_slice_internal(key.as_ref(), h, Some(key), elements, flags)
    }

    pub fn zadd_slice(
        &mut self,
        key: &[u8],
        elements: &[(f64, Bytes)],
        flags: ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        let h = hash_key(key);
        self.zadd_slice_internal(key, h, None, elements, flags)
    }

    /// Like `zadd_slice`, but also returns how many members were added or
    /// had their score changed, whatever `flags.ch` says: the reply counts
    /// only additions without CH, yet a score update is a change that must
    /// be replicated.
    pub fn zadd_slice_changes(
        &mut self,
        key: &[u8],
        elements: &[(f64, Bytes)],
        flags: ZAddFlags,
    ) -> Result<(usize, usize, Option<f64>), &'static str> {
        let h = hash_key(key);
        self.zadd_slice_counts(key, h, elements, flags)
    }

    #[inline(always)]
    pub(super) fn zadd_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        elements: &[(f64, Bytes)],
        flags: ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        self.zadd_slice_counts(key, h, elements, flags)
            .map(|(reply, _, incr)| (reply, incr))
    }

    /// The ZADD reply count, the number of members added or changed, and
    /// the INCR result.
    #[inline(always)]
    pub(super) fn zadd_slice_counts(
        &mut self,
        key: &[u8],
        h: u64,
        elements: &[(f64, Bytes)],
        flags: ZAddFlags,
    ) -> Result<(usize, usize, Option<f64>), &'static str> {
        if let Some((idx, entry)) = self.table.find_entry_mut(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
            } else {
                if let Some(ptr) = entry.uncool() {
                    self.data_bytes = self.data_bytes.saturating_sub(24);
                    self.dropped_tier.push((ptr, true));
                }
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let mut added_count = 0usize;
                        let mut changed_count = 0usize;
                        let mut new_score_incr = None;

                        for &(score, ref member) in elements {
                            if let Some(old_score) = zset.get_score(member) {
                                if flags.nx {
                                    continue;
                                }
                                let new_score = if flags.incr {
                                    let s = old_score + score;
                                    if s.is_nan() {
                                        return Err("resulting score is not a number (NaN)");
                                    }
                                    s
                                } else {
                                    score
                                };
                                if flags.gt && new_score <= old_score {
                                    continue;
                                }
                                if flags.lt && new_score >= old_score {
                                    continue;
                                }
                                if new_score != old_score {
                                    zset.insert(new_score, member.clone());
                                    changed_count += 1;
                                }
                                if flags.incr {
                                    new_score_incr = Some(new_score);
                                }
                            } else {
                                if flags.xx {
                                    continue;
                                }
                                if flags.incr && score.is_nan() {
                                    return Err("resulting score is not a number (NaN)");
                                }
                                zset.insert(score, member.clone());
                                added_count += 1;
                                changed_count += 1;
                                if flags.incr {
                                    new_score_incr = Some(score);
                                }
                            }
                        }

                        let ret_count = if flags.ch { changed_count } else { added_count };
                        return Ok((ret_count, changed_count, new_score_incr));
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        // Key does not exist
        if flags.xx {
            return Ok((0, 0, None));
        }

        let (_, insert_idx) = self.table.find_or_prepare_insert(key, h);
        let mut zset = if elements.len() <= SMALL_ZSET_LIMIT
            && elements
                .iter()
                .all(|(_, m)| m.len() <= SMALL_ZSET_MAX_VALUE)
        {
            let est = crate::packedzset::PackedZSet::estimate_bytes(elements);
            let v = self.arena.acquire_small_zset(est);
            RudisZSet::Small(v)
        } else {
            RudisZSet::new()
        };
        let mut added_count = 0usize;
        let mut new_score_incr = None;

        for &(score, ref member) in elements {
            if flags.incr && score.is_nan() {
                return Err("resulting score is not a number (NaN)");
            }
            zset.insert(score, member.clone());
            added_count += 1;
            if flags.incr {
                new_score_incr = Some(score);
            }
        }

        let entry = RudisEntry::new(
            CompactKey::new(key),
            RudisValue::ZSet(Box::new(zset)),
            Expiry::from(None),
        );
        self.table.insert_prepared(entry, h, insert_idx);
        Ok((added_count, added_count, new_score_incr))
    }

    #[inline]
    pub fn zadd(
        &mut self,
        key: Bytes,
        elements: Vec<(f64, Bytes)>,
        flags: ZAddFlags,
    ) -> Result<(usize, Option<f64>), &'static str> {
        self.zadd_slice_fast(&key, &elements, flags)
    }

    pub fn zscore(&mut self, key: &[u8], member: &[u8]) -> Result<Option<f64>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(None);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => Ok(zset.get_score(member)),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    pub fn zcard(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => Ok(zset.len()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn zrank(
        &mut self,
        key: &[u8],
        member: &[u8],
        rev: bool,
        with_score: bool,
    ) -> Result<Option<(usize, Option<f64>)>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(None);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => {
                        if let Some(rank) = zset.rank(member, rev) {
                            let score = if with_score {
                                zset.get_score(member)
                            } else {
                                None
                            };
                            Ok(Some((rank, score)))
                        } else {
                            Ok(None)
                        }
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    pub fn zcount(
        &mut self,
        key: &[u8],
        min: f64,
        min_inc: bool,
        max: f64,
        max_inc: bool,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => Ok(zset.count(min, min_inc, max, max_inc)),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn zincrby(&mut self, key: Bytes, delta: f64, member: Bytes) -> Result<f64, &'static str> {
        if delta.is_nan() {
            return Err("resulting score is not a number (NaN)");
        }
        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h) {
            if self.check_expired_slot(idx) {
                // Expired slot has been cleaned up, will insert as new below
            } else if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let new_score = if let Some(old_score) = zset.get_score(&member) {
                            let s = old_score + delta;
                            if s.is_nan() {
                                return Err("resulting score is not a number (NaN)");
                            }
                            zset.insert(s, member);
                            s
                        } else {
                            zset.insert(delta, member);
                            delta
                        };
                        return Ok(new_score);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let mut zset = RudisZSet::new();
        zset.insert(delta, member);
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::ZSet(Box::new(zset)),
            Expiry::from(None),
        );
        self.table.insert(entry);
        Ok(delta)
    }

    pub fn zrange(
        &mut self,
        key: &[u8],
        opts: &ZRangeOpts,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => Ok(zset.range(opts)),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    #[inline(always)]
    pub fn zrange_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        opts: &ZRangeOpts,
        is_resp3: bool,
        out: &mut Vec<u8>,
    ) -> Result<crate::shard::CompactResp, &'static str> {
        crate::server_stats::note_key_lookup(self.key_is_live(key));
        if !opts.by_score && !opts.by_lex {
            if let Some((idx, entry)) = self.table.find_entry(key, h) {
                if self.num_expires > 0
                    && let Some(expire_at) = entry.expire_at()
                    && !crate::connection::access_expired_allowed()
                    && crate::clock::now() >= expire_at
                {
                    self.expire_slot(idx);
                    return Ok(crate::shard::CompactResp::EMPTY_ARRAY);
                }
                match &entry.val {
                    RudisValue::ZSet(zset_box) => {
                        let zset = &**zset_box;
                        let n = zset.len();
                        if n == 0 {
                            return Ok(crate::shard::CompactResp::EMPTY_ARRAY);
                        }
                        let mut start = opts.start;
                        let mut stop = opts.stop;
                        let n_i = n as i64;
                        if start < 0 {
                            start = (n_i + start).max(0);
                        }
                        if stop < 0 {
                            stop += n_i;
                        }
                        if start > stop || start >= n_i {
                            return Ok(crate::shard::CompactResp::EMPTY_ARRAY);
                        }
                        let start_u = start.max(0) as usize;
                        let stop_u = (stop.min(n_i - 1) as usize).max(start_u);
                        let limit = stop_u - start_u + 1;

                        if !opts.with_scores {
                            if limit == 1 {
                                match zset {
                                    RudisZSet::Small(v) => {
                                        let elem_idx =
                                            if opts.rev { n - 1 - start_u } else { start_u };
                                        if let Some((_, m)) = v.nth(elem_idx) {
                                            return Ok(crate::shard::CompactResp::Array1Bulk(
                                                Bytes::copy_from_slice(m),
                                            ));
                                        }
                                    }
                                    RudisZSet::Full(tree) => {
                                        let m_opt = if opts.rev {
                                            tree.iter()
                                                .rev()
                                                .nth(start_u)
                                                .map(|(_, m)| Bytes::copy_from_slice(m))
                                        } else {
                                            tree.iter()
                                                .nth(start_u)
                                                .map(|(_, m)| Bytes::copy_from_slice(m))
                                        };
                                        if let Some(m) = m_opt {
                                            return Ok(crate::shard::CompactResp::Array1Bulk(m));
                                        }
                                    }
                                }
                            }
                            out.clear();
                            out.reserve(16 + limit * 28);
                            crate::connection::write_resp_array_header(out, limit);
                            match zset {
                                RudisZSet::Small(v) => {
                                    if opts.rev {
                                        for (_, m) in v.iter_rev().skip(start_u).take(limit) {
                                            crate::connection::write_resp_bulk(out, m);
                                        }
                                    } else {
                                        for (_, m) in v.iter().skip(start_u).take(limit) {
                                            crate::connection::write_resp_bulk(out, m);
                                        }
                                    }
                                }
                                RudisZSet::Full(tree) => {
                                    if opts.rev {
                                        for (_, m) in tree.iter().rev().skip(start_u).take(limit) {
                                            crate::connection::write_resp_bulk(out, m);
                                        }
                                    } else {
                                        for (_, m) in tree.iter().skip(start_u).take(limit) {
                                            crate::connection::write_resp_bulk(out, m);
                                        }
                                    }
                                }
                            }
                            return Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)));
                        }
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                return Ok(crate::shard::CompactResp::EMPTY_ARRAY);
            }
        }
        out.clear();
        self.write_zrange_resp(key, opts, is_resp3, out)?;
        Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
    }

    pub fn zrangestore(
        &mut self,
        dst: &[u8],
        src: &[u8],
        opts: &ZRangeOpts,
    ) -> Result<usize, &'static str> {
        let items = self.zrange(src, opts)?;
        let h_dst = hash_key(dst);
        self.del_with_hash(dst, h_dst);
        if items.is_empty() {
            return Ok(0);
        }
        let mut zset = RudisZSet::new();
        for (member, score) in &items {
            zset.insert(*score, member.clone());
        }
        let count = items.len();
        self.table.insert(RudisEntry::new(
            CompactKey::new(dst),
            RudisValue::ZSet(Box::new(zset)),
            Expiry::from(None),
        ));
        Ok(count)
    }

    pub fn zrem(&mut self, key: &[u8], members: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.zrem_with_hash(key, h, members)
    }

    pub fn zrem_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        members: &[Bytes],
    ) -> Result<usize, &'static str> {
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            let (removed_count, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let mut count = 0usize;
                        for m in members {
                            if zset.remove(m).is_some() {
                                count += 1;
                            }
                        }
                        (count, zset.is_empty())
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (0, false)
            };

            if is_empty && let Some(entry) = self.table.remove(idx) {
                self.recycle_value(entry.val);
            }
            Ok(removed_count)
        } else {
            Ok(0)
        }
    }

    pub fn zpopmin(&mut self, key: &[u8], count: usize) -> Result<Vec<(Bytes, f64)>, &'static str> {
        let h = hash_key(key);
        self.zpopmin_with_hash(key, h, count)
    }

    pub fn zpopmin_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        count: usize,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            let (res, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let popped = zset.pop_min(count);
                        (popped, zset.is_empty())
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (Vec::new(), false)
            };

            if is_empty && let Some(entry) = self.table.remove(idx) {
                self.recycle_value(entry.val);
            }
            Ok(res)
        } else {
            Ok(Vec::new())
        }
    }

    pub fn zpopmax(&mut self, key: &[u8], count: usize) -> Result<Vec<(Bytes, f64)>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            let (res, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let popped = zset.pop_max(count);
                        (popped, zset.is_empty())
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (Vec::new(), false)
            };

            if is_empty && let Some(entry) = self.table.remove(idx) {
                self.recycle_value(entry.val);
            }
            Ok(res)
        } else {
            Ok(Vec::new())
        }
    }

    pub fn zmscore(
        &mut self,
        key: &[u8],
        members: &[Bytes],
    ) -> Result<Vec<Option<f64>>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(vec![None; members.len()]);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => {
                        Ok(members.iter().map(|m| zset.get_score(m.as_ref())).collect())
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(vec![None; members.len()])
            }
        } else {
            Ok(vec![None; members.len()])
        }
    }

    #[inline(always)]
    pub fn zmscore_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        members: &[Bytes],
        out: &mut Vec<u8>,
    ) -> Result<crate::shard::CompactResp, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::server_stats::note_key_lookup(false);
                out.clear();
                out.reserve(16 + members.len() * 5);
                crate::connection::write_resp_array_header(out, members.len());
                for _ in 0..members.len() {
                    crate::connection::write_resp_null(out);
                }
                return Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)));
            }
            crate::server_stats::note_key_lookup(true);
            match &entry.val {
                RudisValue::ZSet(zset) => {
                    out.clear();
                    out.reserve(16 + members.len() * 16);
                    crate::connection::write_resp_array_header(out, members.len());
                    for m in members {
                        if let Some(score) = zset.get_score(m.as_ref()) {
                            crate::connection::write_resp_score(out, score);
                        } else {
                            crate::connection::write_resp_null(out);
                        }
                    }
                    Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            crate::server_stats::note_key_lookup(false);
            out.clear();
            out.reserve(16 + members.len() * 5);
            crate::connection::write_resp_array_header(out, members.len());
            for _ in 0..members.len() {
                crate::connection::write_resp_null(out);
            }
            Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
        }
    }

    pub fn zrandmember(
        &mut self,
        key: &[u8],
        count: Option<i64>,
        _with_scores: bool,
    ) -> Result<Vec<(Bytes, f64)>, &'static str> {
        let h = hash_key(key);
        let items: Vec<(Bytes, f64)> = if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => zset.to_vec(),
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                return Ok(Vec::new());
            }
        } else {
            return Ok(Vec::new());
        };

        if items.is_empty() {
            return Ok(Vec::new());
        }

        let total = items.len();
        match count {
            None => {
                let idx = self.next_rand() % total;
                Ok(vec![items[idx].clone()])
            }
            Some(c) if c >= 0 => {
                let k = (c as usize).min(total);
                let mut indices: Vec<usize> = (0..total).collect();
                for i in 0..k {
                    let r = i + (self.next_rand() % (total - i));
                    indices.swap(i, r);
                }
                let res = indices[..k].iter().map(|&i| items[i].clone()).collect();
                Ok(res)
            }
            Some(c) => {
                let k = (-c) as usize;
                let mut res = Vec::with_capacity(k);
                for _ in 0..k {
                    let idx = self.next_rand() % total;
                    res.push(items[idx].clone());
                }
                Ok(res)
            }
        }
    }

    pub fn zremrangebyrank(
        &mut self,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let removed = zset.rem_range_by_rank(start, stop);
                        let is_empty = zset.is_empty();
                        if is_empty {
                            self.table.remove(idx);
                        }
                        Ok(removed)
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

    pub fn zremrangebyscore(
        &mut self,
        key: &[u8],
        min: f64,
        min_inc: bool,
        max: f64,
        max_inc: bool,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let removed = zset.rem_range_by_score(min, min_inc, max, max_inc);
                        let is_empty = zset.is_empty();
                        if is_empty {
                            self.table.remove(idx);
                        }
                        Ok(removed)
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

    pub fn zremrangebylex(
        &mut self,
        key: &[u8],
        min: &LexBound,
        max: &LexBound,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::ZSet(zset) => {
                        let removed = zset.rem_range_by_lex(min, max);
                        let is_empty = zset.is_empty();
                        if is_empty {
                            self.table.remove(idx);
                        }
                        Ok(removed)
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

    pub fn zlexcount(
        &mut self,
        key: &[u8],
        min: &LexBound,
        max: &LexBound,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => Ok(zset.lex_count(min, max)),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn zscan(
        &mut self,
        key: &[u8],
        cursor: usize,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(usize, Vec<(Bytes, f64)>), &'static str> {
        let h = hash_key(key);
        let items: Vec<(Bytes, f64)> = if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok((0, Vec::new()));
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::ZSet(zset) => zset.to_vec(),
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                return Ok((0, Vec::new()));
            }
        } else {
            return Ok((0, Vec::new()));
        };

        if cursor >= items.len() || items.is_empty() {
            return Ok((0, Vec::new()));
        }

        let mut res = Vec::new();
        let mut idx = cursor;
        while idx < items.len() && res.len() < count {
            let (m, s) = &items[idx];
            let matches = match pattern {
                Some(pat) => crate::pubsub::glob_match(pat, m),
                None => true,
            };
            if matches {
                res.push((m.clone(), *s));
            }
            idx += 1;
        }
        let next_cursor = if idx >= items.len() { 0 } else { idx };
        Ok((next_cursor, res))
    }
}
