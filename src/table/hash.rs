//! `RudisTable` operations on hash values.

use super::*;

impl RudisTable {
    #[inline(always)]
    pub fn hset_slice_fast(
        &mut self,
        key: &Bytes,
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.hset_slice_internal(key.as_ref(), h, Some(key), fields)
    }

    #[inline(always)]
    pub fn hset_slice_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        self.hset_slice_internal(key.as_ref(), h, Some(key), fields)
    }

    #[inline(always)]
    pub fn hset_single_field_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        field: &Bytes,
        val: &Bytes,
    ) -> Result<usize, &'static str> {
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key.as_ref());
            if let Some(fmap) = self.hash_field_expires.get_mut(key.as_ref()) {
                fmap.remove(field.as_ref());
                if fmap.is_empty() {
                    self.hash_field_expires.remove(key.as_ref());
                }
            }
        }
        if let Some((idx, entry)) = self.table.find_entry_mut(key.as_ref(), h) {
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
                    RudisValue::SmallHash(pairs) => {
                        let added = pairs.set(field, val);
                        if (added && pairs.len() > max_entries)
                            || field.len() > max_value
                            || val.len() > max_value
                        {
                            entry.val = RudisValue::Hash(Box::new(pairs.to_map()));
                        }
                        return Ok(added as usize);
                    }
                    RudisValue::Hash(map) => {
                        return Ok(map.insert(field, val) as usize);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let (_, insert_idx) = self.table.find_or_prepare_insert(key.as_ref(), h);
        let val = if field.len() <= max_value && val.len() <= max_value {
            let mut pairs = self.arena.acquire_small_hash(1);
            pairs.push_new(field, val);
            RudisValue::SmallHash(pairs)
        } else {
            let mut map = RudisHashMap::with_capacity(1);
            map.insert(field, val);
            RudisValue::Hash(Box::new(map))
        };
        let entry = RudisEntry::new(CompactKey::new(key), val, Expiry::from(None));
        self.table.insert_prepared(entry, h, insert_idx);
        Ok(1)
    }

    pub fn hset_slice(
        &mut self,
        key: &[u8],
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.hset_slice_internal(key, h, None, fields)
    }

    #[inline(always)]
    pub(super) fn hset_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        fields: &[(Bytes, Bytes)],
    ) -> Result<usize, &'static str> {
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            if let Some(fmap) = self.hash_field_expires.get_mut(key) {
                for (f, _) in fields {
                    fmap.remove(f);
                }
                if fmap.is_empty() {
                    self.hash_field_expires.remove(key);
                }
            }
        }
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
                    RudisValue::SmallHash(pairs) => {
                        let mut added = 0;
                        for (f, v) in fields {
                            if pairs.set(f, v) {
                                added += 1;
                            }
                        }
                        if pairs.len() > max_entries
                            || fields
                                .iter()
                                .any(|(k, v)| k.len() > max_value || v.len() > max_value)
                        {
                            entry.val = RudisValue::Hash(Box::new(pairs.to_map()));
                        }
                        return Ok(added);
                    }
                    RudisValue::Hash(map) => {
                        let mut added = 0;
                        for (f, v) in fields {
                            if map.insert(f, v) {
                                added += 1;
                            }
                        }
                        return Ok(added);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let (_, insert_idx) = self.table.find_or_prepare_insert(key, h);
        let (val, added) = if fields.len() <= max_entries
            && (if fields.len() == 1 {
                fields[0].0.len() <= max_value && fields[0].1.len() <= max_value
            } else {
                !fields
                    .iter()
                    .any(|(k, v)| k.len() > max_value || v.len() > max_value)
            }) {
            let mut pairs = self.arena.acquire_small_hash(fields.len());
            let mut added = 0;
            for (f, v) in fields {
                if pairs.set(f, v) {
                    added += 1;
                }
            }
            (RudisValue::SmallHash(pairs), added)
        } else {
            let mut map = RudisHashMap::with_capacity(fields.len());
            let mut added = 0;
            for (f, v) in fields {
                if map.insert(f, v) {
                    added += 1;
                }
            }
            (RudisValue::Hash(Box::new(map)), added)
        };
        let entry = RudisEntry::new(CompactKey::new(key), val, Expiry::from(None));
        self.table.insert_prepared(entry, h, insert_idx);
        Ok(added)
    }

    #[inline]
    pub fn hset(&mut self, key: Bytes, fields: Vec<(Bytes, Bytes)>) -> Result<usize, &'static str> {
        self.hset_slice_fast(&key, &fields)
    }

    pub fn hsetnx(
        &mut self,
        key: Bytes,
        field: Bytes,
        value: Bytes,
    ) -> Result<usize, &'static str> {
        // A field past its deadline is gone: it neither blocks HSETNX nor
        // lends HINCRBY its old value (reads already skip it).
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(&key);
        }
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        let h = hash_key(&key);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.get_slot_mut_warm(idx)
        {
            match &mut entry.val {
                RudisValue::SmallHash(pairs) => {
                    if pairs.contains(&field) {
                        return Ok(0);
                    }
                    let should_promote = pairs.len() >= max_entries
                        || field.len() > max_value
                        || value.len() > max_value;
                    pairs.push_new(&field, &value);
                    if should_promote {
                        entry.val = RudisValue::Hash(Box::new(pairs.to_map()));
                    }
                    return Ok(1);
                }
                RudisValue::Hash(map) => {
                    if map.contains_key(&field) {
                        return Ok(0);
                    }
                    map.insert(&field, &value);
                    return Ok(1);
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }

        let val = if field.len() > max_value || value.len() > max_value {
            let mut map = RudisHashMap::default();
            map.insert(&field, &value);
            RudisValue::Hash(Box::new(map))
        } else {
            let mut pairs = crate::smallhash::SmallHash::default();
            pairs.push_new(&field, &value);
            RudisValue::SmallHash(pairs)
        };
        let entry = RudisEntry::new(CompactKey::new(&key), val, Expiry::from(None));
        self.table.insert(entry);
        Ok(1)
    }

    /// Fields of `key` past their deadline but not yet deleted, for reads
    /// that skip them without purging (HRANDFIELD, HSCAN). Empty while
    /// writes are re-applied, which see every stored field.
    pub(super) fn expired_fields_view(&self, key: &[u8]) -> HiddenFields {
        if self.hash_field_expires.is_empty() || crate::connection::access_expired_allowed() {
            return HiddenFields::default();
        }
        let Some(fmap) = self.hash_field_expires.get(key) else {
            return HiddenFields::default();
        };
        let now = crate::clock::now();
        HiddenFields(
            fmap.iter()
                .filter(|(_, exp)| now >= **exp)
                .map(|(f, _)| f.clone())
                .collect(),
        )
    }

    /// [`Self::purge_expired_hash_fields`] for HGET: as in Redis, a lazy
    /// expiry there that empties the hash reports only `del`, while other
    /// commands report `hexpired` then `del`.
    pub(super) fn purge_expired_hash_fields_hget(&mut self, key: &[u8]) {
        self.purge_expired_hash_fields_inner(key, ExpiredFieldsEvents::DelOnlyIfEmptied);
    }

    pub fn purge_expired_hash_fields(&mut self, key: &[u8]) {
        self.purge_expired_hash_fields_inner(key, ExpiredFieldsEvents::Full);
    }

    pub(super) fn purge_expired_hash_fields_inner(
        &mut self,
        key: &[u8],
        events: ExpiredFieldsEvents,
    ) {
        // Nothing expires while writes are re-applied, and a read-only
        // replica waits for its master's HDEL (like keys: see
        // `connection::REPLAYING_WRITES`, `replication::hide_expired_keys`).
        if crate::connection::access_expired_allowed() || crate::replication::hide_expired_keys() {
            return;
        }
        let now = crate::clock::now();
        let mut expired = Vec::new();
        let mut empty_map = false;
        if let Some(fmap) = self.hash_field_expires.get_mut(key) {
            fmap.retain(|f, exp| {
                if now >= *exp {
                    expired.push(f.clone());
                    false
                } else {
                    true
                }
            });
            empty_map = fmap.is_empty();
        }
        if empty_map {
            self.hash_field_expires.remove(key);
        }
        if !expired.is_empty() {
            sort_expired_fields(&mut expired);
            crate::replication::log_expired_fields(key, &expired);
            if let Ok(n) = self.hdel(key, &expired) {
                add_expired_subkeys(n);
            }
            self.notify_hash_fields_expired(key, events, &expired);
        }
    }

    /// Keyspace events for fields of `key` removed because they expired:
    /// one `hexpired` however many fields went, then `del` if that emptied
    /// the hash (as Redis does, on lazy and active expiry alike; HGET leaves
    /// out `hexpired` when the hash went, see `purge_expired_hash_fields_hget`).
    /// The subkey events list the `fields` that went.
    pub(super) fn notify_hash_fields_expired(
        &mut self,
        key: &[u8],
        events: ExpiredFieldsEvents,
        fields: &[Bytes],
    ) {
        let gone = !self.exists(key);
        if !gone || events != ExpiredFieldsEvents::DelOnlyIfEmptied {
            crate::connection::notify_hash_fields_event("hexpired", key, fields);
        }
        if gone && events != ExpiredFieldsEvents::NoDel {
            crate::connection::notify_keyspace_event(crate::connection::NOTIFY_GENERIC, "del", key);
        }
    }

    pub fn hexpire(
        &mut self,
        key: &[u8],
        expire_ms: i64,
        is_at: bool,
        condition: crate::resp::HexpireCondition,
        fields: &[Bytes],
    ) -> Result<Vec<i64>, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Ok(vec![-2; fields.len()]);
        };
        if self.check_expired_slot(idx) {
            return Ok(vec![-2; fields.len()]);
        }
        let Some(entry) = self.table.get_slot(idx) else {
            return Ok(vec![-2; fields.len()]);
        };
        match &entry.val {
            RudisValue::SmallHash(_) | RudisValue::Hash(_) => {}
            _ => return Err(errors::WRONGTYPE),
        }

        let (now, now_unix) = crate::clock::now_pair();
        // An absolute time converts from nanoseconds: truncating the clock
        // to milliseconds first stored it up to 1 ms early, and
        // HPEXPIRETIME read it back off by one.
        let (delta_ms, at) = if is_at {
            let at = (expire_ms > 0).then(|| unix_ms_to_instant(expire_ms as u64, now, now_unix));
            let past = at.is_none_or(|at| at <= now);
            (i64::from(!past), at)
        } else {
            (expire_ms, None)
        };

        let mut results = Vec::with_capacity(fields.len());
        let mut to_delete = Vec::new();

        for f in fields {
            let exists = if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => pairs.iter().any(|(k, _)| k == f),
                    RudisValue::Hash(map) => map.contains_key(f),
                    _ => false,
                }
            } else {
                false
            };
            if !exists {
                results.push(-2);
                continue;
            }

            let cur_exp = self
                .hash_field_expires
                .get(key)
                .and_then(|m| m.get(f).copied());

            // While re-applying writes nothing expires (Redis loading rules):
            // a deadline already past is stored, not acted on, so a later
            // HPERSIST in the stream still finds the field.
            if delta_ms <= 0 && !crate::connection::access_expired_allowed() {
                let cond_ok = match condition {
                    crate::resp::HexpireCondition::None => true,
                    crate::resp::HexpireCondition::Nx => cur_exp.is_none(),
                    crate::resp::HexpireCondition::Xx => cur_exp.is_some(),
                    crate::resp::HexpireCondition::Gt => false,
                    crate::resp::HexpireCondition::Lt => true,
                };
                if cond_ok {
                    if let Some(m) = self.hash_field_expires.get_mut(key) {
                        m.remove(f);
                    }
                    to_delete.push(f.clone());
                    results.push(2);
                } else {
                    results.push(0);
                }
            } else {
                let new_exp =
                    at.unwrap_or_else(|| now + Duration::from_millis(delta_ms.max(0) as u64));
                let cond_ok = match condition {
                    crate::resp::HexpireCondition::None => true,
                    crate::resp::HexpireCondition::Nx => cur_exp.is_none(),
                    crate::resp::HexpireCondition::Xx => cur_exp.is_some(),
                    crate::resp::HexpireCondition::Gt => match cur_exp {
                        Some(old) => new_exp > old,
                        None => false,
                    },
                    crate::resp::HexpireCondition::Lt => match cur_exp {
                        Some(old) => new_exp < old,
                        None => true,
                    },
                };
                if cond_ok {
                    self.hash_field_expires
                        .entry(Bytes::copy_from_slice(key))
                        .or_default()
                        .insert(f.clone(), new_exp);
                    results.push(1);
                } else {
                    results.push(0);
                }
            }
        }

        if !to_delete.is_empty()
            && let Ok(n) = self.hdel(key, &to_delete)
        {
            add_expired_subkeys(n);
        }
        Ok(results)
    }

    pub fn httl(
        &mut self,
        key: &[u8],
        is_ms: bool,
        is_expiretime: bool,
        fields: &[Bytes],
    ) -> Result<Vec<i64>, &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Ok(vec![-2; fields.len()]);
        };
        if self.check_expired_slot(idx) {
            return Ok(vec![-2; fields.len()]);
        }
        let Some(entry) = self.table.get_slot(idx) else {
            return Ok(vec![-2; fields.len()]);
        };
        match &entry.val {
            RudisValue::SmallHash(_) | RudisValue::Hash(_) => {}
            _ => return Err(errors::WRONGTYPE),
        }

        let (now, now_unix) = crate::clock::now_pair();
        let mut results = Vec::with_capacity(fields.len());

        for f in fields {
            let exists = match &entry.val {
                RudisValue::SmallHash(pairs) => pairs.iter().any(|(k, _)| k == f),
                RudisValue::Hash(map) => map.contains_key(f),
                _ => false,
            };
            if !exists || hidden.hides(f) {
                results.push(-2);
                continue;
            }
            if let Some(exp) = self
                .hash_field_expires
                .get(key)
                .and_then(|m| m.get(f).copied())
            {
                let rem_ms = exp.saturating_duration_since(now).as_millis() as i64;
                if is_expiretime {
                    let abs_ms = instant_to_unix_ms(exp.max(now), now, now_unix) as i64;
                    results.push(if is_ms { abs_ms } else { (abs_ms + 500) / 1000 });
                } else {
                    results.push(if is_ms { rem_ms } else { (rem_ms + 500) / 1000 });
                }
            } else {
                results.push(-1);
            }
        }
        Ok(results)
    }

    pub fn hpersist(&mut self, key: &[u8], fields: &[Bytes]) -> Result<Vec<i64>, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Ok(vec![-2; fields.len()]);
        };
        if self.check_expired_slot(idx) {
            return Ok(vec![-2; fields.len()]);
        }
        let Some(entry) = self.table.get_slot(idx) else {
            return Ok(vec![-2; fields.len()]);
        };
        match &entry.val {
            RudisValue::SmallHash(_) | RudisValue::Hash(_) => {}
            _ => return Err(errors::WRONGTYPE),
        }

        let mut results = Vec::with_capacity(fields.len());
        for f in fields {
            let exists = match &entry.val {
                RudisValue::SmallHash(pairs) => pairs.iter().any(|(k, _)| k == f),
                RudisValue::Hash(map) => map.contains_key(f),
                _ => false,
            };
            if !exists {
                results.push(-2);
            } else if self
                .hash_field_expires
                .get_mut(key)
                .and_then(|m| m.remove(f))
                .is_some()
            {
                results.push(1);
            } else {
                results.push(-1);
            }
        }
        if let Some(m) = self.hash_field_expires.get(key)
            && m.is_empty()
        {
            self.hash_field_expires.remove(key);
        }
        Ok(results)
    }

    pub fn hgetex(
        &mut self,
        key: &[u8],
        expire: crate::resp::HFieldExpireOpt,
        fields: &[Bytes],
    ) -> Result<HgetexOutcome, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Ok((vec![None; fields.len()], None));
        };
        if self.check_expired_slot(idx) {
            return Ok((vec![None; fields.len()], None));
        }
        let Some(entry) = self.table.get_slot(idx) else {
            return Ok((vec![None; fields.len()], None));
        };
        let mut vals = Vec::with_capacity(fields.len());
        let mut existing_fields = Vec::new();
        match &entry.val {
            RudisValue::SmallHash(pairs) => {
                for f in fields {
                    if let Some(v) = pairs.get(f) {
                        vals.push(Some(Bytes::copy_from_slice(v)));
                        existing_fields.push(f.clone());
                    } else {
                        vals.push(None);
                    }
                }
            }
            RudisValue::Hash(map) => {
                for f in fields {
                    if let Some(v) = map.get(f) {
                        vals.push(Some(Bytes::copy_from_slice(v)));
                        existing_fields.push(f.clone());
                    } else {
                        vals.push(None);
                    }
                }
            }
            _ => return Err(errors::WRONGTYPE),
        }

        if existing_fields.is_empty() {
            return Ok((vals, None));
        }

        // The keyspace event of the change made, if any (Redis's HGETEX),
        // and with subkey notifications on, the fields it changed.
        let subkeys = crate::connection::subkey_notify_enabled(crate::connection::NOTIFY_HASH);
        let mut event = None;
        let mut changed = Vec::new();
        match expire {
            crate::resp::HFieldExpireOpt::None | crate::resp::HFieldExpireOpt::KeepTtl => {}
            crate::resp::HFieldExpireOpt::Persist => {
                if let Some(fmap) = self.hash_field_expires.get_mut(key) {
                    for f in &existing_fields {
                        if fmap.remove(f).is_some() {
                            event = Some("hpersist");
                            if subkeys {
                                changed.push(f.clone());
                            }
                        }
                    }
                    if fmap.is_empty() {
                        self.hash_field_expires.remove(key);
                    }
                }
            }
            crate::resp::HFieldExpireOpt::ExMs(ms) | crate::resp::HFieldExpireOpt::ExAtMs(ms) => {
                let is_at = matches!(expire, crate::resp::HFieldExpireOpt::ExAtMs(_));
                let now_unix_ms = crate::clock::system_now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                let delta_ms = if is_at { ms - now_unix_ms } else { ms };
                if delta_ms <= 0 {
                    event = Some("hdel");
                    let _ = self.hdel(key, &existing_fields);
                    if subkeys {
                        changed = existing_fields;
                    }
                } else {
                    event = Some("hexpire");
                    if subkeys {
                        changed.clone_from(&existing_fields);
                    }
                    let new_exp = crate::clock::now() + Duration::from_millis(delta_ms as u64);
                    let fmap = self
                        .hash_field_expires
                        .entry(Bytes::copy_from_slice(key))
                        .or_default();
                    for f in existing_fields {
                        fmap.insert(f, new_exp);
                    }
                }
            }
        }

        Ok((vals, event.map(|e| (e, changed))))
    }

    pub fn hsetex(
        &mut self,
        key: Bytes,
        condition: crate::resp::HsetexCondition,
        expire: crate::resp::HFieldExpireOpt,
        pairs: Vec<(Bytes, Bytes)>,
    ) -> Result<bool, &'static str> {
        if !self.hash_field_expires.is_empty() {
            // The hash may be recreated right below: its `del`, if it stays
            // gone, is the caller's to report (as Redis's HSETEX does).
            self.purge_expired_hash_fields_inner(&key, ExpiredFieldsEvents::NoDel);
        }
        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h) {
            if !self.check_expired_slot(idx)
                && let Some(entry) = self.table.get_slot(idx)
            {
                match &entry.val {
                    RudisValue::SmallHash(existing) => match condition {
                        crate::resp::HsetexCondition::None => {}
                        crate::resp::HsetexCondition::Fnx => {
                            if pairs
                                .iter()
                                .any(|(f, _)| existing.iter().any(|(k, _)| k == f))
                            {
                                return Ok(false);
                            }
                        }
                        crate::resp::HsetexCondition::Fxx => {
                            if pairs
                                .iter()
                                .any(|(f, _)| !existing.iter().any(|(k, _)| k == f))
                            {
                                return Ok(false);
                            }
                        }
                    },
                    RudisValue::Hash(map) => match condition {
                        crate::resp::HsetexCondition::None => {}
                        crate::resp::HsetexCondition::Fnx => {
                            if pairs.iter().any(|(f, _)| map.contains_key(f)) {
                                return Ok(false);
                            }
                        }
                        crate::resp::HsetexCondition::Fxx => {
                            if pairs.iter().any(|(f, _)| !map.contains_key(f)) {
                                return Ok(false);
                            }
                        }
                    },
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else if condition == crate::resp::HsetexCondition::Fxx {
                return Ok(false);
            }
        } else if condition == crate::resp::HsetexCondition::Fxx {
            return Ok(false);
        }

        let saved_expires: Vec<(Bytes, Instant)> =
            if expire == crate::resp::HFieldExpireOpt::KeepTtl {
                if let Some(fmap) = self.hash_field_expires.get(key.as_ref()) {
                    pairs
                        .iter()
                        .filter_map(|(f, _)| fmap.get(f).map(|&exp| (f.clone(), exp)))
                        .collect()
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            };

        let fields: Vec<Bytes> = pairs.iter().map(|(f, _)| f.clone()).collect();
        self.hset(key.clone(), pairs)?;

        match expire {
            crate::resp::HFieldExpireOpt::None | crate::resp::HFieldExpireOpt::Persist => {}
            crate::resp::HFieldExpireOpt::KeepTtl => {
                if !saved_expires.is_empty() {
                    let fmap = self.hash_field_expires.entry(key).or_default();
                    for (f, exp) in saved_expires {
                        fmap.insert(f, exp);
                    }
                }
            }
            crate::resp::HFieldExpireOpt::ExMs(ms) | crate::resp::HFieldExpireOpt::ExAtMs(ms) => {
                let is_at = matches!(expire, crate::resp::HFieldExpireOpt::ExAtMs(_));
                let now_unix_ms = crate::clock::system_now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64;
                let delta_ms = if is_at { ms - now_unix_ms } else { ms };
                if delta_ms <= 0 {
                    let _ = self.hdel(&key, &fields);
                } else {
                    let new_exp = crate::clock::now() + Duration::from_millis(delta_ms as u64);
                    let fmap = self.hash_field_expires.entry(key).or_default();
                    for f in fields {
                        fmap.insert(f, new_exp);
                    }
                }
            }
        }

        Ok(true)
    }

    pub fn hget(&mut self, key: &[u8], field: &[u8]) -> Result<Option<Bytes>, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields_hget(key);
            if self.replica_hidden_fields(key).hides(field) {
                return Ok(None);
            }
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && let Some(entry) = self.table.get_slot(idx)
        {
            if let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return Ok(None);
            }
            match &entry.val {
                RudisValue::SmallHash(pairs) => Ok(pairs.get(field).map(Bytes::copy_from_slice)),
                RudisValue::Hash(map) => Ok(map.get(field).map(Bytes::copy_from_slice)),
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            Ok(None)
        }
    }

    #[inline(always)]
    pub fn hget_compact(
        &mut self,
        key: &[u8],
        field: &[u8],
    ) -> Result<crate::shard::CompactResp, &'static str> {
        let h = hash_key(key);
        self.hget_compact_with_hash(key, h, field)
    }

    #[inline(always)]
    pub fn hget_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        field: &[u8],
    ) -> Result<crate::shard::CompactResp, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields_hget(key);
            if self.replica_hidden_fields(key).hides(field) {
                return Ok(crate::shard::CompactResp::NULL);
            }
        }
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::server_stats::note_key_lookup(false);
                return Ok(crate::shard::CompactResp::NULL);
            }
            crate::server_stats::note_key_lookup(true);
            match &entry.val {
                RudisValue::SmallHash(pairs) => match pairs.get(field) {
                    Some(v) => Ok(crate::shard::CompactResp::from_bulk_slice(v)),
                    None => Ok(crate::shard::CompactResp::NULL),
                },
                RudisValue::Hash(map) => {
                    if let Some(v) = map.get(field) {
                        return Ok(crate::shard::CompactResp::from_bulk_slice(v));
                    }
                    Ok(crate::shard::CompactResp::NULL)
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            crate::server_stats::note_key_lookup(false);
            Ok(crate::shard::CompactResp::NULL)
        }
    }

    #[inline(always)]
    pub fn write_hget_resp(
        &mut self,
        key: &[u8],
        field: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields_hget(key);
            if self.replica_hidden_fields(key).hides(field) {
                crate::connection::write_resp_null(out);
                return Ok(());
            }
        }
        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::connection::write_resp_null(out);
                return Ok(());
            }
            match &entry.val {
                RudisValue::SmallHash(pairs) => {
                    match pairs.get(field) {
                        Some(v) => crate::connection::write_resp_bulk(out, v),
                        None => crate::connection::write_resp_null(out),
                    }
                    Ok(())
                }
                RudisValue::Hash(map) => {
                    if let Some(v) = map.get(field) {
                        crate::connection::write_resp_bulk(out, v);
                    } else {
                        crate::connection::write_resp_null(out);
                    }
                    Ok(())
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            crate::connection::write_resp_null(out);
            Ok(())
        }
    }

    pub fn hmget(
        &mut self,
        key: &[u8],
        fields: &[Bytes],
    ) -> Result<Vec<Option<Bytes>>, &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(vec![None; fields.len()]);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(fields
                        .iter()
                        .map(|f| {
                            pairs
                                .get(f)
                                .filter(|_| !hidden.hides(f))
                                .map(Bytes::copy_from_slice)
                        })
                        .collect()),
                    RudisValue::Hash(map) => Ok(fields
                        .iter()
                        .map(|f| {
                            map.get(f)
                                .filter(|_| !hidden.hides(f))
                                .map(Bytes::copy_from_slice)
                        })
                        .collect()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(vec![None; fields.len()])
            }
        } else {
            Ok(vec![None; fields.len()])
        }
    }

    #[inline(always)]
    pub fn hmget_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        fields: &[Bytes],
        out: &mut Vec<u8>,
    ) -> Result<crate::shard::CompactResp, &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::server_stats::note_key_lookup(false);
                out.clear();
                out.reserve(16 + fields.len() * 5);
                crate::connection::write_resp_array_header(out, fields.len());
                for _ in 0..fields.len() {
                    crate::connection::write_resp_null(out);
                }
                return Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)));
            }
            crate::server_stats::note_key_lookup(true);
            match &entry.val {
                RudisValue::SmallHash(pairs) => {
                    out.clear();
                    out.reserve(16 + fields.len() * 24);
                    crate::connection::write_resp_array_header(out, fields.len());
                    for f in fields {
                        if let Some(v) = pairs.get(f.as_ref()).filter(|_| !hidden.hides(f)) {
                            crate::connection::write_resp_bulk(out, v);
                        } else {
                            crate::connection::write_resp_null(out);
                        }
                    }
                    Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
                }
                RudisValue::Hash(map) => {
                    out.clear();
                    out.reserve(16 + fields.len() * 24);
                    crate::connection::write_resp_array_header(out, fields.len());
                    for f in fields {
                        if let Some(v) = map.get(f.as_ref()).filter(|_| !hidden.hides(f)) {
                            crate::connection::write_resp_bulk(out, v);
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
            out.reserve(16 + fields.len() * 5);
            crate::connection::write_resp_array_header(out, fields.len());
            for _ in 0..fields.len() {
                crate::connection::write_resp_null(out);
            }
            Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
        }
    }

    pub fn hdel(&mut self, key: &[u8], fields: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.hdel_with_hash(key, h, fields)
    }

    pub fn hdel_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        fields: &[Bytes],
    ) -> Result<usize, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            let (count, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::SmallHash(pairs) => {
                        let mut c = 0;
                        for f in fields {
                            if pairs.remove(f) {
                                c += 1;
                            }
                        }
                        (c, pairs.is_empty())
                    }
                    RudisValue::Hash(map) => {
                        let mut c = 0;
                        for f in fields {
                            if map.remove(f) {
                                c += 1;
                            }
                        }
                        (c, map.is_empty())
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (0, false)
            };

            if !self.hash_field_expires.is_empty() {
                if is_empty {
                    self.hash_field_expires.remove(key);
                } else if let Some(fmap) = self.hash_field_expires.get_mut(key) {
                    for f in fields {
                        fmap.remove(f);
                    }
                    if fmap.is_empty() {
                        self.hash_field_expires.remove(key);
                    }
                }
            }

            if is_empty && let Some(entry) = self.table.remove(idx) {
                self.recycle_value(entry.val);
            }
            Ok(count)
        } else {
            Ok(0)
        }
    }

    /// The `fields` of hash `key` an HDEL would delete right now, in
    /// argument order, repeats included (for subkey notifications). Purges expired fields
    /// first, as HDEL does, so the HDEL that follows finds the same ones.
    pub fn hash_fields_present(&mut self, key: &[u8], fields: &[Bytes]) -> Vec<Bytes> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            return Vec::new();
        };
        if self.check_expired_slot(idx) {
            return Vec::new();
        }
        let Some(entry) = self.table.get_slot(idx) else {
            return Vec::new();
        };
        let mut present: Vec<Bytes> = Vec::with_capacity(fields.len());
        for f in fields {
            let exists = match &entry.val {
                RudisValue::SmallHash(pairs) => pairs.get(f).is_some(),
                RudisValue::Hash(map) => map.contains_key(f),
                _ => return Vec::new(),
            };
            if exists {
                present.push(f.clone());
            }
        }
        present
    }

    /// Whether every one of `fields` of hash `key` has a deadline already
    /// past. A read-only replica keeps such fields until
    /// its master's HDEL for them arrives: that HDEL is their expiry.
    pub fn hash_fields_all_past_deadline(&self, key: &[u8], fields: &[Bytes]) -> bool {
        let Some(fmap) = self.hash_field_expires.get(key) else {
            return false;
        };
        let now = crate::clock::now();
        !fields.is_empty()
            && fields
                .iter()
                .all(|f| fmap.get(f).is_some_and(|exp| now >= *exp))
    }

    pub fn hexists(&mut self, key: &[u8], field: &[u8]) -> Result<bool, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            if self.replica_hidden_fields(key).hides(field) {
                return Ok(false);
            }
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(false);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(pairs.iter().any(|(k, _)| k == field)),
                    RudisValue::Hash(map) => Ok(map.contains_key(field)),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(false)
            }
        } else {
            Ok(false)
        }
    }

    pub fn hlen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(pairs.len()),
                    RudisValue::Hash(map) => Ok(map.len()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn hgetall(&mut self, key: &[u8]) -> Result<Vec<(Bytes, Bytes)>, &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(pairs
                        .iter()
                        .filter(|(k, _)| !hidden.hides(k))
                        .map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)))
                        .collect()),
                    RudisValue::Hash(map) => Ok(map
                        .iter()
                        .filter(|(k, _)| !hidden.hides(k))
                        .map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)))
                        .collect()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    /// Zero-allocation RESP serializer for `HGETALL`: writes directly from
    /// `SmallHash` or `PackedHash` into `out` without intermediate `Vec`,
    /// `Bytes::copy_from_slice`, or `format!` allocations.
    pub fn write_hgetall_resp(
        &mut self,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        let h = hash_key(key);
        let Some(idx) = self.table.find(key, h) else {
            crate::connection::write_resp_map_len(out, 0);
            return Ok(());
        };
        if self.check_expired_slot(idx) {
            crate::connection::write_resp_map_len(out, 0);
            return Ok(());
        }
        let Some(entry) = self.table.get_slot(idx) else {
            crate::connection::write_resp_map_len(out, 0);
            return Ok(());
        };
        match &entry.val {
            RudisValue::SmallHash(pairs) => {
                if hidden.0.is_empty() {
                    crate::connection::write_resp_map_len(out, pairs.len());
                    for (k, v) in pairs.iter() {
                        crate::connection::write_resp_bulk(out, k);
                        crate::connection::write_resp_bulk(out, v);
                    }
                } else {
                    let count = pairs.iter().filter(|(k, _)| !hidden.hides(k)).count();
                    crate::connection::write_resp_map_len(out, count);
                    for (k, v) in pairs.iter() {
                        if !hidden.hides(k) {
                            crate::connection::write_resp_bulk(out, k);
                            crate::connection::write_resp_bulk(out, v);
                        }
                    }
                }
                Ok(())
            }
            RudisValue::Hash(map) => {
                if hidden.0.is_empty() {
                    crate::connection::write_resp_map_len(out, map.len());
                    for (k, v) in map.iter() {
                        crate::connection::write_resp_bulk(out, k);
                        crate::connection::write_resp_bulk(out, v);
                    }
                } else {
                    let count = map.iter().filter(|(k, _)| !hidden.hides(k)).count();
                    crate::connection::write_resp_map_len(out, count);
                    for (k, v) in map.iter() {
                        if !hidden.hides(k) {
                            crate::connection::write_resp_bulk(out, k);
                            crate::connection::write_resp_bulk(out, v);
                        }
                    }
                }
                Ok(())
            }
            _ => Err(errors::WRONGTYPE),
        }
    }

    pub fn hkeys(&mut self, key: &[u8]) -> Result<Vec<Bytes>, &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(pairs
                        .iter()
                        .filter(|(k, _)| !hidden.hides(k))
                        .map(|(k, _)| Bytes::copy_from_slice(k))
                        .collect()),
                    RudisValue::Hash(map) => Ok(map
                        .keys()
                        .filter(|k| !hidden.hides(k))
                        .map(Bytes::copy_from_slice)
                        .collect()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    pub fn hvals(&mut self, key: &[u8]) -> Result<Vec<Bytes>, &'static str> {
        let mut hidden = HiddenFields::default();
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            hidden = self.replica_hidden_fields(key);
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(pairs
                        .iter()
                        .filter(|(k, _)| !hidden.hides(k))
                        .map(|(_, v)| Bytes::copy_from_slice(v))
                        .collect()),
                    RudisValue::Hash(map) => Ok(map
                        .iter()
                        .filter(|(k, _)| !hidden.hides(k))
                        .map(|(_, v)| Bytes::copy_from_slice(v))
                        .collect()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    pub fn hstrlen(&mut self, key: &[u8], field: &[u8]) -> Result<usize, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
            if self.replica_hidden_fields(key).hides(field) {
                return Ok(0);
            }
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(pairs) => Ok(pairs.get(field).map_or(0, <[u8]>::len)),
                    RudisValue::Hash(map) => {
                        if let Some(v) = map.get(field) {
                            Ok(v.len())
                        } else {
                            Ok(0)
                        }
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

    pub fn hgetdel(
        &mut self,
        key: &[u8],
        fields: &[Bytes],
    ) -> Result<(Vec<Option<Bytes>>, Vec<Bytes>), &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(key);
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok((vec![None; fields.len()], Vec::new()));
            }
            let (results, deleted_fields, is_empty) =
                if let Some(entry) = self.get_slot_mut_warm(idx) {
                    let mut results = Vec::with_capacity(fields.len());
                    let mut deleted_fields = Vec::new();
                    match &mut entry.val {
                        RudisValue::SmallHash(pairs) => {
                            for f in fields {
                                if let Some(v) = pairs.take(f) {
                                    results.push(Some(v));
                                    deleted_fields.push(f.clone());
                                } else {
                                    results.push(None);
                                }
                            }
                            (results, deleted_fields, pairs.is_empty())
                        }
                        RudisValue::Hash(map) => {
                            for f in fields {
                                if let Some(v) = map.take(f) {
                                    results.push(Some(v));
                                    deleted_fields.push(f.clone());
                                } else {
                                    results.push(None);
                                }
                            }
                            (results, deleted_fields, map.is_empty())
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                } else {
                    (vec![None; fields.len()], Vec::new(), false)
                };

            if is_empty {
                self.hash_field_expires.remove(key);
                if let Some(entry) = self.table.remove(idx) {
                    self.recycle_value(entry.val);
                }
            } else if !deleted_fields.is_empty()
                && let Some(fmap) = self.hash_field_expires.get_mut(key)
            {
                for f in &deleted_fields {
                    fmap.remove(f.as_ref());
                }
                if fmap.is_empty() {
                    self.hash_field_expires.remove(key);
                }
            }
            Ok((results, deleted_fields))
        } else {
            Ok((vec![None; fields.len()], Vec::new()))
        }
    }

    pub fn hincrby(&mut self, key: Bytes, field: Bytes, delta: i64) -> Result<i64, &'static str> {
        // A field past its deadline is gone: it neither blocks HSETNX nor
        // lends HINCRBY its old value (reads already skip it).
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(&key);
        }
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        let h = hash_key(&key);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.get_slot_mut_warm(idx)
        {
            match &mut entry.val {
                RudisValue::SmallHash(pairs) => {
                    let curr = if let Some(v) = pairs.get(&field) {
                        let s = std::str::from_utf8(v)
                            .map_err(|_| "ERR hash value is not an integer")?;
                        s.parse::<i64>()
                            .map_err(|_| "ERR hash value is not an integer")?
                    } else {
                        0
                    };
                    let new_val = curr
                        .checked_add(delta)
                        .ok_or("ERR increment or decrement would overflow")?;
                    let new_bytes = Bytes::from(new_val.to_string());
                    let added = pairs.set(&field, &new_bytes);
                    if added
                        && (pairs.len() > max_entries
                            || field.len() > max_value
                            || new_bytes.len() > max_value)
                    {
                        entry.val = RudisValue::Hash(Box::new(pairs.to_map()));
                    }
                    return Ok(new_val);
                }
                RudisValue::Hash(map) => {
                    let curr = if let Some(v) = map.get(&field) {
                        let s = std::str::from_utf8(v)
                            .map_err(|_| "ERR hash value is not an integer")?;
                        s.parse::<i64>()
                            .map_err(|_| "ERR hash value is not an integer")?
                    } else {
                        0
                    };
                    let new_val = curr
                        .checked_add(delta)
                        .ok_or("ERR increment or decrement would overflow")?;
                    let new_bytes = Bytes::from(new_val.to_string());
                    map.insert(&field, &new_bytes);
                    return Ok(new_val);
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }
        let val_bytes = Bytes::from(delta.to_string());
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::SmallHash(crate::smallhash::SmallHash::from_pairs([(
                field.as_ref(),
                val_bytes.as_ref(),
            )])),
            Expiry::from(None),
        );
        self.table.insert(entry);
        Ok(delta)
    }

    pub fn hincrbyfloat(
        &mut self,
        key: Bytes,
        field: Bytes,
        delta: f64,
    ) -> Result<f64, &'static str> {
        if !self.hash_field_expires.is_empty() {
            self.purge_expired_hash_fields(&key);
        }
        let max_entries = crate::connection::HASH_MAX_ENTRIES.load(atomic::Ordering::Relaxed);
        let max_value = crate::connection::HASH_MAX_VALUE.load(atomic::Ordering::Relaxed);
        let h = hash_key(&key);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.get_slot_mut_warm(idx)
        {
            match &mut entry.val {
                RudisValue::SmallHash(pairs) => {
                    let curr = if let Some(v) = pairs.get(&field) {
                        let s = std::str::from_utf8(v)
                            .map_err(|_| "ERR hash value is not a valid float")?;
                        s.parse::<f64>()
                            .map_err(|_| "ERR hash value is not a valid float")?
                    } else {
                        0.0
                    };
                    let new_val = curr + delta;
                    if new_val.is_nan() || new_val.is_infinite() {
                        return Err("ERR increment would produce NaN or Infinity");
                    }
                    let new_bytes = Bytes::from(new_val.to_string());
                    let added = pairs.set(&field, &new_bytes);
                    if added
                        && (pairs.len() > max_entries
                            || field.len() > max_value
                            || new_bytes.len() > max_value)
                    {
                        entry.val = RudisValue::Hash(Box::new(pairs.to_map()));
                    }
                    return Ok(new_val);
                }
                RudisValue::Hash(map) => {
                    let curr = if let Some(v) = map.get(&field) {
                        let s = std::str::from_utf8(v)
                            .map_err(|_| "ERR hash value is not a valid float")?;
                        s.parse::<f64>()
                            .map_err(|_| "ERR hash value is not a valid float")?
                    } else {
                        0.0
                    };
                    let new_val = curr + delta;
                    if new_val.is_nan() || new_val.is_infinite() {
                        return Err("ERR increment would produce NaN or Infinity");
                    }
                    let new_bytes = Bytes::from(new_val.to_string());
                    map.insert(&field, &new_bytes);
                    return Ok(new_val);
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }
        if delta.is_nan() || delta.is_infinite() {
            return Err("ERR increment would produce NaN or Infinity");
        }
        let val_bytes = Bytes::from(delta.to_string());
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::SmallHash(crate::smallhash::SmallHash::from_pairs([(
                field.as_ref(),
                val_bytes.as_ref(),
            )])),
            Expiry::from(None),
        );
        self.table.insert(entry);
        Ok(delta)
    }

    pub fn hrandfield(
        &mut self,
        key: &[u8],
        count: Option<i64>,
        with_values: bool,
    ) -> Result<Vec<Bytes>, &'static str> {
        let hidden = self.expired_fields_view(key);
        let h = hash_key(key);
        let mut pairs: Vec<(Bytes, Bytes)> = if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(p) => p.to_vec(),
                    RudisValue::Hash(m) => m
                        .iter()
                        .map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)))
                        .collect(),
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
        pairs.retain(|(f, _)| !hidden.hides(f));

        if pairs.is_empty() {
            return Ok(Vec::new());
        }

        let total = pairs.len();
        match count {
            None => {
                let idx = self.next_rand() % total;
                Ok(vec![pairs[idx].0.clone()])
            }
            Some(c) if c >= 0 => {
                let k = (c as usize).min(total);
                let mut indices: Vec<usize> = (0..total).collect();
                for i in 0..k {
                    let r = i + (self.next_rand() % (total - i));
                    indices.swap(i, r);
                }
                let mut res = Vec::with_capacity(k * if with_values { 2 } else { 1 });
                for &idx in &indices[..k] {
                    res.push(pairs[idx].0.clone());
                    if with_values {
                        res.push(pairs[idx].1.clone());
                    }
                }
                Ok(res)
            }
            Some(c) => {
                let k = (-c) as usize;
                let mut res = Vec::with_capacity(k * if with_values { 2 } else { 1 });
                for _ in 0..k {
                    let idx = self.next_rand() % total;
                    res.push(pairs[idx].0.clone());
                    if with_values {
                        res.push(pairs[idx].1.clone());
                    }
                }
                Ok(res)
            }
        }
    }

    pub fn hscan(
        &mut self,
        key: &[u8],
        cursor: usize,
        pattern: Option<&[u8]>,
        count: usize,
        no_values: bool,
    ) -> Result<(usize, Vec<Bytes>), &'static str> {
        let hidden = self.expired_fields_view(key);
        let h = hash_key(key);
        let pairs: Vec<(Bytes, Bytes)> = if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok((0, Vec::new()));
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::SmallHash(p) => p.to_vec(),
                    RudisValue::Hash(m) => m
                        .iter()
                        .map(|(k, v)| (Bytes::copy_from_slice(k), Bytes::copy_from_slice(v)))
                        .collect(),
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

        if cursor >= pairs.len() || pairs.is_empty() {
            return Ok((0, Vec::new()));
        }

        let mut res = Vec::new();
        let mut idx = cursor;
        let limit = if no_values {
            count
        } else {
            count.saturating_mul(2)
        };
        while idx < pairs.len() && res.len() < limit {
            let (f, v) = &pairs[idx];
            // Skipped, not removed: cursors index `pairs`, so dropping a
            // field would shift later ones past a client's cursor.
            let matches = !hidden.hides(f)
                && match pattern {
                    Some(pat) => crate::pubsub::glob_match(pat, f),
                    None => true,
                };
            if matches {
                res.push(f.clone());
                if !no_values {
                    res.push(v.clone());
                }
            }
            idx += 1;
        }
        let next_cursor = if idx >= pairs.len() { 0 } else { idx };
        Ok((next_cursor, res))
    }
}
