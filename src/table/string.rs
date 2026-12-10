//! `RudisTable` operations on string values.

use super::*;

impl RudisTable {
    #[inline(always)]
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        let h = hash_key(key);
        self.get_with_hash(key, h)
    }

    #[inline(always)]
    pub fn get_with_hash(&mut self, key: &[u8], h: u64) -> Result<Option<Bytes>, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
            {
                if !crate::connection::access_expired_allowed() && crate::clock::now() >= expire_at
                {
                    self.expire_slot(idx);
                    crate::server_stats::note_key_lookup(false);
                    return Ok(None);
                }
                // Never shadow-cache a key with a TTL (avoids serving past lazy expiry).
                crate::hot_cache::invalidate_hash(h);
            }
            crate::server_stats::note_key_lookup(true);
            let entry = if entry.val.string_needs_share() {
                if let Some(e) = self.table.get_slot_mut_no_touch(idx) {
                    e.val.share_string();
                }
                match self.table.get_slot(idx) {
                    Some(e) => e,
                    None => return Ok(None),
                }
            } else {
                entry
            };
            let val_ref = match &entry.val {
                RudisValue::Cooled(cv) => &cv.val,
                other => other,
            };
            let res = match val_ref {
                RudisValue::String(b) => Ok(Some(b.to_bytes())),
                RudisValue::Int(n) => Ok(Some(Self::format_i64(*n))),
                RudisValue::HyperLogLog(regs) => Ok(Some(Bytes::copy_from_slice(&regs[..]))),
                _ => Err(errors::WRONGTYPE),
            };
            if !crate::connection::CLIENT_NO_TOUCH.get() {
                self.table.touch_slot(idx);
            }
            res
        } else {
            crate::server_stats::note_key_lookup(false);
            Ok(None)
        }
    }

    #[inline(always)]
    pub fn get_compact(
        &mut self,
        key: &[u8],
    ) -> Result<Option<crate::shard::CompactResp>, &'static str> {
        let h = hash_key(key);
        self.get_compact_with_hash(key, h)
    }

    #[inline(always)]
    pub fn get_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
    ) -> Result<Option<crate::shard::CompactResp>, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
            {
                if !crate::connection::access_expired_allowed() && crate::clock::now() >= expire_at
                {
                    self.expire_slot(idx);
                    crate::server_stats::note_key_lookup(false);
                    return Ok(None);
                }
                // Never shadow-cache a key with a TTL (avoids serving past lazy expiry).
                crate::hot_cache::invalidate_hash(h);
            }
            crate::server_stats::note_key_lookup(true);
            let entry = if entry.val.string_needs_share() {
                if let Some(e) = self.table.get_slot_mut_no_touch(idx) {
                    e.val.share_string();
                }
                match self.table.get_slot(idx) {
                    Some(e) => e,
                    None => return Ok(None),
                }
            } else {
                entry
            };
            let val_ref = match &entry.val {
                RudisValue::Cooled(cv) => &cv.val,
                other => other,
            };
            let res = match val_ref {
                RudisValue::String(b) => Ok(Some(crate::shard::CompactResp::from_compact_str(b))),
                RudisValue::Int(n) => {
                    let formatted = Self::format_i64(*n);
                    Ok(Some(crate::shard::CompactResp::from_bulk(&formatted)))
                }
                RudisValue::HyperLogLog(regs) => Ok(Some(crate::shard::CompactResp::from_bulk(
                    &Bytes::copy_from_slice(&regs[..]),
                ))),
                // Spilled to the tier: "not in RAM", so the caller queues a
                // cold read (see `RudisTable::is_tiered`). Only the types GET
                // reads (strings and ints, HyperLogLogs) are; any other is a
                // wrong type, as in RAM.
                RudisValue::Tiered(ptr) if matches!(ptr.value_type, 0 | 5) => Ok(None),
                _ => Err(errors::WRONGTYPE),
            };
            if !crate::connection::CLIENT_NO_TOUCH.get() {
                self.table.touch_slot(idx);
            }
            res
        } else {
            crate::server_stats::note_key_lookup(false);
            Ok(None)
        }
    }

    #[inline(always)]
    pub fn write_get_resp(&mut self, key: &[u8], out: &mut Vec<u8>) -> Result<bool, &'static str> {
        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::server_stats::note_key_lookup(false);
                crate::connection::write_resp_null(out);
                return Ok(true);
            }
            crate::server_stats::note_key_lookup(true);
            let val_ref = match &entry.val {
                RudisValue::Cooled(cv) => &cv.val,
                other => other,
            };
            let res = match val_ref {
                RudisValue::String(b) => {
                    b.write_resp_bulk(out);
                    Ok(true)
                }
                RudisValue::Int(n) => {
                    let formatted = Self::format_i64(*n);
                    crate::connection::write_resp_bulk(out, &formatted);
                    Ok(true)
                }
                RudisValue::HyperLogLog(regs) => {
                    crate::connection::write_resp_bulk(out, &regs[..]);
                    Ok(true)
                }
                _ => Err(errors::WRONGTYPE),
            };
            if !crate::connection::CLIENT_NO_TOUCH.get() {
                self.table.touch_slot(idx);
            }
            res
        } else {
            crate::server_stats::note_key_lookup(false);
            Ok(false)
        }
    }

    #[inline(always)]
    pub fn set(&mut self, key: Bytes, value: Bytes, expire_in: Option<Duration>) {
        let h = hash_key(&key);
        self.set_extended_with_hash(key, h, value, expire_in, false);
    }

    #[inline(always)]
    pub fn set_with_hash(
        &mut self,
        key: Bytes,
        h: u64,
        value: Bytes,
        expire_in: Option<Duration>,
    ) -> Option<(TieredPointer, bool)> {
        self.set_extended_with_hash(key, h, value, expire_in, false)
    }

    #[inline(always)]
    pub fn incr_by_slice_fast(&mut self, key: &Bytes, delta: i64) -> Result<i64, &'static str> {
        let h = hash_key(key);
        self.incr_by_slice_internal(key.as_ref(), h, Some(key), delta)
    }

    #[inline(always)]
    pub fn incr_by_slice_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        delta: i64,
    ) -> Result<i64, &'static str> {
        self.incr_by_slice_internal(key.as_ref(), h, Some(key), delta)
    }

    pub fn incr_by_slice(&mut self, key: &[u8], delta: i64) -> Result<i64, &'static str> {
        let h = hash_key(key);
        self.incr_by_slice_internal(key, h, None, delta)
    }

    #[inline(always)]
    pub(super) fn incr_by_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        delta: i64,
    ) -> Result<i64, &'static str> {
        crate::hot_cache::invalidate_hash(h);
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
                    RudisValue::Int(n) => {
                        let nv = n
                            .checked_add(delta)
                            .ok_or("increment or decrement would overflow")?;
                        *n = nv;
                        return Ok(nv);
                    }
                    RudisValue::String(b) => {
                        let current =
                            Self::parse_i64_bytes(&b.view()).ok_or(errors::NOT_INTEGER)?;
                        let nv = current
                            .checked_add(delta)
                            .ok_or("increment or decrement would overflow")?;
                        entry.val = RudisValue::Int(nv);
                        return Ok(nv);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let (_, candidate_idx) = self.table.find_or_prepare_insert(key, h);
        let new_val = delta;
        let entry = RudisEntry::new(
            CompactKey::new(key),
            RudisValue::Int(new_val),
            Expiry::from(None),
        );
        self.table.insert_prepared(entry, h, candidate_idx);
        self.data_bytes += heap_len(key.len()) + ENTRY_OVERHEAD;
        Ok(new_val)
    }

    #[inline]
    pub fn incr_by(&mut self, key: Bytes, delta: i64) -> Result<i64, String> {
        self.incr_by_slice_fast(&key, delta)
            .map_err(|e| e.to_string())
    }

    pub fn setnx(&mut self, key: Bytes, value: Bytes) -> bool {
        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h)
            && !self.check_expired_slot(idx)
        {
            return false;
        }
        self.set(key, value, None);
        true
    }

    pub fn getset(&mut self, key: Bytes, value: Bytes) -> Result<Option<Bytes>, &'static str> {
        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h) {
            if self.check_expired_slot(idx) {
                self.set(key, value, None);
                return Ok(None);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::String(old) => {
                        crate::hot_cache::invalidate_hash(h);
                        let prev = old.to_bytes();
                        let old_val = old.heap_bytes();
                        *old = value.into();
                        let new_val = old.heap_bytes();
                        let old_key = entry.key.heap_bytes();
                        let had_exp = entry.take_expire_at().is_some();
                        let new_key = entry.key.heap_bytes();
                        if had_exp {
                            self.num_expires = self.num_expires.saturating_sub(1);
                        }
                        self.data_bytes =
                            self.data_bytes.saturating_sub(old_val + old_key) + new_val + new_key;
                        Ok(Some(prev))
                    }
                    RudisValue::Int(n) => {
                        crate::hot_cache::invalidate_hash(h);
                        let prev = Self::format_i64(*n);
                        if let Some(int_val) = Self::parse_i64_bytes(&value) {
                            entry.val = RudisValue::Int(int_val);
                        } else {
                            entry.val = RudisValue::String(value.into());
                        }
                        let new_val = entry.val.mem_bytes();
                        let old_key = entry.key.heap_bytes();
                        let had_exp = entry.take_expire_at().is_some();
                        let new_key = entry.key.heap_bytes();
                        if had_exp {
                            self.num_expires = self.num_expires.saturating_sub(1);
                        }
                        self.data_bytes =
                            self.data_bytes.saturating_sub(old_key) + new_val + new_key;
                        Ok(Some(prev))
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(None)
            }
        } else {
            self.set(key, value, None);
            Ok(None)
        }
    }

    pub fn getdel(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(None);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                let val = match &entry.val {
                    RudisValue::String(s) => s.to_bytes(),
                    RudisValue::Int(n) => Self::format_i64(*n),
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                };
                self.del_with_hash(key, h);
                Ok(Some(val))
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }

    pub fn append(&mut self, key: Bytes, val_to_append: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(&key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(&key, h) {
            if self.check_expired_slot(idx) {
                let new_val = Bytes::copy_from_slice(val_to_append);
                let len = new_val.len();
                self.set(key, new_val, None);
                return Ok(len);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::String(s) => {
                        let mut combined = Vec::with_capacity(s.len() + val_to_append.len());
                        combined.extend_from_slice(&s.view());
                        combined.extend_from_slice(val_to_append);
                        let len = combined.len();
                        *s = CompactStr::from(combined);
                        Ok(len)
                    }
                    RudisValue::Int(n) => {
                        let s = Self::format_i64(*n);
                        let mut combined = Vec::with_capacity(s.len() + val_to_append.len());
                        combined.extend_from_slice(&s);
                        combined.extend_from_slice(val_to_append);
                        let len = combined.len();
                        entry.val = RudisValue::String(CompactStr::from(combined));
                        Ok(len)
                    }
                    RudisValue::HyperLogLog(regs) => {
                        let mut combined = crate::hll::hll_create_from_regs(regs, None);
                        combined.extend_from_slice(val_to_append);
                        let len = combined.len();
                        entry.val = RudisValue::String(CompactStr::from(combined));
                        Ok(len)
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                let new_val = Bytes::copy_from_slice(val_to_append);
                let len = new_val.len();
                self.set(key, new_val, None);
                Ok(len)
            }
        } else {
            let new_val = Bytes::copy_from_slice(val_to_append);
            let len = new_val.len();
            self.set(key, new_val, None);
            Ok(len)
        }
    }

    pub fn strlen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::String(s) => Ok(s.len()),
                    RudisValue::Int(n) => Ok(Self::format_i64(*n).len()),
                    RudisValue::HyperLogLog(regs) => {
                        let hll_bytes = crate::hll::hll_create_from_regs(regs, None);
                        Ok(hll_bytes.len())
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

    pub fn getrange(&mut self, key: &[u8], start: i64, end: i64) -> Result<Bytes, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Bytes::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                let sv;
                let slice = match &entry.val {
                    RudisValue::String(s) => {
                        sv = s.view();
                        &*sv
                    }
                    RudisValue::Int(n) => {
                        let formatted = Self::format_i64(*n);
                        return Self::slice_range(&formatted, start, end);
                    }
                    RudisValue::HyperLogLog(regs) => {
                        let hll_bytes = crate::hll::hll_create_from_regs(regs, None);
                        return Self::slice_range(&hll_bytes, start, end);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                };
                return Self::slice_range(slice, start, end);
            }
        }
        Ok(Bytes::new())
    }

    pub fn setrange(
        &mut self,
        key: Bytes,
        offset: usize,
        value: &[u8],
    ) -> Result<usize, &'static str> {
        const TOO_BIG: &str = "ERR string exceeds maximum allowed size (512MB)";
        let too_big = offset.saturating_add(value.len()) > 536870912;
        let h = hash_key(&key);
        crate::hot_cache::invalidate_hash(h);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.get_slot_mut_warm(idx)
        {
            let mut bytes: Vec<u8> = match &entry.val {
                RudisValue::String(s) => s.to_vec(),
                RudisValue::Int(n) => Self::format_i64(*n).to_vec(),
                RudisValue::HyperLogLog(regs) => crate::hll::hll_create_from_regs(regs, None),
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            };
            // As Redis: an empty value changes nothing, whatever the offset.
            if value.is_empty() {
                return Ok(bytes.len());
            }
            if too_big {
                return Err(TOO_BIG);
            }
            if offset > bytes.len() {
                bytes.resize(offset, 0);
            }
            if offset + value.len() > bytes.len() {
                bytes.resize(offset + value.len(), 0);
            }
            bytes[offset..offset + value.len()].copy_from_slice(value);
            let len = bytes.len();
            entry.val = RudisValue::String(CompactStr::from(bytes));
            return Ok(len);
        }
        if value.is_empty() {
            return Ok(0);
        }
        if too_big {
            return Err(TOO_BIG);
        }
        let mut bytes = vec![0u8; offset];
        bytes.extend_from_slice(value);
        let len = bytes.len();
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::String(CompactStr::from(bytes)),
            Expiry::from(None),
        );
        self.table.insert(entry);
        Ok(len)
    }

    pub fn incrbyfloat(&mut self, key: Bytes, delta: f64) -> Result<f64, &'static str> {
        let h = hash_key(&key);
        crate::hot_cache::invalidate_hash(h);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.get_slot_mut_warm(idx)
        {
            let curr: f64 = match &entry.val {
                RudisValue::String(s) => {
                    let sv = s.view();
                    let str_val =
                        std::str::from_utf8(&sv).map_err(|_| "ERR value is not a valid float")?;
                    str_val
                        .parse::<f64>()
                        .map_err(|_| "ERR value is not a valid float")?
                }
                RudisValue::Int(n) => *n as f64,
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            };
            let new_val = curr + delta;
            if new_val.is_nan() || new_val.is_infinite() {
                return Err("ERR increment would produce NaN or Infinity");
            }
            entry.val = RudisValue::String(CompactStr::from(new_val.to_string()));
            return Ok(new_val);
        }
        if delta.is_nan() || delta.is_infinite() {
            return Err("ERR increment would produce NaN or Infinity");
        }
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::String(CompactStr::from(delta.to_string())),
            Expiry::from(None),
        );
        self.table.insert(entry);
        Ok(delta)
    }

    pub fn increx(
        &mut self,
        key: Bytes,
        increment: crate::resp::IncrexIncrement,
        lbound: Option<crate::resp::IncrexBound>,
        ubound: Option<crate::resp::IncrexBound>,
        saturate: bool,
        expire: Option<crate::resp::IncrexExpire>,
        enx: bool,
    ) -> Result<IncrexOutput, &'static str> {
        let now_ms = crate::clock::system_now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let now_instant = crate::clock::now();

        let h = hash_key(&key);
        crate::hot_cache::invalidate_hash(h);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);

        let (key_exists, prior_expire_at, existing_slot) = if let Some(idx) = existing {
            if self.check_expired_slot(idx) {
                (false, None, None)
            } else if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &entry.val {
                    RudisValue::String(_) | RudisValue::Int(_) | RudisValue::HyperLogLog(_) => {
                        (true, entry.expire_at(), Some(idx))
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (false, None, None)
            }
        } else {
            (false, None, None)
        };

        match increment {
            crate::resp::IncrexIncrement::Int(delta) => {
                let prior_val: i64 = if key_exists {
                    let entry = self.table.get_slot(existing_slot.unwrap()).unwrap();
                    match &entry.val {
                        RudisValue::Int(n) => *n,
                        RudisValue::String(s) => {
                            let sv = s.view();
                            let str_val = std::str::from_utf8(&sv)
                                .map_err(|_| "ERR value is not an integer or out of range")?;
                            str_val
                                .parse::<i64>()
                                .map_err(|_| "ERR value is not an integer or out of range")?
                        }
                        _ => unreachable!(),
                    }
                } else {
                    0i64
                };

                let lb_opt = lbound.map(|b| match b {
                    crate::resp::IncrexBound::Int(n) => n,
                    _ => unreachable!(),
                });
                let ub_opt = ubound.map(|b| match b {
                    crate::resp::IncrexBound::Int(n) => n,
                    _ => unreachable!(),
                });

                let (val, applied_delta) = if saturate {
                    let unbounded = match prior_val.checked_add(delta) {
                        Some(v) => v,
                        None => {
                            if delta > 0 {
                                i64::MAX
                            } else {
                                i64::MIN
                            }
                        }
                    };
                    let mut saturated_val = unbounded;
                    if delta >= 0 {
                        if let Some(ub) = ub_opt {
                            saturated_val = saturated_val.min(ub);
                        }
                        if let Some(lb) = lb_opt {
                            saturated_val = saturated_val.max(lb);
                        }
                    } else {
                        if let Some(lb) = lb_opt {
                            saturated_val = saturated_val.max(lb);
                        }
                        if let Some(ub) = ub_opt {
                            saturated_val = saturated_val.min(ub);
                        }
                    }
                    let ad = saturated_val
                        .checked_sub(prior_val)
                        .ok_or("ERR applied increment would overflow")?;
                    (saturated_val, ad)
                } else {
                    let unbounded = prior_val.checked_add(delta);
                    let is_rejected = match unbounded {
                        None => true,
                        Some(v) => {
                            if let Some(ub) = ub_opt
                                && v > ub
                            {
                                true
                            } else if let Some(lb) = lb_opt
                                && v < lb
                            {
                                true
                            } else {
                                false
                            }
                        }
                    };
                    if is_rejected {
                        let current = if key_exists { prior_val } else { 0 };
                        return Ok(IncrexOutput {
                            is_float: false,
                            val_int: current,
                            delta_int: 0,
                            val_float: 0.0,
                            delta_float: 0.0,
                            rep_cmd: None,
                            events: smallvec::SmallVec::new(),
                        });
                    }
                    (unbounded.unwrap(), delta)
                };

                // Expiration logic
                let ttl_action;
                let mut new_expire_at = prior_expire_at;
                let mut expire_event = None;
                let mut is_past_expired = false;

                match expire {
                    Some(crate::resp::IncrexExpire::Persist) => {
                        if prior_expire_at.is_some() {
                            expire_event = Some("persist");
                        }
                        ttl_action = IncrexTtlAction::Persist;
                        new_expire_at = None;
                    }
                    Some(crate::resp::IncrexExpire::Ex(secs)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            let exp = now_ms.saturating_add(secs.saturating_mul(1000));
                            new_expire_at = Some(now_instant + Duration::from_secs(secs));
                            ttl_action = IncrexTtlAction::SetPxat(exp);
                            expire_event = Some("expire");
                        }
                    }
                    Some(crate::resp::IncrexExpire::Px(ms)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            let exp = now_ms.saturating_add(ms);
                            new_expire_at = Some(now_instant + Duration::from_millis(ms));
                            ttl_action = IncrexTtlAction::SetPxat(exp);
                            expire_event = Some("expire");
                        }
                    }
                    Some(crate::resp::IncrexExpire::Exat(secs)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            let exp = secs.saturating_mul(1000);
                            if exp <= now_ms {
                                is_past_expired = true;
                            } else {
                                new_expire_at =
                                    Some(now_instant + Duration::from_millis(exp - now_ms));
                            }
                            ttl_action = IncrexTtlAction::SetPxat(exp);
                            expire_event = Some("expire");
                        }
                    }
                    Some(crate::resp::IncrexExpire::Pxat(ms)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            if ms <= now_ms {
                                is_past_expired = true;
                            } else {
                                new_expire_at =
                                    Some(now_instant + Duration::from_millis(ms - now_ms));
                            }
                            ttl_action = IncrexTtlAction::SetPxat(ms);
                            expire_event = Some("expire");
                        }
                    }
                    None => {
                        ttl_action = IncrexTtlAction::KeepTtl;
                    }
                }

                if is_past_expired {
                    if key_exists {
                        let h = hash_key(&key);
                        self.del_with_hash(&key, h);
                    }
                    let rep_cmd = if is_lazyfree_lazy_expire() {
                        Command::Unlink(smallvec::smallvec![key.clone()])
                    } else {
                        Command::Del(smallvec::smallvec![key.clone()])
                    };
                    let mut events = smallvec::SmallVec::new();
                    events.push("del");
                    return Ok(IncrexOutput {
                        is_float: false,
                        val_int: val,
                        delta_int: applied_delta,
                        val_float: 0.0,
                        delta_float: 0.0,
                        rep_cmd: Some(rep_cmd),
                        events,
                    });
                }

                if let Some(idx) = existing_slot {
                    let entry = self.table.get_slot_mut(idx).unwrap();
                    let old_bytes = entry.val.mem_bytes() + entry.key.heap_bytes();
                    entry.val = RudisValue::Int(val);
                    entry.set_expire_at(new_expire_at);
                    self.data_bytes = self.data_bytes.saturating_sub(old_bytes)
                        + entry.val.mem_bytes()
                        + entry.key.heap_bytes();
                } else {
                    let entry = RudisEntry::new(
                        CompactKey::new(&key),
                        RudisValue::Int(val),
                        Expiry::from(new_expire_at),
                    );
                    self.data_bytes +=
                        entry.key.heap_bytes() + entry.val.mem_bytes() + ENTRY_OVERHEAD;
                    self.table.insert(entry);
                }
                // Keep `num_expires` in step: it gates lazy and active expiry.
                match (prior_expire_at.is_some(), new_expire_at.is_some()) {
                    (false, true) => self.num_expires += 1,
                    (true, false) => self.num_expires = self.num_expires.saturating_sub(1),
                    _ => {}
                }

                let mut events = smallvec::SmallVec::new();
                events.push("incrby");
                if let Some(ev) = expire_event {
                    events.push(ev);
                }

                let rep_val = Bytes::from(val.to_string());
                let rep_cmd = match ttl_action {
                    IncrexTtlAction::KeepTtl => Command::Set {
                        key,
                        value: rep_val,
                        expire_in: None,
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: true,
                        past_expired: false,
                    },
                    IncrexTtlAction::Persist => Command::Set {
                        key,
                        value: rep_val,
                        expire_in: None,
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: false,
                        past_expired: false,
                    },
                    IncrexTtlAction::SetPxat(ms) => Command::Set {
                        key,
                        value: rep_val,
                        expire_in: Some(std::time::Duration::from_millis(ms)),
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: false,
                        past_expired: false,
                    },
                };

                Ok(IncrexOutput {
                    is_float: false,
                    val_int: val,
                    delta_int: applied_delta,
                    val_float: 0.0,
                    delta_float: 0.0,
                    rep_cmd: Some(rep_cmd),
                    events,
                })
            }
            crate::resp::IncrexIncrement::Float(delta) => {
                let prior_val: f64 = if key_exists {
                    let entry = self.table.get_slot(existing_slot.unwrap()).unwrap();
                    match &entry.val {
                        RudisValue::Int(n) => *n as f64,
                        RudisValue::String(s) => {
                            let sv = s.view();
                            let str_val = std::str::from_utf8(&sv)
                                .map_err(|_| "ERR value is not a valid float")?;
                            if str_val.eq_ignore_ascii_case("inf")
                                || str_val.eq_ignore_ascii_case("+inf")
                                || str_val.eq_ignore_ascii_case("-inf")
                            {
                                return Err("ERR value cannot be Infinity");
                            }
                            str_val
                                .parse::<f64>()
                                .map_err(|_| "ERR value is not a valid float")?
                        }
                        _ => unreachable!(),
                    }
                } else {
                    0.0f64
                };

                let lb_opt = lbound.map(|b| match b {
                    crate::resp::IncrexBound::Float(f) => f,
                    _ => unreachable!(),
                });
                let ub_opt = ubound.map(|b| match b {
                    crate::resp::IncrexBound::Float(f) => f,
                    _ => unreachable!(),
                });

                let (val, applied_delta) = if saturate {
                    let unbounded = prior_val + delta;
                    if unbounded.is_nan() || unbounded.is_infinite() {
                        return Err("ERR increment would produce NaN or Infinity");
                    }
                    let mut saturated_val = unbounded;
                    if delta >= 0.0 {
                        if let Some(ub) = ub_opt {
                            saturated_val = saturated_val.min(ub);
                        }
                        if let Some(lb) = lb_opt {
                            saturated_val = saturated_val.max(lb);
                        }
                    } else {
                        if let Some(lb) = lb_opt {
                            saturated_val = saturated_val.max(lb);
                        }
                        if let Some(ub) = ub_opt {
                            saturated_val = saturated_val.min(ub);
                        }
                    }
                    let ad = saturated_val - prior_val;
                    (saturated_val, ad)
                } else {
                    let unbounded = prior_val + delta;
                    if unbounded.is_nan() || unbounded.is_infinite() {
                        return Err("ERR increment would produce NaN or Infinity");
                    }
                    let is_rejected = if let Some(ub) = ub_opt
                        && unbounded > ub
                    {
                        true
                    } else if let Some(lb) = lb_opt
                        && unbounded < lb
                    {
                        true
                    } else {
                        false
                    };
                    if is_rejected {
                        let current = if key_exists { prior_val } else { 0.0 };
                        return Ok(IncrexOutput {
                            is_float: true,
                            val_int: 0,
                            delta_int: 0,
                            val_float: current,
                            delta_float: 0.0,
                            rep_cmd: None,
                            events: smallvec::SmallVec::new(),
                        });
                    }
                    (unbounded, delta)
                };

                // Expiration logic
                let ttl_action;
                let mut new_expire_at = prior_expire_at;
                let mut expire_event = None;
                let mut is_past_expired = false;

                match expire {
                    Some(crate::resp::IncrexExpire::Persist) => {
                        if prior_expire_at.is_some() {
                            expire_event = Some("persist");
                        }
                        ttl_action = IncrexTtlAction::Persist;
                        new_expire_at = None;
                    }
                    Some(crate::resp::IncrexExpire::Ex(secs)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            let exp = now_ms.saturating_add(secs.saturating_mul(1000));
                            new_expire_at = Some(now_instant + Duration::from_secs(secs));
                            ttl_action = IncrexTtlAction::SetPxat(exp);
                            expire_event = Some("expire");
                        }
                    }
                    Some(crate::resp::IncrexExpire::Px(ms)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            let exp = now_ms.saturating_add(ms);
                            new_expire_at = Some(now_instant + Duration::from_millis(ms));
                            ttl_action = IncrexTtlAction::SetPxat(exp);
                            expire_event = Some("expire");
                        }
                    }
                    Some(crate::resp::IncrexExpire::Exat(secs)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            let exp = secs.saturating_mul(1000);
                            if exp <= now_ms {
                                is_past_expired = true;
                            } else {
                                new_expire_at =
                                    Some(now_instant + Duration::from_millis(exp - now_ms));
                            }
                            ttl_action = IncrexTtlAction::SetPxat(exp);
                            expire_event = Some("expire");
                        }
                    }
                    Some(crate::resp::IncrexExpire::Pxat(ms)) => {
                        if enx && prior_expire_at.is_some() {
                            ttl_action = IncrexTtlAction::KeepTtl;
                        } else {
                            if ms <= now_ms {
                                is_past_expired = true;
                            } else {
                                new_expire_at =
                                    Some(now_instant + Duration::from_millis(ms - now_ms));
                            }
                            ttl_action = IncrexTtlAction::SetPxat(ms);
                            expire_event = Some("expire");
                        }
                    }
                    None => {
                        ttl_action = IncrexTtlAction::KeepTtl;
                    }
                }

                if is_past_expired {
                    if key_exists {
                        let h = hash_key(&key);
                        self.del_with_hash(&key, h);
                    }
                    let rep_cmd = if is_lazyfree_lazy_expire() {
                        Command::Unlink(smallvec::smallvec![key.clone()])
                    } else {
                        Command::Del(smallvec::smallvec![key.clone()])
                    };
                    let mut events = smallvec::SmallVec::new();
                    events.push("del");
                    return Ok(IncrexOutput {
                        is_float: true,
                        val_int: 0,
                        delta_int: 0,
                        val_float: val,
                        delta_float: applied_delta,
                        rep_cmd: Some(rep_cmd),
                        events,
                    });
                }

                let val_str = val.to_string();
                if let Some(idx) = existing_slot {
                    let entry = self.table.get_slot_mut(idx).unwrap();
                    let old_bytes = entry.val.mem_bytes() + entry.key.heap_bytes();
                    entry.val = RudisValue::String(CompactStr::from(val_str.clone()));
                    entry.set_expire_at(new_expire_at);
                    self.data_bytes = self.data_bytes.saturating_sub(old_bytes)
                        + entry.val.mem_bytes()
                        + entry.key.heap_bytes();
                } else {
                    let entry = RudisEntry::new(
                        CompactKey::new(&key),
                        RudisValue::String(CompactStr::from(val_str.clone())),
                        Expiry::from(new_expire_at),
                    );
                    self.data_bytes +=
                        entry.key.heap_bytes() + entry.val.mem_bytes() + ENTRY_OVERHEAD;
                    self.table.insert(entry);
                }
                // Keep `num_expires` in step: it gates lazy and active expiry.
                match (prior_expire_at.is_some(), new_expire_at.is_some()) {
                    (false, true) => self.num_expires += 1,
                    (true, false) => self.num_expires = self.num_expires.saturating_sub(1),
                    _ => {}
                }

                let mut events = smallvec::SmallVec::new();
                events.push("incrbyfloat");
                if let Some(ev) = expire_event {
                    events.push(ev);
                }

                let rep_val = Bytes::from(val_str);
                let rep_cmd = match ttl_action {
                    IncrexTtlAction::KeepTtl => Command::Set {
                        key,
                        value: rep_val,
                        expire_in: None,
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: true,
                        past_expired: false,
                    },
                    IncrexTtlAction::Persist => Command::Set {
                        key,
                        value: rep_val,
                        expire_in: None,
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: false,
                        past_expired: false,
                    },
                    IncrexTtlAction::SetPxat(ms) => Command::Set {
                        key,
                        value: rep_val,
                        expire_in: Some(std::time::Duration::from_millis(ms)),
                        condition: crate::resp::SetCondition::None,
                        get: false,
                        keepttl: false,
                        past_expired: false,
                    },
                };

                Ok(IncrexOutput {
                    is_float: true,
                    val_int: 0,
                    delta_int: 0,
                    val_float: val,
                    delta_float: applied_delta,
                    rep_cmd: Some(rep_cmd),
                    events,
                })
            }
        }
    }
}
