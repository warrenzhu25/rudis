//! `RudisTable` operations on list values.

use super::*;

impl RudisTable {
    // LIST METHODS
    #[inline(always)]
    pub fn lpush_slice_fast(
        &mut self,
        key: &Bytes,
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.lpush_slice_internal(key.as_ref(), h, Some(key), values)
    }

    #[inline(always)]
    pub fn lpush_slice_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.lpush_slice_internal(key.as_ref(), h, Some(key), values)
    }

    pub fn lpush_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.lpush_slice_internal(key, h, None, values)
    }

    #[inline(always)]
    pub(super) fn lpush_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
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
                    RudisValue::List(deque) => {
                        if values.len() == 1 {
                            deque.push_front(&values[0]);
                            return Ok(deque.len());
                        }
                        deque.reserve_for(values);
                        for v in values {
                            deque.push_front(v);
                        }
                        return Ok(deque.len());
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let (_, insert_idx) = self.table.find_or_prepare_insert(key, h);
        let mut deque = self.arena.acquire_list(values.len());
        deque.reserve_for_front(values);
        if values.len() == 1 {
            deque.push_front(&values[0]);
        } else {
            for v in values {
                deque.push_front(v);
            }
        }
        let len = deque.len();
        let entry = RudisEntry::new(
            CompactKey::new(key),
            RudisValue::List(Box::new(deque)),
            Expiry::from(None),
        );
        self.table.insert_prepared(entry, h, insert_idx);
        Ok(len)
    }

    #[inline]
    pub fn lpush(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.lpush_slice_fast(&key, &values)
    }

    #[inline(always)]
    pub fn rpush_slice_fast(
        &mut self,
        key: &Bytes,
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.rpush_slice_internal(key.as_ref(), h, Some(key), values)
    }

    pub fn rpush_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.rpush_slice_internal(key, h, None, values)
    }

    #[inline(always)]
    pub fn rpush_slice_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.rpush_slice_internal(key.as_ref(), h, Some(key), values)
    }

    #[inline(always)]
    pub(super) fn rpush_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        values: &[Bytes],
    ) -> Result<usize, &'static str> {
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
                    RudisValue::List(deque) => {
                        if values.len() == 1 {
                            deque.push_back(&values[0]);
                            return Ok(deque.len());
                        }
                        deque.reserve_for(values);
                        for v in values {
                            deque.push_back(v);
                        }
                        return Ok(deque.len());
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let (_, insert_idx) = self.table.find_or_prepare_insert(key, h);
        let mut deque = self.arena.acquire_list(values.len());
        deque.reserve_for_back(values);
        if values.len() == 1 {
            deque.push_back(&values[0]);
        } else {
            for v in values {
                deque.push_back(v);
            }
        }
        let len = deque.len();
        let entry = RudisEntry::new(
            CompactKey::new(key),
            RudisValue::List(Box::new(deque)),
            Expiry::from(None),
        );
        self.table.insert_prepared(entry, h, insert_idx);
        Ok(len)
    }

    #[inline]
    pub fn rpush(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.rpush_slice(&key, &values)
    }

    pub fn lpushx_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        deque.reserve_for(values);
                        for v in values {
                            deque.push_front(v);
                        }
                        return Ok(deque.len());
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }
        Ok(0)
    }

    #[inline]
    pub fn lpushx(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.lpushx_slice(&key, &values)
    }

    pub fn rpushx_slice(&mut self, key: &[u8], values: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        deque.reserve_for(values);
                        for v in values {
                            deque.push_back(v);
                        }
                        return Ok(deque.len());
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }
        Ok(0)
    }

    #[inline]
    pub fn rpushx(&mut self, key: Bytes, values: Vec<Bytes>) -> Result<usize, &'static str> {
        self.rpushx_slice(&key, &values)
    }

    #[inline(always)]
    pub fn write_lpop_resp_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry_mut(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                if count.is_some() {
                    crate::connection::write_resp_null_array(out);
                } else {
                    crate::connection::write_resp_null(out);
                }
                return Ok(false);
            }
            if let Some(ptr) = entry.uncool() {
                self.data_bytes = self.data_bytes.saturating_sub(24);
                self.dropped_tier.push((ptr, true));
            }

            let mut has_written = false;
            let is_empty = match &mut entry.val {
                RudisValue::List(deque) => {
                    if count.is_none() && deque.len() == 1 {
                        let val = deque.pop_front().unwrap();
                        crate::connection::write_resp_bulk(out, &val);
                        let entry = self.table.remove_present(idx);
                        if self.num_expires > 0 && entry.expire_at().is_some() {
                            self.num_expires = self.num_expires.saturating_sub(1);
                        }
                        self.recycle_value(entry.val);
                        return Ok(true);
                    }
                    if let Some(cnt) = count {
                        let n = cnt.min(deque.len());
                        crate::connection::write_resp_array_header(out, n);
                        for _ in 0..n {
                            if let Some(val) = deque.pop_front() {
                                has_written = true;
                                crate::connection::write_resp_bulk(out, &val);
                            }
                        }
                    } else if let Some(val) = deque.pop_front() {
                        has_written = true;
                        crate::connection::write_resp_bulk(out, &val);
                    } else {
                        crate::connection::write_resp_null(out);
                    }
                    deque.is_empty()
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            };

            if is_empty {
                let entry = self.table.remove_present(idx);
                if self.num_expires > 0 && entry.expire_at().is_some() {
                    self.num_expires = self.num_expires.saturating_sub(1);
                }
                self.recycle_value(entry.val);
            }
            Ok(has_written)
        } else {
            if count.is_some() {
                crate::connection::write_resp_null_array(out);
            } else {
                crate::connection::write_resp_null(out);
            }
            Ok(false)
        }
    }

    #[inline(always)]
    pub fn write_lpop_resp(
        &mut self,
        key: &[u8],
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        let h = hash_key(key);
        self.write_lpop_resp_with_hash(key, h, count, out)
    }

    #[inline(always)]
    pub fn write_rpop_resp_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry_mut(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                if count.is_some() {
                    crate::connection::write_resp_null_array(out);
                } else {
                    crate::connection::write_resp_null(out);
                }
                return Ok(false);
            }
            if let Some(ptr) = entry.uncool() {
                self.data_bytes = self.data_bytes.saturating_sub(24);
                self.dropped_tier.push((ptr, true));
            }

            let mut has_written = false;
            let is_empty = match &mut entry.val {
                RudisValue::List(deque) => {
                    if count.is_none() && deque.len() == 1 {
                        let val = deque.pop_back().unwrap();
                        crate::connection::write_resp_bulk(out, &val);
                        let entry = self.table.remove_present(idx);
                        if self.num_expires > 0 && entry.expire_at().is_some() {
                            self.num_expires = self.num_expires.saturating_sub(1);
                        }
                        self.recycle_value(entry.val);
                        return Ok(true);
                    }
                    if let Some(cnt) = count {
                        let n = cnt.min(deque.len());
                        crate::connection::write_resp_array_header(out, n);
                        for _ in 0..n {
                            if let Some(val) = deque.pop_back() {
                                has_written = true;
                                crate::connection::write_resp_bulk(out, &val);
                            }
                        }
                    } else if let Some(val) = deque.pop_back() {
                        has_written = true;
                        crate::connection::write_resp_bulk(out, &val);
                    } else {
                        crate::connection::write_resp_null(out);
                    }
                    deque.is_empty()
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            };

            if is_empty {
                let entry = self.table.remove_present(idx);
                if self.num_expires > 0 && entry.expire_at().is_some() {
                    self.num_expires = self.num_expires.saturating_sub(1);
                }
                self.recycle_value(entry.val);
            }
            Ok(has_written)
        } else {
            if count.is_some() {
                crate::connection::write_resp_null_array(out);
            } else {
                crate::connection::write_resp_null(out);
            }
            Ok(false)
        }
    }

    #[inline(always)]
    pub fn write_rpop_resp(
        &mut self,
        key: &[u8],
        count: Option<usize>,
        out: &mut Vec<u8>,
    ) -> Result<bool, &'static str> {
        let h = hash_key(key);
        self.write_rpop_resp_with_hash(key, h, count, out)
    }

    #[inline(always)]
    pub fn lpop_one(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        let h = hash_key(key);
        self.lpop_one_with_hash(key, h)
    }

    #[inline(always)]
    pub fn lpop_one_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
    ) -> Result<Option<Bytes>, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry_mut(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return Ok(None);
            }
            if let Some(ptr) = entry.uncool() {
                self.data_bytes = self.data_bytes.saturating_sub(24);
                self.dropped_tier.push((ptr, true));
            }
            let (popped, is_empty) = match &mut entry.val {
                RudisValue::List(deque) => {
                    if deque.len() == 1 {
                        let val = deque.pop_front();
                        let entry = self.table.remove_present(idx);
                        if self.num_expires > 0 && entry.expire_at().is_some() {
                            self.num_expires = self.num_expires.saturating_sub(1);
                        }
                        self.recycle_value(entry.val);
                        return Ok(val);
                    }
                    let val = deque.pop_front();
                    let empty = deque.is_empty();
                    (val, empty)
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            };

            if is_empty {
                let entry = self.table.remove_present(idx);
                if self.num_expires > 0 && entry.expire_at().is_some() {
                    self.num_expires = self.num_expires.saturating_sub(1);
                }
                self.recycle_value(entry.val);
            }
            Ok(popped)
        } else {
            Ok(None)
        }
    }

    #[inline(always)]
    pub fn rpop_one(&mut self, key: &[u8]) -> Result<Option<Bytes>, &'static str> {
        let h = hash_key(key);
        self.rpop_one_with_hash(key, h)
    }

    #[inline(always)]
    pub fn rpop_one_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
    ) -> Result<Option<Bytes>, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry_mut(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return Ok(None);
            }
            if let Some(ptr) = entry.uncool() {
                self.data_bytes = self.data_bytes.saturating_sub(24);
                self.dropped_tier.push((ptr, true));
            }
            let (popped, is_empty) = match &mut entry.val {
                RudisValue::List(deque) => {
                    if deque.len() == 1 {
                        let val = deque.pop_back();
                        let entry = self.table.remove_present(idx);
                        if self.num_expires > 0 && entry.expire_at().is_some() {
                            self.num_expires = self.num_expires.saturating_sub(1);
                        }
                        self.recycle_value(entry.val);
                        return Ok(val);
                    }
                    let val = deque.pop_back();
                    let empty = deque.is_empty();
                    (val, empty)
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            };

            if is_empty {
                let entry = self.table.remove_present(idx);
                if self.num_expires > 0 && entry.expire_at().is_some() {
                    self.num_expires = self.num_expires.saturating_sub(1);
                }
                self.recycle_value(entry.val);
            }
            Ok(popped)
        } else {
            Ok(None)
        }
    }

    pub fn lpop(&mut self, key: &[u8], count: usize) -> Result<Vec<Bytes>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            let (popped, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        let mut res = Vec::with_capacity(count.min(deque.len()));
                        for _ in 0..count {
                            if let Some(val) = deque.pop_front() {
                                res.push(val);
                            } else {
                                break;
                            }
                        }
                        let empty = deque.is_empty();
                        (res, empty)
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
            Ok(popped)
        } else {
            Ok(Vec::new())
        }
    }

    pub fn rpop(&mut self, key: &[u8], count: usize) -> Result<Vec<Bytes>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            let (popped, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        let mut res = Vec::with_capacity(count.min(deque.len()));
                        for _ in 0..count {
                            if let Some(val) = deque.pop_back() {
                                res.push(val);
                            } else {
                                break;
                            }
                        }
                        let empty = deque.is_empty();
                        (res, empty)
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
            Ok(popped)
        } else {
            Ok(Vec::new())
        }
    }

    pub fn llen(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::List(deque) => Ok(deque.len()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn lindex(&mut self, key: &[u8], index: i64) -> Result<Option<Bytes>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(None);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::List(deque) => {
                        let n = deque.len() as i64;
                        let actual_idx = if index < 0 { n + index } else { index };
                        if actual_idx >= 0 && actual_idx < n {
                            Ok(deque.get_bytes(actual_idx as usize))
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

    pub fn lrange(
        &mut self,
        key: &[u8],
        mut start: i64,
        mut stop: i64,
    ) -> Result<Vec<Bytes>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::List(deque) => {
                        let n = deque.len() as i64;
                        if n == 0 {
                            return Ok(Vec::new());
                        }
                        if start < 0 {
                            start = (n + start).max(0);
                        }
                        if stop < 0 {
                            stop += n;
                        }
                        if start > stop || start >= n {
                            return Ok(Vec::new());
                        }
                        let start_u = start.max(0) as usize;
                        let stop_u = (stop.min(n - 1) as usize).max(start_u);
                        let res: Vec<Bytes> = deque
                            .iter_from(start_u)
                            .take(stop_u - start_u + 1)
                            .map(Bytes::copy_from_slice)
                            .collect();
                        Ok(res)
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

    #[inline(always)]
    pub fn lrange_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        mut start: i64,
        mut stop: i64,
        out: &mut Vec<u8>,
    ) -> Result<crate::shard::CompactResp, &'static str> {
        crate::server_stats::note_key_lookup(self.key_is_live(key));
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
                RudisValue::List(deque) => {
                    let n = deque.len() as i64;
                    if n == 0 {
                        return Ok(crate::shard::CompactResp::EMPTY_ARRAY);
                    }
                    if start < 0 {
                        start = (n + start).max(0);
                    }
                    if stop < 0 {
                        stop += n;
                    }
                    if start > stop || start >= n {
                        return Ok(crate::shard::CompactResp::EMPTY_ARRAY);
                    }
                    let start_u = start.max(0) as usize;
                    let stop_u = (stop.min(n - 1) as usize).max(start_u);
                    let count = stop_u - start_u + 1;
                    if count == 1
                        && let Some(v) = deque.get_bytes(start_u)
                    {
                        return Ok(crate::shard::CompactResp::Array1Bulk(v));
                    }
                    out.clear();
                    out.reserve(16 + count * 28);
                    crate::connection::write_resp_array_header(out, count);
                    for v in deque.iter_from(start_u).take(stop_u - start_u + 1) {
                        crate::connection::write_resp_bulk(out, v);
                    }
                    return Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)));
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }
        Ok(crate::shard::CompactResp::EMPTY_ARRAY)
    }

    pub fn ltrim(&mut self, key: &[u8], mut start: i64, mut stop: i64) -> Result<(), &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(());
            }
            let is_empty = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        let n = deque.len() as i64;
                        if n == 0 {
                            true
                        } else {
                            if start < 0 {
                                start = (n + start).max(0);
                            }
                            if stop < 0 {
                                stop += n;
                            }
                            if start > stop || start >= n {
                                deque.clear();
                                true
                            } else {
                                let start_u = start.max(0) as usize;
                                let stop_u = (stop.min(n - 1) as usize).max(start_u);
                                deque.retain_range(start_u, stop_u);
                                deque.is_empty()
                            }
                        }
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                false
            };
            if is_empty {
                self.table.remove(idx);
            }
        }
        Ok(())
    }

    pub fn lset(&mut self, key: &[u8], index: i64, element: Bytes) -> Result<(), &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Err("ERR no such key");
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        let n = deque.len() as i64;
                        let actual = if index < 0 { n + index } else { index };
                        if actual < 0 || actual >= n {
                            return Err("ERR index out of range");
                        }
                        deque.set(actual as usize, &element);
                        Ok(())
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Err("ERR no such key")
            }
        } else {
            Err("ERR no such key")
        }
    }

    pub fn lrem(&mut self, key: &[u8], count: i64, element: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            let (removed, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        let mut removed = 0;
                        if count >= 0 {
                            let limit = if count == 0 {
                                usize::MAX
                            } else {
                                count as usize
                            };
                            if deque.iter().any(|v| v == element) {
                                deque.retain(|v| {
                                    if removed < limit && v == element {
                                        removed += 1;
                                        false
                                    } else {
                                        true
                                    }
                                });
                            }
                        } else {
                            // From the tail: find the positions first, then
                            // remove them highest-first so earlier ones stay put.
                            let limit = (-count) as usize;
                            let n = deque.len();
                            let positions: Vec<usize> = deque
                                .iter()
                                .rev()
                                .enumerate()
                                .filter(|(_, v)| *v == element)
                                .take(limit)
                                .map(|(k, _)| n - 1 - k)
                                .collect();
                            for pos in positions {
                                deque.remove(pos);
                                removed += 1;
                            }
                        }
                        (removed, deque.is_empty())
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (0, false)
            };
            if is_empty {
                self.table.remove(idx);
            }
            Ok(removed)
        } else {
            Ok(0)
        }
    }

    pub fn lpos(
        &mut self,
        key: &[u8],
        element: &[u8],
        rank: i64,
        count: Option<usize>,
        maxlen: Option<usize>,
    ) -> Result<Vec<usize>, &'static str> {
        if rank == 0 {
            return Err(
                "ERR RANK can't be zero: use 1 to start from the first match, use -1 from the last",
            );
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::List(deque) => {
                        let total = deque.len();
                        // MAXLEN 0 means no limit, as in Redis.
                        let max_inspect = match maxlen {
                            None | Some(0) => total,
                            Some(m) => m.min(total),
                        };
                        let mut matches = Vec::new();

                        if rank > 0 {
                            let skip_rank = (rank - 1) as usize;
                            let mut match_idx = 0;
                            for (pos, item) in deque.iter().take(max_inspect).enumerate() {
                                if item == element {
                                    if match_idx >= skip_rank {
                                        matches.push(pos);
                                        if let Some(c) = count {
                                            if c > 0 && matches.len() >= c {
                                                break;
                                            }
                                        } else {
                                            break;
                                        }
                                    }
                                    match_idx += 1;
                                }
                            }
                        } else {
                            let skip_rank = (-rank - 1) as usize;
                            let mut match_idx = 0;
                            let start_back = total.saturating_sub(max_inspect);
                            for (k, item) in deque.iter().rev().take(total - start_back).enumerate()
                            {
                                let pos = total - 1 - k;
                                if item == element {
                                    if match_idx >= skip_rank {
                                        matches.push(pos);
                                        if let Some(c) = count {
                                            if c > 0 && matches.len() >= c {
                                                break;
                                            }
                                        } else {
                                            break;
                                        }
                                    }
                                    match_idx += 1;
                                }
                            }
                        }
                        Ok(matches)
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

    pub fn linsert(
        &mut self,
        key: Bytes,
        before: bool,
        pivot: &[u8],
        element: Bytes,
    ) -> Result<i64, &'static str> {
        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::List(deque) => {
                        let found = deque.iter().position(|m| m == pivot);
                        if let Some(pos) = found {
                            let insert_pos = if before { pos } else { pos + 1 };
                            deque.insert(insert_pos, &element);
                            Ok(deque.len() as i64)
                        } else {
                            Ok(-1)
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

    pub fn lmove(
        &mut self,
        source: &[u8],
        destination: Bytes,
        where_from: ListDirection,
        where_to: ListDirection,
    ) -> Result<Option<Bytes>, &'static str> {
        let h_src = hash_key(source);
        let src_idx = match self.table.find(source, h_src) {
            Some(idx) => {
                if self.check_expired_slot(idx) {
                    return Ok(None);
                }
                idx
            }
            None => return Ok(None),
        };

        let h_dst = hash_key(&destination);
        if let Some(dst_idx) = self.table.find(&destination, h_dst)
            && !self.check_expired_slot(dst_idx)
            && let Some(entry) = self.table.get_slot(dst_idx)
            && !matches!(entry.val, RudisValue::List(_))
        {
            return Err(errors::WRONGTYPE);
        }

        let (popped, is_empty) = match self.get_slot_mut_warm(src_idx) {
            Some(entry) => match &mut entry.val {
                RudisValue::List(deque) => {
                    let elem = match where_from {
                        ListDirection::Left => deque.pop_front(),
                        ListDirection::Right => deque.pop_back(),
                    };
                    (elem, deque.is_empty())
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            },
            None => return Ok(None),
        };

        let val = match popped {
            Some(v) => v,
            None => return Ok(None),
        };

        if is_empty {
            self.table.remove(src_idx);
        }

        let h_dst = hash_key(&destination);
        let (existing, _) = self.table.find_or_prepare_insert(&destination, h_dst);
        if let Some(dst_idx) = existing
            && !self.check_expired_slot(dst_idx)
            && let Some(entry) = self.get_slot_mut_warm(dst_idx)
        {
            match &mut entry.val {
                RudisValue::List(deque) => {
                    match where_to {
                        ListDirection::Left => deque.push_front(&val),
                        ListDirection::Right => deque.push_back(&val),
                    }
                    return Ok(Some(val));
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }

        let mut deque = crate::packedlist::PackedList::new();
        match where_to {
            ListDirection::Left => deque.push_front(&val),
            ListDirection::Right => deque.push_back(&val),
        }
        self.table.insert(RudisEntry::new(
            CompactKey::new(&destination),
            RudisValue::List(Box::new(deque)),
            Expiry::from(None),
        ));
        Ok(Some(val))
    }

    pub fn lmovem(
        &mut self,
        source: &[u8],
        destination: Bytes,
        where_from: ListDirection,
        where_to: ListDirection,
        mode: crate::resp::LmovemMode,
        count: usize,
        ordering: crate::resp::LmovemOrdering,
    ) -> Result<Option<Vec<Bytes>>, &'static str> {
        let samekey = source == destination.as_ref();

        // 1. Destination type check (if exists)
        let h_dst = hash_key(&destination);
        if let Some(dst_idx) = self.table.find(&destination, h_dst)
            && !self.check_expired_slot(dst_idx)
            && let Some(entry) = self.table.get_slot(dst_idx)
            && !matches!(entry.val, RudisValue::List(_))
        {
            return Err(errors::WRONGTYPE);
        }

        // 2. Source lookup
        let h_src = hash_key(source);
        let src_idx = match self.table.find(source, h_src) {
            Some(idx) => {
                if self.check_expired_slot(idx) {
                    return Ok(None);
                }
                idx
            }
            None => return Ok(None),
        };

        let srclen = match self.table.get_slot(src_idx) {
            Some(entry) => match &entry.val {
                RudisValue::List(deque) => deque.len(),
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            },
            None => return Ok(None),
        };

        let tomove = match mode {
            crate::resp::LmovemMode::Exactly => {
                if srclen < count {
                    return Ok(None);
                }
                count
            }
            crate::resp::LmovemMode::Count => {
                let m = count.min(srclen);
                if m == 0 {
                    return Ok(None);
                }
                m
            }
        };

        if samekey {
            let mut vals = Vec::with_capacity(tomove);
            if let Some(entry) = self.get_slot_mut_warm(src_idx)
                && let RudisValue::List(deque) = &mut entry.val
            {
                for _ in 0..tomove {
                    let elem = match where_from {
                        ListDirection::Left => deque.pop_front(),
                        ListDirection::Right => deque.pop_back(),
                    };
                    if let Some(v) = elem {
                        vals.push(v);
                    }
                }
                let should_reverse = match ordering {
                    crate::resp::LmovemOrdering::Obo => where_to == ListDirection::Left,
                    crate::resp::LmovemOrdering::Bulk => where_from == ListDirection::Right,
                };
                if should_reverse {
                    vals.reverse();
                }
                match where_to {
                    ListDirection::Left => {
                        for v in vals.iter().rev() {
                            deque.push_front(v);
                        }
                    }
                    ListDirection::Right => {
                        for v in &vals {
                            deque.push_back(v);
                        }
                    }
                }
                return Ok(Some(vals));
            }
            return Ok(None);
        }

        // Distinct keys
        let mut vals = Vec::with_capacity(tomove);
        let src_is_empty = {
            let entry = self.get_slot_mut_warm(src_idx).unwrap();
            let deque = match &mut entry.val {
                RudisValue::List(d) => d,
                _ => unreachable!(),
            };
            for _ in 0..tomove {
                let elem = match where_from {
                    ListDirection::Left => deque.pop_front(),
                    ListDirection::Right => deque.pop_back(),
                };
                if let Some(v) = elem {
                    vals.push(v);
                }
            }
            deque.is_empty()
        };

        if src_is_empty {
            self.table.remove(src_idx);
        }

        let should_reverse = match ordering {
            crate::resp::LmovemOrdering::Obo => where_to == ListDirection::Left,
            crate::resp::LmovemOrdering::Bulk => where_from == ListDirection::Right,
        };
        if should_reverse {
            vals.reverse();
        }

        let h_dst = hash_key(&destination);
        let (existing, _) = self.table.find_or_prepare_insert(&destination, h_dst);
        if let Some(dst_idx) = existing
            && !self.check_expired_slot(dst_idx)
            && let Some(entry) = self.get_slot_mut_warm(dst_idx)
        {
            match &mut entry.val {
                RudisValue::List(deque) => {
                    match where_to {
                        ListDirection::Left => {
                            for v in vals.iter().rev() {
                                deque.push_front(v);
                            }
                        }
                        ListDirection::Right => {
                            for v in &vals {
                                deque.push_back(v);
                            }
                        }
                    }
                    return Ok(Some(vals));
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }

        let mut deque = crate::packedlist::PackedList::new();
        for v in &vals {
            deque.push_back(v);
        }
        self.table.insert(RudisEntry::new(
            CompactKey::new(&destination),
            RudisValue::List(Box::new(deque)),
            Expiry::from(None),
        ));
        Ok(Some(vals))
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.table.len()
    }
}
