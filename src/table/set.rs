//! `RudisTable` operations on set values.

use super::*;

impl RudisTable {
    // SET METHODS
    #[inline(always)]
    pub fn sadd_slice_fast(
        &mut self,
        key: &Bytes,
        members: &[Bytes],
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.sadd_slice_internal(key.as_ref(), h, Some(key), members)
    }

    #[inline(always)]
    pub fn sadd_slice_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        members: &[Bytes],
    ) -> Result<usize, &'static str> {
        self.sadd_slice_internal(key.as_ref(), h, Some(key), members)
    }

    #[inline(always)]
    pub fn sadd_single_member_with_hash(
        &mut self,
        key: &Bytes,
        h: u64,
        member: &Bytes,
    ) -> Result<usize, &'static str> {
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
                    RudisValue::Set(s) => match &mut **s {
                        RudisSet::Small(v) if v.len() == 1 => {
                            let m_bytes = member.as_ref();
                            let m_hash = hash64(m_bytes);
                            if v[0].hash == m_hash
                                && v[0].member.len() == m_bytes.len()
                                && v[0].member.as_ref() == m_bytes
                            {
                                return Ok(0);
                            }
                            v.push(SmallSetEntry {
                                hash: m_hash,
                                member: CompactKey::new(member),
                            });
                            self.data_bytes += 32;
                            return Ok(1);
                        }
                        RudisSet::Small(v) if v.is_empty() => {
                            let m_bytes = member.as_ref();
                            let m_hash = hash64(m_bytes);
                            v.push(SmallSetEntry {
                                hash: m_hash,
                                member: CompactKey::new(member),
                            });
                            self.data_bytes += 32;
                            return Ok(1);
                        }
                        set => {
                            let added = usize::from(set.insert_slice(member));
                            if added > 0 {
                                self.data_bytes += 32;
                            }
                            return Ok(added);
                        }
                    },
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let (_, insert_idx) = self.table.find_or_prepare_insert(key.as_ref(), h);
        let mut v = self.arena.acquire_small_set(1);
        let m_bytes = member.as_ref();
        let m_hash = hash64(m_bytes);
        v.push(SmallSetEntry {
            hash: m_hash,
            member: CompactKey::new(member),
        });
        let entry = RudisEntry::new(
            CompactKey::new(key),
            RudisValue::Set(Box::new(RudisSet::Small(v))),
            Expiry::from(None),
        );
        self.data_bytes += heap_len(key.len()) + 32 + ENTRY_OVERHEAD;
        self.table.insert_prepared(entry, h, insert_idx);
        Ok(1)
    }

    pub fn sadd_slice(&mut self, key: &[u8], members: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.sadd_slice_internal(key, h, None, members)
    }

    #[inline(always)]
    pub(super) fn sadd_slice_internal(
        &mut self,
        key: &[u8],
        h: u64,
        _key_bytes: Option<&Bytes>, // unused: keys are copied into a CompactKey
        members: &[Bytes],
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
                    RudisValue::Set(set) => {
                        if members.len() == 1 {
                            let added = usize::from(set.insert_slice(&members[0]));
                            if added > 0 {
                                self.data_bytes += 32;
                            }
                            return Ok(added);
                        }
                        let mut added = 0;
                        for m in members {
                            if set.insert_slice(m) {
                                added += 1;
                            }
                        }
                        if added > 0 {
                            self.data_bytes += added * 32;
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
        let set = if members.len() <= SMALL_SET_LIMIT {
            let mut v = self.arena.acquire_small_set(members.len());
            if members.len() == 1 {
                let m = &members[0];
                let m_bytes = m.as_ref();
                let m_hash = hash64(m_bytes);
                v.push(SmallSetEntry {
                    hash: m_hash,
                    member: CompactKey::new(m),
                });
            } else {
                for m in members {
                    let m_bytes = m.as_ref();
                    let m_hash = hash64(m_bytes);
                    let m_len = m_bytes.len();
                    if !v.iter().any(|x| {
                        x.hash == m_hash && x.member.len() == m_len && x.member.as_ref() == m_bytes
                    }) {
                        v.push(SmallSetEntry {
                            hash: m_hash,
                            member: CompactKey::new(m),
                        });
                    }
                }
            }
            RudisSet::Small(v)
        } else {
            let mut set = crate::packedset::PackedSet::with_capacity(members.len());
            for m in members {
                set.insert(m);
            }
            RudisSet::Full(Box::new(set))
        };
        let added = set.len();
        let entry = RudisEntry::new(
            CompactKey::new(key),
            RudisValue::Set(Box::new(set)),
            Expiry::from(None),
        );
        self.data_bytes += heap_len(key.len()) + added * 32 + ENTRY_OVERHEAD;
        self.table.insert_prepared(entry, h, insert_idx);
        Ok(added)
    }

    #[inline]
    pub fn sadd(&mut self, key: Bytes, members: Vec<Bytes>) -> Result<usize, &'static str> {
        self.sadd_slice_fast(&key, &members)
    }

    pub fn srem(&mut self, key: &[u8], members: &[Bytes]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        self.srem_with_hash(key, h, members)
    }

    pub fn srem_with_hash(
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
                    RudisValue::Set(set) => {
                        let mut c = 0;
                        for m in members {
                            if set.remove(m) {
                                c += 1;
                            }
                        }
                        let empty = set.is_empty();
                        (c, empty)
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (0, false)
            };

            if is_empty && let Some(entry) = self.table.remove(idx) {
                self.data_bytes = self
                    .data_bytes
                    .saturating_sub(entry.key.heap_bytes() + removed_count * 32 + ENTRY_OVERHEAD);
                self.recycle_value(entry.val);
            } else if removed_count > 0 {
                self.data_bytes = self.data_bytes.saturating_sub(removed_count * 32);
            }
            Ok(removed_count)
        } else {
            Ok(0)
        }
    }

    pub fn smembers(&mut self, key: &[u8]) -> Result<Vec<Bytes>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Set(set) => Ok(set.to_vec()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(Vec::new())
            }
        } else {
            Ok(Vec::new())
        }
    }

    pub fn sismember(&mut self, key: &[u8], member: &[u8]) -> Result<bool, &'static str> {
        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return Ok(false);
            }
            match &entry.val {
                RudisValue::Set(set) => {
                    let m_hash = hash64(member);
                    Ok(set.contains_with_hash(member, m_hash))
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            Ok(false)
        }
    }

    #[inline(always)]
    pub fn sismember_compact(
        &mut self,
        key: &[u8],
        member: &[u8],
    ) -> Result<crate::shard::CompactResp, &'static str> {
        let h = hash_key(key);
        self.sismember_compact_with_hash(key, h, member)
    }

    #[inline(always)]
    pub fn sismember_compact_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        member: &[u8],
    ) -> Result<crate::shard::CompactResp, &'static str> {
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::server_stats::note_key_lookup(false);
                return Ok(crate::shard::CompactResp::INT_0);
            }
            crate::server_stats::note_key_lookup(true);
            match &entry.val {
                RudisValue::Set(set) => {
                    let m_hash = hash64(member);
                    if set.contains_with_hash(member, m_hash) {
                        Ok(crate::shard::CompactResp::INT_1)
                    } else {
                        Ok(crate::shard::CompactResp::INT_0)
                    }
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            crate::server_stats::note_key_lookup(false);
            Ok(crate::shard::CompactResp::INT_0)
        }
    }

    pub fn scard(&mut self, key: &[u8]) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Set(set) => Ok(set.len()),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            Ok(0)
        }
    }

    pub fn spop(&mut self, key: &[u8], count: usize) -> Result<Vec<Bytes>, &'static str> {
        let h = hash_key(key);
        self.spop_with_hash(key, h, count)
    }

    /// `SPOP key` (no count): pops one member without allocating a result `Vec`.
    #[inline(always)]
    pub fn spop_one_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
    ) -> Result<Option<Bytes>, &'static str> {
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(None);
            }
            let (popped, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::Set(set) => {
                        let elem = set.pop();
                        (elem, set.is_empty())
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (None, false)
            };
            if is_empty {
                self.table.remove(idx);
            }
            Ok(popped)
        } else {
            Ok(None)
        }
    }

    pub fn spop_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        count: usize,
    ) -> Result<Vec<Bytes>, &'static str> {
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            let (popped, is_empty) = if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::Set(set) => {
                        let mut res = Vec::new();
                        for _ in 0..count {
                            if let Some(elem) = set.pop() {
                                res.push(elem);
                            } else {
                                break;
                            }
                        }
                        let empty = set.is_empty();
                        (res, empty)
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                (Vec::new(), false)
            };

            if is_empty {
                self.table.remove(idx);
            }
            Ok(popped)
        } else {
            Ok(Vec::new())
        }
    }

    pub fn sinter(&mut self, keys: &[Bytes]) -> Result<Vec<Bytes>, &'static str> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut missing = false;
        let mut sets: Vec<RudisSet> = Vec::new();
        for k in keys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    missing = true;
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    match &entry.val {
                        RudisValue::Set(s) => sets.push((**s).clone()),
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                } else {
                    missing = true;
                }
            } else {
                missing = true;
            }
        }
        if missing || sets.is_empty() {
            return Ok(Vec::new());
        }
        sets.sort_by_key(|s| s.len());
        let first = &sets[0];
        let mut result = Vec::new();
        for m in first {
            if sets[1..].iter().all(|s| s.contains(m.as_ref())) {
                result.push(Bytes::copy_from_slice(m));
            }
        }
        Ok(result)
    }

    pub fn sunion(&mut self, keys: &[Bytes]) -> Result<Vec<Bytes>, &'static str> {
        let mut union_set = hashbrown::HashSet::new();
        for k in keys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    match &entry.val {
                        RudisValue::Set(s) => {
                            for m in s.iter() {
                                union_set.insert(CompactKey::new(m));
                            }
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                }
            }
        }
        Ok(union_set.into_iter().map(Bytes::from).collect())
    }

    pub fn sdiff(&mut self, keys: &[Bytes]) -> Result<Vec<Bytes>, &'static str> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut first_missing = false;
        let mut first_set: Option<RudisSet> = None;
        let mut other_sets: Vec<RudisSet> = Vec::new();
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
                        RudisValue::Set(s) => {
                            if i == 0 {
                                first_set = Some((**s).clone());
                            } else {
                                other_sets.push((**s).clone());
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
        if first_missing || first_set.is_none() {
            return Ok(Vec::new());
        }
        let first = first_set.unwrap();
        let mut diff = Vec::new();
        for m in &first {
            if !other_sets.iter().any(|s| s.contains(m.as_ref())) {
                diff.push(Bytes::copy_from_slice(m));
            }
        }
        Ok(diff)
    }

    pub fn sinterstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        let members = self.sinter(keys)?;
        let count = members.len();
        self.del(dest.as_ref());
        if count > 0 {
            self.sadd(dest, members)?;
        }
        Ok(count)
    }

    pub fn sunionstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        let members = self.sunion(keys)?;
        let count = members.len();
        self.del(dest.as_ref());
        if count > 0 {
            self.sadd(dest, members)?;
        }
        Ok(count)
    }

    pub fn sdiffstore(&mut self, dest: Bytes, keys: &[Bytes]) -> Result<usize, &'static str> {
        let members = self.sdiff(keys)?;
        let count = members.len();
        self.del(dest.as_ref());
        if count > 0 {
            self.sadd(dest, members)?;
        }
        Ok(count)
    }

    pub fn sintercard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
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
                    if !matches!(entry.val, RudisValue::Set(_)) {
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
        let mut sets: smallvec::SmallVec<[&RudisSet; 8]> =
            smallvec::SmallVec::with_capacity(slot_indices.len());
        for &idx in &slot_indices {
            if let Some(entry) = self.table.get_slot(idx)
                && let RudisValue::Set(s) = &entry.val
            {
                sets.push(s.as_ref());
            }
        }
        sets.sort_unstable_by_key(|s| s.len());
        if sets[0].is_empty() {
            return Ok(0);
        }
        let first = sets[0];
        let rest = &sets[1..];
        if rest.is_empty() {
            let len = first.len();
            return Ok(if limit > 0 { len.min(limit) } else { len });
        }
        let mut count = 0;
        for m in first {
            let mh = hash64(m);
            if rest.iter().all(|s| s.contains_with_hash(m.as_ref(), mh)) {
                count += 1;
                if limit > 0 && count >= limit {
                    return Ok(limit);
                }
            }
        }
        Ok(count)
    }

    pub fn sunioncard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut slot_indices: smallvec::SmallVec<[usize; 8]> =
            smallvec::SmallVec::with_capacity(keys.len());
        for k in keys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    if !matches!(entry.val, RudisValue::Set(_)) {
                        return Err(errors::WRONGTYPE);
                    }
                    slot_indices.push(idx);
                }
            }
        }
        let mut sets: smallvec::SmallVec<[&RudisSet; 8]> =
            smallvec::SmallVec::with_capacity(slot_indices.len());
        for &idx in &slot_indices {
            if let Some(entry) = self.table.get_slot(idx)
                && let RudisValue::Set(s) = &entry.val
            {
                sets.push(s.as_ref());
            }
        }
        if sets.len() == 1 {
            let len = sets[0].len();
            return Ok(if limit > 0 { len.min(limit) } else { len });
        }
        let mut union_set: hashbrown::HashSet<&[u8]> = hashbrown::HashSet::new();
        for s in sets {
            for m in s {
                union_set.insert(m.as_ref());
                if limit > 0 && union_set.len() >= limit {
                    return Ok(limit);
                }
            }
        }
        Ok(union_set.len())
    }

    pub fn sdiffcard(&mut self, keys: &[Bytes], limit: usize) -> Result<usize, &'static str> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut first_slot: Option<usize> = None;
        let mut other_slots: smallvec::SmallVec<[usize; 8]> = smallvec::SmallVec::new();
        for (i, k) in keys.iter().enumerate() {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    if !matches!(entry.val, RudisValue::Set(_)) {
                        return Err(errors::WRONGTYPE);
                    }
                    if i == 0 {
                        first_slot = Some(idx);
                    } else {
                        other_slots.push(idx);
                    }
                }
            }
        }
        let Some(f_idx) = first_slot else {
            return Ok(0);
        };
        let Some(RudisEntry {
            val: RudisValue::Set(first),
            ..
        }) = self.table.get_slot(f_idx)
        else {
            return Ok(0);
        };
        let mut other_sets: smallvec::SmallVec<[&RudisSet; 8]> =
            smallvec::SmallVec::with_capacity(other_slots.len());
        for &idx in &other_slots {
            if let Some(entry) = self.table.get_slot(idx)
                && let RudisValue::Set(s) = &entry.val
            {
                other_sets.push(s.as_ref());
            }
        }
        if other_sets.is_empty() {
            let len = first.len();
            return Ok(if limit > 0 { len.min(limit) } else { len });
        }
        let mut count = 0;
        for m in first.iter() {
            let mh = hash64(m);
            if !other_sets
                .iter()
                .any(|s| s.contains_with_hash(m.as_ref(), mh))
            {
                count += 1;
                if limit > 0 && count >= limit {
                    return Ok(limit);
                }
            }
        }
        Ok(count)
    }

    pub fn smismember(&mut self, key: &[u8], members: &[Bytes]) -> Result<Vec<bool>, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(vec![false; members.len()]);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Set(set) => {
                        Ok(members.iter().map(|m| set.contains(m.as_ref())).collect())
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(vec![false; members.len()])
            }
        } else {
            Ok(vec![false; members.len()])
        }
    }

    #[inline(always)]
    pub fn smismember_compact_with_hash(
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
                out.reserve(16 + members.len() * 4);
                crate::connection::write_resp_array_header(out, members.len());
                for _ in 0..members.len() {
                    out.extend_from_slice(b":0\r\n");
                }
                return Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)));
            }
            crate::server_stats::note_key_lookup(true);
            match &entry.val {
                RudisValue::Set(set) => {
                    out.clear();
                    out.reserve(16 + members.len() * 4);
                    crate::connection::write_resp_array_header(out, members.len());
                    for m in members {
                        let m_bytes = m.as_ref();
                        let m_hash = hash64(m_bytes);
                        if set.contains_with_hash(m_bytes, m_hash) {
                            out.extend_from_slice(b":1\r\n");
                        } else {
                            out.extend_from_slice(b":0\r\n");
                        }
                    }
                    Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            crate::server_stats::note_key_lookup(false);
            out.clear();
            out.reserve(16 + members.len() * 4);
            crate::connection::write_resp_array_header(out, members.len());
            for _ in 0..members.len() {
                out.extend_from_slice(b":0\r\n");
            }
            Ok(crate::shard::CompactResp::from_vec(std::mem::take(out)))
        }
    }

    pub fn srandmember(
        &mut self,
        key: &[u8],
        count: Option<i64>,
    ) -> Result<Vec<Bytes>, &'static str> {
        let h = hash_key(key);
        let items: Vec<Bytes> = if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(Vec::new());
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Set(set) => set.to_vec(),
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

    pub fn smove(
        &mut self,
        source: &[u8],
        destination: Bytes,
        member: Bytes,
    ) -> Result<SmoveResult, &'static str> {
        let h_src = hash_key(source);
        let src_idx = self
            .table
            .find(source, h_src)
            .filter(|&idx| !self.check_expired_slot(idx));

        // Like Redis, a missing source replies 0 before the destination's
        // type is checked.
        let Some(src_idx) = src_idx else {
            return Ok(SmoveResult {
                moved: false,
                dst_added: false,
            });
        };
        if let Some(entry) = self.table.get_slot(src_idx) {
            match &entry.val {
                RudisValue::Set(_) => {}
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }

        let h_dst = hash_key(&destination);
        let dst_exists = if let Some(idx) = self.table.find(&destination, h_dst) {
            if self.check_expired_slot(idx) {
                false
            } else if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::Set(_) => true,
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            } else {
                false
            }
        } else {
            false
        };

        let contains_member = match self.table.get_slot(src_idx).map(|e| &e.val) {
            Some(RudisValue::Set(s)) => s.contains(member.as_ref()),
            _ => false,
        };

        if !contains_member {
            return Ok(SmoveResult {
                moved: false,
                dst_added: false,
            });
        }

        let empty_after = if let Some(entry) = self.get_slot_mut_warm(src_idx) {
            if let RudisValue::Set(s) = &mut entry.val {
                s.remove(member.as_ref());
                s.is_empty()
            } else {
                false
            }
        } else {
            false
        };

        if empty_after {
            self.table.remove(src_idx);
        }

        let dst_added = if dst_exists {
            let (existing, _) = self.table.find_or_prepare_insert(&destination, h_dst);
            if let Some(dst_idx) = existing {
                if let Some(entry) = self.get_slot_mut_warm(dst_idx) {
                    if let RudisValue::Set(s) = &mut entry.val {
                        let already_has = s.contains(member.as_ref());
                        s.insert(member);
                        !already_has
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            let mut new_set = RudisSet::new();
            new_set.insert(member);
            self.table.insert(RudisEntry::new(
                CompactKey::new(&destination),
                RudisValue::Set(Box::new(new_set)),
                Expiry::from(None),
            ));
            true
        };

        Ok(SmoveResult {
            moved: true,
            dst_added,
        })
    }

    pub fn sscan(
        &mut self,
        key: &[u8],
        cursor: u64,
        pattern: Option<&[u8]>,
        count: usize,
    ) -> Result<(u64, Vec<Bytes>), &'static str> {
        let h = hash_key(key);
        let idx = match self.table.find(key, h) {
            Some(i) => {
                if self.check_expired_slot(i) {
                    return Ok((0, Vec::new()));
                }
                i
            }
            None => return Ok((0, Vec::new())),
        };

        let entry = match self.table.get_slot(idx) {
            Some(e) => e,
            None => return Ok((0, Vec::new())),
        };

        let s = match &entry.val {
            RudisValue::Set(s) => s,
            _ => {
                return Err(errors::WRONGTYPE);
            }
        };

        if s.is_empty() {
            return Ok((0, Vec::new()));
        }

        // Use stable 64-bit hash of each member to guarantee cursor monotonicity
        // even across concurrent SREM deletions or table shrink/rehash (Redis issue #4906).
        let mut candidates: Vec<(u64, Bytes)> = Vec::with_capacity(s.len());
        for m in s.iter() {
            let eh = xxhash_rust::xxh3::xxh3_64(m).max(1);
            if cursor == 0 || eh >= cursor {
                candidates.push((eh, Bytes::copy_from_slice(m)));
            }
        }

        candidates.sort_unstable_by_key(|(eh, _)| *eh);

        let mut res = Vec::new();
        let mut next_cursor = 0u64;

        for (i, (eh, m)) in candidates.iter().enumerate() {
            let matches = match pattern {
                Some(pat) => crate::pubsub::glob_match(pat, m),
                None => true,
            };
            if matches {
                res.push(m.clone());
            }
            if res.len() >= count {
                for next_cand in &candidates[i + 1..] {
                    if next_cand.0 > *eh {
                        next_cursor = next_cand.0;
                        break;
                    }
                }
                break;
            }
        }

        Ok((next_cursor, res))
    }
}
