//! `RudisTable` operations on bitmap values.

use super::*;

impl RudisTable {
    // BITMAP OPERATIONS
    pub fn setbit(
        &mut self,
        key: Bytes,
        offset: usize,
        value: u8,
    ) -> Result<(u8, bool), &'static str> {
        if value > 1 {
            return Err("bit is not an integer or out of range");
        }
        let byte_idx = offset / 8;
        let bit_idx = 7 - (offset % 8);

        let h = hash_key(&key);
        if let Some(idx) = self.table.find(&key, h) {
            let was_exp = self.check_expired_slot(idx);
            if !was_exp {
                self.warm_slot(idx);
                if let Some(entry) = self.table.get_slot_mut(idx) {
                    match &mut entry.val {
                        RudisValue::String(b) => {
                            // Packing depends on content, so a flipped bit
                            // can move the value between inline and heap.
                            let old_heap = b.heap_bytes();
                            let mut vec = b.to_vec();
                            let grew = vec.len() <= byte_idx;
                            if grew {
                                vec.resize(byte_idx + 1, 0);
                            }
                            let old_byte = vec[byte_idx];
                            let old_bit = (old_byte >> bit_idx) & 1;
                            let changed = grew || (old_bit != value);
                            if changed {
                                crate::hot_cache::invalidate_hash(h);
                                if value == 1 {
                                    vec[byte_idx] |= 1 << bit_idx;
                                } else {
                                    vec[byte_idx] &= !(1 << bit_idx);
                                }
                                *b = CompactStr::from(vec);
                                self.data_bytes =
                                    self.data_bytes.saturating_sub(old_heap) + b.heap_bytes();
                            }
                            return Ok((old_bit, changed));
                        }
                        RudisValue::Int(n) => {
                            let mut vec = Self::format_i64(*n).to_vec();
                            let grew = vec.len() <= byte_idx;
                            if grew {
                                vec.resize(byte_idx + 1, 0);
                            }
                            let old_byte = vec[byte_idx];
                            let old_bit = (old_byte >> bit_idx) & 1;
                            let changed = grew || (old_bit != value);
                            if changed {
                                crate::hot_cache::invalidate_hash(h);
                                if value == 1 {
                                    vec[byte_idx] |= 1 << bit_idx;
                                } else {
                                    vec[byte_idx] &= !(1 << bit_idx);
                                }
                                let s = CompactStr::from(vec);
                                self.data_bytes += s.heap_bytes();
                                entry.val = RudisValue::String(s);
                            }
                            return Ok((old_bit, changed));
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                }
            }
        }

        let mut vec = vec![0u8; byte_idx + 1];
        if value == 1 {
            vec[byte_idx] |= 1 << bit_idx;
        }
        let val = CompactStr::from(vec);
        let added_mem = heap_len(key.len()) + val.heap_bytes() + ENTRY_OVERHEAD;
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            RudisValue::String(val),
            Expiry::from(None),
        );
        crate::hot_cache::invalidate_hash(h);
        self.table.insert(entry);
        self.data_bytes += added_mem;
        Ok((0, true))
    }

    pub fn getbit(&mut self, key: &[u8], offset: usize) -> Result<u8, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match &entry.val {
                    RudisValue::String(b) => {
                        let byte_idx = offset / 8;
                        if byte_idx >= b.len() {
                            return Ok(0);
                        }
                        let bit_idx = 7 - (offset % 8);
                        let bit = (b.view()[byte_idx] >> bit_idx) & 1;
                        return Ok(bit);
                    }
                    RudisValue::Int(n) => {
                        let s = Self::format_i64(*n);
                        let b = &s[..];
                        let byte_idx = offset / 8;
                        if byte_idx >= b.len() {
                            return Ok(0);
                        }
                        let bit_idx = 7 - (offset % 8);
                        let bit = (b[byte_idx] >> bit_idx) & 1;
                        return Ok(bit);
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }
        Ok(0)
    }

    pub fn bitcount(
        &mut self,
        key: &[u8],
        start: Option<i64>,
        end: Option<i64>,
        is_bit: bool,
    ) -> Result<usize, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(0);
            }
            if let Some(entry) = self.table.get_slot(idx) {
                let bytes_cow: Option<std::borrow::Cow<[u8]>> = match &entry.val {
                    RudisValue::String(b) => Some(b.as_contiguous().map_or_else(
                        || std::borrow::Cow::Owned(b.to_vec()),
                        std::borrow::Cow::Borrowed,
                    )),
                    RudisValue::Int(n) => {
                        Some(std::borrow::Cow::Owned(Self::format_i64(*n).to_vec()))
                    }
                    _ => None,
                };
                if let Some(b) = bytes_cow {
                    let b = b.as_ref();
                    let strlen = b.len() as i64;
                    if strlen == 0 {
                        return Ok(0);
                    }
                    let mut s = start.unwrap_or(0);
                    let mut e = end.unwrap_or_else(|| {
                        if is_bit {
                            (strlen << 3) - 1
                        } else {
                            strlen - 1
                        }
                    });

                    // Redis rule: if both negative and start > end, return 0
                    if s < 0 && e < 0 && s > e {
                        return Ok(0);
                    }

                    let totlen = if is_bit { strlen << 3 } else { strlen };
                    if s < 0 {
                        s += totlen;
                    }
                    if e < 0 {
                        e += totlen;
                    }
                    if s < 0 {
                        s = 0;
                    }
                    if e < 0 {
                        e = 0;
                    }
                    if e >= totlen {
                        e = totlen - 1;
                    }
                    if s > e {
                        return Ok(0);
                    }

                    if is_bit {
                        let first_byte_neg_mask: u8 = (!((1u16 << (8 - (s & 7))) - 1)) as u8;
                        let last_byte_neg_mask: u8 = ((1u16 << (7 - (e & 7))) - 1) as u8;
                        let byte_start = (s >> 3) as usize;
                        let byte_end = (e >> 3) as usize;
                        let slice = &b[byte_start..=byte_end];
                        let mut count: usize = count_ones_in_slice(slice);
                        if byte_start == byte_end {
                            let mask = first_byte_neg_mask | last_byte_neg_mask;
                            count =
                                count.saturating_sub((b[byte_start] & mask).count_ones() as usize);
                        } else {
                            if first_byte_neg_mask != 0 {
                                count = count.saturating_sub(
                                    (b[byte_start] & first_byte_neg_mask).count_ones() as usize,
                                );
                            }
                            if last_byte_neg_mask != 0 {
                                count = count.saturating_sub(
                                    (b[byte_end] & last_byte_neg_mask).count_ones() as usize,
                                );
                            }
                        }
                        return Ok(count);
                    } else {
                        let s_idx = s as usize;
                        let e_idx = (e as usize).min(b.len().saturating_sub(1));
                        if s_idx <= e_idx {
                            let count = count_ones_in_slice(&b[s_idx..=e_idx]);
                            return Ok(count);
                        }
                        return Ok(0);
                    }
                }
                return Err(errors::WRONGTYPE);
            }
        }
        Ok(0)
    }

    pub fn bitpos(
        &mut self,
        key: &[u8],
        bit: u8,
        start: Option<i64>,
        end: Option<i64>,
        is_bit: bool,
    ) -> Result<i64, &'static str> {
        if bit > 1 {
            return Err("The bit argument must be 1 or 0.");
        }
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return Ok(if bit == 0 { 0 } else { -1 });
            }
            if let Some(entry) = self.table.get_slot(idx) {
                let bytes_cow: Option<std::borrow::Cow<[u8]>> = match &entry.val {
                    RudisValue::String(b) => Some(b.as_contiguous().map_or_else(
                        || std::borrow::Cow::Owned(b.to_vec()),
                        std::borrow::Cow::Borrowed,
                    )),
                    RudisValue::Int(n) => {
                        Some(std::borrow::Cow::Owned(Self::format_i64(*n).to_vec()))
                    }
                    _ => None,
                };
                if let Some(b) = bytes_cow {
                    let b = b.as_ref();
                    let strlen = b.len() as i64;
                    if strlen == 0 {
                        return Ok(if bit == 0 { 0 } else { -1 });
                    }
                    let totlen = if is_bit { strlen << 3 } else { strlen };
                    let mut s = start.unwrap_or(0);
                    let mut e = end.unwrap_or(totlen - 1);
                    if s < 0 {
                        s += totlen;
                    }
                    if e < 0 {
                        e += totlen;
                    }
                    if s < 0 {
                        s = 0;
                    }
                    if e < 0 {
                        e = 0;
                    }
                    if e >= totlen {
                        e = totlen - 1;
                    }
                    if s > e {
                        return Ok(-1);
                    }

                    if is_bit {
                        let start_byte = (s >> 3) as usize;
                        let end_byte = (e >> 3) as usize;
                        if start_byte == end_byte {
                            let byte = b[start_byte];
                            let start_bit = (s & 7) as usize;
                            let end_bit = (e & 7) as usize;
                            for bit_idx in start_bit..=end_bit {
                                let curr_bit = (byte >> (7 - bit_idx)) & 1;
                                if curr_bit == bit {
                                    return Ok((start_byte * 8 + bit_idx) as i64);
                                }
                            }
                        } else {
                            let first_byte = b[start_byte];
                            let start_bit = (s & 7) as usize;
                            for bit_idx in start_bit..8 {
                                let curr_bit = (first_byte >> (7 - bit_idx)) & 1;
                                if curr_bit == bit {
                                    return Ok((start_byte * 8 + bit_idx) as i64);
                                }
                            }
                            if start_byte + 1 < end_byte
                                && let Some(offset) =
                                    find_bit_in_slice(&b[start_byte + 1..end_byte], bit)
                            {
                                return Ok(((start_byte + 1) * 8 + offset) as i64);
                            }
                            let last_byte = b[end_byte];
                            let end_bit = (e & 7) as usize;
                            for bit_idx in 0..=end_bit {
                                let curr_bit = (last_byte >> (7 - bit_idx)) & 1;
                                if curr_bit == bit {
                                    return Ok((end_byte * 8 + bit_idx) as i64);
                                }
                            }
                        }
                    } else {
                        let s_idx = s as usize;
                        let e_idx = (e as usize).min(b.len().saturating_sub(1));
                        if s_idx <= e_idx
                            && let Some(offset) = find_bit_in_slice(&b[s_idx..=e_idx], bit)
                        {
                            return Ok((s_idx * 8 + offset) as i64);
                        }
                    }

                    if bit == 0 && end.is_none() {
                        return Ok((b.len() * 8) as i64);
                    }
                    return Ok(-1);
                }
                return Err(errors::WRONGTYPE);
            }
        }
        Ok(if bit == 0 { 0 } else { -1 })
    }

    pub fn bitfield(
        &mut self,
        key: Bytes,
        ops: &[crate::resp::BitfieldSubOp],
    ) -> Result<(Vec<Option<i64>>, usize), &'static str> {
        let h = hash_key(&key);
        let mut key_exists = false;
        let mut current_vec: Vec<u8> = Vec::new();
        if let Some(idx) = self.table.find(&key, h) {
            let was_exp = self.check_expired_slot(idx);
            if !was_exp && let Some(entry) = self.get_slot_mut_warm(idx) {
                match &entry.val {
                    RudisValue::String(b) => {
                        key_exists = true;
                        current_vec = b.to_vec();
                    }
                    RudisValue::Int(n) => {
                        key_exists = true;
                        current_vec = Self::format_i64(*n).to_vec();
                    }
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let has_writes = ops.iter().any(|op| {
            matches!(
                op.op_type,
                crate::resp::BitfieldOpType::Set(_) | crate::resp::BitfieldOpType::Incrby(_)
            )
        });
        let mut str_grow_size = 0usize;
        if has_writes {
            let mut highest_write_offset: u64 = 0;
            for op in ops {
                if matches!(
                    op.op_type,
                    crate::resp::BitfieldOpType::Set(_) | crate::resp::BitfieldOpType::Incrby(_)
                ) {
                    let end_off = op.offset + op.bits as u64 - 1;
                    if end_off > highest_write_offset {
                        highest_write_offset = end_off;
                    }
                }
            }
            let needed_bytes = (highest_write_offset as usize / 8) + 1;
            if needed_bytes > current_vec.len() {
                str_grow_size = needed_bytes - current_vec.len();
                current_vec.resize(needed_bytes, 0);
            }
        }

        let mut results = Vec::with_capacity(ops.len());
        let mut changes = 0usize;

        for op in ops {
            match op.op_type {
                crate::resp::BitfieldOpType::Get => {
                    let mut buf = [0u8; 9];
                    let byte_start = (op.offset >> 3) as usize;
                    for i in 0..9 {
                        if byte_start + i < current_vec.len() {
                            buf[i] = current_vec[byte_start + i];
                        }
                    }
                    let bit_offset_in_buf = op.offset & 7;
                    if op.sign {
                        let val = get_signed_bitfield(&buf, bit_offset_in_buf, op.bits);
                        results.push(Some(val));
                    } else {
                        let val = get_unsigned_bitfield(&buf, bit_offset_in_buf, op.bits);
                        results.push(Some(val as i64));
                    }
                }
                crate::resp::BitfieldOpType::Set(val) => {
                    if op.sign {
                        let oldval = get_signed_bitfield(&current_vec, op.offset, op.bits);
                        let (overflow, wrapped) =
                            check_signed_bitfield_overflow(val, 0, op.bits, op.overflow);
                        let newval = if overflow { wrapped } else { val };
                        if overflow && op.overflow == crate::resp::BitfieldOverflow::Fail {
                            results.push(None);
                        } else {
                            results.push(Some(oldval));
                            set_signed_bitfield(&mut current_vec, op.offset, op.bits, newval);
                            if str_grow_size > 0 || (oldval != newval) {
                                changes += 1;
                            }
                        }
                    } else {
                        let oldval = get_unsigned_bitfield(&current_vec, op.offset, op.bits);
                        let (overflow, wrapped) =
                            check_unsigned_bitfield_overflow(val as u64, 0, op.bits, op.overflow);
                        let newval = if overflow { wrapped } else { val as u64 };
                        if overflow && op.overflow == crate::resp::BitfieldOverflow::Fail {
                            results.push(None);
                        } else {
                            results.push(Some(oldval as i64));
                            set_unsigned_bitfield(&mut current_vec, op.offset, op.bits, newval);
                            if str_grow_size > 0 || (oldval != newval) {
                                changes += 1;
                            }
                        }
                    }
                }
                crate::resp::BitfieldOpType::Incrby(incr) => {
                    if op.sign {
                        let oldval = get_signed_bitfield(&current_vec, op.offset, op.bits);
                        let (overflow, wrapped) =
                            check_signed_bitfield_overflow(oldval, incr, op.bits, op.overflow);
                        let newval = if overflow {
                            wrapped
                        } else {
                            oldval.wrapping_add(incr)
                        };
                        if overflow && op.overflow == crate::resp::BitfieldOverflow::Fail {
                            results.push(None);
                        } else {
                            results.push(Some(newval));
                            set_signed_bitfield(&mut current_vec, op.offset, op.bits, newval);
                            if str_grow_size > 0 || (oldval != newval) {
                                changes += 1;
                            }
                        }
                    } else {
                        let oldval = get_unsigned_bitfield(&current_vec, op.offset, op.bits);
                        let (overflow, wrapped) =
                            check_unsigned_bitfield_overflow(oldval, incr, op.bits, op.overflow);
                        let newval = if overflow {
                            wrapped
                        } else {
                            oldval.wrapping_add(incr as u64)
                        };
                        if overflow && op.overflow == crate::resp::BitfieldOverflow::Fail {
                            results.push(None);
                        } else {
                            results.push(Some(newval as i64));
                            set_unsigned_bitfield(&mut current_vec, op.offset, op.bits, newval);
                            if str_grow_size > 0 || (oldval != newval) {
                                changes += 1;
                            }
                        }
                    }
                }
            }
        }

        let total_dirty = if changes > 0 || str_grow_size > 0 {
            crate::hot_cache::invalidate_hash(h);
            if key_exists {
                if let Some(idx) = self.table.find(&key, h)
                    && let Some(entry) = self.table.get_slot_mut(idx)
                {
                    entry.val = RudisValue::String(CompactStr::from(current_vec));
                }
            } else {
                let entry = RudisEntry::new(
                    CompactKey::new(&key),
                    RudisValue::String(CompactStr::from(current_vec)),
                    Expiry::from(None),
                );
                self.table.insert(entry);
            }
            if changes > 0 { changes } else { 1 }
        } else {
            0
        };

        Ok((results, total_dirty))
    }

    pub fn bitop(
        &mut self,
        op: &str,
        destkey: Bytes,
        srckeys: &[Bytes],
    ) -> Result<usize, &'static str> {
        let op = op.to_uppercase();
        if srckeys.is_empty() {
            return Err("wrong number of arguments for 'bitop' command");
        }
        let mut buffers = Vec::with_capacity(srckeys.len());
        for k in srckeys {
            let h = hash_key(k);
            let b = if let Some(idx) = self.table.find(k, h) {
                if self.check_expired_slot(idx) {
                    Vec::new()
                } else if let Some(entry) = self.table.get_slot(idx) {
                    match &entry.val {
                        RudisValue::String(bytes) => bytes.to_vec(),
                        RudisValue::Int(n) => Self::format_i64(*n).to_vec(),
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            };
            buffers.push(b);
        }

        let result = Self::bitop_compute(&op, &buffers)?;
        let len = result.len();
        if len == 0 {
            // Like Redis, an empty result deletes the destination.
            self.del(destkey.as_ref());
        } else {
            self.set(destkey, Bytes::from(result), None);
        }
        Ok(len)
    }

    /// BITOP `op` (upper case) over the source strings, a missing key being
    /// an empty string. The result is as long as the longest source.
    pub fn bitop_compute(op: &str, buffers: &[Vec<u8>]) -> Result<Vec<u8>, &'static str> {
        let max_len = buffers.iter().map(Vec::len).max().unwrap_or(0);
        let mut result = vec![0u8; max_len];
        match op {
            "AND" => {
                for (i, out) in result.iter_mut().enumerate() {
                    let mut b = 0xFF;
                    for buf in buffers {
                        b &= buf.get(i).copied().unwrap_or(0);
                    }
                    *out = b;
                }
            }
            "OR" => {
                for (i, out) in result.iter_mut().enumerate() {
                    let mut b = 0;
                    for buf in buffers {
                        b |= buf.get(i).copied().unwrap_or(0);
                    }
                    *out = b;
                }
            }
            "XOR" => {
                for (i, out) in result.iter_mut().enumerate() {
                    let mut b = 0;
                    for buf in buffers {
                        b ^= buf.get(i).copied().unwrap_or(0);
                    }
                    *out = b;
                }
            }
            "NOT" => {
                if buffers.len() != 1 {
                    return Err("BITOP NOT must be called with a single source key.");
                }
                for (i, out) in result.iter_mut().enumerate() {
                    *out = !buffers[0].get(i).copied().unwrap_or(0);
                }
            }
            "DIFF" => {
                if buffers.len() < 2 {
                    return Err("ERR BITOP DIFF requires at least 2 source keys");
                }
                for (i, out) in result.iter_mut().enumerate() {
                    let fst = buffers[0].get(i).copied().unwrap_or(0);
                    let mut rest_or = 0u8;
                    for buf in &buffers[1..] {
                        rest_or |= buf.get(i).copied().unwrap_or(0);
                    }
                    *out = fst & !rest_or;
                }
            }
            "DIFF1" => {
                if buffers.len() < 2 {
                    return Err("ERR BITOP DIFF1 requires at least 2 source keys");
                }
                for (i, out) in result.iter_mut().enumerate() {
                    let fst = buffers[0].get(i).copied().unwrap_or(0);
                    let mut rest_or = 0u8;
                    for buf in &buffers[1..] {
                        rest_or |= buf.get(i).copied().unwrap_or(0);
                    }
                    *out = !fst & rest_or;
                }
            }
            "ANDOR" => {
                if buffers.len() < 2 {
                    return Err("ERR BITOP ANDOR requires at least 2 source keys");
                }
                for (i, out) in result.iter_mut().enumerate() {
                    let fst = buffers[0].get(i).copied().unwrap_or(0);
                    let mut rest_or = 0u8;
                    for buf in &buffers[1..] {
                        rest_or |= buf.get(i).copied().unwrap_or(0);
                    }
                    *out = fst & rest_or;
                }
            }
            "ONE" => {
                for (i, out) in result.iter_mut().enumerate() {
                    let mut ones = 0u8;
                    let mut more_than_one = 0u8;
                    for buf in buffers {
                        let byte = buf.get(i).copied().unwrap_or(0);
                        more_than_one |= ones & byte;
                        ones ^= byte;
                    }
                    *out = ones & !more_than_one;
                }
            }
            _ => return Err(errors::SYNTAX),
        }

        Ok(result)
    }
}
