//! `RudisTable` operations on hyperloglog values.

use super::*;

impl RudisTable {
    // HYPERLOGLOG OPERATIONS
    pub fn pfadd(&mut self, key: Bytes, elements: &[Bytes]) -> Result<bool, &'static str> {
        let h = hash_key(&key);
        let (existing, _) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && !self.check_expired_slot(idx)
        {
            if let Some(entry) = self.get_slot_mut_warm(idx) {
                match &mut entry.val {
                    RudisValue::String(s) => {
                        crate::hll::hll_validate(&s.view())?;
                        if elements.is_empty() {
                            return Ok(false);
                        }
                        let mut bytes = s.to_vec();
                        let updated = crate::hll::hll_add(&mut bytes, elements)?;
                        if updated {
                            crate::hot_cache::invalidate_hash(h);
                            *s = CompactStr::from(bytes);
                        }
                        Ok(updated)
                    }
                    RudisValue::HyperLogLog(regs) => {
                        if elements.is_empty() {
                            return Ok(false);
                        }
                        let mut updated = false;
                        for elem in elements {
                            let (index, count) = crate::hll::hll_pat_len(elem.as_ref());
                            if count > regs[index] {
                                regs[index] = count;
                                updated = true;
                            }
                        }
                        if updated {
                            crate::hot_cache::invalidate_hash(h);
                        }
                        Ok(updated)
                    }
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                let bytes = if elements.is_empty() {
                    crate::hll::hll_create_sparse_empty()
                } else {
                    let mut b = crate::hll::hll_create_sparse_empty();
                    let _ = crate::hll::hll_add(&mut b, elements)?;
                    b
                };
                self.set(key, Bytes::from(bytes), None);
                Ok(true)
            }
        } else {
            let bytes = if elements.is_empty() {
                crate::hll::hll_create_sparse_empty()
            } else {
                let mut b = crate::hll::hll_create_sparse_empty();
                let _ = crate::hll::hll_add(&mut b, elements)?;
                b
            };
            self.set(key, Bytes::from(bytes), None);
            Ok(true)
        }
    }

    pub fn pfcount(&mut self, keys: &[Bytes]) -> Result<u64, &'static str> {
        if keys.is_empty() {
            return Ok(0);
        }
        if keys.len() == 1 {
            let k = &keys[0];
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h)
                && !self.check_expired_slot(idx)
                && let Some(entry) = self.get_slot_mut_warm(idx)
            {
                match &mut entry.val {
                    RudisValue::String(s) => {
                        crate::hll::hll_validate(&s.view())?;
                        let mut bytes = s.to_vec();
                        let count = crate::hll::hll_count(&mut bytes)?;
                        if bytes[..] != *s.view() {
                            *s = CompactStr::from(bytes);
                        }
                        Ok(count)
                    }
                    RudisValue::HyperLogLog(regs) => Ok(crate::hll::hll_compute_card(regs)),
                    _ => Err(errors::WRONGTYPE),
                }
            } else {
                Ok(0)
            }
        } else {
            let mut merged = [0u8; 16384];
            let mut has_hll = false;
            for k in keys {
                let h = hash_key(k);
                if let Some(idx) = self.table.find(k, h)
                    && !self.check_expired_slot(idx)
                    && let Some(entry) = self.table.get_slot(idx)
                {
                    match &entry.val {
                        RudisValue::String(s) => {
                            let regs = crate::hll::hll_decode_registers(&s.view())?;
                            has_hll = true;
                            for i in 0..16384 {
                                if regs[i] > merged[i] {
                                    merged[i] = regs[i];
                                }
                            }
                        }
                        RudisValue::HyperLogLog(regs) => {
                            has_hll = true;
                            for i in 0..16384 {
                                if regs[i] > merged[i] {
                                    merged[i] = regs[i];
                                }
                            }
                        }
                        _ => {
                            return Err(errors::WRONGTYPE);
                        }
                    }
                }
            }
            if !has_hll {
                Ok(0)
            } else {
                Ok(crate::hll::hll_compute_card(&merged))
            }
        }
    }

    pub fn pfmerge(&mut self, destkey: Bytes, srckeys: &[Bytes]) -> Result<(), &'static str> {
        let dest_h = hash_key(&destkey);
        if let Some(idx) = self.table.find(&destkey, dest_h)
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.table.get_slot(idx)
        {
            match &entry.val {
                RudisValue::String(s) => {
                    crate::hll::hll_validate(&s.view())?;
                }
                RudisValue::HyperLogLog(_) => {}
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }
        for k in srckeys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h)
                && !self.check_expired_slot(idx)
                && let Some(entry) = self.table.get_slot(idx)
            {
                match &entry.val {
                    RudisValue::String(s) => {
                        crate::hll::hll_validate(&s.view())?;
                    }
                    RudisValue::HyperLogLog(_) => {}
                    _ => {
                        return Err(errors::WRONGTYPE);
                    }
                }
            }
        }

        let mut merged = [0u8; 16384];
        if let Some(idx) = self.table.find(&destkey, dest_h)
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.table.get_slot(idx)
        {
            match &entry.val {
                RudisValue::String(s) => {
                    let regs = crate::hll::hll_decode_registers(&s.view())?;
                    for i in 0..16384 {
                        if regs[i] > merged[i] {
                            merged[i] = regs[i];
                        }
                    }
                }
                RudisValue::HyperLogLog(regs) => {
                    for i in 0..16384 {
                        if regs[i] > merged[i] {
                            merged[i] = regs[i];
                        }
                    }
                }
                _ => unreachable!(),
            }
        }
        for k in srckeys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h)
                && !self.check_expired_slot(idx)
                && let Some(entry) = self.table.get_slot(idx)
            {
                match &entry.val {
                    RudisValue::String(s) => {
                        let regs = crate::hll::hll_decode_registers(&s.view())?;
                        for i in 0..16384 {
                            if regs[i] > merged[i] {
                                merged[i] = regs[i];
                            }
                        }
                    }
                    RudisValue::HyperLogLog(regs) => {
                        for i in 0..16384 {
                            if regs[i] > merged[i] {
                                merged[i] = regs[i];
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }

        let new_bytes = crate::hll::hll_create_from_regs(&merged, None);
        self.set(destkey, Bytes::from(new_bytes), None);
        Ok(())
    }

    pub fn pfdebug_getreg(&mut self, key: &Bytes) -> Result<[u8; 16384], &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.table.get_slot(idx)
        {
            match &entry.val {
                RudisValue::String(s) => crate::hll::hll_decode_registers(&s.view()),
                RudisValue::HyperLogLog(regs) => Ok(**regs),
                _ => Err("WRONGTYPE Key is not a valid HyperLogLog string value."),
            }
        } else {
            Err("ERR The specified key does not exist")
        }
    }

    pub fn pfdebug_encoding(&mut self, key: &Bytes) -> Result<&'static str, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.table.get_slot(idx)
        {
            match &entry.val {
                RudisValue::String(s) => {
                    let enc = crate::hll::hll_validate(&s.view())?;
                    if enc == crate::hll::HLL_DENSE {
                        Ok("dense")
                    } else {
                        Ok("sparse")
                    }
                }
                RudisValue::HyperLogLog(_) => Ok("dense"),
                _ => Err("WRONGTYPE Key is not a valid HyperLogLog string value."),
            }
        } else {
            Err("ERR The specified key does not exist")
        }
    }

    pub fn pfdebug_todense(&mut self, key: &Bytes) -> Result<bool, &'static str> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.get_slot_mut_warm(idx)
        {
            match &mut entry.val {
                RudisValue::String(s) => {
                    let enc = crate::hll::hll_validate(&s.view())?;
                    if enc == crate::hll::HLL_DENSE {
                        Ok(false)
                    } else {
                        let regs = crate::hll::hll_decode_registers(&s.view())?;
                        let dense = crate::hll::hll_encode_dense(&regs);
                        let mut hdr = vec![0u8; crate::hll::HLL_HDR_SIZE];
                        hdr[0..4].copy_from_slice(b"HYLL");
                        hdr[4] = crate::hll::HLL_DENSE;
                        hdr[8..16].copy_from_slice(&s.view()[8..16]);
                        hdr.extend_from_slice(&dense);
                        *s = CompactStr::from(hdr);
                        Ok(true)
                    }
                }
                RudisValue::HyperLogLog(_) => Ok(false),
                _ => Err("WRONGTYPE Key is not a valid HyperLogLog string value."),
            }
        } else {
            Err("ERR The specified key does not exist")
        }
    }
}
