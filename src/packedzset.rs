//! Compact byte-packed storage for small sorted sets (`RudisZSet::Small`).
//!
//! Replaces `Vec<(OrderedScore, CompactKey)>` (32 bytes per element + power-of-2
//! capacity slack = 1,024 B for a 20-member ZSet) with a single contiguous
//! sorted byte buffer:
//!
//!   entry := [score: 8 bytes f64 LE][mlen: varint][member: mlen bytes]
//!
//! Entries are kept in strictly ascending `(OrderedScore(score), member)` order.
//! For a 20-member ZSet with 16-byte members, the entire buffer is 500 bytes
//! (512 B jemalloc size class — cutting small ZSet RAM nearly in half and
//! matching Valkey's `listpack` density).

use crate::table::OrderedScore;
use bytes::Bytes;
use smallvec::SmallVec;
use std::cmp::Ordering;

#[inline(always)]
fn varint_len(mut n: usize) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

#[inline(always)]
fn encode_varint(mut n: usize, out: &mut [u8; 10]) -> usize {
    let mut i = 0;
    while n >= 0x80 {
        out[i] = (n as u8) | 0x80;
        n >>= 7;
        i += 1;
    }
    out[i] = n as u8;
    i + 1
}

#[inline(always)]
fn decode_varint(buf: &[u8]) -> (usize, usize) {
    let b = buf[0];
    if b < 0x80 {
        return (b as usize, 1);
    }
    let mut v = (b & 0x7F) as usize;
    let mut shift = 7;
    let mut i = 1;
    loop {
        let b = buf[i];
        v |= ((b & 0x7F) as usize) << shift;
        i += 1;
        if b & 0x80 == 0 {
            return (v, i);
        }
        shift += 7;
    }
}

/// Decodes one entry starting at `pos` in `buf`.
/// Returns `(score, member_slice, next_pos)`.
#[inline(always)]
fn decode_entry(buf: &[u8], pos: usize) -> (f64, &[u8], usize) {
    let score = f64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
    let (mlen, vlen) = decode_varint(&buf[pos + 8..]);
    let mstart = pos + 8 + vlen;
    let mend = mstart + mlen;
    (score, &buf[mstart..mend], mend)
}

#[derive(Clone, Debug, Default)]
pub struct PackedZSet {
    buf: Vec<u8>,
    len: usize,
}

impl PackedZSet {
    #[inline]
    pub fn new() -> Self {
        Self {
            buf: Vec::new(),
            len: 0,
        }
    }

    #[inline]
    pub fn with_capacity_bytes(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
            len: 0,
        }
    }

    #[inline]
    pub fn clear(&mut self) {
        self.buf.clear();
        self.len = 0;
    }

    #[inline]
    pub fn capacity_bytes(&self) -> usize {
        self.buf.capacity()
    }

    #[inline]
    pub fn reserve_bytes(&mut self, additional: usize) {
        self.buf.reserve(additional);
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Approximate heap bytes currently allocated by this packed buffer.
    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.buf.capacity()
    }

    #[inline]
    pub fn get_score(&self, member: &[u8]) -> Option<f64> {
        let mut pos = 0;
        let end = self.buf.len();
        while pos < end {
            let (score, m, next) = decode_entry(&self.buf, pos);
            if m.len() == member.len() && m == member {
                return Some(score);
            }
            pos = next;
        }
        None
    }

    /// Inserts or updates `(score, member)` keeping entries sorted by
    /// `(OrderedScore(score), member)`.
    pub fn insert(&mut self, score: f64, member: &[u8]) {
        let target_ord = OrderedScore(score);

        // Fast path: empty buffer.
        if self.len == 0 {
            let mut vbuf = [0u8; 10];
            let vlen = encode_varint(member.len(), &mut vbuf);
            let entry_len = 8 + vlen + member.len();
            self.buf.reserve_exact(entry_len);
            self.buf.extend_from_slice(&score.to_le_bytes());
            self.buf.extend_from_slice(&vbuf[..vlen]);
            self.buf.extend_from_slice(member);
            self.len = 1;
            return;
        }

        // Single pass: locate any existing occurrence of `member` AND the
        // sorted insertion offset (ignoring any existing occurrence).
        let mut old_span: Option<(usize, usize)> = None;
        let mut ins_pos: Option<usize> = None;
        let mut pos = 0;
        let end = self.buf.len();
        while pos < end {
            let (s, m, next) = decode_entry(&self.buf, pos);
            if m.len() == member.len() && m == member {
                old_span = Some((pos, next));
            } else if ins_pos.is_none() {
                let cmp = OrderedScore(s).cmp(&target_ord).then_with(|| m.cmp(member));
                if cmp == Ordering::Greater {
                    ins_pos = Some(pos);
                }
            }
            pos = next;
        }

        let mut target_pos = ins_pos.unwrap_or(end);

        if let Some((old_start, old_end)) = old_span {
            // Fast path: member stays in the exact same sorted slot — overwrite
            // the 8-byte score in place with zero memmove or allocation.
            if target_pos == old_end {
                self.buf[old_start..old_start + 8].copy_from_slice(&score.to_le_bytes());
                return;
            }
            // Remove old entry first and adjust target_pos if it was after old_start.
            let removed_len = old_end - old_start;
            self.buf.drain(old_start..old_end);
            if target_pos >= old_end {
                target_pos -= removed_len;
            }
            self.len -= 1;
        }

        let mut vbuf = [0u8; 10];
        let vlen = encode_varint(member.len(), &mut vbuf);
        let entry_len = 8 + vlen + member.len();

        // Splice `[score_le][varint][member]` into `self.buf` at `target_pos`.
        let old_len = self.buf.len();
        self.buf.resize(old_len + entry_len, 0);
        self.buf
            .copy_within(target_pos..old_len, target_pos + entry_len);
        self.buf[target_pos..target_pos + 8].copy_from_slice(&score.to_le_bytes());
        self.buf[target_pos + 8..target_pos + 8 + vlen].copy_from_slice(&vbuf[..vlen]);
        self.buf[target_pos + 8 + vlen..target_pos + entry_len].copy_from_slice(member);
        self.len += 1;
    }

    pub fn remove(&mut self, member: &[u8]) -> Option<f64> {
        let mut pos = 0;
        let end = self.buf.len();
        while pos < end {
            let (score, m, next) = decode_entry(&self.buf, pos);
            if m.len() == member.len() && m == member {
                self.buf.drain(pos..next);
                self.len -= 1;
                return Some(score);
            }
            pos = next;
        }
        None
    }

    pub fn rank(&self, member: &[u8], rev: bool) -> Option<usize> {
        let mut pos = 0;
        let end = self.buf.len();
        let mut idx = 0;
        while pos < end {
            let (_, m, next) = decode_entry(&self.buf, pos);
            if m.len() == member.len() && m == member {
                return Some(if rev { self.len - 1 - idx } else { idx });
            }
            pos = next;
            idx += 1;
        }
        None
    }

    #[inline]
    pub fn nth(&self, target_idx: usize) -> Option<(OrderedScore, &[u8])> {
        if target_idx >= self.len {
            return None;
        }
        let mut pos = 0;
        let end = self.buf.len();
        let mut idx = 0;
        while pos < end {
            let (score, m, next) = decode_entry(&self.buf, pos);
            if idx == target_idx {
                return Some((OrderedScore(score), m));
            }
            pos = next;
            idx += 1;
        }
        None
    }

    pub fn pop_first(&mut self) -> Option<(Bytes, f64)> {
        if self.len == 0 {
            return None;
        }
        let (score, m, next) = decode_entry(&self.buf, 0);
        let member = Bytes::copy_from_slice(m);
        self.buf.drain(0..next);
        self.len -= 1;
        Some((member, score))
    }

    pub fn pop_last(&mut self) -> Option<(Bytes, f64)> {
        if self.len == 0 {
            return None;
        }
        let mut pos = 0;
        let end = self.buf.len();
        let mut last_pos = 0;
        while pos < end {
            last_pos = pos;
            let (_, _, next) = decode_entry(&self.buf, pos);
            pos = next;
        }
        let (score, m, _) = decode_entry(&self.buf, last_pos);
        let member = Bytes::copy_from_slice(m);
        self.buf.truncate(last_pos);
        self.len -= 1;
        Some((member, score))
    }

    #[inline]
    pub fn iter(&self) -> PackedZSetIter<'_> {
        PackedZSetIter {
            buf: &self.buf,
            pos: 0,
        }
    }

    #[inline]
    pub fn iter_rev(&self) -> PackedZSetRevIter<'_> {
        let mut offsets: SmallVec<[usize; 64]> = SmallVec::with_capacity(self.len);
        let mut pos = 0;
        let end = self.buf.len();
        while pos < end {
            offsets.push(pos);
            let (_, _, next) = decode_entry(&self.buf, pos);
            pos = next;
        }
        PackedZSetRevIter {
            buf: &self.buf,
            offsets,
        }
    }

    /// Estimate exact packed bytes needed for a batch of `(score, member)` items.
    #[inline]
    pub fn estimate_bytes(elements: &[(f64, Bytes)]) -> usize {
        elements
            .iter()
            .map(|(_, m)| 8 + varint_len(m.len()) + m.len())
            .sum()
    }
}

pub struct PackedZSetIter<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Iterator for PackedZSetIter<'a> {
    type Item = (OrderedScore, &'a [u8]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.buf.len() {
            return None;
        }
        let (score, m, next) = decode_entry(self.buf, self.pos);
        self.pos = next;
        Some((OrderedScore(score), m))
    }
}

pub struct PackedZSetRevIter<'a> {
    buf: &'a [u8],
    offsets: SmallVec<[usize; 64]>,
}

impl<'a> Iterator for PackedZSetRevIter<'a> {
    type Item = (OrderedScore, &'a [u8]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let pos = self.offsets.pop()?;
        let (score, m, _) = decode_entry(self.buf, pos);
        Some((OrderedScore(score), m))
    }
}

impl PartialEq for PackedZSet {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        self.iter().eq(other.iter())
    }
}

impl Eq for PackedZSet {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_packed_zset_basic_order_and_updates() {
        let mut z = PackedZSet::new();
        z.insert(2.0, b"b");
        z.insert(1.0, b"a");
        z.insert(2.0, b"aa");
        z.insert(3.0, b"c");

        assert_eq!(z.len(), 4);
        assert_eq!(z.get_score(b"a"), Some(1.0));
        assert_eq!(z.get_score(b"aa"), Some(2.0));
        assert_eq!(z.get_score(b"missing"), None);

        let items: Vec<(f64, Vec<u8>)> = z.iter().map(|(s, m)| (s.0, m.to_vec())).collect();
        assert_eq!(
            items,
            vec![
                (1.0, b"a".to_vec()),
                (2.0, b"aa".to_vec()),
                (2.0, b"b".to_vec()),
                (3.0, b"c".to_vec()),
            ]
        );

        let rev: Vec<(f64, Vec<u8>)> = z.iter_rev().map(|(s, m)| (s.0, m.to_vec())).collect();
        assert_eq!(
            rev,
            vec![
                (3.0, b"c".to_vec()),
                (2.0, b"b".to_vec()),
                (2.0, b"aa".to_vec()),
                (1.0, b"a".to_vec()),
            ]
        );

        // In-place update keeping same rank
        z.insert(0.5, b"a");
        assert_eq!(z.rank(b"a", false), Some(0));
        assert_eq!(z.get_score(b"a"), Some(0.5));

        // Update moving rank to end
        z.insert(10.0, b"a");
        assert_eq!(z.rank(b"a", false), Some(3));
        assert_eq!(z.rank(b"a", true), Some(0));
        assert_eq!(
            z.nth(3).map(|(s, m)| (s.0, m)),
            Some((10.0, b"a".as_slice()))
        );

        assert_eq!(z.pop_first(), Some((Bytes::from_static(b"aa"), 2.0)));
        assert_eq!(z.pop_last(), Some((Bytes::from_static(b"a"), 10.0)));
        assert_eq!(z.remove(b"b"), Some(2.0));
        assert_eq!(z.len(), 1);
    }

    #[test]
    fn test_packed_zset_long_member_varint_and_density() {
        let mut z = PackedZSet::new();
        let big = vec![b'x'; 200];
        z.insert(1.5, &big);
        assert_eq!(z.get_score(&big), Some(1.5));
        assert_eq!(z.remove(&big), Some(1.5));
        assert!(z.is_empty());

        // 20 members x 16 bytes each should fit in <= 512 bytes
        let mut z2 = PackedZSet::with_capacity_bytes(20 * 25);
        for i in 0..20 {
            let m = format!("member_{:09}", i);
            z2.insert(i as f64 * 1.5, m.as_bytes());
        }
        assert_eq!(z2.len(), 20);
        assert!(
            z2.heap_bytes() <= 512,
            "expected <= 512 B for 20x16B zset, got {}",
            z2.heap_bytes()
        );
    }
}
