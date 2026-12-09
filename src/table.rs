use crate::errors;
use bytes::Bytes;
use fxhash::hash64;
use hashbrown::HashMap;
use std::sync::atomic;

pub type RudisHashMap = crate::packedhash::PackedHash;

/// The `INFO keysizes` fields, in Redis's order, indexed as
/// [`RudisTable::keysizes_histogram`] returns them.
pub const KEYSIZES_TYPES: [&str; 6] = [
    "distrib_strings_sizes",
    "distrib_lists_items",
    "distrib_sets_items",
    "distrib_zsets_items",
    "distrib_hashes_items",
    "distrib_streams_items",
];
use crate::compact::{CompactKey, CompactStr};
use crate::resp::Command;
use std::time::{Duration, Instant, UNIX_EPOCH};

mod bitmap;
mod hash;
mod hyperloglog;
mod list;
mod set;
mod stream;
mod string;
mod zset;

pub const GROUP_SIZE: usize = 16;
pub const EMPTY: u8 = 0xFF;
pub const DELETED: u8 = 0xFE;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OrderedScore(pub f64);

impl Eq for OrderedScore {}

impl PartialOrd for OrderedScore {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedScore {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZAddFlags {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
    pub incr: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LexBound {
    UnboundedMin,
    UnboundedMax,
    Inclusive(Bytes),
    Exclusive(Bytes),
}

impl LexBound {
    pub fn matches(&self, val: &[u8], is_min: bool) -> bool {
        match self {
            LexBound::UnboundedMin => is_min,
            LexBound::UnboundedMax => !is_min,
            LexBound::Inclusive(b) => {
                if is_min {
                    val >= b.as_ref()
                } else {
                    val <= b.as_ref()
                }
            }
            LexBound::Exclusive(b) => {
                if is_min {
                    val > b.as_ref()
                } else {
                    val < b.as_ref()
                }
            }
        }
    }
}

pub fn parse_lex_bound(s: &[u8]) -> Result<LexBound, &'static str> {
    if s.is_empty() {
        return Err("min or max not valid string range item");
    }
    if s == b"-" {
        Ok(LexBound::UnboundedMin)
    } else if s == b"+" {
        Ok(LexBound::UnboundedMax)
    } else if s[0] == b'[' {
        Ok(LexBound::Inclusive(Bytes::copy_from_slice(&s[1..])))
    } else if s[0] == b'(' {
        Ok(LexBound::Exclusive(Bytes::copy_from_slice(&s[1..])))
    } else {
        Err("min or max not valid string range item")
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ZRangeOpts {
    pub start: i64,
    pub stop: i64,
    pub min_score: f64,
    pub min_inc: bool,
    pub max_score: f64,
    pub max_inc: bool,
    pub by_score: bool,
    pub by_lex: bool,
    pub lex_bounds: Option<Box<(LexBound, LexBound)>>,
    pub rev: bool,
    pub with_scores: bool,
    pub offset: usize,
    pub count: Option<usize>,
}

impl Default for ZRangeOpts {
    fn default() -> Self {
        Self {
            start: 0,
            stop: 0,
            min_score: 0.0,
            min_inc: true,
            max_score: 0.0,
            max_inc: true,
            by_score: false,
            by_lex: false,
            lex_bounds: None,
            rev: false,
            with_scores: false,
            offset: 0,
            count: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Aggregate {
    #[default]
    Sum,
    Min,
    Max,
    Count,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListDirection {
    Left,
    Right,
}

const SMALL_ZSET_LIMIT: usize = 128;
/// Maximum byte length of a single member kept in `PackedZSet` (matches Redis/Valkey
/// `zset-max-listpack-value = 64`). Larger members promote to `ZIndex` so updates
/// never memmove large blobs across the packed buffer.
const SMALL_ZSET_MAX_VALUE: usize = 64;

#[derive(Clone, Debug)]
pub enum RudisZSet {
    Small(crate::packedzset::PackedZSet),
    /// Each member stored once; see [`crate::zindex`]. Boxed so `RudisZSet::Small`
    /// stays 32 bytes instead of paying `size_of::<ZIndex>()` (~256 B) per small ZSet.
    Full(Box<crate::zindex::ZIndex>),
}

impl Default for RudisZSet {
    fn default() -> Self {
        Self::new()
    }
}

impl RudisZSet {
    pub fn new() -> Self {
        RudisZSet::Small(crate::packedzset::PackedZSet::new())
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            RudisZSet::Small(v) => v.len(),
            RudisZSet::Full(z) => z.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn get_score(&self, member: &[u8]) -> Option<f64> {
        match self {
            RudisZSet::Small(v) => v.get_score(member),
            RudisZSet::Full(z) => z.get(member),
        }
    }

    pub fn insert(&mut self, score: f64, member: Bytes) {
        match self {
            RudisZSet::Small(v) => {
                if member.len() > SMALL_ZSET_MAX_VALUE {
                    let mut z = crate::zindex::ZIndex::with_capacity(v.len() + 1);
                    for (s, m) in v.iter() {
                        z.insert(m, s.0);
                    }
                    z.insert(&member, score);
                    *self = RudisZSet::Full(Box::new(z));
                    return;
                }
                v.insert(score, &member);
                if v.len() > SMALL_ZSET_LIMIT {
                    let mut z = crate::zindex::ZIndex::with_capacity(v.len());
                    for (s, m) in v.iter() {
                        z.insert(m, s.0);
                    }
                    *self = RudisZSet::Full(Box::new(z));
                }
            }
            RudisZSet::Full(z) => {
                z.insert(&member, score);
            }
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> Option<f64> {
        match self {
            RudisZSet::Small(v) => v.remove(member),
            RudisZSet::Full(z) => z.remove(member),
        }
    }

    pub fn rank(&self, member: &[u8], rev: bool) -> Option<usize> {
        match self {
            RudisZSet::Small(v) => v.rank(member, rev),
            RudisZSet::Full(z) => {
                let r = z.rank(member)?;
                Some(if rev { z.len() - 1 - r } else { r })
            }
        }
    }

    pub fn count(&self, min: f64, min_inc: bool, max: f64, max_inc: bool) -> usize {
        match self {
            RudisZSet::Small(v) => v
                .iter()
                .filter(|(OrderedScore(s), _)| {
                    let ge_min = if min_inc { *s >= min } else { *s > min };
                    let le_max = if max_inc { *s <= max } else { *s < max };
                    ge_min && le_max
                })
                .count(),
            RudisZSet::Full(tree) => tree
                .iter()
                .filter(|(OrderedScore(s), _)| {
                    let ge_min = if min_inc { *s >= min } else { *s > min };
                    let le_max = if max_inc { *s <= max } else { *s < max };
                    ge_min && le_max
                })
                .count(),
        }
    }

    pub fn range(&self, opts: &ZRangeOpts) -> Vec<(Bytes, f64)> {
        let n = self.len();
        if n == 0 {
            return Vec::new();
        }

        if opts.by_lex {
            if opts.offset == usize::MAX {
                return Vec::new();
            }
            let (min_lex, max_lex) = match opts.lex_bounds.as_deref() {
                Some((min, max)) => (min, max),
                None => (&LexBound::UnboundedMin, &LexBound::UnboundedMax),
            };
            let filter_fn = |m: &[u8]| min_lex.matches(m, true) && max_lex.matches(m, false);
            if opts.rev {
                let items: Vec<(Bytes, f64)> = match self {
                    RudisZSet::Small(v) => v
                        .iter()
                        .filter(|(_, m)| filter_fn(m))
                        .map(|(s, m)| (Bytes::copy_from_slice(m), s.0))
                        .collect(),
                    RudisZSet::Full(tree) => tree
                        .iter()
                        .filter(|(_, m)| filter_fn(m))
                        .map(|(s, m)| (Bytes::copy_from_slice(m), s.0))
                        .collect(),
                };
                let skipped = items.into_iter().rev().skip(opts.offset);
                if let Some(c) = opts.count {
                    skipped.take(c).collect()
                } else {
                    skipped.collect()
                }
            } else {
                let items: Box<dyn Iterator<Item = (Bytes, f64)>> = match self {
                    RudisZSet::Small(v) => Box::new(
                        v.iter()
                            .filter(|(_, m)| filter_fn(m))
                            .map(|(s, m)| (Bytes::copy_from_slice(m), s.0)),
                    ),
                    RudisZSet::Full(tree) => Box::new(
                        tree.iter()
                            .filter(|(_, m)| filter_fn(m))
                            .map(|(s, m)| (Bytes::copy_from_slice(m), s.0)),
                    ),
                };
                let skipped = items.skip(opts.offset);
                if let Some(c) = opts.count {
                    skipped.take(c).collect()
                } else {
                    skipped.collect()
                }
            }
        } else if opts.by_score {
            if opts.offset == usize::MAX {
                return Vec::new();
            }
            let min = opts.min_score;
            let min_inc = opts.min_inc;
            let max = opts.max_score;
            let max_inc = opts.max_inc;
            let in_range = move |s: f64| {
                let ge_min = if min_inc { s >= min } else { s > min };
                let le_max = if max_inc { s <= max } else { s < max };
                ge_min && le_max
            };

            let get_items: Box<dyn Iterator<Item = (f64, &[u8])>> = match self {
                RudisZSet::Small(v) => Box::new(
                    v.iter()
                        .map(|(s, m)| (s.0, m))
                        .filter(move |(s, _)| in_range(*s)),
                ),
                RudisZSet::Full(tree) => Box::new(
                    tree.iter_from_score(min)
                        .map(|(s, m)| (s.0, m))
                        .take_while(move |(s, _)| if max_inc { *s <= max } else { *s < max })
                        .filter(move |(s, _)| in_range(*s)),
                ),
            };

            let to_owned = |(s, m): (f64, &[u8])| (Bytes::copy_from_slice(m), s);
            if opts.rev {
                let rev_items: Vec<_> = get_items.collect();
                let skipped = rev_items.into_iter().rev().skip(opts.offset);
                if let Some(c) = opts.count {
                    skipped.take(c).map(to_owned).collect()
                } else {
                    skipped.map(to_owned).collect()
                }
            } else {
                let skipped = get_items.skip(opts.offset);
                if let Some(c) = opts.count {
                    skipped.take(c).map(to_owned).collect()
                } else {
                    skipped.map(to_owned).collect()
                }
            }
        } else {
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
                return Vec::new();
            }
            let start_u = start.max(0) as usize;
            let stop_u = (stop.min(n_i - 1) as usize).max(start_u);
            let limit = stop_u - start_u + 1;

            match self {
                RudisZSet::Small(v) => {
                    if opts.rev {
                        v.iter_rev()
                            .skip(start_u)
                            .take(limit)
                            .map(|(OrderedScore(s), m)| (Bytes::copy_from_slice(m), s))
                            .collect()
                    } else {
                        v.iter()
                            .skip(start_u)
                            .take(limit)
                            .map(|(OrderedScore(s), m)| (Bytes::copy_from_slice(m), s))
                            .collect()
                    }
                }
                RudisZSet::Full(tree) => {
                    if opts.rev {
                        tree.iter()
                            .rev()
                            .skip(start_u)
                            .take(limit)
                            .map(|(OrderedScore(s), m)| (Bytes::copy_from_slice(m), s))
                            .collect()
                    } else {
                        tree.iter()
                            .skip(start_u)
                            .take(limit)
                            .map(|(OrderedScore(s), m)| (Bytes::copy_from_slice(m), s))
                            .collect()
                    }
                }
            }
        }
    }

    pub fn pop_min(&mut self, count: usize) -> Vec<(Bytes, f64)> {
        let n = count.min(self.len());
        let mut popped = Vec::with_capacity(n);
        match self {
            RudisZSet::Small(v) => {
                for _ in 0..n {
                    if let Some(pair) = v.pop_first() {
                        popped.push(pair);
                    }
                }
            }
            RudisZSet::Full(z) => {
                for _ in 0..n {
                    if let Some((OrderedScore(s), m)) = z.pop_first() {
                        popped.push((m, s));
                    }
                }
            }
        }
        popped
    }

    pub fn pop_max(&mut self, count: usize) -> Vec<(Bytes, f64)> {
        let n = count.min(self.len());
        let mut popped = Vec::with_capacity(n);
        match self {
            RudisZSet::Small(v) => {
                for _ in 0..n {
                    if let Some(pair) = v.pop_last() {
                        popped.push(pair);
                    }
                }
            }
            RudisZSet::Full(z) => {
                for _ in 0..n {
                    if let Some((OrderedScore(s), m)) = z.pop_last() {
                        popped.push((m, s));
                    }
                }
            }
        }
        popped
    }

    pub fn for_each<F: FnMut(&[u8], f64)>(&self, mut f: F) {
        match self {
            RudisZSet::Small(v) => {
                for (OrderedScore(s), m) in v.iter() {
                    f(m, s);
                }
            }
            RudisZSet::Full(z) => {
                for (OrderedScore(s), m) in z.iter() {
                    f(m, s);
                }
            }
        }
    }

    pub fn to_vec(&self) -> Vec<(Bytes, f64)> {
        match self {
            RudisZSet::Small(v) => v
                .iter()
                .map(|(OrderedScore(s), m)| (Bytes::copy_from_slice(m), s))
                .collect(),
            RudisZSet::Full(tree) => tree
                .iter()
                .map(|(OrderedScore(s), m)| (Bytes::copy_from_slice(m), s))
                .collect(),
        }
    }

    pub fn rem_range_by_rank(&mut self, start: i64, stop: i64) -> usize {
        let n = self.len() as i64;
        if n == 0 {
            return 0;
        }
        let mut s = start;
        let mut e = stop;
        if s < 0 {
            s = (n + s).max(0);
        }
        if e < 0 {
            e += n;
        }
        if s > e || s >= n {
            return 0;
        }
        let start_u = s.max(0) as usize;
        let stop_u = (e.min(n - 1) as usize).max(start_u);
        let to_remove: Vec<CompactKey> = match self {
            RudisZSet::Small(v) => v
                .iter()
                .skip(start_u)
                .take(stop_u - start_u + 1)
                .map(|(_, m)| CompactKey::new(m))
                .collect(),
            RudisZSet::Full(tree) => tree
                .iter()
                .skip(start_u)
                .take(stop_u - start_u + 1)
                .map(|(_, m)| CompactKey::new(m))
                .collect(),
        };
        let count = to_remove.len();
        for m in &to_remove {
            self.remove(m);
        }
        count
    }

    pub fn rem_range_by_score(
        &mut self,
        min: f64,
        min_inc: bool,
        max: f64,
        max_inc: bool,
    ) -> usize {
        let to_remove: Vec<CompactKey> = match self {
            RudisZSet::Small(v) => v
                .iter()
                .filter(|(OrderedScore(s), _)| {
                    let ge = if min_inc { *s >= min } else { *s > min };
                    let le = if max_inc { *s <= max } else { *s < max };
                    ge && le
                })
                .map(|(_, m)| CompactKey::new(m))
                .collect(),
            RudisZSet::Full(tree) => tree
                .iter()
                .filter(|(OrderedScore(s), _)| {
                    let ge = if min_inc { *s >= min } else { *s > min };
                    let le = if max_inc { *s <= max } else { *s < max };
                    ge && le
                })
                .map(|(_, m)| CompactKey::new(m))
                .collect(),
        };
        let count = to_remove.len();
        for m in &to_remove {
            self.remove(m);
        }
        count
    }

    pub fn rem_range_by_lex(&mut self, min: &LexBound, max: &LexBound) -> usize {
        let to_remove: Vec<CompactKey> = match self {
            RudisZSet::Small(v) => v
                .iter()
                .filter(|(_, m)| min.matches(m, true) && max.matches(m, false))
                .map(|(_, m)| CompactKey::new(m))
                .collect(),
            RudisZSet::Full(tree) => tree
                .iter()
                .filter(|(_, m)| min.matches(m.as_ref(), true) && max.matches(m.as_ref(), false))
                .map(|(_, m)| CompactKey::new(m))
                .collect(),
        };
        let count = to_remove.len();
        for m in &to_remove {
            self.remove(m);
        }
        count
    }

    pub fn lex_count(&self, min: &LexBound, max: &LexBound) -> usize {
        match self {
            RudisZSet::Small(v) => v
                .iter()
                .filter(|(_, m)| min.matches(m, true) && max.matches(m, false))
                .count(),
            RudisZSet::Full(tree) => tree
                .iter()
                .filter(|(_, m)| min.matches(m.as_ref(), true) && max.matches(m.as_ref(), false))
                .count(),
        }
    }
}

impl PartialEq for RudisZSet {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        match (self, other) {
            (RudisZSet::Small(a), RudisZSet::Small(b)) => a == b,
            _ => {
                let mut a_items: Vec<(OrderedScore, CompactKey)> = Vec::with_capacity(self.len());
                self.for_each(|m, s| a_items.push((OrderedScore(s), CompactKey::new(m))));
                a_items.sort();
                let mut b_items: Vec<(OrderedScore, CompactKey)> = Vec::with_capacity(other.len());
                other.for_each(|m, s| b_items.push((OrderedScore(s), CompactKey::new(m))));
                b_items.sort();
                a_items == b_items
            }
        }
    }
}

impl Eq for RudisZSet {}

const SMALL_SET_LIMIT: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SmallSetEntry {
    pub hash: u64,
    pub member: CompactKey,
}

#[derive(Clone, Debug)]
pub enum RudisSet {
    Small(Vec<SmallSetEntry>),
    /// Members packed in an arena; see [`crate::packedset`]. Boxed so small sets
    /// stay 24 bytes instead of paying `size_of::<PackedSet>()`.
    Full(Box<crate::packedset::PackedSet>),
}

impl Default for RudisSet {
    fn default() -> Self {
        Self::new()
    }
}

pub enum RudisSetIter<'a> {
    Small(std::slice::Iter<'a, SmallSetEntry>),
    Full(crate::packedset::PackedSetIter<'a>),
}

impl<'a> Iterator for RudisSetIter<'a> {
    type Item = &'a [u8];
    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            RudisSetIter::Small(it) => it.next().map(|e| e.member.as_slice()),
            RudisSetIter::Full(it) => it.next(),
        }
    }

    #[inline(always)]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            RudisSetIter::Small(it) => it.size_hint(),
            RudisSetIter::Full(it) => it.size_hint(),
        }
    }
}

impl<'a> ExactSizeIterator for RudisSetIter<'a> {}

impl<'a> IntoIterator for &'a RudisSet {
    type Item = &'a [u8];
    type IntoIter = RudisSetIter<'a>;
    #[inline(always)]
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl RudisSet {
    #[inline(always)]
    pub fn new() -> Self {
        RudisSet::Small(Vec::new())
    }

    #[inline(always)]
    pub fn with_capacity(cap: usize) -> Self {
        if cap <= SMALL_SET_LIMIT {
            RudisSet::Small(Vec::with_capacity(cap))
        } else {
            RudisSet::Full(Box::new(crate::packedset::PackedSet::with_capacity(cap)))
        }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        match self {
            RudisSet::Small(v) => v.len(),
            RudisSet::Full(s) => s.len(),
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        match self {
            RudisSet::Small(v) => v.is_empty(),
            RudisSet::Full(s) => s.is_empty(),
        }
    }

    #[inline(always)]
    pub fn contains(&self, member: &[u8]) -> bool {
        let m_hash = hash64(member);
        self.contains_with_hash(member, m_hash)
    }

    #[inline(always)]
    pub fn contains_with_hash(&self, member: &[u8], m_hash: u64) -> bool {
        match self {
            RudisSet::Small(v) => {
                let m_len = member.len();
                match v.len() {
                    0 => false,
                    1 => {
                        v[0].hash == m_hash
                            && v[0].member.len() == m_len
                            && v[0].member.as_ref() == member
                    }
                    _ => {
                        for m in v {
                            if m.hash == m_hash
                                && m.member.len() == m_len
                                && m.member.as_ref() == member
                            {
                                return true;
                            }
                        }
                        false
                    }
                }
            }
            RudisSet::Full(s) => s.contains_with_hash(member, m_hash),
        }
    }

    pub fn insert(&mut self, member: Bytes) -> bool {
        match self {
            RudisSet::Small(v) => {
                let m_bytes = member.as_ref();
                let m_hash = hash64(m_bytes);
                let m_len = m_bytes.len();
                for m in v.iter() {
                    if m.hash == m_hash && m.member.len() == m_len && m.member.as_ref() == m_bytes {
                        return false;
                    }
                }
                v.push(SmallSetEntry {
                    hash: m_hash,
                    member: CompactKey::new(m_bytes),
                });
                if v.len() > SMALL_SET_LIMIT {
                    let mut set = crate::packedset::PackedSet::with_capacity(v.len());
                    for m in v.drain(..) {
                        set.insert(m.member.as_slice());
                    }
                    *self = RudisSet::Full(Box::new(set));
                }
                true
            }
            RudisSet::Full(s) => s.insert(&member),
        }
    }

    pub fn insert_slice(&mut self, member: &Bytes) -> bool {
        match self {
            RudisSet::Small(v) => {
                let m_bytes = member.as_ref();
                let m_hash = hash64(m_bytes);
                let m_len = m_bytes.len();
                for m in v.iter() {
                    if m.hash == m_hash && m.member.len() == m_len && m.member.as_ref() == m_bytes {
                        return false;
                    }
                }
                v.push(SmallSetEntry {
                    hash: m_hash,
                    member: CompactKey::new(m_bytes),
                });
                if v.len() > SMALL_SET_LIMIT {
                    let mut set = crate::packedset::PackedSet::with_capacity(v.len());
                    for m in v.drain(..) {
                        set.insert(m.member.as_slice());
                    }
                    *self = RudisSet::Full(Box::new(set));
                }
                true
            }
            RudisSet::Full(s) => s.insert(member),
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self {
            RudisSet::Small(v) => {
                let m_hash = hash64(member);
                let m_len = member.len();
                if let Some(pos) = v.iter().position(|m| {
                    m.hash == m_hash && m.member.len() == m_len && m.member.as_ref() == member
                }) {
                    v.swap_remove(pos);
                    true
                } else {
                    false
                }
            }
            RudisSet::Full(s) => s.remove(member),
        }
    }

    pub fn to_vec(&self) -> Vec<Bytes> {
        match self {
            RudisSet::Small(v) => v.iter().map(|e| e.member.to_bytes()).collect(),
            RudisSet::Full(s) => s.iter().map(Bytes::copy_from_slice).collect(),
        }
    }

    pub fn pop(&mut self) -> Option<Bytes> {
        match self {
            RudisSet::Small(v) => v.pop().map(|e| Bytes::from(e.member)),
            RudisSet::Full(s) => s.pop(),
        }
    }

    #[inline(always)]
    pub fn iter(&self) -> RudisSetIter<'_> {
        match self {
            RudisSet::Small(v) => RudisSetIter::Small(v.iter()),
            RudisSet::Full(s) => RudisSetIter::Full(s.iter()),
        }
    }
}

impl PartialEq for RudisSet {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        match (self, other) {
            (RudisSet::Small(a), RudisSet::Small(b)) => a
                .iter()
                .all(|m| b.iter().any(|x| x.hash == m.hash && x.member == m.member)),
            (RudisSet::Full(a), RudisSet::Full(b)) => a == b,
            _ => {
                for m in self {
                    if !other.contains(m) {
                        return false;
                    }
                }
                true
            }
        }
    }
}

impl Eq for RudisSet {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub fn new(ms: u64, seq: u64) -> Self {
        Self { ms, seq }
    }
}

impl std::fmt::Display for StreamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

impl StreamId {
    pub fn parse_exact(s: &str) -> Result<Self, &'static str> {
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() == 1 {
            let ms: u64 = parts[0]
                .parse()
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            return Ok(Self { ms, seq: 0 });
        }
        if parts.len() != 2 {
            return Err("Invalid stream ID specified as stream command argument");
        }
        let ms: u64 = parts[0]
            .parse()
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let seq: u64 = parts[1]
            .parse()
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        Ok(Self { ms, seq })
    }

    pub fn parse(s: &str) -> Result<Self, &'static str> {
        if s == "0" || s == "0-0" {
            return Ok(Self::new(0, 0));
        }
        if let Some((ms_s, seq_s)) = s.split_once('-') {
            let ms: u64 = ms_s
                .parse()
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            let seq: u64 = seq_s
                .parse()
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            Ok(Self::new(ms, seq))
        } else {
            let ms: u64 = s
                .parse()
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            Ok(Self::new(ms, 0))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamAddId {
    Auto,
    AutoSeq(u64),
    Explicit(StreamId),
}

impl StreamAddId {
    pub fn parse(s: &str) -> Result<Self, &'static str> {
        if s == "*" {
            return Ok(StreamAddId::Auto);
        }
        if let Some((ms_str, seq_str)) = s.split_once('-') {
            let ms: u64 = ms_str
                .parse()
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            if seq_str == "*" {
                return Ok(StreamAddId::AutoSeq(ms));
            }
            let seq: u64 = seq_str
                .parse()
                .map_err(|_| "Invalid stream ID specified as stream command argument")?;
            return Ok(StreamAddId::Explicit(StreamId::new(ms, seq)));
        } else if let Ok(ms) = s.parse::<u64>() {
            return Ok(StreamAddId::Explicit(StreamId::new(ms, 0)));
        }
        Err("Invalid stream ID specified as stream command argument")
    }
}

pub fn parse_range_bound(
    s: &str,
    is_start: bool,
) -> Result<std::ops::Bound<StreamId>, &'static str> {
    if s == "-" {
        return Ok(std::ops::Bound::Unbounded);
    }
    if s == "+" {
        return Ok(std::ops::Bound::Unbounded);
    }
    let (s_trim, exclusive) = if let Some(stripped) = s.strip_prefix('(') {
        (stripped, true)
    } else {
        (s, false)
    };
    let id = if let Some((ms_str, seq_str)) = s_trim.split_once('-') {
        let ms: u64 = ms_str
            .parse()
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let seq: u64 = seq_str
            .parse()
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        StreamId::new(ms, seq)
    } else {
        let ms: u64 = s_trim
            .parse()
            .map_err(|_| "Invalid stream ID specified as stream command argument")?;
        let seq = if is_start { 0 } else { u64::MAX };
        StreamId::new(ms, seq)
    };
    if exclusive {
        if is_start {
            if id.ms == u64::MAX && id.seq == u64::MAX {
                return Err("ERR invalid start ID for the interval");
            }
        } else {
            if id.ms == 0 && id.seq == 0 {
                return Err("ERR invalid end ID for the interval");
            }
        }
        Ok(std::ops::Bound::Excluded(id))
    } else {
        Ok(std::ops::Bound::Included(id))
    }
}

pub fn is_stream_range_empty(
    start: &std::ops::Bound<StreamId>,
    end: &std::ops::Bound<StreamId>,
) -> bool {
    match (start, end) {
        (std::ops::Bound::Included(s), std::ops::Bound::Included(e)) => s > e,
        (std::ops::Bound::Included(s), std::ops::Bound::Excluded(e)) => s >= e,
        (std::ops::Bound::Excluded(s), std::ops::Bound::Included(e)) => s >= e,
        (std::ops::Bound::Excluded(s), std::ops::Bound::Excluded(e)) => s >= e,
        _ => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum StreamTrimStrategy {
    KeepRef = 0,
    DelRef = 1,
    Acked = 2,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamIdmpOption {
    Manual { producer: Bytes, iid: Bytes },
    Auto { producer: Bytes },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAddResult {
    Added(StreamId),
    Duplicate(StreamId),
    NoMkStream,
}

pub static STREAM_NODE_MAX_ENTRIES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(100);
pub static STREAM_IDMP_DURATION: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(100);
pub static STREAM_IDMP_MAXSIZE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(100);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdmpProducer {
    pub iids: HashMap<Bytes, (StreamId, u64)>,
    pub order: std::collections::VecDeque<Bytes>,
}

impl Default for IdmpProducer {
    fn default() -> Self {
        Self::new()
    }
}

impl IdmpProducer {
    pub fn new() -> Self {
        Self {
            iids: HashMap::new(),
            order: std::collections::VecDeque::new(),
        }
    }
}

pub fn compute_stream_auto_iid(fields: &[(Bytes, Bytes)]) -> Bytes {
    let mut sorted_fields = fields.to_vec();
    sorted_fields.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut buf = Vec::new();
    buf.extend_from_slice(b"AUTO:");
    for (k, v) in &sorted_fields {
        buf.extend_from_slice(&(k.len() as u32).to_be_bytes());
        buf.extend_from_slice(k);
        buf.extend_from_slice(&(v.len() as u32).to_be_bytes());
        buf.extend_from_slice(v);
    }
    Bytes::from(buf)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamPelEntry {
    pub consumer: Bytes,
    pub delivery_time_ms: u64,
    pub delivery_count: usize,
    pub nack_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamConsumer {
    pub name: Bytes,
    pub seen_time_ms: u64,
    pub active_time_ms: Option<u64>,
    pub pel: std::collections::BTreeMap<StreamId, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamGroup {
    pub name: Bytes,
    pub last_delivered_id: StreamId,
    pub entries_read: Option<u64>,
    pub consumers: HashMap<Bytes, StreamConsumer>,
    pub pel: std::collections::BTreeMap<StreamId, StreamPelEntry>,
    pub next_nack_seq: u64,
}

/// What an XCLAIM or XAUTOCLAIM did, for its reply and its propagation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamClaimOutcome {
    /// The claimed entries in claim order (fields are empty for JUSTID).
    pub claimed: Vec<(StreamId, Vec<(Bytes, Bytes)>)>,
    /// PEL entries dropped because their stream entry no longer exists.
    pub deleted: Vec<(StreamId, StreamPelEntry)>,
    pub consumer_created: bool,
    /// XCLAIM's LASTID raised the group's last-delivered-id.
    pub last_id_advanced: bool,
}

/// A consumer group's cursor and some of its PEL entries, read after a
/// command changed them so the change can be propagated as Redis does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamGroupSnapshot {
    pub last_delivered_id: StreamId,
    pub entries_read: Option<u64>,
    /// The requested PEL entries that exist and whose stream entry exists.
    pub pel: Vec<(StreamId, StreamPelEntry)>,
}

/// Tiered storage `val_type` tag for sealed immutable Stream / Kafka chunks.
pub const TIER_TYPE_STREAM_CHUNK: u8 = 9;

/// Metadata for an immutable Stream / Kafka log chunk offloaded to NVMe
/// (and optionally backed up to S3 object storage).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedStreamChunk {
    pub first_id: StreamId,
    pub last_id: StreamId,
    pub first_offset: u64,
    pub count: usize,
    pub raw_bytes: usize,
    pub ptr: TieredPointer,
    /// Optional S3 object key once asynchronously uploaded to S3.
    pub s3_key: Option<String>,
}

/// Encodes a slice of stream entries into a compact immutable chunk payload.
pub fn encode_stream_chunk(entries: &[(StreamId, Vec<(Bytes, Bytes)>)]) -> Vec<u8> {
    let mut cap = 4usize;
    for (_, fields) in entries {
        cap += 20;
        for (k, v) in fields {
            cap += 8 + k.len() + v.len();
        }
    }
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for (id, fields) in entries {
        out.extend_from_slice(&id.ms.to_le_bytes());
        out.extend_from_slice(&id.seq.to_le_bytes());
        out.extend_from_slice(&(fields.len() as u32).to_le_bytes());
        for (k, v) in fields {
            out.extend_from_slice(&(k.len() as u32).to_le_bytes());
            out.extend_from_slice(k);
            out.extend_from_slice(&(v.len() as u32).to_le_bytes());
            out.extend_from_slice(v);
        }
    }
    out
}

/// Decodes a sealed immutable stream chunk payload back into `(StreamId, fields)` pairs.
pub fn decode_stream_chunk(data: &[u8]) -> Result<Vec<(StreamId, Vec<(Bytes, Bytes)>)>, String> {
    if data.len() < 4 {
        return Err("truncated stream chunk header".to_string());
    }
    let count = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 20 > data.len() {
            return Err("truncated stream chunk entry header".to_string());
        }
        let ms = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
        let seq = u64::from_le_bytes(data[pos + 8..pos + 16].try_into().unwrap());
        let num_fields = u32::from_le_bytes(data[pos + 16..pos + 20].try_into().unwrap()) as usize;
        pos += 20;
        let mut fields = Vec::with_capacity(num_fields);
        for _ in 0..num_fields {
            if pos + 4 > data.len() {
                return Err("truncated stream chunk field key len".to_string());
            }
            let klen = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + klen + 4 > data.len() {
                return Err("truncated stream chunk field key/val len".to_string());
            }
            let k = Bytes::copy_from_slice(&data[pos..pos + klen]);
            pos += klen;
            let vlen = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + vlen > data.len() {
                return Err("truncated stream chunk field val".to_string());
            }
            let v = Bytes::copy_from_slice(&data[pos..pos + vlen]);
            pos += vlen;
            fields.push((k, v));
        }
        out.push((StreamId { ms, seq }, fields));
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RudisStream {
    pub entries: std::collections::BTreeMap<StreamId, Vec<(Bytes, Bytes)>>,
    pub last_id: StreamId,
    pub entries_added: u64,
    pub max_deleted_entry_id: StreamId,
    pub groups: HashMap<Bytes, StreamGroup>,
    pub idmp_duration: Option<u64>,
    pub idmp_maxsize: Option<usize>,
    pub idmp_producers: HashMap<Bytes, IdmpProducer>,
    pub iids_added: u64,
    pub iids_duplicates: u64,
    pub nodes: std::collections::VecDeque<Vec<StreamId>>,
    /// Immutable cold chunks offloaded to NVMe tiered storage (and optionally S3).
    pub sealed_chunks: Vec<SealedStreamChunk>,
    /// Total entries stored across `sealed_chunks`.
    pub sealed_entries_count: usize,
    /// Approximate in-memory byte size of active `entries` (triggers chunk sealing).
    pub active_bytes: usize,
}

impl Default for RudisStream {
    fn default() -> Self {
        Self::new()
    }
}

impl RudisStream {
    pub fn new() -> Self {
        Self {
            entries: std::collections::BTreeMap::new(),
            last_id: StreamId::default(),
            entries_added: 0,
            max_deleted_entry_id: StreamId::default(),
            groups: HashMap::new(),
            idmp_duration: None,
            idmp_maxsize: None,
            idmp_producers: HashMap::new(),
            iids_added: 0,
            iids_duplicates: 0,
            nodes: std::collections::VecDeque::new(),
            sealed_chunks: Vec::new(),
            sealed_entries_count: 0,
            active_bytes: 0,
        }
    }

    pub fn rebuild_nodes(&mut self) {
        let chunk_size = STREAM_NODE_MAX_ENTRIES
            .load(atomic::Ordering::Relaxed)
            .max(1);
        self.nodes.clear();
        let mut cur = Vec::new();
        for &id in self.entries.keys() {
            cur.push(id);
            if cur.len() >= chunk_size {
                self.nodes.push_back(std::mem::take(&mut cur));
            }
        }
        if !cur.is_empty() {
            self.nodes.push_back(cur);
        }
    }

    pub fn add_entry_to_nodes(&mut self, id: StreamId) {
        let chunk_size = STREAM_NODE_MAX_ENTRIES
            .load(atomic::Ordering::Relaxed)
            .max(1);
        if let Some(back) = self.nodes.back_mut()
            && back.len() < chunk_size
        {
            back.push(id);
            return;
        }
        self.nodes.push_back(vec![id]);
    }

    pub fn remove_entry_from_nodes(&mut self, id: &StreamId) {
        let mut empty_idx = None;
        for (idx, node) in self.nodes.iter_mut().enumerate() {
            if let Some(pos) = node.iter().position(|x| x == id) {
                node.remove(pos);
                if node.is_empty() {
                    empty_idx = Some(idx);
                }
                break;
            }
        }
        if let Some(idx) = empty_idx {
            self.nodes.remove(idx);
        }
    }

    pub fn estimate_distance_from_fields(
        entries_added: u64,
        entries_len: usize,
        last_id: StreamId,
        max_deleted_entry_id: StreamId,
        first_id: Option<StreamId>,
        id: &StreamId,
    ) -> Option<u64> {
        if entries_added == 0 {
            return Some(0);
        }
        if entries_len == 0 && id <= &last_id {
            return Some(entries_added);
        }
        let cmp_last = id.cmp(&last_id);
        if cmp_last == std::cmp::Ordering::Equal {
            return Some(entries_added);
        } else if cmp_last == std::cmp::Ordering::Greater {
            return None;
        }
        if let Some(fid) = first_id
            && (max_deleted_entry_id == StreamId::default() || max_deleted_entry_id < fid)
        {
            if id < &fid {
                return Some(entries_added.saturating_sub(entries_len as u64));
            } else if id == &fid {
                return Some(entries_added.saturating_sub(entries_len as u64) + 1);
            }
        }
        if *id != StreamId::default() && id < &max_deleted_entry_id {
            return None;
        }
        None
    }

    pub fn estimate_distance_from_first_ever_entry(&self, id: &StreamId) -> Option<u64> {
        Self::estimate_distance_from_fields(
            self.entries_added,
            self.entries.len(),
            self.last_id,
            self.max_deleted_entry_id,
            self.entries.keys().next().copied(),
            id,
        )
    }

    pub fn compute_cg_lag(&self, grp: &StreamGroup) -> Option<u64> {
        if self.entries_added == 0 {
            return Some(0);
        }
        let first_id = self.entries.keys().next().copied();
        let has_tombstones_ahead = !self.entries.is_empty()
            && self.max_deleted_entry_id != StreamId::default()
            && grp.last_delivered_id <= self.max_deleted_entry_id;

        if let Some(fid) = first_id
            && grp.last_delivered_id >= fid
            && let Some(er) = grp.entries_read
            && !has_tombstones_ahead
        {
            return Some(self.entries_added.saturating_sub(er));
        }

        if let Some(er) = self.estimate_distance_from_first_ever_entry(&grp.last_delivered_id) {
            return Some(self.entries_added.saturating_sub(er));
        }
        None
    }

    pub fn get_idmp_duration(&self) -> u64 {
        self.idmp_duration
            .unwrap_or_else(|| STREAM_IDMP_DURATION.load(atomic::Ordering::Relaxed))
    }

    pub fn get_idmp_maxsize(&self) -> usize {
        self.idmp_maxsize
            .unwrap_or_else(|| STREAM_IDMP_MAXSIZE.load(atomic::Ordering::Relaxed))
    }

    pub fn purge_expired_idmp(&mut self, now_ms: u64) {
        let duration_ms = self.get_idmp_duration().saturating_mul(1000);
        let mut empty_producers = Vec::new();
        for (pid, prod) in &mut self.idmp_producers {
            while let Some(front_iid) = prod.order.front() {
                if let Some((_, added_at)) = prod.iids.get(front_iid) {
                    if now_ms.saturating_sub(*added_at) > duration_ms {
                        let expired_iid = prod.order.pop_front().unwrap();
                        prod.iids.remove(&expired_iid);
                    } else {
                        break;
                    }
                } else {
                    prod.order.pop_front();
                }
            }
            if prod.iids.is_empty() {
                empty_producers.push(pid.clone());
            }
        }
        for pid in empty_producers {
            self.idmp_producers.remove(&pid);
        }
    }

    pub fn find_unexpired_idmp(
        &mut self,
        producer: &Bytes,
        iid: &Bytes,
        now_ms: u64,
    ) -> Option<StreamId> {
        self.purge_expired_idmp(now_ms);
        if let Some(prod) = self.idmp_producers.get(producer)
            && let Some((sid, added_at)) = prod.iids.get(iid)
        {
            let duration_ms = self.get_idmp_duration().saturating_mul(1000);
            if now_ms.saturating_sub(*added_at) <= duration_ms {
                return Some(*sid);
            }
        }
        None
    }

    pub fn record_idmp(&mut self, producer: Bytes, iid: Bytes, stream_id: StreamId, now_ms: u64) {
        self.purge_expired_idmp(now_ms);
        let maxsize = self.get_idmp_maxsize();
        let prod = self.idmp_producers.entry(producer).or_default();
        if let Some(val) = prod.iids.get_mut(&iid) {
            *val = (stream_id, now_ms);
        } else {
            if maxsize > 0 {
                while prod.order.len() >= maxsize {
                    if let Some(old_iid) = prod.order.pop_front() {
                        prod.iids.remove(&old_iid);
                    } else {
                        break;
                    }
                }
                prod.order.push_back(iid.clone());
                prod.iids.insert(iid, (stream_id, now_ms));
                self.iids_added += 1;
            }
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len() + self.sealed_entries_count
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.sealed_entries_count == 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TieredPointer {
    pub file_id: u32,
    pub offset: u64,
    pub length: u32,
    pub value_type: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RudisValue {
    String(crate::compact::CompactStr),
    Int(i64),
    SmallHash(crate::smallhash::SmallHash),
    Hash(Box<RudisHashMap>),
    List(Box<crate::packedlist::PackedList>),
    Set(Box<RudisSet>),
    ZSet(Box<RudisZSet>),
    HyperLogLog(Box<[u8; 16384]>),
    Stream(Box<RudisStream>),
    // Boxed so every variant fits beside `CompactStr`'s tag and the enum
    // stays 16 bytes; tiered/cooled values are cold, so the extra
    // allocation is off the hot path.
    Tiered(Box<TieredPointer>),
    Cooled(Box<CooledValue>),
}

/// A value kept in memory that also has a copy on disk at `ptr`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CooledValue {
    pub ptr: TieredPointer,
    pub val: RudisValue,
}

const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);

impl RudisValue {
    /// A string value (possibly cooled) that should be promoted to a shared
    /// buffer before being read; see [`CompactStr::make_shared`].
    #[inline(always)]
    pub fn string_needs_share(&self) -> bool {
        match self {
            RudisValue::String(s) => s.needs_share(),
            RudisValue::Cooled(cv) => {
                matches!(&cv.val, RudisValue::String(s) if s.needs_share())
            }
            _ => false,
        }
    }

    #[inline]
    pub fn share_string(&mut self) {
        match self {
            RudisValue::String(s) => s.make_shared(),
            RudisValue::Cooled(cv) => {
                if let RudisValue::String(s) = &mut cv.val {
                    s.make_shared();
                }
            }
            _ => {}
        }
    }

    /// Bytes this value adds to `used_memory` (`data_bytes`), beyond the
    /// table slot that holds it (slots are counted by `struct_bytes`).
    /// Unlike [`Self::approx_bytes`] (logical size, used for `MEMORY USAGE`
    /// and spill thresholds), inline strings and ints cost no heap here.
    pub fn mem_bytes(&self) -> usize {
        match self {
            RudisValue::String(b) => b.heap_bytes(),
            RudisValue::Int(_) => 0,
            RudisValue::Cooled(cv) => 24 + cv.val.mem_bytes(),
            other => other.approx_bytes(),
        }
    }

    /// Elements in a collection value (0 for strings and other scalars):
    /// the work [`Self::mem_bytes`] does to size it.
    pub fn collection_len(&self) -> usize {
        match self {
            RudisValue::SmallHash(h) => h.len(),
            RudisValue::Hash(h) => h.len(),
            RudisValue::List(l) => l.len(),
            RudisValue::Cooled(cv) => cv.val.collection_len(),
            _ => 0,
        }
    }

    pub fn approx_bytes(&self) -> usize {
        match self {
            RudisValue::String(b) => b.len(),
            RudisValue::Int(_) => 8,
            RudisValue::SmallHash(pairs) => pairs.iter().map(|(k, v)| k.len() + v.len() + 2).sum(),
            RudisValue::Hash(h) => h.iter().map(|(k, v)| k.len() + v.len() + 32).sum(),
            RudisValue::List(l) => l.iter().map(|b| b.len() + 16).sum(),
            RudisValue::Set(s) => s.len() * 32,
            RudisValue::ZSet(z) => match z.as_ref() {
                RudisZSet::Small(p) => p.heap_bytes() + 32,
                RudisZSet::Full(tree) => tree.len() * 48,
            },
            RudisValue::HyperLogLog(_) => 16384,
            RudisValue::Stream(s) => s.len() * 64,
            RudisValue::Tiered(_) => 24,
            RudisValue::Cooled(cv) => 24 + cv.val.approx_bytes(),
        }
    }

    pub fn encoding_str(&self) -> &'static str {
        match self {
            RudisValue::String(_) => "raw",
            RudisValue::Int(_) => "int",
            RudisValue::SmallHash(_) => "listpack",
            RudisValue::Hash(_) => "hashtable",
            RudisValue::List(l) => list_encoding(l),
            RudisValue::Set(_) => "hashtable",
            RudisValue::ZSet(_) => "skiplist",
            RudisValue::HyperLogLog(_) => "raw",
            RudisValue::Stream(_) => "stream",
            RudisValue::Tiered(ptr) => match ptr.value_type {
                0 => "raw",
                1 => "quicklist",
                2 => "hashtable",
                3 => "skiplist",
                4 => "hashtable",
                5 => "raw",
                6 => "stream",
                _ => "raw",
            },
            RudisValue::Cooled(cv) => cv.val.encoding_str(),
        }
    }
}

/// `OBJECT ENCODING` of a list, as Redis 7 switches it: `listpack` while
/// it fits `list-max-listpack-size` (positive: that many entries; -1..-5:
/// 4 KB..64 KB of listpack bytes, each entry taking its length plus about
/// two bytes of framing), `quicklist` beyond.
pub fn list_encoding(l: &crate::packedlist::PackedList) -> &'static str {
    let fill = crate::connection::LIST_MAX_LISTPACK_SIZE.load(atomic::Ordering::Relaxed);
    let fits = if fill >= 0 {
        // Redis also caps a positive fill at its 8 KB safety limit.
        l.len() <= fill as usize && listpack_bytes(l, 8192) <= 8192
    } else {
        let limit = 4096usize << ((-fill - 1).min(4) as u32);
        listpack_bytes(l, limit) <= limit
    };
    if fits { "listpack" } else { "quicklist" }
}

/// Approximate listpack size of `l`'s entries, counted up to just past
/// `cap` (no need to walk a long list).
fn listpack_bytes(l: &crate::packedlist::PackedList, cap: usize) -> usize {
    let mut bytes = 7; // header + end byte
    for e in l.iter() {
        bytes += e.len() + if e.len() < 64 { 2 } else { 3 };
        if bytes > cap {
            break;
        }
    }
    bytes
}

/// Smallest value (by `approx_bytes`) worth spilling to the tier.
pub const MIN_SPILL_VALUE_BYTES: usize = 64;

/// Per-entry bytes added to `data_bytes` on top of the key/value heap bytes.
///
/// The entry's table slot is already counted by `struct_bytes`, so this only
/// approximates allocator slack and bookkeeping. It must stay non-zero: the
/// eviction loop (`evict_local_until_under`) stops once `used_memory` drops
/// below target, and a fully inline key would otherwise free 0 accounted
/// bytes, making the loop evict everything.
pub const ENTRY_OVERHEAD: usize = 16;

/// Heap bytes used by a key or string value of `n` bytes: zero when it fits
/// inline in `CompactKey`/`CompactStr`.
#[inline(always)]
pub fn heap_len(n: usize) -> usize {
    if n <= crate::compact::INLINE_CAP {
        0
    } else {
        n
    }
}

/// Base for [`Expiry`]: a little before the first use, so deadlines slightly
/// in the past (e.g. restored already-expired keys) still round-trip.
///
/// Aligned to a whole wall-clock millisecond: keys stored with a
/// millisecond-precision deadline (see `CompactKey`) then sit on the same
/// grid as absolute `PXAT`/`PEXPIREAT` times, which round-trip exactly.
fn expiry_base() -> Instant {
    static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| {
        let now = crate::clock::now();
        let sub_ms = crate::clock::system_now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos() % 1_000_000);
        let back = Duration::from_secs(3600) + Duration::from_nanos(sub_ms as u64);
        now.checked_sub(back).unwrap_or(now)
    })
}

/// An `Option<Instant>` deadline packed into 8 bytes: nanoseconds since
/// [`expiry_base`] plus one, with 0 meaning "no expiry". `Option<Instant>`
/// takes 16 bytes, and this sits in every table slot. Deadlines before the
/// base clamp to it (they are expired either way); ordering is preserved.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Expiry(Option<std::num::NonZeroU64>);

impl Expiry {
    pub const NONE: Expiry = Expiry(None);

    #[inline(always)]
    pub fn get(self) -> Option<Instant> {
        self.0
            .map(|n| expiry_base() + Duration::from_nanos(n.get() - 1))
    }

    #[inline(always)]
    pub fn is_some(self) -> bool {
        self.0.is_some()
    }

    #[inline(always)]
    pub fn is_none(self) -> bool {
        self.0.is_none()
    }

    /// The packed representation (0 = no expiry), as stored in
    /// [`crate::compact::CompactKey`].
    #[inline(always)]
    pub fn to_raw(self) -> u64 {
        self.0.map_or(0, |n| n.get())
    }

    #[inline(always)]
    pub fn from_raw(raw: u64) -> Self {
        Expiry(std::num::NonZeroU64::new(raw))
    }
}

impl From<Option<Instant>> for Expiry {
    #[inline(always)]
    fn from(at: Option<Instant>) -> Self {
        Expiry(at.map(|at| {
            let nanos = at
                .saturating_duration_since(expiry_base())
                .as_nanos()
                .min(u64::MAX as u128 - 1) as u64;
            // nanos + 1 <= u64::MAX, so never zero.
            std::num::NonZeroU64::MIN.saturating_add(nanos)
        }))
    }
}

impl From<Instant> for Expiry {
    #[inline(always)]
    fn from(at: Instant) -> Self {
        Expiry::from(Some(at))
    }
}

/// A table entry. The expiry deadline lives in the key (see
/// [`crate::compact::CompactKey`]), so keys without a TTL don't pay for it;
/// use [`RudisEntry::expire_at`] / [`RudisEntry::set_expire_at`].
#[derive(Clone, Debug)]
pub struct RudisEntry {
    pub key: crate::compact::CompactKey,
    pub val: RudisValue,
}

const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);

impl RudisEntry {
    #[inline(always)]
    pub fn new(key: crate::compact::CompactKey, val: RudisValue, expire_at: Expiry) -> Self {
        let mut key = key;
        key.set_ttl(expire_at.to_raw());
        RudisEntry { key, val }
    }

    /// The key's expiry deadline, if it has one.
    #[inline(always)]
    pub fn expire_at(&self) -> Option<Instant> {
        Expiry::from_raw(self.key.ttl()).get()
    }

    #[inline(always)]
    pub fn set_expire_at(&mut self, at: Option<Instant>) {
        self.key.set_ttl(Expiry::from(at).to_raw());
    }

    /// Clears the expiry and returns the old deadline.
    #[inline(always)]
    pub fn take_expire_at(&mut self) -> Option<Instant> {
        let old = self.expire_at();
        self.key.set_ttl(0);
        old
    }

    /// If this entry holds a [`RudisValue::Cooled`], warms it back up to its
    /// in-memory [`RudisValue`] in place and returns its stale on-disk pointer.
    #[inline(always)]
    pub fn uncool(&mut self) -> Option<TieredPointer> {
        if matches!(self.val, RudisValue::Cooled(_)) {
            let (p, v) = match std::mem::replace(&mut self.val, RudisValue::Int(0)) {
                RudisValue::Cooled(cv) => {
                    let CooledValue { ptr, val } = *cv;
                    (ptr, val)
                }
                _ => unreachable!(),
            };
            self.val = v;
            Some(p)
        } else {
            None
        }
    }
}

#[inline(always)]
pub fn hash_key(key: &[u8]) -> u64 {
    hash64(key)
}

#[inline(always)]
/// The bits of `key`'s hash that pick its directory slot, lowest first
/// (see [`RudisFlatTable::segment_pattern`]).
pub fn key_dir_bits(key: &[u8]) -> u64 {
    mix_hash(hash_key(key)) >> SEG_SHIFT
}

/// Wall-clock time since the Unix epoch, to the nanosecond: the `now_unix`
/// of [`instant_to_unix_ms`] / [`unix_ms_to_instant`].
pub fn unix_now() -> Duration {
    crate::clock::system_now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// `at` as Unix milliseconds, given the same moment as `now` / `now_unix`;
/// a deadline already passed stays in the past (at least 1, 0 meaning none).
///
/// Rounded to the nearest millisecond, from nanoseconds: an absolute
/// millisecond deadline (HPEXPIREAT, an RDB load) stored through
/// [`unix_ms_to_instant`] comes back as the same millisecond. (Truncating
/// both clock samples to milliseconds lost up to 2 ms per round trip.)
pub fn instant_to_unix_ms(at: Instant, now: Instant, now_unix: Duration) -> u64 {
    let now_ns = now_unix.as_nanos();
    let ns = if at >= now {
        now_ns + at.duration_since(now).as_nanos()
    } else {
        now_ns.saturating_sub(now.duration_since(at).as_nanos())
    };
    let ms = ((ns + 500_000) / 1_000_000).min(u64::MAX as u128) as u64;
    if at >= now { ms } else { ms.max(1) }
}

/// The inverse of [`instant_to_unix_ms`]: a past Unix time maps to a past
/// instant (clamped where `Instant` cannot go back that far).
pub fn unix_ms_to_instant(unix_ms: u64, now: Instant, now_unix: Duration) -> Instant {
    let at = Duration::from_millis(unix_ms);
    match at.checked_sub(now_unix) {
        Some(ahead) => now + ahead,
        None => now.checked_sub(now_unix - at).unwrap_or(now),
    }
}

/// Mask of the low `depth` directory bits.
pub fn dir_bits_mask(depth: u8) -> u64 {
    if depth >= 64 {
        u64::MAX
    } else {
        (1u64 << depth) - 1
    }
}

fn mix_hash(mut h: u64) -> u64 {
    h ^= h >> 32;
    h = h.wrapping_mul(0xd6e8feb86659fd93);
    h ^= h >> 32;
    h
}

#[inline(always)]
pub fn fingerprint(hash: u64) -> u8 {
    (hash >> 57) as u8 & 0x7F
}

/// Bitmasks of the bytes in a 16-byte control group equal to `tag` and to
/// `EMPTY`. Written as plain loops: LLVM lowers each to one `pcmpeqb` +
/// `pmovmskb` pair on x86-64 (SSE2 is baseline), the same code the old
/// hand-written intrinsics produced, without raw-pointer loads.
#[inline(always)]
fn probe_group_match_or_empty(group: &[u8; GROUP_SIZE], tag: u8) -> (u16, u16) {
    let mut match_mask = 0u16;
    let mut empty_mask = 0u16;
    for (i, &b) in group.iter().enumerate() {
        match_mask |= ((b == tag) as u16) << i;
        empty_mask |= ((b == EMPTY) as u16) << i;
    }
    (match_mask, empty_mask)
}

/// Like [`probe_group_match_or_empty`], plus the `DELETED` bytes.
#[inline(always)]
fn probe_group_match_del_empty(group: &[u8; GROUP_SIZE], tag: u8) -> (u16, u16, u16) {
    let mut match_mask = 0u16;
    let mut del_mask = 0u16;
    let mut empty_mask = 0u16;
    for (i, &b) in group.iter().enumerate() {
        match_mask |= ((b == tag) as u16) << i;
        del_mask |= ((b == DELETED) as u16) << i;
        empty_mask |= ((b == EMPTY) as u16) << i;
    }
    (match_mask, del_mask, empty_mask)
}

const SEG_SHIFT: usize = 10;
const SEG_CAP: usize = 1 << SEG_SHIFT; // 1024 main SIMD slots per segment (~48KB, L1/L2 cache resident)
const STASH_CAP: usize = 4; // 4 DashTable-style overflow stash slots per segment
const GLOBAL_IDX_SHIFT: usize = 11;
const GLOBAL_IDX_MASK: usize = (1 << GLOBAL_IDX_SHIFT) - 1;
/// Buddy segments merge once their combined live entries are at most this
/// (a quarter of a segment, well below the 7/8 split point, so a merged
/// segment doesn't split again right away).
const MERGE_MAX_ITEMS: usize = SEG_CAP / 4;
/// `local_depth` marking a hole left by a merge (no directory entry points
/// to it).
const HOLE_DEPTH: u8 = u8::MAX;

/// Per-slot access clock: seconds, truncated to 16 bits. Idle times are
/// `lru_now().wrapping_sub(last)`, exact up to ~18.2 h; a key idle longer
/// wraps and reads as more recently used (Redis's 24-bit clock has the same
/// property at ~194 days). 2 B instead of 4 B per slot.
#[inline(always)]
pub fn lru_now() -> u16 {
    coarse_now_secs() as u16
}

/// Whether a `*-lfu` maxmemory policy is active. The 16-bit per-slot access
/// word then holds Redis-style LFU data instead of an LRU clock: the high
/// byte is the last decrement time in minutes (mod 256), the low byte a
/// logarithmic access counter. Keys keep the same 2 B either way.
pub static LFU_ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// `lfu-log-factor` (Redis default 10): higher makes the counter saturate later.
pub static LFU_LOG_FACTOR: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(10);
/// `lfu-decay-time` in minutes (Redis default 1): the counter loses one per
/// period without access. 0 never decays.
pub static LFU_DECAY_TIME: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1);
/// Counter of a new key (Redis `LFU_INIT_VAL`), so it isn't evicted at once.
pub const LFU_INIT_VAL: u8 = 5;

#[inline(always)]
fn lfu_minutes() -> u8 {
    (coarse_now_secs() / 60) as u8
}

/// The LFU counter of access word `word` after decay (Redis
/// `LFUDecrAndReturn`). Minutes wrap at 256, so a key idle longer than
/// ~4.3 h decays as if idle for the remainder (Redis's 16-bit minutes wrap
/// at ~45 days).
pub fn lfu_decayed_counter(word: u16) -> u8 {
    let (last, counter) = ((word >> 8) as u8, word as u8);
    let period = LFU_DECAY_TIME.load(atomic::Ordering::Relaxed);
    if period == 0 {
        return counter;
    }
    let periods = lfu_minutes().wrapping_sub(last) as u32 / period;
    counter.saturating_sub(periods.min(255) as u8)
}

/// Redis `LFULogIncr`: increments with probability 1 / ((c - INIT) * factor + 1).
fn lfu_log_incr(counter: u8) -> u8 {
    if counter == u8::MAX {
        return counter;
    }
    thread_local! {
        static RNG: std::cell::Cell<u64> = const { std::cell::Cell::new(0x9E37_79B9_7F4A_7C15) };
    }
    let r = RNG.with(|s| {
        let mut x = s.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.set(x);
        (x >> 11) as f64 / (1u64 << 53) as f64
    });
    let base = counter.saturating_sub(LFU_INIT_VAL) as f64;
    let factor = LFU_LOG_FACTOR.load(atomic::Ordering::Relaxed) as f64;
    if r < 1.0 / (base * factor + 1.0) {
        counter + 1
    } else {
        counter
    }
}

/// The access word a key gets when it is created.
#[inline(always)]
pub fn access_word_new() -> u16 {
    if LFU_ACTIVE.load(atomic::Ordering::Relaxed) {
        ((lfu_minutes() as u16) << 8) | LFU_INIT_VAL as u16
    } else {
        lru_now()
    }
}

/// The access word after the key is accessed (Redis `updateLFU` / LRU clock).
#[inline(always)]
pub fn access_word_touched(old: u16) -> u16 {
    if LFU_ACTIVE.load(atomic::Ordering::Relaxed) {
        let counter = lfu_log_incr(lfu_decayed_counter(old));
        ((lfu_minutes() as u16) << 8) | counter as u16
    } else {
        lru_now()
    }
}

/// Milliseconds on the coarse monotonic clock (a few ms resolution, a
/// vDSO read): for per-request timestamps that only need ~10 ms accuracy.
#[inline(always)]
pub fn coarse_now_ms() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable local; clock_gettime only writes into it.
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, &mut ts);
    }
    ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000
}

#[inline(always)]
pub fn coarse_now_secs() -> u32 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable local; clock_gettime only writes into it.
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, &mut ts);
    }
    ts.tv_sec as u32
}

/// Starts loading `r`'s cache line early. The probe's slot-index lookup
/// depends only on the hash, so touching it alongside the control group
/// overlaps what would otherwise be a second serial cache miss. A plain
/// load kept alive by `black_box` (safe; no `_mm_prefetch`/`unsafe`).
#[inline(always)]
fn prefetch_read<T: Copy>(r: &T) {
    std::hint::black_box(*r);
}

/// `slot_idx` value for a slot with no entry. Larger than any arena index
/// (a segment holds at most `SEG_CAP + STASH_CAP` entries), so
/// `entries.get(NO_ENTRY)` is `None`.
const NO_ENTRY: u16 = u16::MAX;

/// Fixed-size SwissTable segment with a 4-slot DashTable-style overflow stash,
/// managed by `RudisFlatTable`'s extendible hashing directory.
///
/// Slots only hold a control byte and a 2-byte index; the entries live in
/// the `entries` arena. Segments split
/// at 7/8 full, and with uniform hashing they all split together, so the
/// table is often only ~45-60% full: keeping empty slots at 3 B instead of a
/// full entry is what makes that cheap. `last_access` runs parallel to
/// `entries`. A delete leaves a hole (marked in the `holes` bitmap) that the
/// next insert reuses, so no entry moves and no per-entry back-pointer to its
/// slot is needed (2 B/key saved; the bitmap is 1 bit per arena entry). The
/// arena is compacted once less than half of it is live.
pub struct RawSegment {
    pub ctrl: Vec<u8>,
    /// Slot -> index into `entries`, or `NO_ENTRY`.
    slot_idx: Vec<u16>,
    entries: Vec<RudisEntry>,
    /// Access clock per entry (parallel to `entries`).
    last_access: Vec<u16>,
    /// Bit `i` set: `entries[i]` is a hole (a dead placeholder);
    /// `entries.len() - items` bits are set. Sized with the segment, so it
    /// never reallocates and `heap_bytes` only changes with the arena.
    holes: Vec<u64>,
    pub capacity: usize,
    mask: usize,
    pub items: usize,
    pub growth_left: usize,
    pub local_depth: u8,
    pub stash_ctrl: [u8; STASH_CAP],
    pub stash_count: u8,
    /// Estimated bytes of this segment's entries (see [`entry_cost`]):
    /// kept current on insert/remove, refreshed by
    /// [`RudisFlatTable::refresh_data_step`] to pick up in-place growth.
    data_est: usize,
}

/// Bytes an entry adds to the dataset estimate: its key's and value's heap
/// bytes plus the per-entry overhead (as `RudisTable::recalculate_used_memory`).
#[inline]
fn entry_cost(e: &RudisEntry) -> usize {
    e.key.heap_bytes() + e.val.mem_bytes() + ENTRY_OVERHEAD
}

impl RawSegment {
    pub fn new(capacity: usize, local_depth: u8) -> Self {
        let cap = capacity.next_power_of_two().clamp(GROUP_SIZE, SEG_CAP);
        let ctrl = vec![EMPTY; cap + GROUP_SIZE];
        let slot_idx = vec![NO_ENTRY; cap + STASH_CAP];
        let stash_bonus = if cap == SEG_CAP { STASH_CAP } else { 0 };

        Self {
            ctrl,
            slot_idx,
            entries: Vec::new(),
            last_access: Vec::new(),
            holes: vec![0; (cap + STASH_CAP).div_ceil(64)],
            capacity: cap,
            mask: cap - 1,
            items: 0,
            growth_left: (cap * 7) / 8 + stash_bonus,
            local_depth,
            stash_ctrl: [EMPTY; STASH_CAP],
            stash_count: 0,
            data_est: 0,
        }
    }

    /// The control group starting at `idx`. `ctrl` has `GROUP_SIZE` mirror
    /// bytes past `capacity`, so any `idx <= mask` has a full group.
    #[inline(always)]
    fn group(&self, idx: usize) -> &[u8; GROUP_SIZE] {
        self.ctrl[idx..idx + GROUP_SIZE]
            .try_into()
            .expect("control group in bounds")
    }

    #[inline(always)]
    fn set_ctrl(&mut self, idx: usize, byte: u8) {
        self.ctrl[idx] = byte;
        if idx < GROUP_SIZE {
            self.ctrl[self.capacity + idx] = byte;
        }
    }

    /// Number of slots (main table plus stash), i.e. the positional range.
    #[inline(always)]
    pub fn slot_count(&self) -> usize {
        self.slot_idx.len()
    }

    #[inline(always)]
    pub fn slot_entry(&self, slot: usize) -> Option<&RudisEntry> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.entries.get(i)
    }

    #[inline(always)]
    pub fn slot_entry_mut(&mut self, slot: usize) -> Option<&mut RudisEntry> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.entries.get_mut(i)
    }

    #[inline(always)]
    pub fn slot_access(&self, slot: usize) -> Option<u16> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.last_access.get(i).copied()
    }

    #[inline(always)]
    pub fn slot_access_mut(&mut self, slot: usize) -> Option<&mut u16> {
        let i = *self.slot_idx.get(slot)? as usize;
        self.last_access.get_mut(i)
    }

    /// Stamps the slot's access clock and returns its entry.
    #[inline(always)]
    pub fn touch_entry_mut(&mut self, slot: usize) -> Option<&mut RudisEntry> {
        let i = *self.slot_idx.get(slot)? as usize;
        let acc = self.last_access.get_mut(i)?;
        *acc = access_word_touched(*acc);
        self.entries.get_mut(i)
    }

    /// Whether arena index `i` holds a live entry (not a hole).
    #[inline(always)]
    fn is_live(holes: &[u64], i: usize) -> bool {
        holes.get(i / 64).is_none_or(|w| w & (1 << (i % 64)) == 0)
    }

    /// Live entries (arena order, not slot order).
    #[inline]
    pub fn iter_entries(&self) -> impl Iterator<Item = &RudisEntry> {
        let holes = &self.holes;
        self.entries
            .iter()
            .enumerate()
            .filter(move |(i, _)| Self::is_live(holes, *i))
            .map(|(_, e)| e)
    }

    #[inline]
    pub fn iter_entries_mut(&mut self) -> impl Iterator<Item = &mut RudisEntry> {
        let holes = &self.holes;
        self.entries
            .iter_mut()
            .enumerate()
            .filter(move |(i, _)| Self::is_live(holes, *i))
            .map(|(_, e)| e)
    }

    /// Takes every entry with its access stamp, leaving the segment empty
    /// but with stale control bytes: callers replace the segment afterwards.
    #[inline]
    fn drain_entries(&mut self) -> impl Iterator<Item = (RudisEntry, u16)> + use<> {
        let entries = std::mem::take(&mut self.entries);
        let access = std::mem::take(&mut self.last_access);
        let holes = std::mem::take(&mut self.holes);
        self.items = 0;
        entries
            .into_iter()
            .zip(access)
            .enumerate()
            .filter(move |(i, _)| Self::is_live(&holes, *i))
            .map(|(_, ea)| ea)
    }

    /// Makes room for one more entry. Grows the arena by a sixteenth (at
    /// least 16) with `reserve_exact`, so slack stays bounded instead of
    /// doubling. Returns the heap bytes added.
    #[inline(always)]
    fn reserve_entry(&mut self) -> usize {
        if self.entries.len() < self.entries.capacity() {
            return 0;
        }
        self.grow_arena()
    }

    #[cold]
    #[inline(never)]
    fn grow_arena(&mut self) -> usize {
        let before = self.heap_bytes();
        let len = self.entries.len();
        let max = self.slot_idx.len();
        let min_target = (len + (len / 16).max(16)).min(max).max(len + 1);
        // Snap the entry arena capacity up to fill jemalloc's size class for
        // `RudisEntry` (40 B/entry), eliminating up to 8 KiB of internal
        // rounding waste per segment and reducing reallocations during growth.
        let bytes = min_target * std::mem::size_of::<RudisEntry>();
        let class_bytes = if bytes <= 4096 {
            bytes.div_ceil(512) * 512
        } else if bytes <= 16384 {
            bytes.div_ceil(2048) * 2048
        } else if bytes <= 32768 {
            bytes.div_ceil(4096) * 4096
        } else {
            bytes.div_ceil(8192) * 8192
        };
        let target = (class_bytes / std::mem::size_of::<RudisEntry>())
            .max(min_target)
            .min(max);
        let extra = target.saturating_sub(len).max(1);
        self.entries.reserve_exact(extra);
        self.last_access.reserve_exact(extra);
        self.heap_bytes() - before
    }

    /// Reserves exactly `n` more entries (used when building a segment
    /// whose final size is known).
    fn reserve_entries_exact(&mut self, n: usize) {
        self.entries.reserve_exact(n);
        self.last_access.reserve_exact(n);
    }

    /// Compacts the arena (dropping holes and slack) after deletes once less
    /// than half of it is live. Returns the heap bytes freed.
    #[inline(always)]
    fn maybe_trim_arena(&mut self) -> usize {
        let cap = self.entries.capacity();
        if cap < 32 || self.items * 2 >= cap {
            return 0;
        }
        self.trim_arena()
    }

    #[cold]
    #[inline(never)]
    fn trim_arena(&mut self) -> usize {
        let before = self.heap_bytes();
        let keep = self.items + self.items / 16;
        let mut entries = Vec::with_capacity(keep);
        let mut access = Vec::with_capacity(keep);
        // Walk slots, not the arena, so each live entry's slot is repointed
        // as it moves.
        for slot in 0..self.slot_idx.len() {
            let i = self.slot_idx[slot];
            if i == NO_ENTRY {
                continue;
            }
            self.slot_idx[slot] = entries.len() as u16;
            entries.push(std::mem::replace(
                &mut self.entries[i as usize],
                Self::hole(),
            ));
            access.push(self.last_access[i as usize]);
        }
        self.entries = entries;
        self.last_access = access;
        self.holes.fill(0);
        before - self.heap_bytes()
    }

    /// The placeholder left in a deleted entry's arena position.
    #[inline(always)]
    fn hole() -> RudisEntry {
        RudisEntry {
            key: crate::compact::CompactKey::default(),
            val: RudisValue::Int(0),
        }
    }

    /// Removes the entry at arena index `i` (owned by `slot`). The last
    /// entry is popped; any other leaves a hole for the next insert. Call
    /// after `mark_slot_free` (which updates `items`). Returns the entry
    /// and any heap bytes freed.
    #[inline(always)]
    fn take_entry(&mut self, slot: usize, i: usize) -> (RudisEntry, usize) {
        self.slot_idx[slot] = NO_ENTRY;
        let entry = if i + 1 == self.entries.len() {
            self.last_access.pop();
            self.entries.pop().expect("arena entry")
        } else {
            self.holes[i / 64] |= 1 << (i % 64);
            std::mem::replace(&mut self.entries[i], Self::hole())
        };
        if self.items == 0 {
            self.entries.clear();
            self.last_access.clear();
            self.holes.fill(0);
        }
        (entry, self.maybe_trim_arena())
    }

    /// Takes the lowest hole, if any, for reuse.
    #[inline(always)]
    fn take_hole(&mut self) -> Option<usize> {
        if self.entries.len() == self.items {
            return None;
        }
        for (w, word) in self.holes.iter_mut().enumerate() {
            if *word != 0 {
                let b = word.trailing_zeros() as usize;
                *word &= !(1 << b);
                return Some(w * 64 + b);
            }
        }
        None
    }

    /// Checks the slot/arena cross-links. Test and debug use only: O(slots).
    #[cfg(test)]
    pub fn check_invariants(&self) {
        let holes: usize = self.holes.iter().map(|w| w.count_ones() as usize).sum();
        assert_eq!(self.entries.len(), self.items + holes);
        assert_eq!(self.last_access.len(), self.entries.len());
        let mut seen = vec![false; self.entries.len()];
        for &i in self.slot_idx.iter().filter(|&&i| i != NO_ENTRY) {
            let i = i as usize;
            assert!(Self::is_live(&self.holes, i), "slot points at hole {i}");
            assert!(!seen[i], "arena index {i} linked twice");
            seen[i] = true;
        }
        let linked = self.slot_idx.iter().filter(|&&i| i != NO_ENTRY).count();
        assert_eq!(linked, self.items);
        for (slot, &i) in self.slot_idx.iter().enumerate() {
            if slot < self.capacity {
                let full = self.ctrl[slot] != EMPTY && self.ctrl[slot] != DELETED;
                assert_eq!(full, i != NO_ENTRY, "ctrl/slot mismatch at {slot}");
            } else {
                let full = self.stash_ctrl[slot - self.capacity] != EMPTY;
                assert_eq!(full, i != NO_ENTRY, "stash/slot mismatch at {slot}");
            }
        }
    }
}

#[inline(always)]
pub fn fast_slice_eq(a: &[u8], b: &[u8]) -> bool {
    // Overlapping fixed-width loads for short keys. The slice-to-array
    // conversions are bounds checked, and LLVM drops the checks because each
    // branch has already pinned `len`.
    #[inline(always)]
    fn w4(s: &[u8], at: usize) -> u32 {
        u32::from_ne_bytes(s[at..at + 4].try_into().unwrap_or_default())
    }
    #[inline(always)]
    fn w8(s: &[u8], at: usize) -> u64 {
        u64::from_ne_bytes(s[at..at + 8].try_into().unwrap_or_default())
    }
    let len = a.len();
    if len != b.len() {
        return false;
    }
    if len <= 8 {
        if len >= 4 {
            return w4(a, 0) == w4(b, 0) && w4(a, len - 4) == w4(b, len - 4);
        }
        return a == b;
    }
    if len <= 16 {
        return w8(a, 0) == w8(b, 0) && w8(a, len - 8) == w8(b, len - 8);
    }
    if len <= 32 {
        return w8(a, 0) == w8(b, 0)
            && w8(a, len - 8) == w8(b, len - 8)
            && w8(a, 8) == w8(b, 8)
            && w8(a, len - 16) == w8(b, len - 16);
    }
    a == b
}

impl RawSegment {
    #[inline(always)]
    pub fn find_entry(&self, key: &[u8], h: u64) -> Option<(usize, &RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;

        loop {
            let (match_mask, empty_mask) = probe_group_match_or_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return Some((slot_idx, entry));
                }
                bits &= bits - 1;
            }

            if empty_mask != 0 {
                return None;
            }

            step += GROUP_SIZE;
            if step == 2 * GROUP_SIZE && self.stash_count > 0 {
                for s in 0..STASH_CAP {
                    if self.stash_ctrl[s] == tag {
                        let slot_idx = self.capacity + s;
                        if let Some(entry) = self.slot_entry(slot_idx)
                            && fast_slice_eq(entry.key.as_ref(), key)
                        {
                            return Some((slot_idx, entry));
                        }
                    }
                }
            }
            if step >= self.capacity {
                return None;
            }
            idx = (idx + step) & self.mask;
        }
    }

    #[inline(always)]
    pub fn contains(&self, key: &[u8], h: u64) -> bool {
        self.find_entry(key, h).is_some()
    }

    #[inline(always)]
    pub fn find_entry_mut(&mut self, key: &[u8], h: u64) -> Option<(usize, &mut RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;

        loop {
            let (match_mask, empty_mask) = probe_group_match_or_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return self.slot_entry_mut(slot_idx).map(|e| (slot_idx, e));
                }
                bits &= bits - 1;
            }

            if empty_mask != 0 {
                return None;
            }

            step += GROUP_SIZE;
            if step == 2 * GROUP_SIZE && self.stash_count > 0 {
                for s in 0..STASH_CAP {
                    if self.stash_ctrl[s] == tag {
                        let slot_idx = self.capacity + s;
                        if let Some(entry) = self.slot_entry(slot_idx)
                            && fast_slice_eq(entry.key.as_ref(), key)
                        {
                            return self.slot_entry_mut(slot_idx).map(|e| (slot_idx, e));
                        }
                    }
                }
            }
            if step >= self.capacity {
                return None;
            }
            idx = (idx + step) & self.mask;
        }
    }

    #[inline(always)]
    pub fn find_or_prepare_insert_raw(&self, key: &[u8], h: u64) -> (Option<usize>, usize) {
        if self.items == 0 {
            return (None, (h as usize) & self.mask);
        }
        let tag = fingerprint(h);
        let mut idx = (h as usize) & self.mask;
        prefetch_read(&self.slot_idx[idx]);
        let mut step = 0;
        let mut first_free: Option<usize> = None;

        loop {
            let (match_mask, del_mask, empty_mask) =
                probe_group_match_del_empty(self.group(idx), tag);
            let mut bits = match_mask;
            while bits != 0 {
                let offset = bits.trailing_zeros() as usize;
                let slot_idx = (idx + offset) & self.mask;
                if let Some(entry) = self.slot_entry(slot_idx)
                    && fast_slice_eq(entry.key.as_ref(), key)
                {
                    return (Some(slot_idx), slot_idx);
                }
                bits &= bits - 1;
            }

            if first_free.is_none() && del_mask != 0 {
                let offset = del_mask.trailing_zeros() as usize;
                first_free = Some((idx + offset) & self.mask);
            }

            if empty_mask != 0 {
                let free_idx = match first_free {
                    Some(f) => f,
                    None => {
                        let offset = empty_mask.trailing_zeros() as usize;
                        (idx + offset) & self.mask
                    }
                };
                return (None, free_idx);
            }

            step += GROUP_SIZE;
            if step == 2 * GROUP_SIZE {
                if self.stash_count > 0 {
                    for s in 0..STASH_CAP {
                        if self.stash_ctrl[s] == tag {
                            let slot_idx = self.capacity + s;
                            if let Some(entry) = self.slot_entry(slot_idx)
                                && fast_slice_eq(entry.key.as_ref(), key)
                            {
                                return (Some(slot_idx), slot_idx);
                            }
                        }
                    }
                }
                if first_free.is_none() && (self.stash_count as usize) < STASH_CAP {
                    for s in 0..STASH_CAP {
                        if self.stash_ctrl[s] == EMPTY {
                            first_free = Some(self.capacity + s);
                            break;
                        }
                    }
                }
            }
            if step >= self.capacity {
                return (None, first_free.unwrap_or(idx));
            }
            idx = (idx + step) & self.mask;
        }
    }

    /// Places `entry` in the free slot `insert_idx` (from
    /// `find_or_prepare_insert_raw`). Returns heap bytes added by arena
    /// growth, for the table's `seg_heap_bytes`.
    #[inline(always)]
    pub fn insert_at(&mut self, entry: RudisEntry, h: u64, insert_idx: usize) -> usize {
        let tag = fingerprint(h);
        let hole = self.take_hole();
        let grown = if hole.is_none() {
            self.reserve_entry()
        } else {
            0
        };
        if insert_idx < self.capacity {
            let was_empty = self.ctrl[insert_idx] == EMPTY;
            self.set_ctrl(insert_idx, tag);
            if was_empty {
                self.growth_left = self.growth_left.saturating_sub(1);
            }
        } else {
            let s = insert_idx - self.capacity;
            self.stash_ctrl[s] = tag;
            self.stash_count += 1;
            self.growth_left = self.growth_left.saturating_sub(1);
        }
        debug_assert_eq!(self.slot_idx[insert_idx], NO_ENTRY);
        let i = if let Some(i) = hole {
            self.entries[i] = entry;
            self.last_access[i] = access_word_new();
            i
        } else {
            if self.entries.len() == self.entries.capacity() {
                // Grow in bounded 64-entry steps (~2.5 KiB) instead of 2x
                // doubling (which jumps ~448 -> ~896 on the first insert after
                // a segment split, wasting ~18 KiB per segment and inflating
                // peak/settled RSS on small-value datasets).
                let max_cap = self.capacity + STASH_CAP;
                let cur = self.entries.len();
                let step = if cur < 64 {
                    cur.max(8)
                } else {
                    64.min(max_cap.saturating_sub(cur)).max(1)
                };
                self.entries.reserve_exact(step);
                self.last_access.reserve_exact(step);
            }
            self.entries.push(entry);
            self.last_access.push(access_word_new());
            self.entries.len() - 1
        };
        self.slot_idx[insert_idx] = i as u16;
        self.items += 1;
        grown
    }

    #[inline(always)]
    fn insert_migrated(&mut self, entry: RudisEntry, h: u64, access: u16) {
        let (_, idx) = self.find_or_prepare_insert_raw(&entry.key, h);
        self.insert_at(entry, h, idx);
        if let Some(a) = self.slot_access_mut(idx) {
            *a = access;
        }
    }

    /// Replaces the entry in an occupied slot, stamping its access clock.
    #[inline(always)]
    pub fn replace_at(&mut self, slot: usize, entry: RudisEntry) -> Option<RudisEntry> {
        let e = self.touch_entry_mut(slot)?;
        Some(std::mem::replace(e, entry))
    }

    #[inline(always)]
    fn mark_slot_free(&mut self, slot_idx: usize) {
        if slot_idx < self.capacity {
            self.set_ctrl(slot_idx, DELETED);
        } else {
            self.stash_ctrl[slot_idx - self.capacity] = EMPTY;
            self.stash_count = self.stash_count.saturating_sub(1);
            self.growth_left += 1;
        }
        self.items -= 1;
        if self.items == 0 {
            self.ctrl.fill(EMPTY);
            self.stash_ctrl = [EMPTY; STASH_CAP];
            self.stash_count = 0;
            let stash_bonus = if self.capacity == SEG_CAP {
                STASH_CAP
            } else {
                0
            };
            self.growth_left = (self.capacity * 7) / 8 + stash_bonus;
        }
    }

    /// Removes the entry in `slot_idx`, if any. Also returns heap bytes
    /// freed by trimming the arena.
    #[inline(always)]
    pub fn remove(&mut self, slot_idx: usize) -> Option<(RudisEntry, usize)> {
        let i = *self.slot_idx.get(slot_idx)? as usize;
        if i >= self.entries.len() {
            return None;
        }
        self.mark_slot_free(slot_idx);
        Some(self.take_entry(slot_idx, i))
    }

    #[inline(always)]
    pub fn remove_present(&mut self, slot_idx: usize) -> (RudisEntry, usize) {
        let i = self.slot_idx[slot_idx] as usize;
        assert!(
            i < self.entries.len(),
            "remove_present: slot must be occupied"
        );
        self.mark_slot_free(slot_idx);
        self.take_entry(slot_idx, i)
    }

    pub fn rebuild(&mut self, new_cap: usize) {
        let mut next = RawSegment::new(new_cap, self.local_depth);
        next.data_est = self.data_est;
        next.reserve_entries_exact(self.items);
        for (entry, access) in self.drain_entries() {
            let h = mix_hash(hash_key(&entry.key));
            next.insert_migrated(entry, h, access);
        }
        *self = next;
    }

    /// Heap bytes owned by this segment's arrays (ctrl, slot index, entry
    /// arena and its parallel arrays). Entries' own key/value allocations
    /// are not included.
    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.ctrl.capacity()
            + self.slot_idx.capacity() * std::mem::size_of::<u16>()
            + self.entries.capacity() * std::mem::size_of::<RudisEntry>()
            + self.last_access.capacity() * std::mem::size_of::<u16>()
            + self.holes.capacity() * std::mem::size_of::<u64>()
    }

    /// The part of [`RawSegment::heap_bytes`] that doesn't change as entries
    /// come and go: everything but the entry arena and its access array.
    #[inline]
    pub fn fixed_heap_bytes(&self) -> usize {
        self.heap_bytes() - self.entries.capacity() * ARENA_SLOT_BYTES
    }
}

/// Heap bytes per entry arena position (the entry plus its access clock).
const ARENA_SLOT_BYTES: usize = std::mem::size_of::<RudisEntry>() + std::mem::size_of::<u16>();

/// Dragonfly-style Extendible Hashing Table (`Directory` + Fixed-Size SIMD `RawSegment`s).
/// Eliminates monolithic stop-the-world resizes and `old_table` double-lookup overhead.
pub struct RudisFlatTable {
    pub segments: Vec<RawSegment>,
    pub directory: Vec<u32>,
    pub global_depth: u8,
    dir_mask: usize,
    pub capacity: usize,
    pub items: usize,
    pub slot_counts: Option<Box<[u32; crate::router::NUM_SLOTS]>>,
    /// Bumped when segments are renumbered (`clear`, `defrag` collapsing to
    /// one segment). Splits only append segments and in-place rebuilds keep
    /// a segment's entries in it, so walking segment ids in order sees every
    /// entry that stays put for the whole walk unless this changes.
    layout_epoch: u64,
    /// Sum of `RawSegment::heap_bytes` over `segments`, kept current by every
    /// path that adds, replaces or rebuilds a segment.
    seg_heap_bytes: usize,
    /// Sum of `RawSegment::fixed_heap_bytes` over `segments`. Entry inserts
    /// and deletes only change the arenas, so this moves only when a
    /// segment is added, replaced or rebuilt.
    seg_fixed_bytes: usize,
    /// Next segment [`Self::trim_step`] looks at.
    trim_cursor: usize,
    /// Sum of every segment's `data_est`.
    data_est_total: usize,
    /// Next segment [`Self::refresh_data_step`] recounts.
    data_cursor: usize,
}

impl RudisFlatTable {
    pub fn new(capacity: usize) -> Self {
        let init_cap = capacity.next_power_of_two().clamp(GROUP_SIZE, SEG_CAP);
        let seg = RawSegment::new(init_cap, 0);
        let seg_heap_bytes = seg.heap_bytes();
        let seg_fixed_bytes = seg.fixed_heap_bytes();
        Self {
            segments: vec![seg],
            directory: vec![0],
            global_depth: 0,
            dir_mask: 0,
            capacity: init_cap,
            items: 0,
            slot_counts: None,
            layout_epoch: 0,
            seg_heap_bytes,
            seg_fixed_bytes,
            trim_cursor: 0,
            data_est_total: 0,
            data_cursor: 0,
        }
    }

    /// Bytes the table structure itself occupies: every segment's slot,
    /// ctrl and access arrays, the directory, the segment vector and the
    /// cluster slot counters. O(1).
    #[inline]
    pub fn struct_bytes(&self) -> usize {
        self.seg_heap_bytes
            + self.segments.capacity() * std::mem::size_of::<RawSegment>()
            + self.directory.capacity() * std::mem::size_of::<u32>()
            + self.slot_counts.as_ref().map_or(0, |_| {
                std::mem::size_of::<[u32; crate::router::NUM_SLOTS]>()
            })
    }

    /// Compacts the entry arenas of up to `budget` segments (round robin)
    /// whose free share (holes left by deletes and eviction, plus growth
    /// slack) is over an eighth, down to a sixteenth of slack. Deletes only
    /// trim an arena once it is under half live, so without this a table
    /// under steady eviction keeps ~1/5 of its arenas empty: real memory
    /// `used_memory` (and so `maxmemory`) does not count, since evicting
    /// can't free it. Returns the heap bytes freed.
    pub fn trim_step(&mut self, budget: usize) -> usize {
        let n = self.segments.len();
        let mut freed = 0;
        for _ in 0..budget.min(n) {
            let i = self.trim_cursor % n;
            self.trim_cursor = (i + 1) % n;
            let seg = &mut self.segments[i];
            let cap = seg.entries.capacity();
            if cap >= 64 && (cap - seg.items) * 16 > cap {
                freed += seg.trim_arena();
            }
        }
        // Trimming changes only the arenas, never the fixed part.
        self.seg_heap_bytes -= freed;
        freed
    }

    /// Moves segment `seg_id`'s data estimate (and the total) by `add - sub`.
    #[inline(always)]
    fn adjust_data(&mut self, seg_id: usize, add: usize, sub: usize) {
        let seg = &mut self.segments[seg_id];
        seg.data_est = (seg.data_est + add).saturating_sub(sub);
        self.data_est_total = (self.data_est_total + add).saturating_sub(sub);
    }

    /// Estimated bytes of every entry (keys, values, per-entry overhead):
    /// exact for inserts and removes, refreshed for in-place changes by
    /// [`Self::refresh_data_step`]. O(1).
    #[inline]
    pub fn dataset_estimate(&self) -> usize {
        self.data_est_total
    }

    /// Recounts segments' data estimates round robin until about `budget`
    /// units of work (an entry, plus a collection's length) are done, so
    /// values that grew or shrank in place (HSET on an existing hash, APPEND,
    /// LPUSH...) are reflected within a few cron ticks. Returns the number
    /// of segments recounted.
    pub fn refresh_data_step(&mut self, budget: usize) -> usize {
        let n = self.segments.len();
        let (mut work, mut done) = (0usize, 0usize);
        while done < n && work < budget {
            let i = self.data_cursor % n;
            self.data_cursor = (i + 1) % n;
            let seg = &mut self.segments[i];
            let mut fresh = 0;
            for e in seg.iter_entries() {
                fresh += entry_cost(e);
                work += 1 + e.val.collection_len();
            }
            self.data_est_total = (self.data_est_total + fresh).saturating_sub(seg.data_est);
            seg.data_est = fresh;
            done += 1;
        }
        done
    }

    /// [`Self::struct_bytes`] recomputed from every segment instead of the
    /// incremental counter (O(segments)).
    pub fn struct_bytes_exact(&self) -> usize {
        self.segments
            .iter()
            .map(RawSegment::heap_bytes)
            .sum::<usize>()
            + self.segments.capacity() * std::mem::size_of::<RawSegment>()
            + self.directory.capacity() * std::mem::size_of::<u32>()
            + self.slot_counts.as_ref().map_or(0, |_| {
                std::mem::size_of::<[u32; crate::router::NUM_SLOTS]>()
            })
    }

    /// Bytes of entry arena allocated but not holding a live entry (holes
    /// left by deletes and growth slack). Inserts reuse them, so they are
    /// free memory as far as the dataset is concerned even though the
    /// allocator still counts them. O(1).
    #[inline]
    pub fn free_arena_bytes(&self) -> usize {
        (self.seg_heap_bytes - self.seg_fixed_bytes).saturating_sub(self.items * ARENA_SLOT_BYTES)
    }

    fn recompute_seg_heap_bytes(&mut self) {
        self.data_est_total = self.segments.iter().map(|s| s.data_est).sum();
        self.seg_heap_bytes = self.segments.iter().map(RawSegment::heap_bytes).sum();
        self.seg_fixed_bytes = self.segments.iter().map(RawSegment::fixed_heap_bytes).sum();
    }

    #[inline(always)]
    fn dir_index(&self, mixed_hash: u64) -> usize {
        ((mixed_hash >> SEG_SHIFT) as usize) & self.dir_mask
    }

    /// Splits or grows `segments[seg_id]` when `growth_left == 0`.
    fn split_or_grow_segment(&mut self, mut dir_idx: usize, mut seg_id: usize, mixed_hash: u64) {
        while self.segments[seg_id].growth_left == 0 {
            let seg_items = self.segments[seg_id].items;
            let seg_cap = self.segments[seg_id].capacity;
            let old_heap = self.segments[seg_id].heap_bytes();
            let old_fixed = self.segments[seg_id].fixed_heap_bytes();

            // 1. If < 50% full (dominated by DELETED tombstones), compact segment in-place.
            if seg_items * 2 < seg_cap {
                self.segments[seg_id].rebuild(seg_cap);
                self.seg_heap_bytes =
                    self.seg_heap_bytes - old_heap + self.segments[seg_id].heap_bytes();
                self.seg_fixed_bytes =
                    self.seg_fixed_bytes - old_fixed + self.segments[seg_id].fixed_heap_bytes();
                break;
            }

            // 2. If single initial segment hasn't reached SEG_CAP (1024) yet, double in-place.
            if seg_cap < SEG_CAP {
                let new_cap = (seg_cap * 2).min(SEG_CAP);
                self.segments[seg_id].rebuild(new_cap);
                self.seg_heap_bytes =
                    self.seg_heap_bytes - old_heap + self.segments[seg_id].heap_bytes();
                self.seg_fixed_bytes =
                    self.seg_fixed_bytes - old_fixed + self.segments[seg_id].fixed_heap_bytes();
                self.capacity = if self.segments.len() == 1 {
                    new_cap
                } else {
                    self.segments.len() << SEG_SHIFT
                };
                break;
            }

            // 3. Extendible Hashing Segment Split (1024-slot segment -> two 1024-slot segments)
            let d = self.segments[seg_id].local_depth;
            if d == self.global_depth {
                let len = self.directory.len();
                self.directory.reserve(len);
                for i in 0..len {
                    self.directory.push(self.directory[i]);
                }
                self.global_depth += 1;
                self.dir_mask = self.directory.len() - 1;
                dir_idx = self.dir_index(mixed_hash);
            }

            let mut seg_zero = RawSegment::new(SEG_CAP, d + 1);
            let mut seg_one = RawSegment::new(SEG_CAP, d + 1);
            let bit_shift = SEG_SHIFT + (d as usize);

            // Size each half's arena exactly: hash once, count, then move.
            let moved: Vec<(RudisEntry, u16, u64)> = self.segments[seg_id]
                .drain_entries()
                .map(|(entry, acc)| {
                    let h = mix_hash(hash_key(&entry.key));
                    (entry, acc, h)
                })
                .collect();
            let ones = moved
                .iter()
                .filter(|(_, _, h)| (h >> bit_shift) & 1 == 1)
                .count();
            seg_zero.reserve_entries_exact(moved.len() - ones);
            seg_one.reserve_entries_exact(ones);
            let old_data = self.segments[seg_id].data_est;
            for (entry, acc, h) in moved {
                let cost = entry_cost(&entry);
                if ((h >> bit_shift) & 1) == 0 {
                    seg_zero.data_est += cost;
                    seg_zero.insert_migrated(entry, h, acc);
                } else {
                    seg_one.data_est += cost;
                    seg_one.insert_migrated(entry, h, acc);
                }
            }
            // The halves are recounted exactly; the old figure may have lagged.
            self.data_est_total =
                self.data_est_total.saturating_sub(old_data) + seg_zero.data_est + seg_one.data_est;

            self.seg_heap_bytes =
                self.seg_heap_bytes - old_heap + seg_zero.heap_bytes() + seg_one.heap_bytes();
            self.seg_fixed_bytes = self.seg_fixed_bytes - old_fixed
                + seg_zero.fixed_heap_bytes()
                + seg_one.fixed_heap_bytes();
            self.segments[seg_id] = seg_zero;
            let new_seg_id = self.segments.len();
            self.segments.push(seg_one);
            self.capacity = self.segments.len() << SEG_SHIFT;

            let base = dir_idx & ((1usize << d) - 1);
            let step = 1usize << (d + 1);
            let mut i = base | (1usize << d);
            while i < self.directory.len() {
                self.directory[i] = new_seg_id as u32;
                i += step;
            }

            dir_idx = self.dir_index(mixed_hash);
            seg_id = self.directory[dir_idx] as usize;
        }
    }

    #[inline(always)]
    pub fn find_entry(&self, key: &[u8], hash: u64) -> Option<(usize, &RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let h = mix_hash(hash);
        let dir_idx = self.dir_index(h);
        let seg_id = self.directory[dir_idx] as usize;
        let seg = &self.segments[seg_id];
        seg.find_entry(key, h)
            .map(|(local_idx, entry)| ((seg_id << GLOBAL_IDX_SHIFT) | local_idx, entry))
    }

    #[inline(always)]
    pub fn contains(&self, key: &[u8], hash: u64) -> bool {
        if self.items == 0 {
            return false;
        }
        let h = mix_hash(hash);
        let dir_idx = self.dir_index(h);
        let seg_id = self.directory[dir_idx] as usize;
        let seg = &self.segments[seg_id];
        seg.contains(key, h)
    }

    #[inline(always)]
    pub fn find_entry_mut(&mut self, key: &[u8], hash: u64) -> Option<(usize, &mut RudisEntry)> {
        if self.items == 0 {
            return None;
        }
        let h = mix_hash(hash);
        let dir_idx = self.dir_index(h);
        let seg_id = self.directory[dir_idx] as usize;
        let seg = &mut self.segments[seg_id];
        let (local_idx, _) = seg.find_entry(key, h)?;
        let entry = seg.touch_entry_mut(local_idx)?;
        Some(((seg_id << GLOBAL_IDX_SHIFT) | local_idx, entry))
    }

    #[inline(always)]
    pub fn find(&mut self, key: &[u8], hash: u64) -> Option<usize> {
        self.find_entry(key, hash).map(|(idx, _)| idx)
    }

    #[inline(always)]
    pub fn find_or_prepare_insert(&mut self, key: &[u8], hash: u64) -> (Option<usize>, usize) {
        let h = mix_hash(hash);
        let mut dir_idx = self.dir_index(h);
        let mut seg_id = self.directory[dir_idx] as usize;

        if self.segments[seg_id].growth_left == 0 {
            if let Some((local_idx, _)) = self.segments[seg_id].find_entry(key, h) {
                let global_idx = (seg_id << GLOBAL_IDX_SHIFT) | local_idx;
                return (Some(global_idx), global_idx);
            }
            self.split_or_grow_segment(dir_idx, seg_id, h);
            dir_idx = self.dir_index(h);
            seg_id = self.directory[dir_idx] as usize;
        }

        let (existing, local_idx) = self.segments[seg_id].find_or_prepare_insert_raw(key, h);
        let base = seg_id << GLOBAL_IDX_SHIFT;
        (existing.map(|i| base | i), base | local_idx)
    }

    #[inline(always)]
    pub fn is_rehashing(&self) -> bool {
        false
    }

    #[inline(always)]
    pub fn migrate_key_if_in_old(&mut self, _key: &[u8], _hash: u64) {}

    #[inline(always)]
    pub fn rehash_step(&mut self, _n: usize) -> bool {
        false
    }

    #[inline(always)]
    pub fn finish_rehash(&mut self) {}

    pub fn insert(&mut self, entry: RudisEntry) -> Option<RudisEntry> {
        let h = hash_key(&entry.key);
        let (existing, global_idx) = self.find_or_prepare_insert(&entry.key, h);
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;

        let cost = entry_cost(&entry);
        if existing.is_some() {
            let old = self.segments[seg_id].replace_at(local_idx, entry);
            let old_cost = old.as_ref().map_or(0, entry_cost);
            self.adjust_data(seg_id, cost, old_cost);
            old
        } else {
            if let Some(counts) = self.slot_counts.as_mut() {
                let slot = crate::router::key_slot(&entry.key) as usize;
                counts[slot] += 1;
            }
            self.seg_heap_bytes += self.segments[seg_id].insert_at(entry, mix_hash(h), local_idx);
            self.adjust_data(seg_id, cost, 0);
            self.items += 1;
            None
        }
    }

    #[inline(always)]
    pub fn insert_prepared(&mut self, entry: RudisEntry, hash: u64, global_idx: usize) {
        if let Some(counts) = self.slot_counts.as_mut() {
            let slot = crate::router::key_slot(&entry.key) as usize;
            counts[slot] += 1;
        }
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        let cost = entry_cost(&entry);
        self.seg_heap_bytes += self.segments[seg_id].insert_at(entry, mix_hash(hash), local_idx);
        self.adjust_data(seg_id, cost, 0);
        self.items += 1;
    }

    #[inline(always)]
    pub fn remove_key(&mut self, key: &[u8], hash: u64) -> Option<RudisEntry> {
        if self.items == 0 {
            return None;
        }
        let (idx, _) = self.find_entry(key, hash)?;
        Some(self.remove_present(idx))
    }

    #[inline(always)]
    pub fn remove(&mut self, global_idx: usize) -> Option<RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        let (entry, freed) = self.segments.get_mut(seg_id)?.remove(local_idx)?;
        self.seg_heap_bytes -= freed;
        self.adjust_data(seg_id, 0, entry_cost(&entry));
        self.items -= 1;
        crate::hot_cache::invalidate_hash(hash_key(&entry.key));
        if let Some(counts) = self.slot_counts.as_mut() {
            let slot = crate::router::key_slot(&entry.key) as usize;
            counts[slot] = counts[slot].saturating_sub(1);
        }
        Some(entry)
    }

    #[inline(always)]
    pub fn remove_present(&mut self, global_idx: usize) -> RudisEntry {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        let (entry, freed) = self.segments[seg_id].remove_present(local_idx);
        self.seg_heap_bytes -= freed;
        self.adjust_data(seg_id, 0, entry_cost(&entry));
        self.items -= 1;
        crate::hot_cache::invalidate_hash(hash_key(&entry.key));
        if let Some(counts) = self.slot_counts.as_mut() {
            let slot = crate::router::key_slot(&entry.key) as usize;
            counts[slot] = counts[slot].saturating_sub(1);
        }
        entry
    }

    /// Number of entries in `slot` (including any not-yet-reaped expired keys),
    /// populating `slot_counts` lazily on first cluster-slot query.
    pub fn slot_count(&mut self, slot: u16) -> u32 {
        let counts = self.slot_counts.get_or_insert_with(|| {
            let mut boxed: Box<[u32; crate::router::NUM_SLOTS]> =
                vec![0u32; crate::router::NUM_SLOTS]
                    .into_boxed_slice()
                    .try_into()
                    .unwrap();
            for seg in &self.segments {
                for entry in seg.iter_entries() {
                    boxed[crate::router::key_slot(&entry.key) as usize] += 1;
                }
            }
            boxed
        });
        counts[slot as usize]
    }

    #[inline(always)]
    pub fn get_slot(&self, global_idx: usize) -> Option<&RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments.get(seg_id)?.slot_entry(local_idx)
    }

    /// Like [`Self::get_slot_mut`] but leaves `last_access` alone, for
    /// internal representation changes that aren't client accesses.
    #[inline(always)]
    pub fn get_slot_mut_no_touch(&mut self, global_idx: usize) -> Option<&mut RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments.get_mut(seg_id)?.slot_entry_mut(local_idx)
    }

    #[inline(always)]
    pub fn get_slot_mut(&mut self, global_idx: usize) -> Option<&mut RudisEntry> {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments.get_mut(seg_id)?.touch_entry_mut(local_idx)
    }

    #[inline(always)]
    pub fn touch_slot(&mut self, global_idx: usize) {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        if let Some(seg) = self.segments.get_mut(seg_id)
            && let Some(acc) = seg.slot_access_mut(local_idx)
        {
            *acc = access_word_touched(*acc);
        }
    }

    #[inline(always)]
    pub fn get_slot_last_access(&self, global_idx: usize) -> u16 {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        self.segments
            .get(seg_id)
            .and_then(|s| s.slot_access(local_idx))
            .unwrap_or(0)
    }

    pub fn set_slot_last_access(&mut self, global_idx: usize, access: u16) {
        let seg_id = global_idx >> GLOBAL_IDX_SHIFT;
        let local_idx = global_idx & GLOBAL_IDX_MASK;
        if let Some(seg) = self.segments.get_mut(seg_id)
            && let Some(a) = seg.slot_access_mut(local_idx)
        {
            *a = access;
        }
    }

    #[cfg(test)]
    pub fn check_invariants(&self) {
        for seg in &self.segments {
            seg.check_invariants();
        }
        assert_eq!(
            self.segments.iter().map(|s| s.items).sum::<usize>(),
            self.items
        );
    }

    #[inline]
    pub fn entries(&self) -> impl Iterator<Item = &RudisEntry> {
        self.segments.iter().flat_map(|s| s.iter_entries())
    }

    pub fn layout_epoch(&self) -> u64 {
        self.layout_epoch
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    pub fn segment_entries(&self, seg: usize) -> impl Iterator<Item = &RudisEntry> {
        self.segments
            .get(seg)
            .into_iter()
            .flat_map(|s| s.iter_entries())
    }

    /// The directory pattern `(local depth, low directory bits)` that every
    /// key of segment `seg` matches (extendible hashing), or `None` if the
    /// segment is empty. A split only refines patterns, so a key whose bits
    /// match a pattern keeps matching it until the table is renumbered.
    pub fn segment_pattern(&self, seg: usize) -> Option<(u8, u64)> {
        let s = self.segments.get(seg)?;
        let entry = s.iter_entries().next()?;
        let d = s.local_depth;
        Some((d, key_dir_bits(&entry.key) & dir_bits_mask(d)))
    }

    #[inline]
    pub fn entries_mut(&mut self) -> impl Iterator<Item = &mut RudisEntry> {
        self.segments.iter_mut().flat_map(|s| s.iter_entries_mut())
    }

    #[inline]
    pub fn enumerate_slots(&self) -> impl Iterator<Item = (usize, Option<&RudisEntry>)> {
        self.segments.iter().enumerate().flat_map(|(seg_id, seg)| {
            let base = seg_id << GLOBAL_IDX_SHIFT;
            (0..seg.slot_count())
                .map(move |local_idx| (base | local_idx, seg.slot_entry(local_idx)))
        })
    }

    #[inline]
    pub fn has_deleted(&self) -> bool {
        self.segments.iter().any(|s| s.ctrl.contains(&DELETED))
    }

    #[inline]
    pub fn ctrl_bytes(&self) -> usize {
        self.segments.iter().map(|s| s.ctrl.len()).sum::<usize>()
            + self.directory.len() * std::mem::size_of::<u32>()
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.items
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.items == 0
    }

    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[inline(always)]
    pub fn cursor_bound(&self) -> usize {
        if self.segments.len() == 1 {
            self.segments[0].slot_count()
        } else {
            self.segments.len() * (SEG_CAP + STASH_CAP)
        }
    }

    #[inline(always)]
    pub fn cursor_to_global_idx(&self, cursor: usize) -> usize {
        if self.segments.len() == 1 {
            cursor
        } else {
            let stride = SEG_CAP + STASH_CAP;
            let seg_id = cursor / stride;
            let local_idx = cursor % stride;
            (seg_id << GLOBAL_IDX_SHIFT) | local_idx
        }
    }

    #[inline(always)]
    pub fn clear(&mut self) {
        let seg = RawSegment::new(64, 0);
        self.layout_epoch += 1;
        self.segments.clear();
        self.segments.push(seg);
        self.segments.shrink_to_fit();
        self.directory.clear();
        self.directory.push(0);
        self.directory.shrink_to_fit();
        self.global_depth = 0;
        self.dir_mask = 0;
        self.capacity = 64;
        self.items = 0;
        self.slot_counts = None;
        self.recompute_seg_heap_bytes();
        crate::hot_cache::invalidate_all();
    }

    pub fn defrag(&mut self) -> usize {
        let before_cap = self.capacity;
        let optimal_cap = (self.items * 2).next_power_of_two().max(64);
        let has_del = self.has_deleted();

        if optimal_cap <= SEG_CAP
            && (self.segments.len() > 1 || optimal_cap < before_cap || has_del)
        {
            let target_cap = optimal_cap.clamp(64, SEG_CAP);
            let mut single = RawSegment::new(target_cap, 0);
            single.data_est = self.segments.iter().map(|s| s.data_est).sum();
            single.reserve_entries_exact(self.items);
            for seg in &mut self.segments {
                for (entry, access) in seg.drain_entries() {
                    let h = mix_hash(hash_key(&entry.key));
                    single.insert_migrated(entry, h, access);
                }
            }
            self.layout_epoch += 1;
            self.segments.clear();
            self.segments.push(single);
            self.directory.clear();
            self.directory.push(0);
            self.global_depth = 0;
            self.dir_mask = 0;
            self.capacity = target_cap;
            self.recompute_seg_heap_bytes();
            before_cap.saturating_sub(self.capacity)
        } else if has_del {
            for seg in &mut self.segments {
                if seg.ctrl.contains(&DELETED) {
                    let cap = seg.capacity;
                    seg.rebuild(cap);
                }
            }
            self.recompute_seg_heap_bytes();
            0
        } else {
            0
        }
    }

    /// Whether `seg` is a hole left by [`RudisFlatTable::shrink_step`]: an
    /// empty placeholder no directory entry points to.
    #[inline]
    fn is_hole(seg: &RawSegment) -> bool {
        seg.local_depth == HOLE_DEPTH
    }

    /// Undoes segment splits after mass deletes, a bounded amount of work at
    /// a time (meant for a periodic tick): merges up to `max_merges` pairs of
    /// buddy segments whose combined live entries fit comfortably in one
    /// segment, then halves the directory while no segment needs its full
    /// depth. Returns the number of merges.
    ///
    /// The merged segment takes the higher of the two ids and the lower one
    /// becomes a tiny hole, so a positional SCAN cursor that already passed
    /// the lower id still meets the moved entries. Holes are compacted away
    /// once they make up most of the segment vector. Bumps `layout_epoch`
    /// whenever entries move between segments.
    pub fn shrink_step(&mut self, max_merges: usize) -> usize {
        if self.segments.len() <= 1 || max_merges == 0 {
            return 0;
        }
        let mut merges = 0;
        let mut i = 0;
        while i < self.directory.len() && merges < max_merges {
            let a = self.directory[i] as usize;
            let d = self.segments[a].local_depth;
            // Visit each pair from the half whose bit d-1 is clear.
            if d == 0 || i & (1usize << (d - 1)) != 0 {
                i += 1;
                continue;
            }
            let pattern = i & ((1usize << d) - 1);
            let b = self.directory[pattern | (1usize << (d - 1))] as usize;
            if b != a
                && self.segments[b].local_depth == d
                && self.segments[a].items + self.segments[b].items <= MERGE_MAX_ITEMS
            {
                self.merge_buddies(a, b, d, pattern & ((1usize << (d - 1)) - 1));
                merges += 1;
            }
            i += 1;
        }
        if merges > 0 {
            self.layout_epoch += 1;
            self.shrink_directory();
            let holes = self.segments.iter().filter(|s| Self::is_hole(s)).count();
            if holes * 2 >= self.segments.len() {
                self.compact_holes();
            }
            self.recompute_seg_heap_bytes();
            let live =
                self.segments.len() - self.segments.iter().filter(|s| Self::is_hole(s)).count();
            self.capacity = if self.segments.len() == 1 {
                self.segments[0].capacity
            } else {
                live << SEG_SHIFT
            };
        }
        merges
    }

    /// Merges buddy segments `a` and `b` (both at local depth `d`) into one
    /// at depth `d - 1`, repointing every directory entry whose low `d - 1`
    /// bits equal `pattern`.
    fn merge_buddies(&mut self, a: usize, b: usize, d: u8, pattern: usize) {
        let (keep, hole) = if a > b { (a, b) } else { (b, a) };
        let mut merged = RawSegment::new(SEG_CAP, d - 1);
        merged.data_est = self.segments[a].data_est + self.segments[b].data_est;
        merged.reserve_entries_exact(self.segments[a].items + self.segments[b].items);
        for id in [hole, keep] {
            for (entry, access) in self.segments[id].drain_entries() {
                let h = mix_hash(hash_key(&entry.key));
                merged.insert_migrated(entry, h, access);
            }
        }
        self.segments[keep] = merged;
        let mut placeholder = RawSegment::new(GROUP_SIZE, 0);
        placeholder.local_depth = HOLE_DEPTH;
        self.segments[hole] = placeholder;
        let low_mask = (1usize << (d - 1)) - 1;
        for (j, slot) in self.directory.iter_mut().enumerate() {
            if j & low_mask == pattern {
                *slot = keep as u32;
            }
        }
    }

    /// Halves the directory while every segment's local depth is below the
    /// global depth (each segment then appears in both halves).
    fn shrink_directory(&mut self) {
        while self.global_depth > 0 {
            let max_depth = self
                .directory
                .iter()
                .map(|&s| self.segments[s as usize].local_depth)
                .max()
                .unwrap_or(0);
            if max_depth >= self.global_depth {
                break;
            }
            let half = self.directory.len() / 2;
            self.directory.truncate(half);
            self.directory.shrink_to_fit();
            self.global_depth -= 1;
            self.dir_mask = self.directory.len() - 1;
        }
    }

    /// Drops hole segments and renumbers the rest (directory included).
    fn compact_holes(&mut self) {
        let mut remap = vec![u32::MAX; self.segments.len()];
        let mut kept = Vec::with_capacity(self.segments.len());
        for (old_id, seg) in std::mem::take(&mut self.segments).into_iter().enumerate() {
            if !Self::is_hole(&seg) {
                remap[old_id] = kept.len() as u32;
                kept.push(seg);
            }
        }
        kept.shrink_to_fit();
        self.segments = kept;
        for slot in &mut self.directory {
            *slot = remap[*slot as usize];
        }
        self.layout_epoch += 1;
    }
}

static EXPIRED_KEYS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EXPIRED_KEYS_ACTIVE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EVICTED_KEYS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Hash fields deleted for having passed their deadline (INFO stats
/// expired_subkeys).
static EXPIRED_SUBKEYS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LAZYFREED_OBJECTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline]
pub fn add_lazyfreed_objects(n: u64) {
    LAZYFREED_OBJECTS.fetch_add(n, atomic::Ordering::Relaxed);
}

#[inline]
pub fn get_lazyfreed_objects() -> u64 {
    LAZYFREED_OBJECTS.load(atomic::Ordering::Relaxed)
}

/// Keyspace events for hash fields removed because they expired (see
/// `notify_hash_fields_expired`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExpiredFieldsEvents {
    /// `hexpired`, then `del` if the hash went.
    Full,
    /// HGET: just `del` if the hash went, else `hexpired`.
    DelOnlyIfEmptied,
    /// HSETEX: `hexpired` only; the command may recreate the hash.
    NoDel,
}

/// Puts hash fields that expired together in a stable order (shortest
/// first, then bytewise: `f2` before `f10`), rather than the per-key TTL
/// map's arbitrary one. The HDEL replicated for them and the `hexpired`
/// subkey events list them in this order, so a replica reports the same
/// list as its master.
fn sort_expired_fields(fields: &mut [Bytes]) {
    if fields.len() > 1 {
        fields.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
    }
}

/// HGETEX's values, and the keyspace event of the change it made with the
/// fields changed (only collected with subkey notifications on).
pub type HgetexOutcome = (Vec<Option<Bytes>>, Option<(&'static str, Vec<Bytes>)>);

/// What a RESTORE did with its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreOutcome {
    Stored,
    /// The TTL had already passed: the key was not stored; `replaced` says
    /// whether an existing key was deleted (REPLACE).
    Expired {
        replaced: bool,
    },
}

#[inline]
pub fn inc_expired_keys() {
    EXPIRED_KEYS.fetch_add(1, atomic::Ordering::Relaxed);
    crate::connection::record_latency_event("expire-cycle", 25);
}

#[inline]
pub fn get_expired_keys() -> u64 {
    EXPIRED_KEYS.load(atomic::Ordering::Relaxed)
}

#[inline]
pub fn inc_expired_keys_active() {
    EXPIRED_KEYS_ACTIVE.fetch_add(1, atomic::Ordering::Relaxed);
    crate::connection::record_latency_event("expire-cycle", 25);
}

#[inline]
pub fn get_expired_keys_active() -> u64 {
    EXPIRED_KEYS_ACTIVE.load(atomic::Ordering::Relaxed)
}

/// Counts `n` hash fields deleted as expired: lazily, by active expiry,
/// by an HEXPIRE with a deadline already passed, or dropped on load (as
/// Redis's expired_subkeys does).
#[inline]
pub fn add_expired_subkeys(n: usize) {
    EXPIRED_SUBKEYS.fetch_add(n as u64, atomic::Ordering::Relaxed);
}

#[inline]
pub fn get_expired_subkeys() -> u64 {
    EXPIRED_SUBKEYS.load(atomic::Ordering::Relaxed)
}

#[inline]
pub fn reset_expired_keys() {
    EXPIRED_SUBKEYS.store(0, atomic::Ordering::Relaxed);
    EXPIRED_KEYS.store(0, atomic::Ordering::Relaxed);
    EXPIRED_KEYS_ACTIVE.store(0, atomic::Ordering::Relaxed);
    LAZYFREED_OBJECTS.store(0, atomic::Ordering::Relaxed);
}

#[inline]
pub fn inc_evicted_keys() {
    EVICTED_KEYS.fetch_add(1, atomic::Ordering::Relaxed);
}

#[inline]
pub fn get_evicted_keys() -> u64 {
    EVICTED_KEYS.load(atomic::Ordering::Relaxed)
}

#[inline]
pub fn compute_digest(bytes: &[u8]) -> String {
    let h = xxhash_rust::xxh3::xxh3_64(bytes);
    format!("{:016x}", h)
}

/// One table's (or a sum of tables') memory accounting; see
/// [`RudisTable::memory_breakdown`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBreakdown {
    pub keys: usize,
    /// Incremental `data_bytes` (keys, values, per-entry overhead). Not kept
    /// current by every write path; see `dataset_estimate`.
    pub dataset: usize,
    /// Per-segment estimate (exact on insert/remove, recounted by the cron):
    /// what eviction splits shards by.
    pub dataset_estimate: usize,
    /// `dataset` recomputed by walking every entry.
    pub dataset_exact: usize,
    /// Incremental table structure bytes (slot arrays, entry arenas).
    pub table: usize,
    /// `table` recomputed from every segment.
    pub table_exact: usize,
    /// Entry arena allocated but holding no live entry.
    pub free_arena: usize,
}

impl std::ops::AddAssign for MemoryBreakdown {
    fn add_assign(&mut self, o: Self) {
        self.keys += o.keys;
        self.dataset += o.dataset;
        self.dataset_estimate += o.dataset_estimate;
        self.dataset_exact += o.dataset_exact;
        self.table += o.table;
        self.table_exact += o.table_exact;
        self.free_arena += o.free_arena;
    }
}

/// Hash fields a read must skip (see `RudisTable::replica_hidden_fields`).
/// Almost always empty: only a read-only replica holding expired fields
/// that its master hasn't deleted yet fills it.
#[derive(Default)]
struct HiddenFields(smallvec::SmallVec<[Bytes; 2]>);

impl HiddenFields {
    #[inline]
    fn hides(&self, field: &[u8]) -> bool {
        !self.0.is_empty() && self.0.iter().any(|f| f.as_ref() == field)
    }
}

/// The complete thread-local Rudis storage engine unifying:
/// 1. Flat SIMD-accelerated hash table (`RudisFlatTable`)
/// 2. Inlined TTL expiration
/// 3. Secondary cluster slot index
pub struct RudisTable {
    table: RudisFlatTable,
    sample_cursor: usize,
    spill_cursor: usize,
    /// Bytes held by entries: keys, values and a per-entry allocation
    /// overhead. The table's own slot arrays are counted by
    /// `RudisFlatTable::struct_bytes`; [`RudisTable::used_memory`] is the sum.
    pub data_bytes: usize,
    pub arena: crate::allocator::SmallCollectionArena,
    pub num_expires: usize,
    pub hash_field_expires: hashbrown::HashMap<Bytes, hashbrown::HashMap<Bytes, Instant>>,
    pub dropped_tier: smallvec::SmallVec<[(TieredPointer, bool); 4]>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SmoveResult {
    pub moved: bool,
    pub dst_added: bool,
}

impl Default for RudisTable {
    fn default() -> Self {
        Self::new()
    }
}

fn find_bit_in_slice(slice: &[u8], bit: u8) -> Option<usize> {
    let mut i = 0;
    if bit == 1 {
        while i + 8 <= slice.len() {
            let chunk = u64::from_be_bytes(slice[i..i + 8].try_into().unwrap());
            if chunk != 0 {
                return Some(i * 8 + chunk.leading_zeros() as usize);
            }
            i += 8;
        }
        while i < slice.len() {
            let b = slice[i];
            if b != 0 {
                return Some(i * 8 + b.leading_zeros() as usize);
            }
            i += 1;
        }
    } else {
        while i + 8 <= slice.len() {
            let chunk = u64::from_be_bytes(slice[i..i + 8].try_into().unwrap());
            if chunk != u64::MAX {
                return Some(i * 8 + (!chunk).leading_zeros() as usize);
            }
            i += 8;
        }
        while i < slice.len() {
            let b = slice[i];
            if b != 0xff {
                return Some(i * 8 + (!b).leading_zeros() as usize);
            }
            i += 1;
        }
    }
    None
}

fn count_ones_in_slice(slice: &[u8]) -> usize {
    let mut count = 0;
    let mut i = 0;
    while i + 8 <= slice.len() {
        let chunk = u64::from_ne_bytes(slice[i..i + 8].try_into().unwrap());
        count += chunk.count_ones() as usize;
        i += 8;
    }
    while i < slice.len() {
        count += slice[i].count_ones() as usize;
        i += 1;
    }
    count
}

fn get_unsigned_bitfield(p: &[u8], mut offset: u64, bits: usize) -> u64 {
    let mut value: u64 = 0;
    for _ in 0..bits {
        let byte_idx = (offset >> 3) as usize;
        let bit_idx = 7 - (offset & 7);
        let byteval = if byte_idx < p.len() { p[byte_idx] } else { 0 };
        let bitval = ((byteval >> bit_idx) & 1) as u64;
        value = (value << 1) | bitval;
        offset += 1;
    }
    value
}

fn set_unsigned_bitfield(p: &mut [u8], mut offset: u64, bits: usize, value: u64) {
    for j in 0..bits {
        let bitval = ((value & (1u64 << (bits - 1 - j))) != 0) as u8;
        let byte_idx = (offset >> 3) as usize;
        let bit_idx = 7 - (offset & 7);
        if byte_idx < p.len() {
            let mut byteval = p[byte_idx];
            byteval &= !(1 << bit_idx);
            byteval |= bitval << bit_idx;
            p[byte_idx] = byteval;
        }
        offset += 1;
    }
}

fn get_signed_bitfield(p: &[u8], offset: u64, bits: usize) -> i64 {
    let u = get_unsigned_bitfield(p, offset, bits);
    let mut value = u as i64;
    if bits < 64 && (value & (1i64 << (bits - 1))) != 0 {
        value |= (!0i64) << bits;
    }
    value
}

fn set_signed_bitfield(p: &mut [u8], offset: u64, bits: usize, value: i64) {
    set_unsigned_bitfield(p, offset, bits, value as u64);
}

fn check_unsigned_bitfield_overflow(
    value: u64,
    incr: i64,
    bits: usize,
    owtype: crate::resp::BitfieldOverflow,
) -> (bool, u64) {
    let max = if bits == 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    };
    let maxincr = max.wrapping_sub(value) as i64;
    let minincr = -(value as i64);

    let wrap = || {
        let res = value.wrapping_add(incr as u64);
        if bits == 64 {
            res
        } else {
            let mask = (!0u64) << bits;
            res & !mask
        }
    };

    if value > max || (incr > 0 && incr > maxincr) {
        let limit = match owtype {
            crate::resp::BitfieldOverflow::Wrap => wrap(),
            crate::resp::BitfieldOverflow::Sat => max,
            crate::resp::BitfieldOverflow::Fail => 0,
        };
        (true, limit)
    } else if incr < 0 && incr < minincr {
        let limit = match owtype {
            crate::resp::BitfieldOverflow::Wrap => wrap(),
            crate::resp::BitfieldOverflow::Sat => 0,
            crate::resp::BitfieldOverflow::Fail => 0,
        };
        (true, limit)
    } else {
        (false, value.wrapping_add(incr as u64))
    }
}

fn check_signed_bitfield_overflow(
    value: i64,
    incr: i64,
    bits: usize,
    owtype: crate::resp::BitfieldOverflow,
) -> (bool, i64) {
    let max = if bits == 64 {
        i64::MAX
    } else {
        (1i64 << (bits - 1)) - 1
    };
    let min = (-max) - 1;

    let maxincr = (max as u64).wrapping_sub(value as u64) as i64;
    let minincr = (min as u64).wrapping_sub(value as u64) as i64;

    let wrap = || {
        let msb = 1u64 << (bits - 1);
        let a = value as u64;
        let b = incr as u64;
        let mut c = a.wrapping_add(b);
        if bits < 64 {
            let mask = (!0u64) << bits;
            if (c & msb) != 0 {
                c |= mask;
            } else {
                c &= !mask;
            }
        }
        c as i64
    };

    if value > max || (bits != 64 && incr > maxincr) || (value >= 0 && incr > 0 && incr > maxincr) {
        let limit = match owtype {
            crate::resp::BitfieldOverflow::Wrap => wrap(),
            crate::resp::BitfieldOverflow::Sat => max,
            crate::resp::BitfieldOverflow::Fail => 0,
        };
        (true, limit)
    } else if value < min
        || (bits != 64 && incr < minincr)
        || (value < 0 && incr < 0 && incr < minincr)
    {
        let limit = match owtype {
            crate::resp::BitfieldOverflow::Wrap => wrap(),
            crate::resp::BitfieldOverflow::Sat => min,
            crate::resp::BitfieldOverflow::Fail => 0,
        };
        (true, limit)
    } else {
        (false, (value as u64).wrapping_add(incr as u64) as i64)
    }
}

/// `lazyfree-lazy-server-del`: deletions the server makes on its own (a
/// RESTORE of an already-expired key replacing one, ...) are propagated as
/// UNLINK instead of DEL.
pub static LAZYFREE_LAZY_SERVER_DEL: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub static LAZYFREE_LAZY_EXPIRE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[inline]
pub fn set_lazyfree_lazy_expire(val: bool) {
    LAZYFREE_LAZY_EXPIRE.store(val, atomic::Ordering::Relaxed);
}

#[inline]
pub fn is_lazyfree_lazy_expire() -> bool {
    LAZYFREE_LAZY_EXPIRE.load(atomic::Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrexTtlAction {
    KeepTtl,
    Persist,
    SetPxat(u64),
}

#[derive(Debug)]
pub struct IncrexOutput {
    pub is_float: bool,
    pub val_int: i64,
    pub delta_int: i64,
    pub val_float: f64,
    pub delta_float: f64,
    pub rep_cmd: Option<Command>,
    pub events: smallvec::SmallVec<[&'static str; 2]>,
}

/// Capacity to reserve for `count` serialized elements of at least
/// `min_size` bytes each starting at `data[cursor..]`: never more than the
/// remaining bytes can hold, so a forged count cannot force a huge
/// allocation before the decoder runs out of input.
fn claimed_capacity(count: usize, data: &[u8], cursor: usize, min_size: usize) -> usize {
    count.min(data.len().saturating_sub(cursor) / min_size)
}

impl RudisTable {
    pub fn new() -> Self {
        Self {
            table: RudisFlatTable::new(64),
            sample_cursor: 0,
            spill_cursor: 0,
            data_bytes: 0,
            arena: crate::allocator::SmallCollectionArena::new(),
            num_expires: 0,
            hash_field_expires: hashbrown::HashMap::new(),
            dropped_tier: smallvec::SmallVec::new(),
        }
    }

    /// Finds an entry for in-place mutation: if the key is Cooled (its data
    /// is in RAM but also has a stale NVMe extent), warms it back to a plain
    /// in-memory [`RudisValue`] in place, charges the freed 24B Cooled
    /// wrapper, and records the stale extent in `dropped_tier` for release.
    #[inline(always)]
    pub fn find_entry_mut_warm(&mut self, key: &[u8], h: u64) -> Option<(usize, &mut RudisEntry)> {
        let (idx, entry) = self.table.find_entry_mut(key, h)?;
        if let Some(ptr) = entry.uncool() {
            self.data_bytes = self.data_bytes.saturating_sub(24);
            self.dropped_tier.push((ptr, true));
        }
        Some((idx, entry))
    }

    /// Like [`Self::find_entry_mut_warm`] for an already-located slot.
    #[inline(always)]
    pub fn get_slot_mut_warm(&mut self, idx: usize) -> Option<&mut RudisEntry> {
        let entry = self.table.get_slot_mut(idx)?;
        if let Some(ptr) = entry.uncool() {
            self.data_bytes = self.data_bytes.saturating_sub(24);
            self.dropped_tier.push((ptr, true));
        }
        Some(entry)
    }

    /// Warms up a slot in place if it is currently Cooled, releasing its 24B
    /// wrapper from memory and queuing its stale NVMe pointer to `dropped_tier`.
    #[inline(always)]
    pub fn warm_slot(&mut self, idx: usize) {
        if let Some(entry) = self.table.get_slot_mut(idx)
            && let Some(ptr) = entry.uncool()
        {
            self.data_bytes = self.data_bytes.saturating_sub(24);
            self.dropped_tier.push((ptr, true));
        }
    }

    #[inline(always)]
    pub fn recycle_value(&mut self, val: RudisValue) {
        match val {
            RudisValue::List(deque) => self.arena.recycle_list(*deque),
            RudisValue::SmallHash(pairs) => self.arena.recycle_small_hash(pairs),
            RudisValue::Set(s) => {
                if let RudisSet::Small(v) = *s {
                    self.arena.recycle_small_set(v);
                }
            }
            RudisValue::ZSet(z) => {
                if let RudisZSet::Small(v) = *z {
                    self.arena.recycle_small_zset(v);
                }
            }
            _ => {}
        }
    }

    #[inline]
    pub fn insert_entry(&mut self, entry: RudisEntry) {
        self.del(&entry.key);
        if entry.expire_at().is_some() {
            self.num_expires += 1;
        }
        self.data_bytes += entry.key.heap_bytes() + entry.val.mem_bytes() + ENTRY_OVERHEAD;
        self.table.insert(entry);
    }

    #[inline]
    pub fn take_key_entry(
        &mut self,
        key: &[u8],
    ) -> Option<(RudisEntry, Option<hashbrown::HashMap<Bytes, Instant>>)> {
        if self.table.items == 0 {
            return None;
        }
        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return None;
            }
            let hfe = if !self.hash_field_expires.is_empty() {
                self.hash_field_expires.remove(key)
            } else {
                None
            };
            let val_bytes = entry.val.mem_bytes();
            let freed = entry.key.heap_bytes() + val_bytes + ENTRY_OVERHEAD;
            self.data_bytes = self.data_bytes.saturating_sub(freed);
            let entry = self.table.remove_present(idx);
            if entry.expire_at().is_some() {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
            return Some((entry, hfe));
        }
        None
    }

    #[inline(always)]
    pub fn is_rehashing(&self) -> bool {
        self.table.is_rehashing()
    }

    #[inline(always)]
    pub fn rehash_step(&mut self, n: usize) -> bool {
        self.table.rehash_step(n)
    }

    #[inline(always)]
    pub fn finish_rehash(&mut self) {
        self.table.finish_rehash();
    }

    #[inline]
    pub fn entries(&self) -> impl Iterator<Item = &RudisEntry> {
        self.table.entries()
    }

    /// `INFO keysizes`: live keys of the Redis types it reports, counted by
    /// type and by size bucket (the largest power of two not above the
    /// length; 0 for empty). Index by [`KEYSIZES_TYPES`]; the inner maps
    /// go bucket -> keys.
    pub fn keysizes_histogram(&self) -> [std::collections::BTreeMap<u64, u64>; 6] {
        let now = crate::clock::now();
        let mut hist: [std::collections::BTreeMap<u64, u64>; 6] = Default::default();
        for entry in self.table.entries() {
            if entry.expire_at().is_some_and(|t| t <= now) {
                continue;
            }
            let val = match &entry.val {
                RudisValue::Cooled(cv) => &cv.val,
                v => v,
            };
            let (ty, len) = match val {
                RudisValue::String(s) => (0, s.len()),
                RudisValue::Int(n) => (0, Self::format_i64(*n).len()),
                RudisValue::HyperLogLog(regs) => {
                    (0, crate::hll::hll_create_from_regs(regs, None).len())
                }
                RudisValue::List(l) => (1, l.len()),
                RudisValue::Set(s) => (2, s.len()),
                RudisValue::ZSet(z) => (3, z.len()),
                RudisValue::SmallHash(_) | RudisValue::Hash(_) => {
                    let all = match val {
                        RudisValue::SmallHash(h) => h.len(),
                        RudisValue::Hash(h) => h.len(),
                        _ => unreachable!(),
                    };
                    // Fields past their TTL not purged yet are gone already
                    // (Redis's active expiry would have removed them).
                    let expired = self
                        .hash_field_expires
                        .get(entry.key.as_slice())
                        .map_or(0, |f| f.values().filter(|&&t| t <= now).count());
                    match all.saturating_sub(expired) {
                        0 => continue,
                        n => (4, n),
                    }
                }
                RudisValue::Stream(s) => (5, s.len()),
                // On disk: not read back just for a histogram.
                RudisValue::Tiered(_) | RudisValue::Cooled(_) => continue,
            };
            let bucket = if len == 0 {
                0
            } else {
                1u64 << (63 - (len as u64).leading_zeros())
            };
            *hist[ty].entry(bucket).or_insert(0) += 1;
        }
        hist
    }

    /// The entry for `key` as stored, without lazy expiry, LRU updates or
    /// warming a cooled value: for read-only inspection (`DEBUG DIGEST-VALUE`).
    /// The caller decides what a passed deadline means.
    #[inline]
    pub fn peek_entry(&self, key: &[u8]) -> Option<&RudisEntry> {
        self.table
            .find_entry(key, hash_key(key))
            .map(|(_, entry)| entry)
    }

    /// See [`RudisFlatTable::segment_pattern`].
    pub fn segment_pattern(&self, seg: usize) -> Option<(u8, u64)> {
        self.table.segment_pattern(seg)
    }

    /// See [`RudisFlatTable::layout_epoch`].
    pub fn layout_epoch(&self) -> u64 {
        self.table.layout_epoch()
    }

    pub fn segment_count(&self) -> usize {
        self.table.segment_count()
    }

    pub fn segment_entries(&self, seg: usize) -> impl Iterator<Item = &RudisEntry> {
        self.table.segment_entries(seg)
    }

    #[inline(always)]
    pub fn prepare_key_lookup(&mut self, _key: &[u8], _hash: u64) {}

    /// Estimated memory this shard's keyspace holds: entry data plus the
    /// table's own slot arrays, directory and counters. O(1). An estimate
    /// kept by each command; it splits eviction fairly between shards and
    /// paces per-shard tiering, while the `maxmemory` limit itself is
    /// checked against allocator counters (see
    /// [`crate::tiering::TieringStats::real_used_total`]).
    #[inline]
    pub fn used_memory(&self) -> usize {
        self.data_bytes + self.table.struct_bytes()
    }

    /// Entry arena bytes allocated but free for reuse. See
    /// [`RudisFlatTable::free_arena_bytes`].
    #[inline]
    pub fn free_arena_bytes(&self) -> usize {
        self.table.free_arena_bytes()
    }

    /// Memory accounting for `MEMORY STATS`: the counters `used_memory` is
    /// built from, and the same figures recomputed from scratch (an O(n)
    /// walk of every segment and entry), so a drift between the incremental
    /// counters and reality shows up.
    pub fn memory_breakdown(&self) -> MemoryBreakdown {
        let mut dataset_exact = 0;
        for entry in self.entries() {
            dataset_exact += entry.key.heap_bytes() + entry.val.mem_bytes() + ENTRY_OVERHEAD;
        }
        MemoryBreakdown {
            keys: self.len(),
            dataset: self.data_bytes,
            dataset_estimate: self.table.dataset_estimate(),
            dataset_exact,
            table: self.table.struct_bytes(),
            table_exact: self.table.struct_bytes_exact(),
            free_arena: self.table.free_arena_bytes(),
        }
    }

    pub fn recalculate_used_memory(&mut self) -> usize {
        let mut total = 0;
        for entry in self.entries() {
            total += entry.key.heap_bytes() + entry.val.mem_bytes() + ENTRY_OVERHEAD;
        }
        self.data_bytes = total;
        self.used_memory()
    }

    /// Gives back table structure left over from deleted keys, a bounded
    /// step at a time; see [`RudisFlatTable::shrink_step`]. Collapses to a
    /// single small segment once the keyspace fits in one.
    /// Size of this table for splitting eviction between shards: structure
    /// plus [`RudisFlatTable::dataset_estimate`].
    #[inline]
    pub fn eviction_size(&self) -> usize {
        self.table.struct_bytes() + self.table.dataset_estimate()
    }

    /// See [`RudisFlatTable::refresh_data_step`].
    pub fn refresh_data_step(&mut self, budget: usize) -> usize {
        self.table.refresh_data_step(budget)
    }

    /// See [`RudisFlatTable::trim_step`]; keeps `used_memory` in step.
    pub fn trim_arena_step(&mut self, budget: usize) -> usize {
        self.table.trim_step(budget)
    }

    pub fn shrink_step(&mut self, max_merges: usize) -> usize {
        let merges = self.table.shrink_step(max_merges);
        if self.table.segments.len() > 1 && self.table.len() * 2 <= SEG_CAP {
            self.table.defrag();
        }
        merges
    }

    pub fn active_defrag(&mut self) -> usize {
        let freed = self.table.defrag();
        for entry in self.table.entries_mut() {
            match &mut entry.val {
                RudisValue::String(b) => {
                    if !b.is_empty() {
                        let fresh = CompactStr::new(&b.view());
                        *b = fresh;
                    }
                }
                RudisValue::SmallHash(pairs) => {
                    pairs.shrink_to_fit();
                }
                _ => {}
            }
        }
        self.recalculate_used_memory();
        freed
    }

    pub fn is_lazyfree_worthy(&self, key: &[u8]) -> bool {
        let h = hash_key(key);
        if let Some((_, entry)) = self.table.find_entry(key, h) {
            match &entry.val {
                RudisValue::Set(s) => s.len() > 64,
                RudisValue::List(l) => l.len() > 64,
                RudisValue::Hash(h) => h.len() > 64,
                RudisValue::ZSet(z) => z.len() > 64,
                RudisValue::Stream(s) => s.len() > 64 || !s.groups.is_empty(),
                _ => false,
            }
        } else {
            false
        }
    }

    #[inline]
    fn expire_slot(&mut self, slot_idx: usize) {
        if crate::connection::is_client_paused().is_some() {
            return;
        }
        // A read-only replica keeps the key (reads still see it as gone)
        // until its master's DEL: see `replication::hide_expired_keys`.
        if crate::replication::hide_expired_keys() {
            return;
        }
        if let Some(removed) = self.table.remove(slot_idx) {
            match &removed.val {
                RudisValue::Tiered(ptr) => self.dropped_tier.push((**ptr, false)),
                RudisValue::Cooled(cv) => self.dropped_tier.push((cv.ptr, true)),
                _ => {}
            }
            if removed.expire_at().is_some() {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
            let freed = removed.key.heap_bytes() + removed.val.mem_bytes() + ENTRY_OVERHEAD;
            self.data_bytes = self.data_bytes.saturating_sub(freed);
            inc_expired_keys();
            crate::replication::log_expired_key(removed.key.as_ref());
            if crate::connection::HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
                crate::connection::touch_watched_key_any_port(removed.key.as_ref());
            }
            if crate::connection::HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                crate::connection::notify_key_invalidation_any_port(removed.key.as_ref(), 0);
            }
            crate::connection::notify_keyspace_event(
                crate::connection::NOTIFY_EXPIRED,
                "expired",
                &removed.key,
            );
        }
    }

    #[inline(always)]
    fn check_expired_slot(&mut self, slot_idx: usize) -> bool {
        if self.num_expires == 0 {
            return false;
        }
        if crate::connection::access_expired_allowed() {
            return false;
        }
        let is_exp = if let Some(entry) = self.table.get_slot(slot_idx) {
            if let Some(expire_at) = entry.expire_at() {
                // A key of a slot being imported doesn't expire yet: its
                // TTL may still be updated by the source's stream.
                crate::clock::now() >= expire_at && !crate::asm::is_importing_key(&entry.key)
            } else {
                false
            }
        } else {
            false
        };

        if is_exp {
            self.expire_slot(slot_idx);
            true
        } else {
            false
        }
    }

    /// Attempts to evict one key under the specified eviction policy (allkeys-lru, volatile-lru, volatile-ttl, allkeys-random).
    /// Returns the number of bytes freed, or None if no evictable key was found.
    pub fn try_evict_one_key(&mut self, policy: &str) -> Option<usize> {
        self.try_evict_one_key_with(policy, 10, |_| {})
    }

    /// [`Self::try_evict_one_key`], comparing `samples` candidate keys
    /// (`maxmemory-samples`) and calling `on_evict` with the evicted key
    /// right after it is removed (before its `evicted` keyspace event), so
    /// the caller can propagate the deletion to the AOF and replicas.
    pub fn try_evict_one_key_with(
        &mut self,
        policy: &str,
        samples: usize,
        on_evict: impl FnOnce(&[u8]),
    ) -> Option<usize> {
        let bound = self.table.cursor_bound();
        if bound == 0 || self.table.is_empty() {
            return None;
        }

        let policy_lower = policy.to_lowercase();
        let is_volatile = policy_lower.starts_with("volatile");
        let by_lfu = policy_lower.contains("lfu");
        let by_age = policy_lower.contains("lru") || by_lfu;
        let now = lru_now();
        let mut max_age: u16 = 0;
        // Nothing is evictable, and the sampling loop below would otherwise
        // walk the entire table before concluding that.
        if is_volatile && self.num_expires == 0 {
            return None;
        }

        // Sample up to `samples` occupied slots starting at sample_cursor
        let samples = samples.max(1);
        let mut best_slot: Option<usize> = None;
        let mut min_ttl: Option<Instant> = None;
        let mut checked = 0;
        let mut attempts = 0;

        while checked < samples && attempts < bound {
            let cur = self.sample_cursor % bound;
            self.sample_cursor = (self.sample_cursor + 1) % bound;
            attempts += 1;
            let idx = self.table.cursor_to_global_idx(cur);

            if let Some(entry) = self.table.get_slot(idx) {
                // If volatile policy, key must have an expiration
                if is_volatile && entry.expire_at().is_none() {
                    continue;
                }
                // Keys of slots being imported are not ours to evict yet.
                if crate::asm::is_importing_key(&entry.key) {
                    continue;
                }

                if policy_lower.contains("ttl") {
                    if let Some(exp) = entry.expire_at()
                        && (min_ttl.is_none() || Some(exp) < min_ttl)
                    {
                        min_ttl = Some(exp);
                        best_slot = Some(idx);
                    }
                    checked += 1;
                } else if by_age {
                    // Sampled LRU / LFU (as Redis): evict the least
                    // recently / least frequently accessed sampled key.
                    let word = self.table.get_slot_last_access(idx);
                    let age = if by_lfu {
                        (u8::MAX - lfu_decayed_counter(word)) as u16
                    } else {
                        now.wrapping_sub(word)
                    };
                    if best_slot.is_none() || age > max_age {
                        max_age = age;
                        best_slot = Some(idx);
                    }
                    checked += 1;
                } else {
                    // Random sampling
                    best_slot = Some(idx);
                    checked += 1;
                }
            }
        }

        // A snapshot being built (SAVE, full sync, AOF rewrite) keeps the
        // key as it was: Redis's forked child still has an evicted key.
        // The callers set CURRENT_DB to this table's database.
        if let Some(slot_idx) = best_slot
            && crate::shard::aof_image_active()
            && let Some(entry) = self.table.get_slot(slot_idx)
        {
            let key = entry.key.clone();
            crate::shard::before_write_table(self, crate::connection::CURRENT_DB.get(), &key);
        }
        if let Some(slot_idx) = best_slot
            && let Some(removed) = self.table.remove(slot_idx)
        {
            match &removed.val {
                RudisValue::Tiered(ptr) => self.dropped_tier.push((**ptr, false)),
                RudisValue::Cooled(cv) => self.dropped_tier.push((cv.ptr, true)),
                _ => {}
            }
            if removed.expire_at().is_some() {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
            let freed = removed.key.heap_bytes() + removed.val.mem_bytes() + ENTRY_OVERHEAD;
            self.data_bytes = self.data_bytes.saturating_sub(freed);
            inc_evicted_keys();
            on_evict(removed.key.as_ref());
            if crate::connection::HAS_WATCHED_KEYS.load(atomic::Ordering::Relaxed) {
                crate::connection::touch_watched_key_any_port(removed.key.as_ref());
            }
            if crate::connection::HAS_TRACKING_CLIENTS.load(atomic::Ordering::Relaxed) {
                crate::connection::notify_key_invalidation_any_port(removed.key.as_ref(), 0);
            }
            crate::connection::notify_keyspace_event(
                crate::connection::NOTIFY_EVICTED,
                "evicted",
                &removed.key,
            );
            return Some(freed);
        }

        None
    }

    /// Whether `key` exists and has not expired, without touching it or
    /// deleting it if expired.
    pub fn key_is_live(&self, key: &[u8]) -> bool {
        match self.table.find_entry(key, hash_key(key)) {
            Some((_, entry)) => match entry.expire_at() {
                Some(expire_at) => {
                    crate::connection::access_expired_allowed() || crate::clock::now() < expire_at
                }
                None => true,
            },
            None => false,
        }
    }

    /// Whether `key` (expired or not) has a TTL; `None` if it is absent.
    pub fn key_has_expire(&self, key: &[u8]) -> Option<bool> {
        self.table
            .find_entry(key, hash_key(key))
            .map(|(_, e)| e.expire_at().is_some())
    }

    pub fn is_key_expired(&mut self, key: &[u8]) -> bool {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            self.check_expired_slot(idx)
        } else {
            false
        }
    }

    pub fn get_entry(&mut self, key: &[u8]) -> Option<(RudisValue, Option<Duration>)> {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return None;
            }
            if let Some(entry) = self.table.get_slot(idx) {
                let ttl = entry.expire_at().and_then(|exp| {
                    let now = crate::clock::now();
                    if exp > now {
                        Some(exp.duration_since(now))
                    } else {
                        None
                    }
                });
                let val = match &entry.val {
                    RudisValue::Cooled(cv) => cv.val.clone(),
                    other => other.clone(),
                };
                return Some((val, ttl));
            }
        }
        None
    }

    #[inline(always)]
    pub fn format_i64(n: i64) -> Bytes {
        match n {
            0 => Bytes::from_static(b"0"),
            1 => Bytes::from_static(b"1"),
            2 => Bytes::from_static(b"2"),
            3 => Bytes::from_static(b"3"),
            4 => Bytes::from_static(b"4"),
            5 => Bytes::from_static(b"5"),
            6 => Bytes::from_static(b"6"),
            7 => Bytes::from_static(b"7"),
            8 => Bytes::from_static(b"8"),
            9 => Bytes::from_static(b"9"),
            10 => Bytes::from_static(b"10"),
            -1 => Bytes::from_static(b"-1"),
            _ => {
                let mut buf = [0u8; 24];
                let mut i = buf.len();
                let val = n;
                let neg = val < 0;
                let mut uval = if neg {
                    if val == i64::MIN {
                        return Bytes::from_static(b"-9223372036854775808");
                    }
                    (-val) as u64
                } else {
                    val as u64
                };
                while uval > 0 {
                    i -= 1;
                    buf[i] = b'0' + (uval % 10) as u8;
                    uval /= 10;
                }
                if neg {
                    i -= 1;
                    buf[i] = b'-';
                }
                Bytes::copy_from_slice(&buf[i..])
            }
        }
    }

    #[inline(always)]
    pub fn parse_i64_bytes(bytes: &[u8]) -> Option<i64> {
        if bytes.is_empty() || bytes.len() > 20 {
            return None;
        }
        let (neg, s) = match bytes[0] {
            b'-' => (true, &bytes[1..]),
            b'+' => return None,
            _ => (false, bytes),
        };
        if s.is_empty() {
            return None;
        }
        if s.len() > 1 && s[0] == b'0' {
            return None;
        }
        let mut val: u64 = 0;
        for &b in s {
            if !b.is_ascii_digit() {
                return None;
            }
            val = val.checked_mul(10)?.checked_add((b - b'0') as u64)?;
        }
        if neg {
            if val == 0 {
                return None;
            }
            if val > (i64::MIN.unsigned_abs()) {
                return None;
            }
            if val == i64::MIN.unsigned_abs() {
                Some(i64::MIN)
            } else {
                Some(-(val as i64))
            }
        } else {
            if val > (i64::MAX as u64) {
                return None;
            }
            Some(val as i64)
        }
    }

    pub fn set_extended(
        &mut self,
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
        keepttl: bool,
    ) {
        let h = hash_key(&key);
        let _ = self.set_extended_with_hash(key, h, value, expire_in, keepttl);
    }

    #[inline(always)]
    pub fn set_ref_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        value: &Bytes,
        expire_in: Option<Duration>,
    ) -> Option<(TieredPointer, bool)> {
        let (existing, candidate_idx) = self.table.find_or_prepare_insert(key, h);
        if let Some(idx) = existing
            && let Some(entry) = self.table.get_slot_mut(idx)
            && Self::parse_i64_bytes(value).is_none()
            && let RudisValue::String(ref mut cs) = entry.val
            && cs.try_overwrite_in_place(value)
        {
            Self::update_entry_expiry(
                &mut self.num_expires,
                &mut self.data_bytes,
                entry,
                expire_in,
            );
            return None;
        }
        let val = if let Some(int_val) = Self::parse_i64_bytes(value) {
            RudisValue::Int(int_val)
        } else {
            RudisValue::String(CompactStr::from_bytes_ref(value))
        };
        self.set_prepared_with_hash(key, h, existing, candidate_idx, val, expire_in, false)
    }

    #[inline(always)]
    pub fn set_extended_with_hash(
        &mut self,
        key: Bytes,
        h: u64,
        value: Bytes,
        expire_in: Option<Duration>,
        keepttl: bool,
    ) -> Option<(TieredPointer, bool)> {
        if expire_in.is_none() && !keepttl {
            crate::hot_cache::update_or_invalidate_set(&key, h, &value);
        } else {
            crate::hot_cache::invalidate_hash(h);
        }
        let (existing, candidate_idx) = self.table.find_or_prepare_insert(&key, h);
        if let Some(idx) = existing
            && let Some(entry) = self.table.get_slot_mut(idx)
            && Self::parse_i64_bytes(&value).is_none()
            && let RudisValue::String(ref mut cs) = entry.val
            && cs.try_overwrite_in_place(&value)
        {
            if !keepttl {
                Self::update_entry_expiry(
                    &mut self.num_expires,
                    &mut self.data_bytes,
                    entry,
                    expire_in,
                );
            }
            return None;
        }
        let val = if let Some(int_val) = Self::parse_i64_bytes(&value) {
            RudisValue::Int(int_val)
        } else {
            // Own, exact-size copy for small values (measured: -21% memory per
            // small key, no SET throughput cost); large values (>= 32 KB) stay
            // zero-copy `CompactStr::Shared(Box::new(value))`.
            RudisValue::String(CompactStr::from(value))
        };
        self.set_prepared_with_hash(&key, h, existing, candidate_idx, val, expire_in, keepttl)
    }

    #[inline(always)]
    fn update_entry_expiry(
        num_expires: &mut usize,
        data_bytes: &mut usize,
        entry: &mut RudisEntry,
        expire_in: Option<Duration>,
    ) {
        let had_exp = entry.expire_at().is_some();
        let will_exp = expire_in.is_some();
        if !had_exp && !will_exp {
            return;
        }
        let old_key = entry.key.heap_bytes();
        if had_exp && !will_exp {
            *num_expires = num_expires.saturating_sub(1);
        } else if !had_exp && will_exp {
            *num_expires += 1;
        }
        entry.set_expire_at(expire_in.map(|d| crate::clock::now() + d));
        *data_bytes = data_bytes.saturating_sub(old_key) + entry.key.heap_bytes();
    }

    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn set_prepared_with_hash(
        &mut self,
        key: &[u8],
        h: u64,
        existing: Option<usize>,
        candidate_idx: usize,
        val: RudisValue,
        expire_in: Option<Duration>,
        keepttl: bool,
    ) -> Option<(TieredPointer, bool)> {
        let val_bytes = val.mem_bytes();
        if let Some(idx) = existing
            && let Some(entry) = self.table.get_slot_mut(idx)
        {
            let old_bytes = entry.val.mem_bytes();
            let old_tiered = match &entry.val {
                RudisValue::Tiered(ptr) => Some((**ptr, false)),
                RudisValue::Cooled(cv) => Some((cv.ptr, true)),
                _ => None,
            };
            entry.val = val;
            let old_key = entry.key.heap_bytes();
            if !keepttl {
                let had_exp = entry.expire_at().is_some();
                let will_exp = expire_in.is_some();
                if had_exp && !will_exp {
                    self.num_expires = self.num_expires.saturating_sub(1);
                } else if !had_exp && will_exp {
                    self.num_expires += 1;
                }
                entry.set_expire_at(expire_in.map(|d| crate::clock::now() + d));
            }
            self.data_bytes = self.data_bytes.saturating_sub(old_bytes + old_key)
                + val_bytes
                + entry.key.heap_bytes();
            if let Some((ptr, is_cooled)) = old_tiered {
                self.dropped_tier.push((ptr, is_cooled));
            }
            return old_tiered;
        }

        let expire_at = if keepttl {
            None
        } else {
            expire_in.map(|d| crate::clock::now() + d)
        };
        if expire_at.is_some() {
            self.num_expires += 1;
        }
        let entry = {
            // Same as the value above: don't keep the frame alive through the key.
            RudisEntry::new(CompactKey::new(key), val, Expiry::from(expire_at))
        };
        self.data_bytes += entry.key.heap_bytes() + val_bytes + ENTRY_OVERHEAD;
        self.table.insert_prepared(entry, h, candidate_idx);
        None
    }

    #[inline(always)]
    pub fn del(&mut self, key: &[u8]) -> bool {
        let h = hash_key(key);
        self.del_with_hash(key, h)
    }

    #[inline(always)]
    pub fn del_with_hash(&mut self, key: &[u8], hash: u64) -> bool {
        if self.table.items == 0 {
            return false;
        }
        if !self.hash_field_expires.is_empty() {
            self.hash_field_expires.remove(key);
        }
        if self.num_expires == 0 {
            if let Some((idx, entry)) = self.table.find_entry(key, hash) {
                let val_bytes = entry.val.mem_bytes();
                let freed = entry.key.heap_bytes() + val_bytes + ENTRY_OVERHEAD;
                self.data_bytes = self.data_bytes.saturating_sub(freed);
                let entry = self.table.remove_present(idx);
                match entry.val {
                    RudisValue::Tiered(ptr) => self.dropped_tier.push((*ptr, false)),
                    RudisValue::Cooled(cv) => self.dropped_tier.push((cv.ptr, true)),
                    RudisValue::String(_) | RudisValue::Int(_) => {}
                    other => self.recycle_value(other),
                }
                return true;
            }
            return false;
        }
        if let Some((idx, entry)) = self.table.find_entry(key, hash) {
            if let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return false;
            }
            let val_bytes = entry.val.mem_bytes();
            let freed = entry.key.heap_bytes() + val_bytes + ENTRY_OVERHEAD;
            self.data_bytes = self.data_bytes.saturating_sub(freed);
            let entry = self.table.remove_present(idx);
            if entry.expire_at().is_some() {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
            match entry.val {
                RudisValue::Tiered(ptr) => self.dropped_tier.push((*ptr, false)),
                RudisValue::Cooled(cv) => self.dropped_tier.push((cv.ptr, true)),
                RudisValue::String(_) | RudisValue::Int(_) => {}
                other => self.recycle_value(other),
            }
            return true;
        }
        false
    }

    #[inline(always)]
    pub fn exists(&mut self, key: &[u8]) -> bool {
        let h = hash_key(key);
        self.exists_with_hash(key, h)
    }

    #[inline(always)]
    pub fn exists_with_hash(&mut self, key: &[u8], hash: u64) -> bool {
        if self.num_expires == 0 {
            return self.table.contains(key, hash);
        }
        if let Some((idx, entry)) = self.table.find_entry(key, hash) {
            if let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                return false;
            }
            return true;
        }
        false
    }

    pub fn expire(
        &mut self,
        key: &[u8],
        duration: Duration,
        opts: crate::resp::ExpireOptions,
    ) -> bool {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return false;
            }
            let target_instant = crate::clock::now() + duration;
            if let Some(entry) = self.table.get_slot_mut(idx) {
                if opts.nx && entry.expire_at().is_some() {
                    return false;
                }
                if opts.xx && entry.expire_at().is_none() {
                    return false;
                }
                if opts.gt {
                    if entry.expire_at().is_none() {
                        return false;
                    }
                    if let Some(cur_exp) = entry.expire_at()
                        && target_instant <= cur_exp
                    {
                        return false;
                    }
                }
                if opts.lt
                    && let Some(cur_exp) = entry.expire_at()
                    && target_instant >= cur_exp
                {
                    return false;
                }
                if duration.is_zero() && !crate::connection::access_expired_allowed() {
                    self.expire_slot(idx);
                    return true;
                }
                let effective_instant = if duration.is_zero() {
                    expiry_base()
                } else {
                    target_instant
                };
                if entry.expire_at().is_none() {
                    self.num_expires += 1;
                }
                let old_key = entry.key.heap_bytes();
                entry.set_expire_at(Some(effective_instant));
                self.data_bytes = self.data_bytes.saturating_sub(old_key) + entry.key.heap_bytes();
                return true;
            }
        }
        false
    }

    pub fn persist(&mut self, key: &[u8]) -> bool {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return false;
            }
            if let Some(entry) = self.table.get_slot_mut(idx)
                && entry.expire_at().is_some()
            {
                let old_key = entry.key.heap_bytes();
                entry.set_expire_at(None);
                self.data_bytes = self.data_bytes.saturating_sub(old_key) + entry.key.heap_bytes();
                self.num_expires = self.num_expires.saturating_sub(1);
                return true;
            }
        }
        false
    }

    pub fn ttl(&mut self, key: &[u8], in_millis: bool) -> i64 {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return -2;
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match entry.expire_at() {
                    Some(expire_at) => {
                        let now = crate::clock::now();
                        if now >= expire_at {
                            self.check_expired_slot(idx);
                            -2
                        } else {
                            let diff = expire_at.duration_since(now);
                            if in_millis {
                                diff.as_millis() as i64
                            } else {
                                ((diff.as_millis() as i64) + 500) / 1000
                            }
                        }
                    }
                    None => -1,
                }
            } else {
                -2
            }
        } else {
            -2
        }
    }

    pub fn expiretime(&mut self, key: &[u8], in_millis: bool) -> i64 {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return -2;
            }
            if let Some(entry) = self.table.get_slot(idx) {
                match entry.expire_at() {
                    Some(expire_at) => {
                        let now = crate::clock::now();
                        if now >= expire_at {
                            self.check_expired_slot(idx);
                            -2
                        } else {
                            let diff = expire_at.duration_since(now);
                            let now_epoch = crate::clock::system_now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or(Duration::ZERO);
                            let target_epoch = now_epoch + diff;
                            // Nearest millisecond: the round trip through two
                            // clock reads can land a few µs either side of an
                            // absolute PXAT/PEXPIREAT time.
                            let ms = ((target_epoch.as_nanos() + 500_000) / 1_000_000) as i64;
                            if in_millis { ms } else { ms / 1000 }
                        }
                    }
                    None => -1,
                }
            } else {
                -2
            }
        } else {
            -2
        }
    }

    pub fn keys(&mut self, pattern: &[u8]) -> Vec<Bytes> {
        let mut res = Vec::new();
        // Walk cursor positions, not `0..capacity()`: global slot indices
        // are `seg << GLOBAL_IDX_SHIFT | local`, so a dense range covers
        // only part of a multi-segment table.
        for cur in 0..self.table.cursor_bound() {
            let i = self.table.cursor_to_global_idx(cur);
            if self.check_expired_slot(i) {
                continue;
            }
            if let Some(entry) = self.table.get_slot(i)
                && !crate::asm::is_importing_key(&entry.key)
                && crate::pubsub::glob_match(pattern, &entry.key)
            {
                res.push(entry.key.to_bytes());
            }
        }
        res
    }

    pub fn scan(
        &mut self,
        cursor: usize,
        pattern: Option<&[u8]>,
        count: usize,
        key_type: Option<&[u8]>,
    ) -> (usize, Vec<Bytes>) {
        let bound = self.table.cursor_bound();
        if bound == 0 {
            return (0, Vec::new());
        }
        if self.table.len() <= 8192 {
            let mut candidates: Vec<(usize, usize)> = Vec::with_capacity(self.table.len());
            // In cluster mode keys come slot by slot, as from Redis's
            // per-slot dictionaries: the slot leads the cursor value.
            let by_slot = crate::cluster::HAS_ACTIVE_CLUSTER.load(atomic::Ordering::Relaxed);
            for cur in 0..bound {
                let idx = self.table.cursor_to_global_idx(cur);
                if !self.check_expired_slot(idx)
                    && let Some(entry) = self.table.get_slot(idx)
                    && !crate::asm::is_importing_key(&entry.key)
                {
                    let h = xxhash_rust::xxh3::xxh3_64(&entry.key) as u32;
                    let eh = if by_slot {
                        let slot = crate::router::key_slot(&entry.key) as usize;
                        ((slot << 17) | (h as usize >> 15)) + 1
                    } else {
                        (h | 1) as usize
                    };
                    if cursor == 0 || eh >= cursor {
                        candidates.push((eh, idx));
                    }
                }
            }
            candidates.sort_unstable_by_key(|(eh, _)| *eh);
            let mut res = Vec::new();
            let mut next_cursor = 0usize;
            let mut inspected = 0usize;
            for (i, &(eh, idx)) in candidates.iter().enumerate() {
                if let Some(entry) = self.table.get_slot(idx) {
                    let matches = match pattern {
                        Some(pat) => crate::pubsub::glob_match(pat, &entry.key),
                        None => true,
                    };
                    let type_matches = match key_type {
                        Some(t) => {
                            let actual_type = match &entry.val {
                                RudisValue::String(_) | RudisValue::Int(_) => "string",
                                RudisValue::Hash(_) | RudisValue::SmallHash(_) => "hash",
                                RudisValue::List(_) => "list",
                                RudisValue::Set(_) => "set",
                                RudisValue::ZSet(_) => "zset",
                                RudisValue::HyperLogLog(_) => "string",
                                RudisValue::Stream(_) => "stream",
                                RudisValue::Tiered(ptr) => match ptr.value_type {
                                    0 => "string",
                                    1 => "list",
                                    2 => "set",
                                    3 => "zset",
                                    4 => "hash",
                                    5 => "string",
                                    6 => "stream",
                                    _ => "none",
                                },
                                RudisValue::Cooled(cv) => match &cv.val {
                                    RudisValue::String(_) | RudisValue::Int(_) => "string",
                                    RudisValue::Hash(_) | RudisValue::SmallHash(_) => "hash",
                                    RudisValue::List(_) => "list",
                                    RudisValue::Set(_) => "set",
                                    RudisValue::ZSet(_) => "zset",
                                    RudisValue::HyperLogLog(_) => "string",
                                    RudisValue::Stream(_) => "stream",
                                    _ => "none",
                                },
                            };
                            actual_type.as_bytes().eq_ignore_ascii_case(t)
                        }
                        None => true,
                    };
                    if matches && type_matches {
                        res.push(entry.key.to_bytes());
                    }
                }
                inspected += 1;
                // Keys sharing a cursor value go out together: a cursor
                // can't resume between them.
                if inspected >= count && candidates.get(i + 1).is_none_or(|n| n.0 != eh) {
                    for next_cand in &candidates[i + 1..] {
                        if next_cand.0 > eh {
                            next_cursor = next_cand.0;
                            break;
                        }
                    }
                    break;
                }
            }
            return (next_cursor, res);
        }
        if cursor >= bound {
            return (0, Vec::new());
        }
        let mut res = Vec::new();
        let mut cur = cursor;
        while cur < bound {
            let idx = self.table.cursor_to_global_idx(cur);
            if !self.check_expired_slot(idx)
                && let Some(entry) = self.table.get_slot(idx)
                && !crate::asm::is_importing_key(&entry.key)
            {
                let matches = match pattern {
                    Some(pat) => crate::pubsub::glob_match(pat, &entry.key),
                    None => true,
                };
                let type_matches = match key_type {
                    Some(t) => {
                        let actual_type = match &entry.val {
                            RudisValue::String(_) | RudisValue::Int(_) => "string",
                            RudisValue::Hash(_) | RudisValue::SmallHash(_) => "hash",
                            RudisValue::List(_) => "list",
                            RudisValue::Set(_) => "set",
                            RudisValue::ZSet(_) => "zset",
                            RudisValue::HyperLogLog(_) => "string",
                            RudisValue::Stream(_) => "stream",
                            RudisValue::Tiered(ptr) => match ptr.value_type {
                                0 => "string",
                                1 => "list",
                                2 => "set",
                                3 => "zset",
                                4 => "hash",
                                5 => "string",
                                6 => "stream",
                                _ => "none",
                            },
                            RudisValue::Cooled(cv) => match &cv.val {
                                RudisValue::String(_) | RudisValue::Int(_) => "string",
                                RudisValue::Hash(_) | RudisValue::SmallHash(_) => "hash",
                                RudisValue::List(_) => "list",
                                RudisValue::Set(_) => "set",
                                RudisValue::ZSet(_) => "zset",
                                RudisValue::HyperLogLog(_) => "string",
                                RudisValue::Stream(_) => "stream",
                                _ => "none",
                            },
                        };
                        actual_type.as_bytes().eq_ignore_ascii_case(t)
                    }
                    None => true,
                };
                if matches && type_matches {
                    res.push(entry.key.to_bytes());
                }
            }
            cur += 1;
            if res.len() >= count {
                break;
            }
        }
        let next_cursor = if cur >= bound { 0 } else { cur };
        (next_cursor, res)
    }

    pub fn random_key(&mut self) -> Option<Bytes> {
        let bound = self.table.cursor_bound();
        if self.table.is_empty() || bound == 0 {
            return None;
        }
        let start = self.next_rand() % bound;
        for i in 0..bound {
            let cur = (start + i) % bound;
            let idx = self.table.cursor_to_global_idx(cur);
            if crate::connection::is_client_paused().is_none() && self.check_expired_slot(idx) {
                continue;
            }
            if let Some(entry) = self.table.get_slot(idx)
                && !crate::asm::is_importing_key(&entry.key)
            {
                return Some(entry.key.to_bytes());
            }
        }
        None
    }

    #[inline(always)]
    pub fn next_rand(&mut self) -> usize {
        self.sample_cursor = self.sample_cursor.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.sample_cursor as u64;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        (z ^ (z >> 31)) as usize
    }

    pub fn flushdb(&mut self) {
        for entry in self.table.entries() {
            match &entry.val {
                RudisValue::Tiered(ptr) => self.dropped_tier.push((**ptr, false)),
                RudisValue::Cooled(cv) => self.dropped_tier.push((cv.ptr, true)),
                _ => {}
            }
        }
        self.table.clear();
        self.hash_field_expires.clear();
        self.num_expires = 0;
        self.data_bytes = 0;
    }

    pub fn dbsize(&mut self) -> usize {
        self.table.len()
    }

    /// Drops up to `segments` of this (detached) table's segments; returns
    /// whether any are left. Lets a big table be freed a piece at a time.
    pub fn drop_segments(&mut self, segments: usize) -> bool {
        for _ in 0..segments {
            if self.table.segments.pop().is_none() {
                return false;
            }
        }
        !self.table.segments.is_empty()
    }

    /// [`Self::dbsize`] without the keys of slots being imported (which
    /// clients can't see yet): what DBSIZE reports.
    pub fn visible_dbsize(&mut self) -> usize {
        let total = self.table.len();
        if !crate::asm::importing_any() || total == 0 {
            return total;
        }
        let hidden: usize = crate::asm::importing_slots()
            .into_iter()
            .map(|s| self.table.slot_count(s) as usize)
            .sum();
        total.saturating_sub(hidden)
    }

    pub fn type_of(&mut self, key: &[u8]) -> &'static str {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return "none";
            }
            if let Some(entry) = self.table.get_slot(idx) {
                let val_ref = match &entry.val {
                    RudisValue::Cooled(cv) => &cv.val,
                    other => other,
                };
                match val_ref {
                    RudisValue::String(_) | RudisValue::Int(_) => "string",
                    RudisValue::Hash(_) | RudisValue::SmallHash(_) => "hash",
                    RudisValue::List(_) => "list",
                    RudisValue::Set(_) => "set",
                    RudisValue::ZSet(_) => "zset",
                    RudisValue::HyperLogLog(_) => "string",
                    RudisValue::Stream(_) => "stream",
                    RudisValue::Tiered(ptr) => match ptr.value_type {
                        0 => "string",
                        1 => "list",
                        2 => "set",
                        3 => "zset",
                        4 => "hash",
                        5 => "string",
                        6 => "stream",
                        _ => "string",
                    },
                    RudisValue::Cooled(_) => unreachable!(),
                }
            } else {
                "none"
            }
        } else {
            "none"
        }
    }

    #[inline]
    pub fn is_tiered(&mut self, key: &[u8]) -> Option<TieredPointer> {
        let h = hash_key(key);
        let idx = self.table.find(key, h)?;
        if self.check_expired_slot(idx) {
            return None;
        }
        let entry = self.table.get_slot(idx)?;
        if let RudisValue::Tiered(ptr) = &entry.val {
            Some(**ptr)
        } else {
            None
        }
    }

    /// Turns a cooled `key` back into a plain in-memory value (dropping its
    /// disk copy). Returns whether it was cooled.
    pub fn warm_key(&mut self, key: &[u8]) -> bool {
        let h = hash_key(key);
        match self.table.find(key, h) {
            Some(idx)
                if matches!(
                    self.table.get_slot(idx).map(|e| &e.val),
                    Some(RudisValue::Cooled(_))
                ) =>
            {
                self.warm_slot(idx);
                true
            }
            _ => false,
        }
    }

    #[inline]
    pub fn is_cooled(&mut self, key: &[u8]) -> Option<TieredPointer> {
        let h = hash_key(key);
        let idx = self.table.find(key, h)?;
        if self.check_expired_slot(idx) {
            return None;
        }
        let entry = self.table.get_slot(idx)?;
        if let RudisValue::Cooled(cv) = &entry.val {
            Some(cv.ptr)
        } else {
            None
        }
    }

    #[inline]
    pub fn set_tiered_pointer(&mut self, key: &[u8], ptr: TieredPointer) -> bool {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && let Some(entry) = self.table.get_slot_mut(idx)
        {
            let old_bytes = entry.val.mem_bytes();
            entry.val = RudisValue::Tiered(Box::new(ptr));
            let new_bytes = entry.val.mem_bytes();
            self.data_bytes = self.data_bytes.saturating_sub(old_bytes) + new_bytes;
            return true;
        }
        false
    }

    /// Swaps in a spill's pointer only if the key still holds the value that
    /// was stashed (`payload`, from `get_value_for_spill`): a write, delete
    /// or expiry during the stash's I/O wins over the stale copy.
    pub fn set_spilled_pointer_if_unchanged(
        &mut self,
        key: &[u8],
        payload: &[u8],
        ptr: TieredPointer,
        cooled: bool,
    ) -> bool {
        if self
            .get_value_for_spill(key)
            .is_none_or(|(current, _)| current != payload)
        {
            return false;
        }
        if cooled {
            self.set_cooled_pointer(key, ptr)
        } else {
            self.set_tiered_pointer(key, ptr)
        }
    }

    #[inline]
    pub fn set_cooled_pointer(&mut self, key: &[u8], ptr: TieredPointer) -> bool {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && let Some(entry) = self.table.get_slot_mut(idx)
            && !matches!(entry.val, RudisValue::Tiered(_) | RudisValue::Cooled(_))
        {
            let old_val = std::mem::replace(&mut entry.val, RudisValue::Tiered(Box::new(ptr)));
            entry.val = RudisValue::Cooled(Box::new(CooledValue { ptr, val: old_val }));
            self.data_bytes += 24;
            return true;
        }
        false
    }

    #[inline]
    pub fn restore_tiered_value(&mut self, key: &[u8], val: RudisValue) -> bool {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && let Some(entry) = self.table.get_slot_mut(idx)
            && let RudisValue::Tiered(ptr) = &entry.val
        {
            let val_bytes = val.mem_bytes();
            entry.val = RudisValue::Cooled(Box::new(CooledValue { ptr: **ptr, val }));
            self.data_bytes += val_bytes;
            return true;
        }
        false
    }

    #[inline]
    pub fn decommit_cooled_key(&mut self, key: &[u8]) -> Option<(TieredPointer, usize)> {
        let h = hash_key(key);
        let idx = self.table.find(key, h)?;
        let entry = self.table.get_slot_mut(idx)?;
        if let RudisValue::Cooled(cv) = &entry.val {
            let p = cv.ptr;
            let val = &cv.val;
            let freed = val.approx_bytes();
            let freed_mem = val.mem_bytes();
            entry.val = RudisValue::Tiered(Box::new(p));
            self.data_bytes = self.data_bytes.saturating_sub(freed_mem);
            Some((p, freed))
        } else {
            None
        }
    }

    pub fn decommit_all_cooled(&mut self) -> (usize, u64) {
        let mut count = 0;
        let mut total_freed = 0u64;
        for entry in self.table.entries_mut() {
            if let RudisValue::Cooled(cv) = &entry.val {
                let p = cv.ptr;
                let val = &cv.val;
                let freed = val.approx_bytes() as u64;
                let freed_mem = val.mem_bytes();
                entry.val = RudisValue::Tiered(Box::new(p));
                self.data_bytes = self.data_bytes.saturating_sub(freed_mem);
                total_freed += freed;
                count += 1;
            }
        }
        (count, total_freed)
    }

    pub fn get_hot_keys_for_spill(&mut self, limit: usize) -> Vec<Bytes> {
        let mut hot = Vec::with_capacity(limit);
        let total_slots = self.table.cursor_bound();
        if total_slots == 0 {
            return hot;
        }
        let start = self.spill_cursor % total_slots;
        let mut cur = start;
        // Bounded scan: callers loop and the cursor persists, so a sparse
        // table is covered over several calls rather than in one walk.
        for _ in 0..total_slots.min(limit.saturating_mul(64).max(4096)) {
            let idx = self.table.cursor_to_global_idx(cur);
            if let Some(entry) = self.table.get_slot(idx)
                && !matches!(entry.val, RudisValue::Tiered(_) | RudisValue::Cooled(_))
                // Spilling a value smaller than this grows memory: the tier
                // pointer left behind outweighs it.
                && entry.val.approx_bytes() >= MIN_SPILL_VALUE_BYTES
            {
                hot.push(entry.key.to_bytes());
                if hot.len() >= limit {
                    self.spill_cursor = (cur + 1) % total_slots;
                    return hot;
                }
            }
            cur = (cur + 1) % total_slots;
        }
        self.spill_cursor = cur;
        hot
    }

    #[inline]
    pub fn get_value_for_spill(&mut self, key: &[u8]) -> Option<(Vec<u8>, u8)> {
        let h = hash_key(key);
        let idx = self.table.find(key, h)?;
        if self.check_expired_slot(idx) {
            return None;
        }
        let entry = self.table.get_slot(idx)?;
        let val_ref = match &entry.val {
            RudisValue::Tiered(_) | RudisValue::Cooled(_) => return None,
            other => other,
        };
        let mut payload = Vec::new();
        Self::serialize_val_payload(val_ref, &mut payload);
        let val_type = match val_ref {
            RudisValue::String(_) | RudisValue::Int(_) => 0u8,
            RudisValue::List(_) => 1u8,
            RudisValue::Set(_) => 2u8,
            RudisValue::ZSet(_) => 3u8,
            RudisValue::SmallHash(_) | RudisValue::Hash(_) => 4u8,
            RudisValue::HyperLogLog(_) => 5u8,
            RudisValue::Stream(_) => 6u8,
            _ => unreachable!(),
        };
        Some((payload, val_type))
    }

    pub fn touch(&mut self, keys: &[Bytes]) -> usize {
        let mut count = 0;
        for k in keys {
            let h = hash_key(k);
            if let Some(idx) = self.table.find(k, h)
                && !self.check_expired_slot(idx)
            {
                self.table.touch_slot(idx);
                count += 1;
            }
        }
        count
    }

    #[inline(always)]
    pub fn touch_with_hash(&mut self, key: &[u8], h: u64) -> bool {
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
        {
            self.table.touch_slot(idx);
            true
        } else {
            false
        }
    }

    pub fn idletime(&mut self, key: &[u8]) -> Option<u64> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
        {
            let last = self.table.get_slot_last_access(idx);
            Some(lru_now().wrapping_sub(last) as u64)
        } else {
            None
        }
    }

    /// `OBJECT FREQ`: the key's decayed LFU counter (without counting this
    /// lookup as an access).
    pub fn lfu_freq(&mut self, key: &[u8]) -> Option<u8> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
        {
            Some(lfu_decayed_counter(self.table.get_slot_last_access(idx)))
        } else {
            None
        }
    }

    /// RESTORE IDLETIME / FREQ (Redis `objectSetLRUOrLFU`): under an LFU
    /// policy `freq` becomes the key's counter; otherwise `idle` seconds
    /// back-date its access clock (capped at what the 16-bit clock holds).
    /// A value for the other kind of policy is ignored, as in Redis.
    pub fn set_lru_or_lfu(&mut self, key: &[u8], freq: Option<u8>, idle: Option<u64>) {
        let lfu = LFU_ACTIVE.load(atomic::Ordering::Relaxed);
        let word = match (lfu, freq, idle) {
            (true, Some(f), _) => ((lfu_minutes() as u16) << 8) | f as u16,
            (false, _, Some(idle)) => lru_now().wrapping_sub(idle.min(u16::MAX as u64) as u16),
            _ => return,
        };
        if let Some(idx) = self.table.find(key, hash_key(key)) {
            self.table.set_slot_last_access(idx, word);
        }
    }

    pub fn lru_and_idletime(&mut self, key: &[u8]) -> Option<(u32, u64)> {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
        {
            let last = self.table.get_slot_last_access(idx);
            Some((last as u32, lru_now().wrapping_sub(last) as u64))
        } else {
            None
        }
    }

    pub fn rename(&mut self, src: &[u8], dst: Bytes, nx: bool) -> Result<bool, &'static str> {
        if src == dst.as_ref() {
            let h = hash_key(src);
            if let Some(idx) = self.table.find(src, h)
                && !self.check_expired_slot(idx)
            {
                return if nx { Ok(false) } else { Ok(true) };
            }
            return Err("no such key");
        }

        let h_src = hash_key(src);
        let src_idx = match self.table.find(src, h_src) {
            Some(idx) => {
                if self.check_expired_slot(idx) {
                    return Err("no such key");
                }
                idx
            }
            None => return Err("no such key"),
        };

        if nx {
            let h_dst = hash_key(&dst);
            if let Some(dst_idx) = self.table.find(&dst, h_dst)
                && !self.check_expired_slot(dst_idx)
            {
                return Ok(false);
            }
        }

        // Remove src
        let mut entry = self.table.remove(src_idx).unwrap();

        // If dst exists, remove it first (releasing its accounting).
        let h_dst = hash_key(&dst);
        if let Some(dst_idx) = self.table.find(&dst, h_dst)
            && let Some(old) = self.table.remove(dst_idx)
        {
            match &old.val {
                RudisValue::Tiered(ptr) => self.dropped_tier.push((**ptr, false)),
                RudisValue::Cooled(cv) => self.dropped_tier.push((cv.ptr, true)),
                _ => {}
            }
            if old.expire_at().is_some() {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
            let freed = old.key.heap_bytes() + old.val.mem_bytes() + ENTRY_OVERHEAD;
            self.data_bytes = self.data_bytes.saturating_sub(freed);
            self.recycle_value(old.val);
        }

        // Update entry key to dst and insert. The TTL lives in the key, so
        // carry it over; the new key may differ in heap size.
        let old_key = entry.key.heap_bytes();
        entry.key = CompactKey::with_ttl(&dst, entry.key.ttl());
        self.data_bytes = self.data_bytes.saturating_sub(old_key) + entry.key.heap_bytes();
        // Hash field TTLs move with the value. They used to stay under the
        // old name (the renamed hash's fields never expired, and a hash
        // created later under that name took them on) and the replaced
        // value's stayed on the new name.
        if !self.hash_field_expires.is_empty() {
            let moved = self.hash_field_expires.remove(src);
            match moved {
                Some(ttls) => {
                    self.hash_field_expires.insert(dst.clone(), ttls);
                }
                None => {
                    self.hash_field_expires.remove(dst.as_ref());
                }
            }
        }
        self.table.insert(entry);

        Ok(true)
    }

    pub fn copy(&mut self, src: &[u8], dst: Bytes, replace: bool) -> Result<bool, &'static str> {
        self.copy_with_hydrated(src, dst, replace, None)
    }

    pub fn copy_with_hydrated(
        &mut self,
        src: &[u8],
        dst: Bytes,
        replace: bool,
        hydrated: Option<RudisValue>,
    ) -> Result<bool, &'static str> {
        if src == dst.as_ref() {
            return Err("source and destination objects are the same");
        }

        let h_src = hash_key(src);
        if let Some(src_idx) = self.table.find(src, h_src) {
            if self.check_expired_slot(src_idx) {
                return Ok(false);
            }
        } else {
            return Ok(false);
        }

        let (_, entry) = self.table.find_entry(src, h_src).unwrap();
        // Never clone a Tiered/Cooled pointer across two keys: deleting both
        // would free the same disk extent twice.
        let val = match &entry.val {
            RudisValue::Tiered(_) => match hydrated {
                Some(v) => v,
                None => return Ok(false),
            },
            RudisValue::Cooled(cv) => cv.val.clone(),
            other => other.clone(),
        };
        let expire_at = entry.expire_at();

        let h_dst = hash_key(&dst);
        if let Some(dst_idx) = self.table.find(&dst, h_dst) {
            if self.check_expired_slot(dst_idx) {
                // Was expired and removed
            } else if !replace {
                return Ok(false);
            } else if let Some(removed) = self.table.remove(dst_idx)
                && removed.expire_at().is_some()
            {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
        }

        if expire_at.is_some() {
            self.num_expires += 1;
        }
        // The copy carries the source's hash field TTLs, and none of the
        // value it replaced (both used to go wrong: the copy's fields never
        // expired, and a replaced hash's TTLs applied to the new value).
        if !self.hash_field_expires.is_empty() {
            let src_ttls = self.hash_field_expires.get(src).cloned();
            match src_ttls {
                Some(ttls) => {
                    self.hash_field_expires.insert(dst.clone(), ttls);
                }
                None => {
                    self.hash_field_expires.remove(dst.as_ref());
                }
            }
        }
        let entry = RudisEntry::new(CompactKey::new(&dst), val, Expiry::from(expire_at));
        self.table.insert(entry);
        Ok(true)
    }

    fn slice_range(slice: &[u8], mut start: i64, mut end: i64) -> Result<Bytes, &'static str> {
        let n = slice.len() as i64;
        if n == 0 {
            return Ok(Bytes::new());
        }
        if start < 0 && end < 0 && start > end {
            return Ok(Bytes::new());
        }
        if start < 0 {
            start += n;
        }
        if end < 0 {
            end += n;
        }
        if start < 0 {
            start = 0;
        }
        if end < 0 {
            end = 0;
        }
        if end >= n {
            end = n - 1;
        }
        if start > end {
            return Ok(Bytes::new());
        }
        let start_u = start as usize;
        let end_u = end as usize;
        Ok(Bytes::copy_from_slice(&slice[start_u..=end_u]))
    }

    /// Fields of `key` a read-only replica's clients must not see: past
    /// their deadline, but kept (see [`Self::purge_expired_hash_fields`])
    /// until the master's HDEL arrives. Redis replicas answer reads the
    /// same way. Empty on a master, and while the master's stream applies.
    fn replica_hidden_fields(&self, key: &[u8]) -> HiddenFields {
        if !crate::replication::hide_expired_keys() {
            return HiddenFields::default();
        }
        self.expired_fields_view(key)
    }

    pub fn object_encoding(&mut self, key: &[u8]) -> Option<&'static str> {
        let h = hash_key(key);
        crate::hot_cache::invalidate_hash(h);
        if let Some(idx) = self.table.find(key, h) {
            if self.check_expired_slot(idx) {
                return None;
            }
            if let Some(entry) = self.table.get_slot(idx) {
                return match &entry.val {
                    RudisValue::String(s) => {
                        if std::str::from_utf8(&s.view())
                            .ok()
                            .and_then(|t| t.parse::<i64>().ok())
                            .is_some()
                        {
                            Some("int")
                        } else {
                            Some("raw")
                        }
                    }
                    RudisValue::Int(_) => Some("int"),
                    RudisValue::SmallHash(_) => Some("listpack"),
                    RudisValue::Hash(_) => Some("hashtable"),
                    RudisValue::List(l) => Some(list_encoding(l)),
                    RudisValue::Set(s) => match &**s {
                        RudisSet::Small(_) => Some("intset"),
                        RudisSet::Full(_) => Some("hashtable"),
                    },
                    RudisValue::ZSet(z) => match &**z {
                        RudisZSet::Small(_) => Some("listpack"),
                        RudisZSet::Full(_) => Some("skiplist"),
                    },
                    RudisValue::Stream(_) => Some("stream"),
                    _ => Some("raw"),
                };
            }
        }
        None
    }

    pub fn write_lrange_resp(
        &mut self,
        key: &[u8],
        mut start: i64,
        mut stop: i64,
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::connection::write_resp_array_header(out, 0);
                return Ok(());
            }
            match &entry.val {
                RudisValue::List(deque) => {
                    let n = deque.len() as i64;
                    if n == 0 {
                        crate::connection::write_resp_array_header(out, 0);
                        return Ok(());
                    }
                    if start < 0 {
                        start = (n + start).max(0);
                    }
                    if stop < 0 {
                        stop += n;
                    }
                    if start > stop || start >= n {
                        crate::connection::write_resp_array_header(out, 0);
                        return Ok(());
                    }
                    let start_u = start.max(0) as usize;
                    let stop_u = (stop.min(n - 1) as usize).max(start_u);
                    let count = stop_u - start_u + 1;
                    crate::connection::write_resp_array_header(out, count);
                    for v in deque.iter_from(start_u).take(stop_u - start_u + 1) {
                        crate::connection::write_resp_bulk(out, v);
                    }
                    return Ok(());
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }
        crate::connection::write_resp_array_header(out, 0);
        Ok(())
    }

    #[inline(always)]
    pub fn write_sismember_resp(
        &mut self,
        key: &[u8],
        member: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                out.extend_from_slice(b":0\r\n");
                return Ok(());
            }
            match &entry.val {
                RudisValue::Set(set) => {
                    if set.contains(member) {
                        out.extend_from_slice(b":1\r\n");
                    } else {
                        out.extend_from_slice(b":0\r\n");
                    }
                    Ok(())
                }
                _ => Err(errors::WRONGTYPE),
            }
        } else {
            out.extend_from_slice(b":0\r\n");
            Ok(())
        }
    }

    /// Keys in `slot`, not-yet-reaped expired ones included (as Valkey's
    /// per-slot dict sizes).
    pub fn slot_key_count(&mut self, slot: u16) -> u32 {
        if self.table.items == 0 {
            return 0;
        }
        self.table.slot_count(slot)
    }

    pub fn count_keys_in_slot(&mut self, slot: u16) -> usize {
        if self.table.items == 0 || crate::asm::is_importing_slot(slot) {
            return 0;
        }
        let slot_count = self.table.slot_count(slot) as usize;
        if slot_count == 0 {
            return 0;
        }
        if self.num_expires == 0 {
            return slot_count;
        }
        let now = crate::clock::now();
        let mut count = 0;
        let mut expired_indices = Vec::new();
        for (idx, opt) in self.table.enumerate_slots() {
            if let Some(entry) = opt
                && crate::router::key_slot(&entry.key) == slot
            {
                if let Some(exp) = entry.expire_at()
                    && now >= exp
                {
                    expired_indices.push(idx);
                    continue;
                }
                count += 1;
            }
        }
        for idx in expired_indices {
            if let Some(removed) = self.table.remove(idx)
                && removed.expire_at().is_some()
            {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
        }
        count
    }

    pub fn get_keys_in_slot(&mut self, slot: u16, count: usize) -> Vec<Bytes> {
        // Keys of a slot being imported don't exist for clients yet.
        if crate::asm::is_importing_slot(slot) {
            return Vec::new();
        }
        self.slot_keys(slot, count)
    }

    /// Up to `count` keys of `slot` (expired ones are deleted on the way),
    /// whether or not the slot is being imported.
    pub fn slot_keys(&mut self, slot: u16, count: usize) -> Vec<Bytes> {
        if self.table.items == 0 || self.table.slot_count(slot) == 0 {
            return Vec::new();
        }
        let mut result = Vec::new();
        let mut expired_indices = Vec::new();
        let now = if self.num_expires > 0 {
            Some(crate::clock::now())
        } else {
            None
        };
        for (idx, opt) in self.table.enumerate_slots() {
            if let Some(entry) = opt
                && crate::router::key_slot(&entry.key) == slot
            {
                if let (Some(now_inst), Some(exp)) = (now, entry.expire_at())
                    && now_inst >= exp
                {
                    expired_indices.push(idx);
                    continue;
                }
                result.push(entry.key.to_bytes());
                if result.len() >= count {
                    break;
                }
            }
        }
        for idx in expired_indices {
            if let Some(removed) = self.table.remove(idx)
                && removed.expire_at().is_some()
            {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
        }
        result
    }

    /// One step of a pass over the table collecting the keys whose slot is
    /// in `slots` (a 16384-bit set): looks at up to `budget` positions from
    /// `cursor` (segment, position), which it advances. Returns the keys
    /// and whether the pass reached the end of the table. Deleting keys
    /// between steps may move others behind the cursor, so a caller that
    /// must catch every key repeats the pass until the slots are empty.
    pub fn keys_in_slot_set_step(
        &self,
        slots: &[u64; 256],
        cursor: &mut (usize, usize),
        budget: usize,
    ) -> (Vec<Bytes>, bool) {
        let mut out = Vec::new();
        let mut scanned = 0;
        let segments = &self.table.segments;
        while cursor.0 < segments.len() {
            let seg = &segments[cursor.0];
            let n = seg.slot_count();
            while cursor.1 < n {
                if let Some(entry) = seg.slot_entry(cursor.1) {
                    let s = crate::router::key_slot(&entry.key) as usize;
                    if slots[s >> 6] >> (s & 63) & 1 == 1 {
                        out.push(entry.key.to_bytes());
                    }
                }
                cursor.1 += 1;
                scanned += 1;
                if scanned >= budget {
                    return (out, false);
                }
            }
            cursor.0 += 1;
            cursor.1 = 0;
        }
        (out, true)
    }

    /// The keys in the slots of `ranges`, in one pass over the table.
    pub fn keys_in_slot_ranges(&mut self, ranges: &[(u16, u16)]) -> Vec<Bytes> {
        let mut out = Vec::new();
        if self.table.items == 0 {
            return out;
        }
        for (_, opt) in self.table.enumerate_slots() {
            if let Some(entry) = opt {
                let slot = crate::router::key_slot(&entry.key);
                if ranges.iter().any(|&(s, e)| slot >= s && slot <= e) {
                    out.push(entry.key.to_bytes());
                }
            }
        }
        out
    }

    pub fn flush_slots(&mut self, ranges: &[(u16, u16)]) -> usize {
        let mut to_remove = Vec::new();
        for (idx, opt) in self.table.enumerate_slots() {
            if let Some(entry) = opt {
                let slot = crate::router::key_slot(&entry.key);
                for &(start, end) in ranges {
                    if slot >= start && slot <= end {
                        to_remove.push(idx);
                        break;
                    }
                }
            }
        }
        let count = to_remove.len();
        for idx in to_remove {
            if let Some(removed) = self.table.remove(idx)
                && removed.expire_at().is_some()
            {
                self.num_expires = self.num_expires.saturating_sub(1);
            }
        }
        count
    }

    // =========================================================================
    // SORTED SET (ZSET) OPERATIONS
    // =========================================================================

    pub fn write_zrange_resp(
        &mut self,
        key: &[u8],
        opts: &ZRangeOpts,
        is_resp3: bool,
        out: &mut Vec<u8>,
    ) -> Result<(), &'static str> {
        if opts.by_score || opts.by_lex {
            let items = self.zrange(key, opts)?;
            if opts.with_scores {
                if is_resp3 {
                    crate::connection::write_resp_array_header(out, items.len());
                    for (m, s) in items {
                        out.extend_from_slice(b"*2\r\n");
                        crate::connection::write_resp_bulk(out, &m);
                        crate::connection::write_resp_score(out, s);
                    }
                } else {
                    crate::connection::write_resp_array_header(out, items.len() * 2);
                    for (m, s) in items {
                        crate::connection::write_resp_bulk(out, &m);
                        crate::connection::write_resp_score(out, s);
                    }
                }
            } else {
                crate::connection::write_resp_array_header(out, items.len());
                for (m, _) in items {
                    crate::connection::write_resp_bulk(out, &m);
                }
            }
            return Ok(());
        }

        let h = hash_key(key);
        if let Some((idx, entry)) = self.table.find_entry(key, h) {
            if self.num_expires > 0
                && let Some(expire_at) = entry.expire_at()
                && !crate::connection::access_expired_allowed()
                && crate::clock::now() >= expire_at
            {
                self.expire_slot(idx);
                crate::connection::write_resp_array_header(out, 0);
                return Ok(());
            }
            match &entry.val {
                RudisValue::ZSet(zset_box) => {
                    let zset = &**zset_box;
                    let n = zset.len();
                    if n == 0 {
                        crate::connection::write_resp_array_header(out, 0);
                        return Ok(());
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
                        crate::connection::write_resp_array_header(out, 0);
                        return Ok(());
                    }
                    let start_u = start.max(0) as usize;
                    let stop_u = (stop.min(n_i - 1) as usize).max(start_u);
                    let limit = stop_u - start_u + 1;

                    if opts.with_scores {
                        if is_resp3 {
                            crate::connection::write_resp_array_header(out, limit);
                            match zset {
                                RudisZSet::Small(v) => {
                                    if opts.rev {
                                        for (OrderedScore(s), m) in
                                            v.iter_rev().skip(start_u).take(limit)
                                        {
                                            out.extend_from_slice(b"*2\r\n");
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    } else {
                                        for (OrderedScore(s), m) in
                                            v.iter().skip(start_u).take(limit)
                                        {
                                            out.extend_from_slice(b"*2\r\n");
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    }
                                }
                                RudisZSet::Full(tree) => {
                                    if opts.rev {
                                        for (OrderedScore(s), m) in
                                            tree.iter().rev().skip(start_u).take(limit)
                                        {
                                            out.extend_from_slice(b"*2\r\n");
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    } else {
                                        for (OrderedScore(s), m) in
                                            tree.iter().skip(start_u).take(limit)
                                        {
                                            out.extend_from_slice(b"*2\r\n");
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    }
                                }
                            }
                        } else {
                            crate::connection::write_resp_array_header(out, limit * 2);
                            match zset {
                                RudisZSet::Small(v) => {
                                    if opts.rev {
                                        for (OrderedScore(s), m) in
                                            v.iter_rev().skip(start_u).take(limit)
                                        {
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    } else {
                                        for (OrderedScore(s), m) in
                                            v.iter().skip(start_u).take(limit)
                                        {
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    }
                                }
                                RudisZSet::Full(tree) => {
                                    if opts.rev {
                                        for (OrderedScore(s), m) in
                                            tree.iter().rev().skip(start_u).take(limit)
                                        {
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    } else {
                                        for (OrderedScore(s), m) in
                                            tree.iter().skip(start_u).take(limit)
                                        {
                                            crate::connection::write_resp_bulk(out, m);
                                            crate::connection::write_resp_score(out, s);
                                        }
                                    }
                                }
                            }
                        }
                    } else {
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
                    }
                    return Ok(());
                }
                _ => {
                    return Err(errors::WRONGTYPE);
                }
            }
        }
        crate::connection::write_resp_array_header(out, 0);
        Ok(())
    }

    /// Bounded background sampling of hash field expirations (`HEXPIRE`).
    /// Samples up to `max_keys` entries from `hash_field_expires` starting at `sample_cursor`
    /// and reclaims expired fields (and parent hashes when empty).
    pub fn evict_expired_hash_fields_sample(&mut self, max_keys: usize) -> usize {
        if self.hash_field_expires.is_empty()
            || max_keys == 0
            || crate::connection::access_expired_allowed()
            || crate::replication::hide_expired_keys()
        {
            return 0;
        }
        let now = crate::clock::now();
        let total = self.hash_field_expires.len();
        let start = self.sample_cursor % total;
        let sample_keys: smallvec::SmallVec<[Bytes; 8]> = self
            .hash_field_expires
            .keys()
            .skip(start)
            .chain(self.hash_field_expires.keys().take(start))
            .take(max_keys)
            .cloned()
            .collect();

        let mut evicted_fields = 0usize;
        for key in sample_keys {
            if crate::asm::is_importing_key(&key) {
                continue;
            }
            let mut expired: smallvec::SmallVec<[Bytes; 8]> = smallvec::SmallVec::new();
            let mut empty_map = false;
            if let Some(fmap) = self.hash_field_expires.get_mut(&key) {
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
                self.hash_field_expires.remove(&key);
            }
            if !expired.is_empty() {
                evicted_fields += expired.len();
                sort_expired_fields(&mut expired);
                crate::replication::log_expired_fields(&key, &expired);
                if let Ok(n) = self.hdel(&key, &expired) {
                    add_expired_subkeys(n);
                }
                self.notify_hash_fields_expired(&key, ExpiredFieldsEvents::Full, &expired);
            }
        }
        evicted_fields
    }

    /// Active sampling cycle: samples up to 20 slots starting from cursor and evicts expired keys
    /// and expired hash fields (`HEXPIRE`).
    pub fn active_expire_cycle(&mut self) -> usize {
        if crate::connection::is_client_paused().is_some()
            || crate::connection::PAUSE_CRON.load(atomic::Ordering::Relaxed)
        {
            return 0;
        }
        let mut expired_count = 0;
        if !self.hash_field_expires.is_empty() {
            expired_count += self.evict_expired_hash_fields_sample(8);
        }
        if self.num_expires == 0 || self.table.is_empty() {
            return expired_count;
        }
        let bound = self.table.cursor_bound();
        if bound == 0 {
            return expired_count;
        }

        let mut checked = 0;
        let mut slots_scanned = 0;
        let max_scan = bound.min(512);
        while checked < 20 && slots_scanned < max_scan && self.num_expires > 0 {
            let cur = self.sample_cursor % bound;
            self.sample_cursor = (self.sample_cursor + 1) % bound;
            let idx = self.table.cursor_to_global_idx(cur);
            if let Some(entry) = self.table.get_slot(idx)
                && entry.expire_at().is_some()
            {
                if self.check_expired_slot(idx) {
                    expired_count += 1;
                    inc_expired_keys_active();
                }
                checked += 1;
            }
            slots_scanned += 1;
        }
        expired_count
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.table.len() == 0
    }

    fn compute_stream_id(
        stream: &mut RudisStream,
        add_id: StreamAddId,
    ) -> Result<StreamId, &'static str> {
        let now_ms = crate::clock::system_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let final_id = match add_id {
            StreamAddId::Auto => {
                if stream.last_id.ms == u64::MAX && stream.last_id.seq == u64::MAX {
                    return Err(
                        "ERR The stream has exhausted the last possible ID, unable to add more items",
                    );
                }
                if stream.last_id == StreamId::default() && stream.entries.is_empty() {
                    let ms = now_ms;
                    let seq = u64::from(ms == 0);
                    StreamId::new(ms, seq)
                } else if now_ms > stream.last_id.ms {
                    StreamId::new(now_ms, 0)
                } else {
                    if stream.last_id.seq == u64::MAX {
                        if stream.last_id.ms == u64::MAX {
                            return Err(
                                "ERR The stream has exhausted the last possible ID, unable to add more items",
                            );
                        }
                        StreamId::new(stream.last_id.ms + 1, 0)
                    } else {
                        StreamId::new(stream.last_id.ms, stream.last_id.seq + 1)
                    }
                }
            }
            StreamAddId::AutoSeq(ms) => {
                if ms < stream.last_id.ms {
                    return Err(
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item",
                    );
                }
                let seq = if ms == stream.last_id.ms {
                    if stream.last_id == StreamId::default() && stream.entries.is_empty() {
                        u64::from(ms == 0)
                    } else {
                        if stream.last_id.seq == u64::MAX {
                            return Err(
                                "ERR The ID specified in XADD is equal or smaller than the target stream top item",
                            );
                        }
                        stream.last_id.seq + 1
                    }
                } else {
                    u64::from(ms == 0)
                };
                StreamId::new(ms, seq)
            }
            StreamAddId::Explicit(id) => {
                if id.ms == 0 && id.seq == 0 {
                    return Err("ERR The ID specified in XADD must be greater than 0-0");
                }
                if (!stream.entries.is_empty() || stream.last_id != StreamId::default())
                    && id <= stream.last_id
                {
                    return Err(
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item",
                    );
                }
                id
            }
        };
        Ok(final_id)
    }

    fn is_entry_acked(groups: &HashMap<Bytes, StreamGroup>, entry_id: &StreamId) -> bool {
        for group in groups.values() {
            if *entry_id > group.last_delivered_id || group.pel.contains_key(entry_id) {
                return false;
            }
        }
        true
    }

    fn apply_stream_trim(
        stream: &mut RudisStream,
        maxlen: Option<usize>,
        minid: Option<StreamId>,
        approx: bool,
        trim_strategy: StreamTrimStrategy,
        limit: Option<usize>,
    ) -> usize {
        let chunk_size = STREAM_NODE_MAX_ENTRIES
            .load(atomic::Ordering::Relaxed)
            .max(1);
        let max_limit = if approx {
            limit.unwrap_or_else(|| {
                let def = 100 * chunk_size;
                if def == 0 { 10000 } else { def.min(1000000) }
            })
        } else {
            limit.unwrap_or(usize::MAX)
        };
        let mut trimmed = 0;

        if let Some(max) = maxlen {
            if trim_strategy == StreamTrimStrategy::Acked {
                let mut to_remove = Vec::new();
                for &id in stream.entries.keys() {
                    if stream.entries.len() - to_remove.len() <= max
                        || trimmed + to_remove.len() >= max_limit
                    {
                        break;
                    }
                    if Self::is_entry_acked(&stream.groups, &id) {
                        to_remove.push(id);
                    }
                }
                for id in to_remove {
                    stream.entries.remove(&id);
                    stream.remove_entry_from_nodes(&id);
                    trimmed += 1;
                }
            } else if approx {
                while let Some(front_node) = stream.nodes.front() {
                    let node_len = front_node.len();
                    if stream.entries.len() - node_len < max {
                        break;
                    }
                    if trimmed + node_len > max_limit {
                        break;
                    }
                    let ids = stream.nodes.pop_front().unwrap();
                    for id in ids {
                        stream.entries.remove(&id);
                        if trim_strategy == StreamTrimStrategy::DelRef {
                            for grp in stream.groups.values_mut() {
                                if let Some(pel_entry) = grp.pel.remove(&id)
                                    && let Some(cons) = grp.consumers.get_mut(&pel_entry.consumer)
                                {
                                    cons.pel.remove(&id);
                                }
                            }
                        }
                        trimmed += 1;
                    }
                }
            } else {
                while stream.entries.len() > max && trimmed < max_limit {
                    if let Some((&id, _)) = stream.entries.iter().next() {
                        stream.entries.remove(&id);
                        stream.remove_entry_from_nodes(&id);
                        if trim_strategy == StreamTrimStrategy::DelRef {
                            for grp in stream.groups.values_mut() {
                                if let Some(pel_entry) = grp.pel.remove(&id)
                                    && let Some(cons) = grp.consumers.get_mut(&pel_entry.consumer)
                                {
                                    cons.pel.remove(&id);
                                }
                            }
                        }
                        trimmed += 1;
                    } else {
                        break;
                    }
                }
            }
        }

        if let Some(min_id) = minid {
            if trim_strategy == StreamTrimStrategy::Acked {
                let mut to_remove = Vec::new();
                for &id in stream.entries.keys() {
                    if id >= min_id || trimmed + to_remove.len() >= max_limit {
                        break;
                    }
                    if Self::is_entry_acked(&stream.groups, &id) {
                        to_remove.push(id);
                    }
                }
                for id in to_remove {
                    stream.entries.remove(&id);
                    stream.remove_entry_from_nodes(&id);
                    trimmed += 1;
                }
            } else if approx {
                while let Some(front_node) = stream.nodes.front() {
                    let node_last_id = match front_node.last() {
                        Some(id) => *id,
                        None => break,
                    };
                    if node_last_id >= min_id {
                        break;
                    }
                    let node_len = front_node.len();
                    if trimmed + node_len > max_limit {
                        break;
                    }
                    let ids = stream.nodes.pop_front().unwrap();
                    for id in ids {
                        stream.entries.remove(&id);
                        if trim_strategy == StreamTrimStrategy::DelRef {
                            for grp in stream.groups.values_mut() {
                                if let Some(pel_entry) = grp.pel.remove(&id)
                                    && let Some(cons) = grp.consumers.get_mut(&pel_entry.consumer)
                                {
                                    cons.pel.remove(&id);
                                }
                            }
                        }
                        trimmed += 1;
                    }
                }
            } else {
                while trimmed < max_limit {
                    if let Some((&id, _)) = stream.entries.iter().next() {
                        if id >= min_id {
                            break;
                        }
                        stream.entries.remove(&id);
                        stream.remove_entry_from_nodes(&id);
                        if trim_strategy == StreamTrimStrategy::DelRef {
                            for grp in stream.groups.values_mut() {
                                if let Some(pel_entry) = grp.pel.remove(&id)
                                    && let Some(cons) = grp.consumers.get_mut(&pel_entry.consumer)
                                {
                                    cons.pel.remove(&id);
                                }
                            }
                        }
                        trimmed += 1;
                    } else {
                        break;
                    }
                }
            }
        }

        trimmed
    }

    #[inline]
    pub fn is_non_empty_stream(&mut self, key: &[u8]) -> bool {
        let h = hash_key(key);
        if let Some(idx) = self.table.find(key, h)
            && !self.check_expired_slot(idx)
            && let Some(entry) = self.table.get_slot(idx)
        {
            return match &entry.val {
                RudisValue::Stream(s) => !s.entries.is_empty(),
                _ => false,
            };
        }
        false
    }

    // RDB SERIALIZATION & DUMP / RESTORE
    pub fn serialize_val_payload(val: &RudisValue, payload: &mut Vec<u8>) {
        match val {
            RudisValue::String(b) => {
                payload.push(0u8);
                payload.extend_from_slice(&(b.len() as u32).to_le_bytes());
                payload.extend_from_slice(&b.view());
            }
            RudisValue::Int(n) => {
                payload.push(0u8);
                let s = Self::format_i64(*n);
                payload.extend_from_slice(&(s.len() as u32).to_le_bytes());
                payload.extend_from_slice(&s);
            }
            RudisValue::List(l) => {
                payload.push(1u8);
                payload.extend_from_slice(&(l.len() as u32).to_le_bytes());
                for item in l.iter() {
                    payload.extend_from_slice(&(item.len() as u32).to_le_bytes());
                    payload.extend_from_slice(item);
                }
            }
            RudisValue::Set(s) => {
                payload.push(2u8);
                payload.extend_from_slice(&(s.len() as u32).to_le_bytes());
                for item in s.as_ref() {
                    payload.extend_from_slice(&(item.len() as u32).to_le_bytes());
                    payload.extend_from_slice(item);
                }
            }
            RudisValue::ZSet(z) => {
                payload.push(3u8);
                payload.extend_from_slice(&(z.len() as u32).to_le_bytes());
                z.for_each(|m, score| {
                    payload.extend_from_slice(&(m.len() as u32).to_le_bytes());
                    payload.extend_from_slice(m);
                    payload.extend_from_slice(&score.to_bits().to_le_bytes());
                });
            }
            RudisValue::SmallHash(pairs) => {
                payload.push(4u8);
                payload.extend_from_slice(&(pairs.len() as u32).to_le_bytes());
                for (f, v) in pairs.iter() {
                    payload.extend_from_slice(&(f.len() as u32).to_le_bytes());
                    payload.extend_from_slice(f);
                    payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                    payload.extend_from_slice(v);
                }
            }
            RudisValue::Hash(h) => {
                payload.push(4u8);
                payload.extend_from_slice(&(h.len() as u32).to_le_bytes());
                for (f, v) in h.as_ref() {
                    payload.extend_from_slice(&(f.len() as u32).to_le_bytes());
                    payload.extend_from_slice(f);
                    payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                    payload.extend_from_slice(v);
                }
            }
            RudisValue::HyperLogLog(regs) => {
                payload.push(5u8);
                payload.extend_from_slice(regs.as_ref());
            }
            RudisValue::Stream(stream) => {
                payload.push(6u8);
                payload.extend_from_slice(&(stream.entries.len() as u32).to_le_bytes());
                payload.extend_from_slice(&stream.last_id.ms.to_le_bytes());
                payload.extend_from_slice(&stream.last_id.seq.to_le_bytes());
                for (id, fields) in &stream.entries {
                    payload.extend_from_slice(&id.ms.to_le_bytes());
                    payload.extend_from_slice(&id.seq.to_le_bytes());
                    payload.extend_from_slice(&(fields.len() as u32).to_le_bytes());
                    for (k, v) in fields {
                        payload.extend_from_slice(&(k.len() as u32).to_le_bytes());
                        payload.extend_from_slice(k);
                        payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                        payload.extend_from_slice(v);
                    }
                }
                if let Some(dur) = stream.idmp_duration {
                    payload.push(1u8);
                    payload.extend_from_slice(&dur.to_le_bytes());
                } else {
                    payload.push(0u8);
                }
                if let Some(ms) = stream.idmp_maxsize {
                    payload.push(1u8);
                    payload.extend_from_slice(&(ms as u64).to_le_bytes());
                } else {
                    payload.push(0u8);
                }
                payload.extend_from_slice(&(stream.idmp_producers.len() as u32).to_le_bytes());
                for (pid, prod) in &stream.idmp_producers {
                    payload.extend_from_slice(&(pid.len() as u32).to_le_bytes());
                    payload.extend_from_slice(pid);
                    payload.extend_from_slice(&(prod.order.len() as u32).to_le_bytes());
                    for iid in &prod.order {
                        payload.extend_from_slice(&(iid.len() as u32).to_le_bytes());
                        payload.extend_from_slice(iid);
                        if let Some((sid, added_at)) = prod.iids.get(iid) {
                            payload.extend_from_slice(&sid.ms.to_le_bytes());
                            payload.extend_from_slice(&sid.seq.to_le_bytes());
                            payload.extend_from_slice(&added_at.to_le_bytes());
                        } else {
                            payload.extend_from_slice(&0u64.to_le_bytes());
                            payload.extend_from_slice(&0u64.to_le_bytes());
                            payload.extend_from_slice(&0u64.to_le_bytes());
                        }
                    }
                }
                payload.extend_from_slice(&stream.iids_added.to_le_bytes());
                payload.extend_from_slice(&stream.iids_duplicates.to_le_bytes());
                payload.extend_from_slice(&stream.entries_added.to_le_bytes());
                payload.extend_from_slice(&stream.max_deleted_entry_id.ms.to_le_bytes());
                payload.extend_from_slice(&stream.max_deleted_entry_id.seq.to_le_bytes());
                payload.extend_from_slice(&(stream.groups.len() as u32).to_le_bytes());
                for (gname, grp) in &stream.groups {
                    payload.extend_from_slice(&(gname.len() as u32).to_le_bytes());
                    payload.extend_from_slice(gname);
                    payload.extend_from_slice(&grp.last_delivered_id.ms.to_le_bytes());
                    payload.extend_from_slice(&grp.last_delivered_id.seq.to_le_bytes());
                    if let Some(er) = grp.entries_read {
                        payload.push(1u8);
                        payload.extend_from_slice(&er.to_le_bytes());
                    } else {
                        payload.push(0u8);
                    }
                    payload.extend_from_slice(&grp.next_nack_seq.to_le_bytes());
                    payload.extend_from_slice(&(grp.pel.len() as u32).to_le_bytes());
                    for (sid, pe) in &grp.pel {
                        payload.extend_from_slice(&sid.ms.to_le_bytes());
                        payload.extend_from_slice(&sid.seq.to_le_bytes());
                        payload.extend_from_slice(&(pe.consumer.len() as u32).to_le_bytes());
                        payload.extend_from_slice(&pe.consumer);
                        payload.extend_from_slice(&pe.delivery_time_ms.to_le_bytes());
                        payload.extend_from_slice(&(pe.delivery_count as u64).to_le_bytes());
                        payload.extend_from_slice(&pe.nack_seq.to_le_bytes());
                    }
                    payload.extend_from_slice(&(grp.consumers.len() as u32).to_le_bytes());
                    for (cname, cons) in &grp.consumers {
                        payload.extend_from_slice(&(cname.len() as u32).to_le_bytes());
                        payload.extend_from_slice(cname);
                        payload.extend_from_slice(&cons.seen_time_ms.to_le_bytes());
                        if let Some(at) = cons.active_time_ms {
                            payload.push(1u8);
                            payload.extend_from_slice(&at.to_le_bytes());
                        } else {
                            payload.push(0u8);
                        }
                        payload.extend_from_slice(&(cons.pel.len() as u32).to_le_bytes());
                        for (sid, dt) in &cons.pel {
                            payload.extend_from_slice(&sid.ms.to_le_bytes());
                            payload.extend_from_slice(&sid.seq.to_le_bytes());
                            payload.extend_from_slice(&dt.to_le_bytes());
                        }
                    }
                }
            }
            RudisValue::Tiered(_) => {}
            RudisValue::Cooled(cv) => Self::serialize_val_payload(&cv.val, payload),
        }
    }

    pub fn deserialize_val_payload(data: &[u8]) -> Result<(RudisValue, usize), &'static str> {
        if data.is_empty() {
            return Err("DUMP payload version or checksum are wrong");
        }
        let type_byte = data[0];
        let mut cursor = 1;
        let val = match type_byte {
            0 => {
                if cursor + 4 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                if cursor + len > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let val = CompactStr::new(&data[cursor..cursor + len]);
                cursor += len;
                RudisValue::String(val)
            }
            1 => {
                if cursor + 4 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let count =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                let mut list = crate::packedlist::PackedList::new();
                for _ in 0..count {
                    if cursor + 4 > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    let len =
                        u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                    cursor += 4;
                    if cursor + len > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    list.push_back_slice(&data[cursor..cursor + len]);
                    cursor += len;
                }
                RudisValue::List(Box::new(list))
            }
            2 => {
                if cursor + 4 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let count =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                let mut set = RudisSet::with_capacity(claimed_capacity(count, data, cursor, 4));
                for _ in 0..count {
                    if cursor + 4 > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    let len =
                        u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                    cursor += 4;
                    if cursor + len > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    set.insert(Bytes::copy_from_slice(&data[cursor..cursor + len]));
                    cursor += len;
                }
                RudisValue::Set(Box::new(set))
            }
            3 => {
                if cursor + 4 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let count =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                let mut zset = RudisZSet::new();
                for _ in 0..count {
                    if cursor + 4 > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    let len =
                        u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                    cursor += 4;
                    if cursor + len > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    let member = Bytes::copy_from_slice(&data[cursor..cursor + len]);
                    cursor += len;
                    if cursor + 8 > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    let score_bits =
                        u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                    cursor += 8;
                    let score = f64::from_bits(score_bits);
                    if score.is_nan() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    zset.insert(score, member);
                }
                RudisValue::ZSet(Box::new(zset))
            }
            4 => {
                if cursor + 4 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let count =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                if count <= 64 {
                    let mut pairs = crate::smallhash::SmallHash::default();
                    for _ in 0..count {
                        if cursor + 4 > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let f_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                            as usize;
                        cursor += 4;
                        if cursor + f_len > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let f = Bytes::copy_from_slice(&data[cursor..cursor + f_len]);
                        cursor += f_len;

                        if cursor + 4 > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let v_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                            as usize;
                        cursor += 4;
                        if cursor + v_len > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let v = Bytes::copy_from_slice(&data[cursor..cursor + v_len]);
                        cursor += v_len;

                        if pairs.contains(&f) {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        pairs.push_new(&f, &v);
                    }
                    RudisValue::SmallHash(pairs)
                } else {
                    let mut hash =
                        RudisHashMap::with_capacity(claimed_capacity(count, data, cursor, 8));
                    for _ in 0..count {
                        if cursor + 4 > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let f_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                            as usize;
                        cursor += 4;
                        if cursor + f_len > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let f = Bytes::copy_from_slice(&data[cursor..cursor + f_len]);
                        cursor += f_len;

                        if cursor + 4 > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let v_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                            as usize;
                        cursor += 4;
                        if cursor + v_len > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let v = Bytes::copy_from_slice(&data[cursor..cursor + v_len]);
                        cursor += v_len;

                        hash.insert(&f, &v);
                    }
                    RudisValue::Hash(Box::new(hash))
                }
            }
            5 => {
                if cursor + 16384 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let mut regs = Box::new([0u8; 16384]);
                regs.copy_from_slice(&data[cursor..cursor + 16384]);
                cursor += 16384;
                RudisValue::HyperLogLog(regs)
            }
            6 => {
                if cursor + 4 + 8 + 8 > data.len() {
                    return Err("DUMP payload version or checksum are wrong");
                }
                let count =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                let last_ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                let last_seq = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                cursor += 8;
                let mut entries = std::collections::BTreeMap::new();
                for _ in 0..count {
                    if cursor + 8 + 8 + 4 > data.len() {
                        return Err("DUMP payload version or checksum are wrong");
                    }
                    let ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                    cursor += 8;
                    let seq = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                    cursor += 8;
                    let f_count =
                        u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                    cursor += 4;
                    let mut fields = Vec::with_capacity(claimed_capacity(f_count, data, cursor, 8));
                    for _ in 0..f_count {
                        if cursor + 4 > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let k_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                            as usize;
                        cursor += 4;
                        if cursor + k_len > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let k = Bytes::copy_from_slice(&data[cursor..cursor + k_len]);
                        cursor += k_len;
                        if cursor + 4 > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let v_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                            as usize;
                        cursor += 4;
                        if cursor + v_len > data.len() {
                            return Err("DUMP payload version or checksum are wrong");
                        }
                        let v = Bytes::copy_from_slice(&data[cursor..cursor + v_len]);
                        cursor += v_len;
                        fields.push((k, v));
                    }
                    entries.insert(StreamId::new(ms, seq), fields);
                }
                let mut entries_added = entries.len() as u64;
                let mut max_deleted_entry_id = StreamId::default();
                let mut groups = HashMap::new();
                let mut idmp_duration = None;
                let mut idmp_maxsize = None;
                let mut idmp_producers = HashMap::new();
                let mut iids_added = 0;
                let mut iids_duplicates = 0;

                if cursor < data.len() {
                    let has_dur = data[cursor];
                    cursor += 1;
                    if has_dur == 1 && cursor + 8 <= data.len() {
                        idmp_duration = Some(u64::from_le_bytes(
                            data[cursor..cursor + 8].try_into().unwrap(),
                        ));
                        cursor += 8;
                    }
                    if cursor < data.len() {
                        let has_ms = data[cursor];
                        cursor += 1;
                        if has_ms == 1 && cursor + 8 <= data.len() {
                            idmp_maxsize = Some(u64::from_le_bytes(
                                data[cursor..cursor + 8].try_into().unwrap(),
                            ) as usize);
                            cursor += 8;
                        }
                    }
                    if cursor + 4 <= data.len() {
                        let prod_count =
                            u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                                as usize;
                        cursor += 4;
                        for _ in 0..prod_count {
                            if cursor + 4 > data.len() {
                                break;
                            }
                            let pid_len =
                                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                                    as usize;
                            cursor += 4;
                            if cursor + pid_len > data.len() {
                                break;
                            }
                            let pid = Bytes::copy_from_slice(&data[cursor..cursor + pid_len]);
                            cursor += pid_len;
                            if cursor + 4 > data.len() {
                                break;
                            }
                            let order_count =
                                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                                    as usize;
                            cursor += 4;
                            let mut prod = IdmpProducer::new();
                            for _ in 0..order_count {
                                if cursor + 4 > data.len() {
                                    break;
                                }
                                let iid_len = u32::from_le_bytes(
                                    data[cursor..cursor + 4].try_into().unwrap(),
                                ) as usize;
                                cursor += 4;
                                if cursor + iid_len + 8 + 8 + 8 > data.len() {
                                    break;
                                }
                                let iid = Bytes::copy_from_slice(&data[cursor..cursor + iid_len]);
                                cursor += iid_len;
                                let sid_ms = u64::from_le_bytes(
                                    data[cursor..cursor + 8].try_into().unwrap(),
                                );
                                cursor += 8;
                                let sid_seq = u64::from_le_bytes(
                                    data[cursor..cursor + 8].try_into().unwrap(),
                                );
                                cursor += 8;
                                let added_at = u64::from_le_bytes(
                                    data[cursor..cursor + 8].try_into().unwrap(),
                                );
                                cursor += 8;
                                prod.order.push_back(iid.clone());
                                prod.iids
                                    .insert(iid, (StreamId::new(sid_ms, sid_seq), added_at));
                            }
                            idmp_producers.insert(pid, prod);
                        }
                    }
                    if cursor + 8 <= data.len() {
                        iids_added =
                            u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                        cursor += 8;
                    }
                    if cursor + 8 <= data.len() {
                        iids_duplicates =
                            u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                        cursor += 8;
                    }
                    if cursor + 8 <= data.len() {
                        entries_added =
                            u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                        cursor += 8;
                    }
                    if cursor + 16 <= data.len() {
                        let ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                        cursor += 8;
                        let seq = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                        cursor += 8;
                        max_deleted_entry_id = StreamId::new(ms, seq);
                    }
                    if cursor + 4 <= data.len() {
                        let group_count =
                            u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                                as usize;
                        cursor += 4;
                        for _ in 0..group_count {
                            if cursor + 4 > data.len() {
                                break;
                            }
                            let name_len =
                                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap())
                                    as usize;
                            cursor += 4;
                            if cursor + name_len > data.len() {
                                break;
                            }
                            let group_name =
                                Bytes::copy_from_slice(&data[cursor..cursor + name_len]);
                            cursor += name_len;
                            if cursor + 16 > data.len() {
                                break;
                            }
                            let last_ms =
                                u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                            cursor += 8;
                            let last_seq =
                                u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
                            cursor += 8;
                            let last_delivered_id = StreamId::new(last_ms, last_seq);
                            if cursor >= data.len() {
                                break;
                            }
                            let has_er = data[cursor];
                            cursor += 1;
                            let mut entries_read = None;
                            if has_er == 1 && cursor + 8 <= data.len() {
                                entries_read = Some(u64::from_le_bytes(
                                    data[cursor..cursor + 8].try_into().unwrap(),
                                ));
                                cursor += 8;
                            }
                            let mut next_nack_seq = 0;
                            if cursor + 8 <= data.len() {
                                next_nack_seq = u64::from_le_bytes(
                                    data[cursor..cursor + 8].try_into().unwrap(),
                                );
                                cursor += 8;
                            }
                            let mut pel = std::collections::BTreeMap::new();
                            if cursor + 4 <= data.len() {
                                let pel_count = u32::from_le_bytes(
                                    data[cursor..cursor + 4].try_into().unwrap(),
                                ) as usize;
                                cursor += 4;
                                for _ in 0..pel_count {
                                    if cursor + 16 > data.len() {
                                        break;
                                    }
                                    let sid_ms = u64::from_le_bytes(
                                        data[cursor..cursor + 8].try_into().unwrap(),
                                    );
                                    cursor += 8;
                                    let sid_seq = u64::from_le_bytes(
                                        data[cursor..cursor + 8].try_into().unwrap(),
                                    );
                                    cursor += 8;
                                    let sid = StreamId::new(sid_ms, sid_seq);
                                    if cursor + 4 > data.len() {
                                        break;
                                    }
                                    let cname_len = u32::from_le_bytes(
                                        data[cursor..cursor + 4].try_into().unwrap(),
                                    ) as usize;
                                    cursor += 4;
                                    if cursor + cname_len > data.len() {
                                        break;
                                    }
                                    let cname =
                                        Bytes::copy_from_slice(&data[cursor..cursor + cname_len]);
                                    cursor += cname_len;
                                    if cursor + 24 > data.len() {
                                        break;
                                    }
                                    let delivery_time_ms = u64::from_le_bytes(
                                        data[cursor..cursor + 8].try_into().unwrap(),
                                    );
                                    cursor += 8;
                                    let delivery_count = u64::from_le_bytes(
                                        data[cursor..cursor + 8].try_into().unwrap(),
                                    )
                                        as usize;
                                    cursor += 8;
                                    let nack_seq = u64::from_le_bytes(
                                        data[cursor..cursor + 8].try_into().unwrap(),
                                    );
                                    cursor += 8;
                                    pel.insert(
                                        sid,
                                        StreamPelEntry {
                                            consumer: cname,
                                            delivery_time_ms,
                                            delivery_count,
                                            nack_seq,
                                        },
                                    );
                                }
                            }
                            let mut consumers = HashMap::new();
                            if cursor + 4 <= data.len() {
                                let cons_count = u32::from_le_bytes(
                                    data[cursor..cursor + 4].try_into().unwrap(),
                                ) as usize;
                                cursor += 4;
                                for _ in 0..cons_count {
                                    if cursor + 4 > data.len() {
                                        break;
                                    }
                                    let cname_len = u32::from_le_bytes(
                                        data[cursor..cursor + 4].try_into().unwrap(),
                                    ) as usize;
                                    cursor += 4;
                                    if cursor + cname_len > data.len() {
                                        break;
                                    }
                                    let cname =
                                        Bytes::copy_from_slice(&data[cursor..cursor + cname_len]);
                                    cursor += cname_len;
                                    if cursor + 8 > data.len() {
                                        break;
                                    }
                                    let seen_time_ms = u64::from_le_bytes(
                                        data[cursor..cursor + 8].try_into().unwrap(),
                                    );
                                    cursor += 8;
                                    if cursor >= data.len() {
                                        break;
                                    }
                                    let has_act = data[cursor];
                                    cursor += 1;
                                    let mut active_time_ms = None;
                                    if has_act == 1 && cursor + 8 <= data.len() {
                                        active_time_ms = Some(u64::from_le_bytes(
                                            data[cursor..cursor + 8].try_into().unwrap(),
                                        ));
                                        cursor += 8;
                                    }
                                    let mut cons_pel = std::collections::BTreeMap::new();
                                    if cursor + 4 <= data.len() {
                                        let cpel_count = u32::from_le_bytes(
                                            data[cursor..cursor + 4].try_into().unwrap(),
                                        )
                                            as usize;
                                        cursor += 4;
                                        for _ in 0..cpel_count {
                                            if cursor + 24 > data.len() {
                                                break;
                                            }
                                            let sid_ms = u64::from_le_bytes(
                                                data[cursor..cursor + 8].try_into().unwrap(),
                                            );
                                            cursor += 8;
                                            let sid_seq = u64::from_le_bytes(
                                                data[cursor..cursor + 8].try_into().unwrap(),
                                            );
                                            cursor += 8;
                                            let sid = StreamId::new(sid_ms, sid_seq);
                                            let dt = u64::from_le_bytes(
                                                data[cursor..cursor + 8].try_into().unwrap(),
                                            );
                                            cursor += 8;
                                            cons_pel.insert(sid, dt);
                                        }
                                    }
                                    consumers.insert(
                                        cname.clone(),
                                        StreamConsumer {
                                            name: cname,
                                            seen_time_ms,
                                            active_time_ms,
                                            pel: cons_pel,
                                        },
                                    );
                                }
                            }
                            groups.insert(
                                group_name.clone(),
                                StreamGroup {
                                    name: group_name,
                                    last_delivered_id,
                                    entries_read,
                                    consumers,
                                    pel,
                                    next_nack_seq,
                                },
                            );
                        }
                    }
                }

                let mut s = RudisStream {
                    entries,
                    last_id: StreamId::new(last_ms, last_seq),
                    groups,
                    entries_added,
                    max_deleted_entry_id,
                    idmp_duration,
                    idmp_maxsize,
                    idmp_producers,
                    iids_added,
                    iids_duplicates,
                    nodes: std::collections::VecDeque::new(),
                    sealed_chunks: Vec::new(),
                    sealed_entries_count: 0,
                    active_bytes: 0,
                };
                s.rebuild_nodes();
                RudisValue::Stream(Box::new(s))
            }
            _ => return Err("DUMP payload version or checksum are wrong"),
        };
        Ok((val, cursor))
    }

    /// DUMP: a Redis-compatible payload (see [`crate::redis_rdb::dump_value`]).
    pub fn dump(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        let h = hash_key(key);
        let idx = self.table.find(key, h)?;
        if self.check_expired_slot(idx) {
            return None;
        }
        let entry = self.table.get_slot(idx)?;
        self.dump_entry_value(key, &entry.val)
    }

    /// DUMP payload of `val`, the value at `key`: a hash with field TTLs
    /// keeps them (they used to be dropped, so a RESTOREd, MIGRATEd or
    /// cross-shard RENAMEd/COPYd hash's fields never expired).
    pub fn dump_entry_value(&self, key: &[u8], val: &RudisValue) -> Option<Vec<u8>> {
        if !self.hash_field_expires.is_empty()
            && let Some(ttls) = self.hash_field_expires.get(key)
            && !ttls.is_empty()
            && let Some(out) = crate::redis_rdb::dump_hash_with_ttls(val, ttls)
        {
            return Some(out);
        }
        crate::redis_rdb::dump_value(val)
    }

    /// Appends the legacy DUMP trailer to a `serialize_val_payload`
    /// encoding: the 2-byte RDB version (10) and a CRC64 of everything
    /// before it.
    pub fn seal_dump_payload(payload: &mut Vec<u8>) {
        payload.extend_from_slice(&10u16.to_le_bytes());
        let crc = crc64(payload);
        payload.extend_from_slice(&crc.to_le_bytes());
    }

    /// Decodes a DUMP payload body (trailer removed): Redis format first,
    /// then the legacy Rudis format older versions dumped.
    pub fn decode_dump_payload(
        body: &[u8],
        rdb_ver: u16,
        now_unix_ms: u64,
    ) -> Result<crate::redis_rdb::Decoded, &'static str> {
        let redis_err = if rdb_ver as u32 <= crate::redis_rdb::MAX_RDB_VERSION {
            match crate::redis_rdb::decode_dump_body(body, now_unix_ms) {
                Ok(d) => return Ok(d),
                Err(e) => Some(e),
            }
        } else {
            None
        };
        // The legacy format must account for every byte: a damaged Redis
        // payload could otherwise be taken for a short legacy one.
        match Self::deserialize_val_payload(body) {
            Ok((value, used)) if used == body.len() => Ok(crate::redis_rdb::Decoded {
                value,
                field_expires: Vec::new(),
            }),
            _ => {
                crate::log_warning!(
                    "DUMP payload integrity check failed: {}",
                    redis_err
                        .map(|e| e.to_string())
                        .unwrap_or_else(|| "unknown format".to_string())
                );
                Err("ERR Bad data format")
            }
        }
    }

    pub fn restore(
        &mut self,
        key: Bytes,
        ttl_ms: u64,
        serialized: &[u8],
        replace: bool,
        absttl: bool,
    ) -> Result<RestoreOutcome, &'static str> {
        if self.exists(&key) && !replace {
            return Err("BUSYKEY Target key name already exists.");
        }

        let now_unix = crate::clock::system_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        if ttl_ms > i64::MAX as u64 {
            return Err("ERR invalid expire time in 'restore' command");
        }
        if !absttl && ttl_ms > 0 && ttl_ms > (i64::MAX as u64).saturating_sub(now_unix) {
            return Err("ERR invalid expire time in 'restore' command");
        }

        if serialized.len() < 10 {
            return Err("DUMP payload version or checksum are wrong");
        }
        let data_len = serialized.len() - 8;
        let expected_crc = u64::from_le_bytes(
            serialized[data_len..]
                .try_into()
                .map_err(|_| "DUMP payload version or checksum are wrong")?,
        );
        // Like Redis (verifyDumpPayload), a zero CRC means "no checksum":
        // payloads made by tools that skip it must restore. The decoder
        // below still rejects malformed payloads.
        if !dump_crc_ok(
            &serialized[..data_len],
            expected_crc,
            SKIP_DUMP_CHECKSUM.load(atomic::Ordering::Relaxed),
        ) {
            return Err("DUMP payload version or checksum are wrong");
        }

        let rdb_ver = u16::from_le_bytes(
            serialized[data_len - 2..data_len]
                .try_into()
                .map_err(|_| "DUMP payload version or checksum are wrong")?,
        );
        if rdb_ver > 15 {
            return Err("DUMP payload version or checksum are wrong");
        }

        let payload_len = data_len - 2;
        let decoded = Self::decode_dump_payload(&serialized[..payload_len], rdb_ver, now_unix)?;

        let replaced = self.exists(&key);
        if replaced {
            self.del(&key);
        }

        let expire_at = if ttl_ms == 0 {
            None
        } else if absttl {
            // Sub-millisecond "now": truncating it to whole milliseconds
            // pushed the deadline up to 1 ms late, so PTTL right after a
            // cross-shard RENAME/COPY could report more than was set.
            let now_unix = crate::clock::system_now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let deadline = Duration::from_millis(ttl_ms);
            if deadline <= now_unix {
                // Already expired: not stored, counted as expired (Redis).
                inc_expired_keys();
                return Ok(RestoreOutcome::Expired { replaced });
            }
            Some(crate::clock::now() + (deadline - now_unix))
        } else {
            Some(crate::clock::now() + Duration::from_millis(ttl_ms))
        };

        if expire_at.is_some() {
            self.num_expires += 1;
        }
        let entry = RudisEntry::new(
            CompactKey::new(&key),
            decoded.value,
            Expiry::from(expire_at),
        );
        self.table.insert(entry);
        if !decoded.field_expires.is_empty() {
            // Redis 7.4 hash field TTLs.
            let now = crate::clock::now();
            let fmap = self.hash_field_expires.entry(key).or_default();
            for (field, at_ms) in decoded.field_expires {
                fmap.insert(
                    field,
                    now + Duration::from_millis(at_ms.saturating_sub(now_unix)),
                );
            }
        }
        Ok(RestoreOutcome::Stored)
    }

    pub fn save_rdb_chunk(&mut self, buf: &mut Vec<u8>) {
        let (now, now_unix) = crate::clock::now_pair();

        // Cursor positions cover every segment; see `keys`.
        for cur in 0..self.table.cursor_bound() {
            let idx = self.table.cursor_to_global_idx(cur);
            if self.table.get_slot(idx).is_some() {
                if self.check_expired_slot(idx) {
                    continue;
                }
                if let Some(entry) = self.table.get_slot(idx) {
                    if let Some(exp) = entry.expire_at() {
                        if exp <= now {
                            continue;
                        }
                        let expire_unix_ms = instant_to_unix_ms(exp, now, now_unix);
                        buf.push(0xFC); // EXPIRETIME_MS opcode
                        buf.extend_from_slice(&expire_unix_ms.to_le_bytes());
                    }
                    buf.extend_from_slice(&(entry.key.len() as u32).to_le_bytes());
                    buf.extend_from_slice(&entry.key);
                    Self::serialize_val_payload(&entry.val, buf);
                }
            }
        }
        if !self.hash_field_expires.is_empty() {
            for (key, fmap) in &self.hash_field_expires {
                // Passed deadlines too (see `ShardDb::write_hash_field_expires_legacy`).
                let active: Vec<(&Bytes, u64)> = fmap
                    .iter()
                    .map(|(f, &exp)| (f, instant_to_unix_ms(exp, now, now_unix)))
                    .collect();
                if !active.is_empty() {
                    buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    buf.extend_from_slice(key);
                    buf.push(14u8);
                    buf.extend_from_slice(&(active.len() as u32).to_le_bytes());
                    for (field, exp_unix_ms) in active {
                        buf.extend_from_slice(&(field.len() as u32).to_le_bytes());
                        buf.extend_from_slice(field);
                        buf.extend_from_slice(&exp_unix_ms.to_le_bytes());
                    }
                }
            }
        }
    }

    pub fn restore_rdb_chunk(&mut self, mut data: &[u8]) -> Result<(), &'static str> {
        let (now, unix_ns) = crate::clock::now_pair();
        let unix_now = unix_ns.as_millis() as u64;

        while !data.is_empty() {
            let mut expire_at = None;
            if data[0] == 0xFC {
                if data.len() < 9 {
                    return Err("Truncated RDB expire");
                }
                let exp_unix_ms = u64::from_le_bytes(data[1..9].try_into().unwrap());
                data = &data[9..];
                if exp_unix_ms <= unix_now {
                    // Already expired - skip key and value
                    if data.len() < 4 {
                        return Err("Truncated RDB key");
                    }
                    let k_len = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
                    data = &data[4..];
                    if data.len() < k_len {
                        return Err("Truncated RDB key");
                    }
                    data = &data[k_len..];
                    let (_, consumed) = Self::deserialize_val_payload(data)?;
                    data = &data[consumed..];
                    continue;
                }
                let rem_ms = exp_unix_ms - unix_now;
                expire_at = Some(crate::clock::now() + Duration::from_millis(rem_ms));
            }
            if data.len() < 4 {
                return Err("Truncated RDB key");
            }
            let k_len = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
            data = &data[4..];
            if data.len() < k_len {
                return Err("Truncated RDB key");
            }
            let key = Bytes::copy_from_slice(&data[..k_len]);
            data = &data[k_len..];
            if !data.is_empty() && data[0] == 14 {
                data = &data[1..];
                if data.len() < 4 {
                    return Err("Truncated RDB hash field expires count");
                }
                let f_count = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
                data = &data[4..];
                let mut expired_on_disk = Vec::new();
                for _ in 0..f_count {
                    if data.len() < 4 {
                        return Err("Truncated RDB hash field len");
                    }
                    let f_len = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
                    data = &data[4..];
                    if data.len() < f_len + 8 {
                        return Err("Truncated RDB hash field expire payload");
                    }
                    let field = Bytes::copy_from_slice(&data[..f_len]);
                    let exp_unix_ms =
                        u64::from_le_bytes(data[f_len..f_len + 8].try_into().unwrap());
                    data = &data[f_len + 8..];
                    if exp_unix_ms > unix_now || crate::connection::access_expired_allowed() {
                        self.hash_field_expires
                            .entry(key.clone())
                            .or_default()
                            .insert(field, unix_ms_to_instant(exp_unix_ms, now, unix_ns));
                    } else {
                        expired_on_disk.push(field);
                    }
                }
                if !expired_on_disk.is_empty()
                    && let Ok(n) = self.hdel(&key, &expired_on_disk)
                {
                    add_expired_subkeys(n);
                }
                continue;
            }
            let (val, consumed) = Self::deserialize_val_payload(data)?;
            data = &data[consumed..];

            self.del(&key);
            self.table.insert(RudisEntry::new(
                CompactKey::new(&key),
                val,
                Expiry::from(expire_at),
            ));
        }
        Ok(())
    }

    pub fn earliest_claim_wait_ms(
        &mut self,
        key: &[u8],
        group: &[u8],
        min_idle: u64,
    ) -> Option<u64> {
        let now = crate::clock::system_now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let h = hash_key(key);
        let idx = self.table.find(key, h)?;
        let entry = self.table.get_slot(idx)?;
        if let RudisValue::Stream(s) = &entry.val {
            let grp = s.groups.get(group)?;
            let mut min_wait: Option<u64> = None;
            for pe in grp.pel.values() {
                let w = if pe.delivery_time_ms == 0 {
                    0
                } else {
                    pe.delivery_time_ms
                        .saturating_add(min_idle)
                        .saturating_sub(now)
                };
                min_wait = Some(min_wait.map_or(w, |m: u64| m.min(w)));
            }
            min_wait
        } else {
            None
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamInfo {
    pub length: usize,
    pub radix_tree_keys: usize,
    pub radix_tree_nodes: usize,
    pub last_generated_id: StreamId,
    pub max_deleted_entry_id: StreamId,
    pub entries_added: u64,
    pub recorded_first_entry_id: Option<StreamId>,
    pub groups: usize,
    pub first_entry: Option<(StreamId, Vec<(Bytes, Bytes)>)>,
    pub last_entry: Option<(StreamId, Vec<(Bytes, Bytes)>)>,
    pub pids_tracked: usize,
    pub iids_tracked: usize,
    pub iids_added: u64,
    pub iids_duplicates: u64,
    pub idmp_duration: u64,
    pub idmp_maxsize: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamGroupInfo {
    pub name: Bytes,
    pub consumers: usize,
    pub pending: usize,
    pub last_delivered_id: StreamId,
    pub entries_read: Option<u64>,
    pub lag: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamConsumerInfo {
    pub name: Bytes,
    pub pending: usize,
    pub idle_ms: u64,
    pub inactive_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFullConsumerInfo {
    pub name: Bytes,
    pub seen_time_ms: u64,
    pub active_time_ms: Option<u64>,
    pub pel_count: usize,
    pub pending: Vec<(StreamId, u64, usize)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFullGroupInfo {
    pub name: Bytes,
    pub last_delivered_id: StreamId,
    pub entries_read: Option<u64>,
    pub lag: Option<u64>,
    pub pel_count: usize,
    pub nacked_count: usize,
    pub pending: Vec<(StreamId, Bytes, u64, usize)>,
    pub consumers: Vec<StreamFullConsumerInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFullInfo {
    pub length: usize,
    pub radix_tree_keys: usize,
    pub radix_tree_nodes: usize,
    pub last_generated_id: StreamId,
    pub max_deleted_entry_id: StreamId,
    pub entries_added: u64,
    pub recorded_first_entry_id: Option<StreamId>,
    pub entries: Vec<(StreamId, Vec<(Bytes, Bytes)>)>,
    pub groups: Vec<StreamFullGroupInfo>,
    pub pids_tracked: usize,
    pub iids_tracked: usize,
    pub iids_added: u64,
    pub iids_duplicates: u64,
    pub idmp_duration: u64,
    pub idmp_maxsize: usize,
}

const CRC64_TAB: [u64; 256] = {
    let mut table = [0u64; 256];
    let poly = 0x95ac9329ac4bc9b5u64;
    let mut i = 0;
    while i < 256 {
        let mut cur = i as u64;
        let mut j = 0;
        while j < 8 {
            if (cur & 1) != 0 {
                cur = (cur >> 1) ^ poly;
            } else {
                cur >>= 1;
            }
            j += 1;
        }
        table[i] = cur;
        i += 1;
    }
    table
};

/// `DEBUG SET-SKIP-CHECKSUM-VALIDATION <0|1>` (a test knob, as in Redis):
/// RESTORE skips the payload's CRC64 check, so tests can feed hand-made
/// corrupt payloads to the decoder without faking a valid checksum.
pub static SKIP_DUMP_CHECKSUM: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether a DUMP payload's trailing CRC64 (`expected`, over `data`) passes:
/// a zero CRC means none was computed, and `skip` is
/// [`SKIP_DUMP_CHECKSUM`].
fn dump_crc_ok(data: &[u8], expected: u64, skip: bool) -> bool {
    skip || expected == 0 || expected == crc64(data)
}

/// Slicing-by-8 tables (as Redis's crcspeed): `CRC64_TAB8[k][b]` is the CRC
/// of byte `b` followed by `k` zero bytes, so eight bytes fold in at once.
const CRC64_TAB8: [[u64; 256]; 8] = {
    let mut t = [[0u64; 256]; 8];
    t[0] = CRC64_TAB;
    let mut k = 1;
    while k < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = t[k - 1][i];
            t[k][i] = (prev >> 8) ^ CRC64_TAB[(prev & 0xFF) as usize];
            i += 1;
        }
        k += 1;
    }
    t
};

pub fn crc64_update(mut crc: u64, data: &[u8]) -> u64 {
    // Eight bytes at a time: the byte-at-a-time loop was half of the time
    // a slot migration's source spent dumping its keys (every DUMP payload
    // carries one), and showed in RDB saves and loads too.
    let t = &CRC64_TAB8;
    let (chunks, rest) = data.as_chunks::<8>();
    for c in chunks {
        crc ^= u64::from_le_bytes(*c);
        crc = t[7][(crc & 0xFF) as usize]
            ^ t[6][((crc >> 8) & 0xFF) as usize]
            ^ t[5][((crc >> 16) & 0xFF) as usize]
            ^ t[4][((crc >> 24) & 0xFF) as usize]
            ^ t[3][((crc >> 32) & 0xFF) as usize]
            ^ t[2][((crc >> 40) & 0xFF) as usize]
            ^ t[1][((crc >> 48) & 0xFF) as usize]
            ^ t[0][(crc >> 56) as usize];
    }
    for &b in rest {
        crc = CRC64_TAB[((crc ^ (b as u64)) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc
}

pub fn crc64(data: &[u8]) -> u64 {
    crc64_update(0, data)
}

pub fn load_rdb(
    path: &std::path::Path,
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
) -> std::io::Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let data = crate::aof::MappedFile::open(path)?;
    load_rdb_bytes(&data, db, shard_id, num_shards)
}

/// Loads this shard's keys from an RDB file: the Redis/Valkey encoding
/// (see [`crate::redis_rdb`]) or, for files written by older Rudis
/// versions, the legacy Rudis encoding.
///
/// A file that starts `REDIS0011` + `SELECTDB 0` (no AUX fields) could be
/// either; it is tried as Redis format first and, if that fails, loaded
/// again as legacy format. If both fail, the Redis-format error is
/// reported.
pub fn load_rdb_bytes(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
) -> std::io::Result<usize> {
    load_rdb_bytes_with_crc(data, db, shard_id, num_shards, true)
}

/// Like [`load_rdb_bytes`], optionally skipping the CRC64 pass when already
/// verified during full-sync transfer.
pub fn load_rdb_bytes_with_crc(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
    verify_crc: bool,
) -> std::io::Result<usize> {
    let loaded = load_rdb_bytes_inner(data, db, shard_id, num_shards, verify_crc);
    // The load's freed buffers would otherwise sit in this thread's
    // allocator cache, counted against maxmemory.
    crate::allocator::flush_thread_cache();
    loaded
}

fn load_rdb_bytes_inner(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
    verify_crc: bool,
) -> std::io::Result<usize> {
    use crate::redis_rdb::{FileKind, classify, header_version, load_file_with_crc};
    if data.is_empty() {
        return Ok(0);
    }
    let invalid = |msg: String| std::io::Error::new(std::io::ErrorKind::InvalidData, msg);
    if !data.starts_with(b"REDIS") {
        return Err(invalid("Invalid RDB magic header".to_string()));
    }
    if data.len() < 18 && header_version(data).is_ok_and(|v| v >= 5) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "RDB file is truncated (shorter than header + EOF + checksum)",
        ));
    }
    let loaded = match classify(data) {
        FileKind::Redis => load_file_with_crc(data, db, shard_id, num_shards, false, verify_crc)
            .map_err(|e| invalid(e.to_string())),
        FileKind::Ambiguous => {
            match load_file_with_crc(data, db, shard_id, num_shards, true, verify_crc) {
                Ok(n) => Ok(n),
                Err(redis_err) => {
                    // Drop whatever the failed attempt loaded.
                    db.flushall();
                    load_legacy_rdb(data, db, shard_id, num_shards).map_err(|legacy_err| {
                        invalid(format!(
                            "{redis_err} (and it is not a legacy rudis RDB either: {legacy_err})"
                        ))
                    })
                }
            }
        }
    };
    // The keys bypassed the indexing hooks: index them now that all of
    // them (and every index definition) are in.
    if loaded.is_ok() {
        db.rebuild_search_indices();
    }
    loaded
}

/// Loads an RDB file in the encoding Rudis wrote before it adopted the
/// Redis one (u32 little-endian lengths; see
/// [`RudisTable::deserialize_val_payload`]).
fn load_legacy_rdb(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
) -> std::io::Result<usize> {
    if data.len() < 18 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "RDB file is truncated (shorter than header + EOF + checksum)",
        ));
    }
    let content_len = data.len() - 8;
    let expected_crc = u64::from_le_bytes(data[content_len..].try_into().unwrap());
    let actual_crc = crc64(&data[..content_len]);
    if expected_crc != actual_crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "RDB CRC error: CRC64 checksum mismatch in RDB file",
        ));
    }
    // Skip REDIS0011
    let (cursor, saw_eof, count) =
        load_legacy_records(data, 9, content_len, db, shard_id, num_shards, true);
    if !saw_eof {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "RDB parse error at offset {}: truncated, corrupt or unsupported record",
                cursor
            ),
        ));
    }
    Ok(count)
}

/// Attempts to decode a legacy Rudis RDB preamble from the start of `data`,
/// returning `(preamble_byte_len, keys_loaded)` if valid.
pub(crate) fn try_load_legacy_rdb_preamble(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
) -> Option<(usize, usize)> {
    if data.len() < 18 {
        return None;
    }
    db.flushall();
    let (cursor, saw_eof, count) = load_legacy_records(data, 9, data.len(), db, 0, 1, true);
    if !saw_eof || cursor + 1 + 8 > data.len() {
        db.flushall();
        return None;
    }
    let eof_end = cursor + 1;
    let expected_crc = u64::from_le_bytes(data[eof_end..eof_end + 8].try_into().ok()?);
    let actual_crc = crc64(&data[..eof_end]);
    if expected_crc != 0 && expected_crc != actual_crc {
        db.flushall();
        return None;
    }
    Some((eof_end + 8, count))
}

/// Loads the legacy-format records of a `rudis-ext` AUX field (see
/// [`crate::redis_rdb::EXT_AUX_KEY`]). Returns the keys loaded.
pub(crate) fn load_legacy_ext(
    blob: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
) -> Result<usize, String> {
    let (cursor, saw_eof, count) =
        load_legacy_records(blob, 0, blob.len(), db, shard_id, num_shards, false);
    if saw_eof || cursor != blob.len() {
        return Err(format!(
            "truncated, corrupt or unsupported record at offset {cursor}"
        ));
    }
    Ok(count)
}

/// The legacy record loop over `data[start..content_len]`. Returns where it
/// stopped, whether that was the EOF opcode, and the keys loaded.
///
/// A record starts with an opcode (EOF, SELECTDB, an expiry) or with its
/// key's length (u32 little-endian), so a key whose length's low byte is
/// 0xFC..=0xFF reads as an opcode. `opcodes: false` reads every record as
/// a key: a `rudis-ext` blob ([`load_legacy_ext`]) holds no opcodes, and a
/// vector set element whose `vec:<set>:<element>` key had such a length
/// made the whole RDB unloadable.
fn load_legacy_records(
    data: &[u8],
    start: usize,
    content_len: usize,
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
    opcodes: bool,
) -> (usize, bool, usize) {
    let (now, unix_ns) = crate::clock::now_pair();
    let unix_now = unix_ns.as_millis() as u64;

    let mut cursor = start;
    let mut count = 0;
    // The writer always terminates with 0xFF; every malformed/unsupported
    // record below `break`s early, which we turn into an error after the loop.
    let mut saw_eof = false;
    let key_load_delay = crate::connection::key_load_delay_us();
    let mut delayed_for = 0;

    while cursor < content_len {
        // `key-load-delay` after each key this shard added.
        if key_load_delay > 0 && count > delayed_for {
            delayed_for = count;
            std::thread::sleep(Duration::from_micros(key_load_delay));
        }
        let op = if opcodes { data[cursor] } else { 0 };
        if op == 0xFF {
            // EOF
            saw_eof = true;
            break;
        }
        if op == 0xFE {
            // SELECTDB
            cursor += 1;
            if cursor < content_len {
                cursor += 1; // DB number
            }
            continue;
        }

        let mut expire_at = None;
        if op == 0xFC {
            // EXPIRETIME_MS
            cursor += 1;
            if cursor + 8 > content_len {
                break;
            }
            let exp_unix_ms = u64::from_le_bytes(data[cursor..cursor + 8].try_into().unwrap());
            cursor += 8;
            if exp_unix_ms <= unix_now {
                // Expired - skip key and value
                if cursor + 4 > content_len {
                    break;
                }
                let k_len =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                if cursor + k_len > content_len {
                    break;
                }
                cursor += k_len;
                if let Ok((_, consumed)) =
                    RudisTable::deserialize_val_payload(&data[cursor..content_len])
                {
                    cursor += consumed;
                } else {
                    break;
                }
                continue;
            }
            expire_at = Some(crate::clock::now() + Duration::from_millis(exp_unix_ms - unix_now));
        } else if op == 0xFD {
            // EXPIRETIME_SEC
            cursor += 1;
            if cursor + 4 > content_len {
                break;
            }
            let exp_unix_sec =
                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as u64;
            cursor += 4;
            let exp_unix_ms = exp_unix_sec * 1000;
            if exp_unix_ms <= unix_now {
                if cursor + 4 > content_len {
                    break;
                }
                let k_len =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                if cursor + k_len > content_len {
                    break;
                }
                cursor += k_len;
                if let Ok((_, consumed)) =
                    RudisTable::deserialize_val_payload(&data[cursor..content_len])
                {
                    cursor += consumed;
                } else {
                    break;
                }
                continue;
            }
            expire_at = Some(crate::clock::now() + Duration::from_millis(exp_unix_ms - unix_now));
        }

        if cursor + 4 > content_len {
            break;
        }
        let k_len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
        cursor += 4;
        if cursor + k_len > content_len {
            break;
        }
        let key = Bytes::copy_from_slice(&data[cursor..cursor + k_len]);
        cursor += k_len;

        if cursor >= content_len {
            break;
        }
        let type_byte = data[cursor];
        if type_byte == 7 {
            cursor += 1;
            if cursor + 4 > content_len {
                break;
            }
            let json_len =
                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            if cursor + json_len > content_len {
                break;
            }
            if let Ok(json_str) = std::str::from_utf8(&data[cursor..cursor + json_len])
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(json_str)
                && crate::router::target_shard(&key, num_shards) == shard_id
            {
                db.json_store.insert_raw(key.clone(), val);
                count += 1;
            }
            cursor += json_len;
            continue;
        } else if type_byte == 8 {
            cursor += 1;
            let Ok((value, used)) =
                crate::probabilistic::BloomFilter::decode(&data[cursor..content_len])
            else {
                break;
            };
            cursor += used;
            if crate::router::target_shard(&key, num_shards) == shard_id {
                db.probabilistic_store
                    .bloom_filters
                    .insert(key.clone(), value);
                count += 1;
            }
            continue;
        } else if type_byte == 9 {
            cursor += 1;
            if cursor + 4 > content_len {
                break;
            }
            let idx_name_len =
                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            if cursor + idx_name_len > content_len {
                break;
            }
            let idx_name =
                String::from_utf8_lossy(&data[cursor..cursor + idx_name_len]).to_string();
            cursor += idx_name_len;

            if cursor + 4 > content_len {
                break;
            }
            let doc_key_len =
                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            if cursor + doc_key_len > content_len {
                break;
            }
            let doc_key = Bytes::copy_from_slice(&data[cursor..cursor + doc_key_len]);
            cursor += doc_key_len;

            if cursor + 5 > content_len {
                break;
            }
            let metric_byte = data[cursor];
            let has_vset_ext = (metric_byte & 0x80) != 0;
            let metric = match metric_byte & 0x07 {
                0 => crate::vector::VectorMetric::Cosine,
                1 => crate::vector::VectorMetric::L2,
                _ => crate::vector::VectorMetric::IP,
            };
            let vec_len =
                u32::from_le_bytes(data[cursor + 1..cursor + 5].try_into().unwrap()) as usize;
            cursor += 5;
            if cursor + vec_len * 4 > content_len {
                break;
            }
            let mut vector = Vec::with_capacity(vec_len);
            for i in 0..vec_len {
                let bits = u32::from_le_bytes(
                    data[cursor + i * 4..cursor + (i + 1) * 4]
                        .try_into()
                        .unwrap(),
                );
                vector.push(f32::from_bits(bits));
            }
            cursor += vec_len * 4;
            let is_owned = crate::router::target_shard(idx_name.as_bytes(), num_shards) == shard_id;
            if has_vset_ext {
                if cursor + 10 > content_len {
                    break;
                }
                let vset_flags = data[cursor];
                let is_redis_vset = (vset_flags & 0x01) != 0;
                let quantize = (vset_flags & 0x02) != 0;
                let pq = (vset_flags & 0x04) != 0;
                let tiered = (vset_flags & 0x08) != 0;
                let quant = match data[cursor + 1] {
                    0 => crate::vector::VQuant::NoQuant,
                    1 => crate::vector::VQuant::Q8,
                    _ => crate::vector::VQuant::Bin,
                };
                let m =
                    u32::from_le_bytes(data[cursor + 2..cursor + 6].try_into().unwrap()) as usize;
                let attr_len =
                    u32::from_le_bytes(data[cursor + 6..cursor + 10].try_into().unwrap()) as usize;
                cursor += 10;
                if cursor + attr_len > content_len {
                    break;
                }
                let setattr = if attr_len > 0 {
                    Some(String::from_utf8_lossy(&data[cursor..cursor + attr_len]).to_string())
                } else {
                    None
                };
                cursor += attr_len;
                if is_owned {
                    let _ = db.vadd_ext(
                        &idx_name,
                        doc_key,
                        vector,
                        Some(metric),
                        quantize,
                        pq,
                        tiered,
                        None,
                        Some(quant),
                        None,
                        setattr,
                        Some(m),
                        is_redis_vset,
                    );
                    count += 1;
                }
            } else if is_owned {
                let _ = db.vadd(
                    &idx_name,
                    doc_key,
                    vector,
                    Some(metric),
                    false,
                    false,
                    false,
                );
                count += 1;
            }
            continue;
        } else if type_byte == 10 {
            cursor += 1;
            let Ok((value, used)) =
                crate::probabilistic::CuckooFilter::decode(&data[cursor..content_len])
            else {
                break;
            };
            cursor += used;
            if crate::router::target_shard(&key, num_shards) == shard_id {
                db.probabilistic_store
                    .cuckoo_filters
                    .insert(key.clone(), value);
                count += 1;
            }
            continue;
        } else if type_byte == 11 {
            cursor += 1;
            let Ok((value, used)) =
                crate::probabilistic::CountMinSketch::decode(&data[cursor..content_len])
            else {
                break;
            };
            cursor += used;
            if crate::router::target_shard(&key, num_shards) == shard_id {
                db.probabilistic_store
                    .cms_sketches
                    .insert(key.clone(), value);
                count += 1;
            }
            continue;
        } else if type_byte == 12 {
            cursor += 1;
            let Ok((value, used)) = crate::probabilistic::TopK::decode(&data[cursor..content_len])
            else {
                break;
            };
            cursor += used;
            if crate::router::target_shard(&key, num_shards) == shard_id {
                db.probabilistic_store
                    .topk_trackers
                    .insert(key.clone(), value);
                count += 1;
            }
            continue;
        } else if type_byte == 13 {
            cursor += 1;
            if cursor + 4 > content_len {
                break;
            }
            let payload_len =
                u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            if cursor + payload_len > content_len {
                break;
            }
            let payload = &data[cursor..cursor + payload_len];
            cursor += payload_len;
            // Every shard's CRDT state is in the file; keep this shard's.
            if let Ok(entries) = crate::crdt::decode_sync_payload(payload) {
                db.crdt_store.merge_entries(
                    entries
                        .into_iter()
                        .filter(|e| crate::router::target_shard(e.key(), num_shards) == shard_id),
                );
            }
            count += 1;
            continue;
        } else if type_byte == 14 {
            cursor += 1;
            if cursor + 4 > content_len {
                break;
            }
            let f_count = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            let is_owned = crate::router::target_shard(&key, num_shards) == shard_id;
            let mut expired_on_disk = Vec::new();
            for _ in 0..f_count {
                if cursor + 4 > content_len {
                    break;
                }
                let f_len =
                    u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
                cursor += 4;
                if cursor + f_len + 8 > content_len {
                    break;
                }
                let field = Bytes::copy_from_slice(&data[cursor..cursor + f_len]);
                let exp_unix_ms = u64::from_le_bytes(
                    data[cursor + f_len..cursor + f_len + 8].try_into().unwrap(),
                );
                cursor += f_len + 8;
                if is_owned {
                    if exp_unix_ms > unix_now || crate::connection::access_expired_allowed() {
                        // While an AOF replays nothing expires (its later
                        // commands may still save the field).
                        db.table
                            .hash_field_expires
                            .entry(key.clone())
                            .or_default()
                            .insert(field, unix_ms_to_instant(exp_unix_ms, now, unix_ns));
                    } else {
                        expired_on_disk.push(field);
                    }
                }
            }
            if is_owned
                && !expired_on_disk.is_empty()
                && let Ok(n) = db.table.hdel(&key, &expired_on_disk)
            {
                add_expired_subkeys(n);
            }
            continue;
        } else if crate::redis_rdb::AI_NATIVE_RECORD_TYPES.contains(&type_byte) {
            cursor += 1;
            let is_owned = crate::router::target_shard(&key, num_shards) == shard_id;
            let mut slice = &data[cursor..content_len];
            let before_len = slice.len();
            if db
                .restore_ai_native_rdb_record(type_byte, key, &mut slice, unix_now, is_owned)
                .is_err()
            {
                break;
            }
            cursor += before_len - slice.len();
            if is_owned {
                count += 1;
            }
            continue;
        } else if type_byte == crate::redis_rdb::EXT_TYPE_STREAM_EXTRAS
            || type_byte == crate::redis_rdb::EXT_TYPE_STREAM_EXTRAS_V2
        {
            // IDMP / XNACK state of a stream loaded just before.
            let v2 = type_byte == crate::redis_rdb::EXT_TYPE_STREAM_EXTRAS_V2;
            cursor += 1;
            let stream = if crate::router::target_shard(&key, num_shards) == shard_id {
                db.table.stream_for_load(&key)
            } else {
                None
            };
            match crate::redis_rdb::apply_stream_extras(&data[cursor..content_len], stream, v2) {
                Ok(used) => cursor += used,
                Err(_) => break,
            }
            continue;
        } else if type_byte == crate::redis_rdb::EXT_TYPE_SEARCH_INDEX {
            // A search index definition, as its FT.CREATE command. Every
            // shard keeps it; `rebuild_search_indices` indexes the keys once
            // the whole file is loaded.
            cursor += 1;
            if cursor + 4 > content_len {
                break;
            }
            let len = u32::from_le_bytes(data[cursor..cursor + 4].try_into().unwrap()) as usize;
            cursor += 4;
            if cursor + len > content_len {
                break;
            }
            let mut resp = bytes::BytesMut::from(&data[cursor..cursor + len]);
            let Ok(Some(crate::resp::Command::FtCreate {
                index,
                on_type,
                prefixes,
                fields,
                schema_fields,
            })) = crate::resp::parse_command(&mut resp)
            else {
                break;
            };
            cursor += len;
            let schema = crate::search::IndexSchema {
                name: index,
                on_type,
                prefixes,
                fields: *fields,
                schema_fields: *schema_fields,
            };
            db.search_indices.insert(
                schema.name.clone(),
                crate::search::InvertedIndex::new(schema),
            );
            continue;
        }

        let (val, consumed) = match RudisTable::deserialize_val_payload(&data[cursor..content_len])
        {
            Ok(res) => res,
            Err(_) => break,
        };
        cursor += consumed;

        if crate::router::target_shard(&key, num_shards) == shard_id {
            db.table.del(&key);
            if expire_at.is_some() {
                db.table.num_expires += 1;
            }
            db.table.table.insert(RudisEntry::new(
                CompactKey::new(&key),
                val,
                Expiry::from(expire_at),
            ));
            count += 1;
        }
    }

    (cursor, saw_eof, count)
}

#[cfg(test)]
mod tests;
