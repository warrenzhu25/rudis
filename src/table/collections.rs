//! Core collection value types (`RudisZSet`, `RudisSet`, `RudisStream`) for `RudisTable`.

use super::*;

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

pub(super) const SMALL_ZSET_LIMIT: usize = 128;
/// Maximum byte length of a single member kept in `PackedZSet` (matches Redis/Valkey
/// `zset-max-listpack-value = 64`). Larger members promote to `ZIndex` so updates
/// never memmove large blobs across the packed buffer.
pub(super) const SMALL_ZSET_MAX_VALUE: usize = 64;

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

pub(super) const SMALL_SET_LIMIT: usize = 64;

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
