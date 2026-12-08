//! Compact owned byte strings for table keys and string values.
//!
//! [`CompactKey`] is 24 bytes, against 32 for `Bytes`. Strings of up to
//! [`INLINE_CAP`] bytes are stored inline with no heap allocation; longer
//! ones live in an exact-size `Box<[u8]>`. Most real keys are short, so
//! storing them inline saves a 16–32 B allocation per key, and comparing a
//! key during a lookup doesn't need a pointer dereference (a likely cache
//! miss). Written in safe Rust only.

use bytes::Bytes;
use std::borrow::Borrow;
use std::fmt;
use std::ops::Deref;
use std::ptr::NonNull;

/// Longest string stored inline. Chosen so the enum is exactly 24 bytes:
/// 1 B tag + 23 B data (`Inline23`), or 1 B tag + 1 B length + 22 B data (`Inline`).
pub const INLINE_CAP: usize = 23;
const INLINE_SHORT_CAP: usize = 22;

/// Longest key stored inline together with an expiry deadline:
/// 1 B tag + 18 B data + 5 B deadline (`InlineTtl18`), or 1 B tag + 1 B length + 17 B data + 5 B deadline.
pub const INLINE_TTL_CAP: usize = 18;
const INLINE_TTL_SHORT_CAP: usize = 17;

const NANOS_PER_MS: u64 = 1_000_000;

/// Packs a deadline (`table::Expiry` raw form: nanoseconds since its base,
/// plus one) into 40 bits of milliseconds, rounded to the nearest one (at
/// most 0.5 ms off, so PTTL never reports more than the TTL that was set).
/// The `Expiry` base is aligned to a wall-clock millisecond, so absolute
/// deadlines (`PXAT`/`PEXPIREAT`) land on the grid and round-trip exactly
/// through `PEXPIRETIME`. `None` past ~34.8 years from the base; those keys
/// use the heap form.
#[inline(always)]
fn pack_ttl_ms(ttl: u64) -> Option<[u8; 5]> {
    let ns = ttl - 1;
    let ms = ns / NANOS_PER_MS + u64::from(ns % NANOS_PER_MS >= NANOS_PER_MS / 2) + 1;
    if ms >> 40 != 0 {
        return None;
    }
    let b = ms.to_le_bytes();
    Some([b[0], b[1], b[2], b[3], b[4]])
}

#[inline(always)]
fn unpack_ttl_ms(b: [u8; 5]) -> u64 {
    let ms = u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], 0, 0, 0]);
    (ms - 1) * NANOS_PER_MS + 1
}

/// A table key, optionally carrying the key's packed expiry deadline (a
/// non-zero `u64`, see `table::Expiry`).
///
/// Keeping the deadline here instead of in every table entry saves 8 B per
/// key without a TTL. Keys with a TTL pay nothing extra when they fit in
/// [`INLINE_TTL_CAP`] (the deadline is then kept at millisecond precision,
/// Redis's own expiry precision); longer ones store the exact deadline as an 8-byte prefix of
/// their heap allocation, which a lookup reads anyway to compare the key.
#[derive(Clone)]
pub enum CompactKey {
    Inline {
        len: u8,
        data: [u8; INLINE_SHORT_CAP],
    },
    Inline23([u8; INLINE_CAP]),
    InlineTtl {
        len: u8,
        data: [u8; INLINE_TTL_SHORT_CAP],
        /// Deadline in milliseconds, see `pack_ttl_ms`.
        ttl: [u8; 5],
    },
    InlineTtl18 {
        data: [u8; INLINE_TTL_CAP],
        /// Deadline in milliseconds, see `pack_ttl_ms`.
        ttl: [u8; 5],
    },
    Heap(Box<[u8]>),
    /// Heap key with a deadline: bytes `[..8]` are the deadline, the key
    /// follows.
    HeapTtl(Box<[u8]>),
}

const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24);

impl CompactKey {
    #[inline]
    pub fn new(s: &[u8]) -> Self {
        if s.len() <= INLINE_SHORT_CAP {
            let mut data = [0u8; INLINE_SHORT_CAP];
            data[..s.len()].copy_from_slice(s);
            CompactKey::Inline {
                len: s.len() as u8,
                data,
            }
        } else if s.len() == INLINE_CAP {
            let mut data = [0u8; INLINE_CAP];
            data.copy_from_slice(s);
            CompactKey::Inline23(data)
        } else {
            CompactKey::Heap(Box::from(s))
        }
    }

    /// A key carrying the packed deadline `ttl` (0 = none).
    #[inline]
    pub fn with_ttl(s: &[u8], ttl: u64) -> Self {
        if ttl == 0 {
            Self::new(s)
        } else if s.len() <= INLINE_TTL_SHORT_CAP
            && let Some(packed) = pack_ttl_ms(ttl)
        {
            let mut data = [0u8; INLINE_TTL_SHORT_CAP];
            data[..s.len()].copy_from_slice(s);
            CompactKey::InlineTtl {
                len: s.len() as u8,
                data,
                ttl: packed,
            }
        } else if s.len() == INLINE_TTL_CAP
            && let Some(packed) = pack_ttl_ms(ttl)
        {
            let mut data = [0u8; INLINE_TTL_CAP];
            data.copy_from_slice(s);
            CompactKey::InlineTtl18 { data, ttl: packed }
        } else {
            let mut v = Vec::with_capacity(8 + s.len());
            v.extend_from_slice(&ttl.to_ne_bytes());
            v.extend_from_slice(s);
            CompactKey::HeapTtl(v.into_boxed_slice())
        }
    }

    /// The packed deadline, or 0 if the key has none. Inline keys return it
    /// rounded to the nearest millisecond.
    #[inline(always)]
    pub fn ttl(&self) -> u64 {
        match self {
            CompactKey::Inline { .. } | CompactKey::Inline23(_) | CompactKey::Heap(_) => 0,
            CompactKey::InlineTtl { ttl, .. } | CompactKey::InlineTtl18 { ttl, .. } => {
                unpack_ttl_ms(*ttl)
            }
            CompactKey::HeapTtl(b) => {
                u64::from_ne_bytes(b[..8].try_into().expect("8-byte ttl prefix"))
            }
        }
    }

    /// Sets the packed deadline (0 clears it). Updates in place when the
    /// representation doesn't change, otherwise re-encodes the key.
    #[inline]
    pub fn set_ttl(&mut self, ttl: u64) {
        match self {
            CompactKey::InlineTtl { ttl: t, .. } | CompactKey::InlineTtl18 { ttl: t, .. }
                if ttl != 0
                    && let Some(packed) = pack_ttl_ms(ttl) =>
            {
                *t = packed
            }
            CompactKey::HeapTtl(b) if ttl != 0 => b[..8].copy_from_slice(&ttl.to_ne_bytes()),
            CompactKey::Inline { .. } | CompactKey::Inline23(_) | CompactKey::Heap(_)
                if ttl == 0 => {}
            _ => {
                let new = Self::with_ttl(self.as_slice(), ttl);
                *self = new;
            }
        }
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            CompactKey::Inline { len, data } => &data[..*len as usize],
            CompactKey::Inline23(data) => data,
            CompactKey::Heap(b) => b,
            CompactKey::InlineTtl { len, data, .. } => &data[..*len as usize],
            CompactKey::InlineTtl18 { data, .. } => data,
            CompactKey::HeapTtl(b) => &b[8..],
        }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        match self {
            CompactKey::Inline { len, .. } | CompactKey::InlineTtl { len, .. } => *len as usize,
            CompactKey::Inline23(_) => INLINE_CAP,
            CompactKey::InlineTtl18 { .. } => INLINE_TTL_CAP,
            CompactKey::Heap(b) => b.len(),
            CompactKey::HeapTtl(b) => b.len() - 8,
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline(always)]
    pub fn is_inline(&self) -> bool {
        matches!(
            self,
            CompactKey::Inline { .. }
                | CompactKey::Inline23(_)
                | CompactKey::InlineTtl { .. }
                | CompactKey::InlineTtl18 { .. }
        )
    }

    /// Bytes held on the heap beyond the 24-byte struct itself.
    #[inline(always)]
    pub fn heap_bytes(&self) -> usize {
        match self {
            CompactKey::Inline { .. }
            | CompactKey::Inline23(_)
            | CompactKey::InlineTtl { .. }
            | CompactKey::InlineTtl18 { .. } => 0,
            CompactKey::Heap(b) | CompactKey::HeapTtl(b) => b.len(),
        }
    }

    /// Copy into an owned `Bytes` (one allocation, or none when empty).
    #[inline]
    pub fn to_bytes(&self) -> Bytes {
        let s = self.as_slice();
        if s.is_empty() {
            Bytes::new()
        } else {
            Bytes::copy_from_slice(s)
        }
    }
}

impl Default for CompactKey {
    #[inline]
    fn default() -> Self {
        CompactKey::Inline {
            len: 0,
            data: [0; INLINE_SHORT_CAP],
        }
    }
}

impl Deref for CompactKey {
    type Target = [u8];
    #[inline(always)]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for CompactKey {
    #[inline(always)]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Borrow<[u8]> for CompactKey {
    #[inline(always)]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl From<&[u8]> for CompactKey {
    #[inline]
    fn from(s: &[u8]) -> Self {
        CompactKey::new(s)
    }
}

impl From<&Bytes> for CompactKey {
    #[inline]
    fn from(b: &Bytes) -> Self {
        CompactKey::new(b)
    }
}

impl From<Bytes> for CompactKey {
    #[inline]
    fn from(b: Bytes) -> Self {
        CompactKey::new(&b)
    }
}

impl From<&CompactKey> for Bytes {
    #[inline]
    fn from(k: &CompactKey) -> Self {
        k.to_bytes()
    }
}

impl From<CompactKey> for Bytes {
    #[inline]
    fn from(k: CompactKey) -> Self {
        match k {
            // Reuse the exact-size allocation; no copy.
            CompactKey::Heap(b) => Bytes::from(b),
            inline => inline.to_bytes(),
        }
    }
}

impl PartialEq for CompactKey {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for CompactKey {}

impl PartialEq<[u8]> for CompactKey {
    #[inline(always)]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl PartialEq<&[u8]> for CompactKey {
    #[inline(always)]
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl PartialEq<Bytes> for CompactKey {
    #[inline(always)]
    fn eq(&self, other: &Bytes) -> bool {
        self.as_slice() == other.as_ref()
    }
}

impl PartialEq<CompactKey> for Bytes {
    #[inline(always)]
    fn eq(&self, other: &CompactKey) -> bool {
        self.as_ref() == other.as_slice()
    }
}

impl PartialOrd for CompactKey {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CompactKey {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl std::hash::Hash for CompactKey {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // Same as `[u8]`, so `Borrow<[u8]>` lookups agree.
        self.as_slice().hash(state)
    }
}

impl fmt::Debug for CompactKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Bytes::copy_from_slice(self.as_slice()), f)
    }
}

/// Values at least this long are converted to a (boxed) `Bytes` on their
/// first read, so reads hand out a refcount clone instead of copying.
pub const SHARE_MIN: usize = 256;

/// Longest string value stored inline as raw contiguous bytes (`Inline` up to
/// 14 B, `Inline15` at 15 B).
pub const STR_INLINE_CAP: usize = 15;
const STR_INLINE_SHORT_CAP: usize = 14;

/// Longest string value stored inline when every byte is 7-bit ASCII: 16
/// bytes fill a 14-byte buffer (`Packed`), 17 bytes fill a 15-byte buffer (`Packed17`).
pub const STR_PACKED_CAP: usize = 17;
const STR_PACKED_SHORT_CAP: usize = 16;

/// Longest string value stored inline using 6-bit (`18..=20` B), 5-bit
/// (`21..=24` B), or 4-bit lowercase hex (`25..=30` B) packing inside the
/// 15-byte payload.
pub const STR_MAX_PACKED_CAP: usize = 30;

const ALPHABET_6A: &[u8; 64] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz:-";
const ALPHABET_6B: &[u8; 64] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_.";
const ALPHABET_5A: &[u8; 32] = b"0123456789abcdef:-_.TZ /+ghiklnv";
const ALPHABET_5B: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz:-_./ ";
const ALPHABET_4: &[u8; 16] = b"0123456789abcdef";

const fn build_encode_table(alphabet: &[u8]) -> [u8; 256] {
    let mut table = [0xFFu8; 256];
    let mut i = 0;
    while i < alphabet.len() {
        table[alphabet[i] as usize] = i as u8;
        i += 1;
    }
    table
}

const ENCODE_6A: [u8; 256] = build_encode_table(ALPHABET_6A);
const ENCODE_6B: [u8; 256] = build_encode_table(ALPHABET_6B);
const ENCODE_5A: [u8; 256] = build_encode_table(ALPHABET_5A);
const ENCODE_5B: [u8; 256] = build_encode_table(ALPHABET_5B);
const ENCODE_4: [u8; 256] = build_encode_table(ALPHABET_4);

#[inline(always)]
pub(crate) fn packed6_len(n: usize) -> usize {
    (n * 6).div_ceil(8)
}

#[inline(always)]
pub(crate) fn packed5_len(n: usize) -> usize {
    (n * 5).div_ceil(8)
}

#[inline(always)]
pub(crate) fn packed4_len(n: usize) -> usize {
    n.div_ceil(2)
}

#[inline]
fn try_pack4_inline(s: &[u8]) -> Option<[u8; 15]> {
    let mut out = [0u8; 15];
    let mut i = 0;
    let mut j = 0;
    while i + 1 < s.len() {
        let lo = ENCODE_4[s[i] as usize];
        let hi = ENCODE_4[s[i + 1] as usize];
        if (lo | hi) & 0xF0 != 0 {
            return None;
        }
        out[j] = lo | (hi << 4);
        i += 2;
        j += 1;
    }
    if i < s.len() {
        let lo = ENCODE_4[s[i] as usize];
        if lo == 0xFF {
            return None;
        }
        out[j] = lo;
    }
    Some(out)
}

#[inline]
fn unpack4_inline(data: &[u8; 15], len: usize) -> [u8; STR_MAX_PACKED_CAP] {
    let mut out = [0u8; STR_MAX_PACKED_CAP];
    let mut i = 0;
    for &b in data.iter() {
        if i >= len {
            break;
        }
        out[i] = ALPHABET_4[(b & 0x0F) as usize];
        i += 1;
        if i >= len {
            break;
        }
        out[i] = ALPHABET_4[(b >> 4) as usize];
        i += 1;
    }
    out
}

fn try_pack4_into_buf(s: &[u8], out: &mut [u8]) -> Option<usize> {
    if ENCODE_4[s[0] as usize] == 0xFF {
        return None;
    }
    let mut i = 0;
    let mut j = 0;
    while i + 1 < s.len() {
        let lo = ENCODE_4[s[i] as usize];
        let hi = ENCODE_4[s[i + 1] as usize];
        if (lo | hi) & 0xF0 != 0 {
            return None;
        }
        out[j] = lo | (hi << 4);
        i += 2;
        j += 1;
    }
    if i < s.len() {
        let lo = ENCODE_4[s[i] as usize];
        if lo == 0xFF {
            return None;
        }
        out[j] = lo;
        j += 1;
    }
    Some(j)
}

fn try_pack4_heap(s: &[u8]) -> Option<Box<[u8]>> {
    let mut buf = [0u8; 128];
    let n = try_pack4_into_buf(s, &mut buf)?;
    Some(Box::from(&buf[..n]))
}

fn unpack4_heap_into(packed: &[u8], len: usize, out: &mut Vec<u8>) {
    out.reserve(len);
    let mut rem = len;
    for &b in packed {
        if rem == 0 {
            break;
        }
        out.push(ALPHABET_4[(b & 0x0F) as usize]);
        rem -= 1;
        if rem == 0 {
            break;
        }
        out.push(ALPHABET_4[(b >> 4) as usize]);
        rem -= 1;
    }
}

fn try_pack6_into_buf(s: &[u8], enc: &[u8; 256], out: &mut [u8]) -> Option<usize> {
    if enc[s[0] as usize] == 0xFF {
        return None;
    }
    let mut j = 0;
    let (chunks, rem) = s.as_chunks::<4>();
    for c in chunks {
        let c0 = enc[c[0] as usize];
        let c1 = enc[c[1] as usize];
        let c2 = enc[c[2] as usize];
        let c3 = enc[c[3] as usize];
        if (c0 | c1 | c2 | c3) & 0xC0 != 0 {
            return None;
        }
        let v = (c0 as u32) | ((c1 as u32) << 6) | ((c2 as u32) << 12) | ((c3 as u32) << 18);
        let b = v.to_le_bytes();
        out[j..j + 3].copy_from_slice(&b[..3]);
        j += 3;
    }
    if !rem.is_empty() {
        let mut v = 0u32;
        for (i, &b) in rem.iter().enumerate() {
            let code = enc[b as usize];
            if code == 0xFF {
                return None;
            }
            v |= (code as u32) << (6 * i);
        }
        let need = packed6_len(rem.len());
        out[j..j + need].copy_from_slice(&v.to_le_bytes()[..need]);
        j += need;
    }
    Some(j)
}

fn try_pack6_heap(s: &[u8], enc: &[u8; 256]) -> Option<Box<[u8]>> {
    let mut buf = [0u8; 192];
    let n = try_pack6_into_buf(s, enc, &mut buf)?;
    Some(Box::from(&buf[..n]))
}

fn unpack6_heap_into(packed: &[u8], len: usize, dec: &[u8; 64], out: &mut Vec<u8>) {
    out.reserve(len);
    let full = len / 4;
    for i in 0..full {
        let off = i * 3;
        let v = (packed[off] as u32)
            | ((packed[off + 1] as u32) << 8)
            | ((packed[off + 2] as u32) << 16);
        out.push(dec[(v & 0x3F) as usize]);
        out.push(dec[((v >> 6) & 0x3F) as usize]);
        out.push(dec[((v >> 12) & 0x3F) as usize]);
        out.push(dec[((v >> 18) & 0x3F) as usize]);
    }
    let tail = len % 4;
    if tail > 0 {
        let off = full * 3;
        let mut v = 0u32;
        for (j, &b) in packed[off..].iter().enumerate() {
            v |= (b as u32) << (8 * j);
        }
        for j in 0..tail {
            out.push(dec[((v >> (6 * j)) & 0x3F) as usize]);
        }
    }
}

fn try_pack5_into_buf(s: &[u8], enc: &[u8; 256], out: &mut [u8]) -> Option<usize> {
    if enc[s[0] as usize] == 0xFF {
        return None;
    }
    let mut j = 0;
    let (chunks, rem) = s.as_chunks::<8>();
    for c in chunks {
        let c0 = enc[c[0] as usize];
        let c1 = enc[c[1] as usize];
        let c2 = enc[c[2] as usize];
        let c3 = enc[c[3] as usize];
        let c4 = enc[c[4] as usize];
        let c5 = enc[c[5] as usize];
        let c6 = enc[c[6] as usize];
        let c7 = enc[c[7] as usize];
        if (c0 | c1 | c2 | c3 | c4 | c5 | c6 | c7) & 0xE0 != 0 {
            return None;
        }
        let v = (c0 as u64)
            | ((c1 as u64) << 5)
            | ((c2 as u64) << 10)
            | ((c3 as u64) << 15)
            | ((c4 as u64) << 20)
            | ((c5 as u64) << 25)
            | ((c6 as u64) << 30)
            | ((c7 as u64) << 35);
        out[j..j + 5].copy_from_slice(&v.to_le_bytes()[..5]);
        j += 5;
    }
    if !rem.is_empty() {
        let mut v = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            let code = enc[b as usize];
            if code == 0xFF {
                return None;
            }
            v |= (code as u64) << (5 * i);
        }
        let need = packed5_len(rem.len());
        out[j..j + need].copy_from_slice(&v.to_le_bytes()[..need]);
        j += need;
    }
    Some(j)
}

fn try_pack5_heap(s: &[u8], enc: &[u8; 256]) -> Option<Box<[u8]>> {
    let mut buf = [0u8; 160];
    let n = try_pack5_into_buf(s, enc, &mut buf)?;
    Some(Box::from(&buf[..n]))
}

fn unpack5_heap_into(packed: &[u8], len: usize, dec: &[u8; 32], out: &mut Vec<u8>) {
    out.reserve(len);
    let full = len / 8;
    for i in 0..full {
        let off = i * 5;
        let v = (packed[off] as u64)
            | ((packed[off + 1] as u64) << 8)
            | ((packed[off + 2] as u64) << 16)
            | ((packed[off + 3] as u64) << 24)
            | ((packed[off + 4] as u64) << 32);
        for j in 0..8 {
            out.push(dec[((v >> (5 * j)) & 0x1F) as usize]);
        }
    }
    let tail = len % 8;
    if tail > 0 {
        let off = full * 5;
        let mut v = 0u64;
        for (j, &b) in packed[off..].iter().enumerate() {
            v |= (b as u64) << (8 * j);
        }
        for j in 0..tail {
            out.push(dec[((v >> (5 * j)) & 0x1F) as usize]);
        }
    }
}

#[inline]
fn try_pack_bits<const BITS: usize>(s: &[u8], enc: &[u8; 256]) -> Option<[u8; 15]> {
    let mut acc: u128 = 0;
    for (i, &b) in s.iter().enumerate() {
        let code = enc[b as usize];
        if code == 0xFF {
            return None;
        }
        acc |= (code as u128) << (BITS * i);
    }
    let bytes = acc.to_le_bytes();
    let mut out = [0u8; 15];
    out.copy_from_slice(&bytes[..15]);
    Some(out)
}

#[inline]
fn unpack_bits<const BITS: usize>(
    data: &[u8; 15],
    len: usize,
    dec: &[u8],
) -> [u8; STR_MAX_PACKED_CAP] {
    let mut raw = [0u8; 16];
    raw[..15].copy_from_slice(data);
    let mut acc = u128::from_le_bytes(raw);
    let mask = (1u128 << BITS) - 1;
    let mut out = [0u8; STR_MAX_PACKED_CAP];
    for slot in out.iter_mut().take(len) {
        *slot = dec[(acc & mask) as usize];
        acc >>= BITS;
    }
    out
}

/// String value stored in a table slot. 16 bytes, multiple representations:
/// - `Inline` / `Inline15`: up to [`STR_INLINE_CAP`] (15) raw bytes, no heap allocation.
/// - `Packed` / `Packed17`: `16..=17` bytes of 7-bit ASCII, no heap allocation.
/// - `Packed6A_*` / `Packed6B_*`: `18..=20` bytes of 6-bit ASCII (`0-9A-Za-z:-` or `0-9A-Za-z_.`), no heap allocation.
/// - `Packed5A_*` / `Packed5B_*`: `21..=24` bytes of 5-bit ASCII (hex/timestamps/identifiers or lowercase), no heap allocation.
/// - `Heap`: an exact-size `Box<[u8]>` split into a thin pointer and a
///   `u32` length (a fat `Box<[u8]>` plus the tag would need 24 bytes). How
///   every other non-inline value is written, so SET costs one allocation.
/// - `Shared`: a boxed `Bytes`. A `Heap` value of [`SHARE_MIN`] bytes or more
///   is converted in place (no copy) on its first read via
///   [`CompactStr::make_shared`], so later GETs (often cross-shard) are a
///   refcount clone rather than a malloc + memcpy.
pub enum CompactStr {
    Inline {
        len: u8,
        data: [u8; STR_INLINE_SHORT_CAP],
    },
    Inline15([u8; STR_INLINE_CAP]),
    Packed {
        len: u8,
        data: [u8; STR_INLINE_SHORT_CAP],
    },
    Packed17([u8; STR_INLINE_CAP]),
    Packed6A18([u8; STR_INLINE_CAP]),
    Packed6A19([u8; STR_INLINE_CAP]),
    Packed6A20([u8; STR_INLINE_CAP]),
    Packed6B18([u8; STR_INLINE_CAP]),
    Packed6B19([u8; STR_INLINE_CAP]),
    Packed6B20([u8; STR_INLINE_CAP]),
    Packed5A21([u8; STR_INLINE_CAP]),
    Packed5A22([u8; STR_INLINE_CAP]),
    Packed5A23([u8; STR_INLINE_CAP]),
    Packed5A24([u8; STR_INLINE_CAP]),
    Packed5B21([u8; STR_INLINE_CAP]),
    Packed5B22([u8; STR_INLINE_CAP]),
    Packed5B23([u8; STR_INLINE_CAP]),
    Packed5B24([u8; STR_INLINE_CAP]),
    Packed4_25([u8; STR_INLINE_CAP]),
    Packed4_26([u8; STR_INLINE_CAP]),
    Packed4_27([u8; STR_INLINE_CAP]),
    Packed4_28([u8; STR_INLINE_CAP]),
    Packed4_29([u8; STR_INLINE_CAP]),
    Packed4_30([u8; STR_INLINE_CAP]),
    /// Owns the allocation behind `ptr`: `len` bytes from a `Box<[u8]>`
    /// (see [`CompactStr::from_box`]), freed in `Drop`.
    Heap {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// An ASCII value of `len` bytes ([`HEAP_PACK_MIN`]..=[`HEAP_PACK_MAX`])
    /// stored 7 bits per byte in a leaked `Box<[u8]>` of
    /// `packed_len(len)` bytes; used only when that lands in a smaller
    /// allocator size class than the plain bytes would.
    HeapPacked {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// 6-bit packed heap string (`ALPHABET_6A`).
    HeapPacked6A {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// 6-bit packed heap string (`ALPHABET_6B`).
    HeapPacked6B {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// 5-bit packed heap string (`ALPHABET_5A`).
    HeapPacked5A {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// 5-bit packed heap string (`ALPHABET_5B`).
    HeapPacked5B {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// 4-bit lowercase-hex packed heap string (`ALPHABET_4`).
    HeapPacked4 {
        len: u32,
        ptr: NonNull<u8>,
    },
    /// An LZF-compressed value of uncompressed length `len` bytes (`>= COMPRESS_MIN`),
    /// stored in a leaked `Box<[u8]>` laid out as `[clen: u32 LE][lzf_bytes...]`.
    /// Only used when `string-compression` is enabled AND `4 + clen` drops to a
    /// strictly smaller jemalloc size class (saving >=20% RAM).
    HeapCompressed {
        len: u32,
        ptr: NonNull<u8>,
    },
    Shared(Box<Bytes>),
}

static STRING_COMPRESSION_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Minimum uncompressed byte length considered for adaptive LZF compression.
pub const COMPRESS_MIN: usize = 256;
/// Maximum uncompressed byte length compressed inline on `SET` (16 MiB).
pub const COMPRESS_MAX: usize = 16 * 1024 * 1024;

#[inline(always)]
pub fn string_compression_enabled() -> bool {
    STRING_COMPRESSION_ENABLED.load(std::sync::atomic::Ordering::Relaxed)
}

pub fn set_string_compression(enabled: bool) {
    STRING_COMPRESSION_ENABLED.store(enabled, std::sync::atomic::Ordering::Release);
}

/// Approximate jemalloc size class for any allocation size `n`.
/// Compression only pays when `alloc_class_any(4 + clen) < alloc_class_any(n)`.
#[inline(always)]
fn alloc_class_any(n: usize) -> usize {
    if n <= 128 {
        n.div_ceil(16) * 16
    } else if n <= 256 {
        n.div_ceil(32) * 32
    } else if n <= 512 {
        n.div_ceil(64) * 64
    } else if n <= 1024 {
        n.div_ceil(128) * 128
    } else if n <= 4096 {
        n.div_ceil(256) * 256
    } else if n <= 16384 {
        n.div_ceil(1024) * 1024
    } else {
        n.div_ceil(4096) * 4096
    }
}

/// Attempts adaptive LZF compression of `s`. Returns a leaked `[clen: u32 LE][payload]`
/// buffer only when it saves >=20% AND drops to a strictly smaller jemalloc size class.
fn try_compress_heap(s: &[u8]) -> Option<Box<[u8]>> {
    if !string_compression_enabled() {
        return None;
    }
    try_compress_heap_inner(s)
}

fn try_compress_heap_inner(s: &[u8]) -> Option<Box<[u8]>> {
    let n = s.len();
    if !(COMPRESS_MIN..=COMPRESS_MAX).contains(&n) {
        return None;
    }
    let max_clen = ((n * 4) / 5).saturating_sub(4);
    let compressed = crate::redis_rdb::lzf_compress(s, max_clen)?;
    let total = 4 + compressed.len();
    if alloc_class_any(total) >= alloc_class_any(n) {
        return None;
    }
    let mut buf = Vec::with_capacity(total);
    buf.extend_from_slice(&(compressed.len() as u32).to_le_bytes());
    buf.extend_from_slice(&compressed);
    Some(buf.into_boxed_slice())
}

const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);

// SAFETY: `CompactStr` owns its data like a `Box<[u8]>` / `Box<Bytes>`
// would: the `Heap` pointer is unique (never aliased by another value), so
// moving the value to another thread moves sole ownership with it.
unsafe impl Send for CompactStr {}
// SAFETY: shared access only ever reads through the `Heap` pointer (via
// `heap_slice`), exactly like `&Box<[u8]>`, which is `Sync`.
unsafe impl Sync for CompactStr {}

/// Squeezes the low 7 bits of 8 bytes into 56 bits (SWAR: merge pairs,
/// then quads, then halves).
#[inline(always)]
fn pack7_u64(x: u64) -> u64 {
    let x = (x & 0x007f_007f_007f_007f) | ((x & 0x7f00_7f00_7f00_7f00) >> 1);
    let x = (x & 0x0000_3fff_0000_3fff) | ((x & 0x3fff_0000_3fff_0000) >> 2);
    (x & 0x0000_0000_0fff_ffff) | ((x & 0x0fff_ffff_0000_0000) >> 4)
}

/// Inverse of [`pack7_u64`].
#[inline(always)]
fn unpack7_u64(x: u64) -> u64 {
    let x = (x & 0x0000_0000_0fff_ffff) | ((x << 4) & 0x0fff_ffff_0000_0000);
    let x = (x & 0x0000_3fff_0000_3fff) | ((x << 2) & 0x3fff_0000_3fff_0000);
    (x & 0x007f_007f_007f_007f) | ((x << 1) & 0x7f00_7f00_7f00_7f00)
}

/// Shortest value [`CompactStr::HeapPacked`] / `HeapPacked{4,5,6}` holds.
pub const HEAP_PACK_MIN: usize = 25;
/// Longest value [`CompactStr::HeapPacked`] holds: values from
/// [`SHARE_MIN`] up are shared zero-copy on read, which packing would undo.
pub const HEAP_PACK_MAX: usize = SHARE_MIN - 1;

/// Bytes `n` ASCII bytes take packed 7 bits each.
#[inline(always)]
pub(crate) fn packed_len(n: usize) -> usize {
    (n * 7).div_ceil(8)
}

/// jemalloc's size class for a small allocation of `n` bytes (16-byte steps
/// to 128, 32-byte steps to 256). Packing only pays when it changes this.
#[inline(always)]
fn alloc_class(n: usize) -> usize {
    if n <= 128 {
        n.div_ceil(16) * 16
    } else {
        n.div_ceil(32) * 32
    }
}

/// Picks the tightest heap bit-packing (`4/5/6/7`-bit) for a `25..=255` B
/// string when it lands in a strictly smaller jemalloc size class than `s.len()`.
#[inline]
fn try_pack_heap_small(s: &[u8]) -> Option<CompactStr> {
    let n = s.len();
    let raw_cls = alloc_class(n);
    let cls4 = alloc_class(packed4_len(n));
    let cls5 = alloc_class(packed5_len(n));
    let cls6 = alloc_class(packed6_len(n));
    let cls7 = alloc_class(packed_len(n));

    if cls4 < raw_cls
        && let Some(b) = try_pack4_heap(s)
    {
        return Some(CompactStr::HeapPacked4 {
            len: n as u32,
            ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
        });
    }
    if cls5 < raw_cls && cls5 < cls6 {
        if let Some(b) = try_pack5_heap(s, &ENCODE_5A) {
            return Some(CompactStr::HeapPacked5A {
                len: n as u32,
                ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
            });
        }
        if let Some(b) = try_pack5_heap(s, &ENCODE_5B) {
            return Some(CompactStr::HeapPacked5B {
                len: n as u32,
                ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
            });
        }
    }
    if cls6 < raw_cls {
        if let Some(b) = try_pack6_heap(s, &ENCODE_6A) {
            return Some(CompactStr::HeapPacked6A {
                len: n as u32,
                ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
            });
        }
        if let Some(b) = try_pack6_heap(s, &ENCODE_6B) {
            return Some(CompactStr::HeapPacked6B {
                len: n as u32,
                ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
            });
        }
    }
    if cls5 < raw_cls && cls5 >= cls6 {
        if let Some(b) = try_pack5_heap(s, &ENCODE_5A) {
            return Some(CompactStr::HeapPacked5A {
                len: n as u32,
                ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
            });
        }
        if let Some(b) = try_pack5_heap(s, &ENCODE_5B) {
            return Some(CompactStr::HeapPacked5B {
                len: n as u32,
                ptr: NonNull::from(Box::leak(b)).cast::<u8>(),
            });
        }
    }
    if cls7 < raw_cls && s.is_ascii() {
        return Some(CompactStr::HeapPacked {
            len: n as u32,
            ptr: NonNull::from(Box::leak(pack7_heap(s))).cast::<u8>(),
        });
    }
    None
}

/// Low 7 bits of each byte: the lanes [`pack7_heap`] keeps.
const LANES7: u64 = 0x7f7f_7f7f_7f7f_7f7f;

/// Packs ASCII `s`, 8 bytes into 7 at a time, into `packed_len(s.len())` bytes.
/// Packs ASCII `s` (7 bits per byte) into `dst[..plen]`.
///
/// # Safety
/// `dst` must point to at least `plen == packed_len(s.len())` writable bytes.
#[inline]
unsafe fn pack7_heap_into_ptr(s: &[u8], dst: *mut u8, plen: usize) {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("bmi2") {
        // SAFETY: BMI2 is available (checked just above) and caller guarantees `dst`.
        return unsafe { pack7_heap_into_ptr_bmi2(s, dst, plen) };
    }
    // SAFETY: caller guarantees `dst` has `plen` writable bytes.
    unsafe { pack7_heap_into_ptr_with(s, dst, plen, pack7_u64) }
}

/// [`pack7_heap_into_ptr`] with `pext` packing each 8-byte group in one instruction.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2")]
unsafe fn pack7_heap_into_ptr_bmi2(s: &[u8], dst: *mut u8, plen: usize) {
    // SAFETY: caller guarantees `dst` has `plen` writable bytes.
    unsafe { pack7_heap_into_ptr_with(s, dst, plen, |w| std::arch::x86_64::_pext_u64(w, LANES7)) }
}

#[inline(always)]
unsafe fn pack7_heap_into_ptr_with(s: &[u8], dst: *mut u8, plen: usize, pack: impl Fn(u64) -> u64) {
    let (groups, tail) = s.as_chunks::<8>();
    let mut at = 0;
    // SAFETY: `dst` has room for `plen` bytes. Each group's 7 packed bytes
    // land at `at..at + 7` with `at + 7 <= plen`; an 8-byte store is used
    // only while `at + 8 <= plen` (its 8th byte is overwritten by the next
    // group or is the first tail byte, rewritten below). The tail fills
    // `at..plen`.
    unsafe {
        for g in groups {
            let p = pack(u64::from_le_bytes(*g)).to_le();
            if at + 8 <= plen {
                dst.add(at).cast::<u64>().write_unaligned(p);
            } else {
                std::ptr::copy_nonoverlapping(p.to_ne_bytes().as_ptr(), dst.add(at), 7);
            }
            at += 7;
        }
        if !tail.is_empty() {
            let mut w = [0u8; 8];
            w[..tail.len()].copy_from_slice(tail);
            let p = pack(u64::from_le_bytes(w)).to_le_bytes();
            std::ptr::copy_nonoverlapping(p.as_ptr(), dst.add(at), plen - at);
        }
    }
}

fn pack7_heap(s: &[u8]) -> Box<[u8]> {
    let plen = packed_len(s.len());
    // Written once, not zeroed first (a memset per SET of a packed value).
    let mut out: Vec<u8> = Vec::with_capacity(plen);
    // SAFETY: `out` has capacity `plen`; `pack7_heap_into_ptr` initializes all `plen` bytes.
    unsafe {
        pack7_heap_into_ptr(s, out.as_mut_ptr(), plen);
        out.set_len(plen);
    }
    out.into_boxed_slice()
}

#[cfg(test)]
fn pack7_heap_with(s: &[u8], pack: impl Fn(u64) -> u64) -> Box<[u8]> {
    let plen = packed_len(s.len());
    let mut out: Vec<u8> = Vec::with_capacity(plen);
    // SAFETY: `out` has capacity `plen`; `pack7_heap_into_ptr_with` initializes all `plen` bytes.
    unsafe {
        pack7_heap_into_ptr_with(s, out.as_mut_ptr(), plen, pack);
        out.set_len(plen);
    }
    out.into_boxed_slice()
}

/// Appends the `len` bytes packed by [`pack7_heap`] to `out`.
fn unpack7_heap_into(packed: &[u8], len: usize, out: &mut Vec<u8>) {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("bmi2") {
        // SAFETY: BMI2 is available (checked just above).
        return unsafe { unpack7_heap_bmi2(packed, len, out) };
    }
    unpack7_heap_with(packed, len, out, unpack7_u64)
}

/// [`unpack7_heap_into`] with `pdep` spreading each group in one instruction.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2")]
fn unpack7_heap_bmi2(packed: &[u8], len: usize, out: &mut Vec<u8>) {
    unpack7_heap_with(packed, len, out, |w| {
        std::arch::x86_64::_pdep_u64(w, LANES7)
    })
}

#[inline(always)]
fn unpack7_heap_with(packed: &[u8], len: usize, out: &mut Vec<u8>, unpack: impl Fn(u64) -> u64) {
    out.reserve(len);
    let full = len / 8;
    for i in 0..full {
        let at = i * 7;
        let w = if at + 8 <= packed.len() {
            u64::from_le_bytes(packed[at..at + 8].try_into().expect("8 bytes"))
                & 0x00ff_ffff_ffff_ffff
        } else {
            let mut b = [0u8; 8];
            b[..7].copy_from_slice(&packed[at..at + 7]);
            u64::from_le_bytes(b)
        };
        out.extend_from_slice(&unpack(w).to_le_bytes());
    }
    let rest = len - full * 8;
    if rest > 0 {
        let at = full * 7;
        let mut b = [0u8; 8];
        b[..packed.len() - at].copy_from_slice(&packed[at..]);
        out.extend_from_slice(&unpack(u64::from_le_bytes(b)).to_le_bytes()[..rest]);
    }
}

/// Packs 15 or 16 ASCII bytes, 7 bits each, into 14 bytes (a 15-byte value
/// packs a trailing zero, which `len` cuts off again on unpack).
#[inline]
fn pack7(s: &[u8]) -> [u8; STR_INLINE_SHORT_CAP] {
    let mut buf = [0u8; STR_PACKED_SHORT_CAP];
    buf[..s.len()].copy_from_slice(s);
    let (lo, hi) = buf.split_at(8);
    let lo = pack7_u64(u64::from_le_bytes(lo.try_into().unwrap_or_default()));
    let hi = pack7_u64(u64::from_le_bytes(hi.try_into().unwrap_or_default()));
    let mut out = [0u8; STR_INLINE_SHORT_CAP];
    out[..7].copy_from_slice(&lo.to_le_bytes()[..7]);
    out[7..].copy_from_slice(&hi.to_le_bytes()[..7]);
    out
}

#[inline]
fn unpack7(data: &[u8; STR_INLINE_SHORT_CAP]) -> [u8; STR_MAX_PACKED_CAP] {
    let mut lo = [0u8; 8];
    let mut hi = [0u8; 8];
    lo[..7].copy_from_slice(&data[..7]);
    hi[..7].copy_from_slice(&data[7..]);
    let mut out = [0u8; STR_MAX_PACKED_CAP];
    out[..8].copy_from_slice(&unpack7_u64(u64::from_le_bytes(lo)).to_le_bytes());
    out[8..16].copy_from_slice(&unpack7_u64(u64::from_le_bytes(hi)).to_le_bytes());
    out
}

#[inline]
fn pack7_17(s: &[u8]) -> [u8; STR_INLINE_CAP] {
    let mut out = [0u8; STR_INLINE_CAP];
    out[..14].copy_from_slice(&pack7(&s[..16]));
    out[14] = s[16];
    out
}

#[inline]
fn unpack7_17(data: &[u8; STR_INLINE_CAP]) -> [u8; STR_MAX_PACKED_CAP] {
    let head: &[u8; STR_INLINE_SHORT_CAP] = data[..14].try_into().unwrap();
    let mut out = unpack7(head);
    out[16] = data[14];
    out
}

/// Borrowed bytes of a [`CompactStr`]: a slice of its storage, or a packed
/// value unpacked onto the stack. Derefs to `[u8]`.
pub struct StrView<'a>(ViewRepr<'a>);

enum ViewRepr<'a> {
    Slice(&'a [u8]),
    /// A [`CompactStr::HeapPacked`] value, unpacked.
    Owned(Vec<u8>),
    Unpacked {
        len: u8,
        buf: [u8; STR_MAX_PACKED_CAP],
    },
}

impl Deref for StrView<'_> {
    type Target = [u8];
    #[inline(always)]
    fn deref(&self) -> &[u8] {
        match &self.0 {
            ViewRepr::Slice(s) => s,
            ViewRepr::Owned(v) => v,
            ViewRepr::Unpacked { len, buf } => &buf[..*len as usize],
        }
    }
}

impl AsRef<[u8]> for StrView<'_> {
    #[inline(always)]
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl CompactStr {
    #[inline]
    pub fn new(s: &[u8]) -> Self {
        let n = s.len();
        if n <= STR_INLINE_SHORT_CAP {
            let mut data = [0u8; STR_INLINE_SHORT_CAP];
            data[..n].copy_from_slice(s);
            CompactStr::Inline { len: n as u8, data }
        } else if n == STR_INLINE_CAP {
            let mut data = [0u8; STR_INLINE_CAP];
            data.copy_from_slice(s);
            CompactStr::Inline15(data)
        } else if n == STR_PACKED_SHORT_CAP && s.is_ascii() {
            CompactStr::Packed {
                len: n as u8,
                data: pack7(s),
            }
        } else if n == STR_PACKED_CAP && s.is_ascii() {
            CompactStr::Packed17(pack7_17(s))
        } else if (18..=20).contains(&n) {
            if let Some(d) = try_pack_bits::<6>(s, &ENCODE_6A) {
                match n {
                    18 => CompactStr::Packed6A18(d),
                    19 => CompactStr::Packed6A19(d),
                    _ => CompactStr::Packed6A20(d),
                }
            } else if let Some(d) = try_pack_bits::<6>(s, &ENCODE_6B) {
                match n {
                    18 => CompactStr::Packed6B18(d),
                    19 => CompactStr::Packed6B19(d),
                    _ => CompactStr::Packed6B20(d),
                }
            } else {
                CompactStr::from_box(Box::from(s))
            }
        } else if (21..=24).contains(&n) {
            if let Some(d) = try_pack_bits::<5>(s, &ENCODE_5A) {
                match n {
                    21 => CompactStr::Packed5A21(d),
                    22 => CompactStr::Packed5A22(d),
                    23 => CompactStr::Packed5A23(d),
                    _ => CompactStr::Packed5A24(d),
                }
            } else if let Some(d) = try_pack_bits::<5>(s, &ENCODE_5B) {
                match n {
                    21 => CompactStr::Packed5B21(d),
                    22 => CompactStr::Packed5B22(d),
                    23 => CompactStr::Packed5B23(d),
                    _ => CompactStr::Packed5B24(d),
                }
            } else {
                CompactStr::from_box(Box::from(s))
            }
        } else if (25..=30).contains(&n) {
            if let Some(d) = try_pack4_inline(s) {
                match n {
                    25 => CompactStr::Packed4_25(d),
                    26 => CompactStr::Packed4_26(d),
                    27 => CompactStr::Packed4_27(d),
                    28 => CompactStr::Packed4_28(d),
                    29 => CompactStr::Packed4_29(d),
                    _ => CompactStr::Packed4_30(d),
                }
            } else if let Some(packed) = try_pack_heap_small(s) {
                packed
            } else {
                CompactStr::from_box(Box::from(s))
            }
        } else if (HEAP_PACK_MIN..=HEAP_PACK_MAX).contains(&n) {
            if let Some(packed) = try_pack_heap_small(s) {
                packed
            } else {
                CompactStr::from_box(Box::from(s))
            }
        } else if let Some(cbuf) = try_compress_heap(s) {
            let ptr = NonNull::from(Box::leak(cbuf)).cast::<u8>();
            CompactStr::HeapCompressed { len: n as u32, ptr }
        } else {
            CompactStr::from_box(Box::from(s))
        }
    }

    /// Raw `[clen: u32 LE][lzf_bytes...]` slice of a `HeapCompressed` value.
    #[inline(always)]
    fn compressed_raw_slice(&self) -> &[u8] {
        match self {
            // SAFETY: a `HeapCompressed` value owns `4 + clen` initialized bytes
            // at `ptr` (leaked from `try_compress_heap`) until `Drop`.
            CompactStr::HeapCompressed { ptr, .. } => unsafe {
                let hdr = std::slice::from_raw_parts(ptr.as_ptr(), 4);
                let clen = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                std::slice::from_raw_parts(ptr.as_ptr(), 4 + clen)
            },
            _ => &[],
        }
    }

    /// True for a [`CompactStr::HeapCompressed`] value.
    #[inline(always)]
    pub fn is_heap_compressed(&self) -> bool {
        matches!(self, CompactStr::HeapCompressed { .. })
    }

    /// The packed bytes of a `HeapPacked*` value (empty otherwise).
    #[inline(always)]
    fn packed_slice(&self) -> &[u8] {
        match self {
            // SAFETY: `HeapPacked` owns `packed_len(len)` initialized bytes at `ptr` until `Drop`.
            CompactStr::HeapPacked { len, ptr } => unsafe {
                std::slice::from_raw_parts(ptr.as_ptr(), packed_len(*len as usize))
            },
            // SAFETY: `HeapPacked6A/B` owns `packed6_len(len)` initialized bytes at `ptr` until `Drop`.
            CompactStr::HeapPacked6A { len, ptr } | CompactStr::HeapPacked6B { len, ptr } => unsafe {
                std::slice::from_raw_parts(ptr.as_ptr(), packed6_len(*len as usize))
            },
            // SAFETY: `HeapPacked5A/B` owns `packed5_len(len)` initialized bytes at `ptr` until `Drop`.
            CompactStr::HeapPacked5A { len, ptr } | CompactStr::HeapPacked5B { len, ptr } => unsafe {
                std::slice::from_raw_parts(ptr.as_ptr(), packed5_len(*len as usize))
            },
            // SAFETY: `HeapPacked4` owns `packed4_len(len)` initialized bytes at `ptr` until `Drop`.
            CompactStr::HeapPacked4 { len, ptr } => unsafe {
                std::slice::from_raw_parts(ptr.as_ptr(), packed4_len(*len as usize))
            },
            _ => &[],
        }
    }

    /// Appends the value's bytes to `out` (unpacking packed values directly
    /// there, without an intermediate buffer).
    #[inline]
    pub fn extend_into(&self, out: &mut Vec<u8>) {
        match self {
            CompactStr::HeapPacked { len, .. } => {
                unpack7_heap_into(self.packed_slice(), *len as usize, out)
            }
            CompactStr::HeapPacked6A { len, .. } => {
                unpack6_heap_into(self.packed_slice(), *len as usize, ALPHABET_6A, out)
            }
            CompactStr::HeapPacked6B { len, .. } => {
                unpack6_heap_into(self.packed_slice(), *len as usize, ALPHABET_6B, out)
            }
            CompactStr::HeapPacked5A { len, .. } => {
                unpack5_heap_into(self.packed_slice(), *len as usize, ALPHABET_5A, out)
            }
            CompactStr::HeapPacked5B { len, .. } => {
                unpack5_heap_into(self.packed_slice(), *len as usize, ALPHABET_5B, out)
            }
            CompactStr::HeapPacked4 { len, .. } => {
                unpack4_heap_into(self.packed_slice(), *len as usize, out)
            }
            CompactStr::HeapCompressed { len, .. } => {
                let raw = self.compressed_raw_slice();
                if let Ok(plain) =
                    crate::redis_rdb::lzf_decompress_trusted(&raw[4..], *len as usize)
                {
                    out.extend_from_slice(&plain);
                }
            }
            _ => out.extend_from_slice(&self.view()),
        }
    }

    /// Appends the value as a RESP bulk string (`$len\r\n...\r\n`),
    /// unpacking a packed heap value straight into `out`.
    #[inline]
    pub fn write_resp_bulk(&self, out: &mut Vec<u8>) {
        match self {
            CompactStr::HeapPacked { len, .. }
            | CompactStr::HeapPacked6A { len, .. }
            | CompactStr::HeapPacked6B { len, .. }
            | CompactStr::HeapPacked5A { len, .. }
            | CompactStr::HeapPacked5B { len, .. }
            | CompactStr::HeapPacked4 { len, .. } => {
                let n = *len as usize;
                // 25..=255: two or three digits.
                out.reserve(n + 16);
                out.push(b'$');
                if n >= 100 {
                    out.push(b'0' + (n / 100) as u8);
                }
                out.extend_from_slice(&[b'0' + (n / 10 % 10) as u8, b'0' + (n % 10) as u8]);
                out.extend_from_slice(b"\r\n");
                self.extend_into(out);
                out.extend_from_slice(b"\r\n");
            }
            _ => crate::connection::write_resp_bulk(out, &self.view()),
        }
    }

    /// True for any `HeapPacked*` value.
    #[inline(always)]
    pub fn is_heap_packed(&self) -> bool {
        matches!(
            self,
            CompactStr::HeapPacked { .. }
                | CompactStr::HeapPacked6A { .. }
                | CompactStr::HeapPacked6B { .. }
                | CompactStr::HeapPacked5A { .. }
                | CompactStr::HeapPacked5B { .. }
                | CompactStr::HeapPacked4 { .. }
        )
    }

    /// Takes ownership of `b` without copying (as `Heap`; `Shared` past
    /// `u32::MAX` bytes, which the protocol's bulk limit never reaches).
    #[inline]
    fn from_box(b: Box<[u8]>) -> Self {
        let Ok(len) = u32::try_from(b.len()) else {
            return CompactStr::Shared(Box::new(Bytes::from(b)));
        };
        let ptr = NonNull::from(Box::leak(b)).cast::<u8>();
        CompactStr::Heap { len, ptr }
    }

    /// The bytes of a `Heap` value (empty for other representations).
    #[inline(always)]
    fn heap_slice(&self) -> &[u8] {
        match self {
            // SAFETY: a `Heap` value owns `len` initialized bytes at `ptr`
            // (leaked from a `Box<[u8]>` in `from_box`) until it is dropped
            // or `take_box` reclaims them, and both need `&mut self`. The
            // slice borrows `self`, so it cannot outlive the allocation, and
            // nothing writes through `ptr` while it exists.
            CompactStr::Heap { len, ptr } => unsafe {
                std::slice::from_raw_parts(ptr.as_ptr(), *len as usize)
            },
            _ => &[],
        }
    }

    /// Reclaims the `Box<[u8]>` of a `Heap` value, leaving `self` empty.
    /// `None` (and `self` untouched) for other representations.
    #[inline]
    fn take_box(&mut self) -> Option<Box<[u8]>> {
        if !matches!(self, CompactStr::Heap { .. }) {
            return None;
        }
        let taken = std::mem::ManuallyDrop::new(std::mem::take(self));
        match &*taken {
            CompactStr::Heap { len, ptr } => {
                let raw = std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), *len as usize);
                // SAFETY: `raw` is exactly the pointer and length leaked
                // from a `Box<[u8]>` in `from_box`. `taken` is never dropped
                // (`ManuallyDrop`) and `self` no longer holds the pointer,
                // so the box is rebuilt exactly once.
                Some(unsafe { Box::from_raw(raw) })
            }
            _ => None,
        }
    }

    /// The value's bytes, unpacking a packed value onto the stack.
    #[inline(always)]
    pub fn view(&self) -> StrView<'_> {
        StrView(match self {
            CompactStr::Inline { len, data } => ViewRepr::Slice(&data[..*len as usize]),
            CompactStr::Inline15(data) => ViewRepr::Slice(data),
            CompactStr::Packed { len, data } => ViewRepr::Unpacked {
                len: *len,
                buf: unpack7(data),
            },
            CompactStr::Packed17(data) => ViewRepr::Unpacked {
                len: 17,
                buf: unpack7_17(data),
            },
            CompactStr::Packed6A18(d) => ViewRepr::Unpacked {
                len: 18,
                buf: unpack_bits::<6>(d, 18, ALPHABET_6A),
            },
            CompactStr::Packed6A19(d) => ViewRepr::Unpacked {
                len: 19,
                buf: unpack_bits::<6>(d, 19, ALPHABET_6A),
            },
            CompactStr::Packed6A20(d) => ViewRepr::Unpacked {
                len: 20,
                buf: unpack_bits::<6>(d, 20, ALPHABET_6A),
            },
            CompactStr::Packed6B18(d) => ViewRepr::Unpacked {
                len: 18,
                buf: unpack_bits::<6>(d, 18, ALPHABET_6B),
            },
            CompactStr::Packed6B19(d) => ViewRepr::Unpacked {
                len: 19,
                buf: unpack_bits::<6>(d, 19, ALPHABET_6B),
            },
            CompactStr::Packed6B20(d) => ViewRepr::Unpacked {
                len: 20,
                buf: unpack_bits::<6>(d, 20, ALPHABET_6B),
            },
            CompactStr::Packed5A21(d) => ViewRepr::Unpacked {
                len: 21,
                buf: unpack_bits::<5>(d, 21, ALPHABET_5A),
            },
            CompactStr::Packed5A22(d) => ViewRepr::Unpacked {
                len: 22,
                buf: unpack_bits::<5>(d, 22, ALPHABET_5A),
            },
            CompactStr::Packed5A23(d) => ViewRepr::Unpacked {
                len: 23,
                buf: unpack_bits::<5>(d, 23, ALPHABET_5A),
            },
            CompactStr::Packed5A24(d) => ViewRepr::Unpacked {
                len: 24,
                buf: unpack_bits::<5>(d, 24, ALPHABET_5A),
            },
            CompactStr::Packed5B21(d) => ViewRepr::Unpacked {
                len: 21,
                buf: unpack_bits::<5>(d, 21, ALPHABET_5B),
            },
            CompactStr::Packed5B22(d) => ViewRepr::Unpacked {
                len: 22,
                buf: unpack_bits::<5>(d, 22, ALPHABET_5B),
            },
            CompactStr::Packed5B23(d) => ViewRepr::Unpacked {
                len: 23,
                buf: unpack_bits::<5>(d, 23, ALPHABET_5B),
            },
            CompactStr::Packed5B24(d) => ViewRepr::Unpacked {
                len: 24,
                buf: unpack_bits::<5>(d, 24, ALPHABET_5B),
            },
            CompactStr::Packed4_25(d) => ViewRepr::Unpacked {
                len: 25,
                buf: unpack4_inline(d, 25),
            },
            CompactStr::Packed4_26(d) => ViewRepr::Unpacked {
                len: 26,
                buf: unpack4_inline(d, 26),
            },
            CompactStr::Packed4_27(d) => ViewRepr::Unpacked {
                len: 27,
                buf: unpack4_inline(d, 27),
            },
            CompactStr::Packed4_28(d) => ViewRepr::Unpacked {
                len: 28,
                buf: unpack4_inline(d, 28),
            },
            CompactStr::Packed4_29(d) => ViewRepr::Unpacked {
                len: 29,
                buf: unpack4_inline(d, 29),
            },
            CompactStr::Packed4_30(d) => ViewRepr::Unpacked {
                len: 30,
                buf: unpack4_inline(d, 30),
            },
            CompactStr::Heap { .. } => ViewRepr::Slice(self.heap_slice()),
            CompactStr::HeapPacked { .. }
            | CompactStr::HeapPacked6A { .. }
            | CompactStr::HeapPacked6B { .. }
            | CompactStr::HeapPacked5A { .. }
            | CompactStr::HeapPacked5B { .. }
            | CompactStr::HeapPacked4 { .. } => {
                let mut v = Vec::new();
                self.extend_into(&mut v);
                ViewRepr::Owned(v)
            }
            CompactStr::HeapCompressed { len, .. } => {
                let raw = self.compressed_raw_slice();
                let v = crate::redis_rdb::lzf_decompress_trusted(&raw[4..], *len as usize)
                    .unwrap_or_default();
                ViewRepr::Owned(v)
            }
            CompactStr::Shared(b) => ViewRepr::Slice(b),
        })
    }

    /// The value's bytes if they are stored contiguously (`None` for a
    /// packed value).
    #[inline(always)]
    pub fn as_contiguous(&self) -> Option<&[u8]> {
        match self {
            CompactStr::Inline { len, data } => Some(&data[..*len as usize]),
            CompactStr::Inline15(data) => Some(data),
            CompactStr::Heap { .. } => Some(self.heap_slice()),
            CompactStr::Shared(b) => Some(b),
            _ => None,
        }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        match self {
            CompactStr::Inline { len, .. } | CompactStr::Packed { len, .. } => *len as usize,
            CompactStr::Inline15(_) => 15,
            CompactStr::Packed17(_) => 17,
            CompactStr::Packed6A18(_) | CompactStr::Packed6B18(_) => 18,
            CompactStr::Packed6A19(_) | CompactStr::Packed6B19(_) => 19,
            CompactStr::Packed6A20(_) | CompactStr::Packed6B20(_) => 20,
            CompactStr::Packed5A21(_) | CompactStr::Packed5B21(_) => 21,
            CompactStr::Packed5A22(_) | CompactStr::Packed5B22(_) => 22,
            CompactStr::Packed5A23(_) | CompactStr::Packed5B23(_) => 23,
            CompactStr::Packed5A24(_) | CompactStr::Packed5B24(_) => 24,
            CompactStr::Packed4_25(_) => 25,
            CompactStr::Packed4_26(_) => 26,
            CompactStr::Packed4_27(_) => 27,
            CompactStr::Packed4_28(_) => 28,
            CompactStr::Packed4_29(_) => 29,
            CompactStr::Packed4_30(_) => 30,
            CompactStr::Heap { len, .. }
            | CompactStr::HeapPacked { len, .. }
            | CompactStr::HeapPacked6A { len, .. }
            | CompactStr::HeapPacked6B { len, .. }
            | CompactStr::HeapPacked5A { len, .. }
            | CompactStr::HeapPacked5B { len, .. }
            | CompactStr::HeapPacked4 { len, .. }
            | CompactStr::HeapCompressed { len, .. } => *len as usize,
            CompactStr::Shared(b) => b.len(),
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline(always)]
    pub fn is_inline(&self) -> bool {
        !matches!(
            self,
            CompactStr::Heap { .. }
                | CompactStr::HeapPacked { .. }
                | CompactStr::HeapPacked6A { .. }
                | CompactStr::HeapPacked6B { .. }
                | CompactStr::HeapPacked5A { .. }
                | CompactStr::HeapPacked5B { .. }
                | CompactStr::HeapPacked4 { .. }
                | CompactStr::HeapCompressed { .. }
                | CompactStr::Shared(_)
        )
    }

    #[inline(always)]
    pub fn is_heap(&self) -> bool {
        matches!(self, CompactStr::Heap { .. })
    }

    /// Bytes held on the heap beyond the 16-byte value itself.
    #[inline(always)]
    pub fn heap_bytes(&self) -> usize {
        match self {
            CompactStr::Heap { len, .. } => *len as usize,
            CompactStr::HeapPacked { len, .. } => packed_len(*len as usize),
            CompactStr::HeapPacked6A { len, .. } | CompactStr::HeapPacked6B { len, .. } => {
                packed6_len(*len as usize)
            }
            CompactStr::HeapPacked5A { len, .. } | CompactStr::HeapPacked5B { len, .. } => {
                packed5_len(*len as usize)
            }
            CompactStr::HeapPacked4 { len, .. } => packed4_len(*len as usize),
            CompactStr::HeapCompressed { .. } => self.compressed_raw_slice().len(),
            CompactStr::Shared(b) => b.len() + std::mem::size_of::<Bytes>(),
            _ => 0,
        }
    }

    /// Whether [`Self::make_shared`] would convert this value.
    #[inline(always)]
    pub fn needs_share(&self) -> bool {
        matches!(self, CompactStr::Heap { len, .. } if *len as usize >= SHARE_MIN)
    }

    /// Convert a large `Heap` value to `Shared` in place, reusing its buffer.
    #[inline]
    pub fn make_shared(&mut self) {
        if self.needs_share()
            && let Some(b) = self.take_box()
        {
            *self = CompactStr::Shared(Box::new(Bytes::from(b)));
        }
    }

    /// An owned `Bytes`: a refcount clone for shared values, else a copy.
    #[inline]
    pub fn to_bytes(&self) -> Bytes {
        match self {
            CompactStr::Shared(b) => Bytes::clone(b),
            CompactStr::HeapPacked { .. }
            | CompactStr::HeapPacked6A { .. }
            | CompactStr::HeapPacked6B { .. }
            | CompactStr::HeapPacked5A { .. }
            | CompactStr::HeapPacked5B { .. }
            | CompactStr::HeapPacked4 { .. }
            | CompactStr::HeapCompressed { .. } => {
                let mut v = Vec::new();
                self.extend_into(&mut v);
                Bytes::from(v)
            }
            other => {
                let s = other.view();
                if s.is_empty() {
                    Bytes::new()
                } else {
                    Bytes::copy_from_slice(&s)
                }
            }
        }
    }

    /// Copies the bytes into a new `Vec`.
    #[inline]
    pub fn to_vec(&self) -> Vec<u8> {
        let mut v = Vec::new();
        self.extend_into(&mut v);
        v
    }
}

impl Drop for CompactStr {
    #[inline]
    fn drop(&mut self) {
        match *self {
            CompactStr::HeapCompressed { ptr, .. } => {
                let total = self.compressed_raw_slice().len();
                let raw = std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), total);
                // SAFETY: `raw` is exactly the pointer and length leaked from the
                // `Box<[u8]>` built by `try_compress_heap`; freed once in `Drop`.
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            CompactStr::HeapPacked { len, ptr } => {
                let raw =
                    std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), packed_len(len as usize));
                // SAFETY: `raw` is the exact pointer/len leaked from `pack7_heap`; freed once in `Drop`.
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            CompactStr::HeapPacked6A { len, ptr } | CompactStr::HeapPacked6B { len, ptr } => {
                let raw =
                    std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), packed6_len(len as usize));
                // SAFETY: `raw` is the exact pointer/len leaked from `try_pack6_heap`; freed once in `Drop`.
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            CompactStr::HeapPacked5A { len, ptr } | CompactStr::HeapPacked5B { len, ptr } => {
                let raw =
                    std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), packed5_len(len as usize));
                // SAFETY: `raw` is the exact pointer/len leaked from `try_pack5_heap`; freed once in `Drop`.
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            CompactStr::HeapPacked4 { len, ptr } => {
                let raw =
                    std::ptr::slice_from_raw_parts_mut(ptr.as_ptr(), packed4_len(len as usize));
                // SAFETY: `raw` is the exact pointer/len leaked from `try_pack4_heap`; freed once in `Drop`.
                drop(unsafe { Box::from_raw(raw) });
                return;
            }
            _ => {}
        }
        drop(self.take_box());
    }
}

impl Clone for CompactStr {
    #[inline]
    fn clone(&self) -> Self {
        match self {
            CompactStr::Inline { len, data } => CompactStr::Inline {
                len: *len,
                data: *data,
            },
            CompactStr::Inline15(d) => CompactStr::Inline15(*d),
            CompactStr::Packed { len, data } => CompactStr::Packed {
                len: *len,
                data: *data,
            },
            CompactStr::Packed17(d) => CompactStr::Packed17(*d),
            CompactStr::Packed6A18(d) => CompactStr::Packed6A18(*d),
            CompactStr::Packed6A19(d) => CompactStr::Packed6A19(*d),
            CompactStr::Packed6A20(d) => CompactStr::Packed6A20(*d),
            CompactStr::Packed6B18(d) => CompactStr::Packed6B18(*d),
            CompactStr::Packed6B19(d) => CompactStr::Packed6B19(*d),
            CompactStr::Packed6B20(d) => CompactStr::Packed6B20(*d),
            CompactStr::Packed5A21(d) => CompactStr::Packed5A21(*d),
            CompactStr::Packed5A22(d) => CompactStr::Packed5A22(*d),
            CompactStr::Packed5A23(d) => CompactStr::Packed5A23(*d),
            CompactStr::Packed5A24(d) => CompactStr::Packed5A24(*d),
            CompactStr::Packed5B21(d) => CompactStr::Packed5B21(*d),
            CompactStr::Packed5B22(d) => CompactStr::Packed5B22(*d),
            CompactStr::Packed5B23(d) => CompactStr::Packed5B23(*d),
            CompactStr::Packed5B24(d) => CompactStr::Packed5B24(*d),
            CompactStr::Packed4_25(d) => CompactStr::Packed4_25(*d),
            CompactStr::Packed4_26(d) => CompactStr::Packed4_26(*d),
            CompactStr::Packed4_27(d) => CompactStr::Packed4_27(*d),
            CompactStr::Packed4_28(d) => CompactStr::Packed4_28(*d),
            CompactStr::Packed4_29(d) => CompactStr::Packed4_29(*d),
            CompactStr::Packed4_30(d) => CompactStr::Packed4_30(*d),
            CompactStr::Heap { .. } => CompactStr::from_box(Box::from(self.heap_slice())),
            CompactStr::HeapPacked { len, .. } => CompactStr::HeapPacked {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.packed_slice()))).cast::<u8>(),
            },
            CompactStr::HeapPacked6A { len, .. } => CompactStr::HeapPacked6A {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.packed_slice()))).cast::<u8>(),
            },
            CompactStr::HeapPacked6B { len, .. } => CompactStr::HeapPacked6B {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.packed_slice()))).cast::<u8>(),
            },
            CompactStr::HeapPacked5A { len, .. } => CompactStr::HeapPacked5A {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.packed_slice()))).cast::<u8>(),
            },
            CompactStr::HeapPacked5B { len, .. } => CompactStr::HeapPacked5B {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.packed_slice()))).cast::<u8>(),
            },
            CompactStr::HeapPacked4 { len, .. } => CompactStr::HeapPacked4 {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.packed_slice()))).cast::<u8>(),
            },
            CompactStr::HeapCompressed { len, .. } => CompactStr::HeapCompressed {
                len: *len,
                ptr: NonNull::from(Box::leak(Box::<[u8]>::from(self.compressed_raw_slice())))
                    .cast::<u8>(),
            },
            CompactStr::Shared(b) => CompactStr::Shared(b.clone()),
        }
    }
}

impl Default for CompactStr {
    #[inline]
    fn default() -> Self {
        CompactStr::Inline {
            len: 0,
            data: [0; STR_INLINE_SHORT_CAP],
        }
    }
}

impl From<&[u8]> for CompactStr {
    #[inline]
    fn from(s: &[u8]) -> Self {
        CompactStr::new(s)
    }
}

impl<const N: usize> From<&[u8; N]> for CompactStr {
    #[inline]
    fn from(s: &[u8; N]) -> Self {
        CompactStr::new(s)
    }
}

impl From<&str> for CompactStr {
    #[inline]
    fn from(s: &str) -> Self {
        CompactStr::new(s.as_bytes())
    }
}

impl From<String> for CompactStr {
    #[inline]
    fn from(s: String) -> Self {
        CompactStr::new(s.as_bytes())
    }
}

impl From<Vec<u8>> for CompactStr {
    #[inline]
    fn from(v: Vec<u8>) -> Self {
        CompactStr::new(&v)
    }
}

impl From<&Bytes> for CompactStr {
    #[inline]
    fn from(b: &Bytes) -> Self {
        CompactStr::new(b)
    }
}

/// Values at least this long are kept as `CompactStr::Shared(Box::new(b))`
/// in `From<Bytes>`, skipping a full malloc + memcpy on SET. Small values
/// still copy into an exact-size `CompactStr` so they don't pin a shared
/// read buffer or pay the 32 B `Box<Bytes>` overhead.
pub(crate) const ZERO_COPY_FROM_BYTES_MIN: usize = 32 * 1024;

impl CompactStr {
    /// Like `CompactStr::from(Bytes)`, but borrows `b` so small values
    /// (`< ZERO_COPY_FROM_BYTES_MIN`) copy straight into a `CompactStr` without
    /// cloning or dropping `b` (avoiding cross-core `Bytes` refcount bounces).
    #[inline]
    pub fn from_bytes_ref(b: &Bytes) -> Self {
        if b.len() >= ZERO_COPY_FROM_BYTES_MIN {
            CompactStr::Shared(Box::new(b.clone()))
        } else {
            CompactStr::new(b)
        }
    }

    /// Overwrites an existing uniquely-owned heap allocation in place when `s`
    /// has the exact same byte length (and is ASCII for `HeapPacked`), saving a
    /// `malloc` + `free` pair on repeated `SET` updates of fixed-size values
    /// while leaving `mem_bytes()` unchanged.
    #[inline]
    pub fn try_overwrite_in_place(&mut self, s: &[u8]) -> bool {
        match self {
            CompactStr::Heap { len, ptr } if s.len() == *len as usize => {
                // SAFETY: `Heap` uniquely owns `*len` writable bytes at `ptr`.
                unsafe {
                    std::ptr::copy_nonoverlapping(s.as_ptr(), ptr.as_ptr(), s.len());
                }
                true
            }
            CompactStr::HeapPacked { len, ptr } if s.len() == *len as usize && s.is_ascii() => {
                let plen = packed_len(s.len());
                // SAFETY: `HeapPacked` uniquely owns `plen` writable bytes at `ptr`.
                unsafe {
                    pack7_heap_into_ptr(s, ptr.as_ptr(), plen);
                }
                true
            }
            CompactStr::HeapPacked6A { len, ptr } if s.len() == *len as usize => {
                let mut buf = [0u8; 192];
                let Some(n) = try_pack6_into_buf(s, &ENCODE_6A, &mut buf) else {
                    return false;
                };
                // SAFETY: `HeapPacked6A` uniquely owns `n == packed6_len(len)` writable bytes at `ptr`.
                unsafe {
                    std::ptr::copy_nonoverlapping(buf.as_ptr(), ptr.as_ptr(), n);
                }
                true
            }
            CompactStr::HeapPacked6B { len, ptr } if s.len() == *len as usize => {
                let mut buf = [0u8; 192];
                let Some(n) = try_pack6_into_buf(s, &ENCODE_6B, &mut buf) else {
                    return false;
                };
                // SAFETY: `HeapPacked6B` uniquely owns `n == packed6_len(len)` writable bytes at `ptr`.
                unsafe {
                    std::ptr::copy_nonoverlapping(buf.as_ptr(), ptr.as_ptr(), n);
                }
                true
            }
            CompactStr::HeapPacked5A { len, ptr } if s.len() == *len as usize => {
                let mut buf = [0u8; 160];
                let Some(n) = try_pack5_into_buf(s, &ENCODE_5A, &mut buf) else {
                    return false;
                };
                // SAFETY: `HeapPacked5A` uniquely owns `n == packed5_len(len)` writable bytes at `ptr`.
                unsafe {
                    std::ptr::copy_nonoverlapping(buf.as_ptr(), ptr.as_ptr(), n);
                }
                true
            }
            CompactStr::HeapPacked5B { len, ptr } if s.len() == *len as usize => {
                let mut buf = [0u8; 160];
                let Some(n) = try_pack5_into_buf(s, &ENCODE_5B, &mut buf) else {
                    return false;
                };
                // SAFETY: `HeapPacked5B` uniquely owns `n == packed5_len(len)` writable bytes at `ptr`.
                unsafe {
                    std::ptr::copy_nonoverlapping(buf.as_ptr(), ptr.as_ptr(), n);
                }
                true
            }
            CompactStr::HeapPacked4 { len, ptr } if s.len() == *len as usize => {
                let mut buf = [0u8; 128];
                let Some(n) = try_pack4_into_buf(s, &mut buf) else {
                    return false;
                };
                // SAFETY: `HeapPacked4` uniquely owns `n == packed4_len(len)` writable bytes at `ptr`.
                unsafe {
                    std::ptr::copy_nonoverlapping(buf.as_ptr(), ptr.as_ptr(), n);
                }
                true
            }
            _ => false,
        }
    }
}

impl From<Bytes> for CompactStr {
    #[inline]
    fn from(b: Bytes) -> Self {
        if b.len() >= ZERO_COPY_FROM_BYTES_MIN {
            CompactStr::Shared(Box::new(b))
        } else {
            CompactStr::new(&b)
        }
    }
}

impl From<&CompactStr> for Bytes {
    #[inline]
    fn from(s: &CompactStr) -> Self {
        s.to_bytes()
    }
}

impl From<CompactStr> for Bytes {
    #[inline]
    fn from(mut s: CompactStr) -> Self {
        // Reuse the exact-size allocation; no copy.
        if let Some(b) = s.take_box() {
            return Bytes::from(b);
        }
        match &mut s {
            CompactStr::Shared(b) => std::mem::take(&mut **b),
            other => other.to_bytes(),
        }
    }
}

impl PartialEq for CompactStr {
    #[inline(always)]
    fn eq(&self, other: &Self) -> bool {
        *self.view() == *other.view()
    }
}

impl Eq for CompactStr {}

impl PartialEq<[u8]> for CompactStr {
    #[inline(always)]
    fn eq(&self, other: &[u8]) -> bool {
        *self.view() == *other
    }
}

impl PartialEq<&[u8]> for CompactStr {
    #[inline(always)]
    fn eq(&self, other: &&[u8]) -> bool {
        *self.view() == **other
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for CompactStr {
    #[inline(always)]
    fn eq(&self, other: &&[u8; N]) -> bool {
        *self.view() == other[..]
    }
}

impl PartialEq<Bytes> for CompactStr {
    #[inline(always)]
    fn eq(&self, other: &Bytes) -> bool {
        *self.view() == *other.as_ref()
    }
}

impl PartialEq<CompactStr> for Bytes {
    #[inline(always)]
    fn eq(&self, other: &CompactStr) -> bool {
        *self.as_ref() == *other.view()
    }
}

impl std::hash::Hash for CompactStr {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.view().hash(state)
    }
}

impl fmt::Debug for CompactStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&Bytes::copy_from_slice(&self.view()), f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ASCII values of 25..=255 bytes are stored 7 bits per byte exactly when
    /// that moves them to a smaller allocator size class, and every accessor
    /// returns the original bytes.
    #[test]
    fn heap_packed_strings_round_trip_through_every_accessor() {
        let mut packed = 0;
        for n in [
            0usize, 1, 24, 25, 32, 64, 80, 97, 100, 128, 129, 150, 200, 255, 256, 300,
        ] {
            for variant in 0..3 {
                let s: Vec<u8> = match variant {
                    0 => (0..n).map(|i| b'!' + (i * 7 % 94) as u8).collect(), // printable ASCII
                    1 => (0..n).map(|i| (i % 128) as u8).collect(),           // all 7-bit values
                    _ => (0..n)
                        .map(|i| if i == n / 2 { 0xC3 } else { b'a' })
                        .collect(), // one non-ASCII byte
                };
                let c = CompactStr::new(&s);
                let want_packed = variant < 2
                    && (HEAP_PACK_MIN..=HEAP_PACK_MAX).contains(&n)
                    && alloc_class(packed_len(n)) < alloc_class(n);
                assert_eq!(c.is_heap_packed(), want_packed, "n={n} variant={variant}");
                packed += want_packed as usize;
                assert_eq!(c.len(), n);
                assert_eq!(&*c.view(), &s[..]);
                assert_eq!(c.to_vec(), s);
                assert_eq!(c.to_bytes(), Bytes::from(s.clone()));
                let mut out = b"x".to_vec();
                c.extend_into(&mut out);
                assert_eq!(&out[1..], &s[..]);
                let mut resp = Vec::new();
                c.write_resp_bulk(&mut resp);
                let mut want = Vec::new();
                crate::connection::write_resp_bulk(&mut want, &s);
                assert_eq!(resp, want);
                let d = c.clone();
                assert_eq!(d, c);
                assert_eq!(&*d.view(), &s[..]);
                if want_packed {
                    assert_eq!(c.heap_bytes(), packed_len(n));
                    assert!(c.as_contiguous().is_none() && !c.is_inline() && !c.needs_share());
                }
            }
        }
        assert!(packed >= 8, "some lengths must pack: {packed}");
    }

    /// The BMI2 (`pext`/`pdep`) and portable heap packers produce the same
    /// bytes, so either path reads what the other wrote.
    #[test]
    fn heap_pack_bmi2_and_portable_paths_agree() {
        let mut x = 0x2545_f491_4f6c_dd1du64;
        for n in HEAP_PACK_MIN..=HEAP_PACK_MAX {
            let s: Vec<u8> = (0..n)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (x % 128) as u8
                })
                .collect();
            let portable = pack7_heap_with(&s, pack7_u64);
            assert_eq!(&*pack7_heap(&s), &*portable, "n={n}");
            let mut a = Vec::new();
            unpack7_heap_with(&portable, n, &mut a, unpack7_u64);
            let mut b = Vec::new();
            unpack7_heap_into(&portable, n, &mut b);
            assert_eq!(a, s);
            assert_eq!(b, s);
        }
    }

    #[test]
    fn test_pack7_matches_bitwise_reference() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        for round in 0..20_000 {
            let len = 15 + round % 2;
            let s: Vec<u8> = (0..len)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    (seed & 0x7f) as u8
                })
                .collect();
            let mut v: u128 = 0;
            for (i, &b) in s.iter().enumerate() {
                v |= (b as u128) << (7 * i);
            }
            let packed = pack7(&s);
            assert_eq!(&packed[..], &v.to_le_bytes()[..STR_INLINE_SHORT_CAP]);
            assert_eq!(&unpack7(&packed)[..len], &s[..]);
        }
    }

    /// The heap packer writes every byte of its (not zeroed) output: each
    /// packed value equals a bit-by-bit reference, for every packable
    /// length, with freed 0xff-filled memory around to expose a byte left
    /// unwritten.
    #[test]
    fn test_pack7_heap_writes_every_byte() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        for n in HEAP_PACK_MIN..=HEAP_PACK_MAX {
            drop(vec![0xffu8; packed_len(n)].into_boxed_slice());
            let s: Vec<u8> = (0..n)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    (seed & 0x7f) as u8
                })
                .collect();
            let mut want = vec![0u8; packed_len(n)];
            for (i, &b) in s.iter().enumerate() {
                for bit in 0..7 {
                    if b >> bit & 1 == 1 {
                        let at = 7 * i + bit;
                        want[at / 8] |= 1 << (at % 8);
                    }
                }
            }
            assert_eq!(&pack7_heap(&s)[..], &want[..], "len {n}");
        }
    }

    #[test]
    fn test_compact_str_roundtrip() {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
        let hash = |x: &dyn Fn(&mut DefaultHasher)| {
            let mut h = BuildHasherDefault::<DefaultHasher>::default().build_hasher();
            x(&mut h);
            std::hash::Hasher::finish(&h)
        };
        let lens = [
            0usize, 1, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 255, 256, 257, 4096,
        ];
        // Binary data (bytes >= 0x80), full 7-bit ASCII range, lowercase text, and timestamps/hex.
        let gens: [fn(usize) -> u8; 4] = [
            |i| (i * 13 + 1) as u8,
            |i| if i % 2 == 0 { 0x7f } else { (i % 3) as u8 },
            |i| b'a' + (i % 26) as u8,
            |i| b"0123456789abcdef:-_.TZ"[i % 22],
        ];
        for (g, gen_byte) in gens.iter().enumerate() {
            for n in lens {
                let s: Vec<u8> = (0..n).map(gen_byte).collect();
                let v = CompactStr::new(&s);
                assert_eq!(&*v.view(), &s[..], "gen {g} len {n}");
                assert_eq!(v.len(), n);
                let packable = (n > STR_INLINE_CAP && n <= STR_PACKED_CAP && s.is_ascii())
                    || ((18..=20).contains(&n)
                        && (s.iter().all(|&b| ENCODE_6A[b as usize] != 0xFF)
                            || s.iter().all(|&b| ENCODE_6B[b as usize] != 0xFF)))
                    || ((21..=24).contains(&n)
                        && (s.iter().all(|&b| ENCODE_5A[b as usize] != 0xFF)
                            || s.iter().all(|&b| ENCODE_5B[b as usize] != 0xFF)))
                    || ((25..=30).contains(&n) && s.iter().all(|&b| ENCODE_4[b as usize] != 0xFF));
                assert_eq!(
                    v.is_inline(),
                    n <= STR_INLINE_CAP || packable,
                    "gen {g} len {n}"
                );
                let heap_packed = v.is_heap_packed();
                assert_eq!(
                    v.as_contiguous().is_none(),
                    packable || heap_packed,
                    "gen {g} len {n}"
                );
                if v.is_inline() {
                    assert_eq!(v.heap_bytes(), 0);
                } else if heap_packed {
                    assert!(v.heap_bytes() < n, "packed must be smaller than raw: {n}");
                } else {
                    assert_eq!(v.heap_bytes(), n);
                }
                assert_eq!(v.to_bytes(), Bytes::from(s.clone()));
                assert_eq!(v.to_vec(), s);
                assert_eq!(v, CompactStr::from(Bytes::from(s.clone())));
                assert_eq!(v, &s[..]);
                assert_eq!(v.clone(), v);
                assert_eq!(&*v.clone().view(), &s[..]);
                assert_eq!(Bytes::from(v.clone()), Bytes::from(s.clone()));
                assert_eq!(
                    hash(&|h| std::hash::Hash::hash(&v, h)),
                    hash(&|h| std::hash::Hash::hash(&s[..], h))
                );
            }
        }
        // Large values are shared once promoted, reusing their buffer.
        let mut big = CompactStr::new(&[7u8; 1024]);
        let ptr = big.view().as_ptr();
        assert!(big.needs_share());
        big.make_shared();
        assert!(!big.needs_share());
        assert_eq!(big.view().as_ptr(), ptr);
        assert_eq!(big.to_bytes().as_ptr(), ptr);
        assert_eq!(big.clone().to_bytes().as_ptr(), ptr);
        let b = Bytes::from(big);
        assert_eq!(b.as_ptr(), ptr);
        assert_eq!(&b[..], &[7u8; 1024][..]);
        // Medium unpacked heap values also reuse their allocation when owned
        // (non-ASCII, so not 7-bit packed).
        let mid = CompactStr::new(&[0x83u8; 100]);
        assert!(mid.is_heap());
        let ptr = mid.view().as_ptr();
        assert_eq!(Bytes::from(mid).as_ptr(), ptr);
        // A packed value converts by unpacking into a new buffer.
        let packed = CompactStr::new(&[3u8; 100]);
        assert!(packed.is_heap_packed());
        assert_eq!(&Bytes::from(packed)[..], &[3u8; 100][..]);
        // Large owned Bytes (>= ZERO_COPY_FROM_BYTES_MIN) stay zero-copy Shared.
        let large_bytes = Bytes::from(vec![0xABu8; ZERO_COPY_FROM_BYTES_MIN]);
        let large_ptr = large_bytes.as_ptr();
        let large_cs = CompactStr::from(large_bytes);
        assert_eq!(large_cs.view().as_ptr(), large_ptr);
        assert_eq!(large_cs.to_bytes().as_ptr(), large_ptr);
        // Smaller owned Bytes still copy into an exact-size allocation.
        let small_bytes = Bytes::from(vec![0xCDu8; 1024]);
        let small_ptr = small_bytes.as_ptr();
        let small_cs = CompactStr::from(small_bytes);
        assert_ne!(small_cs.view().as_ptr(), small_ptr);
    }

    #[test]
    fn test_compact_key_roundtrip_boundaries() {
        for n in [0usize, 1, 14, 21, 22, 23, 64, 4096] {
            let s: Vec<u8> = (0..n).map(|i| (i * 31 + 7) as u8).collect();
            let k = CompactKey::new(&s);
            assert_eq!(k.as_slice(), &s[..]);
            assert_eq!(k.len(), n);
            assert_eq!(k.is_inline(), n <= INLINE_CAP);
            assert_eq!(k.heap_bytes(), if n <= INLINE_CAP { 0 } else { n });
            assert_eq!(k.to_bytes(), Bytes::from(s.clone()));
            assert_eq!(Bytes::from(k.clone()), Bytes::from(s.clone()));
            assert_eq!(k, CompactKey::from(Bytes::from(s.clone())));
            assert!(k == s[..]);
        }
    }

    #[test]
    fn compact_key_ttl_round_trips_across_representations() {
        assert_eq!(std::mem::size_of::<CompactKey>(), 24);
        // Raw deadlines on a millisecond boundary round-trip exactly inline.
        let ms_exact = 3_600_000 * NANOS_PER_MS + 1;
        for n in [0usize, 1, 13, 14, 17, 18, 22, 23, 100] {
            let s: Vec<u8> = (0..n).map(|i| b'a' + (i % 26) as u8).collect();
            let mut k = CompactKey::new(&s);
            assert_eq!(k.ttl(), 0);
            k.set_ttl(ms_exact);
            assert_eq!(k.ttl(), ms_exact);
            assert_eq!(k.as_slice(), &s[..]);
            assert_eq!(k.len(), n);
            assert_eq!(k.is_inline(), n <= INLINE_TTL_CAP);
            assert_eq!(k.heap_bytes(), if n <= INLINE_TTL_CAP { 0 } else { n + 8 });
            // Off-boundary deadlines round to the nearest millisecond inline,
            // and stay exact on the heap.
            k.set_ttl(ms_exact + 5);
            let want = if n <= INLINE_TTL_CAP {
                ms_exact
            } else {
                ms_exact + 5
            };
            assert_eq!(k.ttl(), want);
            // Too far out for 40 bits of ms: falls back to the exact heap form.
            k.set_ttl(u64::MAX);
            assert_eq!(k.ttl(), u64::MAX);
            assert!(!k.is_inline());
            assert_eq!(k.as_slice(), &s[..]);
            let c = k.clone();
            assert_eq!(c, k);
            assert_eq!(c.ttl(), u64::MAX);
            k.set_ttl(0);
            assert_eq!(k.ttl(), 0);
            assert_eq!(k.as_slice(), &s[..]);
            assert_eq!(k.is_inline(), n <= INLINE_CAP);
            assert_eq!(
                Bytes::from(CompactKey::with_ttl(&s, 7)),
                Bytes::from(s.clone())
            );
        }
        // Smallest deadline (raw 1) survives packing.
        assert_eq!(CompactKey::with_ttl(b"k", 1).ttl(), 1);
    }

    #[test]
    fn test_compact_key_eq_ord_hash_match_slices() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let samples: [&[u8]; 6] = [
            b"",
            b"a",
            b"key:0000000001",
            b"key:0000000002",
            b"user:1234567:profile_x",
            b"a-much-longer-key-that-lives-on-the-heap",
        ];
        let h = |x: &dyn Fn(&mut DefaultHasher)| {
            let mut s = DefaultHasher::new();
            x(&mut s);
            s.finish()
        };
        for a in samples {
            let ka = CompactKey::new(a);
            assert_eq!(h(&|s| ka.hash(s)), h(&|s| a.hash(s)));
            for b in samples {
                let kb = CompactKey::new(b);
                assert_eq!(ka == kb, a == b);
                assert_eq!(ka.cmp(&kb), a.cmp(b));
            }
        }
        // Inline padding never leaks into equality.
        assert_eq!(CompactKey::default(), CompactKey::new(b""));
    }

    #[test]
    fn test_compact_str_overwrite_in_place() {
        // Heap (64B non-ASCII) same-len overwrite succeeds in place; mismatched len returns false.
        let mut s = CompactStr::new(&[0x81u8; 64]);
        assert!(matches!(s, CompactStr::Heap { .. }));
        assert!(s.try_overwrite_in_place(&[0x82u8; 64]));
        assert_eq!(s.to_bytes().as_ref(), &[0x82u8; 64]);
        assert!(!s.try_overwrite_in_place(&[0x83u8; 63]));

        // HeapPacked4 (64B hex) packs to 32B and overwrites in place.
        let mut h4 = CompactStr::new(&[b'a'; 64]);
        assert!(matches!(h4, CompactStr::HeapPacked4 { .. }));
        assert_eq!(h4.heap_bytes(), 32);
        assert!(h4.try_overwrite_in_place(&[b'f'; 64]));
        assert_eq!(h4.to_bytes().as_ref(), &[b'f'; 64]);
        assert!(!h4.try_overwrite_in_place(&[b'z'; 64]));

        // HeapPacked6A (64B alphanumeric) packs to 48B and overwrites in place.
        let mut h6 = CompactStr::new(&[b'v'; 64]);
        assert!(matches!(h6, CompactStr::HeapPacked6A { .. }));
        assert_eq!(h6.heap_bytes(), 48);
        assert!(h6.try_overwrite_in_place(&[b'Z'; 64]));
        assert_eq!(h6.to_bytes().as_ref(), &[b'Z'; 64]);

        // HeapPacked (e.g. 72B general ASCII with symbols) same-len ASCII overwrite succeeds.
        let mut hp = CompactStr::new(&[b'!'; 72]);
        assert!(matches!(hp, CompactStr::HeapPacked { .. }));
        let mut alt = [b'?'; 72];
        alt[0] = b'A';
        alt[71] = b'Z';
        assert!(hp.try_overwrite_in_place(&alt));
        assert_eq!(hp.to_bytes().as_ref(), &alt);
        assert!(!hp.try_overwrite_in_place(&[0xFF; 72]));
        assert!(!hp.try_overwrite_in_place(&[b'!'; 71]));

        // Inline and Shared return false.
        let mut inl = CompactStr::new(b"hello");
        assert!(!inl.try_overwrite_in_place(b"world"));
        let mut sh = CompactStr::from(Bytes::from(vec![b'q'; ZERO_COPY_FROM_BYTES_MIN]));
        assert!(matches!(sh, CompactStr::Shared(_)));
        assert!(!sh.try_overwrite_in_place(&vec![b'r'; ZERO_COPY_FROM_BYTES_MIN]));
    }

    #[test]
    fn test_adaptive_lzf_heap_compressed_roundtrip_and_incompressible_bypass() {
        // 1. Compressible 4 KiB JSON payload shrinks drastically and round-trips identically.
        let json_unit =
            br#"{"user_id":42,"status":"active","roles":["admin","editor"],"region":"us-west1"},"#;
        let mut payload = Vec::with_capacity(4096);
        while payload.len() < 4096 {
            payload.extend_from_slice(json_unit);
        }
        let cbuf = try_compress_heap_inner(&payload).expect("JSON should compress");
        let ptr = NonNull::from(Box::leak(cbuf)).cast::<u8>();
        let cs = CompactStr::HeapCompressed {
            len: payload.len() as u32,
            ptr,
        };
        assert!(cs.is_heap_compressed());
        assert_eq!(cs.len(), payload.len());
        assert!(
            cs.heap_bytes() < payload.len() / 4,
            "expected >75% RAM reduction, got {} vs {}",
            cs.heap_bytes(),
            payload.len()
        );
        assert_eq!(cs.view().as_ref(), payload.as_slice());
        assert_eq!(cs.to_bytes().as_ref(), payload.as_slice());
        let cloned = cs.clone();
        assert!(cloned.is_heap_compressed());
        assert_eq!(cloned.to_vec(), payload);
        let mut resp = Vec::new();
        cs.write_resp_bulk(&mut resp);
        assert!(resp.starts_with(format!("${}\r\n", payload.len()).as_bytes()));

        // 2. Incompressible pseudo-random 4 KiB bytes must bypass compression cleanly.
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let rand_buf: Vec<u8> = (0..4096)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        assert!(
            try_compress_heap_inner(&rand_buf).is_none(),
            "incompressible random bytes must not be stored compressed"
        );
    }
}
