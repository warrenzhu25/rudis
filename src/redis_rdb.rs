//! Redis/Valkey RDB and DUMP payload codec.
//!
//! Reads RDB files and DUMP payloads written by Redis (RDB versions 1 to 12)
//! and Valkey, and writes RDB version 11 files and DUMP payloads that Redis
//! 7.x and Valkey 8 load. The encodings follow Valkey's `rdb.c`,
//! `listpack.c`, `ziplist.c`, `intset.c`, `zipmap.c`, `lzf_d.c` and
//! `t_stream.c`.
//!
//! What Rudis writes:
//! - strings (and integers) as `RDB_TYPE_STRING`, integer-encoded when they
//!   fit in 32 bits, never LZF-compressed;
//! - lists, sets, sorted sets and hashes in the plain (non-compact) types
//!   `RDB_TYPE_LIST`, `RDB_TYPE_SET`, `RDB_TYPE_ZSET_2`, `RDB_TYPE_HASH`;
//! - HyperLogLogs as dense `HYLL` strings (as Redis stores them);
//! - streams as `RDB_TYPE_STREAM_LISTPACKS_3`.
//!
//! State that Redis has no encoding for (JSON documents, probabilistic
//! filters, vector sets, CRDT state, hash field TTLs, AI-native records,
//! stream IDMP/XNACK state) is written as Rudis legacy-format records inside
//! `rudis-ext` AUX fields. Redis and Valkey skip AUX fields they don't know,
//! so such files still load there (without that state), and Rudis restores
//! it losslessly.
//!
//! Everything here treats its input as untrusted: reads are bounds checked,
//! nothing panics on corrupt data, and preallocations are capped by the
//! input that is left.

use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use crate::compact::CompactStr;
use crate::table::{
    RudisHashMap, RudisSet, RudisStream, RudisTable, RudisValue, RudisZSet, StreamConsumer,
    StreamGroup, StreamId, StreamPelEntry,
};

/// The RDB version Rudis writes (Redis 7.0 to 7.2, Valkey 7.2 to 8.1).
pub const RDB_VERSION: u16 = 11;
/// Newest RDB version Rudis reads (Redis 7.4 and 8.x).
pub const MAX_RDB_VERSION: u32 = 12;
/// AUX field holding Rudis legacy-format records for state Redis has no
/// encoding for (see the module docs).
pub const EXT_AUX_KEY: &[u8] = b"rudis-ext";
/// Legacy-format record type of a stream's IDMP / XNACK state, written in a
/// [`EXT_AUX_KEY`] field right after the stream itself.
pub const EXT_TYPE_STREAM_EXTRAS: u8 = 19;
/// [`EXT_TYPE_STREAM_EXTRAS`] whose NACKed entries carry their delivery
/// time and count too: the Redis stream encoding the record follows can't
/// hold a pending entry without a consumer (as a NACKed one is), so the
/// loader drops those and this record puts them back. Version 19 carried
/// only their NACK order, so they were lost on every reload.
pub const EXT_TYPE_STREAM_EXTRAS_V2: u8 = 22;
/// Legacy-format record type of a search index definition: the index name
/// as the key, then the index's canonical `FT.CREATE` command as RESP. The
/// indexed documents are ordinary keys and are re-indexed after the load.
pub const EXT_TYPE_SEARCH_INDEX: u8 = 20;
/// Legacy-format record types of the AI-native structures (written by
/// `ShardDb`'s RDB save, read by `restore_ai_native_rdb_record`). They share
/// the record type byte with the value types (0-6), module types (7-14)
/// and the `EXT_TYPE_*` records above.
pub const AI_NATIVE_RECORD_TYPES: [u8; 5] = [15, 16, 17, 18, 21];

pub const TYPE_STRING: u8 = 0;
pub const TYPE_LIST: u8 = 1;
pub const TYPE_SET: u8 = 2;
pub const TYPE_ZSET: u8 = 3;
pub const TYPE_HASH: u8 = 4;
pub const TYPE_ZSET_2: u8 = 5;
pub const TYPE_MODULE_PRE_GA: u8 = 6;
pub const TYPE_MODULE_2: u8 = 7;
pub const TYPE_HASH_ZIPMAP: u8 = 9;
pub const TYPE_LIST_ZIPLIST: u8 = 10;
pub const TYPE_SET_INTSET: u8 = 11;
pub const TYPE_ZSET_ZIPLIST: u8 = 12;
pub const TYPE_HASH_ZIPLIST: u8 = 13;
pub const TYPE_LIST_QUICKLIST: u8 = 14;
pub const TYPE_STREAM_LISTPACKS: u8 = 15;
pub const TYPE_HASH_LISTPACK: u8 = 16;
pub const TYPE_ZSET_LISTPACK: u8 = 17;
pub const TYPE_LIST_QUICKLIST_2: u8 = 18;
pub const TYPE_STREAM_LISTPACKS_2: u8 = 19;
pub const TYPE_SET_LISTPACK: u8 = 20;
pub const TYPE_STREAM_LISTPACKS_3: u8 = 21;
/// Redis 7.4 hash field expiration types (RDB version 12).
pub const TYPE_HASH_METADATA_PRE_GA: u8 = 22;
pub const TYPE_HASH_LISTPACK_EX_PRE_GA: u8 = 23;
pub const TYPE_HASH_METADATA: u8 = 24;
pub const TYPE_HASH_LISTPACK_EX: u8 = 25;

pub const OP_SLOT_INFO: u8 = 244;
pub const OP_FUNCTION2: u8 = 245;
pub const OP_FUNCTION_PRE_GA: u8 = 246;
pub const OP_MODULE_AUX: u8 = 247;
pub const OP_IDLE: u8 = 248;
pub const OP_FREQ: u8 = 249;
pub const OP_AUX: u8 = 250;
pub const OP_RESIZEDB: u8 = 251;
pub const OP_EXPIRETIME_MS: u8 = 252;
pub const OP_EXPIRETIME: u8 = 253;
pub const OP_SELECTDB: u8 = 254;
pub const OP_EOF: u8 = 255;

/// The largest field expire time Redis accepts (`EB_EXPIRE_TIME_MAX`,
/// 2^48 - 1 ms).
const EB_EXPIRE_TIME_MAX: u64 = (1 << 48) - 1;
const QUICKLIST_NODE_PLAIN: u64 = 1;
const QUICKLIST_NODE_PACKED: u64 = 2;

const STREAM_ITEM_FLAG_DELETED: i64 = 1;
const STREAM_ITEM_FLAG_SAMEFIELDS: i64 = 2;
/// Valkey's `stream-node-max-entries` / `stream-node-max-bytes` defaults.
const STREAM_NODE_MAX_ENTRIES: usize = 100;
const STREAM_NODE_MAX_BYTES: usize = 4096;

/// Hashes of up to this many fields load as `RudisValue::SmallHash`, like
/// the legacy decoder.
const SMALL_HASH_MAX: usize = 64;

/// An LZF back-reference token of 3 bytes expands to at most 264 bytes; a
/// claimed uncompressed length beyond that ratio is corrupt.
const LZF_MAX_RATIO: usize = 90;

/// A decode error. Messages describe what was wrong with the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdbError(Cow<'static, str>);

impl RdbError {
    pub fn new(msg: impl Into<Cow<'static, str>>) -> Self {
        RdbError(msg.into())
    }

    pub fn message(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for RdbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RdbError {}

pub type RdbResult<T> = Result<T, RdbError>;

fn corrupt<T>(msg: &'static str) -> RdbResult<T> {
    Err(RdbError(Cow::Borrowed(msg)))
}

fn truncated() -> RdbError {
    RdbError(Cow::Borrowed("unexpected end of data"))
}

fn to_usize(n: u64) -> RdbResult<usize> {
    usize::try_from(n).map_err(|_| RdbError::new("length does not fit in memory"))
}

/// `&buf[start..start + len]`, or an error if that is out of bounds.
fn slice(buf: &[u8], start: usize, len: usize) -> RdbResult<&[u8]> {
    let end = start.checked_add(len).ok_or_else(truncated)?;
    buf.get(start..end).ok_or_else(truncated)
}

#[cfg(test)]
fn le_u16(buf: &[u8], at: usize) -> RdbResult<u16> {
    let mut a = [0u8; 2];
    a.copy_from_slice(slice(buf, at, 2)?);
    Ok(u16::from_le_bytes(a))
}

fn le_u32(buf: &[u8], at: usize) -> RdbResult<u32> {
    let mut a = [0u8; 4];
    a.copy_from_slice(slice(buf, at, 4)?);
    Ok(u32::from_le_bytes(a))
}

fn le_u64(buf: &[u8], at: usize) -> RdbResult<u64> {
    let mut a = [0u8; 8];
    a.copy_from_slice(slice(buf, at, 8)?);
    Ok(u64::from_le_bytes(a))
}

/// Preallocation for `count` claimed items of at least `min_item` bytes
/// each: never more than the remaining input could hold.
fn capped(count: u64, remaining: usize, min_item: usize) -> usize {
    let max = remaining / min_item.max(1);
    usize::try_from(count).unwrap_or(usize::MAX).min(max)
}

fn unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn int_bytes(v: i64) -> Bytes {
    RudisTable::format_i64(v)
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

/// A bounds-checked cursor over RDB-encoded bytes.
pub struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Reader { data, pos: 0 }
    }

    pub fn position(&self) -> usize {
        self.pos
    }

    pub fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    pub fn is_empty(&self) -> bool {
        self.pos >= self.data.len()
    }

    pub fn u8(&mut self) -> RdbResult<u8> {
        let b = *self.data.get(self.pos).ok_or_else(truncated)?;
        self.pos += 1;
        Ok(b)
    }

    pub fn take(&mut self, n: usize) -> RdbResult<&'a [u8]> {
        if n > self.remaining() {
            return Err(truncated());
        }
        let s = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn array<const N: usize>(&mut self) -> RdbResult<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    /// A length, or (with `true`) a special string encoding id.
    fn len_or_encoding(&mut self) -> RdbResult<(u64, bool)> {
        let b = self.u8()?;
        match b >> 6 {
            0 => Ok(((b & 0x3F) as u64, false)),
            1 => {
                let b2 = self.u8()?;
                Ok(((((b & 0x3F) as u64) << 8) | b2 as u64, false))
            }
            2 => match b {
                0x80 => Ok((u32::from_be_bytes(self.array()?) as u64, false)),
                0x81 => Ok((u64::from_be_bytes(self.array()?), false)),
                _ => corrupt("unknown length encoding"),
            },
            _ => Ok(((b & 0x3F) as u64, true)),
        }
    }

    /// An RDB length (6, 14, 32 or 64 bit).
    pub fn length(&mut self) -> RdbResult<u64> {
        match self.len_or_encoding()? {
            (n, false) => Ok(n),
            (_, true) => corrupt("encoded value where a length was expected"),
        }
    }

    /// An RDB string: raw, integer-encoded or LZF-compressed.
    pub fn string(&mut self) -> RdbResult<Cow<'a, [u8]>> {
        let (n, encoded) = self.len_or_encoding()?;
        if !encoded {
            return Ok(Cow::Borrowed(self.take(to_usize(n)?)?));
        }
        let v = match n {
            0 => self.u8()? as i8 as i64,
            1 => i16::from_le_bytes(self.array()?) as i64,
            2 => i32::from_le_bytes(self.array()?) as i64,
            3 => {
                let clen = to_usize(self.length()?)?;
                let ulen = to_usize(self.length()?)?;
                let compressed = self.take(clen)?;
                return Ok(Cow::Owned(lzf_decompress(compressed, ulen)?));
            }
            _ => return corrupt("unknown string encoding"),
        };
        Ok(Cow::Owned(int_bytes(v).to_vec()))
    }

    /// [`Self::string`] as `Bytes`.
    pub fn bytes(&mut self) -> RdbResult<Bytes> {
        Ok(match self.string()? {
            Cow::Borrowed(b) => Bytes::copy_from_slice(b),
            Cow::Owned(v) => Bytes::from(v),
        })
    }

    /// Skips an RDB string without decoding (or decompressing) it.
    pub fn skip_string(&mut self) -> RdbResult<()> {
        let (n, encoded) = self.len_or_encoding()?;
        if !encoded {
            self.take(to_usize(n)?)?;
            return Ok(());
        }
        match n {
            0 => self.take(1).map(|_| ()),
            1 => self.take(2).map(|_| ()),
            2 => self.take(4).map(|_| ()),
            3 => {
                let clen = to_usize(self.length()?)?;
                self.length()?;
                self.take(clen).map(|_| ())
            }
            _ => corrupt("unknown string encoding"),
        }
    }

    /// A millisecond timestamp (8 bytes little endian).
    pub fn ms_time(&mut self) -> RdbResult<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn binary_double(&mut self) -> RdbResult<f64> {
        Ok(f64::from_le_bytes(self.array()?))
    }

    /// The pre-RDB-8 textual double (`RDB_TYPE_ZSET`).
    fn ascii_double(&mut self) -> RdbResult<f64> {
        match self.u8()? {
            253 => Ok(f64::NAN),
            254 => Ok(f64::INFINITY),
            255 => Ok(f64::NEG_INFINITY),
            n => parse_f64(self.take(n as usize)?).ok_or_else(|| RdbError::new("invalid double")),
        }
    }

    fn skip_ascii_double(&mut self) -> RdbResult<()> {
        let n = self.u8()?;
        if n < 253 {
            self.take(n as usize)?;
        }
        Ok(())
    }
}

fn parse_f64(s: &[u8]) -> Option<f64> {
    std::str::from_utf8(s).ok()?.parse::<f64>().ok()
}

// ---------------------------------------------------------------------------
// Compact encodings: LZF, ziplist, listpack, intset, zipmap
// ---------------------------------------------------------------------------

/// Decompresses an LZF block (Valkey's `lzf_decompress`) that must expand
/// to exactly `ulen` bytes, guarding against untrusted RDB zip-bombs.
pub fn lzf_decompress(input: &[u8], ulen: usize) -> RdbResult<Vec<u8>> {
    if ulen > input.len().saturating_mul(LZF_MAX_RATIO) {
        return corrupt("LZF uncompressed length is inconsistent");
    }
    lzf_decompress_trusted(input, ulen)
}

/// Decompresses a trusted in-memory LZF block (e.g. `CompactStr::HeapCompressed`)
/// into `ulen` bytes without the untrusted RDB ratio cap.
pub fn lzf_decompress_trusted(input: &[u8], ulen: usize) -> RdbResult<Vec<u8>> {
    let mut out = Vec::with_capacity(ulen);
    let mut i = 0;
    while i < input.len() {
        let ctrl = input[i] as usize;
        i += 1;
        if ctrl < 32 {
            let n = ctrl + 1;
            let lit = slice(input, i, n)?;
            if out.len() + n > ulen {
                return corrupt("LZF output overrun");
            }
            out.extend_from_slice(lit);
            i += n;
        } else {
            let mut len = ctrl >> 5;
            if len == 7 {
                len += *input.get(i).ok_or_else(truncated)? as usize;
                i += 1;
            }
            let lo = *input.get(i).ok_or_else(truncated)? as usize;
            i += 1;
            let back = ((ctrl & 0x1F) << 8) + lo + 1;
            len += 2;
            if back > out.len() {
                return corrupt("LZF back reference before start");
            }
            if out.len() + len > ulen {
                return corrupt("LZF output overrun");
            }
            let start = out.len() - back;
            if back == 1 {
                // Single-byte run-length fill -> lowers to SIMD memset.
                let b = out[start];
                out.resize(out.len() + len, b);
            } else if back >= len {
                // Non-overlapping back-reference -> lowers to a single memcpy.
                out.extend_from_within(start..start + len);
            } else {
                // Overlapping repeating pattern -> exponential doubling memcpy.
                let mut rem = len;
                let mut avail = back;
                while rem > 0 {
                    let take = rem.min(avail);
                    out.extend_from_within(start..start + take);
                    rem -= take;
                    avail += take;
                }
            }
        }
    }
    if out.len() != ulen {
        return corrupt("LZF uncompressed length mismatch");
    }
    Ok(out)
}

/// Compresses `input` in standard LZF format (compatible with [`lzf_decompress`]).
/// Returns `None` early as soon as the compressed output would exceed `max_out`
/// bytes, avoiding wasted work on incompressible payloads.
pub fn lzf_compress(input: &[u8], max_out: usize) -> Option<Vec<u8>> {
    const HSIZE: usize = 1 << 12;
    const HMASK: usize = HSIZE - 1;
    const MAX_LIT: usize = 32;
    const MAX_OFF: usize = 1 << 13; // 8192
    const MAX_REF: usize = (1 << 8) + (1 << 3); // 264

    let n = input.len();
    if n < 4 || max_out < 4 {
        return None;
    }

    let mut htab = [0u32; HSIZE];
    let mut out = Vec::with_capacity(max_out.min(n));
    let mut ip = 0usize;
    let mut lit_start = 0usize;
    let mut lit_len = 0usize;

    let flush_lit = |out: &mut Vec<u8>, lit_start: usize, lit_len: &mut usize| -> bool {
        if *lit_len == 0 {
            return true;
        }
        if out.len() + 1 + *lit_len > max_out {
            return false;
        }
        out.push((*lit_len - 1) as u8);
        out.extend_from_slice(&input[lit_start..lit_start + *lit_len]);
        *lit_len = 0;
        true
    };

    while ip + 2 < n {
        let v = ((input[ip] as usize) << 16)
            | ((input[ip + 1] as usize) << 8)
            | (input[ip + 2] as usize);
        let h = ((v >> 12) ^ v) & HMASK;
        let ref_pos = htab[h] as usize;
        htab[h] = ip as u32;

        if ip > ref_pos
            && ip - ref_pos <= MAX_OFF
            && input[ref_pos] == input[ip]
            && input[ref_pos + 1] == input[ip + 1]
            && input[ref_pos + 2] == input[ip + 2]
        {
            if !flush_lit(&mut out, lit_start, &mut lit_len) {
                return None;
            }
            let max_len = MAX_REF.min(n - ip);
            let mut mlen = 3usize;
            while mlen < max_len && input[ref_pos + mlen] == input[ip + mlen] {
                mlen += 1;
            }
            let off = ip - ref_pos - 1;
            let enc_len = mlen - 2;
            let needed = if enc_len < 7 { 2 } else { 3 };
            if out.len() + needed > max_out {
                return None;
            }
            if enc_len < 7 {
                out.push(((enc_len << 5) | (off >> 8)) as u8);
                out.push((off & 0xFF) as u8);
            } else {
                out.push(((7 << 5) | (off >> 8)) as u8);
                out.push((enc_len - 7) as u8);
                out.push((off & 0xFF) as u8);
            }
            // Update hash table for the last 2 positions of the match.
            let next_ip = ip + mlen;
            for k in (ip + 1)..next_ip.min(n.saturating_sub(2)) {
                if k + 2 >= next_ip {
                    let kv = ((input[k] as usize) << 16)
                        | ((input[k + 1] as usize) << 8)
                        | (input[k + 2] as usize);
                    htab[((kv >> 12) ^ kv) & HMASK] = k as u32;
                }
            }
            ip = next_ip;
            lit_start = ip;
        } else {
            if lit_len == 0 {
                lit_start = ip;
            }
            lit_len += 1;
            ip += 1;
            if lit_len == MAX_LIT && !flush_lit(&mut out, lit_start, &mut lit_len) {
                return None;
            }
        }
    }

    // Emit remaining tail bytes as literal run(s).
    while ip < n {
        if lit_len == 0 {
            lit_start = ip;
        }
        lit_len += 1;
        ip += 1;
        if lit_len == MAX_LIT && !flush_lit(&mut out, lit_start, &mut lit_len) {
            return None;
        }
    }
    if !flush_lit(&mut out, lit_start, &mut lit_len) {
        return None;
    }
    Some(out)
}

/// One element of a ziplist or listpack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Elem<'a> {
    Str(&'a [u8]),
    Int(i64),
}

impl Elem<'_> {
    pub fn to_bytes(self) -> Bytes {
        match self {
            Elem::Str(s) => Bytes::copy_from_slice(s),
            Elem::Int(v) => int_bytes(v),
        }
    }

    fn as_int(self) -> RdbResult<i64> {
        match self {
            Elem::Int(v) => Ok(v),
            Elem::Str(s) => {
                RudisTable::parse_i64_bytes(s).ok_or_else(|| RdbError::new("expected an integer"))
            }
        }
    }

    fn as_score(self) -> RdbResult<f64> {
        let v = match self {
            Elem::Int(v) => v as f64,
            Elem::Str(s) => {
                parse_f64(s).ok_or_else(|| RdbError::new("invalid sorted set score"))?
            }
        };
        if v.is_nan() {
            return corrupt("NaN sorted set score");
        }
        Ok(v)
    }
}

fn sign_extend(v: u64, bits: u32) -> i64 {
    let shift = 64 - bits;
    ((v << shift) as i64) >> shift
}

/// Calls `f` for each element of a ziplist (`RDB_TYPE_*_ZIPLIST`, Redis < 7).
pub fn ziplist_for_each<'a>(
    zl: &'a [u8],
    mut f: impl FnMut(Elem<'a>) -> RdbResult<()>,
) -> RdbResult<()> {
    if zl.len() < 11 || le_u32(zl, 0)? as usize != zl.len() || zl[zl.len() - 1] != 0xFF {
        return corrupt("invalid ziplist header");
    }
    let end = zl.len() - 1;
    // As Redis's ziplistValidateIntegrity: the tail offset, entry count
    // and each entry's prevlen must agree with the entries themselves.
    let tail = le_u32(zl, 4)? as usize;
    let count = u16::from_le_bytes([zl[8], zl[9]]);
    let mut p = 10;
    let (mut prev_start, mut prev_len, mut entries) = (None, 0usize, 0usize);
    while p < end {
        let entry_start = p;
        // prevlen: 1 byte, or 0xFE followed by 4 bytes (0xFF is the end).
        let prevlen = match zl[p] {
            0xFF => return corrupt("ziplist entry starts with the end marker"),
            0xFE => {
                p += 5;
                le_u32(zl, entry_start + 1)? as usize
            }
            b => {
                p += 1;
                b as usize
            }
        };
        if prevlen != prev_len {
            return corrupt("ziplist entry prevlen doesn't match the previous entry");
        }
        let enc = *zl.get(p).ok_or_else(truncated)?;
        let (elem, size) = match enc >> 6 {
            0 => {
                let n = (enc & 0x3F) as usize;
                (Elem::Str(slice(zl, p + 1, n)?), 1 + n)
            }
            1 => {
                let n =
                    (((enc & 0x3F) as usize) << 8) | *zl.get(p + 1).ok_or_else(truncated)? as usize;
                (Elem::Str(slice(zl, p + 2, n)?), 2 + n)
            }
            2 => {
                if enc != 0x80 {
                    return corrupt("invalid ziplist string encoding");
                }
                let mut a = [0u8; 4];
                a.copy_from_slice(slice(zl, p + 1, 4)?);
                let n = u32::from_be_bytes(a) as usize;
                (Elem::Str(slice(zl, p + 5, n)?), 5 + n)
            }
            _ => {
                let int_at = |n: usize| -> RdbResult<u64> {
                    let b = slice(zl, p + 1, n)?;
                    Ok(b.iter().rev().fold(0u64, |acc, &x| (acc << 8) | x as u64))
                };
                match enc {
                    0xC0 => (Elem::Int(sign_extend(int_at(2)?, 16)), 3),
                    0xD0 => (Elem::Int(sign_extend(int_at(4)?, 32)), 5),
                    0xE0 => (Elem::Int(int_at(8)? as i64), 9),
                    0xF0 => (Elem::Int(sign_extend(int_at(3)?, 24)), 4),
                    0xFE => (Elem::Int(sign_extend(int_at(1)?, 8)), 2),
                    0xF1..=0xFD => (Elem::Int((enc & 0x0F) as i64 - 1), 1),
                    _ => return corrupt("invalid ziplist entry encoding"),
                }
            }
        };
        if p + size > end {
            return corrupt("ziplist entry overruns the ziplist");
        }
        f(elem)?;
        p += size;
        prev_start = Some(entry_start);
        prev_len = p - entry_start;
        entries += 1;
    }
    if p != end {
        return corrupt("ziplist entries overrun the end marker");
    }
    if tail != prev_start.unwrap_or(10) {
        return corrupt("ziplist tail offset doesn't point at its last entry");
    }
    if count != u16::MAX && count as usize != entries {
        return corrupt("ziplist entry count doesn't match its entries");
    }
    Ok(())
}

/// Bytes the backlen of a listpack entry of `l` bytes takes.
fn lp_backlen_size(l: usize) -> usize {
    if l <= 127 {
        1
    } else if l < 16383 {
        2
    } else if l < 2097151 {
        3
    } else if l < 268435455 {
        4
    } else {
        5
    }
}

/// Calls `f` for each element of a listpack.
pub fn listpack_for_each<'a>(
    lp: &'a [u8],
    mut f: impl FnMut(Elem<'a>) -> RdbResult<()>,
) -> RdbResult<()> {
    if lp.len() < 7 || le_u32(lp, 0)? as usize != lp.len() || lp[lp.len() - 1] != 0xFF {
        return corrupt("invalid listpack header");
    }
    let end = lp.len() - 1;
    // As Redis's lpValidateIntegrity: each entry's backlen must encode its
    // length, and the entry count must match the entries.
    let count = u16::from_le_bytes([lp[4], lp[5]]);
    let mut entries = 0usize;
    let mut p = 6;
    while p < end {
        let b = lp[p];
        let next = |k: usize| lp.get(p + k).copied().ok_or_else(truncated);
        let int_at = |n: usize| -> RdbResult<u64> {
            let s = slice(lp, p + 1, n)?;
            Ok(s.iter().rev().fold(0u64, |acc, &x| (acc << 8) | x as u64))
        };
        let (elem, len) = match b {
            0x00..=0x7F => (Elem::Int(b as i64), 1),
            0x80..=0xBF => {
                let n = (b & 0x3F) as usize;
                (Elem::Str(slice(lp, p + 1, n)?), 1 + n)
            }
            0xC0..=0xDF => {
                let v = (((b & 0x1F) as u64) << 8) | next(1)? as u64;
                (Elem::Int(sign_extend(v, 13)), 2)
            }
            0xE0..=0xEF => {
                let n = (((b & 0x0F) as usize) << 8) | next(1)? as usize;
                (Elem::Str(slice(lp, p + 2, n)?), 2 + n)
            }
            0xF0 => {
                let n = le_u32(lp, p + 1)? as usize;
                (Elem::Str(slice(lp, p + 5, n)?), 5 + n)
            }
            0xF1 => (Elem::Int(sign_extend(int_at(2)?, 16)), 3),
            0xF2 => (Elem::Int(sign_extend(int_at(3)?, 24)), 4),
            0xF3 => (Elem::Int(sign_extend(int_at(4)?, 32)), 5),
            0xF4 => (Elem::Int(int_at(8)? as i64), 9),
            _ => return corrupt("invalid listpack entry encoding"),
        };
        let total = len + lp_backlen_size(len);
        if p + total > end {
            return corrupt("listpack entry overruns the listpack");
        }
        if lp_decode_backlen(&lp[p + len..p + total]) != Some(len) {
            return corrupt("listpack entry backlen doesn't match its length");
        }
        f(elem)?;
        p += total;
        entries += 1;
    }
    if count != u16::MAX && count as usize != entries {
        return corrupt("listpack entry count doesn't match its entries");
    }
    Ok(())
}

/// The entry length a listpack backlen encodes, as Redis's
/// lpEncodeBacklen lays it out: 7 bits per byte, most significant first;
/// the first byte has its high bit clear, every later byte has it set.
fn lp_decode_backlen(b: &[u8]) -> Option<usize> {
    let (first, rest) = b.split_first()?;
    if first & 0x80 != 0 || rest.iter().any(|x| x & 0x80 == 0) {
        return None;
    }
    Some(b.iter().fold(0usize, |v, x| (v << 7) | (x & 0x7F) as usize))
}

fn listpack_elems(lp: &[u8]) -> RdbResult<Vec<Elem<'_>>> {
    let mut v = Vec::with_capacity(capped(u16::MAX as u64, lp.len(), 2));
    listpack_for_each(lp, |e| {
        v.push(e);
        Ok(())
    })?;
    Ok(v)
}

fn ziplist_elems(zl: &[u8]) -> RdbResult<Vec<Elem<'_>>> {
    let mut v = Vec::with_capacity(capped(u16::MAX as u64, zl.len(), 2));
    ziplist_for_each(zl, |e| {
        v.push(e);
        Ok(())
    })?;
    Ok(v)
}

/// Calls `f` for each member of an intset.
pub fn intset_for_each(is: &[u8], mut f: impl FnMut(i64) -> RdbResult<()>) -> RdbResult<()> {
    let enc = le_u32(is, 0)? as usize;
    let n = le_u32(is, 4)? as usize;
    if !matches!(enc, 2 | 4 | 8)
        || n.checked_mul(enc).and_then(|b| b.checked_add(8)) != Some(is.len())
    {
        return corrupt("invalid intset");
    }
    for i in 0..n {
        let s = &is[8 + i * enc..8 + (i + 1) * enc];
        let raw = s.iter().rev().fold(0u64, |acc, &x| (acc << 8) | x as u64);
        f(sign_extend(raw, (enc * 8) as u32))?;
    }
    Ok(())
}

/// The field/value pairs of a zipmap (`RDB_TYPE_HASH_ZIPMAP`, Redis < 2.6).
pub fn zipmap_pairs(zm: &[u8]) -> RdbResult<Vec<(Bytes, Bytes)>> {
    // Returns None at the end marker.
    fn zm_len(zm: &[u8], p: usize) -> RdbResult<Option<(usize, usize)>> {
        match *zm.get(p).ok_or_else(truncated)? {
            255 => Ok(None),
            // Like Redis's zipmapValidateIntegrity: the 5-byte form is only
            // for lengths the 1-byte form cannot hold.
            254 => match le_u32(zm, p + 1)? as usize {
                n if n < 254 => corrupt("zipmap uses a 5-byte length for a small length"),
                n => Ok(Some((n, 5))),
            },
            b => Ok(Some((b as usize, 1))),
        }
    }
    let mut pairs = Vec::new();
    let mut p = 1;
    while let Some((klen, adv)) = zm_len(zm, p)? {
        p += adv;
        let key = slice(zm, p, klen)?;
        p += klen;
        let (vlen, adv) =
            zm_len(zm, p)?.ok_or_else(|| RdbError::new("zipmap key without value"))?;
        p += adv;
        let free = *zm.get(p).ok_or_else(truncated)? as usize;
        p += 1;
        let val = slice(zm, p, vlen)?;
        p += vlen + free;
        pairs.push((Bytes::copy_from_slice(key), Bytes::copy_from_slice(val)));
    }
    if p != zm.len() - 1 {
        return corrupt("zipmap has data after its end marker");
    }
    Ok(pairs)
}

// ---------------------------------------------------------------------------
// Value decoding
// ---------------------------------------------------------------------------

/// A decoded value plus, for Redis 7.4 hashes with field TTLs, each field's
/// absolute expiry in unix milliseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded {
    pub value: RudisValue,
    pub field_expires: Vec<(Bytes, u64)>,
}

impl Decoded {
    fn plain(value: RudisValue) -> Option<Self> {
        Some(Decoded {
            value,
            field_expires: Vec::new(),
        })
    }
}

/// The value `SET` stores for `s`: an integer when it is a canonical i64.
pub fn string_value(s: &[u8]) -> RudisValue {
    match RudisTable::parse_i64_bytes(s) {
        Some(n) => RudisValue::Int(n),
        None => RudisValue::String(CompactStr::new(s)),
    }
}

fn list_value(list: VecDeque<Bytes>) -> Option<Decoded> {
    if list.is_empty() {
        None
    } else {
        Decoded::plain(RudisValue::List(Box::new(
            list.into_iter().collect::<crate::packedlist::PackedList>(),
        )))
    }
}

fn set_insert(set: &mut RudisSet, member: Bytes) -> RdbResult<()> {
    if set.insert(member) {
        Ok(())
    } else {
        corrupt("duplicate set member")
    }
}

fn set_value(set: RudisSet) -> Option<Decoded> {
    if set.is_empty() {
        None
    } else {
        Decoded::plain(RudisValue::Set(Box::new(set)))
    }
}

fn zset_insert(z: &mut RudisZSet, member: Bytes, score: f64) -> RdbResult<()> {
    if score.is_nan() {
        return corrupt("NaN sorted set score");
    }
    if z.get_score(&member).is_some() {
        return corrupt("duplicate sorted set member");
    }
    z.insert(score, member);
    Ok(())
}

fn zset_value(z: RudisZSet) -> Option<Decoded> {
    if z.is_empty() {
        None
    } else {
        Decoded::plain(RudisValue::ZSet(Box::new(z)))
    }
}

/// A hash value from its pairs: `SmallHash` (reported as `listpack`) when it
/// fits both [`SMALL_HASH_MAX`] and the current `hash-max-listpack-entries` /
/// `hash-max-listpack-value`, as Redis converts a loaded listpack that
/// exceeds them.
fn hash_value(pairs: Vec<(Bytes, Bytes)>) -> RdbResult<Option<RudisValue>> {
    use std::sync::atomic::Ordering::Relaxed;
    if pairs.is_empty() {
        return Ok(None);
    }
    let max_entries = crate::connection::HASH_MAX_ENTRIES
        .load(Relaxed)
        .min(SMALL_HASH_MAX);
    let max_value = crate::connection::HASH_MAX_VALUE.load(Relaxed);
    if pairs.len() <= max_entries
        && pairs
            .iter()
            .all(|(f, v)| f.len() <= max_value && v.len() <= max_value)
    {
        for (i, (f, _)) in pairs.iter().enumerate() {
            if pairs[..i].iter().any(|(g, _)| g == f) {
                return corrupt("duplicate hash field");
            }
        }
        return Ok(Some(RudisValue::SmallHash(
            crate::smallhash::SmallHash::from_pairs(
                pairs.iter().map(|(f, v)| (f.as_ref(), v.as_ref())),
            ),
        )));
    }
    let mut map = RudisHashMap::with_capacity(pairs.len());
    for (f, v) in pairs {
        if !map.insert(&f, &v) {
            return corrupt("duplicate hash field");
        }
    }
    Ok(Some(RudisValue::Hash(Box::new(map))))
}

fn pairs_from_elems(elems: &[Elem<'_>]) -> RdbResult<Vec<(Bytes, Bytes)>> {
    if !elems.len().is_multiple_of(2) {
        return corrupt("odd number of hash elements");
    }
    Ok(elems
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| (c[0].to_bytes(), c[1].to_bytes()))
        .collect())
}

fn zset_from_elems(elems: &[Elem<'_>]) -> RdbResult<Option<Decoded>> {
    if !elems.len().is_multiple_of(2) {
        return corrupt("odd number of sorted set elements");
    }
    let mut z = RudisZSet::new();
    for c in elems.as_chunks::<2>().0 {
        zset_insert(&mut z, c[0].to_bytes(), c[1].as_score()?)?;
    }
    Ok(zset_value(z))
}

/// Decodes the value of an object of RDB type `t`. `Ok(None)` is an empty
/// collection, which Redis skips on load. Hash fields whose TTL is at or
/// before `now_ms` are dropped, like Redis does.
pub fn decode_value(t: u8, r: &mut Reader<'_>, now_ms: u64) -> RdbResult<Option<Decoded>> {
    match t {
        TYPE_STRING => Ok(Decoded::plain(string_value(&r.string()?))),
        TYPE_LIST => {
            let n = r.length()?;
            let mut list = VecDeque::with_capacity(capped(n, r.remaining(), 1));
            for _ in 0..n {
                list.push_back(r.bytes()?);
            }
            Ok(list_value(list))
        }
        TYPE_SET => {
            let n = r.length()?;
            let mut set = RudisSet::with_capacity(capped(n, r.remaining(), 1));
            for _ in 0..n {
                set_insert(&mut set, r.bytes()?)?;
            }
            Ok(set_value(set))
        }
        TYPE_ZSET | TYPE_ZSET_2 => {
            let n = r.length()?;
            let mut z = RudisZSet::new();
            for _ in 0..n {
                let member = r.bytes()?;
                let score = if t == TYPE_ZSET_2 {
                    r.binary_double()?
                } else {
                    r.ascii_double()?
                };
                zset_insert(&mut z, member, score)?;
            }
            Ok(zset_value(z))
        }
        TYPE_HASH => {
            let n = r.length()?;
            let mut pairs = Vec::with_capacity(capped(n, r.remaining(), 2));
            for _ in 0..n {
                let f = r.bytes()?;
                let v = r.bytes()?;
                pairs.push((f, v));
            }
            Ok(hash_value(pairs)?.and_then(Decoded::plain))
        }
        TYPE_HASH_ZIPMAP => {
            let blob = r.string()?;
            Ok(hash_value(zipmap_pairs(&blob)?)?.and_then(Decoded::plain))
        }
        TYPE_LIST_ZIPLIST => {
            let blob = r.string()?;
            let mut list = VecDeque::new();
            ziplist_for_each(&blob, |e| {
                list.push_back(e.to_bytes());
                Ok(())
            })?;
            Ok(list_value(list))
        }
        TYPE_SET_INTSET => {
            let blob = r.string()?;
            let mut set = RudisSet::new();
            intset_for_each(&blob, |v| set_insert(&mut set, int_bytes(v)))?;
            Ok(set_value(set))
        }
        TYPE_SET_LISTPACK => {
            let blob = r.string()?;
            let mut set = RudisSet::new();
            listpack_for_each(&blob, |e| set_insert(&mut set, e.to_bytes()))?;
            Ok(set_value(set))
        }
        TYPE_ZSET_ZIPLIST => zset_from_elems(&ziplist_elems(&r.string()?)?),
        TYPE_ZSET_LISTPACK => zset_from_elems(&listpack_elems(&r.string()?)?),
        TYPE_HASH_ZIPLIST => {
            let blob = r.string()?;
            Ok(hash_value(pairs_from_elems(&ziplist_elems(&blob)?)?)?.and_then(Decoded::plain))
        }
        TYPE_HASH_LISTPACK => {
            let blob = r.string()?;
            Ok(hash_value(pairs_from_elems(&listpack_elems(&blob)?)?)?.and_then(Decoded::plain))
        }
        TYPE_LIST_QUICKLIST => {
            let n = r.length()?;
            let mut list = VecDeque::new();
            for _ in 0..n {
                let blob = r.string()?;
                if blob.is_empty() {
                    return corrupt("empty quicklist node");
                }
                // Like Redis, an empty ziplist node is skipped; a list left
                // with no elements is an empty key.
                ziplist_for_each(&blob, |e| {
                    list.push_back(e.to_bytes());
                    Ok(())
                })?;
            }
            Ok(list_value(list))
        }
        TYPE_LIST_QUICKLIST_2 => {
            let n = r.length()?;
            let mut list = VecDeque::new();
            for _ in 0..n {
                let container = r.length()?;
                let blob = r.string()?;
                if blob.is_empty() {
                    return corrupt("empty quicklist node");
                }
                // An empty listpack node is skipped, as in Redis.
                match container {
                    QUICKLIST_NODE_PLAIN => list.push_back(Bytes::copy_from_slice(&blob)),
                    QUICKLIST_NODE_PACKED => listpack_for_each(&blob, |e| {
                        list.push_back(e.to_bytes());
                        Ok(())
                    })?,
                    _ => return corrupt("unknown quicklist node container"),
                }
            }
            Ok(list_value(list))
        }
        TYPE_STREAM_LISTPACKS | TYPE_STREAM_LISTPACKS_2 | TYPE_STREAM_LISTPACKS_3 => Ok(
            Decoded::plain(RudisValue::Stream(Box::new(decode_stream(t, r)?))),
        ),
        TYPE_HASH_METADATA | TYPE_HASH_METADATA_PRE_GA => {
            let min_expire = if t == TYPE_HASH_METADATA {
                Some(r.ms_time()? as u64)
            } else {
                None
            };
            let n = r.length()?;
            let mut pairs = Vec::with_capacity(capped(n, r.remaining(), 3));
            let mut expires = Vec::new();
            for _ in 0..n {
                let ttl = r.length()?;
                let f = r.bytes()?;
                let v = r.bytes()?;
                let at = match (ttl, min_expire) {
                    (0, _) => 0,
                    (ttl, Some(min)) => ttl.wrapping_add(min).wrapping_sub(1),
                    (ttl, None) => ttl,
                };
                if at > EB_EXPIRE_TIME_MAX {
                    return corrupt("hash field TTL beyond the largest expire time");
                }
                if at != 0 && at <= now_ms {
                    crate::table::add_expired_subkeys(1);
                    continue;
                }
                if at != 0 {
                    expires.push((f.clone(), at));
                }
                pairs.push((f, v));
            }
            Ok(hash_value(pairs)?.map(|value| Decoded {
                value,
                field_expires: expires,
            }))
        }
        TYPE_HASH_LISTPACK_EX | TYPE_HASH_LISTPACK_EX_PRE_GA => {
            if t == TYPE_HASH_LISTPACK_EX {
                r.ms_time()?;
            }
            let blob = r.string()?;
            let elems = listpack_elems(&blob)?;
            if !elems.len().is_multiple_of(3) {
                return corrupt("hash listpack with TTLs is not made of triplets");
            }
            let mut pairs = Vec::with_capacity(elems.len() / 3);
            let mut expires = Vec::new();
            // As Redis writes them: fields with a TTL first, by ascending
            // TTL, then those without (TTL 0).
            let mut last_at = 1u64;
            for c in elems.as_chunks::<3>().0 {
                let at = c[2].as_int()? as u64;
                if at > EB_EXPIRE_TIME_MAX {
                    return corrupt("hash field TTL beyond the largest expire time");
                }
                if at != 0 && (last_at == 0 || at < last_at) {
                    return corrupt("hash fields out of TTL order");
                }
                last_at = at;
                if at != 0 && at <= now_ms {
                    crate::table::add_expired_subkeys(1);
                    continue;
                }
                let f = c[0].to_bytes();
                if at != 0 {
                    expires.push((f.clone(), at));
                }
                pairs.push((f, c[1].to_bytes()));
            }
            Ok(hash_value(pairs)?.map(|value| Decoded {
                value,
                field_expires: expires,
            }))
        }
        TYPE_MODULE_PRE_GA | TYPE_MODULE_2 => Err(RdbError::new(
            "the data contains a Redis module value, which rudis cannot load",
        )),
        _ => Err(RdbError::new(format!("unknown RDB object type {t}"))),
    }
}

const RDB_MODULE_OPCODE_EOF: u64 = 0;
const RDB_MODULE_OPCODE_SINT: u64 = 1;
const RDB_MODULE_OPCODE_UINT: u64 = 2;
const RDB_MODULE_OPCODE_FLOAT: u64 = 3;
const RDB_MODULE_OPCODE_DOUBLE: u64 = 4;
const RDB_MODULE_OPCODE_STRING: u64 = 5;

/// Skips an RDB v2 module payload (`TYPE_MODULE_2` or `OP_MODULE_AUX`):
/// a length-encoded 64-bit module ID followed by self-delimiting opcodes
/// terminated by `RDB_MODULE_OPCODE_EOF`. Returns the module ID.
fn skip_module_2(r: &mut Reader<'_>) -> RdbResult<u64> {
    let module_id = r.length()?;
    loop {
        match r.length()? {
            RDB_MODULE_OPCODE_EOF => return Ok(module_id),
            RDB_MODULE_OPCODE_SINT | RDB_MODULE_OPCODE_UINT => {
                r.length()?;
            }
            RDB_MODULE_OPCODE_FLOAT => {
                r.take(4)?;
            }
            RDB_MODULE_OPCODE_DOUBLE => {
                r.take(8)?;
            }
            RDB_MODULE_OPCODE_STRING => {
                r.skip_string()?;
            }
            other => return Err(RdbError::new(format!("unknown RDB module opcode {other}"))),
        }
    }
}

/// Skips the value of an object of type `t` without building it.
pub fn skip_value(t: u8, r: &mut Reader<'_>) -> RdbResult<()> {
    match t {
        TYPE_MODULE_2 if rdb_skip_unsupported_modules() => skip_module_2(r).map(|_| ()),
        TYPE_STRING
        | TYPE_HASH_ZIPMAP
        | TYPE_LIST_ZIPLIST
        | TYPE_SET_INTSET
        | TYPE_ZSET_ZIPLIST
        | TYPE_HASH_ZIPLIST
        | TYPE_HASH_LISTPACK
        | TYPE_ZSET_LISTPACK
        | TYPE_SET_LISTPACK
        | TYPE_HASH_LISTPACK_EX_PRE_GA => r.skip_string(),
        TYPE_LIST | TYPE_SET | TYPE_LIST_QUICKLIST => {
            for _ in 0..r.length()? {
                r.skip_string()?;
            }
            Ok(())
        }
        TYPE_HASH => {
            for _ in 0..r.length()? {
                r.skip_string()?;
                r.skip_string()?;
            }
            Ok(())
        }
        TYPE_ZSET => {
            for _ in 0..r.length()? {
                r.skip_string()?;
                r.skip_ascii_double()?;
            }
            Ok(())
        }
        TYPE_ZSET_2 => {
            for _ in 0..r.length()? {
                r.skip_string()?;
                r.take(8)?;
            }
            Ok(())
        }
        TYPE_LIST_QUICKLIST_2 => {
            for _ in 0..r.length()? {
                r.length()?;
                r.skip_string()?;
            }
            Ok(())
        }
        TYPE_HASH_LISTPACK_EX => {
            r.take(8)?;
            r.skip_string()
        }
        _ => decode_value(t, r, 0).map(|_| ()),
    }
}

fn raw_stream_id(raw: &[u8]) -> RdbResult<StreamId> {
    if raw.len() != 16 {
        return corrupt("stream ID is not 16 bytes");
    }
    let mut ms = [0u8; 8];
    let mut seq = [0u8; 8];
    ms.copy_from_slice(&raw[..8]);
    seq.copy_from_slice(&raw[8..]);
    Ok(StreamId::new(
        u64::from_be_bytes(ms),
        u64::from_be_bytes(seq),
    ))
}

/// Valkey's `streamEstimateDistanceFromFirstEverEntry`, for consumer
/// groups loaded from `RDB_TYPE_STREAM_LISTPACKS` (no stored offset).
fn estimate_entries_read(s: &RudisStream, id: StreamId) -> Option<u64> {
    if s.entries_added == 0 {
        return Some(0);
    }
    if s.entries.is_empty() && id <= s.last_id {
        return Some(s.entries_added);
    }
    match id.cmp(&s.last_id) {
        std::cmp::Ordering::Equal => return Some(s.entries_added),
        std::cmp::Ordering::Greater => return None,
        std::cmp::Ordering::Less => {}
    }
    let first = s.entries.keys().next().copied().unwrap_or_default();
    let max_del = s.max_deleted_entry_id;
    if max_del == StreamId::default() || max_del < first {
        let base = s.entries_added.checked_sub(s.entries.len() as u64)?;
        match id.cmp(&first) {
            std::cmp::Ordering::Less => return Some(base),
            std::cmp::Ordering::Equal => return Some(base + 1),
            std::cmp::Ordering::Greater => {}
        }
    }
    None
}

fn decode_stream(t: u8, r: &mut Reader<'_>) -> RdbResult<RudisStream> {
    let mut s = RudisStream::new();
    let nodes = r.length()?;
    for _ in 0..nodes {
        let master = raw_stream_id(&r.string()?)?;
        let lp = r.string()?;
        let elems = listpack_elems(&lp)?;
        if elems.is_empty() {
            return corrupt("empty listpack inside stream");
        }
        let mut it = elems.into_iter();
        let mut next = || {
            it.next()
                .ok_or_else(|| RdbError::new("truncated stream listpack"))
        };
        // Live and deleted entry counts: together they are the number of
        // entries in the node (Redis's streamValidateListpackIntegrity).
        let count = next()?.as_int()?;
        let deleted = next()?.as_int()?;
        let master_n = to_usize(next()?.as_int()?.max(0) as u64)?;
        if master_n > lp.len() {
            return corrupt("stream master entry has too many fields");
        }
        let mut master_fields = Vec::with_capacity(master_n);
        for _ in 0..master_n {
            master_fields.push(next()?.to_bytes());
        }
        if next()?.as_int()? != 0 {
            return corrupt("stream master entry terminator is not 0");
        }
        let mut node_entries: i64 = 0;
        loop {
            let flags = match it.next() {
                None => break,
                Some(e) => e.as_int()?,
            };
            node_entries += 1;
            let mut next = || {
                it.next()
                    .ok_or_else(|| RdbError::new("truncated stream entry"))
            };
            let ms = master.ms.wrapping_add(next()?.as_int()? as u64);
            let seq = master.seq.wrapping_add(next()?.as_int()? as u64);
            let fields: Vec<(Bytes, Bytes)> = if flags & STREAM_ITEM_FLAG_SAMEFIELDS != 0 {
                let mut v = Vec::with_capacity(master_fields.len());
                for f in &master_fields {
                    v.push((f.clone(), next()?.to_bytes()));
                }
                v
            } else {
                let n = to_usize(next()?.as_int()?.max(0) as u64)?;
                if n > lp.len() {
                    return corrupt("stream entry has too many fields");
                }
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    let f = next()?.to_bytes();
                    v.push((f, next()?.to_bytes()));
                }
                v
            };
            // lp-count: the entry's listpack elements before it (flags, the
            // ID's two deltas, the values, and with their own field names
            // the names and their count). Reverse iteration steps back by
            // it, so a wrong one would walk into another entry.
            let lp_count = next()?.as_int()?;
            let expected = if flags & STREAM_ITEM_FLAG_SAMEFIELDS != 0 {
                fields.len() as i64 + 3
            } else {
                fields.len() as i64 * 2 + 4
            };
            if lp_count != expected {
                return corrupt("stream entry lp-count does not match its fields");
            }
            if flags & STREAM_ITEM_FLAG_DELETED == 0 {
                s.entries.insert(StreamId::new(ms, seq), fields);
            }
        }
        if count < 0 || deleted < 0 || count.checked_add(deleted) != Some(node_entries) {
            return corrupt("stream listpack entry counts do not match its entries");
        }
    }
    let length = r.length()?;
    s.last_id = StreamId::new(r.length()?, r.length()?);
    if t >= TYPE_STREAM_LISTPACKS_2 {
        let _first_id = (r.length()?, r.length()?);
        s.max_deleted_entry_id = StreamId::new(r.length()?, r.length()?);
        s.entries_added = r.length()?;
    } else {
        s.max_deleted_entry_id = StreamId::default();
        s.entries_added = length;
    }
    if length != s.entries.len() as u64 {
        return corrupt("stream length does not match its entries");
    }
    // entries_added counts every entry ever added, so it is at least the
    // current length; XINFO reports it as a signed 64-bit integer.
    if s.entries_added < length || s.entries_added > i64::MAX as u64 {
        return corrupt("stream entries_added inconsistent with length");
    }
    let ngroups = r.length()?;
    for _ in 0..ngroups {
        let name = r.bytes()?;
        let last_delivered_id = StreamId::new(r.length()?, r.length()?);
        let entries_read = if t >= TYPE_STREAM_LISTPACKS_2 {
            match r.length()? {
                u64::MAX => None,
                n => Some(n),
            }
        } else {
            estimate_entries_read(&s, last_delivered_id)
        };
        let mut pel = BTreeMap::new();
        for _ in 0..r.length()? {
            let id = raw_stream_id(r.take(16)?)?;
            let delivery_time_ms = r.ms_time()? as u64;
            let delivery_count = to_usize(r.length()?)?;
            let prev = pel.insert(
                id,
                StreamPelEntry {
                    consumer: Bytes::new(),
                    delivery_time_ms,
                    delivery_count,
                    nack_seq: 0,
                },
            );
            if prev.is_some() {
                return corrupt("duplicate stream PEL entry");
            }
        }
        let mut consumers: hashbrown::HashMap<Bytes, StreamConsumer> = Default::default();
        let mut claimed: hashbrown::HashSet<StreamId> = Default::default();
        for _ in 0..r.length()? {
            let cname = r.bytes()?;
            let seen_time_ms = r.ms_time()? as u64;
            let active_time_ms = if t >= TYPE_STREAM_LISTPACKS_3 {
                match r.ms_time()? {
                    -1 => None,
                    v => Some(v as u64),
                }
            } else {
                Some(seen_time_ms)
            };
            let mut cpel = BTreeMap::new();
            for _ in 0..r.length()? {
                let id = raw_stream_id(r.take(16)?)?;
                let pe = pel
                    .get_mut(&id)
                    .ok_or_else(|| RdbError::new("consumer PEL entry not in the group PEL"))?;
                if cpel.insert(id, pe.delivery_time_ms).is_some() {
                    return corrupt("duplicate stream consumer PEL entry");
                }
                if !claimed.insert(id) || (!pe.consumer.is_empty() && pe.consumer != cname) {
                    return corrupt("stream PEL entry owned by two consumers");
                }
                pe.consumer = cname.clone();
            }
            let consumer = StreamConsumer {
                name: cname.clone(),
                seen_time_ms,
                active_time_ms,
                pel: cpel,
            };
            if consumers.insert(cname, consumer).is_some() {
                return corrupt("duplicate stream consumer");
            }
        }
        // Rudis needs every pending entry to have an owner.
        pel.retain(|_, pe| !pe.consumer.is_empty());
        let group = StreamGroup {
            name: name.clone(),
            last_delivered_id,
            entries_read,
            consumers,
            pel,
            next_nack_seq: 0,
        };
        if s.groups.insert(name, group).is_some() {
            return corrupt("duplicate stream consumer group");
        }
    }
    s.rebuild_nodes();
    Ok(s)
}

/// Decodes a DUMP payload body: the type byte and value, with the 10-byte
/// version + CRC trailer already removed. The value must use up `body`.
pub fn decode_dump_body(body: &[u8], now_ms: u64) -> RdbResult<Decoded> {
    let mut r = Reader::new(body);
    let t = r.u8()?;
    let decoded = decode_value(t, &mut r, now_ms)?;
    if !r.is_empty() {
        return corrupt("trailing bytes after the DUMP value");
    }
    decoded.ok_or_else(|| RdbError::new("empty collection in DUMP payload"))
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Appends an RDB length.
pub fn write_len(out: &mut Vec<u8>, n: u64) {
    if n < 1 << 6 {
        out.push(n as u8);
    } else if n < 1 << 14 {
        out.push(0x40 | (n >> 8) as u8);
        out.push(n as u8);
    } else if n <= u32::MAX as u64 {
        out.push(0x80);
        out.extend_from_slice(&(n as u32).to_be_bytes());
    } else {
        out.push(0x81);
        out.extend_from_slice(&n.to_be_bytes());
    }
}

/// Appends `v` as an integer-encoded string if it fits in 32 bits.
fn write_int_encoded(out: &mut Vec<u8>, v: i64) -> bool {
    if let Ok(b) = i8::try_from(v) {
        out.push(0xC0);
        out.push(b as u8);
    } else if let Ok(h) = i16::try_from(v) {
        out.push(0xC1);
        out.extend_from_slice(&h.to_le_bytes());
    } else if let Ok(w) = i32::try_from(v) {
        out.push(0xC2);
        out.extend_from_slice(&w.to_le_bytes());
    } else {
        return false;
    }
    true
}

/// Appends a string without trying the integer encoding.
pub fn write_raw_string(out: &mut Vec<u8>, s: &[u8]) {
    write_len(out, s.len() as u64);
    out.extend_from_slice(s);
}

/// Appends a string, integer-encoded when it is a canonical integer that
/// fits in 32 bits (as Redis does).
pub fn write_string(out: &mut Vec<u8>, s: &[u8]) {
    if s.len() <= 11
        && let Some(v) = RudisTable::parse_i64_bytes(s)
        && write_int_encoded(out, v)
    {
        return;
    }
    write_raw_string(out, s);
}

fn write_i64_string(out: &mut Vec<u8>, v: i64) {
    if !write_int_encoded(out, v) {
        write_raw_string(out, &int_bytes(v));
    }
}

pub fn write_aux(out: &mut Vec<u8>, key: &[u8], val: &[u8]) {
    out.push(OP_AUX);
    write_string(out, key);
    write_string(out, val);
}

/// The replication history saved with a dataset (Redis's `repl-id` and
/// `repl-offset` AUX fields), written at the end of the file once the
/// whole dataset is known to match it.
pub fn write_repl_aux(out: &mut Vec<u8>, replid: &str, offset: u64, stream_db: usize) {
    write_aux(out, b"repl-stream-db", stream_db.to_string().as_bytes());
    write_aux(out, b"repl-id", replid.as_bytes());
    write_aux(out, b"repl-offset", offset.to_string().as_bytes());
}

thread_local! {
    /// `repl-id` / `repl-offset` of the last RDB loaded on this thread.
    static LOADED_REPL_INFO: std::cell::RefCell<(Option<String>, Option<u64>)> =
        const { std::cell::RefCell::new((None, None)) };
}

fn note_repl_aux(key: &[u8], val: &[u8]) {
    match key {
        b"repl-id" => LOADED_REPL_INFO.with(|i| {
            i.borrow_mut().0 = std::str::from_utf8(val).ok().map(str::to_string);
        }),
        b"repl-offset" => LOADED_REPL_INFO.with(|i| {
            i.borrow_mut().1 = std::str::from_utf8(val)
                .ok()
                .and_then(|v| v.parse::<i64>().ok())
                .and_then(|v| u64::try_from(v).ok());
        }),
        _ => {}
    }
}

thread_local! {
    /// Empty keys the loads on this thread skipped (see
    /// [`take_empty_keys_skipped`]).
    static EMPTY_KEYS_SKIPPED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Counts (and, for the first 10 on this thread, logs as Redis does) an
/// empty collection a load skipped.
fn note_empty_key_skipped(key: &[u8]) {
    let n = EMPTY_KEYS_SKIPPED.get();
    EMPTY_KEYS_SKIPPED.set(n + 1);
    if n < 10 {
        crate::log_notice!(
            "rdbLoadObject skipping empty key: {}",
            String::from_utf8_lossy(key)
        );
    }
}

/// Returns, and resets, how many empty keys the loads on this thread
/// skipped since the last call.
pub fn take_empty_keys_skipped() -> u64 {
    EMPTY_KEYS_SKIPPED.replace(0)
}

thread_local! {
    /// While recording (a startup load), the keys dropped as expired, with
    /// their database.
    static EXPIRED_ON_LOAD: std::cell::RefCell<Option<Vec<(usize, Vec<u8>)>>> =
        const { std::cell::RefCell::new(None) };
}

/// Starts (or stops) recording the keys loads on this thread drop because
/// they already expired.
pub fn record_expired_on_load(on: bool) {
    EXPIRED_ON_LOAD.with(|e| *e.borrow_mut() = on.then(Vec::new));
}

/// Stops recording and returns the keys recorded.
pub fn take_expired_on_load() -> Vec<(usize, Vec<u8>)> {
    EXPIRED_ON_LOAD.with(|e| e.borrow_mut().take().unwrap_or_default())
}

fn note_expired_on_load(db: usize, key: &[u8]) {
    EXPIRED_ON_LOAD.with(|e| {
        if let Some(keys) = e.borrow_mut().as_mut() {
            keys.push((db, key.to_vec()));
        }
    });
}

/// Takes the replication id and offset saved in the RDB last loaded on
/// this thread, if it had both; call before loading to forget a previous
/// file's.
pub fn take_loaded_repl_info() -> Option<(String, u64)> {
    let (id, off) = LOADED_REPL_INFO.with(|i| std::mem::take(&mut *i.borrow_mut()));
    Some((id?, off?))
}

/// Wraps Rudis legacy-format records in a [`EXT_AUX_KEY`] AUX field.
pub fn write_ext_aux(out: &mut Vec<u8>, records: &[u8]) {
    if !records.is_empty() {
        out.push(OP_AUX);
        write_raw_string(out, EXT_AUX_KEY);
        write_raw_string(out, records);
    }
}

/// The RDB file header: magic, AUX fields, function libraries and
/// `SELECTDB 0`. Records, then [`OP_EOF`] and the CRC64 follow.
pub fn write_file_header(out: &mut Vec<u8>, used_mem: u64) {
    out.extend_from_slice(format!("REDIS{:04}", RDB_VERSION).as_bytes());
    let ctime = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    write_aux(out, b"redis-ver", b"7.2.4");
    write_aux(out, b"redis-bits", b"64");
    write_aux(out, b"ctime", ctime.to_string().as_bytes());
    write_aux(out, b"used-mem", used_mem.to_string().as_bytes());
    write_aux(out, b"aof-base", b"0");
    write_aux(out, b"rudis-ver", env!("CARGO_PKG_VERSION").as_bytes());
    for code in crate::scripting::library_codes() {
        out.push(OP_FUNCTION2);
        write_raw_string(out, code.as_bytes());
    }
    out.push(OP_SELECTDB);
    write_len(out, 0);
}

pub fn write_selectdb(out: &mut Vec<u8>, dbid: usize) {
    out.push(OP_SELECTDB);
    write_len(out, dbid as u64);
}

pub fn write_resizedb(out: &mut Vec<u8>, db_size: u64, expires_size: u64) {
    out.push(OP_RESIZEDB);
    write_len(out, db_size);
    write_len(out, expires_size);
}

/// RDB type byte `val` is written with; `None` for tiered values, which the
/// caller must read back from the tier first.
pub fn value_type(val: &RudisValue) -> Option<u8> {
    match val {
        RudisValue::String(_) | RudisValue::Int(_) | RudisValue::HyperLogLog(_) => {
            Some(TYPE_STRING)
        }
        RudisValue::List(_) => Some(TYPE_LIST),
        RudisValue::Set(_) => Some(TYPE_SET),
        RudisValue::ZSet(_) => Some(TYPE_ZSET_2),
        RudisValue::SmallHash(_) | RudisValue::Hash(_) => Some(TYPE_HASH),
        RudisValue::Stream(_) => Some(TYPE_STREAM_LISTPACKS_3),
        RudisValue::Tiered(_) => None,
        RudisValue::Cooled(cv) => value_type(&cv.val),
    }
}

/// A Redis dense HyperLogLog string (cardinality cache marked stale).
pub fn hll_dense_string(regs: &[u8; 16384]) -> Vec<u8> {
    let mut s = Vec::with_capacity(crate::hll::HLL_DENSE_SIZE);
    s.extend_from_slice(b"HYLL");
    s.push(crate::hll::HLL_DENSE);
    s.extend_from_slice(&[0, 0, 0]);
    s.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0x80]);
    s.extend_from_slice(&crate::hll::hll_encode_dense(regs));
    s
}

/// Appends `val`'s payload (without the type byte).
pub fn write_value_payload(val: &RudisValue, out: &mut Vec<u8>) {
    match val {
        RudisValue::String(s) => write_string(out, &s.view()),
        RudisValue::Int(n) => write_i64_string(out, *n),
        RudisValue::HyperLogLog(regs) => write_raw_string(out, &hll_dense_string(regs)),
        RudisValue::List(l) => {
            write_len(out, l.len() as u64);
            for item in l.iter() {
                write_string(out, item);
            }
        }
        RudisValue::Set(s) => {
            write_len(out, s.len() as u64);
            for item in s.iter() {
                write_string(out, item);
            }
        }
        RudisValue::ZSet(z) => {
            write_len(out, z.len() as u64);
            z.for_each(|m, score| {
                write_string(out, m);
                out.extend_from_slice(&score.to_le_bytes());
            });
        }
        RudisValue::SmallHash(pairs) => {
            write_len(out, pairs.len() as u64);
            for (f, v) in pairs.iter() {
                write_string(out, f);
                write_string(out, v);
            }
        }
        RudisValue::Hash(h) => {
            write_len(out, h.len() as u64);
            for (f, v) in h.iter() {
                write_string(out, f);
                write_string(out, v);
            }
        }
        RudisValue::Stream(s) => write_stream(s, out),
        RudisValue::Tiered(_) => {}
        RudisValue::Cooled(cv) => write_value_payload(&cv.val, out),
    }
}

/// Appends one key record: optional `EXPIRETIME_MS`, type, key, value.
/// Returns false (writing nothing) for a tiered value.
pub fn write_record(
    out: &mut Vec<u8>,
    key: &[u8],
    val: &RudisValue,
    expire_unix_ms: Option<u64>,
) -> bool {
    let Some(t) = value_type(val) else {
        return false;
    };
    if let Some(ms) = expire_unix_ms {
        out.push(OP_EXPIRETIME_MS);
        out.extend_from_slice(&ms.to_le_bytes());
    }
    out.push(t);
    write_string(out, key);
    write_value_payload(val, out);
    true
}

/// Appends DUMP's trailer: RDB version and CRC64 of everything before it.
fn seal_dump(out: &mut Vec<u8>) {
    out.extend_from_slice(&RDB_VERSION.to_le_bytes());
    let crc = crate::table::crc64(out);
    out.extend_from_slice(&crc.to_le_bytes());
}

/// The DUMP payload of `val`. Streams carrying IDMP or XNACK state, which
/// Redis has no encoding for, are dumped in Rudis's legacy format so that
/// cross-shard moves (which go through DUMP/RESTORE) keep it.
pub fn dump_value(val: &RudisValue) -> Option<Vec<u8>> {
    let val = match val {
        RudisValue::Cooled(cv) => &cv.val,
        v => v,
    };
    if let RudisValue::Stream(s) = val
        && stream_has_extras(s)
    {
        let mut out = Vec::new();
        RudisTable::serialize_val_payload(val, &mut out);
        RudisTable::seal_dump_payload(&mut out);
        return Some(out);
    }
    let t = value_type(val)?;
    let mut out = Vec::new();
    out.push(t);
    write_value_payload(val, &mut out);
    seal_dump(&mut out);
    Some(out)
}

/// The DUMP payload of a hash with field TTLs (`ttls`: field -> deadline),
/// as Redis 7.4 writes it: RDB_TYPE_HASH_METADATA, i.e. the earliest
/// deadline, then each field as (TTL relative to it + 1, or 0 for none,
/// field, value). Fields whose TTL has passed are left out. `None` for a
/// value that is not a hash.
pub fn dump_hash_with_ttls(
    val: &RudisValue,
    ttls: &hashbrown::HashMap<Bytes, std::time::Instant>,
) -> Option<Vec<u8>> {
    let val = match val {
        RudisValue::Cooled(cv) => &cv.val,
        v => v,
    };
    let now = std::time::Instant::now();
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let deadline_ms = |f: &[u8]| {
        ttls.get(f)
            .map(|&at| crate::table::instant_to_unix_ms(at, now, now_unix))
    };
    let pairs: Vec<(&[u8], &[u8])> = match val {
        RudisValue::SmallHash(pairs) => pairs.iter().collect(),
        RudisValue::Hash(h) => h.iter().collect(),
        _ => return None,
    };
    let now_ms = now_unix.as_millis() as u64;
    let fields: Vec<(&[u8], &[u8], Option<u64>)> = pairs
        .into_iter()
        .map(|(f, v)| (f, v, deadline_ms(f)))
        .filter(|&(_, _, at)| !at.is_some_and(|at| at <= now_ms))
        .collect();
    let min = fields.iter().filter_map(|f| f.2).min().unwrap_or(0);
    let mut out = vec![TYPE_HASH_METADATA];
    out.extend_from_slice(&(min as i64).to_le_bytes());
    write_len(&mut out, fields.len() as u64);
    for (f, v, at) in fields {
        write_len(&mut out, at.map_or(0, |at| at - min + 1));
        write_string(&mut out, f);
        write_string(&mut out, v);
    }
    seal_dump(&mut out);
    Some(out)
}

/// A listpack under construction.
struct LpWriter {
    buf: Vec<u8>,
    count: usize,
}

impl LpWriter {
    fn new() -> Self {
        LpWriter {
            buf: vec![0; 6],
            count: 0,
        }
    }

    fn backlen(&mut self, l: usize) {
        let l = l as u64;
        match lp_backlen_size(l as usize) {
            1 => self.buf.push(l as u8),
            2 => self
                .buf
                .extend_from_slice(&[(l >> 7) as u8, ((l & 127) | 128) as u8]),
            3 => self.buf.extend_from_slice(&[
                (l >> 14) as u8,
                (((l >> 7) & 127) | 128) as u8,
                ((l & 127) | 128) as u8,
            ]),
            4 => self.buf.extend_from_slice(&[
                (l >> 21) as u8,
                (((l >> 14) & 127) | 128) as u8,
                (((l >> 7) & 127) | 128) as u8,
                ((l & 127) | 128) as u8,
            ]),
            _ => self.buf.extend_from_slice(&[
                (l >> 28) as u8,
                (((l >> 21) & 127) | 128) as u8,
                (((l >> 14) & 127) | 128) as u8,
                (((l >> 7) & 127) | 128) as u8,
                ((l & 127) | 128) as u8,
            ]),
        }
    }

    fn int(&mut self, v: i64) {
        let start = self.buf.len();
        if (0..=127).contains(&v) {
            self.buf.push(v as u8);
        } else if (-4096..=4095).contains(&v) {
            let u = (v as u64) & 0x1FFF;
            self.buf.push(0xC0 | (u >> 8) as u8);
            self.buf.push(u as u8);
        } else if let Ok(h) = i16::try_from(v) {
            self.buf.push(0xF1);
            self.buf.extend_from_slice(&h.to_le_bytes());
        } else if (-(1 << 23)..(1 << 23)).contains(&v) {
            self.buf.push(0xF2);
            self.buf.extend_from_slice(&(v as i32).to_le_bytes()[..3]);
        } else if let Ok(w) = i32::try_from(v) {
            self.buf.push(0xF3);
            self.buf.extend_from_slice(&w.to_le_bytes());
        } else {
            self.buf.push(0xF4);
            self.buf.extend_from_slice(&v.to_le_bytes());
        }
        let len = self.buf.len() - start;
        self.backlen(len);
        self.count += 1;
    }

    fn str(&mut self, s: &[u8]) {
        let start = self.buf.len();
        let n = s.len();
        if n < 64 {
            self.buf.push(0x80 | n as u8);
        } else if n < 4096 {
            self.buf.push(0xE0 | (n >> 8) as u8);
            self.buf.push(n as u8);
        } else {
            self.buf.push(0xF0);
            self.buf.extend_from_slice(&(n as u32).to_le_bytes());
        }
        self.buf.extend_from_slice(s);
        let len = self.buf.len() - start;
        self.backlen(len);
        self.count += 1;
    }

    /// A string element, integer-encoded when it is a canonical integer.
    fn bytes(&mut self, s: &[u8]) {
        match RudisTable::parse_i64_bytes(s) {
            Some(v) => self.int(v),
            None => self.str(s),
        }
    }

    fn finish(mut self) -> Vec<u8> {
        self.buf.push(0xFF);
        let total = self.buf.len() as u32;
        self.buf[0..4].copy_from_slice(&total.to_le_bytes());
        let n = self.count.min(u16::MAX as usize) as u16;
        self.buf[4..6].copy_from_slice(&n.to_le_bytes());
        self.buf
    }
}

fn raw_id(id: StreamId) -> [u8; 16] {
    let mut raw = [0u8; 16];
    raw[..8].copy_from_slice(&id.ms.to_be_bytes());
    raw[8..].copy_from_slice(&id.seq.to_be_bytes());
    raw
}

type StreamEntryRef<'a> = (&'a StreamId, &'a Vec<(Bytes, Bytes)>);

/// One stream radix-tree node: master entry and delta-encoded entries.
fn stream_node_listpack(master: StreamId, entries: &[StreamEntryRef<'_>]) -> Vec<u8> {
    let master_fields = entries[0].1;
    let mut lp = LpWriter::new();
    lp.int(entries.len() as i64);
    lp.int(0);
    lp.int(master_fields.len() as i64);
    for (f, _) in master_fields {
        lp.bytes(f);
    }
    lp.int(0);
    for (id, fields) in entries {
        let same = fields.len() == master_fields.len()
            && fields
                .iter()
                .zip(master_fields.iter())
                .all(|((f, _), (mf, _))| f == mf);
        lp.int(if same { STREAM_ITEM_FLAG_SAMEFIELDS } else { 0 });
        lp.int(id.ms.wrapping_sub(master.ms) as i64);
        lp.int(id.seq.wrapping_sub(master.seq) as i64);
        if same {
            for (_, v) in *fields {
                lp.bytes(v);
            }
            lp.int(fields.len() as i64 + 3);
        } else {
            lp.int(fields.len() as i64);
            for (f, v) in *fields {
                lp.bytes(f);
                lp.bytes(v);
            }
            lp.int(fields.len() as i64 * 2 + 4);
        }
    }
    lp.finish()
}

fn write_stream(s: &RudisStream, out: &mut Vec<u8>) {
    let mut nodes: Vec<(StreamId, Vec<u8>)> = Vec::new();
    let mut batch: Vec<StreamEntryRef<'_>> = Vec::with_capacity(STREAM_NODE_MAX_ENTRIES);
    let mut batch_bytes = 0;
    for entry in &s.entries {
        batch_bytes += entry
            .1
            .iter()
            .map(|(f, v)| f.len() + v.len() + 4)
            .sum::<usize>()
            + 6;
        batch.push(entry);
        if batch.len() >= STREAM_NODE_MAX_ENTRIES || batch_bytes >= STREAM_NODE_MAX_BYTES {
            let master = *batch[0].0;
            nodes.push((master, stream_node_listpack(master, &batch)));
            batch.clear();
            batch_bytes = 0;
        }
    }
    if !batch.is_empty() {
        let master = *batch[0].0;
        nodes.push((master, stream_node_listpack(master, &batch)));
    }
    write_len(out, nodes.len() as u64);
    for (master, lp) in &nodes {
        write_raw_string(out, &raw_id(*master));
        write_raw_string(out, lp);
    }
    write_len(out, s.entries.len() as u64);
    write_len(out, s.last_id.ms);
    write_len(out, s.last_id.seq);
    let first = s.entries.keys().next().copied().unwrap_or_default();
    write_len(out, first.ms);
    write_len(out, first.seq);
    write_len(out, s.max_deleted_entry_id.ms);
    write_len(out, s.max_deleted_entry_id.seq);
    write_len(out, s.entries_added);

    // Groups in name order, like Valkey's radix tree.
    let mut groups: Vec<&StreamGroup> = s.groups.values().collect();
    groups.sort_by(|a, b| a.name.cmp(&b.name));
    write_len(out, groups.len() as u64);
    for g in groups {
        write_raw_string(out, &g.name);
        write_len(out, g.last_delivered_id.ms);
        write_len(out, g.last_delivered_id.seq);
        write_len(out, g.entries_read.unwrap_or(u64::MAX));
        write_len(out, g.pel.len() as u64);
        for (id, pe) in &g.pel {
            out.extend_from_slice(&raw_id(*id));
            out.extend_from_slice(&pe.delivery_time_ms.to_le_bytes());
            write_len(out, pe.delivery_count as u64);
        }
        let mut consumers: Vec<&StreamConsumer> = g.consumers.values().collect();
        consumers.sort_by(|a, b| a.name.cmp(&b.name));
        write_len(out, consumers.len() as u64);
        for c in consumers {
            write_raw_string(out, &c.name);
            out.extend_from_slice(&c.seen_time_ms.to_le_bytes());
            let active = c.active_time_ms.map_or(-1i64, |v| v as i64);
            out.extend_from_slice(&active.to_le_bytes());
            // Only entries the group PEL assigns to this consumer: Redis
            // rejects anything else.
            let owned: Vec<&StreamId> = c
                .pel
                .keys()
                .filter(|id| g.pel.get(id).is_some_and(|pe| pe.consumer == c.name))
                .collect();
            write_len(out, owned.len() as u64);
            for id in owned {
                out.extend_from_slice(&raw_id(*id));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Rudis stream extras (IDMP / XNACK state)
// ---------------------------------------------------------------------------

/// Whether `s` has state the Redis stream encoding cannot carry.
pub fn stream_has_extras(s: &RudisStream) -> bool {
    s.idmp_duration.is_some()
        || s.idmp_maxsize.is_some()
        || !s.idmp_producers.is_empty()
        || s.iids_added != 0
        || s.iids_duplicates != 0
        || s.groups.values().any(|g| g.next_nack_seq != 0)
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn put_opt_u64(out: &mut Vec<u8>, v: Option<u64>) {
    match v {
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        None => out.push(0),
    }
}

/// Appends a legacy-format record (`[u32 key len][key][19][payload]`) with
/// `s`'s IDMP / XNACK state, for a [`EXT_AUX_KEY`] field.
pub fn encode_stream_extras(key: &[u8], s: &RudisStream, out: &mut Vec<u8>) {
    put_bytes(out, key);
    out.push(EXT_TYPE_STREAM_EXTRAS_V2);
    put_opt_u64(out, s.idmp_duration);
    put_opt_u64(out, s.idmp_maxsize.map(|v| v as u64));
    out.extend_from_slice(&(s.idmp_producers.len() as u32).to_le_bytes());
    for (pid, prod) in &s.idmp_producers {
        put_bytes(out, pid);
        let iids: Vec<(&Bytes, &(StreamId, u64))> = prod
            .order
            .iter()
            .filter_map(|iid| prod.iids.get(iid).map(|v| (iid, v)))
            .collect();
        out.extend_from_slice(&(iids.len() as u32).to_le_bytes());
        for (iid, (sid, added_at)) in iids {
            put_bytes(out, iid);
            out.extend_from_slice(&sid.ms.to_le_bytes());
            out.extend_from_slice(&sid.seq.to_le_bytes());
            out.extend_from_slice(&added_at.to_le_bytes());
        }
    }
    out.extend_from_slice(&s.iids_added.to_le_bytes());
    out.extend_from_slice(&s.iids_duplicates.to_le_bytes());
    let groups: Vec<&StreamGroup> = s.groups.values().filter(|g| g.next_nack_seq != 0).collect();
    out.extend_from_slice(&(groups.len() as u32).to_le_bytes());
    for g in groups {
        put_bytes(out, &g.name);
        out.extend_from_slice(&g.next_nack_seq.to_le_bytes());
        let nacked: Vec<(&StreamId, &StreamPelEntry)> =
            g.pel.iter().filter(|(_, pe)| pe.nack_seq != 0).collect();
        out.extend_from_slice(&(nacked.len() as u32).to_le_bytes());
        for (id, pe) in nacked {
            out.extend_from_slice(&id.ms.to_le_bytes());
            out.extend_from_slice(&id.seq.to_le_bytes());
            out.extend_from_slice(&pe.nack_seq.to_le_bytes());
            out.extend_from_slice(&pe.delivery_time_ms.to_le_bytes());
            out.extend_from_slice(&(pe.delivery_count as u64).to_le_bytes());
        }
    }
}

/// A little-endian cursor for the legacy-format extras payload.
struct LeCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> LeCursor<'a> {
    fn u8(&mut self) -> RdbResult<u8> {
        let b = *self.data.get(self.pos).ok_or_else(truncated)?;
        self.pos += 1;
        Ok(b)
    }

    fn u32(&mut self) -> RdbResult<u32> {
        let v = le_u32(self.data, self.pos)?;
        self.pos += 4;
        Ok(v)
    }

    fn u64(&mut self) -> RdbResult<u64> {
        let v = le_u64(self.data, self.pos)?;
        self.pos += 8;
        Ok(v)
    }

    fn bytes(&mut self) -> RdbResult<Bytes> {
        let n = self.u32()? as usize;
        let b = slice(self.data, self.pos, n)?;
        self.pos += n;
        Ok(Bytes::copy_from_slice(b))
    }

    fn opt_u64(&mut self) -> RdbResult<Option<u64>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            _ => corrupt("invalid option tag"),
        }
    }
}

/// Parses a stream-extras payload (after the type byte: version 2 when
/// `v2`), applying it to `stream` when given. Returns the bytes used.
pub fn apply_stream_extras(
    data: &[u8],
    stream: Option<&mut RudisStream>,
    v2: bool,
) -> RdbResult<usize> {
    let mut c = LeCursor { data, pos: 0 };
    let duration = c.opt_u64()?;
    let maxsize = c.opt_u64()?;
    let mut producers: hashbrown::HashMap<Bytes, crate::table::IdmpProducer> = Default::default();
    for _ in 0..c.u32()? {
        let pid = c.bytes()?;
        let mut prod = crate::table::IdmpProducer::new();
        for _ in 0..c.u32()? {
            let iid = c.bytes()?;
            let sid = StreamId::new(c.u64()?, c.u64()?);
            let added_at = c.u64()?;
            prod.order.push_back(iid.clone());
            prod.iids.insert(iid, (sid, added_at));
        }
        producers.insert(pid, prod);
    }
    let iids_added = c.u64()?;
    let iids_duplicates = c.u64()?;
    let mut nacks = Vec::new();
    for _ in 0..c.u32()? {
        let name = c.bytes()?;
        let next_nack_seq = c.u64()?;
        let mut seqs = Vec::new();
        for _ in 0..c.u32()? {
            let id = StreamId::new(c.u64()?, c.u64()?);
            let seq = c.u64()?;
            let delivery = if v2 {
                Some((c.u64()?, to_usize(c.u64()?)?))
            } else {
                None
            };
            seqs.push((id, seq, delivery));
        }
        nacks.push((name, next_nack_seq, seqs));
    }
    if let Some(s) = stream {
        s.idmp_duration = duration;
        s.idmp_maxsize = maxsize.map(|v| v as usize);
        s.idmp_producers = producers;
        s.iids_added = iids_added;
        s.iids_duplicates = iids_duplicates;
        for (name, next, seqs) in nacks {
            if let Some(g) = s.groups.get_mut(&name) {
                g.next_nack_seq = next;
                for (id, seq, delivery) in seqs {
                    if let Some(pe) = g.pel.get_mut(&id) {
                        pe.nack_seq = seq;
                    } else if let Some((delivery_time_ms, delivery_count)) = delivery {
                        // Dropped by the Redis-format decoder (no owner).
                        g.pel.insert(
                            id,
                            StreamPelEntry {
                                consumer: Bytes::new(),
                                delivery_time_ms,
                                delivery_count,
                                nack_seq: seq,
                            },
                        );
                    }
                }
            }
        }
    }
    Ok(c.pos)
}

// ---------------------------------------------------------------------------
// Loading files and record streams into a shard
// ---------------------------------------------------------------------------

/// How [`crate::table::load_rdb_bytes`] should treat a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    /// Redis format only.
    Redis,
    /// `REDIS0011` followed directly by `SELECTDB 0`: written either by an
    /// older Rudis (legacy format) or without AUX fields (Redis format).
    Ambiguous,
}

/// Parses the `REDISnnnn` header, returning the RDB version.
pub fn header_version(data: &[u8]) -> RdbResult<u32> {
    if data.len() < 9 || !data.starts_with(b"REDIS") {
        return corrupt("invalid RDB magic header");
    }
    let digits = &data[5..9];
    if !digits.iter().all(u8::is_ascii_digit) {
        return corrupt("invalid RDB version");
    }
    Ok(digits
        .iter()
        .fold(0u32, |acc, &d| acc * 10 + (d - b'0') as u32))
}

pub fn classify(data: &[u8]) -> FileKind {
    if data.starts_with(b"REDIS0011") && data.get(9..11) == Some(&[OP_SELECTDB, 0][..]) {
        FileKind::Ambiguous
    } else {
        FileKind::Redis
    }
}

/// Where loaded keys go.
struct LoadCtx<'a> {
    db: &'a mut crate::shard::ShardDb,
    /// `(shard_id, num_shards)`: keep only this shard's keys. `None` keeps
    /// everything (a single shard's own chunk).
    shard: Option<(usize, usize)>,
    /// Ambiguous files: also reject empty keys and empty collections, which
    /// Rudis never writes and a legacy file misread as Redis format yields.
    strict: bool,
    load_functions: bool,
    now_ms: u64,
    /// One moment as an `Instant` and as wall-clock time, sampled together
    /// when the load starts: loaded deadlines (absolute Unix ms) convert
    /// against it, so a key loaded a minute into a long load keeps its
    /// deadline rather than gaining that minute.
    anchor: (Instant, Duration),
    count: usize,
    /// Keep keys and hash fields whose deadline already passed, with that
    /// deadline: an AOF's RDB preamble, where (as in Redis) nothing expires
    /// during the load, so later commands in the AOF (a PERSIST...) still
    /// find them.
    keep_expired: bool,
    /// The database the records being read belong to (the last SELECTDB).
    dbid: u64,
    /// Key records [`load_records`] may still read before it returns
    /// `Ok(false)` so an asynchronous load can yield ([`load_file_async`]);
    /// `usize::MAX` for the blocking loads.
    budget: usize,
    /// An asynchronous load: `key-load-delay` ends the step (the caller
    /// sleeps without blocking the thread) instead of sleeping here.
    yields: bool,
    /// Function libraries to load, collected here instead of being loaded
    /// at once when set (an asynchronous load installs them on success).
    staged_functions: Option<Vec<String>>,
}

impl LoadCtx<'_> {
    fn owns(&self, key: &[u8]) -> bool {
        match self.shard {
            Some((sid, n)) => crate::router::target_shard(key, n) == sid,
            None => true,
        }
    }

    fn insert(&mut self, key: &[u8], decoded: Decoded, expire_ms: Option<i64>) {
        // A deadline already passed stays passed (not now).
        let (now, now_unix) = self.anchor;
        let at = |ms: u64| crate::table::unix_ms_to_instant(ms, now, now_unix);
        let expire_at = expire_ms.map(|ms| at(ms.max(0) as u64));
        let at_field = at;
        self.db.table.insert_entry(crate::table::RudisEntry::new(
            crate::compact::CompactKey::new(key),
            decoded.value,
            crate::table::Expiry::from(expire_at),
        ));
        if !decoded.field_expires.is_empty() {
            let key = Bytes::copy_from_slice(key);
            let map = self.db.table.hash_field_expires.entry(key).or_default();
            for (f, at) in decoded.field_expires {
                map.insert(f, at_field(at));
            }
        }
        self.count += 1;
    }
}

pub static LAST_RDB_REPL_STREAM_DB: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

static SKIP_UNSUPPORTED_MODULES: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether RDB loading skips unsupported `TYPE_MODULE_2` keys and
/// `OP_MODULE_AUX` records instead of aborting (`CONFIG SET rdb-skip-unsupported-modules`).
pub fn rdb_skip_unsupported_modules() -> bool {
    SKIP_UNSUPPORTED_MODULES.load(atomic::Ordering::Relaxed)
}

pub fn set_rdb_skip_unsupported_modules(enabled: bool) {
    SKIP_UNSUPPORTED_MODULES.store(enabled, atomic::Ordering::Relaxed);
}

#[inline]
pub fn last_rdb_repl_stream_db() -> usize {
    LAST_RDB_REPL_STREAM_DB.load(atomic::Ordering::Relaxed)
}

/// Reads records until `OP_EOF` (returning true) or, when `chunk` is set,
/// the end of the input (returning false). It also returns false between
/// two records once `ctx.budget` key records were read; called again, it
/// carries on from there.
fn load_records(r: &mut Reader<'_>, ctx: &mut LoadCtx<'_>, chunk: bool) -> RdbResult<bool> {
    let key_load_delay = crate::connection::key_load_delay_us();
    let max_dbs = crate::config::databases_count();
    let mut expire_ms: Option<i64> = None;
    let mut dbid = ctx.dbid;
    if (dbid as usize) < max_dbs {
        ctx.db.select_db(dbid as usize);
    }
    loop {
        if chunk && r.is_empty() {
            return Ok(false);
        }
        if ctx.budget == 0 && expire_ms.is_none() {
            ctx.dbid = dbid;
            return Ok(false);
        }
        let t = r.u8()?;
        match t {
            OP_EOF => return Ok(true),
            OP_EXPIRETIME_MS => expire_ms = Some(r.ms_time()?),
            OP_EXPIRETIME => {
                expire_ms = Some(i32::from_le_bytes(r.array()?) as i64 * 1000);
            }
            OP_FREQ => {
                r.u8()?;
            }
            OP_IDLE => {
                r.length()?;
            }
            OP_SELECTDB => {
                dbid = r.length()?;
                if (dbid as usize) < max_dbs {
                    ctx.db.select_db(dbid as usize);
                }
            }
            OP_RESIZEDB => {
                let db_size = r.length()?;
                let expires_size = r.length()?;
                if ctx.load_functions {
                    let k_cap = if db_size == 0 {
                        0
                    } else {
                        db_size
                            .checked_next_power_of_two()
                            .unwrap_or(u64::MAX)
                            .max(4)
                    };
                    let e_cap = if expires_size == 0 {
                        0
                    } else {
                        expires_size
                            .checked_next_power_of_two()
                            .unwrap_or(u64::MAX)
                            .max(4)
                    };
                    crate::log_verbose!("DB {} resized: {} keys ({} expires)", dbid, k_cap, e_cap);
                }
            }
            OP_SLOT_INFO => {
                r.length()?;
                r.length()?;
                r.length()?;
            }
            OP_AUX => {
                let k = r.string()?;
                let v = r.string()?;
                note_repl_aux(&k, &v);
                if k.as_ref() == EXT_AUX_KEY {
                    if (dbid as usize) >= max_dbs {
                        return Err(RdbError::new(format!(
                            "the RDB has keys in database {dbid}; rudis is configured with {max_dbs} databases"
                        )));
                    }
                    let (sid, n) = ctx.shard.unwrap_or((0, 1));
                    ctx.count += crate::table::load_legacy_ext(&v, ctx.db, sid, n)
                        .map_err(|e| RdbError::new(format!("invalid rudis-ext record: {e}")))?;
                } else if k.as_ref() == b"repl-stream-db"
                    && let Ok(s) = std::str::from_utf8(&v)
                    && let Ok(d) = s.parse::<usize>()
                    && d < max_dbs
                {
                    LAST_RDB_REPL_STREAM_DB.store(d, atomic::Ordering::Relaxed);
                }
            }
            OP_MODULE_AUX => {
                if rdb_skip_unsupported_modules() {
                    let module_id = skip_module_2(r)?;
                    crate::log_warning!(
                        "RDB load: skipped unsupported Redis module AUX data (module_id={module_id:#x})"
                    );
                } else {
                    return Err(RdbError::new(
                        "the RDB contains Redis module auxiliary data, which rudis cannot load",
                    ));
                }
            }
            OP_FUNCTION2 => {
                let code = r.string()?;
                if ctx.load_functions {
                    match std::str::from_utf8(&code) {
                        Ok(code) if ctx.staged_functions.is_some() => {
                            if let Some(staged) = ctx.staged_functions.as_mut() {
                                staged.push(code.to_string());
                            }
                        }
                        Ok(code) => {
                            if let Err(e) = crate::scripting::load_function(code, true) {
                                tracing::warn!("RDB load: skipping function library: {e}");
                            }
                        }
                        Err(_) => tracing::warn!("RDB load: skipping non-UTF-8 function library"),
                    }
                }
            }
            OP_FUNCTION_PRE_GA => {
                // Redis 7.0 release candidates: name, engine, optional
                // description, code. Redis itself refuses these; skip.
                r.skip_string()?;
                r.skip_string()?;
                if r.length()? != 0 {
                    r.skip_string()?;
                }
                r.skip_string()?;
                tracing::warn!("RDB load: skipped a pre-GA (Redis 7.0 RC) function library");
            }
            _ => {
                let key = r.string()?;
                ctx.budget = ctx.budget.saturating_sub(1);
                if (dbid as usize) >= max_dbs {
                    return Err(RdbError::new(format!(
                        "the RDB has keys in database {dbid}; rudis is configured with {max_dbs} databases"
                    )));
                }
                if ctx.strict && key.is_empty() {
                    return corrupt("empty key name");
                }
                let exp = expire_ms.take();
                let expired = !ctx.keep_expired && exp.is_some_and(|ms| ms <= ctx.now_ms as i64);
                if expired && ctx.owns(&key) {
                    note_expired_on_load(dbid as usize, &key);
                }
                if t == TYPE_MODULE_2 && rdb_skip_unsupported_modules() {
                    let module_id = skip_module_2(r)?;
                    if ctx.owns(&key) {
                        crate::log_warning!(
                            "RDB load: skipped unsupported Redis module key '{}' (module_id={module_id:#x})",
                            String::from_utf8_lossy(&key)
                        );
                    }
                    continue;
                }
                if !ctx.owns(&key) || (expired && !ctx.strict) {
                    skip_value(t, r)?;
                    continue;
                }
                let decode_now = if ctx.keep_expired { 0 } else { ctx.now_ms };
                match decode_value(t, r, decode_now)? {
                    Some(d) if !expired => {
                        ctx.insert(&key, d, exp);
                        if key_load_delay > 0 {
                            if ctx.yields {
                                ctx.budget = 0;
                            } else {
                                std::thread::sleep(Duration::from_micros(key_load_delay));
                            }
                        }
                    }
                    Some(_) => {}
                    None if ctx.strict => return corrupt("empty collection"),
                    // A hash whose fields all expired: dropped, not empty.
                    None if matches!(
                        t,
                        TYPE_HASH_METADATA
                            | TYPE_HASH_METADATA_PRE_GA
                            | TYPE_HASH_LISTPACK_EX
                            | TYPE_HASH_LISTPACK_EX_PRE_GA
                    ) => {}
                    // Old Redis versions could save empty collections
                    // (redis#8453); like Redis, skip them instead of
                    // refusing the file.
                    None => note_empty_key_skipped(&key),
                }
            }
        }
    }
}

/// Loads a Redis-format RDB file into `db`, keeping the keys of shard
/// `shard_id` of `num_shards`. Returns the number of keys loaded.
pub fn load_file(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
    strict: bool,
) -> RdbResult<usize> {
    load_file_with_crc(data, db, shard_id, num_shards, strict, true)
}

/// Like [`load_file`], skipping the trailing CRC64 verification when the
/// caller already verified it (e.g. incrementally while spooling a full sync).
pub fn load_file_with_crc(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
    strict: bool,
    verify_crc: bool,
) -> RdbResult<usize> {
    let ver = header_version(data)?;
    if ver == 0 || ver > MAX_RDB_VERSION {
        return Err(RdbError::new(format!(
            "unsupported RDB version {ver} (rudis reads versions 1 to {MAX_RDB_VERSION})"
        )));
    }
    let body_end = if ver >= 5 {
        if data.len() < 9 + 1 + 8 {
            return Err(truncated());
        }
        let end = data.len() - 8;
        if verify_crc {
            let expected = le_u64(data, end)?;
            if expected != 0 && expected != crate::table::crc64(&data[..end]) {
                return corrupt("RDB CRC error: CRC64 checksum mismatch in RDB file");
            }
        }
        end
    } else {
        data.len()
    };
    if shard_id == 0 {
        LAST_RDB_REPL_STREAM_DB.store(0, atomic::Ordering::Relaxed);
    }
    let mut r = Reader::new(&data[9..body_end]);
    let mut ctx = LoadCtx {
        db,
        shard: Some((shard_id, num_shards)),
        strict,
        load_functions: shard_id == 0,
        now_ms: unix_ms_now(),
        anchor: crate::clock::now_pair(),
        count: 0,
        keep_expired: false,
        dbid: 0,
        budget: usize::MAX,
        yields: false,
        staged_functions: None,
    };
    let res = load_records(&mut r, &mut ctx, false).map_err(|e| {
        RdbError::new(format!(
            "RDB parse error at offset {}: {e}",
            9 + r.position()
        ))
    });
    ctx.db.select_db(0);
    res?;
    if !r.is_empty() {
        return Err(RdbError::new(format!(
            "RDB parse error at offset {}: data after the EOF marker",
            9 + r.position()
        )));
    }
    Ok(ctx.count)
}

/// Key records an asynchronous load reads between two yields.
const ASYNC_LOAD_STEP_KEYS: usize = 128;
/// Bytes an asynchronous load checksums between two yields.
const ASYNC_CRC_STEP: usize = 1 << 20;

/// [`load_file`] (not strict) for a replica's asynchronous full-sync load
/// into a dataset clients don't see yet: the checksum and the records are
/// processed in steps, yielding to the shard's other tasks (its clients,
/// served from the live dataset) between them, and `key-load-delay` sleeps
/// without blocking the thread. Function libraries are returned rather
/// than loaded, for the caller to install if every shard's load succeeds.
pub async fn load_file_async(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
) -> RdbResult<(usize, Vec<String>)> {
    load_file_async_with_crc(data, db, shard_id, num_shards, true).await
}

/// Like [`load_file_async`], skipping the per-shard CRC64 pass when the caller
/// already verified the RDB checksum during transfer.
pub async fn load_file_async_with_crc(
    data: &[u8],
    db: &mut crate::shard::ShardDb,
    shard_id: usize,
    num_shards: usize,
    verify_crc: bool,
) -> RdbResult<(usize, Vec<String>)> {
    let ver = header_version(data)?;
    if ver == 0 || ver > MAX_RDB_VERSION {
        return Err(RdbError::new(format!(
            "unsupported RDB version {ver} (rudis reads versions 1 to {MAX_RDB_VERSION})"
        )));
    }
    let body_end = if ver >= 5 {
        if data.len() < 9 + 1 + 8 {
            return Err(truncated());
        }
        let end = data.len() - 8;
        if verify_crc {
            let expected = le_u64(data, end)?;
            if expected != 0 {
                let mut crc = 0;
                for piece in data[..end].chunks(ASYNC_CRC_STEP) {
                    crc = crate::table::crc64_update(crc, piece);
                    crate::mailbox::yield_now().await;
                }
                if crc != expected {
                    return corrupt("RDB CRC error: CRC64 checksum mismatch in RDB file");
                }
            }
        }
        end
    } else {
        data.len()
    };
    if shard_id == 0 {
        LAST_RDB_REPL_STREAM_DB.store(0, atomic::Ordering::Relaxed);
    }
    let key_load_delay = crate::connection::key_load_delay_us();
    let mut r = Reader::new(&data[9..body_end]);
    let mut ctx = LoadCtx {
        db,
        shard: Some((shard_id, num_shards)),
        strict: false,
        load_functions: shard_id == 0,
        now_ms: unix_ms_now(),
        anchor: crate::clock::now_pair(),
        count: 0,
        keep_expired: false,
        dbid: 0,
        budget: 0,
        yields: true,
        staged_functions: Some(Vec::new()),
    };
    let res = loop {
        ctx.budget = ASYNC_LOAD_STEP_KEYS;
        match load_records(&mut r, &mut ctx, false) {
            Ok(true) => break Ok(()),
            Ok(false) if key_load_delay > 0 => {
                monoio::time::sleep(Duration::from_micros(key_load_delay)).await;
            }
            Ok(false) => crate::mailbox::yield_now().await,
            Err(e) => {
                break Err(RdbError::new(format!(
                    "RDB parse error at offset {}: {e}",
                    9 + r.position()
                )));
            }
        }
    };
    ctx.db.select_db(0);
    res?;
    if !r.is_empty() {
        return Err(RdbError::new(format!(
            "RDB parse error at offset {}: data after the EOF marker",
            9 + r.position()
        )));
    }
    Ok((ctx.count, ctx.staged_functions.take().unwrap_or_default()))
}

/// Loads a header-less record stream (`ShardDb::save_rdb_chunk`'s output)
/// into `db`, keeping every key.
pub fn load_chunk(data: &[u8], db: &mut crate::shard::ShardDb) -> RdbResult<usize> {
    let mut r = Reader::new(data);
    let mut ctx = LoadCtx {
        db,
        shard: None,
        strict: false,
        load_functions: false,
        now_ms: unix_ms_now(),
        anchor: crate::clock::now_pair(),
        count: 0,
        keep_expired: false,
        dbid: 0,
        budget: usize::MAX,
        yields: false,
        staged_functions: None,
    };
    let res = load_records(&mut r, &mut ctx, true);
    ctx.db.select_db(0);
    res?;
    Ok(ctx.count)
}

/// Result of feeding a TCP chunk into [`StreamingRdbDemuxer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDemuxStatus {
    /// Need more bytes from the TCP stream.
    NeedMore,
    /// `OP_EOF` and (for RDB v5+) CRC64 checksum verified cleanly.
    Done,
    /// Stream uses a legacy Rudis extension (`EXT_AUX_KEY`) or pre-v5 format;
    /// caller should fall back to buffered full-RDB loading.
    FallbackRequired,
}

/// Incremental, zero-decompression RDB stream demultiplexer.
///
/// As TCP chunks arrive from a Valkey/Redis/Rudis primary, this demuxer slices
/// complete RDB key-value records on the fly without decompressing LZF payloads,
/// computes the incremental CRC64 checksum, and appends each raw record directly
/// into the owning shard's chunk buffer (`out_chunks[target_shard(key)]`).
/// Each shard can then decompress and insert its own keys in parallel while the
/// primary is still streaming the rest of the RDB.
pub struct StreamingRdbDemuxer {
    buf: Vec<u8>,
    pos: usize,
    header_parsed: bool,
    rdb_ver: u32,
    crc: u64,
    current_db: usize,
    shard_db: Vec<usize>,
    pending_prefix: Vec<u8>,
    staged_functions: Vec<String>,
}

impl StreamingRdbDemuxer {
    pub fn new(num_shards: usize) -> Self {
        Self {
            buf: Vec::with_capacity(256 * 1024),
            pos: 0,
            header_parsed: false,
            rdb_ver: 0,
            crc: 0,
            current_db: 0,
            shard_db: vec![0; num_shards.max(1)],
            pending_prefix: Vec::with_capacity(16),
            staged_functions: Vec::new(),
        }
    }

    pub fn take_staged_functions(&mut self) -> Vec<String> {
        std::mem::take(&mut self.staged_functions)
    }

    /// Feeds newly arrived TCP bytes into the demuxer, appending raw shard-owned
    /// RDB record bytes into `out_chunks[shard_id]`.
    pub fn feed(
        &mut self,
        incoming: &[u8],
        out_chunks: &mut [Vec<u8>],
    ) -> RdbResult<StreamDemuxStatus> {
        if !incoming.is_empty() {
            self.buf.extend_from_slice(incoming);
        }
        let num_shards = out_chunks.len().max(1);

        if !self.header_parsed {
            if self.buf.len() - self.pos < 9 {
                return Ok(StreamDemuxStatus::NeedMore);
            }
            let hdr = &self.buf[self.pos..self.pos + 9];
            let ver = header_version(hdr)?;
            if !(5..=MAX_RDB_VERSION).contains(&ver) {
                return Ok(StreamDemuxStatus::FallbackRequired);
            }
            self.rdb_ver = ver;
            self.crc = crate::table::crc64_update(0, hdr);
            self.pos += 9;
            self.header_parsed = true;
            LAST_RDB_REPL_STREAM_DB.store(0, atomic::Ordering::Relaxed);
        }

        let max_dbs = crate::config::databases_count();
        while self.pos < self.buf.len() {
            let step_start = self.pos;
            let slice_rem = &self.buf[step_start..];
            let mut r = Reader::new(slice_rem);
            let op = match r.u8() {
                Ok(b) => b,
                Err(_) => break,
            };

            let step_res: RdbResult<Option<StreamDemuxStatus>> = match op {
                OP_EOF => {
                    if slice_rem.len() < 1 + 8 {
                        Err(truncated())
                    } else {
                        let crc_with_eof = crate::table::crc64_update(self.crc, &[OP_EOF]);
                        let expected = le_u64(slice_rem, 1)?;
                        if expected != 0 && expected != crc_with_eof {
                            return corrupt(
                                "RDB CRC error: CRC64 checksum mismatch in streaming RDB",
                            );
                        }
                        self.crc = crc_with_eof;
                        self.pos = step_start + 9;
                        return Ok(StreamDemuxStatus::Done);
                    }
                }
                OP_SELECTDB => match r.length() {
                    Ok(dbid) => {
                        let d = dbid as usize;
                        if d >= max_dbs {
                            return Err(RdbError::new(format!(
                                "the RDB has keys in database {d}; rudis is configured with {max_dbs} databases"
                            )));
                        }
                        self.current_db = d;
                        Ok(None)
                    }
                    Err(e) => Err(e),
                },
                OP_RESIZEDB => r.length().and_then(|_| r.length()).map(|_| None),
                OP_SLOT_INFO => r
                    .length()
                    .and_then(|_| r.length())
                    .and_then(|_| r.length())
                    .map(|_| None),
                OP_AUX => match r.string().and_then(|k| r.string().map(|v| (k, v))) {
                    Ok((k, v)) => {
                        note_repl_aux(&k, &v);
                        if k.as_ref() == EXT_AUX_KEY {
                            return Ok(StreamDemuxStatus::FallbackRequired);
                        }
                        if k.as_ref() == b"repl-stream-db"
                            && let Ok(s) = std::str::from_utf8(&v)
                            && let Ok(d) = s.parse::<usize>()
                            && d < max_dbs
                        {
                            LAST_RDB_REPL_STREAM_DB.store(d, atomic::Ordering::Relaxed);
                        }
                        Ok(None)
                    }
                    Err(e) => Err(e),
                },
                OP_MODULE_AUX => {
                    if rdb_skip_unsupported_modules() {
                        match skip_module_2(&mut r) {
                            Ok(module_id) => {
                                crate::log_warning!(
                                    "Streaming RDB load: skipped unsupported Redis module AUX data (module_id={module_id:#x})"
                                );
                                Ok(None)
                            }
                            Err(e) => Err(e),
                        }
                    } else {
                        return Err(RdbError::new(
                            "the RDB contains Redis module auxiliary data, which rudis cannot load",
                        ));
                    }
                }
                OP_FUNCTION2 => match r.string() {
                    Ok(code) => {
                        if let Ok(s) = std::str::from_utf8(&code) {
                            self.staged_functions.push(s.to_string());
                        }
                        Ok(None)
                    }
                    Err(e) => Err(e),
                },
                OP_FREQ => r.u8().map(|_| None),
                OP_IDLE => r.length().map(|_| None),
                OP_EXPIRETIME => match r.take(4) {
                    Ok(_) => {
                        let consumed = r.position();
                        self.pending_prefix.clear();
                        self.pending_prefix
                            .extend_from_slice(&slice_rem[..consumed]);
                        Ok(None)
                    }
                    Err(e) => Err(e),
                },
                OP_EXPIRETIME_MS => match r.take(8) {
                    Ok(_) => {
                        let consumed = r.position();
                        self.pending_prefix.clear();
                        self.pending_prefix
                            .extend_from_slice(&slice_rem[..consumed]);
                        Ok(None)
                    }
                    Err(e) => Err(e),
                },
                t => match r.string() {
                    Ok(key) if t == TYPE_MODULE_2 && rdb_skip_unsupported_modules() => {
                        match skip_module_2(&mut r) {
                            Ok(module_id) => {
                                self.pending_prefix.clear();
                                crate::log_warning!(
                                    "Streaming RDB load: skipped unsupported Redis module key '{}' (module_id={module_id:#x})",
                                    String::from_utf8_lossy(&key)
                                );
                                Ok(None)
                            }
                            Err(e) => Err(e),
                        }
                    }
                    Ok(key) => match skip_value(t, &mut r) {
                        Ok(()) => {
                            let consumed = r.position();
                            let sid = crate::router::target_shard(&key, num_shards);
                            let dst = &mut out_chunks[sid];
                            if (dst.is_empty() && self.current_db != 0)
                                || self.shard_db[sid] != self.current_db
                            {
                                write_selectdb(dst, self.current_db);
                                self.shard_db[sid] = self.current_db;
                            }
                            if !self.pending_prefix.is_empty() {
                                dst.extend_from_slice(&self.pending_prefix);
                                self.pending_prefix.clear();
                            }
                            dst.extend_from_slice(&slice_rem[..consumed]);
                            Ok(None)
                        }
                        Err(e) => Err(e),
                    },
                    Err(e) => Err(e),
                },
            };

            match step_res {
                Ok(Some(status)) => return Ok(status),
                Ok(None) => {
                    let consumed = r.position();
                    self.crc = crate::table::crc64_update(self.crc, &slice_rem[..consumed]);
                    self.pos = step_start + consumed;
                }
                Err(e) if e.message() == "unexpected end of data" => {
                    // Incomplete record at end of current TCP buffer; wait for more bytes.
                    break;
                }
                Err(e) => return Err(e),
            }
        }

        // Compact consumed prefix to keep buffer memory bounded.
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        } else if self.pos >= 64 * 1024 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }

        Ok(StreamDemuxStatus::NeedMore)
    }
}

/// Loads an RDB preamble from the start of `data` (a pure RDB file or a
/// hybrid RDB-preamble + RESP-tail AOF file) into `db`, keeping every key,
/// and returns `(preamble_byte_len, keys_loaded)`.
pub fn load_rdb_preamble(data: &[u8], db: &mut crate::shard::ShardDb) -> RdbResult<(usize, usize)> {
    let ver = header_version(data)?;
    if ver == 0 || ver > MAX_RDB_VERSION {
        return Err(RdbError::new(format!(
            "unsupported RDB version {ver} (rudis reads versions 1 to {MAX_RDB_VERSION})"
        )));
    }
    if ver >= 5 && data.len() < 9 + 1 + 8 {
        return Err(truncated());
    }
    let strict = matches!(classify(data), FileKind::Ambiguous);
    // The legacy fallback below must flush `db` to discard a partial
    // Redis-format parse, so it is only safe when `db` held nothing before
    // this load; otherwise pre-existing keys would be wiped.
    let db_was_empty = db.keyspace_stats_by_db().is_empty();
    let mut r = Reader::new(&data[9..]);
    let mut ctx = LoadCtx {
        db,
        shard: None,
        strict,
        load_functions: true,
        now_ms: unix_ms_now(),
        anchor: crate::clock::now_pair(),
        count: 0,
        keep_expired: true,
        dbid: 0,
        budget: usize::MAX,
        yields: false,
        staged_functions: None,
    };
    let res = load_records(&mut r, &mut ctx, false);
    ctx.db.select_db(0);
    if let Err(redis_err) = res {
        if strict
            && db_was_empty
            && let Some((end_pos, count)) = crate::table::try_load_legacy_rdb_preamble(data, ctx.db)
        {
            return Ok((end_pos, count));
        }
        return Err(RdbError::new(format!(
            "RDB parse error at offset {}: {redis_err}",
            9 + r.position()
        )));
    }
    let eof_end = 9 + r.position();
    let end_pos = if ver >= 5 {
        if data.len() < eof_end + 8 {
            return Err(truncated());
        }
        let expected = le_u64(data, eof_end)?;
        if expected != 0 && expected != crate::table::crc64(&data[..eof_end]) {
            return corrupt("RDB CRC error: CRC64 checksum mismatch in RDB file");
        }
        eof_end + 8
    } else {
        eof_end
    };
    Ok((end_pos, ctx.count))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lp_of(f: impl FnOnce(&mut LpWriter)) -> Vec<u8> {
        let mut w = LpWriter::new();
        f(&mut w);
        w.finish()
    }

    fn lp_vals(lp: &[u8]) -> Vec<Elem<'_>> {
        listpack_elems(lp).unwrap()
    }

    #[test]
    fn length_encodings_round_trip() {
        for n in [
            0u64,
            1,
            63,
            64,
            16383,
            16384,
            u32::MAX as u64,
            u32::MAX as u64 + 1,
            u64::MAX,
        ] {
            let mut out = Vec::new();
            write_len(&mut out, n);
            let mut r = Reader::new(&out);
            assert_eq!(r.length().unwrap(), n);
            assert!(r.is_empty());
        }
        // 14-bit lengths are big endian.
        assert_eq!(Reader::new(&[0x41, 0x02]).length().unwrap(), 0x102);
        assert!(Reader::new(&[0x82]).length().is_err());
        assert!(Reader::new(&[0x80, 0, 0]).length().is_err());
    }

    #[test]
    fn string_encodings() {
        assert_eq!(&*Reader::new(&[0xC0, 0xFF]).string().unwrap(), b"-1");
        assert_eq!(
            &*Reader::new(&[0xC1, 0x39, 0x30]).string().unwrap(),
            b"12345"
        );
        assert_eq!(
            &*Reader::new(&[0xC2, 0x00, 0xCA, 0x9A, 0x3B])
                .string()
                .unwrap(),
            b"1000000000"
        );
        assert!(Reader::new(&[0xC4]).string().is_err());
        for s in [
            &b""[..],
            b"0",
            b"-128",
            b"127",
            b"32767",
            b"-32769",
            b"2147483647",
            b"2147483648",
            b"007",
            b"-0",
            b"hello",
        ] {
            let mut out = Vec::new();
            write_string(&mut out, s);
            let mut r = Reader::new(&out);
            assert_eq!(&*r.string().unwrap(), s);
            assert!(r.is_empty());
            let mut r = Reader::new(&out);
            r.skip_string().unwrap();
            assert!(r.is_empty());
        }
        let mut out = Vec::new();
        write_string(&mut out, b"100");
        assert_eq!(out, [0xC0, 100]);
    }

    #[test]
    fn lzf_decoding() {
        // Literal "a", then a back reference of 9 bytes at distance 1.
        let c = [0x00, b'a', 0xE0, 0x00, 0x00];
        assert_eq!(lzf_decompress(&c, 10).unwrap(), b"aaaaaaaaaa");
        assert!(lzf_decompress(&c, 11).is_err());
        assert!(lzf_decompress(&c, 9).is_err());
        // Back reference before the start of the output.
        assert!(lzf_decompress(&[0x20, 0x05], 3).is_err());
        // Truncated literal.
        assert!(lzf_decompress(&[0x05, b'a'], 6).is_err());
        // Absurd claimed length is rejected before allocating.
        assert!(lzf_decompress(&c, usize::MAX / 2).is_err());
        // Through the string reader: 0xC3 clen ulen data.
        let mut enc = vec![0xC3, 5, 10];
        enc.extend_from_slice(&c);
        let mut r = Reader::new(&enc);
        assert_eq!(&*r.string().unwrap(), b"aaaaaaaaaa");
        let mut r = Reader::new(&enc);
        r.skip_string().unwrap();
        assert!(r.is_empty());
    }

    fn ziplist(entries: &[&[u8]]) -> Vec<u8> {
        // Entries are pre-encoded (encoding + data); prevlen is filled in.
        let mut body = Vec::new();
        let (mut prev, mut last) = (0usize, 0usize);
        for e in entries {
            let start = body.len();
            last = start;
            if prev < 254 {
                body.push(prev as u8);
            } else {
                body.push(254);
                body.extend_from_slice(&(prev as u32).to_le_bytes());
            }
            body.extend_from_slice(e);
            prev = body.len() - start;
        }
        let mut zl = Vec::new();
        let total = 10 + body.len() + 1;
        zl.extend_from_slice(&(total as u32).to_le_bytes());
        // zltail: offset of the last entry.
        zl.extend_from_slice(&((10 + last) as u32).to_le_bytes());
        zl.extend_from_slice(&(entries.len() as u16).to_le_bytes());
        zl.extend_from_slice(&body);
        zl.push(0xFF);
        zl
    }

    /// Damaged ziplists and listpacks are refused, as Redis's integrity
    /// checks refuse them, instead of decoding to garbage.
    #[test]
    fn damaged_ziplists_and_listpacks_are_refused() {
        let good = ziplist(&[b"\x01a", b"\x01b", b"\x01c"]);
        assert_eq!(ziplist_elems(&good).unwrap().len(), 3);
        let err = |zl: &[u8]| ziplist_elems(zl).unwrap_err().to_string();
        // Entry count (zllen) off by one.
        let mut zl = good.clone();
        zl[8] = 2;
        assert!(err(&zl).contains("count"), "{}", err(&zl));
        // zltail not at the last entry.
        let mut zl = good.clone();
        zl[4] = 10;
        assert!(err(&zl).contains("tail"), "{}", err(&zl));
        // The second entry's prevlen (byte 13) doesn't match the first (3).
        let mut zl = good.clone();
        zl[13] = 9;
        assert!(err(&zl).contains("prevlen"), "{}", err(&zl));
        // An unknown count (0xFFFF) is allowed, as in Redis.
        let mut zl = good.clone();
        zl[8] = 0xFF;
        zl[9] = 0xFF;
        assert_eq!(ziplist_elems(&zl).unwrap().len(), 3);

        let lp = lp_of(|w| {
            w.str(b"x");
            w.str(&[b'y'; 200]);
            w.int(7);
        });
        assert_eq!(lp_vals(&lp).len(), 3);
        let lp_err = |lp: &[u8]| listpack_elems(lp).unwrap_err().to_string();
        let mut bad = lp.clone();
        bad[4] = 2;
        assert!(lp_err(&bad).contains("count"), "{}", lp_err(&bad));
        // The first entry ("x": 2 bytes) has a 1-byte backlen of 2 at 6 + 2.
        let mut bad = lp.clone();
        bad[8] = 3;
        assert!(lp_err(&bad).contains("backlen"), "{}", lp_err(&bad));
        for (len, enc) in [(5usize, vec![5u8]), (200, vec![1, 200 & 0x7F | 0x80])] {
            assert_eq!(lp_decode_backlen(&enc), Some(len));
        }
        assert_eq!(lp_decode_backlen(&[0x81]), None);

        // A quicklist node with no entries.
        let mut body = vec![TYPE_LIST_QUICKLIST_2];
        write_len(&mut body, 1);
        write_len(&mut body, QUICKLIST_NODE_PLAIN);
        write_raw_string(&mut body, b"");
        assert!(decode_dump_body(&body, 0).is_err());
    }

    /// Hash field TTLs beyond EB_EXPIRE_TIME_MAX, or out of the order
    /// Redis writes them in, are refused.
    #[test]
    fn hash_field_ttls_are_validated() {
        let body = |lp: &[u8]| {
            let mut body = vec![TYPE_HASH_LISTPACK_EX];
            body.extend_from_slice(&1i64.to_le_bytes());
            write_raw_string(&mut body, lp);
            body
        };
        let decode = |lp: &[u8]| decode_dump_body(&body(lp), 0).map(|d| d.field_expires.len());
        let ordered = lp_of(|w| {
            for (f, ttl) in [(b"a", 100i64), (b"b", 200), (b"c", 0)] {
                w.str(f);
                w.str(b"v");
                w.int(ttl);
            }
        });
        assert_eq!(decode(&ordered).unwrap(), 2);
        let unordered = lp_of(|w| {
            for (f, ttl) in [(b"a", 200i64), (b"b", 100)] {
                w.str(f);
                w.str(b"v");
                w.int(ttl);
            }
        });
        assert!(decode(&unordered).is_err());
        let ttl_after_none = lp_of(|w| {
            for (f, ttl) in [(b"a", 0i64), (b"b", 100)] {
                w.str(f);
                w.str(b"v");
                w.int(ttl);
            }
        });
        assert!(decode(&ttl_after_none).is_err());
        let too_far = lp_of(|w| {
            w.str(b"a");
            w.str(b"v");
            w.int(1 << 48);
        });
        assert!(decode(&too_far).is_err());
    }

    #[test]
    fn ziplist_decoding() {
        let mut long = vec![0x41, 0x2C];
        long.extend(std::iter::repeat_n(b'x', 300));
        let zl = ziplist(&[
            b"\x03abc",
            &[0xF1],
            &[0xFD],
            &[0xFE, 0x80],
            &[0xC0, 0x00, 0x80],
            &[0xF0, 0xFF, 0xFF, 0x7F],
            &[0xD0, 0x00, 0x00, 0x00, 0x80],
            &[0xE0, 1, 0, 0, 0, 0, 0, 0, 0],
            &long,
        ]);
        let got = ziplist_elems(&zl).unwrap();
        assert_eq!(got[0], Elem::Str(b"abc"));
        assert_eq!(got[1], Elem::Int(0));
        assert_eq!(got[2], Elem::Int(12));
        assert_eq!(got[3], Elem::Int(-128));
        assert_eq!(got[4], Elem::Int(-32768));
        assert_eq!(got[5], Elem::Int(8388607));
        assert_eq!(got[6], Elem::Int(i32::MIN as i64));
        assert_eq!(got[7], Elem::Int(1));
        assert_eq!(got[8], Elem::Str(&[b'x'; 300]));
        // Header length mismatch, missing end marker, truncation.
        let mut bad = zl.clone();
        bad[0] ^= 1;
        assert!(ziplist_elems(&bad).is_err());
        let mut bad = zl.clone();
        let last = bad.len() - 1;
        bad[last] = 0;
        assert!(ziplist_elems(&bad).is_err());
        assert!(ziplist_elems(&zl[..zl.len() - 3]).is_err());
        assert!(ziplist_elems(&ziplist(&[b"\x09abc"])).is_err());
    }

    #[test]
    fn listpack_round_trip() {
        let ints = [
            0i64,
            127,
            128,
            -1,
            4095,
            -4096,
            4096,
            32767,
            -32768,
            40000,
            8388607,
            -8388608,
            8388608,
            i32::MAX as i64,
            i32::MIN as i64,
            i64::MAX,
            i64::MIN,
        ];
        let long = vec![b'y'; 5000];
        let mid = vec![b'z'; 100];
        let lp = lp_of(|w| {
            for &v in &ints {
                w.int(v);
            }
            w.str(b"");
            w.str(b"hello");
            w.str(&mid);
            w.str(&long);
        });
        assert_eq!(le_u16(&lp, 4).unwrap() as usize, ints.len() + 4);
        let got = lp_vals(&lp);
        for (i, &v) in ints.iter().enumerate() {
            assert_eq!(got[i], Elem::Int(v), "int {v}");
        }
        assert_eq!(got[ints.len()], Elem::Str(b""));
        assert_eq!(got[ints.len() + 1], Elem::Str(b"hello"));
        assert_eq!(got[ints.len() + 2], Elem::Str(&mid));
        assert_eq!(got[ints.len() + 3], Elem::Str(&long));
        assert!(listpack_elems(&lp[..lp.len() - 1]).is_err());
        let mut bad = lp.clone();
        bad[6] = 0xF7;
        assert!(listpack_elems(&bad).is_err());
        // Strings that look like integers are stored as integers.
        let lp = lp_of(|w| w.bytes(b"42"));
        assert_eq!(lp_vals(&lp), vec![Elem::Int(42)]);
    }

    #[test]
    fn intset_and_zipmap_decoding() {
        let mut is = Vec::new();
        is.extend_from_slice(&4u32.to_le_bytes());
        is.extend_from_slice(&2u32.to_le_bytes());
        is.extend_from_slice(&(-5i32).to_le_bytes());
        is.extend_from_slice(&100000i32.to_le_bytes());
        let mut got = Vec::new();
        intset_for_each(&is, |v| {
            got.push(v);
            Ok(())
        })
        .unwrap();
        assert_eq!(got, vec![-5, 100000]);
        assert!(intset_for_each(&is[..is.len() - 1], |_| Ok(())).is_err());
        let mut bad = is.clone();
        bad[0] = 3;
        assert!(intset_for_each(&bad, |_| Ok(())).is_err());

        // zmlen, "a" -> "1" (1 free byte), "bb" -> "", end.
        let zm = [2, 1, b'a', 1, 1, b'1', 0, 2, b'b', b'b', 0, 0, 0xFF];
        let pairs = zipmap_pairs(&zm).unwrap();
        assert_eq!(
            pairs,
            vec![
                (Bytes::from_static(b"a"), Bytes::from_static(b"1")),
                (Bytes::from_static(b"bb"), Bytes::new()),
            ]
        );
        assert!(zipmap_pairs(&zm[..zm.len() - 1]).is_err());
        // The same "a" key with its length in the 5-byte form: refused.
        let zm = [1, 254, 1, 0, 0, 0, b'a', 1, 0, b'1', 0xFF];
        assert!(zipmap_pairs(&zm).is_err());
    }

    fn round_trip(val: &RudisValue) -> RudisValue {
        let dump = dump_value(val).unwrap();
        let n = dump.len();
        assert_eq!(u16::from_le_bytes([dump[n - 10], dump[n - 9]]), RDB_VERSION);
        assert_eq!(
            u64::from_le_bytes(dump[n - 8..].try_into().unwrap()),
            crate::table::crc64(&dump[..n - 8])
        );
        decode_dump_body(&dump[..n - 10], 0).unwrap().value
    }

    #[test]
    fn writer_round_trips_every_type() {
        let s = RudisValue::String(CompactStr::new(b"hello world"));
        assert_eq!(round_trip(&s), s);
        for n in [0i64, -7, 70000, i64::MAX, i64::MIN] {
            assert_eq!(round_trip(&RudisValue::Int(n)), RudisValue::Int(n));
        }
        let list: VecDeque<Bytes> = (0..300).map(|i| Bytes::from(format!("e{i}"))).collect();
        let l = RudisValue::List(Box::new(
            list.into_iter().collect::<crate::packedlist::PackedList>(),
        ));
        assert_eq!(round_trip(&l), l);

        let mut set = RudisSet::new();
        for i in 0..100 {
            set.insert(Bytes::from(format!("m{i}")));
        }
        match round_trip(&RudisValue::Set(Box::new(set.clone()))) {
            RudisValue::Set(got) => {
                assert_eq!(got.len(), 100);
                assert!(set.iter().all(|m| got.contains(m)));
            }
            other => panic!("{other:?}"),
        }

        let mut z = RudisZSet::new();
        z.insert(1.5, Bytes::from_static(b"a"));
        z.insert(f64::INFINITY, Bytes::from_static(b"b"));
        z.insert(-0.25, Bytes::from_static(b"c"));
        match round_trip(&RudisValue::ZSet(Box::new(z.clone()))) {
            RudisValue::ZSet(got) => assert_eq!(got.to_vec(), z.to_vec()),
            other => panic!("{other:?}"),
        }

        let pairs: Vec<(Bytes, Bytes)> = (0..10)
            .map(|i| (Bytes::from(format!("f{i}")), Bytes::from(format!("{i}"))))
            .collect();
        let h = RudisValue::SmallHash(crate::smallhash::SmallHash::from(pairs));
        assert_eq!(round_trip(&h), h);
        let mut big = RudisHashMap::default();
        for i in 0..200 {
            big.insert(format!("f{i}").as_bytes(), format!("v{i}").as_bytes());
        }
        let h = RudisValue::Hash(Box::new(big));
        assert_eq!(round_trip(&h), h);

        // A HyperLogLog comes back as the dense HYLL string Redis uses.
        let mut regs = Box::new([0u8; 16384]);
        regs[5] = 3;
        regs[16383] = 50;
        match round_trip(&RudisValue::HyperLogLog(regs.clone())) {
            RudisValue::String(s) => {
                let s = s.view().to_vec();
                assert_eq!(s.len(), crate::hll::HLL_DENSE_SIZE);
                assert_eq!(crate::hll::hll_decode_registers(&s).unwrap(), *regs);
            }
            other => panic!("{other:?}"),
        }
    }

    fn sample_stream() -> RudisStream {
        let mut s = RudisStream::new();
        for i in 0..250u64 {
            let fields = if i % 7 == 0 {
                vec![(Bytes::from_static(b"other"), Bytes::from(format!("{i}")))]
            } else {
                vec![
                    (Bytes::from_static(b"name"), Bytes::from(format!("n{i}"))),
                    (
                        Bytes::from_static(b"n"),
                        Bytes::from(format!("{}", i * 1000)),
                    ),
                ]
            };
            s.entries.insert(StreamId::new(1000 + i / 3, i % 3), fields);
        }
        s.last_id = StreamId::new(2000, 5);
        s.entries_added = 300;
        s.max_deleted_entry_id = StreamId::new(1500, 1);
        let mut g = StreamGroup {
            name: Bytes::from_static(b"g1"),
            last_delivered_id: StreamId::new(1010, 0),
            entries_read: Some(31),
            consumers: Default::default(),
            pel: BTreeMap::new(),
            next_nack_seq: 0,
        };
        let mut c = StreamConsumer {
            name: Bytes::from_static(b"alice"),
            seen_time_ms: 1_700_000_000_000,
            active_time_ms: None,
            pel: BTreeMap::new(),
        };
        for id in [StreamId::new(1000, 1), StreamId::new(1003, 2)] {
            g.pel.insert(
                id,
                StreamPelEntry {
                    consumer: c.name.clone(),
                    delivery_time_ms: 1_700_000_000_123,
                    delivery_count: 4,
                    nack_seq: 0,
                },
            );
            c.pel.insert(id, 1_700_000_000_123);
        }
        g.consumers.insert(c.name.clone(), c);
        s.groups.insert(g.name.clone(), g);
        s.groups.insert(
            Bytes::from_static(b"g0"),
            StreamGroup {
                name: Bytes::from_static(b"g0"),
                last_delivered_id: StreamId::default(),
                entries_read: None,
                consumers: Default::default(),
                pel: BTreeMap::new(),
                next_nack_seq: 0,
            },
        );
        s.rebuild_nodes();
        s
    }

    #[test]
    fn stream_round_trip() {
        let s = sample_stream();
        match round_trip(&RudisValue::Stream(Box::new(s.clone()))) {
            RudisValue::Stream(got) => assert_eq!(*got, s),
            other => panic!("{other:?}"),
        }
        let empty = RudisStream::new();
        match round_trip(&RudisValue::Stream(Box::new(empty.clone()))) {
            RudisValue::Stream(got) => assert_eq!(*got, empty),
            other => panic!("{other:?}"),
        }
    }

    /// The legacy-format record types share one byte space with the value
    /// types (0-6) and module types (7-14): a reused byte made the loader
    /// read one kind of record as another.
    #[test]
    fn ext_record_types_are_distinct() {
        let mut types = vec![
            EXT_TYPE_STREAM_EXTRAS,
            EXT_TYPE_STREAM_EXTRAS_V2,
            EXT_TYPE_SEARCH_INDEX,
        ];
        types.extend(AI_NATIVE_RECORD_TYPES);
        for (i, a) in types.iter().enumerate() {
            assert!(*a > 14, "type {a} collides with a value or module type");
            for b in &types[i + 1..] {
                assert_ne!(a, b, "two record types share byte {a}");
            }
        }
    }

    #[test]
    fn stream_extras_round_trip_and_legacy_dump() {
        let mut s = sample_stream();
        s.idmp_duration = Some(500);
        s.idmp_maxsize = Some(12);
        s.iids_added = 3;
        s.iids_duplicates = 1;
        let mut prod = crate::table::IdmpProducer::new();
        prod.order.push_back(Bytes::from_static(b"iid1"));
        prod.iids.insert(
            Bytes::from_static(b"iid1"),
            (StreamId::new(1000, 1), 1_700_000_000_000),
        );
        s.idmp_producers.insert(Bytes::from_static(b"p1"), prod);
        let g = s.groups.get_mut(&b"g1"[..]).unwrap();
        g.next_nack_seq = 2;
        // A NACKed entry, as XNACK leaves it: no owner.
        let nacked = StreamId::new(1003, 2);
        let pe = g.pel.get_mut(&nacked).unwrap();
        pe.nack_seq = 2;
        pe.consumer = Bytes::new();
        for c in g.consumers.values_mut() {
            c.pel.remove(&nacked);
        }
        assert!(stream_has_extras(&s));

        let mut rec = Vec::new();
        encode_stream_extras(b"k", &s, &mut rec);
        assert_eq!(&rec[..4], &1u32.to_le_bytes());
        assert_eq!(rec[5], EXT_TYPE_STREAM_EXTRAS_V2);
        let payload = &rec[6..];
        let mut plain = s.clone();
        plain.idmp_duration = None;
        plain.idmp_maxsize = None;
        plain.iids_added = 0;
        plain.iids_duplicates = 0;
        plain.idmp_producers.clear();
        let g = plain.groups.get_mut(&b"g1"[..]).unwrap();
        g.next_nack_seq = 0;
        g.pel.get_mut(&StreamId::new(1003, 2)).unwrap().nack_seq = 0;
        assert!(!stream_has_extras(&plain));
        // The Redis-format decoder drops pending entries without an owner
        // (the NACKed ones): the record puts them back.
        plain
            .groups
            .get_mut(&b"g1"[..])
            .unwrap()
            .pel
            .retain(|_, pe| pe.nack_seq == 0);
        let used = apply_stream_extras(payload, Some(&mut plain), true).unwrap();
        assert_eq!(used, payload.len());
        assert_eq!(plain, s);
        for cut in 0..payload.len() {
            assert!(apply_stream_extras(&payload[..cut], None, true).is_err());
        }

        // Such a stream is dumped in the legacy format (version 10).
        let dump = dump_value(&RudisValue::Stream(Box::new(s))).unwrap();
        let n = dump.len();
        assert_eq!(u16::from_le_bytes([dump[n - 10], dump[n - 9]]), 10);
        assert_eq!(dump[0], 6);
    }

    #[test]
    fn redis_hfe_types_decode() {
        let now = 1_000_000u64;
        // RDB_TYPE_HASH_METADATA: min expire, then (ttl delta, field, value).
        let mut body = vec![TYPE_HASH_METADATA];
        body.extend_from_slice(&(now as i64 + 5000).to_le_bytes());
        write_len(&mut body, 3);
        write_len(&mut body, 0);
        write_string(&mut body, b"keep");
        write_string(&mut body, b"v1");
        write_len(&mut body, 1);
        write_string(&mut body, b"ttl");
        write_string(&mut body, b"v2");
        write_len(&mut body, 101);
        write_string(&mut body, b"ttl2");
        write_string(&mut body, b"v3");
        let d = decode_dump_body(&body, now).unwrap();
        assert_eq!(
            d.field_expires,
            vec![
                (Bytes::from_static(b"ttl"), now + 5000),
                (Bytes::from_static(b"ttl2"), now + 5100)
            ]
        );
        match d.value {
            RudisValue::SmallHash(p) => assert_eq!(p.len(), 3),
            other => panic!("{other:?}"),
        }
        // Expired fields are dropped.
        let d = decode_dump_body(&body, now + 5050).unwrap();
        assert_eq!(d.field_expires.len(), 1);

        // RDB_TYPE_HASH_LISTPACK_EX: min expire, listpack of triplets.
        // As Redis orders them: by ascending TTL, fields without one last.
        let lp = lp_of(|w| {
            w.str(b"gone");
            w.str(b"3");
            w.int(now as i64 - 10);
            w.str(b"b");
            w.str(b"2");
            w.int(now as i64 + 10);
            w.str(b"a");
            w.str(b"1");
            w.int(0);
        });
        let mut body = vec![TYPE_HASH_LISTPACK_EX];
        body.extend_from_slice(&(now as i64 + 10).to_le_bytes());
        write_raw_string(&mut body, &lp);
        let d = decode_dump_body(&body, now).unwrap();
        assert_eq!(d.field_expires, vec![(Bytes::from_static(b"b"), now + 10)]);
        match d.value {
            RudisValue::SmallHash(p) => assert_eq!(p.len(), 2),
            other => panic!("{other:?}"),
        }
        // The pre-GA variant has no min expire, and absolute TTLs.
        let mut body = vec![TYPE_HASH_LISTPACK_EX_PRE_GA];
        write_raw_string(&mut body, &lp);
        assert_eq!(decode_dump_body(&body, now).unwrap().field_expires.len(), 1);
    }

    #[test]
    fn compact_types_decode() {
        // Hash listpack, zset listpack, set listpack, quicklist 2.
        let lp = lp_of(|w| {
            w.str(b"f");
            w.int(7);
        });
        let mut body = vec![TYPE_HASH_LISTPACK];
        write_raw_string(&mut body, &lp);
        assert_eq!(
            decode_dump_body(&body, 0).unwrap().value,
            RudisValue::SmallHash(crate::smallhash::SmallHash::from(vec![(
                Bytes::from_static(b"f"),
                Bytes::from_static(b"7")
            )]))
        );
        let zlp = lp_of(|w| {
            w.str(b"m");
            w.str(b"1.5");
            w.str(b"n");
            w.int(-3);
        });
        let mut body = vec![TYPE_ZSET_LISTPACK];
        write_raw_string(&mut body, &zlp);
        match decode_dump_body(&body, 0).unwrap().value {
            RudisValue::ZSet(z) => assert_eq!(
                z.to_vec(),
                vec![
                    (Bytes::from_static(b"n"), -3.0),
                    (Bytes::from_static(b"m"), 1.5)
                ]
            ),
            other => panic!("{other:?}"),
        }
        let mut body = vec![TYPE_LIST_QUICKLIST_2];
        write_len(&mut body, 2);
        write_len(&mut body, QUICKLIST_NODE_PACKED);
        write_raw_string(&mut body, &lp);
        write_len(&mut body, QUICKLIST_NODE_PLAIN);
        write_raw_string(&mut body, b"big plain");
        match decode_dump_body(&body, 0).unwrap().value {
            RudisValue::List(l) => assert_eq!(
                l.iter().map(Bytes::copy_from_slice).collect::<Vec<_>>(),
                vec![
                    Bytes::from_static(b"f"),
                    Bytes::from_static(b"7"),
                    Bytes::from_static(b"big plain")
                ]
            ),
            other => panic!("{other:?}"),
        }
        // Duplicates are corrupt; empty collections are not values.
        let dup = lp_of(|w| {
            w.str(b"x");
            w.str(b"x");
        });
        let mut body = vec![TYPE_SET_LISTPACK];
        write_raw_string(&mut body, &dup);
        assert!(decode_dump_body(&body, 0).is_err());
        assert!(decode_dump_body(&[TYPE_LIST, 0], 0).is_err());
        // Old ascii doubles.
        let mut body = vec![TYPE_ZSET];
        write_len(&mut body, 2);
        write_string(&mut body, b"a");
        body.extend_from_slice(b"\x032.5");
        write_string(&mut body, b"b");
        body.push(255);
        match decode_dump_body(&body, 0).unwrap().value {
            RudisValue::ZSet(z) => assert_eq!(z.get_score(b"a"), Some(2.5)),
            other => panic!("{other:?}"),
        }
        assert!(decode_dump_body(&[TYPE_MODULE_2, 0], 0).is_err());
    }

    /// DUMP payloads from the Redis test suite (Redis 7.0, stream types 15
    /// and 19), which the legacy decoder special-cased.
    #[test]
    fn redis_suite_stream_payloads() {
        let p19: &[u8] = b"\x13\x01\x10\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01\x1D\x1D\x00\x00\x00\x0A\x00\x01\x01\x00\x01\x01\x01\x81\x66\x02\x00\x01\x02\x01\x00\x01\x00\x01\x81\x76\x02\x04\x01\xFF\x01\x01\x01\x01\x01\x00\x00\x01\x01\x01\x67\x01\x01\x01\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01\xF5\x5A\x71\xC7\x84\x01\x00\x00\x01\x01\x05\x41\x6C\x69\x63\x65\xF5\x5A\x71\xC7\x84\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01\x0B\x00\xA7\xA9\x14\xA5\x27\xFF\x9B\x9B";
        let n = p19.len();
        assert_eq!(
            crate::table::crc64(&p19[..n - 8]).to_le_bytes(),
            p19[n - 8..]
        );
        let RudisValue::Stream(s) = decode_dump_body(&p19[..n - 10], 0).unwrap().value else {
            panic!("not a stream");
        };
        assert_eq!(s.last_id, StreamId::new(1, 1));
        assert_eq!(s.entries_added, 1);
        assert_eq!(
            s.entries.get(&StreamId::new(1, 1)).unwrap(),
            &vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v"))]
        );
        let g = s.groups.get(&b"g"[..]).unwrap();
        assert_eq!(g.entries_read, Some(1));
        assert_eq!(g.pel.get(&StreamId::new(1, 1)).unwrap().consumer, "Alice");
        let alice = g.consumers.get(&b"Alice"[..]).unwrap();
        assert_eq!(alice.seen_time_ms, 1669793405685);
        assert_eq!(alice.active_time_ms, Some(1669793405685));
    }

    /// A one-node TYPE_STREAM_LISTPACKS body: master ID 1-0, field `f`,
    /// one live entry 1-1 (`f` = `v`, same fields) and one deleted entry
    /// 1-2, with the given counts and the live entry's lp-count.
    fn stream_body(count: i64, deleted: i64, lp_count: i64) -> Vec<u8> {
        let lp = lp_of(|w| {
            w.int(count);
            w.int(deleted);
            w.int(1);
            w.str(b"f");
            w.int(0);
            w.int(STREAM_ITEM_FLAG_SAMEFIELDS);
            w.int(0);
            w.int(1);
            w.str(b"v");
            w.int(lp_count);
            w.int(STREAM_ITEM_FLAG_SAMEFIELDS | STREAM_ITEM_FLAG_DELETED);
            w.int(0);
            w.int(2);
            w.str(b"w");
            w.int(4);
        });
        let mut p = vec![TYPE_STREAM_LISTPACKS];
        write_len(&mut p, 1);
        write_raw_string(&mut p, &raw_id(StreamId::new(1, 0)));
        write_raw_string(&mut p, &lp);
        write_len(&mut p, 1); // length
        write_len(&mut p, 1); // last ID
        write_len(&mut p, 2);
        write_len(&mut p, 0); // groups
        p
    }

    /// Like Redis's deep sanitization, a stream node's entry counts and
    /// each entry's lp-count must match its entries: a wrong lp-count sends
    /// reverse iteration into the middle of another entry.
    #[test]
    fn stream_listpack_counts_are_validated() {
        let ok = decode_dump_body(&stream_body(1, 1, 4), 0).unwrap();
        let RudisValue::Stream(s) = ok.value else {
            panic!("not a stream");
        };
        assert_eq!(s.entries.len(), 1);
        assert_eq!(s.last_id, StreamId::new(1, 2));
        for (count, deleted, lp_count) in [(1, 1, 5), (1, 1, 3), (2, 1, 4), (1, 0, 4), (2, -1, 4)] {
            let err = decode_dump_body(&stream_body(count, deleted, lp_count), 0).unwrap_err();
            let msg = format!("{err:?}");
            assert!(
                msg.contains("lp-count") || msg.contains("entry counts"),
                "{msg}"
            );
        }
        // Redis's own corrupt-dump suite payloads ("stream bad lp_count",
        // "NPD in streamIteratorGetID"), body only (no version + CRC).
        let bad_lp_count: &[u8] = b"\x0F\x01\x10\x00\x00\x01\x73\xDE\xDF\x7D\x9B\x00\x00\x00\x00\x00\x00\x00\x00\x40\x42\x42\x00\x00\x00\x18\x00\x03\x01\x00\x01\x02\x01\x84\x69\x74\x65\x6D\x05\x85\x76\x61\x6C\x75\x65\x06\x00\x01\x02\x01\x00\x01\x00\x01\x01\x01\x00\x01\x56\x01\x02\x01\x22\x01\x00\x01\x01\x01\x82\x5F\x31\x03\x05\x01\x02\x01\x2C\x01\x00\x01\x01\x01\x02\x01\x05\x01\xFF\x03\x81\x00\x00\x01\x73\xDE\xDF\x7D\xC7\x00\x01\x07\x6D\x79\x67\x72\x6F\x75\x70\x81\x00\x00\x01\x73\xDE\xDF\x7D\x9B\x00\x01\x00\x00\x01\x73\xDE\xDF\x7D\x9B\x00\x00\x00\x00\x00\x00\x00\x00\xF9\x7D\xDF\xDE\x73\x01\x00\x00\x01\x01\x05\x41\x6C\x69\x63\x65\xEB\x7D\xDF\xDE\x73\x01\x00\x00\x01\x00\x00\x01\x73\xDE\xDF\x7D\x9B\x00\x00\x00\x00\x00\x00\x00\x00\x09\x00\xB2\xA8\xA7\x5F\x1B\x61\x72\xD5";
        let npd: &[u8] = b"\x0F\x01\x10\x00\x00\x01\x73\xBD\x68\x48\x71\x00\x00\x00\x00\x00\x00\x00\x00\x40\x42\x42\x00\x00\x00\x18\x00\x03\x01\x00\x01\x02\x01\x84\x69\x74\x65\x6D\x05\x85\x76\x61\x6C\x75\x65\x06\x00\x01\x02\x01\x00\x01\x00\x01\x01\x01\x00\x01\x05\x01\x02\x01\x00\x01\x01\x01\x01\x01\x82\x5F\x31\x03\x05\x01\x02\x01\x00\x01\x02\x01\x01\x01\x02\x01\x48\x01\xFF\x03\x81\x00\x00\x01\x73\xBD\x68\x48\x71\x02\x01\x07\x6D\x79\x67\x72\x6F\x75\x70\x81\x00\x00\x01\x73\xBD\x68\x48\x71\x00\x01\x00\x00\x01\x73\xBD\x68\x48\x71\x00\x00\x00\x00\x00\x00\x00\x00\x72\x48\x68\xBD\x73\x01\x00\x00\x01\x01\x05\x41\x6C\x69\x63\x65\x72\x48\x68\xBD\x73\x01\x00\x00\x01\x00\x00\x01\x73\xBD\x68\x48\x71\x00\x00\x00\x00\x00\x00\x00\x00\x09\x00\x80\xCD\xB0\xD5\x1A\xCE\xFF\x10";
        for p in [bad_lp_count, npd] {
            assert!(decode_dump_body(&p[..p.len() - 10], 0).is_err());
        }
    }

    #[test]
    fn corrupt_payloads_never_panic() {
        let s = sample_stream();
        let mut payloads = vec![
            dump_value(&RudisValue::Stream(Box::new(s))).unwrap(),
            dump_value(&RudisValue::String(CompactStr::new(&[b'q'; 100]))).unwrap(),
        ];
        let lp = lp_of(|w| {
            w.str(b"a");
            w.int(1);
        });
        for t in [
            TYPE_HASH_LISTPACK,
            TYPE_ZSET_LISTPACK,
            TYPE_SET_LISTPACK,
            TYPE_LIST_ZIPLIST,
            TYPE_HASH_ZIPMAP,
            TYPE_SET_INTSET,
        ] {
            let mut p = vec![t];
            write_raw_string(&mut p, &lp);
            payloads.push(p);
        }
        let mut seed = 0x9E3779B97F4A7C15u64;
        for p in &payloads {
            let body = &p[..];
            for cut in 0..body.len() {
                let _ = decode_dump_body(&body[..cut], 0);
                let mut r = Reader::new(&body[..cut]);
                if let Ok(t) = r.u8() {
                    let _ = skip_value(t, &mut r);
                }
            }
            for _ in 0..2000 {
                let mut m = body.to_vec();
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                let at = (seed as usize) % m.len();
                m[at] = (seed >> 32) as u8;
                let _ = decode_dump_body(&m, 0);
            }
        }
    }

    /// A corrupt ambiguous (`REDIS0011` + `SELECTDB 0`) preamble must fail
    /// without the legacy fallback flushing keys the db already held.
    #[test]
    fn failed_preamble_load_keeps_existing_keys() {
        let mut db = crate::shard::ShardDb::new(0);
        db.set(Bytes::from("keep"), Bytes::from("v"), None);
        let mut data = b"REDIS0011".to_vec();
        data.extend_from_slice(&[OP_SELECTDB, 0, 0x7F]);
        data.extend_from_slice(&[0u8; 16]);
        assert!(matches!(classify(&data), FileKind::Ambiguous));
        assert!(load_rdb_preamble(&data, &mut db).is_err());
        assert_eq!(db.get(b"keep"), Some(Bytes::from("v")));
    }

    /// Redis's corrupt_empty_keys.rdb holds 9 empty collections (sets,
    /// lists, including quicklists of only empty nodes, hashes, zsets), as
    /// old Redis versions could save. Like Redis, the load skips and counts
    /// them instead of refusing the file.
    #[test]
    fn empty_collections_are_skipped_on_load() {
        let data = include_bytes!("../tests/redis-tests/assets/corrupt_empty_keys.rdb");
        let mut db = crate::shard::ShardDb::new(0);
        let _ = take_empty_keys_skipped();
        assert_eq!(load_file(data, &mut db, 0, 1, false).unwrap(), 0);
        assert_eq!(db.dbsize(), 0);
        assert_eq!(take_empty_keys_skipped(), 9);
        // A DUMP payload of an empty collection is still refused.
        let mut empty_set = vec![TYPE_SET];
        write_len(&mut empty_set, 0);
        assert!(decode_dump_body(&empty_set, 0).is_err());
    }

    /// Valkey #4073: a corrupt stream RDB payload where two consumers claim
    /// the same pending entry (shared NACK) or one consumer lists the same
    /// message ID twice in its PEL must be rejected as corrupt.
    #[test]
    fn corrupt_stream_shared_and_duplicate_pel_rejected() {
        let mut s = RudisStream::new();
        let id1 = StreamId::new(1, 1);
        let id2 = StreamId::new(2, 1);
        s.entries.insert(
            id1,
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v1"))],
        );
        s.entries.insert(
            id2,
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v2"))],
        );
        s.last_id = id2;
        s.entries_added = 2;
        let mut g = StreamGroup {
            name: Bytes::from_static(b"grp"),
            last_delivered_id: id2,
            entries_read: Some(2),
            consumers: Default::default(),
            pel: BTreeMap::new(),
            next_nack_seq: 0,
        };
        let mut c1 = StreamConsumer {
            name: Bytes::from_static(b"consumer1"),
            seen_time_ms: 1000,
            active_time_ms: Some(1000),
            pel: BTreeMap::new(),
        };
        let mut c2 = StreamConsumer {
            name: Bytes::from_static(b"consumer2"),
            seen_time_ms: 1000,
            active_time_ms: Some(1000),
            pel: BTreeMap::new(),
        };
        g.pel.insert(
            id1,
            StreamPelEntry {
                consumer: c1.name.clone(),
                delivery_time_ms: 1000,
                delivery_count: 1,
                nack_seq: 0,
            },
        );
        g.pel.insert(
            id2,
            StreamPelEntry {
                consumer: c2.name.clone(),
                delivery_time_ms: 1000,
                delivery_count: 1,
                nack_seq: 0,
            },
        );
        c1.pel.insert(id1, 1000);
        c2.pel.insert(id2, 1000);
        g.consumers.insert(c1.name.clone(), c1);
        g.consumers.insert(c2.name.clone(), c2);
        s.groups.insert(g.name.clone(), g);
        s.rebuild_nodes();

        let dump = dump_value(&RudisValue::Stream(Box::new(s))).unwrap();
        let body = dump[..dump.len() - 10].to_vec();
        assert!(decode_dump_body(&body, 0).is_ok());

        // Case 1: Shared NACK across two consumers — replace consumer2's PEL ID (2-1)
        // with consumer1's ID (1-1).
        let mut id_2_1 = [0u8; 16];
        id_2_1[..8].copy_from_slice(&2u64.to_be_bytes());
        id_2_1[8..].copy_from_slice(&1u64.to_be_bytes());
        let mut id_1_1 = [0u8; 16];
        id_1_1[..8].copy_from_slice(&1u64.to_be_bytes());
        id_1_1[8..].copy_from_slice(&1u64.to_be_bytes());

        let last_pos = body
            .windows(16)
            .rposition(|w| w == id_2_1)
            .expect("consumer2 PEL ID 2-1 present in dump body");
        let mut shared_nack = body.clone();
        shared_nack[last_pos..last_pos + 16].copy_from_slice(&id_1_1);
        let err = decode_dump_body(&shared_nack, 0)
            .expect_err("shared NACK across two consumers must be rejected");
        assert!(
            err.to_string().contains("owned by two consumers"),
            "unexpected error: {err}"
        );

        // Case 2: Duplicate PEL entry within the same consumer.
        let mut s2 = RudisStream::new();
        s2.entries.insert(
            id1,
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v1"))],
        );
        s2.entries.insert(
            id2,
            vec![(Bytes::from_static(b"f"), Bytes::from_static(b"v2"))],
        );
        s2.last_id = id2;
        s2.entries_added = 2;
        let mut g2 = StreamGroup {
            name: Bytes::from_static(b"grp"),
            last_delivered_id: id2,
            entries_read: Some(2),
            consumers: Default::default(),
            pel: BTreeMap::new(),
            next_nack_seq: 0,
        };
        let mut sole = StreamConsumer {
            name: Bytes::from_static(b"sole"),
            seen_time_ms: 1000,
            active_time_ms: Some(1000),
            pel: BTreeMap::new(),
        };
        for id in [id1, id2] {
            g2.pel.insert(
                id,
                StreamPelEntry {
                    consumer: sole.name.clone(),
                    delivery_time_ms: 1000,
                    delivery_count: 1,
                    nack_seq: 0,
                },
            );
            sole.pel.insert(id, 1000);
        }
        g2.consumers.insert(sole.name.clone(), sole);
        s2.groups.insert(g2.name.clone(), g2);
        s2.rebuild_nodes();

        let dump2 = dump_value(&RudisValue::Stream(Box::new(s2))).unwrap();
        let mut dup_pel = dump2[..dump2.len() - 10].to_vec();
        let last_pos2 = dup_pel
            .windows(16)
            .rposition(|w| w == id_2_1)
            .expect("consumer PEL ID 2-1 present");
        dup_pel[last_pos2..last_pos2 + 16].copy_from_slice(&id_1_1);
        let err2 = decode_dump_body(&dup_pel, 0)
            .expect_err("duplicate consumer PEL entry must be rejected");
        assert!(
            err2.to_string()
                .contains("duplicate stream consumer PEL entry"),
            "unexpected error: {err2}"
        );
    }

    /// Dragonfly #7912 / Issue #9: `rdb-skip-unsupported-modules` lets
    /// Redis Stack / Redis Enterprise migrations skip `TYPE_MODULE_2` keys
    /// and `OP_MODULE_AUX` records in both standard and streaming RDB loaders.
    #[test]
    fn rdb_skip_unsupported_modules_flag_controls_module2_and_aux() {
        struct ResetFlag;
        impl Drop for ResetFlag {
            fn drop(&mut self) {
                set_rdb_skip_unsupported_modules(false);
            }
        }
        let _guard = ResetFlag;

        // Build a valid RDB v11 payload containing:
        //  - OP_MODULE_AUX (UINT when + STRING + FLOAT + DOUBLE + SINT + EOF)
        //  - SELECTDB 0
        //  - String key "k1" = "v1"
        //  - Expiring TYPE_MODULE_2 key "mod:key" (all opcodes + EOF)
        //  - String key "k2" = "v2"
        //  - OP_EOF + CRC64
        let mut rdb = Vec::new();
        rdb.extend_from_slice(b"REDIS0011");

        // OP_MODULE_AUX
        rdb.push(OP_MODULE_AUX);
        write_len(&mut rdb, 0x0102_0304_0506); // module_id
        write_len(&mut rdb, RDB_MODULE_OPCODE_UINT);
        write_len(&mut rdb, 1); // when = BEFORE_DB
        write_len(&mut rdb, RDB_MODULE_OPCODE_STRING);
        write_string(&mut rdb, b"aux-payload");
        write_len(&mut rdb, RDB_MODULE_OPCODE_FLOAT);
        rdb.extend_from_slice(&1.5f32.to_le_bytes());
        write_len(&mut rdb, RDB_MODULE_OPCODE_DOUBLE);
        rdb.extend_from_slice(&2.25f64.to_le_bytes());
        write_len(&mut rdb, RDB_MODULE_OPCODE_SINT);
        write_len(&mut rdb, 42);
        write_len(&mut rdb, RDB_MODULE_OPCODE_EOF);

        // SELECTDB 0
        rdb.push(OP_SELECTDB);
        write_len(&mut rdb, 0);

        // k1 = v1
        rdb.push(TYPE_STRING);
        write_string(&mut rdb, b"k1");
        write_string(&mut rdb, b"v1");

        // Expiring TYPE_MODULE_2 key "mod:key"
        rdb.push(OP_EXPIRETIME_MS);
        rdb.extend_from_slice(&4_000_000_000_000u64.to_le_bytes());
        rdb.push(TYPE_MODULE_2);
        write_string(&mut rdb, b"mod:key");
        write_len(&mut rdb, 0xDEAD_BEEF_1234); // module_id
        write_len(&mut rdb, RDB_MODULE_OPCODE_SINT);
        write_len(&mut rdb, 7);
        write_len(&mut rdb, RDB_MODULE_OPCODE_UINT);
        write_len(&mut rdb, 99);
        write_len(&mut rdb, RDB_MODULE_OPCODE_FLOAT);
        rdb.extend_from_slice(&3.5f32.to_le_bytes());
        write_len(&mut rdb, RDB_MODULE_OPCODE_DOUBLE);
        rdb.extend_from_slice(&4.5f64.to_le_bytes());
        write_len(&mut rdb, RDB_MODULE_OPCODE_STRING);
        write_string(&mut rdb, b"custom-module-blob");
        write_len(&mut rdb, RDB_MODULE_OPCODE_EOF);

        // k2 = v2
        rdb.push(TYPE_STRING);
        write_string(&mut rdb, b"k2");
        write_string(&mut rdb, b"v2");

        // EOF + CRC64
        rdb.push(OP_EOF);
        let crc = crate::table::crc64(&rdb);
        rdb.extend_from_slice(&crc.to_le_bytes());

        // 1. Default (false): both standard load_file and StreamingRdbDemuxer reject it.
        set_rdb_skip_unsupported_modules(false);
        let mut db_strict = crate::shard::ShardDb::new(0);
        assert!(load_file(&rdb, &mut db_strict, 0, 1, false).is_err());

        let mut demux_strict = StreamingRdbDemuxer::new(1);
        let mut chunks_strict = vec![Vec::new(); 1];
        assert!(demux_strict.feed(&rdb, &mut chunks_strict).is_err());

        // 2. Enabled (true): standard load_file skips module AUX + key and loads k1 & k2.
        set_rdb_skip_unsupported_modules(true);
        let mut db = crate::shard::ShardDb::new(0);
        let loaded = load_file(&rdb, &mut db, 0, 1, false).expect("load_file should succeed");
        assert_eq!(loaded, 2);
        assert_eq!(db.get(b"k1"), Some(Bytes::from("v1")));
        assert_eq!(db.get(b"k2"), Some(Bytes::from("v2")));
        assert_eq!(db.get(b"mod:key"), None);

        // 3. Enabled (true): StreamingRdbDemuxer fed in tiny 7-byte chunks also succeeds
        //    and produces valid shard chunks containing k1 & k2.
        let mut demux = StreamingRdbDemuxer::new(1);
        let mut chunks = vec![Vec::new(); 1];
        let mut done = false;
        for slice in rdb.chunks(7) {
            match demux.feed(slice, &mut chunks).expect("streaming feed ok") {
                StreamDemuxStatus::NeedMore => {}
                StreamDemuxStatus::Done => {
                    done = true;
                    break;
                }
                StreamDemuxStatus::FallbackRequired => panic!("unexpected fallback"),
            }
        }
        assert!(done, "streaming demuxer should reach EOF");
        let mut db_stream = crate::shard::ShardDb::new(0);
        let streamed_loaded = load_chunk(&chunks[0], &mut db_stream).expect("load_chunk ok");
        assert_eq!(streamed_loaded, 2);
        assert_eq!(db_stream.get(b"k1"), Some(Bytes::from("v1")));
        assert_eq!(db_stream.get(b"k2"), Some(Bytes::from("v2")));
        assert_eq!(db_stream.get(b"mod:key"), None);
    }
}
