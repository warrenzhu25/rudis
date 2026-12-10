//! Native built-in PostgreSQL CDC (Logical Replication / `pgoutput`) self-maintaining cache.
//!
//! Connects directly to PostgreSQL over the v3 streaming replication wire protocol
//! (`replication=database`), decodes `pgoutput` binary WAL messages, and applies
//! committed transactions atomically to Rudis via local loopback RESP commands.

use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// PostgreSQL epoch (2000-01-01 00:00:00 UTC) offset from Unix epoch in microseconds.
const PG_EPOCH_UNIX_US: i64 = 946_684_800_000_000;

// ---------------------------------------------------------------------------
// LSN parsing & formatting
// ---------------------------------------------------------------------------

/// Parses a PostgreSQL LSN string like `"0/1A2B3C"` into a `u64`.
pub fn parse_lsn(s: &str) -> Result<u64, String> {
    let (hi_str, lo_str) = s
        .trim()
        .split_once('/')
        .ok_or_else(|| format!("invalid LSN '{}': expected <hi>/<lo>", s))?;
    if hi_str.is_empty() || lo_str.is_empty() || lo_str.contains('/') {
        return Err(format!("invalid LSN '{}': expected <hi>/<lo>", s));
    }
    let hi = u32::from_str_radix(hi_str, 16)
        .map_err(|_| format!("invalid LSN high part '{}'", hi_str))?;
    let lo = u32::from_str_radix(lo_str, 16)
        .map_err(|_| format!("invalid LSN low part '{}'", lo_str))?;
    Ok(((hi as u64) << 32) | (lo as u64))
}

/// Formats a `u64` LSN as `"<HI>/<LO>"` uppercase hex (e.g. `"0/1A2B3C"`).
pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", (lsn >> 32) as u32, lsn as u32)
}

// ---------------------------------------------------------------------------
// PostgreSQL `pgoutput` v1 binary protocol decoder
// ---------------------------------------------------------------------------

/// Column metadata from a `pgoutput` `Relation` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgColumn {
    pub name: String,
    pub type_oid: u32,
    pub is_key: bool,
}

/// Single column value in a `pgoutput` `TupleData` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgTupleValue {
    Null,
    Unchanged,
    Text(String),
}

/// Decoded `pgoutput` logical replication message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputMsg {
    Begin {
        final_lsn: u64,
        commit_ts_us: i64,
        xid: u32,
    },
    Commit {
        commit_lsn: u64,
        end_lsn: u64,
    },
    Relation {
        rel_id: u32,
        namespace: String,
        name: String,
        columns: Vec<PgColumn>,
    },
    Insert {
        rel_id: u32,
        values: Vec<PgTupleValue>,
    },
    Update {
        rel_id: u32,
        old_values: Option<Vec<PgTupleValue>>,
        new_values: Vec<PgTupleValue>,
    },
    Delete {
        rel_id: u32,
        old_values: Vec<PgTupleValue>,
    },
    Truncate {
        rel_ids: Vec<u32>,
    },
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        if self.pos >= self.buf.len() {
            return Err("unexpected EOF reading u8".into());
        }
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }

    fn read_u16(&mut self) -> Result<u16, String> {
        if self.pos + 2 > self.buf.len() {
            return Err("unexpected EOF reading u16".into());
        }
        let v = u16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
        self.pos += 2;
        Ok(v)
    }

    fn read_u32(&mut self) -> Result<u32, String> {
        if self.pos + 4 > self.buf.len() {
            return Err("unexpected EOF reading u32".into());
        }
        let v = u32::from_be_bytes([
            self.buf[self.pos],
            self.buf[self.pos + 1],
            self.buf[self.pos + 2],
            self.buf[self.pos + 3],
        ]);
        self.pos += 4;
        Ok(v)
    }

    fn read_i32(&mut self) -> Result<i32, String> {
        Ok(self.read_u32()? as i32)
    }

    fn read_u64(&mut self) -> Result<u64, String> {
        if self.pos + 8 > self.buf.len() {
            return Err("unexpected EOF reading u64".into());
        }
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&self.buf[self.pos..self.pos + 8]);
        self.pos += 8;
        Ok(u64::from_be_bytes(bytes))
    }

    fn read_i64(&mut self) -> Result<i64, String> {
        Ok(self.read_u64()? as i64)
    }

    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.pos + n > self.buf.len() {
            return Err(format!("unexpected EOF reading {} bytes", n));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn read_cstring(&mut self) -> Result<String, String> {
        let start = self.pos;
        while self.pos < self.buf.len() && self.buf[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos >= self.buf.len() {
            return Err("unterminated cstring in pgoutput".into());
        }
        let s = std::str::from_utf8(&self.buf[start..self.pos])
            .map_err(|e| format!("invalid UTF-8 in cstring: {}", e))?
            .to_string();
        self.pos += 1; // skip NUL
        Ok(s)
    }

    fn read_tuple_data(&mut self) -> Result<Vec<PgTupleValue>, String> {
        let ncols = self.read_u16()? as usize;
        let mut vals = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let kind = self.read_u8()?;
            match kind {
                b'n' => vals.push(PgTupleValue::Null),
                b'u' => vals.push(PgTupleValue::Unchanged),
                b't' | b'b' => {
                    let len = self.read_i32()?;
                    if len < 0 {
                        return Err(format!("negative tuple column length {}", len));
                    }
                    let raw = self.read_bytes(len as usize)?;
                    let s = String::from_utf8_lossy(raw).into_owned();
                    vals.push(PgTupleValue::Text(s));
                }
                other => {
                    return Err(format!(
                        "unknown pgoutput tuple column kind 0x{:02X}",
                        other
                    ));
                }
            }
        }
        Ok(vals)
    }
}

/// Decodes a single PostgreSQL `pgoutput` v1 binary message.
pub fn parse_pgoutput_message(buf: &[u8]) -> Result<PgOutputMsg, String> {
    if buf.is_empty() {
        return Err("empty pgoutput message".into());
    }
    let mut c = Cursor::new(buf);
    let tag = c.read_u8()?;
    match tag {
        b'B' => {
            let final_lsn = c.read_u64()?;
            let commit_ts_us = c.read_i64()?;
            let xid = c.read_u32()?;
            Ok(PgOutputMsg::Begin {
                final_lsn,
                commit_ts_us,
                xid,
            })
        }
        b'C' => {
            let _flags = c.read_u8()?;
            let commit_lsn = c.read_u64()?;
            let end_lsn = c.read_u64()?;
            let _commit_ts_us = c.read_i64()?;
            Ok(PgOutputMsg::Commit {
                commit_lsn,
                end_lsn,
            })
        }
        b'R' => {
            let rel_id = c.read_u32()?;
            let namespace = c.read_cstring()?;
            let name = c.read_cstring()?;
            let _replica_identity = c.read_u8()?;
            let ncols = c.read_u16()? as usize;
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let flags = c.read_u8()?;
                let col_name = c.read_cstring()?;
                let type_oid = c.read_u32()?;
                let _type_mod = c.read_i32()?;
                columns.push(PgColumn {
                    name: col_name,
                    type_oid,
                    is_key: (flags & 1) != 0,
                });
            }
            Ok(PgOutputMsg::Relation {
                rel_id,
                namespace,
                name,
                columns,
            })
        }
        b'I' => {
            let rel_id = c.read_u32()?;
            let marker = c.read_u8()?;
            if marker != b'N' {
                return Err(format!("expected 'N' in Insert, got 0x{:02X}", marker));
            }
            let values = c.read_tuple_data()?;
            Ok(PgOutputMsg::Insert { rel_id, values })
        }
        b'U' => {
            let rel_id = c.read_u32()?;
            let marker = c.read_u8()?;
            let (old_values, new_values) = match marker {
                b'K' | b'O' => {
                    let old = c.read_tuple_data()?;
                    let next = c.read_u8()?;
                    if next != b'N' {
                        return Err(format!(
                            "expected 'N' after old tuple in Update, got 0x{:02X}",
                            next
                        ));
                    }
                    let new = c.read_tuple_data()?;
                    (Some(old), new)
                }
                b'N' => {
                    let new = c.read_tuple_data()?;
                    (None, new)
                }
                other => {
                    return Err(format!("unexpected tuple marker 0x{:02X} in Update", other));
                }
            };
            Ok(PgOutputMsg::Update {
                rel_id,
                old_values,
                new_values,
            })
        }
        b'D' => {
            let rel_id = c.read_u32()?;
            let marker = c.read_u8()?;
            if marker != b'K' && marker != b'O' {
                return Err(format!(
                    "expected 'K' or 'O' in Delete, got 0x{:02X}",
                    marker
                ));
            }
            let old_values = c.read_tuple_data()?;
            Ok(PgOutputMsg::Delete { rel_id, old_values })
        }
        b'T' => {
            let nrels = c.read_u32()? as usize;
            let _options = c.read_u8()?;
            let mut rel_ids = Vec::with_capacity(nrels);
            for _ in 0..nrels {
                rel_ids.push(c.read_u32()?);
            }
            Ok(PgOutputMsg::Truncate { rel_ids })
        }
        other => Err(format!("unsupported pgoutput message tag 0x{:02X}", other)),
    }
}

// ---------------------------------------------------------------------------
// Declarative mapping, key interpolation & configuration types
// ---------------------------------------------------------------------------

/// How CDC row mutations are materialized into Rudis keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcFormat {
    Hash,
    Json,
    Invalidate,
    UpdateExisting,
}

impl CdcFormat {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_uppercase().as_str() {
            "HASH" => Ok(Self::Hash),
            "JSON" => Ok(Self::Json),
            "INVALIDATE" => Ok(Self::Invalidate),
            "UPDATE_EXISTING" => Ok(Self::UpdateExisting),
            _ => Err(format!(
                "invalid CDC FORMAT '{}': expected HASH|JSON|INVALIDATE|UPDATE_EXISTING",
                s
            )),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Hash => "HASH",
            Self::Json => "JSON",
            Self::Invalidate => "INVALIDATE",
            Self::UpdateExisting => "UPDATE_EXISTING",
        }
    }
}

/// Consistency level declared on a CDC subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcConsistency {
    Eventual,
    Bounded(u64),
    Strong,
}

impl CdcConsistency {
    pub fn format(&self) -> String {
        match self {
            Self::Eventual => "EVENTUAL".to_string(),
            Self::Bounded(ms) => format!("BOUNDED {}", ms),
            Self::Strong => "STRONG".to_string(),
        }
    }
}

/// Runtime state of a CDC subscription worker.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcState {
    Starting = 0,
    Streaming = 1,
    Paused = 2,
    Reconnecting = 3,
    Stopped = 4,
    Error = 5,
}

impl CdcState {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Starting,
            1 => Self::Streaming,
            2 => Self::Paused,
            3 => Self::Reconnecting,
            4 => Self::Stopped,
            _ => Self::Error,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Streaming => "streaming",
            Self::Paused => "paused",
            Self::Reconnecting => "reconnecting",
            Self::Stopped => "stopped",
            Self::Error => "error",
        }
    }
}

/// Interpolates a key template such as `"user:{id}"` or `"order:{tenant_id}:{order_id}"`
/// using column definitions and tuple values (with optional fallback tuple for `Unchanged` columns).
pub fn interpolate_key_with_fallback(
    template: &str,
    columns: &[PgColumn],
    values: &[PgTupleValue],
    fallback: Option<&[PgTupleValue]>,
) -> Result<String, String> {
    let mut out = String::with_capacity(template.len() + 16);
    let bytes = template.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'{' {
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end] != b'}' {
                end += 1;
            }
            if end >= bytes.len() {
                return Err(format!("unclosed '{{' in key template '{}'", template));
            }
            let col_name = &template[start..end];
            let idx = columns
                .iter()
                .position(|c| c.name == col_name)
                .ok_or_else(|| {
                    format!("key template column '{}' not found in relation", col_name)
                })?;
            let val = values
                .get(idx)
                .ok_or_else(|| format!("tuple missing column index {} ('{}')", idx, col_name))?;
            match val {
                PgTupleValue::Text(s) => out.push_str(s),
                PgTupleValue::Unchanged => {
                    if let Some(PgTupleValue::Text(s)) = fallback.and_then(|fb| fb.get(idx)) {
                        out.push_str(s);
                    } else {
                        return Err(format!(
                            "key column '{}' is unchanged without fallback",
                            col_name
                        ));
                    }
                }
                PgTupleValue::Null => {
                    return Err(format!("key column '{}' is NULL", col_name));
                }
            }
            i = end + 1;
        } else {
            let ch = template[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    Ok(out)
}

/// Convenience wrapper for `interpolate_key_with_fallback` without a fallback tuple.
pub fn interpolate_key(
    template: &str,
    columns: &[PgColumn],
    values: &[PgTupleValue],
) -> Result<String, String> {
    interpolate_key_with_fallback(template, columns, values, None)
}

// ---------------------------------------------------------------------------
// PostgreSQL connection URL parser & minimal pure-Rust MD5 (RFC 1321)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct PgConnInfo {
    user: String,
    password: String,
    host: String,
    port: u16,
    database: String,
}

fn parse_postgres_url(url: &str) -> Result<PgConnInfo, String> {
    let rest = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"))
        .ok_or_else(|| {
            format!(
                "invalid PostgreSQL URL '{}': must start with postgres://",
                url
            )
        })?;

    let (authority, path_and_query) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx + 1..]),
        None => (rest, "postgres"),
    };
    let database = path_and_query
        .split('?')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("postgres")
        .to_string();

    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };

    let (user, password) = match userinfo {
        Some(u) => match u.split_once(':') {
            Some((usr, pwd)) => (usr.to_string(), pwd.to_string()),
            None => (u.to_string(), String::new()),
        },
        None => ("postgres".to_string(), String::new()),
    };

    let (host, port) = if let Some(stripped) = hostport.strip_prefix('[') {
        // IPv6 literal `[::1]:5432`
        let (h, p) = stripped
            .split_once(']')
            .ok_or_else(|| format!("invalid IPv6 host in '{}'", url))?;
        let port = if let Some(p_str) = p.strip_prefix(':') {
            p_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port '{}'", p_str))?
        } else {
            5432
        };
        (h.to_string(), port)
    } else if let Some((h, p_str)) = hostport.rsplit_once(':') {
        let port = p_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port '{}'", p_str))?;
        (h.to_string(), port)
    } else {
        (hostport.to_string(), 5432)
    };

    if host.is_empty() {
        return Err(format!("missing host in PostgreSQL URL '{}'", url));
    }

    Ok(PgConnInfo {
        user,
        password,
        host,
        port,
        database,
    })
}

/// Minimal pure-Rust RFC 1321 MD5 for PostgreSQL `AuthenticationMD5Password`.
fn md5_hex(data: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let mut msg = data.to_vec();
    let orig_bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&orig_bit_len.to_le_bytes());

    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;

    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            let sum = a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]);
            b = b.wrapping_add(sum.rotate_left(S[i]));
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut digest = [0u8; 16];
    digest[0..4].copy_from_slice(&a0.to_le_bytes());
    digest[4..8].copy_from_slice(&b0.to_le_bytes());
    digest[8..12].copy_from_slice(&c0.to_le_bytes());
    digest[12..16].copy_from_slice(&d0.to_le_bytes());

    let mut hex = String::with_capacity(32);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{:02x}", b);
    }
    hex
}

fn pg_md5_password(user: &str, password: &str, salt: [u8; 4]) -> String {
    let mut inner_in = Vec::with_capacity(password.len() + user.len());
    inner_in.extend_from_slice(password.as_bytes());
    inner_in.extend_from_slice(user.as_bytes());
    let inner_hex = md5_hex(&inner_in);

    let mut outer_in = Vec::with_capacity(inner_hex.len() + 4);
    outer_in.extend_from_slice(inner_hex.as_bytes());
    outer_in.extend_from_slice(&salt);
    format!("md5{}", md5_hex(&outer_in))
}

// ---------------------------------------------------------------------------
// Loopback RESP2 client for applying CDC writes to Rudis
// ---------------------------------------------------------------------------

struct RespClient {
    port: u16,
    reader: Option<io::BufReader<TcpStream>>,
    buf: Vec<u8>,
    pipe_buf: Vec<u8>,
    pipe_count: usize,
}

impl RespClient {
    fn new(port: u16) -> Self {
        Self {
            port,
            reader: None,
            buf: Vec::with_capacity(4096),
            pipe_buf: Vec::with_capacity(16 * 1024),
            pipe_count: 0,
        }
    }

    fn ensure_connected(&mut self) -> Result<&mut io::BufReader<TcpStream>, String> {
        if self.reader.is_none() {
            let addr = format!("127.0.0.1:{}", self.port);
            let s = TcpStream::connect(&addr)
                .map_err(|e| format!("CDC loopback connect to {} failed: {}", addr, e))?;
            let _ = s.set_nodelay(true);
            let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = s.set_write_timeout(Some(Duration::from_secs(5)));
            self.reader = Some(io::BufReader::with_capacity(16 * 1024, s));
        }
        Ok(self.reader.as_mut().unwrap())
    }

    fn encode_cmd(dst: &mut Vec<u8>, args: &[&[u8]]) {
        use std::io::Write as _;
        let _ = write!(dst, "*{}\r\n", args.len());
        for arg in args {
            let _ = write!(dst, "${}\r\n", arg.len());
            dst.extend_from_slice(arg);
            dst.extend_from_slice(b"\r\n");
        }
    }

    /// Queues one RESP2 command into the transaction pipeline buffer.
    fn queue(&mut self, args: &[&[u8]]) {
        Self::encode_cmd(&mut self.pipe_buf, args);
        self.pipe_count += 1;
    }

    /// Flushes all queued pipelined commands in a single `write_all` + buffered reply read.
    fn flush_pipeline(&mut self) -> Result<(), String> {
        if self.pipe_count == 0 {
            return Ok(());
        }
        let count = self.pipe_count;
        for attempt in 0..2 {
            self.ensure_connected()?;
            let res = {
                let r = self.reader.as_mut().unwrap();
                r.get_mut().write_all(&self.pipe_buf).and_then(|_| {
                    for _ in 0..count {
                        let _ = read_resp_reply(r)?;
                    }
                    Ok(())
                })
            };
            match res {
                Ok(()) => {
                    self.pipe_buf.clear();
                    self.pipe_count = 0;
                    return Ok(());
                }
                Err(e) => {
                    self.reader = None;
                    if attempt == 1 {
                        self.pipe_buf.clear();
                        self.pipe_count = 0;
                        return Err(format!("CDC loopback pipeline RESP error: {}", e));
                    }
                }
            }
        }
        self.pipe_buf.clear();
        self.pipe_count = 0;
        Err("CDC loopback pipeline RESP failed".into())
    }

    /// Sends one RESP2 array command and reads back its raw reply header line / value.
    /// Returns the integer value if the reply was a RESP integer (`:<n>\r\n`).
    fn exec(&mut self, args: &[&[u8]]) -> Result<Option<i64>, String> {
        self.flush_pipeline()?;
        self.buf.clear();
        Self::encode_cmd(&mut self.buf, args);

        // Try once, reconnect once on broken pipe.
        for attempt in 0..2 {
            self.ensure_connected()?;
            let res = {
                let r = self.reader.as_mut().unwrap();
                r.get_mut()
                    .write_all(&self.buf)
                    .and_then(|_| read_resp_reply(r))
            };
            match res {
                Ok(v) => return Ok(v),
                Err(e) => {
                    self.reader = None;
                    if attempt == 1 {
                        return Err(format!("CDC loopback RESP error: {}", e));
                    }
                }
            }
        }
        Err("CDC loopback RESP failed".into())
    }
}

fn read_crlf_line<R: io::BufRead>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut line = Vec::with_capacity(64);
    let n = reader.read_until(b'\n', &mut line)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "EOF reading RESP line",
        ));
    }
    if line.ends_with(b"\r\n") {
        line.truncate(line.len() - 2);
    } else if line.ends_with(b"\n") {
        line.pop();
    }
    Ok(line)
}

fn read_resp_reply<R: io::BufRead>(reader: &mut R) -> io::Result<Option<i64>> {
    let line = read_crlf_line(reader)?;
    if line.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "empty RESP reply",
        ));
    }
    match line[0] {
        b'+' => Ok(None),
        b'-' => {
            let msg = String::from_utf8_lossy(&line[1..]).into_owned();
            Err(io::Error::other(msg))
        }
        b':' => {
            let n = std::str::from_utf8(&line[1..])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            Ok(Some(n))
        }
        b'$' => {
            let len: isize = std::str::from_utf8(&line[1..])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(-1);
            if len >= 0 {
                let mut discard = vec![0u8; len as usize + 2];
                reader.read_exact(&mut discard)?;
            }
            Ok(None)
        }
        b'*' => {
            let count: isize = std::str::from_utf8(&line[1..])
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            for _ in 0..count.max(0) {
                let _ = read_resp_reply(reader)?;
            }
            Ok(None)
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unknown RESP prefix",
        )),
    }
}

// ---------------------------------------------------------------------------
// Subscription state & global registry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CdcConfig {
    pub name: String,
    pub source_url: String,
    pub slot: String,
    pub publication: String,
    pub table: String,
    pub key_template: String,
    pub format: CdcFormat,
    pub start_lsn: u64,
    pub consistency: CdcConsistency,
}

struct CdcSubscription {
    config: CdcConfig,
    state: AtomicU8,
    applied_lsn: AtomicU64,
    events_applied: AtomicU64,
    errors: AtomicU64,
    lag_ms: AtomicI64,
    paused: AtomicBool,
    stopped: AtomicBool,
    waiters: Mutex<Vec<(u64, flume::Sender<()>)>>,
}

impl CdcSubscription {
    fn new(config: CdcConfig) -> Self {
        let initial_lsn = config.start_lsn;
        Self {
            config,
            state: AtomicU8::new(CdcState::Starting as u8),
            applied_lsn: AtomicU64::new(initial_lsn),
            events_applied: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            lag_ms: AtomicI64::new(0),
            paused: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            waiters: Mutex::new(Vec::new()),
        }
    }

    fn set_state(&self, st: CdcState) {
        self.state.store(st as u8, Ordering::Release);
    }

    fn get_state(&self) -> CdcState {
        CdcState::from_u8(self.state.load(Ordering::Acquire))
    }

    fn advance_lsn(&self, new_lsn: u64) {
        let mut prev = self.applied_lsn.load(Ordering::Acquire);
        while new_lsn > prev {
            match self.applied_lsn.compare_exchange_weak(
                prev,
                new_lsn,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(cur) => prev = cur,
            }
        }
        let cur = self.applied_lsn.load(Ordering::Acquire);
        let mut waiters = self.waiters.lock();
        let mut i = 0;
        while i < waiters.len() {
            if waiters[i].0 <= cur {
                let (_, tx) = waiters.swap_remove(i);
                let _ = tx.try_send(());
            } else {
                i += 1;
            }
        }
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.set_state(CdcState::Stopped);
        let mut waiters = self.waiters.lock();
        waiters.clear();
    }
}

impl Drop for CdcSubscription {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
    }
}

static REGISTRY: OnceLock<Mutex<HashMap<(u16, String), Arc<CdcSubscription>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<(u16, String), Arc<CdcSubscription>>> {
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

// ---------------------------------------------------------------------------
// Zero-spin MINLSN read-your-writes barrier
// ---------------------------------------------------------------------------

/// Waits without spinning until subscription `name` on `port` has applied at least `target_lsn`,
/// or until `timeout_ms` elapses. Returns `Ok(true)` if caught up, `Ok(false)` on timeout.
pub async fn wait_for_lsn(
    port: u16,
    name: &str,
    target_lsn: u64,
    timeout_ms: u64,
) -> Result<bool, String> {
    let sub = {
        let map = registry().lock();
        map.get(&(port, name.to_string())).cloned()
    }
    .ok_or_else(|| format!("ERR CDC subscription '{}' not found", name))?;

    // Fast path: already caught up.
    if sub.applied_lsn.load(Ordering::Acquire) >= target_lsn {
        return Ok(true);
    }
    if timeout_ms == 0 {
        return Ok(false);
    }

    // Slow path: register waiter under lock, re-checking applied_lsn to avoid lost wakeup.
    let (tx, rx) = flume::bounded::<()>(1);
    {
        let mut waiters = sub.waiters.lock();
        if sub.applied_lsn.load(Ordering::Acquire) >= target_lsn {
            return Ok(true);
        }
        waiters.push((target_lsn, tx));
    }

    match monoio::time::timeout(Duration::from_millis(timeout_ms), rx.recv_async()).await {
        Ok(Ok(())) => Ok(true),
        Ok(Err(_)) => Ok(sub.applied_lsn.load(Ordering::Acquire) >= target_lsn),
        Err(_) => Ok(sub.applied_lsn.load(Ordering::Acquire) >= target_lsn),
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL v3 Streaming Replication Worker Thread
// ---------------------------------------------------------------------------

fn pg_now_us() -> i64 {
    let unix_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    unix_us - PG_EPOCH_UNIX_US
}

fn write_startup_message(stream: &mut TcpStream, conn: &PgConnInfo) -> io::Result<()> {
    let mut body = Vec::with_capacity(128);
    // Protocol 3.0 = 196608 (0x0003_0000)
    body.extend_from_slice(&196608_i32.to_be_bytes());
    for (k, v) in [
        ("user", conn.user.as_str()),
        ("database", conn.database.as_str()),
        ("replication", "database"),
    ] {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);

    let total_len = (4 + body.len()) as i32;
    stream.write_all(&total_len.to_be_bytes())?;
    stream.write_all(&body)?;
    stream.flush()
}

fn write_password_message(stream: &mut TcpStream, password: &str) -> io::Result<()> {
    let len = (4 + password.len() + 1) as i32;
    let mut buf = Vec::with_capacity(1 + len as usize);
    buf.push(b'p');
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(password.as_bytes());
    buf.push(0);
    stream.write_all(&buf)?;
    stream.flush()
}

fn write_simple_query(stream: &mut TcpStream, sql: &str) -> io::Result<()> {
    let len = (4 + sql.len() + 1) as i32;
    let mut buf = Vec::with_capacity(1 + len as usize);
    buf.push(b'Q');
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(sql.as_bytes());
    buf.push(0);
    stream.write_all(&buf)?;
    stream.flush()
}

fn write_standby_status_update(stream: &mut TcpStream, lsn: u64) -> io::Result<()> {
    // CopyData ('d') containing Standby Status Update ('r', 34 bytes).
    let mut payload = [0u8; 34];
    payload[0] = b'r';
    payload[1..9].copy_from_slice(&lsn.to_be_bytes()); // write_lsn
    payload[9..17].copy_from_slice(&lsn.to_be_bytes()); // flush_lsn
    payload[17..25].copy_from_slice(&lsn.to_be_bytes()); // apply_lsn
    payload[25..33].copy_from_slice(&pg_now_us().to_be_bytes()); // client_time_us
    payload[33] = 0; // reply_requested = 0

    let len = (4 + payload.len()) as i32;
    let mut frame = Vec::with_capacity(1 + len as usize);
    frame.push(b'd');
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&payload);
    stream.write_all(&frame)?;
    stream.flush()
}

fn read_pg_message(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr)?;
    let tag = hdr[0];
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    if len < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid PG message length {}", len),
        ));
    }
    let payload_len = (len - 4) as usize;
    let mut payload = vec![0u8; payload_len];
    if payload_len > 0 {
        stream.read_exact(&mut payload)?;
    }
    Ok((tag, payload))
}

fn parse_pg_error_response(payload: &[u8]) -> String {
    let mut pos = 0;
    let mut message = None;
    while pos < payload.len() {
        let field_type = payload[pos];
        pos += 1;
        if field_type == 0 {
            break;
        }
        let start = pos;
        while pos < payload.len() && payload[pos] != 0 {
            pos += 1;
        }
        let val = String::from_utf8_lossy(&payload[start..pos]).into_owned();
        if pos < payload.len() {
            pos += 1;
        }
        if field_type == b'M' {
            message = Some(val);
        }
    }
    message.unwrap_or_else(|| "PostgreSQL ErrorResponse".to_string())
}

#[derive(Debug, Clone)]
struct RelationMeta {
    namespace: String,
    name: String,
    columns: Vec<PgColumn>,
}

impl RelationMeta {
    fn matches_table(&self, configured: &str) -> bool {
        if configured == "*" {
            return true;
        }
        if configured.contains('.') {
            format!("{}.{}", self.namespace, self.name).eq_ignore_ascii_case(configured)
        } else {
            self.name.eq_ignore_ascii_case(configured)
        }
    }
}

fn apply_tx_ops(
    sub: &CdcSubscription,
    relations: &HashMap<u32, RelationMeta>,
    ops: &[PgOutputMsg],
    resp: &mut RespClient,
) -> Result<u64, String> {
    let mut applied = 0u64;
    let table = &sub.config.table;
    let tpl = &sub.config.key_template;

    for op in ops {
        match op {
            PgOutputMsg::Insert { rel_id, values } => {
                let Some(rel) = relations.get(rel_id) else {
                    continue;
                };
                if !rel.matches_table(table) {
                    continue;
                }
                let key = interpolate_key(tpl, &rel.columns, values)?;
                apply_upsert(sub.config.format, &key, &rel.columns, values, None, resp)?;
                applied += 1;
            }
            PgOutputMsg::Update {
                rel_id,
                old_values,
                new_values,
            } => {
                let Some(rel) = relations.get(rel_id) else {
                    continue;
                };
                if !rel.matches_table(table) {
                    continue;
                }
                let new_key = interpolate_key_with_fallback(
                    tpl,
                    &rel.columns,
                    new_values,
                    old_values.as_deref(),
                )?;
                if let Some(old_vals) = old_values
                    && let Ok(old_key) = interpolate_key(tpl, &rel.columns, old_vals)
                    && old_key != new_key
                {
                    resp.queue(&[b"DEL", old_key.as_bytes()]);
                }
                apply_upsert(
                    sub.config.format,
                    &new_key,
                    &rel.columns,
                    new_values,
                    old_values.as_deref(),
                    resp,
                )?;
                applied += 1;
            }
            PgOutputMsg::Delete { rel_id, old_values } => {
                let Some(rel) = relations.get(rel_id) else {
                    continue;
                };
                if !rel.matches_table(table) {
                    continue;
                }
                let key = interpolate_key(tpl, &rel.columns, old_values)?;
                resp.queue(&[b"DEL", key.as_bytes()]);
                applied += 1;
            }
            PgOutputMsg::Truncate { rel_ids } => {
                for rid in rel_ids {
                    if let Some(rel) = relations.get(rid)
                        && rel.matches_table(table)
                    {
                        applied += 1;
                    }
                }
            }
            _ => {}
        }
    }

    resp.flush_pipeline()?;
    Ok(applied)
}

fn apply_upsert(
    format: CdcFormat,
    key: &str,
    columns: &[PgColumn],
    values: &[PgTupleValue],
    old_values: Option<&[PgTupleValue]>,
    resp: &mut RespClient,
) -> Result<(), String> {
    match format {
        CdcFormat::Invalidate => {
            resp.queue(&[b"DEL", key.as_bytes()]);
            Ok(())
        }
        CdcFormat::UpdateExisting => {
            let exists = resp.exec(&[b"EXISTS", key.as_bytes()])?.unwrap_or(0);
            if exists > 0 {
                apply_hash_upsert(key, columns, values, resp)?;
            }
            Ok(())
        }
        CdcFormat::Hash => apply_hash_upsert(key, columns, values, resp),
        CdcFormat::Json => {
            let mut obj = serde_json::Map::with_capacity(columns.len());
            for (i, col) in columns.iter().enumerate() {
                match values.get(i) {
                    Some(PgTupleValue::Text(s)) => {
                        obj.insert(col.name.clone(), serde_json::Value::String(s.clone()));
                    }
                    Some(PgTupleValue::Null) => {
                        obj.insert(col.name.clone(), serde_json::Value::Null);
                    }
                    Some(PgTupleValue::Unchanged) => {
                        if let Some(PgTupleValue::Text(s)) = old_values.and_then(|fb| fb.get(i)) {
                            obj.insert(col.name.clone(), serde_json::Value::String(s.clone()));
                        }
                    }
                    None => {}
                }
            }
            let json_str = serde_json::Value::Object(obj).to_string();
            resp.queue(&[b"SET", key.as_bytes(), json_str.as_bytes()]);
            Ok(())
        }
    }
}

fn apply_hash_upsert(
    key: &str,
    columns: &[PgColumn],
    values: &[PgTupleValue],
    resp: &mut RespClient,
) -> Result<(), String> {
    let mut hset_args: Vec<&[u8]> = Vec::with_capacity(2 + columns.len() * 2);
    hset_args.push(b"HSET");
    hset_args.push(key.as_bytes());

    let mut hdel_args: Vec<&[u8]> = Vec::new();

    for (i, col) in columns.iter().enumerate() {
        match values.get(i) {
            Some(PgTupleValue::Text(s)) => {
                hset_args.push(col.name.as_bytes());
                hset_args.push(s.as_bytes());
            }
            Some(PgTupleValue::Null) => {
                if hdel_args.is_empty() {
                    hdel_args.push(b"HDEL");
                    hdel_args.push(key.as_bytes());
                }
                hdel_args.push(col.name.as_bytes());
            }
            Some(PgTupleValue::Unchanged) | None => {}
        }
    }

    if hset_args.len() > 2 {
        resp.queue(&hset_args);
    }
    if hdel_args.len() > 2 {
        resp.queue(&hdel_args);
    }
    Ok(())
}

fn run_single_session(port: u16, sub: &CdcSubscription, conn: &PgConnInfo) -> Result<(), String> {
    let addr = format!("{}:{}", conn.host, conn.port);
    let mut stream =
        TcpStream::connect(&addr).map_err(|e| format!("PG connect to {} failed: {}", addr, e))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    write_startup_message(&mut stream, conn)
        .map_err(|e| format!("PG startup write failed: {}", e))?;

    // Auth + ReadyForQuery handshake.
    loop {
        let (tag, payload) =
            read_pg_message(&mut stream).map_err(|e| format!("PG handshake read failed: {}", e))?;
        match tag {
            b'R' => {
                if payload.len() < 4 {
                    return Err("truncated Authentication message".into());
                }
                let auth_type =
                    i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                match auth_type {
                    0 => {} // AuthenticationOk
                    3 => {
                        // AuthenticationCleartextPassword
                        write_password_message(&mut stream, &conn.password)
                            .map_err(|e| format!("PG password write failed: {}", e))?;
                    }
                    5 => {
                        // AuthenticationMD5Password
                        if payload.len() < 8 {
                            return Err("truncated MD5 salt in Authentication message".into());
                        }
                        let salt = [payload[4], payload[5], payload[6], payload[7]];
                        let hashed = pg_md5_password(&conn.user, &conn.password, salt);
                        write_password_message(&mut stream, &hashed)
                            .map_err(|e| format!("PG MD5 password write failed: {}", e))?;
                    }
                    other => {
                        return Err(format!("unsupported PG auth type {}", other));
                    }
                }
            }
            b'Z' => break, // ReadyForQuery
            b'E' => return Err(parse_pg_error_response(&payload)),
            b'S' | b'K' | b'N' => {}
            _ => {}
        }
    }

    let resume_lsn = sub.applied_lsn.load(Ordering::Acquire);
    let start_sql = format!(
        "START_REPLICATION SLOT {} LOGICAL {} (proto_version '1', publication_names '{}')",
        sub.config.slot,
        format_lsn(resume_lsn),
        sub.config.publication
    );
    write_simple_query(&mut stream, &start_sql)
        .map_err(|e| format!("START_REPLICATION write failed: {}", e))?;

    // Wait for CopyBothResponse ('W').
    loop {
        let (tag, payload) = read_pg_message(&mut stream)
            .map_err(|e| format!("START_REPLICATION response failed: {}", e))?;
        match tag {
            b'W' => break,
            b'E' => return Err(parse_pg_error_response(&payload)),
            b'N' | b'S' => {}
            other => {
                return Err(format!(
                    "unexpected PG message '{}' waiting for CopyBothResponse",
                    other as char
                ));
            }
        }
    }

    // Switch to short read timeout for responsive pause/stop handling.
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    if sub.paused.load(Ordering::Acquire) {
        sub.set_state(CdcState::Paused);
    } else {
        sub.set_state(CdcState::Streaming);
    }

    let mut relations: HashMap<u32, RelationMeta> = HashMap::new();
    let mut tx_ops: Vec<PgOutputMsg> = Vec::new();
    let mut resp = RespClient::new(port);

    while !sub.stopped.load(Ordering::Acquire) {
        if sub.paused.load(Ordering::Acquire) {
            sub.set_state(CdcState::Paused);
            std::thread::sleep(Duration::from_millis(50));
            continue;
        }
        if sub.get_state() == CdcState::Paused {
            sub.set_state(CdcState::Streaming);
        }

        let (tag, payload) = match read_pg_message(&mut stream) {
            Ok(msg) => msg,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                if sub.stopped.load(Ordering::Acquire) {
                    return Ok(());
                }
                return Err(format!("PG stream read failed: {}", e));
            }
        };

        match tag {
            b'd' => {
                if payload.is_empty() {
                    continue;
                }
                match payload[0] {
                    b'w' => {
                        // XLogData: 1 byte tag + 8 wal_start + 8 wal_end + 8 server_time_us + data
                        if payload.len() < 25 {
                            return Err("truncated XLogData payload".into());
                        }
                        let wal_start = u64::from_be_bytes(payload[1..9].try_into().unwrap());
                        let wal_end = u64::from_be_bytes(payload[9..17].try_into().unwrap());
                        let server_time_us =
                            i64::from_be_bytes(payload[17..25].try_into().unwrap());
                        let pg_data = &payload[25..];

                        let msg = parse_pgoutput_message(pg_data)?;
                        match msg {
                            PgOutputMsg::Relation {
                                rel_id,
                                namespace,
                                name,
                                columns,
                            } => {
                                relations.insert(
                                    rel_id,
                                    RelationMeta {
                                        namespace,
                                        name,
                                        columns,
                                    },
                                );
                            }
                            PgOutputMsg::Begin { .. } => {
                                tx_ops.clear();
                            }
                            PgOutputMsg::Insert { .. }
                            | PgOutputMsg::Update { .. }
                            | PgOutputMsg::Delete { .. }
                            | PgOutputMsg::Truncate { .. } => {
                                tx_ops.push(msg);
                            }
                            PgOutputMsg::Commit {
                                commit_lsn,
                                end_lsn,
                            } => {
                                let count = apply_tx_ops(sub, &relations, &tx_ops, &mut resp)?;
                                tx_ops.clear();

                                let new_lsn = if end_lsn > 0 {
                                    end_lsn
                                } else if commit_lsn > 0 {
                                    commit_lsn
                                } else {
                                    wal_end.max(wal_start)
                                };
                                sub.events_applied.fetch_add(count, Ordering::Relaxed);
                                if server_time_us > 0 {
                                    let lag_us = (pg_now_us() - server_time_us).max(0);
                                    sub.lag_ms.store(lag_us / 1000, Ordering::Relaxed);
                                }
                                sub.advance_lsn(new_lsn);
                            }
                        }
                    }
                    b'k' if payload.len() >= 18 => {
                        // PrimaryKeepalive: 1 tag + 8 wal_end + 8 server_time_us + 1 reply_requested
                        let server_time_us = i64::from_be_bytes(payload[9..17].try_into().unwrap());
                        let reply_requested = payload[17];
                        if server_time_us > 0 {
                            let lag_us = (pg_now_us() - server_time_us).max(0);
                            sub.lag_ms.store(lag_us / 1000, Ordering::Relaxed);
                        }
                        if reply_requested != 0 {
                            let lsn = sub.applied_lsn.load(Ordering::Acquire);
                            write_standby_status_update(&mut stream, lsn)
                                .map_err(|e| format!("keepalive reply failed: {}", e))?;
                        }
                    }
                    _ => {}
                }
            }
            b'c' => {
                // CopyDone
                return Ok(());
            }
            b'E' => return Err(parse_pg_error_response(&payload)),
            _ => {}
        }
    }

    Ok(())
}

fn spawn_cdc_worker(port: u16, sub: Arc<CdcSubscription>, conn: PgConnInfo) {
    let thread_name = format!("rudis-cdc-{}", sub.config.name);
    let _ = std::thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            let mut backoff_ms = 50u64;
            while !sub.stopped.load(Ordering::Acquire) {
                match run_single_session(port, &sub, &conn) {
                    Ok(()) => {
                        backoff_ms = 50;
                        if sub.stopped.load(Ordering::Acquire) {
                            break;
                        }
                        sub.set_state(CdcState::Reconnecting);
                    }
                    Err(_) => {
                        if sub.stopped.load(Ordering::Acquire) {
                            break;
                        }
                        sub.errors.fetch_add(1, Ordering::Relaxed);
                        sub.set_state(CdcState::Reconnecting);
                    }
                }

                // Interruptible exponential backoff sleep.
                let mut slept = 0u64;
                while slept < backoff_ms && !sub.stopped.load(Ordering::Acquire) {
                    let step = (backoff_ms - slept).min(50);
                    std::thread::sleep(Duration::from_millis(step));
                    slept += step;
                }
                backoff_ms = (backoff_ms * 2).min(2000);
            }
            sub.set_state(CdcState::Stopped);
        });
}

// ---------------------------------------------------------------------------
// RESP Command Dispatcher (`CDC.*`)
// ---------------------------------------------------------------------------

fn write_bulk(out: &mut Vec<u8>, s: &str) {
    use std::io::Write as _;
    let _ = write!(out, "${}\r\n{}\r\n", s.len(), s);
}

fn write_err(out: &mut Vec<u8>, msg: &str) {
    if msg.starts_with("ERR ") {
        out.extend_from_slice(format!("-{}\r\n", msg).as_bytes());
    } else {
        out.extend_from_slice(format!("-ERR {}\r\n", msg).as_bytes());
    }
}

/// Executes `CDC.*` commands (`CDC.CREATE`, `CDC.STATUS`, `CDC.LIST`, `CDC.PAUSE`,
/// `CDC.RESUME`, `CDC.DROP`, `CDC.WAIT`).
pub async fn run_for_port(port: u16, cmd: &str, args: &[Bytes], out: &mut Vec<u8>) {
    match cmd {
        "CDC.CREATE" => exec_create(port, args, out),
        "CDC.STATUS" => exec_status(port, args, out),
        "CDC.LIST" => exec_list(port, args, out),
        "CDC.PAUSE" => exec_pause(port, args, out),
        "CDC.RESUME" => exec_resume(port, args, out),
        "CDC.DROP" => exec_drop(port, args, out),
        "CDC.WAIT" => exec_wait(port, args, out).await,
        _ => write_err(out, &format!("unknown CDC command '{}'", cmd)),
    }
}

fn exec_create(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.is_empty() {
        write_err(out, "wrong number of arguments for 'cdc.create' command");
        return;
    }
    let name = match std::str::from_utf8(&args[0]) {
        Ok(s) if !s.is_empty() => s.to_string(),
        _ => {
            write_err(out, "invalid CDC subscription name");
            return;
        }
    };

    let mut source_url: Option<String> = None;
    let mut slot: Option<String> = None;
    let mut publication: Option<String> = None;
    let mut table: Option<String> = None;
    let mut key_template: Option<String> = None;
    let mut format = CdcFormat::Hash;
    let mut start_lsn = 0u64;
    let mut consistency = CdcConsistency::Eventual;

    let mut i = 1;
    while i < args.len() {
        let kw = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_ascii_uppercase(),
            Err(_) => {
                write_err(out, "non-UTF8 argument in CDC.CREATE");
                return;
            }
        };
        i += 1;
        let next_str = |idx: &mut usize| -> Result<String, String> {
            if *idx >= args.len() {
                return Err(format!("missing value for CDC.CREATE option '{}'", kw));
            }
            let s = std::str::from_utf8(&args[*idx])
                .map_err(|_| format!("non-UTF8 value for '{}'", kw))?
                .to_string();
            *idx += 1;
            Ok(s)
        };

        match kw.as_str() {
            "SOURCE" => match next_str(&mut i) {
                Ok(v) => source_url = Some(v),
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SLOT" => match next_str(&mut i) {
                Ok(v) => slot = Some(v),
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "PUBLICATION" => match next_str(&mut i) {
                Ok(v) => publication = Some(v),
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "TABLE" => match next_str(&mut i) {
                Ok(v) => table = Some(v),
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "KEY" => match next_str(&mut i) {
                Ok(v) => key_template = Some(v),
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "FORMAT" => match next_str(&mut i).and_then(|v| CdcFormat::parse(&v)) {
                Ok(f) => format = f,
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "STARTLSN" => match next_str(&mut i).and_then(|v| parse_lsn(&v)) {
                Ok(lsn) => start_lsn = lsn,
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "CONSISTENCY" => match next_str(&mut i) {
                Ok(mode) => match mode.to_ascii_uppercase().as_str() {
                    "EVENTUAL" => consistency = CdcConsistency::Eventual,
                    "STRONG" => consistency = CdcConsistency::Strong,
                    "BOUNDED" => match next_str(&mut i).and_then(|v| {
                        v.parse::<u64>()
                            .map_err(|_| format!("invalid BOUNDED ms '{}'", v))
                    }) {
                        Ok(ms) => consistency = CdcConsistency::Bounded(ms),
                        Err(e) => {
                            write_err(out, &e);
                            return;
                        }
                    },
                    _ => {
                        write_err(
                            out,
                            &format!(
                                "invalid CONSISTENCY '{}': expected EVENTUAL|BOUNDED <ms>|STRONG",
                                mode
                            ),
                        );
                        return;
                    }
                },
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            other => {
                write_err(out, &format!("unknown CDC.CREATE option '{}'", other));
                return;
            }
        }
    }

    let (Some(source_url), Some(slot), Some(publication), Some(table), Some(key_template)) =
        (source_url, slot, publication, table, key_template)
    else {
        write_err(
            out,
            "CDC.CREATE requires SOURCE, SLOT, PUBLICATION, TABLE, and KEY",
        );
        return;
    };

    let conn_info = match parse_postgres_url(&source_url) {
        Ok(c) => c,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };

    let config = CdcConfig {
        name: name.clone(),
        source_url,
        slot,
        publication,
        table,
        key_template,
        format,
        start_lsn,
        consistency,
    };
    let sub = Arc::new(CdcSubscription::new(config));

    {
        let mut map = registry().lock();
        if map.contains_key(&(port, name.clone())) {
            write_err(out, &format!("CDC subscription '{}' already exists", name));
            return;
        }
        map.insert((port, name), sub.clone());
    }

    spawn_cdc_worker(port, sub, conn_info);
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_status(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        write_err(out, "wrong number of arguments for 'cdc.status' command");
        return;
    }
    let Ok(name) = std::str::from_utf8(&args[0]) else {
        write_err(out, "invalid CDC subscription name");
        return;
    };
    let sub = {
        let map = registry().lock();
        map.get(&(port, name.to_string())).cloned()
    };
    let Some(sub) = sub else {
        write_err(out, &format!("CDC subscription '{}' not found", name));
        return;
    };

    let applied_lsn = format_lsn(sub.applied_lsn.load(Ordering::Acquire));
    let events_applied = sub.events_applied.load(Ordering::Relaxed).to_string();
    let errors = sub.errors.load(Ordering::Relaxed).to_string();
    let lag_ms = sub.lag_ms.load(Ordering::Relaxed).to_string();
    let consistency = sub.config.consistency.format();

    out.extend_from_slice(b"*18\r\n");
    write_bulk(out, "name");
    write_bulk(out, &sub.config.name);
    write_bulk(out, "state");
    write_bulk(out, sub.get_state().as_str());
    write_bulk(out, "table");
    write_bulk(out, &sub.config.table);
    write_bulk(out, "format");
    write_bulk(out, sub.config.format.as_str());
    write_bulk(out, "consistency");
    write_bulk(out, &consistency);
    write_bulk(out, "applied_lsn");
    write_bulk(out, &applied_lsn);
    write_bulk(out, "events_applied");
    write_bulk(out, &events_applied);
    write_bulk(out, "errors");
    write_bulk(out, &errors);
    write_bulk(out, "lag_ms");
    write_bulk(out, &lag_ms);
}

fn exec_list(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if !args.is_empty() {
        write_err(out, "wrong number of arguments for 'cdc.list' command");
        return;
    }
    let mut names: Vec<String> = {
        let map = registry().lock();
        map.keys()
            .filter(|(p, _)| *p == port)
            .map(|(_, n)| n.clone())
            .collect()
    };
    names.sort();
    out.extend_from_slice(format!("*{}\r\n", names.len()).as_bytes());
    for n in names {
        write_bulk(out, &n);
    }
}

fn exec_pause(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        write_err(out, "wrong number of arguments for 'cdc.pause' command");
        return;
    }
    let Ok(name) = std::str::from_utf8(&args[0]) else {
        write_err(out, "invalid CDC subscription name");
        return;
    };
    let sub = {
        let map = registry().lock();
        map.get(&(port, name.to_string())).cloned()
    };
    let Some(sub) = sub else {
        write_err(out, &format!("CDC subscription '{}' not found", name));
        return;
    };
    sub.paused.store(true, Ordering::Release);
    sub.set_state(CdcState::Paused);
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_resume(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        write_err(out, "wrong number of arguments for 'cdc.resume' command");
        return;
    }
    let Ok(name) = std::str::from_utf8(&args[0]) else {
        write_err(out, "invalid CDC subscription name");
        return;
    };
    let sub = {
        let map = registry().lock();
        map.get(&(port, name.to_string())).cloned()
    };
    let Some(sub) = sub else {
        write_err(out, &format!("CDC subscription '{}' not found", name));
        return;
    };
    sub.paused.store(false, Ordering::Release);
    if sub.get_state() == CdcState::Paused {
        sub.set_state(CdcState::Streaming);
    }
    out.extend_from_slice(b"+OK\r\n");
}

fn exec_drop(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 1 {
        write_err(out, "wrong number of arguments for 'cdc.drop' command");
        return;
    }
    let Ok(name) = std::str::from_utf8(&args[0]) else {
        write_err(out, "invalid CDC subscription name");
        return;
    };
    let removed = {
        let mut map = registry().lock();
        map.remove(&(port, name.to_string()))
    };
    let Some(sub) = removed else {
        write_err(out, &format!("CDC subscription '{}' not found", name));
        return;
    };
    sub.stop();
    out.extend_from_slice(b"+OK\r\n");
}

async fn exec_wait(port: u16, args: &[Bytes], out: &mut Vec<u8>) {
    if args.len() != 3 {
        write_err(out, "wrong number of arguments for 'cdc.wait' command");
        return;
    }
    let Ok(name) = std::str::from_utf8(&args[0]) else {
        write_err(out, "invalid CDC subscription name");
        return;
    };
    let target_lsn = match std::str::from_utf8(&args[1])
        .map_err(|_| "invalid LSN".to_string())
        .and_then(parse_lsn)
    {
        Ok(lsn) => lsn,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };
    let timeout_ms = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    {
        Some(ms) => ms,
        None => {
            write_err(out, "invalid timeout_ms for CDC.WAIT");
            return;
        }
    };

    match wait_for_lsn(port, name, target_lsn, timeout_ms).await {
        Ok(true) => out.extend_from_slice(b":1\r\n"),
        Ok(false) => out.extend_from_slice(b":0\r\n"),
        Err(e) => write_err(out, &e),
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_tuple(vals: &[PgTupleValue]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(vals.len() as u16).to_be_bytes());
        for v in vals {
            match v {
                PgTupleValue::Null => buf.push(b'n'),
                PgTupleValue::Unchanged => buf.push(b'u'),
                PgTupleValue::Text(s) => {
                    buf.push(b't');
                    buf.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
            }
        }
        buf
    }

    #[test]
    fn test_lsn_parse_and_format() {
        assert_eq!(parse_lsn("0/0").unwrap(), 0);
        assert_eq!(format_lsn(0), "0/0");

        let lsn = parse_lsn("0/1A2B3C").unwrap();
        assert_eq!(lsn, 0x001A_2B3C);
        assert_eq!(format_lsn(lsn), "0/1A2B3C");

        let hi_lsn = parse_lsn("12/ABCDEF01").unwrap();
        assert_eq!(hi_lsn, (0x12u64 << 32) | 0xABCD_EF01);
        assert_eq!(format_lsn(hi_lsn), "12/ABCDEF01");

        assert!(parse_lsn("invalid").is_err());
        assert!(parse_lsn("0/").is_err());
        assert!(parse_lsn("/123").is_err());
        assert!(parse_lsn("0/1/2").is_err());
    }

    #[test]
    fn test_parse_pgoutput_relation_begin_insert_update_delete_commit() {
        // Relation
        let mut rel = Vec::new();
        rel.push(b'R');
        rel.extend_from_slice(&16384u32.to_be_bytes());
        rel.extend_from_slice(b"public\0");
        rel.extend_from_slice(b"users\0");
        rel.push(b'd'); // replica identity default
        rel.extend_from_slice(&2u16.to_be_bytes());
        // col 0: id (key)
        rel.push(1);
        rel.extend_from_slice(b"id\0");
        rel.extend_from_slice(&23u32.to_be_bytes());
        rel.extend_from_slice(&(-1i32).to_be_bytes());
        // col 1: name
        rel.push(0);
        rel.extend_from_slice(b"name\0");
        rel.extend_from_slice(&25u32.to_be_bytes());
        rel.extend_from_slice(&(-1i32).to_be_bytes());

        assert_eq!(
            parse_pgoutput_message(&rel).unwrap(),
            PgOutputMsg::Relation {
                rel_id: 16384,
                namespace: "public".into(),
                name: "users".into(),
                columns: vec![
                    PgColumn {
                        name: "id".into(),
                        type_oid: 23,
                        is_key: true,
                    },
                    PgColumn {
                        name: "name".into(),
                        type_oid: 25,
                        is_key: false,
                    },
                ],
            }
        );

        // Begin
        let mut begin = Vec::new();
        begin.push(b'B');
        begin.extend_from_slice(&0x100u64.to_be_bytes());
        begin.extend_from_slice(&123456789i64.to_be_bytes());
        begin.extend_from_slice(&77u32.to_be_bytes());
        assert_eq!(
            parse_pgoutput_message(&begin).unwrap(),
            PgOutputMsg::Begin {
                final_lsn: 0x100,
                commit_ts_us: 123456789,
                xid: 77,
            }
        );

        // Insert
        let mut ins = Vec::new();
        ins.push(b'I');
        ins.extend_from_slice(&16384u32.to_be_bytes());
        ins.push(b'N');
        ins.extend_from_slice(&encode_tuple(&[
            PgTupleValue::Text("42".into()),
            PgTupleValue::Text("Alice".into()),
        ]));
        assert_eq!(
            parse_pgoutput_message(&ins).unwrap(),
            PgOutputMsg::Insert {
                rel_id: 16384,
                values: vec![
                    PgTupleValue::Text("42".into()),
                    PgTupleValue::Text("Alice".into()),
                ],
            }
        );

        // Update with old key tuple
        let mut upd = Vec::new();
        upd.push(b'U');
        upd.extend_from_slice(&16384u32.to_be_bytes());
        upd.push(b'K');
        upd.extend_from_slice(&encode_tuple(&[
            PgTupleValue::Text("42".into()),
            PgTupleValue::Null,
        ]));
        upd.push(b'N');
        upd.extend_from_slice(&encode_tuple(&[
            PgTupleValue::Text("42".into()),
            PgTupleValue::Text("Alicia".into()),
        ]));
        assert_eq!(
            parse_pgoutput_message(&upd).unwrap(),
            PgOutputMsg::Update {
                rel_id: 16384,
                old_values: Some(vec![PgTupleValue::Text("42".into()), PgTupleValue::Null]),
                new_values: vec![
                    PgTupleValue::Text("42".into()),
                    PgTupleValue::Text("Alicia".into()),
                ],
            }
        );

        // Delete
        let mut del = Vec::new();
        del.push(b'D');
        del.extend_from_slice(&16384u32.to_be_bytes());
        del.push(b'K');
        del.extend_from_slice(&encode_tuple(&[
            PgTupleValue::Text("42".into()),
            PgTupleValue::Null,
        ]));
        assert_eq!(
            parse_pgoutput_message(&del).unwrap(),
            PgOutputMsg::Delete {
                rel_id: 16384,
                old_values: vec![PgTupleValue::Text("42".into()), PgTupleValue::Null],
            }
        );

        // Commit
        let mut commit = Vec::new();
        commit.push(b'C');
        commit.push(0);
        commit.extend_from_slice(&0x100u64.to_be_bytes());
        commit.extend_from_slice(&0x200u64.to_be_bytes());
        commit.extend_from_slice(&123456789i64.to_be_bytes());
        assert_eq!(
            parse_pgoutput_message(&commit).unwrap(),
            PgOutputMsg::Commit {
                commit_lsn: 0x100,
                end_lsn: 0x200,
            }
        );
    }

    #[test]
    fn test_key_template_interpolation() {
        let cols = vec![
            PgColumn {
                name: "tenant_id".into(),
                type_oid: 25,
                is_key: true,
            },
            PgColumn {
                name: "order_id".into(),
                type_oid: 23,
                is_key: true,
            },
            PgColumn {
                name: "total".into(),
                type_oid: 23,
                is_key: false,
            },
        ];
        let vals = vec![
            PgTupleValue::Text("acme".into()),
            PgTupleValue::Text("9001".into()),
            PgTupleValue::Null,
        ];
        assert_eq!(
            interpolate_key("order:{tenant_id}:{order_id}", &cols, &vals).unwrap(),
            "order:acme:9001"
        );
        assert!(interpolate_key("order:{missing}", &cols, &vals).is_err());
        assert!(interpolate_key("order:{total}", &cols, &vals).is_err());
    }

    #[test]
    fn test_pg_md5_and_url_parse() {
        // RFC 1321 test vector: MD5("abc") = 900150983cd24fb0d6963f7d28e17f72
        assert_eq!(md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");

        let info = parse_postgres_url("postgres://alice:secret@127.0.0.1:5433/appdb").unwrap();
        assert_eq!(info.user, "alice");
        assert_eq!(info.password, "secret");
        assert_eq!(info.host, "127.0.0.1");
        assert_eq!(info.port, 5433);
        assert_eq!(info.database, "appdb");
    }
}
