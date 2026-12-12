//! Native built-in PostgreSQL & MySQL CDC self-maintaining cache.
//!
//! - PostgreSQL: connects directly over the v3 streaming replication wire protocol
//!   (`replication=database`), supports optional initial `SELECT *` snapshot, decodes
//!   `pgoutput` binary WAL messages, and applies committed transactions atomically to
//!   Rudis via local loopback RESP commands.
//! - MySQL: connects directly over the v10 wire protocol (`mysql_native_password`),
//!   sends `COM_BINLOG_DUMP`, decodes Binlog v4 row events (`TABLE_MAP_EVENT`,
//!   `WRITE_ROWS_EVENT_V2`, `UPDATE_ROWS_EVENT_V2`, `DELETE_ROWS_EVENT_V2`, `XID_EVENT`),
//!   and applies committed transactions atomically to Rudis.

use bytes::Bytes;
use parking_lot::Mutex;
use ring::digest::{Context as Sha256Context, SHA256, digest as ring_digest};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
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

    fn read_i16(&mut self) -> Result<i16, String> {
        Ok(self.read_u16()? as i16)
    }

    fn read_u16_le(&mut self) -> Result<u16, String> {
        if self.pos + 2 > self.buf.len() {
            return Err("unexpected EOF reading u16 LE".into());
        }
        let v = u16::from_le_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
        self.pos += 2;
        Ok(v)
    }

    fn read_u32_le(&mut self) -> Result<u32, String> {
        if self.pos + 4 > self.buf.len() {
            return Err("unexpected EOF reading u32 LE".into());
        }
        let v = u32::from_le_bytes([
            self.buf[self.pos],
            self.buf[self.pos + 1],
            self.buf[self.pos + 2],
            self.buf[self.pos + 3],
        ]);
        self.pos += 4;
        Ok(v)
    }

    fn read_u48_le(&mut self) -> Result<u64, String> {
        let b = self.read_bytes(6)?;
        Ok((b[0] as u64)
            | ((b[1] as u64) << 8)
            | ((b[2] as u64) << 16)
            | ((b[3] as u64) << 24)
            | ((b[4] as u64) << 32)
            | ((b[5] as u64) << 40))
    }

    fn read_u64_le(&mut self) -> Result<u64, String> {
        let b = self.read_bytes(8)?;
        Ok(u64::from_le_bytes(b.try_into().unwrap()))
    }

    fn read_lenenc_int(&mut self) -> Result<u64, String> {
        let first = self.read_u8()?;
        match first {
            0..=0xfa => Ok(first as u64),
            0xfc => Ok(self.read_u16_le()? as u64),
            0xfd => {
                let b = self.read_bytes(3)?;
                Ok((b[0] as u64) | ((b[1] as u64) << 8) | ((b[2] as u64) << 16))
            }
            0xfe => self.read_u64_le(),
            other => Err(format!("invalid MySQL lenenc int prefix 0x{:02X}", other)),
        }
    }

    fn read_lenenc_string(&mut self) -> Result<String, String> {
        let len = self.read_lenenc_int()? as usize;
        let raw = self.read_bytes(len)?;
        Ok(String::from_utf8_lossy(raw).into_owned())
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
// Source URL parser (PostgreSQL & MySQL) & authentication helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CdcDialect {
    Postgres,
    Mysql,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CdcTlsMode {
    Disabled,
    /// Encrypt over TLS without certificate verification (only when explicitly requested
    /// via `sslmode=require`, `sslmode=verify-none`, `ssl=true`, or `ssl-mode=REQUIRED`).
    RequireNoVerify,
    /// Encrypt over TLS and verify the server certificate chain (without hostname check).
    VerifyCa,
    /// Encrypt over TLS and verify both certificate chain and server hostname.
    VerifyFull,
}

#[derive(Debug, Clone)]
struct CdcConnInfo {
    dialect: CdcDialect,
    user: String,
    password: String,
    host: String,
    port: u16,
    database: String,
    tls_mode: CdcTlsMode,
    ssl_root_cert: Option<PathBuf>,
}

fn parse_source_url(url: &str) -> Result<CdcConnInfo, String> {
    let (dialect, rest, default_user, default_port, default_db, mut tls_mode) = if let Some(r) = url
        .strip_prefix("postgres+tls://")
        .or_else(|| url.strip_prefix("postgresql+tls://"))
    {
        (
            CdcDialect::Postgres,
            r,
            "postgres",
            5432u16,
            "postgres",
            CdcTlsMode::VerifyFull,
        )
    } else if let Some(r) = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"))
    {
        (
            CdcDialect::Postgres,
            r,
            "postgres",
            5432u16,
            "postgres",
            CdcTlsMode::Disabled,
        )
    } else if let Some(r) = url.strip_prefix("mysql+tls://") {
        (
            CdcDialect::Mysql,
            r,
            "root",
            3306u16,
            "",
            CdcTlsMode::VerifyFull,
        )
    } else if let Some(r) = url.strip_prefix("mysql://") {
        (
            CdcDialect::Mysql,
            r,
            "root",
            3306u16,
            "",
            CdcTlsMode::Disabled,
        )
    } else {
        return Err(format!(
            "invalid CDC source URL '{}': must start with postgres://, postgresql://, postgres+tls://, postgresql+tls://, mysql://, or mysql+tls://",
            url
        ));
    };

    let (before_query, query_opt) = match rest.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (rest, None),
    };

    let (authority, path_part) = match before_query.find('/') {
        Some(idx) => (&before_query[..idx], &before_query[idx + 1..]),
        None => (before_query, default_db),
    };
    let database = if path_part.is_empty() {
        default_db.to_string()
    } else {
        path_part.to_string()
    };

    let mut ssl_root_cert: Option<PathBuf> = None;
    if let Some(query) = query_opt {
        for pair in query.split('&').filter(|s| !s.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let key_lc = k.to_ascii_lowercase();
            let val_lc = v.to_ascii_lowercase();
            match key_lc.as_str() {
                "sslmode" | "ssl-mode" | "ssl_mode" => match val_lc.as_str() {
                    "disable" | "disabled" | "false" | "0" => tls_mode = CdcTlsMode::Disabled,
                    "require" | "required" | "verify-none" | "verify_none" | "prefer" | "allow" => {
                        tls_mode = CdcTlsMode::RequireNoVerify;
                    }
                    "verify-ca" | "verify_ca" => tls_mode = CdcTlsMode::VerifyCa,
                    "verify-full" | "verify_full" | "verify-identity" | "verify_identity" => {
                        tls_mode = CdcTlsMode::VerifyFull;
                    }
                    other => {
                        return Err(format!(
                            "invalid CDC TLS sslmode '{}' in URL '{}'",
                            other, url
                        ));
                    }
                },
                "ssl" => match val_lc.as_str() {
                    "true" | "1" | "yes" | "require" | "required" => {
                        if tls_mode == CdcTlsMode::Disabled {
                            tls_mode = CdcTlsMode::RequireNoVerify;
                        }
                    }
                    "false" | "0" | "no" | "disable" | "disabled" => {
                        tls_mode = CdcTlsMode::Disabled;
                    }
                    other => {
                        return Err(format!("invalid CDC ssl parameter '{}' in URL", other));
                    }
                },
                "sslrootcert" | "ssl-ca" | "ssl_ca" if !v.is_empty() => {
                    ssl_root_cert = Some(PathBuf::from(v));
                    if tls_mode == CdcTlsMode::Disabled {
                        tls_mode = CdcTlsMode::VerifyFull;
                    }
                }
                _ => {}
            }
        }
    }

    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };

    let (user, password) = match userinfo {
        Some(u) => match u.split_once(':') {
            Some((usr, pwd)) => (usr.to_string(), pwd.to_string()),
            None => (u.to_string(), String::new()),
        },
        None => (default_user.to_string(), String::new()),
    };

    let (host, port) = if let Some(stripped) = hostport.strip_prefix('[') {
        let (h, p) = stripped
            .split_once(']')
            .ok_or_else(|| format!("invalid IPv6 host in '{}'", url))?;
        let port = if let Some(p_str) = p.strip_prefix(':') {
            p_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port '{}'", p_str))?
        } else {
            default_port
        };
        (h.to_string(), port)
    } else if let Some((h, p_str)) = hostport.rsplit_once(':') {
        let port = p_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port '{}'", p_str))?;
        (h.to_string(), port)
    } else {
        (hostport.to_string(), default_port)
    };

    if host.is_empty() {
        return Err(format!("missing host in CDC source URL '{}'", url));
    }

    Ok(CdcConnInfo {
        dialect,
        user,
        password,
        host,
        port,
        database,
        tls_mode,
        ssl_root_cert,
    })
}

// ---------------------------------------------------------------------------
// Unified CDC Transport Stream (Plain TCP or rustls ClientConnection)
// ---------------------------------------------------------------------------

/// Permissive certificate verifier used ONLY when the user explicitly requests
/// `sslmode=require` / `sslmode=verify-none` / `ssl=true` / `ssl-mode=REQUIRED`.
#[derive(Debug)]
struct DangerousServerCertVerifier;

impl rustls::client::danger::ServerCertVerifier for DangerousServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

/// Verifies certificate chain against trusted CA roots without checking hostname (`verify-ca`).
#[derive(Debug)]
struct CdcChainOnlyVerifier(Arc<rustls::client::WebPkiServerVerifier>);

impl rustls::client::danger::ServerCertVerifier for CdcChainOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
                | rustls::CertificateError::NotValidForNameContext { .. },
            )) => Ok(rustls::client::danger::ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

fn load_cdc_root_certs(ssl_root_cert: Option<&Path>) -> Result<rustls::RootCertStore, String> {
    let mut roots = rustls::RootCertStore::empty();
    let add_pem_or_der =
        |roots: &mut rustls::RootCertStore, bytes: &[u8], label: &str| -> Result<usize, String> {
            let mut added = 0usize;
            if bytes.windows(11).any(|w| w == b"-----BEGIN ") {
                for cert_res in CertificateDer::pem_slice_iter(bytes) {
                    let cert =
                        cert_res.map_err(|e| format!("invalid PEM cert in {}: {}", label, e))?;
                    if roots.add(cert).is_ok() {
                        added += 1;
                    }
                }
            } else {
                roots
                    .add(CertificateDer::from(bytes.to_vec()))
                    .map_err(|e| format!("invalid DER cert in {}: {}", label, e))?;
                added += 1;
            }
            Ok(added)
        };

    if let Some(ca_path) = ssl_root_cert {
        let bytes = std::fs::read(ca_path)
            .map_err(|e| format!("cannot read sslrootcert {}: {}", ca_path.display(), e))?;
        let added = add_pem_or_der(&mut roots, &bytes, &ca_path.display().to_string())?;
        if added == 0 {
            return Err(format!("no CA certificates found in {}", ca_path.display()));
        }
        return Ok(roots);
    }

    // Fall back to standard OS CA certificate bundles.
    const SYSTEM_CA_PATHS: &[&str] = &[
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
        "/etc/ssl/ca-bundle.pem",
    ];
    for p in SYSTEM_CA_PATHS {
        if let Ok(bytes) = std::fs::read(p)
            && add_pem_or_der(&mut roots, &bytes, p).unwrap_or(0) > 0
        {
            return Ok(roots);
        }
    }
    Err("no CA certificates found; specify sslrootcert=<path> or sslmode=require".into())
}

fn build_cdc_tls_client_config(conn: &CdcConnInfo) -> Result<Arc<rustls::ClientConfig>, String> {
    match conn.tls_mode {
        CdcTlsMode::Disabled => Err("TLS is disabled for this CDC connection".into()),
        CdcTlsMode::RequireNoVerify => {
            let cfg = rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(DangerousServerCertVerifier))
                .with_no_client_auth();
            Ok(Arc::new(cfg))
        }
        CdcTlsMode::VerifyCa => {
            let roots = load_cdc_root_certs(conn.ssl_root_cert.as_deref())?;
            let inner = rustls::client::WebPkiServerVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| format!("failed to build WebPKI verifier: {}", e))?;
            let cfg = rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(CdcChainOnlyVerifier(inner)))
                .with_no_client_auth();
            Ok(Arc::new(cfg))
        }
        CdcTlsMode::VerifyFull => {
            let roots = load_cdc_root_certs(conn.ssl_root_cert.as_deref())?;
            let cfg = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            Ok(Arc::new(cfg))
        }
    }
}

enum CdcStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl CdcStream {
    fn upgrade_tls(tcp: TcpStream, conn: &CdcConnInfo) -> Result<Self, String> {
        let cfg = build_cdc_tls_client_config(conn)?;
        let server_name = ServerName::try_from(conn.host.clone())
            .map_err(|_| format!("invalid TLS server name '{}'", conn.host))?;
        let client_conn = rustls::ClientConnection::new(cfg, server_name)
            .map_err(|e| format!("rustls ClientConnection error: {}", e))?;
        let mut tls = rustls::StreamOwned::new(client_conn, tcp);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .map_err(|e| format!("TLS handshake failed: {}", e))?;
        }
        Ok(Self::Tls(Box::new(tls)))
    }

    fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }

    fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.set_read_timeout(dur),
            Self::Tls(s) => s.get_ref().set_read_timeout(dur),
        }
    }
}

impl Read for CdcStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for CdcStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

#[cfg(test)]
fn parse_postgres_url(url: &str) -> Result<CdcConnInfo, String> {
    let info = parse_source_url(url)?;
    if info.dialect != CdcDialect::Postgres {
        return Err(format!("expected postgres:// URL, got '{}'", url));
    }
    Ok(info)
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
    pub columns: Vec<String>,
    pub snapshot: bool,
}

struct CdcSubscription {
    config: CdcConfig,
    state: AtomicU8,
    applied_lsn: AtomicU64,
    events_applied: AtomicU64,
    snapshot_rows: AtomicU64,
    errors: AtomicU64,
    lag_ms: AtomicI64,
    paused: AtomicBool,
    stopped: AtomicBool,
    snapshot_done: AtomicBool,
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
            snapshot_rows: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            lag_ms: AtomicI64::new(0),
            paused: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            snapshot_done: AtomicBool::new(false),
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
// LSN Checkpoint Persistence
// ---------------------------------------------------------------------------

static CHECKPOINT_DIRS: OnceLock<Mutex<HashMap<u16, PathBuf>>> = OnceLock::new();
static CHECKPOINT_LAST_FLUSH: OnceLock<Mutex<HashMap<u16, Instant>>> = OnceLock::new();

fn checkpoint_dirs() -> &'static Mutex<HashMap<u16, PathBuf>> {
    CHECKPOINT_DIRS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn checkpoint_last_flush() -> &'static Mutex<HashMap<u16, Instant>> {
    CHECKPOINT_LAST_FLUSH.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Configures the directory where `{dir}/rudis_cdc_checkpoints_{port}.json` is persisted.
pub fn set_cdc_checkpoint_dir(port: u16, dir: PathBuf) {
    checkpoint_dirs().lock().insert(port, dir);
}

fn checkpoint_file_path(port: u16) -> Option<PathBuf> {
    if let Some(dir) = checkpoint_dirs().lock().get(&port).cloned() {
        return Some(dir.join(format!("rudis_cdc_checkpoints_{}.json", port)));
    }
    if let Some(env_dir) = std::env::var_os("RUDIS_CDC_CHECKPOINT_DIR")
        && !env_dir.is_empty()
    {
        return Some(PathBuf::from(env_dir).join(format!("rudis_cdc_checkpoints_{}.json", port)));
    }
    None
}

/// Loads the persisted checkpoint LSN for subscription `name` on `port`, if configured and present.
pub fn load_checkpoint_lsn(port: u16, name: &str) -> Option<u64> {
    let path = checkpoint_file_path(port)?;
    let data = std::fs::read(&path).ok()?;
    let map: HashMap<String, u64> = serde_json::from_slice(&data).ok()?;
    map.get(name).copied()
}

/// Persists `{ name -> applied_lsn }` atomically via `.tmp` + `rename`.
/// When `force` is `false`, writes are throttled to at most once per second per port.
fn persist_checkpoints(port: u16, extra: Option<(&str, u64)>, force: bool) {
    let Some(path) = checkpoint_file_path(port) else {
        return;
    };
    let mut last_flush = checkpoint_last_flush().lock();
    if !force
        && let Some(prev) = last_flush.get(&port)
        && prev.elapsed() < Duration::from_secs(1)
    {
        return;
    }

    let mut map: HashMap<String, u64> = std::fs::read(&path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();

    {
        let reg = registry().lock();
        for ((p, name), sub) in reg.iter() {
            if *p == port {
                map.insert(name.clone(), sub.applied_lsn.load(Ordering::Acquire));
            }
        }
    }
    if let Some((name, lsn)) = extra {
        map.insert(name.to_string(), lsn);
    }

    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_vec_pretty(&map) {
        let tmp_path = path.with_extension("json.tmp");
        if std::fs::write(&tmp_path, &json).is_ok() && std::fs::rename(&tmp_path, &path).is_ok() {
            last_flush.insert(port, Instant::now());
        }
    }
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

fn write_startup_message(stream: &mut CdcStream, conn: &CdcConnInfo) -> io::Result<()> {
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

fn write_password_message(stream: &mut CdcStream, password: &str) -> io::Result<()> {
    let len = (4 + password.len() + 1) as i32;
    let mut buf = Vec::with_capacity(1 + len as usize);
    buf.push(b'p');
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(password.as_bytes());
    buf.push(0);
    stream.write_all(&buf)?;
    stream.flush()
}

fn write_simple_query(stream: &mut CdcStream, sql: &str) -> io::Result<()> {
    let len = (4 + sql.len() + 1) as i32;
    let mut buf = Vec::with_capacity(1 + len as usize);
    buf.push(b'Q');
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(sql.as_bytes());
    buf.push(0);
    stream.write_all(&buf)?;
    stream.flush()
}

fn write_standby_status_update(stream: &mut CdcStream, lsn: u64) -> io::Result<()> {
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

fn read_pg_message(stream: &mut CdcStream) -> io::Result<(u8, Vec<u8>)> {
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

fn parse_pg_row_description(payload: &[u8]) -> Result<Vec<PgColumn>, String> {
    let mut c = Cursor::new(payload);
    let ncols = c.read_u16()? as usize;
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let name = c.read_cstring()?;
        let _table_oid = c.read_u32()?;
        let _attr_num = c.read_i16()?;
        let type_oid = c.read_u32()?;
        let _type_size = c.read_i16()?;
        let _type_mod = c.read_i32()?;
        let _format_code = c.read_i16()?;
        cols.push(PgColumn {
            name,
            type_oid,
            is_key: false,
        });
    }
    Ok(cols)
}

fn parse_pg_data_row(payload: &[u8]) -> Result<Vec<PgTupleValue>, String> {
    let mut c = Cursor::new(payload);
    let ncols = c.read_u16()? as usize;
    let mut vals = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let len = c.read_i32()?;
        if len < 0 {
            vals.push(PgTupleValue::Null);
        } else {
            let raw = c.read_bytes(len as usize)?;
            vals.push(PgTupleValue::Text(
                String::from_utf8_lossy(raw).into_owned(),
            ));
        }
    }
    Ok(vals)
}

fn run_pg_initial_snapshot(
    stream: &mut CdcStream,
    sub: &CdcSubscription,
    resp: &mut RespClient,
) -> Result<(), String> {
    if sub.config.table == "*" {
        sub.snapshot_done.store(true, Ordering::Release);
        return Ok(());
    }
    let sql = format!("SELECT * FROM {}", sub.config.table);
    write_simple_query(stream, &sql)
        .map_err(|e| format!("PG snapshot query write failed: {}", e))?;

    let mut columns: Vec<PgColumn> = Vec::new();
    let mut applied = 0u64;
    let mut pending = 0usize;

    loop {
        let (tag, payload) =
            read_pg_message(stream).map_err(|e| format!("PG snapshot read failed: {}", e))?;
        match tag {
            b'T' => {
                columns = parse_pg_row_description(&payload)?;
            }
            b'D' => {
                let values = parse_pg_data_row(&payload)?;
                let key = interpolate_key(&sub.config.key_template, &columns, &values)?;
                apply_upsert(sub.config.format, &key, &columns, &values, None, resp)?;
                applied += 1;
                pending += 1;
                if pending >= 256 {
                    resp.flush_pipeline()?;
                    pending = 0;
                }
            }
            b'C' => {
                resp.flush_pipeline()?;
                pending = 0;
            }
            b'Z' => {
                resp.flush_pipeline()?;
                break;
            }
            b'E' => return Err(parse_pg_error_response(&payload)),
            b'N' | b'S' | b'I' => {}
            _ => {}
        }
    }

    if applied > 0 {
        sub.events_applied.fetch_add(applied, Ordering::Relaxed);
        sub.snapshot_rows.fetch_add(applied, Ordering::Relaxed);
    }
    sub.snapshot_done.store(true, Ordering::Release);
    Ok(())
}

fn pg_connect_stream(conn: &CdcConnInfo) -> Result<CdcStream, String> {
    let addr = format!("{}:{}", conn.host, conn.port);
    let mut tcp =
        TcpStream::connect(&addr).map_err(|e| format!("PG connect to {} failed: {}", addr, e))?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));

    if conn.tls_mode == CdcTlsMode::Disabled {
        return Ok(CdcStream::Plain(tcp));
    }

    // PostgreSQL SSLRequest: 8 bytes [length=8 (4B BE), SSLRequest code=80877103 (4B BE)].
    const PG_SSL_REQUEST: [u8; 8] = [0x00, 0x00, 0x00, 0x08, 0x04, 0xd2, 0x16, 0x2f];
    tcp.write_all(&PG_SSL_REQUEST)
        .and_then(|_| tcp.flush())
        .map_err(|e| format!("PG SSLRequest write failed: {}", e))?;

    let mut reply = [0u8; 1];
    tcp.read_exact(&mut reply)
        .map_err(|e| format!("PG SSLRequest response read failed: {}", e))?;
    match reply[0] {
        b'S' => CdcStream::upgrade_tls(tcp, conn),
        b'N' => Err("PostgreSQL server refused SSL/TLS connection".into()),
        other => Err(format!(
            "unexpected PG SSLRequest response byte 0x{:02X}",
            other
        )),
    }
}

fn run_single_session(port: u16, sub: &CdcSubscription, conn: &CdcConnInfo) -> Result<(), String> {
    let mut stream = pg_connect_stream(conn)?;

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

    let mut resp = RespClient::new(port);

    let resume_lsn = sub.applied_lsn.load(Ordering::Acquire);
    if sub.config.snapshot && resume_lsn == 0 && !sub.snapshot_done.load(Ordering::Acquire) {
        run_pg_initial_snapshot(&mut stream, sub, &mut resp)?;
    }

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
                                persist_checkpoints(port, None, false);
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

// ---------------------------------------------------------------------------
// MySQL v10 Wire Protocol & Binlog v4 Row-Based Replication Decoder
// ---------------------------------------------------------------------------

const MYSQL_CLIENT_LONG_PASSWORD: u32 = 0x0000_0001;
const MYSQL_CLIENT_CONNECT_WITH_DB: u32 = 0x0000_0008;
const MYSQL_CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
const MYSQL_CLIENT_SSL: u32 = 0x0000_0800;
const MYSQL_CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
const MYSQL_CLIENT_PLUGIN_AUTH: u32 = 0x0008_0000;

const MYSQL_COM_QUERY: u8 = 0x03;
const MYSQL_COM_BINLOG_DUMP: u8 = 0x12;

const BINLOG_QUERY_EVENT: u8 = 2;
const BINLOG_FORMAT_DESCRIPTION_EVENT: u8 = 15;
const BINLOG_XID_EVENT: u8 = 16;
const BINLOG_TABLE_MAP_EVENT: u8 = 19;
const BINLOG_WRITE_ROWS_EVENT_V1: u8 = 23;
const BINLOG_UPDATE_ROWS_EVENT_V1: u8 = 24;
const BINLOG_DELETE_ROWS_EVENT_V1: u8 = 25;
const BINLOG_WRITE_ROWS_EVENT_V2: u8 = 30;
const BINLOG_UPDATE_ROWS_EVENT_V2: u8 = 31;
const BINLOG_DELETE_ROWS_EVENT_V2: u8 = 32;

const MYSQL_TYPE_TINY: u8 = 1;
const MYSQL_TYPE_SHORT: u8 = 2;
const MYSQL_TYPE_LONG: u8 = 3;
const MYSQL_TYPE_FLOAT: u8 = 4;
const MYSQL_TYPE_DOUBLE: u8 = 5;
const MYSQL_TYPE_TIMESTAMP: u8 = 7;
const MYSQL_TYPE_LONGLONG: u8 = 8;
const MYSQL_TYPE_INT24: u8 = 9;
const MYSQL_TYPE_VARCHAR: u8 = 15;
const MYSQL_TYPE_BIT: u8 = 16;
const MYSQL_TYPE_TIMESTAMP2: u8 = 17;
const MYSQL_TYPE_DATETIME2: u8 = 18;
const MYSQL_TYPE_TIME2: u8 = 19;
const MYSQL_TYPE_JSON: u8 = 245;
const MYSQL_TYPE_NEWDECIMAL: u8 = 246;
const MYSQL_TYPE_BLOB: u8 = 252;
const MYSQL_TYPE_VAR_STRING: u8 = 253;
const MYSQL_TYPE_STRING: u8 = 254;

/// Computes the MySQL `mysql_native_password` authentication token:
/// `SHA1(password) XOR SHA1(scramble || SHA1(SHA1(password)))`.
pub fn mysql_native_password_scramble(password: &str, scramble: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = Sha1::digest(password.as_bytes());
    let stage2 = Sha1::digest(stage1);
    let mut hasher = Sha1::new();
    hasher.update(scramble);
    hasher.update(stage2);
    let stage3 = hasher.finalize();
    stage1
        .iter()
        .zip(stage3.iter())
        .map(|(a, b)| a ^ b)
        .collect()
}

/// Computes the MySQL 8.0+ `caching_sha2_password` authentication token:
/// `XOR(SHA256(password), SHA256(SHA256(SHA256(password)) || nonce))`.
pub fn caching_sha2_password_scramble(password: &str, nonce: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = ring_digest(&SHA256, password.as_bytes());
    let stage2 = ring_digest(&SHA256, stage1.as_ref());
    let mut ctx = Sha256Context::new(&SHA256);
    ctx.update(stage2.as_ref());
    ctx.update(nonce);
    let stage3 = ctx.finish();
    stage1
        .as_ref()
        .iter()
        .zip(stage3.as_ref().iter())
        .map(|(a, b)| a ^ b)
        .collect()
}

fn read_mysql_packet<R: Read>(stream: &mut R) -> io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr)?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let seq_id = hdr[3];
    let mut payload = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut payload)?;
    }
    Ok((seq_id, payload))
}

fn write_mysql_packet<W: Write>(stream: &mut W, seq_id: u8, payload: &[u8]) -> io::Result<()> {
    let len = payload.len();
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq_id,
    ];
    stream.write_all(&hdr)?;
    stream.write_all(payload)?;
    stream.flush()
}

fn parse_mysql_err_packet(payload: &[u8]) -> String {
    if payload.len() < 3 {
        return "MySQL ERR packet".to_string();
    }
    let code = u16::from_le_bytes([payload[1], payload[2]]);
    let msg_start = if payload.len() >= 9 && payload[3] == b'#' {
        9
    } else {
        3
    };
    let msg = String::from_utf8_lossy(&payload[msg_start..]);
    format!("MySQL error {}: {}", code, msg)
}

#[derive(Debug, Clone)]
struct MysqlHandshakeV10 {
    scramble: Vec<u8>,
    capabilities: u32,
    auth_plugin_name: String,
}

/// Parses a MySQL v10 Initial Handshake Packet and extracts scramble, server capabilities,
/// and the advertised authentication plugin name (if `CLIENT_PLUGIN_AUTH` is set).
fn parse_mysql_handshake_v10(payload: &[u8]) -> Result<MysqlHandshakeV10, String> {
    let mut c = Cursor::new(payload);
    let proto = c.read_u8()?;
    if proto != 10 {
        return Err(format!("unsupported MySQL protocol version {}", proto));
    }
    let _server_version = c.read_cstring()?;
    let _conn_id = c.read_u32_le()?;
    let part1 = c.read_bytes(8)?;
    let _filler = c.read_u8()?;
    let cap_lo = c.read_u16_le()? as u32;

    let mut scramble = Vec::with_capacity(20);
    scramble.extend_from_slice(part1);
    let mut capabilities = cap_lo;
    let mut auth_plugin_name = String::new();

    if c.remaining() >= 16 {
        let _charset = c.read_u8()?;
        let _status = c.read_u16_le()?;
        let cap_hi = c.read_u16_le()? as u32;
        capabilities = cap_lo | (cap_hi << 16);
        let auth_len = c.read_u8()? as usize;
        let _reserved = c.read_bytes(10)?;
        if (capabilities & MYSQL_CLIENT_SECURE_CONNECTION) != 0 && c.remaining() > 0 {
            let part2_len = auth_len.saturating_sub(8).max(13).min(c.remaining());
            let part2 = c.read_bytes(part2_len)?;
            let trimmed = part2.strip_suffix(&[0]).unwrap_or(part2);
            let take = trimmed.len().min(12);
            scramble.extend_from_slice(&trimmed[..take]);
        }
        if (capabilities & MYSQL_CLIENT_PLUGIN_AUTH) != 0 && c.remaining() > 0 {
            let rest = c.read_bytes(c.remaining())?;
            let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
            auth_plugin_name = String::from_utf8_lossy(&rest[..end]).into_owned();
        }
    }
    Ok(MysqlHandshakeV10 {
        scramble,
        capabilities,
        auth_plugin_name,
    })
}

fn mysql_client_flags(conn: &CdcConnInfo, server_caps: u32, use_tls: bool) -> u32 {
    let mut flags =
        MYSQL_CLIENT_LONG_PASSWORD | MYSQL_CLIENT_PROTOCOL_41 | MYSQL_CLIENT_SECURE_CONNECTION;
    if !conn.database.is_empty() {
        flags |= MYSQL_CLIENT_CONNECT_WITH_DB;
    }
    if use_tls {
        flags |= MYSQL_CLIENT_SSL;
    }
    if (server_caps & MYSQL_CLIENT_PLUGIN_AUTH) != 0 {
        flags |= MYSQL_CLIENT_PLUGIN_AUTH;
    }
    flags
}

/// Builds the 32-byte MySQL `SSLRequest` packet sent before upgrading the TCP stream to TLS.
fn build_mysql_ssl_request(conn: &CdcConnInfo, server_caps: u32) -> Vec<u8> {
    let flags = mysql_client_flags(conn, server_caps, true);
    let mut buf = Vec::with_capacity(32);
    buf.extend_from_slice(&flags.to_le_bytes());
    buf.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes()); // max_packet_size
    buf.push(45); // utf8mb4_general_ci
    buf.extend_from_slice(&[0u8; 23]); // reserved
    buf
}

fn mysql_auth_token_for_plugin(
    plugin: &str,
    password: &str,
    nonce: &[u8],
) -> Result<Vec<u8>, String> {
    match plugin {
        "" | "mysql_native_password" => Ok(mysql_native_password_scramble(password, nonce)),
        "caching_sha2_password" => Ok(caching_sha2_password_scramble(password, nonce)),
        other => Err(format!("unsupported MySQL auth plugin '{}'", other)),
    }
}

fn build_mysql_handshake_response41(
    conn: &CdcConnInfo,
    hs: &MysqlHandshakeV10,
    use_tls: bool,
) -> Result<Vec<u8>, String> {
    let flags = mysql_client_flags(conn, hs.capabilities, use_tls);
    let plugin = if (flags & MYSQL_CLIENT_PLUGIN_AUTH) != 0 {
        if hs.auth_plugin_name.is_empty() {
            "mysql_native_password"
        } else {
            hs.auth_plugin_name.as_str()
        }
    } else {
        "mysql_native_password"
    };

    let auth = mysql_auth_token_for_plugin(plugin, &conn.password, &hs.scramble)?;
    let mut buf = Vec::with_capacity(
        64 + conn.user.len() + conn.database.len() + auth.len() + plugin.len() + 1,
    );
    buf.extend_from_slice(&flags.to_le_bytes());
    buf.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes()); // max_packet_size
    buf.push(45); // utf8mb4_general_ci
    buf.extend_from_slice(&[0u8; 23]); // reserved
    buf.extend_from_slice(conn.user.as_bytes());
    buf.push(0);
    buf.push(auth.len() as u8);
    buf.extend_from_slice(&auth);
    if !conn.database.is_empty() {
        buf.extend_from_slice(conn.database.as_bytes());
        buf.push(0);
    }
    if (flags & MYSQL_CLIENT_PLUGIN_AUTH) != 0 {
        buf.extend_from_slice(plugin.as_bytes());
        buf.push(0);
    }
    Ok(buf)
}

fn build_mysql_binlog_dump(binlog_pos: u32, server_id: u32, filename: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(11 + filename.len());
    buf.push(MYSQL_COM_BINLOG_DUMP);
    buf.extend_from_slice(&binlog_pos.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes()); // flags
    buf.extend_from_slice(&server_id.to_le_bytes());
    buf.extend_from_slice(filename.as_bytes());
    buf
}

/// Decoded MySQL Binlog v4 `TABLE_MAP_EVENT` (type 19).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MysqlTableMap {
    pub table_id: u64,
    pub schema: String,
    pub table: String,
    pub column_types: Vec<u8>,
    pub column_meta: Vec<u16>,
}

/// Parses the body of a MySQL Binlog v4 `TABLE_MAP_EVENT` (after the 19-byte event header).
pub fn parse_mysql_table_map_event(body: &[u8]) -> Result<MysqlTableMap, String> {
    let mut c = Cursor::new(body);
    let table_id = c.read_u48_le()?;
    let _flags = c.read_u16_le()?;

    let schema_len = c.read_u8()? as usize;
    let schema = String::from_utf8_lossy(c.read_bytes(schema_len)?).into_owned();
    let _nul1 = c.read_u8()?;

    let table_len = c.read_u8()? as usize;
    let table = String::from_utf8_lossy(c.read_bytes(table_len)?).into_owned();
    let _nul2 = c.read_u8()?;

    let col_count = c.read_lenenc_int()? as usize;
    let column_types = c.read_bytes(col_count)?.to_vec();
    let mut column_meta = vec![0u16; col_count];

    if c.remaining() > 0 {
        let meta_len = c.read_lenenc_int()? as usize;
        if meta_len > 0 && c.remaining() >= meta_len {
            let meta_slice = c.read_bytes(meta_len)?;
            let mut mc = Cursor::new(meta_slice);
            for (i, &col_type) in column_types.iter().enumerate() {
                if mc.remaining() == 0 {
                    break;
                }
                match col_type {
                    MYSQL_TYPE_FLOAT
                    | MYSQL_TYPE_DOUBLE
                    | MYSQL_TYPE_BLOB
                    | MYSQL_TYPE_JSON
                    | MYSQL_TYPE_TIMESTAMP2
                    | MYSQL_TYPE_DATETIME2
                    | MYSQL_TYPE_TIME2 => {
                        column_meta[i] = mc.read_u8()? as u16;
                    }
                    MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING => {
                        column_meta[i] = mc.read_u16_le()?;
                    }
                    MYSQL_TYPE_STRING => {
                        let b0 = mc.read_u8()?;
                        let b1 = mc.read_u8()?;
                        column_meta[i] = if b0 >= 0x30 {
                            ((((b0 as u16) & 0x30) ^ 0x30) << 4) | (b1 as u16)
                        } else {
                            u16::from_le_bytes([b0, b1])
                        };
                    }
                    MYSQL_TYPE_BIT | MYSQL_TYPE_NEWDECIMAL => {
                        column_meta[i] = mc.read_u16_le()?;
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(MysqlTableMap {
        table_id,
        schema,
        table,
        column_types,
        column_meta,
    })
}

fn bitmap_get(bitmap: &[u8], idx: usize) -> bool {
    let byte = idx / 8;
    let bit = idx % 8;
    bitmap.get(byte).is_some_and(|b| (b & (1u8 << bit)) != 0)
}

fn decode_mysql_row(
    c: &mut Cursor<'_>,
    table_map: &MysqlTableMap,
    cols_present: &[u8],
) -> Result<Vec<PgTupleValue>, String> {
    let num_cols = table_map.column_types.len();
    let present_count = (0..num_cols)
        .filter(|&i| bitmap_get(cols_present, i))
        .count();
    let null_bitmap_len = present_count.div_ceil(8);
    let null_bitmap = c.read_bytes(null_bitmap_len)?;

    let mut values = Vec::with_capacity(num_cols);
    let mut null_idx = 0usize;

    for col_idx in 0..num_cols {
        if !bitmap_get(cols_present, col_idx) {
            values.push(PgTupleValue::Unchanged);
            continue;
        }
        let is_null = bitmap_get(null_bitmap, null_idx);
        null_idx += 1;
        if is_null {
            values.push(PgTupleValue::Null);
            continue;
        }

        let col_type = table_map.column_types[col_idx];
        let meta = table_map.column_meta.get(col_idx).copied().unwrap_or(0);
        let text = match col_type {
            MYSQL_TYPE_TINY => (c.read_u8()? as i8).to_string(),
            MYSQL_TYPE_SHORT => (c.read_u16_le()? as i16).to_string(),
            MYSQL_TYPE_INT24 => {
                let b = c.read_bytes(3)?;
                let raw = (b[0] as u32) | ((b[1] as u32) << 8) | ((b[2] as u32) << 16);
                let signed = if (raw & 0x0080_0000) != 0 {
                    (raw | 0xff00_0000) as i32
                } else {
                    raw as i32
                };
                signed.to_string()
            }
            MYSQL_TYPE_LONG => (c.read_u32_le()? as i32).to_string(),
            MYSQL_TYPE_LONGLONG => (c.read_u64_le()? as i64).to_string(),
            MYSQL_TYPE_TIMESTAMP => c.read_u32_le()?.to_string(),
            MYSQL_TYPE_FLOAT => f32::from_bits(c.read_u32_le()?).to_string(),
            MYSQL_TYPE_DOUBLE => f64::from_bits(c.read_u64_le()?).to_string(),
            MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING | MYSQL_TYPE_STRING => {
                let len = if meta >= 256 {
                    c.read_u16_le()? as usize
                } else {
                    c.read_u8()? as usize
                };
                let raw = c.read_bytes(len)?;
                String::from_utf8_lossy(raw).into_owned()
            }
            MYSQL_TYPE_BLOB | MYSQL_TYPE_JSON => {
                let len_bytes = (meta as usize).clamp(1, 4);
                let raw_len = c.read_bytes(len_bytes)?;
                let mut len = 0usize;
                for (shift, &b) in raw_len.iter().enumerate() {
                    len |= (b as usize) << (shift * 8);
                }
                let raw = c.read_bytes(len)?;
                String::from_utf8_lossy(raw).into_owned()
            }
            other => {
                return Err(format!(
                    "unsupported MySQL binlog column type {} at index {}",
                    other, col_idx
                ));
            }
        };
        values.push(PgTupleValue::Text(text));
    }

    Ok(values)
}

/// Parses a MySQL Binlog v4 `WRITE_ROWS_EVENT_V2` (30), `UPDATE_ROWS_EVENT_V2` (31),
/// or `DELETE_ROWS_EVENT_V2` (32) (and V1 equivalents 23/24/25) into unified `PgOutputMsg` ops.
pub fn parse_mysql_rows_event(
    event_type: u8,
    body: &[u8],
    table_maps: &HashMap<u64, MysqlTableMap>,
) -> Result<Vec<PgOutputMsg>, String> {
    let mut c = Cursor::new(body);
    let table_id = c.read_u48_le()?;
    let _flags = c.read_u16_le()?;

    // V2 rows events include a 2-byte extra_data_len (including itself).
    if matches!(
        event_type,
        BINLOG_WRITE_ROWS_EVENT_V2 | BINLOG_UPDATE_ROWS_EVENT_V2 | BINLOG_DELETE_ROWS_EVENT_V2
    ) {
        let extra_len = c.read_u16_le()? as usize;
        let skip = extra_len.saturating_sub(2);
        if skip > 0 {
            let _ = c.read_bytes(skip)?;
        }
    }

    let Some(table_map) = table_maps.get(&table_id) else {
        return Ok(Vec::new());
    };

    let num_cols = c.read_lenenc_int()? as usize;
    let bitmap_len = num_cols.div_ceil(8);
    let cols_present_1 = c.read_bytes(bitmap_len)?;
    let is_update = matches!(
        event_type,
        BINLOG_UPDATE_ROWS_EVENT_V1 | BINLOG_UPDATE_ROWS_EVENT_V2
    );
    let cols_present_2 = if is_update {
        Some(c.read_bytes(bitmap_len)?)
    } else {
        None
    };

    let rel_id = table_id as u32;
    let mut ops = Vec::new();
    while c.remaining() > 0 {
        let row1 = decode_mysql_row(&mut c, table_map, cols_present_1)?;
        match event_type {
            BINLOG_WRITE_ROWS_EVENT_V1 | BINLOG_WRITE_ROWS_EVENT_V2 => {
                ops.push(PgOutputMsg::Insert {
                    rel_id,
                    values: row1,
                });
            }
            BINLOG_DELETE_ROWS_EVENT_V1 | BINLOG_DELETE_ROWS_EVENT_V2 => {
                ops.push(PgOutputMsg::Delete {
                    rel_id,
                    old_values: row1,
                });
            }
            BINLOG_UPDATE_ROWS_EVENT_V1 | BINLOG_UPDATE_ROWS_EVENT_V2 => {
                let row2 = decode_mysql_row(&mut c, table_map, cols_present_2.unwrap())?;
                ops.push(PgOutputMsg::Update {
                    rel_id,
                    old_values: Some(row1),
                    new_values: row2,
                });
            }
            _ => break,
        }
    }
    Ok(ops)
}

fn parse_mysql_column_def41(payload: &[u8], idx: usize) -> Result<PgColumn, String> {
    let mut c = Cursor::new(payload);
    let _catalog = c.read_lenenc_string()?;
    let _schema = c.read_lenenc_string()?;
    let _table = c.read_lenenc_string()?;
    let _org_table = c.read_lenenc_string()?;
    let name = c.read_lenenc_string()?;
    let _org_name = c.read_lenenc_string()?;
    let mut type_oid = 0u32;
    if c.remaining() >= 8 {
        let _fixed_len = c.read_lenenc_int()?;
        let _charset = c.read_u16_le()?;
        let _col_len = c.read_u32_le()?;
        type_oid = c.read_u8()? as u32;
    }
    Ok(PgColumn {
        name,
        type_oid,
        is_key: idx == 0,
    })
}

fn parse_mysql_text_row(payload: &[u8], col_count: usize) -> Result<Vec<PgTupleValue>, String> {
    let mut c = Cursor::new(payload);
    let mut vals = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        if c.remaining() == 0 {
            return Err("truncated MySQL text ResultsetRow".into());
        }
        if c.buf[c.pos] == 0xfb {
            c.pos += 1;
            vals.push(PgTupleValue::Null);
        } else {
            let s = c.read_lenenc_string()?;
            vals.push(PgTupleValue::Text(s));
        }
    }
    Ok(vals)
}

fn is_mysql_eof_packet(payload: &[u8]) -> bool {
    payload.first() == Some(&0xfe) && payload.len() < 9
}

fn run_mysql_initial_snapshot(
    stream: &mut CdcStream,
    sub: &CdcSubscription,
    resp: &mut RespClient,
) -> Result<Vec<String>, String> {
    if sub.config.table == "*" {
        sub.snapshot_done.store(true, Ordering::Release);
        return Ok(Vec::new());
    }

    let sql = if sub.config.columns.is_empty() {
        format!("SELECT * FROM {}", sub.config.table)
    } else {
        format!(
            "SELECT {} FROM {}",
            sub.config.columns.join(", "),
            sub.config.table
        )
    };
    let mut query_pkt = Vec::with_capacity(1 + sql.len());
    query_pkt.push(MYSQL_COM_QUERY);
    query_pkt.extend_from_slice(sql.as_bytes());
    write_mysql_packet(stream, 0, &query_pkt)
        .map_err(|e| format!("MySQL snapshot COM_QUERY write failed: {}", e))?;

    let (_, first_pkt) = read_mysql_packet(stream)
        .map_err(|e| format!("MySQL snapshot response read failed: {}", e))?;
    match first_pkt.first().copied() {
        Some(0xff) => return Err(parse_mysql_err_packet(&first_pkt)),
        Some(0x00) => {
            sub.snapshot_done.store(true, Ordering::Release);
            return Ok(Vec::new());
        }
        None => return Err("empty MySQL snapshot response packet".into()),
        _ => {}
    }

    let col_count = Cursor::new(&first_pkt).read_lenenc_int()? as usize;
    let mut columns = Vec::with_capacity(col_count);
    for idx in 0..col_count {
        let (_, col_pkt) = read_mysql_packet(stream)
            .map_err(|e| format!("MySQL snapshot column def read failed: {}", e))?;
        if col_pkt.first() == Some(&0xff) {
            return Err(parse_mysql_err_packet(&col_pkt));
        }
        columns.push(parse_mysql_column_def41(&col_pkt, idx)?);
    }

    // Read intermediate EOF packet after ColumnDefinition41 packets.
    let (_, eof_pkt) = read_mysql_packet(stream)
        .map_err(|e| format!("MySQL snapshot column EOF read failed: {}", e))?;
    if eof_pkt.first() == Some(&0xff) {
        return Err(parse_mysql_err_packet(&eof_pkt));
    }
    if !is_mysql_eof_packet(&eof_pkt) {
        return Err("expected EOF packet after MySQL ColumnDefinition41 list".into());
    }

    let mut applied = 0u64;
    let mut pending = 0usize;
    let mut rel_map = HashMap::with_capacity(1);
    let col_names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
    rel_map.insert(
        0u32,
        RelationMeta {
            namespace: String::new(),
            name: sub.config.table.clone(),
            columns,
        },
    );
    let mut batch_ops: Vec<PgOutputMsg> = Vec::with_capacity(256);

    loop {
        let (_, row_pkt) = read_mysql_packet(stream)
            .map_err(|e| format!("MySQL snapshot row read failed: {}", e))?;
        if row_pkt.first() == Some(&0xff) {
            return Err(parse_mysql_err_packet(&row_pkt));
        }
        if is_mysql_eof_packet(&row_pkt) {
            break;
        }
        let values = parse_mysql_text_row(&row_pkt, col_count)?;
        batch_ops.push(PgOutputMsg::Insert { rel_id: 0, values });
        pending += 1;
        if pending >= 256 {
            applied += apply_tx_ops(sub, &rel_map, &batch_ops, resp)?;
            batch_ops.clear();
            pending = 0;
        }
    }

    if !batch_ops.is_empty() {
        applied += apply_tx_ops(sub, &rel_map, &batch_ops, resp)?;
    }

    if applied > 0 {
        sub.events_applied.fetch_add(applied, Ordering::Relaxed);
        sub.snapshot_rows.fetch_add(applied, Ordering::Relaxed);
    }
    sub.snapshot_done.store(true, Ordering::Release);
    Ok(col_names)
}

fn run_mysql_session(port: u16, sub: &CdcSubscription, conn: &CdcConnInfo) -> Result<(), String> {
    let addr = format!("{}:{}", conn.host, conn.port);
    let mut tcp = TcpStream::connect(&addr)
        .map_err(|e| format!("MySQL connect to {} failed: {}", addr, e))?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(5)));

    // 1. Read Initial Handshake Packet (v10) over plain TCP.
    let (seq, handshake_payload) =
        read_mysql_packet(&mut tcp).map_err(|e| format!("MySQL handshake read failed: {}", e))?;
    if handshake_payload.first() == Some(&0xff) {
        return Err(parse_mysql_err_packet(&handshake_payload));
    }
    let hs = parse_mysql_handshake_v10(&handshake_payload)?;

    // 2. Optional TLS upgrade via 32-byte MySQL SSLRequest packet.
    let (mut stream, resp_seq) = if conn.tls_mode != CdcTlsMode::Disabled {
        let ssl_req = build_mysql_ssl_request(conn, hs.capabilities);
        let ssl_seq = seq.wrapping_add(1);
        write_mysql_packet(&mut tcp, ssl_seq, &ssl_req)
            .map_err(|e| format!("MySQL SSLRequest write failed: {}", e))?;
        let tls_stream = CdcStream::upgrade_tls(tcp, conn)?;
        (tls_stream, ssl_seq.wrapping_add(1))
    } else {
        (CdcStream::Plain(tcp), seq.wrapping_add(1))
    };

    // 3. Send HandshakeResponse41 (over TLS if upgraded).
    let resp41 = build_mysql_handshake_response41(conn, &hs, stream.is_tls())?;
    write_mysql_packet(&mut stream, resp_seq, &resp41)
        .map_err(|e| format!("MySQL handshake response write failed: {}", e))?;

    // 4. Authentication loop: OK (0x00), ERR (0xFF), AuthSwitchRequest (0xFE),
    //    and caching_sha2_password AuthMoreData (0x01: 0x03 fast auth / 0x04 full auth).
    loop {
        let (srv_seq, auth_pkt) =
            read_mysql_packet(&mut stream).map_err(|e| format!("MySQL auth read failed: {}", e))?;
        match auth_pkt.first().copied() {
            Some(0x00) => break, // Auth OK
            Some(0xff) => return Err(parse_mysql_err_packet(&auth_pkt)),
            Some(0xfe) => {
                // AuthSwitchRequest: [0xFE, plugin_name\0, auth_plugin_data...]
                let rest = &auth_pkt[1..];
                let nul_pos = rest.iter().position(|&b| b == 0).ok_or_else(|| {
                    "unterminated plugin name in MySQL AuthSwitchRequest".to_string()
                })?;
                let plugin_name = String::from_utf8_lossy(&rest[..nul_pos]).into_owned();
                let raw_nonce = &rest[nul_pos + 1..];
                let nonce = raw_nonce.strip_suffix(&[0]).unwrap_or(raw_nonce);
                let token = mysql_auth_token_for_plugin(&plugin_name, &conn.password, nonce)?;
                write_mysql_packet(&mut stream, srv_seq.wrapping_add(1), &token)
                    .map_err(|e| format!("MySQL AuthSwitchResponse write failed: {}", e))?;
            }
            Some(0x01) => {
                // AuthMoreData for caching_sha2_password
                match auth_pkt.get(1).copied() {
                    Some(0x03) => {
                        // Fast auth succeeded; expect OK packet next.
                        continue;
                    }
                    Some(0x04) => {
                        // Full auth requested: send cleartext password\0 over TLS.
                        if !stream.is_tls() {
                            return Err(
                                "MySQL caching_sha2_password full auth requires TLS (use mysql+tls:// or ?ssl-mode=REQUIRED)"
                                    .into(),
                            );
                        }
                        let mut pw_nul = Vec::with_capacity(conn.password.len() + 1);
                        pw_nul.extend_from_slice(conn.password.as_bytes());
                        pw_nul.push(0);
                        write_mysql_packet(&mut stream, srv_seq.wrapping_add(1), &pw_nul)
                            .map_err(|e| format!("MySQL full auth password write failed: {}", e))?;
                    }
                    other => {
                        return Err(format!(
                            "unexpected MySQL AuthMoreData payload byte {:?}",
                            other
                        ));
                    }
                }
            }
            other => {
                return Err(format!(
                    "unexpected MySQL auth response packet header {:?}",
                    other
                ));
            }
        }
    }

    let mut resp = RespClient::new(port);
    let resume_pos = sub.applied_lsn.load(Ordering::Acquire) as u32;

    // 5. Optional initial table snapshot before COM_BINLOG_DUMP.
    let mut snapshot_columns: Vec<String> = Vec::new();
    if sub.config.snapshot && resume_pos == 0 && !sub.snapshot_done.load(Ordering::Acquire) {
        snapshot_columns = run_mysql_initial_snapshot(&mut stream, sub, &mut resp)?;
    }

    // 6. Send COM_BINLOG_DUMP.
    let server_id = 10_000u32 + (port as u32);
    let dump_pkt = build_mysql_binlog_dump(resume_pos, server_id, &sub.config.slot);
    write_mysql_packet(&mut stream, 0, &dump_pkt)
        .map_err(|e| format!("MySQL COM_BINLOG_DUMP write failed: {}", e))?;

    // 7. Stream Binlog v4 events.
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    if sub.paused.load(Ordering::Acquire) {
        sub.set_state(CdcState::Paused);
    } else {
        sub.set_state(CdcState::Streaming);
    }

    let mut table_maps: HashMap<u64, MysqlTableMap> = HashMap::new();
    let mut relations: HashMap<u32, RelationMeta> = HashMap::new();
    let mut tx_ops: Vec<PgOutputMsg> = Vec::new();
    let mut checksum_len: usize = 0;

    while !sub.stopped.load(Ordering::Acquire) {
        if sub.paused.load(Ordering::Acquire) {
            sub.set_state(CdcState::Paused);
            std::thread::sleep(Duration::from_millis(50));
            continue;
        }
        if sub.get_state() == CdcState::Paused {
            sub.set_state(CdcState::Streaming);
        }

        let (_, payload) = match read_mysql_packet(&mut stream) {
            Ok(pkt) => pkt,
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                if sub.stopped.load(Ordering::Acquire) {
                    return Ok(());
                }
                return Err(format!("MySQL binlog read failed: {}", e));
            }
        };

        if payload.is_empty() {
            continue;
        }
        match payload[0] {
            0xfe => return Ok(()), // EOF
            0xff => return Err(parse_mysql_err_packet(&payload)),
            0x00 => {} // OK prefix before 19-byte binlog event header
            _ => continue,
        }

        if payload.len() < 20 {
            return Err("truncated MySQL binlog v4 event header".into());
        }
        let hdr = &payload[1..20];
        let timestamp = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
        let event_type = hdr[4];
        let _event_server_id = u32::from_le_bytes(hdr[5..9].try_into().unwrap());
        let _event_size = u32::from_le_bytes(hdr[9..13].try_into().unwrap());
        let next_pos = u32::from_le_bytes(hdr[13..17].try_into().unwrap());
        let _flags = u16::from_le_bytes(hdr[17..19].try_into().unwrap());

        let raw_body = &payload[20..];
        let body = if event_type != BINLOG_FORMAT_DESCRIPTION_EVENT
            && checksum_len > 0
            && raw_body.len() >= checksum_len
        {
            &raw_body[..raw_body.len() - checksum_len]
        } else {
            raw_body
        };

        match event_type {
            BINLOG_FORMAT_DESCRIPTION_EVENT => {
                // If MySQL 5.6+/8.0 CRC32 checksums are enabled, byte at len-5 is 1.
                if raw_body.len() >= 5 && raw_body[raw_body.len() - 5] == 1 {
                    checksum_len = 4;
                }
            }
            BINLOG_QUERY_EVENT => {
                // Ignore BEGIN / DDL statements.
            }
            BINLOG_TABLE_MAP_EVENT => {
                let tm = parse_mysql_table_map_event(body)?;
                let columns: Vec<PgColumn> = (0..tm.column_types.len())
                    .map(|idx| {
                        let col_name = sub
                            .config
                            .columns
                            .get(idx)
                            .or_else(|| snapshot_columns.get(idx))
                            .cloned()
                            .unwrap_or_else(|| format!("c{}", idx));
                        PgColumn {
                            name: col_name,
                            type_oid: tm.column_types[idx] as u32,
                            is_key: idx == 0,
                        }
                    })
                    .collect();
                relations.insert(
                    tm.table_id as u32,
                    RelationMeta {
                        namespace: tm.schema.clone(),
                        name: tm.table.clone(),
                        columns,
                    },
                );
                table_maps.insert(tm.table_id, tm);
            }
            BINLOG_WRITE_ROWS_EVENT_V1
            | BINLOG_UPDATE_ROWS_EVENT_V1
            | BINLOG_DELETE_ROWS_EVENT_V1
            | BINLOG_WRITE_ROWS_EVENT_V2
            | BINLOG_UPDATE_ROWS_EVENT_V2
            | BINLOG_DELETE_ROWS_EVENT_V2 => {
                let mut ops = parse_mysql_rows_event(event_type, body, &table_maps)?;
                tx_ops.append(&mut ops);
            }
            BINLOG_XID_EVENT => {
                let count = apply_tx_ops(sub, &relations, &tx_ops, &mut resp)?;
                tx_ops.clear();
                sub.events_applied.fetch_add(count, Ordering::Relaxed);
                if timestamp > 0 {
                    let now_secs = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0);
                    let lag_ms = (now_secs - timestamp as i64).max(0) * 1000;
                    sub.lag_ms.store(lag_ms, Ordering::Relaxed);
                }
                sub.advance_lsn(next_pos as u64);
                persist_checkpoints(port, None, false);
            }
            _ => {}
        }
    }

    Ok(())
}

fn spawn_cdc_worker(port: u16, sub: Arc<CdcSubscription>, conn: CdcConnInfo) {
    let thread_name = format!("rudis-cdc-{}", sub.config.name);
    let _ = std::thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            let mut backoff_ms = 50u64;
            while !sub.stopped.load(Ordering::Acquire) {
                let res = match conn.dialect {
                    CdcDialect::Postgres => run_single_session(port, &sub, &conn),
                    CdcDialect::Mysql => run_mysql_session(port, &sub, &conn),
                };
                match res {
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
            persist_checkpoints(
                port,
                Some((&sub.config.name, sub.applied_lsn.load(Ordering::Acquire))),
                true,
            );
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
    let mut start_lsn_explicit = false;
    let mut consistency = CdcConsistency::Eventual;
    let mut columns: Vec<String> = Vec::new();
    let mut snapshot = false;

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
                Ok(lsn) => {
                    start_lsn = lsn;
                    start_lsn_explicit = true;
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "COLUMNS" => match next_str(&mut i) {
                Ok(v) => {
                    columns = v
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                }
                Err(e) => {
                    write_err(out, &e);
                    return;
                }
            },
            "SNAPSHOT" => match next_str(&mut i) {
                Ok(v) => match v.to_ascii_uppercase().as_str() {
                    "YES" | "TRUE" | "1" => snapshot = true,
                    "NO" | "FALSE" | "0" => snapshot = false,
                    _ => {
                        write_err(out, &format!("invalid SNAPSHOT '{}': expected YES|NO", v));
                        return;
                    }
                },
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

    let (Some(source_url), Some(table), Some(key_template)) = (source_url, table, key_template)
    else {
        write_err(out, "CDC.CREATE requires SOURCE, TABLE, and KEY");
        return;
    };

    let conn_info = match parse_source_url(&source_url) {
        Ok(c) => c,
        Err(e) => {
            write_err(out, &e);
            return;
        }
    };

    let (slot, publication) = match conn_info.dialect {
        CdcDialect::Postgres => {
            let (Some(s), Some(p)) = (slot, publication) else {
                write_err(
                    out,
                    "CDC.CREATE requires SOURCE, SLOT, PUBLICATION, TABLE, and KEY",
                );
                return;
            };
            (s, p)
        }
        CdcDialect::Mysql => (slot.unwrap_or_default(), publication.unwrap_or_default()),
    };

    if !start_lsn_explicit && let Some(saved_lsn) = load_checkpoint_lsn(port, &name) {
        start_lsn = saved_lsn;
    }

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
        columns,
        snapshot,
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
    let snapshot_rows = sub.snapshot_rows.load(Ordering::Relaxed).to_string();
    let errors = sub.errors.load(Ordering::Relaxed).to_string();
    let lag_ms = sub.lag_ms.load(Ordering::Relaxed).to_string();
    let consistency = sub.config.consistency.format();

    out.extend_from_slice(b"*20\r\n");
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
    write_bulk(out, "snapshot_rows");
    write_bulk(out, &snapshot_rows);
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
    persist_checkpoints(
        port,
        Some((name, sub.applied_lsn.load(Ordering::Acquire))),
        true,
    );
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
    let last_lsn = sub.applied_lsn.load(Ordering::Acquire);
    sub.stop();
    persist_checkpoints(port, Some((name, last_lsn)), true);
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

        let my = parse_source_url("mysql://u:p@127.0.0.1:3307/shop").unwrap();
        assert_eq!(my.dialect, CdcDialect::Mysql);
        assert_eq!(my.user, "u");
        assert_eq!(my.password, "p");
        assert_eq!(my.host, "127.0.0.1");
        assert_eq!(my.port, 3307);
        assert_eq!(my.database, "shop");
    }

    #[test]
    fn test_mysql_native_password_scramble() {
        assert!(mysql_native_password_scramble("", &[1u8; 20]).is_empty());

        let scramble = b"12345678901234567890";
        let token = mysql_native_password_scramble("secret", scramble);
        assert_eq!(token.len(), 20);

        // Verify algebraically: token XOR SHA1(scramble || SHA1(SHA1(pw))) == SHA1(pw).
        let s1 = Sha1::digest(b"secret");
        let s2 = Sha1::digest(s1);
        let mut h = Sha1::new();
        h.update(scramble);
        h.update(s2);
        let s3 = h.finalize();
        let recovered: Vec<u8> = token.iter().zip(s3.iter()).map(|(a, b)| a ^ b).collect();
        assert_eq!(recovered.as_slice(), s1.as_slice());
    }

    #[test]
    fn test_mysql_table_map_and_rows_v2_decode() {
        // Build TABLE_MAP_EVENT body: table_id=42, schema="app", table="users",
        // cols: [LONG, VARCHAR(200), VAR_STRING(100), DOUBLE]
        let mut tm_body = Vec::new();
        tm_body.extend_from_slice(&42u64.to_le_bytes()[..6]); // table_id (6B)
        tm_body.extend_from_slice(&0u16.to_le_bytes()); // flags
        tm_body.push(3);
        tm_body.extend_from_slice(b"app");
        tm_body.push(0);
        tm_body.push(5);
        tm_body.extend_from_slice(b"users");
        tm_body.push(0);
        tm_body.push(4); // col_count
        tm_body.extend_from_slice(&[
            MYSQL_TYPE_LONG,
            MYSQL_TYPE_VARCHAR,
            MYSQL_TYPE_VAR_STRING,
            MYSQL_TYPE_DOUBLE,
        ]);
        // Metadata: LONG (0B), VARCHAR (2B LE = 200), VAR_STRING (2B LE = 100), DOUBLE (1B = 8)
        let mut meta = Vec::new();
        meta.extend_from_slice(&200u16.to_le_bytes());
        meta.extend_from_slice(&100u16.to_le_bytes());
        meta.push(8u8);
        tm_body.push(meta.len() as u8);
        tm_body.extend_from_slice(&meta);
        tm_body.push(0x0f); // nullable bitmap

        let tm = parse_mysql_table_map_event(&tm_body).unwrap();
        assert_eq!(tm.table_id, 42);
        assert_eq!(tm.schema, "app");
        assert_eq!(tm.table, "users");
        assert_eq!(tm.column_types.len(), 4);
        assert_eq!(tm.column_meta, vec![0, 200, 100, 8]);

        let mut table_maps = HashMap::new();
        table_maps.insert(tm.table_id, tm);

        // Build WRITE_ROWS_EVENT_V2 body with 2 rows:
        // Row 1: (7, "Alice", "pro", 9.5)
        // Row 2: (8, "Bob", NULL, 1.25)
        let mut wr = Vec::new();
        wr.extend_from_slice(&42u64.to_le_bytes()[..6]);
        wr.extend_from_slice(&0u16.to_le_bytes()); // flags
        wr.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len = 2 (empty)
        wr.push(4); // num_cols
        wr.push(0x0f); // cols_present: all 4 columns
        // Row 1
        wr.push(0x00); // null_bitmap: none NULL
        wr.extend_from_slice(&7i32.to_le_bytes());
        wr.push(5);
        wr.extend_from_slice(b"Alice");
        wr.push(3);
        wr.extend_from_slice(b"pro");
        wr.extend_from_slice(&9.5f64.to_le_bytes());
        // Row 2
        wr.push(0x04); // null_bitmap: col 2 (tier) is NULL
        wr.extend_from_slice(&8i32.to_le_bytes());
        wr.push(3);
        wr.extend_from_slice(b"Bob");
        wr.extend_from_slice(&1.25f64.to_le_bytes());

        let inserts = parse_mysql_rows_event(BINLOG_WRITE_ROWS_EVENT_V2, &wr, &table_maps).unwrap();
        assert_eq!(
            inserts,
            vec![
                PgOutputMsg::Insert {
                    rel_id: 42,
                    values: vec![
                        PgTupleValue::Text("7".into()),
                        PgTupleValue::Text("Alice".into()),
                        PgTupleValue::Text("pro".into()),
                        PgTupleValue::Text("9.5".into()),
                    ],
                },
                PgOutputMsg::Insert {
                    rel_id: 42,
                    values: vec![
                        PgTupleValue::Text("8".into()),
                        PgTupleValue::Text("Bob".into()),
                        PgTupleValue::Null,
                        PgTupleValue::Text("1.25".into()),
                    ],
                },
            ]
        );

        // Build DELETE_ROWS_EVENT_V2 body deleting row 7
        let mut dr = Vec::new();
        dr.extend_from_slice(&42u64.to_le_bytes()[..6]);
        dr.extend_from_slice(&0u16.to_le_bytes());
        dr.extend_from_slice(&2u16.to_le_bytes());
        dr.push(4);
        dr.push(0x01); // only col 0 (id) present
        dr.push(0x00); // not null
        dr.extend_from_slice(&7i32.to_le_bytes());

        let deletes =
            parse_mysql_rows_event(BINLOG_DELETE_ROWS_EVENT_V2, &dr, &table_maps).unwrap();
        assert_eq!(
            deletes,
            vec![PgOutputMsg::Delete {
                rel_id: 42,
                old_values: vec![
                    PgTupleValue::Text("7".into()),
                    PgTupleValue::Unchanged,
                    PgTupleValue::Unchanged,
                    PgTupleValue::Unchanged,
                ],
            }]
        );
    }

    #[test]
    fn test_checkpoint_save_and_load_roundtrip() {
        let port = 61234u16;
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rudis_cdc_ckpt_test_{}", unique));
        std::fs::create_dir_all(&dir).unwrap();

        set_cdc_checkpoint_dir(port, dir.clone());
        assert_eq!(load_checkpoint_lsn(port, "orders"), None);

        persist_checkpoints(port, Some(("orders", 0x0001_ABCD)), true);
        assert_eq!(load_checkpoint_lsn(port, "orders"), Some(0x0001_ABCD));
        assert_eq!(load_checkpoint_lsn(port, "missing"), None);

        // Updating a second subscription preserves the first.
        persist_checkpoints(port, Some(("users", 0x42)), true);
        assert_eq!(load_checkpoint_lsn(port, "orders"), Some(0x0001_ABCD));
        assert_eq!(load_checkpoint_lsn(port, "users"), Some(0x42));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_caching_sha2_password_scramble() {
        assert!(caching_sha2_password_scramble("", &[0x41u8; 20]).is_empty());

        let nonce = b"12345678901234567890";
        let token = caching_sha2_password_scramble("secret", nonce);
        assert_eq!(token.len(), 32);

        // Verify exact MySQL 8.0 formula:
        // XOR(SHA256(password), SHA256(SHA256(SHA256(password)) || nonce))
        let s1 = ring_digest(&SHA256, b"secret");
        let s2 = ring_digest(&SHA256, s1.as_ref());
        let mut ctx = Sha256Context::new(&SHA256);
        ctx.update(s2.as_ref());
        ctx.update(nonce);
        let s3 = ctx.finish();
        let expected: Vec<u8> = s1
            .as_ref()
            .iter()
            .zip(s3.as_ref().iter())
            .map(|(a, b)| a ^ b)
            .collect();
        assert_eq!(token, expected);

        // Verify algebraic inverse recovers SHA256(password).
        let recovered: Vec<u8> = token
            .iter()
            .zip(s3.as_ref().iter())
            .map(|(a, b)| a ^ b)
            .collect();
        assert_eq!(recovered.as_slice(), s1.as_ref());
    }

    #[test]
    fn test_url_tls_parsing() {
        let plain_pg = parse_source_url("postgres://u:p@127.0.0.1:5432/app").unwrap();
        assert_eq!(plain_pg.dialect, CdcDialect::Postgres);
        assert_eq!(plain_pg.tls_mode, CdcTlsMode::Disabled);
        assert_eq!(plain_pg.ssl_root_cert, None);

        let pg_req =
            parse_source_url("postgres://u:p@db.example.com:5432/app?sslmode=require").unwrap();
        assert_eq!(pg_req.dialect, CdcDialect::Postgres);
        assert_eq!(pg_req.tls_mode, CdcTlsMode::RequireNoVerify);
        assert_eq!(pg_req.database, "app");

        let pg_none =
            parse_source_url("postgresql://u:p@db.example.com/app?sslmode=verify-none").unwrap();
        assert_eq!(pg_none.tls_mode, CdcTlsMode::RequireNoVerify);

        let pg_tls = parse_source_url("postgresql+tls://u:p@db.example.com:5432/app").unwrap();
        assert_eq!(pg_tls.dialect, CdcDialect::Postgres);
        assert_eq!(pg_tls.tls_mode, CdcTlsMode::VerifyFull);

        let pg_ca = parse_source_url(
            "postgres+tls://u:p@db.example.com/app?sslmode=verify-ca&sslrootcert=/etc/rds-ca.pem",
        )
        .unwrap();
        assert_eq!(pg_ca.tls_mode, CdcTlsMode::VerifyCa);
        assert_eq!(pg_ca.ssl_root_cert, Some(PathBuf::from("/etc/rds-ca.pem")));

        let my_tls = parse_source_url("mysql+tls://root:pw@127.0.0.1:3306/shop").unwrap();
        assert_eq!(my_tls.dialect, CdcDialect::Mysql);
        assert_eq!(my_tls.tls_mode, CdcTlsMode::VerifyFull);
        assert_eq!(my_tls.database, "shop");

        let my_ssl = parse_source_url("mysql://root:pw@127.0.0.1:3306/shop?ssl=true").unwrap();
        assert_eq!(my_ssl.tls_mode, CdcTlsMode::RequireNoVerify);

        let my_req =
            parse_source_url("mysql://root:pw@127.0.0.1:3306/shop?ssl-mode=REQUIRED").unwrap();
        assert_eq!(my_req.tls_mode, CdcTlsMode::RequireNoVerify);

        let my_tls_req =
            parse_source_url("mysql+tls://root:pw@127.0.0.1:3306/shop?sslmode=require").unwrap();
        assert_eq!(my_tls_req.tls_mode, CdcTlsMode::RequireNoVerify);
    }

    #[test]
    fn test_mysql_column_def41_and_text_row_parse() {
        let mut col_pkt = Vec::new();
        for s in ["def", "app", "users", "users", "email", "email"] {
            col_pkt.push(s.len() as u8);
            col_pkt.extend_from_slice(s.as_bytes());
        }
        col_pkt.push(0x0c); // fixed-length fields length
        col_pkt.extend_from_slice(&45u16.to_le_bytes()); // charset
        col_pkt.extend_from_slice(&255u32.to_le_bytes()); // column length
        col_pkt.push(MYSQL_TYPE_VAR_STRING); // type
        col_pkt.extend_from_slice(&0u16.to_le_bytes()); // flags
        col_pkt.push(0); // decimals
        col_pkt.extend_from_slice(&0u16.to_le_bytes()); // filler

        let col = parse_mysql_column_def41(&col_pkt, 1).unwrap();
        assert_eq!(col.name, "email");
        assert_eq!(col.type_oid, MYSQL_TYPE_VAR_STRING as u32);
        assert!(!col.is_key);

        let mut row_pkt = Vec::new();
        row_pkt.push(2);
        row_pkt.extend_from_slice(b"42");
        row_pkt.push(0xfb); // NULL
        row_pkt.push(5);
        row_pkt.extend_from_slice(b"Alice");

        let row = parse_mysql_text_row(&row_pkt, 3).unwrap();
        assert_eq!(
            row,
            vec![
                PgTupleValue::Text("42".into()),
                PgTupleValue::Null,
                PgTupleValue::Text("Alice".into()),
            ]
        );
    }
}
