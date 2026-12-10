//! Open-source TSDB HTTP protocol adapters for Rudis Time-Series (zero external crates).
//!
//! Supported endpoints (served on `--metrics-port`):
//! - `POST /api/v1/write`       — **Prometheus Remote Write** (Snappy + Protobuf `WriteRequest`)
//! - `POST /api/v2/write`       — **InfluxDB Line Protocol** (`measurement,tag=v field=1.0 [ts]`)
//! - `POST /write`              — **InfluxDB v1 Line Protocol** alias
//! - `GET  /api/v1/query`       — **Prometheus / Grafana Instant Query** JSON API
//! - `GET  /api/v1/query_range` — **Prometheus / Grafana Range Query** JSON API

use std::collections::BTreeMap;

use super::{Aggregation, LabelFilter, query_matching_series, try_ingest_labeled_sample};

// ---------------------------------------------------------------------------
// 1. Pure-Rust Snappy raw block decompressor (for Prometheus Remote Write)
// ---------------------------------------------------------------------------

const MAX_SNAPPY_UNCOMPRESSED: usize = 32 * 1024 * 1024;
const MAX_PROMQL_DEPTH: usize = 64;

pub fn snappy_decompress(input: &[u8]) -> Result<Vec<u8>, String> {
    let mut pos = 0usize;
    let mut uncompressed_len: usize = 0;
    let mut shift = 0u32;
    loop {
        if pos >= input.len() {
            return Err("truncated snappy varint".to_string());
        }
        let b = input[pos];
        pos += 1;
        uncompressed_len |= ((b & 0x7f) as usize)
            .checked_shl(shift)
            .ok_or_else(|| "snappy varint overflow".to_string())?;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 35 {
            return Err("snappy varint too long".to_string());
        }
    }
    if uncompressed_len > MAX_SNAPPY_UNCOMPRESSED {
        return Err("snappy payload exceeds 32 MiB limit".to_string());
    }

    let mut out = Vec::with_capacity(uncompressed_len);
    while pos < input.len() {
        let tag = input[pos];
        pos += 1;
        match tag & 0x03 {
            0 => {
                // Literal
                let len_minus_1 = (tag >> 2) as usize;
                let lit_len = if len_minus_1 < 60 {
                    len_minus_1 + 1
                } else {
                    let extra = len_minus_1 - 59; // 1..=4
                    if pos.checked_add(extra).is_none_or(|e| e > input.len()) {
                        return Err("truncated snappy literal length".to_string());
                    }
                    let mut n = 0usize;
                    for i in 0..extra {
                        n |= (input[pos + i] as usize) << (8 * i);
                    }
                    pos += extra;
                    n.checked_add(1)
                        .ok_or_else(|| "snappy literal length overflow".to_string())?
                };
                let end = pos
                    .checked_add(lit_len)
                    .filter(|&e| e <= input.len())
                    .ok_or_else(|| "truncated snappy literal".to_string())?;
                out.extend_from_slice(&input[pos..end]);
                pos = end;
            }
            1 => {
                // Copy with 1-byte offset
                if pos >= input.len() {
                    return Err("truncated snappy copy1".to_string());
                }
                let len = (((tag >> 2) & 0x07) as usize) + 4;
                let offset = ((((tag >> 5) & 0x07) as usize) << 8) | (input[pos] as usize);
                pos += 1;
                snappy_copy(&mut out, offset, len)?;
            }
            2 => {
                // Copy with 2-byte offset
                if pos + 2 > input.len() {
                    return Err("truncated snappy copy2".to_string());
                }
                let len = ((tag >> 2) as usize) + 1;
                let offset = u16::from_le_bytes([input[pos], input[pos + 1]]) as usize;
                pos += 2;
                snappy_copy(&mut out, offset, len)?;
            }
            _ => {
                // Copy with 4-byte offset
                if pos + 4 > input.len() {
                    return Err("truncated snappy copy4".to_string());
                }
                let len = ((tag >> 2) as usize) + 1;
                let offset = u32::from_le_bytes([
                    input[pos],
                    input[pos + 1],
                    input[pos + 2],
                    input[pos + 3],
                ]) as usize;
                pos += 4;
                snappy_copy(&mut out, offset, len)?;
            }
        }
        if out.len() > uncompressed_len {
            return Err("snappy output exceeded declared length".to_string());
        }
    }
    if out.len() != uncompressed_len {
        return Err("snappy output length mismatch".to_string());
    }
    Ok(out)
}

#[inline]
fn snappy_copy(out: &mut Vec<u8>, offset: usize, len: usize) -> Result<(), String> {
    if offset == 0 || offset > out.len() {
        return Err("invalid snappy copy offset".to_string());
    }
    let start = out.len() - offset;
    for i in 0..len {
        let b = out[start + (i % offset)];
        out.push(b);
    }
    Ok(())
}

/// Minimal Snappy raw block compressor (literals only, valid Snappy format) for tests/clients.
#[cfg(test)]
pub fn snappy_compress_literals(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() + 16);
    let mut n = input.len();
    loop {
        let mut b = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
    let mut pos = 0;
    while pos < input.len() {
        let chunk = (input.len() - pos).min(60);
        out.push(((chunk - 1) as u8) << 2);
        out.extend_from_slice(&input[pos..pos + chunk]);
        pos += chunk;
    }
    out
}

// ---------------------------------------------------------------------------
// 2. Prometheus Remote Write Protobuf decoder (`POST /api/v1/write`)
// ---------------------------------------------------------------------------

struct PbReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> PbReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_varint(&mut self) -> Result<u64, String> {
        let mut val = 0u64;
        let mut shift = 0u32;
        loop {
            if self.pos >= self.buf.len() {
                return Err("truncated protobuf varint".to_string());
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            val |= ((b & 0x7f) as u64)
                .checked_shl(shift)
                .ok_or_else(|| "protobuf varint overflow".to_string())?;
            if (b & 0x80) == 0 {
                return Ok(val);
            }
            shift += 7;
            if shift >= 64 {
                return Err("protobuf varint too long".to_string());
            }
        }
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], String> {
        let len = usize::try_from(self.read_varint()?)
            .map_err(|_| "truncated protobuf bytes".to_string())?;
        let end = self
            .pos
            .checked_add(len)
            .filter(|&e| e <= self.buf.len())
            .ok_or_else(|| "truncated protobuf bytes".to_string())?;
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn read_fixed64(&mut self) -> Result<u64, String> {
        if self.pos + 8 > self.buf.len() {
            return Err("truncated protobuf fixed64".to_string());
        }
        let v = u64::from_le_bytes(self.buf[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(v)
    }

    fn skip_field(&mut self, wire_type: u64) -> Result<(), String> {
        match wire_type {
            0 => {
                let _ = self.read_varint()?;
            }
            1 => {
                let _ = self.read_fixed64()?;
            }
            2 => {
                let _ = self.read_bytes()?;
            }
            5 => {
                if self.pos + 4 > self.buf.len() {
                    return Err("truncated protobuf fixed32".to_string());
                }
                self.pos += 4;
            }
            _ => return Err(format!("unsupported protobuf wire type {}", wire_type)),
        }
        Ok(())
    }
}

/// Decodes a Prometheus `WriteRequest` (either raw Protobuf or Snappy-compressed)
/// and ingests every sample into Rudis Time-Series. Returns ingested sample count.
pub fn ingest_prometheus_remote_write(
    body: &[u8],
    is_snappy: bool,
    base_port: u16,
) -> Result<usize, String> {
    let raw_owned;
    let raw: &[u8] = if is_snappy {
        raw_owned = snappy_decompress(body)?;
        &raw_owned
    } else {
        body
    };

    let mut r = PbReader::new(raw);
    let mut ingested = 0usize;
    while r.remaining() > 0 {
        let tag = r.read_varint()?;
        let field = tag >> 3;
        let wire = tag & 7;
        if field == 1 && wire == 2 {
            // TimeSeries message
            let ts_bytes = r.read_bytes()?;
            ingested += ingest_prom_timeseries(ts_bytes, base_port)?;
        } else {
            r.skip_field(wire)?;
        }
    }
    Ok(ingested)
}

fn ingest_prom_timeseries(buf: &[u8], base_port: u16) -> Result<usize, String> {
    let mut r = PbReader::new(buf);
    let mut labels = BTreeMap::new();
    let mut samples: Vec<(u64, f64)> = Vec::new();

    while r.remaining() > 0 {
        let tag = r.read_varint()?;
        let field = tag >> 3;
        let wire = tag & 7;
        match (field, wire) {
            (1, 2) => {
                // Label { string name = 1; string value = 2; }
                let lb = r.read_bytes()?;
                let mut lr = PbReader::new(lb);
                let mut k = String::new();
                let mut v = String::new();
                while lr.remaining() > 0 {
                    let ltag = lr.read_varint()?;
                    match (ltag >> 3, ltag & 7) {
                        (1, 2) => k = String::from_utf8_lossy(lr.read_bytes()?).to_string(),
                        (2, 2) => v = String::from_utf8_lossy(lr.read_bytes()?).to_string(),
                        (_, w) => lr.skip_field(w)?,
                    }
                }
                if !k.is_empty() {
                    labels.insert(k, v);
                }
            }
            (2, 2) => {
                // Sample { double value = 1; int64 timestamp = 2; }
                let sb = r.read_bytes()?;
                let mut sr = PbReader::new(sb);
                let mut val = 0.0f64;
                let mut ts_ms = 0u64;
                while sr.remaining() > 0 {
                    let stag = sr.read_varint()?;
                    match (stag >> 3, stag & 7) {
                        (1, 1) => val = f64::from_bits(sr.read_fixed64()?),
                        (2, 0) => ts_ms = (sr.read_varint()? as i64).max(0) as u64,
                        (_, w) => sr.skip_field(w)?,
                    }
                }
                if val.is_finite() {
                    samples.push((ts_ms, val));
                }
            }
            (_, w) => r.skip_field(w)?,
        }
    }

    if samples.is_empty() {
        return Ok(0);
    }
    let key = canonical_series_key(&labels);
    let count = samples.len();
    for (ts_ms, val) in samples {
        try_ingest_labeled_sample(base_port, &key, ts_ms, val, 0, &labels)?;
    }
    Ok(count)
}

fn canonical_series_key(labels: &BTreeMap<String, String>) -> String {
    let metric = labels
        .get("__name__")
        .map(String::as_str)
        .unwrap_or("metric");
    let mut key = String::with_capacity(metric.len() + labels.len() * 16);
    key.push_str(metric);
    let mut first = true;
    for (k, v) in labels {
        if k == "__name__" {
            continue;
        }
        key.push(if first { '{' } else { ',' });
        first = false;
        key.push_str(k);
        key.push('=');
        key.push_str(v);
    }
    if !first {
        key.push('}');
    }
    key
}

// ---------------------------------------------------------------------------
// 3. InfluxDB Line Protocol ingestion (`POST /api/v2/write`, `POST /write`)
// ---------------------------------------------------------------------------

/// Parses InfluxDB Line Protocol lines (`measurement,tag=v field=1.23,f2=4i [ts]`)
/// and ingests every numeric field into Rudis Time-Series.
pub fn ingest_influx_line_protocol(
    body: &str,
    precision: &str,
    base_port: u16,
) -> Result<usize, String> {
    let now_ms = super::unix_now_ms();
    let mut ingested = 0usize;
    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let Some(meas_and_tags) = parts.next() else {
            continue;
        };
        let Some(fields_str) = parts.next() else {
            return Err("invalid line protocol: missing fields".to_string());
        };
        let ts_ms = match parts.next() {
            Some(ts_raw) => {
                let raw: i64 = ts_raw
                    .parse()
                    .map_err(|_| format!("invalid timestamp '{}'", ts_raw))?;
                let raw_u = raw.max(0) as u64;
                match precision {
                    "s" => raw_u.saturating_mul(1_000),
                    "ms" => raw_u,
                    "u" | "us" => raw_u / 1_000,
                    _ => raw_u / 1_000_000, // default "ns"
                }
            }
            None => now_ms,
        };

        let mut tag_iter = meas_and_tags.split(',');
        let measurement = tag_iter.next().unwrap_or("");
        if measurement.is_empty() {
            return Err("invalid line protocol: empty measurement".to_string());
        }
        let mut base_labels = BTreeMap::new();
        base_labels.insert("measurement".to_string(), measurement.to_string());
        for kv in tag_iter {
            if let Some((k, v)) = kv.split_once('=') {
                base_labels.insert(k.to_string(), v.to_string());
            }
        }

        for field_kv in fields_str.split(',') {
            let Some((fname, fval_raw)) = field_kv.split_once('=') else {
                continue;
            };
            let cleaned = fval_raw.trim_end_matches(['i', 'u']);
            let Ok(val) = cleaned.parse::<f64>() else {
                continue; // skip string/boolean fields
            };
            if !val.is_finite() {
                continue;
            }
            let mut labels = base_labels.clone();
            labels.insert("__name__".to_string(), format!("{}_{}", measurement, fname));
            labels.insert("field".to_string(), fname.to_string());
            let key = canonical_series_key(&labels);
            try_ingest_labeled_sample(base_port, &key, ts_ms, val, 0, &labels)?;
            ingested += 1;
        }
    }
    Ok(ingested)
}

// ---------------------------------------------------------------------------
// 4. Prometheus / Grafana HTTP Query API (`GET /api/v1/query`, `query_range`)
// ---------------------------------------------------------------------------

pub(crate) fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
                && let Ok(v) = u8::from_str_radix(hex, 16)
            {
                out.push(v);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

pub(crate) fn parse_query_params(query_str: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in query_str.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(url_decode(k), url_decode(v));
        }
    }
    map
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeFn {
    Rate,
    Irate,
    Increase,
    AvgOverTime,
    SumOverTime,
    MinOverTime,
    MaxOverTime,
    CountOverTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GroupModifier {
    None,
    By(Vec<String>),
    Without(Vec<String>),
}

#[derive(Debug, Clone)]
enum PromExpr {
    Scalar(f64),
    VectorSelector {
        filters: Vec<LabelFilter>,
        offset_ms: u64,
    },
    MatrixSelector {
        filters: Vec<LabelFilter>,
        range_ms: u64,
        offset_ms: u64,
    },
    Subquery {
        expr: Box<PromExpr>,
        range_ms: u64,
        step_ms: u64,
        offset_ms: u64,
    },
    RangeCall {
        kind: RangeFn,
        arg: Box<PromExpr>,
    },
    Aggregate {
        agg: Aggregation,
        modifier: GroupModifier,
        expr: Box<PromExpr>,
    },
    TopBottomK {
        is_top: bool,
        k: usize,
        modifier: GroupModifier,
        expr: Box<PromExpr>,
    },
    HistogramQuantile {
        phi: Box<PromExpr>,
        expr: Box<PromExpr>,
    },
    Binary {
        op: BinOp,
        lhs: Box<PromExpr>,
        rhs: Box<PromExpr>,
    },
}

fn parse_duration_ms(s: &str) -> Option<u64> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }
    if let Some(v) = t.strip_suffix("ms") {
        v.parse::<u64>().ok()
    } else if let Some(v) = t.strip_suffix('s') {
        v.parse::<u64>().ok().map(|n| n.saturating_mul(1_000))
    } else if let Some(v) = t.strip_suffix('m') {
        v.parse::<u64>().ok().map(|n| n.saturating_mul(60_000))
    } else if let Some(v) = t.strip_suffix('h') {
        v.parse::<u64>().ok().map(|n| n.saturating_mul(3_600_000))
    } else if let Some(v) = t.strip_suffix('d') {
        v.parse::<u64>().ok().map(|n| n.saturating_mul(86_400_000))
    } else if let Some(v) = t.strip_suffix('w') {
        v.parse::<u64>().ok().map(|n| n.saturating_mul(604_800_000))
    } else {
        t.parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(|n| (n * 1_000.0) as u64)
    }
}

fn parse_explicit_duration_ms(s: &str) -> Option<u64> {
    let t = s.trim();
    if t.ends_with("ms")
        || t.ends_with('s')
        || t.ends_with('m')
        || t.ends_with('h')
        || t.ends_with('d')
        || t.ends_with('w')
    {
        parse_duration_ms(t)
    } else {
        None
    }
}

fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        s = s.trim();
        if !(s.starts_with('(') && s.ends_with(')')) {
            return s;
        }
        let bytes = s.as_bytes();
        let mut depth = 0i32;
        let mut in_quote: Option<u8> = None;
        let mut escaped = false;
        let mut matches_end = false;
        for (i, &b) in bytes.iter().enumerate() {
            if let Some(q) = in_quote {
                if escaped {
                    escaped = false;
                } else if b == b'\\' && q != b'`' {
                    escaped = true;
                } else if b == q {
                    in_quote = None;
                }
                continue;
            }
            match b {
                b'"' | b'\'' | b'`' => in_quote = Some(b),
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        matches_end = i == bytes.len() - 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        if matches_end {
            s = &s[1..s.len() - 1];
        } else {
            return s;
        }
    }
}

fn find_matching_delim(s: &str, open_idx: usize, open: u8, close: u8) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(open_idx) != Some(&open) {
        return None;
    }
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate().skip(open_idx) {
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' && q != b'`' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            continue;
        }
        if matches!(b, b'"' | b'\'' | b'`') {
            in_quote = Some(b);
        } else if b == open {
            depth += 1;
        } else if b == close {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

fn find_last_top_level_open_bracket(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut paren = 0i32;
    let mut brace = 0i32;
    let mut bracket = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    let mut last_open = None;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' && q != b'`' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            continue;
        }
        match b {
            b'"' | b'\'' | b'`' => in_quote = Some(b),
            b'(' => paren += 1,
            b')' => paren -= 1,
            b'{' => brace += 1,
            b'}' => brace -= 1,
            b'[' => {
                if paren == 0 && brace == 0 && bracket == 0 {
                    last_open = Some(i);
                }
                bracket += 1;
            }
            b']' => {
                bracket -= 1;
            }
            _ => {}
        }
    }
    if paren == 0 && brace == 0 && bracket == 0 {
        last_open
    } else {
        None
    }
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut paren = 0i32;
    let mut brace = 0i32;
    let mut bracket = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' && q != b'`' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            continue;
        }
        match b {
            b'"' | b'\'' | b'`' => in_quote = Some(b),
            b'(' => paren += 1,
            b')' => paren -= 1,
            b'{' => brace += 1,
            b'}' => brace -= 1,
            b'[' => bracket += 1,
            b']' => bracket -= 1,
            b',' if paren == 0 && brace == 0 && bracket == 0 => {
                out.push(s[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    let tail = s[start..].trim();
    if !tail.is_empty() || !out.is_empty() {
        out.push(tail);
    }
    out
}

fn find_top_level_binop(s: &str, ops: &[u8]) -> Option<(usize, u8)> {
    let bytes = s.as_bytes();
    let mut paren = 0i32;
    let mut brace = 0i32;
    let mut bracket = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    let mut found = None;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' && q != b'`' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            continue;
        }
        match b {
            b'"' | b'\'' | b'`' => in_quote = Some(b),
            b'(' => paren += 1,
            b')' => paren -= 1,
            b'{' => brace += 1,
            b'}' => brace -= 1,
            b'[' => bracket += 1,
            b']' => bracket -= 1,
            _ if paren == 0 && brace == 0 && bracket == 0 && ops.contains(&b) => {
                if matches!(b, b'+' | b'-') {
                    // Check if unary or scientific notation exponent sign (e.g., 1e-5).
                    let prev_non_ws = s[..i].bytes().rev().find(|c| !c.is_ascii_whitespace());
                    let is_unary = match prev_non_ws {
                        None => true,
                        Some(p) => matches!(p, b'+' | b'-' | b'*' | b'/' | b',' | b'('),
                    };
                    let is_sci = i >= 2
                        && matches!(bytes[i - 1], b'e' | b'E')
                        && bytes[i - 2].is_ascii_digit();
                    if is_unary || is_sci {
                        continue;
                    }
                }
                found = Some((i, b));
            }
            _ => {}
        }
    }
    found
}

fn strip_trailing_offset(s: &str) -> (&str, u64) {
    let trimmed = s.trim();
    // Split off the last whitespace-separated token and check if it is an explicit duration.
    let Some(last_ws) = trimmed.rfind(|c: char| c.is_ascii_whitespace()) else {
        return (trimmed, 0);
    };
    let dur_tok = &trimmed[last_ws + 1..];
    let Some(dur_ms) = parse_explicit_duration_ms(dur_tok) else {
        return (trimmed, 0);
    };
    let before_dur = trimmed[..last_ws].trim_end();
    if before_dur.len() < 6 {
        return (trimmed, 0);
    }
    let offset_start = before_dur.len() - 6;
    if !before_dur[offset_start..].eq_ignore_ascii_case("offset") {
        return (trimmed, 0);
    }
    if offset_start > 0 {
        let prev = before_dur.as_bytes()[offset_start - 1];
        if prev.is_ascii_alphanumeric() || prev == b'_' {
            return (trimmed, 0);
        }
    }
    let base = before_dur[..offset_start].trim_end();
    // Verify `base` has balanced delimiters so `offset` wasn't inside quotes/parens/braces.
    let mut paren = 0i32;
    let mut brace = 0i32;
    let mut bracket = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    for &b in base.as_bytes() {
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' && q != b'`' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            continue;
        }
        match b {
            b'"' | b'\'' | b'`' => in_quote = Some(b),
            b'(' => paren += 1,
            b')' => paren -= 1,
            b'{' => brace += 1,
            b'}' => brace -= 1,
            b'[' => bracket += 1,
            b']' => bracket -= 1,
            _ => {}
        }
    }
    if in_quote.is_none() && paren == 0 && brace == 0 && bracket == 0 && !base.is_empty() {
        (base, dur_ms)
    } else {
        (trimmed, 0)
    }
}

fn parse_group_modifier(s: &str) -> Result<Option<(GroupModifier, &str)>, String> {
    let t = s.trim_start();
    let (is_without, rest) = if t.len() >= 7
        && t[..7].eq_ignore_ascii_case("without")
        && t.as_bytes()
            .get(7)
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'(')
    {
        (true, t[7..].trim_start())
    } else if t.len() >= 2
        && t[..2].eq_ignore_ascii_case("by")
        && t.as_bytes()
            .get(2)
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'(')
    {
        (false, t[2..].trim_start())
    } else {
        return Ok(None);
    };

    if !rest.starts_with('(') {
        return Err("expected '(' after by/without modifier".to_string());
    }
    let close = find_matching_delim(rest, 0, b'(', b')')
        .ok_or_else(|| "unclosed '(' in by/without modifier".to_string())?;
    let cols: Vec<String> = rest[1..close]
        .split(',')
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect();
    let modifier = if is_without {
        GroupModifier::Without(cols)
    } else {
        GroupModifier::By(cols)
    };
    Ok(Some((modifier, rest[close + 1..].trim_start())))
}

fn parse_selector_filters(cur: &str) -> Result<Vec<LabelFilter>, String> {
    let cur = cur.trim();
    let mut filters = Vec::new();
    let (metric_name, brace_body) = if let Some(lb) = cur.find('{') {
        let rb = cur
            .rfind('}')
            .ok_or_else(|| "unclosed '{' in selector".to_string())?;
        if !cur[rb + 1..].trim().is_empty() {
            return Err(format!("unexpected trailing tokens in selector '{}'", cur));
        }
        (cur[..lb].trim(), Some(&cur[lb + 1..rb]))
    } else {
        (cur, None)
    };
    if !metric_name.is_empty() {
        filters.push(LabelFilter::Eq(
            "__name__".to_string(),
            metric_name.to_string(),
        ));
    }
    if let Some(body) = brace_body {
        for part in split_top_level_commas(body) {
            let p = part.trim();
            if p.is_empty() {
                continue;
            }
            if let Some((k, v)) = p.split_once("!~") {
                filters.push(LabelFilter::RegexNotMatch(
                    k.trim().to_string(),
                    v.trim().trim_matches('"').to_string(),
                ));
            } else if let Some((k, v)) = p.split_once("=~") {
                filters.push(LabelFilter::RegexMatch(
                    k.trim().to_string(),
                    v.trim().trim_matches('"').to_string(),
                ));
            } else if let Some((k, v)) = p.split_once("!=") {
                filters.push(LabelFilter::Neq(
                    k.trim().to_string(),
                    v.trim().trim_matches('"').to_string(),
                ));
            } else if let Some((k, v)) = p.split_once('=') {
                filters.push(LabelFilter::Eq(
                    k.trim().to_string(),
                    v.trim().trim_matches('"').to_string(),
                ));
            }
        }
    }
    if filters.is_empty() {
        return Err("empty PromQL selector".to_string());
    }
    Ok(filters)
}

fn parse_promql_expr(expr: &str, depth: usize) -> Result<PromExpr, String> {
    if depth > MAX_PROMQL_DEPTH {
        return Err("PromQL expression exceeds max nesting depth".to_string());
    }
    let cur = strip_outer_parens(expr);
    if cur.is_empty() {
        return Err("empty PromQL expression".to_string());
    }

    // 1. Binary arithmetic operators: lowest precedence (+/-), then higher (*/).
    if let Some((pos, op_b)) = find_top_level_binop(cur, b"+-") {
        let op = if op_b == b'+' { BinOp::Add } else { BinOp::Sub };
        let lhs = parse_promql_expr(&cur[..pos], depth + 1)?;
        let rhs = parse_promql_expr(&cur[pos + 1..], depth + 1)?;
        return Ok(PromExpr::Binary {
            op,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
        });
    }
    if let Some((pos, op_b)) = find_top_level_binop(cur, b"*/") {
        let op = if op_b == b'*' { BinOp::Mul } else { BinOp::Div };
        let lhs = parse_promql_expr(&cur[..pos], depth + 1)?;
        let rhs = parse_promql_expr(&cur[pos + 1..], depth + 1)?;
        return Ok(PromExpr::Binary {
            op,
            lhs: Box::new(lhs),
            rhs: Box::new(rhs),
        });
    }

    // 2. Unary +/- (e.g. `-0.1`, `-metric`)
    if let Some(rest) = cur.strip_prefix('-') {
        let rest_t = rest.trim();
        if let Ok(v) = rest_t.parse::<f64>()
            && rest_t
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_digit() || b == b'.')
        {
            return Ok(PromExpr::Scalar(-v));
        }
        let inner = parse_promql_expr(rest_t, depth + 1)?;
        return Ok(PromExpr::Binary {
            op: BinOp::Mul,
            lhs: Box::new(PromExpr::Scalar(-1.0)),
            rhs: Box::new(inner),
        });
    }
    if let Some(rest) = cur.strip_prefix('+') {
        return parse_promql_expr(rest, depth + 1);
    }

    // 3. Optional trailing `offset <duration>`
    let (cur, offset_ms) = strip_trailing_offset(cur);

    // 4. Trailing `[range]` (MatrixSelector) or `[range:step]` (Subquery)
    if cur.ends_with(']')
        && let Some(lb) = find_last_top_level_open_bracket(cur)
        && find_matching_delim(cur, lb, b'[', b']') == Some(cur.len() - 1)
    {
        let inner_bracket = cur[lb + 1..cur.len() - 1].trim();
        let before = cur[..lb].trim();
        if let Some((range_str, step_str)) = inner_bracket.split_once(':') {
            let range_ms = parse_duration_ms(range_str)
                .ok_or_else(|| format!("invalid subquery range '{}'", range_str))?;
            let step_ms = if step_str.trim().is_empty() {
                (range_ms / 5).max(1_000)
            } else {
                parse_duration_ms(step_str)
                    .ok_or_else(|| format!("invalid subquery step '{}'", step_str))?
            };
            let inner_expr = parse_promql_expr(before, depth + 1)?;
            return Ok(PromExpr::Subquery {
                expr: Box::new(inner_expr),
                range_ms,
                step_ms,
                offset_ms,
            });
        } else {
            let range_ms = parse_duration_ms(inner_bracket)
                .ok_or_else(|| format!("invalid range duration '{}'", inner_bracket))?;
            let filters = parse_selector_filters(before)?;
            return Ok(PromExpr::MatrixSelector {
                filters,
                range_ms,
                offset_ms,
            });
        }
    }

    // 5. Numeric scalar literal
    if offset_ms == 0
        && cur
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_digit() || b == b'.')
        && let Ok(v) = cur.parse::<f64>()
    {
        return Ok(PromExpr::Scalar(v));
    }

    // 6. Aggregations, topk/bottomk, histogram_quantile, and range functions.
    let ident_end = cur
        .bytes()
        .position(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
        .unwrap_or(cur.len());
    let ident = &cur[..ident_end];
    let after_ident = cur[ident_end..].trim_start();
    let ident_lower = ident.to_ascii_lowercase();

    // 6a. `topk` / `bottomk`
    if (ident_lower == "topk" || ident_lower == "bottomk") && !after_ident.is_empty() {
        let (lead_mod, after_mod) = match parse_group_modifier(after_ident)? {
            Some((m, r)) => (Some(m), r),
            None => (None, after_ident),
        };
        if after_mod.starts_with('(')
            && let Some(close) = find_matching_delim(after_mod, 0, b'(', b')')
        {
            let args_str = &after_mod[1..close];
            let trailing = after_mod[close + 1..].trim();
            let modifier = if let Some(m) = lead_mod {
                if !trailing.is_empty() {
                    return Err(format!("unexpected trailing tokens '{}'", trailing));
                }
                m
            } else if !trailing.is_empty() {
                match parse_group_modifier(trailing)? {
                    Some((m, rest)) if rest.trim().is_empty() => m,
                    _ => return Err(format!("unexpected trailing tokens '{}'", trailing)),
                }
            } else {
                GroupModifier::None
            };
            let args = split_top_level_commas(args_str);
            if args.len() != 2 {
                return Err(format!("{} expects 2 arguments (k, expr)", ident_lower));
            }
            let k_val = args[0]
                .parse::<f64>()
                .map_err(|_| format!("invalid k '{}' for {}", args[0], ident_lower))?;
            if !k_val.is_finite() || k_val < 0.0 {
                return Err(format!("invalid k '{}' for {}", args[0], ident_lower));
            }
            let inner = parse_promql_expr(args[1], depth + 1)?;
            return Ok(PromExpr::TopBottomK {
                is_top: ident_lower == "topk",
                k: k_val as usize,
                modifier,
                expr: Box::new(inner),
            });
        }
    }

    // 6b. Cross-series aggregations: `sum`, `avg`, `min`, `max`, `count`, `first`, `last`
    if let Some(agg_kind) = Aggregation::parse(&ident_lower)
        && !after_ident.is_empty()
    {
        let (lead_mod, after_mod) = match parse_group_modifier(after_ident)? {
            Some((m, r)) => (Some(m), r),
            None => (None, after_ident),
        };
        if after_mod.starts_with('(')
            && let Some(close) = find_matching_delim(after_mod, 0, b'(', b')')
        {
            let inner_str = &after_mod[1..close];
            let trailing = after_mod[close + 1..].trim();
            let modifier = if let Some(m) = lead_mod {
                if !trailing.is_empty() {
                    return Err(format!("unexpected trailing tokens '{}'", trailing));
                }
                m
            } else if !trailing.is_empty() {
                match parse_group_modifier(trailing)? {
                    Some((m, rest)) if rest.trim().is_empty() => m,
                    _ => return Err(format!("unexpected trailing tokens '{}'", trailing)),
                }
            } else {
                GroupModifier::None
            };
            let inner = parse_promql_expr(inner_str, depth + 1)?;
            return Ok(PromExpr::Aggregate {
                agg: agg_kind,
                modifier,
                expr: Box::new(inner),
            });
        }
    }

    // 6c. `histogram_quantile(phi, expr)`
    if ident_lower == "histogram_quantile"
        && after_ident.starts_with('(')
        && find_matching_delim(after_ident, 0, b'(', b')') == Some(after_ident.len() - 1)
    {
        let args = split_top_level_commas(&after_ident[1..after_ident.len() - 1]);
        if args.len() != 2 {
            return Err("histogram_quantile expects 2 arguments (phi, expr)".to_string());
        }
        let phi = parse_promql_expr(args[0], depth + 1)?;
        let inner = parse_promql_expr(args[1], depth + 1)?;
        return Ok(PromExpr::HistogramQuantile {
            phi: Box::new(phi),
            expr: Box::new(inner),
        });
    }

    // 6d. Range functions: `rate`, `irate`, `increase`, `*_over_time`
    let range_fn_opt = match ident_lower.as_str() {
        "rate" => Some(RangeFn::Rate),
        "irate" => Some(RangeFn::Irate),
        "increase" => Some(RangeFn::Increase),
        "avg_over_time" => Some(RangeFn::AvgOverTime),
        "sum_over_time" => Some(RangeFn::SumOverTime),
        "min_over_time" => Some(RangeFn::MinOverTime),
        "max_over_time" => Some(RangeFn::MaxOverTime),
        "count_over_time" => Some(RangeFn::CountOverTime),
        _ => None,
    };
    if let Some(kind) = range_fn_opt
        && after_ident.starts_with('(')
        && find_matching_delim(after_ident, 0, b'(', b')') == Some(after_ident.len() - 1)
    {
        let inner_str = &after_ident[1..after_ident.len() - 1];
        let inner = parse_promql_expr(inner_str, depth + 1)?;
        return Ok(PromExpr::RangeCall {
            kind,
            arg: Box::new(inner),
        });
    }

    // 7. Plain vector selector
    let filters = parse_selector_filters(cur)?;
    Ok(PromExpr::VectorSelector { filters, offset_ms })
}

fn eval_range_fn(samples: &[super::Sample], kind: RangeFn) -> Option<super::Sample> {
    if samples.is_empty() {
        return None;
    }
    let last = *samples.last()?;
    match kind {
        RangeFn::AvgOverTime => Some(super::Sample {
            ts_ms: last.ts_ms,
            value: samples.iter().map(|s| s.value).sum::<f64>() / samples.len() as f64,
        }),
        RangeFn::SumOverTime => Some(super::Sample {
            ts_ms: last.ts_ms,
            value: samples.iter().map(|s| s.value).sum(),
        }),
        RangeFn::MinOverTime => Some(super::Sample {
            ts_ms: last.ts_ms,
            value: samples
                .iter()
                .map(|s| s.value)
                .fold(f64::INFINITY, f64::min),
        }),
        RangeFn::MaxOverTime => Some(super::Sample {
            ts_ms: last.ts_ms,
            value: samples
                .iter()
                .map(|s| s.value)
                .fold(f64::NEG_INFINITY, f64::max),
        }),
        RangeFn::CountOverTime => Some(super::Sample {
            ts_ms: last.ts_ms,
            value: samples.len() as f64,
        }),
        RangeFn::Rate | RangeFn::Irate | RangeFn::Increase => {
            if samples.len() < 2 {
                return None;
            }
            let first = match kind {
                RangeFn::Irate => samples[samples.len() - 2],
                _ => samples[0],
            };
            let dt_sec = ((last.ts_ms.saturating_sub(first.ts_ms)) as f64) / 1000.0;
            if dt_sec <= 0.0 {
                return None;
            }
            let has_nan = if matches!(kind, RangeFn::Irate) {
                first.value.is_nan() || last.value.is_nan()
            } else {
                samples.iter().any(|s| s.value.is_nan())
            };
            if has_nan {
                return Some(super::Sample {
                    ts_ms: last.ts_ms,
                    value: f64::NAN,
                });
            }
            // Counter reset handling: if value dropped, accumulate positive deltas.
            let mut delta = 0.0f64;
            if matches!(kind, RangeFn::Irate) {
                delta = if last.value >= first.value {
                    last.value - first.value
                } else {
                    last.value
                };
            } else {
                for w in samples.windows(2) {
                    if w[1].value >= w[0].value {
                        delta += w[1].value - w[0].value;
                    } else {
                        delta += w[1].value;
                    }
                }
            }
            let val = match kind {
                RangeFn::Increase => delta,
                RangeFn::Rate | RangeFn::Irate => delta / dt_sec,
                _ => unreachable!(),
            };
            Some(super::Sample {
                ts_ms: last.ts_ms,
                value: val,
            })
        }
    }
}

fn build_group_key(
    labels: &BTreeMap<String, String>,
    modifier: &GroupModifier,
) -> BTreeMap<String, String> {
    match modifier {
        GroupModifier::None => BTreeMap::new(),
        GroupModifier::By(cols) => {
            let mut gkey = BTreeMap::new();
            for k in cols {
                if let Some(v) = labels.get(k) {
                    gkey.insert(k.clone(), v.clone());
                }
            }
            gkey
        }
        GroupModifier::Without(cols) => {
            let mut gkey = labels.clone();
            gkey.remove("__name__");
            for k in cols {
                gkey.remove(k);
            }
            gkey
        }
    }
}

fn group_and_aggregate(
    rows: Vec<(BTreeMap<String, String>, super::Sample)>,
    agg: Aggregation,
    modifier: &GroupModifier,
) -> Vec<(BTreeMap<String, String>, super::Sample)> {
    let mut groups: BTreeMap<BTreeMap<String, String>, (u64, Vec<f64>)> = BTreeMap::new();
    for (labels, smp) in rows {
        let gkey = build_group_key(&labels, modifier);
        let entry = groups
            .entry(gkey)
            .or_insert_with(|| (smp.ts_ms, Vec::new()));
        entry.0 = entry.0.max(smp.ts_ms);
        entry.1.push(smp.value);
    }
    groups
        .into_iter()
        .map(|(gkey, (ts_ms, vals))| {
            let val = match agg {
                Aggregation::Avg => vals.iter().sum::<f64>() / vals.len() as f64,
                Aggregation::Sum => vals.iter().sum(),
                Aggregation::Min => vals.iter().copied().fold(f64::INFINITY, f64::min),
                Aggregation::Max => vals.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                Aggregation::First => vals[0],
                Aggregation::Last => *vals.last().unwrap(),
                Aggregation::Count => vals.len() as f64,
            };
            (gkey, super::Sample { ts_ms, value: val })
        })
        .collect()
}

fn parse_le_bound(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("+inf") || t.eq_ignore_ascii_case("inf") {
        Some(f64::INFINITY)
    } else if t.eq_ignore_ascii_case("-inf") {
        Some(f64::NEG_INFINITY)
    } else {
        t.parse::<f64>().ok().filter(|v| !v.is_nan())
    }
}

fn compute_histogram_quantile(phi: f64, buckets: &mut [(f64, f64)]) -> f64 {
    if phi.is_nan() {
        return f64::NAN;
    }
    if phi < 0.0 {
        return f64::NEG_INFINITY;
    }
    if phi > 1.0 {
        return f64::INFINITY;
    }
    if buckets.len() < 2 {
        return f64::NAN;
    }
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let last_bound = buckets[buckets.len() - 1].0;
    if !last_bound.is_infinite() || last_bound.is_sign_negative() {
        return f64::NAN;
    }
    // Ensure monotonic cumulative counts.
    for i in 1..buckets.len() {
        if buckets[i].1 < buckets[i - 1].1 {
            buckets[i].1 = buckets[i - 1].1;
        }
    }
    let total = buckets[buckets.len() - 1].1;
    if total <= 0.0 || total.is_nan() {
        return f64::NAN;
    }
    let rank = phi * total;
    let b = buckets[..buckets.len() - 1]
        .iter()
        .position(|(_, count)| *count >= rank)
        .unwrap_or(buckets.len() - 1);
    if b == buckets.len() - 1 {
        return buckets[buckets.len() - 2].0;
    }
    if b == 0 && buckets[0].0 <= 0.0 {
        return buckets[0].0;
    }
    let mut bucket_start = 0.0f64;
    let bucket_end = buckets[b].0;
    let mut count = buckets[b].1;
    let mut adj_rank = rank;
    if b > 0 {
        bucket_start = buckets[b - 1].0;
        count -= buckets[b - 1].1;
        adj_rank -= buckets[b - 1].1;
    }
    if !bucket_start.is_finite() {
        return f64::NAN;
    }
    if count <= 0.0 {
        return bucket_start;
    }
    bucket_start + (bucket_end - bucket_start) * (adj_rank / count)
}

fn apply_binop(op: BinOp, a: f64, b: f64) -> f64 {
    match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div => a / b,
    }
}

#[derive(Debug, Clone)]
enum EvalValue {
    Scalar(f64),
    Vector(Vec<(BTreeMap<String, String>, super::Sample)>),
    Matrix(Vec<(BTreeMap<String, String>, Vec<super::Sample>)>),
}

fn infer_latest_ts(expr: &PromExpr, depth: usize) -> Result<Option<u64>, String> {
    if depth > MAX_PROMQL_DEPTH {
        return Err("PromQL expression exceeds max nesting depth".to_string());
    }
    match expr {
        PromExpr::Scalar(_) => Ok(None),
        PromExpr::VectorSelector { filters, .. } | PromExpr::MatrixSelector { filters, .. } => {
            Ok(super::latest_ts_matching(filters))
        }
        PromExpr::Subquery { expr, .. }
        | PromExpr::RangeCall { arg: expr, .. }
        | PromExpr::Aggregate { expr, .. }
        | PromExpr::TopBottomK { expr, .. }
        | PromExpr::HistogramQuantile { expr, .. } => infer_latest_ts(expr, depth + 1),
        PromExpr::Binary { lhs, rhs, .. } => {
            match (
                infer_latest_ts(lhs, depth + 1)?,
                infer_latest_ts(rhs, depth + 1)?,
            ) {
                (Some(a), Some(b)) => Ok(Some(a.max(b))),
                (Some(a), None) | (None, Some(a)) => Ok(Some(a)),
                (None, None) => Ok(None),
            }
        }
    }
}

fn eval_instant(expr: &PromExpr, eval_ts: Option<u64>, depth: usize) -> Result<EvalValue, String> {
    if depth > MAX_PROMQL_DEPTH {
        return Err("PromQL expression exceeds max nesting depth".to_string());
    }
    match expr {
        PromExpr::Scalar(v) => Ok(EvalValue::Scalar(*v)),
        PromExpr::VectorSelector { filters, offset_ms } => {
            let points = if let Some(ts) = eval_ts {
                let target_ts = ts.saturating_sub(*offset_ms);
                super::query_matching_sample_at_or_before(filters, target_ts)
                    .into_iter()
                    .map(|(labels, last)| {
                        (
                            labels,
                            super::Sample {
                                ts_ms: ts,
                                value: last.value,
                            },
                        )
                    })
                    .collect()
            } else {
                let target_ts = if *offset_ms > 0 {
                    super::latest_ts_matching(filters)
                        .unwrap_or(0)
                        .saturating_sub(*offset_ms)
                } else {
                    u64::MAX
                };
                super::query_matching_sample_at_or_before(filters, target_ts)
            };
            Ok(EvalValue::Vector(points))
        }
        PromExpr::MatrixSelector {
            filters,
            range_ms,
            offset_ms,
        } => {
            let mut series = Vec::new();
            if let Some(ts) = eval_ts {
                let target_ts = ts.saturating_sub(*offset_ms);
                let from_ts = target_ts.saturating_sub(*range_ms);
                let results = query_matching_series(filters, from_ts, target_ts, None);
                for (_, labels, samples) in results {
                    if !samples.is_empty() {
                        series.push((labels, samples));
                    }
                }
            } else {
                let results = query_matching_series(filters, 0, u64::MAX, None);
                if *offset_ms > 0 {
                    let ref_ts = results
                        .iter()
                        .filter_map(|(_, _, smps)| smps.last().map(|s| s.ts_ms))
                        .max()
                        .unwrap_or(0);
                    let target_ts = ref_ts.saturating_sub(*offset_ms);
                    let from_ts = target_ts.saturating_sub(*range_ms);
                    for (_, labels, samples) in results {
                        let win: Vec<super::Sample> = samples
                            .into_iter()
                            .filter(|s| s.ts_ms >= from_ts && s.ts_ms <= target_ts)
                            .collect();
                        if !win.is_empty() {
                            series.push((labels, win));
                        }
                    }
                } else {
                    for (_, labels, samples) in results {
                        if let Some(last) = samples.last() {
                            let cutoff = last.ts_ms.saturating_sub(*range_ms);
                            let win: Vec<super::Sample> =
                                samples.into_iter().filter(|s| s.ts_ms >= cutoff).collect();
                            if !win.is_empty() {
                                series.push((labels, win));
                            }
                        }
                    }
                }
            }
            Ok(EvalValue::Matrix(series))
        }
        PromExpr::Subquery {
            expr,
            range_ms,
            step_ms,
            offset_ms,
        } => {
            let base_ts = match eval_ts {
                Some(ts) => ts,
                None => infer_latest_ts(expr, depth + 1)?.unwrap_or_else(super::unix_now_ms),
            };
            let end_ts = base_ts.saturating_sub(*offset_ms);
            let start_ts = end_ts.saturating_sub(*range_ms);
            let step = (*step_ms).max(1);
            let mut acc: BTreeMap<BTreeMap<String, String>, Vec<super::Sample>> = BTreeMap::new();
            let mut t = start_ts;
            let mut steps = 0usize;
            while t <= end_ts && steps < 10_000 {
                match eval_instant(expr, Some(t), depth + 1)? {
                    EvalValue::Vector(pts) => {
                        for (labels, smp) in pts {
                            acc.entry(labels).or_default().push(super::Sample {
                                ts_ms: t,
                                value: smp.value,
                            });
                        }
                    }
                    EvalValue::Scalar(v) => {
                        acc.entry(BTreeMap::new())
                            .or_default()
                            .push(super::Sample { ts_ms: t, value: v });
                    }
                    EvalValue::Matrix(_) => {
                        return Err("nested matrix inside subquery is not supported".to_string());
                    }
                }
                steps += 1;
                match t.checked_add(step) {
                    Some(next) => t = next,
                    None => break,
                }
            }
            Ok(EvalValue::Matrix(acc.into_iter().collect()))
        }
        PromExpr::RangeCall { kind, arg } => {
            let matrix_val = match arg.as_ref() {
                PromExpr::VectorSelector { filters, offset_ms } => eval_instant(
                    &PromExpr::MatrixSelector {
                        filters: filters.clone(),
                        range_ms: 60_000,
                        offset_ms: *offset_ms,
                    },
                    eval_ts,
                    depth + 1,
                )?,
                _ => eval_instant(arg, eval_ts, depth + 1)?,
            };
            let EvalValue::Matrix(rows) = matrix_val else {
                return Err("range function requires a range vector or subquery".to_string());
            };
            let mut points = Vec::new();
            for (labels, samples) in rows {
                if let Some(mut smp) = eval_range_fn(&samples, *kind) {
                    if let Some(ts) = eval_ts {
                        smp.ts_ms = ts;
                    }
                    points.push((labels, smp));
                }
            }
            Ok(EvalValue::Vector(points))
        }
        PromExpr::Aggregate {
            agg,
            modifier,
            expr,
        } => {
            let rows = match eval_instant(expr, eval_ts, depth + 1)? {
                EvalValue::Vector(v) => v,
                EvalValue::Scalar(v) => vec![(
                    BTreeMap::new(),
                    super::Sample {
                        ts_ms: eval_ts.unwrap_or_else(super::unix_now_ms),
                        value: v,
                    },
                )],
                EvalValue::Matrix(_) => {
                    return Err("aggregation requires an instant vector".to_string());
                }
            };
            Ok(EvalValue::Vector(group_and_aggregate(rows, *agg, modifier)))
        }
        PromExpr::TopBottomK {
            is_top,
            k,
            modifier,
            expr,
        } => {
            let EvalValue::Vector(rows) = eval_instant(expr, eval_ts, depth + 1)? else {
                return Err("topk/bottomk requires an instant vector".to_string());
            };
            if *k == 0 {
                return Ok(EvalValue::Vector(Vec::new()));
            }
            let mut groups: BTreeMap<
                BTreeMap<String, String>,
                Vec<(BTreeMap<String, String>, super::Sample)>,
            > = BTreeMap::new();
            for item in rows {
                let gkey = build_group_key(&item.0, modifier);
                groups.entry(gkey).or_default().push(item);
            }
            let mut out = Vec::new();
            for (_, mut grp) in groups {
                grp.sort_by(|a, b| {
                    let av = a.1.value;
                    let bv = b.1.value;
                    match (av.is_nan(), bv.is_nan()) {
                        (true, true) => std::cmp::Ordering::Equal,
                        (true, false) => std::cmp::Ordering::Greater,
                        (false, true) => std::cmp::Ordering::Less,
                        (false, false) => {
                            if *is_top {
                                bv.total_cmp(&av)
                            } else {
                                av.total_cmp(&bv)
                            }
                        }
                    }
                });
                grp.truncate(*k);
                out.extend(grp);
            }
            Ok(EvalValue::Vector(out))
        }
        PromExpr::HistogramQuantile { phi, expr } => {
            let phi_val = match eval_instant(phi, eval_ts, depth + 1)? {
                EvalValue::Scalar(v) => v,
                _ => return Err("histogram_quantile first argument must be a scalar".to_string()),
            };
            let EvalValue::Vector(rows) = eval_instant(expr, eval_ts, depth + 1)? else {
                return Err(
                    "histogram_quantile second argument must be an instant vector".to_string(),
                );
            };
            let mut groups: BTreeMap<BTreeMap<String, String>, (u64, Vec<(f64, f64)>)> =
                BTreeMap::new();
            for (labels, smp) in rows {
                let Some(le_str) = labels.get("le") else {
                    continue;
                };
                let Some(le_val) = parse_le_bound(le_str) else {
                    continue;
                };
                let mut gkey = labels;
                gkey.remove("le");
                gkey.remove("__name__");
                let entry = groups
                    .entry(gkey)
                    .or_insert_with(|| (smp.ts_ms, Vec::new()));
                entry.0 = entry.0.max(smp.ts_ms);
                entry.1.push((le_val, smp.value));
            }
            let mut out = Vec::with_capacity(groups.len());
            for (gkey, (ts_ms, mut buckets)) in groups {
                let q = compute_histogram_quantile(phi_val, &mut buckets);
                out.push((gkey, super::Sample { ts_ms, value: q }));
            }
            Ok(EvalValue::Vector(out))
        }
        PromExpr::Binary { op, lhs, rhs } => {
            let lv = eval_instant(lhs, eval_ts, depth + 1)?;
            let rv = eval_instant(rhs, eval_ts, depth + 1)?;
            match (lv, rv) {
                (EvalValue::Scalar(a), EvalValue::Scalar(b)) => {
                    Ok(EvalValue::Scalar(apply_binop(*op, a, b)))
                }
                (EvalValue::Vector(v), EvalValue::Scalar(s)) => {
                    let out = v
                        .into_iter()
                        .map(|(mut labels, smp)| {
                            labels.remove("__name__");
                            (
                                labels,
                                super::Sample {
                                    ts_ms: smp.ts_ms,
                                    value: apply_binop(*op, smp.value, s),
                                },
                            )
                        })
                        .collect();
                    Ok(EvalValue::Vector(out))
                }
                (EvalValue::Scalar(s), EvalValue::Vector(v)) => {
                    let out = v
                        .into_iter()
                        .map(|(mut labels, smp)| {
                            labels.remove("__name__");
                            (
                                labels,
                                super::Sample {
                                    ts_ms: smp.ts_ms,
                                    value: apply_binop(*op, s, smp.value),
                                },
                            )
                        })
                        .collect();
                    Ok(EvalValue::Vector(out))
                }
                (EvalValue::Vector(lv), EvalValue::Vector(rv)) => {
                    let mut rhs_map: BTreeMap<BTreeMap<String, String>, super::Sample> =
                        BTreeMap::new();
                    for (mut labels, smp) in rv {
                        labels.remove("__name__");
                        rhs_map.insert(labels, smp);
                    }
                    let mut out = Vec::new();
                    for (mut labels, lsmp) in lv {
                        labels.remove("__name__");
                        if let Some(rsmp) = rhs_map.get(&labels) {
                            out.push((
                                labels,
                                super::Sample {
                                    ts_ms: lsmp.ts_ms.max(rsmp.ts_ms),
                                    value: apply_binop(*op, lsmp.value, rsmp.value),
                                },
                            ));
                        }
                    }
                    Ok(EvalValue::Vector(out))
                }
                _ => Err("unsupported operand types for binary arithmetic operator".to_string()),
            }
        }
    }
}

fn format_prom_f64(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            "+Inf".to_string()
        } else {
            "-Inf".to_string()
        }
    } else {
        super::format_f64(v)
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn format_labels_json(labels: &BTreeMap<String, String>) -> String {
    let mut out = String::from("{");
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&json_escape(k));
        out.push(':');
        out.push_str(&json_escape(v));
    }
    out.push('}');
    out
}

fn format_matrix_json(rows: Vec<(BTreeMap<String, String>, Vec<super::Sample>)>) -> String {
    let mut json =
        String::from("{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\",\"result\":[");
    for (idx, (labels, samples)) in rows.into_iter().enumerate() {
        if idx > 0 {
            json.push(',');
        }
        json.push_str(&format!(
            "{{\"metric\":{},\"values\":[",
            format_labels_json(&labels)
        ));
        for (si, smp) in samples.iter().enumerate() {
            if si > 0 {
                json.push(',');
            }
            json.push_str(&format!(
                "[{:.3},\"{}\"]",
                (smp.ts_ms as f64) / 1000.0,
                format_prom_f64(smp.value)
            ));
        }
        json.push_str("]}");
    }
    json.push_str("]}}");
    json
}

/// Handles `GET /api/v1/query?...` and `GET /api/v1/query_range?...`, returning JSON body.
pub fn handle_prom_query_http(path_and_query: &str, is_range: bool) -> Result<String, String> {
    let query_str = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
    let params = parse_query_params(query_str);
    let expr = params
        .get("query")
        .ok_or_else(|| "missing 'query' parameter".to_string())?;
    let ast = parse_promql_expr(expr, 0)?;

    if !is_range {
        let eval_ts = params
            .get("time")
            .and_then(|s| s.parse::<f64>().ok())
            .map(|s| (s * 1000.0) as u64);
        match eval_instant(&ast, eval_ts, 0)? {
            EvalValue::Scalar(v) => {
                let ts_sec = (eval_ts.unwrap_or_else(super::unix_now_ms) as f64) / 1000.0;
                return Ok(format!(
                    "{{\"status\":\"success\",\"data\":{{\"resultType\":\"scalar\",\"result\":[{:.3},\"{}\"]}}}}",
                    ts_sec,
                    format_prom_f64(v)
                ));
            }
            EvalValue::Vector(points) => {
                let mut json = String::from(
                    "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[",
                );
                for (i, (labels, smp)) in points.into_iter().enumerate() {
                    if i > 0 {
                        json.push(',');
                    }
                    json.push_str(&format!(
                        "{{\"metric\":{},\"value\":[{:.3},\"{}\"]}}",
                        format_labels_json(&labels),
                        (smp.ts_ms as f64) / 1000.0,
                        format_prom_f64(smp.value)
                    ));
                }
                json.push_str("]}}");
                return Ok(json);
            }
            EvalValue::Matrix(rows) => {
                return Ok(format_matrix_json(rows));
            }
        }
    }

    let start_ms = params
        .get("start")
        .and_then(|s| s.parse::<f64>().ok())
        .map(|s| (s * 1000.0) as u64)
        .unwrap_or(0);
    let end_ms = params
        .get("end")
        .and_then(|s| s.parse::<f64>().ok())
        .map(|s| (s * 1000.0) as u64)
        .unwrap_or(u64::MAX);
    let step_ms = params
        .get("step")
        .and_then(|s| parse_duration_ms(s))
        .unwrap_or(0);

    if step_ms > 0 && end_ms >= start_ms && end_ms < u64::MAX {
        let mut acc: BTreeMap<BTreeMap<String, String>, Vec<super::Sample>> = BTreeMap::new();
        let mut t = start_ms;
        let mut steps = 0usize;
        while t <= end_ms && steps < 10_000 {
            match eval_instant(&ast, Some(t), 0)? {
                EvalValue::Vector(pts) => {
                    for (labels, smp) in pts {
                        acc.entry(labels).or_default().push(super::Sample {
                            ts_ms: t,
                            value: smp.value,
                        });
                    }
                }
                EvalValue::Scalar(v) => {
                    acc.entry(BTreeMap::new())
                        .or_default()
                        .push(super::Sample { ts_ms: t, value: v });
                }
                EvalValue::Matrix(rows) => {
                    for (labels, smps) in rows {
                        if let Some(last) = smps.last() {
                            acc.entry(labels).or_default().push(super::Sample {
                                ts_ms: t,
                                value: last.value,
                            });
                        }
                    }
                }
            }
            steps += 1;
            match t.checked_add(step_ms) {
                Some(next) => t = next,
                None => break,
            }
        }
        return Ok(format_matrix_json(acc.into_iter().collect()));
    }

    // Fallback for raw range query without step/end on a plain selector.
    if let PromExpr::VectorSelector { filters, offset_ms } = &ast {
        let results = query_matching_series(
            filters,
            start_ms.saturating_sub(*offset_ms),
            end_ms.saturating_sub(*offset_ms),
            None,
        );
        let rows = results
            .into_iter()
            .map(|(_, labels, samples)| (labels, samples))
            .collect();
        return Ok(format_matrix_json(rows));
    }

    Err("query_range requires 'start', 'end', and 'step' parameters".to_string())
}

/// Dispatches TSDB HTTP requests (`POST /api/v1/write`, `POST /api/v2/write`,
/// `POST /write`, `GET /api/v1/query`, `GET /api/v1/query_range`,
/// `GET /api/v1/labels`, `GET /api/v1/label/<name>/values`, `GET /api/v1/series`).
pub fn try_handle_ts_http(
    method: &str,
    path_and_query: &str,
    headers: &str,
    body: &[u8],
    base_port: u16,
) -> Option<Vec<u8>> {
    let path = path_and_query.split('?').next().unwrap_or(path_and_query);
    if method == "GET"
        && let Some(rest) = path.strip_prefix("/api/v1/label/")
        && let Some(name) = rest.strip_suffix("/values")
    {
        let vals = super::list_label_values(&url_decode(name));
        let arr = vals
            .iter()
            .map(|v| json_escape(v))
            .collect::<Vec<_>>()
            .join(",");
        let json = format!("{{\"status\":\"success\",\"data\":[{}]}}", arr);
        return Some(http_resp(200, "OK", "application/json", &json));
    }
    match (method, path) {
        ("POST", "/api/v1/write") => {
            let is_snappy = !headers
                .to_ascii_lowercase()
                .contains("content-encoding: identity");
            match ingest_prometheus_remote_write(body, is_snappy, base_port) {
                Ok(_) => Some(http_resp(204, "No Content", "text/plain", "")),
                Err(e) if is_cardinality_limit_err(&e) => {
                    Some(http_resp(429, "Too Many Requests", "text/plain", &e))
                }
                Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
            }
        }
        ("POST", "/api/v2/write") | ("POST", "/write") => {
            let query_str = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
            let params = parse_query_params(query_str);
            let prec = params.get("precision").map(String::as_str).unwrap_or("ns");
            let text = String::from_utf8_lossy(body);
            match ingest_influx_line_protocol(&text, prec, base_port) {
                Ok(_) => Some(http_resp(204, "No Content", "text/plain", "")),
                Err(e) if is_cardinality_limit_err(&e) => {
                    Some(http_resp(429, "Too Many Requests", "text/plain", &e))
                }
                Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
            }
        }
        ("GET", "/api/v1/query") => match handle_prom_query_http(path_and_query, false) {
            Ok(json) => Some(http_resp(200, "OK", "application/json", &json)),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("GET", "/api/v1/query_range") => match handle_prom_query_http(path_and_query, true) {
            Ok(json) => Some(http_resp(200, "OK", "application/json", &json)),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("GET", "/api/v1/labels") => {
            let names = super::list_label_names();
            let arr = names
                .iter()
                .map(|n| json_escape(n))
                .collect::<Vec<_>>()
                .join(",");
            let json = format!("{{\"status\":\"success\",\"data\":[{}]}}", arr);
            Some(http_resp(200, "OK", "application/json", &json))
        }
        ("GET", "/api/v1/series") => {
            let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
            let params = parse_query_params(qs);
            let filters = params
                .get("match[]")
                .and_then(|m| parse_selector_filters(m).ok())
                .unwrap_or_default();
            let rows = super::query_matching_labels(&filters);
            let arr = rows
                .iter()
                .map(format_labels_json)
                .collect::<Vec<_>>()
                .join(",");
            let json = format!("{{\"status\":\"success\",\"data\":[{}]}}", arr);
            Some(http_resp(200, "OK", "application/json", &json))
        }
        _ => None,
    }
}

fn is_cardinality_limit_err(err: &str) -> bool {
    err.contains("max series limit reached") || err.contains("max labels per series exceeded")
}

pub(crate) fn http_resp(status: u16, reason: &str, content_type: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        status,
        reason,
        content_type,
        body.len(),
        body
    )
    .into_bytes()
}
