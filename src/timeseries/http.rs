//! Open-source TSDB HTTP protocol adapters for Rudis Time-Series (zero external crates).
//!
//! Supported endpoints (served on `--metrics-port`):
//! - `POST /api/v1/write`       — **Prometheus Remote Write** (Snappy + Protobuf `WriteRequest`)
//! - `POST /api/v2/write`       — **InfluxDB Line Protocol** (`measurement,tag=v field=1.0 [ts]`)
//! - `POST /write`              — **InfluxDB v1 Line Protocol** alias
//! - `GET  /api/v1/query`       — **Prometheus / Grafana Instant Query** JSON API
//! - `GET  /api/v1/query_range` — **Prometheus / Grafana Range Query** JSON API

use std::collections::BTreeMap;

use super::{Aggregation, LabelFilter, ingest_labeled_sample, query_matching_series};

// ---------------------------------------------------------------------------
// 1. Pure-Rust Snappy raw block decompressor (for Prometheus Remote Write)
// ---------------------------------------------------------------------------

const MAX_SNAPPY_UNCOMPRESSED: usize = 32 * 1024 * 1024;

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
                    if pos + extra > input.len() {
                        return Err("truncated snappy literal length".to_string());
                    }
                    let mut n = 0usize;
                    for i in 0..extra {
                        n |= (input[pos + i] as usize) << (8 * i);
                    }
                    pos += extra;
                    n + 1
                };
                if pos + lit_len > input.len() {
                    return Err("truncated snappy literal".to_string());
                }
                out.extend_from_slice(&input[pos..pos + lit_len]);
                pos += lit_len;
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
        let len = self.read_varint()? as usize;
        if self.pos + len > self.buf.len() {
            return Err("truncated protobuf bytes".to_string());
        }
        let s = &self.buf[self.pos..self.pos + len];
        self.pos += len;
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
        ingest_labeled_sample(base_port, &key, ts_ms, val, 0, &labels);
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
            ingest_labeled_sample(base_port, &key, ts_ms, val, 0, &labels);
            ingested += 1;
        }
    }
    Ok(ingested)
}

// ---------------------------------------------------------------------------
// 4. Prometheus / Grafana HTTP Query API (`GET /api/v1/query`, `query_range`)
// ---------------------------------------------------------------------------

fn url_decode(s: &str) -> String {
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

fn parse_query_params(query_str: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in query_str.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(url_decode(k), url_decode(v));
        }
    }
    map
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeFn {
    Rate,
    Irate,
    Increase,
}

struct ParsedPromQl {
    group_agg: Option<Aggregation>,
    group_by: Vec<String>,
    range_fn: Option<(RangeFn, u64)>,
    filters: Vec<LabelFilter>,
}

fn parse_duration_ms(s: &str) -> Option<u64> {
    let t = s.trim();
    if let Some(v) = t.strip_suffix("ms") {
        v.parse::<u64>().ok()
    } else if let Some(v) = t.strip_suffix('s') {
        v.parse::<u64>().ok().map(|n| n * 1_000)
    } else if let Some(v) = t.strip_suffix('m') {
        v.parse::<u64>().ok().map(|n| n * 60_000)
    } else if let Some(v) = t.strip_suffix('h') {
        v.parse::<u64>().ok().map(|n| n * 3_600_000)
    } else {
        t.parse::<u64>().ok().map(|n| n * 1_000)
    }
}

fn parse_promql_expr(expr: &str) -> Result<ParsedPromQl, String> {
    let mut cur = expr.trim();
    let mut group_agg = None;
    let mut group_by = Vec::new();
    let mut range_fn = None;

    // 1. Optional outer cross-series aggregation: `sum by (service, env)(...)` or `avg(...)`
    if let Some(lparen) = cur.find('(')
        && cur.ends_with(')')
    {
        let prefix = cur[..lparen].trim();
        let lower = prefix.to_ascii_lowercase();
        let agg_token = lower.split_whitespace().next().unwrap_or("");
        if let Some(agg_kind) = Aggregation::parse(agg_token) {
            group_agg = Some(agg_kind);
            if let Some(by_pos) = lower.find("by") {
                let after_by = &cur[by_pos + 2..];
                if let Some(bl) = after_by.find('(')
                    && let Some(br) = after_by.find(')')
                {
                    for lbl in after_by[bl + 1..br].split(',') {
                        let l = lbl.trim();
                        if !l.is_empty() {
                            group_by.push(l.to_string());
                        }
                    }
                    let rest_after_by = after_by[br + 1..].trim();
                    if rest_after_by.starts_with('(') && rest_after_by.ends_with(')') {
                        cur = rest_after_by[1..rest_after_by.len() - 1].trim();
                    }
                }
            } else {
                cur = cur[lparen + 1..cur.len() - 1].trim();
            }
        }
    }

    // 2. Optional range function: `rate(metric{...}[5m])`, `irate(...)`, `increase(...)`
    if let Some(lparen) = cur.find('(')
        && cur.ends_with(')')
    {
        let fn_name = cur[..lparen].trim().to_ascii_lowercase();
        let rfn = match fn_name.as_str() {
            "rate" => Some(RangeFn::Rate),
            "irate" => Some(RangeFn::Irate),
            "increase" => Some(RangeFn::Increase),
            _ => None,
        };
        if let Some(kind) = rfn {
            let inner = cur[lparen + 1..cur.len() - 1].trim();
            if let Some(lb) = inner.rfind('[')
                && inner.ends_with(']')
            {
                let dur_ms = parse_duration_ms(&inner[lb + 1..inner.len() - 1])
                    .ok_or_else(|| "invalid range duration".to_string())?;
                range_fn = Some((kind, dur_ms));
                cur = inner[..lb].trim();
            } else {
                range_fn = Some((kind, 60_000));
                cur = inner;
            }
        }
    }

    // 3. Label selector: `metric{k="v", k2=~"pat.*", k3!="x", k4!~"y"}`
    let mut filters = Vec::new();
    let (metric_name, brace_body) = if let Some(lb) = cur.find('{') {
        let rb = cur
            .rfind('}')
            .ok_or_else(|| "unclosed '{' in selector".to_string())?;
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
        for part in body.split(',') {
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
    Ok(ParsedPromQl {
        group_agg,
        group_by,
        range_fn,
        filters,
    })
}

fn eval_range_fn(samples: &[super::Sample], kind: RangeFn) -> Option<super::Sample> {
    if samples.len() < 2 {
        return None;
    }
    let (first, last) = match kind {
        RangeFn::Irate => (samples[samples.len() - 2], *samples.last()?),
        RangeFn::Rate | RangeFn::Increase => (samples[0], *samples.last()?),
    };
    let dt_sec = ((last.ts_ms.saturating_sub(first.ts_ms)) as f64) / 1000.0;
    if dt_sec <= 0.0 {
        return None;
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
    };
    Some(super::Sample {
        ts_ms: last.ts_ms,
        value: val,
    })
}

fn group_and_aggregate(
    rows: Vec<(BTreeMap<String, String>, super::Sample)>,
    agg: Aggregation,
    group_by: &[String],
) -> Vec<(BTreeMap<String, String>, super::Sample)> {
    let mut groups: BTreeMap<BTreeMap<String, String>, (u64, Vec<f64>)> = BTreeMap::new();
    for (labels, smp) in rows {
        let mut gkey = BTreeMap::new();
        for k in group_by {
            if let Some(v) = labels.get(k) {
                gkey.insert(k.clone(), v.clone());
            }
        }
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

/// Handles `GET /api/v1/query?...` and `GET /api/v1/query_range?...`, returning JSON body.
pub fn handle_prom_query_http(path_and_query: &str, is_range: bool) -> Result<String, String> {
    let query_str = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
    let params = parse_query_params(query_str);
    let expr = params
        .get("query")
        .ok_or_else(|| "missing 'query' parameter".to_string())?;
    let parsed = parse_promql_expr(expr)?;

    if !is_range {
        let results = query_matching_series(&parsed.filters, 0, u64::MAX, None);
        let mut points: Vec<(BTreeMap<String, String>, super::Sample)> = Vec::new();
        for (_, labels, samples) in results {
            let smp_opt = if let Some((rfn, win_ms)) = parsed.range_fn {
                if let Some(last) = samples.last() {
                    let cutoff = last.ts_ms.saturating_sub(win_ms);
                    let win: Vec<super::Sample> =
                        samples.into_iter().filter(|s| s.ts_ms >= cutoff).collect();
                    eval_range_fn(&win, rfn)
                } else {
                    None
                }
            } else {
                samples.last().copied()
            };
            if let Some(smp) = smp_opt {
                points.push((labels, smp));
            }
        }
        if let Some(agg) = parsed.group_agg {
            points = group_and_aggregate(points, agg, &parsed.group_by);
        }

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
                super::format_f64(smp.value)
            ));
        }
        json.push_str("]}}");
        return Ok(json);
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
        .and_then(|s| s.trim_end_matches('s').parse::<f64>().ok())
        .map(|s| (s * 1000.0) as u64)
        .unwrap_or(0);
    let agg_opt = if step_ms > 0 && parsed.range_fn.is_none() {
        Some((parsed.group_agg.unwrap_or(Aggregation::Avg), step_ms))
    } else {
        None
    };

    let results = query_matching_series(&parsed.filters, start_ms, end_ms, agg_opt);
    let mut json =
        String::from("{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\",\"result\":[");
    for (idx, (_, labels, samples)) in results.into_iter().enumerate() {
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
                super::format_f64(smp.value)
            ));
        }
        json.push_str("]}");
    }
    json.push_str("]}}");
    Ok(json)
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
                .and_then(|m| parse_promql_expr(m).ok())
                .map(|p| p.filters)
                .unwrap_or_default();
            let rows = query_matching_series(&filters, 0, u64::MAX, None);
            let arr = rows
                .iter()
                .map(|(_, l, _)| format_labels_json(l))
                .collect::<Vec<_>>()
                .join(",");
            let json = format!("{{\"status\":\"success\",\"data\":[{}]}}", arr);
            Some(http_resp(200, "OK", "application/json", &json))
        }
        _ => None,
    }
}

fn http_resp(status: u16, reason: &str, content_type: &str, body: &str) -> Vec<u8> {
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
