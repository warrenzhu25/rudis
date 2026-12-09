//! Open-source HTTP adapters for Rudis Unified Observability (zero external crates).
//!
//! Endpoints:
//! - `POST /v1/metrics`           — OpenTelemetry OTLP/HTTP JSON Metrics
//! - `POST /v1/logs`              — OpenTelemetry OTLP/HTTP JSON Logs
//! - `POST /v1/traces`            — OpenTelemetry OTLP/HTTP JSON Traces
//! - `POST /loki/api/v1/push`     — Grafana Loki JSON Log Push
//! - `GET  /loki/api/v1/query_range` — Grafana Loki LogQL Query (`{service="..."} |= "kw"`)
//! - `GET  /api/traces/{trace_id}`— Grafana Tempo Trace Lookup
//! - `GET  /api/search`           — Grafana Tempo Trace Search (`?service=...&minDuration=...`)
//! - `GET  /api/v1/correlate`     — Rudis Native 3-in-1 Correlation (`?trace_id=...` or `?service=...`)

use std::collections::BTreeMap;

use serde_json::Value;

use super::{
    LogRecord, SpanRecord, TraceQlFilter, correlate_by_trace_id_for_port, get_trace_spans_for_port,
    ingest_log_for_port, ingest_span_for_port, query_logs, search_traces_traceql,
};

// ---------------------------------------------------------------------------
// Minimal zero-dependency Protobuf wire reader for OTLP/HTTP (`application/x-protobuf`)
// ---------------------------------------------------------------------------

struct OtlpPb<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> OtlpPb<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn rem(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
    fn varint(&mut self) -> Result<u64, String> {
        let (mut v, mut shift) = (0u64, 0u32);
        loop {
            if self.pos >= self.buf.len() {
                return Err("truncated otlp varint".to_string());
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            v |= ((b & 0x7f) as u64)
                .checked_shl(shift)
                .ok_or_else(|| "otlp varint overflow".to_string())?;
            if (b & 0x80) == 0 {
                return Ok(v);
            }
            shift += 7;
            if shift >= 64 {
                return Err("otlp varint too long".to_string());
            }
        }
    }
    fn fixed64(&mut self) -> Result<u64, String> {
        if self.pos + 8 > self.buf.len() {
            return Err("truncated otlp fixed64".to_string());
        }
        let v = u64::from_le_bytes(self.buf[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(v)
    }
    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.varint()? as usize;
        if self.pos + len > self.buf.len() {
            return Err("truncated otlp bytes".to_string());
        }
        let s = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(s)
    }
    fn skip(&mut self, wire: u64) -> Result<(), String> {
        match wire {
            0 => {
                let _ = self.varint()?;
            }
            1 => {
                let _ = self.fixed64()?;
            }
            2 => {
                let _ = self.bytes()?;
            }
            5 => {
                if self.pos + 4 > self.buf.len() {
                    return Err("truncated otlp fixed32".to_string());
                }
                self.pos += 4;
            }
            _ => return Err(format!("unsupported otlp wire type {}", wire)),
        }
        Ok(())
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

fn pb_parse_any_value(buf: &[u8]) -> Result<Option<String>, String> {
    let mut r = OtlpPb::new(buf);
    while r.rem() > 0 {
        let tag = r.varint()?;
        match (tag >> 3, tag & 7) {
            (1, 2) => return Ok(Some(String::from_utf8_lossy(r.bytes()?).to_string())),
            (2, 0) => return Ok(Some((r.varint()? != 0).to_string())),
            (3, 0) => return Ok(Some((r.varint()? as i64).to_string())),
            (4, 1) => return Ok(Some(f64::from_bits(r.fixed64()?).to_string())),
            (_, w) => r.skip(w)?,
        }
    }
    Ok(None)
}

fn pb_parse_kv(buf: &[u8]) -> Result<Option<(String, String)>, String> {
    let mut r = OtlpPb::new(buf);
    let mut k = String::new();
    let mut v = None;
    while r.rem() > 0 {
        let tag = r.varint()?;
        match (tag >> 3, tag & 7) {
            (1, 2) => k = String::from_utf8_lossy(r.bytes()?).to_string(),
            (2, 2) => v = pb_parse_any_value(r.bytes()?)?,
            (_, w) => r.skip(w)?,
        }
    }
    if k.is_empty() {
        return Ok(None);
    }
    Ok(v.map(|val| (k, val)))
}

fn pb_parse_resource(buf: &[u8]) -> Result<BTreeMap<String, String>, String> {
    let mut r = OtlpPb::new(buf);
    let mut attrs = BTreeMap::new();
    while r.rem() > 0 {
        let tag = r.varint()?;
        if (tag >> 3, tag & 7) == (1, 2) {
            if let Some((k, v)) = pb_parse_kv(r.bytes()?)? {
                attrs.insert(k, v);
            }
        } else {
            r.skip(tag & 7)?;
        }
    }
    Ok(attrs)
}

/// Pure-Rust OTLP/HTTP Protobuf `ExportMetricsServiceRequest` decoder.
pub fn ingest_otlp_metrics_pb(body: &[u8], base_port: u16) -> Result<usize, String> {
    let mut r = OtlpPb::new(body);
    let mut ingested = 0usize;
    while r.rem() > 0 {
        let tag = r.varint()?;
        if (tag >> 3, tag & 7) == (1, 2) {
            let mut rm = OtlpPb::new(r.bytes()?);
            let mut res_attrs = BTreeMap::new();
            let mut scope_bufs: Vec<&[u8]> = Vec::new();
            while rm.rem() > 0 {
                let t = rm.varint()?;
                match (t >> 3, t & 7) {
                    (1, 2) => res_attrs = pb_parse_resource(rm.bytes()?)?,
                    (2, 2) => scope_bufs.push(rm.bytes()?),
                    (_, w) => rm.skip(w)?,
                }
            }
            let service = res_attrs
                .get("service.name")
                .cloned()
                .unwrap_or_else(|| "unknown".to_string());
            for sb in scope_bufs {
                let mut sm = OtlpPb::new(sb);
                while sm.rem() > 0 {
                    let t = sm.varint()?;
                    if (t >> 3, t & 7) == (2, 2) {
                        let mut m = OtlpPb::new(sm.bytes()?);
                        let mut name = String::from("otlp_metric");
                        let mut dp_parent_bufs: Vec<&[u8]> = Vec::new();
                        while m.rem() > 0 {
                            let mt = m.varint()?;
                            match (mt >> 3, mt & 7) {
                                (1, 2) => name = String::from_utf8_lossy(m.bytes()?).to_string(),
                                (5, 2) | (7, 2) => dp_parent_bufs.push(m.bytes()?),
                                (_, w) => m.skip(w)?,
                            }
                        }
                        for pb in dp_parent_bufs {
                            let mut g = OtlpPb::new(pb);
                            while g.rem() > 0 {
                                let gt = g.varint()?;
                                if (gt >> 3, gt & 7) == (1, 2) {
                                    let mut dp = OtlpPb::new(g.bytes()?);
                                    let mut ts_ns = 0u64;
                                    let mut val: Option<f64> = None;
                                    let mut labels = BTreeMap::new();
                                    while dp.rem() > 0 {
                                        let dt = dp.varint()?;
                                        match (dt >> 3, dt & 7) {
                                            (3, 1) => ts_ns = dp.fixed64()?,
                                            (4, 1) => val = Some(f64::from_bits(dp.fixed64()?)),
                                            (6, 1) => val = Some((dp.fixed64()? as i64) as f64),
                                            (7, 2) => {
                                                if let Some((k, v)) = pb_parse_kv(dp.bytes()?)? {
                                                    labels.insert(k, v);
                                                }
                                            }
                                            (_, w) => dp.skip(w)?,
                                        }
                                    }
                                    if let Some(v) = val.filter(|x| x.is_finite()) {
                                        let ts_ms = if ts_ns > 0 {
                                            ts_ns / 1_000_000
                                        } else {
                                            crate::timeseries::unix_now_ms()
                                        };
                                        labels.insert("__name__".to_string(), name.clone());
                                        labels
                                            .entry("service".to_string())
                                            .or_insert_with(|| service.clone());
                                        let key = format!(
                                            "{}|{}",
                                            name,
                                            labels
                                                .iter()
                                                .map(|(k, v)| format!("{}={}", k, v))
                                                .collect::<Vec<_>>()
                                                .join(",")
                                        );
                                        crate::timeseries::ingest_labeled_sample(
                                            base_port, &key, ts_ms, v, 0, &labels,
                                        );
                                        ingested += 1;
                                    }
                                } else {
                                    g.skip(gt & 7)?;
                                }
                            }
                        }
                    } else {
                        sm.skip(t & 7)?;
                    }
                }
            }
        } else {
            r.skip(tag & 7)?;
        }
    }
    Ok(ingested)
}

/// Pure-Rust OTLP/HTTP Protobuf `ExportTraceServiceRequest` decoder.
pub fn ingest_otlp_traces_pb(body: &[u8], base_port: u16) -> Result<usize, String> {
    let mut r = OtlpPb::new(body);
    let mut ingested = 0usize;
    while r.rem() > 0 {
        let tag = r.varint()?;
        if (tag >> 3, tag & 7) == (1, 2) {
            let mut rs = OtlpPb::new(r.bytes()?);
            let mut res_attrs = BTreeMap::new();
            let mut scope_bufs: Vec<&[u8]> = Vec::new();
            while rs.rem() > 0 {
                let t = rs.varint()?;
                match (t >> 3, t & 7) {
                    (1, 2) => res_attrs = pb_parse_resource(rs.bytes()?)?,
                    (2, 2) => scope_bufs.push(rs.bytes()?),
                    (_, w) => rs.skip(w)?,
                }
            }
            let service = res_attrs
                .get("service.name")
                .cloned()
                .unwrap_or_else(|| "unknown".to_string());
            for sb in scope_bufs {
                let mut ss = OtlpPb::new(sb);
                while ss.rem() > 0 {
                    let t = ss.varint()?;
                    if (t >> 3, t & 7) == (2, 2) {
                        let mut sp = OtlpPb::new(ss.bytes()?);
                        let (mut trace_id, mut span_id, mut parent_span_id, mut operation) = (
                            String::new(),
                            String::new(),
                            String::new(),
                            String::from("op"),
                        );
                        let (mut start_ns, mut end_ns) = (0u64, 0u64);
                        let mut status = String::from("OK");
                        let mut attrs = res_attrs.clone();
                        while sp.rem() > 0 {
                            let st = sp.varint()?;
                            match (st >> 3, st & 7) {
                                (1, 2) => trace_id = hex_encode(sp.bytes()?),
                                (2, 2) => span_id = hex_encode(sp.bytes()?),
                                (4, 2) => parent_span_id = hex_encode(sp.bytes()?),
                                (5, 2) => {
                                    operation = String::from_utf8_lossy(sp.bytes()?).to_string()
                                }
                                (7, 1) => start_ns = sp.fixed64()?,
                                (8, 1) => end_ns = sp.fixed64()?,
                                (9, 2) => {
                                    if let Some((k, v)) = pb_parse_kv(sp.bytes()?)? {
                                        attrs.insert(k, v);
                                    }
                                }
                                (15, 2) => {
                                    let mut sr = OtlpPb::new(sp.bytes()?);
                                    while sr.rem() > 0 {
                                        let sst = sr.varint()?;
                                        if (sst >> 3, sst & 7) == (3, 0) && sr.varint()? == 2 {
                                            status = "ERROR".to_string();
                                        } else {
                                            sr.skip(sst & 7)?;
                                        }
                                    }
                                }
                                (_, w) => sp.skip(w)?,
                            }
                        }
                        if !trace_id.is_empty() {
                            ingest_span_for_port(
                                base_port,
                                SpanRecord {
                                    trace_id,
                                    span_id,
                                    parent_span_id,
                                    service: service.clone(),
                                    operation,
                                    start_ns,
                                    end_ns,
                                    status,
                                    attrs,
                                },
                            );
                            ingested += 1;
                        }
                    } else {
                        ss.skip(t & 7)?;
                    }
                }
            }
        } else {
            r.skip(tag & 7)?;
        }
    }
    Ok(ingested)
}

/// Pure-Rust OTLP/HTTP Protobuf `ExportLogsServiceRequest` decoder.
pub fn ingest_otlp_logs_pb(body: &[u8], base_port: u16) -> Result<usize, String> {
    let mut r = OtlpPb::new(body);
    let mut ingested = 0usize;
    while r.rem() > 0 {
        let tag = r.varint()?;
        if (tag >> 3, tag & 7) == (1, 2) {
            let mut rl = OtlpPb::new(r.bytes()?);
            let mut res_attrs = BTreeMap::new();
            let mut scope_bufs: Vec<&[u8]> = Vec::new();
            while rl.rem() > 0 {
                let t = rl.varint()?;
                match (t >> 3, t & 7) {
                    (1, 2) => res_attrs = pb_parse_resource(rl.bytes()?)?,
                    (2, 2) => scope_bufs.push(rl.bytes()?),
                    (_, w) => rl.skip(w)?,
                }
            }
            let service = res_attrs
                .get("service.name")
                .cloned()
                .unwrap_or_else(|| "unknown".to_string());
            for sb in scope_bufs {
                let mut sl = OtlpPb::new(sb);
                while sl.rem() > 0 {
                    let t = sl.varint()?;
                    if (t >> 3, t & 7) == (2, 2) {
                        let mut lr = OtlpPb::new(sl.bytes()?);
                        let mut ts_ns = 0u64;
                        let mut severity = String::from("INFO");
                        let (mut trace_id, mut span_id, mut body_str) =
                            (String::new(), String::new(), String::new());
                        let mut attrs = res_attrs.clone();
                        while lr.rem() > 0 {
                            let lt = lr.varint()?;
                            match (lt >> 3, lt & 7) {
                                (1, 1) => ts_ns = lr.fixed64()?,
                                (3, 2) => {
                                    severity = String::from_utf8_lossy(lr.bytes()?).to_string()
                                }
                                (5, 2) => {
                                    if let Some(s) = pb_parse_any_value(lr.bytes()?)? {
                                        body_str = s;
                                    }
                                }
                                (6, 2) => {
                                    if let Some((k, v)) = pb_parse_kv(lr.bytes()?)? {
                                        attrs.insert(k, v);
                                    }
                                }
                                (9, 2) => trace_id = hex_encode(lr.bytes()?),
                                (10, 2) => span_id = hex_encode(lr.bytes()?),
                                (_, w) => lr.skip(w)?,
                            }
                        }
                        if ts_ns == 0 {
                            ts_ns = crate::timeseries::unix_now_ms().saturating_mul(1_000_000);
                        }
                        ingest_log_for_port(
                            base_port,
                            LogRecord {
                                ts_ns,
                                service: service.clone(),
                                severity,
                                trace_id,
                                span_id,
                                body: body_str,
                                attrs,
                            },
                        );
                        ingested += 1;
                    } else {
                        sl.skip(t & 7)?;
                    }
                }
            }
        } else {
            r.skip(tag & 7)?;
        }
    }
    Ok(ingested)
}

fn json_escape(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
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

fn parse_otlp_attrs(arr: Option<&Value>) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let Some(items) = arr.and_then(|v| v.as_array()) else {
        return map;
    };
    for item in items {
        let Some(k) = item.get("key").and_then(|v| v.as_str()) else {
            continue;
        };
        if let Some(val_obj) = item.get("value") {
            let val_str = val_obj
                .get("stringValue")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .or_else(|| {
                    val_obj.get("intValue").and_then(|v| {
                        v.as_str()
                            .map(|s| s.to_string())
                            .or_else(|| v.as_i64().map(|n| n.to_string()))
                    })
                })
                .or_else(|| {
                    val_obj
                        .get("doubleValue")
                        .and_then(|v| v.as_f64())
                        .map(|n| n.to_string())
                })
                .or_else(|| {
                    val_obj
                        .get("boolValue")
                        .and_then(|v| v.as_bool())
                        .map(|b| b.to_string())
                });
            if let Some(vs) = val_str {
                map.insert(k.to_string(), vs);
            }
        }
    }
    map
}

fn parse_u64_field(v: Option<&Value>) -> u64 {
    v.and_then(|x| {
        x.as_u64()
            .or_else(|| x.as_str().and_then(|s| s.parse::<u64>().ok()))
    })
    .unwrap_or(0)
}

fn parse_f64_field(v: Option<&Value>) -> Option<f64> {
    v.and_then(|x| {
        x.as_f64()
            .or_else(|| x.as_i64().map(|n| n as f64))
            .or_else(|| x.as_str().and_then(|s| s.parse::<f64>().ok()))
    })
}

/// `POST /v1/metrics` — OpenTelemetry OTLP/HTTP JSON Metrics (`resourceMetrics`).
pub fn ingest_otlp_metrics_json(body: &[u8], base_port: u16) -> Result<usize, String> {
    let root: Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid OTLP metrics JSON: {}", e))?;
    let mut ingested = 0usize;
    let Some(res_metrics) = root.get("resourceMetrics").and_then(|v| v.as_array()) else {
        return Ok(0);
    };
    for rm in res_metrics {
        let res_attrs = parse_otlp_attrs(rm.get("resource").and_then(|r| r.get("attributes")));
        let service = res_attrs
            .get("service.name")
            .cloned()
            .unwrap_or_else(|| "unknown".to_string());
        let Some(scope_metrics) = rm.get("scopeMetrics").and_then(|v| v.as_array()) else {
            continue;
        };
        for sm in scope_metrics {
            let Some(metrics) = sm.get("metrics").and_then(|v| v.as_array()) else {
                continue;
            };
            for m in metrics {
                let name = m
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("otlp_metric");
                let dps = m
                    .get("gauge")
                    .or_else(|| m.get("sum"))
                    .and_then(|g| g.get("dataPoints"))
                    .and_then(|v| v.as_array());
                let Some(points) = dps else {
                    continue;
                };
                for dp in points {
                    let ts_ns = parse_u64_field(dp.get("timeUnixNano"));
                    let ts_ms = if ts_ns > 0 {
                        ts_ns / 1_000_000
                    } else {
                        crate::timeseries::unix_now_ms()
                    };
                    let val = parse_f64_field(dp.get("asDouble"))
                        .or_else(|| parse_f64_field(dp.get("asInt")));
                    let Some(val) = val.filter(|v| v.is_finite()) else {
                        continue;
                    };
                    let mut labels = parse_otlp_attrs(dp.get("attributes"));
                    labels.insert("__name__".to_string(), name.to_string());
                    labels
                        .entry("service".to_string())
                        .or_insert_with(|| service.clone());
                    let key = format!(
                        "{}|{}",
                        name,
                        labels
                            .iter()
                            .map(|(k, v)| format!("{}={}", k, v))
                            .collect::<Vec<_>>()
                            .join(",")
                    );
                    crate::timeseries::ingest_labeled_sample(
                        base_port, &key, ts_ms, val, 0, &labels,
                    );
                    ingested += 1;
                }
            }
        }
    }
    Ok(ingested)
}

/// `POST /v1/traces` — OpenTelemetry OTLP/HTTP JSON Traces (`resourceSpans`).
pub fn ingest_otlp_traces_json(body: &[u8], base_port: u16) -> Result<usize, String> {
    let root: Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid OTLP traces JSON: {}", e))?;
    let mut ingested = 0usize;
    let Some(res_spans) = root.get("resourceSpans").and_then(|v| v.as_array()) else {
        return Ok(0);
    };
    for rs in res_spans {
        let res_attrs = parse_otlp_attrs(rs.get("resource").and_then(|r| r.get("attributes")));
        let service = res_attrs
            .get("service.name")
            .cloned()
            .unwrap_or_else(|| "unknown".to_string());
        let Some(scope_spans) = rs.get("scopeSpans").and_then(|v| v.as_array()) else {
            continue;
        };
        for ss in scope_spans {
            let Some(spans) = ss.get("spans").and_then(|v| v.as_array()) else {
                continue;
            };
            for sp in spans {
                let trace_id = sp
                    .get("traceId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let span_id = sp
                    .get("spanId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if trace_id.is_empty() {
                    continue;
                }
                let parent_span_id = sp
                    .get("parentSpanId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let operation = sp
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("op")
                    .to_string();
                let start_ns = parse_u64_field(sp.get("startTimeUnixNano"));
                let end_ns = parse_u64_field(sp.get("endTimeUnixNano"));
                let status = sp
                    .get("status")
                    .and_then(|st| st.get("code"))
                    .and_then(|c| {
                        c.as_str().map(|s| s.to_string()).or_else(|| {
                            c.as_i64().map(|n| {
                                if n == 2 {
                                    "ERROR".to_string()
                                } else {
                                    "OK".to_string()
                                }
                            })
                        })
                    })
                    .unwrap_or_else(|| "OK".to_string());
                let mut attrs = res_attrs.clone();
                attrs.extend(parse_otlp_attrs(sp.get("attributes")));
                ingest_span_for_port(
                    base_port,
                    SpanRecord {
                        trace_id,
                        span_id,
                        parent_span_id,
                        service: service.clone(),
                        operation,
                        start_ns,
                        end_ns,
                        status,
                        attrs,
                    },
                );
                ingested += 1;
            }
        }
    }
    Ok(ingested)
}

/// `POST /v1/logs` — OpenTelemetry OTLP/HTTP JSON Logs (`resourceLogs`).
pub fn ingest_otlp_logs_json(body: &[u8], base_port: u16) -> Result<usize, String> {
    let root: Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid OTLP logs JSON: {}", e))?;
    let mut ingested = 0usize;
    let Some(res_logs) = root.get("resourceLogs").and_then(|v| v.as_array()) else {
        return Ok(0);
    };
    for rl in res_logs {
        let res_attrs = parse_otlp_attrs(rl.get("resource").and_then(|r| r.get("attributes")));
        let service = res_attrs
            .get("service.name")
            .cloned()
            .unwrap_or_else(|| "unknown".to_string());
        let Some(scope_logs) = rl.get("scopeLogs").and_then(|v| v.as_array()) else {
            continue;
        };
        for sl in scope_logs {
            let Some(records) = sl.get("logRecords").and_then(|v| v.as_array()) else {
                continue;
            };
            for lr in records {
                let ts_ns = parse_u64_field(lr.get("timeUnixNano"));
                let ts_ns = if ts_ns > 0 {
                    ts_ns
                } else {
                    crate::timeseries::unix_now_ms().saturating_mul(1_000_000)
                };
                let severity = lr
                    .get("severityText")
                    .and_then(|v| v.as_str())
                    .unwrap_or("INFO")
                    .to_string();
                let trace_id = lr
                    .get("traceId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let span_id = lr
                    .get("spanId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let body_str = lr
                    .get("body")
                    .and_then(|b| {
                        b.get("stringValue")
                            .and_then(|v| v.as_str())
                            .or_else(|| b.as_str())
                    })
                    .unwrap_or("")
                    .to_string();
                let mut attrs = res_attrs.clone();
                attrs.extend(parse_otlp_attrs(lr.get("attributes")));
                ingest_log_for_port(
                    base_port,
                    LogRecord {
                        ts_ns,
                        service: service.clone(),
                        severity,
                        trace_id,
                        span_id,
                        body: body_str,
                        attrs,
                    },
                );
                ingested += 1;
            }
        }
    }
    Ok(ingested)
}

/// `POST /loki/api/v1/push` — Grafana Loki JSON Push API.
pub fn ingest_loki_push_json(body: &[u8], base_port: u16) -> Result<usize, String> {
    let root: Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid Loki JSON: {}", e))?;
    let mut ingested = 0usize;
    let Some(streams) = root.get("streams").and_then(|v| v.as_array()) else {
        return Ok(0);
    };
    for st in streams {
        let mut attrs = BTreeMap::new();
        if let Some(obj) = st.get("stream").and_then(|v| v.as_object()) {
            for (k, v) in obj {
                if let Some(s) = v.as_str() {
                    attrs.insert(k.clone(), s.to_string());
                }
            }
        }
        let service = attrs
            .get("service")
            .or_else(|| attrs.get("service_name"))
            .or_else(|| attrs.get("app"))
            .cloned()
            .unwrap_or_else(|| "unknown".to_string());
        let severity = attrs
            .get("level")
            .or_else(|| attrs.get("severity"))
            .cloned()
            .unwrap_or_else(|| "INFO".to_string());
        let trace_id = attrs.get("trace_id").cloned().unwrap_or_default();
        let span_id = attrs.get("span_id").cloned().unwrap_or_default();
        let Some(values) = st.get("values").and_then(|v| v.as_array()) else {
            continue;
        };
        for pair in values {
            let Some(arr) = pair.as_array() else {
                continue;
            };
            if arr.len() < 2 {
                continue;
            }
            let ts_ns = parse_u64_field(arr.first());
            let line = arr[1].as_str().unwrap_or("").to_string();
            ingest_log_for_port(
                base_port,
                LogRecord {
                    ts_ns,
                    service: service.clone(),
                    severity: severity.clone(),
                    trace_id: trace_id.clone(),
                    span_id: span_id.clone(),
                    body: line,
                    attrs: attrs.clone(),
                },
            );
            ingested += 1;
        }
    }
    Ok(ingested)
}

/// Pure-Rust Snappy block decompressor for Grafana Loki Protobuf Push (`logproto.PushRequest`).
fn snappy_decode_block(src: &[u8]) -> Result<Vec<u8>, String> {
    let mut pos = 0usize;
    let mut out_len = 0usize;
    let mut shift = 0u32;
    loop {
        if pos >= src.len() {
            return Err("truncated snappy length".to_string());
        }
        let b = src[pos];
        pos += 1;
        out_len |= ((b & 0x7f) as usize) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 35 {
            return Err("snappy length overflow".to_string());
        }
    }
    if out_len > 32 * 1024 * 1024 {
        return Err("snappy output too large".to_string());
    }
    let mut out = Vec::with_capacity(out_len);
    while pos < src.len() {
        let tag = src[pos];
        pos += 1;
        match tag & 0x03 {
            0 => {
                let mut len = ((tag >> 2) as usize) + 1;
                if len > 60 {
                    let extra = len - 60;
                    if pos + extra > src.len() {
                        return Err("truncated snappy literal len".to_string());
                    }
                    let mut n = 0usize;
                    for i in 0..extra {
                        n |= (src[pos + i] as usize) << (8 * i);
                    }
                    pos += extra;
                    len = n + 1;
                }
                if pos + len > src.len() {
                    return Err("truncated snappy literal".to_string());
                }
                out.extend_from_slice(&src[pos..pos + len]);
                pos += len;
            }
            kind => {
                let (len, offset) = match kind {
                    1 => {
                        if pos >= src.len() {
                            return Err("truncated snappy copy1".to_string());
                        }
                        let len = (((tag >> 2) & 0x07) as usize) + 4;
                        let off = (((tag as usize) & 0xe0) << 3) | (src[pos] as usize);
                        pos += 1;
                        (len, off)
                    }
                    2 => {
                        if pos + 2 > src.len() {
                            return Err("truncated snappy copy2".to_string());
                        }
                        let len = ((tag >> 2) as usize) + 1;
                        let off = u16::from_le_bytes([src[pos], src[pos + 1]]) as usize;
                        pos += 2;
                        (len, off)
                    }
                    _ => {
                        if pos + 4 > src.len() {
                            return Err("truncated snappy copy4".to_string());
                        }
                        let len = ((tag >> 2) as usize) + 1;
                        let off = u32::from_le_bytes([
                            src[pos],
                            src[pos + 1],
                            src[pos + 2],
                            src[pos + 3],
                        ]) as usize;
                        pos += 4;
                        (len, off)
                    }
                };
                if offset == 0 || offset > out.len() {
                    return Err("invalid snappy copy offset".to_string());
                }
                for _ in 0..len {
                    let b = out[out.len() - offset];
                    out.push(b);
                }
            }
        }
    }
    Ok(out)
}

/// Parses Grafana Loki `logproto.PushRequest` (Snappy-compressed or raw Protobuf).
pub fn ingest_loki_push_pb(body: &[u8], base_port: u16) -> Result<usize, String> {
    let raw = snappy_decode_block(body).unwrap_or_else(|_| body.to_vec());
    let mut r = OtlpPb::new(&raw);
    let mut ingested = 0usize;
    while r.rem() > 0 {
        let tag = r.varint()?;
        if (tag >> 3) == 1 && (tag & 7) == 2 {
            let st_bytes = r.bytes()?;
            let mut sr = OtlpPb::new(st_bytes);
            let mut labels_str = String::new();
            let mut entries: Vec<(u64, String)> = Vec::new();
            while sr.rem() > 0 {
                let stag = sr.varint()?;
                match (stag >> 3, stag & 7) {
                    (1, 2) => labels_str = String::from_utf8_lossy(sr.bytes()?).to_string(),
                    (2, 2) => {
                        let eb = sr.bytes()?;
                        let mut er = OtlpPb::new(eb);
                        let (mut ts_ns, mut line) = (0u64, String::new());
                        while er.rem() > 0 {
                            let etag = er.varint()?;
                            match (etag >> 3, etag & 7) {
                                (1, 2) => {
                                    // google.protobuf.Timestamp { int64 seconds = 1; int32 nanos = 2; }
                                    let tb = er.bytes()?;
                                    let mut tr = OtlpPb::new(tb);
                                    let (mut secs, mut nanos) = (0u64, 0u64);
                                    while tr.rem() > 0 {
                                        let ttag = tr.varint()?;
                                        match (ttag >> 3, ttag & 7) {
                                            (1, 0) => secs = tr.varint()?,
                                            (2, 0) => nanos = tr.varint()?,
                                            (_, w) => tr.skip(w)?,
                                        }
                                    }
                                    ts_ns =
                                        secs.saturating_mul(1_000_000_000).saturating_add(nanos);
                                }
                                (2, 2) => line = String::from_utf8_lossy(er.bytes()?).to_string(),
                                (_, w) => er.skip(w)?,
                            }
                        }
                        entries.push((ts_ns, line));
                    }
                    (_, w) => sr.skip(w)?,
                }
            }
            let mut attrs = BTreeMap::new();
            let inner = labels_str
                .trim()
                .trim_start_matches('{')
                .trim_end_matches('}');
            for pair in inner.split(',') {
                if let Some((k, v)) = pair.split_once('=') {
                    let kk = k.trim();
                    let vv = v.trim().trim_matches('"');
                    if !kk.is_empty() {
                        attrs.insert(kk.to_string(), vv.to_string());
                    }
                }
            }
            let service = attrs
                .get("service")
                .or_else(|| attrs.get("service_name"))
                .or_else(|| attrs.get("app"))
                .cloned()
                .unwrap_or_else(|| "unknown".to_string());
            let severity = attrs
                .get("level")
                .or_else(|| attrs.get("severity"))
                .cloned()
                .unwrap_or_else(|| "INFO".to_string());
            let trace_id = attrs.get("trace_id").cloned().unwrap_or_default();
            let span_id = attrs.get("span_id").cloned().unwrap_or_default();
            for (ts_ns, line) in entries {
                ingest_log_for_port(
                    base_port,
                    LogRecord {
                        ts_ns,
                        service: service.clone(),
                        severity: severity.clone(),
                        trace_id: trace_id.clone(),
                        span_id: span_id.clone(),
                        body: line,
                        attrs: attrs.clone(),
                    },
                );
                ingested += 1;
            }
        } else {
            r.skip(tag & 7)?;
        }
    }
    Ok(ingested)
}

fn parse_duration_ns(s: &str) -> Option<u64> {
    let s = s.trim();
    if let Some(v) = s.strip_suffix("ms") {
        return v
            .trim()
            .parse::<u64>()
            .ok()
            .map(|n| n.saturating_mul(1_000_000));
    }
    if let Some(v) = s.strip_suffix("us") {
        return v
            .trim()
            .parse::<u64>()
            .ok()
            .map(|n| n.saturating_mul(1_000));
    }
    if let Some(v) = s.strip_suffix("ns") {
        return v.trim().parse::<u64>().ok();
    }
    if let Some(v) = s.strip_suffix('s') {
        return v
            .trim()
            .parse::<u64>()
            .ok()
            .map(|n| n.saturating_mul(1_000_000_000));
    }
    if let Some(v) = s.strip_suffix('m') {
        return v
            .trim()
            .parse::<u64>()
            .ok()
            .map(|n| n.saturating_mul(60_000_000_000));
    }
    if let Some(v) = s.strip_suffix('h') {
        return v
            .trim()
            .parse::<u64>()
            .ok()
            .map(|n| n.saturating_mul(3_600_000_000_000));
    }
    s.parse::<u64>().ok().map(|n| n.saturating_mul(1_000_000))
}

fn parse_logfmt_fields(line: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for tok in line.split_whitespace() {
        if let Some((k, v)) = tok.split_once('=') {
            out.insert(k.trim().to_string(), v.trim().trim_matches('"').to_string());
        }
    }
    out
}

fn parse_json_fields(line: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(line) {
        for (k, v) in map {
            let s = match v {
                Value::String(s) => s,
                Value::Number(n) => n.to_string(),
                Value::Bool(b) => b.to_string(),
                _ => continue,
            };
            out.insert(k, s);
        }
    }
    out
}

/// `GET /loki/api/v1/query_range?query={service="api"} |= "timeout" | json | status="500"`
/// Also supports LogQL metric queries: `count_over_time({service="api"} [5m])` and `rate({service="api"} [5m])`.
fn handle_loki_query_range(path_and_query: &str) -> Result<String, String> {
    let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
    let params = parse_query_params(qs);
    let raw_expr = params
        .get("query")
        .map(String::as_str)
        .unwrap_or("{}")
        .trim();
    let start_ns = params
        .get("start")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let end_ns = params
        .get("end")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(u64::MAX);
    let limit = params
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100);

    // Detect metric wrapper: `count_over_time(<inner> [<window>])` or `rate(<inner> [<window>])`.
    let (metric_fn, inner_expr, window_secs) = if let Some(rest) = raw_expr
        .strip_prefix("count_over_time(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let (inner, win_s) = strip_logql_range_bracket(rest);
        (Some("count_over_time"), inner, win_s)
    } else if let Some(rest) = raw_expr
        .strip_prefix("rate(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let (inner, win_s) = strip_logql_range_bracket(rest);
        (Some("rate"), inner, win_s)
    } else {
        (None, raw_expr, 60.0)
    };

    let mut filters = Vec::new();
    let mut includes: Vec<String> = Vec::new();
    let mut excludes: Vec<String> = Vec::new();
    let mut parse_json = false;
    let mut parse_logfmt = false;
    let mut extracted_filters: Vec<(String, String, bool)> = Vec::new();

    // Split `{selector}` from trailing LogQL pipeline stages.
    let (selector_part, tail) = if let Some(rb) = inner_expr.find('}') {
        (&inner_expr[..=rb], inner_expr[rb + 1..].trim())
    } else {
        (inner_expr, "")
    };

    if let Some(lb) = selector_part.find('{')
        && let Some(rb) = selector_part.rfind('}')
    {
        for item in selector_part[lb + 1..rb].split(',') {
            let p = item.trim();
            if p.is_empty() {
                continue;
            }
            if let Some((k, v)) = p.split_once("!=") {
                filters.push((
                    k.trim().to_string(),
                    v.trim().trim_matches('"').to_string(),
                    true,
                ));
            } else if let Some((k, v)) = p.split_once('=') {
                filters.push((
                    k.trim().to_string(),
                    v.trim().trim_matches('"').to_string(),
                    false,
                ));
            }
        }
    }

    // Parse chained pipeline stages: `|= "..."`, `!= "..."`, `| json`, `| logfmt`, `| k="v"`.
    if !tail.is_empty() {
        let mut rest = tail;
        while !rest.is_empty() {
            rest = rest.trim_start();
            if let Some(after) = rest.strip_prefix("|=") {
                let (val, next) = take_quoted_or_token(after.trim_start());
                if !val.is_empty() {
                    includes.push(val);
                }
                rest = next;
            } else if let Some(after) = rest.strip_prefix("!=") {
                let (val, next) = take_quoted_or_token(after.trim_start());
                if !val.is_empty() {
                    excludes.push(val);
                }
                rest = next;
            } else if let Some(after) = rest.strip_prefix('|') {
                let after = after.trim_start();
                let next_pipe = after
                    .find("|=")
                    .or_else(|| after.find("!="))
                    .or_else(|| after.find('|'));
                let (stage, next) = match next_pipe {
                    Some(idx) if !after[..idx].contains('=') || after[idx..].starts_with('|') => {
                        (after[..idx].trim(), &after[idx..])
                    }
                    _ => (after.trim(), ""),
                };
                if stage.eq_ignore_ascii_case("json") {
                    parse_json = true;
                } else if stage.eq_ignore_ascii_case("logfmt") {
                    parse_logfmt = true;
                } else if let Some((k, v)) = stage.split_once("!=") {
                    extracted_filters.push((
                        k.trim().to_string(),
                        v.trim().trim_matches('"').to_string(),
                        true,
                    ));
                } else if let Some((k, v)) = stage.split_once('=') {
                    extracted_filters.push((
                        k.trim().to_string(),
                        v.trim().trim_matches('"').to_string(),
                        false,
                    ));
                }
                rest = next;
            } else {
                break;
            }
        }
    }

    let primary_contains = includes.first().map(String::as_str);
    let fetch_limit =
        if metric_fn.is_some() || !extracted_filters.is_empty() || !excludes.is_empty() {
            limit.max(10_000)
        } else {
            limit
        };
    let mut logs = query_logs(&filters, primary_contains, start_ns, end_ns, fetch_limit);

    // Apply remaining pipeline filters (additional `|=`, `!=`, `| json`, `| logfmt`, `| k="v"`).
    if includes.len() > 1
        || !excludes.is_empty()
        || parse_json
        || parse_logfmt
        || !extracted_filters.is_empty()
    {
        logs.retain_mut(|l| {
            let lower = l.body.to_ascii_lowercase();
            for inc in includes.iter().skip(1) {
                if !lower.contains(&inc.to_ascii_lowercase()) {
                    return false;
                }
            }
            for exc in &excludes {
                if lower.contains(&exc.to_ascii_lowercase()) {
                    return false;
                }
            }
            if parse_json {
                for (k, v) in parse_json_fields(&l.body) {
                    l.attrs.insert(k, v);
                }
            }
            if parse_logfmt {
                for (k, v) in parse_logfmt_fields(&l.body) {
                    l.attrs.insert(k, v);
                }
            }
            for (k, v, is_neq) in &extracted_filters {
                let actual = match k.as_str() {
                    "service" => Some(l.service.as_str()),
                    "severity" | "level" => Some(l.severity.as_str()),
                    "trace_id" => Some(l.trace_id.as_str()),
                    other => l.attrs.get(other).map(String::as_str),
                };
                let eq = actual == Some(v.as_str());
                if (*is_neq && eq) || (!*is_neq && !eq) {
                    return false;
                }
            }
            true
        });
    }

    if let Some(mfn) = metric_fn {
        let mut by_service: BTreeMap<String, usize> = BTreeMap::new();
        let mut max_ts_sec = 0u64;
        for l in &logs {
            *by_service.entry(l.service.clone()).or_insert(0) += 1;
            max_ts_sec = max_ts_sec.max(l.ts_ns / 1_000_000_000);
        }
        if max_ts_sec == 0 {
            max_ts_sec = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
        }
        let mut json = String::from(
            "{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\",\"result\":[",
        );
        for (i, (svc, cnt)) in by_service.iter().enumerate() {
            if i > 0 {
                json.push(',');
            }
            let val = if mfn == "rate" {
                (*cnt as f64) / window_secs.max(1.0)
            } else {
                *cnt as f64
            };
            json.push_str(&format!(
                "{{\"metric\":{{\"service\":{}}},\"values\":[[{},\"{:.6}\"]]}}",
                json_escape(svc),
                max_ts_sec,
                val
            ));
        }
        json.push_str("]}}");
        return Ok(json);
    }

    logs.truncate(limit.max(1));
    let mut json =
        String::from("{\"status\":\"success\",\"data\":{\"resultType\":\"streams\",\"result\":[");
    for (i, l) in logs.iter().enumerate() {
        if i > 0 {
            json.push(',');
        }
        json.push_str(&format!(
            "{{\"stream\":{{\"service\":{},\"severity\":{},\"trace_id\":{}}},\"values\":[[{},{}]]}}",
            json_escape(&l.service),
            json_escape(&l.severity),
            json_escape(&l.trace_id),
            json_escape(&l.ts_ns.to_string()),
            json_escape(&l.body)
        ));
    }
    json.push_str("]}}");
    Ok(json)
}

fn strip_logql_range_bracket(s: &str) -> (&str, f64) {
    let s = s.trim();
    if let Some(lb) = s.rfind('[')
        && s.ends_with(']')
    {
        let dur_str = &s[lb + 1..s.len() - 1];
        let secs = parse_duration_ns(dur_str)
            .map(|ns| (ns as f64) / 1_000_000_000.0)
            .unwrap_or(60.0);
        return (s[..lb].trim(), secs);
    }
    (s, 60.0)
}

fn take_quoted_or_token(s: &str) -> (String, &str) {
    if let Some(rest) = s.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.char_indices();
        while let Some((i, c)) = chars.next() {
            if c == '\\' {
                if let Some((_, nc)) = chars.next() {
                    out.push(nc);
                }
            } else if c == '"' {
                return (out, &rest[i + 1..]);
            } else {
                out.push(c);
            }
        }
        return (out, "");
    }
    let end = s
        .find(|c: char| c.is_whitespace() || c == '|')
        .unwrap_or(s.len());
    (s[..end].to_string(), &s[end..])
}

/// Parses Grafana Tempo TraceQL `q={ resource.service.name = "checkout" && duration > 500ms && status = error }`.
fn parse_traceql(q: &str) -> TraceQlFilter {
    let mut f = TraceQlFilter::default();
    let inner = q.trim().trim_start_matches('{').trim_end_matches('}');
    for clause in inner.split("&&") {
        let c = clause.trim();
        if c.is_empty() {
            continue;
        }
        if let Some((k, v)) = c.split_once(">=") {
            if k.trim().contains("duration")
                && let Some(ns) = parse_duration_ns(v)
            {
                f.min_duration_ns = ns;
            }
        } else if let Some((k, v)) = c.split_once('>') {
            if k.trim().contains("duration")
                && let Some(ns) = parse_duration_ns(v)
            {
                f.min_duration_ns = ns;
            }
        } else if let Some((k, v)) = c.split_once("<=") {
            if k.trim().contains("duration")
                && let Some(ns) = parse_duration_ns(v)
            {
                f.max_duration_ns = Some(ns);
            }
        } else if let Some((k, v)) = c.split_once('<') {
            if k.trim().contains("duration")
                && let Some(ns) = parse_duration_ns(v)
            {
                f.max_duration_ns = Some(ns);
            }
        } else if let Some((k, v)) = c.split_once("!=") {
            let kk = k.trim();
            let vv = v.trim().trim_matches('"').to_string();
            let attr_key = kk
                .strip_prefix("span.")
                .or_else(|| kk.strip_prefix("resource."))
                .unwrap_or(kk);
            f.attrs.push((attr_key.to_string(), vv, true));
        } else if let Some((k, v)) = c.split_once('=') {
            let kk = k.trim();
            let vv = v.trim().trim_matches('"').to_string();
            match kk {
                "resource.service.name" | "service.name" | "service" => f.service = Some(vv),
                "name" | "span.name" => f.operation = Some(vv),
                "status" => f.status = Some(vv),
                other => {
                    let attr_key = other
                        .strip_prefix("span.")
                        .or_else(|| other.strip_prefix("resource."))
                        .unwrap_or(other);
                    f.attrs.push((attr_key.to_string(), vv, false));
                }
            }
        }
    }
    f
}

fn format_spans_json(spans: &[SpanRecord]) -> String {
    let mut out = String::from("[");
    for (i, s) in spans.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"traceId\":{},\"spanId\":{},\"parentSpanId\":{},\"service\":{},\"operation\":{},\"startTimeUnixNano\":{},\"endTimeUnixNano\":{},\"durationMs\":{:.3},\"status\":{}}}",
            json_escape(&s.trace_id),
            json_escape(&s.span_id),
            json_escape(&s.parent_span_id),
            json_escape(&s.service),
            json_escape(&s.operation),
            s.start_ns,
            s.end_ns,
            (s.duration_ns() as f64) / 1_000_000.0,
            json_escape(&s.status),
        ));
    }
    out.push(']');
    out
}

fn format_logs_json(logs: &[LogRecord]) -> String {
    let mut out = String::from("[");
    for (i, l) in logs.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"tsUnixNano\":{},\"service\":{},\"severity\":{},\"traceId\":{},\"spanId\":{},\"body\":{}}}",
            l.ts_ns,
            json_escape(&l.service),
            json_escape(&l.severity),
            json_escape(&l.trace_id),
            json_escape(&l.span_id),
            json_escape(&l.body),
        ));
    }
    out.push(']');
    out
}

/// `GET /api/v1/correlate?trace_id=...` — Unified 3-in-1 Trace + Logs + Metrics correlation!
fn handle_correlate(path_and_query: &str, base_port: u16) -> Result<String, String> {
    let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
    let params = parse_query_params(qs);
    let trace_id = params
        .get("trace_id")
        .ok_or_else(|| "missing 'trace_id' parameter".to_string())?;
    let pad_ms = params
        .get("window_pad_ms")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(30_000);
    let corr = correlate_by_trace_id_for_port(base_port, trace_id, pad_ms);

    let mut metrics_json = String::from("[");
    for (i, (key, labels, samples)) in corr.metrics.iter().enumerate() {
        if i > 0 {
            metrics_json.push(',');
        }
        let metric_name = labels.get("__name__").map(String::as_str).unwrap_or(key);
        let svc = labels.get("service").map(String::as_str).unwrap_or("");
        metrics_json.push_str(&format!(
            "{{\"metric\":{},\"service\":{},\"samples\":[",
            json_escape(metric_name),
            json_escape(svc)
        ));
        for (si, smp) in samples.iter().enumerate() {
            if si > 0 {
                metrics_json.push(',');
            }
            metrics_json.push_str(&format!(
                "[{},{}]",
                smp.ts_ms,
                crate::timeseries::format_f64(smp.value)
            ));
        }
        metrics_json.push_str("]}");
    }
    metrics_json.push(']');

    let services_json = format!(
        "[{}]",
        corr.services
            .iter()
            .map(|s| json_escape(s))
            .collect::<Vec<_>>()
            .join(",")
    );

    Ok(format!(
        "{{\"traceId\":{},\"services\":{},\"startMs\":{},\"endMs\":{},\"durationMs\":{:.3},\"spans\":{},\"logs\":{},\"metrics\":{}}}",
        json_escape(&corr.trace_id),
        services_json,
        corr.start_ms,
        corr.end_ms,
        corr.duration_ms,
        format_spans_json(&corr.spans),
        format_logs_json(&corr.logs),
        metrics_json,
    ))
}

/// Dispatches OTLP (JSON + Protobuf, raw or `Content-Encoding: gzip`) / Loki / Tempo / Unified Correlation HTTP routes.
pub fn try_handle_obs_http(
    method: &str,
    path_and_query: &str,
    headers: &str,
    body: &[u8],
    base_port: u16,
) -> Option<Vec<u8>> {
    let path = path_and_query.split('?').next().unwrap_or(path_and_query);
    let headers_lower = headers.to_ascii_lowercase();
    let is_pb = headers_lower.contains("application/x-protobuf");
    let is_gzip = headers_lower
        .lines()
        .any(|l| l.starts_with("content-encoding:") && l.contains("gzip"));
    let decompressed;
    let body: &[u8] = if is_gzip && !body.is_empty() {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(body);
        let mut buf = Vec::with_capacity(body.len().saturating_mul(4));
        if decoder.read_to_end(&mut buf).is_err() {
            return Some(http_resp(
                400,
                "Bad Request",
                "text/plain",
                "invalid gzip body",
            ));
        }
        decompressed = buf;
        &decompressed
    } else {
        body
    };
    if method == "GET"
        && let Some(tid) = path.strip_prefix("/api/traces/")
    {
        let spans = get_trace_spans_for_port(base_port, tid);
        if spans.is_empty() {
            return Some(http_resp(
                404,
                "Not Found",
                "application/json",
                "{\"error\":\"trace not found\"}",
            ));
        }
        let json = format!(
            "{{\"traceId\":{},\"spans\":{}}}",
            json_escape(tid),
            format_spans_json(&spans)
        );
        return Some(http_resp(200, "OK", "application/json", &json));
    }

    match (method, path) {
        ("POST", "/v1/metrics") => {
            let res = if is_pb {
                ingest_otlp_metrics_pb(body, base_port)
            } else {
                ingest_otlp_metrics_json(body, base_port)
            };
            match res {
                Ok(_) => Some(http_resp(200, "OK", "application/json", "{}")),
                Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
            }
        }
        ("POST", "/v1/traces") => {
            let res = if is_pb {
                ingest_otlp_traces_pb(body, base_port)
            } else {
                ingest_otlp_traces_json(body, base_port)
            };
            match res {
                Ok(_) => Some(http_resp(200, "OK", "application/json", "{}")),
                Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
            }
        }
        ("POST", "/v1/logs") => {
            let res = if is_pb {
                ingest_otlp_logs_pb(body, base_port)
            } else {
                ingest_otlp_logs_json(body, base_port)
            };
            match res {
                Ok(_) => Some(http_resp(200, "OK", "application/json", "{}")),
                Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
            }
        }
        ("POST", "/loki/api/v1/push") => {
            let looks_json = !is_pb
                && body
                    .iter()
                    .find(|b| !b.is_ascii_whitespace())
                    .is_some_and(|&b| b == b'{');
            let res = if looks_json {
                ingest_loki_push_json(body, base_port)
            } else {
                ingest_loki_push_pb(body, base_port)
            };
            match res {
                Ok(_) => Some(http_resp(204, "No Content", "text/plain", "")),
                Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
            }
        }
        ("GET", "/loki/api/v1/query_range") => match handle_loki_query_range(path_and_query) {
            Ok(json) => Some(http_resp(200, "OK", "application/json", &json)),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("GET", "/api/search") => {
            let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
            let params = parse_query_params(qs);
            let mut filter = if let Some(q) = params.get("q") {
                parse_traceql(q)
            } else {
                TraceQlFilter::default()
            };
            if let Some(svc) = params.get("service") {
                filter.service = Some(svc.clone());
            }
            if let Some(md) = params
                .get("minDurationMs")
                .or_else(|| params.get("minDuration"))
                && let Some(ns) = parse_duration_ns(md)
            {
                filter.min_duration_ns = filter.min_duration_ns.max(ns);
            }
            let limit = params
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(20);
            let traces = search_traces_traceql(&filter, limit);
            let mut out = String::from("{\"traces\":[");
            for (i, (tid, spans)) in traces.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let root_svc = spans.first().map(|s| s.service.as_str()).unwrap_or("");
                let root_op = spans.first().map(|s| s.operation.as_str()).unwrap_or("");
                let min_s = spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
                let max_e = spans.iter().map(|s| s.end_ns).max().unwrap_or(0);
                out.push_str(&format!(
                    "{{\"traceID\":{},\"rootServiceName\":{},\"rootTraceName\":{},\"durationMs\":{:.3},\"spanCount\":{}}}",
                    json_escape(tid),
                    json_escape(root_svc),
                    json_escape(root_op),
                    (max_e.saturating_sub(min_s) as f64) / 1_000_000.0,
                    spans.len()
                ));
            }
            out.push_str("]}");
            Some(http_resp(200, "OK", "application/json", &out))
        }
        ("GET", "/api/v1/correlate") => match handle_correlate(path_and_query, base_port) {
            Ok(json) => Some(http_resp(200, "OK", "application/json", &json)),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        _ => None,
    }
}
