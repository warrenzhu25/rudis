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
    LogRecord, SpanRecord, correlate_by_trace_id, get_trace_spans, ingest_log, ingest_span,
    query_logs, search_traces,
};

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
                    val_obj
                        .get("intValue")
                        .and_then(|v| v.as_str().map(|s| s.to_string()).or_else(|| v.as_i64().map(|n| n.to_string())))
                })
                .or_else(|| val_obj.get("doubleValue").and_then(|v| v.as_f64()).map(|n| n.to_string()))
                .or_else(|| val_obj.get("boolValue").and_then(|v| v.as_bool()).map(|b| b.to_string()));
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
    let root: Value = serde_json::from_slice(body).map_err(|e| format!("invalid OTLP metrics JSON: {}", e))?;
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
                let name = m.get("name").and_then(|v| v.as_str()).unwrap_or("otlp_metric");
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
                    labels.entry("service".to_string()).or_insert_with(|| service.clone());
                    let key = format!("{}|{}", name, labels.iter().map(|(k, v)| format!("{}={}", k, v)).collect::<Vec<_>>().join(","));
                    crate::timeseries::ingest_labeled_sample(base_port, &key, ts_ms, val, 0, &labels);
                    ingested += 1;
                }
            }
        }
    }
    Ok(ingested)
}

/// `POST /v1/traces` — OpenTelemetry OTLP/HTTP JSON Traces (`resourceSpans`).
pub fn ingest_otlp_traces_json(body: &[u8]) -> Result<usize, String> {
    let root: Value = serde_json::from_slice(body).map_err(|e| format!("invalid OTLP traces JSON: {}", e))?;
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
                let trace_id = sp.get("traceId").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let span_id = sp.get("spanId").and_then(|v| v.as_str()).unwrap_or("").to_string();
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
                    .and_then(|c| c.as_str().map(|s| s.to_string()).or_else(|| c.as_i64().map(|n| if n == 2 { "ERROR".to_string() } else { "OK".to_string() })))
                    .unwrap_or_else(|| "OK".to_string());
                let mut attrs = res_attrs.clone();
                attrs.extend(parse_otlp_attrs(sp.get("attributes")));
                ingest_span(SpanRecord {
                    trace_id,
                    span_id,
                    parent_span_id,
                    service: service.clone(),
                    operation,
                    start_ns,
                    end_ns,
                    status,
                    attrs,
                });
                ingested += 1;
            }
        }
    }
    Ok(ingested)
}

/// `POST /v1/logs` — OpenTelemetry OTLP/HTTP JSON Logs (`resourceLogs`).
pub fn ingest_otlp_logs_json(body: &[u8]) -> Result<usize, String> {
    let root: Value = serde_json::from_slice(body).map_err(|e| format!("invalid OTLP logs JSON: {}", e))?;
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
                    .and_then(|b| b.get("stringValue").and_then(|v| v.as_str()).or_else(|| b.as_str()))
                    .unwrap_or("")
                    .to_string();
                let mut attrs = res_attrs.clone();
                attrs.extend(parse_otlp_attrs(lr.get("attributes")));
                ingest_log(LogRecord {
                    ts_ns,
                    service: service.clone(),
                    severity,
                    trace_id,
                    span_id,
                    body: body_str,
                    attrs,
                });
                ingested += 1;
            }
        }
    }
    Ok(ingested)
}

/// `POST /loki/api/v1/push` — Grafana Loki JSON Push API.
pub fn ingest_loki_push_json(body: &[u8]) -> Result<usize, String> {
    let root: Value = serde_json::from_slice(body).map_err(|e| format!("invalid Loki JSON: {}", e))?;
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
            ingest_log(LogRecord {
                ts_ns,
                service: service.clone(),
                severity: severity.clone(),
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                body: line,
                attrs: attrs.clone(),
            });
            ingested += 1;
        }
    }
    Ok(ingested)
}

/// `GET /loki/api/v1/query_range?query={service="api"} |= "timeout"`
fn handle_loki_query_range(path_and_query: &str) -> Result<String, String> {
    let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
    let params = parse_query_params(qs);
    let expr = params.get("query").map(String::as_str).unwrap_or("{}");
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

    let mut filters = Vec::new();
    let mut contains = None;
    let (selector_part, pipe_part) = if let Some((l, r)) = expr.split_once("|=") {
        (l.trim(), Some(r.trim().trim_matches('"')))
    } else {
        (expr.trim(), None)
    };
    if let Some(kw) = pipe_part
        && !kw.is_empty()
    {
        contains = Some(kw.to_string());
    }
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

    let logs = query_logs(&filters, contains.as_deref(), start_ns, end_ns, limit);
    let mut json = String::from("{\"status\":\"success\",\"data\":{\"resultType\":\"streams\",\"result\":[");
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
fn handle_correlate(path_and_query: &str) -> Result<String, String> {
    let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
    let params = parse_query_params(qs);
    let trace_id = params
        .get("trace_id")
        .ok_or_else(|| "missing 'trace_id' parameter".to_string())?;
    let pad_ms = params
        .get("window_pad_ms")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(30_000);
    let corr = correlate_by_trace_id(trace_id, pad_ms);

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
            metrics_json.push_str(&format!("[{},{}]", smp.ts_ms, crate::timeseries::format_f64(smp.value)));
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

/// Dispatches OTLP / Loki / Tempo / Unified Correlation HTTP routes.
pub fn try_handle_obs_http(
    method: &str,
    path_and_query: &str,
    body: &[u8],
    base_port: u16,
) -> Option<Vec<u8>> {
    let path = path_and_query.split('?').next().unwrap_or(path_and_query);
    if method == "GET" && let Some(tid) = path.strip_prefix("/api/traces/") {
        let spans = get_trace_spans(tid);
        if spans.is_empty() {
            return Some(http_resp(404, "Not Found", "application/json", "{\"error\":\"trace not found\"}"));
        }
        let json = format!("{{\"traceId\":{},\"spans\":{}}}", json_escape(tid), format_spans_json(&spans));
        return Some(http_resp(200, "OK", "application/json", &json));
    }

    match (method, path) {
        ("POST", "/v1/metrics") => match ingest_otlp_metrics_json(body, base_port) {
            Ok(_) => Some(http_resp(200, "OK", "application/json", "{}")),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("POST", "/v1/traces") => match ingest_otlp_traces_json(body) {
            Ok(_) => Some(http_resp(200, "OK", "application/json", "{}")),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("POST", "/v1/logs") => match ingest_otlp_logs_json(body) {
            Ok(_) => Some(http_resp(200, "OK", "application/json", "{}")),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("POST", "/loki/api/v1/push") => match ingest_loki_push_json(body) {
            Ok(_) => Some(http_resp(204, "No Content", "text/plain", "")),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("GET", "/loki/api/v1/query_range") => match handle_loki_query_range(path_and_query) {
            Ok(json) => Some(http_resp(200, "OK", "application/json", &json)),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        ("GET", "/api/search") => {
            let qs = path_and_query.split_once('?').map(|(_, q)| q).unwrap_or("");
            let params = parse_query_params(qs);
            let svc = params.get("service").map(String::as_str);
            let min_dur_ns = params
                .get("minDurationMs")
                .or_else(|| params.get("minDuration"))
                .and_then(|s| s.trim_end_matches("ms").parse::<u64>().ok())
                .map(|ms| ms.saturating_mul(1_000_000))
                .unwrap_or(0);
            let limit = params.get("limit").and_then(|s| s.parse::<usize>().ok()).unwrap_or(20);
            let traces = search_traces(svc, min_dur_ns, limit);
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
        ("GET", "/api/v1/correlate") => match handle_correlate(path_and_query) {
            Ok(json) => Some(http_resp(200, "OK", "application/json", &json)),
            Err(e) => Some(http_resp(400, "Bad Request", "text/plain", &e)),
        },
        _ => None,
    }
}
