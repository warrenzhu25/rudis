//! End-to-end test for Rudis Direction-1 Unified Observability (Metrics + Logs + Traces):
//! - OTLP/HTTP JSON ingestion: `/v1/metrics`, `/v1/traces`, `/v1/logs`
//! - Grafana Loki: `/loki/api/v1/push` & `/loki/api/v1/query_range`
//! - Grafana Tempo: `/api/traces/{trace_id}` & `/api/search`
//! - Grafana Prometheus: `/api/v1/labels`, `/api/v1/label/<name>/values`, `/api/v1/series`,
//!   plus PromQL `rate(...[1m])`, `sum by (service)(...)`, and `=~` regex matching
//! - Native 3-in-1 Correlation: `/api/v1/correlate?trace_id=...`

#[macro_use]
mod common;
use common::*;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

fn http_call(port: u16, method: &str, path: &str, body: Option<&str>) -> String {
    let mut s = TcpStream::connect(format!("127.0.0.1:{}", port)).expect("http connect failed");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = if let Some(b) = body {
        format!(
            "{} {} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            method,
            path,
            b.len(),
            b
        )
    } else {
        format!("{} {} HTTP/1.1\r\nHost: localhost\r\n\r\n", method, path)
    };
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = Vec::new();
    let _ = s.read_to_end(&mut resp);
    String::from_utf8_lossy(&resp).to_string()
}

#[test]
fn test_unified_observability_otlp_loki_tempo_promql_and_correlate() {
    let port = 16941;
    let http_port = 19941;
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", http_port).parse().unwrap(),
    )
    .expect("bind metrics listener");
    start_test_server(port, 4);

    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", http_port)).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    // 1. Ingest OTLP Metrics (2 counter samples 10s apart for `checkout`: +500 reqs -> rate = 50/s)
    let otlp_metrics = r#"{
      "resourceMetrics": [{
        "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "checkout" } }] },
        "scopeMetrics": [{
          "metrics": [{
            "name": "obs_http_reqs",
            "sum": {
              "dataPoints": [
                { "timeUnixNano": "1700000000000000000", "asInt": "1000", "attributes": [{ "key": "env", "value": { "stringValue": "prod" } }] },
                { "timeUnixNano": "1700000010000000000", "asInt": "1500", "attributes": [{ "key": "env", "value": { "stringValue": "prod" } }] }
              ]
            }
          }]
        }]
      }]
    }"#;
    let r1 = http_call(http_port, "POST", "/v1/metrics", Some(otlp_metrics));
    assert!(
        r1.starts_with("HTTP/1.1 200"),
        "OTLP metrics failed: {}",
        r1
    );

    // 2. Ingest OTLP Traces (2 spans in `trace-checkout-999`, 760ms total latency)
    let otlp_traces = r#"{
      "resourceSpans": [{
        "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "checkout" } }] },
        "scopeSpans": [{
          "spans": [
            {
              "traceId": "trace-checkout-999",
              "spanId": "span-root",
              "name": "POST /checkout",
              "startTimeUnixNano": "1700000005000000000",
              "endTimeUnixNano": "1700000005760000000",
              "status": { "code": 2 }
            },
            {
              "traceId": "trace-checkout-999",
              "spanId": "span-db",
              "parentSpanId": "span-root",
              "name": "SELECT payment_db",
              "startTimeUnixNano": "1700000005010000000",
              "endTimeUnixNano": "1700000005750000000",
              "status": { "code": 2 }
            }
          ]
        }]
      }]
    }"#;
    let r2 = http_call(http_port, "POST", "/v1/traces", Some(otlp_traces));
    assert!(r2.starts_with("HTTP/1.1 200"), "OTLP traces failed: {}", r2);

    // 3. Ingest OTLP Logs (colocated on same shard via `traceId`)
    let otlp_logs = r#"{
      "resourceLogs": [{
        "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "checkout" } }] },
        "scopeLogs": [{
          "logRecords": [{
            "timeUnixNano": "1700000005700000000",
            "severityText": "ERROR",
            "traceId": "trace-checkout-999",
            "spanId": "span-db",
            "body": { "stringValue": "payment-db connection pool exhausted" }
          }]
        }]
      }]
    }"#;
    let r3 = http_call(http_port, "POST", "/v1/logs", Some(otlp_logs));
    assert!(r3.starts_with("HTTP/1.1 200"), "OTLP logs failed: {}", r3);

    // 4. Ingest Loki Push log
    let loki_push = r#"{
      "streams": [{
        "stream": { "service": "checkout", "level": "WARN", "trace_id": "trace-checkout-999" },
        "values": [["1700000005710000000", "retrying checkout after timeout"]]
      }]
    }"#;
    let r4 = http_call(http_port, "POST", "/loki/api/v1/push", Some(loki_push));
    assert!(r4.starts_with("HTTP/1.1 204"), "Loki push failed: {}", r4);

    // 5. Grafana Prometheus metadata endpoints
    let lbls = http_call(http_port, "GET", "/api/v1/labels", None);
    assert!(lbls.contains("\"service\""), "labels: {}", lbls);
    let vals = http_call(http_port, "GET", "/api/v1/label/service/values", None);
    assert!(vals.contains("\"checkout\""), "label values: {}", vals);
    let ser = http_call(
        http_port,
        "GET",
        "/api/v1/series?match[]=obs_http_reqs",
        None,
    );
    assert!(ser.contains("\"checkout\""), "series: {}", ser);

    // 6. PromQL `rate()` + `=~` regex + `sum by (service)`
    let rate_q = http_call(
        http_port,
        "GET",
        "/api/v1/query?query=rate(obs_http_reqs%7Bservice%3D~%22check.*%22%7D%5B1m%5D)",
        None,
    );
    assert!(
        rate_q.contains("\"50\""),
        "expected rate=50/s, got: {}",
        rate_q
    );

    let sum_by = http_call(
        http_port,
        "GET",
        "/api/v1/query?query=sum%20by%20(service)(obs_http_reqs)",
        None,
    );
    assert!(
        sum_by.contains("\"1500\""),
        "expected sum=1500, got: {}",
        sum_by
    );

    // 7. Grafana Tempo trace lookup + search
    let trace_resp = http_call(http_port, "GET", "/api/traces/trace-checkout-999", None);
    assert!(
        trace_resp.contains("SELECT payment_db"),
        "tempo trace: {}",
        trace_resp
    );
    let search_resp = http_call(
        http_port,
        "GET",
        "/api/search?service=checkout&minDurationMs=500",
        None,
    );
    assert!(
        search_resp.contains("trace-checkout-999"),
        "tempo search: {}",
        search_resp
    );

    // 8. Grafana Loki query_range
    let loki_q = http_call(
        http_port,
        "GET",
        "/loki/api/v1/query_range?query=%7Bservice%3D%22checkout%22%7D%20%7C%3D%20%22exhausted%22",
        None,
    );
    assert!(
        loki_q.contains("connection pool exhausted"),
        "loki query: {}",
        loki_q
    );

    // 9. Rudis Native 3-in-1 Correlation (`GET /api/v1/correlate?trace_id=...`)
    let corr = http_call(
        http_port,
        "GET",
        "/api/v1/correlate?trace_id=trace-checkout-999",
        None,
    );
    assert!(corr.contains("HTTP/1.1 200"), "correlate status: {}", corr);
    assert!(
        corr.contains("SELECT payment_db"),
        "missing span in correlate: {}",
        corr
    );
    assert!(
        corr.contains("connection pool exhausted"),
        "missing OTLP log in correlate: {}",
        corr
    );
    assert!(
        corr.contains("retrying checkout after timeout"),
        "missing Loki log in correlate: {}",
        corr
    );
    assert!(
        corr.contains("obs_http_reqs"),
        "missing TSDB metric in correlate: {}",
        corr
    );

    // 10. Production /metrics endpoint exposes upstream-standard Kafka + Prometheus TSDB + OTel metrics
    let prom_metrics = http_call(http_port, "GET", "/metrics", None);
    assert!(prom_metrics.contains("kafka_server_brokertopicmetrics_messagesin_total"));
    assert!(prom_metrics.contains("prometheus_tsdb_head_samples_appended_total"));
    assert!(prom_metrics.contains("otelcol_receiver_accepted_spans_total"));
    assert!(prom_metrics.contains("otelcol_receiver_accepted_log_records_total"));
    assert!(prom_metrics.contains("rudis_observability_correlate_queries_total"));
}

#[test]
fn test_otlp_protobuf_ingestion_and_obs_wal_crash_recovery() {
    fn pb_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }
    fn pb_bytes(out: &mut Vec<u8>, field: u64, data: &[u8]) {
        pb_varint(out, (field << 3) | 2);
        pb_varint(out, data.len() as u64);
        out.extend_from_slice(data);
    }
    fn pb_fixed64(out: &mut Vec<u8>, field: u64, v: u64) {
        pb_varint(out, (field << 3) | 1);
        out.extend_from_slice(&v.to_le_bytes());
    }
    fn pb_kv_str(k: &str, v: &str) -> Vec<u8> {
        let mut av = Vec::new();
        pb_bytes(&mut av, 1, v.as_bytes());
        let mut kv = Vec::new();
        pb_bytes(&mut kv, 1, k.as_bytes());
        pb_bytes(&mut kv, 2, &av);
        kv
    }

    let port = 16942;
    let http_port = 19942;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_obs_wal_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(port, tmp_dir.clone());
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", http_port).parse().unwrap(),
    )
    .expect("bind metrics listener");
    start_test_server(port, 2);

    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", http_port)).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    let post_pb = |path: &str, payload: &[u8]| -> String {
        let mut s = TcpStream::connect(format!("127.0.0.1:{}", http_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut req = format!(
            "POST {} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
            path,
            payload.len()
        )
        .into_bytes();
        req.extend_from_slice(payload);
        s.write_all(&req).unwrap();
        let mut resp = Vec::new();
        let _ = s.read_to_end(&mut resp);
        String::from_utf8_lossy(&resp).to_string()
    };

    // Build real OTLP Protobuf Resource { service.name = "pb-svc" }
    let mut res = Vec::new();
    pb_bytes(&mut res, 1, &pb_kv_str("service.name", "pb-svc"));

    // 1. OTLP Protobuf Trace (`ExportTraceServiceRequest`)
    let tid_bytes: [u8; 16] = [0xaa, 0xbb, 0xcc, 0xdd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    let sid_bytes: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
    let mut span = Vec::new();
    pb_bytes(&mut span, 1, &tid_bytes);
    pb_bytes(&mut span, 2, &sid_bytes);
    pb_bytes(&mut span, 5, b"pb-rpc-call");
    pb_fixed64(&mut span, 7, 1_700_000_050_000_000_000);
    pb_fixed64(&mut span, 8, 1_700_000_050_250_000_000);
    let mut ss = Vec::new();
    pb_bytes(&mut ss, 2, &span);
    let mut rs = Vec::new();
    pb_bytes(&mut rs, 1, &res);
    pb_bytes(&mut rs, 2, &ss);
    let mut trace_req = Vec::new();
    pb_bytes(&mut trace_req, 1, &rs);
    assert!(post_pb("/v1/traces", &trace_req).starts_with("HTTP/1.1 200"));

    // 2. OTLP Protobuf Log (`ExportLogsServiceRequest`)
    let mut body_av = Vec::new();
    pb_bytes(&mut body_av, 1, b"pb-log-persisted-msg");
    let mut lr = Vec::new();
    pb_fixed64(&mut lr, 1, 1_700_000_050_100_000_000);
    pb_bytes(&mut lr, 3, b"ERROR");
    pb_bytes(&mut lr, 5, &body_av);
    pb_bytes(&mut lr, 9, &tid_bytes);
    let mut sl = Vec::new();
    pb_bytes(&mut sl, 2, &lr);
    let mut rl = Vec::new();
    pb_bytes(&mut rl, 1, &res);
    pb_bytes(&mut rl, 2, &sl);
    let mut log_req = Vec::new();
    pb_bytes(&mut log_req, 1, &rl);
    assert!(post_pb("/v1/logs", &log_req).starts_with("HTTP/1.1 200"));

    // 3. Verify correlation via hex trace_id
    let hex_tid = "aabbccdd000000000000000000000001";
    let corr = http_call(
        http_port,
        "GET",
        &format!("/api/v1/correlate?trace_id={}", hex_tid),
        None,
    );
    assert!(corr.contains("pb-rpc-call"), "missing pb span: {}", corr);
    assert!(
        corr.contains("pb-log-persisted-msg"),
        "missing pb log: {}",
        corr
    );

    // 4. Flush buffered OBS WAL & verify it recovers cleanly on a fresh port!
    rudis::observability::flush_obs_wal(port);
    let wal_path = tmp_dir.join(format!("rudis_obs_wal_{}.log", port));
    assert!(wal_path.exists(), "OBS WAL file was not created");
    let rec_port = 16943;
    std::fs::copy(
        &wal_path,
        tmp_dir.join(format!("rudis_obs_wal_{}.log", rec_port)),
    )
    .unwrap();
    rudis::observability::enable_obs_wal(rec_port, tmp_dir.clone());
    let (rec_spans, rec_logs) = rudis::observability::recover_obs_wal(rec_port);
    assert_eq!(rec_spans, 1);
    assert_eq!(rec_logs, 1);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_observability_ttl_eviction_and_s3_cold_archive_read() {
    use std::collections::HashMap;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    // 1. Minimal in-memory mock S3 HTTP server (supports PUT & GET).
    let store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let s3_addr = listener.local_addr().unwrap();
    let store_bg = store.clone();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut s = stream;
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                match s.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if header_end.is_none()
                            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                        {
                            header_end = Some(pos + 4);
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr.lines() {
                                if let Some(v) = line
                                    .strip_prefix("Content-Length:")
                                    .or_else(|| line.strip_prefix("content-length:"))
                                {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                        if let Some(hend) = header_end
                            && buf.len() >= hend + content_len
                        {
                            break;
                        }
                    }
                }
            }
            let Some(hend) = header_end else {
                continue;
            };
            let req_line = String::from_utf8_lossy(&buf[..hend])
                .lines()
                .next()
                .unwrap_or("")
                .to_string();
            let parts: Vec<&str> = req_line.split_whitespace().collect();
            if parts.len() < 2 {
                continue;
            }
            let method = parts[0];
            let path = parts[1].to_string();
            let body = buf[hend..buf.len().min(hend + content_len)].to_vec();
            if method == "PUT" {
                store_bg.lock().unwrap().insert(path, body);
                let _ = s.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            } else if method == "GET" {
                if let Some(val) = store_bg.lock().unwrap().get(&path).cloned() {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        val.len()
                    );
                    let _ = s.write_all(hdr.as_bytes());
                    let _ = s.write_all(&val);
                } else {
                    let _ = s.write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                }
            }
        }
    });

    let port = 16944;
    let http_port = 19944;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_obs_s3_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(port, tmp_dir.clone());
    rudis::s3::set_s3_config(
        port,
        Some(rudis::s3::S3Config {
            endpoint: format!("http://{}", s3_addr),
            bucket: "obs-bucket".to_string(),
            region: "us-east-1".to_string(),
            access_key: "test".to_string(),
            secret_key: "test".to_string(),
            prefix: "prod".to_string(),
        }),
    );
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", http_port).parse().unwrap(),
    )
    .expect("bind metrics listener");
    start_test_server(port, 2);

    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", http_port)).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    // 2. Ingest an old trace (span + log) and a fresh trace.
    let old_tid = "deadbeef000000000000000000000099";
    let fresh_tid = "cafe0000000000000000000000000099";
    let old_ns: u64 = 1_600_000_000_000_000_000;
    let now_ns: u64 = 1_800_000_000_000_000_000;

    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: old_tid.to_string(),
            span_id: "old-root".to_string(),
            parent_span_id: String::new(),
            service: "billing".to_string(),
            operation: "POST /charge".to_string(),
            start_ns: old_ns,
            end_ns: old_ns + 42_000_000,
            status: "OK".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );
    rudis::observability::ingest_log_for_port(
        port,
        rudis::observability::LogRecord {
            ts_ns: old_ns + 10_000_000,
            service: "billing".to_string(),
            severity: "WARN".to_string(),
            trace_id: old_tid.to_string(),
            span_id: "old-root".to_string(),
            body: "cold-archived-billing-log".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: fresh_tid.to_string(),
            span_id: "fresh-root".to_string(),
            parent_span_id: String::new(),
            service: "billing".to_string(),
            operation: "GET /health".to_string(),
            start_ns: now_ns - 1_000_000,
            end_ns: now_ns,
            status: "OK".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );

    // 3. Run TTL eviction -> old trace evicted from hot RAM & archived to S3; fresh trace stays hot.
    let (ev_traces, _ev_logs) = rudis::observability::evict_expired_for_port(port, now_ns);
    assert!(ev_traces >= 1, "expected at least 1 expired trace evicted");
    assert!(
        rudis::observability::get_trace_spans(old_tid).is_empty(),
        "old trace should be evicted from hot RAM"
    );
    assert_eq!(rudis::observability::get_trace_spans(fresh_tid).len(), 1);

    // Wait for background S3 uploader to store the archived bundle.
    for _ in 0..40 {
        if !store.lock().unwrap().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        !store.lock().unwrap().is_empty(),
        "expected evicted trace bundle to be archived to mock S3"
    );

    // 4. Transparent S3 cold read via Tempo GET /api/traces/{tid} & 3-in-1 /api/v1/correlate!
    let cold_reads_before =
        rudis::observability::OBS_S3_COLD_READS_TOTAL.load(std::sync::atomic::Ordering::Relaxed);
    let tempo = http_call(http_port, "GET", &format!("/api/traces/{}", old_tid), None);
    assert!(
        tempo.contains("POST /charge"),
        "Tempo S3 cold read failed: {}",
        tempo
    );
    let corr = http_call(
        http_port,
        "GET",
        &format!("/api/v1/correlate?trace_id={}", old_tid),
        None,
    );
    assert!(
        corr.contains("POST /charge"),
        "Correlate S3 cold span missing: {}",
        corr
    );
    assert!(
        corr.contains("cold-archived-billing-log"),
        "Correlate S3 cold log missing: {}",
        corr
    );
    let cold_reads_after =
        rudis::observability::OBS_S3_COLD_READS_TOTAL.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        cold_reads_after >= cold_reads_before + 2,
        "expected S3 cold read counter to increment"
    );

    rudis::s3::set_s3_config(port, None);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
