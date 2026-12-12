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
    http_call_json(port, method, path, body)
}

static OBS_E2E_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn test_unified_observability_otlp_loki_tempo_promql_and_correlate() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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

#[test]
fn test_observability_p0_p1_loki_pb_logql_traceql_red_and_grpc() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let port = 16946;
    let http_port = 19946;
    let grpc_port = 19947;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_obs_p0p1_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(port, tmp_dir.clone());
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", http_port).parse().unwrap(),
    )
    .expect("bind metrics");
    rudis::observability::grpc::bind_otlp_grpc_listener(
        port,
        format!("127.0.0.1:{}", grpc_port).parse().unwrap(),
    )
    .expect("bind otlp grpc");
    start_test_server(port, 2);

    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", http_port)).is_ok()
            && TcpStream::connect(format!("127.0.0.1:{}", grpc_port)).is_ok()
        {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    // 1. Loki Snappy Protobuf push (`logproto.PushRequest`)
    let mut ts_pb = Vec::new();
    pb_varint(&mut ts_pb, 1 << 3);
    pb_varint(&mut ts_pb, 1_700_000_200);
    let mut entry1 = Vec::new();
    pb_bytes(&mut entry1, 1, &ts_pb);
    pb_bytes(
        &mut entry1,
        2,
        br#"{"msg":"payment timeout","status":500,"region":"us-east"}"#,
    );
    let mut entry2 = Vec::new();
    pb_bytes(&mut entry2, 1, &ts_pb);
    pb_bytes(&mut entry2, 2, b"msg=ok status=200 region=eu-west");
    let mut stream_pb = Vec::new();
    pb_bytes(
        &mut stream_pb,
        1,
        br#"{service="loki-pb-svc",level="ERROR"}"#,
    );
    pb_bytes(&mut stream_pb, 2, &entry1);
    pb_bytes(&mut stream_pb, 2, &entry2);
    let mut push_pb = Vec::new();
    pb_bytes(&mut push_pb, 1, &stream_pb);
    let snappy_body = snappy_literal_block(&push_pb);

    let mut s = TcpStream::connect(format!("127.0.0.1:{}", http_port)).unwrap();
    let mut req = format!(
        "POST /loki/api/v1/push HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        snappy_body.len()
    )
    .into_bytes();
    req.extend_from_slice(&snappy_body);
    s.write_all(&req).unwrap();
    let mut resp = Vec::new();
    let _ = s.read_to_end(&mut resp);
    assert!(
        String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 204"),
        "Loki PB push failed: {}",
        String::from_utf8_lossy(&resp)
    );

    // 2. LogQL pipeline (`| json | status="500"`) + `count_over_time`
    let q_json = http_call(
        http_port,
        "GET",
        "/loki/api/v1/query_range?query=%7Bservice%3D%22loki-pb-svc%22%7D+%7C%3D+%22timeout%22+%7C+json+%7C+status%3D%22500%22",
        None,
    );
    assert!(
        q_json.contains("payment timeout"),
        "LogQL | json failed: {}",
        q_json
    );
    assert!(
        !q_json.contains("eu-west"),
        "LogQL | json filter leaked non-matching log"
    );

    let q_cnt = http_call(
        http_port,
        "GET",
        "/loki/api/v1/query_range?query=count_over_time(%7Bservice%3D%22loki-pb-svc%22%7D%5B5m%5D)",
        None,
    );
    assert!(
        q_cnt.contains("\"resultType\":\"matrix\""),
        "count_over_time not matrix: {}",
        q_cnt
    );
    assert!(
        q_cnt.contains("2.000000"),
        "count_over_time wrong count: {}",
        q_cnt
    );

    // 3. Ingest parent+child spans across services -> test TraceQL + automatic RED & Service Graph metrics!
    let tid = "11223344556677889900aabbccddeeff";
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: tid.to_string(),
            span_id: "gw-root".to_string(),
            parent_span_id: String::new(),
            service: "gateway".to_string(),
            operation: "POST /order".to_string(),
            start_ns: 1_700_000_200_000_000_000,
            end_ns: 1_700_000_200_600_000_000,
            status: "ERROR".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: tid.to_string(),
            span_id: "pay-child".to_string(),
            parent_span_id: "gw-root".to_string(),
            service: "payments".to_string(),
            operation: "RPC charge".to_string(),
            start_ns: 1_700_000_200_100_000_000,
            end_ns: 1_700_000_200_550_000_000,
            status: "ERROR".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );

    // TraceQL query: `{ resource.service.name = "payments" && duration > 300ms && status = ERROR }`
    let tql = http_call(
        http_port,
        "GET",
        "/api/search?q=%7B+resource.service.name+%3D+%22payments%22+%26%26+duration+%3E+300ms+%26%26+status+%3D+ERROR+%7D",
        None,
    );
    assert!(tql.contains(tid), "TraceQL search missed trace: {}", tql);

    // Automatic RED + Service Graph metrics via PromQL!
    let red_calls = http_call(
        http_port,
        "GET",
        "/api/v1/query?query=traces_spanmetrics_calls_total%7Bservice%3D%22payments%22%7D",
        None,
    );
    assert!(
        red_calls.contains("\"1\""),
        "missing RED calls metric: {}",
        red_calls
    );

    let sg = http_call(
        http_port,
        "GET",
        "/api/v1/query?query=traces_service_graph_request_total%7Bclient%3D%22gateway%22%2Cserver%3D%22payments%22%7D",
        None,
    );
    assert!(
        sg.contains("\"1\""),
        "missing Service Graph edge metric: {}",
        sg
    );

    // 4. OTLP gRPC (`h2c` HTTP/2) TraceService/Export smoke check!
    let grpc_tid: [u8; 16] = [0xfe, 0xed, 0xfa, 0xce, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 7];
    let mut sp = Vec::new();
    pb_bytes(&mut sp, 1, &grpc_tid);
    pb_bytes(&mut sp, 2, &[9, 9, 9, 9, 9, 9, 9, 9]);
    pb_bytes(&mut sp, 5, b"grpc-otlp-span");
    pb_fixed64(&mut sp, 7, 1_700_000_210_000_000_000);
    pb_fixed64(&mut sp, 8, 1_700_000_210_050_000_000);
    let mut ss = Vec::new();
    pb_bytes(&mut ss, 2, &sp);
    let mut rs = Vec::new();
    pb_bytes(&mut rs, 2, &ss);
    let mut export_req = Vec::new();
    pb_bytes(&mut export_req, 1, &rs);

    let mut gs = TcpStream::connect(format!("127.0.0.1:{}", grpc_port)).unwrap();
    gs.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    // HTTP/2 preface + empty SETTINGS
    gs.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").unwrap();
    gs.write_all(&[0, 0, 0, 0x04, 0x00, 0, 0, 0, 0]).unwrap();
    // HEADERS frame on stream 1 with literal `:path: /opentelemetry.proto.collector.trace.v1.TraceService/Export`
    let path_str = b"/opentelemetry.proto.collector.trace.v1.TraceService/Export";
    let mut hpack = vec![0x00, 5];
    hpack.extend_from_slice(b":path");
    hpack.push(path_str.len() as u8);
    hpack.extend_from_slice(path_str);
    let mut hframe = vec![
        ((hpack.len() >> 16) & 0xff) as u8,
        ((hpack.len() >> 8) & 0xff) as u8,
        (hpack.len() & 0xff) as u8,
        0x01,
        0x04, // END_HEADERS
        0,
        0,
        0,
        1, // stream 1
    ];
    hframe.extend_from_slice(&hpack);
    gs.write_all(&hframe).unwrap();
    // DATA frame on stream 1 with END_STREAM + 5-byte gRPC prefix + ExportTraceServiceRequest
    let mut gdata = vec![0u8];
    gdata.extend_from_slice(&(export_req.len() as u32).to_be_bytes());
    gdata.extend_from_slice(&export_req);
    let mut dframe = vec![
        ((gdata.len() >> 16) & 0xff) as u8,
        ((gdata.len() >> 8) & 0xff) as u8,
        (gdata.len() & 0xff) as u8,
        0x00,
        0x01, // END_STREAM
        0,
        0,
        0,
        1,
    ];
    dframe.extend_from_slice(&gdata);
    gs.write_all(&dframe).unwrap();
    // Read until server sends the gRPC trailers (`grpc-status`) for stream 1.
    let mut rbuf = Vec::new();
    let mut tmp = [0u8; 512];
    for _ in 0..10 {
        match gs.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                rbuf.extend_from_slice(&tmp[..n]);
                if rbuf
                    .windows(b"grpc-status".len())
                    .any(|w| w == b"grpc-status")
                {
                    break;
                }
            }
        }
    }
    assert!(
        rbuf.windows(b"grpc-status".len())
            .any(|w| w == b"grpc-status"),
        "expected HTTP/2 gRPC trailers in response ({} bytes)",
        rbuf.len()
    );

    let grpc_tempo = http_call(
        http_port,
        "GET",
        "/api/traces/feedface000000000000000000000007",
        None,
    );
    assert!(
        grpc_tempo.contains("grpc-otlp-span"),
        "OTLP gRPC span not found via Tempo: {}",
        grpc_tempo
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_observability_parquet_export_http_endpoint() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let port = 16948;
    let http_port = 19948;
    let tmp_dir =
        std::env::temp_dir().join(format!("rudis_obs_parquet_e2e_{}", std::process::id()));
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

    // Ingest at least one span and one log so both datasets are non-empty.
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: "parquet-trace-001".to_string(),
            span_id: "parquet-span-001".to_string(),
            parent_span_id: String::new(),
            service: "analytics".to_string(),
            operation: "GET /export".to_string(),
            start_ns: 1_700_000_300_000_000_000,
            end_ns: 1_700_000_300_045_000_000,
            status: "OK".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );
    rudis::observability::ingest_log_for_port(
        port,
        rudis::observability::LogRecord {
            ts_ns: 1_700_000_300_010_000_000,
            service: "analytics".to_string(),
            severity: "INFO".to_string(),
            trace_id: "parquet-trace-001".to_string(),
            span_id: "parquet-span-001".to_string(),
            body: "parquet export smoke log".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );

    let http_get_raw = |path: &str| -> (String, Vec<u8>) {
        let mut s = TcpStream::connect(format!("127.0.0.1:{}", http_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let req = format!(
            "GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            path
        );
        s.write_all(req.as_bytes()).unwrap();
        let mut raw = Vec::new();
        let _ = s.read_to_end(&mut raw);
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("HTTP header separator");
        let hdr = String::from_utf8_lossy(&raw[..split]).to_string();
        let body = raw[split + 4..].to_vec();
        (hdr, body)
    };

    for dataset in ["spans", "logs"] {
        let (hdr, body) = http_get_raw(&format!(
            "/api/v1/export/parquet?dataset={}&limit=100",
            dataset
        ));
        assert!(
            hdr.starts_with("HTTP/1.1 200 OK"),
            "expected 200 for {}: {}",
            dataset,
            hdr
        );
        assert!(
            hdr.contains("Content-Type: application/vnd.apache.parquet"),
            "missing parquet content-type: {}",
            hdr
        );
        assert!(
            hdr.contains(&format!("filename=\"{}.parquet\"", dataset)),
            "missing content-disposition: {}",
            hdr
        );
        assert!(
            body.len() > 16,
            "expected non-empty parquet payload for {}, got {} bytes",
            dataset,
            body.len()
        );
        assert_eq!(&body[0..4], b"PAR1", "missing leading PAR1 for {}", dataset);
        assert_eq!(
            &body[body.len() - 4..],
            b"PAR1",
            "missing trailing PAR1 for {}",
            dataset
        );
    }

    // Produce Kafka records to `events` partition 0 and verify Kafka Parquet export!
    let kafka_key = rudis::kafka::kafka_stream_key("events", 0);
    let raw_batch = rudis::kafka::protocol::encode_record_batch(&[
        rudis::kafka::protocol::KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_300_123,
            key: Some(bytes::Bytes::from_static(b"order-42")),
            value: Some(bytes::Bytes::from_static(b"{\"status\":\"created\"}")),
        },
        rudis::kafka::protocol::KafkaRecord {
            offset: 1,
            timestamp_ms: 1_700_000_300_456,
            key: Some(bytes::Bytes::from_static(b"order-43")),
            value: Some(bytes::Bytes::from_static(b"{\"status\":\"shipped\"}")),
        },
    ]);
    rudis::kafka::log::produce_raw_on_shard(
        port,
        1, // simulate non-zero shard ownership to verify cross-shard HTTP Parquet read!
        &kafka_key,
        bytes::Bytes::from(raw_batch),
        false,
    )
    .expect("produce kafka raw batch");

    let (k_hdr, k_body) =
        http_get_raw("/api/v1/export/parquet?dataset=kafka&topic=events&partition=0&limit=100");
    assert!(
        k_hdr.starts_with("HTTP/1.1 200 OK"),
        "expected 200 for kafka parquet: {}",
        k_hdr
    );
    assert!(
        k_hdr.contains("Content-Type: application/vnd.apache.parquet"),
        "missing parquet content-type for kafka: {}",
        k_hdr
    );
    assert!(
        k_hdr.contains("filename=\"kafka_events_p0.parquet\""),
        "missing kafka content-disposition: {}",
        k_hdr
    );
    assert!(
        k_body.len() > 16,
        "expected non-empty kafka parquet payload, got {} bytes",
        k_body.len()
    );
    assert_eq!(
        &k_body[0..4],
        b"PAR1",
        "missing leading PAR1 for kafka parquet"
    );
    assert_eq!(
        &k_body[k_body.len() - 4..],
        b"PAR1",
        "missing trailing PAR1 for kafka parquet"
    );
    assert!(
        k_body.windows(b"order-42".len()).any(|w| w == b"order-42"),
        "kafka parquet payload missing produced key 'order-42'"
    );
    assert!(
        k_body
            .windows(b"{\"status\":\"shipped\"}".len())
            .any(|w| w == b"{\"status\":\"shipped\"}"),
        "kafka parquet payload missing produced value"
    );

    // Missing `topic` for dataset=kafka must return 400 Bad Request.
    let (missing_topic_hdr, _) = http_get_raw("/api/v1/export/parquet?dataset=kafka");
    assert!(
        missing_topic_hdr.starts_with("HTTP/1.1 400"),
        "expected 400 when topic is omitted for dataset=kafka: {}",
        missing_topic_hdr
    );

    // Unknown dataset must return 400 Bad Request.
    let (bad_hdr, _) = http_get_raw("/api/v1/export/parquet?dataset=unknown");
    assert!(
        bad_hdr.starts_with("HTTP/1.1 400"),
        "expected 400 for unknown dataset: {}",
        bad_hdr
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_observability_auto_parquet_log_tiering_and_transparent_hybrid_query() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let port = 16950;
    let http_port = 19950;
    let tmp_dir = std::env::temp_dir().join(format!(
        "rudis_obs_auto_parquet_tier_e2e_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let parquet_dir = tmp_dir.join("cold_parquet");
    std::fs::create_dir_all(&parquet_dir).unwrap();

    struct RestoreGuard {
        port: u16,
        tmp_dir: std::path::PathBuf,
    }
    impl Drop for RestoreGuard {
        fn drop(&mut self) {
            rudis::observability::set_obs_max_logs_per_shard(0);
            rudis::observability::set_obs_parquet_dir(self.port, None);
            rudis::observability::clear_cold_log_segments();
            let _ = std::fs::remove_dir_all(&self.tmp_dir);
        }
    }
    let _restore = RestoreGuard {
        port,
        tmp_dir: tmp_dir.clone(),
    };

    rudis::observability::clear_cold_log_segments();
    rudis::observability::set_obs_max_logs_per_shard(64);
    rudis::observability::set_obs_parquet_dir(port, Some(parquet_dir.clone()));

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

    // Ingest 250 logs across services: 192 on `tier-alpha` (evicting exactly 128 to trigger
    // automatic background Parquet flush, leaving 64 hot in RAM) and 58 on `tier-beta`.
    let base_ts_ns: u64 = 1_760_000_000_000_000_000;
    for i in 0..192u64 {
        rudis::observability::ingest_log_for_port(
            port,
            rudis::observability::LogRecord {
                ts_ns: base_ts_ns + i * 1_000_000,
                service: "tier-alpha".to_string(),
                severity: if i % 20 == 0 {
                    "ERROR".to_string()
                } else {
                    "INFO".to_string()
                },
                trace_id: String::new(),
                span_id: String::new(),
                body: format!("alpha_log_seq_{:03} tokalpha{:03} status=ok", i, i),
                attrs: std::collections::BTreeMap::new(),
            },
        );
    }
    for i in 0..58u64 {
        rudis::observability::ingest_log_for_port(
            port,
            rudis::observability::LogRecord {
                ts_ns: base_ts_ns + (192 + i) * 1_000_000,
                service: "tier-beta".to_string(),
                severity: "INFO".to_string(),
                trace_id: String::new(),
                span_id: String::new(),
                body: format!("beta_log_seq_{:03} tokbeta{:03} status=ok", i, i),
                attrs: std::collections::BTreeMap::new(),
            },
        );
    }

    // Wait for automatic background flush to write >= 1 compressed `.parquet` segment to disk.
    let mut parquet_files = Vec::new();
    for _ in 0..40 {
        if let Ok(rd) = std::fs::read_dir(&parquet_dir) {
            parquet_files = rd
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("parquet"))
                .collect();
        }
        if !parquet_files.is_empty()
            && !rudis::observability::cold_log_segments_snapshot().is_empty()
        {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        !parquet_files.is_empty(),
        "expected automatic background flush to create .parquet file(s) in {:?}",
        parquet_dir
    );

    // Verify flushed Parquet file is valid GZIP Parquet and decodes cleanly.
    let seg_raw = std::fs::read(&parquet_files[0]).expect("read flushed parquet file");
    assert_eq!(&seg_raw[0..4], b"PAR1");
    assert_eq!(&seg_raw[seg_raw.len() - 4..], b"PAR1");
    let seg_logs =
        rudis::parquet_export::read_logs_from_parquet(&seg_raw).expect("decode flushed parquet");
    assert!(
        seg_logs.len() >= 128,
        "expected flushed parquet segment to have >= 128 rows, got {}",
        seg_logs.len()
    );

    // Verify hot RAM only retains the latest subset for `tier-alpha` (<= 64).
    let segs = rudis::observability::cold_log_segments_snapshot();
    assert!(
        !segs.is_empty(),
        "cold_log_segments manifest should be populated"
    );
    let cold_max_ts = segs.iter().map(|s| s.max_ts_ns).max().unwrap_or(0);
    let hot_reads_before = rudis::observability::OBS_COLD_PARQUET_READS_TOTAL
        .load(std::sync::atomic::Ordering::Relaxed);
    let hot_only = rudis::observability::query_logs_for_port(
        port,
        &[("service".to_string(), "tier-alpha".to_string(), false)],
        None,
        cold_max_ts + 1,
        u64::MAX,
        500,
    );
    assert_eq!(
        rudis::observability::OBS_COLD_PARQUET_READS_TOTAL
            .load(std::sync::atomic::Ordering::Relaxed),
        hot_reads_before,
        "hot-only time range should open zero cold Parquet files"
    );
    assert!(
        hot_only.len() <= 64 && !hot_only.is_empty(),
        "expected hot RAM to keep only latest <= 64 tier-alpha logs, got {}",
        hot_only.len()
    );

    // 1. Standard Loki query_range for an EVICTED COLD log token (`tokalpha000`)!
    let cold_q = http_call(
        http_port,
        "GET",
        "/loki/api/v1/query_range?query=%7Bservice%3D%22tier-alpha%22%7D%20%7C%3D%20%22tokalpha000%22",
        None,
    );
    assert!(
        cold_q.starts_with("HTTP/1.1 200"),
        "cold Loki query failed: {}",
        cold_q
    );
    assert!(
        cold_q.contains("alpha_log_seq_000"),
        "expected evicted cold log 'alpha_log_seq_000' via transparent hybrid query: {}",
        cold_q
    );

    // 2. Standard Loki query_range for a RECENT HOT log token (`tokalpha191`)!
    let hot_q = http_call(
        http_port,
        "GET",
        "/loki/api/v1/query_range?query=%7Bservice%3D%22tier-alpha%22%7D%20%7C%3D%20%22tokalpha191%22",
        None,
    );
    assert!(
        hot_q.starts_with("HTTP/1.1 200"),
        "hot Loki query failed: {}",
        hot_q
    );
    assert!(
        hot_q.contains("alpha_log_seq_191"),
        "expected recent hot log 'alpha_log_seq_191' via Loki query: {}",
        hot_q
    );

    // 3. Verify optional `?compress=gzip` on `/api/v1/export/parquet?dataset=logs`.
    let mut s = TcpStream::connect(format!("127.0.0.1:{}", http_port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(
        b"GET /api/v1/export/parquet?dataset=logs&compress=gzip&limit=50 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .unwrap();
    let mut raw = Vec::new();
    let _ = s.read_to_end(&mut raw);
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP header separator");
    let hdr = String::from_utf8_lossy(&raw[..split]);
    let body = &raw[split + 4..];
    assert!(
        hdr.starts_with("HTTP/1.1 200 OK"),
        "gzip parquet export failed: {}",
        hdr
    );
    let exported = rudis::parquet_export::read_logs_from_parquet(body)
        .expect("decode gzip parquet HTTP export");
    assert!(
        !exported.is_empty(),
        "expected non-empty decoded logs from ?compress=gzip export"
    );
}

#[test]
fn test_observability_tail_based_sampling_and_health_summary_e2e() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let port = 16952;
    let http_port = 19952;

    struct SamplingRestore;
    impl Drop for SamplingRestore {
        fn drop(&mut self) {
            rudis::observability::set_obs_tail_sample_rate_pct(100);
            rudis::observability::set_obs_tail_slow_threshold_ms(500);
        }
    }
    let _restore = SamplingRestore;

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

    // 1. Configure tail sampling to 10% rate, 500ms slow threshold.
    rudis::observability::set_obs_tail_sample_rate_pct(10);
    rudis::observability::set_obs_tail_slow_threshold_ms(500);

    // 2. Ingest 100 fast OK traces, 1 ERROR trace, and 1 slow trace (750ms).
    let base_ns: u64 = 1_780_000_000_000_000_000;
    for i in 0..100usize {
        rudis::observability::ingest_span_for_port(
            port,
            rudis::observability::SpanRecord {
                trace_id: format!("e2e-tail-fast-{:04}", i),
                span_id: "root".to_string(),
                parent_span_id: String::new(),
                service: "tail-e2e".to_string(),
                operation: "GET /ping".to_string(),
                start_ns: base_ns,
                end_ns: base_ns + 15_000_000, // 15ms
                status: "OK".to_string(),
                attrs: std::collections::BTreeMap::new(),
            },
        );
    }
    let err_tid = "e2e-tail-error-trace";
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: err_tid.to_string(),
            span_id: "root".to_string(),
            parent_span_id: String::new(),
            service: "tail-e2e".to_string(),
            operation: "POST /pay".to_string(),
            start_ns: base_ns,
            end_ns: base_ns + 20_000_000,
            status: "ERROR".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );
    let slow_tid = "e2e-tail-slow-trace";
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: slow_tid.to_string(),
            span_id: "root".to_string(),
            parent_span_id: String::new(),
            service: "tail-e2e".to_string(),
            operation: "GET /report".to_string(),
            start_ns: base_ns,
            end_ns: base_ns + 750_000_000, // 750ms >= 500ms
            status: "OK".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );

    // 3. Apply tail-based sampling (as triggered on GC tick / flush).
    let (_kept, dropped) = rudis::observability::apply_tail_sampling_for_port(port);
    assert!(
        dropped >= 70,
        "expected ~90% of 100 fast traces dropped, got {}",
        dropped
    );

    // ERROR and slow traces MUST still be queryable via Tempo `/api/traces/{id}`.
    let err_tempo = http_call(http_port, "GET", &format!("/api/traces/{}", err_tid), None);
    assert!(
        err_tempo.starts_with("HTTP/1.1 200") && err_tempo.contains("POST /pay"),
        "ERROR trace missing after tail sampling: {}",
        err_tempo
    );
    let slow_tempo = http_call(http_port, "GET", &format!("/api/traces/{}", slow_tid), None);
    assert!(
        slow_tempo.starts_with("HTTP/1.1 200") && slow_tempo.contains("GET /report"),
        "slow trace missing after tail sampling: {}",
        slow_tempo
    );

    // Count how many of the 100 fast traces survived (should be ~10%, i.e., <= 30).
    let survived_fast = (0..100usize)
        .filter(|i| {
            !rudis::observability::get_trace_spans(&format!("e2e-tail-fast-{:04}", i)).is_empty()
        })
        .count();
    assert!(
        survived_fast <= 30,
        "expected ~10% of 100 fast traces kept, got {}",
        survived_fast
    );

    // 4. Verify `obs_health_summary_for_port` returns accurate diagnostic counts.
    let health_json = rudis::observability::obs_health_summary_for_port(port);
    assert_eq!(health_json["tail_sample_rate_pct"].as_u64(), Some(10));
    assert!(health_json["tail_sampled_dropped"].as_u64().unwrap_or(0) >= 70);
    assert!(health_json["recent_error_traces"].as_u64().unwrap_or(0) >= 1);
    assert!(health_json["traces_in_ram"].as_u64().unwrap_or(0) >= 2);
}

#[test]
fn test_observability_traces_cold_parquet_bloom_pruning_and_hybrid_lookup_e2e() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let port = 16954;
    let http_port = 19954;
    let tmp_dir =
        std::env::temp_dir().join(format!("rudis_obs_cold_traces_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let parquet_dir = tmp_dir.join("cold_spans_parquet");
    std::fs::create_dir_all(&parquet_dir).unwrap();

    struct TraceColdRestore {
        port: u16,
        tmp_dir: std::path::PathBuf,
    }
    impl Drop for TraceColdRestore {
        fn drop(&mut self) {
            rudis::observability::set_obs_max_traces_per_shard(0);
            rudis::observability::set_obs_parquet_dir(self.port, None);
            rudis::observability::clear_cold_span_segments();
            let _ = std::fs::remove_dir_all(&self.tmp_dir);
        }
    }
    let _restore = TraceColdRestore {
        port,
        tmp_dir: tmp_dir.clone(),
    };

    rudis::observability::clear_cold_span_segments();
    rudis::observability::set_obs_max_traces_per_shard(2);
    rudis::observability::set_obs_parquet_dir(port, Some(parquet_dir.clone()));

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

    // Ingest 220 distinct traces so >= 128 spans are evicted and automatically flushed to
    // GZIP-compressed Parquet in the background.
    let base_ns: u64 = 1_785_000_000_000_000_000;
    for i in 0..220u64 {
        rudis::observability::ingest_span_for_port(
            port,
            rudis::observability::SpanRecord {
                trace_id: format!("e2e-cold-trace-{:04}", i),
                span_id: format!("root-span-{:04}", i),
                parent_span_id: String::new(),
                service: "cold-checkout".to_string(),
                operation: format!("POST /cold-order/{}", i),
                start_ns: base_ns + i * 1_000_000,
                end_ns: base_ns + i * 1_000_000 + 30_000_000,
                status: "OK".to_string(),
                attrs: std::collections::BTreeMap::new(),
            },
        );
    }

    // Wait for background auto-flush (or flush any remaining buffered spans).
    for _ in 0..40 {
        if !rudis::observability::cold_span_segments_snapshot().is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let _ = rudis::observability::flush_cold_spans_to_parquet_for_port(port);

    let segs = rudis::observability::cold_span_segments_snapshot();
    assert!(
        !segs.is_empty(),
        "expected >= 1 cold span Parquet segment on disk"
    );
    let first_seg = &segs[0];
    assert!(first_seg.path.exists());
    let raw = std::fs::read(&first_seg.path).expect("read cold span parquet");
    assert_eq!(&raw[0..4], b"PAR1");
    assert_eq!(&raw[raw.len() - 4..], b"PAR1");
    let decoded = rudis::parquet_export::read_spans_from_parquet(&raw)
        .expect("decode cold span gzip parquet");
    assert!(!decoded.is_empty());
    let evicted_tid = decoded[0].trace_id.clone();
    let evicted_op = decoded[0].operation.clone();

    // 1. Bloom filter pruning: querying an absent trace_id via Tempo opens ZERO cold span files.
    let reads_before = rudis::observability::OBS_COLD_SPAN_PARQUET_READS_TOTAL
        .load(std::sync::atomic::Ordering::Relaxed);
    let pruned_before = rudis::observability::OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL
        .load(std::sync::atomic::Ordering::Relaxed);
    let absent_resp = http_call(
        http_port,
        "GET",
        "/api/traces/e2e-definitely-absent-trace-999999",
        None,
    );
    assert!(
        absent_resp.starts_with("HTTP/1.1 404"),
        "expected 404 for absent trace: {}",
        absent_resp
    );
    assert_eq!(
        rudis::observability::OBS_COLD_SPAN_PARQUET_READS_TOTAL
            .load(std::sync::atomic::Ordering::Relaxed),
        reads_before,
        "absent trace_id should be pruned by 512-bit trace_id_bloom"
    );
    assert!(
        rudis::observability::OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL
            .load(std::sync::atomic::Ordering::Relaxed)
            > pruned_before,
        "expected cold_span_bloom_pruned counter to increment"
    );

    // 2. Hybrid trace lookup: add a NEW hot child span for `evicted_tid` and query Tempo!
    rudis::observability::ingest_span_for_port(
        port,
        rudis::observability::SpanRecord {
            trace_id: evicted_tid.clone(),
            span_id: "hybrid-hot-child-span".to_string(),
            parent_span_id: decoded[0].span_id.clone(),
            service: "cold-checkout".to_string(),
            operation: "SELECT hot_overlay".to_string(),
            start_ns: decoded[0].start_ns + 5_000_000,
            end_ns: decoded[0].end_ns - 5_000_000,
            status: "OK".to_string(),
            attrs: std::collections::BTreeMap::new(),
        },
    );
    let hybrid_tempo = http_call(
        http_port,
        "GET",
        &format!("/api/traces/{}", evicted_tid),
        None,
    );
    assert!(
        hybrid_tempo.starts_with("HTTP/1.1 200"),
        "Tempo hybrid trace lookup failed: {}",
        hybrid_tempo
    );
    assert!(
        hybrid_tempo.contains(&evicted_op),
        "missing cold Parquet span '{}' in hybrid Tempo response: {}",
        evicted_op,
        hybrid_tempo
    );
    assert!(
        hybrid_tempo.contains("SELECT hot_overlay"),
        "missing hot RAM span in hybrid Tempo response: {}",
        hybrid_tempo
    );

    // 3. Health summary reports cold_span_segments, cold_span_bytes, cold_span_bloom_pruned.
    let summary = rudis::observability::obs_health_summary_for_port(port);
    assert!(summary["cold_span_segments"].as_u64().unwrap_or(0) >= 1);
    assert!(summary["cold_span_bytes"].as_u64().unwrap_or(0) > 0);
    assert!(summary["cold_span_bloom_pruned"].as_u64().unwrap_or(0) >= 1);
}

#[test]
fn test_tsdb_cold_parquet_flush_bloom_pruning_and_hybrid_ts_range_e2e() {
    let _obs_guard = OBS_E2E_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let port = 16956;
    let http_port = 19956;
    let tmp_dir =
        std::env::temp_dir().join(format!("rudis_ts_cold_parquet_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let parquet_dir = tmp_dir.join("cold_ts_parquet");
    std::fs::create_dir_all(&parquet_dir).unwrap();

    struct TsColdE2eRestore {
        port: u16,
        tmp_dir: std::path::PathBuf,
    }
    impl Drop for TsColdE2eRestore {
        fn drop(&mut self) {
            rudis::timeseries::set_ts_parquet_dir(self.port, None);
            rudis::timeseries::clear_cold_ts_segments();
            let _ = std::fs::remove_dir_all(&self.tmp_dir);
        }
    }
    let _restore = TsColdE2eRestore {
        port,
        tmp_dir: tmp_dir.clone(),
    };

    rudis::timeseries::clear_cold_ts_segments();
    rudis::timeseries::set_ts_parquet_dir(port, Some(parquet_dir.clone()));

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

    let series_key = "e2e_cold_ts:latency_ms";
    let base_ms: u64 = 1_790_000_000_000;
    // Isolate from samples left in the shared global TSDB by earlier E2E tests in this binary.
    let _ = rudis::timeseries::flush_cold_samples_before(port, base_ms);
    rudis::timeseries::clear_cold_ts_segments();
    let mut labels = std::collections::BTreeMap::new();
    labels.insert("__name__".to_string(), "e2e_cold_latency_ms".to_string());
    labels.insert("service".to_string(), "cold-metrics-svc".to_string());

    // Ingest 20 samples spaced 1s apart.
    for i in 0..20u64 {
        rudis::timeseries::try_ingest_labeled_sample(
            port,
            series_key,
            base_ms + i * 1_000,
            100.0 + (i as f64),
            0,
            &labels,
        )
        .unwrap();
    }

    // Flush the first 10 samples (< base_ms + 10_000) to a cold GZIP Parquet segment.
    let seg = rudis::timeseries::flush_cold_samples_before(port, base_ms + 10_000)
        .expect("expected TSDB cold flush to produce a Parquet segment");
    assert!(seg.path.exists());
    assert!(seg.sample_count >= 10);
    let raw = std::fs::read(&seg.path).expect("read cold ts parquet");
    assert_eq!(&raw[0..4], b"PAR1");
    assert_eq!(&raw[raw.len() - 4..], b"PAR1");
    let decoded = rudis::parquet_export::read_ts_samples_from_parquet(&raw)
        .expect("decode cold ts gzip parquet");
    assert!(decoded.iter().any(|s| s.series_key == series_key));

    // 1. Bloom pruning on an absent series opens ZERO cold Parquet files.
    let reads_before =
        rudis::timeseries::TS_COLD_PARQUET_READS_TOTAL.load(std::sync::atomic::Ordering::Relaxed);
    let pruned_before = rudis::timeseries::TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        rudis::timeseries::range_query("e2e_absent_ts_series_xyz", 0, u64::MAX, None, None, false)
            .is_none()
    );
    assert_eq!(
        rudis::timeseries::TS_COLD_PARQUET_READS_TOTAL.load(std::sync::atomic::Ordering::Relaxed),
        reads_before,
        "absent series should be pruned by 512-bit series_bloom"
    );
    assert!(
        rudis::timeseries::TS_COLD_PARQUET_BLOOM_PRUNED_TOTAL
            .load(std::sync::atomic::Ordering::Relaxed)
            > pruned_before
    );

    // 2. Hybrid `TS.RANGE` over RESP merges all 10 cold Parquet + 10 hot RAM samples in order!
    let mut out = Vec::new();
    rudis::timeseries::run_for_port(
        port,
        "TS.RANGE",
        &[
            bytes::Bytes::from(series_key.as_bytes().to_vec()),
            bytes::Bytes::from(base_ms.to_string().into_bytes()),
            bytes::Bytes::from((base_ms + 19_000).to_string().into_bytes()),
        ],
        &mut out,
    );
    let resp = String::from_utf8(out).unwrap();
    assert!(
        resp.starts_with("*20\r\n"),
        "expected 20 merged cold+hot samples from TS.RANGE, got: {}",
        resp
    );
    assert!(resp.contains(&format!(":{}\r\n", base_ms)));
    assert!(resp.contains(&format!(":{}\r\n", base_ms + 19_000)));

    // 3. Hybrid PromQL `/api/v1/query_range` also transparently merges cold + hot samples!
    let prom_q = http_call(
        http_port,
        "GET",
        &format!(
            "/api/v1/query_range?query=e2e_cold_latency_ms&start={}&end={}&step=1",
            base_ms / 1000,
            (base_ms + 19_000) / 1000
        ),
        None,
    );
    assert!(
        prom_q.starts_with("HTTP/1.1 200"),
        "PromQL hybrid query_range failed: {}",
        prom_q
    );
    assert!(
        prom_q.contains("\"100\"") && prom_q.contains("\"119\""),
        "PromQL hybrid query_range missing cold or hot boundary values: {}",
        prom_q
    );
}
