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
    assert!(r1.starts_with("HTTP/1.1 200"), "OTLP metrics failed: {}", r1);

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
    let ser = http_call(http_port, "GET", "/api/v1/series?match[]=obs_http_reqs", None);
    assert!(ser.contains("\"checkout\""), "series: {}", ser);

    // 6. PromQL `rate()` + `=~` regex + `sum by (service)`
    let rate_q = http_call(
        http_port,
        "GET",
        "/api/v1/query?query=rate(obs_http_reqs%7Bservice%3D~%22check.*%22%7D%5B1m%5D)",
        None,
    );
    assert!(rate_q.contains("\"50\""), "expected rate=50/s, got: {}", rate_q);

    let sum_by = http_call(
        http_port,
        "GET",
        "/api/v1/query?query=sum%20by%20(service)(obs_http_reqs)",
        None,
    );
    assert!(sum_by.contains("\"1500\""), "expected sum=1500, got: {}", sum_by);

    // 7. Grafana Tempo trace lookup + search
    let trace_resp = http_call(http_port, "GET", "/api/traces/trace-checkout-999", None);
    assert!(trace_resp.contains("SELECT payment_db"), "tempo trace: {}", trace_resp);
    let search_resp = http_call(http_port, "GET", "/api/search?service=checkout&minDurationMs=500", None);
    assert!(search_resp.contains("trace-checkout-999"), "tempo search: {}", search_resp);

    // 8. Grafana Loki query_range
    let loki_q = http_call(
        http_port,
        "GET",
        "/loki/api/v1/query_range?query=%7Bservice%3D%22checkout%22%7D%20%7C%3D%20%22exhausted%22",
        None,
    );
    assert!(loki_q.contains("connection pool exhausted"), "loki query: {}", loki_q);

    // 9. Rudis Native 3-in-1 Correlation (`GET /api/v1/correlate?trace_id=...`)
    let corr = http_call(http_port, "GET", "/api/v1/correlate?trace_id=trace-checkout-999", None);
    assert!(corr.contains("HTTP/1.1 200"), "correlate status: {}", corr);
    assert!(corr.contains("SELECT payment_db"), "missing span in correlate: {}", corr);
    assert!(corr.contains("connection pool exhausted"), "missing OTLP log in correlate: {}", corr);
    assert!(corr.contains("retrying checkout after timeout"), "missing Loki log in correlate: {}", corr);
    assert!(corr.contains("obs_http_reqs"), "missing TSDB metric in correlate: {}", corr);
}
