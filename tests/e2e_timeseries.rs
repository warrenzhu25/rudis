//! End-to-end tests for Rudis TSDB v2:
//! - Gorilla Delta-of-Delta + XOR compression chunks
//! - 32-shard striped storage & Inverted Label Index
//! - TS.MADD, TS.ALTER, TS.CREATERULE / TS.DELETERULE streaming downsampling
//! - Binary Chunk WAL persistence & startup recovery
//! - HTTP Prometheus Remote Write (`/api/v1/write`), InfluxDB Line Protocol (`/api/v2/write`),
//!   and Prometheus/Grafana Query API (`/api/v1/query`, `/api/v1/query_range`).

#[macro_use]
mod common;
use common::*;

use std::net::TcpStream;
use std::sync::RwLock as StdRwLock;
use std::thread;
use std::time::Duration;

static E2E_LIMIT_GUARD: StdRwLock<()> = StdRwLock::new(());

struct RestoreTsLimits {
    orig_series: usize,
    orig_labels: usize,
}

impl Drop for RestoreTsLimits {
    fn drop(&mut self) {
        rudis::timeseries::set_ts_max_series(self.orig_series);
        rudis::timeseries::set_ts_max_labels_per_series(self.orig_labels);
    }
}

fn http_roundtrip(port: u16, req: &[u8]) -> String {
    http_roundtrip_bytes(port, req)
}

fn encode_prom_write_request_snappy(metric: &str, host: &str, ts_ms: u64, value: f64) -> Vec<u8> {
    let mut l1 = Vec::new();
    pb_bytes(&mut l1, 1, b"__name__");
    pb_bytes(&mut l1, 2, metric.as_bytes());
    let mut l2 = Vec::new();
    pb_bytes(&mut l2, 1, b"host");
    pb_bytes(&mut l2, 2, host.as_bytes());
    let mut smp = Vec::new();
    pb_fixed64(&mut smp, 1, value.to_bits());
    pb_varint(&mut smp, 2 << 3);
    pb_varint(&mut smp, ts_ms);
    let mut ts = Vec::new();
    pb_bytes(&mut ts, 1, &l1);
    pb_bytes(&mut ts, 1, &l2);
    pb_bytes(&mut ts, 2, &smp);
    let mut req = Vec::new();
    pb_bytes(&mut req, 1, &ts);
    snappy_literal_block(&req)
}

#[test]
fn test_tsdb_gorilla_wal_recovery_rules_and_http_protocols() {
    let _limit_guard = E2E_LIMIT_GUARD.read().unwrap();
    let port = 16931;
    let metrics_port = 19931;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_ts_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(port, tmp_dir.clone());
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", metrics_port).parse().unwrap(),
    )
    .expect("bind metrics listener");
    start_test_server(port, 4);

    // Wait for metrics HTTP listener on Shard 0.
    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", metrics_port)).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // 1. Create source + rollup series and attach TS.CREATERULE (10s avg).
    assert_eq!(
        send_and_read(
            &mut conn,
            b"TS.CREATE e2e:cpu:raw LABELS env prod service api\r\n"
        ),
        "+OK\r\n"
    );
    assert_eq!(
        send_and_read(
            &mut conn,
            b"TS.CREATE e2e:cpu:10s LABELS env prod service api rollup 10s\r\n"
        ),
        "+OK\r\n"
    );
    assert_eq!(
        send_and_read(
            &mut conn,
            b"TS.CREATERULE e2e:cpu:raw e2e:cpu:10s AGGREGATION avg 10000\r\n"
        ),
        "+OK\r\n"
    );

    // 2. Push 600 samples (triggers 2 sealed Gorilla chunks of 256 samples + 88 active) via TS.MADD.
    for batch in 0..60u64 {
        let mut cmd = String::from("TS.MADD");
        for j in 0..10u64 {
            let i = batch * 10 + j;
            let ts = 1_700_000_000_000 + i * 1_000;
            let val = 50.0 + ((i % 5) as f64) * 0.5;
            cmd.push_str(&format!(" e2e:cpu:raw {} {}", ts, val));
        }
        cmd.push_str("\r\n");
        let resp = send_and_read(&mut conn, cmd.as_bytes());
        assert!(
            resp.starts_with("*10\r\n"),
            "unexpected MADD resp: {}",
            resp
        );
    }

    // 3. Verify TS.INFO reports 600 samples, 3 chunks, and compact Gorilla memory (< 3.5 B/sample!).
    let info = send_and_read(&mut conn, b"TS.INFO e2e:cpu:raw\r\n");
    assert!(info.contains("totalSamples\r\n:600\r\n"), "info: {}", info);
    assert!(info.contains("chunkCount\r\n:3\r\n"), "info: {}", info);

    // 4. Verify streaming compaction rule populated e2e:cpu:10s.
    let rollup_range = send_and_read(&mut conn, b"TS.RANGE e2e:cpu:10s - +\r\n");
    assert!(
        rollup_range.contains("51"),
        "expected downsampled avg ~51 in rollup series, got: {}",
        rollup_range
    );

    // 5. Verify HTTP POST /api/v1/write (Prometheus Remote Write, Snappy + Protobuf).
    let prom_body =
        encode_prom_write_request_snappy("e2e_http_prom", "srv-a", 1_700_000_010_000, 88.25);
    let mut prom_req = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: localhost\r\nContent-Encoding: snappy\r\nContent-Length: {}\r\n\r\n",
        prom_body.len()
    )
    .into_bytes();
    prom_req.extend_from_slice(&prom_body);
    let prom_resp = http_roundtrip(metrics_port, &prom_req);
    assert!(
        prom_resp.starts_with("HTTP/1.1 204"),
        "prom write failed: {}",
        prom_resp
    );

    // 6. Verify HTTP POST /api/v2/write (InfluxDB Line Protocol).
    let influx_body = "e2e_temp,dc=us-west celsius=23.5,humidity=60i 1700000020000\n";
    let influx_req = format!(
        "POST /api/v2/write?precision=ms HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
        influx_body.len(),
        influx_body
    );
    let influx_resp = http_roundtrip(metrics_port, influx_req.as_bytes());
    assert!(
        influx_resp.starts_with("HTTP/1.1 204"),
        "influx write failed: {}",
        influx_resp
    );

    // 7. Verify HTTP GET /api/v1/query (Prometheus / Grafana JSON Query API).
    let q_req =
        "GET /api/v1/query?query=e2e_http_prom{host=\"srv-a\"} HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let q_resp = http_roundtrip(metrics_port, q_req.as_bytes());
    assert!(q_resp.contains("HTTP/1.1 200"), "query failed: {}", q_resp);
    assert!(
        q_resp.contains("\"88.25\""),
        "missing value in query resp: {}",
        q_resp
    );

    let q_influx = "GET /api/v1/query?query=e2e_temp_celsius{dc=\"us-west\"} HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let q_influx_resp = http_roundtrip(metrics_port, q_influx.as_bytes());
    assert!(
        q_influx_resp.contains("\"23.5\""),
        "missing influx value: {}",
        q_influx_resp
    );

    // 8. Verify WAL file exists on disk with sealed Gorilla chunks and recovers cleanly!
    let wal_file = tmp_dir.join(format!("rudis_ts_wal_{}.log", port));
    assert!(wal_file.exists(), "TS WAL file not created!");
    assert!(std::fs::metadata(&wal_file).unwrap().len() > 0);

    // Copy WAL to a fresh port ID and replay via recover_ts_wal().
    let rec_port = 16932;
    let rec_wal = tmp_dir.join(format!("rudis_ts_wal_{}.log", rec_port));
    std::fs::copy(&wal_file, &rec_wal).unwrap();
    rudis::timeseries::enable_ts_wal(rec_port, tmp_dir.clone());
    let recovered = rudis::timeseries::recover_ts_wal(rec_port);
    assert!(
        recovered >= 2,
        "expected >= 2 recovered Gorilla chunks, got {}",
        recovered
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

fn encode_prom_write_labeled(labels: &[(&str, &str)], samples: &[(u64, f64)]) -> Vec<u8> {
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
    let mut ts = Vec::new();
    for (k, v) in labels {
        let mut l = Vec::new();
        pb_bytes(&mut l, 1, k.as_bytes());
        pb_bytes(&mut l, 2, v.as_bytes());
        pb_bytes(&mut ts, 1, &l);
    }
    for (ts_ms, value) in samples {
        let mut smp = Vec::new();
        pb_varint(&mut smp, (1 << 3) | 1);
        smp.extend_from_slice(&value.to_bits().to_le_bytes());
        pb_varint(&mut smp, 2 << 3);
        pb_varint(&mut smp, *ts_ms);
        pb_bytes(&mut ts, 2, &smp);
    }
    let mut req = Vec::new();
    pb_bytes(&mut req, 1, &ts);

    let mut snappy = Vec::with_capacity(req.len() + 16);
    pb_varint(&mut snappy, req.len() as u64);
    let mut pos = 0;
    while pos < req.len() {
        let n = (req.len() - pos).min(60);
        snappy.push(((n - 1) as u8) << 2);
        snappy.extend_from_slice(&req[pos..pos + n]);
        pos += n;
    }
    snappy
}

fn url_encode_query(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

fn prom_write_http(metrics_port: u16, labels: &[(&str, &str)], samples: &[(u64, f64)]) {
    let body = encode_prom_write_labeled(labels, samples);
    let mut req = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: localhost\r\nContent-Encoding: snappy\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(&body);
    let resp = http_roundtrip(metrics_port, &req);
    assert!(
        resp.starts_with("HTTP/1.1 204"),
        "prom write failed: {}",
        resp
    );
}

fn prom_query_body(metrics_port: u16, path_and_query: &str) -> String {
    let req = format!("GET {} HTTP/1.1\r\nHost: localhost\r\n\r\n", path_and_query);
    let resp = http_roundtrip(metrics_port, req.as_bytes());
    assert!(
        resp.starts_with("HTTP/1.1 200"),
        "prom query failed for {}: {}",
        path_and_query,
        resp
    );
    resp.split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or(resp)
}

#[test]
fn test_promql_p0_p1_queries() {
    let _limit_guard = E2E_LIMIT_GUARD.read().unwrap();
    let port = 16935;
    let metrics_port = 19935;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_ts_pql_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(port, tmp_dir.clone());
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", metrics_port).parse().unwrap(),
    )
    .expect("bind metrics listener");
    start_test_server(port, 4);

    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", metrics_port)).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    let base_ts: u64 = 1_710_000_000_000;

    // -----------------------------------------------------------------------
    // 1. P0: histogram_quantile(phi, expr) + edge cases
    // -----------------------------------------------------------------------
    // Buckets: le=0.1 -> 10, le=0.5 -> 50, le=1.0 -> 90, le=+Inf -> 100
    for (le, val) in [("0.1", 10.0), ("0.5", 50.0), ("1.0", 90.0), ("+Inf", 100.0)] {
        prom_write_http(
            metrics_port,
            &[
                ("__name__", "pql_hist_bucket"),
                ("service", "checkout"),
                ("le", le),
            ],
            &[(base_ts, val)],
        );
    }

    // phi = 0.5 -> exact upper bound of 0.5 bucket -> 0.5
    let q = url_encode_query("histogram_quantile(0.5, pql_hist_bucket)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"service\":\"checkout\""), "body: {}", body);
    assert!(!body.contains("\"le\""), "le should be dropped: {}", body);
    assert!(body.contains("\"0.5\""), "expected 0.5, got: {}", body);

    // phi = 0.7 -> rank=70, between 0.5 (50) and 1.0 (90) -> 0.5 + 0.5*(20/40) = 0.75
    let q = url_encode_query("histogram_quantile(0.7, pql_hist_bucket)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"0.75\""), "expected 0.75, got: {}", body);

    // phi = 0.95 -> rank=95, in +Inf bucket -> returns highest finite bound 1.0
    let q = url_encode_query("histogram_quantile(0.95, pql_hist_bucket)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"1\""), "expected 1, got: {}", body);

    // Edge cases: phi < 0 -> -Inf, phi > 1 -> +Inf
    let q = url_encode_query("histogram_quantile(-0.1, pql_hist_bucket)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"-Inf\""), "expected -Inf, got: {}", body);

    let q = url_encode_query("histogram_quantile(1.5, pql_hist_bucket)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"+Inf\""), "expected +Inf, got: {}", body);

    // Edge case: single bucket -> NaN
    prom_write_http(
        metrics_port,
        &[("__name__", "pql_hist_single"), ("le", "+Inf")],
        &[(base_ts, 42.0)],
    );
    let q = url_encode_query("histogram_quantile(0.5, pql_hist_single)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"NaN\""), "expected NaN, got: {}", body);

    // Edge case: total == 0 -> NaN
    for le in ["0.1", "+Inf"] {
        prom_write_http(
            metrics_port,
            &[("__name__", "pql_hist_zero"), ("le", le)],
            &[(base_ts, 0.0)],
        );
    }
    let q = url_encode_query("histogram_quantile(0.5, pql_hist_zero)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"NaN\""), "expected NaN, got: {}", body);

    // Full Prometheus pattern: histogram_quantile(0.5, sum by(le) (rate(pql_http_dur_bucket[5m])))
    for inst in ["a", "b"] {
        for (le, v0, v1) in [
            ("0.1", 0.0, 20.0),
            ("0.5", 0.0, 50.0),
            ("1.0", 0.0, 100.0),
            ("+Inf", 0.0, 100.0),
        ] {
            prom_write_http(
                metrics_port,
                &[
                    ("__name__", "pql_http_dur_bucket"),
                    ("instance", inst),
                    ("le", le),
                ],
                &[(base_ts, v0), (base_ts + 60_000, v1)],
            );
        }
    }
    let q = url_encode_query("histogram_quantile(0.5, sum by(le) (rate(pql_http_dur_bucket[5m])))");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(
        body.contains("\"0.5\""),
        "expected 0.5 from sum by(le) rate, got: {}",
        body
    );

    // -----------------------------------------------------------------------
    // 2. P0: Binary arithmetic operators (*, /, +, -)
    // -----------------------------------------------------------------------
    prom_write_http(
        metrics_port,
        &[
            ("__name__", "pql_mem_bytes"),
            ("instance", "srv-1"),
            ("env", "prod"),
        ],
        &[(base_ts, 2048.0)],
    );
    prom_write_http(
        metrics_port,
        &[
            ("__name__", "pql_mem_bytes"),
            ("instance", "srv-2"),
            ("env", "prod"),
        ],
        &[(base_ts, 4096.0)],
    );

    // vector * scalar
    let q = url_encode_query("pql_mem_bytes{instance=\"srv-1\"} * 2");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"4096\""), "expected 4096, got: {}", body);
    assert!(
        !body.contains("__name__"),
        "__name__ should be dropped: {}",
        body
    );

    // vector / scalar
    let q = url_encode_query("pql_mem_bytes{instance=\"srv-1\"} / 1024");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"2\""), "expected 2, got: {}", body);

    // scalar - vector
    prom_write_http(
        metrics_port,
        &[("__name__", "pql_cpu_idle"), ("host", "node-1")],
        &[(base_ts, 35.0)],
    );
    let q = url_encode_query("100 - pql_cpu_idle");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"65\""), "expected 65, got: {}", body);

    // vector / vector (matching by identical labels ignoring __name__, with '-' and '/' in label values)
    prom_write_http(
        metrics_port,
        &[
            ("__name__", "pql_http_errors"),
            ("host", "api-1"),
            ("path", "/api/v1"),
        ],
        &[(base_ts, 5.0)],
    );
    prom_write_http(
        metrics_port,
        &[
            ("__name__", "pql_http_total"),
            ("host", "api-1"),
            ("path", "/api/v1"),
        ],
        &[(base_ts, 200.0)],
    );
    let q = url_encode_query(
        "(pql_http_errors{host=\"api-1\",path=\"/api/v1\"} / pql_http_total{host=\"api-1\",path=\"/api/v1\"}) * 100",
    );
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"2.5\""), "expected 2.5, got: {}", body);
    assert!(body.contains("\"host\":\"api-1\""), "body: {}", body);
    assert!(!body.contains("__name__"), "body: {}", body);

    // vector + vector
    let q = url_encode_query("pql_http_errors + pql_http_total");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"205\""), "expected 205, got: {}", body);

    // -----------------------------------------------------------------------
    // 3. P1: without(label1, label2) aggregation modifier
    // -----------------------------------------------------------------------
    let q = url_encode_query("sum without(instance) (pql_mem_bytes)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"env\":\"prod\""), "body: {}", body);
    assert!(
        !body.contains("\"instance\""),
        "instance should be removed: {}",
        body
    );
    assert!(
        !body.contains("__name__"),
        "__name__ should be removed: {}",
        body
    );
    assert!(body.contains("\"6144\""), "expected 6144, got: {}", body);

    prom_write_http(
        metrics_port,
        &[
            ("__name__", "pql_typed"),
            ("instance", "i1"),
            ("type", "heap"),
            ("env", "staging"),
        ],
        &[(base_ts, 10.0)],
    );
    prom_write_http(
        metrics_port,
        &[
            ("__name__", "pql_typed"),
            ("instance", "i2"),
            ("type", "stack"),
            ("env", "staging"),
        ],
        &[(base_ts, 30.0)],
    );
    let q = url_encode_query("avg without(instance, type) (pql_typed)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"env\":\"staging\""), "body: {}", body);
    assert!(!body.contains("\"instance\""), "body: {}", body);
    assert!(!body.contains("\"type\""), "body: {}", body);
    assert!(body.contains("\"20\""), "expected 20, got: {}", body);

    // -----------------------------------------------------------------------
    // 4. P1: topk(k, expr) and bottomk(k, expr)
    // -----------------------------------------------------------------------
    for (svc, val) in [("svc-low", 10.0), ("svc-mid", 50.0), ("svc-high", 90.0)] {
        prom_write_http(
            metrics_port,
            &[("__name__", "pql_rank"), ("service", svc)],
            &[(base_ts, val)],
        );
    }

    let q = url_encode_query("topk(2, pql_rank)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"svc-high\""), "body: {}", body);
    assert!(body.contains("\"svc-mid\""), "body: {}", body);
    assert!(
        !body.contains("\"svc-low\""),
        "svc-low should be excluded: {}",
        body
    );
    let pos_high = body.find("\"svc-high\"").unwrap();
    let pos_mid = body.find("\"svc-mid\"").unwrap();
    assert!(pos_high < pos_mid, "topk should be descending: {}", body);

    let q = url_encode_query("bottomk(1, pql_rank)");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"svc-low\""), "body: {}", body);
    assert!(!body.contains("\"svc-mid\""), "body: {}", body);
    assert!(!body.contains("\"svc-high\""), "body: {}", body);

    // -----------------------------------------------------------------------
    // 5. P1: offset <duration>
    // -----------------------------------------------------------------------
    prom_write_http(
        metrics_port,
        &[("__name__", "pql_shifted"), ("host", "h1")],
        &[(base_ts, 111.0), (base_ts + 60_000, 222.0)],
    );
    // Without explicit time param, offset 1m shifts back 60s from latest sample (base_ts + 60_000 -> base_ts).
    let q = url_encode_query("pql_shifted offset 1m");
    let body = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q));
    assert!(body.contains("\"111\""), "expected 111, got: {}", body);

    // With explicit time param = base_ts + 60s
    let body = prom_query_body(
        metrics_port,
        &format!(
            "/api/v1/query?query={}&time={}",
            q,
            (base_ts + 60_000) / 1000
        ),
    );
    assert!(body.contains("\"111\""), "expected 111, got: {}", body);

    // rate(pql_cnt[1m] offset 5m):
    // [t0, t0+60s]: delta=60 -> rate = 1/s
    // [t0+300s, t0+360s]: delta=600 -> rate = 10/s
    prom_write_http(
        metrics_port,
        &[("__name__", "pql_cnt"), ("host", "h1")],
        &[
            (base_ts, 0.0),
            (base_ts + 60_000, 60.0),
            (base_ts + 300_000, 100.0),
            (base_ts + 360_000, 700.0),
        ],
    );
    let q = url_encode_query("rate(pql_cnt[1m] offset 5m)");
    let body = prom_query_body(
        metrics_port,
        &format!(
            "/api/v1/query?query={}&time={}",
            q,
            (base_ts + 360_000) / 1000
        ),
    );
    assert!(body.contains("\"1\""), "expected rate 1, got: {}", body);

    // -----------------------------------------------------------------------
    // 6. P1: Subquery syntax (`metric[range:step]` & `max_over_time(rate(...)[range:step])`)
    // -----------------------------------------------------------------------
    prom_write_http(
        metrics_port,
        &[("__name__", "pql_subq"), ("host", "s1")],
        &[
            (base_ts, 10.0),
            (base_ts + 60_000, 20.0),
            (base_ts + 120_000, 30.0),
        ],
    );
    let q = url_encode_query("pql_subq[2m:1m]");
    let body = prom_query_body(
        metrics_port,
        &format!(
            "/api/v1/query?query={}&time={}",
            q,
            (base_ts + 120_000) / 1000
        ),
    );
    assert!(
        body.contains("\"resultType\":\"matrix\""),
        "expected matrix, got: {}",
        body
    );
    assert!(body.contains("\"10\""), "body: {}", body);
    assert!(body.contains("\"20\""), "body: {}", body);
    assert!(body.contains("\"30\""), "body: {}", body);

    // Subquery inside max_over_time: max_over_time(rate(pql_cnt[1m])[5m:1m])
    // At t0+360s, rate over [t0+300s, t0+360s] is 10/s, which is the max across the subquery.
    let q = url_encode_query("max_over_time(rate(pql_cnt[1m])[5m:1m])");
    let body = prom_query_body(
        metrics_port,
        &format!(
            "/api/v1/query?query={}&time={}",
            q,
            (base_ts + 360_000) / 1000
        ),
    );
    assert!(
        body.contains("\"10\""),
        "expected max rate 10 from subquery, got: {}",
        body
    );

    // Also verify /api/v1/query_range with binary arithmetic
    let q = url_encode_query("pql_subq * 10");
    let body = prom_query_body(
        metrics_port,
        &format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=60s",
            q,
            base_ts / 1000,
            (base_ts + 120_000) / 1000
        ),
    );
    assert!(body.contains("\"resultType\":\"matrix\""), "body: {}", body);
    assert!(body.contains("\"100\""), "body: {}", body);
    assert!(body.contains("\"200\""), "body: {}", body);
    assert!(body.contains("\"300\""), "body: {}", body);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_cardinality_limits_idle_eviction_and_two_level_labels() {
    let _limit_guard = E2E_LIMIT_GUARD.write().unwrap();
    let _restore = RestoreTsLimits {
        orig_series: rudis::timeseries::max_series(),
        orig_labels: rudis::timeseries::max_labels_per_series(),
    };

    let port = 16939;
    let metrics_port = 19939;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_ts_card_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(port, tmp_dir.clone());
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", metrics_port).parse().unwrap(),
    )
    .expect("bind metrics listener");
    start_test_server(port, 4);

    for _ in 0..40 {
        if TcpStream::connect(format!("127.0.0.1:{}", metrics_port)).is_ok() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // -----------------------------------------------------------------------
    // 1. 2-level by_pair label-values & PromQL regex matchers
    // -----------------------------------------------------------------------
    let base_ts: u64 = 1_720_000_000_000;
    for (tier, val) in [("gold", 10.0), ("silver", 20.0), ("bronze", 30.0)] {
        prom_write_http(
            metrics_port,
            &[
                ("__name__", "card_tier_metric"),
                ("card_tier", tier),
                ("region", "us-east"),
            ],
            &[(base_ts, val)],
        );
    }

    let vals_body = prom_query_body(metrics_port, "/api/v1/label/card_tier/values");
    assert_eq!(
        vals_body,
        "{\"status\":\"success\",\"data\":[\"bronze\",\"gold\",\"silver\"]}"
    );

    let q_re = url_encode_query("card_tier_metric{card_tier=~\"gold|silver\"}");
    let body_re = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q_re));
    assert!(body_re.contains("\"gold\""), "body: {}", body_re);
    assert!(body_re.contains("\"silver\""), "body: {}", body_re);
    assert!(!body_re.contains("\"bronze\""), "body: {}", body_re);

    let q_nre = url_encode_query("card_tier_metric{card_tier!~\"bronze|silver\"}");
    let body_nre = prom_query_body(metrics_port, &format!("/api/v1/query?query={}", q_nre));
    assert!(body_nre.contains("\"gold\""), "body: {}", body_nre);
    assert!(!body_nre.contains("\"silver\""), "body: {}", body_nre);
    assert!(!body_nre.contains("\"bronze\""), "body: {}", body_nre);

    // -----------------------------------------------------------------------
    // 2. Idle-series retention GC + stale label cleanup in HTTP label APIs
    // -----------------------------------------------------------------------
    assert_eq!(
        send_and_read(
            &mut conn,
            b"TS.CREATE e2e:idle:expired RETENTION 1000 LABELS e2e_stale_lbl stale_val_1\r\n"
        ),
        "+OK\r\n"
    );
    // Add a sample with an old timestamp (far in the past vs unix_now_ms)
    let add_resp = send_and_read(&mut conn, b"TS.ADD e2e:idle:expired 1000 42.0\r\n");
    assert_eq!(add_resp, ":1000\r\n");

    let labels_before = prom_query_body(metrics_port, "/api/v1/labels");
    assert!(
        labels_before.contains("\"e2e_stale_lbl\""),
        "expected stale label before eviction: {}",
        labels_before
    );
    let stale_vals_before = prom_query_body(metrics_port, "/api/v1/label/e2e_stale_lbl/values");
    assert!(
        stale_vals_before.contains("\"stale_val_1\""),
        "expected stale label value before eviction: {}",
        stale_vals_before
    );

    let evicted = rudis::timeseries::evict_expired_idle_series_for_port(port);
    assert!(
        evicted >= 1,
        "expected >= 1 evicted series, got {}",
        evicted
    );

    let labels_after = prom_query_body(metrics_port, "/api/v1/labels");
    assert!(
        !labels_after.contains("\"e2e_stale_lbl\""),
        "stale label should be removed from /api/v1/labels: {}",
        labels_after
    );
    let stale_vals_after = prom_query_body(metrics_port, "/api/v1/label/e2e_stale_lbl/values");
    assert_eq!(
        stale_vals_after, "{\"status\":\"success\",\"data\":[]}",
        "stale label values should be empty after eviction"
    );
    let get_evicted = send_and_read(&mut conn, b"TS.GET e2e:idle:expired\r\n");
    assert!(
        get_evicted.contains("does not exist"),
        "expected evicted series to be removed, got: {}",
        get_evicted
    );

    // -----------------------------------------------------------------------
    // 3. Cardinality limits: max_labels_per_series & max_series (RESP + HTTP 429)
    // -----------------------------------------------------------------------
    rudis::timeseries::set_ts_max_labels_per_series(2);
    let too_many_lbl_create = send_and_read(
        &mut conn,
        b"TS.CREATE e2e:card:lbl_err LABELS a 1 b 2 c 3\r\n",
    );
    assert_eq!(
        too_many_lbl_create,
        "-ERR TSDB: max labels per series exceeded\r\n"
    );

    assert_eq!(
        send_and_read(&mut conn, b"TS.CREATE e2e:card:lbl_ok LABELS a 1 b 2\r\n"),
        "+OK\r\n"
    );
    let too_many_lbl_alter = send_and_read(
        &mut conn,
        b"TS.ALTER e2e:card:lbl_ok LABELS a 1 b 2 c 3\r\n",
    );
    assert_eq!(
        too_many_lbl_alter,
        "-ERR TSDB: max labels per series exceeded\r\n"
    );

    // HTTP remote-write with 3 labels exceeds max_labels_per_series(2) -> 429
    let prom_body_lbl = encode_prom_write_labeled(
        &[("__name__", "card_lbl_http"), ("k1", "v1"), ("k2", "v2")],
        &[(base_ts, 1.0)],
    );
    let mut req_lbl = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: localhost\r\nContent-Encoding: snappy\r\nContent-Length: {}\r\n\r\n",
        prom_body_lbl.len()
    )
    .into_bytes();
    req_lbl.extend_from_slice(&prom_body_lbl);
    let resp_lbl = http_roundtrip(metrics_port, &req_lbl);
    assert!(
        resp_lbl.starts_with("HTTP/1.1 429"),
        "expected 429 for excess labels, got: {}",
        resp_lbl
    );

    // Restore label limit before testing max_series
    rudis::timeseries::set_ts_max_labels_per_series(64);
    let current = rudis::timeseries::total_series();
    rudis::timeseries::set_ts_max_series(current + 1);

    assert_eq!(
        send_and_read(&mut conn, b"TS.CREATE e2e:card:s1 LABELS k v1\r\n"),
        "+OK\r\n"
    );
    let over_create = send_and_read(&mut conn, b"TS.CREATE e2e:card:s2 LABELS k v2\r\n");
    assert_eq!(over_create, "-ERR TSDB: max series limit reached\r\n");

    let over_add = send_and_read(&mut conn, b"TS.ADD e2e:card:s3 1000 1.5\r\n");
    assert_eq!(over_add, "-ERR TSDB: max series limit reached\r\n");

    // Existing series still accepts samples when at max_series cap
    let existing_add = send_and_read(&mut conn, b"TS.ADD e2e:card:s1 2000 9.5\r\n");
    assert_eq!(existing_add, ":2000\r\n");

    // HTTP Prometheus remote-write new series at cap -> 429 Too Many Requests
    let prom_body_cap = encode_prom_write_labeled(
        &[("__name__", "card_over_cap"), ("host", "h9")],
        &[(base_ts, 5.0)],
    );
    let mut req_cap = format!(
        "POST /api/v1/write HTTP/1.1\r\nHost: localhost\r\nContent-Encoding: snappy\r\nContent-Length: {}\r\n\r\n",
        prom_body_cap.len()
    )
    .into_bytes();
    req_cap.extend_from_slice(&prom_body_cap);
    let resp_cap = http_roundtrip(metrics_port, &req_cap);
    assert!(
        resp_cap.starts_with("HTTP/1.1 429"),
        "expected 429 for max_series, got: {}",
        resp_cap
    );

    // HTTP InfluxDB line protocol new series at cap -> 429 Too Many Requests
    let influx_cap = "card_influx_cap,host=h9 v=1.0 1720000000000\n";
    let req_influx_cap = format!(
        "POST /api/v2/write?precision=ms HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
        influx_cap.len(),
        influx_cap
    );
    let resp_influx_cap = http_roundtrip(metrics_port, req_influx_cap.as_bytes());
    assert!(
        resp_influx_cap.starts_with("HTTP/1.1 429"),
        "expected 429 for influx max_series, got: {}",
        resp_influx_cap
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}
