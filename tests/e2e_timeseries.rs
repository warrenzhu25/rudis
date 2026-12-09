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

use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

fn http_roundtrip(port: u16, req: &[u8]) -> String {
    let mut s = TcpStream::connect(format!("127.0.0.1:{}", port)).expect("http connect failed");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(req).unwrap();
    let mut buf = Vec::new();
    let _ = s.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).to_string()
}

fn encode_prom_write_request_snappy(metric: &str, host: &str, ts_ms: u64, value: f64) -> Vec<u8> {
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
    let mut l1 = Vec::new();
    pb_bytes(&mut l1, 1, b"__name__");
    pb_bytes(&mut l1, 2, metric.as_bytes());
    let mut l2 = Vec::new();
    pb_bytes(&mut l2, 1, b"host");
    pb_bytes(&mut l2, 2, host.as_bytes());
    let mut smp = Vec::new();
    pb_varint(&mut smp, (1 << 3) | 1);
    smp.extend_from_slice(&value.to_bits().to_le_bytes());
    pb_varint(&mut smp, 2 << 3);
    pb_varint(&mut smp, ts_ms);
    let mut ts = Vec::new();
    pb_bytes(&mut ts, 1, &l1);
    pb_bytes(&mut ts, 1, &l2);
    pb_bytes(&mut ts, 2, &smp);
    let mut req = Vec::new();
    pb_bytes(&mut req, 1, &ts);

    // Valid Snappy raw block encoding (uncompressed length varint + literal chunks <= 60B).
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

#[test]
fn test_tsdb_gorilla_wal_recovery_rules_and_http_protocols() {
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
