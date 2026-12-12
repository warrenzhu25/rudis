//! End-to-end tests and localhost benchmark for Rudis Serverless Mode — Phase 1:
//! - Multi-tenant 6-byte binary namespace isolation (`GET`, `MGET`, `HGETALL`, `KEYS *`, `SCAN 0`)
//! - Bearer Token authentication & RBAC (`401`, `403` readonly write, `200` readonly read)
//! - Per-tenant QPS rate limiting (`429 Too Many Requests` + `Retry-After: 1`) & memory quota (`507`)
//!   with noisy-neighbor isolation
//! - Lock-free metering accuracy (`TENANT.METER`)
//! - Localhost `POST /pipeline` (100 cmds/batch) throughput and p50/p99 latency benchmark

#[macro_use]
mod common;
use common::*;

use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

fn start_serverless_server(port: u16, http_port: u16, shards: usize) {
    rudis::telemetry::bind_metrics_listener(
        port,
        format!("127.0.0.1:{}", http_port).parse().unwrap(),
    )
    .expect("bind metrics/REST HTTP listener");
    start_test_server(port, shards);

    for _ in 0..80 {
        if TcpStream::connect(format!("127.0.0.1:{}", http_port)).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("HTTP REST listener on port {} did not start", http_port);
}

fn http_post_json(
    http_port: u16,
    path: &str,
    bearer_token: Option<&str>,
    body: &str,
) -> (u16, String, Value) {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", http_port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let _ = stream.set_nodelay(true);

    let mut req = format!(
        "POST {} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        path,
        body.len()
    );
    if let Some(tok) = bearer_token {
        req.push_str(&format!("Authorization: Bearer {}\r\n", tok));
    }
    req.push_str("Connection: close\r\n\r\n");
    req.push_str(body);

    stream.write_all(req.as_bytes()).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (headers, resp_body) = text
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response: {}", text));
    let status: u16 = headers
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("missing status code in: {}", headers));
    let json_val: Value = serde_json::from_str(resp_body)
        .unwrap_or_else(|e| panic!("invalid JSON body ({}): {}", e, resp_body));
    (status, headers.to_string(), json_val)
}

fn parse_resp_bulk_json(resp: &str) -> Value {
    let after_header = resp
        .find("\r\n")
        .map(|i| &resp[i + 2..])
        .unwrap_or(resp)
        .trim_end_matches("\r\n");
    serde_json::from_str(after_header)
        .unwrap_or_else(|e| panic!("failed to parse JSON from RESP ({}): {}", e, resp))
}

#[test]
fn test_e2e_serverless_multitenant_isolation() {
    let (port, http_port) = (19841, 29841);
    start_serverless_server(port, http_port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&["TENANT.CREATE", "tenant-a", "TOKEN", "tok-alpha-rw"]),
        ),
        "+OK\r\n"
    );
    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&["TENANT.CREATE", "tenant-b", "TOKEN", "tok-beta-rw"]),
        ),
        "+OK\r\n"
    );

    let list_resp = send_and_read(&mut conn, &format_resp_cmd(&["TENANT.LIST"]));
    assert!(list_resp.contains("tenant-a"));
    assert!(list_resp.contains("tenant-b"));

    // Tenant A writes user:1, user:2, and hash profile:1
    let (st, _, body) = http_post_json(
        http_port,
        "/",
        Some("tok-alpha-rw"),
        r#"["SET", "user:1", "alice-from-a", "EX", "60"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(body["result"], "OK");

    let (st, _, pipe_a) = http_post_json(
        http_port,
        "/pipeline",
        Some("tok-alpha-rw"),
        r#"[["SET", "user:2", "a2"], ["HSET", "profile:1", "org", "alpha", "plan", "pro"]]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(pipe_a[0]["result"], "OK");
    assert_eq!(pipe_a[1]["result"], 2);

    // Tenant B writes the EXACT SAME keys with different values
    let (st, _, body) = http_post_json(
        http_port,
        "/",
        Some("tok-beta-rw"),
        r#"["SET", "user:1", "bob-from-b"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(body["result"], "OK");

    let (st, _, pipe_b) = http_post_json(
        http_port,
        "/pipeline",
        Some("tok-beta-rw"),
        r#"[["SET", "only_b", "secret-b"], ["HSET", "profile:1", "org", "beta"]]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(pipe_b[0]["result"], "OK");
    assert_eq!(pipe_b[1]["result"], 1);

    // Verify GET, MGET, HGETALL isolation
    let (st, _, get_a) =
        http_post_json(http_port, "/", Some("tok-alpha-rw"), r#"["GET", "user:1"]"#);
    assert_eq!(st, 200);
    assert_eq!(get_a["result"], "alice-from-a");

    let (st, _, get_b) =
        http_post_json(http_port, "/", Some("tok-beta-rw"), r#"["GET", "user:1"]"#);
    assert_eq!(st, 200);
    assert_eq!(get_b["result"], "bob-from-b");

    let (st, _, mget_a) = http_post_json(
        http_port,
        "/",
        Some("tok-alpha-rw"),
        r#"["MGET", "user:1", "user:2", "only_b"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(mget_a["result"], json!(["alice-from-a", "a2", null]));

    let (st, _, hgetall_a) = http_post_json(
        http_port,
        "/",
        Some("tok-alpha-rw"),
        r#"["HGETALL", "profile:1"]"#,
    );
    assert_eq!(st, 200);
    let arr_a = hgetall_a["result"].as_array().unwrap();
    assert!(arr_a.contains(&json!("alpha")));
    assert!(!arr_a.contains(&json!("beta")));

    let (st, _, hgetall_b) = http_post_json(
        http_port,
        "/",
        Some("tok-beta-rw"),
        r#"["HGETALL", "profile:1"]"#,
    );
    assert_eq!(st, 200);
    let arr_b = hgetall_b["result"].as_array().unwrap();
    assert!(arr_b.contains(&json!("beta")));
    assert!(!arr_b.contains(&json!("alpha")));

    // Verify KEYS * isolation & un-prefixing
    let (st, _, keys_a) = http_post_json(http_port, "/", Some("tok-alpha-rw"), r#"["KEYS", "*"]"#);
    assert_eq!(st, 200);
    let mut ka: Vec<String> = keys_a["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    ka.sort();
    assert_eq!(ka, vec!["profile:1", "user:1", "user:2"]);

    let (st, _, keys_b) = http_post_json(http_port, "/", Some("tok-beta-rw"), r#"["KEYS", "*"]"#);
    assert_eq!(st, 200);
    let mut kb: Vec<String> = keys_b["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    kb.sort();
    assert_eq!(kb, vec!["only_b", "profile:1", "user:1"]);

    // Verify SCAN 0 isolation & un-prefixing (drain until cursor == "0")
    let mut scanned_a = Vec::new();
    let mut cursor = "0".to_string();
    loop {
        let cmd = format!(r#"["SCAN", "{}", "COUNT", "100"]"#, cursor);
        let (st, _, scan_res) = http_post_json(http_port, "/", Some("tok-alpha-rw"), &cmd);
        assert_eq!(st, 200);
        let pair = scan_res["result"].as_array().unwrap();
        cursor = pair[0].as_str().unwrap().to_string();
        for k in pair[1].as_array().unwrap() {
            scanned_a.push(k.as_str().unwrap().to_string());
        }
        if cursor == "0" {
            break;
        }
    }
    scanned_a.sort();
    scanned_a.dedup();
    assert_eq!(scanned_a, vec!["profile:1", "user:1", "user:2"]);
}

#[test]
fn test_e2e_serverless_auth_and_rbac() {
    let (port, http_port) = (19843, 29843);
    start_serverless_server(port, http_port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "rbac-org",
                "TOKEN",
                "rw-tok-123",
                "READONLY_TOKEN",
                "ro-tok-456",
            ]),
        ),
        "+OK\r\n"
    );

    // Missing token -> 401
    let (st, _, _) = http_post_json(http_port, "/", None, r#"["PING"]"#);
    assert_eq!(st, 401);

    // Invalid token -> 401
    let (st, _, _) = http_post_json(http_port, "/", Some("bogus-token"), r#"["PING"]"#);
    assert_eq!(st, 401);

    // RW token writes successfully -> 200
    let (st, _, body) = http_post_json(
        http_port,
        "/",
        Some("rw-tok-123"),
        r#"["SET", "greeting", "hello-serverless"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(body["result"], "OK");

    // RO token reads successfully -> 200
    let (st, _, body) =
        http_post_json(http_port, "/", Some("ro-tok-456"), r#"["GET", "greeting"]"#);
    assert_eq!(st, 200);
    assert_eq!(body["result"], "hello-serverless");

    // RO token attempting SET -> 403 Forbidden
    let (st, _, body) = http_post_json(
        http_port,
        "/",
        Some("ro-tok-456"),
        r#"["SET", "greeting", "hacked"]"#,
    );
    assert_eq!(st, 403);
    assert!(body["error"].as_str().unwrap().contains("Forbidden"));

    // RO token attempting write inside /pipeline -> 403 Forbidden
    let (st, _, _) = http_post_json(
        http_port,
        "/pipeline",
        Some("ro-tok-456"),
        r#"[["GET", "greeting"], ["DEL", "greeting"]]"#,
    );
    assert_eq!(st, 403);
}

#[test]
fn test_e2e_serverless_qps_and_memory_quotas_noisy_neighbor_isolation() {
    let (port, http_port) = (19845, 29845);
    start_serverless_server(port, http_port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // Tenant A: strict QPS limit (5 ops/sec -> 2x burst = 10 ops) & strict memory limit (512 bytes)
    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "noisy-a",
                "TOKEN",
                "tok-noisy-a",
                "MAX_MEM",
                "512",
                "MAX_QPS",
                "5",
            ]),
        ),
        "+OK\r\n"
    );

    // Tenant B: generous limits
    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "healthy-b",
                "TOKEN",
                "tok-healthy-b",
                "MAX_MEM",
                "1048576",
                "MAX_QPS",
                "10000",
            ]),
        ),
        "+OK\r\n"
    );

    // 1. Exhaust Tenant A's 2x burst (10 PINGs) -> 11th must return 429 + Retry-After: 1
    let mut got_429 = false;
    for _ in 0..15 {
        let (st, hdrs, body) = http_post_json(http_port, "/", Some("tok-noisy-a"), r#"["PING"]"#);
        if st == 429 {
            assert!(
                hdrs.to_ascii_lowercase().contains("retry-after: 1"),
                "expected Retry-After: 1 header, got: {}",
                hdrs
            );
            assert!(body["error"].as_str().unwrap().contains("ERR_RATE_LIMIT"));
            got_429 = true;
            break;
        }
        assert_eq!(st, 200);
    }
    assert!(got_429, "expected Tenant A to hit 429 rate limit");

    // Tenant B is completely unaffected by Tenant A's rate limit!
    for i in 0..5 {
        let cmd = format!(r#"["SET", "bk:{}", "val{}"]"#, i, i);
        let (st, _, body) = http_post_json(http_port, "/", Some("tok-healthy-b"), &cmd);
        assert_eq!(st, 200);
        assert_eq!(body["result"], "OK");
    }

    // Raise Tenant A's QPS so we can test its memory quota cleanly
    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&["TENANT.QUOTA", "noisy-a", "MAX_QPS", "1000"]),
        ),
        "+OK\r\n"
    );

    // 2. Exceed Tenant A's 512-byte MAX_MEM with a 1024-byte value -> 507 + -OOM
    let big_val = "x".repeat(1024);
    let oom_cmd = json!(["SET", "bigkey", big_val]).to_string();
    let (st, _, body) = http_post_json(http_port, "/", Some("tok-noisy-a"), &oom_cmd);
    assert_eq!(st, 507, "expected 507 Insufficient Storage, got: {}", body);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("-OOM tenant memory quota exceeded")
    );

    // Tenant B can still write 4096 bytes without any interference!
    let b_big = "y".repeat(4096);
    let b_cmd = json!(["SET", "b_big", b_big]).to_string();
    let (st, _, body) = http_post_json(http_port, "/", Some("tok-healthy-b"), &b_cmd);
    assert_eq!(st, 200);
    assert_eq!(body["result"], "OK");
}

#[test]
fn test_e2e_serverless_metering_accuracy() {
    let (port, http_port) = (19847, 29847);
    start_serverless_server(port, http_port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "metered",
                "TOKEN",
                "tok-metered",
                "MAX_MEM",
                "500",
                "MAX_QPS",
                "3",
            ]),
        ),
        "+OK\r\n"
    );

    // 2x burst of 3 QPS = 6 commands allowed within 1 second:
    // 1. Write (SET k1 v1)
    let (st, _, _) = http_post_json(
        http_port,
        "/",
        Some("tok-metered"),
        r#"["SET", "k1", "v1"]"#,
    );
    assert_eq!(st, 200);

    // 2. Write (INCR counter) + Read (GET k1) via /pipeline (2 commands)
    let (st, _, pipe) = http_post_json(
        http_port,
        "/pipeline",
        Some("tok-metered"),
        r#"[["INCR", "counter"], ["GET", "k1"]]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(pipe[0]["result"], 1);
    assert_eq!(pipe[1]["result"], "v1");

    // 3. OOM-rejected write (uses 1 QPS token, fails memory check -> 507)
    let big = "z".repeat(1000);
    let (st, _, _) = http_post_json(
        http_port,
        "/",
        Some("tok-metered"),
        &json!(["SET", "too_big", big]).to_string(),
    );
    assert_eq!(st, 507);

    // 4. Read (GET counter) + Read (PING) -> uses remaining 2 tokens (total 6)
    let (st, _, _) = http_post_json(
        http_port,
        "/pipeline",
        Some("tok-metered"),
        r#"[["GET", "counter"], ["PING"]]"#,
    );
    assert_eq!(st, 200);

    // 5. Next request exceeds QPS -> 429 (1 rate_limited_cmd)
    let (st, _, _) = http_post_json(http_port, "/", Some("tok-metered"), r#"["PING"]"#);
    assert_eq!(st, 429);

    // Verify exact TENANT.METER counters
    let meter_raw = send_and_read(&mut conn, &format_resp_cmd(&["TENANT.METER", "metered"]));
    let meter = parse_resp_bulk_json(&meter_raw);
    assert_eq!(meter["write_cmds"], 2, "meter: {}", meter);
    assert_eq!(meter["read_cmds"], 3, "meter: {}", meter);
    assert_eq!(meter["command_units"], 5, "meter: {}", meter);
    assert_eq!(meter["oom_rejected_cmds"], 1, "meter: {}", meter);
    assert_eq!(meter["rate_limited_cmds"], 1, "meter: {}", meter);
    assert!(meter["storage_bytes"].as_u64().unwrap() > 0);
    assert!(meter["ingress_bytes"].as_u64().unwrap() > 0);
    assert!(meter["egress_bytes"].as_u64().unwrap() > 0);

    // Verify TENANT.INFO
    let info_raw = send_and_read(&mut conn, &format_resp_cmd(&["TENANT.INFO", "metered"]));
    let info = parse_resp_bulk_json(&info_raw);
    assert_eq!(info["slug"], "metered");
    assert_eq!(info["state"], "ACTIVE");
    assert_eq!(info["max_memory_bytes"], 500);
}

#[test]
fn test_e2e_serverless_http_pipeline_benchmark() {
    let (port, http_port) = (19849, 29849);
    start_serverless_server(port, http_port, 4);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&["TENANT.CREATE", "bench", "TOKEN", "tok-bench"]),
        ),
        "+OK\r\n"
    );

    const BATCH_SIZE: usize = 100;
    const NUM_BATCHES: usize = 50;

    let mut cmds = Vec::with_capacity(BATCH_SIZE);
    for i in 0..BATCH_SIZE {
        if i % 2 == 0 {
            cmds.push(json!(["SET", format!("bk:{}", i), format!("val:{}", i)]));
        } else {
            cmds.push(json!(["GET", format!("bk:{}", i - 1)]));
        }
    }
    let payload = Value::Array(cmds).to_string();

    // Warmup
    let (st, _, res) = http_post_json(http_port, "/pipeline", Some("tok-bench"), &payload);
    assert_eq!(st, 200);
    assert_eq!(res.as_array().unwrap().len(), BATCH_SIZE);

    // Benchmark 50 batches x 100 cmds = 5,000 pipelined HTTP REST commands
    let mut batch_latencies_us = Vec::with_capacity(NUM_BATCHES);
    let start_all = Instant::now();
    for _ in 0..NUM_BATCHES {
        let t0 = Instant::now();
        let (st, _, res) = http_post_json(http_port, "/pipeline", Some("tok-bench"), &payload);
        let dt_us = t0.elapsed().as_micros() as u64;
        assert_eq!(st, 200);
        assert_eq!(res.as_array().unwrap().len(), BATCH_SIZE);
        batch_latencies_us.push(dt_us);
    }
    let total_secs = start_all.elapsed().as_secs_f64();
    let total_cmds = (BATCH_SIZE * NUM_BATCHES) as f64;
    let cmds_per_sec = total_cmds / total_secs;

    batch_latencies_us.sort_unstable();
    let p50_ms = batch_latencies_us[NUM_BATCHES / 2] as f64 / 1000.0;
    let p99_idx = ((NUM_BATCHES as f64 * 0.99).ceil() as usize)
        .saturating_sub(1)
        .min(NUM_BATCHES - 1);
    let p99_ms = batch_latencies_us[p99_idx] as f64 / 1000.0;

    println!(
        "[SERVERLESS HTTP /pipeline BENCHMARK] {} batches x {} cmds = {} cmds in {:.3}s => {:.0} cmds/sec | batch p50={:.2}ms p99={:.2}ms",
        NUM_BATCHES,
        BATCH_SIZE,
        BATCH_SIZE * NUM_BATCHES,
        total_secs,
        cmds_per_sec,
        p50_ms,
        p99_ms
    );

    assert!(
        cmds_per_sec > 1000.0,
        "unexpectedly low throughput: {}",
        cmds_per_sec
    );
}

#[test]
fn test_e2e_serverless_scale_to_zero_and_lazy_hydration() {
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier};

    let (port, http_port) = (19851, 29851);
    start_serverless_server(port, http_port, 2);

    let mut conn = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let snap_base = std::env::temp_dir().join(format!("rudis_e2e_s2z_{}", port));
    let _ = std::fs::remove_dir_all(&snap_base);

    assert_eq!(
        send_and_read(
            &mut conn,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "tenant_a",
                "TOKEN",
                "tok-s2z-a",
                "SNAPSHOT_DIR",
                snap_base.to_str().unwrap(),
            ]),
        ),
        "+OK\r\n"
    );

    // 1. Write 500 keys (400 Strings + 50 Hashes + 50 TTL Strings) via HTTP POST /pipeline.
    //    Use ~300-byte values so data spans multiple 64 KiB compressed blocks.
    let pad = "v".repeat(280);
    let mut cmds = Vec::with_capacity(500);
    for i in 0..400 {
        cmds.push(json!([
            "SET",
            format!("k:{}", i),
            format!("val:{}:{}", i, pad)
        ]));
    }
    for i in 0..50 {
        cmds.push(json!([
            "HSET",
            format!("h:{}", i),
            "field_a",
            format!("ha:{}:{}", i, pad),
            "field_b",
            format!("hb:{}", i)
        ]));
    }
    for i in 0..50 {
        cmds.push(json!([
            "SET",
            format!("ttl:{}", i),
            format!("ephemeral:{}", i),
            "EX",
            "120"
        ]));
    }
    assert_eq!(cmds.len(), 500);

    // Send in 5 pipeline batches of 100 commands each
    for chunk in cmds.chunks(100) {
        let payload = Value::Array(chunk.to_vec()).to_string();
        let (st, _, res) = http_post_json(http_port, "/pipeline", Some("tok-s2z-a"), &payload);
        assert_eq!(st, 200);
        assert_eq!(res.as_array().unwrap().len(), 100);
    }

    // Confirm 500 keys live in Rudis RAM and storage_bytes > 0
    assert_eq!(
        send_and_read(&mut conn, &format_resp_cmd(&["DBSIZE"])),
        ":500\r\n"
    );
    let pre_meter = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.METER", "tenant_a"]),
    ));
    let storage_before = pre_meter["storage_bytes"].as_u64().unwrap();
    assert!(storage_before > 0);

    // 2. Call TENANT.FREEZE tenant_a -> 100% RAM eviction + segmented files on disk
    let freeze_resp = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.FREEZE", "tenant_a"]),
    ));
    assert_eq!(freeze_resp["status"], "FROZEN");
    assert_eq!(freeze_resp["key_count"], 500);
    let snap_dir = PathBuf::from(freeze_resp["snapshot_dir"].as_str().unwrap());
    assert!(
        snap_dir.join("manifest.json").exists(),
        "manifest.json missing"
    );
    assert!(
        snap_dir.join("key_index.bin").exists(),
        "key_index.bin missing"
    );
    assert!(
        snap_dir.join("data_blocks.bin").exists(),
        "data_blocks.bin missing"
    );

    // Verify 100% of Tenant A's keys were evicted from Rudis RAM!
    assert_eq!(
        send_and_read(&mut conn, &format_resp_cmd(&["DBSIZE"])),
        ":0\r\n",
        "expected 0 keys in RAM after TENANT.FREEZE"
    );

    // Verify storage_bytes metadata is preserved while frozen
    let frozen_info = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.INFO", "tenant_a"]),
    ));
    assert_eq!(frozen_info["state"], "FROZEN");
    assert_eq!(frozen_info["freeze_count"], 1);
    assert_eq!(frozen_info["meter"]["storage_bytes"], storage_before);

    // 3. Send single HTTP POST / ["GET", "k:250"] directly to FROZEN tenant -> transparent <100ms wakeup!
    let t_cold = Instant::now();
    let (st, _, get_250) = http_post_json(http_port, "/", Some("tok-s2z-a"), r#"["GET", "k:250"]"#);
    let cold_start_ms = t_cold.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(st, 200);
    assert_eq!(get_250["result"], format!("val:250:{}", pad));

    println!(
        "[SERVERLESS PHASE 2 COLD-START] 500-key tenant transparent lazy wakeup + GET k:250 = {:.2} ms",
        cold_start_ms
    );
    assert!(
        cold_start_ms < 100.0,
        "cold-start latency {:.2}ms exceeded 100ms SLA!",
        cold_start_ms
    );

    // Immediately overwrite k:10 while Phase B background hydration is in progress -> must NEVER be clobbered!
    let (st, _, set_10) = http_post_json(
        http_port,
        "/",
        Some("tok-s2z-a"),
        r#"["SET", "k:10", "new_val_during_phase_b"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(set_10["result"], "OK");

    // Verify wakeup_count == 1, lazy_block_reads >= 1, epoch >= 2
    let meter_after_wake = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.METER", "tenant_a"]),
    ));
    assert_eq!(meter_after_wake["wakeup_count"], 1);
    assert!(
        meter_after_wake["lazy_block_reads"].as_u64().unwrap() >= 1,
        "expected lazy_block_reads >= 1, got {}",
        meter_after_wake
    );
    assert!(
        meter_after_wake["epoch"].as_u64().unwrap() >= 2,
        "expected epoch >= 2, got {}",
        meter_after_wake
    );

    // Wait for Phase B background hydration to complete
    for _ in 0..100 {
        let info = parse_resp_bulk_json(&send_and_read(
            &mut conn,
            &format_resp_cmd(&["TENANT.INFO", "tenant_a"]),
        ));
        if info["hydrating_remaining"].as_u64().unwrap() == 0 {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }

    // Verify k:10 was NOT clobbered by Phase B stale cold data!
    let (st, _, get_10) = http_post_json(http_port, "/", Some("tok-s2z-a"), r#"["GET", "k:10"]"#);
    assert_eq!(st, 200);
    assert_eq!(get_10["result"], "new_val_during_phase_b");

    // Verify Hash key & TTL key survived freeze + wakeup accurately
    let (st, _, hget_25) = http_post_json(
        http_port,
        "/",
        Some("tok-s2z-a"),
        r#"["HGET", "h:25", "field_b"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(hget_25["result"], "hb:25");

    let (st, _, ttl_5) = http_post_json(http_port, "/", Some("tok-s2z-a"), r#"["TTL", "ttl:5"]"#);
    assert_eq!(st, 200);
    let rem_ttl = ttl_5["result"].as_i64().unwrap();
    assert!(
        rem_ttl > 0 && rem_ttl <= 120,
        "expected preserved TTL in (0, 120], got {}",
        rem_ttl
    );

    // 4. Single-Flight Thundering Herd Test:
    //    Freeze again, then fire 16 concurrent HTTP requests simultaneously!
    let freeze2 = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.FREEZE", "tenant_a"]),
    ));
    assert_eq!(freeze2["status"], "FROZEN");
    assert_eq!(
        send_and_read(&mut conn, &format_resp_cmd(&["DBSIZE"])),
        ":0\r\n"
    );

    let barrier = Arc::new(Barrier::new(16));
    let mut handles = Vec::with_capacity(16);
    let t_herd = Instant::now();
    for idx in 0..16usize {
        let b = Arc::clone(&barrier);
        let pad_clone = pad.clone();
        handles.push(thread::spawn(move || {
            let key_num = if idx == 0 { 10 } else { idx * 20 };
            let expected = if key_num == 10 {
                "new_val_during_phase_b".to_string()
            } else {
                format!("val:{}:{}", key_num, pad_clone)
            };
            b.wait();
            let cmd = format!(r#"["GET", "k:{}"]"#, key_num);
            let (st, _, body) = http_post_json(http_port, "/", Some("tok-s2z-a"), &cmd);
            assert_eq!(st, 200, "worker {} failed: {}", idx, body);
            assert_eq!(body["result"], expected, "worker {} value mismatch", idx);
        }));
    }
    for h in handles {
        h.join().expect("concurrent herd worker panicked");
    }
    let herd_ms = t_herd.elapsed().as_secs_f64() * 1000.0;
    println!(
        "[SERVERLESS PHASE 2 SINGLE-FLIGHT HERD] 16 concurrent cold requests completed in {:.2} ms",
        herd_ms
    );

    // wakeup_count MUST have incremented by EXACTLY 1 (from 1 to 2)!
    let meter_after_herd = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.METER", "tenant_a"]),
    ));
    assert_eq!(
        meter_after_herd["wakeup_count"], 2,
        "Single-Flight failed: expected wakeup_count == 2, got {}",
        meter_after_herd
    );
    assert_eq!(meter_after_herd["freeze_count"], 2);

    // 5. Verify explicit TENANT.WAKE command returns wakeup_us
    let freeze3 = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.FREEZE", "tenant_a"]),
    ));
    assert_eq!(freeze3["status"], "FROZEN");

    let wake_resp = parse_resp_bulk_json(&send_and_read(
        &mut conn,
        &format_resp_cmd(&["TENANT.WAKE", "tenant_a"]),
    ));
    assert_eq!(wake_resp["status"], "ACTIVE");
    assert!(wake_resp["wakeup_us"].as_u64().unwrap() > 0);
    assert_eq!(wake_resp["already_active"], false);

    let _ = std::fs::remove_dir_all(&snap_base);
}

#[test]
fn test_e2e_serverless_shared_wal_fencing_and_cross_node_failover() {
    let (port_a, http_port_a) = (19853, 29853);
    let (port_b, http_port_b) = (19855, 29855);
    start_serverless_server(port_a, http_port_a, 2);
    start_serverless_server(port_b, http_port_b, 2);

    let mut conn_a = TcpStream::connect(format!("127.0.0.1:{}", port_a)).unwrap();
    conn_a
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut conn_b = TcpStream::connect(format!("127.0.0.1:{}", port_b)).unwrap();
    conn_b
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let shared_dir = std::env::temp_dir().join(format!("rudis_e2e_ha_wal_{}", port_a));
    let _ = std::fs::remove_dir_all(&shared_dir);

    // 1. Create tenant_ha on Node A with SYNC_WAL yes (RPO = 0) and shared SNAPSHOT_DIR
    assert_eq!(
        send_and_read(
            &mut conn_a,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "tenant_ha",
                "TOKEN",
                "tok-ha-rw",
                "SNAPSHOT_DIR",
                shared_dir.to_str().unwrap(),
                "SYNC_WAL",
                "yes",
            ]),
        ),
        "+OK\r\n"
    );

    // 2. Write 50 keys (30 SET + 10 HSET + 10 INCR) via Node A's HTTP REST API
    let mut pipe_cmds = Vec::with_capacity(50);
    for i in 0..30 {
        pipe_cmds.push(json!(["SET", format!("str:{}", i), format!("val-{}", i)]));
    }
    for i in 0..10 {
        pipe_cmds.push(json!([
            "HSET",
            format!("hash:{}", i),
            "f1",
            format!("hv1-{}", i),
            "f2",
            format!("hv2-{}", i)
        ]));
    }
    for i in 0..10 {
        pipe_cmds.push(json!(["INCR", format!("cnt:{}", i)]));
    }
    let payload = Value::Array(pipe_cmds).to_string();
    let (st, _, res) = http_post_json(http_port_a, "/pipeline", Some("tok-ha-rw"), &payload);
    assert_eq!(st, 200);
    assert_eq!(res.as_array().unwrap().len(), 50);

    // Bump cnt:0 two more times via single POST / to verify multi-segment WAL ordering
    for expected in 2..=3 {
        let (st, _, body) =
            http_post_json(http_port_a, "/", Some("tok-ha-rw"), r#"["INCR", "cnt:0"]"#);
        assert_eq!(st, 200);
        assert_eq!(body["result"], expected);
    }

    // Verify WAL metrics on Node A
    let meter_a = parse_resp_bulk_json(&send_and_read(
        &mut conn_a,
        &format_resp_cmd(&["TENANT.METER", "tenant_ha"]),
    ));
    assert_eq!(meter_a["sync_wal"], true);
    assert_eq!(meter_a["wal_records_written"], 52);
    assert_eq!(meter_a["wal_segments_written"], 3);

    // 3. Simulate Node A failure/partition: execute TENANT.TAKEOVER on fresh Node B!
    let t_failover = Instant::now();
    let takeover_resp = parse_resp_bulk_json(&send_and_read(
        &mut conn_b,
        &format_resp_cmd(&[
            "TENANT.TAKEOVER",
            "tenant_ha",
            "DIR",
            shared_dir.to_str().unwrap(),
            "TOKEN",
            "tok-ha-rw",
            "SYNC_WAL",
            "yes",
        ]),
    ));
    let rto_ms = t_failover.elapsed().as_secs_f64() * 1000.0;
    println!(
        "[SERVERLESS PHASE 3 CROSS-NODE FAILOVER] TENANT.TAKEOVER RTO = {:.2} ms (takeover_us={}, replayed_records={}, new_epoch={})",
        rto_ms,
        takeover_resp["takeover_us"],
        takeover_resp["replayed_records"],
        takeover_resp["epoch"]
    );
    assert_eq!(takeover_resp["status"], "OK");
    assert_eq!(takeover_resp["epoch"], 2);
    assert_eq!(takeover_resp["replayed_records"], 52);
    assert!(
        rto_ms < 1000.0,
        "sub-second failover RTO SLA breached: {:.2}ms",
        rto_ms
    );

    // 4. Verify ALL 50 keys exist with exact values on Node B (RPO = 0!)
    let mut verify_cmds = Vec::with_capacity(50);
    for i in 0..30 {
        verify_cmds.push(json!(["GET", format!("str:{}", i)]));
    }
    for i in 0..10 {
        verify_cmds.push(json!(["HGET", format!("hash:{}", i), "f2"]));
    }
    for i in 0..10 {
        verify_cmds.push(json!(["GET", format!("cnt:{}", i)]));
    }
    let (st, _, verify_res) = http_post_json(
        http_port_b,
        "/pipeline",
        Some("tok-ha-rw"),
        &Value::Array(verify_cmds).to_string(),
    );
    assert_eq!(st, 200);
    let results = verify_res.as_array().unwrap();
    assert_eq!(results.len(), 50);
    for (i, item) in results.iter().enumerate().take(30) {
        assert_eq!(item["result"], format!("val-{}", i));
    }
    for i in 0..10 {
        assert_eq!(results[30 + i]["result"], format!("hv2-{}", i));
    }
    assert_eq!(
        results[40]["result"], "3",
        "cnt:0 must equal 3 after replay"
    );
    for i in 1..10 {
        assert_eq!(results[40 + i]["result"], "1");
    }

    // Verify Node B metering reflects WAL replay
    let meter_b = parse_resp_bulk_json(&send_and_read(
        &mut conn_b,
        &format_resp_cmd(&["TENANT.METER", "tenant_ha"]),
    ));
    assert_eq!(meter_b["wal_replayed_records"], 52);
    assert_eq!(meter_b["epoch"], 2);

    // 5. Split-Brain Prevention: send a stale write to Node A -> must self-demote & return HTTP 409!
    let (st, _, stale_body) = http_post_json(
        http_port_a,
        "/",
        Some("tok-ha-rw"),
        r#"["SET", "str:0", "split-brain-stale-write"]"#,
    );
    assert_eq!(
        st, 409,
        "expected HTTP 409 Conflict from fenced Node A, got {}: {}",
        st, stale_body
    );
    assert!(
        stale_body["error"]
            .as_str()
            .unwrap()
            .contains("FENCED_EPOCH"),
        "expected FENCED_EPOCH error, got: {}",
        stale_body
    );

    // Verify Node A self-demoted to FENCED and incremented fenced_rejects
    let info_a = parse_resp_bulk_json(&send_and_read(
        &mut conn_a,
        &format_resp_cmd(&["TENANT.INFO", "tenant_ha"]),
    ));
    assert_eq!(info_a["state"], "FENCED");
    assert_eq!(info_a["fenced_rejects"], 1);
    assert_eq!(info_a["meter"]["fenced_rejects"], 1);

    // Confirm Node B's value for str:0 was completely untouched (zero split-brain!)
    let (st, _, check_b) =
        http_post_json(http_port_b, "/", Some("tok-ha-rw"), r#"["GET", "str:0"]"#);
    assert_eq!(st, 200);
    assert_eq!(check_b["result"], "val-0");

    let _ = std::fs::remove_dir_all(&shared_dir);
}

#[test]
fn test_e2e_serverless_online_migration_and_chunked_big_key() {
    let (port_a, http_port_a) = (19857, 29857);
    let (port_b, http_port_b) = (19859, 29859);
    start_serverless_server(port_a, http_port_a, 2);
    start_serverless_server(port_b, http_port_b, 2);

    let mut conn_a = TcpStream::connect(format!("127.0.0.1:{}", port_a)).unwrap();
    conn_a
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();

    let shared_dir = std::env::temp_dir().join(format!("rudis_e2e_mig_{}", port_a));
    let _ = std::fs::remove_dir_all(&shared_dir);

    // 1. Create tenant_mig on Node A
    assert_eq!(
        send_and_read(
            &mut conn_a,
            &format_resp_cmd(&[
                "TENANT.CREATE",
                "tenant_mig",
                "TOKEN",
                "tok-mig-rw",
                "SNAPSHOT_DIR",
                shared_dir.to_str().unwrap(),
            ]),
        ),
        "+OK\r\n"
    );

    // 2. Populate 100 String keys (including TTL on s:0), 1 Big Hash (600 fields), 1 Big List (500 elements)
    let mut str_cmds = Vec::with_capacity(100);
    for i in 0..100 {
        if i == 0 {
            str_cmds.push(json!(["SET", "s:0", "str-val-0", "EX", "120"]));
        } else {
            str_cmds.push(json!(["SET", format!("s:{}", i), format!("str-val-{}", i)]));
        }
    }
    let (st, _, res) = http_post_json(
        http_port_a,
        "/pipeline",
        Some("tok-mig-rw"),
        &Value::Array(str_cmds).to_string(),
    );
    assert_eq!(st, 200);
    assert_eq!(res.as_array().unwrap().len(), 100);

    // Big Hash: 600 fields in 6 pipelined HSET batches of 100 fields
    for batch in 0..6 {
        let mut hset_cmd: Vec<Value> = vec![json!("HSET"), json!("big_hash")];
        for j in 0..100 {
            let idx = batch * 100 + j;
            hset_cmd.push(json!(format!("field:{}", idx)));
            hset_cmd.push(json!(format!("hval:{}", idx)));
        }
        let (st, _, body) = http_post_json(
            http_port_a,
            "/",
            Some("tok-mig-rw"),
            &Value::Array(hset_cmd).to_string(),
        );
        assert_eq!(st, 200);
        assert_eq!(body["result"], 100);
    }

    // Big List: 500 elements in exact order elem:0 .. elem:499 via 5 RPUSH batches of 100
    for batch in 0..5 {
        let mut rpush_cmd: Vec<Value> = vec![json!("RPUSH"), json!("big_list")];
        for j in 0..100 {
            let idx = batch * 100 + j;
            rpush_cmd.push(json!(format!("elem:{}", idx)));
        }
        let (st, _, body) = http_post_json(
            http_port_a,
            "/",
            Some("tok-mig-rw"),
            &Value::Array(rpush_cmd).to_string(),
        );
        assert_eq!(st, 200);
        assert_eq!(body["result"], (batch + 1) * 100);
    }

    // Confirm 102 keys exist on Node A before migration
    assert_eq!(
        send_and_read(&mut conn_a, &format_resp_cmd(&["DBSIZE"])),
        ":102\r\n"
    );

    // 3. Execute 3-phase online migration with CHUNK_SIZE 128
    let target_b = format!("127.0.0.1:{}", port_b);
    let t_mig = Instant::now();
    let mig_resp = parse_resp_bulk_json(&send_and_read(
        &mut conn_a,
        &format_resp_cmd(&[
            "TENANT.MIGRATE",
            "tenant_mig",
            "TO",
            &target_b,
            "CHUNK_SIZE",
            "128",
        ]),
    ));
    let wall_ms = t_mig.elapsed().as_secs_f64() * 1000.0;
    println!(
        "[SERVERLESS PHASE 4 ONLINE MIGRATION] keys_migrated={} big_key_chunks_streamed={} new_epoch={} cutover_us={} migration_us={} wall_ms={:.2}ms",
        mig_resp["keys_migrated"],
        mig_resp["big_key_chunks_streamed"],
        mig_resp["new_epoch"],
        mig_resp["cutover_us"],
        mig_resp["migration_us"],
        wall_ms
    );

    assert_eq!(mig_resp["status"], "MIGRATED");
    assert_eq!(mig_resp["keys_migrated"], 102, "mig_resp: {}", mig_resp);
    assert!(
        mig_resp["big_key_chunks_streamed"].as_u64().unwrap() >= 8,
        "expected big_key_chunks_streamed >= 8, got {}",
        mig_resp
    );
    assert!(
        mig_resp["new_epoch"].as_u64().unwrap() >= 2,
        "expected new_epoch >= 2, got {}",
        mig_resp
    );
    assert!(
        mig_resp["migration_us"].as_u64().unwrap() > 0,
        "expected migration_us > 0, got {}",
        mig_resp
    );

    // 4. Verify ALL 100 Strings, ALL 600 Hash fields, and ALL 500 List elements (exact order!) on Node B
    let mut get_strs = Vec::with_capacity(100);
    for i in 0..100 {
        get_strs.push(json!(["GET", format!("s:{}", i)]));
    }
    let (st, _, str_res) = http_post_json(
        http_port_b,
        "/pipeline",
        Some("tok-mig-rw"),
        &Value::Array(get_strs).to_string(),
    );
    assert_eq!(st, 200);
    let str_arr = str_res.as_array().unwrap();
    assert_eq!(str_arr.len(), 100);
    for (i, item) in str_arr.iter().enumerate() {
        assert_eq!(
            item["result"],
            format!("str-val-{}", i),
            "mismatch at s:{}",
            i
        );
    }

    // Verify TTL preserved on s:0
    let (st, _, ttl_s0) = http_post_json(http_port_b, "/", Some("tok-mig-rw"), r#"["TTL", "s:0"]"#);
    assert_eq!(st, 200);
    let rem_ttl = ttl_s0["result"].as_i64().unwrap();
    assert!(
        rem_ttl > 0 && rem_ttl <= 120,
        "unexpected TTL on s:0: {}",
        rem_ttl
    );

    // Verify Big Hash: HLEN == 600 + spot checks across chunks
    let (st, _, hlen_res) = http_post_json(
        http_port_b,
        "/",
        Some("tok-mig-rw"),
        r#"["HLEN", "big_hash"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(hlen_res["result"], 600);

    let (st, _, hspot) = http_post_json(
        http_port_b,
        "/pipeline",
        Some("tok-mig-rw"),
        r#"[["HGET", "big_hash", "field:0"], ["HGET", "big_hash", "field:150"], ["HGET", "big_hash", "field:350"], ["HGET", "big_hash", "field:599"]]"#,
    );
    assert_eq!(st, 200);
    let hspot_arr = hspot.as_array().unwrap();
    assert_eq!(hspot_arr[0]["result"], "hval:0");
    assert_eq!(hspot_arr[1]["result"], "hval:150");
    assert_eq!(hspot_arr[2]["result"], "hval:350");
    assert_eq!(hspot_arr[3]["result"], "hval:599");

    // Verify Big List: LLEN == 500 + exact order via LRANGE 0 -1
    let (st, _, llen_res) = http_post_json(
        http_port_b,
        "/",
        Some("tok-mig-rw"),
        r#"["LLEN", "big_list"]"#,
    );
    assert_eq!(st, 200);
    assert_eq!(llen_res["result"], 500);

    let (st, _, lrange_res) = http_post_json(
        http_port_b,
        "/",
        Some("tok-mig-rw"),
        r#"["LRANGE", "big_list", "0", "-1"]"#,
    );
    assert_eq!(st, 200);
    let list_items = lrange_res["result"].as_array().unwrap();
    assert_eq!(list_items.len(), 500);
    for (i, item) in list_items.iter().enumerate() {
        assert_eq!(
            item.as_str().unwrap(),
            format!("elem:{}", i),
            "list order mismatch at index {}",
            i
        );
    }

    // 5. Verify Source Node A asynchronously evicted all 102 keys
    let mut evicted = false;
    for _ in 0..100 {
        if send_and_read(&mut conn_a, &format_resp_cmd(&["DBSIZE"])) == ":0\r\n" {
            evicted = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        evicted,
        "expected Node A to asynchronously evict all migrated keys"
    );

    // 6. Verify Source Node A rejects stale writes with HTTP 307 + X-Rudis-Owner + FENCED/-MOVED
    let (st, hdrs, stale_body) = http_post_json(
        http_port_a,
        "/",
        Some("tok-mig-rw"),
        r#"["SET", "s:0", "stale-after-migrate"]"#,
    );
    assert_eq!(
        st, 307,
        "expected HTTP 307 Temporary Redirect from migrated Node A, got {}: {}",
        st, stale_body
    );
    assert!(
        hdrs.to_ascii_lowercase()
            .contains(&format!("x-rudis-owner: {}", target_b)),
        "expected X-Rudis-Owner header, got: {}",
        hdrs
    );
    assert!(
        stale_body["error"].as_str().unwrap().contains("FENCED")
            && stale_body["error"].as_str().unwrap().contains("-MOVED"),
        "expected FENCED / -MOVED error body, got: {}",
        stale_body
    );
    assert_eq!(stale_body["migrated_to"], target_b);

    // 7. Verify TENANT.INFO & TENANT.METER migration telemetry on Node A
    let info_a = parse_resp_bulk_json(&send_and_read(
        &mut conn_a,
        &format_resp_cmd(&["TENANT.INFO", "tenant_mig"]),
    ));
    assert_eq!(info_a["state"], "FENCED");
    assert_eq!(info_a["migrated_to"], target_b);
    assert_eq!(info_a["migrations_completed"], 1);
    assert!(info_a["big_key_chunks_streamed"].as_u64().unwrap() >= 8);
    assert!(info_a["last_migration_us"].as_u64().unwrap() > 0);

    let meter_a = parse_resp_bulk_json(&send_and_read(
        &mut conn_a,
        &format_resp_cmd(&["TENANT.METER", "tenant_mig"]),
    ));
    assert_eq!(meter_a["migrations_completed"], 1);
    assert!(meter_a["big_key_chunks_streamed"].as_u64().unwrap() >= 8);
    assert!(meter_a["last_migration_us"].as_u64().unwrap() > 0);

    let _ = std::fs::remove_dir_all(&shared_dir);
}
