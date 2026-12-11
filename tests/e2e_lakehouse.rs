//! End-to-end tests for Stage 1 Lightweight Lakehouse (Delta Lake + Iceberg REST Catalog),
//! 3-tier snapshot-aware cache, file-level Min/Max pruning, and `LH.MATERIALIZE`.

#[macro_use]
mod common;
use common::*;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rudis::parquet_export::{
    ColumnData, CompressionCodec, ParquetColumn, write_parquet_with_codec,
};

struct RespTestClient {
    stream: TcpStream,
}

impl RespTestClient {
    fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Self { stream }
    }

    fn cmd_str(&mut self, args: &[&str]) -> String {
        let mut req = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            req.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            req.extend_from_slice(a.as_bytes());
            req.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&req).unwrap();
        self.stream.flush().unwrap();
        let mut buf = [0u8; 16384];
        let n = self.stream.read(&mut buf).unwrap();
        String::from_utf8_lossy(&buf[..n]).to_string()
    }
}

fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn make_temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rudis_e2e_lh_{}_{}",
        tag,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_orders_parquet(path: &Path, ids: Vec<i64>, users: Vec<String>, amounts: Vec<f64>) {
    let cols = vec![
        ParquetColumn {
            name: "order_id".to_string(),
            data: ColumnData::Int64(ids),
        },
        ParquetColumn {
            name: "user_name".to_string(),
            data: ColumnData::Utf8(users),
        },
        ParquetColumn {
            name: "amount".to_string(),
            data: ColumnData::Double(amounts),
        },
    ];
    let bytes = write_parquet_with_codec(&cols, CompressionCodec::Gzip);
    std::fs::write(path, bytes).unwrap();
}

#[test]
fn test_delta_lake_e2e_query_cache_materialize_and_incremental_refresh() {
    let port = free_port();
    start_test_server(port, 2);
    let mut c = RespTestClient::connect(port);

    let dir = make_temp_dir("delta_e2e");
    let log_dir = dir.join("_delta_log");
    std::fs::create_dir_all(&log_dir).unwrap();

    write_orders_parquet(
        &dir.join("part-0000.parquet"),
        vec![1, 2, 3],
        vec!["alice".into(), "bob".into(), "alice".into()],
        vec![10.0, 20.0, 30.0],
    );
    write_orders_parquet(
        &dir.join("part-0001.parquet"),
        vec![100, 101],
        vec!["carol".into(), "dave".into()],
        vec![500.0, 250.0],
    );

    let commit0 = format!(
        "{}\n{}\n{}\n",
        r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"order_id\"},{\"name\":\"user_name\"},{\"name\":\"amount\"}]}"}}"#,
        r#"{"add":{"path":"part-0000.parquet","size":512,"stats":"{\"numRecords\":3,\"minValues\":{\"order_id\":1,\"amount\":10.0},\"maxValues\":{\"order_id\":3,\"amount\":30.0}}"}}"#,
        r#"{"add":{"path":"part-0001.parquet","size":512,"stats":"{\"numRecords\":2,\"minValues\":{\"order_id\":100,\"amount\":250.0},\"maxValues\":{\"order_id\":101,\"amount\":500.0}}"}}"#
    );
    std::fs::write(log_dir.join("00000000000000000000.json"), commit0).unwrap();

    // 1. LH.ATTACH + LH.LIST
    let attach = c.cmd_str(&[
        "LH.ATTACH",
        "orders",
        "FORMAT",
        "delta",
        "URI",
        dir.to_str().unwrap(),
        "REFRESH_MS",
        "60000",
    ]);
    assert!(
        attach.contains("OK snapshot=0 files=2"),
        "unexpected LH.ATTACH reply: {}",
        attach
    );

    let list = c.cmd_str(&["LH.LIST"]);
    assert!(
        list.contains("orders"),
        "expected orders in LH.LIST: {}",
        list
    );

    // 2. LH.EXPLAIN verifies Min/Max pruning before running query
    let explain = c.cmd_str(&[
        "LH.EXPLAIN",
        "orders",
        "SELECT order_id, user_name FROM orders WHERE order_id >= 100",
    ]);
    assert!(
        explain.contains("\"files_pruned_by_stats\":1"),
        "explain: {}",
        explain
    );
    assert!(
        explain.contains("\"l1_cache_hit\":false"),
        "explain: {}",
        explain
    );

    // 3. Cold LH.QUERY -> MISS, 1 file pruned, 1 scanned
    let q1 = c.cmd_str(&[
        "LH.QUERY",
        "orders",
        "SELECT order_id, user_name FROM orders WHERE order_id >= 100 ORDER BY order_id ASC",
    ]);
    assert!(q1.contains("carol") && q1.contains("dave"), "q1: {}", q1);
    assert!(q1.contains("MISS"), "q1 should be L1 MISS: {}", q1);
    assert!(q1.contains("files_pruned\r\n$1\r\n1"), "q1: {}", q1);

    // 4. Repeat LH.QUERY with different casing/whitespace -> L1_HIT!
    let q2 = c.cmd_str(&[
        "LH.QUERY",
        "orders",
        "select   order_id , user_name from orders where order_id >= 100 order by order_id asc",
    ]);
    assert!(q2.contains("L1_HIT"), "q2 should be L1_HIT: {}", q2);
    assert!(q2.contains("carol") && q2.contains("dave"), "q2: {}", q2);

    // 5. LH.MATERIALIZE writes rows into native Rudis Hashes
    let mat1 = c.cmd_str(&[
        "LH.MATERIALIZE",
        "orders",
        "SELECT order_id, user_name, amount FROM orders",
        "PREFIX",
        "order:",
        "PK",
        "order_id",
    ]);
    assert_eq!(mat1, ":5\r\n", "expected 5 materialized rows, got {}", mat1);

    let h = c.cmd_str(&["HGET", "order:100", "user_name"]);
    assert!(
        h.contains("carol"),
        "expected carol in materialized hash: {}",
        h
    );

    // Calling LH.MATERIALIZE again on unchanged snapshot is an instant 0-row no-op
    let mat_noop = c.cmd_str(&[
        "LH.MATERIALIZE",
        "orders",
        "SELECT order_id, user_name, amount FROM orders",
        "PREFIX",
        "order:",
        "PK",
        "order_id",
    ]);
    assert_eq!(mat_noop, ":0\r\n", "expected 0-row no-op on same snapshot");

    // 6. Commit Delta v1 adding part-0002 -> incremental materialize writes ONLY the 2 new rows!
    write_orders_parquet(
        &dir.join("part-0002.parquet"),
        vec![200, 201],
        vec!["eve".into(), "frank".into()],
        vec![900.0, 1200.0],
    );
    let commit1 = r#"{"add":{"path":"part-0002.parquet","size":256,"stats":"{\"numRecords\":2,\"minValues\":{\"order_id\":200,\"amount\":900.0},\"maxValues\":{\"order_id\":201,\"amount\":1200.0}}"}}"#;
    std::fs::write(log_dir.join("00000000000000000001.json"), commit1).unwrap();

    let mat2 = c.cmd_str(&[
        "LH.MATERIALIZE",
        "orders",
        "SELECT order_id, user_name, amount FROM orders",
        "PREFIX",
        "order:",
        "PK",
        "order_id",
    ]);
    assert_eq!(
        mat2, ":2\r\n",
        "expected incremental materialize to write only 2 new rows, got {}",
        mat2
    );
    let h2 = c.cmd_str(&["HGET", "order:201", "user_name"]);
    assert!(
        h2.contains("frank"),
        "expected frank in materialized hash: {}",
        h2
    );

    // 7. LH.STATS + LH.DROP
    let stats = c.cmd_str(&["LH.STATS"]);
    assert!(stats.contains("\"l1_hits\":1"), "stats: {}", stats);
    assert!(
        stats.contains("\"materialize_rows_written\":7"),
        "stats: {}",
        stats
    );

    let drop = c.cmd_str(&["LH.DROP", "orders"]);
    assert_eq!(drop, ":1\r\n");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_iceberg_rest_catalog_http_e2e() {
    let port = free_port();
    start_test_server(port, 2);
    let mut c = RespTestClient::connect(port);

    // Build real GZIP Parquet bytes in memory for our mock Iceberg REST Catalog HTTP server
    let p1 = write_parquet_with_codec(
        &[
            ParquetColumn {
                name: "region".to_string(),
                data: ColumnData::Utf8(vec!["us".into(), "eu".into(), "us".into()]),
            },
            ParquetColumn {
                name: "revenue".to_string(),
                data: ColumnData::Double(vec![100.0, 250.0, 150.0]),
            },
        ],
        CompressionCodec::Gzip,
    );

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_port = listener.local_addr().unwrap().port();
    let base_url = format!("http://127.0.0.1:{}", http_port);

    let meta_json = format!(
        r#"{{
            "metadata": {{
                "format-version": 2,
                "location": "{}",
                "current-snapshot-id": 9001,
                "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "region"}}, {{"id": 2, "name": "revenue"}}]}}],
                "snapshots": [{{"snapshot-id": 9001, "manifest-list": "metadata/ml.json"}}]
            }}
        }}"#,
        base_url
    );
    let ml_json = r#"["metadata/m1.json"]"#.to_string();
    let m1_json = r#"{
        "entries": [
            {"status": 1, "data_file": {"content": 0, "file_path": "data/p1.parquet", "file_size_in_bytes": 512, "record_count": 3}}
        ]
    }"#
    .to_string();

    let mut routes: HashMap<String, Vec<u8>> = HashMap::new();
    routes.insert(
        "/v1/namespaces/analytics/tables/events".to_string(),
        meta_json.into_bytes(),
    );
    routes.insert("/metadata/ml.json".to_string(), ml_json.into_bytes());
    routes.insert("/metadata/m1.json".to_string(), m1_json.into_bytes());
    routes.insert("/data/p1.parquet".to_string(), p1);

    let stop = Arc::new(AtomicBool::new(false));
    let stop_srv = Arc::clone(&stop);
    let routes_arc = Arc::new(routes);
    listener.set_nonblocking(true).unwrap();

    let srv = thread::spawn(move || {
        while !stop_srv.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut req = [0u8; 4096];
                    if let Ok(n) = stream.read(&mut req) {
                        let req_str = String::from_utf8_lossy(&req[..n]);
                        let path = req_str
                            .lines()
                            .next()
                            .and_then(|l| l.split_whitespace().nth(1))
                            .unwrap_or("/");
                        if let Some(body) = routes_arc.get(path) {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(hdr.as_bytes());
                            let _ = stream.write_all(body);
                        } else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    let catalog_uri = format!("{}/v1/namespaces/analytics/tables/events", base_url);
    let attach = c.cmd_str(&[
        "LH.ATTACH",
        "events",
        "FORMAT",
        "iceberg",
        "URI",
        &catalog_uri,
    ]);
    assert!(
        attach.contains("OK snapshot=9001 files=1"),
        "unexpected Iceberg REST attach: {}",
        attach
    );

    let q = c.cmd_str(&[
        "LH.QUERY",
        "events",
        "SELECT region, SUM(revenue) AS total FROM events GROUP BY region ORDER BY total DESC",
    ]);
    assert!(
        q.contains("us") && q.contains("250.0"),
        "unexpected agg: {}",
        q
    );

    // Second query hits L1 cache even without touching HTTP server
    let q_hit = c.cmd_str(&[
        "LH.QUERY",
        "events",
        "SELECT region, SUM(revenue) AS total FROM events GROUP BY region ORDER BY total DESC",
    ]);
    assert!(q_hit.contains("L1_HIT"), "expected L1_HIT: {}", q_hit);

    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();
}

#[test]
fn test_lakehouse_cold_vs_l1_cache_benchmark() {
    let port = free_port();
    start_test_server(port, 2);
    let mut c = RespTestClient::connect(port);

    let dir = make_temp_dir("bench");
    let log_dir = dir.join("_delta_log");
    std::fs::create_dir_all(&log_dir).unwrap();

    let mut log_lines = String::from(
        "{\"metaData\":{\"schemaString\":\"{\\\"fields\\\":[{\\\"name\\\":\\\"order_id\\\"},{\\\"name\\\":\\\"user_name\\\"},{\\\"name\\\":\\\"amount\\\"}]}\"}}\n",
    );
    // 20 GZIP Parquet files x 1,000 rows = 20,000 rows
    for f in 0..20i64 {
        let base = f * 1_000;
        let ids: Vec<i64> = (base..base + 1_000).collect();
        let users: Vec<String> = (0..1_000).map(|i| format!("user_{}", i % 50)).collect();
        let amounts: Vec<f64> = (0..1_000).map(|i| (i as f64) * 1.5).collect();
        let fname = format!("part-{:04}.parquet", f);
        write_orders_parquet(&dir.join(&fname), ids, users, amounts);
        log_lines.push_str(&format!(
            "{{\"add\":{{\"path\":\"{}\",\"size\":4096,\"stats\":\"{{\\\"numRecords\\\":1000,\\\"minValues\\\":{{\\\"order_id\\\":{}}},\\\"maxValues\\\":{{\\\"order_id\\\":{}}}}}\"}}}}\n",
            fname,
            base,
            base + 999
        ));
    }
    std::fs::write(log_dir.join("00000000000000000000.json"), log_lines).unwrap();

    let attach = c.cmd_str(&[
        "LH.ATTACH",
        "bench_orders",
        "FORMAT",
        "delta",
        "URI",
        dir.to_str().unwrap(),
        "REFRESH_MS",
        "60000",
    ]);
    assert!(
        attach.contains("OK snapshot=0 files=20"),
        "attach: {}",
        attach
    );

    let sql = "SELECT order_id, user_name, amount FROM bench_orders WHERE order_id = 15420";

    // Cold query (reads disk + decompresses 1 surviving file, prunes 19/20 files)
    let t0 = Instant::now();
    let r_cold = c.cmd_str(&["LH.QUERY", "bench_orders", sql]);
    let cold_us = t0.elapsed().as_micros();
    assert!(r_cold.contains("15420") && r_cold.contains("MISS"));
    assert!(
        r_cold.contains("files_pruned\r\n$2\r\n19"),
        "r_cold: {}",
        r_cold
    );

    // L3/L2 warm query (CACHE bypass -> skips L1, hits L3 Parquet bytes + L2 Footer)
    let t1 = Instant::now();
    let r_l3 = c.cmd_str(&["LH.QUERY", "bench_orders", sql, "CACHE", "bypass"]);
    let l3_us = t1.elapsed().as_micros();
    assert!(r_l3.contains("15420"));

    // L1 warm query (50 iterations average)
    let t2 = Instant::now();
    for _ in 0..50 {
        let r_l1 = c.cmd_str(&["LH.QUERY", "bench_orders", sql]);
        assert!(r_l1.contains("L1_HIT"));
    }
    let l1_avg_us = t2.elapsed().as_micros() / 50;

    eprintln!(
        "[Lakehouse Bench 20k rows / 20 GZIP Parquet files] cold(pruned 19/20)={}us, L3+L2={}us, L1_avg={}us",
        cold_us, l3_us, l1_avg_us
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "lakehouse-sql")]
#[test]
fn test_datafusion_multi_table_join_cte_window_and_l1_cache_e2e() {
    let port = free_port();
    start_test_server(port, 2);
    let mut c = RespTestClient::connect(port);

    let orders_dir = make_temp_dir("df_orders");
    let users_dir = make_temp_dir("df_users");
    std::fs::create_dir_all(orders_dir.join("_delta_log")).unwrap();
    std::fs::create_dir_all(users_dir.join("_delta_log")).unwrap();

    write_orders_parquet(
        &orders_dir.join("o1.parquet"),
        vec![1, 2, 3],
        vec!["alice".into(), "bob".into(), "alice".into()],
        vec![100.0, 250.0, 400.0],
    );
    let orders_log = format!(
        "{}\n{}\n",
        r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"order_id\"},{\"name\":\"user_name\"},{\"name\":\"amount\"}]}"}}"#,
        r#"{"add":{"path":"o1.parquet","size":512,"stats":"{\"numRecords\":3}"}}"#
    );
    std::fs::write(
        orders_dir.join("_delta_log/00000000000000000000.json"),
        orders_log,
    )
    .unwrap();

    let users_parquet = write_parquet_with_codec(
        &[
            ParquetColumn {
                name: "user_name".to_string(),
                data: ColumnData::Utf8(vec!["alice".into(), "bob".into()]),
            },
            ParquetColumn {
                name: "tier".to_string(),
                data: ColumnData::Utf8(vec!["platinum".into(), "gold".into()]),
            },
        ],
        CompressionCodec::Gzip,
    );
    std::fs::write(users_dir.join("u1.parquet"), users_parquet).unwrap();
    let users_log = format!(
        "{}\n{}\n",
        r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"user_name\"},{\"name\":\"tier\"}]}"}}"#,
        r#"{"add":{"path":"u1.parquet","size":256,"stats":"{\"numRecords\":2}"}}"#
    );
    std::fs::write(
        users_dir.join("_delta_log/00000000000000000000.json"),
        users_log,
    )
    .unwrap();

    let a1 = c.cmd_str(&[
        "LH.ATTACH",
        "df_orders",
        "FORMAT",
        "delta",
        "URI",
        orders_dir.to_str().unwrap(),
    ]);
    assert!(a1.contains("OK snapshot=0"), "a1: {}", a1);
    let a2 = c.cmd_str(&[
        "LH.ATTACH",
        "df_users",
        "FORMAT",
        "delta",
        "URI",
        users_dir.to_str().unwrap(),
    ]);
    assert!(a2.contains("OK snapshot=0"), "a2: {}", a2);

    // Multi-table JOIN + CTE + HAVING (automatically falls back from Stage 1 to DataFusion!)
    let join_sql = "WITH totals AS (SELECT user_name, SUM(amount) AS total_spend FROM df_orders GROUP BY user_name) \
                    SELECT t.user_name, u.tier, t.total_spend \
                    FROM totals t JOIN df_users u ON t.user_name = u.user_name \
                    WHERE t.total_spend > 200 ORDER BY t.total_spend DESC";
    let r1 = c.cmd_str(&["LH.QUERY", "df_orders", join_sql]);
    assert!(
        r1.contains("alice") && r1.contains("platinum") && r1.contains("500"),
        "expected JOIN result with alice/platinum/500, got: {}",
        r1
    );
    assert!(r1.contains("MISS"), "first JOIN should be L1 MISS: {}", r1);

    // Second identical JOIN hits multi-table L1 cache!
    let r2 = c.cmd_str(&["LH.QUERY", "df_orders", join_sql]);
    assert!(
        r2.contains("L1_HIT"),
        "second JOIN should hit L1 cache: {}",
        r2
    );

    // LH.STATS confirms datafusion_enabled=true
    let stats = c.cmd_str(&["LH.STATS"]);
    assert!(
        stats.contains("\"datafusion_enabled\":true"),
        "expected datafusion_enabled=true: {}",
        stats
    );

    let _ = std::fs::remove_dir_all(&orders_dir);
    let _ = std::fs::remove_dir_all(&users_dir);
}
