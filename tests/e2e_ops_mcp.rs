//! End-to-end tests for the 7-Tool Ops MCP Auto-Troubleshooting Suite over live Rudis TCP.

#![cfg(feature = "mcp")]

#[macro_use]
mod common;
use common::*;

use serde_json::Value;
use std::net::TcpStream;
use std::time::Duration;

fn parse_resp_bulk_json(resp: &str) -> Value {
    // Expects RESP bulk string `$<len>\r\n<json>\r\n`
    let after_header = resp
        .find("\r\n")
        .map(|i| &resp[i + 2..])
        .unwrap_or(resp)
        .trim_end_matches("\r\n");
    serde_json::from_str(after_header)
        .unwrap_or_else(|e| panic!("failed to parse JSON from RESP reply ({}): {}", e, resp))
}

#[test]
fn test_e2e_ops_mcp_suite() {
    let port = 19277;
    start_test_server(port, 2);

    let mut client = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // 1. MCP.TOOLS lists all 7 Ops MCP tools alongside the 11 data-plane tools
    let tools_resp = send_and_read(&mut client, &format_resp_cmd(&["MCP.TOOLS"]));
    for tool in [
        "rudis_kv_get",
        "rudis_diagnose_all",
        "rudis_inspect_hotspots",
        "rudis_inspect_slowlog",
        "rudis_inspect_memory",
        "rudis_inspect_observability",
        "rudis_inspect_cdc_and_replication",
        "rudis_safe_remediate",
    ] {
        assert!(
            tools_resp.contains(tool),
            "MCP.TOOLS missing '{}': {}",
            tool,
            tools_resp
        );
    }

    // 2. MCP.CALL rudis_diagnose_all '{"focus":"all"}'
    let diag_raw = send_and_read(
        &mut client,
        &format_resp_cmd(&["MCP.CALL", "rudis_diagnose_all", r#"{"focus":"all"}"#]),
    );
    let diag_env = parse_resp_bulk_json(&diag_raw);
    assert_eq!(diag_env["isError"], false, "diag error: {}", diag_env);
    let diag = &diag_env["structuredContent"];
    assert!(
        matches!(
            diag["status"].as_str(),
            Some("HEALTHY" | "WARN" | "CRITICAL")
        ),
        "unexpected status: {}",
        diag
    );
    assert_eq!(diag["focus"], "all");
    assert!(diag["findings"].is_array());
    assert!(diag["recommended_actions"].is_array());
    assert!(diag["signals"]["autotune"].is_object());
    assert!(diag["signals"]["tsdb_cardinality"].is_object());
    assert!(diag["signals"]["observability"].is_object());
    assert!(diag["signals"]["cdc"].is_array());
    assert!(diag["signals"]["hot_cache_enabled"].is_boolean());
    assert!(diag["signals"]["hot_slot_rebalance_enabled"].is_boolean());

    // 3. MCP.CALL rudis_inspect_memory '{}'
    let mem_raw = send_and_read(
        &mut client,
        &format_resp_cmd(&["MCP.CALL", "rudis_inspect_memory", "{}"]),
    );
    let mem_env = parse_resp_bulk_json(&mem_raw);
    assert_eq!(mem_env["isError"], false, "mem error: {}", mem_env);
    let mem = &mem_env["structuredContent"];
    assert!(
        mem["memory_doctor"].is_string(),
        "expected MEMORY DOCTOR text: {}",
        mem
    );
    assert!(
        mem["memory_stats"]["used_memory"].is_i64() || mem["memory_stats"]["used_memory"].is_u64(),
        "expected live MEMORY STATS object: {}",
        mem
    );
    assert!(mem["tsdb_cardinality"]["max_series"].is_u64());
    assert!(mem["tsdb_cardinality"]["top_metrics"].is_array());

    // 4. MCP.CALL rudis_inspect_observability '{}' (summary) & with trace_id (correlate)
    let obs_raw = send_and_read(
        &mut client,
        &format_resp_cmd(&["MCP.CALL", "rudis_inspect_observability", "{}"]),
    );
    let obs_env = parse_resp_bulk_json(&obs_raw);
    assert_eq!(obs_env["isError"], false, "obs error: {}", obs_env);
    assert_eq!(obs_env["structuredContent"]["mode"], "summary");
    assert!(obs_env["structuredContent"]["health"]["traces_in_ram"].is_u64());
    assert!(obs_env["structuredContent"]["recent_logs"].is_array());

    let corr_raw = send_and_read(
        &mut client,
        &format_resp_cmd(&[
            "MCP.CALL",
            "rudis_inspect_observability",
            r#"{"trace_id":"trace-ops-e2e-none"}"#,
        ]),
    );
    let corr_env = parse_resp_bulk_json(&corr_raw);
    assert_eq!(corr_env["isError"], false);
    assert_eq!(corr_env["structuredContent"]["mode"], "correlate");
    assert_eq!(
        corr_env["structuredContent"]["trace_id"],
        "trace-ops-e2e-none"
    );

    // 5. rudis_inspect_hotspots, rudis_inspect_slowlog, rudis_inspect_cdc_and_replication
    let hs_env = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&["MCP.CALL", "rudis_inspect_hotspots", "{}"]),
    ));
    assert_eq!(hs_env["isError"], false);
    assert!(hs_env["structuredContent"]["hot_key_cache_enabled"].is_boolean());

    let sl_env = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&["MCP.CALL", "rudis_inspect_slowlog", r#"{"count":5}"#]),
    ));
    assert_eq!(sl_env["isError"], false);
    assert!(sl_env["structuredContent"]["entries"].is_array());
    assert!(sl_env["structuredContent"]["autotune_diagnoses"]["recent"].is_array());

    let rep_env = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&["MCP.CALL", "rudis_inspect_cdc_and_replication", "{}"]),
    ));
    assert_eq!(rep_env["isError"], false);
    assert!(rep_env["structuredContent"]["replication"]["online_replicas"].is_u64());
    assert!(rep_env["structuredContent"]["cdc_subscriptions"].is_array());

    // 6. MCP.CALL rudis_safe_remediate: dry_run=true (default), dry_run=false, and blocked param
    // 6a. dry_run=true (explicit) previews without mutating max-keys-scan-limit
    let dry_env = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&[
            "MCP.CALL",
            "rudis_safe_remediate",
            r#"{"parameter":"max-keys-scan-limit","value":"4321","dry_run":true}"#,
        ]),
    ));
    assert_eq!(dry_env["isError"], false, "dry_run error: {}", dry_env);
    assert_eq!(dry_env["structuredContent"]["dry_run"], true);
    assert_eq!(
        dry_env["structuredContent"]["would_apply"]["parameter"],
        "max-keys-scan-limit"
    );
    assert_eq!(dry_env["structuredContent"]["would_apply"]["value"], "4321");

    // 6b. dry_run=false applies allowlisted CONFIG SET param cleanly
    let apply_env = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&[
            "MCP.CALL",
            "rudis_safe_remediate",
            r#"{"parameter":"max-keys-scan-limit","value":"4321","dry_run":false}"#,
        ]),
    ));
    assert_eq!(apply_env["isError"], false, "apply error: {}", apply_env);
    assert_eq!(apply_env["structuredContent"]["applied"], true);
    assert_eq!(
        apply_env["structuredContent"]["parameter"],
        "max-keys-scan-limit"
    );
    assert_eq!(apply_env["structuredContent"]["value"], "4321");

    let cfg_get = send_and_read(
        &mut client,
        &format_resp_cmd(&["CONFIG", "GET", "max-keys-scan-limit"]),
    );
    assert!(
        cfg_get.contains("4321"),
        "expected CONFIG GET max-keys-scan-limit to reflect 4321, got: {}",
        cfg_get
    );

    // 6c. dry_run=false applies obs-tail-sample-rate-pct directly
    let orig_rate = rudis::observability::obs_tail_sample_rate_pct();
    let obs_apply = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&[
            "MCP.CALL",
            "rudis_safe_remediate",
            r#"{"parameter":"obs-tail-sample-rate-pct","value":"25","dry_run":false}"#,
        ]),
    ));
    assert_eq!(obs_apply["isError"], false, "obs apply: {}", obs_apply);
    assert_eq!(obs_apply["structuredContent"]["applied"], true);
    assert_eq!(rudis::observability::obs_tail_sample_rate_pct(), 25);
    rudis::observability::set_obs_tail_sample_rate_pct(orig_rate);

    // 6d. Rejected dangerous parameter returns isError: true
    let deny_env = parse_resp_bulk_json(&send_and_read(
        &mut client,
        &format_resp_cmd(&[
            "MCP.CALL",
            "rudis_safe_remediate",
            r#"{"parameter":"FLUSHALL","value":"now","dry_run":false}"#,
        ]),
    ));
    assert_eq!(
        deny_env["isError"], true,
        "FLUSHALL must be blocked: {}",
        deny_env
    );
    assert!(
        deny_env["structuredContent"]["error"]
            .as_str()
            .unwrap_or("")
            .contains("allowlist"),
        "expected clear allowlist denial message: {}",
        deny_env
    );

    // 7. MCP.RPC JSON-RPC 2.0 tools/call for rudis_diagnose_all
    let rpc_raw = send_and_read(
        &mut client,
        &format_resp_cmd(&[
            "MCP.RPC",
            r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"rudis_diagnose_all","arguments":{"focus":"memory"}}}"#,
        ]),
    );
    let rpc = parse_resp_bulk_json(&rpc_raw);
    assert_eq!(rpc["id"], 7);
    assert_eq!(rpc["result"]["isError"], false);
    assert_eq!(rpc["result"]["structuredContent"]["focus"], "memory");
}

fn post_mcp_http(http_port: u16, req_json: &str) -> Value {
    let raw = http_call_json(http_port, "POST", "/mcp", Some(req_json));
    assert!(
        raw.starts_with("HTTP/1.1 200 OK\r\n"),
        "expected HTTP 200 OK from POST /mcp, got: {}",
        raw
    );
    assert!(
        raw.to_ascii_lowercase()
            .contains("content-type: application/json"),
        "expected application/json Content-Type, got: {}",
        raw
    );
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or(&raw);
    serde_json::from_str(body)
        .unwrap_or_else(|e| panic!("failed to parse JSON from HTTP /mcp ({}): {}", e, raw))
}

#[test]
fn test_e2e_ops_mcp_http_jsonrpc_endpoint() {
    let port = 19278;
    let http_port = 19279;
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
        std::thread::sleep(Duration::from_millis(25));
    }

    // 1. initialize
    let init = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
    );
    assert_eq!(init["jsonrpc"], "2.0");
    assert_eq!(init["id"], 1);
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");
    assert!(init["result"]["capabilities"]["tools"].is_object());
    assert_eq!(init["result"]["serverInfo"]["name"], "rudis");

    // 2. notifications/initialized & ping
    let notif = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":2,"method":"notifications/initialized"}"#,
    );
    assert_eq!(notif["result"], serde_json::json!({}));
    let ping = post_mcp_http(http_port, r#"{"jsonrpc":"2.0","id":3,"method":"ping"}"#);
    assert_eq!(ping["result"], serde_json::json!({}));

    // 3. tools/list returns all 18 tools (11 data-plane + 7 Ops)
    let list = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/list"}"#,
    );
    let tools = list["result"]["tools"]
        .as_array()
        .expect("tools/list must return tools array");
    assert_eq!(
        tools.len(),
        18,
        "expected 18 MCP tools, got {}",
        tools.len()
    );
    for expected in [
        "rudis_kv_get",
        "rudis_diagnose_all",
        "rudis_inspect_hotspots",
        "rudis_inspect_slowlog",
        "rudis_inspect_memory",
        "rudis_inspect_observability",
        "rudis_inspect_cdc_and_replication",
        "rudis_safe_remediate",
    ] {
        assert!(
            tools.iter().any(|t| t["name"] == expected),
            "tools/list missing '{}'",
            expected
        );
    }

    // 4. tools/call rudis_diagnose_all (zero-hop in-process)
    let diag = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"rudis_diagnose_all","arguments":{"focus":"all"}}}"#,
    );
    assert_eq!(diag["id"], 5);
    assert_eq!(diag["result"]["isError"], false, "diag error: {}", diag);
    let sc = &diag["result"]["structuredContent"];
    assert!(matches!(
        sc["status"].as_str(),
        Some("HEALTHY" | "WARN" | "CRITICAL")
    ));
    assert_eq!(sc["focus"], "all");
    assert!(sc["signals"]["autotune"].is_object());

    // 5. tools/call rudis_safe_remediate dry-run preview
    let dry = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"rudis_safe_remediate","arguments":{"parameter":"hot-key-cache","value":"yes","dry_run":true}}}"#,
    );
    assert_eq!(dry["id"], 6);
    assert_eq!(dry["result"]["isError"], false, "dry_run error: {}", dry);
    assert_eq!(dry["result"]["structuredContent"]["dry_run"], true);
    assert_eq!(
        dry["result"]["structuredContent"]["would_apply"]["parameter"],
        "hot-key-cache"
    );
    assert_eq!(
        dry["result"]["structuredContent"]["would_apply"]["value"],
        "yes"
    );

    // 6. tools/call rudis_safe_remediate blocks FLUSHALL
    let deny = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"rudis_safe_remediate","arguments":{"parameter":"FLUSHALL","value":"now","dry_run":false}}}"#,
    );
    assert_eq!(deny["id"], 7);
    assert_eq!(
        deny["result"]["isError"], true,
        "FLUSHALL must be blocked: {}",
        deny
    );
    assert!(
        deny["result"]["structuredContent"]["error"]
            .as_str()
            .unwrap_or("")
            .contains("allowlist"),
        "expected allowlist denial error: {}",
        deny
    );

    // 7. tools/call data-plane loopback forward (rudis_kv_set + rudis_kv_get)
    let set_res = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"rudis_kv_set","arguments":{"key":"mcp:http:k","value":"hello-mcp"}}}"#,
    );
    assert_eq!(set_res["id"], 8);
    assert_eq!(
        set_res["result"]["isError"], false,
        "set error: {}",
        set_res
    );

    let get_res = post_mcp_http(
        http_port,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"rudis_kv_get","arguments":{"key":"mcp:http:k"}}}"#,
    );
    assert_eq!(get_res["id"], 9);
    assert_eq!(
        get_res["result"]["isError"], false,
        "get error: {}",
        get_res
    );
    assert_eq!(get_res["result"]["structuredContent"], "hello-mcp");
}
