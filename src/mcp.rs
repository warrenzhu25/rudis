//! Built-in Model Context Protocol (MCP) server engine (`MCP.TOOLS`, `MCP.CALL`, `MCP.RPC`).
//!
//! Exposes Rudis KV, Semantic Cache, Vector Sets, Agent Memory/Checkpoints, RediSearch,
//! and the 7-Tool Ops Auto-Troubleshooting Suite as native MCP tools speaking both
//! RESP (`MCP.TOOLS`, `MCP.CALL`) and JSON-RPC 2.0 (`MCP.RPC`).

use bytes::Bytes;
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::resp::{Command, SetCondition, VsimTarget};
use crate::search::SearchOptions;

/// Strict allowlist of safe, reversible runtime parameters permitted for AI remediation
/// via `rudis_safe_remediate`. Destructive commands and privileged config parameters
/// (e.g. FLUSHALL, SHUTDOWN, SAVE, ACL, dir, requirepass) are permanently blocked.
pub const SAFE_REMEDIATE_ALLOWLIST: &[&str] = &[
    "hot-key-cache",
    "hot-slot-rebalance",
    "string-compression",
    "autotune-mode",
    "no-appendfsync-on-rewrite",
    "cross-shard-spin",
    "max-new-conns-per-sec",
    "max-keys-scan-limit",
    "obs-tail-sample-rate-pct",
];

#[derive(Debug, Clone)]
pub struct McpToolDef {
    pub name: &'static str,
    pub description: &'static str,
    pub input_schema: Value,
}

pub fn builtin_mcp_tools() -> Vec<McpToolDef> {
    vec![
        McpToolDef {
            name: "rudis_kv_get",
            description: "Get the value of a key from Rudis KV store",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "key": { "type": "string", "description": "Key to fetch" }
                },
                "required": ["key"]
            }),
        },
        McpToolDef {
            name: "rudis_kv_set",
            description: "Set a string key in Rudis KV store with optional TTL in milliseconds",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "key": { "type": "string" },
                    "value": { "type": "string" },
                    "px": { "type": "integer", "description": "Optional expiration in milliseconds" }
                },
                "required": ["key", "value"]
            }),
        },
        McpToolDef {
            name: "rudis_semantic_set",
            description: "Cache an LLM prompt and response with its embedding vector",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "namespace": { "type": "string" },
                    "id": { "type": "string" },
                    "prompt": { "type": "string" },
                    "response": { "type": "string" },
                    "vector": { "type": "array", "items": { "type": "number" } },
                    "px": { "type": "integer" },
                    "scope": { "type": "string" }
                },
                "required": ["namespace", "id", "prompt", "response", "vector"]
            }),
        },
        McpToolDef {
            name: "rudis_semantic_get",
            description: "Lookup a semantically similar cached LLM response by embedding vector",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "namespace": { "type": "string" },
                    "vector": { "type": "array", "items": { "type": "number" } },
                    "threshold": { "type": "number", "default": 0.15 },
                    "k": { "type": "integer", "default": 1 },
                    "scope": { "type": "string" }
                },
                "required": ["namespace", "vector"]
            }),
        },
        McpToolDef {
            name: "rudis_vector_add",
            description: "Add an element and embedding vector with optional JSON attributes to a Vector Set",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "key": { "type": "string" },
                    "element": { "type": "string" },
                    "vector": { "type": "array", "items": { "type": "number" } },
                    "attr": { "type": "string", "description": "Optional JSON attribute object string" }
                },
                "required": ["key", "element", "vector"]
            }),
        },
        McpToolDef {
            name: "rudis_vector_search",
            description: "Search a Vector Set by embedding vector with optional attribute filter expression",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "key": { "type": "string" },
                    "vector": { "type": "array", "items": { "type": "number" } },
                    "count": { "type": "integer", "default": 5 },
                    "filter": { "type": "string" },
                    "with_scores": { "type": "boolean", "default": true },
                    "with_attribs": { "type": "boolean", "default": false }
                },
                "required": ["key", "vector"]
            }),
        },
        McpToolDef {
            name: "rudis_agent_memory_add",
            description: "Append a conversation turn to an AI agent's token-budgeted working and episodic memory",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "session": { "type": "string" },
                    "role": { "type": "string" },
                    "content": { "type": "string" },
                    "tokens": { "type": "integer" },
                    "vector": { "type": "array", "items": { "type": "number" } },
                    "meta": { "type": "string" }
                },
                "required": ["session", "role", "content"]
            }),
        },
        McpToolDef {
            name: "rudis_agent_memory_context",
            description: "Retrieve token-budgeted recent turns and HNSW episodic recall for an AI agent session",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "session": { "type": "string" },
                    "max_tokens": { "type": "integer", "default": 2048 },
                    "query_vector": { "type": "array", "items": { "type": "number" } },
                    "recall_k": { "type": "integer", "default": 3 }
                },
                "required": ["session"]
            }),
        },
        McpToolDef {
            name: "rudis_agent_checkpoint_put",
            description: "Save a DAG checkpoint node for an AI agent execution thread",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "key": { "type": "string" },
                    "step_id": { "type": "string" },
                    "parent_id": { "type": "string" },
                    "state": { "type": "string" },
                    "meta": { "type": "string" }
                },
                "required": ["key", "step_id", "state"]
            }),
        },
        McpToolDef {
            name: "rudis_agent_checkpoint_get",
            description: "Get the latest or a specific DAG checkpoint node for an AI agent thread",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "key": { "type": "string" },
                    "step_id": { "type": "string" }
                },
                "required": ["key"]
            }),
        },
        McpToolDef {
            name: "rudis_ft_search",
            description: "Execute a RediSearch full-text, tag, or numeric query on an index",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "index": { "type": "string" },
                    "query": { "type": "string" },
                    "limit": { "type": "integer", "default": 10 }
                },
                "required": ["index", "query"]
            }),
        },
        // --- 7-Tool Ops Auto-Troubleshooting Suite ---
        McpToolDef {
            name: "rudis_diagnose_all",
            description: "Run an in-process zero-hop full-system health diagnosis across AutoTune, Slowlog, Hotkeys, TSDB cardinality, Observability, Replication, and CDC",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "focus": {
                        "type": "string",
                        "enum": ["all", "latency", "memory", "hotspots", "replication", "observability"],
                        "default": "all",
                        "description": "Diagnostic focus area"
                    }
                }
            }),
        },
        McpToolDef {
            name: "rudis_inspect_hotspots",
            description: "Inspect hot-key cache status, hot-slot rebalance status, and live HOTKEYS tracking snapshot",
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
        },
        McpToolDef {
            name: "rudis_inspect_slowlog",
            description: "Inspect recent slowlog entries alongside AutoTune slow-command root-cause diagnoses",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "count": {
                        "type": "integer",
                        "default": 10,
                        "description": "Maximum number of slowlog entries and diagnoses to return"
                    }
                }
            }),
        },
        McpToolDef {
            name: "rudis_inspect_memory",
            description: "Inspect MEMORY DOCTOR, MEMORY STATS, allocator counters, and TSDB series/label cardinality report",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "top_k": {
                        "type": "integer",
                        "default": 10,
                        "description": "Top-K TSDB metrics and labels by cardinality"
                    }
                }
            }),
        },
        McpToolDef {
            name: "rudis_inspect_observability",
            description: "Correlate spans, logs, and metrics by trace_id, or return observability health summary and recent logs",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "trace_id": {
                        "type": "string",
                        "description": "Optional trace ID for 3-in-1 span+log+metric correlation"
                    },
                    "service": {
                        "type": "string",
                        "description": "Optional service filter for recent logs"
                    },
                    "limit": {
                        "type": "integer",
                        "default": 20,
                        "description": "Maximum number of recent logs to return"
                    }
                }
            }),
        },
        McpToolDef {
            name: "rudis_inspect_cdc_and_replication",
            description: "Inspect replica health snapshot (online replicas, ACK lag, output buffer pressure) and active CDC subscriptions",
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
        },
        McpToolDef {
            name: "rudis_safe_remediate",
            description: "Safely preview (dry_run=true default) or apply a strictly allowlisted reversible runtime parameter; blocks all destructive operations",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "parameter": {
                        "type": "string",
                        "enum": [
                            "hot-key-cache",
                            "hot-slot-rebalance",
                            "string-compression",
                            "autotune-mode",
                            "no-appendfsync-on-rewrite",
                            "cross-shard-spin",
                            "max-new-conns-per-sec",
                            "max-keys-scan-limit",
                            "obs-tail-sample-rate-pct"
                        ],
                        "description": "Allowlisted safe runtime parameter"
                    },
                    "value": {
                        "type": "string",
                        "description": "Target value for the parameter"
                    },
                    "dry_run": {
                        "type": "boolean",
                        "default": true,
                        "description": "When true (default), previews the change without mutating server state"
                    }
                },
                "required": ["parameter", "value"]
            }),
        },
    ]
}

pub fn tools_list_json() -> Value {
    let tools: Vec<Value> = builtin_mcp_tools()
        .into_iter()
        .map(|t| {
            json!({
                "name": t.name,
                "description": t.description,
                "inputSchema": t.input_schema,
            })
        })
        .collect();
    json!({ "tools": tools })
}

fn parse_f32_vec(val: &Value, field_name: &str) -> Result<Vec<f32>, String> {
    let arr = val
        .as_array()
        .ok_or_else(|| format!("'{}' must be an array of numbers", field_name))?;
    if arr.is_empty() {
        return Err(format!("'{}' cannot be empty", field_name));
    }
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let f = item
            .as_f64()
            .ok_or_else(|| format!("'{}' elements must be numbers", field_name))?;
        out.push(f as f32);
    }
    Ok(out)
}

fn get_req_str(args: &Value, field: &str) -> Result<String, String> {
    args.get(field)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| format!("missing required string argument '{}'", field))
}

/// Maps an MCP tool invocation `(tool_name, arguments_json)` into a native Rudis `Command`.
pub fn plan_tool_command(tool: &str, args: &Value) -> Result<Command, String> {
    match tool {
        "rudis_kv_get" => {
            let key = get_req_str(args, "key")?;
            Ok(Command::Get(Bytes::from(key)))
        }
        "rudis_kv_set" => {
            let key = get_req_str(args, "key")?;
            let value = get_req_str(args, "value")?;
            let expire_in = args
                .get("px")
                .and_then(|v| v.as_u64())
                .map(|ms| Duration::from_millis(ms.max(1)));
            Ok(Command::Set {
                key: Bytes::from(key),
                value: Bytes::from(value),
                expire_in,
                condition: SetCondition::None,
                get: false,
                keepttl: false,
                past_expired: false,
            })
        }
        "rudis_semantic_set" => {
            let namespace = get_req_str(args, "namespace")?;
            let id = get_req_str(args, "id")?;
            let prompt = get_req_str(args, "prompt")?;
            let response = get_req_str(args, "response")?;
            let vec_val = args
                .get("vector")
                .ok_or_else(|| "missing required argument 'vector'".to_string())?;
            let vector = parse_f32_vec(vec_val, "vector")?;
            let ttl = args
                .get("px")
                .and_then(|v| v.as_u64())
                .map(|ms| Duration::from_millis(ms.max(1)));
            let scope = args
                .get("scope")
                .and_then(|v| v.as_str())
                .map(|s| Bytes::from(s.to_string()));
            let tokens = args.get("tokens").and_then(|v| v.as_u64());
            Ok(Command::SemanticSet {
                namespace: Bytes::from(namespace),
                id: Box::new(Bytes::from(id)),
                prompt: Box::new(Bytes::from(prompt)),
                response: Box::new(Bytes::from(response)),
                vector: Box::new(vector),
                ttl,
                scope: scope.map(Box::new),
                quantize: false,
                tokens,
            })
        }
        "rudis_semantic_get" => {
            let namespace = get_req_str(args, "namespace")?;
            let vec_val = args
                .get("vector")
                .ok_or_else(|| "missing required argument 'vector'".to_string())?;
            let query = parse_f32_vec(vec_val, "vector")?;
            let threshold = args
                .get("threshold")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.15) as f32;
            let scope = args
                .get("scope")
                .and_then(|v| v.as_str())
                .map(|s| Bytes::from(s.to_string()));
            Ok(Command::SemanticGet {
                namespace: Bytes::from(namespace),
                query,
                threshold,
                scope,
                with_score: true,
                with_prompt: true,
                with_id: true,
            })
        }
        "rudis_vector_add" => {
            let key = get_req_str(args, "key")?;
            let element = get_req_str(args, "element")?;
            let vec_val = args
                .get("vector")
                .ok_or_else(|| "missing required argument 'vector'".to_string())?;
            let vector = parse_f32_vec(vec_val, "vector")?;
            let setattr = args
                .get("attr")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            Ok(Command::Vadd {
                key: Bytes::from(key),
                element: Box::new(Bytes::from(element)),
                vector: Box::new(vector),
                metric: None,
                quantize: false,
                pq: false,
                tiered: false,
                reduce: None,
                quant: None,
                ef: None,
                setattr: setattr.map(Box::new),
                m: None,
                cas: false,
                is_redis_vset: true,
            })
        }
        "rudis_vector_search" => {
            let key = get_req_str(args, "key")?;
            let vec_val = args
                .get("vector")
                .ok_or_else(|| "missing required argument 'vector'".to_string())?;
            let vector = parse_f32_vec(vec_val, "vector")?;
            let count = args.get("count").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
            let filter = args
                .get("filter")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let with_scores = args
                .get("with_scores")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let with_attribs = args
                .get("with_attribs")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            Ok(Command::Vsim {
                key: Bytes::from(key),
                target: Box::new(VsimTarget::Vector(vector)),
                with_scores,
                with_attribs,
                count: count.max(1),
                epsilon: None,
                ef: None,
                filter,
                filter_ef: None,
                truth: false,
                no_thread: false,
            })
        }
        "rudis_agent_memory_add" => {
            let session = get_req_str(args, "session")?;
            let role = get_req_str(args, "role")?;
            let content = get_req_str(args, "content")?;
            let tokens = args.get("tokens").and_then(|v| v.as_u64());
            let vector = match args.get("vector") {
                Some(v) if !v.is_null() => Some(parse_f32_vec(v, "vector")?),
                _ => None,
            };
            let meta = args
                .get("meta")
                .and_then(|v| v.as_str())
                .map(|s| Bytes::from(s.to_string()));
            Ok(Command::AgentMemAdd {
                session: Bytes::from(session),
                role: Bytes::from(role),
                content: Box::new(Bytes::from(content)),
                tokens,
                vector: vector.map(Box::new),
                meta: meta.map(Box::new),
            })
        }
        "rudis_agent_memory_context" => {
            let session = get_req_str(args, "session")?;
            let max_tokens = args
                .get("max_tokens")
                .and_then(|v| v.as_u64())
                .unwrap_or(2048);
            let query = match args.get("query_vector") {
                Some(v) if !v.is_null() => Some(parse_f32_vec(v, "query_vector")?),
                _ => None,
            };
            let recall_k = args.get("recall_k").and_then(|v| v.as_u64()).unwrap_or(3) as usize;
            Ok(Command::AgentMemContext {
                session: Bytes::from(session),
                max_tokens,
                query,
                recall_k,
            })
        }
        "rudis_agent_checkpoint_put" => {
            let key = get_req_str(args, "key")?;
            let step_id = get_req_str(args, "step_id")?;
            let state = get_req_str(args, "state")?;
            let parent_id = args
                .get("parent_id")
                .and_then(|v| v.as_str())
                .map(|s| Bytes::from(s.to_string()));
            let meta = args
                .get("meta")
                .and_then(|v| v.as_str())
                .map(|s| Bytes::from(s.to_string()));
            Ok(Command::AgentCheckpointPut {
                key: Bytes::from(key),
                step_id: Bytes::from(step_id),
                parent_id: parent_id.map(Box::new),
                state: Bytes::from(state),
                meta: meta.map(Box::new),
            })
        }
        "rudis_agent_checkpoint_get" => {
            let key = get_req_str(args, "key")?;
            let step_id = args
                .get("step_id")
                .and_then(|v| v.as_str())
                .map(|s| Bytes::from(s.to_string()));
            Ok(Command::AgentCheckpointGet {
                key: Bytes::from(key),
                step_id,
            })
        }
        "rudis_ft_search" => {
            let index = get_req_str(args, "index")?;
            let query = get_req_str(args, "query")?;
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
            let options = SearchOptions {
                limit,
                ..SearchOptions::default()
            };
            Ok(Command::FtSearch {
                index,
                query,
                options: Box::new(options),
            })
        }
        "rudis_safe_remediate" => {
            let parameter = get_req_str(args, "parameter")?;
            let value = get_req_str(args, "value")?;
            let param_lower = parameter.trim().to_ascii_lowercase();
            if !SAFE_REMEDIATE_ALLOWLIST.contains(&param_lower.as_str()) {
                return Err(format!(
                    "Parameter '{}' is blocked from AI remediation; destructive operations (such as FLUSHALL/SHUTDOWN) and non-whitelisted parameters are not permitted",
                    parameter
                ));
            }
            let dry_run = args
                .get("dry_run")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if dry_run {
                return Err("rudis_safe_remediate with dry_run=true must be handled in-process without mutating state".to_string());
            }
            if param_lower == "obs-tail-sample-rate-pct" {
                return Err("obs-tail-sample-rate-pct is handled directly in-process".to_string());
            }
            Ok(Command::ConfigSet(vec![(
                Bytes::from(param_lower),
                Bytes::from(value),
            )]))
        }
        _ => Err(format!("Unknown MCP tool: {}", tool)),
    }
}

/// Converts a RESP2 flat key-value JSON array `[k1, v1, k2, v2, ...]` into a JSON object.
/// Non-matching values are returned unchanged.
pub fn resp_flat_kv_to_object(val: Value) -> Value {
    let Value::Array(arr) = val else {
        return val;
    };
    if arr.len() % 2 != 0 {
        return Value::Array(arr);
    }
    let mut map = serde_json::Map::with_capacity(arr.len() / 2);
    let mut iter = arr.into_iter();
    while let (Some(k), Some(v)) = (iter.next(), iter.next()) {
        let key_str = match k {
            Value::String(s) => s,
            other => other.to_string(),
        };
        map.insert(key_str, v);
    }
    Value::Object(map)
}

fn slowlog_entries_json(limit: usize) -> Vec<Value> {
    crate::slowlog::slowlog_get(Some(limit as i64))
        .into_iter()
        .map(|e| {
            let argv: Vec<String> = e
                .argv
                .iter()
                .map(|b| String::from_utf8_lossy(b).to_string())
                .collect();
            json!({
                "id": e.id,
                "timestamp": e.timestamp,
                "duration_us": e.duration_us,
                "command": argv,
                "client_addr": e.client_addr,
                "client_name": e.client_name,
                "original_argc": e.original_argc,
            })
        })
        .collect()
}

fn tsdb_cardinality_json(base_port: u16, top_k: usize) -> (Value, usize, usize) {
    let report = crate::timeseries::cardinality_report_for_port(base_port, top_k);
    let total = report.total_series;
    let max_s = report.max_series;
    let val = json!({
        "total_series": report.total_series,
        "max_series": report.max_series,
        "max_labels_per_series": report.max_labels_per_series,
        "top_metrics": report.top_metrics,
        "top_labels": report.top_labels,
    });
    (val, total, max_s)
}

fn hotkeys_snapshot_json(base_port: u16) -> Value {
    let mut buf = Vec::new();
    crate::hotkeys::run(base_port, false, &[Bytes::from_static(b"GET")], &mut buf);
    let (val, _is_err) = resp_bytes_to_json(&buf);
    resp_flat_kv_to_object(val)
}

fn replica_health_json(base_port: u16) -> (Value, crate::replication::ReplicaHealthSnapshot) {
    let snap = crate::replication::get_replication_hub(base_port).replica_health_snapshot();
    let worst = snap.worst.as_ref().map(|w| {
        json!({
            "id": w.id,
            "peer": w.peer,
            "ack_lag_secs": w.ack_lag_secs,
            "obuf_bytes": w.obuf_bytes,
            "obuf_pct": w.obuf_pct,
        })
    });
    let val = json!({
        "online_replicas": snap.online_replicas,
        "max_ack_lag_secs": snap.max_ack_lag_secs,
        "max_obuf_bytes": snap.max_obuf_bytes,
        "max_obuf_pct": snap.max_obuf_pct,
        "backpressure_active": crate::replication::backpressure_active(),
        "congested_replicas": crate::replication::congested_replicas(),
        "worst_replica": worst,
    });
    (val, snap)
}

/// Executes one of the 7 Ops/Troubleshooting MCP tools directly in-process (zero network hops).
///
/// Returns `Some((json_value, is_error))` when handled directly, or `None` for the 11 data-plane
/// tools (and for `rudis_safe_remediate` with `dry_run=false` on a `CONFIG SET` parameter, which
/// falls through to `plan_tool_command` for standard config validation).
pub fn try_execute_ops_tool(base_port: u16, tool: &str, args: &Value) -> Option<(Value, bool)> {
    match tool {
        "rudis_diagnose_all" => {
            let focus = args
                .get("focus")
                .and_then(|v| v.as_str())
                .unwrap_or("all")
                .to_ascii_lowercase();
            let valid_focus = matches!(
                focus.as_str(),
                "all" | "latency" | "memory" | "hotspots" | "replication" | "observability"
            );
            if !valid_focus {
                return Some((
                    json!({
                        "error": format!(
                            "invalid focus '{}': expected one of all|latency|memory|hotspots|replication|observability",
                            focus
                        )
                    }),
                    true,
                ));
            }

            let num_shards = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1);
            let autotune_str = crate::autotune::render_json_report(base_port, num_shards);
            let autotune: Value = serde_json::from_str(&autotune_str).unwrap_or_else(|_| json!({}));

            let slowlog = slowlog_entries_json(10);
            let hotkeys = json!({
                "active": crate::hotkeys::active(),
                "snapshot": hotkeys_snapshot_json(base_port),
            });
            let kafka_hot_partitions = crate::kafka::hot_partitions_report(10);
            let (tsdb_cardinality, total_series, max_series) = tsdb_cardinality_json(base_port, 5);
            let observability = crate::observability::obs_health_summary_for_port(base_port);
            let (replication, repl_snap) = replica_health_json(base_port);
            let hot_cache_enabled = crate::hot_cache::enabled();
            let hot_slot_rebalance_enabled = crate::router::hot_slot_rebalance_enabled();

            let mut findings: Vec<Value> = Vec::new();
            let mut recommended_actions: Vec<String> = Vec::new();
            let mut push_rec = |rec: String| {
                if !recommended_actions.contains(&rec) {
                    recommended_actions.push(rec);
                }
            };

            let include = |cat: &str| focus == "all" || focus == cat;

            // 1. AutoTune alerts
            if let Some(alerts) = autotune.get("alerts").and_then(|v| v.as_array()) {
                for a in alerts.iter().take(10) {
                    let sev = a
                        .get("severity")
                        .and_then(|v| v.as_str())
                        .unwrap_or("WARN")
                        .to_ascii_uppercase();
                    let code = a.get("code").and_then(|v| v.as_str()).unwrap_or("AUTOTUNE");
                    let msg = a.get("message").and_then(|v| v.as_str()).unwrap_or("");
                    if sev == "CRITICAL" || sev == "WARN" {
                        let rec = format!(
                            "Review AutoTune alert '{}' and inspect recent tuning actions",
                            code
                        );
                        findings.push(json!({
                            "severity": sev,
                            "category": "autotune",
                            "summary": msg,
                            "evidence": a,
                            "recommendation": rec,
                        }));
                        push_rec(rec);
                    }
                }
            }

            // 2. Memory pressure from AutoTune current sample
            if include("memory") {
                let mem_pct = autotune
                    .pointer("/current/mem_pressure_pct")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                if mem_pct >= 90.0 {
                    let rec = "Memory pressure >= 90%: call rudis_inspect_memory and consider enabling string-compression via rudis_safe_remediate".to_string();
                    findings.push(json!({
                        "severity": "CRITICAL",
                        "category": "memory",
                        "summary": format!("Critical memory pressure ({:.1}%)", mem_pct),
                        "evidence": { "mem_pressure_pct": mem_pct },
                        "recommendation": rec,
                    }));
                    push_rec(rec);
                } else if mem_pct >= 80.0 {
                    let rec = "Memory pressure >= 80%: call rudis_inspect_memory and consider enabling string-compression via rudis_safe_remediate".to_string();
                    findings.push(json!({
                        "severity": "WARN",
                        "category": "memory",
                        "summary": format!("Elevated memory pressure ({:.1}%)", mem_pct),
                        "evidence": { "mem_pressure_pct": mem_pct },
                        "recommendation": rec,
                    }));
                    push_rec(rec);
                }
            }

            // 3. TSDB cardinality >= 80% of max_series
            if (include("memory") || include("observability"))
                && max_series > 0
                && total_series.saturating_mul(10) >= max_series.saturating_mul(8)
            {
                let rec = "TSDB active series >= 80% of max_series: inspect top_metrics/top_labels via rudis_inspect_memory and reduce high-cardinality labels".to_string();
                findings.push(json!({
                    "severity": "WARN",
                    "category": "tsdb_cardinality",
                    "summary": format!("TSDB cardinality at {}/{} series (>= 80%)", total_series, max_series),
                    "evidence": { "total_series": total_series, "max_series": max_series },
                    "recommendation": rec,
                }));
                push_rec(rec);
            }

            // 4. Observability recent error traces
            if include("observability") {
                let err_traces = observability
                    .get("recent_error_traces")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                if err_traces > 0 {
                    let rec = "Call rudis_inspect_observability to correlate error traces with logs and metrics".to_string();
                    findings.push(json!({
                        "severity": "WARN",
                        "category": "observability",
                        "summary": format!("{} recent error trace(s) detected", err_traces),
                        "evidence": { "recent_error_traces": err_traces },
                        "recommendation": rec,
                    }));
                    push_rec(rec);
                }
            }

            // 5. Slowlog entries
            if include("latency") && !slowlog.is_empty() {
                let max_us = slowlog
                    .iter()
                    .filter_map(|e| e.get("duration_us").and_then(|v| v.as_u64()))
                    .max()
                    .unwrap_or(0);
                let rec =
                    "Call rudis_inspect_slowlog for detailed slow-command root-cause diagnoses"
                        .to_string();
                findings.push(json!({
                    "severity": "WARN",
                    "category": "latency",
                    "summary": format!("{} recent slowlog entries (max {} us)", slowlog.len(), max_us),
                    "evidence": { "count": slowlog.len(), "max_duration_us": max_us },
                    "recommendation": rec,
                }));
                push_rec(rec);
            }

            // 6. Replication health
            if include("replication")
                && (repl_snap.max_ack_lag_secs > 10
                    || repl_snap.max_obuf_pct >= 80
                    || crate::replication::backpressure_active())
            {
                let rec = "Call rudis_inspect_cdc_and_replication to inspect lagging or congested replicas".to_string();
                findings.push(json!({
                    "severity": "WARN",
                    "category": "replication",
                    "summary": format!(
                        "Replication pressure detected (max_ack_lag={}s, max_obuf_pct={}%)",
                        repl_snap.max_ack_lag_secs, repl_snap.max_obuf_pct
                    ),
                    "evidence": replication.clone(),
                    "recommendation": rec,
                }));
                push_rec(rec);
            }

            // 7. Hotspots advisory
            if include("hotspots") && (!hot_cache_enabled || !hot_slot_rebalance_enabled) {
                let rec = "Consider enabling hot-key-cache and hot-slot-rebalance via rudis_safe_remediate if experiencing skewed key traffic".to_string();
                findings.push(json!({
                    "severity": "INFO",
                    "category": "hotspots",
                    "summary": "One or more hotspot mitigations are currently disabled",
                    "evidence": {
                        "hot_cache_enabled": hot_cache_enabled,
                        "hot_slot_rebalance_enabled": hot_slot_rebalance_enabled,
                    },
                    "recommendation": rec,
                }));
                push_rec(rec);
            }

            // 8. Kafka Hot Partition skew governance
            if include("hotspots") {
                let kafka_skew = kafka_hot_partitions
                    .get("skew_ratio")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                let kafka_produce_reqs = kafka_hot_partitions
                    .get("total_produce_reqs")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                if kafka_skew >= 3.0 && kafka_produce_reqs > 0 {
                    let tracked = kafka_hot_partitions
                        .get("total_partitions_tracked")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let rec = "Kafka hot partition skew >= 3.0x: consider partition expansion, Key-Shared consumption, or Hot-Slot isolation (inspect via rudis_inspect_hotspots)".to_string();
                    findings.push(json!({
                        "severity": "WARN",
                        "category": "hotspots",
                        "summary": format!(
                            "Kafka partition skew detected ({:.2}x across {} tracked partitions)",
                            kafka_skew, tracked
                        ),
                        "evidence": kafka_hot_partitions.clone(),
                        "recommendation": rec,
                    }));
                    push_rec(rec);
                }
            }

            // Unapplied AutoTune suggestions
            if let Some(actions) = autotune.get("actions").and_then(|v| v.as_array()) {
                for a in actions.iter().take(5) {
                    if a.get("applied").and_then(|v| v.as_bool()) == Some(false)
                        && let (Some(param), Some(val)) = (
                            a.get("parameter").and_then(|v| v.as_str()),
                            a.get("new_value").and_then(|v| v.as_str()),
                        )
                    {
                        push_rec(format!(
                            "AutoTune suggests setting {}={} (preview with rudis_safe_remediate dry_run=true)",
                            param, val
                        ));
                    }
                }
            }

            let status = if findings
                .iter()
                .any(|f| f.get("severity").and_then(|v| v.as_str()) == Some("CRITICAL"))
            {
                "CRITICAL"
            } else if findings
                .iter()
                .any(|f| f.get("severity").and_then(|v| v.as_str()) == Some("WARN"))
            {
                "WARN"
            } else {
                "HEALTHY"
            };

            Some((
                json!({
                    "status": status,
                    "focus": focus,
                    "findings": findings,
                    "recommended_actions": recommended_actions,
                    "signals": {
                        "autotune": autotune,
                        "slowlog": slowlog,
                        "hotkeys": hotkeys,
                        "kafka_hot_partitions": kafka_hot_partitions,
                        "tsdb_cardinality": tsdb_cardinality,
                        "observability": observability,
                        "replication": replication,
                        "cdc": [],
                        "lakehouse": crate::lakehouse::stats_json_for_port(base_port),
                        "serverless_tenants": crate::serverless::summary_json_for_port(base_port),
                        "hot_cache_enabled": hot_cache_enabled,
                        "hot_slot_rebalance_enabled": hot_slot_rebalance_enabled,
                    }
                }),
                false,
            ))
        }
        "rudis_inspect_hotspots" => {
            let hotkeys = hotkeys_snapshot_json(base_port);
            let kafka_hot_partitions = crate::kafka::hot_partitions_report(10);
            Some((
                json!({
                    "hot_key_cache_enabled": crate::hot_cache::enabled(),
                    "hot_slot_rebalance_enabled": crate::router::hot_slot_rebalance_enabled(),
                    "hotkeys_tracking_active": crate::hotkeys::active(),
                    "hotkeys": hotkeys,
                    "kafka_hot_partitions": kafka_hot_partitions,
                }),
                false,
            ))
        }
        "rudis_inspect_slowlog" => {
            let count = args
                .get("count")
                .and_then(|v| v.as_u64())
                .unwrap_or(10)
                .clamp(1, 128) as usize;
            let entries = slowlog_entries_json(count);
            let (total_diagnoses, cause_counts, recent_diagnoses) =
                crate::autotune::recent_diagnoses(count);
            let causes_json: Vec<Value> = cause_counts
                .into_iter()
                .map(|(cause, cnt)| json!({ "cause": cause, "count": cnt }))
                .collect();
            let diagnoses_json: Vec<Value> = recent_diagnoses
                .into_iter()
                .map(|d| {
                    json!({
                        "id": d.id,
                        "ts": d.ts_unix,
                        "cmd": d.cmd_name,
                        "duration_us": d.duration_us,
                        "argc": d.argc,
                        "arg_bytes": d.approx_arg_bytes,
                        "mem_pressure_pct": d.mem_pressure_pct,
                        "ops_per_sec": d.ops_per_sec,
                        "primary_cause": d.primary_cause,
                        "causes": d.causes,
                        "recommendation": d.recommendation,
                    })
                })
                .collect();
            Some((
                json!({
                    "slowlog_len": crate::slowlog::slowlog_len(),
                    "slowlog_log_slower_than_us": crate::slowlog::SLOWLOG_LOG_SLOWER_THAN.load(Ordering::Relaxed),
                    "entries": entries,
                    "autotune_diagnoses": {
                        "total": total_diagnoses,
                        "cause_summary": causes_json,
                        "recent": diagnoses_json,
                    }
                }),
                false,
            ))
        }
        "rudis_inspect_memory" => {
            let top_k = args
                .get("top_k")
                .and_then(|v| v.as_u64())
                .unwrap_or(10)
                .clamp(1, 100) as usize;
            let (tsdb_cardinality, _, _) = tsdb_cardinality_json(base_port, top_k);
            let alloc = crate::allocator::get_allocator_stats();
            let maxmemory = crate::tiering::get_max_memory(base_port);
            Some((
                json!({
                    "memory_doctor": Value::Null,
                    "memory_stats": json!({}),
                    "allocator": {
                        "allocated": alloc.allocated,
                        "active": alloc.active,
                        "resident": alloc.resident,
                    },
                    "maxmemory": maxmemory,
                    "tsdb_cardinality": tsdb_cardinality,
                }),
                false,
            ))
        }
        "rudis_inspect_observability" => {
            if let Some(trace_id) = args
                .get("trace_id")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                let corr = crate::observability::correlate_by_trace_id_for_port(
                    base_port, trace_id, 5_000,
                );
                let spans_json: Vec<Value> = corr
                    .spans
                    .into_iter()
                    .map(|s| {
                        let dur_ns = s.duration_ns();
                        json!({
                            "trace_id": s.trace_id,
                            "span_id": s.span_id,
                            "parent_span_id": s.parent_span_id,
                            "service": s.service,
                            "operation": s.operation,
                            "start_ns": s.start_ns,
                            "end_ns": s.end_ns,
                            "duration_ms": dur_ns as f64 / 1_000_000.0,
                            "status": s.status,
                            "attrs": s.attrs,
                        })
                    })
                    .collect();
                let logs_json: Vec<Value> = corr
                    .logs
                    .into_iter()
                    .map(|l| {
                        json!({
                            "ts_ns": l.ts_ns,
                            "service": l.service,
                            "severity": l.severity,
                            "trace_id": l.trace_id,
                            "span_id": l.span_id,
                            "body": l.body,
                            "attrs": l.attrs,
                        })
                    })
                    .collect();
                let metrics_json: Vec<Value> = corr
                    .metrics
                    .into_iter()
                    .map(|(name, labels, samples)| {
                        let pts: Vec<Value> = samples
                            .into_iter()
                            .map(|pt| json!([pt.ts_ms, pt.value]))
                            .collect();
                        json!({
                            "metric": name,
                            "labels": labels,
                            "samples": pts,
                        })
                    })
                    .collect();
                return Some((
                    json!({
                        "mode": "correlate",
                        "trace_id": corr.trace_id,
                        "services": corr.services,
                        "start_ms": corr.start_ms,
                        "end_ms": corr.end_ms,
                        "duration_ms": corr.duration_ms,
                        "spans": spans_json,
                        "logs": logs_json,
                        "metrics": metrics_json,
                    }),
                    false,
                ));
            }

            let limit = args
                .get("limit")
                .and_then(|v| v.as_u64())
                .unwrap_or(20)
                .clamp(1, 200) as usize;
            let mut filters: Vec<(String, String, bool)> = Vec::new();
            if let Some(svc) = args
                .get("service")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                filters.push(("service".to_string(), svc.to_string(), false));
            }
            let health = crate::observability::obs_health_summary_for_port(base_port);
            let logs = crate::observability::query_logs_for_port(
                base_port,
                &filters,
                None,
                0,
                u64::MAX,
                limit,
            );
            let logs_json: Vec<Value> = logs
                .into_iter()
                .map(|l| {
                    json!({
                        "ts_ns": l.ts_ns,
                        "service": l.service,
                        "severity": l.severity,
                        "trace_id": l.trace_id,
                        "span_id": l.span_id,
                        "body": l.body,
                        "attrs": l.attrs,
                    })
                })
                .collect();
            Some((
                json!({
                    "mode": "summary",
                    "health": health,
                    "recent_logs": logs_json,
                }),
                false,
            ))
        }
        "rudis_inspect_cdc_and_replication" => {
            let (replication, _) = replica_health_json(base_port);
            Some((
                json!({
                    "replication": replication,
                    "cdc_subscriptions": [],
                }),
                false,
            ))
        }
        "rudis_safe_remediate" => {
            let parameter = match get_req_str(args, "parameter") {
                Ok(p) => p,
                Err(e) => return Some((json!({ "error": e }), true)),
            };
            let value = match get_req_str(args, "value") {
                Ok(v) => v,
                Err(e) => return Some((json!({ "error": e }), true)),
            };
            let param_lower = parameter.trim().to_ascii_lowercase();
            if !SAFE_REMEDIATE_ALLOWLIST.contains(&param_lower.as_str()) {
                return Some((
                    json!({
                        "error": format!(
                            "Blocked: parameter '{}' is not in the safe AI remediation allowlist. Destructive or privileged operations (e.g. FLUSHALL, FLUSHDB, SHUTDOWN, SAVE, ACL, CONFIG REWRITE) are permanently denied from automated remediation.",
                            parameter
                        ),
                        "parameter": parameter,
                        "allowed_parameters": SAFE_REMEDIATE_ALLOWLIST,
                    }),
                    true,
                ));
            }
            let dry_run = args
                .get("dry_run")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if dry_run {
                return Some((
                    json!({
                        "dry_run": true,
                        "would_apply": {
                            "parameter": param_lower,
                            "value": value,
                        },
                        "note": "Re-run with dry_run=false to apply."
                    }),
                    false,
                ));
            }
            if param_lower == "obs-tail-sample-rate-pct" {
                let pct = match value.trim().parse::<u32>() {
                    Ok(n) if n <= 100 => n,
                    _ => {
                        return Some((
                            json!({
                                "error": "obs-tail-sample-rate-pct must be an integer between 0 and 100",
                                "parameter": param_lower,
                                "value": value,
                            }),
                            true,
                        ));
                    }
                };
                crate::observability::set_obs_tail_sample_rate_pct(pct);
                return Some((
                    json!({
                        "applied": true,
                        "parameter": param_lower,
                        "value": pct.to_string(),
                    }),
                    false,
                ));
            }
            // Fall through to `plan_tool_command` -> `Command::ConfigSet` for standard config validation.
            None
        }
        _ => None,
    }
}

/// Parses a single RESP2/RESP3 frame from `buf` into a `serde_json::Value` and returns `(val, next_pos, is_error)`.
fn parse_resp_frame(buf: &[u8], pos: usize) -> Option<(Value, usize, bool)> {
    if pos >= buf.len() {
        return None;
    }
    let prefix = buf[pos];
    let line_end = buf[pos + 1..].windows(2).position(|w| w == b"\r\n")? + pos + 1;
    let header = std::str::from_utf8(&buf[pos + 1..line_end]).ok()?;
    let next = line_end + 2;

    match prefix {
        b'+' => Some((Value::String(header.to_string()), next, false)),
        b'-' => Some((Value::String(header.to_string()), next, true)),
        b':' => {
            let n: i64 = header.parse().unwrap_or(0);
            Some((json!(n), next, false))
        }
        b',' => {
            let f: f64 = header.parse().unwrap_or(0.0);
            Some((json!(f), next, false))
        }
        b'_' => Some((Value::Null, next, false)),
        b'$' => {
            let len: isize = header.parse().ok()?;
            if len < 0 {
                return Some((Value::Null, next, false));
            }
            let ulen = len as usize;
            if next + ulen + 2 > buf.len() {
                return None;
            }
            let data = &buf[next..next + ulen];
            let s = String::from_utf8_lossy(data).to_string();
            Some((Value::String(s), next + ulen + 2, false))
        }
        b'*' => {
            let count: isize = header.parse().ok()?;
            if count < 0 {
                return Some((Value::Null, next, false));
            }
            let ucount = count as usize;
            let mut items = Vec::with_capacity(ucount);
            let mut cur = next;
            let mut any_err = false;
            for _ in 0..ucount {
                let (v, npos, is_err) = parse_resp_frame(buf, cur)?;
                if is_err {
                    any_err = true;
                }
                items.push(v);
                cur = npos;
            }
            Some((Value::Array(items), cur, any_err))
        }
        b'%' => {
            let count: isize = header.parse().ok()?;
            if count < 0 {
                return Some((Value::Null, next, false));
            }
            let ucount = count as usize;
            let mut map = serde_json::Map::with_capacity(ucount);
            let mut cur = next;
            let mut any_err = false;
            for _ in 0..ucount {
                let (k, kpos, kerr) = parse_resp_frame(buf, cur)?;
                let (v, vpos, verr) = parse_resp_frame(buf, kpos)?;
                if kerr || verr {
                    any_err = true;
                }
                let k_str = match k {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                map.insert(k_str, v);
                cur = vpos;
            }
            Some((Value::Object(map), cur, any_err))
        }
        _ => None,
    }
}

pub fn resp_bytes_to_json(buf: &[u8]) -> (Value, bool) {
    match parse_resp_frame(buf, 0) {
        Some((val, _, is_err)) => (val, is_err),
        None => (
            Value::String(String::from_utf8_lossy(buf).to_string()),
            false,
        ),
    }
}

pub fn format_mcp_call_result(val: Value, is_error: bool) -> Value {
    let text = match &val {
        Value::String(s) => s.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    };
    json!({
        "content": [
            {
                "type": "text",
                "text": text
            }
        ],
        "structuredContent": val,
        "isError": is_error
    })
}

const MCP_LOOPBACK_TIMEOUT: Duration = Duration::from_secs(5);
const MCP_LOOPBACK_MAX_REPLY: usize = 4 * 1024 * 1024;

enum McpHttpDispatch {
    Immediate(u16, String),
    ForwardRpc { id: Value, raw_body: String },
}

fn dispatch_mcp_jsonrpc_http(base_port: u16, body: &[u8]) -> McpHttpDispatch {
    let req: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            let err_rpc = json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": format!("Parse error: {}", e) }
            });
            return McpHttpDispatch::Immediate(
                200,
                serde_json::to_string(&err_rpc).unwrap_or_default(),
            );
        }
    };

    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");

    match method {
        "initialize" => {
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "rudis",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            });
            McpHttpDispatch::Immediate(200, serde_json::to_string(&resp).unwrap_or_default())
        }
        "notifications/initialized" | "ping" => {
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            });
            McpHttpDispatch::Immediate(200, serde_json::to_string(&resp).unwrap_or_default())
        }
        "tools/list" => {
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": tools_list_json()
            });
            McpHttpDispatch::Immediate(200, serde_json::to_string(&resp).unwrap_or_default())
        }
        "tools/call" => {
            let params = req.get("params").cloned().unwrap_or_else(|| json!({}));
            let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let tool_args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            if let Some((val, is_err)) = try_execute_ops_tool(base_port, tool_name, &tool_args) {
                let call_res = format_mcp_call_result(val, is_err);
                let resp = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": call_res
                });
                return McpHttpDispatch::Immediate(
                    200,
                    serde_json::to_string(&resp).unwrap_or_default(),
                );
            }

            let raw_body = String::from_utf8_lossy(body).into_owned();
            McpHttpDispatch::ForwardRpc { id, raw_body }
        }
        _ => {
            let resp = json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("Method not found: {}", method) }
            });
            McpHttpDispatch::Immediate(200, serde_json::to_string(&resp).unwrap_or_default())
        }
    }
}

fn encode_mcp_rpc_resp2(raw_body: &str) -> Vec<u8> {
    let body_bytes = raw_body.as_bytes();
    let header = format!("*2\r\n$7\r\nMCP.RPC\r\n${}\r\n", body_bytes.len());
    let mut cmd = Vec::with_capacity(header.len() + body_bytes.len() + 2);
    cmd.extend_from_slice(header.as_bytes());
    cmd.extend_from_slice(body_bytes);
    cmd.extend_from_slice(b"\r\n");
    cmd
}

fn mcp_loopback_error(id: &Value, msg: impl std::fmt::Display) -> (u16, String) {
    let err_rpc = json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": -32000, "message": format!("{}", msg) }
    });
    (200, serde_json::to_string(&err_rpc).unwrap_or_default())
}

fn finalize_loopback_resp(id: &Value, val: Value, is_err: bool) -> (u16, String) {
    if !is_err && let Value::String(s) = val {
        return (200, s);
    }
    mcp_loopback_error(id, val)
}

fn forward_mcp_rpc_loopback_sync(base_port: u16, id: &Value, raw_body: &str) -> (u16, String) {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr, TcpStream};

    if base_port == 0 {
        return mcp_loopback_error(id, "MCP loopback forward unavailable (base_port is 0)");
    }
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, base_port));
    let mut stream = match TcpStream::connect_timeout(&addr, MCP_LOOPBACK_TIMEOUT) {
        Ok(s) => s,
        Err(e) => return mcp_loopback_error(id, format!("MCP loopback connect failed: {}", e)),
    };
    let _ = stream.set_read_timeout(Some(MCP_LOOPBACK_TIMEOUT));
    let _ = stream.set_write_timeout(Some(MCP_LOOPBACK_TIMEOUT));

    let cmd = encode_mcp_rpc_resp2(raw_body);
    if let Err(e) = stream.write_all(&cmd) {
        return mcp_loopback_error(id, format!("MCP loopback write failed: {}", e));
    }

    let mut reply = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                reply.extend_from_slice(&chunk[..n]);
                if let Some((val, _, is_err)) = parse_resp_frame(&reply, 0) {
                    return finalize_loopback_resp(id, val, is_err);
                }
                if reply.len() > MCP_LOOPBACK_MAX_REPLY {
                    return mcp_loopback_error(id, "MCP loopback reply exceeded 4 MiB limit");
                }
            }
            Err(e) => return mcp_loopback_error(id, format!("MCP loopback read failed: {}", e)),
        }
    }
    mcp_loopback_error(
        id,
        "MCP loopback connection closed before complete RESP reply",
    )
}

async fn forward_mcp_rpc_loopback_async(
    base_port: u16,
    id: &Value,
    raw_body: &str,
) -> (u16, String) {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};

    if base_port == 0 {
        return mcp_loopback_error(id, "MCP loopback forward unavailable (base_port is 0)");
    }
    let addr = format!("127.0.0.1:{}", base_port);
    let fut = async move {
        let mut stream = monoio::net::TcpStream::connect(addr)
            .await
            .map_err(|e| format!("MCP loopback connect failed: {}", e))?;
        let cmd = encode_mcp_rpc_resp2(raw_body);
        let (res, _) = stream.write_all(cmd).await;
        res.map_err(|e| format!("MCP loopback write failed: {}", e))?;

        let mut reply = Vec::new();
        let mut buf = vec![0u8; 4096];
        loop {
            let (res, b) = stream.read(buf).await;
            buf = b;
            match res {
                Ok(0) => {
                    return Err(
                        "MCP loopback connection closed before complete RESP reply".to_string()
                    );
                }
                Ok(n) => {
                    reply.extend_from_slice(&buf[..n]);
                    if let Some((val, _, is_err)) = parse_resp_frame(&reply, 0) {
                        return Ok((val, is_err));
                    }
                    if reply.len() > MCP_LOOPBACK_MAX_REPLY {
                        return Err("MCP loopback reply exceeded 4 MiB limit".to_string());
                    }
                }
                Err(e) => return Err(format!("MCP loopback read failed: {}", e)),
            }
        }
    };

    match monoio::time::timeout(MCP_LOOPBACK_TIMEOUT, fut).await {
        Ok(Ok((val, is_err))) => finalize_loopback_resp(id, val, is_err),
        Ok(Err(e)) => mcp_loopback_error(id, e),
        Err(_) => mcp_loopback_error(id, "MCP loopback forward timed out after 5s"),
    }
}

/// Handles a standard MCP Streamable HTTP JSON-RPC 2.0 request (`POST /mcp`).
///
/// Ops tools (`try_execute_ops_tool`) and protocol methods (`initialize`, `ping`,
/// `notifications/initialized`, `tools/list`) execute directly in-process with zero network hops.
/// Data-plane tools and `CONFIG SET` remediations forward `MCP.RPC` over a bounded 5s loopback
/// RESP connection to `127.0.0.1:<base_port>`.
pub fn handle_mcp_jsonrpc_http(base_port: u16, body: &[u8]) -> (u16, String) {
    match dispatch_mcp_jsonrpc_http(base_port, body) {
        McpHttpDispatch::Immediate(status, resp) => (status, resp),
        McpHttpDispatch::ForwardRpc { id, raw_body } => {
            forward_mcp_rpc_loopback_sync(base_port, &id, &raw_body)
        }
    }
}

/// Async variant of [`handle_mcp_jsonrpc_http`] for the monoio metrics HTTP server,
/// avoiding blocking shard 0's event loop when forwarding data-plane `MCP.RPC` calls.
pub async fn handle_mcp_jsonrpc_http_async(base_port: u16, body: &[u8]) -> (u16, String) {
    match dispatch_mcp_jsonrpc_http(base_port, body) {
        McpHttpDispatch::Immediate(status, resp) => (status, resp),
        McpHttpDispatch::ForwardRpc { id, raw_body } => {
            forward_mcp_rpc_loopback_async(base_port, &id, &raw_body).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mcp_tools_list_and_command_planning() {
        let list = tools_list_json();
        let tools = list["tools"].as_array().unwrap();
        assert!(tools.len() >= 10);
        assert!(tools.iter().any(|t| t["name"] == "rudis_semantic_get"));
        assert!(
            tools
                .iter()
                .any(|t| t["name"] == "rudis_agent_memory_context")
        );

        // rudis_kv_get
        let cmd_get = plan_tool_command("rudis_kv_get", &json!({"key": "mykey"})).unwrap();
        assert!(matches!(cmd_get, Command::Get(k) if k == "mykey"));

        // rudis_kv_set
        let cmd_set = plan_tool_command(
            "rudis_kv_set",
            &json!({"key": "k1", "value": "v1", "px": 1000}),
        )
        .unwrap();
        assert!(matches!(cmd_set, Command::Set { .. }));

        // rudis_semantic_set
        let cmd_sem_set = plan_tool_command(
            "rudis_semantic_set",
            &json!({
                "namespace": "ns",
                "id": "doc1",
                "prompt": "what is rust?",
                "response": "a language",
                "vector": [0.1, 0.2, 0.3],
                "px": 5000,
                "scope": "tenantA"
            }),
        )
        .unwrap();
        assert!(matches!(cmd_sem_set, Command::SemanticSet { .. }));

        // rudis_semantic_get
        let cmd_sem_get = plan_tool_command(
            "rudis_semantic_get",
            &json!({
                "namespace": "ns",
                "vector": [0.1, 0.2, 0.3],
                "threshold": 0.2,
                "scope": "tenantA"
            }),
        )
        .unwrap();
        assert!(matches!(cmd_sem_get, Command::SemanticGet { .. }));

        // rudis_vector_add
        let cmd_vadd = plan_tool_command(
            "rudis_vector_add",
            &json!({
                "key": "vkey",
                "element": "elem1",
                "vector": [1.0, 0.0],
                "attr": "{\"category\":\"tech\"}"
            }),
        )
        .unwrap();
        assert!(matches!(cmd_vadd, Command::Vadd { .. }));

        // rudis_vector_search
        let cmd_vsearch = plan_tool_command(
            "rudis_vector_search",
            &json!({
                "key": "vkey",
                "vector": [1.0, 0.0],
                "count": 10,
                "filter": "@category == 'tech'"
            }),
        )
        .unwrap();
        assert!(matches!(cmd_vsearch, Command::Vsim { .. }));

        // rudis_agent_memory_add
        let cmd_mem_add = plan_tool_command(
            "rudis_agent_memory_add",
            &json!({
                "session": "sess1",
                "role": "user",
                "content": "hello world",
                "tokens": 2,
                "vector": [0.5, 0.5]
            }),
        )
        .unwrap();
        assert!(matches!(cmd_mem_add, Command::AgentMemAdd { .. }));

        // rudis_agent_memory_context
        let cmd_mem_ctx = plan_tool_command(
            "rudis_agent_memory_context",
            &json!({
                "session": "sess1",
                "max_tokens": 1000,
                "query_vector": [0.5, 0.5],
                "recall_k": 5
            }),
        )
        .unwrap();
        assert!(matches!(cmd_mem_ctx, Command::AgentMemContext { .. }));

        // rudis_agent_checkpoint_put & get
        let cmd_chk_put = plan_tool_command(
            "rudis_agent_checkpoint_put",
            &json!({
                "key": "chk_key",
                "step_id": "step_1",
                "parent_id": "step_0",
                "state": "active",
                "meta": "{}"
            }),
        )
        .unwrap();
        assert!(matches!(cmd_chk_put, Command::AgentCheckpointPut { .. }));

        let cmd_chk_get = plan_tool_command(
            "rudis_agent_checkpoint_get",
            &json!({
                "key": "chk_key",
                "step_id": "step_1"
            }),
        )
        .unwrap();
        assert!(matches!(cmd_chk_get, Command::AgentCheckpointGet { .. }));

        // rudis_ft_search
        let cmd_ft = plan_tool_command(
            "rudis_ft_search",
            &json!({
                "index": "idx",
                "query": "rust speed",
                "limit": 5
            }),
        )
        .unwrap();
        assert!(matches!(cmd_ft, Command::FtSearch { .. }));

        // Error cases
        assert!(plan_tool_command("nonexistent_tool", &json!({})).is_err());
        assert!(plan_tool_command("rudis_kv_get", &json!({})).is_err());
        assert!(plan_tool_command("rudis_semantic_set", &json!({"namespace": "ns", "id": "1", "prompt": "p", "response": "r", "vector": ["invalid"]})).is_err());
    }

    #[test]
    fn test_resp_bytes_to_json_full_spectrum() {
        let (val, is_err) = resp_bytes_to_json(b"+OK\r\n");
        assert!(!is_err);
        assert_eq!(val, json!("OK"));

        let (val, is_err) = resp_bytes_to_json(b"-ERR unknown command\r\n");
        assert!(is_err);
        assert_eq!(val, json!("ERR unknown command"));

        let (val, is_err) = resp_bytes_to_json(b":-123\r\n");
        assert!(!is_err);
        assert_eq!(val, json!(-123));

        let (val, is_err) = resp_bytes_to_json(b",12.5\r\n");
        assert!(!is_err);
        assert_eq!(val, json!(12.5));

        let (val, is_err) = resp_bytes_to_json(b"_\r\n");
        assert!(!is_err);
        assert_eq!(val, Value::Null);

        let (val, is_err) = resp_bytes_to_json(b"$-1\r\n");
        assert!(!is_err);
        assert_eq!(val, Value::Null);

        let (val, is_err) = resp_bytes_to_json(b"*2\r\n$5\r\nhello\r\n:42\r\n");
        assert!(!is_err);
        assert_eq!(val, json!(["hello", 42]));

        // RESP3 Map
        let (val, is_err) = resp_bytes_to_json(b"%1\r\n+status\r\n+healthy\r\n");
        assert!(!is_err);
        assert_eq!(val, json!({"status": "healthy"}));

        // Format mcp call result
        let res = format_mcp_call_result(json!({"done": true}), false);
        assert_eq!(res["isError"], false);
        assert_eq!(res["content"][0]["type"], "text");
    }

    #[test]
    fn test_ops_mcp_tools_registered_18_total() {
        let tools = builtin_mcp_tools();
        assert_eq!(
            tools.len(),
            18,
            "expected 11 data-plane + 7 Ops MCP tools, got {}",
            tools.len()
        );
        let names: Vec<&str> = tools.iter().map(|t| t.name).collect();
        for expected in [
            "rudis_diagnose_all",
            "rudis_inspect_hotspots",
            "rudis_inspect_slowlog",
            "rudis_inspect_memory",
            "rudis_inspect_observability",
            "rudis_inspect_cdc_and_replication",
            "rudis_safe_remediate",
        ] {
            assert!(
                names.contains(&expected),
                "missing Ops MCP tool '{}'",
                expected
            );
        }
    }

    #[test]
    fn test_ops_mcp_safe_remediate_allowlist_and_dry_run() {
        // Dangerous / non-whitelisted params MUST be blocked with is_err = true
        for blocked in [
            "FLUSHALL",
            "SHUTDOWN",
            "dir",
            "requirepass",
            "maxmemory",
            "save",
            "eval",
        ] {
            let (val, is_err) = try_execute_ops_tool(
                0,
                "rudis_safe_remediate",
                &json!({"parameter": blocked, "value": "yes", "dry_run": false}),
            )
            .expect("rudis_safe_remediate should handle blocked params directly");
            assert!(is_err, "expected '{}' to be blocked", blocked);
            assert!(
                val["error"].as_str().unwrap_or("").contains("allowlist"),
                "expected clear allowlist error for '{}', got: {}",
                blocked,
                val
            );
            assert!(
                plan_tool_command(
                    "rudis_safe_remediate",
                    &json!({"parameter": blocked, "value": "yes", "dry_run": false})
                )
                .is_err(),
                "plan_tool_command must also reject '{}'",
                blocked
            );
        }

        // Default dry_run (omitted -> true) must preview without mutating state
        let orig_rate = crate::observability::obs_tail_sample_rate_pct();
        let target_rate = if orig_rate == 42 { 37 } else { 42 };
        let (preview, is_err) = try_execute_ops_tool(
            0,
            "rudis_safe_remediate",
            &json!({"parameter": "obs-tail-sample-rate-pct", "value": target_rate.to_string()}),
        )
        .expect("dry_run=true should be handled directly");
        assert!(!is_err);
        assert_eq!(preview["dry_run"], true);
        assert_eq!(
            preview["would_apply"]["parameter"],
            "obs-tail-sample-rate-pct"
        );
        assert_eq!(
            crate::observability::obs_tail_sample_rate_pct(),
            orig_rate,
            "dry_run=true must not mutate obs_tail_sample_rate_pct"
        );

        // dry_run=false on obs-tail-sample-rate-pct applies directly
        let (applied, is_err) = try_execute_ops_tool(
            0,
            "rudis_safe_remediate",
            &json!({"parameter": "obs-tail-sample-rate-pct", "value": target_rate.to_string(), "dry_run": false}),
        )
        .expect("obs-tail-sample-rate-pct should apply directly");
        assert!(!is_err);
        assert_eq!(applied["applied"], true);
        assert_eq!(
            crate::observability::obs_tail_sample_rate_pct(),
            target_rate
        );
        // Restore original rate
        crate::observability::set_obs_tail_sample_rate_pct(orig_rate);

        // Invalid obs-tail-sample-rate-pct (>100) rejected
        let (_, is_err) = try_execute_ops_tool(
            0,
            "rudis_safe_remediate",
            &json!({"parameter": "obs-tail-sample-rate-pct", "value": "150", "dry_run": false}),
        )
        .expect("invalid rate should return error directly");
        assert!(is_err);

        // Whitelisted CONFIG SET param with dry_run=false returns None from try_execute_ops_tool
        // and plans into Command::ConfigSet via plan_tool_command
        for allowed_cfg in [
            "hot-key-cache",
            "hot-slot-rebalance",
            "string-compression",
            "autotune-mode",
            "no-appendfsync-on-rewrite",
            "cross-shard-spin",
            "max-new-conns-per-sec",
            "max-keys-scan-limit",
        ] {
            assert!(
                try_execute_ops_tool(
                    0,
                    "rudis_safe_remediate",
                    &json!({"parameter": allowed_cfg, "value": "yes", "dry_run": false})
                )
                .is_none(),
                "whitelisted CONFIG SET param '{}' with dry_run=false should fall through to plan_tool_command",
                allowed_cfg
            );
            let cmd = plan_tool_command(
                "rudis_safe_remediate",
                &json!({"parameter": allowed_cfg, "value": "yes", "dry_run": false}),
            )
            .expect("whitelisted CONFIG SET param should plan cleanly");
            assert!(matches!(cmd, Command::ConfigSet(_)));
        }
    }

    #[test]
    fn test_ops_mcp_direct_tools_in_process() {
        // Data-plane tool returns None
        assert!(try_execute_ops_tool(0, "rudis_kv_get", &json!({"key": "k"})).is_none());

        // rudis_diagnose_all
        let (diag, is_err) =
            try_execute_ops_tool(0, "rudis_diagnose_all", &json!({"focus": "all"})).unwrap();
        assert!(!is_err);
        assert!(matches!(
            diag["status"].as_str(),
            Some("HEALTHY" | "WARN" | "CRITICAL")
        ));
        assert_eq!(diag["focus"], "all");
        assert!(diag["findings"].is_array());
        assert!(diag["recommended_actions"].is_array());
        assert!(diag["signals"]["autotune"].is_object());
        assert!(diag["signals"]["tsdb_cardinality"].is_object());
        assert!(diag["signals"]["observability"].is_object());

        // Invalid focus returns error
        let (_, is_err) =
            try_execute_ops_tool(0, "rudis_diagnose_all", &json!({"focus": "invalid"})).unwrap();
        assert!(is_err);

        // rudis_inspect_hotspots
        let (hs, is_err) = try_execute_ops_tool(0, "rudis_inspect_hotspots", &json!({})).unwrap();
        assert!(!is_err);
        assert!(hs["hot_key_cache_enabled"].is_boolean());
        assert!(hs["hot_slot_rebalance_enabled"].is_boolean());
        assert!(hs["kafka_hot_partitions"].is_object());
        assert!(hs["kafka_hot_partitions"]["top_hot_partitions"].is_array());

        // rudis_inspect_slowlog
        let (sl, is_err) =
            try_execute_ops_tool(0, "rudis_inspect_slowlog", &json!({"count": 5})).unwrap();
        assert!(!is_err);
        assert!(sl["entries"].is_array());
        assert!(sl["autotune_diagnoses"]["recent"].is_array());

        // rudis_inspect_memory
        let (mem, is_err) = try_execute_ops_tool(0, "rudis_inspect_memory", &json!({})).unwrap();
        assert!(!is_err);
        assert!(mem["tsdb_cardinality"]["max_series"].is_u64());

        // rudis_inspect_observability (summary and correlate)
        let (obs, is_err) =
            try_execute_ops_tool(0, "rudis_inspect_observability", &json!({})).unwrap();
        assert!(!is_err);
        assert_eq!(obs["mode"], "summary");
        assert!(obs["health"].is_object());

        let (corr, is_err) = try_execute_ops_tool(
            0,
            "rudis_inspect_observability",
            &json!({"trace_id": "nonexistent-trace"}),
        )
        .unwrap();
        assert!(!is_err);
        assert_eq!(corr["mode"], "correlate");
        assert_eq!(corr["trace_id"], "nonexistent-trace");

        // rudis_inspect_cdc_and_replication
        let (rep, is_err) =
            try_execute_ops_tool(0, "rudis_inspect_cdc_and_replication", &json!({})).unwrap();
        assert!(!is_err);
        assert!(rep["replication"]["online_replicas"].is_u64());
        assert!(rep["cdc_subscriptions"].is_array());
    }

    #[test]
    fn test_handle_mcp_jsonrpc_http_protocol_and_ops() {
        // 1. initialize
        let (status, body) = handle_mcp_jsonrpc_http(
            0,
            br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
        );
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["id"], 1);
        assert_eq!(v["result"]["protocolVersion"], "2024-11-05");
        assert!(v["result"]["capabilities"]["tools"].is_object());
        assert_eq!(v["result"]["serverInfo"]["name"], "rudis");

        // 2. notifications/initialized & ping
        for method in ["notifications/initialized", "ping"] {
            let req = json!({"jsonrpc": "2.0", "id": 2, "method": method}).to_string();
            let (status, body) = handle_mcp_jsonrpc_http(0, req.as_bytes());
            assert_eq!(status, 200);
            let v: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v["result"], json!({}));
        }

        // 3. tools/list returns all 18 tools
        let (status, body) =
            handle_mcp_jsonrpc_http(0, br#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#);
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["result"]["tools"].as_array().unwrap().len(), 18);

        // 4. tools/call rudis_diagnose_all (zero-hop in-process)
        let (status, body) = handle_mcp_jsonrpc_http(
            0,
            br#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"rudis_diagnose_all","arguments":{"focus":"all"}}}"#,
        );
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["id"], 4);
        assert_eq!(v["result"]["isError"], false);
        assert_eq!(v["result"]["structuredContent"]["focus"], "all");

        // 5. Parse error and unknown method
        let (status, body) = handle_mcp_jsonrpc_http(0, b"{not json");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["error"]["code"], -32700);

        let (status, body) =
            handle_mcp_jsonrpc_http(0, br#"{"jsonrpc":"2.0","id":9,"method":"no/such/method"}"#);
        assert_eq!(status, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["error"]["code"], -32601);
    }

    #[test]
    fn test_mcp_kafka_hot_partitions_integration() {
        // Record skewed produce traffic: 1 hot partition receives 90%+ of bytes across 4 partitions.
        crate::kafka::governance::record_produce("mcp-hot-orders", 0, 900, 900_000, 900, 4);
        crate::kafka::governance::record_produce("mcp-hot-orders", 1, 10, 10_000, 10, 0);
        crate::kafka::governance::record_produce("mcp-hot-orders", 2, 10, 10_000, 10, 0);
        crate::kafka::governance::record_produce("mcp-hot-orders", 3, 10, 10_000, 10, 0);

        let (hs, is_err) = try_execute_ops_tool(0, "rudis_inspect_hotspots", &json!({})).unwrap();
        assert!(!is_err);
        let kp = &hs["kafka_hot_partitions"];
        assert!(kp["total_partitions_tracked"].as_u64().unwrap() >= 4);
        assert!(kp["skew_ratio"].as_f64().unwrap() >= 3.0);
        let top = kp["top_hot_partitions"].as_array().unwrap();
        assert!(top.iter().any(|p| {
            p["topic"] == "mcp-hot-orders" && p["partition"] == 0 && p["status"] == "HOT_PARTITION"
        }));

        let (diag, is_err) =
            try_execute_ops_tool(0, "rudis_diagnose_all", &json!({"focus": "hotspots"})).unwrap();
        assert!(!is_err);
        let findings = diag["findings"].as_array().unwrap();
        assert!(findings.iter().any(|f| {
            f["severity"] == "WARN"
                && f["category"] == "hotspots"
                && f["recommendation"]
                    .as_str()
                    .unwrap_or("")
                    .contains("Key-Shared")
        }));
    }
}
