# Rudis Ops MCP Quickstart Guide (3 分钟接入指南)

Rudis ships with a built-in **Model Context Protocol (MCP)** server exposing **18 native tools** (11 data-plane tools + **7 Ops Auto-Troubleshooting tools**). You can connect any MCP-compatible AI assistant — **Claude Desktop**, **Gemini CLI**, **Cursor**, or custom voice/chat agents — directly to a live Rudis node with zero external middleware.

> **中文速览**：Rudis 内置原生 MCP 服务端，无需额外 Sidecar 即可将 **7 大智能运维排障工具**（全链路体检、热点分析、慢日志归因、内存与 TSDB 基数诊断、可观测性三合一关联、CDC/复制健康检查、安全白名单调优）直接接入 Claude Desktop、Gemini CLI、Cursor 或语音/对话式 AI 运维助手。

---

## 1. Start Rudis with MCP Enabled (启动 Rudis)

MCP is compiled in by default (`--features mcp`). Pass `--metrics-port` to also expose the **Streamable HTTP** endpoint (`POST /mcp`):

```bash
rudis --port 6379 --metrics-port 9121
```

Two zero-dependency transports are available immediately:

| Transport | Endpoint / Command | Best For |
| --- | --- | --- |
| **Streamable HTTP (JSON-RPC 2.0)** | `POST http://127.0.0.1:9121/mcp` | Remote agents, voice/chat backends, Cursor HTTP MCP, `curl` |
| **stdio Bridge (Python stdlib)** | `python3 scripts/rudis_mcp_stdio.py --host 127.0.0.1 --port 6379` | Claude Desktop, Gemini CLI, Cursor local MCP |

---

## 2. Wire Into Your AI Client (客户端接入配置)

### Claude Desktop (`claude_desktop_config.json`)

```json
{
  "mcpServers": {
    "rudis": {
      "command": "python3",
      "args": ["/path/to/rudis/scripts/rudis_mcp_stdio.py", "--host", "127.0.0.1", "--port", "6379"]
    }
  }
}
```

### Gemini CLI (`~/.gemini/settings.json`)

Using **Streamable HTTP** (zero scripts required):

```json
{
  "mcpServers": {
    "rudis": {
      "httpUrl": "http://127.0.0.1:9121/mcp"
    }
  }
}
```

Or using **stdio**:

```json
{
  "mcpServers": {
    "rudis": {
      "command": "python3",
      "args": ["/path/to/rudis/scripts/rudis_mcp_stdio.py"],
      "env": {
        "RUDIS_HOST": "127.0.0.1",
        "RUDIS_PORT": "6379"
      }
    }
  }
}
```

### Cursor (`.cursor/mcp.json`)

```json
{
  "mcpServers": {
    "rudis": {
      "url": "http://127.0.0.1:9121/mcp"
    }
  }
}
```

### Direct HTTP Smoke Test (`curl` / Voice & Custom Agents)

```bash
# 1. Initialize MCP session
curl -s http://127.0.0.1:9121/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}'

# 2. List all 18 built-in tools
curl -s http://127.0.0.1:9121/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'

# 3. Run zero-hop full-system health diagnosis
curl -s http://127.0.0.1:9121/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"rudis_diagnose_all","arguments":{"focus":"all"}}}'
```

---

## 3. Reference: The 7 Ops MCP Tools (7 大运维排障工具速查)

All 7 Ops tools execute **in-process with zero network hops** for read-only inspection and dry-run previews.

| Tool Name | Key Arguments | What It Inspects / Does |
| --- | --- | --- |
| `rudis_diagnose_all` | `focus`: `"all"` \| `"latency"` \| `"memory"` \| `"hotspots"` \| `"replication"` \| `"observability"` | Full-system health triage across AutoTune alerts, slowlog, hotkeys, TSDB cardinality, observability error traces, replication lag, and CDC; returns `status` (`HEALTHY` / `WARN` / `CRITICAL`), `findings`, and `recommended_actions`. |
| `rudis_inspect_hotspots` | *(none)* | Reports `hot-key-cache` status, `hot-slot-rebalance` status, and live `HOTKEYS` tracking snapshot. |
| `rudis_inspect_slowlog` | `count` (default `10`, max `128`) | Returns recent `SLOWLOG` entries paired with AutoTune slow-command root-cause diagnoses and recommendations. |
| `rudis_inspect_memory` | `top_k` (default `10`, max `100`) | Returns `MEMORY DOCTOR`, `MEMORY STATS`, allocator counters (`allocated`/`active`/`resident`), `maxmemory`, and Top-K TSDB series/label cardinality breakdown. |
| `rudis_inspect_observability` | `trace_id`, `service`, `limit` (default `20`) | If `trace_id` is provided, runs native 3-in-1 span + log + metric correlation; otherwise returns observability RAM/S3 health summary and recent logs. |
| `rudis_inspect_cdc_and_replication` | *(none)* | Reports online replicas, worst-replica ACK lag, output buffer pressure (`obuf_pct`), backpressure state, and active CDC subscriptions. |
| `rudis_safe_remediate` | `parameter` *(required)*, `value` *(required)*, `dry_run` (default `true`) | Previews (`dry_run: true`) or applies (`dry_run: false`) a strictly allowlisted, reversible runtime parameter. |

---

## 4. Safety Guardrails (安全护栏机制)

`rudis_safe_remediate` is designed for **human-in-the-loop** AI operations:

1. **Dry-run by default (`dry_run: true`)**: Omitting `dry_run` never mutates server state; it returns a structured `would_apply` preview so the operator can confirm before applying.
2. **Strict Reversible Allowlist**: Only these 9 runtime parameters are permitted:
   - `hot-key-cache`
   - `hot-slot-rebalance`
   - `string-compression`
   - `autotune-mode`
   - `no-appendfsync-on-rewrite`
   - `cross-shard-spin`
   - `max-new-conns-per-sec`
   - `max-keys-scan-limit`
   - `obs-tail-sample-rate-pct`
3. **Permanent Block on Destructive / Privileged Operations**: Commands and config parameters such as `FLUSHALL`, `FLUSHDB`, `SHUTDOWN`, `SAVE`, `ACL`, `dir`, `requirepass`, `maxmemory`, and `CONFIG REWRITE` are unconditionally rejected with `isError: true`.

---

## 5. Example Voice & Chat Prompts (实战对话示例)

- **"Why did p99 latency spike?"** / *"最近 p99 延迟为什么飙升？"*
  - Agent calls `rudis_diagnose_all(focus="latency")` -> `rudis_inspect_slowlog(count=20)` -> `rudis_inspect_hotspots()` and pinpoints slow commands or hot-key skew.
- **"Check if any metric has cardinality explosion."** / *"帮我查一下有没有指标出现基数爆炸"*
  - Agent calls `rudis_inspect_memory(top_k=10)` and surfaces the highest-cardinality `top_metrics` and `top_labels` against `max_series`.
- **"Correlate trace `abc123` across logs, spans, and metrics."** / *"关联分析 trace `abc123` 的链路、日志和指标"*
  - Agent calls `rudis_inspect_observability(trace_id="abc123")` for an instant 3-in-1 root-cause view.
- **"Enable hot-key-cache safely."** / *"安全开启热点缓存，先预览再执行"*
  - Agent first calls `rudis_safe_remediate(parameter="hot-key-cache", value="yes", dry_run=true)`, shows the preview, and only runs with `dry_run=false` after confirmation.
