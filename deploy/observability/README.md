# Rudis + Grafana 3-in-1 Observability Quickstart

Spin up **Rudis** (Redis KV + Kafka + TSDB + OTLP Metrics/Logs/Traces) alongside **Grafana 11** with all three datasources (**Prometheus**, **Loki**, **Tempo**) pre-provisioned and linked via `trace_id`:

```bash
# 1. Start Rudis + Grafana (no login required)
docker compose -f deploy/observability/docker-compose.yml up -d --build

# 2. Send sample correlated OTLP Metrics + Traces + Logs + Loki traffic
python3 deploy/observability/demo_traffic.py http://127.0.0.1:9121

# 3. Open Grafana in your browser
#    http://127.0.0.1:3000
```

## Endpoints Exposed
- **OTLP/gRPC (`:4317`, HTTP/2 `h2c` + gzip)**: `TraceService/Export`, `LogsService/Export`, `MetricsService/Export`
- **OTLP/HTTP (`:9121`, JSON & Protobuf, raw & gzip/chunked)**: `POST /v1/metrics`, `POST /v1/logs`, `POST /v1/traces`
- **Prometheus (`:9121`, 23/23 CNCF PromQL categories)**: `POST /api/v1/write`, `GET /api/v1/query`, `GET /api/v1/query_range`, `GET /api/v1/labels`, `GET /api/v1/series`, `GET /metrics` (incl. auto-generated `traces_spanmetrics_*` RED & `traces_service_graph_request_total`)
- **InfluxDB Line Protocol (`:9121`)**: `POST /api/v2/write`, `POST /write`
- **Grafana Loki (`:9121`, JSON & Snappy Protobuf)**: `POST /loki/api/v1/push`, `GET /loki/api/v1/query_range` (LogQL `|=`, `!=`, `| json`, `| logfmt`, `count_over_time`, `rate`)
- **Grafana Tempo (`:9121`, TraceQL)**: `GET /api/traces/{trace_id}`, `GET /api/search?q={...}`
- **Rudis Native 3-in-1 Correlation (`:9121`)**: `GET /api/v1/correlate?trace_id={trace_id}`
