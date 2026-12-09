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

## Endpoints Exposed on `:9121`
- **OTLP/HTTP (JSON & Protobuf)**: `POST /v1/metrics`, `POST /v1/logs`, `POST /v1/traces`
- **Prometheus**: `POST /api/v1/write`, `GET /api/v1/query`, `GET /api/v1/query_range`, `GET /api/v1/labels`, `GET /api/v1/series`, `GET /metrics`
- **InfluxDB Line Protocol**: `POST /api/v2/write`, `POST /write`
- **Grafana Loki**: `POST /loki/api/v1/push`, `GET /loki/api/v1/query_range`
- **Grafana Tempo**: `GET /api/traces/{trace_id}`, `GET /api/search`
- **Rudis Native 3-in-1 Correlation**: `GET /api/v1/correlate?trace_id={trace_id}`
