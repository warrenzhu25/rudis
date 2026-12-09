#!/usr/bin/env python3
"""
Zero-dependency demo traffic generator for Rudis 3-in-1 Observability.
Sends correlated OTLP Metrics, OTLP Traces, OTLP Logs, and Loki Logs to Rudis,
then queries the native `/api/v1/correlate` endpoint to show single-call 3-in-1 correlation.

Usage:
  python3 deploy/observability/demo_traffic.py [http://127.0.0.1:9121]
"""

import json
import sys
import time
import urllib.request
import uuid

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://127.0.0.1:9121"


def post_json(path: str, payload: dict):
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{BASE}{path}",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status


def get_json(path: str):
    with urllib.request.urlopen(f"{BASE}{path}", timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main():
    print(f"Sending correlated Metrics + Traces + Logs to {BASE} ...")
    last_slow_tid = None
    counter = 1000

    for i in range(5):
        now_ns = time.time_ns()
        tid = uuid.uuid4().hex
        is_slow = i == 4
        dur_ns = 760_000_000 if is_slow else 18_000_000
        counter += 150

        # 1. OTLP Metrics
        post_json(
            "/v1/metrics",
            {
                "resourceMetrics": [
                    {
                        "resource": {
                            "attributes": [
                                {"key": "service.name", "value": {"stringValue": "checkout"}}
                            ]
                        },
                        "scopeMetrics": [
                            {
                                "metrics": [
                                    {
                                        "name": "demo_http_requests_total",
                                        "sum": {
                                            "dataPoints": [
                                                {
                                                    "timeUnixNano": str(now_ns),
                                                    "asInt": str(counter),
                                                    "attributes": [
                                                        {
                                                            "key": "env",
                                                            "value": {"stringValue": "prod"},
                                                        }
                                                    ],
                                                }
                                            ]
                                        },
                                    },
                                    {
                                        "name": "demo_cpu_usage_pct",
                                        "gauge": {
                                            "dataPoints": [
                                                {
                                                    "timeUnixNano": str(now_ns),
                                                    "asDouble": 84.5 if is_slow else 32.0,
                                                }
                                            ]
                                        },
                                    },
                                ]
                            }
                        ],
                    }
                ]
            },
        )

        # 2. OTLP Traces
        post_json(
            "/v1/traces",
            {
                "resourceSpans": [
                    {
                        "resource": {
                            "attributes": [
                                {"key": "service.name", "value": {"stringValue": "checkout"}}
                            ]
                        },
                        "scopeSpans": [
                            {
                                "spans": [
                                    {
                                        "traceId": tid,
                                        "spanId": f"root-{i:04d}",
                                        "name": "POST /checkout",
                                        "startTimeUnixNano": str(now_ns),
                                        "endTimeUnixNano": str(now_ns + dur_ns),
                                        "status": {"code": 2 if is_slow else 1},
                                    },
                                    {
                                        "traceId": tid,
                                        "spanId": f"db-{i:04d}",
                                        "parentSpanId": f"root-{i:04d}",
                                        "name": "SELECT payment_db",
                                        "startTimeUnixNano": str(now_ns + 5_000_000),
                                        "endTimeUnixNano": str(now_ns + dur_ns - 5_000_000),
                                        "status": {"code": 2 if is_slow else 1},
                                    },
                                ]
                            }
                        ],
                    }
                ]
            },
        )

        # 3. OTLP Logs + Loki Push
        if is_slow:
            last_slow_tid = tid
            post_json(
                "/v1/logs",
                {
                    "resourceLogs": [
                        {
                            "resource": {
                                "attributes": [
                                    {"key": "service.name", "value": {"stringValue": "checkout"}}
                                ]
                            },
                            "scopeLogs": [
                                {
                                    "logRecords": [
                                        {
                                            "timeUnixNano": str(now_ns + 700_000_000),
                                            "severityText": "ERROR",
                                            "traceId": tid,
                                            "spanId": f"db-{i:04d}",
                                            "body": {
                                                "stringValue": "payment-db connection pool exhausted"
                                            },
                                        }
                                    ]
                                }
                            ],
                        }
                    ]
                },
            )
            post_json(
                "/loki/api/v1/push",
                {
                    "streams": [
                        {
                            "stream": {
                                "service": "checkout",
                                "level": "WARN",
                                "trace_id": tid,
                            },
                            "values": [
                                [str(now_ns + 710_000_000), f"trace_id={tid} retrying checkout"]
                            ],
                        }
                    ]
                },
            )
        time.sleep(0.2)

    print(f"\nQuerying 3-in-1 Correlate for slow trace {last_slow_tid}:")
    corr = get_json(f"/api/v1/correlate?trace_id={last_slow_tid}")
    print(
        f"  -> durationMs={corr['durationMs']:.1f}ms | spans={len(corr['spans'])} | "
        f"logs={len(corr['logs'])} | correlated_metrics={len(corr['metrics'])}"
    )
    print("\nOpen Grafana at http://127.0.0.1:3000 (auto-logged in, 3 datasources pre-configured!)")


if __name__ == "__main__":
    main()
