//! Release benchmark for Rudis Unified Observability (OTLP Spans + Logs + Loki + 3-in-1 Correlate).
use rudis::observability::{
    LogRecord, SpanRecord, correlate_by_trace_id, enable_obs_wal, ingest_log_for_port,
    ingest_span_for_port,
};
use std::collections::BTreeMap;
use std::time::Instant;

fn main() {
    let tmp = std::env::temp_dir().join(format!("rudis_obs_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    // 1. In-memory vs WAL-backed Span + Log ingestion (50,000 spans + 50,000 logs across 10,000 traces)
    let n_traces = 10_000usize;
    let spans_per_trace = 5usize;

    // 1a. Pure in-memory (port = 0)
    let t0 = Instant::now();
    for t in 0..n_traces {
        let tid = format!("mem-trace-{:08}", t);
        for s in 0..spans_per_trace {
            ingest_span_for_port(
                0,
                SpanRecord {
                    trace_id: tid.clone(),
                    span_id: format!("sp-{}-{}", t, s),
                    parent_span_id: if s == 0 {
                        String::new()
                    } else {
                        format!("sp-{}-0", t)
                    },
                    service: format!("svc-{}", s),
                    operation: "GET /api/item".to_string(),
                    start_ns: 1_700_000_000_000_000_000 + (t as u64) * 1_000_000,
                    end_ns: 1_700_000_000_005_000_000 + (t as u64) * 1_000_000,
                    status: "OK".to_string(),
                    attrs: BTreeMap::new(),
                },
            );
            ingest_log_for_port(
                0,
                LogRecord {
                    ts_ns: 1_700_000_000_002_000_000 + (t as u64) * 1_000_000,
                    service: format!("svc-{}", s),
                    severity: "ERROR".to_string(),
                    trace_id: tid.clone(),
                    span_id: format!("sp-{}-{}", t, s),
                    body: "upstream timeout talking to payment-db".to_string(),
                    attrs: BTreeMap::new(),
                },
            );
        }
    }
    let mem_secs = t0.elapsed().as_secs_f64();
    let total_events = (n_traces * spans_per_trace * 2) as f64;
    println!(
        "[OBS In-Memory] {:.0} events/s ({:.0} spans+logs in {:.3}s)",
        total_events / mem_secs,
        total_events,
        mem_secs
    );

    // 1b. WAL-backed persistence (port = 19988)
    let wal_port = 19988u16;
    enable_obs_wal(wal_port, tmp.clone());
    let wal_traces = 2_000usize;
    let t1 = Instant::now();
    for t in 0..wal_traces {
        let tid = format!("wal-trace-{:08}", t);
        for s in 0..spans_per_trace {
            ingest_span_for_port(
                wal_port,
                SpanRecord {
                    trace_id: tid.clone(),
                    span_id: format!("wsp-{}-{}", t, s),
                    parent_span_id: String::new(),
                    service: format!("svc-{}", s),
                    operation: "POST /checkout".to_string(),
                    start_ns: 1_700_000_000_000_000_000 + (t as u64) * 1_000_000,
                    end_ns: 1_700_000_000_005_000_000 + (t as u64) * 1_000_000,
                    status: "ERROR".to_string(),
                    attrs: BTreeMap::new(),
                },
            );
            ingest_log_for_port(
                wal_port,
                LogRecord {
                    ts_ns: 1_700_000_000_002_000_000 + (t as u64) * 1_000_000,
                    service: format!("svc-{}", s),
                    severity: "ERROR".to_string(),
                    trace_id: tid.clone(),
                    span_id: format!("wsp-{}-{}", t, s),
                    body: "connection pool exhausted".to_string(),
                    attrs: BTreeMap::new(),
                },
            );
        }
    }
    rudis::observability::flush_obs_wal(wal_port);
    let wal_secs = t1.elapsed().as_secs_f64();
    let wal_events = (wal_traces * spans_per_trace * 2) as f64;
    println!(
        "[OBS WAL-Backed] {:.0} events/s ({:.0} spans+logs in {:.3}s)",
        wal_events / wal_secs,
        wal_events,
        wal_secs
    );

    // 2. 3-in-1 Correlate latency (5,000 queries)
    let q_iters = 5_000usize;
    let t2 = Instant::now();
    let mut total_spans = 0usize;
    for i in 0..q_iters {
        let tid = format!("mem-trace-{:08}", i % n_traces);
        let c = correlate_by_trace_id(&tid, 30_000);
        total_spans += c.spans.len();
    }
    let q_us = t2.elapsed().as_secs_f64() * 1e6 / (q_iters as f64);
    println!(
        "[OBS 3-in-1 Correlate] {:.2} us/query (avg {:.1} spans/trace)",
        q_us,
        total_spans as f64 / q_iters as f64
    );

    let _ = std::fs::remove_dir_all(&tmp);
}
