//! Native Rust benchmark for Rudis TSDB v2:
//! 1. Gorilla Delta-of-Delta + XOR compression ratio (1M samples)
//! 2. Multi-threaded ingestion throughput (samples/sec) across 32-shard striped storage
//! 3. Inverted Label Index query latency across 10,000 labeled series

use rudis::timeseries::{
    LabelFilter, Sample, gorilla, ingest_labeled_sample, query_matching_series,
};
use std::collections::BTreeMap;
use std::thread;
use std::time::Instant;

fn main() {
    // 1. Gorilla compression ratio on 1,000,000 samples (chunks of 256)
    let total_samples = 1_000_000usize;
    let mut compressed_gauge = 0usize;
    let mut compressed_counter = 0usize;
    let t_enc = Instant::now();
    for c in 0..(total_samples / 256) {
        let base_ts = 1_700_000_000_000u64 + (c as u64) * 256_000;
        let gauge: Vec<Sample> = (0..256u64)
            .map(|i| Sample {
                ts_ms: base_ts + i * 1_000,
                value: 45.0 + (((c as u64 + i) % 16) as f64) * 0.25,
            })
            .collect();
        compressed_gauge += gorilla::encode_chunk(&gauge).len();

        let counter: Vec<Sample> = (0..256u64)
            .map(|i| Sample {
                ts_ms: base_ts + i * 1_000,
                value: ((c as u64) * 256 + i) as f64 * 100.0,
            })
            .collect();
        compressed_counter += gorilla::encode_chunk(&counter).len();
    }
    let enc_secs = t_enc.elapsed().as_secs_f64();
    let raw_bytes = total_samples * 16;
    println!(
        "[Gorilla 1M samples] Gauge: {:.2} B/sample ({:.1}x) | Counter: {:.2} B/sample ({:.1}x) | Encode speed: {:.2}M samples/s",
        compressed_gauge as f64 / total_samples as f64,
        raw_bytes as f64 / compressed_gauge as f64,
        compressed_counter as f64 / total_samples as f64,
        raw_bytes as f64 / compressed_counter as f64,
        (total_samples as f64 * 2.0) / enc_secs / 1e6,
    );

    // 2. Populate 10,000 labeled series for Inverted Label Index query benchmark
    let t_idx = Instant::now();
    for i in 0..10_000usize {
        let mut labels = BTreeMap::new();
        labels.insert("__name__".to_string(), "http_requests_total".to_string());
        labels.insert(
            "env".to_string(),
            if i % 10 == 0 { "prod" } else { "staging" }.to_string(),
        );
        labels.insert("service".to_string(), format!("svc-{}", i % 100));
        labels.insert("instance".to_string(), format!("pod-{}", i));
        let key = format!("bench:ts:{}", i);
        ingest_labeled_sample(0, &key, 1_700_000_000_000, i as f64, 0, &labels);
    }
    let idx_ms = t_idx.elapsed().as_secs_f64() * 1000.0;

    let filters = vec![
        LabelFilter::Eq("env".to_string(), "prod".to_string()),
        LabelFilter::Eq("service".to_string(), "svc-10".to_string()),
    ];
    let q_iters = 500;
    let t_q = Instant::now();
    let mut matched = 0usize;
    for _ in 0..q_iters {
        let res = query_matching_series(&filters, 0, u64::MAX, None);
        matched = res.len();
    }
    let q_us = t_q.elapsed().as_secs_f64() * 1e6 / (q_iters as f64);
    println!(
        "[Inverted Index 10K series] Index build: {:.1} ms | Query (matched {} series): {:.1} us/query",
        idx_ms, matched, q_us
    );

    // 3. Multi-threaded ingestion throughput across 8 threads (100 series/thread x 2,000 samples = 1.6M samples)
    let threads = 8usize;
    let series_per_thread = 100usize;
    let samples_per_series = 2_000u64;
    let t_ing = Instant::now();
    let mut handles = Vec::with_capacity(threads);
    for t in 0..threads {
        handles.push(thread::spawn(move || {
            let empty = BTreeMap::new();
            let keys: Vec<String> = (0..series_per_thread)
                .map(|s| format!("ingest:t{}:s{}", t, s))
                .collect();
            for step in 0..samples_per_series {
                let ts = 1_700_000_000_000 + step * 1_000;
                let val = 42.0 + (step % 16) as f64 * 0.5;
                for k in &keys {
                    ingest_labeled_sample(0, k, ts, val, 0, &empty);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let ing_secs = t_ing.elapsed().as_secs_f64();
    let ing_total = (threads * series_per_thread) as f64 * samples_per_series as f64;
    println!(
        "[8-Thread Sharded Ingest + Gorilla Seal] {:.2}M samples/s ({:.0} samples in {:.2}s)",
        ing_total / ing_secs / 1e6,
        ing_total,
        ing_secs
    );
}
