//! Native Rust Kafka wire-protocol benchmark client for apples-to-apples
//! comparison against Apache Iggy's native Rust `iggy-bench`.
//!
//! Usage:
//!   cargo run --release --example kafka_bench -- <host:port> [partitions=4] [batches=500] [batch_size=100] [payload_bytes=256]

use bytes::Bytes;
use rudis::kafka::protocol::{
    API_FETCH, API_PRODUCE, KafkaRecord, KafkaWriter, encode_record_batch,
};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::Instant;

fn write_req_header(w: &mut KafkaWriter, api_key: i16, api_version: i16, corr_id: i32) {
    w.write_i16(api_key);
    w.write_i16(api_version);
    w.write_i32(corr_id);
    w.write_nullable_string(Some("rbmk"), false);
    w.write_empty_tagged_fields(true);
}

fn build_produce_v9(corr_id: i32, topic: &str, partition: i32, batch: &[u8]) -> Vec<u8> {
    let mut w = KafkaWriter::with_capacity(64 + batch.len());
    write_req_header(&mut w, API_PRODUCE, 9, corr_id);
    w.write_nullable_string(None, true); // transactional_id
    w.write_i16(1); // acks = 1
    w.write_i32(5000); // timeout_ms
    w.write_array_len(1, true);
    w.write_string(topic, true);
    w.write_array_len(1, true);
    w.write_i32(partition);
    w.write_nullable_bytes(Some(batch), true);
    w.write_empty_tagged_fields(true);
    w.write_empty_tagged_fields(true);
    w.write_empty_tagged_fields(true);
    w.into_framed()
}

fn build_fetch_v12(
    corr_id: i32,
    topic: &str,
    partition: i32,
    offset: i64,
    max_bytes: i32,
) -> Vec<u8> {
    let mut w = KafkaWriter::with_capacity(128);
    write_req_header(&mut w, API_FETCH, 12, corr_id);
    w.write_i32(-1); // replica_id
    w.write_i32(0); // max_wait_ms
    w.write_i32(1); // min_bytes
    w.write_i32(max_bytes);
    w.write_i8(0); // isolation_level
    w.write_i32(0); // session_id
    w.write_i32(-1); // session_epoch
    w.write_array_len(1, true);
    w.write_string(topic, true);
    w.write_array_len(1, true);
    w.write_i32(partition);
    w.write_i32(-1); // leader_epoch
    w.write_i64(offset);
    w.write_i32(-1); // last_fetched_epoch
    w.write_i64(-1); // log_start_offset
    w.write_i32(max_bytes);
    w.write_empty_tagged_fields(true);
    w.write_empty_tagged_fields(true);
    w.write_array_len(0, true); // forgotten_topics
    w.write_string("", true); // rack_id
    w.write_empty_tagged_fields(true);
    w.into_framed()
}

fn roundtrip(stream: &mut TcpStream, req: &[u8], resp_buf: &mut Vec<u8>) {
    stream.write_all(req).expect("write failed");
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).expect("read len failed");
    let len = i32::from_be_bytes(len_buf) as usize;
    resp_buf.resize(len, 0);
    stream.read_exact(resp_buf).expect("read body failed");
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let addr = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "127.0.0.1:19099".to_string());
    let partitions: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(4);
    let batches: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(500);
    let batch_size: usize = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(100);
    let payload_bytes: usize = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(256);

    let total_msgs = partitions * batches * batch_size;
    let raw_mb = (total_msgs * payload_bytes) as f64 / (1024.0 * 1024.0);

    // 1. Parallel Produce (same 4 partitions, 500 batches x 100 msgs x 256B as iggy-bench)
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(partitions);
    for p in 0..partitions {
        let addr = addr.clone();
        handles.push(thread::spawn(move || {
            let mut stream = TcpStream::connect(&addr).expect("connect failed");
            let _ = stream.set_nodelay(true);
            let val = Bytes::from(vec![b'A'; payload_bytes]);
            let recs: Vec<KafkaRecord> = (0..batch_size)
                .map(|i| KafkaRecord {
                    offset: i as i64,
                    timestamp_ms: 1_700_000_000_000,
                    key: Some(Bytes::from(format!("k{:04}", i))),
                    value: Some(val.clone()),
                })
                .collect();
            let batch = encode_record_batch(&recs);
            let req = build_produce_v9(1, "rbench", p as i32, &batch);
            let mut resp_buf = Vec::with_capacity(256);
            let mut lats_us = Vec::with_capacity(batches);
            for _ in 0..batches {
                let s = Instant::now();
                roundtrip(&mut stream, &req, &mut resp_buf);
                lats_us.push(s.elapsed().as_micros() as u64);
            }
            lats_us
        }));
    }
    let mut p_lats = Vec::with_capacity(partitions * batches);
    for h in handles {
        p_lats.extend(h.join().unwrap());
    }
    let p_elapsed = t0.elapsed().as_secs_f64();
    p_lats.sort_unstable();

    // 2. Parallel Fetch (same 100 msgs/batch polling as iggy-bench: ~30 KB per fetch)
    let fetch_max_bytes = (batch_size * (payload_bytes + 40)) as i32;
    let t1 = Instant::now();
    let mut f_handles = Vec::with_capacity(partitions);
    for p in 0..partitions {
        let addr = addr.clone();
        f_handles.push(thread::spawn(move || {
            let mut stream = TcpStream::connect(&addr).expect("connect failed");
            let _ = stream.set_nodelay(true);
            let mut resp_buf = Vec::with_capacity(64 * 1024);
            let mut lats_us = Vec::with_capacity(batches);
            for b in 0..batches {
                let offset = (b * batch_size) as i64;
                let req = build_fetch_v12(2, "rbench", p as i32, offset, fetch_max_bytes);
                let s = Instant::now();
                roundtrip(&mut stream, &req, &mut resp_buf);
                lats_us.push(s.elapsed().as_micros() as u64);
            }
            lats_us
        }));
    }
    let mut f_lats = Vec::with_capacity(partitions * batches);
    for h in f_handles {
        f_lats.extend(h.join().unwrap());
    }
    let f_elapsed = t1.elapsed().as_secs_f64();
    f_lats.sort_unstable();

    println!(
        "{{\n  \"produce_msgs_sec\": {:.1},\n  \"produce_mb_sec\": {:.2},\n  \"produce_p50_ms\": {:.3},\n  \"produce_p99_ms\": {:.3},\n  \"fetch_msgs_sec\": {:.1},\n  \"fetch_mb_sec\": {:.2},\n  \"fetch_p50_ms\": {:.3},\n  \"fetch_p99_ms\": {:.3}\n}}",
        total_msgs as f64 / p_elapsed,
        raw_mb / p_elapsed,
        p_lats[p_lats.len() / 2] as f64 / 1000.0,
        p_lats[(p_lats.len() * 99) / 100] as f64 / 1000.0,
        total_msgs as f64 / f_elapsed,
        raw_mb / f_elapsed,
        f_lats[f_lats.len() / 2] as f64 / 1000.0,
        f_lats[(f_lats.len() * 99) / 100] as f64 / 1000.0,
    );
}
