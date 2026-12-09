//! Native Rust Kafka wire-protocol benchmark client for apples-to-apples
//! comparison against Apache Iggy's native Rust `iggy-bench`.
//!
//! Usage:
//!   cargo run --release --example kafka_bench -- <host:port> [partitions=4] [batches=500] [batch_size=100] [payload_bytes=256]

use bytes::Bytes;
use rudis::kafka::protocol::{
    API_CREATE_TOPICS, API_FETCH, API_METADATA, API_PRODUCE, KafkaReader, KafkaRecord, KafkaWriter,
    encode_record_batch,
};
use std::collections::HashMap;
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

fn discover_partition_leaders(bootstrap: &str, topic: &str, partitions: usize) -> Vec<String> {
    let mut stream = TcpStream::connect(bootstrap).expect("bootstrap connect failed");
    let _ = stream.set_nodelay(true);
    let mut resp_buf = Vec::with_capacity(1024);

    // 1. CreateTopics v5 so all `partitions` exist before Metadata lookup.
    let mut cw = KafkaWriter::with_capacity(128);
    write_req_header(&mut cw, API_CREATE_TOPICS, 5, 100);
    cw.write_array_len(1, true);
    cw.write_string(topic, true);
    cw.write_i32(partitions as i32);
    cw.write_i16(1);
    cw.write_array_len(0, true);
    cw.write_array_len(0, true);
    cw.write_empty_tagged_fields(true);
    cw.write_i32(5000);
    cw.write_bool(false);
    cw.write_empty_tagged_fields(true);
    roundtrip(&mut stream, &cw.into_framed(), &mut resp_buf);

    // 2. Metadata v9 to resolve broker addresses and per-partition leader_id.
    let mut mw = KafkaWriter::with_capacity(128);
    write_req_header(&mut mw, API_METADATA, 9, 101);
    mw.write_array_len(1, true);
    mw.write_string(topic, true);
    mw.write_empty_tagged_fields(true);
    mw.write_bool(true);
    mw.write_bool(false);
    mw.write_bool(false);
    mw.write_empty_tagged_fields(true);
    roundtrip(&mut stream, &mw.into_framed(), &mut resp_buf);

    let mut r = KafkaReader::new(&resp_buf);
    let _corr = r.read_i32().expect("corr");
    r.skip_tagged_fields().expect("hdr tags");
    let _throttle = r.read_i32().expect("throttle");
    let brokers_n = r.read_array_len(true).expect("brokers").unwrap_or(0);
    let mut brokers = HashMap::with_capacity(brokers_n);
    for _ in 0..brokers_n {
        let node_id = r.read_i32().expect("node_id");
        let host = r.read_string(true).expect("host");
        let port = r.read_i32().expect("port");
        let _rack = r.read_nullable_string(true).expect("rack");
        r.skip_tagged_fields().expect("broker tags");
        brokers.insert(node_id, format!("{}:{}", host, port));
    }
    let _cluster_id = r.read_nullable_string(true).expect("cluster_id");
    let _controller_id = r.read_i32().expect("controller_id");
    let topics_n = r.read_array_len(true).expect("topics").unwrap_or(0);
    let mut part_addrs = vec![bootstrap.to_string(); partitions];
    for _ in 0..topics_n {
        let _err = r.read_i16().expect("topic err");
        let _name = r.read_string(true).expect("topic name");
        let _internal = r.read_bool().expect("is_internal");
        let parts_n = r.read_array_len(true).expect("parts").unwrap_or(0);
        for _ in 0..parts_n {
            let _perr = r.read_i16().expect("part err");
            let p_idx = r.read_i32().expect("part idx") as usize;
            let leader = r.read_i32().expect("leader");
            let _epoch = r.read_i32().expect("epoch");
            let reps = r.read_array_len(true).expect("reps").unwrap_or(0);
            for _ in 0..reps {
                let _ = r.read_i32().expect("rep");
            }
            let isrs = r.read_array_len(true).expect("isrs").unwrap_or(0);
            for _ in 0..isrs {
                let _ = r.read_i32().expect("isr");
            }
            let off = r.read_array_len(true).expect("off").unwrap_or(0);
            for _ in 0..off {
                let _ = r.read_i32().expect("off_id");
            }
            r.skip_tagged_fields().expect("part tags");
            if p_idx < partitions
                && let Some(leader_addr) = brokers.get(&leader)
            {
                part_addrs[p_idx] = leader_addr.clone();
            }
        }
        let _auth = r.read_i32().expect("topic auth");
        r.skip_tagged_fields().expect("topic tags");
    }
    part_addrs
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
    let part_addrs = discover_partition_leaders(&addr, "rbench", partitions);

    // 1. Parallel Produce (routed directly to each partition's Metadata leader_id)
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(partitions);
    for (p, target_addr) in part_addrs.iter().enumerate() {
        let addr = target_addr.clone();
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

    // 2. Parallel Fetch (routed directly to each partition's Metadata leader_id)
    let fetch_max_bytes = (batch_size * (payload_bytes + 40)) as i32;
    let t1 = Instant::now();
    let mut f_handles = Vec::with_capacity(partitions);
    for (p, target_addr) in part_addrs.iter().enumerate() {
        let addr = target_addr.clone();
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
