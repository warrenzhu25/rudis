//! End-to-end tests for the Rudis Kafka wire-protocol gateway (`--kafka-port`).

#[macro_use]
mod common;
use common::*;

use bytes::Bytes;
use rudis::kafka::protocol::{
    API_API_VERSIONS, API_CREATE_TOPICS, API_DELETE_TOPICS, API_FETCH, API_FIND_COORDINATOR,
    API_HEARTBEAT, API_JOIN_GROUP, API_LEAVE_GROUP, API_LIST_OFFSETS, API_METADATA,
    API_OFFSET_COMMIT, API_OFFSET_FETCH, API_PRODUCE, API_SYNC_GROUP, ERR_NONE,
    ERR_UNKNOWN_MEMBER_ID, KafkaReader, KafkaRecord, KafkaWriter, decode_record_batches,
    encode_record_batch,
};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

fn kafka_roundtrip(stream: &mut TcpStream, req: Vec<u8>) -> Vec<u8> {
    stream.write_all(&req).expect("kafka write failed");
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .expect("kafka read length failed");
    let len = i32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    stream
        .read_exact(&mut body)
        .expect("kafka read body failed");
    body
}

fn write_req_header(w: &mut KafkaWriter, api_key: i16, api_version: i16, corr_id: i32, flex: bool) {
    w.write_i16(api_key);
    w.write_i16(api_version);
    w.write_i32(corr_id);
    w.write_nullable_string(Some("rudis-e2e"), false);
    if flex {
        w.write_empty_tagged_fields(true);
    }
}

fn build_produce_v9(
    corr_id: i32,
    acks: i16,
    topic: &str,
    partition: i32,
    records: &[KafkaRecord],
) -> Vec<u8> {
    let batch = encode_record_batch(records);
    let mut w = KafkaWriter::with_capacity(256);
    write_req_header(&mut w, API_PRODUCE, 9, corr_id, true);
    w.write_nullable_string(None, true); // transactional_id
    w.write_i16(acks);
    w.write_i32(5000); // timeout_ms
    w.write_array_len(1, true); // topics
    w.write_string(topic, true);
    w.write_array_len(1, true); // partitions
    w.write_i32(partition);
    w.write_nullable_bytes(Some(&batch), true);
    w.write_empty_tagged_fields(true); // partition tags
    w.write_empty_tagged_fields(true); // topic tags
    w.write_empty_tagged_fields(true); // request tags
    w.into_framed()
}

fn build_fetch_v12(
    corr_id: i32,
    max_wait_ms: i32,
    topic: &str,
    partition: i32,
    fetch_offset: i64,
) -> Vec<u8> {
    let mut w = KafkaWriter::with_capacity(256);
    write_req_header(&mut w, API_FETCH, 12, corr_id, true);
    w.write_i32(-1); // replica_id
    w.write_i32(max_wait_ms);
    w.write_i32(1); // min_bytes
    w.write_i32(1024 * 1024); // max_bytes
    w.write_i8(0); // isolation_level
    w.write_i32(0); // session_id
    w.write_i32(-1); // session_epoch
    w.write_array_len(1, true); // topics
    w.write_string(topic, true);
    w.write_array_len(1, true); // partitions
    w.write_i32(partition);
    w.write_i32(-1); // current_leader_epoch
    w.write_i64(fetch_offset);
    w.write_i32(-1); // last_fetched_epoch
    w.write_i64(-1); // log_start_offset
    w.write_i32(1024 * 1024); // partition_max_bytes
    w.write_empty_tagged_fields(true); // part tags
    w.write_empty_tagged_fields(true); // topic tags
    w.write_array_len(0, true); // forgotten_topics
    w.write_string("", true); // rack_id
    w.write_empty_tagged_fields(true); // req tags
    w.into_framed()
}

#[test]
fn test_kafka_gateway_produce_fetch_blocking_and_redis_interop() {
    let redis_port = 16901;
    let kafka_port = 19092;
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    start_test_server(redis_port, 4);

    // Wait briefly for Kafka listener on all shards.
    let mut kstream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            kstream = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut kstream = kstream.expect("failed to connect to Rudis Kafka port");
    kstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // 1. ApiVersions v3 (flexible body, v0 response header!)
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_API_VERSIONS, 3, 1, true);
        w.write_string("rudis-e2e", true); // client_software_name
        w.write_string("0.1.0", true); // client_software_version
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 1); // correlation_id (v0 header!)
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let api_count = r.read_array_len(true).unwrap().unwrap();
        assert!(
            api_count >= 7,
            "expected >= 7 supported APIs, got {}",
            api_count
        );
    }

    // 2. CreateTopics v5: create "orders" with 4 partitions (spread across 4 shards!)
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_CREATE_TOPICS, 5, 2, true);
        w.write_array_len(1, true);
        w.write_string("orders", true);
        w.write_i32(4); // num_partitions
        w.write_i16(1); // replication_factor
        w.write_array_len(0, true); // assignments
        w.write_array_len(0, true); // configs
        w.write_empty_tagged_fields(true);
        w.write_i32(5000); // timeout_ms
        w.write_bool(false); // validate_only
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 2);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_i32().unwrap(), 0); // throttle_time_ms
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }

    // 3. Metadata v9: verify broker port and 4 partitions
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_METADATA, 9, 3, true);
        w.write_array_len(1, true);
        w.write_string("orders", true);
        w.write_empty_tagged_fields(true);
        w.write_bool(true); // allow_auto_topic_creation
        w.write_bool(false); // include_cluster_auth
        w.write_bool(false); // include_topic_auth
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 3);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1); // 1 broker
        assert_eq!(r.read_i32().unwrap(), 0); // node_id
        let _host = r.read_string(true).unwrap();
        assert_eq!(r.read_i32().unwrap(), kafka_port as i32);
        let _rack = r.read_nullable_string(true).unwrap();
        r.skip_tagged_fields().unwrap();
        assert_eq!(
            r.read_nullable_string(true).unwrap().as_deref(),
            Some("rudis-kafka")
        );
        assert_eq!(r.read_i32().unwrap(), 0); // controller_id
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1); // 1 topic
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert!(!r.read_bool().unwrap()); // is_internal
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 4); // 4 partitions
    }

    // 4. Produce v9: send 2 records to partition 0
    let batch1 = vec![
        KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_001,
            key: Some(Bytes::from_static(b"order-1")),
            value: Some(Bytes::from_static(b"{\"item\":\"laptop\"}")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: 1_700_000_000_002,
            key: Some(Bytes::from_static(b"order-2")),
            value: Some(Bytes::from_static(b"{\"item\":\"mouse\"}")),
        },
    ];
    {
        let resp = kafka_roundtrip(&mut kstream, build_produce_v9(4, 1, "orders", 0, &batch1));
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 4);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0); // partition 0
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(r.read_i64().unwrap(), 0); // base_offset = 0
    }

    // 5. Fetch v12 from offset 0: verify exact RecordBatch v2 + CRC32C
    {
        let resp = kafka_roundtrip(&mut kstream, build_fetch_v12(5, 0, "orders", 0, 0));
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 5);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _session_id = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0); // partition 0
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(r.read_i64().unwrap(), 2); // high_watermark = 2
        let _lso = r.read_i64().unwrap();
        assert_eq!(r.read_i64().unwrap(), 0); // log_start_offset = 0
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 0); // aborted_tx
        let _pref_replica = r.read_i32().unwrap();
        let raw_batch = r.read_nullable_bytes(true).unwrap().unwrap();
        let decoded = decode_record_batches(raw_batch).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].offset, 0);
        assert_eq!(decoded[0].key.as_deref(), Some(b"order-1".as_slice()));
        assert_eq!(
            decoded[0].value.as_deref(),
            Some(b"{\"item\":\"laptop\"}".as_slice())
        );
        assert_eq!(decoded[1].offset, 1);
        assert_eq!(decoded[1].key.as_deref(), Some(b"order-2".as_slice()));
    }

    // 6. Blocking long-poll Fetch at offset 2 (max_wait_ms = 2000), woken early by Produce!
    let producer_handle = thread::spawn(move || {
        thread::sleep(Duration::from_millis(120));
        let mut pstream = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)).unwrap();
        let batch2 = vec![KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_003,
            key: Some(Bytes::from_static(b"order-3")),
            value: Some(Bytes::from_static(b"woken-up")),
        }];
        let _ = kafka_roundtrip(&mut pstream, build_produce_v9(99, 1, "orders", 0, &batch2));
    });

    let t0 = Instant::now();
    let resp = kafka_roundtrip(&mut kstream, build_fetch_v12(6, 2000, "orders", 0, 2));
    let elapsed = t0.elapsed();
    producer_handle.join().unwrap();
    assert!(
        elapsed < Duration::from_millis(1200),
        "long-poll Fetch should wake immediately on Produce, took {:?}",
        elapsed
    );
    {
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 6);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _session_id = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _topic = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _part = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(r.read_i64().unwrap(), 3); // high_watermark = 3
        let _lso = r.read_i64().unwrap();
        let _log_start = r.read_i64().unwrap();
        let _aborted = r.read_array_len(true).unwrap().unwrap();
        let _pref = r.read_i32().unwrap();
        let raw_batch = r.read_nullable_bytes(true).unwrap().unwrap();
        let decoded = decode_record_batches(raw_batch).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].offset, 2);
        assert_eq!(decoded[0].value.as_deref(), Some(b"woken-up".as_slice()));
    }

    // 7. ListOffsets v7 (latest = -1 -> 3, earliest = -2 -> 0)
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_LIST_OFFSETS, 7, 7, true);
        w.write_i32(-1); // replica_id
        w.write_i8(0); // isolation_level
        w.write_array_len(1, true);
        w.write_string("orders", true);
        w.write_array_len(1, true);
        w.write_i32(0); // partition 0
        w.write_i32(-1); // current_leader_epoch
        w.write_i64(-1); // latest
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 7);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _ts = r.read_i64().unwrap();
        assert_eq!(r.read_i64().unwrap(), 3); // latest offset = 3
    }

    // 8. Unified Redis + Kafka interop: read the exact Kafka records via Redis XLEN & XRANGE!
    let mut rstream = TcpStream::connect(format!("127.0.0.1:{}", redis_port)).unwrap();
    let xlen = send_and_read(&mut rstream, b"XLEN __kafka:orders:0\r\n");
    assert_eq!(xlen, ":3\r\n");
    let xrange = send_and_read(&mut rstream, b"XRANGE __kafka:orders:0 - +\r\n");
    assert!(xrange.contains("order-1"));
    assert!(xrange.contains("laptop"));
    assert!(xrange.contains("woken-up"));

    // 9. DeleteTopics v4: verify cleanup
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_DELETE_TOPICS, 4, 8, true);
        w.write_array_len(1, true);
        w.write_string("orders", true);
        w.write_i32(5000);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 8);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }
    let xlen_after = send_and_read(&mut rstream, b"XLEN __kafka:orders:0\r\n");
    assert_eq!(xlen_after, ":0\r\n");
}

#[test]
fn test_kafka_chunked_nvme_tiering_cold_read_and_redis_xrange() {
    let redis_port = 16902;
    let kafka_port = 19093;
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    // Low 4 KB chunk seal threshold so 60 x 512 B records seal multiple NVMe chunks.
    rudis::kafka::set_stream_chunk_bytes(redis_port, 4096);
    start_test_server(redis_port, 2);

    let mut kstream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            kstream = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut kstream = kstream.expect("failed to connect to Kafka port");
    kstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // Produce 6 batches of 10 x 512B records = 60 records (~30 KB).
    let pad = "X".repeat(480);
    for batch_idx in 0..6 {
        let mut recs = Vec::with_capacity(10);
        for j in 0..10 {
            let seq = batch_idx * 10 + j;
            recs.push(KafkaRecord {
                offset: j as i64,
                timestamp_ms: 1_700_000_000_000 + seq as i64,
                key: Some(Bytes::from(format!("k-{:03}", seq))),
                value: Some(Bytes::from(format!("msg-{:03}-{}", seq, pad))),
            });
        }
        let resp = kafka_roundtrip(
            &mut kstream,
            build_produce_v9(100 + batch_idx, 1, "tiered_logs", 0, &recs),
        );
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 100 + batch_idx);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _p = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(r.read_i64().unwrap(), (batch_idx * 10) as i64);
    }

    // Verify NVMe tiering actually stashed immutable stream chunks to disk.
    let stashes = rudis::tiering::get_tier_stats(redis_port)
        .total_stashes
        .load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        stashes >= 2,
        "expected >= 2 sealed stream chunks stashed to NVMe, got {}",
        stashes
    );

    // Fetch ALL 60 records starting from offset 0 (spans cold NVMe chunks + hot RAM tail).
    let resp = kafka_roundtrip(&mut kstream, build_fetch_v12(200, 0, "tiered_logs", 0, 0));
    let mut r = KafkaReader::new(&resp);
    assert_eq!(r.read_i32().unwrap(), 200);
    r.skip_tagged_fields().unwrap();
    let _throttle = r.read_i32().unwrap();
    assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    let _session = r.read_i32().unwrap();
    assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
    let _t = r.read_string(true).unwrap();
    assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
    let _p = r.read_i32().unwrap();
    assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    assert_eq!(r.read_i64().unwrap(), 60); // high_watermark
    let _lso = r.read_i64().unwrap();
    assert_eq!(r.read_i64().unwrap(), 0); // log_start_offset
    let _aborted = r.read_array_len(true).unwrap().unwrap();
    let _pref = r.read_i32().unwrap();
    let raw_batch = r.read_nullable_bytes(true).unwrap().unwrap();
    let decoded = decode_record_batches(raw_batch).unwrap();
    assert_eq!(decoded.len(), 60);
    for (i, rec) in decoded.iter().enumerate() {
        assert_eq!(rec.offset, i as i64);
        assert_eq!(rec.key.as_deref(), Some(format!("k-{:03}", i).as_bytes()));
        assert!(
            rec.value
                .as_deref()
                .unwrap()
                .starts_with(format!("msg-{:03}-", i).as_bytes())
        );
    }

    // Verify Redis XLEN & XRANGE seamlessly span cold NVMe chunks + hot RAM tail!
    let mut rstream = TcpStream::connect(format!("127.0.0.1:{}", redis_port)).unwrap();
    let xlen = send_and_read(&mut rstream, b"XLEN __kafka:tiered_logs:0\r\n");
    assert_eq!(xlen, ":60\r\n");
    let xrange = send_and_read(
        &mut rstream,
        b"XRANGE __kafka:tiered_logs:0 - + COUNT 2\r\n",
    );
    assert!(xrange.contains("k-000"));
    assert!(xrange.contains("k-001"));
}

#[test]
fn test_kafka_consumer_group_lifecycle_and_persistent_offsets() {
    let redis_port = 16903;
    let kafka_port = 19094;
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    start_test_server(redis_port, 2);

    let mut kstream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            kstream = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut kstream = kstream.expect("failed to connect to Kafka port");
    kstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // 1. FindCoordinator v3
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_FIND_COORDINATOR, 3, 1, true);
        w.write_string("cg-orders", true);
        w.write_i8(0);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 1);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _err_msg = r.read_nullable_string(true).unwrap();
        assert_eq!(r.read_i32().unwrap(), 0);
        let _host = r.read_string(true).unwrap();
        assert_eq!(r.read_i32().unwrap(), kafka_port as i32);
    }

    // 2. JoinGroup v7
    let (generation_id, member_id) = {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_JOIN_GROUP, 7, 2, true);
        w.write_string("cg-orders", true);
        w.write_i32(30_000);
        w.write_i32(60_000);
        w.write_string("", true);
        w.write_nullable_string(None, true);
        w.write_string("consumer", true);
        w.write_array_len(1, true);
        w.write_string("range", true);
        w.write_nullable_bytes(Some(b"sub-meta"), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 2);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let gen_id = r.read_i32().unwrap();
        let _ptype = r.read_nullable_string(true).unwrap();
        assert_eq!(r.read_string(true).unwrap(), "range");
        let leader = r.read_string(true).unwrap();
        let mid = r.read_string(true).unwrap();
        assert_eq!(leader, mid);
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        (gen_id, mid)
    };

    // 3. SyncGroup v5
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_SYNC_GROUP, 5, 3, true);
        w.write_string("cg-orders", true);
        w.write_i32(generation_id);
        w.write_string(&member_id, true);
        w.write_nullable_string(None, true);
        w.write_nullable_string(Some("consumer"), true);
        w.write_nullable_string(Some("range"), true);
        w.write_array_len(1, true);
        w.write_string(&member_id, true);
        w.write_nullable_bytes(Some(b"assigned-p0"), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 3);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _ptype = r.read_nullable_string(true).unwrap();
        let _pname = r.read_nullable_string(true).unwrap();
        assert_eq!(
            r.read_nullable_bytes(true).unwrap(),
            Some(b"assigned-p0".as_slice())
        );
    }

    // 4. Heartbeat v4 -> ERR_NONE
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_HEARTBEAT, 4, 4, true);
        w.write_string("cg-orders", true);
        w.write_i32(generation_id);
        w.write_string(&member_id, true);
        w.write_nullable_string(None, true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 4);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }

    // 5. OffsetCommit v8 -> commit offset 42
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_OFFSET_COMMIT, 8, 5, true);
        w.write_string("cg-orders", true);
        w.write_i32(generation_id);
        w.write_string(&member_id, true);
        w.write_nullable_string(None, true);
        w.write_array_len(1, true);
        w.write_string("orders", true);
        w.write_array_len(1, true);
        w.write_i32(0);
        w.write_i64(42);
        w.write_i32(0);
        w.write_nullable_string(None, true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 5);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }

    // 6. OffsetFetch v7 -> verify 42 + verify Redis KV persistence!
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_OFFSET_FETCH, 7, 6, true);
        w.write_string("cg-orders", true);
        w.write_array_len(1, true);
        w.write_string("orders", true);
        w.write_array_len(1, true);
        w.write_i32(0);
        w.write_empty_tagged_fields(true);
        w.write_bool(false);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 6);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "orders");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i64().unwrap(), 42);
    }
    let mut rstream = TcpStream::connect(format!("127.0.0.1:{}", redis_port)).unwrap();
    let kv = send_and_read(&mut rstream, b"GET __kafka_offset:cg-orders:orders:0\r\n");
    assert_eq!(kv, "$2\r\n42\r\n");

    // 7. LeaveGroup v4 -> subsequent Heartbeat fails with ERR_UNKNOWN_MEMBER_ID
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_LEAVE_GROUP, 4, 7, true);
        w.write_string("cg-orders", true);
        w.write_array_len(1, true);
        w.write_string(&member_id, true);
        w.write_nullable_string(None, true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 7);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_HEARTBEAT, 4, 8, true);
        w.write_string("cg-orders", true);
        w.write_i32(generation_id);
        w.write_string(&member_id, true);
        w.write_nullable_string(None, true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 8);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_UNKNOWN_MEMBER_ID);
    }
}

#[test]
fn test_durable_pubsub_replay_and_kafka_interop() {
    let redis_port = 16904;
    let kafka_port = 19095;
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::set_durable_pubsub_prefix(redis_port, Some("durable:".to_string()));
    start_test_server(redis_port, 2);

    let mut rstream = TcpStream::connect(format!("127.0.0.1:{}", redis_port)).unwrap();
    let p1 = send_and_read(&mut rstream, b"PUBLISH durable:events hello-1\r\n");
    assert_eq!(p1, ":0\r\n");
    let p2 = send_and_read(&mut rstream, b"PUBLISH durable:events hello-2\r\n");
    assert_eq!(p2, ":0\r\n");

    // 1. Replay durable Pub/Sub channel via Redis Streams
    let xlen = send_and_read(&mut rstream, b"XLEN __kafka:pubsub_durable:events:0\r\n");
    assert_eq!(xlen, ":2\r\n");
    let xrange = send_and_read(
        &mut rstream,
        b"XRANGE __kafka:pubsub_durable:events:0 - +\r\n",
    );
    assert!(xrange.contains("hello-1"));
    assert!(xrange.contains("hello-2"));

    // 2. Consume the exact same durable Pub/Sub channel over Kafka port 9092!
    let mut kstream = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)).unwrap();
    kstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let resp = kafka_roundtrip(
        &mut kstream,
        build_fetch_v12(1, 0, "pubsub_durable:events", 0, 0),
    );
    let mut r = KafkaReader::new(&resp);
    assert_eq!(r.read_i32().unwrap(), 1);
    r.skip_tagged_fields().unwrap();
    let _throttle = r.read_i32().unwrap();
    assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    let _session = r.read_i32().unwrap();
    assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
    let _topic = r.read_string(true).unwrap();
    assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
    let _part = r.read_i32().unwrap();
    assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    assert_eq!(r.read_i64().unwrap(), 2); // high_watermark = 2
    let _lso = r.read_i64().unwrap();
    let _log_start = r.read_i64().unwrap();
    let _aborted = r.read_array_len(true).unwrap().unwrap();
    let _pref = r.read_i32().unwrap();
    let raw_batch = r.read_nullable_bytes(true).unwrap().unwrap();
    let decoded = decode_record_batches(raw_batch).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].value.as_deref(), Some(b"hello-1".as_slice()));
    assert_eq!(decoded[1].value.as_deref(), Some(b"hello-2".as_slice()));
}

#[test]
fn test_kafka_raw_passthrough_wal_durability_and_xrange() {
    let redis_port = 16905;
    let kafka_port = 19096;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_kafka_wal_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::log::set_kafka_wal_sync(redis_port, rudis::kafka::log::KafkaWalSync::Fsync);
    start_test_server(redis_port, 2);

    let mut kstream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            kstream = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut kstream = kstream.expect("failed to connect to Kafka port");
    kstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // Produce two batches -> verify sequential base_offset patching (0, then 2)
    let recs1 = [
        KafkaRecord {
            offset: 0,
            timestamp_ms: 1700000001,
            key: Some(Bytes::from_static(b"k0")),
            value: Some(Bytes::from_static(b"wal-msg-0")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: 1700000002,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(b"wal-msg-1")),
        },
    ];
    let resp1 = kafka_roundtrip(&mut kstream, build_produce_v9(1, 1, "wal-topic", 0, &recs1));
    let mut r1 = KafkaReader::new(&resp1);
    assert_eq!(r1.read_i32().unwrap(), 1);
    r1.skip_tagged_fields().unwrap();
    assert_eq!(r1.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r1.read_string(true).unwrap(), "wal-topic");
    assert_eq!(r1.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r1.read_i32().unwrap(), 0);
    assert_eq!(r1.read_i16().unwrap(), ERR_NONE);
    assert_eq!(r1.read_i64().unwrap(), 0);

    let recs2 = [KafkaRecord {
        offset: 0,
        timestamp_ms: 1700000003,
        key: Some(Bytes::from_static(b"k2")),
        value: Some(Bytes::from_static(b"wal-msg-2")),
    }];
    let resp2 = kafka_roundtrip(&mut kstream, build_produce_v9(2, 1, "wal-topic", 0, &recs2));
    let mut r2 = KafkaReader::new(&resp2);
    assert_eq!(r2.read_i32().unwrap(), 2);
    r2.skip_tagged_fields().unwrap();
    assert_eq!(r2.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r2.read_string(true).unwrap(), "wal-topic");
    assert_eq!(r2.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r2.read_i32().unwrap(), 0);
    assert_eq!(r2.read_i16().unwrap(), ERR_NONE);
    assert_eq!(r2.read_i64().unwrap(), 2);

    // 1. Verify per-shard WAL file exists on disk with KWAL magic header
    let wal_files: Vec<_> = std::fs::read_dir(&tmp_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(&format!("rudis_kafka_wal_{}_s", redis_port))
        })
        .collect();
    assert_eq!(wal_files.len(), 1, "expected 1 per-shard WAL file");
    let wal_bytes = std::fs::read(wal_files[0].path()).unwrap();
    assert!(wal_bytes.starts_with(b"KWAL"));
    assert!(wal_bytes.len() > 120);

    // 2. Zero-deserialization Fetch returns all 3 records with patched offsets 0, 1, 2
    let fresp = kafka_roundtrip(&mut kstream, build_fetch_v12(3, 0, "wal-topic", 0, 0));
    let mut fr = KafkaReader::new(&fresp);
    assert_eq!(fr.read_i32().unwrap(), 3);
    fr.skip_tagged_fields().unwrap();
    let _throttle = fr.read_i32().unwrap();
    assert_eq!(fr.read_i16().unwrap(), ERR_NONE);
    let _session = fr.read_i32().unwrap();
    assert_eq!(fr.read_array_len(true).unwrap().unwrap(), 1);
    let _t = fr.read_string(true).unwrap();
    assert_eq!(fr.read_array_len(true).unwrap().unwrap(), 1);
    let _p = fr.read_i32().unwrap();
    assert_eq!(fr.read_i16().unwrap(), ERR_NONE);
    assert_eq!(fr.read_i64().unwrap(), 3);
    let _lso = fr.read_i64().unwrap();
    let _ls = fr.read_i64().unwrap();
    let _ab = fr.read_array_len(true).unwrap().unwrap();
    let _pr = fr.read_i32().unwrap();
    let raw = fr.read_nullable_bytes(true).unwrap().unwrap();
    let decoded = decode_record_batches(raw).unwrap();
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].offset, 0);
    assert_eq!(decoded[1].offset, 1);
    assert_eq!(decoded[2].offset, 2);
    assert_eq!(decoded[2].value.as_deref(), Some(b"wal-msg-2".as_slice()));

    // 3. Verify Redis XLEN + XRANGE on-demand interop
    let mut rstream = TcpStream::connect(format!("127.0.0.1:{}", redis_port)).unwrap();
    assert_eq!(
        send_and_read(&mut rstream, b"XLEN __kafka:wal-topic:0\r\n"),
        ":3\r\n"
    );
    let xr = send_and_read(&mut rstream, b"XRANGE __kafka:wal-topic:0 - +\r\n");
    assert!(xr.contains("wal-msg-0"));
    assert!(xr.contains("wal-msg-2"));

    // 4. Simulate crash with a torn tail frame appended to the WAL, then recover on a fresh port!
    let orig_wal = wal_files[0].path();
    let recover_redis_port = 16906;
    let recover_kafka_port = 19097;
    let recover_dir =
        std::env::temp_dir().join(format!("rudis_kafka_wal_recover_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&recover_dir);
    std::fs::create_dir_all(&recover_dir).unwrap();
    // Copy original WAL to both shard slots (or exact shard name for recover_redis_port)
    let orig_name = orig_wal.file_name().unwrap().to_string_lossy().to_string();
    let shard_suffix = orig_name
        .strip_prefix(&format!("rudis_kafka_wal_{}_", redis_port))
        .unwrap(); // e.g. "s0_seg00000000.log"
    let target_wal = recover_dir.join(format!(
        "rudis_kafka_wal_{}_{}",
        recover_redis_port, shard_suffix
    ));
    let mut corrupted = std::fs::read(&orig_wal).unwrap();
    // Append a torn/partial KWAL tail frame simulating mid-write SIGKILL / power loss!
    corrupted.extend_from_slice(
        b"KWAL\x10\x00\x00\x00\xff\x00\x00\x00\x03\x00\x00\x00\x00\x00\x00\x00partial",
    );
    std::fs::write(&target_wal, &corrupted).unwrap();

    rudis::config::set_data_dir(recover_redis_port, recover_dir.clone());
    rudis::kafka::set_kafka_port(recover_redis_port, Some(recover_kafka_port));
    rudis::kafka::log::set_kafka_wal_sync(
        recover_redis_port,
        rudis::kafka::log::KafkaWalSync::Fsync,
    );
    start_test_server(recover_redis_port, 2);

    let mut rkstream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", recover_kafka_port)) {
            rkstream = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut rkstream = rkstream.expect("failed to connect to recovered Kafka port");
    rkstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // Verify all 3 fsync'd records survived torn-tail truncation and are Fetch-able!
    let rfresp = kafka_roundtrip(&mut rkstream, build_fetch_v12(10, 0, "wal-topic", 0, 0));
    let mut rfr = KafkaReader::new(&rfresp);
    assert_eq!(rfr.read_i32().unwrap(), 10);
    rfr.skip_tagged_fields().unwrap();
    let _throttle = rfr.read_i32().unwrap();
    assert_eq!(rfr.read_i16().unwrap(), ERR_NONE);
    let _session = rfr.read_i32().unwrap();
    assert_eq!(rfr.read_array_len(true).unwrap().unwrap(), 1);
    let _t = rfr.read_string(true).unwrap();
    assert_eq!(rfr.read_array_len(true).unwrap().unwrap(), 1);
    let _p = rfr.read_i32().unwrap();
    assert_eq!(rfr.read_i16().unwrap(), ERR_NONE);
    assert_eq!(rfr.read_i64().unwrap(), 3); // high_watermark = 3 recovered!
    let _lso = rfr.read_i64().unwrap();
    let _ls = rfr.read_i64().unwrap();
    let _ab = rfr.read_array_len(true).unwrap().unwrap();
    let _pr = rfr.read_i32().unwrap();
    let rraw = rfr.read_nullable_bytes(true).unwrap().unwrap();
    let rdecoded = decode_record_batches(rraw).unwrap();
    assert_eq!(rdecoded.len(), 3);
    assert_eq!(rdecoded[0].offset, 0);
    assert_eq!(rdecoded[0].value.as_deref(), Some(b"wal-msg-0".as_slice()));
    assert_eq!(rdecoded[2].offset, 2);
    assert_eq!(rdecoded[2].value.as_deref(), Some(b"wal-msg-2".as_slice()));

    // Verify subsequent Produce continues cleanly at offset 3!
    let recs3 = [KafkaRecord {
        offset: 0,
        timestamp_ms: 1700000004,
        key: Some(Bytes::from_static(b"k3")),
        value: Some(Bytes::from_static(b"wal-msg-3-after-crash")),
    }];
    let resp3 = kafka_roundtrip(
        &mut rkstream,
        build_produce_v9(11, 1, "wal-topic", 0, &recs3),
    );
    let mut r3 = KafkaReader::new(&resp3);
    assert_eq!(r3.read_i32().unwrap(), 11);
    r3.skip_tagged_fields().unwrap();
    assert_eq!(r3.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r3.read_string(true).unwrap(), "wal-topic");
    assert_eq!(r3.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r3.read_i32().unwrap(), 0);
    assert_eq!(r3.read_i16().unwrap(), ERR_NONE);
    assert_eq!(r3.read_i64().unwrap(), 3); // base_offset = 3!

    let _ = std::fs::remove_dir_all(&tmp_dir);
    let _ = std::fs::remove_dir_all(&recover_dir);
}

#[test]
fn test_kafka_rolling_wal_gc_tombstone_kip345_and_advertise_host() {
    let redis_port = 16908;
    let kafka_port = 19098;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_kafka_prod_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::set_kafka_advertise_host(redis_port, Some("rudis-broker.internal".to_string()));
    rudis::kafka::log::set_kafka_wal_sync(redis_port, rudis::kafka::log::KafkaWalSync::Write);
    // Small 4 KB rolling segments + 8 KB retention to exercise rolling + unlink GC!
    rudis::kafka::log::set_wal_segment_bytes(redis_port, 4096);
    rudis::kafka::set_stream_chunk_bytes(redis_port, 4096);
    rudis::kafka::set_stream_retention_bytes(redis_port, 8192);
    start_test_server(redis_port, 2);

    let mut kstream = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            kstream = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut kstream = kstream.expect("failed to connect to Kafka port");
    kstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // 1. Verify `--kafka-advertise-host` in FindCoordinator v3
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_FIND_COORDINATOR, 3, 1, true);
        w.write_string("cg-static", true);
        w.write_i8(0);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 1);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _err_msg = r.read_nullable_string(true).unwrap();
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_string(true).unwrap(), "rudis-broker.internal");
        assert_eq!(r.read_i32().unwrap(), kafka_port as i32);
    }

    // 2. Verify KIP-345 Static Membership (group.instance.id) rolling rejoin -> ZERO generation bump
    //    and preference for `cooperative-sticky` protocol!
    let (gen1, mid1) = {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_JOIN_GROUP, 7, 2, true);
        w.write_string("cg-static", true);
        w.write_i32(30_000);
        w.write_i32(60_000);
        w.write_string("", true);
        w.write_nullable_string(Some("pod-consumer-0"), true); // group_instance_id
        w.write_string("consumer", true);
        w.write_array_len(2, true);
        w.write_string("range", true);
        w.write_nullable_bytes(Some(b"m1"), true);
        w.write_empty_tagged_fields(true);
        w.write_string("cooperative-sticky", true);
        w.write_nullable_bytes(Some(b"m2"), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 2);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let g = r.read_i32().unwrap();
        let _pt = r.read_nullable_string(true).unwrap();
        assert_eq!(r.read_string(true).unwrap(), "cooperative-sticky");
        let _leader = r.read_string(true).unwrap();
        let mid = r.read_string(true).unwrap();
        (g, mid)
    };
    // Rolling restart rejoins with empty member_id + SAME group_instance_id -> same member_id & same gen!
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_JOIN_GROUP, 7, 3, true);
        w.write_string("cg-static", true);
        w.write_i32(30_000);
        w.write_i32(60_000);
        w.write_string("", true);
        w.write_nullable_string(Some("pod-consumer-0"), true);
        w.write_string("consumer", true);
        w.write_array_len(1, true);
        w.write_string("cooperative-sticky", true);
        w.write_nullable_bytes(Some(b"m2"), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 3);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(
            r.read_i32().unwrap(),
            gen1,
            "KIP-345 static rejoin must not bump generation"
        );
        let _pt = r.read_nullable_string(true).unwrap();
        let _pn = r.read_string(true).unwrap();
        let _leader = r.read_string(true).unwrap();
        assert_eq!(
            r.read_string(true).unwrap(),
            mid1,
            "KIP-345 must reuse static member_id"
        );
    }

    // 2c. Verify KIP-848 ConsumerGroupHeartbeat (API Key 68, v0): server-side
    //     partition assignment without JoinGroup/SyncGroup stop-the-world!
    {
        rudis::kafka::create_topic(redis_port, "kip848-events", 4).unwrap();
        let mut w = KafkaWriter::default();
        write_req_header(
            &mut w,
            rudis::kafka::protocol::API_CONSUMER_GROUP_HEARTBEAT,
            0,
            4,
            true,
        );
        w.write_string("cg-kip848", true);
        w.write_string("", true); // member_id empty -> server assigns
        w.write_i32(0); // member_epoch = 0 -> join
        w.write_nullable_string(Some("k848-pod-0"), true);
        w.write_nullable_string(None, true);
        w.write_i32(30_000);
        w.write_array_len(1, true);
        w.write_string("kip848-events", true);
        w.write_nullable_string(Some("uniform"), true);
        w.write_array_len(0, true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 4);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _err_msg = r.read_nullable_string(true).unwrap();
        let assigned_mid = r.read_nullable_string(true).unwrap().unwrap();
        assert!(assigned_mid.starts_with("k848-pod-0-"));
        assert_eq!(r.read_i32().unwrap(), 1); // member_epoch = 1
        assert_eq!(r.read_i32().unwrap(), 5000); // heartbeat_interval_ms
        assert_eq!(r.read_i8().unwrap(), 1); // non-null assignment struct
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1); // 1 topic assigned
        let _uuid = r.read_bytes_exact(16).unwrap();
        let p_len = r.read_array_len(true).unwrap().unwrap();
        assert_eq!(
            p_len, 4,
            "single consumer must be assigned all 4 partitions"
        );
        for expected_p in 0..4 {
            assert_eq!(r.read_i32().unwrap(), expected_p);
        }
    }

    // 3. Multi-partition parallel Produce across 4 partitions in ONE frame + rolling WAL segments
    let payload = Bytes::from(vec![b'x'; 1024]);
    for round in 0..8 {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_PRODUCE, 9, 10 + round, true);
        w.write_nullable_string(None, true);
        w.write_i16(1);
        w.write_i32(5000);
        w.write_array_len(1, true);
        w.write_string("multi-part", true);
        w.write_array_len(4, true);
        for p in 0..4 {
            let batch = encode_record_batch(&[KafkaRecord {
                offset: 0,
                timestamp_ms: 1700000000 + round as i64,
                key: Some(Bytes::from(format!("p{}", p))),
                value: Some(payload.clone()),
            }]);
            w.write_i32(p);
            w.write_nullable_bytes(Some(&batch), true);
            w.write_empty_tagged_fields(true);
        }
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 10 + round);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "multi-part");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 4);
        for p in 0..4 {
            assert_eq!(r.read_i32().unwrap(), p);
            assert_eq!(r.read_i16().unwrap(), ERR_NONE);
            assert_eq!(r.read_i64().unwrap(), round as i64);
            let _ts = r.read_i64().unwrap();
            let _ls = r.read_i64().unwrap();
            let _re = r.read_array_len(true).unwrap();
            let _em = r.read_nullable_string(true).unwrap();
            r.skip_tagged_fields().unwrap();
        }
    }

    // Verify rolling WAL segments were created (`_seg00000000.log`, `_seg00000001.log`, ...)
    let seg_count = std::fs::read_dir(&tmp_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains("_seg"))
        .count();
    assert!(
        seg_count >= 2,
        "expected rolling WAL segments, got {}",
        seg_count
    );

    // 4. DeleteTopics writes KDEL tombstone -> verify deleted topic does NOT resurrect on recovery!
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_DELETE_TOPICS, 4, 50, true);
        w.write_array_len(1, true);
        w.write_string("multi-part", true);
        w.write_i32(5000);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut kstream, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 50);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "multi-part");
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }

    // Recover the WAL directory on a fresh port and confirm `multi-part` stayed deleted!
    let rec_redis = 16909;
    let rec_kafka = 19099;
    let rec_dir = std::env::temp_dir().join(format!("rudis_kafka_prod_rec_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&rec_dir);
    std::fs::create_dir_all(&rec_dir).unwrap();
    for entry in std::fs::read_dir(&tmp_dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(rest) = name.strip_prefix(&format!("rudis_kafka_wal_{}_", redis_port)) {
            let dst = rec_dir.join(format!("rudis_kafka_wal_{}_{}", rec_redis, rest));
            let _ = std::fs::copy(entry.path(), dst);
        }
    }
    rudis::config::set_data_dir(rec_redis, rec_dir.clone());
    rudis::kafka::set_kafka_port(rec_redis, Some(rec_kafka));
    start_test_server(rec_redis, 2);

    let mut rstream = TcpStream::connect(format!("127.0.0.1:{}", rec_redis)).unwrap();
    assert_eq!(
        send_and_read(&mut rstream, b"XLEN __kafka:multi-part:0\r\n"),
        ":0\r\n",
        "deleted topic must not resurrect after WAL recovery!"
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
    let _ = std::fs::remove_dir_all(&rec_dir);
}

#[test]
fn test_kafka_per_shard_virtual_brokers_zero_hop_routing() {
    let redis_port = 16912;
    let kafka_port = 19120; // Reserves 19120..=19123 for 4 shards.
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::set_kafka_per_shard_ports(redis_port, true);
    start_test_server(redis_port, 4);

    // Wait for all 4 per-shard virtual broker ports to come up.
    for shard_id in 0..4u16 {
        let mut connected = false;
        for _ in 0..40 {
            if TcpStream::connect(format!("127.0.0.1:{}", kafka_port + shard_id)).is_ok() {
                connected = true;
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        assert!(
            connected,
            "failed to connect to per-shard Kafka virtual broker port {}",
            kafka_port + shard_id
        );
    }

    // 1. Create a 4-partition topic on bootstrap broker 0 (port 19120).
    let mut boot = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)).unwrap();
    boot.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    {
        let mut w = KafkaWriter::with_capacity(128);
        write_req_header(&mut w, API_CREATE_TOPICS, 5, 1, true);
        w.write_array_len(1, true);
        w.write_string("direct-topic", true);
        w.write_i32(4); // 4 partitions
        w.write_i16(1); // replication_factor
        w.write_array_len(0, true); // assignments
        w.write_array_len(0, true); // configs
        w.write_empty_tagged_fields(true);
        w.write_i32(5000);
        w.write_bool(false);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut boot, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 1);
    }

    // 2. Query Metadata v9 from BOTH shard 0 (19120) and shard 2 (19122) to confirm
    //    identical broker list (ports 19120..=19123) and partition leader_id mappings.
    let mut leaders = [-1i32; 4];
    for query_port in [kafka_port, kafka_port + 2] {
        let mut s = TcpStream::connect(format!("127.0.0.1:{}", query_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut w = KafkaWriter::with_capacity(128);
        write_req_header(&mut w, API_METADATA, 9, 2, true);
        w.write_array_len(1, true);
        w.write_string("direct-topic", true);
        w.write_empty_tagged_fields(true);
        w.write_bool(false);
        w.write_bool(false);
        w.write_bool(false);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(&mut s, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 2);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        let brokers_n = r.read_array_len(true).unwrap().unwrap();
        assert_eq!(brokers_n, 4, "expected 4 virtual brokers");
        for idx in 0..4i32 {
            assert_eq!(r.read_i32().unwrap(), idx);
            let _host = r.read_string(true).unwrap();
            assert_eq!(r.read_i32().unwrap(), (kafka_port + idx as u16) as i32);
            let _rack = r.read_nullable_string(true).unwrap();
            r.skip_tagged_fields().unwrap();
        }
        let _cluster_id = r.read_nullable_string(true).unwrap();
        assert_eq!(r.read_i32().unwrap(), 0); // controller_id
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        assert_eq!(r.read_string(true).unwrap(), "direct-topic");
        let _is_internal = r.read_bool().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 4);
        for _ in 0..4 {
            assert_eq!(r.read_i16().unwrap(), ERR_NONE);
            let p = r.read_i32().unwrap();
            let leader = r.read_i32().unwrap();
            assert!(
                (0..4).contains(&leader),
                "leader_id {} out of range",
                leader
            );
            let _epoch = r.read_i32().unwrap();
            let replicas_n = r.read_array_len(true).unwrap().unwrap();
            assert_eq!(replicas_n, 1);
            assert_eq!(r.read_i32().unwrap(), leader);
            let isr_n = r.read_array_len(true).unwrap().unwrap();
            assert_eq!(isr_n, 1);
            assert_eq!(r.read_i32().unwrap(), leader);
            let _offline = r.read_array_len(true).unwrap().unwrap();
            r.skip_tagged_fields().unwrap();
            if query_port == kafka_port {
                leaders[p as usize] = leader;
            } else {
                assert_eq!(leaders[p as usize], leader);
            }
        }
    }
    let mut sorted_leaders = leaders;
    sorted_leaders.sort_unstable();
    assert_eq!(
        sorted_leaders,
        [0, 1, 2, 3],
        "4 partitions must spread 1-to-1 across all 4 shards (no birthday-paradox hotspot)"
    );

    // 3. Produce & Fetch each partition directly on its advertised leader virtual broker port!
    for (p, &leader) in leaders.iter().enumerate() {
        let mut ls =
            TcpStream::connect(format!("127.0.0.1:{}", kafka_port + leader as u16)).unwrap();
        ls.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let payload = format!("zero-hop-p{}-shard{}", p, leader);
        let prod_req = build_produce_v9(
            10 + p as i32,
            1,
            "direct-topic",
            p as i32,
            &[KafkaRecord {
                offset: 0,
                timestamp_ms: 1_700_000_000_000,
                key: Some(Bytes::from(format!("k{}", p))),
                value: Some(Bytes::from(payload.clone())),
            }],
        );
        let _ = kafka_roundtrip(&mut ls, prod_req);

        let fetch_req = build_fetch_v12(20 + p as i32, 0, "direct-topic", p as i32, 0);
        let fresp = kafka_roundtrip(&mut ls, fetch_req);
        let mut r = KafkaReader::new(&fresp);
        assert_eq!(r.read_i32().unwrap(), 20 + p as i32);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _sess = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "direct-topic");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), p as i32);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _hw = r.read_i64().unwrap();
        let _lso = r.read_i64().unwrap();
        let _log_start = r.read_i64().unwrap();
        let _aborted = r.read_array_len(true).unwrap().unwrap();
        let _pref_rep = r.read_i32().unwrap();
        let records_bytes = r.read_nullable_bytes(true).unwrap().unwrap();
        let recs = decode_record_batches(records_bytes).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].value.as_ref().unwrap().as_ref(), payload.as_bytes());
    }
}

#[test]
fn test_kafka_idempotent_dedup_timestamp_index_and_sticky_migration() {
    use rudis::kafka::protocol::{ERR_OUT_OF_ORDER_SEQUENCE_NUMBER, crc32c};

    let redis_port = 16915;
    let kafka_port = 19130; // Single-port 4-shard server (exercises sticky connection migration!)
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    start_test_server(redis_port, 4);

    let mut ks = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            ks = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut ks = ks.expect("connect kafka failed");
    ks.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // Helper: encode RecordBatch v2 with explicit producer_id, epoch, base_seq, and recomputed CRC32C.
    let make_idempotent_batch =
        |pid: i64, epoch: i16, base_seq: i32, ts_ms: i64, tag: &str| -> Vec<u8> {
            let mut batch = encode_record_batch(&[
                KafkaRecord {
                    offset: 0,
                    timestamp_ms: ts_ms,
                    key: Some(Bytes::from(format!("{}-0", tag))),
                    value: Some(Bytes::from(format!("val-{}-0", tag))),
                },
                KafkaRecord {
                    offset: 1,
                    timestamp_ms: ts_ms,
                    key: Some(Bytes::from(format!("{}-1", tag))),
                    value: Some(Bytes::from(format!("val-{}-1", tag))),
                },
            ]);
            batch[43..51].copy_from_slice(&pid.to_be_bytes());
            batch[51..53].copy_from_slice(&epoch.to_be_bytes());
            batch[53..57].copy_from_slice(&base_seq.to_be_bytes());
            let new_crc = crc32c(&batch[21..]);
            batch[17..21].copy_from_slice(&new_crc.to_be_bytes());
            batch
        };

    let send_produce = |s: &mut TcpStream, corr: i32, batch: &[u8]| -> (i16, i64) {
        let mut w = KafkaWriter::with_capacity(64 + batch.len());
        write_req_header(&mut w, API_PRODUCE, 9, corr, true);
        w.write_nullable_string(None, true);
        w.write_i16(1);
        w.write_i32(5000);
        w.write_array_len(1, true);
        w.write_string("idem-topic", true);
        w.write_array_len(1, true);
        w.write_i32(0);
        w.write_nullable_bytes(Some(batch), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        let err = r.read_i16().unwrap();
        let base_off = r.read_i64().unwrap();
        (err, base_off)
    };

    // 1. First produce: pid=42, epoch=0, seq=0 (2 records, ts=1_700_000_010_000) -> base_offset=0
    let b1 = make_idempotent_batch(42, 0, 0, 1_700_000_010_000, "b1");
    assert_eq!(send_produce(&mut ks, 1, &b1), (ERR_NONE, 0));

    // 2. Exact duplicate retry of b1 -> idempotently returns base_offset=0 without duplicating!
    assert_eq!(send_produce(&mut ks, 2, &b1), (ERR_NONE, 0));

    // 3. Out-of-order sequence (seq=5 when expected=2) -> ERR_OUT_OF_ORDER_SEQUENCE_NUMBER (45)
    let b_bad = make_idempotent_batch(42, 0, 5, 1_700_000_015_000, "bad");
    assert_eq!(
        send_produce(&mut ks, 3, &b_bad).0,
        ERR_OUT_OF_ORDER_SEQUENCE_NUMBER
    );

    // 4. Valid next batch (seq=2, ts=1_700_000_020_000) -> base_offset=2 (proves retry did NOT duplicate!)
    let b2 = make_idempotent_batch(42, 0, 2, 1_700_000_020_000, "b2");
    assert_eq!(send_produce(&mut ks, 4, &b2), (ERR_NONE, 2));

    // 5. O(log N) Timestamp ListOffsets: target=1_700_000_015_000 must resolve to offset 2!
    {
        let mut w = KafkaWriter::with_capacity(128);
        write_req_header(&mut w, API_LIST_OFFSETS, 5, 5, false);
        w.write_i32(-1);
        w.write_i8(0);
        w.write_array_len(1, false);
        w.write_string("idem-topic", false);
        w.write_array_len(1, false);
        w.write_i32(0);
        w.write_i32(-1);
        w.write_i64(1_700_000_015_000);
        let resp = kafka_roundtrip(&mut ks, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 5);
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(false).unwrap().unwrap(), 1);
        let _t = r.read_string(false).unwrap();
        assert_eq!(r.read_array_len(false).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let resolved_ts = r.read_i64().unwrap();
        let resolved_off = r.read_i64().unwrap();
        assert_eq!(resolved_ts, 1_700_000_020_000);
        assert_eq!(resolved_off, 2);
    }

    // 6. Single-port sticky connection migration: 6 consecutive Fetches on the same TCP stream
    //    must seamlessly migrate after 3 remote hits and keep returning exact records with zero drop!
    for i in 0..6i32 {
        let freq = build_fetch_v12(10 + i, 0, "idem-topic", 0, 0);
        let fresp = kafka_roundtrip(&mut ks, freq);
        let mut r = KafkaReader::new(&fresp);
        assert_eq!(r.read_i32().unwrap(), 10 + i);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _sess = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let hwm = r.read_i64().unwrap();
        assert_eq!(
            hwm, 4,
            "must have exactly 4 records (no duplicate from retry!)"
        );
    }
}

#[test]
fn test_kafka_p1_multireplica_acks_all_via_psync2() {
    let master_redis = 16918;
    let master_kafka = 19140;
    let replica_redis = 16919;
    let replica_kafka = 19141;

    rudis::kafka::set_kafka_port(master_redis, Some(master_kafka));
    rudis::kafka::set_kafka_port(replica_redis, Some(replica_kafka));
    start_test_server(master_redis, 2);
    start_test_server(replica_redis, 2);

    // Wait for both Kafka ports and Redis ports.
    for p in [master_redis, replica_redis, master_kafka, replica_kafka] {
        for _ in 0..40 {
            if TcpStream::connect(format!("127.0.0.1:{}", p)).is_ok() {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
    }

    // Attach replica to master via standard Redis PSYNC2.
    let mut rconn = TcpStream::connect(format!("127.0.0.1:{}", replica_redis)).unwrap();
    rconn
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(
        send_and_read(
            &mut rconn,
            format!("REPLICAOF 127.0.0.1 {}\r\n", master_redis).as_bytes()
        ),
        "+OK\r\n"
    );

    // Wait until PSYNC2 link is up on the replica.
    let mut linked = false;
    for _ in 0..80 {
        let info = send_and_read(&mut rconn, b"INFO replication\r\n");
        if info.contains("master_link_status:up") {
            linked = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        linked,
        "replica failed to complete PSYNC2 handshake with master"
    );

    // Produce a batch with `acks = -1` (Kafka `acks=all`) on the MASTER.
    let mut mk = TcpStream::connect(format!("127.0.0.1:{}", master_kafka)).unwrap();
    mk.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let prod_req = build_produce_v9(
        1,
        -1, // acks = all (waits for PSYNC2 replica ACK!)
        "ha-topic",
        0,
        &[
            KafkaRecord {
                offset: 0,
                timestamp_ms: 1_700_000_100_000,
                key: Some(Bytes::from_static(b"ha-k0")),
                value: Some(Bytes::from_static(b"replicated-ha-payload-0")),
            },
            KafkaRecord {
                offset: 1,
                timestamp_ms: 1_700_000_100_001,
                key: Some(Bytes::from_static(b"ha-k1")),
                value: Some(Bytes::from_static(b"replicated-ha-payload-1")),
            },
        ],
    );
    let _ = kafka_roundtrip(&mut mk, prod_req);

    // Fetch directly from the REPLICA's Kafka port and confirm exact zero-copy replication!
    let mut rk = TcpStream::connect(format!("127.0.0.1:{}", replica_kafka)).unwrap();
    rk.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut replicated_ok = false;
    for _ in 0..40 {
        let fresp = kafka_roundtrip(&mut rk, build_fetch_v12(2, 0, "ha-topic", 0, 0));
        let mut r = KafkaReader::new(&fresp);
        assert_eq!(r.read_i32().unwrap(), 2);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _sess = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let hwm = r.read_i64().unwrap();
        let _lso = r.read_i64().unwrap();
        let _log_start = r.read_i64().unwrap();
        let _aborted = r.read_array_len(true).unwrap().unwrap();
        let _pref_rep = r.read_i32().unwrap();
        if hwm >= 2 {
            let records_bytes = r.read_nullable_bytes(true).unwrap().unwrap();
            let recs = decode_record_batches(records_bytes).unwrap();
            assert_eq!(recs.len(), 2);
            assert_eq!(
                recs[0].value.as_ref().unwrap().as_ref(),
                b"replicated-ha-payload-0"
            );
            assert_eq!(
                recs[1].value.as_ref().unwrap().as_ref(),
                b"replicated-ha-payload-1"
            );
            replicated_ok = true;
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        replicated_ok,
        "Kafka acks=-1 batch was not replicated to replica via PSYNC2"
    );
}

static COMPACTION_RETENTION_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct DeleteRetentionGuard<'a> {
    _lock: std::sync::MutexGuard<'a, ()>,
    prev_ms: u64,
}

impl<'a> DeleteRetentionGuard<'a> {
    fn new(ms: u64) -> Self {
        let lock = COMPACTION_RETENTION_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev_ms = rudis::kafka::log::get_compaction_delete_retention_ms();
        rudis::kafka::log::set_compaction_delete_retention_ms(ms);
        Self {
            _lock: lock,
            prev_ms,
        }
    }
}

impl Drop for DeleteRetentionGuard<'_> {
    fn drop(&mut self) {
        rudis::kafka::log::set_compaction_delete_retention_ms(self.prev_ms);
    }
}

#[test]
fn test_kafka_log_compaction_dedup_and_tombstone() {
    let _retention_guard = DeleteRetentionGuard::new(0);
    let redis_port = 16920;
    let kafka_port = 19150;
    let tmp_dir = std::env::temp_dir().join(format!(
        "rudis_kafka_compact_e2e_{}_{}",
        std::process::id(),
        redis_port
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::log::set_kafka_wal_sync(redis_port, rudis::kafka::log::KafkaWalSync::Fsync);
    // Trigger automatic compaction after 3 batches on compacted topics.
    rudis::kafka::log::set_compaction_batch_threshold(redis_port, 3);
    start_test_server(redis_port, 2);

    let mut ks = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            ks = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut ks = ks.expect("failed to connect to Kafka port");
    ks.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // 1. CreateTopics v5 with `cleanup.policy=compact` config over Kafka wire protocol.
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_CREATE_TOPICS, 5, 1, true);
        w.write_array_len(1, true); // topics
        w.write_string("compacted-kv", true);
        w.write_i32(1); // num_partitions
        w.write_i16(1); // replication_factor
        w.write_array_len(0, true); // assignments
        w.write_array_len(1, true); // configs
        w.write_string("cleanup.policy", true);
        w.write_nullable_string(Some("compact"), true);
        w.write_empty_tagged_fields(true); // config entry tags
        w.write_empty_tagged_fields(true); // topic tags
        w.write_i32(5000); // timeout_ms
        w.write_bool(false); // validate_only
        w.write_empty_tagged_fields(true); // request tags

        let resp = kafka_roundtrip(&mut ks, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 1);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_i32().unwrap(), 0); // throttle_time_ms
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "compacted-kv");
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }
    assert!(
        rudis::kafka::is_topic_compacted(redis_port, "compacted-kv"),
        "CreateTopics with cleanup.policy=compact must enable compaction"
    );

    // 2. Produce 3 batches with duplicate keys + tombstone:
    //    offset 0: k1=v1, offset 1: k2=v2
    //    offset 2: k1=v1_updated, offset 3: k2=<tombstone/null>
    //    offset 4: k3=v3
    let b1 = [
        KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_200_001,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(b"v1")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: 1_700_000_200_002,
            key: Some(Bytes::from_static(b"k2")),
            value: Some(Bytes::from_static(b"v2")),
        },
    ];
    let _ = kafka_roundtrip(&mut ks, build_produce_v9(2, 1, "compacted-kv", 0, &b1));

    let b2 = [
        KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_200_003,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(b"v1_updated")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: 1_700_000_200_004,
            key: Some(Bytes::from_static(b"k2")),
            value: None, // Tombstone!
        },
    ];
    let _ = kafka_roundtrip(&mut ks, build_produce_v9(3, 1, "compacted-kv", 0, &b2));

    let b3 = [KafkaRecord {
        offset: 0,
        timestamp_ms: 1_700_000_200_005,
        key: Some(Bytes::from_static(b"k3")),
        value: Some(Bytes::from_static(b"v3")),
    }];
    let _ = kafka_roundtrip(&mut ks, build_produce_v9(4, 1, "compacted-kv", 0, &b3));

    // 3. Wait for background async threshold compaction to finish and apply via Phase 3
    //    (triggered on Fetch/Produce), deduplicating 5 -> 2 records.
    let mut stats = None;
    for attempt in 0..80 {
        let _ = kafka_roundtrip(
            &mut ks,
            build_fetch_v12(100 + attempt, 0, "compacted-kv", 0, 0),
        );
        if let Some(s) =
            rudis::kafka::log::last_compaction_stats(redis_port, "__kafka:compacted-kv:0")
        {
            stats = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let (before, after) =
        stats.expect("expected automatic background compaction stats after 3rd batch");
    assert_eq!(before, 5);
    assert_eq!(after, 2);
    assert!(after < before);

    // 4. Fetch via Kafka Fetch v12 wire protocol and verify compacted state:
    //    k1 -> v1_updated (offset 2), k2 -> GONE, k3 -> v3 (offset 4), HWM == 5.
    {
        let fresp = kafka_roundtrip(&mut ks, build_fetch_v12(5, 0, "compacted-kv", 0, 0));
        let mut r = KafkaReader::new(&fresp);
        assert_eq!(r.read_i32().unwrap(), 5);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _sess = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "compacted-kv");
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), 0);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let hwm = r.read_i64().unwrap();
        assert_eq!(hwm, 5, "high_watermark must remain 5 after compaction");
        let _lso = r.read_i64().unwrap();
        let log_start = r.read_i64().unwrap();
        assert_eq!(log_start, 2, "log_start_offset should advance to offset 2");
        let _aborted = r.read_array_len(true).unwrap().unwrap();
        let _pref_rep = r.read_i32().unwrap();
        let raw_bytes = r.read_nullable_bytes(true).unwrap().unwrap();
        let decoded = decode_record_batches(raw_bytes).unwrap();

        assert_eq!(decoded.len(), 2, "only k1(updated) and k3 must survive");
        assert_eq!(decoded[0].offset, 2);
        assert_eq!(decoded[0].timestamp_ms, 1_700_000_200_003);
        assert_eq!(decoded[0].key.as_deref(), Some(b"k1".as_slice()));
        assert_eq!(decoded[0].value.as_deref(), Some(b"v1_updated".as_slice()));
        assert_eq!(decoded[1].offset, 4);
        assert_eq!(decoded[1].timestamp_ms, 1_700_000_200_005);
        assert_eq!(decoded[1].key.as_deref(), Some(b"k3".as_slice()));
        assert_eq!(decoded[1].value.as_deref(), Some(b"v3".as_slice()));
        assert!(
            !decoded
                .iter()
                .any(|rec| rec.key.as_deref() == Some(b"k2".as_slice())),
            "tombstoned key k2 must be completely removed"
        );
    }

    // 5. Direct `compact_partition_on_shard` verification: unkeyed preservation + WAL GC.
    let direct_port = 16921;
    let direct_dir = std::env::temp_dir().join(format!(
        "rudis_kafka_compact_direct_{}_{}",
        std::process::id(),
        direct_port
    ));
    let _ = std::fs::remove_dir_all(&direct_dir);
    std::fs::create_dir_all(&direct_dir).unwrap();

    rudis::config::set_data_dir(direct_port, direct_dir.clone());
    rudis::kafka::log::set_kafka_wal_sync(direct_port, rudis::kafka::log::KafkaWalSync::Fsync);
    rudis::kafka::set_topic_compacted(direct_port, "direct-compact", true);
    rudis::kafka::log::set_compaction_batch_threshold(direct_port, 0);

    let stream_key = "__kafka:direct-compact:0";
    let key_bytes = Bytes::from_static(b"__kafka:direct-compact:0");
    let raw1 = Bytes::from(encode_record_batch(&b1));
    let raw2 = Bytes::from(encode_record_batch(&b2));
    let raw3 = Bytes::from(encode_record_batch(&[
        KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_200_005,
            key: Some(Bytes::from_static(b"k3")),
            value: Some(Bytes::from_static(b"v3")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: 1_700_000_200_006,
            key: None,
            value: Some(Bytes::from_static(b"unkeyed-msg")),
        },
    ]));
    rudis::kafka::log::produce_raw_on_shard(direct_port, 0, &key_bytes, raw1, false).unwrap();
    rudis::kafka::log::produce_raw_on_shard(direct_port, 0, &key_bytes, raw2, false).unwrap();
    rudis::kafka::log::produce_raw_on_shard(direct_port, 0, &key_bytes, raw3, false).unwrap();

    let seg0 = direct_dir.join(format!(
        "rudis_kafka_wal_{}_s0_seg00000000.log",
        direct_port
    ));
    let seg1 = direct_dir.join(format!(
        "rudis_kafka_wal_{}_s0_seg00000001.log",
        direct_port
    ));
    assert!(seg0.exists(), "initial WAL segment 0 must exist");

    let (rec_before, rec_after) =
        rudis::kafka::log::compact_partition_on_shard(direct_port, 0, stream_key)
            .expect("compact_partition_on_shard must succeed");
    assert_eq!(rec_before, 6);
    assert_eq!(rec_after, 3);
    assert!(rec_after < rec_before);

    assert!(
        !seg0.exists(),
        "obsolete pre-compaction WAL segment 0 must be reclaimed"
    );
    assert!(seg1.exists(), "compacted WAL segment 1 must exist");

    let (fetched, hwm, log_start) =
        rudis::kafka::log::fetch_raw_on_shard(direct_port, 0, &key_bytes, 0, 1024 * 1024, None)
            .expect("fetch_raw_on_shard must return compacted batch");
    assert_eq!(hwm, 6);
    assert_eq!(log_start, 2);
    let recs = decode_record_batches(&fetched).unwrap();
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0].offset, 2);
    assert_eq!(recs[0].key.as_deref(), Some(b"k1".as_slice()));
    assert_eq!(recs[0].value.as_deref(), Some(b"v1_updated".as_slice()));
    assert_eq!(recs[1].offset, 4);
    assert_eq!(recs[1].key.as_deref(), Some(b"k3".as_slice()));
    assert_eq!(recs[1].value.as_deref(), Some(b"v3".as_slice()));
    assert_eq!(recs[2].offset, 5);
    assert_eq!(recs[2].key, None);
    assert_eq!(recs[2].value.as_deref(), Some(b"unkeyed-msg".as_slice()));

    let _ = std::fs::remove_dir_all(&tmp_dir);
    let _ = std::fs::remove_dir_all(&direct_dir);
}

#[test]
fn test_kafka_kip848_two_phase_incremental_sticky_rebalance() {
    let redis_port = 16932;
    let kafka_port = 19932;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_kip848_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::create_topic(redis_port, "kip848-inc", 4).unwrap();
    start_test_server(redis_port, 2);

    let mut ks = loop {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            break s;
        }
        thread::sleep(Duration::from_millis(20));
    };

    type Kip848Assign = Vec<([u8; 16], Vec<i32>)>;
    let send_hb = |s: &mut TcpStream,
                   corr: i32,
                   member_id: &str,
                   member_epoch: i32,
                   topics: Option<&[&str]>,
                   owned: Option<&[([u8; 16], Vec<i32>)]>|
     -> (i16, String, i32, Option<Kip848Assign>) {
        let mut w = KafkaWriter::new_framed(128);
        write_req_header(
            &mut w,
            rudis::kafka::protocol::API_CONSUMER_GROUP_HEARTBEAT,
            0,
            corr,
            true,
        );
        w.write_string("cg-kip848-inc", true);
        w.write_string(member_id, true);
        w.write_i32(member_epoch);
        w.write_nullable_string(None, true); // instance_id
        w.write_nullable_string(None, true); // rack_id
        w.write_i32(30_000); // rebalance_timeout_ms
        match topics {
            None => w.write_uvarint(0),
            Some(ts) => {
                w.write_array_len(ts.len(), true);
                for t in ts {
                    w.write_string(t, true);
                }
            }
        }
        w.write_nullable_string(Some("sticky"), true); // server_assignor
        match owned {
            None => w.write_uvarint(0),
            Some(tps) => {
                w.write_array_len(tps.len(), true);
                for (u, ps) in tps {
                    for b in u {
                        w.write_i8(*b as i8);
                    }
                    w.write_array_len(ps.len(), true);
                    for p in ps {
                        w.write_i32(*p);
                    }
                    w.write_empty_tagged_fields(true);
                }
            }
        }
        w.write_empty_tagged_fields(true);

        let resp = kafka_roundtrip(s, w.finish_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        let err = r.read_i16().unwrap();
        let _err_msg = r.read_nullable_string(true).unwrap();
        let mid = r.read_nullable_string(true).unwrap().unwrap_or_default();
        let ep = r.read_i32().unwrap();
        let _hb_ms = r.read_i32().unwrap();
        let assign_tag = r.read_i8().unwrap();
        let assign = if assign_tag == -1 {
            None
        } else {
            let n = r.read_array_len(true).unwrap().unwrap_or(0);
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                let mut u = [0u8; 16];
                u.copy_from_slice(r.read_bytes_exact(16).unwrap());
                let pn = r.read_array_len(true).unwrap().unwrap_or(0);
                let mut ps = Vec::with_capacity(pn);
                for _ in 0..pn {
                    ps.push(r.read_i32().unwrap());
                }
                r.skip_tagged_fields().unwrap();
                out.push((u, ps));
            }
            r.skip_tagged_fields().unwrap();
            Some(out)
        };
        (err, mid, ep, assign)
    };

    // 1. Member A joins -> gets all 4 partitions [0, 1, 2, 3], epoch 1.
    let (err, mid_a, ep_a, assign_a) = send_hb(&mut ks, 1, "", 0, Some(&["kip848-inc"]), None);
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_a, 1);
    let assign_a = assign_a.unwrap();
    assert_eq!(assign_a.len(), 1);
    let topic_uuid = assign_a[0].0;
    assert_eq!(assign_a[0].1, vec![0, 1, 2, 3]);

    // 2. Member A confirms ownership of [0, 1, 2, 3].
    let owned_all = vec![(topic_uuid, vec![0, 1, 2, 3])];
    let (err, _, ep_a2, _) = send_hb(&mut ks, 2, &mid_a, 1, None, Some(&owned_all));
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_a2, 1);

    // 3. Member B joins -> CRITICAL KIP-848 INVARIANT: A still owns [0,1,2,3],
    //    so B MUST receive 0 partitions (no split-brain double consumption!).
    let (err, mid_b, _ep_b, assign_b1) = send_hb(&mut ks, 3, "", 0, Some(&["kip848-inc"]), None);
    assert_eq!(err, ERR_NONE);
    assert!(
        assign_b1.as_ref().unwrap().is_empty(),
        "Member B must not receive partitions while Member A still owns them: {:?}",
        assign_b1
    );

    // 4. Member A heartbeats (still owning [0,1,2,3]) -> Sticky assignor keeps [0,1]
    //    uninterrupted on A and revokes ONLY [2,3]; epoch holds at 1 until revoked.
    let (err, _, ep_a3, assign_a3) = send_hb(&mut ks, 4, &mid_a, 1, None, Some(&owned_all));
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_a3, 1, "epoch must hold until A drops revoked partitions");
    let a_kept = &assign_a3.unwrap()[0].1;
    assert_eq!(a_kept, &vec![0, 1], "sticky assignor must keep [0, 1] on A");

    // 5. Member A finishes revoking [2,3] and heartbeats with owned=[0,1] -> advances to epoch 2!
    let owned_a_kept = vec![(topic_uuid, vec![0, 1])];
    let (err, _, ep_a4, assign_a4) = send_hb(&mut ks, 5, &mid_a, 1, None, Some(&owned_a_kept));
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_a4, 2);
    assert_eq!(assign_a4.unwrap()[0].1, vec![0, 1]);

    // 6. Member B heartbeats now that [2,3] are free -> immediately receives [2,3] at epoch 2!
    let (err, _, ep_b2, assign_b2) = send_hb(&mut ks, 6, &mid_b, 1, None, None);
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_b2, 2);
    assert_eq!(assign_b2.unwrap()[0].1, vec![2, 3]);

    // 7. Member B leaves cleanly (epoch = -1) -> Member A reclaims [0,1,2,3] at epoch 3!
    let (err, _, ep_b_leave, assign_b_leave) = send_hb(&mut ks, 7, &mid_b, -1, None, None);
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_b_leave, -1);
    assert!(assign_b_leave.is_none());

    let (err, _, ep_a5, assign_a5) = send_hb(&mut ks, 8, &mid_a, 2, None, Some(&owned_a_kept));
    assert_eq!(err, ERR_NONE);
    assert_eq!(ep_a5, 3);
    assert_eq!(assign_a5.unwrap()[0].1, vec![0, 1, 2, 3]);

    // 8. Fenced member epoch (> group_epoch) returns ERR_FENCED_MEMBER_EPOCH (110).
    let (err, _, _, _) = send_hb(&mut ks, 9, &mid_a, 999, None, None);
    assert_eq!(err, rudis::kafka::protocol::ERR_FENCED_MEMBER_EPOCH);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_kafka_eos_transactions_commit_abort_and_read_committed() {
    use rudis::kafka::protocol::{
        API_ADD_OFFSETS_TO_TXN, API_ADD_PARTITIONS_TO_TXN, API_END_TXN, API_INIT_PRODUCER_ID,
        API_TXN_OFFSET_COMMIT, ERR_INVALID_PRODUCER_EPOCH, encode_record_batch_with_options,
    };

    let redis_port = 16934;
    let kafka_port = 19934;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_eos_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::create_topic(redis_port, "eos-orders", 2).unwrap();
    start_test_server(redis_port, 2);

    let mut ks = loop {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            break s;
        }
        thread::sleep(Duration::from_millis(20));
    };

    // Helper: InitProducerId v4 (flexible)
    let send_init_producer_id = |s: &mut TcpStream, corr: i32, tid: &str| -> (i16, i64, i16) {
        let mut w = KafkaWriter::new_framed(64);
        write_req_header(&mut w, API_INIT_PRODUCER_ID, 4, corr, true);
        w.write_nullable_string(Some(tid), true);
        w.write_i32(60_000); // transaction_timeout_ms
        w.write_i64(-1); // producer_id
        w.write_i16(-1); // producer_epoch
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.finish_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        let err = r.read_i16().unwrap();
        let pid = r.read_i64().unwrap();
        let epoch = r.read_i16().unwrap();
        (err, pid, epoch)
    };

    // Helper: AddPartitionsToTxn v3 (flexible)
    let send_add_partitions = |s: &mut TcpStream,
                               corr: i32,
                               tid: &str,
                               pid: i64,
                               epoch: i16,
                               topic: &str,
                               partition: i32|
     -> i16 {
        let mut w = KafkaWriter::new_framed(128);
        write_req_header(&mut w, API_ADD_PARTITIONS_TO_TXN, 3, corr, true);
        w.write_string(tid, true);
        w.write_i64(pid);
        w.write_i16(epoch);
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.finish_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), topic);
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), partition);
        r.read_i16().unwrap()
    };

    // Helper: AddOffsetsToTxn v3 (flexible)
    let send_add_offsets =
        |s: &mut TcpStream, corr: i32, tid: &str, pid: i64, epoch: i16, group_id: &str| -> i16 {
            let mut w = KafkaWriter::new_framed(128);
            write_req_header(&mut w, API_ADD_OFFSETS_TO_TXN, 3, corr, true);
            w.write_string(tid, true);
            w.write_i64(pid);
            w.write_i16(epoch);
            w.write_string(group_id, true);
            w.write_empty_tagged_fields(true);
            let resp = kafka_roundtrip(s, w.finish_framed());
            let mut r = KafkaReader::new(&resp);
            assert_eq!(r.read_i32().unwrap(), corr);
            r.skip_tagged_fields().unwrap();
            let _throttle = r.read_i32().unwrap();
            r.read_i16().unwrap()
        };

    // Helper: TxnOffsetCommit v3 (flexible)
    let send_txn_offset_commit = |s: &mut TcpStream,
                                  corr: i32,
                                  tid: &str,
                                  group_id: &str,
                                  pid: i64,
                                  epoch: i16,
                                  topic: &str,
                                  partition: i32,
                                  offset: i64|
     -> i16 {
        let mut w = KafkaWriter::new_framed(128);
        write_req_header(&mut w, API_TXN_OFFSET_COMMIT, 3, corr, true);
        w.write_string(tid, true);
        w.write_string(group_id, true);
        w.write_i64(pid);
        w.write_i16(epoch);
        w.write_i32(-1); // generation_id
        w.write_string("", true); // member_id
        w.write_nullable_string(None, true); // group_instance_id
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_i64(offset);
        w.write_i32(-1); // committed_leader_epoch
        w.write_nullable_string(None, true); // committed_metadata
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.finish_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), topic);
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), partition);
        r.read_i16().unwrap()
    };

    // Helper: EndTxn v3 (flexible)
    let send_end_txn =
        |s: &mut TcpStream, corr: i32, tid: &str, pid: i64, epoch: i16, committed: bool| -> i16 {
            let mut w = KafkaWriter::new_framed(64);
            write_req_header(&mut w, API_END_TXN, 3, corr, true);
            w.write_string(tid, true);
            w.write_i64(pid);
            w.write_i16(epoch);
            w.write_bool(committed);
            w.write_empty_tagged_fields(true);
            let resp = kafka_roundtrip(s, w.finish_framed());
            let mut r = KafkaReader::new(&resp);
            assert_eq!(r.read_i32().unwrap(), corr);
            r.skip_tagged_fields().unwrap();
            let _throttle = r.read_i32().unwrap();
            r.read_i16().unwrap()
        };

    // Helper: Produce v9 with transactional RecordBatch v2 (attributes |= 0x0010)
    let produce_txn_record = |s: &mut TcpStream,
                              corr: i32,
                              tid: &str,
                              pid: i64,
                              epoch: i16,
                              seq: i32,
                              topic: &str,
                              partition: i32,
                              val: &'static [u8]| {
        let recs = vec![KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_000,
            key: None,
            value: Some(Bytes::from_static(val)),
        }];
        let batch = encode_record_batch_with_options(&recs, 0x0010, pid, epoch, seq);
        let mut w = KafkaWriter::with_capacity(256);
        write_req_header(&mut w, API_PRODUCE, 9, corr, true);
        w.write_nullable_string(Some(tid), true);
        w.write_i16(1); // acks
        w.write_i32(5000); // timeout_ms
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_nullable_bytes(Some(&batch), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), topic);
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), partition);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    };

    // Helper: Fetch v12 with explicit isolation_level (0 = READ_UNCOMMITTED, 1 = READ_COMMITTED)
    let fetch_with_isolation = |s: &mut TcpStream,
                                corr: i32,
                                topic: &str,
                                partition: i32,
                                offset: i64,
                                isolation_level: i8|
     -> Vec<KafkaRecord> {
        let mut w = KafkaWriter::with_capacity(256);
        write_req_header(&mut w, API_FETCH, 12, corr, true);
        w.write_i32(-1); // replica_id
        w.write_i32(0); // max_wait_ms
        w.write_i32(1); // min_bytes
        w.write_i32(1024 * 1024); // max_bytes
        w.write_i8(isolation_level);
        w.write_i32(0); // session_id
        w.write_i32(-1); // session_epoch
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_i32(-1);
        w.write_i64(offset);
        w.write_i32(-1);
        w.write_i64(-1);
        w.write_i32(1024 * 1024);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_array_len(0, true);
        w.write_string("", true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _session_id = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), topic);
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_i32().unwrap(), partition);
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _hwm = r.read_i64().unwrap();
        let _lso = r.read_i64().unwrap();
        let _log_start = r.read_i64().unwrap();
        let aborted_n = r.read_array_len(true).unwrap().unwrap();
        for _ in 0..aborted_n {
            let _aborted_pid = r.read_i64().unwrap();
            let _aborted_first_off = r.read_i64().unwrap();
            r.skip_tagged_fields().unwrap();
        }
        let _pref_replica = r.read_i32().unwrap();
        let raw_batch = r.read_nullable_bytes(true).unwrap().unwrap_or(&[]);
        if raw_batch.is_empty() {
            Vec::new()
        } else {
            decode_record_batches(raw_batch).unwrap()
        }
    };

    // Helper: OffsetFetch v7 (flexible)
    let fetch_committed_offset =
        |s: &mut TcpStream, corr: i32, group_id: &str, topic: &str, partition: i32| -> i64 {
            let mut w = KafkaWriter::new_framed(128);
            write_req_header(&mut w, API_OFFSET_FETCH, 7, corr, true);
            w.write_string(group_id, true);
            w.write_array_len(1, true);
            w.write_string(topic, true);
            w.write_array_len(1, true);
            w.write_i32(partition);
            w.write_empty_tagged_fields(true);
            w.write_bool(false); // require_stable
            w.write_empty_tagged_fields(true);
            let resp = kafka_roundtrip(s, w.finish_framed());
            let mut r = KafkaReader::new(&resp);
            assert_eq!(r.read_i32().unwrap(), corr);
            r.skip_tagged_fields().unwrap();
            let _throttle = r.read_i32().unwrap();
            assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
            assert_eq!(r.read_string(true).unwrap(), topic);
            assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
            assert_eq!(r.read_i32().unwrap(), partition);
            r.read_i64().unwrap()
        };

    // 0. InitProducerId("tx-orders-1") -> gets (pid, epoch = 0)
    let (err, pid, epoch0) = send_init_producer_id(&mut ks, 1, "tx-orders-1");
    assert_eq!(err, ERR_NONE);
    assert!(pid > 0);
    assert_eq!(epoch0, 0);

    // 1. Transaction 1 (COMMIT):
    assert_eq!(
        send_add_partitions(&mut ks, 2, "tx-orders-1", pid, epoch0, "eos-orders", 0),
        ERR_NONE
    );
    produce_txn_record(
        &mut ks,
        3,
        "tx-orders-1",
        pid,
        epoch0,
        0,
        "eos-orders",
        0,
        b"order-committed",
    );
    assert_eq!(
        send_add_offsets(&mut ks, 4, "tx-orders-1", pid, epoch0, "cg-eos"),
        ERR_NONE
    );
    assert_eq!(
        send_txn_offset_commit(
            &mut ks,
            5,
            "tx-orders-1",
            "cg-eos",
            pid,
            epoch0,
            "eos-orders",
            0,
            10,
        ),
        ERR_NONE
    );

    // BEFORE EndTxn: READ_COMMITTED returns 0 records, and OffsetFetch does NOT show 10 yet!
    let pre_commit_recs = fetch_with_isolation(&mut ks, 6, "eos-orders", 0, 0, 1);
    assert!(
        pre_commit_recs.is_empty(),
        "READ_COMMITTED must hide uncommitted transactional batch, got {:?}",
        pre_commit_recs
    );
    let pre_commit_off = fetch_committed_offset(&mut ks, 7, "cg-eos", "eos-orders", 0);
    assert_eq!(
        pre_commit_off, -1,
        "staged TxnOffsetCommit must not be visible before EndTxn"
    );

    // Commit Transaction 1
    assert_eq!(
        send_end_txn(&mut ks, 8, "tx-orders-1", pid, epoch0, true),
        ERR_NONE
    );

    // AFTER EndTxn(committed=true): READ_COMMITTED returns "order-committed" and OffsetFetch == 10!
    let post_commit_recs = fetch_with_isolation(&mut ks, 9, "eos-orders", 0, 0, 1);
    assert_eq!(post_commit_recs.len(), 1);
    assert_eq!(
        post_commit_recs[0].value.as_deref(),
        Some(b"order-committed".as_slice())
    );
    let post_commit_off = fetch_committed_offset(&mut ks, 10, "cg-eos", "eos-orders", 0);
    assert_eq!(post_commit_off, 10);

    // 2. Transaction 2 (ABORT):
    assert_eq!(
        send_add_partitions(&mut ks, 11, "tx-orders-1", pid, epoch0, "eos-orders", 0),
        ERR_NONE
    );
    produce_txn_record(
        &mut ks,
        12,
        "tx-orders-1",
        pid,
        epoch0,
        1,
        "eos-orders",
        0,
        b"order-aborted",
    );
    assert_eq!(
        send_txn_offset_commit(
            &mut ks,
            13,
            "tx-orders-1",
            "cg-eos",
            pid,
            epoch0,
            "eos-orders",
            0,
            20,
        ),
        ERR_NONE
    );
    assert_eq!(
        send_end_txn(&mut ks, 14, "tx-orders-1", pid, epoch0, false),
        ERR_NONE
    );

    // READ_COMMITTED must NEVER return "order-aborted", and OffsetFetch must stay at 10!
    let after_abort_recs = fetch_with_isolation(&mut ks, 15, "eos-orders", 0, 0, 1);
    assert_eq!(after_abort_recs.len(), 1);
    assert_eq!(
        after_abort_recs[0].value.as_deref(),
        Some(b"order-committed".as_slice())
    );
    let after_abort_off = fetch_committed_offset(&mut ks, 16, "cg-eos", "eos-orders", 0);
    assert_eq!(after_abort_off, 10);

    // 3. Zombie Fencing: second InitProducerId("tx-orders-1") bumps epoch -> 1;
    //    stale EndTxn with epoch = 0 returns ERR_INVALID_PRODUCER_EPOCH (47).
    let (err2, pid2, epoch1) = send_init_producer_id(&mut ks, 17, "tx-orders-1");
    assert_eq!(err2, ERR_NONE);
    assert_eq!(pid2, pid);
    assert_eq!(epoch1, 1);

    let fenced_err = send_end_txn(&mut ks, 18, "tx-orders-1", pid, epoch0, true);
    assert_eq!(fenced_err, ERR_INVALID_PRODUCER_EPOCH);

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_kafka_read_committed_lso_barrier_aborted_txns_and_ktxn_wal_recovery() {
    use rudis::kafka::protocol::{
        API_ADD_PARTITIONS_TO_TXN, API_END_TXN, API_INIT_PRODUCER_ID,
        encode_record_batch_with_options,
    };

    let redis_port = 16936;
    let kafka_port = 19936;
    let tmp_dir = std::env::temp_dir().join(format!("rudis_lso_ktxn_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::log::set_kafka_wal_sync(redis_port, rudis::kafka::log::KafkaWalSync::Fsync);
    rudis::kafka::create_topic(redis_port, "lso-barrier", 1).unwrap();
    start_test_server(redis_port, 2);

    let mut ks = loop {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            break s;
        }
        thread::sleep(Duration::from_millis(20));
    };

    let send_init_producer_id = |s: &mut TcpStream, corr: i32, tid: &str| -> (i16, i64, i16) {
        let mut w = KafkaWriter::new_framed(64);
        write_req_header(&mut w, API_INIT_PRODUCER_ID, 4, corr, true);
        w.write_nullable_string(Some(tid), true);
        w.write_i32(60_000);
        w.write_i64(-1);
        w.write_i16(-1);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.finish_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        let err = r.read_i16().unwrap();
        let pid = r.read_i64().unwrap();
        let epoch = r.read_i16().unwrap();
        (err, pid, epoch)
    };

    let send_add_partitions = |s: &mut TcpStream,
                               corr: i32,
                               tid: &str,
                               pid: i64,
                               epoch: i16,
                               topic: &str,
                               partition: i32|
     -> i16 {
        let mut w = KafkaWriter::new_framed(128);
        write_req_header(&mut w, API_ADD_PARTITIONS_TO_TXN, 3, corr, true);
        w.write_string(tid, true);
        w.write_i64(pid);
        w.write_i16(epoch);
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.finish_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _p = r.read_i32().unwrap();
        r.read_i16().unwrap()
    };

    let send_end_txn =
        |s: &mut TcpStream, corr: i32, tid: &str, pid: i64, epoch: i16, committed: bool| -> i16 {
            let mut w = KafkaWriter::new_framed(64);
            write_req_header(&mut w, API_END_TXN, 3, corr, true);
            w.write_string(tid, true);
            w.write_i64(pid);
            w.write_i16(epoch);
            w.write_bool(committed);
            w.write_empty_tagged_fields(true);
            let resp = kafka_roundtrip(s, w.finish_framed());
            let mut r = KafkaReader::new(&resp);
            assert_eq!(r.read_i32().unwrap(), corr);
            r.skip_tagged_fields().unwrap();
            let _throttle = r.read_i32().unwrap();
            r.read_i16().unwrap()
        };

    let produce_txn_record = |s: &mut TcpStream,
                              corr: i32,
                              tid: &str,
                              pid: i64,
                              epoch: i16,
                              seq: i32,
                              topic: &str,
                              partition: i32,
                              val: &'static [u8]|
     -> i64 {
        let recs = vec![KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_000_000,
            key: None,
            value: Some(Bytes::from_static(val)),
        }];
        let batch = encode_record_batch_with_options(&recs, 0x0010, pid, epoch, seq);
        let mut w = KafkaWriter::with_capacity(256);
        write_req_header(&mut w, API_PRODUCE, 9, corr, true);
        w.write_nullable_string(Some(tid), true);
        w.write_i16(1);
        w.write_i32(5000);
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_nullable_bytes(Some(&batch), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _p = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        r.read_i64().unwrap()
    };

    let fetch_detailed = |s: &mut TcpStream,
                          corr: i32,
                          topic: &str,
                          partition: i32,
                          offset: i64,
                          isolation_level: i8|
     -> (i64, i64, Vec<(i64, i64)>, Vec<KafkaRecord>) {
        let mut w = KafkaWriter::with_capacity(256);
        write_req_header(&mut w, API_FETCH, 12, corr, true);
        w.write_i32(-1);
        w.write_i32(0);
        w.write_i32(1);
        w.write_i32(1024 * 1024);
        w.write_i8(isolation_level);
        w.write_i32(0);
        w.write_i32(-1);
        w.write_array_len(1, true);
        w.write_string(topic, true);
        w.write_array_len(1, true);
        w.write_i32(partition);
        w.write_i32(-1);
        w.write_i64(offset);
        w.write_i32(-1);
        w.write_i64(-1);
        w.write_i32(1024 * 1024);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_array_len(0, true);
        w.write_string("", true);
        w.write_empty_tagged_fields(true);
        let resp = kafka_roundtrip(s, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), corr);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let _sess = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _t = r.read_string(true).unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        let _p = r.read_i32().unwrap();
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
        let hwm = r.read_i64().unwrap();
        let lso = r.read_i64().unwrap();
        let _log_start = r.read_i64().unwrap();
        let aborted_n = r.read_array_len(true).unwrap().unwrap();
        let mut aborted = Vec::with_capacity(aborted_n);
        for _ in 0..aborted_n {
            let apid = r.read_i64().unwrap();
            let aoff = r.read_i64().unwrap();
            r.skip_tagged_fields().unwrap();
            aborted.push((apid, aoff));
        }
        let _pref_replica = r.read_i32().unwrap();
        let raw_batch = r.read_nullable_bytes(true).unwrap().unwrap_or(&[]);
        let recs = if raw_batch.is_empty() {
            Vec::new()
        } else {
            decode_record_batches(raw_batch).unwrap()
        };
        (hwm, lso, aborted, recs)
    };

    // 1. Produce offset 0 as a Pending transactional batch, then offset 1 as a normal batch.
    let (err, pid, epoch) = send_init_producer_id(&mut ks, 1, "tx-lso-1");
    assert_eq!(err, ERR_NONE);
    assert_eq!(
        send_add_partitions(&mut ks, 2, "tx-lso-1", pid, epoch, "lso-barrier", 0),
        ERR_NONE
    );
    let off0 = produce_txn_record(
        &mut ks,
        3,
        "tx-lso-1",
        pid,
        epoch,
        0,
        "lso-barrier",
        0,
        b"txn-off-0",
    );
    assert_eq!(off0, 0);

    let normal_rec = [KafkaRecord {
        offset: 0,
        timestamp_ms: 1_700_000_000_001,
        key: None,
        value: Some(Bytes::from_static(b"normal-off-1")),
    }];
    let _ = kafka_roundtrip(
        &mut ks,
        build_produce_v9(4, 1, "lso-barrier", 0, &normal_rec),
    );

    // 2. While offset 0 is Pending: READ_COMMITTED MUST block reading offset 1 too (LSO == 0)!
    let (hwm, lso, aborted, recs) = fetch_detailed(&mut ks, 5, "lso-barrier", 0, 0, 1);
    assert_eq!(hwm, 2);
    assert_eq!(lso, 0, "LSO must equal minimum pending offset (0)");
    assert!(aborted.is_empty());
    assert!(
        recs.is_empty(),
        "READ_COMMITTED LSO barrier must block offset 1 while offset 0 is Pending, got {:?}",
        recs
    );

    // 3. Commit offset 0 -> LSO advances to 2 and BOTH offset 0 and offset 1 are immediately delivered!
    assert_eq!(
        send_end_txn(&mut ks, 6, "tx-lso-1", pid, epoch, true),
        ERR_NONE
    );
    let (hwm, lso, aborted, recs) = fetch_detailed(&mut ks, 7, "lso-barrier", 0, 0, 1);
    assert_eq!(hwm, 2);
    assert_eq!(lso, 2);
    assert!(aborted.is_empty());
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].offset, 0);
    assert_eq!(recs[0].value.as_deref(), Some(b"txn-off-0".as_slice()));
    assert_eq!(recs[1].offset, 1);
    assert_eq!(recs[1].value.as_deref(), Some(b"normal-off-1".as_slice()));

    // 4. Produce offset 2 in a second transaction and ABORT it -> verify `aborted_transactions` + `KTXN` WAL!
    assert_eq!(
        send_add_partitions(&mut ks, 8, "tx-lso-1", pid, epoch, "lso-barrier", 0),
        ERR_NONE
    );
    let off2 = produce_txn_record(
        &mut ks,
        9,
        "tx-lso-1",
        pid,
        epoch,
        1,
        "lso-barrier",
        0,
        b"aborted-off-2",
    );
    assert_eq!(off2, 2);
    assert_eq!(
        send_end_txn(&mut ks, 10, "tx-lso-1", pid, epoch, false),
        ERR_NONE
    );

    let (hwm, lso, aborted, recs) = fetch_detailed(&mut ks, 11, "lso-barrier", 0, 0, 1);
    assert_eq!(hwm, 3);
    assert_eq!(lso, 3);
    assert_eq!(aborted, vec![(pid, 2)]);
    assert_eq!(recs.len(), 2);

    // 5. Crash-recovery verification: copy WAL segments to a fresh port and verify `KTXN`
    //    preserves committed vs aborted transactional visibility across restart!
    let recover_redis_port = 16937;
    let recover_kafka_port = 19937;
    let recover_dir =
        std::env::temp_dir().join(format!("rudis_lso_ktxn_recover_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&recover_dir);
    std::fs::create_dir_all(&recover_dir).unwrap();

    let mut copied_any = false;
    for entry in std::fs::read_dir(&tmp_dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(suffix) = name.strip_prefix(&format!("rudis_kafka_wal_{}_", redis_port)) {
            let dst =
                recover_dir.join(format!("rudis_kafka_wal_{}_{}", recover_redis_port, suffix));
            std::fs::copy(entry.path(), &dst).unwrap();
            copied_any = true;
        }
    }
    assert!(copied_any, "expected WAL segment files to copy");

    rudis::config::set_data_dir(recover_redis_port, recover_dir.clone());
    rudis::kafka::set_kafka_port(recover_redis_port, Some(recover_kafka_port));
    rudis::kafka::log::set_kafka_wal_sync(
        recover_redis_port,
        rudis::kafka::log::KafkaWalSync::Fsync,
    );
    start_test_server(recover_redis_port, 2);

    let mut rks = loop {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", recover_kafka_port)) {
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            break s;
        }
        thread::sleep(Duration::from_millis(20));
    };

    let (rhwm, rlso, raborted, rrecs) = fetch_detailed(&mut rks, 20, "lso-barrier", 0, 0, 1);
    assert_eq!(rhwm, 3);
    assert_eq!(rlso, 3);
    assert_eq!(
        raborted,
        vec![(pid, 2)],
        "aborted transaction must survive WAL restart via KTXN marker"
    );
    assert_eq!(rrecs.len(), 2);
    assert_eq!(rrecs[0].value.as_deref(), Some(b"txn-off-0".as_slice()));
    assert_eq!(rrecs[1].value.as_deref(), Some(b"normal-off-1".as_slice()));

    let _ = std::fs::remove_dir_all(&tmp_dir);
    let _ = std::fs::remove_dir_all(&recover_dir);
}

#[test]
fn test_kafka_compaction_kcmp_wal_recovery_preserves_next_offset() {
    let _retention_guard = DeleteRetentionGuard::new(0);
    let orig_port = 16938;
    let recover_port = 16939;
    let orig_dir = std::env::temp_dir().join(format!("rudis_kcmp_orig_{}", std::process::id()));
    let recover_dir =
        std::env::temp_dir().join(format!("rudis_kcmp_recover_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&orig_dir);
    let _ = std::fs::remove_dir_all(&recover_dir);
    std::fs::create_dir_all(&orig_dir).unwrap();
    std::fs::create_dir_all(&recover_dir).unwrap();

    rudis::config::set_data_dir(orig_port, orig_dir.clone());
    rudis::kafka::log::set_kafka_wal_sync(orig_port, rudis::kafka::log::KafkaWalSync::Fsync);
    rudis::kafka::set_topic_compacted(orig_port, "kcmp-topic", true);
    rudis::kafka::log::set_compaction_batch_threshold(orig_port, 0);

    let stream_key = "__kafka:kcmp-topic:0";
    let key_bytes = Bytes::from_static(b"__kafka:kcmp-topic:0");

    // Produce 4 records where tail offsets 2 & 3 are tombstoned (k2=v2 then k2=None).
    // Surviving record is ONLY k1=v1_new at offset 1, while next_offset MUST stay 4!
    let batch = [
        KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_300_001,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(b"v1_old")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: 1_700_000_300_002,
            key: Some(Bytes::from_static(b"k1")),
            value: Some(Bytes::from_static(b"v1_new")),
        },
        KafkaRecord {
            offset: 2,
            timestamp_ms: 1_700_000_300_003,
            key: Some(Bytes::from_static(b"k2")),
            value: Some(Bytes::from_static(b"v2")),
        },
        KafkaRecord {
            offset: 3,
            timestamp_ms: 1_700_000_300_004,
            key: Some(Bytes::from_static(b"k2")),
            value: None, // tail tombstone!
        },
    ];
    let raw = Bytes::from(encode_record_batch(&batch));
    rudis::kafka::log::produce_raw_on_shard(orig_port, 0, &key_bytes, raw, false).unwrap();

    let (before, after) =
        rudis::kafka::log::compact_partition_on_shard(orig_port, 0, stream_key).unwrap();
    assert_eq!(before, 4);
    assert_eq!(after, 1);

    // Verify atomic KCMP magic header is present in the compacted WAL segment!
    let seg1 = orig_dir.join(format!("rudis_kafka_wal_{}_s0_seg00000001.log", orig_port));
    assert!(seg1.exists(), "compacted WAL segment 1 must exist");
    let seg1_bytes = std::fs::read(&seg1).unwrap();
    assert!(
        seg1_bytes.starts_with(b"KCMP"),
        "compacted WAL segment must start with atomic KCMP frame"
    );

    // Copy WAL segment to fresh recovery directory/port and recover!
    let recover_seg1 = recover_dir.join(format!(
        "rudis_kafka_wal_{}_s0_seg00000001.log",
        recover_port
    ));
    std::fs::copy(&seg1, &recover_seg1).unwrap();

    rudis::config::set_data_dir(recover_port, recover_dir.clone());
    rudis::kafka::log::set_kafka_wal_sync(recover_port, rudis::kafka::log::KafkaWalSync::Fsync);
    let recovered = rudis::kafka::log::recover_shard_wal_on_shard(recover_port, 0);
    assert!(recovered >= 1);

    // Verify next_offset (HWM) is STILL 4 (never regressed to 2 despite tail tombstones)!
    let (fetched, hwm, log_start) =
        rudis::kafka::log::fetch_raw_on_shard(recover_port, 0, &key_bytes, 0, 1024 * 1024, None)
            .expect("recovered partition must be fetchable");
    assert_eq!(
        hwm, 4,
        "KCMP WAL recovery must preserve next_offset=4 without regression"
    );
    assert_eq!(log_start, 1);
    let recs = decode_record_batches(&fetched).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].offset, 1);
    assert_eq!(recs[0].key.as_deref(), Some(b"k1".as_slice()));
    assert_eq!(recs[0].value.as_deref(), Some(b"v1_new".as_slice()));

    // Verify next Produce after KCMP recovery continues cleanly at offset 4!
    let next_raw = Bytes::from(encode_record_batch(&[KafkaRecord {
        offset: 0,
        timestamp_ms: 1_700_000_300_005,
        key: Some(Bytes::from_static(b"k3")),
        value: Some(Bytes::from_static(b"v3")),
    }]));
    let (assigned_off, _, _) =
        rudis::kafka::log::produce_raw_on_shard(recover_port, 0, &key_bytes, next_raw, false)
            .unwrap();
    assert_eq!(assigned_off, 4);

    let _ = std::fs::remove_dir_all(&orig_dir);
    let _ = std::fs::remove_dir_all(&recover_dir);
}

#[test]
fn test_kafka_compaction_delete_retention_ms_tombstone_grace_period() {
    let _retention_guard = DeleteRetentionGuard::new(60_000);
    assert_eq!(
        rudis::kafka::log::get_compaction_delete_retention_ms(),
        60_000
    );

    let port = 16940;
    let dir = std::env::temp_dir().join(format!(
        "rudis_kafka_tombstone_grace_{}_{}",
        std::process::id(),
        port
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    rudis::config::set_data_dir(port, dir.clone());
    rudis::kafka::log::set_kafka_wal_sync(port, rudis::kafka::log::KafkaWalSync::Fsync);
    rudis::kafka::set_topic_compacted(port, "tomb-grace", true);
    rudis::kafka::log::set_compaction_batch_threshold(port, 0);

    let stream_key = "__kafka:tomb-grace:0";
    let key_bytes = Bytes::from_static(b"__kafka:tomb-grace:0");

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Produce:
    // - k_fresh: value then FRESH tombstone (age ~0ms < 60_000ms grace -> MUST be retained)
    // - k_old:   value then EXPIRED tombstone (age 120_000ms >= 60_000ms grace -> MUST be purged)
    // - k_live:  live value -> MUST be retained
    let batch = [
        KafkaRecord {
            offset: 0,
            timestamp_ms: now_ms - 1_000,
            key: Some(Bytes::from_static(b"k_fresh")),
            value: Some(Bytes::from_static(b"v_fresh")),
        },
        KafkaRecord {
            offset: 1,
            timestamp_ms: now_ms,
            key: Some(Bytes::from_static(b"k_fresh")),
            value: None, // Fresh tombstone within delete.retention.ms!
        },
        KafkaRecord {
            offset: 2,
            timestamp_ms: now_ms - 200_000,
            key: Some(Bytes::from_static(b"k_old")),
            value: Some(Bytes::from_static(b"v_old")),
        },
        KafkaRecord {
            offset: 3,
            timestamp_ms: now_ms - 120_000,
            key: Some(Bytes::from_static(b"k_old")),
            value: None, // Expired tombstone beyond delete.retention.ms!
        },
        KafkaRecord {
            offset: 4,
            timestamp_ms: now_ms,
            key: Some(Bytes::from_static(b"k_live")),
            value: Some(Bytes::from_static(b"v_live")),
        },
    ];
    let raw = Bytes::from(encode_record_batch(&batch));
    rudis::kafka::log::produce_raw_on_shard(port, 0, &key_bytes, raw, false).unwrap();

    // Pass 1 (delete.retention.ms = 60_000): fresh tombstone retained, expired tombstone purged.
    let (before1, after1) =
        rudis::kafka::log::compact_partition_on_shard(port, 0, stream_key).unwrap();
    assert_eq!(before1, 5);
    assert_eq!(
        after1, 2,
        "fresh tombstone and live key must survive; expired tombstone must be purged"
    );

    let (fetched1, hwm1, _) =
        rudis::kafka::log::fetch_raw_on_shard(port, 0, &key_bytes, 0, 1024 * 1024, None).unwrap();
    assert_eq!(hwm1, 5);
    let recs1 = decode_record_batches(&fetched1).unwrap();
    assert_eq!(recs1.len(), 2);
    assert_eq!(recs1[0].offset, 1);
    assert_eq!(recs1[0].key.as_deref(), Some(b"k_fresh".as_slice()));
    assert_eq!(
        recs1[0].value, None,
        "fresh tombstone must be retained for lagging compacted consumers"
    );
    assert_eq!(recs1[1].offset, 4);
    assert_eq!(recs1[1].key.as_deref(), Some(b"k_live".as_slice()));
    assert_eq!(recs1[1].value.as_deref(), Some(b"v_live".as_slice()));

    // Pass 2 (delete.retention.ms = 0 -> expired immediately): fresh tombstone is now purged.
    rudis::kafka::log::set_compaction_delete_retention_ms(0);
    let (before2, after2) =
        rudis::kafka::log::compact_partition_on_shard(port, 0, stream_key).unwrap();
    assert_eq!(before2, 2);
    assert_eq!(after2, 1, "expired tombstone must be purged on next pass");

    let (fetched2, hwm2, log_start2) =
        rudis::kafka::log::fetch_raw_on_shard(port, 0, &key_bytes, 0, 1024 * 1024, None).unwrap();
    assert_eq!(hwm2, 5);
    assert_eq!(log_start2, 4);
    let recs2 = decode_record_batches(&fetched2).unwrap();
    assert_eq!(recs2.len(), 1);
    assert_eq!(recs2[0].offset, 4);
    assert_eq!(recs2[0].key.as_deref(), Some(b"k_live".as_slice()));
    assert_eq!(recs2[0].value.as_deref(), Some(b"v_live".as_slice()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_kafka_background_async_compaction_preserves_concurrent_tail() {
    let _retention_guard = DeleteRetentionGuard::new(0);
    let redis_port = 16941;
    let kafka_port = 19941;
    let tmp_dir = std::env::temp_dir().join(format!(
        "rudis_kafka_async_compact_tail_{}_{}",
        std::process::id(),
        redis_port
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    rudis::config::set_data_dir(redis_port, tmp_dir.clone());
    rudis::kafka::set_kafka_port(redis_port, Some(kafka_port));
    rudis::kafka::log::set_kafka_wal_sync(redis_port, rudis::kafka::log::KafkaWalSync::Fsync);
    // Trigger background async compaction after 4 batches.
    rudis::kafka::log::set_compaction_batch_threshold(redis_port, 4);
    start_test_server(redis_port, 2);

    let mut ks = None;
    for _ in 0..40 {
        if let Ok(s) = TcpStream::connect(format!("127.0.0.1:{}", kafka_port)) {
            ks = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let mut ks = ks.expect("failed to connect to Kafka port");
    ks.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    // 1. CreateTopics v5 with `cleanup.policy=compact`.
    {
        let mut w = KafkaWriter::default();
        write_req_header(&mut w, API_CREATE_TOPICS, 5, 1, true);
        w.write_array_len(1, true);
        w.write_string("async-compact-tail", true);
        w.write_i32(1);
        w.write_i16(1);
        w.write_array_len(0, true);
        w.write_array_len(1, true);
        w.write_string("cleanup.policy", true);
        w.write_nullable_string(Some("compact"), true);
        w.write_empty_tagged_fields(true);
        w.write_empty_tagged_fields(true);
        w.write_i32(5000);
        w.write_bool(false);
        w.write_empty_tagged_fields(true);

        let resp = kafka_roundtrip(&mut ks, w.into_framed());
        let mut r = KafkaReader::new(&resp);
        assert_eq!(r.read_i32().unwrap(), 1);
        r.skip_tagged_fields().unwrap();
        let _throttle = r.read_i32().unwrap();
        assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
        assert_eq!(r.read_string(true).unwrap(), "async-compact-tail");
        assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    }

    // 2. Produce 4 batches (200 records total, 10 unique keys repeated + k9 tombstoned)
    //    so batch #4 triggers background async compaction on `rudis-kafka-compact`.
    let mut corr_id = 10;
    for batch_idx in 0..4 {
        let mut recs = Vec::with_capacity(50);
        for i in 0..50 {
            let k_idx = i % 10;
            let key = format!("k{}", k_idx);
            let value = if batch_idx == 3 && k_idx == 9 {
                None // Tombstone k9 in final prefix batch
            } else {
                Some(Bytes::from(format!("v_b{}_i{}", batch_idx, i)))
            };
            recs.push(KafkaRecord {
                offset: i as i64,
                timestamp_ms: 1_700_000_400_000 + (batch_idx * 100 + i) as i64,
                key: Some(Bytes::from(key)),
                value,
            });
        }
        let _ = kafka_roundtrip(
            &mut ks,
            build_produce_v9(corr_id, 1, "async-compact-tail", 0, &recs),
        );
        corr_id += 1;
    }

    // Raise threshold before sending the 10 concurrent tail batches so only the
    // prefix compaction pass runs and its stats remain observable as (200, 9).
    rudis::kafka::log::set_compaction_batch_threshold(redis_port, 100);

    // 3. Immediately produce 10 concurrent tail batches while background compaction runs!
    for tail_idx in 0..10 {
        let recs = [KafkaRecord {
            offset: 0,
            timestamp_ms: 1_700_000_500_000 + tail_idx as i64,
            key: Some(Bytes::from(format!("tail-{}", tail_idx))),
            value: Some(Bytes::from(format!("tail-val-{}", tail_idx))),
        }];
        let _ = kafka_roundtrip(
            &mut ks,
            build_produce_v9(corr_id, 1, "async-compact-tail", 0, &recs),
        );
        corr_id += 1;
    }

    // 4. Wait for background async compaction to complete and be applied via Phase 3.
    let mut stats = None;
    for _ in 0..80 {
        let _ = kafka_roundtrip(
            &mut ks,
            build_fetch_v12(corr_id, 0, "async-compact-tail", 0, 0),
        );
        corr_id += 1;
        if let Some(s) =
            rudis::kafka::log::last_compaction_stats(redis_port, "__kafka:async-compact-tail:0")
        {
            stats = Some(s);
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    let (before, after) =
        stats.expect("background async compaction must complete and record stats");
    assert_eq!(before, 200, "compacted prefix had 200 records");
    assert_eq!(after, 9, "9 keys (k0..k8) survive; k9 tombstoned");

    // 5. Fetch all records from offset 0 and verify deduplicated prefix + ALL 10 concurrent tail records!
    let fresp = kafka_roundtrip(
        &mut ks,
        build_fetch_v12(corr_id, 0, "async-compact-tail", 0, 0),
    );
    let mut r = KafkaReader::new(&fresp);
    assert_eq!(r.read_i32().unwrap(), corr_id);
    r.skip_tagged_fields().unwrap();
    let _throttle = r.read_i32().unwrap();
    assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    let _sess = r.read_i32().unwrap();
    assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r.read_string(true).unwrap(), "async-compact-tail");
    assert_eq!(r.read_array_len(true).unwrap().unwrap(), 1);
    assert_eq!(r.read_i32().unwrap(), 0);
    assert_eq!(r.read_i16().unwrap(), ERR_NONE);
    let hwm = r.read_i64().unwrap();
    assert_eq!(
        hwm, 210,
        "HWM must preserve all 200 prefix + 10 tail offsets"
    );
    let _lso = r.read_i64().unwrap();
    let _log_start = r.read_i64().unwrap();
    let _aborted = r.read_array_len(true).unwrap().unwrap();
    let _pref_rep = r.read_i32().unwrap();
    let raw_bytes = r.read_nullable_bytes(true).unwrap().unwrap();
    let decoded = decode_record_batches(raw_bytes).unwrap();

    // 9 deduplicated prefix records (k0..k8) + 10 concurrent tail records (tail-0..tail-9) = 19 total
    assert_eq!(
        decoded.len(),
        19,
        "must have 9 compacted prefix records + 10 concurrently produced tail records"
    );
    assert!(
        !decoded
            .iter()
            .any(|rec| rec.key.as_deref() == Some(b"k9".as_slice())),
        "tombstoned prefix key k9 must be purged"
    );
    for k_idx in 0..9 {
        let expected_key = format!("k{}", k_idx);
        let expected_val = format!("v_b3_i{}", 40 + k_idx);
        let rec = decoded
            .iter()
            .find(|r| r.key.as_deref() == Some(expected_key.as_bytes()))
            .expect("prefix key must survive compaction");
        assert_eq!(rec.value.as_deref(), Some(expected_val.as_bytes()));
    }
    for tail_idx in 0..10 {
        let expected_key = format!("tail-{}", tail_idx);
        let expected_val = format!("tail-val-{}", tail_idx);
        let rec = decoded
            .iter()
            .find(|r| r.key.as_deref() == Some(expected_key.as_bytes()))
            .expect("concurrent tail record must be preserved");
        assert_eq!(rec.offset, 200 + tail_idx as i64);
        assert_eq!(rec.value.as_deref(), Some(expected_val.as_bytes()));
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}
