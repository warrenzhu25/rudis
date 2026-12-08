#!/usr/bin/env python3
"""
Kafka Wire-Protocol & Chunked NVMe Tiering Benchmark for Rudis.
Zero external dependencies (pure Python stdlib + native RecordBatch v2 + CRC32C).
"""

import concurrent.futures
import json
import os
import socket
import struct
import subprocess
import tempfile
import time


# Castagnoli CRC32C table
def _make_crc32c_table():
    tbl = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = ((c >> 1) ^ 0x82F63B78) if (c & 1) else (c >> 1)
        tbl.append(c)
    return tbl


_CRC32C_TABLE = _make_crc32c_table()


def crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    tbl = _CRC32C_TABLE
    for b in data:
        crc = tbl[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def encode_uvarint(v: int) -> bytes:
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def encode_varint(v: int) -> bytes:
    zz = (v << 1) ^ (v >> 63)
    return encode_uvarint(zz & 0xFFFFFFFFFFFFFFFF)


def encode_record_batch_v2(records: list[tuple[bytes, bytes]]) -> bytes:
    now_ms = int(time.time() * 1000)
    body = bytearray()
    body += struct.pack(
        ">hiqqqhi",
        0,  # attributes
        len(records) - 1,  # last_offset_delta
        now_ms,  # base_timestamp
        now_ms,  # max_timestamp
        -1,  # producer_id
        -1,  # producer_epoch
        -1,  # base_sequence
    )
    body += struct.pack(">i", len(records))
    for i, (k, v) in enumerate(records):
        rec = bytearray()
        rec.append(0)  # attributes
        rec += encode_varint(0)  # ts_delta
        rec += encode_varint(i)  # offset_delta
        rec += encode_varint(len(k)) + k
        rec += encode_varint(len(v)) + v
        rec += encode_varint(0)  # headers
        body += encode_varint(len(rec)) + rec

    crc = crc32c(body)
    batch_len = 9 + len(body)
    header = struct.pack(">qiibI", 0, batch_len, 0, 2, crc)
    return header + bytes(body)


def build_produce_v9(corr_id: int, topic: str, partition: int, batch: bytes) -> bytes:
    w = bytearray()
    # Header v2: api_key=0, api_version=9, corr_id, client_id, tagged_fields=0
    w += struct.pack(">hhih", 0, 9, corr_id, 4) + b"bmk1" + b"\x00"
    w += b"\x00"  # transactional_id = null (compact)
    w += struct.pack(">hi", 1, 5000)  # acks=1, timeout=5000
    w += encode_uvarint(2)  # 1 topic
    tb = topic.encode()
    w += encode_uvarint(len(tb) + 1) + tb
    w += encode_uvarint(2)  # 1 partition
    w += struct.pack(">i", partition)
    w += encode_uvarint(len(batch) + 1) + batch
    w += b"\x00\x00\x00"  # partition, topic, req tags
    return struct.pack(">i", len(w)) + bytes(w)


def build_fetch_v12(corr_id: int, topic: str, partition: int, offset: int, max_bytes: int = 1024 * 1024) -> bytes:
    w = bytearray()
    w += struct.pack(">hhih", 1, 12, corr_id, 4) + b"bmk1" + b"\x00"
    w += struct.pack(">iiiibii", -1, 0, 1, max_bytes, 0, 0, -1)
    w += encode_uvarint(2)  # 1 topic
    tb = topic.encode()
    w += encode_uvarint(len(tb) + 1) + tb
    w += encode_uvarint(2)  # 1 partition
    w += struct.pack(">iiqiqi", partition, -1, offset, -1, -1, max_bytes)
    w += b"\x00\x00"  # part, topic tags
    w += encode_uvarint(1)  # 0 forgotten topics
    w += encode_uvarint(1)  # empty rack_id
    w += b"\x00"  # req tags
    return struct.pack(">i", len(w)) + bytes(w)


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("socket closed")
        buf += chunk
    return bytes(buf)


def roundtrip(sock: socket.socket, req: bytes) -> bytes:
    sock.sendall(req)
    ln = struct.unpack(">i", recv_exact(sock, 4))[0]
    return recv_exact(sock, ln)


def read_rss_mb(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


def worker_produce(port: int, topic: str, partition: int, batches: int, batch_size: int, payload_bytes: int):
    sock = socket.create_connection(("127.0.0.1", port))
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    val = b"A" * payload_bytes
    recs = [(f"k{i:04d}".encode(), val) for i in range(batch_size)]
    batch = encode_record_batch_v2(recs)
    req = build_produce_v9(1, topic, partition, batch)
    lats = []
    t0 = time.perf_counter()
    for _ in range(batches):
        s = time.perf_counter()
        roundtrip(sock, req)
        lats.append((time.perf_counter() - s) * 1000.0)
    elapsed = time.perf_counter() - t0
    sock.close()
    return elapsed, lats


def worker_fetch(port: int, topic: str, partition: int, total_msgs: int, step: int):
    sock = socket.create_connection(("127.0.0.1", port))
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    lats = []
    t0 = time.perf_counter()
    offset = 0
    while offset < total_msgs:
        req = build_fetch_v12(2, topic, partition, offset, 512 * 1024)
        s = time.perf_counter()
        roundtrip(sock, req)
        lats.append((time.perf_counter() - s) * 1000.0)
        offset += step
    elapsed = time.perf_counter() - t0
    sock.close()
    return elapsed, lats


def main():
    binary = os.path.abspath("target/release/rudis")
    tmpdir = tempfile.mkdtemp(prefix="rudis_kafka_bench_")
    redis_port = 16990
    kafka_port = 19099
    proc = subprocess.Popen(
        [
            binary,
            "--port",
            str(redis_port),
            "--kafka-port",
            str(kafka_port),
            "--threads",
            "4",
            "--aof",
            "false",
            "--dir",
            tmpdir,
            "--protected-mode",
            "no",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        # Wait for Kafka port
        for _ in range(80):
            try:
                s = socket.create_connection(("127.0.0.1", kafka_port), timeout=0.5)
                s.close()
                break
            except OSError:
                time.sleep(0.05)

        rss_before = read_rss_mb(proc.pid)
        partitions = 4
        batches_per_part = 500
        batch_size = 100
        payload_bytes = 256
        total_msgs = partitions * batches_per_part * batch_size  # 200,000 msgs (~51.2 MB raw)

        # Parallel Produce across 4 partitions (pinned across 4 Rudis shards!)
        t0 = time.perf_counter()
        all_p_lats = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=partitions) as ex:
            futs = [
                ex.submit(
                    worker_produce,
                    kafka_port,
                    "bench",
                    p,
                    batches_per_part,
                    batch_size,
                    payload_bytes,
                )
                for p in range(partitions)
            ]
            for f in futs:
                _, lats = f.result()
                all_p_lats.extend(lats)
        p_elapsed = time.perf_counter() - t0
        all_p_lats.sort()
        rss_after = read_rss_mb(proc.pid)

        # Parallel Fetch (spanning cold NVMe sealed chunks + hot RAM tail!)
        t1 = time.perf_counter()
        all_f_lats = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=partitions) as ex:
            futs = [
                ex.submit(
                    worker_fetch,
                    kafka_port,
                    "bench",
                    p,
                    batches_per_part * batch_size,
                    1000,
                )
                for p in range(partitions)
            ]
            for f in futs:
                _, lats = f.result()
                all_f_lats.extend(lats)
        f_elapsed = time.perf_counter() - t1
        all_f_lats.sort()

        raw_mb = (total_msgs * payload_bytes) / (1024 * 1024)
        res = {
            "shards": 4,
            "partitions": partitions,
            "total_messages": total_msgs,
            "payload_bytes": payload_bytes,
            "raw_payload_mb": round(raw_mb, 2),
            "produce_msgs_per_sec": round(total_msgs / p_elapsed, 1),
            "produce_mb_per_sec": round(raw_mb / p_elapsed, 2),
            "produce_batch_p50_ms": round(all_p_lats[len(all_p_lats) // 2], 3),
            "produce_batch_p99_ms": round(all_p_lats[int(len(all_p_lats) * 0.99)], 3),
            "fetch_msgs_per_sec": round(total_msgs / f_elapsed, 1),
            "fetch_mb_per_sec": round(raw_mb / f_elapsed, 2),
            "fetch_batch_p50_ms": round(all_f_lats[len(all_f_lats) // 2], 3),
            "fetch_batch_p99_ms": round(all_f_lats[int(len(all_f_lats) * 0.99)], 3),
            "rss_before_mb": round(rss_before, 2),
            "rss_after_mb": round(rss_after, 2),
            "delta_rss_mb": round(rss_after - rss_before, 2),
        }
        print(json.dumps(res, indent=2))
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    main()
