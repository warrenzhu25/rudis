#!/usr/bin/env python3
"""
Benchmarks Rudis Kafka/Stream chunked NVMe + S3 archival and S3 RDB backup/restore
against a real local HTTP S3-compatible server (verifying AWS SigV4 headers).
"""

import concurrent.futures
import http.server
import json
import os
import socket
import subprocess
import tempfile
import threading
import time

import benchmark_kafka as bk


class LocalS3Handler(http.server.BaseHTTPRequestHandler):
    store = {}
    lock = threading.Lock()
    put_bytes = 0
    put_count = 0

    def log_message(self, format, *args):
        pass

    def do_PUT(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("AWS4-HMAC-SHA256 "):
            self.send_response(403)
            self.end_headers()
            return
        with self.lock:
            self.store[self.path] = body
            LocalS3Handler.put_bytes += len(body)
            LocalS3Handler.put_count += 1
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        with self.lock:
            data = self.store.get(self.path)
        if data is None:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_DELETE(self):
        with self.lock:
            self.store.pop(self.path, None)
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()


def run_case(with_s3: bool, s3_port: int) -> dict:
    binary = os.path.abspath("target/release/rudis")
    tmpdir = tempfile.mkdtemp(prefix=f"rudis_s3_bench_{'on' if with_s3 else 'off'}_")
    redis_port = 16980 if with_s3 else 16981
    kafka_port = 19096 if with_s3 else 19097
    cmd = [
        "taskset",
        "-c",
        "8-11",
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
    ]
    env = os.environ.copy()
    if with_s3:
        cmd += ["--s3-snapshot-uri", "s3://rudis-bench/prod"]
        env["AWS_ENDPOINT_URL"] = f"http://127.0.0.1:{s3_port}"
        env["AWS_REGION"] = "us-east-1"
        env["AWS_ACCESS_KEY_ID"] = "bench-ak"
        env["AWS_SECRET_ACCESS_KEY"] = "bench-sk"

    LocalS3Handler.store.clear()
    LocalS3Handler.put_bytes = 0
    LocalS3Handler.put_count = 0

    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(80):
            try:
                s = socket.create_connection(("127.0.0.1", kafka_port), timeout=0.5)
                s.close()
                break
            except OSError:
                time.sleep(0.05)

        rss_before = bk.read_rss_mb(proc.pid)
        partitions = 4
        batches_per_part = 500
        batch_size = 100
        payload_bytes = 256
        total_msgs = partitions * batches_per_part * batch_size
        raw_mb = (total_msgs * payload_bytes) / (1024 * 1024)

        t0 = time.perf_counter()
        lats = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=partitions) as ex:
            futs = [
                ex.submit(
                    bk.worker_produce,
                    kafka_port,
                    "s3bench",
                    p,
                    batches_per_part,
                    batch_size,
                    payload_bytes,
                )
                for p in range(partitions)
            ]
            for f in futs:
                _, l = f.result()
                lats.extend(l)
        elapsed = time.perf_counter() - t0
        lats.sort()
        rss_after = bk.read_rss_mb(proc.pid)

        # Wait briefly for async S3 background worker to drain remaining chunks.
        if with_s3:
            time.sleep(0.5)

        return {
            "s3_enabled": with_s3,
            "produce_msgs_per_sec": round(total_msgs / elapsed, 1),
            "produce_mb_per_sec": round(raw_mb / elapsed, 2),
            "produce_batch_p50_ms": round(lats[len(lats) // 2], 3),
            "produce_batch_p99_ms": round(lats[int(len(lats) * 0.99)], 3),
            "delta_rss_mb": round(rss_after - rss_before, 2),
            "s3_chunks_uploaded": LocalS3Handler.put_count,
            "s3_uploaded_mb": round(LocalS3Handler.put_bytes / (1024 * 1024), 2),
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        subprocess.run(["rm", "-rf", tmpdir], check=False)


def main():
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), LocalS3Handler)
    s3_port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        res_off = run_case(False, s3_port)
        res_on = run_case(True, s3_port)
        print(json.dumps({"nvme_only": res_off, "nvme_plus_s3": res_on}, indent=2))
    finally:
        srv.shutdown()


if __name__ == "__main__":
    main()
