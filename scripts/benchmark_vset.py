#!/usr/bin/env python3
"""
Redis 8 Vector Set (VADD / VSIM) Benchmark for Rudis 0.1.0.

Evaluates all three Redis 8 quantization modes (NOQUANT / Q8 / BIN) plus
attribute-filtered VSIM on 10,000 x 128D clustered FLOAT32 embeddings (single
vector-set key) and 8-key sharded VSIM scaling (8 physical cores).
"""

import concurrent.futures
import json
import math
import os
import random
import shutil
import signal
import socket
import struct
import subprocess
import time

RUDIS_BIN = os.environ.get(
    "RUDIS_BIN", "/usr/local/google/home/warrenzhu/github/rudis/target/release/rudis"
)
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_JSON = os.path.join(REPO_ROOT, "docs/benchmarks/results/benchmark_vset_results.json")
WORK_ROOT = f"/var/tmp/rudis_vset_bench_{os.getpid()}"
PORT = 6411
DIM = 128
N_SINGLE = 10000
N_QUERIES_RECALL = 100
QUERY_SECS = 6.0


def enc(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, (bytes, bytearray)) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode())
        parts.append(b)
        parts.append(b"\r\n")
    return b"".join(parts)


def read_resp(f):
    line = f.readline()
    if not line:
        raise EOFError("connection closed")
    p = line[:1]
    body = line[1:-2]
    if p == b"+":
        return body.decode(errors="replace")
    if p == b"-":
        raise RuntimeError(body.decode(errors="replace"))
    if p == b":":
        return int(body)
    if p == b"$":
        n = int(body)
        if n < 0:
            return None
        data = f.read(n)
        f.read(2)
        return data.decode(errors="replace")
    if p == b"*":
        n = int(body)
        if n < 0:
            return None
        return [read_resp(f) for _ in range(n)]
    raise RuntimeError(f"unexpected RESP prefix: {line!r}")


def get_pss_mb(pid):
    try:
        with open(f"/proc/{pid}/smaps_rollup", "r") as fh:
            for line in fh:
                if line.startswith("Pss:"):
                    return int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return 0.0


def gen_dataset(n, dim=DIM, clusters=50, seed=42):
    rng = random.Random(seed)
    centers = [[rng.gauss(0, 1) for _ in range(dim)] for _ in range(clusters)]
    vecs = []
    blobs = []
    for i in range(n):
        c = centers[i % clusters]
        v = [x + rng.gauss(0, 0.15) for x in c]
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        uv = [x / norm for x in v]
        vecs.append(uv)
        blobs.append(struct.pack(f"<{dim}f", *uv))
    q_vecs = []
    q_blobs = []
    for i in range(N_QUERIES_RECALL):
        c = centers[i % clusters]
        v = [x + rng.gauss(0, 0.15) for x in c]
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        uv = [x / norm for x in v]
        q_vecs.append(uv)
        q_blobs.append(struct.pack(f"<{dim}f", *uv))
    # Exact brute-force top-10 by cosine similarity (dot product of unit vectors)
    truth = []
    for q in q_vecs:
        scored = []
        for idx, v in enumerate(vecs):
            dot = sum(a * b for a, b in zip(q, v))
            scored.append((dot, f"el:{idx}"))
        scored.sort(reverse=True)
        truth.append({el for _, el in scored[:10]})
    return blobs, q_blobs, truth


def start_rudis(threads=8):
    d = os.path.join(WORK_ROOT, f"rudis_{time.time_ns()}")
    os.makedirs(d, exist_ok=True)
    proc = subprocess.Popen(
        [
            "taskset", "-c", "8-15", RUDIS_BIN,
            "--threads", str(threads),
            "--port", str(PORT),
            "--dir", d,
            "--no-pin",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            s = socket.create_connection(("127.0.0.1", PORT), timeout=0.5)
            s.close()
            return proc
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("Rudis failed to start")


def stop_proc(proc):
    if proc and proc.poll() is None:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def bench_mode(mode_name, quant_flag, blobs, q_blobs, truth):
    proc = start_rudis(threads=8)
    try:
        base_pss = get_pss_mb(proc.pid)
        s = socket.create_connection(("127.0.0.1", PORT))
        f = s.makefile("rb")

        # 1. Ingestion (pipelined VADD on single vector-set key)
        t0 = time.perf_counter()
        buf = bytearray()
        pending = 0
        for i, blob in enumerate(blobs):
            attr = f'{{"cat":"cat_{i % 10}","score":{i % 100}}}'
            buf.extend(
                enc(
                    "VADD", "vs:bench", "FP32", blob, f"el:{i}",
                    quant_flag, "EF", "64", "M", "16", "SETATTR", attr
                )
            )
            pending += 1
            if pending == 100:
                s.sendall(buf)
                buf.clear()
                for _ in range(pending):
                    read_resp(f)
                pending = 0
        if pending:
            s.sendall(buf)
            for _ in range(pending):
                read_resp(f)
        ingest_s = time.perf_counter() - t0
        ingest_rate = len(blobs) / ingest_s
        pss_mb = get_pss_mb(proc.pid)
        b_per_vec = max(0.0, (pss_mb - base_pss) * 1024 * 1024 / len(blobs))

        # 2. Exact Recall@10 over 100 queries
        hits_total = 0
        for qi, qb in enumerate(q_blobs):
            s.sendall(enc("VSIM", "vs:bench", "FP32", qb, "COUNT", "10", "EF", "64"))
            res = read_resp(f)
            got = set(res[:10]) if isinstance(res, list) else set()
            hits_total += len(got & truth[qi])
        recall10 = 100.0 * hits_total / (len(q_blobs) * 10)
        s.close()

        # 3. Steady-state VSIM QPS (16 concurrent clients on client cores 0-7)
        def run_query_bench(filtered=False):
            stop_at = time.perf_counter() + QUERY_SECS
            def worker(wid):
                ws = socket.create_connection(("127.0.0.1", PORT))
                wf = ws.makefile("rb")
                lats = []
                cnt = 0
                qi = wid
                while time.perf_counter() < stop_at:
                    qb = q_blobs[qi % len(q_blobs)]
                    qi += 1
                    t1 = time.perf_counter()
                    if filtered:
                        ws.sendall(
                            enc(
                                "VSIM", "vs:bench", "FP32", qb,
                                "COUNT", "10", "EF", "64",
                                "FILTER", f'.cat == "cat_{qi % 10}"'
                            )
                        )
                    else:
                        ws.sendall(enc("VSIM", "vs:bench", "FP32", qb, "COUNT", "10", "EF", "64"))
                    read_resp(wf)
                    lats.append((time.perf_counter() - t1) * 1000.0)
                    cnt += 1
                ws.close()
                return cnt, lats

            t_start = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
                res = list(ex.map(worker, range(16)))
            dt = time.perf_counter() - t_start
            total_ops = sum(c for c, _ in res)
            all_lats = sorted(x for _, ls in res for x in ls)
            p50 = all_lats[len(all_lats) // 2] if all_lats else 0.0
            p99 = all_lats[int(len(all_lats) * 0.99)] if all_lats else 0.0
            return {
                "qps": round(total_ops / dt, 1),
                "p50_ms": round(p50, 3),
                "p99_ms": round(p99, 3),
            }

        vsim_unfiltered = run_query_bench(filtered=False)
        vsim_filtered = run_query_bench(filtered=True)
        return {
            "mode": mode_name,
            "ingest_s": round(ingest_s, 3),
            "ingest_docs_s": round(ingest_rate, 1),
            "pss_mb": round(pss_mb, 1),
            "bytes_per_vec": round(b_per_vec, 1),
            "recall_at_10_pct": round(recall10, 2),
            "vsim_knn10": vsim_unfiltered,
            "vsim_filtered_10pct": vsim_filtered,
        }
    finally:
        stop_proc(proc)


def bench_sharded_8keys(blobs, q_blobs):
    """8 separate vector-set keys distributed across 8 shards (parallel ingestion & VSIM)."""
    proc = start_rudis(threads=8)
    try:
        keys = [f"vset:shard:{i}" for i in range(8)]
        def ingest_worker(wid):
            ws = socket.create_connection(("127.0.0.1", PORT))
            wf = ws.makefile("rb")
            k = keys[wid]
            buf = bytearray()
            pending = 0
            for i in range(0, len(blobs), 4):  # 2,500 per key = 20,000 total across 8 keys
                buf.extend(enc("VADD", k, "FP32", blobs[i], f"el:{i}", "Q8", "EF", "64", "M", "16"))
                pending += 1
                if pending == 100:
                    ws.sendall(buf)
                    buf.clear()
                    for _ in range(pending):
                        read_resp(wf)
                    pending = 0
            if pending:
                ws.sendall(buf)
                for _ in range(pending):
                    read_resp(wf)
            ws.close()

        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            list(ex.map(ingest_worker, range(8)))
        ingest_s = time.perf_counter() - t0
        total_vecs = 8 * (len(blobs) // 4)

        stop_at = time.perf_counter() + QUERY_SECS
        def query_worker(wid):
            ws = socket.create_connection(("127.0.0.1", PORT))
            wf = ws.makefile("rb")
            k = keys[wid % 8]
            lats = []
            cnt = 0
            qi = wid
            while time.perf_counter() < stop_at:
                qb = q_blobs[qi % len(q_blobs)]
                qi += 1
                t1 = time.perf_counter()
                ws.sendall(enc("VSIM", k, "FP32", qb, "COUNT", "10", "EF", "64"))
                read_resp(wf)
                lats.append((time.perf_counter() - t1) * 1000.0)
                cnt += 1
            ws.close()
            return cnt, lats

        t1 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
            res = list(ex.map(query_worker, range(32)))
        dt = time.perf_counter() - t1
        total_ops = sum(c for c, _ in res)
        all_lats = sorted(x for _, ls in res for x in ls)
        return {
            "total_vectors": total_vecs,
            "ingest_s": round(ingest_s, 3),
            "ingest_docs_s": round(total_vecs / ingest_s, 1),
            "vsim_qps": round(total_ops / dt, 1),
            "p50_ms": round(all_lats[len(all_lats) // 2], 3),
            "p99_ms": round(all_lats[int(len(all_lats) * 0.99)], 3),
            "pss_mb": round(get_pss_mb(proc.pid), 1),
        }
    finally:
        stop_proc(proc)


def main():
    os.makedirs(WORK_ROOT, exist_ok=True)
    try:
        print("=" * 98)
        print("  REDIS 8 VECTOR SET (VADD / VSIM) BENCHMARK — RUDIS 0.1.0")
        print(f"  Single-Key: {N_SINGLE:,} x {DIM}D clustered FLOAT32 | 8-Key Sharded: 20,000 x {DIM}D Q8")
        print("=" * 98)
        t0 = time.perf_counter()
        blobs, q_blobs, truth = gen_dataset(N_SINGLE)
        print(f"[*] Dataset + {N_QUERIES_RECALL} exact brute-force ground truths ready in {time.perf_counter()-t0:.2f}s")

        results = {"single_key": [], "sharded_8key_q8": None}
        for name, flag in [("NOQUANT (FP32)", "NOQUANT"), ("Q8 (SQ8 Default)", "Q8"), ("BIN (1-bit)", "BIN")]:
            r = bench_mode(name, flag, blobs, q_blobs, truth)
            results["single_key"].append(r)
            print(
                f"  [{name:16s}] Ingest: {r['ingest_docs_s']:7.0f} vec/s ({r['ingest_s']:.2f}s) | "
                f"RAM: {r['bytes_per_vec']:6.0f} B/vec ({r['pss_mb']:.1f} MB) | "
                f"Recall@10: {r['recall_at_10_pct']:5.1f}% | "
                f"VSIM: {r['vsim_knn10']['qps']:7.0f} QPS (p50 {r['vsim_knn10']['p50_ms']:.2f}ms) | "
                f"FILTER(10%): {r['vsim_filtered_10pct']['qps']:6.0f} QPS"
            )

        sh = bench_sharded_8keys(blobs, q_blobs)
        results["sharded_8key_q8"] = sh
        print(
            f"\n  [8-Key Sharded Q8 (20K)] Ingest: {sh['ingest_docs_s']:,.0f} vec/s ({sh['ingest_s']:.2f}s) | "
            f"VSIM: {sh['vsim_qps']:,.0f} QPS (p50 {sh['p50_ms']:.2f}ms, p99 {sh['p99_ms']:.2f}ms) | "
            f"PSS: {sh['pss_mb']:.1f} MB"
        )

        os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
        with open(OUT_JSON, "w") as fh:
            json.dump(results, fh, indent=2)
        print(f"\n[+] Saved to {OUT_JSON}")
    finally:
        shutil.rmtree(WORK_ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
