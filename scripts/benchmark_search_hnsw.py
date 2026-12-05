#!/usr/bin/env python3
"""
End-to-End RediSearch & HNSW Vector Search Benchmark: Rudis vs. Dragonfly.

Benchmarks 20,000 clustered 128-dim FLOAT32 embeddings (50 semantic clusters) on 8 physical cores
(server [8-15], client [0-7]) over real TCP/RESP:
  1. Index Ingestion (HSET with live HNSW + TEXT + TAG indexing): docs/sec & RSS
  2. Pure HNSW KNN-10 (FT.SEARCH "*=>[KNN 10 @vec $v]"): Recall@10 + 32-client QPS & p50/p99/p99.9
  3. TAG Pre-Filtered KNN-10 ("@category:{cat_k}=>[KNN 10 @vec $v]", 10% selectivity)
  4. Full-Text BM25 ("@title:(topic_k engine)")
  5. Text Pre-Filtered KNN-10 ("@title:(topic_k)=>[KNN 10 @vec $v]")

Results are written to docs/benchmarks/results/benchmark_search_hnsw_results.json.
"""

import json
import math
import multiprocessing as mp
import os
import random
import re
import shutil
import socket
import struct
import subprocess
import time

RUDIS_BIN = os.environ.get(
    "RUDIS_BIN", "/usr/local/google/home/warrenzhu/github/rudis/target/release/rudis"
)
DRAGONFLY_BIN = os.environ.get("DRAGONFLY_BIN", "/usr/local/google/home/warrenzhu/dragonfly")

SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-15")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")
CORES = int(os.environ.get("CORES", "8"))
PORT = int(os.environ.get("PORT", "6399"))
NUM_DOCS = int(os.environ.get("NUM_DOCS", "20000"))
DIM = int(os.environ.get("DIM", "128"))
NUM_CLUSTERS = 50
NUM_QUERIES = 100
TEST_SECS = int(os.environ.get("TEST_SECS", "8"))
WORK_ROOT = f"/var/tmp/rudis_search_bench_{os.getpid()}"


def _bin_version(binary, pattern):
    try:
        out = subprocess.check_output(
            [binary, "--version"], stderr=subprocess.STDOUT, text=True, timeout=5
        )
        m = re.search(pattern, out)
        return m.group(1) if m else out.strip().splitlines()[0]
    except Exception:
        return "unknown"


def _parse_cpu_list(spec):
    cpus = []
    for part in spec.split(","):
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.extend(range(int(lo), int(hi) + 1))
        else:
            cpus.append(int(part))
    return cpus


def _resp_encode(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(parts)


class RespConn:
    def __init__(self, port, timeout=15.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb", buffering=65536)

    def close(self):
        try:
            self.rfile.close()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass

    def send_raw(self, data):
        self.sock.sendall(data)

    def read_resp(self):
        line = self.rfile.readline()
        if not line:
            raise ConnectionError("EOF")
        p = line[:1]
        body = line[1:-2]
        if p == b"+":
            return body.decode("utf-8", errors="replace")
        if p == b"-":
            raise RuntimeError(body.decode("utf-8", errors="replace"))
        if p == b":":
            return int(body)
        if p == b"$":
            n = int(body)
            if n < 0:
                return None
            return self.rfile.read(n + 2)[:-2].decode("utf-8", errors="replace")
        if p == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_resp() for _ in range(n)]
        raise RuntimeError(f"unexpected RESP: {line!r}")

    def cmd(self, *args):
        self.send_raw(_resp_encode(*args))
        return self.read_resp()


def wait_ready(port, timeout=15.0):
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        try:
            c = RespConn(port, timeout=0.5)
            r = c.cmd("PING")
            c.close()
            if r == "PONG":
                return
        except Exception:
            pass
        time.sleep(0.05)
    raise TimeoutError(f"Server on port {port} did not become ready")


def get_rss_mb(pid):
    try:
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Pss:"):
                    return int(line.split()[1]) / 1024.0
    except Exception:
        pass
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return 0.0


def stop_server(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def generate_dataset():
    """Generates NUM_DOCS clustered unit-normalized 128-dim embeddings + 100 queries + exact top-10."""
    print(f"[*] Generating {NUM_DOCS:,} clustered {DIM}D embeddings ({NUM_CLUSTERS} clusters)...")
    t0 = time.perf_counter()
    rng = random.Random(42)

    centers = []
    for _ in range(NUM_CLUSTERS):
        v = [rng.gauss(0.0, 1.0) for _ in range(DIM)]
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        centers.append([x / norm for x in v])

    fmt = f"<{DIM}f"
    docs_vecs = []
    docs_blobs = []
    docs_meta = []  # (cluster_id, cat_id, title)
    words = ["engine", "cache", "vector", "shard", "memory", "latency", "storage", "cluster"]

    for i in range(NUM_DOCS):
        cid = i % NUM_CLUSTERS
        c = centers[cid]
        v = [c[d] + rng.gauss(0.0, 0.15) for d in range(DIM)]
        norm = math.sqrt(sum(x * x for x in v)) or 1.0
        v = [x / norm for x in v]
        docs_vecs.append(v)
        docs_blobs.append(struct.pack(fmt, *v))
        cat = f"cat_{i % 10}"
        title = f"topic_{cid} {words[i % len(words)]} {words[(i // 7) % len(words)]} doc_{i}"
        docs_meta.append((cid, cat, title))

    queries_blobs = []
    queries_meta = []
    ground_truth = []
    for q in range(NUM_QUERIES):
        cid = q % NUM_CLUSTERS
        c = centers[cid]
        qv = [c[d] + rng.gauss(0.0, 0.15) for d in range(DIM)]
        norm = math.sqrt(sum(x * x for x in qv)) or 1.0
        qv = [x / norm for x in qv]
        queries_blobs.append(struct.pack(fmt, *qv))
        queries_meta.append((cid, f"cat_{q % 10}"))

        # Exact brute-force cosine similarity (unit vectors -> dot product)
        # Only need top-10; compute against all NUM_DOCS
        scores = []
        for idx, dv in enumerate(docs_vecs):
            dot = sum(a * b for a, b in zip(qv, dv))
            scores.append((dot, idx))
        scores.sort(reverse=True)
        ground_truth.append({f"doc:{idx}" for _, idx in scores[:10]})

    print(f"[*] Dataset + 100 exact brute-force ground truths ready in {time.perf_counter() - t0:.2f}s")
    return docs_blobs, docs_meta, queries_blobs, queries_meta, ground_truth


def _ingest_worker(port, start_idx, end_idx, blobs_slice, meta_slice, cpu_list, err_q):
    try:
        os.sched_setaffinity(0, set(cpu_list))
    except Exception:
        pass
    try:
        c = RespConn(port, timeout=60.0)
        batch = []
        pipe = 32
        for off, (blob, (_, cat, title)) in enumerate(zip(blobs_slice, meta_slice)):
            key = f"doc:{start_idx + off}"
            batch.append(_resp_encode("HSET", key, "title", title, "category", cat, "vec", blob))
            if len(batch) >= pipe:
                c.send_raw(b"".join(batch))
                for _ in range(len(batch)):
                    c.read_resp()
                batch.clear()
        if batch:
            c.send_raw(b"".join(batch))
            for _ in range(len(batch)):
                c.read_resp()
        c.close()
    except Exception as e:
        err_q.put(str(e))


def _query_worker(port, packets, duration_s, conns_per_worker, cpu_list, out_q):
    """Runs tight request-response loop across `conns_per_worker` sockets (pipelined 1 per conn)."""
    try:
        os.sched_setaffinity(0, set(cpu_list))
    except Exception:
        pass
    import selectors

    sel = selectors.DefaultSelector()
    conns = []
    n_pkts = len(packets)
    idx = 0
    for _ in range(conns_per_worker):
        c = RespConn(port, timeout=10.0)
        conns.append(c)

    # Simple sequential per-worker with 1 socket if conns_per_worker==1, or round-robin batch
    lats_ms = []
    total_ops = 0
    t_end = time.perf_counter() + duration_s

    try:
        while time.perf_counter() < t_end:
            # Send 1 request on each of `conns_per_worker` sockets concurrently
            t0 = time.perf_counter_ns()
            for c in conns:
                c.send_raw(packets[idx])
                idx += 1
                if idx == n_pkts:
                    idx = 0
            for c in conns:
                _ = c.read_resp()
            dt_ms = (time.perf_counter_ns() - t0) / 1e6
            total_ops += conns_per_worker
            if len(lats_ms) < 20000:
                lats_ms.append(dt_ms)
    except Exception as e:
        out_q.put(("ERR", str(e)))
        return
    finally:
        for c in conns:
            c.close()
        sel.close()

    out_q.put(("OK", total_ops, lats_ms))


def run_concurrent_queries(port, packets, workers=8, conns_per_worker=4, duration_s=TEST_SECS):
    cpus = _parse_cpu_list(CLIENT_CPUS)
    out_q = mp.Queue()
    procs = []
    t0 = time.perf_counter()
    for w in range(workers):
        # Rotate packet order per worker
        rot = (w * 11) % len(packets)
        wpkts = packets[rot:] + packets[:rot]
        p = mp.Process(
            target=_query_worker,
            args=(port, wpkts, duration_s, conns_per_worker, cpus, out_q),
            daemon=True,
        )
        p.start()
        procs.append(p)

    total_ops = 0
    all_lats = []
    for _ in range(workers):
        msg = out_q.get(timeout=duration_s + 30)
        if msg[0] == "ERR":
            raise RuntimeError(f"Query worker error: {msg[1]}")
        total_ops += msg[1]
        all_lats.extend(msg[2])
    for p in procs:
        p.join(timeout=10)
    elapsed = time.perf_counter() - t0

    all_lats.sort()
    n = len(all_lats)
    return {
        "qps": round(total_ops / elapsed, 1),
        "p50_ms": round(all_lats[int(n * 0.50)], 3) if n else 0.0,
        "p99_ms": round(all_lats[int(n * 0.99)], 3) if n else 0.0,
        "p99_9_ms": round(all_lats[min(n - 1, int(n * 0.999))], 3) if n else 0.0,
    }


def measure_recall_at_10(port, queries_blobs, ground_truth):
    c = RespConn(port, timeout=15.0)
    recalls = []
    for blob, gt in zip(queries_blobs, ground_truth):
        resp = c.cmd(
            "FT.SEARCH",
            "idx:bench",
            "*=>[KNN 10 @vec $v]",
            "PARAMS",
            "2",
            "v",
            blob,
            "RETURN",
            "0",
            "DIALECT",
            "2",
        )
        # FT.SEARCH RETURN 0 returns [total, key1, [], key2, [], ...]; NOCONTENT returns [total, key1, ...]
        got = {x for x in resp[1:] if isinstance(x, str)} if isinstance(resp, list) and len(resp) > 1 else set()
        hits = len(got & gt)
        recalls.append(hits / 10.0)
    c.close()
    return round(sum(recalls) / len(recalls) * 100.0, 2)


def benchmark_engine(name, launch_cmd_fn, work_dir, dataset):
    docs_blobs, docs_meta, queries_blobs, queries_meta, ground_truth = dataset
    print(f"\n>>> Benchmarking {name} ({CORES} cores, {NUM_DOCS:,} x {DIM}D vectors)...")
    if os.path.exists(work_dir):
        shutil.rmtree(work_dir)
    os.makedirs(work_dir, exist_ok=True)

    proc = subprocess.Popen(
        launch_cmd_fn(work_dir),
        cwd=work_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    out = {}
    try:
        wait_ready(PORT)
        base_pss = get_rss_mb(proc.pid)

        # Create RediSearch HNSW + TEXT + TAG index
        c = RespConn(PORT)
        c.cmd(
            "FT.CREATE",
            "idx:bench",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "doc:",
            "SCHEMA",
            "title",
            "TEXT",
            "category",
            "TAG",
            "vec",
            "VECTOR",
            "HNSW",
            "10",
            "TYPE",
            "FLOAT32",
            "DIM",
            str(DIM),
            "DISTANCE_METRIC",
            "COSINE",
            "M",
            "16",
            "EF_CONSTRUCTION",
            "64",
        )
        c.close()

        # 1. Parallel HSET ingestion
        cpus = _parse_cpu_list(CLIENT_CPUS)
        err_q = mp.Queue()
        workers = 8
        chunk = NUM_DOCS // workers
        t0 = time.perf_counter()
        procs = []
        for w in range(workers):
            lo = w * chunk
            hi = NUM_DOCS if w == workers - 1 else (w + 1) * chunk
            p = mp.Process(
                target=_ingest_worker,
                args=(PORT, lo, hi, docs_blobs[lo:hi], docs_meta[lo:hi], cpus, err_q),
                daemon=True,
            )
            p.start()
            procs.append(p)
        for p in procs:
            p.join(timeout=180)
        if not err_q.empty():
            raise RuntimeError(f"Ingest failed: {err_q.get()}")
        ingest_sec = time.perf_counter() - t0
        time.sleep(0.5)
        post_pss = get_rss_mb(proc.pid)
        out["ingestion"] = {
            "elapsed_sec": round(ingest_sec, 3),
            "docs_per_sec": round(NUM_DOCS / ingest_sec, 1),
            "pss_mb": round(post_pss, 1),
            "bytes_per_doc": round((post_pss - base_pss) * 1024 * 1024 / NUM_DOCS, 0),
        }
        print(
            f"    [1] Ingestion (20k HNSW+TEXT+TAG): {ingest_sec:.2f}s "
            f"({out['ingestion']['docs_per_sec']:,.0f} docs/s) | PSS {post_pss:.1f} MB "
            f"(~{out['ingestion']['bytes_per_doc']:.0f} B/doc)"
        )

        # 2. Pure HNSW KNN-10 (Recall@10 + 32-client QPS)
        recall10 = measure_recall_at_10(PORT, queries_blobs, ground_truth)
        knn_pkts = [
            _resp_encode(
                "FT.SEARCH",
                "idx:bench",
                "*=>[KNN 10 @vec $v]",
                "PARAMS",
                "2",
                "v",
                blob,
                "RETURN",
                "0",
                "DIALECT",
                "2",
            )
            for blob in queries_blobs
        ]
        r_knn = run_concurrent_queries(PORT, knn_pkts, workers=8, conns_per_worker=4)
        r_knn["recall_at_10_pct"] = recall10
        out["knn_10"] = r_knn
        print(
            f"    [2] Pure HNSW KNN-10:        {r_knn['qps']:>9,.0f} QPS | "
            f"p50 {r_knn['p50_ms']:.2f}ms | p99 {r_knn['p99_ms']:.2f}ms | Recall@10 {recall10:.1f}%"
        )

        # 3. TAG pre-filtered KNN-10 (10% selectivity)
        tag_pkts = [
            _resp_encode(
                "FT.SEARCH",
                "idx:bench",
                f"@category:{{{cat}}}=>[KNN 10 @vec $v]",
                "PARAMS",
                "2",
                "v",
                blob,
                "RETURN",
                "0",
                "DIALECT",
                "2",
            )
            for blob, (_, cat) in zip(queries_blobs, queries_meta)
        ]
        r_tag = run_concurrent_queries(PORT, tag_pkts, workers=8, conns_per_worker=4)
        out["tag_prefilter_knn_10"] = r_tag
        print(
            f"    [3] TAG Pre-Filter KNN-10:   {r_tag['qps']:>9,.0f} QPS | "
            f"p50 {r_tag['p50_ms']:.2f}ms | p99 {r_tag['p99_ms']:.2f}ms"
        )

        # 4. Full-Text BM25
        bm25_pkts = [
            _resp_encode(
                "FT.SEARCH",
                "idx:bench",
                f"@title:(topic_{cid} engine)",
                "RETURN",
                "0",
                "LIMIT",
                "0",
                "10",
            )
            for cid, _ in queries_meta
        ]
        r_bm25 = run_concurrent_queries(PORT, bm25_pkts, workers=8, conns_per_worker=4)
        out["bm25_text"] = r_bm25
        print(
            f"    [4] Full-Text BM25:          {r_bm25['qps']:>9,.0f} QPS | "
            f"p50 {r_bm25['p50_ms']:.2f}ms | p99 {r_bm25['p99_ms']:.2f}ms"
        )

        # 5. Text Pre-Filtered KNN-10
        hybrid_pkts = [
            _resp_encode(
                "FT.SEARCH",
                "idx:bench",
                f"@title:(topic_{cid})=>[KNN 10 @vec $v]",
                "PARAMS",
                "2",
                "v",
                blob,
                "RETURN",
                "0",
                "DIALECT",
                "2",
            )
            for blob, (cid, _) in zip(queries_blobs, queries_meta)
        ]
        r_hyb = run_concurrent_queries(PORT, hybrid_pkts, workers=8, conns_per_worker=4)
        out["text_prefilter_knn_10"] = r_hyb
        print(
            f"    [5] Text Pre-Filter KNN-10:  {r_hyb['qps']:>9,.0f} QPS | "
            f"p50 {r_hyb['p50_ms']:.2f}ms | p99 {r_hyb['p99_ms']:.2f}ms"
        )
    finally:
        stop_server(proc)
        shutil.rmtree(work_dir, ignore_errors=True)

    return out


def main():
    os.makedirs(WORK_ROOT, exist_ok=True)
    rudis_ver = _bin_version(RUDIS_BIN, r"(rudis [^\n]+)")
    df_ver = _bin_version(DRAGONFLY_BIN, r"dragonfly (?:\x1b\[[\d;]*m)?(v[\w.-]+)")

    print("=" * 98)
    print("  REDISEARCH & HNSW VECTOR BENCHMARK: RUDIS vs. DRAGONFLY")
    print(
        f"  Dataset: {NUM_DOCS:,} x {DIM}D clustered FLOAT32 (50 clusters) | "
        f"Cores: {CORES} (server [{SERVER_CPUS}], client [{CLIENT_CPUS}])"
    )
    print(f"  Versions: {rudis_ver} | Dragonfly {df_ver}")
    print("=" * 98)

    dataset = generate_dataset()

    results = {
        "meta": {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "num_docs": NUM_DOCS,
            "dim": DIM,
            "num_clusters": NUM_CLUSTERS,
            "cores": CORES,
            "server_cpus": SERVER_CPUS,
            "client_cpus": CLIENT_CPUS,
            "test_secs": TEST_SECS,
            "versions": {"rudis": rudis_ver, "dragonfly": df_ver},
        },
        "engines": {},
    }

    results["engines"]["Rudis"] = benchmark_engine(
        "Rudis 0.1.0",
        lambda d: [
            "taskset", "-c", SERVER_CPUS,
            RUDIS_BIN,
            "--port", str(PORT),
            "--threads", str(CORES),
            "--no-pin",
            "--dir", d,
            "--save", "",
            "--enable-experimental-commands", "yes",
        ],
        os.path.join(WORK_ROOT, "rudis"),
        dataset,
    )

    if os.path.exists(DRAGONFLY_BIN):
        results["engines"]["Dragonfly"] = benchmark_engine(
            f"Dragonfly {df_ver}",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                DRAGONFLY_BIN,
                "--port", str(PORT),
                f"--proactor_threads={CORES}",
                "--cache_mode=false",
                "--dbfilename=",
                "--logtostderr=false",
            ],
            os.path.join(WORK_ROOT, "dragonfly"),
            dataset,
        )

    shutil.rmtree(WORK_ROOT, ignore_errors=True)

    print("\n" + "=" * 112)
    print("                         SEARCH & HNSW BENCHMARK SUMMARY (20K x 128D, 8 CORES)")
    print("=" * 112)
    print(
        f"{'Engine':<12} | {'Ingest/s':>10} | {'B/doc':>7} | {'KNN-10 QPS':>11} | "
        f"{'Recall@10':>9} | {'TAG+KNN QPS':>12} | {'BM25 QPS':>10} | {'TEXT+KNN QPS':>12}"
    )
    print("-" * 112)
    for eng, r in results["engines"].items():
        print(
            f"{eng:<12} | {r['ingestion']['docs_per_sec']:>10,.0f} | "
            f"{r['ingestion']['bytes_per_doc']:>7.0f} | {r['knn_10']['qps']:>11,.0f} | "
            f"{r['knn_10']['recall_at_10_pct']:>8.1f}% | {r['tag_prefilter_knn_10']['qps']:>12,.0f} | "
            f"{r['bm25_text']['qps']:>10,.0f} | {r['text_prefilter_knn_10']['qps']:>12,.0f}"
        )
    print("=" * 112)

    out_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "docs/benchmarks/results/benchmark_search_hnsw_results.json",
    )
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n[+] Full results saved to {out_path}")


if __name__ == "__main__":
    main()
