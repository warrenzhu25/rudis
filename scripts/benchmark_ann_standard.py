#!/usr/bin/env python3
"""Standard ANN-Benchmarks Vector Evaluation (INRIA Texmex SIFT-128-Euclidean).

Evaluates QPS vs. Recall@10 Pareto curves against official ground-truth nearest
neighbors (`*.ivecs`) with zero external Python dependencies (pure stdlib `struct`):
  1. RediSearch HNSW (`FT.CREATE` / `FT.SEARCH`, `DISTANCE_METRIC L2`):
     Rudis vs. Dragonfly across `EF_RUNTIME` sweep.
  2. Redis-8-compatible Vector Sets (`VADD` / `VSIM`) on Rudis across
     `NOQUANT`, `Q8`, and `BIN` quantization modes and `EF` sweep.

Datasets supported:
  - `siftsmall` (default, 10,000 x 128D real SIFT descriptors, 100 queries, exact 100-NN GT)
  - `sift1m`    (1,000,000 x 128D real SIFT-1M descriptors, 10,000 queries, exact 100-NN GT)
"""

import argparse
import datetime
import json
import multiprocessing as mp
import os
import platform
import re
import shutil
import socket
import struct
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

SIFTSMALL_URL = "ftp://ftp.irisa.fr/local/texmex/corpus/siftsmall.tar.gz"
SIFT1M_BASE_URL = "https://huggingface.co/datasets/qbo-odp/sift1m/resolve/main"


def resolve_bin(env_var: str, candidates: list[str]) -> str | None:
    if os.environ.get(env_var):
        p = os.environ[env_var]
        if os.path.isfile(p) and os.access(p, os.X_OK):
            return p
        found = shutil.which(p)
        if found:
            return found
    for c in candidates:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
        found = shutil.which(c)
        if found:
            return found
    return None


def get_version(binary: str) -> str:
    try:
        out = subprocess.check_output([binary, "--version"], stderr=subprocess.STDOUT, text=True, timeout=5)
        return ANSI_RE.sub("", out.strip().splitlines()[0])
    except Exception:
        return "unknown"


def get_pss_mb(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/smaps_rollup", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("Pss:"):
                    return round(int(line.split()[1]) / 1024.0, 2)
    except OSError:
        pass
    return 0.0


def parse_cpu_list(spec: str) -> list[int]:
    cpus = []
    for part in spec.split(","):
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.extend(range(int(lo), int(hi) + 1))
        else:
            cpus.append(int(part))
    return cpus


def read_fvecs_raw(path: Path, limit: int | None = None) -> tuple[int, list[bytes]]:
    """Read .fvecs file into (dim, list of packed float32 byte blobs)."""
    data = path.read_bytes()
    if len(data) < 4:
        raise ValueError(f"Empty fvecs file: {path}")
    dim = struct.unpack_from("<i", data, 0)[0]
    stride = 4 + dim * 4
    total = len(data) // stride
    if limit is not None:
        total = min(total, limit)
    blobs = [data[i * stride + 4 : (i + 1) * stride] for i in range(total)]
    return dim, blobs


def read_ivecs(path: Path, limit: int | None = None) -> list[list[int]]:
    """Read .ivecs ground-truth neighbor IDs."""
    data = path.read_bytes()
    k = struct.unpack_from("<i", data, 0)[0]
    stride = 4 + k * 4
    total = len(data) // stride
    if limit is not None:
        total = min(total, limit)
    fmt = f"<{k}i"
    return [list(struct.unpack_from(fmt, data, i * stride + 4)) for i in range(total)]


def ensure_dataset(dataset: str, cache_dir: Path) -> tuple[int, list[bytes], list[bytes], list[list[int]]]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    if dataset == "siftsmall":
        sub = cache_dir / "siftsmall"
        base_f = sub / "siftsmall_base.fvecs"
        query_f = sub / "siftsmall_query.fvecs"
        gt_f = sub / "siftsmall_groundtruth.ivecs"
        if not base_f.exists():
            print(f"[download] Fetching {SIFTSMALL_URL} ...")
            tgz = cache_dir / "siftsmall.tar.gz"
            urllib.request.urlretrieve(SIFTSMALL_URL, tgz)
            with tarfile.open(tgz, "r:gz") as tf:
                tf.extractall(cache_dir)
            tgz.unlink(missing_ok=True)
        dim, base = read_fvecs_raw(base_f)
        _, queries = read_fvecs_raw(query_f)
        gt = read_ivecs(gt_f)
        return dim, base, queries, gt
    elif dataset == "sift1m":
        sub = cache_dir / "sift1m"
        sub.mkdir(parents=True, exist_ok=True)
        for fname in ("sift_base.fvecs", "sift_query.fvecs", "sift_groundtruth.ivecs"):
            dst = sub / fname
            if not dst.exists():
                url = f"{SIFT1M_BASE_URL}/{fname}"
                print(f"[download] Fetching {url} ...")
                urllib.request.urlretrieve(url, dst)
        dim, base = read_fvecs_raw(sub / "sift_base.fvecs")
        _, queries = read_fvecs_raw(sub / "sift_query.fvecs", limit=1000)
        gt = read_ivecs(sub / "sift_groundtruth.ivecs", limit=1000)
        return dim, base, queries, gt
    else:
        raise ValueError(f"Unsupported dataset: {dataset}")


def resp_encode(*args) -> bytes:
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(parts)


class RespConn:
    def __init__(self, port: int, timeout: float = 20.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb", buffering=65536)

    def close(self) -> None:
        for obj in (self.rfile, self.sock):
            try:
                obj.close()
            except Exception:
                pass

    def send_raw(self, data: bytes) -> None:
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
            data = self.rfile.read(n)
            self.rfile.read(2)
            return data.decode("utf-8", errors="replace")
        if p == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_resp() for _ in range(n)]
        raise RuntimeError(f"Unexpected RESP prefix: {line!r}")

    def cmd(self, *args):
        self.send_raw(resp_encode(*args))
        return self.read_resp()


def wait_ping(port: int, timeout_s: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            c = RespConn(port, timeout=1.0)
            r = c.cmd("PING")
            c.close()
            if r == "PONG":
                return True
        except Exception:
            pass
        time.sleep(0.1)
    return False


def start_engine(engine: str, binary: str, port: int, threads: int, cpus: str | None, tmpdir: str) -> subprocess.Popen:
    if engine == "rudis":
        cmd = [binary, "--port", str(port), "--threads", str(threads), "--aof", "false", "--protected-mode", "no", "--no-pin", "--enable-experimental-commands", "yes"]
    elif engine == "dragonfly":
        cmd = [binary, f"--port={port}", f"--proactor_threads={threads}", "--dbfilename=", "--bind=127.0.0.1", f"--dir={tmpdir}"]
    else:
        raise ValueError(engine)
    if cpus and shutil.which("taskset"):
        cmd = ["taskset", "-c", cpus] + cmd
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=tmpdir)


def stop_engine(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def _query_worker(port: int, packets: list[bytes], duration_s: float, conns_per_worker: int, cpu_list: list[int], out_q):
    try:
        os.sched_setaffinity(0, set(cpu_list))
    except Exception:
        pass
    conns = [RespConn(port, timeout=15.0) for _ in range(conns_per_worker)]
    n_pkts = len(packets)
    idx = 0
    lats_ms: list[float] = []
    total_ops = 0
    t_end = time.perf_counter() + duration_s
    try:
        while time.perf_counter() < t_end:
            t0 = time.perf_counter_ns()
            for c in conns:
                c.send_raw(packets[idx])
                idx = (idx + 1) % n_pkts
            for c in conns:
                c.read_resp()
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
    out_q.put(("OK", total_ops, lats_ms))


def run_concurrent_queries(port: int, packets: list[bytes], workers: int, conns_per_worker: int, duration_s: float, client_cpus: str) -> dict:
    cpu_list = parse_cpu_list(client_cpus)
    out_q = mp.Queue()
    procs = []
    t0 = time.perf_counter()
    for w in range(workers):
        rot = (w * 7) % len(packets)
        wpkts = packets[rot:] + packets[:rot]
        p = mp.Process(
            target=_query_worker,
            args=(port, wpkts, duration_s, conns_per_worker, cpu_list, out_q),
            daemon=True,
        )
        p.start()
        procs.append(p)
    total_ops = 0
    all_lats: list[float] = []
    for _ in range(workers):
        msg = out_q.get(timeout=duration_s + 30)
        if msg[0] == "ERR":
            raise RuntimeError(msg[1])
        total_ops += msg[1]
        all_lats.extend(msg[2])
    for p in procs:
        p.join(timeout=5)
    elapsed = time.perf_counter() - t0
    all_lats.sort()
    n = len(all_lats)
    return {
        "qps": round(total_ops / elapsed, 1),
        "p50_ms": round(all_lats[n // 2], 3) if n else 0.0,
        "p99_ms": round(all_lats[min(n - 1, int(n * 0.99))], 3) if n else 0.0,
    }


def bench_hnsw_ftsearch(
    engine: str,
    binary: str,
    dim: int,
    base: list[bytes],
    queries: list[bytes],
    gt: list[list[int]],
    ef_values: list[int],
    port: int,
    threads: int,
    server_cpus: str,
    client_cpus: str,
    duration_s: float,
) -> dict:
    ver = get_version(binary)
    print(f"\n=== ANN-Benchmarks FT.SEARCH HNSW (L2): {engine} ({ver}) ===")
    with tempfile.TemporaryDirectory(prefix=f"rudis-ann-{engine}-") as tmpdir:
        proc = start_engine(engine, binary, port, threads, server_cpus, tmpdir)
        try:
            if not wait_ping(port):
                raise RuntimeError(f"{engine} failed to start")
            time.sleep(0.3)
            base_pss = get_pss_mb(proc.pid)

            c = RespConn(port)
            c.cmd(
                "FT.CREATE", "idx:sift", "ON", "HASH", "PREFIX", "1", "v:",
                "SCHEMA", "vec", "VECTOR", "HNSW", "10",
                "TYPE", "FLOAT32", "DIM", str(dim),
                "DISTANCE_METRIC", "L2",
                "M", "16", "EF_CONSTRUCTION", "200",
            )

            # Ingest base vectors in pipelined batches of 64
            t0 = time.perf_counter()
            batch: list[bytes] = []
            for idx, blob in enumerate(base):
                batch.append(resp_encode("HSET", f"v:{idx}", "vec", blob))
                if len(batch) >= 64:
                    c.send_raw(b"".join(batch))
                    for _ in range(len(batch)):
                        c.read_resp()
                    batch.clear()
            if batch:
                c.send_raw(b"".join(batch))
                for _ in range(len(batch)):
                    c.read_resp()
            ingest_s = time.perf_counter() - t0
            ingest_vps = round(len(base) / ingest_s, 1)
            time.sleep(0.3)
            post_pss = get_pss_mb(proc.pid)
            delta_pss = round(max(0.0, post_pss - base_pss), 2)
            print(f"  Ingested {len(base):,} x {dim}D vectors in {ingest_s:.2f}s ({ingest_vps:,.0f} vec/s) | delta_PSS={delta_pss} MB")

            curve = []
            for ef in ef_values:
                # Verify query syntax with EF_RUNTIME
                query_expr = f"*=>[KNN 10 @vec $v EF_RUNTIME {ef}]"
                try:
                    c.cmd("FT.SEARCH", "idx:sift", query_expr, "PARAMS", "2", "v", queries[0], "RETURN", "0", "DIALECT", "2")
                    used_ef = ef
                except RuntimeError:
                    # Fallback if engine ignores/rejects EF_RUNTIME in query expression
                    query_expr = "*=>[KNN 10 @vec $v]"
                    used_ef = "default"

                # Measure exact Recall@10 over all queries
                recalls = []
                for q_blob, truth in zip(queries, gt):
                    truth_set = {f"v:{tid}" for tid in truth[:10]}
                    resp = c.cmd("FT.SEARCH", "idx:sift", query_expr, "PARAMS", "2", "v", q_blob, "RETURN", "0", "DIALECT", "2")
                    got = {x for x in resp[1:] if isinstance(x, str)} if isinstance(resp, list) and len(resp) > 1 else set()
                    recalls.append(len(got & truth_set) / 10.0)
                recall10 = round(sum(recalls) / len(recalls) * 100.0, 2)

                # Concurrent QPS sweep (8 workers x 2 conns = 16 concurrent queries)
                packets = [
                    resp_encode("FT.SEARCH", "idx:sift", query_expr, "PARAMS", "2", "v", qb, "RETURN", "0", "DIALECT", "2")
                    for qb in queries
                ]
                perf = run_concurrent_queries(port, packets, workers=8, conns_per_worker=2, duration_s=duration_s, client_cpus=client_cpus)
                point = {
                    "ef_runtime": used_ef,
                    "recall_at_10_pct": recall10,
                    "qps": perf["qps"],
                    "p50_ms": perf["p50_ms"],
                    "p99_ms": perf["p99_ms"],
                }
                curve.append(point)
                print(
                    f"  EF={str(used_ef):>7} | Recall@10={recall10:5.2f}% | "
                    f"QPS={perf['qps']:9,.1f} | p50={perf['p50_ms']:.3f} ms | p99={perf['p99_ms']:.3f} ms"
                )
                if used_ef == "default":
                    break

            c.close()
            return {
                "version": ver,
                "ingest_seconds": round(ingest_s, 2),
                "ingest_vec_per_sec": ingest_vps,
                "delta_pss_mb": delta_pss,
                "pareto_curve": curve,
            }
        finally:
            stop_engine(proc)


def bench_rudis_vset(
    binary: str,
    dim: int,
    base: list[bytes],
    queries: list[bytes],
    gt: list[list[int]],
    ef_values: list[int],
    port: int,
    threads: int,
    server_cpus: str,
    client_cpus: str,
    duration_s: float,
) -> dict:
    """Evaluate Rudis Vector Sets (VADD/VSIM) across NOQUANT, Q8, BIN on SIFT."""
    # Note: VADD/VSIM uses cosine similarity; we compute exact cosine Recall@10
    # directly on the real SIFT vectors so the ground truth matches VSET's metric.
    print(f"\n=== ANN-Benchmarks Rudis Vector Sets (VADD/VSIM, Cosine on real SIFT) ===")
    import math

    fmt = f"<{dim}f"
    base_normed = []
    for b in base:
        v = struct.unpack(fmt, b)
        n = math.sqrt(sum(x * x for x in v)) or 1.0
        base_normed.append(tuple(x / n for x in v))

    cos_gt = []
    for qb in queries:
        qv = struct.unpack(fmt, qb)
        qn = math.sqrt(sum(x * x for x in qv)) or 1.0
        qu = tuple(x / qn for x in qv)
        scored = [(sum(a * b for a, b in zip(qu, bv)), idx) for idx, bv in enumerate(base_normed)]
        scored.sort(reverse=True)
        cos_gt.append({f"el:{idx}" for _, idx in scored[:10]})

    modes_out = {}
    for qmode in ("NOQUANT", "Q8", "BIN"):
        with tempfile.TemporaryDirectory(prefix=f"rudis-vset-{qmode}-") as tmpdir:
            proc = start_engine("rudis", binary, port, threads, server_cpus, tmpdir)
            try:
                if not wait_ping(port):
                    raise RuntimeError("rudis failed to start for vset")
                time.sleep(0.3)
                base_pss = get_pss_mb(proc.pid)
                c = RespConn(port)

                t0 = time.perf_counter()
                batch = []
                for idx, blob in enumerate(base):
                    batch.append(resp_encode("VADD", "vs:sift", "FP32", blob, f"el:{idx}", qmode, "M", "16", "EF", "200"))
                    if len(batch) >= 64:
                        c.send_raw(b"".join(batch))
                        for _ in range(len(batch)):
                            c.read_resp()
                        batch.clear()
                if batch:
                    c.send_raw(b"".join(batch))
                    for _ in range(len(batch)):
                        c.read_resp()
                ingest_s = time.perf_counter() - t0
                ingest_vps = round(len(base) / ingest_s, 1)
                time.sleep(0.3)
                delta_pss = round(max(0.0, get_pss_mb(proc.pid) - base_pss), 2)
                print(f"  [{qmode}] Ingested {len(base):,} vecs in {ingest_s:.2f}s ({ingest_vps:,.0f} vec/s) | delta_PSS={delta_pss} MB")

                curve = []
                for ef in ef_values:
                    recalls = []
                    for qb, truth_set in zip(queries, cos_gt):
                        resp = c.cmd("VSIM", "vs:sift", "FP32", qb, "COUNT", "10", "EF", str(ef))
                        got = set(resp) if isinstance(resp, list) else set()
                        recalls.append(len(got & truth_set) / 10.0)
                    recall10 = round(sum(recalls) / len(recalls) * 100.0, 2)

                    packets = [
                        resp_encode("VSIM", "vs:sift", "FP32", qb, "COUNT", "10", "EF", str(ef))
                        for qb in queries
                    ]
                    perf = run_concurrent_queries(port, packets, workers=8, conns_per_worker=2, duration_s=duration_s, client_cpus=client_cpus)
                    curve.append({
                        "ef": ef,
                        "recall_at_10_pct": recall10,
                        "qps": perf["qps"],
                        "p50_ms": perf["p50_ms"],
                        "p99_ms": perf["p99_ms"],
                    })
                    print(
                        f"    [{qmode}] EF={ef:>3} | Recall@10={recall10:5.2f}% | "
                        f"QPS={perf['qps']:9,.1f} | p50={perf['p50_ms']:.3f} ms | p99={perf['p99_ms']:.3f} ms"
                    )
                c.close()
                modes_out[qmode] = {
                    "ingest_seconds": round(ingest_s, 2),
                    "ingest_vec_per_sec": ingest_vps,
                    "delta_pss_mb": delta_pss,
                    "pareto_curve": curve,
                }
            finally:
                stop_engine(proc)
    return modes_out


def main() -> int:
    parser = argparse.ArgumentParser(description="Standard ANN-Benchmarks SIFT evaluation")
    parser.add_argument("--dataset", choices=["siftsmall", "sift1m"], default="siftsmall")
    parser.add_argument("--engines", default="rudis,dragonfly")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--port", type=int, default=6399)
    parser.add_argument("--server-cpus", default="8-15")
    parser.add_argument("--client-cpus", default="0-7")
    parser.add_argument("--duration", type=float, default=5.0)
    parser.add_argument("--cache-dir", default=os.environ.get("ANN_CACHE_DIR", "/tmp/rudis-ann-benchmarks"))
    parser.add_argument("--output", default=str(REPO_ROOT / "docs/benchmarks/results/ann_benchmarks_results.json"))
    args = parser.parse_args()

    dim, base, queries, gt = ensure_dataset(args.dataset, Path(args.cache_dir))
    print(f"Loaded dataset `{args.dataset}`: {len(base):,} base vectors ({dim}D), {len(queries):,} queries, exact ground truth.")

    bin_map = {
        "rudis": resolve_bin("RUDIS_BIN", [str(REPO_ROOT / "target/release/rudis"), "rudis"]),
        "dragonfly": resolve_bin("DRAGONFLY_BIN", ["dragonfly"]),
    }

    ef_values = [16, 32, 64, 128, 256]
    results = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "dataset": {
            "name": args.dataset,
            "dim": dim,
            "base_count": len(base),
            "query_count": len(queries),
            "metric": "L2 (FT.SEARCH HNSW) / Cosine (Vector Sets)",
        },
        "host": {
            "os": platform.platform(),
            "server_threads": args.threads,
            "server_cpus": args.server_cpus,
            "client_cpus": args.client_cpus,
        },
        "ft_search_hnsw": {},
        "rudis_vector_sets": {},
    }

    for eng in [e.strip().lower() for e in args.engines.split(",") if e.strip()]:
        binary = bin_map.get(eng)
        if not binary:
            print(f"[skip] {eng}: binary not found")
            continue
        results["ft_search_hnsw"][eng] = bench_hnsw_ftsearch(
            eng, binary, dim, base, queries, gt, ef_values,
            args.port, args.threads, args.server_cpus, args.client_cpus, args.duration,
        )

    if bin_map.get("rudis"):
        results["rudis_vector_sets"] = bench_rudis_vset(
            bin_map["rudis"], dim, base, queries, gt, [16, 40, 100, 200],
            args.port, args.threads, args.server_cpus, args.client_cpus, args.duration,
        )

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\nSaved ANN-Benchmarks results to {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
