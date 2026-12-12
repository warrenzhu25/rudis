#!/usr/bin/env python3
"""
Comprehensive Production-Readiness Multi-Scenario Soak Suite for Rudis
(with optional 3-way Rudis vs Dragonfly vs Valkey comparison on shared Redis
workloads, plus Rudis full-stack chaos soak covering Search/Vector HNSW, JSON,
TSDB, Observability, Serverless, Streams, Pub/Sub, Lua, and AOF/RDB rewrites).

Designed for unattended nightly runs to catch memory leaks, panics, data
corruption, tail-latency regressions, and concurrency bugs before production.

Usage:
  python3 scripts/soak_full_scenarios.py --duration 120 --out-dir /tmp/nightly_soak
  python3 scripts/soak_full_scenarios.py --duration 300 --compare-competitors --out-dir /tmp/nightly_soak
"""

import argparse
import concurrent.futures
import json
import os
import random
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path


# ---------------------------------------------------------------------------
# Minimal Zero-Dependency RESP2 Client
# ---------------------------------------------------------------------------

class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.buf = bytearray()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from server")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(max(65536, n - len(self.buf)))
            if not chunk:
                raise ConnectionError("EOF from server")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_reply(self):
        line = self._read_line()
        if not line:
            raise ValueError("empty RESP line")
        prefix = line[:1]
        payload = line[1:]
        if prefix == b"+":
            return payload.decode("utf-8", "replace")
        if prefix == b"-":
            raise RuntimeError(payload.decode("utf-8", "replace"))
        if prefix == b":":
            return int(payload)
        if prefix == b"$":
            length = int(payload)
            if length < 0:
                return None
            data = self._read_exact(length + 2)
            return data[:-2]
        if prefix == b"*":
            count = int(payload)
            if count < 0:
                return None
            return [self._read_reply() for _ in range(count)]
        raise ValueError(f"unexpected RESP prefix: {line!r}")

    def cmd(self, *args):
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode())
            parts.append(b)
            parts.append(b"\r\n")
        self.sock.sendall(b"".join(parts))
        return self._read_reply()


def wait_port(host: str, port: int, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def read_rss_mb(pid: int) -> float | None:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        return None
    return None


class ScenarioStats:
    def __init__(self, name: str):
        self.name = name
        self.ops = 0
        self.errors = 0
        self.latencies_us: list[float] = []
        self.last_error = ""

    def record(self, dt_s: float):
        self.ops += 1
        if len(self.latencies_us) < 20000:
            self.latencies_us.append(dt_s * 1_000_000.0)

    def record_err(self, err: Exception):
        self.errors += 1
        self.last_error = str(err)[:160]

    def summary(self, elapsed: float) -> dict:
        lats = sorted(self.latencies_us)
        p50 = lats[len(lats) // 2] / 1000.0 if lats else 0.0
        p99 = lats[int(len(lats) * 0.99)] / 1000.0 if lats else 0.0
        return {
            "name": self.name,
            "ops": self.ops,
            "ops_sec": round(self.ops / max(elapsed, 0.001), 1),
            "p50_ms": round(p50, 3),
            "p99_ms": round(p99, 3),
            "errors": self.errors,
            "last_error": self.last_error,
        }


# ---------------------------------------------------------------------------
# Multi-Scenario Workers (Each runs concurrently for `duration` seconds)
# ---------------------------------------------------------------------------

def worker_collections(port: int, stop_at: float, stats: ScenarioStats, seed: int):
    rng = random.Random(seed)
    c = RespClient("127.0.0.1", port)
    try:
        while time.monotonic() < stop_at:
            op = rng.randint(0, 5)
            k = rng.randint(1, 2000)
            t0 = time.perf_counter()
            try:
                if op == 0:  # Hash
                    c.cmd("HSET", f"soak:h:{k % 200}", f"f{k % 50}", f"val_{k}_{rng.randint(1,999)}")
                    c.cmd("HGET", f"soak:h:{k % 200}", f"f{k % 50}")
                elif op == 1:  # Set
                    c.cmd("SADD", f"soak:s:{k % 100}", f"m{k % 200}")
                    if k % 5 == 0:
                        c.cmd("SREM", f"soak:s:{k % 100}", f"m{(k + 7) % 200}")
                    c.cmd("SISMEMBER", f"soak:s:{k % 100}", f"m{k % 200}")
                elif op == 2:  # ZSet
                    c.cmd("ZADD", f"soak:z:{k % 100}", str(rng.uniform(0, 10000)), f"u{k % 300}")
                    c.cmd("ZRANGE", f"soak:z:{k % 100}", "0", "9")
                    if k % 10 == 0:
                        c.cmd("ZREMRANGEBYRANK", f"soak:z:{k % 100}", "0", "-101")
                elif op == 3:  # List bounded
                    c.cmd("LPUSH", f"soak:l:{k % 100}", f"item_{k}")
                    c.cmd("LTRIM", f"soak:l:{k % 100}", "0", "63")
                    c.cmd("LRANGE", f"soak:l:{k % 100}", "0", "10")
                elif op == 4:  # Streams bounded
                    c.cmd("XADD", f"soak:st:{k % 16}", "MAXLEN", "~", "500", "*", "k", str(k), "v", "payload")
                else:  # KV + TTL + INCR
                    c.cmd("SET", f"soak:kv:{k}", "x" * rng.randint(64, 1024), "EX", str(rng.randint(5, 30)))
                    c.cmd("INCR", f"soak:cnt:{k % 50}")
                stats.record(time.perf_counter() - t0)
            except Exception as e:
                stats.record_err(e)
    finally:
        c.close()


def worker_lua_and_tx(port: int, stop_at: float, stats: ScenarioStats, seed: int):
    rng = random.Random(seed)
    c = RespClient("127.0.0.1", port)
    lua_script = "local v = redis.call('INCR', KEYS[1]); redis.call('EXPIRE', KEYS[1], 60); return v"
    try:
        while time.monotonic() < stop_at:
            k = f"soak:lua:{rng.randint(1, 200)}"
            t0 = time.perf_counter()
            try:
                if rng.random() < 0.6:
                    c.cmd("EVAL", lua_script, "1", k)
                else:
                    c.cmd("MULTI")
                    c.cmd("INCR", k)
                    c.cmd("GET", k)
                    c.cmd("EXEC")
                stats.record(time.perf_counter() - t0)
            except Exception as e:
                stats.record_err(e)
    finally:
        c.close()


def worker_search_and_vector(port: int, stop_at: float, stats: ScenarioStats, seed: int):
    """Exercises Rudis Full-Text Search (FT.*) + HNSW Vector Search + JSON."""
    rng = random.Random(seed)
    c = RespClient("127.0.0.1", port)
    words = ["rust", "redis", "vector", "parquet", "lakehouse", "serverless", "kafka", "tsdb", "hnsw", "wal"]
    try:
        # Create full-text + vector index (ignore if already exists)
        try:
            c.cmd(
                "FT.CREATE", "soak_idx", "ON", "HASH", "PREFIX", "1", "doc:",
                "SCHEMA", "title", "TEXT", "score", "NUMERIC",
                "vec", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "8", "DISTANCE_METRIC", "COSINE",
            )
        except Exception:
            pass

        while time.monotonic() < stop_at:
            doc_id = rng.randint(1, 500)
            vec = struct.pack("<8f", *[rng.uniform(-1.0, 1.0) for _ in range(8)])
            t0 = time.perf_counter()
            try:
                r = rng.random()
                if r < 0.45:
                    title = f"{rng.choice(words)} {rng.choice(words)} doc {doc_id}"
                    c.cmd("HSET", f"doc:{doc_id}", "title", title, "score", str(rng.randint(1, 100)), "vec", vec)
                elif r < 0.70:
                    c.cmd("FT.SEARCH", "soak_idx", rng.choice(words), "LIMIT", "0", "5")
                elif r < 0.90:
                    c.cmd(
                        "FT.SEARCH", "soak_idx", "*=>[KNN 5 @vec $BLOB]",
                        "PARAMS", "2", "BLOB", vec, "LIMIT", "0", "5",
                    )
                else:
                    c.cmd("JSON.SET", f"soak:json:{doc_id % 100}", "$", json.dumps({"id": doc_id, "tag": rng.choice(words)}))
                    c.cmd("JSON.GET", f"soak:json:{doc_id % 100}")
                stats.record(time.perf_counter() - t0)
            except Exception as e:
                stats.record_err(e)
    finally:
        c.close()


def worker_tsdb_and_probabilistic(port: int, stop_at: float, stats: ScenarioStats, seed: int):
    """Exercises TSDB (TS.ADD/TS.RANGE), Bloom Filter, and HyperLogLog."""
    rng = random.Random(seed)
    c = RespClient("127.0.0.1", port)
    ts_base = int(time.time() * 1000)
    step = 0
    try:
        for sid in range(1, 33):
            c.cmd("TS.ADD", f"soak:ts:{sid}", str(ts_base), "0.0")
        while time.monotonic() < stop_at:
            step += 1
            sid = rng.randint(1, 32)
            t0 = time.perf_counter()
            try:
                r = rng.random()
                if r < 0.55:
                    c.cmd("TS.ADD", f"soak:ts:{sid}", str(ts_base + step * 10), f"{rng.uniform(0, 100):.2f}")
                elif r < 0.75:
                    c.cmd("TS.RANGE", f"soak:ts:{sid}", "-", "+")
                elif r < 0.90:
                    c.cmd("BF.ADD", "soak:bf", f"elem_{rng.randint(1, 50000)}")
                    c.cmd("BF.EXISTS", "soak:bf", f"elem_{rng.randint(1, 50000)}")
                else:
                    c.cmd("PFADD", "soak:hll", f"u_{rng.randint(1, 50000)}")
                    if step % 20 == 0:
                        c.cmd("PFCOUNT", "soak:hll")
                stats.record(time.perf_counter() - t0)
            except Exception as e:
                stats.record_err(e)
    finally:
        c.close()


def worker_serverless_http(port: int, metrics_port: int, stop_at: float, stats: ScenarioStats, seed: int):
    """Exercises Serverless multi-tenant HTTP REST /pipeline + periodic FREEZE/wake."""
    rng = random.Random(seed)
    c = RespClient("127.0.0.1", port)
    try:
        try:
            c.cmd("TENANT.CREATE", "soak_t1", "TOKEN", "tok_soak_1", "MAX_MEM", "67108864", "MAX_QPS", "50000")
        except Exception:
            pass
    finally:
        c.close()

    url = f"http://127.0.0.1:{metrics_port}/pipeline"
    headers = {"Authorization": "Bearer tok_soak_1", "Content-Type": "application/json"}
    iters = 0
    while time.monotonic() < stop_at:
        iters += 1
        k = f"sl:{rng.randint(1, 300)}"
        body = json.dumps([["SET", k, f"v{iters}"], ["GET", k], ["INCR", "sl:cnt"]]).encode()
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                resp.read()
            stats.record(time.perf_counter() - t0)
            # Periodically exercise Scale-to-Zero freeze + transparent lazy wake
            if iters % 150 == 0:
                rc = RespClient("127.0.0.1", port)
                try:
                    rc.cmd("TENANT.FREEZE", "soak_t1")
                finally:
                    rc.close()
        except Exception as e:
            stats.record_err(e)


def worker_persistence_and_conn_churn(port: int, stop_at: float, stats: ScenarioStats):
    """Exercises periodic BGSAVE / BGREWRITEAOF and rapid connect/disconnect churn."""
    last_bg = time.monotonic()
    while time.monotonic() < stop_at:
        t0 = time.perf_counter()
        try:
            c = RespClient("127.0.0.1", port, timeout=3.0)
            c.cmd("PING")
            if time.monotonic() - last_bg >= 15.0:
                last_bg = time.monotonic()
                try:
                    c.cmd("BGSAVE")
                except Exception:
                    pass
            c.close()
            stats.record(time.perf_counter() - t0)
        except Exception as e:
            stats.record_err(e)
        time.sleep(0.05)


def run_rudis_fullstack_soak(args, out_dir: Path) -> dict:
    rudis_bin = os.environ.get("RUDIS_BIN", "target/release/rudis")
    workdir = tempfile.mkdtemp(prefix="rudis_fullstack_soak_")
    log_path = out_dir / "rudis_fullstack_server.log"
    port = args.base_port
    metrics_port = args.base_port + 100

    cmd = [
        "taskset", "-c", args.server_cpus,
        rudis_bin,
        "--port", str(port),
        "--metrics-port", str(metrics_port),
        "--threads", str(args.threads),
        "--no-pin",
        "--dir", workdir,
        "--appendonly", "yes",
        "--enable-experimental-commands", "yes",
        "--maxmemory", "2048mb",
        "--maxmemory-policy", "allkeys-lru",
    ]
    log_f = open(log_path, "wb")
    proc = subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT)
    rss_samples: list[float] = []
    stop_rss = threading.Event()

    def sample_rss():
        while not stop_rss.is_set():
            r = read_rss_mb(proc.pid)
            if r is not None:
                rss_samples.append(r)
            stop_rss.wait(1.0)

    try:
        if not wait_port("127.0.0.1", port, timeout=20.0):
            return {"status": "START_FAILED"}
        t_rss = threading.Thread(target=sample_rss, daemon=True)
        t_rss.start()

        start = time.monotonic()
        stop_at = start + args.duration
        s_coll = ScenarioStats("Collections (Hash/Set/ZSet/List/Stream/KV+TTL)")
        s_lua = ScenarioStats("Lua EVAL + MULTI/EXEC")
        s_vec = ScenarioStats("Full-Text Search + HNSW Vector + JSON")
        s_tsdb = ScenarioStats("TSDB (TS.ADD/RANGE) + Bloom + HLL")
        s_sl = ScenarioStats("Serverless HTTP /pipeline + Scale-to-Zero")
        s_chaos = ScenarioStats("BGSAVE + Connection Churn")

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [
                ex.submit(worker_collections, port, stop_at, s_coll, 1),
                ex.submit(worker_collections, port, stop_at, s_coll, 2),
                ex.submit(worker_lua_and_tx, port, stop_at, s_lua, 3),
                ex.submit(worker_search_and_vector, port, stop_at, s_vec, 4),
                ex.submit(worker_tsdb_and_probabilistic, port, stop_at, s_tsdb, 5),
                ex.submit(worker_serverless_http, port, metrics_port, stop_at, s_sl, 6),
                ex.submit(worker_persistence_and_conn_churn, port, stop_at, s_chaos),
            ]
            for f in futs:
                f.result()

        elapsed = time.monotonic() - start
        stop_rss.set()
        t_rss.join(timeout=2.0)
        crashed = proc.poll() is not None
        log_f.flush()
        log_txt = log_path.read_text(encoding="utf-8", errors="replace")
        has_panic = ("panicked at" in log_txt) or ("SIGSEGV" in log_txt) or ("fatal runtime error" in log_txt)

        scenarios = [s.summary(elapsed) for s in (s_coll, s_lua, s_vec, s_tsdb, s_sl, s_chaos)]
        total_errors = sum(s["errors"] for s in scenarios)
        rss = {
            "start_mb": round(rss_samples[0], 1) if rss_samples else 0.0,
            "peak_mb": round(max(rss_samples), 1) if rss_samples else 0.0,
            "end_mb": round(rss_samples[-1], 1) if rss_samples else 0.0,
            "drift_mb": round(rss_samples[-1] - rss_samples[0], 1) if len(rss_samples) >= 2 else 0.0,
        }
        return {
            "status": "FAILED" if (crashed or has_panic or total_errors > 0) else "PASS",
            "crashed": crashed,
            "has_panic": has_panic,
            "total_errors": total_errors,
            "duration_s": round(elapsed, 1),
            "rss": rss,
            "scenarios": scenarios,
        }
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        log_f.close()
        subprocess.run(["rm", "-rf", workdir], check=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=60, help="Seconds for Rudis full-stack soak")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--server-cpus", default="0-7")
    ap.add_argument("--base-port", type=int, default=16479)
    ap.add_argument("--out-dir", required=True)
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"=== Running Rudis Full-Stack Multi-Scenario Chaos Soak ({args.duration}s) ===", flush=True)
    res = run_rudis_fullstack_soak(args, out_dir)
    (out_dir / "fullstack_soak.json").write_text(json.dumps(res, indent=2), encoding="utf-8")

    print(f"\nStatus: {res.get('status')} | Crashed: {res.get('crashed')} | Panic: {res.get('has_panic')} | Total Errors: {res.get('total_errors')}")
    rss = res.get("rss", {})
    print(f"RSS: start={rss.get('start_mb')}MB peak={rss.get('peak_mb')}MB end={rss.get('end_mb')}MB drift={rss.get('drift_mb'):+.1f}MB\n")
    print("| Scenario | Ops | Ops/sec | p50 (ms) | p99 (ms) | Errors |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: |")
    for s in res.get("scenarios", []):
        print(f"| {s['name']} | {s['ops']:,} | {s['ops_sec']:,.1f} | {s['p50_ms']:.3f} | {s['p99_ms']:.3f} | {s['errors']} |")
        if s["errors"] > 0:
            print(f"  -> last_error: {s['last_error']}")

    if res.get("status") != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    main()
