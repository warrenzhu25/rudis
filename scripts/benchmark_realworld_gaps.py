#!/usr/bin/env python3
"""Real-World Production Benchmark Scenarios — Rudis vs Valkey 9.2.0 vs Dragonfly v2.1.

Covers 5 critical real-world production scenarios missing from synthetic microbenchmarks:
  1. High connection concurrency (512 concurrent TCP connections, 1:10 256B, P=1 & P=8)
  2. Active LRU eviction under tight maxmemory (256 MB cap, 3x keyspace oversubscription)
  3. High-rate TTL churn & active expiration (1-5s random TTLs under 1:1 SET:GET)
  4. Large-value web/API cache (16 KB & 64 KB payloads, 1:10 SET:GET, P=4)
  5. Connection churn (short-lived connections reconnecting every 100 ops)

Every engine receives the exact same standard `memtier_benchmark` flags.
"""

import argparse
import datetime
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


SCENARIOS = [
    {
        "name": "high_conn_512_p1",
        "label": "512 Conns, 1:10 SET:GET (256 B, P=1)",
        "maxmemory": None,
        "threads": 8,
        "clients": 64,  # 8 * 64 = 512 conns
        "args": ["--ratio=1:10", "--data-size=256", "--pipeline=1", "--key-minimum=1", "--key-maximum=200000", "--key-pattern=R:R"],
        "prefill": (200_000, 256),
    },
    {
        "name": "high_conn_512_p8",
        "label": "512 Conns, 1:10 SET:GET (256 B, P=8)",
        "maxmemory": None,
        "threads": 8,
        "clients": 64,  # 512 conns
        "args": ["--ratio=1:10", "--data-size=256", "--pipeline=8", "--key-minimum=1", "--key-maximum=200000", "--key-pattern=R:R"],
        "prefill": (200_000, 256),
    },
    {
        "name": "active_lru_eviction_256mb",
        "label": "Active LRU Eviction (maxmemory 256MB, 1:1, 4KB, P=8)",
        "maxmemory": "256mb",
        "threads": 8,
        "clients": 8,
        "args": ["--ratio=1:1", "--data-size=4096", "--pipeline=8", "--key-minimum=1", "--key-maximum=150000", "--key-pattern=R:R"],
        "prefill": (70_000, 4096),  # ~280 MB raw -> immediately triggers steady eviction
    },
    {
        "name": "ttl_churn_1to5s",
        "label": "TTL Churn (1-5s expiry, 1:1 SET:GET, 256 B, P=8)",
        "maxmemory": None,
        "threads": 8,
        "clients": 8,
        "args": ["--ratio=1:1", "--data-size=256", "--pipeline=8", "--expiry-range=1-5", "--key-minimum=1", "--key-maximum=200000", "--key-pattern=R:R"],
        "prefill": None,
    },
    {
        "name": "large_value_16kb_1to10",
        "label": "Large Payload 16 KB (1:10 SET:GET, P=4)",
        "maxmemory": None,
        "threads": 8,
        "clients": 8,
        "args": ["--ratio=1:10", "--data-size=16384", "--pipeline=4", "--key-minimum=1", "--key-maximum=20000", "--key-pattern=R:R"],
        "prefill": (20_000, 16384),
    },
    {
        "name": "large_value_64kb_1to10",
        "label": "Large Payload 64 KB (1:10 SET:GET, P=2)",
        "maxmemory": None,
        "threads": 8,
        "clients": 8,
        "args": ["--ratio=1:10", "--data-size=65536", "--pipeline=2", "--key-minimum=1", "--key-maximum=5000", "--key-pattern=R:R"],
        "prefill": (5_000, 65536),
    },
    {
        "name": "conn_churn_reconnect_100",
        "label": "Connection Churn (reconnect every 100 ops, 64c, P=1)",
        "maxmemory": None,
        "threads": 8,
        "clients": 8,
        "args": ["--ratio=1:10", "--data-size=256", "--pipeline=1", "--reconnect-interval=100", "--key-minimum=1", "--key-maximum=100000", "--key-pattern=R:R"],
        "prefill": (100_000, 256),
    },
]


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


def wait_ping(port: int, timeout_s: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1.0) as s:
                s.sendall(b"*1\r\n$4\r\nPING\r\n")
                if b"PONG" in s.recv(64):
                    return True
        except OSError:
            pass
        time.sleep(0.1)
    return False


def wrap_taskset(cmd: list[str], cpus: str | None) -> list[str]:
    if cpus and shutil.which("taskset"):
        return ["taskset", "-c", cpus] + cmd
    return cmd


def start_engine(engine: str, binary: str, port: int, threads: int, cpus: str | None, tmpdir: str, maxmemory: str | None) -> subprocess.Popen:
    if engine == "rudis":
        cmd = [binary, "--port", str(port), "--threads", str(threads), "--aof", "false", "--protected-mode", "no", "--no-pin"]
        if maxmemory:
            cmd += ["--maxmemory", maxmemory, "--maxmemory-policy", "allkeys-lru"]
    elif engine in ("valkey", "redis"):
        cmd = [binary, "--port", str(port), "--io-threads", str(threads), "--save", "", "--appendonly", "no", "--protected-mode", "no", "--dir", tmpdir]
        if maxmemory:
            cmd += ["--maxmemory", maxmemory, "--maxmemory-policy", "allkeys-lru"]
    elif engine == "dragonfly":
        cmd = [binary, f"--port={port}", f"--proactor_threads={threads}", "--dbfilename=", "--bind=127.0.0.1", f"--dir={tmpdir}"]
        if maxmemory:
            cmd += [f"--maxmemory={maxmemory}", "--cache_mode=true"]
    else:
        raise ValueError(engine)
    return subprocess.Popen(wrap_taskset(cmd, cpus), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=tmpdir)


def stop_engine(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def run_memtier(memtier_bin: str, port: int, threads: int, clients: int, client_cpus: str | None, extra: list[str], json_out: str | None = None) -> dict | None:
    cmd = [
        memtier_bin,
        "-s", "127.0.0.1",
        "-p", str(port),
        "--protocol=redis",
        "-t", str(threads),
        "-c", str(clients),
        "--hide-histogram",
    ] + extra
    if json_out:
        cmd += [f"--json-out-file={json_out}"]
    proc = subprocess.run(wrap_taskset(cmd, client_cpus), capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        print(f"  [!] memtier failed (rc={proc.returncode}): {proc.stderr[-300:]}", file=sys.stderr)
        return None
    if json_out and os.path.exists(json_out):
        with open(json_out, "r", encoding="utf-8") as f:
            return json.load(f)
    return None


def extract_stats(raw: dict) -> dict:
    totals = raw.get("ALL STATS", {}).get("Totals", {})
    p_lat = totals.get("Percentile Latencies", {})
    return {
        "ops_sec": round(float(totals.get("Ops/sec", 0.0)), 1),
        "kb_sec": round(float(totals.get("KB/sec", 0.0)), 1),
        "avg_ms": round(float(totals.get("Average Latency", 0.0)), 3),
        "p50_ms": round(float(p_lat.get("p50.00", totals.get("Latency", 0.0))), 3),
        "p99_ms": round(float(p_lat.get("p99.00", 0.0)), 3),
        "p999_ms": round(float(p_lat.get("p99.90", 0.0)), 3),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Real-world production benchmark scenarios")
    parser.add_argument("--engines", default="rudis,valkey,dragonfly")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--test-time", type=int, default=10)
    parser.add_argument("--port", type=int, default=6421)
    parser.add_argument("--server-cpus", default="8-15")
    parser.add_argument("--client-cpus", default="0-7")
    parser.add_argument("--output", default=str(REPO_ROOT / "docs/benchmarks/results/realworld_scenarios_results.json"))
    args = parser.parse_args()

    memtier_bin = resolve_bin("MEMTIER_BIN", ["memtier_benchmark"])
    if not memtier_bin:
        print("ERROR: memtier_benchmark not found", file=sys.stderr)
        return 1

    bin_map = {
        "rudis": resolve_bin("RUDIS_BIN", [str(REPO_ROOT / "target/release/rudis"), "rudis"]),
        "valkey": resolve_bin("VALKEY_BIN", ["valkey-server"]),
        "redis": resolve_bin("REDIS_BIN", ["redis-server"]),
        "dragonfly": resolve_bin("DRAGONFLY_BIN", ["dragonfly"]),
    }

    results = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "host": {
            "os": platform.platform(),
            "server_threads": args.threads,
            "test_time_s": args.test_time,
            "server_cpus": args.server_cpus,
            "client_cpus": args.client_cpus,
        },
        "scenarios": [{k: v for k, v in s.items() if k != "prefill"} for s in SCENARIOS],
        "engines": {},
    }

    for eng in [e.strip().lower() for e in args.engines.split(",") if e.strip()]:
        binary = bin_map.get(eng)
        if not binary:
            print(f"[skip] {eng}: binary not found")
            continue
        ver = get_version(binary)
        print(f"\n=== Real-World Scenarios: {eng} ({ver}) ===")
        eng_res = {}

        for sc in SCENARIOS:
            with tempfile.TemporaryDirectory(prefix=f"rudis-rw-{eng}-") as tmpdir:
                proc = start_engine(eng, binary, args.port, args.threads, args.server_cpus, tmpdir, sc["maxmemory"])
                try:
                    if not wait_ping(args.port):
                        print(f"  [!] {eng} failed to start for {sc['name']}")
                        continue
                    if sc["prefill"]:
                        n_keys, d_size = sc["prefill"]
                        run_memtier(
                            memtier_bin, args.port, 8, 8, args.client_cpus,
                            ["--ratio=1:0", f"--data-size={d_size}", "--pipeline=16", "--key-minimum=1", f"--key-maximum={n_keys}", "--key-pattern=P:P", "--requests=allkeys"],
                        )
                    jpath = os.path.join(tmpdir, f"{sc['name']}.json")
                    print(f"  [{sc['name']}] {sc['label']}...")
                    raw = run_memtier(
                        memtier_bin, args.port, sc["threads"], sc["clients"], args.client_cpus,
                        sc["args"] + [f"--test-time={args.test_time}"],
                        json_out=jpath,
                    )
                    if raw:
                        st = extract_stats(raw)
                        eng_res[sc["name"]] = st
                        print(
                            f"    -> {st['ops_sec']:,.0f} ops/s ({st['kb_sec']/1024:.1f} MB/s) | "
                            f"p50={st['p50_ms']:.2f} ms | p99={st['p99_ms']:.2f} ms | p99.9={st['p999_ms']:.2f} ms"
                        )
                finally:
                    stop_engine(proc)

        results["engines"][eng] = {"version": ver, "scenarios": eng_res}

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\nSaved real-world benchmark results to {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
