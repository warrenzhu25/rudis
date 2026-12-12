#!/usr/bin/env python3
"""
Multi-phase comparative soak test harness: Rudis vs Dragonfly vs Valkey.

Measures sustained throughput, p50/p99/p99.9 tail latency, RSS stability / leak
behavior, eviction smoothness, and zero-error reliability across 4 realistic
sustained workloads:
  1. mixed_ttl   - 1:4 SET:GET, 256B-4KB payloads, active TTL churn (5-30s)
  2. pipeline16  - 1:1 SET:GET, Pipeline 16, 64 concurrent clients
  3. hotkey_skew - 1:9 SET:GET, narrow keyspace (1..100), Gaussian skew
  4. bigval_lru  - 4KB-16KB payloads under 512MB maxmemory eviction pressure

Usage:
  RUDIS_BIN=target/release/rudis \
  DRAGONFLY_BIN=/path/to/dragonfly \
  VALKEY_BIN=/path/to/valkey-server \
  MEMTIER_BIN=/path/to/memtier_benchmark \
  python3 scripts/soak_vs_dragonfly_valkey.py --duration-per-phase 30 --out-dir /tmp/soak_out
"""

import argparse
import json
import os
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path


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
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) / 1024.0
    except OSError:
        return None
    return None


class RssSampler:
    def __init__(self, pid: int, interval: float = 1.0):
        self.pid = pid
        self.interval = interval
        self.samples: list[float] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            rss = read_rss_mb(self.pid)
            if rss is not None:
                self.samples.append(rss)
            self._stop.wait(self.interval)

    def stop(self) -> dict:
        self._stop.set()
        self._thread.join(timeout=2.0)
        if not self.samples:
            return {"start_mb": 0.0, "peak_mb": 0.0, "end_mb": 0.0, "drift_mb": 0.0}
        return {
            "start_mb": round(self.samples[0], 1),
            "peak_mb": round(max(self.samples), 1),
            "end_mb": round(self.samples[-1], 1),
            "drift_mb": round(self.samples[-1] - self.samples[0], 1),
        }


def build_engines(args) -> list[dict]:
    server_cpus = args.server_cpus
    threads = str(args.threads)
    rudis_bin = os.environ.get("RUDIS_BIN", "target/release/rudis")
    dragonfly_bin = os.environ.get("DRAGONFLY_BIN", "dragonfly")
    valkey_bin = os.environ.get("VALKEY_BIN", "valkey-server")

    all_engines = [
        {
            "id": "rudis",
            "name": "Rudis",
            "bin": rudis_bin,
            "port": args.base_port,
            "cmd_fn": lambda port, workdir, maxmem_mb: [
                "taskset", "-c", server_cpus,
                rudis_bin,
                "--port", str(port),
                "--threads", threads,
                "--no-pin",
                "--dir", workdir,
                "--save", "",
                "--appendonly", "no",
                "--maxmemory", f"{maxmem_mb}mb",
                "--maxmemory-policy", "allkeys-lru",
            ],
        },
        {
            "id": "dragonfly",
            "name": "Dragonfly",
            "bin": dragonfly_bin,
            "port": args.base_port + 1,
            "cmd_fn": lambda port, workdir, maxmem_mb: [
                "taskset", "-c", server_cpus,
                dragonfly_bin,
                "--port", str(port),
                f"--proactor_threads={threads}",
                "--cache_mode=true",
                f"--maxmemory={maxmem_mb}mb",
                "--dbfilename=",
                f"--dir={workdir}",
                "--logtostderr",
            ],
        },
        {
            "id": "valkey",
            "name": "Valkey",
            "bin": valkey_bin,
            "port": args.base_port + 2,
            "cmd_fn": lambda port, workdir, maxmem_mb: [
                "taskset", "-c", server_cpus,
                valkey_bin,
                "--port", str(port),
                "--io-threads", threads,
                "--io-threads-do-reads", "yes",
                "--protected-mode", "no",
                "--dir", workdir,
                "--save", "",
                "--appendonly", "no",
                "--maxmemory", f"{maxmem_mb}mb",
                "--maxmemory-policy", "allkeys-lru",
            ],
        },
    ]

    selected = set(args.engines.split(",")) if args.engines else {"rudis", "dragonfly", "valkey"}
    return [e for e in all_engines if e["id"] in selected]


def build_phases(duration: int) -> list[dict]:
    return [
        {
            "id": "mixed_ttl",
            "name": "1. Mixed KV + TTL Churn (1:4, 256B-4KB, P4)",
            "maxmem_mb": 1024,
            "memtier_args": [
                "--ratio=1:4",
                "--pipeline=4",
                "--data-size-range=256-4096",
                "--expiry-range=5-30",
                "--key-minimum=1",
                "--key-maximum=200000",
                "--key-pattern=R:R",
                f"--test-time={duration}",
            ],
        },
        {
            "id": "pipeline16",
            "name": "2. High-Throughput Pipeline 16 (1:1, 512B)",
            "maxmem_mb": 1024,
            "memtier_args": [
                "--ratio=1:1",
                "--pipeline=16",
                "--data-size=512",
                "--key-minimum=1",
                "--key-maximum=200000",
                "--key-pattern=R:R",
                f"--test-time={duration}",
            ],
        },
        {
            "id": "hotkey_skew",
            "name": "3. Hot-Key Skew (1:9, 100 keys Gaussian, P4)",
            "maxmem_mb": 1024,
            "memtier_args": [
                "--ratio=1:9",
                "--pipeline=4",
                "--data-size=256",
                "--key-minimum=1",
                "--key-maximum=100",
                "--key-pattern=G:G",
                "--key-stddev=10",
                f"--test-time={duration}",
            ],
        },
        {
            "id": "bigval_lru",
            "name": "4. Big-Value Eviction Pressure (4-16KB, 256MB cap)",
            "maxmem_mb": 256,
            "memtier_args": [
                "--ratio=1:2",
                "--pipeline=4",
                "--data-size-range=4096-16384",
                "--key-minimum=1",
                "--key-maximum=100000",
                "--key-pattern=R:R",
                f"--test-time={duration}",
            ],
        },
    ]


def parse_memtier_json(json_path: Path) -> dict:
    data = json.loads(json_path.read_text(encoding="utf-8"))
    totals = data["ALL STATS"]["Totals"]
    pct = totals.get("Percentile Latencies", {})
    return {
        "ops_sec": round(float(totals.get("Ops/sec", 0.0)), 1),
        "p50_ms": round(float(pct.get("p50.00", totals.get("Latency", 0.0))), 3),
        "p99_ms": round(float(pct.get("p99.00", 0.0)), 3),
        "p999_ms": round(float(pct.get("p99.90", 0.0)), 3),
        "count": int(totals.get("Count", 0)),
    }


def run_phase(engine: dict, phase: dict, args, out_dir: Path) -> dict:
    memtier_bin = os.environ.get("MEMTIER_BIN", "memtier_benchmark")
    workdir = tempfile.mkdtemp(prefix=f"soak_{engine['id']}_{phase['id']}_")
    srv_log_path = out_dir / f"{engine['id']}_{phase['id']}_server.log"
    mt_json_path = out_dir / f"{engine['id']}_{phase['id']}_memtier.json"
    srv_cmd = engine["cmd_fn"](engine["port"], workdir, phase["maxmem_mb"])

    srv_log = open(srv_log_path, "wb")
    proc = subprocess.Popen(srv_cmd, stdout=srv_log, stderr=subprocess.STDOUT)
    try:
        if not wait_port("127.0.0.1", engine["port"], timeout=20.0):
            return {"status": "START_FAILED", "ops_sec": 0.0}

        # Brief warmup before RSS sampling
        sampler = RssSampler(proc.pid, interval=1.0)
        sampler.start()

        mt_cmd = [
            "taskset", "-c", args.client_cpus,
            memtier_bin,
            "-s", "127.0.0.1",
            "-p", str(engine["port"]),
            "-t", str(args.client_threads),
            "-c", str(args.client_conns),
            "--hide-histogram",
            f"--json-out-file={mt_json_path}",
            "--out-file=/dev/null",
        ] + phase["memtier_args"]

        mt = subprocess.run(mt_cmd, capture_output=True, text=True)
        rss = sampler.stop()
        crashed = proc.poll() is not None

        if mt.returncode != 0 or not mt_json_path.exists():
            return {
                "status": "CRASHED" if crashed else "MEMTIER_ERR",
                "stderr": mt.stderr[-400:],
                "rss": rss,
                "ops_sec": 0.0,
            }

        stats = parse_memtier_json(mt_json_path)
        stats["rss"] = rss
        stats["status"] = "CRASHED" if crashed else "OK"
        return stats
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5.0)
        srv_log.close()
        subprocess.run(["rm", "-rf", workdir], check=False)


def format_markdown_report(results: dict, phases: list[dict], engines: list[dict], duration: int) -> str:
    lines = [
        f"# Rudis vs Dragonfly vs Valkey Comparative Soak Report ({duration}s / phase)\n",
        f"Server CPUs: pinned 8 threads | Client CPUs: isolated 8 threads\n",
    ]
    for phase in phases:
        lines.append(f"\n## {phase['name']}\n")
        lines.append("| Engine | Status | Ops/sec | p50 (ms) | p99 (ms) | p99.9 (ms) | Peak RSS (MB) | End RSS (MB) | RSS Drift (MB) |")
        lines.append("| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for eng in engines:
            r = results[phase["id"]][eng["id"]]
            rss = r.get("rss", {})
            lines.append(
                f"| **{eng['name']}** | {r.get('status')} | {r.get('ops_sec', 0):,.1f} | "
                f"{r.get('p50_ms', 0):.3f} | {r.get('p99_ms', 0):.3f} | {r.get('p999_ms', 0):.3f} | "
                f"{rss.get('peak_mb', 0):.1f} | {rss.get('end_mb', 0):.1f} | {rss.get('drift_mb', 0):+.1f} |"
            )
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration-per-phase", type=int, default=30)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--server-cpus", default="0-7")
    ap.add_argument("--client-cpus", default="8-15")
    ap.add_argument("--client-threads", type=int, default=8)
    ap.add_argument("--client-conns", type=int, default=8)
    ap.add_argument("--base-port", type=int, default=16379)
    ap.add_argument("--engines", default="rudis,dragonfly,valkey")
    ap.add_argument("--out-dir", required=True)
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    engines = build_engines(args)
    phases = build_phases(args.duration_per_phase)

    results: dict[str, dict[str, dict]] = {}
    for phase in phases:
        results[phase["id"]] = {}
        print(f"\n=== {phase['name']} ===", flush=True)
        for eng in engines:
            print(f"  -> Running {eng['name']} for {args.duration_per_phase}s...", flush=True)
            res = run_phase(eng, phase, args, out_dir)
            results[phase["id"]][eng["id"]] = res
            rss = res.get("rss", {})
            print(
                f"     {eng['name']:10s}: {res.get('status'):4s} | "
                f"{res.get('ops_sec', 0):10,.1f} ops/s | "
                f"p50={res.get('p50_ms', 0):.3f}ms p99={res.get('p99_ms', 0):.3f}ms p99.9={res.get('p999_ms', 0):.3f}ms | "
                f"RSS peak={rss.get('peak_mb', 0):.1f}MB drift={rss.get('drift_mb', 0):+.1f}MB",
                flush=True,
            )
            time.sleep(1.5)

    (out_dir / "soak_results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    md = format_markdown_report(results, phases, engines, args.duration_per_phase)
    (out_dir / "soak_report.md").write_text(md, encoding="utf-8")
    print("\n" + md, flush=True)


if __name__ == "__main__":
    main()
