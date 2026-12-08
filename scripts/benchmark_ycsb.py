#!/usr/bin/env python3
"""Industry-standard YCSB Benchmark (Workloads A, B, C, D, F — Zipfian 0.99).

Uses upstream PingCAP `go-ycsb` (`redis` backend) with identical parameters across
Rudis, Valkey, Redis 8, and Dragonfly.

Environment variables:
  GO_YCSB_BIN   Path to `go-ycsb` binary (or found in PATH)
  RUDIS_BIN     Path to `rudis` binary
  VALKEY_BIN    Path to `valkey-server` binary
  REDIS_BIN     Path to `redis-server` binary
  DRAGONFLY_BIN Path to `dragonfly` binary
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

# Standard YCSB core workloads (Cooper et al., SoCC 2010)
YCSB_WORKLOADS = [
    {
        "name": "workloada",
        "label": "Workload A (50% Read / 50% Update, Zipfian)",
        "props": {
            "readproportion": "0.5",
            "updateproportion": "0.5",
            "scanproportion": "0",
            "insertproportion": "0",
            "readmodifywriteproportion": "0",
            "requestdistribution": "zipfian",
        },
    },
    {
        "name": "workloadb",
        "label": "Workload B (95% Read / 5% Update, Zipfian)",
        "props": {
            "readproportion": "0.95",
            "updateproportion": "0.05",
            "scanproportion": "0",
            "insertproportion": "0",
            "readmodifywriteproportion": "0",
            "requestdistribution": "zipfian",
        },
    },
    {
        "name": "workloadc",
        "label": "Workload C (100% Read, Zipfian)",
        "props": {
            "readproportion": "1.0",
            "updateproportion": "0",
            "scanproportion": "0",
            "insertproportion": "0",
            "readmodifywriteproportion": "0",
            "requestdistribution": "zipfian",
        },
    },
    {
        "name": "workloadd",
        "label": "Workload D (95% Read / 5% Insert, Latest)",
        "props": {
            "readproportion": "0.95",
            "updateproportion": "0",
            "scanproportion": "0",
            "insertproportion": "0.05",
            "readmodifywriteproportion": "0",
            "requestdistribution": "latest",
        },
    },
    {
        "name": "workloadf",
        "label": "Workload F (50% Read / 50% Read-Modify-Write, Zipfian)",
        "props": {
            "readproportion": "0.5",
            "updateproportion": "0",
            "scanproportion": "0",
            "insertproportion": "0",
            "readmodifywriteproportion": "0.5",
            "requestdistribution": "zipfian",
        },
    },
]

LINE_RE = re.compile(
    r"^(?P<op>READ|UPDATE|INSERT|READ_MODIFY_WRITE|TOTAL)\s+-\s+"
    r"Takes\(s\):\s*(?P<takes>[0-9.]+),\s*"
    r"Count:\s*(?P<count>\d+),\s*"
    r"OPS:\s*(?P<ops>[0-9.]+),\s*"
    r"Avg\(us\):\s*(?P<avg>[0-9.]+),\s*"
    r"Min\(us\):\s*(?P<min>[0-9.]+),\s*"
    r"Max\(us\):\s*(?P<max>[0-9.]+),\s*"
    r"50th\(us\):\s*(?P<p50>[0-9.]+),\s*"
    r"90th\(us\):\s*(?P<p90>[0-9.]+),\s*"
    r"95th\(us\):\s*(?P<p95>[0-9.]+),\s*"
    r"99th\(us\):\s*(?P<p99>[0-9.]+),\s*"
    r"99\.9th\(us\):\s*(?P<p999>[0-9.]+)"
)
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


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


def start_engine(engine: str, binary: str, port: int, threads: int, cpus: str | None, tmpdir: str) -> subprocess.Popen:
    if engine == "rudis":
        cmd = [binary, "--port", str(port), "--threads", str(threads), "--aof", "false", "--protected-mode", "no", "--no-pin"]
    elif engine in ("valkey", "redis"):
        cmd = [binary, "--port", str(port), "--io-threads", str(threads), "--save", "", "--appendonly", "no", "--protected-mode", "no", "--dir", tmpdir]
    elif engine == "dragonfly":
        cmd = [binary, f"--port={port}", f"--proactor_threads={threads}", "--dbfilename=", "--bind=127.0.0.1", f"--dir={tmpdir}"]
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


def parse_ycsb_output(stdout: str) -> dict:
    """Parse the final summary block printed by go-ycsb."""
    ops: dict[str, dict] = {}
    for line in stdout.splitlines():
        m = LINE_RE.match(line.strip())
        if m:
            op = m.group("op")
            ops[op] = {
                "takes_s": float(m.group("takes")),
                "count": int(m.group("count")),
                "ops_sec": round(float(m.group("ops")), 1),
                "avg_us": round(float(m.group("avg")), 1),
                "p50_us": round(float(m.group("p50")), 1),
                "p95_us": round(float(m.group("p95")), 1),
                "p99_us": round(float(m.group("p99")), 1),
                "p999_us": round(float(m.group("p999")), 1),
            }
    return ops


def run_go_ycsb(
    go_ycsb_bin: str,
    phase: str,
    port: int,
    prop_file: str,
    threads: int,
    record_count: int,
    op_count: int,
    client_cpus: str | None,
) -> dict:
    cmd = [
        go_ycsb_bin,
        phase,
        "redis",
        "-P",
        prop_file,
        "-p",
        f"redis.addr=127.0.0.1:{port}",
        "-p",
        "redis.datatype=hash",
        "-p",
        f"threadcount={threads}",
        "-p",
        f"recordcount={record_count}",
        "-p",
        f"operationcount={op_count}",
        "-p",
        "fieldcount=10",
        "-p",
        "fieldlength=100",
    ]
    proc = subprocess.run(wrap_taskset(cmd, client_cpus), capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        print(f"  [!] go-ycsb {phase} failed (rc={proc.returncode}): {proc.stderr[-400:]}", file=sys.stderr)
        return {}
    return parse_ycsb_output(proc.stdout)


def main() -> int:
    parser = argparse.ArgumentParser(description="Standard YCSB (go-ycsb) benchmark")
    parser.add_argument("--engines", default="rudis,valkey,redis,dragonfly")
    parser.add_argument("--threads", type=int, default=8, help="Server threads")
    parser.add_argument("--client-threads", type=int, default=32, help="go-ycsb client goroutines")
    parser.add_argument("--record-count", type=int, default=100_000)
    parser.add_argument("--operation-count", type=int, default=300_000)
    parser.add_argument("--port", type=int, default=6395)
    parser.add_argument("--server-cpus", default="8-15")
    parser.add_argument("--client-cpus", default="0-7")
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "docs/benchmarks/results/ycsb_results.json"),
    )
    args = parser.parse_args()

    go_ycsb = resolve_bin("GO_YCSB_BIN", ["go-ycsb"])
    if not go_ycsb:
        print("ERROR: go-ycsb not found in PATH or GO_YCSB_BIN.", file=sys.stderr)
        return 1

    bin_map = {
        "rudis": resolve_bin("RUDIS_BIN", [str(REPO_ROOT / "target/release/rudis"), "rudis"]),
        "valkey": resolve_bin("VALKEY_BIN", ["valkey-server"]),
        "redis": resolve_bin("REDIS_BIN", ["redis-server"]),
        "dragonfly": resolve_bin("DRAGONFLY_BIN", ["dragonfly"]),
    }

    requested = [e.strip().lower() for e in args.engines.split(",") if e.strip()]
    results = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "host": {
            "os": platform.platform(),
            "server_threads": args.threads,
            "client_threads": args.client_threads,
            "record_count": args.record_count,
            "operation_count": args.operation_count,
            "field_count": 10,
            "field_length": 100,
            "server_cpus": args.server_cpus,
            "client_cpus": args.client_cpus,
        },
        "workloads": [w["name"] for w in YCSB_WORKLOADS],
        "engines": {},
    }

    for eng in requested:
        binary = bin_map.get(eng)
        if not binary:
            print(f"[skip] {eng}: binary not found")
            continue
        ver = get_version(binary)
        print(f"\n=== YCSB (go-ycsb): {eng} ({ver}) ===")
        eng_res: dict[str, dict] = {}

        with tempfile.TemporaryDirectory(prefix=f"rudis-ycsb-{eng}-") as tmpdir:
            proc = start_engine(eng, binary, args.port, args.threads, args.server_cpus, tmpdir)
            try:
                if not wait_ping(args.port):
                    print(f"  [!] {eng} did not respond to PING")
                    continue

                # Load phase once (100K 10-field x 100B records = ~100 MB)
                base_prop = os.path.join(tmpdir, "load.properties")
                with open(base_prop, "w", encoding="utf-8") as f:
                    f.write("workload=core\n")
                print(f"  [load] inserting {args.record_count:,} records (10 fields x 100 B)...")
                load_stats = run_go_ycsb(
                    go_ycsb,
                    "load",
                    args.port,
                    base_prop,
                    args.client_threads,
                    args.record_count,
                    args.operation_count,
                    args.client_cpus,
                )
                eng_res["load"] = load_stats
                if "TOTAL" in load_stats:
                    print(
                        f"    -> LOAD: {load_stats['TOTAL']['ops_sec']:,.0f} ops/s | "
                        f"p99={load_stats['TOTAL']['p99_us']:.0f} us"
                    )

                for wl in YCSB_WORKLOADS:
                    prop_path = os.path.join(tmpdir, f"{wl['name']}.properties")
                    with open(prop_path, "w", encoding="utf-8") as f:
                        f.write("workload=core\n")
                        for k, v in wl["props"].items():
                            f.write(f"{k}={v}\n")
                    print(f"  [{wl['name']}] running {wl['label']} ({args.operation_count:,} ops)...")
                    run_stats = run_go_ycsb(
                        go_ycsb,
                        "run",
                        args.port,
                        prop_path,
                        args.client_threads,
                        args.record_count,
                        args.operation_count,
                        args.client_cpus,
                    )
                    eng_res[wl["name"]] = run_stats
                    tot = run_stats.get("TOTAL")
                    if tot:
                        print(
                            f"    -> TOTAL: {tot['ops_sec']:,.0f} ops/s | "
                            f"avg={tot['avg_us']:.0f} us | p99={tot['p99_us']:.0f} us"
                        )
            finally:
                stop_engine(proc)

        results["engines"][eng] = {
            "version": ver,
            "workloads": eng_res,
        }

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\nSaved raw YCSB results to {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
