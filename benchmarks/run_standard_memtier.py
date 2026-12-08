#!/usr/bin/env python3
"""Turnkey, industry-standard memtier_benchmark runner for Rudis vs Valkey vs Redis 8 vs Dragonfly.

Supports two execution modes:
  --mode docker  Pulls official Docker images via benchmarks/docker-compose.yml (zero local build)
  --mode native  Uses local binaries discovered from PATH or environment variables:
                 RUDIS_BIN, VALKEY_BIN, REDIS_BIN, DRAGONFLY_BIN, MEMTIER_BIN

Every engine receives the exact same standard memtier_benchmark workload flags.
"""

import argparse
import datetime
import json
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO_ROOT / "benchmarks" / "docker-compose.yml"

WORKLOADS = [
    {
        "name": "cache_1to10_1kb_p16",
        "label": "1:10 SET:GET (1 KB, P=16, Uniform)",
        "ratio": "1:10",
        "data_size": 1024,
        "pipeline": 16,
        "key_max": 200_000,
        "extra_args": ["--key-pattern=R:R"],
        "prefill": True,
    },
    {
        "name": "cache_skewed_1to10_256b_p16",
        "label": "1:10 SET:GET (256 B, P=16, Gaussian Skew)",
        "ratio": "1:10",
        "data_size": 256,
        "pipeline": 16,
        "key_max": 200_000,
        "extra_args": ["--key-pattern=G:G", "--key-stddev=10000"],
        "prefill": True,
    },
    {
        "name": "mixed_1to1_1kb_p16",
        "label": "1:1 SET:GET (1 KB, P=16, Uniform)",
        "ratio": "1:1",
        "data_size": 1024,
        "pipeline": 16,
        "key_max": 200_000,
        "extra_args": ["--key-pattern=R:R"],
        "prefill": True,
    },
    {
        "name": "low_latency_p1_256b",
        "label": "1:10 SET:GET (256 B, P=1, Unpipelined)",
        "ratio": "1:10",
        "data_size": 256,
        "pipeline": 1,
        "key_max": 200_000,
        "extra_args": ["--key-pattern=R:R"],
        "prefill": True,
    },
    {
        "name": "set_100_64b_p16",
        "label": "100% SET (64 B, P=16, Uniform)",
        "ratio": "1:0",
        "data_size": 64,
        "pipeline": 16,
        "key_max": 500_000,
        "extra_args": ["--key-pattern=R:R"],
        "prefill": False,
    },
    {
        "name": "get_100_64b_p16",
        "label": "100% GET (64 B, P=16, Uniform)",
        "ratio": "0:1",
        "data_size": 64,
        "pipeline": 16,
        "key_max": 500_000,
        "extra_args": ["--key-pattern=R:R"],
        "prefill": True,
    },
]


def resolve_bin(env_var: str, candidates: list[str]) -> str | None:
    if os.environ.get(env_var):
        path = os.environ[env_var]
        if os.path.isfile(path) and os.access(path, os.X_OK):
            return path
        found = shutil.which(path)
        if found:
            return found
    for cand in candidates:
        if os.path.isfile(cand) and os.access(cand, os.X_OK):
            return cand
        found = shutil.which(cand)
        if found:
            return found
    return None


def get_version_string(binary: str, flag: str = "--version") -> str:
    try:
        out = subprocess.check_output(
            [binary, flag], stderr=subprocess.STDOUT, text=True, timeout=5
        )
        return out.strip().splitlines()[0]
    except Exception:
        return "unknown"


def wait_for_ping(host: str, port: int, timeout_s: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0) as sock:
                sock.sendall(b"*1\r\n$4\r\nPING\r\n")
                resp = sock.recv(64)
                if b"PONG" in resp:
                    return True
        except OSError:
            pass
        time.sleep(0.15)
    return False


def send_flushall(host: str, port: int) -> None:
    try:
        with socket.create_connection((host, port), timeout=5.0) as sock:
            sock.sendall(b"*1\r\n$8\r\nFLUSHALL\r\n")
            sock.recv(64)
    except OSError:
        pass


def wrap_taskset(cmd: list[str], cpus: str | None) -> list[str]:
    if cpus and shutil.which("taskset"):
        return ["taskset", "-c", cpus] + cmd
    return cmd


def start_native_engine(
    engine: str,
    binary: str,
    port: int,
    threads: int,
    server_cpus: str | None,
    tmpdir: str,
) -> subprocess.Popen:
    if engine == "rudis":
        cmd = [
            binary,
            "--port",
            str(port),
            "--threads",
            str(threads),
            "--aof",
            "false",
            "--protected-mode",
            "no",
            "--no-pin",
        ]
    elif engine in ("valkey", "redis"):
        cmd = [
            binary,
            "--port",
            str(port),
            "--io-threads",
            str(threads),
            "--save",
            "",
            "--appendonly",
            "no",
            "--protected-mode",
            "no",
            "--dir",
            tmpdir,
        ]
    elif engine == "dragonfly":
        cmd = [
            binary,
            f"--port={port}",
            f"--proactor_threads={threads}",
            "--dbfilename=",
            "--bind=127.0.0.1",
            f"--dir={tmpdir}",
        ]
    else:
        raise ValueError(f"Unknown engine: {engine}")

    full_cmd = wrap_taskset(cmd, server_cpus)
    return subprocess.Popen(
        full_cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        cwd=tmpdir,
    )


def stop_native_engine(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def run_memtier(
    mode: str,
    memtier_bin: str | None,
    port: int,
    client_threads: int,
    clients_per_thread: int,
    client_cpus: str | None,
    args: list[str],
    json_out_path: str | None = None,
) -> dict | None:
    base_args = [
        "-s",
        "127.0.0.1",
        "-p",
        str(port),
        "--protocol=redis",
        "-t",
        str(client_threads),
        "-c",
        str(clients_per_thread),
        "--hide-histogram",
    ] + args

    if mode == "docker":
        docker_cmd = [
            "docker",
            "compose",
            "-f",
            str(COMPOSE_FILE),
            "run",
            "--rm",
        ]
        if json_out_path:
            out_dir = str(Path(json_out_path).parent)
            out_name = Path(json_out_path).name
            docker_cmd += ["-v", f"{out_dir}:/out"]
            base_args += [f"--json-out-file=/out/{out_name}"]
        cmd = docker_cmd + ["memtier"] + base_args
    else:
        assert memtier_bin is not None
        if json_out_path:
            base_args += [f"--json-out-file={json_out_path}"]
        cmd = wrap_taskset([memtier_bin] + base_args, client_cpus)

    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        print(f"  [!] memtier failed (rc={proc.returncode}): {proc.stderr[-400:]}", file=sys.stderr)
        return None
    if json_out_path and os.path.exists(json_out_path):
        with open(json_out_path, "r", encoding="utf-8") as f:
            return json.load(f)
    return None


def extract_stats(raw: dict) -> dict:
    totals = raw.get("ALL STATS", {}).get("Totals", {})
    p_lat = totals.get("Percentile Latencies", {})
    return {
        "ops_sec": round(float(totals.get("Ops/sec", 0.0)), 2),
        "hits_sec": round(float(totals.get("Hits/sec", 0.0)), 2),
        "misses_sec": round(float(totals.get("Misses/sec", 0.0)), 2),
        "kb_sec": round(float(totals.get("KB/sec", 0.0)), 2),
        "avg_ms": round(float(totals.get("Average Latency", 0.0)), 3),
        "p50_ms": round(float(p_lat.get("p50.00", totals.get("Latency", 0.0))), 3),
        "p99_ms": round(float(p_lat.get("p99.00", 0.0)), 3),
        "p999_ms": round(float(p_lat.get("p99.90", 0.0)), 3),
    }


def print_markdown_summary(results: dict) -> None:
    engines = list(results["engines"].keys())
    if not engines:
        return
    print("\n## Standard memtier_benchmark Summary (Ops/sec | p99 ms)\n")
    header = "| Workload | " + " | ".join(e.capitalize() for e in engines) + " |"
    sep = "| :--- | " + " | ".join("---:" for _ in engines) + " |"
    print(header)
    print(sep)
    for wl in WORKLOADS:
        row = [wl["label"]]
        for eng in engines:
            cell = results["engines"][eng]["workloads"].get(wl["name"])
            if cell:
                row.append(f"**{cell['ops_sec']:,.0f}** ({cell['p99_ms']:.2f} ms)")
            else:
                row.append("n/a")
        print("| " + " | ".join(row) + " |")


def main() -> int:
    parser = argparse.ArgumentParser(description="Standard memtier_benchmark multi-engine suite")
    parser.add_argument("--mode", choices=["docker", "native"], default="native")
    parser.add_argument("--engines", default="rudis,valkey,redis,dragonfly")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--client-threads", type=int, default=8)
    parser.add_argument("--clients-per-thread", type=int, default=8)
    parser.add_argument("--test-time", type=int, default=15)
    parser.add_argument("--port", type=int, default=6391)
    parser.add_argument("--server-cpus", default=None, help="e.g. 8-15 for taskset")
    parser.add_argument("--client-cpus", default=None, help="e.g. 0-7 for taskset")
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "docs/benchmarks/results/standard_memtier_results.json"),
    )
    args = parser.parse_args()

    requested_engines = [e.strip().lower() for e in args.engines.split(",") if e.strip()]

    memtier_bin = None
    memtier_version = "docker:redislabs/memtier_benchmark"
    if args.mode == "native":
        memtier_bin = resolve_bin("MEMTIER_BIN", ["memtier_benchmark"])
        if not memtier_bin:
            print("ERROR: memtier_benchmark not found in PATH or MEMTIER_BIN.", file=sys.stderr)
            return 1
        memtier_version = get_version_string(memtier_bin)

    bin_map = {
        "rudis": resolve_bin("RUDIS_BIN", [str(REPO_ROOT / "target/release/rudis"), "rudis"]),
        "valkey": resolve_bin("VALKEY_BIN", ["valkey-server"]),
        "redis": resolve_bin("REDIS_BIN", ["redis-server"]),
        "dragonfly": resolve_bin("DRAGONFLY_BIN", ["dragonfly"]),
    }

    output_data = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "mode": args.mode,
        "host": {
            "os": platform.platform(),
            "cpu_count": os.cpu_count(),
            "server_threads": args.threads,
            "client_threads": args.client_threads,
            "clients_per_thread": args.clients_per_thread,
            "test_time_s": args.test_time,
            "server_cpus": args.server_cpus,
            "client_cpus": args.client_cpus,
            "memtier_version": memtier_version,
        },
        "workloads": WORKLOADS,
        "engines": {},
    }

    for engine in requested_engines:
        if args.mode == "native":
            binary = bin_map.get(engine)
            if not binary:
                print(f"[skip] {engine}: binary not found (set {engine.upper()}_BIN or add to PATH)")
                continue
            version_str = get_version_string(binary)
        else:
            binary = f"docker:{engine}"
            version_str = f"docker-compose:{engine}"

        print(f"\n=== Benchmarking {engine} ({version_str}) ===")
        eng_results: dict[str, dict] = {}

        with tempfile.TemporaryDirectory(prefix=f"rudis-bench-{engine}-") as tmpdir:
            proc = None
            try:
                if args.mode == "docker":
                    env = os.environ.copy()
                    env["BENCH_PORT"] = str(args.port)
                    env["BENCH_THREADS"] = str(args.threads)
                    subprocess.run(
                        ["docker", "compose", "-f", str(COMPOSE_FILE), "--profile", engine, "up", "-d"],
                        env=env,
                        check=True,
                    )
                else:
                    proc = start_native_engine(
                        engine, binary, args.port, args.threads, args.server_cpus, tmpdir
                    )

                if not wait_for_ping("127.0.0.1", args.port, timeout_s=20.0):
                    print(f"  [!] {engine} did not respond to PING on port {args.port}", file=sys.stderr)
                    continue

                for wl in WORKLOADS:
                    send_flushall("127.0.0.1", args.port)
                    time.sleep(0.2)

                    if wl["prefill"]:
                        print(f"  [{wl['name']}] prefilling {wl['key_max']:,} keys ({wl['data_size']} B)...")
                        run_memtier(
                            args.mode,
                            memtier_bin,
                            args.port,
                            args.client_threads,
                            args.clients_per_thread,
                            args.client_cpus,
                            [
                                "--ratio=1:0",
                                f"--data-size={wl['data_size']}",
                                "--pipeline=32",
                                "--key-minimum=1",
                                f"--key-maximum={wl['key_max']}",
                                "--key-pattern=P:P",
                                "--requests=allkeys",
                            ],
                        )

                    json_path = os.path.join(tmpdir, f"{wl['name']}.json")
                    print(f"  [{wl['name']}] running {wl['label']} for {args.test_time}s...")
                    raw = run_memtier(
                        args.mode,
                        memtier_bin,
                        args.port,
                        args.client_threads,
                        args.clients_per_thread,
                        args.client_cpus,
                        [
                            f"--ratio={wl['ratio']}",
                            f"--data-size={wl['data_size']}",
                            f"--pipeline={wl['pipeline']}",
                            "--key-minimum=1",
                            f"--key-maximum={wl['key_max']}",
                            f"--test-time={args.test_time}",
                        ]
                        + wl["extra_args"],
                        json_out_path=json_path,
                    )
                    if raw:
                        stats = extract_stats(raw)
                        eng_results[wl["name"]] = stats
                        print(
                            f"    -> {stats['ops_sec']:,.0f} ops/s | "
                            f"p50={stats['p50_ms']:.2f} ms | p99={stats['p99_ms']:.2f} ms | "
                            f"p99.9={stats['p999_ms']:.2f} ms"
                        )
            finally:
                if args.mode == "docker":
                    subprocess.run(
                        ["docker", "compose", "-f", str(COMPOSE_FILE), "--profile", engine, "down"],
                        check=False,
                    )
                elif proc is not None:
                    stop_native_engine(proc)

        output_data["engines"][engine] = {
            "version": version_str,
            "workloads": eng_results,
        }

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(output_data, f, indent=2)
    print(f"\nSaved raw results to {out_path}")
    print_markdown_summary(output_data)
    return 0


if __name__ == "__main__":
    sys.exit(main())
