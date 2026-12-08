#!/usr/bin/env python3
"""
Apples-to-apples benchmark comparing:
  1. In-memory PUBLISH (64 channels) — Rudis vs Valkey vs Dragonfly
  2. Persistent Stream XADD (64 streams) — Rudis vs Valkey vs Dragonfly
  3. Rudis Durable PUBLISH (--durable-pubsub-prefix durable:, chunked NVMe tiering ON)
"""

import json
import os
import re
import socket
import subprocess
import tempfile
import time

MEMTIER_BIN = os.environ.get("MEMTIER_BIN", "memtier_benchmark")
RUDIS_BIN = os.environ.get("RUDIS_BIN", os.path.abspath("target/release/rudis"))
VALKEY_BIN = os.environ.get("VALKEY_BIN", "valkey-server")
DRAGONFLY_BIN = os.environ.get("DRAGONFLY_BIN", "dragonfly")

SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-11")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")
THREADS = int(os.environ.get("SERVER_THREADS", "4"))
TEST_TIME = int(os.environ.get("TEST_TIME", "6"))


def wait_port(port: int, timeout: float = 10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.5)
            s.close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} did not open within {timeout}s")


def read_rss_mb(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return 0.0


def run_memtier(port: int, command: str, key_prefix: str) -> dict:
    cmd = [
        "taskset",
        "-c",
        CLIENT_CPUS,
        MEMTIER_BIN,
        "-s",
        "127.0.0.1",
        "-p",
        str(port),
        "-t",
        "4",
        "-c",
        "16",
        "--pipeline=16",
        "--test-time",
        str(TEST_TIME),
        "--hide-histogram",
        "--key-minimum=1",
        "--key-maximum=64",
        f"--key-prefix={key_prefix}",
        "--data-size=128",
        "--command",
        command,
        "--command-key-pattern=R",
    ]
    out = subprocess.check_output(cmd, stderr=subprocess.STDOUT, text=True)
    # Parse Totals line: Totals <ops/s> <hits/s> <misses/s> <avg> <p50> <p99> <p99.9> <KB/s>
    for line in out.splitlines():
        if line.startswith("Totals"):
            parts = line.split()
            return {
                "ops_sec": float(parts[1]),
                "avg_ms": float(parts[4]),
                "p50_ms": float(parts[5]),
                "p99_ms": float(parts[6]),
                "p99_9_ms": float(parts[7]),
            }
    raise RuntimeError(f"could not parse memtier output:\n{out}")


def bench_engine(name: str, cmd: list[str], port: int, workloads: list[tuple[str, str, str]]) -> dict:
    results = {}
    for wname, mcmd, prefix in workloads:
        tmpdir = tempfile.mkdtemp(prefix=f"bench_{name}_{wname}_")
        full_cmd = ["taskset", "-c", SERVER_CPUS] + [
            c.replace("{DIR}", tmpdir).replace("{PORT}", str(port)) for c in cmd
        ]
        proc = subprocess.Popen(
            full_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        try:
            wait_port(port)
            rss_before = read_rss_mb(proc.pid)
            res = run_memtier(port, mcmd, prefix)
            rss_after = read_rss_mb(proc.pid)
            res["delta_rss_mb"] = round(rss_after - rss_before, 2)
            results[wname] = res
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            subprocess.run(["rm", "-rf", tmpdir], check=False)
    return results


def main():
    base_workloads = [
        ("publish_inmem_64ch", "PUBLISH __key__ __data__", "ch:"),
        ("stream_xadd_64keys", "XADD __key__ * value __data__", "st:"),
    ]
    all_res = {}

    # 1. Rudis (standard in-memory PUBLISH + XADD)
    all_res["Rudis"] = bench_engine(
        "rudis",
        [
            RUDIS_BIN,
            "--port",
            "{PORT}",
            "--threads",
            str(THREADS),
            "--aof",
            "false",
            "--dir",
            "{DIR}",
            "--protected-mode",
            "no",
        ],
        16950,
        base_workloads,
    )

    # 2. Rudis Durable Pub/Sub (--durable-pubsub-prefix durable:)
    durable = bench_engine(
        "rudis_durable",
        [
            RUDIS_BIN,
            "--port",
            "{PORT}",
            "--threads",
            str(THREADS),
            "--durable-pubsub-prefix",
            "durable:",
            "--aof",
            "false",
            "--dir",
            "{DIR}",
            "--protected-mode",
            "no",
        ],
        16951,
        [("publish_durable_64ch", "PUBLISH __key__ __data__", "durable:")],
    )
    all_res["Rudis"]["publish_durable_64ch"] = durable["publish_durable_64ch"]

    # 3. Valkey 9.2
    all_res["Valkey"] = bench_engine(
        "valkey",
        [
            VALKEY_BIN,
            "--port",
            "{PORT}",
            "--io-threads",
            str(THREADS),
            "--save",
            "",
            "--appendonly",
            "no",
            "--protected-mode",
            "no",
            "--dir",
            "{DIR}",
        ],
        16952,
        base_workloads,
    )

    # 4. Dragonfly v2.1
    all_res["Dragonfly"] = bench_engine(
        "dragonfly",
        [
            DRAGONFLY_BIN,
            "--port={PORT}",
            f"--proactor_threads={THREADS}",
            "--dbfilename=",
            "--dir={DIR}",
            "--bind=127.0.0.1",
        ],
        16953,
        base_workloads,
    )

    print(json.dumps(all_res, indent=2))


if __name__ == "__main__":
    main()
