#!/usr/bin/env python3
"""
Head-to-head 4-core benchmark: Rudis (Kafka 9092 + Chunked NVMe Tiering) vs.
official Apache Iggy server-0.10.0 (same 4 server cores, 4 partitions/streams,
200,000 x 256 B messages = 48.83 MB raw payload, 100 msgs/batch).
"""

import json
import os
import re
import socket
import subprocess
import tempfile
import time

IGGY_DIR = os.environ.get("IGGY_DIR", "")
SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-11")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")


def wait_port(port: int, timeout: float = 15.0):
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


def run_iggy_benchmark() -> dict:
    iggy_server = os.path.join(IGGY_DIR, "iggy-server")
    iggy_bench = os.path.join(IGGY_DIR, "iggy-bench")
    tmpdir = tempfile.mkdtemp(prefix="iggy_bench_")
    port = 18090
    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = IGGY_DIR
    env["IGGY_PATH"] = tmpdir
    env["IGGY_SHARDING_CPU_ALLOCATION"] = "4"
    env["IGGY_TCP_ADDRESS"] = f"127.0.0.1:{port}"
    env["IGGY_HTTP_ENABLED"] = "false"
    env["IGGY_QUIC_ENABLED"] = "false"
    env["IGGY_WEBSOCKET_ENABLED"] = "false"

    log_path = os.path.join(tmpdir, "server.log")
    logf = open(log_path, "w")
    proc = subprocess.Popen(
        ["taskset", "-c", SERVER_CPUS, iggy_server, "--with-default-root-credentials"],
        env=env,
        stdout=logf,
        stderr=logf,
    )
    try:
        wait_port(port, timeout=20.0)
        time.sleep(0.5)
        rss_before = read_rss_mb(proc.pid)

        prod_cmd = [
            "taskset",
            "-c",
            CLIENT_CPUS,
            iggy_bench,
            "--warmup-time",
            "0s",
            "-m",
            "256",
            "-P",
            "100",
            "-b",
            "500",
            "pinned-producer",
            "-p",
            "4",
            "tcp",
            "--server-address",
            f"127.0.0.1:{port}",
        ]
        prod_out = subprocess.check_output(prod_cmd, env=env, stderr=subprocess.STDOUT, text=True)
        rss_after_prod = read_rss_mb(proc.pid)

        cons_cmd = [
            "taskset",
            "-c",
            CLIENT_CPUS,
            iggy_bench,
            "--warmup-time",
            "0s",
            "-m",
            "256",
            "-P",
            "100",
            "-b",
            "500",
            "pinned-consumer",
            "-c",
            "4",
            "tcp",
            "--server-address",
            f"127.0.0.1:{port}",
        ]
        cons_out = subprocess.check_output(cons_cmd, env=env, stderr=subprocess.STDOUT, text=True)
        rss_after_cons = read_rss_mb(proc.pid)

        return {
            "rss_before_mb": round(rss_before, 2),
            "rss_after_produce_mb": round(rss_after_prod, 2),
            "rss_after_consume_mb": round(rss_after_cons, 2),
            "delta_rss_mb": round(rss_after_prod - rss_before, 2),
            "produce_summary": "\n".join(prod_out.splitlines()[-25:]),
            "consume_summary": "\n".join(cons_out.splitlines()[-25:]),
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        subprocess.run(["rm", "-rf", tmpdir], check=False)


if __name__ == "__main__":
    res = run_iggy_benchmark()
    print(f"RSS before: {res['rss_before_mb']} MB | after produce: {res['rss_after_produce_mb']} MB | delta: {res['delta_rss_mb']} MB")
    print("\n=== APACHE IGGY 0.10.0 PRODUCE ===")
    print(res["produce_summary"])
    print("\n=== APACHE IGGY 0.10.0 CONSUME ===")
    print(res["consume_summary"])
