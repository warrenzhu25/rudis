#!/usr/bin/env python3
"""
Hot-Slot Skew Benchmark: Rudis vs. Valkey vs. Dragonfly (8 Physical Cores).

Evaluates single-node Cluster mode (all 16,384 slots owned by one 8-core node)
under severe slot skew caused by `{hash_tag}` key grouping:

  1. HOT-SLOT-GET   : 100% GET on 100K keys all in 1 slot (`{hot}:*`), P=16
  2. HOT-SLOT-MIX   : 1:10 SET:GET on 100K keys all in 1 slot (`{hot}:*`), P=16
  3. NOISY-NEIGHBOR : Heavy `{hot}:*` flood + concurrent latency probe on normal
                      keys mapped to the SAME shard/core as `{hot}` (p50/p99)
  4. HOT-SLOT-LUA   : 2-key atomic `EVALSHA` (`DECR {hot}:k1 + INCR {hot}:k2`), P=8

CPU isolation: server on cores 8-15, client on cores 0-7 (never touches soak CPUs).
"""

import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone

from bench_watchdog import install_watchdog, register_proc

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
OUT_JSON = os.path.join(REPO_ROOT, "docs", "benchmarks", "results", "benchmark_hot_slot_results.json")

RUDIS_BIN = os.environ.get("RUDIS_BIN", os.path.join(REPO_ROOT, "target", "release", "rudis"))
DRAGONFLY_BIN = os.environ.get("DRAGONFLY_BIN", "/home/user/dragonfly")
VALKEY_BIN = os.environ.get("VALKEY_BIN", "/home/user/valkey-stable/src/valkey-server")
MEMTIER_BIN = os.environ.get("MEMTIER_BIN", "/home/user/memtier_benchmark/memtier_benchmark")

SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-15")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")
PORT = int(os.environ.get("HOT_SLOT_PORT", "16410"))
TEST_TIME = int(os.environ.get("HOT_SLOT_TEST_TIME", "8"))


# ---------------------------------------------------------------------------
# Minimal RESP client helpers (zero external Python dependencies)
# ---------------------------------------------------------------------------
def encode_resp(*args) -> bytes:
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(parts)


def read_resp_line(f) -> bytes:
    line = f.readline()
    if not line:
        raise EOFError("connection closed")
    return line


def read_resp(f):
    line = read_resp_line(f)
    prefix = line[:1]
    body = line[1:].rstrip(b"\r\n")
    if prefix == b"+":
        return body.decode(errors="replace")
    if prefix == b"-":
        raise RuntimeError(body.decode(errors="replace"))
    if prefix == b":":
        return int(body)
    if prefix == b"$":
        n = int(body)
        if n < 0:
            return None
        data = f.read(n)
        f.read(2)  # \r\n
        return data
    if prefix == b"*":
        n = int(body)
        if n < 0:
            return None
        return [read_resp(f) for _ in range(n)]
    return body


def send_cmd(port: int, *args):
    with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
        s.sendall(encode_resp(*args))
        f = s.makefile("rb")
        return read_resp(f)


def wait_ready(port: int, timeout: float = 15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if send_cmd(port, "PING") == "PONG":
                return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"Server on port {port} did not become ready in {timeout}s")


def crc16_slot(key: bytes) -> int:
    s = key.find(b"{")
    if s != -1:
        e = key.find(b"}", s + 1)
        if e != -1 and e > s + 1:
            key = key[s + 1 : e]
    crc = 0
    for b in key:
        crc ^= b << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc & 0x3FFF


def find_same_shard_normal_tag(hot_tag: str, num_shards: int = 8) -> str:
    """Finds a distinct hash tag whose slot hashes to the same shard as `hot_tag`."""
    hot_slot = crc16_slot(f"{{{hot_tag}}}".encode())
    hot_shard = hot_slot % num_shards
    for i in range(1, 10000):
        cand = f"nbr{i}"
        s = crc16_slot(f"{{{cand}}}".encode())
        if s != hot_slot and (s % num_shards) == hot_shard:
            return cand
    raise RuntimeError("failed to find same-shard neighbor tag")


def parse_memtier(output: str) -> dict:
    # Matches Totals line in memtier_benchmark output
    for line in output.splitlines():
        if line.startswith("Totals"):
            cols = line.split()
            if len(cols) >= 8:
                return {
                    "ops_sec": float(cols[1]),
                    "avg_ms": float(cols[4]),
                    "p50_ms": float(cols[5]),
                    "p99_ms": float(cols[6]),
                    "p999_ms": float(cols[7]),
                }
    raise RuntimeError(f"Failed to parse memtier output:\n{output[-600:]}")


def run_memtier(port: int, extra_args: list[str], threads: int = 4, clients: int = 8,
                pipeline: int = 16, test_time: int = TEST_TIME) -> dict:
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1", "-p", str(port),
        "-t", str(threads), "-c", str(clients),
        f"--pipeline={pipeline}",
        f"--test-time={test_time}",
        "--hide-histogram",
    ] + extra_args
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"memtier failed (rc={res.returncode}):\n{res.stdout[-600:]}")
    return parse_memtier(res.stdout)


def preload_keys(port: int, prefix: str, count: int = 100000):
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1", "-p", str(port),
        "-t", "4", "-c", "8", "--pipeline=32",
        "-n", str(count // 32),
        "--ratio=1:0", "--data-size=64",
        f"--key-prefix={prefix}",
        "--key-minimum=1", f"--key-maximum={count}",
        "--key-pattern=S:S",
        "--hide-histogram",
    ]
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)


def run_noisy_neighbor(port: int, hot_tag: str, nbr_tag: str) -> dict:
    """
    Runs a heavy hot-slot flood on `{hot_tag}:*` concurrently with a latency-sensitive
    normal-slot workload on `{nbr_tag}:*` (which maps to the SAME shard/core by default).
    """
    flood_res = {}
    probe_res = {}

    def run_flood():
        flood_res["r"] = run_memtier(
            port,
            [
                "--ratio=1:10", "--data-size=64",
                f"--key-prefix={{{hot_tag}}}:",
                "--key-minimum=1", "--key-maximum=100000",
                "--key-pattern=R:R",
            ],
            threads=4, clients=8, pipeline=16, test_time=TEST_TIME,
        )

    def run_probe():
        time.sleep(0.5)
        probe_res["r"] = run_memtier(
            port,
            [
                "--ratio=0:1", "--data-size=64",
                f"--key-prefix={{{nbr_tag}}}:",
                "--key-minimum=1", "--key-maximum=10000",
                "--key-pattern=R:R",
            ],
            threads=1, clients=4, pipeline=1, test_time=max(TEST_TIME - 1, 3),
        )

    t1 = threading.Thread(target=run_flood)
    t2 = threading.Thread(target=run_probe)
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    return {
        "flood_ops_sec": flood_res["r"]["ops_sec"],
        "neighbor_ops_sec": probe_res["r"]["ops_sec"],
        "neighbor_p50_ms": probe_res["r"]["p50_ms"],
        "neighbor_p99_ms": probe_res["r"]["p99_ms"],
        "neighbor_p999_ms": probe_res["r"]["p999_ms"],
    }


def benchmark_server(
    name: str,
    launch_cmd: list[str],
    init_cluster: bool,
    hot_tag: str,
    nbr_tag: str,
    post_init_cmds: list[tuple] | None = None,
) -> dict:
    work_dir = tempfile.mkdtemp(prefix=f"hot_slot_{name}_")
    proc = register_proc(
        subprocess.Popen(
            launch_cmd,
            cwd=work_dir,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
    )
    try:
        wait_ready(PORT)
        if init_cluster:
            send_cmd(PORT, "CLUSTER", "ADDSLOTSRANGE", "0", "16383")
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                info = send_cmd(PORT, "CLUSTER", "INFO")
                if isinstance(info, bytes):
                    info = info.decode(errors="replace")
                if "cluster_state:ok" in info:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError(f"[{name}] cluster did not become ok in 10s")
        for c in (post_init_cmds or []):
            send_cmd(PORT, *c)
        # Sanity check: SET + GET on hot slot key must succeed and match!
        send_cmd(PORT, "SET", f"{{{hot_tag}}}:sanity", "ok")
        got = send_cmd(PORT, "GET", f"{{{hot_tag}}}:sanity")
        if got != b"ok":
            raise RuntimeError(f"[{name}] sanity check failed: expected b'ok', got {got!r}")

        # Preload hot slot (100K keys) and neighbor slot (10K keys)
        preload_keys(PORT, f"{{{hot_tag}}}:", 100000)
        preload_keys(PORT, f"{{{nbr_tag}}}:", 10000)

        # 1. Pure Hot-Slot GET (P16, 8 client threads)
        r_get = run_memtier(
            PORT,
            [
                "--ratio=0:1", "--data-size=64",
                f"--key-prefix={{{hot_tag}}}:",
                "--key-minimum=1", "--key-maximum=100000",
                "--key-pattern=R:R",
            ],
            threads=8, clients=8, pipeline=16, test_time=TEST_TIME,
        )

        # 2. Hot-Slot Mixed 1:10 SET:GET (P16, 8 client threads)
        r_mix = run_memtier(
            PORT,
            [
                "--ratio=1:10", "--data-size=64",
                f"--key-prefix={{{hot_tag}}}:",
                "--key-minimum=1", "--key-maximum=100000",
                "--key-pattern=R:R",
            ],
            threads=8, clients=8, pipeline=16, test_time=TEST_TIME,
        )

        # 3. Noisy Neighbor (Heavy hot-slot flood + P1 probe on same-shard normal slot)
        r_nbr = run_noisy_neighbor(PORT, hot_tag, nbr_tag)

        # 4. Hot-Slot 1-key Lua (P8)
        script1 = 'return redis.call("INCR", KEYS[1])'
        sha1 = send_cmd(PORT, "SCRIPT", "LOAD", script1)
        if isinstance(sha1, bytes):
            sha1 = sha1.decode()
        r_lua1 = run_memtier(
            PORT,
            [
                f"--key-prefix={{{hot_tag}}}:k:",
                "--key-minimum=1", "--key-maximum=50000",
                f"--command=EVALSHA {sha1} 1 __key__",
                "--command-key-pattern=R",
            ],
            threads=4, clients=8, pipeline=8, test_time=TEST_TIME,
        )

        # 5. Hot-Slot 2-key atomic Lua (P8)
        script2 = 'local a = redis.call("DECR", KEYS[1]); local b = redis.call("INCR", KEYS[2]); return a + b'
        sha2 = send_cmd(PORT, "SCRIPT", "LOAD", script2)
        if isinstance(sha2, bytes):
            sha2 = sha2.decode()
        r_lua2 = run_memtier(
            PORT,
            [
                f"--key-prefix={{{hot_tag}}}:src:",
                "--key-minimum=1", "--key-maximum=50000",
                f"--command=EVALSHA {sha2} 2 __key__ {{{hot_tag}}}:dst:__key__",
                "--command-key-pattern=R",
            ],
            threads=4, clients=8, pipeline=8, test_time=TEST_TIME,
        )

        # 6. Single Hot-Key 100% GET & 95:5 GET:SET (P16, 8 client threads)
        send_cmd(PORT, "SET", "hotkey:1", "x" * 64)
        r_hk_get = run_memtier(
            PORT,
            [
                "--ratio=0:1", "--data-size=64",
                "--key-prefix=hotkey:", "--key-minimum=1", "--key-maximum=1",
                "--key-pattern=R:R",
            ],
            threads=8, clients=8, pipeline=16, test_time=TEST_TIME,
        )
        r_hk_mix = run_memtier(
            PORT,
            [
                "--ratio=1:19", "--data-size=64",
                "--key-prefix=hotkey:", "--key-minimum=1", "--key-maximum=1",
                "--key-pattern=R:R",
            ],
            threads=8, clients=8, pipeline=16, test_time=TEST_TIME,
        )

        # 7. Mixed 80% MGET / 20% MSET (10-key scattered, P8, standalone only when not in strict cluster)
        r_mget8020 = None
        if not init_cluster:
            preload_keys(PORT, "mk:", 50000)
            mget_cmd = "MGET " + " ".join("__key__" for _ in range(10))
            mset_cmd = "MSET " + " ".join("__key__ __data__" for _ in range(10))
            r_mget8020 = run_memtier(
                PORT,
                [
                    "--data-size=100", "--key-prefix=mk:",
                    "--key-minimum=1", "--key-maximum=50000",
                    f"--command={mget_cmd}", "--command-key-pattern=R", "--command-ratio=4",
                    f"--command={mset_cmd}", "--command-key-pattern=R", "--command-ratio=1",
                ],
                threads=4, clients=8, pipeline=8, test_time=TEST_TIME,
            )

        print(
            f"  [{name:15s}] HOT-GET {r_get['ops_sec']:>10,.0f}/s (p99 {r_get['p99_ms']:5.2f}ms) | "
            f"HOT-MIX {r_mix['ops_sec']:>10,.0f}/s | "
            f"NBR-p99 {r_nbr['neighbor_p99_ms']:5.2f}ms | "
            f"LUA-1K {r_lua1['ops_sec']:>9,.0f}/s | "
            f"LUA-2K {r_lua2['ops_sec']:>9,.0f}/s | "
            f"1KEY-GET {r_hk_get['ops_sec']:>10,.0f}/s (p99 {r_hk_get['p99_ms']:4.2f}ms)"
        )
        return {
            "hot_get": r_get,
            "hot_mix": r_mix,
            "noisy_neighbor": r_nbr,
            "hot_lua_1k": r_lua1,
            "hot_lua_2k": r_lua2,
            "single_hotkey_get": r_hk_get,
            "single_hotkey_mix": r_hk_mix,
            "mixed_mget_mset_80_20": r_mget8020,
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        shutil.rmtree(work_dir, ignore_errors=True)
        time.sleep(0.3)


def main():
    install_watchdog(int(os.environ.get("BENCH_TIMEOUT_S", "600")), "benchmark_hot_slot.py")
    hot_tag = "hot"
    nbr_tag = find_same_shard_normal_tag(hot_tag, 8)
    hot_slot = crc16_slot(f"{{{hot_tag}}}".encode())
    nbr_slot = crc16_slot(f"{{{nbr_tag}}}".encode())
    print("=" * 108)
    print(f"  HOT-SLOT SKEW BENCHMARK: RUDIS vs. VALKEY vs. DRAGONFLY (8 PHYSICAL CORES)")
    print(f"  CPUs: server [{SERVER_CPUS}], client [{CLIENT_CPUS}] | hot={{{hot_tag}}} (slot {hot_slot}, shard {hot_slot%8}) | nbr={{{nbr_tag}}} (slot {nbr_slot}, shard {nbr_slot%8})")
    print("=" * 108)

    results = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "server_cpus": SERVER_CPUS,
        "client_cpus": CLIENT_CPUS,
        "hot_tag": hot_tag,
        "hot_slot": hot_slot,
        "nbr_tag": nbr_tag,
        "nbr_slot": nbr_slot,
        "servers": {},
    }

    servers = [
        (
            "rudis-baseline",
            ["taskset", "-c", SERVER_CPUS, RUDIS_BIN, "--port", str(PORT), "--threads", "8", "--save", ""],
            True,
            [("CONFIG", "SET", "hot-slot-rebalance", "no")],
        ),
        (
            "rudis-autosub",
            ["taskset", "-c", SERVER_CPUS, RUDIS_BIN, "--port", str(PORT), "--threads", "8", "--save", ""],
            True,
            [("CONFIG", "SET", "hot-slot-rebalance", "yes")],
        ),
        (
            "valkey",
            [
                "taskset", "-c", SERVER_CPUS, VALKEY_BIN,
                "--port", str(PORT), "--cluster-enabled", "yes",
                "--io-threads", "8", "--io-threads-do-reads", "yes",
                "--protected-mode", "no",
                "--save", "", "--appendonly", "no", "--loglevel", "warning",
            ],
            True,
            None,
        ),
        (
            "dragonfly",
            [
                "taskset", "-c", SERVER_CPUS, DRAGONFLY_BIN,
                f"--port={PORT}", "--proactor_threads=8",
                "--cluster_mode=emulated", "--dbfilename=",
                "--alsologtostderr=false",
            ],
            False,
            None,
        ),
    ]

    for name, cmd, init_cluster, post_init in servers:
        if not os.path.exists(cmd[3]):
            print(f"  [SKIP] {name}: binary not found at {cmd[3]}")
            continue
        results["servers"][name] = benchmark_server(name, cmd, init_cluster, hot_tag, nbr_tag, post_init)

    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    with open(OUT_JSON, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n[+] Results saved to {OUT_JSON}")


if __name__ == "__main__":
    main()
