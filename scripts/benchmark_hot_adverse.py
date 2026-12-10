#!/usr/bin/env python3
"""
Adverse-Case Benchmark for Rudis Hot-Key Shadow Cache & Hot-Slot Sub-Sharding.

Specifically stress-tests the *worst-case / unfavorable* workloads (ON vs OFF)
to expose real bottlenecks, thrashing, and `{hash_tag}` atomicity regressions:
  1. 1KEY-SET-GET-50/50  : Single hot key 50% SET / 50% GET (hot-key-cache OFF vs ON)
  2. 1KEY-INCR-GET-50/50 : Single hot key 50% INCR / 50% GET (exposes invalidate_hash cooldown gap)
  3. SAME-TAG-MGET-10    : 10-key MGET all under `{hot}:0..9` (hot-slot-rebalance OFF vs ON)
  4. SAME-TAG-LUA-2KEY   : 2-key Lua EVAL on `{hot}:0 {hot}:1` after sub-sharding (normal & strict)
  5. SINGLE-KEY-HOT-SLOT : 1 single key saturating a slot (checks wasteful 1-key sub-sharding)
"""

import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUDIS_BIN = os.path.join(REPO_ROOT, "target", "release", "rudis")
MEMTIER_BIN = os.environ.get("MEMTIER_BIN", shutil.which("memtier_benchmark") or "memtier_benchmark")
PORT = 17399
SERVER_CPUS = "0-7"
CLIENT_CPUS = "8-15"
DURATION_S = 5


def encode_resp(*args) -> bytes:
    out = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a.encode() if isinstance(a, str) else a
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


def send_cmd(port: int, *args) -> bytes:
    cur_port = port
    for _ in range(3):
        with socket.create_connection(("127.0.0.1", cur_port), timeout=5) as s:
            s.sendall(encode_resp(*args))
            resp = s.recv(4096)
        if resp.startswith(b"-MOVED "):
            parts = resp.decode(errors="ignore").strip().split()
            if len(parts) >= 3 and ":" in parts[2]:
                cur_port = int(parts[2].rsplit(":", 1)[1])
                continue
        return resp
    return resp


def wait_ready(port: int, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if b"PONG" in send_cmd(port, "PING"):
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"Server on {port} did not become ready")


def parse_memtier(output: str) -> dict:
    # Matches Totals line: Totals  123456.78  ...  p50  p99  p99.9
    for line in output.splitlines():
        if line.startswith("Totals"):
            parts = line.split()
            return {
                "ops_sec": float(parts[1]),
                "avg_ms": float(parts[4]),
                "p50_ms": float(parts[5]),
                "p99_ms": float(parts[6]),
            }
    return {"ops_sec": 0.0, "avg_ms": 0.0, "p50_ms": 0.0, "p99_ms": 0.0}


def run_memtier(extra_args: list[str], duration: int = DURATION_S) -> dict:
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1", "-p", str(PORT),
        "--threads=8", "--clients=8", "--pipeline=16",
        f"--test-time={duration}",
        "--hide-histogram",
    ] + extra_args
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    parsed = parse_memtier(res.stdout + "\n" + res.stderr)
    if parsed["ops_sec"] == 0.0:
        print("memtier warning:", res.stderr[-400:], file=sys.stderr)
    return parsed


def start_rudis(extra_flags: list[str], work_dir: str, log_path: str):
    cmd = [
        "taskset", "-c", SERVER_CPUS,
        RUDIS_BIN,
        "--port", str(PORT),
        "--threads", "8",
        "--save", "",
        "--dir", work_dir,
    ] + extra_flags
    logf = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT)
    wait_ready(PORT)
    return proc, logf


def stop_rudis(proc, logf):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    logf.close()


def trigger_hot_slot_subshard(hot_tag: str, n_keys: int):
    # Preload keys in `{hot_tag}:1..=n_keys` and flood GETs for 3s so Tier 1 triggers if eligible.
    for i in range(1, n_keys + 1):
        send_cmd(PORT, "SET", f"{{{hot_tag}}}:{i}", "v" * 64)
    run_memtier([
        f"--key-prefix={{{hot_tag}}}:",
        "--key-minimum=1", f"--key-maximum={max(1, n_keys)}",
        "--ratio=0:1", "--data-size=64",
    ], duration=3)


def bench_shadow_cache():
    print("\n=== PART 1: Hot-Key Shadow Cache Adverse Workloads (OFF vs ON) ===")
    results = {}
    for mode in ("off", "on"):
        work = tempfile.mkdtemp(prefix=f"rudis_adv_hk_{mode}_")
        log_path = os.path.join(work, "server.log")
        proc, logf = start_rudis([], work, log_path)
        try:
            send_cmd(PORT, "CONFIG", "SET", "hot-key-cache", "yes" if mode == "on" else "no")
            send_cmd(PORT, "SET", "adv:str:1", "x" * 64)
            send_cmd(PORT, "SET", "adv:ctr:1", "0")

            # Control: pure 100% GET on a fresh hot key (before any writes!)
            send_cmd(PORT, "SET", "adv:pure:1", "x" * 64)
            run_memtier(["--command=GET adv:pure:1", "--command-ratio=1"], duration=2)
            r_pure_get = run_memtier(["--command=GET adv:pure:1", "--command-ratio=1"])

            # Warm up shadow cache with pure GETs first so key is promoted before writes hit!
            run_memtier([
                "--command=GET adv:str:1",
                "--command-ratio=1",
            ], duration=2)
            r_set_get = run_memtier([
                "--command=GET adv:str:1", "--command-ratio=1",
                "--command=SET adv:str:1 __data__", "--command-ratio=1",
                "--data-size=64",
            ])

            # Warm up counter key with pure GETs, then hammer 50:50 GET + INCR!
            run_memtier([
                "--command=GET adv:ctr:1",
                "--command-ratio=1",
            ], duration=2)
            r_incr_get = run_memtier([
                "--command=GET adv:ctr:1", "--command-ratio=1",
                "--command=INCR adv:ctr:1", "--command-ratio=1",
            ])

            results[mode] = {
                "1key_pure_get": r_pure_get,
                "1key_set_get_50_50": r_set_get,
                "1key_incr_get_50_50": r_incr_get,
            }
        finally:
            stop_rudis(proc, logf)
            shutil.rmtree(work, ignore_errors=True)

    for metric in ("1key_pure_get", "1key_set_get_50_50", "1key_incr_get_50_50"):
        off = results["off"][metric]
        on = results["on"][metric]
        delta = (on["ops_sec"] / off["ops_sec"] - 1.0) * 100.0 if off["ops_sec"] > 0 else 0.0
        print(
            f"  {metric:22s} | OFF: {off['ops_sec']:>10,.0f} ops/s (p99 {off['p99_ms']:5.2f}ms) | "
            f"ON: {on['ops_sec']:>10,.0f} ops/s (p99 {on['p99_ms']:5.2f}ms) | delta: {delta:+6.1f}%"
        )


def bench_hot_slot():
    print("\n=== PART 2: Hot-Slot Sub-Sharding Tradeoff: Benefit vs Cross-Shard Cost (OFF vs ON) ===")
    mget_cmd = "MGET " + " ".join(f"{{hot}}:{i}" for i in range(1, 11))
    mset_cmd = "MSET " + " ".join(f"{{hot}}:{i} __data__" for i in range(1, 11))
    lua_script = "return {redis.call('GET',KEYS[1]),redis.call('GET',KEYS[2])}"

    results = {}
    for mode in ("off", "on"):
        work = tempfile.mkdtemp(prefix=f"rudis_adv_hs_{mode}_")
        log_path = os.path.join(work, "server.log")
        proc, logf = start_rudis([], work, log_path)
        try:
            send_cmd(PORT, "CLUSTER", "ADDSLOTSRANGE", "0", "16383")
            for _ in range(50):
                if b"cluster_state:ok" in send_cmd(PORT, "CLUSTER", "INFO"):
                    break
                time.sleep(0.1)
            send_cmd(PORT, "CONFIG", "SET", "hot-slot-rebalance", "yes" if mode == "on" else "no")
            send_cmd(PORT, "CONFIG", "SET", "hot-key-cache", "no")

            # Seed 200 keys in `{hot}:*` and trigger hot-slot sub-sharding (5s warmup)
            for i in range(1, 201):
                send_cmd(PORT, "SET", f"{{hot}}:{i}", "v" * 64)
            run_memtier([
                "--key-prefix={hot}:",
                "--key-minimum=1", "--key-maximum=200",
                "--ratio=0:1", "--data-size=64",
            ], duration=5)

            # Benefit case: Single-key GET across 200 keys in the same `{hot}` slot
            r_single_get = run_memtier([
                "--key-prefix={hot}:",
                "--key-minimum=1", "--key-maximum=200",
                "--ratio=0:1", "--data-size=64",
            ])

            # Adverse 3a: Same-Tag 10-key MGET `{hot}:1..10` (1-hop vs N-way scatter-gather)
            r_mget = run_memtier([f"--command={mget_cmd}", "--command-ratio=1"])

            # Adverse 3b: Same-Tag 10-key MSET `{hot}:1..10` (1-hop vs N-way scatter-gather)
            r_mset = run_memtier([f"--command={mset_cmd}", "--command-ratio=1", "--data-size=64"])

            # Adverse 4: Same-Tag 2-key Lua EVAL on `{hot}:1 {hot}:2`
            lua_resp = send_cmd(PORT, "EVAL", lua_script, "2", "{hot}:1", "{hot}:2")
            lua_ok = not lua_resp.startswith(b"-")

            # Adverse 5: Single-Key hot slot `{only1}:1` (must NOT sub-shard 1 key)
            trigger_hot_slot_subshard("only1", 1)

            stop_rudis(proc, logf)
            log_text = open(log_path).read()
            subshard_logs = [ln for ln in log_text.splitlines() if "Auto-subsharded" in ln]
            results[mode] = {
                "hot_slot_200key_get": r_single_get,
                "same_tag_mget10": r_mget,
                "same_tag_mset10": r_mset,
                "same_tag_lua_ok": lua_ok,
                "same_tag_lua_resp": lua_resp[:80],
                "subshard_logs": subshard_logs,
            }
        finally:
            if proc.poll() is None:
                stop_rudis(proc, logf)
            shutil.rmtree(work, ignore_errors=True)

    for metric in ("hot_slot_200key_get", "same_tag_mget10", "same_tag_mset10"):
        off = results["off"][metric]
        on = results["on"][metric]
        delta = (on["ops_sec"] / off["ops_sec"] - 1.0) * 100.0 if off["ops_sec"] > 0 else 0.0
        print(
            f"  {metric:22s} | OFF: {off['ops_sec']:>10,.0f} ops/s (p99 {off['p99_ms']:5.2f}ms) | "
            f"ON: {on['ops_sec']:>10,.0f} ops/s (p99 {on['p99_ms']:5.2f}ms) | delta: {delta:+6.1f}%"
        )
    print(f"  same_tag_lua_2key      | OFF ok={results['off']['same_tag_lua_ok']} | ON ok={results['on']['same_tag_lua_ok']} ({results['on']['same_tag_lua_resp']!r})")
    print("  Subshard events (ON):")
    for ln in results["on"]["subshard_logs"]:
        print(f"    {ln}")
    if not results["on"]["subshard_logs"]:
        print("    (none)")


if __name__ == "__main__":
    if not os.path.exists(RUDIS_BIN):
        sys.exit(f"Missing release binary: {RUDIS_BIN}")
    bench_shadow_cache()
    bench_hot_slot()
