#!/usr/bin/env python3
"""
AOF Persistence Benchmark Suite: Rudis vs. Valkey (1x8 & 8x1 Multi-Process).

Measures on 500,000 x 1 KB random-data (~500 MB) dataset on real NVMe disk (/var/tmp), 8 cores:
  1. Steady-state AOF write throughput (`appendfsync everysec`, 8s heavy SET overwrites, P8)
  2. Active BGREWRITEAOF under heavy write load (throughput retention, p99/p99.9, rewrite time, CoW PSS)
  3. Cold startup AOF replay (time & MB/s to replay and reach DBSIZE == 500,000)

Note: Dragonfly does not implement Redis AOF persistence, so this suite compares Rudis against
single-process Valkey (1x8) and 8-process single-VM Valkey (8x1).
Results are written to docs/benchmarks/results/benchmark_aof_results.json.
"""

import glob
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time

RUDIS_BIN = os.environ.get(
    "RUDIS_BIN", "/usr/local/google/home/warrenzhu/github/rudis/target/release/rudis"
)
VALKEY_BIN = os.environ.get(
    "VALKEY_BIN", "/usr/local/google/home/warrenzhu/valkey-stable/src/valkey-server"
)
MEMTIER_BIN = os.environ.get(
    "MEMTIER_BIN", "/usr/local/google/home/warrenzhu/memtier_benchmark/memtier_benchmark"
)

SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-15")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")
CORES = int(os.environ.get("CORES", "8"))
PORT = int(os.environ.get("PORT", "6420"))
KEY_COUNT = int(os.environ.get("KEY_COUNT", "500000"))
DATA_SIZE = int(os.environ.get("DATA_SIZE", "1024"))
TEST_SECS = int(os.environ.get("TEST_SECS", "8"))
WORK_ROOT = f"/var/tmp/rudis_aof_bench_{os.getpid()}"


def _bin_version(binary, pattern):
    try:
        out = subprocess.check_output(
            [binary, "--version"], stderr=subprocess.STDOUT, text=True, timeout=5
        )
        m = re.search(pattern, out)
        return m.group(1) if m else out.strip().splitlines()[0]
    except Exception:
        return "unknown"


def get_tree_pids(root_pid):
    pids = [root_pid]
    try:
        for task_dir in glob.glob(f"/proc/{root_pid}/task/*/children"):
            with open(task_dir) as f:
                for tok in f.read().split():
                    p = int(tok)
                    if p not in pids:
                        pids.append(p)
    except Exception:
        pass
    return pids


def get_tree_mem_mb(root_pids):
    if isinstance(root_pids, int):
        root_pids = [root_pids]
    seen = set()
    total_pss = 0
    for rp in root_pids:
        for pid in get_tree_pids(rp):
            if pid not in seen:
                seen.add(pid)
                try:
                    with open(f"/proc/{pid}/smaps_rollup") as f:
                        for line in f:
                            if line.startswith("Pss:"):
                                total_pss += int(line.split()[1])
                                break
                except Exception:
                    pass
    return total_pss / 1024.0


class MemorySampler:
    def __init__(self, pids):
        self.pids = [pids] if isinstance(pids, int) else list(pids)
        self.stop_ev = threading.Event()
        self.peak_mb = 0.0
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.peak_mb = get_tree_mem_mb(self.pids)
        self.thread.start()

    def _run(self):
        while not self.stop_ev.is_set():
            m = get_tree_mem_mb(self.pids)
            if m > self.peak_mb:
                self.peak_mb = m
            time.sleep(0.02)

    def stop(self):
        self.stop_ev.set()
        self.thread.join(timeout=2.0)
        return self.peak_mb


def resp_cmd(port, *args, timeout=10.0):
    buf = f"*{len(args)}\r\n".encode()
    for a in args:
        b = a.encode() if isinstance(a, str) else a
        buf += f"${len(b)}\r\n".encode() + b + b"\r\n"
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.settimeout(timeout)
    s.sendall(buf)
    data = s.recv(65536)
    s.close()
    return data.decode("utf-8", errors="replace")


def wait_ready(port, timeout=180.0):
    t0 = time.perf_counter()
    deadline = t0 + timeout
    while time.perf_counter() < deadline:
        try:
            if "+PONG" in resp_cmd(port, "PING", timeout=0.5):
                return time.perf_counter() - t0
        except Exception:
            pass
        time.sleep(0.02)
    raise TimeoutError(f"Server on port {port} did not become ready")


def get_dbsize(port):
    m = re.search(r":(\d+)", resp_cmd(port, "DBSIZE"))
    return int(m.group(1)) if m else -1


def get_info_persistence(port):
    kv = {}
    for line in resp_cmd(port, "INFO", "persistence").splitlines():
        if ":" in line and not line.startswith("#") and not line.startswith("$"):
            k, v = line.split(":", 1)
            kv[k.strip()] = v.strip()
    return kv


def dir_aof_size_mb(work_dir):
    total = 0
    for root, _, files in os.walk(work_dir):
        for fn in files:
            if ".aof" in fn and ".tmp" not in fn:
                total += os.path.getsize(os.path.join(root, fn))
    return total / (1024.0 * 1024.0)


def trigger_and_wait_bgrewriteaof(port):
    t0 = time.perf_counter()
    resp = resp_cmd(port, "BGREWRITEAOF", timeout=30.0)
    if resp.startswith("-"):
        raise RuntimeError(f"BGREWRITEAOF failed: {resp.strip()}")
    deadline = t0 + 300.0
    saw = False
    while time.perf_counter() < deadline:
        info = get_info_persistence(port)
        in_prog = info.get("aof_rewrite_in_progress")
        if in_prog == "1":
            saw = True
        elif in_prog == "0" and (saw or time.perf_counter() - t0 > 0.3):
            return time.perf_counter() - t0
        time.sleep(0.02)
    raise TimeoutError("BGREWRITEAOF did not complete within 300s")


def stop_server(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def run_memtier_set(port, trigger_rewrite=False, key_max=KEY_COUNT, threads=8, conns=4):
    json_path = os.path.join(WORK_ROOT, f"mt_aof_{port}_{int(time.time()*1000000)}.json")
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1",
        "-p", str(port),
        "-t", str(threads),
        "-c", str(conns),
        "--test-time", str(TEST_SECS),
        "--pipeline", "8",
        "--ratio", "1:0",
        "-d", str(DATA_SIZE),
        "-R",
        "--key-minimum", "1",
        "--key-maximum", str(key_max),
        "--key-pattern", "R:R",
        "--hide-histogram",
        "--json-out-file", json_path,
    ]
    rw_res = {}
    rw_err = []

    def _bg():
        try:
            time.sleep(1.5)
            rw_res["elapsed_sec"] = round(trigger_and_wait_bgrewriteaof(port), 3)
        except Exception as e:
            rw_err.append(str(e))

    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    t = None
    if trigger_rewrite:
        t = threading.Thread(target=_bg, daemon=True)
        t.start()
    proc.wait()
    if t:
        t.join(timeout=300.0)
    if rw_err:
        raise RuntimeError(rw_err[0])

    with open(json_path) as f:
        data = json.load(f)
    os.remove(json_path)
    totals = data["ALL STATS"]["Totals"]
    pcts = totals.get("Percentile Latencies", {})
    avg_lat = float(totals["Average Latency"])
    return {
        "ops_sec": round(float(totals["Ops/sec"]), 1),
        "p50_ms": round(float(pcts.get("p50.00", pcts.get("50.000", avg_lat))), 3),
        "p99_ms": round(float(pcts.get("p99.00", pcts.get("99.000", avg_lat))), 3),
        "p99_9_ms": round(float(pcts.get("p99.90", pcts.get("99.900", avg_lat))), 3),
    }, rw_res


def benchmark_single(name, launch_cmd_fn, work_dir):
    print(f"\n>>> Benchmarking {name} ({CORES} cores, {KEY_COUNT:,} x {DATA_SIZE}B AOF)...")
    if os.path.exists(work_dir):
        shutil.rmtree(work_dir)
    os.makedirs(work_dir, exist_ok=True)

    proc = subprocess.Popen(
        launch_cmd_fn(work_dir), cwd=work_dir, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        wait_ready(PORT, timeout=15.0)
        # Disable automatic AOF rewrite so Phase 2 triggers BGREWRITEAOF deterministically
        try:
            resp_cmd(PORT, "CONFIG", "SET", "auto-aof-rewrite-percentage", "0")
        except Exception:
            pass
        # Populate 500K x 1KB keys
        per_client = KEY_COUNT // (8 * 4)
        subprocess.run(
            [
                "taskset", "-c", CLIENT_CPUS,
                MEMTIER_BIN,
                "-s", "127.0.0.1", "-p", str(PORT),
                "-t", "8", "-c", "4", "-n", str(per_client),
                "--key-minimum", "1", "--key-maximum", str(KEY_COUNT),
                "--key-pattern", "P:P", "--ratio", "1:0",
                "-d", str(DATA_SIZE), "-R", "--pipeline", "32", "--hide-histogram",
            ],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True,
        )
        time.sleep(1.0)

        # 1. Steady-state AOF write (everysec)
        base_m, _ = run_memtier_set(PORT, trigger_rewrite=False)
        print(
            f"    [1] Steady AOF (everysec): {base_m['ops_sec']:>10,.0f} ops/s | "
            f"p99 {base_m['p99_ms']:.2f}ms | p99.9 {base_m['p99_9_ms']:.2f}ms"
        )

        # 2. Active BGREWRITEAOF under write load
        time.sleep(0.5)
        base_pss = get_tree_mem_mb(proc.pid)
        sampler = MemorySampler(proc.pid)
        sampler.start()
        act_m, rw = run_memtier_set(PORT, trigger_rewrite=True)
        peak_pss = sampler.stop()
        ret = act_m["ops_sec"] / base_m["ops_sec"] * 100.0 if base_m["ops_sec"] else 0.0
        aof_mb = dir_aof_size_mb(work_dir)
        print(
            f"    [2] Active BGREWRITEAOF:   {act_m['ops_sec']:>10,.0f} ops/s ({ret:.1f}% ret) | "
            f"p99 {act_m['p99_ms']:.2f}ms | p99.9 {act_m['p99_9_ms']:.2f}ms | "
            f"rw {rw['elapsed_sec']:.2f}s | PSS {base_pss:.0f}->{peak_pss:.0f}MB (+{peak_pss-base_pss:.1f}MB)"
        )
    finally:
        stop_server(proc)

    # 3. Cold Startup AOF Replay
    time.sleep(0.5)
    t0 = time.perf_counter()
    proc2 = subprocess.Popen(
        launch_cmd_fn(work_dir), cwd=work_dir, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        wait_ready(PORT, timeout=180.0)
        load_sec = time.perf_counter() - t0
        loaded = get_dbsize(PORT)
        load_mb_s = aof_mb / load_sec if load_sec > 0 else 0.0
        print(
            f"    [3] Cold AOF Replay:       {load_sec:.3f}s | {loaded:,} keys | "
            f"{aof_mb:.1f} MB ({load_mb_s:.1f} MB/s)"
        )
    finally:
        stop_server(proc2)
        shutil.rmtree(work_dir, ignore_errors=True)

    return {
        "steady_aof": base_m,
        "active_bgrewriteaof": {
            **act_m,
            "retention_pct": round(ret, 1),
            "rewrite_sec": rw["elapsed_sec"],
            "base_pss_mb": round(base_pss, 1),
            "peak_pss_mb": round(peak_pss, 1),
            "delta_pss_mb": round(peak_pss - base_pss, 1),
        },
        "cold_replay": {
            "elapsed_sec": round(load_sec, 3),
            "loaded_keys": loaded,
            "aof_size_mb": round(aof_mb, 1),
            "throughput_mb_s": round(load_mb_s, 1),
        },
    }


def main():
    os.makedirs(WORK_ROOT, exist_ok=True)
    rudis_ver = _bin_version(RUDIS_BIN, r"(rudis [^\n]+)")
    vk_ver = _bin_version(VALKEY_BIN, r"v=([\d.]+)")
    print("=" * 94)
    print(f"  AOF PERSISTENCE BENCHMARK: RUDIS vs. VALKEY (8 CORES, {KEY_COUNT:,} x {DATA_SIZE}B)")
    print(f"  Storage: {WORK_ROOT} | Versions: {rudis_ver} | Valkey {vk_ver}")
    print("=" * 94)

    results = {
        "meta": {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "cores": CORES,
            "key_count": KEY_COUNT,
            "data_size_bytes": DATA_SIZE,
            "versions": {"rudis": rudis_ver, "valkey": vk_ver},
        },
        "engines": {},
    }

    results["engines"]["Rudis_AOF"] = benchmark_single(
        "Rudis 0.1.0 (AOF everysec)",
        lambda d: [
            "taskset", "-c", SERVER_CPUS,
            RUDIS_BIN,
            "--port", str(PORT),
            "--threads", str(CORES),
            "--no-pin",
            "--dir", d,
            "--appendonly", "yes",
            "--save", "",
        ],
        os.path.join(WORK_ROOT, "rudis"),
    )

    if os.path.exists(VALKEY_BIN):
        results["engines"]["Valkey_1x8_AOF"] = benchmark_single(
            f"Valkey {vk_ver} (1x8 AOF everysec)",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                VALKEY_BIN,
                "--port", str(PORT),
                "--dir", d,
                "--appendonly", "yes",
                "--appendfsync", "everysec",
                "--auto-aof-rewrite-percentage", "0",
                "--save", "",
                "--io-threads", str(CORES),
                "--io-threads-do-reads", "yes",
                "--protected-mode", "no",
            ],
            os.path.join(WORK_ROOT, "valkey"),
        )

    shutil.rmtree(WORK_ROOT, ignore_errors=True)
    out_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "docs/benchmarks/results/benchmark_aof_results.json",
    )
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n[+] Full results saved to {out_path}")


if __name__ == "__main__":
    main()
