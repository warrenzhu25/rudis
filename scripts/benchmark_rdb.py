#!/usr/bin/env python3
"""
RDB Snapshot & Load Benchmark Suite: Rudis vs. Dragonfly vs. Valkey.

Measures on a realistic 1,000,000 x 1 KB random-data (~1 GB) dataset on real disk:
  1. Idle BGSAVE: wall-clock time, file size, write throughput (MB/s), peak PSS delta
  2. Baseline Write Load: 10s heavy SET overwrite workload (no persistence)
  3. Active-Load BGSAVE: same 10s heavy SET overwrite workload with BGSAVE triggered at t=1.5s
     (captures throughput retention, real p50/p99/p99.9 latency, save time, and CoW PSS spike)
  4. Cold Startup RDB Load: restart server from the saved snapshot and time until PING + DBSIZE

Default CPU pinning uses physical cores 0-7 (client) and 8-15 (server), leaving cores 24-31/56-63
untouched. Override via env vars: SERVER_CPUS, CLIENT_CPUS, CORES, KEY_COUNT, DATA_SIZE.
"""

import glob
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time

RUDIS_BIN = os.environ.get(
    "RUDIS_BIN", "/usr/local/google/home/warrenzhu/github/rudis/target/release/rudis"
)
DRAGONFLY_BIN = os.environ.get("DRAGONFLY_BIN", "/usr/local/google/home/warrenzhu/dragonfly")
VALKEY_BIN = os.environ.get(
    "VALKEY_BIN", "/usr/local/google/home/warrenzhu/valkey-stable/src/valkey-server"
)
MEMTIER_BIN = os.environ.get(
    "MEMTIER_BIN", "/usr/local/google/home/warrenzhu/memtier_benchmark/memtier_benchmark"
)

SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-15")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")
CORES = int(os.environ.get("CORES", "8"))
PORT = int(os.environ.get("PORT", "6397"))

KEY_COUNT = int(os.environ.get("KEY_COUNT", "1000000"))
DATA_SIZE = int(os.environ.get("DATA_SIZE", "1024"))
TEST_TIME_SECS = int(os.environ.get("TEST_TIME_SECS", "10"))
CLIENT_THREADS = int(os.environ.get("CLIENT_THREADS", "8"))
CLIENT_CONNS = int(os.environ.get("CLIENT_CONNS", "4"))
PIPELINE = int(os.environ.get("PIPELINE", "8"))

WORK_ROOT = os.environ.get("WORK_ROOT", f"/var/tmp/rudis_rdb_bench_{os.getpid()}")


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
    """Returns [root_pid] plus any direct child PIDs (e.g., Valkey's forked BGSAVE child)."""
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


def get_pid_pss_rss_kb(pid):
    """Returns (Pss_kb, Rss_kb) for a single PID using smaps_rollup (fallback: status VmRSS)."""
    pss = 0
    rss = 0
    try:
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Pss:"):
                    pss = int(line.split()[1])
                elif line.startswith("Rss:"):
                    rss = int(line.split()[1])
        if pss > 0 or rss > 0:
            return pss, rss
    except Exception:
        pass
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1])
                    return rss, rss
    except Exception:
        pass
    return 0, 0


def get_tree_mem_mb(root_pids):
    """Returns total physical memory (sum of PSS across parent(s) + forked children) in MB."""
    if isinstance(root_pids, int):
        root_pids = [root_pids]
    seen = set()
    total_pss = 0
    for rp in root_pids:
        for pid in get_tree_pids(rp):
            if pid not in seen:
                seen.add(pid)
                pss, _ = get_pid_pss_rss_kb(pid)
                total_pss += pss
    return total_pss / 1024.0


class MemorySampler:
    """Background thread sampling total process-tree PSS every 20 ms."""

    def __init__(self, pids):
        self.pids = [pids] if isinstance(pids, int) else list(pids)
        self.stop_ev = threading.Event()
        self.peak_mb = 0.0
        self.samples = 0
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.peak_mb = get_tree_mem_mb(self.pids)
        self.thread.start()

    def _run(self):
        while not self.stop_ev.is_set():
            m = get_tree_mem_mb(self.pids)
            if m > self.peak_mb:
                self.peak_mb = m
            self.samples += 1
            time.sleep(0.02)

    def stop(self):
        self.stop_ev.set()
        self.thread.join(timeout=2.0)
        return self.peak_mb


def resp_cmd(port, *args, timeout=5.0):
    """Sends a RESP array command and reads the response."""
    buf = f"*{len(args)}\r\n".encode()
    for a in args:
        b = a.encode() if isinstance(a, str) else a
        buf += f"${len(b)}\r\n".encode() + b + b"\r\n"
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.settimeout(timeout)
    s.sendall(buf)
    chunks = []
    # Read initial chunk; for bulk strings read until complete
    data = s.recv(65536)
    chunks.append(data)
    if data.startswith(b"$"):
        crlf = data.find(b"\r\n")
        if crlf != -1:
            expected = int(data[1:crlf])
            if expected >= 0:
                total_needed = crlf + 2 + expected + 2
                got = len(data)
                while got < total_needed:
                    more = s.recv(65536)
                    if not more:
                        break
                    chunks.append(more)
                    got += len(more)
    s.close()
    return b"".join(chunks).decode("utf-8", errors="replace")


def wait_ready(port, timeout=180.0):
    """Polls PING every 10ms until +PONG is returned. Returns elapsed seconds."""
    t0 = time.perf_counter()
    deadline = t0 + timeout
    while time.perf_counter() < deadline:
        try:
            resp = resp_cmd(port, "PING", timeout=0.5)
            if "+PONG" in resp:
                return time.perf_counter() - t0
        except Exception:
            pass
        time.sleep(0.01)
    raise TimeoutError(f"Server on port {port} did not become ready within {timeout}s")


def get_dbsize(port):
    resp = resp_cmd(port, "DBSIZE")
    m = re.search(r":(\d+)", resp)
    return int(m.group(1)) if m else -1


def get_info_persistence(port):
    resp = resp_cmd(port, "INFO", "persistence")
    kv = {}
    for line in resp.splitlines():
        if ":" in line and not line.startswith("#") and not line.startswith("$"):
            k, v = line.split(":", 1)
            kv[k.strip()] = v.strip()
    return kv


def get_lastsave(port):
    resp = resp_cmd(port, "LASTSAVE")
    m = re.search(r":(\d+)", resp)
    return int(m.group(1)) if m else 0


def dir_snapshot_size_mb(work_dir):
    total = 0
    for root, _, files in os.walk(work_dir):
        for fn in files:
            if fn.endswith((".rdb", ".dfs")) and ".tmp." not in fn:
                total += os.path.getsize(os.path.join(root, fn))
    return total / (1024.0 * 1024.0)


def trigger_and_wait_bgsave(port, work_dir, is_dragonfly=False):
    """Issues BGSAVE and waits until snapshot finishes. Returns (elapsed_sec, size_mb)."""
    prev_lastsave = get_lastsave(port)
    prev_df_save = get_info_persistence(port).get("last_success_save", "0") if is_dragonfly else "0"
    t0 = time.perf_counter()
    resp = resp_cmd(port, "BGSAVE", timeout=30.0)
    if resp.startswith("-"):
        raise RuntimeError(f"BGSAVE failed: {resp.strip()}")

    deadline = t0 + 300.0
    saw_in_progress = False
    while time.perf_counter() < deadline:
        info = get_info_persistence(port)
        if is_dragonfly:
            # Dragonfly v1.39 leaves rdb_bgsave_in_progress=1 even after save finishes;
            # use `saving` (0/1) and `last_success_save` timestamp instead.
            saving = info.get("saving")
            cur_df_save = info.get("last_success_save", "0")
            if saving == "1":
                saw_in_progress = True
            elif saving == "0" and (
                saw_in_progress or (cur_df_save != "0" and cur_df_save != prev_df_save)
            ):
                size_mb = dir_snapshot_size_mb(work_dir)
                if size_mb > 1.0:
                    elapsed = time.perf_counter() - t0
                    return elapsed, size_mb
        else:
            in_prog = info.get("rdb_bgsave_in_progress")
            if in_prog == "1":
                saw_in_progress = True
            elif in_prog == "0":
                cur_lastsave = get_lastsave(port)
                if saw_in_progress or cur_lastsave > prev_lastsave:
                    size_mb = dir_snapshot_size_mb(work_dir)
                    if size_mb > 1.0:
                        elapsed = time.perf_counter() - t0
                        return elapsed, size_mb
        time.sleep(0.02)
    raise TimeoutError("BGSAVE did not complete within 300s")


def populate_dataset(port):
    """Pre-populates KEY_COUNT keys with DATA_SIZE-byte random values."""
    print(f"    [*] Populating {KEY_COUNT:,} x {DATA_SIZE}B random-data keys...")
    t0 = time.perf_counter()
    # 8 threads x 4 conns = 32 clients; total requests = KEY_COUNT
    per_client = KEY_COUNT // (8 * 4)
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1",
        "-p", str(port),
        "-t", "8",
        "-c", "4",
        "-n", str(per_client),
        "--key-minimum", "1",
        "--key-maximum", str(KEY_COUNT),
        "--key-pattern", "P:P",
        "--ratio", "1:0",
        "-d", str(DATA_SIZE),
        "-R",
        "--pipeline", "32",
        "--hide-histogram",
    ]
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    dbsize = get_dbsize(port)
    print(f"    [*] Populated {dbsize:,} keys in {time.perf_counter() - t0:.2f}s")
    return dbsize


def run_memtier_write(port, trigger_bgsave=False, work_dir=None, is_dragonfly=False):
    """Runs 10s heavy SET overwrite workload, optionally triggering BGSAVE at t=1.5s."""
    json_path = os.path.join(WORK_ROOT, f"memtier_{int(time.time()*1000)}.json")
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1",
        "-p", str(port),
        "-t", str(CLIENT_THREADS),
        "-c", str(CLIENT_CONNS),
        "--test-time", str(TEST_TIME_SECS),
        "--pipeline", str(PIPELINE),
        "--ratio", "1:0",
        "-d", str(DATA_SIZE),
        "-R",
        "--key-minimum", "1",
        "--key-maximum", str(KEY_COUNT),
        "--key-pattern", "R:R",
        "--hide-histogram",
        "--json-out-file", json_path,
    ]
    bgsave_result = {}
    bgsave_err = []

    def _bg():
        try:
            time.sleep(1.5)
            elapsed, size_mb = trigger_and_wait_bgsave(port, work_dir, is_dragonfly=is_dragonfly)
            bgsave_result["elapsed_sec"] = round(elapsed, 3)
            bgsave_result["size_mb"] = round(size_mb, 2)
        except Exception as e:
            bgsave_err.append(str(e))

    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    bg_thread = None
    if trigger_bgsave:
        bg_thread = threading.Thread(target=_bg, daemon=True)
        bg_thread.start()

    proc.wait()
    if bg_thread:
        bg_thread.join(timeout=300.0)
    if bgsave_err:
        raise RuntimeError(f"Active BGSAVE error: {bgsave_err[0]}")

    with open(json_path) as f:
        data = json.load(f)
    os.remove(json_path)

    totals = data["ALL STATS"]["Totals"]
    pcts = totals.get("Percentile Latencies", {})
    avg_lat = float(totals["Average Latency"])
    metrics = {
        "ops_sec": round(float(totals["Ops/sec"]), 1),
        "avg_lat_ms": round(avg_lat, 3),
        "p50_ms": round(float(pcts.get("p50.00", pcts.get("50.000", avg_lat))), 3),
        "p99_ms": round(float(pcts.get("p99.00", pcts.get("99.000", avg_lat))), 3),
        "p99_9_ms": round(float(pcts.get("p99.90", pcts.get("99.900", avg_lat))), 3),
    }
    return metrics, bgsave_result if trigger_bgsave else None


def stop_server(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def benchmark_engine(name, launch_cmd_fn, work_dir, is_dragonfly=False):
    print(f"\n>>> Benchmarking {name} ({CORES} cores, {KEY_COUNT:,} x {DATA_SIZE}B random keys)...")
    if os.path.exists(work_dir):
        shutil.rmtree(work_dir)
    os.makedirs(work_dir, exist_ok=True)

    proc = subprocess.Popen(
        launch_cmd_fn(work_dir),
        cwd=work_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready(PORT, timeout=15.0)
        dbsize = populate_dataset(PORT)
        time.sleep(1.0)

        # Phase 1: Idle BGSAVE
        base_pss = get_tree_mem_mb(proc.pid)
        sampler = MemorySampler(proc.pid)
        sampler.start()
        idle_sec, rdb_size_mb = trigger_and_wait_bgsave(PORT, work_dir, is_dragonfly=is_dragonfly)
        idle_peak_pss = sampler.stop()
        idle_mb_s = rdb_size_mb / idle_sec if idle_sec > 0 else 0.0
        print(
            f"    [1] Idle BGSAVE: {idle_sec:.3f}s | {rdb_size_mb:.1f} MB ({idle_mb_s:.1f} MB/s) | "
            f"PSS {base_pss:.1f} -> {idle_peak_pss:.1f} MB (+{idle_peak_pss - base_pss:.1f} MB)"
        )

        # Preserve a clean copy of the snapshot files for Phase 4 (cold load)
        snap_backup = work_dir + "_snap_backup"
        if os.path.exists(snap_backup):
            shutil.rmtree(snap_backup)
        os.makedirs(snap_backup, exist_ok=True)
        for fn in os.listdir(work_dir):
            if fn.endswith((".rdb", ".dfs")) and ".tmp." not in fn:
                shutil.copy2(os.path.join(work_dir, fn), os.path.join(snap_backup, fn))

        # Phase 2: Baseline 10s write load (no BGSAVE)
        time.sleep(0.5)
        base_load_pss = get_tree_mem_mb(proc.pid)
        sampler = MemorySampler(proc.pid)
        sampler.start()
        base_metrics, _ = run_memtier_write(PORT, trigger_bgsave=False)
        base_load_peak_pss = sampler.stop()
        print(
            f"    [2] Baseline SET: {base_metrics['ops_sec']:,.0f} ops/s | "
            f"p50 {base_metrics['p50_ms']:.2f}ms | p99 {base_metrics['p99_ms']:.2f}ms | "
            f"p99.9 {base_metrics['p99_9_ms']:.2f}ms | PSS peak {base_load_peak_pss:.1f} MB"
        )

        # Phase 3: Active-Load BGSAVE (same 10s heavy SET overwrites + BGSAVE at t=1.5s)
        time.sleep(0.5)
        active_base_pss = get_tree_mem_mb(proc.pid)
        sampler = MemorySampler(proc.pid)
        sampler.start()
        active_metrics, active_bg = run_memtier_write(
            PORT, trigger_bgsave=True, work_dir=work_dir, is_dragonfly=is_dragonfly
        )
        active_peak_pss = sampler.stop()
        retention = (
            (active_metrics["ops_sec"] / base_metrics["ops_sec"] * 100.0)
            if base_metrics["ops_sec"] > 0
            else 0.0
        )
        print(
            f"    [3] Active BGSAVE: {active_metrics['ops_sec']:,.0f} ops/s ({retention:.1f}% ret) | "
            f"p50 {active_metrics['p50_ms']:.2f}ms | p99 {active_metrics['p99_ms']:.2f}ms | "
            f"p99.9 {active_metrics['p99_9_ms']:.2f}ms | save {active_bg['elapsed_sec']:.3f}s | "
            f"PSS {active_base_pss:.1f} -> {active_peak_pss:.1f} MB (+{active_peak_pss - active_base_pss:.1f} MB)"
        )
    finally:
        stop_server(proc)

    # Phase 4: Cold Startup RDB Load (from clean backup of Phase 1 snapshot)
    shutil.rmtree(work_dir, ignore_errors=True)
    shutil.move(snap_backup, work_dir)
    time.sleep(0.5)

    t_start = time.perf_counter()
    proc2 = subprocess.Popen(
        launch_cmd_fn(work_dir),
        cwd=work_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready(PORT, timeout=180.0)
        load_sec = time.perf_counter() - t_start
        loaded_keys = get_dbsize(PORT)
        post_load_pss = get_tree_mem_mb(proc2.pid)
        load_mb_s = rdb_size_mb / load_sec if load_sec > 0 else 0.0
        load_keys_s = loaded_keys / load_sec if load_sec > 0 else 0.0
        print(
            f"    [4] Startup Load: {load_sec:.3f}s | {loaded_keys:,} keys "
            f"({load_mb_s:.1f} MB/s, {load_keys_s:,.0f} keys/s) | PSS {post_load_pss:.1f} MB"
        )
    finally:
        stop_server(proc2)
        shutil.rmtree(work_dir, ignore_errors=True)

    return {
        "dbsize": dbsize,
        "idle_bgsave": {
            "elapsed_sec": round(idle_sec, 3),
            "size_mb": round(rdb_size_mb, 2),
            "throughput_mb_s": round(idle_mb_s, 1),
            "base_pss_mb": round(base_pss, 1),
            "peak_pss_mb": round(idle_peak_pss, 1),
            "delta_pss_mb": round(idle_peak_pss - base_pss, 1),
        },
        "baseline_set": {
            **base_metrics,
            "base_pss_mb": round(base_load_pss, 1),
            "peak_pss_mb": round(base_load_peak_pss, 1),
        },
        "active_bgsave": {
            **active_metrics,
            "throughput_retention_pct": round(retention, 1),
            "save_elapsed_sec": active_bg["elapsed_sec"],
            "save_size_mb": active_bg["size_mb"],
            "base_pss_mb": round(active_base_pss, 1),
            "peak_pss_mb": round(active_peak_pss, 1),
            "delta_pss_mb": round(active_peak_pss - active_base_pss, 1),
        },
        "startup_load": {
            "elapsed_sec": round(load_sec, 3),
            "loaded_keys": loaded_keys,
            "throughput_mb_s": round(load_mb_s, 1),
            "keys_per_sec": round(load_keys_s, 0),
            "post_load_pss_mb": round(post_load_pss, 1),
        },
    }


def benchmark_valkey_multiprocess(num_procs, base_work_dir):
    """
    Benchmarks multi-process Valkey deployment on one VM: `num_procs` independent Valkey
    processes sharing SERVER_CPUS (1 process per core budget), each owning KEY_COUNT/num_procs
    keys, with `num_procs` parallel memtier processes matching total client concurrency.
    """
    name = f"Valkey {num_procs}x1 (Multi-Process RDB)"
    print(f"\n>>> Benchmarking {name} ({CORES} cores, {KEY_COUNT:,} x {DATA_SIZE}B random keys)...")
    if os.path.exists(base_work_dir):
        shutil.rmtree(base_work_dir)
    os.makedirs(base_work_dir, exist_ok=True)

    keys_per_proc = KEY_COUNT // num_procs
    ports = [PORT + 10 + i for i in range(num_procs)]
    dirs = [os.path.join(base_work_dir, f"node_{i}") for i in range(num_procs)]
    for d in dirs:
        os.makedirs(d, exist_ok=True)

    def _launch_all(target_dirs):
        procs = []
        for i in range(num_procs):
            cmd = [
                "taskset", "-c", SERVER_CPUS,
                VALKEY_BIN,
                "--port", str(ports[i]),
                "--dir", target_dirs[i],
                "--dbfilename", "dump.rdb",
                "--save", "",
                "--appendonly", "no",
                "--io-threads", "1",
                "--protected-mode", "no",
            ]
            procs.append(
                subprocess.Popen(cmd, cwd=target_dirs[i], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            )
        return procs

    def _stop_all(procs):
        for p in procs:
            stop_server(p)

    def _run_parallel_bgsave():
        t0 = time.perf_counter()
        errs = []
        sizes = [0.0] * num_procs

        def _one(idx):
            try:
                _, sz = trigger_and_wait_bgsave(ports[idx], dirs[idx], is_dragonfly=False)
                sizes[idx] = sz
            except Exception as e:
                errs.append(f"node_{idx}: {e}")

        threads = [threading.Thread(target=_one, args=(i,), daemon=True) for i in range(num_procs)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=300.0)
        if errs:
            raise RuntimeError("; ".join(errs))
        return time.perf_counter() - t0, sum(sizes)

    def _run_parallel_memtier(trigger_bgsave=False):
        json_paths = [
            os.path.join(WORK_ROOT, f"memtier_mp_{i}_{int(time.time()*1000)}.json")
            for i in range(num_procs)
        ]
        mprocs = []
        for i in range(num_procs):
            cmd = [
                "taskset", "-c", CLIENT_CPUS,
                MEMTIER_BIN,
                "-s", "127.0.0.1",
                "-p", str(ports[i]),
                "-t", "1",
                "-c", str(CLIENT_CONNS),
                "--test-time", str(TEST_TIME_SECS),
                "--pipeline", str(PIPELINE),
                "--ratio", "1:0",
                "-d", str(DATA_SIZE),
                "-R",
                "--key-minimum", "1",
                "--key-maximum", str(keys_per_proc),
                "--key-pattern", "R:R",
                "--hide-histogram",
                "--json-out-file", json_paths[i],
            ]
            mprocs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

        bg_res = {}
        bg_err = []

        def _bg():
            try:
                time.sleep(1.5)
                el, sz = _run_parallel_bgsave()
                bg_res["elapsed_sec"] = round(el, 3)
                bg_res["size_mb"] = round(sz, 2)
            except Exception as e:
                bg_err.append(str(e))

        bg_thread = None
        if trigger_bgsave:
            bg_thread = threading.Thread(target=_bg, daemon=True)
            bg_thread.start()

        for mp in mprocs:
            mp.wait()
        if bg_thread:
            bg_thread.join(timeout=300.0)
        if bg_err:
            raise RuntimeError(f"Active MP BGSAVE error: {bg_err[0]}")

        total_ops = 0.0
        avg_lats, p50s, p99s, p999s = [], [], [], []
        for jp in json_paths:
            with open(jp) as f:
                data = json.load(f)
            os.remove(jp)
            totals = data["ALL STATS"]["Totals"]
            pcts = totals.get("Percentile Latencies", {})
            avg_lat = float(totals["Average Latency"])
            total_ops += float(totals["Ops/sec"])
            avg_lats.append(avg_lat)
            p50s.append(float(pcts.get("p50.00", pcts.get("50.000", avg_lat))))
            p99s.append(float(pcts.get("p99.00", pcts.get("99.000", avg_lat))))
            p999s.append(float(pcts.get("p99.90", pcts.get("99.900", avg_lat))))

        metrics = {
            "ops_sec": round(total_ops, 1),
            "avg_lat_ms": round(sum(avg_lats) / len(avg_lats), 3),
            "p50_ms": round(sum(p50s) / len(p50s), 3),
            "p99_ms": round(max(p99s), 3),
            "p99_9_ms": round(max(p999s), 3),
        }
        return metrics, bg_res if trigger_bgsave else None

    procs = _launch_all(dirs)
    pids = [p.pid for p in procs]
    try:
        for port in ports:
            wait_ready(port, timeout=15.0)

        # Populate all 8 processes in parallel
        print(f"    [*] Populating {num_procs} x {keys_per_proc:,} = {KEY_COUNT:,} x {DATA_SIZE}B random keys...")
        t_pop = time.perf_counter()
        pop_procs = []
        per_client = keys_per_proc // CLIENT_CONNS
        for i in range(num_procs):
            cmd = [
                "taskset", "-c", CLIENT_CPUS,
                MEMTIER_BIN,
                "-s", "127.0.0.1",
                "-p", str(ports[i]),
                "-t", "1",
                "-c", str(CLIENT_CONNS),
                "-n", str(per_client),
                "--key-minimum", "1",
                "--key-maximum", str(keys_per_proc),
                "--key-pattern", "P:P",
                "--ratio", "1:0",
                "-d", str(DATA_SIZE),
                "-R",
                "--pipeline", "32",
                "--hide-histogram",
            ]
            pop_procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        for pp in pop_procs:
            pp.wait()
        dbsize = sum(get_dbsize(p) for p in ports)
        print(f"    [*] Populated {dbsize:,} keys across {num_procs} procs in {time.perf_counter() - t_pop:.2f}s")
        time.sleep(1.0)

        # Phase 1: Idle BGSAVE (all 8 concurrently)
        base_pss = get_tree_mem_mb(pids)
        sampler = MemorySampler(pids)
        sampler.start()
        idle_sec, rdb_size_mb = _run_parallel_bgsave()
        idle_peak_pss = sampler.stop()
        idle_mb_s = rdb_size_mb / idle_sec if idle_sec > 0 else 0.0
        print(
            f"    [1] Idle BGSAVE (8x parallel): {idle_sec:.3f}s | {rdb_size_mb:.1f} MB ({idle_mb_s:.1f} MB/s) | "
            f"PSS {base_pss:.1f} -> {idle_peak_pss:.1f} MB (+{idle_peak_pss - base_pss:.1f} MB)"
        )

        # Backup all 8 dump.rdb files for Phase 4
        backup_root = base_work_dir + "_snap_backup"
        if os.path.exists(backup_root):
            shutil.rmtree(backup_root)
        backup_dirs = [os.path.join(backup_root, f"node_{i}") for i in range(num_procs)]
        for i, bd in enumerate(backup_dirs):
            os.makedirs(bd, exist_ok=True)
            shutil.copy2(os.path.join(dirs[i], "dump.rdb"), os.path.join(bd, "dump.rdb"))

        # Phase 2: Baseline 10s write load
        time.sleep(0.5)
        base_load_pss = get_tree_mem_mb(pids)
        sampler = MemorySampler(pids)
        sampler.start()
        base_metrics, _ = _run_parallel_memtier(trigger_bgsave=False)
        base_load_peak_pss = sampler.stop()
        print(
            f"    [2] Baseline SET: {base_metrics['ops_sec']:,.0f} ops/s | "
            f"p50 {base_metrics['p50_ms']:.2f}ms | p99 {base_metrics['p99_ms']:.2f}ms | "
            f"p99.9 {base_metrics['p99_9_ms']:.2f}ms | PSS peak {base_load_peak_pss:.1f} MB"
        )

        # Phase 3: Active-Load BGSAVE (all 8 simultaneously under write load)
        time.sleep(0.5)
        active_base_pss = get_tree_mem_mb(pids)
        sampler = MemorySampler(pids)
        sampler.start()
        active_metrics, active_bg = _run_parallel_memtier(trigger_bgsave=True)
        active_peak_pss = sampler.stop()
        retention = (
            (active_metrics["ops_sec"] / base_metrics["ops_sec"] * 100.0)
            if base_metrics["ops_sec"] > 0
            else 0.0
        )
        print(
            f"    [3] Active BGSAVE (8x parallel): {active_metrics['ops_sec']:,.0f} ops/s ({retention:.1f}% ret) | "
            f"p50 {active_metrics['p50_ms']:.2f}ms | p99 {active_metrics['p99_ms']:.2f}ms | "
            f"p99.9 {active_metrics['p99_9_ms']:.2f}ms | save {active_bg['elapsed_sec']:.3f}s | "
            f"PSS {active_base_pss:.1f} -> {active_peak_pss:.1f} MB (+{active_peak_pss - active_base_pss:.1f} MB)"
        )
    finally:
        _stop_all(procs)

    # Phase 4: Cold Startup RDB Load (all 8 procs simultaneously)
    shutil.rmtree(base_work_dir, ignore_errors=True)
    shutil.move(backup_root, base_work_dir)
    time.sleep(0.5)

    t_start = time.perf_counter()
    procs2 = _launch_all(dirs)
    pids2 = [p.pid for p in procs2]
    try:
        ready_threads = [
            threading.Thread(target=wait_ready, args=(p, 180.0), daemon=True) for p in ports
        ]
        for t in ready_threads:
            t.start()
        for t in ready_threads:
            t.join(timeout=180.0)
        load_sec = time.perf_counter() - t_start
        loaded_keys = sum(get_dbsize(p) for p in ports)
        post_load_pss = get_tree_mem_mb(pids2)
        load_mb_s = rdb_size_mb / load_sec if load_sec > 0 else 0.0
        load_keys_s = loaded_keys / load_sec if load_sec > 0 else 0.0
        print(
            f"    [4] Startup Load (8x parallel): {load_sec:.3f}s | {loaded_keys:,} keys "
            f"({load_mb_s:.1f} MB/s, {load_keys_s:,.0f} keys/s) | PSS {post_load_pss:.1f} MB"
        )
    finally:
        _stop_all(procs2)
        shutil.rmtree(base_work_dir, ignore_errors=True)

    return {
        "dbsize": dbsize,
        "idle_bgsave": {
            "elapsed_sec": round(idle_sec, 3),
            "size_mb": round(rdb_size_mb, 2),
            "throughput_mb_s": round(idle_mb_s, 1),
            "base_pss_mb": round(base_pss, 1),
            "peak_pss_mb": round(idle_peak_pss, 1),
            "delta_pss_mb": round(idle_peak_pss - base_pss, 1),
        },
        "baseline_set": {
            **base_metrics,
            "base_pss_mb": round(base_load_pss, 1),
            "peak_pss_mb": round(base_load_peak_pss, 1),
        },
        "active_bgsave": {
            **active_metrics,
            "throughput_retention_pct": round(retention, 1),
            "save_elapsed_sec": active_bg["elapsed_sec"],
            "save_size_mb": active_bg["size_mb"],
            "base_pss_mb": round(active_base_pss, 1),
            "peak_pss_mb": round(active_peak_pss, 1),
            "delta_pss_mb": round(active_peak_pss - active_base_pss, 1),
        },
        "startup_load": {
            "elapsed_sec": round(load_sec, 3),
            "loaded_keys": loaded_keys,
            "throughput_mb_s": round(load_mb_s, 1),
            "keys_per_sec": round(load_keys_s, 0),
            "post_load_pss_mb": round(post_load_pss, 1),
        },
    }


def main():
    os.makedirs(WORK_ROOT, exist_ok=True)
    rudis_ver = _bin_version(RUDIS_BIN, r"(rudis [^\n]+)")
    df_ver = _bin_version(DRAGONFLY_BIN, r"dragonfly (?:\x1b\[[\d;]*m)?(v[\w.-]+)")
    vk_ver = _bin_version(VALKEY_BIN, r"v=([\d.]+)")

    print("=" * 92)
    print("  RDB SNAPSHOT & LOAD BENCHMARK: RUDIS vs. DRAGONFLY vs. VALKEY")
    print(
        f"  Dataset: {KEY_COUNT:,} x {DATA_SIZE}B random keys (~{KEY_COUNT*DATA_SIZE/(1024**3):.2f} GiB) | "
        f"Cores: {CORES} (server [{SERVER_CPUS}], client [{CLIENT_CPUS}])"
    )
    print(f"  Storage: {WORK_ROOT} | Versions: {rudis_ver} | Dragonfly {df_ver} | Valkey {vk_ver}")
    print("=" * 92)

    results = {
        "meta": {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "key_count": KEY_COUNT,
            "data_size_bytes": DATA_SIZE,
            "random_data": True,
            "cores": CORES,
            "server_cpus": SERVER_CPUS,
            "client_cpus": CLIENT_CPUS,
            "pipeline": PIPELINE,
            "client_threads": CLIENT_THREADS,
            "client_conns": CLIENT_CONNS,
            "test_time_secs": TEST_TIME_SECS,
            "versions": {
                "rudis": rudis_ver,
                "dragonfly": df_ver,
                "valkey": vk_ver,
            },
        },
        "engines": {},
    }

    # 1. Rudis (Standard Redis RDB v11, fork-less AofImage)
    results["engines"]["Rudis_RDB"] = benchmark_engine(
        "Rudis (RDB)",
        lambda d: [
            "taskset", "-c", SERVER_CPUS,
            RUDIS_BIN,
            "--port", str(PORT),
            "--threads", str(CORES),
            "--no-pin",
            "--dir", d,
            "--save", "",
        ],
        os.path.join(WORK_ROOT, "rudis"),
    )

    # 2. Valkey 8.1 (Standard Redis RDB, fork() CoW, io-threads=CORES)
    if os.path.exists(VALKEY_BIN):
        results["engines"]["Valkey_RDB"] = benchmark_engine(
            "Valkey (RDB, fork CoW)",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                VALKEY_BIN,
                "--port", str(PORT),
                "--dir", d,
                "--dbfilename", "dump.rdb",
                "--save", "",
                "--appendonly", "no",
                "--io-threads", str(CORES),
                "--io-threads-do-reads", "yes",
                "--protected-mode", "no",
            ],
            os.path.join(WORK_ROOT, "valkey"),
        )

        # 2b. Valkey 8x1 (Multi-process deployment on the same 8-core VM)
        results["engines"][f"Valkey_{CORES}x1_RDB"] = benchmark_valkey_multiprocess(
            CORES, os.path.join(WORK_ROOT, f"valkey_{CORES}x1")
        )

    # 3. Dragonfly (Standard Redis RDB compatibility mode)
    if os.path.exists(DRAGONFLY_BIN):
        results["engines"]["Dragonfly_RDB"] = benchmark_engine(
            "Dragonfly (RDB)",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                DRAGONFLY_BIN,
                "--port", str(PORT),
                f"--proactor_threads={CORES}",
                "--cache_mode=false",
                "--nodf_snapshot_format",
                "--dbfilename=dump.rdb",
                f"--dir={d}",
                "--logtostderr=false",
            ],
            os.path.join(WORK_ROOT, "dfly_rdb"),
            is_dragonfly=True,
        )

        # 4. Dragonfly (Native .dfs sharded snapshot format)
        results["engines"]["Dragonfly_DFS"] = benchmark_engine(
            "Dragonfly (Native DFS)",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                DRAGONFLY_BIN,
                "--port", str(PORT),
                f"--proactor_threads={CORES}",
                "--cache_mode=false",
                "--df_snapshot_format",
                "--dbfilename=dump",
                f"--dir={d}",
                "--logtostderr=false",
            ],
            os.path.join(WORK_ROOT, "dfly_dfs"),
            is_dragonfly=True,
        )

    shutil.rmtree(WORK_ROOT, ignore_errors=True)

    # Print summary table
    print("\n" + "=" * 118)
    print("                                   RDB BENCHMARK SUMMARY (1M x 1KB RANDOM DATA)")
    print("=" * 118)
    print(
        f"{'Engine':<16} | {'Idle Save':>10} | {'Save MB/s':>9} | {'Active SET':>12} | "
        f"{'Ret%':>6} | {'p99':>7} | {'p99.9':>7} | {'CoW +PSS':>9} | {'Cold Load':>10} | {'Load MB/s':>9}"
    )
    print("-" * 118)
    for eng, r in results["engines"].items():
        ib = r["idle_bgsave"]
        ab = r["active_bgsave"]
        sl = r["startup_load"]
        print(
            f"{eng:<16} | {ib['elapsed_sec']:>8.2f}s | {ib['throughput_mb_s']:>7.1f} | "
            f"{ab['ops_sec']:>10,.0f}/s | {ab['throughput_retention_pct']:>5.1f}% | "
            f"{ab['p99_ms']:>5.2f}ms | {ab['p99_9_ms']:>5.2f}ms | {ab['delta_pss_mb']:>+7.1f}MB | "
            f"{sl['elapsed_sec']:>8.2f}s | {sl['throughput_mb_s']:>7.1f}"
        )
    print("=" * 118)

    out_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "docs/benchmarks/results/benchmark_rdb_results.json",
    )
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n[+] Full results saved to {out_path}")


if __name__ == "__main__":
    main()
