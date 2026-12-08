#!/usr/bin/env python3
"""
Replication Full-Sync Under Live Write Load Benchmark:
Rudis (dual-channel ON, default) vs Rudis (dual-channel OFF) vs Valkey 9.2.0 vs Dragonfly v2.1.

Populates a master with an in-memory dataset, starts sustained live write traffic,
attaches a fresh replica via REPLICAOF, and measures:
- Full-sync wall-clock time (REPLICAOF -> master_link_status:up)
- Master peak memory growth (ΔPSS from /proc/<pid>/smaps_rollup) during full sync
- Master peak replication buffer bytes (INFO memory mem_total_replication_buffers)
- Master foreground write throughput & p99 latency during the sync window

Usage:
  RUDIS_BIN=./target/release/rudis \
  VALKEY_BIN=/path/to/valkey-server \
  DRAGONFLY_BIN=/path/to/dragonfly \
  MEMTIER_BIN=/path/to/memtier_benchmark \
  python3 -u scripts/benchmark_replication_dual_channel.py
"""

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time


def resp_cmd(sock, *args):
    buf = f"*{len(args)}\r\n".encode()
    for a in args:
        b = a.encode() if isinstance(a, str) else a
        buf += f"${len(b)}\r\n".encode() + b + b"\r\n"
    sock.sendall(buf)


def read_resp(sock, timeout=5.0):
    sock.settimeout(timeout)
    data = b""
    while True:
        chunk = sock.recv(65536)
        if not chunk:
            break
        data += chunk
        if data.startswith((b"+", b"-", b":")) and data.endswith(b"\r\n"):
            break
        if data.startswith(b"$"):
            nl = data.find(b"\r\n")
            if nl != -1:
                length = int(data[1:nl])
                if length < 0 or len(data) >= nl + 2 + length + 2:
                    break
        if len(chunk) < 65536 and data.endswith(b"\r\n"):
            break
    return data.decode(errors="replace")


def parse_info(raw):
    out = {}
    for line in raw.splitlines():
        if ":" in line and not line.startswith("#") and not line.startswith("$"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def read_pss_bytes(pid):
    try:
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Pss:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def wait_ready(port, timeout=15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=1.0)
            resp_cmd(s, "PING")
            if "PONG" in read_resp(s, 1.0):
                s.close()
                return True
            s.close()
        except OSError:
            time.sleep(0.1)
    return False


def populate_keys(port, count, val_size):
    s = socket.create_connection(("127.0.0.1", port), timeout=10.0)
    val = "x" * val_size
    batch = 500
    for start in range(0, count, batch):
        end = min(start + batch, count)
        pipe = bytearray()
        for i in range(start, end):
            k = f"k:{i:07d}"
            pipe += f"*3\r\n$3\r\nSET\r\n${len(k)}\r\n{k}\r\n${val_size}\r\n{val}\r\n".encode()
        s.sendall(pipe)
        need = 5 * (end - start)
        got = 0
        while got < need:
            chunk = s.recv(65536)
            if not chunk:
                break
            got += len(chunk)
    s.close()


def start_server(engine, binary, port, data_dir, threads, cpus, extra=None):
    cmd = ["taskset", "-c", cpus, binary]
    if engine.startswith("rudis"):
        cmd += [
            "--port", str(port),
            "--threads", str(threads),
            "--dir", data_dir,
            "--save", "",
            "--appendonly", "no",
            "--no-pin",
        ]
        if extra:
            cmd += extra
    elif engine == "valkey":
        cmd += [
            "--port", str(port),
            "--dir", data_dir,
            "--save", "",
            "--appendonly", "no",
            "--io-threads", str(threads),
            "--protected-mode", "no",
        ]
    elif engine == "dragonfly":
        cmd += [
            "--port", str(port),
            "--dir", data_dir,
            "--dbfilename", "",
            "--proactor_threads", str(threads),
            "--bind", "127.0.0.1",
            "--alsologtostderr=false",
        ]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def run_engine(name, binary, memtier_bin, keys, val_size, threads, master_cpus, replica_cpus, client_cpus):
    m_port, r_port = 16501, 16502
    extra = None
    if name == "rudis_dual_on":
        extra = ["--dual-channel-replication-enabled", "yes"]
    elif name == "rudis_dual_off":
        extra = ["--dual-channel-replication-enabled", "no"]

    with tempfile.TemporaryDirectory() as dm, tempfile.TemporaryDirectory() as dr:
        pm = start_server(name, binary, m_port, dm, threads, master_cpus, extra)
        pr = start_server(name, binary, r_port, dr, threads, replica_cpus, extra)
        try:
            if not wait_ready(m_port) or not wait_ready(r_port):
                raise RuntimeError(f"{name}: server failed to start")

            sm = socket.create_connection(("127.0.0.1", m_port), timeout=5.0)
            sr = socket.create_connection(("127.0.0.1", r_port), timeout=5.0)

            # Raise replica output buffer limit so single-channel doesn't disconnect
            # mid-benchmark (we want to measure the actual peak buffer growth).
            if not name.startswith("dragonfly"):
                resp_cmd(sm, "CONFIG", "SET", "client-output-buffer-limit", "replica 1gb 1gb 0")
                read_resp(sm)

            populate_keys(m_port, keys, val_size)
            time.sleep(0.5)

            base_pss = read_pss_bytes(pm.pid)
            resp_cmd(sm, "INFO", "memory")
            base_mem = parse_info(read_resp(sm))

            # Start sustained foreground write load on master.
            load_proc = subprocess.Popen(
                [
                    "taskset", "-c", client_cpus, memtier_bin,
                    "-s", "127.0.0.1", "-p", str(m_port),
                    "-t", "4", "-c", "8", "--pipeline=8",
                    "-d", str(val_size), "--key-maximum", str(keys),
                    "--key-prefix", "live:", "--ratio", "1:0",
                    "--test-time", "12", "--hide-histogram",
                ],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )
            time.sleep(1.0)

            t0 = time.monotonic()
            resp_cmd(sr, "REPLICAOF", "127.0.0.1", str(m_port))
            read_resp(sr)

            peak_pss = base_pss
            peak_repl_buf = 0
            peak_slave_buf = 0
            sync_ms = None
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                pss = read_pss_bytes(pm.pid)
                if pss > peak_pss:
                    peak_pss = pss
                resp_cmd(sm, "INFO", "memory")
                mi = parse_info(read_resp(sm))
                rb = int(mi.get("mem_total_replication_buffers", "0") or 0)
                sb = int(mi.get("mem_clients_slaves", "0") or 0)
                if rb > peak_repl_buf:
                    peak_repl_buf = rb
                if sb > peak_slave_buf:
                    peak_slave_buf = sb

                resp_cmd(sr, "INFO", "replication")
                ri = parse_info(read_resp(sr))
                if (
                    ri.get("master_link_status") == "up"
                    and ri.get("master_sync_in_progress", "0") == "0"
                ):
                    sync_ms = (time.monotonic() - t0) * 1000.0
                    break
                time.sleep(0.02)

            load_out, _ = load_proc.communicate(timeout=20)
            qps = p99_ms = 0.0
            for line in load_out.splitlines():
                if line.startswith("Totals"):
                    parts = line.split()
                    qps = float(parts[1])
                    p99_ms = float(parts[6])

            res = {
                "engine": name,
                "keys": keys,
                "val_size": val_size,
                "sync_ms": round(sync_ms, 1) if sync_ms is not None else None,
                "master_base_pss_mb": round(base_pss / (1024 * 1024), 2),
                "master_peak_delta_pss_mb": round((peak_pss - base_pss) / (1024 * 1024), 2),
                "master_peak_repl_buf_mb": round(peak_repl_buf / (1024 * 1024), 2),
                "master_peak_slave_buf_mb": round(peak_slave_buf / (1024 * 1024), 2),
                "foreground_write_qps": round(qps, 1),
                "foreground_write_p99_ms": round(p99_ms, 3),
            }
            sm.close()
            sr.close()
            return res
        finally:
            pm.terminate()
            pr.terminate()
            pm.wait()
            pr.wait()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--keys", type=int, default=400000)
    ap.add_argument("--val-size", type=int, default=256)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--master-cpus", default="0-5")
    ap.add_argument("--replica-cpus", default="6-11")
    ap.add_argument("--client-cpus", default="12-17")
    ap.add_argument("--out", default="docs/benchmarks/results/replication_dual_channel_results.json")
    args = ap.parse_args()

    rudis_bin = os.environ.get("RUDIS_BIN", "./target/release/rudis")
    valkey_bin = os.environ.get("VALKEY_BIN", "")
    dragonfly_bin = os.environ.get("DRAGONFLY_BIN", "")
    memtier_bin = os.environ.get("MEMTIER_BIN") or shutil.which("memtier_benchmark") or "memtier_benchmark"

    targets = [
        ("rudis_dual_on", rudis_bin),
        ("rudis_dual_off", rudis_bin),
    ]
    if valkey_bin and os.path.exists(valkey_bin):
        targets.append(("valkey", valkey_bin))
    if dragonfly_bin and os.path.exists(dragonfly_bin):
        targets.append(("dragonfly", dragonfly_bin))

    results = []
    for name, binary in targets:
        print(f"Running {name} ...", flush=True)
        r = run_engine(
            name, binary, memtier_bin,
            args.keys, args.val_size, args.threads,
            args.master_cpus, args.replica_cpus, args.client_cpus,
        )
        results.append(r)
        print(
            f"  {name:16s} | sync={r['sync_ms']} ms | peak_dPSS={r['master_peak_delta_pss_mb']} MB | "
            f"peak_repl_buf={r['master_peak_repl_buf_mb']} MB | fg_QPS={r['foreground_write_qps']:,.0f} | p99={r['foreground_write_p99_ms']} ms",
            flush=True,
        )

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(results, f, indent=2)
    print(f"Saved results to {args.out}")


if __name__ == "__main__":
    main()
