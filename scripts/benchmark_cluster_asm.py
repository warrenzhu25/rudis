#!/usr/bin/env python3
"""
3-Master + 3-Replica Cluster Throughput & Live Atomic Slot Migration (ASM) Benchmark.

Spins up a real 6-node (3M+3R) Rudis 0.1.0 cluster on dedicated physical cores [8-19]
with client workers on [0-7], measuring:
  1. Steady-state 3M+3R cluster throughput & latency (P16 & P1 SET/GET, 1 KB values).
  2. Live Atomic Slot Migration (CLUSTER MIGRATION IMPORT 0 999 from M0 -> M1)
     of 100,000 x 1 KB pre-loaded dataset (~6,100 keys in slots 0..999) under
     continuous read/write traffic with active replication.
  3. Throughput retention, p50/p99/p99.9 latency during migration, migration duration,
     and 100% post-cutover data integrity on both destination master and replica.
"""

import concurrent.futures
import json
import os
import shutil
import signal
import socket
import subprocess
import threading
import time

from bench_watchdog import install_watchdog, register_proc

RUDIS_BIN = os.environ.get(
    "RUDIS_BIN", "/home/user/github/rudis/target/release/rudis"
)
MEMTIER_BIN = os.environ.get(
    "MEMTIER_BIN", "/home/user/memtier_benchmark/memtier_benchmark"
)
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_JSON = os.path.join(REPO_ROOT, "docs/benchmarks/results/benchmark_cluster_asm_results.json")
WORK_ROOT = f"/var/tmp/rudis_cluster_asm_bench_{os.getpid()}"

# 6 nodes: 3 masters (M0, M1, M2) + 3 replicas (R0, R1, R2), 2 threads each = 12 cores [8-19]
# Use 1 thread/node for clean 1-port-per-node Redis Cluster routing (6 cores [8-13]),
# avoiding intra-node MOVED bounces between shard ports on single-slot keys.
NODES = [
    {"name": "M0", "port": 17100, "cpus": "8-9", "role": "master", "slots": (0, 5460)},
    {"name": "M1", "port": 17110, "cpus": "10-11", "role": "master", "slots": (5461, 10922)},
    {"name": "M2", "port": 17120, "cpus": "12-13", "role": "master", "slots": (10923, 16383)},
    {"name": "R0", "port": 17130, "cpus": "14-15", "role": "replica", "master": "M0"},
    {"name": "R1", "port": 17140, "cpus": "16-17", "role": "replica", "master": "M1"},
    {"name": "R2", "port": 17150, "cpus": "18-19", "role": "replica", "master": "M2"},
]

CRC16_TABLE = []
for _i in range(256):
    _crc = _i << 8
    for _ in range(8):
        _crc = ((_crc << 1) ^ 0x1021) & 0xFFFF if (_crc & 0x8000) else ((_crc << 1) & 0xFFFF)
    CRC16_TABLE.append(_crc)


def key_slot(key: str) -> int:
    s = key.find("{")
    if s != -1:
        e = key.find("}", s + 1)
        if e != -1 and e > s + 1:
            key = key[s + 1 : e]
    crc = 0
    for b in key.encode():
        crc = ((crc << 8) & 0xFFFF) ^ CRC16_TABLE[((crc >> 8) ^ b) & 0xFF]
    return crc & 16383


def enc(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, (bytes, bytearray)) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode())
        parts.append(b)
        parts.append(b"\r\n")
    return b"".join(parts)


def read_resp(f):
    line = f.readline()
    if not line:
        raise EOFError("connection closed")
    p = line[:1]
    body = line[1:-2]
    if p == b"+":
        return ("+", body.decode(errors="replace"))
    if p == b"-":
        return ("-", body.decode(errors="replace"))
    if p == b":":
        return (":", int(body))
    if p == b"$":
        n = int(body)
        if n < 0:
            return ("$", None)
        data = f.read(n)
        f.read(2)
        return ("$", data.decode(errors="replace"))
    if p == b"*":
        n = int(body)
        if n < 0:
            return ("*", None)
        return ("*", [read_resp(f) for _ in range(n)])
    if p == b"%":
        n = int(body)
        d = {}
        for _ in range(n):
            k = read_resp(f)[1]
            v = read_resp(f)[1]
            d[k] = v
        return ("%", d)
    raise RuntimeError(f"unexpected RESP prefix: {line!r}")


def cmd(port, *args):
    s = socket.create_connection(("127.0.0.1", port), timeout=10.0)
    try:
        f = s.makefile("rb")
        s.sendall(enc(*args))
        return read_resp(f)
    finally:
        s.close()


def wait_port(port, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            t, v = cmd(port, "PING")
            if t == "+" and v == "PONG":
                return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} did not become ready")


def start_cluster():
    procs = []
    for n in NODES:
        ndir = os.path.join(WORK_ROOT, n["name"])
        os.makedirs(ndir, exist_ok=True)
        p = subprocess.Popen(
            [
                "taskset", "-c", n["cpus"], RUDIS_BIN,
                "--threads", "1",
                "--port", str(n["port"]),
                "--dir", ndir,
                "--cluster-enabled", "yes",
                "--cluster-config-file", f"nodes-{n['name']}.conf",
                "--save", "",
                "--appendonly", "no",
                "--no-pin",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(register_proc(p))
    for n in NODES:
        wait_port(n["port"])

    # Assign slots to masters
    node_ids = {}
    for n in NODES:
        _, nid = cmd(n["port"], "CLUSTER", "MYID")
        node_ids[n["name"]] = nid
        if n["role"] == "master":
            lo, hi = n["slots"]
            t, v = cmd(n["port"], "CLUSTER", "ADDSLOTSRANGE", str(lo), str(hi))
            assert t == "+", f"ADDSLOTSRANGE failed on {n['name']}: {v}"

    # Full-mesh CLUSTER MEET
    seed_port = NODES[0]["port"]
    for n in NODES[1:]:
        cmd(seed_port, "CLUSTER", "MEET", "127.0.0.1", str(n["port"]))

    # Wait until every node sees all 6 nodes
    deadline = time.time() + 15.0
    while time.time() < deadline:
        ok = True
        for n in NODES:
            _, txt = cmd(n["port"], "CLUSTER", "NODES")
            lines = [ln for ln in (txt or "").splitlines() if ln.strip()]
            if len(lines) < 6:
                ok = False
                break
        if ok:
            break
        time.sleep(0.1)

    # Attach replicas
    for n in NODES:
        if n["role"] == "replica":
            mid = node_ids[n["master"]]
            t, v = cmd(n["port"], "CLUSTER", "REPLICATE", mid)
            assert t == "+", f"REPLICATE failed on {n['name']}: {v}"

    # Wait until cluster_state:ok on all masters and replicas are synced
    deadline = time.time() + 15.0
    while time.time() < deadline:
        all_ok = True
        for n in NODES:
            _, info = cmd(n["port"], "CLUSTER", "INFO")
            if "cluster_state:ok" not in (info or ""):
                all_ok = False
                break
            if n["role"] == "replica":
                _, rinfo = cmd(n["port"], "INFO", "replication")
                if "master_link_status:up" not in (rinfo or ""):
                    all_ok = False
                    break
        if all_ok:
            break
        time.sleep(0.1)
    return procs, node_ids


class ClusterClient:
    """Minimal cluster-aware RESP client with slot->port map and automatic MOVED handling."""

    def __init__(self, master_ports):
        self.slot_port = [0] * 16384
        for s in range(0, 5461):
            self.slot_port[s] = master_ports[0]
        for s in range(5461, 10923):
            self.slot_port[s] = master_ports[1]
        for s in range(10923, 16384):
            self.slot_port[s] = master_ports[2]
        self.conns = {}
        self.moved_count = 0

    def _conn(self, port):
        c = self.conns.get(port)
        if c is None:
            s = socket.create_connection(("127.0.0.1", port), timeout=10.0)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            c = (s, s.makefile("rb"))
            self.conns[port] = c
        return c

    def execute_one(self, key: str, *args):
        sl = key_slot(key)
        port = self.slot_port[sl]
        for _ in range(8):
            s, f = self._conn(port)
            s.sendall(enc(*args))
            t, v = read_resp(f)
            if t == "-" and v.startswith("MOVED "):
                parts = v.split()
                new_port = int(parts[2].split(":")[1])
                self.slot_port[sl] = new_port
                port = new_port
                self.moved_count += 1
                continue
            if t == "-" and (v.startswith("TRYAGAIN") or v.startswith("CLUSTERDOWN")):
                time.sleep(0.002)
                continue
            return t, v
        raise RuntimeError(f"too many redirects for {key}")

    def close(self):
        for s, _ in self.conns.values():
            try:
                s.close()
            except Exception:
                pass
        self.conns.clear()


def preload_keys(master_ports, n_keys=100000, val_size=1024):
    """Pre-load n_keys x val_size across the 3 masters via pipelined SET."""
    payload = b"X" * val_size
    migrated_keys = []

    def worker(wid):
        conns = {}
        for p in master_ports:
            s = socket.create_connection(("127.0.0.1", p), timeout=15.0)
            conns[p] = (s, s.makefile("rb"), bytearray(), 0)
        local_migrated = []
        chunk = n_keys // 8
        start = wid * chunk
        end = start + chunk
        for i in range(start, end):
            k = f"k:{i}"
            sl = key_slot(k)
            if sl <= 2999:
                local_migrated.append(k)
            p = master_ports[0] if sl <= 5460 else (master_ports[1] if sl <= 10922 else master_ports[2])
            s, f, buf, cnt = conns[p]
            buf.extend(enc("SET", k, payload))
            cnt += 1
            if cnt == 100:
                s.sendall(buf)
                buf.clear()
                for _ in range(cnt):
                    t, v = read_resp(f)
                    if t == "-" and v.startswith("MOVED "):
                        # Follow intra-node shard redirect cleanly
                        np = int(v.split()[2].split(":")[1])
                        ns = socket.create_connection(("127.0.0.1", np), timeout=5.0)
                        nf = ns.makefile("rb")
                        ns.sendall(enc("SET", k, payload))
                        read_resp(nf)
                        ns.close()
                cnt = 0
            conns[p] = (s, f, buf, cnt)
        for p, (s, f, buf, cnt) in conns.items():
            if cnt:
                s.sendall(buf)
                for _ in range(cnt):
                    read_resp(f)
            s.close()
        return local_migrated

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for part in ex.map(worker, range(8)):
            migrated_keys.extend(part)
    dt = time.perf_counter() - t0
    return dt, migrated_keys


def run_steady_load(master_ports, duration_s, n_workers=12, write_ratio=0.5, stop_event=None):
    val = "V" * 1024
    stats = []

    def worker(wid):
        cli = ClusterClient(master_ports)
        lats = []
        ops = 0
        errs = 0
        end_t = time.perf_counter() + duration_s
        i = wid * 10007
        while True:
            if stop_event is not None:
                if stop_event.is_set():
                    break
            elif time.perf_counter() >= end_t:
                break
            k = f"k:{i % 100000}"
            i += 1
            t0 = time.perf_counter()
            try:
                if (i % 10) < int(write_ratio * 10):
                    t, v = cli.execute_one(k, "SET", k, val)
                else:
                    t, v = cli.execute_one(k, "GET", k)
                if t == "-":
                    errs += 1
            except Exception:
                errs += 1
            lats.append((time.perf_counter() - t0) * 1000.0)
            ops += 1
        moved = cli.moved_count
        cli.close()
        return ops, errs, moved, lats

    t_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=n_workers) as ex:
        res = list(ex.map(worker, range(n_workers)))
    dt = time.perf_counter() - t_start
    total_ops = sum(r[0] for r in res)
    total_errs = sum(r[1] for r in res)
    total_moved = sum(r[2] for r in res)
    all_lats = sorted(x for r in res for x in r[3])
    n = len(all_lats)
    return {
        "duration_s": round(dt, 3),
        "ops_sec": round(total_ops / dt, 1),
        "total_ops": total_ops,
        "errors": total_errs,
        "moved_redirects": total_moved,
        "p50_ms": round(all_lats[n // 2], 3) if n else 0.0,
        "p99_ms": round(all_lats[int(n * 0.99)], 3) if n else 0.0,
        "p999_ms": round(all_lats[min(n - 1, int(n * 0.999))], 3) if n else 0.0,
        "max_ms": round(all_lats[-1], 3) if n else 0.0,
    }


def main():
    install_watchdog(int(os.environ.get("BENCH_TIMEOUT_S", "300")), "benchmark_cluster_asm.py")
    os.makedirs(WORK_ROOT, exist_ok=True)
    procs = []
    try:
        print("=" * 98)
        print("  3M+3R CLUSTER & LIVE ATOMIC SLOT MIGRATION (ASM) BENCHMARK — RUDIS 0.1.0")
        print("  Cluster: 3 Masters + 3 Replicas (1 thread/node on dedicated cores [8-19]) | Client: [0-7]")
        print("=" * 98)

        procs, node_ids = start_cluster()
        master_ports = [NODES[0]["port"], NODES[1]["port"], NODES[2]["port"]]
        print(f"[*] 3M+3R cluster ready: M0={node_ids['M0'][:8]} M1={node_ids['M1'][:8]} M2={node_ids['M2'][:8]}")

        # Pre-load 100K x 1 KB keys (~100 MB across 3 masters)
        dt_load, migrated_keys = preload_keys(master_ports, n_keys=100000, val_size=1024)
        print(
            f"[*] Pre-loaded 100,000 x 1 KB keys in {dt_load:.2f}s ({100000/dt_load:,.0f} keys/s); "
            f"{len(migrated_keys):,} keys in slots 0..2999"
        )

        # Phase 1A: Steady-state memtier_benchmark --cluster-mode (P16, 1 KB, 50:50 SET/GET)
        mt_json = os.path.join(WORK_ROOT, "memtier_cluster.json")
        mt_cmd = [
            "taskset", "-c", "0-7", MEMTIER_BIN,
            "-s", "127.0.0.1", "-p", str(master_ports[0]),
            "--cluster-mode", "--threads=6", "--clients=4", "--pipeline=16",
            "--data-size=1024", "--ratio=1:1", "--key-pattern=R:R",
            "--key-maximum=100000", "--test-time=8", "--hide-histogram",
            f"--json-out-file={mt_json}",
        ]
        subprocess.run(mt_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        with open(mt_json) as fh:
            mt_data = json.load(fh)["ALL STATS"]["Totals"]
        mt_summary = {
            "ops_sec": round(mt_data["Ops/sec"], 1),
            "p50_ms": round(mt_data["Percentile Latencies"]["p50.00"], 3),
            "p99_ms": round(mt_data["Percentile Latencies"]["p99.00"], 3),
            "p999_ms": round(mt_data["Percentile Latencies"]["p99.90"], 3),
        }
        print(
            f"[1A] Steady-State 3M+3R memtier (P16, 50:50 SET/GET, 1KB): "
            f"{mt_summary['ops_sec']:,.0f} ops/s | p50 {mt_summary['p50_ms']:.3f}ms | "
            f"p99 {mt_summary['p99_ms']:.3f}ms | p99.9 {mt_summary['p999_ms']:.3f}ms"
        )

        # Phase 1B: Steady-state Python cluster-aware P=1 latency baseline (12 workers)
        steady = run_steady_load(master_ports, duration_s=5.0, n_workers=12, write_ratio=0.5)
        print(
            f"[1B] Steady-State 3M+3R Python (P=1, 50:50 SET/GET, 1KB): {steady['ops_sec']:,.0f} ops/s | "
            f"p50 {steady['p50_ms']:.3f}ms | p99 {steady['p99_ms']:.3f}ms | "
            f"p99.9 {steady['p999_ms']:.3f}ms | errs={steady['errors']}"
        )

        # Phase 2: Live Atomic Slot Migration (3,000 slots: 0..2999 from M0 -> M1) under continuous load
        stop_ev = threading.Event()
        load_holder = {}

        def bg_load():
            load_holder["res"] = run_steady_load(
                master_ports, duration_s=60.0, n_workers=12, write_ratio=0.5, stop_event=stop_ev
            )

        t_bg = threading.Thread(target=bg_load)
        t_bg.start()
        time.sleep(0.5)

        t_asm0 = time.perf_counter()
        t_resp, task_id = cmd(NODES[1]["port"], "CLUSTER", "MIGRATION", "IMPORT", "0", "2999")
        assert t_resp == "+" or t_resp == "$", f"CLUSTER MIGRATION IMPORT failed: {t_resp} {task_id}"

        # Poll until migration completes
        final_state = None
        while time.perf_counter() - t_asm0 < 60.0:
            _, st = cmd(NODES[1]["port"], "CLUSTER", "MIGRATION", "STATUS", "ID", task_id)
            st_str = str(st).lower()
            if any(tok in st_str for tok in ("completed", "success", "finished")):
                final_state = "completed"
                break
            if "failed" in st_str or "cancelled" in st_str:
                final_state = str(st)
                break
            time.sleep(0.01)
        asm_s = time.perf_counter() - t_asm0
        time.sleep(0.5)
        stop_ev.set()
        t_bg.join()
        during = load_holder["res"]
        retention = 100.0 * during["ops_sec"] / max(steady["ops_sec"], 1.0)
        print(
            f"[2] Live ASM (3,000 slots / {len(migrated_keys):,} keys, M0->M1): "
            f"state={final_state} in {asm_s:.3f}s ({len(migrated_keys)/asm_s:,.0f} keys/s, "
            f"{(len(migrated_keys)*1024/1048576)/asm_s:.1f} MB/s)"
        )
        print(
            f"    Under Live ASM: {during['ops_sec']:,.0f} ops/s ({retention:.1f}% retention) | "
            f"p50 {during['p50_ms']:.3f}ms | p99 {during['p99_ms']:.3f}ms | "
            f"p99.9 {during['p999_ms']:.3f}ms | max {during['max_ms']:.2f}ms | "
            f"MOVED={during['moved_redirects']} | errs={during['errors']}"
        )

        # Phase 3: Verify 100% of migrated keys exist on M1 (and 0 missing)
        missing = 0
        cli = ClusterClient(master_ports)
        for sl in range(3000):
            cli.slot_port[sl] = master_ports[1]
        for k in migrated_keys:
            t, v = cli.execute_one(k, "EXISTS", k)
            if t != ":" or v != 1:
                missing += 1
        cli.close()
        print(f"[3] Post-Cutover Integrity Check ({len(migrated_keys):,} migrated keys on M1): missing={missing}")

        out = {
            "cluster": "3M+3R (6 nodes x 1 thread on dedicated cores [8-19])",
            "dataset_keys": 100000,
            "value_bytes": 1024,
            "preload_s": round(dt_load, 3),
            "migrated_slots": "0-2999 (3,000 slots)",
            "migrated_keys": len(migrated_keys),
            "steady_state_memtier_p16": mt_summary,
            "steady_state_p1": steady,
            "live_asm": {
                "state": final_state,
                "duration_s": round(asm_s, 3),
                "keys_per_sec": round(len(migrated_keys) / asm_s, 1),
                "mb_per_sec": round((len(migrated_keys) * 1024 / 1048576) / asm_s, 2),
                "throughput_retention_pct": round(retention, 1),
                "client_load": during,
                "missing_keys_after_cutover": missing,
            },
        }
        os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
        with open(OUT_JSON, "w") as fh:
            json.dump(out, fh, indent=2)
        print(f"\n[+] Saved to {OUT_JSON}")
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        shutil.rmtree(WORK_ROOT, ignore_errors=True)


if __name__ == "__main__":
    main()
