#!/usr/bin/env python3
"""
Cluster Autoscaling (Online Scale-Out 3M -> 4M & Scale-In 4M -> 3M) Benchmark.

Measures real end-to-end horizontal elasticity under continuous 50:50 read/write
traffic on dedicated physical cores (Server: [8-19], Client: [0-7]):
  - Rudis 0.1.0: Atomic Slot Migration (`CLUSTER MIGRATION IMPORT`)
  - Valkey 8.x : Classic `CLUSTER SETSLOT MIGRATING/IMPORTING` + pipelined `MIGRATE`

Phases per engine:
  0. Boot 3-Master cluster (M0, M1, M2) and pre-load 100,000 x 1 KB keys (~100 MB).
  1. 3M steady-state baseline: memtier (--cluster-mode, P16) + P=1 latency workers.
  2. Live Scale-Out (3M -> 4M): join fresh node M3, migrate 4,096 slots (25% of
     keyspace: 0..1365 from M0, 5461..6825 from M1, 10923..12287 from M2) into M3
     under continuous 50:50 SET/GET traffic. Verify 0 missing keys + 4M memtier gain.
  3. Live Scale-In (4M -> 3M): drain all 4,096 slots from M3 back to M0/M1/M2 under
     continuous 50:50 SET/GET traffic, remove M3, and verify 0 missing keys.
"""

import concurrent.futures
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time

from bench_watchdog import install_watchdog, register_proc

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUDIS_BIN = os.environ.get("RUDIS_BIN", os.path.join(REPO_ROOT, "target/release/rudis"))
VALKEY_BIN = os.environ.get(
    "VALKEY_BIN", "/home/user/valkey-stable/src/valkey-server"
)
DRAGONFLY_BIN = os.environ.get(
    "DRAGONFLY_BIN", "/home/user/dragonfly"
)
MEMTIER_BIN = os.environ.get(
    "MEMTIER_BIN", "/home/user/memtier_benchmark/memtier_benchmark"
)
OUT_JSON = os.path.join(REPO_ROOT, "docs/benchmarks/results/benchmark_autoscaling_results.json")

DATASET_KEYS = int(os.environ.get("AUTOSCALE_KEYS", "100000"))
VALUE_BYTES = int(os.environ.get("AUTOSCALE_VAL_BYTES", "1024"))
MEMTIER_TIME = int(os.environ.get("AUTOSCALE_MEMTIER_TIME", "6"))
STEADY_TIME = float(os.environ.get("AUTOSCALE_STEADY_TIME", "4.0"))
HARD_TIMEOUT_S = int(os.environ.get("AUTOSCALE_TIMEOUT_S", "300"))

# 1 thread per node for clean 1-port-per-node Redis Cluster routing (matching
# benchmark_cluster_asm.py) on dedicated physical cores [8-15]; client on [0-7].
NODE_CPUS = ["8-9", "10-11", "12-13", "14-15"]
INITIAL_SLOTS = [(0, 5460), (5461, 10922), (10923, 16383)]
# 4,096 slots (25% of 16,384) moved to M3 on scale-out, and drained back on scale-in.
SCALE_RANGES = [
    (0, 0, 1365),        # from M0 -> M3 (1,366 slots)
    (1, 5461, 6825),     # from M1 -> M3 (1,365 slots)
    (2, 10923, 12287),   # from M2 -> M3 (1,365 slots)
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


def enc(*args) -> bytes:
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
    prefix = chr(line[0])
    body = line[1:-2]
    if prefix == "+":
        return ("+", body.decode("utf-8", errors="replace"))
    if prefix == "-":
        return ("-", body.decode("utf-8", errors="replace"))
    if prefix == ":":
        return (":", int(body))
    if prefix == "$":
        n = int(body)
        if n == -1:
            return ("$", None)
        data = f.read(n + 2)
        return ("$", data[:-2].decode("utf-8", errors="replace"))
    if prefix == "*":
        n = int(body)
        if n == -1:
            return ("*", None)
        return ("*", [read_resp(f) for _ in range(n)])
    raise RuntimeError(f"unknown RESP prefix {prefix!r}: {line!r}")


def cmd(port: int, *args, timeout: float = 15.0):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.sendall(enc(*args))
        f = s.makefile("rb")
        return read_resp(f)


def wait_ping(port: int, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            t, v = cmd(port, "PING", timeout=1.0)
            if t == "+" and v == "PONG":
                return
        except Exception:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"node on port {port} failed to start")


def spawn_node(engine: str, port: int, cpus: str, data_dir: str, node_idx: int = 0, threads: int = 1):
    os.makedirs(data_dir, exist_ok=True)
    if engine == "rudis":
        argv = [
            "taskset", "-c", cpus, RUDIS_BIN,
            "--port", str(port),
            "--threads", str(threads),
            "--cluster-enabled", "yes",
            "--dir", data_dir,
            "--save", "",
        ]
    elif engine == "valkey":
        argv = [
            "taskset", "-c", cpus, VALKEY_BIN,
            "--port", str(port),
            "--cluster-enabled", "yes",
            "--cluster-config-file", os.path.join(data_dir, "nodes.conf"),
            "--cluster-node-timeout", "5000",
            "--dir", data_dir,
            "--save", "",
            "--appendonly", "no",
            "--protected-mode", "no",
            "--io-threads", "2",
        ]
    elif engine == "dragonfly":
        admin_port = port + 1
        argv = [
            "taskset", "-c", cpus, DRAGONFLY_BIN,
            "--port", str(port),
            "--proactor_threads=1",
            "--cluster_mode=yes",
            f"--admin_port={admin_port}",
            "--admin_nopass",
            f"--cluster_node_id=dfly{node_idx}",
            f"--dir={data_dir}",
            "--dbfilename=",
        ]
    else:
        raise ValueError(engine)
    proc = register_proc(
        subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    )
    wait_ping(port)
    return proc


def wait_cluster_ok(ports, timeout: float = 20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        ok = True
        for p in ports:
            try:
                _, info = cmd(p, "CLUSTER", "INFO", timeout=2.0)
                if "cluster_state:ok" not in (info or ""):
                    ok = False
                    break
            except Exception:
                ok = False
                break
        if ok:
            return
        time.sleep(0.1)
    raise RuntimeError(f"cluster did not converge on ports {ports}")


def wait_node_known(ports, target_id: str, timeout: float = 15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        ok = True
        for p in ports:
            try:
                _, nodes = cmd(p, "CLUSTER", "NODES", timeout=2.0)
                if target_id not in (nodes or ""):
                    ok = False
                    break
            except Exception:
                ok = False
                break
        if ok:
            return
        time.sleep(0.1)
    raise RuntimeError(f"node {target_id} not seen by all nodes")


def is_in_scale_ranges(sl: int) -> bool:
    for _, s, e in SCALE_RANGES:
        if s <= sl <= e:
            return True
    return False


class ClusterClient:
    """Cluster-aware RESP client supporting MOVED, ASK, and TRYAGAIN."""

    def __init__(self, slot_port_map):
        self.slot_port = list(slot_port_map)
        self.conns = {}
        self.moved_count = 0
        self.ask_count = 0

    def _conn(self, port: int):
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
        asking = False
        for _ in range(16):
            s, f = self._conn(port)
            if asking:
                s.sendall(enc("ASKING") + enc(*args))
                read_resp(f)  # +OK
                t, v = read_resp(f)
                asking = False
            else:
                s.sendall(enc(*args))
                t, v = read_resp(f)
            if t == "-" and v.startswith("MOVED "):
                new_port = int(v.split()[2].split(":")[1])
                self.slot_port[sl] = new_port
                port = new_port
                self.moved_count += 1
                continue
            if t == "-" and v.startswith("ASK "):
                port = int(v.split()[2].split(":")[1])
                asking = True
                self.ask_count += 1
                continue
            if t == "-" and (v.startswith("TRYAGAIN") or v.startswith("CLUSTERDOWN")):
                time.sleep(0.002)
                continue
            return t, v
        return ("-", "ERR too many redirects")

    def close(self):
        for s, _ in self.conns.values():
            try:
                s.close()
            except Exception:
                pass
        self.conns.clear()


def preload_keys(master_ports, n_keys: int, val_size: int):
    payload = b"X" * val_size
    migrated_keys = []

    def worker(wid: int):
        conns = {}
        for p in master_ports:
            s = socket.create_connection(("127.0.0.1", p), timeout=15.0)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conns[p] = (s, s.makefile("rb"), bytearray(), 0)
        local_mig = []
        chunk = n_keys // 8
        start = wid * chunk
        end = n_keys if wid == 7 else start + chunk
        for i in range(start, end):
            k = f"k:{i}"
            sl = key_slot(k)
            if is_in_scale_ranges(sl):
                local_mig.append(k)
            p = master_ports[0] if sl <= 5460 else (master_ports[1] if sl <= 10922 else master_ports[2])
            s, f, buf, cnt = conns[p]
            buf.extend(enc("SET", k, payload))
            cnt += 1
            if cnt == 100:
                s.sendall(buf)
                buf.clear()
                for _ in range(cnt):
                    read_resp(f)
                cnt = 0
            conns[p] = (s, f, buf, cnt)
        for p, (s, f, buf, cnt) in conns.items():
            if cnt:
                s.sendall(buf)
                for _ in range(cnt):
                    read_resp(f)
            s.close()
        return local_mig

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for part in ex.map(worker, range(8)):
            migrated_keys.extend(part)
    return time.perf_counter() - t0, migrated_keys


def run_memtier_cluster(seed_port: int, work_dir: str, tag: str):
    mt_json = os.path.join(work_dir, f"memtier_{tag}.json")
    mt_cmd = [
        "taskset", "-c", "0-7", MEMTIER_BIN,
        "-s", "127.0.0.1", "-p", str(seed_port),
        "--cluster-mode", "--threads=6", "--clients=4", "--pipeline=16",
        f"--data-size={VALUE_BYTES}", "--ratio=1:1", "--key-pattern=R:R",
        f"--key-maximum={DATASET_KEYS}", f"--test-time={MEMTIER_TIME}",
        "--hide-histogram", f"--json-out-file={mt_json}",
    ]
    subprocess.run(mt_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    with open(mt_json) as fh:
        mt_data = json.load(fh)["ALL STATS"]["Totals"]
    return {
        "ops_sec": round(mt_data["Ops/sec"], 1),
        "p50_ms": round(mt_data["Percentile Latencies"]["p50.00"], 3),
        "p99_ms": round(mt_data["Percentile Latencies"]["p99.00"], 3),
        "p999_ms": round(mt_data["Percentile Latencies"]["p99.90"], 3),
    }


def run_steady_load(slot_port_map, duration_s: float, n_workers: int = 12, write_ratio: float = 0.5, stop_event=None):
    val = "V" * VALUE_BYTES

    def worker(wid: int):
        cli = ClusterClient(slot_port_map)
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
            k = f"k:{i % DATASET_KEYS}"
            i += 1
            t0 = time.perf_counter()
            try:
                if (i % 10) < int(write_ratio * 10):
                    t, _ = cli.execute_one(k, "SET", k, val)
                else:
                    t, _ = cli.execute_one(k, "GET", k)
                if t == "-":
                    errs += 1
            except Exception:
                errs += 1
            lats.append((time.perf_counter() - t0) * 1000.0)
            ops += 1
        moved, ask = cli.moved_count, cli.ask_count
        cli.close()
        return ops, errs, moved, ask, lats

    t_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=n_workers) as ex:
        res = list(ex.map(worker, range(n_workers)))
    dt = time.perf_counter() - t_start
    total_ops = sum(r[0] for r in res)
    total_errs = sum(r[1] for r in res)
    total_moved = sum(r[2] for r in res)
    total_ask = sum(r[3] for r in res)
    all_lats = sorted(x for r in res for x in r[4])
    n = len(all_lats)
    return {
        "duration_s": round(dt, 3),
        "ops_sec": round(total_ops / dt, 1),
        "total_ops": total_ops,
        "errors": total_errs,
        "moved_redirects": total_moved,
        "ask_redirects": total_ask,
        "p50_ms": round(all_lats[n // 2], 3) if n else 0.0,
        "p99_ms": round(all_lats[int(n * 0.99)], 3) if n else 0.0,
        "p999_ms": round(all_lats[min(n - 1, int(n * 0.999))], 3) if n else 0.0,
        "max_ms": round(all_lats[-1], 3) if n else 0.0,
    }


def rudis_migrate_ranges(dst_port: int, ranges):
    """Run Rudis ASM (`CLUSTER MIGRATION IMPORT s1 e1 [s2 e2 ...]`) and wait until completed."""
    args = ["CLUSTER", "MIGRATION", "IMPORT"]
    for s, e in ranges:
        args.extend([str(s), str(e)])
    t, task_id = cmd(dst_port, *args, timeout=30.0)
    if t not in ("+", "$"):
        raise RuntimeError(f"CLUSTER MIGRATION IMPORT failed on {dst_port}: {t} {task_id}")
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < 120.0:
        _, st = cmd(dst_port, "CLUSTER", "MIGRATION", "STATUS", "ID", task_id, timeout=10.0)
        st_str = str(st).lower()
        if any(tok in st_str for tok in ("completed", "success", "finished")):
            return
        # Only treat failed/canceled as terminal when end_time > 0 (end_time == 0 means auto-retry pending).
        if ("failed" in st_str or "cancelled" in st_str or "canceled" in st_str) and "('end_time'), (':', 0)" not in st_str:
            raise RuntimeError(f"ASM failed on {dst_port}: {st}")
        time.sleep(0.01)
    raise TimeoutError(f"ASM timed out on {dst_port}")


def valkey_migrate_slot_range(src_port: int, dst_port: int, src_id: str, dst_id: str, all_ports, start_slot: int, end_slot: int):
    """Classic Valkey/Redis slot migration with persistent connections & batched MIGRATE KEYS."""
    conns = {}
    for p in all_ports:
        s = socket.create_connection(("127.0.0.1", p), timeout=15.0)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        conns[p] = (s, s.makefile("rb"))

    def rpc(port: int, *args):
        s, f = conns[port]
        s.sendall(enc(*args))
        return read_resp(f)

    try:
        for sl in range(start_slot, end_slot + 1):
            rpc(dst_port, "CLUSTER", "SETSLOT", str(sl), "IMPORTING", src_id)
            rpc(src_port, "CLUSTER", "SETSLOT", str(sl), "MIGRATING", dst_id)
            while True:
                t, keys = rpc(src_port, "CLUSTER", "GETKEYSINSLOT", str(sl), "64")
                if t != "*" or not keys:
                    break
                key_names = [k[1] for k in keys]
                rpc(src_port, "MIGRATE", "127.0.0.1", str(dst_port), "", "0", "5000", "REPLACE", "KEYS", *key_names)
            for p in all_ports:
                rpc(p, "CLUSTER", "SETSLOT", str(sl), "NODE", dst_id)
    finally:
        for s, _ in conns.values():
            try:
                s.close()
            except Exception:
                pass


def verify_keys_on_map(keys, slot_port_map) -> int:
    missing = 0
    cli = ClusterClient(slot_port_map)
    for k in keys:
        t, v = cli.execute_one(k, "EXISTS", k)
        if t != ":" or v != 1:
            missing += 1
    cli.close()
    return missing


def dfly_build_config(ports, node_ids, slot_lists, migrations_by_idx=None):
    cfg = []
    for i in range(len(ports)):
        entry = {
            "slot_ranges": [{"start": s, "end": e} for s, e in slot_lists[i]],
            "master": {"id": node_ids[i], "ip": "127.0.0.1", "port": ports[i]},
            "replicas": [],
        }
        if migrations_by_idx and i in migrations_by_idx:
            entry["migrations"] = migrations_by_idx[i]
        cfg.append(entry)
    return json.dumps(cfg)


def dfly_push_config(admin_ports, cfg_json: str):
    for ap in admin_ports:
        t, v = cmd(ap, "DFLYCLUSTER", "CONFIG", cfg_json, timeout=15.0)
        if t != "+":
            raise RuntimeError(f"DFLYCLUSTER CONFIG failed on {ap}: {t} {v}")


def dfly_wait_migrations_finished(source_admin_ports, expected_count: int, timeout: float = 120.0):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        finished = 0
        for ap in source_admin_ports:
            t, items = cmd(ap, "DFLYCLUSTER", "SLOT-MIGRATION-STATUS", timeout=10.0)
            if t == "*" and items:
                for row in items:
                    vals = [x[1] for x in row[1]] if row[0] == "*" else []
                    if len(vals) >= 3 and vals[0] == "out" and vals[2] == "FINISHED":
                        finished += 1
        if finished >= expected_count:
            return
        time.sleep(0.01)
    raise TimeoutError(f"Dragonfly migrations timed out ({finished}/{expected_count} finished)")


def run_engine(engine: str, base_port: int):
    work_dir = f"/var/tmp/rudis_autoscale_{engine}_{os.getpid()}"
    os.makedirs(work_dir, exist_ok=True)
    ports = [base_port + i * 10 for i in range(4)]  # M0, M1, M2, M3
    admin_ports = [p + 1 for p in ports]
    procs = []
    try:
        print(f"\n{'=' * 96}")
        print(f"  CLUSTER AUTOSCALING BENCHMARK — {engine.upper()} (3M -> 4M -> 3M, {DATASET_KEYS:,} x {VALUE_BYTES}B)")
        print(f"{'=' * 96}")

        # 0. Start 3-Master cluster (M0, M1, M2)
        node_ids = []
        for i in range(3):
            procs.append(spawn_node(engine, ports[i], NODE_CPUS[i], os.path.join(work_dir, f"M{i}"), node_idx=i))
            if engine == "dragonfly":
                node_ids.append(f"dfly{i}")
            else:
                _, nid = cmd(ports[i], "CLUSTER", "MYID")
                node_ids.append(nid)
                s, e = INITIAL_SLOTS[i]
                cmd(ports[i], "CLUSTER", "ADDSLOTSRANGE", str(s), str(e))
        if engine == "dragonfly":
            slots_3m = [[INITIAL_SLOTS[0]], [INITIAL_SLOTS[1]], [INITIAL_SLOTS[2]]]
            dfly_push_config(admin_ports[:3], dfly_build_config(ports[:3], node_ids[:3], slots_3m))
        else:
            for i in range(1, 3):
                cmd(ports[0], "CLUSTER", "MEET", "127.0.0.1", str(ports[i]))
            wait_cluster_ok(ports[:3])
        print(f"[0] 3M cluster ready ({ports[0]}, {ports[1]}, {ports[2]})")

        dt_load, scale_keys = preload_keys(ports[:3], DATASET_KEYS, VALUE_BYTES)
        mig_mb = (len(scale_keys) * VALUE_BYTES) / (1024 * 1024)
        print(
            f"[0] Pre-loaded {DATASET_KEYS:,} x {VALUE_BYTES}B in {dt_load:.2f}s "
            f"({DATASET_KEYS / dt_load:,.0f} keys/s); {len(scale_keys):,} keys ({mig_mb:.1f} MB) in 4,096 scale slots"
        )

        map_3m = [0] * 16384
        for idx, (s, e) in enumerate(INITIAL_SLOTS):
            for sl in range(s, e + 1):
                map_3m[sl] = ports[idx]

        # 1. 3M Steady-state baseline
        mt_3m = run_memtier_cluster(ports[0], work_dir, "3m")
        print(
            f"[1A] 3M Steady memtier (P16, 50:50): {mt_3m['ops_sec']:,.0f} ops/s | "
            f"p50 {mt_3m['p50_ms']:.3f}ms | p99 {mt_3m['p99_ms']:.3f}ms | p99.9 {mt_3m['p999_ms']:.3f}ms"
        )
        steady_3m = run_steady_load(map_3m, duration_s=STEADY_TIME, n_workers=12, write_ratio=0.5)
        print(
            f"[1B] 3M Steady P=1 (12w, 50:50):     {steady_3m['ops_sec']:,.0f} ops/s | "
            f"p50 {steady_3m['p50_ms']:.3f}ms | p99 {steady_3m['p99_ms']:.3f}ms | errs={steady_3m['errors']}"
        )

        # 2. Scale-Out (3M -> 4M): join M3 and migrate 4,096 slots under continuous traffic
        t_join0 = time.perf_counter()
        procs.append(spawn_node(engine, ports[3], NODE_CPUS[3], os.path.join(work_dir, "M3"), node_idx=3))
        if engine == "dragonfly":
            nid3 = "dfly3"
            node_ids.append(nid3)
            slots_4m_pre = [[INITIAL_SLOTS[0]], [INITIAL_SLOTS[1]], [INITIAL_SLOTS[2]], []]
            dfly_push_config(admin_ports, dfly_build_config(ports, node_ids, slots_4m_pre))
        else:
            _, nid3 = cmd(ports[3], "CLUSTER", "MYID")
            node_ids.append(nid3)
            cmd(ports[3], "CLUSTER", "MEET", "127.0.0.1", str(ports[0]))
            wait_node_known(ports, nid3)
        join_s = time.perf_counter() - t_join0

        stop_out = threading.Event()
        out_holder = {}
        t_bg_out = threading.Thread(
            target=lambda: out_holder.__setitem__(
                "res", run_steady_load(map_3m, 180.0, n_workers=12, write_ratio=0.5, stop_event=stop_out)
            ),
            daemon=True,
        )
        t_bg_out.start()
        time.sleep(0.3)

        t_out0 = time.perf_counter()
        try:
            if engine == "rudis":
                # 3 concurrent per-source ASM imports (M0->M3, M1->M3, M2->M3)
                with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                    futs = [
                        ex.submit(rudis_migrate_ranges, ports[3], [(s, e)])
                        for _, s, e in SCALE_RANGES
                    ]
                    for f in futs:
                        f.result()
            elif engine == "dragonfly":
                # 3 concurrent outgoing migrations M0/M1/M2 -> M3 via DFLYCLUSTER CONFIG
                migs = {
                    src_i: [{"slot_ranges": [{"start": s, "end": e}], "ip": "127.0.0.1", "port": admin_ports[3], "node_id": node_ids[3]}]
                    for src_i, s, e in SCALE_RANGES
                }
                dfly_push_config(admin_ports, dfly_build_config(ports, node_ids, slots_4m_pre, migs))
                dfly_wait_migrations_finished(admin_ports[:3], expected_count=3)
                slots_4m_post = [
                    [(1366, 5460)],
                    [(6826, 10922)],
                    [(12288, 16383)],
                    [(s, e) for _, s, e in SCALE_RANGES],
                ]
                dfly_push_config(admin_ports, dfly_build_config(ports, node_ids, slots_4m_post))
            else:
                # Parallel per-source migration threads (1 per source master M0/M1/M2 -> M3)
                with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                    futs = [
                        ex.submit(
                            valkey_migrate_slot_range,
                            ports[src_i], ports[3], node_ids[src_i], node_ids[3], ports, s, e,
                        )
                        for src_i, s, e in SCALE_RANGES
                    ]
                    for f in futs:
                        f.result()
            scale_out_s = time.perf_counter() - t_out0
            time.sleep(0.3)
        finally:
            stop_out.set()
            t_bg_out.join(timeout=5.0)

        during_out = out_holder["res"]
        ret_out = 100.0 * during_out["ops_sec"] / max(steady_3m["ops_sec"], 1.0)

        map_4m = list(map_3m)
        for _, s, e in SCALE_RANGES:
            for sl in range(s, e + 1):
                map_4m[sl] = ports[3]
        missing_out = verify_keys_on_map(scale_keys, map_4m)

        mt_4m = run_memtier_cluster(ports[0], work_dir, "4m")
        scale_gain = mt_4m["ops_sec"] / max(mt_3m["ops_sec"], 1.0)
        print(
            f"[2] Scale-Out 3M->4M (4,096 slots / {len(scale_keys):,} keys): "
            f"join={join_s:.2f}s | migrate={scale_out_s:.3f}s ({len(scale_keys) / scale_out_s:,.0f} keys/s, "
            f"{mig_mb / scale_out_s:.1f} MB/s) | missing={missing_out}"
        )
        print(
            f"    Under Scale-Out: {during_out['ops_sec']:,.0f} ops/s ({ret_out:.1f}% retention) | "
            f"p50 {during_out['p50_ms']:.3f}ms | p99 {during_out['p99_ms']:.3f}ms | "
            f"p99.9 {during_out['p999_ms']:.3f}ms | max {during_out['max_ms']:.2f}ms | "
            f"MOVED={during_out['moved_redirects']} ASK={during_out['ask_redirects']} errs={during_out['errors']}"
        )
        print(
            f"[2B] 4M Steady memtier (P16, 50:50): {mt_4m['ops_sec']:,.0f} ops/s ({scale_gain:.2f}x vs 3M) | "
            f"p50 {mt_4m['p50_ms']:.3f}ms | p99 {mt_4m['p99_ms']:.3f}ms"
        )

        # 3. Scale-In (4M -> 3M): drain all 4,096 slots from M3 back to M0/M1/M2 under traffic
        stop_in = threading.Event()
        in_holder = {}
        t_bg_in = threading.Thread(
            target=lambda: in_holder.__setitem__(
                "res", run_steady_load(map_4m, 180.0, n_workers=12, write_ratio=0.5, stop_event=stop_in)
            ),
            daemon=True,
        )
        t_bg_in.start()
        time.sleep(0.3)

        t_in0 = time.perf_counter()
        try:
            if engine == "rudis":
                # 3 concurrent per-destination ASM drains from M3 -> M0, M1, M2
                with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                    futs = [
                        ex.submit(rudis_migrate_ranges, ports[dst_i], [(s, e)])
                        for dst_i, s, e in SCALE_RANGES
                    ]
                    for f in futs:
                        f.result()
            elif engine == "dragonfly":
                # Drain M3 -> M0, M1, M2 via DFLYCLUSTER CONFIG migrations on M3
                migs_in = {
                    3: [
                        {"slot_ranges": [{"start": s, "end": e}], "ip": "127.0.0.1", "port": admin_ports[dst_i], "node_id": node_ids[dst_i]}
                        for dst_i, s, e in SCALE_RANGES
                    ]
                }
                dfly_push_config(admin_ports, dfly_build_config(ports, node_ids, slots_4m_post, migs_in))
                dfly_wait_migrations_finished([admin_ports[3]], expected_count=3)
                slots_3m_final = [[INITIAL_SLOTS[0]], [INITIAL_SLOTS[1]], [INITIAL_SLOTS[2]]]
                dfly_push_config(admin_ports[:3], dfly_build_config(ports[:3], node_ids[:3], slots_3m_final))
            else:
                for dst_i, s, e in SCALE_RANGES:
                    valkey_migrate_slot_range(
                        ports[3], ports[dst_i], node_ids[3], node_ids[dst_i], ports, s, e
                    )
            scale_in_s = time.perf_counter() - t_in0
            time.sleep(0.3)
        finally:
            stop_in.set()
            t_bg_in.join(timeout=5.0)

        # Remove drained M3
        procs[3].send_signal(signal.SIGINT)
        try:
            procs[3].wait(timeout=5)
        except Exception:
            procs[3].kill()
        if engine != "dragonfly":
            for p in ports[:3]:
                try:
                    cmd(p, "CLUSTER", "FORGET", nid3, timeout=3.0)
                except Exception:
                    pass

        during_in = in_holder["res"]
        ret_in = 100.0 * during_in["ops_sec"] / max(steady_3m["ops_sec"], 1.0)
        missing_in = verify_keys_on_map(scale_keys, map_3m)
        print(
            f"[3] Scale-In  4M->3M (4,096 slots / {len(scale_keys):,} keys): "
            f"drain={scale_in_s:.3f}s ({len(scale_keys) / scale_in_s:,.0f} keys/s, "
            f"{mig_mb / scale_in_s:.1f} MB/s) | missing={missing_in}"
        )
        print(
            f"    Under Scale-In:  {during_in['ops_sec']:,.0f} ops/s ({ret_in:.1f}% retention) | "
            f"p50 {during_in['p50_ms']:.3f}ms | p99 {during_in['p99_ms']:.3f}ms | "
            f"p99.9 {during_in['p999_ms']:.3f}ms | max {during_in['max_ms']:.2f}ms | "
            f"MOVED={during_in['moved_redirects']} ASK={during_in['ask_redirects']} errs={during_in['errors']}"
        )

        return {
            "engine": engine,
            "dataset_keys": DATASET_KEYS,
            "value_bytes": VALUE_BYTES,
            "migrated_slots": 4096,
            "migrated_keys": len(scale_keys),
            "migrated_mb": round(mig_mb, 2),
            "steady_3m_memtier_p16": mt_3m,
            "steady_3m_p1": steady_3m,
            "scale_out_3m_to_4m": {
                "join_s": round(join_s, 3),
                "migrate_s": round(scale_out_s, 3),
                "keys_per_sec": round(len(scale_keys) / scale_out_s, 1),
                "mb_per_sec": round(mig_mb / scale_out_s, 2),
                "throughput_retention_pct": round(ret_out, 1),
                "client_load": during_out,
                "missing_keys": missing_out,
            },
            "steady_4m_memtier_p16": mt_4m,
            "scale_out_memtier_gain": round(scale_gain, 3),
            "scale_in_4m_to_3m": {
                "drain_s": round(scale_in_s, 3),
                "keys_per_sec": round(len(scale_keys) / scale_in_s, 1),
                "mb_per_sec": round(mig_mb / scale_in_s, 2),
                "throughput_retention_pct": round(ret_in, 1),
                "client_load": during_in,
                "missing_keys": missing_in,
            },
        }
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        shutil.rmtree(work_dir, ignore_errors=True)


def wait_replica_up(replica_port: int, timeout: float = 20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            _, info = cmd(replica_port, "INFO", "replication", timeout=2.0)
            if "master_link_status:up" in (info or ""):
                return
        except Exception:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"replica on port {replica_port} did not reach master_link_status:up")


def verify_keys_on_replica(replica_port: int, keys, timeout: float = 15.0) -> int:
    """Enable READONLY on replica and verify all migrated keys replicated with 0 missing."""
    deadline = time.time() + timeout
    while True:
        missing = 0
        with socket.create_connection(("127.0.0.1", replica_port), timeout=10.0) as s:
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            f = s.makefile("rb")
            s.sendall(enc("READONLY"))
            read_resp(f)
            for b in range(0, len(keys), 200):
                chunk = keys[b : b + 200]
                buf = b"".join(enc("EXISTS", k) for k in chunk)
                s.sendall(buf)
                for _ in chunk:
                    t, v = read_resp(f)
                    if t != ":" or v != 1:
                        missing += 1
        if missing == 0 or time.time() >= deadline:
            return missing
        time.sleep(0.1)


def run_rudis_ha(base_port: int):
    """Production HA Cluster Autoscaling: 3M+3R -> 4M+4R -> 3M+3R with full replica integrity."""
    work_dir = f"/var/tmp/rudis_autoscale_ha_{os.getpid()}"
    os.makedirs(work_dir, exist_ok=True)
    m_ports = [base_port + i * 10 for i in range(4)]       # M0..M3 on cores [8-15]
    r_ports = [base_port + 50 + i * 10 for i in range(4)]  # R0..R3 on cores [16-23]
    r_cpus = ["16-17", "18-19", "20-21", "22-23"]
    procs = []
    try:
        print(f"\n{'=' * 96}")
        print(f"  HA CLUSTER AUTOSCALING — RUDIS 3M+3R -> 4M+4R -> 3M+3R ({DATASET_KEYS:,} x {VALUE_BYTES}B)")
        print(f"{'=' * 96}")

        m_ids = []
        for i in range(3):
            procs.append(spawn_node("rudis", m_ports[i], NODE_CPUS[i], os.path.join(work_dir, f"M{i}"), node_idx=i))
            _, nid = cmd(m_ports[i], "CLUSTER", "MYID")
            m_ids.append(nid)
            s, e = INITIAL_SLOTS[i]
            cmd(m_ports[i], "CLUSTER", "ADDSLOTSRANGE", str(s), str(e))
        r_ids = []
        for i in range(3):
            procs.append(spawn_node("rudis", r_ports[i], r_cpus[i], os.path.join(work_dir, f"R{i}"), node_idx=i + 4))
            _, rid = cmd(r_ports[i], "CLUSTER", "MYID")
            r_ids.append(rid)
        for p in m_ports[1:3] + r_ports[:3]:
            cmd(m_ports[0], "CLUSTER", "MEET", "127.0.0.1", str(p))
        for i in range(3):
            wait_node_known([r_ports[i]], m_ids[i])
            cmd(r_ports[i], "CLUSTER", "REPLICATE", m_ids[i])
        wait_cluster_ok(m_ports[:3] + r_ports[:3])
        for i in range(3):
            wait_replica_up(r_ports[i])
        print(f"[0] 3M+3R HA cluster ready (masters={m_ports[:3]}, replicas={r_ports[:3]})")

        dt_load, scale_keys = preload_keys(m_ports[:3], DATASET_KEYS, VALUE_BYTES)
        mig_mb = (len(scale_keys) * VALUE_BYTES) / (1024 * 1024)
        print(f"[0] Pre-loaded {DATASET_KEYS:,} x {VALUE_BYTES}B in {dt_load:.2f}s ({len(scale_keys):,} keys / {mig_mb:.1f} MB in 4,096 scale slots)")

        map_3m = [0] * 16384
        for idx, (s, e) in enumerate(INITIAL_SLOTS):
            for sl in range(s, e + 1):
                map_3m[sl] = m_ports[idx]

        mt_3m = run_memtier_cluster(m_ports[0], work_dir, "ha_3m3r")
        steady_3m = run_steady_load(map_3m, duration_s=STEADY_TIME, n_workers=12, write_ratio=0.5)
        print(f"[1A] 3M+3R Steady memtier (P16): {mt_3m['ops_sec']:,.0f} ops/s | p50 {mt_3m['p50_ms']:.3f}ms | p99 {mt_3m['p99_ms']:.3f}ms")
        print(f"[1B] 3M+3R Steady P=1 (12w):     {steady_3m['ops_sec']:,.0f} ops/s | p50 {steady_3m['p50_ms']:.3f}ms | p99 {steady_3m['p99_ms']:.3f}ms")

        # Scale-Out: join M3 + R3 (replica of M3), migrate 4,096 slots into M3 under live traffic
        t_join0 = time.perf_counter()
        p_m3 = spawn_node("rudis", m_ports[3], NODE_CPUS[3], os.path.join(work_dir, "M3"), node_idx=3)
        p_r3 = spawn_node("rudis", r_ports[3], r_cpus[3], os.path.join(work_dir, "R3"), node_idx=7)
        procs.extend([p_m3, p_r3])
        _, m3_id = cmd(m_ports[3], "CLUSTER", "MYID")
        _, r3_id = cmd(r_ports[3], "CLUSTER", "MYID")
        cmd(m_ports[3], "CLUSTER", "MEET", "127.0.0.1", str(m_ports[0]))
        cmd(r_ports[3], "CLUSTER", "MEET", "127.0.0.1", str(m_ports[3]))
        wait_node_known(m_ports + [r_ports[3]], m3_id)
        cmd(r_ports[3], "CLUSTER", "REPLICATE", m3_id)
        wait_replica_up(r_ports[3])
        join_s = time.perf_counter() - t_join0

        stop_out = threading.Event()
        out_holder = {}
        t_bg_out = threading.Thread(
            target=lambda: out_holder.__setitem__(
                "res", run_steady_load(map_3m, 180.0, n_workers=12, write_ratio=0.5, stop_event=stop_out)
            ),
            daemon=True,
        )
        t_bg_out.start()
        time.sleep(0.3)

        t_out0 = time.perf_counter()
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                futs = [ex.submit(rudis_migrate_ranges, m_ports[3], [(s, e)]) for _, s, e in SCALE_RANGES]
                for f in futs:
                    f.result()
            scale_out_s = time.perf_counter() - t_out0
            time.sleep(0.3)
        finally:
            stop_out.set()
            t_bg_out.join(timeout=5.0)

        during_out = out_holder["res"]
        ret_out = 100.0 * during_out["ops_sec"] / max(steady_3m["ops_sec"], 1.0)
        map_4m = list(map_3m)
        for _, s, e in SCALE_RANGES:
            for sl in range(s, e + 1):
                map_4m[sl] = m_ports[3]
        missing_m3 = verify_keys_on_map(scale_keys, map_4m)
        missing_r3 = verify_keys_on_replica(r_ports[3], scale_keys)
        mt_4m = run_memtier_cluster(m_ports[0], work_dir, "ha_4m4r")
        print(
            f"[2] HA Scale-Out 3M3R->4M4R: join={join_s:.2f}s | migrate={scale_out_s:.3f}s "
            f"({len(scale_keys) / scale_out_s:,.0f} keys/s, {mig_mb / scale_out_s:.1f} MB/s) | "
            f"missing_M3={missing_m3} missing_R3={missing_r3}"
        )
        print(
            f"    Under HA Scale-Out: {during_out['ops_sec']:,.0f} ops/s ({ret_out:.1f}% ret) | "
            f"p50 {during_out['p50_ms']:.3f}ms | p99 {during_out['p99_ms']:.3f}ms | "
            f"p99.9 {during_out['p999_ms']:.3f}ms | max {during_out['max_ms']:.2f}ms | errs={during_out['errors']}"
        )
        print(f"[2B] 4M+4R Steady memtier (P16): {mt_4m['ops_sec']:,.0f} ops/s | p50 {mt_4m['p50_ms']:.3f}ms | p99 {mt_4m['p99_ms']:.3f}ms")

        # Scale-In: drain M3 -> M0/M1/M2 under live traffic, verify masters & replicas
        stop_in = threading.Event()
        in_holder = {}
        t_bg_in = threading.Thread(
            target=lambda: in_holder.__setitem__(
                "res", run_steady_load(map_4m, 180.0, n_workers=12, write_ratio=0.5, stop_event=stop_in)
            ),
            daemon=True,
        )
        t_bg_in.start()
        time.sleep(0.3)

        t_in0 = time.perf_counter()
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                futs = [ex.submit(rudis_migrate_ranges, m_ports[dst_i], [(s, e)]) for dst_i, s, e in SCALE_RANGES]
                for f in futs:
                    f.result()
            scale_in_s = time.perf_counter() - t_in0
            time.sleep(0.3)
        finally:
            stop_in.set()
            t_bg_in.join(timeout=5.0)

        for pr in (p_m3, p_r3):
            pr.send_signal(signal.SIGINT)
            try:
                pr.wait(timeout=5)
            except Exception:
                pr.kill()

        during_in = in_holder["res"]
        ret_in = 100.0 * during_in["ops_sec"] / max(steady_3m["ops_sec"], 1.0)
        missing_in = verify_keys_on_map(scale_keys, map_3m)
        # Verify each original replica R0/R1/R2 also received all drained keys
        missing_reps_in = 0
        for dst_i, s, e in SCALE_RANGES:
            sub_keys = [k for k in scale_keys if s <= key_slot(k) <= e]
            missing_reps_in += verify_keys_on_replica(r_ports[dst_i], sub_keys)
        print(
            f"[3] HA Scale-In  4M4R->3M3R: drain={scale_in_s:.3f}s "
            f"({len(scale_keys) / scale_in_s:,.0f} keys/s, {mig_mb / scale_in_s:.1f} MB/s) | "
            f"missing_masters={missing_in} missing_replicas={missing_reps_in}"
        )
        print(
            f"    Under HA Scale-In:  {during_in['ops_sec']:,.0f} ops/s ({ret_in:.1f}% ret) | "
            f"p50 {during_in['p50_ms']:.3f}ms | p99 {during_in['p99_ms']:.3f}ms | "
            f"p99.9 {during_in['p999_ms']:.3f}ms | max {during_in['max_ms']:.2f}ms | errs={during_in['errors']}"
        )

        return {
            "topology": "3M+3R -> 4M+4R -> 3M+3R (full replication active)",
            "dataset_keys": DATASET_KEYS,
            "value_bytes": VALUE_BYTES,
            "migrated_slots": 4096,
            "migrated_keys": len(scale_keys),
            "migrated_mb": round(mig_mb, 2),
            "steady_3m3r_memtier_p16": mt_3m,
            "steady_3m3r_p1": steady_3m,
            "scale_out_3m3r_to_4m4r": {
                "join_and_repl_s": round(join_s, 3),
                "migrate_s": round(scale_out_s, 3),
                "keys_per_sec": round(len(scale_keys) / scale_out_s, 1),
                "mb_per_sec": round(mig_mb / scale_out_s, 2),
                "throughput_retention_pct": round(ret_out, 1),
                "client_load": during_out,
                "missing_master_keys": missing_m3,
                "missing_replica_keys": missing_r3,
            },
            "steady_4m4r_memtier_p16": mt_4m,
            "scale_in_4m4r_to_3m3r": {
                "drain_s": round(scale_in_s, 3),
                "keys_per_sec": round(len(scale_keys) / scale_in_s, 1),
                "mb_per_sec": round(mig_mb / scale_in_s, 2),
                "throughput_retention_pct": round(ret_in, 1),
                "client_load": during_in,
                "missing_master_keys": missing_in,
                "missing_replica_keys": missing_reps_in,
            },
        }
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        shutil.rmtree(work_dir, ignore_errors=True)


def run_rudis_multicore(base_port: int, threads: int = 4):
    """Multi-core horizontal autoscaling: 3M x 4T (12 cores) -> 4M x 4T (16 cores) -> 3M x 4T."""
    work_dir = f"/var/tmp/rudis_autoscale_{threads}t_{os.getpid()}"
    os.makedirs(work_dir, exist_ok=True)
    ports = [base_port + i * 20 for i in range(4)]  # stride 20 for 4-thread per-shard ports
    cpus = ["8-11", "12-15", "16-19", "20-23"]
    procs = []
    try:
        print(f"\n{'=' * 96}")
        print(f"  MULTICORE CLUSTER AUTOSCALING — RUDIS 3Mx{threads}T -> 4Mx{threads}T -> 3Mx{threads}T ({DATASET_KEYS:,} x {VALUE_BYTES}B)")
        print(f"{'=' * 96}")

        node_ids = []
        for i in range(3):
            procs.append(spawn_node("rudis", ports[i], cpus[i], os.path.join(work_dir, f"M{i}"), node_idx=i, threads=threads))
            _, nid = cmd(ports[i], "CLUSTER", "MYID")
            node_ids.append(nid)
            s, e = INITIAL_SLOTS[i]
            cmd(ports[i], "CLUSTER", "ADDSLOTSRANGE", str(s), str(e))
        for i in range(1, 3):
            cmd(ports[0], "CLUSTER", "MEET", "127.0.0.1", str(ports[i]))
        wait_cluster_ok(ports[:3])
        print(f"[0] 3Mx{threads}T cluster ready ({ports[:3]}) on cores [8-19]")

        dt_load, scale_keys = preload_keys(ports[:3], DATASET_KEYS, VALUE_BYTES)
        mig_mb = (len(scale_keys) * VALUE_BYTES) / (1024 * 1024)
        print(f"[0] Pre-loaded {DATASET_KEYS:,} x {VALUE_BYTES}B in {dt_load:.2f}s ({len(scale_keys):,} keys / {mig_mb:.1f} MB in 4,096 scale slots)")

        def run_mt_mc(seed_port: int, tag: str):
            mt_json = os.path.join(work_dir, f"memtier_{tag}.json")
            mt_cmd = [
                "taskset", "-c", "0-7", MEMTIER_BIN,
                "-s", "127.0.0.1", "-p", str(seed_port),
                "--cluster-mode", "--threads=8", "--clients=8", "--pipeline=16",
                "--data-size=128", "--ratio=1:1", "--key-pattern=R:R",
                f"--key-maximum={DATASET_KEYS}", f"--test-time={MEMTIER_TIME}",
                "--hide-histogram", f"--json-out-file={mt_json}",
            ]
            subprocess.run(mt_cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
            with open(mt_json) as fh:
                mt_data = json.load(fh)["ALL STATS"]["Totals"]
            return {
                "ops_sec": round(mt_data["Ops/sec"], 1),
                "p50_ms": round(mt_data["Percentile Latencies"]["p50.00"], 3),
                "p99_ms": round(mt_data["Percentile Latencies"]["p99.00"], 3),
                "p999_ms": round(mt_data["Percentile Latencies"]["p99.90"], 3),
            }

        mt_3m = run_mt_mc(ports[0], "3mx4t")
        print(f"[1] 3Mx{threads}T Steady memtier (P16, 64c, 128B): {mt_3m['ops_sec']:,.0f} ops/s | p50 {mt_3m['p50_ms']:.3f}ms | p99 {mt_3m['p99_ms']:.3f}ms")

        map_3m = [0] * 16384
        for idx, (s, e) in enumerate(INITIAL_SLOTS):
            for sl in range(s, e + 1):
                map_3m[sl] = ports[idx]

        # Scale-Out: join M3 (4 threads on [20-23]) and migrate 4,096 slots in parallel
        t_join0 = time.perf_counter()
        procs.append(spawn_node("rudis", ports[3], cpus[3], os.path.join(work_dir, "M3"), node_idx=3, threads=threads))
        _, nid3 = cmd(ports[3], "CLUSTER", "MYID")
        node_ids.append(nid3)
        cmd(ports[3], "CLUSTER", "MEET", "127.0.0.1", str(ports[0]))
        wait_node_known(ports, nid3)
        join_s = time.perf_counter() - t_join0

        stop_out = threading.Event()
        out_holder = {}
        t_bg_out = threading.Thread(
            target=lambda: out_holder.__setitem__(
                "res", run_steady_load(map_3m, 180.0, n_workers=12, write_ratio=0.5, stop_event=stop_out)
            ),
            daemon=True,
        )
        t_bg_out.start()
        time.sleep(0.3)

        t_out0 = time.perf_counter()
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                futs = [ex.submit(rudis_migrate_ranges, ports[3], [(s, e)]) for _, s, e in SCALE_RANGES]
                for f in futs:
                    f.result()
            scale_out_s = time.perf_counter() - t_out0
            time.sleep(0.3)
        finally:
            stop_out.set()
            t_bg_out.join(timeout=5.0)

        during_out = out_holder["res"]
        map_4m = list(map_3m)
        for _, s, e in SCALE_RANGES:
            for sl in range(s, e + 1):
                map_4m[sl] = ports[3]
        missing_out = verify_keys_on_map(scale_keys, map_4m)
        mt_4m = run_mt_mc(ports[0], "4mx4t")
        gain = mt_4m["ops_sec"] / max(mt_3m["ops_sec"], 1.0)
        print(
            f"[2] 4T Scale-Out 3Mx4T->4Mx4T: join={join_s:.2f}s | migrate={scale_out_s:.3f}s "
            f"({len(scale_keys) / scale_out_s:,.0f} keys/s, {mig_mb / scale_out_s:.1f} MB/s) | missing={missing_out}"
        )
        print(
            f"    Under Scale-Out: {during_out['ops_sec']:,.0f} ops/s | p50 {during_out['p50_ms']:.3f}ms | "
            f"p99 {during_out['p99_ms']:.3f}ms | max {during_out['max_ms']:.2f}ms | errs={during_out['errors']}"
        )
        print(
            f"[2B] 4Mx{threads}T Steady memtier (P16, 64c, 128B): {mt_4m['ops_sec']:,.0f} ops/s ({gain:.2f}x vs 3Mx{threads}T) | "
            f"p50 {mt_4m['p50_ms']:.3f}ms | p99 {mt_4m['p99_ms']:.3f}ms"
        )

        # Scale-In: drain 4,096 slots back from M3 -> M0/M1/M2
        stop_in = threading.Event()
        in_holder = {}
        t_bg_in = threading.Thread(
            target=lambda: in_holder.__setitem__(
                "res", run_steady_load(map_4m, 180.0, n_workers=12, write_ratio=0.5, stop_event=stop_in)
            ),
            daemon=True,
        )
        t_bg_in.start()
        time.sleep(0.3)

        t_in0 = time.perf_counter()
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
                futs = [ex.submit(rudis_migrate_ranges, ports[dst_i], [(s, e)]) for dst_i, s, e in SCALE_RANGES]
                for f in futs:
                    f.result()
            scale_in_s = time.perf_counter() - t_in0
            time.sleep(0.3)
        finally:
            stop_in.set()
            t_bg_in.join(timeout=5.0)

        procs[3].send_signal(signal.SIGINT)
        try:
            procs[3].wait(timeout=5)
        except Exception:
            procs[3].kill()
        during_in = in_holder["res"]
        missing_in = verify_keys_on_map(scale_keys, map_3m)
        print(
            f"[3] 4T Scale-In  4Mx4T->3Mx4T: drain={scale_in_s:.3f}s "
            f"({len(scale_keys) / scale_in_s:,.0f} keys/s, {mig_mb / scale_in_s:.1f} MB/s) | missing={missing_in}"
        )
        print(
            f"    Under Scale-In:  {during_in['ops_sec']:,.0f} ops/s | p50 {during_in['p50_ms']:.3f}ms | "
            f"p99 {during_in['p99_ms']:.3f}ms | max {during_in['max_ms']:.2f}ms | errs={during_in['errors']}"
        )

        return {
            "topology": f"3Mx{threads}T (12 cores) -> 4Mx{threads}T (16 cores) -> 3Mx{threads}T",
            "dataset_keys": DATASET_KEYS,
            "value_bytes": VALUE_BYTES,
            "migrated_slots": 4096,
            "migrated_keys": len(scale_keys),
            "migrated_mb": round(mig_mb, 2),
            "steady_3m_memtier_p16": mt_3m,
            "scale_out": {
                "join_s": round(join_s, 3),
                "migrate_s": round(scale_out_s, 3),
                "keys_per_sec": round(len(scale_keys) / scale_out_s, 1),
                "mb_per_sec": round(mig_mb / scale_out_s, 2),
                "client_load": during_out,
                "missing_keys": missing_out,
            },
            "steady_4m_memtier_p16": mt_4m,
            "scale_out_memtier_gain": round(gain, 3),
            "scale_in": {
                "drain_s": round(scale_in_s, 3),
                "keys_per_sec": round(len(scale_keys) / scale_in_s, 1),
                "mb_per_sec": round(mig_mb / scale_in_s, 2),
                "client_load": during_in,
                "missing_keys": missing_in,
            },
        }
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        shutil.rmtree(work_dir, ignore_errors=True)


def main():
    install_watchdog(HARD_TIMEOUT_S, "benchmark_autoscaling.py")
    engines = sys.argv[1:] if len(sys.argv) > 1 else ["rudis", "dragonfly", "valkey"]
    results = {}
    if os.path.exists(OUT_JSON) and len(sys.argv) > 1:
        try:
            with open(OUT_JSON) as fh:
                results = json.load(fh)
        except Exception:
            results = {}
    base_port = 17200
    for eng in engines:
        if eng == "rudis-ha":
            results["rudis_ha_3m3r_to_4m4r"] = run_rudis_ha(17500)
            continue
        if eng == "rudis-4t":
            results["rudis_multicore_3mx4t_to_4mx4t"] = run_rudis_multicore(17600, threads=4)
            continue
        if eng == "valkey" and not os.path.exists(VALKEY_BIN):
            print(f"[!] Skipping valkey ({VALKEY_BIN} not found)")
            continue
        if eng == "dragonfly" and not os.path.exists(DRAGONFLY_BIN):
            print(f"[!] Skipping dragonfly ({DRAGONFLY_BIN} not found)")
            continue
        results[eng] = run_engine(eng, base_port)
        base_port += 100

    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    with open(OUT_JSON, "w") as fh:
        json.dump(results, fh, indent=2)
    print(f"\n[+] Saved autoscaling results to {OUT_JSON}")

    present = [e for e in ("rudis", "dragonfly", "valkey") if e in results]
    if len(present) >= 2:
        print("\n" + "=" * 102)
        print("  CLUSTER AUTOSCALING SUMMARY — " + " vs ".join(e.upper() for e in present))
        print("=" * 102)
        for e in present:
            d = results[e]
            so = d["scale_out_3m_to_4m"]
            si = d["scale_in_4m_to_3m"]
            print(
                f"  [{e.upper():9s}] Scale-Out: {so['migrate_s']:6.3f}s ({so['mb_per_sec']:5.1f} MB/s, "
                f"{so['throughput_retention_pct']:5.1f}% ret, p99 {so['client_load']['p99_ms']:5.2f}ms, miss={so['missing_keys']}) | "
                f"Scale-In: {si['drain_s']:6.3f}s ({si['mb_per_sec']:5.1f} MB/s, "
                f"{si['throughput_retention_pct']:5.1f}% ret, p99 {si['client_load']['p99_ms']:5.2f}ms, miss={si['missing_keys']})"
            )


if __name__ == "__main__":
    main()
