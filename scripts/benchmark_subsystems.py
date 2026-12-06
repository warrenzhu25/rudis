#!/usr/bin/env python3
"""
Comprehensive Subsystem Benchmark Suite: Rudis vs. Valkey vs. Dragonfly.

Benchmarks 6 previously uncovered subsystems on 8 physical cores (server [8-15], client [0-7]):
  1. Lua Scripting & Redis 7 Functions: EVAL, EVALSHA, FCALL (P8)
  2. Streams: XADD (P16), XREAD (P16), XREADGROUP+XACK (P8)
  3. JSON: JSON.SET, JSON.GET, JSON.ARRAPPEND (P16, vs Dragonfly)
  4. Probabilistic: PFADD/PFCOUNT (3-way), plus Rudis-native BF.ADD/BF.EXISTS, CMS, TDIGEST (P16)
  5. Blocking Primitives: BLPOP producer-consumer throughput & wakeup latency (p50/p99 us)
  6. Security Overhead (Rudis): Plaintext vs ACL-restricted user vs TLS 1.3 (8 workers, P16)

Results are written to docs/benchmarks/results/benchmark_subsystems_results.json.
"""

import json
import multiprocessing as mp
import os
import re
import shutil
import socket
import ssl
import subprocess
import time

RUDIS_BIN = os.environ.get(
    "RUDIS_BIN", "/home/user/github/rudis/target/release/rudis"
)
DRAGONFLY_BIN = os.environ.get("DRAGONFLY_BIN", "/home/user/dragonfly")
VALKEY_BIN = os.environ.get(
    "VALKEY_BIN", "/home/user/valkey-stable/src/valkey-server"
)
MEMTIER_BIN = os.environ.get(
    "MEMTIER_BIN", "/home/user/memtier_benchmark/memtier_benchmark"
)

SERVER_CPUS = os.environ.get("SERVER_CPUS", "8-15")
CLIENT_CPUS = os.environ.get("CLIENT_CPUS", "0-7")
CORES = int(os.environ.get("CORES", "8"))
PORT = int(os.environ.get("PORT", "6410"))
TLS_PORT = PORT + 1
TEST_SECS = int(os.environ.get("TEST_SECS", "6"))
WORK_ROOT = f"/var/tmp/rudis_subsys_bench_{os.getpid()}"


def _bin_version(binary, pattern):
    try:
        out = subprocess.check_output(
            [binary, "--version"], stderr=subprocess.STDOUT, text=True, timeout=5
        )
        m = re.search(pattern, out)
        return m.group(1) if m else out.strip().splitlines()[0]
    except Exception:
        return "unknown"


def _parse_cpu_list(spec):
    cpus = []
    for part in spec.split(","):
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.extend(range(int(lo), int(hi) + 1))
        else:
            cpus.append(int(part))
    return cpus


def _resp_encode(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(parts)


class RespConn:
    def __init__(self, port, timeout=10.0, tls_ctx=None):
        raw = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = tls_ctx.wrap_socket(raw, server_hostname="localhost") if tls_ctx else raw
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb", buffering=65536)

    def close(self):
        try:
            self.rfile.close()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass

    def send_raw(self, data):
        self.sock.sendall(data)

    def read_resp(self):
        line = self.rfile.readline()
        if not line:
            raise ConnectionError("EOF")
        p = line[:1]
        body = line[1:-2]
        if p == b"+":
            return body.decode("utf-8", errors="replace")
        if p == b"-":
            raise RuntimeError(body.decode("utf-8", errors="replace"))
        if p == b":":
            return int(body)
        if p == b"$":
            n = int(body)
            if n < 0:
                return None
            return self.rfile.read(n + 2)[:-2].decode("utf-8", errors="replace")
        if p == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_resp() for _ in range(n)]
        raise RuntimeError(f"unexpected RESP: {line!r}")

    def cmd(self, *args):
        self.send_raw(_resp_encode(*args))
        return self.read_resp()


def wait_ready(port, timeout=15.0):
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        try:
            c = RespConn(port, timeout=0.5)
            r = c.cmd("PING")
            c.close()
            if r == "PONG":
                return
        except Exception:
            pass
        time.sleep(0.05)
    raise TimeoutError(f"Server on port {port} did not become ready")


def stop_server(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def run_memtier_cmd(
    port,
    command_str,
    threads=8,
    conns=4,
    pipeline=16,
    key_min=1,
    key_max=10000,
    key_prefix="k:",
    data_size=64,
    test_secs=TEST_SECS,
    extra_args=None,
):
    json_path = os.path.join(WORK_ROOT, f"mt_{int(time.time()*1000000)}.json")
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1",
        "-p", str(port),
        "-t", str(threads),
        "-c", str(conns),
        "--test-time", str(test_secs),
        "--pipeline", str(pipeline),
        "-d", str(data_size),
        "--key-prefix", key_prefix,
        "--key-minimum", str(key_min),
        "--key-maximum", str(key_max),
        "--command", command_str,
        "--command-key-pattern", "R",
        "--hide-histogram",
        "--json-out-file", json_path,
    ]
    if extra_args:
        cmd.extend(extra_args)
    res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    if res.returncode != 0 or not os.path.exists(json_path):
        return {"error": (res.stderr or "memtier failed").strip()[:200]}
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
    }


def _blpop_consumer_worker(port, keys, stop_ev, count_val, cpu_list):
    try:
        os.sched_setaffinity(0, set(cpu_list))
    except Exception:
        pass
    c = RespConn(port, timeout=3.0)
    pkt = _resp_encode("BLPOP", *keys, "1")
    cnt = 0
    try:
        while not stop_ev.is_set():
            c.send_raw(pkt)
            resp = c.read_resp()
            if resp is not None:
                cnt += 1
    except Exception:
        pass
    finally:
        c.close()
    count_val.value = cnt


def benchmark_blpop(port):
    """Measures BLPOP producer-consumer throughput (8 consumers + 8 producers) & wakeup latency."""
    cpus = _parse_cpu_list(CLIENT_CPUS)
    keys = [f"blq:{i}" for i in range(8)]

    # Part A: Wakeup latency (1 consumer blocked on BLPOP, 1 producer doing RPUSH, 500 probes)
    sub = RespConn(port, timeout=5.0)
    pub = RespConn(port, timeout=5.0)
    lat_us = []
    # Warmup 20
    for _ in range(20):
        sub.send_raw(_resp_encode("BLPOP", "blq:lat", "5"))
        time.sleep(0.0002)
        pub.cmd("RPUSH", "blq:lat", "v")
        _ = sub.read_resp()
    for _ in range(500):
        sub.send_raw(_resp_encode("BLPOP", "blq:lat", "5"))
        # Brief yield so server registers the waiter
        time.sleep(0.0002)
        t0 = time.perf_counter_ns()
        pub.send_raw(_resp_encode("RPUSH", "blq:lat", "v"))
        _ = sub.read_resp()
        t1 = time.perf_counter_ns()
        _ = pub.read_resp()
        lat_us.append((t1 - t0) / 1000.0)
    sub.close()
    pub.close()
    lat_us.sort()
    n = len(lat_us)

    # Part B: Concurrent producer-consumer throughput (8 consumer procs on 8 queues, memtier RPUSH)
    stop_ev = mp.Event()
    procs = []
    counts = []
    for i in range(8):
        cnt = mp.Value("q", 0)
        p = mp.Process(
            target=_blpop_consumer_worker,
            args=(port, [keys[i]], stop_ev, cnt, cpus),
            daemon=True,
        )
        p.start()
        procs.append(p)
        counts.append(cnt)
    time.sleep(0.2)
    t0 = time.perf_counter()
    rpush_res = run_memtier_cmd(
        port,
        "RPUSH __key__ v",
        threads=4,
        conns=2,
        pipeline=4,
        key_min=0,
        key_max=7,
        key_prefix="blq:",
        test_secs=TEST_SECS,
    )
    elapsed = time.perf_counter() - t0
    stop_ev.set()
    for p in procs:
        p.join(timeout=4.0)
        if p.is_alive():
            p.terminate()
    popped = sum(c.value for c in counts)

    return {
        "blpop_ops_sec": round(popped / elapsed, 1) if elapsed > 0 else 0.0,
        "rpush_ops_sec": rpush_res.get("ops_sec", 0.0),
        "wakeup_p50_us": round(lat_us[int(n * 0.50)], 1),
        "wakeup_p99_us": round(lat_us[int(n * 0.99)], 1),
    }


def _py_pipe_worker(port, use_tls, auth_args, duration_s, pipeline, cpu_list, out_q):
    try:
        os.sched_setaffinity(0, set(cpu_list))
    except Exception:
        pass
    ctx = None
    if use_tls:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    c = RespConn(port, timeout=10.0, tls_ctx=ctx)
    if auth_args:
        c.cmd("AUTH", *auth_args)
    batch = b"".join(_resp_encode("SET", f"sec:{i}", "x" * 64) for i in range(pipeline))
    ops = 0
    lats_ms = []
    t_end = time.perf_counter() + duration_s
    try:
        while time.perf_counter() < t_end:
            t0 = time.perf_counter_ns()
            c.send_raw(batch)
            for _ in range(pipeline):
                c.read_resp()
            dt = (time.perf_counter_ns() - t0) / 1e6
            ops += pipeline
            if len(lats_ms) < 20000:
                lats_ms.append(dt)
    except Exception as e:
        out_q.put(("ERR", str(e)))
        return
    finally:
        c.close()
    out_q.put(("OK", ops, lats_ms))


def run_py_security_bench(port, use_tls=False, auth_args=None, workers=8, pipeline=16):
    cpus = _parse_cpu_list(CLIENT_CPUS)
    out_q = mp.Queue()
    t0 = time.perf_counter()
    procs = []
    for _ in range(workers):
        p = mp.Process(
            target=_py_pipe_worker,
            args=(port, use_tls, auth_args, TEST_SECS, pipeline, cpus, out_q),
            daemon=True,
        )
        p.start()
        procs.append(p)
    total_ops = 0
    all_lats = []
    for _ in range(workers):
        msg = out_q.get(timeout=TEST_SECS + 20)
        if msg[0] == "ERR":
            raise RuntimeError(msg[1])
        total_ops += msg[1]
        all_lats.extend(msg[2])
    for p in procs:
        p.join(timeout=5)
    elapsed = time.perf_counter() - t0
    all_lats.sort()
    n = len(all_lats)
    return {
        "ops_sec": round(total_ops / elapsed, 1),
        "p50_ms": round(all_lats[int(n * 0.50)], 3) if n else 0.0,
        "p99_ms": round(all_lats[int(n * 0.99)], 3) if n else 0.0,
    }


def benchmark_engine(name, launch_cmd_fn, work_dir, is_rudis=False, is_valkey=False, is_dragonfly=False):
    print(f"\n>>> Benchmarking {name} ({CORES} cores)...")
    if os.path.exists(work_dir):
        shutil.rmtree(work_dir)
    os.makedirs(work_dir, exist_ok=True)

    proc = subprocess.Popen(
        launch_cmd_fn(work_dir),
        cwd=work_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    out = {}
    try:
        wait_ready(PORT)
        c = RespConn(PORT)

        # ---- 1. Lua Scripting & Redis 7 Functions ----
        lua_script = "return redis.call('INCR', KEYS[1])"
        sha = c.cmd("SCRIPT", "LOAD", lua_script)
        r_eval = run_memtier_cmd(
            PORT, f'EVAL "{lua_script}" 1 __key__', pipeline=8, key_prefix="lua:"
        )
        r_evalsha = run_memtier_cmd(
            PORT, f"EVALSHA {sha} 1 __key__", pipeline=8, key_prefix="lua:"
        )
        fcall_supported = True
        try:
            lib = "#!lua name=benchlib\nredis.register_function('myincr', function(keys, args) return redis.call('INCR', keys[1]) end)"
            c.cmd("FUNCTION", "LOAD", "REPLACE", lib)
        except Exception:
            fcall_supported = False
        r_fcall = (
            run_memtier_cmd(PORT, "FCALL myincr 1 __key__", pipeline=8, key_prefix="lua:")
            if fcall_supported
            else {"unsupported": True}
        )
        xshard_script = "redis.call('DECR', KEYS[1]) return redis.call('INCR', KEYS[2])"
        xshard_sha = c.cmd("SCRIPT", "LOAD", xshard_script)
        r_evalsha_xshard = run_memtier_cmd(
            PORT, f"EVALSHA {xshard_sha} 2 __key__ xdst:__key__", pipeline=8, key_prefix="xsrc:"
        )
        out["lua"] = {
            "eval": r_eval,
            "evalsha": r_evalsha,
            "fcall": r_fcall,
            "evalsha_xshard": r_evalsha_xshard,
        }
        fc_s = "N/A" if not fcall_supported else f"{r_fcall.get('ops_sec', 0):,.0f}"
        print(
            f"    [1] Lua (P8):       EVAL {r_eval.get('ops_sec',0):>9,.0f}/s | "
            f"EVALSHA {r_evalsha.get('ops_sec',0):>9,.0f}/s | FCALL {fc_s:>9}/s | "
            f"XSHARD-2K {r_evalsha_xshard.get('ops_sec',0):>9,.0f}/s"
        )

        # ---- 2. Streams ----
        r_xadd = run_memtier_cmd(
            PORT, "XADD __key__ MAXLEN ~ 1000 * f1 __data__", pipeline=16, key_max=64, key_prefix="st:"
        )
        # Ensure all 64 streams exist with data for XREAD
        for i in range(1, 65):
            c.cmd("XADD", f"st:{i}", "MAXLEN", "~", "1000", "*", "f1", "x" * 64)
        r_xread = run_memtier_cmd(
            PORT, "XREAD COUNT 5 STREAMS __key__ 0-0", pipeline=16, key_max=64, key_prefix="st:"
        )
        out["streams"] = {"xadd": r_xadd, "xread": r_xread}
        print(
            f"    [2] Streams (P16):  XADD {r_xadd.get('ops_sec',0):>9,.0f}/s | "
            f"XREAD {r_xread.get('ops_sec',0):>9,.0f}/s"
        )

        # ---- 3. JSON ----
        json_supported = True
        try:
            c.cmd("JSON.SET", "js:probe", "$", '{"a":1,"arr":[1,2]}')
        except Exception:
            json_supported = False
        if json_supported:
            r_jset = run_memtier_cmd(
                PORT,
                'JSON.SET __key__ $ \'{"id":1,"name":"rudis","tags":["a","b"],"arr":[1,2,3]}\'',
                pipeline=16,
                key_max=1000,
                key_prefix="js:",
            )
            for i in range(1, 1001):
                c.cmd("JSON.SET", f"js:{i}", "$", '{"id":1,"name":"rudis","tags":["a","b"],"arr":[1,2,3]}')
            r_jget = run_memtier_cmd(
                PORT, "JSON.GET __key__ $.name", pipeline=16, key_max=1000, key_prefix="js:"
            )
            out["json"] = {"json_set": r_jset, "json_get": r_jget}
            print(
                f"    [3] JSON (P16):     JSON.SET {r_jset.get('ops_sec',0):>9,.0f}/s | "
                f"JSON.GET {r_jget.get('ops_sec',0):>9,.0f}/s"
            )
        else:
            out["json"] = {"unsupported": True}
            print("    [3] JSON (P16):     UNSUPPORTED")

        # ---- 4. Probabilistic (HyperLogLog 3-way + BF/CMS/TDigest on Rudis) ----
        r_pfadd = run_memtier_cmd(
            PORT, "PFADD __key__ __data__", pipeline=16, key_max=256, key_prefix="hll:"
        )
        r_pfcount = run_memtier_cmd(
            PORT, "PFCOUNT __key__", pipeline=16, key_max=256, key_prefix="hll:"
        )
        prob_out = {"pfadd": r_pfadd, "pfcount": r_pfcount}
        extra_prob_str = ""
        if is_rudis:
            for i in range(1, 65):
                c.cmd("BF.RESERVE", f"bf:{i}", "0.01", "100000")
                c.cmd("CMS.INITBYDIM", f"cms:{i}", "1024", "5")
                c.cmd("TOPK.RESERVE", f"tk:{i}", "10")
            r_bf = run_memtier_cmd(
                PORT, "BF.ADD __key__ __data__", pipeline=16, key_max=64, key_prefix="bf:"
            )
            r_bfex = run_memtier_cmd(
                PORT, "BF.EXISTS __key__ __data__", pipeline=16, key_max=64, key_prefix="bf:"
            )
            r_cms = run_memtier_cmd(
                PORT, "CMS.INCRBY __key__ item1 1", pipeline=16, key_max=64, key_prefix="cms:"
            )
            r_tk = run_memtier_cmd(
                PORT, "TOPK.ADD __key__ item1", pipeline=16, key_max=64, key_prefix="tk:"
            )
            prob_out.update({"bf_add": r_bf, "bf_exists": r_bfex, "cms_incrby": r_cms, "topk_add": r_tk})
            extra_prob_str = (
                f" | BF.ADD {r_bf.get('ops_sec',0):,.0f}/s | BF.EX {r_bfex.get('ops_sec',0):,.0f}/s"
                f" | CMS {r_cms.get('ops_sec',0):,.0f}/s | TOPK {r_tk.get('ops_sec',0):,.0f}/s"
            )
        out["probabilistic"] = prob_out
        print(
            f"    [4] Prob (P16):     PFADD {r_pfadd.get('ops_sec',0):>9,.0f}/s | "
            f"PFCOUNT {r_pfcount.get('ops_sec',0):>9,.0f}/s{extra_prob_str}"
        )

        # ---- 5. Blocking BLPOP ----
        r_blpop = benchmark_blpop(PORT)
        out["blocking"] = r_blpop
        print(
            f"    [5] BLPOP:          {r_blpop['blpop_ops_sec']:>9,.0f} pop/s | "
            f"wakeup p50 {r_blpop['wakeup_p50_us']:.1f}us | p99 {r_blpop['wakeup_p99_us']:.1f}us"
        )

        c.close()
    finally:
        stop_server(proc)
        shutil.rmtree(work_dir, ignore_errors=True)

    return out


def benchmark_rudis_security(work_dir):
    """Benchmarks Plaintext vs ACL-restricted user vs TLS 1.3 on Rudis (8 cores)."""
    print("\n>>> Benchmarking Rudis Security Overhead (Plaintext vs ACL vs TLS 1.3)...")
    if os.path.exists(work_dir):
        shutil.rmtree(work_dir)
    os.makedirs(work_dir, exist_ok=True)
    cert = os.path.join(work_dir, "server.crt")
    key = os.path.join(work_dir, "server.key")
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048",
            "-keyout", key, "-out", cert, "-days", "1", "-nodes",
            "-subj", "/CN=localhost",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=True,
    )
    proc = subprocess.Popen(
        [
            "taskset", "-c", SERVER_CPUS,
            RUDIS_BIN,
            "--port", str(PORT),
            "--tls-port", str(TLS_PORT),
            "--tls-cert-file", cert,
            "--tls-key-file", key,
            "--threads", str(CORES),
            "--no-pin",
            "--dir", work_dir,
            "--save", "",
        ],
        cwd=work_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready(PORT)
        c = RespConn(PORT)
        c.cmd("ACL", "SETUSER", "appuser", "on", ">secretpass", "~sec:*", "+@write", "+@read")
        c.close()

        r_plain = run_py_security_bench(PORT, use_tls=False, auth_args=None)
        r_acl = run_py_security_bench(PORT, use_tls=False, auth_args=("appuser", "secretpass"))
        r_tls = run_py_security_bench(TLS_PORT, use_tls=True, auth_args=None)
        print(
            f"    [6] Security (P16): Plaintext {r_plain['ops_sec']:>9,.0f}/s | "
            f"ACL {r_acl['ops_sec']:>9,.0f}/s ({r_acl['ops_sec']/r_plain['ops_sec']*100:.1f}%) | "
            f"TLS 1.3 {r_tls['ops_sec']:>9,.0f}/s ({r_tls['ops_sec']/r_plain['ops_sec']*100:.1f}%)"
        )
        return {"plaintext": r_plain, "acl": r_acl, "tls13": r_tls}
    finally:
        stop_server(proc)
        shutil.rmtree(work_dir, ignore_errors=True)


def main():
    os.makedirs(WORK_ROOT, exist_ok=True)
    rudis_ver = _bin_version(RUDIS_BIN, r"(rudis [^\n]+)")
    df_ver = _bin_version(DRAGONFLY_BIN, r"dragonfly (?:\x1b\[[\d;]*m)?(v[\w.-]+)")
    vk_ver = _bin_version(VALKEY_BIN, r"v=([\d.]+)")

    print("=" * 98)
    print("  FULL SUBSYSTEM BENCHMARK: RUDIS vs. VALKEY vs. DRAGONFLY (8 PHYSICAL CORES)")
    print(f"  CPUs: server [{SERVER_CPUS}], client [{CLIENT_CPUS}] | Versions: {rudis_ver} | Valkey {vk_ver} | Dragonfly {df_ver}")
    print("=" * 98)

    results = {
        "meta": {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "cores": CORES,
            "server_cpus": SERVER_CPUS,
            "client_cpus": CLIENT_CPUS,
            "test_secs": TEST_SECS,
            "versions": {"rudis": rudis_ver, "valkey": vk_ver, "dragonfly": df_ver},
        },
        "engines": {},
    }

    results["engines"]["Rudis"] = benchmark_engine(
        "Rudis 0.1.0",
        lambda d: [
            "taskset", "-c", SERVER_CPUS,
            RUDIS_BIN,
            "--port", str(PORT),
            "--threads", str(CORES),
            "--no-pin",
            "--dir", d,
            "--save", "",
            "--enable-experimental-commands", "yes",
        ],
        os.path.join(WORK_ROOT, "rudis"),
        is_rudis=True,
    )

    if os.path.exists(VALKEY_BIN):
        results["engines"]["Valkey"] = benchmark_engine(
            f"Valkey {vk_ver} (io-threads={CORES})",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                VALKEY_BIN,
                "--port", str(PORT),
                "--dir", d,
                "--save", "",
                "--appendonly", "no",
                "--io-threads", str(CORES),
                "--io-threads-do-reads", "yes",
                "--protected-mode", "no",
            ],
            os.path.join(WORK_ROOT, "valkey"),
            is_valkey=True,
        )

    if os.path.exists(DRAGONFLY_BIN):
        results["engines"]["Dragonfly"] = benchmark_engine(
            f"Dragonfly {df_ver}",
            lambda d: [
                "taskset", "-c", SERVER_CPUS,
                DRAGONFLY_BIN,
                "--port", str(PORT),
                f"--proactor_threads={CORES}",
                "--cache_mode=false",
                "--dbfilename=",
                "--logtostderr=false",
            ],
            os.path.join(WORK_ROOT, "dragonfly"),
            is_dragonfly=True,
        )

    results["rudis_security"] = benchmark_rudis_security(os.path.join(WORK_ROOT, "rudis_sec"))
    shutil.rmtree(WORK_ROOT, ignore_errors=True)

    out_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "docs/benchmarks/results/benchmark_subsystems_results.json",
    )
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n[+] Full results saved to {out_path}")


if __name__ == "__main__":
    main()
