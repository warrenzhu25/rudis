#!/usr/bin/env python3
"""
Pub/Sub & Sharded Pub/Sub Benchmark Suite: Rudis vs. Valkey vs. Dragonfly.

Benchmarks 5 realistic Pub/Sub workloads on 8 physical cores (server [8-15], client [0-7]):
  1. PUBLISH (No Subscribers, 1,000 channels, 64B, P16) — presence-table / fast-path dispatch
  2. PUBLISH 1->100 Fan-Out (1 hot channel, 100 subscribers, 64B, P8) — parallel socket fan-out
  3. PUBLISH N->N Multi-Channel (64 channels, 64 subscribers, 64B, P16) — multi-shard scaling
  4. SPUBLISH N->N Sharded Pub/Sub (64 channels, 64 subscribers, 64B, P16) — Redis 7 sharded pubsub
  5. End-to-End Pub->Sub Delivery Latency (1->100 fan-out, p50/p99/p99.9 in microseconds)

Results are written to docs/benchmarks/results/benchmark_pubsub_results.json.
"""

import json
import multiprocessing as mp
import os
import re
import selectors
import shutil
import socket
import subprocess
import sys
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
PORT = int(os.environ.get("PORT", "6398"))
TEST_TIME = int(os.environ.get("TEST_TIME", "8"))
DATA_SIZE = int(os.environ.get("DATA_SIZE", "64"))
WORK_ROOT = f"/var/tmp/rudis_pubsub_bench_{os.getpid()}"


def _bin_version(binary, pattern):
    try:
        out = subprocess.check_output(
            [binary, "--version"], stderr=subprocess.STDOUT, text=True, timeout=5
        )
        m = re.search(pattern, out)
        return m.group(1) if m else out.strip().splitlines()[0]
    except Exception:
        return "unknown"


def _resp_encode(*args):
    buf = f"*{len(args)}\r\n".encode()
    for a in args:
        b = a.encode() if isinstance(a, str) else a
        buf += f"${len(b)}\r\n".encode() + b + b"\r\n"
    return buf


def resp_cmd(port, *args, timeout=3.0):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.settimeout(timeout)
    s.sendall(_resp_encode(*args))
    data = s.recv(4096)
    s.close()
    return data.decode("utf-8", errors="replace")


def wait_ready(port, timeout=15.0):
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        try:
            if "+PONG" in resp_cmd(port, "PING", timeout=0.5):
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


def _parse_cpu_list(spec):
    cpus = []
    for part in spec.split(","):
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.extend(range(int(lo), int(hi) + 1))
        else:
            cpus.append(int(part))
    return cpus


def _subscriber_worker(port, channels_per_conn, sub_cmd, ready_ev, stop_ev, count_val, cpu_list):
    """
    High-speed epoll subscriber drainer process.
    `channels_per_conn`: list of channel names, one TCP connection per entry.
    Counts delivered RESP messages via C-speed bytes.count() on 64KB chunks.
    """
    try:
        os.sched_setaffinity(0, set(cpu_list))
    except Exception:
        pass

    sel = selectors.DefaultSelector()
    socks = []
    # Marker for delivered messages: "$7\r\nmessage\r\n" or "$8\r\nsmessage\r\n"
    marker = b"$8\r\nsmessage\r\n" if sub_cmd == "SSUBSCRIBE" else b"$7\r\nmessage\r\n"
    tail_len = len(marker) - 1
    tails = {}

    for ch in channels_per_conn:
        s = socket.create_connection(("127.0.0.1", port), timeout=5.0)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
        s.sendall(_resp_encode(sub_cmd, ch))
        # Read subscribe confirmation synchronously before switching to non-blocking
        s.settimeout(3.0)
        ack = s.recv(4096)
        if b"-ERR" in ack or b"-UNKNOWN" in ack:
            s.close()
            for old in socks:
                old.close()
            count_val.value = -1
            ready_ev.set()
            return
        s.setblocking(False)
        sel.register(s, selectors.EVENT_READ)
        socks.append(s)
        tails[s.fileno()] = b""

    ready_ev.set()
    local_count = 0

    while not stop_ev.is_set():
        events = sel.select(timeout=0.05)
        for key, _ in events:
            sock = key.fileobj
            fd = sock.fileno()
            while True:
                try:
                    chunk = sock.recv(65536)
                except BlockingIOError:
                    break
                except OSError:
                    break
                if not chunk:
                    break
                buf = tails[fd] + chunk
                local_count += buf.count(marker)
                tails[fd] = buf[-tail_len:] if len(buf) >= tail_len else buf

    # Brief final drain (100ms) for in-flight messages
    drain_end = time.perf_counter() + 0.1
    while time.perf_counter() < drain_end:
        events = sel.select(timeout=0.02)
        if not events:
            break
        for key, _ in events:
            sock = key.fileobj
            fd = sock.fileno()
            try:
                chunk = sock.recv(65536)
                if chunk:
                    buf = tails[fd] + chunk
                    local_count += buf.count(marker)
                    tails[fd] = buf[-tail_len:] if len(buf) >= tail_len else buf
            except Exception:
                pass

    for s in socks:
        try:
            sel.unregister(s)
            s.close()
        except Exception:
            pass
    sel.close()
    count_val.value = local_count


class SubscriberPool:
    """Manages N subscriber connections across W worker processes."""

    def __init__(self, port, channels_list, sub_cmd="SUBSCRIBE", workers=8):
        self.port = port
        self.sub_cmd = sub_cmd
        self.workers = min(workers, max(1, len(channels_list)))
        self.stop_ev = mp.Event()
        self.procs = []
        self.counts = []
        self.supported = True

        cpus = _parse_cpu_list(CLIENT_CPUS)
        buckets = [[] for _ in range(self.workers)]
        for i, ch in enumerate(channels_list):
            buckets[i % self.workers].append(ch)

        ready_evs = []
        for i in range(self.workers):
            ev = mp.Event()
            cnt = mp.Value("q", 0)
            p = mp.Process(
                target=_subscriber_worker,
                args=(port, buckets[i], sub_cmd, ev, self.stop_ev, cnt, cpus),
                daemon=True,
            )
            p.start()
            self.procs.append(p)
            self.counts.append(cnt)
            ready_evs.append(ev)

        for ev in ready_evs:
            ev.wait(timeout=15.0)
        if any(c.value < 0 for c in self.counts):
            self.supported = False

    def stop_and_count(self):
        self.stop_ev.set()
        for p in self.procs:
            p.join(timeout=5.0)
            if p.is_alive():
                p.terminate()
        if not self.supported:
            return -1
        return sum(c.value for c in self.counts)


def run_memtier_publish(
    port,
    command_str,
    threads,
    conns,
    pipeline,
    key_min,
    key_max,
    key_prefix="ch:",
    test_time=TEST_TIME,
):
    json_path = os.path.join(WORK_ROOT, f"memtier_ps_{int(time.time()*1000)}.json")
    cmd = [
        "taskset", "-c", CLIENT_CPUS,
        MEMTIER_BIN,
        "-s", "127.0.0.1",
        "-p", str(port),
        "-t", str(threads),
        "-c", str(conns),
        "--test-time", str(test_time),
        "--pipeline", str(pipeline),
        "-d", str(DATA_SIZE),
        "--key-prefix", key_prefix,
        "--key-minimum", str(key_min),
        "--key-maximum", str(key_max),
        "--command", command_str,
        "--command-key-pattern", "R",
        "--hide-histogram",
        "--json-out-file", json_path,
    ]
    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    with open(json_path) as f:
        data = json.load(f)
    os.remove(json_path)

    totals = data["ALL STATS"]["Totals"]
    pcts = totals.get("Percentile Latencies", {})
    avg_lat = float(totals["Average Latency"])
    return {
        "pub_ops_sec": round(float(totals["Ops/sec"]), 1),
        "avg_lat_ms": round(avg_lat, 3),
        "p50_ms": round(float(pcts.get("p50.00", pcts.get("50.000", avg_lat))), 3),
        "p99_ms": round(float(pcts.get("p99.00", pcts.get("99.000", avg_lat))), 3),
        "p99_9_ms": round(float(pcts.get("p99.90", pcts.get("99.900", avg_lat))), 3),
    }


def measure_e2e_delivery_latency(port, num_bg_subs=100, num_probes=1000):
    """
    Measures real end-to-end publisher->subscriber delivery latency (in microseconds)
    while `num_bg_subs` subscribers are attached to the same channel.
    """
    channel = "lat:probe"
    bg_pool = SubscriberPool(port, [channel] * (num_bg_subs - 1), "SUBSCRIBE", workers=4)
    try:
        sub = socket.create_connection(("127.0.0.1", port), timeout=5.0)
        sub.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sub.settimeout(5.0)
        sub.sendall(_resp_encode("SUBSCRIBE", channel))
        _ = sub.recv(4096)

        pub = socket.create_connection(("127.0.0.1", port), timeout=5.0)
        pub.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        pub.settimeout(5.0)

        payload_prefix = b"P" * 48
        # Warmup 50 messages
        for i in range(50):
            tag = f"{i:08d}".encode()
            pub.sendall(_resp_encode("PUBLISH", channel, payload_prefix + tag))
            _ = pub.recv(64)
            buf = b""
            while tag not in buf:
                buf += sub.recv(4096)

        lat_us = []
        for i in range(num_probes):
            tag = f"{i:08d}".encode()
            msg = payload_prefix + tag
            pkt = _resp_encode("PUBLISH", channel, msg)
            t0 = time.perf_counter_ns()
            pub.sendall(pkt)
            buf = b""
            while tag not in buf:
                buf += sub.recv(4096)
            t1 = time.perf_counter_ns()
            _ = pub.recv(64)
            lat_us.append((t1 - t0) / 1000.0)

        pub.close()
        sub.close()
    finally:
        bg_pool.stop_and_count()

    lat_us.sort()
    n = len(lat_us)
    return {
        "samples": n,
        "p50_us": round(lat_us[int(n * 0.50)], 1),
        "p99_us": round(lat_us[int(n * 0.99)], 1),
        "p99_9_us": round(lat_us[min(n - 1, int(n * 0.999))], 1),
    }


def benchmark_engine(name, launch_cmd_fn, work_dir):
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

        # 1. PUBLISH no subscribers (1,000 channels, P16)
        r1 = run_memtier_publish(
            PORT, "PUBLISH __key__ __data__", threads=8, conns=4, pipeline=16, key_min=1, key_max=1000
        )
        out["publish_no_sub"] = r1
        print(
            f"    [1] PUBLISH (no sub, P16):   {r1['pub_ops_sec']:>11,.0f} pub/s | "
            f"p50 {r1['p50_ms']:.2f}ms | p99 {r1['p99_ms']:.2f}ms"
        )

        # 2. PUBLISH 1->100 fan-out (1 hot channel, 100 subscribers, P8)
        pool = SubscriberPool(PORT, ["hot:1"] * 100, "SUBSCRIBE", workers=8)
        t0 = time.perf_counter()
        r2 = run_memtier_publish(
            PORT,
            "PUBLISH hot:1 __data__",
            threads=4,
            conns=2,
            pipeline=8,
            key_min=1,
            key_max=1,
            key_prefix="hot:",
        )
        elapsed = time.perf_counter() - t0
        delivered = pool.stop_and_count()
        r2["delivered_msgs"] = delivered
        r2["delivered_msg_sec"] = round(delivered / elapsed, 1) if elapsed > 0 else 0.0
        out["publish_fanout_100"] = r2
        print(
            f"    [2] PUBLISH 1->100 (P8):     {r2['pub_ops_sec']:>11,.0f} pub/s | "
            f"{r2['delivered_msg_sec']:>12,.0f} deliv/s | p99 {r2['p99_ms']:.2f}ms"
        )

        # 3. PUBLISH N->N (64 channels, 64 subscribers, P16)
        ch64 = [f"ch:{i}" for i in range(1, 65)]
        pool = SubscriberPool(PORT, ch64, "SUBSCRIBE", workers=8)
        t0 = time.perf_counter()
        r3 = run_memtier_publish(
            PORT,
            "PUBLISH __key__ __data__",
            threads=8,
            conns=4,
            pipeline=16,
            key_min=1,
            key_max=64,
            key_prefix="ch:",
        )
        elapsed = time.perf_counter() - t0
        delivered = pool.stop_and_count()
        r3["delivered_msgs"] = delivered
        r3["delivered_msg_sec"] = round(delivered / elapsed, 1) if elapsed > 0 else 0.0
        out["publish_64ch_64sub"] = r3
        print(
            f"    [3] PUBLISH 64ch/64sub (P16):{r3['pub_ops_sec']:>11,.0f} pub/s | "
            f"{r3['delivered_msg_sec']:>12,.0f} deliv/s | p99 {r3['p99_ms']:.2f}ms"
        )

        # 4. SPUBLISH N->N Sharded Pub/Sub (64 channels, 64 subscribers, P16)
        pool = SubscriberPool(PORT, ch64, "SSUBSCRIBE", workers=8)
        if pool.supported:
            t0 = time.perf_counter()
            r4 = run_memtier_publish(
                PORT,
                "SPUBLISH __key__ __data__",
                threads=8,
                conns=4,
                pipeline=16,
                key_min=1,
                key_max=64,
                key_prefix="ch:",
            )
            elapsed = time.perf_counter() - t0
            delivered = pool.stop_and_count()
            r4["delivered_msgs"] = delivered
            r4["delivered_msg_sec"] = round(delivered / elapsed, 1) if elapsed > 0 else 0.0
            out["spublish_64ch_64sub"] = r4
            print(
                f"    [4] SPUBLISH 64ch/64sub(P16):{r4['pub_ops_sec']:>11,.0f} pub/s | "
                f"{r4['delivered_msg_sec']:>12,.0f} deliv/s | p99 {r4['p99_ms']:.2f}ms"
            )
        else:
            pool.stop_and_count()
            out["spublish_64ch_64sub"] = {"unsupported": True}
            print("    [4] SPUBLISH 64ch/64sub(P16): UNSUPPORTED")

        # 5. End-to-End delivery latency (1->100 fan-out, 1,000 probes)
        r5 = measure_e2e_delivery_latency(PORT, num_bg_subs=100, num_probes=1000)
        out["e2e_latency_100sub"] = r5
        print(
            f"    [5] E2E Lat (1->100 sub):    p50 {r5['p50_us']:.1f} us | "
            f"p99 {r5['p99_us']:.1f} us | p99.9 {r5['p99_9_us']:.1f} us"
        )
    finally:
        stop_server(proc)
        shutil.rmtree(work_dir, ignore_errors=True)

    return out


def main():
    os.makedirs(WORK_ROOT, exist_ok=True)
    rudis_ver = _bin_version(RUDIS_BIN, r"(rudis [^\n]+)")
    df_ver = _bin_version(DRAGONFLY_BIN, r"dragonfly (?:\x1b\[[\d;]*m)?(v[\w.-]+)")
    vk_ver = _bin_version(VALKEY_BIN, r"v=([\d.]+)")

    print("=" * 96)
    print("  PUB/SUB & SHARDED PUB/SUB BENCHMARK: RUDIS vs. VALKEY vs. DRAGONFLY")
    print(f"  Cores: {CORES} (server [{SERVER_CPUS}], client [{CLIENT_CPUS}]) | Payload: {DATA_SIZE}B | Time: {TEST_TIME}s")
    print(f"  Versions: {rudis_ver} | Valkey {vk_ver} | Dragonfly {df_ver}")
    print("=" * 96)

    results = {
        "meta": {
            "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "cores": CORES,
            "server_cpus": SERVER_CPUS,
            "client_cpus": CLIENT_CPUS,
            "data_size_bytes": DATA_SIZE,
            "test_time_secs": TEST_TIME,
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
        ],
        os.path.join(WORK_ROOT, "rudis"),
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
                "--client-output-buffer-limit", "pubsub 0 0 0",
            ],
            os.path.join(WORK_ROOT, "valkey"),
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
        )

    shutil.rmtree(WORK_ROOT, ignore_errors=True)

    print("\n" + "=" * 108)
    print("                                PUB/SUB BENCHMARK SUMMARY (8 PHYSICAL CORES, 64B)")
    print("=" * 108)
    print(
        f"{'Engine':<12} | {'No-Sub PUB/s':>13} | {'1->100 PUB/s':>13} | {'1->100 Deliv/s':>15} | "
        f"{'64ch PUB/s':>12} | {'64ch SPUB/s':>12} | {'E2E p50/p99':>14}"
    )
    print("-" * 108)
    for eng, r in results["engines"].items():
        ns = r["publish_no_sub"]["pub_ops_sec"]
        f_pub = r["publish_fanout_100"]["pub_ops_sec"]
        f_del = r["publish_fanout_100"]["delivered_msg_sec"]
        m_pub = r["publish_64ch_64sub"]["pub_ops_sec"]
        sp = r["spublish_64ch_64sub"]
        sp_str = "N/A" if sp.get("unsupported") else f"{sp['pub_ops_sec']:,.0f}"
        lat = r["e2e_latency_100sub"]
        print(
            f"{eng:<12} | {ns:>13,.0f} | {f_pub:>13,.0f} | {f_del:>15,.0f} | "
            f"{m_pub:>12,.0f} | {sp_str:>12} | {lat['p50_us']:>5.0f}/{lat['p99_us']:<5.0f}us"
        )
    print("=" * 108)

    out_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        "..",
        "docs/benchmarks/results/benchmark_pubsub_results.json",
    )
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n[+] Full results saved to {out_path}")


if __name__ == "__main__":
    main()
