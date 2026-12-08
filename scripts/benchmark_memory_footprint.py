#!/usr/bin/env python3
"""Static Memory Footprint Benchmark: Rudis vs Valkey vs Redis vs Dragonfly.

Populates identical datasets across engines (fresh server per scenario so
allocator history cannot bleed across workloads) and measures:
  - Linux /proc/<pid>/smaps_rollup PSS (Proportional Set Size)
  - Linux /proc/<pid>/status VmRSS
  - Engine-reported INFO memory (used_memory)
  - Delta PSS per key/element and overhead ratio vs raw payload bytes

Zero external dependencies (uses stdlib pipelined RESP sockets).
"""

import argparse
import datetime
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


SCENARIOS = [
    {
        "name": "strings_1m_64b",
        "label": "1M Strings (9B key + 64B val)",
        "kind": "string",
        "num_keys": 1_000_000,
        "val_size": 64,
        "items_per_key": 1,
    },
    {
        "name": "strings_200k_1kb",
        "label": "200K Strings (9B key + 1KB val)",
        "kind": "string",
        "num_keys": 200_000,
        "val_size": 1024,
        "items_per_key": 1,
    },
    {
        "name": "hashes_100k_10f",
        "label": "100K Hashes x 10 fields (8B f + 32B v)",
        "kind": "hash",
        "num_keys": 100_000,
        "val_size": 32,
        "items_per_key": 10,
    },
    {
        "name": "zsets_50k_20m",
        "label": "50K ZSets x 20 members (16B m + f64)",
        "kind": "zset",
        "num_keys": 50_000,
        "val_size": 16,
        "items_per_key": 20,
    },
    {
        "name": "lists_50k_20i",
        "label": "50K Lists x 20 items (32B item)",
        "kind": "list",
        "num_keys": 50_000,
        "val_size": 32,
        "items_per_key": 20,
    },
]


def resolve_bin(env_var: str, candidates: list[str]) -> str | None:
    if os.environ.get(env_var):
        p = os.environ[env_var]
        if os.path.isfile(p) and os.access(p, os.X_OK):
            return p
        found = shutil.which(p)
        if found:
            return found
    for c in candidates:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
        found = shutil.which(c)
        if found:
            return found
    return None


def get_version(binary: str) -> str:
    try:
        out = subprocess.check_output([binary, "--version"], stderr=subprocess.STDOUT, text=True, timeout=5)
        return out.strip().splitlines()[0]
    except Exception:
        return "unknown"


def read_proc_memory_bytes(pid: int) -> tuple[int, int]:
    """Return (pss_bytes, rss_bytes) from /proc/<pid>/smaps_rollup and status."""
    pss_kb = 0
    rss_kb = 0
    try:
        with open(f"/proc/{pid}/smaps_rollup", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("Pss:"):
                    pss_kb = int(line.split()[1])
                elif line.startswith("Rss:"):
                    rss_kb = int(line.split()[1])
    except OSError:
        try:
            with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        rss_kb = int(line.split()[1])
            pss_kb = rss_kb
        except OSError:
            pass
    return pss_kb * 1024, rss_kb * 1024


def wait_ping(port: int, timeout_s: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1.0) as s:
                s.sendall(b"*1\r\n$4\r\nPING\r\n")
                if b"PONG" in s.recv(64):
                    return True
        except OSError:
            pass
        time.sleep(0.1)
    return False


def resp_cmd(*parts: bytes) -> bytes:
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        out.append(f"${len(p)}\r\n".encode())
        out.append(p)
        out.append(b"\r\n")
    return b"".join(out)


def info_used_memory(port: int) -> int:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=5.0) as s:
            s.sendall(resp_cmd(b"INFO", b"memory"))
            chunks = []
            s.settimeout(0.5)
            while True:
                try:
                    d = s.recv(65536)
                    if not d:
                        break
                    chunks.append(d)
                except socket.timeout:
                    break
            text = b"".join(chunks).decode("utf-8", errors="ignore")
            for line in text.splitlines():
                if line.startswith("used_memory:"):
                    return int(line.split(":", 1)[1].strip())
    except Exception:
        pass
    return 0


def dbsize(port: int) -> int:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=5.0) as s:
            s.sendall(resp_cmd(b"DBSIZE"))
            resp = s.recv(128).decode("utf-8", errors="ignore").strip()
            if resp.startswith(":"):
                return int(resp[1:])
    except Exception:
        pass
    return -1


def drain_replies(sock: socket.socket, count: int) -> None:
    """Read `count` simple/integer RESP replies (+OK / :N) cleanly."""
    buf = bytearray()
    seen = 0
    while seen < count:
        chunk = sock.recv(65536)
        if not chunk:
            raise RuntimeError(f"Connection closed early after {seen}/{count} replies")
        buf.extend(chunk)
        # Count CRLF-terminated lines (all SET/HSET/ZADD/RPUSH return single-line +OK or :int)
        idx = 0
        while True:
            pos = buf.find(b"\r\n", idx)
            if pos == -1:
                del buf[:idx]
                break
            seen += 1
            idx = pos + 2
            if seen >= count:
                del buf[:idx]
                break


def populate_scenario(port: int, sc: dict) -> tuple[int, float]:
    """Populate scenario and return (raw_payload_bytes, elapsed_seconds)."""
    t0 = time.monotonic()
    kind = sc["kind"]
    num_keys = sc["num_keys"]
    val_size = sc["val_size"]
    items = sc["items_per_key"]
    raw_bytes = 0

    with socket.create_connection(("127.0.0.1", port), timeout=30.0) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        batch_cmds: list[bytes] = []
        batch_limit = 512

        if kind == "string":
            val = b"v" * val_size
            for i in range(num_keys):
                key = f"k:{i:07d}".encode()
                raw_bytes += len(key) + len(val)
                batch_cmds.append(resp_cmd(b"SET", key, val))
                if len(batch_cmds) >= batch_limit:
                    sock.sendall(b"".join(batch_cmds))
                    drain_replies(sock, len(batch_cmds))
                    batch_cmds.clear()

        elif kind == "hash":
            val = b"h" * val_size
            fields = [f"field:{f:02d}".encode() for f in range(items)]
            for i in range(num_keys):
                key = f"h:{i:07d}".encode()
                parts = [b"HSET", key]
                raw_bytes += len(key)
                for fld in fields:
                    parts.append(fld)
                    parts.append(val)
                    raw_bytes += len(fld) + len(val)
                batch_cmds.append(resp_cmd(*parts))
                if len(batch_cmds) >= batch_limit:
                    sock.sendall(b"".join(batch_cmds))
                    drain_replies(sock, len(batch_cmds))
                    batch_cmds.clear()

        elif kind == "zset":
            members = [f"member_{m:09d}".encode()[:val_size] for m in range(items)]
            scores = [f"{m * 1.5:.1f}".encode() for m in range(items)]
            for i in range(num_keys):
                key = f"z:{i:07d}".encode()
                parts = [b"ZADD", key]
                raw_bytes += len(key)
                for sc_b, mem in zip(scores, members):
                    parts.append(sc_b)
                    parts.append(mem)
                    raw_bytes += len(mem) + 8  # member + 8B f64 score
                batch_cmds.append(resp_cmd(*parts))
                if len(batch_cmds) >= batch_limit:
                    sock.sendall(b"".join(batch_cmds))
                    drain_replies(sock, len(batch_cmds))
                    batch_cmds.clear()

        elif kind == "list":
            item_val = b"l" * val_size
            for i in range(num_keys):
                key = f"l:{i:07d}".encode()
                parts = [b"RPUSH", key] + [item_val] * items
                raw_bytes += len(key) + items * len(item_val)
                batch_cmds.append(resp_cmd(*parts))
                if len(batch_cmds) >= batch_limit:
                    sock.sendall(b"".join(batch_cmds))
                    drain_replies(sock, len(batch_cmds))
                    batch_cmds.clear()

        if batch_cmds:
            sock.sendall(b"".join(batch_cmds))
            drain_replies(sock, len(batch_cmds))
            batch_cmds.clear()

    return raw_bytes, time.monotonic() - t0


def start_engine(engine: str, binary: str, port: int, threads: int, cpus: str | None, tmpdir: str) -> subprocess.Popen:
    if engine == "rudis":
        cmd = [binary, "--port", str(port), "--threads", str(threads), "--aof", "false", "--protected-mode", "no", "--no-pin"]
    elif engine in ("valkey", "redis"):
        cmd = [binary, "--port", str(port), "--io-threads", str(threads), "--save", "", "--appendonly", "no", "--protected-mode", "no", "--dir", tmpdir]
    elif engine == "dragonfly":
        cmd = [binary, f"--port={port}", f"--proactor_threads={threads}", "--dbfilename=", "--bind=127.0.0.1", f"--dir={tmpdir}"]
    else:
        raise ValueError(engine)
    if cpus and shutil.which("taskset"):
        cmd = ["taskset", "-c", cpus] + cmd
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=tmpdir)


def stop_engine(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def main() -> int:
    parser = argparse.ArgumentParser(description="Static memory footprint comparison")
    parser.add_argument("--engines", default="rudis,valkey,redis,dragonfly")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--port", type=int, default=6393)
    parser.add_argument("--server-cpus", default="8-15")
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "docs/benchmarks/results/memory_footprint_results.json"),
    )
    args = parser.parse_args()

    bin_map = {
        "rudis": resolve_bin("RUDIS_BIN", [str(REPO_ROOT / "target/release/rudis"), "rudis"]),
        "valkey": resolve_bin("VALKEY_BIN", ["valkey-server"]),
        "redis": resolve_bin("REDIS_BIN", ["redis-server"]),
        "dragonfly": resolve_bin("DRAGONFLY_BIN", ["dragonfly"]),
    }

    requested = [e.strip().lower() for e in args.engines.split(",") if e.strip()]
    results = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "host": {
            "os": platform.platform(),
            "threads": args.threads,
            "server_cpus": args.server_cpus,
        },
        "scenarios": SCENARIOS,
        "engines": {},
    }

    for eng in requested:
        binary = bin_map.get(eng)
        if not binary:
            print(f"[skip] {eng}: binary not found")
            continue
        ver = get_version(binary)
        print(f"\n=== Memory Footprint: {eng} ({ver}) ===")
        eng_scenarios = {}

        for sc in SCENARIOS:
            with tempfile.TemporaryDirectory(prefix=f"rudis-mem-{eng}-") as tmpdir:
                proc = start_engine(eng, binary, args.port, args.threads, args.server_cpus, tmpdir)
                try:
                    if not wait_ping(args.port):
                        print(f"  [!] {eng} failed to start for {sc['name']}")
                        continue
                    time.sleep(0.5)
                    base_pss, base_rss = read_proc_memory_bytes(proc.pid)

                    raw_bytes, elapsed_s = populate_scenario(args.port, sc)
                    time.sleep(0.5)
                    post_pss, post_rss = read_proc_memory_bytes(proc.pid)
                    used_mem = info_used_memory(args.port)
                    actual_keys = dbsize(args.port)

                    delta_pss = max(0, post_pss - base_pss)
                    delta_rss = max(0, post_rss - base_rss)
                    bytes_per_key = delta_pss / sc["num_keys"]
                    total_items = sc["num_keys"] * sc["items_per_key"]
                    bytes_per_item = delta_pss / total_items
                    overhead_ratio = delta_pss / raw_bytes if raw_bytes > 0 else 0.0

                    eng_scenarios[sc["name"]] = {
                        "raw_payload_mb": round(raw_bytes / (1024 * 1024), 2),
                        "base_pss_mb": round(base_pss / (1024 * 1024), 2),
                        "post_pss_mb": round(post_pss / (1024 * 1024), 2),
                        "delta_pss_mb": round(delta_pss / (1024 * 1024), 2),
                        "delta_rss_mb": round(delta_rss / (1024 * 1024), 2),
                        "info_used_memory_mb": round(used_mem / (1024 * 1024), 2),
                        "bytes_per_key": round(bytes_per_key, 1),
                        "bytes_per_item": round(bytes_per_item, 1),
                        "overhead_ratio": round(overhead_ratio, 2),
                        "dbsize": actual_keys,
                        "load_seconds": round(elapsed_s, 2),
                    }
                    print(
                        f"  [{sc['name']}] raw={raw_bytes/1048576:.1f} MB | "
                        f"delta_PSS={delta_pss/1048576:.1f} MB ({overhead_ratio:.2f}x) | "
                        f"B/key={bytes_per_key:.1f} | INFO={used_mem/1048576:.1f} MB | "
                        f"keys={actual_keys:,} ({elapsed_s:.1f}s)"
                    )
                finally:
                    stop_engine(proc)

        results["engines"][eng] = {
            "version": ver,
            "scenarios": eng_scenarios,
        }

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"\nSaved raw results to {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
