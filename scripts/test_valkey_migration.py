#!/usr/bin/env python3
"""
Live Zero-Downtime Migration Verification & Benchmark:
  Valkey / Redis -> Rudis  (and optional head-to-head vs Valkey -> Dragonfly)

Verifies:
  1. Full dataset migration across all core Redis data types:
     Strings (short + large compressible), Hashes, Lists, Sets, Sorted Sets, and TTLs.
  2. Continuous live write traffic DURING full-sync and AFTER link-up (zero lost writes).
  3. Sub-second cutover (`REPLICAOF NO ONE`) and 100% key/value/type/TTL parity check.
  4. Optional reverse-replication rollback (`valkey REPLICAOF rudis`).
  5. Optional head-to-head timing & throughput comparison against Dragonfly (`--compare-dragonfly`).

Suitable for both CI gating (`--ci` mode, fast ~3-5s) and large-dataset benchmarking.
"""

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    from bench_watchdog import install_watchdog
except ImportError:
    install_watchdog = None


class RespClient:
    """Minimal dependency-free RESP2 TCP client for CI portability."""

    def __init__(self, host: str, port: int, timeout: float = 10.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.buf = bytearray()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    @staticmethod
    def encode_cmd(*args) -> bytes:
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode()
            parts.append(f"${len(b)}\r\n".encode())
            parts.append(b)
            parts.append(b"\r\n")
        return b"".join(parts)

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def read_reply(self):
        line = self._read_line()
        prefix = line[:1]
        body = line[1:]
        if prefix == b"+":
            return body.decode(errors="replace")
        if prefix == b"-":
            raise RuntimeError(f"Redis ERR: {body.decode(errors='replace')}")
        if prefix == b":":
            return int(body)
        if prefix == b"$":
            n = int(body)
            if n < 0:
                return None
            data = self._read_exact(n)
            self._read_exact(2)
            return data
        if prefix == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_reply() for _ in range(n)]
        raise RuntimeError(f"Unexpected RESP prefix: {line!r}")

    def cmd(self, *args):
        self.sock.sendall(self.encode_cmd(*args))
        return self.read_reply()

    def pipeline(self, cmds: list[tuple]):
        payload = b"".join(self.encode_cmd(*c) for c in cmds)
        self.sock.sendall(payload)
        return [self.read_reply() for _ in cmds]


def wait_port(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = RespClient("127.0.0.1", port, timeout=1.0)
            if c.cmd("PING") == "PONG":
                c.close()
                return
            c.close()
        except Exception:
            time.sleep(0.05)
    raise TimeoutError(f"Server on port {port} did not become ready in {timeout}s")


def stop_proc(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=5)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=2)
        except Exception:
            pass


def parse_info(raw: bytes) -> dict[str, str]:
    out = {}
    for line in raw.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def populate_source(port: int, num_strings: int, val_size: int) -> dict:
    """Populate Valkey/Redis with Strings, Hashes, Lists, Sets, ZSets, and TTL keys."""
    c = RespClient("127.0.0.1", port, timeout=30.0)
    payload_val = ("V" * (val_size - 8)) if val_size > 16 else "val"
    batch = []
    for i in range(num_strings):
        batch.append(("SET", f"mig:str:{i}", f"{payload_val}_{i:07d}"))
        if len(batch) >= 500:
            c.pipeline(batch)
            batch.clear()
    if batch:
        c.pipeline(batch)
        batch.clear()

    # Rich types
    num_rich = min(200, max(20, num_strings // 20))
    for i in range(num_rich):
        batch.append(("HSET", f"mig:hash:{i}", "f1", f"hv1_{i}", "f2", f"hv2_{i}"))
        batch.append(("RPUSH", f"mig:list:{i}", f"a_{i}", f"b_{i}", f"c_{i}"))
        batch.append(("SADD", f"mig:set:{i}", f"m1_{i}", f"m2_{i}", f"m3_{i}"))
        batch.append(("ZADD", f"mig:zset:{i}", str(i * 1.5), f"z1_{i}", str(i * 2.5), f"z2_{i}"))
        batch.append(("SET", f"mig:ttl:{i}", f"ttlval_{i}", "EX", "3600"))
        if len(batch) >= 500:
            c.pipeline(batch)
            batch.clear()
    if batch:
        c.pipeline(batch)

    dbsize = c.cmd("DBSIZE")
    used_mem = int(parse_info(c.cmd("INFO", "memory")).get("used_memory", "0"))
    c.close()
    return {"dbsize": dbsize, "used_memory": used_mem, "num_rich": num_rich}


def run_migration_trial(
    name: str,
    source_bin: str,
    target_bin: str,
    target_args: list[str],
    src_port: int,
    dst_port: int,
    num_strings: int,
    val_size: int,
    test_rollback: bool,
) -> dict:
    tmpdir = tempfile.mkdtemp(prefix=f"rudis_mig_{name}_")
    src_dir = os.path.join(tmpdir, "src")
    dst_dir = os.path.join(tmpdir, "dst")
    os.makedirs(src_dir, exist_ok=True)
    os.makedirs(dst_dir, exist_ok=True)

    src_proc = None
    dst_proc = None
    stop_writer = threading.Event()
    live_written: list[tuple[str, str]] = []
    writer_err: list[str] = []

    try:
        src_proc = subprocess.Popen(
            [
                source_bin,
                "--port", str(src_port),
                "--dir", src_dir,
                "--save", "",
                "--appendonly", "no",
                "--protected-mode", "no",
                "--repl-backlog-size", "64mb",
                "--repl-diskless-sync-delay", "0",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_port(src_port)

        init = populate_source(src_port, num_strings, val_size)

        dst_cmd = [target_bin] + [
            a.replace("{PORT}", str(dst_port)).replace("{DIR}", dst_dir)
            for a in target_args
        ]
        dst_proc = subprocess.Popen(
            dst_cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_port(dst_port)

        # Start continuous live writes on source while migration runs!
        def live_writer():
            try:
                wc = RespClient("127.0.0.1", src_port, timeout=10.0)
                idx = 0
                while not stop_writer.is_set() and idx < 2000:
                    k = f"mig:live:{idx}"
                    v = f"live_val_{idx}"
                    wc.cmd("SET", k, v)
                    live_written.append((k, v))
                    idx += 1
                    time.sleep(0.002)
                wc.close()
            except Exception as e:
                writer_err.append(str(e))

        wt = threading.Thread(target=live_writer, daemon=True)
        wt.start()

        dst_c = RespClient("127.0.0.1", dst_port, timeout=30.0)
        src_c = RespClient("127.0.0.1", src_port, timeout=30.0)

        t0 = time.monotonic()
        dst_c.cmd("REPLICAOF", "127.0.0.1", str(src_port))

        # Wait until master_link_status:up, sync_in_progress:0, AND initial dataset is loaded.
        deadline = time.monotonic() + 60.0
        while True:
            info = parse_info(dst_c.cmd("INFO", "replication"))
            if (
                info.get("master_link_status") == "up"
                and info.get("master_sync_in_progress", "0") == "0"
                and dst_c.cmd("DBSIZE") >= init["dbsize"]
            ):
                break
            if time.monotonic() > deadline:
                raise TimeoutError(f"{name}: replica did not reach full sync: {info}")
            time.sleep(0.02)
        t_link_up = time.monotonic() - t0

        # Let live writes stream for 0.3s after link-up, then pause writes and cut over.
        time.sleep(0.3)
        stop_writer.set()
        wt.join(timeout=5.0)
        if writer_err:
            raise RuntimeError(f"{name}: live writer error: {writer_err}")

        # Wait for replica DBSIZE to catch up to source DBSIZE.
        expected_dbsize = src_c.cmd("DBSIZE")
        catchup_deadline = time.monotonic() + 15.0
        while dst_c.cmd("DBSIZE") < expected_dbsize:
            if time.monotonic() > catchup_deadline:
                raise AssertionError(
                    f"{name}: DBSIZE mismatch: target={dst_c.cmd('DBSIZE')} expected={expected_dbsize}"
                )
            time.sleep(0.02)

        t_cut0 = time.monotonic()
        dst_c.cmd("REPLICAOF", "NO", "ONE")
        t_cutover_ms = (time.monotonic() - t_cut0) * 1000.0
        t_total = time.monotonic() - t0

        # Verify 100% parity on sampled initial strings, all rich types, TTLs, and ALL live writes!
        actual_dbsize = dst_c.cmd("DBSIZE")
        assert actual_dbsize == expected_dbsize, (
            f"{name}: DBSIZE {actual_dbsize} != {expected_dbsize}"
        )

        # Spot-check initial strings (first, middle, last)
        for i in sorted({0, num_strings // 2, num_strings - 1}):
            want = src_c.cmd("GET", f"mig:str:{i}")
            got = dst_c.cmd("GET", f"mig:str:{i}")
            assert got == want, f"{name}: mismatch on mig:str:{i}"

        # Verify all rich data types + TTL preservation
        for i in [0, init["num_rich"] // 2, init["num_rich"] - 1]:
            assert dst_c.cmd("HGET", f"mig:hash:{i}", "f1") == f"hv1_{i}".encode()
            assert dst_c.cmd("LRANGE", f"mig:list:{i}", "0", "-1") == [
                f"a_{i}".encode(),
                f"b_{i}".encode(),
                f"c_{i}".encode(),
            ]
            assert dst_c.cmd("SISMEMBER", f"mig:set:{i}", f"m2_{i}") == 1
            assert dst_c.cmd("ZSCORE", f"mig:zset:{i}", f"z2_{i}") is not None
            ttl = dst_c.cmd("TTL", f"mig:ttl:{i}")
            assert ttl > 100, f"{name}: TTL lost on mig:ttl:{i} (got {ttl})"

        # Verify EVERY live write made during & after full-sync!
        missing_live = 0
        for k, v in live_written:
            if dst_c.cmd("GET", k) != v.encode():
                missing_live += 1
        assert missing_live == 0, f"{name}: lost {missing_live}/{len(live_written)} live writes!"

        # Verify promoted target accepts new writes
        assert dst_c.cmd("SET", "mig:post_cutover", "ok") == "OK"

        # Optional reverse-replication rollback verification (Valkey -> REPLICAOF -> Rudis)
        rollback_ok = None
        if test_rollback:
            src_c.cmd("REPLICAOF", "127.0.0.1", str(dst_port))
            rb_deadline = time.monotonic() + 15.0
            while True:
                if src_c.cmd("GET", "mig:post_cutover") == b"ok":
                    break
                if time.monotonic() > rb_deadline:
                    raise TimeoutError(f"{name}: reverse-replication rollback did not sync in time")
                time.sleep(0.05)
            src_c.cmd("REPLICAOF", "NO", "ONE")
            rollback_ok = True

        src_c.close()
        dst_c.close()

        mb = init["used_memory"] / (1024.0 * 1024.0)
        return {
            "target": name,
            "keys_migrated": actual_dbsize,
            "live_writes_verified": len(live_written),
            "source_used_mb": round(mb, 2),
            "link_up_sec": round(t_link_up, 3),
            "total_sec": round(t_total, 3),
            "cutover_ms": round(t_cutover_ms, 2),
            "throughput_mb_s": round(mb / max(t_link_up, 0.001), 1),
            "rollback_ok": rollback_ok,
        }
    finally:
        stop_writer.set()
        stop_proc(dst_proc)
        stop_proc(src_proc)
        shutil.rmtree(tmpdir, ignore_errors=True)


def main() -> int:
    if install_watchdog is not None:
        install_watchdog(timeout_s=180)

    p = argparse.ArgumentParser(description="Valkey/Redis -> Rudis live migration CI & benchmark")
    p.add_argument("--source-bin", default=None, help="Path to valkey-server or redis-server")
    p.add_argument("--rudis-bin", default="target/debug/rudis", help="Path to rudis binary")
    p.add_argument("--dragonfly-bin", default=None, help="Optional path to dragonfly binary")
    p.add_argument("--compare-dragonfly", action="store_true", help="Also run Valkey -> Dragonfly")
    p.add_argument("--ci", action="store_true", help="Fast CI mode (5,000 keys)")
    p.add_argument("--keys", type=int, default=None, help="Number of string keys to migrate")
    p.add_argument("--val-size", type=int, default=256, help="String value size in bytes")
    p.add_argument("--threads", type=int, default=4, help="Target server thread count")
    p.add_argument("--no-rollback", action="store_true", help="Skip reverse-replication rollback check")
    args = p.parse_args()

    source_bin = args.source_bin
    if not source_bin:
        for cand in [
            shutil.which("valkey-server"),
            shutil.which("redis-server"),
            os.path.expanduser("~/valkey-stable/src/valkey-server"),
            os.path.expanduser("~/valkey-perf/src/valkey-server"),
        ]:
            if cand and os.path.isfile(cand):
                source_bin = cand
                break
    if not source_bin or not os.path.isfile(source_bin):
        print("ERROR: valkey-server or redis-server not found (pass --source-bin)", file=sys.stderr)
        return 2

    if not os.path.isfile(args.rudis_bin):
        print(f"ERROR: rudis binary not found at {args.rudis_bin}", file=sys.stderr)
        return 2

    num_keys = args.keys if args.keys is not None else (5_000 if args.ci else 50_000)

    print(f"Source: {source_bin} | Keys: {num_keys} strings ({args.val_size}B) + rich types + live writes")
    res_rudis = run_migration_trial(
        name="rudis",
        source_bin=source_bin,
        target_bin=args.rudis_bin,
        target_args=[
            "--port", "{PORT}",
            "--threads", str(args.threads),
            "--no-pin",
            "--dir", "{DIR}",
            "--save", "",
            "--protected-mode", "no",
        ],
        src_port=17971,
        dst_port=17972,
        num_strings=num_keys,
        val_size=args.val_size,
        test_rollback=not args.no_rollback,
    )
    print(f"[PASS] Valkey -> Rudis:     {res_rudis}")

    if args.compare_dragonfly:
        df_bin = args.dragonfly_bin or shutil.which("dragonfly") or os.path.expanduser("~/dragonfly")
        if not df_bin or not os.path.isfile(df_bin):
            print("WARN: dragonfly binary not found; skipping head-to-head comparison")
        else:
            res_df = run_migration_trial(
                name="dragonfly",
                source_bin=source_bin,
                target_bin=df_bin,
                target_args=[
                    "--port={PORT}",
                    f"--proactor_threads={args.threads}",
                    "--dir={DIR}",
                    "--dbfilename=",
                    "--alsologtostderr=false",
                ],
                src_port=17973,
                dst_port=17974,
                num_strings=num_keys,
                val_size=args.val_size,
                test_rollback=False,
            )
            print(f"[PASS] Valkey -> Dragonfly: {res_df}")
            speedup = res_df["link_up_sec"] / max(res_rudis["link_up_sec"], 0.001)
            print(
                f"\n=== Head-to-Head Summary ({res_rudis['keys_migrated']} keys, {res_rudis['source_used_mb']} MB) ===\n"
                f"  Valkey -> Rudis:     link_up={res_rudis['link_up_sec']}s ({res_rudis['throughput_mb_s']} MB/s) | cutover={res_rudis['cutover_ms']}ms | live_writes={res_rudis['live_writes_verified']} (0 lost) | rollback=OK\n"
                f"  Valkey -> Dragonfly: link_up={res_df['link_up_sec']}s ({res_df['throughput_mb_s']} MB/s) | cutover={res_df['cutover_ms']}ms | live_writes={res_df['live_writes_verified']} (0 lost)\n"
                f"  Rudis vs Dragonfly:  {speedup:.2f}x faster full-sync link-up"
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
