#!/usr/bin/env python3
"""vLLM / LMCache KV-Cache block throughput benchmark against Rudis.

Simulates LMCache-style large tensor chunk offloading (1 MiB and 4 MiB KV
blocks) over concurrent TCP connections, reporting write/read bandwidth in
GB/s and P50/P99 latency in milliseconds.

Usage:
  rudis --port 6379 --threads 8
  python3 examples/lmcache_bench/kv_cache_bench.py --port 6379 --block-mb 1 --blocks 256 --clients 8
"""

from __future__ import annotations

import argparse
import concurrent.futures
import os
import socket
import time


def send_set(sock: socket.socket, rfile, key: bytes, payload: bytes) -> float:
    hdr = f"*3\r\n$3\r\nSET\r\n${len(key)}\r\n".encode() + key + f"\r\n${len(payload)}\r\n".encode()
    t0 = time.perf_counter()
    sock.sendall(hdr)
    sock.sendall(payload)
    sock.sendall(b"\r\n")
    line = rfile.readline()
    if line != b"+OK\r\n":
        raise RuntimeError(f"SET failed: {line!r}")
    return (time.perf_counter() - t0) * 1000.0


def send_get(sock: socket.socket, rfile, key: bytes, expected_len: int) -> float:
    req = f"*2\r\n$3\r\nGET\r\n${len(key)}\r\n".encode() + key + b"\r\n"
    t0 = time.perf_counter()
    sock.sendall(req)
    hdr = rfile.readline()
    if not hdr.startswith(b"$"):
        raise RuntimeError(f"GET failed: {hdr!r}")
    n = int(hdr[1:].rstrip(b"\r\n"))
    if n != expected_len:
        raise RuntimeError(f"GET len mismatch: got {n}, expected {expected_len}")
    rem = n + 2
    while rem > 0:
        chunk = rfile.read(min(rem, 1 << 20))
        if not chunk:
            raise ConnectionError("EOF during GET")
        rem -= len(chunk)
    return (time.perf_counter() - t0) * 1000.0


def worker(host: str, port: int, wid: int, keys: list[bytes], payload: bytes, op: str) -> list[float]:
    sock = socket.create_connection((host, port), timeout=30.0)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    rfile = sock.makefile("rb", buffering=1 << 20)
    lats = []
    try:
        for k in keys:
            if op == "SET":
                lats.append(send_set(sock, rfile, k, payload))
            else:
                lats.append(send_get(sock, rfile, k, len(payload)))
    finally:
        rfile.close()
        sock.close()
    return lats


def run_phase(host: str, port: int, clients: int, all_keys: list[bytes], payload: bytes, op: str) -> None:
    shards = [all_keys[i::clients] for i in range(clients)]
    t0 = time.perf_counter()
    lats: list[float] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        futs = [pool.submit(worker, host, port, i, shards[i], payload, op) for i in range(clients)]
        for f in futs:
            lats.extend(f.result())
    dt = time.perf_counter() - t0
    total_gb = (len(all_keys) * len(payload)) / (1024**3)
    lats.sort()
    p50 = lats[len(lats) // 2]
    p99 = lats[int(len(lats) * 0.99)]
    print(
        f"  {op:3s} | {len(all_keys)} x {len(payload) // (1024*1024)} MiB "
        f"({clients} clients) | {total_gb / dt:5.2f} GB/s | "
        f"p50={p50:5.2f} ms  p99={p99:5.2f} ms"
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="vLLM / LMCache KV-Cache chunk benchmark for Rudis")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6379)
    ap.add_argument("--block-mb", type=int, default=1, help="KV tensor block size in MiB")
    ap.add_argument("--blocks", type=int, default=256, help="Total KV blocks to write and read")
    ap.add_argument("--clients", type=int, default=8, help="Concurrent worker connections")
    args = ap.parse_args()

    payload = os.urandom(args.block_mb * 1024 * 1024)
    keys = [f"vllm:kv:layer0:blk:{i:06d}".encode() for i in range(args.blocks)]
    print(f"Benchmarking Rudis @ {args.host}:{args.port} ({args.blocks} x {args.block_mb} MiB KV blocks):")
    run_phase(args.host, args.port, args.clients, keys, payload, "SET")
    run_phase(args.host, args.port, args.clients, keys, payload, "GET")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
