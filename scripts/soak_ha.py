#!/usr/bin/env python3
"""HA Chaos & Failover RTO Stress Test for Rudis built-in Sentinel HA (1M+2R).

Spins up a 3-node single-shard HA group (`--cluster-enabled yes` +
`--cluster-replica-votes yes`), bootstraps slots 0..16383 and 2 replicas,
then runs repeated SIGKILL master chaos rounds while verifying:
  - Automatic replica promotion & failover RTO (election, write-ready, /readyz/master)
  - `+switch-master` Pub/Sub notification delivery & latency
  - `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` convergence
  - Zero loss of committed (`WAIT 1`) writes across failovers
  - Killed master restart, automatic demotion/rejoin as replica, and catch-up sync

Usage:
  python3 scripts/soak_ha.py --rounds 3
"""

from __future__ import annotations

import argparse
import os
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass


class RespClient:
    """Minimal RESP2 TCP client with timeout support."""

    def __init__(self, host: str, port: int, timeout: float = 2.0):
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.rfile = self.sock.makefile("rb")

    def close(self) -> None:
        try:
            self.rfile.close()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass

    def send_cmd(self, *args: object) -> None:
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode()
            parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        self.sock.sendall(b"".join(parts))

    def read_reply(self):
        line = self.rfile.readline()
        if not line:
            raise ConnectionError("EOF from server")
        prefix = line[:1]
        body = line[1:].rstrip(b"\r\n")
        if prefix == b"+":
            return body.decode("utf-8", errors="replace")
        if prefix == b"-":
            raise RuntimeError(body.decode("utf-8", errors="replace"))
        if prefix == b":":
            return int(body)
        if prefix == b"$":
            n = int(body)
            if n < 0:
                return None
            data = self.rfile.read(n + 2)
            return data[:-2].decode("utf-8", errors="replace")
        if prefix == b"*":
            n = int(body)
            if n < 0:
                return None
            return [self.read_reply() for _ in range(n)]
        raise RuntimeError(f"unexpected RESP prefix: {line!r}")

    def cmd(self, *args: object):
        self.send_cmd(*args)
        return self.read_reply()


def http_status(port: int, path: str, timeout: float = 1.0) -> int:
    url = f"http://127.0.0.1:{port}{path}"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return 0


def parse_info_field(info: str, key: str) -> str:
    prefix = f"{key}:"
    for line in info.splitlines():
        if line.startswith(prefix):
            return line[len(prefix) :].strip()
    return ""


@dataclass
class Node:
    idx: int
    port: int
    metrics_port: int
    data_dir: str
    proc: subprocess.Popen | None = None
    log_file: object | None = None

    def start(self, bin_path: str, threads: int, node_timeout_ms: int) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        log_path = os.path.join(self.data_dir, "rudis.log")
        self.log_file = open(log_path, "ab")
        cmd = [
            bin_path,
            "--port",
            str(self.port),
            "--threads",
            str(threads),
            "--metrics-port",
            str(self.metrics_port),
            "--dir",
            self.data_dir,
            "--cluster-enabled",
            "yes",
            "--cluster-replica-votes",
            "yes",
            "--cluster-node-timeout",
            str(node_timeout_ms),
            "--appendonly",
            "no",
            "--save",
            "",
        ]
        self.proc = subprocess.Popen(
            cmd,
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                c = RespClient("127.0.0.1", self.port, timeout=0.5)
                try:
                    if c.cmd("PING") == "PONG":
                        return
                finally:
                    c.close()
            except Exception:
                time.sleep(0.05)
        raise RuntimeError(f"node {self.idx} (port {self.port}) failed to start")

    def kill(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=5)
        self.proc = None
        if self.log_file is not None:
            self.log_file.close()
            self.log_file = None

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.proc = None
        if self.log_file is not None:
            self.log_file.close()
            self.log_file = None


def wait_for(desc: str, timeout: float, fn):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            res = fn()
            if res:
                return res
        except Exception as e:
            last_err = e
        time.sleep(0.05)
    raise RuntimeError(f"timeout waiting for {desc} (last_err={last_err})")


def run_chaos(args: argparse.Namespace) -> int:
    tmpdir = tempfile.mkdtemp(prefix="rudis_soak_ha_")
    stride = max(10, args.threads + 2)
    nodes = [
        Node(
            idx=i,
            port=args.base_port + i * stride,
            metrics_port=args.base_port + 100 + i * stride,
            data_dir=os.path.join(tmpdir, f"n{i}"),
        )
        for i in range(3)
    ]

    try:
        print(
            f"==> Starting 3-node HA group ({args.bin}, threads={args.threads}, "
            f"node-timeout={args.node_timeout_ms}ms)"
        )
        for n in nodes:
            n.start(args.bin, args.threads, args.node_timeout_ms)

        # Bootstrap 1M+2R
        c0 = RespClient("127.0.0.1", nodes[0].port)
        try:
            c0.cmd("CLUSTER", "ADDSLOTSRANGE", 0, 16383)
            master_id = c0.cmd("CLUSTER", "MYID")
            for r in nodes[1:]:
                c0.cmd("CLUSTER", "MEET", "127.0.0.1", r.port)
            wait_for(
                "cluster gossip (3 known nodes)",
                10.0,
                lambda: int(
                    parse_info_field(c0.cmd("CLUSTER", "INFO"), "cluster_known_nodes")
                    or "0"
                )
                >= 3,
            )
        finally:
            c0.close()

        for r in nodes[1:]:
            cr = RespClient("127.0.0.1", r.port)
            try:
                wait_for(
                    f"node {r.idx} sees master {master_id[:8]}",
                    10.0,
                    lambda: master_id in cr.cmd("CLUSTER", "NODES"),
                )
                cr.cmd("CLUSTER", "REPLICATE", master_id)
            finally:
                cr.close()

        # Wait for full mesh gossip (all 3 nodes know all 3 nodes),
        # replication links, and HTTP probes to converge.
        def initial_ready():
            for n in nodes:
                cn = RespClient("127.0.0.1", n.port, timeout=1.0)
                try:
                    known = int(
                        parse_info_field(cn.cmd("CLUSTER", "INFO"), "cluster_known_nodes")
                        or "0"
                    )
                finally:
                    cn.close()
                if known < 3:
                    return False
            if http_status(nodes[0].metrics_port, "/readyz/master") != 200:
                return False
            for r in nodes[1:]:
                if http_status(r.metrics_port, "/readyz/replica") != 200:
                    return False
                if http_status(r.metrics_port, "/readyz/master") != 503:
                    return False
            return True

        wait_for("initial 1M+2R probes & sync", 15.0, initial_ready)
        print("==> Initial 1M+2R HA group healthy (/readyz/master=200, /readyz/replica=200)")

        committed: dict[str, str] = {}
        active_master = nodes[0]
        rto_rows: list[dict[str, float]] = []

        for r in range(1, args.rounds + 1):
            survivors = [n for n in nodes if n.idx != active_master.idx]

            # Subscribe to +switch-master on both survivors so we catch the event
            # regardless of which replica wins the election.
            switch_events: list[tuple[float, str]] = []
            sub_stop = threading.Event()
            sub_clients: list[RespClient] = []

            def sub_loop(node: Node):
                try:
                    sc = RespClient("127.0.0.1", node.port, timeout=5.0)
                    sub_clients.append(sc)
                    sc.cmd("SUBSCRIBE", "+switch-master")
                    while not sub_stop.is_set():
                        ready, _, _ = select.select([sc.sock], [], [], 0.1)
                        if not ready:
                            continue
                        msg = sc.read_reply()
                        if (
                            isinstance(msg, list)
                            and len(msg) >= 3
                            and msg[0] == "message"
                            and msg[1] == "+switch-master"
                        ):
                            switch_events.append((time.monotonic(), str(msg[2])))
                            break
                except Exception:
                    pass

            sub_threads = [
                threading.Thread(target=sub_loop, args=(s,), daemon=True)
                for s in survivors
            ]
            for t in sub_threads:
                t.start()
            time.sleep(0.1)

            # Seed committed writes on active master
            cm = RespClient("127.0.0.1", active_master.port, timeout=3.0)
            try:
                for i in range(args.writes_per_round):
                    k = f"ha:r{r}:k{i}"
                    v = f"val-{r}-{i}"
                    cm.cmd("SET", k, v)
                    committed[k] = v
                acked = cm.cmd("WAIT", 1, 2000)
                if acked < 1:
                    raise RuntimeError(f"round {r}: WAIT 1 returned {acked}")
            finally:
                cm.close()

            # Start background writer pushing WAIT-1 committed keys during kill
            bg_stop = threading.Event()
            bg_committed: dict[str, str] = {}

            def bg_writer():
                seq = 0
                try:
                    bw = RespClient("127.0.0.1", active_master.port, timeout=0.5)
                except Exception:
                    return
                try:
                    while not bg_stop.is_set():
                        k = f"ha:r{r}:bg:{seq}"
                        v = f"bg-{r}-{seq}"
                        bw.cmd("SET", k, v)
                        if bw.cmd("WAIT", 1, 500) >= 1:
                            bg_committed[k] = v
                        seq += 1
                except Exception:
                    pass
                finally:
                    bw.close()

            bg_thread = threading.Thread(target=bg_writer, daemon=True)
            bg_thread.start()
            time.sleep(0.15)

            # CHAOS: SIGKILL active master!
            killed = active_master
            t_kill = time.monotonic()
            killed.kill()
            bg_stop.set()
            bg_thread.join(timeout=2.0)
            committed.update(bg_committed)

            # Poll survivors for Sentinel convergence, write acceptance, and /readyz/master
            t_sentinel = None
            t_write = None
            t_readyz = None
            new_master: Node | None = None
            deadline = t_kill + 20.0

            while time.monotonic() < deadline:
                now = time.monotonic()
                if new_master is None:
                    for s in survivors:
                        try:
                            cs = RespClient("127.0.0.1", s.port, timeout=0.5)
                            try:
                                addr = cs.cmd(
                                    "SENTINEL", "GET-MASTER-ADDR-BY-NAME", "mymaster"
                                )
                            finally:
                                cs.close()
                            if (
                                isinstance(addr, list)
                                and len(addr) == 2
                                and int(addr[1]) != killed.port
                            ):
                                cand_port = int(addr[1])
                                new_master = next(
                                    x for x in survivors if x.port == cand_port
                                )
                                t_sentinel = now - t_kill
                                break
                        except Exception:
                            pass

                if new_master is not None and t_write is None:
                    try:
                        cw = RespClient("127.0.0.1", new_master.port, timeout=0.5)
                        try:
                            probe_k = f"ha:r{r}:post_failover"
                            probe_v = f"elected-{new_master.port}"
                            if cw.cmd("SET", probe_k, probe_v) == "OK":
                                committed[probe_k] = probe_v
                                t_write = time.monotonic() - t_kill
                        finally:
                            cw.close()
                    except Exception:
                        pass

                if new_master is not None and t_readyz is None:
                    if http_status(new_master.metrics_port, "/readyz/master") == 200:
                        t_readyz = time.monotonic() - t_kill

                if (
                    new_master is not None
                    and t_write is not None
                    and t_readyz is not None
                    and switch_events
                ):
                    break
                time.sleep(0.05)

            sub_stop.set()
            for sc in sub_clients:
                sc.close()
            for t in sub_threads:
                t.join(timeout=1.0)

            if new_master is None or t_write is None or t_readyz is None or not switch_events:
                raise RuntimeError(
                    f"round {r}: failover incomplete (new_master={new_master}, "
                    f"t_sentinel={t_sentinel}, t_write={t_write}, t_readyz={t_readyz}, "
                    f"switch_events={switch_events})"
                )

            t_pubsub = (
                min(ts for ts, _ in switch_events) - t_kill
                if switch_events
                else float("nan")
            )

            # Verify 100% of committed keys survived on the new master
            cv = RespClient("127.0.0.1", new_master.port, timeout=5.0)
            try:
                missing = 0
                mismatched = 0
                for k, v in committed.items():
                    got = cv.cmd("GET", k)
                    if got is None:
                        missing += 1
                    elif got != v:
                        mismatched += 1
                if missing or mismatched:
                    raise RuntimeError(
                        f"round {r}: data loss! missing={missing}, mismatched={mismatched} "
                        f"out of {len(committed)} committed keys"
                    )
            finally:
                cv.close()

            # Restart killed node and verify automatic rejoin as replica
            t_restart = time.monotonic()
            killed.start(args.bin, args.threads, args.node_timeout_ms)

            def rejoined():
                if http_status(killed.metrics_port, "/readyz/replica") != 200:
                    return False
                if http_status(killed.metrics_port, "/readyz/master") != 503:
                    return False
                ck = RespClient("127.0.0.1", killed.port, timeout=1.0)
                try:
                    role = ck.cmd("ROLE")
                    if not (isinstance(role, list) and role[0] == "slave"):
                        return False
                    ck.cmd("READONLY")
                    return (
                        ck.cmd("GET", f"ha:r{r}:post_failover")
                        == f"elected-{new_master.port}"
                    )
                finally:
                    ck.close()

            wait_for(f"killed node {killed.idx} rejoin as replica", 15.0, rejoined)
            t_rejoin = time.monotonic() - t_restart

            rto_rows.append(
                {
                    "round": r,
                    "sentinel": t_sentinel or 0.0,
                    "write": t_write,
                    "readyz": t_readyz,
                    "pubsub": t_pubsub,
                    "rejoin": t_rejoin,
                    "keys": len(committed),
                }
            )
            print(
                f"  [Round {r}] killed n{killed.idx}(:{killed.port}) -> elected n{new_master.idx}(:{new_master.port}) | "
                f"sentinel={t_sentinel:.2f}s write={t_write:.2f}s /readyz={t_readyz:.2f}s "
                f"+switch-master={t_pubsub:.2f}s rejoin={t_rejoin:.2f}s | "
                f"verified={len(committed)}/{len(committed)} keys (0 loss)"
            )
            active_master = new_master

        max_write = max(x["write"] for x in rto_rows)
        avg_write = sum(x["write"] for x in rto_rows) / len(rto_rows)
        print(
            f"\nHA CHAOS PASSED: {args.rounds}/{args.rounds} failovers, "
            f"0 lost writes ({len(committed)} verified keys), "
            f"write-ready RTO avg={avg_write:.2f}s max={max_write:.2f}s"
        )
        return 0
    finally:
        for n in nodes:
            n.stop()
        if not args.keep_dir:
            shutil.rmtree(tmpdir, ignore_errors=True)
        else:
            print(f"Kept temp dir: {tmpdir}")


def main() -> int:
    ap = argparse.ArgumentParser(description="Rudis HA chaos & failover RTO test")
    ap.add_argument("--bin", default="target/release/rudis", help="Path to rudis binary")
    ap.add_argument("--rounds", type=int, default=3, help="Number of SIGKILL failover rounds")
    ap.add_argument("--threads", type=int, default=1, help="Shards per node")
    ap.add_argument("--node-timeout-ms", type=int, default=2000, help="cluster-node-timeout in ms")
    ap.add_argument("--writes-per-round", type=int, default=200, help="Committed keys written per round")
    ap.add_argument("--base-port", type=int, default=19100, help="Base TCP port")
    ap.add_argument("--keep-dir", action="store_true", help="Keep temp data directory on exit")
    args = ap.parse_args()
    return run_chaos(args)


if __name__ == "__main__":
    sys.exit(main())
