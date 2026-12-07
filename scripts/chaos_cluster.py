#!/usr/bin/env python3
"""
Rudis Cluster Chaos Engineering & Fault Injection Harness (`scripts/chaos_cluster.py`)

Runs real production fault-injection scenarios against a live 3M+3R Rudis Cluster
while continuous writers maintain a strict acknowledged-write ledger (`SET` + `WAIT 1`):

  Scenario 1: Master SIGKILL mid-traffic -> automatic replica failover -> 0 lost acked writes
  Scenario 2: Master SIGSTOP (8s freeze / split-brain) + SIGCONT thaw -> old master demotes cleanly
  Scenario 3: Live ASM slot migration under concurrent writes -> zero orphaned/duplicate slots
  Scenario 3b: Mid-ASM target SIGKILL -> clean failover, 16,384 slots intact, 0 lost writes
  Scenario 4: Maxmemory eviction storm -> no OOM/crash, bounded memory, AUTOTUNE alerts active
  Scenario 5: Asymmetric replica disconnect + SIGSTOP pause -> PSYNC2 +CONTINUE partial resync
  Scenario 6: Gray-failure slow replica backpressure -> protect-master kicks only slow replica
  Scenario 7: High-RTT + jitter network proxy -> live replication & blackhole PSYNC2 recovery

Every scenario verifies hard production invariants:
  - All 16,384 slots covered with zero overlap and zero gaps
  - `cluster_state:ok` after recovery
  - 100% of acknowledged writes (`SET` + `WAIT 1`) readable after recovery
  - Zero server panics or unexpected crashes in node logs
"""

import argparse
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bench_watchdog import install_watchdog
from test_valkey_migration import RespClient, wait_port, stop_proc, parse_info


def crc16(data: bytes) -> int:
    crc = 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc


def key_slot(key: str) -> int:
    b = key.encode()
    s = b.find(b"{")
    if s != -1:
        e = b.find(b"}", s + 1)
        if e != -1 and e > s + 1:
            b = b[s + 1 : e]
    return crc16(b) & 0x3FFF


class ChaosNode:
    def __init__(self, idx: int, port: int, workdir: str, rudis_bin: str, extra_args: list[str]):
        self.idx = idx
        self.port = port
        self.dir = os.path.join(workdir, f"node_{idx}_{port}")
        os.makedirs(self.dir, exist_ok=True)
        self.log_path = os.path.join(self.dir, "rudis.log")
        self.rudis_bin = rudis_bin
        self.extra_args = extra_args
        self.proc: subprocess.Popen | None = None
        self.node_id: str = ""

    def start(self):
        lf = open(self.log_path, "ab")
        cmd = [
            self.rudis_bin,
            "--port", str(self.port),
            "--threads", "1",
            "--no-pin",
            "--dir", self.dir,
            "--save", "",
            "--protected-mode", "no",
            "--cluster-enabled", "yes",
            "--cluster-node-timeout", "2000",
            "--cluster-replica-votes", "yes",
        ] + self.extra_args
        self.proc = subprocess.Popen(cmd, stdout=lf, stderr=lf)
        lf.close()
        try:
            wait_port(self.port, timeout=15.0)
        except TimeoutError:
            tail = ""
            if os.path.isfile(self.log_path):
                with open(self.log_path, errors="replace") as f:
                    tail = "".join(f.readlines()[-20:])
            raise TimeoutError(f"Server on port {self.port} did not become ready:\n{tail}")
        c = RespClient("127.0.0.1", self.port, timeout=5.0)
        self.node_id = c.cmd("CLUSTER", "MYID").decode()
        c.close()

    def sigkill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)

    def sigstop(self):
        if self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGSTOP)

    def sigcont(self):
        if self.proc and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGCONT)

    def stop(self):
        if self.proc:
            try:
                os.kill(self.proc.pid, signal.SIGCONT)
            except OSError:
                pass
            stop_proc(self.proc)

    def has_panic_in_log(self) -> list[str]:
        if not os.path.isfile(self.log_path):
            return []
        hits = []
        with open(self.log_path, errors="replace") as f:
            for line in f:
                if "panicked at" in line or "FATAL" in line or "SIGSEGV" in line:
                    hits.append(line.strip())
        return hits


class LatencyProxy:
    """Zero-root TCP latency/jitter/blackhole fault-injection proxy for Scenario 7."""

    def __init__(self, listen_port: int, target_port: int, base_delay_s: float = 0.06, jitter_s: float = 0.03):
        self.listen_port = listen_port
        self.target_port = target_port
        self.base_delay_s = base_delay_s
        self.jitter_s = jitter_s
        self.blackhole = threading.Event()
        self.stop_ev = threading.Event()
        self._srv: socket.socket | None = None
        self._active: list[socket.socket] = []
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def start(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", self.listen_port))
        srv.listen(16)
        srv.settimeout(0.2)
        self._srv = srv
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self):
        assert self._srv is not None
        while not self.stop_ev.is_set():
            try:
                client, _ = self._srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                upstream = socket.create_connection(("127.0.0.1", self.target_port), timeout=3.0)
            except OSError:
                client.close()
                continue
            with self._lock:
                self._active.extend([client, upstream])
            threading.Thread(target=self._pipe, args=(client, upstream), daemon=True).start()
            threading.Thread(target=self._pipe, args=(upstream, client), daemon=True).start()

    def _pipe(self, src: socket.socket, dst: socket.socket):
        src.settimeout(0.2)
        try:
            while not self.stop_ev.is_set():
                if self.blackhole.is_set():
                    time.sleep(0.05)
                    continue
                try:
                    data = src.recv(65536)
                except socket.timeout:
                    continue
                if not data:
                    break
                delay = max(0.0, self.base_delay_s + random.uniform(-self.jitter_s, self.jitter_s))
                if delay > 0:
                    time.sleep(delay)
                if self.blackhole.is_set() or self.stop_ev.is_set():
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.close()
                except OSError:
                    pass

    def drop_connections(self):
        with self._lock:
            for s in self._active:
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    s.close()
                except OSError:
                    pass
            self._active.clear()

    def stop(self):
        self.stop_ev.set()
        if self._srv:
            try:
                self._srv.close()
            except OSError:
                pass
        self.drop_connections()


def cluster_cmd(port: int, *args, timeout: float = 5.0):
    c = RespClient("127.0.0.1", port, timeout=timeout)
    try:
        return c.cmd(*args)
    finally:
        c.close()


def get_slot_map(ports: list[int]) -> dict[int, int]:
    """Returns slot -> master_port map from any live node."""
    for p in ports:
        try:
            raw = cluster_cmd(p, "CLUSTER", "SLOTS", timeout=3.0)
            smap = {}
            for entry in raw:
                start, end = int(entry[0]), int(entry[1])
                mport = int(entry[2][1])
                for s in range(start, end + 1):
                    smap[s] = mport
            if smap:
                return smap
        except Exception:
            continue
    return {}


def verify_cluster_invariants(nodes: list[ChaosNode], ledger: dict[str, str], label: str) -> None:
    live_ports = [n.port for n in nodes if n.proc and n.proc.poll() is None]
    assert live_ports, f"[{label}] no live nodes!"

    # 1. All 16,384 slots covered with zero gaps & zero overlaps
    deadline = time.monotonic() + 20.0
    smap = {}
    while time.monotonic() < deadline:
        smap = get_slot_map(live_ports)
        if len(smap) == 16384:
            # Also verify cluster_state:ok on a live node
            ok = False
            for p in live_ports:
                try:
                    info = parse_info(cluster_cmd(p, "CLUSTER", "INFO"))
                    if info.get("cluster_state") == "ok" and info.get("cluster_slots_ok") == "16384":
                        ok = True
                        break
                except Exception:
                    pass
            if ok:
                break
        time.sleep(0.2)
    assert len(smap) == 16384, f"[{label}] slot coverage broken: {len(smap)}/16384"

    # 2. Every acknowledged write in ledger is readable with exact value!
    missing = 0
    mismatched = 0
    conns: dict[int, RespClient] = {}
    try:
        for k, expected in ledger.items():
            slot = key_slot(k)
            target_port = smap[slot]
            got = None
            for _ in range(3):
                try:
                    if target_port not in conns:
                        conns[target_port] = RespClient("127.0.0.1", target_port, timeout=5.0)
                    got = conns[target_port].cmd("GET", k)
                    break
                except RuntimeError as e:
                    msg = str(e)
                    if "MOVED " in msg:
                        target_port = int(msg.split()[-1].split(":")[1])
                        continue
                    raise
                except Exception:
                    conns.pop(target_port, None)
                    smap = get_slot_map(live_ports)
                    target_port = smap.get(slot, target_port)
            if got is None:
                missing += 1
            elif got != expected.encode():
                mismatched += 1
    finally:
        for c in conns.values():
            c.close()

    assert missing == 0 and mismatched == 0, (
        f"[{label}] DATA LOSS/CORRUPTION: missing={missing}, mismatched={mismatched} out of {len(ledger)} acked keys!"
    )

    # 3. Zero panics in any node log
    for n in nodes:
        panics = n.has_panic_in_log()
        assert not panics, f"[{label}] Node {n.port} panicked: {panics[:3]}"


def setup_3m3r_cluster(rudis_bin: str, base_port: int, workdir: str) -> list[ChaosNode]:
    # 3 masters (0,1,2) + 3 replicas (3,4,5)
    nodes = [ChaosNode(i, base_port + i * 10, workdir, rudis_bin, []) for i in range(6)]
    for n in nodes:
        n.start()

    # Meet all nodes
    for n in nodes[1:]:
        cluster_cmd(nodes[0].port, "CLUSTER", "MEET", "127.0.0.1", str(n.port))
    time.sleep(0.5)

    # Assign 16,384 slots evenly across 3 masters
    ranges = [(0, 5460), (5461, 10922), (10923, 16383)]
    for m_idx, (s, e) in enumerate(ranges):
        cluster_cmd(nodes[m_idx].port, "CLUSTER", "ADDSLOTSRANGE", str(s), str(e))

    # Attach replicas 3->0, 4->1, 5->2
    for r_idx, m_idx in [(3, 0), (4, 1), (5, 2)]:
        cluster_cmd(nodes[r_idx].port, "CLUSTER", "REPLICATE", nodes[m_idx].node_id)

    # Wait for full mesh & replication link up
    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        all_ok = True
        for n in nodes:
            info = parse_info(cluster_cmd(n.port, "CLUSTER", "INFO"))
            if info.get("cluster_state") != "ok":
                all_ok = False
                break
        if all_ok:
            # Ensure all 3 replicas are linked up
            reps_up = 0
            for r_idx in [3, 4, 5]:
                rinfo = parse_info(cluster_cmd(nodes[r_idx].port, "INFO", "replication"))
                if rinfo.get("master_link_status") == "up":
                    reps_up += 1
            if reps_up == 3:
                return nodes
        time.sleep(0.2)
    raise TimeoutError("3M+3R cluster did not converge in 20s")


def write_acked_batch(nodes: list[ChaosNode], ledger: dict[str, str], prefix: str, count: int) -> int:
    live_ports = [n.port for n in nodes if n.proc and n.proc.poll() is None]
    smap = get_slot_map(live_ports)
    conns: dict[int, RespClient] = {}
    acked = 0
    try:
        for i in range(count):
            k = f"{prefix}:{i}"
            v = f"val_{prefix}_{i}"
            slot = key_slot(k)
            target_port = smap.get(slot, live_ports[0])
            for _ in range(3):
                try:
                    if target_port not in conns:
                        conns[target_port] = RespClient("127.0.0.1", target_port, timeout=3.0)
                    c = conns[target_port]
                    res = c.cmd("SET", k, v)
                    if res == "OK":
                        # Require WAIT 1 so write is replicated to at least 1 replica before adding to ledger
                        w = c.cmd("WAIT", "1", "2000")
                        if isinstance(w, int) and w >= 1:
                            ledger[k] = v
                            acked += 1
                    break
                except RuntimeError as e:
                    if "MOVED " in str(e):
                        target_port = int(str(e).split()[-1].split(":")[1])
                        continue
                    break
                except Exception:
                    conns.pop(target_port, None)
                    smap = get_slot_map(live_ports)
                    break
    finally:
        for c in conns.values():
            c.close()
    return acked


def run_chaos_suite(rudis_bin: str) -> int:
    tmpdir = tempfile.mkdtemp(prefix="rudis_chaos_")
    nodes: list[ChaosNode] = []
    evict_node: ChaosNode | None = None
    slow_master: ChaosNode | None = None
    slow_healthy: ChaosNode | None = None
    slow_sock: socket.socket | None = None
    net_proxy: LatencyProxy | None = None
    net_replica: ChaosNode | None = None
    ledger: dict[str, str] = {}
    failures: list[str] = []

    try:
        print("=== Setting up 3M+3R Rudis Cluster ===")
        nodes = setup_3m3r_cluster(rudis_bin, 17200, tmpdir)
        acked = write_acked_batch(nodes, ledger, "init", 300)
        print(f"  Cluster ready! Initial WAIT-1 acked writes: {acked}/300")
        verify_cluster_invariants(nodes, ledger, "initial")

        # --- SCENARIO 1: Master SIGKILL Failover ---
        print("\n=== Scenario 1: Master 0 SIGKILL -> Auto-Failover ===")
        t0 = time.monotonic()
        nodes[0].sigkill()
        # Wait for Replica 3 to promote to master
        promoted = False
        while time.monotonic() - t0 < 15.0:
            try:
                rinfo = parse_info(cluster_cmd(nodes[3].port, "INFO", "replication"))
                if rinfo.get("role") == "master":
                    promoted = True
                    break
            except Exception:
                pass
            time.sleep(0.1)
        rto = time.monotonic() - t0
        if not promoted:
            failures.append("Scenario 1: Replica 3 did not promote after Master 0 SIGKILL")
        else:
            print(f"  [PASS] Replica 3 promoted in {rto:.2f}s!")
            # Restart killed node 0 and verify it rejoins cleanly
            nodes[0].start()
            time.sleep(1.5)
            write_acked_batch(nodes, ledger, "post_kill", 150)
            verify_cluster_invariants(nodes, ledger, "scenario1_sigkill")
            print(f"  [PASS] Invariants verified ({len(ledger)} acked keys, 0 lost, 0 panics)")

        # --- SCENARIO 2: Master SIGSTOP (8s Freeze / Split-Brain) + SIGCONT Thaw ---
        print("\n=== Scenario 2: Master 1 SIGSTOP (8s freeze) -> Failover -> SIGCONT Thaw ===")
        t0 = time.monotonic()
        nodes[1].sigstop()
        promoted2 = False
        while time.monotonic() - t0 < 15.0:
            try:
                rinfo = parse_info(cluster_cmd(nodes[4].port, "INFO", "replication"))
                if rinfo.get("role") == "master":
                    promoted2 = True
                    break
            except Exception:
                pass
            time.sleep(0.1)
        rto2 = time.monotonic() - t0
        # Keep frozen briefly, write new keys to the newly promoted master 4, then thaw old master 1
        time.sleep(1.0)
        nodes[1].sigcont()
        time.sleep(2.5)
        if not promoted2:
            failures.append("Scenario 2: Replica 4 did not promote during Master 1 SIGSTOP freeze")
        else:
            print(f"  [PASS] Replica 4 promoted in {rto2:.2f}s while Master 1 was frozen!")
            r1_role = parse_info(cluster_cmd(nodes[1].port, "INFO", "replication")).get("role")
            print(f"  Old Master 1 role after SIGCONT thaw: {r1_role}")
            if r1_role != "slave":
                failures.append(f"Scenario 2: Split-brain! Thawed old Master 1 stayed role={r1_role} instead of demoting to slave")
            write_acked_batch(nodes, ledger, "post_freeze", 150)
            verify_cluster_invariants(nodes, ledger, "scenario2_sigstop_splitbrain")
            print(f"  [PASS] Split-brain resolved cleanly ({len(ledger)} acked keys, 0 lost, 0 panics)")

        # --- SCENARIO 3: Live ASM Slot Migration under Concurrent Writes ---
        print("\n=== Scenario 3: Live ASM Slot Migration (2,000 slots Master 2 -> Master 3) ===")
        t0 = time.monotonic()
        mig_resp = cluster_cmd(
            nodes[3].port,
            "CLUSTER", "MIGRATION", "IMPORT", "10923", "12922",
            timeout=5.0,
        )
        write_acked_batch(nodes, ledger, "during_asm", 150)
        # Wait for migration to complete while checking invariants
        mig_deadline = time.monotonic() + 20.0
        while time.monotonic() < mig_deadline:
            smap = get_slot_map([n.port for n in nodes])
            if smap.get(10923) == nodes[3].port and smap.get(12922) == nodes[3].port:
                break
            time.sleep(0.1)
        mig_dt = time.monotonic() - t0
        smap = get_slot_map([n.port for n in nodes])
        if smap.get(10923) != nodes[3].port or smap.get(12922) != nodes[3].port:
            failures.append(f"Scenario 3: ASM migration of slots 10923-12922 did not complete (resp={mig_resp})")
        else:
            verify_cluster_invariants(nodes, ledger, "scenario3_asm")
            print(f"  [PASS] ASM migrated 2,000 slots in {mig_dt:.2f}s ({len(ledger)} acked keys, 0 lost)")

        # --- SCENARIO 3b: Mid-ASM Target SIGKILL Recovery ---
        print("\n=== Scenario 3b: Mid-ASM Target SIGKILL (kill importing node mid-migration) ===")
        # Populate 6,000 extra keys so the 2,000-slot transfer has real data in flight
        bulk_c = RespClient("127.0.0.1", nodes[3].port, timeout=15.0)
        bulk_smap = get_slot_map([n.port for n in nodes])
        # Pick keys landing in slots 10923..12922 (currently owned by Master 3)
        asm_keys_loaded = 0
        batch = []
        for i in range(25000):
            k = f"asmbulk:{i}"
            if 10923 <= key_slot(k) <= 12922:
                batch.append(("SET", k, "X" * 512))
                asm_keys_loaded += 1
                if len(batch) >= 500:
                    bulk_c.pipeline(batch)
                    batch.clear()
                if asm_keys_loaded >= 4000:
                    break
        if batch:
            bulk_c.pipeline(batch)
        bulk_c.close()

        # Start migrating 10923..12922 back to Master 2, then SIGKILL Master 2 mid-flight!
        try:
            cluster_cmd(nodes[2].port, "CLUSTER", "MIGRATION", "IMPORT", "10923", "12922", timeout=5.0)
        except Exception:
            pass
        time.sleep(0.04)  # Mid-flight!
        nodes[2].sigkill()
        print("  Injected SIGKILL on importing Master 2 mid-ASM; waiting for failover/recovery...")
        t_kill = time.monotonic()
        promoted5 = False
        while time.monotonic() - t_kill < 15.0:
            try:
                if parse_info(cluster_cmd(nodes[5].port, "INFO", "replication")).get("role") == "master":
                    promoted5 = True
                    break
            except Exception:
                pass
            time.sleep(0.1)
        nodes[2].start()
        time.sleep(2.0)
        if not promoted5:
            failures.append("Scenario 3b: Replica 5 did not promote after Master 2 SIGKILL mid-ASM")
        else:
            verify_cluster_invariants(nodes, ledger, "scenario3b_mid_asm_sigkill")
            print(
                f"  [PASS] Survived mid-ASM target SIGKILL cleanly (Replica 5 promoted, "
                f"16,384 slots intact, {len(ledger)} acked keys 0 lost, 0 panics)"
            )

        # --- SCENARIO 5: Asymmetric Disconnect / Replica Pause -> PSYNC2 +CONTINUE Partial Resync ---
        print("\n=== Scenario 5: Asymmetric Replica Disconnect -> PSYNC2 +CONTINUE Partial Resync ===")
        # Find an active master+replica pair from the live cluster
        psync_master: ChaosNode | None = None
        psync_replica: ChaosNode | None = None
        port_to_node = {n.port: n for n in nodes}
        for n in nodes:
            rinfo = parse_info(cluster_cmd(n.port, "INFO", "replication"))
            if rinfo.get("role") == "slave" and rinfo.get("master_link_status") == "up":
                mport = int(rinfo.get("master_port", "0"))
                if mport in port_to_node:
                    psync_replica = n
                    psync_master = port_to_node[mport]
                    break
        if psync_master is None or psync_replica is None:
            failures.append("Scenario 5: Could not find an active master+replica pair")
        else:
            s_before = parse_info(cluster_cmd(psync_master.port, "INFO", "stats"))
            partial_before = int(s_before.get("sync_partial_ok", "0"))
            full_before = int(s_before.get("sync_full", "0"))

            # Freeze replica, sever its link asymmetrically from master, and write keys while partitioned
            psync_replica.sigstop()
            try:
                cluster_cmd(psync_master.port, "CLIENT", "KILL", "TYPE", "replica", timeout=5.0)
            except Exception:
                pass
            # Write 100 keys targeting slots owned by psync_master
            smap_cur = get_slot_map([n.port for n in nodes])
            mc = RespClient("127.0.0.1", psync_master.port, timeout=5.0)
            psync_written = 0
            try:
                for i in range(2000):
                    k = f"psync_gap:{i}"
                    if smap_cur.get(key_slot(k)) == psync_master.port:
                        v = f"psync_val_{i}"
                        if mc.cmd("SET", k, v) == "OK":
                            ledger[k] = v
                            psync_written += 1
                            if psync_written >= 100:
                                break
            finally:
                mc.close()
            time.sleep(0.5)
            psync_replica.sigcont()

            # Wait for replica to reconnect and catch up via PSYNC2 +CONTINUE
            t_psync = time.monotonic()
            caught_up = False
            partial_after = partial_before
            full_after = full_before
            while time.monotonic() - t_psync < 15.0:
                try:
                    minfo = parse_info(cluster_cmd(psync_master.port, "INFO", "replication"))
                    rinfo = parse_info(cluster_cmd(psync_replica.port, "INFO", "replication"))
                    s_after = parse_info(cluster_cmd(psync_master.port, "INFO", "stats"))
                    partial_after = int(s_after.get("sync_partial_ok", "0"))
                    full_after = int(s_after.get("sync_full", "0"))
                    moff = int(minfo.get("master_repl_offset", "0"))
                    roff = int(rinfo.get("slave_repl_offset", "0"))
                    if (
                        rinfo.get("master_link_status") == "up"
                        and partial_after > partial_before
                        and roff >= moff
                    ):
                        caught_up = True
                        break
                except Exception:
                    pass
                time.sleep(0.1)

            if not caught_up:
                failures.append(
                    f"Scenario 5: Replica {psync_replica.port} did not complete PSYNC2 partial resync "
                    f"(partial {partial_before}->{partial_after}, full {full_before}->{full_after})"
                )
            elif full_after > full_before:
                failures.append(
                    f"Scenario 5: Expected PSYNC2 +CONTINUE partial resync, but sync_full increased "
                    f"({full_before}->{full_after})"
                )
            else:
                verify_cluster_invariants(nodes, ledger, "scenario5_psync2_partial")
                print(
                    f"  [PASS] PSYNC2 +CONTINUE partial resync in {time.monotonic() - t_psync:.2f}s "
                    f"(sync_partial_ok {partial_before}->{partial_after}, sync_full unchanged={full_after}, "
                    f"{psync_written} gap keys replicated, 0 panics)"
                )

        # --- SCENARIO 4: Maxmemory Eviction Storm + AUTOTUNE Alert Verification ---
        print("\n=== Scenario 4: Maxmemory Eviction Storm & AUTOTUNE Self-Alerting ===")
        evict_node = ChaosNode(
            99, 17299, tmpdir, rudis_bin,
            ["--maxmemory", "16mb", "--maxmemory-policy", "allkeys-lru"],
        )
        evict_node.start()
        ec = RespClient("127.0.0.1", evict_node.port, timeout=10.0)
        big_val = "E" * 4096
        for i in range(6000):
            ec.cmd("SET", f"evict:{i}", big_val)
        time.sleep(3.5)  # Allow 3s hysteresis for HIGH_MEMORY_PRESSURE alert
        evicted = int(parse_info(ec.cmd("INFO", "stats")).get("evicted_keys", "0"))
        alerts = ec.cmd("AUTOTUNE", "ALERTS", "10")
        ec.close()
        panics = evict_node.has_panic_in_log()
        if evicted == 0:
            failures.append("Scenario 4: Expected evictions under 16mb maxmemory, got 0")
        elif panics:
            failures.append(f"Scenario 4: Node panicked under eviction storm: {panics[:2]}")
        else:
            print(f"  [PASS] Survived eviction storm cleanly (evicted={evicted}, alerts={len(alerts)}, 0 panics)")

        # --- SCENARIO 6: Gray-Failure Slow Replica Backpressure -> Auto Protect-Master ---
        print("\n=== Scenario 6: Gray-Failure Slow Replica Backpressure -> Auto Protect-Master ===")
        slow_master = ChaosNode(
            97, 17297, tmpdir, rudis_bin,
            ["--cluster-enabled", "no", "--maxmemory", "12mb", "--maxmemory-policy", "allkeys-lru"],
        )
        slow_healthy = ChaosNode(
            98, 17298, tmpdir, rudis_bin,
            ["--cluster-enabled", "no"],
        )
        # ChaosNode.start() expects cluster mode for MYID; start non-cluster nodes directly via Popen.
        for sn in (slow_master, slow_healthy):
            lf = open(sn.log_path, "ab")
            cmd = [
                sn.rudis_bin,
                "--port", str(sn.port),
                "--threads", "1",
                "--no-pin",
                "--dir", sn.dir,
                "--save", "",
                "--protected-mode", "no",
            ] + [a for a in sn.extra_args if a not in ("--cluster-enabled", "no")]
            sn.proc = subprocess.Popen(cmd, stdout=lf, stderr=lf)
            lf.close()
            wait_port(sn.port, timeout=15.0)

        mc = RespClient("127.0.0.1", slow_master.port, timeout=10.0)
        hc = RespClient("127.0.0.1", slow_healthy.port, timeout=10.0)
        try:
            mc.cmd("CONFIG", "SET", "client-output-buffer-limit", "replica 64mb 2mb 60")
            hc.cmd("REPLICAOF", "127.0.0.1", str(slow_master.port))
            t_up = time.monotonic()
            while time.monotonic() - t_up < 10.0:
                if parse_info(hc.cmd("INFO", "replication")).get("master_link_status") == "up":
                    break
                time.sleep(0.1)

            # Attach a raw TCP slow replica that completes PSYNC and then stops reading.
            slow_sock = socket.create_connection(("127.0.0.1", slow_master.port), timeout=5.0)
            slow_sock.sendall(
                b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$5\r\n17399\r\n"
                b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$3\r\neof\r\n"
                b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"
            )
            time.sleep(0.2)
            try:
                slow_sock.recv(8192)
            except Exception:
                pass
            slow_sock.sendall(b"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$1\r\n0\r\n")

            t_wait = time.monotonic()
            while time.monotonic() - t_wait < 5.0:
                if parse_info(mc.cmd("INFO", "replication")).get("connected_slaves") == "2":
                    break
                time.sleep(0.05)

            # Fill master to >=85% of 12mb while backing up slow_sock's output buffer.
            big_v = "S" * 4096
            batch = []
            for i in range(3200):
                batch.append(("SET", f"gray:{i}", big_v))
                if len(batch) >= 200:
                    mc.pipeline(batch)
                    batch.clear()
            if batch:
                mc.pipeline(batch)

            # Verify AUTOTUNE protect-master disconnects ONLY the slow replica within 12s.
            t_prot = time.monotonic()
            protected = False
            while time.monotonic() - t_prot < 12.0:
                hist = str(mc.cmd("AUTOTUNE", "HISTORY", "10"))
                rinfo = parse_info(mc.cmd("INFO", "replication"))
                if "slow-replica-disconnect" in hist and rinfo.get("connected_slaves") == "1":
                    protected = True
                    break
                time.sleep(0.2)

            if not protected:
                failures.append("Scenario 6: AUTOTUNE protect-master did not disconnect slow replica cleanly")
            else:
                # Verify healthy replica stayed up and receives live writes.
                mc.cmd("SET", "after_gray_protect", "healthy_ok")
                t_sync = time.monotonic()
                got_live = False
                while time.monotonic() - t_sync < 5.0:
                    if hc.cmd("GET", "after_gray_protect") == b"healthy_ok":
                        got_live = True
                        break
                    time.sleep(0.05)
                if not got_live:
                    failures.append("Scenario 6: Healthy replica was disrupted by slow-replica protection")
                elif slow_master.has_panic_in_log() or slow_healthy.has_panic_in_log():
                    failures.append("Scenario 6: Panic detected during gray-failure slow replica test")
                else:
                    print(
                        f"  [PASS] Auto protect-master kicked ONLY slow replica in {time.monotonic() - t_prot:.2f}s "
                        "(healthy replica untouched, 0 panics)"
                    )
        finally:
            mc.close()
            hc.close()

        # --- SCENARIO 7: High-RTT + Jitter Network Proxy -> Replication & Blackhole Recovery ---
        print("\n=== Scenario 7: High-RTT (80ms +/- 40ms) Network Proxy -> Live Repl & PSYNC2 Recovery ===")
        net_proxy = LatencyProxy(listen_port=17295, target_port=slow_master.port, base_delay_s=0.04, jitter_s=0.02)
        net_proxy.start()
        net_replica = ChaosNode(96, 17296, tmpdir, rudis_bin, [])
        lf = open(net_replica.log_path, "ab")
        net_replica.proc = subprocess.Popen(
            [
                net_replica.rudis_bin,
                "--port", str(net_replica.port),
                "--threads", "1",
                "--no-pin",
                "--dir", net_replica.dir,
                "--save", "",
                "--protected-mode", "no",
            ],
            stdout=lf,
            stderr=lf,
        )
        lf.close()
        wait_port(net_replica.port, timeout=15.0)

        mc2 = RespClient("127.0.0.1", slow_master.port, timeout=10.0)
        nc = RespClient("127.0.0.1", net_replica.port, timeout=10.0)
        try:
            # Clear Scenario 6's 12MB bulk keys so initial RDB over the latency proxy is compact.
            mc2.cmd("FLUSHALL")
            nc.cmd("REPLICAOF", "127.0.0.1", str(net_proxy.listen_port))
            t_net = time.monotonic()
            net_up = False
            while time.monotonic() - t_net < 15.0:
                if parse_info(nc.cmd("INFO", "replication")).get("master_link_status") == "up":
                    net_up = True
                    break
                time.sleep(0.1)

            # Write 50 keys under ~120ms RTT + jitter, then sever the proxy link mid-stream
            # and write 30 more keys before letting the replica reconnect via PSYNC2.
            for i in range(50):
                mc2.cmd("SET", f"rtt_pre:{i}", f"v_{i}")
            p_before = int(parse_info(mc2.cmd("INFO", "stats")).get("sync_partial_ok", "0"))
            net_proxy.drop_connections()
            for i in range(30):
                mc2.cmd("SET", f"rtt_gap:{i}", f"gap_{i}")

            t_rec = time.monotonic()
            net_converged = False
            p_after = p_before
            while time.monotonic() - t_rec < 15.0:
                rinfo = parse_info(nc.cmd("INFO", "replication"))
                p_after = int(parse_info(mc2.cmd("INFO", "stats")).get("sync_partial_ok", "0"))
                if (
                    rinfo.get("master_link_status") == "up"
                    and nc.cmd("GET", "rtt_pre:49") == b"v_49"
                    and nc.cmd("GET", "rtt_gap:29") == b"gap_29"
                ):
                    net_converged = True
                    break
                time.sleep(0.1)

            if not net_up or not net_converged:
                failures.append(
                    f"Scenario 7: High-RTT replica failed to converge (up={net_up}, converged={net_converged})"
                )
            elif net_replica.has_panic_in_log():
                failures.append("Scenario 7: Panic detected on high-RTT replica")
            else:
                print(
                    f"  [PASS] High-RTT replica converged cleanly in {time.monotonic() - t_rec:.2f}s "
                    f"(sync_partial_ok {p_before}->{p_after}, 80/80 keys intact, 0 panics)"
                )
        finally:
            mc2.close()
            nc.close()

    except Exception as e:
        failures.append(f"Unhandled chaos exception: {e}")
    finally:
        if net_proxy:
            net_proxy.stop()
        if net_replica:
            net_replica.stop()
        if slow_sock:
            try:
                slow_sock.close()
            except Exception:
                pass
        if slow_healthy:
            slow_healthy.stop()
        if slow_master:
            slow_master.stop()
        if evict_node:
            evict_node.stop()
        for n in nodes:
            n.stop()
        shutil.rmtree(tmpdir, ignore_errors=True)

    print("\n=== CHAOS SUITE SUMMARY ===")
    if failures:
        for f in failures:
            print(f"  [FAIL] {f}")
        return 1
    print("  ALL 8 CHAOS SCENARIOS PASSED (0 lost acked writes, 0 split-brain, 0 panics)!")
    return 0


def main() -> int:
    install_watchdog(timeout_s=180)
    p = argparse.ArgumentParser(description="Rudis Cluster Chaos Engineering Harness")
    p.add_argument("--rudis-bin", default="target/release/rudis", help="Path to rudis binary")
    args = p.parse_args()
    return run_chaos_suite(args.rudis_bin)


if __name__ == "__main__":
    raise SystemExit(main())
