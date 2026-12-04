> **Language:** **English** | [中文](zh-CN/04-cluster-ha-and-atomic-slot-migration.md)

# Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration

*Part 4 of [How Rudis Works Internally](README.md).*

Running a 1-master + 2-replica HA group with Redis or Valkey forces an operational tax: either run
**3 extra Redis Sentinel daemons** (6 processes, two config surfaces, two failure domains) or run a
**6-node Cluster** (3 masters + 3 replicas, because Redis Cluster only counts masters as voters).

Rudis supports full sharded Redis Cluster (including Redis 8.4's Atomic Slot Migration), **and** it
solves 1M+2R HA natively inside the 3 Rudis nodes with zero extra daemons. This post dives into
the exact quorum math, split-brain fencing, `+switch-master` event delivery, and stepped CoW slot
migration inside `src/cluster.rs`.

---

## 1. Zero-Sentinel 1M+2R HA: Quorum Math & Split-Brain Fencing (`src/cluster.rs`)

With `--cluster-enabled yes` and `--cluster-replica-votes yes`, a 3-node group (1 master holding
slots `0..16383` + 2 replicas) governs itself:

### Voter Activation Rule (`ClusterHub::replicas_vote`, `src/cluster.rs:4385`)
```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```
- **When `< 3` masters serve slots** (i.e. 1M+2R or 2M+2R): every node — master and replicas alike
  — is a voter (`failure_quorum = voters / 2 + 1 = 3 / 2 + 1 = 2`).
- **When `>= 3` masters serve slots** (a standard sharded Cluster): `replicas_vote` automatically
  turns off and Rudis follows standard Redis Cluster master-only voting!

### Step-by-Step Failover State Machine
1. **Failure detection (`note_unreachable`, `src/cluster.rs:4705`):** When `now - node.pong_recv >
   cluster_node_timeout`, each surviving replica marks the dead master `PFAIL` and gossips that
   report. Once `pfail_reports + me >= 2` (both surviving replicas agree), the master transitions to
   `FAIL` and `FAIL <id>` is broadcast.
2. **Offset-ranked election:** Each surviving replica bumps `current_epoch`, broadcasts
   `FAILOVER_AUTH_REQUEST`, and voters grant their vote for that epoch only once and only to a
   candidate holding at least as much replication data. The winner stops its old sync link, calls
   `repl.make_master()`, inherits slots `0..16383`, queues a `+switch-master` event, and broadcasts
   `FAILOVER_ANNOUNCE <my_id> <epoch> 0-16383`.
3. **Minority-partition fencing (`update_cluster_state`, `src/cluster.rs:4746`):** If the old
   master is network-partitioned rather than crashed, it sees `reachable_voters < size / 2 + 1`
   (1 < 2), immediately sets `cluster_down = true` (`CLUSTERDOWN`), stops accepting writes, and
   flips HTTP `/readyz/master` from `200` to `503`. When connectivity returns, it stays fenced for
   `rejoin_delay = node_timeout.clamp(500, 5000)` ms so it learns of the higher-epoch master and
   demotes itself into a replica (`take_follow()`).

### Built-in Sentinel Discovery + `+switch-master` Pub/Sub
- `ClusterHub::handle_sentinel` serves `GET-MASTER-ADDR-BY-NAME`, `MASTERS`, `MASTER`,
  `REPLICAS`/`SLAVES`, `SENTINELS`, `CKQUORUM`, and `MYID` directly from live gossip state (with
  RESP3 `%N` map encoding when `CURRENT_CLIENT_RESP3` is set).
- Shard 0 runs a 100 ms background task (`src/server.rs:2937`) that drains
  `hub.take_switch_master_events()` and publishes `mymaster <old_ip> <old_port> <new_ip> <new_port>`
  to `+switch-master` so Sentinel SDKs switch immediately without waiting for their poll interval.

### Measured Chaos RTO (`scripts/soak_ha.py`, `cluster-node-timeout 2000`)

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 2. Stepped Copy-on-Write Atomic Slot Migration (ASM)

Redis 8.4 introduced `CLUSTER MIGRATION IMPORT/CANCEL/STATUS` to migrate slot ranges atomically via
snapshot + incremental stream + brief write-pause handoff.

Because Rudis doesn't `fork()`, our first ASM prototype serialized the entire slot range in one
shot — stalling `PING` on the source shard for **2.4 seconds** on 100k × 1 KB keys (~5 s/GB).
We rewrote ASM to reuse our stepped CoW snapshot engine:
- Each shard dumps migrating slots in ~1 ms steps interleaved with normal client traffic.
- Backpressure caps in-flight snapshot data at **64 MiB** ahead of the destination.
- Writes to not-yet-dumped keys emit their pre-image first, while live writes stream in order to
  the destination's sync buffer.
- Slowest `PING` during 100k × 1 KB migration dropped from **2.4 s to <0.5 s** (even in debug
  builds), with zero lost or duplicated `INCR`s.

---

## 3. Three Production Bugs Caught by Real SDKs & `kind`

1. **`redis-py 8.1` RESP3 Sentinel Crash (`a0dc8f8`):** `redis-py 8` defaults to RESP3 and expects
   `SENTINEL MASTERS`/`REPLICAS` entries as RESP3 `%N` maps, not RESP2 `*2N` flat arrays. Checking
   `CURRENT_CLIENT_RESP3` in `write_kv_map` fixed all RESP3 Sentinel SDKs immediately.
2. **`nodes.conf` Power-Loss Durability (`src/cluster.rs:997`):** Writing `nodes.conf` with
   `fs::write` + `fs::rename` without `file.sync_all()` + parent-directory `fsync` risks a 0-byte
   `nodes.conf` on ext4/xfs power loss (losing `currentEpoch` and slot ownership). Fixed to match
   `aof.rs`'s full `sync_all` + rename + dir `sync_all` sequence.
3. **Docker `-p 9121:9121` Probe Failure (`8fa36c5`):** Adding live `docker run` + `kind`
   `helm install` smoke tests to `release.yml` immediately caught `Dockerfile:67` binding
   `--metrics-bind 127.0.0.1` instead of `0.0.0.0` (causing `curl` exit 56 from outside the
   container). Fixing it to `0.0.0.0` turned both Docker and Kubernetes `kind` probes green.

---

*Next up: [Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads](05-nvme-tiering-and-ai-workloads.md).*
