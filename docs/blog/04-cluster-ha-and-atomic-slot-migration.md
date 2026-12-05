> **Language:** **English** | [中文](zh-CN/04-cluster-ha-and-atomic-slot-migration.md)

# Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration

*Part 4 of [How Rudis Works Internally](README.md).*

If you want a single master with two replicas in production on Redis or Valkey, you immediately
run into an operational tax that every SRE knows by heart. You either deploy **three separate
Redis Sentinel daemons** alongside your three data nodes — doubling your process count, adding a
second configuration language, a second monitoring surface, and a second set of TLS certificates to
rotate — or you deploy a **6-node Redis Cluster** (3 masters + 3 replicas), because Redis Cluster
only lets slot-holding masters vote in failover elections.

Rudis supports full sharded Redis Cluster (including Redis 8.4's Atomic Slot Migration), **and** it
eliminates the Sentinel daemon tax for 1-master + 2-replica deployments. In this fourth part of the
series, we trace a `SIGKILL` master failover millisecond by millisecond inside `src/cluster.rs`,
walk through how minority-partition `CLUSTERDOWN` fencing prevents split-brain writes, examine how
stepped copy-on-write snapshots cut Atomic Slot Migration `PING` stalls from **2.4 s to <0.5 s**,
and share three real production bugs caught by `redis-py 8` and live `kind` Kubernetes testing.

---

## Zero-Sentinel 1M+2R High Availability (`src/cluster.rs`)

Start three Rudis nodes with `--cluster-enabled yes --cluster-replica-votes yes`, assign slots
`0..16383` to node 0, and point nodes 1 and 2 at node 0 with `CLUSTER REPLICATE` (or run
`scripts/setup_ha.sh`). No Sentinel process is running anywhere — yet the three nodes form a
self-healing, Sentinel-API-compatible HA group.

The entire mechanism hinges on one tiny predicate (`ClusterHub::replicas_vote`, `src/cluster.rs:4385`):

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

When `cluster-replica-votes` is enabled **and fewer than 3 masters serve slots** (such as 1M+2R),
every node in the group — master and replicas alike — becomes a voter, giving a majority quorum of
`3 / 2 + 1 = 2`. The moment you scale out to a standard 3+ master sharded cluster, `masters_serving`
reaches 3, `replicas_vote` automatically switches off, and Rudis follows standard Redis Cluster
master-only voting with zero configuration changes!

### Millisecond-by-Millisecond: What Happens When `n0` Takes a `SIGKILL`

Let's follow an actual failover from our chaos test (`scripts/soak_ha.py`, with
`cluster-node-timeout 2000` and continuous `WAIT 1` committed writes):

1. **`t = 0.00 s` — Master killed.** `n0` dies instantly with `SIGKILL`. Both `n1` and `n2` lose
   their replication TCP link to `n0` and begin retrying `CONNECT`, while their cluster bus gossip
   loops stop receiving `PONG`s from `n0`.
2. **`t ≈ 2.00 s` — `PFAIL` → `FAIL` quorum (`note_unreachable`, `src/cluster.rs:4705`).** Once
   `now - node.pong_recv > cluster_node_timeout`, both `n1` and `n2` mark `n0` as `PFAIL` and
   gossip that status to each other. As soon as `pfail_reports + me >= 2` (both surviving voters
   agree), `n0` transitions to `FAIL` and `FAIL <n0_id>` is broadcast.
3. **`t ≈ 2.50–3.20 s` — Offset-ranked election.** Each surviving replica increments
   `current_epoch` and broadcasts `FAILOVER_AUTH_REQUEST` carrying its replication offset. Voters
   grant at most one vote per epoch, and only to a candidate whose replication offset is at least
   as high as their own. With `n1` and `n2` voting, the most up-to-date replica wins `votes >= 2`.
4. **`t ≈ 3.29 s` — Atomic promotion & broadcast.** The winning replica (`n1`) terminates its dead
   replication worker, calls `repl.make_master()`, updates its role to `"master"`, inherits slots
   `0..16383`, queues a Sentinel `+switch-master` event, and broadcasts
   `FAILOVER_ANNOUNCE <n1_id> <epoch> 0-16383`. Simultaneously, `/readyz/master` on `n1` flips from
   HTTP `503` to `200`, and `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` returns `n1` on every
   surviving node.
5. **`t ≈ 3.38 s` — `+switch-master` Pub/Sub delivery.** A 100 ms background loop on Shard 0
   (`src/server.rs:2937`) drains `hub.take_switch_master_events()` and publishes
   `mymaster <old_ip> <old_port> <new_ip> <new_port>` on channel `+switch-master`. Sentinel SDKs
   subscribed to that channel switch immediately without waiting for their polling timer.
6. **Old master returns (`rejoin = 0.16–0.53 s`).** When `n0` restarts (or reconnects after a
   network partition), it sees `n1`'s higher `config_epoch` owning `0..16383`, automatically
   demotes itself via `take_follow()`, starts replicating from `n1`, and flips `/readyz/replica` to
   `200`.

### What About Split-Brain? Minority Partition Fencing (`update_cluster_state`)
A `SIGKILL` is the easy failure mode; a **network partition** that isolates `n0` while keeping it
alive is how databases lose writes. Rudis enforces Redis's minority rule (`src/cluster.rs:4746`):
whenever a slot-serving master sees `reachable_voters < total_voters / 2 + 1` (for 1M+2R, `1 < 2`),
it immediately sets `cluster_down = true`. From that moment on, `n0` rejects all data writes with
`-CLUSTERDOWN` and flips `/readyz/master` to `503` so load balancers stop routing traffic to it.
When the partition heals, `n0` stays fenced for `rejoin_delay = node_timeout.clamp(500, 5000)` ms
so it has time to hear `n1`'s higher epoch and demote itself before accepting any command.

Here is an actual 3-round chaos run from `scripts/soak_ha.py`:

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## Stepped Copy-on-Write Atomic Slot Migration (ASM)

For multi-shard Redis Cluster, Redis 8.4 introduced `CLUSTER MIGRATION IMPORT/CANCEL/STATUS` to
move entire slot ranges atomically: the source sends a point-in-time snapshot of the slots,
streams incremental writes while the destination imports, briefly pauses writes for handoff, and
flips slot ownership cleanly.

Because Rudis doesn't `fork()`, our first ASM implementation serialized every key in the migrating
slot range in one synchronous pass. On 100,000 × 1 KB keys, that stalled `PING` on the source shard
for **2.4 seconds** (~5 seconds per GB of migrated keys) — completely unacceptable for live
resharding.

We rewrote ASM to reuse the same stepped userspace copy-on-write snapshot engine from Part 3:
- Each shard walks its migrating slots in **~1 ms steps** interleaved with normal client commands.
- Backpressure caps the snapshot buffer at **64 MiB** ahead of what the destination has consumed,
  so a slow destination can never OOM the source.
- Any client write to a not-yet-dumped key dumps its pre-image first, while the new write streams
  in order to the destination's sync buffer.

On the same 100k × 1 KB migration benchmark, the source's slowest `PING` dropped from **2.4 seconds
to under 0.5 seconds** (even in a debug build!), while concurrent `INCR`s landed exactly once with
zero loss or duplication.

---

## Three Production Bugs Caught by Real SDKs & `kind`

Testing HA with unit tests alone is never enough. Three real production bugs only surfaced when we
pointed external client SDKs, power-loss audits, and live Kubernetes clusters at Rudis:

### Bug 1: `redis-py 8.1` RESP3 Sentinel Crash (`a0dc8f8`)

- **Background:** Rudis implements Redis Sentinel's discovery commands (`SENTINEL MASTERS`,
  `SENTINEL REPLICAS`, `SENTINEL GET-MASTER-ADDR-BY-NAME`) natively inside the server so existing
  Sentinel clients work without separate Sentinel daemons.
- **Problem:** On the very first run of our 7-SDK compatibility matrix's Sentinel scenario,
  `redis-py 8.1` crashed with `AttributeError: 'list' object has no attribute 'items'`. Unlike
  older RESP2 clients, `redis-py 8` negotiates RESP3 (`HELLO 3`) by default and expects each
  Sentinel metadata record as a RESP3 `%N` map — whereas Rudis's handler always emitted RESP2
  `*2N` flat arrays regardless of the connection's protocol version.
- **Fix:** Checked `CURRENT_CLIENT_RESP3` inside `write_kv_map` so Sentinel discovery replies emit
  RESP3 `%N` maps on RESP3 connections and `*2N` arrays on RESP2 connections (a 6-line fix).
- **Outcome:** `redis-py 8.1` and every other RESP3/RESP2 Sentinel client passed all 13 scenarios
  in our compatibility matrix cleanly.

### Bug 2: `nodes.conf` Power-Loss 0-Byte Truncation Risk (`src/cluster.rs:997`)

- **Background:** In Redis Cluster and Rudis HA, `nodes.conf` stores the node's durable cluster
  identity: `currentEpoch`, `configEpoch`, node IDs, replica relationships, and owned slot bitmaps.
  Losing `nodes.conf` on reboot causes a node to rejoin with epoch 0 and forgotten topology.
- **Problem:** During our pre-launch durability audit, we noticed `nodes.conf` was written via
  `std::fs::write(&tmp)` followed immediately by `std::fs::rename(&tmp, &path)` — without calling
  `file.sync_all()` on the temporary file or `fsync`ing the parent directory. On ext4/xfs with
  delayed allocation, a sudden power cut right after `rename` can leave a 0-byte `nodes.conf` on
  disk.
- **Fix:** Replaced the plain write with `aof.rs`'s crash-safe pattern: write temp file →
  `file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`.
- **Outcome:** Cluster topology state now has the exact same crash-consistency guarantee as RDB and
  AOF persistence.

### Bug 3: Docker `-p 9121:9121` Health Probe Rejection (`8fa36c5`)

- **Background:** Rudis exposes `/healthz`, `/readyz`, `/readyz/master`, and Prometheus `/metrics`
  on port `9121` so Docker and Kubernetes can route traffic to the active master.
- **Problem:** The very first time our release pipeline ran a live `docker run -p 6379:6379 -p
  9121:9121` smoke test (`smoke-e2e` in `.github/workflows/release.yml`), `curl
  http://127.0.0.1:9121/healthz` failed immediately with exit code 56 (*Connection reset by peer*).
  `Dockerfile:67`'s default `CMD` had `--metrics-bind 127.0.0.1` instead of `0.0.0.0`, causing the
  container's HTTP listener to reject every host-forwarded connection!
- **Fix:** Changed `Dockerfile:67`'s default `--metrics-bind` from `127.0.0.1` to `0.0.0.0`.
- **Outcome:** Both the live `docker run` check and our 3-Pod `kind` Kubernetes `mode=ha`
  `kubectl delete pod --grace-period=0 --force` failover smoke test passed end-to-end before a
  single external user ever pulled `v0.1.0`.

---

## Takeaways

High availability doesn't have to require a separate Sentinel fleet. By letting replicas vote when
fewer than 3 masters serve slots, speaking the Sentinel discovery protocol natively, and exposing
role-aware `/readyz/master` HTTP probes, a 3-node Rudis deployment gives you ~3.4 s automatic
failover with zero extra processes and zero lost `WAIT 1` writes.

In [Part 5](05-nvme-tiering-and-ai-workloads.md), we go beyond RAM: how Rudis spills cold values to
NVMe over `io_uring` without 4 KB write amplification or RAM thrashing, how it serves 1–4 MiB vLLM
KV-cache blocks at 5.26 GB/s, and how multi-shard HNSW semantic caching hits 0.71 ms p50 latency.
