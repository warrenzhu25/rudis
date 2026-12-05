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
series, we first build up Redis Cluster's core primitives from scratch — 16,384 hash slots, the
gossip protocol, failover voting, and `MOVED`/`ASK` redirections — so the rest of the architecture
clicks effortlessly. Then we trace a `SIGKILL` master failover millisecond by millisecond inside
`src/cluster.rs`, walk through how minority-partition `CLUSTERDOWN` fencing prevents split-brain
writes, examine why naive slot migration drops writes or stalls clients and how stepped
copy-on-write snapshots cut Atomic Slot Migration `PING` stalls from **2.4 s to <0.5 s**, and share
three real production bugs caught by `redis-py 8` and live `kind` Kubernetes testing.

---

## Redis Cluster From First Principles

Before diving into Rudis's internals, it helps to have a crisp mental model of the four moving
parts that make Redis Cluster work without any external coordinator like ZooKeeper or etcd.

### 1. 16,384 Hash Slots and Hash Tags
Instead of hashing keys directly to node IP addresses (which breaks whenever you add or remove a
node), Redis Cluster introduces an indirection layer of exactly **16,384 logical hash slots**
(`0..16383`). Every key maps deterministically to one slot via:

```text
slot = CRC16(key) mod 16384
```

If a key contains curly braces — for example `user:{42}:profile` and `user:{42}:cart` — only the
substring inside the first `{...}` (`42`) is hashed. These **hash tags** guarantee that related
keys land in the exact same slot so multi-key commands (`MGET`, `MSET`, `MULTI/EXEC`, Lua scripts)
can execute atomically on a single node. Each master owns a subset of the 16,384 slots; together,
the masters cover all 16,384 slots.

### 2. The Gossip Protocol (`PING` / `PONG`, `PFAIL` → `FAIL`)
Every node opens a second TCP port called the **cluster bus** (`client_port + 10000`) and
periodically exchanges binary `PING`/`PONG` heartbeats with peers. Each heartbeat carries a small
gossip section summarizing what that node believes about a few other nodes' health, roles, and
epochs.

Failure detection uses a two-stage quorum so a single flaky network link cannot trigger a false
failover:
- **`PFAIL` (Probable Fail — subjective):** If node A has not received a `PONG` from node B for
  longer than `cluster-node-timeout`, node A marks B as `PFAIL` locally and gossips that opinion.
- **`FAIL` (Confirmed Fail — objective):** Once a **majority of voting nodes** agree that B is
  `PFAIL`, B is promoted to `FAIL` and a `FAIL` packet is broadcast cluster-wide, authorizing B's
  replicas to run a failover election.

### 3. Epochs and Failover Voting
Cluster topology changes are ordered by monotonically increasing logical clocks called **epochs**:
`currentEpoch` (the highest epoch a node has seen anywhere in the cluster) and `configEpoch` (the
epoch at which a master claimed its current slots). When a master enters `FAIL`, its replicas
increment `currentEpoch` and broadcast `FAILOVER_AUTH_REQUEST`. Voters cast at most one vote per
epoch, preferring the replica with the highest replication offset. The winner bumps its
`configEpoch`, claims the dead master's slots, and broadcasts its new ownership.

### 4. Client Redirections: `MOVED` vs. `ASK`
Cluster-aware clients cache a local copy of the 16,384-slot map so they can route requests directly
to the right master in a single hop. When topology changes, servers steer clients with two distinct
redirect errors:

```text
  Client ──► GET user:42 (slot 1042) ──► Node A (doesn't own slot 1042)
     ▲                                        │
     │  -MOVED 1042 10.0.0.2:6379             │  (Permanent: Node B owns slot 1042;
     └────────────────────────────────────────┘   client updates its local slot table)

  Client ──► GET user:42 (slot 1042) ──► Node A (slot 1042 migrating to Node B, key already moved)
     ▲                                        │
     │  -ASK 1042 10.0.0.2:6379               │  (Temporary: client sends ASKING + GET to Node B
     └────────────────────────────────────────┘   once, without overwriting its slot table yet)
```

Notice the difference: **`MOVED`** means "my slot table is authoritative and this slot belongs to
Node B permanently — update your cache." **`ASK`** means "this slot is *mid-migration* right now;
ask Node B for *this one command* (prefixed with `ASKING`), but keep routing future commands to
Node A until the migration finishes."

---

## Zero-Sentinel 1M+2R High Availability (`src/cluster.rs`)

Now you can immediately see why standard Redis Cluster forces you to deploy at least **6 nodes**
(3 masters + 3 replicas): in standard Redis Cluster, **only slot-holding masters can vote**. If you
have 1 master and 2 replicas, there is only 1 voter (`1` master), and when that master dies,
0 voters remain — so the two surviving replicas can never reach quorum to elect a new master! That
is why teams running a single shard had to bolt on 3 separate Redis Sentinel processes.

Rudis eliminates the Sentinel daemon tax cleanly. Start three Rudis nodes with
`--cluster-enabled yes --cluster-replica-votes yes`, assign slots `0..16383` to node 0, and point
nodes 1 and 2 at node 0 with `CLUSTER REPLICATE` (or run `scripts/setup_ha.sh`). No Sentinel
process is running anywhere — yet the three nodes form a self-healing, Sentinel-API-compatible HA
group.

The entire mechanism hinges on one tiny predicate (`ClusterHub::replicas_vote`,
`src/cluster.rs:4385`):

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

When `cluster-replica-votes` is enabled **and fewer than 3 masters serve slots** (such as 1M+2R),
every node in the group — master and replicas alike — becomes a voter, giving a majority quorum of
`3 / 2 + 1 = 2`. Better yet, the moment your workload grows and you scale out to a standard 3+
master sharded cluster, `masters_serving` reaches 3, `replicas_vote` automatically switches off,
and Rudis follows standard Redis Cluster master-only voting with zero configuration changes!

### Millisecond-by-Millisecond: What Happens When `n0` Takes a `SIGKILL`

Let's follow an actual failover from our chaos test (`scripts/soak_ha.py`, with
`cluster-node-timeout 2000` and continuous `WAIT 1` committed writes):

```text
  t=0.00s        t≈2.00s            t≈2.50–3.20s          t≈3.29s              t≈3.38s
  ───────        ───────            ────────────          ───────              ───────
  n0 SIGKILL     n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 publishes
  TCP repl cut   pfail+me >= 2 ──►  offset-ranked vote    claims 0..16383      +switch-master
  PONG stops     FAIL <n0_id>       n1 wins (votes >= 2)  /readyz/master=200   Sentinel SDKs cut over
```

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

A `SIGKILL` is actually the easy failure mode; a **network partition** that isolates `n0` while
keeping its process alive is how databases silently lose committed writes. If `n0` kept accepting
writes on the minority side of a network split while `n1` got elected on the majority side, the two
sides would diverge, and `n0`'s writes would vanish when it later rejoined as a replica.

Rudis enforces Redis's minority rule (`src/cluster.rs:4746`): whenever a slot-serving master sees
`reachable_voters < total_voters / 2 + 1` (for 1M+2R, `1 < 2`), it immediately sets
`cluster_down = true`. From that moment on, `n0` rejects all data writes with `-CLUSTERDOWN` and
flips `/readyz/master` to `503` so Kubernetes services and load balancers immediately stop routing
traffic to it. Even when the partition heals, `n0` stays fenced for
`rejoin_delay = node_timeout.clamp(500, 5000)` ms so it has time to hear `n1`'s higher epoch over
gossip and demote itself cleanly before accepting any command.

Here is an actual 3-round chaos run from `scripts/soak_ha.py`:

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## Why Naive Slot Migration Hurts — And Stepped CoW Atomic Slot Migration (ASM)

Moving hash slots from one shard to another while serving live traffic is one of the trickiest
operations in any distributed database.

In classic Redis Cluster, resharding worked **one key at a time** via `CLUSTER SETSLOT MIGRATING` /
`IMPORTING` + `MIGRATE`. That legacy approach has three well-known pain points:
1. **Per-key round trips and blocking:** Each `MIGRATE` serializes a key, sends it synchronously
   over TCP, waits for the destination's `OK`, and deletes it locally — blocking the event loop on
   large keys and taking minutes for millions of keys.
2. **Broken multi-key commands:** While half of a slot's keys live on Node A and the other half
   live on Node B, any multi-key command (`MGET`, `MULTI/EXEC`, Lua) touching keys on both sides
   fails with `-TRYAGAIN` until the migration finishes.
3. **`ASK` redirect storms:** Clients bounce back and forth with `-ASK` errors for every key that
   has already moved.

To fix this, **Redis 8.4 introduced Atomic Slot Migration (ASM)** (`CLUSTER MIGRATION
IMPORT/CANCEL/STATUS`). Instead of moving keys one by one, ASM moves entire slot ranges as a single
atomic unit: the source node sends a point-in-time snapshot of the migrating slots, streams
incremental writes while the destination imports, briefly pauses writes at the very end for
handoff, and flips slot ownership cleanly — so clients never see a half-migrated slot.

### Making ASM Non-Blocking Without `fork()`

Because Rudis doesn't `fork()`, our very first ASM implementation serialized every key in the
migrating slot range in one synchronous pass. It was 100% atomic, and on small tests it looked
great. Then we ran a realistic benchmark: **100,000 × 1 KB keys**. That synchronous pass stalled
`PING` on the source shard for **2.4 seconds** (~5 seconds per GB of migrated keys) — completely
unacceptable for live production resharding.

The fix was to rewrite ASM to reuse the exact same **stepped userspace copy-on-write snapshot
engine** (`AofImage`) from Part 3:

```text
  Source Node (N Shards)                                  Destination Node
  ──────────────────────                                  ────────────────
  1. Stepped CoW Snapshot (~1 ms slices per shard,
     interleaved with normal client commands) ─────────►  Bulk RESTORE stream
     [64 MiB backpressure cap prevents source OOM]
  2. Live write to not-yet-dumped key:
     dump pre-image first + append write to delta buf ──► Ordered delta stream
  3. Brief write pause at tail ─────────────────────────► Atomic slot handoff
                                                          (0 torn multi-key ops!)
```

- **~1 ms cooperative steps:** Each shard walks its migrating slots in ~1 ms slices interleaved
  with normal client commands, so regular `GET`/`SET`/`PING` traffic keeps flowing smoothly.
- **64 MiB backpressure cap:** The snapshot pipeline never buffers more than **64 MiB** ahead of
  what the destination has actually consumed, so a slow or network-constrained destination can
  never OOM the source node.
- **Exact-once live writes:** Any client write to a not-yet-dumped key dumps its pre-image into the
  snapshot stream first, while the new write streams in order into the destination's sync buffer.
  At the very end, once the delta buffer is nearly empty, Rudis briefly pauses writes for the
  migrating slots, drains the last few bytes, and flips ownership atomically across all shards.

On the exact same 100k × 1 KB migration benchmark, the source's slowest `PING` dropped from **2.4
seconds to under 0.5 seconds** (even in a debug build!), while concurrent `INCR`s landed exactly
once with zero loss or duplication.

---

## Three Production Bugs Caught by Real SDKs & `kind`

Testing high availability with unit tests alone is never enough — unit tests only validate the
assumptions *you* wrote into them. Three real production bugs only surfaced when we pointed
external client SDKs, power-loss durability audits, and live Kubernetes clusters at Rudis:

### Bug 1: `redis-py 8.1` RESP3 Sentinel Crash (`a0dc8f8`)

Rudis implements Redis Sentinel's discovery commands (`SENTINEL MASTERS`, `SENTINEL REPLICAS`,
`SENTINEL GET-MASTER-ADDR-BY-NAME`) natively inside the server so existing Sentinel clients work
out of the box with zero separate Sentinel daemons.

On the very first run of our 7-SDK compatibility matrix's Sentinel scenario, however, `redis-py
8.1` crashed immediately with `AttributeError: 'list' object has no attribute 'items'`. Why?
Unlike older RESP2 clients, `redis-py 8` negotiates **RESP3** (`HELLO 3`) by default and expects
each Sentinel metadata record to arrive as a RESP3 `%N` map — whereas Rudis's handler always
emitted RESP2 `*2N` flat arrays regardless of the connection's negotiated protocol version.

Checking `CURRENT_CLIENT_RESP3` inside `write_kv_map` — emitting RESP3 `%N` maps on RESP3
connections and `*2N` arrays on RESP2 connections — was a 6-line fix. Immediately afterward,
`redis-py 8.1` and every other RESP3/RESP2 Sentinel client passed all 13 scenarios in our
compatibility matrix cleanly.

### Bug 2: `nodes.conf` Power-Loss 0-Byte Truncation Risk (`src/cluster.rs:997`)

In both Redis Cluster and Rudis HA, `nodes.conf` stores the node's durable cluster identity:
`currentEpoch`, `configEpoch`, node IDs, replica relationships, and owned slot bitmaps. Losing
`nodes.conf` across a reboot causes a node to rejoin with epoch 0 and forgotten topology — a
classic recipe for cluster confusion.

During our pre-launch durability audit, we noticed `nodes.conf` was written via
`std::fs::write(&tmp)` followed immediately by `std::fs::rename(&tmp, &path)` — without calling
`file.sync_all()` on the temporary file or `fsync`ing the parent directory. On `ext4` and `xfs`
with delayed allocation, a sudden power cut right after `rename` can persist the directory entry
before the file's data blocks hit disk, leaving a **0-byte `nodes.conf`** after reboot.

We replaced the plain write with `aof.rs`'s crash-safe pattern: write temp file →
`file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`. Cluster topology state now carries the
exact same power-loss crash-consistency guarantee as RDB and AOF persistence.

### Bug 3: Docker `-p 9121:9121` Health Probe Rejection (`8fa36c5`)

Rudis exposes `/healthz`, `/readyz`, `/readyz/master`, and Prometheus `/metrics` on port `9121` so
Docker and Kubernetes can probe liveness and route client traffic exclusively to the active master.

The very first time our release pipeline ran a live `docker run -p 6379:6379 -p 9121:9121` smoke
test (`smoke-e2e` in `.github/workflows/release.yml`), `curl http://127.0.0.1:9121/healthz` failed
immediately with exit code 56 (*Connection reset by peer*). Inside the container, `Dockerfile:67`'s
default `CMD` had `--metrics-bind 127.0.0.1` instead of `0.0.0.0`, causing the container's HTTP
listener to reject every host-forwarded connection!

Changing `Dockerfile:67`'s default `--metrics-bind` from `127.0.0.1` to `0.0.0.0` fixed it on the
spot. Both the live `docker run` check and our 3-Pod `kind` Kubernetes `mode=ha`
`kubectl delete pod --grace-period=0 --force` failover smoke test passed end-to-end before a single
external user ever pulled `v0.1.0`.

---

## Takeaways

High availability doesn't have to require a separate Sentinel fleet. By letting replicas vote when
fewer than 3 masters serve slots, speaking the Sentinel discovery protocol natively (over both
RESP2 and RESP3), and exposing role-aware `/readyz/master` HTTP probes, a 3-node Rudis deployment
gives you ~3.4 s automatic failover with zero extra processes and zero lost `WAIT 1` writes. And
when you do scale out to a multi-shard cluster, reusing our stepped userspace CoW snapshot engine
makes Redis 8.4 Atomic Slot Migration smooth and non-blocking without a single `fork()`.

In [Part 5](05-nvme-tiering-and-ai-workloads.md), we go beyond RAM: the economics of DRAM vs. NVMe
SSDs, how Rudis spills cold values to NVMe over `io_uring` without 4 KiB write amplification or RAM
thrashing, how it serves 1–4 MiB vLLM KV-cache blocks at 5.26 GB/s, and how RediSearch BM25 and
multi-shard HNSW vector search deliver 0.71 ms p50 semantic caching.
