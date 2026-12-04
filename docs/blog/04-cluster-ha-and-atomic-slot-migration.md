> **Language:** **English** | [中文](zh-CN/04-cluster-ha-and-atomic-slot-migration.md)

# Part 4: Built-in Sentinel HA, Redis Cluster, and Atomic Slot Migration

*Part 4 of [How Rudis Works Internally](README.md).*

Running a single master + 2 replicas in production with Redis/Valkey historically forces an awkward
choice: either deploy **3 extra Redis Sentinel daemons** (6 processes total, separate config,
separate monitoring) or run a **3-master + 3-replica Cluster** (6 nodes minimum, because Redis
Cluster only lets masters vote).

Rudis supports full sharded Redis Cluster (including Redis 8.4's Atomic Slot Migration), **and** it
solves the 1-master + 2-replica HA problem with **zero extra processes**.

---

## 1. Zero-Sentinel 1M+2R High Availability

With two flags — `cluster-enabled yes` and `cluster-replica-votes yes` — a 3-node Rudis group
(1 master holding slots `0..16383` + 2 replicas) elects its own new master automatically:

- **Built-in quorum (`cluster-replica-votes yes`):** While fewer than 3 masters serve slots, every
  node (master + replicas) participates in `PFAIL` → `FAIL` quorum and election voting. When the
  master dies, the 2 surviving replicas form a 2/3 majority and promote the replica with the
  highest replication offset.
- **Built-in Sentinel Discovery API (`1cbf89e`):** Rudis answers standard Sentinel commands
  (`SENTINEL GET-MASTER-ADDR-BY-NAME`, `MASTERS`, `MASTER`, `REPLICAS`/`SLAVES`, `SENTINELS`,
  `CKQUORUM`, `MYID`) directly from live `ClusterHub` state and publishes `+switch-master` on
  Pub/Sub when failover completes. Existing Sentinel SDKs (`redis-py`, `go-redis`, `ioredis`) work
  out of the box with no Sentinel daemon.
- **Role-aware Kubernetes/LB HTTP probes (`872c918`):** `--metrics-port 9121` serves
  `/readyz/master` (200 only when master and not fenced `CLUSTERDOWN`, else 503) and
  `/readyz/replica` (200 only when synced replica, else 503), so any TCP load balancer or
  Kubernetes Service routes writes straight to the active master.

### Measured Chaos RTO (`scripts/soak_ha.py`)

Under continuous `WAIT 1` committed writes with `cluster-node-timeout 2000`, repeatedly
`SIGKILL`ing the active master produces:

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 2. Full Redis Cluster & Stepped Atomic Slot Migration (ASM)

For multi-shard clusters, Rudis implements Redis Cluster gossip, `CLUSTER SLOTS` / `SHARDS`,
`MOVED` / `ASK` redirects, live resharding, and Redis 8.4's `CLUSTER MIGRATION IMPORT/CANCEL/STATUS`.

Because Rudis doesn't `fork()`, our first ASM implementation serialized all keys of the migrating
slot range in one shot — stalling `PING` on the source shard for **2.4 seconds** on 100k × 1 KB
keys (~5 s/GB). We rewrote ASM to build its point-in-time snapshot **step by step** (~1 ms steps
interleaved with normal client work, at most 64 MB ahead of the destination, dumping pre-images on
write): slowest `PING` during a 100k-key migration dropped from **2.4 s to <0.5 s** even in debug
builds, with zero lost or duplicated `INCR`s.

---

## 3. Production Bugs Caught by Real SDKs & `kind`

1. **`redis-py 8.1` RESP3 Sentinel Crash (`a0dc8f8`):** `redis-py 8` defaults to RESP3 and expects
   `SENTINEL MASTERS`/`REPLICAS` entries as RESP3 `%N` maps, not RESP2 `*2N` flat arrays. Our
   handler was emitting RESP2 arrays regardless of protocol version; checking
   `CURRENT_CLIENT_RESP3` in `write_kv_map` fixed all RESP3 Sentinel SDKs immediately.
2. **`nodes.conf` Power-Loss Durability (`src/cluster.rs`):** Writing `nodes.conf` via
   `fs::write` + `fs::rename` without `file.sync_all()` and parent-directory `fsync` risks a
   0-byte `nodes.conf` on ext4/xfs power loss (losing `currentEpoch` and slot ownership). Fixed to
   match `aof.rs`'s full `sync_all` + rename + parent-dir `fsync` protocol.
3. **Docker `-p 9121:9121` Connection Reset (`8fa36c5`):** When we added a real `docker run` +
   `kind` Kubernetes `helm install` smoke test to `release.yml`, `curl http://127.0.0.1:9121/healthz`
   failed with exit code 56. `Dockerfile`'s default `CMD` had `--metrics-bind 127.0.0.1`, blocking
   external container traffic! Switching to `--metrics-bind 0.0.0.0` made both `docker run` and
   Kubernetes `kind` probes pass on the next run.

---

*Next up: [Part 5: Beyond RAM — NVMe Tiered Storage, HNSW Vector Search, and AI / vLLM Workloads](05-nvme-tiering-and-ai-workloads.md).*
