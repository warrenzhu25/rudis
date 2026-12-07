# Migrating from Redis / Valkey to Rudis (Zero-Downtime Guide)

Rudis is wire-compatible with **RESP2 / RESP3** and implements the standard **Redis `PSYNC2` replication protocol** and **RDB v11** format. That means you can attach a Rudis node directly as a live replica of an existing Redis or Valkey primary, stream the full snapshot plus real-time incremental writes, verify data parity, and cut over traffic with **zero or sub-second downtime** — and keep a reverse-replication rollback path if anything unexpected happens.

---

## Pre-Migration Checklist

Before attaching Rudis to production traffic:

1. **Check command & semantics differences**: Review [docs/differences.md](differences.md) (especially if you use Lua scripts, modules, or cross-slot multi-key transactions).
2. **Start Rudis with hardware auto-configuration**: Rudis automatically probes physical cores, SMT siblings, NUMA topology, `/proc/interrupts` IRQ cores, cgroup limits, `somaxconn`, and `RLIMIT_NOFILE` at startup:
   ```bash
   rudis --port 6380 --dir /var/lib/rudis --save ""
   ```
   Verify the startup banner and hardware layout via:
   ```bash
   redis-cli -p 6380 AUTOTUNE STATUS
   ```
3. **Match authentication & TLS**:
   - If the source Redis/Valkey primary uses `requirepass` / ACLs, configure `masterauth` (and `masteruser` if using ACLs) on Rudis before running `REPLICAOF`:
     ```bash
     redis-cli -p 6380 CONFIG SET masterauth "<source-password>"
     ```
   - Set `requirepass` / ACL users on Rudis to match your application credentials before cutover.
4. **Match memory policy**: Check `CONFIG GET maxmemory-policy` on the source primary and mirror it on Rudis (`CONFIG SET maxmemory-policy <policy>`). Rudis auto-configures a safe `maxmemory` budget (`70%` / `80%` / `85%` of effective host/cgroup RAM), which you can override explicitly with `--maxmemory` if needed.
5. **Network & firewall**: Ensure Rudis can reach `<source-ip>:<source-port>` and that the source primary's `repl-backlog-size` is large enough to absorb the full sync duration without dropping the replica (e.g., `CONFIG SET repl-backlog-size 256mb` on busy primaries).

---

## Method 1: Standalone / Redis Sentinel — Live Migration via `REPLICAOF` (Recommended)

Because Rudis speaks native `PSYNC2`, it can act as a drop-in replica of Redis 6/7/8 or Valkey 7/8/9.

```text
  [Application] ──writes──► [Redis / Valkey Primary :6379]
                                      │
                          PSYNC2 (RDB + live stream)
                                      ▼
                              [Rudis Replica :6380]
```

### Step 1: Attach Rudis as a Live Replica

```bash
redis-cli -p 6380 REPLICAOF <redis-source-ip> 6379
```

Rudis initiates `PSYNC ? -1`, receives the full RDB snapshot (loading all shards in parallel), and seamlessly transitions to streaming live write commands.

### Step 2: Monitor Sync Progress & Verify Parity

Poll `INFO replication` on Rudis until the link is `up` and the replication offset matches the source:

```bash
redis-cli -p 6380 INFO replication
```

Look for:
- `role:slave`
- `master_link_status:up`
- `master_sync_in_progress:0`
- `slave_repl_offset` closely tracking the source's `master_repl_offset`

Verify key counts match:

```bash
redis-cli -h <redis-source-ip> -p 6379 DBSIZE
redis-cli -p 6380 DBSIZE
```

*(Optional)* Spot-check a sample of critical keys (`GET`, `HGETALL`, `TTL`, `TYPE`) on both nodes to confirm identical values and expirations.

### Step 3: Execute the Cutover

#### Option A: True Zero-Downtime Cutover via Redis Sentinel

If your clients discover primaries through **Redis Sentinel**:

1. Ensure Rudis is fully synced (`master_link_status:up`, offset caught up).
2. Add or let Sentinel discover the Rudis replica under the monitored master group, and set its `replica-priority` lower (higher priority) than legacy Redis replicas if needed:
   ```bash
   redis-cli -p 6380 CONFIG SET replica-priority 10
   ```
3. Trigger a Sentinel failover:
   ```bash
   redis-cli -h <sentinel-ip> -p 26379 SENTINEL FAILOVER <master-name>
   ```
4. Sentinel promotes Rudis (`REPLICAOF NO ONE`) and broadcasts the new primary endpoint; Sentinel-aware clients reconnect automatically without downtime or restarts.

#### Option B: Sub-Second Manual Cutover (Direct / VIP / Load Balancer)

If applications connect directly or through a DNS/VIP/proxy:

1. Briefly pause writes on the source primary (or drain application writes):
   ```bash
   redis-cli -h <redis-source-ip> -p 6379 CLIENT PAUSE 5000 WRITE
   ```
2. Confirm `slave_repl_offset == master_repl_offset` on Rudis (typically <10 ms).
3. Promote Rudis to an independent primary:
   ```bash
   redis-cli -p 6380 REPLICAOF NO ONE
   ```
4. Switch your VIP / proxy / connection string to Rudis (`:6380`) and resume traffic.

---

## Method 2: Redis Cluster → Rudis Cluster Live Migration

For sharded Redis Cluster deployments, choose between two proven paths:

### Approach A: Online Sync with `RedisShake` or `RIOT` (Recommended for Multi-Shard Resharding)

When migrating from an N-node Redis Cluster to an M-node Rudis Cluster (where node counts or slot layouts differ):

1. Provision the target Rudis Cluster and verify `CLUSTER INFO` reports `cluster_state:ok` with all 16,384 slots assigned.
2. Run **[RedisShake](https://github.com/tair-opensource/RedisShake)** (`sync_reader` → `redis_writer` with `cluster = true`) or **[RIOT](https://redis.github.io/riot/)** (`riot replicate --live`). Both read the source cluster via `PSYNC2` and replay full + live incremental writes to Rudis Cluster.
3. Wait until replication lag reaches `0`, run RIOT's `--compare` / keyspot verification, and switch client endpoints to Rudis Cluster.

### Approach B: Native Per-Shard `REPLICAOF` (Same Slot Topology)

If you map each source Redis Cluster primary 1-to-1 to a Rudis node:

1. Start each Rudis node in standalone mode and `REPLICAOF` its paired Redis Cluster primary until caught up.
2. Briefly pause writes (`CLIENT PAUSE ... WRITE`), promote all Rudis nodes (`REPLICAOF NO ONE`), apply the matching slot layout, and cut over cluster clients.

*(Once on Rudis Cluster, future scale-out and scale-in require no external tools — Rudis's built-in **Atomic Slot Migration (ASM)** migrates slots live at 100–150+ MB/s with sub-millisecond write pause.)*

---

## Method 3: Offline / Cold Import from RDB or AOF

For non-production environments or maintenance windows:

1. Run `BGSAVE` on Redis/Valkey and copy `dump.rdb` into Rudis's `--dir`.
2. Start Rudis (`rudis --dir /var/lib/rudis --dbfilename dump.rdb`). Rudis parses standard RDB files directly across all shards on startup.
3. Existing Redis AOF files (both single-file and Redis 7+ multipart `appendonlydir/` manifests) are also supported directly via `--appendonly yes --dir /var/lib/rudis`.

---

## Zero-Data-Loss Rollback Plan

Right after promoting Rudis to primary, you can reverse the replication direction so the old Redis/Valkey instance stays hot as a standby replica:

```bash
redis-cli -h <old-redis-ip> -p 6379 REPLICAOF <rudis-ip> 6380
```

Because Rudis serves standard `PSYNC2` full and partial resyncs, the old Redis instance continuously mirrors all new production writes. If you ever need to roll back, simply pause writes, promote the old Redis (`REPLICAOF NO ONE`), and point traffic back with **zero lost writes**.

---

## Verified Live Migration Benchmarks (`scripts/test_valkey_migration.py`)

Every push and PR to Rudis runs `scripts/test_valkey_migration.py --ci` against a live Redis/Valkey server in GitHub CI to guarantee zero-data-loss migration across Strings, Hashes, Lists, Sets, Sorted Sets, TTLs, concurrent live writes during sync, cutover, and reverse-replication rollback.

Measured head-to-head on 8 threads (`200,000 × 512 B` strings + rich types + continuous live writes, **201,262 keys / 132.59 MB** source dataset, `--repl-diskless-sync-delay 0`, release build):

| Migration Path | Full-Sync Link-Up | Sync Throughput | Cutover (`REPLICAOF NO ONE`) | Live Writes Lost | Reverse-Replication Rollback |
|---|---:|---:|---:|---:|---|
| **Valkey → Rudis (8T, release, streaming RDB)** | **0.201 s** (**1.06× faster**) | **658.9 MB/s** | **0.39 ms** (**75× faster**) | **0 / 208** | **PASS** |
| **Valkey → Dragonfly (8T)** | 0.214 s | 620.7 MB/s | 29.20 ms | 0 / 210 | N/A |

At **501,344 keys / 332.91 MB**, Valkey → Rudis finishes full-sync in **0.536 s (620.6 MB/s)** vs. Dragonfly's **0.528 s (630.9 MB/s)** — saturating Valkey's own single-core RDB emitter while cutting over in **0.23 ms vs. 20.53 ms (89× faster)**.

Reproduce locally:
```bash
python3 scripts/test_valkey_migration.py --keys 200000 --val-size 512 --threads 8 --compare-dragonfly --rudis-bin target/release/rudis
```

---

## Post-Migration Verification & Built-In Observability

Once production traffic is flowing through Rudis, use its built-in self-monitoring suite (no external stack required, though Prometheus `/metrics` and RedisTimeSeries `TS.*` are also available):

```bash
# Check hardware pinning, NUMA/IRQ layout, memory pressure, and autotune mode
redis-cli -p 6380 AUTOTUNE STATUS

# Inspect any slow queries with zero-overhead root-cause breakdown
redis-cli -p 6380 AUTOTUNE DIAGNOSE 20

# Query Rudis's built-in 1-second self-metrics via standard RedisTimeSeries commands
redis-cli -p 6380 TS.QUERYINDEX source=rudis
redis-cli -p 6380 TS.MGET WITHLABELS FILTER source=rudis

# Export full structured JSON diagnostic snapshot
redis-cli -p 6380 AUTOTUNE REPORT
```
