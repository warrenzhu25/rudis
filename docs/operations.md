# Operations runbook

This page covers running Rudis in production: what to alert on, and how to handle the usual incidents. It assumes the deployment described in the README's
[Production Deployment](../README.md#production-deployment) section: systemd (`rudis.service`)
or a container, AOF on, and a supervisor that restarts the process.

## 1. What to alert on

Scrape `--metrics-port` (`GET /metrics`), or import the ready-made rules and dashboard in
[`deploy/monitoring/prometheus-alerts.yaml`](../deploy/monitoring/prometheus-alerts.yaml) and
[`deploy/monitoring/grafana-dashboard.json`](../deploy/monitoring/grafana-dashboard.json). Watch
the log for `FATAL`, `crashed by signal`, and `Slow script detected` (§4). Alert on:

| Metric | Condition | Meaning |
| :--- | :--- | :--- |
| `up` (scrape fails) / process restarts | any | Crash, OOM kill, or a dead shard thread (the process exits 1, logging `FATAL: shard N panicked`). A fatal signal (SIGSEGV, SIGBUS, SIGFPE, SIGILL, SIGABRT) logs a crash report first, from `=== RUDIS BUG REPORT START` to `END`, with the signal and a backtrace: attach it to the bug. `kill -ALRM <pid>` logs a backtrace of one thread and leaves the server running. |
| `rudis_aof_last_write_ok` | `== 0` | AOF writes are failing (disk full, I/O error); writes get `-MISCONF`. |
| `rudis_rdb_last_bgsave_ok` | `== 0` | The last snapshot failed; the previous `dump.rdb` is kept. |
| `rudis_used_memory_bytes / rudis_max_memory_bytes` | `> 0.9` | Close to `maxmemory`: eviction (or `-OOM` under `noeviction`) is near. |
| `rudis_process_resident_memory_bytes` | near the host/container limit | RSS runs above `used_memory` (fragmentation, buffers); the kernel OOM killer is near. |
| `rudis_shard_keys`, `rudis_shard_used_memory_bytes` | one shard far above the others | A hot key or a hash-tag hot spot: that shard's core limits the node. |
| `rate(rudis_mailbox_overflows_total)` | sustained `> 0` | One shard can't keep up with what the others send it. |
| `rudis_replication_master_last_io_seconds_ago` (on a replica) | `-1` or growing past a few seconds | The replica isn't following its master (`INFO replication`'s `master_link_status`). |
| `rate(rudis_isolated_panics_total)` | `> 0` | A client command panicked and was isolated; file a bug with the log line. |

## 2. Restarts and recovery

- **Graceful stop** (`SIGTERM`, `SHUTDOWN`): saves if save points are set, drains clients,
  flushes and fsyncs the AOF, exits 0. Give it at least 10 s (`TimeoutStopSec`, `docker stop -t`).
- **Crash / `SIGKILL` / dead shard**: on restart the server loads the AOF (`appendonly yes`) or
  else `dump.rdb` from `dir`. With `appendfsync everysec` up to about a second of
  acknowledged writes can be lost; with `always`, none.
- **Loading at startup**: while the dataset loads, the server answers: `INFO persistence`
  shows `loading:1`, and data commands, `PING` included, get `-LOADING`. When `--metrics-port` is
  enabled, point Kubernetes `livenessProbe` at `GET /healthz` (`200 OK` while alive, including
  during load) and `readinessProbe` at `GET /readyz` (`503` while loading or shutting down, `200`
  once ready) — both are zero-fanout and require no Redis auth. Without `--metrics-port`, count any
  reply (`-LOADING` too) as alive and only `+PONG` (or `loading:0`) as ready. `SIGTERM` or
  `SHUTDOWN` during the load exits at once without saving. systemd gets `READY=1` only once the
  load is done: the shipped `rudis.service` sets `TimeoutStartSec=infinity`, and a unit of your own
  needs it too (systemd's default 90 s start timeout kills a longer load, and `Restart=always`
  retries it forever).
- **Corrupt AOF tail** (torn last write): with `aof-load-truncated yes` (the default) the tail
  is cut and the server starts; with `no` it refuses to start and logs the offset. A corruption
  in the middle of the file always refuses: restore the AOF from a backup, or start from
  `dump.rdb` with `appendonly no`, then turn AOF back on with `CONFIG SET appendonly yes` (it
  writes an AOF holding the whole dataset; wait for `aof_rewrite_in_progress:0`) and
  `CONFIG REWRITE`.

## 3. Backups and restore

- Take a snapshot with `BGSAVE` (it never forks; shards serialize in ~1 ms steps) and copy
  `dir/dump.rdb` once `rudis_rdb_bgsave_in_progress` is back to 0. A snapshot is one point in
  time across all shards, as with Redis (see [rdbsave.md](rdbsave.md)).
- To restore, stop the server, put the RDB at `dir/dump.rdb` and start it with `appendonly no`
  (with `appendonly yes` the AOF is loaded instead). Then `CONFIG SET appendonly yes` (and
  `CONFIG REWRITE` to keep it on).
- RDB files from Redis/Valkey load; see `tests/test_redis_rdb_compat.rs` for the versions
  covered.

## 4. A runaway script

A script runs on its shard's thread until it returns. Past `busy-reply-threshold` (default
5 s) the log shows `Slow script detected`, and commands on other shards get `-BUSY`.

1. Connect, send `SCRIPT KILL` (or `FUNCTION KILL` for an `FCALL`). If the connection lands on
   the busy shard it waits, so try again from a new connection.
2. `-UNKILLABLE` means the script already wrote: wait for it, or restart the server (`SIGTERM`
   ends the script; writes acknowledged before it are in the AOF).

## 5. Replication and failover

- Point a replica at a master with `REPLICAOF <host> <port>` (or `replicaof` in the config).
  `INFO replication` shows the link and offsets.
- **Dead links**: a replica that hears nothing from its master (no data, no PING) for
  `repl-timeout` seconds (default 60) marks the link down and reconnects, and a master drops
  a replica that hasn't acked for that long. Keep `repl-timeout` above
  `repl-ping-replica-period` (default 10), or idle links time out.
- **Planned switchover**: `FAILOVER [TO <host> <port>] [TIMEOUT <ms> [FORCE]]` on the master
  pauses writes, waits for the replica to catch up, promotes it and turns the old master into
  its replica, with no acknowledged write lost. `INFO replication`'s `master_failover_state`
  shows progress; `FAILOVER ABORT` cancels it, and without `FORCE` it aborts at the timeout.
- **Promote a replica**: `REPLICAOF NO ONE` on it, then repoint clients and the other
  replicas. There is no Sentinel: promotion is manual or done by your orchestrator, or use a
  single-shard cluster with `cluster-replica-votes` (below) for automatic failover.
- **Automatic failover without Sentinel** (Rudis-only): run one master and two or more replicas
  in cluster mode, the master holding every slot, with `cluster-replica-votes yes` on every
  node. The replicas then vote, so when the master stops answering for `cluster-node-timeout`
  a majority of the nodes promotes the replica holding the most of its data, and a master that
  can reach no majority stops serving (`-CLUSTERDOWN`) instead of taking writes that would be
  lost. Three nodes survive one failure, five survive two. Setup (`redis-cli --cluster create`
  refuses fewer than 3 masters):

  ```
  A:    CLUSTER ADDSLOTSRANGE 0 16383
  A:    CLUSTER MEET <B-ip> <B-port> ; CLUSTER MEET <C-ip> <C-port>
  B, C: CLUSTER REPLICATE <A's CLUSTER MYID>
  all:  cluster-replica-votes yes   (config file, or CONFIG SET)
  ```
  Or run [`scripts/setup_ha.sh`](../scripts/setup_ha.sh) to automate these steps and verify quorum.

  **Client discovery options (all work simultaneously with zero extra Sentinel processes):**
  1. **Cluster-aware clients** (`CLUSTER SLOTS` / `MOVED`).
  2. **Sentinel-aware clients** (`redis-py`, `go-redis`, `ioredis`, `Jedis`, `Lettuce`): with
     `cluster-replica-votes yes`, the data nodes directly serve `SENTINEL GET-MASTER-ADDR-BY-NAME`,
     `SENTINEL MASTERS`/`MASTER`, `SENTINEL REPLICAS`/`SLAVES`, `SENTINEL SENTINELS`,
     `SENTINEL CKQUORUM`, `SENTINEL MYID` (master name `mymaster`) and publish `+switch-master` on
     Pub/Sub upon failover.
  3. **Plain single-endpoint clients behind a load balancer** (HAProxy, Envoy, cloud NLB): poll
     `GET /readyz/master` on `--metrics-port` (`200 OK` only on the active, non-fenced master;
     `503` on replicas and partitioned masters) and `GET /readyz/replica` for read pools.

  Replication is asynchronous, so writes the old master acknowledged but no replica received
  are lost at a failover, as with Sentinel; `min-replicas-to-write` / `WAIT` bound that.
- In cluster mode, `CLUSTER FAILOVER` on a replica switches roles without losing
  acknowledged writes. Without `FORCE`, the master must be reachable.
- **Write-heavy masters: raise the replica output buffer limit.** As in Redis, a master drops a
  replica whose output buffer passes `client-output-buffer-limit replica` (default
  `256mb 64mb 60`), and the replica then full-syncs. A multi-core rudis master can write ~1 GB/s
  (SET of 1 KB values at ~0.85M ops/s on 8 threads), so the default holds only a fraction of a
  second: a lag spike, or the writes a full sync must buffer while it runs, trips it, and the
  replica can loop through full syncs (`sync_full` and `client_output_buffer_limit_disconnections`
  in `INFO stats` climbing, "scheduled to be closed ASAP for overcoming of output buffer limits"
  in the log). In our soak test, `CONFIG SET client-output-buffer-limit "replica 2gb 1gb 60"`
  kept a replica linked through 90 s at that rate with no resync; size it to a few seconds of
  your write rate, and watch the replica's memory headroom too. Alternatively (or as well), set
  `repl-backpressure-threshold` (Rudis-only, off by default) below that limit, say a quarter of it:
  once a replica's buffered stream reaches it, writes on the master wait for the replica (up to
  `repl-backpressure-max-delay` ms each, default 100) instead of the replica being dropped. That
  trades write latency during a lag spike for no resync; `INFO replication`'s
  `repl_backpressure_congested_replicas` and `repl_backpressure_delayed_writes` show it acting.
  For the full syncs, also turn on `dual-channel-replication-enabled yes` on master and
  replicas: the stream written during the
  sync then goes to the replica as it happens, instead of waiting in the master's buffer (see
  [`replication.md`](replication.md) §2.2.1).

## 6. Cluster resharding

**Multi-host clusters.** Nodes learn their addresses from the `CLUSTER MEET` connections (as
Redis does), so on a flat network nothing needs setting; `bind` a node to the address peers should
use if it has several. Behind NAT or port mapping, or for an address that differs from the one
peers connect from, set `cluster-announce-ip` on every node, plus `cluster-announce-port` (shard N
is announced at that port + N) and `cluster-announce-bus-port`. Check with `CLUSTER NODES` on each
node that every peer shows its reachable address.

**Securing the bus.** The cluster bus (`port + 10000`) is plaintext by default: firewall it, or set
`tls-cluster yes` on every node with `tls-cert-file`, `tls-key-file` and `tls-ca-cert-file` (node
certificates signed by that CA). With `tls-auth-clients yes`, the default, only nodes holding such a
certificate can join or send cluster messages.

`CLUSTER SETSLOT`, `CLUSTER REBALANCE` and `CLUSTER RESHARD` move keys between nodes
(sequentially, one slot at a time, in batches of 100 keys). Clients that follow `-ASK`/`-MOVED`
keep working during the move. Gossip resends the full node table on each tick, so it suits
clusters of up to a few dozen nodes ([design doc](design/11_cluster_topology.md)).
If a move fails (target unreachable, a key refused), the command replies `-ERR ... not moved` and
stops; that slot stays on the source in the migrating state, with every key still reachable. Fix
the cause and run the same command again to finish it.

## 7. Upgrades and rollback

1. Check `rudis --version` and `INFO server` (`rudis_version`, `redis_git_sha1`) on the old
   and new builds.
2. Upgrade replicas first, check `INFO replication`, then fail over and upgrade the old master:
   1. Restart the replica on the new binary (`SIGTERM`, start it with the same config). With
      `appendonly yes` it loads its AOF, then **full-syncs** from the master: as in Redis, the
      replication ID and offset are only restored from an RDB, not from the AOF. Budget for one full
      sync per restarted replica, and wait for `master_link_status:up` and
      `slave_repl_offset` to reach the master's `master_repl_offset`.
   2. `FAILOVER TIMEOUT <ms>` on the master. It pauses writes, waits for the replica to catch up
      and hands over; the old master becomes its replica with a partial resync. Clients still on
      the old master get `-READONLY` and must reconnect to the new one (as with Redis).
   3. Restart the old master, now a replica, on the new binary (another full sync).
   4. Optionally `FAILOVER` back.

   `scripts/rolling_upgrade.py --old <bin> --new <bin>` runs these steps under write load and
   checks that no acknowledged write is lost and that both nodes end with the same `DEBUG DIGEST`.
   On a 1M-key dataset with 8 writers, from `6054795` to `2e2f2d4`: each restart resynced
   in about 2 s with no write gap above 8 ms, each `FAILOVER` held writes for about 25 ms, and
   about 280k acknowledged writes all survived (3 runs). The same steps run in CI on a small
   dataset (`test_rolling_restart_under_write_load_loses_no_acked_write_e2e`).
3. To roll back, keep the previous binary and the last `dump.rdb`/AOF from before the upgrade.
   Rudis writes Redis-format RDB and AOF, so an older build can load what a newer one wrote,
   except for keys of types the older build doesn't know.

## 8. TLS certificate rotation (zero downtime)

New TLS connections read the active `rustls::ServerConfig` on each handshake, so certificates can
be rotated without restarting Rudis or dropping existing connections:

- **In-place rotation (Kubernetes `cert-manager` / systemd)**: once the updated PEM files are on
  disk at the existing `tls-cert-file` / `tls-key-file` paths, send `SIGHUP`:
  ```bash
  kill -HUP $(pidof rudis)
  # or in Kubernetes:
  kubectl exec rudis-0 -- kill -HUP 1
  ```
  Shard 0 reloads all configured TLS runtimes within 50 ms and logs
  `Reloaded TLS certificates on port <port> (SIGHUP)`. If a rotated file is corrupt or unreadable,
  Rudis logs a warning and keeps serving with the previous valid `ServerConfig`.
- **Path change via `CONFIG SET`**: pass both `tls-cert-file` and `tls-key-file` in one command
  so Rudis applies them atomically without a transient cert/key mismatch:
  ```text
  CONFIG SET tls-cert-file /etc/rudis/tls/v2.crt tls-key-file /etc/rudis/tls/v2.key
  ```
  Run `CONFIG REWRITE` afterward so the new paths survive a restart.

## 9. Zero-downtime migration from Redis or Valkey

Because Rudis speaks standard `PSYNC` replication and loads Redis/Valkey RDB streams natively, you
can migrate an active Redis or Valkey primary to Rudis online:

1. **Pre-flight checks**:
   - Review [`differences.md`](differences.md) for cross-shard multi-key semantics (use `{hash}` tags
     or `cross-shard-strict yes` if your app requires strict cross-key atomicity).
   - Size Rudis's `maxmemory`, `maxclients`, `requirepass`/`aclfile`, and TLS settings to match the
     source primary.
   - If the source is write-heavy, raise `client-output-buffer-limit replica` on the source primary
     before syncing so the initial RDB transfer does not trip the output buffer limit.
2. **Attach Rudis as a replica**:
   - Start Rudis with `replica-read-only yes` (default) and point it at the Redis/Valkey primary:
     ```text
     REPLICAOF <source-host> <source-port>
     ```
     (Configure `masterauth` / `masteruser` / `tls-replication yes` first if the source requires them.)
3. **Verify sync and parity**:
   - Wait until `INFO replication` on Rudis shows `master_link_status:up` and `master_sync_in_progress:0`,
     and `slave_repl_offset` tracks the source's `master_repl_offset`.
   - Spot-check `DBSIZE` and representative keys (strings, hashes, sets, zsets, streams, TTLs) on
     Rudis before cutover.
4. **Cut over traffic**:
   - Briefly pause writes on the source primary (e.g. `CLIENT PAUSE 5000 WRITE`), confirm
     `slave_repl_offset == master_repl_offset` on Rudis, then promote Rudis:
     ```text
     REPLICAOF NO ONE
     ```
   - Switch application endpoints / DNS / service selector to Rudis.
   - Optionally point the old Redis/Valkey instance (or a fresh Rudis replica) at the new Rudis
     primary with `REPLICAOF <rudis-host> <rudis-port>` as a warm standby.
5. **Rollback**:
   - Keep the old Redis/Valkey primary stopped or attached as a replica during the soak window.
     If you need to roll back before discarding it, pause writes on Rudis, run `BGSAVE` (Rudis
     writes standard Redis RDB format), or fail back to the replica if attached.
