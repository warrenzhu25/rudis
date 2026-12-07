# Replication

This document describes how Rudis replicates data from a master to one or more replicas: the wire protocols involved, how a replica catches up after a restart or a brief disconnect, and the operational commands and `INFO` fields used to observe replication state. It is written for operators and client authors; for struct-level detail and source line references, see [`docs/internal/14_persistence_replication.md`](internal/14_persistence_replication.md).

Rudis implements **two** independent protocols on the master side:

1. **Standard Redis-family replication (`PSYNC`)** — a single TCP connection per replica, wire-compatible with Redis/Valkey replicas and with rudis's own replica implementation. This is the protocol rudis uses when replicating against another rudis node, or against a real Redis/Valkey instance.
2. **Dragonfly-compatible parallel flow replication (`DFLY FLOW`)** — one TCP connection per shard (`CONFIG SET repl-parallel-flows yes`). When enabled on a Rudis replica, the handshake automatically probes `REPLCONF capa dragonfly`: if the master is a Rudis node, the replica opens **N parallel per-shard TCP flows** (one per master shard) for both full-sync RDB transfer and live steady-state streaming; if the master is Redis or Valkey, it seamlessly falls back to standard `PSYNC2`.

Both protocols share the same underlying replication state (`ReplicationHub`, one instance per listening port) and the same write-propagation call site (`record_mutation`), so a master can serve `PSYNC` replicas and `DFLY FLOW` sessions at the same time.

---

## 1. Starting and Stopping Replication

Replication can be configured at startup in `rudis.conf` (`replicaof <host> <port>` or alias `slaveof <host> <port>`) or controlled at runtime with the `REPLICAOF` (alias `SLAVEOF`) command, and is persisted by `CONFIG REWRITE`:

```
REPLICAOF <host> <port>   # start replicating from <host>:<port>
REPLICAOF NO ONE          # stop replicating and become a master (promotes in place)
```

`REPLICAOF NO ONE` calls `ReplicationHub::make_master`, which generates a fresh `replid` for this node while remembering the old master's replid as `replid2` (with `second_offset` set to the offset at the moment of promotion). This lets a *former* replica of this node — one that was tracking the old master's replid — still qualify for a partial resync against the newly promoted node for writes up to `second_offset`, instead of unconditionally forcing a full resync after every promotion.

When the master requires authentication (`requirepass` or ACL users), configure `masterauth <password>` (and optionally `masteruser <username>`) via `rudis.conf` or `CONFIG SET masterauth`; the replica authenticates before issuing `PING`/`REPLCONF`. Setting `tls-replication yes` causes the outbound replica worker to establish a TLS connection to the master.

---

## 2. The `PSYNC` Protocol (Standard Replication)

### 2.1 Handshake

A replica (`run_replica_worker` in `src/replication.rs`) connects to the master's port (over TCP or TLS when `tls-replication yes`) and performs, in order:

1. `AUTH [<masteruser>] <masterauth>` (when `masterauth` is configured) → expects `+OK`
2. `PING` → expects `+PONG`
3. `REPLCONF listening-port <port>` (uses `replica-announce-port` if non-zero, else the listening port) → expects `+OK`
4. `REPLCONF ip-address <ip>` (when `replica-announce-ip` is configured) → expects `+OK`
5. `REPLCONF capa eof capa psync2` → expects `+OK`
6. `PSYNC <replid> <offset>` → expects `+FULLRESYNC <replid> <offset>` or `+CONTINUE <replid>`

On a replica's **first** connection to a given master (or after any change of target host/port), it has no cached state and sends `PSYNC ? -1`, which always yields `+FULLRESYNC`. On a **reconnect** to the same master (e.g. after a network blip), the replica worker sends `PSYNC <cached_replid> <cached_offset>` using the replid and offset it last observed from that master — a real attempt at a partial resync, not a placeholder.

### 2.2 Full resync (`+FULLRESYNC`)

The master starts a coordinated point-in-time snapshot across **all shards in parallel** (`stream_full_sync` in `src/replication.rs`): each shard serializes its own keys into ~2 MB chunks prefixed with `SELECTDB`, while the master streams completed chunks to the replica socket over `$EOF:<40-hex-mark>` framing (using SIMD `memchr::memmem` on the replica to detect the EOF mark) and computes the RDB v5+ CRC64 incrementally as bytes arrive.

On the replica side, `RdbSpool` buffers the incoming RDB either into a temp file in `dir` (`repl-diskless-load disabled`, the default) or directly into an anonymous RAM-backed `memfd_create` descriptor on Linux (`repl-diskless-load on-empty-db` / `swapdb` when `maxmemory` is unset — zero disk I/O and zero `Vec` reallocation copies). Once transfer completes, the RDB is mapped via `MappedFile::from_file` (or `open`) and every shard loads its own keys in parallel, skipping redundant per-shard CRC64 passes once the streaming checksum matches.

Measured 8-thread master → 8-thread replica full-sync wall-clock times (loopback, release build):

| Dataset | Master `used_memory` | `repl-diskless-load=disabled` (file spool) | `repl-diskless-load=on-empty-db` (`memfd` in-memory) |
|---|---:|---:|---:|
| 1M × 512 B | 545 MiB | 1.25 s (~436 MiB/s) | 1.25 s (~437 MiB/s, 0 disk I/O) |
| 2M × 64 B | 230 MiB | 0.52 s (~440 MiB/s) | 0.54 s (~423 MiB/s, 0 disk I/O) |

### 2.2.1 Dual-channel full sync (`dual-channel-replication-enabled`)

Off by default; both master and replica must have it on (`dual-channel-replication-enabled yes`
in the config file, `--dual-channel-replication-enabled yes`, or `CONFIG SET`). The name and the
idea come from Valkey 8; the messages are rudis's own, so it only works between rudis servers.

A plain full sync makes the master hold every write made while the RDB is sent and loaded in the
replica's output buffer, which a write-heavy master overruns (`client-output-buffer-limit
replica`), so the replica loops through full syncs. With dual channels:

1. The replica advertises `REPLCONF capa dual-channel`; a master needing a full sync answers its
   PSYNC with `+DUALCHANNELSYNC` and closes the connection.
2. The replica opens an **RDB channel**: `REPLCONF rdb-channel 1`, then `PSYNC ? -1`. The master
   starts the point-in-time snapshot and answers `$ENDOFF:<offset> <replid> <client-id>`, then
   streams the RDB (`$EOF:` framing). The stream from `<offset>` on waits for step 3.
3. The replica opens a new **main connection**: `REPLCONF rdb-client-id <client-id>`, then
   `PSYNC <replid> <offset+1>`. The master answers `+CONTINUE` and streams from there at once.
4. The replica buffers that stream in its own memory while the RDB arrives and loads (a reader
   thread keeps draining the socket while the load holds the shard thread), then applies it and
   continues as usual.

The master's buffer for the replica stays at what the network hasn't taken yet. The cost moves to
the replica: its buffer grows with the write rate times the transfer and load time, up to the
replica's own `client-output-buffer-limit replica` hard limit (as in Valkey; none if 0). Past it the
replica stops reading and logs "Dual-channel sync: buffered N bytes ...": the rest waits at the
master, under the master's limit. In a test with a 32 MB replica limit, 1M keys and ~60 MB/s of writes, a plain full
sync was retried 13-18 times without ever linking; a dual-channel one linked at the first attempt
in ~2.3 s.

### 2.3 Partial resync (`+CONTINUE`)

If the requested replid matches the master's current replid (or its immediately-previous `replid2`, within the bound described in §1) **and** the requested offset still falls inside the master's retained *replication backlog* — an in-memory ring buffer of the most recently propagated bytes, per listening port (1 MB default, configurable via `repl-backlog-size` in `rudis.conf` or `CONFIG SET repl-backlog-size`) — the master replies:

```
+CONTINUE <replid>\r\n<only the missing bytes>
```

and the replica applies just that diff instead of receiving the dataset again. If the offset has already fallen out of the backlog's retained window, the master falls back to `+FULLRESYNC`.

The backlog is retained even while zero replicas are connected, specifically so that a replica which disconnects and later reconnects has something to diff against; it is not populated only while a replica happens to be live.

### 2.4 Steady-state streaming and acknowledgment

After either sync path, the master registers the connection and streams every subsequent propagated write to it live, in the same canonical RESP encoding used for AOF (§3 below covers this shared encoding). The replica applies each command through the normal command-execution path (`Router::execute_replica_command`), which routes it to whichever shard owns the affected key(s) rather than assuming the replica's shard layout mirrors the master's.

The replica reads the stream up to 4 MB at a time straight into its parse buffer, feeds the complete commands to its own backlog from there, and sends each shard its part of a read without waiting for the shards to finish before reading on (up to 8 reads in flight). It acks an offset only once every shard has applied up to it, and waits for all of them before a command for no single shard, a `MULTI` block or a `GETACK`. It takes its snapshot lock (`ReplicationHub::apply_token`) for each read only; a full sync or a save that takes the lock also waits for the batches still applying (`replica_batches_in_flight`), so its snapshot matches the backlog. Waiting for every shard after each 64 KB read held a replica at ~0.4 GB/s, below what an 8-thread master writes.

The replica periodically (in response to the master's `REPLCONF GETACK`) sends `REPLCONF ACK <offset>` back to the master, which the master records per-replica (`ConnectedReplica::ack_offset`, `last_ack_time`) and exposes via `INFO replication` / `ROLE` (§4).

---

## 3. What Gets Replicated

Every mutating command that has been applied locally is re-encoded once, deterministically, into canonical RESP by `command_to_resp` (`src/aof.rs`) — the same function used to write the Append-Only File (see [`docs/internal/14_persistence_replication.md`](internal/14_persistence_replication.md) §3.1 for the exhaustive list of covered commands). A command without an explicit encoding there is **not** replicated (and not persisted to AOF) at all; there is no generic fallback serialization. This is why, for example, a non-deterministic command is never propagated verbatim — commands with a random or time-dependent outcome are re-encoded into their deterministic effect (e.g. `SPOP` propagates as the specific member removed, `EXPIRE` propagates as `PEXPIRE` with an absolute remaining duration) by virtue of going through this same re-serialization step rather than being forwarded as originally typed.

Replication and AOF persistence are independent: a node can run with replication active and AOF disabled, or vice versa, or both, or neither.

A transaction's writes reach replicas as one `MULTI` ... `EXEC` block, as Redis sends them (`replication::TxStreamBlock`; blocks never nest, and writes of other clients streamed meanwhile end up inside, in order). As in Redis, `MULTI` goes out ahead of the block's `SELECT`, a transaction with a single write sends it alone, and one that streams nothing sends nothing. A replica applies a block only once all of it has arrived, and only then feeds it to its backlog and acks past it, so a link lost mid-block resumes from its `MULTI` and a promoted replica never holds half a transaction. Unlike Redis, a rudis replica applies the block's commands shard by shard, so a reader on the replica can see part of a block while it is being applied.

---

## 4. Observing Replication State

### 4.1 `INFO replication`

On a **master**, `INFO replication` reports (per listening port): `role:master`, `connected_slaves` (count of `PSYNC` sessions — **`DFLY FLOW` sessions are not currently counted here**), per-replica `slaveN:ip=<ip>,port=<port>,state=online,offset=<ack_offset>,lag=<secs>`, `master_replid`, `master_replid2`, `master_repl_offset`, `second_repl_offset`, `repl_backlog_active`, `repl_backlog_size`, `repl_backlog_first_byte_offset`, and `repl_backlog_histlen` (bytes currently retained in the ring buffer). These fields are computed fresh on every call from live atomics and lock reads — there is no periodic snapshot.

On a **replica**, it reports `role:slave`, `master_host`, `master_port`, `master_link_status` (`up` or `down`), `master_last_io_seconds_ago` (elapsed seconds since last master traffic, or `-1` when disconnected), `master_sync_in_progress`, `slave_repl_offset`, `slave_priority` (configurable via `replica-priority` / `slave-priority`, default `100`), `slave_read_only` (configurable via `replica-read-only` / `slave-read-only`, default `1`), and its own `master_replid`/`master_repl_offset`.

### 4.2 `ROLE`

Returns the same role/offset information in the RESP array format Redis clients expect: `["master", <offset>, [[<ip>, <port>, <ack_offset>], ...]]` for a master (using the replica's peer IP or the IP it announced via `REPLCONF ip-address`, and the port it announced via `REPLCONF listening-port`), or `["slave", <master_host>, <master_port>, <state>, <offset>]` for a replica.

---

## 5. The Dragonfly-Compatible `DFLY FLOW` Path (Rudis-to-Rudis Parallel Flows)

Enable parallel per-shard replication on a Rudis replica with `CONFIG SET repl-parallel-flows yes` before issuing `REPLICAOF <host> <port>`. The replica automatically probes `REPLCONF capa dragonfly` and falls back seamlessly to standard `PSYNC2` when replicating from Redis or Valkey.

A client that sends `REPLCONF capa dragonfly` (instead of, or in addition to, `capa psync2`) receives a five-element multibulk reply instead of a plain `+OK`:

```
*5
$<len of replid>
<master_replid>
$5
SYNC1
:<num_shards>
:1
:0
```

Two details worth being precise about, since they differ from what a Dragonfly-familiar reader might expect: the fourth line, `"SYNC1"`, is a **hardcoded literal string** on the current master implementation — it is not a freshly generated, unique-per-session token, and every client that performs this handshake against the same master sees the same value. The final line is a plain integer `0`, not a 40-character lineage-id string.

The client is then expected to open **one TCP connection per shard** and, on each, send:

```
DFLY FLOW <master_replid> <sync_id> <shard_id> [<lsn>]
```

The master accepts `master_replid` and `sync_id` on the wire but does not currently validate either against the values it handed out during the greeting — only `shard_id` (which selects which shard's data this flow serves) and the optional `lsn` (accepted but not currently used to serve a partial resync for that flow; every flow receives a full RDB chunk for its shard regardless of the `lsn` presented) affect behavior. The master replies:

```
+OK FLOW <shard_id>\r\n$<len>\r\n<this shard's RDB chunk>\r\n
```

and then streams that shard's live mutation stream over the same connection, tagged internally with a per-flow, monotonically increasing byte counter (`ShardReplicaFlow::lsn`) rather than a separate log format. The connection also accepts `REPLCONF ACK <offset>` lines from the client to update that flow's acknowledged offset.

Because each shard streams independently and in parallel over its own socket, this path avoids funneling every core's writes through one TCP connection the way the single-socket `PSYNC` path does — the potential benefit of `DFLY FLOW` over `PSYNC` for a client that speaks it. No throughput numbers are claimed here; none have been independently measured for this document.

---

## 6. Known Limitations

- `DFLY FLOW` sessions do not appear in `INFO replication`'s `connected_slaves` or in `ROLE`'s replica list.
- `DFLY FLOW`'s `lsn` resume parameter is accepted but not wired up to a partial per-flow resync.
- Rudis's own replica implementation only ever speaks `PSYNC`; there is no rudis-to-rudis `DFLY FLOW` mode.
- A full sync cuts each shard's snapshot at its own moment. It holds cross-shard writes (`MSET`, `MSETNX`, `EXEC`, key and element moves) back meanwhile (`Router::pause_cross_shard_writes`), so none is half in the snapshot; single-key commands keep running. A blocked cross-shard `BLMOVE` moves its element the same way once woken. The buffered path (a replica without `capa eof`) holds them for the whole serialization (~110 ms per GB), the streamed one only while the shards start their images.
