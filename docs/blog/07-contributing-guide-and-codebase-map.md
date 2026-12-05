> **Language:** **English** | [中文](zh-CN/07-contributing-guide-and-codebase-map.md)

# Part 7: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants

*Part 7 of [How Rudis Works Internally](README.md).*

Parts 1–6 explained *why* Rudis is built the way it is — from its thread-per-core `io_uring` engine
and 40-byte hash entries to fork-less snapshots, built-in HA, NVMe tiering, and its 5-layer test
pyramid. This seventh chapter is designed to get your hands on the keyboard.

Whether you want to fix a subtle bug, implement a missing Redis command (like Issue #1 `CONFIG GET`
or Issue #2 `CLUSTER MYSHARDID`), or shave nanoseconds off a hot path, reading a large systems
codebase cold can feel intimidating. Here is the exact mental model, end-to-end command trace,
module map, 6-step wiring checklist, and set of engineering invariants you need to land a clean
first PR.

---

## Guided Tour: The Lifecycle of a Single Command

The fastest way to understand Rudis's codebase is to follow a single request from the moment its
bytes arrive on a TCP socket to the moment its reply leaves the NIC.

Imagine a client sends either a single `SET foo bar` or a pipelined `MGET k1 k2` (where `k1` lives
on Shard 0 and `k2` lives on Shard 3). Here is the exact path those bytes take through `src/`:

```text
  Client TCP Socket (io_uring / epoll)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. Connection Loop  —  src/connection/client_loop.rs                │
  │    Reads raw bytes into the connection's Monoio buffer              │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. Zero-Copy Parser  —  src/resp.rs & src/resp/                     │
  │    Parses RESP2 / RESP3 / Memcached frames → enum Command           │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Pipeline Squasher  —  src/connection/squash.rs                   │
  │    Groups consecutive pipelined commands by target shard into       │
  │    per-shard `remote_batches` (flushes on special/blocking cmds)    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. Shard Router & Mesh  —  src/router.rs                            │
  │    Hashes key (`target_shard_and_hash`) → local fast path OR        │
  │    lock-free cross-shard mesh (`execute_remote*`, XShardWriteGuard) │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. Shard Actor & Storage  —  src/shard.rs → src/table.rs (& table/) │
  │    `ShardDb` actor processes `ShardMessage` on its pinned core      │
  │    Mutates/reads `RudisTable` / `RudisFlatTable` (zero mutexes!)    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. Durability & Replication   │  │ 6b. Compact Reply Return        │
  │     src/aof/encode.rs          │  │     64-byte `CompactResp`       │
  │     src/aof.rs, replication.rs │  │     (inline ≤30 B, zero alloc)  │
  │     Deterministic re-encoding  │  └─────────────────────────────────┘
  │     (`command_to_resp`)        │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 Write & Flush    │
                                      │    src/connection/resp_write.rs │
                                      │    Batched io_uring socket write│
                                      └─────────────────────────────────┘
```

Let's unpack what happens at each hop — and *why* the boundary is drawn where it is:

1. **Socket read (`src/connection/client_loop.rs`):** Each accepted TCP connection is owned by one
   pinned shard thread running a Monoio async task. Reading from the socket yields a contiguous
   byte buffer without any cross-thread locking.
2. **Zero-copy parsing (`src/resp.rs` and `src/resp/`):** The parser decodes RESP2, RESP3, or
   Memcached frames directly into `enum Command` variants, slicing `Bytes` views over the read
   buffer instead of allocating a fresh `String` per argument. Invalid arity or malformed syntax is
   rejected right here before any shard work is scheduled.
3. **Pipeline squashing (`src/connection/squash.rs`):** If a client sends 32 commands in one TCP
   packet, sending 32 separate cross-core messages would drown the inter-shard mailboxes in atomic
   traffic. `squash.rs` inspects each command (checking `is_special_pipeline_cmd` for commands like
   `MULTI`/`EXEC`, `BLPOP`, `SUBSCRIBE`, `SELECT`, or `WAIT` that act as pipeline barriers) and
   folds normal commands into per-shard `remote_batches`, dispatching one batch per destination
   shard instead of one message per command.
4. **Routing (`src/router.rs` and `src/connection/cmd_meta.rs`):** `cmd_meta.rs` extracts the
   command's key(s), and `router.target_shard_and_hash(key)` computes both the hash and the owning
   shard index. If the key belongs to the *current* shard thread, execution stays completely local;
   if it belongs to another shard, `router.rs` sends it over the lock-free cross-shard mesh
   (`execute_remote*`). For cross-shard multi-key operations like `MGET k1 k2`, the router fans out
   sub-requests to Shard 0 and Shard 3 and coordinates consistency with `XShardWriteGuard` seqlocks.
5. **Shard execution & table lookup (`src/shard.rs` → `src/table.rs` & `src/table/`):** Each core
   owns its own `ShardDb` (`src/shard.rs`), which runs a single-threaded actor loop over
   `ShardMessage`s and owns its `RudisTable` / `RudisFlatTable` (DashTable) exclusively — no
   `RwLock`, no `Mutex`, no false sharing. Type-specific operations live in focused submodules under
   `src/table/` (`string.rs`, `hash.rs`, `list.rs`, `set.rs`, `zset.rs`, `stream.rs`, `bitmap.rs`,
   `hyperloglog.rs`).
6. **Deterministic AOF & replication (`src/aof/encode.rs`, `src/aof.rs`, `src/replication.rs`):**
   Every mutating command is re-encoded into its deterministic wire form via `command_to_resp`
   before being appended to the AOF buffer and shipped to replicas.
7. **Compact reply & batched write (`CompactResp` → `src/connection/resp_write.rs`):** Remote
   shards return results in a 64-byte `CompactResp` enum that stores replies up to 30 bytes inline
   (so `OK`, integers, simple errors, and short bulk strings require zero heap allocation across
   cores). Finally, `resp_write.rs` encodes the reply in RESP2 or RESP3 format into the
   connection's write buffer and flushes the entire pipeline batch back to the client in a single
   `io_uring` write submission.

Once you internalize that 7-step flow, the entire repository becomes predictable.

---

## Module Map: Finding Your Way Around `src/`

Keeping the vertical flow above in mind, you can locate any subsystem in seconds:

| Module(s) | Responsibility | Typical PRs |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI parsing, shard thread pinning, `io_uring`/epoll boot, cron ticks, `SIGHUP` TLS reload | New startup flag or background maintenance task |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parsing, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding or fixing a config knob (e.g. Issue #1) |
| `src/resp.rs`, `src/resp/` | Zero-copy RESP2/RESP3/Memcached parser (`spec.rs`, `parse/`) & `enum Command` | Adding a command variant or parsing new flags |
| `src/command_info.rs`, `src/command_docs.rs`, `src/connection/cmd_meta.rs` | `COMMAND` / `INFO` / `DOCS` metadata, key extraction (`cmd_single_key`, `for_each_cmd_key`) | Registering metadata & key specs for a new command |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Socket read/write loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Batching fast paths, RESP3 framing, client limits |
| `src/router.rs` | Key hashing (`target_shard_and_hash`), cross-shard mesh (`execute_remote*`), `XShardWriteGuard` seqlock | Multi-key or cross-shard orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardDb`, `ShardMessage`), 64-byte `CompactResp`, command dispatch | Wiring a `Command` into shard execution |
| `src/table.rs`, `src/table/`, `src/compact.rs`, `src/packedset.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), data types, LRU/LFU | Data-structure commands, TTLs, memory layout (Issue #5) |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | RDB v11 save/load, AOF persistence, deterministic mutation encoding (`command_to_resp`) | Any new mutating command or RDB/AOF change |
| `src/replication.rs` | `PSYNC2`, parallel full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync (Issue #4) |
| `src/cluster.rs`, `src/asm.rs` | Gossip, `CLUSTER *`, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands & HA (Issues #2, #3) |
| `src/scripting.rs`, `src/acl.rs`, `src/acl_categories.rs`, `src/telemetry.rs` | Lua 5.4 VM & Functions, ACL rules & categories, `/metrics` & `/healthz`/`/readyz` probes | Scripting, security, HTTP observability |
| `src/tiering.rs`, `src/search.rs`, `src/vector.rs` | Per-shard NVMe tiering (`TierManager`), multi-shard HNSW vector & full-text search (`FT.*`) | Tiered storage or AI/vector features |

---

## Walkthrough: Adding a Redis Command End-to-End

To make this concrete, imagine you are implementing either a key-less cluster subcommand like
`CLUSTER MYSHARDID` (Issue #2) or a brand-new single-key mutating command. Every command touches
the same **six checkpoints** in order:

### Step 1 — Parse the Wire Command (`src/resp.rs` & `src/resp/`)
Add a variant to `enum Command` (or extend an existing subcommand enum like `ClusterSubcommand`)
and wire its parsing in `parse_command` / `build_command`.

**Gotcha to avoid:** Always validate arity and argument types up front using Redis's exact error
wording (`ERR wrong number of arguments for '<cmd>' command`, `ERR value is not an integer or out
of range`, etc.). Official Redis TCL suites and several SDKs assert exact error prefixes, not just
that an error was returned.

### Step 2 — Register Metadata, Key Specs, and ACLs (`src/connection/cmd_meta.rs`, `src/command_info.rs`, `src/acl.rs`)
Once the parser recognizes your command, wire its metadata so every subsystem agrees on what it is:
- In **`src/connection/cmd_meta.rs`**, add your variant to `cmd_single_key` / `cmd_primary_key` /
  `for_each_cmd_key` (if it operates on keys) and its command-name / flag helpers. This drives
  both shard routing and per-key ACL permission checks.
- Check **`src/command_info.rs`** and **`src/acl_categories.rs`** (`scripts/gen_command_docs.py`
  and `scripts/gen_acl_categories.py` generate the Valkey command table and ACL categories). Because
  `command_info.rs` dynamically probes `crate::resp::build_command` to discover which upstream
  commands Rudis parses, standard Redis/Valkey commands automatically appear in `COMMAND`,
  `COMMAND INFO`, `COMMAND DOCS`, and ACL categories (`@read`, `@write`, `@keyspace`, `@admin`) as
  soon as the parser supports them — just verify that your command's flags (`readonly`, `write`,
  `fast`, `noscript`) and ACL categories match expectations.

### Step 3 — Route and Execute (`src/connection/`, `src/router.rs`, `src/shard.rs`, `src/table.rs`)
Pick the execution path that matches your command's scope:
- **Single-key command:** Route via `router.target_shard_and_hash(key)`, dispatch through `ShardDb`
  in `src/shard.rs`, and implement the data-structure logic on `RudisTable` (in `src/table.rs` or
  the matching `src/table/<type>.rs` submodule). If it is a hot single-key command, check whether it
  can participate in `src/connection/squash.rs` without flushing `remote_batches` (and if it changes
  connection state or blocks, add it to `is_special_pipeline_cmd` so the squasher flushes before
  running it).
- **Key-less server or cluster command (like `CLUSTER MYSHARDID`):** Handle it directly in
  `src/connection/command.rs` / `src/connection/local_command.rs` or `src/cluster.rs` without hopping
  across shard mailboxes.
- **Multi-key command:** Check Rudis's `cross-shard-strict` semantics (documented in
  [`docs/differences.md`](../differences.md)) and batch remote keys per shard using
  `router.execute_remote_many` or `squash.rs` folding rather than issuing sequential one-key-at-a-time
  round trips.

### Step 4 — Encode Mutations Deterministically for AOF & Replication (`src/aof/encode.rs`)
This is the single most important rule for write commands: **Rudis has no generic fallback
serializer for AOF or replication.**

Every mutating command must have an explicit arm in `command_to_resp` (`src/aof/encode.rs`) that
re-encodes the command into its **deterministic** effect on state. For example:
- A relative TTL like `SET k v EX 10` must be encoded with an absolute timestamp
  (`PEXPIREAT <ms>`) so replaying the AOF an hour later does not revive an expired key.
- A non-deterministic command like `SPOP myset` must be encoded as `SREM myset <removed_member>` so
  replicas remove the exact same element as the primary.

If you forget this step, standalone unit and E2E tests will happily pass — while AOF restart tests
and replication `DEBUG DIGEST` checks will silently diverge!

### Step 5 — Respect RESP2 vs. RESP3 (`src/connection/resp_write.rs`)
Whenever your command returns a map (`%N`), set (`~N`), floating-point double (`,`), or null
(`_\r\n` in RESP3 vs. `$-1\r\n` in RESP2), check `CURRENT_CLIENT_RESP3` in
`src/connection/resp_write.rs`. Getting this right ensures RESP3-by-default SDKs like `redis-py 8`
and `valkey-glide` decode your command's reply natively instead of raising a protocol error.

### Step 6 — Test at the Right Layer
Write tests proportional to the change:
- Add fast, focused unit tests in the module's `tests.rs` (e.g., `src/resp/tests.rs`,
  `src/table/tests.rs`, `src/aof/tests.rs`).
- Add an end-to-end TCP test in `tests/e2e_commands.rs` (or `tests/e2e_cluster.rs` /
  `tests/e2e_replication.rs` / `tests/e2e_persistence.rs`).
- If upstream Redis has a TCL suite covering the feature, run that exact suite against your release
  build (command below) to verify edge cases you may not have thought of.

---

## Five Engineering Invariants That Reviewers Strictly Enforce

Understanding *why* these five rules exist will save you multiple review round trips:

1. **Never block a Monoio shard event loop.** Every shard thread multiplexes hundreds or thousands
   of client connections cooperatively on one `io_uring`/epoll loop. Calling `std::thread::sleep`,
   blocking `std::net` I/O, or synchronous disk I/O inside a shard task stalls every other client
   pinned to that core — destroying p99 tail latency across the shard. Always use
   `monoio::time::sleep` and Monoio's async I/O primitives.
2. **Document every `unsafe` block with `// SAFETY:`.** The crate enables
   `#![deny(clippy::undocumented_unsafe_blocks)]`, so `cargo clippy` fails any `unsafe` block
   without a clear safety proof explaining the invariants that make it sound. If your PR touches
   `src/compact.rs` or `src/smallhash.rs`, also run `scripts/miri_compact.sh` or
   `scripts/miri_smallhash.sh` to prove there is zero undefined behavior.
3. **Protect compile-time struct sizes.** `RudisEntry == 40 B`, `RudisValue == 16 B`,
   `CompactKey == 24 B`, and `CompactResp == 64 B` are enforced by compile-time assertions. Those
   budgets are hard-won: adding just 8 bytes to `RudisEntry` adds **+80 MB** of RAM overhead across
   10 million keys, and growing `CompactResp` past 64 bytes spills it across a second CPU cache line
   on every cross-shard reply.
4. **Never hide a real bug in `scripts/tcl_skips/`.** Skip entries are strictly reserved for
   documented architectural differences (such as Rudis having no `fork()`), with an explicit comment
   above the entry explaining why. A failing TCL test for a supported feature is a bug to fix, not
   a skip to add.
5. **One logical change per commit, with Conventional Commit headers.** Keep commits focused and
   bisectable (`feat(cluster): ...`, `fix(commands): ...`, `perf(table): ...`). Because
   `ci_local.sh --pre-push` validates every commit in your branch individually, clean atomic commits
   keep both `git bisect` and pre-push verification fast and painless.

---

## Your Local Dev & Verification Loop

Work from the fastest feedback loop outward — don't wait 20 minutes for full CI when a 10-second
check catches a typo:

```bash
# 1. Fast inner loop (~10 seconds: formatting, clippy, 811 unit tests)
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. Targeted end-to-end TCP tests
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. Run a single official Redis TCL suite against your release build
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. Run the exact pre-push gate before opening your PR
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

> **Tip:** `e2e_*` integration binaries bind fixed local ports within a single test binary, which
> is why `e2e_replication` (and other `e2e_*` suites) are run with `--test-threads=1` when invoked
> directly via `cargo test`. When you run `scripts/ci_local.sh`, it wraps each test binary in its
> own Linux network namespace (`unshare -rn`) so multiple binaries can safely run in parallel.

---

## Ready to Pick Up Your First Issue?

Browse [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) and
[`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) on GitHub. **Issue #1**
(`CONFIG GET` gaps) and **Issue #2** (`CLUSTER MYSHARDID`) are self-contained, well-scoped first
PRs that exercise the exact workflow above without requiring deep storage-engine changes — and as
soon as you open your PR, the automated PR Pre-Review workflow and CI will check your branch
automatically.
