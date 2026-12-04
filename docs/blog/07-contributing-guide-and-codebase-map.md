> **Language:** **English** | [中文](zh-CN/07-contributing-guide-and-codebase-map.md)

# Part 7: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants

*Part 7 of [How Rudis Works Internally](README.md).*

Parts 1–6 explain *why* Rudis is built the way it is. This final guide is practical: if you want
to fix a bug, implement a missing Redis command (like Issue #1 `CONFIG GET` or Issue #2 `CLUSTER
MYSHARDID`), or optimize a hot path, here is the exact mental model, file map, command-wiring
walkthrough, and set of invariants you need to land a clean first PR.

---

## Finding Your Way Around `src/`

Rudis's request path flows cleanly from network bytes down to a shard's local table and back.
Keeping this vertical map in mind makes it easy to locate any feature in seconds:

| Module(s) | Responsibility | Typical PRs |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI parsing, shard thread pinning, `io_uring`/epoll boot, cron ticks, `SIGHUP` TLS reload | New startup flag or background maintenance task |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parsing, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding or fixing a config knob (e.g. Issue #1) |
| `src/resp.rs` | Zero-copy RESP2/RESP3/Memcached parser & `enum Command` | Adding a command variant or parsing new flags |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Socket read/write loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Batching fast paths, RESP3 framing, client limits |
| `src/router.rs` | Key hashing (`target_shard_and_hash`), cross-shard mesh (`execute_remote*`), `XShardWriteGuard` seqlock | Multi-key or cross-shard orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardMessage`), 64-byte `CompactResp`, command dispatch | Wiring a `Command` into shard execution |
| `src/table.rs`, `src/compact.rs`, `src/packedset.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), data types, LRU/LFU | Data-structure commands, TTLs, memory layout (Issue #5) |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | RDB v11 save/load, AOF persistence, deterministic mutation encoding (`command_to_resp`) | Any new mutating command or RDB/AOF change |
| `src/replication.rs` | `PSYNC2`, parallel full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync (Issue #4) |
| `src/cluster.rs` | Gossip, `CLUSTER *`, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands & HA (Issues #2, #3) |
| `src/scripting.rs`, `src/acl.rs`, `src/telemetry.rs` | Lua 5.4 VM & Functions, ACL rules, `/metrics` & `/healthz`/`/readyz` probes | Scripting, security, HTTP observability |
| `src/tiering.rs`, `src/search.rs` | Per-shard NVMe tiering (`TierManager`), multi-shard HNSW vector search (`FT.*`) | Tiered storage or AI/vector features |

---

## Walkthrough: Adding a Redis Command End-to-End

To make this concrete, imagine you are adding either a cluster subcommand (`CLUSTER MYSHARDID`) or
a new key-level mutating command. Every command passes through the same six touchpoints:

**Step 1 — Parse the wire command (`src/resp.rs`).** Add a variant to `enum Command` (or extend an
existing subcommand enum) and parse it in `parse_command`. Always validate arity and argument types
up front using Redis's standard error wording (`ERR wrong number of arguments for '<cmd>' command`),
because official TCL suites assert exact error prefixes.

**Step 2 — Register metadata and ACL categories (`src/command_table.rs`, `src/acl.rs`).** Declare
the command's arity, flags (`readonly`, `write`, `fast`, `noscript`), key-spec positions, and ACL
categories (`@read`, `@write`, `@keyspace`, `@admin`, etc.). This automatically keeps `COMMAND`,
`COMMAND INFO`, `COMMAND DOCS`, and ACL user restrictions in sync.

**Step 3 — Route and execute (`src/connection/`, `src/router.rs`, `src/shard.rs`, `src/table.rs`).**
- For a **single-key command**, route via `router.target_shard_and_hash(key)` and implement the
  core logic on `RudisTable` (or `src/shard.rs`). If it's a hot single-key command, check whether
  it can participate in `src/connection/squash.rs` without flushing `remote_batches`.
- For a **server- or cluster-level command** with no key (like `CLUSTER MYSHARDID`), handle it
  directly in `src/connection/` or `src/cluster.rs` without hopping across shards.
- For a **multi-key command**, check `cross-shard-strict` semantics (documented in
  `docs/differences.md`) and batch remote keys per shard using `router.execute_remote_many` or
  `squash.rs` folding.

**Step 4 — Encode mutations deterministically for AOF & replication (`src/aof/encode.rs`).** This is
the single most important rule for write commands: **Rudis has no generic fallback serializer for
AOF or replication.** Every mutating command must have an explicit arm in `command_to_resp` that
re-encodes the command into its deterministic effect (for example, turning relative `EX 10` into
absolute `PEXPIREAT <ms>`, or turning random `SPOP` into `SREM <removed_member>`). If you forget
this step, standalone tests will pass while AOF restart and replication tests silently diverge!

**Step 5 — Respect RESP2 vs. RESP3 (`src/connection/resp_write.rs`).** Whenever your command
returns a map (`%N`), set (`~N`), floating-point double (`,`), or null (`_\r\n` vs `$-1\r\n`),
check `CURRENT_CLIENT_RESP3` so RESP3 SDKs like `redis-py 8` and `valkey-glide` decode it natively.

**Step 6 — Test at the right layer.** Add a fast unit test in the module's `tests.rs` and an
end-to-end TCP test in `tests/e2e_commands.rs` (or `tests/e2e_cluster.rs` / `tests/e2e_replication.rs`).
If Redis has a TCL suite covering the feature, run that suite directly against your release build.

---

## Five Engineering Invariants That Reviewers Strictly Enforce

Understanding *why* these five rules exist will save you multiple review round trips:

1. **Never block a Monoio shard event loop.** Every shard thread multiplexes hundreds or thousands
   of client connections on one `io_uring`/epoll loop. Calling `std::thread::sleep`, blocking
   `std::net`, or heavy synchronous file I/O inside a shard task stalls every other client on that
   core. Always use `monoio::time::sleep` or async I/O.
2. **Document every `unsafe` block with `// SAFETY:`.** The crate enables
   `#![deny(clippy::undocumented_unsafe_blocks)]`, so clippy will fail any undocumented `unsafe`.
   If your PR touches `src/compact.rs` or `src/smallhash.rs`, also run `scripts/miri_compact.sh`
   or `scripts/miri_smallhash.sh` to verify there is zero undefined behavior.
3. **Protect compile-time struct sizes.** `RudisEntry == 40 B`, `RudisValue == 16 B`,
   `CompactKey == 24 B`, and `CompactResp == 64 B` are compile-time assertions. Adding 8 bytes to
   `RudisEntry` adds +80 MB across 10 million keys.
4. **Never hide a real bug in `scripts/tcl_skips/`.** Skip entries are exclusively for documented
   architectural differences (like no `fork()`), with a clear comment explaining why.
5. **One logical change per commit, with Conventional Commit headers.** Keep commits focused
   (`feat(cluster): ...`, `fix(commands): ...`, `perf(table): ...`) so `git bisect` and
   `--pre-push` per-commit checks stay fast and clean.

---

## Your Local Dev & Verification Loop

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

Ready to pick up your first issue? Browse [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue)
and [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) on GitHub —
**Issue #1** (`CONFIG GET` gaps) and **Issue #2** (`CLUSTER MYSHARDID`) are self-contained,
well-scoped first PRs, and the automated PR Pre-Review workflow will check your branch as soon as
you open it.
