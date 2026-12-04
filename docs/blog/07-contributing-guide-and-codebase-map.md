> **Language:** **English** | [中文](zh-CN/07-contributing-guide-and-codebase-map.md)

# Part 7: Contributor's Map — Codebase Layout, Adding a Command End-to-End, and Invariants

*Part 7 of [How Rudis Works Internally](README.md).*

Parts 1–6 explain *how* Rudis works. This guide gives you everything you need to **make your first
PR** without hunting through 100k lines of Rust.

---

## 1. Codebase Map (`src/` at a Glance)

| Path | What It Owns | When You Touch It |
|---|---|---|
| `src/main.rs`, `src/server.rs` | CLI flags, shard thread spawning, `io_uring`/epoll boot, background timers, TLS `SIGHUP` | New CLI/startup option or server lifecycle hook |
| `src/config.rs`, `src/connection/config.rs` | `rudis.conf` parser, `CONFIG GET/SET/REWRITE`, `CONFIG_SET_DIRECTIVES` | Adding/fixing a config parameter (e.g. Issue #1) |
| `src/resp.rs` | Zero-copy RESP2/RESP3/Memcached parser & `Command` enum | Adding a new command or argument flag |
| `src/connection/client_loop.rs`, `squash.rs`, `resp_write.rs` | Client read/write loop, pipeline squashing (`remote_batches`), RESP2/RESP3 reply encoding | Fast-path batching, RESP3 framing, client limits |
| `src/router.rs` | Key hashing, cross-shard mesh (`execute_remote*`), lock-free `MGET`/`MSET` (`XShardWriteGuard`), Pub/Sub fan-out | Multi-key or cross-shard command orchestration |
| `src/shard.rs` | Per-shard actor loop (`ShardMessage`), `CompactResp` (64 B), command dispatch | Wiring a new `Command` to shard execution |
| `src/table.rs`, `src/compact.rs`, `src/packedset.rs`, `src/zindex.rs` | `RudisFlatTable` (DashTable), `CompactKey` (24 B), `CompactStr` (16 B), data structures, LRU/LFU eviction | Data-type logic, TTL, memory layout (e.g. Issue #5) |
| `src/aof.rs`, `src/aof/encode.rs`, `src/redis_rdb.rs` | RDB v11 save/load, AOF persistence, deterministic mutation re-encoding (`command_to_resp`) | Any new mutating command or persistence format |
| `src/replication.rs` | `PSYNC2`, parallel full sync, dual-channel replication, `RdbSpool` (`memfd_create`), `WAIT`/`WAITAOF` | Replication protocol or failover sync (e.g. Issue #4) |
| `src/cluster.rs` | Gossip, `CLUSTER *` commands, `MOVED`/`ASK`, ASM (`CLUSTER MIGRATION`), built-in Sentinel HA | Cluster commands or HA (e.g. Issues #2, #3) |
| `src/scripting.rs`, `src/acl.rs`, `src/telemetry.rs` | Lua 5.4 VM & Functions, ACL users/rules, `/metrics` & `/healthz`/`/readyz` probes | Scripting, security, or HTTP observability |
| `src/tiering.rs`, `src/search.rs` | Per-shard NVMe tiering (`TierManager`), HNSW vector search (`FT.*`) | Tiered storage or AI/vector features |

---

## 2. Walkthrough: Adding a New Redis Command End-to-End

Suppose you want to add a new command (or implement a missing subcommand like `CLUSTER MYSHARDID`
in Issue #2). Here is the exact checklist of places to touch:

1. **Parse it (`src/resp.rs`):**
   - Add a variant to `enum Command` (or extend an existing subcommand variant).
   - Parse its arguments in `parse_command` (validate arity and types; return standard Redis errors
     like `ERR wrong number of arguments for '<cmd>' command`).
2. **Register metadata & ACLs (`src/command_table.rs` / `src/acl.rs`):**
   - Register arity, flags (`readonly` / `write` / `fast`), key positions, and ACL categories so
     `COMMAND`, `COMMAND DOCS`, `COMMAND INFO`, and `ACL` rules automatically know about it.
3. **Route & execute (`src/connection/squash.rs`, `src/router.rs`, `src/shard.rs`, `src/table.rs`):**
   - **Single-key command:** route by `router.target_shard_and_hash(key)` and implement the
     operation on `RudisTable` (or `src/shard.rs`).
   - **Server/cluster-level command (no key):** handle directly in `src/connection/` or
     `src/cluster.rs`.
   - **Multi-key command:** check `cross-shard-strict` behavior (see `docs/differences.md`) and
     batch per shard via `router.execute_remote_many` or `squash.rs`.
4. **Replicate & persist if mutating (`src/aof/encode.rs`):**
   - Every mutating command **must** have an explicit deterministic encoding in `command_to_resp`
     (e.g. convert relative TTLs like `EX 10` to absolute `PEXPIREAT`). There is no automatic
     fallback — if you skip this step, AOF and replicas will silently miss the write!
5. **Handle RESP2 vs. RESP3 replies (`src/connection/resp_write.rs`):**
   - Check `CURRENT_CLIENT_RESP3` when returning maps (`%N`), sets (`~N`), doubles (`,`), or nulls
     (`_\r\n` vs `$-1\r\n`).
6. **Add tests:**
   - Unit test in the module's `tests.rs` + end-to-end TCP test in `tests/e2e_commands.rs` (or
     `tests/e2e_cluster.rs` / `tests/e2e_replication.rs`).
   - If an official Redis TCL test covers it, run that suite directly (see §4).

---

## 3. Five Golden Engineering Invariants

Reviewers and CI strictly enforce these five rules:

1. **Never block a Monoio shard event loop:** Don't call `std::thread::sleep`, blocking `std::net`,
   or heavy synchronous disk I/O on a request-handling shard task — use `monoio::time::sleep` or
   async I/O so one slow client never stalls thousands of others on the same core.
2. **Every `unsafe` block needs a `// SAFETY:` comment:** `#![deny(clippy::undocumented_unsafe_blocks)]`
   is enabled crate-wide. If you touch `src/compact.rs` or `src/smallhash.rs`, also run
   `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh`.
3. **Preserve compile-time struct sizes:** `RudisEntry == 40 B`, `RudisValue == 16 B`,
   `CompactKey == 24 B`, `CompactResp == 64 B`. Any accidental growth multiplies across tens of
   millions of keys.
4. **Never hide bugs in `scripts/tcl_skips/`:** Only skip a Redis TCL test for a documented
   architectural difference (e.g., no `fork()`), with a written explanation directly above the test
   name.
5. **One logical change per commit, Conventional Commit headers:** e.g. `feat(cluster): ...`,
   `fix(commands): ...`, `perf(table): ...`.

---

## 4. Running Tests & Benchmarks Locally

```bash
# 1. Fast dev loop (formatting, clippy, 811 unit tests — ~10s)
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. Run a specific end-to-end test file
cargo build --bin rudis
cargo test --test e2e_commands -- test_name
cargo test --test e2e_replication -- --test-threads=1

# 3. Run an official Redis TCL suite against your release build
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. Run the pre-push gate before opening your PR
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

Ready to dive in? Check the [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue)
and [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) lists on GitHub —
Issues **#1** (`CONFIG GET` gaps) and **#2** (`CLUSTER MYSHARDID`) are great first PRs.
