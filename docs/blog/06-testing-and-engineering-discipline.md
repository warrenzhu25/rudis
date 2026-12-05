> **Language:** **English** | [中文](zh-CN/06-testing-and-engineering-discipline.md)

# Part 6: Testing a Database Like It Owes You Money

*Part 6 of [How Rudis Works Internally](README.md).*

Any in-memory database can produce a flattering 5-second `memtier_benchmark` screenshot. Spin up a
few threads, pre-populate a hash map, return `OK` to `SET` and a buffer to `GET`, and the bar chart
will look impressive. The hard part of database engineering is earning the right to be trusted at
3 AM: proving that a `kill -9` never loses an acknowledged write, that a replica never silently
diverges after an atomic slot migration, that an adversarial RESP packet cannot panic a shard, and
that a routine refactor didn't quietly regress `GET` latency by 8%.

In this sixth part of the series, we walk through *why* testing a thread-per-core, `io_uring`-based
Redis-compatible database is uniquely tricky, how we built a **5-layer verification pyramid** to
catch each class of bug, how every commit travels through our `staging` → `ci_nightly.sh` → `main`
promotion pipeline, how we cut full local CI from **85 minutes to ~16–20 minutes** using Linux
network and PID namespaces, and how moving GitHub Actions from QEMU emulation to native ARM64
runners cut multi-arch releases — including live `docker run` and `kind` Kubernetes failover smoke
tests — from **87 minutes to 6 minutes**.

---

## Why Testing an `io_uring` Thread-per-Core Database Is Uniquely Hard

Traditional single-threaded Redis has one huge testing advantage: determinism. Every command runs
to completion on a single event loop in strict arrival order. Once you move to a shared-nothing,
thread-per-core engine running on Linux `io_uring`, four distinct classes of bugs appear that
ordinary unit tests simply cannot see:

1. **Wire-protocol and client-SDK edge cases.** Redis compatibility is not just implementing `GET`
   and `SET`. Real clients speak both RESP2 and RESP3, pipeline arbitrary combinations of commands,
   negotiate `HELLO 3`, parse exact error prefixes, and expect subtle behaviors from `SENTINEL`,
   `CLUSTER`, Lua, and ACLs. A minor framing mistake that passes your own Rust test client can crash
   `redis-py 8` on its very first connection.
2. **Cross-shard concurrency and timing races.** In Rudis, keys are partitioned across cores, and
   multi-key commands or cluster migrations hop across shard mailboxes without global locks. Under
   heavy pipelining or parallel test load, subtle races surface — like a 1 ms deadline rounding skew
   or a message ordering edge case between a local fast path and a remote shard batch.
3. **Crash-recovery and replication durability.** Because Rudis avoids `fork()`, snapshots, AOF
   rewrites, `PSYNC2` full syncs, and Atomic Slot Migration (ASM) all rely on careful in-process
   state machines and deterministic mutation encoding. A bug here rarely fails a single-node test;
   it only shows up when you kill a primary mid-write, restart from AOF, or compare `DEBUG DIGEST`
   between a primary and its replicas hours later.
4. **Silent performance regressions.** At millions of operations per second, performance bugs are
   invisible to functional tests. One accidental `Vec` reallocation, one extra heap allocation on
   the `GET` hot path, or one unintended lock acquisition can shave 5–10% off throughput without
   breaking a single assertion.

No single test suite catches all four failure modes. Unit tests miss wire framing; protocol tests
miss multi-hour races; chaos soaks miss a 6% CPU regression. So instead of relying on one giant
suite, Rudis stacks **five complementary verification layers**.

---

## The 5-Layer Verification Pyramid

| Layer | What Runs | Bugs It Actually Caught |
|---|---|---|
| **1. Rust Unit, E2E & Miri** | 811 unit tests + cross-thread & e2e suites on both `io_uring` and `epoll` + Miri on `compact.rs`/`smallhash.rs` | UB in `unsafe` code, `io_uring` vs. `epoll` edge cases, allocator/lifecycle regressions |
| **2. 89 Unmodified Redis/Valkey TCL Suites** | Data types, Lua, functions, ACLs, eviction, `WAITAOF`, RDB/AOF, `PSYNC2`, Cluster failover, ASM (`scripts/ci_local.sh`) | 3.5 MiB `slowlog` leak (`unit/lazyfree`), `SELECTDB` leaking into ASM streams, 1 ms deadline skew |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` × 13 scenarios | `redis-py 8` RESP3 `%N` Sentinel map crash, `slave_for` `READONLY` behavior |
| **4. 24/7 Chaos Soak & Fuzzing** | 6-node cluster soak (`soak_cluster.py`) + 1M+2R HA chaos (`soak_ha.py`) + parser fuzzing (`RESP`, `RESTORE`, RDB/AOF, cluster bus) | Failover races, `KNN 2^63` OOM parser bug, replica divergence checks via `DEBUG DIGEST` |
| **5. Automated `memtier` A/B Gate** | `scripts/check_perf_regression.py` compares candidate vs. `origin/main` in interleaved rounds before promotion | Accidental hot-path heap allocations, lock contention, `Vec` doubling slowdowns |

Let's walk through what each layer actually tests and why it earned its place in the pyramid.

### Layer 1: Rust Unit Tests, Dual-Driver E2E, and Miri

The base of the pyramid is fast, deterministic Rust testing: **811 unit tests** covering data
structures, RESP parsing, AOF encoding, cluster state machines, and storage internals, paired with
cross-thread and TCP end-to-end integration suites (`e2e_commands`, `e2e_cluster`,
`e2e_replication`, `e2e_persistence`, `e2e_memory`).

Two details make Layer 1 unusually thorough:

- **Dual I/O driver coverage (`io_uring` + `epoll`).** Rudis runs on Monoio's `io_uring` backend in
  production on modern Linux kernels, and falls back to the legacy `epoll` driver on older kernels
  or restricted containers. Every full CI run executes the release E2E suite on `io_uring` *and* the
  debug/coverage E2E suite on `epoll`. Buffer ownership rules, cancellation behavior, and readiness
  edge cases differ subtly between `io_uring` completion-based I/O and `epoll` readiness-based I/O;
  testing both catches driver-specific bugs before users ever see them.
- **Miri on hand-tuned `unsafe` memory layouts.** As we covered in Part 2, Rudis packs keys and
  small hashes tightly to keep memory overhead below Valkey. Whenever someone touches
  `src/compact.rs` or `src/smallhash.rs`, we run `scripts/miri_compact.sh` and
  `scripts/miri_smallhash.sh` under Rust's Miri interpreter to verify strict provenance, alignment,
  and aliasing rules — catching undefined behavior that might otherwise pass tests on x86_64 and
  only explode under LTO or ARM64.

### Layer 2: 89 Unmodified Redis/Valkey TCL Suites (and the `scripts/tcl_skips/` Discipline)

Writing your own compatibility tests has a built-in blind spot: you naturally test the edge cases
you remembered to implement. The real honesty test for a Redis-compatible database is running
Redis's and Valkey's **own** battle-tested TCL suite — **89 unmodified suites** covering every data
type, Lua scripting, Functions, ACLs, eviction policies, `WAITAOF`, RDB/AOF recovery, `PSYNC2`
replication, Cluster failover, and Atomic Slot Migration (ASM).

These suites have repeatedly caught subtle bugs that our own tests missed:
- A **3.5 MiB per-entry `slowlog` memory leak** surfaced by `unit/lazyfree` (covered in Part 2).
- A **`SELECTDB` command leaking into ASM migration streams**, breaking slot import consistency.
- A **1 ms deadline rounding skew** that only manifested when multiple suites ran concurrently
  under tight CPU scheduling.

Borrowing an upstream test suite is only honest if you refuse to cheat when tests fail. That is why
Rudis enforces the **`scripts/tcl_skips/` discipline**: every skipped test lives in
`scripts/tcl_skips/` with a written comment directly above it explaining the **architectural**
reason it does not apply — for example, tests that `kill` a forked `BGSAVE` child process (Rudis
has no `fork()`), or tests for unreleased Redis types (`ARSET`). If a test fails because Rudis's
behavior is wrong, it is never skipped; it stays red until fixed.

### Layer 3: Real Clients Catch Real Wire Bugs (7-SDK Compatibility Matrix)

The official TCL suites are indispensable, but they have one major limitation: they speak RESP2
through Redis's custom TCL client. Production applications don't use TCL — they use opinionated,
battle-hardened client libraries that negotiate RESP3 by default, pool connections aggressively,
cache cluster topology, and run Sentinel discovery state machines.

To close that gap, we maintain `scripts/client_compat/run.py`, which runs **13 end-to-end
scenarios** against **7 mainstream SDKs** across four ecosystems:

- **Python:** `redis-py 8.1`
- **Go:** `go-redis v9.23`
- **Node.js:** `ioredis 5.6`, `node-redis 5.5`
- **Java:** `jedis 5.2`, `lettuce 6.5`
- **Valkey official Rust-backed client:** `valkey-glide 1.3`

This matrix paid for itself immediately. The very day we added built-in Sentinel HA to the matrix,
`redis-py 8.1` blew up on connect: it negotiates RESP3 by default and expects `SENTINEL` discovery
entries as RESP3 `%N` maps rather than RESP2 `*2N` flat arrays. It also exposed subtle `slave_for`
`READONLY` expectations. Fixing the RESP3 map encoding took 6 lines of Rust — and saved every
future Python user from hitting a crash on day one.

### Layer 4: Adversarial Parser Fuzzing & 24/7 Continuous Chaos Soak

Functional tests check what happens when everything goes right (or fails politely in a scripted
way). Layer 4 checks what happens when inputs are hostile and nodes die unpredictably for hours on
end.

- **Adversarial parser fuzzing (`scripts/run_fuzz_tests.sh`):** Runs `cargo test --test
  test_fuzz_parsers` to hammer Rudis's `RESP` (RESP2/RESP3), `RESTORE`, RDB/AOF, JSONPath,
  RediSearch query, and cluster bus parsers with thousands of mutated frames, truncated buffers, and
  extreme integer lengths. The invariant is simple: **zero panics, zero OOM crashes**. This layer
  caught a classic parser vulnerability where a crafted `KNN 2^63` vector query attempted to
  pre-allocate an absurd buffer before bounds-checking.
- **1M+2R HA chaos (`scripts/soak_ha.py`):** Continuously drives reads and `WAIT 1` writes against a
  3-node built-in Sentinel HA topology while repeatedly killing primaries and verifying automatic
  failover, `/readyz/master` readiness transitions, and zero lost acknowledged writes.
- **24/7 continuous 6-node cluster soak (`scripts/soak_continuous.sh` + `scripts/soak_cluster.py`):**
  Rather than running soak tests once before a release, Rudis runs a continuous soak daemon in the
  background that follows `origin/main`. Every **6-hour segment**, `soak_continuous.sh` fetches the
  latest `origin/main`, builds it in its own detached git worktree, and launches a 6-node cluster
  under continuous `memtier` traffic plus periodic chaos events.
  - To ensure the soak never interferes with local CI or benchmarks (and vice versa), it is pinned
    to dedicated physical cores **24–31 (CCX 3)**, which CI and perf A/B explicitly leave alone.
  - At the end of every 6-hour segment, it parses `report.md` and records a pass/fail verdict
    checking: zero anomalies, **zero lost counter increments**, zero large-value checksum
    mismatches, exact **`DEBUG DIGEST` equality** across every primary/replica pair, last-hour probe
    p99 latency, and the post-warmup `used_memory` trend in MB/h (catching slow memory leaks that
    would never show up in a 10-minute test).

### Layer 5: Automated `memtier` A/B Regression Gate (`--perf-ab`)

Performance regressions are notoriously hard to gate in CI because absolute throughput numbers drift
with kernel updates, CPU turbo boost thermals, and background host load. Comparing today's build
against a static JSON number from last month produces either constant false alarms or thresholds so
loose they miss real 10% regressions.

Rudis solves this with `scripts/check_perf_regression.py` (invoked via
`scripts/ci_local.sh --perf-ab <base> <tip>`), which runs an **automated interleaved A/B test**
between the candidate commit and `origin/main`:

1. **Alternating launches eliminate host drift.** Both binaries are built in clean worktrees and
   launched back-to-back in alternating order (A then B, then B then A), waiting between launches
   until background host activity settles. Any thermal or OS drift hits both builds equally.
2. **CPU-time mode (`--cpu`) beats raw throughput noise.** Raw throughput can easily swing 10–40%
   CV on a shared development box. In `--cpu` mode, the gate instead measures the server's total
   CPU time (`user + sys`) to execute a fixed number of `SET` and `GET` requests, taking the
   minimum of three runs per launch across **6 to 24 alternating rounds** until the per-round mean
   is at least two standard errors away from the **5% regression threshold**
   (`--max-cpu-increase-pct`). Even on a moderately busy machine, this cleanly resolves **2–3%
   regressions** — catching accidental hot-path heap allocations, lock contention, or `Vec`
   doubling slowdowns before they ever reach `main`.
3. **Explicit `INCONCLUSIVE` verdicts.** If host contention keeps variance too high to make a
   statistically sound call (e.g., >8% CV in throughput mode), the gate refuses to rubber-stamp the
   build and reports `INCONCLUSIVE` instead of guessing.

---

## How a Commit Reaches `main`: The Staging-to-Main Promotion Pipeline

Developers never push straight to `origin/main`. Every change flows through an automated,
multi-stage gate where fast checks protect developer velocity and heavy verification runs
asynchronously overnight before `main` moves forward:

```text
  Developer Commit(s)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. Local Pre-Push Gate: scripts/ci_local.sh --pre-push              │
  │    Per-commit: cargo fmt, clippy (both feature sets),               │
  │                811 unit tests, compile all test targets (~1m/commit)│
  └─────────────────────────────────────────────────────────────────────┘
         │  (exit 0)
         ▼
  git push origin staging
         │
         ├──────────────────────────────────────────────┐
         ▼                                              ▼
  ┌──────────────────────────────────────────┐   ┌────────────────────────────┐
  │ 2a. Nightly Cron: scripts/ci_nightly.sh  │   │ 2b. GitHub Actions CI      │
  │                                          │   │     (.github/workflows/    │
  │  • Full local CI (~16–20 min):           │   │      ci.yml) on same SHA   │
  │    Build once → 5 parallel lanes in      │   └────────────────────────────┘
  │    Linux net/PID namespaces:             │                 │
  │     [1] release (io_uring unit+e2e)      │                 │
  │     [2] coverage (debug epoll+llvm-cov)  │                 │
  │     [3] tcl-core                         │                 │
  │     [4] tcl-repl                         │                 │
  │     [5] tcl-persist-cluster              │                 │
  │  • Perf A/B gate (--perf-ab vs main):    │                 │
  │    interleaved memtier / CPU A/B check   │                 │
  └──────────────────────────────────────────┘                 │
         │  (100% pass)                                        │ (completed success)
         └──────────────────────┬──────────────────────────────┘
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Fast-Forward Promotion: git push origin <sha>:main               │
  │    (refused unless main is a strict ancestor of <sha>)              │
  └─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 24/7 Continuous Cluster Soak: scripts/soak_continuous.sh         │
  │    Back-to-back 6h segments of 6-node soak_cluster.py on CCX 3      │
  └─────────────────────────────────────────────────────────────────────┘
```

If `ci_nightly.sh` fails on a commit, it writes a `FAILED-<sha>` summary (tailing the last 40 lines
of the log) into `$HOME/ci-nightly/` so it is the first thing you see the next morning, and
`origin/main` stays untouched on the last known-good commit.

---

## Cutting Local CI from 85 Minutes to ~16–20 Minutes

A test suite that takes 85 minutes gets bypassed. Earlier in Rudis's life, running the full build,
Rust E2E suites, coverage report, and all 89 Redis TCL suites serially took nearly an hour and a
half — far too slow to run regularly, and painful when debugging a late-stage failure.

We cut `scripts/ci_local.sh` down to **16–20 minutes** through three concrete engineering changes:

1. **Clean worktree, `flock` serialization, and build-once fan-out:** `ci_local.sh` checks out the
   target revision into a dedicated detached worktree (`target/ci-worktree`) protected by `flock`
   so it never touches your active working directory. It compiles the release binary, release test
   executables (sorted longest-running first: `e2e_replication`, `e2e_persistence`, `e2e_memory`,
   `e2e_commands`, `e2e_cluster`), and the `cargo-llvm-cov` coverage build up front, then fans out
   **5 concurrent lanes**: `release` (`io_uring` unit + cross-thread + E2E), `coverage` (debug
   legacy `epoll` driver + coverage report), `tcl-core`, `tcl-repl`, and `tcl-persist-cluster`.
2. **Linux network + PID namespaces on disjoint CPU cores:** Running five Redis test suites in
   parallel on a single host used to be a nightmare of hardcoded TCP port collisions and `pkill`
   accidentally killing sibling lanes' servers. `ci_local.sh` solves this with two lightweight
   namespace wrappers:
   - `netns()` (`unshare -rn`) gives each Rust E2E binary its own private loopback network
     namespace so fixed ports never clash, while keeping host PIDs distinct so parallel release and
     coverage runs never collide on `/tmp/*_<pid>` temp paths.
   - `tcl_netns()` (`unshare -rnpf --mount-proc`) gives each TCL lane both a private network
     namespace *and* a private PID namespace, pinned to disjoint physical CPU cores. Cross-lane
     interference vanished completely, orphaned `redis-cli` or `rudis` processes are automatically
     reaped by the kernel the instant a lane exits — and running under realistic multi-core
     contention even surfaced real timing bugs (like that 1 ms deadline rounding skew) that slow
     serial runs had masked.
3. **Change-aware series gating:** When running `--series` or `--pre-push`, `ci_local.sh` inspects
   what actually changed: docs-only commits skip heavy test lanes, workflow-only commits run YAML
   validation, and `--perf-ab` only triggers when `src/` changed (with `CI_FULL=1` available to
   force everything).

---

## Cutting Multi-Arch Releases from 87 Minutes to 6 Minutes (with Live `kind` Verification)

Shipping a database isn't just passing unit tests — it's proving that the exact binaries, Docker
images, and Helm charts a user copies from `README.md` actually work on both `x86_64` and `ARM64`.

When we first added multi-arch (`linux/amd64` + `linux/arm64`) GHCR Docker publishing to
`.github/workflows/release.yml`, it used QEMU user-mode emulation to compile Rust for `arm64` on an
`x86_64` runner. It worked — and took **1 hour 26 minutes and 49 seconds**. Waiting nearly an hour
and a half for every tag makes hotfixes miserable.

Switching `release.yml` to **native GitHub runners** (`ubuntu-22.04` for `x86_64-linux-gnu` and
`ubuntu-24.04-arm` for `aarch64-linux-gnu`) turned that 87-minute marathon into a **6 minute 32
second** pipeline:

1. **`build` (parallel, ~4m20s):** Compiles fat-LTO release binaries natively on `x86_64` and
   `ARM64` in parallel and packages `.tar.gz` + `.sha256` release assets.
2. **`release` (12s):** Extracts the version's changelog section from `CHANGELOG.md` and publishes
   the GitHub Release.
3. **`docker-build` + `docker-merge` (~45s cached) & `helm` (11s):** Builds `linux/amd64` and
   `linux/arm64` images natively, merges them into a unified OCI multi-arch index on `ghcr.io` via
   `docker buildx imagetools create`, and pushes the OCI Helm chart to
   `oci://ghcr.io/warrenzhu25/charts/rudis`.
4. **`smoke-e2e` (1m03s):** Runs the *exact* user-facing commands from `README.md` on a fresh
   runner before declaring the release healthy:
   - Pulls `ghcr.io/warrenzhu25/rudis:v0.1.0`, runs `docker run -p 6379:6379 -p 9121:9121`, and
     verifies non-root UID `1000`, `SET`/`GET` on port 6379, and HTTP 200 on `/healthz`, `/readyz`,
     and `/metrics`.
   - Spins up a live **`kind` Kubernetes cluster**, runs `helm install` directly from our published
     OCI chart in both `standalone` mode and **3-Pod `mode=ha`**, then force-deletes the primary
     (`kubectl delete pod rudis-ha-0 --grace-period=0 --force`) and asserts automatic replica
     promotion, `/readyz/master` readiness flip, and zero lost `WAIT 1` writes.

That `smoke-e2e` job paid for itself on its very first run: it immediately caught a `Dockerfile`
bug where `--metrics-bind 127.0.0.1` prevented Docker port-forwarding and Kubernetes probes from
reaching `/metrics` and `/healthz` from outside the container — catching it before anyone outside
the repo ever pulled the image.

---

## Takeaways

Testing is not a phase you bolt on after the engine works — it *is* the product. Stacking Rust unit
tests + Miri, dual-driver E2E, 89 unmodified Redis/Valkey TCL suites, 7 real client SDKs, 24/7
chaos soaks, interleaved `memtier`/CPU A/B gates, and live `docker run` + `kind` failover smoke
tests turns every ambitious refactor from a gamble into a routine check.

Ready to contribute your first PR? Head to [Part 7: Contributor's Map — Codebase Layout, Adding a
Command End-to-End, and Invariants](07-contributing-guide-and-codebase-map.md).
