> **Language:** **English** | [中文](zh-CN/06-testing-and-engineering-discipline.md)

# Part 6: Testing a Database Like It Owes You Money

*Part 6 of [How Rudis Works Internally](README.md).*

Any in-memory database can produce a flattering 5-second `memtier_benchmark` screenshot. The hard
part of database engineering is earning the right to be trusted at 3 AM: proving that a `kill -9`
never loses an acknowledged write, that a replica never silently diverges after an atomic slot
migration, that an adversarial RESP packet cannot panic a shard, and that a performance refactor
didn't quietly regress `GET` latency by 8%.

In this sixth part of the series, we walk through the **5-layer verification pyramid** that gates
every commit to Rudis's `main` branch, how we cut full local CI from **85 minutes to ~16–20
minutes** using Linux network and PID namespaces, and how moving GitHub Actions from QEMU emulation
to native ARM64 runners cut multi-arch releases — including live `docker run` and `kind` Kubernetes
failover smoke tests — from **87 minutes to 6 minutes**.

---

## The 5-Layer Verification Pyramid

No single test layer catches every class of database bug. Unit tests miss protocol framing;
protocol tests miss long-running races; chaos soaks miss subtle performance regressions. Rudis
stacks five complementary layers:

| Layer | What Runs | Bugs It Actually Caught |
|---|---|---|
| **1. Rust Unit, E2E & Miri** | 811 unit tests + cross-thread & e2e suites on both `io_uring` and `epoll` + Miri on `compact.rs`/`smallhash.rs` | UB in `unsafe` code, `io_uring` vs. `epoll` edge cases, allocator/lifecycle regressions |
| **2. 89 Unmodified Redis/Valkey TCL Suites** | Data types, Lua, functions, ACLs, eviction, `WAITAOF`, RDB/AOF, `PSYNC2`, Cluster failover, ASM (`scripts/ci_local.sh`) | 3.5 MiB `slowlog` leak (`unit/lazyfree`), `SELECTDB` leaking into ASM streams, 1 ms deadline skew |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` × 13 scenarios | `redis-py 8` RESP3 `%N` Sentinel map crash, `slave_for` `READONLY` behavior |
| **4. 24/7 Chaos Soak & Fuzzing** | 6-node cluster soak (`soak_cluster.py`) + 1M+2R HA chaos (`soak_ha.py`) + parser fuzzing (`RESP`, `RESTORE`, RDB/AOF, cluster bus) | Failover races, `KNN 2^63` OOM parser bug, replica divergence checks via `DEBUG DIGEST` |
| **5. Automated `memtier` A/B Gate** | `scripts/check_perf_regression.py` compares candidate vs. `origin/main` in interleaved rounds before promotion | Accidental hot-path heap allocations, lock contention, `Vec` doubling slowdowns |

### The `scripts/tcl_skips/` Discipline
Borrowing Redis's own TCL suite is only honest if you refuse to cheat when tests fail. Every
skipped test in Rudis lives in `scripts/tcl_skips/` with a written comment directly above it
explaining the **architectural** reason it does not apply — for example, tests that kill a forked
`BGSAVE` child process (Rudis has no `fork()`), or tests for unreleased Redis types (`ARSET`). If
a test fails because Rudis's behavior is wrong, it is never skipped; it stays red until fixed.

### Real Clients Catch Real Wire Bugs
TCL tests speak RESP2 through Redis's custom TCL client. Real applications speak RESP3 through
opinionated SDKs. Maintaining `scripts/client_compat/run.py` across **7 mainstream SDKs**
(Python, Go, Node.js, Java, and Valkey's official Rust-backed `valkey-glide`) has repeatedly paid
for itself. The day we added built-in Sentinel HA to the matrix, `redis-py 8.1` immediately blew
up because it negotiates RESP3 by default and expects `SENTINEL` discovery entries as RESP3 `%N`
maps rather than RESP2 `*2N` arrays. Fixing that took 6 lines — and saved every future Python user
from hitting it on day one.

---

## Cutting Local CI from 85 Minutes to ~16–20 Minutes

A test suite that takes 85 minutes gets bypassed. Earlier in Rudis's life, running the full build,
Rust e2e suites, coverage report, and all 89 Redis TCL suites serially took nearly an hour and a
half.

We cut `scripts/ci_local.sh --full` down to **16–20 minutes** through three changes:

1. **Build once, fan out five parallel lanes:** `ci_local.sh` compiles the release binary, release
   test binaries, and coverage build up front, then launches 5 concurrent lanes: `release` (io_uring
   unit + cross-thread + e2e), `coverage` (debug legacy-driver + coverage report), `tcl-core`,
   `tcl-repl`, and `tcl-persist-cluster`.
2. **Isolate each lane in Linux network + PID namespaces pinned to disjoint cores:** Running five
   Redis test suites in parallel on one host used to be a nightmare of TCP port collisions and
   `pkill` killing sibling lanes' servers. Wrapping each TCL lane in its own Linux `unshare --net
   --pid --fork` namespace on disjoint CPU cores eliminated cross-lane interference completely —
   while surfacing real timing bugs (like a 1 ms deadline rounding skew) that single-threaded runs
   had masked.
3. **Staging-to-Main promotion (`scripts/ci_nightly.sh`):** Developers never push straight to
   `origin/main`. Every commit passes `--pre-push` (per-commit fmt, clippy, and 811 unit tests) and
   lands on `origin/staging`. `scripts/ci_nightly.sh` runs all 5 full CI lanes *plus* the automated
   `memtier` A/B against `origin/main`; only on a 100% pass does `origin/main` fast-forward.

---

## Cutting Multi-Arch Releases from 87 Minutes to 6 Minutes (with Live `kind` Verification)

When we first added multi-arch (`linux/amd64` + `linux/arm64`) GHCR Docker publishing to
`.github/workflows/release.yml`, it used QEMU user-mode emulation to compile Rust for `arm64` on
an `x86_64` runner. It worked — and took **1 hour 26 minutes and 49 seconds**.

Switching `release.yml` to **native GitHub runners** (`ubuntu-22.04` for `x86_64-linux-gnu` and
`ubuntu-24.04-arm` for `aarch64-linux-gnu`) turned that 87-minute marathon into a **6 minute 32
second** pipeline:

1. **`build` (parallel, ~4m20s):** Compiles fat-LTO release binaries natively on x86_64 and ARM64
   and packages `.tar.gz` + `.sha256` assets.
2. **`release` (12s):** Extracts the version's section from `CHANGELOG.md` and publishes the GitHub
   Release.
3. **`docker-build` + `docker-merge` (~45s cached) & `helm` (11s):** Builds `linux/amd64` and
   `linux/arm64` images natively, merges them into a unified OCI multi-arch index on `ghcr.io`
   via `docker buildx imagetools create`, and pushes the OCI Helm chart to
   `oci://ghcr.io/warrenzhu25/charts/rudis`.
4. **`smoke-e2e` (1m03s):** Runs the *exact* commands from our `README.md` on a fresh runner:
   - Pulls `ghcr.io/warrenzhu25/rudis:v0.1.0`, runs `docker run -p 6379:6379 -p 9121:9121`, verifies
     non-root UID `1000`, `SET`/`GET` on 6379, and HTTP 200 on `/healthz`, `/readyz`, and `/metrics`.
   - Spins up a **`kind` Kubernetes cluster**, runs `helm install` from our published OCI chart in
     both `standalone` mode and **3-Pod `mode=ha`** (force-deleting `rudis-ha-0` with
     `kubectl delete pod --grace-period=0 --force` and asserting automatic promotion, `/readyz/master`
     flip, and zero lost `WAIT 1` writes).

That `smoke-e2e` job paid for itself on its very first run by catching `Dockerfile`'s
`--metrics-bind 127.0.0.1` bug before anyone outside the repo ever pulled the image.

---

## Takeaways

Testing is not a phase you bolt on after the engine works — it *is* the product. Running Redis's
own 89 TCL suites, 7 real SDKs, 24/7 chaos soak, `memtier` A/B gates, and live `docker run` +
`kind` failover smoke tests turns every refactor from a gamble into a routine check.

Ready to contribute your first PR? Head to [Part 7: Contributor's Map — Codebase Layout, Adding a
Command End-to-End, and Invariants](07-contributing-guide-and-codebase-map.md).
