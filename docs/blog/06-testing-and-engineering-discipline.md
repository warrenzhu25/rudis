> **Language:** **English** | [中文](zh-CN/06-testing-and-engineering-discipline.md)

# Part 6: Testing a Database Like It Owes You Money

*Part 6 of [How Rudis Works Internally](README.md).*

Any fast database can win a 5-second `memtier` screenshot. The hard part is making sure it doesn't
drop acknowledged writes during a `kill -9`, diverge after a slot migration, or break `redis-py`
on RESP3.

This final part explains the 5-layer verification pyramid that gates every Rudis release, and how
we made both CI and multi-arch releases fast enough to actually run on every change.

---

## 1. The 5-Layer Verification Pyramid

| Layer | What Runs | What It Catches |
|---|---|---|
| **1. Rust Unit & E2E** | 811 unit tests + cross-thread & e2e suites (both `io_uring` and `epoll` drivers) + Miri on `compact`/`smallhash` | Logic regressions, UB in `unsafe` blocks, `io_uring` vs `epoll` divergence |
| **2. Redis/Valkey TCL Suites** | **89 unmodified official TCL suites** (`scripts/ci_local.sh`). Every skipped test requires a written architectural reason in `scripts/tcl_skips/`. | 15 years of subtle Redis semantics (eviction, `WAITAOF`, `PSYNC2`, ASM, ACLs, Lua, lazyfree) |
| **3. 7-SDK Compatibility Matrix** | `redis-py 8.1`, `go-redis v9.23`, `ioredis 5.6`, `node-redis 5.5`, `valkey-glide 1.3`, `jedis 5.2`, `lettuce 6.5` across 13 scenarios (`strings`..`cluster`, `unixsocket`, `sentinel`) | Real client RESP2/RESP3 framing quirks (like `redis-py 8`'s RESP3 `%N` Sentinel map expectation) |
| **4. Continuous Chaos Soak + Fuzzing** | 24/7 6-node cluster soak (`soak_cluster.py`: steady load + failovers + reshard + ASM + `kill -9` + `DEBUG DIGEST` check) + 1M+2R HA chaos (`soak_ha.py`) + parser fuzzing (`RESP`, `RESTORE`, RDB/AOF, cluster bus) | Rare races, memory leaks, lost acknowledged writes, crash-on-untrusted-input |
| **5. Automated `memtier` Perf A/B Gate** | `scripts/check_perf_regression.py` compares every candidate against current `origin/main` before promotion | Accidental hot-path regressions (allocations, extra hops, lock contention) |

---

## 2. Cutting Local CI from 85 Minutes to ~16–20 Minutes

A test suite that takes 85 minutes gets skipped. We cut full local CI (`scripts/ci_local.sh --full`)
from **85 minutes to ~16–20 minutes** by:
1. Building release, test, and coverage binaries once up front.
2. Fanning out **5 parallel lanes** (`release` io_uring, `coverage` legacy driver, `tcl-core`,
   `tcl-repl`, `tcl-persist-cluster`), each inside its own Linux **network namespace + PID
   namespace** pinned to disjoint CPU cores so parallel Redis test servers never collide on ports
   or `pkill` each other.
3. Gating `origin/main` behind `scripts/ci_nightly.sh`: developers push to `origin/staging`, and
   `origin/main` only fast-forwards after all 5 CI lanes AND the `memtier` A/B pass.

---

## 3. Cutting Multi-Arch Releases from 87 Minutes to 6 Minutes (and Testing `docker run` + `kind` Live)

Our first multi-arch GHCR release used QEMU emulation to build `linux/arm64` on an x86_64 runner —
it took **1 hour 26 minutes**.

Switching `.github/workflows/release.yml` to **native runners** (`ubuntu-22.04` for
`x86_64-linux-gnu`, `ubuntu-24.04-arm` for `aarch64-linux-gnu`) and merging the OCI manifest via
`docker buildx imagetools create` cut the entire release — native dual-arch fat-LTO binaries,
GitHub Release, multi-arch GHCR Docker image, and OCI Helm chart (`oci://ghcr.io/warrenzhu25/charts/rudis`)
— down to **6 minutes 32 seconds**!

Better yet, `release.yml` ends with a live **`smoke-e2e` job** that literally runs what's in our
`README.md`:
1. `docker run ghcr.io/warrenzhu25/rudis:v0.1.0` → verifies non-root UID 1000, `SET`/`GET` on 6379,
   and `/healthz`, `/readyz`, `/metrics` on 9121. *(This immediately caught `--metrics-bind 127.0.0.1`
   in `Dockerfile` before launch!)*
2. Spins up a **`kind` Kubernetes cluster**, runs `helm install` from our published OCI chart in
   both `standalone` mode and 3-Pod `mode=ha` (force-deleting `rudis-ha-0` and verifying automatic
   master promotion and zero data loss).

---

## Where to Go Next

- **Try Rudis in 5 seconds:** `docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0`
- **Dive into source-level specs:** [`docs/internal/`](../internal/)
- **Check exact Redis behavioral differences:** [`docs/differences.md`](../differences.md)
- **Run the examples:** [`examples/`](../../examples/)
