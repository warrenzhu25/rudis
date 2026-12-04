> **Language:** **English** | [中文](zh-CN/testing-a-database.md)

# Testing a Redis-Compatible Database Like It Owes You Money

Speed is the easy part to demo in a database. You spin up `memtier_benchmark`, saturate 16 cores, post a bar chart, and everyone argues about compiler flags in the comments.

Correctness is the price of admission. Nobody cares that your server does 5 million ops/sec if a failover drops acknowledged writes, a replica silently diverges after a slot migration, or a slowlog entry leaks 3.5 MiB every time a client sends a big `SADD`.

When I started building [Rudis](https://github.com/warrenzhu25/rudis) — a thread-per-core, Redis-compatible in-memory database in Rust on Linux `io_uring` — I ended up spending more engineering time on the test harness, chaos soak, and performance gates than on several of the data structures themselves. This post is about what broke, how the test infrastructure caught it, and what I wish I had set up on day one.

---

## 1. Borrowing Redis's Own Test Suite (and Refusing to Cheat)

Writing unit tests for your own database has a blind spot: you naturally test the behavior you *thought* you implemented, not the 15 years of edge cases clients rely on.

The best decision I made early on was running **89 of Redis/Valkey's own TCL test suites** against Rudis unmodified through a thin runner (`scripts/run_redis_test_suite.sh` and `scripts/run_redis_integration_suite.sh`). Not a hand-picked subset of `SET`/`GET` — data types, streams, Lua scripting, functions, ACLs, client eviction, `WAITAOF`, RDB/AOF persistence, PSYNC2 replication, Redis Cluster failover, and Redis 8.4's atomic slot migration (`CLUSTER MIGRATION`).

A few rules kept this honest:

- **Every skipped test needs a written reason in `scripts/tcl_skips/`.** If a test fails because Rudis doesn't `fork()` for `BGSAVE` or doesn't implement an unreleased Redis type, that's documented in one line next to the test name. If a test fails because Rudis is wrong, it stays unskipped until fixed.
- **No "works on my machine" timing hacks.** When `unit/lazyfree` flaked ~30% of the time in CI, it would have been easy to bump a sleep or skip it. Instead, digging in exposed **two real memory bugs**:
  1. `slowlog` cloned all 100,000 arguments of a slow `SADD`, copied them into a `Vec`, and called `.truncate(31)` *without* shrinking capacity — pinning **3.5 MiB per slowlog entry** until evicted.
  2. A 2 MiB client query buffer split by a 1.04 MiB command left 984 KiB behind, slipping just under the 1 MiB shrink threshold (`QUERY_BUF_KEEP_BYTES`) and staying pinned on the connection. Lowering the threshold to 512 KiB and flushing jemalloc's thread cache after lazyfree `UNLINK`/`FLUSH` made `unit/lazyfree` 100% deterministic.

### Real SDKs Catch What TCL Misses

Even 89 TCL suites aren't enough because real clients speak RESP3 and have opinions about wire framing. We run a **7-SDK compatibility matrix** (`redis-py 8.1`, `go-redis v9`, `ioredis 5`, `node-redis 5`, `valkey-glide 1.3`, `Jedis 5`, `Lettuce 6`) across 13 scenarios including Unix domain sockets and built-in Sentinel HA.

On the very first run of the Sentinel scenario, `redis-py 8.1` crashed with `AttributeError: 'list' object has no attribute 'items'`. Why? `redis-py 8` defaults to RESP3 and expects `SENTINEL MASTERS` / `REPLICAS` entries as RESP3 `%N` maps, whereas our handler was emitting RESP2 `*2N` flat arrays. Five lines of RESP3 map encoding later, all 7 SDKs went 100% green.

---

## 2. Continuous Chaos Soak (and HA Failover RTO)

Unit and integration tests run for seconds. Real bugs hide in the interaction between steady traffic, background persistence, and abrupt crashes.

Every change to `main` runs under a 6-node cluster chaos soak (`scripts/soak_cluster.py`): steady `memtier` load plus a counter writer tracking every acknowledged `INCR` and a large-value writer checking payload integrity, while a chaos loop continuously triggers failovers, live resharding, atomic slot migrations, `BGSAVE`, and `kill -9` restarts. At the end of each 6-hour segment, the soak compares `DEBUG DIGEST` across every master/replica pair and asserts **zero lost acknowledged writes**.

We also added a dedicated single-shard HA chaos test (`scripts/soak_ha.py`) for Rudis's built-in 1M+2R Sentinel-compatible mode (`--cluster-enabled yes --cluster-replica-votes yes`). Under continuous `WAIT 1` writes, it repeatedly `SIGKILL`s the active master and measures end-to-end recovery:

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 3. Measure Everything, Including Your Own "Optimizations"

The fastest way to ship a performance regression is to assume an optimization is faster without benchmarking it.

A recent example: Rudis's full-sync speedup.

1. Profiling a 1M × 512 B (524 MB RDB) full sync showed it took **3.05 s**. Three bottlenecks stood out:
   - The master serialized shards one at a time and awaited TCP writes before asking for the next chunk.
   - The replica searched for the 40-byte `$EOF:` mark with naive `windows(40).position()` (~524M `memcmp` calls ≈ 1.5 s).
   - Every shard independently re-ran a full-file CRC64 pass during parallel load (8× redundant work).
   Parallelizing shard snapshots, switching the EOF scan to SIMD `memchr::memmem`, and computing CRC64 incrementally during receive cut full sync to **0.97 s (3.14× faster, ~594 MB/s)**.

2. Next, I implemented "true in-memory diskless load" (`repl-diskless-load=on-empty-db`) by buffering the incoming RDB in a `Vec<u8>` instead of a temp file. It passed every test — and then I benchmarked it:
   - Temp file + `mmap`: **1.13 s**
   - In-memory `Vec<u8>`: **1.52 s (35% slower!)**

   Why? Because `$EOF:` transfers don't announce their length up front, `Vec<u8>` doubled its capacity at 1, 2, 4, …, 512, 1024 MiB — copying ~1.5 GB of RAM and churning jemalloc huge extents. Replacing `Vec<u8>` on Linux with `libc::memfd_create` + `MappedFile::from_file` (an anonymous RAM-backed fd mapped in O(1)) brought diskless load right back down to **1.25 s** — matching temp-file `mmap` with **zero disk I/O**.

The same rule applies to competitor benchmarks: an earlier README compared Rudis against Dragonfly v1.39, which had a slow path for pipelined GETs of larger values and overstated Rudis's lead. Re-running against Dragonfly v2.1 and Valkey 9.2 with interleaved rounds, pinned cores, and a one-command repro (`scripts/benchmark_multicore_suite.py`) gave honest numbers: on 16 cores (1 KB values), Rudis is ahead on pipelined `SET` (+10%), pipelined `GET` (+47%), and 10-key `MGET`/`DEL` (~2×) vs Dragonfly; at 8 cores it's tighter and Valkey wins two workloads. On memory, after tuning jemalloc decay (`dirty_decay_ms=1000, muzzy_decay_ms=0`) and switching `RawSegment` arenas from 2× doubling to 64-entry step growth, Rudis uses **94.1 B/key RSS** on 10M × 32 B keys (vs Valkey's 89 B) and **1,142 B/key RSS** on 1M × 1 KiB keys (**15% less than Valkey**).

---

## 4. Making CI & Releases Fast Enough to Actually Run

A test suite that takes 85 minutes gets skipped. By separating the build step from test execution and running 5 parallel lanes in isolated Linux network/PID namespaces pinned to disjoint cores, full local CI dropped from **85 minutes to ~16–20 minutes**.

And on the release side, switching GitHub Actions from QEMU-emulated ARM64 Docker builds (**1h 26m**) to native `ubuntu-22.04` and `ubuntu-24.04-arm` runners produces both native Linux binaries (`x86_64-linux-gnu`, `aarch64-linux-gnu`), a multi-arch `ghcr.io` Docker image, an OCI Helm chart, and a live `docker run` + `kind` Kubernetes `helm install` smoke test in **6 minutes 32 seconds**.

---

## 5. Try It (and Break It)

```bash
docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello world
```

- **Repo:** https://github.com/warrenzhu25/rudis
- **Releases:** https://github.com/warrenzhu25/rudis/releases/tag/v0.1.0
- **Internals Series:** [How Rudis Works Internally](README.md)
