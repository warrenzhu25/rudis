> **Language:** **English** | [中文](zh-CN/11-cloud-native-s3-k8s-operator-and-dx.md)

# Part 11: Cloud-Native Rudis — Zero-Dependency S3, Kubernetes Operator, and One-Command DX

*Part 11 of [How Rudis Works Internally](README.md).*

A fast storage engine only gets adopted if it is effortless to run on a laptop, back up to object storage, and operate on Kubernetes. Yet cloud-native infrastructure around databases often turns into bloat: pulling a 400-crate AWS SDK (and a second `tokio` work-stealing async runtime) into a `monoio` (a thread-per-core Rust async runtime built on Linux's `io_uring` interface) binary, maintaining sprawling multi-**CRD** (Custom Resource Definition — a Kubernetes API extension for custom resources) Kubernetes operators, or forcing new developers to hand-wire Docker, Prometheus, and **seccomp** (Linux's system-call filter for containers) profiles before running their first `SET`.

In this part, we cover the three pieces that make Rudis cloud-native and approachable out of the box:

1. **Zero-dependency AWS SigV4 S3 client (`src/s3.rs`):** Rudis's built-in object-storage client, unifying **RDB** (Redis's binary point-in-time snapshot) cold-start restore/backup with cold Kafka/Stream chunk archival and retention GC.
2. **Minimalist Rudis Kubernetes Operator (`deploy/k8s/operator/`):** A lightweight Go controller modeled on the Dragonfly Operator's single-CRD ergonomics, adapted to standard `INFO replication` and `REPLICAOF` failover.
3. **One-command DX (`src/doctor.rs`, `docker-compose.dev.yml`, `deploy/homebrew/rudis.rb`):** Built-in CLI diagnostics for host preflight checks, redacted support bundles, and instant local stacks.

---

## 1. Architecture: One S3 Layer, One CRD, One Dev Command

```mermaid
flowchart LR
    K8S["Rudis K8s Operator (Go)<br/>Single CRD: kind: Rudis"] -->|Reconcile Pods & REPLICAOF| PODS["Rudis Pods (6379 + 9092 + 9121)<br/>io_uring Seccomp Profile"]
    PODS -->|Cold-Start Restore & Async BGSAVE| S3["Zero-Dep SigV4 S3 Client (src/s3.rs)<br/>4-Worker Pool · ring + rustls"]
    PODS -->|Sealed Chunks & Retention GC| S3
    S3 -->|HTTPS System CA / HTTP| OBJ["AWS S3 / Cloudflare R2 / MinIO"]
    DEV["Developer Laptop<br/>rudis doctor · support-bundle · compose"] --> PODS
```

Every piece follows the same principle: **zero unnecessary runtime dependencies and minimal moving parts**.

---

## 2. Zero-Dependency AWS SigV4 S3 Client (`src/s3.rs`)

### Why We Didn't Pull `aws-sdk-s3`
Rudis already links `ring` and `rustls` for TLS 1.3 and runs a `monoio` (`io_uring`) runtime on its shard threads. Pulling `aws-sdk-s3` would drag in `tokio`, `hyper`, and hundreds of transitive crates, bloat compile times, and risk blocking shard loops. Instead, `src/s3.rs` (Rudis's built-in object-storage client) implements a **~720-line pure-Rust HTTP/1.1 + HTTPS S3 client** directly on `ring` and `rustls`, using **AWS SigV4** (AWS Signature Version 4 — the HMAC-SHA256 request-signing scheme used by AWS S3, Cloudflare R2, and MinIO):

- **System CA Root Certs (`load_system_root_certs`):** Reads OS certificate bundles from `/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`, `/etc/ssl/cert.pem`, or `/etc/ssl/ca-bundle.pem` for HTTPS endpoints (AWS S3, Cloudflare R2, GCS S3-compatible), while supporting plain HTTP for local MinIO.
- **One Flag for Everything (`--s3-snapshot-uri s3://bucket/prefix`):**
  1. **Cold-start RDB restore (`restore_rdb_if_missing`):** If a fresh Kubernetes pod boots with an empty volume, Rudis downloads `{prefix}/rdb/latest.rdb` atomically via a `.rdb.s3tmp` rename *before* opening client traffic.
  2. **Async RDB upload (`upload_rdb_async`):** After `SAVE` or `BGSAVE`, a dedicated background thread uploads the snapshot without touching shard event loops.
  3. **Cold Stream/Kafka chunk archival & retention GC (`enqueue_chunk_upload`, `enqueue_chunk_delete`, `get_chunk_from_s3`):** Sealed 256 KB NVMe chunks are enqueued non-blockingly (`flume::bounded(2048)`) to `{prefix}/kafka/{stream}/{offset:020}.seg`. Expired chunks enqueue async `DELETE`, and cold reads fall back transparently to S3 if local NVMe cache is absent.

### Cutting S3 Archival ΔRSS by −66.1% with a 4-Worker Uploader Pool
Our first S3 implementation used a single background upload thread. Under sustained Kafka/Stream ingestion (**424 sealed chunks / 62.4 MB**), a single HTTP/1.1 uploader could not drain the `flume` queue as fast as four shards sealed chunks, causing pending `Vec<u8>` payloads to pile up in RAM (`ΔRSS = 26.3 MB`).

Replacing the single thread with a **4-worker parallel uploader pool** (`rudis-s3-<port>-0..3`) sharing the bounded channel drained chunks as fast as they sealed — cutting server **ΔRSS by −66.1%** and trimming p99 ingest latency by **−22.4%**:

| S3 Archival Mode (424 Chunks / 62.4 MB) | ΔRSS (MB) | Ingest P99 (ms) | Gain |
|---|---:|---:|---|
| Single uploader thread | 26.3 | 2.92 | Baseline |
| **4-worker parallel pool** | **8.91** | **2.27** | **−66.1% ΔRSS, −22.4% P99** |

---

## 3. Minimalist Rudis Kubernetes Operator (`deploy/k8s/operator/`)

A **Kubernetes Operator** is an in-cluster controller that continuously runs a **reconciliation loop** — watching live pods and issuing commands until actual cluster state matches your desired YAML spec. Many Redis operators expose dozens of CRDs and require separate Sentinel deployments. We adopted the **Dragonfly Operator's single-CRD ergonomics** (`rudis.io/v1alpha1`, `kind: Rudis`, shortname `rd`) while adapting the reconciler (`internal/controller/reconciler.go`, the Go reconciliation loop) to Rudis's standard protocol and flags:

| Area | Dragonfly Operator | Rudis Operator |
|---|---|---|
| **CRD** | `dragonflydb.io/v1alpha1` `Dragonfly` | `rudis.io/v1alpha1` `Rudis` (`rd`) |
| **Container Flags** | `--alsologtostderr`, `--proactor_threads`, `--admin_port` | `--port 6379`, `--threads`, `--maxmemory`, `--kafka-port`, `--s3-snapshot-uri` |
| **Failover & Topology** | Dragonfly `REPLICAOF` + `DFLYCLUSTER` | Standard `INFO replication`, `REPLICAOF <master> 6379`, `REPLICAOF NO ONE` |
| **Snapshots & Tiering** | `DFLY LOAD` / S3 | `--s3-snapshot-uri s3://...` (RDB cold-start restore + cold chunk archive) |
| **Linux `io_uring`** | Default seccomp | `seccompProfile: Unconfined` or `deploy/seccomp/rudis-io-uring.json` |

### Highest-Offset Primary Election (`PlanTopology`)
On every reconcile loop, `PlanTopology` (the primary-election planner in `reconciler.go`) probes ready pods via `SendRESP` (a minimal raw **RESP** — Redis Serialization Protocol — client helper) with `INFO replication` and parses `role`, `master_host`, and `slave_repl_offset`:
1. If a ready pod is already `master`, keep it as primary and issue `REPLICAOF <master-ip> 6379` to any pod not yet replicating from it.
2. If no ready `master` exists, elect the ready replica with the **highest `slave_repl_offset`** (breaking ties deterministically by pod name), promote it with `REPLICAOF NO ONE`, re-point remaining replicas to its IP, and update pod `role=master|replica` labels so Kubernetes Services route traffic immediately.

```yaml
apiVersion: rudis.io/v1alpha1
kind: Rudis
metadata:
  name: rudis-sample
spec:
  image: ghcr.io/warrenzhu25/rudis:latest
  replicas: 3
  threads: 4
  maxmemory: 2gb
  kafkaPort: 9092
  s3SnapshotUri: s3://rudis-backups/prod
  seccompProfile: Unconfined
```

---

## 4. One-Command Developer Experience

### `rudis doctor` & `rudis support-bundle` (`src/doctor.rs`)
Implemented in `src/doctor.rs` (Rudis's built-in diagnostics subcommand suite):
- **`rudis doctor [--addr host:port] [--no-connect]`:** Runs a 1-second host and live-instance preflight check — verifying platform/CPU count, whether Linux `io_uring` is active (printing the exact Docker `--security-opt seccomp=./deploy/seccomp/rudis-io-uring.json` hint if blocked), `RLIMIT_NOFILE` (open file-descriptor limit, recommended `>= 10,000`), `vm.overcommit_memory` (Linux's virtual-memory allocation policy), **Transparent Huge Pages (THP)** (kernel page coalescing that can cause latency spikes), plus live `PING`, `INFO`, and `SLOWLOG LEN`.
- **`rudis support-bundle [--addr host:port] [-o file]`:** Collects host info, `INFO ALL`, `SLOWLOG GET 20`, `LATENCY LATEST`, and `CONFIG GET *` into a single shareable diagnostic file — automatically redacting sensitive keys (`requirepass`, `masterauth`, `tls-key-file-pass`, `s3-snapshot-uri`) to `<REDACTED>` before writing to disk.

### `docker-compose.dev.yml` & Homebrew (`deploy/homebrew/rudis.rb`)
- **Full local stack in one command:** `docker compose -f docker-compose.dev.yml up --build` boots Rudis (`6379` RESP + `9092` Kafka + `9121` Prometheus `/metrics`, pre-configured with `deploy/seccomp/rudis-io-uring.json`), MinIO S3 (auto-creating the `rudis` bucket), Prometheus, and Grafana pre-loaded with Rudis's dashboard.
- **macOS / Linux Homebrew:** `brew tap warrenzhu25/tap && brew install rudis` installs the binary with a launchd/systemd service definition running ports `6379`, `9092`, and `9121`, verified by `rudis doctor --no-connect`.

---

## 5. Rudis Serverless Mode: Multi-Tenancy, Scale-to-Zero & Live Zero-Downtime Migration (`src/serverless.rs`)

For cloud-native serverless caching (Upstash Redis style), Rudis ships a complete 4-phase Serverless Mode inside the same single binary (see the architecture spec in [`docs/serverless-design.md`](../serverless-design.md)):

1. **Phase 1 — Multi-Tenant Namespace Isolation, Quotas/Metering & Upstash-Compatible HTTP REST:**
   - **6-byte binary tenant namespace:** Every tenant key is prefixed with `[0xFE, tid_be4, 0x00]`, giving strict keyspace isolation across a shared thread-per-core pool with zero per-tenant process overhead.
   - **Auth, quotas & lock-free metering:** Constant-time SHA-256 Bearer token authentication with readonly RBAC (`401`/`403`), per-tenant token-bucket QPS limiting (`429`), memory quota enforcement (`507`), and lock-free atomic metering via `TENANT.*` commands.
   - **Upstash-compatible HTTP REST API:** Native `POST /` and `POST /pipeline` endpoints measured at **35,839 cmds/sec** with **`p50 = 2.65 ms`**.

2. **Phase 2 — Scale-to-Zero, `<100ms` Lazy Hydration & Single-Flight Cold-Start Hold Queue:**
   - **Segmented freeze (`TENANT.FREEZE` / `TENANT.WAKE`):** Idle tenants are frozen into `manifest.json` + `key_index.bin` (`RKI1`) + 64 KiB GZIP-compressed `data_blocks.bin`, reclaiming hot RAM down to zero.
   - **Sub-100ms lazy hydration:** Wakeup loads only compact index stubs and hydrates 64 KiB blocks on demand (**7.44 ms** measured for 500 keys).
   - **Single-flight hold queue & write safety:** Concurrent cold requests coalesce into a single wakeup (**16 concurrent cold requests = 1 wakeup in 23.06 ms**), while `dirty_keys` tracking guarantees background hydration never clobbers foreground writes or deletes.

3. **Phase 3 — Shared Group-Commit WAL, Fencing Epoch Lease & Sub-Second Cross-Node Failover:**
   - **Shared group-commit WAL (`RWL1` + CRC32):** Mutating commands batch into CRC32-verified `RWL1` segments (`TENANT.FLUSHWAL`, plus optional `SYNC_WAL yes` for **RPO=0**).
   - **Atomic `lease.json` Fencing Epoch:** Ownership is guarded by a monotonic fencing epoch; any stale node observing a higher epoch immediately self-demotes to `FENCED` and rejects traffic with HTTP `409 FENCED_EPOCH`.
   - **Sub-second `TENANT.TAKEOVER`:** A standby node advances the `lease.json` epoch via CAS, restores the latest snapshot, and replays subsequent `RWL1` WAL segments — measured at **3.00 ms RTO** with **RPO=0**.

4. **Phase 4 — Online Zero-Downtime Tenant Migration (`TENANT.MIGRATE` & HTTP `307` Redirect):**
   - **3-phase live migration (`TENANT.MIGRATE <slug> TO <host>:<port> [CHUNK_SIZE <n>]`):** Moves an active tenant across nodes without downtime or cold-freeze round-trips by recording concurrent writes into `migration_delta` before scanning begins.
   - **64 KiB `RESTORE` batches + non-blocking chunked big-key streaming:** Normal keys stream in pipelined 64 KiB `DUMP`/`RESTORE` batches, while large collections exceeding `CHUNK_SIZE` automatically switch to non-blocking chunked streaming (`HSCAN` / `LRANGE` / `SSCAN` / `ZSCAN`) so big hashes, lists, sets, or zsets never stall the event loop.
   - **Delta WAL catch-up & millisecond atomic cutover:** Concurrent writes drain iteratively via `replay_delta_records_to_dst` before a brief atomic cutover advances ownership; HTTP clients hitting the former owner receive **`307 Temporary Redirect`** with **`X-Rudis-Owner`** pointing to the new node. Measured on 100 Strings + a 600-field Hash + a 500-element List: **43.4 ms** total migration time with a **1.46 ms** atomic cutover pause.

---

## 6. Trade-Offs, Limitations, and How to Reproduce

- **Minimalist S3 client scope:** `src/s3.rs` intentionally implements single-part `PUT`/`GET`/`DELETE` with SigV4 (using `Connection: close` per request) rather than multipart uploads or STS AssumeRole token refresh. For multi-gigabyte RDBs or IRSA/OIDC short-lived credentials, keep RDBs compact or refresh credentials via sidecar/env.
- **Single-primary Operator topology:** The initial `rudis.io/v1alpha1` Operator manages primary + replica **StatefulSets** (Kubernetes controllers for stateful pods with stable network names and persistent volumes, matching Dragonfly Operator's core model); multi-shard Redis Cluster autoscaling uses Rudis's native `CLUSTER MIGRATION` and Helm chart.

```bash
# 1. Host preflight & redacted support bundle
cargo run --release -- doctor --no-connect
cargo test --lib s3::tests
cargo test --lib doctor::tests

# 2. Rudis K8s Operator reconciler unit tests
(cd deploy/k8s/operator && go test ./...)

# 3. Full local dev stack (Rudis + MinIO + Prometheus + Grafana)
docker compose -f docker-compose.dev.yml up --build
```

---

*Previous: [Part 10: Self-Driving Operations — Hardware Auto-Configure, `AUTOTUNE`, and Cloud Gray-Failure Self-Healing](10-autotune-and-gray-failure-self-healing.md) | Next: [Part 12: Testing, Chaos Engineering, and Engineering Discipline](12-testing-chaos-and-engineering-discipline.md) | [Series Index](README.md)*
