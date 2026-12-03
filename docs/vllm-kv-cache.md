# Using Rudis as a vLLM / LMCache Remote KV Cache

Rudis is wire-compatible with both **Valkey (`valkey-glide`)** and **Redis (`redis-py`)** connectors in [LMCache](https://github.com/LMCache/LMCache), making it a drop-in L2 remote KV cache for vLLM.

## 1. Recommended Server Setup

For maximum large-blob KV-cache throughput (64 KB–4 MB chunks), run Rudis as a **pure in-memory cache** with **Cluster Mode enabled** (`--cluster-enabled yes`), even on a single host:

```bash
rudis \
  --port 6379 \
  --threads 8 \
  --cluster-enabled yes \
  --appendonly no \
  --save "" \
  --maxmemory 64gb \
  --maxmemory-policy allkeys-lru
```

Assign all 16,384 hash slots once on startup (single-node deployment):

```bash
valkey-cli -p 6379 CLUSTER ADDSLOTSRANGE 0 16383
```

**Why `--cluster-enabled yes` even on a single node?**
In Cluster Mode, each Rudis shard thread `s` listens directly on `port + s` and advertises its shard port in `CLUSTER SLOTS` / `CLUSTER SHARDS`. Cluster-aware clients such as `valkey-glide` (`valkey_mode: "cluster"`) route every KV-cache chunk directly to its owning shard core with **zero cross-shard forwarding** and **zero user-space payload copies** (`io_uring` direct read into exact-sized `Bytes` + zero-copy `CompactStr::Shared` storage).

## 2. LMCache Configuration (`lmcache.yaml`)

```yaml
chunk_size: 256
remote_url: "valkey://127.0.0.1:6379"
remote_serde: "naive"

extra_config:
  valkey_num_workers: 16
  valkey_mode: "cluster"     # use "standalone" if running without --cluster-enabled yes
  valkey_enable_ttl: true
  valkey_ttl_sec: 86400
```

Launch vLLM with the LMCache connector:

```bash
vllm serve Qwen/Qwen2.5-7B-Instruct \
  --port 8000 \
  --kv-transfer-config '{
    "kv_connector": "LMCacheConnectorV1",
    "kv_role": "kv_both",
    "kv_config_path": "/etc/lmcache/lmcache.yaml"
  }'
```

## 3. Large-Value KV-Cache Benchmark (Rudis vs. Valkey)

Measured on 8 dedicated server physical cores (`taskset -c 0-7`, SMT siblings idle) against `valkey-server` (`--io-threads 8 --io-threads-do-reads yes`) with `memtier_benchmark` pinned to disjoint cores (`8-23,40-55`), pure cache mode (`--save "" --appendonly no --maxmemory 8gb --maxmemory-policy allkeys-lru`):

### 100% GET (Cache Hit Read — TTFT Critical Path)

| Chunk Size | Rudis Standalone (8T) | Rudis Cluster / Shard-Direct (8T) | Valkey (8 io-threads) | Cluster vs. Valkey |
| :--- | ---: | ---: | ---: | ---: |
| **64 KB** | 4.42 GB/s (p99 1.6 ms) | **6.19 GB/s** (p99 1.4 ms) | 3.52 GB/s (p99 1.6 ms) | **1.76x** |
| **256 KB** | 5.99 GB/s (p99 3.3 ms) | **6.85 GB/s** (p99 5.1 ms) | 4.35 GB/s (p99 4.4 ms) | **1.58x** |
| **1 MB** | 4.96 GB/s (p99 6.2 ms) | **6.95 GB/s** (p99 10.5 ms) | 3.28 GB/s (p99 8.9 ms) | **2.12x** |
| **4 MB** | 4.91 GB/s (p99 25.2 ms) | **6.51 GB/s** (p99 43.8 ms) | 2.48 GB/s (p99 53.0 ms) | **2.63x** |

### 100% SET (Cache Fill Write)

| Chunk Size | Rudis Standalone (8T) | Rudis Cluster / Shard-Direct (8T) | Valkey (8 io-threads) | Cluster vs. Valkey |
| :--- | ---: | ---: | ---: | ---: |
| **64 KB** | 4.84 GB/s (p99 1.6 ms) | **8.55 GB/s** (p99 1.0 ms) | 6.20 GB/s (p99 1.0 ms) | **1.38x** |
| **256 KB** | 7.01 GB/s (p99 3.2 ms) | **8.13 GB/s** (p99 4.2 ms) | 8.84 GB/s (p99 2.9 ms) | 0.92x |
| **1 MB** | 5.98 GB/s (p99 6.2 ms) | **8.16 GB/s** (p99 8.5 ms) | 7.17 GB/s (p99 6.5 ms) | **1.14x** |
| **4 MB** | 6.57 GB/s (p99 22.7 ms) | **7.42 GB/s** (p99 31.2 ms) | 6.32 GB/s (p99 21.8 ms) | **1.17x** |

## 4. NVMe Tiered L2/L3 KV Cache (Beyond-RAM Prefix Caching)

When total prefix KV cache exceeds host RAM, enable Rudis's built-in NVMe `O_DIRECT` tiering so cold KV chunks spill to local NVMe instead of being evicted:

```bash
rudis \
  --port 6379 \
  --threads 8 \
  --cluster-enabled yes \
  --appendonly no \
  --save "" \
  --dir /mnt/nvme/rudis \
  --maxmemory 64gb \
  --maxmemory-policy allkeys-lru \
  --tiered-offload-threshold 70 \
  --tiered-upload-threshold 85 \
  --metrics-port 9121
```

Monitor RAM vs. NVMe cache efficiency via `/metrics` (or import [`deploy/monitoring/grafana-dashboard.json`](../deploy/monitoring/grafana-dashboard.json)):
- `rudis_ram_hits_total` / `rudis_ram_misses_total` — RAM prefix hit ratio vs. NVMe fetches
- `rudis_tiered_keys` — KV chunks currently spilled to NVMe
- `rudis_shard_used_memory_bytes` — verify uniform shard distribution across all worker cores

## 5. Production High Availability & Kubernetes

- **Kubernetes deployment**: use [`deploy/helm/rudis/`](../deploy/helm/rudis/) (`--set mode=cluster` for sharded multi-node KV caches, or `--set mode=ha --set replicaCount=3` for single-shard 1M+2R automatic failover with built-in Sentinel discovery and `/readyz/master` load-balancer probes).
- **Zero-downtime TLS rotation**: mount cert-manager secrets and send `SIGHUP` (`kill -HUP 1`) to reload certificates in place without dropping active vLLM worker pools.
