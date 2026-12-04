# Rudis Examples

Zero-dependency Python examples demonstrating Rudis in AI / LLM workloads.

## 1. LLM Semantic Cache (`examples/semantic_cache/`)

Uses Rudis's built-in multi-shard HNSW vector index (`FT.CREATE` / `FT.SEARCH ... [KNN ...]`) with `TAG` pre-filtering and per-entry TTLs.

```bash
# Start Rudis (or: docker run -p 6379:6379 ghcr.io/warrenzhu25/rudis:v0.1.0 --enable-experimental-commands yes)
rudis --port 6379 --threads 4 --enable-experimental-commands yes

python3 examples/semantic_cache/semantic_cache.py --port 6379
```

## 2. vLLM / LMCache KV-Cache Block Benchmark (`examples/lmcache_bench/`)

Measures concurrent multi-connection `SET` / `GET` bandwidth (GB/s) and P50/P99 latency for 1–4 MiB KV-cache tensor blocks. See [docs/vllm-kv-cache.md](../docs/vllm-kv-cache.md) for NVMe tiered L2/L3 KV-cache sizing and production HA setup.

```bash
rudis --port 6379 --threads 8

python3 examples/lmcache_bench/kv_cache_bench.py --port 6379 --block-mb 1 --blocks 256 --clients 8
```
