> **语言：** [English](../05-nvme-tiering-and-ai-workloads.md) | **中文**

# 第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

传统 Redis/Valkey 负载以内存内小 key（会话、计数器、限流）为主。而现代 AI 推理基础设施截然不同：**1–4 MiB 的 vLLM / LMCache KV-Cache 张量块**很快打爆 GPU 显存和主机内存，同时还需要**亚毫秒级向量相似度检索**来做 LLM 语义缓存与 Agent 记忆。

Rudis 把这两类能力直接做进了同一个 thread-per-core 引擎。

---

## 1. Per-Shard NVMe 分层存储（`TierManager`）

配置 `maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，Rudis 会把冷数据 value 自动溢出到 NVMe，同时在内存中保留 key 与紧凑元数据：

- **每 shard 独立 `io_uring` NVMe slab 文件**：与内存路径一样，磁盘路径也没有跨核锁。
- **透明回源（Hydration）**：`GET` 命中冷 key 时通过 `io_uring` 异步读回，不阻塞同 shard 的其他连接；`DEL`/`UNLINK` 自动回收 NVMe 槽位；`BGSAVE` 透明回源写出标准 RDB，备份完全可移植。
- **横向对比**：Valkey 核心仅限纯内存；Dragonfly 在 C++ DashTable 上实现分层；Rudis 将每 shard NVMe 分层与大 value（`>= SHARE_MIN`）引用计数零拷贝 `Bytes` 结合，让 1–4 MiB KV 块在读取和主从复制中避免多余内存拷贝。

---

## 2. vLLM / LMCache KV-Cache 卸载

LMCache 通过 Redis 协议把 prefix KV-Cache 块（通常 1–4 MiB）卸载到共享缓存层，让多台 vLLM 推理机复用预填充结果。

- **4 MiB `SET` 吞吐**：Rudis 达 **5.26 GB/s**，反超 Valkey 的 **5.03 GB/s（1.05×）**。
- **开箱可跑的压测脚本（`examples/lmcache_bench/kv_cache_bench.py`）**：即便仅用零依赖单进程 Python（8 线程），1 MiB KV 块依然跑出 **SET 2.77 GB/s（p50 = 1.80 ms）**、**GET 2.31 GB/s（p50 = 2.39 ms）**。
- **生产指南**：[`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md) 详细给出了 RAM + NVMe L2/L3 容量规划、K8s HA 与 `SIGHUP` TLS 证书无中断热轮换（`3631ea2`）。

---

## 3. 多 Shard HNSW 向量检索与 LLM 语义缓存

开启 `--enable-experimental-commands yes` 后，Rudis 内建 `FT.CREATE`、`FT.SEARCH`、HNSW 向量索引（`FLOAT32`、`COSINE`/`L2`/`IP`）、`TAG` 预过滤以及 BM25 + KNN 混合 RRF 融合排序。

每个 shard 独立索引本地 key，`FT.SEARCH *=>[KNN k @embedding $vec]` 并行扇出到所有 shard 后归并 Top-K。

运行零依赖示例 `examples/semantic_cache/semantic_cache.py`（503 条 64 维向量、4 shard、`KNN 1` + `@model:{gpt4o}` TAG 预过滤）：
- **p50 延迟**：**0.71 ms**
- **p99 延迟**：**1.77 ms**

---

## 4. 面向多租户与不可信输入的防 OOM 加固

生产审查中我们封堵了三个高危 OOM 入口：
1. **全局 `SCRIPT_CACHE` 设上限（`74ff0d9`）**：最多缓存 10,000 条 / 64 MiB，防止随机 `EVAL` 打爆内存。
2. **Lua VM 硬内存上限（`set_memory_limit`）**：死循环拼接 1 MB 字符串的恶意脚本会直接报错返回，不再触发内核 OOM Killer。
3. **加固 `FT.SEARCH` KNN 解析器**：Fuzzing 发现 `KNN 9223372036854775807` 会触发超大分配，已在解析期严格限幅。

---

*下一篇：[第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版](06-testing-and-engineering-discipline.md)。*
