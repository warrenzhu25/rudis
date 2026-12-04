> **语言：** [English](../01-thread-per-core-and-io-uring.md) | **中文**

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

每个 Redis 兼容数据库最终都要回答同一个问题：**怎么在不被锁竞争拖垮的前提下吃满 16 核甚至 64 核？**

目前主流的三个引擎给出了三种截然不同的架构选择：

| 引擎 | 并发模型 | 优势 | 代价与取舍 |
|---|---|---|---|
| **Valkey 9.2** | 单命令执行线程 + N 个 I/O 线程（`--io-threads`） | 多 key 命令零跨核协调，架构简单成熟 | 写密集型负载（`SET`、`MSET`、`HSET`）受限于单主线程上限 |
| **Dragonfly v2.1** | Shared-nothing C++ 协程（Helio）+ `io_uring` + DashTable + VLL | 多核扩展性好，内存紧凑 | C++ 手动内存管理；自研 `DFLY FLOW` 复制协议 |
| **Rudis** | Shared-nothing Rust 异步任务（Monoio）+ `io_uring` + 无锁点对点 Mesh | Rust 内存安全；原生兼容 Redis `PSYNC` 与 Cluster；激进的跨 shard pipeline 聚合 | 8 核下非 pipeline 单 key 请求有 7/8 需跨核路由 |

---

## 1. 一核、一事件循环、一分片

启动时，Rudis 会创建 `N` 个 worker 线程（默认 `min(cores, 8)`，可通过 `--threads` 指定）并绑到独立物理核。每个线程独立持有：

1. **自己的 `io_uring` 事件循环**（基于 [Monoio](https://github.com/bytedance/monoio)）。如果运行环境禁用了 `io_uring`（例如 Docker 默认 seccomp 或旧内核），Rudis 会自动回退到 `epoll` 并在启动日志明确提示。
2. **自己的 `SO_REUSEPORT` 监听 socket**（6379 端口或 `--unixsocket`）。Linux 内核按四元组哈希将 TCP 连接均匀打散到各核，没有中心 accept 线程。
3. **自己独占的一份 keyspace（`RudisTable`）**。热路径上没有任何 `Arc<RwLock<HashMap>>` 或全局大锁。

```text
     客户端 TCP / Unix Socket
                │
       Linux 内核 SO_REUSEPORT
        ┌───────┴───────┐
        ▼               ▼
   ┌─────────┐     ┌─────────┐
   │ Core 0  │     │ Core 1  │
   │ Monoio  │◄───►│ Monoio  │   ← 无锁点对点 SPSC 环形通道 Mesh
   │ Shard 0 │     │ Shard 1 │
   └─────────┘     └─────────┘
```

命令到达 Core 0 后，按 `hash(key) % N` 定位归属 shard：
- **命中本核（1/N）**：直接在 Core 0 的 `RudisTable` 同步执行，零上下文切换、零原子同步。
- **跨核命中（(N-1)/N）**：通过无锁 ring buffer 发往目标 shard，执行完后返回 64 字节栈上 `CompactResp`。

---

## 2. 如何压低跨 Shard 成本

16 核机器上，15/16 的单 key 请求都落在“非归属核”。如果每条命令都付一次跨线程往返，延迟会直接爆炸。Rudis 用三层机制化解：

1. **Pipeline Squashing（`src/connection/squash.rs`）**：客户端发来 16 条 pipeline 命令或 10-key `MGET`/`MSET`/`DEL`/`UNLINK`/`EXISTS`/`TOUCH` 时，Rudis 一次性解析整批，本核命令立刻就地执行，远端命令**按目标 shard 分组聚合（`remote_batches[target]`）**，每个被触达的 shard 只发**一条批量消息**并行收回。
2. **就地覆盖与零拷贝回复**：相同长度的 `SET` 直接原地覆盖 `CompactStr` 不重新分配；单 key 回复编码进 64 字节 `CompactResp`，不额外 `Vec` 堆分配。
3. **无锁跨 Shard `MGET` / `MSET`（`XShardWriteGuard`）**。

---

## 3. 16 核真实基准数据（AMD EPYC 7B13）

使用 `scripts/benchmark_multicore_suite.py` 实测（服务端 16 物理核，压测端 16 物理核，64 连接，1 KB value，3 轮交错中位数）：

| 负载（16 核） | Rudis | Dragonfly v2.1 | Valkey 9.2.0 (`--io-threads 16`) | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, 无 pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, 无 pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 随机 key, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 随机 key, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

**坦诚说明短板**：
- 在 **8 核**下差距更接近：Rudis 仍领先 Dragonfly（+1% ~ +121%），但 Valkey 在无 pipeline `SET` 与 10-key `DEL` 上反超 Rudis（Valkey 无跨核开销）。
- 8 核下 **64 KB–256 KB 大 value `SET`** 为 Valkey 的 ~0.82×–0.88×（7/8 的 `Bytes` 在入口核 jemalloc arena 分配、在目标核释放）；到 **4 MB**（vLLM KV-Cache 块尺寸）时 Rudis 反超 Valkey（**5.26 vs. 5.03 GB/s，1.05×**）。

---

## 4. 踩过的坑与解法

### 坑 1：跨 Shard `MSET` 加 VLL 锁导致吞吐暴跌 −98%
**问题**：最初为了保证跨 shard `MGET` 不会读到 `MSET` 写了一半的中间状态，对 `MGET` 和 `MSET` 都加了全 shard VLL 锁。结果并发 `MSET` 互相串行化，**吞吐直接暴跌 98%**。

**解法**：将 `MSET` 改为乐观无锁 seqlock（`src/router.rs` 中的 `XShardWriteGuard`）。正常 `MSET` 只递增原子计数 `XSHARD_LOCKFREE_WRITERS` 直接无锁写入；`MGET` 读前后比对版本号，仅在撞上并发写重试超限时才短暂排空并走 VLL 锁。既保住了线性扩展，又保住了强一致隔离。

### 坑 2：2 MiB 客户端读缓冲切分后长期驻留内存
**问题**：1.04 MiB 的大 `SADD` 从 2 MiB `BytesMut` 切走后剩余 984 KiB，刚好低于旧的 1 MiB 收缩阈值 `QUERY_BUF_KEEP_BYTES`，导致空闲连接长期占着近 1 MiB 内存。

**解法**：将 `QUERY_BUF_KEEP_BYTES` 降至 **512 KiB** 并在释放大缓冲后刷新 jemalloc 线程缓存（`5db23c2`、`df147da`）。

---

*下一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)。*
