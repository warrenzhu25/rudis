> **语言：** [English](../12-lua-streams-json-and-probabilistic-internals.md) | **中文**

# 第 12 篇：无全局锁 Lua 沙箱、Streams、原生 JSON / 概率数据结构与流式增量 RDB

*《Rudis 内部原理解析》第 12 篇（[目录](README.md)）。*

在[第 11 篇](11-search-vector-and-pubsub-internals.md)拆解完 Search/向量、Pub/Sub 与 Auto-Tune 后，本篇补齐另外四大核心子系统——看 Rudis 的 Shared-Nothing Rust 架构在 **Lua、Streams、JSON/概率结构、流式 RDB 与并行复制** 上与单线程 Redis/Valkey 及 C++ Dragonfly 的本质差异和取舍：

1. **每核独立 Lua VM、无护航跨分片 VLL 与沙箱加固**（`src/scripting.rs`）
2. **基于 `io_uring` 的 Streams（`XADD` / `XREADGROUP` / `XREAD BLOCK`）**（`src/table.rs`）
3. **原生 Rust JSON（`JSON.*`）与概率数据结构（`BF.*` / `CF.*` / `CMS.*` / `TOPK.*`）**（`src/json.rs`、`src/probabilistic.rs`）
4. **零落盘流式增量 RDB 与 Shard-to-Shard 直连 `DFLY FLOW`**（`src/redis_rdb.rs`、`src/replication.rs`）

---

## 1. 每核独立 Lua VM 与跨分片原子执行（`src/scripting.rs`）

### Rudis vs. Redis/Valkey vs. Dragonfly 的设计差异

| 设计维度 | Redis / Valkey | Dragonfly | Rudis（`src/scripting.rs`） |
|---|---|---|---|
| **Lua VM 归属** | 单线程全局 1 个 Lua 5.1 VM | 每 shard 独立 VM；跨分片脚本触发全局协调屏障 | **每物理核私有 1 个 Lua VM**（零全局 VM 锁） |
| **单分片 `EVAL`** | 与所有其他命令串行排队 | 归属 shard 本地执行 | **100% 本核原地执行**，随物理核数线性扩展 |
| **多分片 `EVAL`** | 单线程天然原子 | 跨 shard 全局同步屏障 | **无护航 VLL 键级条纹锁**（`KeyTxLocksGuard`，8 核 **89K/s**，对比 Dragonfly 为 **7.00×**） |
| **沙箱安全加固** | 移除基础 `os`/`io` | 基础沙箱 | 严格沙箱：剥离 `os`/`io`/`debug`/`dofile`/`loadfile`，强制指令数/内存上限与 panic 隔离 |

### 关键取舍

- **单分片快路径 vs. 跨分片串行化**：当 `KEYS[1..n]` 全落在同一 shard（业务用 `{hash_tag}` 时的 99% 场景），脚本直接操作 `LocalDb`，零跨核 IPC；跨分片脚本只锁被访问到的 key 条纹（按序加锁防死锁），既不触发全局 stop-the-world，又保持严格可串行化语义。
- **确定性复制**：与 Redis 7+ 一致，Rudis 将脚本产生的**确定性写入结果**打包为单个 `MULTI ... EXEC` 块复制给从节点，而不是在从节点重跑可能含随机/时间依赖的脚本体。

---

## 2. 基于 `io_uring` 的 Streams（`XADD` / `XREAD` / `XREADGROUP`）

单线程 Redis 处理 `XREAD BLOCK` 时只需把客户端 fd 挂在全局哈希表的等待链表上；而在 Thread-per-Core 架构里，阻塞读客户端可能连在 Shard 2，而 `XADD` 落在 Shard 5。

- **归属与路由**：每条 Stream 按 `target_shard(key)` 归属单核，非阻塞 `XADD` / `XRANGE` / `XACK` / `XCLAIM` 全部本核无锁执行。
- **零线程阻塞 `XREAD BLOCK` / `XREADGROUP BLOCK`**：等待者向归属 shard 注册轻量异步唤醒通道，自身挂起为本核 Monoio `io_uring` 协程（**零 OS 线程/连接**）；`XADD` 写入瞬间精准唤醒等待该 key 的通道，微秒级返回。
- **取舍**：跨多条不同 shard Stream 的 `XREAD BLOCK` 需在多个归属 shard 上登记句柄并在首个唤醒后取消其余句柄，略增一点协调开销，但换来独立 Stream 的全多核并行吞吐。

---

## 3. 原生 Rust JSON 与概率数据结构（`src/json.rs`、`src/probabilistic.rs`）

在 Redis 生态里，`JSON.*`、布隆过滤器（`BF.*`）、布谷鸟过滤器（`CF.*`）、Count-Min Sketch（`CMS.*`）与 Top-K（`TOPK.*`）都是**独立的外部 C 模块**（`RedisJSON`、`RedisBloom`），既带来模块 FFI 开销，又增加了运维部署和 RDB/AOF 适配复杂度。

Rudis 直接把它们**原生编译进 Rust 核心引擎**：
- **零模块边界**：直接存储在 shard 的 `ShardDb` 中，原生支持 RDB 快照、AOF 持久化、`PSYNC2` / `DFLY FLOW` 主从复制与 `ASM` 集群在线槽迁移。
- **抗恶意输入加固**：`JSON.*` 强制 `MAX_JSON_PATH_SEGMENTS = 128` 与递归深度上限防止深层 JSONPath 栈溢出 DoS；概率结构提前校验容量/误判率边界，防止恶意参数触发数 GB OOM。
- **取舍**：内置编译会让二进制体积略增 ~2 MB；需要严格标准 Redis 命令面时可通过 `--enable-experimental-commands no` 关闭。

---

## 4. 零落盘流式增量 RDB 与 Shard-to-Shard 直连 `DFLY FLOW`（`src/redis_rdb.rs`、`src/replication.rs`）

传统全量同步有两重叠加开销：① 先把完整 RDB 落盘等 EOF；② 收到 EOF 后 8 个 shard 各自把整份 RDB 重扫一遍跳过 7/8 的 key。Rudis 用两条互补路径彻底消除这两重开销：

```text
外部迁移（Valkey / Redis -> Rudis，走 PSYNC2）：
  TCP 数据块 -> StreamingRdbDemuxer（增量 CRC64，Shard 0 零 LZF 解压！）
                  ├──► Shard 0：并发 SIMD LZF 解压 + 写入 staging ShardDb
                  ├──► Shard 1：并发 SIMD LZF 解压 + 写入
                  └──► ... Shard N-1  ──► OP_EOF + CRC64 通过 ──► 原子切换！

内部复制（Rudis <-> Rudis，开启 `CONFIG SET repl-parallel-flows yes` 走 DFLY FLOW）：
  Master Shard 0 ──TCP 流 0──► Replica Shard 0（零拼接、零重哈希原地直载！）
  Master Shard 1 ──TCP 流 1──► Replica Shard 1（零拼接、零重哈希原地直载！）
  ...
  Master Shard N-1 ─TCP 流 N-1─► Replica Shard N-1（全量与增量 100% N 路并行！）
```

- **向量化 LZF 解压**：把逐字节 `Vec::push` 替换为 100% safe Rust 的 `memset`（`back == 1`）+ 单次 `memcpy`（`back >= len`）+ 指数倍增拷贝后，RDB 加载 CPU 降幅超 **3×**，自适应 LZF `GET` 读延迟开销仅 +8%（同时 JSON 场景省 **−80.8% `used_memory` / −64.4% RSS**）。
- **端到端实测**：
  - **Valkey → Rudis 零停机迁移（201K keys / 132.6 MB，8 线程 release）**：从 `0.331 s`（400.6 MB/s）提速至 **`0.201 s`（658.9 MB/s，对比 Dragonfly 为 1.06×）**，切主 **`0.39 ms`** 且通过反向复制回滚验证；
  - **Rudis → Rudis 全量同步（`1M × 512 B` / `544.4 MiB`，8T→8T release）**：流式增量 `PSYNC2` 从原本 `1.25 s`（436 MiB/s）提速至 **`0.850 s`（640.7 MiB/s）**，而 8 核原生 `DFLY FLOW`（每条 TCP 流直接跑在对应 shard 自己的 `io_uring` 线程）达到 **`0.690 s`（789.5 MiB/s，比原版快 1.81×，比流式 `PSYNC2` 再快 +23.2%）**。

### 优缺点取舍与本地复现

- **客观边界与取舍**：
  - `DFLY FLOW` 并行多流仅在 Rudis ↔ Rudis 之间生效；对接 Redis / Valkey 时自动回落到标准 `PSYNC2` + 流式增量 RDB。
  - 多分片模式下，跨分片多 Key Lua 脚本需要 `{hash_tag}`（而单线程 Redis / Valkey 无需 hash tag 即可原生原子执行任意多 Key 脚本）。
- **一键本地复现命令**：
  ```bash
  cargo build --release
  # Valkey -> Rudis 零停机在线迁移与 Dragonfly 对比（docs/migration-from-redis.md）
  python3 scripts/test_valkey_migration.py \
    --rudis-bin target/release/rudis \
    --valkey-bin /path/to/valkey-server \
    --dragonfly-bin /path/to/dragonfly
  # 子系统综合基准（Lua、Streams、JSON、概率结构、AOF/RDB）
  python3 scripts/benchmark_subsystems.py
  # 复制与 DFLY FLOW 端到端测试套件（88 项）
  cargo test --release --test e2e_replication -- --test-threads=1
  ```
