> **语言：** [English](../04-persistence-replication-and-zero-downtime-migration.md) | **中文**

# 第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

十五年来，Redis 做持久化与主从复制的杀手锏一直是一个 Unix 系统调用：`fork()`。每当 Redis 需要落一份时间点 RDB 快照（`BGSAVE`）、重写压缩 AOF 日志，或给新从节点发送全量数据时，它就调用一次 `fork()`，借助 Linux 虚拟内存的写时复制（Copy-on-Write，CoW）页表冻结时间点视图，让子进程慢慢落盘或发往网络，父进程继续接流。

在单线程 C 进程里，`fork()` 极其巧妙；但在现代多线程 `io_uring` 引擎里，`fork()` 是绝对禁区——活跃的 `io_uring` 提交/完成环与 16 条工作线程根本无法安全跨越 `fork()`。即便在单线程 Redis/Valkey 中，`fork()` 也隐藏着高写入负载下的致命税负：页表复制停顿与 4 KiB 页级 CoW 内存尖峰，常常在流量最高峰把 RSS 打翻倍并击穿尾延迟。

本篇沿五段式工程脉络完整拆解 Rudis 的无 `fork()` 持久化与复制引擎：

1. **背景原理：** 为什么 `fork()` 页级 CoW 在高写入下失控，以及 `PSYNC2` 协议在线上的工作方式。
2. **核心架构：** 用户态 Key 级 CoW（`AofImage`）、双通道复制、零落盘流式 RDB 解复用与分片直连 `DFLY FLOW`。
3. **瓶颈与优化：** 全量同步提速 **3.14×**（`3.05 s` → `0.97 s`，`594 MB/s`）与 SIMD 向量化 LZF 解压（>3× 提速）。
4. **深度工程教训：** 为什么内存 `Vec<u8>` 比临时文件 `mmap` 慢 35% 直到换上 `memfd_create`、共享 `AofImage` 的多库 `SELECTDB` 帧污染，以及 60 MB/s 写入下的单连接重连风暴。
5. **基准实测：** 正面对比 Valkey 9.2.0 / 8.1.9 与 Dragonfly v2.1 / v1.39，包含 **659 MB/s** 在线 Valkey 迁移实测。

---

## 1. 背景原理：为什么 `fork()` 伤筋动骨，以及 `PSYNC2` 如何工作

### `fork()` 页级 CoW 的隐性代价

Linux 进程通过多级页表将虚拟地址映射到 4 KiB 物理 DRAM 页框。64 GiB 的 Redis 实例调用 `fork()` 时，内核虽然不会立刻拷贝 64 GiB 数据，但会复制父进程页表并将所有可写页标为只读。两重代价接踵而至：

1. **`fork()` 同步停顿：** 64 GiB 堆对应约 16M 条页表项（约 128 MiB 页表），复制它们发生在 `fork()` 内部，事件循环会被完全冻结数十至数百毫秒。
2. **256× 写入内存放大：** 硬件 MMU 以 **4 KiB** 为最小权限粒度。改动一个 8 字节计数器或 16 字节 Key 会触发缺页中断，逼迫内核分配并拷贝整张 4,096 字节内存页。由于哈希表 Key 随机散落，5 秒 `BGSAVE` 期间只要改写 5%–10% 的 Key，往往就会把进程几乎每一张页都写脏——这就是 Redis 运维手册要求“至少预留 50% 空闲内存”的根源。

而在 shared-nothing、thread-per-core 引擎中，POSIX `fork()` 只保留发起调用的那一条线程，其余核心的分配器 arena 与内核 `io_uring` 环全部失效。我们必须从零构建彻底无 `fork()` 的持久化与复制体系。

### `PSYNC2` 协议机制

Rudis 与 Redis/Valkey 的 `PSYNC2` 保持 100% 双向协议兼容。从节点连接主节点后发送 `PSYNC <replid> <offset>`：

- **部分重同步（`+CONTINUE`）：** 主节点维护固定大小的环形复制积压缓冲区（replication backlog）。只要从节点的 `<offset>` 仍在缓冲区内，主节点只需补发缺失字节流。
- **全量同步（`+FULLRESYNC <replid> <offset>`）：** 新节点或落后过多的从节点需要先接收完整的时间点 RDB 快照，再紧跟快照期间产生的实时写入命令。在**无盘复制**模式下，主节点以 `$EOF:<40-hex-mark>\r\n<rdb bytes><40-hex-mark>` 帧直接流式写入 TCP socket，随后无缝衔接实时 RESP 流。

---

## 2. 核心架构：用户态 Key 级 CoW、双通道复制与零落盘流式加载

### 用户态 Key 级 CoW（`AofImage`）

时间点 $T$ 的快照只需防住一种竞态：客户端在后台游标扫到某个 Key *之前*将其覆盖或删除。Rudis 在用户态通过 `AofImage`（`src/aof.rs`、`src/replication.rs`）以三步彻底解决：

```text
  传统 Redis/Valkey：fork() 页级 CoW
  ─────────────────────────────────────────────────────────────────────
  客户端改动 16 B Key ──► 硬件缺页中断 ──► 内核拷贝整张 4,096 B 内存页
  （最高 256× 内存放大；高写入下 RSS 往往接近翻倍）

  Rudis：用户态 Key 级 CoW（AofImage）
  ─────────────────────────────────────────────────────────────────────
  1. 协调逻辑切点（ReplicationHub::apply_token，<1 ms）
     Shard 0..N 统一打上同一个快照 epoch T。
     （跨 shard 的 MSET / MULTI-EXEC 要么完整在 T 之前，要么完整在 T 之后。）

  2. 每 Shard 增量扫描（与正常客户端请求穿插执行）
     [RawSegment 0] [RawSegment 1] ... [RawSegment k] ──► ~2 MiB RDB v11 分块
          ▲
          └── 游标按小步长向前推进

  3. 实时写入的旧值钩子（仅当被改 Key 位于游标前方时触发）
     客户端执行 SET k "new_val"
       ├─► 先将 k 的旧值（"old_val"）序列化写入快照缓冲
       ├─► 为 k 打上“epoch T 已导出”标记
       └─► 再将 SET k "new_val" 真正写入 DashTable
```

1. **极短协调切点（`ReplicationHub::apply_token`）：** 短暂挡住跨 shard 写入不到 1 ms，让所有分片在完全一致的逻辑切点登记 epoch $T$，确保跨核 `MSET` 与 `MULTI/EXEC` 绝不被撕裂。
2. **每 Shard 增量遍历：** 各分片在服务正常请求的间隙按小步长扫描本地 `RawSegment`，核间完全无锁，持续产出 ~2 MiB 的标准 RDB v11 分块。
3. **Key 级旧值钩子：** 写入命中游标前方的 Key 时，先序列化变更前旧值并标记已导出，再应用新写入。同一套迭代器也直接驱动 **Multipart AOF** 无 `fork()` 重写。

### 双通道复制（`repl-rdb-channel yes`，默认开启）

传统单连接 `PSYNC2` 在传输 RDB 期间无法发送实时写入，增量命令只能不断堆积在主节点的 `client-output-buffer-limit replica` 中。Rudis 实现了兼容 Valkey 8 / Redis 8 的**双通道复制**（默认开启）：从节点建立第二条专用于大块 RDB 传输的 TCP 连接，让主复制连接得以实时排空前台写入命令。

### 零落盘流式 RDB 解复用与分片直连 `DFLY FLOW`

经典全量加载有两重叠加开销：先等整份 RDB 落盘/缓冲完毕，再让每个分片从头扫完 100% 的 RDB 并丢弃 $(N-1)/N$ 的 Key。Rudis 用两条互补路径同时消灭它们（`src/redis_rdb.rs`、`src/replication.rs`）：

```text
外部迁移（Valkey / Redis -> Rudis，走 PSYNC2）：
  TCP 分片 -> StreamingRdbDemuxer（增量 CRC64，Shard 0 零 LZF 解压）
                ├──► Shard 0：SIMD LZF 解压 + 并行写入 staging ShardDb
                ├──► Shard 1：SIMD LZF 解压 + 并行写入 staging ShardDb
                └──► ... Shard N-1  ──► OP_EOF + CRC64 校验通过 ──► 原子切换！

内部复制（Rudis <-> Rudis，走 DFLY FLOW，`CONFIG SET repl-parallel-flows yes`）：
  Master Shard 0 ──TCP flow 0──► Replica Shard 0（直写 staging ShardDb，零重哈希！）
  Master Shard 1 ──TCP flow 1──► Replica Shard 1（直写 staging ShardDb，零重哈希！）
  ...
  Master Shard N-1 ─TCP flow N-1─► Replica Shard N-1（全量与增量双路 100% 并行！）
```

---

## 3. 瓶颈与优化

### 全量同步 Profile 排查：3.14× 加速（`9825e1c`）

初版 `PSYNC2` 在 8 线程环回同步 **1M × 512 B**（`524 MB` RDB / `577 MB` RAM）耗时 **3.05 s**（`189 MB/s`）。双端 Profile 暴露了三大瓶颈，各占约三分之一时间：

1. **主节点串行序列化：** `stream_full_sync` 逐分片拉取并同步 `write_all`，7 个核心空转且 CPU 与网络 I/O 无法重叠。
2. **从节点 524M 次 `memcmp`：** 用朴素 `buf.windows(40).position(|w| w == mark)` 查找 `$EOF:<40-hex-mark>` 吃掉了约 1.5 s 纯 CPU。
3. **8× 重复全量 CRC64：** 8 个分片各自对 524 MB 映射文件独立跑了一遍完整 CRC64 校验。

三管齐下（`9825e1c`）：

```text
  主节点（8 Shard 并行）                            从节点（流式接收 → 并行加载）
  ─────────────────────                             ───────────────────────────
  Shard 0 ─► [0xFE 0x00 | ~2 MiB RDB] ─┐            ┌─► SIMD memchr::memmem::find（39 B carry）
  Shard 1 ─► [0xFE 0x00 | ~2 MiB RDB] ─┼─► TCP ─────┤
  ...                                  │   Writer   ├─► 滑动 8 B 尾部 ──► 边收边算 CRC64
  Shard 7 ─► [0xFE 0x00 | ~2 MiB RDB] ─┘            │
                                                    └─► memfd_create + mmap ──► 8 Shard 并行加载
                                                        （crc_verified = true，零重复校验！）
```

- **主节点并行序列化 + `SELECTDB` 前缀：** 所有分片并发序列化 ~2 MiB 分块并汇聚到统一 TCP Writer，每块前缀 2 字节 RDB `SELECTDB`（`0xFE <db>`），确保乱序汇聚的字节流对 Rudis/Redis/Valkey 均保持 100% 合法 RDB v11。
- **SIMD `memmem` + 39 字节边界 Carry：** 用 `memchr::memmem::find` 配合 39 字节 `carry` 缓冲区捕获跨越相邻 TCP `read()` 的 40 字节 EOF 标记，零回扫。
- **收包循环内流式 CRC64：** `RdbSpool` 用 8 字节滑动尾数组 `tail: [u8; 8]` 边收边算 `crc64_update`，校验通过后设置 `crc_verified = true`，所有 8 个分片直接跳过重复校验。

结果：**1M × 512 B** 从 **3.05 s → 0.97 s**（**3.14×**，**594 MB/s**）；**2M × 64 B**（`153 MB` RDB / `246 MB` RAM）从 **1.05 s → 0.47 s**（**2.25×**，**528 MB/s** / **4.29M keys/s**）。

### 向量化 LZF 解压

将 RDB LZF 解压中的逐字节 `Vec::push` 替换为安全 Rust SIMD 原语——`resize`（`back == 1` 走 `memset`）、`extend_from_within`（`back >= len` 走 `memcpy`）与倍增拷贝——使 RDB 加载 CPU 开销下降 **>3×**，同时将 Adaptive LZF 在 JSON 负载下的 `GET` 额外开销压至 **+8%**，换取 **−80.8% `used_memory`** 与 **−64.4% RSS** 节省。

---

## 4. 深度工程教训

### 教训 1：为什么内存 `Vec<u8>` 比落盘 `mmap` 慢 35% — 以及 `memfd_create` 的逆转（`2e65902`）

实现无盘加载（`repl-diskless-load=on-empty-db`）时，直觉告诉我们把 RDB 留在内存 `Vec<u8>` 里必然比写临时文件再 `mmap` 更快。但 `545 MiB`（`1M × 512 B`）3 轮 A/B 实测狠狠打了脸：

| 无盘加载缓冲方案（`1M × 512 B`，`545 MiB` RAM） | 中位耗时 | 吞吐 | 磁盘 I/O |
| :--- | ---: | ---: | :--- |
| `disabled`（临时文件 + `mmap`） | 1.13 s | 484 MiB/s | 写 524 MB 临时文件 |
| `on-empty-db`（`Vec<u8>`） | **1.52 s（慢 35%）** | 360 MiB/s | 零 |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.25 s（比 `Vec` 快 21%）** | **437 MiB/s** | **零** |

根因正是 `$EOF:<mark>` 帧格式：无盘主节点事先不知道总长度，`Vec::with_capacity(1 MiB)` 只能一路几何倍增（2 → 4 → … → 512 → **1,024 MiB**）。每次扩容 jemalloc 都要申请新的连续大块并整块 `memcpy`，接收 524 MB 数据竟在内存里搬运了 **~1.5 GB**！而 `write()` 写临时文件实际直接落入 Linux Page Cache，按 4 KiB 增量分配、零拷贝，随后 `mmap()` O(1) 映射。

Linux 原生解法（`2e65902`）是 **`libc::memfd_create`**：创建匿名纯内存 fd（`MFD_CLOEXEC`，零磁盘 I/O、只读容器可用），socket 数据直接 `write_all` 按 4 KiB `shmem` 页无拷贝增长，收尾 O(1) `mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)` 包装为 `Bytes::from_owner`，加载完毕 drop 后 `munmap` 立即 100% 归还内核。

### 教训 2：多库 `SELECTDB` 帧与共享 `AofImage` 流污染（`2249e22`）

并行分片 RDB 汇聚要求每块前缀 2 字节 `SELECTDB`（`0xFE <db>`），以保证多 DB 场景下标准 RDB 加载器与 `StreamingRdbDemuxer` 均严格合法。但该优化合入当晚，`unit/cluster/atomic-slot-migration` CI 立刻挂掉：因为 `AofImage` 被 `BGSAVE`（二进制 RDB）、从节点全量同步（二进制 RDB）与原子槽迁移（`AofImage::start_migration`，输出文本 RESP `RESTORE`）三处复用，2 字节二进制 `0xFE 0x00` 被直接插进了 ASM 的文本 RESP 流，瞬间破坏目标端协议帧。

用 `self.migration.is_none()` 守卫 `SELECTDB` 输出后问题彻底修复——这也印证了共享流式迭代器必须把线协议格式边界显式编码在状态机中。

### 教训 3：60 MB/s 写入下的单连接 `PSYNC` 断开风暴

在 **60 MB/s** 持续写入 + 32 MB `client-output-buffer-limit replica` 压测下，单连接 `PSYNC` 在 RDB 发完前就撑爆了主节点输出缓冲，主节点断开从节点防 OOM，从节点立刻重连重头全量同步，连续循环 **13–18 次**始终无法建链。启用双通道复制（`repl-rdb-channel yes`）后，实时写入通过主通道即刻排空，从节点**首次尝试约 2.30 s 即完成建链**，零断开。

---

## 5. 基准实测与取舍

### 高写入并发下双通道全量同步（对比 Valkey 9.2.0 与 Dragonfly v2.1）

测试环境：**32 物理核 Linux VM**（`taskset` 隔离：Master 6 核、Replica 6 核、`memtier_benchmark` 6 核；`400K × 256 B` 数据集，同步全程持续 `SET` 写入；完整报告见 [`docs/benchmarks/replication_dual_channel.md`](../../benchmarks/replication_dual_channel.md)）：

| 引擎 / 模式 | 全量同步耗时 | Master 峰值 ΔPSS | Master 峰值复制缓冲 | Master 前台写入 | 前台写入 p99 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0（双通道 ON，默认）** | **535 ms** | 45.3 MB | **4.45 MB** | **845K ops/s** | 0.99 ms |
| **Rudis 0.1.0（双通道 OFF）** | **254 ms** | 68.8 MB | 14.1 MB | 795K ops/s | 1.10 ms |
| **Valkey 9.2.0** | 6.99 s | 261 MB | 215 MB | 556K ops/s | 1.03 ms |
| **Dragonfly v2.1** | 618 ms | **23.9 MB** | N/A\* | 703K ops/s | **0.82 ms** |

> \* Dragonfly 未填充 `INFO memory` 的 `mem_total_replication_buffers` 字段，其主节点物理内存峰值增量直接取自 `/proc/<pid>/smaps_rollup`（`23.9 MB`）。

- **双通道 ON vs. OFF：** 主节点峰值复制缓冲降低 **−68.4%**（`14.1 MB` → `4.45 MB`），峰值 ΔPSS 降低 **−34.1%**（`68.8 MB` → `45.3 MB`），前台写入提升 **+6.2%**，p99 降低 **−10.2%**。
- **对比 Valkey 9.2.0：** 全量同步快 **13.1×**，复制缓冲小 **48.3×**（Valkey 几乎触及 256 MB 强断阈值），主节点 ΔPSS 低 **5.75×**，前台写入高 **+52.0%**。
- **对比 Dragonfly v2.1：** 全量同步快 **13.5%**，前台写入高 **+20.2%**；Dragonfly 借助每分片 `DFLY FLOW` 拥有更低的主节点 ΔPSS（`23.9 MB` vs. `45.3 MB`）。
- **坦诚取舍：** 在 ~100 MB 小数据集上，单通道因为直接走增量流式解复用而更快（`254 ms` vs. `535 ms`），双通道则先写入 `memfd_create` 再并行加载；但在多 GB 高写入场景下，双通道是防止 `client-output-buffer-limit` 断开风暴的关键保障。

### 写入并发下的无 `fork()` `BGSAVE` 与冷加载（历史对比：Valkey 8.1.9 与 Dragonfly v1.39）

测试集：**1M × 1 KB** 不可压缩随机数据（~1 GB，8 物理核 + 真实 NVMe；完整报告见 [`docs/benchmarks/rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)）：

| 引擎（8 物理核） | 空闲 `BGSAVE` | 写入下 `SET`（保留率） | 写入下 p99 / p99.9 | 写入下 CoW `+PSS` | 冷加载 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Rudis 0.1.0 (RDB)** | **1.97 s** (504 MB/s) | **1.31M ops/s (90.5%)** | **1.01 / 2.72 ms** | **+52.5 MB (+4.8%)** | **1.04 s** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 s (126 MB/s) | 194K ops/s (45.4%) | 7.78 / 16.9 ms | +224 MB (+17.1%) | 2.97 s |
| **Valkey 8.1.9 (8×1 多进程)** | 1.25 s (792 MB/s) | 1.64M ops/s (87.0%) | 0.75 / 3.71 ms | **+941 MB (+70.6%)** | 0.40 s |
| **Dragonfly v1.39 (RDB)** | 17.4 s (57.1 MB/s) | 728K ops/s (80.2%) | 1.18 / 4.00 ms | +729 MB (+67.0%) | 2.78 s |
| **Dragonfly v1.39 (Native DFS)** | 4.52 s (197 MB/s) | 624K ops/s (72.0%) | 1.65 / 5.38 ms | +29.0 MB (+2.7%) | 0.38 s |

Valkey 8×1 多进程虽能并行提速空闲保存与冷加载，但在写入并发下 8 进程同时 `fork()` 导致峰值内存暴涨 **+941 MB**（接近 2× 内存）；Rudis 保持单端口与标准 `dump.rdb`，写入保留率 **90.5%**，CoW 增量仅 **+52.5 MB**（比 Valkey 8×1 省 **17.9×**，比 Dragonfly RDB 省 **13.9×**）。

### 零停机 Valkey 迁移与并行 `DFLY FLOW`（8 核）

| 场景（8 线程 Release） | 优化前 / 基线 | 优化后（流式 / `DFLY FLOW`） | 关键指标 |
| :--- | ---: | ---: | :--- |
| **Valkey → Rudis 在线迁移**（`201K` Keys / `133 MB`） | 0.33 s (401 MB/s) | **0.20 s (659 MB/s)** | 对比 Dragonfly v1.39 **1.06×**；**0.39 ms** 切流（快 **75×**）+ 反向复制回滚 |
| **Rudis → Rudis 流式 `PSYNC2`**（`1M × 512 B`，`544 MiB`） | 1.25 s (436 MiB/s) | **0.85 s (641 MiB/s)** | 零落盘流式增量解复用 |
| **Rudis → Rudis 原生 `DFLY FLOW`**（`1M × 512 B`，`544 MiB`） | 1.25 s (436 MiB/s) | **0.69 s (790 MiB/s)** | 比缓冲 `PSYNC2` 快 **1.81×**，比流式 `PSYNC2` 快 **+23.2%** |

> **取舍：** `DFLY FLOW` 要求主从两端均为 Rudis；从 Redis/Valkey 迁移或复制时，Rudis 自动回退至标准 `PSYNC2` + 零落盘流式 RDB 解复用。

### 自行复现

```bash
cargo build --release
# 高写入下双通道全量同步（对比 Valkey 9.2.0 与 Dragonfly v2.1）
python3 -u scripts/benchmark_replication_dual_channel.py \
  --keys 400000 --val-size 256 --threads 6 \
  --master-cpus 0-5 --replica-cpus 6-11 --client-cpus 12-17
# Valkey -> Rudis 在线零停机迁移
python3 scripts/test_valkey_migration.py \
  --rudis-bin target/release/rudis \
  --valkey-bin /path/to/valkey-server \
  --dragonfly-bin /path/to/dragonfly
# 端到端复制与 DFLY FLOW 测试套件
cargo test --release --test e2e_replication -- --test-threads=1
```

---

*上一篇：[第 3 篇：集合数据结构与内存紧凑编码](03-collection-data-structures-and-memory-packing.md) | 下一篇：[第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容](05-cluster-ha-and-live-autoscaling.md) | [系列目录](README.md)*
