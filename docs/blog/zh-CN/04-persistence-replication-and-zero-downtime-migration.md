> **语言：** [English](../04-persistence-replication-and-zero-downtime-migration.md) | **中文**

# 第 4 篇：无 `fork()` 持久化、双通道复制与零停机迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

> 对照代码阅读：源码导读[第 6 章](../../source-guide/06-persistence-and-replication.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景：为什么 `fork()` 伤筋动骨，以及 `PSYNC2` 如何工作

内存数据库断电后数据会清零，因此必须提供两项核心能力：**持久化**（把内存数据落盘）和**主从复制**（把数据实时同步到从节点）。在 Redis 生态里，持久化有两种常见格式：
- **RDB（Redis Database）**：某一时间点的二进制全量快照文件，恢复速度快；
- **AOF（Append-Only File）**：逐条记录所有写命令的追加日志，配合定期重写压缩防止体积无限膨胀。

十五年来，Redis 和 Valkey 生成时间点快照，靠的一直是一个 Unix 系统调用：**`fork()`**。需要后台快照（`BGSAVE`）、重写 AOF、或给新从节点发送全量数据时，进程调用 `fork()` 复制出一个子进程。这里用到了 Linux 虚拟内存的**写时复制**（Copy-on-Write，CoW）：父子进程起初共享同一份物理内存页，父进程修改某一页时，内核才把这一页单独复制一份。于是子进程可以从容地把“冻结”的数据写盘或发到网络，父进程继续服务客户端。

在单线程 C 进程里，`fork()` 非常巧妙；但在高写入负载和现代多线程引擎里，它暴露出三大致命痛点：

1. **同步复制页表的停顿**：Linux 通过多级页表把虚拟地址映射到 4 KiB 大小的物理内存页。当一个内存实例存满几十 GB 数据时，页表本身就高达上百 MB。`fork()` 必须在主线程里同步拷贝整张页表，期间事件循环完全冻结。
2. **按页复制带来的内存放大**：硬件按 4 KiB 一页管理内存。客户端哪怕只改了一个十几字节的 key，也会触发缺页中断，内核要复制整整 4 KiB。哈希表的 key 随机分布在内存各处，快照期间只要改动一小部分数据，几乎所有内存页都会被复制。这就是 Redis 运维手册一直要求“至少留一半空闲内存”的原因。
3. **与多线程和 `io_uring` 水火不容**：在 POSIX 规范下，多线程进程调用 `fork()` 后，子进程里只保留发起调用的那一条线程，其余核心的线程状态、内存分配器缓存以及内核 **`io_uring`** 异步环形队列全部失效。

主从复制用的 **`PSYNC2`**（Redis 的标准复制协议）还有单连接的瓶颈。从节点连上后发送 `PSYNC <复制ID> <偏移量>`：

- 落后不多时，主节点从环形积压缓冲区补发缺的部分（部分重同步，`+CONTINUE`）；
- 新的从节点则要先接收一份完整的 RDB 快照（全量同步，`+FULLRESYNC`），然后才是快照期间产生的写命令。

单连接的 `PSYNC2` 在传 RDB 的时候没法同时发送实时写入，这些命令只能堆在主节点给这个从节点的输出缓冲区里。一旦超过上限（`client-output-buffer-limit replica`），主节点就会把从节点断开。

| 对比维度 | Valkey 9.2 | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **快照一致性机制** | 操作系统 `fork()` 页级 CoW | 用户态 Key 级 CoW（自研 DFS 格式） | 用户态 Key 级 CoW（标准 RDB v11 与 Multipart AOF） |
| **高写入 CoW 内存放大** | 极高（4 KiB 页级放大） | 极低（仅拷贝被改动的 key） | 极低（仅序列化游标前方被改动的 key） |
| **复制协议与通道** | 标准 `PSYNC2` + 双通道 | 自研每分片 `DFLY FLOW` | 标准 `PSYNC2` + 双通道（默认开启）+ 内部 `DFLY FLOW` |
| **外部无缝迁移** | 原生兼容 | 需转换或有限兼容 | 原生兼容 Redis/Valkey 双向无盘流式迁移与回滚 |

---

## 2. 架构设计：用户态 Key 级 CoW、双通道与零落盘流式加载

### 2.1 用户态 Key 级 CoW（`AofImage`）

制作时间点 $T$ 的一致快照，本质上只需防住一种竞态：客户端在后台扫描游标走到某个 key *之前*，把它覆盖或删掉了。Rudis 完全抛弃 `fork()`，在用户态通过快照迭代器 **`AofImage`**（`src/aof.rs`、`src/replication.rs`）以三步优雅解决：

```text
  传统 Redis / Valkey：操作系统 fork() 页级 CoW
  ─────────────────────────────────────────────────────────────────────
  改动一个 16 B Key ──► 硬件缺页中断 ──► 内核拷贝整张 4,096 B 物理页
  （高写入下物理内存接近翻倍）

  Rudis：用户态 Key 级 CoW（AofImage）
  ─────────────────────────────────────────────────────────────────────
  1. 极短协调切点（ReplicationHub::apply_token）
     所有分片在统一逻辑时间点打上快照版本号 T（跨核 MSET / 事务绝不撕裂）

  2. 每分片增量扫描（与正常客户端请求穿插执行，核间无锁）
     [RawSegment 0] [RawSegment 1] ... ──► 持续产出标准 RDB v11 分块

  3. 实时写入的旧值钩子（仅当被改 Key 位于扫描游标前方时触发）
     客户端执行 SET k "新值"
       ├─► 先把 k 的"旧值"序列化进快照缓冲
       ├─► 为 k 打上「本轮快照已导出」标记
       └─► 再把"新值"正常写入内存哈希表
```

同一套无 `fork()` 迭代器同时驱动全量 RDB 快照（`BGSAVE`）、多段式 AOF（Multipart AOF）重写以及从节点全量同步，彻底消除了操作系统页级拷贝带来的内存翻倍与事件循环冻结。

### 2.2 双通道复制：把全量快照与实时增量拆开跑

Rudis 实现了与 Valkey 8 / Redis 8 兼容的**双通道复制**（`repl-rdb-channel yes`，默认开启）：从节点另外建一条 TCP 连接，专门接收 RDB 快照；原来的复制连接不再被快照占住，可以在传快照的同时实时转发写命令。即使主节点在持续大量写入，输出缓冲区也几乎不会堆积，避免了“缓冲区超限 → 断开 → 重连 → 再超限”的循环。

### 2.3 零落盘流式 RDB 解复用与分片直连 `DFLY FLOW`

传统的全量加载有两重叠加浪费：先干等整份 RDB 落盘或收完，再让每个分片把整份文件从头扫一遍、丢弃不属于自己的绝大多数 key。Rudis 按迁移来源提供两条互补高速路径（`src/redis_rdb.rs`、`src/replication.rs`）：

```text
外部迁移（Redis / Valkey ──► Rudis，走标准 PSYNC2）：
  TCP 字节流 ──► StreamingRdbDemuxer（边收边解析键头与增量 CRC64，零解压）
                   ├──► Shard 0：并行 SIMD LZF 解压 + 写入暂存 ShardDb
                   ├──► Shard 1：并行 SIMD LZF 解压 + 写入暂存 ShardDb
                   └──► ... Shard N-1 ──► 校验通过 ──► 原子切换生效

内部复制（Rudis ◄──► Rudis，走 DFLY FLOW）：
  Master Shard 0 ── 独立 TCP 流 ──► Replica Shard 0（直写暂存库，免重哈希）
  Master Shard 1 ── 独立 TCP 流 ──► Replica Shard 1（直写暂存库，免重哈希）
  ...
  Master Shard N-1 ─ 独立 TCP 流 ─► Replica Shard N-1（全量与增量彻底并行）
```

- **从外部平滑迁入（`StreamingRdbDemuxer`）**：从 Redis 或 Valkey 迁入时，接收数据的协程一边收 TCP 数据，一边解析每条记录的 key 并增量计算 **CRC64**（检测传输损坏的 64 位校验和），把还没解压的原始数据直接交给 key 所属的分片。各分片在自己的核上并行解压，写进一个暂存的数据库（staging `ShardDb`）；收到结束标记、校验通过后，原子地切换过去。全程不写临时文件。
- **Rudis 内部复制（`DFLY FLOW`）**：当主从两端均为 Rudis 且开启并行流时，主节点的每个分片各自拉起一条独立 TCP 连接直连从节点的对应分片，数据无需重算哈希也无需跨核中转，全量与增量复制全部并行跑在各自的 `io_uring` 事件循环上。

---

## 3. 核心优化：全量同步剖析与 SIMD 向量化解压

### 3.1 揪出初版全量同步的三大瓶颈

初版 `PSYNC2` 全量同步跑完双端性能剖析（Profile）后，我们发现耗时的三大元凶竟然几乎三足鼎立：

1. **主节点串行序列化**：发送线程逐个分片拉取数据再同步写入 socket，其余核心全部空转，CPU 计算与网络传输完全没有重叠。
2. **从节点逐字节查找结束标记**：无盘复制使用 `$EOF:<40位十六进制标记>` 划定 RDB 结尾，初版用朴素的滑动窗口逐字节比对，在数百 MB 数据流上白白烧掉了大量纯 CPU。
3. **多核重复做全量校验**：所有工作分片各自对着整份 RDB 独立跑了一遍完整的 CRC64 校验。

针对这三处症结，我们实施了三管齐下的改造：
- **主节点全核并行序列化**：所有分片并发序列化 RDB 数据块并汇聚到统一的网络发送器；为了保证乱序汇聚的字节流对 Redis/Valkey 也完全合法，每个分块前都自动加上 2 字节的 `SELECTDB` 指令声明所属逻辑库号。
- **SIMD 字符串搜索与边界衔接**：用底层向量化加速的 `memchr::memmem::find` 搜索结束标记，并维护一个 39 字节的边界衔接缓冲（carry buffer），精确捕获刚好跨过相邻两次网络 `read()` 边界的 40 字节标记，实现零回扫。
- **收包循环内流式 CRC64**：接收缓冲器 `RdbSpool` 用 8 字节滑动尾数组边收包边更新校验和，收完一次性校验通过后打上已验证标记，所有加载分片直接跳过重复校验。

### 3.2 用安全 Rust 向量原语加速 LZF 解压

RDB 文件常用 **LZF** 算法压缩字符串。最初的解压代码复制重复片段时，用的是逐字节 `Vec::push` 的循环。后来换成了能用上底层 SIMD 加速的 safe Rust 方法：同一个字节重复多次用 `resize`（底层是 `memset`）；不重叠的块复制用 `extend_from_within`（底层是 `memcpy`）；短的重叠复制用倍增拷贝。RDB 加载和自适应内存压缩的 CPU 开销都明显下降。

---

## 4. 三个深度工程教训

### 教训 1：为什么纯内存 `Vec<u8>` 比落盘 `mmap` 慢——以及 `memfd_create` 的逆转

实现无盘加载（`repl-diskless-load=on-empty-db`）时，直觉上把 RDB 直接收进内存里的 `Vec<u8>`，应该比先写临时文件、再 **`mmap`**（把文件映射到进程的地址空间）更快。实测结果正好相反：`Vec<u8>` 明显更慢。

原因在无盘复制的协议格式：主节点以 `$EOF:<标记>` 结尾流式发送，**事先不知道整份 RDB 有多大**。从节点的 `Vec<u8>` 只能从小容量开始一次次翻倍扩容；每翻倍一次，jemalloc 都要申请一块更大的连续内存，再把之前的几百 MB 数据整块复制过去。接收几百 MB 的数据，在内存里额外搬了大约三倍的量。而写临时文件，只是在内核的页缓存里按 4 KiB 一页逐步分配，之后再以 O(1) 的代价映射成一段连续的内存。

Linux 提供了一个完美兼得「零磁盘 I/O」与「零倍增拷贝」的系统调用——**`memfd_create`**（在纯内存里创建一个没有磁盘路径的匿名文件描述符）：

```rust
// src/replication.rs — 用 Linux memfd_create 实现零落盘、零倍增拷贝的 RDB 接收缓冲
// 创建纯内存匿名文件描述符（不写磁盘，只读容器环境同样可用）
let fd = unsafe { libc::memfd_create(c"rudis_rdb".as_ptr(), libc::MFD_CLOEXEC) };
// 收包阶段：直接向匿名内存文件追加写入，内核按 4 KiB 页增量分配，完全避免 Vec 倍增拷贝
spool_file.write_all(chunk)?;
// 加载阶段：O(1) 映射为只读连续视图并提示内核顺序预读；
// 加载完毕销毁对象时自动 munmap，物理内存立即 100% 归还操作系统。
let mmap = unsafe { memmap2::MmapOptions::new().map(&spool_file)? };
```

换上 `memfd_create` 后，无盘加载既保持了零磁盘写入，又彻底甩掉了 `Vec<u8>` 的几何拷贝税。

### 教训 2：共享流式迭代器被 2 字节二进制帧污染的线上事故

主节点并行序列化改造中，我们在每个分块前加上了 2 字节二进制的 `SELECTDB` 指令，以保证多逻辑库场景下 RDB 合法。合入当晚，集群原子槽迁移测试（`atomic-slot-migration`）立刻全线挂掉。

排查发现，快照迭代器 `AofImage` 有三个调用方：后台快照 `BGSAVE`（输出二进制 RDB）、从节点全量同步（输出二进制 RDB）、集群原子槽迁移（输出**文本**的 RESP `RESTORE` 命令流）。那 2 字节的二进制头被直接写进了文本的 RESP 流，目标节点的协议解析器立刻就出错了。

用显式状态判断守卫二进制帧输出后问题立刻修复：

```rust
// src/aof.rs — 共享快照迭代器必须显式区分二进制 RDB 与文本迁移协议边界
if self.migration.is_none() {
    // 仅在 BGSAVE 与从节点全量同步（二进制 RDB 流）中写入 SELECTDB 帧；
    // 集群原子槽迁移走文本 RESP 流，绝不能混入二进制操作码。
    out.extend_from_slice(&[RDB_OPCODE_SELECTDB, db_idx as u8]);
}
```

这次教训让我们定下铁律：凡是跨子系统复用的流式迭代器，必须把线协议格式边界显式编码在状态机里。

### 教训 3：高写入下的单连接重连风暴

在持续大量写入、从节点输出缓冲上限又设得较小的压测下，单连接的 `PSYNC2` 陷入了死循环：快照还没发完，积压的写命令就超过了输出缓冲上限，主节点为防止内存耗尽把从节点断开；从节点马上重连、从头再来，连续失败十几次也建不起复制。开启双通道复制后，实时写入通过主连接及时发出，从节点第一次就建立了复制，没有断开过。

---

## 5. 基准测试与坦诚权衡

### 5.1 测试环境与配置

| 测试项 | 硬件与隔离配置 |
|---|---|
| 双通道高写入全量同步 | 32 物理核 Linux 虚拟机（`taskset` 隔离：Master 6 核、Replica 6 核、压测端 6 核；`400K × 256 B`，全程持续 `SET`） |
| 无 `fork()` `BGSAVE` 与冷加载 | 8 物理核 + 真实 NVMe SSD；`1M × 1 KB` 不可压缩随机数据（约 1 GB） |
| 在线迁移与 `DFLY FLOW` | 8 线程环回，分别测试 `201K` Keys（`133 MB`）Valkey 迁移与 `1M × 512 B`（`544 MiB`）同步 |

### 5.2 高写入并发下双通道全量同步（对比 Valkey 9.2.0 与 Dragonfly v2.1）

完整报告见 [`docs/benchmarks/replication_dual_channel.md`](../../benchmarks/replication_dual_channel.md)。

| 引擎 / 模式 | 全量同步 (s) | Master ΔPSS (MB) | 复制缓冲 (MB) | 前台写入 (ops/s) | P99 (ms) | 相对 Valkey 同步速度 |
|---|---:|---:|---:|---:|---:|---:|
| **Rudis 0.1.0（双通道 ON，默认）** | **0.535** | 45.3 | **4.45** | **845K** | 0.99 | **13.1×** |
| **Rudis 0.1.0（双通道 OFF）** | **0.254** | 68.8 | 14.1 | 795K | 1.10 | **27.5×** |
| Valkey 9.2.0 | 6.99 | 261 | 215 | 556K | 1.03 | 1.00× |
| Dragonfly v2.1 | 0.618 | **23.9** | N/A\* | 703K | **0.82** | 11.3× |

*\* Dragonfly 未填充 `INFO memory` 的复制缓冲字段，其主节点物理内存峰值增量取自 `/proc/<pid>/smaps_rollup`（`23.9 MB`）。*

### 5.3 写入并发下无 `fork()` `BGSAVE` 与冷加载（历史对比：Valkey 8.1.9 与 Dragonfly v1.39）

完整报告见 [`docs/benchmarks/rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)。

| 引擎（8 物理核） | 空闲保存 (s) | 保存带宽 (MB/s) | 写入 `SET` (ops/s) | 保留率 (%) | P99 (ms) | P99.9 (ms) | CoW +PSS (MB) | 冷加载 (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Rudis 0.1.0 (RDB)** | 1.97 | 504 | 1.31M | **90.5** | 1.01 | **2.72** | 52.5 | 1.04 |
| Valkey 8.1.9 (1×8 RDB) | 7.88 | 126 | 194K | 45.4 | 7.78 | 16.9 | 224 | 2.97 |
| Valkey 8.1.9 (8×1 多进程) | **1.25** | **792** | **1.64M** | 87.0 | **0.75** | 3.71 | 941 | 0.40 |
| Dragonfly v1.39 (RDB) | 17.4 | 57.1 | 728K | 80.2 | 1.18 | 4.00 | 729 | 2.78 |
| Dragonfly v1.39 (Native DFS) | 4.52 | 197 | 624K | 72.0 | 1.65 | 5.38 | **29.0** | **0.38** |

### 5.4 无盘加载方案、在线迁移与核心优化对比

| 无盘加载缓冲方案（`1M × 512 B`，`545 MiB` RAM） | 耗时 (s) | 吞吐 (MiB/s) | 磁盘写入 (MB) | 对比 |
|---|---:|---:|---:|---:|
| `disabled`（临时文件 + `mmap`） | 1.13 | 484 | 524 | 基线 |
| `on-empty-db`（`Vec<u8>`） | 1.52 | 360 | 0 | −35% |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.25** | **437** | **0** | **+21% vs. `Vec`** |

| 迁移与复制场景（8 线程） | 基线耗时 (s) | 基线带宽 (MB/s\*) | 优化后耗时 (s) | 优化后带宽 (MB/s\*) | 提升 |
|---|---:|---:|---:|---:|---:|
| **Valkey → Rudis 在线迁移**（`201K` Keys，`133 MB`） | 0.33 | 401 | **0.20** | **659** | **1.64×** |
| **Rudis → Rudis 流式 `PSYNC2`**（`1M × 512 B`，`544 MiB`） | 1.25 | 436 | **0.85** | **641** | **1.47×** |
| **Rudis → Rudis 原生 `DFLY FLOW`**（`1M × 512 B`，`544 MiB`） | 1.25 | 436 | **0.69** | **790** | **1.81×** |

*\* 第 1 行为十进制 MB/s；第 2–3 行为二进制 MiB/s。Valkey → Rudis 在线迁移切流写停顿为 `0.39 ms`（比 Dragonfly v1.39 快 `1.06×`，停顿短 `75×`），并支持反向复制自动回滚。*

| 其他核心优化项 | 优化前 | 优化后 | 提升 / 效果 |
|---|---:|---:|---:|
| `1M × 512 B` 全量同步（8 核并行 + SIMD + 流式 CRC） | 3.05 s (189 MB/s) | **0.97 s (594 MB/s)** | **3.14×** |
| `2M × 64 B` 全量同步（8 核并行 + SIMD + 流式 CRC） | 1.05 s | **0.47 s (4.29M keys/s)** | **2.25×** |
| 向量化 LZF 解压（JSON 自适应压缩） | 逐字节循环 | 安全 Rust SIMD 原语 | 加载 CPU 降 **>3×**；+8% `GET` 换 −80.8% 有效内存 / −64.4% RSS |
| 60 MB/s 写入 + 32 MB 输出缓冲上限建链 | 单连接循环断开 13–18 次 | 双通道首次 2.30 s 建链 | 零断开 |

### 5.5 坦诚权衡

1. **小数据集上单通道略快于双通道**：当全量数据只有上百 MB 时，单通道走边收边解复用耗时更短，而双通道会先落入 `memfd_create` 再并行加载；但在数 GB 且伴随高写入的生产环境里，双通道是防止输出缓冲打爆引发断开风暴的关键保险。
2. **多进程 Valkey 的极限落盘与内存代价**：8 进程部署的 Valkey 靠多进程并行实现了最快的空闲落盘与冷加载，代价是高写入下同时 `fork()` 引发近乎翻倍的 CoW 内存暴涨以及复杂的运维拓扑；Rudis 以单端口、标准 `dump.rdb` 换取了极低的 CoW 内存增量与稳定的前台保留率。
3. **`DFLY FLOW` 仅限同构复制**：分片直连并行流要求主从两端均为 Rudis；与 Redis 或 Valkey 互通迁移时，Rudis 自动透明回退到标准 `PSYNC2` 零落盘流式加载。

### 5.6 本地复现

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

## 6. 原生数据库 CDC：零中间件直连 PostgreSQL 与 MySQL（`src/cdc.rs`）

前面讨论的都是 Redis / Valkey 与 Rudis 之间的数据同步，但生产环境里另一大高频需求是**把上游关系型数据库（PostgreSQL / MySQL）的变更实时同步到缓存层**。

### 6.1 传统 CDC 缓存同步链路的痛点

传统做法通常要串联一套笨重的链路：**数据库 → Debezium / Canal → Kafka → 业务消费服务 → Redis**。这套架构至少带来三个现实问题：

1. **运维栈沉重**：仅仅为了维护“数据库行变更 → 缓存更新 / 失效”，就必须额外部署并值守 Debezium Connect、Kafka 集群以及独立消费者进程；
2. **端到端延迟放大与一致性脆弱**：每多一跳中间件就多一次序列化与刷盘延迟，业务写入数据库后立刻读缓存时，很难判断是否已经同步到最新事务位点（LSN / Binlog Position）；
3. **重启与补数复杂**：消费者宕机后需要手工对齐位点，首次建表接入还要额外写离线刷缓存脚本。

### 6.2 Rudis 原生 CDC 架构设计

Rudis 直接把轻量级 CDC 客户端内建在主进程中（`src/cdc.rs`），通过 `CDC.CREATE` / `CDC.STATUS` / `CDC.LIST` / `CDC.PAUSE` / `CDC.RESUME` / `CDC.DROP` / `CDC.WAIT` 一组 RESP 命令完成全生命周期管理，彻底省掉 Debezium 与 Kafka 中间层：

```text
  PostgreSQL (pgoutput v1 + rustls TLS + SNAPSHOT yes) ──┐
                                                         ├──► 统一传输无关 IR (CdcChange)
  MySQL (v10 Binlog v4 + rustls TLS + caching_sha2 +     │             │
         SNAPSHOT yes) ──────────────────────────────────┘             ▼
                                                        BufReader + 事务级 Pipelined 环回 RESP 写入
                                                           （本地实测 90,840 rows/s 持续吞吐）
                                                                       │
                                                 ┌─────────────────────┴─────────────────────┐
                                                 ▼                                           ▼
                                       MODE hash | invalidate                   原子 LSN 检查点落盘
                                     + CDC.WAIT <name> <lsn>             (rudis_cdc_checkpoints_<port>.json)
```

核心工程设计包括五点：

1. **双源原生协议解析，零外部驱动依赖**：
   - **PostgreSQL `pgoutput` 逻辑复制**（v1 协议）：原生解析 `Relation`、`Insert`、`Update`、`Delete`、`Commit` 消息，支持可选 **`SNAPSHOT yes`** 在建立逻辑复制槽时自动执行首轮全量表快照，随后无缝衔接增量流；
   - **MySQL v10 行级 Binlog v4**：纯 Rust 实现 `mysql_native_password` 与 MySQL 8 默认 **`caching_sha2_password`**（基于 `ring::digest::SHA256`）认证握手及 `COM_BINLOG_DUMP`，解析 `TABLE_MAP_EVENT`、`WRITE_ROWS_EVENT_V2`、`UPDATE_ROWS_EVENT_V2`、`DELETE_ROWS_EVENT_V2` 与 `XID_EVENT`，支持可选 **`COLUMNS`** 列名映射，以及 **`SNAPSHOT yes`** 初始全量表快照（通过 `COM_QUERY` + `ColumnDefinition41` 拉取存量行并在 `CDC.STATUS` 中上报 `snapshot_rows`）。
2. **原生 `rustls` TLS 云数据库直连能力**：
   - 统一抽象 **`CdcStream`** 传输层，分别支持 PostgreSQL `SSLRequest` 升级握手与 MySQL `CLIENT_SSL` 能力协商，原生兼容 **`sslmode=require|verify-ca|verify-full`** 与自定义 CA 证书路径 **`sslrootcert`**，无需外挂代理即可直连 RDS / Cloud SQL / Aurora 等托管云库。
3. **统一 `CdcChange` 中间表示与事务级 Pipelined 写入**：
   - PostgreSQL 与 MySQL 两个协议适配器在解码后都输出统一的、传输无关的 **`CdcChange`** 中间表示（IR），复用同一套下游缓存写入管线；
   - 读取端使用 **`BufReader`** 减少系统调用，应用端按事务边界将整批变更打包为 **Pipelined 环回 RESP 命令**一次性提交。本地压测中，单订阅持续写入吞吐达到 **90,840 rows/s**。
4. **双缓存模式与读己之写一致性**（`CDC.WAIT`）：
   - 支持 **`MODE hash`**（将数据库行字段实时物化为 Redis Hash，删行自动 `DEL`）与 **`MODE invalidate`**（任意行变更自动精准 `DEL` 对应缓存键，适配 Cache-Aside 模式）；
   - 提供 **`CDC.WAIT <name> <lsn> [timeout_ms]`** 命令：业务向数据库提交事务拿到 LSN 后，可阻塞等待 Rudis CDC 追平到该位点再读取缓存，以极简方式提供 **Read-Your-Writes**（读己之写）语义。
5. **原子检查点持久化与崩溃续传**：
   - 每次事务提交位点推进后，引擎以写临时文件加原子重命名的方式持久化到 **`rudis_cdc_checkpoints_<port>.json`**；进程崩溃或滚动重启后自动从上次已落盘的 LSN 断点续传，避免丢数据或重复全量回放。

```bash
# 端到端验证 PostgreSQL pgoutput、MySQL Binlog v4、SNAPSHOT、CDC.WAIT 与断点续传
cargo test --test e2e_cdc
```

---

*上一篇：[第 3 篇：集合数据结构、位压缩小字符串与原生扩展](03-collection-data-structures-and-memory-packing.md) | 下一篇：[第 5 篇：内建 Sentinel 高可用、原子槽迁移与 250 ms 在线集群弹性扩缩容](05-cluster-ha-and-live-autoscaling.md) | [系列目录](README.md)*
