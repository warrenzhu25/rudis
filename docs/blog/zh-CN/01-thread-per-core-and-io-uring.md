> **语言：** [English](../01-thread-per-core-and-io-uring.md) | **中文**

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

> 对照代码阅读：源码导读[第 1 章](../../source-guide/01-startup-and-thread-per-core.md)、[第 2 章](../../source-guide/02-resp-parser-and-client-loop.md)、[第 3 章](../../source-guide/03-router-and-cross-shard-mailbox.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景：单线程天花板与多核扩展的三条路线

在多核服务器上运行传统的 Redis 兼容引擎时，很容易遇到一个经典现象：即使开启多线程 I/O（如 Valkey 的 `--io-threads`），读吞吐可以随着 I/O 线程增加而明显上升，但写吞吐却很快撞上一堵看不见的墙。原因是所有 I/O 线程只负责收发网络包和解析协议，真正修改哈希表的命令执行仍然挤在唯一一条主线程里排队。

这道单线程天花板并非历史失误，它恰恰成就了 Redis 的核心优雅之处：全进程只有一个线程会碰内存数据结构，因此任意多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）天然具备原子性，完全不需要考虑并发加锁或半成品状态。

真正的架构分叉点出现在「让所有 CPU 核心同时执行命令」的那一刻。业界主要有两条路线：

1. **共享状态 + 细粒度锁**：在共享内存里维护一张全局大哈希表，用互斥锁或读写锁保护桶或分区。
2. **Shared-Nothing（Thread-per-Core）**：把 keyspace 彻底按分片切开，每个 CPU 核心独占属于自己的那份数据，核心之间只通过消息传递协作。

第一条路在内存 KV 数据库上很难线性扩展，根源在于现代 CPU 的缓存一致性协议（MESI/MOESI）。每个物理核都有私有 L1/L2 缓存，内存以缓存行（cache line）为单位在核间流转。只要多个核心频繁争抢同一把锁——哪怕只是递增同一个原子计数器——硬件就必须反复把其他核心的缓存行置为失效并在核间搬运独占权。当哈希表查找本身极快时，跨核锁竞争与缓存行弹跳的代价很快就会盖过数据库计算本身。

下面把 Redis 生态里三种代表性的多核架构并排对比：

| 维度 | Valkey 9.2 (`--io-threads`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **执行模型** | 单命令主线程 + 多 I/O 线程 | Shared-nothing C++ 协程 + `io_uring` | Shared-nothing Rust 异步任务 + `io_uring` |
| **连接均衡** | 主线程 `accept()` 后轮询分发 | 每线程 `SO_REUSEPORT` | 每核 `SO_REUSEPORT` + 应用层空闲核领养 |
| **跨核通信** | 无（单线程拥有全部 key） | Proactor 协程消息 + VLL 锁 | 无锁点对点 SPSC 环形网格 + 按分片聚合 |
| **跨核多 key 原子性** | 天然串行 | 全触达分片获取 VLL 锁 | 乐观 Dekker Seqlock + VLL 兜底 |
| **复制协议** | 标准 `PSYNC` + 双通道 | 自研每分片 `DFLY FLOW` | 标准 `PSYNC2` + 双通道（兼支持 `DFLY FLOW`） |

**Valkey 9.2** 押注极致简单与零跨核协调，在单核预算内的负载上非常扎实；**Dragonfly v2.1** 押注 `io_uring` 上的 shared-nothing 协程配合 **VLL**（Very Lightweight Locking，按固定顺序给涉及分片加轻量锁）；**Rudis** 走了第三条路：基于 `io_uring` 的 shared-nothing Rust 异步任务、激进的 **Pipeline Squashing**（把同批流水线命令按目标分片折叠成单条消息）、乐观无锁 **Seqlock**（读端校验版本号不变即免锁确认快照一致），同时保持与标准 Redis `PSYNC2` 及 Cluster 生态的线级兼容。

---

## 2. 架构设计：单个 Rudis 核心的内部解剖

Rudis 启动时会为每个可用物理核创建一个专属工作线程并绑定核心，防止操作系统调度器迁移线程导致本地 L1/L2 热缓存失效。每个核心都是一台自包含的微型数据库，独占自己的事件循环、监听套接字与互不相交的数据切片：

```text
                       客户端 TCP / Unix Socket
                                  │
                  Linux 内核 SO_REUSEPORT (四元组哈希)
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
         ┌──────────────────────┐    ┌──────────────────────┐
         │ Core 0 (绑核)        │    │ Core 1 (绑核)        │
         │ Monoio io_uring loop │    │ Monoio io_uring loop │
         │ Rc<RefCell<LocalDb>> │    │ Rc<RefCell<LocalDb>> │
         │   ├─ RudisFlatTable  │◄──►│   ├─ RudisFlatTable  │
         │   ├─ TierManager     │    │   ├─ TierManager     │
         │   └─ PubSub shard    │    │   └─ PubSub shard    │
         └──────────────────────┘    └──────────────────────┘
                   ▲                           ▲
                   └── 无锁点对点 SPSC 环形通道 ──┘
                       (ShardMessage → CompactResp)
```

### 2.1 消灭中心接入瓶颈

传统多线程服务器往往用一条中心线程反复 `accept()`，再把连接句柄塞进队列分给工作线程，在突发建连风暴下很容易成为单点瓶颈。Rudis 让每个核心各自绑定开启 **`SO_REUSEPORT`** 的监听套接字，由 Linux 内核按四元组哈希直接把新连接唤醒到归属核心；若因客户端连接数较少导致内核哈希不均，单机模式下还会通过应用层连接移交把裸文件描述符转给当前最空闲的核领养。

### 2.2 `io_uring` + Monoio：让编译器守护无锁隔离

传统的 `epoll` 属于**就绪通知**模型：先系统调用等待哪些 socket 可读可写，再逐个发起 `read()`/`write()`。在极高吞吐下，频繁的用户态/内核态切换成本非常可观。Linux **`io_uring`** 将其改造成用户态与内核共享的双环形队列（提交环 SQ + 完成环 CQ）：Rudis 核心批量写入 I/O 提交项，一次系统调用通知内核，再直接在用户态收割完成事件。在禁用了 `io_uring` 的容器环境中，Rudis 启动探测一次后会自动透明降级到 `epoll`。

```text
用户态 (Rudis Core i)                      Linux 内核
┌───────────────────────────┐              ┌───────────────────────────┐
│ 将 read/write/accept 等   │  SQ (提交环) │ 消费 SQE，异步执行        │
│ 提交项 (SQE) 写入环形队列 ├─────────────►│ Socket I/O                │
│                           │              │                           │
│ 直接在用户态收割完成结果  │  CQ (完成环) │ 将完成事件 (CQE)          │
│ (CQE)，无需额外系统调用   │◄─────────────┤ 写回环形队列              │
└───────────────────────────┘              └───────────────────────────┘
```

在 Rust 异步运行时的选择上，工作窃取（work-stealing）模型（如 Tokio）会在任意 `.await` 处把任务动态迁移到其他 CPU 线程继续执行。为了防止多线程同时修改同一份数据，Rust 编译器会强制要求所有跨线程共享状态都包进 **`Arc<Mutex<T>>`**——其中 **`Arc`**（原子引用计数，Atomic Reference Counting）每次克隆或销毁都要执行跨核原子加减指令，**`Mutex`**（互斥锁）每次访问都要加锁争抢，等于把跨核缓存行同步和锁竞争重新请回了热路径。

Rudis 选择严格单线程的 **Monoio**：每个客户端连接都永远固定在接入它的那个核上，绝不跨线程迁移。因此本核私有的数据库实例 `LocalDb` 只需包装在 **`Rc<RefCell<LocalDb>>`** 中——其中 **`Rc`**（普通引用计数，Reference Counting）只是本核 L1 缓存里的一次普通整数加减，零跨核原子指令；**`RefCell`** 只在当前线程内做极轻量的运行时借用检查，零操作系统互斥锁。更妙的是，`Rc` 在 Rust 类型系统里天生不允许跨线程传递，**编译器在编译期就静态禁止任何其他核心碰触本核的哈希表与分层存储**——shared-nothing 从口头架构约定变成了编译器强制执行的铁律。

### 2.3 无锁点对点 SPSC 网格与「带哈希跨核」

每一对有序核心 `(源核, 目标核)` 之间都有一条专属的 **SPSC（单生产者单消费者）无锁环形队列**：单写者推进尾指针、单读者推进头指针，稳态下无需 CAS 自旋重试。

当入口核解析一条命令时，分片路由器会一次性算出 key 的 64 位哈希（兼容 `{hash_tag}`）并定位目标核：
- 如果目标正是本核，直接借用本地 `LocalDb` 同步执行，零通道开销；
- 如果目标在远端核，将消息连同已经算好的 `key_hash` 一并压入对应的 SPSC 环，等待栈上紧凑应答结构 `CompactResp` 返回。远端核收到后直接用现成哈希进入 SIMD 桶探测，省去二次计算。

---

## 3. 核心优化：打平多核架构的「跨核税」

Shared-Nothing 架构天然面临一笔「跨核税」：当核心数增加时，绝大多数单 key 命令都会落在非接入核上。如果客户端在一个 TCP 包里发送一整批 pipeline 命令，朴素的逐条跨核派发会产生大量串行往返与线程唤醒，吞吐反而会输给单线程引擎。

Rudis 用两条互补热路径彻底打平了这笔开销。

### 3.1 Pipeline Squashing：把混合流水线折叠成一次并行扇出

当入口核从 socket 一次性排空并解析出一批流水线命令（只要不含事务或阻塞控制命令）时，不会逐条跨核发送，而是进入流水线折叠器（`src/connection/squash.rs`）做一次线性扫描：

- **归属本核的命令**：当场同步执行，结果直接填入对应回复槽；
- **多 key 命令（如 `MGET`、`DEL`）**：直接拆散并折叠进同一批，按每个 key 的归属核分别归组，并在尾部记录拼接或求和区间；
- **归属同一远端核的多条命令**：按原有顺序合并成同一条批量消息，由 SPSC 环的严格 FIFO 保证天然维持同一 key 的写后读顺序，无需额外屏障。

扫描结束后，入口核并行向所有涉及的远端核各发**至多一条**批量消息，等全部返回后组装回包，通过一次 `io_uring` 写入送回客户端。原本需要数十次跨核往返与多轮屏障等待的混合批量请求，被压缩成了**单次并行扇出**。

```text
入口核 Core 0 — 单次线性扫描完成后：

  本核命令 ──► 当场同步执行完毕，写入回复槽

  发往 Shard 1 ──(合并为 1 条批量消息)──► 顺序执行该核所有子命令
  发往 Shard 3 ──(合并为 1 条批量消息)──► 严格 FIFO，保证写后读一致
```

### 3.2 独立 `MGET`/`MSET` 的零拷贝 Scatter-Gather

对于没有开启 pipeline 的独立多 key 命令（`src/router.rs`），Rudis 将派发与收尾拆成五步优化：

1. **单核快路径**：若所有 key 恰好落在本核，完全绕过通道，直接查表写入输出缓冲。
2. **不相交槽位零拷贝写回**：从线程本地对象池借出共享结果描述符，各远端核直接把查到的值写入各自不相交的下标槽位，彻底省去回包数组分配与二次合并拷贝。
3. **本地查表与远端通信重叠**：先非阻塞发出所有远端查询消息，再立即查询本核的 key，让 CPU 计算与核间传输真正并行。
4. **极短自旋优先于异步挂起**：跨核环形队列往返极快，先短暂自旋等待，未完成再退化到异步通知，省去绝大多数协程挂起与唤醒开销。
5. **常规路径绕开重锁**：默认走无锁乐观路径，仅在持续撞上并发跨核写时才回退到 VLL 锁。

---

## 4. 两个深度工程教训

### 教训 1：用 Dekker 乐观 Seqlock 解决跨核 `MSET` 的锁车队崩塌

跨核 `MSET` 和 `MGET` 必须守住 Redis 的**快照隔离**：并发 `MGET` 绝不能读到一条 `MSET` 写了一半的撕裂态。初版实现沿用了全触达分片加 VLL 锁的方案，正确性无懈可击，但在高并发随机多 key `MSET` 下，任意两条写命令都会碰触大量重叠分片，迅速形成全局锁车队，导致写吞吐断崖式暴跌。

破局的洞察非常朴素：两条操作不相交 key 的并发 `MSET` 彼此根本无需串行，唯一需要守住的不变量是不让 `MGET` 看到中间态。因此我们引入了 **4-atomic 乐观 Dekker Seqlock**，并在读者连续撞车数次后才退回 VLL 锁兜底防止饿死：

```rust
// src/router.rs — 4 个全局原子变量构成无锁读写协调协议
static XSHARD_WRITERS: AtomicU64 = AtomicU64::new(0);          // 当前活跃跨核写总数
static XSHARD_LOCKFREE_WRITERS: AtomicU64 = AtomicU64::new(0); // 正在走无锁快路径的写者数
static XSHARD_LOCKED_READERS: AtomicU64 = AtomicU64::new(0);   // 被迫进入加锁兜底的读者数
static XSHARD_EPOCH: AtomicU64 = AtomicU64::new(0);            // 每次跨核写递增的版本号

impl XShardWriteGuard {
    pub fn lock_free() -> Option<Self> {
        // Dekker 协议前两步（先写后读 + SeqCst 顺序一致内存序）：
        // 保证写端与加锁读端至少有一方必然看到对方的递增，绝不会同时放行。
        XSHARD_LOCKFREE_WRITERS.fetch_add(1, Ordering::SeqCst);
        if XSHARD_LOCKED_READERS.load(Ordering::SeqCst) > 0 {
            // 发现有读者正在请求一致性快照锁：主动撤销计数，退回 VLL 锁路径。
            XSHARD_LOCKFREE_WRITERS.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        // 稳态无锁快路径：递增活跃写者与全局版本号，放行并发 MSET。
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}
```

稳态下 `XSHARD_LOCKED_READERS` 恒为零：并发 `MSET` 全程无锁线性扩展，并发 `MGET` 只要在读写前后确认没有活跃写者且版本号未变，一轮即可无锁返回一致快照。

### 教训 2：`BytesMut::split_to` 造成的连接级内存驻留陷阱

在排查 Redis 官方 `lazyfree` 内存回归测试偶发失败时，我们在 `client_loop.rs` 发现了一个隐蔽的缓冲驻留问题：当客户端发来一条接近上限的大命令时，连接的 `BytesMut` 读缓冲会自动翻倍扩容；命令解析时通过 `split_to` 切走参数字节后，剩余的空闲容量恰好略低于「触发释放并换回小缓冲」的保留阈值。结果这条连接从此在整个生命周期里都一直钉着一块接近阈值的大内存。

修复方案非常直接：把每连接读缓冲的保留上限下调一半，并在丢弃大缓冲后主动刷新 `jemalloc` 线程缓存，彻底消除了长连接上的幽灵内存驻留。

---

## 5. 基准测试与坦诚权衡

### 5.1 测试环境与配置

| 配置项 | 参数 |
|---|---|
| 硬件规格 | 32 物理核 Linux 虚拟机（服务端 16 核，压测端 16 核，无超线程干扰） |
| 压测工具与负载 | `memtier_benchmark`，64 连接，1 KiB value，3 轮 5 秒交错取中位数 |
| 对比版本 | Rudis vs. Dragonfly v2.1 vs. Valkey 9.2.0（`--io-threads 16`） |

### 5.2 核心吞吐对比（16 物理核）

| 负载类型 | Rudis (ops/s) | Dragonfly v2.1 (ops/s) | Valkey 9.2 (ops/s) | 相对 Dragonfly | 相对 Valkey |
|---|---:|---:|---:|---:|---:|
| `SET`（pipeline 16） | **2.61M** | 2.38M | 563K | 1.10× | **4.64×** |
| `GET`（pipeline 16） | **2.39M** | 1.63M | 1.32M | 1.47× | **1.82×** |
| `SET`（无 pipeline） | **544K** | 462K | 323K | 1.18× | **1.68×** |
| `GET`（无 pipeline） | **597K** | 472K | 508K | 1.27× | **1.18×** |
| `MGET` 10 随机 key（pipeline 8） | **1.02M** | 424K | 353K | **2.41×** | **2.89×** |
| `DEL` 10 随机 key（pipeline 8） | **851K** | 403K | 652K | **2.11×** | **1.31×** |

### 5.3 关键优化与边界对比

| 场景说明 | 对比维度 | 量化结果 | 根因说明 |
|---|---|---|---|
| 16 核随机多 key `MSET` | 初版全 VLL 锁 vs. Dekker Seqlock | 避免 −98% 吞吐暴跌 | 消除全局分片锁车队 |
| 8 核中等大包 `SET`（64–256 KiB） | Rudis vs. Valkey 9.2 | 0.82×–0.88×（落后） | 接入核分配、归属核释放的跨线程 `jemalloc` 开销 |
| 8 核超大包 `SET`（4 MiB KV-Cache 块） | Rudis vs. Valkey 9.2 | 5.26 vs. 5.03 GB/s（1.05×） | 内存带宽主导性能，Rudis 重新反超 |

### 5.4 坦诚权衡：Rudis 目前跑输的两个区间

1. **低核数且无 pipeline 的单步写删**：在核数不足以打满单主线程、又没有 pipeline 摊薄跨核跳数的场景下，Valkey 的零跳转优势依然很扎实。
2. **中等大包（数十到数百 KiB）跨核写**：接入核从本地 arena 分配读缓冲，随后由目标归属核覆盖释放，大部分写入承受跨线程释放开销；当单包增大到数 MiB 级时，内存拷贝带宽成为主导，Rudis 重新反超。

### 5.5 本地复现

```bash
cargo build --release
python3 scripts/benchmark_multicore_suite.py
```

---

*上一篇：[序章：为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库](00-why-we-built-rudis.md) · [返回系列目录](README.md) · 下一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)*
