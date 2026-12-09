> **语言：** [English](../01-thread-per-core-and-io-uring.md) | **中文**

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

---

## 1. 背景：单线程天花板与吃满 16 核的三条路线

假设你租了一台 32 物理核 Linux 虚拟机，把一个 Redis 兼容服务器绑在 16 个物理核上，再用另外 16 个物理核跑 `memtier_benchmark`（64 连接、pipeline 深度 16，即一次网络往返打包发 16 条命令）。如果被测对象是开启 `--io-threads 16` 的 Valkey 9.2，你会看到一个极具启发性的现象：`GET` 能稳步扩展到 **1.32M ops/s**，但 `SET` 却卡死在 **563K ops/s**——15 个核正忙着读写 socket、解析 RESP（Redis 文本线协议）和序列化回包，可每一条写命令依然只能挤在唯一一条主执行线程里排队。

这道单线程天花板，是 Redis 生态里最古老也最核心的架构张力。Redis 的单线程事件循环并非历史偶然，它恰恰成就了任意多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）的天然原子性：当全进程只有一个线程会碰哈希表时，根本不存在第二个线程来偷看半成品状态或争抢指针。

真正的难题从你想把 16 核、32 核甚至 64 核都投入到“命令执行”本身那一刻开始。一旦多个 CPU 核心同时执行命令，你必须在两个世界里二选一：

1. **共享状态 + 加锁**：在共享内存里维护一张大哈希表，用互斥锁或读写锁保护桶或分区。
2. **Shared-Nothing（Thread-per-Core）**：把 keyspace 彻底切分，每个 CPU 核心独占属于自己的数据切片，核心之间只通过消息传递协作。

为什么第一条路在内存 KV 数据库上很难线性扩展？答案藏在 CPU 缓存层级里。现代服务器处理器上，每个物理核都有私有 L1/L2 缓存，内存以 64 字节的 **缓存行（cache line）** 在核间流转。只要两个核心争抢同一把锁——哪怕只是同时递增同一个原子计数器——硬件缓存一致性协议（MESI/MOESI）就必须把其他核心 L1 里的该缓存行置为失效，再通过核间互联把独占权搬运过来。本地 L1 命中约 ~1 ns，而高竞争缓存行的跨核弹跳要花几十纳秒并阻塞流水线。对于哈希表查找本身只要几十纳秒的 `GET`/`SET` 而言，锁竞争很快就会比数据库计算本身还贵。

在钻进 Rudis 源码之前，先把 Redis 生态里三大现代多核引擎并排放在一张桌子上：

| 维度 | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **执行模型** | 1 个命令主线程 + N 个 I/O 线程 | Shared-nothing C++ 协程（Helio）+ `io_uring` | Shared-nothing Rust 异步任务（Monoio）+ `io_uring` |
| **连接均衡** | 主线程 `accept()` 后轮询分给 I/O 线程 | 每线程 `SO_REUSEPORT` | 每核 `SO_REUSEPORT`（Linux 内核四元组哈希） |
| **跨核 RPC** | 无（单线程拥有全部 key） | Proactor 协程消息 + VLL 锁 | 无锁点对点 SPSC 环形通道 Mesh + 按分片批量聚合 |
| **跨 Shard `MGET`/`MSET`** | 天然串行 | 全触达 shard 获取 VLL 锁 | 4-atomic 乐观 seqlock + VLL 兜底 |
| **复制协议** | 单连接 `PSYNC` + 双通道 | 自研每 shard `DFLY FLOW` | 标准 Redis `PSYNC2` + 双通道（另兼容主端 `DFLY FLOW`） |

**Valkey 9.2** 押注极致简单与零跨核协调——当业务吞吐落在单核预算之内时优势扎实。**Dragonfly v2.1** 押注 `io_uring`（Linux 内核异步环形队列 I/O 接口）上的 shared-nothing C++ 协程，配合 **VLL**（Very Lightweight Locking，按固定顺序给涉及分片加轻量锁的并发协议）与自研 `DFLY FLOW` 复制。**Rudis** 走了第三条路：基于 `io_uring` 的 shared-nothing Rust 异步任务、激进的 **Pipeline Squashing**（把同一批流水线命令按目标分片折叠成最多一条消息）、跨 shard `MSET`/`MGET` 的乐观无锁 **seqlock**（顺序锁，读端核对版本号不变即免锁确认快照一致），同时保持与标准 Redis `PSYNC2`（增量复制协议）和 Cluster 工具链的线级兼容。

---

## 2. 架构与数据结构：单个 Rudis 核心的内部解剖

Rudis 启动时（`src/server.rs`），会拉起 `N` 个 OS 工作线程（`--threads`，默认 `min(可用核数, 8)`），并将线程 `i` 严格绑定到物理核 `i`。绑核可避免 OS 调度器迁移线程导致 L1/L2 热缓存瞬间失效。每个核心都是一台自包含的微型数据库，独占自己的事件循环、监听套接字与互不相交的 keyspace 切片：

```text
                       客户端 TCP / Unix Socket
                                  │
                  Linux 内核 SO_REUSEPORT (四元组哈希)
                    ┌─────────────┴─────────────┐
                    ▼                           ▼
         ┌──────────────────────┐    ┌──────────────────────┐
         │ Core 0 (绑核)         │    │ Core 1 (绑核)         │
         │ Monoio io_uring loop │    │ Monoio io_uring loop │
         │ Rc<RefCell<LocalDb>> │    │ Rc<RefCell<LocalDb>> │
         │   ├─ RudisFlatTable  │◄──►│   ├─ RudisFlatTable  │
         │   ├─ TierManager     │    │   ├─ TierManager     │
         │   └─ PubSub shard    │    │   └─ PubSub shard    │
         └──────────────────────┘    └──────────────────────┘
                   ▲                           ▲
                   └── 无锁点对点 SPSC 环形通道 ──┘
                       (ShardMessage → CompactResp 64 B)
```

### 2.1 用 `SO_REUSEPORT` 消灭中心接入调度者

传统多线程服务器用中心 acceptor 线程循环 `accept()` 再队列分发 fd，在建连风暴下易成瓶颈。Rudis 让每个核心各自绑定开启 **`SO_REUSEPORT`**（Linux 套接字选项，允许多个线程同时监听同一端口并由内核直接分流连接）的 6379 监听套接字（配置 `--unixsocket` 时共享 Unix 域套接字，并在路径超 `SUN_LEN` 时通过 `/proc/self/fd` 绕过限制），由 Linux 内核按四元组（源/目的 IP 与端口）哈希直接唤醒归属核心，全进程零中心 acceptor。

### 2.2 `io_uring` + Monoio：把无锁隔离写进编译器

传统 `epoll`（Linux 经典的事件就绪通知接口）是**就绪通知（readiness）**模型：先 `epoll_wait()`，再对每个就绪 socket 逐一发起 `read()`/`write()` 系统调用。在数百万 ops/s 下，用户态/内核态切换与幽灵缓解开销非常显著。Linux **`io_uring`** 将其翻转为共享内存双环的**完成通知（completion）**模型：

```text
用户态 (Rudis Core i)                      Linux 内核
┌───────────────────────────┐              ┌───────────────────────────┐
│ 将 read/write/accept 等    │  SQ (提交环)  │ 消费 SQE，异步执行         │
│ 提交项 (SQE) 写入环形队列   ├─────────────►│ Socket I/O                │
│                           │              │                           │
│ 直接在用户态收割完成结果    │  CQ (完成环)  │ 将完成事件 (CQE)           │
│ (CQE)，无需额外系统调用     │◄─────────────┤ 写回环形队列               │
└───────────────────────────┘              └───────────────────────────┘
```

Rudis 核心批量写入 SQE，通过一次 `io_uring_enter` 通知内核，再直接在用户态收割 CQE。若环境禁用 `io_uring_setup`（如 Docker 默认 seccomp 返回 `EPERM`），启动探测一次后自动透明降级到 Monoio `epoll` 驱动。

同样关键的是在 Rust 里如何驱动 `io_uring`。Work-stealing 运行时 **Tokio** 可能在任意 `.await` 把任务偷到其他线程，迫使所有共享状态包进 `Send + 'static` 的 `Arc<Mutex<T>>` / `Arc<RwLock<T>>`，把跨核原子指令（`lock xadd`）和锁重新请回热路径。Rudis 采用严格 thread-per-core 的 **Monoio**：每条连接是绑定在接入核上的 `!Send` 任务（Rust 类型标记，禁止跨线程移动），**`LocalDb`**（每个核心私有的数据库实例）包装在 `Rc<RefCell<LocalDb>>` 里（普通整数 `+1/-1` 约 ~1 ns，完全留在本地 L1 缓存）。**Rust 编译器在编译期静态禁止任何其他核心碰触 Shard `i` 的哈希表、NVMe 分层存储或 Pub/Sub 表**——shared-nothing 从口头约定变成了类型系统铁律。

### 2.3 无锁点对点 SPSC 环形 Mesh 与“带哈希跨核”

每一对有序核心 `(src, dst)` 之间分配专属的 **SPSC（单生产者单消费者）无锁环形队列**：单写者推进尾指针、单读者推进头指针，稳态下仅需普通写入配合 `Release`/`Acquire` 内存序更新（确保数据先于索引对外可见），零 CAS（比较并交换）自旋重试。

当 Core 0 解析 `key` 时，Rudis 的分片路由器（`Router::target_shard_and_hash`）一次性算出 64 位哈希 `h`（兼容 `{hash_tag}`）并映射目标核 `target`：
- `1/N` 概率命中本核（`target == 0`），直接借用 `RefCell<LocalDb>` 纳秒级同步执行，零通道开销；
- 其余 `(N-1)/N` 压入发往 `target` 的 SPSC 环，等待 64 字节栈上 **`CompactResp`**（Rudis 的紧凑应答结构）。把 `key_hash` 随消息携带过去，目标核心可直接进入 **SIMD**（单指令多数据，一条 CPU 向量指令并行比对 16 个字节）桶探测，避免二次哈希。

---

## 3. 瓶颈与优化：用 Pipeline Squashing 打平跨核税

在 16 核机器上，**每 16 条单 key 命令就有 15 条落在“错误”核心上**。如果客户端在一个 TCP 包里送来 16 命令 pipeline，朴素的逐条跨核派发会产生 15 次串行跨核往返与 15 次唤醒，反而不如单线程 Valkey。

Rudis 通过两条互补热路径彻底打平跨核税：**Pipeline Squashing**（`src/connection/squash.rs`，把整批流水线命令按目标分片折叠成单条批量消息）与**独立命令零拷贝 Scatter-Gather**（`src/router.rs`，让远端分片直接把结果写入最终槽位，省去中间拷贝）。

### 3.1 Pipeline Squashing：把混合批次压缩成一次并行扇出

假设连在 Core 0 的客户端在一个 TCP 包里发来如下 5 条混合命令（含单 key 读写、多 key `MGET`/`DEL`、本地/远端 key 以及写后读依赖）：

```text
[0] SET user:101 "alice"       -> 归属 Shard 3
[1] MGET k:a k:b k:c           -> k:a 在 Shard 3, k:b 在 Shard 1, k:c 在 Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 在 Shard 1, tmp:2 在 Shard 3
[3] GET user:101               -> 归属 Shard 3
[4] INCR hits                  -> 归属 Shard 0
```

1. **排空与批量解析（`client_loop.rs`）**：单次排空 socket 缓冲（上限 1,024 条命令或 1 MiB）。只要不含事务/阻塞/控制命令，直接进入流水线折叠器（`try_squash_pipeline`）。
2. **单次线性折叠（`squash.rs`）**：分配回复槽 `responses: Vec<CompactResp>`（初始 5 槽）并复用按目标分片组织的发送队列（`remote_batches[target_shard]`）：
   - `[0] SET user:101` 追加到 `remote_batches[3]`；
   - `[1] MGET k:a k:b k:c` **直接折叠进同一批**：尾部追加 3 个临时槽（`5, 6, 7`）并记录待拼接区间，本地 `k:c` 当场执行写入 `responses[7]`，远端 `k:a`/`k:b` 拆成普通 `Command::Get` 压入 `remote_batches[3]` 与 `remote_batches[1]`；
   - `[2] DEL tmp:1 tmp:2` 同样追加临时槽（`8, 9`）并记录求和区间，拆入 `remote_batches[1]` 与 `remote_batches[3]`；
   - `[3] GET user:101` 紧排在 `remote_batches[3]` 里 `[0] SET` 的后面；
   - `[4] INCR hits` 本核内联写入 `responses[4]`。

```text
Core 0 (入口核) — squash.rs 单次线性扫描完成后：

  本地当场执行完毕：
    responses[4] = INCR hits      (Shard 0)
    responses[7] = GET k:c        (Shard 0，MGET 的临时槽)

  remote_batches[1] ──(1 条消息)──► Shard 1:
    ├─ (slot=6) GET k:b
    └─ (slot=8) DEL tmp:1

  remote_batches[3] ──(1 条消息)──► Shard 3 (严格 FIFO):
    ├─ (slot=0) SET user:101 "alice"
    ├─ (slot=5) GET k:a
    ├─ (slot=9) DEL tmp:2
    └─ (slot=3) GET user:101      <-- 保证读到 "alice"！
```

3. **一次并行扇出与一次写回**：Rudis 并行刷出所有非空分片队列，总共只发 **2 条批量消息**。由于 `[0] SET` 与 `[3] GET` 操作同一 key（必同属 Shard 3）且 SPSC 环严格 FIFO，`[3] GET` 无需任何屏障即保证读到 `"alice"`。远端返回后拼接折叠的 `MGET` 数组与 `DEL` 计数，通过唯一一次 `io_uring` `write_all` 写回客户端。

在 `MGET 10 random keys, pipeline 8`（80 个随机 key 散落 16 分片）上，为每条 `MGET` 建独立事务协调器的引擎要付出 8 个协调器、约 64 条远端消息和 8 轮屏障等待；Rudis 将 8 条 `MGET` 打平为最多 **15 条批量消息**与 **1 次跨核往返**——这正是 Rudis 跑出 **1.02M ops/s**（**2.41×** Dragonfly v2.1、**2.89×** Valkey 9.2）的核心原因。

### 3.2 独立 `MGET`/`MSET` 的零拷贝 Scatter-Gather（`src/router.rs`）

无 pipeline 的独立 `MGET`/`MSET` 拆分为非阻塞派发与收尾，靠五个复利细节榨干开销：

```text
入口 Core 0：收到单条 MGET k0..k9
  1. 单 shard 快路径？ --> 全部命中本核：0 channel 操作，直接写进 `out`
  2. 从线程本地对象池借出分桶数组（0 Vec 分配）
  3. 从池中借出 `MgetDescriptor`（预分配结果槽数组 + 原子剩余计数）
  4. 向触达的远端 shard 非阻塞发射 `ScatterMget` 批量查询消息
  5. 立刻在 Core 0 执行本地 key（与远端 shard 真正并行重叠！）
  6. 先短暂自旋等待，未完成再挂起异步通知通道
  7. 每个远端 shard 直接把结果写进各自不相交的 `descriptor.results[idx]` 槽（0 合并拷贝！）
  8. 线性序列化 `descriptor.results[0..N]` 到 `out`，归还 descriptor 与分桶数组回对象池
```

1. **不相交槽位零拷贝写回（`UnsafeCell<Option<Bytes>>`）**：远端分片直接写入共享描述符里各自不相交的下标，并用 `Release` 递减 `remaining`，零回包 `Vec` 分配与合并拷贝。
2. **本地查表与远端 RPC 重叠**：先发远端消息，再查本地 `LocalDb`。
3. **自旋优先于挂起（`cross_shard_spin()`）**：SPSC 往返仅 **1–3 µs**，先极短自旋再退化到异步挂起，省去绝大部分调度唤醒开销。
4. **线程本地对象池**：分桶 `Vec`、描述符与通知通道全链路复用。
5. **常规路径绕开 VLL 事务调度器**：仅在连续 3 次撞上并发跨核写时才退回 VLL 锁。

---

## 4. 深度工程教训

### 教训 1：用 4-Atomic Dekker Seqlock 拯救 −98% 的跨 Shard `MSET` 锁车队崩塌

独立跨 shard `MSET`/`MGET` 必须守住 Redis 的**快照隔离**：Client A 跨 Shard 0/1 执行 `MSET k1 new1 k2 new2` 时，并发 `MGET k1 k2` 绝不能读到撕裂态 `(new1, old2)`。

初版实现沿用 Dragonfly 风格的全触达分片 VLL 锁——正确性满分，但在 16 核并发 10-key `MSET` 下，每条 `MSET` 碰触一半以上分片，任意两条并发 `MSET` 几乎必然撞车形成全局锁车队，**吞吐直接暴跌 98%**。

破局洞察（`src/router.rs:456-520`）很朴素：两个无外部同步、key 不相交的并发 `MSET` 彼此根本无需串行（符合 Redis 契约；需要写写严格串行可用 `MULTI/EXEC` 或 `{hash_tag}`），唯一不变量是不让 `MGET` 读到撕裂态。因此我们改用 **4-atomic 乐观 Seqlock**，并在连续 `XSHARD_READ_ATTEMPTS`（`3`）次撞车后退回 **VLL 兜底**防止读者饿死：

```rust
static XSHARD_WRITERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_LOCKFREE_WRITERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_LOCKED_READERS: AtomicU64 = AtomicU64::new(0);
static XSHARD_EPOCH: AtomicU64 = AtomicU64::new(0);

const XSHARD_READ_ATTEMPTS: usize = 3;

impl XShardWriteGuard {
    pub fn lock_free() -> Option<Self> {
        XSHARD_LOCKFREE_WRITERS.fetch_add(1, Ordering::SeqCst);
        if XSHARD_LOCKED_READERS.load(Ordering::SeqCst) > 0 {
            XSHARD_LOCKFREE_WRITERS.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}
```

前两行构成经典的 **Dekker store-then-load** 内存序屏障：

```text
写端 (lock_free)                          读端 (XShardLockedRead::begin)
──────────────────                        ────────────────────────────────
1. XSHARD_LOCKFREE_WRITERS += 1 (SeqCst)  1. XSHARD_LOCKED_READERS += 1 (SeqCst)
2. 读取 XSHARD_LOCKED_READERS   (SeqCst)  2. 读取 XSHARD_LOCKFREE_WRITERS (SeqCst)

Dekker 保证：双方至少有一方必然看到对方的递增！
  • 若写端看到 LOCKED_READERS > 0   ──► 写端主动退回获取 VLL 锁
  • 若读端看到 LOCKFREE_WRITERS > 0 ──► 读端异步让出 (20 µs) 等待写端释放守卫
```

`SeqCst`（顺序一致内存序）保证两边绝不可能同时读到 `0`。稳态下 `XSHARD_LOCKED_READERS == 0`：并发 `MSET` 通过 **`XShardWriteGuard`**（上面的无锁写守卫）全程无锁线性扩展，并发 `MGET` 验证 `writers_before == 0 && epoch_before == epoch_after` 后一轮无锁收工；极端写洪峰下读者连续 3 次撞车才短暂进入加锁读回退路径（`XShardLockedRead::begin()`）排空在途无锁写并按规范 shard ID 顺序获取 VLL 锁。

### 教训 2：`BytesMut::split_to` 导致的 984 KiB 连接级内存驻留陷阱

在排查 Redis 官方 `unit/lazyfree` 30% 偶发失败时（另一半 `slowlog` 泄漏见[第 2 篇](02-storage-engine-and-memory.md)），我们在 `client_loop.rs` 抓出了一个隐蔽的缓冲驻留 Bug。

客户端发来 1.04 MiB 的 `SADD` 时，连接的 `BytesMut` 读缓冲自动翻倍到 **2 MiB**。解析调用 `buf.split_to(1.04 MiB)` 切走命令参数后，剩余 **984 KiB** 空闲容量仍挂在 `buf` 上。批处理结束时的收缩判断会检查缓冲容量是否超过每连接保留上限（`QUERY_BUF_KEEP_BYTES`）：

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* 丢弃并换回新的小缓冲 */ }
```

由于 `QUERY_BUF_KEEP_BYTES` 设为 `1 MiB`，`984 KiB < 1 MiB` 刚好从阈值眼皮底下溜走！每条曾经收过 ~1 MiB 大命令的连接，在其整个生命周期里都会一直钉着近 1 MiB 内存。把 `QUERY_BUF_KEEP_BYTES` 降到 **512 KiB**（`5db23c2`）并在释放大缓冲后刷新 **jemalloc**（Rudis 使用的内存分配器）线程缓存（`df147da`），彻底堵死了该泄漏。

---

## 5. 基准测试、坦诚权衡与复现

测试环境：**32 物理核 Linux 虚拟机**（16 物理核绑给服务端，16 物理核绑给 `memtier_benchmark`，SMT 超线程兄弟核留空，64 连接、1 KiB value，3 轮 5 s 交错取中位数），对比 **Dragonfly v2.1** 与 **Valkey 9.2.0**（`--io-threads 16`）：

| 负载（16 核） | Rudis (ops/s) | Dragonfly v2.1 (ops/s) | Valkey 9.2 (ops/s) | vs. Dragonfly | vs. Valkey |
|---|---:|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2.61M** | 2.38M | 563K | 1.10× | **4.64×** |
| `GET`, pipeline 16 | **2.39M** | 1.63M | 1.32M | 1.47× | **1.82×** |
| `SET`, 无 pipeline | **544K** | 462K | 323K | 1.18× | **1.68×** |
| `GET`, 无 pipeline | **597K** | 472K | 508K | 1.27× | **1.18×** |
| `MGET` 10 随机 key, pipeline 8 | **1.02M** | 424K | 353K | **2.41×** | **2.89×** |
| `DEL` 10 随机 key, pipeline 8 | **851K** | 403K | 652K | **2.11×** | **1.31×** |

*（方法说明：早期对比 Dragonfly v1.39 时触发了 v1.39 >64 B pipeline `GET` 慢路径，曾显得快 ~5×；换用 Dragonfly v2.1 重跑后，`+47.3%` / `1.47×` 才是真实差距。）*

### 坦诚权衡：Rudis 目前依然跑输的两个区间

1. **8 核无 pipeline `SET` 与 10-key `DEL`**：Valkey 9.2 小幅反超。核数不足以打满单主线程、又没有 pipeline 摊薄跨核跳数时，Valkey 的零跳转优势很扎实。
2. **8 核 64 KiB–256 KiB 大 value `SET`（Valkey 的 0.82×–0.88×）**：根因是**跨线程 jemalloc 释放**——Core 0 的 `query_buf` 从 Core 0 arena 分配 `Bytes`，之后由归属核 Core 5 覆盖释放，7/8 写入承受跨线程 `free`。当 payload 增至 **4 MiB**（如 vLLM KV-Cache 块）时，内存带宽主导性能，Rudis 重新反超 Valkey（**5.26 GB/s vs. 5.03 GB/s，1.05×**）。

### 本地复现

```bash
cargo build --release
python3 scripts/benchmark_multicore_suite.py
```

---

*上一篇：[序章：为什么我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库](00-why-we-built-rudis.md) · [返回系列目录](README.md) · 下一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)*
