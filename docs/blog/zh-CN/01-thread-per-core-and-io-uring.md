> **语言：** [English](../01-thread-per-core-and-io-uring.md) | **中文**

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

假设你租了一台 32 物理核 Linux 云主机，把一个 Redis 兼容服务器绑在 16 个物理核上，再用另外 16 个物理核跑 `memtier_benchmark`（64 连接、pipeline 深度 16）。如果被测对象是开启 `--io-threads 16` 的 Valkey 9.2，你会看到一个极具启发性的现象：`GET` 能稳步扩展到 131 万 QPS，但 `SET` 却卡死在 **563,486 ops/sec**——15 个核正忙着读写 socket、解析 RESP 协议和序列化回包，可每一条写命令依然只能挤在唯一一条主执行线程里排队。

这道单线程天花板，是 Redis 生态里最古老也最核心的架构张力。Redis 的单线程事件循环并不是历史遗留的偶然，它恰恰成就了 Redis 最迷人的特性：任意多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）天然原子。当全进程只有一个线程会碰哈希表时，根本不存在第二个线程来偷看半成品状态或争抢指针。

真正的难题，从你想把 16 核、32 核甚至 64 核都投入到“命令执行”本身那一刻开始。一旦多个 CPU 核心同时执行命令，你就被迫在两个截然不同的世界里二选一：

1. **共享状态 + 加锁**：在共享内存里维护一张大哈希表，用互斥锁或读写锁保护桶或分区。
2. **Shared-Nothing（Thread-per-Core）**：把 keyspace 彻底切分，每个 CPU 核心独占属于自己的那一份数据切片，核心之间只通过传递消息来协作。

为什么第一条路在内存 KV 数据库上很难线性扩展？答案藏在 CPU 缓存层级里。在现代服务器处理器上，每个物理核都有自己私有的 L1 和 L2 缓存，内存以 64 字节为单位的 **缓存行（cache line）** 在核间流转。只要两个核心争抢同一把锁——哪怕只是同时递增同一个原子计数器——硬件的缓存一致性协议（MESI/MOESI）就必须把其他核心 L1 里的该缓存行置为失效，再通过核间互联总线把独占权搬运过来。一次本地 L1 缓存命中大约只需 1 纳秒；而在多核服务器处理器上，一次高竞争缓存行的跨核弹跳要消耗几十纳秒并直接阻塞指令流水线。对于一次哈希表查找本身只要几十纳秒的 `GET`/`SET` 来说，锁竞争和 cache-line bouncing 很快就会比数据库计算本身还贵。

Rudis 选择了第二个世界：基于 Rust 与 Linux `io_uring` 的 **Shared-Nothing、Thread-per-Core 架构**（灵感来自 Seastar 与 Dragonfly），同时在协议层完整兼容标准 Redis 生态（`RESP2`/`RESP3`、`PSYNC2` 与 Redis Cluster）。

作为系列开篇，我们将从第一性原理出发，把整套架构完整拆给你看：
- Rudis 与 Valkey 9.2、Dragonfly v2.1 在多核架构上的三条不同押注。
- 单个 Rudis 核心如何启动、为什么选择 `io_uring` 而非 `epoll`，以及 Rust 类型系统如何在编译期强制执行 shared-nothing 隔离。
- **Pipeline Squashing** 如何把一整批混合命令（含 `MGET` 与 `DEL`）压缩成一次并行扇出，从而打平跨核税。
- 一个 **4-atomic 乐观 seqlock** 如何把跨 shard `MSET` 从 **−98% 吞吐暴跌** 里救回来，同时守住快照隔离语义。
- 为什么 Rudis 在 16 核 pipeline 10-key `MGET` 上领先 Dragonfly v2.1 **+141.2%**——以及坦诚摊开 Rudis 目前依然跑输 Valkey 的两个具体场景。

---

## 吃满 16 核的三条路线

在钻进 Rudis 源码之前，先把 Redis 生态里三大现代多核引擎并排放在一张桌子上。它们各自对现代多核硬件的“昂贵操作”以及协议兼容性做出了截然不同的押注。

| 维度 | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **执行模型** | 1 个命令主线程 + N 个 I/O 线程 | Shared-nothing C++ 协程（Helio）+ `io_uring` | Shared-nothing Rust 异步任务（Monoio）+ `io_uring` |
| **连接均衡** | 主线程 `accept()` 后轮询分给 I/O 线程 | 每线程 `SO_REUSEPORT` | 每核 `SO_REUSEPORT`（Linux 内核四元组哈希） |
| **跨核 RPC** | 无（单线程拥有全部 key） | Proactor 协程消息 + VLL 锁 | 无锁点对点 SPSC 环形通道 Mesh + `remote_batches` 聚合 |
| **跨 Shard `MGET`/`MSET`** | 天然串行 | 全触达 shard 获取 VLL 锁 | 4-atomic 乐观 seqlock（`XShardWriteGuard`）+ VLL 兜底 |
| **复制协议** | 单连接 `PSYNC` + 双通道 | 自研每 shard `DFLY FLOW` | 标准 Redis `PSYNC2` + 双通道（另兼容主端 `DFLY FLOW`） |

**Valkey 9.2** 押注的是极致简单与零跨核协调。它的 `--io-threads` 把 socket 读写、RESP 解析与回包编码的 CPU 开销卸载到 I/O 线程，对读多写少负载帮助非常明显。由于全库仍归唯一主线程所有，Valkey 永远不必支付跨核跳转延迟——只要业务吞吐落在单核命令预算之内，这是实打实的优势。但一旦写入流量打满这条主线程，瓶颈就立刻撞墙。

**Dragonfly v2.1** 押注的是基于 `io_uring` 的 shared-nothing C++ 协程运行时（Helio），用 **VLL（Very Lightweight Locking，极轻量锁）** 协调多 key 操作，并用自研的分片级复制流 `DFLY FLOW` 替代标准单流复制。

**Rudis** 走了第三条路：基于 `io_uring` 的 shared-nothing Rust 异步任务、激进的按 shard pipeline 聚合（让整批多命令最多只付一次并行扇出）、跨 shard `MSET`/`MGET` 的乐观无锁快路径，同时继续保持与标准 Redis `PSYNC2` 和 Cluster 工具链的线级兼容（另在主端兼容 `DFLY FLOW`）。

---

## 单个 Rudis 核心的内部解剖

Rudis 启动时（`src/server.rs`），会拉起 `N` 个 OS 工作线程（`--threads`，默认 `min(可用核数, 8)`），并将线程 `i` 严格绑定到物理核 `i` 上。绑核至关重要：如果操作系统调度器把工作线程从 Core 2 迁移到 Core 9，原本热乎乎留在 Core 2 L1/L2 缓存里的哈希表元数据与热点 key 就会瞬间变冷。通过一核一线程绑死，每个核心都变成一台独立运转的微型数据库，独占自己的事件循环、监听套接字以及互不相交的 keyspace 切片。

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

四个核心工程决策，让这套每核引擎在 Rust 里既极速又异常干净。

### 1. 用 `SO_REUSEPORT` 消灭中心接入调度者

在传统多线程服务器里，通常有一条中心 acceptor 线程死循环调 `accept()`，再把新建连接的文件描述符通过队列分发给工作线程。遇到建连风暴时，这条中心线程既会成为吞吐瓶颈，又会引入跨核唤醒抖动。

在 Rudis 中，每个核心都在 6379 端口各自绑定开启了 Linux `SO_REUSEPORT` 选项的 TCP 监听套接字（若配置 `--unixsocket`，则共享 Unix 域套接字，并在路径超过 `SUN_LEN` 时通过 Linux `/proc/self/fd` 绕过长度限制）。新连接到来时，Linux 内核按数据包的四元组（源 IP、源端口、目的 IP、目的端口）做哈希，直接唤醒归属核心的 `accept` 循环。整个进程里根本不存在中心 accept 线程。

### 2. 为什么用 `io_uring` 替代 `epoll`——以及为什么选 Monoio 而非 Tokio

绝大多数 Linux 网络服务基于 `epoll` 构建，它采用的是 **就绪通知（readiness）** 模型：程序先调用 `epoll_wait()` 询问内核哪些 socket 可读或可写，然后再对每个就绪 socket 逐一发起 `read()` 或 `write()` 系统调用。每一次系统调用都要完成一次用户态到内核态的切换（并承担上下文切换与幽灵漏洞缓解开销）。在每秒数百万次操作、几十上百条活跃连接下，系统调用开销会在 CPU 火焰图里占掉相当可观的一块。

Linux **`io_uring`** 将它翻转为 **完成通知（completion）** 模型，核心是映射在用户态与内核态共享内存中的两条无锁环形队列：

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

Rudis 核心不必再一条条调用 `read()`/`write()`，而是把一批提交项（SQE）批量塞进提交环（SQ），通过一次 `io_uring_enter` 通知内核，再直接在用户态从完成环（CQ）里收割结果，大幅削减系统调用次数。

同样关键的是在 Rust 里 **如何驱动 `io_uring`**。主流 Rust 异步服务大多使用 **Tokio** 这种多线程 work-stealing 运行时。由于 Tokio 可能在任意 `.await` 点把异步任务从一条 OS 线程“偷”到另一条线程继续执行，它强制要求所有 Future 和捕获状态都实现 `Send + 'static`。这倒逼开发者把共享状态全部塞进 `Arc<Mutex<...>>` 或 `Arc<RwLock<...>>`，把原子引用计数与锁又重新请回了热路径。

Rudis 选择的是严格 thread-per-core 的 **`Monoio`** 运行时。每个客户端连接都通过 `monoio::spawn` 作为 `!Send` 任务派生，生老病死都绑定在当初 `accept` 它的那个物理核上。由于 `LocalDb` 被包在 `Rc<RefCell<LocalDb>>` 里而非 `Arc<RwLock<...>>`，**Rust 编译器在编译期就静态禁止任何其他核心碰触 Shard `i` 的哈希表、NVMe 分层存储（`TierManager`）或 Pub/Sub 表**。Shared-nothing 隔离不再依赖“团队口头约定”或人工 code review，而是写进类型系统的铁律：热路径零原子操作、零互斥锁、零数据竞争风险。

> **给非 Rust 读者的白话补充（`Rc<RefCell<T>>` 和 `Arc<Mutex<T>>` / `Arc<RwLock<T>>` 有什么区别？省了什么开销？）：**
> - **`Arc<Mutex<T>>` / `Arc<RwLock<T>>`** 是**跨线程共享**工具：`Arc` 每次拷贝/释放都要执行 CPU 原子指令（`lock xadd`）在多个核心间同步计数，`Mutex`/`RwLock` 每次读写都要加锁。在高并发下，哪怕锁没冲突，跨核缓存行抢占也会带来几十纳秒的额外开销；
> - **`Rc<RefCell<T>>`** 是**单线程专用**工具（带 `!Send` 标记，编译器禁止跨线程传递）：因为数据永远只归当前这一个核独占，它的引用计数只是普通整数 `+1/-1`（约 1 纳秒，完全留在本地 L1 缓存，零原子指令、零操作系统锁），既拿到了无锁极速，又靠编译器保住了内存安全。

如果运行环境不支持 `io_uring` 怎么办？例如 Docker 默认的 seccomp 安全策略会拦截 `io_uring_setup` 并返回 `EPERM`，较老的 Linux 内核也缺少新版 `io_uring` 特性。Rudis 启动时会探测一次 `io_uring`；一旦失败，所有核心自动透明降级到 Monoio 的传统 `epoll` 驱动，并在启动横幅里明确打印提示。这套降级路径不仅在 CI 里通过注入 `EPERM` 专项回归验证，也在每次发版的 Docker 冒烟测试中实机跑通。

### 3. 无锁点对点 SPSC 环形队列 Mesh

既然每个核心独占互不相交的 keyspace，那当连在 Core 0 上的客户端发来一条访问 Core 5 所属 key 的命令时，核心之间如何通信？

Rudis 在每一对有序核心 `(src, dst)` 之间分配一条专属的 **单生产者单消费者（SPSC）无锁环形队列**。与多生产者队列不同（后者在高竞争下需要昂贵的原子 CAS 自旋循环），SPSC 环形队列永远只有一个写者推进尾指针、一个读者推进头指针。在无竞争稳态下，入队或出队只是一次普通内存写入配合 `Release`/`Acquire` 索引更新。

### 4. 路由时只算一次哈希，带着哈希值跨核

当 Core 0 解析出一条操作 `key` 的命令时，会调用 `Router::target_shard_and_hash(key)` 一次性算出 64 位哈希 `h`（若 key 含 Redis Cluster `{hash_tag}` 花括号，则严格按 tag 计算，确保同 tag key 落在同一分片），并映射得到归属分片 `target = shard_for_hash(h)`：

- 大约 `1/N` 的概率命中本核（`target == 0`），Core 0 直接借用线程本地的 `RefCell<LocalDb>`，在纳秒级同步执行完毕，零通道开销。
- 其余 `(N-1)/N` 的请求会把 `(slot, key_hash, Command)` 压进发往 Core `target` 的专属 SPSC 环形队列，等待对方返回一个 64 字节栈上 `CompactResp`。

把 `key_hash` 一并装进跨核消息是个不起眼却很划算的细节：目标核心收到消息后可以直接跳进 SIMD 哈希桶探测，不必把 key 字节再重新哈希一遍。

---

## 跨核税，以及 Pipeline Squashing 如何把它打平

接下来，我们直面所有 shared-nothing 数据库最核心的宿敌。

在一台 16 核机器上，**每 16 条单 key 命令里就有 15 条落在了“错误”的核心上**——TCP 连接恰好落在 Core 0，而目标 key 归属在另外 15 个核心里的某一个。

在真实的高吞吐 Redis 业务里，客户端普遍会开启 **pipeline（流水线）**：不再发一条命令、傻等一个网络 RTT 再发下一条，而是把 8 条、16 条甚至 64 条命令背靠背一口气写进 TCP socket，再统一读取所有回包。

试想一下，如果客户端在一个 TCP 包里送来一条 16 命令 pipeline，而一个朴素的 thread-per-core 服务器逐条派发跨核消息会发生什么：

- 第 0 条跳去 Core 7 → Core 0 挂起等回包；
- 第 1 条跳去 Core 3 → Core 0 挂起等回包；
- 第 2 条跳去 Core 11 → Core 0 挂起等回包；
- ……如此循环 15 轮。

入口核要白白承受 15 次串行跨核往返、15 次通道唤醒、15 次 cache-line 弹跳和 15 轮异步 poll。这样跑出来一定会比单线程 Valkey 还慢。

Rudis 的破局方案实现在 `src/connection/client_loop.rs` 与 `src/connection/squash.rs` 中：**把单次 socket 读出的整批命令压缩成一次并行扇出**——我们称之为 **Pipeline Squashing**。

### 逐步跟踪一条真实的 5 命令混合 Pipeline

假设连在 Core 0 上的客户端在同一个 TCP 包里发来了如下 5 条命令：

```text
[0] SET user:101 "alice"       -> 归属 Shard 3
[1] MGET k:a k:b k:c           -> k:a 在 Shard 3, k:b 在 Shard 1, k:c 在 Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 在 Shard 1, tmp:2 在 Shard 3
[3] GET user:101               -> 归属 Shard 3
[4] INCR hits                  -> 归属 Shard 0
```

注意这批命令有多“刁钻”：里面混杂了单 key 读、单 key 写、多 key 读（`MGET`）、多 key 删（`DEL`）、本地 key、远端 key，甚至还夹着一条 **写后读依赖**（`[3] GET user:101` 紧跟在 `[0] SET user:101 "alice"` 后面）。

来看 Rudis 如何只用一次并行跨核往返把这 5 条命令全部跑完：

**第 1 步——排空 socket 缓冲并批量解析。** `client_loop.rs` 在一次循环内把当前 socket 缓冲区里的全部数据排空（上限为 `MAX_DRAIN_BATCH_CMDS = 1024` 条命令与 `MAX_DRAIN_BATCH_BYTES = 1 MiB`），一遍解析出全部 5 条命令。只要这批命令里不含事务、阻塞或控制类命令（`!has_special`），就直接进入 `try_squash_pipeline`。

**第 2 步——线性归类并折叠进按 shard 分组的批次。** `squash.rs` 分配一个回复槽数组 `responses: Vec<CompactResp>`（初始长度 5，对应 5 条客户端命令），并维护每个远端 shard 一份可复用的 `remote_batches[target_shard]`，随后线性遍历这 5 条命令一次：

1. **`[0] SET user:101 "alice"`** 归属远端 Shard 3。Core 0 并不立刻发送，而是把 `(slot=0, hash, Command::Set { ... })` 追加到 `remote_batches[3]`，并标记 Shard 3 有待发任务。
2. **`[1] MGET k:a k:b k:c`** 横跨三个 shard。`squash.rs` 不会为它另起一轮跨核 RPC，而是**直接折叠进同一批**：它在 `responses[]` 尾部追加 3 个临时槽（`5, 6, 7`），并在 `folded_mgets` 记下 `(orig_idx=1, start=5, len=3)`。因为 `k:c` 就在 Core 0 本地，Core 0 当场从 `local_db` 查完写入 `responses[7]`；其余两个 key 拆成普通 `Command::Get`，分别压进 `remote_batches[3]`（槽 5）和 `remote_batches[1]`（槽 6）。
3. **`[2] DEL tmp:1 tmp:2`** 复用同一套折叠机制：尾部追加 2 个临时槽（`8, 9`），在 `folded_int_sums` 记下 `(orig_idx=2, start=8, len=2)`，把两条单 key `Del` 分别塞进 `remote_batches[1]`（槽 8）和 `remote_batches[3]`（槽 9）。
4. **`[3] GET user:101`** 归属 Shard 3，直接追加进 `remote_batches[3]`（槽 3）——恰好排在 `[0] SET user:101` 后面！
5. **`[4] INCR hits`** 归属 Core 0 本地，当场内联执行并写入 `responses[4]`。

在任何一条跨核消息离开 Core 0 之前，这整条 5 命令 pipeline 已经被重组成了下面这副模样：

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

**第 3 步——一次并行扇出。** 循环结束时，Core 0 调用 `flush_remote_batches`：**总共只有 2 条批量消息**并行离开 Core 0——一条发给 Shard 1（打包了 2 条命令），一条发给 Shard 3（打包了 4 条命令）。

停下来想一下：为什么 `[3] GET user:101` 一定能读到 `[0] SET user:101` 刚写入的 `"alice"`，中间完全不需要插任何同步屏障？因为这两条命令操作的是同一个 key，必然映射到同一个分片（Shard 3），而每一条点对点 SPSC 环形队列都是**严格 FIFO** 的，Shard 3 会一字不差地按 `remote_batches[3]` 的入队顺序依次执行这 4 条命令。

**第 4 步——拼接折叠回复，一次写回 socket。** 等 Shard 1 和 Shard 3 返回后，Core 0 把 `folded_mgets` 对应的 `responses[5..8]` 拼成一个 RESP 数组填回 `responses[1]`，把 `folded_int_sums` 对应的 `responses[8..10]` 求和填回 `responses[2]`，再把 `responses[0..5]` 编码进一整块连续写缓冲，通过唯一一次 `io_uring` `write_all` 发回客户端。

横跨 3 个物理核的 5 条命令（其中还包含两条多 key 命令），最终只付出了 **1 次并行跨核往返 + 1 次 socket 写入**。正是这套折叠机制，让 Rudis 在 16 核上把 10-key `MGET` 推到了 **1,021,404 ops/sec**（领先 Dragonfly v2.1 **+141.2%**、领先 Valkey 9.2 **+189%**），10-key `DEL` 达到 **851,234 ops/sec**（领先 Dragonfly v2.1 **+111.1%**）。

---

## 拯救 −98% 吞吐暴跌：4-Atomic 跨 Shard 乐观 Seqlock

Pipeline 聚合解决了常规批处理，但独立的跨 shard `MSET` 和 `MGET` 还有一道来自 Redis 契约的硬语义要求：**快照隔离（snapshot isolation）**。

看看如果没有协调会发生什么：
- 客户端 A 执行 `MSET k1 new1 k2 new2`，其中 `k1` 在 Shard 0、`k2` 在 Shard 1；
- 同一瞬间，客户端 B 执行 `MGET k1 k2`。

由于 Shard 0 和 Shard 1 并行执行，客户端 B 的 `GET k1` 可能落在客户端 A 写完 Shard 0 *之后*，而 `GET k2` 却落在客户端 A 写 Shard 1 *之前*。客户端 B 就会读到 `(new1, old2)`——一个在单线程 Redis 里绝不可能存在的**撕裂读（torn read）**。

### 为什么对触达分片加锁会导致吞吐暴跌 98%

我们在第一版实现里沿用了 Dragonfly 风格的 **VLL（Very Lightweight Locking）**：无论执行跨 shard `MGET` 还是 `MSET`，协调者都先给所有触达的 shard 加上轻量意向锁。

这套做法正确性 100% 满分，性能却是一场灾难。在 16 核高并发 10-key `MSET` 压测下，每条 `MSET` 都会随机碰触服务器里一半以上的 shard。任意两条并发的 10-key `MSET` 几乎必然至少在一个 shard 上撞车，结果所有 `MSET` 互相排队彻底串行化。吞吐不但没随核数扩展，反而**暴跌了 98%**。

### 破局洞察：乐观 Seqlock + VLL 兜底

真正救回局面的洞察（`src/router.rs:456-520`）来自一个更朴素的问题：*到底谁才真的需要和谁串行？*

两个来自不同客户端、操作不相交 key 的并发 `MSET` 彼此**根本不需要互相串行**（而且 Redis 本身就不对无同步的并发写承诺执行顺序）。我们唯一必须守住的不变量只有一条：**绝不让 `MGET` 在与跨 shard `MSET` 重叠时返回撕裂读**。

在系统编程里，“放手让写者自由并发，让读者检测读期间是否撞上了写”正是经典 **乐观 Seqlock** 的定义：读者在读数据前后各读一次版本号（epoch），只要版本号没变且期间没有活跃写者，这次读就一定是一份干净的一致性快照。

纯 seqlock 有一个经典软肋：在持续不断的写洪峰下，读者可能反复校验失败导致**饿死**。因此 Rudis 把乐观 seqlock 与 VLL 兜底结合起来——读者最多乐观重试 `XSHARD_READ_ATTEMPTS`（`3`）次，连续撞车才退回加锁。

下面是 `src/router.rs` 里的核心 4-atomic 协议实现：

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

### 为什么头两行的先后顺序绝不能颠倒

请仔细盯住 `lock_free()` 的前两行——把它们调换顺序，就会埋下一个只在高并发下偶发触发的隐蔽并发 Bug。

- **写端**进入 `lock_free()` 时，**先**用 `SeqCst` 递增 `XSHARD_LOCKFREE_WRITERS`，**再**用 `SeqCst` 读取 `XSHARD_LOCKED_READERS`。
- **读端**在连续撞车退回加锁路径（`XShardLockedRead::begin()`）时，执行完全对称的镜像动作：**先**用 `SeqCst` 递增 `XSHARD_LOCKED_READERS`，**再**循环等待 `XSHARD_LOCKFREE_WRITERS == 0`（每轮通过 `monoio::time::sleep` 异步休眠 20 µs，绝不阻塞本核 `io_uring` 事件循环）。

```text
写端 (lock_free)                          读端 (XShardLockedRead::begin)
──────────────────                        ────────────────────────────────
1. XSHARD_LOCKFREE_WRITERS += 1 (SeqCst)  1. XSHARD_LOCKED_READERS += 1 (SeqCst)
2. 读取 XSHARD_LOCKED_READERS   (SeqCst)  2. 读取 XSHARD_LOCKFREE_WRITERS (SeqCst)

Dekker 保证：双方至少有一方必然看到对方的递增！
  • 若写端看到 LOCKED_READERS > 0   ──► 写端主动退回获取 VLL 锁
  • 若读端看到 LOCKFREE_WRITERS > 0 ──► 读端等待在途写端 Drop 守卫后继续
```

这就是教科书级的 **Dekker store-then-load** 内存序屏障。因为 `SeqCst` 在全局建立了一条严格全序，数学上绝不可能出现*两边读到的都是 `0`* 的情况：要么写端看到 `XSHARD_LOCKED_READERS > 0` 并主动退回拿 VLL 锁，要么读端看到 `XSHARD_LOCKFREE_WRITERS > 0` 并乖乖等待这个在途无锁写完成并释放守卫。

于是，在绝大多数稳态时间里，`XSHARD_LOCKED_READERS` 都是 `0`：
- **并发 `MSET`** 全走 `lock_free()`，进出各递增一次 `XSHARD_EPOCH`，**全程零 shard 锁**，吞吐随核数线性扩展；
- **并发 `MGET`** 在并行拉取各分片前后各拍一次 `(XSHARD_EPOCH, XSHARD_WRITERS)` 快照，只要 `writers_before == 0` 且 `epoch_before == epoch_after`，说明期间没有跨 shard 写重叠——一次往返零锁收工；
- **极端写洪峰下**，只有当读者连续 `XSHARD_READ_ATTEMPTS`（3 次）撞车失败，才会短暂进入 `XShardLockedRead::begin()` 排空在途无锁写，并按规范 shard ID 顺序获取 VLL 锁（杜绝死锁），保证读请求永不饿死。

---

## 深潜 `MGET` 与 `MSET`：为什么 Rudis 比 Dragonfly 快 +141%

在 16 核基准测试里，`MGET 10 random keys, pipeline 8` 是 Rudis 拉开最大身位的一项：**1,021,404 ops/sec 对比 Dragonfly v2.1 的 423,544 ops/sec（+141.2%）**，以及 Valkey 9.2 的 352,942 ops/sec（+189%）。

这么大的差距绝不是编译参数调出来的，而是源自 Rudis 为 `MGET`/`MSET` 精心设计的**两条独立执行路径**（`src/connection/squash.rs` 与 `src/router.rs:2387-2755`），以及热路径上刻意省掉的所有分配与调度开销。

### 路径 A：Pipeline 场景的全局折叠（`src/connection/squash.rs`）

先算一笔账：`MGET 10 random keys, pipeline 8` 在网络层上到底是什么？一次 TCP `read()` 会一次性送来 **8 条 `MGET` = 80 个随机 key**，均匀散落在 16 个分片上。

在一个“每条多 key 命令建一个 `Transaction` 事务协调器”的分片引擎里，这 8 条 `MGET` 会裂变成 **8 个独立的多 shard 事务**：分配 8 个协调器、跑 8 轮锁或屏障调度、发出约 `8 × 8 = 64` 条远端消息、挂起等待 8 个独立的完成屏障。

Rudis 的做法截然相反。正如前文 pipeline 跟踪所见，`try_squash_pipeline` **直接把全部 8 条 `MGET` 打平折叠进同一套 `remote_batches[0..16]`**。80 个 key 按目标分片统一分桶，本地 key 当场在入口核查完，整批 8 条 `MGET` **最多只发出 15 条批量消息**，共享**唯一一次跨核往返等待**，而不是 8 次。

### 路径 B：独立 `MGET`/`MSET` 的零拷贝 Scatter-Gather（`begin_mget_resp` / `begin_mset`，`src/router.rs`）

即便客户端没开 pipeline、只发了一条独立 `MGET` 或 `MSET`（或者走 `write_mget_resp_atomic` / `mset_atomic`），Rudis 也把执行拆成非阻塞的**派发阶段**（`begin_mget_resp` / `begin_mset`）与**收尾阶段**（`finish_mget_resp` / `finish_mset`），把每一微秒的分配、拷贝与唤醒开销都榨干：

```text
入口 Core 0：收到单条 MGET k0..k9
  1. 单 shard 快路径？ --> 全部命中本核：0 channel 操作，直接写进 `out`
  2. 从线程本地 `mget_batch_pool` 借出分桶数组（0 Vec 分配）
  3. 从池中借出 `MgetDescriptor { results: [UnsafeCell<Option<Bytes>>; N], remaining: AtomicUsize }`
  4. 向触达的远端 shard 非阻塞发射 `ShardMessage::ScatterMget`
  5. 立刻在 Core 0 执行 `local_keys`（与远端 shard 真正并行重叠！）
  6. `wait_completed(cross_shard_spin(), &notify_rx)`（先短暂自旋再决定是否异步挂起）
  7. 每个远端 shard 直接把结果写进各自不相交的 `descriptor.results[idx]` 槽（0 合并拷贝！）
  8. 线性序列化 `descriptor.results[0..N]` 到 `out`，归还 descriptor 与分桶数组回对象池
```

五个细微的工程优化在这里叠加产生了惊人的复利：

1. **不相交槽位的零拷贝写回（`UnsafeCell<Option<Bytes>>`）**：远端 Shard 4 查完属于自己的 2 个 key（比如原命令下标为 `2` 和 `7`）后，**不分配任何回包 `Vec`**，也不通过通道把结果拷回来，而是直接把 `Option<Bytes>` 写进 `descriptor.results[2]` 和 `descriptor.results[7]`（其他 shard 绝不会碰这两个槽），再以 `Release` 内存序递减 `remaining`（`finish_shard()`）。入口核以 `Acquire` 观察到 `remaining == 0` 后，直接线性顺序读取 `results[0..total_keys]`，全程零中间分配与合并拷贝。
2. **本地查表与远端 RPC 重叠执行**：Core 0 先把所有 `ScatterMget`/`ScatterMset` 消息全发出去，*然后*再回头查自己的 `local_db`。等 Core 0 查完本地 key，远端 shard 早就已经在并行探测各自的段了。
3. **自旋优先于挂起（`cross_shard_spin()`）**：一次核间 SPSC 环形往返只需大约 **1–3 µs**。如果立刻把异步任务挂起到 channel 或内核 futex 上，调度与唤醒开销比远端哈希查表本身还贵。`descriptor.wait_completed` 先极短自旋再退化到 `notify_rx.recv().await`，绝大多数请求连一次异步唤醒都省了。
4. **全链路线程本地对象池**：`mget_batch_pool`、`mget_keys_pool`、`mset_batch_pool`、`MgetDescriptor` 与通知 channel 全部在入口核复用，单条命令几乎零堆分配抖动。
5. **常规路径彻底绕开 VLL 事务调度器**：Dragonfly 的多 shard `MGET`/`MSET` 每次都要走通用 VLL `Transaction` 框架（建事务协调对象、跨核调度 hop、操作每 shard 的 `IntentLock` 表）；而 Rudis 凭借 `XShardWriteGuard` 在绝大多数场景下 **100% 无锁直通**，只有连续 3 次撞上并发跨核写才退回 VLL 锁。

**坦诚说明取舍**：在 Rudis 的无锁 `mset_atomic` 路径下，两个来自不同客户端、未做外部同步且 key 重叠的并发 `MSET` 之间不保证严格写写串行顺序（但 `MGET` 依然绝对不会读到撕裂的半个 `MSET`）。这与 Redis 本身对无同步并发写的契约完全一致；如果业务需要严格的多 key 写写串行，使用 `MULTI/EXEC` 或 `{hash_tag}` 同分片即可。

---

## 16 核真实基准：赢在哪，又输在哪

我们使用 `scripts/benchmark_multicore_suite.py` 在 32 物理核 Linux 虚拟机上做多核实测：16 个物理核绑给服务端，16 个物理核绑给 `memtier_benchmark`，超线程（SMT）兄弟核全部留空以消除噪声抖动；64 连接、1 KB value、3 轮 5 秒交错跑取中位数，对比最新 **Dragonfly v2.1** 与 **Valkey 9.2.0**（`--io-threads 16`）：

| 负载（16 核） | Rudis | Dragonfly v2.1 | Valkey 9.2.0 | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, 无 pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, 无 pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 随机 key, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 随机 key, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

*（顺带一提，讲究实事求是：早期 README 曾拿 Dragonfly v1.39 做对比，而 v1.39 对 >64 B 的 pipeline `GET` 存在一条慢路径，让 Rudis 看起来像快了 ~5×。换用 Dragonfly v2.1 重跑后，上面 +47.3% 才是真实差距。）*

同样值得摊开讲清楚的，是 Rudis 目前**没赢**的两个区间——它们恰恰暴露了 thread-per-core 架构真实的物理代价：

1. **8 核下的无 pipeline `SET` 与 10-key `DEL`，Valkey 9.2 小幅反超 Rudis。** 核数不大、又没有 pipeline 来摊薄跨核跳转时，Valkey 单主线程零跨核跳转的优势非常扎实。Thread-per-core 的优势在“核数足够多打满单线程”或“有 pipeline 摊薄 Mesh 成本”时才会全面爆发。
2. **8 核下的 64 KB–256 KB 大 value `SET`，Rudis 处于 Valkey 的 0.82×–0.88×。** 罪魁祸首是 **跨线程 jemalloc 释放**。当一条 128 KB 的写入从 Core 0 进来、目标 key 归属 Core 5 时，Core 0 的 `query_buf` 从 Core 0 的 jemalloc arena 里分配出底层 `Bytes` 缓冲，再把所有权通过 SPSC 队列交给 Core 5；之后该 key 被覆盖或删除时，是 Core 5 去释放原本属于 Core 0 arena 的内存——8 次写入里有 7 次要承受一次跨线程 jemalloc `free`。不过一旦 payload 放大到 **4 MB**（例如 vLLM KV-Cache 块），纯内存带宽压过分配器开销，Rudis 再次反超 Valkey（**5.26 GB/s vs. 5.03 GB/s，1.05×**）。

---

## 一个值得分享的连接层内存陷阱

在排查 Redis 官方 `unit/lazyfree` 30% 偶发失败时（另一半 `slowlog` 泄漏的故事留在第 2 篇讲），我们在 `client_loop.rs` 里顺藤摸瓜抓出了一个非常隐蔽的 `BytesMut` 内存驻留 Bug。

在 Rust 的 `bytes` crate 里，`BytesMut` 底层由一块引用计数的堆缓冲支撑。当客户端发来一条 1.04 MiB 的 `SADD` 命令时，该连接的 `BytesMut` 读缓冲自动翻倍到 **2 MiB** 来容纳报文；解析命令时调用 `buf.split_to(1.04 MiB)` 切走了前 1.04 MiB 给命令参数——结果剩下的 **984 KiB** 空闲容量依然挂在连接的 `buf` 上。

每轮批处理结束时，我们的缓冲收缩逻辑本来是用来回收超大读缓冲的：

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* 丢弃并换回新的小缓冲 */ }
```

偏偏当时 `QUERY_BUF_KEEP_BYTES` 设的是 `1 MiB`，`984 KiB < 1 MiB` 刚好从阈值眼皮底下溜了过去！结果每一条*曾经*收过一次 1 MiB 大命令的连接，之后哪怕完全空闲也会在整条连接生命周期里一直钉着近 1 MiB 内存不放。把 `QUERY_BUF_KEEP_BYTES` 降到 **512 KiB**（`5db23c2`），并在释放大缓冲后主动刷新 jemalloc 线程缓存（`df147da`），彻底堵死了这个隐性驻留。

---

## 小结

在 16 核及以上硬件上，`io_uring` + Thread-per-Core 为写密集与 pipeline 负载打开了巨大的扩展空间，而 Rust 的 `!Send` + `Rc<RefCell<LocalDb>>` 把 shared-nothing 隔离从脆弱的人工约定变成了编译器强制守卫的铁律。但真正难啃的硬骨头从来不是启动 `N` 个事件循环，而是三件事：用 **pipeline squashing** 把跨核税压成每批一次并行扇出、用 **4-atomic 乐观 seqlock** 保住跨 shard `MSET`/`MGET` 的线性扩展与快照隔离，以及时刻盯紧跨核内存在哪条线程分配、又在哪条线程释放。

在[第 2 篇](02-storage-engine-and-memory.md)里，我们再往下一层，直接拆开 Rudis 的存储引擎：看看它如何把 key、40-bit 过期时间和 SWAR 压缩字符串严丝合缝塞进 40 字节条目和 16 路 SIMD `RawSegment`，又是怎么在 1 KiB key 场景下做到比 Valkey 省 15% 内存的。
