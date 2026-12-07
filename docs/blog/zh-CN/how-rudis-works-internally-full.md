> **语言：** [English](../how-rudis-works-internally-full.md) | **中文**

# Rudis 内部原理深度解析（全 8 篇合集）

*全系列 8 篇合并版。分篇阅读请见 [README.md](README.md)。*

---

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

假设你租了一台 32 核 AMD EPYC 云主机，把一个 Redis 兼容服务器绑在 16 个物理核上，再用另外 16 个物理核跑 `memtier_benchmark`（64 连接、pipeline 深度 16）。如果被测对象是开启 `--io-threads 16` 的 Valkey 9.2，你会看到一个极具启发性的现象：`GET` 能稳步扩展到 131 万 QPS，但 `SET` 却卡死在 **563,486 ops/sec**——15 个核正忙着读写 socket、解析 RESP 协议和序列化回包，可每一条写命令依然只能挤在唯一一条主执行线程里排队。

这道单线程天花板，是 Redis 生态里最古老也最核心的架构张力。Redis 的单线程事件循环并不是历史遗留的偶然，它恰恰成就了 Redis 最迷人的特性：任意多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）天然原子。当全进程只有一个线程会碰哈希表时，根本不存在第二个线程来偷看半成品状态或争抢指针。

真正的难题，从你想把 16 核、32 核甚至 64 核都投入到“命令执行”本身那一刻开始。一旦多个 CPU 核心同时执行命令，你就被迫在两个截然不同的世界里二选一：

1. **共享状态 + 加锁**：在共享内存里维护一张大哈希表，用互斥锁或读写锁保护桶或分区。
2. **Shared-Nothing（Thread-per-Core）**：把 keyspace 彻底切分，每个 CPU 核心独占属于自己的那一份数据切片，核心之间只通过传递消息来协作。

为什么第一条路在内存 KV 数据库上很难线性扩展？答案藏在 CPU 缓存层级里。在现代服务器处理器上，每个物理核都有自己私有的 L1 和 L2 缓存，内存以 64 字节为单位的 **缓存行（cache line）** 在核间流转。只要两个核心争抢同一把锁——哪怕只是同时递增同一个原子计数器——硬件的缓存一致性协议（MESI/MOESI）就必须把其他核心 L1 里的该缓存行置为失效，再通过核间互联总线把独占权搬运过来。一次本地 L1 缓存命中大约只需 1 纳秒；而在多 CCX 的 EPYC 处理器上，一次高竞争缓存行的跨核弹跳要消耗几十纳秒并直接阻塞指令流水线。对于一次哈希表查找本身只要几十纳秒的 `GET`/`SET` 来说，锁竞争和 cache-line bouncing 很快就会比数据库计算本身还贵。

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

我们使用 `scripts/benchmark_multicore_suite.py` 在 AMD EPYC 7B13 虚拟机上做多核实测：16 个物理核绑给服务端，16 个物理核绑给 `memtier_benchmark`，超线程（SMT）兄弟核全部留空以消除噪声抖动；64 连接、1 KB value、3 轮 5 秒交错跑取中位数，对比最新 **Dragonfly v2.1** 与 **Valkey 9.2.0**（`--io-threads 16`）：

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

---

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便你的吞吐领先竞品两倍，如果存 1 亿个 key 要多烧 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题往往不会在 5 秒微基准测试里露头——它们会伪装成凌晨三点的 RSS 缓慢爬升、全表扩容引发的长尾延迟毛刺，或者一个差点被当成“时序抖动”放过去的 30% CI 偶发失败。

更重要的是，内存布局不仅是“容量”问题，它同样是**速度**问题。在现代硬件上，一次 L1 缓存命中大约只需 1 纳秒，而一次未命中去读主存（DRAM）需要 50–100 纳秒。哈希表每沿着堆指针多跳一次，CPU 就要停下来再等一条 64 字节的缓存行从内存搬回来。把元数据压紧、让查找路径连续，就能**同时赢下内存占用和查询吞吐**。

在[第 1 篇](01-thread-per-core-and-io-uring.md)里，我们看到每个 Rudis 核心独占一份无锁的 `Rc<RefCell<LocalDb>>`。这一篇直接把 `src/table.rs` 和 `src/compact.rs` 拆到比特级：
- 为什么经典链式哈希表同时伤害 CPU 缓存与内存水位，以及**可扩展哈希（extendible hashing）**如何消灭全局 rehash。
- Rudis 的 **`RudisFlatTable`** 与 Dragonfly `DashTable` 的本质分歧，以及一次 `GET` 如何用 SIMD 并行探测 16 个控制字节。
- `CompactKey` 与 `CompactStr` 如何把 key、40-bit 毫秒级过期时间和 SWAR 压缩字符串严丝合缝塞进编译期锁死的 **40 字节 `RudisEntry`**。
- 为什么 1 KiB 场景下 Rudis 比 Valkey 9.2 **少用 15.2% 内存**（一个关于 jemalloc size class 的故事），以及在 32 B 场景下为何多花约 5 字节。
- 两个真实的生产级排障故事：30% CI 偶发失败背后藏着的 3.5 MiB/条慢日志泄漏，以及批量导入时 Rust `Vec` 2× 倍增烧掉 150+ MiB 内存的陷阱。

---

## 为什么选择 `RudisFlatTable`：对比 Valkey `dict` 与 Dragonfly `DashTable`

设计单 shard 哈希表时，摆在我们面前有三条现实路线：照搬 Redis/Valkey 经典的链式 `dict`、复刻 Dragonfly 基于位移（displacement）的 `DashTable`，或者结合 Rust 所有权模型与无 `fork()` 快照需求，设计一套混合结构。把三者并排拆开，就能一眼看懂我们为什么选择了 **`RudisFlatTable`**（`src/table.rs:2604`）：

| 对比维度 | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **扩容机制** | 全局 2 倍扩容（`ht[0]` → `ht[1]` 双表渐进式 rehash） | 可扩展哈希：单段分裂（~48 KiB） | 可扩展哈希：单个 1,024 槽 `RawSegment` 分裂（~48 KiB）+ buddy 自动合并 |
| **冲突与探测** | 堆分配链表指针跳转（`dictEntry*`） | 2-choice 14 槽桶 + 类 Cuckoo **displacement 位移** + 4 stash 桶 | **16 字节 SwissTable SIMD** 线性组探测 + 4 stash 槽（零位移） |
| **条目存放** | 独立堆分配 `dictEntry` + `robj` + `sds` | 直接**内联**在桶槽位里 | **探测与存储解耦**：3 B 探测元数据（`ctrl` + `slot_idx`）+ 稠密 `entries` arena |
| **空槽内存成本** | 8 B 桶指针 + 分配器碎片 | 整个桶槽宽度（~16–24 B） | **仅 3 字节**（`1 B ctrl + 2 B slot_idx`） |
| **快照遍历** | 链表指针跳转 + OS `fork()` | 跨段扫描稀疏桶槽 | **连续遍历 `Vec<RudisEntry>`**（天然跳过空哈希槽！） |

### 为什么不用 Valkey 的 `dict`？

经典 Redis 与 Valkey 用一张 2 的幂次**链式哈希表**存储整个数据库：顶层是桶指针数组，冲突的桶挂成一条由独立堆分配的 `dictEntry` 组成的单链表。这套结构简单、历经十五年实战检验，但在现代硬件上要交两笔很重的税：

1. **指针跳转（pointer chasing）摧毁 L1/L2 缓存**：一次 `GET` 要依次解引用桶数组 → `dictEntry` → `sds` key 字符串 → `robj` 值包装 → `sds` value 本体。每一跳都可能落在不同的缓存行上，把一次查表变成一连串相互依赖的 DRAM 等待。
2. **全局倍增扩容拉高内存峰值**：当 5,000 万 key 的表装满时，Redis 必须分配一张两倍大的新桶数组 `ht[1]`，并在随后数百万条命令中渐进式把 `ht[0]` 搬到 `ht[1]`。整个扩容期间两张表同时驻留内存。

### 第一性原理：什么是可扩展哈希（Extendible Hashing）？

Dragonfly 和 Rudis 都用**可扩展哈希**绕开了全局 rehash。它不再维护一张铺平的巨型桶数组，而是拆成两级结构：

- 一张很小的顶层**目录数组 `directory`**，长度为 $2^{\text{global\_depth}}$，用 64 位 key 哈希的**高 `global_depth` 位**索引；
- 若干个容量封顶的叶节点小表——在 Rudis 里叫做 **`RawSegment`**（每个约 ~48 KiB，恰好能舒适地待在 L1/L2 缓存里）。

在某个 `RawSegment` 还没装满之前，多个相邻目录项可以共享指向同一个 `RawSegment`。当该分段达到装载上限时，Rudis 只新分配**一个**兄弟 `RawSegment`，把两者的 `local_depth` 各加 1，按下一位哈希比特把这 ~896 个 key 一分为二，再更新目录指针：

```text
分裂前 (global_depth = 2):                 Segment A 分裂后 (local_depth 1 → 2):

directory (4 槽)                           directory (4 槽)
┌────┐                                     ┌────┐
│ 00 ├──────┐                              │ 00 ├─────► RawSegment A0 (local_depth=2)
├────┤      ▼                              ├────┤
│ 01 ├───► RawSegment A (local_depth=1)    │ 01 ├─────► RawSegment A1 (local_depth=2)
├────┤                                     ├────┤
│ 10 ├──────┐                              │ 10 ├──────┐
├────┤      ▼                              ├────┤      ▼
│ 11 ├───► RawSegment B (local_depth=1)    │ 11 ├───► RawSegment B  (完全不动！)
└────┘                                     └────┘
```

只有当分裂发生在 `local_depth == global_depth` 时，顶层 `directory` 才会翻倍（翻倍的只是极小的 `Rc` 指针数组，而不是 key 本身）。分片里其余上万个分段纹丝不动，每次分裂在几微秒内完成，彻底告别全局停顿。

### `RudisFlatTable` 与 Dragonfly `DashTable` 的本质差异（以及为何这样选）

虽然 Dragonfly 和 Rudis 在顶层都采用可扩展哈希，但**在 segment 内部，两者的设计完全分道扬镳**。

Dragonfly 的 `DashTable` 把 key 和 value *直接内联*在固定 14 槽的桶里，靠 2-choice 探测加上**displacement 位移**（类似 Cuckoo 哈希：主桶满时把已有 key 腾挪到它的备选桶腾位置）把桶装载率推到 ~85–90%。这让它在极小 value 上非常紧凑，但代价是插入路径的位移变更更复杂，快照遍历时也得扫过稀疏桶槽。

Rudis 则在每个 `RawSegment`（`SEG_CAP = 1024`、`STASH_CAP = 4`）里把**探测元数据**与**数据存储本体**彻底解耦。这一刀切下去，换来了四个相互叠加的工程收益：

1. **零位移复杂度，最坏插入延迟稳如磐石**：探测采用 16 字节 **SwissTable SIMD** 线性组扫描（`ctrl: [u8; 1024 + 16]`）配合 4 个溢出 stash 槽。插入永远不需要把已有 key 在桶间搬来搬去，最坏写入延迟可预测，也让用户态写时复制（CoW）快照游标简单得多。
2. **空哈希槽只花 3 字节，而非 42 字节**：在传统内联开放寻址表里，留出 30% 空槽就意味着浪费 30% 完整的 42 字节键值对槽位。由于 Rudis 把 40 字节 `RudisEntry` 与 2 字节 `last_access` 稠密存放在 `entries` arena 中（删掉的空位通过 `holes: Vec<u64>` 位图 O(1) 复用），哈希探测层可以舒舒服服运行在 **65–70% 装载率**——此时线性 SIMD 探测平均只需 **~1.05 组**（几乎总是一次 16 字节 L1 读取搞定！）——与此同时，40 字节的 `entries` arena 依然保持 **~95% 稠密**，根本不需要 displacement。
3. **探测期极致缓存友好**：检查 16 个候选槽只读同一条缓存行里连续的 16 个 `u8` 指纹字节，只有 7-bit H2 指纹真正命中时才去碰 40 字节的 `RudisEntry`。
4. **连续内存遍历，天生契合无 `fork()` 快照（`BGSAVE` / `FULLRESYNC` / `ASM`）**：做快照导出或 `SCAN` 时直接线性扫描稠密 `Vec<RudisEntry>`，既不追链表指针（Valkey），也不必跳过稀疏空桶。大规模删除后，只要一对 buddy segment 合计条目降到 `<= MERGE_MAX_ITEMS`（`256` 项，远低于 7/8 分裂线，绝不会反复分裂/合并抖动），`shrink_step` 就会自动将它们合并回收。

**坦诚说明与 Dragonfly 的取舍**：在 32 B 极小 key 上，Dragonfly 的内联 DashTable + LZF 压缩依然略占优势（不可压缩随机字节下 **87 B/key vs. Rudis 的 94.1 B/key**，高度可压缩重复文本差距更大）；而 Rudis 的解耦 arena 换来了更快的 pipeline `GET`/`MGET`（16 核 +47% / +141%）以及更干净的无 `fork()` 快照遍历。

---

## 跟踪一次 `GET` 如何穿过 `RawSegment`

如果你第一次打开 `src/table.rs`，**`RawSegment`** 是最值得先吃透的核心结构体。每个 `RawSegment` 都是一个自包含、容量封顶的迷你哈希表，最多存放约 ~896 个存活 key（底层配 `1,024` 个 SwissTable 探测槽 + 4 个 stash 溢出槽），由 5 个紧凑并行数组把高频探测元数据与 key-value 实体隔开：

```text
RawSegment (1,024 主槽 + 4 溢出 stash 槽)
┌──────────────────────────────────────────────────────────┐
│ ctrl:        [u8; 1024 + 16]   1 B/槽 (EMPTY / DEL / H2)  │  <-- 16 字节 SIMD 并行探测！
│ slot_idx:    [u16; 1028]       2 B/槽 -> arena 下标       │
├──────────────────────────────────────────────────────────┤
│ entries:     Vec<RudisEntry>   40 B/存活条目（稠密存放）   │
│ last_access: Vec<u16>          2 B/存活条目（LRU / LFU）   │
│ holes:       Vec<u64>          已删空洞位图（O(1) 复用）   │
└──────────────────────────────────────────────────────────┘
```

*（注意 `ctrl` 长度里的 `+ 16` 镜像填充：把前 16 个控制字节复制到数组尾部，让任意起始偏移的 16 字节 SIMD 加载都能直接读出连续 16 字节，无需任何回绕判断分支。）*

现在看一条带着预计算 64 位哈希 `h`（从第 1 篇的 SPSC Mesh 一路带过来，不必对 `"user:42"` 二次哈希）的 `GET "user:42"` 如何落地：

```text
64 位 key 哈希 `h`：
┌──────────────────────┬─────────────────────────────┬─────────────┐
│ 高 global_depth 位    │           中段比特           │   低 7 位    │
└──────────┬───────────┴──────────────┬──────────────┴──────┬──────┘
           │                          │                     │
           ▼                          ▼                     ▼
   directory[idx]             ctrl 中的 16 槽起始组     H2 指纹 (1 字节)
   -> RawSegment              (单次 16 字节 SIMD 读取)   同时比对 16 个槽
```

1. **目录定位（1 次数组访问）**：取 `h` 的高 `global_depth` 位索引 `self.directory`，直接拿到归属的 `RawSegment`。
2. **16 路 SIMD 指纹探测（`probe_group_match_del_empty`，`src/table.rs:1796`）**：取 `h` 低 7 位作为 1 字节 H2 指纹 `tag`，中段比特选出 `ctrl` 里的 16 槽起始组。`ctrl` 中每个字节要么是 `EMPTY`、要么是 `DEL`（墓碑）、要么是已占槽位的 7-bit H2 指纹。Rudis 用一条 SIMD 指令把 `tag` 同时与 `ctrl[group..group+16]` 的 16 个字节比对，产出 16 位 `match_mask` 与 `empty_mask`。只有 `match_mask` 置位的槽才会继续检查——大约 127/128 的不匹配 key 连 `entries` 都不用碰就被直接过滤掉！一旦 `empty_mask != 0`，探测链立刻终止，确认 key 不存在。
3. **间接寻址到稠密 Arena**：对 `match_mask` 命中的候选槽，读取 2 字节下标 `i = self.slot_idx[slot] as usize`，再比对 `self.entries[i].key` 是否等于 `"user:42"`。因为 `entries` 是稠密存放的（删除留下的空洞由 `holes` 位图 O(1) 复用），空哈希槽只浪费 **3 字节**（`ctrl` + `slot_idx`），而不是 42 字节。
4. **原地打访问时钟**：命中后原地更新 2 字节 `self.last_access[i]` 并返回——如果 key 和 value 都在内联长度内，整次 `GET` 甚至不会解引用任何一个堆指针。

---

## 比特级压榨：编译期锁死 40 字节的 `RudisEntry`

一旦查表落到 `entries[i]`，结构体里每多出 1 字节都在乘以千万级放大——1,000 万 key 下哪怕无意多出 8 字节对齐填充，就会白白吃掉 80 MB 内存。Rudis 用编译期断言把核心结构体尺寸死死钉住（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`）；未来任何重构只要多引入 1 字节填充，代码直接拒绝编译：

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche 优化
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

留意第二行：`Option<CompactKey>` 依然是 **24 字节**而非 32 字节。这得益于 Rust 编译器的 **niche 优化**——由于 `CompactKey` 内部枚举标签并没有用满 256 个字节值，编译器直接借用一个未使用的标签值来表示 `Option::None`，零额外字节开销。

### `CompactKey`（24 字节）：内联 Key，同时内联 40-Bit 过期时间

在 Redis 和 Valkey 里，只要给 key 设置了 TTL（`EX` / `PX`），引擎就必须在另一张独立的 `expires` 哈希表里再插一条记录——多付一个桶指针、一个 key 指针和 8 字节时间戳，读写删除时还要多查一次哈希表。

Rudis 彻底取消了 `expires` 表，把过期截止时间直接嵌进 24 字节的 `CompactKey` 里：

- **不带 TTL 且长度 ≤23 字节的 key** 直接内联在 `Inline23([u8; 23])` + 1 字节枚举标签里：**0 堆分配、0 TTL 开销**。
- **带 TTL 且长度 ≤18 字节的 key** 走 `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`。尾部 5 字节存一个 **40-bit 毫秒级过期时间戳**（`pack_ttl_ms`，覆盖约 34.8 年，精确对齐 Redis 1 ms 过期精度）。像 `"session:9f82a1"` 加上 `EX 3600` 依然是 **0 堆分配、0 额外哈希表项**。
- **更长的 key** 退回 `Heap(Box<[u8]>)` 或 `HeapTtl(Box<[u8]>)`。其中 `HeapTtl` 把 8 字节纳秒时间戳直接前置在同一块堆内存头部，查找时一次缓存未命中就能把 key 字节和过期时间一起带回来。

### `CompactStr`（16 字节）：内联 + SWAR 5/6/7-Bit 压缩 + 惰性 `Bytes`

16 字节的 `RudisValue` 封装了 `CompactStr`（以及 Hash/List/Set/ZSet/Stream 和 NVMe `TieredPointer` 的带标签句柄）。为了在不拖慢 CPU 的前提下把字符串压到极致，`CompactStr` 按长度分成四档，并引入了 **SWAR（SIMD Within A Register，寄存器内并行）** 位压缩——利用无分支移位与掩码，在单个 64 位整数寄存器里一次打包或解包 8 个字节：

1. **原始内联（≤15 字节）**：任意二进制字节直接存进 `Inline15([u8; 15])`，0 堆分配。
2. **内联 6-bit / 5-bit ASCII 压缩（16–24 字节）**：现实里的短字符串（UUID 片段、JSON 键、数字串、短 ID）很少用到全部 256 个字节值。`CompactStr` 按每字符 5 或 6 bit 压缩进 `Packed6A/B`、`Packed5A/B`，**最长 24 字节直接塞进 16 字节栈句柄，0 堆分配**。
3. **SWAR 7-bit 堆压缩（`HeapPacked`）**：标准 ASCII 字节的最高位永远是 `0`——等于每 8 位里白白浪费了 1 位。对更长的 ASCII 字符串（`25..SHARE_MIN`），`pack7_u64` 用三次无分支移位掩码把 8 字节压成 7 字节。最关键的一步是 `heap_pack_pays` 会先检查 `alloc_class(packed_len(n)) < alloc_class(n)`。为什么？因为 **jemalloc** 这类分配器会把每次分配向上取整到固定的 **size class**（例如 32 B、48 B、64 B 等档位）。把 40 字节压成 35 字节省不下 1 字节内存，因为 40 B 和 35 B 都会落进 jemalloc 的 48 B bin，不值得付出解包 CPU；但把 36 字节压成 32 字节就能从 48 B bin 掉进 32 B bin，每个 key 实打实省下 16 字节！
4. **惰性 `Shared(Box<Bytes>)`**：`>= SHARE_MIN` 的大 value 采用引用计数共享，`GET` 与主从复制零拷贝。

### 2 字节时钟同时服务 LRU 与 LFU（`src/table.rs:1821-1860`）

当内存触达 `maxmemory` 上限时，Redis 兼容服务会按 **LRU**（最近最少使用，记录*何时*访问）或 **LFU**（最不经常使用，按对数衰减记录*访问频次*）淘汰 key。Valkey 为每个对象留了 24-bit（3 字节）的淘汰时钟。

Rudis 在 `last_access` 里每条存活记录只花 **2 字节**（`u16`），并且让这 16 位无缝服务两套策略：
- **LRU 策略**下，`last_access[i]` 存 16-bit 粗粒度秒表（`lru_now().wrapping_sub(last)`，精确覆盖约 18.2 小时）；
- 切换到 **`*-lfu` 策略**（`LFU_ACTIVE = true`）后，同一份 2 字节原地切换为 Redis 风格拆分：高 8 位存上次衰减分钟（`mod 256`），低 8 位存对数计数器（初始 `LFU_INIT_VAL = 5`，衰减公式对齐 Redis 的 `LFUDecrAndReturn`）。

切换淘汰策略的额外内存成本是 **0 字节**。

---

## 内存实测：为何 1 KiB 省 15%，而 32 B 多花 5 字节

内存基准测试是最容易被“玩坏”的。例如 Redis 自带的 `DEBUG POPULATE` 会用同一个重复字节填满所有 value，这会让 Dragonfly 的 LZF 压缩把 1 KiB 数据压成寥寥几个字节，彻底扭曲对比结果。

我们用 `scripts/benchmark_memory.py`（8 线程，全部填充**不可压缩的随机二进制字节**）做了公平实测：

| 数据集 | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **1,000 万 key × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **100 万 key × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

这两行数字背后是一笔极其直观的分配器算术。

### 为什么 1 KiB 场景下 Rudis 每 key 比 Valkey 省 204 字节（−15.2%）

在 **1 KiB** 场景，Rudis 的占用是 **1,142 B/key**，而 Valkey 9.2 是 **1,346 B/key**——每个 key 实打实少花 **204 字节（−15.2%）**，距 Dragonfly 仅差 2.3%。

原因全在 jemalloc 的分档边界上：

```text
Valkey 9.2 (1,024 B value):
  [sds 头 (5–9 B)] + [1,024 B 数据] + ['\0' (1 B)] = ~1,034 B
  └── 刚好越过 jemalloc 1,024 B 边界！
      jemalloc 向上取整到 1,280 B bin ──► 每个 key 白白浪费 246 B！（另加 robj）

Rudis (1,024 B value):
  Box<[u8]> = 精确 1,024 B（无前缀头、无 '\0' 终止符）
  └── 严丝合缝落进 jemalloc 1,024 B bin ──► 0 B 分档浪费！
```

因为 Valkey 会给每个字符串套上 `sds` 头部（5–9 字节）与 C 风格 `\0` 终止符（外加独立的 `robj` 结构体），原本整齐的 1,024 字节被顶到了 `~1,034 B`——刚好跨过 jemalloc 1,024 B 门槛，被强行向上取整到 **1,280 字节 size class**，每个 key 凭空浪费 246 字节。而 Rudis 的裸 `Box<[u8]>` 不带任何头部和 `\0`，严丝合缝落进 1,024 B bin。

### 32 B 场景的逐字节账本

在 **32 B 随机二进制**场景下，Rudis `94.1 B/key` RSS（`used_memory` 为 `85.3 B/key`）的每一字节去向都清清楚楚：
- `40 B` — `RudisEntry`（`24 B` `CompactKey` + `16 B` `RudisValue`）
- `2 B` — `last_access` LRU/LFU 时钟
- `~4.5 B` — 约 65–70% 装载率摊薄后的 `ctrl` + `slot_idx`
- `~2.5 B` — `entries` arena 冗余空间
- `32 B` — 堆上 `Box<[u8]>`，正好落入 jemalloc 32 B bin
- `~13 B` — 目录数组、段头以及 jemalloc 页元数据

这比 Valkey 每 key 多花约 5 字节，但导入全部 1,000 万 key 仅需 **3.7–4.9 秒（Valkey 需 14.3 秒）**。

---

## 两个真实的生产级排障故事

没有任何内存架构能在第一次直面真实负载时全身而退。我们最宝贵的两次内存优化，都始于拒绝把“看起来有点怪”的数字当成正常抖动放过去。

### 故事 1：30% 偶发失败的 `unit/lazyfree` 背后竟是 3.5 MiB/条的泄漏

Redis 官方的 `unit/lazyfree` TCL 用例用来验证异步删除（`UNLINK`）是否真的把内存归还给了操作系统：用例先用一条包含 10 万参数的巨型 `SADD` 建一个大集合，再对它执行 `UNLINK`，最后断言服务端进程 RSS 显著下降。

连续好几周，`unit/lazyfree` 在 CI 里有大约 30% 的概率失败。最省事的做法本来是把锅甩给 jemalloc 后台衰减时序、然后把测试里的等待时间调长。但我们没有妥协，而是在 `UNLINK` 后立刻拉出了分配器统计——结果看到一个诡异现象：那 10 万元素的集合**确实已经彻底释放了**，但进程里却死死钉着 **3.5 MiB** 怎么都降不下去。

顺着分配调用栈一路追查，线索直指 `src/slowlog.rs`。因为那条 10 万参数的 `SADD` 执行耗时超过了慢日志阈值，触发了慢日志记录；而在记录函数里，代码先把全部 10 万个参数克隆进了 `Vec<Bytes>`，再按 Redis 的 31 参数展示上限调了一句 `argv.truncate(31)`——**忘了调用 `shrink_to_fit()`**。在 Rust 中，`Vec::truncate` 只会 drop 尾部元素并减小 `len`，**底层 `capacity` 纹丝不动**。于是每一条带巨量参数的慢命令，都在慢日志环形队列里拖着一块 3.5 MiB 的空壳数组容量，直到后面再进来 128 条新慢日志把它挤掉为止！

我们用三处精准改动彻底根治了问题：
1. 在克隆*之前*先截断 `argv`（`2819ba4`），让慢日志从源头就不会分配超过 31 个槽；
2. 在 lazyfree `UNLINK`/`FLUSH` 完成后主动刷新 jemalloc 的线程本地缓存（`thread.tcache.flush`，`df147da`），避免刚释放的页滞留在线程缓存里；
3. 将 jemalloc 页衰减参数调为 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`），让空闲页更快归还操作系统。

改完之后，`unit/lazyfree` 从 30% 偶发挂掉变为 **100% 稳定全绿**，这套 jemalloc 衰减调优还顺带把 1,000 万 key 稳态 RSS 压低了约 10%。

### 故事 2：消灭 `RawSegment` 分裂后的 150+ MiB `Vec` 倍增尖峰（`5326374`）

在 1,000 万 key 规模下，`RudisFlatTable` 会切出大约 **15,000 个独立的 `RawSegment`**，这意味着每个分段里哪怕一点点过度预分配，都会被乘以 15,000 倍。批量导入压测时，我们注意到进程峰值 RSS 远高于稳态 `used_memory`，尽管按条目算的账本严丝合缝。

逐行审计 `RawSegment::insert_at` 后，我们揪出了一个 Rust `Vec` 默认扩容策略带来的昂贵陷阱。当一个 `RawSegment` 涨到 ~896 个存活 key 并分裂成两个 ~448 key 的子段时，每个子段精打细算地调用 `reserve_entries_exact(448)`。听起来很节俭——直到**紧接着的下一条**插入落到这个子段里：`self.entries.push(entry)` 看到 `len == capacity == 448`，立刻触发 Rust `Vec` 标准的 **2× 倍增策略**，容量直接从 `448 → 896`！

就这一记 `push`，每个刚分裂完的子段瞬间凭空多分配了 **448 个空的 40 字节槽（每段白白浪费 ~18 KiB）**。在 1,000 万 key 导入期间乘以上万个分段，这一步倍增就烧掉了**超过 150 MiB** 的闲置内存。

我们把 `entries` 和 `last_access` 的 2× 倍增改成了有界的 **64 槽 `reserve_exact` 步进扩容**（每次只多申请 ~2.5 KiB，上限封顶为 `SEG_CAP + STASH_CAP`），同时把 `trim_step` 的空闲回收阈值从 12.5% 收紧到 6.25%。改完后，批量导入的倍增尖峰彻底消失，1,000 万 × 32 B 稳态 RSS 稳稳落在 **94.1 B/key**（`used_memory` **85.3 B/key**），全量导入耗时保持 **4.9 s**、吞吐零回退。

---

## 小结

内存优化归根结底是对 CPU 缓存行与分配器 size class 的敬畏，以及绝不把任何“看起来像偶发抖动”的测试失败轻易放过。可扩展哈希消灭了全局 rehash 停顿，把 3 字节 SIMD 探测元数据与稠密 40 字节 `entries` arena 解耦既保住了查询速度又免去了位移复杂度，内联 40-bit TTL 干掉了 `expires` 哈希表，裸 `Box<[u8]>` 让我们在 1 KiB 场景比 Valkey 少用 15.2% 内存。

下一篇[第 3 篇](03-forkless-persistence-and-3x-full-sync.md)我们走出内存，看持久化和主从复制：Rudis 如何在零 `fork()` 下生成时间点一致的 RDB、如何把全量同步提速 **3.14×** 到 594 MB/s，以及为什么纯内存 `Vec<u8>` 无盘缓冲反而比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。

---

# 第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

十五年来，Redis 做持久化与主从复制的杀手锏一直是一个 Unix 系统调用：`fork()`。每当 Redis 需要落一份时间点 RDB 快照（`BGSAVE`）、重写压缩 AOF 日志，或者给新加入的从节点发送全量数据时，它就调用一次 `fork()`。Linux 虚拟内存子系统借助写时复制（Copy-on-Write，简称 CoW）页表冻结出一份时间点视图，新生成的子进程负责慢慢把快照写到磁盘或发往网络，父进程则继续处理客户端请求。

在单线程 C 进程里，`fork()` 无疑是一个极其巧妙的设计——你几乎“白嫖”了操作系统内核来实现一致性快照。但在现代多线程 `io_uring` 引擎里，`fork()` 是绝对禁区：活跃的 `io_uring` 提交/完成环（ring）以及 16 条运行中的工作线程根本无法安全跨越 `fork()`。而且即便在单线程的 Redis 和 Valkey 自身上，`fork()` 也暗藏着每位生产运维迟早会在凌晨三点撞上的隐性成本：页表复制停顿，以及 4 KiB 写时复制内存尖峰——在写入最繁忙的时刻把 RSS **直接打翻倍**，瞬间击穿长尾延迟。

本篇会从第一性原理出发，先讲清楚**为什么 `fork()` 在高写入负载下如此伤筋动骨**以及 Redis 的 `PSYNC2` 复制协议究竟如何工作，再拆解 Rudis 如何在**零 `fork()`** 下产出严格时间点一致的 RDB 快照与全量同步流。接着，我们跟着一次真实的 Profile 排查把全量同步耗时砍掉 **3.14×**（3.049 s → 0.970 s，**594 MB/s**），复盘为什么我们第一版号称“零磁盘 I/O”的 `Vec<u8>` 无盘缓冲竟然比写临时文件**慢了 35%**、直到换成 Linux `memfd_create` 才彻底翻盘，最后分享两个在高写入压测与集群 CI 中暴露的真实复制 Bug。

---

## 为什么 `fork()` 写时复制在高写入下会失控？

要想理解为什么放弃 `fork()` 反而是因祸得福，我们不妨顺着 Linux 内核的视角，看看一个数据库进程调用 `fork()` 的那一瞬间到底发生了什么。

Linux 上的每个进程都维护着一套多级**页表（Page Table）**，负责把虚拟地址（也就是哈希表和字符串里的指针）映射到物理 DRAM 里的 4 KiB 内存页框。当一个占满 64 GiB 内存的 Redis 实例调用 `fork()` 时，内核并*不会*立刻拷贝 64 GiB 数据——那样会让服务卡死好几秒。内核的做法是把父进程的页表项复制一份给子进程，并把双方所有可写内存页都标记为**只读（read-only）**。

听起来很轻量，直到以下两件事接连发生：

1. **`fork()` 调用本身的停顿。** 一个使用标准 4 KiB 页的 64 GiB 堆，大约对应 1,600 万条页表项（约 128 MiB 页表内存）。遍历并复制这些页表是在 `fork()` 系统调用里同步完成的，在此期间整个 Redis 事件循环完全冻结。在大内存实例上，仅仅这一次停顿就可能让客户端请求卡住几十甚至几百毫秒。
2. **每一次写入触发的 4 KiB 页错误（Page Fault）。** `fork()` 返回、父进程恢复接流后，每一次 `SET`、`INCR`、`EXPIRE` 甚至更新 LRU 元数据，都会触碰被标为只读的内存页。CPU 立刻陷入内核触发**缺页异常**；内核不得不分配一块全新的 4 KiB 物理页，把旧页里的全部 4,096 字节完整拷贝过去，再更新父进程页表，最后才恢复执行。

注意这里惊人的粒度错配：假设客户端只是给一个 8 字节计数器加 1，或者改写一个 16 字节的小 key。由于硬件 MMU 只能以 **4 KiB 内存页** 为最小单位控制写权限，改动 16 字节就会逼迫内核分配并拷贝整整 **4,096 字节**——高达 **256 倍的内存放大**！更糟糕的是，哈希表里的 key 随机散落在整个堆里，在持续 5 秒的 `BGSAVE` 期间，哪怕只有 5%–10% 的 key 被改写，也往往足以把进程里*几乎每一张 4 KiB 内存页*都写脏。这正是为什么 Redis 生产运维手册总是叮嘱你“机器内存至少留一半空闲”——否则一次 `BGSAVE` 就可能直接唤来 Linux OOM Killer。

而对于 Rudis 这样的 shared-nothing、thread-per-core 引擎，还有第三道死锁：多线程进程调用 POSIX `fork()` 时，子进程里只会存活发起调用的那*一条*线程，其余 15 条线程持有的锁、分配器 arena 以及内核 `io_uring` 句柄都会处于残缺或不可用状态。因此，我们从一开始就需要一套彻底不依赖 `fork()` 的持久化架构。

---

## 没有 `fork()` 的时间点快照（`AofImage` 用户态 CoW）

不用 `fork()`、也不把服务停顿好几秒，怎么在 8 个甚至 16 个 shared-nothing shard 上冻结出严格一致的时间点快照？

先回到本质：时间点快照到底承诺了什么？假设快照在逻辑时刻 $T$ 启动，数据库里的每一个 key 都必须以它在时刻 $T$ 的值出现在快照中——既不能是写了一半的脏值，也不能是 $T + 1$ 时刻的新值。如果某个 key 在快照期间从未被修改，后台扫描线程什么时候扫到它、直接读出来都没问题。**唯一的风险在于后台扫描线程与前台写入之间的竞态**：如果客户端在后台扫描到达某个 key *之前*就把它覆盖或删掉了，时刻 $T$ 的旧值就会永远丢失。

Rudis 完全在用户态用三步**Key 级写时复制快照**（`src/aof.rs` 与 `src/replication.rs` 中的 `AofImage`）解决了这个问题：

```text
  传统 Redis/Valkey：fork() 页级 CoW
  ─────────────────────────────────────────────────────────────────────
  客户端改动 16 B key ──► 硬件缺页中断 ──► 内核拷贝整张 4,096 B 内存页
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

  3. 实时写入的旧值钩子（仅当被改 key 位于游标前方时触发）
     客户端执行 SET k "new_val"
       ├─► 先将 k 的旧值（"old_val"）序列化写入快照缓冲
       ├─► 为 k 打上“epoch T 已导出”标记
       └─► 再将 SET k "new_val" 真正写入 DashTable
```

把这三步拆开来看：

1. **极短的协调切点（`ReplicationHub::apply_token`）：** 快照启动前，Rudis 短暂挡住跨 shard 写入不到 1 毫秒，让所有 shard 在同一个逻辑切点登记快照 epoch。得益于这道轻量屏障，跨 shard 的 `MSET` 和 `MULTI/EXEC` 事务要么完整落进 RDB 快照，要么完整排在后续的 AOF / 复制流里，绝不会被撕裂在两个 shard 之间。
2. **每 Shard 增量遍历：** Epoch 登记完毕后，所有写入立刻恢复全速。各 shard 在处理正常客户端请求的间隙，按小步长遍历各自的 `RawSegment`（即第 2 篇介绍的 DashTable 存储段），持续序列化出 ~2 MiB 的标准 RDB v11 分块。因为每个 shard 只访问本地内存，核间完全无锁。
3. **Key 级旧值钩子（Pre-Image CoW）：** 快照进行期间，一旦有客户端修改、覆盖、过期或删除某个*尚未被快照游标扫到*的 key，**shard 会先把该 key 变更前的旧值序列化进快照缓冲**，为其打上当前 epoch 的已导出标记，然后才应用本次新写入。等后台扫描稍后走到这个 key 时，看到已导出标记直接跳过即可。

这套无 `fork()` 机制同样支撑着 Rudis 的 **Multipart AOF** 重写（`src/aof.rs` 中的 `AofImage`）：无需 `fork()` 子进程去压缩日志，Rudis 直接复用同一套用户态 CoW 迭代器生成新的基线快照，同时把期间的新写入无缝追加到增量 AOF 分片文件中。

对比 `fork()` 的取舍非常清晰：快照进行期间，每次写入只多了一次极轻的分支判断（“当前是否在快照中、该 key 是否还在游标前方？”），换来的是**零子进程、零页表拷贝停顿、零内核缺页中断，以及严格仅与“快照期间实际被改动 key 数量”成正比的内存开销**——绝不会因为改了一个 16 字节的 key，就牵连整张 4 KiB 内存页被复制。

### 实测 `BGSAVE` 与冷启动加载对比（100 万 × 1 KB 随机数据，8 物理核）

理论再漂亮，持久化方案终究要在真实 NVMe 磁盘与高写入并发下接受检验。我们在 8 物理核 + 真实 NVMe 磁盘上跑了 **100 万 × 1 KB 不可压缩随机数据（~1 GB）** 的 5 组实测（脚本 `scripts/benchmark_rdb.py`，完整报告见 [`docs/benchmarks/rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)），横向对比单进程 **Valkey 8.1.9 (1×8)**、单机 **8 进程 Valkey (8×1)** 以及 **Dragonfly v1.39**（标准 `.rdb` 与私有 `.dfs`）：

| 引擎（8 物理核） | 空闲 `BGSAVE` | 写入下 `SET`（保留率） | 写入下 p99 / p99.9 | 写入下 CoW `+PSS` | 冷启动加载 |
|---|---:|---:|---:|---:|---:|
| **Rudis 0.1.0 (RDB)** | **1.97 s** (503.5 MB/s) | **1,311,704 /s (90.5%)** | **1.01 / 2.72 ms** | **+52.5 MB (+4.8%)** | **1.04 s** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 s (126.2 MB/s) | 194,114 /s (45.4%) | 7.78 / 16.89 ms | +224.1 MB (+17.1%) | 2.97 s |
| **Valkey 8.1.9 (8×1 多进程)** | 1.25 s (791.8 MB/s) | 1,642,152 /s (87.0%) | 0.75 / 3.71 ms | **+941.4 MB (+70.6%!)** | 0.40 s |
| **Dragonfly v1.39 (RDB)** | 17.40 s (57.1 MB/s) | 728,005 /s (80.2%) | 1.18 / 4.00 ms | +729.1 MB (+67.0%) | 2.78 s |
| **Dragonfly v1.39 (Native DFS)** | 4.52 s (196.6 MB/s) | 624,114 /s (72.0%) | 1.65 / 5.38 ms | +29.0 MB (+2.7%) | 0.38 s |

表里最有说服力的一行是 **Valkey 8×1 多进程**：在一台机器上拆成 8 个独立进程确实能让空闲保存（1.25 s）和冷启动加载（0.40 s）跑出 8 路并行，代价是失去单一入口与跨 key 原子命令。更致命的是，一旦在写入负载下触发 `BGSAVE`，8 个进程同时 `fork()`，几乎把整份 1 GB 数据集全部写脏——整机峰值内存从 **1,332.5 MB 暴涨到 2,273.9 MB（+941.4 MB，接近 2 倍内存）**！

反观 Rudis，它始终保持单进程单端口与标准 `dump.rdb`，写入下吞吐保留率最高（**90.5%**）、p99.9 延迟最低（**2.72 ms**）、写入下保存仅 **2.02 s**，峰值内存增量只有 **+52.5 MB**——比 Valkey 8×1 省下 **18 倍** CoW 尖峰、比 Dragonfly RDB 省下 **13.9 倍**。

---

## 复制协议 `PSYNC2` 原理——以及如何把全量同步提速 3.14×

在展开全量同步提速之前，先快速梳理一下 Redis/Valkey 复制协议（`PSYNC2`）在网络线上的工作方式——Rudis 与其保持 100% 双向协议兼容。

从节点连上主节点后，会发送 `PSYNC <replid> <offset>`：

- **部分重同步（`+CONTINUE`）：** 主节点在内存中维护一块固定大小的环形**复制积压缓冲区（replication backlog）**，记录近期写入命令及其单调递增的字节偏移量。如果从节点只是短暂断网几秒钟，且它的 `<offset>` 仍落在主节点积压缓冲区内，主节点只需补发漏掉的字节流，完全不需要重做快照。
- **全量同步（`+FULLRESYNC <replid> <offset>`）：** 如果从节点是全新节点，或落后得太远已被积压缓冲区覆盖，主节点就必须先发一份完整的时间点 RDB 快照，再紧接着发送快照传输期间到达的所有实时写入命令。在**无盘复制（diskless replication）**模式下，主节点甚至不会先把 RDB 落盘，而是直接以 `$EOF:<40-hex-mark>\r\n<rdb bytes><40-hex-mark>` 的帧格式流式发往 TCP socket，紧随其后无缝衔接实时 RESP 命令流。

### 首次 Profile：本机回环竟要 3.049 秒

我们的第一版全量同步顺利跑通了 Redis 官方复制 TCL 测试套和与 Valkey 的双向 RDB 兼容测试，正确性完全过关。但一测真实规模的数据集——**100 万 key × 512 B（524 MB RDB / 577 MB RAM）**、8 核主到 8 核从本机回环同步——耗时竟高达 **3.049 秒**（仅 ~189 MB/s），对于一台 8 核 Rust 服务器跑本机回环来说慢得离谱。

我们没有凭感觉瞎猜，而是同时对主从双端做了 Profile。三个触目惊心的瓶颈立刻浮出水面，几乎平分了这 3 秒钟：

1. **主节点逐 shard 串行序列化：** `stream_full_sync` 先找 Shard 0 要一块数据，等 TCP `write_all` 彻底写完再去找 Shard 1。7 个核全程围观 1 个核干活，而且 CPU 序列化与网络发送完全没有重叠。
2. **从节点跑了 5.24 亿次 `memcmp`：** 还记得无盘复制的 `$EOF:<40-hex-mark>` 帧格式吗？因为事前不知道 RDB 总长度，从节点必须扫描收到的每一个字节来寻找那 40 字节的随机 EOF 标记。我们最初在每个收包缓冲上用了朴素的 `buf.windows(40).position(|w| w == mark)`，扫描 524 MB 数据活生生烧掉了 **~1.5 秒纯 CPU**！
3. **加载阶段 8× 重复 CRC64：** RDB 收齐后，8 个 shard 并行映射文件并各自加载归属的 key——这本是好事——结果每个 shard 在解析前都各自把整份 524 MB 文件从头到尾重算了一遍 CRC64 校验和！

### 三管齐下的优化（`9825e1c`）

有了 Profiler 给出的铁证，修复方案既干净又直接：

```text
  主节点（8 Shard 并行流水线）                      从节点（流式接收 → 并行加载）
  ───────────────────────────                      ───────────────────────────────────────────
  Shard 0 ─► [0xFE 0x00 | ~2 MiB RDB] ─┐           ┌─► SIMD memchr::memmem::find（39 B carry）
  Shard 1 ─► [0xFE 0x00 | ~2 MiB RDB] ─┼─► TCP ────┤
  ...                                  │  发送任务  ├─► 滑动 8 B tail ──► 实时累加 CRC64
  Shard 7 ─► [0xFE 0x00 | ~2 MiB RDB] ─┘           │
                                                   └─► memfd_create + mmap ──► 8 Shard 并行加载
                                                       （crc_verified = true，0 次重复校验！）
```

第一，**主端全 shard 并行流水线**：所有 `N` 个 shard 并行序列化 ~2 MiB 分块，统一喂给单个 TCP 发送任务，让多核序列化与网络发送充分重叠。因为不同 shard 的分块现在会按完成顺序交错到达，我们在每块开头插入 2 字节 RDB `SELECTDB` 指令（`0xFE <db>`）。这 2 个字节保证了合并后的交错字节流依然是 100% 合法的 RDB v11——不仅 Rudis 从节点能认，标准 Redis/Valkey 从节点也能直接加载。

第二，**SIMD EOF 扫描**：把 `windows(40).position(...)` 换成 **`memchr::memmem::find`**，并在 `RdbSpool::feed_slice` 里配了一个 39 字节的 `carry` 边界缓冲。为什么是 39 字节？因为 40 字节的 EOF 标记可能恰好被两次连续的 TCP `read()` 拦腰切开（比如前一次读末尾 17 字节，后一次读开头 23 字节）。保留上一次切片的最后 39 字节，就能让 SIMD `memmem` 精准捕获任何跨包边界，零漏判、零全缓冲回头重扫。

第三，**把 CRC64 校验前移到网络接收循环（`RdbSpool::write_rdb_bytes`）**。RDB v5+ 文件末尾 8 字节是覆盖前面所有字节的小端 CRC64 校验和。收包时，`RdbSpool` 用滑动数组 `tail: [u8; 8]` 永远暂留最后 8 字节，把挤出 `tail` 的字节实时喂进 `crc64_update(self.crc, ...)`：

```rust
// RdbSpool::finish() (src/replication.rs:5013)
if bytes.len() >= 18
    && bytes.starts_with(b"REDIS")
    && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
    && self.tail_len == 8
{
    let expected = u64::from_le_bytes(self.tail);
    if expected == 0 || expected == self.crc {
        crc_verified = true; // 8 个 shard 并行加载阶段直接跳过重复 CRC64！
    }
}
```

若校验失败，`crc_verified` 保持 `false`，由正常加载路径报出标准的 Redis CRC 错误；校验通过时（99.9999% 的正常同步），8 个 shard 直接跳过各自重复的 CRC64 计算。

提交 `9825e1c` 落地后，全量同步耗时直接断崖式下降：

| 数据集（8 核主 → 8 核从） | 优化前 | 优化后（`9825e1c`） | 提速 | 吞吐 |
|---|---:|---:|---:|---:|
| **100 万 × 512 B** (524 MB RDB / 577 MB RAM) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **200 万 × 64 B** (153 MB RDB / 246 MB RAM) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s（429 万 keys/s）** |

值得注意的是，这 3.14× 提速里大约有一半功劳来自*从节点*侧（SIMD EOF 扫描与流式 CRC64），而不只是主节点的多核并行。

---

## 为什么纯内存 `Vec<u8>` 比写磁盘慢 35%？Linux `memfd_create` 翻盘

全量同步提速后，我们紧接着实现真无盘加载（`repl-diskless-load=on-empty-db` 和 `swapdb`，且 `maxmemory == 0`）。原先 Rudis 总是先把收到的 RDB 写进 `dir` 目录下的临时文件再 `mmap` 给 8 个 shard 解析。按照直觉，直接收进纯内存 `Vec<u8>` 肯定更快：零文件系统元数据、零临时文件、零磁盘写入！

写完 `SpoolSink::Memory(Vec<u8>)`，单测和 TCL 测试全部绿灯。但一跑 545 MiB 的 3 轮 A/B 实测，结果狠狠打了我们的脸：

| 模式（100 万 × 512 B，545 MiB RAM） | 中位数耗时 | 吞吐 | 磁盘 I/O |
|---|---:|---:|---|
| `disabled`（临时文件 + `mmap`） | 1.127 s | 483.7 MiB/s | 写 524 MB 临时文件 |
| `on-empty-db`（`Vec<u8>`） | **1.516 s（慢了 35%！）** | 359.5 MiB/s | 零 |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.248 s（比 `Vec` 快 21%）** | **436.9 MiB/s** | **零** |

纯内存怎么可能比写临时文件**慢了 35%**？！

罪魁祸首还是 `$EOF:` 帧格式。无盘主节点一边生成快照一边发，事先不知道总字节数，只能发 `$EOF:<mark>` 而非 `$<len>`。结果 `Vec::with_capacity(1 MiB)` 无法预分配最终大小，只能一路几何倍增——在 2、4、8、16、32、64、128、256、512、**1,024 MiB** 反复扩容重分配。每一次倍增，jemalloc 都必须申请一块更大的连续超大内存区（huge extent），再把整个缓冲 `memcpy` 过去。为了接收 524 MB 的 RDB 数据，`Vec<u8>` 竟然向系统申请了超过 1 GiB 内存，白白 `memcpy` 了 **~1.5 GB 内存**，顺手还把 jemalloc 的大块池搅得支离破碎！

反过来，为什么写临时文件反而这么快？因为在 Linux 上，向临时文件 `write()` 根本不需要等 NVMe 落盘——数据直接以 4 KiB 内存页形式落进 **Linux page cache**（零扩容、零拷贝），随后的 `mmap()` 只需 O(1) 把这批现成的物理页映射到进程地址空间即可。

看清根因后，Linux 上的原生解法呼之欲出（`2e65902`，`src/replication.rs:4800`、`src/aof.rs:1553`）：**`libc::memfd_create`**。

1. `RdbSpool::in_memory` 调用 `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)` 创建一个匿名纯内存文件描述符——不碰任何挂载文件系统、在只读容器里也能正常工作，做到**绝对零磁盘 I/O**。
2. 收到 socket 分片后直接 `file.write_all(slice)`，内核按 4 KiB 匿名 `shmem` 页平滑增长——**零几何扩容、零 `memcpy`**。
3. 接收完毕调用 `finish()`，`MappedFile::from_file(&file)` 以 O(1) 完成映射（`mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`），包进 `Bytes::from_owner(map)` 后立刻关闭 fd。8 个 shard 加载完、最后一个 `Bytes` 句柄 `drop` 的瞬间，`munmap` 立刻把 100% 内存归还给内核。

在 100 万 × 512 B 测试中，`memfd_create` 把无盘同步耗时从 **1.516 s 直接拉低到 1.248 s**——速度追平临时文件 `mmap`，同时实现**零磁盘 I/O、零临时文件、零 jemalloc 碎片**。

---

## 两个真实的复制生产 Bug

### Bug 1：60 MB/s 写洪峰下，单连接 `PSYNC` 连续断连 13–18 次

全量同步期间，主节点必须同时兼顾两件事：一边向新从节点传输时间点 RDB 快照，一边把传输期间到达的所有实时写入暂存下来。在传统的单连接 `PSYNC` 里，这些实时写入必须等整份 RDB 发完才能发，因此全部堆积在主节点的从库输出缓冲中，并受到 `client-output-buffer-limit replica` 上限的约束。

当我们用 **60 MB/s** 的持续写洪峰配合 32 MB `client-output-buffer-limit replica` 做压测时，故障模式非常惨烈：RDB 还没传完，主节点的输出缓冲就撞穿了 32 MB 红线。主节点为了自保直接踢掉从库连接；从库立刻重连并从头发起 `PSYNC`，接着再次撞墙。高负载下，这个死循环**连续断连 13–18 次**，从库始终无法成功建链。

修复方案是实现对齐 Valkey 8 / Redis 8 的**双通道复制**（`dual-channel-replication-enabled` / `repl-rdb-channel`）：从库单独建立第二条 TCP 连接专收 RDB 块，腾出主复制连接，让主节点把实时写入第一时间流式推送进从库自身的缓冲。在完全相同的 60 MB/s 写洪峰和 32 MB 限流下，从库现在**首次尝试约 ~2.3 秒即稳定建链**，0 次输出缓冲踢线。

### Bug 2：并行快照引发的 ASM `SELECTDB` 串流回归（`2249e22`）

共享抽象能省代码，直到两个调用方期望截然不同的协议格式。`AofImage`（`src/shard.rs`）是 Rudis 统一的用户态写时复制快照游标，同时服务三个子系统：`BGSAVE`（输出二进制 RDB）、主从全量同步（输出二进制 RDB）以及 Redis 8.4 原子槽迁移（`AofImage::start_migration`，输出文本 RESP `RESTORE` 命令流）。

并行分片全量同步上线当晚——我们在每块 RDB 前插入了 2 字节二进制 `SELECTDB`（`0xFE 0x00`）以保证多 shard 交错分片合法——CI 的 `unit/cluster/atomic-slot-migration` 立刻飘红。原因正是 `AofImage::start_migration` 复用了同一套分块迭代器，导致这 2 字节原始二进制数据被直接塞进了 ASM 的文本 RESP 流里，瞬间破坏了目标端的帧解析。

为 `SELECTDB` 写入加上 `self.migration.is_none()` 守卫后，二进制 RDB 指令只在 RDB 快照路径发出、绝不进入 RESP 迁移流。`unit/cluster/atomic-slot-migration` 在下一轮立刻恢复 100% 通过——也再次印证了每次存储或复制重构都用 Redis 官方完整集群 TCL 测试套兜底的价值。

---

## 小结

永远不要凭直觉假设“纯内存”一定比“page cache + `mmap`”快——未知长度流上的 `Vec<u8>` 倍增会悄悄拷贝 3 倍数据，而 `memfd_create` 能让你同时拿到零磁盘 I/O 与内核页缓存的零拷贝红利。优化全量同步时也要盯紧链路两端：我们 3.14× 的提速里有一半功劳来自从节点的 SIMD EOF 扫描与流式 CRC64，而不只是主端并行。

下一篇[第 4 篇](04-cluster-ha-and-atomic-slot-migration.md)，我们上升到集群拓扑与高可用：从第一性原理讲清楚 Redis Cluster 的 16,384 哈希槽与 gossip 协议，看 Rudis 如何在零 Sentinel 进程下把 1M+2R 自动切主 RTO 压到 **3.42 秒**且零丢写、步进式 CoW 如何实现无阻塞原子槽迁移，以及 `redis-py 8` 和 `kind` Kubernetes 实测抓出的三个生产级 Bug。

---

# 第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

如果你在生产上想跑一套最经典的“1 主 + 2 从”高可用架构，传统 Redis/Valkey 会立刻向你收一笔每位 SRE 都深恶痛绝的运维税：要么在 3 个数据节点之外再额外部署 **3 个独立 Redis Sentinel 进程**（进程数翻倍、两套配置语法、两套监控告警、两套 TLS 证书轮换），要么咬牙上 **6 节点 Redis Cluster**（3 主 3 从，因为 Redis Cluster 规定只有持槽主节点才有投票权）。

Rudis 既完整实现了分片 Redis Cluster（含 Redis 8.4 原子槽迁移），也把 1M+2R 高可用直接内建进了 3 个 Rudis 节点本身，彻底省掉 Sentinel 集群。本篇先从第一性原理拆解 Redis Cluster 的四大基石——16,384 哈希槽、Gossip 协议、故障转移投票以及 `MOVED`/`ASK` 重定向——让后续架构水到渠成；接着以毫秒为单位跟踪一次 `SIGKILL` 切主在 `src/cluster.rs` 里的完整状态流转，拆解少数派 `CLUSTERDOWN` 脑裂隔离；然后解释为什么朴素槽迁移会丢写或卡死客户端，复盘步进式 CoW 如何把原子槽迁移的 `PING` 卡顿从 **2.4 秒压到 <0.5 秒**；最后分享 `redis-py 8` 和 `kind` Kubernetes 实机测试抓出的三个真实生产 Bug。

---

## 从第一性原理看 Redis Cluster

在深入 Rudis 源码之前，先建立一个清晰的全局心智模型：Redis Cluster 不依赖 ZooKeeper 或 etcd 等外部协调器，全靠四个核心机制运转。

### 1. 16,384 哈希槽与 Hash Tag
Redis Cluster 没有把 key 直接哈希到节点 IP（否则一增删节点就会大面积雪崩），而是引入了一层恰好 **16,384 个逻辑哈希槽（hash slot）**（`0..16383`）的间接层。任意 key 都通过下面的公式确定归属槽位：

```text
slot = CRC16(key) mod 16384
```

如果 key 中包含花括号——例如 `user:{42}:profile` 和 `user:{42}:cart`——集群只会对第一对 `{...}` 里的子串（`42`）计算哈希。这种 **Hash Tag** 机制能保证相关联的 key 必然落进同一个槽，从而让多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua 脚本）在单节点内原子执行。每个主节点掌管一部分槽位，所有主节点合起来完整覆盖全部 16,384 个槽。

### 2. Gossip 协议（`PING`/`PONG` 与 `PFAIL` → `FAIL`）
每个节点都会在客户端端口加 10000 的位置监听**集群总线（cluster bus）**端口，周期性地与其他节点交换二进制 `PING`/`PONG` 心跳包。每条心跳都会顺带八卦（gossip）几个其他节点的健康状态、角色和 epoch 信息。

为了防止单条网络链路抖动引发误切主，故障检测采用两阶段仲裁：
- **`PFAIL`（主观下线）：** 如果节点 A 超过 `cluster-node-timeout` 没收到节点 B 的 `PONG`，A 在本地把 B 标为 `PFAIL` 并通过 gossip 向外广播这个判断。
- **`FAIL`（客观下线）：** 一旦**超过半数的投票节点**都认为 B 处于 `PFAIL`，B 就会升级为全网公认的 `FAIL`，并广播 `FAIL` 包，正式授权 B 的从节点发起切主选举。

### 3. Epoch 与故障转移投票
集群里的拓扑变更由单调递增的逻辑时钟 **epoch** 排序：`currentEpoch` 是节点见过的全集群最大纪元，`configEpoch` 则是某主节点宣称当前槽位归属时的纪元。主节点进入 `FAIL` 后，其从节点递增 `currentEpoch` 并广播 `FAILOVER_AUTH_REQUEST`。每个投票者在同一 epoch 内最多投一票，且优先投给复制偏移量（offset）最新的候选者。胜出者抬高自己的 `configEpoch`、接管故障主的槽位并全网通告。

### 4. 客户端重定向：`MOVED` 与 `ASK`
支持 Cluster 的客户端会在本地缓存一份 16,384 槽位路由表，平时一跳直达目标主节点。当拓扑发生变化时，服务端用两种不同的重定向错误引导客户端：

```text
  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（不拥有 slot 1042）
     ▲                                        │
     │  -MOVED 1042 10.0.0.2:6379             │  （永久变更：slot 1042 已归节点 B；
     └────────────────────────────────────────┘   客户端更新本地槽位路由表）

  客户端 ──► GET user:42 (slot 1042) ──► 节点 A（slot 1042 正迁往节点 B，该 key 已迁走）
     ▲                                        │
     │  -ASK 1042 10.0.0.2:6379               │  （临时跳转：客户端向节点 B 发送 ASKING + GET
     └────────────────────────────────────────┘   仅此一次，暂不覆盖本地槽位路由表）
```

二者的区别非常关键：**`MOVED`** 表示“槽位已经永久归节点 B 了，请更新本地路由缓存”；**`ASK`** 则表示“这个槽*正在迁移中*，请带上 `ASKING` 前缀去问一次节点 B，但迁移彻底完成前不要改写本地路由表”。

---

## 零 Sentinel 的 1M+2R 高可用（`src/cluster.rs`）

理解了上面的原理，你立刻就明白为什么标准 Redis Cluster 逼着你至少起 **6 个节点**（3 主 3 从）：在标准 Redis Cluster 里，**只有持槽主节点才有投票权**。如果你只有 1 主 2 从，全集群就只有 1 个投票者（主节点自己），一旦主节点宕机，剩余投票者数量为 0——两个存活从节点永远凑不够多数派，根本选不出新主！这也是单分片业务不得不额外搭 3 个 Sentinel 进程的根源。

Rudis 干净利落地消灭了这笔 Sentinel 运维税。只需给 3 个 Rudis 节点加上 `--cluster-enabled yes --cluster-replica-votes yes`，把 `0..16383` 全槽分给节点 0，让节点 1 和节点 2 执行 `CLUSTER REPLICATE`（或者直接跑 `scripts/setup_ha.sh`）。没有任何 Sentinel 进程，但这 3 个节点已经组成了一套自愈且原生兼容 Sentinel 协议的高可用组。

整套机制的核心就藏在 `ClusterHub::replicas_vote` 这一行判断里（`src/cluster.rs:4385`）：

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

只要开启 `cluster-replica-votes` **且当前持槽主节点少于 3 个**（如 1M+2R），组内所有节点（主+从）都拥有投票权，多数派仲裁阈值为 `3 / 2 + 1 = 2`。更妙的是，一旦未来业务扩容成 3 主以上的标准分片集群，`masters_serving` 达到 3，`replicas_vote` 自动关闭，无缝切回标准 Redis Cluster 的仅主节点投票语义——完全不需要改配置！

### 毫秒级时间线：当 `n0` 吃下一记 `SIGKILL`

我们跟着 `scripts/soak_ha.py` 的真实混沌演练（`cluster-node-timeout 2000`、持续 `WAIT 1` 确认写入）走一遍完整切主链路：

```text
  t=0.00s        t≈2.00s            t≈2.50–3.20s          t≈3.29s              t≈3.38s
  ───────        ───────            ────────────          ───────              ───────
  n0 被 SIGKILL  n1 & n2: PFAIL     FAILOVER_AUTH_REQ     n1: make_master()    Shard 0 推送
  复制 TCP 断开  pfail+me >= 2 ──►  按复制 offset 投票    接管 0..16383 全槽   +switch-master
  PONG 中断      广播 FAIL <n0_id>  n1 胜出（票数 >= 2）  /readyz/master=200   Sentinel SDK 切流
```

1. **`t = 0.00 s` — 主节点骤死：** `n0` 瞬间被 `SIGKILL` 干掉。`n1` 和 `n2` 与 `n0` 的复制 TCP 连接立刻断开并开始重连，同时集群总线 gossip 循环不再收到 `n0` 的 `PONG`。
2. **`t ≈ 2.00 s` — `PFAIL` → `FAIL` 仲裁（`note_unreachable`，`src/cluster.rs:4705`）：** 一旦 `now - node.pong_recv > cluster_node_timeout`，存活的 `n1` 与 `n2` 各自把 `n0` 标为 `PFAIL` 并通过 gossip 互相通告。当 `pfail_reports + me >= 2`（两个存活投票者达成共识），`n0` 升级为 `FAIL` 并全网广播 `FAIL <n0_id>`。
3. **`t ≈ 2.50–3.20 s` — 按复制进度选举：** 存活从节点递增 `current_epoch`，携带自己的复制 offset 广播 `FAILOVER_AUTH_REQUEST`。每个投票者在同一 epoch 内只投一票，且只投给复制进度不落后于自己的候选者。在 `n1` 和 `n2` 的投票下，数据最新的从节点拿到 `votes >= 2` 胜出。
4. **`t ≈ 3.29 s` — 原子晋升与全网宣告：** 胜出者（`n1`）停掉旧同步线程、调用 `repl.make_master()`、将自身角色切为 `"master"`、接管 `0..16383` 全槽、往 `+switch-master` 队列压入事件，并广播 `FAILOVER_ANNOUNCE <n1_id> <epoch> 0-16383`。与此同时，`n1` 的 HTTP `/readyz/master` 从 `503` 翻成 `200`，所有存活节点上的 `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` 全部指向 `n1`。
5. **`t ≈ 3.38 s` — `+switch-master` Pub/Sub 推送：** Shard 0 上每 100 ms 运行一次的后台协程（`src/server.rs:2937`）排空 `hub.take_switch_master_events()`，向 `+switch-master` 频道发布 `mymaster <old_ip> <old_port> <new_ip> <new_port>`。订阅该频道的 Sentinel SDK 毫秒级切流，无需干等轮询周期。
6. **旧主复活自动降级回流（`rejoin = 0.16–0.53 s`）：** `n0` 重启（或网络恢复）后看到 `n1` 带着更高的 `config_epoch` 掌管着 `0..16383`，自动通过 `take_follow()` 降级为从节点追赶 `n1`，并把 `/readyz/replica` 翻为 `200`。

### 脑裂怎么办？少数派分区隔离（`update_cluster_state`）

`SIGKILL` 其实是最简单的故障形态；真正会让数据库悄悄丢数据的，是**网络分区把 `n0` 孤立却没杀掉它的进程**。如果 `n0` 在少数派分区里继续接收写入，而多数派那边已经选出 `n1` 当新主，两边数据就会彻底分叉；等网络恢复 `n0` 降级成从节点时，它在分区期间接收的写入会全部蒸发。

Rudis 严格执行少数派隔离规则（`src/cluster.rs:4746`）：只要持槽主节点发现 `reachable_voters < total_voters / 2 + 1`（1M+2R 下即 `1 < 2`），立刻置位 `cluster_down = true`。从那一刻起，`n0` 拒绝一切写命令返回 `-CLUSTERDOWN`，并把 `/readyz/master` 翻为 `503` 让 Kubernetes Service 和负载均衡立刻摘流。哪怕网络恢复，旧主还会维持 `rejoin_delay = node_timeout.clamp(500, 5000)` ms 的隔离窗口，确保通过 gossip 学到新主的更高 epoch 并干净降级后，才重新对外接流。

`scripts/soak_ha.py` 3 轮连续强杀实测输出如下：

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 为什么朴素槽迁移伤筋动骨——以及步进式 CoW 原子槽迁移（ASM）

在业务不停服的前提下把哈希槽从一个分片搬到另一个分片，是所有分布式数据库里最棘手的操作之一。

在经典 Redis Cluster 里，扩缩容靠 `CLUSTER SETSLOT MIGRATING`/`IMPORTING` 配合 `MIGRATE` **逐个 key 搬运**。这套老方案有三大顽疾：
1. **逐 key 往返与事件循环阻塞：** 每次 `MIGRATE` 都要序列化单个 key、同步发给目标端、等对方回 `OK` 再本地删除——遇到大 key 会直接卡死事件循环，百万级 key 动辄搬上几分钟。
2. **多 key 命令撕裂失败：** 当同一个槽里一半 key 还在节点 A、另一半已经搬到节点 B 时，任何同时访问两边 key 的多 key 命令（`MGET`、`MULTI/EXEC`、Lua）都会直接报错 `-TRYAGAIN`，直到整个槽搬完。
3. **`ASK` 重定向风暴：** 凡是已经搬走的 key，客户端都要在两个节点之间来回折腾 `-ASK` 重定向。

为了彻底解决这些痛点，**Redis 8.4 引入了原子槽迁移（Atomic Slot Migration，ASM）**（`CLUSTER MIGRATION IMPORT/CANCEL/STATUS`）：不再逐个 key 零敲碎打，而是把整段槽位当作一个原子单元迁移——源节点先发一份时间点快照，边导入边流式推送期间的增量写入，最后极短暂地暂停写入完成交接并一次性切换槽位归属，客户端永远不会看到“搬了一半的槽”。

### 不用 `fork()` 也能做到不卡顿

因为 Rudis 不用 `fork()`，我们的第一版 ASM 采用了一次性同步遍历待迁槽位所有 key 的方式。它在小数据单测里原子性 100% 没问题，但一跑真实压测——**10 万 × 1 KB key**——源节点 `PING` 直接被卡死 **2.4 秒**（约 5 秒/GB），在线扩缩容完全不可接受。

我们随即将 ASM 重构为复用第 3 篇的**步进式用户态写时复制快照引擎**（`AofImage`）：

```text
  源节点（N 个 Shard）                                    目标节点
  ──────────────────────                                  ────────────────
  1. 步进式 CoW 快照（每 shard ~1 ms 切片，
     与正常客户端请求穿插执行） ───────────────────────►  批量 RESTORE 流
     [64 MiB 背压上限，防止慢目标撑爆源节点 OOM]
  2. 写入尚未导出的 key：
     先导出旧值进快照 + 将新写按序追加进增量缓冲 ──────►  有序增量流
  3. 尾部极短写暂停 ───────────────────────────────────►  原子切换槽归属
                                                          （0 次多 key 撕裂！）
```

- **~1 ms 协作式步进：** 每个 shard 以约 1 ms 的小步长在正常客户端请求的间隙遍历待迁槽位，常规 `GET`/`SET`/`PING` 顺滑放行。
- **64 MiB 背压硬顶：** 快照流水线领先目标端已消费进度的在途缓冲绝不超过 **64 MiB**，即使目标端或网络很慢，也绝不会把源节点撑爆 OOM。
- **精准一次（Exact-Once）的实时写入：** 迁移期间若客户端改写尚未导出的 key，shard 先把该 key 的旧值吐进快照流，再把本次新写入按序送入目标同步缓冲。临近尾声、增量缓冲几乎排空时，Rudis 短暂暂停待迁槽位的写入、排干最后几个字节，并在所有 shard 上原子切换槽位归属。

在完全相同的 10 万 × 1 KB 迁移压测下，源节点最慢 `PING` 从 **2.4 秒骤降到 <0.5 秒**（甚至是在 debug 构建下！），期间并发 `INCR` 全部精准落地，零丢失、零重复。

---

## 真实 SDK 与 `kind` 实测抓出的 3 个生产 Bug

只靠单元测试测高可用永远会漏网——单测只能验证*你自己*写进去的假设。下面三个货真价实的生产 Bug，全是在真实外部 SDK、掉电持久性审计与 Kubernetes 实机集群里浮出水面的：

### Bug 1：`redis-py 8.1` RESP3 Sentinel 崩溃（`a0dc8f8`）

Rudis 在服务端内建了 Redis Sentinel 发现命令（`SENTINEL MASTERS`、`SENTINEL REPLICAS`、`SENTINEL GET-MASTER-ADDR-BY-NAME`），让现有 Sentinel 客户端无需部署独立 Sentinel 进程即可开箱即用。

然而首次跑 7-SDK 兼容矩阵的 Sentinel 场景时，`redis-py 8.1` 当场抛出 `AttributeError: 'list' object has no attribute 'items'`。排查原因：与老版本 RESP2 客户端不同，`redis-py 8` 默认协商 **RESP3**（`HELLO 3`），要求每条 Sentinel 元数据记录返回 RESP3 `%N` map；而我们原先的处理函数无论连接协商了什么协议版本，都一律吐 RESP2 `*2N` 扁平数组。

在 `write_kv_map` 里检查 `CURRENT_CLIENT_RESP3`——RESP3 连接吐 `%N` map、RESP2 连接吐 `*2N` 数组——只花了 6 行代码。修复后，`redis-py 8.1` 以及全部 7 个 SDK 的 13 项兼容场景全线绿灯。

### Bug 2：`nodes.conf` 掉电 0 字节截断风险（`src/cluster.rs:997`）

无论 Redis Cluster 还是 Rudis HA，`nodes.conf` 都保存着节点最关键的持久化集群身份：`currentEpoch`、`configEpoch`、节点 ID、主从关系和持槽位图。如果重启丢了 `nodes.conf`，节点会带着 epoch 0 和空白拓扑重新入群，极易引发集群混乱。

上线前的持久性审计中，我们发现 `nodes.conf` 的落盘逻辑只是 `std::fs::write(&tmp)` 后立刻 `std::fs::rename(&tmp, &path)`——既没有对临时文件调用 `file.sync_all()`，也没有对父目录做 `fsync`。在开启延迟分配的 `ext4`/`xfs` 文件系统上，如果 `rename` 之后瞬间掉电，目录项可能先于数据块落盘，导致重启后磁盘上只剩一个 **0 字节的 `nodes.conf`**。

我们将其替换为与 `aof.rs` 一致的崩溃安全落盘流：写临时文件 → `file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`。至此，集群拓扑状态获得了与 RDB / AOF 完全同等级别的掉电一致性保障。

### Bug 3：Docker `-p 9121:9121` 健康探针被拒（`8fa36c5`）

Rudis 在 `9121` 端口提供 `/healthz`、`/readyz`、`/readyz/master` 与 Prometheus `/metrics`，供 Docker 和 Kubernetes 探活并把客户端流量精准路由到当前主节点。

但 `.github/workflows/release.yml` 首次跑通实机 `docker run -p 6379:6379 -p 9121:9121` 冒烟测试（`smoke-e2e`）时，`curl http://127.0.0.1:9121/healthz` 直接报 `exit 56`（Connection reset by peer）。原来 `Dockerfile:67` 的默认 `CMD` 写了 `--metrics-bind 127.0.0.1` 而非 `0.0.0.0`，导致容器内的 HTTP 监听器把所有宿主机端口转发进来的探测连接统统拒之门外！

将 `Dockerfile:67` 的默认 `--metrics-bind` 从 `127.0.0.1` 改为 `0.0.0.0` 后，问题迎刃而解。实机 `docker run` 探针校验与 3-Pod `kind` Kubernetes `mode=ha` `kubectl delete pod --grace-period=0 --force` 强杀主 Pod 自动切主冒烟测试，在任何一个外部用户拉取 `v0.1.0` 镜像之前全部一次绿灯通过。

---

## 小结

高可用并不一定意味着多养一套 Sentinel 集群。通过“少于 3 主时开放从节点投票 + 原生兼容 RESP2/RESP3 的 Sentinel 发现 API + 角色感知 `/readyz/master` HTTP 探针”，3 个 Rudis 节点就能在零额外进程下跑出 ~3.4 s 自动切主与零 `WAIT 1` 丢写。而当业务真正需要横向扩展到多分片集群时，复用我们的步进式用户态 CoW 快照引擎，还能在零 `fork()` 的前提下让 Redis 8.4 原子槽迁移顺滑无阻塞。

下一篇[第 5 篇](05-nvme-tiering-and-ai-workloads.md)我们走出纯内存边界：聊聊 DRAM 与 NVMe SSD 的成本与物理特性，看 Rudis 如何用 `io_uring` + 4 KiB `SmallBins` + 双水位防抖动把冷数据无缝下沉到 NVMe，如何以 5.26 GB/s 承载 1–4 MiB vLLM KV-Cache，以及 RediSearch BM25 和多 shard HNSW 向量检索如何做到 0.71 ms p50 语义缓存。

---

# 第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

过去十几年里，Redis 的典型负载高度可预测：几百万个几十字节的小 key（用户会话、限流计数器、排行榜），稳稳放进 DRAM。但现代 AI 推理基础设施彻底颠覆了这个假设——跑 **vLLM + LMCache** 的推理集群会产生海量 **1–4 MiB 的 KV-Cache 张量块**，迅速打爆 GPU 显存和主机内存；而 Agent 与大模型网关则需要**亚毫秒级向量相似度检索**配合元数据预过滤，把语义相同的 prompt 拦在昂贵的模型推理之前。

Rudis 没有让团队去拼凑三套独立系统（缓存 + NVMe 溢出库 + 向量库），而是把 per-shard NVMe 分层存储和多 shard HNSW 向量检索直接做进了同一个 thread-per-core 引擎。本篇先从 DRAM 与 NVMe SSD 的成本和物理现实出发，打开 `src/tiering.rs` 看 Rudis 如何在不阻塞热内存请求、不产生 4 KiB 写放大、不触发内存抖动的前提下，通过 `io_uring` 把冷数据无缝下沉到 NVMe；接着拆解 16 核无锁全局 `maxmemory` 记账与 vLLM KV-Cache 实测表现；然后从零讲清楚 RediSearch（倒排索引 + BM25）与 HNSW 向量图 + 向量量化的核心概念，再落回 `src/search.rs` 的多 shard 实现；最后分享 `v0.1.0` 前后封堵的三个多租户 OOM 与安全加固案例。

---

## 为什么纯内存扛不住——以及为什么 OS Swap 行不通

看看现代云主机或物理机的硬件经济学：**每 GB DRAM 的成本大约是企业级 NVMe SSD 的 10–20 倍**，且单机内存插槽容量上限很低；与此同时，一块 Gen4/Gen5 NVMe SSD 就能提供 **5–14 GB/s** 的吞吐与数十万随机 IOPS、微秒级延迟。对于典型的“热工作集 + 庞大冷长尾”场景（用户会话、特征库、LLM 前缀 KV-Cache），把所有冷数据死死钉在 DRAM 里纯粹是在烧钱。

那为什么不直接靠 Linux Swap 把冷内存换到 NVMe 上呢？因为 **OS Swap 对内存数据库来说是灾难性的**：
1. **缺页中断卡死整条工作线程：** 一旦线程访问到被换出的内存页，整个 OS 线程都会同步阻塞在内核里等 SSD 读盘。在 thread-per-core 架构下，卡死一条工作线程就意味着把复用到该核心上的**成千上万条热内存连接**全部连坐拖死！
2. **Page Cache 变相双倍占内存：** 如果你用普通的缓冲文件 I/O（而非 `O_DIRECT`）把冷值写到磁盘，Linux 内核会把这些“冷”文件块重新缓存在 OS page cache 里——冷数据转了一圈又占回 DRAM，完全失去分层意义。

Rudis 给出的答案，是在 `src/tiering.rs` 里实现**应用层自主管控的异步 `io_uring` NVMe 分层存储**。

---

## Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开一份私有的 NVMe 数据文件并运行独立的 `TierManager`——从网络、内存一直到 NVMe 队列，全程 shared-nothing，零共享磁盘锁。

```text
  Shard 工作线程（单核，独占 1 个 io_uring 环）
  ──────────────────────────────────────────────────────────────────────────
  热 Key GET ──► RudisFlatTable（内存）──► CompactStr ──► 立即返回
                                                         （绝不等待 NVMe！）

  冷 Key GET ──► RudisFlatTable（内存）──► TieredPointer（文件偏移 + 长度）
                        │
                        ▼（非阻塞 io_uring SQE，O_DIRECT）
                  私有 NVMe 文件：
                    ├── SmallBins（4 KiB 打包页，<= 2 KiB 小值，带 "TIER" 头）
                    └── 直接 Extent（多页对齐，> 2 KiB / 1–4 MiB KV-Cache 块）
                        │
                        ▼（io_uring CQE 返回；期间同核其他连接零停顿）
                  内存 < 80%？  ──► 提回内存 + 返回客户端
                  内存 >= 80%？ ──► streaming_reads：直出 socket（不提回内存！）
```

### 用 `SmallBins` 消灭 4 KiB 写放大

高性能 NVMe 分层必须走 **`O_DIRECT` I/O**，绕过 OS page cache，避免冷数据在内核页缓存里变相再占一遍内存。但 `O_DIRECT` 要求每次读写严格按 `PAGE_SIZE = 4096` 字节对齐：如果把一个 400 字节的冷 value 单独写进 4 KiB 磁盘块，90% 的 SSD 容量和写入带宽就白白浪费了。

Rudis 以 `SMALL_VALUE_LIMIT = 2048`（`src/tiering.rs:20`）一刀切分：
- **小冷值（`<= 2 KiB`）：** 打包进 4 KiB **`SmallBins`** 页（带 4 字节 `TIER` magic header）批量刷盘，保住 SSD 空间利用率并摊薄 IOPS；
- **大冷值（`> 2 KiB`，如 1–4 MiB KV-Cache 块）：** 直接按多页对齐 extent 写入，零额外打包拷贝。

Value 下沉到 NVMe 后，key 本身依然留在内存 `RudisFlatTable` 里，16 字节 `RudisValue` 从 `CompactStr` 切换为紧凑的 `TieredPointer`（文件偏移 + 字节长度）。正因 key 留在内存里，元数据命令（`EXISTS`、`TTL`、`EXPIRE`、`SCAN`）全程都是纯内存操作；只有真正读值（`GET`）时才向本 shard 的 `io_uring` 环提交异步 `O_DIRECT` 读盘请求，期间当前核心照常高速处理同核所有其他连接的热内存请求，绝不阻塞。`DEL`/`UNLINK` 会标记死块交由后台 GC 回收，`BGSAVE` 则透明回源拉取冷值写出标准 RDB，保证备份 100% 可移植。

### 双水位防抖动：彻底杜绝“读一个挤一个”的磁盘风暴

朴素分层存储最怕**晋升抖动（promotion thrashing）**。假设 `maxmemory` 为 64 GiB、当前内存已经吃到 99%。此时客户端读了一个 NVMe 上的冷 key，服务端把它提回内存，瞬间把内存顶破 100%，迫使*另一个* key 立刻被挤回 NVMe——每一次读都演变成一读一写的写放大风暴，迅速磨穿 SSD 寿命并拖垮吞吐。

Rudis 用两条独立水位线（`src/tiering.rs:47-48`）彻底化解：
1. **`offload_threshold_pct`（默认 `60%`）：** 内存越过 `maxmemory` 的 60% 时，后台温和启动冷降，提前把冷 value 写到 NVMe 并释放 RAM，不等到顶满内存才手忙脚乱。
2. **`upload_threshold_pct`（默认 `80%`）：** 一旦内存超过 `maxmemory` 的 80%，冷 `GET` 自动切为**流式冷读（`streaming_reads`）**——直接从 NVMe 读出并流式发进客户端 socket，**不再提回内存**！热工作集纹丝不动，冷扫描既不会冲垮内存，也不会把 SSD 写爆。

### 16 核无锁全局 `maxmemory` 记账（`CachePadded<ShardRealMem>`）

Shared-nothing 下 `maxmemory` 是*全局*上限，但每次 `SET` 显然不可能发 7–15 次跨核 RPC 去汇总内存。更微妙的是：入口 Core 0 分配的 `Bytes` 往往在归属 Core 5 释放，单个 shard 的净分配值甚至可能是**负数**！

Rudis 的解法是一张每 shard 独占一条 64 字节 cache line（零伪共享）的原子记账数组（`src/tiering.rs:61-94`）：

```rust
pub struct ShardRealMem {
    /// 本 shard 线程累计分配减去释放的字节数（allocator::thread_net_bytes）。
    /// 当入口线程分配的内存被本线程释放时，该值可以为负！
    pub net: AtomicI64,
    /// 本 shard 哈希表内已分配但可立即复用的空洞/冗余字节；扣除后
    /// 驱逐 key 立刻腾出额度，不必干等 jemalloc 异步衰减归还。
    pub slack: AtomicI64,
}
```

各 shard 在写批次和 cron tick 后只更新自己的槽位；任意 shard 把 `N` 条 cache line 的 `net - slack` 求和，加上每 100 ms 与 jemalloc 全局 `stats.allocated` 校准一次的 `unattributed`，再扣除 `aof_buffer_bytes`（对齐 Redis，AOF 缓冲不触发驱逐），即可拿到 **O(1)、无锁、不漂移** 的全局真实内存视图——且驱逐或冷降一个 key 立刻腾出额度，不必等 jemalloc 把脏页还给操作系统。

---

## vLLM / LMCache KV-Cache 卸载实战

在大模型推理中，为长 prompt 计算 Key-Value（KV）注意力张量（即 prefill 阶段）极其耗费算力。**LMCache** 通过标准 Redis `SET`/`GET` 卸载前缀 KV-Cache 块（通常每块 **1–4 MiB**），让多台 vLLM 推理机跨请求复用预填充状态，免去重复计算。

Rudis 的两项特性正好切中要害：
1. **大值零拷贝（`CompactStr::Shared(Box<Bytes>)`）：** `>= SHARE_MIN` 的大块采用引用计数而非深拷贝，`GET`、`BGSAVE` 和主从复制路径上彻底消灭数 MB 的 `memcpy` 抖动；
2. **多核带宽扩展：** 4 MiB `SET` 实测达 **5.26 GB/s**，反超 Valkey 的 **5.03 GB/s（1.05×）**。即便只用零依赖单进程 Python 压测脚本（`examples/lmcache_bench/kv_cache_bench.py`，8 线程、1 MiB 块），依然跑出 **SET 2.77 GB/s（p50 = 1.80 ms）** 与 **GET 2.31 GB/s（p50 = 2.39 ms）**。

完整的 L2（内存）+ L3（NVMe）容量规划、K8s HA 与 `SIGHUP` TLS 无中断证书轮换（`3631ea2`）见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

---

## 全文检索、HNSW 向量图与语义缓存（`src/search.rs`）

在拆解 Rudis 如何在 shared-nothing 多 shard 上运行检索之前，先用最直观的方式把 `src/search.rs` 里的两套检索引擎——**RediSearch 全文检索**和 **HNSW 向量检索**——以及现代向量库的**量化压缩**原理讲透。

### 1. RediSearch：倒排索引与 BM25
假设你在 Redis Hash 或 JSON 里存了一百万条商品描述或 Agent 文档，每次查询都全表扫描做子串匹配是 O(N)，根本跑不动。

全文检索靠**倒排索引（Inverted Index）**破局：写文档时就先分词，维护一张从 `词项 -> 有序 DocId 倒排链（posting list）`（附带词频和字段权重）的映射表。查同时包含 `"rust"` 和 `"uring"` 的文档，就变成了两条有序倒排链的高速求交。

为了给命中的文档按相关性打分，搜索引擎普遍采用 **BM25** 算法，融合了三个符合直觉的因子：
- **词频饱和（TF Saturation）：** 文档里出现 5 次 `"uring"` 比出现 1 次更相关，但出现 500 次绝不该比出现 5 次高 100 倍——BM25 会让高频词的边际收益迅速趋平；
- **逆文档频率（IDF）：** 越稀有的词（如 `"memfd_create"`）权重越高，高频虚词（如 `"the"`）权重越低；
- **文档长度归一化：** 在 20 字标题里命中关键词，权重高于在一万字长文里顺带提到一次。

元数据字段（`TAG` 用于精确枚举过滤如 `@model:{gpt4o}`，`NUMERIC` 用于范围过滤如 `@timestamp:[1700000000 +inf]`）则会维护紧凑的索引集合，在打分前先把候选集迅速收窄。

### 2. HNSW 向量图与向量量化
关键词检索遇到“同义不同词”（比如 *"重置密码"* 与 *"忘记登录口令"*）就会失灵。现代 AI 流水线把文本编码成高维**语义向量（Embedding）**（例如 64 到 1,536 维浮点数），语义越接近，向量在空间里的几何距离越近（`COSINE` 余弦、`L2` 欧氏距离或 `IP` 内积）。

如果暴力遍历所有向量算精确最近邻（KNN），复杂度是 $O(N \cdot d)$——一千条向量轻松搞定，一千万条向量就彻底超时。**HNSW（Hierarchical Navigable Small World，分层可导航小世界图）**通过构建多层邻近图，像高维空间里的**跳表 / 高速公路网**一样解决这个问题：
- **高层图**是稀疏的长途高速：查询从顶层出发，几大步贪心跳跃就直抵目标所在的大致区域；
- **底层图（Layer 0）**包含所有向量和稠密的局部连接：落到第 0 层后做有界束搜索（beam search），只需约 $O(\log N)$ 次距离计算就能找出 Top-K 近似最近邻；
- 三个核心旋钮平衡速度、召回率与内存：**`M`**（每个节点最大邻居数，默认 `16`）、**`EF_CONSTRUCTION`**（建图时的搜索宽度，默认 `200`）以及 **`EF_RUNTIME`**（查询时的搜索宽度，默认 `10`）。

**为什么量化对向量内存至关重要：** 一条 1,536 维的 `FLOAT32` 向量，光原始数据就占 $1536 \times 4 = 6,144$ 字节（6 KiB），还不算图连接开销——1,000 万条向量仅原始浮点就要吃掉约 60 GiB 内存。向量引擎通常借助**量化（Quantization）**大幅瘦身：
- **半精度（`FLOAT16` / `BFLOAT16`）：** 每维 2 字节（**省 2× 内存**），对现代神经网络 embedding 几乎无损；
- **标量量化（`SQ8` / `INT8` / `UINT8`）：** 把每个浮点映射到 8 位整数（**省 4× 内存**），召回率损失极小；
- **乘积量化（`PQ`）与二值量化（`BQ`）：** `PQ` 把向量切分成子段映射到码本中心（省 8×–32× 内存），`BQ` 甚至把每维压缩成 1 个符号位（省 32× 内存），以一定召回率换取极限压缩（常配合精排使用）。

### 3. Rudis 的多 Shard HNSW 与混合检索实现（`src/search.rs`）

开启 `--enable-experimental-commands yes` 后，Rudis 内建 `FT.CREATE`、`FT.SEARCH`、完整的 `TEXT`（BM25）/`NUMERIC`/`TAG` 索引、HNSW 向量索引（`COSINE`/`L2`/`IP`，原生支持 **`FLOAT32`、`FLOAT64`、`FLOAT16`、`BFLOAT16`、`INT8`、`UINT8`** 向量元素类型）、`TAG` 预过滤以及 BM25 + KNN **倒数排名融合（`RRF`）**混合排序。

延续 shared-nothing 设计，**每个 shard 只为本地 key 维护自己的 HNSW 图与倒排索引**（`Hash`/`JSON`），`HSET` 写入建索引全程在本核无锁完成——零全局索引锁！

```text
  客户端 ──► FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]"
                    │
                    ▼ 协调 Shard（并行扇出）
        ┌───────────┼───────────┬───────────┐
        ▼           ▼           ▼           ▼
    [Shard 0]   [Shard 1]   [Shard 2]   [Shard 3]
    TAG 预过滤  TAG 预过滤  TAG 预过滤  TAG 预过滤
    + 本地      + 本地      + 本地      + 本地
    HNSW KNN    HNSW KNN    HNSW KNN    HNSW KNN
        │           │           │           │
        └───────────┴─────┬─────┴───────────┘
                          ▼
               归并各 Shard Top-K 堆 ──► 返回结果（p50 = 0.71 ms）
```

收到如下带过滤条件的语义检索请求时：

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

协调 shard 并行扇出到全部 shard，各核先执行 `TAG` 预过滤再在本地图上跑 HNSW，最后由协调 shard 归并各核 Top-K 堆。运行零依赖示例 `examples/semantic_cache/semantic_cache.py`（503 条 64 维向量、4 shard）端到端延迟低至 **p50 = 0.71 ms、p99 = 1.77 ms**。

---

## 多租户防 OOM 与 Lua 沙箱加固

当同一套集群同时承载多个业务线的缓存、KV-Cache 卸载与向量检索时，异常或恶意客户端输入就成了头号稳定性威胁。在 `v0.1.0` 发布前后，生产安全审计与 Fuzzing 陆续封堵了三个高危多租户风险点：

### Bug 1：全局 `SCRIPT_CACHE` 无界膨胀（`74ff0d9`）

Rudis 按 SHA-1 在进程级 `SCRIPT_CACHE` 中缓存 `EVAL` 脚本源码，避免后续 `EVALSHA` 重复传输。但在真实业务里，开发偶尔会把动态用户 ID 或时间戳直接拼进 `EVAL` 源码（而不是走 `ARGV` 传参），结果源源不断生成上百万个不同 SHA-1，导致 `SCRIPT_CACHE` 无限膨胀直至触发 OOM。

为 `SCRIPT_CACHE` 加上 **10,000 条 / 64 MiB** 的 FIFO 硬上限后，异常动态 `EVAL` 流量被死死锁在 64 MiB 以内，热点 `EVALSHA` 脚本依然常驻缓存。

### Bug 2：Lua 暴走分配与沙箱逃逸缺口（`src/scripting.rs`）

`EVAL` 和 `FCALL` 通过 `mlua` 内嵌 Lua 5.4；早期代码用 `Lua::new()`（`StdLib::ALL_SAFE`）建 VM，只手动清掉了 `dofile`、`loadfile`、`print` 和 `os.*`（保留 `os.clock`）。安全审计发现了两处致命隐患：
1. 仅靠 `lua-time-limit` 挡不住在 200 ms 超时触发前就狂拼几 GB 字符串的脚本；
2. `mlua` 的 `StdLib::ALL_SAFE` 仍暴露了 `io`（`io.open`/`io.popen`）、`package`（`package.loadlib`/`require`）以及接受二进制字节码的原生 `load()`（预编译 Lua 5.4 字节码可能绕过 VM 安全不变量）。

我们改为通过 `new_sandboxed_lua()` 调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)`，从根源上**不加载** `IO`、`PACKAGE`、`DEBUG` 到 C Lua 状态机；包装 `load` 强制纯文本 `"t"` 模式拦截字节码；并加上 **256 MiB** 硬堆上限 `set_memory_limit`。如今失控脚本只会返回干净的 Lua OOM 报错而不会触发内核 OOM Killer；`test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 也端到端验证了 `EVAL` 与 `FCALL` 均彻底封堵 `io`、`package`、`require`、`debug`、`os.execute`、二进制 `load` 及 `_G` 篡改。

### Bug 3：Fuzzing 抓出的 `FT.SEARCH KNN 9223372036854775807` OOM（`e2e_commands.rs`）

`FT.SEARCH` 解析 `[KNN <K> @vec $param]` 后会按 `K` 预分配 Top-K 结果堆。Fuzzing 一上来就构造出 `KNN 9223372036854775807`（`i64::MAX`），直接触发超大堆分配崩溃。我们在解析期、任何内存分配发生前对 `K` 施加严格上限，确保恶意或畸形 `KNN` 查询在入口即返回标准 RESP 错误，零多余内存分配。

---

## 小结

Shared-nothing 并不止步于内存。把同样的每核隔离向下贯通到 `io_uring` NVMe 文件（配合 `SmallBins`、60%/80% 双水位和 cache-line 隔离全局记账），向上延伸到多 shard 倒排索引与 HNSW 向量图，让同一套 Rudis 集群能同时承接传统缓存、1–4 MiB vLLM KV-Cache 卸载与亚毫秒语义缓存。

下一篇[第 6 篇](06-testing-and-engineering-discipline.md)我们揭开守护这一切正确性的 5 层测试金字塔：89 套官方 Redis TCL、7 大 SDK、24/7 混沌 Soak、16 分钟并行 CI，以及 6 分钟原生多架构发版。

---

# 第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

任何内存数据库都能截出一张漂亮的 5 秒 `memtier_benchmark` 柱状图——起几个线程、塞进一张哈希表、给 `SET` 回个 `OK`、给 `GET` 回段缓冲区，跑分看起来就会很亮眼。数据库工程真正难的地方，是在凌晨三点赢得信任：证明一次 `kill -9` 不会丢掉任何已确认写入、原子槽迁移之后从节点不会悄悄漂移、恶意畸形 RESP 报文不会打崩 shard，以及一次日常重构不会悄悄让 `GET` 延迟回退 8%。

这一篇我们从根上讲清楚：**为什么测试一个基于 `io_uring`、thread-per-core 架构的 Redis 兼容数据库格外棘手**；我们如何搭建**5 层验证金字塔**去拦截每一类 Bug；一次提交如何走过 `staging` → `ci_nightly.sh` → `main` 的晋升流水线；我们怎么用 Linux 网络与 PID 命名空间把本地全量 CI 从 **85 分钟压到 ~16–20 分钟**；以及如何把 GitHub Actions 从 QEMU 模拟切到原生 ARM64 runner，把包含实机 `docker run` 和 `kind` K8s 切主冒烟的多架构发版从 **87 分钟压到 6 分钟**。

---

## 为什么测试 `io_uring` Thread-per-Core 数据库格外难？

传统单线程 Redis 在测试上有一个天然红利：**确定性**。每条命令都在同一条事件循环里按到达顺序完整执行完毕。但一旦转向无共享、thread-per-core 且跑在 Linux `io_uring` 之上的引擎，就会冒出四类普通单元测试根本抓不到的 Bug：

1. **线级协议与客户端 SDK 边缘情况。** Redis 兼容远远不止实现 `GET` 和 `SET`。生产客户端同时使用 RESP2 与 RESP3、以任意组合做 pipeline 批处理、默认协商 `HELLO 3`、严格解析错误前缀，并对 `SENTINEL`、`CLUSTER`、Lua 和 ACL 有大量隐含约定。一个能通过自写 Rust 测试客户端的微小编码差异，可能让 `redis-py 8` 在第一次建连时直接崩溃。
2. **跨 shard 并发与时序竞态。** 在 Rudis 中，key 按哈希分散在各个物理核上，多 key 命令和集群槽迁移在无全局锁的情况下通过 shard mailbox 互相通信。在高强度 pipeline 或并行负载下，细微竞态就会暴露出来——比如 1 ms 截止时间舍入偏差，或者本地快路径与跨核批处理之间的顺序边界。
3. **崩溃恢复与主从复制持久性。** 由于 Rudis 不使用 `fork()`，RDB 快照、AOF 重写、`PSYNC2` 全量同步以及原子槽迁移（ASM）全靠进程内状态机与确定性写命令重编码来保证一致性。这里的 Bug 几乎不会在单节点功能测试里报错，只会在写到一半强杀主节点、从 AOF 重启恢复，或几小时后比对主从 `DEBUG DIGEST` 时才现形。
4. **静默的性能回退。** 在每秒数百万次操作的量级下，性能 Bug 对功能测试完全不可见。热路径上无意间多出的一次堆分配、一次 `Vec` 扩容拷贝，或一把多余的锁，不会触发任何断言失败，却足以悄悄吃掉 5%–10% 的吞吐。

没有任何单一测试层能同时抓住这四类问题：单测抓不到线级协议细节，协议测试抓不到长时运行竞态，混沌压测抓不到 6% 的 CPU 回退。因此 Rudis 没有押注某一个巨型测试套，而是叠了**五层互补防线**。

---

## 5 层验证金字塔

| 层级 | 运行内容 | 实际拦截过的真实 Bug |
|---|---|---|
| **1. Rust 单测、E2E 与 Miri** | 811 个单测 + `io_uring`/`epoll` 双驱动跨线程与 E2E + `compact.rs`/`smallhash.rs` Miri 检查 | `unsafe` 未定义行为、`io_uring` 与 `epoll` 行为差异、分配器/生命周期回归 |
| **2. 89 套未修改 Redis/Valkey TCL** | 全数据类型、Lua、Function、ACL、驱逐、`WAITAOF`、RDB/AOF、`PSYNC2`、Cluster 切主、ASM（`scripts/ci_local.sh`） | 3.5 MiB `slowlog` 泄漏（`unit/lazyfree`）、`SELECTDB` 串进 ASM 流、1 ms 截止时间舍入偏差 |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` × 13 场景 | `redis-py 8` RESP3 `%N` Sentinel map 崩溃、`slave_for` `READONLY` 语义 |
| **4. 24/7 混沌 Soak 与 Fuzzing** | 6 节点集群混沌（`soak_cluster.py`）+ 1M+2R HA 混沌（`soak_ha.py`）+ 全协议解析器 Fuzzing（`RESP`、`RESTORE`、RDB/AOF、集群总线） | 切主竞态、`KNN 2^63` OOM 解析漏洞、主从 `DEBUG DIGEST` 一致性校验 |
| **5. 自动化 `memtier` A/B 门禁** | `scripts/check_perf_regression.py` 每次晋升前与 `origin/main` 交错对比 | 无意引入的热路径堆分配、锁竞争、`Vec` 倍增退化 |

下面逐层展开每一层到底在测什么，以及它为什么不可或缺。

### 第 1 层：Rust 单测、双 I/O 驱动 E2E 与 Miri

金字塔底座是快速且确定性的 Rust 测试：**811 个单元测试**覆盖数据结构、RESP 解析、AOF 编码、集群状态机和存储引擎细节，再配合跨线程与 TCP 端到端集成测试（`e2e_commands`、`e2e_cluster`、`e2e_replication`、`e2e_persistence`、`e2e_memory`）。

这一层有两个容易被忽略、但极其关键的细节：

- **`io_uring` 与 `epoll` 双驱动覆盖。** Rudis 在现代 Linux 内核上走 Monoio 的 `io_uring` 后端，在旧内核或受限容器里则回退到传统 `epoll` 驱动。每次全量 CI 都会在 `io_uring` 上跑 release 版 E2E，同时在 `epoll` 上跑 debug/覆盖率版 E2E。完成式 I/O（`io_uring`）与就绪式 I/O（`epoll`）在缓冲区所有权、任务取消和边界唤醒上的语义存在微妙差异，双驱动全测可以把驱动专属 Bug 拦在发版之前。
- **针对手写 `unsafe` 内存布局跑 Miri。** 第 2 篇讲过，为了把内存开销压到 Valkey 以下，Rudis 对 key 和小哈希做了极致的紧凑打包。凡是改动 `src/compact.rs` 或 `src/smallhash.rs`，都会通过 `scripts/miri_compact.sh` 和 `scripts/miri_smallhash.sh` 在 Rust Miri 解释器下严格校验指针来源（provenance）、对齐和别名规则——把那些在 x86_64 常规测试里蒙混过关、一开 LTO 或换 ARM64 就炸掉的未定义行为彻底清零。

### 第 2 层：89 套未修改 Redis/Valkey TCL 套件（与 `scripts/tcl_skips/` 纪律）

自己写兼容性测试有一个天然盲区：你往往只会测自己记得实现过的边界情况。检验一个 Redis 兼容数据库是否真正过硬的试金石，是直接跑上游 Redis/Valkey **原汁原味**的 TCL 套件——全部 **89 套未修改用例**，覆盖全数据类型、Lua 脚本、Functions、ACL、驱逐策略、`WAITAOF`、RDB/AOF 恢复、`PSYNC2` 复制、Cluster 切主与原子槽迁移（ASM）。

这套用例屡次揪出了我们自测没抓到的深层问题：
- `unit/lazyfree` 暴露出的 **单条 3.5 MiB `slowlog` 内存泄漏**（详见第 2 篇）；
- **`SELECTDB` 意外混入 ASM 迁移流**，导致槽导入数据错位；
- 只有在多套测试并发争抢 CPU 时才会现形的 **1 ms 截止时间舍入偏差**。

借用官方 TCL 套件，前提是**绝不对失败作弊**。Rudis 严格执行 **`scripts/tcl_skips/` 纪律**：每一条跳过的 TCL 用例都必须登记在 `scripts/tcl_skips/` 中，并在条目正上方用注释写明**架构原因**——例如强杀 `fork()` 出来的 `BGSAVE` 子进程（Rudis 无 `fork()`），或者测试未发布的 Redis 类型（`ARSET`）。凡是因为 Rudis 自身行为不对而挂掉的用例，绝不允许跳过，必须修到绿。

### 第 3 层：真实客户端抓出 TCL 测不到的线级 Bug（7 大 SDK 矩阵）

官方 TCL 套件非常宝贵，但它有一个硬伤：它通过 Redis 自带的 TCL 客户端走 RESP2。而生产环境里的应用用的是各语言主流 SDK，它们默认协商 RESP3、积极复用连接池、缓存集群拓扑，并维护自己的 Sentinel 发现状态机。

为了补齐这块拼图，我们维护了 `scripts/client_compat/run.py`，用 **13 个端到端场景**持续验证四大生态的 **7 款主流 SDK**：

- **Python：** `redis-py 8.1`
- **Go：** `go-redis v9.23`
- **Node.js：** `ioredis 5.6`、`node-redis 5.5`
- **Java：** `jedis 5.2`、`lettuce 6.5`
- **Valkey 官方 Rust 内核客户端：** `valkey-glide 1.3`

这套矩阵上线当天就值回了票价。刚把内建 Sentinel HA 场景加进去，`redis-py 8.1` 就当场报错：它默认协商 RESP3，期待 `SENTINEL` 发现接口返回 RESP3 `%N` map，而不是 RESP2 `*2N` 扁平数组；同时还暴露了 `slave_for` 下 `READONLY` 的微妙约定。修掉 RESP3 map 编码只花了 6 行 Rust 代码，却替所有未来 Python 用户提前排掉了第一天就会踩的雷。

### 第 4 层：对抗性解析器 Fuzzing 与 24/7 持续混沌 Soak

功能测试验证的是“按剧本走”时的正确性，而第 4 层验证的是**输入充满恶意、节点随时暴毙、集群连跑数小时**时系统会不会崩。

- **对抗性解析器 Fuzzing（`scripts/run_fuzz_tests.sh`）：** 运行 `cargo test --test test_fuzz_parsers`，用成千上万条变异报文、截断帧和极端长度值持续轰炸 `RESP`（RESP2/RESP3）、`RESTORE`、RDB/AOF、JSONPath、RediSearch 查询以及集群总线解析器。核心红线只有一条：**零 panic、零 OOM 崩溃**。正是这一层抓出了经典的 `KNN 2^63` 向量查询解析漏洞——恶意输入试图在边界校验之前预分配天文数字的内存。
- **1M+2R HA 混沌压测（`scripts/soak_ha.py`）：** 在 3 节点内建 Sentinel HA 拓扑上持续施加读流量和 `WAIT 1` 写流量，周期性强杀主节点，校验自动选主、`/readyz/master` 就绪切换以及已确认写入零丢失。
- **24/7 持续 6 节点集群 Soak（`scripts/soak_continuous.sh` + `scripts/soak_cluster.py`）：** Rudis 不是只在发版前临时跑一次长稳压测，而是在后台常驻一个紧跟 `origin/main` 的持续 Soak 守护进程。每 **6 小时一个周期**，`soak_continuous.sh` 拉取最新 `origin/main`，在独立的 detached git worktree 里编译，然后拉起 6 节点集群，在持续 `memtier` 流量下叠加周期性故障注入：
  - 为了让 Soak 与本地 CI、性能测试互不干扰，它固定绑定在专用物理核 **24–31（CCX 3）** 上，本地 CI 和 perf A/B 会显式避开这组核。
  - 每个 6 小时周期结束后，脚本自动解析 `report.md` 输出判定结果：检查零异常（`Anomalies == None`）、**计数器增量零丢失**、大 value 校验和零失配、所有主从节点 **`DEBUG DIGEST` 完全一致**、最后 1 小时探针 p99 延迟，以及预热后的 `used_memory` 增长斜率（MB/h）——专门捕捉 10 分钟测试永远看不出来的慢性内存泄漏。

### 第 5 层：自动化 `memtier` A/B 性能门禁（`--perf-ab`）

性能回退在 CI 里极难卡死，因为绝对吞吐会随内核版本、CPU 睿频温度和宿主机后台噪声波动。拿今天编译的结果去对比上个月存下来的静态 JSON 基准，要么天天误报，要么阈值放宽到连 10% 的真回退都放过去了。

Rudis 用 `scripts/check_perf_regression.py`（通过 `scripts/ci_local.sh --perf-ab <base> <tip>` 调用）解决这个问题——在候选提交和 `origin/main` 之间跑**自动化交错 A/B 对比**：

1. **交替启动抵消宿主机漂移。** 两个版本都在干净的 worktree 中编译，并按交替顺序（先 A 后 B、再先 B 后 A）背靠背拉起；每次启动前等待宿主机空闲。任何温度或系统层面的漂移会同时落在两边，自动抵消。
2. **`--cpu` 模式压倒吞吐噪声。** 在共享开发机上，原始吞吐的变异系数（CV）动辄 10%–40%。开启 `--cpu` 模式后，门禁不再比吞吐，而是比服务端执行固定数量 `SET`/`GET` 请求所消耗的总 CPU 时间（`user + sys`）：每次启动取 3 轮最小值，连续跑 **6 到 24 轮交替对比**，直到轮次均值距离 **5% 回退红线**（`--max-cpu-increase-pct`）达到两个标准误以上。哪怕宿主机并不完全安静，这套方法也能稳定分辨出 **2%–3% 的真实回退**——在合入 `main` 之前就拦住无意引入的热路径堆分配、锁竞争或 `Vec` 倍增退化。
3. **宁可 `INCONCLUSIVE` 也不瞎猜。** 如果宿主机竞争过于剧烈导致方差超标（例如吞吐模式 CV > 8%），门禁会明确报 `INCONCLUSIVE` 并拒绝放行，绝不稀里糊涂给构建盖通过章。

---

## 一次提交如何进入 `main`：`staging → main` 自动晋升流水线

开发者从不直接推送 `origin/main`。每次改动都走一条分阶段自动化门禁：轻快的检查守住日常开发效率，重型全量验证与性能 A/B 在夜间异步把关，只有全绿才会推进 `main`：

```text
  开发者本地提交 Commit(s)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. 本地推送前门禁：scripts/ci_local.sh --pre-push                    │
  │    逐 commit 执行：cargo fmt、clippy（双 feature 集）、               │
  │                   811 个单测、编译所有测试目标（约 1 分钟/commit）    │
  └─────────────────────────────────────────────────────────────────────┘
         │  (exit 0)
         ▼
  git push origin staging
         │
         ├──────────────────────────────────────────────┐
         ▼                                              ▼
  ┌──────────────────────────────────────────┐   ┌────────────────────────────┐
  │ 2a. 夜间 Cron：scripts/ci_nightly.sh      │   │ 2b. GitHub Actions CI      │
  │                                          │   │     (.github/workflows/    │
  │  • 本地全量 CI（约 16–20 分钟）：          │   │      ci.yml) 同 SHA 运行   │
  │    统一编译一次 → 5 路并行流水线           │   └────────────────────────────┘
  │    （Linux 网络/PID 命名空间硬隔离）：      │                 │
  │     [1] release（io_uring 单测+E2E）     │                 │
  │     [2] coverage（debug epoll+llvm-cov） │                 │
  │     [3] tcl-core                         │                 │
  │     [4] tcl-repl                         │                 │
  │     [5] tcl-persist-cluster              │                 │
  │  • 性能 A/B 门禁（--perf-ab vs main）：   │                 │
  │    交错 memtier / CPU A/B 回归检测        │                 │
  └──────────────────────────────────────────┘                 │
         │  (100% 通过)                                        │ (completed success)
         └──────────────────────┬──────────────────────────────┘
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Fast-Forward 晋升：git push origin <sha>:main                     │
  │    （仅允许 fast-forward；若 main 非祖先则拒绝）                      │
  └─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 24/7 持续集群 Soak：scripts/soak_continuous.sh                    │
  │    在 CCX 3 上连续跑 6 小时一轮的 6 节点 soak_cluster.py              │
  └─────────────────────────────────────────────────────────────────────┘
```

一旦某次提交在 `ci_nightly.sh` 中失败，脚本会把失败日志最后 40 行写入 `$HOME/ci-nightly/FAILED-<sha>`，第二天早上打开终端一眼就能看到，而 `origin/main` 稳稳停留在上一个已知全绿的提交上。

---

## 本地全量 CI：从 85 分钟压到 ~16–20 分钟

跑一次要 85 分钟的测试套注定会被人绕过。早期串行执行全量编译、Rust E2E、覆盖率报告和 89 套官方 TCL 要花近一个半小时，日常迭代根本等不起。

我们通过三项具体改造，把 `scripts/ci_local.sh` 压到了 **16–20 分钟**：

1. **干净 worktree、`flock` 互斥与“编译一次、5 路扇出”：** `ci_local.sh` 把目标提交检出到独立的 detached worktree（`target/ci-worktree`），并用 `flock` 防止并发冲突，绝不污染你的工作区。随后集中编译 release 二进制、release 测试可执行文件（按耗时从长到短排序：`e2e_replication`、`e2e_persistence`、`e2e_memory`、`e2e_commands`、`e2e_cluster`）以及 `cargo-llvm-cov` 覆盖率产物，再并发扇出 **5 条流水线**：`release`（`io_uring` 单测 + 跨线程 + E2E）、`coverage`（debug `epoll` + 覆盖率报告）、`tcl-core`、`tcl-repl` 和 `tcl-persist-cluster`。
2. **Linux 网络 + PID 命名空间硬隔离并绑不重叠物理核：** 过去同机并行跑 5 套 Redis 测试简直是灾难——硬编码端口互撞、`pkill` 误杀隔壁流水线的进程。`ci_local.sh` 用了两层轻量命名空间封装彻底终结了这个问题：
   - `netns()`（`unshare -rn`）给每个 Rust E2E 二进制分配独立的私有回环网络命名空间，彻底杜绝固定端口冲突；同时保留宿主机 PID，避免并行的 release 与 coverage 进程在 `/tmp/*_<pid>` 临时路径上撞车。
   - `tcl_netns()`（`unshare -rnpf --mount-proc`）给每条 TCL 流水线同时套上私有网络命名空间**和**私有 PID 命名空间，并绑定互不重叠的物理 CPU 核。流水线间互相干扰彻底归零，任何孤儿 `redis-cli` 或 `rudis` 子进程在流水线退出瞬间就会被内核自动回收——而且在真实多核并发压力下，还顺带逼出了过去串行慢跑掩盖掉的真时序 Bug（比如那条 1 ms 截止时间舍入偏差）。
3. **按变更范围智能裁剪：** 跑 `--series` 或 `--pre-push` 时，`ci_local.sh` 会先看实际改动了什么：纯文档改动跳过重型测试，纯 workflow 改动只做 YAML 校验，只有改动了 `src/` 才触发 `--perf-ab`（必要时可传 `CI_FULL=1` 强制全跑）。

---

## 多架构发版：从 87 分钟（QEMU）压到 6 分钟（原生 ARM64 + `kind` 实机冒烟）

发版不只是单测全绿——更要证明用户直接从 `README.md` 复制粘贴的二进制、Docker 镜像和 Helm Chart 在 `x86_64` 与 `ARM64` 上都能开箱即用。

初版多架构（`linux/amd64` + `linux/arm64`）GHCR 发版在 `.github/workflows/release.yml` 里用 QEMU 用户态模拟在 `x86_64` runner 上交叉编译 ARM64 Rust 代码。虽然跑通了，但整整耗时 **1 小时 26 分 49 秒**——每次打 tag 等一个半小时，紧急修复根本受不了。

切到 **GitHub 原生 runner**（`ubuntu-22.04` 编 `x86_64-linux-gnu`、`ubuntu-24.04-arm` 编 `aarch64-linux-gnu`）后，整条流水线直接压到 **6 分 32 秒**：

1. **`build`（并行约 4m20s）：** 在 `x86_64` 与 `ARM64` 上原生并行编译 fat-LTO release 二进制，打包 `.tar.gz` 与 `.sha256` 校验资产。
2. **`release`（12s）：** 从 `CHANGELOG.md` 提取对应版本的更新日志并发布 GitHub Release。
3. **`docker-build` + `docker-merge`（缓存下约 45s）与 `helm`（11s）：** 原生构建 `linux/amd64` 与 `linux/arm64` 镜像，通过 `docker buildx imagetools create` 合并为统一 OCI 多架构索引推送到 `ghcr.io`，同时推送 OCI Helm Chart 到 `oci://ghcr.io/warrenzhu25/charts/rudis`。
4. **`smoke-e2e`（1m03s）：** 在全新 runner 上实跑 `README.md` 里的用户命令，全部通过才宣告发版健康：
   - 拉取 `ghcr.io/warrenzhu25/rudis:v0.1.0`，执行 `docker run -p 6379:6379 -p 9121:9121`，校验非 root 的 UID `1000`、6379 端口 `SET`/`GET` 正常，以及 9121 端口 `/healthz`、`/readyz`、`/metrics` 返回 HTTP 200。
   - 拉起真实的 **`kind` Kubernetes 集群**，直接从已发布的 OCI 仓库 `helm install` 部署 `standalone` 与 **3-Pod `mode=ha`**，然后执行 `kubectl delete pod rudis-ha-0 --grace-period=0 --force` 强杀主 Pod，断言从节点自动晋升、`/readyz/master` 探针翻转，且 `WAIT 1` 确认写入零丢失。

正是这个 `smoke-e2e` 任务在首次运行时就抓出了 `Dockerfile` 里的 `--metrics-bind 127.0.0.1` Bug——容器内只监听回环地址导致宿主机端口转发和 K8s 探针连不上 `/metrics` 与 `/healthz`，直接把它拦在了外部用户拉取镜像之前。

---

## 小结

测试不是引擎写完后再补的装饰品，它本身就是产品。把 Rust 单测与 Miri、双 I/O 驱动 E2E、89 套官方 TCL、7 大真实 SDK、24/7 混沌 Soak、交错 `memtier`/CPU A/B 门禁以及实机 `docker run` + `kind` 切主冒烟叠在一起，才能把每一次激进重构从赌博变成日常动作。

准备好提你的第一个 PR 了吗？下一篇[第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](07-contributing-guide-and-codebase-map.md)直接带你上手代码。

---

# 第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

前 6 篇讲的是 Rudis **为什么**这样设计——从 thread-per-core `io_uring` 引擎、40 字节紧凑哈希条目，到无 `fork()` 快照、内建高可用、NVMe 分层存储以及 5 层测试金字塔。这第 7 篇面向真正动手写代码的你。

无论你是想修一个隐蔽 Bug、补一条缺失的 Redis 命令（比如 Issue #1 `CONFIG GET` 或 Issue #2 `CLUSTER MYSHARDID`），还是想从热路径里再抠出几十纳秒，直接空降一个体量不小的系统级 Rust 仓库往往无从下手。这篇指南给出完整的心智模型、单条命令的全链路追踪、模块地图、6 步接入清单以及 5 条工程红线，帮你干净利落地合入第一个 PR。

---

## 代码导览：一条命令的完整生命周期

熟悉 Rudis 代码库最快的方法，是跟着一条请求走完它从 TCP 字节流进入网卡、落盘/改表，再把响应写回客户端的全过程。

假设客户端发来一条单 key 写命令 `SET foo bar`，或者一条 pipeline 批处理里的 `MGET k1 k2`（其中 `k1` 落在 Shard 0，`k2` 落在 Shard 3）。这些字节在 `src/` 里的完整流转路径如下：

```text
  客户端 TCP Socket (io_uring / epoll)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. 连接读写循环  —  src/connection/client_loop.rs                    │
  │    将原始网络字节读入当前连接的 Monoio 缓冲区                         │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 2. 零拷贝解析器  —  src/resp.rs 与 src/resp/                         │
  │    将 RESP2 / RESP3 / Memcached 帧解析为 enum Command                │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Pipeline 聚合器（Squasher） —  src/connection/squash.rs           │
  │    把连续的 pipeline 命令按目标 shard 折叠成 `remote_batches`        │
  │    （遇到阻塞或状态变更类特殊命令时先刷出当前批次）                    │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. Shard 路由与跨核 Mesh  —  src/router.rs                           │
  │    哈希定位（`target_shard_and_hash`）→ 本核快路径 或                 │
  │    无锁跨核 Mesh（`execute_remote*`、`XShardWriteGuard` 顺序锁）     │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 5. Shard Actor 与存储表  —  src/shard.rs → src/table.rs (& table/)   │
  │    绑核运行的 `ShardDb` 消费 `ShardMessage`                          │
  │    独占访问本地 `RudisTable` / `RudisFlatTable`（全程零互斥锁！）     │
  └─────────────────────────────────────────────────────────────────────┘
         │
         ├───────────────────────────────┐
         ▼                               ▼
  ┌────────────────────────────────┐  ┌─────────────────────────────────┐
  │ 6a. 持久化与主从复制            │  │ 6b. 紧凑回复回传                 │
  │     src/aof/encode.rs          │  │     64 字节 `CompactResp`        │
  │     src/aof.rs, replication.rs │  │     （≤30 字节内联，零堆分配）   │
  │     确定性重编码               │  └─────────────────────────────────┘
  │     （`command_to_resp`）      │                 │
  └────────────────────────────────┘                 ▼
                                      ┌─────────────────────────────────┐
                                      │ 7. RESP2/RESP3 编码与批量刷写    │
                                      │    src/connection/resp_write.rs │
                                      │    单次 io_uring 批量写出响应    │
                                      └─────────────────────────────────┘
```

下面逐跳拆解每一层在做什么，以及**为什么边界要划在这里**：

1. **Socket 读取（`src/connection/client_loop.rs`）：** 每条接入的 TCP 连接归属某一条绑核 shard 线程上的 Monoio 异步任务。读缓冲完全线程私有，没有任何跨线程锁开销。
2. **零拷贝解析（`src/resp.rs` 与 `src/resp/`）：** 解析器把 RESP2、RESP3 或 Memcached 帧直接解成 `enum Command` 枚举变体，参数尽量以 `Bytes` 切片复用读缓冲，而不是给每个参数新分配 `String`。参数个数不对或语法非法会在这里立刻拦截，不浪费后续 shard 调度。
3. **Pipeline 聚合（`src/connection/squash.rs`）：** 如果客户端在一个 TCP 包里塞了 32 条命令，逐条发跨核消息会把 mailbox 淹没在原子操作开销里。`squash.rs` 会检查每条命令（通过 `is_special_pipeline_cmd` 识别 `MULTI`/`EXEC`、`BLPOP`、`SUBSCRIBE`、`SELECT`、`WAIT` 等必须充当屏障的命令），把普通命令按目标 shard 折叠进 `remote_batches`，每个目标 shard 只发一次批次消息。
4. **路由与跨核转发（`src/router.rs` 与 `src/connection/cmd_meta.rs`）：** `cmd_meta.rs` 负责从 `Command` 里提取 key，`router.target_shard_and_hash(key)` 一次算出哈希值和归属 shard 编号。如果 key 就在**当前** shard 线程，直接本地执行；若落在别的核，则通过 `router.rs` 的无锁跨核 Mesh（`execute_remote*`）派发。对于 `MGET k1 k2` 这类跨 shard 多 key 命令，路由层向 Shard 0 和 Shard 3 扇出子请求，并用 `XShardWriteGuard` 顺序锁协调跨核一致性。
5. **Shard 执行与查表（`src/shard.rs` → `src/table.rs` 与 `src/table/`）：** 每个物理核独占自己的 `ShardDb`（`src/shard.rs`），以单线程 actor 循环消费 `ShardMessage`，并独占本地的 `RudisTable` / `RudisFlatTable`（DashTable）——没有 `RwLock`，没有 `Mutex`，没有伪共享。各数据类型的具体实现按类型拆在 `src/table/` 子目录下（`string.rs`、`hash.rs`、`list.rs`、`set.rs`、`zset.rs`、`stream.rs`、`bitmap.rs`、`hyperloglog.rs`）。
6. **确定性 AOF 与主从复制（`src/aof/encode.rs`、`src/aof.rs`、`src/replication.rs`）：** 所有写命令都会先经 `command_to_resp` 重编码为确定性线级命令，再追加到 AOF 缓冲并广播给从节点。
7. **紧凑回复与批量写出（`CompactResp` → `src/connection/resp_write.rs`）：** 远端 shard 通过 64 字节的 `CompactResp` 返回结果，30 字节以内的回复（如 `OK`、整数、简单错误、短字符串）全部内联存放，跨核传递零堆分配。最后 `resp_write.rs` 按当前连接的 RESP2/RESP3 模式写入发送缓冲，把整批 pipeline 的回复合并成一次 `io_uring` 写提交刷回客户端。

把这 7 步刻进脑子里，整个代码库的结构就会瞬间清晰。

---

## 模块地图：快速定位 `src/` 下的任何功能

顺着上面这条纵向数据流，几秒钟就能定位到任何功能的归属文件：

| 模块路径 | 核心职责 | 常见 PR 场景 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 解析、shard 绑核启动、`io_uring`/epoll 初始化、cron 定时任务、`SIGHUP` TLS 热重载 | 新增启动参数或后台维护协程 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 补全或修复配置项（如 Issue #1） |
| `src/resp.rs`、`src/resp/` | 零拷贝 RESP2/RESP3/Memcached 解析器（`spec.rs`、`parse/`）与 `enum Command` | 新增命令分支或解析新参数 |
| `src/command_info.rs`、`src/command_docs.rs`、`src/connection/cmd_meta.rs` | `COMMAND` / `INFO` / `DOCS` 元数据、key 提取（`cmd_single_key`、`for_each_cmd_key`） | 为新命令注册元数据与 key 位置 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | Socket 读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 回复编码 | 批处理快路径、RESP3 编解码、客户端限流 |
| `src/router.rs` | Key 哈希路由（`target_shard_and_hash`）、跨核 Mesh（`execute_remote*`）、`XShardWriteGuard` 顺序锁 | 多 key 或跨 shard 编排 |
| `src/shard.rs` | Per-shard actor 循环（`ShardDb`、`ShardMessage`）、64 字节 `CompactResp`、命令分发 | 把新 `Command` 接到 shard 执行 |
| `src/table.rs`、`src/table/`、`src/compact.rs`、`src/packedset.rs`、`src/zindex.rs` | `RudisFlatTable`（DashTable）、`CompactKey`（24 B）、`CompactStr`（16 B）、数据结构与 LRU/LFU | 数据类型命令、TTL、内存布局（Issue #5） |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | RDB v11 读写、AOF 持久化、确定性写命令重编码（`command_to_resp`） | 任何新写命令或 RDB/AOF 变更 |
| `src/replication.rs` | `PSYNC2`、并行全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 主从复制协议与同步逻辑（Issue #4） |
| `src/cluster.rs`、`src/asm.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、ASM（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令与高可用（Issue #2、#3） |
| `src/scripting.rs`、`src/acl.rs`、`src/acl_categories.rs`、`src/telemetry.rs` | Lua 5.4 VM & Function、ACL 权限与分类、`/metrics` 与 `/healthz`/`/readyz` 探针 | 脚本、安全、HTTP 观测 |
| `src/tiering.rs`、`src/search.rs`、`src/vector.rs` | Per-shard NVMe 分层（`TierManager`）、多 shard HNSW 向量与全文检索（`FT.*`） | 分层存储或 AI/向量功能 |

---

## 实战演练：端到端新增一条 Redis 命令

假设你要实现一条无 key 的集群子命令（例如 Issue #2 的 `CLUSTER MYSHARDID`），或者一条全新的单 key 写命令。完整接入会依次经过以下 **6 个检查点**：

### 第 1 步 — 线级解析（`src/resp.rs` 与 `src/resp/`）
在 `enum Command`（或 `ClusterSubcommand` 等子命令枚举）里新增变体，并在 `parse_command` / `build_command` 中完成解析。

**避坑提示：** 务必在解析阶段就完成参数个数与类型校验，并严格对齐 Redis 的报错文案（如 `ERR wrong number of arguments for '<cmd>' command`、`ERR value is not an integer or out of range`）。Redis 官方 TCL 套件和不少客户端 SDK 会直接断言错误前缀，而不仅仅检查是否返回了错误。

### 第 2 步 — 注册元数据、Key 位置与 ACL 分类（`src/connection/cmd_meta.rs`、`src/command_info.rs`、`src/acl.rs`）
解析器认出命令后，需要让所有外围子系统同步知道它的属性：
- 在 **`src/connection/cmd_meta.rs`** 里，把新变体加入 `cmd_single_key` / `cmd_primary_key` / `for_each_cmd_key`（只要它涉及 key）以及命令名/标志辅助函数。它同时驱动 shard 路由和 key 级 ACL 权限校验。
- 检查 **`src/command_info.rs`** 与 **`src/acl_categories.rs`**（分别由 `scripts/gen_command_docs.py` 和 `scripts/gen_acl_categories.py` 基于上游 Valkey 命令表生成）。由于 `command_info.rs` 会动态探测 `crate::resp::build_command` 来决定暴露哪些命令，标准 Redis/Valkey 命令只要被解析器支持，就会自动同步出现在 `COMMAND`、`COMMAND INFO`、`COMMAND DOCS` 与 ACL 分类（`@read`、`@write`、`@keyspace`、`@admin`）中——你只需确认 flags（`readonly`、`write`、`fast`、`noscript`）与 ACL 分类符合预期即可。

### 第 3 步 — 路由与执行（`src/connection/`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）
按命令的作用域选择对应执行路径：
- **单 key 命令：** 通过 `router.target_shard_and_hash(key)` 路由，经由 `src/shard.rs` 的 `ShardDb` 分发，把核心数据结构逻辑写在 `RudisTable`（`src/table.rs` 或对应 `src/table/<类型>.rs`）。如果是高频单 key 命令，顺便确认它能否直接融入 `src/connection/squash.rs` 的 `remote_batches` 而无需打断批处理；反过来，如果它会改变连接状态或阻塞连接，务必加进 `is_special_pipeline_cmd` 让聚合器先刷出前序批次。
- **无 key 服务端/集群命令（如 `CLUSTER MYSHARDID`）：** 直接在 `src/connection/command.rs` / `src/connection/local_command.rs` 或 `src/cluster.rs` 响应，无需跨 shard mailbox 跳转。
- **多 key 命令：** 对照 [`docs/differences.md`](../../differences.md) 确认 `cross-shard-strict` 语义，使用 `router.execute_remote_many` 或 `squash.rs` 按目标 shard 聚合批处理，不要在循环里逐个 key 串行跨核往返。

### 第 4 步 — 写命令确定性重编码（`src/aof/encode.rs`）
这是所有写命令最容易踩、也最致命的坑：**Rudis 对 AOF 和主从复制没有通用兜底序列化。**

每一条会修改状态的写命令，都必须在 `command_to_resp`（`src/aof/encode.rs`）里显式写一条分支，把命令重编码为**确定性**的状态变更。例如：
- 带相对过期时间的 `SET k v EX 10`，必须改写为绝对毫秒时间戳（`PEXPIREAT <ms>`），否则一小时后重放 AOF 会把本该过期的 key 复活。
- 带随机性的 `SPOP myset`，必须改写为 `SREM myset <实际弹出的元素>`，确保从节点删掉的与主节点是同一个元素。

如果漏掉这一步，单机单测和基础 E2E 都会全绿，但一跑 AOF 重启恢复测试或主从 `DEBUG DIGEST` 校验就会静默漂移！

### 第 5 步 — 兼顾 RESP2 与 RESP3 回复（`src/connection/resp_write.rs`）
凡是返回 map（`%N`）、set（`~N`）、浮点数 double（`,`）或空值（RESP3 的 `_\r\n` vs. RESP2 的 `$-1\r\n`），务必在 `src/connection/resp_write.rs` 中检查 `CURRENT_CLIENT_RESP3`。把这里写对，默认协商 RESP3 的 `redis-py 8` 和 `valkey-glide` 才能原生解码，而不会抛出协议解析异常。

### 第 6 步 — 在合适层级补齐测试
测试范围应与改动匹配：
- 在对应模块的 `tests.rs` 里补快速单测（如 `src/resp/tests.rs`、`src/table/tests.rs`、`src/aof/tests.rs`）；
- 在 `tests/e2e_commands.rs`（或 `e2e_cluster.rs` / `e2e_replication.rs` / `e2e_persistence.rs`）补 TCP 端到端测试；
- 如果上游 Redis 官方 TCL 有覆盖该特性的测试套，直接对着 release 构建跑一遍，往往能顺手扫清你想不到的边界情况。

---

## Review 与 CI 严格守卫的 5 条工程红线

理解这五条红线背后的原因，能帮你省下好几轮 Code Review 往返：

1. **绝不阻塞 Monoio shard 事件循环。** 每条 shard 线程在同一条 `io_uring`/epoll 循环上协作复用成百上千条连接。一旦在请求协程里调用 `std::thread::sleep`、阻塞式 `std::net` 或重同步磁盘 I/O，绑在该核上的所有连接都会一起卡死，整核 p99 尾延迟瞬间失控。请统一使用 `monoio::time::sleep` 和 Monoio 异步 I/O 原语。
2. **每个 `unsafe` 块必须带 `// SAFETY:` 注释。** 全 crate 开启了 `#![deny(clippy::undocumented_unsafe_blocks)]`，漏写安全证明直接过不了 `cargo clippy`。如果改动涉及 `src/compact.rs` 或 `src/smallhash.rs`，请额外运行 `scripts/miri_compact.sh` 或 `scripts/miri_smallhash.sh`，证明零未定义行为。
3. **守住编译期结构体尺寸。** `RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B` 都有编译期断言兜底。这些预算来之不易：`RudisEntry` 多 8 字节在千万 key 下就是 **+80 MB** 内存；`CompactResp` 一旦超过 64 字节，每次跨 shard 回传都会多踩一条 CPU cache line。
4. **绝不把真 Bug 藏进 `scripts/tcl_skips/`。** Skip 清单只收容有据可查的架构差异（比如 Rudis 无 `fork()`），且必须在条目上方写明原因。已支持特性对应的 TCL 用例挂了，那是需要修的 Bug，不是该加的 skip。
5. **一个逻辑改动一个 Commit，使用 Conventional Commits 标题。** 保持 commit 原子且可二分（`feat(cluster): ...`、`fix(commands): ...`、`perf(table): ...`）。因为 `ci_local.sh --pre-push` 会逐个 commit 校验你的分支，干净的原子提交能让 `git bisect` 和推送前检查都又快又省心。

---

## 本地开发与验证循环

从最快的反馈环往外逐层验证——能 10 秒查出的笔误，没必要等 20 分钟全量 CI：

```bash
# 1. 快速内循环（约 10 秒：格式化、clippy、811 个单测）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 定向跑 TCP 端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. 对着 release 构建跑单个 Redis 官方 TCL 测试套
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提 PR 前跑一次完整 pre-push 门禁
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

> **提示：** 单个 `e2e_*` 集成测试二进制内部会绑定固定本地端口，因此直接用 `cargo test` 跑 `e2e_replication` 等套件时需要加 `--test-threads=1`。而在 `scripts/ci_local.sh` 里，每个测试二进制都会被包在独立的 Linux 网络命名空间（`unshare -rn`）中，所以多个二进制可以安全并行。

---

## 准备好认领你的第一个 Issue 了吗？

欢迎直接前往 GitHub 浏览 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 与 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted)。**Issue #1**（`CONFIG GET` 补全）和 **Issue #2**（`CLUSTER MYSHARDID`）边界清晰、无需大动存储引擎，正好能完整走一遍上面这套开发与验证流程——提完 PR 后，自动化 PR Pre-Review 与 CI 会立刻帮你验证。

---

# 第 8 篇：用 Linux `perf` 全量体检与压榨每一个子系统


只拿 `SET` 和 `GET` 跑分，会掩盖掉真实数据库一半以上的性能短板。把最简单的键值快路径调到打满万兆网卡并不难，难的是上线后发现：一做 `BGSAVE` 内存直接翻倍、Pub/Sub 扇出稍微大一点就堵死、向量检索 QPS 只有几千还吃掉两百多兆内存。

在 Rudis `v0.1.0` 发布后，我们对**所有剩余核心用户态子系统**做了一次地毯式体检——涵盖 RDB 快照（包含 8 进程单机 Valkey 部署）、AOF 持久化、Pub/Sub 与分片 Pub/Sub、RediSearch 与 HNSW 向量检索、Lua 脚本、Streams、JSON、概率数据结构、阻塞 `BLPOP` 以及 ACL / TLS 1.3——并在同等硬件下正面对比 **Valkey 8.1.9** 与 **Dragonfly v1.39.0**。

凡是跑输的地方，我们绝不靠拍脑袋猜：直接执行一套闭环工程流程——挂载 Linux `perf` 采样、定位消耗 CPU 的精确 Rust 符号、从第一性原理搞清硬件为什么把周期花在这里、做外科手术式修复，再跑同轮 A/B 基准复测。五轮集中剖析下来，原本落后的 **Pub/Sub** 与 **RediSearch / HNSW** 直接拿到 **2.1×–21.9×** 跨越式提速，不仅在扇出、向量检索、全文检索全面反超两位竞品，连总内存占用也压到了 Dragonfly 之下。

---

## 测试方法论：物理核隔离与云主机零丢样 `perf`

基准测试的可信度，首先取决于测试环境是否干净。本文所有数据均产自 **AMD EPYC 7B13** 的 8 物理核隔离环境：服务端独占 **物理核 `8–15`**，压测客户端独占 **物理核 `0–7`**。

为什么要把服务端与客户端严格绑在互不相交的物理核上？原因有两点。第一，如果客户端和数据库共享同一个物理核的超线程（SMT）逻辑核，二者会争抢 L1/L2 缓存、执行端口和分支预测器，吞吐与尾延迟都会失真；第二，如果不绑核，Linux 调度器会把高负载的 shard 线程在不同核间迁移，导致每核本地缓存反复失效，掩盖真正的跨核竞争问题。

一旦某个场景吞吐不理想，我们直接对运行中的服务端进程采样：

```bash
perf record -e task-clock:u -F 999 -g --call-graph dwarf -p <pid> -- sleep 10
```

注意这里的事件参数是 **`-e task-clock:u`**，而不是默认的硬件 `cycles` 计数器。大多数云主机默认配置了 `kernel.perf_event_paranoid = 2`（或虚拟化环境未开放硬件 PMU），普通用户无法直接读取硬件性能计数器。`task-clock:u` 则是内核级软件定时器，只在目标线程处于用户态执行时触发采样；频率设为 999 Hz（刻意避开 1,000 Hz 内核时钟节拍以防周期性混叠），无需 root 权限即可稳定抓取数千到数万条精确的 Rust 调用栈，**零丢样本**，直接把热点函数暴露无遗。

---

## 全子系统基线：Rudis 已经大幅领先的领域

在改动第一行热路径代码前，新增的全套子系统基准（[`rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)、[`aof_persistence.md`](../../benchmarks/aof_persistence.md)、[`subsystems.md`](../../benchmarks/subsystems.md)）先验证了 Rudis thread-per-core + `io_uring` 架构天然领跑的板块：

| 子系统（8 物理核） | Rudis 0.1.0 | Valkey 8.1.9 | Dragonfly v1.39 | Rudis 核心优势 |
|---|---:|---:|---:|---|
| **RDB 写入下 `BGSAVE` CoW 尖峰**（1M × 1 KB） | **+52.5 MB (+4.8%)** | +224 MB (1×8) / **+941 MB (8×1!)** | +729 MB (RDB) / +29 MB (DFS) | 比 8 进程 Valkey 省 **18 倍** CoW 尖峰，吞吐保留 90.5% |
| **AOF `everysec` / 冷启动回放**（500K × 1 KB） | **520.5K/s · 0.54 s** | 235.2K/s · 7.63 s | 不支持 | **写入 2.21×、重写下吞吐 2.92×、冷启动回放快 14.2×** |
| **Lua `EVAL` / `EVALSHA` / `FCALL`**（P8） | **332K / 342K / 341K /s** | 299K / 328K / 346K /s | 134K / 142K / 不支持 | **2.4× Dragonfly**，`EVAL`/`EVALSHA` 领先 Valkey |
| **Streams `XADD` / `XREAD`**（P16） | **1.41M / 894K /s** | 322K / 189K /s | 1.13M / 250K /s | **4.4–4.7× Valkey**，`XREAD` **3.57× Dragonfly** |
| **JSON `JSON.SET` / `JSON.GET`**（P16） | **1.67M / 1.91M /s** | 不支持 | 22.9K / 22.0K /s | 原生多核 JSON 接近 200 万 ops/s |
| **HyperLogLog `PFADD` / `PFCOUNT`**（P16） | **1.63M / 2.27M /s** | 728K / 949K /s | 1.47M / 476K /s | **2.2–2.4× Valkey**，`PFCOUNT` **4.78× Dragonfly** |
| **概率结构（`BF`/`CMS`/`TOPK`，P16）** | **2.24M–2.50M /s** | 不支持 | 不支持 | 8 核全线突破 220 万 ops/s |
| **ACL & TLS 1.3 开销**（P16） | **1.05M → 1.12M / 1.13M /s** | — | — | 百万级吞吐下额外开销几乎为 0 |

这张基线表里，有两个架构级优势非常值得展开：

1. **无 `fork` 快照彻底告别写时复制（CoW）风暴。** 传统 Redis / Valkey 的 `BGSAVE` 依赖 `fork()` 创建子进程落盘。子进程导出期间，父进程每改写一个 4 KB 内存页，内核就必须触发一次 Copy-on-Write 缺页异常把整页复制一份。在单机跑 8 进程 Valkey（`8×1`）的高写负载下，8 个地址空间同时 `fork()`，CoW 尖峰直接叠加到 **+941 MB**。Rudis 从不调用 `fork()`：每个 shard 在继续服务写入的同时增量流式导出快照，整个 `BGSAVE` 期间内存增幅仅 **+52.5 MB（+4.8%）**——比 8 进程 Valkey 省 **18 倍**——且写入吞吐仍保留 **90.5%**。
2. **分片多段 AOF 让冷启动回放提速 14.2 倍。** Valkey 把所有写入追加进单一逻辑 AOF 流，重启恢复 50 万条 1 KB 数据时只能单核顺序回放，耗时 **`7.63 s`**。Rudis 为每个 shard 维护独立 AOF 分段，冷启动时 8 个核并行回放，仅需 **`0.54 s`**（快 **14.2×**），同时 `everysec` 写入吞吐高 **2.21×**，AOF 重写期间写入吞吐高 **2.92×**。

Lua、Streams、原生 JSON、HyperLogLog、概率过滤结构以及 ACL/TLS 1.3 均已领先或接近上限，但初测也毫不留情地暴露出两块短板：**Pub/Sub** 与 **RediSearch / HNSW**。下面按时间线还原五轮 `perf` 破案全过程。

---

## 第一轮：Pub/Sub & Sharded Pub/Sub 提速 +115% ~ +248%（`6740198`）

### 现象：无订阅者飞快，一扇出就掉队

在 Rudis 中，每个 shard 拥有线程局部的 `PubSubHub`（`Rc<RefCell<PubSubHub>>`），配合全局无锁的 `presence_table` 位图记录哪些 shard 上挂有某个频道的订阅者。在无订阅者快路径上，查询位图即可直接跳过所有跨核消息，Rudis 一上来就跑出 **3.38M pub/s**（Valkey 的 3.95 倍）。

可一旦真有订阅者在线，画风突变：**1→100 扇出（P8）** 下 Rudis 仅交付 **2.66M deliv/s**，远低于 Dragonfly 的 **6.14M deliv/s**；**64ch/64sub `PUBLISH`（P16）** 也落后于 Valkey 和 Dragonfly（`394K` vs `556K` / `511K pub/s`）。

### `perf` 抓出真凶：被漏掉的 Pipeline 折叠

对扇出压测执行 `perf record -e task-clock:u`（6K 样本，0 丢样本），一个刺眼的事实立刻浮出水面：**超过 22% 的 CPU** 消耗在 `flume` 回执通道（`<flume::Sender<usize>>::send`、`RecvFut::poll_inner`、`Waker` 队列）以及 `IoUringDriver::inner_park` 休眠唤醒上。

顺着调用栈往上追，根因非常清晰。Rudis 在 `src/connection/squash.rs` 中实现了一套 Pipeline 合并器，会把同一个 pipeline 里发往相同目标 shard 的命令折叠成一条 `ShardMessage::Batch`。但 `Command::Publish` 和 `Command::Spublish` 当时并没接入 `squash.rs`，于是 P8 / P16 pipeline 里的每一条发布命令都会退化回 `Router::publish` / `Router::spublish`，逐条发起跨 shard 往返：

```text
优化前（未接入 squash.rs 的 P8/P16 PUBLISH pipeline）：
  发布者连接 ──► 第 1 条 ──► Router::publish ──► flume send/await（目标核唤醒，写 1 条）
            ──► 第 2 条 ──► Router::publish ──► flume send/await（目标核唤醒，写 1 条）
            ... 每个 pipeline 触发 8–16 次串行跨核往返！
            （订阅端 socket 无法合并写；22% CPU 烧在 flume 与 inner_park 上）

优化后（折叠进 remote_batches + 无锁 BatchResponder）：
  发布者连接 ──► [第 1..16 条] ──► squash.rs 按 presence_table 分组打包
                               ──► 每个活跃 shard 仅发 1 条 ShardMessage::Batch
                               ──► 目标核将计数直写无锁 BatchResponder 槽位
                               ──► 订阅端把整批消息合并成 1 次 io_uring 写！
```

逐条串行往返带来了双重惩罚：发布端线程反复在 `flume` 上挂起和唤醒，而订阅端每次只收到孤零零的一条消息，完全丧失了把整批消息合并成单次 `io_uring` socket 写的机会。与此同时，`src/pubsub.rs` 的 `PubSubHub::publish` 还在订阅者循环内部对每个订阅者重复查询 `self.client_resp3.contains(client_id)` 和线程局部变量 `CURRENT_COMMAND_CLIENT_ID.get()`，尽管一次广播过程中发布者身份从未变过。

### 修复与结果

提交 `6740198` 做了三处精准改动：

1. 在 `src/connection/squash.rs` 中将 `Command::Publish`（结合 `presence_table` 与 `folded_int_sums` 汇总跨分片送达数）和 `Command::Spublish`（按 `target_shard_for_slot` 路由）直接折叠进 `remote_batches`。
2. 在 `src/server.rs` 的 `ShardMessage::Batch` 处理分支直通 `cross_shard_pubsub`，把整数送达计数直接写进预分配的无锁 `BatchResponder` 槽位，彻底消灭逐条 `flume` 回执分配。
3. 在 `src/pubsub.rs` 中将 `self_cid` 与 `has_resp3` 提到订阅者循环之外。

复测完整 Pub/Sub 套件（[`docs/benchmarks/pubsub.md`](../../benchmarks/pubsub.md)），Rudis 直接从落后翻盘为全线领跑：

| Pub/Sub 场景（8 物理核，64 B） | Rudis 优化前 | **Rudis 优化后** | 提升 | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`（P16）** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 扇出（P8）** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH`（P16）** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH`（P16）** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 端到端 p99.9 延迟** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

1→100 扇出吞吐暴涨 **3.48× 至 9.27M deliv/s**（领先 Dragonfly 近 50%、领先 Valkey 近 3 倍），端到端 p99.9 延迟同时骤降 **37.5%** 至 **564 µs**。

---

## 第二轮：RediSearch 算法排雷 + HNSW 热路径剖析（`155710b`、`74cd336`）

### 测试集与 HNSW 的直觉原理

为了真实衡量向量与混合检索，我们构造了 **20,000 条文档**（`doc:0`..`doc:19999`），每条包含 6 词 `TEXT` 标题、10 桶 `TAG` 分类（10% 选择率）以及一个 **128 维单位归一化聚类 `FLOAT32` 向量**（50 个语义簇，$\sigma = 0.15$），索引配置为 `VECTOR HNSW ... DISTANCE_METRIC COSINE M 16 EF_CONSTRUCTION 64`。Recall@10 以 100 条查询对全量 2 万向量的精确暴力余弦相似度为真值。

基线测试呈现出鲜明反差：Rudis 的 **Recall@10 高达 99.1%**，大幅领先 Dragonfly 的 **72.9%**；但 QPS 与内存显著吃亏（纯 KNN-10 仅 **2,779** vs **15,517 QPS**，TAG+KNN 仅 **1,217** vs **4,463 QPS**，单文档内存 **12,124 B** vs **2,815 B**）。

理解瓶颈前，先快速回顾 **HNSW（Hierarchical Navigable Small World，分层可导航小世界图）** 的工作原理。HNSW 本质上是建在高维向量空间上的“多层跳表”：查询从最稀疏的顶层进入，贪心地向距离更近的邻居大步跳跃，找到局部最优点后逐层下沉，直到落到最稠密的 Layer 0。在 Layer 0，核心函数 `search_layer` 借助候选优先队列和“已访问集合（visited set）”执行有界束搜索，避免重复访问同一节点。因此，一次向量检索几乎 100% 的算力都花在两件事上：**计算向量距离**，以及**判断邻居是否已访问**。

### 第一层排雷：清掉隐藏的 O(N) 全表扫描（`155710b`）

在碰 SIMD 之前，代码审查就在 `src/search.rs` 里抓出了四颗藏在明面上的算法地雷：

- `knn_search` 每次查询居然遍历全部 **20,000 条 `DocMeta`**，只为了算出一个布尔值 `has_multi_chunks`。
- `QueryAst::TagFilter` 根本没有倒排索引，每次按 `@category:{cat_3}` 过滤都在线性扫全表。
- `bm25_score` 在倒排链内层循环里对每条 posting 重复哈希词项并重新计算 `ln()`。
- `add_hash_document` 把每条 512 B 的二进制 `FLOAT32` 向量按有损 UTF-8 解码成 ~1.5 KB 满是 `\u{FFFD}` 乱码的字符串塞进 `doc.fields`，并且把单块向量又多拷贝了一份存进 `multi_vector_fields`。

把这些债还清后（加入 O(1) `multi_chunk_counts` 计数器、`tag_index` 倒排索引、外提 `idf`/`inv_avgdl`、`And` 交集从小倒排链出发、`select_nth_unstable_by` Top-K 局部排序，并彻底移除向量 UTF-8 乱码与冗余副本），`KNN-10` 立刻从 **2,779 → 9,319 QPS（3.35×）**，`TAG+KNN` 从 **1,217 → 6,736 QPS（5.53×，反超 Dragonfly）**，`BM25` 从 **2,083 → 7,466 QPS（3.58×）**，内存直降 **−29.7%**。

### 第二层剖析：`perf` 直击 HNSW 内循环（`74cd336`）

扫清 O(N) 障碍后，对纯 HNSW KNN-10 挂载 `perf record -e task-clock:u`（10K 样本，0 丢样本），两个符号几乎吞掉了整颗 CPU：

1. **`cosine_distance_avx2` 独占 49.8% CPU。** 余弦距离公式是 $1 - \frac{a \cdot b}{\|a\| \|b\|}$。朴素实现每比较一条图边，都要算 **三次** 128 维点积（$a \cdot b$、$a \cdot a$、$b \cdot b$）外加一次浮点 `sqrt`——可节点向量 $b$ 入库后永不改变，查询向量 $a$ 在整次检索中也永不改变！只要在入库时给每个 `HnswNode` 预存 `inv_norm: f32 = 1.0 / ||v||`（查询开始前算一次 `q_inv_norm`），每次边比较就退化成**单次 AVX2 FMA 点积**：`1.0 - dot_avx2(q, node) * q_inv_norm * node.inv_norm`——零 `sqrt`、SIMD 访存量砍掉三分之二，同时绕开了 `node_vector_cow`。
2. **`HnswIndex::search_layer` 里的 `HashSet<usize>` 吃掉 10.1% CPU。** 每次查询都新建一个 `HashSet<usize>` 来记录访问过的节点，每个邻居都要走一次 `Sip13Rounds` 加密哈希，还不断触发 `RawTable::reserve_rehash` 与内存重分配（`do_rallocx`）。

对于 `0..N` 连续稠密的整型节点 ID，哈希表根本是错的数据结构。我们将其替换为经典的线程局部**代际标记表 `VisitedTable`**——一段扁平的 `Vec<u32>` 配上一个单调递增的 `epoch: u32`：

```rust
struct VisitedTable {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedTable {
    /// 查询间 O(1) 复位：零堆分配、零 memset！
    fn reset(&mut self, num_nodes: usize) {
        if self.marks.len() < num_nodes {
            self.marks.resize(num_nodes, 0);
        }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.marks.fill(0); // 每 40 亿次查询才触发一次清零
            self.epoch = 1;
        }
    }

    #[inline]
    fn visit(&mut self, id: usize) -> bool {
        let slot = &mut self.marks[id];
        if *slot == self.epoch {
            return false; // 本次查询已访问过
        }
        *slot = self.epoch;
        true
    }
}
```

每次查询前复位只需要一次整数自增 `epoch += 1`：**零堆分配、零 `memset`、零 SipHash**。两项改动落地后，`Pure HNSW KNN-10` 飙升 **4.1×–5.4×**（`2,779 → 11.4K–15.1K QPS`，保持 **99.1% Recall@10**），`TAG+KNN` 达到 **7,700 QPS（反超 Dragonfly +72.5%）**，单文档内存降至 **8,479 B/doc（−30.1%）**，写入速度也提升了 **+40.4%**。

---

## 第三轮：全文 BM25 与 `evaluate_ast` 提速 8.86× 至 18,464 QPS（`29246bf`）

第二轮结束后，全文检索 BM25（`@title:(topic_k engine)`）仍停在 **7,718 QPS**，不到 Dragonfly（**16,180 QPS**）的一半。

回顾一下 **BM25** 的打分逻辑：它衡量词频饱和度，并结合文档长度与语料平均长度之比（`dl / avgdl`）做归一化——短标题里的稀有词，得分要高于长段落里的常见词。这意味着打分内循环每扫过倒排链上的一个 `DocId`，都必须读取该文档的长度 `dl`。

对 BM25 场景执行 `perf record -e task-clock:u`（38K 样本，0 丢样本），**超过 77% 的 CPU** 集中在 `src/search.rs` 的三个点上：

- **`evaluate_ast`（47.3%）**：每条 posting 都要用 `DocId` 去查一次 `id_to_meta: HashMap<u32, DocMeta>`，只为取回一个 `u32` 长度字段。
- **`std::collections::HashMap` 在 `u32` `DocId` 上的 SipHash（16.2%）**：Rust 标准库 `HashMap` 默认使用加密级 SipHash-1-3 来抵御恶意字符串键的哈希碰撞 DoS 攻击，可这里查的是客户端根本无法控制的*内部连续 `u32` 文档编号*！
- **`QueryAst::FieldScope`（13.7%）**：处理 `@title:(...)` 字段作用域时，会新建第二份 `HashMap`，把命中的文档逐条重新哈希拷进去。

提交 `29246bf` 的修复干净利落：

1. 在 `InvertedIndex` 中增加按 `DocId` 直接下标寻址的稠密数组 `doc_lens: Vec<u32>`，读取文档长度从“SipHash 查表 + 指针跳转”变成一次命中 L2 缓存的数组直读。
2. 将 `DocScoreMap`、`id_to_meta` 与 `key_to_id` 统一切换为 `hashbrown::HashMap`（底层使用 `foldhash`），彻底甩掉内部整型 ID 上的加密哈希开销。
3. 将 `QueryAst::FieldScope` 改为原地 `sub_scores.retain(...)`，零二次分配、零重复哈希。

复测结果（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)）：**Full-Text BM25** 从 `2,083 → 7,718 → 18,464 QPS`（较基线 **8.86×**，p50 **1.47 ms**，**反超 Dragonfly 的 16,180 QPS 达 +14.1%**）；**Text Pre-Filter KNN-10** 同步飙升至 `1,378 → 7,238 → 11,735 QPS`（较基线 **8.52×**）。

---

## 第四轮：1,491 docs/s 悬案——消灭全局 `SEARCH_INDICES` 双写（`af2551f`）

第三轮跑完，Rudis 在 BM25 和 `TAG+KNN` 上都已领先 Dragonfly，但还有两个怎么看都不对劲的现象：第一，20,000 条 HNSW+TEXT+TAG 文档的写入建索引速度死死卡在 **1,491 docs/s**（耗时 `13.42 s`，而 Dragonfly 只要 `0.56 s`），8 个核里实际只有约 1.5 个核在干活；第二，单文档内存仍高达 **8,479 B/doc**（总 PSS `181.6 MB`，Dragonfly 仅 `109.5 MB`）。

顺藤摸瓜审计 `src/connection/cmd_meta.rs`、`src/connection/local_command/json.rs` 和 `src/shard.rs::init_search_index`，一个经典的架构历史遗留浮出了水面：**双写（Double-Indexing）**。早期 Rudis 曾用一把全局 `SEARCH_INDICES`（`RwLock<InvertedIndex>`）管理所有检索索引；后来架构演进为每分片本地无锁维护各自的 `ShardDb::search_indices`，`Router::ft_search` 也早已改成向 8 个分片并行 scatter-gather。然而，每次 `HSET`、`JSON.SET`、`DEL` 以及 `FT.CREATE` 历史数据回填，**依然保留着**对全局 `SEARCH_INDICES` 的 `crate::search::index_document_hook` / `delete_document_hook` 调用！

```text
优化前（第三轮——遗留全局 RwLock 双写）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices     （FT.SEARCH 真正查询的索引）
       │
       └───────► 全局 SEARCH_INDICES RwLock.write()   （把 8 核写入串行锁死在 ~1.5 核！）
                 + 额外构建一份无人查询的 2 万节点全局 HNSW 图（约 63 MB 死内存，污染 L3/TLB）

优化后（第四轮——8 分片彻底无锁并行建索引）：
  Shard 0..7 ──► 本地无锁 ShardDb::search_indices     （8 核全速并行建索引！）
  全局 SEARCH_INDICES ──► 仅保留轻量级 schema 注册表（零文档、零写锁）
```

每一条文档都被建了**两遍索引**：一遍在所属分片无锁写入，另一遍抢占全局写锁，不仅把 8 核写入串行化，还在内存里白白养着一份**完全无人查询的 2 万节点 HNSW 副本**（约 63 MB 死内存，持续污染 L3 缓存和 TLB）。

为了彻底切断所有读写路径对全局副本的依赖，我们新增了 `SearchIndexStats` 与 `ShardMessage::SearchInfo` / `Router::ft_info`（跨分片汇总索引统计）以及 `ShardMessage::SearchAddDoc` / `Router::ft_add`（按 `doc_id` 路由到所属分片），随后将 `reindex_hash_for_search`、JSON 写路径、`DEL`/`UNLINK` 及 `init_search_index` 里所有全局 `index_document_hook` / `delete_document_hook` / `global_idx.write()` 全部移除，让 `SEARCH_INDICES` 退居为极轻量的 schema 注册表。

效果立竿见影：

- **写入建索引**暴涨 **13.97×**（`1,491 → 20,831 docs/s`，较基线 **19.62×**；2 万文档建索引耗时从 `13.42 s` 骤降至 **`0.96 s`**）。
- **内存占用**直降 **−43.5%**（`8,479 → 4,791 B/doc`，总 PSS `111.4 MB`，几乎追平 Dragonfly 的 `109.5 MB`）。
- **四项查询吞吐同步再上一个台阶**——因为那 63 MB 死图不再把活跃 HNSW 页挤出 L3 缓存：`Pure HNSW KNN-10` 飙到 **19,742 QPS**、`TAG+KNN` **11,585 QPS**、`Full-Text BM25` **21,769 QPS**、`Text+KNN` **15,647 QPS**，四项查询全面反超 Dragonfly。

---

## 第五轮：HNSW 写入 `perf` 精修与内存压榨（`5d6800d`）

拆掉全局锁后，我们对 40K 文档写入突发跑了最后一轮 `perf record -e task-clock:u`（7K 样本，0 丢样本），看看 `src/vector.rs`、`src/search.rs` 和 `src/shard.rs` 里还藏着多少油水。

采样报告抓出了两项 CPU 热点，代码审计同时抓出了两项内存冗余：

1. **HNSW 插入路径漏掉了快距离函数（占写入 CPU `18.8%`）：** `cosine_distance_avx2`、`dist_to_node` 和 `node_vector_cow` 竟然还吃掉了近五分之一的写入算力！原因是第二轮只把预计算 `inv_norm` 的 `dist_to_node_fast` 接进了*查询*路径，而*插入*时的 `prune_neighbors` 和 `add_quantized_ext` 上层下降仍走老路，每次邻居裁剪都在克隆 512 B 向量。
2. **归并排序临时堆分配（占写入 CPU `~8.4%`）：** `small_sort_general_with_scratch` 和 `do_rallocx` 榜上有名，因为邻居裁剪调用了 Rust 稳定排序 `sort_by`（需要申请辅助内存）且每层都在动态扩容 `BinaryHeap`。改为原地 `sort_unstable_by` 并预分配 `BinaryHeap::with_capacity(ef + 2)` 后，这部分分配彻底归零。
3. **砍掉每条文档的 schema 深拷贝与 512 B 冗余向量：** `add_document` 每次插入都在深拷贝整份 `self.schema`（`IndexSchema`），而且 `DocMeta::vector_fields` 在 `HnswNode::vector` 之外又永久保留了一份 512 B 的 `Vec<f32>` 副本。移除 `self.schema.clone()` 并将向量直接移入 `vector_indices`（仅在需要时通过 `VectorFieldIndex::get_vector` 读取）后，2 万文档又省下约 15 MB 内存。

### 第六轮：HNSW 软件预取、高速预过滤与 `DocMeta`/`HnswNode` 瘦身（`6ec3b2b`）

第五轮结束后还剩最后一小块短板：`Text Pre-Filter KNN-10` 停在 13,154 QPS（略逊 Dragonfly 的 13,563 QPS 约 3%），且 `DocMeta` 与 `HnswNode` 结构体里仍有大量空字段内联占位。我们顺藤摸瓜排查 `knn_search`（`src/search.rs`）与 `HnswIndex`（`src/vector.rs`），拿下四项精准收益：

1. **Ad-hoc 预过滤 KNN 接入单点积快路径：** 当文本或标签过滤把候选集收敛到分片文档数的 10% 以内（`KNN_ADHOC_BF_RATIO = 0.1`）时，`knn_search` 会直接对候选文档做精确扫描——但这条路径此前仍在调慢速 3 次点积 + `sqrt` 的 `cosine_distance_avx2`，并且对全量候选做了完整 `sort_by`。新增 `VectorFieldIndex::distance_to_key_fast`（复用 HNSW 节点预存的 `inv_norm` 做单次 AVX2 FMA 点积）配合 `select_nth_unstable_by` Top-K 局部排序后，混合检索延迟大幅跳水。
2. **密集 `node_id` 位图预过滤与 `_mm_prefetch` 向量预取：** 当过滤集比例超过 10% 进入图内遍历时，原先每访问一个 HNSW 节点都要查两次 `HashMap`（`key_to_id` + `filter.contains_key`）。新增 `HnswIndex::search_filtered_by_bitset` 把每次判断压成 1 条位测试指令；同时在 `search_layer` / `search_layer_filtered` 循环内对下一个邻居向量发出 x86_64 `_mm_prefetch` 预取提示，隐藏随机跳图时的 L2/L3 缓存未命中延迟。
3. **`DocMeta` 与 `HnswNode` 紧凑装箱瘦身：** `DocMeta` 此前直接内联了 5 个 `std::collections::HashMap`（即使 `numeric_fields`/`vector_fields`/`multi_vector_fields` 全为空也占 ~304 B/doc），`HnswNode` 也把 `Option<QuantizedVector>`/`Option<Vec<u64>>`/`Option<PQVector>` 全内联在节点内（~104 B/node）。将这些可选字段改为 `Option<Box<...>>`、`DocMeta::fields` 换为 `hashbrown::HashMap` 与 `u32` `doc_len`，并在 `reindex_hash_local` 前置索引前缀检查跳过无关 `hgetall` 后，单文档内存再降 ~306 B，更多元数据得以常驻 L2/L3 缓存。

### 最终 RediSearch / HNSW 成绩单（基线 → 第六轮 vs. Dragonfly）

以下每一项数字均直接取自提交的基准报告（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)，20K × 128D 聚类向量，8 物理核）：

| Search / HNSW 场景（20K × 128D，8 核） | Rudis 基线 | Rudis 第四轮 | **Rudis 第六轮（最终）** | 总提升 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **Full-Text BM25** | 2,083 QPS (13.86 ms) | 21,769 QPS | **24,116 QPS (p50 1.11 ms)** | **11.58×** | 17,046 QPS (1.81 ms) |
| **Pure HNSW KNN-10** | 2,779 QPS (10.57 ms) | 19,742 QPS | **20,304 QPS (p50 1.27 ms)** | **7.31×** | 17,942 QPS (1.70 ms) |
| **Text Pre-Filter KNN-10** | 1,378 QPS (21.19 ms) | 15,647 QPS | **16,353 QPS (p50 1.53 ms)** | **11.87×** | 14,384 QPS (2.10 ms) |
| **TAG Pre-Filter KNN-10（10% 选择率）** | 1,217 QPS (23.60 ms) | 11,585 QPS | **10,462 QPS (p50 2.67 ms)** | **8.60×** | 5,456 QPS (5.63 ms) |
| **Recall@10（100 条查询）** | 99.1% | 99.3% | **99.2%** | — | 73.5% |
| **写入建索引（20K HNSW+TEXT+TAG）** | 1,062 docs/s (18.83 s) | 20,831 docs/s (0.96 s) | **23,577 docs/s (0.85 s)** | **22.20×** | 36,115 docs/s (0.55 s) |
| **内存占用（PSS）** | 12,124 B/doc (251.4 MB) | 4,791 B/doc (111.4 MB) | **3,731 B/doc (90.7 MB)** | **−69.2%** | 2,627 B/doc (103.7 MB) |

最终答卷：Rudis 在 **全部 4 项检索查询上全面领先 Dragonfly v1.39**（BM25 **+41.5%**、Pure HNSW KNN-10 **+13.2%** 且 **Recall@10 99.2% vs 73.5%**、Text+KNN **+13.7%**、TAG+KNN **1.92×**），写入建索引较基线提速 **22.20×**（**23,577 docs/s**，`0.85 s`），总内存 PSS 压至 **90.7 MB**——比 Dragonfly 的 **103.7 MB** 还**少 13.0 MB**。

---

## 安全加固彩蛋：堵死 Lua 沙箱逃逸口（`0f0d483`）

做性能审计往往还能顺带抓出藏在同一个文件里的安全隐患。在复核 `src/scripting.rs` 的 Lua 性能时，我们注意到 `ScriptVm::new()` 初始化虚拟机用的是 `mlua::Lua::new()`——它会默认加载 `StdLib::ALL_SAFE`。

这个名字极具迷惑性。在 Lua 语境里，“safe” 仅表示“不包含会直接破坏 C 内存的 `debug` 库”，**绝不等于“可以安全暴露给多租户数据库客户端”**。尽管 Rudis 事后从全局表里清掉了 `dofile`、`loadfile`、`print` 和大部分 `os`，但 `EVAL` 与 `FCALL` 中依然残留着三个危险入口：

- **`io`（`io.open` / `io.popen`）**：可直接读写宿主机文件或拉起子进程执行 shell 命令。
- **`package`（`package.loadlib` / `require`）**：可加载本地动态链接库。
- **接受二进制字节码的 `load()`**：客户端可喂入手工构造的 Lua VM 字节码，绕过语法检查甚至触发 C 解释器崩溃。

与其事后打地鼠式地删除全局变量，我们改写了 `new_sandboxed_lua()`，直接调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)`，从 C Lua 状态机层面**根本不加载** `IO`、`PACKAGE` 和 `DEBUG` 库，同时包装 `load` 强制仅允许纯文本 `"t"` 模式。新增的端到端测试 `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 覆盖了 `io`、`package`、`require`、`debug`、`os.execute`、二进制 `load` 与 `_G` 篡改等全部逃逸向量，30/30 `e2e_scripting` 测试全绿。

---

## 给系统工程师的几点实践心得

回望这五轮剖析，有四条规律几乎在每一个高性能系统项目里都会反复应验：

1. **先采样，再推演。** 动手前没人能猜到 `flume` 回执通道吃掉了 Pub/Sub 22% 的 CPU，也没人会想到 `QueryAst::FieldScope` 光是重哈希第二份 `HashMap` 就烧掉 BM25 13.7% 的算力。`perf record -e task-clock:u -F 999` 只要十秒钟，而且从不撒谎。
2. **先修算法与架构，再抠 SIMD。** 预计算 `inv_norm` 确实让 HNSW 内循环快了一大截，但真正带来 **13.97×** 写入飞跃、并顺带把所有查询再往上抬一截的，是拆掉那把被遗忘的全局 `RwLock`（第四轮）。
3. **绝不要在稠密整型内循环里付加密哈希和堆分配的税。** 把 `HashSet<usize>` + `SipHash` 换成代际标记表 `VisitedTable`、稠密 `doc_lens` 数组和 `foldhash`，就能把内存受限的内循环变成可预测的 L1/L2 缓存命中。
4. **省内存就是提性能。** 把 2 万文档的检索内存砍掉 **−66.7%**（`251.4 MB → 96.8 MB PSS`），不仅让总内存反超 Dragonfly，更把工作集压进了更快的缓存层级，直接把 `KNN-10` 推过 **21.6K QPS（p50 1.16 ms）**。

---

# 第 10 篇：250ms 在线集群扩缩容、1,024 条带 VLL 事务锁，以及一次真实撕裂读 Bug 复盘


绝大多数 Redis 兼容数据库的基准测试都停留在单节点稳态 `GET`/`SET`。但真实生产集群从不处于永恒稳态：业务高峰需要在线**扩容（Scale-Out `3M → 4M`）**，低谷需要在线**缩容（Scale-In `4M → 3M`）**压缩成本，而跨分片事务（`MULTI/EXEC`）与流水线 `MGET`/`MSET` 始终在后台并发奔跑。

这一篇记录 Rudis `0.1.0` 在集群弹性、跨分片事务和正确性防线上的三个硬核工程里程碑：
1. **250ms 级在线集群扩缩容（`3M → 4M → 3M` 及全主从 HA `3M+3R → 4M+4R`）**：Scale-Out 比 **Dragonfly 快 `3.66×`**（`0.237 s` vs `0.868 s`）、比 **Valkey 快 `106.5×`**；Scale-In 比 **Dragonfly 快 `1.36×`**（`0.225 s` vs `0.306 s`）、比 **Valkey 快 `359.5×`**——以及我们如何把两个藏在写暂停关键路径里的同步 `fsync()` 摘掉，将长尾延迟直接腰斩。
2. **1,024 条带键级 VLL 锁 + 事务流水线折叠（`MULTI/EXEC`）**：跨分片事务跃升至 **`696.3K tx/s`（`P=4`，`3.22×` Dragonfly）** 与 **`1.19M tx/s`（`P=16`，`4.61×` Dragonfly）**。
3. **回归门禁的价值**：发版前全量 E2E + 第二轮安全审计直接拦下一处 100% 可复现的跨分片流水线 `MSET` 撕裂读 Bug 与并行 `EXEC` ACL 绕过隐患。

---

## 1. 在线集群扩缩容：Rudis ASM vs Dragonfly vs Valkey

### 测试环境与方法

三方引擎运行在完全一致的独占物理核（主节点 `[8-15]`，HA 模式副本 `[16-23]`，压测端 `[0-7]`），统一由 [`scripts/benchmark_autoscaling.py`](../../../scripts/benchmark_autoscaling.py) 驱动（接入公共挂死检测模块 [`scripts/bench_watchdog.py`](../../../scripts/bench_watchdog.py)）：

- **数据集：** `100,000 × 1 KB`（~100 MB），均匀分布在 16,384 个槽。
- **在线扩容（`3M → 4M`）：** 加入空节点 `M3`，在持续 50:50 `SET`/`GET` 流量下把 **4,096 个槽（占 25% 键空间 = 24,941 keys / 24.4 MB）** 并发从 `M0/M1/M2` 迁入 `M3`，校验 0 丢数。
- **在线缩容（`4M → 3M`）：** 在持续 50:50 流量下把 `M3` 全部 **4,096 个槽（24.4 MB）** 排空回 `M0/M1/M2` 并下线 `M3`，校验 0 丢数。

### 我们在 Rudis ASM 中定位并消灭的两个隐形瓶颈

首轮实测 Rudis Scale-Out 就已比 Valkey 快 ~93×（`0.270 s` vs `25.25 s`），但对照 Dragonfly 暴露出两个精准短板：
1. **快照步长偏粗（`1 ms / 1 MB`）**：`src/shard.rs` 的 `migration_image_step` 单步最多占用 `io_uring` 事件循环 `1 ms` / `1 MB`，把在线请求 `p99` 顶到 `8.87–12.56 ms`。
2. **写暂停窗口里的同步 `fsync()`**：目标端 `ClusterHub::take_slots()` 与源端 `DONE` 在持 `pause_slots` 写暂停期间各自同步调用了 `save_config()`（每次两次磁盘 `sync_all()` = **40–50 ms** 的 `writes_paused`！），直接卡顿单线程事件循环。

**修复方案（`src/shard.rs`、`src/asm.rs`、`src/cluster.rs`）：**
- 新增 ASM 专用步长预算：`ASM_SAVE_STEP = 250 µs`、`ASM_IMAGE_PIECE_BYTES = 128 KiB`，目标端每应用 32 条导入命令主动 `yield_now()`，把单次事件循环占用压低 `4×`。
- 新增合并式后台异步落盘 `ClusterHub::save_config_async()`：`take_slots()` 与 `DONE` 立刻恢复客户端写入，把 `nodes.conf` 落盘交给后台合并线程——`io_uring` 主线程零 `fsync()` 阻塞。
- handoff 排空循环先自旋 `8 × yield_now()` 再 `sleep(100 µs)`，并开启 `M3 → M0/M1/M2` 三路并发 Scale-In 排空。

### 前后 A/B 与三方实测对比

| 阶段（4,096 槽 / 24.4 MB） | Rudis 优化前 | **Rudis 优化后** | Dragonfly (`DFLYCLUSTER`) | Valkey (`MIGRATE`) |
| :--- | :---: | :---: | :---: | :---: |
| **Scale-Out (`3M→4M`)** | 0.270 s (`90.2 MB/s`)<br>保持 76.2% / p99 8.87 ms / max 33.35 ms | **0.237 s (`102.9 MB/s`)**<br>保持 79.7% / p99 8.05 ms / **max 23.95 ms** | 0.868 s (`28.1 MB/s`)<br>保持 **86.8%** / p99 **3.99 ms** / max 53.21 ms | 25.247 s (`1.0 MB/s`)<br>保持 56.7% / p99 15.37 ms / max 31.01 ms |
| **Scale-In (`4M→3M`)** | 0.508 s (`48.0 MB/s`)<br>保持 74.8% / p99 12.56 ms / max 38.90 ms | **0.225 s (`108.1 MB/s`)**<br>保持 **83.4%** / p99 8.18 ms / **max 18.52 ms** | 0.306 s (`79.5 MB/s`)<br>保持 83.3% / p99 **4.16 ms** / max 55.59 ms | 80.880 s (`0.3 MB/s`)<br>保持 62.0% / p99 13.80 ms / max 32.65 ms |
| **4M 稳态 `memtier` (P16)** | 1,012,227 ops/s | **981,069 ops/s** | 388,221 ops/s | 965,386 ops/s |
| **丢数 / 报错** | 0 / 0 | **0 / 0** | 0 / 0 | 0 / 0 |

### 生产级 HA 全主从在线扩缩容（`3M+3R → 4M+4R → 3M+3R`）

在 8 节点全主从复制（`M0..M3` + `R0..R3`）下同样完成实测验证：
- **HA Scale-Out (`3M3R → 4M4R`)**：`M3 + R3` 加入并建链仅 `0.40 s`，4,096 槽在线迁移并实时同步到新副本 `R3` 耗时 **`0.353 s`（`69.1 MB/s`，吞吐保持 `82.0%`，`p99 6.41 ms`）**，**`M3` 丢数 `0`、`R3` 丢数 `0`**，4M+4R 稳态吞吐 **`1,100,140 ops/s`**。
- **HA Scale-In (`4M4R → 3M3R`)**：排空 4,096 槽回 `M0/M1/M2` 及副本 `R0/R1/R2` 耗时 **`0.248 s`（`98.1 MB/s`，`max 26.00 ms`）**，**主节点丢数 `0`、副本节点丢数 `0`**。
- **多核节点（`3M×4T → 4M×4T → 3M×4T`，12 → 16 核）**：每节点 4 分片并发 ASM 流式传输将 Scale-Out 进一步压低至 **`0.166 s`（`146.5 MB/s`，`150K keys/s`，`p99 7.51 ms`）**、Scale-In 压低至 **`0.159 s`（`152.7 MB/s`，`156K keys/s`，`p99 6.40 ms`）**，0 丢数，稳态集群吞吐 **`1.64M ops/s`**。

---

## 2. 跨分片 `MULTI/EXEC` 突破 1.19M tx/s（反超 Dragonfly 3.22×–4.61×）

在引入无锁 `ShardTxLock`、1,024 条带键级非阻塞 VLL 锁表（`KeyTxLocksGuard`）与每分片 cache-line 隔离的 Dekker 计数器（`KEY_TX_ACTIVE[64]` ↔ `SHARD_TX_ACTIVE`）消除 8 分片护航锁争用后，`perf` 在 `P=4 / P=16` 流水线事务压测下仍显示 **60% CPU 空等在 `IoUringDriver::inner_park`**：同一连接流水线中的多个 `[MULTI, SET, SET, EXEC]` 仍在逐个串行等待跨核 RTT。

**重构方案（`src/connection/tx.rs` & `src/connection/client_loop.rs`）：**
- 新增严格可串行化的 **`try_execute_tx_pipeline_squashed()`**：当流水线由 `>= 2` 个完整的 `[MULTI, <GET/SET/INCRBY>, EXEC]` 组成时，一次性按升序获取全部事务键的 `KeyTxLocksGuard` 与 `XShardKeyWriteGuard`，把 `K` 个事务的全部远程分片命令合并进 **单次跨核 RTT** 并行执行（分片内严格 FIFO，天然保障同 key 读己之写语义）。
- 同步修正 `can_parallel` 与 `try_execute_tx_pipeline_squashed` 仅在 `router.over_maxmemory()` 超限时回退。

**实测结果（8 物理核 `[8-15]`，2 不相交跨分片 key/tx，`unit/multi` TCL 与原子性 E2E 全绿）：**

| 并发 / Pipeline | Dragonfly (8 核) | **Rudis 0.1.0 (8 核)** | Rudis vs Dragonfly |
| :--- | ---: | ---: | :---: |
| **`1c, P=1`** | 4.9K tx/s | **9.2K tx/s** | **`1.88×`** |
| **`8c, P=1`** | 50.0K tx/s | **124.1K tx/s** | **`2.48×`** |
| **`32c, P=4`** | 216.4K tx/s | **696.3K tx/s** | **`3.22×`** |
| **`32c, P=16`** | 257.8K tx/s | **1,188.7K tx/s (1.19M tx/s)** | **`4.61×`** |

---

## 3. 回归门禁抓出的真实 Bug：流水线 `MSET` 撕裂读与 ACL 绕过

发版前跑全量 E2E 与第二轮安全审计直接拦截了两处高危问题：

1. **100% 可复现的跨分片流水线 `MSET` 撕裂读（`test_cross_shard_mget_sees_mset_and_exec_whole_e2e`）：**
   - **根因：** 单条 `MSET` 走 `router.mset_atomic()`（持有 `XShardKeyWriteGuard`），而测试辅助函数发送 `[MSET, PING]` 两命令流水线时，命中了 `src/connection/squash.rs` 的 `write_fast_path && Command::Mset` 分支——**漏拿了 `XShardKeyWriteGuard`**，导致并发 `MGET` 出现 40%–99% 撕裂读。
   - **修复：** 在 1-RTT 折叠路径里用 `folded_mset_guards: SmallVec<[XShardKeyWriteGuard; 4]>` 持锁直至 `flush_remote_batches_for` 完成，增加与待校验 `MGET` 的条带重叠检测；同时将 `KEY_STRIPES` 扩容至 **65,536 条带**（512 KiB，仍用 `u16` 索引）消除生日悖论假冲突，并把 `XSHARD_LOCKFREE_WRITERS` 按核分桶。
   - **结果：** 撕裂读从 `~6,000 / 13,000` 归零至 **`0 / 13,000`（`MSET` 与 `EXEC` 双双 100% 通过）**。
2. **第二轮安全加固：**
   - 在 `src/connection/tx.rs` 的 `can_parallel` 补上 `&& !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)`，封堵 `default` 用户配置自定义 ACL 时的并行 `EXEC` 绕过。
   - 在 `src/json.rs` 增加 `MAX_JSON_PATH_SEGMENTS = 128` 深度上限及单测，防范恶意超深 JSONPath 攻击。

---

---

# 第 11 篇：Search 向量检索引擎、Thread-per-Core Pub/Sub 与自动驾驶式 Auto-Tune


前 10 篇拆解了 Rudis 的核心底座：`io_uring`、40 字节 `RudisFlatTable`、无 `fork()` 快照、集群热扩缩容、NVMe 分层与分段事务锁。而在真实生产环境里，还有三大高频子系统——它们在单线程 Redis/Valkey、Dragonfly 与 Thread-per-Core Rust 引擎之间的架构分叉同样巨大：

1. **全文检索与混合向量搜索（`FT.*` / HNSW / 乘积量化 PQ / 语义缓存）**（`src/search.rs`、`src/vector.rs`）
2. **Thread-per-Core Pub/Sub 与 Redis 7 分片消息（`PUBLISH` / `PSUBSCRIBE` / `SPUBLISH`）**（`src/pubsub.rs`、`src/router.rs`）
3. **自动驾驶式运维底座（硬件感知 Auto-Configure、`AUTOTUNE`、`TS.*` 自监控时序库与零开销 `AUTOTUNE DIAGNOSE`）**（`src/autoconfig.rs`、`src/autotune.rs`、`src/timeseries.rs`）

下面我们把每个子系统的内部实现、与 Redis/Valkey/Dragonfly 的设计差异，以及背后明确的性能与内存取舍全部摊开讲透。

---

## 1. 全文检索与向量引擎（`src/search.rs`、`src/vector.rs`）

### Rudis vs. RediSearch vs. Dragonfly Search 的设计差异

| 设计维度 | RediSearch（C 模块） | Dragonfly Search | Rudis（`src/search.rs` + `src/vector.rs`） |
|---|---|---|---|
| **集成方式** | 外部 C 动态模块（`RM_*` API + 全局锁） | 原生 C++ 分片索引 | **原生 Rust** 直接编译进引擎，零 FFI / 模块边界开销 |
| **索引分区** | 单一全局倒排 + HNSW 索引（需互斥锁保护） | Shard 本地倒排 + HNSW，查询扇出合并 | **Shard 本地** 倒排 + HNSW / Flat / PQ 索引，多核并行扇出 + Top-K 归并 |
| **向量精度类型** | `FLOAT32`、`FLOAT64`、`FLOAT16`、`BFLOAT16` | `FLOAT32` | **`FLOAT32`、`FLOAT64`、`FLOAT16`、`BFLOAT16`、`INT8`、`UINT8`** |
| **向量内存压缩** | 原始浮点向量（内存极贵） | 原始浮点向量 | 内置 **标量量化（`INT8`）+ 乘积量化（`PQVector`，内存省 8×–32×）** |
| **大模型语义缓存** | 需业务层 / LangChain 外部拼接 | 外部实现 | **原生一等公民 `SEMANTIC.*` 命令族**（内置 TTL 与 Scope 隔离） |

### 一次混合 `FT.SEARCH` 是如何并行执行的

当写入匹配某个索引 `PREFIX` 的 key（`HSET` 或 `JSON.SET`）时，**归属该 key 的 shard 在本核原地更新**本地倒排索引（支持 BM25 词频打分的 `Text`、有序区间 `Numeric`、标签集合 `Tag`）和本地向量索引（`HnswIndex` / `FlatIndex` / `ProductQuantizer`），**零跨核加锁**：

```text
FT.SEARCH idx "(@region:{us-west} @price:[10 50])=>[KNN 10 @vec $BLOB]"
   │
   ├──► Shard 0：本核过滤 Tag/Numeric -> 本核 HNSW 找 Top-10
   ├──► Shard 1：本核过滤 Tag/Numeric -> 本核 HNSW 找 Top-10
   │      ...（全部 N 个物理核并行执行）
   └──► Shard N-1：本核过滤 Tag/Numeric -> 本核 HNSW 找 Top-10
           │
           ▼
   协调核归并 N × 10 候选集 -> 输出精确全局 Top-10
```

### 关键取舍（Trade-offs）

- **为什么选「Shard 本地索引 + 扇出归并」，而不是维护一张全局 HNSW 图？**
  - **收益**：索引写入吞吐随物理核数线性扩展（零全局写锁），而且每次 `FT.SEARCH` 天然利用全部物理核并行扫图，大数据集查询延迟大幅下降。
  - **代价**：为保证全局 Top-K 精确召回，每个 shard 都要返回本地 Top-K（而不是 $K/N$），因此在极小数据集（`< 1,000` 文档）上会多付出约 15–30 µs 的跨核扇出开销。
- **为什么内置乘积量化（`ProductQuantizer` + k-means 码本）？**
  - 一条 1,536 维 `FLOAT32` 向量裸存要 **6,144 字节**，1,000 万条就是 **61.4 GiB**。切成子向量并量化到 8-bit 聚类中心（`PQVector`）后，向量内存直接压低 **8×–32×**，查询期用非对称距离查表（ADC）保持 >90% 召回率，让单机轻松扛下千万级向量检索。

---

## 2. Thread-per-Core Pub/Sub（`src/pubsub.rs`、`src/router.rs`）

### 核心难题

在单线程 Redis/Valkey 里，`PUBLISH` 只需查一张全局哈希表 `pubsub_channels` 并把帧写进同线程的所有订阅者 socket。

但在 **Shared-Nothing Thread-per-Core** 架构里，发布者可能落在 Shard 0，订阅者却挂在 Shard 3 和 Shard 7。两种直觉方案都会踩坑：
1. **每次 `PUBLISH` 无脑广播全部 shard**：哪怕只有 1 个 shard 有订阅者也要唤醒全部 $N$ 个核，核数越多越慢；
2. **用一把全局 `RwLock<HashMap>` 管订阅表**：每次订阅/取消/发布都在跨核抢缓存行，彻底破坏无锁架构。

### Rudis 的解法：分段无锁存在位图（Striped Presence Bitmask）+ Shard 本地订阅表

每个 shard 的订阅表（`PubSubHub.channels` / `.patterns` / `.shard_channels`）保持 **100% 线程本地 `RefCell`（零锁）**。同时维护一张极小的**分段原子存在位图**，让发布者用 1 次原子读精准跳过没有任何订阅者的 shard：

```text
PUBLISH "orders:us" payload   （到达 Shard 0）
   │
   ├── 1. 哈希频道名 -> stripe = hash("orders:us") & (STRIPES - 1)
   ├── 2. 读 1 个原子 u64：mask = CHANNEL_PRESENCE[stripe] | PATTERN_PRESENCE
   │      假设 mask = 0b0000_1000_0001（只有 Shard 0 和 Shard 7 有订阅者！）
   ├── 3. 在 Shard 0 本地投递（Bytes 引用计数零拷贝）
   └── 4. 仅向 Shard 7 发一条 SPSC mailbox 消息！
          （Shard 1, 2, 3, 4, 5, 6 完全不被唤醒！）
```

而对于 **Redis 7 分片消息（`SPUBLISH` / `SSUBSCRIBE`）**：
- 频道直接绑定到唯一哈希槽（`CRC16(channel) % 16384`）→ **点对点直达单个归属 shard**，连位图都不扫、零扇出、且与 `PSUBSCRIBE` 模式匹配完全隔离。

### 关键取舍（Trade-offs）

- **允许极少误报，绝不漏发、绝不加锁**：因为存在位图按哈希分段，两个无关频道偶发撞在同一分段时，最多多唤醒 1 个空跑的 shard 检查一下，**绝对不会丢消息**（0 漏报）。
- **通配符订阅（`PSUBSCRIBE`）**：通配符无法按精确频道名哈希，因此用独立的单字 `PATTERN_PRESENCE` 按 shard 标记“该核是否存在模式订阅者”——只要某核没有 `PSUBSCRIBE` 客户端，依然 1 次原子读直接跳过。

---

## 3. 自动驾驶式运维：Auto-Configure、`AUTOTUNE`、`TS.*` 与零开销 `AUTOTUNE DIAGNOSE`

传统 Redis/Valkey 启动时默认 `maxmemory 0`、不做物理核/SMT/NUMA/网卡中断感知、也不带内置时序自监控；上线前运维必须手工算核、避开超线程、给网卡留中断核、调 `somaxconn`/`RLIMIT_NOFILE`，排障还得额外搭一套 Prometheus + Grafana。

Rudis 直接把「自我配置 + 自我监控 + 自我调优 + 自我诊断」做进了引擎本身：

| 能力 | 模块 | 自动完成的工作 |
|---|---|---|
| **硬件感知 Auto-Configure**（默认开启） | `src/autoconfig.rs` | 自动探测物理核 vs. SMT 超线程、NUMA 节点、`/proc/interrupts` 中断最忙的核、`sched_getaffinity` 与 cgroup v1/v2 CPU/内存上限。严格绑定独立物理核、优先单 NUMA 节点紧凑排布、自动把中断最忙的物理核让给 OS/网卡；每 shard 自动启用 Linux `MPOL_PREFERRED` 本地 NUMA 内存分配、监听 socket 自动设 `SO_INCOMING_CPU` + `somaxconn` backlog + 提升 `RLIMIT_NOFILE`；若用户传入明显不合理的 `--threads`/`--maxmemory`，打 `WARNING` 日志并自动覆写为安全最优值。 |
| **内置 `TS.*` 自监控时序库** | `src/timeseries.rs` | 每秒自动把 10 项核心指标（`rudis:metrics:ops_per_sec`、`mem_pressure_pct`、`evicted_per_sec`、`hit_ratio_pct`、`connected_clients`、`slowlog_delta` 等）写入标准 RedisTimeSeries 序列，既可直接用 `TS.QUERYINDEX source=rudis` / `TS.MRANGE` 自查，也可直接对接 Grafana Redis 插件或 Prometheus `/metrics`。 |
| **闭环 Auto-Tuning** | `src/autotune.rs` | 支持 `off \| observe \| suggest \| auto` 四档安全模式，内置防抖 + 30s 冷却 + 审计历史（`AUTOTUNE HISTORY`）。提供 6 类同步写 `WARNING` 日志的异常告警，以及 5 条闭环调优规则（`hot-key-cache`、`hot-slot-rebalance`、`cross-shard-spin`、80% 内存压力自动开启自适应 LZF `string-compression`、88% 内存压力温和下调 NVMe `tiered-offload-threshold`）。 |
| **零热路径开销慢查询自诊断** | `src/slowlog.rs` + `src/autotune.rs` | 仅在耗时跨过 `slowlog-log-slower-than` 的极少数慢路径触发（**正常快路径 0 ns 额外开销**），自动归因 7 类根因（`O_N_FULL_SCAN`、`LARGE_BATCH_OR_PAYLOAD`、`LUA_SCRIPT_EXECUTION`、`MULTI_KEY_CROSS_SHARD`、`MEMORY_PRESSURE_EVICTION`、`HIGH_CONCURRENCY_CONTENTION`、`EVENT_LOOP_OR_OS_STALL`）并给出优化建议，通过 `AUTOTUNE DIAGNOSE` 和结构化 `AUTOTUNE REPORT` JSON 输出。 |

`AUTOTUNE REPORT` 输出的结构化 JSON 同时囊括硬件拓扑、60 秒指标窗口、异常告警、调优审计与慢查询根因汇总——既能直接给运维/仪表盘消费，也为后续接入本地小模型（SLM）做一键智能诊断做好了标准接口。

### Release 实测数据（自适应 LZF 压缩与 Valkey 在线迁移）

- **自适应 LZF 大字符串压缩（`100,000 × ~1 KiB` 真实 JSON，4 线程，release 构建）：**

| 模式 | `used_memory` | 进程 RSS | `SET 100K` | `GET 10K` |
|---|---:|---:|---:|---:|
| `string-compression no`（默认） | 105.97 MiB | 134.32 MiB | 0.721 s | 46.2 ms |
| `string-compression yes`（或内存 `>=80%` 自动开启） | **20.34 MiB（−80.8%）** | **47.77 MiB（−64.4%）** | 0.810 s | **49.9 ms** |

- **Valkey 在线零停机迁移（`201,208` keys / `132.58 MB`，8 线程，release 构建，流式增量 RDB，`scripts/test_valkey_migration.py`）：**
  - **Valkey → Rudis**：全量同步 **`0.201 s`（658.9 MB/s，1.06× 反超 Dragonfly）**，切主 **`0.39 ms`**（比 Dragonfly `29.20 ms` 快 **75×**），并发在线写 **0 丢失**，反向复制回滚通过。
  - **Valkey → Dragonfly**：全量同步 `0.214 s`（`620.7 MB/s`），切主 `29.20 ms`，并发在线写 0 丢失。
  - 放大到 **501,344 keys / 332.91 MB**：Rudis **`0.536 s`（620.6 MB/s）**、切主 **`0.23 ms`** vs. Dragonfly `0.528 s`（`630.9 MB/s`）、切主 `20.53 ms`（切主快 **89×**）。

---

# 第 12 篇：无全局锁 Lua 沙箱、Streams、原生 JSON / 概率数据结构与流式增量 RDB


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
| **多分片 `EVAL`** | 单线程天然原子 | 跨 shard 全局同步屏障 | **无护航 VLL 键级条纹锁**（`KeyTxLocksGuard`，8 核 **89K/s**，**7.00× 反超 Dragonfly**） |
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
  - **Valkey → Rudis 零停机迁移（201K keys / 132.6 MB，8 线程 release）**：从 **`0.331 s`（400.6 MB/s）** 提速至 **`0.201 s`（658.9 MB/s，1.06× 反超 Dragonfly）**，切主 **`0.39 ms`（快 75×）** 且通过反向复制回滚验证；
  - **Rudis → Rudis 全量同步（200K × 512 B / 112.5 MiB，8T→8T release）**：流式增量 `PSYNC2` 从 `0.257 s`（436.5 MiB/s）跃升至 **`0.159 s`（707.3 MiB/s，+62%）**，Shard-to-Shard 原地直载 `DFLY FLOW` 从 `0.400 s`（280.7 MiB/s）提速至 **`0.301 s`（374.2 MiB/s，+33%）**。
