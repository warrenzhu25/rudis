> **语言：** [English](../how-rudis-works-internally-full.md) | **中文**

# Rudis 内部原理深度解析（全 8 篇合集）

*全系列 8 篇合并版。分篇阅读请见 [README.md](README.md)。*

---

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

假设你租了一台 32 核 AMD EPYC 云主机，把一个 Redis 兼容服务器绑在 16 个物理核上，再用另外 16 个物理核跑 `memtier_benchmark`（64 连接、pipeline 深度 16）。如果被测对象是开启 `--io-threads 16` 的 Valkey 9.2，你会看到一个耐人寻味的现象：`GET` 能跑到 131 万 QPS，但 `SET` 却卡死在 **563,486 ops/sec**——15 个核忙着收发包和解析协议，但所有写命令依然挤在唯一一条主线程里排队。

这正是 Redis 生态里最经典的架构张力。单线程事件循环成就了 Redis 最迷人的特性：任意多 key 命令（`MGET`、`MSET`、`MULTI/EXEC`、Lua）天然原子，因为根本没有第二个线程在跑。可一旦你想让 16 个甚至 64 个核同时执行命令，就必须在两条艰难路线里二选一：要么给共享哈希表加锁（然后眼睁睁看着 cache line 在核间来回颠簸，吞吐崩盘），要么把 keyspace 彻底切分，让每个核独占一份数据、核间只通过消息通信。

Rudis 选择了第二条路：基于 Rust 与 Linux `io_uring` 的 **Shared-Nothing、Thread-per-Core 架构**（思路类似 Seastar 和 Dragonfly），同时完整保留标准 Redis 协议栈（`RESP2`/`RESP3`、`PSYNC2` 与 Redis Cluster）。作为系列开篇，这篇文章会带你走一遍 Rudis 单个核心如何靠 Rust 类型系统做到编译期无锁隔离，完整跟踪一条混合 pipeline 请求如何穿越跨核 Mesh，逐行拆解把跨 shard `MSET` 从 **−98% 吞吐暴跌** 里救回来的 4-atomic 乐观 seqlock，并坦诚分析 16 核实测里 Rudis 赢在哪、又在哪些场景下依然要付跨核税。

---

## 吃满 16 核的三条路线

在钻进 Rudis 源码之前，先把三大现代引擎放在同一张桌子上看清楚——它们各自对现代多核硬件的“昂贵操作”做了截然不同的押注。

| 维度 | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **执行模型** | 1 个命令主线程 + N 个 I/O 线程 | Shared-nothing C++ 协程（Helio）+ `io_uring` | Shared-nothing Rust 异步任务（Monoio）+ `io_uring` |
| **连接均衡** | 主线程 `accept()` 后轮询分给 I/O 线程 | 每线程 `SO_REUSEPORT` | 每核 `SO_REUSEPORT`（Linux 内核四元组哈希） |
| **跨核 RPC** | 无（单线程拥有全部 key） | Proactor 协程消息 + VLL 锁 | 无锁点对点 SPSC 环形通道 Mesh + `remote_batches` 聚合 |
| **跨 Shard `MGET`/`MSET`** | 天然串行 | 全触达 shard 获取 VLL 锁 | 4-atomic 乐观 seqlock（`XShardWriteGuard`）+ VLL 兜底 |
| **复制协议** | 单连接 `PSYNC` + 双通道 | 自研每 shard `DFLY FLOW` | 标准 Redis `PSYNC2` + 双通道（另兼容主端 `DFLY FLOW`） |

Valkey 押注的是极致简单与零跨核延迟：只要业务偏读，或者写压力没打满单核上限，Valkey 不必为任何请求支付跨线程跳转开销。Dragonfly 押注的是 C++ 共享无状态协程、VLL 轻量锁以及自研的分片复制流。Rudis 走了第三条路：Rust + Monoio `io_uring` 共享无状态核心、激进的按 shard pipeline 聚合（把 N 条命令压成一次并行扇出）、无锁跨 shard `MSET`，并且不另起炉灶，继续保持与标准 Redis `PSYNC2` 及 Cluster 生态的线级兼容。

---

## 单个 Rudis 核心的内部解剖

Rudis 启动时（`src/server.rs`），会拉起 `N` 个 OS 工作线程（`--threads`，默认 `min(可用核数, 8)`），并将线程 `i` 死死绑在物理核 `i` 上。从那一刻起，每个核心就像一台独立运转的微型数据库，拥有自己的事件循环、监听套接字与 keyspace 切片。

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

三个关键设计让这套架构在 Rust 里格外干净。

**第一，接入层没有任何中心调度者。** 每个核心各自在 6379 端口绑定自己的 `SO_REUSEPORT` TCP socket（开启 `--unixsocket` 时共享 Unix 域套接字，Linux 下路径超 `SUN_LEN` 时通过 `/proc/self/fd` 绕过长度限制）。内核按客户端四元组哈希直接唤醒目标核心的 `accept`，彻底消灭中心 accept 线程瓶颈。

**第二，每核运行线程本地的 Monoio `io_uring` Reactor。** 与 Tokio 的 work-stealing 调度器不同（Tokio 要求所有 Future 和状态满足 `Send + 'static`，倒逼代码写满 `Arc<Mutex<...>>`），Monoio 严格单线程绑核，每个客户端连接都是 `monoio::spawn` 出来的 `!Send` 异步任务。由于 `LocalDb` 被包在 `Rc<RefCell<LocalDb>>` 里而非 `Arc<RwLock<...>>`，**Rust 编译器在编译期就静态杜绝了任何其他线程碰触本核哈希表、NVMe 分层文件或 Pub/Sub 表的可能**——热路径上零锁、零原子操作、零数据竞争隐患。

如果部署环境不支持 `io_uring` 怎么办？比如 Docker 默认的 seccomp 配置会拦截 `io_uring_setup` 并返回 `EPERM`，或者宿主机内核较老。Rudis 启动时会探测一次 `io_uring`，失败则所有核心自动降级为 Monoio 的 `epoll` 驱动并在启动横幅里明确打印提示。这套降级路径不仅在 CI 里通过注入 `EPERM` 专项验证，也随每次发版的 Docker 实机冒烟测试跑通。

**第三，路由时算一次哈希，带着哈希值跨核。** Core 0 收到一条涉及 `key` 的命令时，`Router::target_shard_and_hash(key)` 一次性算出 64 位哈希 `h`（若含 Redis Cluster `{hash_tag}` 则只哈希 tag 部分）并算出归属分片 `target = shard_for_hash(h)`。有 `1/N` 概率命中本核，直接同步借用 `local_db` 在纳秒级完成；其余 `(N-1)/N` 的请求会把 `(slot, key_hash, Command)` 压进发往 Core `target` 的专属 SPSC 环形队列，等待对方返回一个 64 字节栈上 `CompactResp`。把 `key_hash` 一并传过去，目标核心就能直接跳进 SIMD 桶探测，不必重复做一次哈希计算。

---

## 跨核税，以及 Pipeline Squashing 如何把它打平

16 核机器上，**每 16 条单 key 命令里就有 15 条落在非归属核**。如果客户端发来一条 16 个命令的 pipeline，Rudis 傻傻地逐条发跨核消息，入口核就要白白承受 15 次队列唤醒、15 次 cache-line 同步和 15 轮异步 poll——那样跑出来一定比 Valkey 慢。

Rudis 的破局武器藏在 `src/connection/client_loop.rs` 和 `src/connection/squash.rs` 里：**把整次 socket 读到的所有命令压成一次并行扇出**。

我们拿一条真实到达 Core 0 的 5 命令混合 pipeline 来一步步走一遍：

```text
[0] SET user:101 "alice"       -> 归属 Shard 3
[1] MGET k:a k:b k:c           -> k:a 在 Shard 3, k:b 在 Shard 1, k:c 在 Shard 0
[2] DEL tmp:1 tmp:2            -> tmp:1 在 Shard 1, tmp:2 在 Shard 3
[3] GET user:101               -> 归属 Shard 3
[4] INCR hits                  -> 归属 Shard 0
```

首先，`client_loop.rs` 在一次循环内把 socket 缓冲区里的数据全部排空（上限 `MAX_DRAIN_BATCH_CMDS = 1024` 条命令或 `MAX_DRAIN_BATCH_BYTES = 1 MiB`），一次性解析出全部 5 条命令。只要这批里没有事务、阻塞或控制类命令（`!has_special`），就直接进入 `try_squash_pipeline`。

接着 `squash.rs` 线性扫一遍这 5 条命令，维护一个回复槽数组 `responses: Vec<CompactResp>`，以及每个目标 shard 一个可复用的 `remote_batches[target_shard]`：

1. **`[0] SET user:101 "alice"`** 归属远端 Shard 3。Core 0 并不立刻发送，而是把 `(slot=0, hash, Command::Set { ... })` 推进 `remote_batches[3]`，并标记 Shard 3 有待发任务。
2. **`[1] MGET k:a k:b k:c`** 横跨三个 shard。`squash.rs` 不会为它另起一轮 RPC，而是**直接折叠进同一批**：它在 `responses[]` 末尾多开 3 个临时槽（`5, 6, 7`），并在 `folded_mgets` 记下 `(orig_idx=1, start=5, len=3)`。其中 `k:c` 在 Core 0 本地，当场读表写入 `responses[7]`；`k:a` 和 `k:b` 则拆成普通 `Command::Get`，分别塞进 `remote_batches[3]`（槽 5）和 `remote_batches[1]`（槽 6）。
3. **`[2] DEL tmp:1 tmp:2`** 用完全相同的折叠套路：在尾部开 2 个临时槽（`8, 9`），在 `folded_int_sums` 记下 `(orig_idx=2, start=8, len=2)`，把两条单 key `Del` 分别塞进 `remote_batches[1]` 和 `remote_batches[3]`。
4. **`[3] GET user:101`** 追加进 `remote_batches[3]`（槽 3）——正好排在 `[0] SET user:101` 后面！
5. **`[4] INCR hits`** 命中 Core 0 本地，直接同步执行写入 `responses[4]`。

循环结束时，Core 0 调用 `flush_remote_batches`：**总共只有两条批量消息**并行离开 Core 0——一条发给 Shard 1（打包了 2 条命令），一条发给 Shard 3（打包了 4 条命令）。这里有个很关键的正确性保证：为什么 `[3] GET user:101` 一定能读到 `[0] SET user:101` 刚写的 `"alice"`，中间不需要插同步屏障？因为每对核心之间的 SPSC 队列**严格 FIFO**，Shard 3 会严格按 `remote_batches[3]` 里的顺序依次执行这 4 条命令。

等 Shard 1 和 Shard 3 返回后，Core 0 把 `folded_mgets` 对应的 `responses[5..8]` 拼成 RESP 数组写回 `responses[1]`，把 `folded_int_sums` 对应的 `responses[8..10]` 求和写回 `responses[2]`，再把 `responses[0..5]` 编码进一整块连续写缓冲，通过一次 `io_uring` `write_all` 发回客户端。5 条跨 3 个核的命令（含两条多 key 命令），最终只花了 **1 次并行跨核往返 + 1 次 socket 写系统调用**。

正是这套折叠机制，让 Rudis 在 16 核下把 10-key `MGET` 推到 **1,021,404 ops/s**（领先 Dragonfly v2.1 **+141.2%**、领先 Valkey 9.2 **+189%**），10-key `DEL` 达到 **851,234 ops/s**（领先 Dragonfly v2.1 **+111.1%**）。

---

## 拯救 −98% 吞吐暴跌：4-Atomic 跨 Shard 乐观 Seqlock

Pipeline 聚合解决了常规批处理，但独立的跨 shard `MSET` 和 `MGET` 还有一道硬语义要求：**快照隔离**。如果客户端 A 执行 `MSET k1 new1 k2 new2`（`k1` 在 Shard 0、`k2` 在 Shard 1），并发执行 `MGET k1 k2` 的客户端 B 绝不能读到 `(new1, old2)` 这种撕裂中间态。

第一版实现里，我们沿用了 Dragonfly 的 VLL 思路：无论是 `MGET` 还是 `MSET`，都先去拿所有触达 shard 的 VLL 锁。正确性满分，性能却是一场灾难——高并发下每个 10-key `MSET` 几乎都要碰遍所有 shard，结果所有 `MSET` 互相排队串行化，**吞吐直接暴跌 98%**。

破局的洞察其实很朴素（`src/router.rs:456-520`）：`MSET` 之间根本没必要互相加锁串行（不相交 key 的并发 `MSET` 彼此独立，而 Redis 对无同步的并发写本就不承诺顺序）。真正需要保护的只有一件事：**让 `MGET` 知道自己读的过程中有没有撞上跨 shard 写**。这恰好是经典 **乐观 Seqlock** 的主场，再配一个防饿死的 VLL 兜底即可。

下面是 `src/router.rs` 里的核心 4-atomic 协议源码：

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

请特别留意 `lock_free()` 头两行的顺序——**如果把这两行颠倒，就会引入一个经典的并发竞态**。写端**先**用 `SeqCst` 递增 `XSHARD_LOCKFREE_WRITERS`，**再**用 `SeqCst` 读取 `XSHARD_LOCKED_READERS`；而退化到加锁读的 `XShardLockedRead::begin()` 正好做完全对称的镜像操作：**先**用 `SeqCst` 递增 `XSHARD_LOCKED_READERS`，**再**循环等待 `XSHARD_LOCKFREE_WRITERS == 0`（每轮用 `monoio::time::sleep(20 µs)` 异步让出，绝不阻塞事件循环）。

这是一个标准的 Dekker store-then-load 内存序屏障：在 `SeqCst` 全序保证下，绝对不可能出现“读端以为在途无锁写已经归零，同时一个新无锁写又刚好绕过 `XSHARD_LOCKED_READERS == 0`”的漏网之鱼。要么写端看到 `XSHARD_LOCKED_READERS > 0` 主动退回拿 VLL 锁，要么读端看到 `XSHARD_LOCKFREE_WRITERS > 0` 乖乖等这个写守卫 `Drop`。

于是稳态下 `XSHARD_LOCKED_READERS == 0` 时：
- 并发 `MSET` 全走 `lock_free()`，进出各递增一次 `XSHARD_EPOCH`，**全程零 shard 锁**，随核数线性扩展；
- `MGET` 在并行拉取前后各读一次 `(XSHARD_EPOCH, XSHARD_WRITERS)`，只要 `writers_before == 0 && epoch_before == epoch_after`，一次往返即获得线性一致快照；
- 只有连续撞车 `XSHARD_READ_ATTEMPTS`（3 次）时，`MGET` 才短暂进入 `XShardLockedRead::begin()` 排空无锁写，并按规范 shard ID 顺序拿 VLL 锁（杜绝死锁），保证写洪峰下读请求绝不会饿死。

---

## 深潜 `MGET` 与 `MSET`：为什么 Rudis 比 Dragonfly 快 +141%

在 16 核基准测试里，`MGET 10 random keys, pipeline 8` 是 Rudis 拉开最大身位的一项：**1,021,404 ops/s 对比 Dragonfly v2.1 的 423,544 ops/s（+141.2%）** 以及 Valkey 9.2 的 352,942 ops/s（+189%）。这绝不是编译参数的偶然，而是因为 Rudis 为 `MGET` / `MSET` 设计了**双层执行路径**（`src/connection/squash.rs` 与 `src/router.rs:2387-2755`），并在热路径上刻意省掉了昂贵的事务协调开销。

### 路径 A：Pipeline 场景的全局折叠（`src/connection/squash.rs`）
先看 `MGET 10 random keys, pipeline 8` 实际往网卡上放了什么：单次 TCP `read()` 会一次性送来 **8 条 `MGET` = 80 个随机 key**，分散在 16 个 shard 上。

如果引擎按“每条命令一个多 shard 事务协调器”来做，这 8 条 `MGET` 就会裂变成 **8 个独立多 shard 事务**：分配 8 个协调器、跑 8 轮锁/屏障调度、发约 `8 × 8 = 64` 条跨核消息、等 8 次独立完成屏障。

Rudis 的做法正好相反：`try_squash_pipeline` **直接把整批 8 条 `MGET`（80 个 key）打平折叠进同一套 `remote_batches[0..16]`**。本地 key 立刻在入口核就地查完，远端 key 按目标 shard 合并后，整批 8 条 `MGET` **最多只发 15 条批量消息**，共享**唯一一次跨核往返等待**！

### 路径 B：独立 `MGET`/`MSET` 的零拷贝 Scatter-Gather（`begin_mget_resp` / `begin_mset`，`src/router.rs`）
哪怕客户端发的是单条无 pipeline 的 `MGET`/`MSET`（或走 `write_mget_resp_atomic` / `mset_atomic`），Rudis 也把执行拆成非阻塞的**派发阶段**（`begin_mget_resp` / `begin_mset`）与**收尾阶段**（`finish_mget_resp` / `finish_mset`），把每一微秒都压榨干净：

```text
入口 Core 0：收到单条 MGET k0..k9
  1. 单 shard 快路径？ --> 全部命中本核：0 channel 操作，直接写进 `out`
  2. 从线程本地 `mget_batch_pool` 借出分桶数组（0 Vec 分配）
  3. 从池中借出 `MgetDescriptor { results: [UnsafeCell<Option<Bytes>>; N], remaining: AtomicUsize }`
  4. 向触达的远端 shard 非阻塞发射 `ShardMessage::ScatterMget`
  5. 立刻在 Core 0 执行 `local_keys`（与远端 shard 真正并行重叠！）
  6. `wait_completed(cross_shard_spin(), &notify_rx)`（先极短自旋再决定是否挂起）
  7. 每个远端 shard 直接把结果写进各自不相交的 `descriptor.results[idx]` 槽（0 合并拷贝！）
  8. 线性序列化 `descriptor.results[0..N]` 到 `out`，归还 descriptor 与分桶数组回对象池
```

五个工程细节叠加出惊人差距：

1. **不相交槽位零拷贝写回（`UnsafeCell<Option<Bytes>>`）**：远端 Shard 4 查完自己的 2 个 key（假设原位置为 `2` 和 `7`）后，**不分配任何回包 `Vec`**，直接把 `Option<Bytes>` 写入 `descriptor.results[2]` 与 `descriptor.results[7]`，再以 `Release` 语义递减 `remaining`（`finish_shard()`）。协调核看到完成标志（`Acquire`）后直接顺序读取 `results[0..total_keys]`，零中间拷贝。
2. **本地查表与远端 RPC 重叠执行**：Core 0 先把所有 `ScatterMget` / `ScatterMset` 全部发出去，再回过头查自己的 `local_db`。等 Core 0 查完本地 key，远端 shard 早就同步跑完一大半了。
3. **自旋优先于挂起（`cross_shard_spin()`）**：一次核间 SPSC 往返只要 ~1–3 µs，如果立刻把异步任务挂起到 channel/futex 上，唤醒开销比查表本身还大。`wait_completed` 先短暂自旋，绝大多数情况下连一次异步唤醒都不用付。
4. **全链路线程本地对象池**：`mget_batch_pool`、`mget_keys_pool`、`mset_batch_pool`、`MgetDescriptor` 与通知 channel 全部在入口核复用，单条命令几乎零堆分配。
5. **常规路径彻底绕开 VLL 事务调度器**：Dragonfly 的多 shard `MGET`/`MSET` 每次都要走通用 VLL `Transaction` 框架（建事务对象、跨核调度 hop、操作每 shard 的 `IntentLock` 表）；而 Rudis 靠 `XShardWriteGuard` 在绝大多数场景下 **100% 无锁直通**，只有连续 3 次撞上并发跨核写才退回 VLL 锁。

**坦诚说明取舍**：在 Rudis 的无锁 `mset_atomic` 路径下，两个不同客户端未同步并发执行且 key 重叠的 `MSET` 之间不保证严格串行顺序（但 `MGET` 依然绝不会看到撕裂的半个 `MSET`）。这与 Redis 本身对无同步并发写的契约一致；若业务需要写写强序，用 `MULTI/EXEC` 或 `{hash_tag}` 同分片即可。

---

## 16 核真实基准：赢在哪，又输在哪

以下数据来自 `scripts/benchmark_multicore_suite.py` 在 AMD EPYC 7B13 虚拟机上的实测（服务端 16 物理核、压测端 16 物理核、关闭超线程干扰、64 连接、1 KB value、3 轮 5 秒交错中位数），对比最新 **Dragonfly v2.1** 与 **Valkey 9.2.0**（`--io-threads 16`）：

| 负载（16 核） | Rudis | Dragonfly v2.1 | Valkey 9.2.0 | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, 无 pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, 无 pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 随机 key, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 随机 key, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

*（顺带一提：早期 README 曾拿 Dragonfly v1.39 做对比，而 v1.39 对 >64 B 的 pipeline `GET` 有慢路径，夸大了 Rudis 的领先幅度。换用 Dragonfly v2.1 重跑后，上面 +47.3% 才是真实差距。）*

同样值得摊开来说的是 Rudis 目前**没赢**的两个角落：

1. **8 核下的无 pipeline `SET` 与 10-key `DEL`**：Valkey 9.2 小幅反超 Rudis。核数较少且没有 pipeline 摊薄跨核开销时，Valkey 单主线程零跳转的优势非常实在。
2. **8 核下的 64 KB–256 KB 大 value `SET`**：Rudis 处于 Valkey 的 **0.82×–0.88×**。原因是 128 KB 的报文从 Core 0 进来，在 Core 0 的 jemalloc arena 分配成 `Bytes`，再传到归属 Core 5 最终释放——7/8 的写入都要承受一次跨线程 jemalloc `free`。但当 payload 放大到 **4 MB**（例如 vLLM KV-Cache 块），纯内存带宽压过分配器开销，Rudis 反超 Valkey（**5.26 GB/s vs. 5.03 GB/s，1.05×**）。

---

## 一个容易被忽略的连接层内存陷阱

在排查 Redis 官方 `unit/lazyfree` 30% 偶发失败时（它的另一半故事在下一篇 `slowlog` 泄漏里），我们在 `client_loop.rs` 顺藤摸瓜抓出了一个隐蔽的缓冲驻留问题。

客户端发一条 1.04 MiB 的 `SADD` 时，连接的 `BytesMut` 读缓冲会自动翻倍到 2 MiB；解析完命令调 `buf.split_to(1.04 MiB)` 后，连接上还剩 **984 KiB** 空闲容量。批次结束时，收缩逻辑检查的是：

```rust
if buf.capacity() >= QUERY_BUF_KEEP_BYTES { /* 丢弃并换回小缓冲 */ }
```

因为当时 `QUERY_BUF_KEEP_BYTES` 设的是 `1 MiB`，`984 KiB < 1 MiB` 刚好从阈值底下溜了过去——凡是收过一次 1 MiB 大命令的连接，之后哪怕彻底空闲也会一直钉着近 1 MiB 内存不还！把 `QUERY_BUF_KEEP_BYTES` 降到 **512 KiB**（`5db23c2`）并在释放大缓冲后刷新 jemalloc 线程缓存（`df147da`），彻底堵死了这个隐性膨胀。

---

## 小结

在 16 核及以上硬件上，`io_uring` + Thread-per-Core 为写密集与 pipeline 负载打开了巨大的扩展空间，而 Rust 的 `!Send` + `Rc<RefCell<LocalDb>>` 把 shared-nothing 从“团队口头约定”变成了“编译器铁律”。但真正的工程硬骨头从来不是启动 `N` 个事件循环，而是三件事：用 **pipeline squashing** 把跨核税压到每批一次并行扇出、用 **4-atomic 乐观 seqlock** 保住跨 shard `MSET`/`MGET` 的线性扩展与强隔离，以及时刻盯紧跨核内存是在哪条线程分配、又在哪条线程释放的。

在[第 2 篇](02-storage-engine-and-memory.md)里，我们再往下一层，直接拆开 Rudis 的存储引擎：看看它如何把 key、40-bit 过期时间和 SWAR 压缩字符串塞进 40 字节条目和 16 路 SIMD DashTable，又是怎么在 1 KiB key 场景下做到比 Valkey 省 15% 内存的。

---

# 第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚

*《[Rudis 内部原理](README.md)》系列第 2 篇。*

对于内存数据库而言，**每个 key 多占的字节数就是真金白银的云账单**。即便吞吐领先竞品两倍，如果存 1 亿个 key 要多花 30% 内存，生产团队依然会用脚投票。更棘手的是，内存问题往往不会在 5 秒压测里暴露——它们会伪装成凌晨三点的 RSS 缓涨、全表扩容引发的长尾毛刺，或者一个差点被当成“时序抖动”放过去的 30% CI 偶发失败。

在[第 1 篇](01-thread-per-core-and-io-uring.md)里，我们看到每个 Rudis 核心独占一份无锁的 `Rc<RefCell<LocalDb>>`。这一篇直接把 `src/table.rs` 和 `src/compact.rs` 拆到比特级：可扩展哈希 `RudisFlatTable` 如何消灭全局 rehash、单次 `GET` 如何并行探测 16 个控制字节、`CompactKey` 与 `CompactStr` 怎么把 key、40-bit 过期时间和 SWAR 压缩字符串严丝合缝塞进编译期锁死的 **40 字节 `RudisEntry`**，为什么 1 KiB 场景 Rudis 比 Valkey 9.2 **省 15% 内存**，以及我们在测试里揪出的两个真实内存 Bug。

---

## 为什么选择 `RudisFlatTable`：对比 Valkey `dict` 与 Dragonfly `DashTable`

设计单 shard 哈希表时，摆在我们面前有三条路：照搬 Redis/Valkey 经典的链式 `dict`、复刻 Dragonfly 基于位移（displacement）的 `DashTable`，或者结合 Rust 所有权模型与无 `fork()` 快照需求，设计一套混合结构。把三者并排拆开，就能一眼看懂为什么我们最终选了 **`RudisFlatTable`**（`src/table.rs:2604`）：

| 对比维度 | Valkey 9.2 (`dict` / `kvstore`) | Dragonfly (`DashTable`) | Rudis (`RudisFlatTable`) |
|---|---|---|---|
| **扩容机制** | 全局 2 倍扩容（`ht[0]` → `ht[1]` 双表渐进式 rehash） | 可扩展哈希：单段分裂（~48 KiB） | 可扩展哈希：单个 1,024 槽 `RawSegment` 分裂（~48 KiB）+ buddy 自动合并 |
| **冲突与探测** | 堆分配链表指针跳转（`dictEntry*`） | 2-choice 14 槽桶 + 类 Cuckoo **displacement 位移** + 4 stash 桶 | **16 字节 SwissTable SIMD** 线性组探测 + 4 stash 槽（零位移） |
| **条目存放** | 独立堆分配 `dictEntry` + `robj` + `sds` | 直接**内联**在桶槽位里 | **探测与存储解耦**：3 B 探测元数据（`ctrl`+`slot_idx`）+ 稠密 `entries` arena |
| **空槽内存成本** | 8 B 桶指针 + 分配器碎片 | 整个桶槽宽度（~16–24 B） | **仅 3 字节**（`1 B ctrl + 2 B slot_idx`） |
| **快照遍历** | 链表指针跳转 + OS `fork()` | 跨段扫描稀疏桶槽 | **连续遍历 `Vec<RudisEntry>`**（天然跳过空哈希槽！） |

### 为什么不用 Valkey 的 `dict`？
经典 Redis/Valkey 的链式哈希表稳健跑了十五年，但每个 `dictEntry` 都是独立堆分配，查一次 key 要追好几次跨 cache line 的指针；5,000 万 key 扩容时 `ht[0]` 与 `ht[1]` 长期并存也会显著抬高内存水位。

### `RudisFlatTable` 与 Dragonfly `DashTable` 的本质差异（以及为何这样选）
Dragonfly 和 Rudis 都采用了**可扩展哈希**（顶层 `directory` 按 64 位哈希高 `global_depth` 位索引，指向常驻 L1/L2 的固定大小 segment，分裂只在微秒级局部发生，彻底告别全局停顿）。但**在 segment 内部，两者的设计完全分道扬镳**：

Dragonfly 的 `DashTable` 把 key/value *直接塞进* 固定 14 槽桶里，靠 2-choice 探测加 **displacement 位移**（插入满桶时把已有 key 腾挪到备选桶）把装载率推到 ~85–90%。这让它在极小 key 场景下非常紧凑，但代价是插入路径的位移逻辑更复杂、桶扫描更稀疏。

Rudis 则在每个 `RawSegment`（`SEG_CAP = 1024`、`STASH_CAP = 4`）里把**探测元数据**与**数据本体**彻底解耦，带来四个实打实的工程收益：

1. **零位移复杂度，最坏插入延迟可预测**：采用 16 字节 SwissTable SIMD 线性组探测（`ctrl: [u8; 1024 + 16]`）配 4 个溢出 stash 槽。插入永远不需要把已有 key 在桶间搬来搬去，代码更简洁，也让用户态写时复制快照游标干净得多。
2. **空哈希槽只花 3 字节，轻松跑在 1.05 次平均探测的甜蜜点**：因为 40 字节 `RudisEntry` 和 2 字节 `last_access` 全部稠密排在 `entries` arena 里（删掉的位置通过 `holes: Vec<u64>` 位图 O(1) 复用），哈希槽层可以安稳运行在 **65–70% 装载率**——此时线性 SIMD 探测平均只需 **~1.05 组**（几乎总是一次 16 字节 L1 读取搞定！）——而 40 字节 `entries` arena 依然保持 **~95% 稠密**，根本不需要 displacement！
3. **探测期极致缓存友好**：一次检查 16 个候选槽只读同一条 cache line 里的 16 个连续 `u8` 指纹，只有 7-bit H2 真的命中才去碰 40 字节 `RudisEntry`。
4. **连续内存遍历，天生契合无 `fork()` 快照（`BGSAVE` / `FULLRESYNC` / `ASM`）**：导出快照或 `SCAN` 时直接线性扫稠密 `Vec<RudisEntry>`，既不追链表指针（Valkey），也不必跳过稀疏空桶；大规模删除后只要一对 buddy segment 合计降到 `<= MERGE_MAX_ITEMS`（256 项，远低于 7/8 分裂线，绝不反复抖动），`shrink_step` 自动合并回收。

**坦诚说明与 Dragonfly 的取舍**：在 32 B 极小 key 上，Dragonfly 的内联 DashTable + LZF 压缩依然略占优势（不可压缩随机字节下 **87 B/key vs. Rudis 94.1 B/key**，高度可压缩重复文本差距更大）；而 Rudis 的解耦 arena 换来了更快的 pipeline `GET`/`MGET`（16 核 +47% / +141%）以及更干净的无 `fork()` 快照遍历。

---

## 跟踪一次 `GET` 如何穿过 `RawSegment`

在每个 `RawSegment` 内部，Rudis 把高频探测元数据与 40 字节的 key-value 实体彻底拆开，组织成 5 个紧凑的并行数组：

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

### 什么是 `RawSegment`？

如果你第一次翻开 Rudis 的存储源码（`src/table.rs`），**`RawSegment`** 是最核心的结构体。可以把 `RudisFlatTable` 想象成一本两级目录的书：
- **目录数组 `directory`**（长度 $2^{\text{global\_depth}}$）是总目录；在某个分段还没装满前，多个相邻目录项会共享指向同一个 `RawSegment`。
- 每个 **`RawSegment`** 就是一个自包含、容量封顶的迷你哈希表，最多存放约 ~896 个存活 key（底层配 `1,024` 个 SwissTable 探测槽 + 小型溢出区）。在 `RawSegment` 内部，定长探测元数据（`ctrl` + `slot_idx`）与真正存数据的动态数组（`entries: Vec<RudisEntry>` 与并行 `last_access: Vec<u16>`）彻底解耦。
- 当某个 `RawSegment` 触达装载上限时，Rudis 只新分配**一个**兄弟 `RawSegment`，将两者的 `local_depth` 加 1，按下一位哈希比特把这 ~896 个 key 一分为二并更新目录指针。分片里其余上万个 `RawSegment` 纹丝不动——这既消灭了全局 rehash 停顿，也意味着 `RawSegment` 内部哪怕一点点 `Vec` 过度预分配，都会被上万个分段放大（见下方故事 2）。

来看一条带着预计算 64 位哈希 `h` 的 `GET "user:42"` 如何落地：

1. **目录定位（1 次数组访问）**：取 `h` 的高 `global_depth` 位索引 `self.directory`，直接拿到归属 `RawSegment`。
2. **16 路 SIMD 指纹探测（`probe_group_match_del_empty`，`src/table.rs:1796`）**：取 `h` 低 7 位作为 1 字节 H2 指纹 `tag`，中段位定出 `ctrl` 里的 16 槽起始组。一次并行比对 16 个控制字节，产出 `match_mask` 与 `empty_mask`。只有 `match_mask` 置位的槽才会继续检查；一旦 `empty_mask != 0`，立即确认 key 不存在并结束探测。
3. **间接寻址到稠密 Arena**：对命中的候选槽读 2 字节 `i = self.slot_idx[slot] as usize`，再比对 `self.entries[i].key`。因为 `entries` 是稠密存放的（删除留下的空洞通过 `holes` 位图 O(1) 复用），空哈希槽只浪费 **3 字节**（`ctrl` + `slot_idx`），而不是 42 字节！
4. **原地打访问时钟**：命中后原地更新 2 字节 `self.last_access[i]` 并返回——如果 key 和 value 都在内联范围内，全程甚至不解引用任何堆指针。

---

## 比特级压榨：编译期锁死 40 字节的 `RudisEntry`

Rudis 用编译期断言把每个核心结构体的尺寸死死钉住（`src/table.rs:1426, 1661`，`src/compact.rs:84, 496`），任何无意多出的 1 字节对齐填充都会直接编译报错：

```rust
const _: () = assert!(std::mem::size_of::<CompactKey>() == 24);
const _: () = assert!(std::mem::size_of::<Option<CompactKey>>() == 24); // niche 优化
const _: () = assert!(std::mem::size_of::<CompactStr>() == 16);
const _: () = assert!(std::mem::size_of::<RudisValue>() == 16);
const _: () = assert!(std::mem::size_of::<RudisEntry>() == 40);
```

### `CompactKey`（24 字节）：内联 Key，同时内联 40-Bit 过期时间
Redis 和 Valkey 给 key 设置 TTL 时，会在独立的 `expires` 哈希表里再插一条记录——多付一个桶指针、一个 key 指针和 8 字节时间戳。Rudis 彻底取消了 `expires` 表，把过期时间直接嵌进 `CompactKey`：
- 不带 TTL 且长度 **≤23 字节**的 key 直接内联（`Inline23([u8; 23])` + 1 字节枚举 tag）：**0 堆分配、0 TTL 开销**。
- **带 TTL 且长度 ≤18 字节**的 key 走 `InlineTtl18 { data: [u8; 18], ttl: [u8; 5] }`，尾部 5 字节存 40-bit 毫秒级过期时间戳（`pack_ttl_ms`，覆盖约 34.8 年，精确匹配 Redis 1 ms 精度）。像 `"session:9f82a1"` 配 `EX 3600` 依然是 **0 堆分配**！
- 更长的 key 退回 `Heap(Box<[u8]>)` 或 `HeapTtl(Box<[u8]>)`，后者在同一块堆内存前置 8 字节纳秒时间戳，查找时一次 cache miss 同时读出 key 与过期时间。

### `CompactStr`（16 字节）：内联 + SWAR 5/6/7-Bit 压缩 + 惰性 `Bytes`
16 字节的 `RudisValue` 封装了 `CompactStr`（以及 Hash/List/Set/ZSet/Stream/NVMe `TieredPointer`）。字符串按长度分四档：
1. **原始内联（≤15 字节）**：任意二进制直接进 `Inline15([u8; 15])`，0 堆分配。
2. **内联 6-bit / 5-bit ASCII 压缩（16–24 字节）**：常见短 ASCII 文本（UUID 片段、JSON 键、数字串）按每字符 5 或 6 bit 压缩进 `Packed6A/B`、`Packed5A/B`，**最长 24 字节直接塞进 16 字节栈句柄，0 堆分配**！
3. **SWAR 7-bit 堆压缩（`HeapPacked`）**：对更长 ASCII（`25..SHARE_MIN`），`pack7_u64` 用三次无分支移位掩码把 8 字节压成 7 字节。但 `heap_pack_pays` 会先校验 `alloc_class(packed_len(n)) < alloc_class(n)`——**只有压缩后真正掉进更小的 jemalloc size class 时才启用**（例如 40 B → 35 B 都在 48 B bin，不值得解包 CPU；而 36 B → 32 B 从 48 B 降到 32 B，每 key 实打实省 16 字节！）。
4. **惰性 `Shared(Box<Bytes>)`**：`>= SHARE_MIN` 的大 value 引用计数共享，`GET` 与复制零拷贝。

### 2 字节时钟同时服务 LRU 与 LFU（`src/table.rs:1821-1860`）
每条存活记录在 `last_access` 里只花 **2 字节**（Valkey 为 24-bit / 3 字节）。LRU 策略下它存 16-bit 粗粒度秒表（`lru_now().wrapping_sub(last)`，精确覆盖 ~18.2 小时）；切到 `*-lfu`（`LFU_ACTIVE = true`）后，同一份 2 字节无缝切换为 Redis 风格拆分：高 8 位存上次衰减分钟（mod 256），低 8 位存对数计数器（初始 `LFU_INIT_VAL = 5`，衰减公式对齐 `LFUDecrAndReturn`）。切换淘汰策略 **0 字节额外开销**。

---

## 内存实测：为何 1 KiB 省 15%，而 32 B 多花 5 字节

使用 `scripts/benchmark_memory.py`（8 线程，全部填充**不可压缩随机二进制字节**，拒绝用 `DEBUG POPULATE` 单字节重复失真）实测结果：

| 数据集 | Rudis | Valkey 9.2.0 | Dragonfly v1.39 |
|---|---:|---:|---:|
| **1,000 万 key × 32 B** | **94.1 B/key** (0.90 GiB) | 89 B/key (0.85 GiB) | **87 B/key** (0.87 GiB) |
| **100 万 key × 1 KiB** | **1,142 B/key** (1.09 GiB) | 1,346 B/key (1.27 GiB) | **1,116 B/key** (1.10 GiB) |

这两行数据背后是非常直观的分配器算术。

在 **1 KiB** 场景，Rudis 每 key 比 Valkey 省下 **204 字节（−15.2%）**，距 Dragonfly 仅差 2.3%。原因在于 Valkey 会给 1,024 字节字符串包一层 `sds` 头部（5–9 B）+ `\0` 终止符 + `robj`，把总大小顶到 `~1,034 B`——刚好越过 1,024 B 边界，迫使 jemalloc 向上取整到 **1,280 字节 size class**，每个 key 白白浪费 246 字节！而 Rudis 的裸 `Box<[u8]>` 不带任何前缀或 `\0`，严丝合缝落在 1,024 B bin。

在 **32 B 随机二进制**场景，Rudis 的 `94.1 B/key` RSS（`used_memory 85.3 B/key`）账本非常透明：`40 B`（`RudisEntry`）+ `2 B`（`last_access`）+ `~4.5 B`（~65–70% 装载率下的 `ctrl`+`slot_idx`）+ `~2.5 B`（arena 冗余）+ `32 B`（jemalloc 32 B bin）+ `~13 B`（目录/段头与 jemalloc 页元数据）。比 Valkey 多约 5 字节，但导入 1,000 万 key 仅需 **3.7–4.9 秒（Valkey 需 14.3 秒）**。

---

## 两个真实的内存排障故事

### 故事 1：30% 偶发失败的 `unit/lazyfree` 背后竟是 3.5 MiB/条的泄漏

- **背景：** Redis 官方 `unit/lazyfree` TCL 用例用来验证 `UNLINK` 删除大集合后内存是否真正归还给操作系统：用例先用一条 10 万参数的巨型 `SADD` 建集合，再执行 `UNLINK`，最后断言进程 RSS 显著下降。
- **问题：** 连续几周，该用例在 CI 里约 30% 概率失败。拉出 `UNLINK` 后的分配器统计一看，10 万元素集合确实已释放，进程里却死死钉着 **3.5 MiB** 降不下去！顺着分配点追到 `src/slowlog.rs` 才真相大白：那条 10 万参数的 `SADD` 太慢进了慢日志，慢日志代码把 10 万个参数全克隆进 `Vec<Bytes>` 后只调了 `argv.truncate(31)`，**忘了 `shrink_to_fit()`**——每条慢日志都拖着一块 3.5 MiB 的空壳数组容量，直到被后续 128 条慢日志挤出去！
- **修复：** 改为克隆前先截断（`2819ba4`），在 lazyfree `UNLINK`/`FLUSH` 后主动刷新 jemalloc `thread.tcache.flush`（`df147da`），并将 jemalloc 衰减调为 `dirty_decay_ms=1000, muzzy_decay_ms=0`（`d6eb604`）。
- **结果：** `unit/lazyfree` 从 30% 偶发挂掉变为 **100% 稳定通过**，1,000 万 key 稳态 RSS 同步下降约 10%。

### 故事 2：消灭 `RawSegment` 分裂后的 150+ MiB `Vec` 倍增尖峰（`5326374`）

- **背景：** 在 1,000 万 key 规模下，`RudisFlatTable` 会切出约 15,000 个独立的 `RawSegment`，每个 `RawSegment` 里的 `entries: Vec<RudisEntry>`（40 B/槽）和 `last_access: Vec<u16>`（2 B/槽）都会被放大 15,000 倍。批量导入压测时，我们观察到峰值 RSS 远高于稳态 `used_memory`。
- **问题：** 审计 `RawSegment::insert_at` 发现了一个隐蔽的 Rust `Vec` 默认行为：当 `RawSegment` 在 ~896 项分裂成两个 ~448 项的子段时，子段精准调用 `reserve_entries_exact(448)`；紧接着下一次插入触发 `self.entries.push(entry)` 时，`len == capacity == 448`，Rust `Vec` **直接 2× 倍增 `448 → 896`**——瞬间多分配 448 个空 40 字节槽（每段浪费 ~18 KiB，1,000 万 key 下白白多占 **>150 MiB**！）。
- **修复：** 将 `entries` 和 `last_access` 的 2× 倍增改为 **64 槽有界 `reserve_exact` 步进扩容**（每次仅 ~2.5 KiB，上限 `SEG_CAP + STASH_CAP`），同时把 `trim_step` 空闲回收阈值从 12.5% 收紧到 6.25%。
- **结果：** 批量导入峰值倍增尖峰彻底消失，1,000 万 × 32 B 稳态 RSS 压至 **94.1 B/key**（`used_memory` **85.3 B/key**），全量导入耗时保持 **4.9 s**、吞吐零回退。

---

## 小结

内存优化归根结底是对分配器 size class 的敬畏，以及绝不放过任何一个“看起来像抖动”的测试失败。可扩展哈希消灭了全局 rehash 停顿，内联 40-bit TTL 干掉了 `expires` 哈希表，裸 `Box<[u8]>` 让我们在 1 KiB 场景比 Valkey 省 15% 内存。

下一篇[第 3 篇](03-forkless-persistence-and-3x-full-sync.md)我们走出内存，看持久化和主从复制：Rudis 如何在零 `fork()` 下生成时间点一致的 RDB、如何把全量同步提速 **3.14×** 到 594 MB/s，以及为什么纯内存 `Vec<u8>` 无盘缓冲反而比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。

---

# 第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

十五年来，Redis 做持久化与主从复制的杀手锏一直是一个 Unix 系统调用：`fork()`。要做 RDB 快照（`BGSAVE`）或者给新从节点全量同步？调一次 `fork()`，让 Linux 虚拟内存子系统用写时复制（CoW）页表冻结出一份时间点快照，子进程慢慢写盘/发网，父进程照常服务客户端。

在单线程 C 进程里，`fork()` 无比优雅；但在多线程 `io_uring` 引擎里，`fork()` 是绝对禁区——活跃的 `io_uring` 句柄和 16 条工作线程根本无法安全跨越 `fork()`，而且即便在 Redis 自己身上，高写入期间的内核 4 KiB CoW 页错误也常常把 RSS **直接打翻倍**并拖垮长尾延迟。

这一篇会完整讲清楚 Rudis 如何在**零 `fork()`** 下产出严格时间点一致的 RDB 快照（同时保持 100% 兼容 Redis/Valkey `PSYNC2`），Profile 如何帮我们把全量同步提速 **3.14×**（3.049 s → 0.970 s，**594 MB/s**），以及为什么我们第一版号称“零磁盘 I/O”的 `Vec<u8>` 无盘缓冲竟然比写临时文件**慢了 35%**——直到换成 Linux `memfd_create` 才彻底翻盘。

---

## 没有 `fork()` 的时间点快照（用户态 Copy-on-Write）

不用 `fork()`、也不把服务停顿好几秒，怎么在 8 个甚至 16 个共享无状态 shard 上冻结出严格一致的时间点快照？

Rudis 用三步**用户态写时复制快照**（`src/aof.rs` 与 `src/replication.rs` 中的 `AofImage`）解决：

1. **极短的协调切点（`ReplicationHub::apply_token`）**：快照启动前，短暂挡住跨 shard 写入不到 1 毫秒，让所有 shard 在同一逻辑切点登记快照 epoch——跨 shard `MSET` 和 `MULTI/EXEC` 事务要么完整落进 RDB，要么完整排在后续复制流里，绝不撕裂。
2. **每 Shard 增量遍历**：各 shard 在处理正常客户端请求的间隙，按小步长遍历自己的 `RawSegment`，持续吐出 ~2 MiB 的 RDB v11 分块。
3. **Key 级旧值钩子（Pre-Image CoW）**：快照进行期间，一旦有客户端修改、覆盖、过期或删除某个尚未遍历到的 key，**shard 先把该 key 的旧值序列化进快照缓冲并打标，再应用本次写操作**。

对比 `fork()` 的取舍非常清晰：快照期间每次写只多一次极轻的分支判断，换来的是**零子进程、零页表拷贝停顿，以及仅与“快照期间实际被改动 key 数量”成正比的内存开销**——不会因为改了一个 16 字节 key 而牵连整张 4 KiB 内存页被复制。

### 实测 `BGSAVE` 与冷启动加载对比（100 万 × 1 KB 随机数据，8 物理核）

为了在真实生产部署形态下验证这套取舍，我们在 8 物理核 + 真实 NVMe 磁盘上跑了 **100 万 × 1 KB 不可压缩随机数据（~1 GB）** 的 5 组对比（脚本 `scripts/benchmark_rdb.py`，完整报告见 [`docs/benchmarks/rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)），覆盖单进程 **Valkey 8.1.9 (1×8)**、单机 **8 进程 Valkey (8×1)** 以及 **Dragonfly v1.39**（标准 `.rdb` 与私有 `.dfs`）：

| 引擎（8 物理核） | 空闲 `BGSAVE` | 写入下 `SET`（保留率） | 写入下 p99 / p99.9 | 写入下 CoW `+PSS` | 冷启动加载 |
|---|---:|---:|---:|---:|---:|
| **Rudis 0.1.0 (RDB)** | **1.97 s** (503.5 MB/s) | **1,311,704 /s (90.5%)** | **1.01 / 2.72 ms** | **+52.5 MB (+4.8%)** | **1.04 s** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 s (126.2 MB/s) | 194,114 /s (45.4%) | 7.78 / 16.89 ms | +224.1 MB (+17.1%) | 2.97 s |
| **Valkey 8.1.9 (8×1 多进程)** | 1.25 s (791.8 MB/s) | 1,642,152 /s (87.0%) | 0.75 / 3.71 ms | **+941.4 MB (+70.6%!)** | 0.40 s |
| **Dragonfly v1.39 (RDB)** | 17.40 s (57.1 MB/s) | 728,005 /s (80.2%) | 1.18 / 4.00 ms | +729.1 MB (+67.0%) | 2.78 s |
| **Dragonfly v1.39 (Native DFS)** | 4.52 s (196.6 MB/s) | 624,114 /s (72.0%) | 1.65 / 5.38 ms | +29.0 MB (+2.7%) | 0.38 s |

其中 **Valkey 8×1 多进程** 最能说明问题：拆成 8 个独立进程确实能让空闲保存（1.25 s）和冷启动加载（0.40 s）8 路并行，但在高写入负载下 8 个进程同时 `fork()`，几乎把整份 1 GB 数据集全部写脏——整机峰值内存从 **1,332.5 MB 暴涨到 2,273.9 MB（+941.4 MB，接近 2 倍内存）**，还失去了单入口和跨 key 原子命令。而 Rudis 保持单进程单端口与标准 `dump.rdb`，吞吐保留率最高（**90.5%**）、p99.9 最低（**2.72 ms**）、写入下保存仅 **2.02 s**，峰值内存增量仅 **+52.5 MB**（比 Valkey 8×1 省 **18 倍** CoW 尖峰、比 Dragonfly RDB 省 **13.9 倍**）。

---

## Profile 全量同步：从 3.049 秒杀到 0.970 秒（3.14×）

第一版全量同步跑通了 Redis 官方复制 TCL 测试套和与 Valkey 的双向 RDB 兼容测试，正确性没问题。但一测真实数据集——**100 万 key × 512 B（524 MB RDB / 577 MB RAM）**、8 核主到 8 核从本机回环同步——耗时竟高达 **3.049 秒**（仅 ~189 MB/s）。

对主从双端做 Profile 后，三个触目惊心的瓶颈浮出水面，几乎平分了这 3 秒钟：

1. **主节点逐 shard 串行序列化**：`stream_full_sync` 找 Shard 0 要一块、等 TCP `write_all` 写完再找 Shard 1，7 个核全程围观，且序列化与网络发送完全没重叠。
2. **从节点跑了 5.24 亿次 `memcmp`**：在无盘 `$EOF:<40-hex-mark>` 帧格式里，主节点在 RDB 末尾紧跟 40 字节随机 EOF 标记和实时复制流。我们最初用朴素的 `buf.windows(40).position(|w| w == mark)` 扫标记，524 MB 数据活生生烧掉了 **~1.5 秒纯 CPU**！
3. **加载阶段 8× 重复 CRC64**：RDB 收齐后 8 个 shard 并行加载各自归属的 key，结果每个 shard 都各自把整份 524 MB 文件从头到尾重算了一遍 CRC64！

### 三管齐下的优化（`9825e1c`）

第一，**主端全 shard 并行流水线**：所有 `N` 个 shard 并行生成 ~2 MiB 分块，统一喂给 TCP 发送任务。因为不同 shard 的分块会交错到达，我们在每块开头插入 2 字节 RDB `SELECTDB` 指令（`0xFE <db>`），让交错流依然是 100% 合法的 RDB v11（Redis/Valkey 从节点也能直接认）。

第二，**SIMD EOF 扫描**：把 `windows(40).position(...)` 换成 **`memchr::memmem::find`**，并在 `RdbSpool::feed_slice` 里维护 39 字节的 `carry` 边界缓冲，确保跨两次 TCP `read()` 切开的 40 字节标记也能一次精准命中、绝不回头重扫。

第三，**把 CRC64 校验前移到网络接收循环（`RdbSpool::write_rdb_bytes`）**。RDB v5+ 文件末尾 8 字节是覆盖前面所有字节的小端 CRC64 校验和。收包时，`RdbSpool` 用滑动窗口 `tail: [u8; 8]` 永远暂留最后 8 字节，把挤出 `tail` 的字节实时喂进 `crc64_update(self.crc, ...)`：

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

若校验失败，`crc_verified` 保持 `false`，由正常加载路径报出标准 Redis CRC 错误；校验通过时，8 个 shard 直接省掉整整 8 遍 524 MB CRC64 计算。

| 数据集（8 核主 → 8 核从） | 优化前 | 优化后（`9825e1c`） | 提速 | 吞吐 |
|---|---:|---:|---:|---:|
| **100 万 × 512 B** (524 MB RDB / 577 MB RAM) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **200 万 × 64 B** (153 MB RDB / 246 MB RAM) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s（429 万 keys/s）** |

---

## 为什么纯内存 `Vec<u8>` 比写磁盘慢 35%？Linux `memfd_create` 翻盘

全量同步提速后，我们紧接着做真无盘加载（`repl-diskless-load=on-empty-db` / `swapdb`，且未设 `maxmemory`）。原先 Rudis 总是先把 RDB 写进 `dir` 下的临时文件再 `mmap`——直觉上直接收进内存 `Vec<u8>` 肯定更快：零文件系统元数据、零落盘！

写完 `SpoolSink::Memory(Vec<u8>)`，单测和 TCL 全绿。但一跑 545 MiB 的 3 轮 A/B 实测，结果狠狠打脸：

| 模式（100 万 × 512 B，545 MiB RAM） | 中位数耗时 | 吞吐 | 磁盘 I/O |
|---|---:|---:|---|
| `disabled`（临时文件 + `mmap`） | 1.127 s | 483.7 MiB/s | 写 524 MB 临时文件 |
| `on-empty-db`（`Vec<u8>`） | **1.516 s（慢了 35%！）** | 359.5 MiB/s | 零 |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.248 s（比 `Vec` 快 21%）** | **436.9 MiB/s** | **零** |

纯内存怎么可能比写临时文件慢 35%？！

罪魁祸首还是 `$EOF:` 帧格式。无盘主节点一边生成一边发，事先不知道总字节数，只能发 `$EOF:<mark>` 而非 `$<len>`。结果 `Vec::with_capacity(1 MiB)` 一路几何倍增——在 2、4、8、16、32、64、128、256、512、**1,024 MiB** 反复重分配，为了收 524 MB 数据竟然申请了超 1 GiB 内存并白白 `memcpy` 了 **~1.5 GB 内存**，顺手把 jemalloc 大块池搅得一团糟！反观写临时文件，实际全部落进 Linux page cache（零重分配、零拷贝），最后 `mmap` O(1) 映射那批内存页。

看清根因后，Linux 上的终极解法呼之欲出（`2e65902`，`src/replication.rs:4800`、`src/aof.rs:1553`）：**`libc::memfd_create`**。

1. `RdbSpool::in_memory` 调用 `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)` 创建匿名纯内存文件描述符——不碰任何挂载文件系统、兼容只读容器、**绝对零磁盘 I/O**；
2. 收包直接 `file.write_all(slice)`，内核按 4 KiB 匿名 shmem 页平滑增长，**零扩容、零 `memcpy`**；
3. `finish()` 调用 `MappedFile::from_file(&file)` O(1) 映射（`mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`），包成 `Bytes::from_owner(map)` 并关闭 fd。8 个 shard 加载完 `drop(Bytes)` 瞬间 `munmap` 100% 归还内存——**零磁盘 I/O、零临时文件、零 jemalloc 碎片**。

100 万 × 512 B 耗时立刻从 **1.516 s 降到 1.248 s**，速度追平落盘 `mmap` 且全程零磁盘 I/O。

---

## 两个真实的复制生产 Bug

### Bug 1：60 MB/s 写洪峰下，单连接 `PSYNC` 连续断连 13–18 次

- **背景：** 全量同步期间，主节点必须一边发 RDB 快照，一边把期间到达的新写入暂存在主节点的从库输出缓冲里（受 `client-output-buffer-limit replica` 限制），等 RDB 发完再补发增量流。
- **问题：** 在 32 MB `client-output-buffer-limit replica` + 60 MB/s 持续写入的压测下，RDB 还没传完主节点输出缓冲就爆了，主节点直接踢掉从库；从库重连后重头 `PSYNC`，如此死循环**连续断连 13–18 次**，始终无法建链。
- **修复：** 实现对齐 Valkey 8 / Redis 8 的双通道复制（`dual-channel-replication-enabled` / `repl-rdb-channel`），由从库单独开一条 TCP 连接专收 RDB 块，主复制连接立刻把实时写入流式推送给从库自身缓冲。
- **结果：** 在同样的 60 MB/s 写洪峰与 32 MB 限流下，从库**首次尝试约 ~2.3 s 即稳定建链**，0 次输出缓冲踢线。

### Bug 2：并行快照引发的 ASM `SELECTDB` 串流回归（`2249e22`）

- **背景：** `AofImage`（`src/shard.rs`）是 Rudis 统一的用户态写时复制快照游标，同时服务 `BGSAVE`（二进制 RDB）、主从全量同步（二进制 RDB）以及 Redis 8.4 原子槽迁移（`AofImage::start_migration`，输出文本 RESP `RESTORE` 流）。
- **问题：** 并行分片全量同步上线当晚，CI 的 `unit/cluster/atomic-slot-migration` 立刻飘红——我们为了保证多 shard 交错分片合法，在每块 RDB 前插入了 2 字节二进制 `SELECTDB`（`0xFE 0x00`），而 ASM 复用了同一套分块迭代器，导致这 2 字节二进制数据被直接塞进了 ASM 的文本 RESP 协议流里，瞬间破坏目标端帧解析。
- **修复：** 为 `SELECTDB` 写入加上 `self.migration.is_none()` 守卫，确保二进制 RDB 指令只发给 RDB 快照而不进入 RESP 迁移流。
- **结果：** `unit/cluster/atomic-slot-migration` 立即恢复 100% 通过，也印证了每次重构都跑完 Redis 官方集群 TCL 测试套的价值。

---

## 小结

永远不要凭直觉假设“纯内存”一定比“page cache + `mmap`”快——未知长度流上的 `Vec<u8>` 倍增会悄悄拷贝 3 倍数据，而 `memfd_create` 同时拿到零磁盘 I/O 与内核页缓存的零拷贝红利。优化全量同步时也要盯紧链路两端：我们 3.14× 的提速里有一半功劳来自从节点的 SIMD EOF 扫描与流式 CRC64。

下一篇[第 4 篇](04-cluster-ha-and-atomic-slot-migration.md)，我们上升到集群拓扑与高可用：看 Rudis 如何在零 Sentinel 进程下把 1M+2R 自动切主 RTO 压到 **3.42 秒**且零丢写，以及 `redis-py 8` 和 `kind` Kubernetes 实测抓出的三个生产级 Bug。

---

# 第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移

*《[Rudis 内部原理](README.md)》系列第 4 篇。*

如果你在生产上想跑一套最经典的“1 主 + 2 从”高可用架构，传统 Redis/Valkey 会立刻向你收一笔每个 SRE 都深恶痛绝的运维税：要么在 3 个数据节点之外再额外部署 **3 个独立 Redis Sentinel 进程**（进程数翻倍、两套配置语法、两套监控告警、两套 TLS 证书轮换），要么咬牙上 **6 节点 Redis Cluster**（3 主 3 从，因为 Redis Cluster 规定只有持槽主节点才有投票权）。

Rudis 既完整实现了分片 Redis Cluster（含 Redis 8.4 原子槽迁移），也把 1M+2R 高可用直接内建进了 3 个 Rudis 节点本身，彻底省掉 Sentinel 集群。这一篇我们以毫秒为单位跟踪一次 `SIGKILL` 切主在 `src/cluster.rs` 里的完整状态流转，拆解少数派 `CLUSTERDOWN` 脑裂隔离，复盘步进式 CoW 如何把原子槽迁移的 `PING` 卡顿从 **2.4 秒压到 <0.5 秒**，并分享 `redis-py 8` 和 `kind` Kubernetes 实机测试抓出的三个真实生产 Bug。

---

## 零 Sentinel 的 1M+2R 高可用（`src/cluster.rs`）

只需给 3 个 Rudis 节点加上 `--cluster-enabled yes --cluster-replica-votes yes`，把 `0..16383` 全槽分给节点 0，让节点 1 和节点 2 执行 `CLUSTER REPLICATE`（或者直接跑 `scripts/setup_ha.sh`）。没有任何 Sentinel 进程，但这 3 个节点已经组成了一套自愈且原生兼容 Sentinel 协议的高可用组。

整套机制的核心就藏在 `ClusterHub::replicas_vote` 这一行判断里（`src/cluster.rs:4385`）：

```rust
pub fn replicas_vote(&self, me_serves: bool, nodes: &HashMap<String, ClusterNodeInfo>) -> bool {
    self.replica_votes.load(Ordering::Relaxed) && masters_serving(me_serves, nodes) < 3
}
```

只要开启 `cluster-replica-votes` **且当前持槽主节点少于 3 个**（如 1M+2R），组内所有节点（主+从）都拥有投票权，多数派仲裁阈值为 `3 / 2 + 1 = 2`。而一旦未来业务扩容成 3 主以上的标准分片集群，`masters_serving` 达到 3，`replicas_vote` 自动关闭，无缝切回标准 Redis Cluster 的仅主节点投票语义——完全不需要改配置！

### 毫秒级时间线：当 `n0` 吃下一记 `SIGKILL`

我们跟着 `scripts/soak_ha.py` 的真实混沌演练（`cluster-node-timeout 2000`、持续 `WAIT 1` 确认写入）走一遍：

1. **`t = 0.00 s` — 主节点骤死**：`n0` 瞬间被 `SIGKILL` 干掉。`n1` 和 `n2` 与 `n0` 的复制 TCP 连接立刻断开并开始重连，同时集群总线 gossip 循环不再收到 `n0` 的 `PONG`。
2. **`t ≈ 2.00 s` — `PFAIL` → `FAIL` 仲裁（`note_unreachable`，`src/cluster.rs:4705`）**：一旦 `now - node.pong_recv > cluster_node_timeout`，存活的 `n1` 与 `n2` 各自把 `n0` 标为 `PFAIL` 并通过 gossip 互相通告。当 `pfail_reports + me >= 2`（两个存活投票者达成共识），`n0` 升级为 `FAIL` 并全网广播 `FAIL <n0_id>`。
3. **`t ≈ 2.50–3.20 s` — 按复制进度选举**：存活从节点递增 `current_epoch`，携带自己的复制 offset 广播 `FAILOVER_AUTH_REQUEST`。每个投票者在同一 epoch 内只投一票，且只投给复制进度不落后于自己的候选者。数据最新的从节点拿到 `votes >= 2` 胜出。
4. **`t ≈ 3.29 s` — 原子晋升与全网宣告**：胜出者（`n1`）停掉旧同步线程、调用 `repl.make_master()`、将自身角色切为 `"master"`、接管 `0..16383` 全槽、往 `+switch-master` 队列压入事件，并广播 `FAILOVER_ANNOUNCE <n1_id> <epoch> 0-16383`。与此同时，`n1` 的 HTTP `/readyz/master` 从 `503` 翻成 `200`，所有存活节点上的 `SENTINEL GET-MASTER-ADDR-BY-NAME mymaster` 全部指向 `n1`。
5. **`t ≈ 3.38 s` — `+switch-master` Pub/Sub 推送**：Shard 0 上每 100 ms 运行一次的后台协程（`src/server.rs:2937`）排空 `hub.take_switch_master_events()`，向 `+switch-master` 频道发布 `mymaster <old_ip> <old_port> <new_ip> <new_port>`。订阅该频道的 Sentinel SDK 毫秒级切流，无需干等轮询周期。
6. **旧主复活自动降级回流（`rejoin = 0.16–0.53 s`）**：`n0` 重启（或网络恢复）后看到 `n1` 带着更高的 `config_epoch` 掌管着 `0..16383`，自动通过 `take_follow()` 降级为从节点追赶 `n1`，并把 `/readyz/replica` 翻为 `200`。

### 脑裂怎么办？少数派分区隔离（`update_cluster_state`）
`SIGKILL` 只是最简单的故障，真正会丢数据的是**网络分区把 `n0` 孤立却没杀掉它**。Rudis 严格执行少数派隔离规则（`src/cluster.rs:4746`）：当持槽主节点发现 `reachable_voters < total_voters / 2 + 1`（1M+2R 下即 `1 < 2`），立刻置位 `cluster_down = true`，拒绝一切写命令返回 `-CLUSTERDOWN`，并把 `/readyz/master` 翻为 `503` 让负载均衡立刻摘流。网络恢复后，旧主还会维持 `rejoin_delay = node_timeout.clamp(500, 5000)` ms 的隔离窗口，确保学到新主的更高 epoch 并自动降级后才重新接流。

`scripts/soak_ha.py` 3 轮连续强杀实测输出如下：

```text
[Round 1] killed n0(:19100) -> elected n1(:19110) | sentinel=3.29s write=3.29s /readyz=3.29s +switch-master=3.38s rejoin=0.16s | verified=260/260 keys (0 loss)
[Round 2] killed n1(:19110) -> elected n2(:19120) | sentinel=3.54s write=3.54s /readyz=3.54s +switch-master=3.59s rejoin=0.53s | verified=517/517 keys (0 loss)
[Round 3] killed n2(:19120) -> elected n1(:19110) | sentinel=3.44s write=3.44s /readyz=3.45s +switch-master=3.45s rejoin=0.53s | verified=775/775 keys (0 loss)

HA CHAOS PASSED: 3/3 failovers, 0 lost writes (775 verified keys), write-ready RTO avg=3.42s max=3.54s
```

---

## 步进式 CoW 原子槽迁移（ASM）

在多分片集群里，Redis 8.4 引入了 `CLUSTER MIGRATION IMPORT/CANCEL/STATUS`，通过“槽快照 + 增量流 + 短暂写暂停交接”实现整段槽位的原子迁移。

由于没有 `fork()`，初版 ASM 一次性同步序列化待迁槽位的所有 key——迁移 10 万 × 1 KB key 时曾把源节点 `PING` 卡死 **2.4 秒**（约 5 秒/GB），在线扩缩容完全不可接受。

我们将其重构为复用第 3 篇的步进式用户态 CoW 快照引擎：
- 每 shard 以 **~1 ms 步长**穿插在正常客户端请求之间导出待迁槽位；
- 背压严格限制领先目标节点的在途快照不超过 **64 MiB**，慢目标绝不会把源节点撑爆 OOM；
- 迁移期间改到未导出 key 时先吐出旧值再写入，同时把增量写按序送进目标同步缓冲。

同样 10 万 × 1 KB 迁移，源节点最慢 `PING` 从 **2.4 秒降到 <0.5 秒**（甚至是在 debug 构建下！），期间并发 `INCR` 零丢失、零重复。

---

## 真实 SDK 与 `kind` 实测抓出的 3 个生产 Bug

只靠单测测高可用永远会漏网。下面三个货真价实的生产 Bug，全是在真实外部 SDK、掉电审计与 Kubernetes 冒烟测试里浮出水面的：

### Bug 1：`redis-py 8.1` RESP3 Sentinel 崩溃（`a0dc8f8`）

- **背景：** Rudis 在服务端内建了 `SENTINEL MASTERS`、`SENTINEL REPLICAS`、`SENTINEL GET-MASTER-ADDR-BY-NAME` 发现接口，让现有 Sentinel 客户端无需独立 Sentinel 进程即可自动切主。
- **问题：** 首次跑 7-SDK 兼容矩阵的 Sentinel 场景时，`redis-py 8.1` 当场抛出 `AttributeError: 'list' object has no attribute 'items'`。原因是 `redis-py 8` 默认协商 RESP3（`HELLO 3`），要求每条 Sentinel 元数据返回 RESP3 `%N` map，而我们原先无论连接协议版本都吐 RESP2 `*2N` 扁平数组。
- **修复：** 在 `write_kv_map` 里检查 `CURRENT_CLIENT_RESP3`，对 RESP3 连接吐 `%N` map、对 RESP2 连接吐 `*2N` 数组（仅 6 行代码）。
- **结果：** `redis-py 8.1` 及全部 7 个 SDK 的 13 项兼容场景全线通过。

### Bug 2：`nodes.conf` 掉电 0 字节截断风险（`src/cluster.rs:997`）

- **背景：** 在 Redis Cluster 与 Rudis HA 中，`nodes.conf` 持久化保存节点身份、`currentEpoch`、`configEpoch`、主从关系与槽位位图；重启丢文件会导致节点以 epoch 0 回归并忘记拓扑。
- **问题：** 上线前持久性审计发现，`nodes.conf` 先 `std::fs::write(&tmp)` 再立刻 `std::fs::rename`，既没对临时文件调 `file.sync_all()`，也没对父目录做 `fsync`。在 ext4/xfs 延迟分配下，`rename` 后瞬间掉电会留下 0 字节 `nodes.conf`。
- **修复：** 对齐 `aof.rs` 的崩溃安全落盘流：写临时文件 → `file.sync_all()` → `std::fs::rename` → `sync_parent_dir()`。
- **结果：** 集群拓扑持久化获得了与 RDB / AOF 同等级别的掉电一致性保障。

### Bug 3：Docker `-p 9121:9121` 健康探针被拒（`8fa36c5`）

- **背景：** Rudis 在 `9121` 端口提供 `/healthz`、`/readyz`、`/readyz/master` 与 Prometheus `/metrics`，供 Docker 和 Kubernetes 探活并把流量路由到当前主节点。
- **问题：** `.github/workflows/release.yml` 首次跑通实机 `docker run -p 6379:6379 -p 9121:9121` 冒烟（`smoke-e2e`）时，`curl http://127.0.0.1:9121/healthz` 直接报 `exit 56`（Connection reset by peer）。排查发现 `Dockerfile:67` 默认 `CMD` 写了 `--metrics-bind 127.0.0.1` 而非 `0.0.0.0`，拦死了所有宿主机转发进容器的探测连接。
- **修复：** 将 `Dockerfile:67` 默认参数改为 `--metrics-bind 0.0.0.0`。
- **结果：** 实机 `docker run` 探针校验与 3-Pod `kind` Kubernetes `mode=ha` 强杀主 Pod 自动切主冒烟在 `v0.1.0` 发布前全部一次绿灯。

---

## 小结

高可用并不一定意味着多养一套 Sentinel 集群。通过“少于 3 主时开放从节点投票 + 内建 Sentinel 发现 API + 角色感知 `/readyz/master` HTTP 探针”，3 个 Rudis 节点就能在零额外进程下跑出 ~3.4 s 自动切主与零 `WAIT 1` 丢写。

下一篇[第 5 篇](05-nvme-tiering-and-ai-workloads.md)我们走出纯内存边界：看 Rudis 如何用 `io_uring` + 4 KB `SmallBins` + 双水位防抖动把冷数据无缝下沉到 NVMe，如何以 5.26 GB/s 承载 1–4 MiB vLLM KV-Cache，以及多 shard HNSW 语义缓存如何做到 0.71 ms p50 延迟。

---

# 第 5 篇：超越内存 — NVMe 分层存储、HNSW 向量检索与 AI / vLLM 场景

*《[Rudis 内部原理](README.md)》系列第 5 篇。*

过去十几年里，Redis 的典型负载高度可预测：几百万个几十字节的小 key（用户会话、限流计数器、排行榜），稳稳放进内存。但现代 AI 推理基础设施彻底颠覆了这个假设——跑 **vLLM + LMCache** 的推理集群会产生海量 **1–4 MiB 的 KV-Cache 张量块**，迅速打爆 GPU 显存和主机内存；而 Agent 与大模型网关则需要**亚毫秒级向量相似度检索**配合元数据预过滤，把语义相同的 prompt 拦在昂贵的模型推理之前。

Rudis 没有让团队去拼凑三套独立系统（缓存 + NVMe 溢出库 + 向量库），而是把 per-shard NVMe 分层存储和多 shard HNSW 向量检索直接做进了同一个 thread-per-core 引擎。这一篇拆解 `src/tiering.rs` 与 `src/search.rs`：Rudis 如何在不产生 4 KiB 写放大和内存抖动的前提下把冷数据下沉到 NVMe、如何在 16 核下无锁精确统计全局 `maxmemory`，以及 vLLM KV-Cache 和语义缓存的真实表现。

---

## Per-Shard NVMe 分层存储（`src/tiering.rs`）

配置 `--maxmemory` 与 `--tier-path /mnt/nvme/rudis` 后，每个 shard 各自打开一份私有的 NVMe 数据文件并运行独立的 `TierManager`——从网络、内存一直到 NVMe 队列，全程 shared-nothing，零共享磁盘锁。

### 用 `SmallBins` 消灭 4 KiB 写放大
高性能 NVMe 分层必须走 `O_DIRECT`（绕过 OS page cache，避免冷数据在内核页缓存里变相再占一遍内存！）。但 `O_DIRECT` 要求每次读写严格按 `PAGE_SIZE = 4096` 字节对齐：如果把一个 400 字节的冷 value 单独写进 4 KiB 磁盘块，90% 的 SSD 空间和写入带宽就白白浪费了。

Rudis 以 `SMALL_VALUE_LIMIT = 2048`（`src/tiering.rs:20`）一刀切分：
- **小冷值（`<= 2 KiB`）**：打包进 4 KiB **`SmallBins`** 页（带 4 字节 `TIER` magic header）批量刷盘，保住 SSD 空间利用率并摊薄 IOPS；
- **大冷值（`> 2 KiB`，如 1–4 MiB KV-Cache 块）**：直接按多页对齐 extent 写入，零打包拷贝。

Value 下沉到 NVMe 后，key 仍留在内存 `RudisFlatTable` 里，16 字节 `RudisValue` 切换为紧凑的 `TieredPointer`（文件偏移 + 长度）。因此 `EXISTS`、`TTL`、`EXPIRE`、`SCAN` 依然是纯内存操作；只有真正读值（`GET`）时才通过 `io_uring` 异步读盘，绝不阻塞同核其他连接。`DEL`/`UNLINK` 回收死块交由后台 GC 整理，`BGSAVE` 则透明回源写出标准 RDB，保证备份 100% 可移植。

### 双水位防抖动：彻底杜绝“读一个挤一个”的磁盘风暴
朴素分层存储最怕**晋升抖动（thrashing）**：当内存逼近 `maxmemory`（比如 99%）时，客户端读一个冷 key 被提回内存，立刻把内存顶破 100%，迫使另一个 key 立刻被挤回 NVMe——每次读都变成一读一写的写放大风暴。

Rudis 用两条独立水位线（`src/tiering.rs:47-48`）彻底化解：
1. **`offload_threshold_pct`（默认 `60%`）**：内存越过 60% 时，后台温和启动冷降，提前把冷 value 写到 NVMe 并释放 RAM；
2. **`upload_threshold_pct`（默认 `80%`）**：一旦内存超过 80%，冷 `GET` 自动切为**流式冷读（`streaming_reads`）**——直接从 NVMe 读出送进客户端 socket，**不再提回内存**！热工作集纹丝不动，冷扫描也不会冲垮内存或写爆 SSD。

### 16 核无锁全局 `maxmemory` 记账（`CachePadded<ShardRealMem>`）
Shared-nothing 下 `maxmemory` 是*全局*上限，但每次 `SET` 显然不可能发 7–15 次跨核 RPC 汇总内存。更微妙的是：入口 Core 0 分配的 `Bytes` 往往在归属 Core 5 释放，单个 shard 的净分配值甚至可能是**负数**！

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

各 shard 在写批次和 cron tick 后只更新自己的槽位；任意 shard 把 `N` 条 cache line 的 `net - slack` 求和，加上每 100 ms 与 jemalloc 全局 `stats.allocated` 校准一次的 `unattributed`，再扣除 `aof_buffer_bytes`（对齐 Redis，AOF 缓冲不触发驱逐），即可拿到 **O(1)、无锁、不漂移** 的全局真实内存视图——且驱逐一个 key 立刻腾出额度。

---

## vLLM / LMCache KV-Cache 卸载实战

LMCache 通过标准 Redis `SET`/`GET` 卸载 1–4 MiB 的 prefix KV-Cache 块，让多台 vLLM 推理机复用预填充结果。Rudis 的两项特性正好切中要害：
1. **大值零拷贝（`CompactStr::Shared(Box<Bytes>)`）**：`>= SHARE_MIN` 的大块采用引用计数，`GET`、`BGSAVE` 和主从复制均零拷贝；
2. **多核带宽扩展**：4 MiB `SET` 实测达 **5.26 GB/s**，反超 Valkey 的 **5.03 GB/s（1.05×）**。即便只用零依赖单进程 Python 压测脚本（`examples/lmcache_bench/kv_cache_bench.py`，8 线程、1 MiB 块），依然跑出 **SET 2.77 GB/s（p50 = 1.80 ms）** 与 **GET 2.31 GB/s（p50 = 2.39 ms）**。

完整的 L2（内存）+ L3（NVMe）容量规划、K8s HA 与 `SIGHUP` TLS 无中断证书轮换见 [`docs/vllm-kv-cache.md`](../../vllm-kv-cache.md)。

---

## 多 Shard HNSW 向量检索与 LLM 语义缓存（`src/search.rs`）

开启 `--enable-experimental-commands yes` 后，Rudis 内建 `FT.CREATE`、`FT.SEARCH`、HNSW 向量索引（`FLOAT32`、`COSINE`/`L2`/`IP`）、`TAG` 预过滤以及 BM25 + KNN RRF 混合排序。

延续 shared-nothing 设计，每个 shard 只为本地 key 维护自己的 HNSW 图，`HSET` 写入全程无锁。收到带过滤条件的语义检索：

```redis
FT.SEARCH idx:llm_cache "@model:{gpt4o}=>[KNN 1 @embedding $vec]" PARAMS 2 vec <f32-bytes> WITHSCORES NOCONTENT
```

协调 shard 并行扇出到全部 shard，各核在本地图上跑预过滤 HNSW，最后归并 Top-K。运行零依赖示例 `examples/semantic_cache/semantic_cache.py`（503 条 64 维向量、4 shard）端到端延迟 **p50 = 0.71 ms、p99 = 1.77 ms**。

---

## 多租户防 OOM 与 Lua 沙箱加固

在 `v0.1.0` 发布前后，生产安全审计与 Fuzzing 陆续封堵了三个高危多租户风险点：

### Bug 1：全局 `SCRIPT_CACHE` 无界膨胀（`74ff0d9`）

- **背景：** Rudis 按 SHA-1 在进程级 `SCRIPT_CACHE` 中缓存 `EVAL` 脚本源码，避免后续 `EVALSHA` 重复传输。
- **问题：** 如果业务代码误把动态 ID 直接拼进 `EVAL` 源码（而非走 `ARGV`），会不断生成上百万个不同 SHA-1，导致 `SCRIPT_CACHE` 无限膨胀直至触发 OOM。
- **修复：** 为 `SCRIPT_CACHE` 加上 **10,000 条 / 64 MiB** 的 FIFO 硬上限。
- **结果：** 异常动态 `EVAL` 流量被死死锁在 64 MiB 以内，热点 `EVALSHA` 脚本依然常驻缓存。

### Bug 2：Lua 暴走分配与沙箱逃逸缺口（`src/scripting.rs`）

- **背景：** `EVAL` 和 `FCALL` 通过 `mlua` 内嵌 Lua 5.4；早期用 `Lua::new()`（`StdLib::ALL_SAFE`）建 VM，只清掉了 `dofile`、`loadfile`、`print` 和 `os.*`（留 `os.clock`）。
- **问题：** 存在两处隐患：① 仅靠 `lua-time-limit` 挡不住 200 ms 内狂拼几 GB 字符串的脚本；② `StdLib::ALL_SAFE` 仍暴露了 `io`（`io.open`/`io.popen`）、`package`（`package.loadlib`/`require`）以及接受二进制字节码的原生 `load()`。
- **修复：** 改用 `new_sandboxed_lua()` 调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)` 从根源**不加载** `IO`、`PACKAGE`、`DEBUG` 到 C Lua 状态机；包装 `load` 强制纯文本 `"t"` 模式拦截字节码；并加上 256 MiB 硬堆上限 `set_memory_limit`。
- **结果：** 失控脚本直接返回干净的 Lua OOM 报错而不触发内核 OOM Killer；`test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 验证 `EVAL` 与 `FCALL` 均彻底封堵 `io`、`package`、`require`、`debug`、`os.execute`、二进制 `load` 及 `_G` 篡改。

### Bug 3：Fuzzing 抓出的 `FT.SEARCH KNN 9223372036854775807` OOM（`e2e_commands.rs`）

- **背景：** `FT.SEARCH` 解析 `[KNN <K> @vec $param]` 后会按 `K` 预分配 Top-K 结果堆。
- **问题：** Fuzzing 构造出 `KNN 9223372036854775807`（`i64::MAX`），直接触发超大堆分配崩溃。
- **修复：** 在解析期、任何分配发生前对 `K` 施加严格上限。
- **结果：** 恶意或畸形 `KNN` 查询在入口即返回标准 RESP 错误，零多余内存分配。

---

## 小结

Shared-nothing 并不止步于内存。把同样的每核隔离向下贯通到 `io_uring` NVMe 文件（配合 `SmallBins`、60%/80% 双水位和 cache-line 隔离全局记账），向上延伸到多 shard HNSW 向量图，让同一套 Rudis 集群能同时承接传统缓存、1–4 MiB vLLM KV-Cache 卸载与亚毫秒语义缓存。

下一篇[第 6 篇](06-testing-and-engineering-discipline.md)我们揭开守护这一切正确性的 5 层测试金字塔：89 套官方 Redis TCL、7 大 SDK、24/7 混沌 Soak、16 分钟并行 CI，以及 6 分钟原生多架构发版。

---

# 第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

任何内存数据库都能截出一张漂亮的 5 秒 `memtier_benchmark` 柱状图。数据库工程真正难的地方，是在凌晨三点赢得信任：证明 `kill -9` 不会丢掉已确认写入、原子槽迁移后从节点不会悄悄漂移、恶意畸形 RESP 报文不会打崩 shard，以及一次常规重构不会悄悄让 `GET` 延迟回退 8%。

这一篇我们拆解守卫每次合入 `main` 的 **5 层验证金字塔**，讲清楚我们怎么用 Linux 网络与 PID 命名空间把本地全量 CI 从 **85 分钟压到 ~16–20 分钟**，以及如何用原生 ARM64 runner 把包含实机 `docker run` 和 `kind` K8s 切主冒烟的多架构发版从 **87 分钟压到 6 分钟**。

---

## 5 层验证金字塔

没有任何单一测试层能抓住所有类型的数据库 Bug：单测抓不到线级协议细节，协议测试抓不到长时运行竞态，混沌压测抓不到 5% 的热路径性能回退。Rudis 叠了五层互补防线：

| 层级 | 运行内容 | 实际拦截过的真实 Bug |
|---|---|---|
| **1. Rust 单测、E2E 与 Miri** | 811 个单测 + `io_uring`/`epoll` 双驱动跨线程与 E2E + `compact.rs`/`smallhash.rs` Miri 检查 | `unsafe` 未定义行为、`io_uring` 与 `epoll` 行为差异、分配器/生命周期回归 |
| **2. 89 套未修改 Redis/Valkey TCL** | 全数据类型、Lua、Function、ACL、驱逐、`WAITAOF`、RDB/AOF、`PSYNC2`、Cluster 切主、ASM（`scripts/ci_local.sh`） | 3.5 MiB `slowlog` 泄漏（`unit/lazyfree`）、`SELECTDB` 串进 ASM 流、1 ms 截止时间舍入偏差 |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` × 13 场景 | `redis-py 8` RESP3 `%N` Sentinel map 崩溃、`slave_for` `READONLY` 语义 |
| **4. 24/7 混沌 Soak 与 Fuzzing** | 6 节点集群混沌（`soak_cluster.py`）+ 1M+2R HA 混沌（`soak_ha.py`）+ 全协议解析器 Fuzzing（`RESP`、`RESTORE`、RDB/AOF、集群总线） | 切主竞态、`KNN 2^63` OOM 解析漏洞、主从 `DEBUG DIGEST` 一致性校验 |
| **5. 自动化 `memtier` A/B 门禁** | `scripts/check_perf_regression.py` 每次晋升前与 `origin/main` 交错对比 | 无意引入的热路径堆分配、锁竞争、`Vec` 倍增退化 |

### `scripts/tcl_skips/` 的诚实纪律
借用 Redis 官方 TCL 套件，前提是**绝不对失败作弊**。Rudis 里每一条跳过的 TCL 用例都必须写在 `scripts/tcl_skips/` 下，并在条目正上方用注释写明**架构原因**——例如杀掉 `fork()` 出来的 `BGSAVE` 子进程（Rudis 无 `fork()`），或者测试未发布的 Redis 类型（`ARSET`）。凡是因为 Rudis 行为不对而失败的用例，绝不允许跳过，必须修到绿。

### 真实客户端抓出 TCL 测不到的线级 Bug
TCL 测试通过自带客户端走 RESP2，而生产应用通过各语言主流 SDK 走 RESP3。我们维护的 `scripts/client_compat/run.py` 覆盖 **7 大 SDK**（Python、Go、Node.js、Java 以及 Valkey 官方 Rust 内核的 `valkey-glide`）。给矩阵加上内建 Sentinel HA 场景当天，`redis-py 8.1` 就当场报错——它默认协商 RESP3 并期待 `SENTINEL` 返回 RESP3 `%N` map 而非 RESP2 `*2N` 数组。6 行代码修掉，替所有未来 Python 用户提前排雷。

---

## 本地全量 CI：从 85 分钟压到 ~16–20 分钟

跑一次要 85 分钟的测试套注定会被跳过。我们通过三步把 `scripts/ci_local.sh --full` 压到了 **16–20 分钟**：

1. **统一编译一次，扇出 5 条并行流水线**：提前编好 release 二进制、release 测试和 coverage 产物，随后 5 路并行跑 `release`（io_uring 单测+跨线程+E2E）、`coverage`（debug epoll+覆盖率报告）、`tcl-core`、`tcl-repl` 与 `tcl-persist-cluster`。
2. **Linux 网络 + PID 命名空间硬隔离并绑不重叠 CPU 核**：同机并行跑 5 套 Redis 测试过去常撞端口或被 `pkill` 误杀。给每条 TCL 流水线套上 `unshare --net --pid --fork` 并分配独占核后，彻底消除互相干扰——同时把过去单线程串行掩盖掉的真实时序 Bug（如 1 ms 时钟舍入误差）全逼了出来。
3. **`staging → main` 自动晋升（`scripts/ci_nightly.sh`）**：禁止直接推 `origin/main`。开发先过 `--pre-push`（逐 commit 跑 fmt、clippy 与 811 单测）推到 `origin/staging`；只有 `scripts/ci_nightly.sh` 跑通全部 5 条全量 CI **外加** `memtier` A/B 门禁后，`origin/main` 才自动 fast-forward。

---

## 多架构发版：从 87 分钟（QEMU）压到 6 分钟（原生 ARM64 + `kind` 实机冒烟）

初版多架构（`linux/amd64` + `linux/arm64`）GHCR 发版在 x86_64 runner 上用 QEMU 模拟编译 Rust，虽然成功了，但耗时高达 **1 小时 26 分 49 秒**。

把 `.github/workflows/release.yml` 切到 **GitHub 原生 runner**（`ubuntu-22.04` 编 `x86_64-linux-gnu`、`ubuntu-24.04-arm` 编 `aarch64-linux-gnu`）后，整条流水线直接压到 **6 分 32 秒**：

1. **`build`（并行 ~4m20s）**：原生编译双架构 fat-LTO 二进制并打包 `.tar.gz` + `.sha256`；
2. **`release`（12s）**：从 `CHANGELOG.md` 提取对应版本日志发布 GitHub Release；
3. **`docker-build` + `docker-merge`（缓存下 ~45s）与 `helm`（11s）**：原生构建 `amd64`/`arm64` 镜像并用 `docker buildx imagetools create` 合并多架构索引，同时推送 OCI Helm Chart 到 `oci://ghcr.io/warrenzhu25/charts/rudis`；
4. **`smoke-e2e`（1m03s）**：在干净 runner 上直接实跑 `README.md` 里的命令——拉取 `ghcr.io/warrenzhu25/rudis:v0.1.0` 做 `docker run`（校验 UID `1000`、6379 `SET`/`GET` 与 9121 `/healthz`、`/readyz`、`/metrics`），再拉起真实 **`kind` K8s 集群**从 OCI 仓库安装 `standalone` 与 **3-Pod `mode=ha`**（`kubectl delete pod rudis-ha-0 --grace-period=0 --force` 强杀主 Pod 验证自动选主与零丢写）。

正是这个 `smoke-e2e` job 在首次运行时就抓出了 `Dockerfile` 里的 `--metrics-bind 127.0.0.1` Bug，拦在了对外发版之前。

---

## 小结

测试不是引擎写完后再补的装饰品，它本身就是产品。89 套官方 TCL、7 大真实 SDK、24/7 混沌 Soak、`memtier` A/B 门禁和实机 `docker run` + `kind` 切主冒烟，把每一次重构从赌博变成了常规动作。

准备好提你的第一个 PR 了吗？下一篇[第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](07-contributing-guide-and-codebase-map.md)直接带你上手代码。

---

# 第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线

*《[Rudis 内部原理](README.md)》系列第 7 篇。*

前 6 篇讲的是 Rudis **为什么**这样设计。这最后一篇面向动手：如果你想修一个 Bug、补一条缺失的 Redis 命令（比如 Issue #1 `CONFIG GET` 或 Issue #2 `CLUSTER MYSHARDID`），或者优化一条热路径，这里给出了提交第一个高质量 PR 所需的全部代码地图、6 步接入清单和工程红线。

---

## 快速定位 `src/` 模块

Rudis 的请求链路非常清晰：从网络字节流自上而下穿过解析、路由，落到目标 shard 的本地哈希表再原路返回。记住下面这张纵向地图，几秒钟就能找到任何功能的归属文件：

| 模块路径 | 核心职责 | 常见 PR 场景 |
|---|---|---|
| `src/main.rs`、`src/server.rs` | CLI 解析、shard 绑核启动、`io_uring`/epoll 初始化、cron 定时任务、`SIGHUP` TLS 热重载 | 新增启动参数或后台维护协程 |
| `src/config.rs`、`src/connection/config.rs` | `rudis.conf` 解析、`CONFIG GET/SET/REWRITE`、`CONFIG_SET_DIRECTIVES` | 补全或修复配置项（如 Issue #1） |
| `src/resp.rs` | 零拷贝 RESP2/RESP3/Memcached 解析器与 `enum Command` | 新增命令分支或解析新参数 |
| `src/connection/client_loop.rs`、`squash.rs`、`resp_write.rs` | Socket 读写循环、pipeline 聚合（`remote_batches`）、RESP2/RESP3 回复编码 | 批处理快路径、RESP3 编解码、客户端限流 |
| `src/router.rs` | Key 哈希路由（`target_shard_and_hash`）、跨核 Mesh（`execute_remote*`）、`XShardWriteGuard` seqlock | 多 key 或跨 shard 编排 |
| `src/shard.rs` | Per-shard actor 循环（`ShardMessage`）、64 字节 `CompactResp`、命令分发 | 把新 `Command` 接到 shard 执行 |
| `src/table.rs`、`src/compact.rs`、`src/packedset.rs`、`src/zindex.rs` | `RudisFlatTable`（DashTable）、`CompactKey`（24 B）、`CompactStr`（16 B）、数据结构与 LRU/LFU | 数据类型命令、TTL、内存布局（Issue #5） |
| `src/aof.rs`、`src/aof/encode.rs`、`src/redis_rdb.rs` | RDB v11 读写、AOF 持久化、确定性写命令重编码（`command_to_resp`） | 任何新写命令或 RDB/AOF 变更 |
| `src/replication.rs` | `PSYNC2`、并行全量同步、双通道复制、`RdbSpool`（`memfd_create`）、`WAIT`/`WAITAOF` | 主从复制协议与同步逻辑（Issue #4） |
| `src/cluster.rs` | Gossip、`CLUSTER *`、`MOVED`/`ASK`、ASM（`CLUSTER MIGRATION`）、内建 Sentinel HA | 集群命令与高可用（Issue #2、#3） |
| `src/scripting.rs`、`src/acl.rs`、`src/telemetry.rs` | Lua 5.4 VM & Function、ACL 权限、`/metrics` 与 `/healthz`/`/readyz` 探针 | 脚本、安全、HTTP 观测 |
| `src/tiering.rs`、`src/search.rs` | Per-shard NVMe 分层（`TierManager`）、多 shard HNSW 向量检索（`FT.*`） | 分层存储或 AI/向量功能 |

---

## 实战演练：端到端新增一条 Redis 命令

假设你要实现一条集群子命令（如 `CLUSTER MYSHARDID`）或一条新的写命令，完整链路会经过以下 6 个位置：

**第 1 步 — 线级解析（`src/resp.rs`）。** 在 `enum Command`（或子命令枚举）里加分支，并在 `parse_command` 校验参数个数与类型。报错文案请严格对齐 Redis 习惯（如 `ERR wrong number of arguments for '<cmd>' command`），官方 TCL 套件经常断言错误前缀。

**第 2 步 — 注册元数据与 ACL 分类（`src/command_table.rs`、`src/acl.rs`）。** 声明 arity、flags（`readonly`/`write`/`fast`/`noscript`）、key 位置和 ACL 分类（`@read`/`@write`/`@keyspace`/`@admin` 等），保证 `COMMAND`、`COMMAND INFO`、`COMMAND DOCS` 与 ACL 自动同步。

**第 3 步 — 路由与执行（`src/connection/`、`src/router.rs`、`src/shard.rs`、`src/table.rs`）。**
- **单 key 命令**：通过 `router.target_shard_and_hash(key)` 路由并在 `RudisTable`（或 `src/shard.rs`）实现；若是高频单 key 命令，顺便确认能否直接融入 `src/connection/squash.rs` 的 `remote_batches`。
- **无 key 服务端/集群命令**（如 `CLUSTER MYSHARDID`）：直接在 `src/connection/` 或 `src/cluster.rs` 响应，无需跨核转发。
- **多 key 命令**：注意 `cross-shard-strict` 语义（见 `docs/differences.md`），用 `router.execute_remote_many` 或 `squash.rs` 按 shard 聚合。

**第 4 步 — 写命令确定性重编码（`src/aof/encode.rs`）。** 这是写命令最容易踩的坑：**Rudis 对 AOF 和复制没有通用兜底序列化。** 每条写命令都必须在 `command_to_resp` 里显式编成确定性效果（例如把相对过期 `EX 10` 转成绝对 `PEXPIREAT <ms>`，把随机 `SPOP` 转成 `SREM <被弹出元素>`）。如果漏掉这一步，单机单测全绿，但 AOF 重启恢复和主从复制会静默丢写！

**第 5 步 — 兼顾 RESP2 与 RESP3 回复（`src/connection/resp_write.rs`）。** 凡是返回 map（`%N`）、set（`~N`）、double（`,`）或 null（`_\r\n` vs `$-1\r\n`），务必检查 `CURRENT_CLIENT_RESP3`，让 `redis-py 8` 和 `valkey-glide` 原生解码。

**第 6 步 — 在合适层级补测试。** 在对应模块 `tests.rs` 补单测、在 `tests/e2e_commands.rs`（或 `e2e_cluster.rs` / `e2e_replication.rs`）补 TCP 端到端测试；若 Redis 官方 TCL 有对应套件，直接跑一遍确认。

---

## Review 与 CI 严格守卫的 5 条工程红线

理解这五条红线背后的原因，能帮你省下好几轮 CR 往返：

1. **绝不阻塞 Monoio shard 事件循环。** 每条 shard 线程在同一条 `io_uring`/epoll 循环上复用成百上千条连接，一旦在请求协程里调用 `std::thread::sleep`、阻塞 `std::net` 或重同步磁盘 I/O，整核所有连接都会卡死。请统一使用 `monoio::time::sleep` 与异步 I/O。
2. **每个 `unsafe` 块必须带 `// SAFETY:` 注释。** 全 crate 开启 `#![deny(clippy::undocumented_unsafe_blocks)]`，漏注释直接过不了 clippy。若改动涉及 `src/compact.rs` 或 `src/smallhash.rs`，请额外跑 `scripts/miri_compact.sh` / `scripts/miri_smallhash.sh` 验证零 UB。
3. **守住编译期结构体尺寸。** `RudisEntry == 40 B`、`RudisValue == 16 B`、`CompactKey == 24 B`、`CompactResp == 64 B` 都有编译期断言；`RudisEntry` 多 8 字节在千万 key 下就是 +80 MB。
4. **绝不把真 Bug 藏进 `scripts/tcl_skips/`。** 只有确属架构差异（如无 `fork()`）的用例才允许跳过，且必须在条目上方写明原因。
5. **一个逻辑改动一个 Commit，使用 Conventional Commits 标题。** 如 `feat(cluster): ...`、`fix(commands): ...`、`perf(table): ...`，方便 `git bisect` 和 `--pre-push` 逐 commit 检查。

---

## 本地开发与验证命令

```bash
# 1. 快速开发循环（约 10 秒：格式化、clippy、811 个单测）
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --lib

# 2. 定向跑 TCP 端到端测试
cargo build --bin rudis
cargo test --test e2e_commands -- my_new_test
cargo test --test e2e_replication -- --test-threads=1

# 3. 跑单个 Redis 官方 TCL 测试套
cargo build --release --bin rudis
SKIP_BUILD=1 bash scripts/run_redis_test_suite.sh 16379 unit/type/string 1

# 4. 提 PR 前跑一次完整 pre-push 门禁
bash scripts/ci_local.sh --pre-push origin/main HEAD
```

准备好动手了吗？欢迎直接去 GitHub 认领 [`good first issue`](https://github.com/warrenzhu25/rudis/labels/good%20first%20issue) 和 [`help wanted`](https://github.com/warrenzhu25/rudis/labels/help%20wanted) —— **Issue #1**（`CONFIG GET` 补全）和 **Issue #2**（`CLUSTER MYSHARDID`）范围清晰、非常适合作为第一个 PR，提完 PR 后自动化 Pre-Review 与 CI 会立刻帮你验证。

---

# 第 8 篇：用 Linux `perf` 全量体检与压榨每一个子系统


只跑 `SET` 和 `GET` 的基准测试会掩盖一半真实数据库的性能短板。在 `v0.1.0` 发布后，我们对 Rudis 支持的**所有剩余核心子系统**做了一次全面体检——涵盖 RDB 快照（含 8 进程单机 Valkey）、AOF 持久化、Pub/Sub 与分片 Pub/Sub、RediSearch 与 HNSW 向量检索、Lua 脚本、Streams、JSON、概率结构、阻塞 `BLPOP` 以及 ACL / TLS 1.3——统一在 8 物理核（`[8-15]` 服务端、`[0-7]` 客户端）上正面对比 **Valkey 8.1.9** 与 **Dragonfly v1.39.0**。

凡是落后的地方，我们绝不靠猜：直接上 `perf record -e task-clock:u` 抓热点符号、定位根因、外科手术式修复，再跑同轮 A/B 复测。四轮集中 Profile 与架构优化下来，原本落后的 **Pub/Sub** 与 **RediSearch / HNSW** 直接拿到 **2.1×–19.6×** 提速，在全部扇出与检索场景反超两位竞品。

---

## 全子系统基线：Rudis 已经大幅领先的领域

在动第一行热路径代码前，新增的全套子系统基准（[`rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)、[`aof_persistence.md`](../../benchmarks/aof_persistence.md)、[`subsystems.md`](../../benchmarks/subsystems.md)）先验证了 Rudis thread-per-core + `io_uring` 架构天然领跑的板块：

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

初测明确暴露出两块短板：**Pub/Sub 扇出与多通道吞吐**，以及 **RediSearch / HNSW**。下面按「背景 → 瓶颈 → 修复 → 结果」逐轮复盘。

---

## 第一轮：Pub/Sub & Sharded Pub/Sub 提速 +115% ~ +248%（`6740198`）

- **背景：** Rudis 的 `PubSubHub` 按 shard 局部持有（`Rc<RefCell<PubSubHub>>`），并用无锁 `presence_table` 位图跳过无订阅者的 shard。无订阅者快路径已经跑到 **3.38M pub/s**（3.95× Valkey），但 1→100 扇出（P8）仅 **2.66M deliv/s**（落后 Dragonfly 的 6.14M），64ch/64sub `PUBLISH`（P16）也落后于 Valkey 和 Dragonfly（`394K` vs `556K` / `511K pub/s`）。
- **问题（`perf record -e task-clock:u`，6K 样本，0 丢样本）：** **超过 22% 的 CPU** 烧在 `flume` 逐条回执通道（`<flume::Sender<usize>>::send`、`RecvFut::poll_inner`、`Waker` 队列）与 `IoUringDriver::inner_park` 上。根因在于 `Command::Publish` 与 `Command::Spublish` 没进 `src/connection/squash.rs` 的 pipeline 合并路径——P8/P16 下每条发布命令都要单独发起跨 shard 往返并顺序 `await`，不仅多出 8–16 倍跨核同步，还让订阅端无法把同一批消息合并成一次 `io_uring` 写；同时 `PubSubHub::publish` 在订阅者循环内重复查 `client_resp3` 与 TLS。
- **修复：**
  1. 在 `src/connection/squash.rs` 中将 `Command::Publish`（复用 `presence_table` + `folded_int_sums`）与 `Command::Spublish`（按 `target_shard_for_slot` 路由）直接折叠进 `remote_batches`。
  2. 在 `src/server.rs` 的 `ShardMessage::Batch` 中直通 `cross_shard_pubsub`，结果直接写入无锁 `BatchResponder` 槽位（零 `flume` 回执分配）。
  3. 在 `src/pubsub.rs` 中将 `self_cid` 与 `has_resp3` 提到订阅者循环外。
- **结果（[`docs/benchmarks/pubsub.md`](../../benchmarks/pubsub.md)）：**

| Pub/Sub 场景（8 物理核，64 B） | Rudis 优化前 | **Rudis 优化后** | 提升 | Valkey 8.1.9 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **无订阅者 `PUBLISH`（P16）** | 3,384,962 /s | **3,554,041 /s** | +5.0% | 854,038 /s | 1,822,777 /s |
| **1→100 扇出（P8）** | 29,979 pub/s (2.66M deliv/s) | **104,431 pub/s (9.27M deliv/s)** | **3.48× (+248%)** | 34,944 /s (3.10M) | 63,141 /s (6.25M) |
| **64ch/64sub `PUBLISH`（P16）** | 393,581 /s | **1,006,472 /s** | **2.56× (+156%)** | 558,483 /s | 481,172 /s |
| **64ch/64sub `SPUBLISH`（P16）** | 492,306 /s | **1,059,516 /s** | **2.15× (+115%)** | 566,505 /s | 512,933 /s |
| **1→100 端到端 p99.9 延迟** | 902 µs | **564 µs** | **−37.5%** | 961 µs | 1,071 µs |

---

## 第二轮：RediSearch 算法排雷 + HNSW `perf` 热路径优化（`155710b`、`74cd336`）

- **背景：** 在 **20,000 × 128D 聚类 FLOAT32 向量**（50 个语义簇，100 条查询暴力精确真值）上，Rudis 的 **Recall@10 高达 99.1%**（远超 Dragonfly 的 **72.9%**），但初始 QPS 与内存显著落后（KNN-10 `2,779` vs `15,517`、TAG+KNN `1,217` vs `4,463`、单文档 `12,124 B` vs `2,815 B`）。
- **问题：** 代码审查叠加 `perf record -e task-clock:u`（10K 样本，0 丢样本）抓出两层硬伤：
  1. **隐性 O(N) 全表扫描与向量重复存储（`src/search.rs`）：** `knn_search` 每次查询竟全表扫描 20,000 条 `DocMeta` 只为判断 `has_multi_chunks: bool`；`TagFilter` 缺少倒排索引导致每次全表扫描；`bm25_score` 在每条 posting 循环内重复哈希词项并计算 `ln()`；`add_hash_document` 还把 512 B 二进制向量转成 ~1.5 KB UTF-8 乱码 `\u{FFFD}` 塞进 `doc.fields`，并把单块向量多拷贝一份进 `multi_vector_fields`。
  2. **HNSW 内循环 CPU 热点（`src/vector.rs`）：** `cosine_distance_avx2` 独占 **49.8% CPU**（每次边比较重复算 3 次点积 + `sqrt`），`search_layer` 每次新建 `HashSet<usize>`（`Sip13Rounds` + `reserve_rehash` + `do_rallocx`）再吃掉 **10.1% CPU**。
- **修复：**
  - 增加 O(1) `multi_chunk_counts` 计数器、`tag_index` 倒排索引、把 `idf`/`inv_avgdl` 提到循环外、`And` 从小倒排链出发直接交集、`select_nth_unstable_by` Top-K 局部排序，并彻底移除向量 UTF-8 转换与冗余拷贝。
  - 在 `HnswNode` 预存 `inv_norm: f32`（余弦距离退化为单次 SIMD `dot_product`、0 `sqrt`、0 `Cow`），并用线程局部零分配代际表 `VisitedTable`（`Vec<u32>` + `epoch`，仅 `epoch += 1` 复位）替换 `HashSet<usize>`。
- **结果：** `Pure HNSW KNN-10` 飙升 **4.1×–5.4×**（`2,779 → 11.4K–15.1K QPS`，保持 **99.1% Recall@10**），`TAG+KNN` 飙升 **6.33×**（`1,217 → 7,700 QPS`，**反超 Dragonfly +72.5%**），单文档内存下降 **−30.1%**（`12,124 → 8,479 B/doc`），写入提速 **+40.4%**。

---

## 第三轮：Full-Text BM25 & `evaluate_ast` 提速 8.86× 到 18,464 QPS（`29246bf`）

- **背景：** 第二轮后，全文检索 BM25（`@title:(topic_k engine)`）停在 7,718 QPS，仍落后 Dragonfly 的 16,180 QPS。
- **问题（`perf record -e task-clock:u`，38K 样本，0 丢样本）：** **超过 77% 的 CPU** 消耗在 `evaluate_ast`（47.3%）、`std::collections::HashMap` 在 `u32` `DocId` 上的 SipHash（16.2%）以及 `QueryAst::FieldScope` 新建第二份 `HashMap` 并逐条重哈希（13.7%）。
- **修复（`src/search.rs`）：**
  1. 在 `InvertedIndex` 新增按 `DocId` 稠密索引的 `doc_lens: Vec<u32>`，BM25 循环从 SipHash 查表改为 O(1) L2 数组直读。
  2. 将 `DocScoreMap`、`id_to_meta`、`key_to_id` 统一切换为 `hashbrown::HashMap`（foldhash）。
  3. `QueryAst::FieldScope` 改为原地 `sub_scores.retain(...)`，零二次分配。
- **结果（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)）：**
  - **Full-Text BM25：** `2,083 → 7,718 → 18,464 QPS`（相比基线 **8.86×**，p50 **1.47 ms**，**反超 Dragonfly +14.1%!**）。
  - **Text Pre-Filter KNN-10：** `1,378 → 7,238 → 11,735 QPS`（相比基线 **8.52×**）。

---

## 第四轮：消除全局 `SEARCH_INDICES` 锁与双写（写入提速 14.0×，四项查询全面反超 Dragonfly）

- **背景：** 第三轮后 Rudis 已在 BM25 与 `TAG+KNN` 领先 Dragonfly，但 20K 文档 HNSW+TEXT+TAG 写入仍只有 **1,491 docs/s**（13.42 s vs Dragonfly 0.56 s），且单文档内存高达 **8,479 B/doc**（181.6 MB PSS vs Dragonfly 109.5 MB）。
- **问题：** 审计 `src/connection/cmd_meta.rs`、`src/connection/local_command/json.rs` 与 `src/shard.rs::init_search_index` 后抓出了历史遗留的「双写」元凶：每个 `ShardDb` **早已**在本地无锁维护各自的 `search_indices`，`Router::ft_search` 也早已向各分片 scatter-gather——但每次 `HSET`、`JSON.SET`、`DEL` 与 `FT.CREATE` 回填仍同时调用全局 `SEARCH_INDICES` 的 `RwLock<InvertedIndex>`（`index_document_hook` / `delete_document_hook`），导致 8 核写入串行争抢一把全局写锁，还在内存里白白构建了一份 2 万节点的全局 HNSW 副本（约 63 MB 死内存，同时污染 L3 缓存与 TLB）。
- **修复：**
  1. 新增 `SearchIndexStats` 与 `ShardMessage::SearchInfo` / `Router::ft_info`（跨分片汇总统计）以及 `ShardMessage::SearchAddDoc` / `Router::ft_add`（按 `doc_id` 路由到所属分片），使读写命令彻底不再依赖全局文档副本。
  2. 移除 `reindex_hash_for_search`、JSON 写路径、`DEL`/`UNLINK` 及 `init_search_index` 中所有全局 `index_document_hook` / `delete_document_hook` / `global_idx.write()` 双写，`SEARCH_INDICES` 仅保留轻量级 schema 注册表职责。
- **结果（[`docs/benchmarks/search_hnsw.md`](../../benchmarks/search_hnsw.md)）：**

| Search / HNSW 场景（20K × 128D，8 核） | Rudis 基线 | Rudis 第三轮 | **Rudis 第四轮** | 总提升 | Dragonfly v1.39 |
|---|---:|---:|---:|---:|---:|
| **写入建索引（20K HNSW+TEXT+TAG）** | 1,062 docs/s | 1,491 docs/s | **20,831 docs/s (0.96 s)** | **19.62×** | 35,880 docs/s (0.56 s) |
| **内存占用** | 12,124 B/doc | 8,479 B/doc | **4,791 B/doc (111.4 MB)** | **−60.5%** | 2,930 B/doc (109.5 MB) |
| **Pure HNSW KNN-10** | 2,779 QPS | 11,426 QPS | **19,742 QPS (99.3% Recall)** | **7.10×** | 17,517 QPS (74.5% Recall) |
| **TAG Pre-Filter KNN-10** | 1,217 QPS | 7,700 QPS | **11,585 QPS** | **9.52×** | 4,795 QPS |
| **Full-Text BM25** | 2,083 QPS | 18,464 QPS | **21,769 QPS** | **10.45×** | 16,206 QPS |
| **Text Pre-Filter KNN-10** | 1,378 QPS | 11,735 QPS | **15,647 QPS** | **11.35×** | 13,384 QPS |

---

## 安全加固彩蛋：堵死 Lua 沙箱逃逸口（`0f0d483`）

- **背景：** 顺手审计 `src/scripting.rs` 时发现，`ScriptVm::new()` 用的是 `mlua::Lua::new()`（`StdLib::ALL_SAFE`）。
- **问题：** 虽然清掉了 `dofile`、`loadfile`、`print` 和大部分 `os`，但 `io`（`io.open`/`io.popen`）、`package`（`package.loadlib`/`require`）以及接受二进制字节码的 `load()` 在 `EVAL` 与 `FCALL` 中仍可访问。
- **修复：** 改用 `new_sandboxed_lua()` 调用 `Lua::new_with(TABLE | STRING | UTF8 | MATH | COROUTINE | OS)`，从根源**不加载** `IO`、`PACKAGE`、`DEBUG` 到 C Lua 状态机，并包装 `load` 强制纯文本 `"t"` 模式。
- **结果：** 新增 `test_lua_sandbox_blocks_unsafe_globals_and_bytecode_e2e` 覆盖 `EVAL` 与 `FCALL` 全部逃逸向量，30/30 `e2e_scripting` 测试全绿。

---

## 小结

这轮优化再次印证了一条朴素的工程铁律：**跑真实全量基准 → `perf` 定位头号符号 → 精准修复 → 同轮 A/B 复测**。消灭逐条跨核 `flume` 往返让 Pub/Sub 飙升 **3.5×**；预计算 `inv_norm`、稠密数组 + foldhash 替换 `HashSet` 与 SipHash，再加上移除全局 `SEARCH_INDICES` 锁与双写，让 Search/HNSW 拿到 **7.1×–19.6×** 跨越式提升——全部 4 项查询指标全面反超 Dragonfly v1.39，总内存几乎持平（111.4 vs 109.5 MB），Recall@10 高达 **99.3% vs 74.5%**。
