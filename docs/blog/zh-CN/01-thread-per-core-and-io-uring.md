> **语言：** [English](../01-thread-per-core-and-io-uring.md) | **中文**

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
