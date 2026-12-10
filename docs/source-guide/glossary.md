# 术语表：读 Rudis 源码时常见的名词

博客和源码导读里反复出现的名词集中在这里。每条先用一两句话说明它是什么，再指出代码大致在哪个文件，方便对照着读。按“从一条请求进来，到数据落盘、复制、扩展”的顺序排列，不按字母序。

> 只解释 Rudis 里的用法。Redis 本身的概念（如 RDB、AOF、Cluster 槽）只在 Rudis 做法不同时才展开。

---

## 一、线程模型与运行时

| 名词 | 是什么 | 代码在哪 |
|---|---|---|
| **Shard（分片）** | 一个绑定在某个 CPU 核上的工作线程，以及它独占的那一份数据。整个 keyspace 按 key 的哈希分到各个 Shard，Shard 之间不共享数据。文中的“核”“分片”“Shard”多数时候指同一件事。 | `src/server.rs`（`run_shard_worker`） |
| **Thread-per-Core（每核一线程）** | 每个 CPU 核只跑一个线程、一个事件循环，数据不跨线程共享。和“多个线程抢同一把锁”的模型相对。 | `src/main.rs`、`src/server.rs` |
| **`ShardDb`** | 一个 Shard 私有的数据库对象，包含 16 个逻辑 DB、过期与淘汰状态等。只在本线程内使用，所以用 `Rc<RefCell<ShardDb>>` 而不是 `Arc<Mutex<…>>`。 | `src/shard.rs` |
| **monoio** | 字节跳动开源的单线程异步运行时。Rudis 用的是仓库里打过补丁的版本（`vendor/monoio/`）。 | `vendor/monoio/` |
| **`io_uring` / epoll** | Linux 的两种 I/O 机制。`io_uring` 通过共享的提交/完成队列批量提交 I/O，系统调用更少；被容器的 seccomp 拦截或内核不支持时，Rudis 退回 epoll。 | `src/server.rs`（`shard_uring_builder`） |
| **FusionDriver / LegacyDriver** | monoio 的两种驱动：前者优先用 `io_uring`、不可用时用 epoll；后者只用 epoll。 | `src/server.rs` |
| **`SO_REUSEPORT`** | 让多个线程各自监听同一个端口，由内核按连接的四元组哈希分配。Rudis 每个 Shard 一个监听套接字。 | `src/server.rs`（`accept_loop`） |
| **连接领养（AdoptConnection）** | 内核哈希分得不均时，接到连接的核把文件描述符通过邮箱交给最空闲的核处理。 | `src/conn_balance.rs`、`src/server.rs` |
| **`CatchUnwind`** | 包在每个连接任务外面的包装器：一个连接里的 panic 只断开这个连接，不会让整个 Shard 线程崩溃。 | `src/server.rs` |
| **Fail-Fast（快速失败）** | 任何一个 Shard 线程意外退出，整个进程立即退出，交给 systemd/K8s 重启，而不是带着一个死掉的分片继续运行。 | `src/server.rs`（`supervise_shard`） |

## 二、请求路径与跨核通信

| 名词 | 是什么 | 代码在哪 |
|---|---|---|
| **RESP / RESP3** | Redis 的线协议。Rudis 先把字节流解析成 `Command` 枚举，再执行。 | `src/resp.rs`、`src/resp3.rs` |
| **`Command`** | 解析后的一条命令。大小在编译期被限制在 128 字节以内，避免枚举越长越大。 | `src/resp.rs` |
| **Pipeline Squashing（流水线折叠）** | 一个 pipeline 里连续的多条命令，按目标 Shard 合并成一条批量消息发出去，减少跨核消息数。 | `src/connection/squash.rs` |
| **Mailbox（邮箱）** | Shard 之间传递消息的通道。每对 Shard 之间有一条单生产者单消费者队列，整体是 N×N 的网格。 | `src/mailbox.rs`、`src/server_mailbox.rs` |
| **SPSC 队列** | Single-Producer Single-Consumer：只有一个线程写、一个线程读的无锁队列，不需要 CAS 循环。 | `src/mailbox.rs` |
| **Dekker 唤醒** | 接收方没事做时会睡眠；发送方写入消息后，用一对内存屏障判断对方是否已睡，只在需要时唤醒，避免每条消息都发一次唤醒。 | `src/mailbox.rs` |
| **`ShardMessage`** | 邮箱里传递的消息枚举，例如 `FastGet`、`Mget`、`AdoptConnection`、`AsmDumpStep`。 | `src/shard_messages.rs` |
| **`Router`** | 每个 Shard 上的路由器：根据 key 算出归属的 Shard，本核的直接执行，别的核的通过邮箱转发并等待结果。 | `src/router.rs`（及 `router_*.rs`） |
| **Scatter-Gather** | 多键命令（如 `MGET`）把 key 按 Shard 拆开并行发出（scatter），再把结果按原顺序拼回（gather）。 | `src/router.rs` |
| **撕裂读（torn read）** | 一个跨核 `MGET` 读到了另一个跨核 `MSET` 只写了一半的结果。 | `src/router.rs` |
| **Seqlock（顺序锁）** | 写方写前写后各把版本号加一；读方读前读后比较版本号，不变就说明期间没有写入，变了就重读。读方不加锁。Rudis 用按 key 哈希分条带的 seqlock 防撕裂读。 | `src/router.rs` |
| **VLL** | Very Lightweight Locking：多键操作按固定顺序给涉及的分片（或条带）加轻量锁，避免死锁。Rudis 在乐观的 seqlock 读重试失败时用它兜底，Dragonfly 也用这个思路。 | `src/router.rs` |
| **Hot Key 影子缓存** | 某个 key 被其他核频繁读取时，在读方核上缓存一份副本，写入时失效，减少跨核请求。 | `src/hot_cache.rs` |

## 三、内存与数据结构

| 名词 | 是什么 | 代码在哪 |
|---|---|---|
| **`CompactKey`** | 24 字节的 key 表示，短 key 直接内联，还在里面塞进了 40 位的过期时间。 | `src/compact.rs` |
| **`CompactStr`** | 16 字节的字符串值表示：短串内联，长串放堆上；只含特定字符集（如十六进制）的串会按 4/5/6 位压缩。 | `src/compact.rs` |
| **`RudisEntry`** | 哈希表里的一条记录（key + value + 元数据），编译期断言恰好 40 字节。 | `src/table.rs` |
| **Niche 优化** | Rust 利用类型里不可能出现的位模式（比如非空指针不会是 0）来存放枚举的标签，让 `Option<T>` 等不额外占空间。Rudis 靠它把值枚举压到 16 字节。 | `src/table.rs` |
| **DashTable** | 可扩展哈希表：一个目录指向多个段（segment），满了只分裂一个段，不需要一次性 rehash 整张表，因此没有扩容停顿。Rudis 的实现叫 `RudisFlatTable`，段叫 `RawSegment`。 | `src/table/flat.rs` |
| **控制字节组 / Stash** | 每个段用一组控制字节记录各槽位 key 哈希的几位，查找时一次比较 16 个槽；放不下的少量记录先放在额外的 Stash 槽里。思路来自 SwissTable。 | `src/table.rs`、`src/table/flat.rs` |
| **惰性过期 / 主动过期** | 读到一个已过期的 key 时当场删除（惰性）；后台每 100 ms 抽样清理一批过期 key（主动）。 | `src/table/string.rs`、`src/shard.rs` |
| **Small/Packed 编码** | 集合类型在元素少时用紧凑的连续内存（如 `SmallHash`、`PackedHash`、`PackedList`、`PackedSet`、`PackedZSet`），元素多时晋升为完整结构。相当于 Redis 的 listpack/intset。 | `src/smallhash.rs`、`src/packed*.rs` |
| **`PageStore`** | 集合类型共用的紧凑页存储引擎，把元素放进定长页里，减少单个元素的堆分配。 | `src/pagestore.rs` |
| **`ZIndex`** | 有序集合的排序索引，用分段的定长数组代替 Redis 的跳表。 | `src/zindex.rs` |
| **PEL** | Pending Entries List：Stream 消费者组里“已投递、未确认”的消息列表。 | `src/table/stream.rs` |

## 四、持久化与复制

| 名词 | 是什么 | 代码在哪 |
|---|---|---|
| **无 `fork()` 快照** | Redis 靠 `fork()` 子进程写 RDB。Rudis 由各 Shard 在自己的事件循环里分步遍历数据、逐段写出，不复制整个进程的内存。 | `src/redis_rdb.rs`、`src/snapshot.rs` |
| **每分片 AOF** | 每个 Shard 写自己的 AOF 文件，各自刷盘；由 manifest 记录文件组成。 | `src/aof.rs`、`src/aof_manifest.rs` |
| **组提交（group commit）** | `appendfsync always` 下，把同一批次的多条写合并成一次 `fsync`。 | `src/aof.rs` |
| **`PSYNC2`** | Redis 的复制协议，支持断线后按 offset 增量续传。Rudis 兼容它。 | `src/replication.rs` |
| **双通道复制（RDB channel）** | Redis 8 引入的方式：全量同步时 RDB 走一条单独的连接，增量命令流走另一条，两者并行。 | `src/replication.rs` |
| **`DFLY FLOW`** | Dragonfly 的复制协议：每个分片一条连接并行同步。Rudis 支持用它从 Dragonfly 或在 Rudis 之间做并行全量同步。 | `src/replication.rs` |
| **`memfd_create`** | Linux 的“内存文件”：有文件描述符但不落盘。Rudis 用它暂存收到的 RDB，加载时不必写磁盘。 | `src/replication.rs`（`RdbSpool`） |

## 五、集群与扩展

| 名词 | 是什么 | 代码在哪 |
|---|---|---|
| **槽（slot）** | Redis Cluster 把 key 哈希到 16384 个槽，再把槽分给节点。 | `src/cluster.rs` |
| **Gossip / 集群总线** | 节点之间定期互发心跳和状态，用来发现故障、传播配置。 | `src/cluster.rs`（`cluster_bus_tick`） |
| **纪元（epoch）** | 集群配置的版本号。两个节点声称拥有同一个槽时，纪元大的胜出，用来避免脑裂。 | `src/cluster.rs` |
| **ASM（原子槽迁移）** | Atomic Slot Migration：把一批槽连同数据整体迁到另一个节点，最后一步短暂暂停写入、一次性交接，对客户端是原子的。对应 `CLUSTER MIGRATION` 命令。 | `src/asm.rs` |
| **Hot Slot 打散** | 某个槽太热时，把它的请求分散到多个核处理。 | `src/router.rs`、`src/autotune.rs` |
| **NVMe 分层（tiering）** | 内存放不下的冷数据以 4 KB 页写到 NVMe，读到时再取回。每个 Shard 管自己的分层文件。 | `src/tiering.rs` |
| **`O_DIRECT`** | 绕过内核页缓存直接读写磁盘，避免数据在内存里存两份。 | `src/tiering.rs` |
| **SigV4** | AWS 的请求签名算法。Rudis 自己实现了它，不依赖 AWS SDK。 | `src/s3.rs` |

## 六、运维与自愈

| 名词 | 是什么 | 代码在哪 |
|---|---|---|
| **Auto-Configure** | 启动时探测 CPU 拓扑、NUMA 和网卡中断，自动决定 Shard 数量和绑哪些核。 | `src/autoconfig.rs` |
| **`AUTOTUNE`** | 运行时每秒采样一次指标、按规则调整参数的闭环。 | `src/autotune.rs` |
| **灰故障（gray failure）** | 节点没有宕机、但变慢了的故障，比如某个副本跟不上、某个核被宿主机抢占（CPU steal）、磁盘 `fsync` 变慢。 | `src/autotune.rs` |
| **CPU steal** | 虚拟机的 vCPU 被宿主机拿去跑别的租户，表现为 `/proc/stat` 里的 steal 时间升高。 | `src/autotune.rs` |
| **IO PSI** | Linux 的 Pressure Stall Information：进程因为等 I/O 而停顿的时间比例。 | `src/autotune.rs` |
| **`rudis doctor`** | 命令行诊断工具：连上实例，检查配置和状态，输出时把密码等敏感字段脱敏。 | `src/doctor.rs` |

## 七、Rust 语法与惯用法

| 名词 | 是什么 |
|---|---|
| **`Rc<RefCell<T>>`** | 单线程内共享可变数据的组合：`Rc` 是非原子引用计数，`RefCell` 在运行时检查借用。因为不能跨线程（不是 `Send`），编译器会阻止它被误传到别的 Shard。注意：持有 `borrow_mut()` 时不能跨过 `.await`，否则同核其他任务再借用会 panic。 |
| **`Send` / `Sync`** | 编译器用来判断类型能否跨线程传递 / 共享的标记 trait。`unsafe impl Send` 表示作者手工担保安全，代码里会写明理由（`// SAFETY:` 注释）。 |
| **`Pin`** | 保证一个值在内存中的地址不再移动。异步任务（Future）可能保存指向自身的指针，所以轮询前要先 pin 住。 |
| **`ManuallyDrop`** | 告诉编译器不要自动调用析构函数，由代码自己决定何时释放，用于手工管理堆指针。 |
| **`SmallVec<[T; N]>`** | 元素不超过 N 个时存在栈上（或结构体内），超过才分配堆内存。 |
| **`Bytes`** | 带引用计数的只读字节缓冲区，克隆和切片不复制数据。 |
| **`OnceLock`** | 线程安全的“只初始化一次”容器。 |
| **`const _: () = assert!(...)`** | 编译期断言：条件不成立时编译失败。Rudis 用它锁定结构体大小。 |
