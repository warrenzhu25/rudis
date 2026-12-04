> **语言：** [English](../01-thread-per-core-and-io-uring.md) | **中文**

# 第 1 篇：Thread-per-Core、`io_uring` 与跨 Shard Mesh

*《[Rudis 内部原理](README.md)》系列第 1 篇。*

每个 Redis 兼容数据库最终都要撞上同一堵架构墙：**如何在 16–64 个 CPU 核心上线性扩展，又不被锁竞争、cache-line 颠簸和跨线程通信吃掉收益？**

三大主流引擎给出了三条完全不同的技术路线：

| 维度 | Valkey 9.2 (`--io-threads N`) | Dragonfly v2.1 | Rudis |
|---|---|---|---|
| **执行模型** | 1 个命令主线程 + N 个 I/O 线程 | Shared-nothing C++ 协程（Helio）+ `io_uring` | Shared-nothing Rust 异步任务（Monoio）+ `io_uring` |
| **接入均衡** | 主线程 `accept()` 后轮询分给 I/O 线程 | 每线程 `SO_REUSEPORT` | 每核 `SO_REUSEPORT`（Linux 内核四元组哈希） |
| **跨核 RPC** | 无（单线程拥有全部 key） | Proactor 协程消息 + VLL | 无锁点对点 SPSC 环形通道 Mesh + `remote_batches` 聚合 |
| **跨 Shard `MGET`/`MSET`** | 天然串行 | 全触达 shard 获取 VLL 锁 | 4-atomic 乐观无锁 seqlock（`XShardWriteGuard`）+ VLL 兜底 |
| **复制协议** | 单连接 `PSYNC` + 双通道 | 自研每 shard `DFLY FLOW` | 标准 Redis `PSYNC2` + 双通道（另兼容主端 `DFLY FLOW`） |

这篇直接下钻到代码层：讲清楚 Monoio + `SO_REUSEPORT` 如何启动、`src/connection/squash.rs` 如何把 N 条 pipeline 压缩成 O(shards) 次并行扇出、4-atomic seqlock 如何救回 **−98% 的 `MSET` 吞吐暴跌**，以及 16 核 EPYC 实测中 Rudis 赢在哪、输在哪。

---

## 1. 启动一个 Shared-Nothing 核心（`src/server.rs`）

启动时 Rudis 创建 `N` 个 OS 工作线程（`--threads`，默认 `min(cores, 8)`）并将第 `i` 个线程绑核到物理核 `i`。每个核心独占：

1. **独立的 Monoio `io_uring` 运行时**：若内核或 Docker 默认 seccomp 拦截 `io_uring_setup`（返回 `EPERM`/`ENOSYS`），自动降级到 `epoll` 并在启动日志明确告知。每个连接是一个 `!Send` 异步任务（`monoio::spawn`），连接级状态完全不需要 `Arc<Mutex<...>>`。
2. **独立的 `SO_REUSEPORT` TCP 监听 socket**（及可选 `--unixsocket`，Linux 下路径超 `SUN_LEN` 时通过 `/proc/self/fd` 绑定）。
3. **独立的 `Rc<RefCell<LocalDb>>`**（包含 `RudisTable`、`TierManager`、`PubSub` 分片与 `AofImage` 快照状态）。因为 `LocalDb` 是 `!Send`，Rust 编译器在**编译期**就保证绝不会有第二个线程碰到本 shard 的哈希表。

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

### Key 路由与预哈希传递
`Router::target_shard_and_hash(key)` 一次性算出 64-bit 哈希 `h`（自动识别 Redis Cluster `{hash_tag}`）并映射到 `target = shard_for_hash(h)`：
- **本地命中（`1/N`）**：直接在 `local_db` 同步执行，零 channel 开销。
- **远端命中（`(N-1)/N`）**：把 `(slot, key_hash, Command)` 压进跨核通道——注意 **把算好的 `key_hash` 一并传过去**，目标 shard 不需要再哈希第二次。

---

## 2. Pipeline Squashing：把 16 次跨核跳转压成 1 次并行扇出（`src/connection/squash.rs`）

16 核机器上 **15/16** 的单 key 请求都落在非归属核。如果每条命令发一条跨核消息，ring 唤醒与 cache-line 同步会直接吞掉吞吐。

Rudis 在单次 `read()` 里最多排空 `MAX_DRAIN_BATCH_CMDS` / `MAX_DRAIN_BATCH_BYTES`，交给 `try_squash_pipeline` 一次性扫描：

```text
Socket read() → [SET k1 v1, MGET a b c, DEL x y, GET k2, INCR cnt]
                      │
                      ▼  单遍线性扫描
   ┌──────────────────┼──────────────────────────────────────┐
   ▼                  ▼                                      ▼
本核 shard          remote_batches[shard 1]               remote_batches[shard 3]
原地同步执行进       [GET b, DEL x, GET k2]                [SET k1 v1, GET a, DEL y, INCR cnt]
responses[]             │                                      │
                        └──── 每个目标 shard 仅发 1 条批量消息 ──┘
                                      并行收回！
```

更妙的是多 key 命令也被折叠进同一批 `remote_batches`：
- **`MGET k1..kn`**：在 `responses[]` 末尾追加 `n` 个隐藏槽位，本地 key 当场填值，远端 key 拆成 `Command::Get(k)` 塞进对应 `remote_batches[target]`，在 `folded_mgets` 记下 `(orig_idx, start_slot, n)`；批量收回后拼装成一条 RESP 数组写回 `responses[orig_idx]`。
- **`DEL` / `UNLINK` / `EXISTS` / `TOUCH`**：同理记入 `folded_int_sums`，收回后把 `INT_0`/`INT_1` 求和。
- **`MSET`**：快路径下本地 pair 当场写入，远端 pair 搭便车拆成 `Command::Set` 进 `remote_batches`。

由于每对 shard 之间的 SPSC 通道**严格 FIFO**，同一 pipeline 里先 `SET k 1` 再 `MGET k ...` 天然保证在 `k` 的归属 shard 按顺序执行，**无需额外插入同步屏障**。

---

## 3. 拯救 −98% `MSET` 吞吐暴跌：4-Atomic 乐观 Seqlock（`src/router.rs`）

跨 shard `MSET` 必须对并发跨 shard `MGET` 保持原子隔离（读端绝不能看到 `k1` 是新值而 `k2` 是旧值）。

第一版我们在 `MGET` 和 `MSET` 上都按 VLL 拿了所有涉及 shard 的锁——结果并发 `MSET` 全部互相串行化，**吞吐直接暴跌 −98%**。

现在的解法（`src/router.rs:456-520`）是一个**4-atomic 乐观无锁 seqlock + VLL 防饿死兜底**：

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
            return None; // 有 MGET 正在持 VLL 锁读，退回加锁路径
        }
        XSHARD_WRITERS.fetch_add(1, Ordering::SeqCst);
        XSHARD_EPOCH.fetch_add(1, Ordering::SeqCst);
        Some(Self { lock_free: true })
    }
}
```

读写交互机制：
1. **写快路径**：只要 `XSHARD_LOCKED_READERS == 0`，`mset_atomic` 走 `lock_free()` **完全不拿 shard 锁**，进出各递增一次 `XSHARD_EPOCH`，多并发 `MSET` 线性扩展。
2. **读快路径**：`mget_atomic` 读前记录 `(epoch_before, writers_before)`，并行拉完所有 key 后再读 `(epoch_after, writers_after)`；若 `writers_before == 0 && epoch_before == epoch_after`，一次往返即拿到线性一致快照。
3. **冲突防饿死**：若连续 `XSHARD_READ_ATTEMPTS`（3 次）撞上并发写，`MGET` 进入 `XShardLockedRead::begin()`：递增 `XSHARD_LOCKED_READERS`，以 20 µs `monoio::time::sleep` 等在途无锁写排空（`XSHARD_LOCKFREE_WRITERS == 0`），然后按规范 shard ID 顺序拿 VLL 锁（杜绝死锁）；新来的 `MSET` 看到 `XSHARD_LOCKED_READERS > 0` 也会乖乖排队拿 VLL 锁。

---

## 4. 16 核真实基准数据（AMD EPYC 7B13）

使用 `scripts/benchmark_multicore_suite.py` 实测（服务端 16 物理核、压测端 16 物理核、64 连接、1 KB value、3 轮交错 5 秒中位数）：

| 负载（16 核） | Rudis | Dragonfly v2.1 | Valkey 9.2.0 (`--io-threads 16`) | Rudis vs. Dragonfly |
|---|---:|---:|---:|---:|
| `SET`, pipeline 16 | **2,614,721 ops/s** | 2,380,912 ops/s | 563,486 ops/s | +9.8% |
| `GET`, pipeline 16 | **2,394,607 ops/s** | 1,626,119 ops/s | 1,315,410 ops/s | +47.3% |
| `SET`, 无 pipeline | **543,710 ops/s** | 462,336 ops/s | 323,410 ops/s | +17.6% |
| `GET`, 无 pipeline | **597,478 ops/s** | 471,751 ops/s | 507,509 ops/s | +26.7% |
| `MGET` 10 随机 key, pipeline 8 | **1,021,404 ops/s** | 423,544 ops/s | 352,942 ops/s | **+141.2%** |
| `DEL` 10 随机 key, pipeline 8 | **851,234 ops/s** | 403,231 ops/s | 651,653 ops/s | **+111.1%** |

**坦诚讲短板（为什么某些场景会输给 Valkey）：**
- **8 核无 pipeline `SET` 与 10-key `DEL`**：Valkey 单命令线程零跨核开销，Rudis 有 7/8 请求要过 ring。
- **8 核 64 KB–256 KB 大 value `SET`**：Rudis 为 Valkey 的 **0.82×–0.88×**，因为 7/8 的 `Bytes` 在入口核 jemalloc arena 分配、在目标 shard 核释放（跨线程 free 开销）；但到 4 MB（vLLM KV-Cache 块）时内存带宽占主导，Rudis 反超 Valkey（**5.26 vs. 5.03 GB/s，1.05×**）。

---

## 5. 另一个隐蔽坑：切分后驻留的 984 KiB 读缓冲（`5db23c2`）

客户端发一条 1.04 MiB 的大 `SADD` 时，`BytesMut` 扩容到 2 MiB，切走 1.04 MiB 后还剩 **984 KiB**。因为原先的收缩阈值 `QUERY_BUF_KEEP_BYTES` 设的是 1 MiB，`984 KiB < 1 MiB` 导致空闲连接死死占着近 1 MiB 缓冲不放。把阈值降到 **512 KiB** 并在大缓冲释放后刷新 jemalloc tcache（`df147da`），彻底消除了这部分隐性内存占用。

---

*下一篇：[第 2 篇：存储引擎揭秘 — DashTable、40 字节条目与每字节内存攻坚](02-storage-engine-and-memory.md)。*
