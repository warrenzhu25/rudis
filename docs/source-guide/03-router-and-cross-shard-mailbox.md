# 第 3 章：跨核路由（Router）与无锁邮箱（Mailbox）

> **本章回答的问题**
>
> 1. 核与核之间的 SPSC 队列如何做到无锁？接收方怎样只在需要时被唤醒？
> 2. 单键命令的 key 不在本核时，请求怎样转发、结果怎样取回？
> 3. 跨核 `MGET` 怎样拆分、并行执行、再按原顺序汇总？
> 4. 跨核多键读如何避免读到另一个 `MSET` 只写了一半的结果？
>
> **配套阅读**：建议先读[博客第 1 篇](../blog/zh-CN/01-thread-per-core-and-io-uring.md)、[博客第 6 篇](../blog/zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/mailbox.rs`（约 1,890 行）：全互联 `N × N` 单生产者单消费者无锁队列（`SpscQueue`）、按需唤醒门铃（`Doorbell`）、多等一信号（`AsyncToken`）及共享内存回包描述符（`FastGetDescriptor`、`ScatterMgetDescriptor`、`BatchResponder`）
> - `src/server_mailbox.rs`（约 2,800 行）：从 `src/server.rs` 抽离的每核跨核邮箱消费者 `spawn_mailbox_worker`，隔离全部 `ShardMessage` 分发逻辑并缩小主事件循环异步状态机
> - `src/router.rs`（约 5,320 行）+ `src/router_tiering.rs`（858 行）+ `src/router_pubsub_search.rs`（869 行）+ `src/router_persistence.rs`（1,357 行）：Key 到分片路由、本地直通快路径、跨核单键 / 多键 Scatter-Gather 扇出汇聚、Key 级条带 Seqlock 防撕裂读、非阻塞 VLL 分片事务锁、每核本地对象池，以及通过 `#[path = "..."]` 拆分的分层/PubSub/检索/持久化子模块

---

## 一、文件职责与完整流程

在每核一线程的模型里，每个核独占一份 `ShardDb`，读写本核数据不需要锁。麻烦在于：连接落在核 A，命令要访问的 key 却可能属于核 B；`MGET`、`MSET` 这样的命令甚至一次涉及好几个核。

本章的两个主角分工如下：

- `src/mailbox.rs`：核与核之间的消息通道，负责“把消息送到、把结果带回”；
- `src/router.rs`：每个核上的路由器，负责“这个 key 归谁、要不要转发、多个核的结果怎么拼、怎么保证一致”。

### 1. `src/mailbox.rs`：核间消息通道

按从底层到上层的顺序，有三部分。

1. **N×N 的无锁队列网格。** 启动时，`create_shard_mesh` 为每一对核建一条单生产者单消费者（SPSC）环形队列 `SpscQueue`，共 N×N 条。核 `i` 发给核 `j` 的消息只写 `rings[i][j]`，所以发送方之间没有任何竞争。
   - 队列的读指针 `head` 和写指针 `tail` 各自用 `CachePadded` 占满一个 64 字节缓存行，避免两个核改不同变量却争同一个缓存行（伪共享）。
   - 队列满了不会丢消息：多出来的消息先放进一个带锁的溢出队列 `overflow`，等环里有空位再按先进先出的顺序挪回去。这保证了任意两个核之间的消息不会乱序，槽位屏障 `SlotBarrier` 就依赖这一点。
2. **只在需要时唤醒接收方（Dekker 握手 + `Doorbell`）。** 每个核的收件箱 `ShardReceiver` 用游标 `next_ring` 轮流扫描所有来源的队列，防止某个流量大的核把别人饿死。
   如果每发一条消息都唤醒一次接收方，系统调用的开销会很大。所以接收方在准备睡眠前把 `sleeping` 置为 `true`，发送方入队后看一眼这个标志：对方醒着就直接返回，对方要睡了才按一下门铃 `Doorbell`。这一对“先写自己的标志、再读对方的标志”的操作就是 Dekker 握手，配合内存屏障保证不会漏唤醒。
   - 早期用 `flume::bounded(1)` 做唤醒信号，大约吃掉 11% 的 CPU。现在的 `Doorbell` 只是一个单字节的三态原子变量，没人等待时只是一条原子交换指令。
   - 多个协程等同一件事时用 `AsyncToken`，避开了 `flume` 在 `monoio` 下重复入队导致内存不断增长的问题。
3. **用共享描述符带回结果，不为每次请求建通道。** 单键 `GET`/`SET`、多键 `MGET`/`MSET` 和 pipeline 批量执行，都由发起方从本核的对象池借一个可复用的 `Arc` 描述符，随消息发给远端，远端把结果直接写进描述符里。
   - `FastGetDescriptor` / `FastSetDescriptor`：远端把值写进描述符里的 `UnsafeCell` 槽位，用 `Release` 语义把 `done` 置位，再按门铃；发起方醒来直接取走结果。
   - `ScatterMgetDescriptor` / `ScatterMsetDescriptor`：多键命令的每个下标一个结果槽，各占一个缓存行，各个远端核并发写自己负责的下标。原子计数器 `pending` 倒数，减到 0 的那个核负责唤醒发起方。
   - `BatchResponder`：用于批量命令和通用的跨核调用，结果直接写进发起方准备好的 `CompactResp` 数组。它有一个三态的 `claim` 状态机：发起方取消了这批请求时，远端不会再往已经失效的内存里写。

### 2. `src/router.rs`：路由与跨核协调

每个核有一个 `Router`。它内部大量使用 `Rc<RefCell<…>>`，因此只能在本线程使用。它做五件事。

1. **算出 key 归哪个核，本核的直接执行。** `target_shard` 计算归属：
   - 单机模式：对 key（或其中的 hash tag）做 `FxHash` + `splitmix64`，再对核数取模；
   - 集群模式或动态槽模式：算 `CRC16(hash_tag) % 16384` 得到槽号，查本核缓存的 `slot_owners` 表。如果这个槽因为太热被拆成了子分片（`SUBSHARDED_SLOT`），改用整个 key 的哈希在本机各核之间分散。

   算出来是本核（`target == self.shard_id`），就直接借用本核 `local_db` 执行，不经过邮箱。
2. **对象池，稳定运行时几乎不分配内存。** 上面提到的各种描述符、`BatchResponder`、分桶用的 `Vec`、通知通道，都在每个核上有自己的复用池。
3. **单键转发，多键先发后收。**
   - 单键 `GET`/`SET`：借一个 `FastGetDescriptor` / `FastSetDescriptor` 发给目标核。可以配置先自旋等一会儿（默认 0 次，因为在单线程事件循环里空转会耽误同核的其他连接），没结果就异步挂起。
   - 多键 `MGET`/`MSET`：拆成两步。`begin_mget_resp` 按目标核分组，把所有远端请求一次性发出去；远端在查表的同时，本核把属于自己的 key 也查完，写进同一个描述符。`finish_mget_resp` 再等齐结果。pipeline 里连续几个 `MGET` 可以先全部发出、再依次收结果，几次跨核往返合成一次。
4. **防止跨核撕裂读（按 key 分条带的 seqlock）。** 跨核 `MSET k1 v1 k2 v2` 在两个核上执行，有先后之差。如果并发的 `MGET k1 k2` 恰好读到“新的 k1 + 旧的 k2”，就是撕裂读。
   Rudis 维护一张全局的版本号表 `KEY_STRIPES`，共 65,536 个条带，key 按哈希落到某个条带。每个条带是一个原子整数：高 16 位记“正在进行的跨核写”数量，低 48 位是递增的写版本号。
   - 写：跨核 `MSET` 开始前，给涉及的条带加上“进行中”标记并递增版本号；写完由守卫 `XShardKeyWriteGuard` 在 `Drop` 时去掉“进行中”标记，版本号保留。如果碰到重叠的跨核写，或者有读方已经降级为加锁读，就改用 VLL 锁，保证线性一致。
   - 读：跨核 `MGET` 开始前记下涉及条带的版本号（`XShardKeyReadSnap`），读完再比一次。没变就说明期间没有写入，直接返回；变了就丢掉已经写好的输出、重读，最多乐观重试 8 次，仍然冲突就降级为加 VLL 锁读，保证不会一直重试下去。
5. **跨多个核的锁（`ShardTxLock`，VLL）、无感知槽迁移与热点缓存。** 跨核的 `MULTI/EXEC`、Lua 脚本、槽迁移，以及上面降级的 `MGET`，需要同时锁住几个核。做法是按核编号从小到大依次获取全局 `tx_locks` 数组里对应的 `ShardTxLock`，固定顺序可以避免死锁。
   - 没有竞争时，加锁和解锁各是一次原子 CAS；
   - 有竞争时，在队列里按先来后到排队，异步等待锁交到自己手里，不阻塞操作系统线程；
   - 所有锁都由 RAII 守卫在 `Drop` 时释放，请求被取消也不会漏解锁。
   - 节点内槽迁移（`rebalance_slot_intra_node`）不触碰客户端可见的 `CLIENT PAUSE`，而是通过内部屏障 `REBALANCE_PAUSED`（`AtomicBool`）与按核缓存行对齐的 `REBALANCE_INFLIGHT` 计数器（`SeqCst` 双向检查）排空在途跨核派发，确保槽归属切换原子无竞态。
   - 热点 key 读缓存（`src/hot_cache.rs`）在每核线程局部缓存中保存线程私有的 `Bytes` 副本，避免多核克隆共享 `Bytes` 原子引用计数引发缓存行乒乓；桶内另设 `AtomicU32` 类型的 `promoting` 引用计数，在跨核提升尚未完成期间让并发写也能感知并触发失效，防止旧值覆盖新写。

### 3. 两次文件拆分：`server_mailbox.rs` 和 `router_*.rs`

`src/server.rs` 和 `src/router.rs` 一度分别长到 4,246 行和 7,938 行。文件太大不只影响阅读：增量编译变慢，巨大的 `async fn` 生成的状态机也会达到几十 KB。后来做了两次拆分，运行时行为不变。

1. **邮箱消费循环拆进 `src/server_mailbox.rs`。** 原来写在 `run_shard_worker` 里的跨核消息循环，搬到了 `spawn_mailbox_worker`（`src/server.rs` 顶部用 `#[path = "server_mailbox.rs"] mod mailbox;` 引入）。它的流程：
   - 每个核启动后派生一个 `spawn_mailbox_worker` 协程，不断从 `ShardReceiver` 取消息；
   - 每批消息开始时打开复制流合并（`begin_stream_batch`），遇到不是纯数据读写的消息（如 flush、全量同步的切点）前，先把攒着的复制数据发出去；
   - 如果本核有一个超时让出的 Lua 脚本，只放行不影响数据的控制消息（连接移交、Pub/Sub、统计、槽位更新），数据读写消息等脚本结束再处理；
   - 每条消息处理完，按需写 AOF。
2. **`src/router.rs` 拆成核心路由加三个子模块。** Rust 允许同一模块下的子模块各自为 `struct Router` 写 `impl Router { ... }`。`src/router.rs` 用 `#[path = "..."]` 引入三个文件，外部调用不用改，私有字段也不用改成 `pub`：
   - `src/router_tiering.rs`：NVMe 冷数据下沉（`spill_local`）、按需读回、内存统计与淘汰；
   - `src/router_pubsub_search.rs`：Pub/Sub 和分片 Pub/Sub 的扇出（包括把持久化 Pub/Sub 写成 Kafka Stream）、`FT.*` 跨核检索、keyspace 扫描；
   - `src/router_persistence.rs`：RDB/AOF、关停前落盘（`save_before_shutdown`）、流式主从同步、从库应用复制流、集群相关封装。

| 拆分前的文件 | 拆分前行数 | 拆分后主文件行数 | 拆出的文件 |
|---|---:|---:|---|
| `src/server.rs` | 4,246 | 2,175 | `src/server_mailbox.rs`（约 2,800 行，后来又增加了 Kafka、可观测性等消息） |
| `src/router.rs` | 7,938 | 4,871 | `src/router_tiering.rs`（858）、`src/router_pubsub_search.rs`（869）、`src/router_persistence.rs`（1,357） |

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/mailbox.rs:L8-L23` | `CachePadded<T>` | 64 字节缓存行对齐包装器，消除多核伪共享 |
| `src/mailbox.rs:L145-L222` | `Doorbell` | 三态原子门铃，替代 `flume` 节省 ~11% 跨核唤醒 CPU |
| `src/mailbox.rs:L230-L241` | `ScatterMgetDescriptor` | 多核 `MGET` 共享结果槽、原子倒计时与单次唤醒握手 |
| `src/mailbox.rs:L511-L589` | `FastGetDescriptor` | 单键跨核 `GET` 零分配共享内存回包描述符 |
| `src/mailbox.rs:L653-L671` | `BatchResponder` | 批量跨核命令直写回槽与可取消三态 `claim` 状态机 |
| `src/mailbox.rs:L885-L897` | `SpscQueue<T>` | 无锁单生产者单消费者环形队列 + 严格 FIFO 溢出兜底 |
| `src/mailbox.rs:L1061-L1243` | `ShardSender` / `ShardReceiver` / `create_shard_mesh` | `N × N` 全互联网格构建、Dekker 按需唤醒与 Round-Robin 消费 |
| `src/server_mailbox.rs:L21-L2817` | `spawn_mailbox_worker` | 每核跨核邮箱消费者：复制批合并、Lua 挂起门控与 `ShardMessage` 分发 |
| `src/router.rs:L1-L6` | `#[path = "..."] mod ...` | 无侵入挂载 `router_persistence` / `router_pubsub_search` / `router_tiering` 三个子模块 |
| `src/router.rs:L454-L589` | `ShardTxLock` | 非阻塞 VLL 分片事务锁（无竞争单 CAS，冲突 FIFO 异步交接） |
| `src/router.rs:L1031-L1090` | `Router` | 单核路由中枢、本地数据库句柄、发件箱与全套跨核对象池 |
| `src/router.rs:L1293-L1430` | `XShardKeyWriteGuard` / `XShardKeyReadSnap` | 65,536 条带 Key 级 Seqlock 防跨核撕裂读写守卫 |
| `src/router.rs:L2390-L2415` | `Router::get_checked` | 单键本地直通 vs 跨核 `FastGetDescriptor` 投递与回收 |
| `src/router.rs:L2971-L3073` | `Router::begin_mget_resp` | 跨核 `MGET` 分桶并发派发 + 本地 Key 重叠执行 |
| `src/router.rs:L3125-L3181` | `Router::write_mget_resp_atomic` | 8 次乐观 Seqlock 无锁读 + 冲突降级 VLL 锁防撕裂 |

---

## 二、核心源码精读

下面是本章最关键的 6 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：无锁 `SpscQueue` 与 Dekker 屏障按需唤醒

**源码位置**：`src/mailbox.rs:L884-L892, L927-L943, L968-L991, L1071-L1081`

```rust
// #[repr(align(64))] 让整个队列按 64 字节缓存行对齐；
// head（仅消费者改）和 tail（仅生产者改）再各包一层 CachePadded，
// 防止它们落在同一条 64 字节缓存行里引发多核缓存行乒乓（False Sharing）。
#[repr(align(64))]
pub struct SpscQueue<T> {
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
    // UnsafeCell 是 Rust 唯一合法的内部可变性底层原语：
    // 告诉编译器「不要假设 &self 指向的槽位不可变」，允许生产者和消费者同时持有 &self
    // 却分别读写不同下标的槽位（安全前提由原子 head/tail 协议与 SPSC 约定担保）。
    buffer: Box<[UnsafeCell<Option<T>>]>,
    capacity: usize, // 2 的幂次（跨核默认 64，自环 16）
    mask: usize,     // capacity - 1，用位与 `& mask` 替代昂贵的取模 `%`
    overflow: parking_lot::Mutex<VecDeque<T>>, // 环满时无界兜底，保证永不丢消息
    has_overflow: AtomicBool,                  // 快路径标志：正常情况免加锁
}

#[inline(always)]
pub fn push(&self, item: T) {
    // 只有生产者会修改 tail，读自己的变量只需 Relaxed（只保原子性、无屏障开销）。
    let tail = self.tail.load(Ordering::Relaxed);
    // 用 Acquire 读消费者更新的 head，确保看到消费者已释放的槽位，不会覆盖未读数据。
    let head = self.head.load(Ordering::Acquire);
    // tail/head 不取模而是用 wrapping_add 单调递增，tail.wrapping_sub(head) 就是当前长度。
    if !self.has_overflow.load(Ordering::Acquire) && tail.wrapping_sub(head) < self.capacity {
        unsafe {
            *self.buffer[tail & self.mask].get() = Some(item);
        }
        // Release 写 tail 构成「交接棒」：保证上面的数据写入不会被重排到 tail 更新之后。
        self.tail.store(tail.wrapping_add(1), Ordering::Release);
    } else {
        // 环满或已有溢出项时走慢路径：确保所有进 overflow 的消息严格晚于环内消息，维持 FIFO。
        self.push_slow(item);
    }
}

#[inline(always)]
pub fn pop(&self) -> Option<T> {
    let head = self.head.load(Ordering::Relaxed);
    // 与生产者的 Release store(tail) 配对：看到新 tail 就一定能读到完整的 Some(item)。
    let tail = self.tail.load(Ordering::Acquire);
    if head != tail {
        let item = unsafe { (*self.buffer[head & self.mask].get()).take() };
        self.head.store(head.wrapping_add(1), Ordering::Release);
        item
    } else if self.has_overflow.load(Ordering::Acquire) {
        self.pop_overflow(head)
    } else {
        None
    }
}

#[inline(always)]
pub fn send(&self, msg: crate::shard::ShardMessage) -> Result<(), SendError> {
    self.ring.push(msg);
    // Dekker 防丢唤醒核心：
    // 发送方「先入队 -> SeqCst 全局屏障 -> 读目标 sleeping」；
    // 接收方休眠前「先写 sleeping=true -> SeqCst 全局屏障 -> 二次检查队列」。
    // 单靠 Release/Acquire 可能因 CPU Store Buffer 导致双方都读到旧值，必须用 SeqCst 强制全局全序。
    std::sync::atomic::fence(Ordering::SeqCst);
    if self.target_sleeping.0.load(Ordering::SeqCst) {
        // 目标核真正休眠时才敲门铃；忙时直接返回，不发起系统调用。
        self.target_notify.ring();
    }
    Ok(())
}
```

### 片段 2：单键跨核直通 `Router::get_checked` 与 `FastGetDescriptor`

**源码位置**：`src/router.rs:L2390-L2412` & `src/mailbox.rs:L559-L587`

```rust
pub async fn get_checked(&self, key: Bytes) -> Result<Option<Bytes>, &'static str> {
    let target = self.target_shard(&key);
    if target == self.shard_id {
        // 本地快路径：直接操作本核 ShardDb，不跨核，也没有原子同步。
        self.get_local_checked(&key).await
    } else {
        // 从本核本地对象池借出可复用的 Arc<FastGetDescriptor>（内部用 Arc::get_mut 安全重置），
        // 避免为每次跨核 GET 新建一次性的 oneshot 通道。
        let desc = self.acquire_fast_get_descriptor(key);
        let msg = ShardMessage::FastGet {
            descriptor: desc.clone(),
        };
        let res = if self.senders[target].send(msg).is_ok() {
            // 默认自旋次数为 0（避免单核事件循环空转耽误同核其他连接），未就绪即异步让出。
            desc.wait_done(crate::mailbox::cross_shard_spin()).await;
            if desc.wrong_type.load(Ordering::Relaxed) {
                Err(WRONGTYPE_ERR)
            } else {
                // SAFETY: wait_done 里的 Acquire load 观察到了远端 finish() 对 done 的 Release store，
                // 构成 happens-before，保证远端已写完 desc.val 且不再触碰，此处可安全独占取走。
                Ok(unsafe { (*desc.val.get()).take() })
            }
        } else {
            Ok(None)
        };
        // 归还描述符回本核对象池，供下一次跨核 GET 复用。
        self.release_fast_get_descriptor(desc);
        res
    }
}

// --- 配套的 FastGetDescriptor 等待与完成（src/mailbox.rs） ---
pub async fn wait_done(&self, spin: usize) {
    for _ in 0..spin {
        if self.done.load(Ordering::Acquire) {
            return;
        }
        std::hint::spin_loop();
    }
    while !self.done.load(Ordering::Acquire) {
        // 挂起在轻量三态 Doorbell 上，比 flume::bounded(1) 省去锁与 waiter 链表遍历开销。
        self.bell.wait().await;
    }
}

pub fn finish(&self, val: Option<Bytes>) {
    unsafe {
        *self.val.get() = val;
    }
    // 先 Release 发布结果，再按响门铃唤醒发起核。
    self.done.store(true, Ordering::Release);
    self.bell.ring();
}
```

### 片段 3：跨核 `MGET` Scatter-Gather 分发与本地并行重叠

**源码位置**：`src/router.rs:L2987-L3095`

```rust
        // 第 1 步：把所有 Key 按目标分片分桶，同时顺手保留本地 Key 的预计算 key_hash。
        for (idx, key) in keys.into_iter().enumerate() {
            let (target, key_hash) = self.target_shard_and_hash(key.as_ref());
            if target == self.shard_id {
                local_keys.push((idx, key, key_hash));
            } else {
                has_remote = true;
                if remote_batches[target].is_empty() {
                    num_remote_shards += 1;
                }
                remote_batches[target].push((idx, key));
            }
        }

        // 全本地快路径：0 次跨核投递、0 个描述符，直接借用本核 local_db 写入 RESP 输出。
        if !has_remote {
            out.reserve(total_keys * 32 + 16);
            crate::connection::write_resp_array_header(out, total_keys);
            {
                let mut db = self.local_db.borrow_mut();
                for (_, key, key_hash) in local_keys {
                    if let Some(v) = db.get_with_hash(key.as_ref(), key_hash) {
                        crate::connection::write_resp_bulk(out, &v);
                    } else {
                        crate::connection::write_resp_null(out);
                    }
                }
            }
            self.mget_batch_pool.borrow_mut().push(remote_batches);
            return None;
        }

        // 第 2 步：从对象池借出通知通道与共享结果描述符，先把所有远端分片请求并发打出去。
        let (notify_tx, notify_rx) = self.acquire_notify_channel();
        let descriptor =
            self.acquire_mget_descriptor(total_keys, num_remote_shards, notify_tx.clone());

        for (target_shard, batch) in remote_batches.iter_mut().enumerate().take(self.num_shards) {
            // std::mem::take 不拷贝地搬出桶内 Vec，原地留一个空 Vec（不分配内存）。
            let items = std::mem::take(batch);
            if !items.is_empty() {
                let msg = ShardMessage::ScatterMget {
                    shard_id: target_shard,
                    keys: items,
                    descriptor: descriptor.clone(),
                    no_touch: crate::connection::CLIENT_NO_TOUCH.get(),
                };
                if self.senders[target_shard].send(msg).is_err() {
                    descriptor.finish_shard();
                }
            }
        }

        // 第 3 步：远端核正在并行查表期间，本核顺手把本地 Key 查完并直写进同一个 descriptor，
        // 充分利用多核并行度；随后立即返回 MgetInFlight 句柄（不在此处 await），
        // 让 Pipeline 里连续多个 MGET 可以先把请求全打出去再依次汇聚。
        if !local_keys.is_empty() {
            let mut db = self.local_db.borrow_mut();
            for (idx, key, key_hash) in local_keys {
                let val = db.get_with_hash(key.as_ref(), key_hash);
                descriptor.write_result(idx, val);
            }
        }

        Some(MgetInFlight {
            descriptor,
            notify_tx,
            notify_rx,
            total_keys,
        })
```

### 片段 4：`ScatterMgetDescriptor` 三态无锁汇聚握手

**源码位置**：`src/mailbox.rs:L330-L360`

```rust
// 每个远端分片填完自己负责的槽位后调用一次：
// pending 记录剩余未完成分片数；fetch_sub(1, AcqRel) 返回「减之前的旧值」，
// 因此只有最后一个完成的分片会看到 `== 1`（意味着所有分片的结果都已写完并可见）。
pub fn finish_shard(&self) {
    if self.pending.fetch_sub(1, Ordering::AcqRel) == 1
        // 原子把状态切成 DESC_COMPLETED：只有发起核已经进入 DESC_SLEEPING 时才发唤醒信号，
        // 如果发起核还没睡（仍在 DESC_RUNNING），省掉一次无意义的 channel 唤醒开销。
        && self.state.swap(DESC_COMPLETED, Ordering::AcqRel) == DESC_SLEEPING
    {
        let tx = unsafe { &*self.notify.get() };
        let _ = tx.try_send(());
    }
}

// 发起核在汇聚阶段等待全部远端分片完成：
pub async fn wait_completed(&self, spin_iters: usize, notify_rx: &flume::Receiver<()>) {
    if self.state.load(Ordering::Acquire) != DESC_COMPLETED {
        for _ in 0..spin_iters {
            std::hint::spin_loop();
            if self.state.load(Ordering::Acquire) == DESC_COMPLETED {
                return;
            }
        }
        // CAS（compare_exchange）尝试把状态从 RUNNING 切为 SLEEPING：
        // - 若成功：说明远端尚未全部完成，安全挂起等待 notify_rx；
        // - 若失败：说明就在刚才最后一个远端核已把状态改成 COMPLETED，直接返回，不会丢失唤醒。
        if self
            .state
            .compare_exchange(
                DESC_RUNNING,
                DESC_SLEEPING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            let _ = notify_rx.recv_async().await;
        }
    }
}
```

### 片段 5：跨核 `MGET` 防撕裂读（65,536 槽 Key-Striped Seqlock + VLL 降级）

**源码位置**：`src/router.rs:L3115-L3179`

```rust
pub async fn write_mget_resp_atomic(&self, keys: Vec<Bytes>, out: &mut Vec<u8>) {
    let first = keys.first().map(|k| self.target_shard(k));
    if self.num_shards <= 1
        || keys.iter().skip(1).all(|k| Some(self.target_shard(k)) == first)
    {
        // 所有 Key 都在同一个核上：单核顺序执行本身就满足原子性，直接跳过 Seqlock。
        if let Some(inflight) = self.begin_mget_resp(keys, out).await {
            self.finish_mget_resp(inflight, out).await;
        }
        return;
    }
    let mut retry_keys = self.mget_keys_pool.borrow_mut().pop().unwrap_or_default();
    retry_keys.clear();
    retry_keys.extend(keys.iter().cloned());
    let start = out.len();
    let mut keys = Some(keys);

    // 阶段 1：最多尝试 8 次乐观无锁读（Key-Striped Seqlock）：
    // 每个 Key 映射到全局 65,536 条带之一（高 16 位活跃写计数 + 低 48 位单调写版本号）。
    for attempt_idx in 0..XSHARD_READ_ATTEMPTS {
        // 读前拍快照：若发现某条带正在被跨核 MSET 写入（高 16 位 != 0），先让出重试。
        let Some(snap) = XShardKeyReadSnap::begin(&retry_keys) else {
            if attempt_idx + 1 < XSHARD_READ_ATTEMPTS {
                crate::mailbox::yield_now().await;
                continue;
            }
            break;
        };
        let attempt = keys.take().unwrap_or_else(|| retry_keys.clone());
        if let Some(inflight) = self.begin_mget_resp(attempt, out).await {
            self.finish_mget_resp(inflight, out).await;
        }
        // 读后校验所有条带版本号与读前完全一致：未发生并发跨核写，结果无撕裂，直接返回！
        if snap.is_consistent() {
            self.mget_keys_pool.borrow_mut().push(retry_keys);
            return;
        }
        // 撞上并发跨核写（即使写已结束，低 48 位版本号也已 +1）：回滚输出缓冲重读。
        out.truncate(start);
    }

    // 阶段 2：8 次仍冲突则降级为加锁读，杜绝读饥饿。
    // SmallVec<[usize; 8]> 在 <= 8 个分片时完全栈上分配，排序去重后按核号升序加锁防死锁。
    let mut shards: SmallVec<[usize; 8]> =
        retry_keys.iter().map(|k| self.target_shard(k)).collect();
    shards.sort_unstable();
    shards.dedup();
    // XShardLockedRead 与 TxLocksGuard 均为 RAII Drop 守卫：
    // 无论函数正常返回还是在 await 处被取消，离开作用域时编译器一定自动释放所有 VLL 锁。
    let _locked_read = XShardLockedRead::begin().await;
    let tx_id = next_tx_id();
    self.acquire_tx_locks(&shards, tx_id).await;
    let _locks = TxLocksGuard { router: self, shards, tx_id };
    let attempt = retry_keys.clone();
    self.mget_keys_pool.borrow_mut().push(retry_keys);
    if let Some(inflight) = self.begin_mget_resp(attempt, out).await {
        self.finish_mget_resp(inflight, out).await;
    }
}
```

### 片段 6：`#[path = "..."]` 模块化拆分与 `spawn_mailbox_worker` 消费循环

**源码位置**：`src/router.rs:L1-L6`、`src/router_tiering.rs:L1-L8` & `src/server_mailbox.rs:L21-L73`（节选）

```rust
// --- 1. src/router.rs —— 无目录嵌套的平级子模块拆分 ---
// Rust 默认要求子模块放在 `router/persistence.rs` 子目录下；
// 用 `#[path = "..."]` 属性可直接把平级文件声明为 `router` 的子模块：
// 子模块本来就能访问父模块 `Router` 私有字段的权限，且可以直接写 `impl Router { ... }`，
// 外部调用者仍通过 `router.spill_local(...)` / `router.publish(...)` 调用，对外 API 不变。
#[path = "router_persistence.rs"]
mod persistence;
#[path = "router_pubsub_search.rs"]
mod pubsub_search;
#[path = "router_tiering.rs"]
mod tiering;

// --- 2. src/router_tiering.rs —— 子模块内为父结构扩展固有方法 ---
use super::*;

impl Router {
    pub async fn spill_local(&self, key: &[u8]) -> bool {
        self.spill_local_internal(key, true).await
    }
    ...
}

// --- 3. src/server_mailbox.rs —— 独立编译单元中的跨核邮箱工作协程 ---
// `pub(super)` 表示该函数只对父模块 `src/server.rs` 可见，不向 crate 其他模块暴露。
// 注意参数大量使用 `Rc<RefCell<...>>`（单线程引用计数 + 运行时借用检查）而非 `Arc<Mutex<...>>`，
// 因为每个 Shard 严格绑定在单个 OS 线程的 monoio 事件循环内，无需跨线程原子计数开销。
pub(super) fn spawn_mailbox_worker(
    shard_id: usize,
    num_shards: usize,
    port: u16,
    base_port: u16,
    rx: crate::mailbox::ShardReceiver,
    local_db: Rc<RefCell<ShardDb>>,
    router: Rc<Router>,
    client_registry: Rc<RefCell<hashbrown::HashMap<u64, crate::connection::ClientInfo>>>,
    aof_slot: crate::aof::AofSlot,
    pubsub: Rc<RefCell<crate::pubsub::PubSubHub>>,
) {
    ...
    monoio::spawn(async move {
        while let Ok(mut msg) = rx.recv_async().await {
            let mut burst = 0;
            // 一整批突发跨核消息共享同一个主从复制缓冲批次，结束时一次性冲刷，减少写放大。
            crate::replication::begin_stream_batch(port, shard_id);
            loop {
                // 当本核有 Lua 脚本超时协作让出时，屏蔽会破坏脚本原子性的数据消息，
                // 但放行新连接迁移、Pub/Sub、统计与槽位更新，防止整核假死。
                if crate::scripting::script_suspended() && !runs_while_script_suspended(&msg) {
                    crate::scripting::wait_script_done().await;
                }
                let cross_shard_aof = cross_shard_aof_slot.get();
                // 遇到非普通数据读写消息（如 Flush、全量同步切点）前，先把攒下的复制流刷出，
                // 保证从节点看到的事件先后顺序严格一致。
                if !matches!(
                    msg,
                    ShardMessage::FastGet { .. }
                        | ShardMessage::FastSet { .. }
                        | ShardMessage::Batch { .. }
                        | ShardMessage::Mget { .. }
                        | ShardMessage::Mset { .. }
                        | ShardMessage::ScatterMget { .. }
                        | ShardMessage::ScatterMset { .. }
                ) {
                    crate::replication::flush_stream_batch();
                }
                match msg { ... }
```

---

## 三、动手验证

```bash
# 1. 运行 mailbox 模块全部单元测试（含 SPSC 溢出保序、Doorbell 防丢唤醒、断连检测）
cargo test --lib mailbox::tests

# 2. 单独运行高强度并发压测用例（SPSC 溢出保序 & Mesh/Doorbell 20 万轮乒乓）
cargo test --lib mailbox::tests::test_spsc_queue_concurrent_overflow_keeps_order
cargo test --lib mailbox::tests::test_mesh_ping_pong_never_loses_wakeup
cargo test --lib mailbox::tests::test_doorbell_ping_pong_never_loses_wakeup

# 3. 运行 router 模块全部单元测试（含跨核 MGET/MSET、防撕裂读、对象池复用、动态槽位路由）
cargo test --lib router::tests

# 4. 单独验证跨核防撕裂读与 Scatter-Gather 扇出/池化核心用例
cargo test --lib router::tests::test_xshard_read_sees_overlapping_writes
cargo test --lib router::tests::test_router_mget_mset_fanout
cargo test --lib router::tests::test_begin_mget_mset_dispatch_without_blocking
cargo test --lib router::tests::test_router_single_key_descriptor_and_responder_pool_reuse
```
