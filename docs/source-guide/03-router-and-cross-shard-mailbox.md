# 第 3 章：跨核路由（Router）与无锁邮箱（Mailbox）

> **本章阅读目标**：先用纯文字把 `src/mailbox.rs` 和 `src/router.rs` 的跨核通信全链路彻底讲清楚，再精选 5 段最核心的源码，通过行内中文注释把无锁并发逻辑与 Rust 内存序、原子原语一并讲透。
>
> **涉及源码**：
> - `src/mailbox.rs`（约 1,890 行）：全互联 `N × N` 单生产者单消费者无锁队列（`SpscQueue`）、按需唤醒门铃（`Doorbell`）、多等一信号（`AsyncToken`）及共享内存回包描述符（`FastGetDescriptor`、`ScatterMgetDescriptor`、`BatchResponder`）
> - `src/router.rs`（约 7,900 行）：Key 到分片路由、本地直通快路径、跨核单键 / 多键 Scatter-Gather 扇出汇聚、Key 级条带 Seqlock 防撕裂读、非阻塞 VLL 分片事务锁与每核本地对象池

---

## 一、文件职责与完整流程

在 Thread-per-Core（每核一线程、无共享数据）架构下，每个 CPU 核独占一份 `ShardDb`，本地读写完全不需要锁。但客户端连接落到 Shard A 后，发来的命令可能要访问属于 Shard B 的 Key，甚至像 `MGET` / `MSET` 这样一次横跨多个核心。Rudis 用 `mailbox.rs` 提供极低延迟的无锁跨核传输底座，用 `router.rs` 负责路由决策、并发扇出汇聚以及跨核一致性保护。

### 1. `src/mailbox.rs` 做了什么？

`src/mailbox.rs` 承担全节点的跨核消息投递与回包同步，核心设计可以按层次分为四个部分：

1. **全互联 `N × N` 无锁 SPSC 队列网格**：服务启动时，`create_shard_mesh` 一次性建好 `N × N` 条单生产者-单消费者环形队列 `SpscQueue`。从核 `i` 发往核 `j` 只写专属的 `rings[i][j]`，因此**生产者之间零锁竞争**；读指针 `head` 和写指针 `tail` 各用 `CachePadded` 独占 64 字节缓存行，彻底消除多核伪共享。环形队列满时不会丢消息，而是转入带锁的兜底 `overflow` 双端队列，并在后续腾出空位时严格按先进先出顺序把溢出项倒回环内，保证任意两核之间**永不乱序**（槽位屏障 `SlotBarrier` 正依赖此不变量）。
2. **Dekker 屏障与零分配门铃（`Doorbell`）**：每个核的收件箱 `ShardReceiver` 用轮询游标 `next_ring` 依次扫描来自所有核的入站环，防止某个高流量核饿死其他核。为了避免高频跨核发消息每次都触发唤醒系统调用，发送方和接收方使用经典的 Dekker 握手协议：目标核忙时 `sleeping` 为 `false`，发送方只做一次无锁入队就返回，**零唤醒开销**；只有目标核即将休眠并置位 `sleeping = true` 时，发送方才按响 `Doorbell`。相比早年用 `flume::bounded(1)` 发信号吃掉约 11% CPU，`Doorbell` 仅用单字节三态原子状态机，无人等待时退化为一条原子交换指令。此外，针对多协程等待同一事件的场景，还提供了极简的 `AsyncToken`，避开了 `flume` 在 `monoio` 下的重复入队 OOM 陷阱。
3. **绕过通用 Channel 的共享内存回包描述符**：单键跨核 `GET`/`SET`、多核 `MGET`/`MSET` 以及 Pipeline 批量执行都不再为每次请求新建一次性通道，而是由发起核从本地对象池借出复用的 `Arc` 描述符发给远端：
   - **`FastGetDescriptor` / `FastSetDescriptor`**：远端核把查到的值直接写进描述符内部的 `UnsafeCell` 槽位，用 `Release` 语义置位 `done` 并按响 `Doorbell`，本核醒来直接零拷贝取走。
   - **`ScatterMgetDescriptor` / `ScatterMsetDescriptor`**：为多键命令的每个下标分配独占缓存行的结果槽位，所有目标核并发往各自负责的下标直写，并用原子计数器 `pending` 倒计时——只有最后一个减到 0 的远端核才按需唤醒发起核。
   - **`BatchResponder`**：面向批量命令与通用跨核调用，支持把结果直接写回调用方准备好的 `CompactResp` 切片，同时通过三态 `claim` 状态机支持可取消批次，防止外层取消时产生悬垂写入。

### 2. `src/router.rs` 做了什么？

`src/router.rs` 是每个 Shard 线程内部的路由与协调中枢（由于大量使用单线程免锁的 `Rc<RefCell<...>>`，天然不能跨线程共享），它的工作流程分为五个部分：

1. **Key 到分片路由与本地快路径**：收到命令后先调用 `target_shard` 计算归属核——单机模式对 Hash Tag 做 `FxHash` + `splitmix64` 取模，Cluster 或动态槽模式用 `CRC16(hash_tag) % 16384` 查本核缓存的 `slot_owners` 表（若该槽已分裂为热点子分片 `SUBSHARDED_SLOT`，则退回全 Key 哈希散列到本地所有核）。一旦发现 `target == self.shard_id`，直接借用本核 `local_db` 完成读写，零跨核、零分配、零锁。
2. **每核本地对象池消除稳态分配**：`Router` 内部为所有高频跨核载体都建了每核私有的复用池，包括 `FastGetDescriptor`、`FastSetDescriptor`、`ScatterMgetDescriptor`、`ScatterMsetDescriptor`、`BatchResponder`、分桶 `Vec` 以及通知通道池。稳态流量下，一次跨核请求几乎不触发堆内存分配。
3. **单键跨核与多键 Scatter-Gather 并行重叠**：单键跨核 `GET`/`SET` 借用 `FastGetDescriptor` / `FastSetDescriptor` 投递给目标核，先按配置自旋（默认 0 次，避免在单核事件循环里空转耽误同核其他连接），未就绪再异步挂起。多键 `MGET`/`MSET` 则拆分成「派发（`begin_mget_resp`）」和「汇聚（`finish_mget_resp`）」两阶段：先按目标分片分桶并把所有远端 `ScatterMget` 一次性打出去，**在远端核并行查表的同时**，本核顺手把本地 Key 查完并写入同一个描述符，把多核并行度吃满；Pipeline 中连续多个 `MGET` 还能先全部派发再依次汇聚，把多次跨核 RTT 合并为一次。
4. **跨核防撕裂读（65,536 槽 Key-Striped Seqlock）**：跨核 `MSET k1 v1 k2 v2` 落到两个核上有时间差，若并发 `MGET k1 k2` 读到「新 `k1` + 旧 `k2`」就发生了撕裂读。Rudis 在全局维护一张 65,536 条带的 `KEY_STRIPES` 原子版本号表（高 16 位记活跃跨核写计数，低 48 位记单调递增写版本号）：
   - 跨核 `MSET` 写前给涉及的条带同时加活跃位和版本号，写完通过 RAII 守卫 `XShardKeyWriteGuard` 的 `Drop` 清除活跃位但保留版本号 `+1`；若撞上重叠跨核写或降级加锁读，自动退回 VLL 锁保证线性化。
   - 跨核 `MGET` 读前拍下涉及条带的快照 `XShardKeyReadSnap`，读完校验版本号未变就直接返回；若撞上并发写则回滚输出缓冲，最多乐观重试 8 次，仍冲突则降级走 VLL 锁串行读，确保绝不饿死。
5. **非阻塞 VLL 分片事务锁（`ShardTxLock`）**：跨核 `MULTI/EXEC`、Lua 脚本、槽位迁移或降级 `MGET` 需要同时锁住多个分片时，按分片编号升序（防死锁）获取全局 `tx_locks` 数组中对应核的 `ShardTxLock`。无竞争时单次原子 CAS 即可拿锁和释放；有冲突时才在队列锁里 FIFO 排队并异步等待所有权交接，全程不阻塞操作系统线程，所有锁与全局标志均用 RAII `Drop` 守卫兜底防取消泄漏。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/mailbox.rs:L6-L23` | `CachePadded<T>` | 64 字节缓存行对齐包装器，消除多核伪共享 |
| `src/mailbox.rs:L144-L215` | `Doorbell` | 三态原子门铃，替代 `flume` 节省 ~11% 跨核唤醒 CPU |
| `src/mailbox.rs:L230-L363` | `ScatterMgetDescriptor` | 多核 `MGET` 共享结果槽、原子倒计时与单次唤醒握手 |
| `src/mailbox.rs:L511-L588` | `FastGetDescriptor` | 单键跨核 `GET` 零分配共享内存回包描述符 |
| `src/mailbox.rs:L653-L735` | `BatchResponder` | 批量跨核命令直写回槽与可取消三态 `claim` 状态机 |
| `src/mailbox.rs:L884-L1005` | `SpscQueue<T>` | 无锁单生产者单消费者环形队列 + 严格 FIFO 溢出兜底 |
| `src/mailbox.rs:L1060-L1243` | `ShardSender` / `ShardReceiver` / `create_shard_mesh` | `N × N` 全互联网格构建、Dekker 按需唤醒与 Round-Robin 消费 |
| `src/router.rs:L291-L415` | `ShardTxLock` | 非阻塞 VLL 分片事务锁（无竞争单 CAS，冲突 FIFO 异步交接） |
| `src/router.rs:L837-L900` | `Router` | 单核路由中枢、本地数据库句柄、发件箱与全套跨核对象池 |
| `src/router.rs:L1099-L1215` | `XShardKeyWriteGuard` / `XShardKeyReadSnap` | 65,536 条带 Key 级 Seqlock 防跨核撕裂读写守卫 |
| `src/router.rs:L2933-L2958` | `Router::get_checked` | 单键本地直通 vs 跨核 `FastGetDescriptor` 投递与回收 |
| `src/router.rs:L3511-L3610` | `Router::begin_mget_resp` | 跨核 `MGET` 分桶并发派发 + 本地 Key 重叠执行 |
| `src/router.rs:L3662-L3718` | `Router::write_mget_resp_atomic` | 8 次乐观 Seqlock 无锁读 + 冲突降级 VLL 锁防撕裂 |

---

## 二、核心源码精读

下面精选本章最关键的 5 段真实代码。所有业务逻辑与 Rust 并发原语（原子内存序、`CachePadded`、`UnsafeCell`、`unsafe impl Sync`、RAII 守卫）均以中文注释直接写在对应代码旁，无需来回翻页对照。

### 片段 1：无锁 `SpscQueue` 与 Dekker 屏障按需唤醒

**源码位置**：`src/mailbox.rs:L884-L893, L926-L945, L979-L995, L1070-L1084`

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
    // tail/head 不取模而是用 wrapping_add 单调递增，tail.wrapping_sub(head) 天然算出当前长度。
    if !self.has_overflow.load(Ordering::Acquire) && tail.wrapping_sub(head) < self.capacity {
        unsafe {
            *self.buffer[tail & self.mask].get() = Some(item);
        }
        // Release 写 tail 构成「交接棒」：保证上面的数据写入绝不会重排到 tail 更新之后。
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
        // 目标核真正休眠时才敲门铃；忙时零系统调用直接返回。
        self.target_notify.ring();
    }
    Ok(())
}
```

### 片段 2：单键跨核直通 `Router::get_checked` 与 `FastGetDescriptor`

**源码位置**：`src/router.rs:L2933-L2958` & `src/mailbox.rs:L559-L588`

```rust
pub async fn get_checked(&self, key: Bytes) -> Result<Option<Bytes>, &'static str> {
    let target = self.target_shard(&key);
    if target == self.shard_id {
        // 本地快路径：直接操作本核 ShardDb，零跨核、零原子同步。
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

// --- 配套的 FastGetDescriptor 等待与完成（src/mailbox.rs:L559-L588） ---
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

**源码位置**：`src/router.rs:L3545-L3610`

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
            // std::mem::take 零拷贝搬出桶内 Vec，原地留一个空 Vec（不分配内存）。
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

**源码位置**：`src/mailbox.rs:L329-L363`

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
        // - 若失败：说明就在刚才这一瞬间最后一个远端核已把状态改成 COMPLETED，直接返回绝不丢唤醒。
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

**源码位置**：`src/router.rs:L3662-L3718`

```rust
pub async fn write_mget_resp_atomic(&self, keys: Vec<Bytes>, out: &mut Vec<u8>) {
    let first = keys.first().map(|k| self.target_shard(k));
    if self.num_shards <= 1
        || keys.iter().skip(1).all(|k| Some(self.target_shard(k)) == first)
    {
        // 所有 Key 都在同一个核上：单核顺序执行天然满足原子性，直接跳过 Seqlock。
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

---

## 三、代码审计记录与验证命令

### 1. 审计发现与处理状态

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **已修复** | `src/router.rs:L4925-L5055` | `execute_remote_proto` 与 `execute_remote_many_with` 曾把栈/堆槽位裸指针传给远端且未做取消保护；已接入 `make_cancellable()` + `Drop` 守卫等待已认领批次完成，消除取消 UAF |
| **高危待修** | `src/router.rs:L337-L369, L403-L409` | `ShardTxLock::acquire_with_id` 的 `CancelGuard` 析构先于 `rx`：若在 `CancelGuard::drop` 返回后、`rx` 销毁前有释放方交接所有权，令牌会随 `rx` 丢弃导致分片锁永久死锁 |
| **严重待修** | `src/mailbox.rs:L898-L904, L1060-L1067` | `SpscQueue` 实现 `Sync` 且 `push`/`pop` 为安全方法、`ShardSender` 可 `Clone` + `Sync`，存在类型系统 Soundness 漏洞（当前靠调用方停留在单线程约定维持） |
| **严重待修** | `src/mailbox.rs:L1071-L1084` / `src/router.rs` 多处 | `ShardSender::send` 永远返回 `Ok(())` 未检目标存活；池化 `flume` 通道保留本地 `tx` 导致远端丢包时 `rx.recv_async()` 永不报断连 |
| **中危待修** | `src/router.rs:L3336, L3379` / `src/mailbox.rs:L281-L308` | `ScatterMgetDescriptor`/`ScatterMsetDescriptor` 用 `Relaxed` 的 `Arc::strong_count == 1` 判断复用，弱内存序架构下缺 Acquire 同步，应改为 `&mut self` + `Arc::get_mut` |
| **中危待修** | `src/router.rs:L4880-L4912` | `exec_script_on_locked_remote` 在 8192 次自旋未回包后调用同步阻塞 `reply_rx.recv()`，会冻结单线程 `monoio` 事件循环 |

### 2. 验证命令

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
