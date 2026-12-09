# 第 3 章：跨核路由（Router）与无锁邮箱（Mailbox）

在 Thread-per-Core（每核一线程、无共享数据）架构下，每个 CPU 核独占一份 `ShardDb`，本地读写完全不需要加锁。但客户端 TCP 连接经由 `SO_REUSEPORT` 或连接均衡落到某个核心（例如 **Shard A**）后，它发来的命令可能要访问属于 **Shard B** 的 Key，甚至像 `MGET` / `MSET` 这样一次横跨多个核心。

本章拆解 Rudis 处理跨核通信的两大核心模块：
- **`src/router.rs`**：负责路由决策（Key → Shard 映射）、本地直通快路径、跨核单 key / 多 key 扇出（Scatter-Gather）、跨核防撕裂读（Key-Striped Seqlock）与分布式事务锁（VLL）。
- **`src/mailbox.rs`**：负责底层全互联无锁通信网格（`N × N` `SpscQueue`）、零分配唤醒原语（`Doorbell`）、以及绕过通用 channel 的共享内存回包描述符（`FastGetDescriptor`、`ScatterMgetDescriptor`、`BatchResponder`）。

---

## 1. 模块地图与调用全景

### 1.1 底层全互联 Mesh 拓扑

服务启动时，`create_shard_mesh(num_shards)`（`src/mailbox.rs:L1182-L1243`）会一次性建好一张 `N × N` 的单生产者-单消费者（SPSC）无锁环形队列矩阵：

```text
                      ┌─────────────────────────────────────────┐
                      │         N × N SPSC Ring Mesh            │
                      │  rings[i][j]: 仅 Shard i 写, Shard j 读  │
                      └─────────────────────────────────────────┘

   Shard 0 (Thread 0)                                     Shard 1 (Thread 1)
  ┌───────────────────┐    rings[0][1] (SpscQueue<64>)   ┌───────────────────┐
  │ Router (Rc, !Send)│ ───────────────────────────────► │ ShardReceiver     │
  │  ├─ local_db      │         + Dekker sleeping        │  ├─ incoming[0..N]│
  │  └─ senders[0..N] │         + Doorbell.ring()        │  ├─ next_ring(RR) │
  │                   │ ◄─────────────────────────────── │  └─ notify_rx     │
  └───────────────────┘    rings[1][0] (SpscQueue<64>)   └───────────────────┘
```

- **发件箱**：每个 Shard 持有 `senders: Vec<ShardSender>`，发往目标核 `j` 时只写专属的 `rings[i][j]`，**生产者之间零锁竞争**。
- **收件箱**：每个 Shard 持有 1 个 `ShardReceiver`，以 **Round-Robin（轮询游标 `next_ring`）** 依次扫描 `incoming_rings[0..N]`，避免低编号高流量核饿死其他核。
- **按需唤醒**：目标核忙时 `sleeping == false`，发送方**零系统调用**直接返回；仅当目标核真正准备休眠（`sleeping == true`）时，才通过 Dekker 内存屏障按响目标核的 `Doorbell`。

### 1.2 单 Key 跨核 vs 跨多核 `MGET`/`MSET` 调用全景

```text
客户端连接落在 Shard A
        │
        ▼
  Router::target_shard(key)
  ├─ 集群/动态槽模式: CRC16(hash_tag) % 16384 -> slot_owners[slot]
  │    (若为 SUBSHARDED_SLOT，退回全 Key 哈希散列到所有本地核)
  └─ 单机模式: FxHash(hash_tag) -> splitmix64 -> % num_shards
        │
        ├──[1. target == Shard A (本地快路径)]
        │      └─► 直接 borrow_mut() 本地 ShardDb，零跨核、零分配、零加锁
        │
        ├──[2. 单 Key 跨核 (target == Shard B)]
        │      ├─ GET / SET: 复用池化 FastGetDescriptor / FastSetDescriptor
        │      │     └─► senders[B].send(FastGet{desc})
        │      │           ──► Shard B 写 desc.val + desc.done(Release) + bell.ring()
        │      │           ──► Shard A 在 desc.wait_done().await 醒来直接取走结果
        │      ├─ 通用命令 (execute_remote): 复用池化 BatchResponder + CompactResp 槽位
        │      └─ 简单控制/单值命令 (DEL/EXPIRE/TTL): 池化 flume::bounded(1)
        │
        └──[3. 跨多核 MGET / MSET (Scatter-Gather + 防撕裂)]
               ├─ 读前拍快照: XShardKeyReadSnap::begin(&keys) 记录 KEY_STRIPES 版本号
               ├─ 分桶 (Scatter):
               │     ├─ 远端 Key 打包进 ScatterMgetDescriptor，并发发往各目标核
               │     └─ 本地 Key 在等待远端期间并发查询并写入同一 descriptor.results[idx]
               ├─ 汇聚 (Gather):
               │     └─ 最后一个完成的远端核 pending: 1→0，按需唤醒 notify_tx
               └─ 读后校验: snap.is_consistent()
                     ├─ 一致 ──► 直接序列化 RESP 回包，回收 Vec 与 Descriptor 进对象池
                     └─ 被并发跨核写撞上 ──► 最多重试 8 次，仍冲突则降级走 VLL 锁串行读
```

---

## 2. 核心数据结构逐字段拆解

### 2.1 `Router`（`src/router.rs:L792-L852`）

`Router` 是每个 Shard 线程内部的路由中枢，大量使用 `Rc<RefCell<...>>` / `Rc<Cell<...>>`（单线程免锁，天然 `!Send`）：

```rust
// src/router.rs:L792-L852 (核心字段节选)
#[derive(Clone)]
pub struct Router {
    pub shard_id: usize,                                  // 当前核心编号 (0..num_shards)
    pub num_shards: usize,                                // 本节点总核心数
    pub port: u16,                                        // 当前监听端口
    pub base_port: u16,                                   // 节点主端口（用于索引全局共享表）
    pub cluster_enabled: bool,                            // 是否开启 Cluster 槽位路由
    pub local_db: Rc<RefCell<ShardDb>>,                   // 本核独占数据库，本地快路径直接访问
    pub senders: Vec<crate::mailbox::ShardSender>,        // 通往 0..num_shards 的无锁发件句柄
    pub slot_states: Rc<RefCell<HashMap<u16, SlotState>>>,// 本核缓存的槽位迁移状态 (Migrating/Importing/Moved)
    pub slot_owners: Rc<RefCell<Vec<usize>>>,             // 16384 槽位 -> 归属核心表（支持热点槽 SUBSHARDED_SLOT）
    pub tx_locks: ShardTxLocks,                           // 全节点共享的每核 VLL 事务锁数组 (CachePadded)
    pub is_saving: Arc<AtomicBool>,                       // 全节点共享的 RDB/AOF 快照进行中标志
    // --- 以下为每核本地对象池，消除跨核热路径的堆分配 ---
    pub notify_channel_pool: Rc<RefCell<Vec<(flume::Sender<()>, flume::Receiver<()>)>>>,
    pub remote_responder_pool: Rc<RefCell<Vec<Arc<BatchResponder>>>>,
    pub mget_batch_pool: Rc<RefCell<Vec<Vec<Vec<(usize, Bytes)>>>>>,
    pub mget_keys_pool: Rc<RefCell<Vec<Vec<Bytes>>>>,
    pub mset_batch_pool: Rc<RefCell<Vec<Vec<Vec<(Bytes, Bytes)>>>>>,
    pub mget_desc_pool: Rc<RefCell<Vec<Arc<ScatterMgetDescriptor>>>>,
    pub mset_desc_pool: Rc<RefCell<Vec<Arc<ScatterMsetDescriptor>>>>,
    pub fast_get_desc_pool: Rc<RefCell<Vec<Arc<FastGetDescriptor>>>>,
    pub fast_set_desc_pool: Rc<RefCell<Vec<Arc<FastSetDescriptor>>>>,
    pub bool_responder_pool: Rc<RefCell<Vec<(flume::Sender<bool>, flume::Receiver<bool>)>>>,
    // ... 其余 i64 / incr / pubsub responder 池、presence_table、tier_stats
}
```

> **设计亮点**：几乎所有跨核通信载体（`FastGetDescriptor`、`ScatterMgetDescriptor`、`BatchResponder`、分桶 `Vec`、甚至 `flume` 通道）都做了**每核本地对象池**，在稳态吞吐下几乎零堆分配。

### 2.2 无锁邮箱：`SpscQueue<T>`、`ShardSender`、`ShardReceiver` 与 `Doorbell`

#### `SpscQueue<T>`（`src/mailbox.rs:L884-L893`）

```rust
// src/mailbox.rs:L884-L893
#[repr(align(64))]
pub struct SpscQueue<T> {
    head: CachePadded<AtomicUsize>,                        // 消费者独占修改的读指针（独立缓存行）
    tail: CachePadded<AtomicUsize>,                        // 生产者独占修改的写指针（独立缓存行）
    buffer: Box<[UnsafeCell<Option<T>>]>,                  // 2 的幂次长度的环形槽位数组
    capacity: usize,                                       // 环形容量（跨核默认 64，自环 16）
    mask: usize,                                           // capacity - 1，用位与 `& mask` 替代取模 `%`
    overflow: parking_lot::Mutex<VecDeque<T>>,             // 环形满时的无界兜底溢出队列（保证永不丢消息）
    has_overflow: AtomicBool,                              // 快速判断是否需要走慢路径检查 overflow
}
```

#### `ShardSender` 与 `ShardReceiver`（`src/mailbox.rs:L1060-L1100`）

```rust
// src/mailbox.rs:L1060-L1067
#[derive(Clone)]
pub struct ShardSender {
    pub target_shard: usize,                               // 目标核心 ID
    pub ring: Arc<SpscQueue<ShardMessage>>,                // 专属 SPSC 环形队列 rings[src][dst]
    pub target_notify: Arc<Doorbell>,                      // 目标核的异步/阻塞双模式门铃
    pub target_sleeping: Arc<CachePadded<AtomicBool>>,     // 目标核是否已进入休眠（Dekker 标志）
    pub _life: Arc<SenderLife>,                            // 引用计数守卫：全部 Sender 销毁时按铃通知 Receiver 断连
}

// src/mailbox.rs:L1089-L1100
pub struct ShardReceiver {
    pub shard_id: usize,                                   // 本核 ID
    pub incoming_rings: Vec<Arc<SpscQueue<ShardMessage>>>, // 来自所有核的入站队列 rings[0..N][self]
    pub notify_rx: Arc<Doorbell>,                          // 本核门铃（供无消息时 await 休眠）
    pub senders: Weak<SenderLife>,                         // 弱引用：strong_count() == 0 表示所有发送端已关闭
    pub sleeping: Arc<CachePadded<AtomicBool>>,            // 本核休眠标志
    pub next_ring: AtomicUsize,                            // Round-Robin 轮询起始下标
}
```

#### `Doorbell`（`src/mailbox.rs:L144-L148`）

```rust
// src/mailbox.rs:L144-L148
#[derive(Default)]
pub struct Doorbell {
    state: AtomicU8,                                       // 三态状态机: BELL_IDLE(0) / BELL_WAITING(1) / BELL_RUNG(2)
    waker: parking_lot::Mutex<Option<std::task::Waker>>,   // 仅在真正挂起协程时才加锁写入 Waker
}
```

注释明确交代了 `Doorbell` 存在的理由：跨核 `GET/SET` 曾使用 `flume::bounded::<()>(1)` 做纯信号唤醒，但 `flume` 的 `try_send` 每次都要加锁遍历 waiter 列表，吃掉了约 **11% CPU**；换成 `Doorbell` 后，无人休眠时 `ring()` 退化为单条原子 `swap`。

### 2.3 共享内存回包描述符：`FastGetDescriptor`、`ScatterMgetDescriptor`、`BatchResponder`

| 结构体 | 源码位置 | 用途 | 核心字段 |
| :--- | :--- | :--- | :--- |
| `FastGetDescriptor` | `src/mailbox.rs:L511-L522` | 单 Key 跨核 `GET` | `key: Bytes`、`val: CachePadded<UnsafeCell<Option<Bytes>>>`、`wrong_type: AtomicBool`、`done: AtomicBool`、`bell: Doorbell`、`no_touch: bool`、`db: usize` |
| `ScatterMgetDescriptor` | `src/mailbox.rs:L230-L237` | 多核 `MGET` 扇出汇聚 | `results: Box<[CachePadded<UnsafeCell<Option<Bytes>>>]>`（每个 Key 一个独立缓存行槽位）、`pending: AtomicUsize`（剩余未完成核数）、`state: AtomicU8`（`RUNNING`/`COMPLETED`/`SLEEPING`）、`notify: CachePadded<UnsafeCell<flume::Sender<()>>>`、`recycled_keys`（原位归还请求 `Vec` 供复用） |
| `BatchResponder` | `src/mailbox.rs:L653-L671` | 批量/通用跨核命令 | `state: CachePadded<AtomicU8>`、`responses_ptr: AtomicPtr<CompactResp>`、`responses_len: AtomicUsize`、`recycled_items: CachePadded<UnsafeCell<...>>`、`bell: Doorbell`、`claim: AtomicU8`（支持可取消批次的 `CLAIM_PENDING/TAKEN/CANCELLED` 状态机） |

### 2.4 `ShardMessage` 核心变体（`src/shard.rs:L462-L635`）

邮箱里投递的统一消息枚举 `ShardMessage` 包含数十种跨核指令，热路径最核心的 5 个变体如下：

```rust
// src/shard.rs:L568-L631 (精简展示核心热路径变体)
pub enum ShardMessage {
    Batch {
        db: usize,
        items: Vec<(usize, u64, Command)>,        // (结果槽下标, 预计算 key_hash, 命令)
        responder: Arc<BatchResponder>,           // 远端直接写回调用方 CompactResp 切片
        is_resp3: bool, client_id: u64, no_touch: bool, defer_bcast: bool,
        replicate_as: Option<Bytes>,
    },
    ScatterMget {
        shard_id: usize,
        keys: Vec<(usize, Bytes)>,                // (全局结果下标, Key)
        descriptor: Arc<ScatterMgetDescriptor>,   // 多核共享的结果数组与完成计数器
        no_touch: bool,
    },
    ScatterMset {
        shard_id: usize,
        pairs: Vec<(Bytes, Bytes)>,
        descriptor: Arc<ScatterMsetDescriptor>,
    },
    FastGet { descriptor: Arc<FastGetDescriptor> },
    FastSet { descriptor: Arc<FastSetDescriptor> },
    // ... 其余如 Del / Exists / IncrBy / SlotBarrier / RunScript / ScriptExec / AdoptConnection 等
}
```

### 2.5 `KEY_STRIPES` Seqlock 与 `ShardTxLock`

#### Key 级条带 Seqlock（`src/router.rs:L1021-L1059`, `L1135-L1138`）

```rust
// src/router.rs:L1042-L1059
const KEY_STRIPE_COUNT: usize = 65536;            // 65,536 条带 (512 KiB)，u16 直接索引
const KEY_STRIPE_MASK: usize = KEY_STRIPE_COUNT - 1;
const KEY_STRIPE_WRITER_BIT: u64 = 1u64 << 48;    // 高 16 位: 活跃跨核写计数；低 48 位: 单调递增写 epoch
static KEY_STRIPES: [AtomicU64; KEY_STRIPE_COUNT] = [const { AtomicU64::new(0) }; KEY_STRIPE_COUNT];

pub struct XShardKeyWriteGuard {
    stripes: SmallVec<[u16; 16]>,                 // 本次 MSET/EXEC 涉及的排序去重条带下标
    lock_free: bool,                              // true 表示未持 VLL 锁（计入 XSHARD_LOCKFREE_WRITERS）
    shard_slot: usize,                            // 当前核心对应的分段计数槽 (shard_id & 63)
}

// src/router.rs:L1135-L1138
pub struct XShardKeyReadSnap {
    global_epoch: u64,                            // 读前记录的全局 XSHARD_EPOCH
    stripes: SmallVec<[(u16, u64); 16]>,          // 读前记录的各涉及条带 (条带下标, 完整 u64 值)
}
```

#### 非阻塞 VLL 分片事务锁 `ShardTxLock`（`src/router.rs:L291-L296`）

```rust
// src/router.rs:L291-L296
pub struct ShardTxLock {
    owner: AtomicU64,                             // 0 = 空闲；非 0 = 持有者 tx_id（无名脚本/迁移用 u64::MAX）
    has_waiters: AtomicBool,                      // 快路径标志：无等待者时 release 只需单次 CAS
    waiters: parking_lot::Mutex<VecDeque<(u64, flume::Sender<()>)>>, // 冲突时 FIFO 排队，交接所有权
}
```

---

## 3. 关键热路径逐段精读

### 3.1 本地快路径 vs 跨核单 Key 投递：`Router::get_checked` + `FastGetDescriptor`

```rust
// src/router.rs:L2824-L2849
pub async fn get_checked(&self, key: Bytes) -> Result<Option<Bytes>, &'static str> {
    let target = self.target_shard(&key);
    if target == self.shard_id {
        self.get_local_checked(&key).await
    } else {
        let desc = self.acquire_fast_get_descriptor(key);
        let msg = ShardMessage::FastGet {
            descriptor: desc.clone(),
        };
        let res = if self.senders[target].send(msg).is_ok() {
            desc.wait_done(crate::mailbox::cross_shard_spin()).await;
            if desc.wrong_type.load(Ordering::Relaxed) {
                Err(WRONGTYPE_ERR)
            } else {
                // SAFETY: `wait_done` observed the remote shard's Release store of `done`,
                // which follows its write of `val` in `finish`; it never touches `val` again
                // and we are the only reader.
                Ok(unsafe { (*desc.val.get()).take() })
            }
        } else {
            Ok(None)
        };
        self.release_fast_get_descriptor(desc);
        res
    }
}
```

配套的远端完成与本端等待逻辑：

```rust
// src/mailbox.rs:L559-L588
pub async fn wait_done(&self, spin: usize) {
    for _ in 0..spin {
        if self.done.load(Ordering::Acquire) {
            return;
        }
        std::hint::spin_loop();
    }
    while !self.done.load(Ordering::Acquire) {
        self.bell.wait().await;
    }
}

pub fn finish(&self, val: Option<Bytes>) {
    unsafe {
        *self.val.get() = val;
    }
    self.done.store(true, Ordering::Release);
    self.bell.ring();
}
```

**精读要点**：
1. **本地分支**（L2826-2827）：直接走 `get_local_checked`，无需任何原子同步或消息投递。
2. **共享内存直写回包**：跨核分支没有为每个 GET 创建一次性的 `oneshot` 通道，而是从 `fast_get_desc_pool` 借出 `Arc<FastGetDescriptor>`（通过 `Arc::get_mut` 安全重置）。远端核查完后直接写入 `desc.val`，用 `done.store(true, Release)` 发布，再敲响 `bell`。
3. **默认立即让出**：`cross_shard_spin()` 默认值为 `0`，避免在单核事件循环里空转烧 CPU 耽误同核上的其他连接；若服务器空闲且追求极致单请求延迟，可通过配置调大自旋次数。

---

### 3.2 无锁 SPSC 入队/出队与 Dekker 唤醒：`SpscQueue` + `ShardSender::send`

```rust
// src/mailbox.rs:L926-L945 (生产者入队快路径)
#[inline(always)]
pub fn push(&self, item: T) {
    let tail = self.tail.load(Ordering::Relaxed);
    let head = self.head.load(Ordering::Acquire);
    if !self.has_overflow.load(Ordering::Acquire) && tail.wrapping_sub(head) < self.capacity {
        unsafe {
            *self.buffer[tail & self.mask].get() = Some(item);
        }
        self.tail.store(tail.wrapping_add(1), Ordering::Release);
    } else {
        self.push_slow(item);
    }
}

// src/mailbox.rs:L979-L995 (消费者出队快路径)
#[inline(always)]
pub fn pop(&self) -> Option<T> {
    let head = self.head.load(Ordering::Relaxed);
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

// src/mailbox.rs:L1070-L1084 (发送并按需唤醒)
#[inline(always)]
pub fn send(&self, msg: crate::shard::ShardMessage) -> Result<(), SendError> {
    self.ring.push(msg);
    std::sync::atomic::fence(Ordering::SeqCst);
    if self.target_sleeping.0.load(Ordering::SeqCst) {
        self.target_notify.ring();
    }
    Ok(())
}
```

**精读要点**：
1. **单核单调递增游标 + 位与回绕**：`head` 和 `tail` 不做取模回绕，而是用 `wrapping_add(1)` 持续递增，长度用 `tail.wrapping_sub(head)` 计算，索引槽位用 `& self.mask`，天然区分满和空。
2. **溢出不乱序的秘诀**：一旦队列满转入 `push_slow`（L948-976），`has_overflow` 被置为 `true`。之后即使环形队列腾出空位，生产者也会先在 `overflow` 锁下把更老的溢出项倒回环形队列，确保**任何进入 `overflow` 的消息永远严格晚于环形队列里的消息**，单对核心之间严格维持 FIFO（`SlotBarrier` 正依赖此性质）。
3. **Dekker 唤醒防丢消息**：发送方在 `push`（Release）之后插 `fence(SeqCst)` 再读 `target_sleeping`；接收方（L1158-1165）先 `sleeping.store(true, SeqCst)` + `fence(SeqCst)` 再二次 `try_recv()`。两者必有一方看到对方，杜绝“消息已入队但接收方沉睡不醒”的丢唤醒 bug。

---

### 3.3 跨核 `MGET` Scatter-Gather 分发与汇聚：`begin_mget_resp` + `ScatterMgetDescriptor`

```rust
// src/router.rs:L3436-L3500 (分桶、并发投递、本地重叠执行)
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
// ... (全本地快路径省略，L3450-3465) ...
let (notify_tx, notify_rx) = self.acquire_notify_channel();
let descriptor =
    self.acquire_mget_descriptor(total_keys, num_remote_shards, notify_tx.clone());

for (target_shard, batch) in remote_batches.iter_mut().enumerate().take(self.num_shards) {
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

// 远端核正在并行查表时，本核顺手把本地 Key 查完并直接写入同一个 descriptor
if !local_keys.is_empty() {
    let mut db = self.local_db.borrow_mut();
    for (idx, key, key_hash) in local_keys {
        let val = db.get_with_hash(key.as_ref(), key_hash);
        descriptor.write_result(idx, val);
    }
}
```

汇聚端的三态无锁握手：

```rust
// src/mailbox.rs:L329-L363
pub fn finish_shard(&self) {
    if self.pending.fetch_sub(1, Ordering::AcqRel) == 1
        && self.state.swap(DESC_COMPLETED, Ordering::AcqRel) == DESC_SLEEPING
    {
        let tx = unsafe { &*self.notify.get() };
        let _ = tx.try_send(());
    }
}

pub async fn wait_completed(&self, spin_iters: usize, notify_rx: &flume::Receiver<()>) {
    if self.state.load(Ordering::Acquire) != DESC_COMPLETED {
        for _ in 0..spin_iters {
            std::hint::spin_loop();
            if self.state.load(Ordering::Acquire) == DESC_COMPLETED {
                return;
            }
        }
        if self
            .state
            .compare_exchange(DESC_RUNNING, DESC_SLEEPING, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let _ = notify_rx.recv_async().await;
        }
    }
}
```

**精读要点**：
1. **Dispatch / Gather 拆分**：`begin_mget_resp` 只发不 `await`，返回 `MgetInFlight`，使得客户端 Pipeline 中连续多个 `MGET` 可以先把请求全部打出去再依次 `finish_mget_resp`，把多次跨核 RTT 合并为一次。
2. **本地与远端并行重叠**：L3487-3493 先把所有远端 `ScatterMget` 推入邮箱，再查本地 Key，充分利用多核并行度。
3. **只唤醒一次**：`pending.fetch_sub(1)` 只有减到 `1`（即最后一个远端核）时，才会把 `state` 切换为 `DESC_COMPLETED`；且仅当协调核已经 CAS 进入 `DESC_SLEEPING` 时才调用 `try_send(())`，避免了无意义的 channel 唤醒开销。

---

### 3.4 跨核 `MGET`/`MSET` 防撕裂读机制：`write_mget_resp_atomic` + `KEY_STRIPES` Seqlock

在 Thread-per-Core 架构下，一个跨核 `MSET k1 v1 k2 v2` 会把 `k1` 发给 Shard 0、`k2` 发给 Shard 1，两核落盘时间有先后。如果此时另一个连接并发执行 `MGET k1 k2`，就可能读到“新的 `k1` + 旧的 `k2`”（**撕裂读 / Torn Read**）。Rudis 用 **65,536 槽 Key-Striped Seqlock + VLL 锁降级** 解决了这个问题：

```rust
// src/router.rs:L3553-L3609 (精简核心路径)
pub async fn write_mget_resp_atomic(&self, keys: Vec<Bytes>, out: &mut Vec<u8>) {
    let first = keys.first().map(|k| self.target_shard(k));
    if self.num_shards <= 1
        || keys.iter().skip(1).all(|k| Some(self.target_shard(k)) == first)
    {
        // 所有 Key 落在同一核心：单核顺序执行天然原子，直接跳过 seqlock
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
    for attempt_idx in 0..XSHARD_READ_ATTEMPTS { // 最多 8 次乐观无锁尝试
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
        if snap.is_consistent() {
            self.mget_keys_pool.borrow_mut().push(retry_keys);
            return;
        }
        out.truncate(start); // 检测到并发写：回滚 RESP 输出缓冲，重读
    }
    // 8 次仍冲突：降级为加锁读（XShardLockedRead 排空无锁 MSET，并迫使后续 MSET 改走 VLL 锁）
    let mut shards: SmallVec<[usize; 8]> =
        retry_keys.iter().map(|k| self.target_shard(k)).collect();
    shards.sort_unstable();
    shards.dedup();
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

写端 `XShardKeyWriteGuard::lock_free_for_pairs`（`src/router.rs:L1081-L1118`）的配合逻辑：
1. 先按核分段递增 `XSHARD_LOCKFREE_WRITERS[shard_id & 63]`，再检查 `XSHARD_LOCKED_READERS > 0`（Dekker 握手：若已有降级加锁读，则撤回并改走 VLL 锁，防止读饿死）。
2. 对本次 `MSET` 涉及的所有 Key 计算 `key_stripe_idx(k)`（排序去重），逐个执行 `KEY_STRIPES[s].fetch_add(KEY_STRIPE_WRITER_BIT + 1, SeqCst)`——同时**置高 16 位活跃写计数 + 递增低 48 位 epoch**。
3. 若发现 `(prev >> 48) != 0`（另一条跨核 `MSET` 正在写同一条带），立刻回滚已占条带并降级走 VLL 锁，保证重叠 `MSET` 的线性化。
4. `Drop` 时对各条带 `fetch_sub(KEY_STRIPE_WRITER_BIT, Release)` 清除活跃标志，但**保留低 48 位 epoch 的 `+1`**——这样即使读写区间内某次 `MSET` 已经结束，读端 `is_consistent()` 仍能通过 `epoch` 变化精准发现撕裂并重试。

---

## 4. Rust 语法与惯用法小课堂

本章代码几乎把 Rust 底层并发原语用到了极致，下面用大白话拆解 5 个高频语法点：

### 4.1 原子内存序：`Relaxed` / `Acquire` / `Release` / `AcqRel` / `SeqCst`
- **`Relaxed`（只保证原子性，不管顺序）**：用在统计计数（如 `MAILBOX_OVERFLOWS`），或者**只有当前线程会改的变量**（如 `SpscQueue::push` 读自己的 `self.tail`）。
- **`Release` + `Acquire`（写-读配对的“交接棒”）**：
  - 生产者把数据写进 `buffer[tail]`，然后 `tail.store(tail + 1, Release)`——意思是“**我前面所有内存写入都不能重排到这条 store 后面**”。
  - 消费者 `tail.load(Acquire)` 看到新值——意思是“**我后面所有内存读取都不能重排到这条 load 前面**”。
  - 两者配对构成 happens-before，保证消费者一定能看到完整的 `Some(item)`。
- **`AcqRel`**：读-改-写原子操作（`swap`、`compare_exchange`、`fetch_sub`）同时兼具 Acquire 和 Release，常见于状态机流转（如 `Doorbell::ring`、`ScatterMgetDescriptor::finish_shard`）。
- **`SeqCst` 与 `fence(Ordering::SeqCst)`（全局全序）**：当两个线程各自写自己的标志位、再读对方的标志位（Dekker 算法，如 `ShardSender::send` 写队列读 `sleeping`，`ShardReceiver::recv_async` 写 `sleeping` 读队列）时，单靠 `Release`/`Acquire` 仍可能因 CPU Store Buffer 导致双方都读到旧值。必须用 `SeqCst` 屏障强制全局可见顺序。

### 4.2 `CachePadded<T>` 与 `#[repr(align(64))]` 防伪共享（False Sharing）
在 `src/mailbox.rs:L6-L23`：
```rust
#[derive(Debug, Default)]
#[repr(align(64))]
pub struct CachePadded<T>(pub T);
```
现代 x86-64 CPU 缓存行大小为 64 字节。如果 `SpscQueue` 的 `head`（消费者核频繁改）和 `tail`（生产者核频繁改）紧挨在一起落在同一条 64 字节缓存行里，两核就会不断互相使对方 L1 Cache 失效（Cache Line Bouncing），吞吐暴跌。用 `#[repr(align(64))]` 把它们隔开到不同缓存行，再通过实现 `Deref`/`DerefMut`，业务代码里可以像直接访问 `T` 一样无感调用 `.load()` / `.store()`。

### 4.3 `UnsafeCell<T>` 与 `unsafe impl Send / Sync`
Rust 的核心铁律是“共享不可变（`&T`），可变不共享（`&mut T`）”。但无锁队列 `SpscQueue` 和 `ScatterMgetDescriptor` 需要**两个线程同时持有 `&self` 却分别读写不同槽位**。
- **`UnsafeCell<T>`** 是 Rust 唯一合法的内部可变性底层原语，它告诉编译器“不要假设 `&UnsafeCell<T>` 指向的内存不可变”，并通过 `.get() -> *mut T` 拿到裸指针。
- 因为包含 `UnsafeCell`，编译器默认禁止该类型为 `Sync`。开发者必须手写 `unsafe impl Sync for ...`，并**以注释和协议向编译器担保**：同一时刻绝不会有两个线程在没有 happens-before 同步的情况下读写同一个槽位。

### 4.4 `flume` 通道池化 vs 自研 `Doorbell` / `AsyncToken`
- Rudis 早期大量使用 `flume::bounded(1)` 做跨核回包和协程信号，并在 `Router` 里对 `(tx, rx)` 做对象池复用。
- 但源码注释记录了两个血泪教训：
  1. **`Doorbell`（`src/mailbox.rs:L132-L143`）**：单 waiter 信号场景下，`flume::try_send` 的内部锁和 waiter 遍历在跨核 GET/SET 上吃掉 ~11% CPU，改用 `AtomicU8` + 按需锁 `Waker` 后几乎零开销。
  2. **`AsyncToken`（`src/mailbox.rs:L46-L58`）**：多 receiver 共用 `flume::bounded(1)` 在 Monoio 下会触发 `RecvFut` 钩子重复入队，导致单核 100% 空转且内存以 ~100 MB/s 暴涨直至 OOM，因而被替换为极简的 `AtomicBool + Mutex<Vec<Waker>>`。

### 4.5 RAII Drop Guard（防异步取消/Panic 泄漏状态）
在 `async Rust` 里，任何 `.await` 点都可能因为连接断开或超时被直接丢弃（Drop）。因此 Rudis 大量使用局部 `struct ...Guard` + `impl Drop` 来确保清理必执行：
- `TxLocksGuard`（`src/router.rs:L1327-L1337`）与 `CrossShardScriptGuard`（`L517-L542`）：退出作用域自动逆序释放 VLL 锁。
- `XShardKeyWriteGuard`（`L1055-L1132`）：退出作用域自动清除 `KEY_STRIPES` 写位与 `XSHARD_LOCKFREE_WRITERS`。
- `SaveImagesGuard`（`L738-L756`）、`SaveFlagGuard`（`L965-L999`）、`ClearOnDrop`（`L2615-L2621`）：防止快照或自动分层中途异常把全局状态卡死。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以严格 Human Reviewer 视角通读 `src/router.rs`（7749 行）与 `src/mailbox.rs`（1889 行）后，先说一个**正面结论**：两个文件的生产代码区域中 **0 处 `.unwrap()` / `.expect()`**，且 `SpscQueue` 溢出保序、Dekker 唤醒和 `Doorbell` 均配有高强度多线程压力测试。

但我们在 `unsafe` 边界、异步取消安全（Cancel Safety）和跨核通道关闭处理上，核实到了 **6 个真实存在的风险点**（按严重程度排序）：

### [P0 高危] 1. `execute_remote_proto` / `execute_remote_many_with` 异步取消导致栈/堆悬垂指针 UAF
- **位置**：`src/router.rs:L4827-L4855`、`src/router.rs:L4913-L4945`、`src/mailbox.rs:L714-L722`
- **现象**：
  - `execute_remote_proto` 在异步状态机栈上分配 `let mut slot = CompactResp::empty();`，将其裸指针 `&mut slot as *mut _` 通过 `responder.prepare(...)` 传给远端核，且**没有**调用 `responder.make_cancellable()`。
  - `execute_remote_many_with` 同理，把局部 `slots: Box<[CompactResp]>` 的元素裸指针传给多个远端核。
- **风险**：如果调用方的 `Future` 在 `responder.wait_take().await` 处被取消或 Drop（例如客户端超时断连、外层 `select!` 取消），`slot` / `slots` 会被立即释放；但远端核的邮箱里仍存着 `ShardMessage::Batch`，随后执行 `BatchWriter::write_slot`（`src/mailbox.rs:L720`）的 `std::ptr::write(slot, resp)` 会直接向**已释放内存写入**，构成 **Use-After-Free（UB）**。
- **修复建议**：将回包槽位所有权移入 `Arc<BatchResponder>` 内部（由双方共享生命周期），或在 `Drop` 中同步等待已 `claim` 的批次完成（对未 `claim` 的调用 `cancel()`）。

### [P0 高危] 2. `ShardTxLock::acquire_with_id` 的 `CancelGuard` 存在释放顺序竞态，可导致分片锁永久死锁
- **位置**：`src/router.rs:L337-L369`、`src/router.rs:L403-L409`
- **现象**：`acquire_with_id` 先声明 `let rx = { ... };`（L337），再声明借用 `&rx` 的 `let mut guard = CancelGuard { lock: self, rx: &rx, ... };`（L361）。
- **风险**：Rust 局部变量按声明**逆序** Drop。若任务在 `rx.recv_async().await` 被取消：
  1. 先执行 `CancelGuard::drop`，调用 `self.rx.try_recv()`，此时若释放方尚未发送，返回 `Err(Empty)`，guard 什么都不做；
  2. **就在 `CancelGuard::drop` 返回后、`rx` 被 Drop 之前的瞬间**，另一核心的 `release_with_id`（L404-405）执行 `self.owner.store(next_id, Release)` + `tx.send(())`——因为 `rx` 还没 Drop，`send` **返回 `Ok(())`**，所有权被正式交接给 `next_id`；
  3. 紧接着取消线程 Drop `rx`，令牌丢失，但无人再调用 `release_with_id(next_id)`。结果 `ShardTxLock` **永久被一个死掉的任务锁死**，整个核心的事务/脚本/迁移全部挂死。
- **修复建议**：让 `CancelGuard` 持有 `rx: Option<flume::Receiver<()>>`，在 `Drop` 中先获取 `self.lock.waiters.lock()`（与 `release_with_id` 互斥），在锁内检查 `try_recv()` 并立即 `drop(self.rx.take())`；若已拿到令牌或 `owner == self.id`，则在释放队列锁后调用 `release_with_id`。

### [P1 严重] 3. `SpscQueue` / `ShardSender` 的 `Sync + Clone` 存在类型系统 Soundness 漏洞
- **位置**：`src/mailbox.rs:L898-L904`、`src/mailbox.rs:L927`、`src/mailbox.rs:L1060-L1067`
- **现象**：`SpscQueue<T>` 实现 `unsafe impl<T: Send> Sync`，`push(&self)` / `pop(&self)` 都是**安全 `pub fn`**；且 `ShardSender` 派生了 `Clone` 并自动实现 `Send + Sync`。
- **风险**：任何**纯安全 Rust 代码**都可以把 `ShardSender` 克隆并发送到另一个线程并发调用 `.send()`，两个线程会同时以 `Relaxed` 读 `tail` 并并发写入同一个 `UnsafeCell<Option<T>>` 槽位，直接触发数据竞争（UB）。目前仅靠“调用方通过 `Router` 的 `Rc` 隐式待在单线程”这一人工约定维持安全。
- **修复建议**：将 `SpscQueue` 拆分为 `SpscProducer` / `SpscConsumer`（均实现 `Send` 但 `!Sync` 且 `!Clone`，`push`/`pop` 取 `&mut self` 或用 `PhantomData<Cell<()>>` 禁止跨线程共享）；或去掉 `ShardSender` 的 `Clone` 并标记 `!Sync`。

### [P1 严重] 4. 跨核通道关闭检测失效 + 池化 `tx.clone()` 导致远端异常时永久挂起
- **位置**：`src/mailbox.rs:L1071-L1084`、`src/router.rs:L1898-L1914`、`L2158-L2169`、`L2833-L2835`、`L3364-L3382`、`L3858-L3870` 等 10+ 处
- **现象**：
  1. `ShardSender::send`（`src/mailbox.rs:L1071-L1084`）函数体**永远返回 `Ok(())`**，不检查目标核 `ShardReceiver` 是否已退出。因此 `src/router.rs` 里大量 `if self.senders[target].send(msg).is_err()` 容错分支全部是死代码；一旦目标核 panic 或提前退出，`FastGet`/`FastSet`/`BatchResponder` 的 `wait_done()` / `wait_take()` 会永久挂起（无断连通知、无超时）。
  2. 在 `del`（`src/router.rs:L3858-L3870`）、`sync_slot_tables`（`L1898-L1914`）、`cool_key`（`L2158-L2169`）、`spill_key`（`L2696-L2707`）等使用池化 `flume` 通道的方法中，调用方把 `tx.clone()` 放进 `ShardMessage`，**自己本地却保留着原始 `tx`** 等着归还对象池。即使远端核丢弃消息没有回包，`flume` 通道的 `sender_count` 仍为 `1`，`rx.recv_async().await` **永远不会返回 `Disconnected`**，直接永久死锁。
- **修复建议**：在 `ShardReceiver` 侧增加 `AtomicBool` 存活标志（Drop 时置 `false`），让 `ShardSender::send` 在目标已关闭时真正返回 `Err(SendError)`；对于池化 `flume` 通道，要么用 `Weak`/单次 `oneshot` 替换，要么在等待处增加断连/超时兜底。

### [P2 中危] 5. `acquire_mget_descriptor` / `acquire_mset_descriptor` 用 `Relaxed` 的 `Arc::strong_count == 1` 判断复用
- **位置**：`src/router.rs:L3227`、`src/router.rs:L3270`、`src/mailbox.rs:L281-L308`、`L432-L451`
- **现象**：`ScatterMgetDescriptor::reset(&self)` 和 `ScatterMsetDescriptor::reset(&self)` 通过 `&self` 内部 `unsafe` 覆写 `UnsafeCell`（`notify` 与 `results`），调用方仅凭 `Arc::strong_count(&desc) == 1`（内部为 `Ordering::Relaxed`，不建立 Acquire 同步边）判断没有其他线程持有该描述符。
- **风险**：相比同文件 `acquire_fast_get_descriptor`（`src/router.rs:L3082`）正确采用 `Arc::get_mut(&mut desc)` + `reset(&mut self)`，`Arc::strong_count` 在弱内存序架构（如 ARM64）下缺少与远端 `Arc::drop` 的 Acquire 同步，且 `&self` 签名允许外部绕过唯一性检查直接调用 `reset`。
- **修复建议**：将 `ScatterMgetDescriptor::reset` 与 `ScatterMsetDescriptor::reset` 改为 `&mut self`，并统一使用 `Arc::get_mut(&mut desc)` 复用。

### [P2 中危] 6. `exec_script_on_locked_remote` 在 Monoio 事件循环线程内调用同步阻塞 `reply_rx.recv()`
- **位置**：`src/router.rs:L4775-L4807`
- **现象**：在执行跨核 Lua 脚本时，若远端核超过 8192 次 `try_recv()` 自旋仍未回包，L4801 会直接调用**同步阻塞的 `reply_rx.recv()`**。
- **风险**：Monoio 是单线程协作式事件循环，OS 线程级阻塞会冻结本核上的所有连接与 `ShardReceiver` 邮箱消费。如果远端核在执行脚本期间产生任何需要发回本核并等待回包的内部消息，或脚本本身耗时较长，会造成严重的尾延迟毛刺甚至跨核死锁风险。

---

## 6. 验证入口

可以使用以下 `cargo test` 命令直接验证本章涉及的无锁邮箱、唤醒原语、Scatter-Gather、防撕裂读与对象池行为：

```bash
# 1. 运行 mailbox 模块全部单元测试（含 SPSC 并发溢出保序、Doorbell 防丢唤醒、断连检测等）
cargo test --lib mailbox::tests

# 2. 单独运行高强度并发压测用例（SPSC 溢出保序 & Mesh/Doorbell 20万轮乒乓防丢唤醒）
cargo test --lib mailbox::tests::test_spsc_queue_concurrent_overflow_keeps_order
cargo test --lib mailbox::tests::test_mesh_ping_pong_never_loses_wakeup
cargo test --lib mailbox::tests::test_doorbell_ping_pong_never_loses_wakeup

# 3. 运行 router 模块全部单元测试（含跨核 MGET/MSET、防撕裂读、对象池复用、动态槽位路由等）
cargo test --lib router::tests

# 4. 单独验证跨核防撕裂读与 Scatter-Gather 扇出/池化核心用例
cargo test --lib router::tests::test_xshard_read_sees_overlapping_writes
cargo test --lib router::tests::test_router_mget_mset_fanout
cargo test --lib router::tests::test_begin_mget_mset_dispatch_without_blocking
cargo test --lib router::tests::test_router_single_key_descriptor_and_responder_pool_reuse
```
