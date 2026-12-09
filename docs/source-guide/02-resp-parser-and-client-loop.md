# 第 2 章：RESP 协议解析、客户端连接循环与 Pipeline 合并（Squashing）

本章聚焦 Rudis 网络接入之后的**请求前端热路径**：TCP/Unix 字节流如何被零拷贝解析为强类型 `Command`，单连接异步事件循环如何做缓冲管理、背压与模式切换，以及 Pipeline 如何通过 **Squashing（按分片批量合并）** 将几十上百条命令压缩为每个目标分片仅一次跨线程投递。

涉及核心源码文件：
- `src/resp.rs`（4497 行）：`Command` 枚举定义、RESP 数组/行内命令/Memcached 协议解析、零拷贝切片与热命令快速路径。
- `src/connection/client_loop.rs`（2408 行）：`ClientScope` 线程局部隔离、主连接循环 `handle_client_loop`、`ConnScratch` 缓冲池与 Pub/Sub 独立循环 `run_pubsub_loop`。
- `src/connection/squash.rs`（1929 行）：Pipeline 合并执行引擎 `execute_commands_squashed`、本地分片直通快路径、跨分片 `MGET`/`MSET`/`DEL` 折叠与 `flush_remote_batches_for` 跨线程零拷贝写回。

---

## 1. 模块地图与调用全景

一条 `GET` / `SET` 或包含多条命令的 Pipeline 请求，从内核 socket 到最终写回客户端的完整生命周期如下：

```text
TCP / Unix Socket (monoio io_uring / epoll)
   │
   ▼  handle_connection / handle_unix_connection (src/connection/client_loop.rs:L6-L39)
   │  └─ ClientScope { inner: handle_client_loop(...), locals } (L79-L120)
   │     每次 poll 前后 swap 线程局部变量（RESP3 / DB / ClientID / ACL User）
   │
   ▼  [阶段 1：读入与自适应缓冲] handle_client_loop (client_loop.rs:L282-L346)
   │  ├─ take_conn_scratch() 复用 128KB buf + 64KB out_buf + BatchResponder
   │  ├─ 自适应大帧缓冲（连续 >=2 帧 >64KB 时预分配）或 release_big_query_buf() 释放 >512KB 旧缓冲
   │  └─ transport.read(buf).await（可选 idle timeout）
   │
   ▼  [阶段 2：批量 RESP 解析 + 内核排空] (client_loop.rs:L359-L555)
   │  └─ while !buf.is_empty() ──▶ resp::parse_command_with_argv(&mut buf) (src/resp.rs:L2267-L2304)
   │       ├─ 首字节 == '*' ──▶ parse_resp_array() (src/resp.rs:L2497-L2978)
   │       │    ├─ Pass 1：只扫描不消费，校验完整帧、长度上限、CRLF，记录 <=16 参数的 (offset, len)
   │       │    ├─ 内存防钉死：no_retain / >64KB 走 buf.split_to().freeze() 零拷贝；否则 copy_from_slice
   │       │    └─ 热命令直出（GET/SET/DEL/INCR/HGET/HSET/MGET/MSET...），其余走 build_command()
   │       └─ 其他首字节 ──▶ parse_memcached_storage_command() 或 parse_inline_command()
   │     若帧不完整 Ok(None)：
   │       ├─ >=16KB 时调用 resp::incomplete_frame_len(&buf) 一次性精确扩容（防倍增拷贝）
   │       └─ 未达 1024 条 / 1MB 上限时调用 transport.read_ready(&mut buf) 非阻塞排空内核缓冲
   │
   ▼  [阶段 3：模式切换与执行分流] (client_loop.rs:L616-L1041)
   │  ├─ 含 SUBSCRIBE/PSYNC/DFLY FLOW 等 ──▶ 切入 run_pubsub_loop / 复制流（不再返回主循环）
   │  ├─ 含 MULTI/EXEC/WATCH ──▶ 事务管线合并 try_execute_tx_pipeline_squashed 或逐条 execute_tx_step
   │  ├─ 特殊态（MONITOR/TRACKING/HOTKEYS/OOM/BLOCK 等）──▶ 逐条 execute_command
   │  ├─ 单条命令 (commands.len() == 1) ──▶ 直接 execute_command（零 squash 开销）
   │  └─ 多条普通 Pipeline (commands.len() > 1) ──▶ execute_commands_squashed (src/connection/squash.rs:L89-L1699)
   │       ├─ 前置体检（ACL、Cluster 槽位、Replica、Keyspace 通知）→ 任一不满足整体回退逐条执行
   │       ├─ 借用一次 local_db，遍历 commands：
   │       │    ├─ 命中本地分片 ──▶ 直通表操作（GET/SET/INCRBY/HGET/HSET...），写入 responses[idx]
   │       │    ├─ 命中远端分片 ──▶ 查 hot_cache；未命中则按 target 分片桶装入 remote_batches[target]
   │       │    └─ 多键命令 (MGET/MSET/DEL/EXISTS/TOUCH) ──▶ 拆 key 折叠进各分片批，MGET/MSET 配合 seqlock
   │       ├─ flush_remote_batches_for() (squash.rs:L1831-L1895)
   │       │    └─ 每目标分片仅发 1 条 ShardMessage::Batch，附带 BatchResponder（直写 responses[slot]）
   │       └─ 按原始 FIFO 顺序把 responses[..n] 与 folded_mgets 一次性拼接写入 out_buf
   │
   ▼  [阶段 4：限流检查与批量写回] (client_loop.rs:L1052-L1119)
      ├─ 拉取客户端缓存失效通知（track_rx）追加到 out_buf
      ├─ 检查 normal 客户端输出缓冲 hard/soft limit（超限立即断开）
      ├─ 若本批含写命令且开启 AOF ──▶ aof_reply_barrier().await
      └─ transport.flush(&mut out_buf).await 一次性写回 socket（直写 + io_uring 兜底）
```

---

## 2. 核心数据结构逐字段拆解

### 2.1 `Command` 与 `RawArgv`：`src/resp.rs`

#### `Command`（`src/resp.rs:L435-L1983`）
`Command` 是 Rudis 全系统统一的命令中间表示（IR），包含所有 Redis/Valkey 及扩展命令变体。摘录最具代表性的热路径变体与编译期尺寸约束：

```rust
// src/resp.rs:L435-L440, L512-L548, L588-L591, L1983
#[derive(Debug, PartialEq, Clone)]
pub enum Command {
    Get(Bytes),
    Set {
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
        condition: SetCondition, // 内部 Ifeq/Ifne 等大字段用 Box<Bytes> 包装 (L117-L125)
        get: bool,
        keepttl: bool,
        past_expired: bool,
    },
    Mget(Vec<Bytes>),
    Mset(Vec<(Bytes, Bytes)>),
    Del(SmallVec<[Bytes; 1]>),
    Unlink(SmallVec<[Bytes; 1]>),
    Exists(SmallVec<[Bytes; 1]>),
    IncrBy(Bytes, i64, IncrName),
    Hset {
        key: Bytes,
        fields: SmallVec<[(Bytes, Bytes); 1]>,
    },
    // ... 其余 200+ 变体，重型变体（Xclaim/Vadd/SemanticSet/FtCreate 等）将大字段 Box 化
}

const _: () = assert!(std::mem::size_of::<Command>() <= 128);
```

- **为什么严格压在 `<= 128` 字节（L1983）**：Pipeline 中的每条 `Command` 都要经历 `commands: Vec<Command>` → `remote_batches[shard]` → 远端分片 drain 多次按值移动。Rust 的 `enum` 大小由**最大变体**决定；早期 `FT.*`/`XCLAIM` 等变体曾把整个 `Command` 撑到 248 字节，导致连最轻量的 `GET` 移动一次都要搬运 248 字节。把冷门大变体的字段 `Box` 化后，全枚举被死死锁在 128 字节以内（2 个 CPU Cache Line）。
- **零拷贝与小对象内联**：
  - 所有 key/value 均使用 `bytes::Bytes`（32 字节胖指针 + 原子引用计数），切片和克隆仅增加引用计数，不拷贝底层字节。
  - `Del`/`Unlink`/`Exists`/`Hset`/`Lpush`/`Sadd`/`Zadd` 的多参数列表使用 `SmallVec<[T; 1]>`：99% 的单键 `DEL k` 或单字段 `HSET k f v` 完全**零堆分配**。

#### `RawArgv`（`src/resp.rs:L2200-L2204`）
```rust
// src/resp.rs:L2200-L2204
#[derive(Debug, Clone)]
pub enum RawArgv {
    Frame(Bytes),
    Args(Vec<Bytes>),
}
```
- **设计动机**：`MONITOR` 和 `SLOWLOG` 需要展示客户端发送的原始参数（如果从解析后的 `Command` 反推，容易丢失选项或格式失真）。
- **零拷贝延迟解析**：对 `<= 16` 个参数的 RESP 数组，直接存整帧 `RawArgv::Frame(frame.clone())`——仅多一次原子计数 `+1`，**不分配任何 `Vec`**；只有真正命中 `MONITOR` 或触发慢日志时，才调用 `RawArgv::to_vec()`（`L2254-L2262`）通过 `frame_offsets()` 按需切出参数。超过 16 参数或行内命令才退化为 `RawArgv::Args(Vec<Bytes>)`。

---

### 2.2 `ClientThreadLocals` 与 `ClientScope`：`src/connection/client_loop.rs`

```rust
// src/connection/client_loop.rs:L52-L82
#[derive(Default)]
pub(crate) struct ClientThreadLocals {
    pub(crate) resp3: bool,             // 当前连接是否处于 RESP3 模式
    pub(crate) db: usize,               // 当前 SELECT 的逻辑库编号
    pub(crate) client_id: u64,          // 当前连接唯一 ID（用于 tracking/日志）
    pub(crate) executing_client_id: u64,// 正在执行命令的客户端 ID
    pub(crate) defer_bcast_flush: bool, // 是否延迟刷出广播失效通知
    pub(crate) no_touch: bool,          // CLIENT NO-TOUCH 状态（不更新 LRU/LFU）
    pub(crate) auth_user: String,       // 当前认证 ACL 用户名（Lua 脚本权限检查用）
}

pub(crate) struct ClientScope<F> {
    pub(crate) inner: std::pin::Pin<Box<F>>, // 被包装的连接异步状态机
    pub(crate) locals: ClientThreadLocals,   // 属于该连接的线程局部变量快照
}
```

- **为什么需要它**：Rudis 使用 `monoio` 单线程异步运行时（thread-per-core），同一分片线程上并发跑着成百上千个客户端协程，任何 `.await`（跨分片 RPC、阻塞命令）都会切到另一个客户端。命令执行深处用 `thread_local!` 避免在几十层函数签名中透传上下文；`ClientScope::poll`（`L87-L96`）在每次 `poll` 入口和出口各调一次 `swap_with_thread()`，用极低成本保证了多连接交错执行时 `thread_local!` **绝不串台**。

---

### 2.3 `ConnScratch` 与 `PooledScratch`：`src/connection/client_loop.rs`

```rust
// src/connection/client_loop.rs:L1132-L1140, L1162-L1165
pub(crate) struct ConnScratch {
    pub(crate) buf: BytesMut,                          // 初始 128KB 读缓冲
    pub(crate) out_buf: Vec<u8>,                       // 初始 64KB 写缓冲
    pub(crate) responders: Vec<Arc<BatchResponder>>,   // 每目标分片 1 个可复用跨线程应答器
    pub(crate) remote_batches: Vec<Vec<(usize, u64, Command)>>, // 按分片桶装的 (slot, key_hash, cmd)
    pub(crate) items_pool: Vec<Vec<(usize, u64, Command)>>,     // 回收的批 Vec 池，避免每批重建
    pub(crate) squashed_responses: Vec<CompactResp>,   // 按 Pipeline 顺序存放每条命令的紧凑响应
    pub(crate) commands: Vec<Command>,                 // 单轮解析出的命令队列
}

pub(crate) struct PooledScratch {
    pub(crate) scratch: Option<ConnScratch>, // Option 允许 take() 移出而不破坏 Drop 计数
    pub(crate) bytes: i64,                   // 记录 buf + out_buf 容量，从 used_memory 中扣除
}
```

- **复用与防膨胀设计**：
  - 短连接（如压测/健康检查）频繁建连断连时，直接从线程局部 `CONN_SCRATCH_POOL`（最多缓存 32 份，`L1255`）借用，免去初始化 128KB+64KB 缓冲和创建 `N` 个 `Arc<BatchResponder>` 的开销。
  - 归还时 `recycle_conn_scratch`（`L1225-L1259`）先用 `Arc::strong_count(r) == 1 && r.is_idle()` 确认没有任何在途跨分片批次引用该 `BatchResponder`，再调用 `trim_conn_scratch`（`L1263-L1281`）把曾因大命令膨胀超过 `1MB` / `1024` 项的缓冲缩回初始大小。

---

### 2.4 `SquashCtx`：`src/connection/squash.rs`

```rust
// src/connection/squash.rs:L73-L87
pub(crate) struct SquashCtx<'a> {
    pub(crate) router: &'a Router,                       // 持有本分片 local_db 与全分片发送通道
    pub(crate) responders: &'a [Arc<BatchResponder>],    // 来自 ConnScratch 的分片应答器切片
    pub(crate) remote_batches: &'a mut [Vec<(usize, u64, Command)>], // 远端分片待发送桶
    pub(crate) items_pool: &'a mut Vec<Vec<(usize, u64, Command)>>,  // 批次 Vec 对象池
    pub(crate) responses: &'a mut Vec<CompactResp>,      // 响应槽位数组（下标 0..n 对应原始顺序）
    pub(crate) client_id: u64,
    pub(crate) client_registry: &'a RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    pub(crate) out: &'a mut Vec<u8>,                     // 最终 RESP 字节流输出缓冲
    pub(crate) asking: &'a mut bool,                     // Cluster ASKING 状态
    pub(crate) authenticated: &'a mut bool,
    pub(crate) auth_user: &'a mut String,
    pub(crate) fallbacks: &'a mut u64,                   // 统计退回 execute_command 的命令数（防重复计数）
}
```

---

## 3. 关键热路径逐段精读

### 精读 1：RESP 数组两阶段解析与「防内存钉死」零拷贝策略（`src/resp.rs:L2598-L2688`）

在通过第一遍扫描（`L2534-L2596`）确认完整帧已就绪且记录好 `<= 16` 个参数的 `offsets: [(usize, usize); 16]` 之后，解析器进入最精妙的零拷贝抉择与热命令直出段：

```rust
// src/resp.rs:L2598-L2675（节选核心逻辑）
    if is_small {
        let no_retain = match (num_args, offsets[0].1) {
            (2, 3) => {
                let c = &buf[offsets[0].0..offsets[0].0 + 3];
                c.eq_ignore_ascii_case(b"GET")
                    || c.eq_ignore_ascii_case(b"DEL")
                    || c.eq_ignore_ascii_case(b"TTL")
            }
            (n, 3) if n >= 3 => {
                let c = &buf[offsets[0].0..offsets[0].0 + 3];
                (c.eq_ignore_ascii_case(b"SET")
                    && offsets[2].1 < crate::compact::ZERO_COPY_FROM_BYTES_MIN)
                    || c.eq_ignore_ascii_case(b"DEL")
            }
            // ... 其余只读/短生命周期命令 (INCR/HGET/EXISTS/EXPIRE 等)
            _ => false,
        };
        let frame = if !no_retain && scan_cursor <= DETACH_FRAME_MAX {
            let f = Bytes::copy_from_slice(&buf[..scan_cursor]);
            buf.advance(scan_cursor);
            f
        } else {
            buf.split_to(scan_cursor).freeze()
        };
        if let Some(out) = argv_out {
            **out = Some(RawArgv::Frame(frame.clone()));
        }
        if num_args > 0 {
            let (cmd_start, cmd_len) = offsets[0];
            let cmd_bytes = &frame[cmd_start..cmd_start + cmd_len];
            match cmd_len {
                3 => {
                    if cmd_bytes.eq_ignore_ascii_case(b"GET") && num_args == 2 {
                        let (k_start, k_len) = offsets[1];
                        return Ok(Some(Command::Get(frame.slice(k_start..k_start + k_len))));
                    }
                    if cmd_bytes.eq_ignore_ascii_case(b"SET") && num_args == 3 {
                        let (k_start, k_len) = offsets[1];
                        let (v_start, v_len) = offsets[2];
                        return Ok(Some(Command::Set {
                            key: frame.slice(k_start..k_start + k_len),
                            value: frame.slice(v_start..v_start + v_len),
                            expire_in: None,
                            condition: SetCondition::None,
                            get: false,
                            keepttl: false,
                            past_expired: false,
                        }));
                    }
                    // ...
```

**为什么这样写？**
1. **破解 `BytesMut::split_to().freeze()` 的内存钉死陷阱**：如果无脑对每条命令零拷贝切片，一个 128KB 的读缓冲里哪怕只剩 1 条被数据库长期持有的小 `HSET` key/value，就会通过 `Arc` 把整块 128KB 底层内存一直钉在堆里，且不被 `maxmemory` 统计到。因此 Rudis 分了三种情况：
   - **`no_retain == true`**：如 `GET`/`DEL`/`INCR`，或 value 小于 `ZERO_COPY_FROM_BYTES_MIN`（32KB）的 `SET`（进表后会拷贝进紧凑存储 `CompactStr`，不长期持有 `Bytes`）→ 直接 `buf.split_to().freeze()`，零拷贝且批结束立刻释放引用，下轮 `buf.try_reclaim()` 即可原地复用内存。
   - **中小持久化帧（`!no_retain && scan_cursor <= 64KB`）**：主动 `copy_from_slice` 剥离成独立小块，换取 128KB 读缓冲彻底解绑。
   - **大帧（`> 64KB`）**：拷贝成本反而更高，且帧本身就占了读缓冲绝大部分，保持零拷贝。
2. **绕过 `Vec<Bytes>` 分配与大写转换**：对 `GET`/`SET`/`DEL`/`HGET`/`HSET`/`MGET`/`MSET` 等 20+ 高频命令，直接按 `cmd_len` 分支匹配并从 `frame` 原地 `slice` 出 `Command` 返回，省掉了构造 `Vec<Bytes>`、转大写字符串以及进入 1000 行 `build_command` 大 `match` 的开销。

---

### 精读 2：主循环批量解析、大包精确预分配与内核排空（`src/connection/client_loop.rs:L359-L458`）

```rust
// src/connection/client_loop.rs:L359-L458（节选核心逻辑）
while !buf.is_empty() {
    let len_before = buf.len();
    match crate::resp::parse_command_with_argv(&mut buf) {
        Ok(Some((cmd, argv))) => {
            if parsed_query_over_limit(len_before, buf.len(), qbuf_limit) {
                client_query_limit_reached(client_id, len_before - buf.len());
                qbuf_overflow = true;
                break;
            }
            // ... 记录 big_frame_streak 自适应大帧、push commands & argvs
            if commands.len() >= MAX_DRAIN_BATCH_CMDS { // 1024 条上限
                carry_over = !buf.is_empty();
                break;
            }
        }
        Ok(None) => {
            if partial_query_over_limit(buf.len(), qbuf_limit) {
                client_query_limit_reached(client_id, buf.len());
                qbuf_overflow = true;
                break;
            }
            const MAX_BULK_PRERESERVE: usize = 16 * 1024 * 1024;
            if buf.len() >= 16384
                && let Some(need_total) = crate::resp::incomplete_frame_len(&buf)
                && need_total <= MAX_BULK_PRERESERVE
                && (qbuf_limit == 0 || need_total <= qbuf_limit)
            {
                let target_cap = need_total + MIN_READ_SPARE;
                if target_cap > buf.capacity() {
                    let mut exact = BytesMut::with_capacity(target_cap);
                    exact.extend_from_slice(&buf);
                    buf = exact;
                }
            }
            let batch_full = commands.len() >= MAX_DRAIN_BATCH_CMDS
                || (!commands.is_empty() && batch_in_bytes >= MAX_DRAIN_BATCH_BYTES);
            let drain_n = if batch_full || (buf.is_empty() && !commands.is_empty()) {
                0
            } else {
                transport.read_ready(&mut buf)
            };
            if drain_n > 0 {
                batch_in_bytes += drain_n;
                // ... 更新 qbuf_cap 与网络入站统计
                continue;
            }
            break;
        }
        Err(err) => { /* Protocol error 立即写回并断开；普通解析错误刷新前序命令后写回错误 */ }
    }
}
```

**为什么这样写？**
1. **防 Slowloris OOM + 避免大值反复倍增拷贝**：当客户端上传几 MB 的大 value 时，普通 `BytesMut` 会经历 64K→128K→256K→…→8M 的多次重分配拷贝。这里先要求**已实收到至少 `16384` 字节**（防止恶意客户端只发 `*3\r\n$16000000\r\n` 十几个字节就骗服务端分配 16MB 内存），再通过 `incomplete_frame_len` 算出精确长度，一次性分配 `need_total + MIN_READ_SPARE`。
2. **`read_ready` 非阻塞排空与 P=1 优化**：收到半帧时先尝试同步非阻塞 `recv` 把内核里已到达的剩余字节立刻捞出来，省去一次回到 `monoio` 事件循环的调度开销；但对于最常见的 `P=1`（非 Pipeline，刚解析完 1 条完整命令且 `buf.is_empty()`），客户端一定在等回复，直接跳过 `read_ready` 省掉一次必然返回 `EAGAIN` 的系统调用。
3. **批大小硬封顶（`MAX_DRAIN_BATCH_CMDS = 1024`, `MAX_DRAIN_BATCH_BYTES = 1MB`）**：防止 `--pipe` 批量导入独占分片线程导致其他连接饿死，剩余字节通过 `carry_over = true` 留到下轮循环免 `read` 继续消费。

---

### 精读 3：本地分片直通热路径（`src/connection/squash.rs:L407-L504`）

进入 `execute_commands_squashed_inner` 后，先一次性 `router.local_db.borrow_mut()` 拿到本分片数据库的可变借用（避免每条命令都做一次 `RefCell` 借用检查），然后按目标分片分流：

```rust
// src/connection/squash.rs:L407-L481（节选 GET / SET 快路径）
if let Some((mut target, key_hash)) = target_shard_and_hash_of_cmd(&cmd, router.num_shards)
    && !reshaped
{
    if (router.cluster_enabled
        || !router.slot_owners.borrow().is_empty()
        || crate::cluster::has_active_cluster(router.base_port))
        && let Some(k) = cmd_primary_key(&cmd)
    {
        target = router.target_shard(k);
    }
    stat_run.note(stat_cmd_name(&cmd));
    if target == router.shard_id {
        let slow_t0 = slow_threshold.map(|_| crate::cycleclock::now());
        'local: {
            // ... tracking / aof_image / hydrate_cmd_keys
            if let Command::Get(ref key) = cmd {
                let compact_res =
                    local_db.table.get_compact_with_hash(key.as_ref(), key_hash);
                match compact_res {
                    Ok(Some(resp)) => {
                        responses[idx] = resp;
                        break 'local;
                    }
                    Ok(None) => {
                        let is_tiered = local_db.tier_manager.is_some()
                            && local_db.table.is_tiered(key).is_some();
                        if is_tiered {
                            local_cold_gets.push((idx, key.clone()));
                        } else {
                            responses[idx] = crate::shard::CompactResp::null(is_resp3);
                        }
                        break 'local;
                    }
                    Err(err) => write_resp_err(&mut local_buf, err),
                }
            } else if write_fast_path
                && let Command::Set {
                    ref key, ref value, expire_in,
                    condition: SetCondition::None, get: false, keepttl: false, past_expired: false,
                } = cmd
            {
                has_local_writes = true;
                // ... watched / tracking 通知
                local_db.table.set_with_hash(key.clone(), key_hash, value.clone(), expire_in);
                responses[idx] = crate::shard::CompactResp::OK;
                break 'local;
            }
            // ... INCRBY / EXISTS / HGET / HSET / SADD / ZADD / LPUSH / RPUSH / LRANGE 等
        }
```

**为什么这样写？**
1. **哈希复用（`with_hash`）**：路由阶段 `target_shard_and_hash_of_cmd` 已经算过一次 key 的哈希，直接把 `key_hash` 透传给 `get_compact_with_hash` / `set_with_hash`，避免哈希表查找时二次哈希。
2. **零中间字节缓冲**：`GET` 直接返回 `CompactResp`（内联短串或引用计数 `Bytes`），`SET` 直接放常量 `CompactResp::OK`，无需每条命令先序列化到 `local_buf` 再转成 `Vec<u8>`。
3. **写快路径守门条件 `write_fast_path`（`L377-L379`）**：只有当未开启 AOF、无已连接从库且未开启 Keyspace 通知时才走直通写；只要三者之一打开，自动落入 `execute_local_command`（`L1061`）以保证持久化与复制语义完全一致。
4. **冷数据异步解耦**：如果 `GET` 命中的 key 已被分层存储（Tiering）换出到磁盘，不在这里阻塞 `local_db` 借用，而是记入 `local_cold_gets`，等循环结束 `drop(local_db)` 后统一异步流式读回（`L1560-L1566`）。

---

### 精读 4：跨分片批量派发与零额外分配写回（`src/connection/squash.rs:L1831-L1895`）

```rust
// src/connection/squash.rs:L1831-L1895
pub(crate) async fn flush_remote_batches_for(
    router: &Router,
    responders: &[std::sync::Arc<crate::mailbox::BatchResponder>],
    remote_batches: &mut [Vec<(usize, u64, Command)>],
    targets: crate::shardset::ShardSet,
    items_pool: &mut Vec<Vec<(usize, u64, Command)>>,
    responses: &mut [CompactResp],
    is_resp3: bool,
) {
    let resp_base_ptr = responses.as_mut_ptr();
    let mut pending = crate::shardset::ShardSet::new();
    for target_shard in targets.iter() {
        let items = &mut remote_batches[target_shard];
        if !items.is_empty() {
            let responder = &responders[target_shard];
            responder.prepare(resp_base_ptr, responses.len());
            let next_items = items_pool.pop().unwrap_or_else(|| Vec::with_capacity(64));
            let msg = ShardMessage::Batch {
                db: CURRENT_DB.get(),
                items: std::mem::replace(items, next_items),
                responder: responder.clone(),
                is_resp3,
                client_id: requesting_client_id(),
                no_touch: CLIENT_NO_TOUCH.get(),
                defer_bcast: DEFER_BCAST_FLUSH.get(),
                replicate_as: None,
            };
            if router.senders[target_shard].send(msg).is_ok() {
                pending.insert(target_shard);
            }
        }
    }

    for _spin in 0..crate::mailbox::cross_shard_spin() {
        if pending.is_empty() { break; }
        for target_shard in pending.iter() {
            let responder = &responders[target_shard];
            if let Some(mut recycled_items) = responder.try_take() {
                recycled_items.clear();
                items_pool.push(recycled_items);
                pending.remove(target_shard);
            }
        }
        if pending.is_empty() { break; }
        std::hint::spin_loop();
    }
    while let Some(target_shard) = pending.first() {
        let responder = &responders[target_shard];
        if let Some(mut recycled_items) = responder.wait_take().await {
            recycled_items.clear();
            items_pool.push(recycled_items);
        }
        pending.remove(target_shard);
    }
}
```

**为什么这样写？**
1. **O(活跃分片) 而非 O(总分片数)**：用位图集合 `ShardSet` 只遍历本批真正命中的远端分片，避免 16/32 核机器上每次都空扫所有分片槽。
2. **跨线程直写最终槽位**：每个远端命令携带自己的 Pipeline 下标 `slot`，且不同分片的 `slot` 互不重叠。`BatchResponder` 记住 `responses.as_mut_ptr()`，远端分片执行完后直接把 `CompactResp` 写入 `responses[slot]`，省去了远端新建 `Vec<CompactResp>` 返回、本端再逐项合并的二次拷贝。
3. **本核释放 `Command`（L1875-L1878）**：远端分片执行完并不 drop `items` 里的 `Command`，而是把整只 `Vec` 还回来由发起核 `clear()`，这样 `Bytes` 引用计数减 1 发生在本核，避免跨核缓存行乒乓（cache-line bouncing），同时回收 `Vec` 容量进 `items_pool`。

---

## 4. Rust 语法与惯用法小课堂

本章代码密集使用了 Rust 系统编程最核心的几组惯用法，用大白话拆解如下：

1. **`Bytes` / `BytesMut` 的 `split_to`、`freeze` 与 `try_reclaim`**（`resp.rs:L2648`, `client_loop.rs:L1049`）
   - `BytesMut` 是一块可写字节缓冲，`split_to(n)` 把前 `n` 字节「切下来」变成一个新的 `BytesMut`，原缓冲指针后移 `n` 字节——**零内存拷贝**；接着 `.freeze()` 把它冻结成只读、可原子引用计数共享的 `Bytes`。
   - 风险在于：只要还有任何冻结切片没释放，原 `BytesMut` 就无法回收头部空间。所以当一批命令跑完、所有临时 `Bytes` 都释放后，主循环调用 `buf.try_reclaim(READ_BUFFER_SIZE)`，如果引用计数已归零，直接把读写指针重置回内存块起点，**原地复用**。
2. **编译期断言 `const _: () = assert!(...)`**（`resp.rs:L1983`）
   - 写法看着奇怪，意思是「定义一个匿名常量，在编译阶段求值 `assert!(size_of::<Command>() <= 128)`」。一旦有人不小心往 `Command` 里加了一个大字段导致枚举膨胀，代码**连编译都过不去**，比跑单测更早止损。
3. **栈内联数组 `SmallVec<[Bytes; 1]>`**（`resp.rs:L543-L545`）
   - 元素数量 `<= 1` 时直接存在栈上，零 `malloc`；超过 1 个才自动溢出到堆上变成类似 `Vec` 的结构。非常适合 `DEL`/`EXISTS`/`HSET` 这种「绝大多数时候只有 1 个参数，偶尔有多个」的场景。
4. **`std::mem::take` 与 `std::mem::replace`**（`client_loop.rs:L294, L654`, `squash.rs:L1852`）
   - Rust 的借用检查器不允许你把 `&mut T` 里的所有权直接「搬走」留个空洞。`std::mem::take(&mut out_buf)` 把 `out_buf` 的堆内存所有权零拷贝移出来交给 `write_all`，同时原地塞回一个空 `Vec::new()`（不分配内存）；`std::mem::replace(items, next_items)` 则是把旧批 `Vec` 换出来发给远端分片，原地换上一只从对象池拿来的空 `Vec`。
5. **RAII `Drop` 守卫做自动清理**（`client_loop.rs:L189-L233, L1305-L1368`）
   - Rust 没有 `try/finally`。像 `ClientCleanup`、`PubsubCleanup`、`StopWriter` 这样的局部结构体只要实现了 `Drop`，不管函数是正常 `break`、中途 `return` 还是发生错误，离开作用域时编译器一定保证执行 `drop()`——而且**严格按声明的逆序析构**（例如 `_stop_writer` 先通知写协程优雅退出，再由 `_ps_cleanup` 从 `GLOBAL_CLIENTS` 注销 fd，最后 `reader` 才真正关闭 socket，杜绝了 fd 复用竞态）。
6. **`checked_add` / `checked_mul` 与 `?` 传播**（`resp.rs:L2316, L2483-L2486, L2576-L2581`）
   - 在 Release 模式下，普通整数加法溢出会静默回绕（wrap around），如果恶意客户端发一个接近 `usize::MAX` 的 `$len`，`data_start + arg_len + 2` 回绕成很小的数就会绕过长度校验。用 `checked_add` 返回 `Option`，溢出时立刻返回 `None` 并转为协议错误。
7. **带标签的块 ` 'local: { ... break 'local; }`**（`squash.rs:L420-L1071`）
   - 类似把一段代码包成局部早退块：快路径一旦把结果直接塞进 `responses[idx]`，就 `break 'local` 跳过末尾的 `CompactResp::from_vec(std::mem::take(&mut local_buf))`，同时照常执行块外的慢日志耗时统计。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以严格 Human Reviewer 视角逐行审计这 3 个文件后，以下是亲眼核实的真实 Bug、潜在 panic 点、`unsafe` 安全前提与资源泄漏风险：

### 5.1 真实逻辑 Bug（建议优先修复）

1. **【高危】Pipeline 中 `PUBLISH` 的订阅者计数在 `>= 2` 时算错归零**
   - **位置**：`src/connection/squash.rs:L1139-L1163` 与 `src/connection/squash.rs:L1632-L1644`
   - **现象与根因**：`PUBLISH` 跨分片广播时，把本地计数 `CompactResp::from_integer(local_count as i64)` 和远端分片计数槽位推入 `folded_int_sums`（`L1162`）。但第 4 步汇总时（`L1634-L1638`）：
     ```rust
     for slot in &responses[start..start + len] {
         if slot.as_slice() == b":1\r\n" {
             sum += 1;
         }
     }
     ```
     这段逻辑只适用于 `DEL`/`EXISTS`/`TOUCH`（单 key 要么 `:0\r\n` 要么 `:1\r\n`）。当某个分片上有 **2 个及以上订阅者**时，该槽位内容为 `:2\r\n`、`:5\r\n` 等，不等于 `b":1\r\n"`，会被全部当成 `0` 忽略！结果 pipelined `PUBLISH` 返回的订阅者总数严重错误（例如 3 个本地 + 2 个远端订阅者，最终返回 `:0\r\n`）。

2. **【高危】`MULTI` 事务中（或同批 `MULTI` 之后）发送 `SUBSCRIBE` 会破坏事务语义**
   - **位置**：`src/connection/client_loop.rs:L616-L658`
   - **现象与根因**：`while has_special && let Some(idx) = commands.iter().position(is_mode_switch_cmd)` 在检查 `has_tx`（`L754`）之前执行，且**没有判断 `!in_multi`**：
     - 若客户端先发 `MULTI`，下一包发 `SUBSCRIBE ch` + `EXEC`，`in_multi` 已为 `true`（`has_special = true`），代码直接匹配到 `SUBSCRIBE` 并切入 `run_pubsub_loop`，静默丢弃当前事务状态与 `tx_queue`。
     - 若客户端在同一个 Pipeline 里发 `MULTI`、`SET a 1`、`SUBSCRIBE ch`、`EXEC`，`L617-L630` 会把 `MULTI` 和 `SET a 1` 直接扔进普通 `execute_command`（而非 `execute_tx_step`），完全绕过事务排队！
     - 附带小问题：`L619` 用 `let _ = execute_command(...).await;` 丢弃了 `quit: bool` 返回值，导致 `QUIT` 与 `SUBSCRIBE` 同批发送时不会先断开连接。

3. **【中危】`parse_resp_array` 接受裸 `\n` 头部，但 `RawArgv::frame_offsets` 只认 `\r\n`（且缺少切片边界防卫）**
   - **位置**：`src/resp.rs:L2502, L2550` 对比 `src/resp.rs:L2208-L2232`
   - **现象与根因**：`parse_resp_array` 使用 `find_newline` / `find_newline_at`（支持裸 `\n`），能合法解析 `*2\n$3\nGET\r\n$3\nfoo\r\n` 这类帧并将其原文存入 `RawArgv::Frame`。但 `RawArgv::frame_offsets`（`L2210-L2215`）硬编码只查找 `b"\r\n"`，导致裸 LF 帧在 `MONITOR`/`SLOWLOG`/`full_cmd_name` 中参数全部丢失（返回空 `Vec`）。此外，`L2211` 的 `f[from..]` 和 `L2221` 的 `&f[i + 1..e]` 假设 `from <= f.len()` 且 `e >= i + 1`，若将来被传入未严格 `\r\n` 校验的字节片将直接触发切片越界 panic。

4. **【中危】`*-` 开头的所有非法多批量长度被静默吞掉而非报错**
   - **位置**：`src/resp.rs:L2513-L2517`
   - **现象与根因**：`if line.starts_with(b"-")` 直接 `buf.advance` 并跳过，连 `*-abc\r\n` 或 `*-99999999999999999999999\r\n` 这类畸形协议帧都不会返回 `Protocol error: invalid multibulk length`。

5. **【低危】其他行为/统计与清理细节**
   - **Pub/Sub 断开未清理 `WATCH`**：`src/connection/client_loop.rs:L735` 进入 `run_pubsub_loop` 时 `std::mem::forget(_cleanup)`，而替代它的 `PubsubCleanup::drop`（`L1310-L1337`）漏掉了 `unwatch_keys(self.router.port, self.client_id)`，若客户端先 `WATCH` 再 `SUBSCRIBE` 后断开，watch 记录会残留。
   - **输出限流提前中断时 `tot_cmds` 虚高**：`src/connection/client_loop.rs:L983-L1038` 开启 `hard_limit` 分块执行并在 `out_buf.len() >= hard` 提前 `break` 后，`stats.tot_cmds` 仍加上了整批原始 `cmd_cnt`，包含了 `rest` 中尚未执行的命令。
   - **慢路径本地写漏标 `has_local_writes`**：`src/connection/squash.rs:L1052-L1060` 仅对 `Set`/`Del`/`Unlink`/`IncrBy` 设置了 `has_local_writes = true`，导致开启 AOF 时 `HSET`/`LPUSH`/`ZADD` 等本地写落入 `else` 分支后不会触发 `router.check_auto_tier_after_write()`（`L1538`）。
   - **Memcached 长度加法未用 `checked_add`**：`src/resp.rs:L2127` `let total_len = newline_pos + 2 + bytes_len + 2;` 依赖 `proto-max-bulk-len` 远小于 `usize::MAX`，不如 `parse_resp_array:L2576` 防御严密。

---

### 5.2 `unsafe` 前提与 Cancellation Safety（取消安全性）审计

1. **【高危架构前提】跨线程裸指针写回 `responses.as_mut_ptr()` 不具备 Cancellation Safety**
   - **位置**：`src/connection/squash.rs:L1842-L1894`
   - **审计结论**：`flush_remote_batches_for` 把连接栈上 `squashed_responses: Vec<CompactResp>` 的裸指针传给远端分片的 `BatchResponder`，再 `.await` 等待远端写完。**当前安全完全依赖于：`execute_commands_squashed` 外层没有任何 `timeout` / `select!` 会中途 drop 该 Future**。一旦未来有人给命令执行加超时取消，Future 被 drop 会立即释放 `squashed_responses` 的堆内存，远端分片随后写入将触发**跨线程 Use-After-Free**。此外，若 `router.senders[target_shard].send(msg)`（`L1860`）失败，`responder.prepare` 设置的状态不会被复位。
2. **`libc::shutdown(entry.raw_fd, libc::SHUT_RDWR)`**（`src/connection/client_loop.rs:L2300`）
   - **审计结论**：安全前提成立。调用前持有 `GLOBAL_CLIENTS` 读锁，且 `PubsubCleanup` 声明在 `reader` 之后（`L1347-L1356`），保证先从全局表注销、后关闭 socket，不会误杀被操作系统复用的新 fd。
3. **`libc::strtod`**（`src/resp.rs:L4357`）
   - **审计结论**：安全前提成立。输入经 `CString::new(s)` 保证以 NUL 结尾且生命周期覆盖整个 `unsafe` 块，`end` 指针先判空再解引用。

---

### 5.3 潜在 Panic 与维护陷阱

- **整函数禁用 `await_holding_refcell_ref` Lint**（`src/connection/squash.rs:L117`）：`execute_commands_squashed_inner` 长达近 1600 行，为了在同步命令间少借用几次 `RefCell`，用 `#[allow(clippy::await_holding_refcell_ref)]` 关闭了整个函数的编译器警告，全靠人工在 `L391, L1180, L1408, L1485, L1534` 手动 `drop(local_db)`。后续维护只要在任意分支漏写一次 `drop(local_db)` 就引入 `.await`，运行时一旦并发重入同分片立刻 **panic（`already mutably borrowed`）**。
- **依赖前置不变量的 `.unwrap()` / `.expect()`**（当前均安全，但重构时需小心破坏前置条件）：
  - `src/resp.rs:L2956`：`find_newline(buf).unwrap()`（依赖 Pass 1 校验通过）。
  - `src/resp.rs:L4089`：`args.last().unwrap()`（依赖 `L4088` 的 `arity_min(&args, 3, ...)?`）。
  - `src/connection/client_loop.rs:L957`：`commands.pop().unwrap()`（依赖 `L956` 的 `commands.len() == 1`）。
  - `src/connection/client_loop.rs:L1178, L1185`：`self.scratch.take().expect(...)`（依赖 `PooledScratch` 内部状态机）。

---

## 6. 验证入口

在仓库根目录运行以下命令，验证 RESP 解析器、Fuzz 边界、客户端连接循环、Pub/Sub 与跨分片 Pipeline 合并逻辑：

```bash
# 1. RESP 解析器单元测试（含热路径、大帧分离、协议错误、边界长度）
cargo test --lib resp::tests

# 2. 解析器模糊与畸形输入测试（截断、超大长度、非法 CRLF、行内引号）
cargo test --test test_fuzz_parsers

# 3. 连接层与 Pipeline / Squashing 单元测试
cargo test --lib connection::

# 4. 跨线程 / 多分片 Pipeline 与事务集成测试
cargo test --test test_cross_thread

# 5. 端到端命令与 Pub/Sub 连接循环测试
cargo test --test e2e_commands
cargo test --test e2e_pubsub
```
