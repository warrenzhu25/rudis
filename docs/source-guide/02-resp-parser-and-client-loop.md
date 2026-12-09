# 第 2 章：RESP 协议解析、客户端连接循环与 Pipeline 合并（Squashing）

> **本章回答的问题**
>
> 1. 一段 TCP 字节流怎样被解析成 `Command`，又怎样避免复制数据？
> 2. 连接主循环如何批量读取、解析、执行和回包？
> 3. pipeline 里的多条命令怎样按目标 Shard 合并成批量消息（squashing）？
> 4. 命令的 key 在本核和在其他核时，执行路径有什么不同？
>
> **配套阅读**：建议先读[博客第 1 篇](../blog/zh-CN/01-thread-per-core-and-io-uring.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/resp.rs`（约 4,500 行）：强类型 `Command` 枚举定义、RESP 数组 / 行内命令 / Memcached 文本协议解析、防内存钉死零拷贝切片与高频热命令直出
> - `src/connection/client_loop.rs`（约 2,430 行）：协程级线程局部状态隔离（`ClientScope`）、主连接事件循环、可复用缓冲池（`ConnScratch`）、背压与 Pub/Sub 独立循环
> - `src/connection/squash.rs`（约 1,930 行）：Pipeline 按分片合并执行引擎（Squashing）、本地分片直通快路径、跨分片多键命令折叠与零额外分配批量写回

---

## 一、文件职责与完整流程

第 1 章讲到，新连接被某个 Shard 接下。从这一刻起，请求进入**前端热路径**，本章回答三个问题：

- 收到的字节怎样变成一条条 `Command`，而且尽量不复制数据；
- 一个核上同时跑着成百上千条连接，它们的状态怎样互不干扰；
- 客户端一次发来几十条 pipeline 命令时，怎样把发往其他核的请求合并，做到“每个目标核只发一条消息”（squashing）。

三个问题分别对应下面三个文件。

### 1. `src/resp.rs`：把字节解析成命令

`src/resp.rs` 是协议入口，把字节流解析成 `Command` 枚举。按处理顺序有四个要点。

1. **`Command` 的大小被严格限制。** 所有命令都解析成同一个 `Command` 枚举。Rust 枚举的大小由最大的那个变体决定，所以不常用、字段又大的命令把字段装进 `Box` 放到堆上；再用一条编译期断言保证 `Command` 不超过 128 字节（两个缓存行）。这样它在队列和跨核邮箱里按值传递时很便宜。
   - `DEL`、`HSET`、`ZADD` 这类“通常只带一个参数”的命令，参数列表用 `SmallVec<[T; 1]>`：只有一个参数时不分配堆内存。
   - `MONITOR` 和 `SLOWLOG` 需要原始参数。对参数不超过 16 个的命令，解析器只保存整帧的引用（`RawArgv::Frame(Bytes)`），真正需要时才切分。
2. **先分流，再分两遍扫描。** 入口函数 `parse_command_with_argv` 看缓冲区的第一个字节：是 `*` 就按 RESP 数组解析（`parse_resp_array`），否则按 Memcached 命令或 Redis 行内命令处理。
   RESP 数组分两遍扫描。第一遍只读不改：检查参数个数和长度有没有超过上限（`proto-max-bulk-len`）、每段是否以 `\r\n` 结尾，并把前 16 个参数的位置记在栈上的数组里。数据还没收全时直接返回 `Ok(None)`，等下一次读到更多字节再来。
3. **什么时候零拷贝，什么时候故意复制。** 读缓冲区是一块 128 KB 的内存。如果从中零拷贝切出一小段存进数据库，这一小段会通过引用计数把整块 128 KB 一直占着，无法回收。所以解析器把命令分成三类：
   - 只读、或者写入时本来就会复制的短命令（`GET`、`DEL`、`INCR`、小值 `SET` 等）：零拷贝切出。一批命令执行完，引用计数归零，读缓冲可以原地复用。
   - 可能长期留在数据库里的中小命令（整帧不超过 64 KB）：复制成独立的小块，马上释放大缓冲。
   - 超过 64 KB 的大命令：本身就占了缓冲的大部分，继续零拷贝。
4. **高频命令走捷径。** `GET`、`SET`、`DEL`、`HGET`、`HSET`、`MGET`、`MSET` 等 20 多个常用命令，按命令名的长度直接分支匹配，当场构造 `Command`，不经过通用路径（构造 `Vec<Bytes>`、转大写、进入上千行的 `build_command`）。另外，`incomplete_frame_len` 能在只收到半个大包时算出整包长度，供连接循环一次性扩容。

### 2. `src/connection/client_loop.rs`：一条连接的事件循环

`src/connection/client_loop.rs` 负责一条连接（TCP、TLS 或 Unix Socket）从建立到断开的全过程。一轮循环分五步。

1. **用 `ClientScope` 隔离每条连接的状态。** 同一个核上挂着很多连接协程，每次 `.await` 都可能切换到别的连接。当前连接的 `resp3`、`db`、`client_id`、`auth_user` 等状态存在 `thread_local!` 里，免得在几十层函数之间层层传参。为了不串台，每条连接最外层包了一个 `ClientScope`：轮询（poll）这条连接前，把它的状态换进线程局部变量；轮询结束再换出来。
2. **复用缓冲区。** 新连接从本核的缓冲池（最多 32 套）借一套 `ConnScratch`，里面有 128 KB 读缓冲、64 KB 写缓冲、每个目标核一个的应答器 `BatchResponder`，以及命令和响应容器。频繁建连、断连的短连接因此不用反复初始化内存。连接断开时，析构函数清理注册表和订阅关系；如果缓冲曾因大包变大，先缩回初始大小再还回池里。
3. **一次解析一批命令。** 收到数据后，循环反复调用解析器，把缓冲里已经完整的命令全部取出放进 `commands` 队列。每批最多 1,024 条或 1 MB，避免一个大批量导入饿死同核的其他连接。
   - 遇到半个大包、且已经收到至少 16 KB 时，用 `incomplete_frame_len` 一次扩容到位，避免一次次翻倍复制。设 16 KB 的门槛，是为了防止恶意客户端只发十几个字节就骗服务端分配大块内存（Slowloris 攻击）。
   - 之后用非阻塞的 `read_ready` 把内核里已经到达的数据也读出来。例外是最常见的非 pipeline 场景：刚解析完一条命令、缓冲已经空了，这时再读必然返回 `EAGAIN`，就直接跳过。
4. **按命令类型分流执行。**
   - `SUBSCRIBE`、`PSYNC` 等会改变连接模式的命令：进入独立的 `run_pubsub_loop` 或复制循环，不再回到主循环。
   - 含 `MULTI`/`EXEC`/`WATCH`：走事务路径。
   - 处于 `MONITOR`、客户端缓存追踪、OOM 或阻塞状态：逐条执行。
   - 只有 1 条普通命令：直接调用 `execute_command`。
   - 2 条及以上普通命令：交给 `execute_commands_squashed` 合并执行（见下一节）。
5. **写回之前的检查。** 先把待发的客户端缓存失效通知追加到输出缓冲 `out_buf`，再检查输出缓冲是否超过上限（超过硬上限直接断开，保护内存）。如果这批命令里有写操作、且 AOF 配置要求先落盘再回复，就等 `aof_reply_barrier` 完成。最后一次性把整批响应写回 socket，并用 `buf.try_reclaim` 回收读缓冲头部已用掉的空间。

### 3. `src/connection/squash.rs`：pipeline 合并执行

`src/connection/squash.rs` 把一批 pipeline 命令按 key 所在的核分组，每组合并成一条消息发出。分四步。

1. **先检查能不能批量执行。** 进入 `execute_commands_squashed` 后，先检查 ACL 权限、集群槽是否正在迁移、是否为只读从库、是否开了 keyspace 通知。有任何一项不适合批处理，就整批退回逐条执行。检查通过后，只借用一次本核数据库 `local_db`，不必每条命令都做一次 `RefCell` 借用检查。
2. **本核的命令当场执行。** 对每条命令先算一次 key 的哈希，确定归属的核。属于本核的直接执行，并复用刚算好的哈希：
   - `GET` 的结果直接放进响应数组的对应位置 `responses[idx]`；
   - 在没有 AOF、没有从库、没有 keyspace 通知时，`SET` 直接写入，响应填常量 `OK`。

   如果 `GET` 的 key 已被换出到 NVMe，不会在借用 `local_db` 的同时做异步读盘，而是先记进 `local_cold_gets`，等这一轮循环结束、借用释放后再统一读回。
3. **其他核的命令放进对应的桶。** 属于其他核的命令，先查热点 key 缓存；没命中，就带上它在 pipeline 里的序号 `idx` 和哈希，放进目标核的桶 `remote_batches[target]`，并在位图 `ShardSet` 里标记这个核。`MGET`、`MSET`、`DEL`、`EXISTS`、`TOUCH` 等多 key 命令会把 key 拆开，分别放进各自所属核的桶，执行完再拼回一条响应。
4. **每个目标核只发一条消息。** `flush_remote_batches_for` 只遍历位图里有命令的核，每个核发一条 `ShardMessage::Batch`，附带一个复用的 `BatchResponder`，其中记着本核 `responses` 数组的地址。
   - 不同核负责的序号互不重叠，所以远端核执行完可以直接把结果写进 `responses[idx]`，不需要再传回来。
   - 远端核还会把用完的命令容器原样还回本核，由本核释放。这样容器可以回到本核的复用池 `items_pool`，`Bytes` 的引用计数也在本核递减，避免缓存行在核之间来回搬。
   - 本核先短暂自旋等结果，没好就异步挂起。全部收齐后，按原来的顺序把 `responses` 写进 `out_buf`。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/resp.rs:L440-L1987` | `Command` | 统一命令中间表示枚举，编译期强制约束 `<= 128` 字节 |
| `src/resp.rs:L2207-L2269` | `RawArgv` | 面向 `MONITOR`/`SLOWLOG` 的零拷贝延迟切分原始参数 |
| `src/resp.rs:L2273-L2279` | `parse_command_with_argv` | 协议解析总入口（分流 RESP 数组、Memcached 与行内命令） |
| `src/resp.rs:L2503-L2984` | `parse_resp_array` | RESP 两阶段扫描、防内存钉死零拷贝抉择与高频热命令直出 |
| `src/connection/client_loop.rs:L53-L97` | `ClientScope` / `ClientThreadLocals` | 协程 `poll` 前后自动交换线程局部变量，防多连接状态串台 |
| `src/connection/client_loop.rs:L122-L1149` | `handle_client_loop` | 主连接循环：缓冲借用、批量解析、大包预分配、分流执行与限流写回 |
| `src/connection/client_loop.rs:L1151-L1278` | `ConnScratch` / `recycle_conn_scratch` | 连接级读写缓冲与 `BatchResponder` 线程局部池化及防膨胀缩容 |
| `src/connection/squash.rs:L90-L112` | `execute_commands_squashed` | Pipeline 按分片合并引擎：本地直通、冷读解耦与多键折叠 |
| `src/connection/squash.rs:L1839-L1903` | `flush_remote_batches_for` | 按活跃分片位图每核单次发批、跨线程直写响应槽与本核回收容器 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`Command` 的 128 字节缓存行约束与 `SmallVec` / `RawArgv` 设计

**源码位置**：`src/resp.rs:L435-L440, L512-L548, L1983, L2200-L2204`（节选）

```rust
#[derive(Debug, PartialEq, Clone)]
pub enum Command {
    // Bytes 是自带原子引用计数的只读字节切片（32 字节胖指针）：
    // 克隆或切片只做计数 +1，不拷贝底层内存，适合在解析器与跨核邮箱间零拷贝传递。
    Get(Bytes),
    Set {
        key: Bytes,
        value: Bytes,
        expire_in: Option<Duration>,
        // SetCondition 里的稀有大分支（如 Ifeq/Ifne）内部用 Box<Bytes> 堆装箱，
        // 避免撑大整个 Command 枚举的栈上尺寸。
        condition: SetCondition,
        get: bool,
        keepttl: bool,
        past_expired: bool,
    },
    Mget(Vec<Bytes>),
    Mset(Vec<(Bytes, Bytes)>),
    // SmallVec<[Bytes; 1]> 是「栈内联小数组」：
    // 参数数量 <= 1 时直接存在栈上，零 malloc；超过 1 个才自动溢出到堆上。
    // 99% 的单键 DEL/UNLINK/EXISTS/HSET 因此完全免除堆分配。
    Del(SmallVec<[Bytes; 1]>),
    Unlink(SmallVec<[Bytes; 1]>),
    Exists(SmallVec<[Bytes; 1]>),
    IncrBy(Bytes, i64, IncrName),
    Hset {
        key: Bytes,
        fields: SmallVec<[(Bytes, Bytes); 1]>,
    },
    // ... 其余 200+ 变体，冷门重型变体（FT.*/XCLAIM/VADD 等）同样将大字段 Box 化 ...
}

// `const _: () = assert!(...)` 是 Rust 的编译期断言惯用法（定义匿名常量并在编译期求值）：
// Rust 枚举大小由最大变体决定，如果有人不小心往某个冷门变体里加了大字段，
// 导致连最轻量的 GET 搬运都要超过 2 个 CPU 缓存行（128 字节），这里会让编译直接失败止损。
const _: () = assert!(std::mem::size_of::<Command>() <= 128);

// MONITOR / SLOWLOG 需要的原始参数表示：
// <= 16 个参数的 RESP 帧只存整帧引用 RawArgv::Frame(Bytes)（不分配 Vec），
// 只有真正命中慢日志或 MONITOR 时才按需从帧里切出 Vec<Bytes>。
#[derive(Debug, Clone)]
pub enum RawArgv {
    Frame(Bytes),
    Args(Vec<Bytes>),
}
```

### 片段 2：RESP 两阶段解析、「防内存钉死」零拷贝与热命令直出

**源码位置**：`src/resp.rs:L2597-L2678`

```rust
    // 进入此处前，Pass 1 已只读扫完完整帧，并把 <= 16 个参数的 (起始偏移, 长度) 存入栈数组 offsets。
    // Pass 1 中所有长度计算均使用 checked_add/checked_mul（防 Release 模式整数溢出回绕攻击）。
    if is_small {
        // 判断该命令是否「不会长期持有切片引用」：
        // 只读命令（GET/TTL 等）、删键命令（DEL），以及 value 小于 32KB 的 SET（进表后会拷贝进紧凑存储），
        // 都在本批执行完后立刻释放 Bytes，可以放心直接零拷贝切分读缓冲。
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
            // ... 其余短生命周期热命令 ...
            _ => false,
        };

        // 核心防内存钉死策略：
        // - 如果命令可能被数据库长期持有，且帧 <= 64KB（DETACH_FRAME_MAX），主动拷贝成独立小块，
        //   防止一个小 value 通过引用计数把整块 128KB 读缓冲永远钉死在堆上；
        // - 否则用 split_to(scan_cursor).freeze() 零拷贝切出只读 Bytes，批结束后原地 try_reclaim 复用。
        let frame = if !no_retain && scan_cursor <= DETACH_FRAME_MAX {
            let f = Bytes::copy_from_slice(&buf[..scan_cursor]);
            buf.advance(scan_cursor);
            f
        } else {
            buf.split_to(scan_cursor).freeze()
        };

        if let Some(out) = argv_out {
            // 仅增加一次原子引用计数，不分配 Vec。
            **out = Some(RawArgv::Frame(frame.clone()));
        }

        // 热命令直出：直接按命令字节长度匹配，绕过构造 Vec<Bytes>、转大写和 1000 行通用分发。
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
                }
                // ... 其余 20+ 高频热命令 ...
                _ => {}
            }
        }
    }
```

### 片段 3：`ClientScope` 线程局部隔离与主循环批量解析、大包精确预分配

**源码位置**：`src/connection/client_loop.rs:L79-L94` & `src/connection/client_loop.rs:L359-L436`

```rust
// --- 协程级线程局部状态隔离 ---
pub(crate) struct ClientScope<F> {
    // Pin<Box<F>> 把连接异步状态机固定到堆上，使 ClientScope 自身满足 Unpin，
    // 在 poll 里可以直接 `&mut *self` 拿可变引用，无需手写 unsafe 的 pin 投影。
    pub(crate) inner: std::pin::Pin<Box<F>>,
    pub(crate) locals: ClientThreadLocals,
}

impl<F: std::future::Future> std::future::Future for ClientScope<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let this = &mut *self;
        // 每次恢复执行该连接前，把它的 RESP3 / DB / ClientID / ACL 用户名换入 thread_local!；
        // 离开 poll 时立刻换回原值，保证同核并发的数百条连接绝不串台。
        this.locals.swap_with_thread();
        let res = this.inner.as_mut().poll(cx);
        this.locals.swap_with_thread();
        res
    }
}

// --- 主循环批量解析 + 防 Slowloris 大包精确扩容 + 内核非阻塞排空 ---
while !buf.is_empty() {
    let len_before = buf.len();
    match crate::resp::parse_command_with_argv(&mut buf) {
        Ok(Some((cmd, argv))) => {
            if parsed_query_over_limit(len_before, buf.len(), qbuf_limit) {
                client_query_limit_reached(client_id, len_before - buf.len());
                qbuf_overflow = true;
                break;
            }
            // ... 存入 commands / argvs，并更新自适应大帧计数 ...
            // 单批最多解析 1024 条，避免 --pipe 大导入长时间独占当前分片线程；
            // 没消费完的字节设 carry_over = true，下轮循环免 read 继续解析。
            if commands.len() >= MAX_DRAIN_BATCH_CMDS {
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
            // 防 Slowloris OOM + 避免大值反复倍增拷贝：
            // 只有实收字节 >= 16KB 才信任帧头声明的总长度（防止攻击者发十几个字节骗取 16MB 内存），
            // 满足后一次性分配精确容量，省掉 64K→128K→256K→… 多次重分配拷贝。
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
            // 非阻塞排空内核缓冲：如果是 P=1（刚解完一条完整命令且 buf 已空），客户端在等回复，
            // 直接跳过 read_ready 省去一次必然返回 EAGAIN 的系统调用。
            let drain_n = if batch_full || (buf.is_empty() && !commands.is_empty()) {
                0
            } else {
                transport.read_ready(&mut buf)
            };
            if drain_n > 0 {
                batch_in_bytes += drain_n;
                continue;
            }
            break;
        }
        Err(err) => { /* 协议错误直接写回并断开；普通参数错误刷新前序命令后返回错误 */ }
    }
}
```

### 片段 4：Pipeline 本地分片直通热路径与冷数据异步解耦

**源码位置**：`src/connection/squash.rs:L408-L480`

```rust
// 路由阶段顺手算出 (目标分片, key_hash)，后面查表/写表直接复用该哈希，避免二次哈希计算。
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
        // `'local: { ... break 'local; }` 是 Rust 的带标签早退块：
        // 快路径直接把结果塞进 responses[idx] 后跳出，省掉把结果先序列化到 local_buf 再转 Vec 的开销，
        // 同时仍会统一执行块外的慢日志耗时记录。
        'local: {
            if let Command::Get(ref key) = cmd {
                let compact_res =
                    local_db.table.get_compact_with_hash(key.as_ref(), key_hash);
                match compact_res {
                    Ok(Some(resp)) => {
                        responses[idx] = resp;
                        break 'local;
                    }
                    Ok(None) => {
                        // 如果 Key 已被分层存储换出到磁盘，绝不在持有 RefCell 可变借用时 .await 读盘，
                        // 而是先登记到 local_cold_gets，等循环结束 drop(local_db) 后统一异步回捞。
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
                // write_fast_path 仅在「未开 AOF、无已连接从库、未开 Keyspace 通知」时为 true；
                // 任一开启则自动回落到完整 execute_local_command，保证持久化与复制语义一致。
                && let Command::Set {
                    ref key, ref value, expire_in,
                    condition: SetCondition::None, get: false, keepttl: false, past_expired: false,
                } = cmd
            {
                has_local_writes = true;
                local_db.table.set_with_hash(key.clone(), key_hash, value.clone(), expire_in);
                responses[idx] = crate::shard::CompactResp::OK;
                break 'local;
            }
            // ... INCRBY / EXISTS / HGET / HSET / SADD / ZADD / LPUSH / LRANGE 等热路径 ...
        }
    }
}
```

### 片段 5：跨分片批量派发、零分配直写回槽与本核容器回收

**源码位置**：`src/connection/squash.rs:L1814-L1901`

```rust
pub(crate) async fn flush_remote_batches_for(
    router: &Router,
    responders: &[std::sync::Arc<crate::mailbox::BatchResponder>],
    remote_batches: &mut [Vec<(usize, u64, Command)>],
    targets: crate::shardset::ShardSet,
    items_pool: &mut Vec<Vec<(usize, u64, Command)>>,
    responses: &mut [CompactResp],
    is_resp3: bool,
) {
    // 取出本核响应槽位数组的裸指针：每个远端分片只写自己负责的互不重叠下标 slot，
    // 避免远端再新建 Vec<CompactResp> 返回后本核二次搬运。
    // 注意：该裸指针安全性依赖外层绝不中途取消（drop）此 Future。
    let resp_base_ptr = responses.as_mut_ptr();
    let mut pending = crate::shardset::ShardSet::new();

    // ShardSet 是位图集合，只遍历本批真正命中的远端分片（O(活跃分片) 而非 O(总核数)）。
    for target_shard in targets.iter() {
        let items = &mut remote_batches[target_shard];
        if !items.is_empty() {
            let responder = &responders[target_shard];
            responder.prepare(resp_base_ptr, responses.len());
            // 从对象池借一只空 Vec 换入 remote_batches[target_shard]：
            // std::mem::replace 可以在不产生空洞的前提下，零拷贝把原 Vec 所有权移进跨核消息。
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

    // 先短暂自旋等待远端分片完成（跨核微秒级延迟下避免异步唤醒切换开销）。
    for _spin in 0..crate::mailbox::cross_shard_spin() {
        if pending.is_empty() { break; }
        for target_shard in pending.iter() {
            let responder = &responders[target_shard];
            if let Some(mut recycled_items) = responder.try_take() {
                // 远端不 drop Command，而是把整个 Vec 还给发起核 clear()：
                // 这样 Bytes 的引用计数递减发生在本核，避免跨核缓存行乒乓，同时复用 Vec 容量。
                recycled_items.clear();
                items_pool.push(recycled_items);
                pending.remove(target_shard);
            }
        }
        if pending.is_empty() { break; }
        std::hint::spin_loop();
    }

    // 自旋未等到的分片转入异步挂起等待，绝不长时间空转浪费 CPU。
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

---

## 三、动手验证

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

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **高危待修** | `src/connection/squash.rs:L1139-L1163, L1632-L1644` | Pipeline 中 `PUBLISH` 汇总复用 `folded_int_sums`，但汇总循环只统计 `== b":1\r\n"`，单分片订阅者 `>= 2` 时会被当成 `0` 忽略 |
| **高危待修** | `src/connection/client_loop.rs:L616-L658` | `is_mode_switch_cmd` 检查早于 `has_tx` 且未判 `!in_multi`，`MULTI` 内或同批含 `SUBSCRIBE` 会绕过事务排队并丢弃事务态；且 `L619` 丢弃了 `quit` 返回值 |
| **高危架构前提** | `src/connection/squash.rs:L1842-L1894` | `flush_remote_batches_for` 跨线程传递 `responses.as_mut_ptr()` 不具备取消安全性（外层若加 `timeout`/`select!` 会触发 UAF）；发送失败时 `responder.prepare` 未复位 |
| **中危待修** | `src/resp.rs:L2502, L2550` / `L2208-L2232` | `parse_resp_array` 接受裸 `\n`，但 `RawArgv::frame_offsets` 只找 `\r\n` 且缺边界保护，导致裸 LF 帧在 `MONITOR`/`SLOWLOG` 中丢参数 |
| **中危待修** | `src/resp.rs:L2513-L2517` | `*-` 开头的所有非法多批量长度（如 `*-abc\r\n`）被静默跳过，未返回 `Protocol error` |
| **低危待修** | `src/connection/client_loop.rs:L735, L983-L1038` / `squash.rs:L1052` | Pub/Sub 退出漏调 `unwatch_keys`；输出硬限提前中断时 `tot_cmds` 虚高；慢路径本地写漏标 `has_local_writes` |
| **维护陷阱** | `src/connection/squash.rs:L117` | `execute_commands_squashed_inner` 整函数禁用 `await_holding_refcell_ref` 警告，全靠人工 `drop(local_db)`，漏写会在并发重入时触发借用 panic |
