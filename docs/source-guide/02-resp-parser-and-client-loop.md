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

当新连接经第 1 章的监听循环交给某个 Shard 核后，请求便进入 Rudis 的**前端热路径**：字节流如何零拷贝拆成强类型命令、单线程上成百上千条并发连接如何互不串台地跑事件循环，以及客户端一口气发来几十上百条 Pipeline 命令时，如何通过 **Squashing（按分片批量合并）** 把跨核通信次数压到「每个目标分片仅一次投递」。

### 1. `src/resp.rs` 做了什么？

`src/resp.rs` 是整个服务端的协议入口与命令中间表示层，按从字节流到强类型指令的过程分为四个核心环节：

1. **严格控制体积的 `Command` 枚举与零拷贝原始参数**：所有 Redis / Valkey 及扩展命令都会被解析为统一的 `Command` 枚举。Rust 的枚举体积由最大变体决定，因此 Rudis 把冷门重型命令的大字段全部装箱（`Box`）放到堆上，并用编译期断言把整个 `Command` 死死压在 **128 字节（2 个 CPU 缓存行）以内**，让它在队列与跨核邮箱里按值搬运时保持极低开销；`DEL`、`HSET`、`ZADD` 等常见单参数命令列表则用栈内联数组 `SmallVec<[T; 1]>`，单参数场景零堆分配。为了支持 `MONITOR` 和 `SLOWLOG` 回放原始参数，解析器对参数不超过 16 个的标准帧只保留一份整帧引用 `RawArgv::Frame(Bytes)`，延迟到真正命中监控或慢日志时才按需切分。
2. **协议分流与两阶段扫描校验**：入口函数 `parse_command_with_argv` 偷看缓冲区首字节：若以 `*` 开头走标准 RESP 数组解析 `parse_resp_array`，否则自动识别 Memcached 存储命令或 Redis 行内（Inline）文本命令。RESP 数组解析采用**两阶段扫描**——第一遍只读指针向前扫，不修改缓冲区：用防溢出的 `checked_add` 校验参数个数、`proto-max-bulk-len` 长度上限与 `\r\n` 边界，同时把前 16 个参数的 `(起始偏移, 长度)` 记在栈上定长数组里；只要发现字节不够就立刻返回「未完整（`Ok(None)`）」，等待下次读盘。
3. **「防内存钉死」的零拷贝抉择**：确认整帧完整后，解析器并不是无脑做零拷贝切片。因为底层读缓冲区是一块 128 KB 的共享内存，如果某条小命令被长期存入数据库，零拷贝切片就会通过引用计数把整块 128 KB 缓冲一直钉在堆里无法回收。因此 Rudis 把命令分成三档：纯只读或进表即拷贝的短命令（如 `GET`、`DEL`、`INCR` 和小值 `SET`）直接零拷贝切出，整批跑完引用归零就能原地复用读缓冲；可能长期驻留的中小帧（不超过 64 KB）主动拷贝剥离成独立小块，立刻释放大缓冲；超过 64 KB 的大帧本身已占满大头，继续走零拷贝。
4. **高频热命令直出与大包长度预估**：对 `GET`、`SET`、`DEL`、`HGET`、`HSET`、`MGET`、`MSET` 等 20 多个高频命令，解析器按命令字节长度直接分支匹配并原地切出 `Command`，完全绕过构造 `Vec<Bytes>`、转大写字符串和进入上千行通用命令分发函数 `build_command` 的开销。此外还提供 `incomplete_frame_len`，在半包到达时帮连接循环提前算出大帧总长度。

### 2. `src/connection/client_loop.rs` 做了什么？

`src/connection/client_loop.rs` 驱动每一条客户端连接（TCP、TLS 或 Unix Socket）的完整生命周期，按单轮事件循环的顺序分为五个阶段：

1. **协程级线程局部隔离（`ClientScope`）**：在 `monoio` 单线程异步运行时里，同一核上同时挂着成百上千条连接协程，每次 `.await` 都可能切去服务别的连接。为了不用在几十层函数签名里来回传 `resp3`、`db`、`client_id`、`auth_user` 等上下文，Rudis 用 `thread_local!` 存当前连接状态，并在连接最外层包了一层 `ClientScope` Future——每次事件循环 `poll` 该连接前把它的私有快照换入线程局部变量，退出 `poll` 时再换回，彻底杜绝多连接交错执行时的状态串台。
2. **连接级缓冲池复用与自适应读缓冲**：新连接建立时，从本核线程局部池（最多缓存 32 份）借出一套 `ConnScratch`，里面已经预备好 128 KB 读缓冲、64 KB 写缓冲、每个目标分片一个的跨线程应答器 `BatchResponder` 以及命令与响应容器，让频繁建连断连的短连接免去反复初始化内存的开销。连接断开时由 RAII 守卫在析构阶段自动清理注册表与订阅关系，并检查所有跨分片应答器已空闲后，把曾因大包膨胀过的缓冲缩容回初始大小再归还池中。
3. **批量解析、大包精确预分配与非阻塞排空**：收到网络字节后，主循环反复调用 RESP 解析器，把缓冲里已经就绪的命令一次性全部拆进 `commands` 队列（单批上限 1,024 条或 1 MB，防止大导入任务饿死同核其他连接）。遇到半包时：若已实收至少 16 KB（防恶意客户端只发十几个字节就骗服务端分配大内存的 Slowloris 攻击），会调用 `incomplete_frame_len` 一次性精确扩容，避免多次倍增拷贝；随后尝试非阻塞 `read_ready` 直接捞出内核里已到达的剩余字节，只有刚解完单条命令且缓冲已空（最常见的非 Pipeline `P=1` 场景）才直接跳过，省去一次必然返回 `EAGAIN` 的系统调用。
4. **模式切换与执行分流**：整批命令解析完后按类型分流：遇到 `SUBSCRIBE`、`PSYNC` 等切换协议态的命令，切入独立的 `run_pubsub_loop` 或复制流循环（不再返回主循环）；包含 `MULTI`/`EXEC`/`WATCH` 时走事务合并或逐条事务步进；处于 `MONITOR`、客户端缓存追踪、OOM 或阻塞态时退回逐条执行；如果只有 1 条普通命令，直接调用 `execute_command` 省去批处理开销；一旦是 2 条及以上普通 Pipeline 命令，则交由 `execute_commands_squashed` 批量合并执行。
5. **限流背压、持久化屏障与批量写回**：整批执行完后，把等待中的客户端缓存失效通知追加到输出缓冲 `out_buf`，检查普通客户端输出缓冲软硬上限（超硬限直接断开保护内存）。若本批包含写命令且开启了需要等落盘的 AOF 策略，先异步等待 `aof_reply_barrier` 落盘完成，最后一次性把整批响应刷回内核 socket，并尝试调用 `buf.try_reclaim` 原地回收读缓冲头部空间。

### 3. `src/connection/squash.rs` 做了什么？

`src/connection/squash.rs` 是 Rudis 高吞吐 Pipeline 的核心引擎，负责把客户端发来的一整批命令按数据归属分片拆桶合并，分为四个步骤：

1. **前置安全体检与一次借用**：进入 `execute_commands_squashed` 后，先检查 ACL 权限、Cluster 槽位迁移状态、只读从库状态和 Keyspace 通知开关，只要有不适合批处理的情况就整体回退逐条执行。通过体检后，一次性获取本分片内存数据库 `local_db` 的可变借用，避免每条命令都重复触发 `RefCell` 运行时借用检查。
2. **本地分片直通与冷数据解耦**：遍历本批每条命令，先算一次主键哈希与归属分片。若命令落在本核，直接走热路径查表并复用刚刚算好的 `key_hash`（免二次哈希）：`GET` 直接把紧凑结果 `CompactResp` 放进对应下标的响应槽位 `responses[idx]`，`SET`（在未开 AOF、无从库、无 Keyspace 通知的纯净写快路径下）直接写入并填入常量 `OK`。如果 `GET` 碰到已被分层存储换出到 NVMe 的冷 Key，绝不在持有 `local_db` 借用时做异步磁盘读，而是登记到 `local_cold_gets` 列表，等同步循环结束释放借用后再统一异步回捞。
3. **远端分片按桶折叠与多键拆分**：若命令属于其他分片，先查热点读缓存；未命中则连同它在原始 Pipeline 里的序号 `idx` 和 `key_hash` 一起装进对应目标分片的桶 `remote_batches[target]`，同时在位图 `ShardSet` 里点亮该分片。对于 `MGET`、`MSET`、`DEL`、`EXISTS`、`TOUCH` 等多键命令，会把所有 Key 拆散折叠进各自归属分片的批次里，远端一次批量处理完后再拼回单条多键响应。
4. **每分片单次投递与跨线程直写回槽**：调用 `flush_remote_batches_for`，只遍历位图里真正有货的远端分片，每个目标分片只发 **1 条** `ShardMessage::Batch`。每个分片附带一个复用的 `BatchResponder`，里面记下了本核 `responses` 数组的基址指针——因为不同分片负责的 Pipeline 下标互不重叠，远端分片执行完直接把结果写进 `responses[idx]`，连带把用完的命令 `Vec` 原样还回本核释放（既回收容器容量进 `items_pool`，又让 `Bytes` 引用计数递减留在本核，避免跨核缓存行乒乓）。本核先短暂自旋等待，未就绪再异步挂起；全部收回后，按原始 FIFO 顺序把 `responses` 一次性拼进 `out_buf`。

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
