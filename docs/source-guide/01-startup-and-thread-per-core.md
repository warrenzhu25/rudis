# 第 1 章：进程启动与 Thread-per-Core 架构全景

> **本章回答的问题**
>
> 1. 进程启动后，`main` 按什么顺序合并参数、探测硬件，并拉起 N 个 Shard 线程？
> 2. 为什么一个 Shard 线程崩溃，要让整个进程退出？
> 3. 每个 Shard 如何建起自己的 `io_uring` 事件循环？建不起来时怎样退回 epoll？
> 4. 新连接怎样被接入、在核之间重新分配？跨核消息在哪里被消费？
>
> **配套阅读**：建议先读[博客第 1 篇](../blog/zh-CN/01-thread-per-core-and-io-uring.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/main.rs`（约 1,090 行）：进程入口、参数与配置合并、硬件拓扑探测、全局子系统初始化、Shard 线程编排与退出监督
> - `src/server.rs`（约 2,180 行）：单个 Shard 核的完整生命周期、异步运行时构建、启动期数据加载、连接接入与均衡、优雅停机
> - `src/server_mailbox.rs`（约 2,800 行）：跨核邮箱消费循环 `spawn_mailbox_worker`，按消息类型分发执行（原先写在 `run_shard_worker` 里，现已拆成独立文件）

---

## 一、文件职责与完整流程

Rudis 的整体架构是“每核一线程、互不共享数据”（Thread-per-Core / shared-nothing）：

- 每个 CPU 物理核运行一个操作系统线程，称为一个 Shard；
- 每个 Shard 独占自己的那份数据库（`ShardDb`）和一个单线程异步事件循环（`monoio`）；
- Shard 之间不共享哈希表，需要协作时通过无锁的跨核邮箱（mailbox）互发消息。

本章看这个架构是怎么搭起来的：`src/main.rs` 负责把整个进程启动起来，`src/server.rs` 负责单个 Shard 的一生。

### 1. `src/main.rs`：启动整个进程

按时间顺序分五个阶段。

1. **处理子命令，做进程级准备。**
   - 如果命令行是运维子命令（如 `doctor`、`support-bundle`），执行完直接退出。
   - 否则准备启动服务：在 Linux 上关闭本进程的透明大页（THP），避免内核在后台整理内存时造成延迟毛刺；然后初始化高精度时钟、日志与遥测、崩溃时的栈信息，以及信号处理。
2. **兼容 `redis-server` 的命令行写法。** 很多人习惯写 `redis-server /etc/redis.conf --appendonly yes`。`split_redis_server_args` 把其中的配置文件路径，以及不属于 Rudis 自己参数的 `--名称 值`，都转成配置文件文本，再和 `clap` 解析出的 Rudis 参数合并。`Args` 里的可覆盖项都是 `Option<T>`，用来区分“用户明确指定了”和“沿用默认值”。
3. **探测硬件，决定起几个 Shard、各绑哪个核。**
   - 先调高进程的文件描述符上限（`RLIMIT_NOFILE`），避免连接多时 `accept` 报 `EMFILE`；
   - 读取进程当前被允许使用的 CPU 集合（兼容容器和 `taskset` 的限制），探测物理核和 NUMA 拓扑；
   - 由自动配置模块算出 Shard 数量，以及每个 Shard 绑定的物理核。
4. **检查端口，建好全局设施。**
   - 后面每个 Shard 都会用 `SO_REUSEPORT` 监听同一个端口。如果端口上已经有别的进程，Linux 不会报错，而是悄悄把一部分连接分给那个进程。所以主线程先短暂地试占一下端口，确认没人在用再继续。
   - 配置 jemalloc 后台归还内存的参数，启动 Metrics HTTP 和 Unix Socket 监听，并用 `create_shard_mesh` 一次性建好 N×N 的跨核邮箱网格。
5. **拉起所有 Shard 线程，并监督它们。**
   - 主线程先标记进入“启动加载阶段”（这期间收到 `SIGTERM` 可以直接退出），然后创建 N 个线程，名字从 `rudis-shard-0` 到 `rudis-shard-(N-1)`。
   - 每个线程的栈设为 32 MiB（Rust 默认 2 MiB），因为 Shard 线程里有很深的异步状态机和内嵌的 Lua 虚拟机。
   - 每个线程都包在 `supervise_shard` 里：任何一个 Shard 意外退出，主进程立即打印致命日志并 `exit(1)`，交给 systemd 或 K8s 重启。这样做是因为数据按 Shard 划分，少一个 Shard 就有一部分数据不可用，其他 Shard 发给它的请求也会永远等不到回复；与其半死不活，不如整体重启（Fail-Fast）。
   - 最后主线程 `join`，等待所有 Shard 正常退出。

### 2. `src/server.rs`：一个 Shard 的一生

每个 Shard 线程启动后执行 `run_shard_worker`，把当前这个核变成一台独立的小数据库。分六个阶段。

1. **绑核，建事件循环。**
   - 线程把自己绑定到分配的物理核，并设置 NUMA 内存策略，让之后分配的内存落在本地内存节点上。
   - 然后尝试建立基于 `io_uring` 的 `monoio` 运行时，并探测 Linux 5.19 起支持的 `COOP_TASKRUN` 与 `TASKRUN_FLAG`（减少内核用中断打断用户态的次数）。
   - 如果 `io_uring` 建不起来（例如容器或 systemd 把 `RLIMIT_MEMLOCK` 设得太低），这个 Shard 退回 epoll 驱动，并打印修复建议。
2. **监听端口，创建本核私有的状态。**
   - 本核自己绑定一个开启了 `SO_REUSEPORT` 和 `SO_INCOMING_CPU` 的 TCP 监听套接字（集群模式下每个核监听不同的端口），按需再监听 TLS 和 Kafka 端口。
   - 创建只属于本核的状态：数据库 `ShardDb`、AOF 写入槽、分层存储管理器、客户端注册表、路由器。这些对象永远不离开本线程，所以用 `Rc<RefCell<T>>` 或 `Cell<T>` 包装，不需要原子操作或锁。
   - 客户端 ID 按位划分：高 16 位是核号，接着是类型标志，低 46 位是本核自增序号。这样全进程唯一，又不需要原子指令。
3. **在单独的线程里加载 RDB/AOF。** 磁盘上有持久化文件时，不在事件循环里同步读（那样客户端会连不上），而是开一个临时线程去解析。
   - 加载期间，事件循环照常接受连接，对命令返回标准的 `-LOADING` 错误。
   - 加载完成后，临时线程把建好的数据库通过 `LoadedDb` 交还给 Shard 线程，不复制数据。加载时分配的内存字节数也一并记到 Shard 线程名下，保证内存统计准确。
   - 所有 Shard 都加载完，才统一结束 `-LOADING` 状态。
4. **启动本核的后台任务。** 用 `monoio::spawn` 在本核事件循环里挂上一组定时任务和常驻任务：
   - 每 100 毫秒：内存统计、主动清理过期 key、热点均衡；Shard 0 还负责自动调优；
   - 每 20 毫秒和每 2 秒：驱动分层存储把冷数据写到 NVMe，并回收磁盘空洞；
   - Shard 0 额外负责 Metrics HTTP、Unix Socket、集群总线、后台快照调度和 `SIGTERM` 监听。
5. **处理跨核消息，接受新连接。** 两个常驻循环同时运行：
   - **跨核邮箱循环**（`src/server_mailbox.rs` 的 `spawn_mailbox_worker`）：先异步等待第一条消息，被唤醒后用非阻塞的 `try_recv` 一口气处理队列里积压的消息，把复制流的发送和 AOF 刷盘分摊到整批上。每连续处理 64 条就主动让出一次 CPU，免得跨核流量把本核自己的客户端饿死。如果本核有一个超时挂起的 Lua 脚本，只放行控制类消息，数据读写消息等脚本结束再处理，以保证脚本的原子性。
   - **连接接入循环**（`accept_loop`）：在 `io_uring` 上中途取消 `accept` 有一个内核竞态，可能丢掉已经建好的连接。所以 Rudis 把同一个 `accept` 请求固定住、反复轮询，期间只检查是否要停机，从不取消它。
     接到新连接后，先做保护模式检查，设置 `TCP_NODELAY` / `TCP_QUICKACK`。单机模式下，如果本核连接数偏多，就把文件描述符通过邮箱交给最空闲的核去处理，弥补内核 `SO_REUSEPORT` 哈希分配不均。每个连接任务都包在 `CatchUnwind` 里，一个连接 panic 只断开它自己，不会拖垮整个 Shard。
6. **优雅停机。** 收到 `SHUTDOWN` 或 `SIGTERM` 后：监听循环退出；对所有已连接客户端执行 `shutdown(SHUT_RD)`，不再接收新请求，但等正在执行的命令把响应写完；所有核在一个屏障处汇合后，把 AOF 刷到磁盘，线程退出。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/main.rs:L207-L253` | `split_redis_server_args` | 拆分 `redis-server` 风格位置参数与 Rudis 原生 CLI 标志 |
| `src/main.rs:L265-L1053` | `main` | 进程初始化、硬件探测、端口预检、创建邮箱网格、派生并监督所有 Shard 线程 |
| `src/server.rs:L13-L17` | `CatchUnwind` | 捕获单连接异步任务内的 panic，隔离故障不拖垮整核 |
| `src/server.rs:L49-L62` | `supervise_shard` | 监控单核异常退出，触发进程级 Fail-Fast 重启 |
| `src/server.rs:L216-L249` | `LoadedDb` / `StartupLoaded` | 将加载线程构建的 `ShardDb` 与内存记账安全移交给 Shard 线程 |
| `src/server.rs:L491-L506` | `shard_uring_builder` | 探测 Linux 5.19+ `io_uring` 协作任务标志并缓存结果 |
| `src/server.rs:L508-L1364` | `run_shard_worker` | 单个 Shard 核的完整生命周期入口 |
| `src/server_mailbox.rs:L21-L2800` | `spawn_mailbox_worker` | 跨核邮箱消费循环：批量排空、防饥饿让步、脚本挂起时只放行控制面消息 |
| `src/server.rs:L1576-L1590` | `accept_polling` | 固定 `accept()` Future 轮询停机，避免 `io_uring` 取消竞态丢连接 |
| `src/server.rs:L1593-L1736` | `accept_loop` | 接收连接、保护模式拦截、TCP 调优、跨核连接再均衡与任务派发 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：创建无锁跨核网格与 32 MiB 栈的 Shard 线程

**源码位置**：`src/main.rs:L995-L1043`

```rust
    // 提前创建 N×N 的无锁跨核通信网格：每个核一启动就握有直达其他所有核的发送端，
    // 避免启动后再做动态注册或加锁查表。
    let (senders_mesh, receivers) = rudis::mailbox::create_shard_mesh(num_shards);

    let mut handles = Vec::with_capacity(num_shards);

    // 标记进入启动加载窗口：在所有分片加载完磁盘数据前，收到 SIGTERM 可直接退出。
    rudis::shutdown::begin_startup_load();
    for (shard_id, rx) in receivers.into_iter().enumerate() {
        // 下面几个 clone 是 Rust 派生线程前的标准套路：
        // 闭包加上 `move` 后会把外部变量的所有权搬进新线程，所以先 clone 出本线程专属副本。
        let shard_senders = senders_mesh[shard_id].clone();
        let shard_aof_config = aof_config.clone();
        let shard_tls_config = tls_config.clone();
        let core_id = if !args.no_pin && shard_id < pinned_cpus.len() {
            Some(core_affinity::CoreId {
                id: pinned_cpus[shard_id],
            })
        } else {
            None
        };

        let handle = thread::Builder::new()
            .name(format!("rudis-shard-{}", shard_id))
            // 显式指定 32 MiB 线程栈（Rust 默认仅 2 MiB）：
            // Shard 线程要承载庞大的异步状态机与内嵌 Lua 5.4 VM，默认栈在 debug 下容易爆栈。
            .stack_size(rudis::server::SHARD_THREAD_STACK_SIZE)
            // `move ||` 强制闭包按值接管 shard_id、rx、shard_senders 等所有权，
            // 满足新线程比当前循环活得更久的 `'static` 生命周期约束。
            .spawn(move || {
                rudis::crash::install_thread_stack();
                if let Some(cid) = core_id {
                    rudis::autoconfig::register_shard_pin(shard_id, cid.id);
                }
                // supervise_shard 捕获本核线程级 panic 或非预期退出。
                let res = rudis::server::supervise_shard(shard_id, || {
                    run_shard_worker(
                        shard_id,
                        num_shards,
                        port,
                        shard_senders,
                        rx,
                        core_id,
                        shard_aof_config,
                        shard_tls_config,
                        cluster_enabled,
                    )
                });
                if let Err(e) = res {
                    // Fail-Fast：Shared-Nothing 下单核死亡会导致该分片数据不可用、
                    // 其他核发往它的跨核请求永久卡死，直接退出进程交由外部守护进程拉起。
                    log_fatal!("FATAL: {}; exiting", e);
                    std::process::exit(1);
                }
            })
            .expect("Failed to spawn shard worker thread");

        handles.push(handle);
    }
```

### 片段 2：安全跨线程移交非 `Send` 的 `ShardDb` 与单连接 Panic 隔离

**源码位置**：`src/server.rs:L13-L16` & `src/server.rs:L216-L248`

```rust
// --- 单连接 Panic 隔离包装器 ---
pub struct CatchUnwind<F> {
    // Pin<Box<F>> 把任意异步 Future 装箱并固定到堆内存，地址永不移动。
    // 这样 CatchUnwind<F> 自身就满足 Unpin，轮询时无需手写 unsafe 的 pin 投影。
    inner: Pin<Box<F>>,
}

// 每次事件循环 poll 该连接任务时，用 catch_unwind 拦住 panic：
// 单个客户端触发异常只会返回 Err 并断开这一条连接，不会让整个 Shard 线程崩溃。

// --- 启动加载线程向 Shard 线程零拷贝移交数据库 ---
struct LoadedDb(ShardDb);

// ShardDb 内部包含 `tier_manager: Option<Rc<ShardTierManager>>`。
// Rust 里的 Rc（非原子引用计数）不是 Send（不能跨线程发送），所以 ShardDb 默认也不能跨线程。
// 这里手工 `unsafe impl Send` 的安全前提由双保险保证：
//   1. 运行期：LoadedDb::new() 断言 tier_manager 此时一定是 None；
//   2. 编译期：单元测试 loaded_db_fields_are_send 穷举解构 ShardDb 其余字段，强制全部实现 Send。
unsafe impl Send for LoadedDb {}

struct StartupLoaded {
    db: LoadedDb,
    loaded: u64,
    expired: Vec<(usize, Vec<u8>)>,
    empty_skipped: u64,
    // 仅 Shard 0 使用，用于恢复重启前的复制历史（replid + offset），让从节点可增量续传。
    repl_info: Option<(String, u64)>,
    // 记录加载线程分配的净内存字节数：Shard 线程接手后调用 adopt_thread_bytes 过户记账，
    // 避免未来释放 Key 时线程内存计数变成负数。
    allocated: i64,
    started: std::time::Instant,
}
```

### 片段 3：`io_uring` 特性探测与 `epoll` 自动降级

**源码位置**：`src/server.rs:L491-L503` & `src/server.rs:L532-L553`

```rust
fn shard_uring_builder() -> io_uring::Builder {
    // OnceLock 是 Rust 标准库提供的线程安全「只初始化一次」容器：
    // 多个 Shard 线程并发调用时，只做一次内核特性试探，后续直接复用布尔结果。
    static SUPPORTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let flags = |b: &mut io_uring::Builder| {
        // COOP_TASKRUN：避免内核发 IPI 软中断粗暴打断用户态热路径；
        // TASKRUN_FLAG：配合空闲忙等，在用户态直接检查标志位感知待处理完成事件。
        b.setup_coop_taskrun().setup_taskrun_flag();
    };
    let supported = *SUPPORTED.get_or_init(|| {
        let mut b = io_uring::IoUring::builder();
        flags(&mut b);
        // 用极小的 8 槽位临时 ring 试探当前 Linux 内核是否支持（需 5.19+）。
        b.build(8).is_ok()
    });
    let mut b = io_uring::IoUring::builder();
    if supported {
        flags(&mut b);
    }
    b
}

    // 优先构建支持 io_uring 的 FusionDriver 单线程运行时；
    // 单线程运行时允许在任务里自由使用 Rc<RefCell<ShardDb>>，免去 Arc<Mutex<T>> 锁开销。
    let mut rt = match monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_timer()
        .uring_builder(shard_uring_builder())
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            // 容器或 systemd 常见 RLIMIT_MEMLOCK 偏低导致后几个核建 ring 报 ENOMEM：
            // 透明降级到 LegacyDriver (epoll) 并打印修复指引，保证服务先跑起来。
            crate::connection::mark_shard_epoll_fallback();
            crate::log_warning!(
                "WARNING: shard {} could not set up io_uring ({}); falling back to the epoll driver, ...",
                shard_id,
                e
            );
            monoio::RuntimeBuilder::<monoio::LegacyDriver>::new()
                .enable_timer()
                .build()
                .expect("Failed to initialize the Monoio epoll runtime")
                .into()
        }
    };
```

### 片段 4：`accept_polling` 防 `io_uring` 丢连接与跨核连接移交

**源码位置**：`src/server.rs:L1576-L1587` & `src/server.rs:L1658-L1700`

```rust
async fn accept_polling(
    listener: &monoio::net::TcpListener,
    poll: std::time::Duration,
    stop: fn() -> bool,
) -> Option<Accepted> {
    // 关键细节：用 std::pin::pin! 把 listener.accept() 钉在循环外的当前栈帧上，
    // 每次超时只退出 timeout，不会 Drop 掉在途的 io_uring accept 请求。
    // 否则在内核恰好完成握手而取消竞态失败时，会静默丢弃已建连接并泄漏 fd。
    let mut accept = std::pin::pin!(listener.accept());
    loop {
        if stop() {
            return None;
        }
        // accept.as_mut() 借出固定可变引用继续轮询同一个底层 io_uring 请求。
        if let Ok(res) = monoio::time::timeout(poll, accept.as_mut()).await {
            return Some(res);
        }
    }
}

                // 决定由哪个核来承接这条新连接：
                // Cluster 模式下每核监听独立端口，客户端按槽位直连，不做移交；
                // 单机模式下由 claim_owner 挑选当前连接数最少的核，修正 SO_REUSEPORT 哈希倾斜。
                let owner = if cluster_enabled {
                    crate::conn_balance::register_conn(shard_id);
                    shard_id
                } else {
                    crate::conn_balance::claim_owner(shard_id, num_shards)
                };
                if owner != shard_id {
                    // into_raw_fd() 放弃 Rust TcpStream 的所有权（不会自动 close fd），
                    // 将裸整数 fd 通过无锁邮箱发给目标核，由对端 from_raw_fd() 领养。
                    let fd = std::os::unix::io::IntoRawFd::into_raw_fd(stream);
                    let handed = router.senders[owner]
                        .send(ShardMessage::AdoptConnection {
                            fd,
                            peer: client_addr,
                        })
                        .is_ok();
                    if !handed {
                        // 如果发送失败（例如目标核正在停机），所有权仍在我们手里，
                        // 必须立刻手工关闭 fd 并回滚计数，杜绝描述符泄漏。
                        crate::conn_balance::unregister_conn(owner);
                        unsafe { libc::close(fd) };
                    }
                } else {
                    // 本核承接：monoio::spawn 派生在当前线程队列里的协作式异步任务（不要求 Send）。
                    monoio::spawn(async move {
                        let res = catch_unwind_async(async move {
                            handle_connection(stream, client_addr, client_id, reg, r).await;
                        })
                        .await;
                        crate::conn_balance::unregister_conn(shard_id);
                        if let Err(e) = res {
                            crate::connection::inc_isolated_panics();
                            crate::log_warning!(
                                "Panic isolated in client connection id={}: {}",
                                client_id,
                                crate::log::panic_message(&*e)
                            );
                        }
                    });
                }
```

### 片段 5：跨核邮箱的批处理、防饥饿让步与脚本原子性保护

**源码位置**：`src/server_mailbox.rs:L44-L73, L2779-L2793`

```rust
        // 每个 Shard 核常驻一个跨核邮箱消费协程；
        // 注意在单线程 async 代码里，绝不能拿着 RefCell::borrow_mut() 守卫跨越 .await，
        // 否则同核其他任务再次借用会立刻触发运行时 panic（BorrowMutError）。
        monoio::spawn(async move {
            // 外层异步等待队列里至少出现一条消息。
            while let Ok(mut msg) = rx.recv_async().await {
                let mut burst = 0;
                // 开启复制流批量合并：整批消息的复制字节攒在一起发，摊薄系统调用开销。
                crate::replication::begin_stream_batch(port, shard_id);
                loop {
                    // 若当前有慢 Lua 脚本超时挂起，只放行控制面消息（如连接领养、Pub/Sub），
                    // 阻塞数据读写消息，防止跨核看到脚本执行到一半的中间态。
                    if crate::scripting::script_suspended() && !runs_while_script_suspended(&msg) {
                        crate::scripting::wait_script_done().await;
                    }
                    let cross_shard_aof = cross_shard_aof_slot.get();
                    // 非高频快路径消息前先刷新已攒的复制流，保证顺序语义严格一致。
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
                    match msg {
                        // ... 分发执行 60+ 种 ShardMessage（本核读写、批量、事务、集群等）...
                    }
                    burst += 1;
                    // 协作式调度防饥饿红线：每连续处理 64 条跨核消息，必须结束本批复制/AOF
                    // 并主动 yield_now().await 让出 CPU，让本核自己的 TCP 客户端得到及时响应。
                    if burst >= 64 {
                        crate::replication::end_stream_batch();
                        aof_write_after_mailbox(&cross_shard_aof, base_port);
                        crate::mailbox::yield_now().await;
                        break;
                    }
                    // 内层用非阻塞 try_recv() 尽量把当前积压消息连成一批处理完。
                    match rx.try_recv() {
                        Ok(next) => msg = next,
                        Err(_) => {
                            crate::replication::end_stream_batch();
                            aof_write_after_mailbox(&cross_shard_aof, base_port);
                            break;
                        }
                    }
                }
            }
        });
```

---

## 三、动手验证

```bash
# 验证 src/main.rs 参数拆分与配置逻辑
cargo test --bin rudis

# 运行 src/server.rs 全部单元测试
cargo test --lib server::tests

# 单独验证本章核心不变量（Send 约束、单核监督、防丢连接、32 MiB 栈）
cargo test --lib server::tests::loaded_db_fields_are_send
cargo test --lib server::tests::test_dead_shard_is_fatal_unless_shutting_down
cargo test --lib server::tests::test_accept_polling_never_loses_a_connection
cargo test --lib server::tests::test_shard_thread_stack_size_supports_deep_frames
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **已修复** | `src/main.rs:L147-L175` | `RUDIS_FLAGS` 曾漏登记 `--kafka-wal-sync`、`--cross-shard-strict` 等 4 个参数，导致命令行传参被误剥离；已补齐并加单测锁死 |
| **已修复** | `src/server.rs:L3075-L3097` | Kafka 监听循环曾缺少停机退出判断与 `catch_unwind_async` 隔离；已与 TCP/TLS 对齐 |
| **已修复** | `src/main.rs:L509` | Cluster 端口 `port + 10000` 与 `port + num_shards - 1` 已加上 `checked_add` 上限校验 |
| **已修复** | `src/server.rs:L2090-L2110` | `ShardMessage::Mget` 两处 `.unwrap()` 已改为安全 `let Some(key) = ...` 防御处理 |
| **已修复** | `src/server.rs:L3245, L3678, L3895` | 已清理 `READY` 静态表项、移除重复 `unsafe TCP_NODELAY`、修正 Unix Socket 客户端 ID 位段与核号 |
| **已拆分** | `src/server_mailbox.rs` | `run_shard_worker` 曾长达约 2,830 行；跨核邮箱分发已拆到 `spawn_mailbox_worker`，`run_shard_worker` 现约 850 行 |
