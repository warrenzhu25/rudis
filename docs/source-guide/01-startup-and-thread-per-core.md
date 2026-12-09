# 第 1 章：进程启动与 Thread-per-Core 架构全景

> **本章阅读目标**：打通 Rudis 从 `main()` 进程启动、硬件拓扑探测、每核线程绑定，到 `monoio`（`io_uring`/`epoll`）事件循环拉起、监听客户端连接并进入命令处理的全链路。
>
> **涉及源码**：
> - `src/main.rs`（997 行）：命令行解析、配置合并、硬件探测、全局子系统初始化、Shard 线程编排与等待退出
> - `src/server.rs`（4,163 行）：单核 Shard 生命周期、异步运行时构建、启动数据加载、跨核邮箱分发、TCP/TLS/Kafka/Unix 监听循环、优雅停机

---

## 1. 模块地图与调用全景

Rudis 采用典型的 **Multi-threaded Shared-Nothing（Thread-per-Core）** 架构：每个 CPU 物理核运行一个独立的 OS 线程，独占一份 `ShardDb`（无跨核锁），独占一个单线程 `monoio` 异步事件循环，通过 `SO_REUSEPORT` 共同监听同一端口，并通过无锁跨核邮箱（`mailbox`）协作。

```text
                             ┌──────────────────────────────────────────────┐
                             │             src/main.rs :: main()            │
                             └──────────────────────┬───────────────────────┘
                                                    │
      ┌─────────────────────────────────────────────┼─────────────────────────────────────────────┐
      ▼                                             ▼                                             ▼
[1. 进程级前置准备]                           [2. 配置解析与合并]                            [3. 硬件探测与资源规划]
• 子命令分流: doctor / support-bundle         • split_redis_server_args()                  • raise_nofile_limit(maxclients+1024)
• prctl(PR_SET_THP_DISABLE, 1) (Linux)        • 兼容 redis-server 位置参数与 --dir val       • get_process_affinity_cores()
• cycleclock / telemetry / signal / crash     • RudisConfig::parse_str + merge_cli         • detect_hardware_topology()
                                              • bind / protected-mode / ACL / AOF / TLS    • compute_auto_config() -> num_shards, pinned_cpus
                                                    │
                                                    ▼
                                      [4. 端口预检与全局基础设施]
                                      • ensure_port_free_with_grace(3s) (防止 SO_REUSEPORT 静默冲突)
                                      • jemalloc bg-thread + decay(1000ms, 0ms)
                                      • bind_metrics_listener / bind_unix_listener
                                      • mailbox::create_shard_mesh(num_shards)  ──► N×N 无锁通信网格
                                                    │
                       ┌────────────────────────────┼────────────────────────────┐
                       ▼                            ▼                            ▼
            ┌────────────────────┐       ┌────────────────────┐       ┌────────────────────┐
            │  rudis-shard-0     │       │  rudis-shard-1     │       │  rudis-shard-(N-1) │
            │  32 MiB stack      │       │  32 MiB stack      │       │  32 MiB stack      │
            │  supervise_shard() │       │  supervise_shard() │       │  supervise_shard() │
            └─────────┬──────────┘       └─────────┬──────────┘       └─────────┬──────────┘
                      │ (以下每个 Shard 线程执行相同的 src/server.rs :: run_shard_worker)
                      ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ 1. 核绑定与 NUMA：core_affinity::set_for_current(core) + apply_numa_local_mempolicy(core.id)     │
│ 2. 构建单线程异步运行时：monoio::RuntimeBuilder::<FusionDriver>                                   │
│    └─ 探测 COOP_TASKRUN / TASKRUN_FLAG (Linux 5.19+)；若 MEMLOCK 不足则自动回退 LegacyDriver(epoll)│
└───────────────────────────────────────────────┬─────────────────────────────────────────────────┘
                                                │ rt.block_on(async move { ... })
                                                ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ 3. 绑定监听套接字：netsec::bind_all_on_cpu (SO_REUSEPORT + SO_INCOMING_CPU)                       │
│    • 普通 TCP（Cluster 模式每核独立端口 base_port + shard_id） / 可选 TLS / 可选 Kafka            │
│ 4. 初始化纯本地状态：Rc<RefCell<ShardDb>>、AofSlot、ShardTierManager、ClientRegistry、Router      │
│ 5. 并行拉起核内协作式异步任务 (monoio::spawn)：                                                   │
│    ├─ [独立 OS 线程] spawn_startup_load() ──► 加载 RDB/AOF（期间核内返回 -LOADING）               │
│    ├─ [每 100ms] 内存统计 / 主动过期 / 竞技场收缩 / 热点槽均衡 / Autotune (Shard 0)               │
│    ├─ [每 20ms / 2s] 分层存储冷数据落盘 (auto_tier) & 空洞回收 (gc_local)                         │
│    ├─ [持续消费] 跨核邮箱 rx.recv_async() ──► 处理 FastGet/Batch/Mget/AdoptConnection 等          │
│    ├─ [Shard 0 专属] Metrics HTTP / Unix Socket / Cluster Bus / BGSAVE 调度 / SIGTERM 监听       │
│    └─ [主入口] accept_loop() ──► accept_until_shutdown()                                         │
│                   ├─ protected_mode 检查 & TCP_NODELAY / TCP_QUICKACK                            │
│                   ├─ conn_balance::claim_owner() ──► 若本核较忙，into_raw_fd 发往空闲核领养       │
│                   └─ 本核承接 ──► monoio::spawn(catch_unwind_async(handle_connection(...)))       │
└───────────────────────────────────────────────┬─────────────────────────────────────────────────┘
                                                │ 收到 SHUTDOWN / SIGTERM
                                                ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│ 6. 优雅停机：primary_accept 结束 ─► drain_clients (SHUT_RD) ─► 全核屏障等待 ─► AOF sync_durable   │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/main.rs:L183-L229` | `split_redis_server_args` | 拆分 `redis-server` 风格参数（位置配置文件 + 任意 `--指令 值`）与 Rudis 原生 CLI 标志 |
| `src/main.rs:L241-L948` | `main` | 进程初始化、硬件探测、端口预检、创建 `mailbox` 网格、派生并 join 所有 Shard 线程 |
| `src/server.rs:L48-L61` | `supervise_shard` | 捕获单核 panic 或非预期退出，向主控上报致命错误以触发进程退出重启 |
| `src/server.rs:L295-L378` | `spawn_startup_load` | 派生绑核加载线程解析 RDB/AOF，避免阻塞 `-LOADING` 期间的客户端响应 |
| `src/server.rs:L408-L483` | `finish_startup_load` | 接收加载完的 `ShardDb`、移交内存记账、打开 AOF、全核同步结束 `-LOADING` 窗口 |
| `src/server.rs:L490-L505` | `shard_uring_builder` | 探测内核是否支持 `COOP_TASKRUN` 与 `TASKRUN_FLAG`（Linux 5.19+） |
| `src/server.rs:L507-L3337` | `run_shard_worker` | 单个 Shard 核的完整生命周期（初始化 → 事件循环 → 优雅停机） |
| `src/server.rs:L3543-L3557` | `accept_polling` | 固定 `accept()` Future 轮询停机标志，避免 `io_uring` 取消竞态导致丢连接 |
| `src/server.rs:L3560-L3710` | `accept_loop` | 接收 TCP 连接、保护模式拦截、TCP 调优、跨核连接再均衡、`handle_connection` 派发 |
| `src/server.rs:L3488-L3508` | `drain_clients` | 停机时对本核客户端执行 `shutdown(SHUT_RD)` 并等待在途命令写完响应 |

---

## 2. 核心数据结构逐字段拆解

### 2.1 `Args`（`src/main.rs:L17-L144`）

`Args` 基于 `clap::Parser` 定义了 Rudis 的命令行接口，特点是**所有配置覆盖项均用 `Option<T>`**（以便区分「用户显式传入」与「回退到配置文件/默认值」）：

| 字段分组 | 代表字段与行号 | 类型 | 设计目的 |
|---|---|---|---|
| **基础网络与安全** | `config` (`L20`), `port` (`L24`), `bind` (`L28`), `protected_mode` (`L32`) | `Option<PathBuf/u16/String>` | 兼容 Redis 绑定语法（如 `"127.0.0.1 -::1"`）和保护模式 |
| **并发与硬件自配置** | `threads` (`L37`), `no_pin` (`L65`), `auto_configure` (`L69`), `no_auto_configure` (`L73`), `autotune_mode` (`L77`), `idle_poll_us` (`L82`) | `Option<usize/u64/String>` / `bool` | 控制 Shard 数量（默认核数上限 8）、CPU 绑核开关、自动调优及 `io_uring` 空闲忙等微秒数（默认 50µs） |
| **持久化与分层存储** | `aof` (`L41`), `aof_dir` (`L45`), `maxmemory` (`L53`), `tiered_offload_threshold` (`L57`), `tiered_upload_threshold` (`L61`), `s3_snapshot_uri` (`L98`) | `Option<bool/PathBuf/String/u64>` | 控制 AOF、内存上限、NVMe 冷热分层触发水位（默认 60%/80%）及 S3 冷备恢复 |
| **多协议网关与 TLS** | `tls_port` (`L86`), `tls_cert_file` (`L106`), `tls_key_file` (`L110`), `kafka_port` (`L90`), `kafka_wal_sync` (`L94`), `durable_pubsub_prefix` (`L102`) | `Option<u16/PathBuf/String>` | 启用原生 TLS 端口、Kafka 协议兼容网关与持久化 Pub/Sub |
| **集群与复制策略** | `cluster_enabled` (`L114`), `enable_experimental_commands` (`L121`), `cross_shard_strict` (`L127`), `dual_channel_replication_enabled` (`L134`) | `Option<String>` | 控制集群直连路由、实验命令族开关、跨核多键严格报错（`CROSSSLOT`）及双通道 RDB 复制 |
| **可观测性** | `metrics_port` (`L138`), `metrics_bind` (`L143`) | `Option<u16/IpAddr>` | 控制无认证 Prometheus `/metrics` HTTP 端点（默认仅监听 `127.0.0.1`） |

> 配合 `RUDIS_FLAGS`（`src/main.rs:L147-L175`）：为了让 `rudis /etc/redis.conf --appendonly yes --save 900 1` 这种 `redis-server` 启动命令也能直接工作，`split_redis_server_args()` 会先把不在 `RUDIS_FLAGS` 中的 `--key value...` 剥离成配置文件文本行，再交给 `Args::parse_from()`。（注：第 5 节审计发现此处存在 4 个标志漏登记的真实 Bug。）

### 2.2 `CatchUnwind<F>`（`src/server.rs:L11-L32`）

```rust
// src/server.rs:L11-L15
pub struct CatchUnwind<F> {
    // Boxed so the wrapper is `Unpin` and polling needs no unsafe pin
    // projection; one allocation per connection or worker task.
    inner: Pin<Box<F>>,
}
```

- `inner: Pin<Box<F>>`：将任意异步 `Future` 装箱并固定到堆上。
  - **设计目的**：在 `Future::poll`（`L24-L31`）中，每次轮询都被包在 `std::panic::catch_unwind(AssertUnwindSafe(|| inner.poll(cx)))` 里。只要单个客户端连接内发生 panic，会被立刻捕获为 `Poll::Ready(Err(e))`，记入 `inc_isolated_panics()` 并断开该连接，**而不会让整个 Shard 线程崩溃**。使用 `Box::pin` 让 `CatchUnwind<F>` 天然实现 `Unpin`，省去了引入 `pin-project` 或手写 `unsafe` 投影的负担，每个连接只多一次堆分配。

### 2.3 `StartupLoad`（`src/server.rs:L98-L106`）

```rust
// src/server.rs:L98-L106
struct StartupLoad {
    started: std::time::Instant,
    shards_done: usize,
    loaded: u64,
    /// Keys the RDB load dropped as already expired.
    expired: Vec<(usize, Vec<u8>)>,
    /// Empty collections the load skipped.
    empty_skipped: u64,
}
```

- `started`：记录所有 Shard 中**最早**开始加载的时间戳（`entry.started.min(started)`，`L165`），用于准确汇报总耗时 `DB loaded from disk: x.xxx seconds`。
- `shards_done`：已完成加载的 Shard 计数；达到 `num_shards` 时由最后一个完成的 Shard 统一输出汇总日志并移除全局表项（`L170-L180`）。
- `loaded`：累计恢复的 Key 数（RDB）或重放的命令数（AOF），同时写入 `LAST_LOAD_KEYS_LOADED` 供 `INFO persistence` 查询。
- `expired`：汇总加载 RDB 时发现已过期的 `(db_index, key)` 列表，主节点需要将其通过复制积压缓冲区传播给从节点（`L209`）。
- `empty_skipped`：加载时跳过的空集合数量。

### 2.4 `LoadedDb` 与 `StartupLoaded`（`src/server.rs:L215-L248`）

```rust
// src/server.rs:L215-L232
struct LoadedDb(ShardDb);

// SAFETY: every field of `ShardDb` is `Send` except `tier_manager`, an
// `Rc` to the shard thread's tier manager, which a freshly built database
// doesn't have yet: `LoadedDb::new` checks it is `None`, and the loader
// thread never sets it. (The test `loaded_db_fields_are_send` checks the
// other fields' types.)
unsafe impl Send for LoadedDb {}
```

```rust
// src/server.rs:L235-L248
struct StartupLoaded {
    db: LoadedDb,
    loaded: u64,
    expired: Vec<(usize, Vec<u8>)>,
    empty_skipped: u64,
    repl_info: Option<(String, u64)>,
    allocated: i64,
    started: std::time::Instant,
}
```

- **`LoadedDb(ShardDb)`**：`ShardDb` 本身不是 `Send`（因为它包含 `tier_manager: Option<Rc<ShardTierManager>>`），所以无法直接跨线程发送。Rudis 通过 `LoadedDb::new()` 在构造时用 `assert!(db.tier_manager.is_none())` 保证该非 `Send` 字段为空，配合单测 `loaded_db_fields_are_send`（`L3943-L3982`）用穷举解构在**编译期**锁死 `ShardDb` 其余所有字段都必须实现 `Send`，从而安全地把加载线程构建好的数据库零拷贝移交给 Shard 线程。
- **`StartupLoaded.allocated: i64`**：记录加载线程在加载期间分配的净内存字节数。Shard 线程接手 `db` 后，会调用 `allocator::adopt_thread_bytes(l.allocated)`（`L429`）把这笔内存记到自己名下——因为今后释放这些 Key 的是 Shard 线程而不是已经退出的加载线程。这是一个极易被忽略的精确内存记账细节。
- **`StartupLoaded.repl_info`**：从 RDB 元数据中恢复的 `(replid, offset)`，仅由 Shard 0 用来恢复重启前的复制历史，使从节点能够 `PSYNC` 增量续传（`L432-L441`）。

### 2.5 无锁 64 位 `client_id` 位段规划（`src/server.rs:L63-L70, L529, L2967, L3103`）

为了避免多核竞争全局原子递增的 `client_id`，Rudis 把 64 位 ID 划分成互不重叠的核内私有空间：

```text
63           48 47 46 45                                                    0
┌──────────────┬──┬──┬──────────────────────────────────────────────────────┐
│   shard_id   │AD│TL│                  per-shard sequence                  │
│   (16 bits)  │  │  │                     (46 bits)                        │
└──────────────┴──┴──┴──────────────────────────────────────────────────────┘
  • 普通 TCP 连接 (L3103):  (shard_id << 48) + 1
  • 跨核领养连接  (L529) :  (shard_id << 48) | (1 << 47) | 1  (存于 thread_local! ADOPTED_CLIENT_SEQ)
  • TLS 连接      (L2968):  (shard_id << 48) | (1 << 46) | 1
```

每个核只需操作普通的 `Cell<u64>`（零原子指令），就能保证全进程内客户端 ID 全局唯一。

---

## 3. 关键热路径逐段精读

### 精读 1：每核线程创建、32 MiB 栈与进程级故障监督

**源码位置**：`src/main.rs:L890-L939` & `src/server.rs:L48-L61`

```rust
// src/main.rs:L890-L939
    // Create lock-free cross-shard communication mesh
    let (senders_mesh, receivers) = rudis::mailbox::create_shard_mesh(num_shards);

    let mut handles = Vec::with_capacity(num_shards);

    // Until the shards have loaded the dataset, SIGTERM exits at once.
    rudis::shutdown::begin_startup_load();
    for (shard_id, rx) in receivers.into_iter().enumerate() {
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
            .stack_size(rudis::server::SHARD_THREAD_STACK_SIZE)
            .spawn(move || {
                rudis::crash::install_thread_stack();
                if let Some(cid) = core_id {
                    rudis::autoconfig::register_shard_pin(shard_id, cid.id);
                }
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
                    // The other shards can't serve its keys nor finish requests
                    // waiting on it: exit so the supervisor restarts the server.
                    log_fatal!("FATAL: {}; exiting", e);
                    std::process::exit(1);
                }
            })
            .expect("Failed to spawn shard worker thread");

        handles.push(handle);
    }
```

**逻辑主线与「为什么这样写」**：
1. **先建网，再启核**：`create_shard_mesh(num_shards)` 提前生成 `N` 组发送端和 `N` 个接收端，确保每个核一启动就拥有直达所有对端核的无锁邮箱通道，无需启动后再做动态注册。
2. **为什么必须显式设置 `SHARD_THREAD_STACK_SIZE = 32 MiB`**（`src/server.rs:L78`）：Shard 线程同时承载深层嵌套的 `async` 状态机（`run_shard_worker` 本身非常庞大）和内嵌的 Lua 5.4 VM（`mlua`）；在 debug 或覆盖率插桩构建下，Rust 默认的 2 MiB 线程栈会直接爆栈。代码将其固化在 `Builder::stack_size`，而不依赖运维去配 `RUST_MIN_STACK`。
3. **为什么 `supervise_shard`（`src/server.rs:L48-L61`）一发现单核死亡就 `std::process::exit(1)`**：在 Shared-Nothing 架构下，每个核独占自己那部分槽位的数据。一旦某一个核挂掉，其他核既无法替它服务，发往该核邮箱的跨核请求也会永久卡死；如果进程继续活着，systemd / Kubernetes 会误以为服务健康。因此采用 **Fail-Fast** 策略：单连接 panic 由 `CatchUnwind` 隔离，但一旦击穿到 Shard 线程级别，立刻退出整个进程，交由外部守护进程拉起并通过 AOF/RDB 恢复。

---

### 精读 2：`io_uring` 特性探测与 `epoll` 优雅降级

**源码位置**：`src/server.rs:L490-L505` & `src/server.rs:L531-L555`

```rust
// src/server.rs:L490-L505
fn shard_uring_builder() -> io_uring::Builder {
    static SUPPORTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    let flags = |b: &mut io_uring::Builder| {
        b.setup_coop_taskrun().setup_taskrun_flag();
    };
    let supported = *SUPPORTED.get_or_init(|| {
        let mut b = io_uring::IoUring::builder();
        flags(&mut b);
        b.build(8).is_ok()
    });
    let mut b = io_uring::IoUring::builder();
    if supported {
        flags(&mut b);
    }
    b
}

// src/server.rs:L531-L555
    let mut rt = match monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
        .enable_timer()
        .uring_builder(shard_uring_builder())
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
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

**逻辑主线与「为什么这样写」**：
1. **`COOP_TASKRUN` + `TASKRUN_FLAG` 的协同优化**：开启 `IORING_SETUP_COOP_TASKRUN` 后，内核不再用 IPI 软中断粗暴打断正在用户态跑业务逻辑的 Shard 线程，而是等到线程下次主动进入内核时再处理完成事件；配合 `IORING_SETUP_TASKRUN_FLAG`，Rudis 打过补丁的 `monoio`（见 `Cargo.toml:L65-L68`）可以在空闲忙等（`idle-poll-us`）期间直接检查标志位感知待处理事件。
2. **用 `OnceLock<bool>` 只试探一次**：这两项标志需要 Linux 5.19+ 内核，用极小的 8 槽位临时 ring 探测一次并缓存结果，既兼容老内核又避免每个 Shard 重复试错。
3. **运行时 `FusionDriver` 失败回退 `LegacyDriver`（epoll）**：容器或 systemd 环境下常见的 `RLIMIT_MEMLOCK` 偏低会导致前几个 Shard 成功建 ring，后面的 Shard 报 `ENOMEM`。此时回退到 `epoll` 驱动并打印明确修复指引（`LimitMEMLOCK=infinity` / `--ulimit memlock=-1`），保证服务可用而非启动失败。

---

### 精读 3：`accept_polling` 防 `io_uring` 丢连接与跨核连接再均衡

**源码位置**：`src/server.rs:L3543-L3557` & `src/server.rs:L3620-L3678`

```rust
// src/server.rs:L3543-L3557
async fn accept_polling(
    listener: &monoio::net::TcpListener,
    poll: std::time::Duration,
    stop: fn() -> bool,
) -> Option<Accepted> {
    let mut accept = std::pin::pin!(listener.accept());
    loop {
        if stop() {
            return None;
        }
        if let Ok(res) = monoio::time::timeout(poll, accept.as_mut()).await {
            return Some(res);
        }
    }
}
```

```rust
// src/server.rs:L3632-L3678
                let owner = if cluster_enabled {
                    crate::conn_balance::register_conn(shard_id);
                    shard_id
                } else {
                    crate::conn_balance::claim_owner(shard_id, num_shards)
                };
                if owner != shard_id {
                    let fd = std::os::unix::io::IntoRawFd::into_raw_fd(stream);
                    let handed = router.senders[owner]
                        .send(ShardMessage::AdoptConnection {
                            fd,
                            peer: client_addr,
                        })
                        .is_ok();
                    if !handed {
                        crate::conn_balance::unregister_conn(owner);
                        // SAFETY: The message (and with it the fd) was not handed over, so we still
                        // own the fd from into_raw_fd and close it exactly once.
                        unsafe { libc::close(fd) };
                    }
                } else {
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

**逻辑主线与「为什么这样写」**：
1. **为什么 `accept_polling` 必须把 `listener.accept()` 用 `pin!` 提在 `loop` 外面**：如果写成每轮 `timeout(200ms, listener.accept()).await`，超时就会 `Drop` 掉在途的 `io_uring` accept 请求。在 `io_uring` 的异步取消模型下，如果内核恰好在取消前已经完成了三次握手并分配了新 fd，取消会竞态失败，`monoio` 会直接丢弃这个完成事件——**导致该客户端连接已建立、fd 永久泄漏、客户端第一条命令永远卡死**！把 `accept` Future 钉在栈上反复 `as_mut()` 轮询，保证同一条 `io_uring` accept 请求在真正接到连接或停机前绝不被取消。
2. **为什么要做应用层跨核连接移交（`AdoptConnection`）**：Linux 内核的 `SO_REUSEPORT` 按四元组哈希分发连接，在客户端数量不大或连接池复用时极易出现严重倾斜（有的核 10 个连接，有的核 0 个）。单机模式下通过 `conn_balance::claim_owner` 检查各核连接数，若本核偏忙则调用 `into_raw_fd()` 放弃 Rust 所有权（不关闭 fd），把裸 fd 发给最闲核的邮箱，由对端 `from_raw_fd()` 领养；若发送失败则立刻 `libc::close(fd)` 并回滚计数，杜绝泄漏。
3. **Cluster 模式为何豁免移交**：Cluster 模式下每个核监听独立端口（`base_port + shard_id`），客户端是按槽位路由表故意连向特定核的，强行移交反而会破坏直连与 `MOVED` 语义。

---

### 精读 4：跨核邮箱的批处理、复制流合并与防饥饿让步

**源码位置**：`src/server.rs:L908-L940` & `src/server.rs:L2927-L2948`

```rust
// src/server.rs:L908-L940
        monoio::spawn(async move {
            while let Ok(mut msg) = rx.recv_async().await {
                let mut burst = 0;
                // Replication bytes are held for the burst and streamed
                // once (see `replication::begin_stream_batch`).
                crate::replication::begin_stream_batch(port, shard_id);
                loop {
                    if crate::scripting::script_suspended() && !runs_while_script_suspended(&msg) {
                        crate::scripting::wait_script_done().await;
                    }
                    let cross_shard_aof = cross_shard_aof_slot.get();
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
                        // ... 60+ ShardMessage 分支 ...
                    }
                    // src/server.rs:L2927-L2948
                    burst += 1;
                    if burst >= 64 {
                        crate::replication::end_stream_batch();
                        aof_write_after_mailbox(&cross_shard_aof, base_port);
                        crate::mailbox::yield_now().await;
                        break;
                    }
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

**逻辑主线与「为什么这样写」**：
1. **外层 `recv_async()` + 内层 `try_recv()`**：一旦被唤醒，尽量用无阻塞的 `try_recv()` 连续消费队列里积压的消息，把复制流（`begin_stream_batch` / `end_stream_batch`）和 AOF 写入（`aof_write_after_mailbox`）摊销到整批消息上。
2. **`burst >= 64` 强制让步（`yield_now().await`）**：`monoio` 是单线程协作式调度器。如果其他核源源不断地往本核邮箱灌消息，`try_recv()` / `recv_async()` 会一直就绪，邮箱任务就会独占 CPU，把本核自己的 TCP 客户端饿死。每处理 64 条消息强制让出执行权一次，保证本核 I/O 与跨核转发的延迟公平性。
3. **Lua 超时挂起时的原子性保护**：当慢 Lua 脚本超过时间限制被挂起时，`runs_while_script_suspended(&msg)`（`L3875-L3899`）会放行连接领养、Pub/Sub、槽位状态更新等控制面消息，但阻塞所有数据读写消息，防止其他核看到脚本执行到一半的中间状态。

---

## 4. Rust 语法与惯用法小课堂

本章代码大量体现了 Rust 2024 与单线程异步编程的典型惯用法，以下是对关键语法的直白拆解：

### 1. 为什么在单线程核里用 `Rc<RefCell<T>>` / `Cell<T>` 替代 `Arc<Mutex<T>>`？
- **代码出处**：`src/server.rs:L619`（`Rc::new(RefCell::new(ShardDb::new(...)))`）、`L3103`（`Rc::new(Cell::new(...))`）。
- **大白话解释**：
  - `Arc<Mutex<T>>` 是给**多线程**共享数据用的：每次 `clone` 要执行 CPU 原子加（会触发跨核缓存行同步），每次访问要加互斥锁。
  - 在 Thread-per-Core 架构下，`ShardDb`、`client_registry`、`Router` 只会被**当前这一个 OS 线程**里的多个 `monoio::spawn` 异步任务共享，绝不会跨线程。
  - 所以用 `Rc`（普通整数引用计数）替代 `Arc`，用 `RefCell`（运行时借用检查，无系统调用、无锁）替代 `Mutex`，对于 `u64` 这种小整数甚至直接用 `Cell<u64>`（零借用开销）。
- **踩坑铁律**：在 `async` 代码里，**绝对不能拿着 `RefCell::borrow_mut()` 的守卫跨越 `.await`**！因为任务挂起后，同线程的另一个任务如果也去 `borrow_mut()`，就会立刻触发运行时 panic（`already borrowed: BorrowMutError`）。这就是为什么你在 `src/server.rs:L1048`、`L1904`、`L2040`、`L2119` 随处可见显式的 `drop(db);`——必须在 `.await` 之前把借用还回去。

### 2. `move` 闭包与「先 `clone` 再 `async move`」套路
- **代码出处**：`src/main.rs:L911`（`thread::Builder::spawn(move || ...)`）、`src/server.rs:L705-L707`、`L728-L730`。
- **大白话解释**：派生新线程或新异步任务时，任务可能活得比当前函数更久，所以必须用 `move` 把它用到的变量所有权「搬」进去。如果你后面还要继续用 `router` 或 `local_db`，标准写法就是在 `spawn` 前先 `let r = router.clone();`（`Rc::clone` 只是计数 +1，极其廉价），再把 `r` `move` 进任务里。

### 3. `thread_local!` 线程局部存储
- **代码出处**：`src/server.rs:L63-L70`（`static ADOPTED_CLIENT_SEQ: Cell<u64>`）。
- **大白话解释**：声明一个「每个 OS 线程各自私有一份」的静态变量。不需要 `Sync`，不需要锁，通过 `.with(|s| ...)` 访问本线程专属副本。

### 4. `OnceLock` 与 `LazyLock`
- **代码出处**：`src/server.rs:L491`（`OnceLock<bool>`）、`L109` / `L122` / `L272`（`LazyLock<Mutex<HashMap<...>>>`）。
- **大白话解释**：标准库内置的线程安全「首次使用时初始化一次」容器。`OnceLock` 允许在运行时传入初始化闭包（如探测内核特性）；`LazyLock` 在声明时就绑定初始化函数，彻底替代了老版本 Rust 常用的第三方 `lazy_static!` 宏。

### 5. `monoio::spawn` 协作式单线程异步 & `std::pin::pin!`
- **代码出处**：`src/server.rs:L557`、`L3548`、`L11-L32`。
- **大白话解释**：和 `tokio::spawn`（多线程工作窃取，要求任务必须 `Send`）不同，`monoio::spawn` 把任务固定在当前线程的队列里，因此**允许捕获 `Rc<RefCell<...>>` 等非 `Send` 类型**。同时它是协作式的：只要不遇到 `.await`，当前任务就会一直跑到底，不会被打断。而 `std::pin::pin!(listener.accept())`（`L3548`）则是把异步状态机钉在当前栈帧内存地址上不准移动，方便反复传入 `timeout(..., accept.as_mut())`。

### 6. Rust 2024 `if let` 链式匹配（Let Chains）
- **代码出处**：`src/main.rs:L191-L192`、`L267-L268`、`src/server.rs:L788-L789`、`L1413`。
- **大白话解释**：`Cargo.toml:L4` 使用了 `edition = "2024"`，支持把普通布尔条件和 `let 模式 = 表达式` 用 `&&` 串在同一个 `if` 里（例如 `if shard_id == 0 && let Some(l) = take_unix_listener(base_port)`），大幅减少多层嵌套的右移阶梯代码。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以下问题均为人工逐行审读 `src/main.rs` 与 `src/server.rs` 后核实的真实隐患，附精确行号：

### A. 真实功能 Bug 与运行期隐患

| 严重度 | 位置 | 问题描述与影响 | 修复建议 |
|---|---|---|---|
| **高** | `src/main.rs:L147-L175` | **`RUDIS_FLAGS` 遗漏 4 个已定义的 CLI 参数**：`Args` 定义了 `--kafka-wal-sync` (`L94`)、`--cross-shard-strict` (`L127`)、`--dual-channel-replication-enabled` (`L134`) 及其别名 `--repl-rdb-channel` (`L133`)，但均未加入 `RUDIS_FLAGS`。导致 `split_redis_server_args()` 将它们当作配置文件指令剥离，使 `args.kafka_wal_sync` 等字段永远为 `None`，命令行传参失效或被当作未知指令忽略。 | 将这 4 个标志（均 `takes_value = true`）补入 `RUDIS_FLAGS`，并添加单测防止后续 `Args` 与 `RUDIS_FLAGS` 漂移。 |
| **高** | `src/server.rs:L3075-L3097` | **Kafka 监听循环无优雅停机且无 panic 隔离**：① 直接调用 `kafka_listener.accept().await`，未像 TCP/TLS 一样使用 `accept_until_shutdown()` 或检查 `accept_error_ends_listener(&e)`；停机关闭监听套接字后，会在 `Err(e)` 分支无 sleep 无限死循环狂刷警告日志。② `handle_kafka_connection` (`L3079-L3087`) 未包 `catch_unwind_async`，单个 Kafka 连接 panic 会击穿整个 Shard 并导致进程退出。 | 复用 `accept_until_shutdown` + `accept_error_ends_listener`，并用 `catch_unwind_async` 包裹 `handle_kafka_connection`。 |
| **中** | `src/main.rs:L482, L489, L863` & `src/server.rs:L564` | **Cluster 端口计算存在 `u16` 溢出风险**：`port + 10000`（Cluster 总线端口）和 `port + shard_id as u16` 未校验上限。若用户配置 `--port 60000 --cluster-enabled yes`，debug 构建直接 panic，release 构建静默回绕到低端口。 | 启动配置校验阶段用 `checked_add` 检查 `port + 10000` 和 `port + num_shards - 1 <= u16::MAX`，超限时 `log_fatal! + exit(1)`。 |
| **中** | `src/server.rs:L2026, L2044` | **`ShardMessage::Mget` 中的两处 `.unwrap()`**：`item.1.as_ref().unwrap()` 与 `key_opt.unwrap()` 依赖隐式约定（复用 `Vec<(usize, Option<Bytes>)>` 既传请求 Key 又回传结果）。一旦任何调用方传入 `None`，将直接 panic 炸毁整个 Shard 邮箱任务。 | 改用 `if let Some(key) = ...` 防御处理，或拆分为独立的请求/响应类型避免复用 `Option` 承载两种语义。 |
| **低** | `src/server.rs:L3163-L3173` | **`READY` 静态表项未清理**：与 `STARTUP_LOADS` (`L179`) 和 `STARTUP_LOADS_DONE` (`L285`) 不同，`READY` 在 `*n == num_shards` 后未调用 `ready.remove(&base_port)`。同进程内同端口重启（如集成测试）时，`*n` 会超过 `num_shards`，不再输出就绪日志。 | 在 `*n == num_shards` 分支中调用 `ready.remove(&base_port);`。 |
| **低** | `src/server.rs:L3815, L3860` | **`unix_accept_loop` 的 ID 碰撞与硬编码核号**：`next_client_id = 10_000_000` (`L3815`) 落在了 Shard 0 普通 TCP 客户端 ID 空间内，长周期运行后可能撞 ID；且 `L3860` 硬编码 `unregister_conn(0)`（而 `L3854` 用的是 `router.shard_id`）。 | 改用独立高位（如 `(1u64 << 45) | 1`），并将 `L3860` 改为 `r.shard_id`。 |

### B. 潜在 `.unwrap()` / `.expect()` Panic 点盘点

1. **应改为优雅退出的启动期 `.expect()`**：
   - `src/main.rs:L717-L732`：TLS 证书在 `L709` 的 `rt.rebuild_server_config()` 中其实已经加载并做过 `log_fatal! + exit(1)` 处理；`L717-L732` 不仅重复读盘加载了一遍，还用了 3 处 `.expect()`，失败时会打印难看的 panic 堆栈。可直接复用 `rt.server_config` 或统一改为 `unwrap_or_else(|e| { log_fatal!(...); exit(1); })`。
2. **由 `supervise_shard` 兜底的初始化期 `.expect()` / `panic!`**：
   - `src/main.rs:L936`（派生 Shard 线程失败）、`src/server.rs:L376`（派生加载线程失败）、`L552`（epoll 运行时初始化失败）、`L578 / L590 / L607`（端口绑定失败）、`L584 / L594 / L611 / L792 / L800`（std 套接字转 monoio 失败）、`L3105`（`listeners.next().expect(...)`）。
   - 这些均发生在 Shard 启动阶段，触发后会被 `supervise_shard` 捕获并 `exit(1)`，不会导致「半死不活」状态；但端口绑定失败等运维常见错误更适合直接 `fatal_exit` 而非带 panic 堆栈退出。

### C. `unsafe` 块安全前提逐一核查

`src/main.rs` 顶部启用了 `#![deny(unsafe_op_in_unsafe_fn)]` 和 `#![deny(clippy::undocumented_unsafe_blocks)]`，两个文件共 9 处 `unsafe`：

| 位置 | 操作 | 安全前提核查结论 |
|---|---|---|
| `src/main.rs:L255-L259` | `libc::prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0)` | **安全**：纯整数参数、无指针解引用、单线程启动期调用。 |
| `src/server.rs:L222` | `unsafe impl Send for LoadedDb {}` | **安全（设计优秀）**：运行时 `assert!(db.tier_manager.is_none())` (`L226`) + 编译期穷举字段单测 `loaded_db_fields_are_send` (`L3943-L3982`) 双保险。 |
| `src/server.rs:L949, L999` | `FromRawFd::from_raw_fd(fd)` | **安全**：发送方用 `into_raw_fd()` 放弃所有权，单播消费一次，接收方成为唯一所有者。 |
| `src/server.rs:L3504` | `libc::shutdown(fd, SHUT_RD)` | **安全**：`fds` 刚从本核 `client_registry` 收集且中间无 `.await`，连接销毁前必先移除注册表项，不会误伤复用 fd。 |
| `src/server.rs:L3583-L3590` | `libc::send(raw_fd, msg, MSG_DONTWAIT\|MSG_NOSIGNAL)` | **安全**：`msg` 为 `'static` 切片且长度匹配，`stream` 在下方 `L3591` 才 `drop`。 |
| `src/server.rs:L3598-L3614` | `libc::setsockopt` (`TCP_NODELAY` & `TCP_QUICKACK`) | **安全但存在冗余**：`L3594` 已经调用过 `stream.set_nodelay(true)`，`L3600-L3606` 的 `TCP_NODELAY` 完全重复，建议删除以缩小 `unsafe` 范围，仅保留 `TCP_QUICKACK`。 |
| `src/server.rs:L3660, L3844` | `libc::close(fd)` | **安全**：仅在 `send` 失败（所有权未移交）分支执行一次关闭。 |

### D. 可简化的复杂度与轻微冗余

- **巨型函数亟待拆分**（`src/server.rs:L507-L3337`）：`run_shard_worker` 单函数长达 **2,830 行**，其中跨核邮箱 `match msg` 闭包占了约 **2,040 行**（`L908-L2948`），`ShardMessage::Batch` 内部包含大量结构高度重复的 `else if !has_tracking && aof_ref.is_none() && ...` 快路径（`L1322-L2019`）。这不仅拖慢编译、增加维护成本，还显著膨胀了异步状态机尺寸（间接迫使 `SHARD_THREAD_STACK_SIZE` 设为 32 MiB）。建议拆分为独立的 `mailbox_handler` 与 `batch_fastpath` 模块。
- **启动横幅硬编码旧版本号**（`src/main.rs:L749`）：写死了 `"  rudis v0.1.0 (Redis in Rust)"`，而 `Cargo.toml:L3` 已是 `0.2.0`（可复用 `rudis::version::long_version()`）。
- **细微重复逻辑**：`src/main.rs:L242` 与 `L273` 两次调用 `std::env::args().collect()`；`src/main.rs:L384-L387` 对 `threads == Some(0)` 的检查与 `L322` 的 `server_config.validate_threads()` 重复。

---

## 6. 验证入口

可以通过以下命令运行本章直接对应的单元测试，验证参数拆分、Shard 监督、`LoadedDb` 的 `Send` 约束、`io_uring` `accept_polling` 防丢连接、Unix Socket 绑定清理以及 32 MiB 线程栈配置：

```bash
# 1. 验证 src/main.rs 的 redis-server 风格参数拆分逻辑
cargo test --bin rudis

# 2. 运行 src/server.rs 的全部单元测试
cargo test --lib server::tests

# 3. 单独运行本章重点剖析的核心测试
cargo test --lib server::tests::loaded_db_fields_are_send
cargo test --lib server::tests::test_dead_shard_is_fatal_unless_shutting_down
cargo test --lib server::tests::test_accept_polling_never_loses_a_connection
cargo test --lib server::tests::test_shard_thread_stack_size_supports_deep_frames
cargo test --lib server::tests::test_bind_and_cleanup_unix_listener
```
