# 第 12 章：跨核事务、Pub/Sub、零自旋阻塞与安全治理

> **本章回答的问题**
>
> 1. 多核分片下，`MULTI`/`EXEC` 怎样兼顾原子性与高并发？pipeline 里连续的多笔事务为什么能合并成一次跨核往返？
> 2. 乐观锁 `WATCH` 和客户端缓存失效（Client-Side Caching）怎样在常规读写路径上做到几乎零开销？
> 3. `PUBLISH`/`SPUBLISH` 怎样避免向没有订阅者的核广播？`BLPOP`/`XREAD`/Kafka 长轮询怎样在单线程事件循环里做到零自旋唤醒？
> 4. ACL 权限位图、`rustls` 用户态 TLS/mTLS 握手，以及优雅关停时的 `quiesce`/排空屏障是怎样协同守护生产环境的？
>
> **配套阅读**：建议先读[博客第 6 篇](../blog/zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)（分片事务与倾斜治理）、[博客第 9 篇](../blog/zh-CN/09-pubsub-streams-and-kafka-gateway.md)（Pub/Sub 与流式唤醒）了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/connection/tx.rs`（约 917 行）：`MULTI`/`EXEC`/`DISCARD` 状态机、入队期 ACL/Cluster/OOM 预检、跨核并行 `EXEC` 门控与多事务 pipeline 折叠（`try_execute_tx_pipeline_squashed`）
> - `src/router.rs`（`KeyTxLocksGuard`）：1,024 条带 Key 级非阻塞 VLL 事务锁及其与分片级锁的 Dekker 互斥协调
> - `src/connection/watch.rs`（约 282 行）& `src/connection/tracking.rs`（约 596 行）：全局原子门控的乐观锁 `WATCH` 脏标记与客户端缓存（Tracking / BCAST / OPTIN / OPTOUT / REDIRECT）失效推送
> - `src/pubsub.rs`（约 1,306 行）& `src/router_pubsub_search.rs`（`Router::publish`/`spublish`）：16 条带 × 256 核无锁订阅存在位图（`ShardedPresenceTable`）、RESP2/RESP3 帧懒构造、字节级慢订阅者硬/软限流与分片 Pub/Sub 单跳路由
> - `src/block.rs`（约 1,332 行）：覆盖 List（`BLPOP`/`BLMOVE`/`BLMOVEM`）、ZSet（`BZPOPMIN`/`BZMPOP`）与 Stream（`XREAD`/`XREADGROUP`/Kafka 长轮询）的零自旋唤醒中枢（`BlockHub`）与事务期 `pause`/`resume` 延迟通知
> - `src/acl.rs`（约 1,469 行）& `src/acl_categories.rs`：473 条命令的 `8 × u64` 固定位图（`CommandSet`）、SHA-256 常数时间密码比对、键/频道 Glob 权限校验与 `0600` 原子 `aclfile` 落盘
> - `src/tls.rs`（约 1,486 行）：纯 Rust `rustls` 用户态 TLS/mTLS 握手（`TlsSession::handshake_monoio`）、统一 `ClientTransport` 抽象（`TlsTransport`）、集群总线链校验证书与 `SIGHUP` 热重载
> - `src/shutdown.rs`（约 476 行）：异步信号安全处理、启动加载期快退、缓存行对齐在途批计数与 `quiesce` 静默排空、`sd_notify` 及全核排空屏障（`SHARDS_DRAINED`）

---

## 一、文件职责与完整流程

前几章讲完了一条常规请求从网络解析、跨核路由、内存存储到持久化与集群的主干路径。但一个能直接投入生产的 Redis 兼容引擎，还必须补齐四块高频、且在 Thread-per-Core 多核架构下最容易踩坑的基础设施：

- **事务与失效感知**（`tx.rs`、`watch.rs`、`tracking.rs`）：多条跨核命令怎样打包原子执行？并发修改如何被 `WATCH` 和客户端缓存立刻察觉？
- **发布订阅与阻塞唤醒**（`pubsub.rs`、`block.rs`）：消息如何精准扇出到有订阅者的核？`BLPOP`/`XREAD`/Kafka 长轮询如何在单线程事件循环里挂起并被瞬间唤醒？
- **访问控制与传输加密**（`acl.rs`、`tls.rs`）：如何在纳秒级完成命令/键/频道权限校验？如何在 `monoio` 异步网络层里无缝接入 `rustls` TLS/mTLS 与证书热重载？
- **优雅关停**（`shutdown.rs`）：收到 `SIGTERM` 或 `SHUTDOWN` 时，怎样既不丢失已确认的写入，又不让跨核请求在退出途中悬空？

下面按这四条线逐一拆解。

### 1. 跨核事务、乐观锁与客户端缓存（`tx.rs` / `watch.rs` / `tracking.rs`）

在单线程 Redis 里，`MULTI`/`EXEC` 天然不会和其他连接交错；但在 Rudis 的多核模型里，一笔事务的命令可能落在不同的 Shard 核上。

1. **入队期预检与状态机（`execute_tx_step_inner`）。** 客户端发 `MULTI` 后，连接进入 `*in_multi = true` 状态，后续命令被压入连接私有的 `tx_queue: Vec<Command>` 并回 `+QUEUED`。为了与 Redis 语义一致，入队时就立即做四类检查：ACL 权限（`acl_denied_in_context`）、集群槽位重定向（`cluster_redirects`）、脚本超时繁忙（`busy_script_reply`）和内存超限（`oom_refuses`）。只要任一命令入队报错，就把 `*tx_has_error = true`，最终 `EXEC` 直接返回 `-EXECABORT` 并清空队列。每次入队还会通过 `publish_tx_state` 累计 `multi-mem`，配合 `maxmemory-clients` 防止恶意客户端用超大事务撑爆内存。
2. **两级非阻塞跨核隔离：`KeyTxLocksGuard` 与分片锁降级。** 执行 `EXEC` 时，先统计所有涉及的核 `sorted_shards`。如果所有 key 都在同一个核，不需要任何跨核锁；如果跨了多个核（`use_vll = sorted_shards.len() > 1`），优先使用 `src/router.rs` 的 **1,024 条带 Key 级非阻塞 VLL 锁（`KeyTxLocksGuard`）**：
   - 把事务涉及的所有 key 哈希到 `0..1024` 条带，去重并**严格按升序排序**后再逐个异步获取 `ShardTxLock`——固定升序从根本上杜绝死锁；
   - 两个跨核事务只要操作的 key 不冲突，即便落在同一批核上也能**完全并行**，无竞争时单次加解锁只需一次原子 CAS（约 5 ns）；
   - 同时持有 `XShardKeyWriteGuard` 递增对应条带的 Seqlock 版本号，防止并发的跨核 `MGET` 读到只写了一半的中间态；
   - 如果此时恰好有跨核 Lua 脚本或槽迁移正在持有**分片级**锁，双方通过 Dekker 原子计数器（每核缓存行对齐的 `KEY_TX_ACTIVE[64]` 与全局 `SHARD_TX_ACTIVE`，均用 `SeqCst` 内存序）互相感知：`KeyTxLocksGuard::acquire` 返回 `None`，`EXEC` 自动降级为获取分片级 `acquire_tx_locks(&sorted_shards, id)`；
   - 所有锁、暂停的 `BlockHub` 与事务上下文都由 RAII 守卫 `ExecCleanup` 管理（Rust 会在作用域退出或协程被取消时自动调用 `Drop`），保证任何异常都不会遗留死锁。
3. **跨核并行 `EXEC` 门控与多事务 Pipeline 折叠。**
   - 常规 `EXEC` 会串行逐条执行 `tx_queue`；但如果队列里全是简单的单键 `GET`/`SET`/`INCRBY`，且通过了完整的安全门控（无自定义 ACL 且为 `default` 用户、未超 `maxmemory`、无 AOF、无主从多写块、无 `WATCH`/Tracking/`MONITOR`/keyspace 通知），`can_parallel` 会把所有远端分片的命令按目标核分桶，通过 `flush_remote_batches_for` 在**一次跨核 RTT** 内并行发完并按原下标回填结果。
   - 更进一步，当客户端在一条 pipeline 里连续发送多笔完整的 `[MULTI, ..., EXEC]` 事务时，`try_execute_tx_pipeline_squashed` 在满足同样的安全前置条件后，一次性按升序获取**所有事务涉及 key 的并集条带锁**，把多笔事务的远端命令合并在**单次跨核往返**里按 FIFO 顺序批量执行，再按原顺序拼出每笔事务的 `+OK`、`+QUEUED` 和 `*N` 数组响应。
4. **乐观锁 `WATCH`（`src/connection/watch.rs`）。**
   - 常规写路径上最怕全局锁。`watch.rs` 用一个全局原子布尔值 `HAS_WATCHED_KEYS` 做零成本门控：没人 `WATCH` 时，`touch_watched_key` 只需一次 `Relaxed` 原子读就立刻返回，完全不碰 `RwLock`。
   - 有人 `WATCH` 时，`WATCHED_KEYS` 记录 `(db, key) -> HashSet<client_id>`，`CLIENT_WATCH_TAINTED` 记录 `(port, client_id) -> bool`。注意 `HAS_WATCHED_KEYS` 的置位和清零都在 `WATCHED_KEYS` 写锁内完成，避免并发 `WATCH` 与 `UNWATCH` 竞态导致漏标脏。
   - Redis 语义要求：在 `WATCH` 时刻已经过期但尚未清理的 key 视为不存在；而在 `WATCH` 之后、`EXEC` 之前自然过期的 key 视为“被修改”。因此 `watch_command` 和 `watch_failed` 都会先调用 `expire_if_needed` 触发惰性过期，再读脏标记。
5. **客户端缓存失效（`src/connection/tracking.rs`）。**
   - Redis 6 引入的 Client-Side Caching 允许客户端在本地缓存热 key，服务端在 key 被改写或淘汰时主动推送失效通知（RESP3 发 `>2\r\ninvalidate\r\n...`，RESP2 配合 `REDIRECT` 发 `__redis__:invalidate` Pub/Sub 消息）。
   - `tracking.rs` 同样以全局 `HAS_TRACKING_CLIENTS` 原子标志守护热路径，完整实现了两种模式：
     - **默认表模式**：每次读命令调用 `record_client_read`，受 `OPTIN`/`OPTOUT` 与单条命令生效的 `CLIENT CACHING YES/NO` 控制；当追踪表总 key 数超过 `tracking-table-max-keys` 时，`enforce_tracking_max_keys` 主动淘汰旧条目并给对应客户端发失效通知；
     - **广播模式（`BCAST`）**：客户端注册一组互不重叠的前缀（如 `user:`），服务端不记单 key，只做前缀匹配；在 `MULTI/EXEC` 期间还会开启线程局部标志 `DEFER_BCAST_FLUSH`，把同一事务内同一前缀下的多次修改合并去重，等事务结束由 `flush_pending_bcast` 一次推完。
   - **两条安全红线**：第一，推送前必须用 `can_tracker_read_key` 检查目标客户端的 ACL 读权限，防止通过失效通知侧信道泄露无权访问的 key 名；第二，如果目标连接的输出通道已满（`send_raw_to_client_entry` 失败），**绝不静默丢弃失效消息**——否则客户端会永远读到陈旧缓存——而是直接调用 `tracking_client_overflowed` 关闭连接，迫使客户端重建连接并清空本地缓存。

### 2. 发布订阅与零自旋阻塞唤醒（`pubsub.rs` / `block.rs`）

1. **16 条带无锁存在位图（`ShardedPresenceTable`）。** 在 N 核架构里，每个 Shard 有自己线程私有的 `PubSubHub`（无需加锁）。如果每次 `PUBLISH` 都向所有 N 个核发跨核消息，即便只有 1 个核上有订阅者，也会造成 N-1 次无谓的跨核通信。
   - `ShardedPresenceTable` 用 16 条带 × 4 个 `AtomicU64`（可无锁扩展至 256 个核）记录“哪个核在哪个频道条带上有订阅者”，外加一组 `pattern_presence` 位图记录“哪个核有 `PSUBSCRIBE` 模式订阅”。
   - 每个核的 `PubSubHub` 维护本地计数 `stripe_counts[16]` 和 `total_patterns`，只在计数从 `0 → 1` 时 `fetch_or` 置位、从 `1 → 0` 时 `fetch_and` 清位。
   - `Router::publish` 先在本核投递，再遍历其他核，只向 `presence_table.is_shard_interested(sid, &channel)` 为真的核投递跨核 `ShardMessage::Publish`。
   - **分片 Pub/Sub（`SSUBSCRIBE`/`SPUBLISH`）** 更直接：按 `key_slot(channel)` 算出唯一归属核，`Router::spublish` 单跳直达该核的 `shard_channels`，完全不需要广播，也不触发 `PSUBSCRIBE` 模式匹配。
2. **RESP2/RESP3 帧懒构造与字节级慢订阅者限流（`SubscriberTx`）。**
   - 同一频道有上百个订阅者时，`PubSubHub::publish` 最多只构造一份 RESP2 帧（`*3\r\n...`）和一份 RESP3 推送帧（`>3\r\n...`），通过 `Bytes::clone()`（底层是原子引用计数，零拷贝）共享给所有订阅者。如果发布者订阅了自己，消息先暂存到线程局部 `DEFERRED_SELF_PUBSUB`，保证命令本身的整数回复先于推送消息到达客户端。
   - 早期按消息条数做有界队列会导致慢订阅者静默丢消息。现在 `SubscriberTx::deliver` 按**未写出字节数**精确执行 `client-output-buffer-limit pubsub` 的硬限制（`hard_limit`）和软限制（`soft_limit` + `soft_seconds`）：一旦触发，直接断开慢订阅者并计入 `client_output_buffer_limit_disconnections`；同时配有一个按需唤醒的后台清扫线程 `sweep_soft_limits`（没人超软限时 `thread::park()` 零 CPU），处理“超过软限后再无新消息到来”的滞留连接。
3. **零自旋阻塞唤醒中枢（`BlockHub`，`src/block.rs`）。**
   - `monoio` 是单线程异步事件循环，任何阻塞命令（`BLPOP`/`BRPOP`/`BLMOVE`/`BLMOVEM`/`BZPOPMIN`/`BZMPOP`/`XREAD`/`XREADGROUP`）以及 Kafka 网关的 `Fetch` 长轮询，都不能阻塞 OS 线程，也不能轮询空转。
   - 每个端口维护一个 `BlockHub`，同时用全局原子计数器 `TOTAL_BLOCKED_WAITERS`（汇总所有端口的阻塞者和暂停计数）做热路径门控：没有阻塞客户端时，所有 `LPUSH`/`ZADD`/`XADD` 写命令只做一次 `Relaxed` 原子加载即跳过。
   - **写后直弹与顺序一致性**：当 `LPUSH` 写入列表后，持有该 key 的核直接调用 `BlockHub::notify_list`，在写锁/本核上下文内当场从 `RudisTable` 弹出元素塞进等待者的 `flume::Sender`，并立即通过 `propagate_served` 写入本核 AOF 与复制流——确保主从和 AOF 看到的 `LPUSH` 与 `LPOP` 严格相邻、顺序一致。如果遇到跨核 `BLMOVE`，则注册 `WaiterOp::Wake`：唤醒时不弹出，但用 `reserved` 计数器为它预留一个元素不被后面的等待者抢走，由连接协程醒来后加双核锁完成原子移动。
   - **Stream 与 Kafka 长轮询复用**：`notify_stream` 支持两种等待者——单核 `XREAD`/`XREADGROUP` 直接在本核重放命令并把结果发回；跨核 Stream 或 Kafka `Fetch` 长轮询（见 `src/kafka/mod.rs`）注册 `is_cross_shard = true` 的等待者，数据到达时只发一个轻量 `BlockedStreamResult::CrossShard` 信号，唤醒处于 `monoio::time::timeout(..., rx.recv_async())` 挂起态的协程重新拉取，全程零自旋。
   - **事务与运维边界**：`MULTI/EXEC` 执行期间调用 `BlockHub::pause()`，把事务中触发的列表/有序集合/流通知暂存到 `pending_notifies`，等整个事务结束后 `resume()` 再统一唤醒，防止客户端在事务中途抢走数据；主降从时 `unblock_writers()` 立刻解除所有会修改数据的阻塞者，集群槽迁出时 `unblock_lost_slots()` 给受影响等待者返回 `-MOVED`，ACL 变更后唤醒前会复查 `blocked_client_denied` 返回 `-NOPERM`。

### 3. 安全与生命周期治理（`acl.rs` / `tls.rs` / `shutdown.rs`）

1. **位图驱动的 ACL 权限引擎（`src/acl.rs` + `src/acl_categories.rs`）。**
   - **热路径零开销**：全局 `HAS_CUSTOM_ACL` 为 `false` 且用户是 `default` 时，直接跳过锁和权限校验；集群模式下各分片端口通过 `share_acl_with_port` 共享同一份 `Arc<RwLock<AclManager>>`，确保 `ACL SETUSER` / `requirepass` 节点内一致。
   - **固定位图命令表**：构建脚本从 Valkey 命令表 + Rudis 扩展命令生成按名称有序的 473 条 `COMMANDS` 静态数组和 21 个类别位掩码。每个 `AclUser` 仅用 `CommandSet([u64; 8])`（64 字节）存下全部命令权限：查权限时二分定位命令下标，一次位测试完成 O(1) 判定；对 `SELECT 0`、`DEBUG OBJECT` 这类首参数细粒度规则（`+select|0`）额外查询 `first_arg_rules`。
   - **密码、键、频道与审计**：明文密码永不落盘也不常驻内存，统一存 `#<64位小写SHA-256>`，认证时用常数时间比较函数 `ct_eq`（逐字节异或累积，消除计时侧信道）；键规则支持 `~pat`、`%R~pat`、`%W~pat` 位掩码 + Glob 匹配；频道规则遵循 Redis 规范——`PUBLISH`/`SUBSCRIBE` 做 Glob 匹配，而 `PSUBSCRIBE` 必须与规则字面相等；所有拒绝事件聚合记录到容量受限的 `ACL LOG` 环形队列；`ACL SAVE` 采用“建 `0600` 权限临时文件 → `sync_all` → 原子 `rename` → `sync_parent_dir`”防止崩溃截断或凭据泄露。
2. **纯 Rust 用户态 TLS/mTLS（`src/tls.rs`）。**
   - Rudis 刻意不实现内核 kTLS 卸载（不走 `sendfile`，且 TLS 1.3 控制帧如 KeyUpdate/Ticket 仍需用户态处理），而是直接基于 `rustls` 在每个连接所属的 Shard 核上完成加解密，天然多核扩展。
   - **mTLS 与集群总线**：`TlsAuthClients` 支持 `no`、`optional`、`yes` 三档客户端证书认证，由 `server_config_from` 组装 `WebPkiClientVerifier`。集群总线（`tls-cluster yes`）节点间通常按 IP 互连、证书里不含 IP SAN，因此 `cluster_client_config` 使用自定义的 `ChainOnlyVerifier`——严格校验 CA 证书链与签名，只放行 `NotValidForName` 这一项主机名不匹配错误，与 Redis OpenSSL 行为对齐。
   - **异步握手与统一传输抽象**：`TlsSession::handshake_monoio` 在 `monoio::net::TcpStream` 上循环驱动 `rustls::ServerConnection` 的 `wants_write`/`wants_read`，并一次性把客户端紧跟 `Finished` 发来的首个请求字节全部喂进 `rustls` 缓冲，避免粘包丢失。握手完成后包成 `TlsTransport` 实现 `ClientTransport` trait，让明文和 TLS 共用完全相同的连接主循环；发送时先尝试非阻塞 `MSG_DONTWAIT` 直写，写不完再落到 `io_uring`；接收时在有 `MONITOR`/Tracking 推送的场景下用 `cancelable_read` + `monoio::select!` 抢占空闲读；进入 Pub/Sub 模式时，`into_split` 把底层流拆成 `TlsReadHalf` 和 `TlsWriteHalf`，通过同线程零锁的 `Rc<RefCell<ServerConnection>>` 共享 TLS 会话状态。
   - **无停机证书轮换**：`apply_tls_config_batch` 支持 `CONFIG SET tls-cert-file ... tls-key-file ...` 批量原子生效（失败自动回滚到旧值，避免证书与私钥中间态不匹配）；同时支持向进程发 `SIGHUP`，由 `reload_all_tls_runtimes` 从磁盘无感重载新证书（适配 Kubernetes cert-manager 自动续期）。
3. **优雅关停与排空屏障（`src/shutdown.rs`）。**
   - **异步信号安全与启动加载快退**：`install_signal_handlers` 注册 `SIGINT`/`SIGTERM`/`SIGHUP` 并忽略 `SIGPIPE`。信号处理函数 `handle_signal` 严格遵守 POSIX async-signal-safe，只写原子标志，不分配内存、不加锁；唯一例外是启动加载数据集期间（`LOADING_BEFORE_SERVING == true`），此时直接 `libc::write(2, ...)` + `libc::_exit(0)`，避免拿只加载了一半的数据去覆盖磁盘上的 RDB/AOF。
   - **静默排空（`enter_batch` + `quiesce`）**：过去关停时若直接开始最终落盘，其他连接上的写请求可能在落盘期间继续执行并回 `+OK`，导致“已确认写入却没进最终快照”。现在每个核进入命令批前调用 `enter_batch(shard)`，采用与 Dekker 握手相同的 `SeqCst` 双向协议：
     - 工作核：先给本核专属缓存行槽位 `INFLIGHT[shard]` 加 1（`SeqCst`），再检查 `QUIESCING`；若已在静默则减回并返回 `None`；
     - 关停方（`quiesce`）：先把 `QUIESCING` 置 `true`（`SeqCst`），再轮询所有 `INFLIGHT` 槽之和，直到只剩关停方自己（`busy <= own`）或达到超时。
     - 这种“先加计数再读标志”与“先写标志再读计数”的对称屏障，保证二者绝不会同时错过对方。如果最终落盘失败且关停被放弃，调用 `unquiesce()` 即可恢复服务。
   - **停监听、systemd 通知与全核排空屏障**：决策关停后，`stop_listening()` 立刻对所有已注册监听套接字调用 `libc::shutdown(fd, SHUT_RDWR)`，让后续新连接立刻收到拒绝而非被 accept 后断开；`request_shutdown()` 通过 `sd_notify("STOPPING=1\n")` 通知 systemd（支持文件路径与 Linux `@abstract` 命名空间）；各核排空本地客户端后调用 `mark_shard_drained()`，但在 `all_shards_drained(num_shards)` 成立前继续响应其他核的跨核邮箱消息（最长 `SHARD_BARRIER_TIMEOUT = 3s`），确保在途跨核请求全部体面收尾。

### 关键机制一览

| 维度 | 核心机制 | 关键开销 / 保护边界 |
|---|---|---|
| 跨核事务隔离 | 1,024 条带升序 `KeyTxLocksGuard` + `XShardKeyWriteGuard` | 不相交事务全核并行（~5 ns CAS）；与分片级锁 Dekker 互斥自动降级 |
| 事务批加速 | `can_parallel` 单 RTT 并行 `EXEC` + `try_execute_tx_pipeline_squashed` | 多笔 `[MULTI..EXEC]` 合并一次跨核 RTT；ACL/OOM/AOF/WATCH 门控全覆盖 |
| `WATCH` & Tracking | `HAS_WATCHED_KEYS` / `HAS_TRACKING_CLIENTS` 原子门控 | 未启用时热路径仅 1 次 `Relaxed` 加载；Tracking 满载直接断连防脏缓存 |
| Pub/Sub 扇出 | 16 条带 × 256 核 `ShardedPresenceTable` + `SPUBLISH` 单跳 | 仅向有订阅者的核发跨核消息；按字节执行硬/软输出缓冲限流 |
| 阻塞唤醒 | `BlockHub` + `TOTAL_BLOCKED_WAITERS` + `flume` 异步通道 | 零忙等自旋；List/ZSet 写后直弹并同步 AOF/复制；复用于 Kafka 长轮询 |
| ACL 权限 | `CommandSet([u64; 8])` 位图 + `ct_eq` SHA-256 + `0600` 原子写 | 473 命令 O(1) 位检测；常数时间防计时攻击；集群端口共享同表 |
| TLS / mTLS | `rustls` 用户态加解密 + `TlsTransport` + `ChainOnlyVerifier` | 复用明文主循环；支持 `CONFIG SET` 原子批改与 `SIGHUP` 零停机热重载 |
| 优雅关停 | `INFLIGHT[256]` + `QUIESCING` Dekker 排空 + `SHARDS_DRAINED` | 最终落盘前零新批受理、零已确认写丢失；全核排空屏障防跨核悬空 |

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/router.rs:L639-L688` | `KeyTxLocksGuard` | 1,024 条带升序 Key 级非阻塞 VLL 事务锁及与分片锁的 Dekker 互斥 |
| `src/connection/tx.rs:L104-L688` | `execute_tx_step_inner` | `MULTI`/`EXEC`/`DISCARD` 状态机、入队预检、VLL 加锁与并行 `EXEC` 门控 |
| `src/connection/tx.rs:L699-L917` | `try_execute_tx_pipeline_squashed` | 多笔完整 `[MULTI..EXEC]` pipeline 合并为单次跨核 RTT 批量执行 |
| `src/connection/watch.rs:L5-L91` | `watch_keys` / `unwatch_keys` / `touch_watched_key_in_db` | 乐观锁注册、清理与写路径零开销脏标记 |
| `src/connection/watch.rs:L195-L211` | `watch_command` / `watch_failed` | `WATCH` 与 `EXEC` 阶段的惰性过期触发与冲突判定 |
| `src/connection/tracking.rs:L261-L321` | `send_raw_to_client_entry` / `tracking_client_overflowed` | 失效消息投递与输出满载强制断连（杜绝静默丢失效） |
| `src/connection/tracking.rs:L491-L554` | `notify_key_invalidation_in_db` / `flush_pending_bcast` | 表模式与 `BCAST` 失效分发、ACL 过滤与事务内延迟合并 |
| `src/pubsub.rs:L200-L283` | `ShardedPresenceTable` | 16 条带 × 256 核无锁订阅存在位图（频道 + 模式） |
| `src/pubsub.rs:L323-L460` | `SubscriberTx` / `SubscriberTx::deliver` | 字节级慢订阅者硬/软限流与 `flume` 异步发送封装 |
| `src/pubsub.rs:L800-L973` | `PubSubHub::publish` / `PubSubHub::spublish` | RESP2/RESP3 帧懒构造、自发延迟队列与分片频道投递 |
| `src/router_pubsub_search.rs:L6-L41` | `Router::publish` | 查存在位图按需跨核扇出并汇总订阅者计数 |
| `src/block.rs:L111-L241` | `BlockHub` / `pause` / `resume` | 阻塞等待中枢、全局原子计数同步与事务期延迟唤醒 |
| `src/block.rs:L495-L739` | `BlockHub::notify_list` | List 写后直弹、`WaiterOp::Wake` 预留、级联目标通知与复制传播 |
| `src/block.rs:L865-L931` | `BlockHub::notify_stream` | Stream `XREAD`/`XREADGROUP` 与 Kafka 跨核长轮询零自旋唤醒 |
| `src/acl.rs:L62-L125` | `ct_eq` / `command_index` / `CommandSet` | 常数时间密码哈希比对、命令二分查表与 `8 × u64` 命令权限位图 |
| `src/acl.rs:L305-L335` | `AclUser::can_execute_command_with_first_arg` | 位图命令权限判定与 `+select\|0` 首参数细粒度规则检查 |
| `src/acl.rs:L607-L626` | `AclUser::can_access_channel` / `AclUser::can_access_key` | 频道 Glob/字面匹配与键 `%R`/`%W` 位掩码权限检查 |
| `src/tls.rs:L104-L139` | `server_config_from` | 组装 `rustls::ServerConfig` 与三档 `WebPkiClientVerifier` mTLS 校验 |
| `src/tls.rs:L305-L362` | `TlsSession` | `monoio` 异步 TLS 握手与紧随 `Finished` 的粘包早读保留 |
| `src/tls.rs:L830-L905` | `reload_all_tls_runtimes` / `apply_tls_config_batch` | `SIGHUP` 证书热重载与 `CONFIG SET` 批量原子更新回滚 |
| `src/shutdown.rs:L123-L183` | `BatchGuard` / `enter_batch` / `quiesce` / `unquiesce` | 缓存行对齐在途批计数与关停前 Dekker 静默排空 |
| `src/shutdown.rs:L296-L304` | `mark_shard_drained` / `all_shards_drained` | 全核客户端排空屏障，防止跨核邮箱提前退出 |

---

## 二、核心源码精读

下面是本章最关键的 8 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：Key 级 1,024 条带 VLL 事务锁（`KeyTxLocksGuard`）

**源码位置**：`src/router.rs:L624-L686`

```rust
// 每核独占一个 64 字节缓存行计数器（避免多核写 KEY_TX_ACTIVE 引发伪共享），
// 与全局 SHARD_TX_ACTIVE 构成 Dekker 双向屏障：确保 Key 级事务锁与分片级锁（跨核 Lua/槽迁移）绝不交错。
static KEY_TX_ACTIVE: [crate::mailbox::CachePadded<std::sync::atomic::AtomicUsize>; 64] =
    [const { crate::mailbox::CachePadded(std::sync::atomic::AtomicUsize::new(0)) }; 64];
static SHARD_TX_ACTIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[inline]
fn any_key_tx_active() -> bool {
    KEY_TX_ACTIVE.iter().any(|c| c.load(Ordering::SeqCst) > 0)
}

fn key_tx_locks() -> &'static [ShardTxLock] {
    static LOCKS: std::sync::OnceLock<Vec<ShardTxLock>> = std::sync::OnceLock::new();
    LOCKS.get_or_init(|| (0..KEY_STRIPE_COUNT).map(|_| ShardTxLock::new()).collect())
}

/// RAII 守卫：按严格升序持有跨核 MULTI/EXEC 涉及的所有 Key 条带 VLL 锁。
pub struct KeyTxLocksGuard {
    shard_slot: usize,
    stripes: SmallVec<[u16; 8]>,
    tx_id: u64,
}

impl KeyTxLocksGuard {
    pub async fn acquire<'a>(
        shard_id: usize,
        keys: impl IntoIterator<Item = &'a [u8]>,
        tx_id: u64,
    ) -> Option<Self> {
        let shard_slot = shard_id & 63;
        // 先宣告本核进入 Key 级事务，再检查是否有分片级锁活跃（均为 SeqCst）；
        // 若存在分片级锁则立刻撤销计数并返回 None，调用方降级为分片级 acquire_tx_locks。
        KEY_TX_ACTIVE[shard_slot].fetch_add(1, Ordering::SeqCst);
        if SHARD_TX_ACTIVE.load(Ordering::SeqCst) > 0 {
            KEY_TX_ACTIVE[shard_slot].fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        let mut stripes: SmallVec<[u16; 8]> = SmallVec::new();
        for k in keys {
            stripes.push(key_stripe_idx(k) as u16);
        }
        // 升序排序 + 去重：保证任意两笔并发事务按同一偏序加锁，彻底杜绝死锁。
        stripes.sort_unstable();
        stripes.dedup();
        let locks = key_tx_locks();
        let mut guard = Self {
            shard_slot,
            stripes: SmallVec::with_capacity(stripes.len()),
            tx_id,
        };
        for s in stripes {
            // 逐个异步获取非阻塞 VLL 锁，每拿到一把就压入 guard.stripes；
            // 即使在某个 await 点被取消，Drop 也能精确释放已拿到的前缀锁。
            locks[s as usize].acquire_with_id(tx_id).await;
            guard.stripes.push(s);
        }
        Some(guard)
    }
}

impl Drop for KeyTxLocksGuard {
    fn drop(&mut self) {
        let locks = key_tx_locks();
        // 按逆序释放所有已持有的条带锁，最后递减 KEY_TX_ACTIVE 计数。
        for &s in self.stripes.iter().rev() {
            locks[s as usize].release_with_id(self.tx_id);
        }
        KEY_TX_ACTIVE[self.shard_slot].fetch_sub(1, Ordering::SeqCst);
    }
}
```

### 片段 2：跨核并行 `EXEC` 门控与多事务 Pipeline 折叠

**源码位置**：`src/connection/tx.rs:L440-L467` & `src/connection/tx.rs:L699-L756, L806-L823`（节选）

```rust
// --- 1. 单笔跨核 EXEC 并行快路径的安全门控（src/connection/tx.rs） ---
// 只有当所有可能改变语义或需要逐条 Hook 的功能均未启用（无 AOF/复制块/MONITOR/Tracking/WATCH/
// 自定义 ACL/maxmemory 超限）且队列仅含简单单键操作时，才允许一次 RTT 并行派发各远端分片。
let can_parallel = use_vll
    && count >= 2
    && tx_block.is_none()
    && router.aof().is_none()
    && !has_monitor_clients()
    && !crate::slot_stats::accounting(router.cluster_enabled)
    && !crate::hotkeys::active()
    && !HAS_TRACKING_CLIENTS.load(Ordering::Relaxed)
    && !HAS_WATCHED_KEYS.load(Ordering::Relaxed)
    && !(router.shard_memory_budget().is_some() && router.over_maxmemory())
    && NOTIFY_KEYSPACE_FLAGS.load(Ordering::Relaxed) == 0
    && !crate::acl::HAS_CUSTOM_ACL.load(Ordering::Relaxed)
    && auth_user == "default"
    && queued.iter().all(|c| {
        matches!(
            c,
            Command::Get(_)
                | Command::IncrBy(..)
                | Command::Set {
                    condition: crate::resp::SetCondition::None,
                    get: false,
                    keepttl: false,
                    past_expired: false,
                    ..
                }
        )
    });

// --- 2. 多笔完整 [MULTI..EXEC] pipeline 折叠为单次跨核往返（src/connection/tx.rs 节选） ---
pub(crate) async fn try_execute_tx_pipeline_squashed(
    commands: &mut Vec<Command>,
    router: &Router,
    responders: &[std::sync::Arc<crate::mailbox::BatchResponder>],
    remote_batches: &mut [Vec<(usize, u64, Command)>],
    items_pool: &mut Vec<Vec<(usize, u64, Command)>>,
    responses: &mut Vec<CompactResp>,
    client_id: u64,
    client_registry: &RefCell<hashbrown::HashMap<u64, ClientInfo>>,
    out_buf: &mut Vec<u8>,
    authenticated: bool,
    auth_user: &str,
) -> bool {
    // 任一安全前提不满足（未认证、自定义 ACL、超 maxmemory、有副本/AOF/WATCH/Tracking/阻塞者等）
    // 立刻返回 false，由调用方无缝回退到逐条 execute_tx_step。
    if !authenticated
        || auth_user != "default"
        || commands.len() < 6
        || router.num_shards <= 1
        || router.cluster_enabled
        || router.aof().is_some()
        || (router.shard_memory_budget().is_some() && router.over_maxmemory())
        // ... 其余集群/复制/ACL/WATCH/Tracking/PAUSE/阻塞者检查
    {
        return false;
    }
    // ... 校验 commands 恰好由 >= 2 笔完整 [MULTI, 简单单键命令..., EXEC] 组成
    // 一次性按升序获取所有事务涉及 key 的并集条带锁 + 防撕裂写守卫，随后一轮 RTT 发完所有远端分片。
    let tx_id = next_tx_id();
    let mut all_keys: smallvec::SmallVec<[&[u8]; 32]> =
        smallvec::SmallVec::with_capacity(total_inner);
    for cmd in commands.iter() {
        if let Some(k) = cmd_primary_key(cmd) {
            all_keys.push(k);
        }
    }
    let Some(_key_tx_locks) =
        crate::router::KeyTxLocksGuard::acquire(router.shard_id, all_keys.iter().copied(), tx_id)
            .await
    else {
        return false;
    };
    let _key_xwrite = crate::router::XShardKeyWriteGuard::locked_for_keys(all_keys);
    let _write_running = WriteRunning::enter(has_writes);
    // ... 本地直跑 + flush_remote_batches_for 单 RTT 并行派发 + 按 FIFO 拼出所有 +OK/+QUEUED/*m
}
```

### 片段 3：乐观锁 `WATCH` 脏标记与客户端缓存失效推送

**源码位置**：`src/connection/watch.rs:L5-L59, L195-L210` & `src/connection/tracking.rs:L491-L591`

```rust
// --- 1. WATCH 注册与惰性过期判定（src/connection/watch.rs） ---
pub fn watch_keys(port: u16, client_id: u64, keys: &[Bytes]) {
    if keys.is_empty() {
        return;
    }
    let port = node_port(port);
    let db = CURRENT_DB.get();
    let mut map = WATCHED_KEYS.write();
    let port_map = map.entry(port).or_default();
    for k in keys {
        port_map
            .entry((db, k.clone()))
            .or_default()
            .insert(client_id);
    }
    CLIENT_WATCH_TAINTED
        .write()
        .entry((port, client_id))
        .or_insert(false);
    // 必须在持有 WATCHED_KEYS 写锁期间置位 HAS_WATCHED_KEYS：
    // 因为 unwatch_keys 也在同一把锁下清空该标志，防止并发 UNWATCH 把刚注册的 WATCH 掩盖掉。
    HAS_WATCHED_KEYS.store(true, Ordering::Relaxed);
}

pub(crate) async fn watch_command(router: &Router, client_id: u64, keys: &[Bytes]) {
    let db = CURRENT_DB.get();
    // WATCH 前先触发惰性过期：已过期的 key 视为不存在，后续清理它不算“变更”。
    for k in keys {
        expire_if_needed(router, db, k).await;
    }
    watch_keys(router.port, client_id, keys);
}

pub(crate) async fn watch_failed(router: &Router, client_id: u64) -> bool {
    // EXEC 前再触发一次惰性过期：WATCH 期间自然过期的 key 会触发 touch_watched_key 标脏。
    for (db, key) in watched_keys_of(router.port, client_id) {
        expire_if_needed(router, db, &key).await;
    }
    is_watch_tainted(router.port, client_id)
}

// --- 2. 客户端缓存失效分发与“绝不静默丢弃”原则（src/connection/tracking.rs） ---
pub fn notify_key_invalidation_in_db(port: u16, db: usize, key: &[u8], sender_client_id: u64) {
    // 写路径统一入口：先标脏 WATCH，再检查全局原子门控 HAS_TRACKING_CLIENTS。
    touch_watched_key_in_db(port, db, key);
    if !HAS_TRACKING_CLIENTS.load(Ordering::Relaxed) {
        return;
    }
    let defer_bcast = DEFER_BCAST_FLUSH.get();
    let mut map = TRACKING_CLIENTS.write();
    let clients = GLOBAL_CLIENTS.read();
    for tracker in map.values_mut() {
        if tracker.port != port {
            continue;
        }
        // NOLOOP：发起修改的客户端自己不收失效通知，但表模式下仍需移出 tracked_keys。
        if tracker.noloop && sender_client_id != 0 && tracker.client_id == sender_client_id {
            if !tracker.bcast {
                tracker.tracked_keys.remove(key);
            }
            continue;
        }
        if tracker.bcast {
            // ACL 读权限校验：防止客户端借 BCAST 失效消息窥探无权访问的 key 名。
            if !can_tracker_read_key(port, tracker.client_id, &clients, key) {
                continue;
            }
            for pfx_idx in 0..tracker.prefixes.len() {
                if key.starts_with(&tracker.prefixes[pfx_idx]) {
                    if defer_bcast {
                        // MULTI/EXEC 期间合并去重，事务结束由 flush_pending_bcast 一次发完。
                        let pfx = tracker.prefixes[pfx_idx].clone();
                        if let Some((_, list)) =
                            tracker.pending_bcast.iter_mut().find(|(p, _)| *p == pfx)
                        {
                            if !list.iter().any(|k| k.as_slice() == key) {
                                list.push(key.to_vec());
                            }
                        } else {
                            tracker.pending_bcast.push((pfx, vec![key.to_vec()]));
                        }
                    } else {
                        deliver_invalidation_to_tracker(tracker, &clients, Some(&[key]));
                    }
                }
            }
        } else if tracker.tracked_keys.remove(key)
            && can_tracker_read_key(port, tracker.client_id, &clients, key)
        {
            deliver_invalidation_to_tracker(tracker, &clients, Some(&[key]));
        }
    }
}
```

### 片段 4：无锁存在位图、`Router::publish` 按需扇出与字节级慢订阅者限流

**源码位置**：`src/pubsub.rs:L200-L279, L427-L456` & `src/router_pubsub_search.rs:L17-L38`

```rust
// --- 1. 16 条带 × 256 核无锁订阅存在位图（src/pubsub.rs） ---
pub struct ShardedPresenceTable {
    // 16 条带 × 4 个 AtomicU64（共 256 bit），用位或/位与无锁标记每个核是否有频道订阅者。
    pub channel_stripes: [[AtomicU64; PUBSUB_WORDS_PER_STRIPE]; PUBSUB_STRIPES],
    pub pattern_presence: [AtomicU64; PUBSUB_WORDS_PER_STRIPE],
}

impl ShardedPresenceTable {
    #[inline(always)]
    pub fn stripe_for(channel: &[u8]) -> usize {
        (crate::table::hash_key(channel) as usize) % PUBSUB_STRIPES
    }

    #[inline(always)]
    pub fn is_shard_interested(&self, shard_id: usize, channel: &[u8]) -> bool {
        let word = shard_id / 64;
        let bit = shard_id % 64;
        if word < PUBSUB_WORDS_PER_STRIPE {
            let stripe = Self::stripe_for(channel);
            // 只要该核在频道条带上或任意模式订阅上置位，才值得发跨核消息。
            let mask = self.channel_stripes[stripe][word].load(Ordering::Relaxed)
                | self.pattern_presence[word].load(Ordering::Relaxed);
            (mask & (1u64 << bit)) != 0
        } else {
            true
        }
    }
}

// --- 2. Router::publish 仅向位图命中的远端核扇出（src/router_pubsub_search.rs） ---
let mut total = self.pubsub.borrow().publish(&channel, &message);
let mut pending = Vec::new();
for (sid, sender) in self.senders.iter().enumerate() {
    if sid != self.shard_id && self.presence_table.is_shard_interested(sid, &channel) {
        let (tx, rx) = self.acquire_pubsub_responder();
        let msg = ShardMessage::Publish {
            channel: channel.clone(),
            message: message.clone(),
            responder: tx.clone(),
        };
        if sender.send(msg).is_ok() {
            pending.push((tx, rx));
        } else {
            self.release_pubsub_responder(tx, rx);
        }
    }
}
for (tx, rx) in pending {
    if let Ok(count) = rx.recv_async().await {
        total += count;
    }
    self.release_pubsub_responder(tx, rx);
}

// --- 3. 字节级慢订阅者硬/软限流（src/pubsub.rs） ---
pub fn deliver(&self, frame: &Bytes, limit: &crate::connection::BufferLimit) -> bool {
    use std::sync::atomic::Ordering::Relaxed;
    let st = &self.state;
    if st.closing.load(Relaxed) {
        return false;
    }
    let len = frame.len();
    // 累加待写出字节数，严格按 client-output-buffer-limit pubsub 检查硬限与软限持续时长。
    let queued = st.queued.fetch_add(len, Relaxed) + len;
    let mut over = limit.hard_limit > 0 && queued as u64 >= limit.hard_limit;
    if !over && limit.soft_limit > 0 && queued as u64 >= limit.soft_limit {
        let now = now_ms();
        match st.soft_since_ms.load(Relaxed) {
            0 => {
                // 首次突破软限：记下时间戳并唤醒后台 sweep_soft_limits 定时巡检。
                st.soft_since_ms.store(now, Relaxed);
                watch_soft_limit(&self.state);
            }
            since => over = now.saturating_sub(since) >= limit.soft_seconds * 1000,
        }
    } else if st.soft_since_ms.load(Relaxed) != 0 {
        st.soft_since_ms.store(0, Relaxed);
    }
    if over {
        st.queued.fetch_sub(len, Relaxed);
        if !st.closing.swap(true, Relaxed) {
            // 超限直接断开慢订阅者，绝不静默丢弃单条消息。
            crate::connection::close_client_over_output_limit(st.port, st.client_id, queued);
        }
        return false;
    }
    if self.tx.send(frame.clone()).is_err() {
        st.queued.fetch_sub(len, Relaxed);
        return false;
    }
    true
}
```

### 片段 5：零自旋 `BlockHub` 唤醒中枢（List 直弹、Stream/Kafka 长轮询与事务暂停）

**源码位置**：`src/block.rs:L131-L137, L215-L241, L546-L591, L865-L914`（节选）

```rust
// --- 1. 全局原子门控与 MULTI/EXEC 期间的 pause/resume（src/block.rs） ---
static TOTAL_BLOCKED_WAITERS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[inline(always)]
pub fn has_blocked_waiters(_port: u16) -> bool {
    TOTAL_BLOCKED_WAITERS.load(Ordering::Relaxed) > 0
}

pub fn pause(&mut self) {
    self.paused_count += 1;
    self.sync_atomic_waiters_count();
}

pub fn resume(&mut self) -> Vec<(usize, Bytes)> {
    if self.paused_count > 0 {
        self.paused_count -= 1;
    }
    self.sync_atomic_waiters_count();
    if self.paused_count == 0 {
        // 事务完全结束后，把暂存的待唤醒 key 一次性取出并逐个触发通知。
        std::mem::take(&mut self.pending_notifies)
    } else {
        Vec::new()
    }
}

// --- 2. List 写后直弹与跨核 BLMOVE 预留唤醒（src/block.rs 节选） ---
match waiter.op {
    WaiterOp::Wake => {
        // 跨核 BLMOVE：先发空 Popped 唤醒连接协程，同时 reserved += 1 留住一个元素，
        // 防止后面的本地 BLPOP 等待者把刚推入的元素抢光。
        let _ = waiter
            .sender
            .send(BlockedListResult::Popped(key.clone(), Vec::new()));
        satisfied_clients.push(waiter.client_id);
        reserved += 1;
    }
    WaiterOp::Pop { pop_type, count } => {
        let popped = match pop_type {
            ListPopType::Left => table.lpop(key.as_ref(), count).ok(),
            ListPopType::Right => table.rpop(key.as_ref(), count).ok(),
        };
        if let Some(vals) = popped {
            if !vals.is_empty() {
                let count = Some(vals.len());
                // 在数据归属核当场把 LPOP/RPOP 记入 AOF 与主从复制流，保证与前置 PUSH 严格保序。
                propagate_served(
                    self.port,
                    &match pop_type {
                        ListPopType::Left => crate::resp::Command::Lpop {
                            key: key.clone(),
                            count,
                        },
                        ListPopType::Right => crate::resp::Command::Rpop {
                            key: key.clone(),
                            count,
                        },
                    },
                );
                let _ = waiter
                    .sender
                    .send(BlockedListResult::Popped(key.clone(), vals));
                satisfied_clients.push(waiter.client_id);
                if !table.exists(key.as_ref()) {
                    break;
                }
            } else {
                waiters.push_front(waiter);
                break;
            }
        } else {
            waiters.push_front(waiter);
            break;
        }
    }
    // ... WaiterOp::Move / WaiterOp::Movem
}

// --- 3. Stream 与 Kafka 长轮询零自旋唤醒（src/block.rs 节选） ---
pub fn notify_stream(&mut self, db: &mut crate::shard::ShardDb, key: &Bytes) {
    let cur_db = crate::connection::CURRENT_DB.get();
    let db_key = (cur_db, key.clone());
    if self.stream_waiters.contains_key(&db_key) {
        crate::shard::before_write(db, key);
    }
    if let Some(waiters) = self.stream_waiters.get_mut(&db_key) {
        // ...
        for (idx, waiter) in waiters.iter().enumerate() {
            if waiter.sender.is_disconnected() {
                satisfied.push(idx);
                continue;
            }
            if waiter.is_cross_shard {
                // 跨核 XREAD 与 Kafka Fetch 长轮询共用此分支：发一个轻量信号即可唤醒挂起协程重读。
                let _ = waiter.sender.send(BlockedStreamResult::CrossShard);
                satisfied.push(idx);
                continue;
            }
            // ... 单核 XREAD/XREADGROUP 先复查 ACL，再就地 execute_local_command 回传结果
        }
    }
}
```

### 片段 6：ACL 位图权限检查、常数时间 SHA-256 认证与键/频道匹配

**源码位置**：`src/acl.rs:L62-L122, L305-L333, L607-L624`

```rust
// --- 1. 常数时间比对与 8 × u64 命令权限位图（src/acl.rs） ---
/// 常数时间字节比对：逐字节异或再或到累加器，避免短路返回泄露密码哈希前缀匹配耗时。
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// 在有序静态命令表 COMMANDS（473 条）中二分查找命令下标，不分配内存。
pub fn command_index(name: &str) -> Option<usize> {
    COMMANDS
        .binary_search_by(|c| {
            c.name
                .bytes()
                .cmp(name.bytes().map(|b| b.to_ascii_lowercase()))
        })
        .ok()
}

/// 每条命令占 1 bit，8 个 u64（64 字节）即可覆盖全部 473 条命令。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandSet([u64; WORDS]);

impl CommandSet {
    fn get(&self, i: usize) -> bool {
        (self.0[i / 64] >> (i % 64)) & 1 == 1
    }

    fn set(&mut self, i: usize, on: bool) {
        if on {
            self.0[i / 64] |= 1 << (i % 64);
        } else {
            self.0[i / 64] &= !(1 << (i % 64));
        }
    }
}

// --- 2. 命令权限判定（含 NO_AUTH 豁免、容器子命令展开与 +select|0 首参数规则） ---
pub fn can_execute_command_with_first_arg(
    &self,
    cmd_name: &str,
    first_arg: Option<&[u8]>,
) -> bool {
    let Some(i) = command_index(cmd_name) else {
        return self.all_commands;
    };
    let c = &COMMANDS[i];
    if c.no_auth || self.all_commands {
        return true;
    }
    if c.subs.0 == c.subs.1 {
        if self.commands.get(i) {
            return true;
        }
        if let Some(arg) = first_arg
            && !self.first_arg_rules.is_empty()
        {
            return self
                .first_arg_rules
                .iter()
                .any(|(idx, a)| *idx == i && a.as_bytes().eq_ignore_ascii_case(arg));
        }
        return false;
    }
    // 仅传容器名（如 "config"）时，要求除 |help 外的所有子命令均被放行。
    (c.subs.0..c.subs.1).all(|j| {
        let j = j as usize;
        self.commands.get(j) || COMMANDS[j].name.ends_with("|help")
    })
}

// --- 3. 频道与键权限校验（src/acl.rs） ---
pub fn can_access_channel(&self, channel: &[u8], is_pattern: bool) -> bool {
    self.all_channels
        || self.channel_patterns.iter().any(|p| {
            // 遵循 Redis 规范：PSUBSCRIBE 模式必须与规则字面相等；PUBLISH/SUBSCRIBE 走 Glob。
            if is_pattern {
                p.as_bytes() == channel
            } else {
                crate::pubsub::glob_match(p.as_bytes(), channel)
            }
        })
}

pub fn can_access_key(&self, key: &[u8], need: u8) -> bool {
    self.all_keys
        || self.key_patterns.iter().any(|p| {
            // 某一条规则必须同时满足所需读写位（KEY_READ / KEY_WRITE）且 Glob 命中 key。
            p.perm & need == need && crate::pubsub::glob_match(p.pattern.as_bytes(), key)
        })
}
```

### 片段 7：`rustls` mTLS 配置、异步握手与 `SIGHUP` 证书热重载

**源码位置**：`src/tls.rs:L104-L189, L261-L355, L830-L846`

```rust
// --- 1. 根据 tls-auth-clients 组装单向 TLS 或双向 mTLS ServerConfig（src/tls.rs） ---
fn server_config_from(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    ca_certs: Option<Vec<CertificateDer<'static>>>,
    auth_clients: TlsAuthClients,
) -> Result<Arc<ServerConfig>, String> {
    let config = match (ca_certs, auth_clients) {
        (Some(roots_der), TlsAuthClients::Yes | TlsAuthClients::Optional) => {
            let mut roots = rustls::RootCertStore::empty();
            for ca in roots_der {
                roots
                    .add(ca)
                    .map_err(|e| format!("Invalid CA certificate: {}", e))?;
            }
            let builder = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots));
            let builder = if auth_clients == TlsAuthClients::Optional {
                // optional 模式：提供证书则必须验签通过，未提供也允许建连。
                builder.allow_unauthenticated()
            } else {
                builder
            };
            let verifier = builder
                .build()
                .map_err(|e| format!("Failed to build client cert verifier: {}", e))?;
            ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|e| format!("Failed to create rustls ServerConfig: {}", e))?
        }
        _ => ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| format!("Failed to create rustls ServerConfig: {}", e))?,
    };

    Ok(Arc::new(config))
}

// --- 2. monoio 异步 TLS 握手状态机（src/tls.rs） ---
pub async fn handshake_monoio(
    &mut self,
    stream: &mut monoio::net::TcpStream,
) -> io::Result<()> {
    let mut read_buf = vec![0u8; 4096];
    while self.conn.is_handshaking() {
        while self.conn.wants_write() {
            let mut out = Vec::new();
            self.conn.write_tls(&mut out)?;
            if !out.is_empty() {
                let (res, _) = stream.write_all(out).await;
                res?;
            }
        }
        if self.conn.wants_read() {
            let (res, returned) = stream.read(read_buf).await;
            read_buf = returned;
            let n = res?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "TLS handshake EOF",
                ));
            }
            // 客户端常把第一条命令紧跟在 Finished 后面一起发来：
            // 必须循环把这 n 字节全部喂给 rustls，解出的早到明文会留在 rustls 缓冲区等首次 read_plain 取走。
            let mut slice = &read_buf[..n];
            while !slice.is_empty() {
                self.conn.read_tls(&mut slice)?;
                self.conn.process_new_packets().map_err(tls_error)?;
            }
        }
    }
    while self.conn.wants_write() {
        let mut out = Vec::new();
        self.conn.write_tls(&mut out)?;
        if !out.is_empty() {
            let (res, _) = stream.write_all(out).await;
            res?;
        }
    }

    Ok(())
}

// --- 3. SIGHUP 触发全端口证书热重载（src/tls.rs） ---
pub fn reload_all_tls_runtimes() {
    let runtimes: Vec<(u16, Arc<parking_lot::RwLock<TlsRuntimeState>>)> = {
        let map = TLS_RUNTIMES.lock();
        map.iter().map(|(&p, rt)| (p, rt.clone())).collect()
    };
    for (port, rt_lock) in runtimes {
        let mut rt = rt_lock.write();
        if rt.cert_file.is_none() || rt.key_file.is_none() {
            continue;
        }
        match rt.rebuild_server_config() {
            Ok(()) => {
                crate::log_notice!("Reloaded TLS certificates on port {} (SIGHUP)", port);
            }
            Err(e) => {
                // 新证书解析或私钥校验失败时保留旧的 ServerConfig，绝不中断现有服务。
                crate::log_warning!(
                    "Failed to reload TLS certificates on port {} (keeping previous config): {}",
                    port,
                    e
                );
            }
        }
    }
}
```

### 片段 8：优雅关停的 `enter_batch` / `quiesce` 静默排空与全核排空屏障

**源码位置**：`src/shutdown.rs:L115-L187, L293-L303`

```rust
// --- 1. 缓存行对齐在途批计数 + Dekker 静默排空（src/shutdown.rs） ---
static QUIESCING: AtomicBool = AtomicBool::new(false);
const INFLIGHT_SLOTS: usize = 256;
// 每个核只写自己对应的 CachePadded 槽位，常规命令批零跨核缓存行争用。
static INFLIGHT: [crate::mailbox::CachePadded<AtomicUsize>; INFLIGHT_SLOTS] =
    [const { crate::mailbox::CachePadded(AtomicUsize::new(0)) }; INFLIGHT_SLOTS];

pub struct BatchGuard(usize);

impl Drop for BatchGuard {
    fn drop(&mut self) {
        INFLIGHT[self.0].fetch_sub(1, Ordering::SeqCst);
    }
}

#[inline]
pub fn enter_batch(shard: usize) -> Option<BatchGuard> {
    let slot = shard % INFLIGHT_SLOTS;
    // Dekker 协议左半边：先 SeqCst 递增在途计数，再 SeqCst 检查 QUIESCING；
    // 与 quiesce 的“先写 QUIESCING 再读 INFLIGHT”对称，确保双方不会互相漏看。
    INFLIGHT[slot].fetch_add(1, Ordering::SeqCst);
    if QUIESCING.load(Ordering::SeqCst) {
        INFLIGHT[slot].fetch_sub(1, Ordering::SeqCst);
        return None;
    }
    Some(BatchGuard(slot))
}

pub async fn quiesce(own: usize, timeout: std::time::Duration) {
    // Dekker 协议右半边：先拒绝所有新命令批，再等待在途批数降到 <= own（保留关停者自己）。
    QUIESCING.store(true, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let busy: usize = INFLIGHT.iter().map(|c| c.load(Ordering::SeqCst)).sum();
        if busy <= own {
            return;
        }
        if std::time::Instant::now() >= deadline {
            crate::log_warning!(
                "Shutdown: {} command batch(es) still running after {:?}; saving anyway.",
                busy - own,
                timeout
            );
            return;
        }
        monoio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

pub fn unquiesce() {
    QUIESCING.store(false, Ordering::SeqCst);
}

// --- 2. 全核排空屏障（src/shutdown.rs） ---
static SHARDS_DRAINED: AtomicUsize = AtomicUsize::new(0);

pub fn mark_shard_drained() {
    SHARDS_DRAINED.fetch_add(1, Ordering::SeqCst);
}

/// 所有核的客户端均已排空后返回 true，此时不会再产生新的跨核邮箱请求，各核方可安全退出事件循环。
pub fn all_shards_drained(num_shards: usize) -> bool {
    SHARDS_DRAINED.load(Ordering::SeqCst) >= num_shards
}
```

---

## 三、动手验证

```bash
# 1. 运行 Pub/Sub 单元测试（存在位图、RESP2/RESP3 帧、字节级慢订阅者限流、SPUBLISH）
cargo test --lib pubsub::tests

# 2. 运行 BlockHub 单元测试（pause/resume、BLPOP 去重、BLMOVE 级联、Wake 预留、ZSet/Stream 唤醒）
cargo test --lib block::tests

# 3. 运行 ACL 单元测试（SHA-256 哈希、命令类别位图、键/频道规则、首参数限制、aclfile 原子落盘）
cargo test --lib acl::tests

# 4. 运行 TLS 单元测试（自签证书、PEM/DER 加载、集群总线 ChainOnlyVerifier、mTLS 与热重载）
cargo test --lib tls::tests

# 5. 运行优雅关停单元测试（enter_batch/quiesce 排空、启动加载快退、排空屏障、sd_notify）
cargo test --lib shutdown::tests

# 6. 运行 Pub/Sub 与 TLS 端到端集成测试
cargo test --test e2e_pubsub
cargo test --test e2e_tls
```
