# 第 7 章：集群、选主与在线扩缩容

> **本章回答的问题**
>
> 1. 集群元数据怎样让各个核都能读到，又不需要加锁？
> 2. 节点之间怎样通过 Gossip 发现故障、选出新主，又怎样避免脑裂？
> 3. 原子槽迁移（ASM）怎样在多个核上分步拍快照，并控制发送速度？
> 4. 迁移的最后一步怎样暂停写入、完成交接，保证不丢数据？
>
> **配套阅读**：建议先读[博客第 5 篇](../blog/zh-CN/05-cluster-ha-and-live-autoscaling.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/cluster.rs`（约 5,440 行）：16384 哈希槽视图、Cluster Bus（`port + 10000` 明文/TLS）Gossip 心跳、`PFAIL`/`FAIL` 仲裁、纪元冲突裁决、自动/手动故障转移、内置 Sentinel 兼容发现（`cluster-replica-votes`）、持久化总线链路与分片 Pub/Sub
> - `src/asm.rs`（约 2,930 行）：Redis 8.4 风格原子槽迁移（`CLUSTER MIGRATION`）源端/目标端完整状态机、多核协作点快照与增量流过滤、亚毫秒级写暂停交接、双位图隐身隔离与后台渐进式 `TRIMSLOTS`

---

## 一、文件职责与完整流程

Rudis 的分布式集群采用**控制面与数据面分离**的线程模型：客户端数据面依然跑在每核一个的 `monoio` 单线程异步事件循环上，而 Cluster Bus 的 Gossip 心跳、故障检测和选主投票运行在独立的阻塞操作系统线程组上，两边通过按基准端口索引的全局 `ClusterHub` 协同。为杜绝死锁，源码在多处严格遵守一条锁序铁律：**绝不在持有 `nodes` 锁时去申请 `my_slots` 锁**，凡需同时访问两者，必先读完或克隆 `my_slots` 释放锁后再锁 `nodes`。

### 1. `src/cluster.rs` 做了什么？

`src/cluster.rs` 管理单节点的完整集群拓扑、故障自愈与跨节点通信，按职责可分为五个环节：

1. **多核单跳重定向与零锁热路径判断**：在集群模式下，Rudis 为每个 Shard 核开放连续客户端端口（`port + shard_id`），并在 Gossip 里通告自身核数 `shards`。任何节点在返回 `-MOVED` 或 `CLUSTER SLOTS` 时，都会直接算出目标槽对应的精确核端口，让客户端一步直达目标机器的目标核，省去落地后再跨核转发的一跳。由于几乎每条带 Key 命令都要判断「当前是否启用了集群」，`has_active_cluster` 用线程本地（TLS）缓存加全局世代号把热路径优化成了纯本地内存读，避免多核争抢全局 `RwLock`。
2. **Cluster Bus 心跳与 `PFAIL` / `FAIL` 仲裁**：后台 `cluster-tick` 线程每 100 毫秒唤醒一次，检查出站链路缓冲上限与连接存活，每 500 毫秒触发一轮 `cluster_bus_tick`：将已知节点按 64 个一组并发扇出 `PING + GOSSIP` 心跳，防止单个死节点卡死整轮探测。超过 `cluster-node-timeout` 未回 `PONG` 的节点被记为主观下线（`PFAIL`）并随 Gossip 扩散；当收集到达到法定人数（`failure_quorum`）的 `PFAIL` 报告时，升级为客观下线（`FAIL`）并全网广播。
3. **内置 Sentinel 模式与自动/手动故障转移**：默认要求至少 3 个持槽主节点参与仲裁；当开启 `cluster-replica-votes yes` 且主节点少于 3 个时，所有节点（含副本）都获得投票权，让小规模单分片架构无需额外部署独立 Sentinel 进程即可自动选主自愈。副本一旦检测到主节点 `FAIL`，就通过原子标志抢占启动独立选举线程：先校验自身数据有效性，再按复制偏移量排名错峰退避（数据越新等待越短），递增纪元后向所有存活投票者发送 `FAILOVER_AUTH_REQUEST`。拿到过半数赞成票后，停止旧复制并晋升为主、接管旧主槽位、全网广播 `FAILOVER_ANNOUNCE`，同时写入 `switch_master_events` 队列由 Shard 0 向 Pub/Sub `+switch-master` 频道推送切换事件。
4. **纪元冲突裁决与少数派隔离**：每当收到对端的槽位声明，`claim_slots` 按 `config_epoch` 裁决归属——高纪元胜出，平局时原持有者胜出；若本节点是副本且发现旧主已丢光所有槽位，会自动追随接管槽位的新主。同时，`update_cluster_state` 执行少数派隔离（Minority Rule）：当持槽主节点能连通的投票者不足半数时，立即置 `cluster_down = true` 拒绝写入并唤醒所有阻塞命令返回 `-CLUSTERDOWN`；网络恢复后还会等待 `rejoin_delay` 冷却窗口，给集群留出时间通告「你已被故障转移」，防止脑裂旧主误收写入。
5. **持久化总线链路与分片 Pub/Sub**：维护每个对等节点的入站/出站持久化 TCP 链路（`OutboundLink`/`InboundLink`），支持 `cluster-link-sendbuf-limit` 缓冲超限断链，在 `MULTI/EXEC` 期间通过 RAII 守卫延迟刷新出站缓冲，并负责跨节点 `PUBLISH`/`SPUBLISH` 消息广播。

### 2. `src/asm.rs` 做了什么？

传统 `CLUSTER SETSLOT` + `MIGRATE` 需要逐 Key 迁移，不仅吞吐低，还会在迁移期间触发大量客户端 `ASK` 重定向。`src/asm.rs` 实现了 Redis 8.4 风格的 **Atomic Slot Migration（ASM，`CLUSTER MIGRATION`）**，以槽区间为单位把迁移收拢为一条单连接流水线：

1. **目标端发起与隐身导入**：运维在目标节点执行 `CLUSTER MIGRATION IMPORT <s1> <e1> ...` 后，目标端校验槽位并创建 `Task`，通过 TCP 连接源节点完成 `AUTH` 并发送 `CLUSTER SYNCSLOTS START`。源端确认 `+OK` 后，目标端先把这些导入中槽位登记进全局 16384 位原子位图 `IMPORTING_BITS`（常态下一次 `Relaxed` 原子读即可短路放行，零热路径损耗），让导入中的槽位在接管前对客户端完全隐身、不触发过期也不参与淘汰，并同步通知自身副本。
2. **源端零停顿多核快照与实时流过滤**：源端 `run_migrate_source` 在不阻塞正常客户端读写的前提下，轮询向每个 Shard 发送 `AsmDumpStep` 逐片拉取目标槽的点快照并写入迁移连接（豁免普通副本输出缓冲限制，但用 64 MiB `MIGRATION_SNAPSHOT_AHEAD` 背压限速）。快照拍完后注入 `SNAPSHOT-EOF`，接着把快照期间积压的实时写流经 `filter_stream` 过滤（只放行命中迁移槽位或事务/函数指令）推送给目标端，并以 `BUFFER-EOF` 收尾。
3. **亚毫秒级写暂停与原子交接**：当目标端追平增量流、积压字节降到 1 MiB（`HANDOFF_MAX_LAG_BYTES`）以内时，向源端发出 `CLUSTER SYNCSLOTS PAUSE`。源端立即调用 `pause_slots` 挂起目标槽的新写入，自旋加微休眠等待所有已越过门禁的在途写完成且各核复制流全部刷出，随后写入 `STREAM-EOF` 并立刻注销迁移流（防止后续本地删旧键反向同步给目标端）。目标端收到 `STREAM-EOF` 后进入 `Takeover`：提升配置纪元、原子接管槽位、广播全网配置、解除隐身对外服务，最后向源端发送 `DONE` 并等待 `ACK` 闭环。源端收到 `DONE` 后放弃旧槽、解除写暂停（被挂起的客户端立刻收到 `-MOVED` 转向新主）。
4. **后台渐进式 `TRIMSLOTS` 清理**：交接完成后，源节点不能一次性删几百万个残留旧键（那样会把单核 `monoio` 事件循环卡死）。`run_trim_shard` 先把待清理槽位记入 `TRIMMING_BITS` 位图，在删任何键前向 AOF 与副本写入一条紧凑的 `TRIMSLOTS RANGES`（避免百万条 `DEL` 撑爆复制积压缓冲），随后按每批 4,096 步（开启限速时 256 步）在单核上渐进删键并在每批后主动让出调度权；最后一个完成清理的 Shard 通过原子计数归零触发收尾。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/cluster.rs:L128-L134` | `ClusterNodeInfo::port_for_slot` | 计算目标槽在多核对端上的精确核端口，实现单跳重定向 |
| `src/cluster.rs:L537-L552` | `has_active_cluster` | 基于 TLS + 世代号的无锁集群启用快判 |
| `src/cluster.rs:L946-L1092` | `ClusterHub::claim_slots` | 按配置纪元裁决槽位归属、剥夺低纪元槽、自动追随新主或清理脏键 |
| `src/cluster.rs:L1540-L1572` | `ClusterHub::ping_frame` | 组装 Gossip 心跳帧（刻意按「先纪元后槽位」顺序读，防反抢空槽） |
| `src/cluster.rs:L3512-L3723` | `ClusterHub::start_election` | 副本自动故障转移：按偏移排名错峰退避、拉票、晋升并广播接管 |
| `src/cluster.rs:L5344-L5375` | `update_cluster_state` | 少数派隔离（`cluster_down`）、`rejoin_delay` 与 16384 槽全覆盖检查 |
| `src/cluster.rs:L5392-L5504` | `cluster_bus_tick` | 每 500ms 64 并发心跳扇出、`PFAIL`/`FAIL` 更新与自动选主触发 |
| `src/asm.rs:L844-L964` | `run_trim_shard` | 写 `TRIMSLOTS RANGES` 并以协作式微批渐进删除已移交槽位的残留旧键 |
| `src/asm.rs:L1618-L2107` | `run_migrate_source` | ASM 源端全流程：多核点快照、64 MiB 背压、写暂停排空与交接 |
| `src/asm.rs:L2161-L2243` | `run_import` | ASM 目标端全流程：建连同步、回放快照与增量流、发 `PAUSE`、原子接管 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`has_active_cluster` — 线程本地世代缓存消除跨核锁竞争

**源码位置**：`src/cluster.rs:L508-L568`

```rust
// 全局世代号：每当有新 ClusterHub 注册进全局表，就原子加 1（Release）。
static CLUSTER_HUBS_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

// thread_local! 为每个 OS 线程（每个 Shard 核）分配一份私有静态缓存，
// `const { ... }` 是 Rust 常量初始化语法，零运行时首次初始化开销。
// 元组里存着 (上次同步时的世代号, 本线程缓存的端口到 ClusterHub 映射列表)。
thread_local! {
    static CLUSTER_HUBS_TLS: std::cell::RefCell<(u64, Vec<(u16, Arc<ClusterHub>)>)> =
        const { std::cell::RefCell::new((u64::MAX, Vec::new())) };
}

// 每条带 Key 命令的热路径都会调用：稳态下完全不碰全局 RwLock，消除多核缓存行乒乓。
#[inline]
pub fn has_active_cluster(port: u16) -> bool {
    CLUSTER_HUBS_TLS.with(|cache| {
        // Acquire 与写入端的 Release 配对，保证看到新世代号时也能看到新插入的 Hub。
        let gen_now = CLUSTER_HUBS_GEN.load(Ordering::Acquire);
        let mut c = cache.borrow_mut();
        // 只有集群配置变化导致世代号递增时，才回退抢一次全局读锁刷新本地快照。
        if c.0 != gen_now {
            let hubs = CLUSTER_HUBS.read();
            c.1 = hubs.iter().map(|(p, h)| (*p, h.clone())).collect();
            c.0 = gen_now;
        }
        // 单进程通常只有 1 个基准端口，线性查 Vec 只需 1 次整数比较，比 HashMap 更快。
        if let Some((_, hub)) = c.1.iter().find(|(p, _)| *p == port) {
            hub.has_nodes.load(Ordering::Relaxed) || hub.cluster_enabled.load(Ordering::Relaxed)
        } else {
            HAS_ACTIVE_CLUSTER.load(Ordering::Relaxed)
        }
    })
}
```

### 片段 2：`ClusterHub::claim_slots` — 纪元裁决与防脑裂读取顺序

**源码位置**：`src/cluster.rs:L946-L1004`

```rust
pub fn claim_slots(&self, id: &str, epoch: Option<u64>, slots: Vec<(u16, u16)>) {
    self.resolve_config_epoch_collision(id, epoch);
    // 严格读取顺序：必须先读 my_slots，再读 config_epoch！
    // 因为本节点 take_slot() 是「先升纪元、再拿槽」；如果反过来读，可能拼出「旧纪元 + 新槽位」，
    // 导致外部一条旧消息误把我们刚拿到的槽位抢走。
    // （注意 ping_frame 里顺序正好相反，是为了防「删前旧槽 + 删后新纪元」反抢别人槽位。）
    // 同时遵循锁序铁律：先克隆 my_slots 并释放其读锁，后面再去拿 nodes 写锁，绝不嵌套。
    let my_slots = self.my_slots.read().clone();
    let my_epoch = self.config_epoch.load(Ordering::SeqCst);
    let mut lost: Vec<u16> = Vec::new();
    let master_addr = {
        let mut nodes = self.nodes.write();
        // `let Some(node) = ... else { return; };` 是 Rust 的 let-else 提前返回语法，减少嵌套。
        let Some(node) = nodes.get(id) else { return; };
        if let Some(e) = epoch {
            self.current_epoch.fetch_max(e, Ordering::SeqCst);
        }
        // 忽略比已知纪元还老的乱序 Gossip 消息。
        let epoch = match epoch {
            Some(e) if e < node.config_epoch => return,
            Some(e) => e,
            None => node.config_epoch,
        };
        // 找出所有被「纪元 >= 本次声明」的节点（含本节点自身）占有的槽：平局时原持有者胜出。
        let mut newer = vec![false; crate::router::NUM_SLOTS];
        let mut mark = |ranges: &[(u16, u16)]| {
            for &(s, e) in ranges {
                newer[s as usize..=e as usize].fill(true);
            }
        };
        for (other, n) in nodes.iter() {
            if other != id && n.config_epoch >= epoch { mark(&n.slots); }
        }
        if my_epoch >= epoch { mark(&my_slots); }
        // flat_map 把区间列表展开成单个槽号流，过滤出本次真正胜出可接管的槽集合。
        let accepted: Vec<u16> = slots.iter().flat_map(|&(s, e)| s..=e)
            .filter(|&slot| !newer[slot as usize]).collect();
        // 剥夺所有低纪元对等节点对这些胜出槽的持有权。
        for (other, n) in nodes.iter_mut() {
            if other != id && n.config_epoch < epoch {
                remove_slots(&mut n.slots, &accepted);
            }
        }
        // ... 若本节点是副本且旧主丢光了所有槽，记录新主地址准备自动追随 ...
        // ... 记录本节点丢失的槽位 lost，更新该节点 config_epoch 与 slots ...
    };
    // 离开大括号释放 nodes 写锁后，再安全更新 my_slots、唤醒阻塞客户端或安排后台清理脏键。
}
```

### 片段 3：`cluster_bus_tick` — 作用域线程并发心跳扇出与故障转移触发

**源码位置**：`src/cluster.rs:L5450-L5499`

```rust
// 每批最多 64 个对等节点并发发心跳，避免大集群瞬时开过多线程，也防止单个死节点拖慢整轮探测。
for batch in peers.chunks(64) {
    for (id, ..) in batch {
        if let Some(node) = hub.nodes.write().get_mut(id) {
            node.ping_sent = now;
        }
    }
    // std::thread::scope（作用域线程）：保证所有子线程在闭包返回前全部 join 结束。
    // 因此子线程可以直接借用当前栈帧里的 &batch、&exchange 等局部变量，
    // 不像 std::thread::spawn 那样要求 'static 所有权和反复 clone，零拷贝且编译期安全。
    let results: Vec<bool> = std::thread::scope(|scope| {
        let handles: Vec<_> = batch
            .iter()
            .map(|(id, ip, _port, cport)| scope.spawn(|| exchange(id, ip, *cport)))
            .collect();
        handles.into_iter().map(|h| h.join().unwrap_or(false)).collect()
    });
    for ((id, ..), success) in batch.iter().zip(results) {
        if success {
            // 收到 PONG：刷新存活时间戳，清除主观/客观下线标记与本地 PFAIL 报告。
            if let Some(node) = hub.nodes.write().get_mut(id) {
                node.pong_recv = now;
                node.link_state = "connected".to_string();
                node.fail = FailState::Ok;
            }
            if let Some(reports) = hub.pfail_reports.write().get_mut(id) {
                reports.remove(&hub.my_id());
            }
        } else {
            // 探测失败：检查是否超过 node-timeout 标记 PFAIL，达到法定人数则升级 FAIL 并广播。
            note_unreachable(hub, id, now, quorum, replicas_vote);
        }
    }
}
// 检查少数派隔离（cluster_down）与 16384 槽全覆盖状态。
update_cluster_state(hub, now);
// 若本节点是副本且主节点已 FAIL 且仍持有槽位，用原子 swap(true) 抢占唯一选举资格，
// 防止 500ms 后的下一次 tick 重复派生第二个选举线程。
if should_elect && !hub.election_in_progress.swap(true, Ordering::SeqCst) {
    let hub_election = hub.clone();
    std::thread::spawn(move || { hub_election.start_election(); });
}
```

### 片段 4：`run_migrate_source` — 多核协作点快照与 64 MiB 背压

**源码位置**：`src/asm.rs:L1832-L1897`（节选，部分语句为便于阅读合并成一行）

```rust
// pending 存放尚未拍完迁移槽点快照的 Shard 编号列表；轮询逐片拉取，绝不长时间锁死任何核。
while !pending.is_empty() {
    let mut next = Vec::with_capacity(pending.len());
    for sid in pending {
        // 本核直接借用本地 ShardDb 拍一小片快照；远程核通过无锁跨核邮箱发 AsmDumpStep 请求，
        // 附带一次性 bounded(1) 回传通道等待该核在命令间隙回传一小片字节。
        let step = if sid == router.shard_id {
            crate::shard::migration_image_step(&router.local_db.borrow(), client_id, delay_us > 0)
        } else {
            let (tx, rx) = flume::bounded(1);
            let _ = router.senders[sid].send(ShardMessage::AsmDumpStep {
                task: client_id, one_key: delay_us > 0, responder: tx,
            });
            rx.recv_async().await.unwrap_or_else(|_| Err("a shard is gone".to_string()))
        };
        let (piece, done, keys) = match step { ... };
        if !piece.is_empty() {
            // 快照字节走 send_bytes_unlimited，豁免普通副本输出缓冲限制，
            // 避免大槽快照触发 client-output-buffer-limit 误断连。
            rep.send_bytes_unlimited(&piece);
        }
        if !done { next.push(sid); }
    }
    pending = next;
    // 每轮拉完所有未完成分片的一小片后主动让出单核事件循环，保证正常客户端请求低延迟。
    crate::mailbox::yield_now().await;
    // 64 MiB 背压循环：如果网络发送速度跟不上拍快照速度，暂停拉取，
    // 同时用非阻塞 try_recv() 实时响应 CLUSTER MIGRATION CANCEL 取消信号。
    loop {
        if let Ok(reason) = cancel_rx.try_recv() { fail(State::Canceled, &reason); return; }
        if rep.snapshot_bytes_queued() <= MIGRATION_SNAPSHOT_AHEAD { break; }
        monoio::time::sleep(Duration::from_millis(1)).await;
    }
}
```

### 片段 5：`run_migrate_source` 交接闭环 — 写暂停、排空在途写与防删键回流

**源码位置**：`src/asm.rs:L2051-L2105`

```rust
// 1. 收到目标端 PAUSE 后立刻关闭目标槽的写入门禁：新来的写请求将被挂起等待交接完成。
//    外层还有 RAII 守卫 SourceGuard，无论后续超时、失败还是 panic，离开作用域都会自动解除暂停。
pause_slots(port, &task_id, &ranges);
let started = std::time::Instant::now();
pause_started = Some(started);
// 2. 等待两件事同时清零：
//    - 所有在关门前一瞬间已经放行的在途写命令执行完毕（writes_running() == 0）；
//    - 所有 Shard 核上的复制流缓冲都已刷进全局有序流（streams_flushed）。
let mut spins = 0u8;
while crate::connection::writes_running() > 0
    || !crate::replication::streams_flushed(port, router.num_shards)
{
    if started.elapsed() > pause_timeout() { break; }
    // 前 8 轮先轻量 yield_now() 争取微秒级完成；若仍有慢命令再退避到 100 微秒休眠省 CPU。
    if spins < 8 { spins += 1; crate::mailbox::yield_now().await; }
    else { monoio::time::sleep(Duration::from_micros(100)).await; }
}
// 超过写暂停上限直接中止交接，由 SourceGuard 恢复源端写入，绝不无限期卡死业务。
if started.elapsed() >= pause_timeout() {
    fail(State::Failed, "Write pause timeout (state: handoff)");
    return;
}
// 3. 向流末尾写入 STREAM-EOF，并立刻注销 migration 流：
//    这一步至关重要——必须保证后续源端后台 TRIMSLOTS 删除旧键时，删键流绝不会再发给目标端！
repl.append_migration(client_id, &syncslots(&[b"STREAM-EOF"]));
repl.unregister_migration(client_id);
tasks.set_state(&task_id, State::StreamDone);
stream_ended = true;
```

---

## 三、动手验证

```bash
# 1. 运行集群核心单元测试（纪元冲突、选主、少数派隔离、域名宣告等）
cargo test --lib cluster::tests

# 2. 运行 ASM 解析、位图、输入缓冲与 trim 单元测试
cargo test --lib asm::tests

# 3. 运行端到端集群集成测试（Gossip、故障检测、自动故障转移、多核单跳重定向与在线迁移）
cargo test --test e2e_cluster

# 4. 针对性验证故障转移与脑裂保护关键用例
cargo test --lib cluster::tests::test_election_needs_data_and_a_majority_of_masters
cargo test --lib cluster::tests::test_a_master_in_a_minority_marks_the_cluster_down
cargo test --lib cluster::tests::test_masters_with_the_same_config_epoch_break_the_tie
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **高危待修** | `src/asm.rs:L1477-L1487`, `L1676`, `L2322` | `LinkShutdown::drop` 声明早于 `stream.into_split()`，按逆序析构时底层 `fd` 可能已被 `close()` 并被新连接复用，随后 `unsafe { libc::shutdown(self.0, SHUT_RDWR) }` 可能误杀无关连接 |
| **高危待修** | `src/cluster.rs:L4816`, `L4843-L4845`, `L3560-L3562` | 投票纪元 `last_vote_epoch` 先 `load` 检查再 `store` 存在 TOCTOU 竞态，并发拉票时可能在同一纪元投出两票，破坏单纪元唯一选主不变量 |
| **高危待修** | `src/cluster.rs:L1735-L1780` | `save_config_async` 与 `broadcast_config` 的 `fetch_add` + `store(2)` 状态机存在并发竞态，可能导致状态永久卡在 `2` 且无工作线程运行，后续异步落盘与广播全部静默跳过 |
| **高危待修** | `src/cluster.rs:L4466-L4481` | 未认证 Cluster Bus 的 `PUB`/`SPUB` 帧长度校验 `ch_len + msg_len` 未用 `checked_add`，恶意超大长度可在 Debug 模式溢出 panic、Release 模式回绕绕过 64 MiB 上限并越界 panic |
| **中危待修** | `src/cluster.rs:L822`, `L1788`, `L2111`, `L3071` | 4 处对端地址拼接绕过了 `peer_addr()`，纯 IPv6 或域名集群下会解析失败并静默丢弃 `FAIL`/`FAILOVER`/`MEET` 广播 |
| **中危待修** | `src/cluster.rs:L597`, `L3855` | `port + 10000` 未检查 `u16` 溢出，监听端口 `> 55535` 时 Debug 模式 panic、Release 模式回绕到低端口 |
| **中危待修** | `src/cluster.rs:L3674-L3688` | `cluster_reset` 未清空 `slot_states`、`forgotten`、`outbound_links`/`inbound_links` 与 `has_nodes`，且 `HARD` 重置未清零 `last_vote_epoch` |
| **中危待优化** | `src/cluster.rs:L4127-L4136`, `L5361-L5378` | `cluster_bus_tick` 未复用持久链路且每次 TLS 拨号从磁盘重建 `rustls::ClientConfig`，大集群下带来额外磁盘与握手开销 |
| **低危待清理** | `src/asm.rs:L891-L953` | `run_trim_shard` 硬编码最多扫描 4 轮，若期间哈希表重排导致仍有残余键，会静默退出并遗留孤儿 Key |
| **低危待补齐** | `src/cluster.rs:L2030`, `L2805` | `CLUSTER INFO` 的消息收发计数与 `CLUSTER SHARDS` 的 `replication-offset` 仍硬编码为 `0` |
