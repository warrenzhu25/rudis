# 第 7 章：集群、选主与在线扩缩容（Cluster、内置 Sentinel 与 ASM 原子槽迁移）

在前几章中，我们走完了单节点内的全链路：从网络收包、跨核无锁路由，到 40 字节压缩存储与主从复制。但当业务规模超出单机内存上限，或需要机房级高可用（HA）与在线水平扩缩容时，单节点架构就必须演进为多节点分布式集群。

本章深入剖析 Rudis 分布式控制面的两大核心模块：
- **`src/cluster.rs`（5,436 行）**：负责 16384 哈希槽视图、基于 Cluster Bus（`port + 10000`，支持明文/TLS）的 Gossip 心跳与故障检测（`PFAIL`/`FAIL`）、纪元冲突解决（`config_epoch`）、自动/手动故障转移选举、**内置 Sentinel 兼容发现接口（`cluster-replica-votes`）**，以及持久化集群链路（`OutboundLink`/`InboundLink`）与分片 Pub/Sub 广播。
- **`src/asm.rs`（2,925 行）**：实现 Redis 8.4 风格的 **Atomic Slot Migration（ASM，`CLUSTER MIGRATION`）**——以槽范围为单位，通过「增量点快照 + 实时写流过滤 + 短暂写暂停交接 + 后台渐进式 `TRIMSLOTS`」实现零 `ASK` 重定向风暴的在线扩缩容。

---

## 1. 模块地图与调用全景

### 1.1 集群控制面与数据面全景

Rudis 的集群采用**控制面与数据面分离**的线程模型：客户端数据面跑在每核一个的 `monoio` 异步事件循环上；而 Cluster Bus（Gossip、心跳、选举投票）运行在独立的阻塞 OS 线程组上，通过全局 `CLUSTER_HUBS` 与无锁/细粒度读写锁协同。

```text
                       ┌─────────────────────────────────────────────────────────────┐
                       │                ClusterHub (per base_port)                   │
                       │  ├─ 槽视图: my_slots / nodes / slot_states / slots_default  │
                       │  ├─ 纪元与选主: current_epoch / config_epoch / last_vote    │
                       │  ├─ 故障检测: pfail_reports / cluster_down / coverage_down  │
                       │  ├─ 内置 Sentinel: replica_votes / switch_master_events     │
                       │  └─ 持久总线链路: outbound_links / inbound_links / pubsub   │
                       └──────────┬──────────────────────────┬───────────────────────┘
                                  │                          │
        ┌─────────────────────────▼──────────┐    ┌──────────▼─────────────────────────┐
        │   Cluster Bus 后台线程组 (OS 线程)  │    │    Shard 0..N 数据面 (monoio)      │
        │  1. cluster-bus-<cport>            │    │  ├─ has_active_cluster() [TLS缓存] │
        │     accept() ──► 每连接一线程       │    │  ├─ CLUSTER 命令 / SENTINEL 发现   │
        │     (MEET/PING/FAIL/VOTE/PUB/SPUB) │    │  ├─ ASM 源端: run_migrate_source() │
        │  2. cluster-tick-<cport> (100ms)   │    │  ├─ ASM 目标端: run_import()       │
        │     ├─ enforce_sendbuf_limit()     │    │  ├─ 写暂停门禁: wait_write_pause() │
        │     ├─ ensure_outbound_links()     │    │  └─ 后台清理: run_trim_shard()     │
        │     └─ 每 500ms: cluster_bus_tick()│    └────────────────────────────────────┘
        │        ├─ 64 并发批次 PING+GOSSIP  │
        │        ├─ PFAIL -> FAIL 仲裁广播   │
        │        ├─ 少数派隔离/全覆盖检查     │
        │        └─ 触发 replica start_election()
        └────────────────────────────────────┘
```

### 1.2 两条核心分布式状态机

#### 路径 A：故障检测 → 选举接管（含内置 Sentinel 副本投票）

```text
Peer 超时未回 PONG (> cluster-node-timeout)
  │
  ▼
note_unreachable() ──► 标记 PFAIL (通过 PING GOSSIP 扩散给其他节点)
  │
  ├─ 收到 >= failure_quorum() 份有效 PFAIL 报告
  │   ├─ 默认模式 (masters >= 3): 仅持有槽位的 Master 有投票权
  │   └─ replica_votes 模式 (cluster-replica-votes yes 且 masters < 3):
  │       所有节点（含 Replica）均有投票权 ──► 无需独立 Sentinel 进程即可单分片自愈
  ▼
升级为 FAIL ──► 广播 "FAIL <id>" ──► Replica 在下个 tick 检测到主节点 FAIL
  │
  ▼
start_election() (独立线程)
  ├─ 校验 replica_validity_factor & holds_master_data()
  ├─ 按复制偏移量排名延迟: 500ms + rand(500ms) + rank * 1000ms
  ├─ 递增 req_epoch = max(current_epoch, master_epoch) + 1
  ├─ 向所有存活投票者发 "FAILOVER_AUTH_REQUEST <id> <epoch> <master> <offset>"
  └─ 获得 majority 票
      ├─ stop_sync_and_wait_blocking() + make_master()
      ├─ 继承旧主槽位，广播 "FAILOVER_ANNOUNCE <id> <epoch> <slots>"
      └─ record_switch_master() ──► Shard 0 向 Pub/Sub "+switch-master" 推送事件
```

#### 路径 B：Atomic Slot Migration（`src/asm.rs` 原子槽迁移全流程）

传统的 `CLUSTER SETSLOT MIGRATING/IMPORTING` + `MIGRATE` 需要逐 Key 迁移并在期间不断触发客户端 `ASK` 重定向。ASM 将整个迁移收拢为一条单连接流水线：

```text
目标节点 (Destination)                               源节点 (Source)
────────────────────                                 ───────────────
CLUSTER MIGRATION IMPORT <s1> <e1> ...
  │
  ├─ validate_import() + start_import()
  ├─ [Connecting] TCP connect + AUTH +
  │    "CLUSTER SYNCSLOTS START <task> <dest> <ranges>" ──► run_migrate_source()
  │                                                         ├─ 校验归属，注册 migration 流
  │   ◄────────────────────────── "+OK" ─────────────────── ├─ [SendBulkAndStream]
  ├─ announce_importing() (隐藏导入中槽位，同步给自身副本)     ├─ 各 Shard 拍点快照 (AsmDumpStart)
  ├─ [AccumulateBuffer] 接收并回放快照命令 ◄── 分片快照 ──── ├─ 轮询 AsmDumpStep (背压 <= 64MB)
  │                                        ◄── SNAPSHOT-EOF ┘
  ├─ [StreamingBuffer] 预读/回放快照期间积压的增量写 ◄── 过滤后的增量流 (filter_stream)
  │                                        ◄── BUFFER-EOF ── [SendStream]
  ├─ 积压字节 <= HANDOFF_MAX_LAG_BYTES (1MB):
  │    发送 "CLUSTER SYNCSLOTS PAUSE" ────────────────────► pause_slots() (挂起目标槽写命令)
  ├─ [WaitStreamEof] 继续追平尾巴写 ◄── 排空在途写 + STREAM-EOF ──► unregister_migration()
  │                                                         └─ [StreamDone]
  ├─ [Takeover]
  │    ├─ take_over(): bump_config_epoch + 原子接管槽位 + broadcast_config()
  │    ├─ announce_import_end() (对外暴露新槽位)
  │    └─ 发送 "DONE <epoch> <all_slots>" ────────────────► claim_slots() 放弃旧槽
  │                                                         ├─ unpause_slots() (写请求获 MOVED)
  │   ◄────────────────────────── "ACK" ─────────────────── ├─ start_trim() 后台渐进删旧键
  └─ [Completed]                                            └─ [Completed]
```

---

## 2. 核心数据结构逐字段拆解

### 2.1 `ClusterNodeInfo` 与 `FailState`（`src/cluster.rs:L10-L19`, `L95-L123`）

每个节点在本地维护一张对等节点表 `nodes: HashMap<String, ClusterNodeInfo>`：

```rust
// src/cluster.rs:L10-L19
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FailState {
    #[default]
    Ok,    // 正常可达
    PFail, // 本节点超过 cluster-node-timeout 未收到该节点 PONG（主观下线）
    Fail,  // 超过半数投票者达成一致（客观下线），允许其副本发起选举
}

// src/cluster.rs:L95-L123
#[derive(Clone, Debug)]
pub struct ClusterNodeInfo {
    pub id: String,              // 40 位十六进制节点 ID
    pub ip: String,              // 节点 IP（或 cluster-announce-ip 配置的域名）
    pub port: u16,               // 客户端基准端口（Shard 0 端口）
    pub cport: u16,              // Cluster Bus 端口（默认 port + 10000）
    pub flags: String,           // 角色字符串："master" 或 "slave"（健康状态剥离到 fail 字段）
    pub fail: FailState,         // 健康状态：Ok / PFail / Fail
    pub shards: u16,             // 对端宣告的本地核数；>1 时 MOVED/CLUSTER SLOTS 直接指向对应核端口
    pub master_id: String,       // 若为副本，指向主节点 ID；否则为 "-"
    pub ping_sent: u64,          // 上次发出 PING 的 Unix 毫秒时间戳
    pub pong_recv: u64,          // 上次收到 PONG/PING 的 Unix 毫秒时间戳（判定 PFAIL 依据）
    pub config_epoch: u64,       // 对端配置纪元，用于槽位归属冲突裁决（高纪元胜出）
    pub link_state: String,      // "connected" 或 "disconnected"
    pub slots: Vec<(u16, u16)>,  // 该节点持有的已压缩槽位区间列表，例如 [(0, 5460)]
    pub hostname: String,        // cluster-announce-hostname
    pub repl_offset: u64,        // 副本上报的复制偏移量，用于故障转移选举排名（election_rank）
    pub human_nodename: String,  // cluster-announce-human-nodename（用于日志可读性）
}
```

> **多核单跳重定向设计（`ClusterNodeInfo::port_for_slot`, `src/cluster.rs:L128-L134`）**：Rudis 在集群模式下会为每个 Shard 核开放连续的客户端端口 `port + shard_id`。节点通过 Gossip `shards=N` 互相通告核数后，任何节点在返回 `-MOVED` 或 `CLUSTER SLOTS` 时，都会直接计算出目标槽对应的精确核端口 `self.port + slot_to_shard(slot, self.shards)`，避免客户端跳到目标机 Shard 0 后再经历一次跨核转发。

### 2.2 `ClusterHub`（`src/cluster.rs:L256-L383`）

`ClusterHub` 是单节点（按 `base_port` 索引）的全局集群状态中心，被包裹在 `Arc<ClusterHub>` 中供总线线程与所有 Shard 共享：

```rust
// src/cluster.rs:L256-L383 (核心字段分组拆解)
pub struct ClusterHub {
    pub port: u16,                                       // 节点基准客户端端口
    pub cport: u16,                                      // Cluster Bus 监听端口 (port + 10000)
    pub my_id: RwLock<String>,                           // 本节点 40 字符 ID
    // --- 纪元与选主 ---
    pub current_epoch: AtomicU64,                        // 集群全局见过的最大纪元
    pub config_epoch: AtomicU64,                         // 本节点当前的配置纪元
    pub last_vote_epoch: AtomicU64,                      // 本节点上次投出赞成票的纪元（防一纪元多投）
    pub election_in_progress: AtomicBool,                // 防止同一副本并发启动多个选举线程
    // --- 角色与槽位视图 ---
    pub role: RwLock<String>,                            // "master" 或 "slave"
    pub master_id: RwLock<String>,                       // "-" 或主节点 ID
    pub has_nodes: AtomicBool,                           // 是否已认识其他节点（热路径快判标志）
    pub nodes: RwLock<HashMap<String, ClusterNodeInfo>>, // 全部已知对等节点表
    pub my_slots: RwLock<Vec<(u16, u16)>>,               // 本节点负责的槽区间
    pub slots_default: AtomicBool,                       // 孤立节点默认的 0..=16383 占位标记（首次遇敌即放弃）
    pub slot_states: RwLock<HashMap<u16, (String, String)>>, // 手动迁移态: slot -> ("migrating"|"importing", peer_id)
    // --- 故障检测与隔离 ---
    pub pfail_reports: RwLock<HashMap<String, HashSet<String>>>, // target_id -> 报告其失联的 reporter_id 集合
    forgotten: RwLock<HashMap<String, u64>>,             // CLUSTER FORGET 60s 黑名单 (node_id -> expire_ms)
    pub node_timeout_ms: AtomicU64,                      // cluster-node-timeout (默认 5000ms)
    pub cluster_down: AtomicBool,                        // 少数派隔离标志 (CLUSTER_FAIL)
    pub coverage_down: AtomicBool,                       // 未全覆盖槽位标志 (cluster-require-full-coverage)
    pub minority_since: AtomicU64,                       // 上次处于少数派的时间戳，用于 rejoin 延迟窗口
    // --- 内置 Sentinel 与主从切换 ---
    pub replica_votes: AtomicBool,                       // cluster-replica-votes: 少于 3 主时副本参与投票与 Sentinel 发现
    pub switch_master_events: parking_lot::Mutex<Vec<String>>, // 待 Shard 0 发布的 "+switch-master" 队列
    pub follow: parking_lot::Mutex<Option<(String, u16)>>,     // 被降级后通知复制协程切换的新主地址
    pub mf_paused: AtomicBool,                           // 手动故障转移 (MFSTART) 期间暂停主节点写入
    slot_purges: parking_lot::Mutex<Vec<Vec<u16>>>,      // 丢失槽位后通知各 Shard 异步清理残留脏键
    // --- 后台防风暴合并状态机 ---
    broadcast_state: AtomicU8,                           // 0=空闲, 1=广播中, 2=需追加一轮
    save_config_state: AtomicU8,                         // 0=空闲, 1=刷盘中, 2=需追加一次
    // --- 持久化集群总线链路与 Pub/Sub ---
    pub outbound_links: RwLock<HashMap<String, Arc<OutboundLink>>>, // direction="to"
    pub inbound_links: RwLock<HashMap<String, Arc<InboundLink>>>,   // direction="from"
    pub link_sendbuf_limit: AtomicU64,                   // cluster-link-sendbuf-limit
    pub links_buffer_limit_exceeded: AtomicU64,          // 超限断链计数
    pub pubsub_deliver: RwLock<Option<flume::Sender<(bool, bytes::Bytes, bytes::Bytes)>>>,
    pub defer_link_flush: AtomicUsize,                   // MULTI/EXEC 期间延迟刷新出站链路计数
}
```

> **锁序铁律（Lock Ordering）**：源码多处注释反复强调一条严格锁序——**绝不在持有 `nodes` 锁的情况下去获取 `my_slots` 锁**（例如 `all_slots_served` `L771`、`claim_slots` `L948`、`cluster_info` `L1980`）。凡是同时需要两者的方法，都必须先读/克隆 `my_slots` 释放锁后，再去锁 `nodes`，彻底杜绝 `nodes ↔ my_slots` AB-BA 死锁。

### 2.3 ASM 任务状态机与双位图：`Task`、`State` 与 `TrimJob`（`src/asm.rs:L95-L186`, `L661-L712`, `L1197-L1257`）

```rust
// src/asm.rs:L95-L120
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    None,             // Import: 已创建，等待旧 trim 结束或客户端恢复
    Connecting,       // Import: 正在 TCP 连接并 AUTH / SYNCSLOTS START
    AccumulateBuffer, // Import: 接收并加载槽快照，同时缓存期间的增量写
    StreamingBuffer,  // Import: 快照加载完成，追平增量写流
    WaitStreamEof,    // Import: 已发 PAUSE，等待源端排空在途写并发送 STREAM-EOF
    Takeover,         // Import: 提升纪元原子接管槽位，通知源端 DONE
    SendBulkAndStream,// Migrate: 源端正在逐片发送快照并缓冲增量写
    SendStream,       // Migrate: 快照已发完，持续过滤并推送增量写
    StreamDone,       // Migrate: 已暂停写入并发送 STREAM-EOF，等待目标端 DONE
    Completed, Failed, Canceled,
}

// src/asm.rs:L147-L164
pub struct Task {
    pub id: String,              // 40 位十六进制任务 ID
    pub slots: Vec<(u16, u16)>,  // 迁移槽区间
    pub source: String,          // 源节点 ID
    pub dest: String,            // 目标节点 ID
    pub operation: Operation,    // Import 或 Migrate
    pub state: State,            // 当前状态机阶段
    pub last_error: String,      // 最近一次失败/取消原因
    pub retries: u64,            // 导入端自动重试次数（源端故障转移后会自动切到新主重试）
    pub create_time: u64,        // 创建/开始/结束时间戳 (Unix ms)
    pub start_time: u64,
    pub end_time: u64,
    pub write_pause_ms: u64,     // 交接阶段源端实际暂停写入的毫秒数
    pub retry_pending: bool,     // 导入失败且正等待 1s 后重试（此时仍视为 active）
}
```

为了在不拖慢数据面热路径的前提下实现「导入中槽位对客户端隐身（不暴露、不过期、不淘汰）」和「清理中槽位拦截副本写」，`src/asm.rs` 使用了两套几乎零开销的全局原子位图（`256 × 64 = 16384` bit）：
- `IMPORTING_ANY: AtomicBool` + `IMPORTING_BITS: [AtomicU64; 256]`（`src/asm.rs:L1197-L1201`）
- `TRIMMING_ANY: AtomicBool` + `TRIMMING_BITS: [AtomicU64; 256]`（`src/asm.rs:L693-L695`）

常态下 `importing_any()` 和 `trimming_any()` 只是一次 `Relaxed` 原子读（单条 CPU 指令），命中 `false` 直接短路返回。

---

## 3. 关键热路径逐段精读

### 3.1 每条命令都走的集群判断：`has_active_cluster` 的 TLS 世代缓存（`src/cluster.rs:L523-L552`）

在单核无锁架构下，几乎每条带 Key 的命令都要先判断“当前端口是否启用了集群”。如果每次都去抢全局 `CLUSTER_HUBS.read()`，所有 CPU 核会在同一条缓存行上疯狂触发原子 RMW（缓存行乒乓）。Rudis 用 **Thread-Local + 世代号（Generation）** 把它优化成了纯本地内存读：

```rust
// src/cluster.rs:L525-L552
static CLUSTER_HUBS_GEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    static CLUSTER_HUBS_TLS: std::cell::RefCell<(u64, Vec<(u16, Arc<ClusterHub>)>)> =
        const { std::cell::RefCell::new((u64::MAX, Vec::new())) };
}

#[inline]
pub fn has_active_cluster(port: u16) -> bool {
    CLUSTER_HUBS_TLS.with(|cache| {
        let gen_now = CLUSTER_HUBS_GEN.load(Ordering::Acquire);
        let mut c = cache.borrow_mut();
        if c.0 != gen_now {
            let hubs = CLUSTER_HUBS.read();
            c.1 = hubs.iter().map(|(p, h)| (*p, h.clone())).collect();
            c.0 = gen_now;
        }
        if let Some((_, hub)) = c.1.iter().find(|(p, _)| *p == port) {
            hub.has_nodes.load(Ordering::Relaxed) || hub.cluster_enabled.load(Ordering::Relaxed)
        } else {
            HAS_ACTIVE_CLUSTER.load(Ordering::Relaxed)
        }
    })
}
```

- **核心思路**：`CLUSTER_HUBS` 只增不删，每次插入新 `ClusterHub` 时执行 `CLUSTER_HUBS_GEN.fetch_add(1, Ordering::Release)`（`L579`）。
- 稳态下 `c.0 == gen_now` 永远成立，既不碰全局 `RwLock`，也不做哈希查找（节点内通常只有 1 个 `base_port`，线性扫描 `Vec` 只需 1 次比较）。

### 3.2 槽位归属裁决与防脑裂降级：`ClusterHub::claim_slots`（`src/cluster.rs:L946-L1092`）

每当收到对端的 `PING`、`PONG`、`MEET`、`FAILOVER` 或 `FAILOVER_ANNOUNCE` 时，都会汇总到 `claim_slots` 执行 Redis 风格的纪元裁决（对应 Redis 的 `clusterUpdateSlotsConfigWith`）：

```rust
// src/cluster.rs:L946-L1006 (核心裁决逻辑)
pub fn claim_slots(&self, id: &str, epoch: Option<u64>, slots: Vec<(u16, u16)>) {
    self.resolve_config_epoch_collision(id, epoch);
    // 1. 严格顺序：先读 my_slots，再读 config_epoch！
    //    因为 take_slot() 是先升纪元再拿槽；如果反过来读，可能把「旧纪元 + 新槽位」配对，
    //    导致一个旧的外部声明把刚拿到的槽位抢走。
    let my_slots = self.my_slots.read().clone();
    let my_epoch = self.config_epoch.load(Ordering::SeqCst);
    let mut lost: Vec<u16> = Vec::new();
    let master_addr = {
        let mut nodes = self.nodes.write();
        let Some(node) = nodes.get(id) else { return; };
        if let Some(e) = epoch {
            self.current_epoch.fetch_max(e, Ordering::SeqCst);
        }
        let epoch = match epoch {
            Some(e) if e < node.config_epoch => return, // 过期的旧消息直接忽略
            Some(e) => e,
            None => node.config_epoch,
        };
        // 2. 标记所有被「纪元 >= 本次声明」的其他节点（含自身）持有的槽：平局时原持有者胜出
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
        let accepted: Vec<u16> = slots.iter().flat_map(|&(s, e)| s..=e)
            .filter(|&slot| !newer[slot as usize]).collect();
        // 3. 剥夺所有低纪元节点对 accepted 槽的持有权
        for (other, n) in nodes.iter_mut() {
            if other != id && n.config_epoch < epoch {
                remove_slots(&mut n.slots, &accepted);
            }
        }
        // ... 若本节点是副本且旧主丢光了所有槽，自动追随新主 (L1013-L1033)
        // ... 记录本节点丢失的槽 lost，更新 node.config_epoch 与 node.slots (L1034-L1046)
    };
    // 4. 释放 nodes 锁后再修改 my_slots、唤醒被阻塞客户端、决定降级为副本或异步清理脏键 (L1048-L1091)
}
```

注意紧接着的 `ping_frame`（`src/cluster.rs:L1550-L1561`）采用了**正好相反的读取顺序**（先读 `config_epoch` 再读 `my_slots`）：因为 `CLUSTER SETSLOT NODE` 交出槽位时是先删槽再升纪元，先读纪元能防止把「删前旧槽 + 删后新纪元」打包发出，避免把目标节点的槽位反抢回来造成空槽。这一对相反的读写序注释，是压测（cluster soak）踩坑后沉淀下来的真实分布式并发经验。

### 3.3 并发心跳与故障转移触发：`cluster_bus_tick` 与 `update_cluster_state`（`src/cluster.rs:L5273-L5304`, `L5379-L5433`）

`cluster-tick-<cport>` 线程每 100ms 醒来一次，每 5 次（500ms）执行一次 `cluster_bus_tick`：

```rust
// src/cluster.rs:L5379-L5433 (核心心跳扇出与自动选主触发)
for batch in peers.chunks(64) {
    for (id, ..) in batch {
        if let Some(node) = hub.nodes.write().get_mut(id) {
            node.ping_sent = now;
        }
    }
    // 使用 scoped thread 并行发 PING：单个慢节点或死节点不会阻塞其他对端的心跳
    let results: Vec<bool> = std::thread::scope(|scope| {
        let handles: Vec<_> = batch
            .iter()
            .map(|(id, ip, _port, cport)| scope.spawn(|| exchange(id, ip, *cport)))
            .collect();
        handles.into_iter().map(|h| h.join().unwrap_or(false)).collect()
    });
    for ((id, ..), success) in batch.iter().zip(results) {
        if success {
            if let Some(node) = hub.nodes.write().get_mut(id) {
                node.pong_recv = now;
                node.link_state = "connected".to_string();
                node.fail = FailState::Ok;
            }
            if let Some(reports) = hub.pfail_reports.write().get_mut(id) {
                reports.remove(&hub.my_id());
            }
        } else {
            note_unreachable(hub, id, now, quorum, replicas_vote);
        }
    }
}
update_cluster_state(hub, now); // 少数派隔离 + 16384 槽全覆盖检查
// 若本节点为副本且主节点已 FAIL 且仍持有槽位，CAS 抢占启动选举线程
if should_elect && !hub.election_in_progress.swap(true, Ordering::SeqCst) {
    let hub_election = hub.clone();
    std::thread::spawn(move || { hub_election.start_election(); });
}
```

而在 `update_cluster_state`（`L5273-L5304`）中实现了 Redis 的**少数派隔离（Minority Rule）**：当一个持有槽位的主节点能连通的投票者少于半数时，立刻置 `cluster_down = true` 并调用 `unblock_all_for_cluster_down()`，把所有阻塞在 `BLPOP`/`XREAD` 等命令上的客户端立刻以 `-CLUSTERDOWN` 唤醒；即便网络恢复，也要等待 `rejoin_delay = node_timeout_ms.clamp(500, 5000)` 毫秒，给集群留出足够时间通告“你已被故障转移”，防止脑裂旧主恢复瞬间误收写入。

### 3.4 ASM 源端流式迁移与写暂停交接：`run_migrate_source`（`src/asm.rs:L1819-L1898`, `L1968-L2093`）

ASM 源端最精妙的地方在于**零停顿拍快照 + 增量写流无缝衔接 + 亚毫秒级写暂停交接**：

```rust
// src/asm.rs:L1819-L1884 (多核协作拍快照 + 64MB 背压)
while !pending.is_empty() {
    let mut next = Vec::with_capacity(pending.len());
    for sid in pending {
        // 轮询向每个 Shard 索要一小片点快照（不阻塞该 Shard 的正常客户端读写）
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
            rep.send_bytes_unlimited(&piece); // 快照字节不受 client-output-buffer-limit 限制
        }
        if !done { next.push(sid); }
    }
    pending = next;
    crate::mailbox::yield_now().await; // 让出协作式调度权
    // 背压：未发出的快照字节超过 MIGRATION_SNAPSHOT_AHEAD (64MB) 时暂停拉取
    loop {
        if let Ok(reason) = cancel_rx.try_recv() { fail(State::Canceled, &reason); return; }
        if rep.snapshot_bytes_queued() <= MIGRATION_SNAPSHOT_AHEAD { break; }
        monoio::time::sleep(Duration::from_millis(1)).await;
    }
}
```

快照发完后，源端依次注入 `SNAPSHOT-EOF` 与 `BUFFER-EOF`，进入增量流模式（`filter_stream` 只转发命中迁移槽位、或 `MULTI`/`EXEC`/`FUNCTION` 的命令）。当目标端追平积压并发来 `PAUSE` 时，源端执行精确的交接闭环（`src/asm.rs:L2063-L2093`）：

```rust
// src/asm.rs:L2063-L2092
pause_slots(port, &task_id, &ranges); // 1. 关闭目标槽的写入门禁
let started = std::time::Instant::now();
pause_started = Some(started);
// 2. 等待所有已经越过门禁的在途写完成，且所有 Shard 的复制流缓冲全部刷出
let mut spins = 0u8;
while crate::connection::writes_running() > 0
    || !crate::replication::streams_flushed(port, router.num_shards)
{
    if started.elapsed() > pause_timeout() { break; }
    if spins < 8 { spins += 1; crate::mailbox::yield_now().await; }
    else { monoio::time::sleep(Duration::from_micros(100)).await; }
}
if started.elapsed() >= pause_timeout() {
    fail(State::Failed, "Write pause timeout (state: handoff)");
    return;
}
// 3. 写入流结束标记，并立刻注销 migration 流（防止后续本地 TRIMSLOTS 删键被同步给目标端！）
repl.append_migration(client_id, &syncslots(&[b"STREAM-EOF"]));
repl.unregister_migration(client_id);
tasks.set_state(&task_id, State::StreamDone);
stream_ended = true;
```

### 3.5 ASM 后台渐进式删键：`run_trim_shard`（`src/asm.rs:L865-L963`）

交接完成后，源节点必须删掉已移交槽位的残留旧键。如果直接一次性遍历删几百万个 Key，会瞬间把单核 `monoio` 事件循环卡死数分钟。`run_trim_shard` 将其拆成有界步长（`budget = 4096`，或开启 `active_trim_delay` 时 `256`）的协作式微批：
- 在删任何 Key 之前，先向本核 AOF 和副本写入一条 `TRIMSLOTS RANGES ...`（`L866-L875`），避免逐 Key 记录百万条 `DEL` 撑爆复制积压缓冲区。
- 每删完一批后执行 `monoio::time::sleep(Duration::ZERO).await`（`L944`）让出 CPU，把事件循环还给正常客户端请求。
- 最后一个完成清理的 Shard 通过 `job.shards_left.fetch_sub(1, Ordering::AcqRel) == 1`（`L955`）触发收尾并重建 `TRIMMING_BITS`。

---

## 4. Rust 语法与惯用法小课堂

1. **`std::thread::scope`（作用域线程，零 `'static` 约束）**
   - 在 `cluster_bus_tick`（`src/cluster.rs:L5385`）和 `broadcast_config_round`（`L1791`）中，需要并发向最多 64 个对端发心跳。如果用 `std::thread::spawn`，闭包里引用的 `&gossip_payload`、`&batch` 都必须 `.clone()` 成 `'static` 所有权；而 `std::thread::scope` 保证所有子线程在 `scope` 代码块结束前必定 `join` 完毕，因此编译器允许子线程直接借用栈上局部变量，零拷贝且绝对安全。
2. **Rust 2024 `if let` 链（Let Chains）**
   - 本章源码大量出现 `if let Some(a) = ... && cond && let Some(b) = ...`（例如 `src/cluster.rs:L469-L471`, `L487-L489`, `L845-L848`, `L1661-L1669`）。这是 Rust 2024 Edition 稳定化的语法糖，可以把多层嵌套的 `if let` 拍平为单层条件，显著减少右缩进金字塔。
3. **RAII 守卫模式（Drop Guard）**
   - `ClusterLinkFlushGuard`（`src/cluster.rs:L483-L495`）在 `MULTI/EXEC` 期间挂起出站链路的 `flush`，离开作用域自动 `Drop` 唤醒写线程；
   - `SourceGuard`（`src/asm.rs:L1463-L1504`）和 `InputBuffer`（`L1536-L1556`）确保无论迁移是成功返回、超时失败还是被取消，都会在栈展开时自动解除 `pause_slots`、注销复制流、中止各 Shard 快照镜像并归还全局输入缓冲计数。
4. **`parking_lot::RwLock` 的写者优先与防重入死锁**
   - `src/cluster.rs:L1541-L1548` 给出了一段非常精彩的注释：`parking_lot::RwLock` 是**公平/写者优先**的。如果同一线程在 `format!(..., self.role.read(), self.announce_tokens())` 的同一条语句里连续两次对 `role` 加读锁，而此时另一个线程恰好排队申请 `role.write()`，第二次读锁会排在写者后面，写者又在等第一次读锁释放——**单线程自死锁**！因此 `ping_frame` 刻意将每个读锁拆到独立 `let` 语句中提前释放。
5. **`[const { AtomicU64::new(0) }; 256]`（内联常量数组初始化）**
   - `AtomicU64` 没有实现 `Copy`，传统 `[AtomicU64::new(0); 256]` 会编译报错。`src/asm.rs:L695` 和 `L1201` 使用 `const { ... }` 内联常量块，让编译器在编译期重复求值 256 次构造静态位图数组，零运行时初始化开销。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以下问题均已通过逐行通读 `src/cluster.rs` 与 `src/asm.rs` 源码核实，附精确行号与触发路径：

| 严重度 | 位置 | 隐患描述与触发路径 | 修复建议 |
| :--- | :--- | :--- | :--- |
| **高 (安全/UB风险)** | `src/asm.rs:L1477-L1487`, `L1676`, `L2322` | **`LinkShutdown::drop` 对已关闭/复用 fd 调用 `unsafe { libc::shutdown }`**：在 `import()` 中 `_link` 声明于 `L2322`，早于 `stream.into_split()`（`L2360`）。Rust 按**声明逆序** drop 局部变量：`writer` 先 drop，若 `read_stream` 协程已因断连退出并 drop 了 `reader`，底层 `TcpStream` 的 OS fd 此时已被 `close()`；随后 `_link` 才 drop 并调用 `libc::shutdown(self.0, SHUT_RDWR)`。高并发下该 fd 号可能已被 `accept()` 复用于其他正常客户端连接，导致误杀无关连接。`run_migrate_source`（`L1676`）同理。 | 让 `LinkShutdown` 持有 `Arc<AtomicI32>`（或在 `TcpStream` 包装层上实现 `shutdown`），在两个半部真正关闭前清空 fd 为 `-1`，或改用共享取消通道通知读写协程自行退出。 |
| **高 (并发脑裂)** | `src/cluster.rs:L4816`, `L4843-L4845`, `L3560-L3562` | **投票纪元 `last_vote_epoch` 存在 TOCTOU 竞态（违反一纪元一票）**：每个入站总线连接运行在独立 OS 线程上（`L3927`）。`FAILOVER_AUTH_REQUEST` 先 `load(Relaxed)` 读出 `last_vote`，检查 `req_epoch > last_vote` 通过后再 `store(req_epoch)`。两个竞争副本同时为同一 `req_epoch` 拉票时，可能双双通过检查并各自拿到 `+FAILOVER_AUTH_ACK`，破坏单纪元唯一选主不变量。`start_election` 自投票（`L3560`）存在同样竞态。 | 改为原子 CAS 循环或 `hub.last_vote_epoch.fetch_max(req_epoch, Ordering::SeqCst) < req_epoch`，确保同一 `req_epoch` 至多只投出一票。 |
| **高 (功能永久卡死)** | `src/cluster.rs:L1735-L1780` | **`save_config_async` 与 `broadcast_config` 状态机竞态可导致永久停摆**：调用方执行 `if state.fetch_add(1) > 0 { state.store(2); return; }`，工作线程退出前执行 `compare_exchange(1, 0)`。若线程 B 在 `fetch_add(1)`（`1→2`）后被抢占，工作线程消费完第 2 轮并成功 `CAS(1→0)` 退出，随后线程 B 醒来执行 `store(2)`——此时 `state` 永久卡在 `2` 且**再无工作线程运行**，后续所有异步 `nodes.conf` 落盘与集群配置广播都将直接跳过！ | 用标准 3 态 CAS 循环替换 `fetch_add` + `store(2)`：`0→1` 启动线程、`1→2` 返回、`2` 直接返回，绝不无条件覆写 `0`。 |
| **高 (远程 Panic / DoS)** | `src/cluster.rs:L4466-L4481` | **未认证 Cluster Bus `PUB`/`SPUB` 帧长度整数溢出**：`ch_len + msg_len > 64 * 1024 * 1024` 使用未检查加法。如源码 `L4507` 所述总线端口无认证，攻击者发送 `PUB <id> 18446744073709551615 1\n` 在 Debug 模式直接溢出 panic，在 Release 模式回绕为 `0` 绕过上限检查，随后在 `L4480` `&payload[..ch_len]` 越界 panic，打崩处理线程。 | 改为 `let Some(total) = ch_len.checked_add(msg_len) else { break; };`，校验 `total <= 64 * 1024 * 1024`。 |
| **中 (IPv6 / 域名失效)** | `src/cluster.rs:L822`, `L1788`, `L2111`, `L3071` | **4 处对端地址拼接绕过了 `peer_addr()`，导致 IPv6 与域名集群断联**：`peer_addr()`（`L4236`）专门修复了 IPv6 缺少方括号和域名解析问题，但 `manual_failover_start`（`L822`）、`broadcast_config_round`（`L1788`）、`cluster_meet`（`L2111`）和 `peer_bus_addrs`（`L3071`，影响 `FAIL`/`FAILOVER`/`FAILOVER_ANNOUNCE`/`FORGET` 广播）仍直接 `format!("{}:{}", ip, cport).parse()`，在纯 IPv6 或 `cluster-announce-ip` 为域名时会静默解析失败、丢弃所有故障转移广播。 | 统一替换为 `peer_addr(&ip, cport)`。 |
| **中 (溢出/越界)** | `src/cluster.rs:L597`, `L3855` | **`port + 10000` 未检查 `u16` 溢出**：`ClusterHub::new`（`L597`）与 `start_cluster_bus`（`L3855`）直接写 `port + 10000`，而 `bus_port()`（`L3976`）用了 `checked_add`。当监听端口 `> 55535` 时 Debug 模式 panic、Release 模式静默回绕到低端口。 | 复用 `bus_port(port)` 或 `saturating_add` 并在启动校验阶段拒绝 `port > 55535`。 |
| **中 (状态残留)** | `src/cluster.rs:L3674-L3688` | **`cluster_reset` 清理不彻底**：未清空 `slot_states`、`forgotten` 黑名单、`outbound_links`/`inbound_links` 持久连接、`has_nodes` 标志，且 `HARD` 重置时未将 `last_vote_epoch` 归零（Redis `clusterReset(1)` 会重置 `lastVoteEpoch = 0`）。 | 在 `cluster_reset` 中补齐清理上述字段并主动关闭存量 bus 链接。 |
| **中 (性能/扩展性)** | `src/cluster.rs:L4127-L4136`, `L5361-L5378` | **TLS 心跳每次拨号从磁盘重建 `ClientConfig`**：`cluster_bus_tick` 未复用 `outbound_links`，每 500ms 对每个节点新建短连接；开启 `tls-cluster` 时，`bus_tls_client` 每次拨号都重新加载构建 `rustls::ClientConfig`，在大集群下会产生显著磁盘 I/O 与握手 CPU 开销。 | 缓存已构建的 `Arc<rustls::ClientConfig>`（配合配置重载版本号刷新），或让心跳复用持久化 `outbound_links`。 |
| **低 (数据残留)** | `src/asm.rs:L891-L953` | **`run_trim_shard` 硬编码最多扫描 4 轮（`for _pass in 0..4`）**：若在 `active` 慢速清理期间哈希表发生重排导致 4 轮后 `slot_set_key_count(&set)` 仍非零，任务会静默退出并记为 `completed`，遗留孤儿 Key。 | 将上限改为 `while db.borrow_mut().slot_set_key_count(&set) > 0`（配合安全退避或日志告警），或仅在确认归零时标记完成。 |
| **低 (指标缺失)** | `src/cluster.rs:L2030`, `L2805` | **`CLUSTER INFO` / `CLUSTER SHARDS` 部分监控字段硬编码为 0**：`cluster_stats_messages_sent:0`、`cluster_stats_messages_received:0` 与 `CLUSTER SHARDS` 中的 `replication-offset:0` 尚未接入真实统计。 | 接入 `AtomicU64` 计数及 `ClusterNodeInfo::repl_offset`。 |

---

## 6. 验证入口

可以通过以下命令运行本章节对应的单元测试与端到端集群集成测试：

```bash
# 1. 运行 src/cluster/tests.rs 中的全部集群核心单元测试（纪元冲突、选主、少数派隔离、域名宣告等）
cargo test --lib cluster::tests

# 2. 运行 src/asm.rs 中的全部 ASM 解析、位图、输入缓冲与 trim 单元测试
cargo test --lib asm::tests

# 3. 运行端到端集群测试（Gossip、故障检测、自动故障转移、多核单跳重定向、在线迁移与重平衡）
cargo test --test e2e_cluster

# 4. 针对性验证故障转移与脑裂保护关键用例
cargo test --lib cluster::tests::test_election_needs_data_and_a_majority_of_masters
cargo test --lib cluster::tests::test_a_master_in_a_minority_marks_the_cluster_down
cargo test --lib cluster::tests::test_masters_with_the_same_config_epoch_break_the_tie
```
