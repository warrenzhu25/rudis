# Rudis Serverless Mode — 详细架构设计方案

> **状态**：待 Review（暂未开始编码）  
> **目标**：在复用 Rudis 现有 **Thread-per-Core、NVMe/S3 分层存储、Hot-Slot 动态迁核、AutoTune、连接风暴限流** 等底座的基础上，设计一套对标 Upstash / AWS ElastiCache Serverless 的 **多租户、可缩容至零、百毫秒冷启动、按量计费** 的 Serverless Redis 架构。

---

## 0. 全局架构总览

Serverless 的本质是 **控制面（Control Plane）与数据面（Data Plane）分离 + 存算分离（DRAM/NVMe 做热缓存，S3 做持久与休眠层）+ 多租户池化共享**：

```text
  Lambda / Edge Workers (HTTP REST)         Long-lived Apps (RESP3 TLS)
                │                                        │
                └──────────────────┬─────────────────────┘
                                   ▼
        ┌──────────────────────────────────────────────────────┐
        │   1. Stateless Access Gateway (无状态接入网关层)      │
        │   • TLS 终结 / Bearer Token & ACL 鉴权               │
        │   • REST (POST /pipeline) ↔ RESP3 协议转换           │
        │   • 租户路由表缓存 + 冷启动请求挂起队列 (Hold Queue) │
        └──────────────────────────┬───────────────────────────┘
                                   │ (内部二进制/RESP3 复用连接池)
           ┌───────────────────────┼───────────────────────┐
           ▼                       ▼                       ▼
  ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
  │  Rudis Node A   │     │  Rudis Node B   │     │  Rudis Node C   │
  │  (Multi-Tenant) │     │  (Multi-Tenant) │     │  (Multi-Tenant) │
  │ • 租户命名空间  │     │ • Per-Tenant    │     │ • Lazy Hydration│
  │ • 内存/QPS 配额 │     │   LRU 独立驱逐  │     │ • AutoTune 遥测 │
  └────────┬────────┘     └────────┬────────┘     └────────┬────────┘
           └───────────────────────┼───────────────────────┘
                                   │ (S3 Express / Standard + Fencing Epoch)
                                   ▼
        ┌──────────────────────────────────────────────────────┐
        │   5. Shared Durable Layer (S3 / 对象存储 + 元数据)   │
        │   • 组提交 WAL 段 (wal/{tid}/{epoch}/{seq}.wal)      │
        │   • 休眠快照 + 键索引 (snap/{tid}/{epoch}/index+data)│
        │   • 租户状态与 Epoch 租约 (etcd / S3 Conditional PUT)│
        └──────────────────────────▲───────────────────────────┘
                                   │
        ┌──────────────────────────┴───────────────────────────┐
        │   Control Plane (弹性调度 / 扩缩容 / 计量计费)       │
        │   • 租户装箱 (Bin-Packing) & Scale-to-Zero 状态机    │
        │   • Live Slot / Chunked Big-Key 无阻塞迁移协调       │
        │   • Metering 计量聚合 (read/write/storage/egress)    │
        └──────────────────────────────────────────────────────┘
```

---

## 1. 多租户隔离、硬配额与计量（Multi-Tenancy & Metering）

### 1.1 租户命名空间编码（Zero-Leak 逻辑隔离）
- **租户 ID 分配**：每个租户分配全局唯一 `tenant_id: u32`（支持最多 40 亿租户）与字符串 `tenant_slug`。
- **内部 Key 编码**：所有进入数据面的 Key 在命令解析后、路由前统一加上 6 字节二进制定长前缀：
  ```text
  [0xFE] [tenant_id: 4B big-endian] [0x00] [user_key bytes...]
  ```
  - **为什么用定长二进制前缀而不是文本 `t:{id}:`？**
    1. **零碰撞**：`0xFE` + 定长 4 字节避免用户输入里包含冒号导致前缀越界；
    2. **零解析开销**：剥离前缀（如 `KEYS` / `SCAN` / `BLPOP` 返回 Key 给客户端时）只需切片 `&key[6..]`；
    3. **范围隔离天然成立**：同一租户的所有 Key 在有序结构/快照索引里连续聚簇，方便单租户快照导出与整租户 `FLUSHDB` / 休眠！
- **多子系统全覆盖**：
  - KV / Hash / List / Set / ZSet / Stream / JSON：统一走 6 字节前缀；
  - **Pub/Sub & Sharded Pub/Sub**：Channel 名同样加 6 字节前缀，防止跨租户窃听；
  - **Lua / Functions**：限制 `KEYS[]` 必须携带当前连接的 `tenant_id`，禁止跨租户访问，且脚本缓存按 `(tenant_id, sha1)` 隔离；
  - **TSDB / Observability / Kafka / CDC**：指标前缀、Topic 名、CDC 任务名统一按 `tenant_id` 隔离。

### 1.2 Per-Tenant 硬资源配额（防 Noisy Neighbor）
在 `TenantQuota` 结构体中维护每租户硬限制（通过控制面动态下发，类似现有 `CONFIG SET`）：

| 资源维度 | 实现机制 | 超限行为 |
| :--- | :--- | :--- |
| **内存上限 (`max_memory_bytes`)** | 复用现有每个 Shard 的 `dataset_bytes` 记账逻辑，新增 `HashMap<u32, AtomicI64>` 按 `tenant_id` 增减字节数；写入前快速检查 `tenant_used > tenant_limit` | 优先触发**仅限本租户的抽样 LRU/LFU 驱逐**；若配置 `noeviction` 或无法腾出空间，仅对**该租户**返回 `-OOM tenant memory quota exceeded`，绝不驱逐其他租户数据 |
| **QPS / 命令速率 (`max_ops_per_sec`)** | 每个 Shard 维护无锁 Per-Tenant 令牌桶（总配额按 Shard 数平分，或允许短时 2× 突发 Burst） | 返回 `-ERR ERR_RATE_LIMIT tenant qps exceeded`（HTTP 网关映射为 `429 Too Many Requests` + `Retry-After`） |
| **带宽上限 (`max_egress_bytes_per_sec`)** | 响应序列化写出前扣减租户出网令牌桶 | 节流或返回 `429` |
| **大 Key / 慢命令护栏** | 复用已有的 `max-keys-scan-limit`，并限制单租户单 Value 上限（如 16 MB）和 Lua 执行时间（如 50 ms） | 仅中止违规租户命令，保护同核其他租户 p99 |

### 1.3 精准按量计量（Metering）
- 每个 Shard 在线程本地 `TenantMeter { read_cmds, write_cmds, storage_bytes, ingress_bytes, egress_bytes, s3_get_ops, s3_put_ops }` 中无锁累加（纯 `u64` 自增，**零原子竞争、零延迟开销**）。
- 后台线程每 **10 秒** 汇总所有 Shard 的增量，打成计量事件流（可写入内部 TSDB 或直接刷 S3 Parquet 账单文件）。
- 遵循行业主流计费口径（如 Upstash）：每 100 KB 读写折算 1 个 Command Unit（防止 1 次 `MGET 10000` 或 10 MB Value 钻按次计费空子）。

---

## 2. 无状态接入网关与 HTTP/REST API（Stateless Gateway）

### 2.1 双协议接入架构
Serverless 边缘函数（Cloudflare Workers / Vercel Edge / AWS Lambda）生命周期极短，网关必须同时支持：
1. **标准 RESP3 over TLS（TCP 6380）**：给传统常驻服务与现有 Redis SDK（`redis-py`、`ioredis`、`go-redis`）使用，支持 `AUTH <tenant_id> <token>` 或 SNI 域名路由（`<tenant>.serverless.rudis.io`）。
2. **Upstash 兼容 HTTP/REST API（HTTPS 443）**：
   - 单命令：`POST /` Body: `["SET", "k", "v", "EX", "60"]` → `{"result": "OK"}`
   - 批量管线：`POST /pipeline` Body: `[["INCR", "pv"], ["GET", "pv"]]` → `[{"result": 1}, {"result": "1"}]`
   - 事务：`POST /multi-exec` Body: `[["DECRBY", "bal", "10"], ["INCRBY", "bal2", "10"]]`
   - 认证：`Authorization: Bearer <signed_token>`（支持只读 Token 与读写 Token 分离）。

### 2.2 无状态路由与冷启动挂起队列（Hold Queue）
```text
客户端请求 (Token -> tenant_id=42)
      │
      ▼
网关查本地路由表缓存 (TTL 5s, 配合控制面 Push 失效)
      ├─ 状态 = ACTIVE (Node B) ──► 直接通过复用长连接池转发，RTT < 0.3ms
      ├─ 状态 = MIGRATING       ──► 按新旧节点双读/写前重定向，客户端无感
      └─ 状态 = FROZEN (S3)     ──► 1. 将请求挂入 Per-Tenant Hold Queue (上限如 200ms/1000 req)
                                    2. Single-Flight 合并：仅发 1 次 Wakeup RPC 给控制面/目标节点
                                    3. 目标节点返回 READY (<80ms) → 排空队列批量转发
```
- **Single-Flight 防惊群（Thundering Herd）**：如果一个休眠租户瞬间涌入 500 个并发请求，网关只发 **1 次** 唤醒指令，其余 499 个在 Hold Queue 等待，唤醒后统一放行，避免把后端和 S3 打爆。
- **单机轻量模式**：小规模部署时，网关模块可直接编译进 Rudis 二进制（挂载在现有 HTTP 端口 `--metrics-port` 或独立 `--http-port`），开箱即用；大规模云部署时再独立拆成无状态 Proxy 集群。

---

## 3. 缩容到零（Scale-to-Zero）与百毫秒冷启动（Lazy Hydration）

### 3.1 租户生命周期状态机
```text
            请求到达(唤醒)                 空闲 > idle_timeout (如 5 min)
  [FROZEN] ──────────────► [HYDRATING] ◄──────────────────────────────── [ACTIVE]
     ▲                         │                                            ▲
     │ S3 快照提交成功          │ 元数据索引加载完成 (<30ms)                 │
     │ 释放全部节点内存         └────────────────────────────────────────────┘
     │                                                                      │
  [DRAINING] ◄──────────────────────────────────────────────────────────────┘
               写栅栏暂停新写 + 刷完增量 WAL + 写紧凑快照段到 S3
```

### 3.2 休眠快照格式（为“百毫秒懒加载”专门设计）
传统 Redis RDB 必须从头到尾顺序反序列化完才能对外服务（100 MB RDB 恢复需要 1~3 秒，冷启动太慢！）。  
Rudis Serverless 休眠文件采用 **索引与数据分离的紧凑分段格式**（与我们已有的 `src/parquet_export.rs` 和 `src/pagestore.rs` 思路一致）：
```text
s3://{bucket}/tenants/{tid}/epoch_{E}/
  ├── manifest.json       # 当前最新 epoch、快照段列表、WAL 起点、CRC 校验 (<2 KB)
  ├── key_index.bin       # 按 Key 排序的紧凑索引 + 512-bit Bloom Filter + (offset, len, ttl)
  │                       # 10 万个 Key 的索引压缩后仅 ~1.5 MB，1 次 S3 GET <25ms 拉完！
  └── data_blocks.bin     # 按 64 KB 块 ZSTD/GZIP 压缩的序列化 Value（支持 HTTP Range GET！）
```

### 3.3 两阶段百毫秒冷启动（<100ms 达成路径）
- **Phase A：极速上线（目标 < 30~80ms）**
  1. 目标节点收到唤醒指令，递增并抢占租户 `epoch = E + 1`（见第 5 节 Fencing）。
  2. 从 S3 拉取 `manifest.json` + `key_index.bin`（通常 < 2 MB，S3 Express 仅 5~15ms，标准 S3 约 25~50ms）并回放极短的尾部增量 WAL。
  3. 把 `key_index.bin` 里的所有 Key 以 **Cold-Stub（冷桩指针，仅占 24 字节：`block_offset + len + ttl`）** 装入 Rudis 的 `DashTable`！
  4. 节点立刻对外宣布 **`ACTIVE`**，网关排空 Hold Queue！
  5. **按需懒加载（On-Demand Range GET）**：如果首条请求 `GET user:42` 命中一个 Cold-Stub，节点立刻向 S3 发一次 **64 KB HTTP Range GET** 拉回对应数据块，解压并把整块里的相邻 Key 一起转热到 DRAM，首条请求在 **<100ms** 内返回！
- **Phase B：后台异步预热（不阻塞前台）**
  - 后台低优先级协程按热度/顺序把剩余 `data_blocks.bin` 异步流式预热进 DRAM（或在内存紧张时保持冷桩，**天然退化为按需冷热分层**，极大节省内存！）。

---

## 4. 弹性扩缩容与无阻塞迁移（Auto-Scaling & Chunked Live Migration）

### 4.1 租户级装箱与扩缩容策略
- **小租户（< 500 MB，占 95% 数量）**：**租户级整体调度**（1 个租户固定落在 1 个 Rudis 节点上，跨 Key 事务/Lua/MGET 全本地零网络跳数！）。
  - 节点 CPU > 70% 或内存 > 75%（直接读取现有 `AutoTune` 指标与 Linux PSI）→ 控制面拉起新节点 → 挑选最热的几个小租户在线迁过去。
  - 节点平均负载 < 20% 持续 15 分钟 → 控制面把租户合并迁出，优雅下线空节点。
- **超大租户（> 单机容量或 QPS 超过单机上限）**：自动平滑升级为 **多节点分片模式（16384 Slots）**，网关按 CRC16 Slot 路由，复用 Rudis 现有的 Cluster Slot 路由与 `Hot-Slot` 动态迁核机制。

### 4.2 非阻塞分批迁移（消除大 Key 尾延迟抖动）
传统 Redis `MIGRATE` 对一个 50 万字段的 Hash 是一次性序列化整包阻塞主线程。Rudis Serverless 迁移改为 **三阶段流式搬运**：
1. **快照流式搬运**：源节点把租户数据按 64 KB 批次异步发给目标节点；对于**大集合（Hash / ZSet / List / Set > 1000 元素）**，按游标每次搬运 256 个子元素，中间让出 Shard 事件循环，前台 `GET/SET` p99 无感知。
2. **增量双写追平（Catch-up Delta）**：迁移期间源节点将该租户的新写入写入临时增量日志流，实时推给目标节点。
3. **原子切换（< 5ms 停顿）**：增量积压 < 100 条时，源节点短暂暂停该租户写入（复用现有 `REBALANCE_BARRIER`），刷完最后几条增量，控制面原子更新租户 `epoch + owner_node` 并推送给所有网关，源节点释放内存。

---

## 5. 共享持久层与跨 AZ 极速故障切换（Shared WAL & Fencing）

### 5.1 为什么不能靠传统主从复制？
传统主从需要常驻 Standby 副本（成本直接翻倍），且副本重建要全量 RDB 同步。Serverless 利用云上对象存储自带的 **跨 3 AZ 11 个 9 持久性**：
- **组提交共享 WAL（Group-Commit WAL on S3）**：
  - 节点把多个租户的写入在内存中聚合成 20ms~100ms 的微批（或对强持久性租户走 S3 Express One Zone < 10ms 同步刷盘），按 `wal/{tid}/epoch_{E}/{seq:012}.wal` 顺序写入 S3。
  - 定期后台把累积的 WAL 合并进新的 `key_index.bin + data_blocks.bin`（类似 SlateDB 的无状态 Compactor），清理旧 WAL。

### 5.2 防脑裂铁律：Fencing Epoch（借鉴 SlateDB / Iceberg CAS）
**核心风险**：如果 Node A 发生 GC/网络分区假死，控制面把租户 42 切给了 Node B；随后 Node A 恢复，继续往 S3 写 WAL 或服务旧读请求，就会发生**脑裂与数据覆盖**！
- **解法（硬隔离）**：
  1. 每次租户被分配给一个节点（唤醒、迁移、故障切换），控制面（etcd 或 S3 `If-None-Match` 原子条件写）单调递增 `epoch`（`E → E+1`），写入 `manifest_epoch_{E+1}.json`。
  2. 所有 WAL 文件名绑定 `epoch`；节点后台每 2 秒续约心跳，一旦失联超 `lease_ttl`（如 6 秒），旧节点**自杀降级（Fencing Self-Demote）**，立刻拒绝该租户的所有读写请求。
  3. 新节点 Node B 接管时，只回放 `epoch <= E` 的已提交 WAL，旧节点迟到的写入因 `epoch` 过期永远不会被新节点采纳。
- **跨 AZ 故障切换时间**：节点宕机检测（3~6s）+ 新节点在健康 AZ 按 Phase A 懒加载唤醒（< 100ms）= **总 RTO < 10 秒，且无需维护 2× 内存 Standby 副本**！

---

## 6. 关键风险与工程护栏

| 风险场景 | 危害 | 防护设计 |
| :--- | :--- | :--- |
| **S3 API 按次计费爆炸** | 如果每条 `SET` 写 1 次 S3 PUT，百万写入就是几千美元账单 | 多租户共用微批组提交 WAL（50~100ms 攒批合并 1 次 PUT），且热读命中 DRAM/NVMe 0 S3 GET |
| **冷启动惊群（Thundering Herd）** | 休眠租户突发 1000 并发请求同时触发唤醒 | 网关层 Per-Tenant `Single-Flight` + Hold Queue（超时返回 `503 Retry-After: 1`） |
| **小租户大 Key 拖死冷启动** | 某租户有 1 个 50 MB 大 Hash，按需拉取阻塞久 | 大 Key 单独存为独立 S3 Chunk Object，不跟其他小 Key 混在同一个 64 KB Block 里 |
| **跨租户数据串读/越权** | 前缀解析 Bug 导致 A 租户看到 B 租户 Key | 所有命令入口强制经过 `TenantContext` 包装器；单测+模糊测试专门验证 `KEYS/SCAN/PUBSUB/LUA/FLUSHDB` 跨租户零泄露 |
| **休眠-唤醒抖动（Thrashing）** | 租户每 5 分钟来 1 次心跳导致反复刷 S3 又唤醒 | 自适应 `idle_timeout`（根据历史唤醒频次动态拉长，如 5m → 15m → 30m），且监控心跳可选不计入活跃态 |

---

## 7. 分阶段落地路线图（建议）

- **Phase 1（单机多租户 + REST API MVP）**：
  - 6 字节 `tenant_id` 命名空间隔离（KV/Hash/PubSub/Lua/SCAN 全覆盖 + 跨租户零泄露测试）
  - Per-Tenant 内存配额（独立驱逐）+ Per-Tenant QPS 令牌桶 + 无锁计量统计（`TENANT.CREATE / QUOTA / METER / DROP`）
  - 内置 Upstash 兼容 HTTP REST API（`POST /`、`POST /pipeline`、`Bearer` 鉴权）
- **Phase 2（Scale-to-Zero + S3 百毫秒懒加载唤醒）**：
  - 租户状态机（`ACTIVE → DRAINING → FROZEN → HYDRATING → ACTIVE`）
  - `manifest.json + key_index.bin + data_blocks.bin` 休眠格式 + Cold-Stub 按需 Range GET 懒加载 + 后台异步预热
  - 本地/S3 端到端冷启动延迟基准测试（验证 < 100ms 目标）
- **Phase 3（共享 WAL + Fencing Epoch 容错）**：
  - 组提交 WAL 落 S3 + `If-None-Match` Epoch 租约防脑裂 + 故障秒级接管演练
- **Phase 4（独立无状态网关 + 弹性扩缩与分批迁移）**：
  - 独立 Stateless Proxy（含 Single-Flight Hold Queue）+ 租户装箱调度 + 大 Key 非阻塞分批流式迁移

---

## 8. 需要你 Review 并拍板的 4 个关键决策

1. **落盘/休眠目标存储**：Phase 2/3 是优先对接 **标准 S3 / MinIO（复用现有 S3 SigV4 客户端 + 本地目录模拟）**，还是同时考虑 S3 Express One Zone？
2. **数据一致性与持久性级别**：Serverless 写入默认采用 **异步微批 WAL（50ms 攒批，低延迟 <1ms，极端宕机最多丢 50ms 数据）**，还是允许按租户配置 **强同步 WAL（每批等 S3/Raft 确认后再回复客户端，延迟 10~30ms，RPO=0）**？
3. **网关形态**：Phase 1 先把 **HTTP REST Pipeline API (`POST /pipeline`) 直接内置在 Rudis 进程里**（零额外组件、最容易测试和上手），到 Phase 4 再拆出独立无状态 Proxy 进程，你觉得这个节奏合理吗？
4. **切入优先级**：审批通过后，我们先从 **Phase 1（多租户隔离 + 配额/计量 + HTTP REST API）** 开始做，还是你希望先调整上面某个模块的设计细节？
