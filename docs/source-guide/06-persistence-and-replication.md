# 第 6 章：持久化与主从复制 — 无 Fork 快照、AOF 实时重写、PSYNC2 与 DFLY FLOW

> **本章阅读目标**：理解 Rudis 在 Thread-per-Core 架构下如何彻底摆脱 `fork()` 写时复制（COW）抖动，打通从 RDB 编解码与零解压流式分片（`StreamingRdbDemuxer`）、AOF 组提交与无阻塞增量重写（`rewrite_shard_aof_live`），到 PSYNC2 环形积压缓冲、双通道复制（Dual-Channel）与 Rudis 间每核并行 `DFLY FLOW` 同步的完整实现。
>
> **涉及源码**：
> - `src/redis_rdb.rs`（4,253 行）：Redis/Valkey RDB v1–v12 与 DUMP 编解码、LZF/ziplist/listpack/intset/zipmap、异步让出式加载、`StreamingRdbDemuxer` 零解压流式按核分发
> - `src/aof.rs`（3,397 行）：每核 `AofWriter` 双缓冲 + `pwrite` 写穿 + 组提交 `sync_durable`、`MappedFile` 零拷贝 `mmap` 回放、后台线程无阻塞 `rewrite_shard_aof_live` 与后台截断关闭 `aof-close`
> - `src/replication.rs`（7,780 行）：`ReplicationHub`、`ReplicationBacklog` 环形缓冲区、`FullSyncCut` 无 Fork 每核切点、`RdbSpool`（`memfd_create` / 临时文件 / 流式分片）、双通道复制、`WAIT`/`WAITAOF` 与每核并行 `DFLY FLOW`

---

## 1. 模块地图与调用全景

传统 Redis 依赖单进程 `fork()` 做 RDB/AOF 重写和主从全量同步，但在多核共享内存进程中 `fork()` 不仅会造成页表拷贝抖动与内存翻倍，还会与 `io_uring` 和多线程锁产生灾难性交互。Rudis 彻底放弃 `fork()`，把持久化与复制拆成四条协作流水线：

```text
┌───────────────────────────────────────────────────────────────────────────────────────────────┐
│                                 1. RDB 编解码与流式按核分片 (src/redis_rdb.rs)                 │
│                                                                                               │
│  [写入] ShardDb::AofImage / Snapshot ──► write_record / write_stream / write_ext_aux          │
│         └─ 原生类型写标准 RDB v11；JSON/Vector/Search/CRDT/Stream XNACK 封装进 rudis-ext AUX    │
│                                                                                               │
│  [读取] 离线/mmap 加载: MappedFile ──► load_file_with_crc() / load_file_async_with_crc()      │
│         流式复制加载:   TCP chunks ──► StreamingRdbDemuxer::feed()                            │
│                                        ├─ 增量算 CRC64，不解压 LZF（skip_value 跳过值体）       │
│                                        └─ 按 target_shard(key) 切片进 out_chunks[sid] ──► 并行加载│
└───────────────────────────────────────────────────────────────────────────────────────────────┘

┌───────────────────────────────────────────────────────────────────────────────────────────────┐
│                                 2. Per-Shard AOF 写穿与无阻塞重写 (src/aof.rs)                 │
│                                                                                               │
│  [写入热路径] Router ──► AofWriter::append_command() (原地 RESP 编码, 零临时缓冲)              │
│      ├─ everysec/no: write_through() ──► 无在途块时直接同步 pwrite() 进页缓存 (避免 io_uring 折半)│
│      ├─ always:      sync_durable()  ──► 等在途 chunk 落盘 + 组提交 sync_data()                │
│      └─ 后台 1s:     fsync_every_sec ──► 定时 fsync 并推进 AofProgress.fsynced (供 WAITAOF)   │
│                                                                                               │
│  [无阻塞重写] rewrite_shard_aof_live()                                                         │
│      ├─ 同步拍下 (AofImage::start, RewriteMark) ──► 后台线程 aof-rewrite 写 RDB Preamble + CRC │
│      ├─ catch_up_and_swap(): 命令间隙每次 4MB 追赶旧 AOF 尾部 + 离核 presync_data              │
│      └─ 临界切换 (无命令穿插): 写完最后 <=1MB 尾部 ─► rename ─► swap_after_live_rewrite()       │
│                                └─ 旧文件交给 aof-close 线程 set_len(0) + close，避免卡顿 80ms   │
└───────────────────────────────────────────────────────────────────────────────────────────────┘

┌───────────────────────────────────────────────────────────────────────────────────────────────┐
│                                 3. 主从复制全景 (src/replication.rs)                           │
│                                                                                               │
│  [Master 侧]                                                                                   │
│  Shard 写命令 ─► ReplicationHub::deliver() ─► 持 backlog 写锁:                                 │
│      ├─ 推进 master_repl_offset，追加进 ReplicationBacklog (环形 Vec<u8>)                      │
│      ├─ 遍历 replicas:                                                                         │
│      │    ├─ 在线副本 (Delivery::Send)    ─► append_pending() ─► 解锁后 flume 唤醒写协程        │
│      │    ├─ 全量切点中 (Delivery::Buffer) ─► FullSyncCut.pre  (已 arm 的核先暂存，快照后发出)  │
│      │    └─ 未 arm 的核 (Delivery::Skip)  ─► 跳过 (变更会包含在该核稍后序列化的快照中)          │
│      └─ 遍历 shard_flows (DFLY FLOW) ─► 按 shard_id 直接 try_send 到该核流，满则断开重同步      │
│                                                                                               │
│  [Replica 侧 — run_replica_worker 握手与三种同步模式]                                          │
│  TCP Connect ─► PING ─► AUTH ─► REPLCONF listening-port / ip-address                          │
│      ├─ 模式 A (Rudis↔Rudis): REPLCONF capa dragonfly ─► 主回 *5 ─► run_parallel_dfly_flows() │
│      │    └─ 核数一致时直接派发到每核 io_uring：run_shard_dfly_flow() 零跨核拷贝、N 核并行流式  │
│      ├─ 模式 B (双通道): REPLCONF capa dual-channel ─► 主回 +DUALCHANNELSYNC                   │
│      │    └─ RDB 通道收快照 + 新主通道由 read_stream_while / SideReader 并发缓冲增量流          │
│      └─ 模式 C (标准 PSYNC2): PSYNC <replid> <offset+1>                                        │
│           ├─ +CONTINUE   ─► 增量追赶，进入命令回放 + 周期 REPLCONF ACK [FACK]                  │
│           └─ +FULLRESYNC ─► RdbSpool 三选一落地:                                               │
│                ├─ SpoolSink::Streaming (默认快路径): StreamingRdbDemuxer 边收边按核并行加载     │
│                ├─ SpoolSink::Memfd (Linux diskless): memfd_create 零盘 I/O + O(1) mmap        │
│                └─ SpoolSink::File (带 maxmemory): temp-repl-*.rdb + MappedFile mmap           │
└───────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/redis_rdb.rs:L2606-L2668` | `load_file_with_crc` | 同步加载 RDB 文件，支持跳过已验证的 CRC64 与按 `shard_id` 过滤归属键 |
| `src/redis_rdb.rs:L2692-L2771` | `load_file_async_with_crc` | 异步分步加载（每 128 个键 / 1 MB CRC 让出一次），供副本 `async_loading` 边服务边加载 |
| `src/redis_rdb.rs:L2850-L3050` | `StreamingRdbDemuxer::feed` | 边收 TCP 流边按 `target_shard(key)` 切出原始 RDB 记录，跳过 LZF 解压并增量算 CRC64 |
| `src/aof.rs:L548-L596` | `AofWriter::sync_durable` | `appendfsync always` 的组提交核心：写缓冲、等在途 chunk、`sync_data()`、检测重写换文件 |
| `src/aof.rs:L616-L685` | `AofWriter::write_through` / `write_pending_sync` | `everysec`/`no` 写穿路径：无在途块时直接同步 `pwrite`，避免每批走 `io_uring` 折半吞吐 |
| `src/aof.rs:L880-L1049` | `rewrite_shard_aof_live` / `rewrite_live_inner` | 无 Fork 增量 AOF 重写：分片构建 `AofImage` + 后台线程写 RDB Preamble |
| `src/aof.rs:L1207-L1344` | `catch_up_and_swap` | 增量追赶旧 AOF 尾部、离核预 `fsync`、无命令穿插的临界 `rename` 与 `AofWriter` 切换 |
| `src/aof.rs:L1574-L1652` | `MappedFile` | `mmap(PROT_READ, MAP_PRIVATE)` + `MADV_SEQUENTIAL` 只读文件映射（`Send + Sync`） |
| `src/replication.rs:L2303-L2346` | `arm_full_sync` / `finish_full_sync` / `in_psync_hole` | 无 Fork 每核全量快照切点管理与乱序区间 `psync_holes` 保护 |
| `src/replication.rs:L2658-L2693` | `try_partial_resync` | PSYNC2 部分重同步判定（`replid`/`replid2`、`repl-backlog-ttl`、`psync_holes`） |
| `src/replication.rs:L2727-L2949` | `deliver` / `append_stream` / `append_locked` | 主节点复制分发核心：锁内定序写 backlog 与副本缓冲，锁外唤醒写协程 |
| `src/replication.rs:L5008-L5328` | `RdbSpool` | 全量同步 RDB 接收器：统一封装 `Streaming` / `Memfd` / `File` / `Memory` 四种后端与增量 CRC64 |
| `src/replication.rs:L5885-L6098` | `run_shard_dfly_flow` | 单核原生 `DFLY FLOW` 协程：直接在本核 `io_uring` 建连、收块、装载并持续消费增量流 |

---

## 2. 核心数据结构逐字段拆解

### 2.1 `StreamingRdbDemuxer`（`src/redis_rdb.rs:L2817-L2827`）

```rust
// src/redis_rdb.rs:L2817-L2827
pub struct StreamingRdbDemuxer {
    buf: Vec<u8>,
    pos: usize,
    header_parsed: bool,
    rdb_ver: u32,
    crc: u64,
    current_db: usize,
    shard_db: Vec<usize>,
    pending_prefix: Vec<u8>,
    staged_functions: Vec<String>,
}
```

- `buf: Vec<u8>` 与 `pos: usize`：尚未消费完的 TCP 字节暂存区及读指针。每轮 `feed()` 末尾若 `pos == buf.len()` 直接 `clear()`，若 `pos >= 64 KiB` 则 `buf.drain(..pos)` 压实内存（`L3041-L3047`），防止大 RDB 拖垮缓冲。
- `header_parsed: bool` / `rdb_ver: u32` / `crc: u64`：解析完 9 字节 `REDISxxxx` 头部后锁存版本（仅支持 v5–v12，旧版本返回 `FallbackRequired`），并逐记录增量更新 `crc64_update`，在读到 `OP_EOF` + 8 字节校验和时当场完成完整性校验。
- `current_db: usize` 与 `shard_db: Vec<usize>`：记录主库流当前的 `SELECTDB` 与每个目标分片上次收到的 DB 编号。一旦某个分片的 `out_chunks[sid]` 被取空后又写入非 0 号 DB 的键，或 `shard_db[sid] != current_db`，就补写一条 `OP_SELECTDB`（`L3006-L3011`），保证每个分片独立调用 `load_chunk` 时都能落到正确库。
- `pending_prefix: Vec<u8>`：暂存紧贴在键记录之前的 `OP_EXPIRETIME`（5 字节）或 `OP_EXPIRETIME_MS`（9 字节）原始字节。因为读到过期操作码时还不知道下一个键属于哪个分片，必须先缓存在这里，等解析完键名并算出 `target_shard(key)` 后再连同键值对字节一起拷贝进对应分片缓冲（`L3012-L3016`）。
- `staged_functions: Vec<String>`：暂存 `OP_FUNCTION2` 携带的 Lua 函数库源码，等所有分片提交成功后再统一安装。

---

### 2.2 `AofWriter` 与 `AofProgress`（`src/aof.rs:L61-L68`, `L205-L237`）

```rust
// src/aof.rs:L61-L68
#[derive(Debug, Default)]
pub struct AofProgress {
    pub appended: std::sync::atomic::AtomicU64,
    pub written: std::sync::atomic::AtomicU64,
    /// Appended bytes an fsync has made durable (WAITAOF's local copy).
    pub fsynced: std::sync::atomic::AtomicU64,
    /// errno of this shard's last failed AOF write, 0 once a write succeeds.
    pub write_error: std::sync::atomic::AtomicI32,
}
```

`AofProgress` 通过 `Arc` 跨线程共享，所有字节计数都是**跨 AOF 重写单调递增**的逻辑坐标，用来解耦写连接、`WAITAOF` 和重写换文件：
- `appended`：已编码进 `AofWriter.buffer` 的累计字节数。
- `written`：已通过 `write_all_at` 或 `pwrite` 交给操作系统页缓存的累计字节数。
- `fsynced`：已经 `sync_data()` 落盘的累计字节数，驱动 `WAITAOF` 本地副本计数。
- `write_error`：最近一次写失败的 `errno`（成功时清零）；配合全局计数 `AOF_SHARDS_IN_ERROR`（`L72`），正常路径只需一次 `Relaxed` 原子读即可跳过 `aof_write_misconf()` 检查，磁盘满时立刻返回 `-MISCONF`。

```rust
// src/aof.rs:L205-L237
pub struct AofWriter {
    buffer: Vec<u8>,
    spare_buffer: Option<Vec<u8>>,
    inflight_bytes: usize,
    counted_bytes: usize,
    account: Option<std::sync::Arc<crate::tiering::TieringStats>>,
    counted_cap: usize,
    file: Option<std::rc::Rc<monoio::fs::File>>,
    path: PathBuf,
    offset: u64,
    current_db: usize,
    inflight: usize,
    durable: u64,
    appended_total: u64,
    progress: std::sync::Arc<AofProgress>,
    incr_path: Option<PathBuf>,
}
```

- `buffer` / `spare_buffer`：经典双缓冲乒乓复用。`take_flush_chunk()` 把 `buffer` 用 `std::mem::replace` 换出做异步写，写完后若容量 ≤ 4 MiB 则 `clear()` 放回 `spare_buffer`（`L464-L469`），稳态下零堆分配。
- `counted_bytes` / `counted_cap` / `account`：把 `buffer` + `spare_buffer` + `inflight_bytes` 记入 `TieringStats::aof_buffer_bytes`（不计入 `maxmemory`，与 Redis 一致），仅在 `buffer.capacity()` 扩容变化时重算（`L413-L415`）。
- `offset` / `inflight` / `durable`：物理文件偏移、在途异步写块数、当前物理文件已 `fsync` 的偏移。因为多个异步任务可能各自领走预分配好 `offset` 的 chunk 并发写入，只有当 `inflight == 0` 时，`sync_data()` 才真正覆盖到当前 `offset`（`L559-L572`）。
- `incr_path: Option<PathBuf>`：运行时 `CONFIG SET appendonly yes` 动态开启 AOF 时的增量临时文件。在首次全量重写完成并原子 `rename` 到 `path` 之前，所有新写入只进 `incr_path`，确保中途崩溃不会留下缺少历史数据集的残缺主 AOF（`L279-L288`）。

---

### 2.3 `ReplicationBacklog`、`FullSyncCut` 与 `ConnectedReplica`（`src/replication.rs:L73-L137`, `L212-L216`, `L580-L589`）

```rust
// src/replication.rs:L580-L589
pub struct ReplicationBacklog {
    pub buffer: Vec<u8>,
    pub write_idx: usize,
    pub len: usize,
    pub max_size: usize,
    pub first_byte_offset: u64,
    pub stream_db: usize,
    /// An EXEC's block in the stream (see `TxStreamBlock`).
    pub tx_block: TxBlockState,
}
```

- `buffer` + `write_idx` + `len` + `max_size`：延迟分配的环形字节缓冲区。初始 `Vec::new()` 不占内存，在未达到 `max_size` 前像普通 `Vec` 一样 `extend_from_slice` 增长；一旦触顶则 `resize(max_size, 0)` 转为纯环形覆盖写（`L644-L673`）。
- `first_byte_offset: u64`：缓冲区中最老字节对应的全局复制偏移（从 1 起算，与 Redis 一致）。`can_partial_sync` 判断条件为 `target_offset <= current_master_offset + 1 && target_offset >= first_byte_offset`（`L704-L712`）。
- `stream_db: usize`：当前复制流处于哪个逻辑 DB。置为 `usize::MAX` 表示“未知”，强制下一条命令自动插入 `SELECT <db>`（用于主从切换、全量同步结束或有未 arm 分片跳过写入的场景，`L2319`, `L2931`）。
- `tx_block: TxBlockState`（`None` / `Pending` / `Open`）：延迟发送 `MULTI` 标记——只有事务内真产生了写命令流字节才在首字节前补发 `MULTI`，并在结束时补发 `EXEC`，只读事务不污染复制流。

```rust
// src/replication.rs:L212-L216
pub struct FullSyncCut {
    armed: Vec<std::sync::atomic::AtomicBool>,
    all_armed: std::sync::atomic::AtomicBool,
    pre: Mutex<Vec<u8>>,
}
```

`FullSyncCut` 是 Rudis **无 Fork 全量同步一致性的灵魂**：
- 没有 `fork()`，每个 Shard 线程只能在不同时间点各自序列化自己的数据快照。
- 某分片 `i` 序列化完自己后，立刻在自己的线程上调用 `arm_full_sync(id, i)` 把 `armed[i]` 置为 `true`。
- 此后在 `deliver()` → `append_locked()` 中，通过 `ConnectedReplica::delivery(shard)`（`L269-L282`）决定每个写操作的去向：
  - `armed[i] == false` → `Delivery::Skip`（变更已经落在该分片稍后要拍的快照里，绝不能重复发）
  - `armed[i] == true && !all_armed` → `Delivery::Buffer`（变更没进快照，暂存到 `pre`）
  - `all_armed == true` → `Delivery::Send`（所有分片拍完，`finish_full_sync()` 把 `pre` 接在快照后面发出，此后直通主复制流）

`ConnectedReplica`（`src/replication.rs:L73-L137`）则聚合了单个副本连接的全部状态：
- **流控与反压**：`pending: Mutex<Vec<u8>>` + `wake_queued: AtomicBool` 合并唤醒；`inflight` / `exempt_pending` / `exempt_inflight` 追踪在途字节并豁免槽迁移快照；`overflowed` / `soft_since_ms` 实施 `client-output-buffer-limit replica` 硬/软限流；`congested` 实现带迟滞（`threshold` 触发、`threshold / 2` 解除）的写路径背压 `repl-backpressure-threshold`（`L325-L350`）。
- **连接中断**：`conn_fd: Mutex<Option<i32>>` 保存套接字 fd，允许超限或主从历史切换时跨线程直接 `libc::shutdown(fd, SHUT_RDWR)` 唤醒阻塞中的写协程，并要求套接字关闭前必须先 `detach_fd()`（`L420-L457`）。
- **ACK 与状态机**：`ack_offset` / `aof_ack_offset` / `last_ack_time` 服务于 `WAIT`、`WAITAOF`、`min-replicas-to-write` 与 `repl-timeout` 断连检测；`sending_snapshot` / `is_rdb_channel` / `waiting_dual_channel` 驱动 `INFO replication` 状态展示。

---

### 2.4 `RdbSpool` 与 `SpoolSink`（`src/replication.rs:L4975-L5006`）

```rust
// src/replication.rs:L4975-L5006
enum SpoolSink {
    File {
        file: std::fs::File,
        path: std::path::PathBuf,
    },
    #[cfg(target_os = "linux")]
    Memfd(std::fs::File),
    Memory(Vec<u8>),
    Streaming {
        demux: crate::redis_rdb::StreamingRdbDemuxer,
        out_chunks: Vec<Vec<u8>>,
        status: crate::redis_rdb::StreamDemuxStatus,
    },
}

struct RdbSpool {
    sink: SpoolSink,
    header: RdbLen,
    written: usize,
    carry: Vec<u8>,
    crc: u64,
    tail: [u8; 8],
    tail_len: usize,
}
```

- 四种后端按配置自适应：`Streaming`（默认，零落盘、边收边并行加载）、`Memfd`（Linux 且开启 `repl-diskless-load` 且未设 `maxmemory`，匿名内存文件零 `Vec` 扩容拷贝且 `finish()` 时 O(1) `mmap`）、`File`（默认有盘或设了 `maxmemory`，写 `temp-repl-*.rdb` 后 `mmap` 并立即 `unlink`，依靠页缓存不计入堆内存）、`Memory`（非 Linux 或 `memfd_create` 失败回退）。
- `carry: Vec<u8>`：处理无盘复制 `$EOF:<40字节标记>` 跨 TCP 包边界的情况，始终扣留最后 39 字节防止误把截断的 EOF 标记当成 RDB 正文写出（`L5238-L5288`）。
- `crc: u64` + `tail: [u8; 8]`：滑动保留最后 8 字节（即 RDB v5+ 尾部 CRC64），其余正文在网络接收途中增量算完 CRC64，从而在 `finish()` 后通知各分片 `verify_crc = false`，省去 N 个分片重复扫描整份 RDB 算校验和的 CPU 开销。

---

## 3. 关键热路径逐段精读

### 3.1 精读一：`StreamingRdbDemuxer::feed` — 零解压按核切流（`src/redis_rdb.rs:L2987-L3049`）

```rust
// src/redis_rdb.rs:L2987-L3049
                t => match r.string() {
                    Ok(key) if t == TYPE_MODULE_2 && rdb_skip_unsupported_modules() => {
                        match skip_module_2(&mut r) {
                            Ok(module_id) => {
                                self.pending_prefix.clear();
                                crate::log_warning!(
                                    "Streaming RDB load: skipped unsupported Redis module key '{}' (module_id={module_id:#x})",
                                    String::from_utf8_lossy(&key)
                                );
                                Ok(None)
                            }
                            Err(e) => Err(e),
                        }
                    }
                    Ok(key) => match skip_value(t, &mut r) {
                        Ok(()) => {
                            let consumed = r.position();
                            let sid = crate::router::target_shard(&key, num_shards);
                            let dst = &mut out_chunks[sid];
                            if (dst.is_empty() && self.current_db != 0)
                                || self.shard_db[sid] != self.current_db
                            {
                                write_selectdb(dst, self.current_db);
                                self.shard_db[sid] = self.current_db;
                            }
                            if !self.pending_prefix.is_empty() {
                                dst.extend_from_slice(&self.pending_prefix);
                                self.pending_prefix.clear();
                            }
                            dst.extend_from_slice(&slice_rem[..consumed]);
                            Ok(None)
                        }
                        Err(e) => Err(e),
                    },
                    Err(e) => Err(e),
                },
            };

            match step_res {
                Ok(Some(status)) => return Ok(status),
                Ok(None) => {
                    let consumed = r.position();
                    self.crc = crate::table::crc64_update(self.crc, &slice_rem[..consumed]);
                    self.pos = step_start + consumed;
                }
                Err(e) if e.message() == "unexpected end of data" => {
                    // Incomplete record at end of current TCP buffer; wait for more bytes.
                    break;
                }
                Err(e) => return Err(e),
            }
        }
```

**设计要点**：
1. **零解压边界定位**：`skip_value(t, &mut r)` 只解析长度前缀跳过字节，**完全不做 LZF 解压，也不构造任何 `RudisValue` 对象**。主接收线程（Shard 0）只花极少 CPU 找到一条完整记录的字节范围 `slice_rem[..consumed]`，直接按 `target_shard(&key, num_shards)` 路由到目标分片。真正的 LZF 解压与哈希表插入由 N 个分片核在网络传输的同时并行完成。
2. **跨块 `SELECTDB` 恢复**：`out_chunks[sid]` 每攒满 16 KiB 就会被 `take_ready_stream_chunks()` 取走并替换为空 `Vec`，而目标分片每次 `load_chunk()` 结束都会 `select_db(0)`（`L2792`）。因此 `L3006` 特意判断 `(dst.is_empty() && self.current_db != 0)`，确保同一非零 DB 被拆成多个 chunk 时，每个新 chunk 开头都自动补上 `OP_SELECTDB`。
3. **优雅处理半包**：当 TCP 流在记录中间截断时，`Reader` 返回 `"unexpected end of data"`，外层 `match` 捕获后直接 `break`（不推进 `self.pos` 也不更新 `self.crc`），等下次 `feed()` 补齐字节后重扫该记录。

---

### 3.2 精读二：`AofWriter::write_through` 与 `sync_durable` — 写穿优化与组提交（`src/aof.rs:L548-L647`）

```rust
// src/aof.rs:L548-L596 (appendfsync always 组提交)
    pub async fn sync_durable(aof: &std::rc::Rc<std::cell::RefCell<Self>>) -> std::io::Result<()> {
        let (chunk, target, logical) = {
            let mut w = aof.borrow_mut();
            let c = w.take_flush_chunk();
            (c, w.offset, w.appended_total)
        };
        if let Some((file, chunk, offset)) = chunk {
            let (res, buf) = file.write_all_at(chunk, offset).await;
            aof.borrow_mut().chunk_written(&res, buf, offset);
            res?;
        }
        loop {
            let (durable, inflight) = {
                let w = aof.borrow();
                (w.durable, w.inflight)
            };
            if durable >= target {
                aof.borrow().mark_fsynced(logical);
                return Ok(());
            }
            if inflight == 0 {
                break;
            }
            monoio::time::sleep(std::time::Duration::from_micros(20)).await;
        }
        let file = aof.borrow().get_file();
        if let Some(file) = &file {
            let t0 = std::time::Instant::now();
            file.sync_data().await?;
            record_aof_fsync_us(t0.elapsed().as_micros() as u64);
        }
        let swapped = {
            let w = aof.borrow();
            match (&file, &w.file) {
                (Some(a), Some(b)) => !std::rc::Rc::ptr_eq(a, b),
                _ => false,
            }
        };
        if swapped {
            return Box::pin(Self::sync_durable(aof)).await;
        }
        let mut w = aof.borrow_mut();
        w.durable = w.durable.max(target);
        w.mark_fsynced(logical);
        Ok(())
    }
```

**设计要点**：
1. **Group Commit（组提交）**：多个并发连接在同一微秒内调用 `sync_durable()` 时，先由第一个到达者做 `sync_data()` 并把 `w.durable` 推高到 `target`；后续被唤醒的任务在 `L564` 发现 `durable >= target` 时直接搭便车返回，不再触发第二次昂贵的 `fdatasync`。
2. **防重写换文件漏刷**：在 `file.sync_data().await` 挂起期间，后台增量 AOF 重写可能刚好完成了 `swap_after_live_rewrite()`，把 `w.file` 换成了新文件。`L579-L591` 用 `Rc::ptr_eq` 检测到文件句柄易主后，通过 `Box::pin(Self::sync_durable(aof)).await` 递归重刷一次新文件。
3. **`everysec`/`no` 的同步 `pwrite` 捷径**（`L616-L685`）：在 `write_through()` 中，只要 `inflight == 0`，就调用 `write_pending_sync()` 直接用阻塞式 `FileExt::write_all_at`（底层 `pwrite`）把几 KB 数据写进 OS 页缓存，不经过 `io_uring` 异步提交/完成队列。注释直言：“每批走一次 `io_uring` 写再等待会让写吞吐直接腰斩”。同时，回复客户端前必须落进页缓存，保证进程 `kill -9` 不丢已确认的写请求。

---

### 3.3 精读三：`catch_up_and_swap` — 无阻塞 AOF 重写的“追尾 + 离核预刷 + 原子切换”（`src/aof.rs:L1249-L1343`）

```rust
// src/aof.rs:L1258-L1340
        if appended_end.saturating_sub(copied) <= TAIL_SYNC_BYTES {
            let reported = aof.borrow().progress.fsynced.load(Ordering::Acquire);
            let uncovered = match presynced {
                None => true,
                Some(p) => reported > mark.logical + (p - out_base),
            };
            if uncovered && presync_rounds < 3 {
                presync_rounds += 1;
                if written_end > copied {
                    copy(copied, written_end, &mut copied, &mut out_pos)?;
                }
                let upto = out_pos;
                sync_data_off_thread(&file).await?;
                presynced = Some(upto);
                continue;
            }
            break;
        }
        ...
    // The last bit and the switch, with no command in between.
    loop {
        {
            let mut w = aof.borrow_mut();
            if w.inflight == 0 {
                let mut t = SwitchTimer::start();
                w.write_pending_sync()?;
                t.lap("write pending");
                let end = w.offset;
                copy(copied, end, &mut copied, &mut out_pos)?;
                t.lap("copy tail");
                let covered = mark.logical + (presynced - out_base);
                let reported = w.progress.fsynced.load(Ordering::Acquire);
                let durable = if fsync_always || reported > covered {
                    file.sync_data()?;
                    out_pos
                } else {
                    presynced
                };
                t.lap("fsync new file");
                let target_path = install_shard_aof(dir, shard_id, tmp_path)?;
                ...
                let res = w.swap_after_live_rewrite(writer_file, out_pos, durable);
                drop(old);
                t.report();
                return res;
            }
        }
        monoio::time::sleep(std::time::Duration::from_micros(20)).await;
    }
```

**设计要点**：
1. **离核预刷消除切换毛刺**：重写前期通过 `AofImage` 把全量快照交由后台线程 `aof-rewrite` 写成 RDB Preamble；进入 `catch_up_and_swap` 后，每轮在命令间隙拷贝最多 `TAIL_COPY_BYTES`（4 MiB）旧 AOF 尾部并 `yield_now()`。当剩余尾部 ≤ `TAIL_SYNC_BYTES`（1 MiB）时，先调用 `sync_data_off_thread(&file).await`（最多 3 轮）把大头脏页在独立线程刷盘，避免临界切换区被 `fsync` 卡顿 5–12 ms。
2. **零丢失、零重复的临界区**：在 `monoio` 单线程事件循环里，只要 `L1300-L1339` 之间没有任何 `.await`，就不可能有新命令插进来执行。等 `w.inflight == 0` 后，一口气做完 `write_pending_sync` → 拷贝最后 ≤ 1 MiB 尾字节 → 按需 `sync_data`（仅当 `appendfsync always` 或旧文件已向 `WAITAOF` 汇报了更新的 `fsynced`）→ `rename` → `swap_after_live_rewrite`。
3. **后台截断防 `close()` 卡顿**：被替换的旧 AOF 已被 `rename` 解除链接，若在 Shard 线程直接 `close()` 最后一个 fd，Linux 内核同步回收几百 MB 页缓存和磁盘块会阻塞 Shard ~80 ms（400 MB）。`retire_replaced_file()`（`L777-L815`）先复制一份 `OwnedFd` 扔给后台线程 `aof-close`，由其执行 `set_len(0)` 异步释放磁盘块。

---

### 3.4 精读四：`ReplicationHub::finish_full_sync` 与 `append_locked` — 无 Fork 切点与 `psync_holes`（`src/replication.rs:L2317-L2346`, `L2893-L2933`）

```rust
// src/replication.rs:L2317-L2346
    pub fn finish_full_sync(&self, id: u64) -> (String, u64, Vec<u8>) {
        let mut backlog = self.backlog.write();
        backlog.stream_db = usize::MAX;
        let replid = self.replid();
        let offset = self.master_repl_offset.load(Ordering::SeqCst);
        let pre = match self.replicas.read().get(&id) {
            Some(rep) => match &rep.full_sync {
                Some(cut) => {
                    let pre = std::mem::take(&mut *cut.pre.lock());
                    cut.all_armed.store(true, Ordering::Release);
                    pre
                }
                None => Vec::new(),
            },
            None => Vec::new(),
        };
        let start = offset.saturating_sub(pre.len() as u64);
        if start < offset {
            self.psync_holes.lock().push((start, offset));
        }
        (replid, start, pre)
    }
```

**设计要点**：
1. **为什么会有 `psync_holes`（空洞区间）？**
   在无 Fork 模式下，假设 Shard 0 先拍完快照并 `arm`，Shard 1 还没拍完。期间全局 `backlog` 按时间顺序录入了：`[Shard 0 写 A, Shard 1 写 B, Shard 0 写 C]`。但副本的 `FullSyncCut.pre` 只缓冲了已 arm 分片的写（`[A, C]`），因为 `B` 已经进 Shard 1 的快照里了！
   因此副本收完快照 + `pre` 后，它的最终数据状态完全等价于全局偏移 `offset`，但在 `[offset - pre.len(), offset)` 这段过渡区间内，副本收到的字节序与主库 `backlog` 里的字节序**并不同构**！
   如果副本刚好在消费 `pre` 到一半时断线并拿着落在 `[start, offset)` 里的偏移回来请求 `PSYNC`，主库绝不能把 `backlog` 里对应偏移的字节发给它——`finish_full_sync` 把 `(start, offset)` 记入 `psync_holes`，`try_partial_resync()` 命中空洞就强制回退全量同步，彻底堵死了无 Fork 复制最隐蔽的边界 Bug。
2. **锁内定序、锁外唤醒**：`append_locked()`（`L2893-L2949`）在持有 `backlog` 写锁期间完成 `master_repl_offset.fetch_add`、`backlog.append` 和所有副本 `append_pending`，保证所有副本看到的字节流顺序与全局偏移完全一致；而可能触发系统调用的 `flume::Sender::send` 和超限 `libc::shutdown` 全部延后到锁外的 `wake_replicas()`（`L2953`）执行。

---

### 3.5 精读五：`RdbSpool::in_memory` 与 `run_shard_dfly_flow` — 零盘 `memfd_create` 与每核直连流（`src/replication.rs:L5074-L5110`, `L5986-L6066`）

```rust
// src/replication.rs:L5074-L5092 (Linux 零盘内存文件)
    fn in_memory(header: RdbLen) -> Self {
        #[cfg(target_os = "linux")]
        let sink = {
            use std::os::unix::io::FromRawFd;
            // SAFETY: null-terminated static name with MFD_CLOEXEC; on success
            // we immediately take sole ownership of the returned fd in `File`.
            let fd = unsafe { libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC) };
            if fd >= 0 {
                // SAFETY: `memfd_create` just returned a fresh owned fd >= 0.
                let file = unsafe { std::fs::File::from_raw_fd(fd) };
                SpoolSink::Memfd(file)
            } else {
                let cap = match header {
                    RdbLen::Bytes(n) => n.min(64 << 20),
                    RdbLen::Mark(_) => 1 << 20,
                };
                SpoolSink::Memory(Vec::with_capacity(cap))
            }
        };
```

**设计要点**：
1. **`memfd_create` + `MappedFile::from_file`**：当副本开启无盘加载（`repl-diskless-load`）且未配置 `maxmemory` 时，用 `Vec<u8>` 接收几 GB 的 `$EOF:` 流会触发多次翻倍 `realloc` + `memcpy` 峰值内存暴涨。Linux 上改用匿名内存文件 `memfd_create`，内核按页增量分配，无扩容拷贝，接收完毕后 `finish()`（`L5305-L5307`）直接 O(1) `mmap` 成 `Bytes::from_owner(map)` 交给多核并行解析。
2. **Rudis↔Rudis 每核直连 `DFLY FLOW`**：当主从同为 Rudis 且核数一致时（`L6139`），`run_parallel_dfly_flows()` 为每个核 `sid` 构造 `DflyFlowJob`，通过 `ShardMessage::RunDflyFlow` 直接派发到目标核的 `io_uring` 事件循环。`run_shard_dfly_flow()`（`L5885-L6098`）在**本核**独立建立 TCP 连接、收完 `$<len>` 分片 RDB 块、本地 `load_chunk()` 装入暂存 `ShardDb`，等所有核都装载完成后统一 `adopt_loaded_dataset()` 原子切换，随后就在同一条 TCP 连接上原地解析增量命令直接写入本地 `ShardDb`，彻底消除 Shard 0 单核网络瓶颈与跨核邮箱拷贝。（注：该路径目前存在若干未完善的复制状态与取消隐患，详见第 5 节审计。）

---

## 4. Rust 语法与惯用法小课堂

本章涉及大量系统编程与底层 OS 交互，挑出 5 个最具代表性的 Rust 惯用法：

1. **C 字符串字面量与 `memfd_create` FFI（`src/replication.rs:L5080-L5083`）**
   - `c"rudis-rdb-spool".as_ptr()` 是 Rust 1.77 引入的 `CStr` 字面量语法，编译期保证末尾带 `\0`，零运行时分配。
   - `libc::memfd_create` 返回裸整数 `RawFd`（失败为 `-1`），检查 `fd >= 0` 后立刻用 `unsafe { std::fs::File::from_raw_fd(fd) }` 移交 RAII 所有权，之后无论正常结束还是提前 `?` 返回，都会自动 `close(fd)`。

2. **`ManuallyDrop` 临时借用裸文件描述符（`src/aof.rs:L669-L674`）**
   - `monoio::fs::File` 没有提供同步 `pwrite`，因此 `write_pending_sync()` 通过 `std::fs::File::from_raw_fd(file.as_raw_fd())` 临时包装成标准库 `File` 来调用 `FileExt::write_all_at`。
   - 如果不包一层 `std::mem::ManuallyDrop::new(...)`，函数返回时这个临时 `std::fs::File` 会把底层 fd 关闭掉，导致 `monoio::fs::File` 变成悬垂 fd！`ManuallyDrop` 禁止析构，同时代码还用了更现代的 `BorrowedFd::borrow_raw`（`L782`）在 `retire_replaced_file` 中安全克隆 `OwnedFd`。

3. **`mmap` + `Bytes::from_owner` 零拷贝跨核共享（`src/aof.rs:L1574-L1652`, `src/replication.rs:L5302`）**
   - `MappedFile` 内部保存 `ptr: *mut c_void` 与 `len: usize`，实现 `Deref<Target = [u8]>`、`AsRef<[u8]>`、`Drop`（调用 `munmap`），并手动标记 `unsafe impl Send + Sync`（只读映射可安全跨线程共享读）。
   - `bytes::Bytes::from_owner(map)`（`bytes` 1.9+ API）把 `MappedFile` 装箱为引用计数的共享所有者，后续 `.clone()` 或切片传给 N 个 Shard 线程全都是 O(1) 原子加减，直到最后一个分片加载完毕才触发 `munmap`。

4. **延迟分配的环形缓冲与位运算回绕（`src/replication.rs:L639-L734`）**
   - `ReplicationBacklog` 用 `read_start = (self.write_idx + self.max_size - diff_len) % self.max_size` 计算环形读取起点（加 `max_size` 防止无符号减法下溢），再用 `first_chunk = (self.max_size - read_start).min(diff_len)` 分最多两段 `copy_from_slice` 拷出连续字节，比逐字节取模快一个数量级。

5. **`Arc<AtomicU64>` 内存序配对与单核无 `.await` 临界区**
   - `AofProgress` 中写线程用 `Ordering::Release` 更新 `appended`/`written`/`fsynced`，读线程用 `Ordering::Acquire` 读取，构成标准的 Release-Acquire 同步边。
   - 在 `monoio` 单线程协作式调度器里，**两处 `.await` 之间的同步代码块天然互斥**：`swap_after_rewrite()`（`src/aof.rs:L739-L767`）和 `catch_up_and_swap()` 临界切换（`L1300-L1339`）正是利用这一特性，不用加任何锁就保证了“没有任何客户端命令能在换文件间隙插入”。

---

## 5. 代码质量与风险审计清单（AI 代码排雷）

以下均为逐行核实后的**真实缺陷或高危隐患**（所有行号均对应当前仓库源码）：

| 严重度 | 位置 | 问题与根因 | 影响与修复建议 |
|---|---|---|---|
| **高危（内存/FD 安全）** | `src/replication.rs:L5547-L5617` + `L7358-L7395` | **`SideReader` 缺少 `Drop` 实现，存在 Use-After-Close 竞态**。`SideReader::start(fd, budget)` 派生后台 OS 线程 `repl-side-read` 持续对裸 `fd` 调用 `unsafe { libc::poll / libc::read }`，仅在 `fn finish(self)` 里置位 `stop` 并 `join()`。若 `run_replica_worker` 在 `L7369-L7392` 的 `.await` 处被取消或 panic，`side` 被析构却不会停线程，紧接着 `stream` 关闭 `fd`，后台线程仍会对已关闭/被复用的 `fd` 执行 `read()`。 | 为 `SideReader` 实现 `Drop`（将 `thread` 改为 `Option<JoinHandle<...>>`，在 `drop` 中置 `stop = true` 并 `join()`），彻底消除取消路径上的 fd-reuse 竞态。 |
| **高危（数据重复/状态失真）** | `src/replication.rs:L6233`, `L6441`, `L6027-L6096` | **`DFLY FLOW` 硬编码偏移 `0` 且稳态不更新全局复制偏移/积压缓冲**。`run_parallel_dfly_flows` 调用 `hub.finish_full_resync(&master_replid, 0)` 把 `master_repl_offset` 置为 `0` 且打开 `cached_master = true`；稳态 `run_shard_dfly_flow` 只维护局部 `flow_offset`，从不更新 `hub.master_repl_offset` 或调用 `hub.feed_from_master`。 | 1) 若 DFLY FLOW 断开后回退到标准 PSYNC2，副本会发出 `PSYNC <master_replid> 1`；若主库 backlog 仍从 1 开始，主库会回 `+CONTINUE` 并**重放快照里已包含的历史写命令**（导致 `INCR`/`RPUSH`/`APPEND` 等非幂等命令数据损坏）。2) `INFO replication` 偏移恒为 0，级联从库不可用。建议在 DFLY FLOW 握手/快照中禁用 `cached_master`（或同步真实全局偏移）。 |
| **中高危（数据静默丢失）** | `src/aof.rs:L478-L499` | **`AofWriter::chunk_written` 在多块并发在途时丢弃失败块**。当存在多个并发 `take_flush_chunk()` 在途写入（如 chunk A 在 `[0..100)`，chunk B 在 `[100..200)`），若较早的 chunk A 写失败（如 `ENOSPC`），判断 `offset + chunk.len() as u64 == self.offset`（`100 == 200`）为 `false`，chunk A 被静默丢弃；随后若 chunk B 成功或磁盘恢复，`record_write(Ok(()))` 会清除 `-MISCONF` 并推进 `progress.written`，导致 AOF 永久出现数据空洞。 | 限制并发在途写入最多 1 块（或按 `offset` 顺序维护失败重试队列），并在存在未恢复失败块时禁止清除 `write_error` 或推进 `written`。 |
| **中高危（数据静默截断）** | `src/replication.rs:L6392-L6408` | **异构核数 `DFLY FLOW` 忽略 `StreamingRdbDemuxer::feed` 的 `FallbackRequired` 状态**。当 `master_shards != router.num_shards` 时，`L6396` 只检查 `if let Err(e) = demux.feed(&leftover_chunk, &mut out_chunks)`，丢弃了 `Ok(status)`。一旦分片块中出现 `rudis-ext`（JSON/Vector/Search/CRDT/Stream XNACK），`demux.feed` 会立即返回 `Ok(StreamDemuxStatus::FallbackRequired)`，导致该记录及之后的所有键被**静默丢弃**。 | 检查 `Ok(StreamDemuxStatus::FallbackRequired)` 并回退到完整 `load_chunk` / 报错中止；另 `L6279` 的 `let same_shard_count = master_shards == router.num_shards;` 为死代码（`L6139` 已提前返回），可一并清理。 |
| **中危（任务/连接泄漏）** | `src/replication.rs:L6031-L6096`, `L6468-L6545` | **`DFLY FLOW` 稳态 `s.read().await` 无超时且无套接字中断机制**。`run_shard_dfly_flow`（`L6086`）和异构流任务（`L6532`）直接阻塞在 `s.read(rbuf).await`，既没有包 `within_repl_timeout`（不响应 `repl-timeout`），也没把 fd 注册到可 `shutdown()` 的句柄中。执行 `REPLICAOF NO ONE` 置位 `stop_flag` 后，若主库空闲无写入，N 个核上的流任务与 TCP 连接会无限期挂起泄漏。 | 为每个 flow 的 `TcpStream` 保存可 `shutdown(SHUT_RDWR)` 的 fd 守卫并在设置 `stop_flag` 时主动中断，同时为稳态读加上 `repl-timeout` 超时检测。 |
| **低中危（协议兼容与校验）** | `src/redis_rdb.rs:L2886-L2901`, `src/replication.rs:L5168-L5180` | **`StreamingRdbDemuxer` 漏处理 `OP_FUNCTION_PRE_GA` 且忽略 `OP_EOF` 后的尾部垃圾字节**。与 `load_records`（`L2519-L2529`）不同，`StreamingRdbDemuxer` 未匹配 `OP_FUNCTION_PRE_GA`（246），遇到 Redis 7.0 RC 生成的 RDB 会报错中断；此外一旦 `status` 变为 `Done`，`RdbSpool::write_rdb_bytes` 直接忽略剩余字节，不像 `load_file_with_crc`（`L2661-L2666`）那样拒绝 `OP_EOF` 后的脏数据。 | 在 `StreamingRdbDemuxer::feed` 中补齐 `OP_FUNCTION_PRE_GA` 跳过分支，并在 `Done` 后检测非空尾字节返回 `InvalidData`。 |
| **低危（性能退化与 Panic 面）** | `src/aof.rs:L1530-L1539`, `L1010-L1033` | **1) `APPENDFSYNC_ALWAYS_ANY` 只升不降**：一旦进程内执行过一次 `CONFIG SET appendfsync always`，切回 `everysec`/`no` 后该全局标志永不清零，`note_appended()`（`L419-L421`）将永久在每次 AOF 追加上做跨核共享缓存行原子加 `AOF_APPENDS.fetch_add`。**2) `rewrite_live_inner` 两处 `.expect()`**：依赖调用方保证单核不会并发触发两次增量重写。 | `set_appendfsync` 切离 `always` 时扫描 `FSYNC_ALWAYS` map 重算 `APPENDFSYNC_ALWAYS_ANY`；将两处 `.expect()` 改为返回 `LiveRewriteError::Fallback`。 |

> **排雷核查备注**：`src/redis_rdb.rs:L677-L689` 中 `lp_backlen_size()` 写成 `l < 16383` / `l < 2097151` / `l < 268435455`（而非 `<=`），初看像 off-by-one Bug，但这是**刻意复刻 Redis/Valkey `listpack.c::lpEncodeBacklen` 的历史二进制兼容行为**，并非缺陷，切勿误改。

---

## 6. 验证入口

在项目根目录可直接运行以下针对性单元测试，覆盖 RDB 编解码/流式分片、AOF 写入与增量重写、以及 PSYNC2/双通道/DFLY FLOW 复制逻辑：

```bash
# 1. RDB 编解码、LZF/listpack/ziplist、异常输入防 panic 与 StreamingRdbDemuxer 测试
cargo test --lib redis_rdb::tests

# 2. AOF 编码、写穿、组提交、mmap 回放、截断恢复与无阻塞增量重写测试
cargo test --lib aof::tests

# 3. 复制积压环形缓冲、PSYNC2、FullSyncCut、psync_holes、RdbSpool 与流控反压测试
cargo test --lib replication::tests

# 4. 聚焦流式 RDB 与不支持模块跳过测试
cargo test --lib rdb_skip_unsupported_modules_flag_controls_module2_and_aux
```
