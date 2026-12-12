# 第 6 章：持久化与主从复制

> **本章回答的问题**
>
> 1. 不用 `fork()`，怎样生成一致的 RDB 快照？
> 2. `appendfsync always` 下 AOF 怎样做组提交？AOF 重写怎样不阻塞服务？
> 3. 主从全量同步怎样按核并行？之后的增量复制（`PSYNC2`）怎样衔接？
> 4. 从 Valkey/Redis 在线迁移时，收到的 RDB 怎样边收边分发给各个核？
> 5. 不用外部同步组件，怎样原生直连 PostgreSQL `pgoutput` 与 MySQL Binlog v4 并按事务流水线回环写入？
>
> **配套阅读**：建议先读[博客第 4 篇](../blog/zh-CN/04-persistence-replication-and-zero-downtime-migration.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/redis_rdb.rs`（约 4,250 行）：Redis/Valkey RDB v1–v12 与 DUMP 编解码、LZF/listpack/ziplist 解析、异步让出式加载、`StreamingRdbDemuxer` 零解压流式按核分发
> - `src/aof.rs`（约 3,400 行）：每核 `AofWriter` 双缓冲与 `pwrite` 写穿、`appendfsync always` 组提交、`MappedFile` 零拷贝 `mmap` 回放、无阻塞增量重写与后台截断关闭
> - `src/replication.rs`（约 4,900 行）：`ReplicationHub`、`ReplicationBacklog` 环形积压缓冲、`FullSyncCut` 无 Fork 每核切点与 `psync_holes`、`RdbSpool` 四后端落盘、双通道复制与每核并行 `DFLY FLOW`
> - `src/replication/sync.rs`：全量同步数据的接收与装载，包括 `RdbSpool`（含 `memfd_create` 内存文件）与每核并行的 `DFLY FLOW`（原在 `src/replication.rs`，已拆出）
> - `src/cdc.rs`（约 4,030 行）：原生数据库 CDC 引擎，内置 PostgreSQL v3 `pgoutput` 逻辑复制、MySQL v10 行级 Binlog v4 解码、统一 `PgOutputMsg` 变更中间表示、`BufReader` 流水线回环写入、`CDC.WAIT` 零自旋 LSN 屏障与原子检查点持久化

---

## 一、文件职责与完整流程

Redis 靠 `fork()` 做三件事：RDB 快照、AOF 重写、主从全量同步。在每核一线程的架构里，`fork()` 有几个问题：写时复制（COW）可能让内存翻倍，复制页表会造成延迟毛刺，而且和多线程状态、异步 `io_uring` 很难相处。

Rudis 完全不用 `fork()`，把持久化和复制拆成三条在用户态运行、相互配合的流水线：RDB 编解码、每核独立的 AOF、主从复制。

### 1. `src/redis_rdb.rs`：RDB 的读写与流式切分

这个文件负责所有二进制快照的读写，既要和 Redis/Valkey 的格式完全兼容，也要能多核并行加载。

1. **兼容各版本的 RDB 格式。**
   - 写：标准类型（String、List、Hash、Set、ZSet、Stream）按标准 RDB v11 格式编码；Rudis 自己的扩展类型（JSON、Vector、Search 索引、CRDT、Stream 的扩展状态）放进名为 `rudis-ext` 的 AUX 字段。这样不破坏标准格式，也能完整保存和恢复。
   - 读：支持 RDB v1–v12，以及历史上的紧凑编码（LZF 压缩、ziplist、listpack、intset、zipmap）。
2. **启动时用 `mmap` 加载，必要时边加载边让出 CPU。** 启动时，`load_file_with_crc` 以只读内存映射的方式打开本地 RDB，每个分片只挑出属于自己的 key（按 `target_shard(key)` 过滤）。从库开启了异步加载（`async_loading`：一边对外提供读服务，一边装载全量快照）时，改用 `load_file_async_with_crc`，每加载 128 个 key 或校验 1 MB 的 CRC64，就让出一次 CPU，不阻塞客户端。
3. **边接收边按核分发（`StreamingRdbDemuxer`）。** 全量同步时，如果先把整份 RDB 写到磁盘，再让 N 个核各自从头扫一遍，既浪费磁盘 I/O，又重复消耗 CPU。
   `StreamingRdbDemuxer::feed` 在网络数据到达时就开始处理：只解析每条记录的头部和 key，用 `skip_value` 跳过值本身——**不解压 LZF，也不构造内存对象**——算出 `target_shard(key)` 后，把这条记录的原始字节放进对应分片的队列 `out_chunks[sid]`。各个核在传输进行中就并行地解压、插入。
   - 它会记住每个分片当前的 `SELECTDB` 状态，以及紧挨在 key 前面的过期时间前缀（`pending_prefix`），保证一条记录跨两个数据块时语义不变；
   - 同时增量计算整份 RDB 的 CRC64。

### 2. `src/aof.rs`：每核独立的 AOF

每个 Shard 有自己的 AOF：写入、重放、不阻塞服务的重写。目标是把 `fsync` 的延迟和换文件时的抖动降到最低。

1. **两块缓冲交替使用，并记录写入进度。**
   - 每个核有一个 `AofWriter`，用 `buffer` 和 `spare_buffer` 两块缓冲轮流使用（归还时容量不超过 4 MiB 就清空保留），稳定运行时不分配堆内存。命令直接编码成 RESP 字节追加进去。
   - 跨线程共享的 `AofProgress` 用三个只增不减的原子字节位置（`appended` / `written` / `fsynced`），向 `WAITAOF` 和重写流程报告进度。
   - 写盘失败时记下 `errno` 并增加全局错误计数；写命令只需一次无锁的原子读，就能在磁盘满时立刻返回 `-MISCONF`。
   - 运行中用 `appendonly yes` 打开 AOF 时，先写到一个临时的增量文件 `incr_path`，等第一次全量重写完成、原子重命名之后才正式启用。这样中途崩溃不会留下缺少历史数据的 AOF。
2. **`everysec`/`no` 走同步写，`always` 做组提交。**
   - `everysec` 和 `no` 模式下，只要当前没有正在进行的异步写（`inflight == 0`），`write_through` 就直接用同步的 `pwrite` 把几 KB 的缓冲写进操作系统页缓存。这避免了每批都走一次 `io_uring` 往返导致吞吐减半，也保证进程被 `kill -9` 时，已经回复给客户端的数据不会丢。后台定时器每秒做一次 `fsync`，推进 `fsynced`。
   - `always` 模式下，多个连接的写请求在 `sync_durable` 里汇合成一次提交（group commit）：先到的负责写入并调用 `sync_data()`，然后推进 `durable` 位置；后到的发现自己要求的位置已经被覆盖，直接返回。它还会通过比较文件指针发现后台重写换了文件，必要时重新刷一次。
3. **不用 `fork()` 的 AOF 重写，旧文件在后台回收。**
   - 执行 `BGREWRITEAOF` 时，`rewrite_shard_aof_live` 先同步拍下本分片的轻量内存视图（`AofImage`）和当前的逻辑位置，交给后台线程 `aof-rewrite` 写出 RDB 前导头和全量快照。
   - 快照写完后进入 `catch_up_and_swap`：利用命令之间的空隙，每次最多拷贝 4 MiB 旧 AOF 的尾部，然后让出 CPU。剩余尾部小于 1 MiB 时，先派一个独立线程做最多 3 轮预 `fsync`，把大部分脏页提前刷掉。
   - 最后等正在进行的异步写清零。单线程事件循环里，只要中间没有 `.await` 就不会被打断，于是可以一次完成：拷贝最后不到 1 MiB 的尾部、需要时补一次刷盘、原子 `rename`、切换 `AofWriter` 的文件句柄。
   - 被换下来的旧文件可能有几百 MB，在 Shard 线程里直接 `close()` 会让内核同步释放磁盘块，卡住几十毫秒。所以文件描述符交给专门的后台线程 `aof-close` 去截断和关闭。
4. **用只读 `mmap` 回放。** 启动时重放 AOF 或解析本地 RDB，都用 `MappedFile` 以 `MAP_PRIVATE` + `MADV_SEQUENTIAL`（提示内核顺序预读）映射整个文件，再用 `bytes::Bytes::from_owner` 零拷贝地共享给多个分片线程。

### 3. `src/replication.rs` 与 `src/replication/sync.rs`：主从复制

这部分实现主库一侧的复制枢纽 `ReplicationHub` 和从库一侧的状态机 `run_replica_worker`，既兼容标准的 Redis/Valkey 协议，也支持 Rudis 之间的多核并行同步。

1. **主库：给写入定序、维护积压缓冲、控制流量。** 所有分片的写命令都汇总到 `ReplicationHub::deliver`。为了让所有从库看到完全相同的字节流顺序，主库在持有 `backlog` 写锁时做三件事：
   - 推进全局的 `master_repl_offset`；
   - 写进环形积压缓冲 `ReplicationBacklog`（没写满之前像 `Vec` 一样增长，满了之后原地循环覆盖）；
   - 拷贝到每个从库的待发缓冲 `pending`。

   可能触发系统调用的操作——唤醒发送任务（`flume`）、断开超限的从库（`libc::shutdown`）——都放到锁外执行。每个 `ConnectedReplica` 还维护：输出缓冲的软/硬上限；带迟滞的写路径背压（`repl-backpressure-threshold`）；以及 `WAIT`、`WAITAOF`、`min-replicas-to-write` 需要的 ACK 位置。
2. **没有 `fork()` 时的全量同步切点（`FullSyncCut`）和“空洞”保护（`psync_holes`）。** 没有 `fork()`，各分片只能在不同时刻依次拍快照。处理方法是：
   - 分片 `i` 拍完快照后，立即调用 `arm_full_sync`，把 `armed[i]` 设为 `true`；
   - 之后，还没拍快照的分片上的新写入直接跳过，因为它们会包含在该分片稍后拍的快照里；已经拍完的分片上的新写入，暂存进 `FullSyncCut.pre`；
   - 所有分片都拍完后，`finish_full_sync` 把 `pre` 接在快照后面发给从库。

   过渡期间 `pre` 只收了一部分分片的写入，它的字节顺序和全局 `backlog` 对不上。所以主库把这段 `[start, offset)` 区间登记进 `psync_holes`。如果某个从库恰好在这个区间断线、回来请求 `PSYNC`，`try_partial_resync` 发现落在空洞里，就强制改走全量同步，避免数据错乱。
3. **从库：握手后选择三种同步方式之一。** 从库建立连接、完成 `PING`、`AUTH`、`REPLCONF` 握手后，根据对端的能力选择：
   - **A. Rudis 之间的每核并行 `DFLY FLOW`**：主从都是 Rudis 且核数相同时，进入多流模式。每个分片在自己的 `io_uring` 线程上运行 `run_shard_dfly_flow`，N 条 TCP 连接并行接收各分片的快照并直接装载；进入稳定状态后，继续在本核直接接收增量命令。这样就不存在“Shard 0 一个核收所有数据、再分发给其他核”的瓶颈。
   - **B. 双通道复制**：协商 `dual-channel` 后，一条连接专门接收 RDB 快照，主连接上的后台 `SideReader` 同时缓存这段时间产生的增量命令，缩短全量同步的切换窗口。
   - **C. 标准 PSYNC2**：发送 `PSYNC <replid> <offset+1>`。收到 `+CONTINUE` 就直接增量追赶，并定期回报 `REPLCONF ACK`；收到 `+FULLRESYNC` 则交给 `RdbSpool`（在 `src/replication/sync.rs`）接收数据。`RdbSpool` 有四种后端，按配置选择：
     - `Streaming`（默认）：边收边用 `StreamingRdbDemuxer` 按核并行装载；
     - `Memfd`（Linux 无盘模式）：用 `memfd_create` 创建匿名内存文件，避免 `Vec` 扩容时翻倍复制，装载时 O(1) 地 `mmap`；
     - `File`：写到临时文件后 `mmap`，并立即 `unlink`；
     - `Memory`：以上都不可用时的回退方案。

### 4. `src/cdc.rs`：原生数据库 CDC（PostgreSQL `pgoutput` 与 MySQL Binlog v4）

除了 Redis/Valkey 主从复制，Rudis 还把数据库变更捕获（CDC）直接做进了内核，通过 `CDC.CREATE` / `STATUS` / `LIST` / `PAUSE` / `RESUME` / `DROP` / `WAIT` 管理订阅，无需额外部署 Debezium 或 Kafka Connect：

1. **PostgreSQL v3 `pgoutput` 逻辑复制与初始快照。** `run_single_session` 建立 TCP 连接并完成明文或 MD5 认证（`pg_md5_password`）后，若配置了 `SNAPSHOT yes` 且当前 `resume_lsn == 0`，先由 `run_pg_initial_snapshot` 发送 `SELECT * FROM <table>`，解析 `RowDescription`（`T`）与 `DataRow`（`D`）并以每 256 行一批刷入流水线；随后发送 `START_REPLICATION SLOT ... LOGICAL ... (proto_version '1', publication_names '...')`，在 `CopyBoth` 循环中消费 `XLogData`（`w`）与 `PrimaryKeepalive`（`k`），由 `parse_pgoutput_message` 解析表结构与行变更，并在服务端要求回执时发送 `StandbyStatusUpdate` 推进槽位。
2. **MySQL v10 线协议与行级 Binlog v4。** `run_mysql_session` 读取 v10 握手包，使用 `mysql_native_password_scramble` 完成 `HandshakeResponse41` 认证，随后通过 `build_mysql_binlog_dump` 发送 `COM_BINLOG_DUMP` 拉取二进制日志流。在事件循环中，它根据 `FORMAT_DESCRIPTION_EVENT` 自动检测 4 字节 CRC32 校验尾部，用 `parse_mysql_table_map_event` 维护 `table_id` 到列类型的映射，并用 `parse_mysql_rows_event` 解析 V1/V2 版本的 `WRITE_ROWS_EVENT`、`UPDATE_ROWS_EVENT`、`DELETE_ROWS_EVENT`，直至收到 `XID_EVENT` 提交事务。
3. **统一 `PgOutputMsg` 中间表示与回环流水线落盘。** PostgreSQL 与 MySQL 两条解码路径在事务内都将变更归一为 `Vec<PgOutputMsg>`（`Insert` / `Update` / `Delete` / `Truncate`）。事务提交时，`apply_tx_ops` 按键模板插值（`interpolate_key` / `interpolate_key_with_fallback`）与目标格式 `CdcFormat`（`Hash`、`Json`、`Invalidate`、`UpdateExisting`），经 `RespClient::queue` 拼装 RESP2 命令，再由 `RespClient::flush_pipeline` 通过带 16 KiB `io::BufReader<TcpStream>` 的本地回环连接一次 `write_all` 批量发出并读回全部响应，断线时自动重连重试一次。
4. **零自旋 `CDC.WAIT` 与原子 LSN 检查点。** 事务应用完成后，`CdcSubscription::advance_lsn` 用 CAS 推进 `applied_lsn` 并唤醒所有目标 LSN 已满足的 `flume::bounded(1)` 等待者，支撑 `wait_for_lsn` 实现读己之写（Read-Your-Writes）屏障；同时 `persist_checkpoints` 以 1 秒节流（支持强制刷盘）将 `{订阅名 -> applied_lsn}` 写入 `.json.tmp` 后原子 `rename` 到 `rudis_cdc_checkpoints_{port}.json`，重启后由 `load_checkpoint_lsn` 续传。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/redis_rdb.rs:L2606-L2668` | `load_file_with_crc` | 同步加载 RDB 文件，支持跳过已验证 CRC64 与按 `shard_id` 过滤键 |
| `src/redis_rdb.rs:L2692-L2771` | `load_file_async_with_crc` | 异步分步加载（每 128 键 / 1 MB CRC 让出），支持副本边服务边加载 |
| `src/redis_rdb.rs:L2850-L3050` | `StreamingRdbDemuxer::feed` | 边收 TCP 流边按 `target_shard(key)` 切出原始 RDB 记录，零解压并增量算 CRC64 |
| `src/aof.rs:L579-L630` | `AofWriter::sync_durable` | `appendfsync always` 组提交：写缓冲、等在途块、`sync_data()`、检测重写换文件 |
| `src/aof.rs:L650-L681` | `AofWriter::write_through` | `everysec`/`no` 写穿捷径：无在途块时直接同步 `pwrite` 进页缓存 |
| `src/aof.rs:L917-L944` | `rewrite_shard_aof_live` | 无 Fork 增量 AOF 重写入口：构建分片 `AofImage` 并交后台线程写 RDB Preamble |
| `src/aof.rs:L1245-L1382` | `catch_up_and_swap` | 增量追尾、离核预 `fsync`、单核无命令穿插临界 `rename` 与 `AofWriter` 切换 |
| `src/aof.rs:L1612-L1690` | `MappedFile` | `mmap(PROT_READ, MAP_PRIVATE)` + `MADV_SEQUENTIAL` 只读文件映射 |
| `src/replication.rs:L2306-L2341` | `arm_full_sync` / `finish_full_sync` | 无 Fork 每核全量快照切点管理与乱序区间 `psync_holes` 登记 |
| `src/replication.rs:L2661-L2696` | `try_partial_resync` | PSYNC2 部分重同步判定（校验 `replid`、积压范围与 `psync_holes`） |
| `src/replication.rs:L2730-L2952` | `deliver` / `append_locked` | 主节点复制分发核心：锁内定序写 backlog 与副本缓冲，锁外唤醒写协程 |
| `src/replication/sync.rs:L116-L469` | `RdbSpool` | 全量同步 RDB 接收器：统一封装 `Streaming`/`Memfd`/`File`/`Memory` 四种后端 |
| `src/replication/sync.rs:L1034-L1247` | `run_shard_dfly_flow` | 单核原生 `DFLY FLOW` 协程：在本核 `io_uring` 建连、收块、装载并消费增量流 |
| `src/cdc.rs:L290-L404` | `parse_pgoutput_message` | 解码 PostgreSQL `pgoutput` 逻辑复制帧为统一 `PgOutputMsg` 中间表示 |
| `src/cdc.rs:L1152-L1187` | `RespClient::flush_pipeline` | 通过 `BufReader<TcpStream>` 将事务内排队的 RESP2 命令一次写出并批量读回 |
| `src/cdc.rs:L1432-L1470` | `persist_checkpoints` | 1 秒节流原子持久化各订阅 `applied_lsn`（`.json.tmp` + `rename`） |
| `src/cdc.rs:L1478-L1513` | `wait_for_lsn` | `CDC.WAIT` 零自旋 LSN 屏障：原子快路径 + `flume::bounded(1)` 超时等待 |
| `src/cdc.rs:L1653-L1735` | `apply_tx_ops` | 消费统一 `PgOutputMsg` 事务批次，插值键名并按 `CdcFormat` 排队刷入回环 |
| `src/cdc.rs:L1860-L1915` | `run_pg_initial_snapshot` | PG `SNAPSHOT yes` 初始全量表扫描，每 256 行刷新一次回环流水线 |
| `src/cdc.rs:L1948-L2157` | `run_single_session` | PG v3 流式复制主循环：认证、可选快照、`START_REPLICATION` 与心跳回执 |
| `src/cdc.rs:L2432-L2496` | `parse_mysql_table_map_event` | 解析 MySQL Binlog v4 `TABLE_MAP_EVENT`（表 ID、库表名、列类型与元数据） |
| `src/cdc.rs:L2585-L2652` | `parse_mysql_rows_event` | 解析 MySQL V1/V2 行变更事件并归一为 `Vec<PgOutputMsg>` |
| `src/cdc.rs:L2801-L3044` | `run_mysql_session` | MySQL v10 握手认证、`COM_BINLOG_DUMP` 与 Binlog v4 事件消费主循环 |

---

## 二、核心源码精读

下面是本章最关键的 5 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`StreamingRdbDemuxer::feed` — 零解压按核切流与半包恢复

**源码位置**：`src/redis_rdb.rs:L2969-L3036`

```rust
                t => match r.string() {
                    // 若开启了「跳过不支持的 Redis 模块」开关，遇到 MODULE_2 记录直接跳过，
                    // 同时清空之前暂存的过期时间前缀，防止误贴到下一条键上。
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
                    // 关键优化：不解压：skip_value 只按长度前缀跳过值体字节，
                    // 完全不做 LZF 解压也不构造对象，把重活均匀摊给 N 个目标分片并行完成。
                    Ok(key) => match skip_value(t, &mut r) {
                        Ok(()) => {
                            let consumed = r.position();
                            // 按键名哈希算出归属分片号，拿到该分片对应的输出缓冲区可变引用。
                            let sid = crate::router::target_shard(&key, num_shards);
                            let dst = &mut out_chunks[sid];
                            // out_chunks[sid] 攒满 16 KiB 会被取走并置空，而目标分片每次 load_chunk
                            // 结束会重置回 DB 0；因此新块为空且当前在非 0 号库时必须补写 SELECTDB。
                            if (dst.is_empty() && self.current_db != 0)
                                || self.shard_db[sid] != self.current_db
                            {
                                write_selectdb(dst, self.current_db);
                                self.shard_db[sid] = self.current_db;
                            }
                            // 先补上紧贴在该键之前的过期时间前缀（OP_EXPIRETIME[_MS]），再拷入原始记录。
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
                // 遇到 OP_EOF 或需要回退的旧版本/扩展记录，立即把状态返回给调用方。
                Ok(Some(status)) => return Ok(status),
                Ok(None) => {
                    // 整条记录完整消费成功后，才推进读指针并增量更新 CRC64 校验和。
                    let consumed = r.position();
                    self.crc = crate::table::crc64_update(self.crc, &slice_rem[..consumed]);
                    self.pos = step_start + consumed;
                }
                // Rust 的 match 守卫（`if ...`）：TCP 流经常在记录中间截断，
                // 捕获「数据不足」后不推进 self.pos 也不更新 CRC，直接跳出等下次喂入新字节重扫。
                Err(e) if e.message() == "unexpected end of data" => {
                    break;
                }
                Err(e) => return Err(e),
            }
        }
```

### 片段 2：`AofWriter::sync_durable` — `appendfsync always` 组提交与防换文件漏刷

**源码位置**：`src/aof.rs:L558-L628`

```rust
    // 参数是单线程引用计数 + 内部可变性容器 Rc<RefCell<Self>>：
    // 因为 Shard 内是单线程事件循环，不需要 Arc<Mutex<T>>，但注意不能拿着 borrow_mut() 跨 .await！
    pub async fn sync_durable(aof: &std::rc::Rc<std::cell::RefCell<Self>>) -> std::io::Result<()> {
        // 用独立大括号限定可变借用的作用域：在第一个 .await 前释放 RefMut，防止同核其他任务 panic。
        let (chunk, target, logical) = {
            let mut w = aof.borrow_mut();
            let c = w.take_flush_chunk();
            (c, w.offset, w.appended_total)
        };
        if let Some((file, chunk, offset)) = chunk {
            // io_uring 异步写需要把缓冲区所有权（Vec<u8>）交进内核，写完后再把 (Result, buf) 归还复用。
            let (res, buf) = file.write_all_at(chunk, offset).await;
            aof.borrow_mut().chunk_written(&res, buf, offset);
            res?;
        }
        loop {
            let (durable, inflight) = {
                let w = aof.borrow();
                (w.durable, w.inflight)
            };
            // 组提交（Group Commit）核心：若更早到达的任务已经把 durable 推过我们的 target，
            // 说明我们的数据已随那次 fdatasync 一并落盘，直接更新进度搭便车返回！
            if durable >= target {
                aof.borrow().mark_fsynced(logical);
                return Ok(());
            }
            // 必须等所有更早发出、偏移在前的异步写块都落进内核页缓存，才能做 sync_data()。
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
        // 防重写换文件漏刷：刚才 sync_data().await 挂起期间，后台增量 AOF 重写可能刚好把
        // w.file 替换成了新文件；用 Rc::ptr_eq 比较底层指针是否易主。
        let swapped = {
            let w = aof.borrow();
            match (&file, &w.file) {
                (Some(a), Some(b)) => !std::rc::Rc::ptr_eq(a, b),
                _ => false,
            }
        };
        if swapped {
            // Rust 异步函数直接递归调用会导致 Future 状态机类型大小无限大，
            // 必须用 Box::pin(...) 把递归 Future 装箱到堆上打破编译期无限尺寸。
            return Box::pin(Self::sync_durable(aof)).await;
        }
        let mut w = aof.borrow_mut();
        w.durable = w.durable.max(target);
        w.mark_fsynced(logical);
        Ok(())
    }
```

### 片段 3：`catch_up_and_swap` — 无阻塞 AOF 重写的离核预刷与无锁临界切换

**源码位置**：`src/aof.rs:L1296-L1380`

```rust
        // 当旧 AOF 尚未拷贝的尾部缩到 1 MiB（TAIL_SYNC_BYTES）以内时，准备进入临界切换：
        if appended_end.saturating_sub(copied) <= TAIL_SYNC_BYTES {
            // Acquire 内存序读取后台每秒 fsync 或组提交向 WAITAOF 汇报过的已落盘逻辑偏移。
            let reported = aof.borrow().progress.fsynced.load(Ordering::Acquire);
            let uncovered = match presynced {
                None => true,
                Some(p) => reported > mark.logical + (p - out_base),
            };
            // 如果新文件里还有大片脏页未刷盘（最多预刷 3 轮），先派给独立线程池做 sync_data，
            // 避免把 5–12 ms 的大头 fsync 卡在下面的同步切换临界区里。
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
    // 最后的收尾与原子切换：中间绝不能有新客户端命令穿插进来。
    loop {
        {
            let mut w = aof.borrow_mut();
            // 关键并发模型：在 monoio 单线程协作式事件循环里，只要下面这段代码里
            // 没有任何 `.await`，当前任务会在本核上一次执行完，期间不会被其他任务打断，所以不需要加锁。
            if w.inflight == 0 {
                let mut t = SwitchTimer::start();
                // 同步 pwrite 把内存里残余的最后几 KB 刷进旧 AOF（内部用 ManuallyDrop 借用裸 fd，
                // 避免临时 std::fs::File 析构时误关闭 monoio 持有的底层描述符）。
                w.write_pending_sync()?;
                t.lap("write pending");
                let end = w.offset;
                copy(copied, end, &mut copied, &mut out_pos)?;
                t.lap("copy tail");
                let covered = mark.logical + (presynced - out_base);
                let reported = w.progress.fsynced.load(Ordering::Acquire);
                // 仅当 appendfsync always 或旧文件已向 WAITAOF 承诺过更新的落盘点时才补刷一次。
                let durable = if fsync_always || reported > covered {
                    file.sync_data()?;
                    out_pos
                } else {
                    presynced
                };
                t.lap("fsync new file");
                // POSIX rename 原子替换目标路径，随后切换 AofWriter 内部文件句柄；
                // 旧大文件会交给后台 aof-close 线程异步 set_len(0) + close，避免卡顿主核。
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

### 片段 4：`ReplicationHub::finish_full_sync` — 无 Fork 切点收口与 `psync_holes` 保护

**源码位置**：`src/replication.rs:L2320-L2340`

```rust
    pub fn finish_full_sync(&self, id: u64) -> (String, u64, Vec<u8>) {
        // 锁住全局复制积压缓冲，把当前复制流的逻辑库标记置为「未知」(usize::MAX)，
        // 强制下一条写入命令显式补发 SELECT <db>，避免全量切点期间漏发切库指令。
        let mut backlog = self.backlog.write();
        backlog.stream_db = usize::MAX;
        let replid = self.replid();
        // SeqCst 读取此刻主节点全局复制偏移，作为该副本快照 + 预缓冲(pre)收敛后的目标偏移。
        let offset = self.master_repl_offset.load(Ordering::SeqCst);
        let pre = match self.replicas.read().get(&id) {
            Some(rep) => match &rep.full_sync {
                Some(cut) => {
                    // std::mem::take 把 Mutex<Vec<u8>> 里的暂存字节 O(1) 移出并留回空 Vec，不拷贝数据。
                    let pre = std::mem::take(&mut *cut.pre.lock());
                    // Release 置位 all_armed：通知所有核的 deliver() 热路径，
                    // 该副本此后不再分流暂存，直接并入正常主复制流。
                    cut.all_armed.store(true, Ordering::Release);
                    pre
                }
                None => Vec::new(),
            },
            None => Vec::new(),
        };
        // 为什么必须记录 psync_holes？
        // 无 Fork 下，pre 只记录了「先拍完快照的那些分片」在过渡期产生的新写入，
        // 而「后拍快照的分片」的同期写入已经直接进了快照本身，并不在 pre 里。
        // 因此在 [start, offset) 这段过渡区间内，副本收到的字节序与全局 backlog 并不同构！
        // 若副本恰巧在消费 pre 中途断线并拿这段区间里的偏移来 PSYNC，
        // 主节点命中 psync_holes 就会强制回退全量同步，不会发送错位的 backlog 字节。
        let start = offset.saturating_sub(pre.len() as u64);
        if start < offset {
            self.psync_holes.lock().push((start, offset));
        }
        (replid, start, pre)
    }
```

### 片段 5：`RdbSpool::in_memory` — Linux `memfd_create` 零盘内存文件与所有权移交

**源码位置**：`src/replication/sync.rs:L202-L226`

```rust
    fn in_memory(header: RdbLen) -> Self {
        // 条件编译属性：仅在 Linux 平台启用匿名内存文件 memfd_create 优化。
        #[cfg(target_os = "linux")]
        let sink = {
            use std::os::unix::io::FromRawFd;
            // 无盘接收几 GB RDB 时，如果直接用 Vec<u8> 追加，扩容翻倍会引发多次大块 memcpy 与峰值内存暴涨；
            // memfd_create 创建纯内存匿名文件，由内核按页增量分配，收完后还能 O(1) mmap 零拷贝共享给 N 个核。
            // 语法说明：`c"rudis-rdb-spool"` 是 Rust 1.77+ 的 C 字符串字面量，编译期自带末尾 '\0'，不需要堆分配。
            let fd = unsafe { libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC) };
            if fd >= 0 {
                // 检查 fd >= 0 后立刻用 from_raw_fd 把裸描述符移交给标准库 File 的 RAII 所有权管理：
                // 之后无论正常结束、提前 `?` 返回还是 panic，File 析构都会自动 close(fd)，杜绝泄漏。
                let file = unsafe { std::fs::File::from_raw_fd(fd) };
                SpoolSink::Memfd(file)
            } else {
                // 若容器权限或旧内核不支持 memfd_create，优雅回退到普通 Vec<u8>（预分配上限 64 MiB）。
                let cap = match header {
                    RdbLen::Bytes(n) => n.min(64 << 20),
                    RdbLen::Mark(_) => 1 << 20,
                };
                SpoolSink::Memory(Vec::with_capacity(cap))
            }
        };
```

### 片段 6：`RespClient::flush_pipeline` 与 `wait_for_lsn` — 事务流水线回环落盘与零自旋 LSN 屏障

**源码位置**：`src/cdc.rs:L1152-L1209`

```rust
    fn flush_pipeline(&mut self) -> Result<(), String> {
        if self.pipe_count == 0 {
            return Ok(());
        }
        let count = self.pipe_count;
        for attempt in 0..2 {
            self.ensure_connected()?;
            let res = {
                let r = self.reader.as_mut().unwrap();
                // 事务内所有 HSET/SET/DEL 已在 pipe_buf 中排好，一次 write_all 发出，
                // 再由 16 KiB BufReader 连续消费 count 条 RESP 响应，把每行一次 RTT 压缩为每事务一次 RTT。
                r.get_mut().write_all(&self.pipe_buf).and_then(|_| {
                    for _ in 0..count {
                        let _ = read_resp_reply(r)?;
                    }
                    Ok(())
                })
            };
            match res {
                Ok(()) => {
                    self.pipe_buf.clear();
                    self.pipe_count = 0;
                    return Ok(());
                }
                Err(e) => {
                    // 回环连接断开时丢弃旧句柄，下一轮自动重连并重放当前事务缓冲。
                    self.reader = None;
                    if attempt == 1 {
                        self.pipe_buf.clear();
                        self.pipe_count = 0;
                        return Err(format!("CDC loopback pipeline RESP error: {}", e));
                    }
                }
            }
        }
        self.pipe_buf.clear();
        self.pipe_count = 0;
        Err("CDC loopback pipeline RESP failed".into())
    }
```

**源码位置**：`src/cdc.rs:L1478-L1511`

```rust
pub async fn wait_for_lsn(
    port: u16,
    name: &str,
    target_lsn: u64,
    timeout_ms: u64,
) -> Result<bool, String> {
    let sub = {
        let map = registry().lock();
        map.get(&(port, name.to_string())).cloned()
    }
    .ok_or_else(|| format!("ERR CDC subscription '{}' not found", name))?;

    // 快路径：原子读取 applied_lsn，已追平直接零分配返回。
    if sub.applied_lsn.load(Ordering::Acquire) >= target_lsn {
        return Ok(true);
    }
    if timeout_ms == 0 {
        return Ok(false);
    }

    // 慢路径：持锁登记等待通道后再次复查 applied_lsn，防止与 advance_lsn 交错导致丢唤醒。
    let (tx, rx) = flume::bounded::<()>(1);
    {
        let mut waiters = sub.waiters.lock();
        if sub.applied_lsn.load(Ordering::Acquire) >= target_lsn {
            return Ok(true);
        }
        waiters.push((target_lsn, tx));
    }

    match monoio::time::timeout(Duration::from_millis(timeout_ms), rx.recv_async()).await {
        Ok(Ok(())) => Ok(true),
        Ok(Err(_)) => Ok(sub.applied_lsn.load(Ordering::Acquire) >= target_lsn),
        Err(_) => Ok(sub.applied_lsn.load(Ordering::Acquire) >= target_lsn),
    }
}
```

### 片段 6：`CdcStream::upgrade_tls` 与 `caching_sha2_password_scramble` — 原生 `rustls` TLS 与 MySQL 8 云库直连

面向托管云数据库（RDS / Cloud SQL / Aurora），`src/cdc.rs` 通过统一的 `CdcStream` 枚举在 TCP 连接上原生完成 PostgreSQL `SSLRequest` 与 MySQL `CLIENT_SSL` 升级握手（支持 `sslmode=require|verify-ca|verify-full` 与 `sslrootcert`），并用 `ring::digest::SHA256` 实现 MySQL 8 默认的 `caching_sha2_password` 认证；MySQL 通道同时支持 `SNAPSHOT yes`（通过 `COM_QUERY` + `ColumnDefinition41` 拉取初始表快照并在 `CDC.STATUS` 暴露 `snapshot_rows`）。

**源码位置**：`src/cdc.rs:L942-L970`

```rust
enum CdcStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl CdcStream {
    fn upgrade_tls(tcp: TcpStream, conn: &CdcConnInfo) -> Result<Self, String> {
        let cfg = build_cdc_tls_client_config(conn)?;
        let server_name = ServerName::try_from(conn.host.clone())
            .map_err(|_| format!("invalid TLS server name '{}'", conn.host))?;
        let client_conn = rustls::ClientConnection::new(cfg, server_name)
            .map_err(|e| format!("rustls ClientConnection error: {}", e))?;
        let mut tls = rustls::StreamOwned::new(client_conn, tcp);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .map_err(|e| format!("TLS handshake failed: {}", e))?;
        }
        Ok(Self::Tls(Box::new(tls)))
    }

    fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }

    fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Plain(s) => s.set_read_timeout(dur),
            Self::Tls(s) => s.get_ref().set_read_timeout(dur),
        }
    }
}
```

**源码位置**：`src/cdc.rs:L2206-L2238`

```rust
pub fn caching_sha2_password_scramble(password: &str, nonce: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = ring_digest(&SHA256, password.as_bytes());
    let stage2 = ring_digest(&SHA256, stage1.as_ref());
    let mut ctx = Sha256Context::new(&SHA256);
    ctx.update(stage2.as_ref());
    ctx.update(nonce);
    let stage3 = ctx.finish();
    stage1
        .as_ref()
        .iter()
        .zip(stage3.as_ref().iter())
        .map(|(a, b)| a ^ b)
        .collect()
}
```

---

## 三、动手验证

```bash
# 1. RDB 编解码、LZF/listpack/ziplist、异常输入防 panic 与 StreamingRdbDemuxer 测试
cargo test --lib redis_rdb::tests

# 2. AOF 编码、写穿、组提交、mmap 回放、截断恢复与无阻塞增量重写测试
cargo test --lib aof::tests

# 3. 复制积压环形缓冲、PSYNC2、FullSyncCut、psync_holes、RdbSpool 与流控反压测试
cargo test --lib replication::tests

# 4. 聚焦流式 RDB 与不支持模块跳过测试
cargo test --lib rdb_skip_unsupported_modules_flag_controls_module2_and_aux

# 5. 原生 CDC（PG pgoutput / MySQL Binlog v4 / 检查点 / CDC.WAIT）单元与端到端测试
cargo test --lib cdc::tests
cargo test --test e2e_cdc
```

---

## 附：本章代码审计记录

初读可以跳过。这里记录的是逐行审计时发现的问题及处理结果，方便以后追溯；表中行号是审计当时的位置，之后可能已经变化。

| 状态 | 位置 | 问题摘要 |
|---|---|---|
| **高危待修** | `src/replication.rs:L5547-L5617`, `L7358-L7395` | `SideReader` 缺少 `Drop` 实现：若双通道同步在 `.await` 处被取消或 panic，后台线程仍可能对已关闭/复用的裸 `fd` 调用 `poll`/`read`，存在 Use-After-Close 竞态 |
| **高危待修** | `src/replication.rs:L6233`, `L6441`, `L6027-L6096` | `DFLY FLOW` 结束快照时硬编码偏移 `0` 且稳态不推进 `master_repl_offset`；断开回退标准 PSYNC2 时可能触发 `+CONTINUE` 重放已进快照的非幂等写命令 |
| **中高危待修** | `src/aof.rs:L478-L499` | `AofWriter::chunk_written` 在多块并发在途且较早块写失败（如 `ENOSPC`）时，若后续块成功可能静默丢弃失败块并误清 `-MISCONF`，导致 AOF 出现数据空洞 |
| **中高危待修** | `src/replication.rs:L6392-L6408` | 异构核数 `DFLY FLOW` 丢弃了 `demux.feed` 的 `Ok(StreamDemuxStatus::FallbackRequired)` 返回值，遇到 `rudis-ext` 扩展记录时会静默截断后续键 |
| **中危待修** | `src/replication.rs:L6031-L6096`, `L6468-L6545` | `DFLY FLOW` 稳态 `s.read().await` 未包 `repl-timeout` 且无 `shutdown(SHUT_RDWR)` 中断句柄，`REPLICAOF NO ONE` 后主库空闲时流任务会挂起泄漏 |
| **低中危待修** | `src/redis_rdb.rs:L2886-L2901`, `src/replication.rs:L5168-L5180` | `StreamingRdbDemuxer` 漏处理 Redis 7.0 RC 的 `OP_FUNCTION_PRE_GA`（246），且 `RdbSpool` 在 `OP_EOF` 之后静默忽略尾部脏字节 |
| **低危待清理** | `src/aof.rs:L1530-L1539`, `L1010-L1033` | `APPENDFSYNC_ALWAYS_ANY` 切离 `always` 后永不清零，残留跨核原子加开销；`rewrite_live_inner` 有两处 `.expect()` 可改为返回 `Fallback` 错误 |

> **核查备注**：`src/redis_rdb.rs:L677-L689` 中 `lp_backlen_size()` 使用 `< 16383` / `< 2097151` / `< 268435455`（而非 `<=`），这是刻意复刻 Redis/Valkey `listpack.c::lpEncodeBacklen` 的二进制兼容行为，并非越界缺陷。
