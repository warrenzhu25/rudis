# 第 8 章：NVMe 分层存储、零依赖 S3 与 Kafka 9092 网关

> **本章回答的问题**
>
> 1. 冷数据怎样以 4 KB 页写入 NVMe？写满或读回时怎么处理？
> 2. 不依赖 AWS SDK，S3 请求的签名（SigV4）和发送是怎样实现的？
> 3. Kafka 网关怎样把收到的 RecordBatch 原样写入每核的 WAL，崩溃后又怎样恢复？
> 4. 幂等生产者、多副本复制、按时间戳查 offset、Log Compaction 分别是怎样做的？
>
> **配套阅读**：建议先读[博客第 7 篇](../blog/zh-CN/07-nvme-tiering-and-ai-kv-cache.md)、[博客第 9 篇](../blog/zh-CN/09-pubsub-streams-and-kafka-gateway.md)、[博客第 11 篇](../blog/zh-CN/11-cloud-native-s3-k8s-operator-and-dx.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/tiering.rs`（约 1,610 行）：每核 `ShardTierManager`、4KB `SmallBins` 拼页、大对象对齐 extent、4KB 读合并（Coalescing）、16 MiB 写背压与 `FALLOC_FL_PUNCH_HOLE` 打洞回收
> - `src/s3.rs`（约 750 行）：零 `tokio`/`reqwest` 依赖的 S3 客户端、4 线程后台上传队列、`ring` 手写 AWS SigV4 签名与 RDB/冷段对象归档
> - `src/kafka/protocol.rs`、`src/kafka/log.rs`、`src/kafka/mod.rs`：15 个 Kafka 核心 API 编解码、SSE4.2 硬件 CRC32C、Raw `RecordBatch v2` 零反序列化透传、WAL-as-Segment 零双写、每核虚拟 Broker 与确定性分区放置、单端口粘性连接迁移（`AdoptKafkaConnection`）、幂等生产者去重与重启恢复、O(log N) 时间戳 `ListOffsets`、`PSYNC2` `KAFKA.REPLICATE` 多副本 `acks=-1`、S3 冷 WAL 4 槽 LRU 缓存与 `cleanup.policy=compact` 日志压缩

---

## 一、文件职责与完整流程

Rudis 把「冷数据下沉 NVMe」「历史段归档 S3」和「Kafka 9092 协议接入」三条链路统一架在 Thread-per-Core 单核无锁底座之上。每个 Shard 核内部全部用 `thread_local!` 和 `Rc<RefCell<...>>` 运行，只有跨核路由、端口级全局统计（`TieringStats`）和后台 S3 上传线程池跨越线程边界。

### 1. `src/tiering.rs` 做了什么？

`src/tiering.rs` 为每个 Shard 核提供独立的本地 NVMe 冷数据分层引擎，内存吃紧时把冷键的值卸载到磁盘、内存只留一个 24 字节的 `TieredPointer` 句柄：

1. **每核独占数据文件与格式封装**：每个 Shard 启动时通过 `flock` 独占打开 `tier_shard_{shard_id}.db` 并清空旧内容（持久化恢复只认 RDB/AOF，不信任上次运行的裸磁盘偏移）。每条记录按 `b"TIER"` 魔数、类型、键值长度和覆盖键值体的 `XXH3_64` 校验和打包；文件按 64 MiB 步进预分配，同时额外缓存一份普通缓冲模式的只读文件句柄 `sync_read_file`，供同步路径直接 `pread` 免去反复 `open/close`。
2. **小对象 4KB 拼页与大对象对齐 Extent**：小于 2048 B 的小记录先塞进 `SmallBinsManager` 的 4KB `ActiveBin` 拼装成整页再刷盘，避免小写入放大 NVMe IOPS；刷盘挂起期间页副本留在 `flushing` 表里，确保同核并发读仍能直接命中内存、且不会在写完成前被误回收。大于等于 2048 B 的大记录先刷掉当前小页，再按 4KB 对齐分配独立 extent 写入（支持通过 `RUDIS_DIRECT_IO` 切换 `O_DIRECT`）。
3. **4KB 读合并、16 MiB 写背压与打洞 GC**：`OpManager` 负责两项关键保护——多个并发冷读命中同一 4KB 页时，只有首个请求发起底层 `read_exact_at`，其余请求挂到 `in_flight_reads` 等待列表，读完后以 `Rc<Vec<u8>>` 零拷贝广播给所有等待者；在途写入总字节超过 16 MiB 时立刻返回 `WouldBlock` 防止内存雪崩。删除键时递减页内活跃计数，整页归零或大对象释放后，后台 GC 通过 Linux `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)` 打洞把物理块归还给 NVMe，并把空页号/空区间压回空闲栈复用。
4. **零锁全服内存统计**：`TieringStats` 用 `CachePadded` 隔离每个核的原子内存计数，防止伪共享；各核首次访问后把 `Arc<TieringStats>` 缓存在 `TIER_STATS_TLS` 线程局部缓存中，稳态热路径零锁、零原子争用。

### 2. `src/s3.rs` 做了什么？

为了不在 `monoio` 运行时之外强行引入第二套 `tokio` 和 `reqwest` 依赖树，`src/s3.rs` 用约 700 行代码实现了自包含的 S3 对象存储客户端：

1. **端口隔离与非阻塞后台上传**：全局 `PORT_S3` 按基准端口隔离配置，每个开启 S3 的端口派生 4 个专用后台 OS 线程（`rudis-s3-{port}-{0..3}`），共享一个容量 2048 的 `flume` 有界通道。Shard 热路径归档冷段或删段时只做非阻塞 `try_send`，队列满时宁可放弃远端归档、保留本地 NVMe 副本，绝不阻塞主事件循环。
2. **手写 AWS SigV4 与原生 HTTP/1.1**：基于 `ring` 实现 SHA-256 与四级 HMAC-SHA256 密钥派生，用 Howard Hinnant 纯整数日历算法生成 `x-amz-date`（甚至不依赖 `chrono`），通过标准库 `TcpStream` 或 `rustls::StreamOwned` 直接收发 HTTP/1.1 PUT/GET/DELETE，支撑 RDB 快照备份冷恢复与 Kafka/Stream 历史封段归档兜底。

### 3. `src/kafka/`（`protocol.rs`、`log.rs`、`mod.rs`）做了什么？

`src/kafka/` 让 Rudis 直接在 9092 端口兼容 `kcat`、`franz-go`、`rdkafka` 等标准 Kafka 客户端，同时与 Redis Stream 互通：

1. **二进制协议与硬件加速校验（`protocol.rs`）**：`KafkaReader` 零拷贝借用请求帧，`KafkaWriter::new_framed` 预留 4 字节大端长度头并在收尾原地回填，避免整包拷贝。覆盖 `Produce`、`Fetch`、`ListOffsets`、`Metadata`、`ApiVersions`、`CreateTopics`/`DeleteTopics`、`InitProducerId` 及完整 Consumer Group 协议共 15 个 API，自动兼容 KIP-482 flexible 紧凑编码；内置基于 SSE4.2 指令的硬件 CRC32C 校验和纯 Rust LZ4 Frame 解压器。
2. **Raw `RecordBatch v2` 零反序列化透传（`log.rs`）**：传统消息代理在写入时拆包、消费时重新打包并重算校验和，CPU 浪费极大。Rudis 巧妙利用了 Kafka v2 帧布局——**`base_offset`（字节 `[0..8]`）位于 CRC32C 校验区（`[21..]`）之外**。`Produce` 到来后，通过确定的分区路由键 `__kafka:{topic}:{partition}` 固定落到单个 Shard，只需用硬件 CRC32C 校验一次并原地覆写 `base_offset`，整块原始字节（哪怕带 LZ4/Snappy/Zstd 压缩）直接入库；`Fetch` 时原样吐回客户端，只有在 Redis 侧调用 `XLEN`/`XRANGE` 或降级复制时才按需解码。
3. **WAL-as-Segment 零双写与崩溃恢复（`log.rs`）**：开启 `--kafka-wal-sync write|fsync` 后，每核通过单次 `writev()` 把 `KWAL` 帧顺序写入 `rudis_kafka_wal_{port}_s{id}.log`。当内存热尾 `hot_batches` 超过阈值时，不再往 `ShardTierManager` 做二次写盘，而是直接释放内存 `Bytes`、只留一个 24 字节的 `WalBatchRef` 指向 WAL 里的精确偏移；冷读时经 16 MiB 每核 `RawSegmentCache` LRU 缓存或直接 `pread` 读回，彻底消除写放大。重启时 `recover_shard_wal_on_shard` 顺序扫描 WAL、逐帧校验魔数与 CRC32C，仅构建 24 字节索引实现零 RAM 恢复，并用 `set_len` + `sync_data` 干净截断掉电留下的半截撕裂尾帧。
4. **连接循环与消费组协调（`mod.rs`）**：承接 9092 TCP 连接，使用每连接复用的 `read_buf`（`slice_mut(0..flen)`）消除控制面堆分配，解析请求头并按 API 分派到对应处理器，负责 Topic 分区注册、Consumer Group 成员加入/同步（优先协商 `cooperative-sticky` 增量重平衡）/心跳/位点提交，以及向目标 Shard 发起 `kafka_produce_raw` / `kafka_fetch_raw` 路由调用。
5. **每核虚拟 Broker 与确定性分区放置（`router.rs` + `kafka/mod.rs`）**：为了消除多核场景下「客户端连到 Shard A、分区落在 Shard B」带来的跨核转发开销，Rudis 在两处协同发力：
   - **确定性轮询放置**：`src/router.rs::kafka_partition_shard` 对形如 `__kafka:{topic}:{partition}` 的分区键不再做全键随机哈希，而是按 `(hash(topic) + partition) % num_shards` 放置。这样同一 Topic 的 `P` 个分区严格均匀打散到全部 CPU 核（消除生日悖论热点），同时不同单分区 Topic 的基准核也各不相同。
   - **每核虚拟 Broker（Per-Shard Virtual Brokers）**：开启每核端口模式后，`Metadata` 响应直接向标准 Kafka 客户端广播 `N` 个虚拟 Broker（`node_id = 0..N-1`，端口 `kafka_port + shard_id`），并把每个分区的 `leader_id` 填成其归属核号。标准 Kafka 客户端（`rdkafka`/`franz-go`/Kafka Java）无需任何改造，就会自动直连对应分区的物理核，实现零跳（zero-hop）本地直写直读。
6. **单端口粘性连接迁移（`AdoptKafkaConnection`）**：当用户仅暴露单个 9092 端口（不开启多虚拟端口）时，客户端连接可能因 `SO_REUSEPORT` 落在非目标核上。`handle_kafka_connection` 通过线程局部提示 `LAST_KAFKA_FRAME_SHARD` 追踪每帧实际命中的远端核：一旦连续 3 帧都发往同一个远端核 `target_shard`，当前核就通过 `IntoRawFd::into_raw_fd(stream)` 放弃裸文件描述符所有权，经无锁邮箱投递 `ShardMessage::AdoptKafkaConnection` 给目标核；目标核的 `spawn_mailbox_worker` 收到后用 `FromRawFd` 接管同一个 TCP socket 并无缝续跑 `handle_kafka_connection`——客户端零感知断连，后续全部请求直接转为单核零跳快路径。
7. **幂等生产者去重与重启恢复（`kafka/log.rs`）**：`Produce` 热路径无需反序列化记录体，直接按 Kafka RecordBatch v2 固定偏移读取头部中的 `producer_id`（`[43..51]`）、`producer_epoch`（`[51..53]`）和 `base_sequence`（`[53..57]`），查本分区 `producer_states` 表：
   - 若 `epoch < prev.epoch`，返回 `ERR_INVALID_PRODUCER_EPOCH` 拦截僵尸生产者；
   - 若 `epoch == prev.epoch` 且 `base_seq <= prev.last_end_seq`，判定为网络重试导致的重复批次，直接返回当初分配的 `last_base_offset` 且不重复落盘；
   - 若 `base_seq > prev.last_end_seq + 1`，返回 `ERR_OUT_OF_ORDER_SEQUENCE_NUMBER`。
   - 节点重启回放 WAL（`recover_shard_wal_on_shard`）时，同样顺手从每帧 `RecordBatch v2` 头部恢复 `producer_states`，确保跨重启幂等语义不断档。
8. **O(log N) 时间戳 `ListOffsets`（`kafka/log.rs`）**：每个内存热批（`RawBatchEntry`）和磁盘 WAL 索引（`WalBatchRef`）都直接记录从 v2 头部 `[35..43]` 零解码提取的 `max_timestamp`。当消费者按时间戳查位点时，`find_offset_by_timestamp_on_shard` 先在 `wal_batches`、再在 `hot_batches` 上调用 `partition_point(|b| b.max_timestamp < target_ts_ms)` 做二分查找，以 O(log N) 复杂度直接定位首个 `max_timestamp >= target_ts_ms` 的批次起始偏移，全程不读盘、不解压。
9. **多副本高可用 `acks=-1`（`PSYNC2` `KAFKA.REPLICATE`）**：当节点开启了主从复制（未开启时仅一次 `Relaxed` 原子读判断，零开销），`produce_raw_on_shard` 在本地落盘后直接拼装一条 RESP 帧 `*4\r\n$15\r\nKAFKA.REPLICATE\r\n<key>\r\n<base_offset>\r\n<raw_batch>` 推入分片复制流，由从节点走 `ShardMessage::KafkaApplyReplicated` 原样回放。若生产者请求 `acks == -1`（即 `acks=all`），`handle_produce` 会异步等待 `replication::wait_replicas(base_port, 1, wait_ms)` 确认至少 1 个 `PSYNC2` 从节点 ACK 后再回包；若超时未收到 ACK，则返回 `ERR_REQUEST_TIMED_OUT (7)` 触发客户端安全重试（结合上面的幂等去重实现端到端不丢不重）。
10. **S3 冷 WAL 4 槽 LRU 缓存（`kafka/log.rs`）**：当本地旧 WAL 段已归档至 S3 并按保留策略清理本地文件后，消费者回溯历史数据会触发按需冷读。为避免顺序消费同一个归档段里的数百个连续批次时反复向 S3 发起 HTTP GET，`S3_WAL_SEG_CACHE` 在每个 Shard 核维护一个纯单线程、4 槽容量的 `RefCell<VecDeque<(String, Vec<u8>)>>` LRU 缓存：命中时将条目移到队尾并直接按偏移切片返回，未命中才调用 `s3::get_chunk_from_s3` 拉取并淘汰队首最久未用段。
11. **Kafka Log Compaction 日志压缩（`cleanup.policy=compact`，`kafka/mod.rs` + `kafka/log.rs`）**：针对变更日志（Changelog）与状态快照类 Topic，Rudis 实现了标准 Kafka 键级日志压缩，完整链路分四步执行：
    - **策略配置与触发**：客户端在 `CreateTopics` 请求中携带 `cleanup.policy=compact`（或 `compact,delete`）时，`handle_create_topics` 会调用 `set_topic_compacted` 登记压缩策略（同时支持运维环境变量 `RUDIS_KAFKA_COMPACT_TOPICS` 覆盖）。每次写入递增分区的 `dirty_batches` 计数；一旦达到阈值（`get_compaction_batch_threshold`），在释放 `RAW_PARTITION_LOGS` 线程局部借用后自动触发 `compact_partition_on_shard`。
    - **键去重、墓碑删除与无键保留**：压缩器解码该分区全部 `wal_batches` 与 `hot_batches` 并按 `offset` 升序排列。对每个非空键记录其最高 `offset` 以及最新值是否为墓碑（`value.is_none()`）：同一键只保留最高 `offset` 的记录；若最新记录是墓碑则彻底清除该键；无键（`key.is_none()`）或空键记录原样保留，严格遵循 Kafka 压缩语义。
    - **原子 WAL 滚段与 `KDEL` 崩溃恢复标记**：将存活记录按原始 `offset` 与时间戳升序重新编码为干净的 `RecordBatch v2`。若启用了 WAL，先调用 `wal.roll_segment()` 滚出新段，再写入一条 `KDEL` 墓碑帧（确保若在压缩中途崩溃，重启回放 WAL 时会丢弃该分区在 `KDEL` 之前的所有旧帧，避免旧键复活），随后追加压缩后的新批次。
    - **索引替换与旧段 GC**：原子替换该分区的 `wal_batches`/`hot_batches` 并将 `dirty_batches` 清零，接着扫描本核全部活跃分区的引用段集合 `live_segs`，调用 `gc_shard_wal_segments` 立即删除零引用的过期旧 WAL 段，释放磁盘空间。

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/tiering.rs:L410-L420` | `with_tier_stats` | 基于 `TIER_STATS_TLS` 的零锁每核统计访问 |
| `src/tiering.rs:L494-L542` | `OpManager::read_page_coalesced` | 并发冷读命中同一 4KB 页时的读合并与零拷贝广播 |
| `src/tiering.rs:L896-L980` | `ShardTierManager::stash_record` | 16 MiB 写背压、重入安全 4KB `SmallBins` 拼页与大对象 extent 落盘 |
| `src/tiering.rs:L1115-L1138` | `encode_tiered_record` | 封装 `TIER` 魔数、类型、键值长度与 `XXH3_64` 校验和 |
| `src/s3.rs:L156-L178` | `enqueue_chunk_upload` | 向 4 线程后台上传队列非阻塞投递 S3 归档任务 |
| `src/s3.rs:L410-L465` | `S3Client::request` | 手写 AWS SigV4 四级 HMAC 签名与原生 HTTP/1.1 收发 |
| `src/router.rs:L685-L705` | `kafka_partition_shard` | 确定性轮询放置 `(hash(topic) + partition) % num_shards`，消除分区热点 |
| `src/kafka/protocol.rs:L141-L176` | `crc32c` / `crc32c_sse42` | 运行时探测 SSE4.2 指令集的硬件加速 CRC32C 校验 |
| `src/kafka/log.rs:L306-L329` | `load_s3_wal_segment_cached` | 每核 4 槽 `VecDeque` LRU 缓存，消除 S3 冷 WAL 顺序回溯的重复 GET |
| `src/kafka/log.rs:L539-L571` | `ShardWal::append` | 单次 `writev()` 原子拼写 3 段离散内存写入 `KWAL` 帧 |
| `src/kafka/log.rs:L906-L1158` | `recover_shard_wal_on_shard` | 零 RAM 恢复 `WalBatchRef` 索引、幂等生产者状态并截断撕裂尾帧 |
| `src/kafka/log.rs:L1220-L1274` | `validate_and_patch_raw_batches` | 校验 `RecordBatch v2` CRC32C 并原地修补 `base_offset` |
| `src/kafka/log.rs:L1343-L1601` | `produce_raw_on_shard` | 幂等生产者去重、`KAFKA.REPLICATE` 主从复制与 WAL-as-Segment 零双写驱逐 |
| `src/kafka/log.rs:L1613-L1797` | `compact_partition_on_shard` | Kafka `cleanup.policy=compact` 键去重、墓碑删除、WAL 滚段 + `KDEL` 崩溃标记与旧段 GC |
| `src/kafka/log.rs:L2072-L2100` | `find_offset_by_timestamp_on_shard` | 基于 `partition_point` 的 O(log N) 时间戳二分定位 |
| `src/kafka/mod.rs:L1033-L1145` | `handle_kafka_connection` | Kafka 9092 连接循环、复用 `read_buf` 与单端口粘性迁移（`AdoptKafkaConnection`） |
| `src/kafka/mod.rs:L1639-L1775` | `handle_metadata` | 每核虚拟 Broker 广播（`kafka_port + shard_id`）与零跳 Leader 路由 |
| `src/kafka/mod.rs:L1781-L1992` | `handle_produce`（`acks=-1`） | 等待 `PSYNC2` 从节点 ACK 并在超时时返回 `ERR_REQUEST_TIMED_OUT` |
| `src/kafka/mod.rs:L2444-L2539` | `handle_create_topics`（`cleanup.policy`） | 解析 `cleanup.policy=compact` 配置并启用分区日志压缩 |

---

## 二、核心源码精读

下面是本章最关键的 8 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：`ShardTierManager::stash_record` — 4KB `SmallBins` 重入安全拼页与写背压

**源码位置**：`src/tiering.rs:L896-L998`

```rust
pub async fn stash_record(
    &self,
    key: &Bytes,
    val_payload: &[u8],
    val_type: u8,
) -> io::Result<TieredPointer> {
    // 写背压红线：在途待落盘字节超过 16 MiB 时立刻返回 WouldBlock，防止冷数据堆积打爆内存。
    if self.op_manager.check_write_backpressure() {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "write backpressure: stash buffer full",
        ));
    }

    let record = encode_tiered_record(key, val_payload, val_type);
    let record_len = record.len();

    // RAII 守卫模式：构造时原子加上 record_len，无论本函数正常返回、出错还是异步 Future 被取消，
    // 离开作用域时 Drop 都会自动扣减，绝不会泄漏 pending_stash_bytes 计数。
    let _pending = PendingStash::start(&self.op_manager, record_len);

    if record_len < SMALL_VALUE_LIMIT {
        // 关键并发陷阱：单线程异步里虽无多线程数据竞争，但存在跨 `.await` 的逻辑重入！
        // 下面 flush_active_bin().await 挂起期间，同核其他协程可能已经新建并填满了新的 active_bin，
        // 因此必须用 loop 在每次唤醒后重新检查 can_fit，绝不能直接覆盖 active_bin。
        loop {
            let active = self
                .small_bins
                .borrow()
                .active_bin
                .as_ref()
                .map(|ab| ab.can_fit(record_len));
            match active {
                Some(true) => break,
                Some(false) => self.flush_active_bin().await?,
                None => {
                    let next_page_idx = self.allocate_page();
                    self.small_bins.borrow_mut().active_bin =
                        Some(ActiveBin::new(next_page_idx));
                }
            }
        }

        // 用独立大括号把 RefCell::borrow_mut() 限定在同步代码块内，确保绝不跨 `.await` 持有。
        let (ptr, should_flush) = {
            let mut bins = self.small_bins.borrow_mut();
            let (page_idx, item) = bins.append_to_active(key.clone(), &record, val_type);
            // 页内剩余空间连 64 字节都不够时，趁热整页刷盘。
            let should_flush = !bins.active_bin.as_ref().is_some_and(|ab| ab.can_fit(64));
            let ptr = TieredPointer {
                file_id: self.shard_id as u32,
                offset: page_idx * PAGE_SIZE as u64 + item.offset_in_page as u64,
                length: item.length,
                value_type: item.value_type,
            };
            (ptr, should_flush)
        };

        if should_flush {
            self.flush_active_bin().await?;
        }

        self.stats.total_stashes.fetch_add(1, Ordering::Relaxed);
        Ok(ptr)
    } else {
        // 大对象（>= 2048 B）：先刷掉当前小页，再按 4KB 对齐分配独立 extent。
        // 注意 monoio 的 write_all_at 按值接收 Vec<u8> 所有权（而非 &[u8]）：
        // 因为 io_uring 内核 DMA 在后台直接读这块内存，按值移交可防止 Future 被取消时发生 Use-After-Free。
        self.flush_active_bin().await?;
        let aligned_len = record_len.div_ceil(PAGE_SIZE) * PAGE_SIZE;
        let mut write_buf = record;
        if self.is_direct_io && write_buf.len() < aligned_len {
            write_buf.resize(aligned_len, 0);
        }
        let offset = self.allocate_extent(aligned_len);
        if let Err(e) = self.write_all_at(write_buf, offset).await {
            self.release_extent(offset, aligned_len as u64);
            return Err(e);
        }
        ...
```

### 片段 2：`validate_and_patch_raw_batches` 与 SSE4.2 硬件 CRC32C

**源码位置**：`src/kafka/log.rs:L1220-L1269` & `src/kafka/protocol.rs:L142-L173`

```rust
pub fn validate_and_patch_raw_batches(
    raw: &[u8],
    assign_base_offset: u64,
) -> Result<(u32, Bytes), i16> {
    // Kafka RecordBatch v2 固定头部为 61 字节。
    if raw.len() < 61 {
        return Err(ERR_CORRUPT_MESSAGE);
    }
    let mut owned = raw.to_vec();
    let mut pos = 0usize;
    let mut cur_offset = assign_base_offset;
    let mut total_records = 0u32;

    while pos < owned.len() {
        if owned.len() - pos < 61 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let batch_length =
            i32::from_be_bytes(owned[pos + 8..pos + 12].try_into().unwrap()) as usize;
        if batch_length < 49 || pos + 12 + batch_length > owned.len() {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let magic = owned[pos + 16] as i8;
        if magic != 2 {
            return Err(ERR_INVALID_REQUEST);
        }
        // CRC32C 位于 [17..21]，校验范围覆盖 [21..12+batch_length]；
        // 完全不解压 records 压缩体，无论客户端用 LZ4/Snappy/Zstd 都能直接透传。
        let expected_crc = u32::from_be_bytes(owned[pos + 17..pos + 21].try_into().unwrap());
        let actual_crc = crc32c(&owned[pos + 21..pos + 12 + batch_length]);
        if actual_crc != expected_crc {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let records_count = i32::from_be_bytes(owned[pos + 57..pos + 61].try_into().unwrap());
        if records_count <= 0 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        // 零反序列化透传的精髓：base_offset 在 [0..8]，位于 CRC 覆盖区之外！
        // 原地覆写服务端分配的递增偏移后，整块字节无需重算 CRC 即可直接入库和发给消费者。
        owned[pos..pos + 8].copy_from_slice(&(cur_offset as i64).to_be_bytes());
        cur_offset += records_count as u64;
        total_records += records_count as u32;
        pos += 12 + batch_length;
    }

    Ok((total_records, Bytes::from(owned)))
}

// --- 硬件加速 CRC32C（调用前通过 is_x86_feature_detected!("sse4.2") 做一次缓存 CPUID 检测）---
// `#[target_feature(enable = "sse4.2")]` 强制函数标记为 unsafe：
// 因为若在不支持该指令的老旧 CPU 上直接调用会触发 SIGILL 崩溃，必须由调用方先探测再进入 unsafe。
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let mut crc: u64 = !0u32 as u64;
    // `as_chunks::<8>()` 零开销把切片拆成 8 字节定长数组切片 + 尾部余数，彻底消除循环内越界检查。
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        crc = _mm_crc32_u64(crc, word);
    }
    let mut crc32 = crc as u32;
    for &b in remainder {
        crc32 = _mm_crc32_u8(crc32, b);
    }
    !crc32
}
```

### 片段 3：`ShardWal::append` — 单次 `writev()` 分散写与部分写推进

**源码位置**：`src/kafka/log.rs:L542-L582`

```rust
fn append(
    &mut self,
    key: &[u8],
    base_offset: u64,
    raw_batch: &[u8],
    fsync: bool,
) -> std::io::Result<u64> {
    // 20 字节固定帧头放栈上：KWAL 魔数 + key_len + batch_len + base_offset。
    let mut hdr = [0u8; 20];
    hdr[0..4].copy_from_slice(b"KWAL");
    hdr[4..8].copy_from_slice(&(key.len() as u32).to_le_bytes());
    hdr[8..12].copy_from_slice(&(raw_batch.len() as u32).to_le_bytes());
    hdr[12..20].copy_from_slice(&base_offset.to_le_bytes());
    let batch_file_offset = self.write_pos + 20 + key.len() as u64;

    // std::io::IoSlice 与 C 的 `struct iovec` 内存布局完全一致：
    // 一次 writev() 系统调用直接把栈上帧头 + 堆上 key + 堆上 raw_batch 三段离散内存拼写入盘，
    // 既省掉 3 次内核态切换，也省掉先 memcpy 拼大缓冲区的开销。
    let mut slices = [
        IoSlice::new(&hdr),
        IoSlice::new(key),
        IoSlice::new(raw_batch),
    ];
    let frame_len = hdr.len() + key.len() + raw_batch.len();
    let mut total_left = frame_len;
    let mut idx = 0usize;
    // POSIX writev 允许「部分写」（short write），必须循环推进切片直到写满 frame_len。
    while total_left > 0 {
        let n = self.file.write_vectored(&slices[idx..])?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "short writev to kafka wal",
            ));
        }
        total_left -= n;
        let mut rem = n;
        while idx < slices.len() && rem > 0 {
            let len = slices[idx].len();
            if rem >= len {
                rem -= len;
                idx += 1;
            } else {
                // IoSlice::advance(rem) 在切片内部安全前移起始指针，继续写剩余字节。
                slices[idx].advance(rem);
                rem = 0;
            }
        }
    }
    self.write_pos += frame_len as u64;
    if fsync {
        self.file.sync_data()?;
    }
    Ok(batch_file_offset)
}
```

### 片段 4：`WAL-as-Segment` 零双写驱逐与崩溃恢复截断

**源码位置**：`src/kafka/log.rs:L1476-L1507` & `src/kafka/log.rs:L1092-L1099`

```rust
// --- 1. 热路径：WAL-as-Segment 零双写驱逐 ---
// 开启 WAL 后，批次数据已经在 wal_file_offset 落盘；
// 内存热尾超限时直接释放 64KB~1MB 的 Bytes，只保留 24 字节的 WalBatchRef 冷索引，
// 彻底省掉再写一遍 NVMe Segment 的写放大！Fetch 命中时通过 FileExt::read_exact_at (pread)
// 拿着不可变引用 &self 按偏移直接读回，完全不干扰 O_APPEND 顺序写位置。
if wal_mode != KafkaWalSync::None {
    let hot_cap = chunk_threshold.max(1024 * 1024);
    if log.hot_bytes >= hot_cap && log.hot_batches.len() > 1 {
        let keep = (log.hot_batches.len() / 4).clamp(1, 4);
        let drain_n = log.hot_batches.len() - keep;
        for _ in 0..drain_n {
            if let Some(b) = log.hot_batches.pop_front() {
                log.hot_bytes = log.hot_bytes.saturating_sub(b.raw_bytes.len());
                if let Some(foff) = b.wal_file_offset {
                    log.wal_batches.push(WalBatchRef {
                        first_offset: b.first_offset,
                        record_count: b.record_count,
                        file_offset: foff,
                        byte_len: b.raw_bytes.len() as u32,
                    });
                }
            }
        }
    }
    return Ok((base_offset as i64, log.log_start_offset as i64, None));
}

// --- 2. 启动期：顺序校验恢复并截断掉电撕裂尾帧 ---
    while pos + 20 <= file_len {
        if file.seek(SeekFrom::Start(pos)).is_err() || file.read_exact(&mut hdr).is_err() {
            break;
        }
        if &hdr[0..4] != b"KWAL" {
            break;
        }
        let key_len = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
        let batch_len = u32::from_le_bytes(hdr[8..12].try_into().unwrap()) as usize;
        let base_offset = u64::from_le_bytes(hdr[12..20].try_into().unwrap());
        let batch_file_offset = pos + 20 + key_len as u64;
        let next_pos = batch_file_offset + batch_len as u64;
        if key_len == 0 || batch_len < 61 || next_pos > file_len {
            break;
        }
        ...
        // 内层逐个验证该帧里所有 RecordBatch v2 的 magic 与 SSE4.2 CRC32C，防止半截写损。
        while bpos < batch_buf.len() {
            ...
            let actual_crc = crc32c(&batch_buf[bpos + 21..bpos + 12 + blen]);
            if magic != 2 || actual_crc != expected_crc {
                frame_valid = false;
                break;
            }
            ...
        }
        if !frame_valid || total_records == 0 {
            break;
        }
        // 零 RAM 恢复：哪怕 WAL 有几十 GB，恢复时也只建 24B WalBatchRef 索引，不把正文常驻内存。
        RAW_PARTITION_LOGS.with(|cell| {
            let mut logs = cell.borrow_mut();
            let log = logs.entry((base_port, key_bytes)).or_default();
            log.wal_batches.push(WalBatchRef {
                first_offset: base_offset,
                record_count: total_records,
                file_offset: batch_file_offset,
                byte_len: batch_len as u32,
            });
            log.next_offset = log.next_offset.max(base_offset + total_records as u64);
        });
        pos = next_pos;
        recovered_batches += 1;
    }

    // 截断 kill -9 / 掉电留下的半截撕裂尾帧并 fdatasync，保证后续追加落在干净边界上。
    if pos < file_len {
        let _ = file.set_len(pos);
        let _ = file.sync_data();
    }
```

### 片段 5：`S3Client::request` — 零框架依赖的 AWS SigV4 派生与原生 HTTP/1.1 发送

**源码位置**：`src/s3.rs:L338-L349` & `src/s3.rs:L433-L464`

```rust
    // AWS SigV4 四级 HMAC-SHA256 派生密钥链（底层直接调用 ring::hmac，零 tokio/reqwest 依赖）：
    // k_date -> k_region -> k_service("s3") -> k_signing("aws4_request")，最后签名待签字符串。
    let k_date = hmac_sha256(
        format!("AWS4{}", secret_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        access_key, scope, signed_headers, signature
    )

    // 拼装原生 HTTP/1.1 报文并走标准库同步 TcpStream（运行在后台 rudis-s3 OS 线程池里）：
    // `Connection: close` 简化响应边界读取，无需实现复杂的持久连接池。
    let mut req = Vec::with_capacity(512 + body.len());
    let header_str = format!(
        "{method} {canonical_uri} HTTP/1.1\r\n\
         Host: {host_header}\r\n\
         x-amz-date: {amz_date}\r\n\
         x-amz-content-sha256: {payload_hash}\r\n\
         Authorization: {auth}\r\n\
         Content-Length: {len}\r\n\
         Connection: close\r\n\r\n",
        len = body.len()
    );
    req.extend_from_slice(header_str.as_bytes());
    req.extend_from_slice(body);

    let tcp = TcpStream::connect(&host_port)
        .map_err(|e| format!("S3 connect {}: {}", host_port, e))?;
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(30)));

    let raw_resp = if use_tls {
        send_https(tcp, &host_header, &req)?
    } else {
        ...
    };
    parse_http_response(&raw_resp)
```

### 片段 6：确定性分区放置、虚拟 Broker 与单端口粘性连接迁移

**源码位置**：`src/router.rs:L685-L704` & `src/kafka/mod.rs:L1117-L1141`

```rust
// --- 1. src/router.rs —— (hash(topic) + partition) % num_shards 确定性轮询放置 ---
#[inline(always)]
fn kafka_partition_shard(key: &[u8], num_shards: usize) -> Option<usize> {
    if !key.starts_with(b"__kafka:") {
        return None;
    }
    let rest = &key[8..];
    // rposition 从右往左找最后一个 ':'，兼容 Topic 名称本身包含冒号的情况。
    let colon = rest.iter().rposition(|&b| b == b':')?;
    let topic = &rest[..colon];
    let part_bytes = &rest[colon + 1..];
    if part_bytes.is_empty() {
        return None;
    }
    // 纯字节循环解析非负整数分区号，并用 checked_mul/checked_add 防止恶意超长数字溢出。
    let mut part: usize = 0;
    for &b in part_bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        part = part.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    let base = shard_of_hash(crate::table::hash_key(topic), num_shards);
    // 同一 Topic 的连续分区严格轮询分布到每个核，彻底避免多分区热点扎堆。
    Some((base + part) % num_shards)
}

// --- 2. src/kafka/mod.rs —— 单端口模式下的粘性连接跨核迁移 ---
// `#[cfg(unix)]` 表示仅在 Unix/Linux 平台编译（依赖 POSIX RawFd 移交）。
#[cfg(unix)]
if allow_sticky_migrate && let Some(target_shard) = target_hint {
    if target_shard != usize::MAX && target_shard != router.shard_id {
        let next_streak = match sticky_remote {
            Some((prev, s)) if prev == target_shard => s.saturating_add(1),
            _ => 1,
        };
        // 连续 3 帧命中同一个远端核才触发迁移，避免单次偶发跨区请求引发连接震荡。
        if next_streak >= 3 {
            // IntoRawFd::into_raw_fd 消费掉当前核的 stream 所有权并返回裸整数 fd（不关闭连接）；
            // 同进程内 fd 表全局共享，目标核收到后用 FromRawFd 重新封装为 monoio TcpStream 即可续跑。
            let fd = std::os::unix::io::IntoRawFd::into_raw_fd(stream);
            let handed = router.senders[target_shard]
                .send(crate::shard::ShardMessage::AdoptKafkaConnection {
                    fd,
                    peer: peer_addr,
                    kafka_port,
                })
                .is_ok();
            if !handed {
                // SAFETY: 投递失败说明目标核未接管，本核仍是 fd 唯一所有者，手动关闭防泄漏。
                unsafe { libc::close(fd) };
            }
            return;
        }
        sticky_remote = Some((target_shard, next_streak));
    } else {
        sticky_remote = None;
    }
}
```

### 片段 7：幂等生产者去重、`KAFKA.REPLICATE` 多副本复制、O(log N) 时间戳检索与 S3 冷缓存

**源码位置**：`src/kafka/log.rs:L1249-L1313, L1915-L1948, L173-L193`（节选）

```rust
// --- 1. 零解码幂等生产者去重与 PSYNC2 主从复制（src/kafka/log.rs） ---
if let Some((pid, epoch, base_seq)) = prod_meta
    && let Some(&prev) = log.producer_states.get(&pid)
{
    if epoch < prev.epoch {
        return Err(ERR_INVALID_PRODUCER_EPOCH);
    }
    if epoch == prev.epoch {
        if base_seq <= prev.last_end_seq {
            // 网络超时触发的生产者重试：直接返回原分配偏移，不重复追加日志！
            KAFKA_IDEMPOTENT_DEDUPS_TOTAL.fetch_add(1, Ordering::Relaxed);
            return Ok((
                prev.last_base_offset as i64,
                log.log_start_offset as i64,
                None,
            ));
        }
        // Kafka 序列号为 i32 回绕计数，必须用 wrapping_add(1) 处理边界。
        let expected_next = prev.last_end_seq.wrapping_add(1);
        if base_seq > expected_next {
            return Err(ERR_OUT_OF_ORDER_SEQUENCE_NUMBER);
        }
    }
}
...
// 仅在存在活跃从节点时构造 RESP 复制帧；单机部署仅 1 次 Relaxed 原子读，近乎零开销。
if crate::replication::is_replication_active(base_port) {
    let off_str = base_offset.to_string();
    let mut frame = Vec::with_capacity(64 + key.len() + off_str.len() + patched.len());
    frame.extend_from_slice(b"*4\r\n$15\r\nKAFKA.REPLICATE\r\n");
    frame.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
    frame.extend_from_slice(key);
    frame.extend_from_slice(b"\r\n");
    frame.extend_from_slice(format!("${}\r\n{}\r\n", off_str.len(), off_str).as_bytes());
    frame.extend_from_slice(format!("${}\r\n", patched.len()).as_bytes());
    frame.extend_from_slice(&patched);
    frame.extend_from_slice(b"\r\n");
    crate::replication::propagate_shard_bytes(base_port, shard_id, &frame);
}

// --- 2. O(log N) 时间戳二分定位（src/kafka/log.rs） ---
pub fn find_offset_by_timestamp_on_shard(
    base_port: u16,
    key: &Bytes,
    target_ts_ms: i64,
) -> Option<(i64, i64)> {
    RAW_PARTITION_LOGS.with(|cell| {
        let logs = cell.borrow();
        let log = logs.get(&(base_port, key.clone()))?;
        if !log.wal_batches.is_empty() {
            // Rust 标准库 `partition_point` 对单调切片执行二分查找，
            // 返回首个使谓词为 false 的下标（即第一个 max_timestamp >= target_ts_ms 的批次）。
            let idx = log
                .wal_batches
                .partition_point(|b| b.max_timestamp < target_ts_ms);
            if idx < log.wal_batches.len() {
                let b = &log.wal_batches[idx];
                return Some((b.max_timestamp, b.first_offset as i64));
            }
        }
        if !log.hot_batches.is_empty() {
            let idx = log
                .hot_batches
                .partition_point(|b| b.max_timestamp < target_ts_ms);
            if idx < log.hot_batches.len() {
                let b = &log.hot_batches[idx];
                return Some((b.max_timestamp, b.first_offset as i64));
            }
        }
        Some((-1, log.next_offset as i64))
    })
}

// --- 3. 每核 4 槽 S3 冷 WAL LRU 缓存（src/kafka/log.rs） ---
fn load_s3_wal_segment_cached(port: u16, s3_key: &str) -> Option<Vec<u8>> {
    // S3_WAL_SEG_CACHE 是 thread_local! 的 RefCell<VecDeque<...>>，单核访问零锁竞争。
    if let Some(hit) = S3_WAL_SEG_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if let Some(pos) = cache.iter().position(|(k, _)| k == s3_key) {
            // 命中时挪到队尾刷新 LRU 热度，避免顺序读同一冷段内多批次反复请求 S3。
            let entry = cache.remove(pos).unwrap();
            let bytes = entry.1.clone();
            cache.push_back(entry);
            Some(bytes)
        } else {
            None
        }
    }) {
        return Some(hit);
    }
    let bytes = crate::s3::get_chunk_from_s3(port, s3_key).ok().flatten()?;
    S3_WAL_SEG_CACHE.with(|c| {
        let mut cache = c.borrow_mut();
        if cache.len() >= 4 {
            cache.pop_front();
        }
        cache.push_back((s3_key.to_string(), bytes.clone()));
    });
    Some(bytes)
}
```

### 片段 8：Kafka Log Compaction（`cleanup.policy=compact`）与原子 WAL 滚段回收

**源码位置**：`src/kafka/mod.rs:L2473-L2501` & `src/kafka/log.rs:L1478-L1486, L1596-L1597, L1661-L1790`

```rust
// --- 1. CreateTopics 解析 cleanup.policy=compact（src/kafka/mod.rs） ---
let mut is_compacted = false;
let cfg_n = r.read_array_len(flex)?.unwrap_or(0);
for _ in 0..cfg_n {
    let k = r.read_string(flex)?;
    let val = r.read_nullable_string(flex)?;
    // 支持 `cleanup.policy=compact` 以及逗号组合的 `cleanup.policy=compact,delete`。
    if k.eq_ignore_ascii_case("cleanup.policy")
        && let Some(ref v) = val
        && v.split(',')
            .any(|p| p.trim().eq_ignore_ascii_case("compact"))
    {
        is_compacted = true;
    }
    if flex {
        r.skip_tagged_fields()?;
    }
}
...
if is_compacted {
    set_topic_compacted(base_port, &name, true);
}

// --- 2. 写路径脏批次计数与自动触发（src/kafka/log.rs） ---
log.dirty_batches += 1;
let trigger_compact =
    topic_compacted && compact_threshold > 0 && log.dirty_batches >= compact_threshold;
// 注意：必须在离开 RAW_PARTITION_LOGS.with(...) 闭包、释放 RefCell 借用后再调用压缩，
// 否则 compact_partition_on_shard 内部再次 borrow_mut 会触发运行时 BorrowMutError panic！
if should_auto_compact && let Some(stream_key) = key_str_opt {
    let _ = compact_partition_on_shard(base_port, shard_id, stream_key);
}

// --- 3. 核心压缩逻辑：键去重、墓碑删除、无键保留（src/kafka/log.rs） ---
// 为每个非空 key 追踪 (最高 offset, 最新值是否为墓碑)。
let mut latest_by_key: HashMap<Bytes, (i64, bool)> = HashMap::new();
for rec in &all_records {
    if let Some(ref k) = rec.key
        && !k.is_empty()
    {
        match latest_by_key.get_mut(k) {
            Some((off, is_tomb)) => {
                if rec.offset >= *off {
                    *off = rec.offset;
                    *is_tomb = rec.value.is_none();
                }
            }
            None => {
                latest_by_key.insert(k.clone(), (rec.offset, rec.value.is_none()));
            }
        }
    }
}

let mut surviving: Vec<KafkaRecord> = Vec::with_capacity(all_records.len());
for rec in all_records {
    match &rec.key {
        Some(k) if !k.is_empty() => {
            // 有键记录：仅保留最高 offset 且非墓碑（value != None）的最新版本。
            if let Some(&(latest_off, is_tomb)) = latest_by_key.get(k)
                && rec.offset == latest_off
                && !is_tomb
            {
                surviving.push(rec);
            }
        }
        // 无键或空键记录不参与去重，原样保留。
        _ => surviving.push(rec),
    }
}

// --- 4. 原子 WAL 滚段 + KDEL 崩溃恢复标记 + 过期旧段 GC（src/kafka/log.rs） ---
if wal.write_pos > 0 {
    // 滚出新 WAL 段，使压缩前的旧段变为只读不可变段，方便后续按引用计数整体删除。
    wal.roll_segment()
        .map_err(|e| format!("roll wal segment for compaction: {}", e))?;
}
// 先写 `KDEL` 墓碑帧再写压缩后的新批次：若中途崩溃，启动恢复回放 WAL 时遇到 KDEL
// 会清空该分区此前已回放的旧帧，从而保证崩溃恢复后绝不出现“已删除旧键复活”。
wal.append_tombstone(&key_bytes, fsync)
    .map_err(|e| format!("write compaction tombstone: {}", e))?;
if let Some((first_offset, offset_span, max_ts, ref encoded)) = compacted_batch {
    let (seg_id, file_offset) = wal
        .append(&key_bytes, first_offset, encoded, fsync)
        .map_err(|e| format!("write compacted batch to wal: {}", e))?;
    new_wal_ref = Some(WalBatchRef {
        seg_id,
        first_offset,
        record_count: offset_span,
        max_timestamp: max_ts,
        file_offset,
        byte_len: encoded.len() as u32,
    });
}
...
// 替换内存索引并清零 dirty_batches 后，扫描本核所有分区仍在引用的段号集合 live_segs，
// 调用 gc_shard_wal_segments 立刻 unlink 零引用的旧 WAL 段。
if use_wal {
    remove_cold_wal_snapshot(base_port, &key_bytes);
    let mut live_segs = HashSet::new();
    for ((p, _), l) in logs.iter() {
        if *p == base_port {
            for w in &l.wal_batches {
                live_segs.insert(w.seg_id);
            }
            for h in &l.hot_batches {
                if let Some((sid, _)) = h.wal_loc {
                    live_segs.insert(sid);
                }
            }
        }
    }
    gc_shard_wal_segments(base_port, shard_id, &live_segs);
}
```

---

## 三、动手验证

```bash
# 1. NVMe 分层存储单元测试（SmallBins 拼页、并发写重入、读合并、打洞 GC、flock 防冲突）
cargo test --lib tiering::tests

# 2. 零依赖 S3 客户端单元测试（AWS SigV4 确定性签名、Mock HTTP PUT/GET/DELETE 与 RDB 冷恢复）
cargo test --lib s3::tests

# 3. Kafka 二进制协议单元测试（SSE4.2/软件 CRC32C、ZigZag Varint、RecordBatch v2、LZ4 解压）
cargo test --lib kafka::protocol::tests

# 4. Kafka 9092 端到端集成测试（Produce/Fetch 透传、WAL 崩溃恢复、Consumer Group、NVMe/S3 分层与 Stream 互通）
cargo test --test e2e_kafka

# 5. 可选：验证 O_DIRECT 路径下的分层行为（需文件系统支持 O_DIRECT，勿在 tmpfs 上运行）
RUDIS_DIRECT_IO=1 cargo test --lib tiering::tests
```
