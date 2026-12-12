# 第 11 章：原生时序引擎（TSDB v2）与三合一统一可观测性（Metrics / Logs / Traces）

> **本章回答的问题**
>
> 1. 时序数据怎样用 Gorilla 编码压缩？32 个分片怎样写入、怎样按标签查询？
> 2. Metrics、Logs、Traces 怎样在同一进程里存储、写 WAL、归档到 S3？
> 3. 为什么按 `trace_id` 把 Span 和 Log 放进同一个分片？关联查询怎样只查一个分片？
> 4. OTLP、Loki 推送、PromQL/LogQL/TraceQL 这些入口是怎样解析的？
> 5. 热内存淘汰的日志怎样自动刷成 GZIP Parquet 冷段并用 512-bit Bloom 过滤器做透明混合 LogQL？Trace 尾部采样与 TSDB Top-K 基数诊断又是怎样实现的？
> 6. Lakehouse 查询加速器怎样在零新增依赖下解析 Delta Lake / Iceberg 元数据、做文件级 Min/Max 裁剪与三层快照感知缓存，以及怎样在 `--features lakehouse-sql` 下隔离运行 Apache DataFusion？
>
> **配套阅读**：建议先读[博客第 14 篇](../blog/zh-CN/14-time-series-engine-and-tsdb-protocols.md)、[博客第 15 篇](../blog/zh-CN/15-unified-observability-metrics-logs-traces.md)了解设计动机。不熟悉的名词查[术语表](glossary.md)。
>
> **涉及源码**：
> - `src/timeseries/gorilla.rs`（343 行）：纯 Rust `BitWriter`/`BitReader`、Gorilla Delta-of-Delta 时间戳编码与 IEEE-754 `f64` XOR 有效位窗口压缩
> - `src/timeseries/mod.rs`（约 3,150 行）：32 分片锁条带存储（`TsEngine`）、倒排标签索引（`InvertedLabelIndex`）、Top-K 基数诊断（`TsCardinalityReport`）、流式降采样聚合规则（`CompactionRule`）、二进制 `TSCH` WAL 持久化与 S3 冷块透明回源
> - `src/timeseries/http.rs`（2,025 行）：零外部依赖 Snappy 解压、Prometheus Remote Write、InfluxDB Line Protocol 与递归下降 PromQL AST（`PromExpr`、`histogram_quantile`、二元运算、`by`/`without`、`topk`/`bottomk`、`offset` 与子查询，CNCF PromQL 类别覆盖 23/23）
> - `src/observability/mod.rs`（约 2,920 行）：`hash(trace_id) % 32` Span+Log 同分片共置、日志词元倒排索引（`token_index`）、Trace 尾部采样（`should_keep_trace_tail`）、自动 GZIP Parquet 日志冷分层与 512-bit Bloom 混合 LogQL、Span 写入自动派生 RED/服务依赖图指标（`record_span_red_metrics`）、64 KiB `BufWriter` 二进制 `OBSS`/`OBSL` WAL、TTL 保留期 GC、`OBSB` S3 冷 Trace 归档包与透明冷读回源、三合一关联查询 `correlate_by_trace_id_for_port`
> - `src/observability/http.rs`（1,694 行）& `src/telemetry.rs`（`Transfer-Encoding: chunked` 解码）：纯 Rust `OtlpPb` Protobuf 线协议解码、`flate2` gzip 解压、OTLP/HTTP、Loki Snappy Protobuf 推送（`ingest_loki_push_pb`）、LogQL 流水线、Tempo TraceQL（`parse_traceql`）与 `/api/v1/correlate` 接口
> - `src/observability/grpc.rs`（约 980 行）：零外部 `tonic`/`h2`/`prost` 依赖的纯 Rust OTLP gRPC 服务器（HTTP/2 h2c 帧状态机、`HEADERS` + `CONTINUATION` 头块重组、RFC 7541 HPACK 动态表与 `OnceLock` Huffman Trie 解码 + gRPC 5 字节帧与 gzip 解压）
> - `src/parquet_export.rs`（约 2,110 行）：零外部依赖的纯 Rust Parquet v1 读写引擎（手写 `PAR1` 魔数、GZIP/Uncompressed 列页与 Thrift Compact 编解码），支持将 Span、Log 与 Kafka 记录导出为 `.parquet` 并透明回读 GZIP 冷日志段
> - `src/lakehouse.rs`（约 3,220 行）& `src/lakehouse_sql.rs`（约 230 行，可选 `--features lakehouse-sql`）：原生 Delta Lake / Apache Iceberg 查询加速器（`LH.*`）、SQL 子集解析与 Min/Max 统计裁剪、三层快照感知缓存、`LH.MATERIALIZE` 增量物化以及隔离 2 线程 Tokio 池 + 256 MiB `GreedyMemoryPool` 的 DataFusion 54 后端

---

## 一、文件职责与完整流程

传统的监控体系里，Metrics（Prometheus/VictoriaMetrics）、Logs（Loki/Elasticsearch）、Traces（Tempo/Jaeger）通常是三套独立的系统。排查故障时，只能人工在几个系统之间对齐时间窗口和 `trace_id`。

Rudis 在同一个进程里，用 Rust 实现了时序数据库 **TSDB v2** 和**统一可观测性**引擎，两者共用标签和时间的基础设施，不依赖外部的 OLAP 或存储系统。

### 1. `src/timeseries/`：TSDB v2

TSDB v2 同时服务三类用户：Redis 的 `TS.*` 命令、Rudis 自己的秒级健康监控，以及 Prometheus/InfluxDB 生态。分六部分。

1. **32 个分片并行写入（`TsEngine`）。** 全局单例 `ENGINE`（`OnceLock<TsEngine>`，首次使用时初始化）固定分成 `TS_SHARDS = 32` 个 `RwLock<TsShard>`。写入一个样本 `(key, ts_ms, value)` 时，用 `hash_key(key) & 31` 找到分片，只拿这一个分片的写锁，避免全局一把锁成为瓶颈。
2. **活跃缓冲攒满 256 个点，用 Gorilla 编码压缩成块（`Series::push` + `gorilla.rs`）。** 每条时间线有一个活跃数组 `active: Vec<Sample>` 和一个已封存压缩块的队列 `sealed_chunks: VecDeque<SealedTsChunk>`。按时间顺序写入时直接 `push`；乱序写入用 `binary_search_by_key` 插到正确位置，保证时间戳严格递增（时间戳相同则覆盖）。`active` 攒满 `CHUNK_SAMPLES = 256` 个点后，调用 `gorilla::encode_chunk` 压缩成一个字节块，并清空 `active`。Gorilla 编码分两部分：
   - **时间戳用“差值的差值”**（delta-of-delta）：第 0 个点存完整的 64 位时间戳，第 1 个点存 64 位差值；之后每个点只存二阶差 `dod = delta - prev_delta`。采样间隔固定时 `dod == 0`，只需 **1 位**；有小抖动时，按范围 `[-63, 64]` / `[-255, 256]` / `[-2047, 2048]` 分别用 9 / 12 / 16 位。
   - **数值用异或**（IEEE-754 XOR）：把 `f64` 的位模式当成 `u64`，和前一个值异或。值没变时结果为 0，只需 **1 位**；值缓慢变化时，沿用上一个样本的前导零和尾随零个数，只存中间的有效位。
   - 原本每个样本 16 字节，压缩后约 **1.3–2.2 字节**，压缩比 8–12 倍。
3. **边写边降采样（`CompactionRule`）。** 每条源时间线可以挂多条 `TS.CREATERULE` 规则（`Avg`/`Sum`/`Min`/`Max`/`First`/`Last`/`Count`）。每次 `Series::push` 时顺便更新当前时间桶的累加值；新样本一旦进入下一个 `bucket_ms` 时间桶，就结束旧桶，把聚合结果写入目标时间线（目标也可以再有自己的规则）。整个过程是流式的，内存 O(1)，不需要事后再扫一遍数据。
4. **两级标签倒排索引、基数上限与空闲序列 GC（`InvertedLabelIndex`）。** 新时间线第一次创建时，把它的每个标签 `(k, v)` 登记到两张表：两级映射 `by_pair: HashMap<String, HashMap<String, BTreeSet<String>>>`（按标签名再按标签值分桶，避免单表全扫并便于精确回收空键）和 `by_key: HashMap<String, BTreeSet<String>>`。执行 `TS.MRANGE` 或 PromQL 查询时，先对所有“正向”条件（`Eq`、`Exists`、`RegexMatch`）取 `BTreeSet` 的交集，把候选范围缩小到与匹配数量相当；再去掉满足“负向”条件（`Neq`、`NotExists`、`RegexNotMatch`）的时间线。引擎同时强制执行时间线基数上限（`max_series` 与单序列标签数限制），并定期通过 `evict_expired_idle_series` 回收已过期的空闲序列，同步从 `InvertedLabelIndex` 移除残留条目，防止高基数或短生命周期标签撑爆内存。
5. **块级二进制 WAL，以及从 S3 读回冷数据。** 开启持久化时，每封出一个新的 Gorilla 块，就加一把轻量的写锁，把带魔数 `b"TSCH"` 的整块追加到 `rudis_ts_wal_{port}.log`；重启时由 `recover_ts_wal` 顺序回放，恢复内存中的块和倒排索引。历史块归档到 S3 后，可以释放本地的 `chunk.bytes`。查询范围用到这些冷块时，`collect_range_with_port` 自动调用 `s3::get_chunk_from_s3` 拉回来解压，调用方不需要关心数据在哪里。
6. **兼容开源协议的 HTTP 接口，以及完整的 PromQL 解析器（`src/timeseries/http.rs`）。** 内置 Rust 实现的 Snappy 解压和 Protobuf 解析，直接支持：
   - Prometheus Remote Write（`POST /api/v1/write`）；
   - InfluxDB Line Protocol（`POST /api/v2/write`、`/write`）；
   - PromQL 查询（`GET /api/v1/query`、`/api/v1/query_range`、`/api/v1/labels`、`/api/v1/series`）。

   PromQL 用手写的递归下降解析器编译成强类型的 `PromExpr` 语法树，支持任意嵌套：
   - 向量选择器、区间选择器和时间偏移（`offset 5m`）；
   - 子查询（如 `rate(http_requests_total[5m])[30m:1m]`）；
   - 全部区间函数和聚合运算，以及 `by (...)` / `without (...)` 分组、`topk(k, ...)` / `bottomk(k, ...)`；
   - `histogram_quantile(phi, expr)`：检查 `+Inf` 边界，修正非单调的累计值，在桶内做线性插值；
   - 按优先级计算的二元算术（`+`/`-`/`*`/`/`），支持标量与标量、向量与标量，以及按标签匹配的向量与向量。

   这套求值器覆盖了 CNCF PromQL 基准测试的全部 **23 类查询（23/23）**。
7. **TSDB Top-K 基数诊断（`TsEngine::cardinality_report`）。** 当监控写入出现高基数标签爆炸（如误把 `user_id` 或 `request_id` 塞进标签）时，`cardinality_report_for_port` 直接持 `label_index` 读锁扫描 `InvertedLabelIndex::by_pair`：一方面统计 `__name__` 下每个指标对应的活跃时间线数，另一方面统计每个标签名下不同取值的个数，按降序截断返回 `TsCardinalityReport`（`top_metrics` 与 `top_labels`），同时供 HTTP 诊断接口与第 10 章的 Ops MCP 工具消费。

### 2. `src/observability/`：Traces、Logs 与 Metrics 一体化

把 Traces、Logs 和上面的 Metrics 时序库放在一起，分七部分。

1. **同一个 `trace_id` 的数据放在同一个分片（`ObsEngine`）。** 全局的 `OBS_ENGINE` 也分成 `OBS_SHARDS = 32` 个 `RwLock<ObsShard>`。所有 Span，以及带 `trace_id` 的日志，都按 `hash_key(trace_id) & 31` 放进**同一个 `ObsShard`** 的 `traces` 和 `trace_logs` 两张表。好处有两个：
   - 写入：`trace_id` 通常是随机 UUID，天然把流量均匀分到 32 个分片，不会因为某个服务特别热而集中到一个分片；
   - 查询：按 `trace_id` 取完整的调用树和所有相关日志，只需要访问**一个分片、加一次读锁**，不用跨分片。

   不带 `trace_id` 的日志按 `hash(service) % 32` 分片，存进容量固定的环形缓冲 `recent_logs`。
2. **64 KiB 缓冲的二进制 WAL。** 开启持久化后，`OBS_WALS` 为每个端口保持一个打开着的文件，外面包一层 64 KiB 的 `BufWriter<File>`，不必每条 Span 或日志都 `open` + `write` 一次。Span 以魔数 `b"OBSS"`、日志以 `b"OBSL"` 写入 `rudis_obs_wal_{port}.log`。这样既保证数据落盘，吞吐又能达到每秒百万级事件。重启时由 `recover_obs_wal` 顺序回放，崩溃留下的半截尾帧会被安全地忽略。
3. **两种 OTLP 接入：HTTP，以及自己实现的 gRPC（HTTP/2 明文）。**
   - **OTLP/HTTP**（`src/telemetry.rs` + `src/observability/http.rs`）：OpenTelemetry Collector 推送的 HTTP 请求分三层处理——传输层解析 `Transfer-Encoding: chunked`（最多 16 MiB，超出返回 `413`）；压缩层对 `Content-Encoding: gzip` 用 `flate2::read::GzDecoder` 解压；协议层用零拷贝的游标 `OtlpPb` 直接解码 OTLP 的 Metrics/Traces/Logs（Protobuf 或 JSON）。
   - **OTLP gRPC**（`src/observability/grpc.rs`）：为了在 `monoio` 里支持标准的 4317 端口，又不引入 `tonic`/`h2`/`prost` 这一整套依赖，用大约 600 行 Rust 实现了一个 HTTP/2 明文（h2c）服务端：
     - 校验 24 字节的连接序言，发送 `SETTINGS` 和 16 MiB 的 `WINDOW_UPDATE`；
     - 循环处理 `SETTINGS`/`PING`/`GOAWAY`/`HEADERS`/`CONTINUATION`/`DATA` 帧，通过 `H2HeaderAssembler` 按 RFC 7540 §6.10 重组跨帧的 `HEADERS` + `CONTINUATION` 头块并限制总长度，及时回送流级和连接级的流控窗口；
     - 内置遵循 **RFC 7541** 的 HPACK 静态表、严格按 `name.len() + value.len() + 32` 字节计账与支持 `Dynamic Table Size Update` 的动态表（`HpackDynTable`），以及首次使用时用 `OnceLock` 构建的 Huffman 解码树；
     - 收到 `END_STREAM` 后，按 gRPC 的 5 字节前缀（`[compressed_flag: 1B][len: 4B BE]`）拆出消息，需要时 gzip 解压，再交给 `ingest_otlp_{traces,logs,metrics}_pb` 入库，并返回标准的 `grpc-status` trailer。
4. **Loki 推送、LogQL，以及日志的词倒排索引（`http.rs` + `mod.rs`）。**
   - **Loki Protobuf 写入**：Promtail / Grafana Alloy 默认推送 Snappy 压缩的 `logproto.PushRequest`。`ingest_loki_push_pb` 先尝试 `snappy_decode_block` 解压（没压缩的原始 Protobuf 也能处理），再用 `OtlpPb` 解出标签 `{labels}`、纳秒时间戳和日志正文。
   - **LogQL 与倒排索引**：查询支持 `count_over_time(...)`、`rate(...)` 这类指标包装，以及形如 `{selector} |= "err" != "debug" | json | logfmt | field="val"` 的过滤流水线。为了加速“日志包含某个词”这类查询，每个 `ObsShard` 写入日志时同步分词，写进 `token_index: HashMap<String, VecDeque<u64>>`（按递增的 `seq` 记录，每个词最多 4096 条，随 TTL 淘汰一起裁剪）。查询里只有一个“干净”的词（长度 ≥ 3，只含字母、数字、`_`、`-`）时，直接查倒排链，再用 `seq - first_seq` 以 O(1) 定位到 `recent_logs` 里的日志，不用全量扫描。
5. **TraceQL 查询，以及自动生成 RED 和服务依赖指标（`http.rs` + `mod.rs`）。**
   - **TraceQL**：`parse_traceql` 解析形如 `{ resource.service.name = "checkout" && duration > 500ms && status = error && span.http.method != "GET" }` 的“与”条件，支持 `>=`/`>`/`<=`/`<`/`=`/`!=` 以及时长单位换算（统一到纳秒）。
   - **自动指标**：每条 Span 写入后，`record_span_red_metrics` 自动往同进程的 TSDB 写三类标准 Prometheus 指标：
     - 调用次数 `traces_spanmetrics_calls_total{service, operation, status_code}`；
     - 延迟直方图 `traces_spanmetrics_duration_milliseconds_bucket{service, operation, le}`（9 个桶加 `+Inf`）；
     - 在同一分片里找到父 Span 的服务名时，生成跨服务调用的边 `traces_service_graph_request_total{client, server}`。

     Grafana 可以直接用 PromQL 的 `histogram_quantile` 画 P99 延迟和服务拓扑图，不需要另外部署 SpanMetrics Connector。
6. **按保留期淘汰、S3 归档（`OBSB`）与异步冷读回源。** 每个分片按 `RUDIS_OBS_MAX_TRACES_PER_SHARD`（默认 8,192）和 `RUDIS_OBS_RETENTION_SECS`（默认 24 小时）淘汰 Trace。淘汰时，`evict_trace_and_archive` 把这个 `trace_id` 的所有 Span 和同分片的日志打包成一个 `b"OBSB"` 二进制包，非阻塞地交给 `s3::enqueue_obs_upload` 上传到 `obs/traces/{trace_id}.bin`，并在内存的 `cold_trace_index` 里记下对象键。之后 HTTP 查询在热内存里找不到时，通过异步冷读路径（`fetch_cold_trace_from_s3_async`、`get_trace_and_logs_for_port_async`、`correlate_by_trace_id_for_port_async`）把 S3 拉取卸载到后台线程并用异步通道回传结果，避免阻塞 `monoio` 事件循环。
7. **一次请求拿到“调用链 + 日志 + 指标”（`/api/v1/correlate`）与零依赖 Parquet v1 导出（`src/parquet_export.rs`）。** 收到 `GET /api/v1/correlate?trace_id=...&window_pad_ms=...` 时，`correlate_by_trace_id_for_port_async`：
   1. 从单个分片取出这个 Trace 的全部 Span 和相关日志（内存里没有就异步从 S3 读回）；
   2. 汇总出涉及的服务列表 `services` 和时间范围 `[start_ms, end_ms]`，两端各放宽 `window_pad_ms`（默认 30 秒）；
   3. 用 TSDB 的倒排索引一次取出这些服务在这个时间窗内的全部指标；
   4. 在一个 HTTP 响应里返回完整的调用链、日志和指标。

   需要把历史观测数据或 Kafka 消息交给 DuckDB/Spark/ClickHouse 做离线分析时，`src/parquet_export.rs` 提供了零外部依赖的纯 Rust Parquet v1 读写引擎（`write_parquet_with_codec`、`export_spans_to_parquet`、`export_logs_to_parquet_gzip`、`export_kafka_records_to_parquet` 与 `read_logs_from_parquet`），手写 `PAR1` 魔数、PLAIN 列页（支持 `Uncompressed` 与 `Gzip`）和 Thrift Compact 协议 Footer，无需引入 `arrow`/`parquet` 重型依赖树。
8. **自动 GZIP Parquet 日志冷分层、512-bit Bloom 过滤器与透明混合 LogQL（`src/observability/mod.rs` & `src/parquet_export.rs`）。**
   - **零空窗自动落盘**：当热分片 `recent_logs` 因容量或 TTL 淘汰旧日志时，`enqueue_evicted_logs_for_parquet` 先将淘汰批次缓存在 `pending_cold_logs`（保证淘汰后立即可查，无可见性空窗），攒满 `COLD_PARQUET_FLUSH_BATCH_SIZE`（128 条）后在后台线程调用 `flush_batch_to_parquet`（也可通过 `flush_cold_logs_to_parquet_for_port` 主动同步刷盘）。
   - **512-bit 词元 Bloom 清单**：`flush_batch_to_parquet` 一边用 `export_logs_to_parquet_gzip` 生成 GZIP 压缩的 Parquet 文件并以 `.parquet.tmp` + `rename` 原子落盘，一边用 `bloom_insert` 将每条日志分词（含 `_`/`-` 拆分出的子词元）写入 512-bit 双哈希 `xxh3_128` 过滤器，登记为带 `[min_ts_ns, max_ts_ns]`、`services` 集合和 `token_bloom: [u64; 8]` 的 `ColdParquetLogSegment`（最多保留 `MAX_COLD_PARQUET_SEGMENTS = 1024` 段，超限滚动清理旧段）。
   - **透明混合 LogQL**：执行 LogQL 查询时，先查热内存，再由 `append_matching_cold_logs` 扫描 `pending_cold_logs` 并对 `cold_log_segments` 做三级零 I/O 剪枝（时间区间相交、目标服务命中、512-bit `bloom_may_contain` 命中）；仅对通过剪枝的冷段调用 `read_logs_from_parquet` 解码合并，实现热内存与冷 Parquet 的透明统一查询。
9. **Trace 尾部智能采样（`should_keep_trace_tail` & `apply_tail_sampling`）。** 传统头部随机采样容易在入口就丢掉慢请求或报错链路；Rudis 在同一 `ObsShard` 聚齐 Trace 的全部 Span 后由 `should_keep_trace_tail` 做尾部判定：只要链路上任一 Span 状态为 `ERROR`，或单 Span / 整条链路耗时达到 `obs-tail-slow-threshold-ms`（默认 500 ms），即 100% 保留；其余健康 Trace 按 `obs-tail-sample-rate-pct`（默认 100%，支持 `CONFIG SET` 或 Ops MCP 热调整）对 `xxh3_64(trace_id) % 100` 做确定性哈希采样，确保同一 Trace 的所有 Span 做出一致决策，`ObsShard::apply_tail_sampling` 同步回收被丢弃 Trace 关联的 `trace_logs`。

### 3. `src/lakehouse.rs` 与 `src/lakehouse_sql.rs`：Lakehouse 查询加速器与三层快照感知缓存

为将 Rudis 从可观测 Parquet 导出进一步延伸到湖仓在线加速，新增了两阶段 Lakehouse 引擎（命令入口 `LH.*` 由 `run_for_port` 分发，状态由按端口隔离的 `LakehouseState` 持有）：

1. **Stage 1：零新增依赖的原生湖仓加速（`src/lakehouse.rs`）。**
   - **双格式快照解析**：`resolve_delta_snapshot` 顺序回放 `_delta_log/*.json`；`resolve_iceberg_snapshot` 支持 `metadata.json` 与 REST Catalog，并内置 `decode_avro_ocf_blocks` 解码 JSON/Avro OCF 清单，抽取每个数据文件的列级 Min/Max 统计值。
   - **SQL 子集解析、裁剪与投影**：`parse_simple_sql` 将单表 `SELECT / WHERE / GROUP BY / ORDER BY / LIMIT` 编译为 `SimplePlan`；执行前由 `file_may_match_predicate` 用 Min/Max 统计信息整文件跳过无关数据，并对命中的 Parquet 文件按投影列按需解码。
   - **三层快照感知缓存与物化**：`LakehouseState` 维护 L1 结果缓存（`L1Key` 绑定表快照 ID，新提交自动失效）、L2 元数据快照与 L3 Parquet 字节缓存；`LH.MATERIALIZE`（`exec_materialize` / `pipeline_materialize_hashes`）通过回环流水线把查询结果增量物化为标准 Redis Hash。
2. **Stage 2：可选 DataFusion 54 后端（`--features lakehouse-sql`，`src/lakehouse_sql.rs`）。**
   - 编译期按需开启，通过 `sql_runtime()` 懒初始化独立的 2 线程 Tokio 池，并在 `execute_datafusion_sql` 中注入 `GreedyMemoryPool::new(256 MiB)` 硬内存上限，避免重型多表 `JOIN` / `WITH` CTE 干扰 Rudis 主线程事件循环。
   - 统一消费 L3 缓存的 Parquet 字节（支持 ZSTD/Snappy/Dictionary 编码），并与多表联合快照签名联动实现 L1 精确失效。

### 关键规格一览

| 维度 | TSDB v2（`src/timeseries/`） | 统一可观测性（`src/observability/`） |
|---|---|---|
| 分片 | 32 个 `RwLock<TsShard>`，按 `hash(key) & 31` | 32 个 `RwLock<ObsShard>`，按 `hash(trace_id) & 31` 共置 |
| 编码 / 压缩 | Gorilla（delta-of-delta + XOR），每块 256 点，1.3–2.2 B/样本，压缩 8–12 倍 | 紧凑的小端二进制帧（`OBSS` / `OBSL` / `OBSB`）；OTLP/Loki 支持 Snappy 和 gzip |
| 查询 | 递归下降的 `PromExpr` 语法树，CNCF PromQL 23/23 类 | LogQL 流水线 + 词倒排索引、TraceQL、自动 RED/服务依赖图、`/api/v1/correlate` |
| WAL | `TSCH` 块级二进制 WAL（`rudis_ts_wal_{port}.log`） | 64 KiB `BufWriter` 流式 WAL（`rudis_obs_wal_{port}.log`，约 225 万事件/秒） |
| 冷存储 | 封存的块归档到 S3，`collect_range_with_port` 自动读回 | 淘汰的 Trace 打包成 `OBSB` 归档到 S3，`get_trace_and_logs_for_port` 自动读回 |
| 兼容协议 | Redis `TS.*`、Prometheus Remote Write 与 PromQL、InfluxDB Line Protocol | OTLP gRPC（Rust 实现的 HTTP/2 h2c）、OTLP/HTTP（Protobuf/JSON/gzip/chunked）、Loki（Snappy PB/JSON）、Tempo |

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/timeseries/gorilla.rs:L88-L190` | `encode_chunk` / `encode_xor_value` | Gorilla Delta-of-Delta 时间戳 + IEEE-754 `f64` XOR 有效位窗口压缩 |
| `src/timeseries/mod.rs:L158-L180` | `CompactionRule::observe` | 流式时间桶累加器，跨桶自动闭合产出降采样点 |
| `src/timeseries/mod.rs:L276-L421` | `Series::push` / `collect_range_with_port` | 活跃缓冲维护、256 点封块、保留期裁剪与 S3 冷块透明回源 |
| `src/timeseries/mod.rs:L629-L690` | `InvertedLabelIndex::query` | 正向标签倒排交集 + 负向/正则二次过滤 |
| `src/timeseries/mod.rs:L749-L816` | `TsEngine::upsert_sample` | 32 分片写入、新序列建倒排、WAL 持久化与降采样级联写入 |
| `src/timeseries/mod.rs:L1433-L1465` | `TsEngine::cardinality_report` | 扫描 `InvertedLabelIndex::by_pair` 产出 Top-K 高基数指标与标签报告 |
| `src/timeseries/http.rs:L505-L546` | `PromExpr` | 递归下降 PromQL AST（选择器、子查询、`by`/`without`、`topk`、`histogram_quantile`、二元运算） |
| `src/timeseries/http.rs:L954-L1188` | `parse_promql_expr` | 按优先级递归解析 PromQL 表达式为 `PromExpr` AST |
| `src/timeseries/http.rs:L1343-L1398` | `compute_histogram_quantile` | `+Inf` 边界校验、累计单调修正与桶内线性插值分位数计算 |
| `src/observability/mod.rs:L175-L202` | `should_keep_trace_tail` | Trace 尾部采样判定：100% 保错/保慢，其余按 `xxh3_64(trace_id)` 确定性采样 |
| `src/observability/mod.rs:L279-L289` | `bloom_insert` / `bloom_may_contain` | 512-bit 双哈希 `xxh3_128` 词元 Bloom 过滤器，用于冷 Parquet 段零 I/O 剪枝 |
| `src/observability/mod.rs:L474-L568` | `ObsShard::insert_log` / `evict_expired` | 日志写入同步构建 `token_index` 词元倒排与 TTL 过期裁剪 |
| `src/observability/mod.rs:L646-L706` | `flush_batch_to_parquet` | 将淘汰日志批量压缩为 GZIP Parquet 原子落盘并登记 `ColdParquetLogSegment` |
| `src/observability/mod.rs:L1239-L1340` | `record_span_red_metrics` | Span 写入自动派生 RED 计数/直方图桶与 Service Graph 边指标入 TSDB |
| `src/observability/mod.rs:L2054-L2062` | `query_logs`（词元倒排加速） | 单词元查 `token_index` 并用 `seq - first_seq` O(1) 定位日志 |
| `src/observability/mod.rs:L2173-L2240` | `append_matching_cold_logs` | 混合 LogQL 冷读：扫描待刷队列 + 时间/服务/512-bit Bloom 剪枝后回读 Parquet |
| `src/parquet_export.rs:L426-L483` | `write_parquet_with_codec` | 纯 Rust Parquet v1 编码器，支持 `Uncompressed` 与 `Gzip` 列页压缩 |
| `src/parquet_export.rs:L1184-L1269` | `read_logs_from_parquet` | 纯 Rust Parquet v1 解码器：解析 Thrift Footer、GZIP 解压列页并还原 `LogRecord` |
| `src/observability/http.rs:L30-L102` | `OtlpPb` | 零外部依赖的 Protobuf 线协议解码器（Varint/Fixed64/Bytes/Skip） |
| `src/observability/http.rs:L747-L846` | `ingest_loki_push_pb` | Loki Snappy 压缩 `logproto.PushRequest` Protobuf 零依赖解析 |
| `src/observability/http.rs:L1118-L1220` | LogQL 流水线解析 | `count_over_time`/`rate`、`\|=`/`!=`、`\| json`/`\| logfmt` 与字段过滤 |
| `src/observability/http.rs:L1217-L1282` | `parse_traceql` | Tempo TraceQL 多条件合取过滤（服务/操作/状态/时长区间/Span 属性） |
| `src/observability/grpc.rs:L208-L469` | `handle_h2_connection` / `dispatch_grpc_request` | 纯 Rust HTTP/2 h2c 帧状态机、流控窗口维护与 gRPC 5B 帧/gzip 分发 |
| `src/observability/grpc.rs:L776-L826` | `huffman_trie` / `hpack_huffman_decode` | `OnceLock` 懒构建 RFC 7541 HPACK Huffman Trie 与逐位解码 |
| `src/telemetry.rs:L637-L695` | HTTP `chunked` 解码循环 | 增量读取十六进制分块帧并附 16 MiB 防打爆上限 |
| `src/lakehouse.rs:L791-L795` | `parse_simple_sql` | 零依赖 SQL 子集递归下降解析器，生成 `SimplePlan` |
| `src/lakehouse.rs:L811-L902` | `file_may_match_predicate` | 基于数据文件列级 Min/Max 统计信息的整文件谓词裁剪 |
| `src/lakehouse.rs:L1627-L2308` | `LakehouseState` | 按端口隔离的湖仓状态：挂载表清单与 L1/L2/L3 快照感知缓存 |
| `src/lakehouse.rs:L2564-L2670` | `run_for_port` | `LH.*` 命令族异步分发入口（`ATTACH`/`REFRESH`/`QUERY`/`EXPLAIN`/`MATERIALIZE`） |
| `src/lakehouse_sql.rs:L125-L232` | `execute_datafusion_sql` | 隔离 2 线程 Tokio 池 + 256 MiB `GreedyMemoryPool` 执行多表 `JOIN`/CTE SQL |

---

## 二、核心源码精读

下面是本章最关键的 9 段代码。片段是节选：中文注释为讲解所加，`// ...` 表示省略，个别地方把几行合成一行；以“源码位置”所指的仓库代码为准。

### 片段 1：Gorilla Delta-of-Delta 时间戳 + IEEE-754 XOR 压缩

**源码位置**：`src/timeseries/gorilla.rs:L115-L188`

```rust
    // Samples 2..N：二阶差分（Delta-of-Delta）时间戳 + 浮点 XOR 压缩。
    for s in &samples[2..] {
        // 用 i128 暂存差值，避免 u64 相减下溢或大时间跨度导致 i64 溢出。
        let delta: i128 = (s.ts_ms as i128) - (prev_ts as i128);
        let dod: i128 = delta - prev_delta;
        prev_ts = s.ts_ms;
        prev_delta = delta;

        // 固定采样周期（如每 1s / 15s）下 dod 恒为 0，只需写 1 个 bit `0`！
        // 轻微抖动按区间分级写入短前缀 + 偏移后的无符号定宽位，极端跳变才回退 64 位。
        if dod == 0 {
            w.write_bit(false);
        } else if (-63..=64).contains(&dod) {
            w.write_bits(0b10, 2);
            w.write_bits((dod + 63) as u64, 7);
        } else if (-255..=256).contains(&dod) {
            w.write_bits(0b110, 3);
            w.write_bits((dod + 255) as u64, 9);
        } else if (-2047..=2048).contains(&dod) {
            w.write_bits(0b1110, 4);
            w.write_bits((dod + 2047) as u64, 12);
        } else {
            w.write_bits(0b1111, 4);
            w.write_bits((dod as i64) as u64, 64);
        }

        // f64::to_bits() 不做转换，直接按位解释 IEEE-754 双精度浮点的 64 个二进制位，
        // 解压时用 f64::from_bits() 精确还原（无任何浮点精度损失，甚至保真 NaN 位模式）。
        encode_xor_value(
            &mut w,
            s.value.to_bits(),
            &mut prev_val,
            &mut prev_leading,
            &mut prev_trailing,
        );
    }

#[inline]
fn encode_xor_value(
    w: &mut BitWriter,
    val_bits: u64,
    prev_val: &mut u64,
    prev_leading: &mut u32,
    prev_trailing: &mut u32,
) {
    let xor = val_bits ^ *prev_val;
    *prev_val = val_bits;
    if xor == 0 {
        // 数值与前一个点完全相同：只写 1 bit `0`。
        w.write_bit(false);
        return;
    }
    w.write_bit(true);
    // Rust 内置的 leading_zeros / trailing_zeros 直接编译为 CPU 的 LZCNT/TZCNT 单指令；
    // 前导零用 5 bit 编码，因此上限夹紧到 31。
    let leading = xor.leading_zeros().min(31);
    let trailing = xor.trailing_zeros();
    if *prev_leading != u32::MAX && leading >= *prev_leading && trailing >= *prev_trailing {
        // 控制位 '0'：当前异或结果的有效位完全落在上次窗口内，直接复用窗口省掉 11 bit 头部！
        w.write_bit(false);
        let sig_bits = 64 - *prev_leading - *prev_trailing;
        w.write_bits(xor >> *prev_trailing, sig_bits);
    } else {
        // 控制位 '1'：写入新的 5 bit 前导零 + 6 bit (有效位宽 - 1) + 有效位本体。
        w.write_bit(true);
        let sig_bits = 64 - leading - trailing;
        w.write_bits(leading as u64, 5);
        w.write_bits((sig_bits - 1) as u64, 6);
        w.write_bits(xor >> trailing, sig_bits);
        *prev_leading = leading;
        *prev_trailing = trailing;
    }
}
```

### 片段 2：TSDB 32 分片写入、倒排标签索引交集与 S3 冷块回源

**源码位置**：`src/timeseries/mod.rs:L709-L812`, `L570-L630` & `L270-L296`

```rust
// --- 1. 32 分片锁条带引擎与写入路径（src/timeseries/mod.rs） ---
struct TsEngine {
    // 固定长度数组 `[RwLock<TsShard>; 32]` 内联存放，不需要额外的间接寻址；
    // parking_lot::RwLock 比标准库读写锁更小且无毒化（poisoning）开销。
    shards: [RwLock<TsShard>; TS_SHARDS],
    label_index: RwLock<InvertedLabelIndex>,
}

// OnceLock 是 Rust 标准库的线程安全一次性懒加载容器（类似 C++11 线程安全局部 static）：
// 首次调用 `get_or_init` 初始化全局 TsEngine，之后每次读取仅 1 次 Acquire 原子加载。
static ENGINE: OnceLock<TsEngine> = OnceLock::new();

impl TsEngine {
    fn new() -> Self {
        Self {
            // std::array::from_fn 在不要求元素实现 Copy 的情况下初始化定长数组。
            shards: std::array::from_fn(|_| RwLock::new(TsShard::new())),
            label_index: RwLock::new(InvertedLabelIndex::default()),
        }
    }

    #[inline]
    fn shard_idx(key: &str) -> usize {
        // TS_SHARDS = 32 是 2 的幂次，位与 `& 31` 替代取模运算。
        (crate::table::hash_key(key.as_bytes()) as usize) & (TS_SHARDS - 1)
    }

    fn upsert_sample(
        &self,
        base_port: u16,
        key: &str,
        ts_ms: u64,
        value: f64,
        retention_ms: u64,
        labels: &BTreeMap<String, String>,
    ) {
        // AtomicU64 配合 Ordering::Relaxed 做无锁统计累加，跨核只保原子性、无屏障开销。
        TS_SAMPLES_INGESTED_TOTAL.fetch_add(1, Ordering::Relaxed);
        let idx = Self::shard_idx(key);
        // 用独立作用域限定分片写锁的生命周期，避免持锁期间去争抢倒排索引锁或执行磁盘 WAL 写入。
        let (is_new, newly_sealed, rollups, series_labels, series_ret) = {
            let mut sh = self.shards[idx].write();
            let is_new = !sh.series.contains_key(key);
            let s = sh
                .series
                .entry(key.to_string())
                .or_insert_with(|| Series::new(retention_ms, labels.clone()));
            let (sealed, rollups) = s.push(ts_ms, value);
            let sl = if sealed.is_some() { Some(s.labels.clone()) } else { None };
            (is_new, sealed, rollups, sl, s.retention_ms)
        };

        // 仅在首次创建新时间线时更新倒排标签索引，稳态写入完全不碰全局 label_index 写锁！
        if is_new {
            self.label_index.write().index_series(key, labels);
        }
        if let Some(chunk) = newly_sealed && base_port > 0 {
            let lbls = series_labels.unwrap_or_default();
            persist_sealed_chunk(base_port, key, series_ret, &lbls, &chunk);
        }
        // 递归将闭合的降采样桶写入目标 rollup 时间线（分片锁已释放，不会死锁）。
        for (dest_key, b_ts, b_val) in rollups {
            let empty = BTreeMap::new();
            self.upsert_sample(base_port, &dest_key, b_ts, b_val, 0, &empty);
        }
    }
}

// --- 2. 倒排标签索引：先正向交集、再负向裁剪（src/timeseries/mod.rs） ---
fn query(&self, filters: &[LabelFilter]) -> Vec<String> {
    let mut positive: Option<BTreeSet<String>> = None;
    for f in filters {
        let set_opt = match f {
            LabelFilter::Eq(k, v) => self.by_pair.get(&(k.clone(), v.clone())),
            LabelFilter::Exists(k) | LabelFilter::RegexMatch(k, _) => self.by_key.get(k),
            LabelFilter::Neq(_, _) | LabelFilter::NotExists(_) | LabelFilter::RegexNotMatch(_, _) => continue,
        };
        // 任意一个正向过滤条件在倒排表里不存在，直接短路返回空集。
        let Some(set) = set_opt else { return Vec::new(); };
        positive = Some(match positive {
            None => set.clone(),
            // BTreeSet::intersection 在有序树上做 O(N+M) 双指针归并求交集。
            Some(cur) => cur.intersection(set).cloned().collect(),
        });
        if positive.as_ref().is_some_and(|s| s.is_empty()) {
            return Vec::new();
        }
    }
    ...
}

// --- 3. 范围查询中的 S3 冷块透明回源（src/timeseries/mod.rs） ---
pub fn collect_range_with_port(&self, base_port: u16, from_ms: u64, to_ms: u64) -> Vec<Sample> {
    let mut out = Vec::new();
    for chunk in &self.sealed_chunks {
        // 先用块头 min_ts / max_ts 做 O(1) 时间范围剪枝，不重叠的块完全不解压。
        if chunk.max_ts < from_ms || chunk.min_ts > to_ms {
            continue;
        }
        // Rust 借用技巧：先在分支外声明未初始化的 `s3_owned`，
        // 让冷读拉回的 Vec<u8> 生命周期覆盖后面的 `raw_bytes: &[u8]` 切片借用，热路径不拷贝。
        let s3_owned;
        let raw_bytes: &[u8] = if !chunk.bytes.is_empty() {
            &chunk.bytes
        } else if base_port > 0
            && let Some(ref s3k) = chunk.s3_key
            && let Ok(Some(fetched)) = crate::s3::get_chunk_from_s3(base_port, s3k)
        {
            TS_S3_COLD_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
            s3_owned = fetched;
            &s3_owned
        } else {
            continue;
        };
        if let Some(decoded) = gorilla::decode_chunk(raw_bytes) {
            for s in decoded {
                if s.ts_ms >= from_ms && s.ts_ms <= to_ms {
                    out.push(s);
                }
            }
        }
    }
    ...
}
```

### 片段 3：64 KiB `BufWriter` 观测 WAL 与 `OBSB` S3 冷归档淘汰

**源码位置**：`src/observability/mod.rs:L889-L912`, `L280-L305` & `L429-L441`

```rust
// --- 1. 持久 64 KiB BufWriter 二进制 WAL（src/observability/mod.rs） ---
fn append_obs_wal_record(base_port: u16, rec: &[u8]) {
    if base_port == 0 {
        return;
    }
    let mut map = obs_wals().lock();
    let Some(h) = map.get_mut(&base_port) else {
        return;
    };
    // 懒打开并长期复用同一个 File 句柄，包一层 64 KiB BufWriter：
    // 把高频小 Span/Log 写入合并为整块 64 KiB 顺序 write() 系统调用，
    // 实测吞吐可达 2.25M events/s，省掉了每次 open/write 的内核开销。
    if h.writer.is_none()
        && let Ok(f) = OpenOptions::new().create(true).append(true).open(&h.path)
    {
        h.writer = Some(BufWriter::with_capacity(64 * 1024, f));
    }
    if let Some(ref mut w) = h.writer {
        let _ = w.write_all(rec);
    }
}

/// 优雅关停时强制把 BufWriter 残留的未满 64 KiB 缓冲刷入操作系统页缓存。
pub fn flush_obs_wal(base_port: u16) {
    if let Some(h) = obs_wals().lock().get_mut(&base_port)
        && let Some(ref mut w) = h.writer
    {
        let _ = w.flush();
    }
}

// --- 2. 淘汰 Trace 时将 Span + 共置 Log 打包 `OBSB` 归档至 S3（src/observability/mod.rs） ---
fn evict_trace_and_archive(&mut self, base_port: u16, old_tid: String) {
    // 由于 Span 与带 trace_id 的 Log 共置在同一 ObsShard，两张表可同步原子摘除并一起归档。
    let spans = self.traces.remove(&old_tid).unwrap_or_default();
    let logs = self.trace_logs.remove(&old_tid).unwrap_or_default();
    if spans.is_empty() && logs.is_empty() {
        return;
    }
    OBS_EVICTED_TRACES_TOTAL.fetch_add(1, Ordering::Relaxed);
    if base_port > 0 && crate::s3::get_s3_config(base_port).is_some() {
        let payload = encode_trace_bundle(&spans, &logs);
        let rel_key = format!("obs/traces/{}.bin", old_tid);
        // 非阻塞投入后台 S3 上传队列，同时在 cold_trace_index 记下对象键供后续透明冷读。
        if let Some(full_key) = crate::s3::enqueue_obs_upload(base_port, &rel_key, payload) {
            OBS_S3_ARCHIVED_TRACES_TOTAL.fetch_add(1, Ordering::Relaxed);
            self.record_cold_trace(old_tid, full_key);
        }
    }
}

// --- 3. OBSB 二进制冷归档包编码（src/observability/mod.rs） ---
pub fn encode_trace_bundle(spans: &[SpanRecord], logs: &[LogRecord]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256 + spans.len() * 128 + logs.len() * 128);
    // 布局：[4B "OBSB" 魔数][4B span 数][Span 序列...][4B log 数][Log 序列...]
    buf.extend_from_slice(OBS_BUNDLE_MAGIC);
    buf.extend_from_slice(&(spans.len() as u32).to_le_bytes());
    for s in spans {
        encode_span_fields(&mut buf, s);
    }
    buf.extend_from_slice(&(logs.len() as u32).to_le_bytes());
    for l in logs {
        encode_log_fields(&mut buf, l);
    }
    buf
}
```

### 片段 4：单分片零跳查询、S3 透明冷读与三合一关联查询

**源码位置**：`src/observability/mod.rs:L2293-L2373` & `L884-L948`

```rust
// --- 1. 单分片同时取出 Span + Log，未命中时透明回源 S3（src/observability/mod.rs） ---
pub fn get_trace_and_logs_for_port(
    base_port: u16,
    trace_id: &str,
) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    let idx = ObsEngine::shard_idx(trace_id);
    // 仅获取 1 个分片的读锁，一次性拿到 Span 树、关联日志以及冷索引键，随后立即释放读锁。
    let (spans, logs, cold_key) = {
        let sh = obs_engine().shards[idx].read();
        (
            sh.traces.get(trace_id).cloned().unwrap_or_default(),
            sh.trace_logs.get(trace_id).cloned().unwrap_or_default(),
            sh.cold_trace_index.get(trace_id).cloned(),
        )
    };
    if !spans.is_empty() || !logs.is_empty() {
        return (spans, logs);
    }
    // 热内存已淘汰时在锁外同步拉取 S3 上的 `obs/traces/{trace_id}.bin` 并解包 OBSB。
    fetch_cold_trace_from_s3(base_port, trace_id, cold_key).unwrap_or_default()
}

// --- 2. 统一三合一关联引擎（src/observability/mod.rs） ---
pub fn correlate_by_trace_id_for_port(
    base_port: u16,
    trace_id: &str,
    metric_window_pad_ms: u64,
) -> CorrelatedTrace {
    OBS_CORRELATE_QUERIES_TOTAL.fetch_add(1, Ordering::Relaxed);
    let (spans, logs) = get_trace_and_logs_for_port(base_port, trace_id);

    // 第 1 步：用 BTreeSet 自动去重并按字典序收集所有涉及的服务名，同时计算整条调用链的起止时间包络。
    let mut services_set = BTreeSet::new();
    let mut min_ns = u64::MAX;
    let mut max_ns = 0u64;
    for s in &spans {
        if !s.service.is_empty() {
            services_set.insert(s.service.clone());
        }
        min_ns = min_ns.min(s.start_ns);
        max_ns = max_ns.max(s.end_ns);
    }
    for l in &logs {
        if !l.service.is_empty() {
            services_set.insert(l.service.clone());
        }
        if min_ns == u64::MAX {
            min_ns = l.ts_ns;
        }
        max_ns = max_ns.max(l.ts_ns);
    }
    let start_ms = if min_ns == u64::MAX { 0 } else { min_ns / 1_000_000 };
    let end_ms = max_ns / 1_000_000;
    let duration_ms = if min_ns == u64::MAX {
        0.0
    } else {
        (max_ns.saturating_sub(min_ns) as f64) / 1_000_000.0
    };

    // 第 2 步：把时间窗向前后各扩宽 pad_ms（默认 30s），用 saturating_sub/add 防边界溢出，
    // 再通过 TSDB 倒排标签索引一次性查出每个涉及服务在该时间窗内的全部指标样本。
    let from_ms = start_ms.saturating_sub(metric_window_pad_ms);
    let to_ms = end_ms.saturating_add(metric_window_pad_ms);
    let mut metrics = Vec::new();
    let mut seen_keys = BTreeSet::new();
    for svc in &services_set {
        let filters = vec![crate::timeseries::LabelFilter::Eq(
            "service".to_string(),
            svc.clone(),
        )];
        for row in crate::timeseries::query_matching_series(&filters, from_ms, to_ms, None) {
            if seen_keys.insert(row.0.clone()) {
                metrics.push(row);
            }
        }
    }

    CorrelatedTrace {
        trace_id: trace_id.to_string(),
        services: services_set.into_iter().collect(),
        start_ms,
        end_ms,
        duration_ms,
        spans,
        logs,
        metrics,
    }
}
```

### 片段 5：纯 Rust OTLP Protobuf 线协议解码器与 `flate2` Gzip 解压

**源码位置**：`src/observability/http.rs:L30-L71` & `L1012-L1042`

```rust
// --- 1. 不依赖外部库、不拷贝数据的 Protobuf 解析游标（src/observability/http.rs） ---
// 生命周期参数 `'a` 表明 `OtlpPb` 直接借用原始请求字节切片，不复制任何字节负载。
struct OtlpPb<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> OtlpPb<'a> {
    fn varint(&mut self) -> Result<u64, String> {
        let (mut v, mut shift) = (0u64, 0u32);
        loop {
            if self.pos >= self.buf.len() {
                return Err("truncated otlp varint".to_string());
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            // Base-128 LEB128 解码：低 7 位拼数据，最高位 0x80 为 0 表示结束；
            // checked_shl 防止恶意超长变长整数触发位移溢出。
            v |= ((b & 0x7f) as u64)
                .checked_shl(shift)
                .ok_or_else(|| "otlp varint overflow".to_string())?;
            if (b & 0x80) == 0 {
                return Ok(v);
            }
            shift += 7;
            if shift >= 64 {
                return Err("otlp varint too long".to_string());
            }
        }
    }
    fn bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.varint()? as usize;
        if self.pos + len > self.buf.len() {
            return Err("truncated otlp bytes".to_string());
        }
        // 直接返回指向原缓冲区的子切片 &'a [u8]，递归解析嵌套消息不需要堆分配。
        let s = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(s)
    }
}

// --- 2. HTTP 入口自动探测 Gzip 压缩与 Protobuf/JSON 格式（src/observability/http.rs） ---
pub fn try_handle_obs_http(
    method: &str,
    path_and_query: &str,
    headers: &str,
    body: &[u8],
    base_port: u16,
) -> Option<Vec<u8>> {
    let path = path_and_query.split('?').next().unwrap_or(path_and_query);
    let headers_lower = headers.to_ascii_lowercase();
    let is_pb = headers_lower.contains("application/x-protobuf");
    let is_gzip = headers_lower
        .lines()
        .any(|l| l.starts_with("content-encoding:") && l.contains("gzip"));
    let decompressed;
    let body: &[u8] = if is_gzip && !body.is_empty() {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(body);
        let mut buf = Vec::with_capacity(body.len().saturating_mul(4));
        if decoder.read_to_end(&mut buf).is_err() {
            return Some(http_resp(400, "Bad Request", "text/plain", "invalid gzip body"));
        }
        decompressed = buf;
        &decompressed
    } else {
        body
    };
    ...
}
```

### 片段 6：HTTP `Transfer-Encoding: chunked` 流式分块解码

**源码位置**：`src/telemetry.rs:L875-L934`

```rust
        // 生产环境 OTel Collector 常以 HTTP/1.1 Transfer-Encoding: chunked 推送压缩批次，
        // 需先按 RFC 9112 逐块拼接出完整请求体，再交给 try_handle_obs_http 解压与解码。
        const MAX_HTTP_BODY: usize = 16 * 1024 * 1024;
        let is_chunked = headers_str.lines().any(|l| {
            l.split_once(':').is_some_and(|(k, v)| {
                k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
            })
        });
        let body = if is_chunked {
            let mut raw = request[hdr_end..].to_vec();
            let mut decoded = Vec::new();
            let mut cursor = 0usize;
            loop {
                // 定位十六进制块长度行的 `\r\n` 边界；不够时继续异步从 monoio TcpStream 读入。
                let line_end = loop {
                    if let Some(pos) = raw[cursor..].windows(2).position(|w| w == b"\r\n") {
                        break cursor + pos;
                    }
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                    if raw.len() > MAX_HTTP_BODY + 65_536 {
                        return;
                    }
                };
                // 忽略分号后的 chunk-ext，按 16 进制解析当前块字节数；读到 0 表示流结束。
                let size_str = std::str::from_utf8(&raw[cursor..line_end])
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim();
                let Ok(chunk_len) = usize::from_str_radix(size_str, 16) else {
                    return;
                };
                cursor = line_end + 2;
                if chunk_len == 0 {
                    break;
                }
                // 防 OOM 护栏：累计解码超过 16 MiB 立刻回 413 Payload Too Large 并断开。
                if decoded.len().saturating_add(chunk_len) > MAX_HTTP_BODY {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                .to_vec(),
                        )
                        .await;
                    return;
                }
                let needed = cursor + chunk_len + 2;
                while raw.len() < needed {
                    let (res, b) = stream.read(buf).await;
                    buf = b;
                    match res {
                        Ok(0) | Err(_) => return,
                        Ok(n) => raw.extend_from_slice(&buf[..n]),
                    }
                }
                decoded.extend_from_slice(&raw[cursor..cursor + chunk_len]);
                cursor += chunk_len + 2;
            }
            decoded
        } else { ... };
```

### 片段 7：递归下降 PromQL AST（`PromExpr`）与 `histogram_quantile` 分位数插值

**源码位置**：`src/timeseries/http.rs:L1303-L1411` & `L1323-L1375`

```rust
// --- 1. 强类型递归 PromQL AST（src/timeseries/http.rs） ---
// Rust 枚举（Tagged Union）要求编译期已知大小，因此递归子节点必须用堆指针 `Box<PromExpr>` 间接存放；
// 这样单套 AST 即可无限制组合子查询、二元算术、by/without 聚合、topk 与 histogram_quantile。
#[derive(Debug, Clone)]
enum PromExpr {
    Scalar(f64),
    VectorSelector {
        filters: Vec<LabelFilter>,
        offset_ms: u64,
    },
    MatrixSelector {
        filters: Vec<LabelFilter>,
        range_ms: u64,
        offset_ms: u64,
    },
    Subquery {
        expr: Box<PromExpr>,
        range_ms: u64,
        step_ms: u64,
        offset_ms: u64,
    },
    RangeCall {
        kind: RangeFn,
        arg: Box<PromExpr>,
    },
    Aggregate {
        agg: Aggregation,
        modifier: GroupModifier, // By(Vec<String>) | Without(Vec<String>)
        expr: Box<PromExpr>,
    },
    TopBottomK {
        is_top: bool,
        k: usize,
        modifier: GroupModifier,
        expr: Box<PromExpr>,
    },
    HistogramQuantile {
        phi: Box<PromExpr>,
        expr: Box<PromExpr>,
    },
    Binary {
        op: BinOp,
        lhs: Box<PromExpr>,
        rhs: Box<PromExpr>,
    },
}

// --- 2. 标准 Prometheus 直方图分位数插值（src/timeseries/http.rs） ---
fn compute_histogram_quantile(phi: f64, buckets: &mut [(f64, f64)]) -> f64 {
    if phi.is_nan() { return f64::NAN; }
    if phi < 0.0 { return f64::NEG_INFINITY; }
    if phi > 1.0 { return f64::INFINITY; }
    if buckets.len() < 2 { return f64::NAN; }
    // `f64::total_cmp` 提供全序比较（含 +Inf），避免直接用 `partial_cmp().unwrap()` 遇到 NaN 时 panic。
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let last_bound = buckets[buckets.len() - 1].0;
    // Prometheus 规范要求直方图最大桶必须是 `+Inf`，否则返回 NaN。
    if !last_bound.is_infinite() || last_bound.is_sign_negative() {
        return f64::NAN;
    }
    // 因抓取抖动或 rate 外推可能出现轻微非单调，先强制修正为单调非递减累计桶。
    for i in 1..buckets.len() {
        if buckets[i].1 < buckets[i - 1].1 {
            buckets[i].1 = buckets[i - 1].1;
        }
    }
    let total = buckets[buckets.len() - 1].1;
    if total == 0.0 || total.is_nan() {
        return f64::NAN;
    }
    let rank = phi * total;
    let b = buckets[..buckets.len() - 1]
        .iter()
        .position(|(_, count)| *count >= rank)
        .unwrap_or(buckets.len() - 1);
    if b == buckets.len() - 1 {
        return buckets[buckets.len() - 2].0;
    }
    if b == 0 && buckets[0].0 <= 0.0 {
        return buckets[0].0;
    }
    let mut bucket_start = 0.0f64;
    let bucket_end = buckets[b].0;
    let mut count = buckets[b].1;
    let mut adj_rank = rank;
    if b > 0 {
        bucket_start = buckets[b - 1].0;
        count -= buckets[b - 1].1;
        adj_rank -= buckets[b - 1].1;
    }
    if count <= 0.0 {
        return bucket_start;
    }
    // 在命中的有限桶 [bucket_start, bucket_end] 内做线性插值。
    bucket_start + (bucket_end - bucket_start) * (adj_rank / count)
}
```

### 片段 8：纯 Rust OTLP gRPC 服务器（HTTP/2 h2c 帧循环、gRPC 分发与 HPACK Huffman Trie）

**源码位置**：`src/observability/grpc.rs:L208-L469` & `L776-L826`（节选）

```rust
// --- 1. 不依赖外部库的 HTTP/2 h2c 帧状态机（src/observability/grpc.rs 节选） ---
async fn handle_h2_connection(base_port: u16, mut stream: monoio::net::TcpStream) {
    use monoio::io::AsyncWriteRentExt;
    let mut tmp = Vec::with_capacity(256);
    // 校验 24 字节 HTTP/2 客户端连接序言 "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"。
    if read_exact_h2(&mut stream, H2_PREFACE.len(), &mut tmp).await.is_err()
        || tmp.as_slice() != H2_PREFACE
    {
        return;
    }
    // 回发初始 SETTINGS 与 +16 MiB 连接级 WINDOW_UPDATE，放宽 OTel Collector 批量推送流控。
    let mut init = build_h2_frame(0x04, 0x00, 0, &[]);
    let wu = (16u32 * 1024 * 1024).to_be_bytes();
    init.extend_from_slice(&build_h2_frame(0x08, 0x00, 0, &wu));
    if stream.write_all(init).await.0.is_err() {
        return;
    }

    let mut streams: HashMap<u32, H2Stream> = HashMap::new();
    let mut dyn_table: VecDeque<(String, String)> = VecDeque::new();
    loop {
        if read_exact_h2(&mut stream, 9, &mut hdr_buf).await.is_err() {
            break;
        }
        // RFC 9113 9 字节帧头：[24b 长度][8b 类型][8b 标志][1b 保留 + 31b stream_id]。
        let len =
            ((hdr_buf[0] as usize) << 16) | ((hdr_buf[1] as usize) << 8) | (hdr_buf[2] as usize);
        let ftype = hdr_buf[3];
        let flags = hdr_buf[4];
        let stream_id =
            u32::from_be_bytes([hdr_buf[5], hdr_buf[6], hdr_buf[7], hdr_buf[8]]) & 0x7fff_ffff;
        ...
        match ftype {
            0x04 => { /* SETTINGS：非 ACK 帧立即回发 SETTINGS ACK */ }
            0x06 => { /* PING：原样回发 8 字节载荷保持长连接保活 */ }
            0x07 => break, // GOAWAY
            0x01 if stream_id > 0 => {
                // HEADERS：经 HPACK 解码提取 `:path`（如 /opentelemetry.proto.collector.trace.v1.TraceService/Export）。
                let headers = decode_hpack_headers(slice, &mut dyn_table);
                ...
            }
            0x00 if stream_id > 0 => {
                // DATA：累积 gRPC 帧体，同时回发连接级+流级 WINDOW_UPDATE；收到 END_STREAM(0x01) 立刻分发。
                if let Some(st) = streams.get_mut(&stream_id) {
                    st.data.extend_from_slice(slice);
                }
                if (flags & 0x01) != 0 && let Some(st) = streams.remove(&stream_id) {
                    let resp = dispatch_grpc_request(base_port, stream_id, &st.path, &st.data);
                    if stream.write_all(resp).await.0.is_err() { break; }
                }
            }
            _ => {}
        }
    }
}

// --- 2. gRPC 5 字节长度前缀拆包、按需 gzip 解压与路由（src/observability/grpc.rs） ---
fn dispatch_grpc_request(base_port: u16, stream_id: u32, path: &str, data: &[u8]) -> Vec<u8> {
    let mut grpc_status = "0";
    let mut pos = 0usize;
    while pos + 5 <= data.len() {
        // gRPC 帧头：1 字节压缩标志（1=gzip）+ 4 字节大端消息长度。
        let compressed = data[pos];
        let msg_len =
            u32::from_be_bytes([data[pos + 1], data[pos + 2], data[pos + 3], data[pos + 4]])
                as usize;
        pos += 5;
        let raw_msg = &data[pos..pos + msg_len];
        pos += msg_len;

        let decompressed;
        let msg: &[u8] = if compressed == 1 {
            let mut dec = flate2::read::GzDecoder::new(raw_msg);
            let mut out = Vec::with_capacity(raw_msg.len() * 4);
            if dec.read_to_end(&mut out).is_err() {
                grpc_status = "3";
                break;
            }
            decompressed = out;
            &decompressed
        } else {
            raw_msg
        };

        // 直接复用 HTTP 通道的 OTLP Protobuf 解析器入库，Traces/Logs/Metrics 三路合一。
        let res = if path.contains("TraceService/Export") {
            super::http::ingest_otlp_traces_pb(msg, base_port)
        } else if path.contains("LogsService/Export") {
            super::http::ingest_otlp_logs_pb(msg, base_port)
        } else if path.contains("MetricsService/Export") {
            super::http::ingest_otlp_metrics_pb(msg, base_port)
        } else {
            Err("unimplemented gRPC service".to_string())
        };
        ...
    }
    ...
}

// --- 3. OnceLock 懒构建 HPACK Huffman Trie 与逐位解码（src/observability/grpc.rs） ---
fn huffman_trie() -> &'static [HuffNode] {
    // 首次解码时将 RFC 7541 ASCII 码表展开为紧凑扁平数组 Trie（u16 下标代替指针），之后全局复用，不再拷贝。
    static TRIE: OnceLock<Vec<HuffNode>> = OnceLock::new();
    TRIE.get_or_init(|| {
        let mut nodes = vec![HuffNode { sym: None, children: [0, 0] }];
        for &(sym, code, bits) in HPACK_HUFFMAN_ASCII {
            let mut cur = 0usize;
            for i in (0..bits).rev() {
                let bit = ((code >> i) & 1) as usize;
                let next = nodes[cur].children[bit] as usize;
                if next == 0 {
                    let id = nodes.len() as u16;
                    nodes.push(HuffNode { sym: None, children: [0, 0] });
                    nodes[cur].children[bit] = id;
                    cur = id as usize;
                } else {
                    cur = next;
                }
            }
            nodes[cur].sym = Some(sym);
        }
        nodes
    })
}

fn hpack_huffman_decode(data: &[u8]) -> Option<Vec<u8>> {
    let trie = huffman_trie();
    let mut out = Vec::with_capacity(data.len() * 2);
    let mut cur = 0usize;
    for &byte in data {
        for i in (0..8).rev() {
            let bit = ((byte >> i) & 1) as usize;
            let next = trie[cur].children[bit] as usize;
            if next == 0 {
                // 尾部全 1 填充位为合法 EOS，直接结束返回解码字节。
                return Some(out);
            }
            cur = next;
            if let Some(sym) = trie[cur].sym {
                out.push(sym);
                cur = 0;
            }
        }
    }
    Some(out)
}
```

### 片段 9：Loki Snappy Protobuf / LogQL 词元倒排索引与 TraceQL + RED/Service Graph 自动派生

**源码位置**：`src/observability/http.rs:L738-L790` & `src/observability/mod.rs:L229-L235, L671-L767, L1022-L1066`（节选）

```rust
// --- 1. Loki Snappy Protobuf 推送解析（src/observability/http.rs 节选） ---
pub fn ingest_loki_push_pb(body: &[u8], base_port: u16) -> Result<usize, String> {
    // Promtail/Alloy 默认发 Snappy 块压缩的 logproto.PushRequest；解压失败时优雅回退为原始 Protobuf。
    let raw = snappy_decode_block(body).unwrap_or_else(|_| body.to_vec());
    let mut r = OtlpPb::new(&raw);
    ...
    // 复用 OtlpPb 游标（不拷贝数据）解出 Stream{ labels, entries: [{ Timestamp{seconds, nanos}, line }] }。
    ts_ns = secs.saturating_mul(1_000_000_000).saturating_add(nanos);
    ...
}

// --- 2. 日志词元倒排索引写入与 O(1) 定位加速（src/observability/mod.rs） ---
// 写入时为日志正文分词，把单调递增序号 seq 压入对应词元的倒排队列（单词元限长 4096 防内存膨胀）。
let seq = self.next_log_seq;
self.next_log_seq = self.next_log_seq.wrapping_add(1).max(1);
for tok in extract_log_tokens(&log.body) {
    let list = self.token_index.entry(tok).or_default();
    list.push_back(seq);
    if list.len() > 4096 {
        list.pop_front();
    }
}
...
// 查询端：当 `|= "..."` 过滤词是单个干净词元时，直接查 token_index 并用 `seq - first_seq` O(1) 索引环形缓冲！
let index_tok = needle.as_deref().filter(|n| {
    n.len() >= 3 && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
});
if let Some(tok) = index_tok {
    let Some(postings) = sh.token_index.get(tok) else { continue; };
    let Some(&(first_seq, _)) = sh.recent_logs.front() else { continue; };
    for &seq in postings.iter().rev() {
        if seq < first_seq { break; }
        let offset = (seq - first_seq) as usize;
        if let Some((s, l)) = sh.recent_logs.get(offset)
            && *s == seq
            && log_matches(l, filters, needle.as_deref(), start_ns, end_ns)
        {
            out.push(l.clone());
            if out.len() >= limit.max(1) { break; }
        }
    }
    continue;
}

// --- 3. Span 写入自动派生 RED 直方图与 Service Graph 边指标（src/observability/mod.rs 节选） ---
fn record_span_red_metrics(base_port: u16, span: &SpanRecord, parent_service: Option<&str>) {
    const BUCKETS_MS: &[f64] = &[5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 5000.0];
    let ts_ms = (span.end_ns.max(span.start_ns) / 1_000_000).max(1);
    let dur_ms = (span.duration_ns() as f64) / 1_000_000.0;
    // 1) 调用计数：traces_spanmetrics_calls_total{service, operation, status_code}
    // 2) 累计延迟直方图桶（9 档 + "+Inf"）：traces_spanmetrics_duration_milliseconds_bucket{service, operation, le}
    for &b in BUCKETS_MS {
        let le_str = format!("{}", b as u64);
        let bkey = format!("traces_spanmetrics_duration_milliseconds_bucket|{}|{}|{}", svc, op, le_str);
        let bval = if dur_ms <= b {
            inc_red_counter(&bkey) as f64
        } else {
            let map = RED_COUNTERS.get_or_init(|| parking_lot::Mutex::new(HashMap::new()));
            *map.lock().get(&bkey).unwrap_or(&0) as f64
        };
        ...
        crate::timeseries::ingest_labeled_sample(base_port, &bkey, ts_ms, bval, 0, &blabels);
    }
    // 3) 跨服务调用边指标：当同分片中存在父 Span 时自动记录 client -> server 依赖边。
    if let Some(client_svc) = parent_service {
        let sg_key = format!("traces_service_graph_request_total|{}|{}", client_svc, svc);
        let sg_val = inc_red_counter(&sg_key) as f64;
        ...
        crate::timeseries::ingest_labeled_sample(base_port, &sg_key, ts_ms, sg_val, 0, &sg_labels);
    }
}
```

### 片段 10：`should_keep_trace_tail` 与 `append_matching_cold_logs` — Trace 尾部采样与 512-bit Bloom 混合冷热 LogQL

**源码位置**：`src/observability/mod.rs:L175-L201`

```rust
pub fn should_keep_trace_tail(trace_id: &str, spans: &[SpanRecord]) -> bool {
    let rate_pct = obs_tail_sample_rate_pct();
    if rate_pct >= 100 {
        return true;
    }
    let slow_threshold_ns = obs_tail_slow_threshold_ms().saturating_mul(1_000_000);
    let mut min_start = u64::MAX;
    let mut max_end = 0u64;
    for s in spans {
        // 只要整条链路上出现任意 ERROR Span 或慢 Span，即刻 100% 保留。
        if s.status.eq_ignore_ascii_case("ERROR") {
            return true;
        }
        if s.duration_ns() >= slow_threshold_ns {
            return true;
        }
        if s.start_ns > 0 {
            min_start = min_start.min(s.start_ns);
        }
        max_end = max_end.max(s.end_ns);
    }
    if min_start != u64::MAX && max_end.saturating_sub(min_start) >= slow_threshold_ns {
        return true;
    }
    if rate_pct == 0 {
        return false;
    }
    // 健康 Trace 按 trace_id 确定性哈希采样，保证同链路所有 Span 决策一致。
    (xxhash_rust::xxh3::xxh3_64(trace_id.as_bytes()) % 100) < rate_pct as u64
}
```

**源码位置**：`src/observability/mod.rs:L2200-L2236`

```rust
    let matching_paths: Vec<PathBuf> = {
        let segs = eng.cold_log_segments.read();
        if segs.is_empty() {
            return;
        }
        segs.iter()
            .filter(|seg| {
                // 三级零 I/O 剪枝：时间窗 -> 服务集合 -> 512-bit 词元 Bloom 过滤器。
                if seg.max_ts_ns < start_ns || seg.min_ts_ns > end_ns {
                    return false;
                }
                if let Some(svc) = req_service
                    && !seg.services.contains(svc)
                {
                    return false;
                }
                if let Some(tok) = index_tok
                    && !bloom_may_contain(&seg.token_bloom, tok)
                {
                    return false;
                }
                true
            })
            .map(|seg| seg.path.clone())
            .collect()
    };

    for path in matching_paths {
        let Ok(raw) = std::fs::read(&path) else {
            continue;
        };
        OBS_COLD_PARQUET_READS_TOTAL.fetch_add(1, Ordering::Relaxed);
        let Ok(decoded) = crate::parquet_export::read_logs_from_parquet(&raw) else {
            continue;
        };
        for l in decoded {
            if log_matches(&l, filters, needle_lower, start_ns, end_ns) {
                out.push(l);
            }
        }
    }
```

### 片段 11：`file_may_match_predicate` 与 `execute_datafusion_sql` — 湖仓 Min/Max 裁剪与隔离 DataFusion 执行

**源码位置**：`src/lakehouse.rs:L811-L877`

```rust
pub fn file_may_match_predicate(file: &DataFileMeta, pred: &Predicate) -> bool {
    match pred {
        Predicate::And(a, b) => {
            file_may_match_predicate(file, a) && file_may_match_predicate(file, b)
        }
        Predicate::Or(a, b) => {
            file_may_match_predicate(file, a) || file_may_match_predicate(file, b)
        }
        Predicate::IsNull { .. } => true,
        Predicate::Cmp { col, op, val } => {
            let min_v = lookup_ci(&file.min_values, col);
            let max_v = lookup_ci(&file.max_values, col);
            match op {
                CmpOp::Eq => {
                    if let Some(mn) = min_v
                        && val.cmp_value(mn) == Some(std::cmp::Ordering::Less)
                    {
                        return false;
                    }
                    if let Some(mx) = max_v
                        && val.cmp_value(mx) == Some(std::cmp::Ordering::Greater)
                    {
                        return false;
                    }
                    true
                }
                CmpOp::Neq => {
                    if let (Some(mn), Some(mx)) = (min_v, max_v)
                        && mn.eq_value(mx)
                        && mn.eq_value(val)
                    {
                        return false;
                    }
                    true
                }
                // ... 其余 Lt/Lte/Gt/Gte 分支同理基于 min_v/max_v 裁剪
```

**源码位置**：`src/lakehouse_sql.rs:L125-L167`

```rust
pub fn execute_datafusion_sql(
    sql: &str,
    snapshot_id: u64,
    tables: &[TableInput],
    files_total: usize,
    files_pruned: usize,
) -> Result<QueryResult, String> {
    let sql_owned = sql.to_string();
    let rt = sql_runtime();

    rt.block_on(async move {
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(
                DATAFUSION_MEMORY_LIMIT_BYTES,
            )))
            .build_arc()
            .map_err(|e| format!("DataFusion RuntimeEnv init failed: {}", e))?;

        let config = SessionConfig::new().with_target_partitions(DATAFUSION_WORKER_THREADS);
        let ctx = SessionContext::new_with_config_rt(config, runtime_env);

        let mut files_scanned = 0usize;

        for tbl in tables {
            if !tbl.in_memory_files.is_empty() {
                // Decode L3-cached Parquet bytes (works for HTTP/REST Catalog & any codec)
                let mut schema_opt = None;
                let mut batches: Vec<RecordBatch> = Vec::new();
                for raw in &tbl.in_memory_files {
                    let bytes = Bytes::copy_from_slice(raw.as_slice());
                    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
                        .map_err(|e| format!("Parquet reader init failed: {}", e))?;
                    if schema_opt.is_none() {
                        schema_opt = Some(builder.schema().clone());
                    }
                    let reader = builder
                        .build()
                        .map_err(|e| format!("Parquet reader build failed: {}", e))?;
                    for batch in reader {
                        let b = batch.map_err(|e| format!("Parquet batch decode failed: {}", e))?;
                        batches.push(b);
                    }
                    files_scanned += 1;
                }
                // ... 注册 MemTable 并执行完整 SQL（支持多表 JOIN 与 WITH CTE）
```

### 片段 10：`ColdParquetSpanSegment` 与 `ColdParquetTsSegment` — Traces 与 TSDB Metrics 的 GZIP Parquet 对称冷分层

在冷日志 Parquet 分层基础上，Rudis 把同一套 **GZIP Apache Parquet v1 + 512-bit Bloom Filter 剪枝 + 透明冷热混合查询** 对称推广到 Traces 与 TSDB Metrics：`ColdParquetSpanSegment` 用 `trace_id_bloom` / `service_bloom` 加速 `get_trace_spans` 与 `search_traces_traceql`；`ColdParquetTsSegment` 用 `series_bloom` 配合 `merge_hot_and_cold_samples` 让 `TS.RANGE`、`TS.MRANGE` 与 PromQL 无缝跨越热 Gorilla 内存与冷 Parquet 段。

**源码位置**：`src/observability/mod.rs:L204-L258`

```rust
#[derive(Debug, Clone)]
pub struct ColdParquetSpanSegment {
    pub path: PathBuf,
    pub min_ts_ns: u64,
    pub max_ts_ns: u64,
    pub span_count: usize,
    pub compressed_bytes: usize,
    pub trace_id_bloom: [u64; 8],
    pub service_bloom: [u64; 8],
}
```

**源码位置**：`src/observability/mod.rs:L1583-L1635`

```rust
fn append_matching_cold_spans_for_trace(
    eng: &ObsEngine,
    trace_id: &str,
    out: &mut Vec<SpanRecord>,
) {
    let mut seen_span_ids: HashSet<String> = out
        .iter()
        .filter(|s| !s.span_id.is_empty())
        .map(|s| s.span_id.clone())
        .collect();

    // 1. Check any evicted spans still buffered in `pending_cold_spans` (zero visibility gap).
    {
        let pending = eng.pending_cold_spans.lock();
        if !pending.is_empty() {
            for s in pending.iter() {
                if s.trace_id == trace_id
                    && (s.span_id.is_empty() || seen_span_ids.insert(s.span_id.clone()))
                {
                    out.push(s.clone());
                }
            }
        }
    }

    // 2. Prune `cold_span_segments` by 512-bit `trace_id_bloom` before touching disk.
    let matching_paths: Vec<PathBuf> = {
        let segs = eng.cold_span_segments.read();
        if segs.is_empty() {
            return;
        }
        let mut paths = Vec::new();
        for seg in segs.iter() {
            if !bloom_may_contain(&seg.trace_id_bloom, trace_id) {
                OBS_COLD_SPAN_BLOOM_PRUNED_TOTAL.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            paths.push(seg.path.clone());
        }
        paths
    };
```

**源码位置**：`src/timeseries/mod.rs:L105-L125`

```rust
#[derive(Debug, Clone)]
pub struct ColdParquetTsSegment {
    pub path: PathBuf,
    pub min_ts_ms: u64,
    pub max_ts_ms: u64,
    pub sample_count: usize,
    pub compressed_bytes: usize,
    pub series_bloom: [u64; 8],
}
```

**源码位置**：`src/timeseries/mod.rs:L1717-L1730`

```rust
fn merge_hot_and_cold_samples(hot: Vec<Sample>, cold: Vec<Sample>) -> Vec<Sample> {
    if cold.is_empty() {
        return hot;
    }
    let mut merged: BTreeMap<u64, f64> = BTreeMap::new();
    for s in cold {
        merged.insert(s.ts_ms, s.value);
    }
    for s in hot {
        merged.insert(s.ts_ms, s.value);
    }
    merged
        .into_iter()
        .map(|(ts_ms, value)| Sample { ts_ms, value })
        .collect()
}
```

---

## 三、动手验证

```bash
# 1. 运行 TSDB v2 单元测试（Gorilla 位压缩往返、倒排标签索引、Top-K 基数诊断、流式降采样规则、WAL 恢复、Snappy/PromQL/InfluxDB）
cargo test --lib timeseries::

# 2. 运行统一可观测性单元测试（Span+Log 同分片共置、64 KiB WAL 恢复、OBSB 归档、GZIP Parquet 冷分层与 Bloom 剪枝、Trace 尾部采样、OTLP Protobuf/Gzip）
cargo test --lib observability::
cargo test --lib parquet_export::tests

# 3. 运行 TSDB v2 与统一可观测性端到端集成测试
cargo test --test e2e_timeseries
cargo test --test e2e_observability

# 4. 运行 Lakehouse 查询加速器（Stage 1 原生 + Stage 2 DataFusion SQL）测试
cargo test --lib lakehouse::
cargo test --test e2e_lakehouse
cargo test --features lakehouse-sql --test e2e_lakehouse
```

---

下一章：[第 12 章：跨核事务、Pub/Sub、零自旋阻塞与安全治理](12-transactions-pubsub-blocking-and-security.md)
