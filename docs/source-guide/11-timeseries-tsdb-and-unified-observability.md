# 第 11 章：原生时序引擎（TSDB v2）与三合一统一可观测性（Metrics / Logs / Traces）

> **本章阅读目标**：先用纯文字把 Rudis 原生时序引擎（`src/timeseries/`，含完整递归下降 PromQL AST）和三合一统一可观测性引擎（`src/observability/` + `src/telemetry.rs`，含纯 Rust OTLP gRPC HTTP/2 服务器、Loki Snappy Protobuf / LogQL 流水线 + 词元倒排索引、TraceQL 与自动 RED/服务依赖图指标）的架构设计、数据分区与完整读写归档链路彻底讲清楚，再精选 9 段最核心的真实源码，通过行内中文注释把 Gorilla 位压缩、倒排标签索引、PromQL AST、HTTP/2 HPACK Huffman 解码、64 KiB 缓冲 WAL、零依赖 OTLP 解码与三合一关联查询以及关键 Rust 语法一并讲透。
>
> **涉及源码**：
> - `src/timeseries/gorilla.rs`（343 行）：纯 Rust `BitWriter`/`BitReader`、Gorilla Delta-of-Delta 时间戳编码与 IEEE-754 `f64` XOR 有效位窗口压缩
> - `src/timeseries/mod.rs`（1,858 行）：32 分片锁条带存储（`TsEngine`）、倒排标签索引（`InvertedLabelIndex`）、流式降采样聚合规则（`CompactionRule`）、二进制 `TSCH` WAL 持久化与 S3 冷块透明回源
> - `src/timeseries/http.rs`（2,025 行）：零外部依赖 Snappy 解压、Prometheus Remote Write、InfluxDB Line Protocol 与递归下降 PromQL AST（`PromExpr`、`histogram_quantile`、二元运算、`by`/`without`、`topk`/`bottomk`、`offset` 与子查询，CNCF PromQL 类别覆盖 23/23）
> - `src/observability/mod.rs`（1,196 行）：`hash(trace_id) % 32` Span+Log 同分片共置、日志词元倒排索引（`token_index`）、Span 写入自动派生 RED/服务依赖图指标（`record_span_red_metrics`）、64 KiB `BufWriter` 二进制 `OBSS`/`OBSL` WAL、TTL 保留期 GC、`OBSB` S3 冷 Trace 归档包与透明冷读回源、三合一关联查询 `correlate_by_trace_id_for_port`
> - `src/observability/http.rs`（1,694 行）& `src/telemetry.rs`（`Transfer-Encoding: chunked` 解码）：纯 Rust `OtlpPb` Protobuf 线协议解码、`flate2` gzip 解压、OTLP/HTTP、Loki Snappy Protobuf 推送（`ingest_loki_push_pb`）、LogQL 流水线、Tempo TraceQL（`parse_traceql`）与 `/api/v1/correlate` 接口
> - `src/observability/grpc.rs`（616 行）：零外部 `tonic`/`h2`/`prost` 依赖的纯 Rust OTLP gRPC 服务器（HTTP/2 h2c 帧状态机 + HPACK 动态表与 `OnceLock` Huffman Trie 解码 + gRPC 5 字节帧与 gzip 解压）

---

## 一、文件职责与完整流程

在传统监控栈中，Metrics（Prometheus/VictoriaMetrics）、Logs（Loki/Elasticsearch）和 Traces（Tempo/Jaeger）往往拆成三套独立集群，故障排查时只能靠人工跨系统拼凑时间窗与 `trace_id`。Rudis 在同一进程内用纯原生 Rust 实现了共享标签与时间底座的 **TSDB v2** 与 **Unified Observability**，无需引入任何外部 OLAP 或独立存储运行时。

### 1. `src/timeseries/`（TSDB v2）做了什么？

TSDB v2 同时服务于 Redis `TS.*` 命令、Rudis 自身秒级健康监控以及开源 Prometheus/InfluxDB 生态，完整执行链路分为六个环节：

1. **32 分片锁条带并行写入（`TsEngine`）**：全局单例 `ENGINE`（通过 `OnceLock<TsEngine>` 懒初始化）内部固定划分为 `TS_SHARDS = 32` 个 `RwLock<TsShard>` 分片。写入一条样本 `(key, ts_ms, value)` 时，先用 `hash_key(key) & 31` 定位目标分片并只获取该分片的写锁，避免全局单锁瓶颈。
2. **有序活跃缓冲与 Gorilla 位压缩封块（`Series::push` + `gorilla.rs`）**：每条时间线维护一个活跃切片 `active: Vec<Sample>` 和一个不可变压缩块队列 `sealed_chunks: VecDeque<SealedTsChunk>`。顺序写入直接 `push`，乱序写入通过 `binary_search_by_key` 保持时间戳严格递增（同时间戳则覆盖）。当 `active` 攒满 `CHUNK_SAMPLES = 256` 个点时，立刻调用 `gorilla::encode_chunk` 封成紧凑字节块并清空 `active`：
   - **时间戳 Delta-of-Delta 编码**：第 0 个点写完整 64 位时间戳，第 1 个点写 64 位差值，后续每个点计算二阶差分 `dod = delta - prev_delta`；固定采样间隔下 `dod == 0`，仅需写 **1 bit**（`0`），小抖动按 `[-63, 64]`/`[-255, 256]`/`[-2047, 2048]` 分别编码为 9/12/16 bit。
   - **浮点值 IEEE-754 XOR 编码**：将 `f64` 按原位转成 `u64` 与前值异或；值不变时 `xor == 0` 仅写 **1 bit**；值缓变时复用上一个样本的前导零/尾随零窗口，只写中间有效位，将原本 16 B/sample 的原始样本压缩至 **1.3–2.2 B/sample**（8×–12× 压缩率）。
3. **流式降采样聚合（`CompactionRule`）**：每条源时间线可挂载多条 `TS.CREATERULE` 规则（支持 `Avg`/`Sum`/`Min`/`Max`/`First`/`Last`/`Count`）。每次 `Series::push` 时顺手推进当前时间桶累加器；一旦新样本跨入下一个 `bucket_ms` 桶，立刻闭合旧桶并把聚合结果递归写入目标降采样时间线，全程流式 O(1) 内存、无需事后全量扫表。
4. **倒排标签索引（`InvertedLabelIndex`）**：新时间线首次创建时，将其所有标签 `(k, v)` 登记到倒排表 `by_pair: HashMap<(String, String), BTreeSet<String>>` 和键表 `by_key: HashMap<String, BTreeSet<String>>`。查询 `TS.MRANGE` / PromQL 时，先对所有正向过滤条件（`Eq`、`Exists`、`RegexMatch`）做 `BTreeSet` 倒排交集，把候选集合迅速收窄到 O(matched)，再剔除负向条件（`Neq`、`NotExists`、`RegexNotMatch`）。
5. **二进制 `TSCH` WAL 持久化与 S3 冷块回源**：每次封出新 Gorilla 块且开启持久化时，加轻量写入锁把带 `b"TSCH"` 魔数的完整块帧追加到 `rudis_ts_wal_{port}.log`；服务重启时 `recover_ts_wal` 顺序回放恢复内存块与倒排索引。历史块归档至 S3 后可释放本地 `chunk.bytes`，查询范围命中的冷块会在 `collect_range_with_port` 内透明调用 `s3::get_chunk_from_s3` 拉回并实时解压，调用方零感知。
6. **开源协议 HTTP 适配与完整递归下降 PromQL AST（`src/timeseries/http.rs`）**：内建纯 Rust Snappy 解压与 Protobuf 线协议解析器，原生承接 Prometheus Remote Write（`POST /api/v1/write`）、InfluxDB Line Protocol（`POST /api/v2/write`、`/write`）以及 PromQL 瞬时/区间查询（`GET /api/v1/query`、`/api/v1/query_range`、`/api/v1/labels`、`/api/v1/series`）。PromQL 引擎采用手写递归下降解析器将表达式编译为强类型 `PromExpr` AST，支持嵌套任意层级的：
   - 向量/区间选择器与时间偏移（`offset 5m`）；
   - 子查询（`rate(http_requests_total[5m])[30m:1m]`）；
   - 全套区间函数与聚合算子，配合 `by (...)` / `without (...)` 分组修饰符以及 `topk(k, ...)` / `bottomk(k, ...)`；
   - 带 `+Inf` 边界校验、单调累计修正与桶内线性插值的 `histogram_quantile(phi, expr)`；
   - 遵循运算符优先级的二元算术运算（`+`/`-`/`*`/`/`，支持标量-标量、向量-标量及按标签匹配对齐的向量-向量运算）。
   这套纯 Rust AST 求值器在 CNCF PromQL 基准测试的 **23 个查询类别中达成 23/23（100%）覆盖**。

### 2. `src/observability/`（三合一统一可观测性）做了什么？

可观测性引擎把 Traces、Logs 与上面的 Metrics TSDB 无缝融为一体，核心流程分为五个环节：

1. **`hash(trace_id) % 32` 同分片共置（`ObsEngine`）**：全局 `OBS_ENGINE` 同样划分为 `OBS_SHARDS = 32` 个 `RwLock<ObsShard>` 分片。所有 Span 和携带 `trace_id` 的 Log 都按 `hash_key(trace_id) & 31` 落入**同一个 `ObsShard`** 的 `traces` 与 `trace_logs` 两张哈希表。这种共置设计带来双重收益：
   - 写入侧：随机 UUID `trace_id` 天然把流量均匀打散到 32 个分片，彻底消除热门服务写入热点；
   - 查询侧：按 `trace_id` 拉取完整调用树 + 全部关联日志只需**单分片、零跨核、一次读锁**。不带 `trace_id` 的独立日志则按 `hash(service) % 32` 散列存入 `recent_logs` 有界环形缓冲。
2. **64 KiB `BufWriter` 持久二进制 WAL**：开启观测持久化后，`OBS_WALS` 为每个端口维护一个长期打开的文件句柄，外包 64 KiB 的 `BufWriter<File>`，避免每条 Span/Log 都触发一次 `open` + `write` 系统调用。Span 按 `b"OBSS"` 魔数、Log 按 `b"OBSL"` 魔数写入 `rudis_obs_wal_{port}.log`，在保留完整落盘耐久性的同时把吞吐推升至百万级事件/秒；重启时 `recover_obs_wal` 顺序重放并安全忽略崩溃截断的半截尾帧。
3. **零外部依赖的 OTLP/HTTP + 纯 Rust OTLP gRPC（HTTP/2 h2c）双通道接入**：
   - **OTLP/HTTP（`src/telemetry.rs` + `src/observability/http.rs`）**：OpenTelemetry Collector 推送 HTTP 批次时按三层流水线处理——传输层解析 `Transfer-Encoding: chunked`（附 16 MiB 防打爆上限，超限回 `413`）；压缩层对 `Content-Encoding: gzip` 用 `flate2::read::GzDecoder` 解压；协议层用零拷贝游标 `OtlpPb` 直接解码 OTLP Metrics/Traces/Logs Protobuf 与 JSON。
   - **纯 Rust OTLP gRPC（`src/observability/grpc.rs`）**：为了在 `monoio` 运行时中支持标准 4317 端口的 OTLP gRPC 而不引入 `tonic`/`h2`/`prost` 依赖树，`src/observability/grpc.rs` 用约 600 行纯 Rust 实现了完整的 HTTP/2 明文（h2c）服务端：校验 24 字节连接序言后发送 `SETTINGS` + 16 MiB `WINDOW_UPDATE`，循环处理 `SETTINGS`/`PING`/`GOAWAY`/`HEADERS`/`DATA` 帧并实时回送流级与连接级流控窗口；内置 HPACK 静态表、动态表与基于 `OnceLock` 懒构建的 RFC 7541 Huffman Trie 解码器；收到 `END_STREAM` 后按 gRPC 5 字节长度前缀帧（`[compressed_flag: 1B][len: 4B BE]`）拆包、按需 gzip 解压，再直接复用 `ingest_otlp_{traces,logs,metrics}_pb` 入库并返回标准 `grpc-status` Trailer。
4. **Loki Snappy Protobuf 推送、LogQL 流水线与词元倒排索引（`http.rs` + `mod.rs`）**：
   - **Loki Protobuf 写入**：Promtail / Grafana Alloy 默认推送 Snappy 压缩的 `logproto.PushRequest` Protobuf，`ingest_loki_push_pb` 先尝试 `snappy_decode_block` 解压（兼容未压缩原始 Protobuf），再复用 `OtlpPb` 解出 `{labels}`、纳秒 `Timestamp` 与日志正文。
   - **LogQL 流水线与词元倒排索引**：查询端支持 `count_over_time(...)` / `rate(...)` 指标包装，以及 `{selector} |= "err" != "debug" | json | logfmt | field="val"` 链式流水线。为了加速全文包含检索，每个 `ObsShard` 写入日志时同步分词并写入 `token_index: HashMap<String, VecDeque<u64>>`（按递增 `seq` 记录倒排链，单链限长 4096，TTL 淘汰时同步裁剪）；当查询包含单个干净词元（长度 ≥ 3 的字母/数字/`_`/`-`）时，直接查倒排链并用 `seq - first_seq` O(1) 索引定位 `recent_logs`，彻底避免全量扫描。
5. **TraceQL 检索与自动 RED / 服务依赖图指标派生（`http.rs` + `mod.rs`）**：
   - **Tempo TraceQL**：`parse_traceql` 解析 `{ resource.service.name = "checkout" && duration > 500ms && status = error && span.http.method != "GET" }` 风格的布尔合取条件，支持 `>=`/`>`/`<=`/`<`/`=`/`!=` 与纳秒时长单位换算。
   - **零配置 RED 与 Service Graph 指标**：每条 Span 写入分片后，`record_span_red_metrics` 自动向同进程 TSDB v2 写入三类标准 Prometheus 指标：调用计数 `traces_spanmetrics_calls_total{service, operation, status_code}`、9 档延迟直方图桶 + `+Inf` 桶 `traces_spanmetrics_duration_milliseconds_bucket{service, operation, le}`，以及在同分片查到父 Span 服务名时自动生成的跨服务调用边指标 `traces_service_graph_request_total{client, server}`——让 Grafana 直接用 PromQL `histogram_quantile` 画 P99 延迟与服务拓扑图，无需额外部署 SpanMetrics Connector。
6. **TTL 保留期 GC 与 `OBSB` S3 冷 Trace 归档回源**：每个分片按 `RUDIS_OBS_MAX_TRACES_PER_SHARD`（默认 8,192）和 `RUDIS_OBS_RETENTION_SECS`（默认 24 小时）淘汰过期 Trace。淘汰时 `evict_trace_and_archive` 会把该 `trace_id` 对应的全部 Span 与共置 Log 一起打包成 `b"OBSB"` 二进制包，非阻塞投递到 `s3::enqueue_obs_upload` 归档至 `obs/traces/{trace_id}.bin`，并在内存 `cold_trace_index` 记下 S3 对象键。后续查询未命中热内存时，`get_trace_and_logs_for_port` 自动查冷索引并从 S3 透明拉回解压。
7. **一键三合一关联查询（`/api/v1/correlate`）**：收到 `GET /api/v1/correlate?trace_id=...&window_pad_ms=...` 时，`correlate_by_trace_id_for_port` 先单分片零跳取出该 Trace 的全部 Span 和关联 Log（热内存或 S3 冷回源），汇总出涉及的去重服务列表 `services` 与时间包络 `[start_ms, end_ms]`，再向左右各扩宽 `window_pad_ms`（默认 30 秒），调用 TSDB 倒排索引一次性拉出这些服务在该时间窗内的全部指标序列，在单次 HTTP 响应中返回完整的「调用链 + 日志 + 指标」现场。

### 关键规格与实测指标速览

| 维度 | TSDB v2（`src/timeseries/`） | 统一可观测性（`src/observability/`） |
|---|---|---|
| 分片并行度 | 32 分片 `RwLock<TsShard>`（按 `hash(key) & 31`） | 32 分片 `RwLock<ObsShard>`（按 `hash(trace_id) & 31` 共置） |
| 核心编码 / 压缩 | Gorilla Delta-of-Delta + IEEE-754 XOR（256 点/块，1.3–2.2 B/sample，8×–12× 压缩） | 紧凑小端二进制帧（`OBSS` / `OBSL` / `OBSB`）+ OTLP/Loki Snappy & Gzip |
| 查询引擎能力 | 递归下降 `PromExpr` AST，CNCF PromQL 类别 **23/23（100%）** | LogQL 流水线 + 词元倒排索引、TraceQL、自动 RED/Service Graph、`/api/v1/correlate` |
| 持久化 WAL | `TSCH` 块级二进制 WAL（`rudis_ts_wal_{port}.log`） | 64 KiB `BufWriter` 持久流式 WAL（`rudis_obs_wal_{port}.log`，约 2.25M events/s） |
| 冷存储归档 | 封块归档 S3，`collect_range_with_port` 透明冷读 | 淘汰 Trace 打包 `OBSB` 归档 S3，`get_trace_and_logs_for_port` 透明冷读 |
| 开源协议生态 | Redis `TS.*`、Prometheus Remote Write & PromQL、InfluxDB Line Protocol | OTLP gRPC（纯 Rust HTTP/2 h2c）、OTLP/HTTP（Protobuf/JSON/Gzip/Chunked）、Loki（Snappy PB/JSON）、Tempo |

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/timeseries/gorilla.rs:L88-L190` | `encode_chunk` / `encode_xor_value` | Gorilla Delta-of-Delta 时间戳 + IEEE-754 `f64` XOR 有效位窗口压缩 |
| `src/timeseries/mod.rs:L89-L111` | `CompactionRule::observe` | 流式时间桶累加器，跨桶自动闭合产出降采样点 |
| `src/timeseries/mod.rs:L181-L303` | `Series::push` / `collect_range_with_port` | 活跃缓冲维护、256 点封块、保留期裁剪与 S3 冷块透明回源 |
| `src/timeseries/mod.rs:L493-L550` | `InvertedLabelIndex::query` | 正向标签倒排交集 + 负向/正则二次过滤 |
| `src/timeseries/mod.rs:L588-L630` | `TsEngine::upsert_sample` | 32 分片写入、新序列建倒排、WAL 持久化与降采样级联写入 |
| `src/timeseries/http.rs:L498-L540` | `PromExpr` | 递归下降 PromQL AST（选择器、子查询、`by`/`without`、`topk`、`histogram_quantile`、二元运算） |
| `src/timeseries/http.rs:L948-L1175` | `parse_promql_expr` | 按优先级递归解析 PromQL 表达式为 `PromExpr` AST |
| `src/timeseries/http.rs:L1323-L1375` | `compute_histogram_quantile` | `+Inf` 边界校验、累计单调修正与桶内线性插值分位数计算 |
| `src/observability/mod.rs:L222-L285` | `ObsShard::insert_log` / `evict_expired` | 日志写入同步构建 `token_index` 词元倒排与 TTL 过期裁剪 |
| `src/observability/mod.rs:L678-L769` | `record_span_red_metrics` | Span 写入自动派生 RED 计数/直方图桶与 Service Graph 边指标入 TSDB |
| `src/observability/mod.rs:L1031-L1063` | `query_logs`（词元倒排加速） | 单词元查 `token_index` 并用 `seq - first_seq` O(1) 定位日志 |
| `src/observability/http.rs:L26-L90` | `OtlpPb` | 零外部依赖的 Protobuf 线协议解码器（Varint/Fixed64/Bytes/Skip） |
| `src/observability/http.rs:L930-L1005` | `ingest_loki_push_pb` | Loki Snappy 压缩 `logproto.PushRequest` Protobuf 零依赖解析 |
| `src/observability/http.rs:L1118-L1220` | LogQL 流水线解析 | `count_over_time`/`rate`、`\|=`/`!=`、`\| json`/`\| logfmt` 与字段过滤 |
| `src/observability/http.rs:L1374-L1432` | `parse_traceql` | Tempo TraceQL 多条件合取过滤（服务/操作/状态/时长区间/Span 属性） |
| `src/observability/grpc.rs:L114-L295` | `handle_h2_connection` / `dispatch_grpc_request` | 纯 Rust HTTP/2 h2c 帧状态机、流控窗口维护与 gRPC 5B 帧/gzip 分发 |
| `src/observability/grpc.rs:L566-L616` | `huffman_trie` / `hpack_huffman_decode` | `OnceLock` 懒构建 RFC 7541 HPACK Huffman Trie 与逐位解码 |
| `src/telemetry.rs:L637-L695` | HTTP `chunked` 解码循环 | 增量读取十六进制分块帧并附 16 MiB 防打爆上限 |

---

## 二、核心源码精读

下面精选本章最关键的 9 段真实代码。所有算法细节与 Rust 关键语法（`OnceLock`、`RwLock`、`BufWriter`、`AtomicU64`、`BTreeSet` 集合交集、`f64::to_bits()`、位操作、递归 `Box<Enum>` AST、HTTP/2 帧状态机）均以中文注释直接写在对应代码旁。

### 片段 1：Gorilla Delta-of-Delta 时间戳 + IEEE-754 XOR 压缩

**源码位置**：`src/timeseries/gorilla.rs:L123-L190`

```rust
    // Samples 2..N：二阶差分（Delta-of-Delta）时间戳 + 浮点 XOR 压缩。
    for s in &samples[2..] {
        // 用 i128 暂存差值，彻底杜绝 u64 相减下溢或大时间跨度导致 i64 溢出。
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

        // f64::to_bits() 零成本按原位解释 IEEE-754 双精度浮点的 64 个二进制位，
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

**源码位置**：`src/timeseries/mod.rs:L493-L520`, `L570-L630` & `L270-L296`

```rust
// --- 1. 32 分片锁条带引擎与写入路径（src/timeseries/mod.rs:L570-L630） ---
struct TsEngine {
    // 固定长度数组 `[RwLock<TsShard>; 32]` 内联存放，零间接寻址；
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
        // 递归将闭合的降采样桶写入目标 rollup 时间线（分片锁已释放，绝不死锁）。
        for (dest_key, b_ts, b_val) in rollups {
            let empty = BTreeMap::new();
            self.upsert_sample(base_port, &dest_key, b_ts, b_val, 0, &empty);
        }
    }
}

// --- 2. 倒排标签索引：先正向交集、再负向裁剪（src/timeseries/mod.rs:L493-L520） ---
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

// --- 3. 范围查询中的 S3 冷块透明回源（src/timeseries/mod.rs:L270-L296） ---
pub fn collect_range_with_port(&self, base_port: u16, from_ms: u64, to_ms: u64) -> Vec<Sample> {
    let mut out = Vec::new();
    for chunk in &self.sealed_chunks {
        // 先用块头 min_ts / max_ts 做 O(1) 时间范围剪枝，不重叠的块完全不解压。
        if chunk.max_ts < from_ms || chunk.min_ts > to_ms {
            continue;
        }
        // Rust 借用技巧：先在分支外声明未初始化的 `s3_owned`，
        // 让冷读拉回的 Vec<u8> 生命周期覆盖后面的 `raw_bytes: &[u8]` 切片借用，热路径零拷贝！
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

**源码位置**：`src/observability/mod.rs:L160-L175`, `L280-L305` & `L429-L441`

```rust
// --- 1. 持久 64 KiB BufWriter 二进制 WAL（src/observability/mod.rs:L280-L305） ---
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
    // 实测吞吐可达 2.25M events/s，彻底消除每次 open/write 的内核开销。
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

// --- 2. 淘汰 Trace 时将 Span + 共置 Log 打包 `OBSB` 归档至 S3（src/observability/mod.rs:L160-L175） ---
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

// --- 3. OBSB 二进制冷归档包编码（src/observability/mod.rs:L429-L441） ---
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

**源码位置**：`src/observability/mod.rs:L730-L747` & `L884-L948`

```rust
// --- 1. 单分片同时取出 Span + Log，未命中时透明回源 S3（src/observability/mod.rs:L730-L747） ---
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

// --- 2. 统一三合一关联引擎（src/observability/mod.rs:L884-L948） ---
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

**源码位置**：`src/observability/http.rs:L26-L74` & `L1012-L1042`

```rust
// --- 1. 零外部依赖的 Protobuf 线协议零拷贝游标（src/observability/http.rs:L26-L74） ---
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
        // 直接返回指向原缓冲区的子切片 &'a [u8]，递归解析嵌套消息零堆分配。
        let s = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(s)
    }
}

// --- 2. HTTP 入口自动探测 Gzip 压缩与 Protobuf/JSON 格式（src/observability/http.rs:L1012-L1042） ---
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

**源码位置**：`src/telemetry.rs:L637-L695`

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

**源码位置**：`src/timeseries/http.rs:L498-L540` & `L1323-L1375`

```rust
// --- 1. 强类型递归 PromQL AST（src/timeseries/http.rs:L498-L540） ---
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

// --- 2. 标准 Prometheus 直方图分位数插值（src/timeseries/http.rs:L1323-L1375） ---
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

**源码位置**：`src/observability/grpc.rs:L114-L295` & `L566-L616`

```rust
// --- 1. 零外部依赖的 HTTP/2 h2c 帧状态机（src/observability/grpc.rs:L114-L246 节选） ---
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

// --- 2. gRPC 5 字节长度前缀拆包、按需 gzip 解压与路由（src/observability/grpc.rs:L252-L295） ---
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

        // 直接复用 HTTP 通道的零依赖 OTLP Protobuf 解析器入库，Traces/Logs/Metrics 三路合一。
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

// --- 3. OnceLock 懒构建 HPACK Huffman Trie 与逐位解码（src/observability/grpc.rs:L566-L616） ---
fn huffman_trie() -> &'static [HuffNode] {
    // 首次解码时将 RFC 7541 ASCII 码表展开为紧凑扁平数组 Trie（u16 下标代替指针），后续全局零拷贝复用。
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

**源码位置**：`src/observability/http.rs:L930-L976, L1374-L1432` & `src/observability/mod.rs:L229-L237, L678-L769, L1031-L1063`

```rust
// --- 1. Loki Snappy Protobuf 推送解析（src/observability/http.rs:L930-L973 节选） ---
pub fn ingest_loki_push_pb(body: &[u8], base_port: u16) -> Result<usize, String> {
    // Promtail/Alloy 默认发 Snappy 块压缩的 logproto.PushRequest；解压失败时优雅回退为原始 Protobuf。
    let raw = snappy_decode_block(body).unwrap_or_else(|_| body.to_vec());
    let mut r = OtlpPb::new(&raw);
    ...
    // 复用 OtlpPb 零拷贝游标解出 Stream{ labels, entries: [{ Timestamp{seconds, nanos}, line }] }。
    ts_ns = secs.saturating_mul(1_000_000_000).saturating_add(nanos);
    ...
}

// --- 2. 日志词元倒排索引写入与 O(1) 定位加速（src/observability/mod.rs:L229-L237 & L1032-L1062） ---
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

// --- 3. Span 写入自动派生 RED 直方图与 Service Graph 边指标（src/observability/mod.rs:L678-L769 节选） ---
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

---

## 三、验证命令

```bash
# 1. 运行 TSDB v2 单元测试（Gorilla 位压缩往返、倒排标签索引、流式降采样规则、WAL 恢复、Snappy/PromQL/InfluxDB）
cargo test --lib timeseries::

# 2. 运行统一可观测性单元测试（Span+Log 同分片共置、64 KiB WAL 恢复、OBSB 归档编解码、TTL GC、三合一关联、OTLP Protobuf/Gzip）
cargo test --lib observability::

# 3. 运行 TSDB v2 与统一可观测性端到端集成测试
cargo test --test e2e_timeseries
cargo test --test e2e_observability
```
