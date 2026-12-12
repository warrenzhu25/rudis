# 第 15 篇：可观测性三合一 — Metrics、Logs 与 Traces 同进程联动与架构取舍

*《[Rudis 内部原理](README.md)》系列第 15 篇。*

> 对照代码阅读：源码导读[第 11 章](../../source-guide/11-timeseries-tsdb-and-unified-observability.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景与核心概念扫盲

在现代微服务与云原生系统里，线上排障离不开可观测性的「三根支柱」：

1. **Metrics（指标）**：按时间聚合的数值曲线（如接口 QPS、P99 延迟、CPU 利用率），用来**发现问题**（什么时候出故障了、影响面有多大）。
2. **Traces（分布式调用链）**：一条用户请求穿过多台微服务时，每个服务内部阶段记录一个 **Span**（包含 `trace_id`、`span_id`、`parent_span_id`、起止耗时与状态），串成一棵调用树，用来**定位慢在或挂在哪个下游环节**。
3. **Logs（日志）**：离散的文本/结构化事件（如 `"payment-db connection pool exhausted"`），用来**看清具体报错原因**。

理解三合一引擎，还需要掌握两个业界标准协议概念：
- **OpenTelemetry（OTLP）**：云原生事实标准的遥测采集协议，允许应用或 Collector 用同一套 HTTP/gRPC 接口同时发送 Metrics（`/v1/metrics`）、Logs（`/v1/logs`）和 Traces（`/v1/traces`）。
- **PromQL / LogQL / Tempo API**：Grafana 生态里查这三类数据的标准接口：
  - Prometheus 查指标（`rate()` 算每秒速率、`sum by (service)` 分组、`=~` 正则筛选）；
  - Loki 查日志（`{service="checkout"} |= "exhausted"`）；
  - Tempo 查调用链（`/api/traces/{trace_id}`）。

---

## 2. 行业现有痛点与竞品对比

传统公司往往为这三类数据各自搭一套系统：**Prometheus/Thanos 存指标 + ELK/Loki 存日志 + Jaeger/Tempo 存调用链**。带来的痛点非常真实：三套集群独立运维、备份和扩容成本翻倍，更烦的是凌晨排障时需要在三个界面之间反复复制时间窗和 `trace_id`。

为了解决这个问题，近两年 Rust 生态出现了两个非常火的三合一项目：**OpenObserve** 与 **GreptimeDB**。它们都不约而同地选择了 **Rust + 对象存储 Parquet 列存 + Apache Arrow / DataFusion（类 Spark 的分布式 SQL 优化器）** 路线。

把它们与 Rudis 的定位并排对比，就能看清本质差异：

| 维度 | OpenObserve | GreptimeDB | Rudis 原生三合一（方向 1） |
|---|---|---|---|
| **核心引擎** | Arrow + DataFusion + S3 Parquet | 自研 Mito LSM + DataFusion + S3 | 32 分片内存热引擎 + Gorilla TSDB + 原生联动 |
| **异步运行时** | `tokio`（多线程工作窃取） | `tokio`（多线程工作窃取） | `monoio`（单线程 `io_uring`） |
| **写入协议** | OTLP、Remote Write、JSON | OTLP、Remote Write、Influx、Loki、SQL | OTLP（gRPC `:4317` & HTTP JSON/Protobuf+Gzip）、Remote Write、Influx、Loki（JSON & Snappy Protobuf） |
| **查询能力** | PromQL + 完整 SQL（任意多表 JOIN） | PromQL + 完整 SQL + 流式物化 | PromQL（CNCF 23/23）+ LogQL 管道与倒排索引 + Tempo TraceQL + 自动 RED/Service Graph + `trace_id` 原生联动 |
| **冷热分层** | S3 Parquet 统一存储 | 本地热层 + S3 冷层 | 内存热窗 + 缓冲 WAL + TTL 淘汰与 S3 `OBSB` 透明冷回读 |
| **核心优势** | 极低 S3 存储成本 + 全栈 UI + 跨月 SQL 报表 | 存算分离弹性集群 + 复杂分析 | **单进程极简运维、微秒级热查、零额外运行时冲突** |

---

## 3. 核心架构取舍：为什么主进程不硬塞 DataFusion？

在设计三合一之前，我们认真评估过要不要把 **Apache DataFusion** 直接嵌进 Rudis 主进程。从第一性原理出发，我们最终选择了**「主进程保持纯原生实时引擎，重型 SQL/OLAP 未来用独立解耦进程 `rudis-olap` 读冷 Parquet」**，原因有三：

1. **运行时不兼容**：Rudis 的核心建立在单线程的 **`monoio`**（`io_uring`）上，而 DataFusion 深度依赖多线程、工作窃取的 **`tokio`**。放进同一个进程，就要同时运行两套异步调度器，还要多引入上百个 Arrow/Parquet 相关的 crate，编译时间和二进制体积都会明显增加。
2. **区分「排障联动」与「报表分析」**：
   - **绝大多数线上实时排障**，关联的键是固定的：要么按 **`trace_id`** 一路查下去（慢 Trace → 同一 `trace_id` 的报错日志 → 同一服务同一时间段的指标），要么按 `(service, 时间窗)` 筛选慢请求。这种固定索引之间的关联，直接用 Rust 写只要几十微秒，不需要 SQL 解析器和查询优化器；
   - **5% 的事后自由报表**（例如跨 7 天全量日志里某个临时 JSON 字段与 Trace 标签做任意 `GROUP BY` + 非等值时间范围 `JOIN`），才是 DataFusion/Spark 这种重型 OLAP 引擎的真正战场，更适合由独立冷查询节点去扫 S3 Parquet。

---

## 4. Rudis 三合一的设计与实现：分片键的艺术

三合一落在多线程 Shared-Nothing 架构里，最关键的设计不是协议解析，而是**分片键（Partition Key）怎么选**——选错了就会要么跨核风暴、要么单核热点。

```text
   OTLP / Prometheus / Influx / Loki 写入入口（复用 --metrics-port）
   ├─ /v1/traces ───────────────────────┐
   ├─ /v1/logs & /loki/push (带 trace_id)┼─► hash(trace_id) % 32 ──► 同分片零跨核归置！
   │                                    │    (ObsShard: traces + trace_logs)
   └─ /v1/metrics & /api/v1/write ──────┼─► hash(series_key) % 32 ──► Gorilla TSDB v2
                                        │    (TsShard + 标签倒排索引)
                                        ▼
                      GET /api/v1/correlate?trace_id=abc123
                      1. 单分片 0 跨核一次取出全部 Spans + 全部关联 Logs
                      2. 提取 {services, [start_ms, end_ms]}
                      3. 查 TSDB 标签倒排索引补齐同期 Metrics 曲线
```

### 4.1 为什么 Traces + Logs 按 `trace_id` 同分片，而 Metrics 按 `series_key` 独立分片？

- **Trace 和带 `trace_id` 的日志放在同一个分片**：一个请求经过多个微服务产生的所有 Span 和日志，都带着同一个随机的 `trace_id`。按 `hash(trace_id) % 32` 放置后，**查一条完整调用链加上它的所有日志，只需访问一个分片，不用跨核**。`trace_id` 是随机生成的，分布均匀，不会形成热点。
- **Metrics 保持按 `series_key` 独立分片**：监控指标属于长时间连续序列，不属于某一条 `trace_id`。如果把某个核心服务的 Metrics、Logs、Traces 全按 `service` 硬绑到同一个分片，大流量服务会立刻把单核打爆，同时还会把跨多服务的调用链拆散到多个核上。

### 4.2 核心源码精读（`src/observability/mod.rs`）

下面这段代码展示了 Rudis 如何通过单分片零跨核查出 Trace + Logs，再借助 TSDB 倒排索引在微秒级拼出三合一视图：

```rust
// src/observability/mod.rs — 单分片零跨核取 Trace + Logs，再微秒级关联同期 Metrics
pub fn get_trace_and_logs(trace_id: &str) -> (Vec<SpanRecord>, Vec<LogRecord>) {
    // 用同一份 hash(trace_id) 定位到唯一归属分片，只需加一次分片读锁
    let idx = ObsEngine::shard_idx(trace_id);
    let sh = obs_engine().shards[idx].read();
    let spans = sh.traces.get(trace_id).cloned().unwrap_or_default();
    let logs = sh.trace_logs.get(trace_id).cloned().unwrap_or_default();
    (spans, logs)
}

pub fn correlate_by_trace_id(trace_id: &str, metric_window_pad_ms: u64) -> CorrelatedTrace {
    // 1. 单分片一次拿到整条调用链与所有关联日志
    let (spans, logs) = get_trace_and_logs(trace_id);
    let mut services_set = BTreeSet::new();
    let (mut min_ns, mut max_ns) = (u64::MAX, 0u64);
    for s in &spans {
        if !s.service.is_empty() {
            services_set.insert(s.service.clone());
        }
        min_ns = min_ns.min(s.start_ns);
        max_ns = max_ns.max(s.end_ns);
    }

    // 2. 用 Trace 起止时间窗（前后默认各扩展 30 秒）查 TSDB 标签倒排索引补齐 Metrics
    let start_ms = if min_ns == u64::MAX { 0 } else { min_ns / 1_000_000 };
    let end_ms = max_ns / 1_000_000;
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
    // 3. 拼装统一 JSON 返回给调用方或排障面板
    CorrelatedTrace {
        trace_id: trace_id.to_string(),
        services: services_set.into_iter().collect(),
        start_ms,
        end_ms,
        duration_ms: (max_ns.saturating_sub(min_ns) as f64) / 1_000_000.0,
        spans,
        logs,
        metrics,
    }
}
```

### 4.3 纯 Rust OTLP gRPC（`:4317`）与 HTTP Protobuf/Gzip 双协议接入

真实生产环境里的 OpenTelemetry SDK 与 Collector 通常通过 **gRPC（`:4317`）** 或 **HTTP Protobuf（`application/x-protobuf`）+ Gzip 压缩 + Chunked 分块传输**发送遥测数据：

- **纯 Rust 的 OTLP HTTP（`src/observability/http.rs`）**：自己实现的 OTLP Protobuf 解码器，不依赖大型库，支持 `ExportTraceServiceRequest`、`ExportLogsServiceRequest` 和 `ExportMetricsServiceRequest`；也支持 `Content-Encoding: gzip`（用 `flate2` 解压）和 RFC 7230 的 `Transfer-Encoding: chunked`。
- **纯 Rust 的 OTLP gRPC（`--otlp-grpc-port 4317`，`src/observability/grpc.rs`）**：**不依赖 gRPC/tonic/h2 等 crate**，自己实现了 **RFC 7540 HTTP/2 `h2c`** 的帧处理（含多帧 `CONTINUATION` 头部重组）、严格遵循 **RFC 7541** 字节大小上限的 **HPACK** 动态表（含静态表和 Huffman 解码）以及 `grpc-encoding: gzip` 解压，可以直接接收 Trace、日志、指标三类标准的 OTLP gRPC `Export` 调用。

整条 HTTP 与 gRPC 双写入链路均已通过官方 **OpenTelemetry Go SDK `v1.48.0`**（含 `otlptracegrpc v1.48.0` 及全部三类 HTTP Exporter）端到端实测验证，开箱即用。

### 4.4 持久化 WAL 99.8× 加速、TTL 淘汰、S3 异步冷回读与纯 Rust Parquet 导出

为了让三合一数据在进程重启、长周期保留与离线分析场景下同样顺手，我们围绕持久化、冷热分层与导出做了四项工程化设计（`src/observability/mod.rs`、`src/parquet_export.rs`）：

1. **常驻 `64 KiB BufWriter<File>` 缓冲 WAL（99.8× 写入加速）**：
   - 初版 Observability WAL 在每次写入 Span/Log 时都会重新 `open()` + `write()` + `close()` 文件，高频写入下大量时间消耗在内核文件描述符开关上，吞吐停留在约 22.5K events/s；
   - 改成每个实例常驻一个 **64 KiB 的 `BufWriter<File>`**，按顺序追加 `OBSS`（Span）和 `OBSL`（日志）二进制记录，正常停机时调用 `flush_obs_wal` 统一写盘。持久化写入吞吐提高到 **2.25M events/s（快了 99.8 倍）**。重启时按顺序回放，恢复内存里的热数据。
2. **TTL 过期淘汰（GC）与容量水位控制**：
   - 通过环境变量 **`RUDIS_OBS_RETENTION_SECS`**（默认 `86400` 秒，即 24 小时）以及每分片 Trace/Log 上限定期清理过期数据，防止长运行进程内存无限膨胀。
3. **S3 `OBSB` 异步冷归档与透明回读**：
   - 当配置了 S3 对象存储时，因 TTL 或容量水位被淘汰的 Trace 及其关联日志不会直接丢弃，而是**脱离 Shard 0 事件循环**，由后台异步任务打包成紧凑的 **`OBSB` 二进制归档包**上传至 S3（`obs/traces/{trace_id}.bin`），不阻塞前台读写热路径，同时在分片内保留轻量的 `cold_trace_index` 索引；
   - 当用户通过 Tempo `GET /api/traces/{id}` 或三合一 `GET /api/v1/correlate` 查询已落冷的历史调用链时，引擎自动透明回源 S3 拉取并解码 `OBSB` 包返回，对前端 Grafana 面板完全无感。
4. **零依赖纯 Rust Apache Parquet v1 导出（`src/parquet_export.rs`）**：
   - 在不引入 Arrow/DataFusion 重依赖的前提下，内置了零依赖的纯 Rust **Apache Parquet v1** 导出器，提供 `GET/POST /api/v1/export/parquet?dataset=spans|logs` 端点，可直接把 Spans 或 Logs 导出为标准 `.parquet` 列存文件，供 **DuckDB**（`read_parquet(...)`）或 **ClickHouse** 等外部 OLAP 引擎直接分析。

### 4.5 零依赖对接 Grafana 全家桶与业界标准 `/metrics` 命名

在 `--metrics-port` 的 HTTP 服务和 `--otlp-grpc-port 4317` 上，我们用纯 Rust 实现了三类生态接口（`src/observability/http.rs`、`src/observability/grpc.rs`、`src/timeseries/http.rs`）：
- **Grafana 的 Prometheus 数据源**：提供 `/api/v1/labels`、`/api/v1/label/<name>/values`、`/api/v1/series` 这些元数据接口，内置递归下降的 PromQL 解析器（`prometheus/compliance` 的 23 类查询全部通过，包括 `rate()`、`histogram_quantile()`、二元运算、`by`/`without`、`topk`/`bottomk`、`offset` 和子查询）。
- **Grafana Loki 数据源（Snappy Protobuf + LogQL 管道 + Token 倒排索引）**：
  - `POST /loki/api/v1/push` 自动识别 JSON 与 `application/x-protobuf`（原生解析 `logproto.PushRequest` 并用纯 Rust Snappy 解压），Promtail 与 Grafana Alloy 零配置直连；
  - `GET /loki/api/v1/query_range` 支持完整的 **LogQL 链式管道**（`|=`、`!=`、`| json`、`| logfmt`、`| k="v"`）以及 `count_over_time(...[5m])` / `rate(...[5m])` 指标矩阵查询；
  - 每个分片维护 **Token 倒排索引（Token Inverted Index）**，关键词全文检索复杂度从全量扫描降为 **`O(命中数)`**。
- **Grafana Tempo 数据源（TraceQL + 自动 RED 与 Service Graph 指标）**：
  - 除 `GET /api/traces/{trace_id}` 精确查链（含 S3 冷回读）与参数筛选外，新增 **TraceQL** 查询解析器（`GET /api/search?q={ ... }`）；
  - 写入 Span 时，自动在内置的 TSDB 里生成 **RED 指标**（`traces_spanmetrics_calls_total`、`traces_spanmetrics_duration_milliseconds_bucket`）和**服务调用关系指标**（`traces_service_graph_request_total{client,server}`），Grafana Tempo 的 Service Graph 视图可以直接使用。
- **`/metrics` 的指标名与上游一致（`src/telemetry.rs`）**：为了能直接用社区现成的 Grafana 仪表盘和告警规则，Rudis 的自监控指标采用上游项目的命名：
  - Kafka 指标用 `kafka_server_*`（如 `kafka_server_brokertopicmetrics_messagesin_total`）；
  - TSDB 指标用 `prometheus_tsdb_*`（如 `prometheus_tsdb_head_samples_appended_total`、`prometheus_tsdb_s3_cold_reads_total`）；
  - 可观测性管道指标用 `otelcol_*`（如 `otelcol_receiver_accepted_spans_total`、`otelcol_exporter_s3_cold_reads_total`）。

### 4.6 全信号对称 GZIP Parquet 冷分层（Logs + Traces + TSDB Metrics）、Trace 尾部采样与 TSDB 基数排障

面向长时间运行的生产集群，我们在三合一引擎上实现了 Logs、Traces 与 TSDB Metrics **全信号对称**的冷热分层与排障能力（`src/observability/mod.rs`、`src/parquet_export.rs`、`src/timeseries/mod.rs`）：

1. **全信号自动落盘 GZIP Parquet 冷分层 + 512-bit Bloom Filter 剪枝 + 透明冷热混合查询**：
   - **冷日志分层**：内存日志块达到冷落盘水位时，后台自动刷写为标准 **GZIP Apache Parquet v1** 列存段（相比 JSON 压缩 **21.1×**，`parquet-go v0.25.0` 实测直读），每段保留时间范围、服务集合与 **512-bit 双哈希 xxh3 Token Bloom Filter**；`GET /loki/api/v1/query_range` 先做零 I/O 剪枝，再透明合并冷热日志。
   - **冷链路（Traces）对称分层**：被逐出热内存的 Span 同样自动落盘为 GZIP Parquet 冷段（`ColdParquetSpanSegment`），每段附带起止时间戳与双枚 512-bit Bloom Filter（**`trace_id_bloom`** 与 **`service_bloom`**）；`get_trace_spans`（`GET /api/traces/{id}`）与 `search_traces_traceql`（`GET /api/search?q={...}`）均自动完成 Bloom 剪枝并透明合并内存热 Span 与磁盘冷 Parquet Span，消除冷热可见性断层。
   - **TSDB 指标（Metrics）对称分层**：超过每序列分块上限或保留水位的历史采样自动溢写为 GZIP Parquet 冷段（`ColdParquetTsSegment`），每段附带时间范围与 **512-bit `series_bloom`**；`TS.RANGE`、`TS.MRANGE` 与 PromQL 查询（`/api/v1/query`、`/api/v1/query_range`）自动跳过无关冷段，并将命中的冷采样与热 Gorilla 内存采样按时间戳透明合并（`merge_hot_and_cold_samples`）。
2. **Trace 尾部采样**（Tail-Based Sampling）：
   - 传统头部采样（Head Sampling）在请求入口随机丢弃链路，极易把真正报错或超慢的异常 Trace 一起丢掉；
   - Rudis 在 Trace 汇聚阶段支持动态尾部采样（通过 `GET/POST /api/v1/observability/sampling` 实时调节 `rate_pct` 与慢链路阈值 `slow_threshold_ms`，也可经 `rudis_safe_remediate` 调节 `obs-tail-sample-rate-pct`）：**100% 保留所有包含 `ERROR` Span 的错误链路以及耗时超过 `slow_threshold_ms` 的慢链路**，仅对健康快链路按 `rate_pct` 做确定性采样，兼顾异常全量可查与内存成本可控。
3. **TSDB Top-K 基数爆炸诊断**（Cardinality Diagnostics）：
   - 指标高基数爆炸（例如把 `user_id` 或 `request_id` 误打进 Label）是 TSDB 内存暴涨的头号元凶。Rudis 内置 **`TsCardinalityReport`** 诊断视图，按活跃序列数统计出 **Top-K 指标名**（`top_metrics`）与 **Top-K 高基数标签键**（`top_labels`），并与 `max_series` 水位一并暴露在 `/api/v1/observability/health` 及 Ops MCP（`rudis_inspect_memory` / `rudis_diagnose_all`）中，秒级定位元凶标签。

---

## 5. 能力清单、基准测试与一键 Grafana 演示栈

### 5.1 协议与端点支持总览

| 信号类型 | 写入端点 | 查询端点 | 生态兼容 |
|---|---|---|---|
| **Metrics** | OTLP gRPC `:4317`、`POST /v1/metrics`（JSON/Protobuf+Gzip）、`/api/v1/write`、`/api/v2/write`、`TS.*` | `GET /api/v1/query`、`query_range`（PromQL 23/23）、`labels`、`series` | OTel Go SDK `v1.48.0`、Prometheus、Grafana、Telegraf |
| **Logs** | OTLP gRPC `:4317`、`POST /v1/logs`（JSON/Protobuf+Gzip）、`POST /loki/api/v1/push`（JSON & Snappy Protobuf） | `GET /loki/api/v1/query_range`（LogQL 管道、`count_over_time`/`rate`、Token 倒排索引） | OTel、Grafana Loki、Promtail、Grafana Alloy |
| **Traces** | OTLP gRPC `:4317`、`POST /v1/traces`（JSON/Protobuf+Gzip） | `GET /api/traces/{id}`（含 S3 冷回读）、`GET /api/search?q={...}`（TraceQL）+ 自动 RED/Service Graph 指标 | OTel Go `otlptracegrpc v1.48.0`、Grafana Tempo |
| **三合一联动** | 自动按 `trace_id` 归置 | `GET /api/v1/correlate?trace_id=...` | 单次请求返回 Spans + Logs + Metrics |
| **Parquet OLAP 导出** | 复用已写入 Spans / Logs | `GET/POST /api/v1/export/parquet?dataset=spans\|logs` | 零依赖 Parquet v1，直连 DuckDB `read_parquet(...)` / ClickHouse |

### 5.2 Observability WAL 优化实测（`examples/obs_bench.rs`）

| 持久化模式 | WAL 写入吞吐 (events/s) | 相对初版提升 |
|---|---:|---:|
| 初版每条 `open/write/close` WAL | 22,500 | 1.0× |
| **常驻 `64 KiB BufWriter<File>` WAL** | **2,250,000** | **99.8×** |

### 5.3 一键启动 Grafana + Rudis 三合一演示栈（`deploy/observability/`）

无需手写配置，仓库内置了开箱即用的 Docker Compose 演示栈（含 Grafana 11 与预置的 Prometheus、Loki、Tempo 三数据源，已自动打通 Loki `trace_id` 跳转 Tempo 与 Tempo `tracesToLogsV2` 跳转 Loki）：

```bash
# 1. 一键拉起 Rudis + Grafana 三合一演示栈（免登录直达三合一看板）
docker compose -f deploy/observability/docker-compose.yml up -d --build

# 2. 发送关联好的 OTLP Metrics + Traces + Logs + Loki 模拟流量
python3 deploy/observability/demo_traffic.py http://127.0.0.1:9121

# 3. 浏览器打开 http://127.0.0.1:3000 即可体验指标、日志与调用链一键钻取
```

### 5.4 本地单元测试与基准复现

```bash
# 运行三合一端到端集成测试（覆盖 OTLP Protobuf/Gzip、Loki、Tempo、S3 冷回读、PromQL 与 /api/v1/correlate）
cargo test --test e2e_observability

# 运行 Observability WAL 写入与三合一联动基准测试
cargo run --release --example obs_bench
```

---

## 6. 上游 SDK 实测与竞品 Gap 分析（对比 Grafana Stack / OpenObserve）

### 6.1 官方 OpenTelemetry SDK 端到端实测

我们用官方 **OpenTelemetry Go SDK `v1.48.0`** 的三个 HTTP Exporter（`otlptracehttp`、`otlpmetrichttp`、`otlploghttp`）和 gRPC Exporter（**`otlptracegrpc v1.48.0`**）对 Rudis 做了端到端测试，覆盖了不压缩的 HTTP、SDK 默认的 **`Content-Encoding: gzip` 加 `Transfer-Encoding: chunked`**，以及标准的 **gRPC `h2c`（`:4317`）**。业务代码和 K8s 里的 Collector 不需要做特殊修改就能接入。

### 6.2 与 Grafana 全家桶及 OpenObserve 对比

| 维度 | Grafana Stack（Prom + Loki + Tempo） | OpenObserve | Rudis 原生三合一 |
|---|---|---|---|
| **部署形态与常驻内存** | 3+ 独立服务集群，数百 MB–数 GB | 单/多节点 Rust + S3 Parquet | **单二进制（~30 MB RSS），零额外运行时** |
| **三合一 `trace_id` 联动** | 跨 3 套系统拼接查询 | 跨表/索引关联 | **单分片零跨核 `hash(trace_id)` 关联（~70 µs）** |
| **持久 WAL 写入吞吐** | 各组件独立落盘 | 批量写对象存储 | **2.25M events/s（64 KiB `BufWriter`）** |
| **冷热分层** | 各自对象存储后端 | S3 Parquet 统一存储 | **TTL GC + S3 `OBSB` 透明冷回读** |
| **OTLP 接入协议** | HTTP + **gRPC (`:4317`)** | HTTP + **gRPC (`:4317`)** | **HTTP/Protobuf + Gzip（`:9121`）+ 纯 Rust gRPC（`:4317`）** |
| **日志/链路高级查询** | 完整 LogQL + TraceQL + Service Graph | 完整 SQL + 全文索引 | **LogQL 管道 + Token 倒排索引 + TraceQL + 自动 RED/Service Graph + `/api/v1/correlate`** |

### 6.3 坦诚的 Gap 与演进路线图

| 优先级 | 能力项 | 当前状态 | 说明与后续方向 |
|---|---|---|---|
| **P0** | **OTLP gRPC（`:4317`）** | **已实现** | 纯 Rust `h2c` + HPACK（Huffman + 动态表）+ gzip，已通过官方 OTel Go SDK `otlptracegrpc v1.48.0` 实测 |
| **P0** | **Loki Snappy Protobuf 写入** | **已实现** | 自动识别 JSON 与 `application/x-protobuf`（`logproto.PushRequest` + 纯 Rust Snappy），Promtail / Grafana Alloy 零配置直连 |
| **P1** | **LogQL 管道与全文倒排索引** | **已实现** | 支持链式 `|=`、`!=`、`| json`、`| logfmt`、`| k="v"`、`count_over_time`/`rate` 矩阵查询及每分片 Token 倒排索引 |
| **P1** | **TraceQL 与 Service Graph** | **已实现** | 支持 `GET /api/search?q={ ... }` TraceQL 检索，并自动向 TSDB 派生 RED 与 Service Graph 拓扑指标 |
| **P2** | **长期 OLAP 自由分析** | **已支持零依赖 Parquet v1 导出**（`GET/POST /api/v1/export/parquet?dataset=spans\|logs`） | 导出文件可直接接入 DuckDB / ClickHouse；重型 SQL 引擎仍刻意与主进程解耦 |

### 6.4 Lakehouse 查询加速器与三层快照感知缓存（`src/lakehouse.rs`、`src/lakehouse_sql.rs`）

除了将观测数据导出为 Parquet 外，Rudis 现已内置原生的 **Lakehouse 查询加速引擎**，通过 `LH.*` 命令族直接挂载并加速外部 **Delta Lake** 与 **Apache Iceberg** 表：

1. **Stage 1：零新增依赖的原生湖仓引擎（`src/lakehouse.rs`）**
   - **双格式元数据解析**：原生解析 Delta Lake（`_delta_log/*.json`）与 Apache Iceberg（`metadata.json` / REST Catalog + JSON/Avro OCF 清单），支持按快照版本自动刷新。
   - **谓词下推与列裁剪**：内置零依赖 SQL 子集解析器（`parse_simple_sql`），结合文件级 Min/Max 统计信息裁剪（`file_may_match_predicate`）与 Parquet 列投影，跳过不相关的数据文件与列。
   - **三层快照感知缓存（L1 / L2 / L3）**：查询结果（L1）与元数据/Parquet 字节块（L2 / L3）均绑定表快照 ID，表提交新版本后自动失效、绝不返回脏数据；实测 L1 内联快路径仅 **209 µs**，对比冷查询 **2,880 µs** 实现 **13.8× 加速**。
   - **增量物化到 Redis Hash（`LH.MATERIALIZE`）**：可将湖仓查询结果通过回环流水线增量物化为标准 Redis Hash，让在线微服务以亚毫秒级 `HGET`/`HGETALL` 直接消费特征表或聚合结果。

2. **Stage 2：可选全功能 SQL 引擎（`--features lakehouse-sql`，`src/lakehouse_sql.rs`）**
   - 通过 Cargo 特性开关按需启用 **Apache DataFusion 54**，默认构建保持零额外依赖。
   - **资源硬隔离**：DataFusion 运行在独立的 **2 线程 Tokio 池**与 **256 MiB `GreedyMemoryPool`** 中，与 Rudis 主线程 `io_uring` 事件循环及 KV 内存完全隔离。
   - **复杂分析与多表缓存失效**：完整支持多表 `JOIN`、`WITH` CTE 以及 ZSTD / Snappy / Dictionary 编码 Parquet 文件，并按多表联合快照签名自动失效 L1 缓存。

---

*上一篇：[第 14 篇：时间序列引擎揭秘 — Gorilla 压缩、标签倒排索引与 Prometheus/InfluxDB 生态对接](14-time-series-engine-and-tsdb-protocols.md) · [返回系列目录](README.md)*
