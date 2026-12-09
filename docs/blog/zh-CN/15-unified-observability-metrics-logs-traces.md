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
- **PromQL / LogQL / Tempo API**：Grafana 生态查三类数据的标准接口——Prometheus 查指标（支持 `rate()` 算每秒速率、`sum by (service)` 分组、`=~` 正则筛选）、Loki 查日志（`{service="checkout"} |= "exhausted"`）、Tempo 查调用链（`/api/traces/{trace_id}`）。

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

1. **运行时基因冲突**：Rudis 的核心建立在严格单线程的 **`monoio`（`io_uring`）** 之上，而 DataFusion 深度绑定多线程工作窃取的 **`tokio`**。硬塞进同一进程意味着同时运行两套异步调度器，还会额外引入上百个 Arrow/Parquet 依赖 crate，显著拉长编译时间并膨胀二进制体积。
2. **区分「排障联动」与「报表分析」**：
   - **95% 的线上实时排障**，关联键是完全固定的——要么按 **`trace_id`** 穿透「慢 Trace → 同 `trace_id` 报错日志 → 同服务同时间窗指标」，要么按 `(service, 时间窗)` 筛选慢请求。这类固定索引联动用原生 Rust 写只需几十微秒，根本不需要 SQL 语法解析器与物理计划优化器；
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

- **Traces + 带 `trace_id` 的 Logs 同分片**：一条请求穿过多个微服务产生的全部 Span 和日志共享同一个随机 UUID `trace_id`。按 `hash(trace_id) % 32` 归置后，**查一条完整调用链 + 所有关联日志 100% 命中单个分片（零跨核）**，而且 UUID 天然均匀分布，绝对不会制造热点。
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

- **纯 Rust OTLP HTTP（`src/observability/http.rs`）**：零重量级依赖的 OTLP Protobuf 解码器直接覆盖 `ExportTraceServiceRequest`、`ExportLogsServiceRequest` 与 `ExportMetricsServiceRequest`，同时支持 `flate2` `Content-Encoding: gzip` 解压与 RFC 7230 `Transfer-Encoding: chunked` 解帧。
- **纯 Rust OTLP gRPC（`--otlp-grpc-port 4317`，`src/observability/grpc.rs`）**：**零外部 gRPC/tonic/h2 crate 依赖**，用纯 Rust 实现完整的 **RFC 7540 HTTP/2 `h2c`** 帧协议引擎、**RFC 7541 HPACK**（含静态表、动态表与 Huffman 前缀树解码）以及 `grpc-encoding: gzip` 解压，直接承接 Traces / Logs / Metrics 的标准 OTLP gRPC `Export` 调用。

整条 HTTP 与 gRPC 双写入链路均已通过官方 **OpenTelemetry Go SDK `v1.48.0`**（含 `otlptracegrpc v1.48.0` 及全部三类 HTTP Exporter）端到端实测验证，开箱即用。

### 4.4 持久化 WAL 99.8× 加速、TTL 淘汰与 S3 冷 Trace 透明回读

为了让三合一数据在进程重启和长周期保留场景下同样可靠，我们围绕持久化与冷热分层做了三项关键工程化设计（`src/observability/mod.rs`）：

1. **常驻 `64 KiB BufWriter<File>` 缓冲 WAL（99.8× 写入加速）**：
   - 初版 Observability WAL 在每次写入 Span/Log 时都会重新 `open()` + `write()` + `close()` 文件，高频写入下大量时间消耗在内核文件描述符开关上，吞吐停留在约 22.5K events/s；
   - 改为每个实例常驻一个 **`64 KiB` 容量的 `BufWriter<File>`** 顺序追加 `OBSS`（Span）与 `OBSL`（Log）二进制记录，并在进程优雅停机时调用 `flush_obs_wal` 统一落盘后，持久化写入吞吐直接跃升至 **2.25M events/s（99.8× 加速）**，重启时按序重放自动恢复热内存视图。
2. **TTL 过期淘汰（GC）与容量水位控制**：
   - 通过环境变量 **`RUDIS_OBS_RETENTION_SECS`**（默认 `86400` 秒，即 24 小时）以及每分片 Trace/Log 上限定期清理过期数据，防止长运行进程内存无限膨胀。
3. **S3 `OBSB` 冷归档与透明回读**：
   - 当配置了 S3 对象存储时，因 TTL 或容量水位被淘汰的 Trace 及其关联日志不会直接丢弃，而是自动打包成紧凑的 **`OBSB` 二进制归档包**异步上传至 S3（`obs/traces/{trace_id}.bin`），同时在分片内保留轻量的 `cold_trace_index` 索引；
   - 当用户通过 Tempo `GET /api/traces/{id}` 或三合一 `GET /api/v1/correlate` 查询已落冷的历史调用链时，引擎自动透明回源 S3 拉取并解码 `OBSB` 包返回，对前端 Grafana 面板完全无感。

### 4.5 零依赖对接 Grafana 全家桶与业界标准 `/metrics` 命名

在同一个 `--metrics-port` HTTP 服务与 `--otlp-grpc-port 4317` 上，我们用纯 Rust 补齐了三类生态接口（`src/observability/http.rs`、`src/observability/grpc.rs` 与 `src/timeseries/http.rs`）：
- **Grafana Prometheus 数据源**：提供 `/api/v1/labels`、`/api/v1/label/<name>/values`、`/api/v1/series` 元数据端点，并内置递归下降 PromQL AST（CNCF `23/23` 全部通过，覆盖 `rate()`、`histogram_quantile()`、二元算术、`by`/`without`、`topk`/`bottomk`、`offset` 与子查询）。
- **Grafana Loki 数据源（Snappy Protobuf + LogQL 管道 + Token 倒排索引）**：
  - `POST /loki/api/v1/push` 自动识别 JSON 与 `application/x-protobuf`（原生解析 `logproto.PushRequest` 并用纯 Rust Snappy 解压），Promtail 与 Grafana Alloy 零配置直连；
  - `GET /loki/api/v1/query_range` 支持完整的 **LogQL 链式管道**（`|=`、`!=`、`| json`、`| logfmt`、`| k="v"`）以及 `count_over_time(...[5m])` / `rate(...[5m])` 指标矩阵查询；
  - 每个分片维护 **Token 倒排索引（Token Inverted Index）**，关键词全文检索复杂度从全量扫描降为 **`O(命中数)`**。
- **Grafana Tempo 数据源（TraceQL + 自动 RED 与 Service Graph 指标）**：
  - 除 `GET /api/traces/{trace_id}` 精确查链（含 S3 冷回读）与参数筛选外，新增 **TraceQL** 查询解析器（`GET /api/search?q={ ... }`）；
  - Span 写入时自动向内置 TSDB 派生 **RED 指标**（`traces_spanmetrics_calls_total`、`traces_spanmetrics_duration_milliseconds_bucket`）与**服务拓扑图指标**（`traces_service_graph_request_total{client,server}`），直接驱动 Grafana Tempo Service Graph 视图。
- **对齐上游标准的 Prometheus `/metrics` 命名（`src/telemetry.rs`）**：为了能直接复用开源社区现成的 Grafana 监控大盘与告警规则，Rudis 将内置自监控指标全面对齐上游命名规范——Kafka 指标采用 `kafka_server_*`（如 `kafka_server_brokertopicmetrics_messagesin_total`）、TSDB 指标采用 `prometheus_tsdb_*`（如 `prometheus_tsdb_head_samples_appended_total`、`prometheus_tsdb_s3_cold_reads_total`）、可观测性管道指标采用 `otelcol_*`（如 `otelcol_receiver_accepted_spans_total`、`otelcol_exporter_s3_cold_reads_total`）。

---

## 5. 能力清单、基准测试与一键 Grafana 演示栈

### 5.1 协议与端点支持总览

| 信号类型 | 写入端点 | 查询端点 | 生态兼容 |
|---|---|---|---|
| **Metrics** | OTLP gRPC `:4317`、`POST /v1/metrics`（JSON/Protobuf+Gzip）、`/api/v1/write`、`/api/v2/write`、`TS.*` | `GET /api/v1/query`、`query_range`（PromQL 23/23）、`labels`、`series` | OTel Go SDK `v1.48.0`、Prometheus、Grafana、Telegraf |
| **Logs** | OTLP gRPC `:4317`、`POST /v1/logs`（JSON/Protobuf+Gzip）、`POST /loki/api/v1/push`（JSON & Snappy Protobuf） | `GET /loki/api/v1/query_range`（LogQL 管道、`count_over_time`/`rate`、Token 倒排索引） | OTel、Grafana Loki、Promtail、Grafana Alloy |
| **Traces** | OTLP gRPC `:4317`、`POST /v1/traces`（JSON/Protobuf+Gzip） | `GET /api/traces/{id}`（含 S3 冷回读）、`GET /api/search?q={...}`（TraceQL）+ 自动 RED/Service Graph 指标 | OTel Go `otlptracegrpc v1.48.0`、Grafana Tempo |
| **三合一联动** | 自动按 `trace_id` 归置 | `GET /api/v1/correlate?trace_id=...` | 单次请求返回 Spans + Logs + Metrics |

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

我们直接使用官方 **OpenTelemetry Go SDK `v1.48.0`** 的全部三类 HTTP Exporter（`otlptracehttp`、`otlpmetrichttp`、`otlploghttp`）以及 gRPC Exporter（**`otlptracegrpc v1.48.0`**）对 Rudis 进行了端到端实测，覆盖 HTTP 原始非压缩模式、SDK 默认开启的 **`Content-Encoding: gzip` + `Transfer-Encoding: chunked`** 模式，以及标准 **gRPC `h2c`（`:4317`）** 传输链路，确保真实业务代码与 K8s Collector 接入零魔改。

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
| **P2** | **长期 OLAP 自由分析** | 规划中（刻意暂不在主进程引入 DataFusion/Parquet） | 未来由独立解耦进程 `rudis-olap` 扫描 S3 归档，保持主进程极致轻量 |

---

*上一篇：[第 14 篇：时间序列引擎揭秘 — Gorilla 压缩、标签倒排索引与 Prometheus/InfluxDB 生态对接](14-time-series-engine-and-tsdb-protocols.md) · [返回系列目录](README.md)*
