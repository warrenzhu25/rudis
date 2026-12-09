# 第 15 篇：可观测性三合一 — Metrics、Logs 与 Traces 同进程联动与架构取舍

*《[Rudis 内部原理](README.md)》系列第 15 篇。*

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
| **写入协议** | OTLP、Remote Write、JSON | OTLP、Remote Write、Influx、Loki、SQL | OTLP（Metrics/Logs/Traces）、Remote Write、Influx、Loki |
| **查询能力** | PromQL + 完整 SQL（任意多表 JOIN） | PromQL + 完整 SQL + 流式物化 | PromQL（`rate`/`by`/`=~`）+ LogQL + Tempo + `trace_id` 原生联动 |
| **核心优势** | 极低 S3 存储成本 + 全栈 UI + 跨月 SQL 报表 | 存算分离弹性集群 + 复杂分析 | **单进程 30 MB 极简运维、微秒级热查、零额外运行时冲突** |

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

### 4.3 零依赖对接 Grafana 全家桶与 PromQL 常用函数

在同一个 `--metrics-port` HTTP 服务上，我们用纯 Rust 补齐了三类生态接口（`src/observability/http.rs` 与 `src/timeseries/http.rs`）：
- **Grafana Prometheus 数据源**：新增 `/api/v1/labels`、`/api/v1/label/<name>/values`、`/api/v1/series` 元数据端点，并实现 PromQL 最核心的 `rate()` / `irate()` / `increase()`（含计数器重置处理）、`sum/avg/min/max/count by (label)` 分组归约，以及零依赖正则标签匹配 `=~` / `!~`。
- **Grafana Loki 数据源**：支持 `POST /loki/api/v1/push` 写入与 `GET /loki/api/v1/query_range` LogQL 筛选（`{service="checkout"} |= "exhausted"`）。
- **Grafana Tempo 数据源**：支持 `GET /api/traces/{trace_id}` 精确查链与 `GET /api/search?service=...&minDurationMs=...` 慢调用链检索。

---

## 5. 能力清单、验证与复现

### 5.1 协议与端点支持总览

| 信号类型 | 写入端点 | 查询端点 | 生态兼容 |
|---|---|---|---|
| **Metrics** | `POST /v1/metrics`、`/api/v1/write`、`/api/v2/write`、`TS.*` | `GET /api/v1/query`、`query_range`、`labels`、`series` | OTel、Prometheus、Grafana、Telegraf |
| **Logs** | `POST /v1/logs`、`POST /loki/api/v1/push` | `GET /loki/api/v1/query_range` | OTel、Grafana Loki、Promtail |
| **Traces** | `POST /v1/traces` | `GET /api/traces/{id}`、`GET /api/search` | OTel、Grafana Tempo |
| **三合一联动** | 自动按 `trace_id` 归置 | `GET /api/v1/correlate?trace_id=...` | 单次请求返回 Spans + Logs + Metrics |

### 5.2 本地端到端复现

```bash
# 运行三合一端到端集成测试（覆盖 OTLP 写入、Loki、Tempo、PromQL rate/by/=~ 与 /api/v1/correlate）
cargo test --test e2e_observability
```

---

*上一篇：[第 14 篇：时间序列引擎揭秘 — Gorilla 压缩、标签倒排索引与 Prometheus/InfluxDB 生态对接](14-time-series-engine-and-tsdb-protocols.md) · [返回系列目录](README.md)*
