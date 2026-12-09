# 第 14 篇：时间序列引擎揭秘 — Gorilla 压缩、标签倒排索引与 Prometheus/InfluxDB 生态对接

*《[Rudis 内部原理](README.md)》系列第 14 篇。*

> 对照代码阅读：源码导读[第 11 章](../../source-guide/11-timeseries-tsdb-and-unified-observability.md) · [术语表](../../source-guide/glossary.md)

---

## 1. 背景与核心概念扫盲

在运维监控、物联网传感器和金融行情场景里，数据最典型的形态不是普通的 Key-Value，而是**时间序列（Time-Series）**：每一条指标由「时间序列标识 + 一组标签（Labels，如 `env="prod", host="web-1"`）+ 按时间递增的 `(时间戳, 浮点数值)` 数据点流」组成。

对没有专门做过时序数据库（TSDB）的工程师来说，理解 TSDB 的核心在于四个基础概念：

1. **高基数（High Cardinality）**：如果一个监控指标带有 `pod_id`、`user_id` 这类取值极多的标签，标签组合出的不同时间序列总数会轻松达到数万甚至数百万条。如果按标签查指标时每次都全表遍历所有序列，查询延迟会瞬间失控。
2. **Gorilla 压缩（Delta-of-Delta + XOR）**：时间序列有两个天然的统计学规律——时间戳往往按固定周期（如每秒一次）递增，所以「相邻时间差的差值（二阶差分，Delta-of-Delta）」绝大多数时候都是 `0`，只需 **1 个比特**就能存下；相邻两个浮点数值（如 CPU 利用率 `45.25` 和 `45.50`）在 IEEE-754 二进制位上高度相似，做一次按位异或（XOR）后前后缀全是 `0`，只需存中间极少几个有效比特。Facebook 在 VLDB 2015 论文中提出的 **Gorilla 算法**正是利用这两个规律，把原始每个点占用的 16 字节（8 字节时间戳 + 8 字节双精度浮点）压缩到仅 **1–2 字节**。
3. **标签倒排索引（Inverted Label Index）**：类似全文搜索引擎把「词 → 文档列表」建索引，TSDB 把「`label_key=label_value` → 匹配序列集合」建倒排表。查询 `env="prod" AND service="api"` 时只需对两个小集合求交集，复杂度只取决于**命中的序列数**，而不是全库总序列数。
4. **流式降采样（Compaction / Downsampling）**：监控数据往往既需要看「最近 1 小时秒级精度」，也需要看「过去 30 天分钟级趋势」。如果在写入秒级原始点的同时，由引擎自动按时间桶算出分钟级均值/最大值并写入另一条汇总序列，长期存储成本能再降一个数量级。

---

## 2. 行业现有痛点与竞品对比

如果团队已经有一套 Redis 集群，又想存实时监控和业务时序指标，通常会面临两难：

- **直接用 Redis / Valkey 原生结构硬凑**（如 `ZSET` 或 `LIST`）：每条数据点不仅要存原始未压缩数值，还要背负跳表指针、对象头和字符串编码开销，内存放大极其严重；而且没有原生的标签倒排索引和分桶聚合。
- **独立部署专门的 TSDB（Prometheus / VictoriaMetrics / InfluxDB / QuestDB）**：功能完备，但意味着多维护一整套独立集群、备份链路和网络拓扑；在边缘节点、AI 推理网关或实时自监控场景下，架构显得过重。
- **RedisTimeSeries 模块**：支持 `TS.*` 命令和 Gorilla 压缩，但依然受限于 Redis 单线程执行模型，且无法原生对接 Prometheus Remote Write 或 InfluxDB Line Protocol，接入现有 K8s 监控采集器时还需要额外搭代理层。

下面把四种代表性方案并排对比：

| 维度 | RedisTimeSeries | Prometheus / VictoriaMetrics | InfluxDB / QuestDB | Rudis TSDB v2 |
|---|---|---|---|---|
| **协议生态** | `TS.*` (RESP) | Remote Write + PromQL (HTTP) | Line Protocol + SQL/Flux | `TS.*` + Remote Write + Line Protocol + PromQL（CNCF 23/23 通过） |
| **存储压缩** | Gorilla 块 | Gorilla / Zstd 块 | 列存 + Delta/RLE | 纯 Rust Gorilla（DoD + XOR）块 |
| **多核写入** | 单线程 | 多核并发 | 多核并发 | 32 分片锁条带并发写入 |
| **持久化与归档** | RDB / AOF | 本地 TSDB 块 + 对象存储 | 本地列存 + Parquet/S3 | 块级二进制 WAL + S3 异步归档与透明冷回读 |
| **定位优势** | Redis 内嵌轻量时序 | 大规模 K8s 指标监控 | 跨月/跨年海量 OLAP 分析 | 单进程零运维、亚毫秒热查、多协议直连 |

---

## 3. Rudis TSDB v2 的架构设计与实现

Rudis 早期版本的 `timeseries` 模块非常朴素：只是一把全局 `RwLock` 保护的 `BTreeMap`，每个点用未压缩的 `VecDeque<Sample>`（16 字节/点）存在纯内存里，用来记录 Rudis 自身的 15 项 1 秒级自监控指标。为了把它演进成一个真正可用、高性能且能对接开源生态的时序引擎，我们完成了四块核心升级（`src/timeseries/`）：

```text
  Redis 客户端 (TS.ADD/MADD/RANGE)     Prometheus / Grafana Agent       Telegraf / IoT 采集器
               │                      (POST /api/v1/write Snappy)      (POST /api/v2/write)
               │                                   │                             │
               └───────────────────┬───────────────┴─────────────────────────────┘
                                   ▼
                 ┌──────────────────────────────────────────────────┐
                 │           Rudis TSDB v2 (32 分片并发引擎)        │
                 │                                                  │
                 │  ┌────────────────────┐  ┌────────────────────┐  │
                 │  │ 32路锁条带 TsShard │  │ 标签倒排索引       │  │
                 │  │  ├─ active 热缓冲  │  │ (k,v) -> 序列集合  │  │
                 │  │  ├─ Gorilla 压缩块 │  │ O(命中数) 集合求交 │  │
                 │  │  └─ 流式降采样规则 │  └────────────────────┘  │
                 │  └─────────┬──────────┘                          │
                 └────────────┼─────────────────────────────────────┘
                              │ 每满 256 点自动封块（Gorilla 压缩）
                              ▼
             ┌───────────────────────────────────────────────────┐
             │ 本地块级二进制 WAL (启动自动恢复) + S3 异步冷归档 │
             └───────────────────────────────────────────────────┘
```

### 3.1 32 路锁条带分片与 Gorilla 压缩块

写入时不再争抢同一把全局写锁：引擎把所有时间序列按 key 哈希分散到 **32 个独立条带分片**（每个条带拥有独立的 `RwLock`，读写互不阻塞其他条带）。每条序列维护一个小巧的 `active` 热缓冲和一串不可变的 `SealedTsChunk`（已封口 Gorilla 压缩块）：

- 新点写入 `active` 缓冲（按时间戳有序插入，重复时间戳覆盖）；
- `active` 攒满 `256` 个点后，立即执行零外部依赖的纯 Rust Gorilla 编码封成不可变字节块，并把 `active` 清空；
- 范围查询（`TS.RANGE` / `TS.MRANGE` / `query_range`）先用每个块的 `[min_ts, max_ts]` 做 O(1) 区间剪枝，只解码真正重叠的压缩块。

```rust
// src/timeseries/gorilla.rs — Gorilla 浮点值 XOR 压缩核心
fn encode_xor_value(
    w: &mut BitWriter,
    val_bits: u64,          // 当前 f64 转换成的 64 位 IEEE-754 原始比特
    prev_val: &mut u64,     // 上一个点的 64 位比特（可变引用，就地更新）
    prev_leading: &mut u32, // 上一次有效比特窗口的前导 0 个数
    prev_trailing: &mut u32,// 上一次有效比特窗口的尾随 0 个数
) {
    let xor = val_bits ^ *prev_val;
    *prev_val = val_bits;
    if xor == 0 {
        // 数值与上一点完全相同：只写 1 个 '0' 比特！
        w.write_bit(false);
        return;
    }
    w.write_bit(true);
    let leading = xor.leading_zeros().min(31);
    let trailing = xor.trailing_zeros();
    if *prev_leading != u32::MAX && leading >= *prev_leading && trailing >= *prev_trailing {
        // 控制位 '0'：复用上一次的有效比特窗口，省去 11 比特的窗口头开销
        w.write_bit(false);
        let sig_bits = 64 - *prev_leading - *prev_trailing;
        w.write_bits(xor >> *prev_trailing, sig_bits);
    } else {
        // 控制位 '1'：写入新的窗口位置（5 比特前导 0 + 6 比特有效长度）+ 有效比特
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

### 3.2 标签倒排索引与流式降采样规则

每次创建新序列或调用 `TS.ALTER` 修改标签时，同步更新 `InvertedLabelIndex` 里的两个映射：`by_pair[(k, v)] -> 序列集合` 与 `by_key[k] -> 序列集合`。查询时先把所有正向条件（`=`、存在）的集合求交集，再剔除负向条件（`!=`、不存在），彻底告别全库线性扫描。

流式降采样通过 `TS.CREATERULE src dst AGGREGATION avg 60000` 挂接在源序列上：每来一条新样本，规则累加器只维护当前打开时间桶的 `sum/min/max/first/last/count`；一旦新时间戳跨入下一个桶，就把上一桶的聚合值自动写入目标序列，整条链路 O(1) 内存、零后台扫描。

### 3.3 块级二进制 WAL 持久化、S3 异步归档与透明冷回读

每当一个 Gorilla 压缩块封口，引擎把它以紧凑的二进制记录（魔数 `TSCH` + key + retention + labels + 时间范围 + Gorilla 压缩字节）追加写入数据目录下的 `rudis_ts_wal_{port}.log`；进程优雅停机时自动把所有未满 256 点的 `active` 热缓冲也封块落盘；重启时由 Shard 0 一次性顺序回放恢复所有序列与倒排索引。

如果配置了 `--s3-snapshot-uri`，封口块还会通过异步后台队列 `s3::enqueue_chunk_upload` 零阻塞归档到对象存储，并在 `SealedTsChunk` 上记录对应的 `s3_key`。更重要的是，查询链路支持**透明的 S3 冷块回读（Cold Read Fallback）**：当历史压缩块已释放本地内存字节、仅保留元数据时，`collect_range_with_port` 会自动调用 `s3::get_chunk_from_s3` 按需拉回原始 Gorilla 字节并就地解码，同时递增原子计数器 `TS_S3_COLD_READS_TOTAL`（在 `/metrics` 端点以 Prometheus 上游标准名称 `prometheus_tsdb_s3_cold_reads_total` 暴露），对上层 `TS.RANGE` 和 PromQL 查询完全透明。

### 3.4 零外部依赖对接 Prometheus 与 InfluxDB 生态

复用 Rudis 现有的 `--metrics-port` HTTP 监听端口（`src/telemetry.rs` 与 `src/timeseries/http.rs`），我们用纯 Rust 实现了零外部依赖的 Snappy 块解压器与 Protobuf 线协议解码器，直接对外提供经过端到端兼容验证的标准生态接口：

- **Prometheus Remote Write（`POST /api/v1/write`）**：完整支持 Snappy 压缩的 Protobuf `WriteRequest` 线协议，Prometheus、Grafana Agent、VictoriaMetrics `vmagent` 与 OpenTelemetry Collector 零改造即可写入；
- **InfluxDB Line Protocol（`POST /api/v2/write` & `POST /write`）**：原生解析 `measurement,tag=v field=1.0 [ts]` 格式（支持 `ns`/`us`/`ms`/`s` 时间精度），直接兼容 Telegraf 与各类 IoT 采集器；
- **PromQL 递归下降 AST 引擎与 Grafana 元数据 API**：
  - `GET /api/v1/query` & `GET /api/v1/query_range`：基于纯 Rust 手写递归下降语法树 **`PromExpr`** 与统一的瞬时/区间求值器，全面覆盖：
    - **核心基础**：标签选择器（含零外部依赖正则匹配 `=~` / `!~`）、计数器速率函数 `rate()` / `irate()` / `increase()`（内置计数器重置处理）与 `sum` / `avg` / `min` / `max` / `count` 配合 `by (...)` 分组归约；
    - **P0 能力**：`histogram_quantile(phi, expr)`（支持嵌套 `sum by(le) (rate(...))` 计算 P95/P99 分位延迟）与二元算术运算（`*`、`/`、`+`、`-`，完整支持向量-标量及向量-向量按标签对齐计算错误率与比率）；
    - **P1 能力**：排除式分组修饰符 `without(...)`、排序截断 `topk` / `bottomk`、时间偏移 `offset <duration>`，以及子查询 `expr[range:step]` 配合 `*_over_time` 区间聚合；
  - `GET /api/v1/labels`、`GET /api/v1/label/<name>/values`、`GET /api/v1/series`：提供标准元数据发现端点，把 Rudis 配置为 Grafana 的 Prometheus 数据源后，面板可直接自动补全指标名与标签值。

---

## 4. 基准测试与坦诚权衡

### 4.1 测试环境与实测指标

测试环境：**32 物理核 Linux 虚拟机**（`taskset -c 0-15`，Rust `--release` 优化构建，运行 `examples/tsdb_bench.rs`）：

| 测试项目 | 负载规模 | 实测结果 | 相对原始 16 B/点 |
|---|---|---:|---:|
| Gorilla 压缩（监控 Gauge 序列） | 1,000,000 样本（每 256 点封块） | **1.36 B/样本** | **11.8× 压缩** |
| Gorilla 压缩（单调 Counter 序列） | 1,000,000 样本（每 256 点封块） | **2.14 B/样本** | **7.5× 压缩** |
| Gorilla 纯编码吞吐 | 2,000,000 样本 | **58.59M 样本/秒** | — |
| 标签倒排索引构建 | 10,000 条带标签序列 | **37.5 ms** | — |
| 多标签交集查询（命中 100 条） | 10,000 条序列中筛选 | **71.8 µs/次** | — |
| 8 线程并发写入 + 实时 Gorilla 封块 | 800 条序列 × 2,000 点（160 万点） | **14.58M 样本/秒** | 0.11 秒完成 |

### 4.2 坦诚权衡：Rudis TSDB 的适用边界

1. **它非常擅长的场景**：高吞吐实时指标写入、亚毫秒热窗监控查询、单进程零运维内嵌监控、以及 RedisTimeSeries / 轻量 VictoriaMetrics 替代场景（配合 WAL + S3 归档）。
2. **它目前不试图替代专门列存 OLAP TSDB 的区间**：对于跨越数月/数年的数十亿行复杂 SQL/Parquet 向量化扫描与高基数 Ad-hoc Join，专门的列存分析型 TSDB（ClickHouse / GreptimeDB / QuestDB）或独立冷查询引擎依然是更合适的选择。

### 4.3 本地复现

```bash
# 1. 运行 TSDB 单元测试与端到端集成测试（含 Gorilla、规则、WAL 恢复与 Prometheus/InfluxDB HTTP）
cargo test --lib timeseries
cargo test --test e2e_timeseries

# 2. 运行 TSDB 压缩率、倒排索引与 8 线程写入基准测试
cargo run --release --example tsdb_bench
```

---

## 5. CNCF PromQL 官方合规测试与竞品 Gap 分析（对比 Prometheus / VictoriaMetrics / GreptimeDB）

### 5.1 CNCF `prometheus/compliance` 实测结果（23 / 23 通过，100.0%）

为了避免“自说自话式兼容”，我们直接拿 **CNCF 官方 `prometheus/compliance`（`promql-test-queries.yml`）** 里的 23 类核心查询对 Rudis TSDB 进行了逐项实测。随着全新递归下降 AST（`PromExpr`）及 P0+P1 能力落地，合规通过率从早期的 17/23（73.9%）跃升至 **23 / 23（100.0%）**：

- **向量选择器与元数据（全部通过）**：裸指标名、`=`、`!=`、`=~`、`!~`、多标签组合筛选，以及 `/api/v1/labels`、`/api/v1/series` 与真实 Snappy Protobuf `POST /api/v1/write`；
- **聚合与分组修饰符（全部通过）**：`sum` / `avg` / `max` / `min` / `count` 配合 `by (...)` 与 **`without (...)`**，以及 **`topk` / `bottomk`** 排序截断；
- **速率、分位与算术运算（全部通过）**：`rate(...[1m])`、`increase(...[1m])`、**`histogram_quantile(0.95, sum by(le) (rate(...)))`**，以及向量-标量、向量-向量二元算术运算（`*`、`/`、`+`、`-`）；
- **时间偏移与子查询（全部通过）**：**`offset <duration>`** 时间偏移修饰符，以及 **`expr[range:step]`** 子查询嵌套与 `*_over_time` 区间聚合。

### 5.2 与主流时序引擎对比

| 维度 | Prometheus | VictoriaMetrics | GreptimeDB | Rudis TSDB v2 |
|---|---|---|---|---|
| **压缩率（字节/样本）** | ~1.3–2.0 B | **~0.8–1.2 B**（Gorilla + Zstd） | 列存高压缩 | **1.36–2.14 B**（Gorilla 7.5×–11.8×） |
| **CNCF PromQL 合规覆盖** | **100%** | ~98%+（MetricsQL） | 高（PromQL + SQL） | **100.0%（23/23 核心场景全部通过）** |
| **协议与进程形态** | 独立服务（Remote Write / PromQL） | 独立服务（多协议） | 分布式/独立服务（SQL + PromQL） | **单进程内嵌（`TS.*` + Remote Write + Influx + PromQL）** |
| **冷热分层** | 本地盘 + Thanos/Mimir | 本地盘 + 对象存储 | 本地 + S3 Parquet | **块级 WAL + S3 透明冷回读** |

### 5.3 优先级演进路线图

| 优先级 | 能力项 | 当前状态 | 核心价值 |
|---|---|---|---|
| **P0** | `histogram_quantile()` + 二元运算符（`*`、`/`、`+`、`-`） | **已实现（23/23 通过）** | 打通微服务的 P95/P99 延迟分位图与请求错误率公式 |
| **P1** | `without(label)`、`topk` / `bottomk`、`offset`、子查询 `expr[range:step]` | **已实现（23/23 通过）** | CNCF `prometheus/compliance` 23 类核心场景 100% 通过 |
| **P2** | Zstd 二次压缩 + Parquet / Arrow 长期冷数据导出 | 规划中 | 进一步压低长期存储成本，承接跨月/跨年海量历史指标的离线 OLAP 分析 |

---

*上一篇：[第 13 篇：贡献指南与代码库地图](13-contributing-guide-and-codebase-map.md) · [返回系列目录](README.md) · 下一篇：[第 15 篇：可观测性三合一 — Metrics、Logs 与 Traces 同进程联动与架构取舍](15-unified-observability-metrics-logs-traces.md)*
