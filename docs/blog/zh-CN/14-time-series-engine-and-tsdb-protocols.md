# 第 14 篇：时间序列引擎揭秘 — Gorilla 压缩、标签倒排索引与 Prometheus/InfluxDB 生态对接

*《[Rudis 内部原理](README.md)》系列第 14 篇。*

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
| **协议生态** | `TS.*` (RESP) | Remote Write + PromQL (HTTP) | Line Protocol + SQL/Flux | `TS.*` + Remote Write + Line Protocol + PromQL-lite |
| **存储压缩** | Gorilla 块 | Gorilla / Zstd 块 | 列存 + Delta/RLE | 纯 Rust Gorilla（DoD + XOR）块 |
| **多核写入** | 单线程 | 多核并发 | 多核并发 | 32 分片锁条带并发写入 |
| **持久化与归档** | RDB / AOF | 本地 TSDB 块 + 对象存储 | 本地列存 + Parquet/S3 | 块级二进制 WAL + S3 异步冷归档 |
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
                 │           Rudis TSDB v2 (32 分片并发引擎)          │
                 │                                                  │
                 │  ┌────────────────────┐  ┌────────────────────┐  │
                 │  │ 32 路锁条带 TsShard │  │ 标签倒排索引        │  │
                 │  │  ├─ active 热缓冲   │  │ (k,v) -> 序列集合   │  │
                 │  │  ├─ Gorilla 压缩块  │  │ O(命中数) 集合求交  │  │
                 │  │  └─ 流式降采样规则   │  └────────────────────┘  │
                 │  └─────────┬──────────┘                          │
                 └────────────┼─────────────────────────────────────┘
                              │ 每满 256 点自动封块（Gorilla 压缩）
                              ▼
             ┌─────────────────────────────────────────────┐
             │ 本地块级二进制 WAL (启动自动恢复) + S3 异步冷归档 │
             └─────────────────────────────────────────────┘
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

### 3.3 块级二进制 WAL 持久化与 S3 异步归档

每当一个 Gorilla 压缩块封口，引擎把它以紧凑的二进制记录（魔数 `TSCH` + key + retention + labels + 时间范围 + Gorilla 压缩字节）追加写入数据目录下的 `rudis_ts_wal_{port}.log`；进程优雅停机时自动把所有未满 256 点的 `active` 热缓冲也封块落盘；重启时由 Shard 0 一次性顺序回放恢复所有序列与倒排索引。如果配置了 `--s3-snapshot-uri`，封口块还会通过现成的异步后台队列 `s3::enqueue_chunk_upload` 零阻塞归档到对象存储。

### 3.4 零外部依赖对接 Prometheus 与 InfluxDB 生态

复用 Rudis 现有的 `--metrics-port` HTTP 监听端口（`src/telemetry.rs` 与 `src/timeseries/http.rs`），我们用纯 Rust 实现了零外部依赖的 Snappy 块解压器与 Protobuf 线协议解码器，直接对外提供四个标准端点：

- `POST /api/v1/write`：**Prometheus Remote Write**（Snappy + Protobuf `WriteRequest`），Prometheus、Grafana Agent、VictoriaMetrics `vmagent` 与 OpenTelemetry Collector 零改造即可写入；
- `POST /api/v2/write` & `POST /write`：**InfluxDB Line Protocol**（`measurement,tag=v field=1.0 [ts]`，支持 `ns`/`us`/`ms`/`s` 精度），直接兼容 Telegraf 与各类 IoT 采集器；
- `GET /api/v1/query` & `GET /api/v1/query_range`：**Prometheus / Grafana JSON 查询 API**，支持标签选择器与 `avg/sum/min/max/count` 聚合，可直接把 Rudis 配成 Grafana 的 Prometheus 数据源。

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
2. **它目前不试图替代专门列存 OLAP TSDB 的区间**：对于跨越数月/数年的数十亿行复杂 SQL/Parquet 向量化扫描、高基数 Ad-hoc Join 与完整 PromQL 函数库（如 `histogram_quantile`、子查询嵌套），专门的列存分析型 TSDB（ClickHouse / GreptimeDB / QuestDB）或完整版 VictoriaMetrics 依然是更合适的选择。

### 4.3 本地复现

```bash
# 1. 运行 TSDB 单元测试与端到端集成测试（含 Gorilla、规则、WAL 恢复与 Prometheus/InfluxDB HTTP）
cargo test --lib timeseries
cargo test --test e2e_timeseries

# 2. 运行 TSDB 压缩率、倒排索引与 8 线程写入基准测试
cargo run --release --example tsdb_bench
```

---

*上一篇：[第 13 篇：贡献指南与代码库地图](13-contributing-guide-and-codebase-map.md) · [返回系列目录](README.md) · 下一篇：[第 15 篇：可观测性三合一 — Metrics、Logs 与 Traces 同进程联动与架构取舍](15-unified-observability-metrics-logs-traces.md)*
