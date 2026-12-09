# 第 11 章：原生时序引擎（TSDB v2）与三合一统一可观测性（Metrics / Logs / Traces）

> **本章阅读目标**：先用纯文字把 Rudis 原生时序引擎（`src/timeseries/`）和三合一统一可观测性引擎（`src/observability/` + `src/telemetry.rs`）的架构设计、数据分区与完整读写归档链路彻底讲清楚，再精选 6 段最核心的真实源码，通过行内中文注释把 Gorilla 位压缩、倒排标签索引、64 KiB 缓冲 WAL、零依赖 OTLP Protobuf/Gzip/Chunked 解码与三合一关联查询以及关键 Rust 语法一并讲透。
>
> **涉及源码**：
> - `src/timeseries/gorilla.rs`（343 行）：纯 Rust `BitWriter`/`BitReader`、Gorilla Delta-of-Delta 时间戳编码与 IEEE-754 `f64` XOR 有效位窗口压缩
> - `src/timeseries/mod.rs`（1,858 行）：32 分片锁条带存储（`TsEngine`）、倒排标签索引（`InvertedLabelIndex`）、流式降采样聚合规则（`CompactionRule`）、二进制 `TSCH` WAL 持久化与 S3 冷块透明回源
> - `src/timeseries/http.rs`（918 行）：零外部依赖 Snappy 解压、Prometheus Remote Write、InfluxDB Line Protocol 与 PromQL HTTP 查询接口
> - `src/observability/mod.rs`（948 行）：`hash(trace_id) % 32` Span+Log 同分片共置、64 KiB `BufWriter` 二进制 `OBSS`/`OBSL` WAL、TTL 保留期 GC、`OBSB` S3 冷 Trace 归档包与透明冷读回源、三合一关联查询 `correlate_by_trace_id_for_port`
> - `src/observability/http.rs`（1,147 行）& `src/telemetry.rs`（`Transfer-Encoding: chunked` 解码）：纯 Rust `OtlpPb` Protobuf 线协议解码、`flate2` gzip 解压、OTLP/Loki/Tempo HTTP 适配与 `/api/v1/correlate` 接口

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
6. **开源协议 HTTP 适配（`src/timeseries/http.rs`）**：内建纯 Rust Snappy 解压与 Protobuf 线协议解析器，原生承接 Prometheus Remote Write（`POST /api/v1/write`）、InfluxDB Line Protocol（`POST /api/v2/write`、`/write`）以及 PromQL 瞬时/区间查询（`GET /api/v1/query`、`/api/v1/query_range`、`/api/v1/labels`、`/api/v1/series`）。

### 2. `src/observability/`（三合一统一可观测性）做了什么？

可观测性引擎把 Traces、Logs 与上面的 Metrics TSDB 无缝融为一体，核心流程分为五个环节：

1. **`hash(trace_id) % 32` 同分片共置（`ObsEngine`）**：全局 `OBS_ENGINE` 同样划分为 `OBS_SHARDS = 32` 个 `RwLock<ObsShard>` 分片。所有 Span 和携带 `trace_id` 的 Log 都按 `hash_key(trace_id) & 31` 落入**同一个 `ObsShard`** 的 `traces` 与 `trace_logs` 两张哈希表。这种共置设计带来双重收益：
   - 写入侧：随机 UUID `trace_id` 天然把流量均匀打散到 32 个分片，彻底消除热门服务写入热点；
   - 查询侧：按 `trace_id` 拉取完整调用树 + 全部关联日志只需**单分片、零跨核、一次读锁**。不带 `trace_id` 的独立日志则按 `hash(service) % 32` 散列存入 `recent_logs` 有界环形缓冲。
2. **64 KiB `BufWriter` 持久二进制 WAL**：开启观测持久化后，`OBS_WALS` 为每个端口维护一个长期打开的文件句柄，外包 64 KiB 的 `BufWriter<File>`，避免每条 Span/Log 都触发一次 `open` + `write` 系统调用。Span 按 `b"OBSS"` 魔数、Log 按 `b"OBSL"` 魔数写入 `rudis_obs_wal_{port}.log`，在保留完整落盘耐久性的同时把吞吐推升至百万级事件/秒；重启时 `recover_obs_wal` 顺序重放并安全忽略崩溃截断的半截尾帧。
3. **零外部 Protobuf 依赖的 OTLP + Gzip + Chunked 接入**：OpenTelemetry Collector 在生产环境中默认使用 `Transfer-Encoding: chunked` + `Content-Encoding: gzip` + `application/x-protobuf` 推送遥测数据。请求进入后按三层流水线处理：
   - 传输层（`src/telemetry.rs`）：识别 `Transfer-Encoding: chunked` 头后，按十六进制块长度循环读取并拼接完整请求体（附 16 MiB 上限防内存打爆，超限直接回 `413 Payload Too Large`）；
   - 压缩层（`src/observability/http.rs::try_handle_obs_http`）：检测 `Content-Encoding: gzip` 后经 `flate2::read::GzDecoder` 实时解压；
   - 协议层：使用手写极简线协议解码器 `OtlpPb` 直接解析 OTLP Metrics/Traces/Logs Protobuf（零 `prost`/`tonic` 依赖），同时兼容 OTLP JSON、Grafana Loki（`/loki/api/v1/push`、`/loki/api/v1/query_range`）和 Grafana Tempo（`/api/traces/{id}`、`/api/search`）。
4. **TTL 保留期 GC 与 `OBSB` S3 冷 Trace 归档回源**：每个分片按 `RUDIS_OBS_MAX_TRACES_PER_SHARD`（默认 8,192）和 `RUDIS_OBS_RETENTION_SECS`（默认 24 小时）淘汰过期 Trace。淘汰时 `evict_trace_and_archive` 会把该 `trace_id` 对应的全部 Span 与共置 Log 一起打包成 `b"OBSB"` 二进制包，非阻塞投递到 `s3::enqueue_obs_upload` 归档至 `obs/traces/{trace_id}.bin`，并在内存 `cold_trace_index` 记下 S3 对象键。后续查询未命中热内存时，`get_trace_and_logs_for_port` 自动查冷索引并从 S3 透明拉回解压。
5. **一键三合一关联查询（`/api/v1/correlate`）**：收到 `GET /api/v1/correlate?trace_id=...&window_pad_ms=...` 时，`correlate_by_trace_id_for_port` 先单分片零跳取出该 Trace 的全部 Span 和关联 Log（热内存或 S3 冷回源），汇总出涉及的去重服务列表 `services` 与时间包络 `[start_ms, end_ms]`，再向左右各扩宽 `window_pad_ms`（默认 30 秒），调用 TSDB 倒排索引一次性拉出这些服务在该时间窗内的全部指标序列，在单次 HTTP 响应中返回完整的「调用链 + 日志 + 指标」现场。

### 关键规格与实测指标速览

| 维度 | TSDB v2（`src/timeseries/`） | 统一可观测性（`src/observability/`） |
|---|---|---|
| 分片并行度 | 32 分片 `RwLock<TsShard>`（按 `hash(key) & 31`） | 32 分片 `RwLock<ObsShard>`（按 `hash(trace_id) & 31` 共置） |
| 核心编码 / 压缩 | Gorilla Delta-of-Delta + IEEE-754 XOR（256 点/块，1.3–2.2 B/sample，8×–12× 压缩） | 紧凑小端二进制帧（`OBSS` / `OBSL` / `OBSB`）+ OTLP Gzip/Protobuf |
| 持久化 WAL | `TSCH` 块级二进制 WAL（`rudis_ts_wal_{port}.log`） | 64 KiB `BufWriter` 持久流式 WAL（`rudis_obs_wal_{port}.log`，约 2.25M events/s） |
| 冷存储归档 | 封块归档 S3，`collect_range_with_port` 透明冷读 | 淘汰 Trace 打包 `OBSB` 归档 S3，`get_trace_and_logs_for_port` 透明冷读 |
| 开源协议生态 | Redis `TS.*`、Prometheus Remote Write & PromQL、InfluxDB Line Protocol | OTLP/HTTP（Protobuf & JSON，Gzip & Chunked）、Loki、Tempo、`/api/v1/correlate` |

### 核心函数定位表

| 位置 | 符号 | 职责 |
|---|---|---|
| `src/timeseries/gorilla.rs:L88-L190` | `encode_chunk` / `encode_xor_value` | Gorilla Delta-of-Delta 时间戳 + IEEE-754 `f64` XOR 有效位窗口压缩 |
| `src/timeseries/mod.rs:L89-L111` | `CompactionRule::observe` | 流式时间桶累加器，跨桶自动闭合产出降采样点 |
| `src/timeseries/mod.rs:L181-L303` | `Series::push` / `collect_range_with_port` | 活跃缓冲维护、256 点封块、保留期裁剪与 S3 冷块透明回源 |
| `src/timeseries/mod.rs:L493-L550` | `InvertedLabelIndex::query` | 正向标签倒排交集 + 负向/正则二次过滤 |
| `src/timeseries/mod.rs:L588-L630` | `TsEngine::upsert_sample` | 32 分片写入、新序列建倒排、WAL 持久化与降采样级联写入 |
| `src/timeseries/http.rs:L828-L906` | `try_handle_ts_http` | Prometheus Remote Write / InfluxDB / PromQL HTTP 路由总分发 |
| `src/observability/mod.rs:L160-L236` | `ObsShard::evict_trace_and_archive` / `evict_expired` | 容量与 TTL 淘汰并将 Span+Log 打包 `OBSB` 归档至 S3 |
| `src/observability/mod.rs:L280-L305` | `append_obs_wal_record` / `flush_obs_wal` | 64 KiB `BufWriter` 持久句柄二进制 WAL 写入与优雅关停刷盘 |
| `src/observability/mod.rs:L429-L460` | `encode_trace_bundle` / `decode_trace_bundle` | `OBSB` 冷 Trace 归档包编解码 |
| `src/observability/mod.rs:L730-L747` | `get_trace_and_logs_for_port` | 单分片零跳热查 + S3 冷归档透明回源 |
| `src/observability/mod.rs:L884-L948` | `correlate_by_trace_id_for_port` | 三合一关联：单分片 Span+Log + TSDB 倒排服务指标时间窗拼接 |
| `src/observability/http.rs:L26-L90` | `OtlpPb` | 零外部依赖的 Protobuf 线协议解码器（Varint/Fixed64/Bytes/Skip） |
| `src/observability/http.rs:L1012-L1060` | `try_handle_obs_http` | `flate2` Gzip 解压 + OTLP Protobuf/JSON / Loki / Tempo / Correlate 分发 |
| `src/telemetry.rs:L637-L695` | HTTP `chunked` 解码循环 | 增量读取十六进制分块帧并附 16 MiB 防打爆上限 |

---

## 二、核心源码精读

下面精选本章最关键的 6 段真实代码。所有算法细节与 Rust 关键语法（`OnceLock`、`RwLock`、`BufWriter`、`AtomicU64`、`BTreeSet` 集合交集、`f64::to_bits()`、位操作）均以中文注释直接写在对应代码旁。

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
