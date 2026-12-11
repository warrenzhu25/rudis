# Rudis 源码导读

这个系列带你直接读 Rudis 的 Rust 源码。它和[工程博客](../blog/zh-CN/README.md)分工不同：

- **博客**讲“为什么这样设计”：背景、取舍、和 Redis/Valkey/Dragonfly 的对比、压测数据。
- **源码导读**讲“代码怎么写的”：一个模块由哪些文件组成、一条请求在代码里怎么走、关键函数逐段讲解。

两者配合着读效果最好：先读博客对应的一篇了解动机，再读这里对应的一章对照代码。

- **术语表**：[glossary.md](glossary.md)。遇到 Shard、Mailbox、Seqlock、DashTable 这类名词，先查这里。
- **Kindle / 电子书版**：[rudis-source-guide-zh-CN.epub](rudis-source-guide-zh-CN.epub)（内嵌等宽字体，代码缩进不乱）。

---

## 开始之前

**需要的基础**

- Rust：所有权与借用、trait、`async/await`。不熟悉 `Rc<RefCell<T>>`、`Pin`、`Send` 也没关系，[术语表第七节](glossary.md#七rust-语法与惯用法)有简短说明，源码片段里也会就地解释。
- Redis：知道常用命令、pipeline、RDB/AOF、主从复制和 Cluster 槽的基本概念即可。
- Linux：知道 epoll、文件描述符、线程绑核是什么。

**先记住一句话**

> Rudis 给每个 CPU 核起一个线程（Shard），每个 Shard 独占一部分 key 和一个事件循环；key 不在本核时，通过核与核之间的无锁队列（Mailbox）转发。

后面所有章节都是在回答这个模型下的具体问题：线程怎么起（第 1 章）、请求怎么进来（第 2 章）、跨核怎么转发（第 3 章）、数据怎么存（第 4、5 章）、怎么落盘和复制（第 6 章）、怎么组成集群（第 7 章），以及各种扩展功能与安全治理（第 8–12 章）。

**每章的结构**

1. **本章回答的问题**：读之前先看这几个问题，读完能回答就算读懂了。
2. **文件职责与完整流程**：不贴代码，先用文字把流程讲一遍。
3. **核心源码精读**：5–9 段代码，每段前面标出源码位置。
4. **动手验证**：可以直接运行的 `cargo test` 命令。章末附有该模块的代码审计记录，初读可以跳过。

**关于代码片段**

- 片段是**节选**：中文注释是为讲解加的，`// ...` 表示省略了与主题无关的部分，有些片段为了好读把几行合成了一行。以仓库里的真实代码为准。
- “源码位置”里的行号对应当前 `main` 分支。代码会继续变化，行号由 [`scripts/sync_source_refs.py`](../../scripts/sync_source_refs.py) 维护：改完代码后运行 `python3 scripts/sync_source_refs.py --write`，它会按函数名和代码内容重新定位行号，并列出已经和代码对不上的片段。
- 推荐在编辑器里打开仓库对照着读，用“跳转到定义”比按行号找更快。

---

## 推荐阅读路线

按“一条请求从进来到落盘”的顺序读。每一步先读博客、再读源码导读。

| 阶段 | 先读博客 | 再读源码导读 | 读完应该能回答 |
|---|---|---|---|
| 0. 全局地图 | [第 0 篇 总纲](../blog/zh-CN/00-why-we-built-rudis.md)、[第 13 篇 代码地图](../blog/zh-CN/13-contributing-guide-and-codebase-map.md) | — | `src/` 下各目录分别负责什么？ |
| 1. 线程与请求路径 | [第 1 篇 Thread-per-Core](../blog/zh-CN/01-thread-per-core-and-io-uring.md) | [第 1 章](01-startup-and-thread-per-core.md) → [第 2 章](02-resp-parser-and-client-loop.md) → [第 3 章](03-router-and-cross-shard-mailbox.md) | 一条 `GET` 从网卡到回包经过了哪些函数？key 在别的核上时怎么办？ |
| 2. 跨核一致性 | [第 6 篇 倾斜与分片事务](../blog/zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)（前半） | 第 3 章片段 5 | 跨核 `MGET` 为什么不会读到半个 `MSET`？ |
| 3. 存储引擎 | [第 2 篇 存储引擎](../blog/zh-CN/02-storage-engine-and-memory.md)、[第 3 篇 集合结构](../blog/zh-CN/03-collection-data-structures-and-memory-packing.md) | [第 4 章](04-compact-memory-and-dashtable.md) → [第 5 章](05-collections-and-streams.md) | 一条 KV 在内存里长什么样？哈希表怎么扩容？ |
| 4. 持久化与复制 | [第 4 篇 持久化与复制](../blog/zh-CN/04-persistence-replication-and-zero-downtime-migration.md) | [第 6 章](06-persistence-and-replication.md) | 不用 `fork()` 怎么做一致快照？全量同步怎么按核并行？原生 PG/MySQL CDC 怎么工作？ |
| 5. 集群 | [第 5 篇 高可用与扩缩容](../blog/zh-CN/05-cluster-ha-and-live-autoscaling.md) | [第 7 章](07-cluster-ha-and-autoscaling.md) | 主节点挂了怎么选新主？槽迁移最后一步怎么保证不丢写？ |
| 6. 扩展功能（按兴趣选读） | 第 [7](../blog/zh-CN/07-nvme-tiering-and-ai-kv-cache.md)、[9](../blog/zh-CN/09-pubsub-streams-and-kafka-gateway.md)、[11](../blog/zh-CN/11-cloud-native-s3-k8s-operator-and-dx.md) 篇 | [第 8 章](08-nvme-tiering-s3-and-kafka-gateway.md) NVMe / S3 / Kafka | |
| | 第 [8](../blog/zh-CN/08-search-and-hnsw-vector-engine.md) 篇、第 6 篇后半（Lua） | [第 9 章](09-search-vector-and-lua-sandbox.md) 检索 / 向量 / Lua | |
| | 第 [10](../blog/zh-CN/10-autotune-and-gray-failure-self-healing.md) 篇 | [第 10 章](10-autoconfig-autotune-and-ops.md) 自动配置与自愈 | |
| | 第 [14](../blog/zh-CN/14-time-series-engine-and-tsdb-protocols.md)、[15](../blog/zh-CN/15-unified-observability-metrics-logs-traces.md) 篇 | [第 11 章](11-timeseries-tsdb-and-unified-observability.md) 时序与可观测性 | |
| | 第 [6](../blog/zh-CN/06-taming-skew-transactions-and-lua-sandbox.md)、[9](../blog/zh-CN/09-pubsub-streams-and-kafka-gateway.md) 篇 | [第 12 章](12-transactions-pubsub-blocking-and-security.md) 事务 / PubSub / 阻塞 / 安全与关停 | 跨核 `MULTI/EXEC` 如何并行？`WATCH`/Tracking、Pub/Sub、`BlockHub`、ACL/TLS 与优雅关停怎么实现？ |
| 7. 测试 | [第 12 篇 测试与混沌工程](../blog/zh-CN/12-testing-chaos-and-engineering-discipline.md) | 各章末的“动手验证” | 改了一个模块，该跑哪些测试？ |

只想抓主干的话，阶段 0–3 就够了：读完就能看懂 Rudis 最核心的那部分代码。

---

## 全系列目录

**主干：请求路径与存储**

1. [启动与 Thread-per-Core](01-startup-and-thread-per-core.md) — `src/main.rs`、`src/server.rs`、`src/server_mailbox.rs`
   进程怎样拉起 N 个 Shard 线程；每个 Shard 怎样建起自己的事件循环、接收连接、消费跨核消息。
2. [RESP 解析与连接主循环](02-resp-parser-and-client-loop.md) — `src/resp.rs`、`src/connection/client_loop.rs`、`src/connection/squash.rs`
   字节流如何变成 `Command`；pipeline 如何按目标分片折叠成批量消息。
3. [跨核路由与 Mailbox](03-router-and-cross-shard-mailbox.md) — `src/mailbox.rs`、`src/router.rs`
   核与核之间的无锁队列；单键转发、跨核 `MGET` 的拆分与汇总、防撕裂读。
4. [紧凑内存布局与 DashTable](04-compact-memory-and-dashtable.md) — `src/compact.rs`、`src/table.rs`、`src/table/flat.rs`、`src/shard.rs`
   一条 KV 如何压进 40 字节；哈希表如何按段扩容；过期如何处理。
5. [集合类型与 Streams](05-collections-and-streams.md) — `src/pagestore.rs`、`src/table/hash.rs`、`src/zindex.rs`、`src/table/stream.rs`
   Hash/List/Set/ZSet 的小、大两种编码与切换；Stream 消费者组。

**持久化与分布式**

6. [无 `fork()` 持久化、主从复制与原生 CDC](06-persistence-and-replication.md) — `src/redis_rdb.rs`、`src/aof.rs`、`src/replication.rs`、`src/cdc.rs`
   无 `fork()` RDB/AOF、每核并行 `DFLY FLOW` 复制，以及原生 PostgreSQL `pgoutput` / MySQL Binlog v4 CDC、回环流水线写入、`CDC.WAIT` 与原子检查点。
7. [集群、选主与原子槽迁移](07-cluster-ha-and-autoscaling.md) — `src/cluster.rs`、`src/asm.rs`

**扩展功能**

8. [NVMe 分层、S3 与 Kafka 网关](08-nvme-tiering-s3-and-kafka-gateway.md) — `src/tiering.rs`、`src/s3.rs`、`src/kafka/`
9. [全文检索、HNSW 向量与 Lua 沙箱](09-search-vector-and-lua-sandbox.md) — `src/search.rs`、`src/vector.rs`、`src/scripting.rs`
10. [硬件自动配置、自愈、Ops MCP、护栏与 Serverless 模式](10-autoconfig-autotune-and-ops.md) — `src/autoconfig.rs`、`src/autotune.rs`、`src/doctor.rs`、`src/mcp.rs`、`src/telemetry.rs`、`scripts/rudis_mcp_stdio.py`、`src/serverless.rs`
    硬件拓扑绑核与灰故障自愈、7 工具 Ops MCP + Streamable HTTP `POST /mcp` + `stdio` 桥接、连接风暴限流与 `KEYS` 扫描预算护栏，以及多租户 Serverless 模式（6 字节命名空间、Upstash REST、Scale-to-Zero 懒加载、`RWL1` 组提交 WAL 与 Fencing Epoch 亚秒级跨节点切换）。
11. [时序引擎、三合一可观测性与 Lakehouse 加速](11-timeseries-tsdb-and-unified-observability.md) — `src/timeseries/`、`src/observability/`、`src/parquet_export.rs`、`src/telemetry.rs`、`src/lakehouse.rs`、`src/lakehouse_sql.rs`
    TSDB v2（含 Top-K 基数诊断）、OTLP/Loki/Tempo/PromQL、自动 GZIP Parquet 日志冷分层、512-bit Bloom 混合 LogQL 与 Trace 尾部采样，以及原生 Delta Lake / Iceberg 查询加速器（`LH.*`、三层快照感知缓存与可选 `--features lakehouse-sql` DataFusion 后端）。
12. [跨核事务、Pub/Sub、零自旋阻塞与安全治理](12-transactions-pubsub-blocking-and-security.md) — `src/connection/tx.rs`、`src/connection/watch.rs`、`src/connection/tracking.rs`、`src/pubsub.rs`、`src/block.rs`、`src/acl.rs`、`src/tls.rs`、`src/shutdown.rs`
