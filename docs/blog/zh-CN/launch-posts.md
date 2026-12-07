# Rudis 推广文稿（中文审阅版）

> 面向一线后端、架构师与运维读者，不要求熟悉 Rust。卖点聚焦三条：**多核 thread-per-core 架构、Redis 协议兼容、从 Redis / Valkey 在线迁移**。灰故障自愈、混沌测试作为可靠性佐证；其余子系统（向量检索、Search、JSON、NVMe 分层、MCP 等）统一说明为实验性功能，不作为主打。
>
> 写作原则：每个数字都能在仓库里找到出处和复现脚本，并写清楚测试条件；能说"持平"就不说"更快"。

---

## 一、V2EX（`/go/share` 分享创造）版

**标题：**
> 开源了一个用 Rust + `io_uring` 写的 Redis 兼容内存数据库 Rudis：thread-per-core 架构，可从 Redis/Valkey 在线迁移

**正文：**

大家好，分享一个我业余时间用 Rust 写的 Redis 兼容内存数据库 **Rudis**：https://github.com/warrenzhu25/rudis （MIT 协议）

### 为什么做这个项目？
Redis / Valkey 开启 I/O 多线程后，网络读写可以并行，但命令执行仍集中在主线程；RDB 快照依赖 `fork()`，大内存实例上写时复制会带来内存和延迟抖动。我想试试另一条路：

- **Thread-per-Core、无共享**：每个 CPU 核心独占一份 keyspace 分片和自己的 `io_uring` 事件循环。单 key 命令在所属核上执行，请求路径上没有全局锁；跨分片的 `MGET`/`MSET` 走核间无锁 SPSC 队列，加 1024 条带的 seqlock 保证原子性。
- **快照不用 `fork()`**：各分片自己生成 RDB，不依赖进程级写时复制。
- **协议兼容**：RESP2 / RESP3、Redis Cluster 和 Memcached 文本协议，`redis-cli`、`go-redis`、`redis-py`、`ioredis`、`lettuce`、`valkey-glide` 等客户端不用改代码。

### 几组实测数据（都有仓库内脚本可复现）

1. **16 核吞吐**（32 物理核的 Linux VM，服务端和压测客户端各占 16 个不同物理核，1 KB value，`memtier_benchmark`，3 轮取中位数）
   - `SET` pipeline 16：Rudis 261 万 ops/s，Dragonfly v2.1 238 万，Valkey 9.2（16 I/O 线程）56 万
   - `GET` pipeline 16：Rudis 239 万，Dragonfly 163 万，Valkey 132 万
   - 10 键随机 `MGET` / `DEL`：Rudis 102 万 / 85 万，约为 Dragonfly 的 2.4× / 2.1×
   - 各引擎启动参数写在 README 里；这是单机测试结果，不同硬件和负载下会有差异。
2. **从 Redis / Valkey 在线迁移**
   - Rudis 可以直接作为 Valkey 的副本做全量同步，RDB 边收边按 key 分发给各核并行加载，不先落盘。
   - 实测 20 万 key（132.6 MB）全量同步 0.201 秒（658.9 MB/s，和 Dragonfly 基本持平）；同步期间并发写入 0 丢失；`REPLICAOF NO ONE` 提升耗时 0.39 ms。实际业务切换的停顿取决于客户端或代理多快切到新地址。
   - 迁移 Redis Stack 数据时，可以用 `CONFIG SET rdb-skip-unsupported-modules yes` 跳过不支持的模块键，同步不会中断。
3. **内存**
   - 1M × 1 KiB 随机值：1,142 B/key，比 Valkey 9.2 的 1,346 B/key 少约 15%；
   - 可选自适应 LZF 字符串压缩：1 KiB JSON 场景下 `used_memory` 降 80.8%、RSS 降 66.0%（压缩率取决于数据本身，随机数据基本压不动）。
4. **灰故障自动保护**（后台每秒采样，不在命令热路径上）
   - 慢副本：某个副本输出缓冲持续积压、且主库内存 ≥ 85% 时，只断开这一个慢副本；
   - CPU steal：读取 `/proc/stat` 每核 steal%，某分片所在核持续被宿主机抢占时，把它迁到允许范围内的空闲核；
   - 慢盘：监测 `fsync` 耗时和 Linux IO PSI，慢盘时自动开启 `no-appendfsync-on-rewrite`。
   - 附带 Prometheus 告警规则和 Grafana 面板。
5. **测试**
   - 89 套 Redis/Valkey 官方 TCL 测试套件，加 7 个语言 SDK 的兼容矩阵；
   - 8 场景集群混沌测试（主节点 `SIGKILL`、`SIGSTOP` 脑裂、槽迁移中途 `SIGKILL`、非对称断连、淘汰风暴、慢副本、80 ms 抖动网络），每次运行都校验 `WAIT 1` 确认过的写 0 丢失、无脑裂、无 panic。

### 目前的边界
`v0.1.0`，一个人维护，暂不建议直接替换核心生产 Redis：
- 跨分片的多 key Lua 脚本会返回 `CROSSSLOT`（用 `{hash_tag}` 或 `--threads 1` 解决）；
- 只支持 Linux；Docker 默认 seccomp 会拦截 `io_uring`，此时自动回退到 `epoll`；
- 向量检索、Search、JSON、NVMe 分层等子系统还是实验性功能。

<!-- 如开发中大量使用了 AI 编程助手，建议在这里如实说明一句，例如：“开发过程中大量使用了 AI 编程助手，所有改动都经过上述测试把关。” -->

### 快速试用
```bash
docker run --rm -p 6379:6379 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello rudis
```

仓库里还有 13 篇中文原理系列文章（多核架构、内存布局、流式 RDB、混沌测试和踩坑复盘）：https://github.com/warrenzhu25/rudis/blob/main/docs/blog/zh-CN/README.md

最想要的反馈：拿你们的真实命令或负载跑一下，遇到和 Redis 行为不一致的地方，用仓库里的 compatibility issue 模板提给我。

---

## 二、知乎 / 掘金 首发长文大纲

**标题：**
> 用 Rust + `io_uring` 写一个 thread-per-core 的 Redis 兼容数据库：架构取舍、实测数据与在线迁移

**结构建议（素材都在仓库里）：**
1. **问题**：Redis/Valkey 的命令执行集中在单线程、`fork()` 快照的抖动、云上 VM 的灰故障。只陈述机制，不用“卡在 56 万”这类依赖具体配置的说法。
2. **架构图**：贴 `docs/assets/rudis-architecture.png`，讲清楚每核独占分片省掉了什么，以及代价是什么（跨分片多 key 操作要走消息、Lua 跨分片受限）。
3. **实测数据**：16 核吞吐表（附引擎参数和测试拓扑）、流式 RDB 迁移、并行复制、内存占用。每组数据都附脚本链接。
4. **生产细节**：慢副本、CPU steal、慢盘三种灰故障的检测和处理思路，以及 8 场景混沌测试结果。
5. **局限与路线图**：哪些是实验性功能，适合先在什么场景试用。
6. **结尾**：Docker 一行命令、GitHub 地址、系列文章目录，以及具体的反馈请求。
