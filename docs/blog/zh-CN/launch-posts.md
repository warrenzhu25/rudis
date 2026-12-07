# Rudis 推广文稿（中文审阅版）

> 本文稿面向 **不熟悉 Rust 细节也能轻松看懂** 的一线后端、架构师与运维读者，聚焦 **Redis 替代、多核极速、零停机迁移、云上灰故障自愈与混沌验证** 五大卖点。

---

## 一、V2EX（`/go/share` 分享创造）版

**标题：**
> 开源了一个用 Rust + `io_uring` 写的 Redis 兼容内存数据库 Rudis（16 核 260 万 QPS、658 MB/s 零停机迁移 Valkey、自带灰故障保主）

**正文：**

大家好，分享一个我业余时间用 Rust 从零实现的 Redis 兼容内存数据库 **Rudis**：https://github.com/warrenzhu25/rudis （MIT 开源协议）

### 为什么做这个项目？
传统 Redis / Valkey 即便开启多线程 I/O，核心命令执行依然是单线程，写密集场景很难吃满现代多核服务器；而且做 RDB 快照依赖 `fork()`，大内存实例容易抖动。

Rudis 采用 **Thread-per-Core（每核独占分片，无共享架构）+ Linux `io_uring` 异步 I/O**：
- 每个 CPU 核心独占一份数据和独立的事件循环，请求路径上**完全没有全局锁**（因为数据只归当前核独占，连跨核原子同步开销都省掉了，完全留在 CPU 本地 L1 缓存）；
- 快照完全无需 `fork()`，不会因为写时复制（CoW）造成内存翻倍或延迟毛刺；
- 协议层原生兼容 RESP2 / RESP3、Redis Cluster 和 Memcached 文本协议，现有的 `redis-cli`、`go-redis`、`redis-py`、`ioredis`、`lettuce`、`valkey-glide` 客户端**零改动直连**。

### 最近做完的几个硬核能力（全部有仓库内可复现脚本）

1. **多核实测性能（32 物理核 Linux 虚拟机，服务端 16 核 vs 压测 16 核，1 KB Value）**
   - `SET`（pipeline 16）：**261 万 ops/s**（对比 Dragonfly v2.1 +9.8%，对比 16 I/O 线程 Valkey 9.2 约 **4.6×**）
   - `GET`（pipeline 16）：**239 万 ops/s**（对比 Dragonfly v2.1 +47.3%）
   - 10 键随机 `MGET` / `DEL`：**102 万 / 85 万 ops/s**（对比 Dragonfly v2.1 均 **2× 以上**）
2. **零停机从 Redis / Valkey 在线迁移**
   - 实现了**零落盘流式增量 RDB 解析**：主库一边通过 TCP 发 RDB 流，Rudis 一边按 Key 实时切片分发给各核心并行加载，无需等全量落盘。
   - 实测 20 万 Key（132.6 MB）从真实 Valkey 在线迁移到 Rudis 仅需 **0.201 秒（658.9 MB/s，比 Dragonfly 快 1.06×，业务切流停顿仅 0.39 毫秒）**；Rudis 之间原生每核并行复制可达 **789.5 MiB/s**。
   - 针对 Redis Stack 迁移，新增 `CONFIG SET rdb-skip-unsupported-modules yes` 支持自动跳过不支持的模块键不中断同步。
3. **更省内存的自适应压缩**
   - 40 字节紧凑条目布局，1M × 1 KiB 随机值比 Valkey 省 **15%** RSS；
   - 开启纯 Rust 自适应 LZF 字符串压缩后（默认内存到 80% 也可自动开启），1 KiB JSON 场景 `used_memory` 下降 **80.8%**、RSS 下降 **66.0%**。
4. **面向云上 VM 的「零配置灰故障自愈」**
   生产中最头疼的往往不是直接 `kill -9` 宕机，而是进程活着但局部拖慢的灰故障。Rudis 在每秒一次的后台采样里加了 3 条零热路径开销、免运维配置的自动保护：
   - **慢 Replica 保主**：某从节点网络缓冲区持续积压且 Master 内存 ≥ 85% 时，自动**精准只断开这一个最慢的从节点**释放内存保主，健康从节点零影响；
   - **物理核邻居抢占（CPU Steal）避让**：解析 Linux `/proc/stat` 每核 `steal%`，检测到某分片所在物理核被宿主机邻居持续抢占时，自动把该分片迁到允许范围内的健康空闲核；
   - **慢磁盘 / AOF `fsync` 保护**：监测落盘耗时与 Linux IO PSI，慢盘时自动开启 `no-appendfsync-on-rewrite` 保护前台延迟。
   - 全部指标已接入现成的 Prometheus 告警规则与 Grafana 面板。
5. **用混沌工程与官方测试套件验证可靠性**
   - 跑通 **89 套未修改的官方 Redis/Valkey TCL 测试套件** + 7 大主流语言 SDK 矩阵；
   - 跑通 **8 场景实时集群混沌工程套件**（36 秒全绿：主节点 `SIGKILL`、冻结 8 秒 `SIGSTOP` 脑裂降级、在线槽迁移中途 `SIGKILL`、非对称断连 `PSYNC2 +CONTINUE` 增量追平、内存淘汰风暴、慢 Replica 保主、80ms 高 RTT 抖动网络代理），全程验证 **0 丢 `WAIT 1` 确认写、0 脑裂、0 panic**。

### 坦诚的边界说明
目前是 `v0.1.0` 个人维护项目，暂不建议直接替换核心生产 Redis：
- 跨分片的多 Key Lua 脚本会返回 `CROSSSLOT`（用 `{hash_tag}` 或 `--threads 1` 可解）；
- Docker 默认 seccomp 会拦截 `io_uring`（Rudis 会自动平滑回落到 `epoll` 正常运行）。

### 5 秒上手体验
```bash
docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello rudis
```

仓库里还写了 **13 篇中文内部原理系列博客**（从多核架构、内存布局、流式 RDB 到混沌工程和踩坑复盘，非 Rust 专家也能看懂）：https://github.com/warrenzhu25/rudis/blob/main/docs/blog/zh-CN/README.md

欢迎大家试用、提 Issue 或拍砖！

---

## 二、知乎 / 掘金 首发导流长文大纲（推荐第 1 篇）

**标题：**
> 用 Rust + `io_uring` 写一个多核极速 Redis 替代品：16 核 261 万 QPS、0.39ms 零停机迁移与云上灰故障自愈实战

**结构建议（直接复用仓库内已有素材，10 分钟即可成稿）：**
1. **痛点引入**：为什么 16 核云主机跑 Redis/Valkey 写性能卡在 56 万？单核执行 + `fork()` 抖动 + 云上灰故障三大痛点。
2. **架构图一图看懂**：贴 `docs/assets/rudis-architecture.png`，用白话解释「每核独占分片为什么不需要全局锁、比跨核加锁省了什么开销」。
3. **4 组硬核实测数据**：16 核吞吐对比表 + 658 MB/s 流式 RDB（0.39ms 切流）+ 789 MiB/s 并行复制 + 自适应 LZF 省 80% 内存。
4. **最接地气的生产细节**：讲清楚「慢 Replica 撑爆 Master」「云 VM 单核 CPU Steal」「慢盘卡死主线程」三个真实生产故障的自动保护思路，附 8 场景混沌工程结果。
5. **结尾导流**：放 5 秒 Docker 命令 + GitHub 地址 + 13 篇深度系列目录。
