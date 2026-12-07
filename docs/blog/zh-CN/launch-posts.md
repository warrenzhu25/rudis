# Rudis 推广文稿（中文审阅版）

> 面向一线后端、架构师与运维读者，用大白话讲清楚**为什么要造这个轮子**、**具体怎么解的**、**实测数据与局限**（全部附可一键复现脚本）。

---

## 一、V2EX（`/go/share` 分享创造）版

**标题：**
> 开源了一个用 Rust + `io_uring` 写的 Redis 兼容内存数据库 Rudis（无 `fork()` 快照、免 Sentinel 高可用、云上灰故障自愈）

**正文：**

大家好，分享一个我业余时间从零用 Rust 写的开源 Redis 兼容内存数据库 **Rudis**：https://github.com/warrenzhu25/rudis （MIT 协议）

### 为什么我会想自己造一个 Redis 替代品？

用和学 Redis / Valkey 这么多年，有 6 个痛点一直让我觉得“不太对劲”，干脆自己动手从头解一遍：

1. **都什么年代了，核心执行还在单线程？**
   现在一台普通云主机动辄 16 / 32 / 64 核，传统 Redis / Valkey 即便开了多线程 I/O，真正执行命令的还是单线程，写密集场景大量核心干坐着。我也想过直接给上游提代码，但实在不太喜欢在满屏 C 指针和手写边界判断里抓内存 Bug——选 **Rust** 是因为它的内存安全与类型系统能把很多并发和数据竞争问题直接拦在编译期。
2. **受够了 `fork()` 做 RDB 快照带来的内存税**
   每次 `BGSAVE` 依赖操作系统 `fork()`，写时复制（CoW）逼着你必须预留大量冗余内存，大内存实例还容易抖动。Rudis 从第一天就做了**无 `fork()` 一致性 RDB 快照**和**零落盘流式增量 RDB**。
3. **集群扩缩容太慢、太不可控**
   传统逐 Key `MIGRATE` 在大集群扩缩容时既慢又难控制。Rudis 实现了**在线原子槽迁移（ASM）**，配合步进式写时复制，可在线完成千级槽位秒级平滑迁移。
4. **为了高可用还要再单独养一套 Sentinel 集群，太浪费**
   节点自己检测自己不就好了吗？专门再部署一套 Sentinel 集群既浪费机器又多一层运维故障面。Rudis 内建了**免 Sentinel 的 1M+2R 高可用**（节点内置投票选主，同时兼容 Sentinel 发现 API，现有客户端零改动直连）。
5. **云上 VM 并不独占物理机，灰故障太难防**
   生产环境几乎都跑在云上，底层宿主机邻居抢占（CPU Steal）、个别慢 Replica 撑爆网络缓冲区、云盘 `fsync` 偶发卡顿，节点没死但业务已经被拖垮。我希望数据库天生具备**灰故障诊断与自动缓解**能力。
6. **不想再看十篇调优文章、半夜爬起来手动改参数**
   学 Redis 时到处都是教你怎么调 `maxmemory`、怎么调 `client-output-buffer-limit`、怎么翻 `SLOWLOG` 查慢查询、怎么排查 Hot Key / Hot Slot。我觉得数据库完全可以基于简单清晰的规则**自己诊断、自己调优、自己修复**，把人工干预降到最低。

---

### 具体做到了什么？（全部附仓库内可复现脚本）

- **Thread-per-Core + `io_uring` 多核架构**：每核独占分片数据和事件循环，请求路径零全局锁（Rust 的单线程指针由编译器静态禁止跨核访问，连跨核原子同步开销都省掉了）。原生兼容 RESP2/RESP3、Redis Cluster 和 Memcached 文本协议，现有客户端零改动直连。
- **16 核实测与客观边界**（32 物理核 Linux 虚拟机，服务端 16 核 vs 压测 16 核，1 KB Value，`scripts/benchmark_multicore_suite.py`）：
  - `SET`（pipeline 16）：**261 万 ops/s**（Dragonfly v2.1 为 238 万，16 I/O 线程 Valkey 9.2 为 56 万）
  - `GET`（pipeline 16）：**239 万 ops/s**（Dragonfly v2.1 为 163 万，Valkey 9.2 为 132 万）
  - 10 键随机 `MGET` / `DEL`：**102 万 / 85 万 ops/s**
  - **也客观说一下我们不如竞品的地方**：在 8 核无 pipeline 的 `SET` 和 10 键 `DEL` 上，Valkey 9.2 表现更优（单主线程没有跨核跳转开销）；在 32 B 不可压缩小值上，Rudis 单键 RSS（95 B）比 Valkey（89 B）多约 6 B、比 Dragonfly（87 B）多约 8 B（不过 1 KiB 值上 Rudis 为 1,142 B，比 Valkey 省 15%）。
- **零停机从 Redis / Valkey 迁移**：零落盘流式增量 RDB（20 万 Key / 132.6 MB 实测 **0.201s / 658.9 MB/s**，切流 **0.39 ms**；`scripts/test_valkey_migration.py`），支持 `rdb-skip-unsupported-modules` 跳过 Redis Stack 模块键；Rudis 之间原生每核并行复制达 **789.5 MiB/s**。
- **免人工自诊断 & 云上灰故障自愈（零热路径开销、零新增配置开关）**：
  - 启动自动探测 SMT / NUMA / IRQ / cgroup 边界完成硬件感知配置；
  - `AUTOTUNE DIAGNOSE` 自动归因慢查询；Hot Key 阴影缓存 & Hot Slot 自动均衡；自适应 LZF 压缩（1 KiB JSON 省 **−80.8% `used_memory` / −66.0% RSS**）；
  - **慢 Replica 自动保主**（Master 内存 ≥85% 且慢节点持续积压时精准只断最慢从节点，健康节点零影响）、**单核 CPU Steal 自动避让**（`/proc/stat` + `sched_setaffinity` 迁往空闲健康核）、**慢盘 AOF `fsync` 自动降级**（`no-appendfsync-on-rewrite`），全部指标已接入现成 Prometheus 告警与 Grafana 面板。
- **硬核验证**：跑通 **89 套未修改的官方 Redis/Valkey TCL 测试套件** + 7 大 SDK 矩阵 + **8 场景集群混沌工程套件**（`scripts/chaos_cluster.py`，36 秒全绿：主节点 `SIGKILL`、`SIGSTOP` 脑裂降级、ASM 槽迁移中途杀进程、非对称断连 `PSYNC2 +CONTINUE`、慢 Replica 保主、80ms WAN 抖动代理，验证 0 丢 `WAIT 1` 写、0 panic）。

### 坦诚的边界说明
目前是 `v0.1.0` 个人维护项目，暂不建议直接替换核心生产 Redis：
- 多分片下跨分片多 Key Lua 需要 `{hash_tag}`（或单线程模式 `--threads 1`）；
- Docker 默认 seccomp 会拦截 `io_uring`（Rudis 会自动平滑回落到 `epoll`）。

### 5 秒上手体验
```bash
docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello rudis
```

仓库里还整理了 **13 篇中文内部原理深度博客**（含非 Rust 读者友好的白话注释、完整复现命令与真实踩坑复盘）：https://github.com/warrenzhu25/rudis/blob/main/docs/blog/zh-CN/README.md

欢迎大家试用、提 Issue 或拍砖！

---

## 二、知乎 / 掘金 首发长文大纲（推荐第 1 篇）

**标题：**
> 受够了单线程、`fork()` 内存税和半夜手动调参：我用 Rust + `io_uring` 从零写了一个 Redis 兼容数据库

**核心主线（直接按你的 6 个初衷展开，共鸣感极强）：**
1. **初心与痛点**：单核浪费多核 + 告别 C 指针心理负担；告别 `fork()` RDB 内存预留；告别慢而难控的扩缩容；干掉多余的独立 Sentinel 集群；直面云上共享 VM 灰故障与“人工调参地狱”。
2. **一图看懂架构**：贴 `docs/assets/rudis-architecture.png`，用大白话讲清 Thread-per-Core 为什么省掉了跨核锁与原子指令开销。
3. **客观基准与优缺点并陈**：放 16 核对比表、658 MB/s 流式迁移、−80.8% LZF 压缩，同时坦诚列出 8 核无 pipeline 和 32 B 小值上 Valkey/Dragonfly 占优的场景，并给出每项的一键复现命令。
4. **“自己诊断、自己修复”的云上运维哲学**：讲清楚 Hot Key/Hot Slot 自适应、慢查询自动归因、以及慢 Replica 保主 / CPU Steal 避让 / 慢盘降级三条极简规则 + 8 场景混沌工程实况。
5. **结尾导流**：5 秒 Docker 命令 + GitHub 仓库 + 13 篇中文系列博客目录。
