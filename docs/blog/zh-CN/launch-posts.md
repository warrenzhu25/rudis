# Rudis 推广文稿（中文终稿 · 真实作者口吻版）

> 保持真诚、克制、客观的个人工程口吻：讲清楚为什么做、为什么用 AI + Rust 反而顺手、我们做到了什么、哪些地方不如竞品，以及如何一键自己复现。

---

## 一、博客首篇 / 知乎 / 掘金 精简推广文（可直接首发）

**标题参考（二选一）：**
- *我用 AI Agent + Rust 从零写了一个 Redis 兼容数据库：聊聊多核、免运维自愈与 AI 写 Rust 的真实体验*
- *都 AI 年代了，为什么 Redis 还要靠人半夜手动调参？我用 Rust + `io_uring` 做了个 Redis 兼容数据库 Rudis*

**正文：**

开源一个我业余时间一点点做出来的 Redis 兼容内存数据库 **Rudis**：https://github.com/warrenzhu25/rudis （MIT 协议）

写这个项目并不是为了重复造轮子，而是这几年用 Redis / Valkey 积累了几个一直觉得不太合理的地方，顺便也想做一次真实实验：**如果人只负责提 Idea、做架构和设计判断、守住测试红线，把大量编码交给现在的 AI Coding Agent，到底能不能做出一个接近生产可用的底层系统？**

### 一、为什么想自己重做一个 Redis？

1. **都什么年代了，核心执行还在单线程？**
   现在随便一台云主机都是 16 / 32 / 64 核，传统 Redis / Valkey 即便开了多线程 I/O，核心命令执行依然挤在单线程里，写密集场景大量核心闲着，总觉得不太符合常理。
2. **不喜欢 `fork()` 做 RDB 带来的内存预留税**
   每次快照依赖 `fork()`，写时复制（CoW）逼着你必须留出大量空闲内存，大实例还容易抖动。Rudis 从一开始就坚持**无 `fork()` 一致性 RDB 快照**和**零落盘流式增量 RDB**。
3. **集群扩缩容太慢、太不可控，还要额外养一套 Sentinel**
   老式逐 Key 迁移在大集群下又慢又难控；为了高可用还得单独部署一套 Sentinel 集群去监控自己，既浪费资源又多一层运维复杂度。Rudis 做了**在线原子槽迁移（ASM）**和**免 Sentinel 内建 1M+2R 高可用**（节点自己检测、自己选主，同时兼容 Sentinel 发现 API，客户端零改动）。
4. **云上共享 VM 的灰故障 + 告别“人工调参地狱”**
   现在生产几乎都在云上，VM 并不独占物理机，宿主机邻居抢占（CPU Steal）、个别慢 Replica 撑爆网络缓冲、云盘 `fsync` 偶发卡顿随时可能发生。而且学 Redis 时满网都是教人手动调 `maxmemory`、调 `client-output-buffer-limit`、翻 `SLOWLOG`、查 Hot Key / Hot Slot 的文章。
   **都 AI 年代了，如果数据库的所有运维和异常恢复还全靠人半夜爬起来手动改参数，我觉得太不现实了。** 数据库完全可以基于清晰简单的规则做到 **Self-Healing（自诊断、自适应、自修复）**。

### 二、为什么用 AI Coding Agent 写底层数据库，选 Rust 反而特别顺手？

这个项目本身也是我对市面上各种 AI Coding Agent 和大模型的一次实战测试：**我负责提出想法、做技术选型与架构取舍，让 AI 来写实现和迭代。**

很多人觉得 Rust 语法里的所有权、生命周期难学、编译器爱报错，但实际用 AI 写下来，我发现一个很有意思的反常识现象：
- **用 AI 写 C / C++ 很累**：满屏裸指针和边界判断，编译器的检查太宽松，AI 写完编过了，一跑动不动就是 crash、segment fault、use-after-free，排查起来极费时间和精力；
- **用 AI 写 Rust 反而极其顺手**：Rust 严苛的编译器和所有权规则，对 AI 来说就是一道天然的强护栏——**在 safe Rust 范围内，AI 生成的代码只要过了编译器、再叠加严苛的自动化测试，就很少出现莫名其妙的内存崩溃**。像 Thread-per-Core 这种每核独占数据的约束，也能交给类型系统：每个核的数据用 `Rc<RefCell<…>>` 这类非 `Send` 类型持有，不需要原子操作，误传到别的线程时编译器会直接报错。
  当然，Rudis 里仍有约 200 处 `unsafe`（集中在 `io_uring`、分配器、紧凑编码和无锁结构等底层模块），这部分编译器管不到，要靠 `// SAFETY:` 注释、代码审查、Miri 和测试来兜底。

### 三、现在做到什么程度了？（客观实测 + 一键复现）

Rudis 采用 **Thread-per-Core（每核独占分片）+ Linux `io_uring`**，兼容 RESP2/RESP3、Redis Cluster 与 Memcached 文本协议：

- **16 核实测**（32 物理核 Linux 虚拟机，服务端 16 核 vs 压测 16 核，1 KB Value，`scripts/benchmark_multicore_suite.py`）：
  - `SET`（pipeline 16）：**261 万 ops/s**（Dragonfly v2.1 238 万，16 I/O 线程 Valkey 9.2 56 万）
  - `GET`（pipeline 16）：**239 万 ops/s**（Dragonfly v2.1 163 万，Valkey 9.2 132 万）
  - 10 键随机 `MGET` / `DEL`：**102 万 / 85 万 ops/s**
- **也客观列出我们不如竞品的场景**：
  - 8 核无 pipeline 的 `SET` 与 10 键 `DEL` 上，Valkey 9.2 表现更好（单主线程无跨核跳转开销）；
  - 32 B 不可压缩小值上，Rudis 单键 RSS（95 B）比 Valkey（89 B）多约 6 B、比 Dragonfly（87 B）多约 8 B（1 KiB 值上 Rudis 为 1,142 B，比 Valkey 省 15%）；
  - 50 万 Key 批量迁移时 Dragonfly 纯导入吞吐略快 ~1.5%（`0.528s` vs Rudis `0.536s`）；
  - 小对象内存：100 万个 64 B 字符串 Rudis 比 Valkey 多占约 21%，10 字段 Hash 多约 14.5%，20 成员 ZSet 为 1.46×（Valkey 1.00×），20 元素 List 多约 23%（[内存报告](../../benchmarks/memory_footprint.md)）；
  - 不开 pipeline 的 YCSB（Hash，Zipfian）：Workload A/B/D/F 是 Valkey 领先、C 是 Dragonfly 领先，Rudis 落后约 4%–21%，p99 约为对手的 2 倍（[YCSB 报告](../../benchmarks/ycsb.md)）；8 核 1 KB 读写混合的 memtier 测试里 Valkey 也领先 9%–38%；
  - 注：内存、YCSB、memtier 这几份新报告用的是 Dragonfly v1.39.0，比 16 核主对比用的 v2.1 旧，其中 Dragonfly 的数字可能偏低。
- **在线迁移与压缩**：
  - 零落盘流式增量 RDB：20 万 Key（132.6 MB）从 Valkey 在线迁移到 Rudis 实测 **0.201 s（658.9 MB/s）**，`REPLICAOF NO ONE` 提升耗时 0.39 ms（业务实际切换的停顿取决于客户端或代理多快切到新地址）；Rudis 之间原生 per-shard 并行复制达 **789.5 MiB/s**；
  - 纯 Rust 自适应 LZF 压缩（1 KiB JSON 场景 `used_memory` **−80.8%**、RSS **−66.0%**）。
- **自适应与 Self-Healing（默认开启，检测跑在后台采样或慢路径上，对命令热路径影响很小）**：
  - **倾斜自适应**：Hot Key 阴影缓存 + 两层 Hot Slot 自动打散与核间均衡（详见博客 [第 9 篇](09-taming-skew-hot-slots-hot-keys-and-cross-shard-atomicity.md)）；
  - **慢查询自动归因**：`AUTOTUNE DIAGNOSE` 只在命令进入慢日志时才做归因；
  - **云上三大灰故障自愈**：慢 Replica 积压且 Master 内存 ≥85% 时精准只断最慢从节点保主（健康从节点零影响）、`/proc/stat` 单核 CPU Steal 持续过高自动 `sched_setaffinity` 迁往空闲健康核、慢盘 AOF `fsync` / IO PSI 过高自动开启 `no-appendfsync-on-rewrite`（详见博客 [第 13 篇](13-chaos-engineering-gray-failures-and-upstream-bug-mining.md)）。
- **质量红线（AI 写代码更要靠严苛测试兜底）**：
  - 跑通 **89 套未修改的官方 Redis/Valkey TCL 测试套件** + 7 大主流语言 SDK 矩阵；
  - 跑通 **8 场景实时集群混沌工程套件**（`scripts/chaos_cluster.py`，36 秒全绿：主节点 `SIGKILL`、`SIGSTOP` 脑裂降级、ASM 槽迁移中途杀进程、非对称断连 `PSYNC2 +CONTINUE`、慢 Replica 保主、80ms 高 RTT 抖动代理，0 丢 `WAIT 1` 写、0 panic）。

### 5 秒体验与自行复现

```bash
# 5 秒体验
docker run --rm -p 127.0.0.1:6379:6379 -p 127.0.0.1:9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0
redis-cli -p 6379 SET hello rudis

# 源码复现基准与混沌测试
# 前提：Linux；PATH 中有 memtier_benchmark、dragonfly、valkey-server；
# benchmark_multicore_suite.py 按 32 物理核的拓扑绑核（服务端 0-15、客户端 16-31），核数更少的机器需要先改脚本里的绑核配置
git clone https://github.com/warrenzhu25/rudis.git && cd rudis
cargo build --release
python3 scripts/benchmark_multicore_suite.py
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis
```

> **坦诚说明**：目前还是 `v0.1.0` 个人项目，暂不建议直接替换核心生产 Redis（跨分片多 Key Lua 需要 `{hash_tag}` 或 `--threads 1`；Docker 默认 seccomp 会拦 `io_uring`，会自动回落 `epoll`）。

仓库里还有 **14 篇中文内部原理深度博客（含总纲）**（给非 Rust 读者也补了白话注释）：https://github.com/warrenzhu25/rudis/blob/main/docs/blog/zh-CN/README.md

欢迎大家试用、讨论 **AI Agent + Rust 写基础设施** 的实践经验，或者直接来提 Issue 拍砖！

---

## 二、V2EX（`/go/share` 分享创造）精简版

**标题：**
> 用 AI Coding Agent + Rust 从零写了套 Redis 兼容内存数据库 Rudis（无 `fork()`、免 Sentinel、Self-Healing 自愈）

**正文：**
直接精简上方第一部分前 4 段 + 核心实测与客观边界 + 5 秒 Docker 命令 + GitHub 链接即可（约 600 字，V2EX 读者最喜欢这种短小真诚、带复现命令和 AI+Rust 实操思考的帖子）。
