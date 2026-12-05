> **语言：** [English](../06-testing-and-engineering-discipline.md) | **中文**

# 第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

任何内存数据库都能截出一张漂亮的 5 秒 `memtier_benchmark` 柱状图——起几个线程、塞进一张哈希表、给 `SET` 回个 `OK`、给 `GET` 回段缓冲区，跑分看起来就会很亮眼。数据库工程真正难的地方，是在凌晨三点赢得信任：证明一次 `kill -9` 不会丢掉任何已确认写入、原子槽迁移之后从节点不会悄悄漂移、恶意畸形 RESP 报文不会打崩 shard，以及一次日常重构不会悄悄让 `GET` 延迟回退 8%。

这一篇我们从根上讲清楚：**为什么测试一个基于 `io_uring`、thread-per-core 架构的 Redis 兼容数据库格外棘手**；我们如何搭建**5 层验证金字塔**去拦截每一类 Bug；一次提交如何走过 `staging` → `ci_nightly.sh` → `main` 的晋升流水线；我们怎么用 Linux 网络与 PID 命名空间把本地全量 CI 从 **85 分钟压到 ~16–20 分钟**；以及如何把 GitHub Actions 从 QEMU 模拟切到原生 ARM64 runner，把包含实机 `docker run` 和 `kind` K8s 切主冒烟的多架构发版从 **87 分钟压到 6 分钟**。

---

## 为什么测试 `io_uring` Thread-per-Core 数据库格外难？

传统单线程 Redis 在测试上有一个天然红利：**确定性**。每条命令都在同一条事件循环里按到达顺序完整执行完毕。但一旦转向无共享、thread-per-core 且跑在 Linux `io_uring` 之上的引擎，就会冒出四类普通单元测试根本抓不到的 Bug：

1. **线级协议与客户端 SDK 边缘情况。** Redis 兼容远远不止实现 `GET` 和 `SET`。生产客户端同时使用 RESP2 与 RESP3、以任意组合做 pipeline 批处理、默认协商 `HELLO 3`、严格解析错误前缀，并对 `SENTINEL`、`CLUSTER`、Lua 和 ACL 有大量隐含约定。一个能通过自写 Rust 测试客户端的微小编码差异，可能让 `redis-py 8` 在第一次建连时直接崩溃。
2. **跨 shard 并发与时序竞态。** 在 Rudis 中，key 按哈希分散在各个物理核上，多 key 命令和集群槽迁移在无全局锁的情况下通过 shard mailbox 互相通信。在高强度 pipeline 或并行负载下，细微竞态就会暴露出来——比如 1 ms 截止时间舍入偏差，或者本地快路径与跨核批处理之间的顺序边界。
3. **崩溃恢复与主从复制持久性。** 由于 Rudis 不使用 `fork()`，RDB 快照、AOF 重写、`PSYNC2` 全量同步以及原子槽迁移（ASM）全靠进程内状态机与确定性写命令重编码来保证一致性。这里的 Bug 几乎不会在单节点功能测试里报错，只会在写到一半强杀主节点、从 AOF 重启恢复，或几小时后比对主从 `DEBUG DIGEST` 时才现形。
4. **静默的性能回退。** 在每秒数百万次操作的量级下，性能 Bug 对功能测试完全不可见。热路径上无意间多出的一次堆分配、一次 `Vec` 扩容拷贝，或一把多余的锁，不会触发任何断言失败，却足以悄悄吃掉 5%–10% 的吞吐。

没有任何单一测试层能同时抓住这四类问题：单测抓不到线级协议细节，协议测试抓不到长时运行竞态，混沌压测抓不到 6% 的 CPU 回退。因此 Rudis 没有押注某一个巨型测试套，而是叠了**五层互补防线**。

---

## 5 层验证金字塔

| 层级 | 运行内容 | 实际拦截过的真实 Bug |
|---|---|---|
| **1. Rust 单测、E2E 与 Miri** | 811 个单测 + `io_uring`/`epoll` 双驱动跨线程与 E2E + `compact.rs`/`smallhash.rs` Miri 检查 | `unsafe` 未定义行为、`io_uring` 与 `epoll` 行为差异、分配器/生命周期回归 |
| **2. 89 套未修改 Redis/Valkey TCL** | 全数据类型、Lua、Function、ACL、驱逐、`WAITAOF`、RDB/AOF、`PSYNC2`、Cluster 切主、ASM（`scripts/ci_local.sh`） | 3.5 MiB `slowlog` 泄漏（`unit/lazyfree`）、`SELECTDB` 串进 ASM 流、1 ms 截止时间舍入偏差 |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` × 13 场景 | `redis-py 8` RESP3 `%N` Sentinel map 崩溃、`slave_for` `READONLY` 语义 |
| **4. 24/7 混沌 Soak 与 Fuzzing** | 6 节点集群混沌（`soak_cluster.py`）+ 1M+2R HA 混沌（`soak_ha.py`）+ 全协议解析器 Fuzzing（`RESP`、`RESTORE`、RDB/AOF、集群总线） | 切主竞态、`KNN 2^63` OOM 解析漏洞、主从 `DEBUG DIGEST` 一致性校验 |
| **5. 自动化 `memtier` A/B 门禁** | `scripts/check_perf_regression.py` 每次晋升前与 `origin/main` 交错对比 | 无意引入的热路径堆分配、锁竞争、`Vec` 倍增退化 |

下面逐层展开每一层到底在测什么，以及它为什么不可或缺。

### 第 1 层：Rust 单测、双 I/O 驱动 E2E 与 Miri

金字塔底座是快速且确定性的 Rust 测试：**811 个单元测试**覆盖数据结构、RESP 解析、AOF 编码、集群状态机和存储引擎细节，再配合跨线程与 TCP 端到端集成测试（`e2e_commands`、`e2e_cluster`、`e2e_replication`、`e2e_persistence`、`e2e_memory`）。

这一层有两个容易被忽略、但极其关键的细节：

- **`io_uring` 与 `epoll` 双驱动覆盖。** Rudis 在现代 Linux 内核上走 Monoio 的 `io_uring` 后端，在旧内核或受限容器里则回退到传统 `epoll` 驱动。每次全量 CI 都会在 `io_uring` 上跑 release 版 E2E，同时在 `epoll` 上跑 debug/覆盖率版 E2E。完成式 I/O（`io_uring`）与就绪式 I/O（`epoll`）在缓冲区所有权、任务取消和边界唤醒上的语义存在微妙差异，双驱动全测可以把驱动专属 Bug 拦在发版之前。
- **针对手写 `unsafe` 内存布局跑 Miri。** 第 2 篇讲过，为了把内存开销压到 Valkey 以下，Rudis 对 key 和小哈希做了极致的紧凑打包。凡是改动 `src/compact.rs` 或 `src/smallhash.rs`，都会通过 `scripts/miri_compact.sh` 和 `scripts/miri_smallhash.sh` 在 Rust Miri 解释器下严格校验指针来源（provenance）、对齐和别名规则——把那些在 x86_64 常规测试里蒙混过关、一开 LTO 或换 ARM64 就炸掉的未定义行为彻底清零。

### 第 2 层：89 套未修改 Redis/Valkey TCL 套件（与 `scripts/tcl_skips/` 纪律）

自己写兼容性测试有一个天然盲区：你往往只会测自己记得实现过的边界情况。检验一个 Redis 兼容数据库是否真正过硬的试金石，是直接跑上游 Redis/Valkey **原汁原味**的 TCL 套件——全部 **89 套未修改用例**，覆盖全数据类型、Lua 脚本、Functions、ACL、驱逐策略、`WAITAOF`、RDB/AOF 恢复、`PSYNC2` 复制、Cluster 切主与原子槽迁移（ASM）。

这套用例屡次揪出了我们自测没抓到的深层问题：
- `unit/lazyfree` 暴露出的 **单条 3.5 MiB `slowlog` 内存泄漏**（详见第 2 篇）；
- **`SELECTDB` 意外混入 ASM 迁移流**，导致槽导入数据错位；
- 只有在多套测试并发争抢 CPU 时才会现形的 **1 ms 截止时间舍入偏差**。

借用官方 TCL 套件，前提是**绝不对失败作弊**。Rudis 严格执行 **`scripts/tcl_skips/` 纪律**：每一条跳过的 TCL 用例都必须登记在 `scripts/tcl_skips/` 中，并在条目正上方用注释写明**架构原因**——例如强杀 `fork()` 出来的 `BGSAVE` 子进程（Rudis 无 `fork()`），或者测试未发布的 Redis 类型（`ARSET`）。凡是因为 Rudis 自身行为不对而挂掉的用例，绝不允许跳过，必须修到绿。

### 第 3 层：真实客户端抓出 TCL 测不到的线级 Bug（7 大 SDK 矩阵）

官方 TCL 套件非常宝贵，但它有一个硬伤：它通过 Redis 自带的 TCL 客户端走 RESP2。而生产环境里的应用用的是各语言主流 SDK，它们默认协商 RESP3、积极复用连接池、缓存集群拓扑，并维护自己的 Sentinel 发现状态机。

为了补齐这块拼图，我们维护了 `scripts/client_compat/run.py`，用 **13 个端到端场景**持续验证四大生态的 **7 款主流 SDK**：

- **Python：** `redis-py 8.1`
- **Go：** `go-redis v9.23`
- **Node.js：** `ioredis 5.6`、`node-redis 5.5`
- **Java：** `jedis 5.2`、`lettuce 6.5`
- **Valkey 官方 Rust 内核客户端：** `valkey-glide 1.3`

这套矩阵上线当天就值回了票价。刚把内建 Sentinel HA 场景加进去，`redis-py 8.1` 就当场报错：它默认协商 RESP3，期待 `SENTINEL` 发现接口返回 RESP3 `%N` map，而不是 RESP2 `*2N` 扁平数组；同时还暴露了 `slave_for` 下 `READONLY` 的微妙约定。修掉 RESP3 map 编码只花了 6 行 Rust 代码，却替所有未来 Python 用户提前排掉了第一天就会踩的雷。

### 第 4 层：对抗性解析器 Fuzzing 与 24/7 持续混沌 Soak

功能测试验证的是“按剧本走”时的正确性，而第 4 层验证的是**输入充满恶意、节点随时暴毙、集群连跑数小时**时系统会不会崩。

- **对抗性解析器 Fuzzing（`scripts/run_fuzz_tests.sh`）：** 运行 `cargo test --test test_fuzz_parsers`，用成千上万条变异报文、截断帧和极端长度值持续轰炸 `RESP`（RESP2/RESP3）、`RESTORE`、RDB/AOF、JSONPath、RediSearch 查询以及集群总线解析器。核心红线只有一条：**零 panic、零 OOM 崩溃**。正是这一层抓出了经典的 `KNN 2^63` 向量查询解析漏洞——恶意输入试图在边界校验之前预分配天文数字的内存。
- **1M+2R HA 混沌压测（`scripts/soak_ha.py`）：** 在 3 节点内建 Sentinel HA 拓扑上持续施加读流量和 `WAIT 1` 写流量，周期性强杀主节点，校验自动选主、`/readyz/master` 就绪切换以及已确认写入零丢失。
- **24/7 持续 6 节点集群 Soak（`scripts/soak_continuous.sh` + `scripts/soak_cluster.py`）：** Rudis 不是只在发版前临时跑一次长稳压测，而是在后台常驻一个紧跟 `origin/main` 的持续 Soak 守护进程。每 **6 小时一个周期**，`soak_continuous.sh` 拉取最新 `origin/main`，在独立的 detached git worktree 里编译，然后拉起 6 节点集群，在持续 `memtier` 流量下叠加周期性故障注入：
  - 为了让 Soak 与本地 CI、性能测试互不干扰，它固定绑定在专用物理核 **24–31（CCX 3）** 上，本地 CI 和 perf A/B 会显式避开这组核。
  - 每个 6 小时周期结束后，脚本自动解析 `report.md` 输出判定结果：检查零异常（`Anomalies == None`）、**计数器增量零丢失**、大 value 校验和零失配、所有主从节点 **`DEBUG DIGEST` 完全一致**、最后 1 小时探针 p99 延迟，以及预热后的 `used_memory` 增长斜率（MB/h）——专门捕捉 10 分钟测试永远看不出来的慢性内存泄漏。

### 第 5 层：自动化 `memtier` A/B 性能门禁（`--perf-ab`）

性能回退在 CI 里极难卡死，因为绝对吞吐会随内核版本、CPU 睿频温度和宿主机后台噪声波动。拿今天编译的结果去对比上个月存下来的静态 JSON 基准，要么天天误报，要么阈值放宽到连 10% 的真回退都放过去了。

Rudis 用 `scripts/check_perf_regression.py`（通过 `scripts/ci_local.sh --perf-ab <base> <tip>` 调用）解决这个问题——在候选提交和 `origin/main` 之间跑**自动化交错 A/B 对比**：

1. **交替启动抵消宿主机漂移。** 两个版本都在干净的 worktree 中编译，并按交替顺序（先 A 后 B、再先 B 后 A）背靠背拉起；每次启动前等待宿主机空闲。任何温度或系统层面的漂移会同时落在两边，自动抵消。
2. **`--cpu` 模式压倒吞吐噪声。** 在共享开发机上，原始吞吐的变异系数（CV）动辄 10%–40%。开启 `--cpu` 模式后，门禁不再比吞吐，而是比服务端执行固定数量 `SET`/`GET` 请求所消耗的总 CPU 时间（`user + sys`）：每次启动取 3 轮最小值，连续跑 **6 到 24 轮交替对比**，直到轮次均值距离 **5% 回退红线**（`--max-cpu-increase-pct`）达到两个标准误以上。哪怕宿主机并不完全安静，这套方法也能稳定分辨出 **2%–3% 的真实回退**——在合入 `main` 之前就拦住无意引入的热路径堆分配、锁竞争或 `Vec` 倍增退化。
3. **宁可 `INCONCLUSIVE` 也不瞎猜。** 如果宿主机竞争过于剧烈导致方差超标（例如吞吐模式 CV > 8%），门禁会明确报 `INCONCLUSIVE` 并拒绝放行，绝不稀里糊涂给构建盖通过章。

---

## 一次提交如何进入 `main`：`staging → main` 自动晋升流水线

开发者从不直接推送 `origin/main`。每次改动都走一条分阶段自动化门禁：轻快的检查守住日常开发效率，重型全量验证与性能 A/B 在夜间异步把关，只有全绿才会推进 `main`：

```text
  开发者本地提交 Commit(s)
         │
         ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 1. 本地推送前门禁：scripts/ci_local.sh --pre-push                    │
  │    逐 commit 执行：cargo fmt、clippy（双 feature 集）、               │
  │                   811 个单测、编译所有测试目标（约 1 分钟/commit）    │
  └─────────────────────────────────────────────────────────────────────┘
         │  (exit 0)
         ▼
  git push origin staging
         │
         ├──────────────────────────────────────────────┐
         ▼                                              ▼
  ┌──────────────────────────────────────────┐   ┌────────────────────────────┐
  │ 2a. 夜间 Cron：scripts/ci_nightly.sh      │   │ 2b. GitHub Actions CI      │
  │                                          │   │     (.github/workflows/    │
  │  • 本地全量 CI（约 16–20 分钟）：          │   │      ci.yml) 同 SHA 运行   │
  │    统一编译一次 → 5 路并行流水线           │   └────────────────────────────┘
  │    （Linux 网络/PID 命名空间硬隔离）：      │                 │
  │     [1] release（io_uring 单测+E2E）     │                 │
  │     [2] coverage（debug epoll+llvm-cov） │                 │
  │     [3] tcl-core                         │                 │
  │     [4] tcl-repl                         │                 │
  │     [5] tcl-persist-cluster              │                 │
  │  • 性能 A/B 门禁（--perf-ab vs main）：   │                 │
  │    交错 memtier / CPU A/B 回归检测        │                 │
  └──────────────────────────────────────────┘                 │
         │  (100% 通过)                                        │ (completed success)
         └──────────────────────┬──────────────────────────────┘
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 3. Fast-Forward 晋升：git push origin <sha>:main                     │
  │    （仅允许 fast-forward；若 main 非祖先则拒绝）                      │
  └─────────────────────────────────────────────────────────────────────┘
                                │
                                ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │ 4. 24/7 持续集群 Soak：scripts/soak_continuous.sh                    │
  │    在 CCX 3 上连续跑 6 小时一轮的 6 节点 soak_cluster.py              │
  └─────────────────────────────────────────────────────────────────────┘
```

一旦某次提交在 `ci_nightly.sh` 中失败，脚本会把失败日志最后 40 行写入 `$HOME/ci-nightly/FAILED-<sha>`，第二天早上打开终端一眼就能看到，而 `origin/main` 稳稳停留在上一个已知全绿的提交上。

---

## 本地全量 CI：从 85 分钟压到 ~16–20 分钟

跑一次要 85 分钟的测试套注定会被人绕过。早期串行执行全量编译、Rust E2E、覆盖率报告和 89 套官方 TCL 要花近一个半小时，日常迭代根本等不起。

我们通过三项具体改造，把 `scripts/ci_local.sh` 压到了 **16–20 分钟**：

1. **干净 worktree、`flock` 互斥与“编译一次、5 路扇出”：** `ci_local.sh` 把目标提交检出到独立的 detached worktree（`target/ci-worktree`），并用 `flock` 防止并发冲突，绝不污染你的工作区。随后集中编译 release 二进制、release 测试可执行文件（按耗时从长到短排序：`e2e_replication`、`e2e_persistence`、`e2e_memory`、`e2e_commands`、`e2e_cluster`）以及 `cargo-llvm-cov` 覆盖率产物，再并发扇出 **5 条流水线**：`release`（`io_uring` 单测 + 跨线程 + E2E）、`coverage`（debug `epoll` + 覆盖率报告）、`tcl-core`、`tcl-repl` 和 `tcl-persist-cluster`。
2. **Linux 网络 + PID 命名空间硬隔离并绑不重叠物理核：** 过去同机并行跑 5 套 Redis 测试简直是灾难——硬编码端口互撞、`pkill` 误杀隔壁流水线的进程。`ci_local.sh` 用了两层轻量命名空间封装彻底终结了这个问题：
   - `netns()`（`unshare -rn`）给每个 Rust E2E 二进制分配独立的私有回环网络命名空间，彻底杜绝固定端口冲突；同时保留宿主机 PID，避免并行的 release 与 coverage 进程在 `/tmp/*_<pid>` 临时路径上撞车。
   - `tcl_netns()`（`unshare -rnpf --mount-proc`）给每条 TCL 流水线同时套上私有网络命名空间**和**私有 PID 命名空间，并绑定互不重叠的物理 CPU 核。流水线间互相干扰彻底归零，任何孤儿 `redis-cli` 或 `rudis` 子进程在流水线退出瞬间就会被内核自动回收——而且在真实多核并发压力下，还顺带逼出了过去串行慢跑掩盖掉的真时序 Bug（比如那条 1 ms 截止时间舍入偏差）。
3. **按变更范围智能裁剪：** 跑 `--series` 或 `--pre-push` 时，`ci_local.sh` 会先看实际改动了什么：纯文档改动跳过重型测试，纯 workflow 改动只做 YAML 校验，只有改动了 `src/` 才触发 `--perf-ab`（必要时可传 `CI_FULL=1` 强制全跑）。

---

## 多架构发版：从 87 分钟（QEMU）压到 6 分钟（原生 ARM64 + `kind` 实机冒烟）

发版不只是单测全绿——更要证明用户直接从 `README.md` 复制粘贴的二进制、Docker 镜像和 Helm Chart 在 `x86_64` 与 `ARM64` 上都能开箱即用。

初版多架构（`linux/amd64` + `linux/arm64`）GHCR 发版在 `.github/workflows/release.yml` 里用 QEMU 用户态模拟在 `x86_64` runner 上交叉编译 ARM64 Rust 代码。虽然跑通了，但整整耗时 **1 小时 26 分 49 秒**——每次打 tag 等一个半小时，紧急修复根本受不了。

切到 **GitHub 原生 runner**（`ubuntu-22.04` 编 `x86_64-linux-gnu`、`ubuntu-24.04-arm` 编 `aarch64-linux-gnu`）后，整条流水线直接压到 **6 分 32 秒**：

1. **`build`（并行约 4m20s）：** 在 `x86_64` 与 `ARM64` 上原生并行编译 fat-LTO release 二进制，打包 `.tar.gz` 与 `.sha256` 校验资产。
2. **`release`（12s）：** 从 `CHANGELOG.md` 提取对应版本的更新日志并发布 GitHub Release。
3. **`docker-build` + `docker-merge`（缓存下约 45s）与 `helm`（11s）：** 原生构建 `linux/amd64` 与 `linux/arm64` 镜像，通过 `docker buildx imagetools create` 合并为统一 OCI 多架构索引推送到 `ghcr.io`，同时推送 OCI Helm Chart 到 `oci://ghcr.io/warrenzhu25/charts/rudis`。
4. **`smoke-e2e`（1m03s）：** 在全新 runner 上实跑 `README.md` 里的用户命令，全部通过才宣告发版健康：
   - 拉取 `ghcr.io/warrenzhu25/rudis:v0.1.0`，执行 `docker run -p 6379:6379 -p 9121:9121`，校验非 root 的 UID `1000`、6379 端口 `SET`/`GET` 正常，以及 9121 端口 `/healthz`、`/readyz`、`/metrics` 返回 HTTP 200。
   - 拉起真实的 **`kind` Kubernetes 集群**，直接从已发布的 OCI 仓库 `helm install` 部署 `standalone` 与 **3-Pod `mode=ha`**，然后执行 `kubectl delete pod rudis-ha-0 --grace-period=0 --force` 强杀主 Pod，断言从节点自动晋升、`/readyz/master` 探针翻转，且 `WAIT 1` 确认写入零丢失。

正是这个 `smoke-e2e` 任务在首次运行时就抓出了 `Dockerfile` 里的 `--metrics-bind 127.0.0.1` Bug——容器内只监听回环地址导致宿主机端口转发和 K8s 探针连不上 `/metrics` 与 `/healthz`，直接把它拦在了外部用户拉取镜像之前。

---

## 小结

测试不是引擎写完后再补的装饰品，它本身就是产品。把 Rust 单测与 Miri、双 I/O 驱动 E2E、89 套官方 TCL、7 大真实 SDK、24/7 混沌 Soak、交错 `memtier`/CPU A/B 门禁以及实机 `docker run` + `kind` 切主冒烟叠在一起，才能把每一次激进重构从赌博变成日常动作。

准备好提你的第一个 PR 了吗？下一篇[第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](07-contributing-guide-and-codebase-map.md)直接带你上手代码。
