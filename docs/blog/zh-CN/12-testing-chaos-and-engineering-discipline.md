> **语言：** [English](../12-testing-chaos-and-engineering-discipline.md) | **中文**

# 第 12 篇：测试、混沌工程与工程纪律

*《[Rudis 内部原理](README.md)》系列第 12 篇。*

任何内存数据库都能跑出一张好看的 5 秒 `memtier_benchmark`（开源 Redis/Memcached 压测工具）截图。数据库工程真正难的部分，是赢得凌晨三点被托付生产的底气：证明 `kill -9` 绝不丢一条 `WAIT 1` 已确认写入，证明原子槽迁移或级联换主后副本绝不静默分叉，证明恶意 **RESP**（Redis 序列化线协议）报文不会让分片 panic 或 OOM，以及证明一次常规重构没有悄悄把 `GET` CPU 耗时拖慢 8%。

本篇拆解 Rudis 的 **5 层验证金字塔**、**8 场景实时集群混沌工程套件**、从上游 commit 挖掘与 CI 中沉淀的**深层可靠性教训**、`staging` → `ci_nightly.sh` → `main` 晋级流水线，以及我们如何将本地全量 CI 从 **85 min 压缩到 16–20 min**、将多架构发版从 **86.8 min 压缩到 6.53 min**。

---

## 1. 为什么测试 `io_uring` Thread-per-Core 数据库格外困难

传统单线程 Redis 在测试上有个天然优势：确定性。所有命令在同一事件循环上按到达顺序串行执行到底。一旦转向基于 Linux `io_uring` 的无共享 thread-per-core 引擎，普通单元测试根本看不见的四类缺陷便会浮现：

1. **线协议与真实客户端 SDK 边界：** 生产客户端同时使用 **RESP2 与 RESP3**（Redis TCP 线协议的第 2/3 版；RESP3 原生支持 Map、Set 与带类型 Null）、激进 pipeline 批处理、缓存集群拓扑并运行 Sentinel 状态机。
2. **跨分片并发与时序竞态：** Key 按核分区，多键命令、节点内热槽均衡与集群迁移在无全局锁的情况下经由分片邮箱流转。
3. **崩溃恢复与复制持久性：** 无 `fork()` 快照、AOF 重写、**`PSYNC2` / `DFLY FLOW`**（Redis 部分重同步协议与 Dragonfly 并行多流全量同步协议）与**原子槽迁移（ASM）**（在不断写的情况下于集群节点间迁移哈希槽）依赖进程内状态机与确定性变更编码，缺陷往往只在 `SIGKILL`、`SIGSTOP` 脑裂或 `DEBUG DIGEST` 校验下暴露。
4. **静默性能回退：** 在百万级 `ops/s` 下，热路径上一次意外堆分配或锁争用就能吞掉 5–10% 吞吐，而所有功能断言依然全绿。

没有任何单一测试套件能覆盖全部四类故障。Rudis 将 **5 层互补验证金字塔** 与主动混沌注入叠加在一起。

---

## 2. 5 层验证金字塔

看表前先用一句话交代四个高频测试术语：
- **Miri：** Rust 官方解释器，专门检测 `unsafe` 代码中的未定义行为（如非法内存别名）。
- **TCL 测试套件：** Redis/Valkey 官方用 Tcl 脚本编写的集成测试集，是衡量协议兼容性的行业金标准。
- **Fuzzing（模糊测试）：** 向解析器持续灌入成千上万条随机或畸形报文，主动挖出崩溃、panic 与 OOM 漏洞。
- **Chaos Soak（混沌长稳压测）：** 连续数小时在负载下注入故障，专门暴露慢速内存泄漏与偶发竞态。

| 层级 | 运行内容 | 实际捕获的深层缺陷 |
|---|---|---|
| **1. Rust 单元测试、双驱动 E2E 与 Miri** | 811 项单元测试 + `io_uring`/`epoll` 双驱动 E2E + `compact.rs`/`smallhash.rs` Miri 校验 | `unsafe` 紧凑布局 UB/别名问题、`io_uring` 与 `epoll` 取消语义差异 |
| **2. 89 套未修改官方 Redis/Valkey TCL 套件** | 全数据结构、Lua、Functions、**ACL**（按用户的命令/Key 权限控制）、淘汰、`WAITAOF`、RDB/AOF、`PSYNC2`、Cluster 切换、ASM | `unit/lazyfree` 暴露的 3.50 MiB/条 `slowlog` 泄漏、`SELECTDB` 渗入 ASM 流、1 ms 超时取整偏移 |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` × 13 场景 | `redis-py 8` RESP3 `%N` Sentinel 发现映射不兼容、`slave_for` `READONLY` 语义 |
| **4. 协议 Fuzzing 与 24/7 集群 Soak** | `test_fuzz_parsers`（`RESP`、`RESTORE`、RDB/AOF、JSONPath、`FT.*`、集群总线）+ 6 节点 Soak（`soak_cluster.py`）+ 1M+2R HA Soak（`soak_ha.py`） | `KNN 2^63` OOM 预分配漏洞、故障切换竞态、`DEBUG DIGEST` 一致性与 MB/h 内存泄漏监测 |
| **5. 自动化 `memtier` / CPU A/B 门禁** | `scripts/check_perf_regression.py`（与 `origin/main` 交替 A/B，`--cpu` 模式测 `user + sys`） | 热路径意外堆分配、锁争用、`Vec` 扩容回退（可稳定识别 **2–3%** 回退） |

两条铁律保证金字塔绝不自欺欺人：
- **`scripts/tcl_skips/` 纪律：** 每一条跳过的上游 TCL 测试都必须写在 `scripts/tcl_skips/`（版本化的架构差异跳过清单）中，并紧挨着注明**架构原因**（例如 Rudis 无 `fork()`，无法杀 `BGSAVE` 子进程）；已支持功能的失败测试绝不允许跳过。
- **CPU 时间 A/B 与显式 `INCONCLUSIVE` 裁决：** 共享开发机上原始吞吐波动可达 10–40% CV（变异系数）。通过 **6–24 轮交替执行**（A→B、B→A）对比服务端 CPU 耗时（`user + sys`）与 **5% 回退红线**，可清晰分辨 2–3% 真实回退；若宿主机噪声过大则直接判 `INCONCLUSIVE`，绝不蒙混放行。

---

## 3. 主动故障注入：8 场景实时集群混沌工程套件（`scripts/chaos_cluster.py`）

通过兼容性套件只能证明功能正确，不能证明在强杀与广域网抖动下不丢数据。`scripts/chaos_cluster.py`（实时集群故障注入测试引擎）针对 Release 二进制（`target/release/rudis`）拉起 3M+3R 集群，维护严格的 `SET` + `WAIT 1` 确认账本，并在每次故障恢复后断言三条硬不变量：
- 全部 **16,384 个槽**零空洞、零重叠（`cluster_state:ok`）；
- **100% 的 `WAIT 1` 已确认写入**可读且值精确一致（**0 丢失、0 损坏**）；
- 全部节点日志**零 panic / `FATAL` / `SIGSEGV`**。

| # | 场景 | 注入故障 | 实测结果 | 恢复耗时 (s) | 丢写数 |
|---|---|---|---|---:|---:|
| **1** | 主节点 `SIGKILL` 切换 | `kill -9` Master 0（450 条确认写） | Replica 3 升主 | **3.65–3.95** | 0 |
| **2** | 脑裂冻结与解冻 | `SIGSTOP` Master 1 持续 8 s → `SIGCONT`（600 条确认写） | Replica 4 升主；旧主降级为 `slave` | — | 0 |
| **3** | 在线 ASM 槽迁移 | 并发写入下迁移槽 10923–12922（750 条确认写） | 2,000 槽在线迁移完成 | **0.38–0.42** | 0 |
| **3b** | ASM 迁入中途强杀目标主 | `SIGKILL` 迁入目标 Master 2（4,000 key 在途） | Replica 5 升主；16,384 槽完整 | — | 0 |
| **4** | Maxmemory 淘汰风暴 | 16 MiB `allkeys-lru` 节点灌入 6,000 × 4 KiB | 内存受控（淘汰 2,508 条）；`AUTOTUNE` 告警触发 | — | 0 |
| **5** | 非对称断连部分重同步 | `SIGSTOP` + `CLIENT KILL replica`（100 条间隙写） | `PSYNC2 +CONTINUE` 部分追平（`sync_full` 不变） | **0.25–0.41** | 0 |
| **6** | 慢副本灰故障保护 | 主内存 `>= 85%` 下健康副本 + 卡死 TCP 副本 | 仅踢慢副本；健康副本零影响 | **0.20–0.40** | 0 |
| **7** | 高 RTT 抖动 WAN 代理 | 免 root `LatencyProxy`（80 ms ± 40 ms）+ 断流（80 key） | 经 `PSYNC2 +CONTINUE` 收敛 | **0.41** | 0 |

整套 8 场景套件仅需 **36 s** 且无需 root 权限，每晚在 `.github/workflows/extended.yml`（`cluster_chaos`）自动运行。

---

## 4. 上游生产 Bug 挖掘与 CI 暴露的深层可靠性教训

持续审计 Valkey 与 Dragonfly 的最新生产修复与 CVE，结合自有 CI，帮我们在用户踩坑前拦住了四个深层架构隐患：

1. **级联复制换主漏重同步（`DFLY FLOW`，源自 Dragonfly #7913）：** `PSYNC2` 路径调用了 `attach_to_new_master()` 与 `finish_full_resync()`，但并行 `DFLY FLOW` 路径遗漏了两处调用，导致 `M1 → R1 → R2` 拓扑下 `R1` 切到 `M2` 时下游子副本残留脏数据。已在两个 `DFLY FLOW` 分支补齐并增加 `test_cascading_replication_upstream_switch_e2e`。
2. **损坏 Stream PEL 校验（源自 Valkey #4073）：** Stream 的 **PEL**（Pending Entries List，待确认消息表）记录已投递给消费者但尚未 ACK 的消息。审计发现 Rudis 已免疫 `CVE-2026-25243`（得益于 `src/redis_rdb.rs`——Rudis 的 RDB 二进制快照加载器——的 Rust 切片边界检查）且已拒绝跨消费者共享 NACK，但在同一消费者 PEL 内会静默覆盖重复 ID。现已改为严格拒绝并补齐单元测试。
3. **节点内热槽均衡 `INCR` 竞态：** 将热槽从 Shard 1 迁往 Shard 0 时，单键 `INCR` 可能落在 `DrainSlotKeys` 与 `SetSlotOwner` 的间隙命中空表，把计数器从 `1,973` 重置为 `1`。通过微秒级跨分片客户端暂停屏障（`set_client_pause` + `sync_slot_tables` + RAII 恢复）根治。
4. **`cross-shard-strict` 流水线快路径绕过：** 多命令 pipeline 在 `src/connection/client_loop.rs`（单连接 TCP 读写循环）走聚合批处理路径时未检查 `cross_shard_strict()`，导致严格模式跨分片操作绕过屏障。补上一条 relaxed 原子检查即可零开销封堵。

---

## 5. 晋级流水线、85→16 min 本地 CI 与 86.8→6.53 min 多架构发版

| 流水线 | 优化前 (min) | 优化后 (min) | 提升 |
|---|---:|---:|---|
| 本地全量 CI（`scripts/ci_local.sh`） | 85 | **16–20** | **4.3×–5.3× 提速** |
| 多架构发版（`.github/workflows/release.yml`） | 86.8 | **6.53** | **13.3× 提速** |

开发者从不直接推送 `origin/main`，每次提交都经过自动化多级门禁（`scripts/ci_local.sh` 负责本地预推与并行测试，`scripts/ci_nightly.sh` 负责夜间晋级，`scripts/soak_continuous.sh` 负责 24/7 集群长稳压测）：

```text
  开发者提交
         │
         ▼
  1. 本地预推门禁：scripts/ci_local.sh --pre-push
     逐提交校验：cargo fmt、clippy（双特性集）、811 单元测试（约 1 min/提交）
         │
         ▼
  git push origin staging
         ├──────────────────────────────────────────┐
         ▼                                          ▼
  2a. 夜间定时任务（scripts/ci_nightly.sh）    2b. GitHub Actions CI（.github/workflows/ci.yml）
      • 单次构建 → Linux net/PID 命名空间            （须在同一 SHA 上全绿）
        5 路并行（16–20 min）：
        [release io_uring] [coverage epoll]
        [tcl-core] [tcl-repl] [tcl-persist-cluster]
      • 交替 CPU A/B 门禁（--perf-ab）
         └──────────────────┬───────────────────────┘
                            ▼
  3. 快进晋级：git push origin <sha>:main
                            │
                            ▼
  4. 24/7 连续 6 节点集群 Soak（scripts/soak_continuous.sh）
     独立物理核连续跑 6 小时分段压测
```

### 将本地全量 CI 从 85 min 压到 16–20 min（`scripts/ci_local.sh`）
- **`flock` 独立 worktree 单次构建 + 5 路扇出：** 在 `target/ci-worktree` 一次性编译 Release 二进制、Release E2E（按耗时从长到短调度）与 `cargo-llvm-cov` 覆盖率构建，再并行扇出 **5 条测试泳道**。
- **Linux 网络 + PID 命名空间与物理核隔离：** Linux **命名空间**（`unshare`）可免 root 为每条并行泳道分配独立的 `localhost` 端口与进程树。`netns()`（`unshare -rn`）为并行 Rust E2E 隔离回环端口且保持宿主机 PID 唯一；`tcl_netns()`（`unshare -rnpf --mount-proc`）为每条 TCL 泳道分配独立网络与 PID 命名空间，退出时由内核自动回收孤儿进程，彻底消除端口冲突。
- **变更感知裁剪：** 纯文档提交跳过重型泳道；仅当 `src/` 变动时触发 `--perf-ab`（可用 `CI_FULL=1` 强制全量）。

### 将多架构发版从 86.8 min 压到 6.53 min（`.github/workflows/release.yml`）
**QEMU 用户态模拟**是在 `x86_64` CPU 上用软件逐条翻译执行 `ARM64` 指令，编译 `linux/arm64` Rust 二进制比原生慢一个数量级，早期耗时高达 **86.8 min**（1 小时 26 分 49 秒）。切换为 **原生 GitHub Runner**（`ubuntu-22.04` 编 `x86_64`、原生 ARM64 机器 `ubuntu-24.04-arm` 编 `ARM64`）后，全流程缩短至 **6.53 min**（6 分 32 秒）：

1. **`build`（并行，约 4.33 min）：** 原生 **Fat-LTO**（跨全量 crate 的全局链接时优化）编译双架构并打包 `.tar.gz` 与 `.sha256`。
2. **`docker-build` + `docker-merge`（缓存约 0.75 min）与 `helm`（0.18 min）：** 原生构建并合并 `ghcr.io` 多架构 **OCI**（Open Container Initiative 容器与制品开放标准）镜像清单，推送 OCI Helm Chart。
3. **`smoke-e2e`（1.05 min）：** 直接拉取刚发布的镜像，校验非 root UID `1000`、`SET`/`GET` 与 `/healthz`/`/readyz`/`/metrics`，再拉起真实 **`kind`**（Kubernetes IN Docker，轻量级本地 K8s 测试集群）集群，执行 **3-Pod `mode=ha`** `helm install` 并强删主 Pod（`kubectl delete pod rudis-ha-0 --grace-period=0 --force`），断言自动选主且 **0 条 `WAIT 1` 写入丢失**。

---

## 6. 局限与复现方式

- **广域网混沌边界：** 场景 7 的 `LatencyProxy` 免 root 覆盖了真实 TCP RTT/抖动与中途断流；内核级乱序与 ECN 仍需特权宿主机上的 `tc netem`。
- **24/7 Soak 核隔离：** 连续 Soak 需要独立预留一组物理核，避免后台流量污染本地 `--perf-ab` 基准。

```bash
# 1. 本地预推门禁（fmt、clippy、811 单元测试、编译全部测试目标）
bash scripts/ci_local.sh --pre-push origin/main HEAD

# 2. 完整 8 场景实时集群混沌套件（约 36 s，免 root）
cargo build --release --bin rudis
python3 scripts/chaos_cluster.py --rudis-bin target/release/rudis

# 3. 协议解析器对抗 Fuzzing
bash scripts/run_fuzz_tests.sh
```

---

*上一篇：[第 11 篇：云原生 Rudis — 零依赖 S3、Kubernetes Operator 与一键开发者体验](11-cloud-native-s3-k8s-operator-and-dx.md) | 下一篇：[第 13 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](13-contributing-guide-and-codebase-map.md) | [系列目录](README.md)*
