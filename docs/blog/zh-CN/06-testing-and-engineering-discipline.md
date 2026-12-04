> **语言：** [English](../06-testing-and-engineering-discipline.md) | **中文**

# 第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

任何内存数据库都能截出一张漂亮的 5 秒 `memtier_benchmark` 柱状图。数据库工程真正难的地方，是在凌晨三点赢得信任：证明 `kill -9` 不会丢掉已确认写入、原子槽迁移后从节点不会悄悄漂移、恶意畸形 RESP 报文不会打崩 shard，以及一次常规重构不会悄悄让 `GET` 延迟回退 8%。

这一篇我们拆解守卫每次合入 `main` 的 **5 层验证金字塔**，讲清楚我们怎么用 Linux 网络与 PID 命名空间把本地全量 CI 从 **85 分钟压到 ~16–20 分钟**，以及如何用原生 ARM64 runner 把包含实机 `docker run` 和 `kind` K8s 切主冒烟的多架构发版从 **87 分钟压到 6 分钟**。

---

## 5 层验证金字塔

没有任何单一测试层能抓住所有类型的数据库 Bug：单测抓不到线级协议细节，协议测试抓不到长时运行竞态，混沌压测抓不到 5% 的热路径性能回退。Rudis 叠了五层互补防线：

| 层级 | 运行内容 | 实际拦截过的真实 Bug |
|---|---|---|
| **1. Rust 单测、E2E 与 Miri** | 811 个单测 + `io_uring`/`epoll` 双驱动跨线程与 E2E + `compact.rs`/`smallhash.rs` Miri 检查 | `unsafe` 未定义行为、`io_uring` 与 `epoll` 行为差异、分配器/生命周期回归 |
| **2. 89 套未修改 Redis/Valkey TCL** | 全数据类型、Lua、Function、ACL、驱逐、`WAITAOF`、RDB/AOF、`PSYNC2`、Cluster 切主、ASM（`scripts/ci_local.sh`） | 3.5 MiB `slowlog` 泄漏（`unit/lazyfree`）、`SELECTDB` 串进 ASM 流、1 ms 截止时间舍入偏差 |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` × 13 场景 | `redis-py 8` RESP3 `%N` Sentinel map 崩溃、`slave_for` `READONLY` 语义 |
| **4. 24/7 混沌 Soak 与 Fuzzing** | 6 节点集群混沌（`soak_cluster.py`）+ 1M+2R HA 混沌（`soak_ha.py`）+ 全协议解析器 Fuzzing（`RESP`、`RESTORE`、RDB/AOF、集群总线） | 切主竞态、`KNN 2^63` OOM 解析漏洞、主从 `DEBUG DIGEST` 一致性校验 |
| **5. 自动化 `memtier` A/B 门禁** | `scripts/check_perf_regression.py` 每次晋升前与 `origin/main` 交错对比 | 无意引入的热路径堆分配、锁竞争、`Vec` 倍增退化 |

### `scripts/tcl_skips/` 的诚实纪律
借用 Redis 官方 TCL 套件，前提是**绝不对失败作弊**。Rudis 里每一条跳过的 TCL 用例都必须写在 `scripts/tcl_skips/` 下，并在条目正上方用注释写明**架构原因**——例如杀掉 `fork()` 出来的 `BGSAVE` 子进程（Rudis 无 `fork()`），或者测试未发布的 Redis 类型（`ARSET`）。凡是因为 Rudis 行为不对而失败的用例，绝不允许跳过，必须修到绿。

### 真实客户端抓出 TCL 测不到的线级 Bug
TCL 测试通过自带客户端走 RESP2，而生产应用通过各语言主流 SDK 走 RESP3。我们维护的 `scripts/client_compat/run.py` 覆盖 **7 大 SDK**（Python、Go、Node.js、Java 以及 Valkey 官方 Rust 内核的 `valkey-glide`）。给矩阵加上内建 Sentinel HA 场景当天，`redis-py 8.1` 就当场报错——它默认协商 RESP3 并期待 `SENTINEL` 返回 RESP3 `%N` map 而非 RESP2 `*2N` 数组。6 行代码修掉，替所有未来 Python 用户提前排雷。

---

## 本地全量 CI：从 85 分钟压到 ~16–20 分钟

跑一次要 85 分钟的测试套注定会被跳过。我们通过三步把 `scripts/ci_local.sh --full` 压到了 **16–20 分钟**：

1. **统一编译一次，扇出 5 条并行流水线**：提前编好 release 二进制、release 测试和 coverage 产物，随后 5 路并行跑 `release`（io_uring 单测+跨线程+E2E）、`coverage`（debug epoll+覆盖率报告）、`tcl-core`、`tcl-repl` 与 `tcl-persist-cluster`。
2. **Linux 网络 + PID 命名空间硬隔离并绑不重叠 CPU 核**：同机并行跑 5 套 Redis 测试过去常撞端口或被 `pkill` 误杀。给每条 TCL 流水线套上 `unshare --net --pid --fork` 并分配独占核后，彻底消除互相干扰——同时把过去单线程串行掩盖掉的真实时序 Bug（如 1 ms 时钟舍入误差）全逼了出来。
3. **`staging → main` 自动晋升（`scripts/ci_nightly.sh`）**：禁止直接推 `origin/main`。开发先过 `--pre-push`（逐 commit 跑 fmt、clippy 与 811 单测）推到 `origin/staging`；只有 `scripts/ci_nightly.sh` 跑通全部 5 条全量 CI **外加** `memtier` A/B 门禁后，`origin/main` 才自动 fast-forward。

---

## 多架构发版：从 87 分钟（QEMU）压到 6 分钟（原生 ARM64 + `kind` 实机冒烟）

初版多架构（`linux/amd64` + `linux/arm64`）GHCR 发版在 x86_64 runner 上用 QEMU 模拟编译 Rust，虽然成功了，但耗时高达 **1 小时 26 分 49 秒**。

把 `.github/workflows/release.yml` 切到 **GitHub 原生 runner**（`ubuntu-22.04` 编 `x86_64-linux-gnu`、`ubuntu-24.04-arm` 编 `aarch64-linux-gnu`）后，整条流水线直接压到 **6 分 32 秒**：

1. **`build`（并行 ~4m20s）**：原生编译双架构 fat-LTO 二进制并打包 `.tar.gz` + `.sha256`；
2. **`release`（12s）**：从 `CHANGELOG.md` 提取对应版本日志发布 GitHub Release；
3. **`docker-build` + `docker-merge`（缓存下 ~45s）与 `helm`（11s）**：原生构建 `amd64`/`arm64` 镜像并用 `docker buildx imagetools create` 合并多架构索引，同时推送 OCI Helm Chart 到 `oci://ghcr.io/warrenzhu25/charts/rudis`；
4. **`smoke-e2e`（1m03s）**：在干净 runner 上直接实跑 `README.md` 里的命令——拉取 `ghcr.io/warrenzhu25/rudis:v0.1.0` 做 `docker run`（校验 UID `1000`、6379 `SET`/`GET` 与 9121 `/healthz`、`/readyz`、`/metrics`），再拉起真实 **`kind` K8s 集群**从 OCI 仓库安装 `standalone` 与 **3-Pod `mode=ha`**（`kubectl delete pod rudis-ha-0 --grace-period=0 --force` 强杀主 Pod 验证自动选主与零丢写）。

正是这个 `smoke-e2e` job 在首次运行时就抓出了 `Dockerfile` 里的 `--metrics-bind 127.0.0.1` Bug，拦在了对外发版之前。

---

## 小结

测试不是引擎写完后再补的装饰品，它本身就是产品。89 套官方 TCL、7 大真实 SDK、24/7 混沌 Soak、`memtier` A/B 门禁和实机 `docker run` + `kind` 切主冒烟，把每一次重构从赌博变成了常规动作。

准备好提你的第一个 PR 了吗？下一篇[第 7 篇：贡献者地图 — 代码结构、端到端新增命令与工程红线](07-contributing-guide-and-codebase-map.md)直接带你上手代码。
