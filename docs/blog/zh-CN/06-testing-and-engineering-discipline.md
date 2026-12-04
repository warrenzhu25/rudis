> **语言：** [English](../06-testing-and-engineering-discipline.md) | **中文**

# 第 6 篇：5 层测试金字塔、85→16 分钟 CI 与 87→6 分钟多架构发版

*《[Rudis 内部原理](README.md)》系列第 6 篇。*

任何内存库都能跑出一张好看的 5 秒 `memtier` 柱状图。真正难的是保证 `kill -9` 不丢已确认写入、槽迁移后主从不漂移、真实客户端在 RESP3 下不报错。

最后一篇总结守护每一次 Rudis 发布的 5 层验证金字塔，以及我们如何把 CI 和多架构发版提速到愿意天天跑的程度。

---

## 1. 5 层验证金字塔

| 层级 | 运行内容 | 拦截的问题 |
|---|---|---|
| **1. Rust 单测 & E2E** | 811 个单测 + 跨线程/E2E（同时覆盖 `io_uring` 与 `epoll`）+ `compact`/`smallhash` Miri 检查 | 逻辑回归、`unsafe` UB、`io_uring` 与 `epoll` 行为偏差 |
| **2. Redis/Valkey TCL 官方套件** | **89 套未修改的官方 TCL 测试套**（`scripts/ci_local.sh`）。每条跳过用例都必须在 `scripts/tcl_skips/` 写明架构原因 | 15 年积累的 Redis 边界语义（驱逐、`WAITAOF`、`PSYNC2`、ASM、ACL、Lua、lazyfree） |
| **3. 7 大主流 SDK 兼容矩阵** | `redis-py 8.1`、`go-redis v9.23`、`ioredis 5.6`、`node-redis 5.5`、`valkey-glide 1.3`、`jedis 5.2`、`lettuce 6.5` 覆盖 13 类场景（含 `unixsocket`、`sentinel`） | 真实客户端 RESP2/RESP3 编解码细节（如 `redis-py 8` 要求 RESP3 `%N` Sentinel map） |
| **4. 持续混沌 Soak + Fuzzing** | 24/7 6 节点集群混沌压测（`soak_cluster.py`：稳态负载 + 切主 + reshard + ASM + `kill -9` + `DEBUG DIGEST` 全量比对）+ 1M+2R HA 混沌（`soak_ha.py`）+ 全协议解析器 Fuzzing | 极低概率竞态、慢内存泄漏、确认写丢失、畸形报文崩溃 |
| **5. 自动化 `memtier` A/B 门禁** | `scripts/check_perf_regression.py` 每次晋升 `main` 前与当前 `origin/main` 交错对比 | 无意引入的热路径堆分配、锁竞争或吞吐回退 |

---

## 2. 本地全量 CI：从 85 分钟压到 ~16–20 分钟

85 分钟的测试没人愿意天天跑。我们通过三步把 `scripts/ci_local.sh --full` 压到了 **~16–20 分钟**：
1. 预先统一编译 release、test、coverage 产物；
2. 扇出 **5 条并行流水线**（`release` io_uring、`coverage` legacy、`tcl-core`、`tcl-repl`、`tcl-persist-cluster`），每条跑在独立的 Linux **network namespace + PID namespace** 并绑定互不重叠的 CPU 核，彻底杜绝端口冲突与误杀进程；
3. `origin/main` 受 `scripts/ci_nightly.sh` 守卫：开发推送至 `origin/staging`，只有 5 条全量 CI + `memtier` A/B 全绿才自动 fast-forward 到 `origin/main`。

---

## 3. 多架构发版：从 87 分钟（QEMU）压到 6 分钟（原生 ARM64）

第一版多架构 GHCR 发版用 QEMU 模拟编译 `linux/arm64`，耗时 **1 小时 26 分钟**。

把 `.github/workflows/release.yml` 切到**原生 runner**（`ubuntu-22.04` 编 `x86_64-linux-gnu`、`ubuntu-24.04-arm` 编 `aarch64-linux-gnu`），再用 `docker buildx imagetools create` 合并多架构 manifest 后，整套发版（双架构 fat-LTO 二进制、GitHub Release、多架构 GHCR Docker 镜像、OCI Helm Chart `oci://ghcr.io/warrenzhu25/charts/rudis`）总耗时降到 **6 分 32 秒**！

更关键的是，流水线最后自带 **`smoke-e2e` 实机冒烟**：
1. `docker run ghcr.io/warrenzhu25/rudis:v0.1.0` → 校验非 root UID 1000、6379 `SET`/`GET` 与 9121 `/healthz`、`/readyz`、`/metrics`（上线前正是它一把抓出了 `Dockerfile` 里的 `--metrics-bind 127.0.0.1` Bug）；
2. 拉起真实 **`kind` Kubernetes 集群**，从刚发布的 OCI Helm Chart 实装 `standalone` 与 3-Pod `mode=ha`（强删 `rudis-ha-0` 验证自动选主与零数据丢失）。

---

## 下一步

- **5 秒体验 Rudis**：`docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/warrenzhu25/rudis:v0.1.0`
- **深入源码规格文档**：[`docs/internal/`](../../internal/)
- **查阅与 Redis 行为差异**：[`docs/differences.md`](../../differences.md)
- **运行 AI/LLM 示例**：[`examples/`](../../../examples/)
