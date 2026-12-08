# 推广前审阅：邀请更多人评测前建议完成的事项

> 2026-12-07 审阅 `main`（`3e28131`）时的结论，并于 **2026-12-08** 完成大部分整改（详见下方状态标注）。
>
> ### 整改完成状态（2026-12-08）
> - **已完成**：#1（`scripts/tcl_skips/unit/lazyfree.txt`）、#2（全部 Docker 示例改为 `127.0.0.1` 绑定）、#4（全部 4 份新基准已用 **Dragonfly v2.1** 与 Valkey 9.2.0 重跑并刷新）、#5（消除 `P=1` 空 `buf` 无效 `recv` 系统调用与重复 `client_registry` 查找，8 核 `P=1` +15.7% / p99 −27%，YCSB A +12.4% / p99 −25%）、#6（`INFO multiplexing_api` 真实驱动上报 + `deploy/seccomp/rudis-io-uring.json`）、#8（默认单机模式已支持跨分片 VLL Lua；Cluster / `--cross-shard-strict` 行为已在 README 首屏说明）、#9（新增 6 大框架模式 E2E 验证脚本 `scripts/test_framework_patterns.py` 并更新 `docs/client_compat.md`）、#10（新增自动识别核数的 `scripts/quick_compare.sh`）、#11（`build.rs` 非 Linux 友好报错并指引 Docker）、#12（中英文 README 补齐持久化默认值说明）、#13（新增一键诊断脚本 `scripts/collect_diag.sh` 并接入 Bug Report 模板）、#14（实验性命令默认关闭 `enable-experimental-commands = no`）、#15（`PackedZSet` 补齐 `SMALL_ZSET_MAX_VALUE = 64` 成员大小上限）。
> - **待你拍板 / 下一版本**：#3（当前版本号保持 `0.1.0`，review 完毕后即可打 `v0.1.1` tag 切 Release 镜像）；#5/#7 更底层的 `monoio` 调度改造与小 Key 内存进一步压缩留待后续迭代。

## 优先级总览

如果只做三件事：

1. 降低 P=1（不开 pipeline）的延迟；
2. 处理默认多线程配置下的 Lua `CROSSSLOT`；
3. 提供能自动识别核数的对比脚本，并在 Docker 命令里说明 seccomp 的写法。

前两项决定别人“跑起来是什么感觉”，第三项决定别人“能不能顺利跑起来”。

---

## P0：发出邀请前必须处理

### 1. CI 红灯：`unit/lazyfree.tcl` 时好时坏
- **现象**：同一个 commit 在 `main` 上失败、在 `staging` 上通过（`62e5d86`、`dfc6589` 都出现过）。
  两条失败断言是 `$peak_mem > $orig_mem + 1000000`。
- **原因**：测试往一个集合里 `SADD` 10 万个整数，要求 `used_memory` 至少涨 1 MB。Rudis 存整数集合很紧凑，
  实际只涨了 0.85–0.98 MB，刚好卡在阈值附近。
- **两种处理方式（需要你取舍）**：
  - 让集合遵守 `set-max-intset-entries`（默认 512），超过后转换编码，和 Redis 行为一致，但会多占内存；
  - 把这条测试列为已知差异跳过，同时把 README 里“89 套未修改的套件”的说法改准确。

### 2. Docker 默认配置的暴露面
- `Dockerfile` 的 `CMD` 带 `--protected-mode no`，README 和推广文稿里的命令是
  `docker run --rm -p 6379:6379 ...`。在云主机上照做，6379 会无密码暴露到公网。
- **建议**：README 和推广文稿的示例改成 `-p 127.0.0.1:6379:6379`；如果要监听公网，在旁边写明怎么设置密码或 ACL。

### 3. 发 v0.1.1，让镜像和文档对得上
- 内存报告里的数据来自 tag 之后的提交（PackedZSet、PackedList 预分配等），但推广文稿里的命令用的是
  `ghcr.io/warrenzhu25/rudis:v0.1.0`，镜像里没有这些改动。
- 各基准报告里写的“Rudis 0.1.0”也要对应改成实际测试时用的版本。

### 4. 用 Dragonfly v2.1 重跑四份新基准
- `standard_memtier.md`、`ycsb.md`、`memory_footprint.md`、`ann_benchmarks.md` 用的都是 Dragonfly v1.39.0。
  v1.39 在 pipeline 模式下 GET 超过约 64 字节的值时，比 v2.1 慢约 5 倍，所以这几份报告里 Rudis 相对
  Dragonfly 的优势可能被夸大了。
- 重跑后删掉这几份报告里的版本说明。`benchmark_multicore_suite.py` 也应把引擎版本写进结果 JSON（目前没有记录）。

---

## P1：第一印象（大多数人会先用默认参数跑一下）

### 5. 不开 pipeline（P=1）时的延迟
- YCSB（Hash、Zipfian、P=1）：Workload A/B/D/F 是 Valkey 领先，C 是 Dragonfly 领先，Rudis 落后约 4%–21%，
  p99 约为对手的 2 倍（2.5–3.0 ms 对 1.0–1.5 ms）。
- memtier 8 核 1 KB 读写混合：Valkey 领先 9%–38%。
- 很多人第一件事就是跑默认参数的 `redis-benchmark`，这正好是 Rudis 落后的场景。
- **方向**（`ycsb.md` 里已经写到）：降低跨分片唤醒延迟；让 hot key 缓存也覆盖 `HGETALL` 这类 Hash 读。

### 6. Docker 里实际跑的是 epoll
- 默认 seccomp 会拦掉 `io_uring`，用 Docker 试的人测到的是降级后的路径。
- **建议**：随仓库附一个放行 `io_uring_*` 的 seccomp profile，README 给出 `--security-opt seccomp=...` 的写法；
  启动日志醒目地打出当前 I/O 后端（`io_uring` / `epoll`）。

### 7. 小 key 的内存
- 100 万个 64 B 字符串：Rudis 139.1 B/key，Valkey 117.0 B/key（多约 21%）。
- 10 字段 Hash 多约 14.5%，20 成员 ZSet 1.46×（Valkey 1.00×），20 元素 List 多约 23%。
- 很多人会用 `INFO memory` 对比小 key 的内存，建议在邀请评测前先改善一些。

---

## P1：兼容性（真实应用最容易卡在这里）

### 8. 默认多线程配置下 Lua 跨分片返回 `CROSSSLOT`
- BullMQ、Sidekiq 一类的队列库和很多限流库都依赖多 key Lua 脚本，用默认配置会直接失败。
- **建议二选一**：
  - 实现跨分片 Lua 执行（哪怕慢一些，比如在执行期间锁住相关分片）；
  - 保持现状，但报错信息里直接给出解决办法（`{hash_tag}` 或 `--threads 1`），并在 README 首屏写明。

### 9. 补一份常见框架的兼容矩阵
- 现在测的是 7 个语言 SDK。建议再加：BullMQ、Sidekiq、Celery（Redis broker）、Spring Data Redis、
  Django cache、常见基于 Lua 脚本的限流库。
- 别人评测时用的通常是框架，不会直接调 SDK。结果可以写进 `docs/client_compat.md`。

---

## P2：让人能顺利地自己跑分

### 10. 能自动识别核数的对比脚本
- `scripts/benchmark_multicore_suite.py` 把 32 物理核的拓扑写死了（服务端 0–15、客户端 16–31），大多数人的机器跑不了。
- **建议**：提供 `scripts/quick_compare.sh` 一类的脚本，自动探测核数、平分给服务端和客户端，
  对比用户本机已有的 Redis/Valkey，最后打印一张表。

### 11. 非 Linux 平台的提示
- Rudis 只支持 Linux 运行。在 macOS 上 `cargo build` 时要给出明确的错误提示，并引导用户改用 Docker。（待确认目前的报错是否友好。）

---

## P2：数据安全与反馈链路

### 12. 把持久化默认值写清楚
- 二进制默认是否开启 AOF/RDB、`fsync` 策略、Docker 镜像（`--aof true`）和二进制的默认值差别，
  集中写在 README 的一个小节里。评测的人一定会问“进程被 kill 之后会丢多少数据”。

### 13. 降低提交问题的门槛
- 提供一个一键收集诊断信息的命令（版本、git commit、I/O 后端、生效配置、最近的错误和 panic 记录），
  issue 模板里让用户直接贴上输出。

---

## P3：先收窄范围

### 14. 实验性功能默认关闭
- 向量检索、Search、JSON、NVMe 分层、MCP 等默认关闭，或放到 feature flag / 配置开关后面，
  `docs/experimental.md` 写明怎么打开。
- 评测者碰到的功能面越小，出问题的概率越低，你需要回应的 issue 也越少。

### 15. 小 ZSet 只按元素个数判断编码
- `SMALL_ZSET_LIMIT = 128`，但没有限制成员大小。成员很大时，`PackedZSet` 每次更新都要搬动整个 buffer、
  `ZSCORE` 也要线性扫描所有成员。可以参考 Redis 的 `zset-max-listpack-value`，加一个单成员字节上限。

---

## 推广节奏建议

1. **小范围试用（约 1 周）**：先找 5–10 位做 Rust 或 Redis 的朋友，在干净的机器上照着 README 从零跑起来，修掉卡住的地方。
2. **具体的邀请**：开一个置顶 issue，标题类似“用你的真实负载试 Rudis，报告兼容性差异”，配合现有的 compatibility issue 模板；
   打开 Discussions，标几个 good first issue。
3. **中文渠道先行**：V2EX“分享创造”、Rust 中文社区，再在知乎或掘金发总纲长文（`docs/blog/zh-CN/00-why-we-built-rudis.md`）。
4. **英文渠道**：r/rust → Show HN（太平洋时间周二到周四上午 8–10 点）→ Lobsters，再投稿 This Week in Rust。
   每天只发一个渠道，发完后 2–3 小时内守着回复评论。
