> **语言：** [English](../03-forkless-persistence-and-3x-full-sync.md) | **中文**

# 第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

Redis 和 Valkey 依赖 Unix `fork()` 实现 `BGSAVE`、`BGREWRITEAOF` 和主从全量同步。但在多线程 thread-per-core + `io_uring` 架构里，`fork()` 既不安全（活跃 `io_uring` 环和多线程状态不可安全继承），又会在高写入下引发内核写时复制（CoW）内存翻倍。

Rudis 在**零 `fork()`** 的前提下实现了严格时间点一致的 RDB 快照与 100% 兼容 Redis/Valkey 的 `PSYNC` 全量同步。

---

## 1. 无 `fork()` 时间点快照原理

发起 `BGSAVE` 或 `+FULLRESYNC` 时：
1. 所有 shard 做一次极短的协调切点（`AofImage` 快照 epoch），保证跨 shard `MSET` 和 `MULTI/EXEC` 事务要么完整落入快照，要么完整在快照之后。
2. 每个 shard 在正常处理客户端请求的间隙，增量遍历自己的 `RawSegment`。
3. 若客户端修改或删除了尚未序列化的 key，**shard 先把该 key 的旧值写入快照缓冲，再执行本次写操作**。

语义与 `fork()` 完全等价，但**无子进程、无页表拷贝抖动、无 2× CoW 内存尖峰**。

---

## 2. 全量同步提速 3.14×（3.05 s → 0.97 s）

第一版全量同步跑通了所有 Redis 复制 TCL 测试，但同步 **100 万 × 512 B（524 MB RDB / 577 MB RAM）** 耗时 **3.05 秒**。Profile 揪出三个经典瓶颈：

1. **主节点逐 shard 串行快照**：等 Shard 0 序列化并发完 TCP 再问 Shard 1，7 个核全程干等。
2. **从节点 `$EOF:` 标记朴素扫描**：用 `buf.windows(40).position(...)` 找 40 字节 EOF 标记，524 MB 数据做了 **5.24 亿次 `memcmp` ≈ 烧掉 1.5 秒纯 CPU**！
3. **8× 重复 CRC64 校验**：8 个 shard 并行加载 RDB 时，每个 shard 都独立把 524 MB 完整算了一遍 CRC64。

### 优化方案（`9825e1c`）
- **全 shard 并行快照**：所有 shard 并行序列化 ~2 MB 分块（每块前置 2 字节 `SELECTDB` 保证交错流仍是合法 RDB），就绪即发。
- **SIMD EOF 扫描**：改用 `memchr::memmem::find`。
- **流式增量 CRC64**：`RdbSpool` 在接收字节流时顺手算完 CRC64，校验通过后 8 个 shard 加载阶段直接跳过重复校验。

### 实测结果（8 核主 → 8 核从）

| 数据集 | 优化前 | 优化后（`9825e1c`） | 提速 | 吞吐 |
|---|---:|---:|---:|---:|
| **100 万 × 512 B** (524 MB RDB) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **200 万 × 64 B** (153 MB RDB) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s（429 万 keys/s）** |

---

## 3. 双通道复制（`dual-channel-replication-enabled` / `repl-rdb-channel`）

在 ~60 MB/s 持续写入 + 32 MB `client-output-buffer-limit replica` 限制下，单连接全量同步会把所有增量写堵在主节点缓冲里，反复触发限流断连、死循环 13–18 次都连不上；开启双通道复制后，RDB 走独立连接，增量写立刻流向从节点缓冲，**首次尝试 ~2.3 s 即成功建链**。

---

## 4. 两个被实测和 CI 抓出来的经典翻车与修复

### 翻车 1：纯内存 `Vec<u8>` 无盘加载反比写临时文件慢 35%
实现 `repl-diskless-load=on-empty-db` 真无盘加载时，第一版直接用 `Vec<u8>` 缓冲 RDB，所有测试全绿——但一跑 545 MiB A/B 基准：
- 写临时文件 + `mmap`：**1.13 s**
- 纯内存 `Vec<u8>`：**1.52 s（慢了 35%！）**

**原因**：`$EOF:` 流式传输事先不知道总长度，`Vec<u8>` 一路从 1 MB 倍增到 1,024 MB，累计多拷贝 **~1.5 GB 内存** 并引发 jemalloc 大块抖动。

**解法（`2e65902`）**：在 Linux 上用 `libc::memfd_create("rudis-rdb-spool", MFD_CLOEXEC)` 创建匿名纯内存 fd，收完后 `MappedFile::from_file` O(1) 零拷贝 `mmap`。耗时立刻降回 **1.25 s**——**追平临时文件速度，且 0 磁盘 I/O、0 临时文件**。

### 翻车 2：`SELECTDB` 字节串进原子槽迁移（ASM）流
并行快照上线后，夜间 CI 的 `atomic-slot-migration` 报错：原因是 ASM 复用了 `AofImage` 分块逻辑，2 字节二进制 RDB `SELECTDB`（`0xFE 0x00`）被塞进了 ASM 的 RESP `RESTORE` 流。加上 `self.migration.is_none()` 守卫（`2249e22`）后立刻恢复全绿。

---

*下一篇：[第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移](04-cluster-ha-and-atomic-slot-migration.md)。*
