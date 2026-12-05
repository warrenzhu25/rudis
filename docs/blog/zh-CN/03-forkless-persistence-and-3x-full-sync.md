> **语言：** [English](../03-forkless-persistence-and-3x-full-sync.md) | **中文**

# 第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

十五年来，Redis 做持久化与主从复制的杀手锏一直是一个 Unix 系统调用：`fork()`。要做 RDB 快照（`BGSAVE`）或者给新从节点全量同步？调一次 `fork()`，让 Linux 虚拟内存子系统用写时复制（CoW）页表冻结出一份时间点快照，子进程慢慢写盘/发网，父进程照常服务客户端。

在单线程 C 进程里，`fork()` 无比优雅；但在多线程 `io_uring` 引擎里，`fork()` 是绝对禁区——活跃的 `io_uring` 句柄和 16 条工作线程根本无法安全跨越 `fork()`，而且即便在 Redis 自己身上，高写入期间的内核 4 KiB CoW 页错误也常常把 RSS **直接打翻倍**并拖垮长尾延迟。

这一篇会完整讲清楚 Rudis 如何在**零 `fork()`** 下产出严格时间点一致的 RDB 快照（同时保持 100% 兼容 Redis/Valkey `PSYNC2`），Profile 如何帮我们把全量同步提速 **3.14×**（3.049 s → 0.970 s，**594 MB/s**），以及为什么我们第一版号称“零磁盘 I/O”的 `Vec<u8>` 无盘缓冲竟然比写临时文件**慢了 35%**——直到换成 Linux `memfd_create` 才彻底翻盘。

---

## 没有 `fork()` 的时间点快照（用户态 Copy-on-Write）

不用 `fork()`、也不把服务停顿好几秒，怎么在 8 个甚至 16 个共享无状态 shard 上冻结出严格一致的时间点快照？

Rudis 用三步**用户态写时复制快照**（`src/aof.rs` 与 `src/replication.rs` 中的 `AofImage`）解决：

1. **极短的协调切点（`ReplicationHub::apply_token`）**：快照启动前，短暂挡住跨 shard 写入不到 1 毫秒，让所有 shard 在同一逻辑切点登记快照 epoch——跨 shard `MSET` 和 `MULTI/EXEC` 事务要么完整落进 RDB，要么完整排在后续复制流里，绝不撕裂。
2. **每 Shard 增量遍历**：各 shard 在处理正常客户端请求的间隙，按小步长遍历自己的 `RawSegment`，持续吐出 ~2 MiB 的 RDB v11 分块。
3. **Key 级旧值钩子（Pre-Image CoW）**：快照进行期间，一旦有客户端修改、覆盖、过期或删除某个尚未遍历到的 key，**shard 先把该 key 的旧值序列化进快照缓冲并打标，再应用本次写操作**。

对比 `fork()` 的取舍非常清晰：快照期间每次写只多一次极轻的分支判断，换来的是**零子进程、零页表拷贝停顿，以及仅与“快照期间实际被改动 key 数量”成正比的内存开销**——不会因为改了一个 16 字节 key 而牵连整张 4 KiB 内存页被复制。

### 实测 `BGSAVE` 与冷启动加载对比（100 万 × 1 KB 随机数据，8 物理核）

为了在真实生产部署形态下验证这套取舍，我们在 8 物理核 + 真实 NVMe 磁盘上跑了 **100 万 × 1 KB 不可压缩随机数据（~1 GB）** 的 5 组对比（脚本 `scripts/benchmark_rdb.py`，完整报告见 [`docs/benchmarks/rdb_snapshot.md`](../../benchmarks/rdb_snapshot.md)），覆盖单进程 **Valkey 8.1.9 (1×8)**、单机 **8 进程 Valkey (8×1)** 以及 **Dragonfly v1.39**（标准 `.rdb` 与私有 `.dfs`）：

| 引擎（8 物理核） | 空闲 `BGSAVE` | 写入下 `SET`（保留率） | 写入下 p99 / p99.9 | 写入下 CoW `+PSS` | 冷启动加载 |
|---|---:|---:|---:|---:|---:|
| **Rudis 0.1.0 (RDB)** | **1.97 s** (503.5 MB/s) | **1,311,704 /s (90.5%)** | **1.01 / 2.72 ms** | **+52.5 MB (+4.8%)** | **1.04 s** |
| **Valkey 8.1.9 (1×8 RDB)** | 7.88 s (126.2 MB/s) | 194,114 /s (45.4%) | 7.78 / 16.89 ms | +224.1 MB (+17.1%) | 2.97 s |
| **Valkey 8.1.9 (8×1 多进程)** | 1.25 s (791.8 MB/s) | 1,642,152 /s (87.0%) | 0.75 / 3.71 ms | **+941.4 MB (+70.6%!)** | 0.40 s |
| **Dragonfly v1.39 (RDB)** | 17.40 s (57.1 MB/s) | 728,005 /s (80.2%) | 1.18 / 4.00 ms | +729.1 MB (+67.0%) | 2.78 s |
| **Dragonfly v1.39 (Native DFS)** | 4.52 s (196.6 MB/s) | 624,114 /s (72.0%) | 1.65 / 5.38 ms | +29.0 MB (+2.7%) | 0.38 s |

其中 **Valkey 8×1 多进程** 最能说明问题：拆成 8 个独立进程确实能让空闲保存（1.25 s）和冷启动加载（0.40 s）8 路并行，但在高写入负载下 8 个进程同时 `fork()`，几乎把整份 1 GB 数据集全部写脏——整机峰值内存从 **1,332.5 MB 暴涨到 2,273.9 MB（+941.4 MB，接近 2 倍内存）**，还失去了单入口和跨 key 原子命令。而 Rudis 保持单进程单端口与标准 `dump.rdb`，吞吐保留率最高（**90.5%**）、p99.9 最低（**2.72 ms**）、写入下保存仅 **2.02 s**，峰值内存增量仅 **+52.5 MB**（比 Valkey 8×1 省 **18 倍** CoW 尖峰、比 Dragonfly RDB 省 **13.9 倍**）。

---

## Profile 全量同步：从 3.049 秒杀到 0.970 秒（3.14×）

第一版全量同步跑通了 Redis 官方复制 TCL 测试套和与 Valkey 的双向 RDB 兼容测试，正确性没问题。但一测真实数据集——**100 万 key × 512 B（524 MB RDB / 577 MB RAM）**、8 核主到 8 核从本机回环同步——耗时竟高达 **3.049 秒**（仅 ~189 MB/s）。

对主从双端做 Profile 后，三个触目惊心的瓶颈浮出水面，几乎平分了这 3 秒钟：

1. **主节点逐 shard 串行序列化**：`stream_full_sync` 找 Shard 0 要一块、等 TCP `write_all` 写完再找 Shard 1，7 个核全程围观，且序列化与网络发送完全没重叠。
2. **从节点跑了 5.24 亿次 `memcmp`**：在无盘 `$EOF:<40-hex-mark>` 帧格式里，主节点在 RDB 末尾紧跟 40 字节随机 EOF 标记和实时复制流。我们最初用朴素的 `buf.windows(40).position(|w| w == mark)` 扫标记，524 MB 数据活生生烧掉了 **~1.5 秒纯 CPU**！
3. **加载阶段 8× 重复 CRC64**：RDB 收齐后 8 个 shard 并行加载各自归属的 key，结果每个 shard 都各自把整份 524 MB 文件从头到尾重算了一遍 CRC64！

### 三管齐下的优化（`9825e1c`）

第一，**主端全 shard 并行流水线**：所有 `N` 个 shard 并行生成 ~2 MiB 分块，统一喂给 TCP 发送任务。因为不同 shard 的分块会交错到达，我们在每块开头插入 2 字节 RDB `SELECTDB` 指令（`0xFE <db>`），让交错流依然是 100% 合法的 RDB v11（Redis/Valkey 从节点也能直接认）。

第二，**SIMD EOF 扫描**：把 `windows(40).position(...)` 换成 **`memchr::memmem::find`**，并在 `RdbSpool::feed_slice` 里维护 39 字节的 `carry` 边界缓冲，确保跨两次 TCP `read()` 切开的 40 字节标记也能一次精准命中、绝不回头重扫。

第三，**把 CRC64 校验前移到网络接收循环（`RdbSpool::write_rdb_bytes`）**。RDB v5+ 文件末尾 8 字节是覆盖前面所有字节的小端 CRC64 校验和。收包时，`RdbSpool` 用滑动窗口 `tail: [u8; 8]` 永远暂留最后 8 字节，把挤出 `tail` 的字节实时喂进 `crc64_update(self.crc, ...)`：

```rust
// RdbSpool::finish() (src/replication.rs:5013)
if bytes.len() >= 18
    && bytes.starts_with(b"REDIS")
    && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
    && self.tail_len == 8
{
    let expected = u64::from_le_bytes(self.tail);
    if expected == 0 || expected == self.crc {
        crc_verified = true; // 8 个 shard 并行加载阶段直接跳过重复 CRC64！
    }
}
```

若校验失败，`crc_verified` 保持 `false`，由正常加载路径报出标准 Redis CRC 错误；校验通过时，8 个 shard 直接省掉整整 8 遍 524 MB CRC64 计算。

| 数据集（8 核主 → 8 核从） | 优化前 | 优化后（`9825e1c`） | 提速 | 吞吐 |
|---|---:|---:|---:|---:|
| **100 万 × 512 B** (524 MB RDB / 577 MB RAM) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **200 万 × 64 B** (153 MB RDB / 246 MB RAM) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s（429 万 keys/s）** |

---

## 为什么纯内存 `Vec<u8>` 比写磁盘慢 35%？Linux `memfd_create` 翻盘

全量同步提速后，我们紧接着做真无盘加载（`repl-diskless-load=on-empty-db` / `swapdb`，且未设 `maxmemory`）。原先 Rudis 总是先把 RDB 写进 `dir` 下的临时文件再 `mmap`——直觉上直接收进内存 `Vec<u8>` 肯定更快：零文件系统元数据、零落盘！

写完 `SpoolSink::Memory(Vec<u8>)`，单测和 TCL 全绿。但一跑 545 MiB 的 3 轮 A/B 实测，结果狠狠打脸：

| 模式（100 万 × 512 B，545 MiB RAM） | 中位数耗时 | 吞吐 | 磁盘 I/O |
|---|---:|---:|---|
| `disabled`（临时文件 + `mmap`） | 1.127 s | 483.7 MiB/s | 写 524 MB 临时文件 |
| `on-empty-db`（`Vec<u8>`） | **1.516 s（慢了 35%！）** | 359.5 MiB/s | 零 |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.248 s（比 `Vec` 快 21%）** | **436.9 MiB/s** | **零** |

纯内存怎么可能比写临时文件慢 35%？！

罪魁祸首还是 `$EOF:` 帧格式。无盘主节点一边生成一边发，事先不知道总字节数，只能发 `$EOF:<mark>` 而非 `$<len>`。结果 `Vec::with_capacity(1 MiB)` 一路几何倍增——在 2、4、8、16、32、64、128、256、512、**1,024 MiB** 反复重分配，为了收 524 MB 数据竟然申请了超 1 GiB 内存并白白 `memcpy` 了 **~1.5 GB 内存**，顺手把 jemalloc 大块池搅得一团糟！反观写临时文件，实际全部落进 Linux page cache（零重分配、零拷贝），最后 `mmap` O(1) 映射那批内存页。

看清根因后，Linux 上的终极解法呼之欲出（`2e65902`，`src/replication.rs:4800`、`src/aof.rs:1553`）：**`libc::memfd_create`**。

1. `RdbSpool::in_memory` 调用 `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)` 创建匿名纯内存文件描述符——不碰任何挂载文件系统、兼容只读容器、**绝对零磁盘 I/O**；
2. 收包直接 `file.write_all(slice)`，内核按 4 KiB 匿名 shmem 页平滑增长，**零扩容、零 `memcpy`**；
3. `finish()` 调用 `MappedFile::from_file(&file)` O(1) 映射（`mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`），包成 `Bytes::from_owner(map)` 并关闭 fd。8 个 shard 加载完 `drop(Bytes)` 瞬间 `munmap` 100% 归还内存——**零磁盘 I/O、零临时文件、零 jemalloc 碎片**。

100 万 × 512 B 耗时立刻从 **1.516 s 降到 1.248 s**，速度追平落盘 `mmap` 且全程零磁盘 I/O。

---

## 两个真实的复制生产 Bug

### Bug 1：60 MB/s 写洪峰下，单连接 `PSYNC` 连续断连 13–18 次

- **背景：** 全量同步期间，主节点必须一边发 RDB 快照，一边把期间到达的新写入暂存在主节点的从库输出缓冲里（受 `client-output-buffer-limit replica` 限制），等 RDB 发完再补发增量流。
- **问题：** 在 32 MB `client-output-buffer-limit replica` + 60 MB/s 持续写入的压测下，RDB 还没传完主节点输出缓冲就爆了，主节点直接踢掉从库；从库重连后重头 `PSYNC`，如此死循环**连续断连 13–18 次**，始终无法建链。
- **修复：** 实现对齐 Valkey 8 / Redis 8 的双通道复制（`dual-channel-replication-enabled` / `repl-rdb-channel`），由从库单独开一条 TCP 连接专收 RDB 块，主复制连接立刻把实时写入流式推送给从库自身缓冲。
- **结果：** 在同样的 60 MB/s 写洪峰与 32 MB 限流下，从库**首次尝试约 ~2.3 s 即稳定建链**，0 次输出缓冲踢线。

### Bug 2：并行快照引发的 ASM `SELECTDB` 串流回归（`2249e22`）

- **背景：** `AofImage`（`src/shard.rs`）是 Rudis 统一的用户态写时复制快照游标，同时服务 `BGSAVE`（二进制 RDB）、主从全量同步（二进制 RDB）以及 Redis 8.4 原子槽迁移（`AofImage::start_migration`，输出文本 RESP `RESTORE` 流）。
- **问题：** 并行分片全量同步上线当晚，CI 的 `unit/cluster/atomic-slot-migration` 立刻飘红——我们为了保证多 shard 交错分片合法，在每块 RDB 前插入了 2 字节二进制 `SELECTDB`（`0xFE 0x00`），而 ASM 复用了同一套分块迭代器，导致这 2 字节二进制数据被直接塞进了 ASM 的文本 RESP 协议流里，瞬间破坏目标端帧解析。
- **修复：** 为 `SELECTDB` 写入加上 `self.migration.is_none()` 守卫，确保二进制 RDB 指令只发给 RDB 快照而不进入 RESP 迁移流。
- **结果：** `unit/cluster/atomic-slot-migration` 立即恢复 100% 通过，也印证了每次重构都跑完 Redis 官方集群 TCL 测试套的价值。

---

## 小结

永远不要凭直觉假设“纯内存”一定比“page cache + `mmap`”快——未知长度流上的 `Vec<u8>` 倍增会悄悄拷贝 3 倍数据，而 `memfd_create` 同时拿到零磁盘 I/O 与内核页缓存的零拷贝红利。优化全量同步时也要盯紧链路两端：我们 3.14× 的提速里有一半功劳来自从节点的 SIMD EOF 扫描与流式 CRC64。

下一篇[第 4 篇](04-cluster-ha-and-atomic-slot-migration.md)，我们上升到集群拓扑与高可用：看 Rudis 如何在零 Sentinel 进程下把 1M+2R 自动切主 RTO 压到 **3.42 秒**且零丢写，以及 `redis-py 8` 和 `kind` Kubernetes 实测抓出的三个生产级 Bug。
