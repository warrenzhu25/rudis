> **语言：** [English](../03-forkless-persistence-and-3x-full-sync.md) | **中文**

# 第 3 篇：无 `fork()` 快照、3× 全量同步加速与 `memfd_create` 反杀 `Vec<u8>`

*《[Rudis 内部原理](README.md)》系列第 3 篇。*

Redis 和 Valkey 用 Unix `fork()` 解决 `BGSAVE`、`BGREWRITEAOF` 和 `+FULLRESYNC`。在单线程 C 进程里 `fork()` 很优雅，但在多线程 `io_uring` 引擎里，`fork()` 是禁区——活跃的 `io_uring` 句柄和多线程无法安全继承，高写入下的内核写时复制（CoW）页错误还可能让 RSS **直接翻倍**。

这篇下钻到 Rudis 的无 `fork()` 快照机制、全量同步 **3.14× 提速（594 MB/s）**的实操优化、`RdbSpool` 的滑动窗口流式 CRC64 与 `$EOF:` 状态机，以及为什么 `Vec<u8>` 无盘缓冲比落盘慢 35%、最终靠 Linux `memfd_create` 翻盘。

---

## 1. 无 `fork()` 时间点快照（用户态 Copy-on-Write）

没有 `fork()`，怎么在 `N` 个独立 shard 上做出严格时间点一致的 RDB？

1. **协调切点（`ReplicationHub::apply_token`）**：快照启动前短暂挡住跨 shard 写入，让所有 shard 在同一逻辑切点登记快照 epoch——跨 shard `MSET` 和 `MULTI/EXEC` 要么完整进 RDB，要么完整留在后续复制流里。
2. **每 Shard 增量遍历**：各 shard 在正常处理客户端命令的间隙，按步遍历 `RawSegment` 产出 ~2 MiB 的 RDB v11 分块。
3. **Key 级旧值钩子（Pre-Image CoW）**：快照期间如果客户端修改、覆盖、过期或删除了某个尚未序列化的 key，**shard 先把旧值序列化进快照缓冲并打标，再应用客户端写入**。

语义与 `fork()` **100% 等价**，零子进程、零页表拷贝停顿，额外内存仅与快照期间实际被改动的 key 数量成正比。

---

## 2. Profile 揪出三大瓶颈：3.049 s → 0.970 s（3.14×，594 MB/s）

初版全量同步同步 **100 万 × 512 B（524 MB RDB / 577 MB RAM）** 耗时 **3.049 s**，Profile 暴露了三个硬瓶颈：

1. **主节点逐 shard 串行快照**：问 Shard 0 要一块、等 TCP `write_all` 写完再问 Shard 1，7 个核全程围观。
2. **从节点朴素扫描 `$EOF:` 烧掉 ~1.5 s**：用 `buf.windows(40).position(...)` 在 524 MB 数据流里找 40 字节 EOF 标记，做了 **5.24 亿次 `memcmp`**！
3. **8× 重复 CRC64**：8 个 shard 并行加载 RDB 时，每个 shard 各自重算了一遍 524 MB 的 CRC64。

### 三管齐下（`9825e1c`）
1. **全 Shard 并行快照流水线**：主节点并行拉起所有 shard 的 `AofImage`；为保证交错分块仍是合法 RDB v11，每个 ~2 MiB 分块前插入 2 字节 `SELECTDB`（`0xFE <db>`），吃满多核与网卡。
2. **SIMD EOF 扫描**：改用 `memchr::memmem::find` + 39 字节 `carry` 边界缓冲（处理跨 TCP `read()` 边界切开的 40 字节标记）。
3. **流式增量 CRC64（`RdbSpool::write_rdb_bytes`）**：收包时将末尾 8 字节暂存在 `tail: [u8; 8]`（RDB v5+ 小端 CRC64 尾校验），其余字节实时喂给 `crc64_update(self.crc, ...)`：

```rust
// RdbSpool::finish() (src/replication.rs:5013)
if bytes.len() >= 18
    && bytes.starts_with(b"REDIS")
    && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
    && self.tail_len == 8
{
    let expected = u64::from_le_bytes(self.tail);
    if expected == 0 || expected == self.crc {
        crc_verified = true; // 8 个 shard 加载期直接跳过重复 CRC64！
    }
}
```

### 实测对比（8 核主 → 8 核从）

| 数据集 | 优化前 | 优化后（`9825e1c`） | 提速 | 吞吐 |
|---|---:|---:|---:|---:|
| **100 万 × 512 B** (524 MB RDB) | 3.049 s | **0.970 s** | **3.14×** | **594.3 MB/s** |
| **200 万 × 64 B** (153 MB RDB) | 1.047 s | **0.466 s** | **2.25×** | **527.9 MB/s（429 万 keys/s）** |

---

## 3. 为什么 `Vec<u8>` 比落盘慢 35%？Linux `memfd_create` 翻盘（`2e65902`）

实现 `repl-diskless-load=on-empty-db` 真无盘加载时，初版用 `SpoolSink::Memory(Vec<u8>)`，测试全绿，结果 545 MiB A/B 实测直接打脸：

| 模式（100 万 × 512 B，545 MiB RAM） | 中位数耗时 | 吞吐 | 磁盘 I/O |
|---|---:|---:|---|
| `disabled`（临时文件 + `mmap`） | 1.127 s | 483.7 MiB/s | 写 524 MB 临时文件 |
| `on-empty-db`（`Vec<u8>`） | **1.516 s（慢 35%！）** | 359.5 MiB/s | 零 |
| **`on-empty-db`（`memfd_create` + `mmap`）** | **1.248 s（比 `Vec` 快 21%）** | **436.9 MiB/s** | **零** |

**根因**：`$EOF:` 流不提前声明总长度，`Vec::with_capacity(1 MiB)` 一路倍增到 2、4、8、…、512、**1,024 MiB**，白白 `memcpy` 了 **~1.5 GB 内存** 并打乱 jemalloc 大块分配。

**Linux `memfd_create` 方案（`src/replication.rs:4800`、`src/aof.rs:1553`）**：
1. 调用 `libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC)` 创建匿名纯内存 fd；
2. `file.write_all(slice)` 直接按 4 KiB 内核 shmem 页增长，**零扩容拷贝**；
3. `finish()` 调用 `MappedFile::from_file(&file)`（`mmap(PROT_READ, MAP_PRIVATE)` + `madvise(MADV_SEQUENTIAL)`）O(1) 零拷贝映射成 `Bytes::from_owner(map)` 并关闭 fd。8 个 shard 加载完 `drop(Bytes)` 瞬间 `munmap` 100% 归还内存——**零磁盘 I/O、零临时文件、零 jemalloc 碎片**。

---

## 4. 双通道复制与 ASM `SELECTDB` 串流事故

- **双通道（`dual-channel-replication-enabled` / `repl-rdb-channel`）**：60 MB/s 持续写入 + 32 MB 从节点输出缓冲上限下，单通道死循环 13–18 次连不上；双通道把 RDB 与增量写拆成两条连接，**首次尝试 ~2.3 s 即建链**。
- **ASM `SELECTDB` 回归（`2249e22`）**：并行快照上线后 `atomic-slot-migration` 报错，因为 `AofImage::start_migration` 复用了分块逻辑，把二进制 `SELECTDB`（`0xFE 0x00`）写进了 ASM 的 RESP `RESTORE` 流。加上 `self.migration.is_none()` 守卫后彻底修复。

---

*下一篇：[第 4 篇：零 Sentinel 1M+2R 高可用、Redis Cluster 与原子槽迁移](04-cluster-ha-and-atomic-slot-migration.md)。*
