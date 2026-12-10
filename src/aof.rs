use bytes::BytesMut;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use crate::resp::Command;
use crate::shard::ShardDb;

static MAX_AOF_FSYNC_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static NO_APPENDFSYNC_ON_REWRITE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static AOF_REWRITE_IN_PROGRESS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub(crate) fn record_aof_fsync_us(us: u64) {
    MAX_AOF_FSYNC_US.fetch_max(us, Ordering::Relaxed);
}

/// Returns the peak AOF `fsync` duration (in ms) observed since the last call
/// and resets the accumulator for the next 1s AUTOTUNE window.
pub fn take_max_aof_fsync_ms() -> u64 {
    MAX_AOF_FSYNC_US.swap(0, Ordering::Relaxed) / 1000
}

pub fn no_appendfsync_on_rewrite() -> bool {
    NO_APPENDFSYNC_ON_REWRITE.load(Ordering::Relaxed)
}

pub fn set_no_appendfsync_on_rewrite(enabled: bool) {
    NO_APPENDFSYNC_ON_REWRITE.store(enabled, Ordering::Relaxed);
}

/// Returns `true` if any shard currently has an AOF rewrite in progress.
#[inline]
pub fn aof_rewrite_in_progress() -> bool {
    AOF_REWRITE_IN_PROGRESS.load(Ordering::Relaxed) > 0
}

/// Returns `true` when `no-appendfsync-on-rewrite` is enabled and an AOF
/// rewrite is currently in progress, meaning background `fsync` should be
/// skipped to avoid disk I/O contention.
#[inline]
pub fn should_skip_fsync_for_rewrite() -> bool {
    no_appendfsync_on_rewrite() && aof_rewrite_in_progress()
}

struct RewriteInProgressGuard;

impl RewriteInProgressGuard {
    fn enter() -> Self {
        AOF_REWRITE_IN_PROGRESS.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for RewriteInProgressGuard {
    fn drop(&mut self) {
        AOF_REWRITE_IN_PROGRESS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Absolute unix-ms deadline `d` from now. Expiries are written to the AOF as
/// absolute times (like Redis' PEXPIREAT/PXAT propagation) so that downtime
/// between write and replay does not extend a key's lifetime.
fn unix_ms_after(d: std::time::Duration) -> u128 {
    // Nearest millisecond of the sum: truncating the clock and `d`
    // separately wrote a key's absolute deadline up to 2 ms early.
    ((crate::table::unix_now() + d).as_nanos() + 500_000) / 1_000_000
}

#[derive(Clone, Debug)]
pub struct AofConfig {
    pub enabled: bool,
    pub dir: PathBuf,
    pub fsync_every_sec: bool,
}

impl Default for AofConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dir: PathBuf::from("."),
            fsync_every_sec: true,
        }
    }
}

/// One shard's AOF progress, readable from any thread: bytes appended so far
/// and bytes handed to the kernel (both monotonic, unaffected by rewrites).
/// A connection compares them before replying to a write batch (see
/// [`AofWriter::write_through`]).
#[derive(Debug, Default)]
pub struct AofProgress {
    pub appended: std::sync::atomic::AtomicU64,
    pub written: std::sync::atomic::AtomicU64,
    /// Appended bytes an fsync has made durable (WAITAOF's local copy).
    pub fsynced: std::sync::atomic::AtomicU64,
    /// errno of this shard's last failed AOF write, 0 once a write succeeds.
    pub write_error: std::sync::atomic::AtomicI32,
}

/// Shards (of any server) whose last AOF write failed: lets the write path
/// skip the per-port check while there are none.
static AOF_SHARDS_IN_ERROR: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl AofProgress {
    /// Records the outcome of an AOF write (`Err(errno)` or `Ok`), logging
    /// the transitions like Redis.
    fn record_write(&self, res: Result<(), i32>) {
        use std::sync::atomic::Ordering::SeqCst;
        static LOG_LIMIT: crate::log::RateLimit = crate::log::RateLimit::new();
        match res {
            Err(errno) => {
                let errno = errno.max(1);
                if self.write_error.swap(errno, SeqCst) == 0 {
                    AOF_SHARDS_IN_ERROR.fetch_add(1, SeqCst);
                }
                if LOG_LIMIT.allow(std::time::Duration::from_secs(1)) {
                    crate::log_warning!(
                        "Error writing to the AOF file: {}",
                        std::io::Error::from_raw_os_error(errno)
                    );
                }
            }
            Ok(()) => {
                if self.write_error.load(SeqCst) != 0 && self.write_error.swap(0, SeqCst) != 0 {
                    AOF_SHARDS_IN_ERROR.fetch_sub(1, SeqCst);
                    crate::log_warning!("AOF write error looks solved, Redis can write again.");
                }
            }
        }
    }

    /// Whether some appended bytes are not yet written to the kernel.
    #[inline]
    pub fn pending(&self) -> bool {
        self.written.load(Ordering::Acquire) < self.appended.load(Ordering::Acquire)
    }
}

type ProgressMap = std::collections::HashMap<(u16, usize), std::sync::Arc<AofProgress>>;
static AOF_PROGRESS: std::sync::LazyLock<parking_lot::Mutex<ProgressMap>> =
    std::sync::LazyLock::new(Default::default);

/// Shard `shard`'s progress on the server at `port` (created on first use,
/// so the writer and the connections share it whichever comes first).
pub fn aof_progress(port: u16, shard: usize) -> std::sync::Arc<AofProgress> {
    AOF_PROGRESS
        .lock()
        .entry((port, shard))
        .or_default()
        .clone()
}

/// The `-MISCONF` reply for write commands while an AOF write of the server
/// at `port` is failing (e.g. disk full), as Redis refuses writes then: it
/// would otherwise keep acknowledging writes it cannot persist. `None` when
/// writes are allowed.
pub fn aof_write_misconf(port: u16) -> Option<String> {
    if AOF_SHARDS_IN_ERROR.load(Ordering::Relaxed) == 0 {
        return None;
    }
    let errno = AOF_PROGRESS
        .lock()
        .iter()
        .filter(|((p, _), _)| *p == port)
        .map(|(_, pr)| pr.write_error.load(Ordering::Relaxed))
        .find(|&e| e != 0)?;
    Some(format!(
        "-MISCONF Errors writing to the AOF file: {}\r\n",
        std::io::Error::from_raw_os_error(errno)
    ))
}

/// Every shard's progress on the server at `port`.
pub fn aof_progress_all(port: u16, shards: usize) -> Vec<std::sync::Arc<AofProgress>> {
    (0..shards).map(|s| aof_progress(port, s)).collect()
}

/// Bytes the shards of the server at `port` appended to their AOF but have
/// not yet written to the kernel.
pub fn aof_unwritten_bytes(port: u16, shards: usize) -> u64 {
    use std::sync::atomic::Ordering::Acquire;
    aof_progress_all(port, shards)
        .iter()
        .map(|p| {
            p.appended
                .load(Acquire)
                .saturating_sub(p.written.load(Acquire))
        })
        .sum()
}

/// A shard's AOF writer, if AOF is on, shared by everything on the shard
/// that appends to it (its router and their clones, its mailbox loop, the
/// expiry log). Swapped when `CONFIG SET appendonly` turns AOF on or off.
#[derive(Clone, Default)]
pub struct AofSlot(
    std::rc::Rc<std::cell::RefCell<Option<std::rc::Rc<std::cell::RefCell<AofWriter>>>>>,
);

impl AofSlot {
    pub fn new(writer: Option<std::rc::Rc<std::cell::RefCell<AofWriter>>>) -> Self {
        Self(std::rc::Rc::new(std::cell::RefCell::new(writer)))
    }

    /// The writer now (None with AOF off).
    #[inline]
    pub fn get(&self) -> Option<std::rc::Rc<std::cell::RefCell<AofWriter>>> {
        self.0.borrow().clone()
    }

    #[inline]
    pub fn is_on(&self) -> bool {
        self.0.borrow().is_some()
    }

    pub fn set(&self, writer: Option<std::rc::Rc<std::cell::RefCell<AofWriter>>>) {
        *self.0.borrow_mut() = writer;
    }

    /// Whether `writer` is the one in the slot (its flusher stops once not).
    pub fn holds(&self, writer: &std::rc::Rc<std::cell::RefCell<AofWriter>>) -> bool {
        self.0
            .borrow()
            .as_ref()
            .is_some_and(|w| std::rc::Rc::ptr_eq(w, writer))
    }
}

impl From<Option<std::rc::Rc<std::cell::RefCell<AofWriter>>>> for AofSlot {
    fn from(writer: Option<std::rc::Rc<std::cell::RefCell<AofWriter>>>) -> Self {
        Self::new(writer)
    }
}

pub struct AofWriter {
    buffer: Vec<u8>,
    spare_buffer: Option<Vec<u8>>,
    /// Capacity of the chunks `take_flush_chunk` handed out, until written.
    inflight_bytes: usize,
    /// Bytes of its buffers: appends waiting to be written, a spare buffer,
    /// and chunks being written. Like Redis's AOF buffer they don't count
    /// toward maxmemory: counted in its server's
    /// [`crate::tiering::TieringStats::aof_buffer_bytes`] once attached to it
    /// ([`Self::count_buffers_in`]).
    counted_bytes: usize,
    account: Option<std::sync::Arc<crate::tiering::TieringStats>>,
    /// `buffer`'s capacity when last counted: appends recount only when it
    /// grew.
    counted_cap: usize,
    file: Option<std::rc::Rc<monoio::fs::File>>,
    path: PathBuf,
    offset: u64,
    current_db: usize,
    /// Chunks handed out by `take_flush_chunk` whose write hasn't finished.
    /// Chunks go to pre-assigned offsets from several tasks, so an fsync
    /// only covers everything up to `offset` once none is in flight.
    inflight: usize,
    /// Everything before this offset is on disk (see [`AofWriter::sync_durable`]).
    durable: u64,
    /// Bytes ever appended (monotonic, unlike `offset`, which a rewrite resets).
    appended_total: u64,
    progress: std::sync::Arc<AofProgress>,
    /// While AOF is being turned on at runtime: the file actually written
    /// (`path` doesn't exist yet). The initial rewrite renames a complete
    /// AOF into `path`, switches to it and removes this file.
    incr_path: Option<PathBuf>,
}

impl Drop for AofWriter {
    fn drop(&mut self) {
        if let Some(account) = &self.account {
            account
                .aof_buffer_bytes
                .fetch_sub(self.counted_bytes as i64, Ordering::Relaxed);
        }
    }
}

impl AofWriter {
    pub async fn open(path: PathBuf) -> std::io::Result<Self> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let file = monoio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .open(&path)
            .await?;
        let offset = file.metadata().await.map(|m| m.len()).unwrap_or(0);
        Ok(Self {
            buffer: Vec::with_capacity(65536),
            spare_buffer: None,
            inflight_bytes: 0,
            counted_bytes: 0,
            account: None,
            counted_cap: 0,
            file: Some(std::rc::Rc::new(file)),
            path,
            offset,
            current_db: 0,
            inflight: 0,
            durable: offset,
            appended_total: 0,
            progress: std::sync::Arc::new(AofProgress::default()),
            incr_path: None,
        })
    }

    /// A writer for AOF turned on at runtime: appends go to `incr` (created
    /// empty) until the initial rewrite puts a complete AOF at `target`, so
    /// a crash meanwhile never leaves a `target` lacking the dataset.
    pub async fn open_incremental(target: PathBuf, incr: PathBuf) -> std::io::Result<Self> {
        let _ = std::fs::remove_file(&incr);
        let mut w = Self::open(incr.clone()).await?;
        w.path = target;
        w.incr_path = Some(incr);
        Ok(w)
    }

    /// Whether the initial rewrite of AOF turned on at runtime is pending.
    pub fn is_incremental(&self) -> bool {
        self.incr_path.is_some()
    }

    fn drop_incremental_file(&mut self) {
        if let Some(incr) = self.incr_path.take() {
            let _ = std::fs::remove_file(incr);
        }
    }

    pub fn new_in_memory() -> Self {
        Self {
            buffer: Vec::with_capacity(65536),
            spare_buffer: None,
            inflight_bytes: 0,
            counted_bytes: 0,
            account: None,
            counted_cap: 0,
            file: None,
            path: PathBuf::new(),
            offset: 0,
            current_db: 0,
            inflight: 0,
            durable: 0,
            appended_total: 0,
            progress: std::sync::Arc::new(AofProgress::default()),
            incr_path: None,
        }
    }

    /// Publishes this writer's progress in `progress` (shared with the
    /// connections of its server). Call right after opening.
    pub fn set_progress(&mut self, progress: std::sync::Arc<AofProgress>) {
        use std::sync::atomic::Ordering::Relaxed;
        let base = progress
            .appended
            .load(Relaxed)
            .max(progress.written.load(Relaxed));
        self.appended_total = base + self.buffer.len() as u64;
        progress.written.store(base, Relaxed);
        progress.fsynced.fetch_max(base, Relaxed);
        progress.appended.store(self.appended_total, Relaxed);
        self.progress = progress;
    }

    /// Appended bytes already handed to the kernel: what an fsync started
    /// now makes durable.
    #[inline]
    pub fn written_total(&self) -> u64 {
        self.progress.written.load(Ordering::Acquire)
    }

    /// Records that an fsync made the first `upto` appended bytes durable.
    #[inline]
    pub fn mark_fsynced(&self, upto: u64) {
        self.progress.fsynced.fetch_max(upto, Ordering::Release);
    }

    /// With no chunk in flight, everything taken from the buffer is written.
    #[inline]
    fn mark_written_if_idle(&mut self) {
        if self.inflight == 0 {
            self.progress.written.store(
                self.appended_total - self.buffer.len() as u64,
                Ordering::Release,
            );
        }
    }

    #[inline]
    pub fn buffer(&self) -> &[u8] {
        &self.buffer
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn append(&mut self, data: &[u8]) {
        let db = crate::connection::CURRENT_DB.get();
        let before = self.buffer.len();
        if db != self.current_db {
            self.emit_select_db(db);
        }
        self.buffer.extend_from_slice(data);
        self.note_appended(before);
    }

    /// Appends `cmd` encoded as RESP (see [`encode_command`]) and returns
    /// where it starts in [`Self::buffer`], or `None` (appending nothing)
    /// if it has no encoding. Encoded in place: no temporary buffer per
    /// command, its regrowth or the copy out of it.
    #[inline]
    pub fn append_command(&mut self, cmd: &Command) -> Option<usize> {
        let db = crate::connection::CURRENT_DB.get();
        let (before, prev_db) = (self.buffer.len(), self.current_db);
        if db != self.current_db {
            self.emit_select_db(db);
        }
        let start = self.buffer.len();
        if let Command::Set {
            expire_in: None,
            keepttl: false,
            ..
        } = cmd
        {
            // The most common logged write: skip the generic encoder.
            encode_plain_set(cmd, &mut self.buffer);
        } else if !encode_command(cmd, &mut self.buffer) {
            self.buffer.truncate(before);
            self.current_db = prev_db;
            return None;
        }
        self.note_appended(before);
        Some(start)
    }

    #[inline]
    fn note_appended(&mut self, before: usize) {
        self.appended_total += (self.buffer.len() - before) as u64;
        if self.buffer.capacity() != self.counted_cap {
            self.note_buffers();
        }
        self.progress
            .appended
            .store(self.appended_total, Ordering::Release);
        if APPENDFSYNC_ALWAYS_ANY.load(Ordering::Relaxed) {
            AOF_APPENDS.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[cold]
    fn emit_select_db(&mut self, db: usize) {
        self.current_db = db;
        let db_str = db.to_string();
        self.buffer.extend_from_slice(
            format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n", db_str.len(), db_str).as_bytes(),
        );
    }

    /// Recounts this writer's buffers (see [`Self::counted_bytes`]).
    fn note_buffers(&mut self) {
        self.counted_cap = self.buffer.capacity();
        let now = self.counted_cap
            + self.spare_buffer.as_ref().map_or(0, Vec::capacity)
            + self.inflight_bytes;
        if now != self.counted_bytes {
            if let Some(account) = &self.account {
                account
                    .aof_buffer_bytes
                    .fetch_add(now as i64 - self.counted_bytes as i64, Ordering::Relaxed);
            }
            self.counted_bytes = now;
        }
    }

    /// Counts this writer's buffers in `stats` (its server's) from now on.
    pub fn count_buffers_in(&mut self, stats: std::sync::Arc<crate::tiering::TieringStats>) {
        use std::sync::atomic::Ordering::Relaxed;
        self.note_buffers();
        if let Some(old) = self.account.take() {
            old.aof_buffer_bytes
                .fetch_sub(self.counted_bytes as i64, Relaxed);
        }
        stats
            .aof_buffer_bytes
            .fetch_add(self.counted_bytes as i64, Relaxed);
        self.account = Some(stats);
    }

    #[inline]
    pub fn recycle_chunk(&mut self, mut chunk: Vec<u8>) {
        if chunk.capacity() <= 4 * 1024 * 1024 {
            chunk.clear();
            self.spare_buffer = Some(chunk);
        }
    }

    /// Reports that a chunk from `take_flush_chunk` (taken at `offset`)
    /// finished writing: `res` is the write's outcome and `chunk` its buffer
    /// back. A failed chunk is put back in front of the buffer (when no later
    /// chunk was taken since), so the next write retries it, as Redis keeps
    /// unwritten AOF data: dropped, nothing was left to retry and writes
    /// stayed refused (-MISCONF) even after the disk had room again.
    #[inline]
    pub fn chunk_written(&mut self, res: &std::io::Result<()>, chunk: Vec<u8>, offset: u64) {
        self.inflight = self.inflight.saturating_sub(1);
        self.inflight_bytes = self.inflight_bytes.saturating_sub(chunk.capacity());
        match res {
            Ok(()) => {
                self.recycle_chunk(chunk);
                self.mark_written_if_idle();
                self.progress.record_write(Ok(()));
            }
            Err(e) => {
                if offset + chunk.len() as u64 == self.offset {
                    let mut buf = chunk;
                    buf.extend_from_slice(&self.buffer);
                    self.buffer = buf;
                    self.offset = offset;
                }
                self.progress
                    .record_write(Err(e.raw_os_error().unwrap_or(libc::EIO)));
            }
        }
        self.note_buffers();
    }

    #[inline]
    pub fn take_flush_chunk(&mut self) -> Option<(std::rc::Rc<monoio::fs::File>, Vec<u8>, u64)> {
        if self.buffer.is_empty() {
            return None;
        }
        let file = self.file.clone()?;
        let next_buf = self
            .spare_buffer
            .take()
            .unwrap_or_else(|| Vec::with_capacity(65536));
        let chunk = std::mem::replace(&mut self.buffer, next_buf);
        let off = self.offset;
        self.offset += chunk.len() as u64;
        self.inflight += 1;
        self.inflight_bytes += chunk.capacity();
        self.note_buffers();
        Some((file, chunk, off))
    }

    #[inline]
    pub fn get_file(&self) -> Option<std::rc::Rc<monoio::fs::File>> {
        self.file.clone()
    }

    pub async fn flush(&mut self) -> std::io::Result<()> {
        if let Some((file, chunk, offset)) = self.take_flush_chunk() {
            let (res, buf) = file.write_all_at(chunk, offset).await;
            self.chunk_written(&res, buf, offset);
            res?;
        }
        Ok(())
    }

    pub async fn flush_rc(aof: &std::rc::Rc<std::cell::RefCell<Self>>) -> std::io::Result<()> {
        let chunk_and_off = aof.borrow_mut().take_flush_chunk();
        if let Some((file, chunk, offset)) = chunk_and_off {
            let (res, buf) = file.write_all_at(chunk, offset).await;
            aof.borrow_mut().chunk_written(&res, buf, offset);
            res?;
        }
        Ok(())
    }

    /// Makes everything appended so far durable: writes the pending buffer,
    /// waits for chunks other tasks are still writing, then fsyncs. Group
    /// commit: a caller whose data an fsync already covered returns without
    /// another one.
    pub async fn sync_durable(aof: &std::rc::Rc<std::cell::RefCell<Self>>) -> std::io::Result<()> {
        let (chunk, target, logical) = {
            let mut w = aof.borrow_mut();
            let c = w.take_flush_chunk();
            (c, w.offset, w.appended_total)
        };
        if let Some((file, chunk, offset)) = chunk {
            let (res, buf) = file.write_all_at(chunk, offset).await;
            aof.borrow_mut().chunk_written(&res, buf, offset);
            res?;
        }
        loop {
            let (durable, inflight) = {
                let w = aof.borrow();
                (w.durable, w.inflight)
            };
            if durable >= target {
                aof.borrow().mark_fsynced(logical);
                return Ok(());
            }
            if inflight == 0 {
                break;
            }
            monoio::time::sleep(std::time::Duration::from_micros(20)).await;
        }
        if should_skip_fsync_for_rewrite() {
            return Ok(());
        }
        let file = aof.borrow().get_file();
        if let Some(file) = &file {
            let t0 = std::time::Instant::now();
            file.sync_data().await?;
            record_aof_fsync_us(t0.elapsed().as_micros() as u64);
        }
        let swapped = {
            let w = aof.borrow();
            match (&file, &w.file) {
                (Some(a), Some(b)) => !std::rc::Rc::ptr_eq(a, b),
                _ => false,
            }
        };
        if swapped {
            // A rewrite swapped in a new file meanwhile, which may not be
            // synced to the end yet (the rewrite leaves its last bytes to
            // the next fsync): sync that one.
            return Box::pin(Self::sync_durable(aof)).await;
        }
        let mut w = aof.borrow_mut();
        w.durable = w.durable.max(target);
        w.mark_fsynced(logical);
        Ok(())
    }

    /// Whether `file` is still the file this writer writes to (no rewrite
    /// swapped another in).
    pub fn is_current_file(&self, file: &std::rc::Rc<monoio::fs::File>) -> bool {
        self.file
            .as_ref()
            .is_some_and(|f| std::rc::Rc::ptr_eq(f, file))
    }

    /// Hands everything appended so far to the kernel (no fsync): writes the
    /// pending buffer and waits for chunks other tasks are still writing.
    /// Group commit: returns at once if another write already covered it.
    ///
    /// Under `appendfsync everysec`/`no`, replies to a write batch wait for
    /// this, as Redis writes the AOF before replying: a crash of the process
    /// alone then loses no acknowledged write (only an OS crash can lose up
    /// to the last second). Buffered for the 5 ms flusher, acknowledged
    /// writes were lost on kill -9, and each shard's file was cut at a
    /// different point.
    pub async fn write_through(aof: &std::rc::Rc<std::cell::RefCell<Self>>) -> std::io::Result<()> {
        let (target, progress) = {
            let w = aof.borrow();
            (w.appended_total, w.progress.clone())
        };
        // Usual case: nothing in flight, so write the buffer right here with
        // a plain pwrite (a few KB into the page cache, like Redis's write;
        // an io_uring write per batch, waited for, halved write throughput).
        if aof.borrow_mut().write_pending_sync()? {
            return Ok(());
        }
        loop {
            if progress.written.load(Ordering::Acquire) >= target {
                return Ok(());
            }
            let chunk = aof.borrow_mut().take_flush_chunk();
            match chunk {
                Some((file, chunk, offset)) => {
                    let (res, buf) = file.write_all_at(chunk, offset).await;
                    aof.borrow_mut().chunk_written(&res, buf, offset);
                    res?;
                }
                None if aof.borrow().inflight == 0 => {
                    // Nothing pending and nothing in flight (e.g. the file
                    // was swapped by a rewrite): all is written.
                    aof.borrow_mut().mark_written_if_idle();
                    return Ok(());
                }
                None => monoio::time::sleep(std::time::Duration::from_micros(20)).await,
            }
        }
    }

    /// Whether appended bytes are waiting in the buffer.
    #[inline]
    pub fn has_pending(&self) -> bool {
        !self.buffer.is_empty()
    }

    /// Writes the pending buffer with a blocking pwrite, if no chunk is in
    /// flight (else returns false and writes nothing: the in-flight chunk,
    /// at an earlier offset, must land first for `written` to advance).
    pub fn write_pending_sync(&mut self) -> std::io::Result<bool> {
        if self.inflight > 0 {
            return Ok(false);
        }
        if !self.buffer.is_empty()
            && let Some(file) = &self.file
        {
            use std::os::fd::{AsRawFd, FromRawFd};
            use std::os::unix::fs::FileExt;
            // SAFETY: borrows the writer's open fd for one call; ManuallyDrop
            // keeps the std File from closing it.
            let f = std::mem::ManuallyDrop::new(unsafe {
                std::fs::File::from_raw_fd(file.as_raw_fd())
            });
            // On failure (e.g. ENOSPC part way) the buffer and offset stay,
            // so the next attempt rewrites the same range.
            if let Err(e) = f.write_all_at(&self.buffer, self.offset) {
                self.progress
                    .record_write(Err(e.raw_os_error().unwrap_or(libc::EIO)));
                return Err(e);
            }
            self.offset += self.buffer.len() as u64;
            self.buffer.clear();
            self.progress.record_write(Ok(()));
        }
        self.mark_written_if_idle();
        Ok(true)
    }

    pub async fn sync(&mut self) -> std::io::Result<()> {
        self.flush().await?;
        if !should_skip_fsync_for_rewrite()
            && let Some(file) = &self.file
        {
            let t0 = std::time::Instant::now();
            file.sync_data().await?;
            record_aof_fsync_us(t0.elapsed().as_micros() as u64);
        }
        Ok(())
    }

    /// Where an incremental rewrite starts: what is appended from now on
    /// is the new AOF's tail ([`rewrite_shard_aof_live`]).
    fn rewrite_mark(&self) -> RewriteMark {
        RewriteMark {
            file_pos: self.offset + self.buffer.len() as u64,
            logical: self.appended_total,
            db: self.current_db,
        }
    }

    /// Points the writer at the new AOF `rewrite_shard_aof_live` just
    /// renamed into place, `new_size` bytes long, holding everything
    /// appended so far (its tail ends in the DB this writer last selected,
    /// so that is kept). Synchronous, with nothing pending or in flight.
    ///
    /// `std_file` is the new file, opened for writing beforehand. Its first
    /// `durable` bytes are synced; if that is all of it, everything
    /// appended so far is durable, otherwise the next fsync makes it so.
    fn swap_after_live_rewrite(
        &mut self,
        std_file: std::fs::File,
        new_size: u64,
        durable: u64,
    ) -> std::io::Result<()> {
        debug_assert!(self.buffer.is_empty() && self.inflight == 0);
        let new = std::rc::Rc::new(monoio::fs::File::from_std(std_file)?);
        let old = self.file.replace(new);
        self.offset = new_size;
        self.durable = durable;
        self.progress
            .written
            .store(self.appended_total, Ordering::Release);
        if durable >= new_size {
            self.mark_fsynced(self.appended_total);
        }
        self.drop_incremental_file();
        retire_replaced_file(old);
        Ok(())
    }

    /// Points the writer at the freshly rewritten AOF at `self.path`.
    ///
    /// Must run synchronously right after the rewrite, with no `.await` in
    /// between, so no command can run in the gap: anything appended before is
    /// part of the rewritten snapshot (the pending buffer is dropped rather
    /// than appended twice) and anything appended after goes to the new file.
    /// A flush already in flight still targets the old, replaced file, which
    /// is harmless because its commands are in the snapshot too.
    pub fn swap_after_rewrite(&mut self) -> std::io::Result<u64> {
        if self.path.as_os_str().is_empty() {
            return Ok(0);
        }
        // The rewrite just renamed the new file into place.
        let std_file = std::fs::OpenOptions::new().write(true).open(&self.path)?;
        let new_size = std_file.metadata()?.len();
        let new = std::rc::Rc::new(monoio::fs::File::from_std(std_file)?);
        let old = self.file.replace(new);
        self.offset = new_size;
        // The rewrite fsynced the new file before renaming it in.
        self.durable = new_size;
        self.buffer.clear();
        // What was pending is in the rewritten file.
        self.progress
            .written
            .store(self.appended_total, Ordering::Release);
        self.mark_fsynced(self.appended_total);
        self.drop_incremental_file();
        retire_replaced_file(old);
        self.current_db = 0;
        Ok(new_size)
    }
}

/// Hands an AOF file a rewrite just replaced to the `aof-close` thread.
///
/// The old file is unlinked by the rename, so whoever closes it last frees
/// its blocks and page cache: ~80 ms per 400 MB, which stalled the shard
/// (io_uring runs the final close on the submitting thread). The thread
/// truncates the file first, so no close of it is slow any more; it is
/// what Redis's background close job does.
fn retire_replaced_file(old: Option<std::rc::Rc<monoio::fs::File>>) {
    use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
    static CLOSER: std::sync::OnceLock<Option<flume::Sender<OwnedFd>>> = std::sync::OnceLock::new();
    let Some(old) = old else { return };
    // SAFETY: `old` keeps the descriptor open for this borrow.
    let borrowed = unsafe { BorrowedFd::borrow_raw(old.as_raw_fd()) };
    let Ok(fd) = borrowed.try_clone_to_owned() else {
        return;
    };
    let closer = CLOSER.get_or_init(|| {
        let (tx, rx) = flume::unbounded::<OwnedFd>();
        std::thread::Builder::new()
            .name("aof-close".into())
            .spawn(move || {
                for fd in &rx {
                    release_unlinked(std::fs::File::from(fd));
                }
            })
            .ok()
            .map(|_| tx)
    });
    match closer {
        Some(tx) => {
            if let Err(e) = tx.send(fd) {
                release_unlinked(std::fs::File::from(e.into_inner()));
            }
        }
        None => release_unlinked(std::fs::File::from(fd)),
    }
}

/// Truncates `file` if no path names it any more (frees its blocks and
/// cached pages), then closes it. A file still linked is only closed.
fn release_unlinked(file: std::fs::File) {
    use std::os::unix::fs::MetadataExt;
    if file.metadata().is_ok_and(|m| m.nlink() == 0) {
        let _ = file.set_len(0);
    }
}

/// Rewrites shard `shard_id`'s AOF from `db` and, if `aof` is the live
/// writer, switches it to the new file in the same synchronous step.
pub fn rewrite_and_swap_shard_aof(
    db: &mut ShardDb,
    dir: &Path,
    shard_id: usize,
    aof: Option<&std::rc::Rc<std::cell::RefCell<AofWriter>>>,
) -> std::io::Result<usize> {
    let _rewrite_guard = RewriteInProgressGuard::enter();
    let (count, path) = rewrite_shard_aof(db, dir, shard_id)?;
    if let Some(aof) = aof {
        let mut w = aof.borrow_mut();
        if !w.path.as_os_str().is_empty() {
            w.path = path;
        }
        w.swap_after_rewrite()?;
    }
    Ok(count)
}

/// Where an incremental rewrite started in the live AOF (see
/// [`AofWriter::rewrite_mark`]).
#[derive(Clone, Copy)]
struct RewriteMark {
    /// Offset in the old file of the first byte appended after the start.
    file_pos: u64,
    /// `appended_total` at the start.
    logical: u64,
    /// The DB the old file's tail starts in.
    db: usize,
}

enum LiveRewriteError {
    Io(std::io::Error),
    /// The image could not stay point-in-time (see
    /// [`crate::shard::poison_aof_image`]): rewrite in one blocking pass.
    Fallback(String),
}

impl From<std::io::Error> for LiveRewriteError {
    fn from(e: std::io::Error) -> Self {
        LiveRewriteError::Io(e)
    }
}

/// Live rewrites that fell back to a blocking pass.
pub static LIVE_REWRITE_FALLBACKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Bytes of the old AOF's tail copied per step while catching up.
const TAIL_COPY_BYTES: u64 = 4 << 20;
/// Tail left for the final, synchronous copy.
const TAIL_SYNC_BYTES: u64 = 1 << 20;

/// Rewrites shard `shard_id`'s AOF without blocking it: an RDB image of
/// the shard as of the start ([`crate::shard::AofImage`]) is built a few
/// segments at a time between commands and written by another thread;
/// then what the live AOF received since the start is copied after it,
/// the last bit (and the switch to the new file) in one synchronous step.
/// A shard used to stop for the whole rewrite (~0.75 s per GB). Falls back
/// to that blocking pass if the image cannot stay point-in-time.
///
/// `fsync_always`: the server runs `appendfsync always`, so the switch to
/// the new file syncs everything (and the rename) before any write after it.
pub async fn rewrite_shard_aof_live(
    db: &std::rc::Rc<std::cell::RefCell<ShardDb>>,
    dir: &Path,
    shard_id: usize,
    aof: Option<&std::rc::Rc<std::cell::RefCell<AofWriter>>>,
    fsync_always: bool,
) -> std::io::Result<usize> {
    let _rewrite_guard = RewriteInProgressGuard::enter();
    let tmp_path = rewrite_tmp_path(dir, shard_id);
    let res = rewrite_live_inner(db, &tmp_path, dir, shard_id, aof, fsync_always).await;
    if res.is_err() {
        crate::shard::take_aof_image();
        let _ = std::fs::remove_file(&tmp_path);
    }
    match res {
        Ok(n) => Ok(n),
        Err(LiveRewriteError::Io(e)) => Err(e),
        Err(LiveRewriteError::Fallback(why)) => {
            LIVE_REWRITE_FALLBACKS.fetch_add(1, Ordering::Relaxed);
            crate::log_warning!(
                "[Shard {}] AOF rewrite: {}; rewriting in one blocking pass",
                shard_id,
                why
            );
            rewrite_and_swap_shard_aof(&mut db.borrow_mut(), dir, shard_id, aof)
        }
    }
}

fn rewrite_tmp_path(dir: &Path, shard_id: usize) -> PathBuf {
    static TMP_LIVE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let tmp_id = TMP_LIVE_COUNTER.fetch_add(1, Ordering::Relaxed);
    shard_aof_tmp_dir(dir).join(format!(
        "appendonly-{}.aof.tmp.{}_live{}",
        shard_id,
        std::process::id(),
        tmp_id
    ))
}

/// Shard `shard_id`'s AOF in the server's `dir`: the file the multi-part
/// manifest lists for it (see [`crate::aof_manifest::layout_for`]), or the
/// flat `dir/appendonly-<i>.aof`. A shard a layout lists no file for gets
/// a path that doesn't exist (it has no data).
pub fn shard_aof_path(dir: &Path, shard_id: usize) -> PathBuf {
    match crate::aof_manifest::layout_for(dir) {
        Some(layout) => layout
            .shard_path(shard_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| layout.dir.join(format!("appendonly-{shard_id}.aof.none"))),
        None => dir.join(format!("appendonly-{}.aof", shard_id)),
    }
}

/// The file AOF turned on at runtime appends to until its initial rewrite
/// (see [`AofWriter::open_incremental`]).
pub fn shard_aof_incr_path(dir: &Path, shard_id: usize) -> PathBuf {
    shard_aof_tmp_dir(dir).join(format!("appendonly-{}.aof.incr", shard_id))
}

/// Removes shard `shard_id`'s AOF (stale: AOF is being turned on at
/// runtime), so it isn't loaded if the server stops before the initial
/// rewrite puts a complete one in its place.
pub fn drop_shard_aof(dir: &Path, shard_id: usize) -> std::io::Result<()> {
    // A flat file goes either way: with a layout, it is a stale one that
    // would block the next startup's move into the layout.
    match std::fs::remove_file(dir.join(format!("appendonly-{}.aof", shard_id))) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    match crate::aof_manifest::layout_for(dir) {
        Some(layout) => layout.drop_shard(shard_id),
        None => Ok(()),
    }
}

/// Where shard AOF rewrites write their temp files: next to the files
/// they replace (renames don't cross directories).
fn shard_aof_tmp_dir(dir: &Path) -> PathBuf {
    match crate::aof_manifest::layout_for(dir) {
        Some(layout) => layout.dir,
        None => dir.to_path_buf(),
    }
}

/// Puts `tmp`, a complete rewrite of shard `shard_id`'s AOF, in place and
/// returns its path: renamed over the flat `dir/appendonly-<i>.aof`, or in
/// a multi-part layout given the next seq's name and listed in the
/// manifest (persisted before the old file is deleted). The caller syncs
/// the directory.
fn install_shard_aof(dir: &Path, shard_id: usize, tmp: &Path) -> std::io::Result<PathBuf> {
    match crate::aof_manifest::layout_for(dir) {
        Some(layout) => layout.replace_shard_file(shard_id, tmp),
        None => {
            let target = dir.join(format!("appendonly-{}.aof", shard_id));
            std::fs::rename(tmp, &target)?;
            Ok(target)
        }
    }
}

async fn rewrite_live_inner(
    db: &std::rc::Rc<std::cell::RefCell<ShardDb>>,
    tmp_path: &Path,
    dir: &Path,
    shard_id: usize,
    aof: Option<&std::rc::Rc<std::cell::RefCell<AofWriter>>>,
    fsync_always: bool,
) -> Result<usize, LiveRewriteError> {
    // Start: the image and the AOF mark in one synchronous step, so the
    // image is the state right before the first byte of the tail.
    let (keys, mark) = {
        let d = db.borrow();
        let image =
            crate::shard::AofImage::start(&d).map_err(|e| std::io::Error::other(e.to_string()))?;
        crate::shard::install_aof_image(image);
        let keys: usize = d.keyspace_stats_by_db().iter().map(|&(_, k, _, _)| k).sum();
        (keys, aof.map(|w| w.borrow().rewrite_mark()))
    };
    let (tx, done_rx) = spawn_image_writer(tmp_path.to_path_buf())?;
    let gone = || std::io::Error::other("AOF rewrite writer thread failed");
    let state = crate::snapshot::aof_rewrite_state(crate::connection::node_port(db.borrow().port));
    let canceled = || state.canceled();
    let streamed: Result<(), LiveRewriteError> = async {
        loop {
            if canceled() {
                return Err(LiveRewriteError::Io(std::io::Error::other(
                    "stopped: AOF was turned off",
                )));
            }
            let step = crate::shard::with_aof_image(|img| {
                img.step(&db.borrow(), crate::shard::RDB_SAVE_STEP, IMAGE_FLUSH_BYTES)
            })
            .expect("the AOF image stays installed during its rewrite");
            let (piece, done) = step.map_err(LiveRewriteError::Fallback)?;
            if let Some(piece) = piece {
                tx.send_async(piece).await.map_err(|_| gone())?;
            }
            rewrite_key_save_delay_unless(canceled).await;
            if done {
                return Ok(());
            }
            crate::mailbox::yield_now().await;
        }
    }
    .await;
    if let Err(e) = streamed {
        // Let the writer thread finish with the temp file before the
        // caller removes it: removed first, the thread recreated it.
        drop(tx);
        let _ = done_rx.recv_async().await;
        return Err(e);
    }
    let image = crate::shard::take_aof_image().expect("installed above");
    let rest = image.finish().map_err(LiveRewriteError::Fallback)?;
    tx.send_async(rest).await.map_err(|_| gone())?;
    drop(tx);
    let file = done_rx.recv_async().await.map_err(|_| gone())??;
    match (aof, mark) {
        (Some(aof), Some(mark)) => {
            catch_up_and_swap(aof, file, mark, tmp_path, dir, shard_id, fsync_always).await?;
        }
        _ => {
            drop(file);
            let path = install_shard_aof(dir, shard_id, tmp_path)?;
            let _ = sync_parent_dir(&path);
        }
    }
    Ok(keys)
}

/// `rdb-key-save-delay` (a test knob, in microseconds) for one step of a
/// live AOF rewrite, an RDB save (`SAVE`/`BGSAVE`) or a streamed replica
/// full sync, also the last one, so even a tiny dataset's save can be caught
/// running. Slept in short slices,
/// ending early once the knob is lowered, so a test can let a slowed save
/// finish.
pub(crate) async fn rewrite_key_save_delay() {
    rewrite_key_save_delay_unless(|| false).await;
}

/// [`rewrite_key_save_delay`], ending at once when `stop()` turns true.
pub(crate) async fn rewrite_key_save_delay_unless(stop: impl Fn() -> bool) {
    let delay = || crate::connection::RDB_KEY_SAVE_DELAY.load(Ordering::Relaxed);
    let start = std::time::Instant::now();
    loop {
        let want = std::time::Duration::from_micros(delay());
        let elapsed = start.elapsed();
        if elapsed >= want || stop() {
            return;
        }
        monoio::time::sleep((want - elapsed).min(std::time::Duration::from_millis(10))).await;
    }
}

/// Writes an image's pieces (as they come) to `tmp`, then its CRC64, and
/// fsyncs: the CRC and the disk writes stay off the shard thread. Hands the
/// file back once the sender is dropped.
fn spawn_image_writer(
    tmp: std::path::PathBuf,
) -> std::io::Result<(
    flume::Sender<Vec<u8>>,
    flume::Receiver<std::io::Result<std::fs::File>>,
)> {
    let (tx, rx) = flume::bounded::<Vec<u8>>(2);
    let (done_tx, done_rx) = flume::bounded(1);
    std::thread::Builder::new()
        .name("aof-rewrite".into())
        .spawn(move || {
            let res = (|| {
                let mut w = ImageFileWriter::create(&tmp)?;
                for piece in &rx {
                    w.write(&piece)?;
                }
                w.finish()
            })();
            let _ = done_tx.send(res);
        })?;
    Ok((tx, done_rx))
}

/// The live AOF, opened for reading through the writer's own descriptor
/// (it is write-only), so even a file unlinked or replaced under it reads
/// what the writer wrote. Falls back to the path.
fn open_for_reading(
    aof: &std::rc::Rc<std::cell::RefCell<AofWriter>>,
    path: &Path,
) -> std::io::Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    if let Some(file) = aof.borrow().get_file()
        && let Ok(f) = std::fs::File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))
    {
        return Ok(f);
    }
    std::fs::File::open(path)
}

/// `file.sync_data()` on another thread, awaited: an fsync of a large
/// file without blocking the shard.
async fn sync_data_off_thread(file: &std::fs::File) -> std::io::Result<()> {
    let dup = file.try_clone()?;
    let (tx, rx) = flume::bounded(1);
    std::thread::Builder::new()
        .name("aof-sync".into())
        .spawn(move || {
            let _ = tx.send(dup.sync_data());
        })?;
    rx.recv_async()
        .await
        .map_err(|_| std::io::Error::other("AOF sync thread failed"))?
}

/// Syncs `path`'s directory (making a rename durable) on another thread,
/// not waited for.
fn sync_parent_dir_off_thread(path: &Path) {
    let owned = path.to_path_buf();
    let spawned = std::thread::Builder::new()
        .name("aof-dirsync".into())
        .spawn(move || {
            if let Err(e) = sync_parent_dir(&owned) {
                crate::log_warning!("AOF rewrite: syncing the directory of {:?}: {}", owned, e);
            }
        });
    if spawned.is_err() {
        // No thread: sync here rather than not at all.
        let _ = sync_parent_dir(path);
    }
}

/// A rewrite's final switch this long is logged (see [`SwitchTimer`]).
const SLOW_SWITCH: std::time::Duration = std::time::Duration::from_millis(10);

/// Times the steps of a rewrite's final switch, which runs on the shard
/// thread with no command in between: logs them if it took long.
struct SwitchTimer {
    start: std::time::Instant,
    last: std::time::Instant,
    laps: Vec<(&'static str, std::time::Duration)>,
}

impl SwitchTimer {
    fn start() -> Self {
        let now = std::time::Instant::now();
        SwitchTimer {
            start: now,
            last: now,
            laps: Vec::new(),
        }
    }

    fn lap(&mut self, what: &'static str) {
        let now = std::time::Instant::now();
        self.laps.push((what, now - self.last));
        self.last = now;
    }

    /// The warning to log, if the switch took `SLOW_SWITCH` or more.
    fn summary(&self) -> Option<String> {
        let total = self.last - self.start;
        if total < SLOW_SWITCH {
            return None;
        }
        let steps: Vec<String> = self
            .laps
            .iter()
            .map(|(what, d)| format!("{what} {:.1} ms", d.as_secs_f64() * 1e3))
            .collect();
        Some(format!(
            "AOF rewrite switch blocked the shard for {:.1} ms ({})",
            total.as_secs_f64() * 1e3,
            steps.join(", ")
        ))
    }

    fn report(&self) {
        if let Some(msg) = self.summary() {
            crate::log_warning!("{}", msg);
        }
    }
}

/// Appends to `file` (the new AOF, holding the image) what the live AOF
/// received since `mark`, then renames it into place and switches the
/// writer to it. All but the last `TAIL_SYNC_BYTES` are copied between
/// commands; the rest, with the rename and the switch, in one synchronous
/// step after the writer's pending bytes are written, so no write is lost
/// or doubled.
async fn catch_up_and_swap(
    aof: &std::rc::Rc<std::cell::RefCell<AofWriter>>,
    file: std::fs::File,
    mark: RewriteMark,
    tmp_path: &Path,
    dir: &Path,
    shard_id: usize,
    fsync_always: bool,
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let current = aof.borrow().path.clone();
    let old = open_for_reading(aof, &current)?;
    let mut out_pos = file.metadata()?.len();
    if mark.db != 0 {
        let db = mark.db.to_string();
        let select = format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n", db.len(), db);
        file.write_all_at(select.as_bytes(), out_pos)?;
        out_pos += select.len() as u64;
    }
    // Where the copied tail starts in the new file: old-file position
    // `mark.file_pos + n` (appended byte `mark.logical + n`) lands at
    // `out_base + n`.
    let out_base = out_pos;
    // How much of the new file an fsync made durable before the switch.
    let mut presynced: Option<u64> = None;
    let mut presync_rounds = 0;
    let mut copied = mark.file_pos;
    let mut chunk = vec![0u8; TAIL_COPY_BYTES as usize];
    let mut copy =
        |from: u64, to: u64, copied: &mut u64, out_pos: &mut u64| -> std::io::Result<()> {
            let mut at = from;
            while at < to {
                let n = (to - at).min(TAIL_COPY_BYTES) as usize;
                old.read_exact_at(&mut chunk[..n], at)?;
                file.write_all_at(&chunk[..n], *out_pos)?;
                at += n as u64;
                *out_pos += n as u64;
            }
            *copied = to;
            Ok(())
        };
    // Catch up between commands while the tail keeps growing.
    loop {
        let (written_end, appended_end) = {
            let w = aof.borrow();
            let written = w.progress.written.load(Ordering::Acquire);
            (
                mark.file_pos + written.saturating_sub(mark.logical),
                mark.file_pos + w.appended_total.saturating_sub(mark.logical),
            )
        };
        if appended_end.saturating_sub(copied) <= TAIL_SYNC_BYTES {
            // Sync what the new file has so far off this thread, so the
            // switch below (no command runs meanwhile) need not: its fsync
            // blocked the shard for 5-12 ms in the cluster soak. Again if
            // an fsync of the old file meanwhile reported bytes durable
            // that this one didn't cover (the switch would have to sync
            // them); a few rounds at most. Then catch up again with what
            // came in meanwhile.
            let reported = aof.borrow().progress.fsynced.load(Ordering::Acquire);
            let uncovered = match presynced {
                None => true,
                Some(p) => reported > mark.logical + (p - out_base),
            };
            if uncovered && presync_rounds < 3 {
                presync_rounds += 1;
                // What the writer has written so far first, or the sync
                // covers none of the tail.
                if written_end > copied {
                    copy(copied, written_end, &mut copied, &mut out_pos)?;
                }
                let upto = out_pos;
                sync_data_off_thread(&file).await?;
                presynced = Some(upto);
                continue;
            }
            break;
        }
        if written_end > copied {
            let to = written_end.min(copied + TAIL_COPY_BYTES);
            copy(copied, to, &mut copied, &mut out_pos)?;
            crate::mailbox::yield_now().await;
        } else {
            monoio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
    // The writer's handle on the new file, opened now rather than in the
    // switch (the open follows the file through the rename).
    let writer_file = std::fs::OpenOptions::new().write(true).open(tmp_path)?;
    let presynced = presynced.unwrap_or(out_base);
    // The last bit and the switch, with no command in between.
    loop {
        {
            let mut w = aof.borrow_mut();
            if w.inflight == 0 {
                let mut t = SwitchTimer::start();
                w.write_pending_sync()?;
                t.lap("write pending");
                let end = w.offset;
                copy(copied, end, &mut copied, &mut out_pos)?;
                t.lap("copy tail");
                // The bytes not synced yet came in during the presync.
                // Under `appendfsync always` they must be durable before
                // the switch, and so must any an fsync of the old file
                // already reported durable (WAITAOF): then sync them here.
                // Otherwise the next fsync of the new file does, as for
                // any write under everysec.
                let covered = mark.logical + (presynced - out_base);
                let reported = w.progress.fsynced.load(Ordering::Acquire);
                let durable = if fsync_always || reported > covered {
                    file.sync_data()?;
                    out_pos
                } else {
                    presynced
                };
                t.lap("fsync new file");
                let target_path = install_shard_aof(dir, shard_id, tmp_path)?;
                t.lap("rename");
                // Likewise the rename: synced here under `always`, else on
                // another thread right away.
                if fsync_always {
                    let _ = sync_parent_dir(&target_path);
                } else {
                    sync_parent_dir_off_thread(&target_path);
                }
                w.path = target_path;
                t.lap("fsync dir");
                let res = w.swap_after_live_rewrite(writer_file, out_pos, durable);
                t.lap("switch writer");
                drop(old);
                t.lap("close old file");
                t.report();
                return res;
            }
        }
        monoio::time::sleep(std::time::Duration::from_micros(20)).await;
    }
}

static UNPROPAGATED_CHANGES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Called when a command changed data but `command_to_resp` cannot encode
/// it, so the change reaches neither the AOF nor the replicas. Counts it
/// (INFO persistence `unpropagated_changes`) and logs a warning the first
/// time each command does it.
pub fn note_unpropagated(cmd: &Command) {
    static WARNED: std::sync::OnceLock<
        parking_lot::Mutex<std::collections::HashSet<&'static str>>,
    > = std::sync::OnceLock::new();
    UNPROPAGATED_CHANGES.fetch_add(1, Ordering::Relaxed);
    let name = crate::connection::get_cmd_name(cmd);
    if WARNED.get_or_init(Default::default).lock().insert(name) {
        crate::log_warning!(
            "{} changed data but cannot be propagated to replicas/AOF: replicas and the AOF will miss this change",
            name
        );
    }
}

/// Changes that could not be propagated to replicas or the AOF.
pub fn unpropagated_changes() -> u64 {
    UNPROPAGATED_CHANGES.load(Ordering::Relaxed)
}

/// Total size of the per-shard `appendonly-{i}.aof` files in `dir` (what
/// the kernel has; the writer's unflushed buffer is at most ~1 s of
/// writes). Drives `auto-aof-rewrite-*` and INFO `aof_current_size`.
pub fn aof_files_size(dir: &Path, num_shards: usize) -> u64 {
    (0..num_shards)
        .filter_map(|i| std::fs::metadata(shard_aof_path(dir, i)).ok())
        .map(|m| m.len())
        .sum()
}

/// Redis default `auto-aof-rewrite-percentage`.
pub const DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE: u64 = 100;
/// Redis default `auto-aof-rewrite-min-size` (64mb).
pub const DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE: u64 = 64 * 1024 * 1024;

/// Live `auto-aof-rewrite-percentage` / `auto-aof-rewrite-min-size` of
/// the server on one port.
pub struct AutoRewriteConfig {
    pub percentage: std::sync::atomic::AtomicU64,
    pub min_size: std::sync::atomic::AtomicU64,
}

type AutoRewriteByPort = std::collections::HashMap<u16, std::sync::Arc<AutoRewriteConfig>>;
static AUTO_REWRITE: parking_lot::Mutex<Option<AutoRewriteByPort>> = parking_lot::Mutex::new(None);

pub fn auto_rewrite_config(port: u16) -> std::sync::Arc<AutoRewriteConfig> {
    AUTO_REWRITE
        .lock()
        .get_or_insert_with(Default::default)
        .entry(port)
        .or_insert_with(|| {
            std::sync::Arc::new(AutoRewriteConfig {
                percentage: std::sync::atomic::AtomicU64::new(DEFAULT_AUTO_AOF_REWRITE_PERCENTAGE),
                min_size: std::sync::atomic::AtomicU64::new(DEFAULT_AUTO_AOF_REWRITE_MIN_SIZE),
            })
        })
        .clone()
}

/// Redis `serverCron` rule for an automatic AOF rewrite: the AOF is larger
/// than `min_size` and has grown by at least `percentage` percent over its
/// size after the last rewrite (`base`, 1 if unknown). `percentage == 0`
/// disables it. Returns the growth in percent when a rewrite is due.
pub fn auto_rewrite_due(percentage: u64, min_size: u64, current: u64, base: u64) -> Option<u64> {
    if percentage == 0 || current <= min_size {
        return None;
    }
    let growth = (u128::from(current) * 100 / u128::from(base.max(1))).saturating_sub(100);
    let growth = u64::try_from(growth).unwrap_or(u64::MAX);
    (growth >= percentage).then_some(growth)
}

mod encode;
use encode::encode_plain_set;
pub(crate) use encode::resp_argv;
pub use encode::{command_to_resp, encode_command};

static AOF_LOAD_TRUNCATED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// `aof-load-truncated`: when true (Redis default), an AOF whose last command
/// is incomplete is truncated to the last complete command and loaded.
pub fn set_aof_load_truncated(v: bool) {
    AOF_LOAD_TRUNCATED.store(v, Ordering::Relaxed);
}

pub fn aof_load_truncated() -> bool {
    AOF_LOAD_TRUNCATED.load(Ordering::Relaxed)
}

/// Parses an `appendfsync` value into "fsync every second?" (`always`
/// fsyncs every second too, on top of its per-write fsyncs; see
/// [`appendfsync_is_always`]).
pub fn parse_appendfsync(v: &str) -> Result<bool, String> {
    match v.to_ascii_lowercase().as_str() {
        "everysec" | "always" => Ok(true),
        "no" => Ok(false),
        other => Err(format!(
            "invalid appendfsync '{}' (expected always, everysec or no)",
            other
        )),
    }
}

type FsyncFlags = std::collections::HashMap<u16, std::sync::Arc<std::sync::atomic::AtomicBool>>;
static FSYNC_EVERY_SEC: parking_lot::Mutex<Option<FsyncFlags>> = parking_lot::Mutex::new(None);
static FSYNC_ALWAYS: parking_lot::Mutex<Option<FsyncFlags>> = parking_lot::Mutex::new(None);

/// Whether any server in the process runs `appendfsync always`: only then
/// do AOF appends bump [`AOF_APPENDS`] (one shared counter would otherwise
/// cost every write a contended cache line).
pub static APPENDFSYNC_ALWAYS_ANY: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
/// AOF appends while [`APPENDFSYNC_ALWAYS_ANY`] is set. A connection that
/// sees it move during a batch fsyncs the AOFs before replying.
pub static AOF_APPENDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Live `appendfsync` policy for the server on `port` (true = everysec). The
/// AOF flusher reads it on every tick, so `CONFIG SET appendfsync` applies
/// without a restart. Defaults to everysec.
pub fn fsync_every_sec_flag(port: u16) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    let mut map = FSYNC_EVERY_SEC.lock();
    map.get_or_insert_with(Default::default)
        .entry(port)
        .or_insert_with(|| std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)))
        .clone()
}

/// `appendfsync always` for the server on `port`.
pub fn fsync_always_flag(port: u16) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    let mut map = FSYNC_ALWAYS.lock();
    map.get_or_insert_with(Default::default)
        .entry(port)
        .or_insert_with(|| std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)))
        .clone()
}

pub fn set_fsync_every_sec(port: u16, every_sec: bool) {
    fsync_every_sec_flag(port).store(every_sec, Ordering::Relaxed);
}

/// Sets the full `appendfsync` policy from its config value.
static AOF_ENABLING: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashSet<u16>>> =
    std::sync::LazyLock::new(Default::default);

static AOF_ON: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashSet<u16>>> =
    std::sync::LazyLock::new(Default::default);

/// Records whether the server on `port` has AOF on (at startup, and when
/// `CONFIG SET appendonly` changes it), for CONFIG REWRITE.
pub fn set_aof_on(port: u16, on: bool) {
    let mut set = AOF_ON.lock();
    if on {
        set.insert(port);
    } else {
        set.remove(&port);
    }
}

pub fn aof_on(port: u16) -> bool {
    AOF_ON.lock().contains(&port)
}

/// Marks the server on `port` as writing its initial AOF (AOF turned on at
/// runtime, rewrite not done yet).
pub fn set_aof_enabling(port: u16, on: bool) {
    let mut set = AOF_ENABLING.lock();
    if on {
        set.insert(port);
    } else {
        set.remove(&port);
    }
}

/// Whether the server on `port` is still writing its initial AOF: until
/// then its AOF files don't hold the dataset, so it must not exit.
pub fn aof_enabling(port: u16) -> bool {
    AOF_ENABLING.lock().contains(&port)
}

pub fn set_appendfsync(port: u16, value: &str) -> Result<(), String> {
    let every_sec = parse_appendfsync(value)?;
    let always = value.eq_ignore_ascii_case("always");
    set_fsync_every_sec(port, every_sec);
    fsync_always_flag(port).store(always, Ordering::Relaxed);
    if always {
        APPENDFSYNC_ALWAYS_ANY.store(true, Ordering::Relaxed);
    }
    Ok(())
}

#[inline]
pub fn appendfsync_is_always(port: u16) -> bool {
    APPENDFSYNC_ALWAYS_ANY.load(Ordering::Relaxed)
        && fsync_always_flag(port).load(Ordering::Relaxed)
}

/// The `appendfsync` value reported by CONFIG GET.
pub fn appendfsync_name(port: u16) -> &'static str {
    if appendfsync_is_always(port) {
        "always"
    } else if fsync_every_sec_flag(port).load(Ordering::Relaxed) {
        "everysec"
    } else {
        "no"
    }
}

/// Replays an AOF into `db`, returning the number of commands applied.
///
/// Like Redis: an incomplete final command (e.g. a crash mid-write) is cut
/// off and the file truncated to the last complete command when
/// `aof-load-truncated` is on, otherwise it is an error. Any malformed
/// command before the end of the file is always an error, so the caller can
/// refuse to start rather than silently dropping everything after it.
pub fn replay_aof(path: &Path, db: &mut ShardDb) -> std::io::Result<usize> {
    replay_aof_with(path, db, aof_load_truncated())
}

/// A file mapped read-only for loading. Reading an AOF or RDB file whole
/// into memory doubled the memory a restart needed (the dataset plus the
/// file, ~5.6 GB for a 2.9 GB dataset), until jemalloc returned the freed
/// buffer; a mapping is page cache the kernel can reclaim, and it is not
/// counted against maxmemory.
pub(crate) struct MappedFile {
    ptr: *mut libc::c_void,
    len: usize,
}

impl MappedFile {
    pub(crate) fn open(path: &Path) -> std::io::Result<Self> {
        let file = std::fs::File::open(path)?;
        Self::from_file(&file)
    }

    pub(crate) fn from_file(file: &std::fs::File) -> std::io::Result<Self> {
        use std::os::unix::io::AsRawFd;
        let len = usize::try_from(file.metadata()?.len())
            .map_err(|_| std::io::Error::other("file too large to map"))?;
        if len == 0 {
            return Ok(MappedFile {
                ptr: std::ptr::null_mut(),
                len: 0,
            });
        }
        // SAFETY: a fresh read-only private mapping of `len` bytes of an open
        // file; the fd may be closed once mapped. Load files are not
        // truncated while mapped (the AOF writer only appends to them, and
        // only after loading), which would otherwise SIGBUS on access.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: advice on the mapping just made; failure is harmless.
        unsafe { libc::madvise(ptr, len, libc::MADV_SEQUENTIAL) };
        Ok(MappedFile { ptr, len })
    }
}

// SAFETY: a read-only mapping, never written through, owned by this value
// alone: moving it to another thread (a replica's shards load from one
// mapped RDB) is as safe as moving a `Box<[u8]>`.
unsafe impl Send for MappedFile {}
// SAFETY: only ever read, so shared references from several threads are as
// safe as sharing a `&[u8]`.
unsafe impl Sync for MappedFile {}

impl AsRef<[u8]> for MappedFile {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl std::ops::Deref for MappedFile {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        if self.len == 0 {
            return &[];
        }
        // SAFETY: `ptr` maps `len` readable bytes for as long as `self`
        // lives (unmapped in Drop).
        unsafe { std::slice::from_raw_parts(self.ptr as *const u8, self.len) }
    }
}

impl Drop for MappedFile {
    fn drop(&mut self) {
        if self.len != 0 {
            // SAFETY: unmaps exactly the mapping made in `open`; no slice of
            // it outlives `self`.
            unsafe { libc::munmap(self.ptr, self.len) };
        }
    }
}

pub fn replay_aof_with(
    path: &Path,
    db: &mut ShardDb,
    load_truncated: bool,
) -> std::io::Result<usize> {
    let replayed = replay_aof_inner(path, db, load_truncated);
    // The replay's freed buffers would otherwise sit in this thread's
    // allocator cache, counted against maxmemory.
    crate::allocator::flush_thread_cache();
    replayed
}

fn replay_aof_inner(path: &Path, db: &mut ShardDb, load_truncated: bool) -> std::io::Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let data = MappedFile::open(path)?;
    if data.is_empty() {
        return Ok(0);
    }
    // Like Redis loading: nothing expires until the replay is done.
    let _no_expiry = crate::connection::ReplayingWrites::new();
    let bad = |offset: usize, why: &str| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "Bad file format reading the append only file {:?}: bad AOF format at offset {} of {}: {}",
                path,
                offset,
                data.len(),
                why
            ),
        )
    };
    let eof_err = |offset: usize, why: &str| {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!(
                "Unexpected end of file reading the append only file {:?}: bad AOF format at offset {} of {}: {}",
                path,
                offset,
                data.len(),
                why
            ),
        )
    };
    let (rdb_preamble_len, mut count) = if data.starts_with(b"REDIS") {
        let loaded = crate::redis_rdb::load_rdb_preamble(&data, db)
            .map_err(|e| bad(0, &format!("invalid RDB preamble: {}", e)))?;
        // Its keys bypassed the indexing hooks (as an RDB load's do): index
        // them before the commands after it, which index as they apply.
        db.rebuild_search_indices();
        loaded
    } else {
        (0, 0)
    };
    // The commands after the preamble are parsed a chunk at a time: copying
    // them whole into the parse buffer put the whole tail in memory on top
    // of the dataset (a restart with a long tail peaked at ~3x the data).
    const TAIL_CHUNK: usize = 8 << 20;
    let tail = &data[rdb_preamble_len..];
    // How much of the tail has been copied into `buf`.
    let next = std::cell::Cell::new(0usize);
    let mut buf = BytesMut::new();
    // Appends the next chunk of the tail; false once it is all in `buf`.
    let refill = |buf: &mut BytesMut| -> bool {
        let from = next.get();
        if from == tail.len() {
            return false;
        }
        let end = (from + TAIL_CHUNK).min(tail.len());
        buf.extend_from_slice(&tail[from..end]);
        next.set(end);
        true
    };
    refill(&mut buf);
    let mut dummy_out = Vec::new();
    let saved_db = crate::connection::CURRENT_DB.get();
    crate::connection::CURRENT_DB.set(0);
    db.select_db(0);
    // A MULTI ... EXEC block (as Redis logs transactions): the offset of its
    // MULTI and the commands queued so far. They apply only at EXEC, so a
    // block cut off at the end of the file is dropped as a whole.
    let mut in_multi: Option<(usize, Vec<Command>)> = None;
    let res = (|| -> std::io::Result<usize> {
        loop {
            if buf.len() < TAIL_CHUNK / 2 {
                refill(&mut buf);
            }
            // Skip Redis 7+ `#TS:<unix_ts>\r\n` timestamp annotations.
            while buf.starts_with(b"#") {
                if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
                    let _ = buf.split_to(nl_pos + 1);
                } else if !refill(&mut buf) {
                    buf.clear();
                    break;
                }
            }
            if buf.is_empty() && !refill(&mut buf) {
                break;
            }
            if buf.starts_with(b"#") {
                continue;
            }
            let offset = rdb_preamble_len + next.get() - buf.len();
            // rudis and Redis only ever append RESP arrays (after #TS comments);
            // anything else is corruption.
            if buf[0] != b'*' {
                return Err(bad(offset, "expected a RESP array"));
            }
            match crate::resp::parse_command_trusted(&mut buf) {
                Ok(Some(cmd)) => match cmd {
                    Command::Unknown(ref name) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "Unknown command '{}' reading the append only file {:?}",
                                name.to_ascii_lowercase(),
                                path
                            ),
                        ));
                    }
                    // Redis rejects a nested MULTI and an EXEC or DISCARD
                    // outside one; loading ignores the error replies.
                    Command::Multi => {
                        if in_multi.is_none() {
                            in_multi = Some((offset, Vec::new()));
                        }
                    }
                    Command::Discard => {
                        in_multi = None;
                    }
                    Command::Exec => {
                        if let Some((_, queued)) = in_multi.take() {
                            for qcmd in queued {
                                apply_aof_command(&qcmd, db, &mut dummy_out, &mut count);
                            }
                        }
                    }
                    other => {
                        if let Some((_, ref mut queued)) = in_multi {
                            queued.push(other);
                        } else {
                            apply_aof_command(&other, db, &mut dummy_out, &mut count);
                        }
                    }
                },
                // A command that continues in the next chunk.
                Ok(None) if refill(&mut buf) => {}
                Ok(None) if buf.is_empty() => break,
                Ok(None) => {
                    // An open MULTI block is cut off along with the command.
                    let trunc_offset = in_multi.as_ref().map_or(offset, |(m_off, _)| *m_off);
                    if !load_truncated {
                        return Err(eof_err(
                            offset,
                            "truncated final command (set aof-load-truncated yes to load anyway)",
                        ));
                    }
                    in_multi = None;
                    crate::log_warning!(
                        "!!! Warning: short read while loading the AOF file {:?}: truncating it from {} to {} bytes (last complete command).",
                        path,
                        data.len(),
                        trunc_offset
                    );
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(path)?
                        .set_len(trunc_offset as u64)?;
                    break;
                }
                Err(e) => return Err(bad(offset, &e)),
            }
        }
        // Like Redis, a MULTI without its EXEC at the end of the file is a
        // truncated transaction: dropped (and cut off) under
        // aof-load-truncated, an error otherwise.
        if let Some((multi_offset, _)) = in_multi.take() {
            if !load_truncated {
                return Err(eof_err(
                    multi_offset,
                    "unfinished MULTI transaction at end of AOF (set aof-load-truncated yes to load anyway)",
                ));
            }
            crate::log_warning!(
                "!!! Warning: unfinished MULTI while loading the AOF file {:?}: truncating it from {} to {} bytes.",
                path,
                data.len(),
                multi_offset
            );
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)?
                .set_len(multi_offset as u64)?;
        }
        Ok(count)
    })();
    crate::connection::CURRENT_DB.set(saved_db);
    db.select_db(saved_db);
    res
}

/// Applies one replayed command. `EVAL`/`EVALSHA` (which Redis before 5.0
/// logged verbatim) run the script against `db`; everything else goes
/// through the shard executor.
fn apply_aof_command(cmd: &Command, db: &mut ShardDb, dummy_out: &mut Vec<u8>, count: &mut usize) {
    match cmd {
        Command::Eval {
            script, keys, args, ..
        } => {
            crate::scripting::load_script(script);
            replay_script(&String::from_utf8_lossy(script), keys, args, db);
            *count += 1;
        }
        Command::Evalsha {
            sha, keys, args, ..
        } => {
            let sha_str = String::from_utf8_lossy(sha).into_owned();
            if let Some(script_str) = crate::scripting::get_script(&sha_str) {
                replay_script(&script_str, keys, args, db);
            }
            *count += 1;
        }
        // A migrated extended structure (see `asm::load_ext`).
        Command::SyncSlots(args)
            if args.first().is_some_and(|a| a.eq_ignore_ascii_case(b"EXT")) =>
        {
            if let Some(records) = args.get(2) {
                let _ = crate::table::load_legacy_ext(records, db, 0, 1);
            }
            *count += 1;
        }
        // A slot trim the server logged: done at once here, so the commands
        // after it see the slots empty.
        Command::Trimslots(ranges) => {
            let mut set = [0u64; 256];
            for slot in ranges.iter().flat_map(|&(s, e)| s..=e) {
                set[slot as usize >> 6] |= 1 << (slot & 63);
            }
            db.trim_slot_set(&set);
            *count += 1;
        }
        _ => {
            let is_select = matches!(cmd, Command::Select(_));
            crate::connection::execute_local_command(cmd, db, dummy_out, None);
            dummy_out.clear();
            if !is_select {
                *count += 1;
            }
        }
    }
}

/// Runs a replayed script against `db`, which `eval_script` needs behind an
/// `Rc<RefCell<_>>`: `db` is moved in for the call and back out after it.
fn replay_script(script: &str, keys: &[bytes::Bytes], args: &[bytes::Bytes], db: &mut ShardDb) {
    let saved_db = crate::connection::CURRENT_DB.get();
    let placeholder = ShardDb::new(db.port);
    let cell = std::rc::Rc::new(std::cell::RefCell::new(std::mem::replace(db, placeholder)));
    let _ = crate::scripting::eval_script(script, keys, args, &cell, None, false);
    // The script's `redis.call` closures are scoped to `eval_script`, so
    // this is the only reference left.
    *db = std::rc::Rc::try_unwrap(cell)
        .map_err(|_| ())
        .expect("a replayed script kept a reference to the db")
        .into_inner();
    crate::connection::CURRENT_DB.set(saved_db);
    db.select_db(saved_db);
}

/// Splits a manifest line like Redis's `sdssplitargs`: whitespace-separated
/// tokens, where a token may be `"double quoted"` (with `\"`, `\\`, `\n`,
/// `\r`, `\t`, `\xHH` escapes) or `'single quoted'` (with `\'`). Returns
/// `None` for unbalanced quotes or a closing quote not followed by a space.
/// Parses a Redis 7+ `appendonly.aof.manifest` file and returns the ordered
/// list of AOF files to load (base file first, then incremental files ordered
/// by `seq`).
fn parse_redis_aof_manifest(manifest_path: &Path) -> std::io::Result<Vec<PathBuf>> {
    let parent = manifest_path.parent().unwrap_or_else(|| Path::new("."));
    let content = std::fs::read_to_string(manifest_path)?;
    let manifest = crate::aof_manifest::AofManifest::parse(&content).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{e} in {manifest_path:?}"),
        )
    })?;
    let out: Vec<PathBuf> = manifest
        .load_order()
        .map(|f| parent.join(&f.name))
        .collect();
    for p in &out {
        if !p.exists() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("Failed to open AOF file {:?}: No such file or directory", p),
            ));
        }
    }
    Ok(out)
}

/// Discovers Redis 7+ multi-part AOF (`appendonlydir/appendonly.aof.manifest`)
/// or legacy single-file Redis AOF (`appendonly.aof`) inside `dir`.
fn find_external_redis_aof_files(
    dir: &Path,
) -> std::io::Result<Option<(Option<PathBuf>, Vec<PathBuf>)>> {
    let manifest_in_subdir = dir.join("appendonlydir").join("appendonly.aof.manifest");
    if manifest_in_subdir.exists() {
        let files = parse_redis_aof_manifest(&manifest_in_subdir)?;
        return Ok(Some((Some(manifest_in_subdir), files)));
    }
    let manifest_in_dir = dir.join("appendonly.aof.manifest");
    if manifest_in_dir.exists() {
        let files = parse_redis_aof_manifest(&manifest_in_dir)?;
        return Ok(Some((Some(manifest_in_dir), files)));
    }
    let single_in_subdir = dir.join("appendonlydir").join("appendonly.aof");
    if single_in_subdir.exists() {
        return Ok(Some((None, vec![single_in_subdir])));
    }
    let single_in_dir = dir.join("appendonly.aof");
    if single_in_dir.exists() {
        return Ok(Some((None, vec![single_in_dir])));
    }
    Ok(None)
}

fn compute_external_aof_crc(manifest: &Option<PathBuf>, files: &[PathBuf]) -> u64 {
    let mut buf = Vec::new();
    if let Some(m) = manifest
        && let Ok(bytes) = std::fs::read(m)
    {
        buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        buf.extend_from_slice(&bytes);
    }
    for f in files {
        // Basenames only: moving the whole dir must not look like a change.
        if let Some(name) = f.file_name() {
            buf.extend_from_slice(name.to_string_lossy().as_bytes());
        }
        if let Ok(bytes) = std::fs::read(f) {
            buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            buf.extend_from_slice(&bytes);
        }
    }
    crate::table::crc64(&buf)
}

/// Splits a canonical rewritten AOF buffer across `num_shards` per-shard buffers.
fn split_rewritten_aof_to_shards(
    rewritten: &[u8],
    num_shards: usize,
) -> std::io::Result<Vec<Vec<u8>>> {
    let invalid = |msg: String| std::io::Error::new(std::io::ErrorKind::InvalidData, msg);
    let mut outputs: Vec<Vec<u8>> = vec![Vec::new(); num_shards];
    let mut cur_db: usize = 0;
    let mut shard_db: Vec<usize> = vec![0; num_shards];
    let mut buf = BytesMut::from(rewritten);
    while !buf.is_empty() {
        let start = rewritten.len() - buf.len();
        let cmd = match crate::resp::parse_command_trusted(&mut buf) {
            Ok(Some(cmd)) => cmd,
            _ => return Err(invalid(format!("bad rewritten AOF at offset {}", start))),
        };
        if let Command::Select(idx) = &cmd {
            cur_db = *idx as usize;
            continue;
        }
        let raw = &rewritten[start..rewritten.len() - buf.len()];
        // Every shard needs the index definitions (they lead the rewrite,
        // in DB 0, before any SELECT).
        if matches!(cmd, Command::FtCreate { .. }) {
            for out in &mut outputs {
                out.extend_from_slice(raw);
            }
            continue;
        }
        let shard = crate::connection::target_shard_of_cmd(&cmd, num_shards)
            .or_else(|| raw_resp_arg(raw, 1).map(|k| crate::router::target_shard(k, num_shards)))
            .unwrap_or(0);
        if shard_db[shard] != cur_db {
            let db_str = cur_db.to_string();
            outputs[shard].extend_from_slice(
                format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n", db_str.len(), db_str).as_bytes(),
            );
            shard_db[shard] = cur_db;
        }
        outputs[shard].extend_from_slice(raw);
    }
    // The live writer appends assuming each file ends in DB 0 (it only logs
    // SELECT on a change), so leave every file there, as the rewrite does.
    for (out, db) in outputs.iter_mut().zip(shard_db) {
        if db != 0 {
            out.extend_from_slice(b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n");
        }
    }
    Ok(outputs)
}

/// Records how many shards wrote the `appendonly-{i}.aof` files in a dir.
pub const AOF_SHARDS_MANIFEST: &str = "appendonly.shards";
/// Present only while [`reshard_aof_dir`] is swapping files in; if it is
/// found at startup the swap was interrupted and needs a human.
pub const AOF_RESHARD_MARKER: &str = "appendonly.reshard-in-progress";
const AOF_RESHARD_STAGING: &str = ".aof-reshard-staging";

fn aof_shard_file_index(name: &str) -> Option<usize> {
    name.strip_prefix("appendonly-")?
        .strip_suffix(".aof")?
        .parse()
        .ok()
}

fn write_file_synced(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut f = std::fs::File::create(path)?;
    f.write_all(data)?;
    f.sync_all()
}

/// How keys were spread over the per-shard AOF files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AofLayout {
    shards: usize,
    /// Cluster mode routes by CRC16 slot, standalone by key hash.
    cluster_slots: bool,
}

impl AofLayout {
    fn current(shards: usize) -> Self {
        Self {
            shards,
            cluster_slots: crate::cluster::HAS_ACTIVE_CLUSTER.load(Ordering::Relaxed),
        }
    }

    fn routing_name(&self) -> &'static str {
        if self.cluster_slots { "slots" } else { "hash" }
    }
}

fn write_aof_shards_manifest_with_ext(
    dir: &Path,
    layout: AofLayout,
    ext_crc: Option<u64>,
) -> std::io::Result<()> {
    let tmp = dir.join(format!("{}.tmp", AOF_SHARDS_MANIFEST));
    let text = match ext_crc {
        Some(crc) => format!(
            "shards {}\nrouting {}\next_crc {}\n",
            layout.shards,
            layout.routing_name(),
            crc
        ),
        None => format!(
            "shards {}\nrouting {}\n",
            layout.shards,
            layout.routing_name()
        ),
    };
    write_file_synced(&tmp, text.as_bytes())?;
    let target = dir.join(AOF_SHARDS_MANIFEST);
    std::fs::rename(&tmp, &target)?;
    sync_parent_dir(&target)
}

fn read_aof_shards_manifest_ext_crc(dir: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(dir.join(AOF_SHARDS_MANIFEST)).ok()?;
    for line in text.lines() {
        if let Some(("ext_crc", v)) = line.trim().split_once(' ') {
            return v.trim().parse::<u64>().ok();
        }
    }
    None
}

fn read_aof_shards_manifest(dir: &Path) -> std::io::Result<Option<AofLayout>> {
    let path = dir.join(AOF_SHARDS_MANIFEST);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut shards = None;
    let mut cluster_slots = None;
    for line in text.lines() {
        match line.trim().split_once(' ') {
            Some(("shards", n)) => shards = n.trim().parse::<usize>().ok().filter(|n| *n > 0),
            Some(("routing", "hash")) => cluster_slots = Some(false),
            Some(("routing", "slots")) => cluster_slots = Some(true),
            _ => {}
        }
    }
    match (shards, cluster_slots) {
        (Some(shards), Some(cluster_slots)) => Ok(Some(AofLayout {
            shards,
            cluster_slots,
        })),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("bad AOF shard manifest {:?}: {:?}", path, text),
        )),
    }
}

/// Returns argument `idx` of a raw RESP array command.
fn raw_resp_arg(raw: &[u8], idx: usize) -> Option<&[u8]> {
    fn line(buf: &[u8], pos: usize) -> Option<(&[u8], usize)> {
        let end = pos + buf.get(pos..)?.windows(2).position(|w| w == b"\r\n")?;
        Some((&buf[pos..end], end + 2))
    }
    let (hdr, mut pos) = line(raw, 0)?;
    let argc: usize = std::str::from_utf8(hdr.strip_prefix(b"*")?)
        .ok()?
        .parse()
        .ok()?;
    if idx >= argc {
        return None;
    }
    for i in 0..=idx {
        let (len_line, next) = line(raw, pos)?;
        let len: usize = std::str::from_utf8(len_line.strip_prefix(b"$")?)
            .ok()?
            .parse()
            .ok()?;
        let arg = raw.get(next..next + len)?;
        if i == idx {
            return Some(arg);
        }
        pos = next + len + 2;
    }
    None
}

/// Prepares `dir` for multi-part AOF (`aof-multipart yes`): the shard
/// files in the Redis 7 layout `dir/<dirname>` (see
/// [`crate::aof_manifest::ShardAofFiles`]), registered so every AOF path
/// lookup for `dir` finds them. The shard count and routing stay in
/// [`AOF_SHARDS_MANIFEST`] in `dir`.
///
/// - A layout for another shard count (or routing) goes back to flat
///   `appendonly-<i>.aof` files first (hard links; the manifest's removal
///   is the switch), for [`reshard_aof_dir`].
/// - [`reshard_aof_dir`] then reshards (or imports Redis files) as it does
///   without the layout.
/// - Flat files move into the layout: hard-linked in, one manifest swap
///   (the switch), then the flat names removed.
///
/// A crash at any step leaves either the layout or the flat files in
/// force, never a mix: flat files that are still hard links to the
/// layout's are leftovers, removed; any others alongside a layout are an
/// error (they could be newer).
///
/// Returns the old shard count if a reshard happened.
pub fn prepare_multipart_aof_dir(
    dir: &Path,
    num_shards: usize,
    port: u16,
    dirname: &str,
    filename: &str,
) -> std::io::Result<Option<usize>> {
    use std::os::unix::fs::MetadataExt;
    let invalid = |msg: String| std::io::Error::new(std::io::ErrorKind::InvalidData, msg);
    let files = crate::aof_manifest::ShardAofFiles::new(dir.join(dirname), filename);
    files.invalidate();
    let flat = |i: usize| dir.join(format!("appendonly-{}.aof", i));
    let flat_indexes = || -> Vec<usize> {
        std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter_map(|e| e.file_name().to_str().and_then(aof_shard_file_index))
                    .collect()
            })
            .unwrap_or_default()
    };
    if files.is_rudis_layout()? {
        remove_stale_rewrite_temps(&files.dir);
        for name in files.remove_unreferenced()? {
            crate::log_notice!("Removed {} left by an interrupted AOF rewrite", name);
        }
        let recorded = read_aof_shards_manifest(dir)?;
        let layout_shards = files.shard_count()?.unwrap_or(0);
        let current = AofLayout::current(num_shards);
        let matches = match recorded {
            Some(l) => l == current,
            None => layout_shards == num_shards,
        };
        // Flat files next to the layout: leftovers of an interrupted move
        // (hard links to the layout's files) or something else.
        for i in flat_indexes() {
            let leftover = match (std::fs::metadata(flat(i)), files.shard_path(i)?) {
                (Ok(f), Some(p)) => std::fs::metadata(&p).is_ok_and(|m| m.ino() == f.ino()),
                (Ok(f), None) => f.len() == 0,
                (Err(_), _) => true,
            };
            if !leftover {
                return Err(invalid(format!(
                    "{:?} holds both the multi-part AOF {:?} and a flat {:?} that isn't part of it. \
                     Refusing to guess which to load: move one away and restart",
                    dir,
                    files.dir,
                    flat(i)
                )));
            }
            std::fs::remove_file(flat(i))?;
        }
        if matches {
            if recorded.is_none() {
                write_aof_shards_manifest_with_ext(dir, current, None)?;
            }
            files.ensure_shards(num_shards)?;
            crate::aof_manifest::register_layout(dir, files);
            return Ok(None);
        }
        // Back to flat files for the reshard.
        for i in 0..layout_shards {
            if let Some(p) = files.shard_path(i)? {
                std::fs::hard_link(&p, flat(i))?;
            }
        }
        if recorded.is_none() {
            write_aof_shards_manifest_with_ext(
                dir,
                AofLayout {
                    shards: layout_shards,
                    ..current
                },
                None,
            )?;
        }
        sync_parent_dir(&flat(0))?;
        let manifest = files.dir.join(crate::aof_manifest::manifest_name(filename));
        std::fs::remove_file(&manifest)?;
        sync_parent_dir(&manifest)?;
        let _ = std::fs::remove_dir_all(&files.dir);
        files.invalidate();
    }
    let resharded = reshard_aof_dir(dir, num_shards, port)?;
    // Whatever else is in the layout's dir (Redis's own AOF, imported above
    // if it was at Redis's default path) is kept, out of the way.
    let only_temps = std::fs::read_dir(&files.dir).is_ok_and(|entries| {
        entries
            .flatten()
            .all(|e| e.file_name().to_string_lossy().contains(".aof.tmp."))
    });
    if only_temps {
        // Left by a move into the layout cut short before its switch.
        let _ = std::fs::remove_dir_all(&files.dir);
    } else if files.dir.exists() {
        let backup = dir.join(format!("{}-backup-{}", dirname, unix_ms_now()));
        std::fs::rename(&files.dir, &backup)?;
        crate::log_warning!(
            "Moved {:?} (not a rudis multi-part AOF) to {:?} to make room for one",
            files.dir,
            backup
        );
        files.invalidate();
    }
    // Into the layout.
    std::fs::create_dir_all(&files.dir)?;
    let mut staged = Vec::with_capacity(num_shards);
    for i in 0..num_shards {
        let tmp = files.dir.join(format!("appendonly-{}.aof.tmp.migrate", i));
        let _ = std::fs::remove_file(&tmp);
        match std::fs::hard_link(flat(i), &tmp) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::File::create(&tmp)?.sync_all()?;
            }
            Err(e) => return Err(e),
        }
        staged.push(tmp);
    }
    files.replace_all(&staged)?;
    for i in flat_indexes() {
        std::fs::remove_file(flat(i))?;
    }
    sync_parent_dir(&flat(0))?;
    crate::aof_manifest::register_layout(dir, files);
    Ok(resharded)
}

/// Makes the per-shard AOF files in `dir` match `num_shards`.
///
/// Each shard replays only `appendonly-{shard}.aof`, and keys are owned by
/// `hash(key) % num_shards`, so restarting with a different `--threads` would
/// load keys into shards that never look them up (or drop whole files). When
/// the count changed, this replays every old file into one in-memory db,
/// rewrites it, and splits the rewrite by key owner into new per-shard files.
/// The old files are kept in a backup dir. The shard count and routing scheme
/// (key hash, or cluster slots) are recorded in [`AOF_SHARDS_MANIFEST`]; dirs
/// from before the manifest existed are assumed to have one file per shard
/// (the writer creates every shard's file) and the current routing scheme.
///
/// Returns the old shard count if a reshard happened.
pub fn reshard_aof_dir(dir: &Path, num_shards: usize, port: u16) -> std::io::Result<Option<usize>> {
    remove_stale_rewrite_temps(dir);
    let invalid = |msg: String| std::io::Error::new(std::io::ErrorKind::InvalidData, msg);
    let marker = dir.join(AOF_RESHARD_MARKER);
    if marker.exists() {
        let backup = std::fs::read_to_string(&marker).unwrap_or_default();
        return Err(invalid(format!(
            "a previous AOF reshard in {:?} was interrupted. The original AOF files are in {:?}. \
             Restore them into {:?} (removing any appendonly-*.aof there), delete {:?}, and restart",
            dir,
            backup.trim(),
            dir,
            marker
        )));
    }
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut max_index: Option<usize> = None;
    for entry in entries {
        let name = entry?.file_name();
        if let Some(i) = name.to_str().and_then(aof_shard_file_index) {
            max_index = Some(max_index.map_or(i, |m| m.max(i)));
        }
    }
    // Leftovers from a reshard that crashed before touching the real files.
    let staging = dir.join(AOF_RESHARD_STAGING);
    if staging.exists() {
        std::fs::remove_dir_all(&staging)?;
    }

    let new_layout = AofLayout::current(num_shards);
    let prev_ext_crc = read_aof_shards_manifest_ext_crc(dir);
    // AOF files written by Redis (a Redis 7+ multi-part manifest, or a single
    // `appendonly.aof`) are imported into per-shard files the first time they
    // are seen, and again only if they change. If they later disappear the
    // imported shard files are kept: they hold every write since.
    if let Some((manifest_opt, ext_files)) = find_external_redis_aof_files(dir)? {
        let cur_crc = compute_external_aof_crc(&manifest_opt, &ext_files);
        if prev_ext_crc != Some(cur_crc) {
            let rudis_has_data = max_index.is_some_and(|max| {
                (0..=max).any(|i| {
                    dir.join(format!("appendonly-{}.aof", i))
                        .metadata()
                        .is_ok_and(|m| m.len() > 0)
                })
            });
            if rudis_has_data && prev_ext_crc.is_none() {
                return Err(invalid(format!(
                    "{:?} holds both Redis AOF files ({:?}) and non-empty rudis appendonly-*.aof \
                     files that were not imported from them. Refusing to guess which to load: move \
                     one set away and restart",
                    dir,
                    manifest_opt.as_ref().unwrap_or(&ext_files[0])
                )));
            }
            let old_shards = read_aof_shards_manifest(dir)?
                .map(|l| l.shards)
                .or(max_index.map(|i| i + 1))
                .unwrap_or(0);
            import_external_aof(&ext_files, num_shards, port, &staging)?;
            // The import may have cut a torn tail off the newest Redis file
            // (aof-load-truncated). Record the files as they are now, or the
            // next start sees them changed and imports them again, over
            // every write made since.
            let cur_crc = compute_external_aof_crc(&manifest_opt, &ext_files);
            swap_in_staged_aof(
                dir,
                &staging,
                &marker,
                old_shards,
                new_layout,
                Some(cur_crc),
                &format!("aof-import-backup-{}", unix_ms_now()),
            )?;
            crate::log_notice!(
                "Imported the Redis AOF files {:?} into {} shard AOF files",
                ext_files,
                num_shards
            );
            // A multi-part AOF rudis wrote (`aof-multipart yes`, now off)
            // goes out of the way: left in place, it would win over the
            // flat files (and every write since) were the option turned
            // back on.
            if let Some(manifest) = &manifest_opt
                && let (Some(sub), Some(name)) = (manifest.parent(), manifest.file_name())
                && sub != dir
                && crate::aof_manifest::ShardAofFiles::new(
                    sub.to_path_buf(),
                    name.to_string_lossy().trim_end_matches(".manifest"),
                )
                .is_rudis_layout()?
            {
                let backup = dir.join(format!("appendonlydir-backup-{}", unix_ms_now()));
                std::fs::rename(sub, &backup)?;
                crate::log_notice!("Moved the imported multi-part AOF to {:?}", backup);
            }
            return Ok(None);
        }
    }

    let old_layout = match (read_aof_shards_manifest(dir)?, max_index) {
        (Some(l), Some(i)) if i >= l.shards => {
            return Err(invalid(format!(
                "{:?} says {} shards but appendonly-{}.aof exists",
                dir.join(AOF_SHARDS_MANIFEST),
                l.shards,
                i
            )));
        }
        (Some(l), _) => l,
        (None, Some(i)) => AofLayout {
            shards: i + 1,
            ..new_layout
        },
        (None, None) => new_layout,
    };
    let old_shards = old_layout.shards;
    if old_layout == new_layout {
        if !dir.join(AOF_SHARDS_MANIFEST).exists() {
            write_aof_shards_manifest_with_ext(dir, new_layout, prev_ext_crc)?;
        }
        return Ok(None);
    }

    // 1. Load everything. Each key only ever lived in one file, so its
    //    history replays in order.
    let mut combined = ShardDb::new(port);
    for i in 0..old_shards {
        replay_aof(&dir.join(format!("appendonly-{}.aof", i)), &mut combined)?;
    }

    // 2. Rewrite to canonical per-key commands and split them by owner.
    std::fs::create_dir_all(&staging)?;
    rewrite_shard_aof_canonical(&mut combined, &staging, 0)?;
    // Replaying registered the indexes globally; the shards register them
    // again when they replay their new files.
    for name in combined.search_indices.keys() {
        let _ = crate::search::drop_search_index(name);
    }
    drop(combined);
    let rewritten = std::fs::read(staging.join("appendonly-0.aof"))?;
    let outputs = split_rewritten_aof_to_shards(&rewritten, num_shards)?;
    for (i, out) in outputs.iter().enumerate() {
        write_file_synced(&staging.join(format!("appendonly-{}.aof", i)), out)?;
    }
    sync_parent_dir(&staging.join("appendonly-0.aof"))?;

    // 3. Swap: old files to a backup dir, new files in, manifest last.
    swap_in_staged_aof(
        dir,
        &staging,
        &marker,
        old_shards,
        new_layout,
        prev_ext_crc,
        &format!(
            "aof-reshard-backup-{}to{}-{}",
            old_shards,
            num_shards,
            unix_ms_now()
        ),
    )?;
    Ok(Some(old_shards))
}

fn unix_ms_now() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

/// Replays AOF files written by Redis, in order, into one in-memory db and
/// writes it to `staging` as `appendonly-{i}.aof` files split by key owner.
///
/// Replay follows Redis's loading rules (nothing expires mid-load; see
/// [`crate::connection::REPLAYING_WRITES`]); keys already expired at the
/// end are left out of the rewrite.
fn import_external_aof(
    ext_files: &[PathBuf],
    num_shards: usize,
    port: u16,
    staging: &Path,
) -> std::io::Result<()> {
    let mut combined = ShardDb::new(port);
    let replayed = (|| {
        for (idx, ext_path) in ext_files.iter().enumerate() {
            // Only the newest file can end in a torn write.
            let allow_trunc = idx + 1 == ext_files.len() && aof_load_truncated();
            replay_aof_with(ext_path, &mut combined, allow_trunc)?;
        }
        Ok::<(), std::io::Error>(())
    })();
    replayed?;
    std::fs::create_dir_all(staging)?;
    rewrite_shard_aof_canonical(&mut combined, staging, 0)?;
    // Replaying registered the indexes globally; the shards register them
    // again when they replay their new files.
    for name in combined.search_indices.keys() {
        let _ = crate::search::drop_search_index(name);
    }
    drop(combined);
    let rewritten = std::fs::read(staging.join("appendonly-0.aof"))?;
    let outputs = split_rewritten_aof_to_shards(&rewritten, num_shards)?;
    for (i, out) in outputs.iter().enumerate() {
        write_file_synced(&staging.join(format!("appendonly-{}.aof", i)), out)?;
    }
    sync_parent_dir(&staging.join("appendonly-0.aof"))
}

/// Moves the current `appendonly-{0..old_shards}.aof` files into a backup
/// dir named `backup_name`, moves the staged per-shard files in, and writes
/// the shards manifest last. A marker file naming the backup exists for the
/// whole swap, so an interrupted swap is detected at the next start.
fn swap_in_staged_aof(
    dir: &Path,
    staging: &Path,
    marker: &Path,
    old_shards: usize,
    layout: AofLayout,
    ext_crc: Option<u64>,
    backup_name: &str,
) -> std::io::Result<()> {
    let backup = dir.join(backup_name);
    write_file_synced(marker, backup.to_string_lossy().as_bytes())?;
    sync_parent_dir(marker)?;
    std::fs::create_dir_all(&backup)?;
    for i in 0..old_shards {
        let name = format!("appendonly-{}.aof", i);
        let old = dir.join(&name);
        if old.exists() {
            std::fs::rename(&old, backup.join(&name))?;
        }
    }
    sync_parent_dir(&backup.join("x"))?;
    for i in 0..layout.shards {
        let name = format!("appendonly-{}.aof", i);
        std::fs::rename(staging.join(&name), dir.join(&name))?;
    }
    write_aof_shards_manifest_with_ext(dir, layout, ext_crc)?;
    std::fs::remove_file(marker)?;
    sync_parent_dir(marker)?;
    let _ = std::fs::remove_dir_all(staging);
    Ok(())
}

/// Rewrites shard `shard_id`'s AOF from `db` in one blocking pass and puts
/// it in place (see [`install_shard_aof`]); returns the number of keys and
/// the new file's path.
pub fn rewrite_shard_aof(
    db: &mut ShardDb,
    dir: &Path,
    shard_id: usize,
) -> std::io::Result<(usize, PathBuf)> {
    static TMP_REWRITE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let tmp_id = TMP_REWRITE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = shard_aof_tmp_dir(dir).join(format!(
        "appendonly-{}.aof.tmp.{}_{}",
        shard_id,
        std::process::id(),
        tmp_id
    ));
    let orig_db = db.current_db;
    let res = write_rewritten_aof(db, &tmp_path).and_then(|keys| {
        let path = install_shard_aof(dir, shard_id, &tmp_path)?;
        let _ = sync_parent_dir(&path);
        Ok((keys, path))
    });
    if res.is_err() {
        // Don't leave a partial rewrite behind; the live AOF is untouched.
        let _ = std::fs::remove_file(&tmp_path);
        // A failure mid-way can leave another DB selected.
        db.select_db(orig_db);
    }
    res
}

/// Like [`rewrite_shard_aof`], but as canonical commands, which resharding
/// can split by key owner.
pub fn rewrite_shard_aof_canonical(
    db: &mut ShardDb,
    dir: &Path,
    shard_id: usize,
) -> std::io::Result<usize> {
    static TMP_REWRITE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let tmp_id = TMP_REWRITE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = dir.join(format!(
        "appendonly-{}.aof.tmp.{}_{}",
        shard_id,
        std::process::id(),
        tmp_id
    ));
    let target_path = dir.join(format!("appendonly-{}.aof", shard_id));
    let orig_db = db.current_db;
    let res = write_canonical_aof(db, &tmp_path, &target_path);
    if res.is_err() {
        // Don't leave a partial rewrite behind; the live AOF is untouched.
        let _ = std::fs::remove_file(&tmp_path);
        // A failure mid-way can leave another DB selected.
        db.select_db(orig_db);
    }
    res
}

/// Writes `db` as an AOF to `tmp_path` and fsyncs it. The AOF is an RDB image of the shard (an RDB preamble,
/// like Redis's default `aof-use-rdb-preamble yes`): it holds everything
/// a snapshot does, function libraries included. Returns the number of
/// keys written.
fn write_rewritten_aof(db: &mut ShardDb, tmp_path: &Path) -> std::io::Result<usize> {
    let keys = db
        .keyspace_stats_by_db()
        .iter()
        .map(|&(_, k, _, _)| k)
        .sum();
    let mut image =
        crate::shard::AofImage::start(db).map_err(|e| std::io::Error::other(e.to_string()))?;
    let mut writer = ImageFileWriter::create(tmp_path)?;
    loop {
        let (piece, done) = image
            .step(db, std::time::Duration::MAX, IMAGE_FLUSH_BYTES)
            .map_err(std::io::Error::other)?;
        if let Some(piece) = piece {
            writer.write(&piece)?;
        }
        if done {
            break;
        }
    }
    writer.write(&image.finish().map_err(std::io::Error::other)?)?;
    drop(writer.finish()?);
    Ok(keys)
}

/// Bytes of an AOF rewrite image buffered before they are written out.
const IMAGE_FLUSH_BYTES: usize = 4 << 20;

/// Writes an RDB image to a file, computing the CRC64 the RDB format ends
/// with as it goes.
struct ImageFileWriter {
    file: std::io::BufWriter<std::fs::File>,
    crc: u64,
}

impl ImageFileWriter {
    fn create(path: &Path) -> std::io::Result<Self> {
        Ok(ImageFileWriter {
            file: std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(path)?),
            crc: 0,
        })
    }

    fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        self.crc = crate::table::crc64_update(self.crc, bytes);
        self.file.write_all(bytes)
    }

    /// Appends the CRC64 and fsyncs; returns the file, positioned at its end.
    fn finish(mut self) -> std::io::Result<std::fs::File> {
        use std::io::Write;
        self.file.write_all(&self.crc.to_le_bytes())?;
        let file = self.file.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        Ok(file)
    }
}

/// Writes `db` as canonical commands (one write per key or structure) to
/// `tmp_path`, fsyncs it and renames it to `target_path`. Resharding splits
/// such a file by key owner (see [`split_rewritten_aof_to_shards`]).
fn write_canonical_aof(
    db: &mut ShardDb,
    tmp_path: &Path,
    target_path: &Path,
) -> std::io::Result<usize> {
    use std::io::Write;
    let mut count = 0;
    let (now, unix_now) = crate::clock::now_pair();

    let orig_db = db.current_db;
    let max_db = db.max_db_len();

    let file = std::fs::File::create(tmp_path)?;
    let mut writer = std::io::BufWriter::with_capacity(65536, file);
    let mut emitted_db: usize = 0;

    // 0. Search index definitions, before the keys: replaying the key
    //    writes after them indexes the documents again.
    let mut index_names: Vec<&String> = db.search_indices.keys().collect();
    index_names.sort();
    for name in index_names {
        if let Some(schema) = &db.search_indices[name].schema {
            writer.write_all(&resp_argv(&schema.ft_create_args()))?;
            count += 1;
        }
    }

    // 1. Snapshot all non-expired entries across all DBs in RudisTable as canonical RESP commands
    for db_idx in 0..max_db {
        if db_idx > 0 && db.table_for_db(db_idx).is_none_or(|t| t.is_empty()) {
            continue;
        }
        db.select_db(db_idx);
        if !db.table.hash_field_expires.is_empty() {
            let keys_with_field_exp: Vec<bytes::Bytes> =
                db.table.hash_field_expires.keys().cloned().collect();
            for k in keys_with_field_exp {
                db.table.purge_expired_hash_fields(&k);
            }
        }
        if db.table.dbsize() == 0 {
            continue;
        }
        if emitted_db != db_idx {
            let db_str = db_idx.to_string();
            writer.write_all(
                format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n", db_str.len(), db_str).as_bytes(),
            )?;
            emitted_db = db_idx;
        }
        for entry in db.table.entries() {
            if let Some(exp) = entry.expire_at()
                && exp <= now
            {
                continue;
            }
            let k = entry.key.as_ref();
            let hydrated_val;
            let val_ref = match &entry.val {
                crate::table::RudisValue::Cooled(cv) => &cv.val,
                crate::table::RudisValue::Tiered(ptr) => match db.hydrate_tiered(**ptr) {
                    Some(v) => {
                        hydrated_val = v;
                        &hydrated_val
                    }
                    None => {
                        // Fail the rewrite: renaming a file without this key
                        // over the complete old AOF would lose it for good.
                        let err = crate::shard::TieredReadError {
                            key: bytes::Bytes::copy_from_slice(&entry.key),
                        };
                        tracing::error!("AOF rewrite failed: {}", err);
                        return Err(std::io::Error::other(err.to_string()));
                    }
                },
                other => other,
            };
            match val_ref {
                crate::table::RudisValue::String(val) => {
                    if let Some(exp) = entry.expire_at() {
                        let rem_ms_str =
                            crate::table::instant_to_unix_ms(exp, now, unix_now).to_string();
                        writer.write_all(b"*5\r\n$3\r\nSET\r\n$")?;
                        writer.write_all(k.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(k)?;
                        writer.write_all(b"\r\n$")?;
                        writer.write_all(val.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(&val.view())?;
                        writer.write_all(b"\r\n$4\r\nPXAT\r\n$")?;
                        writer.write_all(rem_ms_str.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(rem_ms_str.as_bytes())?;
                        writer.write_all(b"\r\n")?;
                    } else {
                        writer.write_all(b"*3\r\n$3\r\nSET\r\n$")?;
                        writer.write_all(k.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(k)?;
                        writer.write_all(b"\r\n$")?;
                        writer.write_all(val.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(&val.view())?;
                        writer.write_all(b"\r\n")?;
                    }
                    count += 1;
                }
                crate::table::RudisValue::Int(val) => {
                    let val_str = val.to_string();
                    writer.write_all(b"*3\r\n$3\r\nSET\r\n$")?;
                    writer.write_all(k.len().to_string().as_bytes())?;
                    writer.write_all(b"\r\n")?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n$")?;
                    writer.write_all(val_str.len().to_string().as_bytes())?;
                    writer.write_all(b"\r\n")?;
                    writer.write_all(val_str.as_bytes())?;
                    writer.write_all(b"\r\n")?;
                    count += 1;
                }
                crate::table::RudisValue::SmallHash(pairs) if !pairs.is_empty() => {
                    writer.write_all(
                        format!("*{}\r\n$4\r\nHSET\r\n${}\r\n", pairs.len() * 2 + 2, k.len())
                            .as_bytes(),
                    )?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n")?;
                    for (field, v) in pairs.iter() {
                        writer.write_all(format!("${}\r\n", field.len()).as_bytes())?;
                        writer.write_all(field.as_ref())?;
                        writer.write_all(format!("\r\n${}\r\n", v.len()).as_bytes())?;
                        writer.write_all(v.as_ref())?;
                        writer.write_all(b"\r\n")?;
                    }
                    count += 1;
                }
                crate::table::RudisValue::Hash(map) if !map.is_empty() => {
                    writer.write_all(
                        format!("*{}\r\n$4\r\nHSET\r\n${}\r\n", map.len() * 2 + 2, k.len())
                            .as_bytes(),
                    )?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n")?;
                    for (field, v) in map.as_ref() {
                        writer.write_all(format!("${}\r\n", field.len()).as_bytes())?;
                        writer.write_all(field.as_ref())?;
                        writer.write_all(format!("\r\n${}\r\n", v.len()).as_bytes())?;
                        writer.write_all(v.as_ref())?;
                        writer.write_all(b"\r\n")?;
                    }
                    count += 1;
                }
                crate::table::RudisValue::List(list) if !list.is_empty() => {
                    writer.write_all(
                        format!("*{}\r\n$5\r\nRPUSH\r\n${}\r\n", list.len() + 2, k.len())
                            .as_bytes(),
                    )?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n")?;
                    for item in list.iter() {
                        writer.write_all(format!("${}\r\n", item.len()).as_bytes())?;
                        writer.write_all(item.as_ref())?;
                        writer.write_all(b"\r\n")?;
                    }
                    count += 1;
                }
                crate::table::RudisValue::Set(set) if !set.is_empty() => {
                    let members: Vec<bytes::Bytes> = set.to_vec();
                    writer.write_all(
                        format!("*{}\r\n$4\r\nSADD\r\n${}\r\n", members.len() + 2, k.len())
                            .as_bytes(),
                    )?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n")?;
                    for m in members {
                        writer.write_all(format!("${}\r\n", m.len()).as_bytes())?;
                        writer.write_all(m.as_ref())?;
                        writer.write_all(b"\r\n")?;
                    }
                    count += 1;
                }
                crate::table::RudisValue::ZSet(zset) if !zset.is_empty() => {
                    let elements = zset.to_vec();
                    writer.write_all(
                        format!(
                            "*{}\r\n$4\r\nZADD\r\n${}\r\n",
                            elements.len() * 2 + 2,
                            k.len()
                        )
                        .as_bytes(),
                    )?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n")?;
                    for (member, score) in elements {
                        let score_str = score.to_string();
                        writer.write_all(
                            format!(
                                "${}\r\n{}\r\n${}\r\n",
                                score_str.len(),
                                score_str,
                                member.len()
                            )
                            .as_bytes(),
                        )?;
                        writer.write_all(member.as_ref())?;
                        writer.write_all(b"\r\n")?;
                    }
                    count += 1;
                }
                crate::table::RudisValue::HyperLogLog(hll) => {
                    writer.write_all(b"*3\r\n$3\r\nSET\r\n$")?;
                    writer.write_all(k.len().to_string().as_bytes())?;
                    writer.write_all(b"\r\n")?;
                    writer.write_all(k)?;
                    writer.write_all(b"\r\n$")?;
                    writer.write_all(hll.len().to_string().as_bytes())?;
                    writer.write_all(b"\r\n")?;
                    writer.write_all(hll.as_ref())?;
                    writer.write_all(b"\r\n")?;
                    count += 1;
                }
                crate::table::RudisValue::Stream(stream) => {
                    if !stream.entries.is_empty() {
                        for (sid, fields) in &stream.entries {
                            let id_str = sid.to_string();
                            let num_args = 2 + 1 + fields.len() * 2;
                            writer.write_all(
                                format!("*{}\r\n$4\r\nXADD\r\n${}\r\n", num_args, k.len())
                                    .as_bytes(),
                            )?;
                            writer.write_all(k)?;
                            writer.write_all(
                                format!("\r\n${}\r\n{}\r\n", id_str.len(), id_str).as_bytes(),
                            )?;
                            for (f, v) in fields {
                                writer.write_all(format!("${}\r\n", f.len()).as_bytes())?;
                                writer.write_all(f.as_ref())?;
                                writer.write_all(format!("\r\n${}\r\n", v.len()).as_bytes())?;
                                writer.write_all(v.as_ref())?;
                                writer.write_all(b"\r\n")?;
                            }
                            count += 1;
                        }
                    }
                    if stream.last_id != crate::table::StreamId::default()
                        || stream.entries_added > 0
                    {
                        let last_id_str = stream.last_id.to_string();
                        let ea_str = stream.entries_added.to_string();
                        let md_str = stream.max_deleted_entry_id.to_string();
                        writer.write_all(
                            format!("*7\r\n$6\r\nXSETID\r\n${}\r\n", k.len()).as_bytes(),
                        )?;
                        writer.write_all(k)?;
                        writer.write_all(
                        format!(
                            "\r\n${}\r\n{}\r\n$12\r\nENTRIESADDED\r\n${}\r\n{}\r\n$12\r\nMAXDELETEDID\r\n${}\r\n{}\r\n",
                            last_id_str.len(), last_id_str,
                            ea_str.len(), ea_str,
                            md_str.len(), md_str
                        ).as_bytes()
                    )?;
                        count += 1;
                    }
                    for grp in stream.groups.values() {
                        let last_deliv_str = grp.last_delivered_id.to_string();
                        if let Some(er) = grp.entries_read {
                            let er_str = er.to_string();
                            writer.write_all(
                                format!("*7\r\n$6\r\nXGROUP\r\n$6\r\nCREATE\r\n${}\r\n", k.len())
                                    .as_bytes(),
                            )?;
                            writer.write_all(k)?;
                            writer.write_all(format!("\r\n${}\r\n", grp.name.len()).as_bytes())?;
                            writer.write_all(&grp.name)?;
                            writer.write_all(
                                format!(
                                    "\r\n${}\r\n{}\r\n$11\r\nENTRIESREAD\r\n${}\r\n{}\r\n",
                                    last_deliv_str.len(),
                                    last_deliv_str,
                                    er_str.len(),
                                    er_str
                                )
                                .as_bytes(),
                            )?;
                        } else {
                            writer.write_all(
                                format!("*5\r\n$6\r\nXGROUP\r\n$6\r\nCREATE\r\n${}\r\n", k.len())
                                    .as_bytes(),
                            )?;
                            writer.write_all(k)?;
                            writer.write_all(format!("\r\n${}\r\n", grp.name.len()).as_bytes())?;
                            writer.write_all(&grp.name)?;
                            writer.write_all(
                                format!("\r\n${}\r\n{}\r\n", last_deliv_str.len(), last_deliv_str)
                                    .as_bytes(),
                            )?;
                        }
                        count += 1;

                        for (c_name, cons) in &grp.consumers {
                            for (&sid, &deliv_time) in &cons.pel {
                                let pe = match grp.pel.get(&sid) {
                                    Some(p) => p,
                                    None => continue,
                                };
                                let sid_str = sid.to_string();
                                let dt_str = deliv_time.to_string();
                                let rc_str = pe.delivery_count.to_string();
                                writer.write_all(
                                    format!("*10\r\n$6\r\nXCLAIM\r\n${}\r\n", k.len()).as_bytes(),
                                )?;
                                writer.write_all(k)?;
                                writer
                                    .write_all(format!("\r\n${}\r\n", grp.name.len()).as_bytes())?;
                                writer.write_all(&grp.name)?;
                                writer
                                    .write_all(format!("\r\n${}\r\n", c_name.len()).as_bytes())?;
                                writer.write_all(c_name)?;
                                writer.write_all(
                                format!(
                                    "\r\n$1\r\n0\r\n${}\r\n{}\r\n$4\r\nTIME\r\n${}\r\n{}\r\n$10\r\nRETRYCOUNT\r\n${}\r\n{}\r\n$6\r\nJUSTID\r\n",
                                    sid_str.len(), sid_str,
                                    dt_str.len(), dt_str,
                                    rc_str.len(), rc_str,
                                ).as_bytes()
                            )?;
                                count += 1;
                            }
                        }

                        for (&sid, pe) in &grp.pel {
                            if pe.consumer.is_empty() {
                                let sid_str = sid.to_string();
                                let rc_str = pe.delivery_count.to_string();
                                writer.write_all(
                                    format!("*10\r\n$5\r\nXNACK\r\n${}\r\n", k.len()).as_bytes(),
                                )?;
                                writer.write_all(k)?;
                                writer
                                    .write_all(format!("\r\n${}\r\n", grp.name.len()).as_bytes())?;
                                writer.write_all(&grp.name)?;
                                writer.write_all(
                                format!(
                                    "\r\n$4\r\nFAIL\r\n$3\r\nIDS\r\n$1\r\n1\r\n${}\r\n{}\r\n$10\r\nRETRYCOUNT\r\n${}\r\n{}\r\n$5\r\nFORCE\r\n",
                                    sid_str.len(), sid_str,
                                    rc_str.len(), rc_str,
                                ).as_bytes()
                            )?;
                                count += 1;
                            }
                        }
                    }
                }
                _ => {}
            }

            if !matches!(val_ref, crate::table::RudisValue::String(_))
                && let Some(exp) = entry.expire_at()
            {
                let rem_ms_str = crate::table::instant_to_unix_ms(exp, now, unix_now).to_string();
                writer.write_all(b"*3\r\n$9\r\nPEXPIREAT\r\n$")?;
                writer.write_all(k.len().to_string().as_bytes())?;
                writer.write_all(b"\r\n")?;
                writer.write_all(k)?;
                writer.write_all(b"\r\n$")?;
                writer.write_all(rem_ms_str.len().to_string().as_bytes())?;
                writer.write_all(b"\r\n")?;
                writer.write_all(rem_ms_str.as_bytes())?;
                writer.write_all(b"\r\n")?;
            }

            if !db.table.hash_field_expires.is_empty()
                && let Some(fmap) = db.table.hash_field_expires.get(k)
            {
                for (field, &exp) in fmap {
                    if exp > now {
                        let exp_unix_ms_str =
                            crate::table::instant_to_unix_ms(exp, now, unix_now).to_string();
                        writer.write_all(b"*6\r\n$10\r\nHPEXPIREAT\r\n$")?;
                        writer.write_all(k.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(k)?;
                        writer.write_all(b"\r\n$")?;
                        writer.write_all(exp_unix_ms_str.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(exp_unix_ms_str.as_bytes())?;
                        writer.write_all(b"\r\n$6\r\nFIELDS\r\n$1\r\n1\r\n$")?;
                        writer.write_all(field.len().to_string().as_bytes())?;
                        writer.write_all(b"\r\n")?;
                        writer.write_all(field.as_ref())?;
                        writer.write_all(b"\r\n")?;
                    }
                }
            }
        }
    }
    db.select_db(orig_db);
    if emitted_db != 0 {
        writer.write_all(b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n")?;
    }

    // 2. Snapshot JSON documents
    for (k, doc) in db.json_store.iter() {
        let doc_str = serde_json::to_string(doc).unwrap_or_default();
        writer.write_all(format!("*4\r\n$8\r\nJSON.SET\r\n${}\r\n", k.len()).as_bytes())?;
        writer.write_all(k.as_ref())?;
        writer.write_all(
            format!("\r\n$1\r\n$\r\n${}\r\n{}\r\n", doc_str.len(), doc_str).as_bytes(),
        )?;
        count += 1;
    }

    // 3. Snapshot Vector sets / HNSW indexes
    for (name, index) in &db.vector_indexes {
        for (elem, &node_id) in &index.key_to_id {
            if let Some(Some(node)) = index.nodes.get(node_id) {
                let cmd = Command::Vadd {
                    key: bytes::Bytes::from(name.clone()),
                    element: Box::new(elem.clone()),
                    vector: Box::new(index.node_vector_cow(node).into_owned()),
                    metric: Some(index.metric),
                    quantize: node.quantized.is_some(),
                    pq: node.pq.is_some(),
                    tiered: node.is_tiered,
                    reduce: None,
                    quant: Some(index.quant),
                    ef: None,
                    setattr: index.attributes.get(elem).cloned().map(Box::new),
                    m: Some(index.m),
                    cas: false,
                    is_redis_vset: index.is_redis_vset,
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            }
        }
    }

    // 4. Snapshot Semantic Caches (SEMANTIC.*)
    for (ns, cache) in &db.semantic_caches {
        for (id, entry) in &cache.entries {
            if let Some(exp) = entry.expire_at
                && exp <= now
            {
                continue;
            }
            let ttl = entry
                .expire_at
                .map(|exp| exp.saturating_duration_since(now));
            if let Some(&node_id) = cache.index.key_to_id.get(id)
                && let Some(Some(node)) = cache.index.nodes.get(node_id)
            {
                let cmd = Command::SemanticSet {
                    namespace: ns.clone(),
                    id: Box::new(id.clone()),
                    prompt: Box::new(entry.prompt.clone()),
                    response: Box::new(entry.response.clone()),
                    vector: Box::new(cache.index.node_vector_cow(node).into_owned()),
                    ttl,
                    scope: entry.scope.clone().map(Box::new),
                    quantize: node.quantized.is_some(),
                    tokens: Some(entry.tokens),
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            }
        }
    }

    // 5. Snapshot Agent Memory Sessions (AGENT.MEM.*)
    for (sess_key, session) in &db.agent_memories {
        let get_turn_vec = |turn_id: u64| -> Option<Vec<f32>> {
            session
                .index
                .as_ref()
                .and_then(|idx| idx.get_vector_cow(&bytes::Bytes::from(turn_id.to_string())))
                .map(|c| c.into_owned())
        };
        let has_compacted = session.turns.iter().any(|t| t.compacted);
        if has_compacted {
            for turn in session.turns.iter().filter(|t| t.compacted) {
                let cmd = Command::AgentMemAdd {
                    session: sess_key.clone(),
                    role: turn.role.clone(),
                    content: Box::new(turn.content.clone()),
                    tokens: Some(turn.tokens),
                    vector: get_turn_vec(turn.id).map(Box::new),
                    meta: turn.meta.clone().map(Box::new),
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            }
            let mut active_iter = session.turns.iter().filter(|t| !t.compacted);
            if let Some(summary_turn) = active_iter.next() {
                let compact_cmd = Command::AgentMemCompact {
                    session: sess_key.clone(),
                    keep_recent: 0,
                    summary: summary_turn.content.clone(),
                    tokens: Some(summary_turn.tokens),
                    vector: get_turn_vec(summary_turn.id),
                };
                if let Some(resp) = command_to_resp(&compact_cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
                for turn in active_iter {
                    let cmd = Command::AgentMemAdd {
                        session: sess_key.clone(),
                        role: turn.role.clone(),
                        content: Box::new(turn.content.clone()),
                        tokens: Some(turn.tokens),
                        vector: get_turn_vec(turn.id).map(Box::new),
                        meta: turn.meta.clone().map(Box::new),
                    };
                    if let Some(resp) = command_to_resp(&cmd) {
                        writer.write_all(&resp)?;
                        count += 1;
                    }
                }
            }
        } else {
            for turn in &session.turns {
                let cmd = Command::AgentMemAdd {
                    session: sess_key.clone(),
                    role: turn.role.clone(),
                    content: Box::new(turn.content.clone()),
                    tokens: Some(turn.tokens),
                    vector: get_turn_vec(turn.id).map(Box::new),
                    meta: turn.meta.clone().map(Box::new),
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            }
        }
    }

    // 6. Snapshot Agent Checkpoints (AGENT.CHECKPOINT.*)
    for (ck_key, thread) in &db.agent_checkpoints {
        for step_id in &thread.order {
            if let Some(node) = thread.nodes.get(step_id) {
                let cmd = Command::AgentCheckpointPut {
                    key: ck_key.clone(),
                    step_id: node.step_id.clone(),
                    parent_id: node.parent_id.clone().map(Box::new),
                    state: node.state.clone(),
                    meta: node.metadata.clone().map(Box::new),
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            }
        }
    }

    // 7. Snapshot Agent Tool Registries (AGENT.TOOL.*)
    for (tool_key, reg) in &db.agent_tools {
        for (call_id, entry) in &reg.calls {
            if let Some(exp) = entry.expire_at
                && exp <= now
            {
                continue;
            }
            if let Some(ref output) = entry.output {
                let ttl_ms = entry
                    .expire_at
                    .map(|exp| exp.saturating_duration_since(now).as_millis().max(1) as u64);
                let cmd = Command::AgentToolComplete {
                    key: tool_key.clone(),
                    call_id: call_id.clone(),
                    output: output.clone(),
                    ttl_ms,
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            } else if let Some(lease_until) = entry.lease_until
                && lease_until > now
            {
                let rem_ms = lease_until.duration_since(now).as_millis().max(1) as u64;
                let cmd = Command::AgentToolClaim {
                    key: tool_key.clone(),
                    call_id: call_id.clone(),
                    ttl_ms: rem_ms,
                    input: entry.input.clone(),
                };
                if let Some(resp) = command_to_resp(&cmd) {
                    writer.write_all(&resp)?;
                    count += 1;
                }
            }
        }
    }

    // 8. Snapshot probabilistic structures (BF/CF/CMS/TOPK.*) as their raw
    //    state: Bloom and Count-Min contents can't be rebuilt from commands.
    for (kind, key, payload) in db.probabilistic_store.encoded_entries() {
        let cmd = Command::ProbRestore {
            kind,
            key: key.clone(),
            payload: payload.into(),
        };
        if let Some(resp) = command_to_resp(&cmd) {
            writer.write_all(&resp)?;
            count += 1;
        }
    }

    // 9. Snapshot CRDT state as one CRDT.MERGE per register, counter and set
    //    (tombstones included), the same form CRDT writes are logged in.
    for payload in db.crdt_store.export_entry_payloads() {
        if let Some(resp) = command_to_resp(&Command::CrdtMerge(payload.into())) {
            writer.write_all(&resp)?;
            count += 1;
        }
    }

    writer.flush()?;
    let file = writer.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    std::fs::rename(tmp_path, target_path)?;
    let _ = sync_parent_dir(target_path);

    Ok(count)
}

/// Removes the temporary files of AOF rewrites a crash or kill -9 cut
/// short (`appendonly-N.aof.tmp.*`); they are never read and, as rewrites
/// now run for a while in the background, would pile up. Startup only: no
/// rewrite is running yet.
fn remove_stale_rewrite_temps(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("appendonly-")
            && name.contains(".aof.tmp.")
            && std::fs::remove_file(entry.path()).is_ok()
        {
            crate::log_notice!("Removed {} left by an interrupted AOF rewrite", name);
        }
    }
}

/// Flushes directory metadata so that recently renamed files are durable across sudden power loss
pub fn sync_parent_dir(path: &std::path::Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        let dir_path = if parent.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            parent
        };
        if let Ok(dir_file) = std::fs::File::open(dir_path) {
            dir_file.sync_all()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
