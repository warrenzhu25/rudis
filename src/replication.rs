use parking_lot::{Mutex, RwLock};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

/// The replication id and offset are not part of the role: like Redis
/// (PSYNC2), masters and replicas alike have a replication history
/// (`ReplicationHub::ids` and `master_repl_offset`). A replica adopts its
/// master's history and feeds the master's stream into its own backlog, so
/// a whole chain shares one id and one offset space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicationRole {
    Master,
    Slave {
        master_host: String,
        master_port: u16,
        link_status: String,
        sync_in_progress: bool,
    },
}

/// Redis's "no replid2".
pub const NULL_REPLID: &str = "0000000000000000000000000000000000000000";

/// Replication ids of this server's history (Redis's `replid`, `replid2`
/// and `second_replid_offset`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplIds {
    /// The current history; a replica's equals its master's.
    pub replid: String,
    /// The history this one continued (after a promotion or a master
    /// changing ids), valid up to `second_offset`.
    pub replid2: String,
    /// First offset `replid2` does not cover (Redis's
    /// `second_replid_offset`: switch offset + 1), -1 without `replid2`.
    pub second_offset: i64,
}

/// A fresh random 40-character replication id.
pub(crate) fn new_replid() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let h1 = fxhash::hash64(&(t, seq, std::process::id()));
    let h2 = fxhash::hash64(&(seq, t.rotate_left(17), h1));
    let h3 = fxhash::hash64(&(h1, h2)) as u32;
    format!("{:016x}{:016x}{:08x}", h1, h2, h3)
}

pub struct ConnectedReplica {
    pub id: u64,
    /// Wakes the replica's writer task; the bytes are in `pending`.
    pub sender: flume::Sender<Vec<u8>>,
    pub listening_port: AtomicU64,
    pub ack_offset: AtomicU64,
    /// The replica has acked at least once (so `repl-timeout` applies).
    acked: AtomicBool,
    /// The offset the replica last reported fsynced to its AOF (`REPLCONF
    /// ACK <offset> FACK <aofoffset>`).
    pub aof_ack_offset: AtomicU64,
    /// The replica's last ack had a FACK (it runs with AOF on).
    pub aof_acks: AtomicBool,
    pub last_ack_time: AtomicU64,
    /// The replica's address as seen by the master (INFO and ROLE).
    pub ip: Option<std::net::IpAddr>,
    /// IP/hostname announced by the replica via `REPLCONF ip-address`, overriding `ip`.
    pub announced_ip: RwLock<Option<String>>,
    /// Set while the replica's full-sync snapshot is being taken.
    pub full_sync: Option<FullSyncCut>,
    /// Set while the replica's full-sync snapshot is being sent (see
    /// [`SnapshotSending`]).
    sending_snapshot: AtomicBool,
    /// Stream bytes not yet taken by the writer task, appended in offset
    /// order under the backlog lock.
    pending: Mutex<Vec<u8>>,
    /// A wakeup is queued on `sender` and the writer has not taken
    /// `pending` since, so appenders need not queue another.
    wake_queued: AtomicBool,
    /// Bytes the writer took from `pending` and is still writing.
    inflight: std::sync::atomic::AtomicUsize,
    /// Of `pending` and `inflight`: the bytes queued by
    /// [`Self::send_bytes_unlimited`] (a slot migration's snapshot), which
    /// the output buffer limit leaves out.
    exempt_pending: std::sync::atomic::AtomicUsize,
    exempt_inflight: std::sync::atomic::AtomicUsize,
    /// This replica's output buffers (`pending` and `inflight`) in
    /// [`crate::shard::SYNC_IMAGE_BYTES`]: like Redis's replica output
    /// buffers, they don't count toward maxmemory.
    buffers_held: Mutex<crate::shard::SyncImageHeld>,
    /// Set once the buffered stream broke `client-output-buffer-limit
    /// replica`; nothing more is buffered and the writer drops the link.
    overflowed: AtomicBool,
    /// When the buffered stream last went above the soft limit (ms since
    /// `limit_clock_ms`'s epoch, 0 while below it).
    soft_since_ms: AtomicU64,
    /// The replica's socket while its connection owns it, so breaking the
    /// output limit can drop the link even while the writer is blocked.
    conn_fd: Mutex<Option<i32>>,
    /// Set by `ReplicationHub::disconnect_replicas`: the replica must
    /// reconnect (our history changed); nothing more is sent to it.
    disconnected: AtomicBool,
    /// A slot migration's stream: never holds writes back
    /// (`repl-backpressure-threshold`); its output limit bounds it.
    no_backpressure: AtomicBool,
    /// Counted in [`CONGESTED_REPLICAS`]: its buffered stream reached
    /// `repl-backpressure-threshold` and has not yet fallen to half of it.
    congested: AtomicBool,
}

/// `repl-backpressure-threshold` (bytes; 0, the default, turns it off): once
/// a replica's buffered stream (output buffer, plus what a full sync holds
/// back) reaches it, writes wait (see [`backpressure_delay`]) until it falls
/// to half, so a replica that falls behind is waited for instead of
/// overrunning `client-output-buffer-limit replica` and full-syncing again.
pub static REPL_BACKPRESSURE_THRESHOLD: AtomicU64 = AtomicU64::new(0);

/// `repl-backpressure-max-delay` (ms, default 100): the longest one write
/// waits for congested replicas; it then runs anyway, so a replica that
/// stopped reading slows writers but cannot stall them.
pub static REPL_BACKPRESSURE_MAX_DELAY_MS: AtomicU64 = AtomicU64::new(100);

/// Replicas (across the process) whose buffered stream is over the
/// threshold; writes wait while this is not 0.
static CONGESTED_REPLICAS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Writes that waited for a congested replica (INFO
/// `repl_backpressure_delayed_writes`).
pub static REPL_BACKPRESSURE_DELAYED_WRITES: AtomicU64 = AtomicU64::new(0);

/// Whether writes should wait for a congested replica now: one relaxed load
/// on the write path while nothing is congested.
#[inline]
pub fn backpressure_active() -> bool {
    CONGESTED_REPLICAS.load(Ordering::Relaxed) != 0
        && REPL_BACKPRESSURE_THRESHOLD.load(Ordering::Relaxed) != 0
}

/// Replicas currently over `repl-backpressure-threshold` (INFO).
pub fn congested_replicas() -> usize {
    CONGESTED_REPLICAS.load(Ordering::Relaxed)
}

/// Waits (in 1 ms slices) while a replica is congested, at most
/// `repl-backpressure-max-delay`. Returns whether it waited.
pub async fn backpressure_delay() -> bool {
    if !backpressure_active() {
        return false;
    }
    REPL_BACKPRESSURE_DELAYED_WRITES.fetch_add(1, Ordering::Relaxed);
    let max =
        std::time::Duration::from_millis(REPL_BACKPRESSURE_MAX_DELAY_MS.load(Ordering::Relaxed));
    let start = std::time::Instant::now();
    while backpressure_active() && start.elapsed() < max {
        monoio::time::sleep(std::time::Duration::from_millis(1).min(max - start.elapsed())).await;
    }
    true
}

/// Below this many buffered bytes the output limits are not looked up.
const OUTPUT_LIMIT_CHECK_MIN: usize = 64 * 1024;

#[cfg(test)]
thread_local! {
    /// Replica output limit for tests on this thread, instead of the
    /// process-wide config.
    static TEST_REPLICA_LIMIT: std::cell::Cell<Option<crate::connection::BufferLimit>> =
        const { std::cell::Cell::new(None) };
}

fn limit_clock_ms() -> u64 {
    static EPOCH: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);
    EPOCH.elapsed().as_millis() as u64 + 1
}

/// Per-shard cut of the replication stream for a replica in full sync.
///
/// There is no fork, so each shard serializes its part of the snapshot on
/// its own thread at a different moment. Shard `i` arms itself right after
/// serializing; since a shard applies and replicates its changes on its own
/// thread, everything it replicated before arming is in the snapshot and
/// everything after is not. Changes from armed shards are buffered in
/// `pre` until every shard is armed, then sent right after the snapshot.
pub struct FullSyncCut {
    armed: Vec<std::sync::atomic::AtomicBool>,
    all_armed: std::sync::atomic::AtomicBool,
    pre: Mutex<Vec<u8>>,
}

enum Delivery {
    Send,
    Buffer,
    Skip,
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl ConnectedReplica {
    /// The address INFO shows for the replica (announced, else seen).
    fn addr_ip(&self) -> String {
        self.announced_ip.read().clone().unwrap_or_else(|| {
            self.ip
                .map_or_else(|| "127.0.0.1".to_string(), |ip| ip.to_string())
        })
    }

    /// The replica's state for INFO: `wait_bgsave` until its full-sync
    /// snapshot has been taken and sent, as for a Redis replica that gets a
    /// diskless sync (it is in `wait_bgsave` for the whole transfer).
    pub fn state_name(&self) -> &'static str {
        if self.is_online() && !self.sending_snapshot.load(Ordering::Relaxed) {
            "online"
        } else {
            "wait_bgsave"
        }
    }

    /// False while the replica's full-sync snapshot is still being taken
    /// (Redis's `wait_bgsave`).
    pub fn is_online(&self) -> bool {
        self.full_sync
            .as_ref()
            .is_none_or(|cut| cut.all_armed.load(Ordering::Acquire))
    }

    /// What to do with bytes replicated by `shard` (None: unknown shard).
    fn delivery(&self, shard: Option<usize>) -> Delivery {
        let Some(cut) = &self.full_sync else {
            return Delivery::Send;
        };
        if cut.all_armed.load(Ordering::Acquire) {
            return Delivery::Send;
        }
        match shard {
            Some(i) if !cut.armed.get(i).is_some_and(|a| a.load(Ordering::Acquire)) => {
                Delivery::Skip
            }
            _ => Delivery::Buffer,
        }
    }

    /// Appends stream bytes; returns true when the caller must wake the
    /// writer (after releasing the backlog lock).
    fn append_pending(&self, bytes: &[u8]) -> bool {
        if self.overflowed.load(Ordering::Relaxed) {
            return false;
        }
        let mut pending = self.pending.lock();
        pending.extend_from_slice(bytes);
        // A slot migration's snapshot ahead of these bytes doesn't count:
        // Redis sends it on a channel of its own, which the limit doesn't
        // cover. It used to, so a migration of more than the limit (256 MB
        // by default) failed as soon as the first write after the snapshot
        // was queued, and failed again on every retry.
        let buffered = (pending.len() + self.inflight.load(Ordering::Relaxed))
            .saturating_sub(self.exempt_pending.load(Ordering::Relaxed))
            .saturating_sub(self.exempt_inflight.load(Ordering::Relaxed));
        if self.over_output_limit(buffered) {
            *pending = Vec::new();
            self.exempt_pending.store(0, Ordering::Relaxed);
            self.note_buffers(0);
            drop(pending);
            // Always wake, so the writer notices and drops the link.
            self.wake_queued.store(true, Ordering::Release);
            return true;
        }
        self.note_buffers(pending.capacity());
        drop(pending);
        !self.wake_queued.swap(true, Ordering::AcqRel)
    }

    /// Updates this replica's share of the bytes maxmemory leaves out
    /// (`pending_capacity` plus what the writer is still writing).
    fn note_buffers(&self, pending_capacity: usize) {
        let bytes = pending_capacity + self.inflight.load(Ordering::Relaxed);
        self.buffers_held.lock().set(bytes as i64);
        self.note_congestion(bytes);
    }

    /// Updates whether this replica holds writes back: congested from
    /// `repl-backpressure-threshold` buffered bytes until it drains to half
    /// (the gap keeps it from flapping on every append).
    fn note_congestion(&self, buffered: usize) {
        let threshold = REPL_BACKPRESSURE_THRESHOLD.load(Ordering::Relaxed) as usize;
        let congested = self.congested.load(Ordering::Relaxed);
        let now = if threshold == 0
            || self.overflowed.load(Ordering::Relaxed)
            || self.no_backpressure.load(Ordering::Relaxed)
        {
            false
        } else if congested {
            buffered > threshold / 2
        } else {
            buffered >= threshold
        };
        if now != congested
            && self
                .congested
                .compare_exchange(congested, now, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            if now {
                CONGESTED_REPLICAS.fetch_add(1, Ordering::AcqRel);
            } else {
                CONGESTED_REPLICAS.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    /// Buffers bytes that must follow the full-sync snapshot; returns true
    /// when this broke the output limit.
    fn append_pre(&self, cut: &FullSyncCut, bytes: &[u8]) -> bool {
        if self.overflowed.load(Ordering::Relaxed) {
            return false;
        }
        let mut pre = cut.pre.lock();
        pre.extend_from_slice(bytes);
        // A slot migration's writes during its snapshot: Redis's destination
        // reads them as they come (into its own buffer, see `asm`), so they
        // never count against the source's output limit.
        if self.no_backpressure.load(Ordering::Relaxed) {
            return false;
        }
        if self.over_output_limit(pre.len()) {
            *pre = Vec::new();
            self.note_congestion(0);
            return true;
        }
        self.note_congestion(pre.len());
        false
    }

    /// Checks `buffered` bytes against `client-output-buffer-limit replica`
    /// and marks the replica overflowed when it breaks the hard limit, or
    /// stays above the soft limit for the configured seconds.
    fn over_output_limit(&self, buffered: usize) -> bool {
        if buffered < OUTPUT_LIMIT_CHECK_MIN {
            if self.soft_since_ms.load(Ordering::Relaxed) != 0 {
                self.soft_since_ms.store(0, Ordering::Relaxed);
            }
            return false;
        }
        #[cfg(test)]
        if let Some(limit) = TEST_REPLICA_LIMIT.with(|l| l.get()) {
            return self.over_limit(buffered, limit);
        }
        let limit = crate::connection::get_client_output_buffer_limit(
            crate::connection::ClientClass::Replica,
        );
        self.over_limit(buffered, limit)
    }

    fn over_limit(&self, buffered: usize, limit: crate::connection::BufferLimit) -> bool {
        let used = buffered as u64;
        let over = if limit.hard_limit > 0 && used >= limit.hard_limit {
            true
        } else if limit.soft_limit > 0 && used >= limit.soft_limit {
            let now = limit_clock_ms();
            let since = self.soft_since_ms.load(Ordering::Relaxed);
            if since == 0 {
                self.soft_since_ms.store(now, Ordering::Relaxed);
                limit.soft_seconds == 0
            } else {
                now.saturating_sub(since) >= limit.soft_seconds.saturating_mul(1000)
            }
        } else {
            if self.soft_since_ms.load(Ordering::Relaxed) != 0 {
                self.soft_since_ms.store(0, Ordering::Relaxed);
            }
            false
        };
        if over {
            self.overflowed.store(true, Ordering::Release);
        }
        over
    }

    /// Lets `drop_link` shut down `fd`. Call `detach_fd` before the
    /// socket closes, so a reused fd number is never shut down.
    pub fn attach_fd(&self, fd: i32) {
        let mut slot = self.conn_fd.lock();
        *slot = Some(fd);
        if self.is_overflowed() || self.is_disconnected() {
            // SAFETY: shutdown(2) takes no pointers. `fd` is the live socket being
            // attached, and we hold the `conn_fd` lock that `detach_fd` takes before the
            // socket closes.
            unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
        }
    }

    pub fn detach_fd(&self) {
        *self.conn_fd.lock() = None;
        // The link is gone: whatever is still buffered will never drain,
        // so it must not keep holding writes back (`Drop` does the same,
        // but something may still hold the replica for a while).
        self.release_congestion();
    }

    /// Stops counting this replica as congested.
    fn release_congestion(&self) {
        if self.congested.swap(false, Ordering::AcqRel) {
            CONGESTED_REPLICAS.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Shuts the replica's socket down; its writer and reader then fail
    /// and the replica reconnects.
    pub fn drop_link(&self) {
        if let Some(fd) = *self.conn_fd.lock() {
            // SAFETY: shutdown(2) takes no pointers. The `conn_fd` lock is held for the
            // call and the owner runs `detach_fd` under it before closing the socket, so
            // `fd` is still open and not a reused number.
            unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
        }
    }

    /// True once the replica broke its output buffer limit.
    pub fn is_overflowed(&self) -> bool {
        self.overflowed.load(Ordering::Acquire)
    }

    /// True once `ReplicationHub::disconnect_replicas` dropped the replica.
    pub fn is_disconnected(&self) -> bool {
        self.disconnected.load(Ordering::Acquire)
    }

    /// Drops the link so the replica reconnects (and learns our new
    /// history); wakes the writer so it exits even before it has the fd.
    pub fn disconnect(&self) {
        self.disconnected.store(true, Ordering::Release);
        self.drop_link();
        let _ = self.sender.send(Vec::new());
    }

    /// Takes everything appended so far. The writer task calls this on each
    /// wakeup; an empty result just means a coalesced wakeup. The taken
    /// bytes count against the output limit until `finish_write`.
    pub fn take_pending(&self) -> Vec<u8> {
        // Clear the flag first: an append racing with the take then either
        // lands in this batch or queues a new wakeup.
        self.wake_queued.store(false, Ordering::Release);
        let mut pending = self.pending.lock();
        let data = std::mem::take(&mut *pending);
        self.inflight.store(data.len(), Ordering::Relaxed);
        self.exempt_inflight.store(
            self.exempt_pending.swap(0, Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.note_buffers(0);
        data
    }

    /// Queues `bytes` for the writer and wakes it (outside the replication
    /// stream: the caller orders them itself).
    pub fn send_bytes(&self, bytes: &[u8]) {
        if self.append_pending(bytes) {
            let _ = self.sender.send(Vec::new());
        }
    }

    /// [`Self::send_bytes`] without the output buffer limit: a slot
    /// migration's snapshot (Redis sends it on its own channel, which the
    /// limit doesn't cover).
    pub fn send_bytes_unlimited(&self, bytes: &[u8]) {
        if self.overflowed.load(Ordering::Relaxed) {
            return;
        }
        let mut pending = self.pending.lock();
        pending.extend_from_slice(bytes);
        self.exempt_pending
            .fetch_add(bytes.len(), Ordering::Relaxed);
        self.note_buffers(pending.capacity());
        drop(pending);
        if !self.wake_queued.swap(true, Ordering::AcqRel) {
            let _ = self.sender.send(Vec::new());
        }
    }

    /// Bytes of a slot migration's snapshot ([`Self::send_bytes_unlimited`])
    /// queued or being written: its source takes no more from the shards
    /// while this is high.
    pub fn snapshot_bytes_queued(&self) -> usize {
        self.exempt_pending.load(Ordering::Relaxed) + self.exempt_inflight.load(Ordering::Relaxed)
    }

    /// Bytes queued or being written.
    pub fn buffered_bytes(&self) -> usize {
        self.pending.lock().len() + self.inflight.load(Ordering::Relaxed)
    }

    /// Whether bytes are queued or being written.
    pub fn has_pending(&self) -> bool {
        !self.pending.lock().is_empty() || self.inflight.load(Ordering::Relaxed) > 0
    }

    /// The writer finished writing the batch from `take_pending`.
    pub fn finish_write(&self) {
        let pending = self.pending.lock();
        self.inflight.store(0, Ordering::Relaxed);
        self.exempt_inflight.store(0, Ordering::Relaxed);
        self.note_buffers(pending.capacity());
    }
}

impl Drop for ConnectedReplica {
    fn drop(&mut self) {
        // A congested replica that goes away holds writes back no more.
        self.release_congestion();
    }
}

pub struct ShardReplicaFlow {
    pub client_id: u64,
    pub shard_id: usize,
    pub sender: flume::Sender<Vec<u8>>,
    /// The flow's socket, shut down if it falls too far behind. Cleared
    /// before the socket closes so a reused fd is never shut down.
    fd: Mutex<Option<i32>>,
    pub lsn: AtomicU64,
    pub ack_lsn: AtomicU64,
}

impl ShardReplicaFlow {
    /// Forgets the socket; called before it closes.
    pub fn detach_fd(&self) {
        *self.fd.lock() = None;
    }

    fn drop_link(&self) {
        if let Some(fd) = *self.fd.lock() {
            // SAFETY: shutdown(2) takes no pointers. The `fd` lock is held for the call
            // and `detach_fd` clears it under the same lock before the socket closes.
            unsafe { libc::shutdown(fd, libc::SHUT_RDWR) };
        }
    }
}

pub struct ReplicationBacklog {
    pub buffer: Vec<u8>,
    pub write_idx: usize,
    pub len: usize,
    pub max_size: usize,
    pub first_byte_offset: u64,
    pub stream_db: usize,
    /// An EXEC's block in the stream (see `TxStreamBlock`).
    pub tx_block: TxBlockState,
}

/// Where an EXEC's `MULTI` ... `EXEC` block stands in the stream. `MULTI`
/// goes out lazily, ahead of the first byte the block streams (and of its
/// SELECT), so a transaction that streams nothing sends nothing, as Redis's.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum TxBlockState {
    #[default]
    None,
    /// Begun; `MULTI` not sent yet.
    Pending,
    /// `MULTI` sent; `EXEC` due at the end.
    Open,
}

impl ReplicationBacklog {
    pub fn new(max_size: usize) -> Self {
        Self {
            buffer: Vec::new(),
            write_idx: 0,
            len: 0,
            max_size,
            first_byte_offset: 1,
            stream_db: 0,
            tx_block: TxBlockState::None,
        }
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Drops the history; the next byte appended has offset
    /// `current_master_offset + 1`.
    pub fn clear(&mut self, current_master_offset: u64) {
        if self.buffer.len() < self.max_size {
            self.buffer.clear();
        }
        self.write_idx = 0;
        self.len = 0;
        self.first_byte_offset = current_master_offset + 1;
        self.stream_db = 0;
    }

    pub fn append(&mut self, data: &[u8], current_master_offset: u64) {
        let n = data.len();
        if n == 0 {
            return;
        }
        if self.buffer.len() < self.max_size {
            if self.len + n <= self.max_size {
                self.buffer.extend_from_slice(data);
                self.len += n;
                self.write_idx = self.len % self.max_size;
                self.first_byte_offset = current_master_offset.saturating_sub(self.len as u64) + 1;
                return;
            }
            self.buffer.resize(self.max_size, 0);
        }
        if n >= self.max_size {
            let slice = &data[n - self.max_size..];
            self.buffer[..self.max_size].copy_from_slice(slice);
            self.write_idx = 0;
            self.len = self.max_size;
            self.first_byte_offset = current_master_offset.saturating_sub(self.max_size as u64) + 1;
            return;
        }

        let first_chunk = (self.max_size - self.write_idx).min(n);
        self.buffer[self.write_idx..self.write_idx + first_chunk]
            .copy_from_slice(&data[..first_chunk]);
        let second_chunk = n - first_chunk;
        if second_chunk > 0 {
            self.buffer[..second_chunk].copy_from_slice(&data[first_chunk..]);
        }
        self.write_idx = (self.write_idx + n) % self.max_size;
        self.len = (self.len + n).min(self.max_size);
        self.first_byte_offset = current_master_offset.saturating_sub(self.len as u64) + 1;
    }

    /// Changes the capacity to `new_size` bytes, keeping the most recent
    /// history that fits.
    pub fn resize(&mut self, new_size: usize) {
        let new_size = new_size.max(1);
        if new_size == self.max_size {
            return;
        }
        if self.len == 0 {
            if !self.buffer.is_empty() {
                self.buffer.resize(new_size, 0);
                self.buffer.shrink_to_fit();
            }
            self.write_idx = 0;
            self.max_size = new_size;
            return;
        }
        let keep = self.len.min(new_size);
        let mut buffer = vec![0u8; new_size];
        let start = (self.write_idx + self.max_size - keep) % self.max_size;
        let first = (self.max_size - start).min(keep);
        buffer[..first].copy_from_slice(&self.buffer[start..start + first]);
        buffer[first..keep].copy_from_slice(&self.buffer[..keep - first]);
        self.first_byte_offset += (self.len - keep) as u64;
        self.buffer = buffer;
        self.write_idx = keep % new_size;
        self.len = keep;
        self.max_size = new_size;
    }

    pub fn can_partial_sync(&self, target_offset: u64, current_master_offset: u64) -> bool {
        if target_offset > current_master_offset + 1 {
            return false;
        }
        if self.len == 0 {
            return target_offset == current_master_offset + 1;
        }
        target_offset >= self.first_byte_offset
    }

    pub fn get_diff(&self, target_offset: u64, current_master_offset: u64) -> Option<Vec<u8>> {
        if !self.can_partial_sync(target_offset, current_master_offset) {
            return None;
        }
        if target_offset == current_master_offset + 1 {
            return Some(Vec::new());
        }
        let diff_len = (current_master_offset + 1 - target_offset) as usize;
        if diff_len > self.len {
            return None;
        }
        let mut out = vec![0u8; diff_len];
        let read_start = (self.write_idx + self.max_size - diff_len) % self.max_size;
        let first_chunk = (self.max_size - read_start).min(diff_len);
        out[..first_chunk].copy_from_slice(&self.buffer[read_start..read_start + first_chunk]);
        let second_chunk = diff_len - first_chunk;
        if second_chunk > 0 {
            out[first_chunk..].copy_from_slice(&self.buffer[..second_chunk]);
        }
        Some(out)
    }
}

pub struct ReplicationHub {
    pub port: u16,
    pub role: RwLock<ReplicationRole>,
    /// Ids of this server's replication history. Changed only under the
    /// backlog lock, so they always describe `master_repl_offset` and the
    /// backlog consistently.
    ids: RwLock<ReplIds>,
    /// Offset of the last byte of our replication stream. A replica's is
    /// its master's offset: it counts every byte of the master's stream it
    /// processed (and fed to its own backlog and sub-replicas).
    pub master_repl_offset: AtomicU64,
    pub is_slave_atomic: std::sync::atomic::AtomicBool,
    pub has_replicas: std::sync::atomic::AtomicBool,
    pub backlog_active: std::sync::atomic::AtomicBool,
    pub replication_active: std::sync::atomic::AtomicBool,
    pub backlog: RwLock<ReplicationBacklog>,
    pub replicas: RwLock<HashMap<u64, Arc<ConnectedReplica>>>,
    pub cancel_sync: RwLock<Option<flume::Sender<()>>>,
    pub shard_flows: RwLock<HashMap<usize, HashMap<u64, Arc<ShardReplicaFlow>>>>,
    pub has_shard_flows: std::sync::atomic::AtomicBool,
    /// Replica offsets `[lo, hi)` from which a partial resync would be
    /// wrong: a full-synced replica got the bytes in that range in another
    /// order than the backlog holds them (see `finish_full_sync`).
    psync_holes: Mutex<Vec<(u64, u64)>>,
    /// Socket of the running replica worker's master link, so `stop_sync`
    /// can interrupt a worker parked in a read.
    sync_conn: Mutex<Option<std::os::unix::io::RawFd>>,
    /// Closed when the latest replica worker exits; the next worker waits
    /// on it so two workers never apply changes or update the offset at
    /// the same time.
    worker_exit: Mutex<Option<flume::Receiver<()>>>,
    /// Set while this server loads a master's full-sync RDB.
    loading: AtomicBool,
    /// Set while this server loads its RDB / AOF at startup (see
    /// [`begin_startup_loading`]).
    startup_loading: AtomicBool,
    /// Set while this server loads a master's full-sync RDB asynchronously
    /// (see [`async_load_wanted`]): `INFO` shows `async_loading:1`, the old
    /// dataset is served, and only [`refused_during_async_load`]-style
    /// commands get `-LOADING`.
    async_loading: AtomicBool,
    /// Replica full-sync snapshots being sent ([`SnapshotSending`]).
    snapshots_sending: std::sync::atomic::AtomicUsize,
    /// Atomic slot migrations this master sends (see
    /// [`ReplicationHub::register_migration`]): streams like a replica's,
    /// that no replica count, WAIT or INFO sees.
    migrations: RwLock<HashMap<u64, Arc<ConnectedReplica>>>,
    has_migrations: AtomicBool,
    /// Address details a connection reported before its PSYNC registered
    /// it as a replica (REPLCONF listening-port comes first), by client id.
    pending_peers: Mutex<HashMap<u64, PendingPeer>>,
    /// Dual-channel full syncs whose stream no main connection took yet,
    /// by RDB channel client id.
    rdb_claims: Mutex<HashMap<u64, RdbChannelClaim>>,
    /// When the last replica disconnected (unix seconds), 0 while replicas
    /// are connected or before the first one: `repl-backlog-ttl` counts
    /// from it.
    no_replicas_since: AtomicU64,
    /// Redis's cached master: while set, a replica asks its master for a
    /// partial resync of our history (`ids.replid`, `master_repl_offset`);
    /// otherwise it asks for a full resync.
    cached_master: AtomicBool,
    /// A sync with the current master completed (full, or a partial one
    /// continuing our history) since it became our master, or our data was
    /// loaded at startup as its replica. Until then our dataset may be
    /// another master's (a demoted master, or a replica moved to another
    /// shard): it is not this master's data, so we report no offset and
    /// must not win an election for its slots.
    synced_current_master: AtomicBool,
    /// One token, held by a replica's worker while it applies and feeds a
    /// batch of its master's stream, and by a full sync or save on a
    /// replica while it snapshots: the snapshot then matches one offset of
    /// the stream exactly.
    apply_token: std::sync::Arc<crate::mailbox::AsyncToken>,
    /// Replicated batches sent to this server's shards and not applied yet
    /// (see `Router::send_replica_batch`): the stream loop reads on while
    /// they apply, so whoever takes the apply token for a snapshot waits
    /// for them too.
    pub replica_batches_in_flight: std::sync::atomic::AtomicUsize,
    /// Held by an EXEC while its `MULTI` ... `EXEC` block is open in the
    /// stream, so blocks never nest (see [`Self::lock_tx_stream`]).
    tx_stream_token: std::sync::Arc<crate::mailbox::AsyncToken>,
    /// A task sends `repl-ping-replica-period` PINGs to the replicas.
    pinger_running: AtomicBool,
    /// Selected DB index of the replication stream from our master. Preserved
    /// across partial resynchronizations (`+CONTINUE`), like Redis's
    /// `cached_primary->db`, and reset to `repl-stream-db` (default 0) on full
    /// resynchronization.
    pub replica_selected_db: std::sync::atomic::AtomicUsize,
    /// `replica-priority` / `slave-priority` (default 100; 0 = never promote).
    pub replica_priority: AtomicU64,
    /// `replica-announce-ip` / `slave-announce-ip` sent in `REPLCONF ip-address`.
    pub announce_ip: RwLock<Option<String>>,
    /// `replica-announce-port` / `slave-announce-port` sent in `REPLCONF listening-port` when non-zero.
    pub announce_port: AtomicU16,
    /// Unix timestamp (seconds) of the last successful read from our master (0 if never).
    pub last_master_io_secs: AtomicU64,
    /// Redis 8.2's master link counters (INFO replication): when the link
    /// to the master last went down (unix ms, 0 while up or never up),
    /// the down time accumulated before that, and the connection attempts
    /// since the link was last up and since REPLICAOF named this master.
    link_down_since_ms: AtomicU64,
    total_disconnect_ms: AtomicU64,
    current_sync_attempts: AtomicU64,
    total_sync_attempts: AtomicU64,
    /// Bytes read from our master and not applied yet: INFO's
    /// `slave_read_repl_offset` is `slave_repl_offset` plus these.
    pub master_read_ahead: AtomicU64,
    /// What the replica worker's link is doing while not up (a `LINK_*`),
    /// for ROLE.
    pub link_phase: std::sync::atomic::AtomicU8,
    /// The coordinated failover (FAILOVER command) under way, if any.
    failover: Mutex<Failover>,
    /// A master restarted from its RDB with no replica back yet: its
    /// backlog is released after `RESTART_BACKLOG_GRACE_SECS` (see
    /// `release_idle_backlog`).
    restart_grace: AtomicBool,
    /// Set while a failover has turned us into the target's replica: the
    /// replica worker then sends `PSYNC <replid> <offset> FAILOVER`.
    failover_in_progress: AtomicBool,
}

/// Holds `ReplicationHub::apply_token` (or the tx stream token) until
/// dropped.
pub struct ApplyGuard(std::sync::Arc<crate::mailbox::AsyncToken>);

impl Drop for ApplyGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// `repl-backlog-ttl`: seconds without replicas after which a master drops
/// its backlog (0: never), so a replica returning after that full-syncs.
pub static REPL_BACKLOG_TTL: AtomicU64 = AtomicU64::new(3600);

/// After a restart from an RDB, how long (seconds, at most
/// `repl-backlog-ttl`) a master keeps its backlog for replicas to come
/// back to. Shorter than Redis's (which waits repl-backlog-ttl, an hour by
/// default): feeding it costs rudis much more (see `release_idle_backlog`),
/// and a server that never had replicas would pay that for an hour after
/// every restart. Replicas reconnect within seconds.
pub const RESTART_BACKLOG_GRACE_SECS: u64 = 60;

/// `repl-ping-replica-period`: a master PINGs its replicas this often
/// (seconds), through the replication stream like Redis.
pub static REPL_PING_PERIOD: AtomicU64 = AtomicU64::new(10);

/// A replica's link phases before it is up, shown by ROLE as Redis's
/// replication states: connecting (TCP connect), handshake (PING, AUTH,
/// REPLCONF, PSYNC) and sync (receiving the RDB).
pub const LINK_CONNECTING: u8 = 0;
pub const LINK_HANDSHAKE: u8 = 1;
pub const LINK_SYNC: u8 = 2;

/// ROLE's state of a replica's link to its master.
fn link_state_name(up: bool, phase: u8) -> &'static str {
    if up {
        return "connected";
    }
    match phase {
        LINK_HANDSHAKE => "handshake",
        LINK_SYNC => "sync",
        _ => "connecting",
    }
}

/// `repl-timeout` (seconds): a replica that hears nothing from its master
/// for this long (no data, no PING) drops the link and reconnects, and a
/// master drops a replica that has not acked for this long. Without it a
/// master or replica that vanished without closing the connection (host
/// down, network partition) kept the link "up" until TCP gave up, which
/// can take hours.
pub static REPL_TIMEOUT_SECS: AtomicU64 = AtomicU64::new(60);

/// `repl-diskless-sync-delay` (seconds): a master waits this long before
/// it starts a full sync for a replica. Redis waits for more replicas to
/// share one snapshot; rudis builds one per replica, so the default is 0
/// (Redis's is 5), but tests and operators use it to space out syncs.
pub static REPL_DISKLESS_SYNC_DELAY: AtomicU64 = AtomicU64::new(0);

/// `repl-diskless-load` values, in [`REPL_DISKLESS_LOAD_NAMES`] order. A
/// rudis replica always receives the RDB into a temp file first; only
/// `swapdb` changes anything: see [`async_load_wanted`].
pub const REPL_DISKLESS_LOAD_SWAPDB: u8 = 2;
pub const REPL_DISKLESS_LOAD_NAMES: [&str; 5] = [
    "disabled",
    "on-empty-db",
    "swapdb",
    "flush-before-load",
    "flushdb",
];
pub static REPL_DISKLESS_LOAD: AtomicU8 = AtomicU8::new(0);

/// Parses a `repl-diskless-load` value into its index.
pub fn parse_repl_diskless_load(val: &str) -> Result<u8, String> {
    REPL_DISKLESS_LOAD_NAMES
        .iter()
        .position(|n| n.eq_ignore_ascii_case(val))
        .map(|i| i as u8)
        .ok_or_else(|| "argument(s) must be one of the following: disabled, on-empty-db, swapdb, flush-before-load, flushdb".to_string())
}

/// The current `repl-diskless-load` value.
pub fn repl_diskless_load_name() -> &'static str {
    REPL_DISKLESS_LOAD_NAMES
        [REPL_DISKLESS_LOAD.load(Ordering::Relaxed) as usize % REPL_DISKLESS_LOAD_NAMES.len()]
}

/// Whether a full sync from a master whose replication id is `master_replid`
/// loads asynchronously (Redis's `async_loading`): the old dataset keeps
/// being served until the new one is loaded, then they are swapped. Like
/// Redis, only with `repl-diskless-load swapdb` and when the master's id is
/// ours, i.e. the old dataset is an earlier point of the same history (the
/// master's backlog no longer covered us); a replica of a new master must
/// not serve data from another history meanwhile.
fn async_load_wanted(our_replid: &str, master_replid: &str) -> bool {
    REPL_DISKLESS_LOAD.load(Ordering::Relaxed) == REPL_DISKLESS_LOAD_SWAPDB
        && our_replid == master_replid
}

/// Whether a (not asynchronous) full sync is loading from the moment the
/// RDB starts arriving: a Redis replica with `repl-diskless-load` `swapdb`,
/// `flush-before-load` or `flushdb` loads straight from the socket, so it
/// reports `loading:1` (and answers `-LOADING`) during the transfer. Rudis
/// receives into a temp file either way and keeps the old dataset until
/// the load, so a transfer that breaks off leaves it exposed again, as
/// Redis's swapdb does. With `on-empty-db` the transfer is diskless only on
/// an empty dataset, which has nothing to serve meanwhile.
fn loading_while_receiving() -> bool {
    matches!(
        REPL_DISKLESS_LOAD.load(Ordering::Relaxed),
        REPL_DISKLESS_LOAD_SWAPDB..=4
    )
}

pub(crate) fn repl_timeout() -> std::time::Duration {
    std::time::Duration::from_secs(REPL_TIMEOUT_SECS.load(Ordering::Relaxed).max(1))
}

/// Runs `fut` (a read from the master) until it ends or `repl-timeout`
/// passes without it ending: None then. The timeout is read again as it
/// runs, as Redis's cron does, so a `CONFIG SET repl-timeout` applies to a
/// read already waiting (it used to apply only from the next read: a
/// replica waiting on a stalled master kept the old timeout, 60 s by
/// default).
async fn within_repl_timeout<F: std::future::Future>(fut: F) -> Option<F::Output> {
    let start = std::time::Instant::now();
    let expired = async {
        loop {
            let left = repl_timeout().saturating_sub(start.elapsed());
            if left.is_zero() {
                return;
            }
            monoio::time::sleep(left.min(std::time::Duration::from_millis(250))).await;
        }
    };
    let fut = std::pin::pin!(fut);
    let expired = std::pin::pin!(expired);
    monoio::select! {
        out = fut => Some(out),
        _ = expired => None,
    }
}

/// One read from the master, failing with `TimedOut` after `repl-timeout`
/// without data. On a timeout `buf` is left empty: the caller reconnects.
/// How much a replica reads of its master's stream at once (see
/// [`read_stream_into`]).
const STREAM_READ_BYTES: usize = 4 << 20;

/// Reads more of the master's stream onto the end of `buf` (up to
/// [`STREAM_READ_BYTES`]), within `repl-timeout`. A timeout loses `buf`,
/// but the link is dropped then anyway.
async fn read_stream_into<R: monoio::io::AsyncReadRent>(
    stream: &mut R,
    buf: &mut bytes::BytesMut,
) -> std::io::Result<usize> {
    use monoio::buf::IoBufMut;
    buf.reserve(STREAM_READ_BYTES);
    let (len, cap) = (buf.len(), buf.capacity());
    let owned = std::mem::take(buf);
    match within_repl_timeout(stream.read(owned.slice_mut(len..cap))).await {
        Some((res, slice)) => {
            *buf = slice.into_inner();
            res
        }
        None => Err(std::io::ErrorKind::TimedOut.into()),
    }
}

/// How many bytes at the start of `buf` are complete commands of a
/// master's stream (arrays of bulk strings), stopping before a `MULTI`
/// block whose `EXEC` hasn't arrived (see [`take_tx_block`]). None if the
/// stream holds anything else, for the caller to handle the slow way.
fn complete_stream_prefix(buf: &[u8]) -> Option<usize> {
    // One command's length, Ok(None) if incomplete.
    fn frame(buf: &[u8]) -> Result<Option<usize>, ()> {
        fn line(buf: &[u8], at: usize, tag: u8) -> Result<Option<(usize, usize)>, ()> {
            if at >= buf.len() {
                return Ok(None);
            }
            if buf[at] != tag {
                return Err(());
            }
            let Some(nl) = buf[at..].iter().position(|&b| b == b'\n') else {
                return Ok(None);
            };
            let end = at + nl;
            if end == at + 1 || buf[end - 1] != b'\r' {
                return Err(());
            }
            let n = std::str::from_utf8(&buf[at + 1..end - 1])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or(())?;
            Ok(Some((n, end + 1)))
        }
        let Some((argc, mut at)) = line(buf, 0, b'*')? else {
            return Ok(None);
        };
        for _ in 0..argc {
            let Some((len, data)) = line(buf, at, b'$')? else {
                return Ok(None);
            };
            if buf.len() < data + len + 2 {
                return Ok(None);
            }
            if &buf[data + len..data + len + 2] != b"\r\n" {
                return Err(());
            }
            at = data + len + 2;
        }
        Ok(Some(at))
    }
    let is = |f: &[u8], name: &[u8]| {
        f.len() == 4 + 1 + name.len().to_string().len() + 2 + name.len() + 2
            && f.starts_with(b"*1\r\n$")
            && f[f.len() - 2 - name.len()..f.len() - 2].eq_ignore_ascii_case(name)
    };
    let mut done = 0;
    while done < buf.len() {
        let Some(n) = frame(&buf[done..]).ok()? else {
            break;
        };
        if is(&buf[done..done + n], b"MULTI") {
            // The whole block or nothing.
            let mut at = done + n;
            loop {
                let Some(m) = frame(&buf[at..]).ok()? else {
                    return Some(done);
                };
                let f = &buf[at..at + m];
                at += m;
                if is(f, b"EXEC") {
                    break;
                }
            }
            done = at;
        } else {
            done += n;
        }
    }
    Some(done)
}

/// Replicated batches a replica keeps in flight to its shards before it
/// waits for the oldest (each is one read of the stream).
const MAX_REPLICA_BATCHES_IN_FLIGHT: usize = 8;

/// A replica's batches sent to its shards and not known applied yet, in
/// stream order, each with the offset it completes. Shared by the stream
/// loop and the periodic ack (which acks what finished meanwhile, so an
/// idle stream doesn't leave the acked offset behind).
#[derive(Default)]
struct ReplicaBatches {
    queue:
        std::cell::RefCell<std::collections::VecDeque<(crate::router::ReplicaBatchInFlight, u64)>>,
    /// The stream loop waits for a batch it took off the queue: the ones
    /// behind it must not be acked before it.
    waiting: std::cell::Cell<bool>,
}

impl ReplicaBatches {
    fn len(&self) -> usize {
        self.queue.borrow().len()
    }

    fn push(&self, b: crate::router::ReplicaBatchInFlight, off: u64) {
        self.queue.borrow_mut().push_back((b, off));
    }

    /// Acks the batches at the front that finished, without waiting.
    fn reap(&self, applied: &std::cell::Cell<u64>) {
        if self.waiting.get() {
            return;
        }
        let mut q = self.queue.borrow_mut();
        while let Some((b, off)) = q.front_mut() {
            if !b.is_done() {
                break;
            }
            applied.set(*off);
            q.pop_front();
        }
    }

    /// Waits for the oldest batches until at most `keep` are in flight,
    /// acking each one's offset.
    async fn wait_until(&self, keep: usize, applied: &std::cell::Cell<u64>) {
        loop {
            let next = {
                let mut q = self.queue.borrow_mut();
                if q.len() <= keep {
                    break;
                }
                q.pop_front()
            };
            let Some((b, off)) = next else { break };
            self.waiting.set(true);
            b.wait().await;
            applied.set(off);
            self.waiting.set(false);
        }
    }
}

/// Waits for every batch in flight, acking each one's offset.
async fn drain_replica_batches(in_flight: &ReplicaBatches, applied: &std::cell::Cell<u64>) {
    in_flight.wait_until(0, applied).await;
}

/// Whether `buf` starts with a `MULTI` command (any case).
fn starts_with_multi(buf: &[u8]) -> bool {
    const HEAD: &[u8] = b"*1\r\n$5\r\n";
    buf.len() >= HEAD.len() + 5
        && buf.starts_with(HEAD)
        && buf[HEAD.len()..HEAD.len() + 5].eq_ignore_ascii_case(b"MULTI")
}

/// A complete `MULTI` ... `EXEC` block taken off a replica's stream.
struct TxBlock {
    /// The commands in between (PINGs and REPLCONFs left out).
    cmds: Vec<crate::resp::Command>,
    /// The block's length in the stream, `MULTI` and `EXEC` included.
    len: usize,
    /// A `REPLCONF GETACK` came inside it: ack once it is applied.
    getack: bool,
}

/// Takes the `MULTI` ... `EXEC` block `buf` starts with, if all of it is
/// there (`Ok(None)` leaves `buf` untouched); an error for bytes that
/// don't parse.
fn take_tx_block(buf: &mut bytes::BytesMut) -> Result<Option<TxBlock>, ()> {
    let mut probe = buf.clone();
    let start = probe.len();
    match crate::resp::parse_command_trusted(&mut probe) {
        Ok(Some(crate::resp::Command::Multi)) => {}
        Ok(None) => return Ok(None),
        _ => return Err(()),
    }
    let mut cmds = Vec::new();
    let mut getack = false;
    loop {
        match crate::resp::parse_command_trusted(&mut probe) {
            Ok(Some(crate::resp::Command::Exec)) => break,
            Ok(Some(crate::resp::Command::Ping(_))) => {}
            Ok(Some(crate::resp::Command::Replconf(args))) => {
                getack |= args.len() >= 2 && args[0].eq_ignore_ascii_case(b"getack");
            }
            Ok(Some(cmd)) => cmds.push(cmd),
            Ok(None) => return Ok(None),
            Err(_) => return Err(()),
        }
    }
    let len = start - probe.len();
    bytes::Buf::advance(buf, len);
    Ok(Some(TxBlock { cmds, len, getack }))
}

async fn read_from_master<R: monoio::io::AsyncReadRent>(
    stream: &mut R,
    buf: &mut Vec<u8>,
) -> std::io::Result<usize> {
    match within_repl_timeout(stream.read(std::mem::take(buf))).await {
        Some((res, returned)) => {
            *buf = returned;
            res
        }
        None => Err(std::io::ErrorKind::TimedOut.into()),
    }
}

#[cfg(test)]
async fn read_within<R: monoio::io::AsyncReadRent>(
    stream: &mut R,
    buf: &mut Vec<u8>,
    timeout: std::time::Duration,
) -> std::io::Result<usize> {
    match monoio::time::timeout(timeout, stream.read(std::mem::take(buf))).await {
        Ok((res, returned)) => {
            *buf = returned;
            res
        }
        Err(_) => Err(std::io::ErrorKind::TimedOut.into()),
    }
}

fn log_bulk_timeout() {
    crate::log_warning!(
        "Timeout receiving bulk data from MASTER... If the problem persists try to set the 'repl-timeout' parameter in redis.conf to a larger value."
    );
}

fn is_timeout<T>(res: &std::io::Result<T>) -> bool {
    matches!(res, Err(e) if e.kind() == std::io::ErrorKind::TimedOut)
}

/// See `ReplicationHub::pending_peers`.
#[derive(Default, Clone)]
struct PendingPeer {
    port: u16,
    ip: Option<std::net::IpAddr>,
    announced_ip: Option<String>,
    /// It sent `REPLCONF capa eof`: it takes streamed (`$EOF:`) full syncs.
    capa_eof: bool,
    /// It sent `REPLCONF capa dual-channel` (see [`dual_channel_replication`]).
    capa_dual: bool,
    /// It sent `REPLCONF rdb-channel 1`: its PSYNC asks for the RDB only.
    rdb_channel: bool,
    /// It sent `REPLCONF rdb-client-id <id>`: its PSYNC takes the stream
    /// of the RDB channel `<id>`'s full sync.
    rdb_client_id: Option<u64>,
}

/// `dual-channel-replication-enabled` (as in Valkey), also named
/// `repl-rdb-channel` (as in Redis 8): a full sync sends the RDB over a
/// second connection while the stream after it flows over the main one,
/// buffered by the replica, so the master doesn't hold it for the whole
/// transfer and load (which overran `client-output-buffer-limit replica`
/// under heavy writes). Both sides must have it on, and the master
/// `repl-diskless-sync` too. Off by default, unlike Redis 8's (see
/// docs/differences.md).
static DUAL_CHANNEL: AtomicBool = AtomicBool::new(false);

/// `repl-diskless-sync` (default yes). Rudis always streams a full sync to
/// the replica's socket; as in Redis, `no` only turns off the RDB channel.
pub static REPL_DISKLESS_SYNC: AtomicBool = AtomicBool::new(true);

pub fn set_dual_channel_replication(on: bool) {
    DUAL_CHANNEL.store(on, Ordering::Relaxed);
}

pub fn dual_channel_replication() -> bool {
    DUAL_CHANNEL.load(Ordering::Relaxed)
}

/// A dual-channel full sync's stream, waiting for the replica's main
/// connection to take it (see `ReplicationHub::offer_rdb_claim`).
pub struct RdbChannelClaim {
    /// Registered under the RDB channel's client id; its buffered stream
    /// starts right after the snapshot.
    pub rep: Arc<ConnectedReplica>,
    /// Its writer wakeups.
    pub wakeups: flume::Receiver<Vec<u8>>,
    pub replid: String,
    /// Stream bytes before the replica's first ones in `rep`'s buffer.
    pub pre: Vec<u8>,
}

/// Bound on `pending_peers`, which only clients that never send PSYNC
/// leave entries in.
const MAX_PENDING_PEERS: usize = 4096;

/// The PING a master sends its replicas every `repl-ping-replica-period`.
const REPL_PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

impl ReplicationHub {
    pub fn new(port: u16) -> Self {
        Self {
            port,
            role: RwLock::new(ReplicationRole::Master),
            ids: RwLock::new(ReplIds {
                replid: new_replid(),
                replid2: NULL_REPLID.to_string(),
                second_offset: -1,
            }),
            master_repl_offset: AtomicU64::new(0),
            is_slave_atomic: std::sync::atomic::AtomicBool::new(false),
            has_replicas: std::sync::atomic::AtomicBool::new(false),
            backlog_active: std::sync::atomic::AtomicBool::new(true),
            replication_active: std::sync::atomic::AtomicBool::new(false),
            backlog: RwLock::new(ReplicationBacklog::new(repl_backlog_size())),
            replicas: RwLock::new(HashMap::new()),
            cancel_sync: RwLock::new(None),
            shard_flows: RwLock::new(HashMap::new()),
            has_shard_flows: std::sync::atomic::AtomicBool::new(false),
            psync_holes: Mutex::new(Vec::new()),
            loading: AtomicBool::new(false),
            startup_loading: AtomicBool::new(false),
            async_loading: AtomicBool::new(false),
            snapshots_sending: std::sync::atomic::AtomicUsize::new(0),
            migrations: RwLock::new(HashMap::new()),
            has_migrations: AtomicBool::new(false),
            sync_conn: Mutex::new(None),
            worker_exit: Mutex::new(None),
            pending_peers: Mutex::new(HashMap::new()),
            rdb_claims: Mutex::new(HashMap::new()),
            no_replicas_since: AtomicU64::new(0),
            cached_master: AtomicBool::new(false),
            synced_current_master: AtomicBool::new(false),
            apply_token: std::sync::Arc::new(crate::mailbox::AsyncToken::new()),
            replica_batches_in_flight: std::sync::atomic::AtomicUsize::new(0),
            tx_stream_token: std::sync::Arc::new(crate::mailbox::AsyncToken::new()),
            pinger_running: AtomicBool::new(false),
            replica_selected_db: std::sync::atomic::AtomicUsize::new(0),
            replica_priority: AtomicU64::new(100),
            announce_ip: RwLock::new(None),
            announce_port: AtomicU16::new(0),
            last_master_io_secs: AtomicU64::new(0),
            link_down_since_ms: AtomicU64::new(0),
            total_disconnect_ms: AtomicU64::new(0),
            current_sync_attempts: AtomicU64::new(0),
            total_sync_attempts: AtomicU64::new(0),
            master_read_ahead: AtomicU64::new(0),
            link_phase: std::sync::atomic::AtomicU8::new(LINK_CONNECTING),
            failover: Mutex::new(Failover::default()),
            restart_grace: AtomicBool::new(false),
            failover_in_progress: AtomicBool::new(false),
        }
    }

    /// True when this server is already replicating from `host:port`.
    pub fn is_replicating_from(&self, host: &str, port: u16) -> bool {
        match &*self.role.read() {
            ReplicationRole::Slave {
                master_host,
                master_port,
                ..
            } => master_host.eq_ignore_ascii_case(host) && *master_port == port,
            ReplicationRole::Master => false,
        }
    }

    #[inline(always)]
    pub fn is_master(&self) -> bool {
        !self.is_slave_atomic.load(Ordering::Relaxed)
    }

    #[inline(always)]
    pub fn is_slave(&self) -> bool {
        self.is_slave_atomic.load(Ordering::Relaxed)
    }

    /// The ids of our replication history.
    pub fn ids(&self) -> ReplIds {
        self.ids.read().clone()
    }

    /// Our current replication id (a replica's is its master's).
    pub fn replid(&self) -> String {
        self.ids.read().replid.clone()
    }

    /// Waits until no other transaction's `MULTI` ... `EXEC` block is open
    /// in the stream. Taken after the transaction's VLL locks; whoever holds
    /// it only waits for shards to stream what they hold, so it can't
    /// deadlock.
    pub async fn lock_tx_stream(&self) -> ApplyGuard {
        self.tx_stream_token.acquire().await;
        ApplyGuard(self.tx_stream_token.clone())
    }

    /// Waits for the apply token (see `ReplicationHub::apply_token`).
    /// The apply token for a snapshot: once every replicated batch already
    /// sent to the shards is applied, so the dataset matches the backlog
    /// (the stream loop, which sends them, can't send more meanwhile).
    pub async fn lock_apply(&self) -> ApplyGuard {
        let guard = self.lock_apply_for_stream().await;
        while self.replica_batches_in_flight.load(Ordering::Acquire) > 0 {
            crate::mailbox::yield_now().await;
        }
        guard
    }

    /// The apply token for the replica's stream loop, which applies a read
    /// under it and leaves the read's batches applying when it lets go.
    pub async fn lock_apply_for_stream(&self) -> ApplyGuard {
        self.apply_token.acquire().await;
        ApplyGuard(self.apply_token.clone())
    }

    /// Redis's `shiftReplicationId`: the current id becomes replid2, valid
    /// up to the current offset, and a new history starts. Call under the
    /// backlog lock.
    fn shift_replid_locked(&self) {
        let offset = self.master_repl_offset.load(Ordering::SeqCst);
        let mut ids = self.ids.write();
        ids.replid2 = std::mem::replace(&mut ids.replid, new_replid());
        // A replica asks for the first byte it lacks, so one with our
        // history up to `offset` asks for `offset + 1`.
        ids.second_offset = offset as i64 + 1;
        crate::log_notice!(
            "Setting secondary replication ID to {}, valid up to offset: {}. New replication ID is {}",
            ids.replid2,
            ids.second_offset,
            ids.replid
        );
    }

    /// DEBUG CHANGE-REPL-ID: a new history id and no replid2 (Redis's
    /// `changeReplicationId` + `clearReplicationId2`), so nobody partially
    /// resyncs with us afterwards.
    pub fn change_replid(&self) {
        let _backlog = self.backlog.write();
        *self.ids.write() = ReplIds {
            replid: new_replid(),
            replid2: NULL_REPLID.to_string(),
            second_offset: -1,
        };
    }

    /// The master link came up: its down time joins the total.
    fn note_link_up(&self) {
        let since = self.link_down_since_ms.swap(0, Ordering::Relaxed);
        if since > 0 {
            self.total_disconnect_ms
                .fetch_add(unix_ms().saturating_sub(since), Ordering::Relaxed);
        }
    }

    /// The master link went down (it was up): the down time starts, and
    /// the attempts to bring it back count from zero.
    fn note_link_down(&self) {
        let _ = self.link_down_since_ms.compare_exchange(
            0,
            unix_ms(),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        self.current_sync_attempts.store(0, Ordering::Relaxed);
    }

    /// A connection attempt to the master.
    fn note_sync_attempt(&self) {
        self.current_sync_attempts.fetch_add(1, Ordering::Relaxed);
        self.total_sync_attempts.fetch_add(1, Ordering::Relaxed);
    }

    fn link_is_up(&self) -> bool {
        matches!(&*self.role.read(), ReplicationRole::Slave { link_status, .. } if link_status == "up")
    }

    /// Promotes this server (REPLICAOF NO ONE, failover). Like Redis's
    /// `replicationUnsetPrimary`, a replica keeps its master's history as
    /// replid2 and starts a new one, so the master's other replicas and our
    /// own sub-replicas can partially resync with us; sub-replicas are
    /// disconnected to learn the new id. A master stays as it is.
    pub fn make_master(&self) {
        if self.link_is_up() {
            self.note_link_down();
        }
        let dropped = {
            let mut backlog = self.backlog.write();
            let mut role = self.role.write();
            if matches!(*role, ReplicationRole::Master) && !self.is_slave() {
                return;
            }
            backlog.stream_db = usize::MAX;
            self.shift_replid_locked();
            *role = ReplicationRole::Master;
            self.cached_master.store(false, Ordering::Relaxed);
            self.is_slave_atomic.store(false, Ordering::Release);
            let _ = crate::connection::apply_oom_score_adj(false);
            // Like Redis, the backlog TTL counts from the promotion.
            self.no_replicas_since.store(unix_secs(), Ordering::Relaxed);
            self.take_replicas_locked()
        };
        for rep in dropped {
            rep.disconnect();
        }
        crate::log::set_role_replica(false);
    }

    /// After a failed or interrupted sync: marks the link down and drops
    /// our replication history, so the next attempt is a full resync and
    /// nobody partially resyncs with us. The dataset may not match any
    /// offset of the master's.
    fn forget_master_history(&self) {
        let dropped = {
            let mut backlog = self.backlog.write();
            // A worker that panicked holding the lock may have left the sync
            // state half written; it is reset right here.
            let mut role = self.role.write();
            if let ReplicationRole::Slave {
                ref mut link_status,
                ref mut sync_in_progress,
                ..
            } = *role
            {
                *link_status = "down".to_string();
                *sync_in_progress = true;
            }
            self.cached_master.store(false, Ordering::Relaxed);
            *self.ids.write() = ReplIds {
                replid: new_replid(),
                replid2: NULL_REPLID.to_string(),
                second_offset: -1,
            };
            backlog.clear(self.master_repl_offset.load(Ordering::SeqCst));
            self.psync_holes.lock().clear();
            self.take_replicas_locked()
        };
        for rep in dropped {
            rep.disconnect();
        }
    }

    /// Unregisters every replica; the caller holds the backlog lock and
    /// calls `disconnect` on them after releasing it.
    fn take_replicas_locked(&self) -> Vec<Arc<ConnectedReplica>> {
        let mut reps = self.replicas.write();
        if reps.is_empty() {
            return Vec::new();
        }
        let dropped: Vec<_> = reps.drain().map(|(_, r)| r).collect();
        self.has_replicas.store(false, Ordering::Release);
        self.no_replicas_since.store(unix_secs(), Ordering::Relaxed);
        dropped
    }

    /// Drops every replica's link so they reconnect (Redis's
    /// `disconnectReplicas`).
    pub fn disconnect_replicas(&self) {
        let dropped = {
            let _backlog = self.backlog.write();
            self.take_replicas_locked()
        };
        for rep in dropped {
            rep.disconnect();
        }
    }

    /// The (replid, offset) a replica asks its master to continue from, or
    /// None for a full resync (no usable cached master).
    pub fn psync_request(&self) -> Option<(String, u64)> {
        let _backlog = self.backlog.read();
        if !self.cached_master.load(Ordering::Relaxed) {
            return None;
        }
        Some((
            self.replid(),
            self.master_repl_offset.load(Ordering::SeqCst),
        ))
    }

    /// The master answered +FULLRESYNC: our dataset and history are about
    /// to be replaced (Redis's `replicationAttachToNewPrimary`). Sub-replicas
    /// are dropped (they must resync with us too) and the backlog emptied.
    fn attach_to_new_master(&self) {
        let dropped = {
            let mut backlog = self.backlog.write();
            self.cached_master.store(false, Ordering::Relaxed);
            backlog.clear(self.master_repl_offset.load(Ordering::SeqCst));
            self.psync_holes.lock().clear();
            self.take_replicas_locked()
        };
        for rep in dropped {
            rep.disconnect();
        }
        // Slot imports and trims of the old dataset are over for us.
        crate::asm::end_all_importing(self.port);
        crate::asm::cancel_trims(self.port);
    }

    /// A full sync from the master loaded: our history is now the master's
    /// `replid` at `offset`, with an empty backlog starting right there.
    fn finish_full_resync(&self, replid: &str, offset: u64) {
        {
            let mut backlog = self.backlog.write();
            *self.ids.write() = ReplIds {
                replid: replid.to_string(),
                replid2: NULL_REPLID.to_string(),
                second_offset: -1,
            };
            self.master_repl_offset.store(offset, Ordering::SeqCst);
            backlog.clear(offset);
            self.psync_holes.lock().clear();
            self.cached_master.store(true, Ordering::Relaxed);
            self.synced_current_master.store(true, Ordering::Relaxed);
        }
        self.activate_backlog();
    }

    /// The master answered +CONTINUE with id `new_id`. If its id changed
    /// (it was promoted, or is a replica whose master was), the old id
    /// becomes our replid2 up to the current offset and sub-replicas are
    /// dropped to learn the new one, like Redis.
    fn continue_with_master(&self, new_id: &str) {
        let dropped = {
            let _backlog = self.backlog.write();
            self.cached_master.store(true, Ordering::Relaxed);
            self.synced_current_master.store(true, Ordering::Relaxed);
            let mut ids = self.ids.write();
            if ids.replid == new_id {
                Vec::new()
            } else {
                crate::log_notice!("Master replication ID changed to {}", new_id);
                ids.replid2 = std::mem::replace(&mut ids.replid, new_id.to_string());
                ids.second_offset = self.master_repl_offset.load(Ordering::SeqCst) as i64 + 1;
                drop(ids);
                self.take_replicas_locked()
            }
        };
        for rep in dropped {
            rep.disconnect();
        }
        self.activate_backlog();
    }

    /// True for a master, and for a replica whose link with its master is
    /// up: like Redis, only then do we serve (P)SYNC to our own replicas.
    pub fn can_serve_replicas(&self) -> bool {
        match &*self.role.read() {
            ReplicationRole::Master => true,
            ReplicationRole::Slave { link_status, .. } => link_status == "up",
        }
    }

    /// Restores the replication history saved in the RDB loaded at
    /// startup (its `repl-id` / `repl-offset` AUX fields), like Redis's
    /// `loadDataFromDisk`. A server about to replicate (`replicaof` in its
    /// config) continues that history with its master; a master starts a
    /// new history that continues it, so its replicas partially resync.
    pub fn restore_saved_history(
        &self,
        replid: &str,
        offset: u64,
        stream_db: usize,
        as_replica: bool,
    ) {
        if !valid_replid(replid) {
            return;
        }
        {
            let mut backlog = self.backlog.write();
            let mut ids = self.ids.write();
            if as_replica {
                ids.replid = replid.to_string();
                ids.replid2 = NULL_REPLID.to_string();
                ids.second_offset = -1;
                self.cached_master.store(true, Ordering::Relaxed);
                self.synced_current_master.store(true, Ordering::Relaxed);
                self.replica_selected_db.store(stream_db, Ordering::Relaxed);
            } else {
                ids.replid2 = replid.to_string();
                ids.second_offset = offset as i64 + 1;
            }
            self.master_repl_offset.store(offset, Ordering::SeqCst);
            backlog.clear(offset);
            // The replicas resuming from it have the database of the last
            // SELECT before the save selected, not DB 0: the next write
            // SELECTs its database whichever it is.
            backlog.stream_db = usize::MAX;
        }
        // Like Redis, which creates the backlog at load time, so replicas
        // coming back continue with a partial resync even after writes
        // and expirations. A master with no replica back within
        // RESTART_BACKLOG_GRACE_SECS releases it (`release_idle_backlog`).
        if !as_replica {
            self.no_replicas_since.store(unix_secs(), Ordering::Relaxed);
            self.restart_grace.store(true, Ordering::Relaxed);
        }
        self.activate_backlog();
    }

    /// The `repl-id` / `repl-offset` / `repl-stream-db` to save in an RDB: a
    /// master's own history, a replica's while it has a usable one (Redis's
    /// `rdbPopulateSaveInfo`).
    pub fn saved_history(&self) -> Option<(String, u64, usize)> {
        let backlog = self.backlog.read();
        if self.is_slave() && !self.cached_master.load(Ordering::Relaxed) {
            return None;
        }
        let stream_db = if self.is_slave() {
            self.replica_selected_db.load(Ordering::Relaxed)
        } else if backlog.stream_db == usize::MAX {
            0
        } else {
            backlog.stream_db
        };
        Some((
            self.replid(),
            self.master_repl_offset.load(Ordering::SeqCst),
            stream_db,
        ))
    }

    /// Starts the task that PINGs the replicas every
    /// `repl-ping-replica-period` seconds, unless it runs already. It ends
    /// once no replica is left. Must be called from a monoio runtime.
    pub fn ensure_pinger(self: &Arc<Self>) {
        if self.pinger_running.swap(true, Ordering::AcqRel) {
            return;
        }
        let hub = self.clone();
        monoio::spawn(async move {
            let mut ticks: u64 = 0;
            loop {
                monoio::time::sleep(std::time::Duration::from_secs(1)).await;
                ticks += 1;
                if !hub.has_replicas.load(Ordering::Acquire) {
                    hub.pinger_running.store(false, Ordering::Release);
                    // A replica registering meanwhile saw the flag still
                    // set and started nothing: keep going for it.
                    if hub.has_replicas.load(Ordering::Acquire)
                        && !hub.pinger_running.swap(true, Ordering::AcqRel)
                    {
                        continue;
                    }
                    return;
                }
                hub.drop_timed_out_replicas(REPL_TIMEOUT_SECS.load(Ordering::Relaxed).max(1));
                let period = REPL_PING_PERIOD.load(Ordering::Relaxed).max(1);
                if ticks.is_multiple_of(period) && hub.is_master() && !PROPAGATION_SUPPRESSED.get()
                {
                    hub.propagate(REPL_PING);
                }
            }
        });
    }

    /// Drops online replicas that have not acked for `timeout_secs`, as
    /// Redis does after `repl-timeout`: one that vanished without closing
    /// the connection otherwise stays listed (and counted by WAIT and
    /// min-replicas-to-write) until TCP gives up. Replicas that never ack
    /// (old `SYNC` ones) are left alone.
    pub fn drop_timed_out_replicas(&self, timeout_secs: u64) {
        let now = unix_secs();
        for r in self.replicas.read().values() {
            if !r.is_online() || !r.acked.load(Ordering::Relaxed) || r.is_disconnected() {
                continue;
            }
            if now.saturating_sub(r.last_ack_time.load(Ordering::SeqCst)) > timeout_secs {
                let ip = r.announced_ip.read().clone().unwrap_or_else(|| {
                    r.ip.map_or_else(|| "127.0.0.1".to_string(), |ip| ip.to_string())
                });
                crate::log_warning!(
                    "Disconnecting timedout replica (streaming sync): {}:{}",
                    ip,
                    r.listening_port.load(Ordering::SeqCst)
                );
                r.disconnect();
            }
        }
    }

    pub fn stop_sync(&self) {
        if let Some(cancel) = self.cancel_sync.write().take() {
            let _ = cancel.send(());
        }
        // Wake a worker blocked reading from its master so it sees the
        // cancel now rather than after the master's next write. The worker
        // clears the slot before closing the socket, so the fd is open.
        if let Some(fd) = *self.sync_conn.lock() {
            // SAFETY: shutdown(2) takes no pointers. The `sync_conn` lock is held for the
            // call and the worker clears the slot under it before closing the socket.
            unsafe {
                libc::shutdown(fd, libc::SHUT_RDWR);
            }
        }
    }

    /// `stop_sync`, then waits for the replica worker to exit, so nothing
    /// it was applying or feeding lands after the caller changes the role.
    pub async fn stop_sync_and_wait(&self) {
        self.stop_sync();
        let exit = self.worker_exit.lock().clone();
        if let Some(exit) = exit {
            let _ = exit.recv_async().await;
        }
    }

    /// Whether this replica holds a dataset from its master: a sync with
    /// it completed (full or partial) and wasn't discarded since.
    pub fn holds_master_data(&self) -> bool {
        self.is_slave() && self.has_current_master_data()
    }

    /// How old our copy of the master's data is: seconds since we last
    /// heard from it, None if never (since it became our master, or since
    /// startup). Redis's replica data age, which `cluster-replica-validity-
    /// factor` bounds for a replica to run for election.
    pub fn master_data_age_secs(&self) -> Option<u64> {
        // Data that isn't this master's (see `synced_current_master`) is no
        // copy of it at all.
        if !self.has_current_master_data() {
            return None;
        }
        match self.last_master_io_secs.load(Ordering::Relaxed) {
            0 => None,
            t => Some(unix_secs().saturating_sub(t)),
        }
    }

    /// The offset of our master's data we hold, 0 if none (see
    /// `synced_current_master`): what a replica announces to rank its
    /// election.
    pub fn reported_offset(&self) -> u64 {
        if self.has_current_master_data() {
            self.master_repl_offset.load(Ordering::SeqCst)
        } else {
            0
        }
    }

    /// Whether our dataset is the current master's (see
    /// `synced_current_master`), so its offset means something to it.
    fn has_current_master_data(&self) -> bool {
        self.cached_master.load(Ordering::Relaxed)
            && self.synced_current_master.load(Ordering::Relaxed)
    }

    /// Tests: act as a replica that completed a sync with its master.
    #[cfg(test)]
    pub(crate) fn pretend_synced(&self) {
        *self.role.write() = ReplicationRole::Slave {
            master_host: "127.0.0.1".to_string(),
            master_port: 1,
            link_status: "down".to_string(),
            sync_in_progress: false,
        };
        self.is_slave_atomic.store(true, Ordering::Release);
        self.cached_master.store(true, Ordering::Relaxed);
        self.synced_current_master.store(true, Ordering::Relaxed);
        self.last_master_io_secs
            .store(unix_secs(), Ordering::Relaxed);
    }

    /// `stop_sync_and_wait` for threads outside the shards' runtimes (the
    /// cluster bus): blocks up to `timeout` for the worker to exit. Never
    /// call it on a shard thread, which may be the one running the worker.
    pub fn stop_sync_and_wait_blocking(&self, timeout: std::time::Duration) {
        self.stop_sync();
        let exit = self.worker_exit.lock().clone();
        if let Some(exit) = exit {
            let _ = exit.recv_timeout(timeout);
        }
    }

    /// CLIENT KILL of a replica's master link (`addr` is `host:port` of
    /// the configured master): breaks the link without stopping
    /// replication, so the worker reconnects and tries a partial resync.
    /// Returns whether there was such a link.
    pub fn drop_master_link_to(&self, addr: &str) -> bool {
        let matches = match &*self.role.read() {
            ReplicationRole::Slave {
                master_host,
                master_port,
                ..
            } => addr == format!("{master_host}:{master_port}"),
            ReplicationRole::Master => false,
        };
        if !matches {
            return false;
        }
        let conn = self.sync_conn.lock();
        let Some(fd) = *conn else {
            return false;
        };
        // SAFETY: shutdown(2) takes no pointers. The `sync_conn` lock is held for the
        // call and the worker clears the slot under it before closing the socket.
        unsafe {
            libc::shutdown(fd, libc::SHUT_RDWR);
        }
        true
    }

    pub fn activate_backlog(&self) {
        self.backlog_active.store(true, Ordering::Release);
        self.replication_active.store(true, Ordering::Release);
        HAS_ACTIVE_REPLICATION.store(true, Ordering::Release);
    }

    pub fn register_replica(
        &self,
        id: u64,
        sender: flume::Sender<Vec<u8>>,
    ) -> Arc<ConnectedReplica> {
        // Registering under the backlog lock orders it against propagation.
        let _backlog = self.backlog.write();
        self.insert_replica(id, sender, None)
    }

    fn insert_replica(
        &self,
        id: u64,
        sender: flume::Sender<Vec<u8>>,
        full_sync: Option<FullSyncCut>,
    ) -> Arc<ConnectedReplica> {
        self.restart_grace.store(false, Ordering::Relaxed);
        let peer = self.pending_peers.lock().remove(&id).unwrap_or_default();
        let rep = Arc::new(Self::new_connected_replica(id, sender, peer, full_sync));
        self.replicas.write().insert(id, rep.clone());
        self.no_replicas_since.store(0, Ordering::Relaxed);
        self.has_replicas.store(true, Ordering::Release);
        self.backlog_active.store(true, Ordering::Release);
        self.replication_active.store(true, Ordering::Release);
        HAS_ACTIVE_REPLICATION.store(true, Ordering::Release);
        rep
    }

    fn new_connected_replica(
        id: u64,
        sender: flume::Sender<Vec<u8>>,
        peer: PendingPeer,
        full_sync: Option<FullSyncCut>,
    ) -> ConnectedReplica {
        ConnectedReplica {
            id,
            sender,
            listening_port: AtomicU64::new(peer.port as u64),
            ack_offset: AtomicU64::new(0),
            acked: AtomicBool::new(false),
            aof_ack_offset: AtomicU64::new(0),
            aof_acks: AtomicBool::new(false),
            // Like Redis, the lag clock starts at registration, so a new
            // replica counts as good until it misses acks.
            last_ack_time: AtomicU64::new(unix_secs()),
            ip: peer.ip,
            announced_ip: RwLock::new(peer.announced_ip),
            full_sync,
            sending_snapshot: AtomicBool::new(false),
            pending: Mutex::new(Vec::new()),
            wake_queued: AtomicBool::new(false),
            inflight: std::sync::atomic::AtomicUsize::new(0),
            exempt_pending: std::sync::atomic::AtomicUsize::new(0),
            exempt_inflight: std::sync::atomic::AtomicUsize::new(0),
            buffers_held: Mutex::new(crate::shard::SyncImageHeld::default()),
            overflowed: AtomicBool::new(false),
            soft_since_ms: AtomicU64::new(0),
            congested: AtomicBool::new(false),
            conn_fd: Mutex::new(None),
            disconnected: AtomicBool::new(false),
            no_backpressure: AtomicBool::new(false),
        }
    }

    /// Registers the stream of atomic slot migration `id` (see
    /// `crate::asm`): it gets this master's changes as a replica in full
    /// sync does, cut per shard ([`FullSyncCut`]): each shard dumps its keys
    /// of the migrating slots and arms itself in one step
    /// ([`Self::arm_migration`]). It is not a replica: no replica count,
    /// WAIT, INFO or backlog sees it.
    pub fn register_migration(
        &self,
        id: u64,
        sender: flume::Sender<Vec<u8>>,
        num_shards: usize,
    ) -> Arc<ConnectedReplica> {
        let cut = FullSyncCut {
            armed: (0..num_shards)
                .map(|_| std::sync::atomic::AtomicBool::new(false))
                .collect(),
            all_armed: std::sync::atomic::AtomicBool::new(false),
            pre: Mutex::new(Vec::new()),
        };
        let _backlog = self.backlog.write();
        let rep = Arc::new(Self::new_connected_replica(
            id,
            sender,
            PendingPeer::default(),
            Some(cut),
        ));
        rep.no_backpressure.store(true, Ordering::Relaxed);
        self.migrations.write().insert(id, rep.clone());
        self.has_migrations.store(true, Ordering::Release);
        self.replication_active.store(true, Ordering::Release);
        HAS_ACTIVE_REPLICATION.store(true, Ordering::Release);
        rep
    }

    /// Bytes the slot migrations this master sends hold in their output
    /// buffers.
    pub fn migration_output_buffer(&self) -> usize {
        self.migrations
            .read()
            .values()
            .map(|rep| {
                rep.buffered_bytes() + rep.full_sync.as_ref().map_or(0, |cut| cut.pre.lock().len())
            })
            .sum()
    }

    pub fn unregister_migration(&self, id: u64) {
        let _backlog = self.backlog.write();
        let mut migrations = self.migrations.write();
        migrations.remove(&id);
        self.has_migrations
            .store(!migrations.is_empty(), Ordering::Release);
    }

    /// On shard `shard_id`'s thread: `dump` (the shard's keys of the
    /// migrating slots) goes into migration `id`'s stream, and the shard's
    /// changes from now on follow it.
    pub fn arm_migration(&self, id: u64, shard_id: usize, dump: &[u8]) {
        let mut wake = Vec::new();
        {
            let _backlog = self.backlog.write();
            if let Some(rep) = self.migrations.read().get(&id)
                && let Some(cut) = &rep.full_sync
                && let Some(armed) = cut.armed.get(shard_id)
            {
                if !dump.is_empty() && rep.append_pre(cut, dump) {
                    wake.push(rep.clone());
                }
                armed.store(true, Ordering::Release);
            }
        }
        self.wake_replicas(wake);
    }

    /// Migration `id`'s snapshot is sent: `head` goes out, then what the
    /// shards held back meanwhile, then `tail`, then the live changes.
    pub fn finish_migration_snapshot(&self, id: u64, head: &[u8], tail: &[u8]) {
        {
            let _backlog = self.backlog.write();
            if let Some(rep) = self.migrations.read().get(&id)
                && let Some(cut) = &rep.full_sync
            {
                let held = std::mem::take(&mut *cut.pre.lock());
                let mut pre = Vec::with_capacity(head.len() + held.len() + tail.len());
                pre.extend_from_slice(head);
                pre.extend_from_slice(&held);
                pre.extend_from_slice(tail);
                cut.all_armed.store(true, Ordering::Release);
                // As the snapshot: outside the output limit.
                rep.send_bytes_unlimited(&pre);
            }
        }
    }

    /// Appends `bytes` to migration `id`'s stream, in order with the
    /// changes streamed to it.
    pub fn append_migration(&self, id: u64, bytes: &[u8]) {
        let mut wake = Vec::new();
        {
            let _backlog = self.backlog.write();
            if let Some(rep) = self.migrations.read().get(&id)
                && rep.append_pending(bytes)
            {
                wake.push(rep.clone());
            }
        }
        self.wake_replicas(wake);
    }

    /// Registers a replica about to receive a full sync of `num_shards`
    /// shards. Must happen before any shard serializes its snapshot; each
    /// shard then calls `arm_full_sync` right after serializing. None when
    /// we are a replica whose own master link is down (Redis's
    /// -NOMASTERLINK): we have nothing consistent to send.
    pub fn register_full_sync_replica(
        &self,
        id: u64,
        sender: flume::Sender<Vec<u8>>,
        num_shards: usize,
    ) -> Option<Arc<ConnectedReplica>> {
        let cut = FullSyncCut {
            armed: (0..num_shards)
                .map(|_| std::sync::atomic::AtomicBool::new(false))
                .collect(),
            all_armed: std::sync::atomic::AtomicBool::new(false),
            pre: Mutex::new(Vec::new()),
        };
        let _backlog = self.backlog.write();
        if !self.can_serve_replicas() {
            return None;
        }
        Some(self.insert_replica(id, sender, Some(cut)))
    }

    pub fn reset_stream_db(&self) {
        self.backlog.write().stream_db = usize::MAX;
    }

    /// Called on shard `shard_id`'s thread right after it serialized its
    /// snapshot for replica `id`.
    pub fn arm_full_sync(&self, id: u64, shard_id: usize) {
        let _backlog = self.backlog.write();
        if let Some(rep) = self.replicas.read().get(&id)
            && let Some(cut) = &rep.full_sync
            && let Some(armed) = cut.armed.get(shard_id)
        {
            armed.store(true, Ordering::Release);
        }
    }

    /// Ends the snapshot phase of replica `id` once every shard is armed.
    /// Returns the replication id and offset to announce in +FULLRESYNC and
    /// the bytes to send right after the snapshot; from then on the replica
    /// gets the live stream, so its offset matches the master's.
    pub fn finish_full_sync(&self, id: u64) -> (String, u64, Vec<u8>) {
        let mut backlog = self.backlog.write();
        backlog.stream_db = usize::MAX;
        let replid = self.replid();
        let offset = self.master_repl_offset.load(Ordering::SeqCst);
        let pre = match self.replicas.read().get(&id) {
            Some(rep) => match &rep.full_sync {
                Some(cut) => {
                    let pre = std::mem::take(&mut *cut.pre.lock());
                    cut.all_armed.store(true, Ordering::Release);
                    pre
                }
                None => Vec::new(),
            },
            None => Vec::new(),
        };
        let start = offset.saturating_sub(pre.len() as u64);
        if start < offset {
            self.psync_holes.lock().push((start, offset));
        }
        (replid, start, pre)
    }

    fn in_psync_hole(&self, replica_offset: u64, backlog_start: u64) -> bool {
        let mut holes = self.psync_holes.lock();
        holes.retain(|&(_, hi)| hi >= backlog_start);
        holes
            .iter()
            .any(|&(lo, hi)| replica_offset >= lo && replica_offset < hi)
    }

    pub fn unregister_replica(&self, id: u64) {
        let mut reps = self.replicas.write();
        if reps.remove(&id).is_some() && reps.is_empty() {
            self.no_replicas_since.store(unix_secs(), Ordering::Relaxed);
        }
        if reps.is_empty() {
            self.has_replicas.store(false, Ordering::Release);
        }
    }

    pub fn update_replica_ack(&self, id: u64, offset: u64, aof_offset: Option<u64>) {
        // Every byte is counted in the master offset before it is queued
        // for a replica, so an ack beyond it is a lie or a bug; counting it
        // would let WAIT succeed for writes the replica never received.
        let master = self.master_repl_offset.load(Ordering::SeqCst);
        if offset > master {
            return;
        }
        if let Some(rep) = self.replicas.read().get(&id) {
            // A replica without AOF sends no FACK: none of its copies count
            // for WAITAOF.
            rep.aof_ack_offset
                .store(aof_offset.unwrap_or(0).min(offset), Ordering::SeqCst);
            rep.aof_acks.store(aof_offset.is_some(), Ordering::SeqCst);
            rep.acked.store(true, Ordering::Relaxed);
            rep.ack_offset.store(offset, Ordering::SeqCst);
            rep.last_ack_time.store(unix_secs(), Ordering::SeqCst);
        }
    }

    pub fn set_replica_port(&self, id: u64, port: u16) {
        if let Some(rep) = self.replicas.read().get(&id) {
            rep.listening_port.store(port as u64, Ordering::SeqCst);
            return;
        }
        // REPLCONF listening-port normally comes before PSYNC registers
        // the replica; keep it for `insert_replica`.
        self.note_pending_peer(id, |p| p.port = port);
    }

    pub fn set_replica_announced_ip(&self, id: u64, ip_str: &str) {
        let ip_opt = if ip_str.is_empty() {
            None
        } else {
            Some(ip_str.to_string())
        };
        if let Some(rep) = self.replicas.read().get(&id) {
            *rep.announced_ip.write() = ip_opt;
            return;
        }
        self.note_pending_peer(id, |p| p.announced_ip = ip_opt);
    }

    /// Redis's name for replica connection `id` in the log: `ip:port`, with
    /// the port it announced (REPLCONF listening-port).
    pub fn replica_name(&self, id: u64) -> String {
        let (announced, ip, port) = match self.replicas.read().get(&id) {
            Some(r) => (
                r.announced_ip.read().clone(),
                r.ip,
                r.listening_port.load(Ordering::Relaxed) as u16,
            ),
            None => {
                let peer = self
                    .pending_peers
                    .lock()
                    .get(&id)
                    .cloned()
                    .unwrap_or_default();
                (peer.announced_ip, peer.ip, peer.port)
            }
        };
        if let Some(ann) = announced {
            return format!("{ann}:{port}");
        }
        match ip {
            Some(std::net::IpAddr::V6(ip)) => format!("[{ip}]:{port}"),
            Some(ip) => format!("{ip}:{port}"),
            None => format!("?:{port}"),
        }
    }

    /// Records the address of connection `id`, which is about to register
    /// as a replica.
    pub fn note_replica_ip(&self, id: u64, ip: std::net::IpAddr) {
        self.note_pending_peer(id, |p| p.ip = Some(ip));
    }

    /// Records that replica `id` (before its PSYNC) sent `REPLCONF capa
    /// eof`.
    pub fn note_replica_capa_eof(&self, id: u64) {
        self.note_pending_peer(id, |p| p.capa_eof = true);
    }

    /// Whether replica `id`, about to register with its PSYNC, takes
    /// streamed (`$EOF:`) full syncs.
    pub fn replica_takes_eof(&self, id: u64) -> bool {
        self.pending_peers
            .lock()
            .get(&id)
            .is_some_and(|p| p.capa_eof)
    }

    /// Records that replica `id` sent `REPLCONF capa dual-channel`.
    pub fn note_replica_capa_dual(&self, id: u64) {
        self.note_pending_peer(id, |p| p.capa_dual = true);
    }

    /// Whether a full sync of replica `id` goes over two connections: both
    /// sides have dual-channel replication on, and it takes `$EOF:` ones.
    pub fn replica_takes_dual_channel(&self, id: u64) -> bool {
        dual_channel_replication()
            && REPL_DISKLESS_SYNC.load(Ordering::Relaxed)
            && self
                .pending_peers
                .lock()
                .get(&id)
                .is_some_and(|p| p.capa_dual && p.capa_eof)
    }

    /// Records `REPLCONF rdb-channel <on>` from connection `id`.
    pub fn note_rdb_channel(&self, id: u64, on: bool) {
        self.note_pending_peer(id, |p| p.rdb_channel = on);
    }

    /// Whether connection `id` is a dual-channel sync's RDB channel.
    pub fn is_rdb_channel(&self, id: u64) -> bool {
        self.pending_peers
            .lock()
            .get(&id)
            .is_some_and(|p| p.rdb_channel)
    }

    /// Records `REPLCONF rdb-client-id <rdb_id>` from connection `id`.
    pub fn note_rdb_client_id(&self, id: u64, rdb_id: u64) {
        self.note_pending_peer(id, |p| p.rdb_client_id = Some(rdb_id));
    }

    /// The RDB channel whose stream connection `id` asks for, if any.
    pub fn rdb_client_id_of(&self, id: u64) -> Option<u64> {
        self.pending_peers
            .lock()
            .get(&id)
            .and_then(|p| p.rdb_client_id)
    }

    /// Leaves RDB channel `id`'s stream for the replica's main connection
    /// to take ([`Self::take_rdb_claim`]).
    pub fn offer_rdb_claim(&self, id: u64, claim: RdbChannelClaim) {
        self.rdb_claims.lock().insert(id, claim);
    }

    pub fn take_rdb_claim(&self, id: u64) -> Option<RdbChannelClaim> {
        self.rdb_claims.lock().remove(&id)
    }

    /// Withdraws RDB channel `id`'s stream if no main connection took it;
    /// true if it was still there.
    pub fn withdraw_rdb_claim(&self, id: u64) -> bool {
        self.rdb_claims.lock().remove(&id).is_some()
    }

    pub fn rdb_claim_pending(&self, id: u64) -> bool {
        self.rdb_claims.lock().contains_key(&id)
    }

    fn note_pending_peer(&self, id: u64, f: impl FnOnce(&mut PendingPeer)) {
        let mut peers = self.pending_peers.lock();
        if peers.len() >= MAX_PENDING_PEERS && !peers.contains_key(&id) {
            peers.clear();
        }
        f(peers.entry(id).or_default());
    }

    /// Replicas whose last ack is at most `max_lag` seconds old: the
    /// "good" replicas `min-replicas-to-write` counts.
    pub fn good_replicas(&self, max_lag: u64) -> usize {
        let now = unix_secs();
        self.replicas
            .read()
            .values()
            .filter(|r| {
                r.is_online()
                    && now.saturating_sub(r.last_ack_time.load(Ordering::SeqCst)) <= max_lag
            })
            .count()
    }

    pub fn register_shard_flow(
        &self,
        shard_id: usize,
        client_id: u64,
        sender: flume::Sender<Vec<u8>>,
        fd: Option<i32>,
    ) -> Arc<ShardReplicaFlow> {
        let flow = Arc::new(ShardReplicaFlow {
            client_id,
            shard_id,
            sender,
            fd: Mutex::new(fd),
            lsn: AtomicU64::new(0),
            ack_lsn: AtomicU64::new(0),
        });
        let mut flows = self.shard_flows.write();
        flows
            .entry(shard_id)
            .or_default()
            .insert(client_id, flow.clone());
        self.has_shard_flows.store(true, Ordering::Release);
        self.replication_active.store(true, Ordering::Release);
        HAS_ACTIVE_REPLICATION.store(true, Ordering::Release);
        flow
    }

    pub fn unregister_shard_flow(&self, shard_id: usize, client_id: u64) {
        let mut flows = self.shard_flows.write();
        if let Some(map) = flows.get_mut(&shard_id) {
            map.remove(&client_id);
            if map.is_empty() {
                flows.remove(&shard_id);
            }
        }
        let any_left = !flows.is_empty();
        self.has_shard_flows.store(any_left, Ordering::Release);
    }

    pub fn update_shard_flow_ack(&self, shard_id: usize, client_id: u64, ack_lsn: u64) {
        let flows = self.shard_flows.read();
        if let Some(map) = flows.get(&shard_id)
            && let Some(flow) = map.get(&client_id)
        {
            flow.ack_lsn.store(ack_lsn, Ordering::Relaxed);
        }
    }

    /// Applies `repl-backlog-ttl`: once no replica has been connected for
    /// that long, the backlog is dropped. Checked when a replica asks for a
    /// partial resync, the only time the backlog is read.
    fn expire_idle_backlog(&self, backlog: &mut ReplicationBacklog) {
        if !self.backlog_idle_expired() {
            return;
        }
        backlog.clear(self.master_repl_offset.load(Ordering::SeqCst));
        self.no_replicas_since.store(0, Ordering::Relaxed);
    }

    fn backlog_idle_expired(&self) -> bool {
        let since = self.no_replicas_since.load(Ordering::Relaxed);
        let ttl = REPL_BACKLOG_TTL.load(Ordering::Relaxed);
        let ttl = if self.restart_grace.load(Ordering::Relaxed) {
            ttl.min(RESTART_BACKLOG_GRACE_SECS)
        } else {
            ttl
        };
        since != 0 && ttl != 0 && unix_secs().saturating_sub(since) >= ttl
    }

    /// Releases the backlog of a master that has had no replica for
    /// `repl-backlog-ttl` (`RESTART_BACKLOG_GRACE_SECS` after a restart),
    /// as Redis's replication cron does: new replication id, no replid2,
    /// nothing kept, and writes no longer appended (every shard appends to
    /// the one backlog, ~2.5x slower SET on 8 threads). A replica coming
    /// later full-syncs. Called about once a second.
    pub fn release_idle_backlog(&self) {
        if !self.replication_active.load(Ordering::Relaxed)
            || !self.is_master()
            || self.has_replicas.load(Ordering::Acquire)
            || self.has_shard_flows.load(Ordering::Acquire)
            || !self.backlog_idle_expired()
        {
            return;
        }
        let mut backlog = self.backlog.write();
        if !self.replicas.read().is_empty() {
            return;
        }
        let since = self.no_replicas_since.swap(0, Ordering::Relaxed);
        self.restart_grace.store(false, Ordering::Relaxed);
        self.replication_active.store(false, Ordering::Release);
        {
            let mut ids = self.ids.write();
            ids.replid = new_replid();
            ids.replid2 = NULL_REPLID.to_string();
            ids.second_offset = -1;
        }
        backlog.clear(self.master_repl_offset.load(Ordering::SeqCst));
        crate::log_notice!(
            "Replication backlog freed after {} seconds without connected replicas.",
            unix_secs().saturating_sub(since)
        );
    }

    /// Whether `req_replid` names our history up to `target_offset` (the
    /// next byte the replica wants): our current id, or replid2 when the
    /// replica's history ends before we switched ids (Redis's
    /// `primaryTryPartialResynchronization`).
    fn replid_matches(&self, req_replid: &str, target_offset: u64) -> bool {
        let ids = self.ids.read();
        req_replid == ids.replid
            || (ids.second_offset >= 0
                && ids.replid2 != NULL_REPLID
                && req_replid == ids.replid2
                && target_offset <= ids.second_offset as u64)
    }

    /// Serves `PSYNC <req_replid> <req_offset>` from the backlog when our
    /// history and backlog allow it, registering the replica. Returns our
    /// replication id (for +CONTINUE), the backlog bytes to send first, and
    /// the replica. Masters and replicas alike serve partial resyncs; a
    /// replica only while its own master link is up.
    pub fn try_partial_resync(
        &self,
        client_id: u64,
        sender: flume::Sender<Vec<u8>>,
        req_replid: &str,
        req_offset: i64,
    ) -> Option<(String, Vec<u8>, Arc<ConnectedReplica>)> {
        // Like Redis, a replica asks for the offset of the next byte it
        // needs: one past what it applied.
        if req_offset < 1 {
            return None;
        }
        let target_offset = req_offset as u64;
        let req_offset = req_offset - 1;

        // Hold the backlog lock until the replica is registered, so no
        // change lands between the diff and the live stream (and our ids
        // cannot change meanwhile).
        let mut backlog = self.backlog.write();
        if !self.can_serve_replicas() || !self.replid_matches(req_replid, target_offset) {
            return None;
        }
        self.expire_idle_backlog(&mut backlog);
        let current_offset = self.master_repl_offset.load(Ordering::SeqCst);
        if !backlog.can_partial_sync(target_offset, current_offset)
            || self.in_psync_hole(req_offset as u64, backlog.first_byte_offset)
        {
            return None;
        }

        let diff = backlog.get_diff(target_offset, current_offset)?;
        let current_replid = self.replid();
        let rep = self.insert_replica(client_id, sender, None);
        drop(backlog);
        Some((current_replid, diff, rep))
    }

    pub fn can_partial_resync(&self, req_replid: &str, req_offset: i64) -> bool {
        // See `try_partial_resync`: `req_offset` is the next byte wanted.
        if req_offset < 1 {
            return false;
        }
        let target_offset = req_offset as u64;
        let req_offset = req_offset - 1;
        if !self.replid_matches(req_replid, target_offset) {
            return false;
        }
        if self.backlog_idle_expired() {
            return false;
        }
        let backlog = self.backlog.read();
        let current_offset = self.master_repl_offset.load(Ordering::SeqCst);
        backlog.can_partial_sync(target_offset, current_offset)
            && !self.in_psync_hole(req_offset as u64, backlog.first_byte_offset)
    }

    pub fn propagate(&self, bytes: &[u8]) {
        self.deliver(None, bytes);
    }

    pub fn propagate_shard(&self, shard_id: usize, bytes: &[u8]) {
        self.deliver(Some(shard_id), bytes);
    }

    /// Appends `bytes` to the backlog and queues them for replicas. The
    /// offset, the backlog append and the per-replica appends happen under
    /// the backlog lock, so every replica and the backlog see the same order
    /// of changes, and an offset always names the same byte for all of them.
    /// Writer wakeups (which may syscall) happen after releasing the lock.
    fn deliver(&self, shard: Option<usize>, bytes: &[u8]) {
        if !self.is_master() {
            return;
        }
        if self.backlog_active.load(Ordering::Relaxed)
            || self.has_replicas.load(Ordering::Relaxed)
            || self.has_migrations.load(Ordering::Relaxed)
        {
            self.append_stream(shard, bytes, false);
        }
        if crate::slot_stats::net_accounting() && self.has_replicas.load(Ordering::Relaxed) {
            crate::slot_stats::record_replication_egress(bytes, self.replicas.read().len());
        }

        if !self.has_shard_flows.load(Ordering::Relaxed) {
            return;
        }
        let dead_flows: Vec<(usize, u64)> = {
            let flows = self.shard_flows.read();
            let mut dead = Vec::new();
            for (&sid, map) in flows.iter() {
                if shard.is_some_and(|s| s != sid) {
                    continue;
                }
                for (&cid, flow) in map {
                    flow.lsn.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    // Never block the writing shard on a slow flow: once its
                    // queue is full the flow is dropped and its socket shut
                    // down, and the replica resyncs (like an output buffer
                    // limit).
                    match flow.sender.try_send(bytes.to_vec()) {
                        Ok(()) => {}
                        Err(flume::TrySendError::Full(_)) => {
                            flow.drop_link();
                            dead.push((sid, cid));
                        }
                        Err(flume::TrySendError::Disconnected(_)) => dead.push((sid, cid)),
                    }
                }
            }
            dead
        };
        for (sid, cid) in dead_flows {
            self.unregister_shard_flow(sid, cid);
        }
    }

    /// Streams a script's writes, `bytes` (starting in DB `first_db`, ending
    /// in `last_db`), as one `MULTI` ... `EXEC` block, appended in one step
    /// so nothing else streams in between. Inside an EXEC's block (already
    /// a block) they go as they are.
    pub fn propagate_shard_tx(&self, shard: usize, first_db: usize, last_db: usize, bytes: &[u8]) {
        if !self.is_master() {
            return;
        }
        if !(self.backlog_active.load(Ordering::Relaxed)
            || self.has_replicas.load(Ordering::Relaxed)
            || self.has_migrations.load(Ordering::Relaxed))
        {
            return;
        }
        if crate::slot_stats::net_accounting() && self.has_replicas.load(Ordering::Relaxed) {
            crate::slot_stats::record_replication_egress(bytes, self.replicas.read().len());
        }
        let mut wake = Vec::new();
        {
            let mut backlog = self.backlog.write();
            if !self.is_master() {
                return;
            }
            let wrap = backlog.tx_block == TxBlockState::None;
            if wrap {
                self.append_locked(&mut backlog, None, REPL_MULTI, false, &mut wake);
            }
            let mut payload = Vec::with_capacity(bytes.len() + 24);
            if first_db != backlog.stream_db {
                let d = first_db.to_string();
                payload.extend_from_slice(
                    format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{d}\r\n", d.len()).as_bytes(),
                );
            }
            payload.extend_from_slice(bytes);
            backlog.stream_db = last_db;
            self.append_locked(&mut backlog, Some(shard), &payload, false, &mut wake);
            if wrap {
                self.append_locked(&mut backlog, None, REPL_EXEC, false, &mut wake);
            }
        }
        self.wake_replicas(wake);
    }

    /// Feeds bytes of our master's replication stream, already applied, to
    /// our backlog and our own replicas, unchanged (Redis's
    /// `replicationFeedStreamFromPrimaryStream`): a chain of replicas shares
    /// the master's offsets. Writes made locally on a (writable) replica are
    /// never fed, like Redis.
    pub fn feed_from_master(&self, bytes: &[u8]) {
        if !bytes.is_empty() {
            self.append_stream(None, bytes, true);
        }
    }

    /// See `deliver`. `from_master`: bytes proxied from our master (we are
    /// a replica), otherwise our own changes (we are a master). The role is
    /// checked again under the backlog lock, which role switches take, so a
    /// stream never gets bytes of the wrong origin.
    fn append_stream(&self, shard: Option<usize>, bytes: &[u8], from_master: bool) {
        let mut wake: Vec<Arc<ConnectedReplica>> = Vec::new();
        let mut select_prefixed: Vec<u8>;
        {
            let mut backlog = self.backlog.write();
            if from_master == self.is_master() {
                return;
            }
            if !from_master && backlog.tx_block == TxBlockState::Pending && bytes != REPL_PING {
                // An EXEC's block begins with its first byte, ahead of the
                // SELECT that may come with it.
                backlog.tx_block = TxBlockState::Open;
                self.append_locked(&mut backlog, None, REPL_MULTI, false, &mut wake);
            }
            let payload: &[u8] = if !from_master
                && bytes != REPL_PING
                && bytes.starts_with(b"*")
                && !bytes.starts_with(b"*2\r\n$6\r\nSELECT\r\n")
            {
                let db = crate::connection::CURRENT_DB.get();
                if db != backlog.stream_db {
                    backlog.stream_db = db;
                    let db_str = db.to_string();
                    select_prefixed =
                        format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n", db_str.len(), db_str)
                            .into_bytes();
                    select_prefixed.extend_from_slice(bytes);
                    &select_prefixed
                } else {
                    bytes
                }
            } else {
                bytes
            };
            self.append_locked(&mut backlog, shard, payload, from_master, &mut wake);
        }
        self.wake_replicas(wake);
    }

    /// Begins an EXEC's block (see `TxStreamBlock`): `MULTI` goes out with
    /// the next byte streamed.
    fn tx_block_begin(&self) {
        self.backlog.write().tx_block = TxBlockState::Pending;
    }

    /// Ends an EXEC's block: `EXEC` if its `MULTI` went out, else nothing.
    fn tx_block_end(&self) {
        let mut wake = Vec::new();
        {
            let mut backlog = self.backlog.write();
            let state = std::mem::take(&mut backlog.tx_block);
            if state == TxBlockState::Open && self.is_master() {
                self.append_locked(&mut backlog, None, REPL_EXEC, false, &mut wake);
            }
        }
        self.wake_replicas(wake);
    }

    /// Appends `payload` to the backlog and the replicas' buffers (see
    /// `deliver`), under the backlog lock; replicas to wake go to `wake`.
    fn append_locked(
        &self,
        backlog: &mut ReplicationBacklog,
        shard: Option<usize>,
        payload: &[u8],
        from_master: bool,
        wake: &mut Vec<Arc<ConnectedReplica>>,
    ) {
        if from_master || self.backlog_active.load(Ordering::Relaxed) {
            let new_offset = self
                .master_repl_offset
                .fetch_add(payload.len() as u64, Ordering::SeqCst)
                + payload.len() as u64;
            backlog.append(payload, new_offset);
        }
        if self.has_replicas.load(Ordering::Relaxed) {
            let reps = self.replicas.read();
            let mut any_skipped = false;
            for rep in reps.values() {
                match rep.delivery(shard) {
                    Delivery::Send => {
                        if rep.append_pending(payload) {
                            wake.push(rep.clone());
                        }
                    }
                    Delivery::Buffer => {
                        if let Some(cut) = &rep.full_sync
                            && rep.append_pre(cut, payload)
                        {
                            wake.push(rep.clone());
                        }
                    }
                    Delivery::Skip => {
                        any_skipped = true;
                    }
                }
            }
            if any_skipped && !from_master {
                backlog.stream_db = usize::MAX;
            }
        }
        if self.has_migrations.load(Ordering::Relaxed) && !from_master {
            for rep in self.migrations.read().values() {
                let queued = match rep.delivery(shard) {
                    Delivery::Send => rep.append_pending(payload),
                    Delivery::Buffer => rep
                        .full_sync
                        .as_ref()
                        .is_some_and(|cut| rep.append_pre(cut, payload)),
                    Delivery::Skip => false,
                };
                if queued {
                    wake.push(rep.clone());
                }
            }
        }
    }

    /// Wakes the replicas `append_locked` queued bytes for, dropping those
    /// over their output limit.
    fn wake_replicas(&self, wake: Vec<Arc<ConnectedReplica>>) {
        for rep in &wake {
            if rep.is_overflowed() {
                // The writer may be blocked on the full socket.
                rep.drop_link();
            }
        }
        let dead: Vec<u64> = wake
            .iter()
            .filter(|rep| rep.sender.send(Vec::new()).is_err())
            .map(|rep| rep.id)
            .collect();
        if !dead.is_empty() {
            let mut reps = self.replicas.write();
            for id in dead {
                reps.remove(&id);
            }
            if reps.is_empty() {
                self.has_replicas.store(false, Ordering::Release);
            }
        }
    }

    pub fn format_role_resp(&self) -> Vec<u8> {
        let role = self.role.read().clone();
        let offset = self.master_repl_offset.load(Ordering::SeqCst);
        match role {
            ReplicationRole::Master => {
                let reps = self.replicas.read();
                let mut out = Vec::with_capacity(256);
                out.extend_from_slice(b"*3\r\n$6\r\nmaster\r\n:");
                out.extend_from_slice(offset.to_string().as_bytes());
                out.extend_from_slice(format!("\r\n*{}\r\n", reps.len()).as_bytes());
                for rep in reps.values() {
                    let rport = rep.listening_port.load(Ordering::SeqCst);
                    let rack = rep.ack_offset.load(Ordering::SeqCst);
                    let ip = rep.announced_ip.read().clone().unwrap_or_else(|| {
                        rep.ip
                            .map_or_else(|| "127.0.0.1".to_string(), |ip| ip.to_string())
                    });
                    out.extend_from_slice(format!("*3\r\n${}\r\n{}\r\n$", ip.len(), ip).as_bytes());
                    let rport_s = rport.to_string();
                    out.extend_from_slice(rport_s.len().to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(rport_s.as_bytes());
                    out.extend_from_slice(b"\r\n:");
                    out.extend_from_slice(rack.to_string().as_bytes());
                    out.extend_from_slice(b"\r\n");
                }
                out
            }
            ReplicationRole::Slave {
                master_host,
                master_port,
                link_status,
                sync_in_progress,
            } => {
                let mut out = Vec::with_capacity(128);
                out.extend_from_slice(b"*5\r\n$5\r\nslave\r\n$");
                out.extend_from_slice(master_host.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(master_host.as_bytes());
                out.extend_from_slice(format!("\r\n:{}\r\n$", master_port).as_bytes());
                let phase = if sync_in_progress && self.loading.load(Ordering::Relaxed) {
                    LINK_SYNC
                } else {
                    self.link_phase.load(Ordering::Relaxed)
                };
                let state_str = link_state_name(link_status == "up", phase);
                out.extend_from_slice(state_str.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(state_str.as_bytes());
                // Redis shows the offset of what was processed from the
                // master, -1 while there is none.
                let shown: i64 = if self.has_current_master_data() {
                    offset as i64
                } else {
                    -1
                };
                out.extend_from_slice(format!("\r\n:{}\r\n", shown).as_bytes());
                out
            }
        }
    }

    /// The `slaveN:` lines and `connected_slaves` count of INFO, for
    /// masters and replicas alike.
    fn format_info_replicas(&self) -> (usize, String) {
        let reps = self.replicas.read();
        // One `slaveN:` line per replica, oldest first, as Redis.
        let mut sorted: Vec<_> = reps.values().collect();
        sorted.sort_by_key(|r| r.id);
        let now = unix_secs();
        let mut slaves = String::new();
        for (i, rep) in sorted.iter().enumerate() {
            let ip = rep.announced_ip.read().clone().unwrap_or_else(|| {
                rep.ip
                    .map_or_else(|| "127.0.0.1".to_string(), |ip| ip.to_string())
            });
            let _ = std::fmt::Write::write_fmt(
                &mut slaves,
                format_args!(
                    "slave{}:ip={},port={},state={},offset={},lag={}\r\n",
                    i,
                    ip,
                    rep.listening_port.load(Ordering::SeqCst),
                    rep.state_name(),
                    rep.ack_offset.load(Ordering::SeqCst),
                    now.saturating_sub(rep.last_ack_time.load(Ordering::SeqCst)),
                ),
            );
        }
        (reps.len(), slaves)
    }

    /// The history and backlog part of INFO replication, the same on
    /// masters and replicas (Redis).
    fn format_info_history(&self) -> String {
        let backlog = self.backlog.read();
        let ids = self.ids.read().clone();
        let offset = self.master_repl_offset.load(Ordering::SeqCst);
        format!(
            "master_replid:{}\r\n\
             master_replid2:{}\r\n\
             master_repl_offset:{}\r\n\
             second_repl_offset:{}\r\n\
             repl_backlog_active:{}\r\n\
             repl_backlog_size:{}\r\n\
             repl_backlog_first_byte_offset:{}\r\n\
             repl_backlog_histlen:{}\r\n",
            ids.replid,
            ids.replid2,
            offset,
            ids.second_offset,
            // Like Redis: 0 until a replica (or our own master) needs it.
            u8::from(self.replication_active.load(Ordering::Relaxed)),
            backlog.max_size,
            backlog.first_byte_offset,
            backlog.len()
        )
    }

    pub fn format_info_replication(&self) -> String {
        let role = self.role.read().clone();
        let (connected, slaves) = self.format_info_replicas();
        let history = self.format_info_history();
        match role {
            ReplicationRole::Master => format!(
                "# Replication\r\n\
                 role:master\r\n\
                 connected_slaves:{}\r\n\
                 {}\
                 master_failover_state:{}\r\n\
                 repl_backpressure_congested_replicas:{}\r\n\
                 repl_backpressure_delayed_writes:{}\r\n\
                 {}",
                connected,
                slaves,
                self.failover_state_name(),
                congested_replicas(),
                REPL_BACKPRESSURE_DELAYED_WRITES.load(Ordering::Relaxed),
                history
            ),
            ReplicationRole::Slave {
                master_host,
                master_port,
                link_status,
                sync_in_progress,
            } => {
                let processed = if self.has_current_master_data() {
                    self.master_repl_offset.load(Ordering::SeqCst)
                } else {
                    0
                };
                let read_ahead = if self.has_current_master_data() {
                    self.master_read_ahead.load(Ordering::Relaxed)
                } else {
                    0
                };
                let last_io = self.last_master_io_secs.load(Ordering::Relaxed);
                let last_io_ago: i64 = if last_io > 0 {
                    unix_secs().saturating_sub(last_io) as i64
                } else {
                    -1
                };
                let priority = self.replica_priority.load(Ordering::Relaxed);
                let ro = i32::from(crate::connection::REPLICA_READ_ONLY.load(Ordering::Relaxed));
                let now_ms = unix_ms();
                let down_since = self.link_down_since_ms.load(Ordering::Relaxed);
                let down_line = if link_status == "up" {
                    String::new()
                } else {
                    format!(
                        "master_link_down_since_seconds:{}\r\n",
                        if down_since > 0 {
                            (now_ms.saturating_sub(down_since) / 1000) as i64
                        } else {
                            -1
                        }
                    )
                };
                let disconnected_ms = self.total_disconnect_ms.load(Ordering::Relaxed)
                    + if down_since > 0 {
                        now_ms.saturating_sub(down_since)
                    } else {
                        0
                    };
                format!(
                    "# Replication\r\n\
                     role:slave\r\n\
                     master_host:{}\r\n\
                     master_port:{}\r\n\
                     master_link_status:{}\r\n\
                     master_last_io_seconds_ago:{}\r\n\
                     master_sync_in_progress:{}\r\n\
                     {}\
                     master_current_sync_attempts:{}\r\n\
                     master_total_sync_attempts:{}\r\n\
                     total_disconnect_time_sec:{}\r\n\
                     slave_read_repl_offset:{}\r\n\
                     slave_repl_offset:{}\r\n\
                     slave_priority:{}\r\n\
                     slave_read_only:{}\r\n\
                     connected_slaves:{}\r\n\
                     {}\
                     master_failover_state:{}\r\n\
                     {}",
                    master_host,
                    master_port,
                    link_status,
                    last_io_ago,
                    i32::from(sync_in_progress),
                    down_line,
                    self.current_sync_attempts.load(Ordering::Relaxed),
                    self.total_sync_attempts.load(Ordering::Relaxed),
                    disconnected_ms / 1000,
                    processed + read_ahead,
                    processed,
                    priority,
                    ro,
                    connected,
                    slaves,
                    self.failover_state_name(),
                    history,
                )
            }
        }
    }
}

/// Redis's coordinated failover states (INFO `master_failover_state`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FailoverPhase {
    #[default]
    None,
    /// Writes are paused; waiting for a replica to ack everything.
    WaitForSync,
    /// We turned into the target's replica and asked it to take over.
    InProgress,
}

#[derive(Default)]
struct Failover {
    phase: FailoverPhase,
    /// TO host port, or the replica found caught up.
    target: Option<(String, u16)>,
    force: bool,
    deadline: Option<std::time::Instant>,
}

/// A parsed `FAILOVER [TO host port [FORCE]] [TIMEOUT ms]`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FailoverRequest {
    pub target: Option<(String, u16)>,
    pub force: bool,
    pub timeout_ms: u64,
}

impl ReplicationHub {
    /// Our replication id (a replica's is its master's).
    pub fn current_replid(&self) -> String {
        self.ids.read().replid.clone()
    }

    pub fn failover_phase(&self) -> FailoverPhase {
        self.failover.lock().phase
    }

    fn failover_state_name(&self) -> &'static str {
        match self.failover_phase() {
            FailoverPhase::None => "no-failover",
            FailoverPhase::WaitForSync => "waiting-for-sync",
            FailoverPhase::InProgress => "failover-in-progress",
        }
    }

    /// The online replica listening on `host:port` (as INFO lists it).
    fn find_replica(&self, host: &str, port: u16) -> Option<Arc<ConnectedReplica>> {
        self.replicas
            .read()
            .values()
            .find(|r| r.listening_port.load(Ordering::SeqCst) == port as u64 && r.addr_ip() == host)
            .cloned()
    }

    /// FAILOVER: validates the request as Redis does, pauses writes and
    /// starts the task that fails over once a replica has caught up.
    pub fn start_failover(
        self: &Arc<Self>,
        req: FailoverRequest,
        router: crate::router::Router,
    ) -> Result<(), String> {
        let mut f = self.failover.lock();
        if f.phase != FailoverPhase::None {
            return Err("FAILOVER already in progress.".into());
        }
        if self.is_slave() {
            return Err("FAILOVER is not valid when server is a replica.".into());
        }
        if self.replicas.read().is_empty() {
            return Err("FAILOVER requires connected replicas.".into());
        }
        if req.force && (req.timeout_ms == 0 || req.target.is_none()) {
            return Err(
                "FAILOVER with force option requires both a timeout and target HOST and IP.".into(),
            );
        }
        if let Some((host, port)) = &req.target {
            match self.find_replica(host, *port) {
                None => return Err("FAILOVER target HOST and PORT is not a replica.".into()),
                Some(r) if !r.is_online() => {
                    return Err("FAILOVER target replica is not online.".into());
                }
                Some(_) => crate::log_notice!("FAILOVER requested to {}:{}.", host, port),
            }
        } else {
            crate::log_notice!("FAILOVER requested to any replica.");
        }
        *f = Failover {
            phase: FailoverPhase::WaitForSync,
            target: req.target,
            force: req.force,
            deadline: (req.timeout_ms > 0).then(|| {
                std::time::Instant::now() + std::time::Duration::from_millis(req.timeout_ms)
            }),
        };
        drop(f);
        // Until the failover ends either way (Redis pauses with no end).
        crate::connection::set_client_pause(u64::MAX / 4, true);
        let hub = self.clone();
        monoio::spawn(async move { hub.drive_failover(router).await });
        Ok(())
    }

    /// Waits (writes paused) for the target, or any replica, to ack the
    /// whole stream, then turns us into its replica with a PSYNC FAILOVER
    /// request; or gives up at the timeout (failing over anyway with FORCE).
    async fn drive_failover(self: Arc<Self>, router: crate::router::Router) {
        let mut asked_at: Option<std::time::Instant> = None;
        loop {
            // Writes that passed the pause before it began finish first:
            // until then the offset isn't final, and one landing after we
            // turned into a replica would never be replicated.
            if crate::connection::writes_running() > 0
                || !streams_flushed(self.port, router.num_shards)
            {
                if self.failover_phase() != FailoverPhase::WaitForSync {
                    return;
                }
                monoio::time::sleep(std::time::Duration::from_millis(1)).await;
                continue;
            }
            {
                let mut f = self.failover.lock();
                if f.phase != FailoverPhase::WaitForSync {
                    return;
                }
                let offset = self.master_repl_offset.load(Ordering::SeqCst);
                let caught_up = |r: &ConnectedReplica| {
                    r.is_online() && r.ack_offset.load(Ordering::SeqCst) == offset
                };
                let synced = match &f.target {
                    Some((host, port)) => self
                        .find_replica(host, *port)
                        .filter(|r| caught_up(r))
                        .map(|_| (host.clone(), *port)),
                    None => self
                        .replicas
                        .read()
                        .values()
                        .find(|r| caught_up(r))
                        .map(|r| (r.addr_ip(), r.listening_port.load(Ordering::SeqCst) as u16)),
                };
                let timed_out = f.deadline.is_some_and(|d| std::time::Instant::now() >= d);
                let go = match synced {
                    Some(t) => {
                        crate::log_notice!(
                            "Failover target {}:{} is synced, failing over.",
                            t.0,
                            t.1
                        );
                        Some(t)
                    }
                    None if timed_out && f.force => {
                        let t = f.target.clone().expect("FORCE requires a target");
                        crate::log_notice!(
                            "FAILOVER to {}:{} time out exceeded, failing over.",
                            t.0,
                            t.1
                        );
                        Some(t)
                    }
                    None if timed_out => {
                        drop(f);
                        self.abort_failover("Replica never caught up before timeout");
                        return;
                    }
                    None => None,
                };
                if let Some((host, port)) = go {
                    f.phase = FailoverPhase::InProgress;
                    f.target = Some((host.clone(), port));
                    self.failover_in_progress.store(true, Ordering::SeqCst);
                    drop(f);
                    start_replica_sync(self.port, host, port, router);
                    return;
                }
            }
            // Replicas ack once a second on their own; ask more often.
            if asked_at.is_none_or(|t| t.elapsed() >= std::time::Duration::from_millis(100)) {
                asked_at = Some(std::time::Instant::now());
                propagate_bytes(
                    self.port,
                    b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n",
                );
            }
            monoio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// Ends a failover that did not happen: back to master if we had
    /// turned into the target's replica, writes resumed.
    pub fn abort_failover(&self, why: &str) -> bool {
        let phase = {
            let f = self.failover.lock();
            if f.phase == FailoverPhase::None {
                return false;
            }
            match &f.target {
                Some((h, p)) => crate::log_notice!("FAILOVER to {}:{} aborted: {}", h, p, why),
                None => crate::log_notice!("FAILOVER to any replica aborted: {}", why),
            }
            f.phase
        };
        if phase == FailoverPhase::InProgress {
            self.stop_sync();
            self.make_master();
        }
        self.clear_failover();
        true
    }

    /// The failover is over (done or aborted): writes resume. After a
    /// successful one we are the new master's replica, so they get
    /// -READONLY.
    fn clear_failover(&self) {
        *self.failover.lock() = Failover::default();
        self.failover_in_progress.store(false, Ordering::SeqCst);
        crate::connection::unpause_clients();
    }
}

pub static HAS_ACTIVE_REPLICATION: AtomicBool = AtomicBool::new(false);
pub static HAS_SLAVE_INSTANCE: AtomicBool = AtomicBool::new(false);

/// Full-sync loads running in this process, so commands pay one relaxed
/// load and only look up their server's flag while some load runs.
static FULL_SYNC_LOADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// True while the server on `port` loads a master's full-sync RDB, or its
/// own RDB / AOF at startup, when data commands are refused with `-LOADING`
/// like in Redis.
#[inline]
pub fn is_loading(port: u16) -> bool {
    FULL_SYNC_LOADS.load(Ordering::Relaxed) != 0 && {
        let hub = get_replication_hub(port);
        hub.loading.load(Ordering::Relaxed) || hub.startup_loading.load(Ordering::Relaxed)
    }
}

/// Startup: the server on `port` is about to load its dataset while it
/// already serves clients (`INFO` shows `loading:1`, data commands get
/// `-LOADING`). Idempotent: every shard calls it before its load.
pub fn begin_startup_loading(port: u16) {
    if !get_replication_hub(port)
        .startup_loading
        .swap(true, Ordering::SeqCst)
    {
        FULL_SYNC_LOADS.fetch_add(1, Ordering::SeqCst);
    }
}

/// Startup: every shard of the server on `port` loaded its part.
pub fn end_startup_loading(port: u16) {
    if get_replication_hub(port)
        .startup_loading
        .swap(false, Ordering::SeqCst)
    {
        FULL_SYNC_LOADS.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Whether the server on `port` is still loading its dataset at startup.
#[inline]
pub fn is_startup_loading(port: u16) -> bool {
    FULL_SYNC_LOADS.load(Ordering::Relaxed) != 0
        && get_replication_hub(port)
            .startup_loading
            .load(Ordering::Relaxed)
}

/// How long a command waits for a full-sync load to end before it is
/// answered `-LOADING` (see [`wait_out_short_load`]).
const SHORT_LOAD_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// Waits (in 1 ms slices, at most [`SHORT_LOAD_WAIT`]) for the full-sync
/// load on `port` to end; returns whether it did. A Redis replica loading a
/// small RDB is busy on its one thread, so a command arriving meanwhile just
/// waits the millisecond and runs; only a long load (Redis serves events
/// between chunks of one) answers `-LOADING`. Rudis's shards answered
/// `-LOADING` at once even for a millisecond-long load, so a client polling
/// a replica right as it synced got errors Redis never gives.
pub async fn wait_out_short_load(port: u16) -> bool {
    let start = std::time::Instant::now();
    while is_loading(port) {
        if start.elapsed() >= SHORT_LOAD_WAIT {
            return false;
        }
        monoio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    true
}

/// Marks `hub` as loading until dropped, so a panicking load clears it too.
struct LoadingGuard<'a>(&'a ReplicationHub);

impl<'a> LoadingGuard<'a> {
    fn new(hub: &'a ReplicationHub) -> Self {
        hub.loading.store(true, Ordering::Relaxed);
        FULL_SYNC_LOADS.fetch_add(1, Ordering::Relaxed);
        Self(hub)
    }
}

impl Drop for LoadingGuard<'_> {
    fn drop(&mut self) {
        self.0.loading.store(false, Ordering::Relaxed);
        FULL_SYNC_LOADS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Marks a replica's full-sync snapshot as being sent until dropped: the
/// replica shows `state=wait_bgsave`, and `INFO` `rdb_bgsave_in_progress:1`
/// (Redis forks a BGSAVE for it).
pub struct SnapshotSending {
    hub: Arc<ReplicationHub>,
    rep: Arc<ConnectedReplica>,
}

impl SnapshotSending {
    pub fn new(hub: &Arc<ReplicationHub>, rep: &Arc<ConnectedReplica>) -> Self {
        rep.sending_snapshot.store(true, Ordering::Relaxed);
        hub.snapshots_sending.fetch_add(1, Ordering::Relaxed);
        Self {
            hub: hub.clone(),
            rep: rep.clone(),
        }
    }
}

impl Drop for SnapshotSending {
    fn drop(&mut self) {
        self.rep.sending_snapshot.store(false, Ordering::Relaxed);
        self.hub.snapshots_sending.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Whether the server on `port` is sending a replica its full-sync snapshot.
pub fn sending_snapshot(port: u16) -> bool {
    get_replication_hub(port)
        .snapshots_sending
        .load(Ordering::Relaxed)
        != 0
}

/// Whether the server on `port` loads a master's full sync asynchronously
/// (`INFO` `async_loading:1`).
#[inline]
pub fn is_async_loading(port: u16) -> bool {
    FULL_SYNC_LOADS.load(Ordering::Relaxed) != 0
        && get_replication_hub(port)
            .async_loading
            .load(Ordering::Relaxed)
}

/// Marks `hub` as loading asynchronously until dropped.
struct AsyncLoadingGuard<'a>(&'a ReplicationHub);

impl<'a> AsyncLoadingGuard<'a> {
    fn new(hub: &'a ReplicationHub) -> Self {
        hub.async_loading.store(true, Ordering::Relaxed);
        FULL_SYNC_LOADS.fetch_add(1, Ordering::Relaxed);
        Self(hub)
    }
}

impl Drop for AsyncLoadingGuard<'_> {
    fn drop(&mut self) {
        self.0.async_loading.store(false, Ordering::Relaxed);
        FULL_SYNC_LOADS.fetch_sub(1, Ordering::Relaxed);
    }
}

static REPLICATION_HUBS: LazyLock<RwLock<HashMap<u16, Arc<ReplicationHub>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

pub fn get_replication_hub(port: u16) -> Arc<ReplicationHub> {
    {
        let hubs = REPLICATION_HUBS.read();
        if let Some(hub) = hubs.get(&port) {
            return hub.clone();
        }
    }
    let mut hubs = REPLICATION_HUBS.write();
    hubs.entry(port)
        .or_insert_with(|| Arc::new(ReplicationHub::new(port)))
        .clone()
}

thread_local! {
    /// The hub this thread used last: a shard thread always writes to its
    /// own server's, so the per-write paths skip the global map (its lock,
    /// the port hash and an Arc refcount bump, all shared between threads).
    static CACHED_HUB: std::cell::Cell<Option<(u16, &'static ReplicationHub)>> =
        const { std::cell::Cell::new(None) };
}

/// The hub for `port`, from this thread's cache when it can: for the
/// per-write paths. Hubs are never removed from the map, so a hub can be
/// held for good; the one `Arc` leaked per thread and port keeps it alive.
#[inline]
pub fn cached_hub(port: u16) -> &'static ReplicationHub {
    if let Some((p, hub)) = CACHED_HUB.get()
        && p == port
    {
        return hub;
    }
    let hub: &'static ReplicationHub = Box::leak(Box::new(get_replication_hub(port)));
    CACHED_HUB.set(Some((port, hub)));
    hub
}

static REPL_BACKLOG_SIZE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(1024 * 1024);

/// `repl-backlog-size` in bytes.
pub fn repl_backlog_size() -> usize {
    REPL_BACKLOG_SIZE.load(Ordering::Relaxed)
}

/// Sets `repl-backlog-size` and resizes every existing backlog, keeping
/// its most recent history.
pub fn set_repl_backlog_size(bytes: usize) {
    let bytes = bytes.max(16 * 1024);
    REPL_BACKLOG_SIZE.store(bytes, Ordering::Relaxed);
    for hub in REPLICATION_HUBS.read().values() {
        hub.backlog.write().resize(bytes);
    }
}

#[inline(always)]
pub fn has_connected_replicas(port: u16) -> bool {
    if !HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed) {
        return false;
    }
    let hub = cached_hub(port);
    hub.replication_active.load(Ordering::Relaxed)
        && (hub.has_replicas.load(Ordering::Relaxed)
            || hub.backlog_active.load(Ordering::Relaxed)
            || hub.has_migrations.load(Ordering::Relaxed))
}

#[inline(always)]
pub fn get_connected_replicas_count(port: u16) -> usize {
    if !HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed) {
        return 0;
    }
    let hub = cached_hub(port);
    if hub.has_replicas.load(Ordering::Relaxed) {
        hub.replicas.read().len()
    } else {
        0
    }
}

/// `shutdown-timeout`: seconds a master shutting down waits for its
/// replicas to acknowledge everything it sent (Redis's default, 10; 0
/// doesn't wait).
pub static SHUTDOWN_TIMEOUT_SECS: AtomicU64 = AtomicU64::new(10);

/// Unix ms at which a shutdown waiting for replicas gives up, 0 when none
/// is waiting (INFO `shutdown_in_milliseconds`).
pub static SHUTDOWN_DEADLINE_MS: AtomicU64 = AtomicU64::new(0);

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// INFO `shutdown_in_milliseconds`: how long a shutdown keeps waiting for
/// replicas, or 0.
pub fn shutdown_in_milliseconds() -> u64 {
    match SHUTDOWN_DEADLINE_MS.load(Ordering::Relaxed) {
        0 => 0,
        deadline => deadline.saturating_sub(unix_ms()).max(1),
    }
}

/// Before a master shuts down (SHUTDOWN, SIGTERM), as Redis does: pauses
/// writes so the stream stops growing, then waits up to `shutdown-timeout`
/// for every replica to acknowledge all of it, so a failover to any of
/// them loses no acknowledged write. Logs which replicas lag. A replica,
/// or a master without replicas, doesn't wait.
///
/// Returns false if `SHUTDOWN ABORT` cancelled the shutdown meanwhile.
/// Several shutdowns (SHUTDOWN from several clients, SIGTERM) may wait at
/// once; each counts as a blocked client while it waits.
pub async fn wait_replicas_before_shutdown(port: u16, shards: usize) -> bool {
    let secs = SHUTDOWN_TIMEOUT_SECS.load(Ordering::Relaxed);
    let hub = get_replication_hub(port);
    if secs == 0 || hub.is_slave() || hub.replicas.read().is_empty() {
        return true;
    }
    let aborts = SHUTDOWN_ABORTS.load(Ordering::SeqCst);
    SHUTDOWN_WAITERS.fetch_add(1, Ordering::SeqCst);
    let _blocked = WaitBlocked::new(0);
    let aborted = || SHUTDOWN_ABORTS.load(Ordering::SeqCst) != aborts;
    crate::connection::set_client_pause(secs * 1000 + 1000, true);
    crate::log_notice!("Waiting for replicas before shutting down.");
    let deadline = unix_ms() + secs * 1000;
    SHUTDOWN_DEADLINE_MS.store(deadline, Ordering::Relaxed);
    // Writes that passed the pause before it began finish first, so the
    // offset waited for includes them.
    while (crate::connection::writes_running() > 0 || !streams_flushed(port, shards))
        && unix_ms() < deadline
        && !aborted()
    {
        monoio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    let target = hub.master_repl_offset.load(Ordering::SeqCst);
    let in_sync = |r: &ConnectedReplica| r.ack_offset.load(Ordering::SeqCst) >= target;
    let mut asked_at = 0u64;
    loop {
        let all_in_sync = hub.replicas.read().values().all(|r| in_sync(r));
        let now = unix_ms();
        if all_in_sync || now >= deadline || aborted() {
            break;
        }
        // Replicas ack once a second on their own; ask more often.
        if now >= asked_at + 100 {
            asked_at = now;
            propagate_bytes(port, b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n");
        }
        monoio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let last = SHUTDOWN_WAITERS.fetch_sub(1, Ordering::SeqCst) == 1;
    let resume = || {
        if last {
            SHUTDOWN_DEADLINE_MS.store(0, Ordering::Relaxed);
            crate::connection::unpause_clients();
        }
    };
    if aborted() {
        resume();
        return false;
    }
    let (mut synced, mut total) = (0, 0);
    let now_secs = unix_secs();
    for r in hub.replicas.read().values() {
        total += 1;
        if in_sync(r) {
            synced += 1;
            continue;
        }
        let ip = r.announced_ip.read().clone().unwrap_or_else(|| {
            r.ip.map_or_else(|| "127.0.0.1".to_string(), |ip| ip.to_string())
        });
        crate::log_warning!(
            "Lagging replica {}:{} reported offset {} behind master, lag={}, state={}.",
            ip,
            r.listening_port.load(Ordering::SeqCst),
            target.saturating_sub(r.ack_offset.load(Ordering::SeqCst)),
            now_secs.saturating_sub(r.last_ack_time.load(Ordering::SeqCst)),
            r.state_name()
        );
    }
    crate::log_notice!(
        "{} of {} replicas are in sync when shutting down.",
        synced,
        total
    );
    resume();
    true
}

/// Shutdowns waiting for replicas (see `wait_replicas_before_shutdown`).
static SHUTDOWN_WAITERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
/// Bumped by `SHUTDOWN ABORT`: waiting shutdowns see it and give up.
static SHUTDOWN_ABORTS: AtomicU64 = AtomicU64::new(0);

/// `SHUTDOWN ABORT`: cancels the shutdowns waiting for replicas (their
/// clients get an error; a SIGTERM's server stays up). False if none.
pub fn abort_shutdown() -> bool {
    if SHUTDOWN_WAITERS.load(Ordering::SeqCst) == 0 {
        return false;
    }
    SHUTDOWN_ABORTS.fetch_add(1, Ordering::SeqCst);
    crate::log_warning!("Shutdown manually aborted.");
    true
}

impl ReplicationHub {
    /// INFO `mem_total_replication_buffers`: the backlog plus the stream
    /// bytes buffered for each replica.
    pub fn replication_buffer_bytes(&self) -> usize {
        let backlog = self.backlog.read().len();
        let replicas: usize = self
            .replicas
            .read()
            .values()
            .map(|r| r.pending.lock().len() + r.inflight.load(Ordering::Relaxed))
            .sum();
        backlog + replicas
    }
}

/// `REPLCONF ACK <offset> [FACK <aofoffset>]`, as a replica acks.
fn replconf_ack(offset: u64, fsynced: Option<u64>) -> String {
    let off = offset.to_string();
    match fsynced {
        None => format!(
            "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n",
            off.len(),
            off
        ),
        Some(f) => {
            let f = f.to_string();
            format!(
                "*5\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n$4\r\nFACK\r\n${}\r\n{}\r\n",
                off.len(),
                off,
                f.len(),
                f
            )
        }
    }
}

/// Clients blocked in WAIT / WAITAOF (counted in INFO `blocked_clients`).
pub static WAIT_BLOCKED_CLIENTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Clients blocked in WAIT / WAITAOF, by client id, with what `CLIENT
/// UNBLOCK` asked for (0: nothing yet, 1: timeout, 2: error).
static WAIT_UNBLOCK: LazyLock<Mutex<HashMap<u64, u8>>> = LazyLock::new(Default::default);

/// `CLIENT UNBLOCK <id> [TIMEOUT|ERROR]` for a client blocked in WAIT or
/// WAITAOF: it returns at once, with what it has (TIMEOUT) or an UNBLOCKED
/// error. False if that client isn't blocked there.
pub fn unblock_waiter(client_id: u64, error: bool) -> bool {
    match WAIT_UNBLOCK.lock().get_mut(&client_id) {
        Some(flag) => {
            *flag = if error { 2 } else { 1 };
            true
        }
        None => false,
    }
}

/// Why a WAIT / WAITAOF ended early.
#[derive(Debug, PartialEq, Eq)]
pub enum WaitError {
    /// CLIENT UNBLOCK ... ERROR.
    Unblocked,
    /// WAITAOF's local copy while AOF was turned off.
    AofOff,
    /// This master became a replica while the client waited: like Redis,
    /// it gets `-UNBLOCKED` and its connection is closed (no write it
    /// could wait for will reach replicas from here any more).
    Demoted,
}

/// Redis's reply to a client blocked when its master turns into a replica.
pub const DEMOTED_UNBLOCK_REPLY: &[u8] =
    b"-UNBLOCKED force unblock from blocking operation, instance state changed (master -> replica?)\r\n";

/// Counts a client in [`WAIT_BLOCKED_CLIENTS`] (and makes it unblockable
/// by id, if it has one) while it lives.
struct WaitBlocked(u64);

impl WaitBlocked {
    fn new(client_id: u64) -> Self {
        WAIT_BLOCKED_CLIENTS.fetch_add(1, Ordering::Relaxed);
        if client_id != 0 {
            WAIT_UNBLOCK.lock().insert(client_id, 0);
        }
        Self(client_id)
    }

    fn unblock_request(&self) -> u8 {
        if self.0 == 0 {
            return 0;
        }
        WAIT_UNBLOCK.lock().get(&self.0).copied().unwrap_or(0)
    }
}

impl Drop for WaitBlocked {
    fn drop(&mut self) {
        WAIT_BLOCKED_CLIENTS.fetch_sub(1, Ordering::Relaxed);
        if self.0 != 0 {
            WAIT_UNBLOCK.lock().remove(&self.0);
        }
    }
}

/// WAITAOF's local copy: every shard's AOF bytes appended when WAITAOF
/// ran, which are fsynced once each shard's fsynced count reaches them.
pub struct LocalAofTarget {
    progress: Vec<Arc<crate::aof::AofProgress>>,
    target: Vec<u64>,
}

impl LocalAofTarget {
    pub fn now(port: u16, shards: usize) -> Self {
        let progress = crate::aof::aof_progress_all(port, shards);
        let target = progress
            .iter()
            .map(|p| p.appended.load(Ordering::Acquire))
            .collect();
        Self { progress, target }
    }

    pub fn fsynced(&self) -> bool {
        self.progress
            .iter()
            .zip(&self.target)
            .all(|(p, &t)| p.fsynced.load(Ordering::Acquire) >= t)
    }
}

impl ReplicationHub {
    /// Replicas that acknowledged `target` (or, with `aof`, fsynced it to
    /// their AOF). Before any write every replica counts.
    fn count_acks(&self, target: u64, aof: bool) -> usize {
        let reps = self.replicas.read();
        reps.values()
            .filter(|r| {
                if aof {
                    r.aof_acks.load(Ordering::SeqCst)
                        && r.aof_ack_offset.load(Ordering::SeqCst) >= target
                } else {
                    r.ack_offset.load(Ordering::SeqCst) >= target
                }
            })
            .count()
    }
}

/// WAIT: blocks until `numreplicas` replicas acknowledged every write so
/// far, or `timeout_ms` passes (0 = no timeout); returns how many did.
pub async fn wait_replicas(port: u16, numreplicas: usize, timeout_ms: u64) -> usize {
    wait_replicas_for(0, port, numreplicas, timeout_ms)
        .await
        .unwrap_or(0)
}

/// [`wait_replicas`] for client `client_id`, which CLIENT UNBLOCK can end.
pub async fn wait_replicas_for(
    client_id: u64,
    port: u16,
    numreplicas: usize,
    timeout_ms: u64,
) -> Result<usize, WaitError> {
    wait_acks(
        client_id,
        port,
        numreplicas,
        timeout_ms,
        false,
        None,
        false,
        &|| true,
    )
    .await
    .map(|r| r.1)
}

/// WAITAOF: like WAIT, but counts replicas that fsynced the writes to
/// their AOF, and with `numlocal` also waits for `local` (this server's
/// AOF fsync; `None` without AOF). Returns (local fsynced, replicas).
pub async fn wait_aof(
    client_id: u64,
    port: u16,
    local: Option<LocalAofTarget>,
    numlocal: usize,
    numreplicas: usize,
    timeout_ms: u64,
    aof_on: impl Fn() -> bool,
) -> Result<(bool, usize), WaitError> {
    let need_local = numlocal > 0;
    let res = wait_acks(
        client_id,
        port,
        numreplicas,
        timeout_ms,
        true,
        local.as_ref(),
        need_local,
        &aof_on,
    )
    .await?;
    // AOF turned off while waiting for the local copy (Redis's error).
    if need_local && !aof_on() {
        return Err(WaitError::AofOff);
    }
    Ok(res)
}

#[allow(clippy::too_many_arguments)]
async fn wait_acks(
    client_id: u64,
    port: u16,
    numreplicas: usize,
    timeout_ms: u64,
    aof: bool,
    local: Option<&LocalAofTarget>,
    need_local: bool,
    aof_on: &dyn Fn() -> bool,
) -> Result<(bool, usize), WaitError> {
    let hub = get_replication_hub(port);
    let start = std::time::Instant::now();
    let timeout = std::time::Duration::from_millis(timeout_ms);
    let target_offset = hub.master_repl_offset.load(Ordering::SeqCst);
    let mut blocked = None;
    let mut asked_at: Option<std::time::Instant> = None;
    loop {
        if need_local && !aof_on() {
            return Ok((false, hub.count_acks(target_offset, aof)));
        }
        let local_ok = local.is_some_and(|l| l.fsynced());
        let count = hub.count_acks(target_offset, aof);
        let done = count >= numreplicas && (local_ok || !need_local);
        let unblock = blocked.as_ref().map_or(0, WaitBlocked::unblock_request);
        if unblock == 2 {
            return Err(WaitError::Unblocked);
        }
        if hub.is_slave() {
            return Err(WaitError::Demoted);
        }
        if done || unblock == 1 || (timeout_ms > 0 && start.elapsed() >= timeout) {
            return Ok((local_ok, count));
        }
        blocked.get_or_insert_with(|| WaitBlocked::new(client_id));
        // Ask for acks now, like Redis: replicas otherwise report their
        // offset once a second, so every WAIT took ~1 s. The request goes
        // into the stream after the writes being waited for, and a replica
        // acks only once it has applied up to it. Asked again each second
        // in case a replica (re)connected meanwhile.
        if count < numreplicas
            && HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed)
            && asked_at.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(1))
        {
            asked_at = Some(std::time::Instant::now());
            propagate_bytes(port, b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n");
        }
        // Polled every ms at first (acks usually come within a few), then
        // less often for long waits.
        let poll = if start.elapsed() < std::time::Duration::from_millis(100) {
            1
        } else {
            10
        };
        monoio::time::sleep(std::time::Duration::from_millis(poll)).await;
    }
}

thread_local! {
    /// Set while this shard thread re-applies data that is already on the
    /// replicas (`DEBUG LOADAOF` replaying the shard's AOF): nothing it
    /// changes must be propagated again.
    static PROPAGATION_SUPPRESSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Suppresses replication propagation from this thread until dropped.
pub struct SuppressPropagation {
    prev: bool,
}

impl SuppressPropagation {
    pub fn new() -> Self {
        Self {
            prev: PROPAGATION_SUPPRESSED.replace(true),
        }
    }
}

impl Default for SuppressPropagation {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SuppressPropagation {
    fn drop(&mut self) {
        PROPAGATION_SUPPRESSED.set(self.prev);
    }
}

/// A shard's bytes held back during a mailbox burst (see
/// [`begin_stream_batch`]): counted when held (`appended`) and when handed
/// to the stream (`flushed`), so a connection can wait, before replying,
/// until every shard has streamed what it held.
#[derive(Debug, Default)]
pub struct StreamProgress {
    pub appended: AtomicU64,
    pub flushed: AtomicU64,
}

static STREAM_PROGRESS: LazyLock<Mutex<HashMap<(u16, usize), &'static StreamProgress>>> =
    LazyLock::new(Default::default);

thread_local! {
    /// This thread's view of [`STREAM_PROGRESS`] for one port, indexed by
    /// shard: replies look shards up without the global lock.
    static PROGRESS_CACHE: std::cell::RefCell<(u16, Vec<&'static StreamProgress>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
}

/// A shard's stream counters. One per (port, shard), never freed: there
/// are only as many as shards a process ever ran.
pub fn stream_progress(port: u16, shard: usize) -> &'static StreamProgress {
    PROGRESS_CACHE.with(|c| {
        let mut c = c.borrow_mut();
        if c.0 != port {
            c.0 = port;
            c.1.clear();
        }
        while c.1.len() <= shard {
            let s = c.1.len();
            let p = *STREAM_PROGRESS
                .lock()
                .entry((port, s))
                .or_insert_with(|| Box::leak(Box::default()));
            c.1.push(p);
        }
        c.1[shard]
    })
}

/// What a shard thread holds back for the replication stream during one
/// mailbox burst: every shard used to take the stream's lock once per
/// write, and with a replica attached eight shards spent most of their
/// time waiting on it (SET 2.28M -> 0.48M ops/s). Now each takes it once
/// per burst.
#[derive(Default)]
struct StreamBuf {
    active: bool,
    port: u16,
    shard: usize,
    /// The DB the held bytes were written in (a change flushes first).
    db: usize,
    held: u64,
    bytes: Vec<u8>,
    progress: Option<&'static StreamProgress>,
}

thread_local! {
    static STREAM_BUF: std::cell::RefCell<StreamBuf> = std::cell::RefCell::new(StreamBuf::default());
}

/// Starts holding this shard thread's replication bytes (one mailbox
/// burst). Held bytes keep their order and are streamed by
/// [`flush_stream_batch`] / [`end_stream_batch`], always before the
/// shard's next message that could depend on them (see the shard loop),
/// and before any reply reaches a client (connections wait for it).
pub fn begin_stream_batch(port: u16, shard: usize) {
    let switch = STREAM_BUF.with(|b| {
        let b = b.borrow();
        b.progress.is_none() || b.port != port || b.shard != shard
    });
    if switch {
        flush_stream_batch();
        STREAM_BUF.with(|b| {
            let mut b = b.borrow_mut();
            let progress = stream_progress(port, shard);
            b.port = port;
            b.shard = shard;
            b.held = progress.appended.load(Ordering::Acquire);
            b.progress = Some(progress);
        });
    }
    STREAM_BUF.with(|b| b.borrow_mut().active = true);
}

/// Streams what this thread holds (still holding later writes).
pub fn flush_stream_batch() {
    let taken = STREAM_BUF.with(|b| {
        let mut b = b.borrow_mut();
        if b.bytes.is_empty() {
            return None;
        }
        let bytes = std::mem::take(&mut b.bytes);
        Some((b.port, b.shard, b.db, b.held, bytes, b.progress))
    });
    let Some((port, shard, db, held, bytes, progress)) = taken else {
        return;
    };
    let prev = crate::connection::CURRENT_DB.replace(db);
    cached_hub(port).propagate_shard(shard, &bytes);
    crate::connection::CURRENT_DB.set(prev);
    if let Some(p) = progress {
        p.flushed.fetch_max(held, Ordering::Release);
    }
    // Keep the allocation for the next burst.
    STREAM_BUF.with(|b| {
        let mut b = b.borrow_mut();
        if b.bytes.is_empty() {
            let mut bytes = bytes;
            bytes.clear();
            b.bytes = bytes;
        }
    });
}

/// Streams what this thread holds and stops holding (end of a burst).
pub fn end_stream_batch() {
    flush_stream_batch();
    STREAM_BUF.with(|b| b.borrow_mut().active = false);
}

/// Holds `bytes` if this thread is in a burst for this shard; false if
/// they must go to the stream now.
fn hold_stream_bytes(port: u16, shard: usize, bytes: &[u8]) -> bool {
    let db = crate::connection::CURRENT_DB.get();
    let flush_first = STREAM_BUF.with(|b| {
        let b = b.borrow();
        b.active && b.port == port && b.shard == shard && !b.bytes.is_empty() && b.db != db
    });
    if flush_first {
        flush_stream_batch();
    }
    STREAM_BUF.with(|b| {
        let mut b = b.borrow_mut();
        if !b.active || b.port != port || b.shard != shard {
            return false;
        }
        if b.bytes.is_empty() {
            b.db = db;
        }
        b.bytes.extend_from_slice(bytes);
        b.held += 1;
        let held = b.held;
        if let Some(p) = &b.progress {
            p.appended.store(held, Ordering::Release);
        }
        true
    })
}

/// Whether no shard holds replication bytes (this thread's are streamed
/// first).
pub fn streams_flushed(port: u16, shards: usize) -> bool {
    flush_stream_batch();
    (0..shards).all(|shard| {
        let p = stream_progress(port, shard);
        p.flushed.load(Ordering::Acquire) >= p.appended.load(Ordering::Acquire)
    })
}

/// Waits until every shard has streamed what it held when this was
/// called (this thread's own held bytes are streamed at once). Called
/// before replying to writes, and before WAIT / WAITAOF / FAILOVER /
/// shutdown take the replication offset.
pub async fn wait_streams_flushed(port: u16, shards: usize) {
    flush_stream_batch();
    if !HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed) {
        return;
    }
    let mut targets: smallvec::SmallVec<[(&'static StreamProgress, u64); 8]> =
        smallvec::SmallVec::new();
    for shard in 0..shards {
        let p = stream_progress(port, shard);
        let appended = p.appended.load(Ordering::Acquire);
        if p.flushed.load(Ordering::Acquire) < appended {
            targets.push((p, appended));
        }
    }
    // Shards stream at the end of each mailbox burst: usually a few
    // yields away.
    while !targets.is_empty() {
        targets.retain(|(p, t)| p.flushed.load(Ordering::Acquire) < *t);
        if targets.is_empty() {
            break;
        }
        crate::mailbox::yield_now().await;
    }
}

/// For a thread outside the runtime (the cluster bus): blocks until no
/// write that passed the pause gate is still running and every shard
/// streamed what it holds, so the offset read next covers every
/// acknowledged write. False if that took longer than `timeout`.
pub fn wait_writes_streamed_blocking(
    port: u16,
    shards: usize,
    timeout: std::time::Duration,
) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while crate::connection::writes_running() > 0 || !streams_flushed(port, shards) {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_micros(100));
    }
    true
}

/// The writes a running script streams (see [`script_capture_begin`]).
#[derive(Default)]
struct ScriptCapture {
    target: Option<(u16, usize)>,
    first_db: usize,
    db: usize,
    bytes: Vec<u8>,
    count: usize,
}

thread_local! {
    static SCRIPT_CAPTURE_ON: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SCRIPT_CAPTURE: std::cell::RefCell<ScriptCapture> = std::cell::RefCell::new(ScriptCapture::default());
}

/// A script starts on this thread: until [`script_capture_end`], the writes
/// it streams are held, so that, as in Redis, two or more reach replicas as
/// one `MULTI` ... `EXEC` block (a replica never shows half a script's
/// effects), and a single one goes alone.
pub fn script_capture_begin() {
    SCRIPT_CAPTURE.with(|c| *c.borrow_mut() = ScriptCapture::default());
    SCRIPT_CAPTURE_ON.set(true);
}

fn capture_script_write(port: u16, shard: usize, bytes: &[u8]) {
    let db = crate::connection::CURRENT_DB.get();
    SCRIPT_CAPTURE.with(|c| {
        let mut c = c.borrow_mut();
        if c.target.is_none() {
            c.target = Some((port, shard));
            c.first_db = db;
            c.db = db;
        } else if c.db != db {
            // The script SELECTed another DB.
            let d = db.to_string();
            c.bytes.extend_from_slice(
                format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{d}\r\n", d.len()).as_bytes(),
            );
            c.db = db;
        }
        c.bytes.extend_from_slice(bytes);
        c.count += 1;
    });
}

/// The script ended: streams what it wrote (see [`script_capture_begin`]).
pub fn script_capture_end() {
    if !SCRIPT_CAPTURE_ON.replace(false) {
        return;
    }
    let c = SCRIPT_CAPTURE.with(|c| std::mem::take(&mut *c.borrow_mut()));
    let Some((port, shard)) = c.target else {
        return;
    };
    if c.count == 1 {
        let prev = crate::connection::CURRENT_DB.replace(c.first_db);
        propagate_shard_bytes(port, shard, &c.bytes);
        crate::connection::CURRENT_DB.set(prev);
        return;
    }
    // After what this thread held from before, to keep the order.
    flush_stream_batch();
    cached_hub(port).propagate_shard_tx(shard, c.first_db, c.db, &c.bytes);
}

/// `MULTI` and `EXEC` as they go in the stream around a transaction.
pub const REPL_MULTI: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
pub const REPL_EXEC: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";

/// An EXEC's `MULTI` ... `EXEC` block in the replication stream: the
/// transaction's writes, streamed by its shards in between, reach replicas
/// (and the backlog) as one block, which a replica applies only once it has
/// all of it, as Redis's do. As in Redis, `MULTI` comes before the block's
/// SELECT, and a transaction that streams nothing sends no block (see
/// `TxBlockState`). Writes of other clients streamed meanwhile end up inside
/// the block too, which keeps their order.
pub struct TxStreamBlock {
    port: u16,
    shards: usize,
    closed: bool,
    _token: ApplyGuard,
}

impl Drop for TxStreamBlock {
    /// An EXEC that ended early (its connection quit or panicked) still
    /// closes its block: a `MULTI` left open would swallow the stream.
    fn drop(&mut self) {
        if !self.closed {
            cached_hub(self.port).tx_block_end();
        }
    }
}

impl TxStreamBlock {
    /// Opens a block, unless nothing is replicated.
    pub async fn open(port: u16, shards: usize) -> Option<Self> {
        if !has_connected_replicas(port) {
            return None;
        }
        let token = cached_hub(port).lock_tx_stream().await;
        // Writes held from before go out ahead of the block.
        wait_streams_flushed(port, shards).await;
        cached_hub(port).tx_block_begin();
        Some(Self {
            port,
            shards,
            closed: false,
            _token: token,
        })
    }

    /// Closes the block once every shard streamed the transaction's writes.
    pub async fn close(mut self) {
        wait_streams_flushed(self.port, self.shards).await;
        cached_hub(self.port).tx_block_end();
        self.closed = true;
    }
}

#[inline(always)]
pub fn propagate_bytes(port: u16, bytes: &[u8]) {
    if !HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed) || PROPAGATION_SUPPRESSED.get() {
        return;
    }
    // After what this thread holds, to keep its order.
    flush_stream_batch();
    let hub = cached_hub(port);
    if !hub.replication_active.load(Ordering::Relaxed) {
        return;
    }
    hub.propagate(bytes);
}

#[inline(always)]
pub fn propagate_shard_bytes(port: u16, shard_id: usize, bytes: &[u8]) {
    if !HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed) || PROPAGATION_SUPPRESSED.get() {
        return;
    }
    let hub = cached_hub(port);
    if !hub.replication_active.load(Ordering::Relaxed) {
        return;
    }
    if SCRIPT_CAPTURE_ON.get() {
        capture_script_write(port, shard_id, bytes);
        return;
    }
    if hold_stream_bytes(port, shard_id, bytes) {
        return;
    }
    hub.propagate_shard(shard_id, bytes);
}

thread_local! {
    /// This shard thread's server port, shard id and AOF, for logging the
    /// DELs of keys that expire on it (see [`log_expired_key`]).
    static SHARD_LOG: std::cell::RefCell<Option<ShardLog>> = const { std::cell::RefCell::new(None) };
}

type ShardLog = (u16, usize, crate::aof::AofSlot);

#[cfg(test)]
thread_local! {
    /// Tests: makes [`hide_expired_keys`] true on this thread.
    static TEST_READONLY_REPLICA: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Tests: makes this thread behave as a shard of a read-only replica for
/// [`hide_expired_keys`].
#[cfg(test)]
pub fn set_readonly_replica(v: bool) {
    TEST_READONLY_REPLICA.with(|c| c.set(v));
}

/// Whether expired keys are to be hidden rather than deleted: on a
/// read-only replica, like Redis, a read finds an expired key gone but the
/// key stays until its master's DEL arrives. Deleting it there could race
/// a PERSIST or EXPIRE from the master sent just before the deadline, and
/// lose the key the master kept.
///
/// Both the role and `replica-read-only` are read as they are now: the
/// first write after `REPLICAOF NO ONE` or `CONFIG SET replica-read-only
/// no` must delete the expired key it finds. Write paths take "not found"
/// to mean the key is absent and insert it afresh, so a write that found a
/// hidden key would insert a second entry for it. (They used to see a
/// flag the shard's cron refreshed every 100 ms.) Unlike Redis, a writable
/// replica deletes expired keys on reads too: see `docs/differences.md`.
#[inline]
pub fn hide_expired_keys() -> bool {
    #[cfg(test)]
    if TEST_READONLY_REPLICA.with(|c| c.get()) {
        return true;
    }
    // On a master (no replica in this process) one load decides.
    HAS_SLAVE_INSTANCE.load(Ordering::Relaxed)
        && crate::connection::REPLICA_READ_ONLY.load(Ordering::Relaxed)
        && SHARD_LOG.with(|l| {
            l.borrow()
                .as_ref()
                .is_some_and(|(port, _, _)| cached_hub(*port).is_slave())
        })
}

/// Registers this shard thread's port, shard id and AOF writer (call once at
/// shard startup).
pub fn set_shard_log_context(port: u16, shard_id: usize, aof: impl Into<crate::aof::AofSlot>) {
    let aof = aof.into();
    SHARD_LOG.with(|l| *l.borrow_mut() = Some((port, shard_id, aof)));
}

/// Logs `DEL key` (AOF and replicas) for a key this shard just expired, at
/// the moment it expires, as Redis does: before the command that found it
/// expired, under that command's DB. Replicas and AOF replays never expire
/// keys themselves (see `connection::REPLAYING_WRITES`), so without it they
/// kept keys the master had expired, and applied later writes (APPEND,
/// INCR, PERSIST...) to the old value instead of a fresh key. Nothing is
/// logged while re-applying writes (they do not expire keys anyway).
pub fn log_expired_key(key: &[u8]) {
    if crate::connection::REPLAYING_WRITES.get() {
        return;
    }
    // An expiry is the server's own decision: it propagates whatever a
    // running script asked with redis.set_repl().
    let _all = ScriptReplAll::enter();
    SHARD_LOG.with(|l| {
        if let Some((port, shard_id, aof)) = &*l.borrow() {
            log_shard_mutation(*port, *shard_id, aof.get().as_deref(), || {
                crate::resp::Command::Del(smallvec::smallvec![bytes::Bytes::copy_from_slice(key)])
            });
        }
    });
}

/// Logs `HDEL key field...` (AOF and replicas) for hash fields this shard
/// just expired (HEXPIRE), like Redis: replicas and replays never expire
/// fields themselves, and otherwise kept fields the master had dropped.
pub fn log_expired_fields(key: &[u8], fields: &[bytes::Bytes]) {
    if crate::connection::REPLAYING_WRITES.get() || fields.is_empty() {
        return;
    }
    // An expiry is the server's own decision: it propagates whatever a
    // running script asked with redis.set_repl().
    let _all = ScriptReplAll::enter();
    SHARD_LOG.with(|l| {
        if let Some((port, shard_id, aof)) = &*l.borrow() {
            log_shard_mutation(*port, *shard_id, aof.get().as_deref(), || {
                crate::resp::Command::Hdel {
                    key: bytes::Bytes::copy_from_slice(key),
                    fields: fields.iter().cloned().collect(),
                }
            });
        }
    });
}

/// Propagates to the AOF and replicas until dropped, whatever the running
/// script's redis.set_repl() targets are.
struct ScriptReplAll(u8);

impl ScriptReplAll {
    fn enter() -> Self {
        Self(crate::connection::SCRIPT_REPL_TARGETS.replace(3))
    }
}

impl Drop for ScriptReplAll {
    fn drop(&mut self) {
        crate::connection::SCRIPT_REPL_TARGETS.set(self.0);
    }
}

/// Appends the mutation built by `make` to this shard's AOF and replicates
/// it. Must run on the thread of the shard that owns the data (`shard_id`),
/// right after applying the change, so that the AOF, the replication stream
/// and full-sync snapshots all see each shard's changes in apply order.
/// `make` only runs when there is somewhere to log to.
pub fn log_shard_mutation(
    port: u16,
    shard_id: usize,
    aof: Option<&std::cell::RefCell<crate::aof::AofWriter>>,
    make: impl FnOnce() -> crate::resp::Command,
) {
    let targets = crate::connection::SCRIPT_REPL_TARGETS.get();
    let replicate = targets & 2 != 0 && has_connected_replicas(port);
    let aof = if targets & 1 != 0 { aof } else { None };
    if aof.is_none() && !replicate {
        return;
    }
    if let Some(bytes) = crate::aof::command_to_resp(&make()) {
        if let Some(aof) = aof {
            aof.borrow_mut().append(&bytes);
        }
        if replicate {
            propagate_shard_bytes(port, shard_id, &bytes);
        }
    }
}

pub fn start_replica_sync(
    port: u16,
    master_host: String,
    master_port: u16,
    router: crate::router::Router,
) {
    start_replica_sync_then(port, master_host, master_port, router, |start| start());
}

/// [`start_replica_sync`], but the link to the master starts when `defer`
/// calls the closure it gets (the role changes at once). REPLICAOF inside
/// MULTI starts it after EXEC, as Redis does.
pub fn start_replica_sync_then(
    port: u16,
    master_host: String,
    master_port: u16,
    router: crate::router::Router,
    defer: impl FnOnce(Box<dyn FnOnce()>),
) {
    let hub = get_replication_hub(port);
    hub.stop_sync();

    {
        // Under the backlog lock, so no local write lands in our stream
        // after we turned into a replica (see `append_stream`).
        // REPLICAOF names a master: its link counters start over (a link
        // that was up goes down here).
        if hub.link_is_up() {
            hub.note_link_down();
        }
        hub.current_sync_attempts.store(0, Ordering::Relaxed);
        hub.total_sync_attempts.store(0, Ordering::Relaxed);
        let _backlog = hub.backlog.write();
        let mut role = hub.role.write();
        // Another master than the one our data came from: none of its data
        // until a sync with it completes. A master's own data (demoted)
        // isn't either, except the history restored at startup as this
        // master's replica (`restore_saved_history`).
        let same_master = match &*role {
            ReplicationRole::Slave {
                master_host: h,
                master_port: p,
                ..
            } => *h == master_host && *p == master_port,
            ReplicationRole::Master => hub.cached_master.load(Ordering::Relaxed),
        };
        if !same_master {
            hub.synced_current_master.store(false, Ordering::Relaxed);
            // Never heard from this one yet (see `master_data_age_secs`).
            hub.last_master_io_secs.store(0, Ordering::Relaxed);
        }
        if matches!(*role, ReplicationRole::Master)
            && (hub.master_repl_offset.load(Ordering::SeqCst) > 0
                || hub.ids.read().replid2 != NULL_REPLID)
        {
            // Redis's `replicationCachePrimaryUsingMyself`: ask the new
            // master to continue our own history, which it may share (a
            // demoted master rejoining the replica promoted in its place).
            // A fresh server has no history to share and asks `PSYNC ? -1`.
            crate::log_notice!(
                "Before turning into a replica, using my own master parameters to synthesize a cached master: I may be able to synchronize with the new master with just a partial transfer."
            );
            hub.cached_master.store(true, Ordering::Relaxed);
        }
        // Like Redis, our own replicas stay connected: they may continue
        // with us once we continue with the new master.
        *role = ReplicationRole::Slave {
            master_host: master_host.clone(),
            master_port,
            link_status: "down".to_string(),
            sync_in_progress: true,
        };
        hub.is_slave_atomic.store(true, Ordering::Release);
    }
    let _ = crate::connection::apply_oom_score_adj(true);
    HAS_SLAVE_INSTANCE.store(true, Ordering::Release);
    crate::log::set_role_replica(true);
    // Like Redis: a blocked BLPOP & co. served here would change data the
    // master doesn't know about.
    crate::block::get_block_hub_for_port(port)
        .lock()
        .unblock_writers();

    let (cancel_tx, cancel_rx) = flume::bounded(1);
    *hub.cancel_sync.write() = Some(cancel_tx);
    let (exit_tx, exit_rx) = flume::bounded::<()>(1);
    let prev_exit = hub.worker_exit.lock().replace(exit_rx);

    let hub_clone = hub.clone();
    defer(Box::new(move || {
        start_replica_worker(
            port,
            master_host,
            master_port,
            router,
            hub_clone,
            cancel_rx,
            prev_exit,
            exit_tx,
        )
    }));
}

#[allow(clippy::too_many_arguments)]
fn start_replica_worker(
    port: u16,
    master_host: String,
    master_port: u16,
    router: crate::router::Router,
    hub_clone: std::sync::Arc<ReplicationHub>,
    cancel_rx: flume::Receiver<()>,
    prev_exit: Option<flume::Receiver<()>>,
    exit_tx: flume::Sender<()>,
) {
    monoio::spawn(async move {
        // The previous worker (stopped above) may still be applying a
        // command or updating the offset; the PSYNC offset must be read
        // after it is done, or the resumed stream repeats changes.
        if let Some(prev) = prev_exit {
            let _ = prev.recv_async().await;
        }
        let worker_cancel = cancel_rx.clone();
        let worker_hub = hub_clone.clone();
        supervise_replica_worker(
            || {
                run_replica_worker(
                    port,
                    master_host.clone(),
                    master_port,
                    router.clone(),
                    worker_cancel.clone(),
                    worker_hub.clone(),
                )
            },
            |msg| {
                crate::log_warning!(
                    "Replication with MASTER {master_host}:{master_port} panicked: {msg}"
                );
                crate::connection::inc_isolated_panics();
                // Stopped meanwhile (REPLICAOF NO ONE or another master):
                // the role belongs to whoever stopped us now.
                if cancel_rx.is_disconnected() {
                    return false;
                }
                hub_clone.forget_master_history();
                true
            },
            std::time::Duration::from_secs(1),
        )
        .await;
        drop(exit_tx);
    });
}

/// Runs the replica worker made by `start` until it returns. A panic in it
/// is reported to `on_panic`, and if that returns true the worker restarts
/// after `backoff`: replication reconnects instead of silently stopping.
async fn supervise_replica_worker<W: Future<Output = ()>>(
    mut start: impl FnMut() -> W,
    mut on_panic: impl FnMut(&str) -> bool,
    backoff: std::time::Duration,
) {
    loop {
        let Err(panic) = crate::server::catch_unwind_async(start()).await else {
            return;
        };
        let msg = panic
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("unknown panic");
        if !on_panic(msg) {
            return;
        }
        monoio::time::sleep(backoff).await;
    }
}

/// `masteruser` / `masterauth` per server port.
static MASTER_AUTH: LazyLock<RwLock<HashMap<u16, (Option<String>, Option<String>)>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Sets `masterauth` (empty = none).
pub fn set_masterauth(port: u16, pass: &str) {
    let mut m = MASTER_AUTH.write();
    m.entry(port).or_default().1 = (!pass.is_empty()).then(|| pass.to_string());
}

/// Sets `masteruser` (empty = none, i.e. AUTH as the default user).
pub fn set_masteruser(port: u16, user: &str) {
    let mut m = MASTER_AUTH.write();
    m.entry(port).or_default().0 = (!user.is_empty()).then(|| user.to_string());
}

/// The AUTH command a replica sends to its master, if `masterauth` is set.
pub(crate) fn master_auth_command(port: u16) -> Option<Vec<u8>> {
    let m = MASTER_AUTH.read();
    let (user, pass) = m.get(&port)?;
    let pass = pass.as_ref()?;
    let mut args: Vec<&[u8]> = vec![b"AUTH"];
    if let Some(u) = user {
        args.push(u.as_bytes());
    }
    args.push(pass.as_bytes());
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    Some(out)
}

fn resolve_master_addr(host: &str, port: u16) -> Option<std::net::SocketAddr> {
    use std::net::ToSocketAddrs;
    let mut addrs = (host, port).to_socket_addrs().ok()?;
    let first = addrs.next()?;
    // Prefer IPv4 like the old "localhost" special case did.
    Some(
        std::iter::once(first)
            .chain(addrs)
            .find(|a| a.is_ipv4())
            .unwrap_or(first),
    )
}

/// `replicaof <host> <port>` from the config file, started once the server
/// is up (see server.rs).
static STARTUP_REPLICAOF: LazyLock<Mutex<HashMap<u16, (String, u16)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Parses a config-file `replicaof` value and queues it for startup.
/// `no one` clears it.
pub fn set_startup_replicaof(port: u16, value: &str) -> Result<(), String> {
    let parts: Vec<&str> = value.split_whitespace().collect();
    let mut m = STARTUP_REPLICAOF.lock();
    match parts.as_slice() {
        [no, one] if no.eq_ignore_ascii_case("no") && one.eq_ignore_ascii_case("one") => {
            m.remove(&port);
            Ok(())
        }
        [host, mport] => {
            let mport = mport
                .parse::<u16>()
                .map_err(|_| format!("invalid master port '{}'", mport))?;
            m.insert(port, (host.to_string(), mport));
            Ok(())
        }
        _ => Err("expected <masterip> <masterport>".to_string()),
    }
}

/// After a startup load: like Redis, a master that continues a saved
/// replication history feeds a DEL for each key the load dropped as
/// expired into its backlog, so replicas resuming from it drop them too.
pub fn propagate_expired_on_load(port: u16, keys: &[(usize, Vec<u8>)]) {
    if keys.is_empty() || has_startup_replicaof(port) {
        return;
    }
    let hub = get_replication_hub(port);
    if !hub.is_master() || hub.ids().replid2 == NULL_REPLID {
        return;
    }
    // Each DEL in its key's database (the stream SELECTs it).
    let prev_db = crate::connection::CURRENT_DB.get();
    for (db, key) in keys {
        crate::connection::CURRENT_DB.set(*db);
        let mut cmd = format!("*2\r\n$3\r\nDEL\r\n${}\r\n", key.len()).into_bytes();
        cmd.extend_from_slice(key);
        cmd.extend_from_slice(b"\r\n");
        hub.propagate(&cmd);
    }
    crate::connection::CURRENT_DB.set(prev_db);
}

/// Whether snapshots of the server on `port` keep keys that already
/// expired (Redis always does): a master with replication active has not
/// propagated their deletion yet, and must be able to after a restart.
pub fn snapshots_keep_expired(port: u16) -> bool {
    HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed) && {
        let hub = get_replication_hub(port);
        hub.is_master()
            && hub.replication_active.load(Ordering::Relaxed)
            && hub.backlog_active.load(Ordering::Relaxed)
    }
}

/// Whether the config file made the server on `port` a replica.
pub fn has_startup_replicaof(port: u16) -> bool {
    STARTUP_REPLICAOF.lock().contains_key(&port)
}

pub fn take_startup_replicaof(port: u16) -> Option<(String, u16)> {
    STARTUP_REPLICAOF.lock().remove(&port)
}

#[inline]
fn is_sync_cancelled(rx: &flume::Receiver<()>) -> bool {
    rx.try_recv().is_ok() || rx.is_disconnected()
}

/// Clears `ReplicationHub::sync_conn` when the worker's master link goes
/// away (before its socket is closed).
struct SyncConnGuard<'a>(&'a ReplicationHub);

impl Drop for SyncConnGuard<'_> {
    fn drop(&mut self) {
        *self.0.sync_conn.lock() = None;
    }
}

/// Longest line accepted on a replication link outside the command stream:
/// a master's handshake replies and RDB `$<len>` header, and everything a
/// replica sends (REPLCONF ACKs). Like Redis' PROTO_INLINE_MAX_SIZE.
pub const MAX_REPL_LINE: usize = 64 * 1024;

/// Splits the first CRLF-terminated line off `buf`. `Ok(None)` means more
/// data is needed; `Err` that `buf` holds a longer line than a master ever
/// sends, so the link is dropped rather than buffered without bound.
fn take_repl_line(buf: &mut bytes::BytesMut) -> Result<Option<bytes::BytesMut>, ()> {
    match buf.windows(2).position(|w| w == b"\r\n") {
        Some(pos) if pos <= MAX_REPL_LINE => Ok(Some(buf.split_to(pos + 2))),
        Some(_) => Err(()),
        None if buf.len() > MAX_REPL_LINE => Err(()),
        None => Ok(None),
    }
}

/// How a full-sync RDB is delimited.
#[derive(Debug, PartialEq, Eq)]
enum RdbLen {
    /// `$<len>`: exactly this many bytes.
    Bytes(usize),
    /// `$EOF:<mark>` (diskless, streamed): the RDB ends where these 40
    /// bytes come next.
    Mark([u8; RDB_EOF_MARK_LEN]),
}

/// Length of the random delimiter of a `$EOF:` transfer.
const RDB_EOF_MARK_LEN: usize = 40;

/// Takes the `$<len>` or `$EOF:<mark>` line that precedes a full-sync RDB,
/// skipping the bare `\n` keepalives Redis masters send while producing
/// it. Anything else is an error.
fn take_rdb_header(buf: &mut bytes::BytesMut) -> Result<Option<RdbLen>, ()> {
    loop {
        let keepalives = buf.iter().take_while(|&&b| b == b'\n').count();
        bytes::Buf::advance(buf, keepalives);
        let Some(line) = take_repl_line(buf)? else {
            return Ok(None);
        };
        if let Some(len) = line.strip_prefix(b"$") {
            let len = &len[..len.len() - 2];
            if let Some(mark) = len.strip_prefix(b"EOF:") {
                return <[u8; RDB_EOF_MARK_LEN]>::try_from(mark)
                    .map(|m| Some(RdbLen::Mark(m)))
                    .map_err(|_| ());
            }
            return crate::resp::parse_decimal_bytes(len)
                .map(|n| Some(RdbLen::Bytes(n)))
                .ok_or(());
        }
    }
}

/// Where an `$EOF:` transfer's RDB ends in `buf`, if its mark has arrived.
/// `from` is how much of `buf` was searched before (the mark may straddle
/// two reads, so the search restarts up to 39 bytes back).
fn find_rdb_eof_mark(buf: &[u8], mark: &[u8; RDB_EOF_MARK_LEN], from: usize) -> Option<usize> {
    let start = from.saturating_sub(RDB_EOF_MARK_LEN - 1);
    buf.get(start..)?
        .windows(RDB_EOF_MARK_LEN)
        .position(|w| w == mark)
        .map(|p| start + p)
}

/// Receives a full sync's RDB into a file in the data dir, then maps it
/// for loading, as Redis replicas do by default (`repl-diskless-load
/// disabled`). Holding it in memory meant a replica needed the dataset
/// twice over during a full sync (the RDB, then what it loads into).
struct RdbSpool {
    file: std::fs::File,
    path: std::path::PathBuf,
    header: RdbLen,
    written: usize,
    /// For `$EOF:` transfers: the last bytes seen, held back in case they
    /// start the mark.
    carry: Vec<u8>,
}

impl RdbSpool {
    /// A new spool file in `dir` for the server on `port`, removing any a
    /// previous attempt left behind.
    fn create(dir: &std::path::Path, port: u16, header: RdbLen) -> std::io::Result<Self> {
        let prefix = format!("temp-repl-{port}-");
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let name = e.file_name();
                let name = name.to_string_lossy();
                if name.starts_with(&prefix) && name.ends_with(".rdb") {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        let path = dir.join(format!("{prefix}{}.rdb", std::process::id()));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        Ok(RdbSpool {
            file,
            path,
            header,
            written: 0,
            carry: Vec::new(),
        })
    }

    /// Moves the RDB's bytes from `buf` to the file, leaving whatever follows
    /// the RDB (the replication stream) in `buf`. True once the RDB is all
    /// written.
    fn feed(&mut self, buf: &mut bytes::BytesMut) -> std::io::Result<bool> {
        use std::io::Write;
        match &self.header {
            RdbLen::Bytes(n) => {
                let take = (n - self.written).min(buf.len());
                self.file.write_all(&buf.split_to(take))?;
                self.written += take;
                Ok(self.written == *n)
            }
            RdbLen::Mark(mark) => {
                let mut seen = std::mem::take(&mut self.carry);
                seen.extend_from_slice(&buf.split());
                if let Some(end) = find_rdb_eof_mark(&seen, mark, 0) {
                    self.file.write_all(&seen[..end])?;
                    self.written += end;
                    buf.extend_from_slice(&seen[end + RDB_EOF_MARK_LEN..]);
                    return Ok(true);
                }
                let keep = seen.len().min(RDB_EOF_MARK_LEN - 1);
                let cut = seen.len() - keep;
                self.file.write_all(&seen[..cut])?;
                self.written += cut;
                self.carry = seen[cut..].to_vec();
                Ok(false)
            }
        }
    }

    /// The received RDB, mapped. The file is unlinked right away: the
    /// mapping keeps it until the load is done.
    fn finish(self) -> std::io::Result<bytes::Bytes> {
        let map = crate::aof::MappedFile::open(&self.path);
        let _ = std::fs::remove_file(&self.path);
        Ok(bytes::Bytes::from_owner(map?))
    }
}

impl Drop for RdbSpool {
    fn drop(&mut self) {
        // A failed transfer: nothing left on disk (finish already unlinked
        // a complete one).
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A replication id as masters send it: 40 alphanumeric characters.
fn valid_replid(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Parses a master's PSYNC reply: `+FULLRESYNC <replid> <offset>` or
/// `+CONTINUE [<replid>]`. Returns whether it continues, the replication id
/// and the offset to resume from; offsets are Redis' signed 64-bit values.
fn parse_psync_reply(
    line: &[u8],
    cached_replid: &str,
    cached_offset: u64,
) -> Option<(bool, String, u64)> {
    let text = std::str::from_utf8(line).ok()?;
    match text.split_whitespace().collect::<Vec<_>>().as_slice() {
        ["+CONTINUE"] => Some((true, cached_replid.to_string(), cached_offset)),
        ["+CONTINUE", id] if valid_replid(id) => Some((true, id.to_string(), cached_offset)),
        ["+FULLRESYNC", id, off] if valid_replid(id) => {
            let off = u64::try_from(off.parse::<i64>().ok()?).ok()?;
            Some((false, id.to_string(), off))
        }
        _ => None,
    }
}

/// A RESP array of bulk strings.
fn resp_array(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Sends `payload` and reads the one-line reply (more bytes the master
/// sent after it stay in `buf`).
async fn master_command_line(
    stream: &mut monoio::net::TcpStream,
    buf: &mut bytes::BytesMut,
    payload: Vec<u8>,
) -> Result<bytes::BytesMut, String> {
    use monoio::io::AsyncWriteRentExt;
    stream
        .write_all(payload)
        .await
        .0
        .map_err(|e| e.to_string())?;
    loop {
        match take_repl_line(buf) {
            Ok(Some(line)) => return Ok(line),
            Ok(None) => {}
            Err(()) => return Err("bad reply line".to_string()),
        }
        match read_stream_into(stream, buf).await {
            Ok(0) => return Err("connection closed".to_string()),
            Ok(_) => {}
            Err(e) => return Err(e.to_string()),
        }
    }
}

/// Opens another connection to our master for a dual-channel full sync
/// (see [`dual_channel_replication`]), introduced as the main one is
/// (AUTH, listening port, address, capabilities), then sends `extra`,
/// each command answered with +OK.
async fn open_master_channel(
    hub: &ReplicationHub,
    host: &str,
    port: u16,
    my_port: u16,
    extra: &[Vec<u8>],
) -> Result<(monoio::net::TcpStream, bytes::BytesMut), String> {
    let addr =
        resolve_master_addr(host, port).ok_or_else(|| format!("Unable to resolve '{host}'"))?;
    let mut stream = monoio::time::timeout(repl_timeout(), monoio::net::TcpStream::connect(&addr))
        .await
        .map_err(|_| "timed out connecting".to_string())?
        .map_err(|e| e.to_string())?;
    let mut buf = bytes::BytesMut::with_capacity(64 * 1024);
    let announced_port = hub.announce_port.load(Ordering::Relaxed);
    let port_s = if announced_port != 0 {
        announced_port
    } else {
        my_port
    }
    .to_string();
    let mut cmds = Vec::new();
    if let Some(auth) = master_auth_command(hub.port) {
        cmds.push(auth);
    }
    cmds.push(resp_array(&[
        b"REPLCONF",
        b"listening-port",
        port_s.as_bytes(),
    ]));
    if let Some(ip) = hub.announce_ip.read().clone().filter(|s| !s.is_empty()) {
        cmds.push(resp_array(&[b"REPLCONF", b"ip-address", ip.as_bytes()]));
    }
    cmds.push(resp_array(&[
        b"REPLCONF",
        b"capa",
        b"eof",
        b"capa",
        b"psync2",
        b"capa",
        b"dual-channel",
    ]));
    cmds.extend_from_slice(extra);
    for cmd in cmds {
        let line = master_command_line(&mut stream, &mut buf, cmd).await?;
        if !line.starts_with(b"+OK") {
            return Err(String::from_utf8_lossy(&line).trim_end().to_string());
        }
    }
    Ok((stream, buf))
}

/// Parses `$ENDOFF:<offset> <replid> <rdb client id>`, the reply a
/// dual-channel full sync's RDB channel gets to its PSYNC.
fn parse_endoff(line: &[u8]) -> Option<(u64, String, u64)> {
    let rest = std::str::from_utf8(line.strip_prefix(b"$ENDOFF:")?).ok()?;
    let mut parts = rest.split_ascii_whitespace();
    let offset = parts.next()?.parse().ok()?;
    let replid = parts.next().filter(|id| valid_replid(id))?.to_string();
    let id = parts.next()?.parse().ok()?;
    parts.next().is_none().then_some((offset, replid, id))
}

/// How much of the stream a replica buffers itself during a dual-channel
/// full sync (see [`dual_channel_sync`]): as in Valkey, the hard limit of
/// `client-output-buffer-limit replica` (none if 0). Past it the replica
/// stops reading: the rest waits at the master, under that same limit.
fn dual_channel_buffer_limit() -> Option<usize> {
    let hard =
        crate::connection::get_client_output_buffer_limit(crate::connection::ClientClass::Replica)
            .hard_limit;
    (hard > 0).then_some(hard as usize)
}

fn log_dual_channel_buffer_full(bytes: usize) {
    crate::log_notice!(
        "Dual-channel sync: buffered {} bytes of the stream (client-output-buffer-limit replica); the rest waits at the master",
        bytes
    );
}

/// Runs `fut` to completion while reading more of our master's stream from
/// `main` onto the end of `buf`, until `buf` holds `limit` bytes (see
/// [`dual_channel_buffer_limit`]). A broken `main` stops the reading (the
/// error is returned) but not `fut`.
async fn read_stream_while<F: std::future::Future>(
    main: &mut monoio::net::TcpStream,
    buf: &mut bytes::BytesMut,
    limit: Option<usize>,
    fut: F,
) -> (F::Output, std::io::Result<()>) {
    use monoio::buf::IoBufMut;
    use monoio::io::CancelableAsyncReadRent;
    let mut fut = std::pin::pin!(fut);
    loop {
        if limit.is_some_and(|l| buf.len() >= l) {
            log_dual_channel_buffer_full(buf.len());
            return (fut.await, Ok(()));
        }
        buf.reserve(STREAM_READ_BYTES);
        let (len, cap) = (buf.len(), buf.capacity());
        let owned = std::mem::take(buf);
        let canceller = monoio::io::Canceller::new();
        let read = main.cancelable_read(owned.slice_mut(len..cap), canceller.handle());
        let mut read = std::pin::pin!(read);
        let out = monoio::select! {
            (res, slice) = &mut read => {
                *buf = slice.into_inner();
                match res {
                    Ok(n) if n > 0 => continue,
                    Ok(_) => Err(std::io::ErrorKind::UnexpectedEof.into()),
                    Err(e) => Err(e),
                }
            }
            out = &mut fut => Ok(out),
        };
        match out {
            Ok(out) => {
                // The read may have completed before the cancel took effect.
                let _ = canceller.cancel();
                let (res, slice) = read.await;
                *buf = slice.into_inner();
                let res = match res {
                    Ok(n) if n > 0 => Ok(()),
                    Ok(_) => Err(std::io::ErrorKind::UnexpectedEof.into()),
                    Err(e) if e.raw_os_error() == Some(libc::ECANCELED) => Ok(()),
                    Err(e) => Err(e),
                };
                return (out, res);
            }
            Err(e) => return (fut.await, Err(e)),
        }
    }
}

/// Reads a nonblocking socket on a thread of its own while this one is
/// busy (loading a dual-channel full sync's RDB parses on this shard's
/// thread without yielding, and the stream must keep flowing meanwhile, or
/// our master holds it). Nothing else may use the socket until
/// [`Self::finish`].
struct SideReader {
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<(Vec<u8>, Option<std::io::Error>)>,
}

impl SideReader {
    /// Reads at most about `budget` bytes (no bound if None).
    fn start(fd: std::os::unix::io::RawFd, budget: Option<usize>) -> std::io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let thread = std::thread::Builder::new()
            .name("repl-side-read".into())
            .spawn(move || {
                let mut out = Vec::new();
                let mut chunk = vec![0u8; 1 << 20];
                // Polled before each read: the socket may be in blocking
                // mode (the io_uring driver doesn't need O_NONBLOCK). What
                // is left once stopped stays in it for the caller.
                while !flag.load(Ordering::Acquire) {
                    if budget.is_some_and(|b| out.len() >= b) {
                        // Full: the rest waits at the master until stopped.
                        log_dual_channel_buffer_full(out.len());
                        while !flag.load(Ordering::Acquire) {
                            std::thread::sleep(std::time::Duration::from_millis(5));
                        }
                        break;
                    }
                    let mut pfd = libc::pollfd {
                        fd,
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    // SAFETY: one valid pollfd.
                    let ready = unsafe { libc::poll(&mut pfd, 1, 20) };
                    if ready <= 0 {
                        continue;
                    }
                    // SAFETY: `fd` stays open until `finish` joins this
                    // thread, and `chunk` is a live buffer of its length.
                    let n = unsafe { libc::read(fd, chunk.as_mut_ptr().cast(), chunk.len()) };
                    if n > 0 {
                        out.extend_from_slice(&chunk[..n as usize]);
                    } else if n == 0 {
                        return (out, Some(std::io::ErrorKind::UnexpectedEof.into()));
                    } else {
                        let err = std::io::Error::last_os_error();
                        if !matches!(
                            err.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                        ) {
                            return (out, Some(err));
                        }
                    }
                }
                (out, None)
            })?;
        Ok(SideReader { stop, thread })
    }

    /// Stops reading; returns what was read and the error that ended the
    /// reading early, if any.
    fn finish(self) -> (Vec<u8>, Option<std::io::Error>) {
        self.stop.store(true, Ordering::Release);
        self.thread.join().unwrap_or_else(|_| {
            (
                Vec::new(),
                Some(std::io::Error::other("side reader panicked")),
            )
        })
    }
}

/// How much of a dual-channel full sync's RDB the replica reads before it
/// lets the stream reader run (see [`dual_channel_sync`]).
const DUAL_CHANNEL_YIELD_BYTES: usize = 1 << 20;

/// A dual-channel full sync's result (see [`dual_channel_sync`]).
struct DualChannelSync {
    /// The connection the stream after the snapshot comes over.
    main: monoio::net::TcpStream,
    /// What of that stream arrived while the RDB did.
    buffered: bytes::BytesMut,
    rdb: bytes::Bytes,
    rdb_len: u64,
    replid: String,
    offset: u64,
}

/// A full sync over two connections, after our master answered our PSYNC
/// with `+DUALCHANNELSYNC` (see [`dual_channel_replication`]): an RDB
/// channel gets the snapshot (`$ENDOFF:` tells where the stream continues),
/// and a new main connection takes the stream from there at once, which we
/// buffer while the RDB arrives, so our master doesn't hold it.
async fn dual_channel_sync(
    hub: &ReplicationHub,
    router: &crate::router::Router,
    host: &str,
    port: u16,
    my_port: u16,
) -> Result<DualChannelSync, String> {
    let (mut rdb, mut rdb_buf) = open_master_channel(
        hub,
        host,
        port,
        my_port,
        &[resp_array(&[b"REPLCONF", b"rdb-channel", b"1"])],
    )
    .await
    .map_err(|e| format!("RDB channel: {e}"))?;
    let line = master_command_line(&mut rdb, &mut rdb_buf, resp_array(&[b"PSYNC", b"?", b"-1"]))
        .await
        .map_err(|e| format!("RDB channel: {e}"))?;
    let (offset, replid, rdb_id) = parse_endoff(&line).ok_or_else(|| {
        format!(
            "RDB channel: unexpected reply to PSYNC: {}",
            String::from_utf8_lossy(&line).trim_end()
        )
    })?;
    crate::log_notice!(
        "MASTER <-> REPLICA sync: RDB channel started the snapshot at {}:{}",
        replid,
        offset
    );
    let id_s = rdb_id.to_string();
    let (mut main, mut buffered) = open_master_channel(
        hub,
        host,
        port,
        my_port,
        &[resp_array(&[
            b"REPLCONF",
            b"rdb-client-id",
            id_s.as_bytes(),
        ])],
    )
    .await
    .map_err(|e| format!("main channel: {e}"))?;
    let next = (offset + 1).to_string();
    let line = master_command_line(
        &mut main,
        &mut buffered,
        resp_array(&[b"PSYNC", replid.as_bytes(), next.as_bytes()]),
    )
    .await
    .map_err(|e| format!("main channel: {e}"))?;
    if !line.starts_with(b"+CONTINUE") {
        return Err(format!(
            "main channel: unexpected reply to PSYNC: {}",
            String::from_utf8_lossy(&line).trim_end()
        ));
    }
    hub.last_master_io_secs
        .store(unix_secs(), Ordering::Relaxed);
    // The RDB, while the stream after it is buffered.
    let receive = async {
        let header = loop {
            match take_rdb_header(&mut rdb_buf) {
                Ok(Some(len)) => break len,
                Ok(None) => {}
                Err(()) => return Err("bad RDB header".to_string()),
            }
            match read_stream_into(&mut rdb, &mut rdb_buf).await {
                Ok(0) => return Err("connection lost".to_string()),
                Ok(_) => {}
                Err(e) => return Err(e.to_string()),
            }
        };
        let mut spool = RdbSpool::create(&router.db_dir, router.port, header)
            .map_err(|e| format!("opening the temp file: {e}"))?;
        // Bytes read since this future last let the stream reader run: on
        // the epoll driver a read of a socket that has data completes
        // without suspending, so while our master sends the RDB faster than
        // we take it, this loop never yields to `read_stream_while`, the
        // stream isn't read, and our master drops us at its output limit.
        let mut since_yield = 0usize;
        loop {
            match spool.feed(&mut rdb_buf) {
                Ok(true) => break,
                Ok(false) => {}
                Err(e) => return Err(format!("writing the temp file: {e}")),
            }
            if since_yield >= DUAL_CHANNEL_YIELD_BYTES {
                since_yield = 0;
                crate::mailbox::yield_now().await;
            }
            match read_stream_into(&mut rdb, &mut rdb_buf).await {
                Ok(0) => return Err("connection lost".to_string()),
                Ok(n) => {
                    since_yield += n;
                    hub.last_master_io_secs
                        .store(unix_secs(), Ordering::Relaxed)
                }
                Err(e) => return Err(e.to_string()),
            }
        }
        let written = spool.written as u64;
        spool
            .finish()
            .map(|b| (b, written))
            .map_err(|e| format!("mapping the temp file: {e}"))
    };
    let (received, stream_res) = read_stream_while(
        &mut main,
        &mut buffered,
        dual_channel_buffer_limit(),
        receive,
    )
    .await;
    let (rdb_bytes, rdb_len) = received.map_err(|e| format!("RDB channel: {e}"))?;
    stream_res.map_err(|e| format!("main channel: {e}"))?;
    Ok(DualChannelSync {
        main,
        buffered,
        rdb: rdb_bytes,
        rdb_len,
        replid,
        offset,
    })
}

async fn run_replica_worker(
    my_port: u16,
    master_host: String,
    master_port: u16,
    router: crate::router::Router,
    cancel_rx: flume::Receiver<()>,
    hub: Arc<ReplicationHub>,
) {
    use monoio::io::AsyncWriteRentExt;
    use monoio::net::TcpStream;

    // Failed attempts are retried every 50ms; like Redis (which retries once
    // a second) log at most one attempt's progress and errors per second.
    let mut last_logged_attempt: Option<std::time::Instant> = None;

    'reconnect_loop: loop {
        if is_sync_cancelled(&cancel_rx) {
            break 'reconnect_loop;
        }

        let log_attempt = last_logged_attempt.is_none_or(|t| t.elapsed().as_secs() >= 1);
        if log_attempt {
            last_logged_attempt = Some(std::time::Instant::now());
            crate::log_notice!("Connecting to MASTER {}:{}", master_host, master_port);
            crate::log_notice!("MASTER <-> REPLICA sync started");
        }

        hub.link_phase.store(LINK_CONNECTING, Ordering::Relaxed);
        hub.note_sync_attempt();
        // Resolved on every attempt, so a master behind a DNS name (e.g. a
        // Kubernetes service) is found again after it moves.
        let addr = resolve_master_addr(&master_host, master_port);
        let connected = match addr {
            Some(addr) => TcpStream::connect(&addr).await.map_err(|e| e.to_string()),
            None => Err(format!("Unable to resolve '{}'", master_host)),
        };
        let mut stream = match connected {
            Ok(s) => s,
            Err(e) => {
                if log_attempt {
                    crate::log_warning!("Error condition on socket for SYNC: {}", e);
                }
                if let ReplicationRole::Slave {
                    ref mut link_status,
                    ..
                } = *hub.role.write()
                {
                    *link_status = "down".to_string();
                }
                if is_sync_cancelled(&cancel_rx) {
                    break 'reconnect_loop;
                }
                monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue 'reconnect_loop;
            }
        };
        hub.link_phase.store(LINK_HANDSHAKE, Ordering::Relaxed);
        *hub.sync_conn.lock() = Some(std::os::unix::io::AsRawFd::as_raw_fd(&stream));
        // Declared after `stream`, so it is dropped (clearing the slot)
        // before the socket is closed.
        let _conn_guard = SyncConnGuard(&hub);
        if is_sync_cancelled(&cancel_rx) {
            break 'reconnect_loop;
        }

        let mut buf = bytes::BytesMut::with_capacity(65536);
        let mut read_buf = vec![0u8; 64 * 1024];

        macro_rules! send_and_expect_line {
            ($payload:expr) => {{
                if stream.write_all($payload).await.0.is_err() {
                    if let ReplicationRole::Slave {
                        ref mut link_status,
                        ..
                    } = *hub.role.write()
                    {
                        *link_status = "down".to_string();
                    }
                    if is_sync_cancelled(&cancel_rx) {
                        break 'reconnect_loop;
                    }
                    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue 'reconnect_loop;
                }
                let mut line_res = None;
                loop {
                    match take_repl_line(&mut buf) {
                        Ok(Some(line)) => {
                            line_res = Some(line);
                            break;
                        }
                        Ok(None) => {}
                        Err(()) => break,
                    }
                    let res = read_from_master(&mut stream, &mut read_buf).await;
                    match res {
                        Ok(0) | Err(_) => {
                            if is_timeout(&res) {
                                crate::log_warning!("Timeout connecting to the MASTER...");
                            } else if log_attempt {
                                crate::log_warning!(
                                    "Master did not respond to command during SYNC handshake: {}",
                                    match res {
                                        Ok(_) => "connection closed".to_string(),
                                        Err(e) => e.to_string(),
                                    }
                                );
                            }
                            if let ReplicationRole::Slave {
                                ref mut link_status,
                                ..
                            } = *hub.role.write()
                            {
                                *link_status = "down".to_string();
                            }
                            break;
                        }
                        Ok(n) => {
                            hub.last_master_io_secs
                                .store(unix_secs(), Ordering::Relaxed);
                            buf.extend_from_slice(&read_buf[..n]);
                        }
                    }
                }
                match line_res {
                    Some(l) => l,
                    None => {
                        if is_sync_cancelled(&cancel_rx) {
                            break 'reconnect_loop;
                        }
                        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue 'reconnect_loop;
                    }
                }
            }};
        }

        // 1. PING. A master with a password answers -NOAUTH before AUTH,
        // which Redis accepts here too.
        let line = send_and_expect_line!(b"*1\r\n$4\r\nPING\r\n");
        if !line.starts_with(b"+PONG") && !line.starts_with(b"-NOAUTH") {
            if log_attempt {
                crate::log_warning!(
                    "Error reply to PING from master: '{}'",
                    String::from_utf8_lossy(&line).trim_end()
                );
            }
            if is_sync_cancelled(&cancel_rx) {
                break 'reconnect_loop;
            }
            monoio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue 'reconnect_loop;
        }

        // 1b. AUTH with masteruser/masterauth.
        if let Some(auth) = master_auth_command(hub.port) {
            let line = send_and_expect_line!(auth);
            if !line.starts_with(b"+OK") {
                crate::log_warning!(
                    "Unable to AUTH to MASTER {}:{}: {}",
                    master_host,
                    master_port,
                    String::from_utf8_lossy(&line).trim_end()
                );
                if is_sync_cancelled(&cancel_rx) {
                    break 'reconnect_loop;
                }
                monoio::time::sleep(std::time::Duration::from_millis(1000)).await;
                continue 'reconnect_loop;
            }
        }

        // 2. REPLCONF listening-port (and optional ip-address)
        let announced_port = hub.announce_port.load(Ordering::Relaxed);
        let effective_port = if announced_port != 0 {
            announced_port
        } else {
            my_port
        };
        let my_port_s = effective_port.to_string();
        let replconf_port = format!(
            "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n",
            my_port_s.len(),
            my_port_s
        );
        if log_attempt {
            crate::log_notice!("Master replied to PING, replication can continue...");
        }
        let line = send_and_expect_line!(replconf_port.into_bytes());
        if !line.starts_with(b"+OK") {
            if log_attempt {
                crate::log_warning!(
                    "Master replied to REPLCONF listening-port with an error: {}",
                    String::from_utf8_lossy(&line).trim_end()
                );
            }
            if is_sync_cancelled(&cancel_rx) {
                break 'reconnect_loop;
            }
            monoio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue 'reconnect_loop;
        }

        let announced_ip = hub.announce_ip.read().clone();
        if let Some(ann_ip) = announced_ip.filter(|s| !s.is_empty()) {
            let replconf_ip = format!(
                "*3\r\n$8\r\nREPLCONF\r\n$10\r\nip-address\r\n${}\r\n{}\r\n",
                ann_ip.len(),
                ann_ip
            );
            let line = send_and_expect_line!(replconf_ip.into_bytes());
            if !line.starts_with(b"+OK") {
                if log_attempt {
                    crate::log_warning!(
                        "Master replied to REPLCONF ip-address with an error: {}",
                        String::from_utf8_lossy(&line).trim_end()
                    );
                }
                if is_sync_cancelled(&cancel_rx) {
                    break 'reconnect_loop;
                }
                monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue 'reconnect_loop;
            }
        }

        // 3. REPLCONF capa eof capa psync2 (eof: we take diskless `$EOF:`
        // transfers; dual-channel: see `dual_channel_replication`)
        let capa: &[&[u8]] = if dual_channel_replication() {
            &[
                b"REPLCONF",
                b"capa",
                b"eof",
                b"capa",
                b"psync2",
                b"capa",
                b"dual-channel",
            ]
        } else {
            &[b"REPLCONF", b"capa", b"eof", b"capa", b"psync2"]
        };
        let line = send_and_expect_line!(resp_array(capa));
        if !line.starts_with(b"+OK") {
            if log_attempt {
                crate::log_warning!(
                    "Master replied to REPLCONF capa with an error: {}",
                    String::from_utf8_lossy(&line).trim_end()
                );
            }
            if is_sync_cancelled(&cancel_rx) {
                break 'reconnect_loop;
            }
            monoio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue 'reconnect_loop;
        }

        // 4. PSYNC, continuing our history when we have one (Redis's
        // cached master: what we got from a previous master, or our own
        // history when we were a master).
        let (cached_replid, cached_offset) = hub.psync_request().unwrap_or_default();
        let failing_over = hub.failover_in_progress.load(Ordering::SeqCst);
        let psync_payload = if !cached_replid.is_empty() {
            // Like Redis, ask for the next byte: one past what was applied.
            let next = (cached_offset + 1).to_string();
            if log_attempt {
                crate::log_notice!(
                    "Trying a partial resynchronization (request {}:{}).",
                    cached_replid,
                    next
                );
            }
            // During a failover, FAILOVER asks the target to take over.
            let (n, extra) = if failing_over {
                (4, "$8\r\nFAILOVER\r\n")
            } else {
                (3, "")
            };
            format!(
                "*{}\r\n$5\r\nPSYNC\r\n${}\r\n{}\r\n${}\r\n{}\r\n{}",
                n,
                cached_replid.len(),
                cached_replid,
                next.len(),
                next,
                extra
            )
            .into_bytes()
        } else {
            if log_attempt {
                crate::log_notice!("Partial resynchronization not possible (no cached master)");
            }
            if failing_over {
                // No history to hand over: the target refuses, which
                // aborts the failover.
                b"*4\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n$8\r\nFAILOVER\r\n".to_vec()
            } else {
                b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n".to_vec()
            }
        };

        let line = send_and_expect_line!(psync_payload);
        // Our master sends the full sync over two connections.
        let mut dual = None;
        if !failing_over && line.starts_with(b"+DUALCHANNELSYNC") {
            crate::log_notice!(
                "Full resync from master over two connections (dual-channel replication)"
            );
            hub.link_phase.store(LINK_SYNC, Ordering::Relaxed);
            hub.cached_master.store(false, Ordering::Relaxed);
            match dual_channel_sync(&hub, &router, &master_host, master_port, my_port).await {
                Ok(d) => dual = Some(d),
                Err(e) => {
                    crate::log_warning!("Dual-channel full sync with MASTER failed: {}", e);
                    if let ReplicationRole::Slave {
                        ref mut link_status,
                        ..
                    } = *hub.role.write()
                    {
                        *link_status = "down".to_string();
                    }
                    if is_sync_cancelled(&cancel_rx) {
                        break 'reconnect_loop;
                    }
                    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue 'reconnect_loop;
                }
            }
        }
        let parsed = match &dual {
            Some(d) => Some((false, d.replid.clone(), d.offset)),
            None => parse_psync_reply(&line, &cached_replid, cached_offset),
        };
        if failing_over {
            if parsed.is_some() {
                // The target took over; we continue as its replica.
                hub.clear_failover();
            } else {
                crate::log_warning!(
                    "Failover target rejected the PSYNC request: {}",
                    String::from_utf8_lossy(&line).trim_end()
                );
                hub.abort_failover("Failover target rejected psync request");
                break 'reconnect_loop;
            }
        }
        let Some((is_continue, new_replid, initial_offset)) = parsed else {
            if line.starts_with(b"-NOMASTERLINK") || line.starts_with(b"-LOADING") {
                // A replica serving us lost its own master, or loads: it
                // can serve us later, and we keep our history.
                if log_attempt {
                    crate::log_notice!(
                        "Master is currently unable to PSYNC but should be in the future: {}",
                        String::from_utf8_lossy(&line).trim_end()
                    );
                }
            } else if log_attempt {
                crate::log_warning!(
                    "Unexpected reply to PSYNC from master: {}",
                    String::from_utf8_lossy(&line).trim_end()
                );
            }
            if let ReplicationRole::Slave {
                ref mut link_status,
                ..
            } = *hub.role.write()
            {
                *link_status = "down".to_string();
            }
            if is_sync_cancelled(&cancel_rx) {
                break 'reconnect_loop;
            }
            monoio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue 'reconnect_loop;
        };

        if is_continue {
            hub.continue_with_master(&new_replid);
            crate::log_notice!("Successful partial resynchronization with master.");
            crate::log_notice!(
                "MASTER <-> REPLICA sync: Master accepted a Partial Resynchronization."
            );
        } else {
            crate::log_notice!("Full resync from master: {}:{}", new_replid, initial_offset);
            hub.link_phase.store(LINK_SYNC, Ordering::Relaxed);
            // Our dataset is an earlier point of the master's history: it
            // keeps being served until the new one is loaded.
            let async_loading =
                async_load_wanted(&hub.replid(), &new_replid).then(|| AsyncLoadingGuard::new(&hub));
            // Our own history stays usable until the new dataset loads
            // (`attach_to_new_master`): a transfer that breaks off leaves
            // it to the next attempt, which may continue it with a master
            // that has it (Redis discards its cached master only before it
            // loads, too).
            // The main connection's stream from the snapshot on is read
            // while the RDB loads (dual-channel), not left to our master.
            let mut dual_stream = false;
            let mut receiving = None;
            let (rdb_bytes, rdb_len) = if let Some(d) = dual.take() {
                stream = d.main;
                *hub.sync_conn.lock() = Some(std::os::unix::io::AsRawFd::as_raw_fd(&stream));
                buf = d.buffered;
                dual_stream = true;
                (d.rdb, d.rdb_len)
            } else {
                receiving = (async_loading.is_none() && loading_while_receiving())
                    .then(|| LoadingGuard::new(&hub));
                // 5. Read RDB header: $<len>\r\n
                let rdb_header = loop {
                    match take_rdb_header(&mut buf) {
                        Ok(Some(len)) => break Some(len),
                        Ok(None) => {}
                        Err(()) => break None,
                    }
                    let res = read_from_master(&mut stream, &mut read_buf).await;
                    match res {
                        Ok(0) | Err(_) => {
                            if is_timeout(&res) {
                                log_bulk_timeout();
                            }
                            break None;
                        }
                        Ok(n) => {
                            hub.last_master_io_secs
                                .store(unix_secs(), Ordering::Relaxed);
                            buf.extend_from_slice(&read_buf[..n]);
                        }
                    }
                };

                let rdb_header = match rdb_header {
                    Some(l) => l,
                    None => {
                        crate::log_warning!(
                            "I/O error reading bulk count from MASTER: connection lost or bad header"
                        );
                        if let ReplicationRole::Slave {
                            ref mut link_status,
                            ..
                        } = *hub.role.write()
                        {
                            *link_status = "down".to_string();
                        }
                        if is_sync_cancelled(&cancel_rx) {
                            break 'reconnect_loop;
                        }
                        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue 'reconnect_loop;
                    }
                };

                // 6. Receive the RDB (`rdb_len` bytes, or up to the EOF mark)
                // into a spool file.
                let mut spool = match RdbSpool::create(&router.db_dir, router.port, rdb_header) {
                    Ok(spool) => spool,
                    Err(e) => {
                        crate::log_warning!(
                            "Opening the temp file for the RDB from MASTER failed: {}",
                            e
                        );
                        if is_sync_cancelled(&cancel_rx) {
                            break 'reconnect_loop;
                        }
                        monoio::time::sleep(std::time::Duration::from_millis(1000)).await;
                        continue 'reconnect_loop;
                    }
                };
                let received = loop {
                    match spool.feed(&mut buf) {
                        Ok(true) => break Ok(()),
                        Ok(false) => {}
                        Err(e) => break Err(format!("writing the temp file: {e}")),
                    }
                    let res = read_from_master(&mut stream, &mut read_buf).await;
                    match res {
                        Ok(0) | Err(_) => {
                            if is_timeout(&res) {
                                log_bulk_timeout();
                            }
                            break Err("connection lost".to_string());
                        }
                        Ok(n) => {
                            hub.last_master_io_secs
                                .store(unix_secs(), Ordering::Relaxed);
                            buf.extend_from_slice(&read_buf[..n]);
                        }
                    }
                };
                let rdb_len = spool.written as u64;
                let rdb_bytes = received.and_then(|()| {
                    spool
                        .finish()
                        .map_err(|e| format!("mapping the temp file: {e}"))
                });
                let rdb_bytes = match rdb_bytes {
                    Ok(b) => b,
                    Err(e) => {
                        crate::log_warning!("I/O error trying to sync with MASTER: {}", e);
                        if let ReplicationRole::Slave {
                            ref mut link_status,
                            ..
                        } = *hub.role.write()
                        {
                            *link_status = "down".to_string();
                        }
                        if is_sync_cancelled(&cancel_rx) {
                            break 'reconnect_loop;
                        }
                        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue 'reconnect_loop;
                    }
                };
                (rdb_bytes, rdb_len)
            };
            crate::log_notice!(
                "MASTER <-> REPLICA sync: received {} bytes from master to disk",
                rdb_len
            );

            // 7. Restore RDB into router. A failed load leaves the dataset
            // empty; forget the master's history too, so the next attempt
            // is a full resync rather than a partial one on top of nothing.
            hub.attach_to_new_master();
            let async_loading =
                async_loading.filter(|_| crate::router::Router::can_load_async(&rdb_bytes));
            if async_loading.is_none() {
                crate::log_notice!("MASTER <-> REPLICA sync: Flushing old data");
            }
            crate::log_notice!("MASTER <-> REPLICA sync: Loading DB in memory");
            let loaded = {
                // (Already loading if it was while receiving.)
                let _loading =
                    receiving.or_else(|| async_loading.is_none().then(|| LoadingGuard::new(&hub)));
                // A broken main connection shows up in the streaming loop,
                // which resumes from what was applied.
                let side = dual_stream
                    .then(|| {
                        let budget =
                            dual_channel_buffer_limit().map(|l| l.saturating_sub(buf.len()));
                        SideReader::start(std::os::unix::io::AsRawFd::as_raw_fd(&stream), budget)
                            .ok()
                    })
                    .flatten();
                let loaded = if async_loading.is_some() {
                    router.restore_rdb_bytes_async(rdb_bytes).await
                } else {
                    // The old dataset goes first, a piece at a time between
                    // clients (who get -LOADING), or in the background
                    // with replica-lazy-flush, as Redis does.
                    router.flush_for_full_sync().await;
                    // The load yields between steps too, so clients get
                    // -LOADING (and INFO `loading:1`) meanwhile rather than
                    // a stalled thread; with the old dataset gone, loading
                    // into a fresh one and swapping it in is the same as
                    // loading in place. Legacy-encoded files load blocking.
                    if crate::router::Router::can_load_async(&rdb_bytes) {
                        router.restore_rdb_bytes_async(rdb_bytes).await
                    } else {
                        router.restore_rdb_bytes(rdb_bytes).await
                    }
                };
                if let Some(side) = side {
                    let (read, err) = side.finish();
                    buf.extend_from_slice(&read);
                    if let Some(e) = err {
                        crate::log_warning!("Reading the stream from MASTER while loading: {}", e);
                    }
                }
                loaded
            };
            if let Err(e) = loaded {
                crate::log_warning!(
                    "Failed to load the RDB from MASTER {}:{}: {}",
                    master_host,
                    master_port,
                    e
                );
                if async_loading.is_some() {
                    // The old dataset, an earlier point of the same
                    // history, is still served: the next attempt can load
                    // asynchronously again.
                    crate::log_notice!(
                        "MASTER <-> REPLICA sync: Discarding the half-loaded data and keeping the old dataset"
                    );
                } else {
                    hub.forget_master_history();
                }
                drop(async_loading);
                if is_sync_cancelled(&cancel_rx) {
                    break 'reconnect_loop;
                }
                monoio::time::sleep(std::time::Duration::from_millis(1000)).await;
                continue 'reconnect_loop;
            }
            hub.finish_full_resync(&new_replid, initial_offset);
            drop(async_loading);
        }

        // 8. Mark link_status up
        {
            let mut role = hub.role.write();
            if let ReplicationRole::Slave {
                ref mut link_status,
                ref mut sync_in_progress,
                ..
            } = *role
            {
                *link_status = "up".to_string();
                *sync_in_progress = false;
            }
        }
        hub.note_link_up();
        let mut replica_selected_db = if !is_continue {
            let db = crate::redis_rdb::last_rdb_repl_stream_db();
            hub.replica_selected_db.store(db, Ordering::Relaxed);
            crate::log_notice!("MASTER <-> REPLICA sync: Finished with success");
            db
        } else {
            hub.replica_selected_db.load(Ordering::Relaxed)
        };
        // Only repeated failures are throttled: after a working link breaks,
        // the next attempt is logged in full.
        last_logged_attempt = None;

        // 9. Streaming loop: receive and apply mutations. Commands for other
        // shards are batched per read and applied with one message per
        // shard; the offset advances once the whole batch is applied.
        let mut current_offset = initial_offset;
        let mut batch: Vec<Vec<crate::resp::Command>> = vec![Vec::new(); router.num_shards];
        // Like a Redis replica, acknowledge the applied offset every second
        // (and at once on REPLCONF GETACK): the master needs it for replica
        // lag in INFO and for min-replicas-max-lag. A separate writer task
        // owns the write half, so waiting for the next ack never interrupts
        // a read of the stream.
        let (mut stream, mut ack_writer) = monoio::io::Splitable::into_split(stream);
        let applied = std::rc::Rc::new(std::cell::Cell::new(initial_offset));
        // Wakes the writer for an immediate ack (REPLCONF GETACK).
        let (ack_tx, ack_rx) = flume::unbounded::<()>();
        let applied_w = applied.clone();
        // Batches sent to the shards and not known applied yet, each with
        // the stream offset it completes. The loop reads on while they
        // apply (waiting for every shard after each read held the replica
        // well below what a master writes); the acked offset is the last
        // completed one.
        let in_flight = std::rc::Rc::new(ReplicaBatches::default());
        let in_flight_w = in_flight.clone();
        let ack_router = router.clone();
        monoio::spawn(async move {
            // The first ack goes out at once, as Redis replicas send theirs:
            // after a streamed full sync the master holds the stream until
            // it (see `run_master_replica_stream`).
            let mut first = true;
            let mut last_sent = std::time::Instant::now();
            // With AOF on, acks also carry FACK, the applied offset known
            // fsynced to the AOF (for the master's WAITAOF). `pending` is an
            // applied offset with the AOF bytes every shard had appended
            // when it was read: once those are fsynced, so is the offset.
            let mut fsynced_off = 0u64;
            let mut pending: Option<(u64, LocalAofTarget)> = None;
            loop {
                if !first {
                    // Checked often while a FACK is pending, so the master
                    // hears of the fsync soon after it.
                    let wait = if pending.is_some() { 100 } else { 1000 };
                    match monoio::time::timeout(
                        std::time::Duration::from_millis(wait),
                        ack_rx.recv_async(),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) => break,
                        Err(_) => {
                            let fack_moved = pending.as_ref().is_some_and(|(_, t)| t.fsynced());
                            if !fack_moved
                                && last_sent.elapsed() < std::time::Duration::from_secs(1)
                            {
                                continue;
                            }
                        }
                    }
                }
                first = false;
                while ack_rx.try_recv().is_ok() {}
                in_flight_w.reap(&applied_w);
                let off = applied_w.get();
                let ack = if ack_router.aof().is_some() {
                    if let Some((p_off, t)) = &pending
                        && t.fsynced()
                    {
                        fsynced_off = *p_off;
                        pending = None;
                    }
                    if pending.is_none() && off > fsynced_off {
                        // appendfsync always: fsync now, as a Redis
                        // replica does before its next event loop turn.
                        if crate::aof::appendfsync_is_always(ack_router.base_port) {
                            ack_router.sync_aof().await;
                        }
                        let t = LocalAofTarget::now(ack_router.base_port, ack_router.num_shards);
                        if t.fsynced() {
                            fsynced_off = off;
                        } else {
                            pending = Some((off, t));
                        }
                    }
                    replconf_ack(off, Some(fsynced_off))
                } else {
                    replconf_ack(off, None)
                };
                last_sent = std::time::Instant::now();
                if ack_writer.write_all(ack.into_bytes()).await.0.is_err() {
                    break;
                }
            }
        });
        loop {
            if is_sync_cancelled(&cancel_rx) {
                break 'reconnect_loop;
            }
            let mut protocol_error = false;
            crate::connection::CURRENT_DB.set(replica_selected_db);
            router.local_db.borrow_mut().select_db(replica_selected_db);

            // CLIENT PAUSE (WRITE or ALL) pauses applying the master's
            // stream too, as Redis' PAUSE_ACTION_REPLICA does: what was read
            // waits in `buf`.
            let paused = crate::connection::is_client_paused().is_some();
            if !buf.is_empty() && !paused {
                // Applying a read and feeding it to our backlog and
                // sub-replicas is atomic with respect to snapshots taken on
                // this server (see `ReplicationHub::apply_token`); a snapshot
                // also waits for the batches still applying.
                let _apply = hub.lock_apply_for_stream().await;
                // The exact bytes we process are what our backlog and
                // sub-replicas get. The complete commands are known up front,
                // so they are fed from the buffer as they are; only a stream
                // the scan doesn't follow is copied aside first.
                let fed_ahead = match complete_stream_prefix(&buf) {
                    Some(n) if n > 0 => {
                        hub.feed_from_master(&buf[..n]);
                        Some(n)
                    }
                    _ => None,
                };
                let raw = fed_ahead.is_none().then(|| buf.clone().freeze());
                let start_len = buf.len();
                while !buf.is_empty() {
                    // A MULTI ... EXEC block is applied only once all of it is
                    // here: until then it stays unread, so a link lost
                    // mid-block resumes from its MULTI and the block is
                    // never half applied (nor half in our backlog).
                    if starts_with_multi(&buf) {
                        let block = match take_tx_block(&mut buf) {
                            Ok(Some(block)) => block,
                            Ok(None) => break,
                            Err(()) => {
                                protocol_error = true;
                                break;
                            }
                        };
                        current_offset += block.len as u64;
                        // After everything before it (its GETACK acks it all).
                        drain_replica_batches(&in_flight, &applied).await;
                        let (new_db, ()) = crate::connection::WithCurrentDb {
                            router: &router,
                            db: replica_selected_db,
                            fut: async {
                                for cmd in block.cmds {
                                    router.apply_replica_command_batched(cmd, &mut batch).await;
                                }
                                router.flush_replica_batch(&mut batch).await;
                            },
                        }
                        .await;
                        replica_selected_db = new_db;
                        hub.replica_selected_db
                            .store(replica_selected_db, Ordering::Relaxed);
                        if block.getack {
                            applied.set(current_offset);
                            let _ = ack_tx.send(());
                        }
                        continue;
                    }
                    let initial_buf_len = buf.len();
                    match crate::resp::parse_command_trusted(&mut buf) {
                        Ok(Some(cmd)) => {
                            let consumed = initial_buf_len - buf.len();
                            current_offset += consumed as u64;

                            match &cmd {
                                crate::resp::Command::Replconf(args) => {
                                    if args.len() >= 2 && args[0].eq_ignore_ascii_case(b"getack") {
                                        // Acknowledge only what is applied.
                                        drain_replica_batches(&in_flight, &applied).await;
                                        let (new_db, ()) = crate::connection::WithCurrentDb {
                                            router: &router,
                                            db: replica_selected_db,
                                            fut: router.flush_replica_batch(&mut batch),
                                        }
                                        .await;
                                        replica_selected_db = new_db;
                                        hub.replica_selected_db
                                            .store(replica_selected_db, Ordering::Relaxed);
                                        applied.set(current_offset);
                                        let _ = ack_tx.send(());
                                    }
                                }
                                crate::resp::Command::Ping(_) => {}
                                _ => {
                                    // A command for no single shard runs after
                                    // everything before it is applied.
                                    if crate::connection::target_shard_of_cmd(
                                        &cmd,
                                        router.num_shards,
                                    )
                                    .is_none()
                                    {
                                        drain_replica_batches(&in_flight, &applied).await;
                                    }
                                    let (new_db, ()) = crate::connection::WithCurrentDb {
                                        router: &router,
                                        db: replica_selected_db,
                                        fut: router.apply_replica_command_batched(cmd, &mut batch),
                                    }
                                    .await;
                                    replica_selected_db = new_db;
                                    hub.replica_selected_db
                                        .store(replica_selected_db, Ordering::Relaxed);
                                }
                            }
                        }
                        Ok(None) => break,
                        // Skipping the bad bytes would silently diverge from
                        // the master; reconnect and resume from what was applied.
                        Err(_) => {
                            protocol_error = true;
                            break;
                        }
                    }
                }
                crate::connection::CURRENT_DB.set(replica_selected_db);
                in_flight.push(router.send_replica_batch(&mut batch), current_offset);
                let consumed = start_len - buf.len();
                match (fed_ahead, &raw) {
                    (Some(fed), _) if fed != consumed => {
                        // Our backlog got bytes we didn't apply: our history
                        // can't be continued, the next sync is a full one.
                        crate::log_warning!(
                            "Replication stream: applied {} of {} bytes fed to the backlog",
                            consumed,
                            fed
                        );
                        hub.cached_master.store(false, Ordering::Relaxed);
                        protocol_error = true;
                    }
                    (Some(_), _) => {}
                    (None, Some(raw)) => hub.feed_from_master(&raw[..consumed]),
                    (None, None) => {}
                }
            }
            // What the shards finished is acked (by the periodic ack's next
            // tick); a bounded number of batches stay in flight.
            in_flight.reap(&applied);
            in_flight
                .wait_until(MAX_REPLICA_BATCHES_IN_FLIGHT, &applied)
                .await;
            if in_flight.len() == 0 {
                applied.set(current_offset);
            }
            if protocol_error {
                crate::log_warning!(
                    "Protocol error in the replication stream from MASTER {}:{}",
                    master_host,
                    master_port
                );
                break;
            }

            hub.master_read_ahead
                .store(buf.len() as u64, Ordering::Relaxed);
            if paused && !buf.is_empty() {
                // Not read further while paused (a read would hold an
                // unpause until the master's next bytes).
                while crate::connection::is_client_paused().is_some()
                    && !is_sync_cancelled(&cancel_rx)
                {
                    monoio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                continue;
            }

            // Straight into `buf`, up to 4 MB: a replica applying the stream
            // waits for its shards once per read, so 64 KB reads held it at
            // ~0.4 GB/s.
            let res = read_stream_into(&mut stream, &mut buf).await;
            match res {
                Ok(0) | Err(_) => {
                    if is_timeout(&res) {
                        crate::log_warning!("MASTER timeout: no data nor PING received...");
                    }
                    break;
                }
                Ok(_) => {
                    hub.last_master_io_secs
                        .store(unix_secs(), Ordering::Relaxed);
                    hub.master_read_ahead
                        .store(buf.len() as u64, Ordering::Relaxed);
                }
            }
        }
        hub.master_read_ahead.store(0, Ordering::Relaxed);

        // Applied before a reconnect resumes from the offset.
        drain_replica_batches(&in_flight, &applied).await;
        if hub.link_is_up() {
            hub.note_link_down();
        }
        if let ReplicationRole::Slave {
            ref mut link_status,
            ..
        } = *hub.role.write()
        {
            *link_status = "down".to_string();
        }

        if is_sync_cancelled(&cancel_rx) {
            break 'reconnect_loop;
        }
        crate::log_notice!("Connection with master lost.");
        crate::log_notice!("Caching the disconnected master state.");
        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    if let ReplicationRole::Slave {
        ref mut link_status,
        ..
    } = *hub.role.write()
    {
        *link_status = "down".to_string();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shutdown_in_milliseconds_counts_down_to_the_deadline() {
        assert_eq!(shutdown_in_milliseconds(), 0);
        SHUTDOWN_DEADLINE_MS.store(unix_ms() + 5000, Ordering::Relaxed);
        let left = shutdown_in_milliseconds();
        assert!((1..=5000).contains(&left), "{left}");
        SHUTDOWN_DEADLINE_MS.store(unix_ms().saturating_sub(10), Ordering::Relaxed);
        assert_eq!(
            shutdown_in_milliseconds(),
            1,
            "past the deadline but still waiting"
        );
        SHUTDOWN_DEADLINE_MS.store(0, Ordering::Relaxed);
    }

    /// Without replicas a master doesn't wait (nor pause writes).
    #[monoio::test(timer_enabled = true)]
    async fn test_shutdown_without_replicas_does_not_wait() {
        let start = std::time::Instant::now();
        wait_replicas_before_shutdown(64521, 1).await;
        assert!(start.elapsed() < std::time::Duration::from_millis(500));
        assert!(crate::connection::is_client_paused().is_none());
    }
    use bytes::BytesMut;

    #[monoio::test(timer_enabled = true)]
    async fn test_supervisor_restarts_a_panicked_worker_until_it_returns() {
        let runs = std::cell::Cell::new(0);
        let mut panics = Vec::new();
        supervise_replica_worker(
            || {
                runs.set(runs.get() + 1);
                let run = runs.get();
                async move {
                    if run == 1 {
                        panic!("boom");
                    }
                }
            },
            |msg| {
                panics.push(msg.to_string());
                true
            },
            std::time::Duration::from_millis(1),
        )
        .await;
        assert_eq!(runs.get(), 2);
        assert_eq!(panics, ["boom"]);
    }

    #[monoio::test(timer_enabled = true)]
    async fn test_supervisor_stops_when_told_not_to_restart() {
        let runs = std::cell::Cell::new(0);
        supervise_replica_worker(
            || {
                runs.set(runs.get() + 1);
                async { panic!("{}", String::from("owned boom")) }
            },
            |msg| {
                assert_eq!(msg, "owned boom");
                false
            },
            std::time::Duration::from_millis(1),
        )
        .await;
        assert_eq!(runs.get(), 1);
    }

    #[test]
    fn test_wait_asks_replicas_for_an_ack() {
        let port = 65_004;
        let hub = get_replication_hub(port);
        let (tx, rx) = flume::unbounded();
        let rep = hub.register_replica(77, tx);
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let waiter = monoio::spawn(wait_replicas(port, 1, 5000));
            // WAIT must request an ack rather than sit out the replica's
            // once-a-second report.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let mut stream = Vec::new();
            while !stream.windows(6).any(|w| w == b"GETACK") {
                assert!(std::time::Instant::now() < deadline, "no GETACK sent");
                while let Ok(chunk) = rx.try_recv() {
                    stream.extend_from_slice(&chunk);
                }
                stream.extend_from_slice(&rep.take_pending());
                monoio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            // The replica acks everything up to the GETACK: WAIT returns.
            let t = std::time::Instant::now();
            rep.ack_offset.store(
                hub.master_repl_offset.load(Ordering::SeqCst),
                Ordering::SeqCst,
            );
            assert_eq!(waiter.await, 1);
            assert!(t.elapsed() < std::time::Duration::from_millis(500));
        });
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_backlog_append_and_diff() {
        let mut backlog = ReplicationBacklog::new(20);
        assert_eq!(backlog.first_byte_offset, 1);
        assert!(backlog.can_partial_sync(1, 0));
        assert!(!backlog.can_partial_sync(2, 0));
        assert_eq!(backlog.get_diff(1, 0), Some(Vec::new()));

        // Append 10 bytes: "0123456789"
        backlog.append(b"0123456789", 10);
        assert_eq!(backlog.len(), 10);
        assert_eq!(backlog.first_byte_offset, 1);
        assert!(backlog.can_partial_sync(1, 10));
        assert!(backlog.can_partial_sync(6, 10));
        assert!(backlog.can_partial_sync(11, 10));
        assert!(!backlog.can_partial_sync(12, 10));

        // Diff from offset 1 (target 1, index 0): all 10 bytes
        assert_eq!(backlog.get_diff(1, 10), Some(b"0123456789".to_vec()));
        // Diff from offset 6 (target 6, index 5): "56789"
        assert_eq!(backlog.get_diff(6, 10), Some(b"56789".to_vec()));
        // Diff from offset 11 (target 11, up-to-date): empty
        assert_eq!(backlog.get_diff(11, 10), Some(Vec::new()));

        // Overflow backlog (max_size is 20, append 15 bytes -> total 25 bytes, drain 5)
        backlog.append(b"abcdefghijklmno", 25);
        assert_eq!(backlog.len(), 20);
        // first_byte_offset = 25 - 20 + 1 = 6
        assert_eq!(backlog.first_byte_offset, 6);
        // target < 6 cannot partial sync
        assert!(!backlog.can_partial_sync(5, 25));
        assert_eq!(backlog.get_diff(5, 25), None);
        // target 6 can partial sync (index 0)
        assert!(backlog.can_partial_sync(6, 25));
        assert_eq!(backlog.get_diff(6, 25).unwrap().len(), 20);
    }

    #[test]
    fn test_try_partial_resync() {
        let hub = ReplicationHub::new(19999);
        let (tx, _rx) = flume::unbounded();

        // Initially offset is 0, empty backlog
        let replid = hub.replid();

        // Unknown replid fails
        assert!(
            hub.try_partial_resync(1, tx.clone(), "unknown_replid", 0)
                .is_none()
        );

        // Negative offset fails
        assert!(hub.try_partial_resync(1, tx.clone(), &replid, -1).is_none());

        // Offset 0 succeeds with empty diff
        let res = hub.try_partial_resync(1, tx.clone(), &replid, 1);
        assert!(res.is_some());
        let (out_id, diff, rep) = res.unwrap();
        assert_eq!(out_id, replid);
        assert!(diff.is_empty());
        assert_eq!(rep.id, 1);
        hub.unregister_replica(1);

        // Propagate mutation
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n");
        let current_offset = hub.master_repl_offset.load(Ordering::SeqCst);
        assert!(current_offset > 0);

        // Can partial resync from offset 0 (wants diff from byte 1)
        let res2 = hub.try_partial_resync(2, tx.clone(), &replid, 1);
        assert!(res2.is_some());
        let (_, diff2, _) = res2.unwrap();
        assert_eq!(diff2, b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n");
        hub.unregister_replica(2);

        // Replay from current offset (up to date)
        let res3 = hub.try_partial_resync(3, tx.clone(), &replid, current_offset as i64 + 1);
        assert!(res3.is_some());
        let (_, diff3, _) = res3.unwrap();
        assert!(diff3.is_empty());
        hub.unregister_replica(3);

        // Offset beyond master fails
        assert!(
            hub.try_partial_resync(4, tx.clone(), &replid, (current_offset + 11) as i64)
                .is_none()
        );
    }

    #[test]
    fn test_backlog_resize_keeps_newest_bytes() {
        let mut backlog = ReplicationBacklog::new(8);
        backlog.append(b"abcdef", 6);
        backlog.append(b"ghij", 10); // wraps: holds "cdefghij", first byte 3
        assert_eq!(backlog.first_byte_offset, 3);

        backlog.resize(4);
        assert_eq!(backlog.len(), 4);
        assert_eq!(backlog.first_byte_offset, 7);
        assert_eq!(backlog.get_diff(7, 10), Some(b"ghij".to_vec()));
        assert_eq!(backlog.get_diff(6, 10), None);
        backlog.append(b"kl", 12);
        assert_eq!(backlog.get_diff(9, 12), Some(b"ijkl".to_vec()));

        backlog.resize(16);
        assert_eq!(backlog.first_byte_offset, 9);
        assert_eq!(backlog.get_diff(9, 12), Some(b"ijkl".to_vec()));
        backlog.append(b"mnop", 16);
        assert_eq!(backlog.get_diff(9, 16), Some(b"ijklmnop".to_vec()));
    }

    #[test]
    fn test_full_sync_cut_skips_buffers_then_streams() {
        let hub = ReplicationHub::new(19997);
        hub.propagate_shard(0, b"old");
        let (tx, rx) = flume::unbounded();
        let rep = hub.register_full_sync_replica(7, tx, 2).unwrap();

        // Neither shard has serialized yet: the snapshot will contain it.
        hub.propagate_shard(1, b"in-snap");
        assert!(rx.try_recv().is_err());

        // Shard 0 serialized: its later changes are not in the snapshot.
        hub.arm_full_sync(7, 0);
        hub.propagate_shard(0, b"after0");
        hub.propagate_shard(1, b"in-snap2");
        assert!(rx.try_recv().is_err());
        hub.arm_full_sync(7, 1);
        hub.propagate_shard(1, b"after1");
        assert!(rx.try_recv().is_err());
        assert!(rep.take_pending().is_empty());

        let offset = hub.master_repl_offset.load(Ordering::SeqCst);
        let (_, start, pre) = hub.finish_full_sync(7);
        assert_eq!(pre, b"after0after1");
        assert_eq!(start, offset - pre.len() as u64);

        hub.propagate_shard(1, b"live");
        assert!(rx.try_recv().is_ok());
        assert_eq!(rep.take_pending(), b"live");

        // The replica's stream diverges from the backlog in [start, offset),
        // so a partial resync from inside it must be refused.
        let replid = hub.replid();
        let (tx2, _rx2) = flume::unbounded();
        assert!(!hub.can_partial_resync(&replid, start as i64 + 1));
        assert!(
            hub.try_partial_resync(8, tx2.clone(), &replid, (start + 2) as i64)
                .is_none()
        );
        let now = hub.master_repl_offset.load(Ordering::SeqCst);
        assert!(
            hub.try_partial_resync(8, tx2, &replid, now as i64 + 1)
                .is_some()
        );
    }

    #[test]
    fn test_commands_wait_out_a_short_load_but_not_a_long_one() {
        let port = 19992;
        let hub = get_replication_hub(port);
        let rt = || {
            monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
                .enable_all()
                .build()
                .unwrap()
        };
        // Not loading: no wait.
        assert!(rt().block_on(wait_out_short_load(port)));
        // A load that ends within the wait: the command runs.
        std::thread::scope(|scope| {
            let guard = LoadingGuard::new(&hub);
            assert!(is_loading(port));
            scope.spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(20));
                drop(guard);
            });
            assert!(rt().block_on(wait_out_short_load(port)));
        });
        // One that outlasts it: -LOADING, after about SHORT_LOAD_WAIT.
        let guard = LoadingGuard::new(&hub);
        let start = std::time::Instant::now();
        assert!(!rt().block_on(wait_out_short_load(port)));
        assert!(start.elapsed() >= SHORT_LOAD_WAIT);
        drop(guard);
        assert!(!is_loading(port));
    }

    #[test]
    fn test_replica_congestion_holds_writes_back_until_it_drains() {
        // The threshold is process-wide: restored (to off) however this ends.
        struct Off;
        impl Drop for Off {
            fn drop(&mut self) {
                REPL_BACKPRESSURE_THRESHOLD.store(0, Ordering::Relaxed);
                REPL_BACKPRESSURE_MAX_DELAY_MS.store(100, Ordering::Relaxed);
            }
        }
        let _off = Off;
        let hub = ReplicationHub::new(19993);
        let replid = hub.replid();
        let (tx, _rx) = flume::unbounded();
        let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
        let congested = || rep.congested.load(Ordering::Relaxed);

        // Off (threshold 0): never congested.
        rep.note_congestion(1 << 30);
        assert!(!congested());

        REPL_BACKPRESSURE_THRESHOLD.store(1000, Ordering::Relaxed);
        rep.note_congestion(999);
        assert!(!congested());
        rep.note_congestion(1000);
        assert!(congested());
        assert!(backpressure_active());
        // Stays congested until it drains to half the threshold.
        rep.note_congestion(600);
        assert!(congested());
        rep.note_congestion(500);
        assert!(!congested());

        // A congested replica that overflowed its output limit (and so is
        // dropped) no longer holds writes back.
        rep.note_congestion(5000);
        assert!(congested());
        rep.overflowed.store(true, Ordering::Relaxed);
        rep.note_congestion(5000);
        assert!(!congested());
        rep.overflowed.store(false, Ordering::Relaxed);

        // A replica whose link ended holds writes back no more.
        rep.detach_fd();
        assert!(!congested());
        rep.note_congestion(500);

        // A write waits at most repl-backpressure-max-delay.
        rep.note_congestion(5000);
        REPL_BACKPRESSURE_MAX_DELAY_MS.store(30, Ordering::Relaxed);
        let start = std::time::Instant::now();
        let waited = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap()
            .block_on(backpressure_delay());
        assert!(waited);
        let took = start.elapsed();
        assert!(took >= std::time::Duration::from_millis(30), "{took:?}");
        assert!(took < std::time::Duration::from_secs(2), "{took:?}");
        // Turning it off releases writers even while still congested.
        REPL_BACKPRESSURE_THRESHOLD.store(0, Ordering::Relaxed);
        assert!(!backpressure_active());
    }

    #[test]
    fn test_replica_output_limit_hard_and_soft() {
        use crate::connection::BufferLimit;
        let hub = ReplicationHub::new(19995);
        let replid = hub.replid();
        let (tx, _rx) = flume::unbounded();
        let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
        let limit = BufferLimit::new(1000, 500, 1);
        assert!(!rep.over_limit(499, limit));
        // Above the soft limit: allowed for soft_seconds, then not.
        assert!(!rep.over_limit(600, limit));
        assert!(!rep.over_limit(700, limit));
        std::thread::sleep(std::time::Duration::from_millis(1050));
        assert!(rep.over_limit(700, limit));
        assert!(rep.is_overflowed());

        let (tx, _rx) = flume::unbounded();
        let (_, _, rep) = hub.try_partial_resync(2, tx, &replid, 1).unwrap();
        // Dropping below the soft limit restarts the soft timer.
        assert!(!rep.over_limit(600, limit));
        assert!(!rep.over_limit(100, limit));
        assert_eq!(rep.soft_since_ms.load(Ordering::Relaxed), 0);
        assert!(rep.over_limit(1000, limit));
        // 0 disables a limit.
        let (tx, _rx) = flume::unbounded();
        let (_, _, rep) = hub.try_partial_resync(3, tx, &replid, 1).unwrap();
        assert!(!rep.over_limit(usize::MAX / 2, BufferLimit::new(0, 0, 0)));
        // soft_seconds 0: over the soft limit at all is too much.
        assert!(rep.over_limit(600, BufferLimit::new(0, 500, 0)));
    }

    #[test]
    fn test_replica_over_output_limit_stops_buffering() {
        let hub = ReplicationHub::new(19994);
        let replid = hub.replid();
        let (tx, rx) = flume::unbounded();
        let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
        TEST_REPLICA_LIMIT
            .with(|l| l.set(Some(crate::connection::BufferLimit::new(4 << 20, 0, 0))));
        // The writer is stuck, so the stream piles up past the hard limit.
        let chunk = vec![b'x'; 1 << 20];
        for _ in 0..5 {
            hub.propagate(&chunk);
        }
        assert!(rep.is_overflowed());
        assert!(rep.pending.lock().capacity() < (1 << 20));
        // The writer was woken to drop the link.
        assert!(rx.try_iter().count() >= 2);
        hub.propagate(b"more");
        assert!(rep.take_pending().is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn test_sockets_never_send_zero_copy() {
        // With monoio's "zero-copy" feature, sends of 10 MB or more used
        // MSG_ZEROCOPY: the kernel kept reading the buffer after the send
        // returned, and rudis reuses it at once, so full-sync images reached
        // replicas with bytes overwritten by later writes. Sockets must not
        // be set up for zero-copy sends.
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let client = monoio::net::TcpStream::connect(addr).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            for s in [&client, &server] {
                let fd = std::os::unix::io::AsRawFd::as_raw_fd(s);
                let mut v: libc::c_int = -1;
                let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
                // SAFETY: getsockopt writes at most `len` bytes into `v`, a
                // live local of that size; `fd` is an open socket.
                let r = unsafe {
                    libc::getsockopt(
                        fd,
                        libc::SOL_SOCKET,
                        libc::SO_ZEROCOPY,
                        &mut v as *mut _ as *mut libc::c_void,
                        &mut len,
                    )
                };
                assert_eq!(r, 0);
                assert_eq!(
                    v, 0,
                    "SO_ZEROCOPY is on: monoio's zero-copy feature is enabled"
                );
            }
        });
    }

    #[test]
    fn test_migration_snapshot_is_left_out_of_the_output_limit() {
        let hub = ReplicationHub::new(19972);
        let replid = hub.replid();
        let (tx, _rx) = flume::unbounded();
        let (_, _, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
        TEST_REPLICA_LIMIT
            .with(|l| l.set(Some(crate::connection::BufferLimit::new(4 << 20, 0, 0))));
        // A snapshot twice the limit, queued and then being written.
        rep.send_bytes_unlimited(&vec![b's'; 8 << 20]);
        let chunk = vec![b'x'; 1 << 20];
        rep.send_bytes(&chunk);
        assert!(!rep.is_overflowed());
        let taken = rep.take_pending();
        assert_eq!(taken.len(), (8 << 20) + (1 << 20));
        // Writes queued while the snapshot is in flight still count, and
        // only they do: 1 MB in flight with it, 2 MB queued.
        for _ in 0..2 {
            rep.send_bytes(&chunk);
        }
        assert!(!rep.is_overflowed());
        rep.finish_write();
        // 3 MB queued, then 4 MB: the limit.
        rep.send_bytes(&chunk);
        assert!(!rep.is_overflowed());
        rep.send_bytes(&chunk);
        assert!(rep.is_overflowed());
    }

    #[test]
    fn test_full_sync_buffer_counts_against_output_limit() {
        let hub = ReplicationHub::new(19993);
        let (tx, rx) = flume::unbounded();
        let rep = hub.register_full_sync_replica(9, tx, 1).unwrap();
        hub.arm_full_sync(9, 0);
        TEST_REPLICA_LIMIT
            .with(|l| l.set(Some(crate::connection::BufferLimit::new(4 << 20, 0, 0))));
        let chunk = vec![b'x'; 1 << 20];
        for _ in 0..5 {
            hub.propagate_shard(0, &chunk);
        }
        assert!(rep.is_overflowed());
        assert!(rx.try_recv().is_ok());
        let (_, _, pre) = hub.finish_full_sync(9);
        assert!(pre.is_empty());
    }

    #[test]
    fn test_partial_resync_registers_before_next_change() {
        let hub = ReplicationHub::new(19996);
        hub.propagate(b"a");
        let replid = hub.replid();
        let (tx, rx) = flume::unbounded();
        let (_, diff, rep) = hub.try_partial_resync(1, tx, &replid, 1).unwrap();
        assert_eq!(diff, b"a");
        hub.propagate(b"b");
        hub.propagate(b"c");
        // One wakeup for both changes, which arrive in order in one batch.
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());
        assert_eq!(rep.take_pending(), b"bc");
        hub.propagate(b"d");
        assert!(rx.try_recv().is_ok());
        assert_eq!(rep.take_pending(), b"d");
    }

    #[test]
    fn test_replication_atomic_bypass_and_lock_elimination() {
        let hub = ReplicationHub::new(19998);
        assert!(hub.is_master());
        assert!(!hub.is_slave());
        assert!(!hub.has_replicas.load(Ordering::Relaxed));
        assert!(hub.backlog_active.load(Ordering::Relaxed));

        // When backlog is active, propagate records mutation and increments offset
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        assert!(hub.master_repl_offset.load(Ordering::Relaxed) > 0);

        // Register replica attaches connected replica
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(10, tx);
        assert!(hub.has_replicas.load(Ordering::Relaxed));
        assert!(hub.backlog_active.load(Ordering::Relaxed));
        assert!(HAS_ACTIVE_REPLICATION.load(Ordering::Relaxed));

        // Now propagate mutates backlog and increments offset
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        assert!(hub.master_repl_offset.load(Ordering::Relaxed) > 0);

        hub.unregister_replica(rep.id);
        assert!(!hub.has_replicas.load(Ordering::Relaxed));

        // Make master clears is_slave
        hub.is_slave_atomic.store(true, Ordering::Release);
        assert!(hub.is_slave());
        hub.make_master();
        assert!(hub.is_master());
        assert!(!hub.is_slave());
    }

    /// `hide_expired_keys` follows the shard's server as it is now: hidden
    /// on a read-only replica, not from the moment it is promoted (the
    /// first write after `REPLICAOF NO ONE` must delete what it finds), and
    /// never on a thread that isn't a shard.
    #[test]
    fn test_hide_expired_keys_follows_the_role_at_once() {
        std::thread::spawn(|| {
            assert!(!hide_expired_keys(), "not a shard thread");
            let port = 19993;
            let hub = get_replication_hub(port);
            set_shard_log_context(port, 0, crate::aof::AofSlot::default());
            assert!(!hide_expired_keys(), "a master");
            HAS_SLAVE_INSTANCE.store(true, Ordering::Release);
            hub.is_slave_atomic.store(true, Ordering::Release);
            // replica-read-only is yes by default.
            assert!(hide_expired_keys(), "a read-only replica");
            hub.make_master();
            assert!(!hide_expired_keys(), "promoted");
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_loading_flag_covers_only_its_server_and_clears_on_drop() {
        let hub = get_replication_hub(19991);
        assert!(!is_loading(19991));
        {
            let _loading = LoadingGuard::new(&hub);
            assert!(is_loading(19991));
            assert!(!is_loading(19990));
        }
        assert!(!is_loading(19991));
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _loading = LoadingGuard::new(&hub);
            panic!("load failed");
        }));
        assert!(panicked.is_err());
        assert!(!is_loading(19991));
    }

    #[test]
    fn test_replica_ack_beyond_master_offset_is_ignored() {
        let hub = ReplicationHub::new(19992);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(11, tx);
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        let offset = hub.master_repl_offset.load(Ordering::SeqCst);
        // Registration starts the clock; zero it to see that bad acks
        // do not touch it.
        rep.last_ack_time.store(0, Ordering::SeqCst);

        hub.update_replica_ack(rep.id, offset + 1, None);
        hub.update_replica_ack(rep.id, u64::MAX, None);
        assert_eq!(rep.ack_offset.load(Ordering::SeqCst), 0);
        assert_eq!(rep.last_ack_time.load(Ordering::SeqCst), 0);

        hub.update_replica_ack(rep.id, offset, None);
        assert_eq!(rep.ack_offset.load(Ordering::SeqCst), offset);
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_failover_state_names_and_abort_without_one() {
        let hub = ReplicationHub::new(19985);
        assert_eq!(hub.failover_state_name(), "no-failover");
        assert!(!hub.abort_failover("test"), "nothing to abort");
        hub.failover.lock().phase = FailoverPhase::WaitForSync;
        assert_eq!(hub.failover_state_name(), "waiting-for-sync");
        assert!(
            hub.format_info_replication()
                .contains("master_failover_state:waiting-for-sync")
        );
        hub.failover.lock().phase = FailoverPhase::InProgress;
        assert_eq!(hub.failover_state_name(), "failover-in-progress");
        hub.failover.lock().phase = FailoverPhase::WaitForSync;
        assert!(hub.abort_failover("test"));
        assert_eq!(hub.failover_phase(), FailoverPhase::None);
    }

    #[test]
    fn test_role_names_link_phases_like_redis() {
        assert_eq!(link_state_name(true, LINK_SYNC), "connected");
        assert_eq!(link_state_name(false, LINK_CONNECTING), "connecting");
        assert_eq!(link_state_name(false, LINK_HANDSHAKE), "handshake");
        assert_eq!(link_state_name(false, LINK_SYNC), "sync");
    }

    /// `repl-timeout` on the master: an online replica silent for longer
    /// is dropped; one that never acked (old SYNC) is not.
    #[test]
    fn test_master_drops_replicas_silent_past_repl_timeout() {
        let hub = ReplicationHub::new(19984);
        let (tx, _rx) = flume::unbounded();
        let silent = hub.register_replica(41, tx.clone());
        let fresh = hub.register_replica(42, tx.clone());
        let never_acked = hub.register_replica(43, tx);
        hub.update_replica_ack(silent.id, 0, None);
        hub.update_replica_ack(fresh.id, 0, None);
        silent
            .last_ack_time
            .store(unix_secs() - 61, Ordering::SeqCst);
        never_acked
            .last_ack_time
            .store(unix_secs() - 61, Ordering::SeqCst);
        hub.drop_timed_out_replicas(60);
        assert!(silent.is_disconnected());
        assert!(!fresh.is_disconnected());
        assert!(!never_acked.is_disconnected());
        for id in [41, 42, 43] {
            hub.unregister_replica(id);
        }
    }

    /// A replica's read from a master that went silent gives up after the
    /// timeout instead of waiting forever.
    #[monoio::test(timer_enabled = true)]
    async fn test_read_from_a_silent_master_times_out() {
        let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = monoio::spawn(async move { listener.accept().await.unwrap() });
        let mut stream = monoio::net::TcpStream::connect(addr).await.unwrap();
        let (mut peer, _) = accept.await;
        let mut buf = vec![0u8; 64];
        let t = std::time::Instant::now();
        let res = read_within(&mut stream, &mut buf, std::time::Duration::from_millis(100)).await;
        assert!(is_timeout(&res), "{res:?}");
        assert!(t.elapsed() >= std::time::Duration::from_millis(100));
        // Data within the timeout is read as usual.
        use monoio::io::AsyncWriteRentExt;
        peer.write_all(b"+PONG\r\n").await.0.unwrap();
        let mut buf = vec![0u8; 64];
        let n = read_within(&mut stream, &mut buf, std::time::Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(&buf[..n], b"+PONG\r\n");
    }

    /// WAITAOF counts a replica only by its FACK (the offset it fsynced to
    /// its AOF), and not at all if its acks carry none (no AOF).
    #[test]
    fn test_waitaof_counts_replicas_by_fack() {
        let hub = ReplicationHub::new(19981);
        let (tx, _rx) = flume::unbounded();
        let with_aof = hub.register_replica(21, tx.clone());
        let without = hub.register_replica(22, tx);
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        let off = hub.master_repl_offset.load(Ordering::SeqCst);
        hub.update_replica_ack(with_aof.id, off, Some(off - 1));
        hub.update_replica_ack(without.id, off, None);
        assert_eq!(hub.count_acks(off, false), 2);
        assert_eq!(hub.count_acks(off, true), 0, "not fsynced up to off yet");
        assert_eq!(hub.count_acks(off - 1, true), 1);
        hub.update_replica_ack(with_aof.id, off, Some(off));
        assert_eq!(hub.count_acks(off, true), 1);
        // A FACK beyond the acked offset is capped at it.
        hub.update_replica_ack(with_aof.id, off - 1, Some(off));
        assert_eq!(hub.count_acks(off, true), 0);
        hub.unregister_replica(with_aof.id);
        hub.unregister_replica(without.id);
    }

    #[test]
    fn test_replconf_ack_carries_fack_only_with_aof() {
        assert_eq!(
            replconf_ack(12, None),
            "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$2\r\n12\r\n"
        );
        assert_eq!(
            replconf_ack(12, Some(7)),
            "*5\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$2\r\n12\r\n$4\r\nFACK\r\n$1\r\n7\r\n"
        );
    }

    /// The local target is met once every shard fsynced what it had
    /// appended when WAITAOF ran; later appends do not matter.
    #[test]
    fn test_local_aof_target_waits_for_every_shard() {
        let port = 19982;
        let p = crate::aof::aof_progress_all(port, 2);
        p[0].appended.store(10, Ordering::SeqCst);
        p[1].appended.store(4, Ordering::SeqCst);
        let t = LocalAofTarget::now(port, 2);
        assert!(!t.fsynced());
        p[0].fsynced.store(10, Ordering::SeqCst);
        assert!(!t.fsynced(), "shard 1 not fsynced");
        p[1].appended.store(9, Ordering::SeqCst);
        p[1].fsynced.store(4, Ordering::SeqCst);
        assert!(t.fsynced());
    }

    /// CLIENT UNBLOCK ends a WAIT: TIMEOUT with what it has, ERROR with
    /// an error; a client not waiting isn't unblocked.
    #[monoio::test(timer_enabled = true)]
    async fn test_client_unblock_ends_a_wait() {
        let port = 19988;
        assert!(!unblock_waiter(9001, false));
        let waiter = monoio::spawn(wait_replicas_for(9001, port, 1, 0));
        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(unblock_waiter(9001, false));
        assert_eq!(waiter.await, Ok(0));
        let waiter = monoio::spawn(wait_replicas_for(9001, port, 1, 0));
        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(unblock_waiter(9001, true));
        assert_eq!(waiter.await, Err(WaitError::Unblocked));
        assert!(!unblock_waiter(9001, true), "still registered");
    }

    /// A master turning into a replica ends its WAIT / WAITAOF waits with
    /// an error, as Redis does: writes there will never reach replicas.
    #[monoio::test(timer_enabled = true)]
    async fn test_demotion_ends_waits() {
        let port = 19979;
        let hub = get_replication_hub(port);
        let waiter = monoio::spawn(wait_replicas_for(9002, port, 1, 0));
        let aof_waiter = monoio::spawn(wait_aof(9003, port, None, 0, 1, 0, || true));
        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
        hub.is_slave_atomic.store(true, Ordering::Release);
        assert_eq!(waiter.await, Err(WaitError::Demoted));
        assert_eq!(aof_waiter.await, Err(WaitError::Demoted));
        hub.make_master();
    }

    /// WAIT with no timeout (0) blocks until enough replicas ack, counted
    /// as a blocked client meanwhile.
    #[monoio::test(timer_enabled = true)]
    async fn test_wait_without_timeout_blocks_until_acked() {
        let port = 19983;
        let hub = get_replication_hub(port);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(31, tx);
        hub.propagate(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
        let off = hub.master_repl_offset.load(Ordering::SeqCst);
        let done = std::rc::Rc::new(std::cell::Cell::new(false));
        let d = done.clone();
        let waiter = monoio::spawn(async move {
            let n = wait_replicas(port, 1, 0).await;
            d.set(true);
            n
        });
        monoio::time::sleep(std::time::Duration::from_millis(150)).await;
        // Still blocked (WAIT_BLOCKED_CLIENTS is shared with concurrent
        // tests, so it can only be checked to be non-zero).
        assert!(!done.get(), "WAIT 0 returned without an ack");
        assert!(WAIT_BLOCKED_CLIENTS.load(Ordering::SeqCst) > 0);
        hub.update_replica_ack(rep.id, off, None);
        assert_eq!(waiter.await, 1);
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_good_replicas_counts_recent_online_acks() {
        let hub = ReplicationHub::new(19993);
        let (tx, _rx) = flume::unbounded();
        let fresh = hub.register_replica(21, tx.clone());
        let stale = hub.register_replica(22, tx.clone());
        let syncing = hub.register_full_sync_replica(23, tx, 2).unwrap();
        assert!(fresh.is_online() && !syncing.is_online());
        assert_eq!(hub.good_replicas(10), 2);
        stale
            .last_ack_time
            .store(unix_secs() - 11, Ordering::SeqCst);
        assert_eq!(hub.good_replicas(10), 1);
        assert_eq!(hub.good_replicas(20), 2);
        let _ = hub.finish_full_sync(23);
        assert!(syncing.is_online());
        assert_eq!(hub.good_replicas(10), 2);
        for id in [21, 22, 23] {
            hub.unregister_replica(id);
        }
        assert_eq!(hub.good_replicas(10), 0);
    }

    #[test]
    fn test_replica_address_reported_before_psync_shows_in_info_and_role() {
        let hub = ReplicationHub::new(19994);
        // REPLCONF listening-port arrives before PSYNC registers it.
        hub.set_replica_port(31, 6380);
        hub.note_replica_ip(31, "10.1.2.3".parse().unwrap());
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(31, tx);
        assert_eq!(rep.listening_port.load(Ordering::SeqCst), 6380);
        assert!(hub.pending_peers.lock().is_empty());
        let info = hub.format_info_replication();
        assert!(
            info.contains(
                "connected_slaves:1\r\nslave0:ip=10.1.2.3,port=6380,state=online,offset=0,lag=0\r\n"
            ),
            "{info}"
        );
        let role = hub.format_role_resp();
        assert!(
            role.windows(b"$8\r\n10.1.2.3\r\n$4\r\n6380\r\n".len())
                .any(|w| w == b"$8\r\n10.1.2.3\r\n$4\r\n6380\r\n")
        );
        hub.unregister_replica(31);
    }

    /// A hub that is a replica of `master_replid`, synced at `offset`, with
    /// its master link `up` or not.
    fn replica_hub(port: u16, master_replid: &str, offset: u64, up: bool) -> ReplicationHub {
        let hub = ReplicationHub::new(port);
        *hub.role.write() = ReplicationRole::Slave {
            master_host: "127.0.0.1".to_string(),
            master_port: 6379,
            link_status: if up { "up" } else { "down" }.to_string(),
            sync_in_progress: !up,
        };
        hub.is_slave_atomic.store(true, Ordering::Release);
        hub.finish_full_resync(master_replid, offset);
        hub
    }

    #[test]
    fn test_replica_partial_resync_and_psync2_failover() {
        let master_replid = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2".to_string();
        let hub = replica_hub(19997, &master_replid, 120, true);

        // A replica shows its master's history as its own.
        let info = hub.format_info_replication();
        assert!(info.contains("role:slave"));
        assert!(info.contains(&format!("master_replid:{}\r\n", master_replid)));
        assert!(info.contains("slave_repl_offset:120"));
        assert!(info.contains("master_repl_offset:120\r\n"));
        assert!(info.contains("repl_backlog_first_byte_offset:121\r\n"));
        assert_eq!(hub.psync_request(), Some((master_replid.clone(), 120)));

        // Promote slave to master via make_master
        hub.make_master();
        assert!(hub.is_master());
        assert!(!hub.is_slave());
        assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 120);

        // Like Redis's shiftReplicationId: the master's id is replid2, valid
        // up to offset 120 (second_repl_offset 121), with a new replid.
        let ids = hub.ids();
        assert_ne!(ids.replid, master_replid);
        assert_eq!(ids.replid2, master_replid);
        assert_eq!(ids.second_offset, 121);
        let info = hub.format_info_replication();
        assert!(info.contains(&format!("master_replid2:{}\r\n", master_replid)));
        assert!(info.contains("second_repl_offset:121\r\n"));

        // Test that try_partial_resync succeeds for a client asking for replid2 at offset <= second_offset
        let (tx, _rx) = flume::unbounded();
        let (id, diff, _) = hub
            .try_partial_resync(100, tx.clone(), &master_replid, 121)
            .unwrap();
        // +CONTINUE carries the new id, so the replica learns it.
        assert_eq!(id, ids.replid);
        assert!(diff.is_empty());
        hub.unregister_replica(100);

        // Asking for replid2 at offset > second_offset fails
        assert!(
            hub.try_partial_resync(101, tx, &master_replid, 122)
                .is_none()
        );

        // Promoting a master again changes nothing.
        hub.make_master();
        assert_eq!(hub.ids(), ids);
    }

    #[test]
    fn test_replica_feeds_master_stream_to_backlog_and_subreplicas() {
        let master_replid = "b".repeat(40);
        let hub = replica_hub(19989, &master_replid, 100, true);
        // A sub-replica continues with us using the master's history.
        let (tx, rx) = flume::unbounded();
        let (id, diff, sub) = hub.try_partial_resync(1, tx, &master_replid, 101).unwrap();
        assert_eq!(id, master_replid);
        assert!(diff.is_empty());

        hub.feed_from_master(b"*1\r\n$4\r\nPING\r\n");
        hub.feed_from_master(b"abc");
        assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 117);
        assert!(rx.try_recv().is_ok());
        assert_eq!(sub.take_pending(), b"*1\r\n$4\r\nPING\r\nabc");
        assert_eq!(hub.backlog.read().get_diff(115, 117), Some(b"abc".to_vec()));

        // Local writes on a (writable) replica are not ours to replicate.
        hub.propagate(b"local");
        hub.propagate_shard(0, b"local");
        assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 117);
        assert!(sub.take_pending().is_empty());

        // Another sub-replica resumes from our backlog at the master's offsets.
        let (tx2, _rx2) = flume::unbounded();
        let (_, diff, _) = hub.try_partial_resync(2, tx2, &master_replid, 115).unwrap();
        assert_eq!(diff, b"abc");

        // A promoted replica no longer takes bytes from a stale worker.
        hub.make_master();
        hub.feed_from_master(b"late");
        assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 117);
    }

    #[test]
    fn test_replica_without_master_link_refuses_sync() {
        let master_replid = "c".repeat(40);
        let hub = replica_hub(19988, &master_replid, 10, false);
        assert!(!hub.can_serve_replicas());
        let (tx, _rx) = flume::unbounded();
        assert!(
            hub.try_partial_resync(1, tx.clone(), &master_replid, 11)
                .is_none()
        );
        assert!(hub.register_full_sync_replica(2, tx, 1).is_none());
        assert!(hub.replicas.read().is_empty());
    }

    #[test]
    fn test_master_replid_change_shifts_ids_and_drops_subreplicas() {
        let old = "d".repeat(40);
        let new = "e".repeat(40);
        let hub = replica_hub(19987, &old, 50, true);
        let (tx, _rx) = flume::unbounded();
        let (_, _, sub) = hub.try_partial_resync(1, tx, &old, 51).unwrap();

        // Same id: nothing changes.
        hub.continue_with_master(&old);
        assert!(!sub.is_disconnected());
        assert_eq!(hub.ids().replid, old);

        // The master was promoted: +CONTINUE <new id>.
        hub.continue_with_master(&new);
        let ids = hub.ids();
        assert_eq!(ids.replid, new);
        assert_eq!(ids.replid2, old);
        assert_eq!(ids.second_offset, 51);
        assert!(sub.is_disconnected());
        assert!(hub.replicas.read().is_empty());
        // The sub-replica comes back with the old id and learns the new one.
        let (tx, _rx) = flume::unbounded();
        let (id, _, _) = hub.try_partial_resync(2, tx, &old, 51).unwrap();
        assert_eq!(id, new);
    }

    #[test]
    fn test_full_resync_from_new_master_replaces_history() {
        let old = "f".repeat(40);
        let hub = replica_hub(19986, &old, 70, true);
        hub.feed_from_master(b"xyz");
        let (tx, _rx) = flume::unbounded();
        let (_, _, sub) = hub.try_partial_resync(1, tx, &old, 74).unwrap();

        hub.attach_to_new_master();
        assert!(sub.is_disconnected());
        assert_eq!(hub.psync_request(), None);
        assert_eq!(hub.saved_history(), None);
        assert!(hub.backlog.read().is_empty());

        let new = "1".repeat(40);
        hub.finish_full_resync(&new, 5000);
        let ids = hub.ids();
        assert_eq!(ids.replid, new);
        assert_eq!(ids.replid2, NULL_REPLID);
        assert_eq!(ids.second_offset, -1);
        assert_eq!(hub.psync_request(), Some((new.clone(), 5000)));
        assert_eq!(hub.backlog.read().first_byte_offset, 5001);
        // The old history is gone for sub-replicas.
        let (tx, _rx) = flume::unbounded();
        assert!(hub.try_partial_resync(2, tx, &old, 74).is_none());
    }

    #[test]
    fn test_restore_saved_history() {
        let saved = "2".repeat(40);
        // A master continues the saved history under a new id.
        let hub = ReplicationHub::new(19985);
        hub.restore_saved_history(&saved, 300, 0, false);
        let ids = hub.ids();
        assert_ne!(ids.replid, saved);
        assert_eq!(ids.replid2, saved);
        assert_eq!(ids.second_offset, 301);
        assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 300);
        assert_eq!(hub.backlog.read().first_byte_offset, 301);
        assert!(hub.can_partial_resync(&saved, 301));
        assert!(!hub.can_partial_resync(&saved, 300));
        // A replica asks its master to continue it.
        let hub = ReplicationHub::new(19984);
        hub.restore_saved_history(&saved, 300, 9, true);
        assert_eq!(hub.psync_request(), Some((saved.clone(), 300)));
        assert_eq!(hub.saved_history(), Some((saved.clone(), 300, 0)));
        assert_eq!(hub.replica_selected_db.load(Ordering::Relaxed), 9);
        // Garbage is ignored.
        let hub = ReplicationHub::new(19983);
        hub.restore_saved_history("short", 300, 0, true);
        assert_eq!(hub.master_repl_offset.load(Ordering::SeqCst), 0);
    }

    /// A master restarted from its RDB SELECTs before its first write,
    /// even to DB 0: the replicas resuming from it have the database of
    /// the last SELECT before the save selected (the expired-on-load DELs
    /// went to it). Each such DEL goes to its key's database.
    #[test]
    fn test_restored_master_selects_before_its_first_write() {
        let saved = "5".repeat(40);
        let hub = get_replication_hub(19970);
        hub.restore_saved_history(&saved, 300, 5, false);
        crate::connection::CURRENT_DB.set(0);
        propagate_expired_on_load(19970, &[(0, b"a".to_vec()), (5, b"b".to_vec())]);
        let (tx, _rx) = flume::unbounded();
        let (_, diff, _) = hub.try_partial_resync(1, tx, &saved, 301).unwrap();
        assert_eq!(
            diff,
            b"*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*2\r\n$3\r\nDEL\r\n$1\r\na\r\n\
              *2\r\n$6\r\nSELECT\r\n$1\r\n5\r\n*2\r\n$3\r\nDEL\r\n$1\r\nb\r\n"
        );
        assert_eq!(crate::connection::CURRENT_DB.get(), 0, "restored");
    }

    /// A master restarted from its RDB keeps the backlog only for the
    /// restart grace; then (no replica back) it is released: replication
    /// off, a new id and no replid2, so a later replica full-syncs.
    #[test]
    fn test_restarted_master_releases_an_unused_backlog() {
        let saved = "4".repeat(40);
        let hub = ReplicationHub::new(19986);
        hub.restore_saved_history(&saved, 300, 0, false);
        assert!(hub.replication_active.load(Ordering::SeqCst));
        hub.release_idle_backlog();
        assert!(
            hub.replication_active.load(Ordering::SeqCst),
            "released at once"
        );
        // The grace has passed with no replica.
        hub.no_replicas_since
            .store(unix_secs() - RESTART_BACKLOG_GRACE_SECS, Ordering::SeqCst);
        hub.release_idle_backlog();
        assert!(!hub.replication_active.load(Ordering::SeqCst));
        let ids = hub.ids();
        assert_eq!(ids.replid2, NULL_REPLID);
        assert_ne!(ids.replid, saved);
        assert!(!hub.can_partial_resync(&saved, 301));
        // A replica back within the grace keeps it (repl-backlog-ttl then).
        let hub = ReplicationHub::new(19987);
        hub.restore_saved_history(&saved, 300, 0, false);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(5, tx);
        hub.unregister_replica(rep.id);
        hub.no_replicas_since
            .store(unix_secs() - RESTART_BACKLOG_GRACE_SECS, Ordering::SeqCst);
        hub.release_idle_backlog();
        assert!(hub.replication_active.load(Ordering::SeqCst));
    }

    #[test]
    fn test_failed_sync_forgets_history() {
        let id = "3".repeat(40);
        let hub = replica_hub(19982, &id, 10, true);
        let (tx, _rx) = flume::unbounded();
        let (_, _, sub) = hub.try_partial_resync(1, tx, &id, 11).unwrap();
        hub.forget_master_history();
        assert!(sub.is_disconnected());
        assert_eq!(hub.psync_request(), None);
        assert_ne!(hub.ids().replid, id);
        assert!(!hub.can_partial_resync(&id, 11));
    }

    #[test]
    fn test_per_shard_parallel_replication_flows() {
        let hub = ReplicationHub::new(19996);
        let (tx0, rx0) = flume::bounded(16);
        let (tx1, rx1) = flume::bounded(16);

        // Register flows for Shard 0 and Shard 1
        let flow0 = hub.register_shard_flow(0, 100, tx0, None);
        let flow1 = hub.register_shard_flow(1, 101, tx1, None);

        assert!(hub.has_shard_flows.load(Ordering::Relaxed));
        assert_eq!(flow0.shard_id, 0);
        assert_eq!(flow1.shard_id, 1);

        // Mutation on Shard 0
        let cmd0 = b"*3\r\n$3\r\nSET\r\n$4\r\nkey0\r\n$4\r\nval0\r\n";
        hub.propagate_shard(0, cmd0);

        // Shard 0 flow receives mutation, Shard 1 receives nothing
        assert_eq!(rx0.try_recv().unwrap(), cmd0.to_vec());
        assert!(rx1.try_recv().is_err());
        assert_eq!(flow0.lsn.load(Ordering::Relaxed), cmd0.len() as u64);
        assert_eq!(flow1.lsn.load(Ordering::Relaxed), 0);

        // Mutation on Shard 1
        let cmd1 = b"*3\r\n$3\r\nSET\r\n$4\r\nkey1\r\n$4\r\nval1\r\n";
        hub.propagate_shard(1, cmd1);

        // Shard 1 flow receives mutation, Shard 0 receives nothing
        assert_eq!(rx1.try_recv().unwrap(), cmd1.to_vec());
        assert!(rx0.try_recv().is_err());
        assert_eq!(flow1.lsn.load(Ordering::Relaxed), cmd1.len() as u64);

        // Test ACK tracking
        hub.update_shard_flow_ack(0, 100, 42);
        assert_eq!(flow0.ack_lsn.load(Ordering::Relaxed), 42);

        // Unregister flows
        hub.unregister_shard_flow(0, 100);
        hub.unregister_shard_flow(1, 101);
        assert!(!hub.has_shard_flows.load(Ordering::Relaxed));
    }

    #[test]
    fn test_take_repl_line_bounds_lines() {
        let mut buf = BytesMut::from(&b"+PONG\r\n+OK"[..]);
        assert_eq!(
            &take_repl_line(&mut buf).unwrap().unwrap()[..],
            b"+PONG\r\n"
        );
        assert_eq!(take_repl_line(&mut buf), Ok(None));
        assert_eq!(&buf[..], b"+OK");

        let mut buf = BytesMut::from(&vec![b'a'; MAX_REPL_LINE + 1][..]);
        assert_eq!(take_repl_line(&mut buf), Err(()));
        let mut line = vec![b'a'; MAX_REPL_LINE + 1];
        line.extend_from_slice(b"\r\n");
        assert_eq!(take_repl_line(&mut BytesMut::from(&line[..])), Err(()));
        let mut line = vec![b'a'; MAX_REPL_LINE];
        line.extend_from_slice(b"\r\n");
        let mut buf = BytesMut::from(&line[..]);
        assert_eq!(
            take_repl_line(&mut buf).unwrap().unwrap().len(),
            MAX_REPL_LINE + 2
        );
    }

    /// A diskless `$EOF:<mark>` transfer: the RDB ends where the 40-byte
    /// mark comes, even when the mark arrives split across reads and the
    /// stream follows it in the same read. Such transfers were refused, so
    /// a replica could not take a streamed full sync.
    #[test]
    fn test_rdb_eof_mark_transfer() {
        let mark = *b"0123456789abcdefghij0123456789ABCDEFGHIJ";
        let mut buf =
            BytesMut::from(&b"\n$EOF:0123456789abcdefghij0123456789ABCDEFGHIJ\r\nREDIS"[..]);
        assert_eq!(take_rdb_header(&mut buf), Ok(Some(RdbLen::Mark(mark))));
        assert_eq!(&buf[..], b"REDIS");
        let mut data = b"REDIS0011-payload-".to_vec();
        let rdb_len = data.len();
        data.extend_from_slice(&mark);
        data.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
        // Fed in reads that cut the mark at every position.
        for cut in 0..data.len() {
            let (mut seen, mut searched, mut found) = (Vec::new(), 0, None);
            for part in [&data[..cut], &data[cut..]] {
                seen.extend_from_slice(part);
                if found.is_none() {
                    found = find_rdb_eof_mark(&seen, &mark, searched);
                    searched = seen.len();
                }
            }
            assert_eq!(found, Some(rdb_len), "cut at {cut}");
        }
        assert_eq!(find_rdb_eof_mark(b"REDIS no mark here", &mark, 0), None);
    }

    /// A full sync's RDB goes to a spool file, not memory: fed in reads
    /// split at every point, the file holds exactly the RDB (for both
    /// `$<len>` and `$EOF:` transfers), the stream after it stays in the
    /// buffer, and the mapped result equals the RDB with the file already
    /// gone from the directory.
    #[test]
    fn test_rdb_spool_writes_the_rdb_to_a_file() {
        let dir = std::env::temp_dir().join(format!("rudis-spool-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mark = *b"0123456789abcdefghij0123456789ABCDEFGHIJ";
        let rdb: Vec<u8> = (0..5000u32).map(|i| (i * 7 % 251) as u8).collect();
        let stream = b"*1\r\n$4\r\nPING\r\n";
        for with_mark in [false, true] {
            let mut wire = rdb.clone();
            if with_mark {
                wire.extend_from_slice(&mark);
            }
            wire.extend_from_slice(stream);
            let around_end = rdb.len() - 40..(rdb.len() + 41).min(wire.len() + 1);
            for cut in (0..wire.len()).step_by(7).chain(around_end) {
                let header = if with_mark {
                    RdbLen::Mark(mark)
                } else {
                    RdbLen::Bytes(rdb.len())
                };
                let mut spool = RdbSpool::create(&dir, 1, header).unwrap();
                let mut buf = BytesMut::new();
                let mut done = false;
                for part in [&wire[..cut], &wire[cut..]] {
                    buf.extend_from_slice(part);
                    if !done {
                        done = spool.feed(&mut buf).unwrap();
                    }
                }
                assert!(done, "mark={with_mark} cut={cut}");
                assert_eq!(&buf[..], stream, "mark={with_mark} cut={cut}");
                assert_eq!(
                    std::fs::read(&spool.path).unwrap(),
                    rdb,
                    "mark={with_mark} cut={cut}"
                );
                let loaded = spool.finish().unwrap();
                assert_eq!(&loaded[..], &rdb[..]);
                assert_eq!(
                    std::fs::read_dir(&dir).unwrap().count(),
                    0,
                    "file left behind"
                );
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_take_rdb_header_rejects_bad_lengths() {
        let mut buf = BytesMut::from(&b"\n\n\n$5\r\nREDIS"[..]);
        assert_eq!(take_rdb_header(&mut buf), Ok(Some(RdbLen::Bytes(5))));
        assert_eq!(&buf[..], b"REDIS");
        let mut buf = BytesMut::from(&b"\n\n$12"[..]);
        assert_eq!(take_rdb_header(&mut buf), Ok(None));
        for bad in [
            &b"$abc\r\n"[..],
            b"$\r\n",
            b"$-1\r\n",
            b"$+5\r\n",
            b"$ 5\r\n",
            b"$EOF:012345678901234567890123456789012345678\r\n",
            b"$EOF:01234567890123456789012345678901234567890\r\n",
            b"$99999999999999999999999\r\n",
        ] {
            assert_eq!(
                take_rdb_header(&mut BytesMut::from(bad)),
                Err(()),
                "{:?}",
                bad
            );
        }
        let mut huge = b"$".to_vec();
        huge.extend(std::iter::repeat_n(b'1', MAX_REPL_LINE + 8));
        assert_eq!(take_rdb_header(&mut BytesMut::from(&huge[..])), Err(()));
    }

    #[test]
    fn test_parse_psync_reply_validates_fields() {
        let id = "a".repeat(40);
        let full = format!("+FULLRESYNC {} 42\r\n", id);
        assert_eq!(
            parse_psync_reply(full.as_bytes(), "", 0),
            Some((false, id.clone(), 42))
        );
        assert_eq!(
            parse_psync_reply(b"+CONTINUE\r\n", &id, 7),
            Some((true, id.clone(), 7))
        );
        let cont = format!("+CONTINUE {}\r\n", "b".repeat(40));
        assert_eq!(
            parse_psync_reply(cont.as_bytes(), &id, 7),
            Some((true, "b".repeat(40), 7))
        );
        for bad in [
            format!("+FULLRESYNC {} -5\r\n", id),
            format!("+FULLRESYNC {} x\r\n", id),
            format!("+FULLRESYNC {}\r\n", id),
            format!("+FULLRESYNC {} 1 2\r\n", id),
            "+FULLRESYNC short 1\r\n".to_string(),
            format!("+FULLRESYNC {}! 1\r\n", "a".repeat(39)),
            format!("+CONTINUE {}\r\n", "c".repeat(41)),
            "-ERR no\r\n".to_string(),
            "+FULLRESYNCX\r\n".to_string(),
        ] {
            assert_eq!(parse_psync_reply(bad.as_bytes(), &id, 0), None, "{}", bad);
        }
        assert_eq!(parse_psync_reply(b"+CONTINUE \xff\r\n", &id, 0), None);
    }

    /// Cheap deterministic fuzz of the replica's handshake decoders: they
    /// must never panic and never accept more than they bound.
    #[test]
    fn test_replica_handshake_decoders_fuzz() {
        let alphabet = b"$+-:\r\n0123456789aZ FULLRESYNCONTIE";
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..20_000 {
            let len = (next() % 96) as usize;
            let mut input: Vec<u8> = (0..len)
                .map(|_| alphabet[(next() % alphabet.len() as u64) as usize])
                .collect();
            if next() % 8 == 0 {
                input.splice(0..0, b"+FULLRESYNC ".iter().copied());
            }
            let mut buf = BytesMut::from(&input[..]);
            while let Ok(Some(line)) = take_repl_line(&mut buf) {
                assert!(line.ends_with(b"\r\n") && line.len() <= MAX_REPL_LINE + 2);
                if let Some((_, id, _)) = parse_psync_reply(&line, "", 0) {
                    assert!(valid_replid(&id));
                }
            }
            let mut buf = BytesMut::from(&input[..]);
            let _ = take_rdb_header(&mut buf);
        }
    }

    #[test]
    fn test_full_shard_flow_is_dropped_not_waited_on() {
        let hub = ReplicationHub::new(19995);
        let (tx, rx) = flume::bounded(1);
        let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
        let fd = std::os::unix::io::AsRawFd::as_raw_fd(&ours);
        hub.register_shard_flow(0, 100, tx, Some(fd));

        hub.propagate_shard(0, b"first");
        assert!(hub.has_shard_flows.load(Ordering::Relaxed));
        // The queue is full: the shard must not block, the flow is dropped
        // and its socket shut down so the replica resyncs.
        hub.propagate_shard(0, b"second");
        assert!(!hub.has_shard_flows.load(Ordering::Relaxed));
        assert_eq!(rx.try_recv().unwrap(), b"first".to_vec());
        let mut byte = [0u8; 1];
        assert_eq!(std::io::Read::read(&mut &theirs, &mut byte).unwrap(), 0);
    }

    #[test]
    fn test_detached_shard_flow_leaves_socket_alone() {
        let hub = ReplicationHub::new(19994);
        let (tx, _rx) = flume::bounded(1);
        let (ours, theirs) = std::os::unix::net::UnixStream::pair().unwrap();
        let fd = std::os::unix::io::AsRawFd::as_raw_fd(&ours);
        let flow = hub.register_shard_flow(0, 100, tx, Some(fd));
        flow.detach_fd();
        hub.propagate_shard(0, b"first");
        hub.propagate_shard(0, b"second");
        assert!(!hub.has_shard_flows.load(Ordering::Relaxed));
        std::io::Write::write_all(&mut &ours, b"x").unwrap();
        let mut byte = [0u8; 1];
        assert_eq!(std::io::Read::read(&mut &theirs, &mut byte).unwrap(), 1);
    }

    #[test]
    fn test_announced_ip_port_priority_and_master_last_io() {
        let hub = ReplicationHub::new(19993);
        hub.note_replica_ip(42, "127.0.0.1".parse().unwrap());
        hub.set_replica_port(42, 26379);
        hub.set_replica_announced_ip(42, "10.20.30.40");
        assert_eq!(hub.replica_name(42), "10.20.30.40:26379");

        let (tx, _rx) = flume::unbounded();
        let _rep = hub.register_replica(42, tx);
        let info_master = hub.format_info_replication();
        assert!(
            info_master.contains("slave0:ip=10.20.30.40,port=26379,state=online"),
            "{info_master}"
        );
        let role_resp = String::from_utf8(hub.format_role_resp()).unwrap();
        assert!(
            role_resp.contains("$11\r\n10.20.30.40\r\n$5\r\n26379\r\n"),
            "{role_resp}"
        );

        // Update announced IP after registration
        hub.set_replica_announced_ip(42, "replica.internal.local");
        assert_eq!(hub.replica_name(42), "replica.internal.local:26379");

        // Switch hub to Slave and verify master_last_io_seconds_ago and slave_priority
        *hub.role.write() = ReplicationRole::Slave {
            master_host: "127.0.0.1".to_string(),
            master_port: 6379,
            link_status: "up".to_string(),
            sync_in_progress: false,
        };
        let info_before_io = hub.format_info_replication();
        assert!(
            info_before_io.contains("master_last_io_seconds_ago:-1\r\n"),
            "{info_before_io}"
        );
        assert!(
            info_before_io.contains("slave_priority:100\r\n"),
            "{info_before_io}"
        );

        hub.replica_priority.store(45, Ordering::Relaxed);
        hub.last_master_io_secs
            .store(unix_secs().saturating_sub(2), Ordering::Relaxed);
        let info_after_io = hub.format_info_replication();
        assert!(
            info_after_io.contains("slave_priority:45\r\n"),
            "{info_after_io}"
        );
        assert!(
            info_after_io.contains("master_last_io_seconds_ago:2\r\n")
                || info_after_io.contains("master_last_io_seconds_ago:3\r\n"),
            "{info_after_io}"
        );
    }

    #[test]
    fn test_stream_batch_holds_bytes_until_flush_in_order() {
        let port = 19961;
        let hub = get_replication_hub(port);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(61, tx);
        let progress = stream_progress(port, 0);
        crate::connection::CURRENT_DB.set(0);

        begin_stream_batch(port, 0);
        propagate_shard_bytes(port, 0, b"*1\r\n$3\r\none\r\n");
        propagate_shard_bytes(port, 0, b"*1\r\n$3\r\ntwo\r\n");
        // Held: nothing streamed, and the shard counts as unflushed.
        assert!(rep.take_pending().is_empty());
        assert!(
            progress.flushed.load(Ordering::Acquire) < progress.appended.load(Ordering::Acquire)
        );

        // Another shard's bytes are not this burst's: they go out at once.
        propagate_shard_bytes(port, 1, b"*1\r\n$5\r\nother\r\n");
        assert_eq!(rep.take_pending(), b"*1\r\n$5\r\nother\r\n");

        // A DB change streams the held bytes first, in the old DB.
        crate::connection::CURRENT_DB.set(1);
        propagate_shard_bytes(port, 0, b"*1\r\n$5\r\nthree\r\n");
        let out = rep.take_pending();
        let pos = |needle: &[u8]| out.windows(needle.len()).position(|w| w == needle);
        assert!(
            pos(b"one\r\n*1\r\n$3\r\ntwo\r\n").is_some(),
            "{:?}",
            String::from_utf8_lossy(&out)
        );
        assert!(pos(b"*1\r\n$5\r\nthree\r\n").is_none());

        end_stream_batch();
        let out = rep.take_pending();
        let s = String::from_utf8_lossy(&out);
        // Streamed in DB 1, after a SELECT.
        assert!(s.contains("SELECT") && s.ends_with("three\r\n"), "{s}");
        assert_eq!(
            progress.flushed.load(Ordering::Acquire),
            progress.appended.load(Ordering::Acquire)
        );
        assert!(streams_flushed(port, 2));

        // Outside a burst nothing is held.
        propagate_shard_bytes(port, 0, b"*1\r\n$4\r\nfour\r\n");
        assert!(rep.take_pending().ends_with(b"*1\r\n$4\r\nfour\r\n"));
        crate::connection::CURRENT_DB.set(0);
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_wait_streams_flushed_waits_for_other_shard() {
        let port = 19962;
        let hub = get_replication_hub(port);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(62, tx);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let shard = std::thread::spawn(move || {
            begin_stream_batch(port, 1);
            propagate_shard_bytes(port, 1, b"held");
            held_tx.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(100));
            end_stream_batch();
        });
        held_rx.recv().unwrap();
        assert!(!streams_flushed(port, 2));
        let mut rt = monoio::RuntimeBuilder::<monoio::FusionDriver>::new()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(wait_streams_flushed(port, 2));
        // Returned only once the other shard streamed what it held.
        assert!(rep.take_pending().ends_with(b"held"));
        assert!(streams_flushed(port, 2));
        shard.join().unwrap();
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_wait_writes_streamed_blocking_waits_for_held_bytes() {
        let port = 19965;
        let hub = get_replication_hub(port);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(65, tx);
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let shard = std::thread::spawn(move || {
            begin_stream_batch(port, 2);
            propagate_shard_bytes(port, 2, b"*1\r\n$4\r\nheld\r\n");
            held_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            end_stream_batch();
        });
        held_rx.recv().unwrap();
        // Held: times out rather than report an offset missing them.
        assert!(!wait_writes_streamed_blocking(
            port,
            3,
            std::time::Duration::from_millis(30)
        ));
        go_tx.send(()).unwrap();
        assert!(wait_writes_streamed_blocking(
            port,
            3,
            std::time::Duration::from_secs(5)
        ));
        assert!(rep.take_pending().ends_with(b"held\r\n"));
        shard.join().unwrap();
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_take_tx_block_waits_for_the_whole_block() {
        let cmd = |args: &[&str]| {
            let mut out = format!("*{}\r\n", args.len());
            for a in args {
                out.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
            }
            out
        };
        let block = [
            cmd(&["MULTI"]),
            cmd(&["SET", "a", "1"]),
            cmd(&["REPLCONF", "GETACK", "*"]),
            cmd(&["PING"]),
            cmd(&["SET", "b", "2"]),
            cmd(&["EXEC"]),
        ]
        .concat();
        let tail = cmd(&["SET", "after", "3"]);
        assert!(starts_with_multi(block.as_bytes()));
        assert!(starts_with_multi(b"*1\r\n$5\r\nmulti\r\n"));
        assert!(!starts_with_multi(tail.as_bytes()));

        // Every prefix short of EXEC: nothing taken, the bytes stay.
        for cut in [3, 20, block.len() - 1] {
            let mut buf = bytes::BytesMut::from(&block.as_bytes()[..cut]);
            assert!(take_tx_block(&mut buf).unwrap().is_none(), "cut {cut}");
            assert_eq!(buf.len(), cut);
        }

        let mut buf = bytes::BytesMut::from(format!("{block}{tail}").as_bytes());
        let taken = take_tx_block(&mut buf).unwrap().expect("complete");
        assert_eq!(taken.len, block.len());
        assert!(taken.getack);
        assert_eq!(taken.cmds.len(), 2, "{:?}", taken.cmds);
        assert_eq!(&buf[..], tail.as_bytes());

        let mut bad = bytes::BytesMut::from(&b"*1\r\n$5\r\nMULTI\r\n*x\r\n"[..]);
        assert!(take_tx_block(&mut bad).is_err());
    }

    #[test]
    fn test_parse_endoff() {
        let id = "a".repeat(40);
        assert_eq!(
            parse_endoff(format!("$ENDOFF:42 {id} 7").as_bytes()),
            Some((42, id.clone(), 7))
        );
        for bad in [
            format!("$ENDOFF:x {id} 7"),
            "$ENDOFF:42 short 7".to_string(),
            format!("$ENDOFF:42 {id}"),
            format!("$ENDOFF:42 {id} 7 8"),
            format!("+FULLRESYNC {id} 42"),
        ] {
            assert_eq!(parse_endoff(bad.as_bytes()), None, "{bad}");
        }
    }

    /// The side reader takes what arrives while it runs, in blocking mode
    /// too, and stops when asked even while the peer keeps writing.
    #[test]
    fn test_side_reader_reads_until_stopped() {
        use std::io::Write;
        let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
        let fd = std::os::unix::io::AsRawFd::as_raw_fd(&rx);
        let side = SideReader::start(fd, None).unwrap();
        tx.write_all(b"hello ").unwrap();
        tx.write_all(b"world").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        let writer = std::thread::spawn(move || {
            // A peer that never stops: finish must return anyway.
            let chunk = [b'x'; 4096];
            while tx.write_all(&chunk).is_ok() {}
        });
        let (got, err) = side.finish();
        assert!(err.is_none(), "{err:?}");
        assert!(got.starts_with(b"hello world"));
        drop(rx);
        writer.join().unwrap();

        // A budget stops the reading there (about: whole reads).
        let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
        let side = SideReader::start(std::os::unix::io::AsRawFd::as_raw_fd(&rx), Some(10)).unwrap();
        tx.write_all(b"0123456789").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        tx.write_all(b"more").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        let (got, err) = side.finish();
        assert!(err.is_none());
        assert_eq!(got, b"0123456789", "stopped at the budget");
        let mut left = [0u8; 4];
        std::io::Read::read_exact(&mut &rx, &mut left).unwrap();
        assert_eq!(&left, b"more", "the rest stays in the socket");

        // A peer that closes ends it with the bytes read so far.
        let (mut tx, rx) = std::os::unix::net::UnixStream::pair().unwrap();
        let side = SideReader::start(std::os::unix::io::AsRawFd::as_raw_fd(&rx), None).unwrap();
        tx.write_all(b"bye").unwrap();
        drop(tx);
        std::thread::sleep(std::time::Duration::from_millis(100));
        let (got, err) = side.finish();
        assert_eq!(got, b"bye");
        assert_eq!(err.unwrap().kind(), std::io::ErrorKind::UnexpectedEof);
    }

    /// A dual-channel sync's stream waits under its RDB channel's id for
    /// the main connection that names it, once.
    #[test]
    fn test_rdb_claims_and_dual_channel_peers() {
        let hub = ReplicationHub::new(0);
        hub.note_replica_capa_eof(1);
        hub.note_replica_capa_dual(1);
        set_dual_channel_replication(false);
        assert!(!hub.replica_takes_dual_channel(1), "off by default");
        set_dual_channel_replication(true);
        assert!(hub.replica_takes_dual_channel(1));
        hub.note_replica_capa_dual(2);
        assert!(!hub.replica_takes_dual_channel(2), "needs capa eof too");
        set_dual_channel_replication(false);

        hub.note_rdb_channel(3, true);
        assert!(hub.is_rdb_channel(3) && !hub.is_rdb_channel(4));
        hub.note_rdb_client_id(4, 3);
        assert_eq!(hub.rdb_client_id_of(4), Some(3));

        let (tx, rx) = flume::unbounded();
        let rep = hub.register_replica(3, tx);
        hub.offer_rdb_claim(
            3,
            RdbChannelClaim {
                rep,
                wakeups: rx,
                replid: "r".into(),
                pre: b"pre".to_vec(),
            },
        );
        assert!(hub.rdb_claim_pending(3));
        let claim = hub.take_rdb_claim(3).unwrap();
        assert_eq!((claim.rep.id, &claim.pre[..]), (3, &b"pre"[..]));
        assert!(hub.take_rdb_claim(3).is_none());
        assert!(!hub.withdraw_rdb_claim(3), "already taken");
    }

    #[test]
    fn test_replica_batches_ack_in_order_and_while_idle() {
        use crate::router::ReplicaBatchInFlight;
        let mut rt = monoio::RuntimeBuilder::<monoio::LegacyDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async {
            let batches = std::rc::Rc::new(ReplicaBatches::default());
            let applied = std::rc::Rc::new(std::cell::Cell::new(0u64));
            let (tx1, rx1) = flume::unbounded();
            let (tx2, rx2) = flume::unbounded();
            batches.push(ReplicaBatchInFlight::new_for_test(rx1, 1), 10);
            batches.push(ReplicaBatchInFlight::new_for_test(rx2, 1), 20);
            // The later batch finishing first acks nothing.
            tx2.send(()).unwrap();
            batches.reap(&applied);
            assert_eq!(applied.get(), 0);
            // Once the first finishes, a reap (the periodic ack's, with no
            // read coming) acks both.
            tx1.send(()).unwrap();
            batches.reap(&applied);
            assert_eq!((applied.get(), batches.len()), (20, 0));

            // While the stream loop waits for a batch it took off the queue,
            // a reap doesn't ack the finished ones behind it.
            let (tx3, rx3) = flume::unbounded();
            let (tx4, rx4) = flume::unbounded();
            batches.push(ReplicaBatchInFlight::new_for_test(rx3, 1), 30);
            batches.push(ReplicaBatchInFlight::new_for_test(rx4, 1), 40);
            tx4.send(()).unwrap();
            let (b, a) = (batches.clone(), applied.clone());
            let waiter = monoio::spawn(async move { b.wait_until(1, &a).await });
            monoio::time::sleep(std::time::Duration::from_millis(5)).await;
            batches.reap(&applied);
            assert_eq!(applied.get(), 20);
            tx3.send(()).unwrap();
            waiter.await;
            assert_eq!(applied.get(), 30);
            batches.reap(&applied);
            assert_eq!(applied.get(), 40);
        });
    }

    #[test]
    fn test_complete_stream_prefix_stops_at_partial_commands_and_blocks() {
        let cmd = |args: &[&str]| {
            let mut out = format!("*{}\r\n", args.len());
            for a in args {
                out.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
            }
            out
        };
        let set = cmd(&["SET", "k", "v"]);
        let block = [cmd(&["MULTI"]), cmd(&["INCR", "a"]), cmd(&["exec"])].concat();
        assert_eq!(complete_stream_prefix(b""), Some(0));
        assert_eq!(complete_stream_prefix(set.as_bytes()), Some(set.len()));
        // Every cut inside a command stops before it.
        let two = format!("{set}{set}");
        for cut in set.len() + 1..two.len() {
            assert_eq!(
                complete_stream_prefix(&two.as_bytes()[..cut]),
                Some(set.len()),
                "{cut}"
            );
        }
        // A block counts only once its EXEC is there.
        let s = format!("{set}{block}{set}");
        assert_eq!(complete_stream_prefix(s.as_bytes()), Some(s.len()));
        for cut in set.len() + 1..set.len() + block.len() {
            assert_eq!(
                complete_stream_prefix(&s.as_bytes()[..cut]),
                Some(set.len()),
                "{cut}"
            );
        }
        // Something else than arrays of bulk strings: the slow way.
        assert_eq!(complete_stream_prefix(b"+OK\r\n"), None);
        assert_eq!(complete_stream_prefix(b"*1\r\n:5\r\n"), None);
        assert_eq!(complete_stream_prefix(b"*1\r\n$1\r\nab\r\n"), None);
    }

    #[test]
    fn test_tx_block_sends_multi_lazily_and_nothing_when_empty() {
        let hub = get_replication_hub(19966);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(66, tx);
        // Nothing streamed inside: no block at all.
        hub.tx_block_begin();
        hub.tx_block_end();
        assert!(rep.take_pending().is_empty());
        // MULTI goes out with the first write, ahead of its SELECT.
        crate::connection::CURRENT_DB.set(3);
        hub.tx_block_begin();
        hub.propagate_shard(0, b"*2\r\n$4\r\nINCR\r\n$1\r\na\r\n");
        hub.propagate_shard(1, b"*2\r\n$4\r\nINCR\r\n$1\r\nb\r\n");
        hub.tx_block_end();
        crate::connection::CURRENT_DB.set(0);
        let out = String::from_utf8(rep.take_pending()).unwrap();
        let words: Vec<&str> = out
            .split("\r\n")
            .filter(|w| !w.is_empty() && !w.starts_with(['*', '$']))
            .collect();
        assert_eq!(
            words,
            ["MULTI", "SELECT", "3", "INCR", "a", "INCR", "b", "EXEC"],
            "{out:?}"
        );
        hub.unregister_replica(rep.id);
    }

    #[test]
    fn test_script_writes_go_as_one_block_and_a_single_one_alone() {
        // A port of its own: tests run in parallel and share the hubs.
        let port = 19971;
        let hub = get_replication_hub(port);
        let (tx, _rx) = flume::unbounded();
        let rep = hub.register_replica(71, tx);
        let words = |b: Vec<u8>| -> Vec<String> {
            String::from_utf8(b)
                .unwrap()
                .split("\r\n")
                .filter(|w| !w.is_empty() && !w.starts_with(['*', '$']))
                .map(String::from)
                .collect()
        };
        script_capture_begin();
        propagate_shard_bytes(port, 0, b"*2\r\n$4\r\nINCR\r\n$1\r\na\r\n");
        // Nothing goes out while the script runs.
        assert!(rep.take_pending().is_empty());
        propagate_shard_bytes(port, 0, b"*2\r\n$4\r\nINCR\r\n$1\r\nb\r\n");
        script_capture_end();
        assert_eq!(
            words(rep.take_pending()),
            ["MULTI", "INCR", "a", "INCR", "b", "EXEC"]
        );
        script_capture_begin();
        propagate_shard_bytes(port, 0, b"*2\r\n$4\r\nINCR\r\n$1\r\nc\r\n");
        script_capture_end();
        assert_eq!(words(rep.take_pending()), ["INCR", "c"]);
        // A script that writes nothing streams nothing.
        script_capture_begin();
        script_capture_end();
        assert!(rep.take_pending().is_empty());
        hub.unregister_replica(rep.id);
    }

    #[monoio::test(timer_enabled = true)]
    async fn test_lock_apply_waits_for_replicated_batches_in_flight() {
        let hub = get_replication_hub(19967);
        hub.replica_batches_in_flight.store(1, Ordering::Release);
        let done = std::rc::Rc::new(std::cell::Cell::new(false));
        let waiter = {
            let (hub, done) = (hub.clone(), done.clone());
            monoio::spawn(async move {
                let _g = hub.lock_apply().await;
                done.set(true);
            })
        };
        monoio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!done.get(), "a snapshot started while a batch was applying");
        // The stream loop's own lock doesn't wait.
        drop(waiter);
        hub.replica_batches_in_flight.store(0, Ordering::Release);
        let _g = hub.lock_apply().await;
    }

    #[test]
    fn test_cached_hub_is_the_registered_hub() {
        let hub = get_replication_hub(19963);
        assert!(std::ptr::eq(cached_hub(19963), &*hub));
        assert!(std::ptr::eq(
            cached_hub(19964),
            &*get_replication_hub(19964)
        ));
        assert!(std::ptr::eq(cached_hub(19963), &*hub));
        assert!(std::ptr::eq(
            stream_progress(19963, 3),
            stream_progress(19963, 3)
        ));
        assert!(!std::ptr::eq(
            stream_progress(19963, 2),
            stream_progress(19963, 3)
        ));
    }
}
