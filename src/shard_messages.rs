//! Cross-core shard message types (`CompactResp`, `ShardMessage`, `SlotState`) and load jobs.

use super::*;

/// Inline compact representation of Redis responses for cross-core batch transfers.
/// Avoids heap allocations for responses up to 30 bytes (integers, OK, simple errors, small bulk strings).
/// Bytes of a value [`CompactResp::prefetch`] pulls in; past this the
/// hardware prefetcher has the copy's sequential stream anyway.
const PREFETCH_MAX: usize = 4096;

/// Hints the CPU to load `b`'s cache lines (up to [`PREFETCH_MAX`] bytes).
#[inline(always)]
fn prefetch_bytes(b: &[u8]) {
    #[cfg(target_arch = "x86_64")]
    {
        let n = b.len().min(PREFETCH_MAX);
        let mut off = 0;
        while off < n {
            // SAFETY: a prefetch is only a hint: it never faults or changes
            // memory, and `off < b.len()` keeps the address inside `b`.
            unsafe {
                std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(
                    b.as_ptr().add(off) as *const i8,
                );
            }
            off += 64;
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = b;
}

/// The RESP bulk reply of a 7-bit packed value, unpacked into this
/// thread's reply slab (see [`REPLY_SLAB`]): a slice of a shared
/// allocation instead of a `Vec` of its own.
fn packed_reply_from_slab(s: &crate::compact::CompactStr) -> Bytes {
    REPLY_SLAB.with(|cell| {
        let (slab, scratch) = &mut *cell.borrow_mut();
        scratch.clear();
        s.write_resp_bulk(scratch);
        if slab.capacity() - slab.len() < scratch.len() {
            *slab = bytes::BytesMut::with_capacity(REPLY_SLAB_BYTES.max(scratch.len()));
        }
        slab.extend_from_slice(scratch);
        slab.split().freeze()
    })
}

/// Bytes of each reply slab.
const REPLY_SLAB_BYTES: usize = 256 << 10;

thread_local! {
    /// Replies of packed values (unpacked, encoded) for other shards' batches:
    /// carved from one allocation per slab instead of one `Vec` per reply,
    /// which the batch's owner freed on its core. Plus a scratch buffer.
    static REPLY_SLAB: std::cell::RefCell<(bytes::BytesMut, Vec<u8>)> =
        std::cell::RefCell::new((bytes::BytesMut::new(), Vec::new()));
}

/// Cache-line-aligned (64 B) so adjacent pipeline slots written concurrently by
/// different remote shards never share a 64 B cache line (eliminating MESI
/// false sharing on `responses: Vec<CompactResp>`).
#[repr(align(64))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompactResp {
    Small { len: u8, data: [u8; 30] },
    Big(Vec<u8>),
    Bulk(Bytes),
    Array1Bulk(Bytes),
    RawBytes(Bytes),
}

pub const DIGIT_PAIRS: &[u8; 200] = b"\
00010203040506070809\
10111213141516171819\
20212223242526272829\
30313233343536373839\
40414243444546474849\
50515253545556575859\
60616263646566676869\
70717273747576777879\
80818283848586878889\
90919293949596979899";

impl CompactResp {
    #[inline(always)]
    pub const fn empty() -> Self {
        CompactResp::Small {
            len: 0,
            data: [0u8; 30],
        }
    }

    pub const OK: Self = CompactResp::Small {
        len: 5,
        data: [
            b'+', b'O', b'K', b'\r', b'\n', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0,
        ],
    };

    pub const INT_0: Self = CompactResp::Small {
        len: 4,
        data: [
            b':', b'0', b'\r', b'\n', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0,
        ],
    };

    pub const INT_1: Self = CompactResp::Small {
        len: 4,
        data: [
            b':', b'1', b'\r', b'\n', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0,
        ],
    };

    pub const NULL: Self = CompactResp::Small {
        len: 5,
        data: [
            b'$', b'-', b'1', b'\r', b'\n', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0,
        ],
    };

    pub const NULL_RESP3: Self = CompactResp::Small {
        len: 3,
        data: [
            b'_', b'\r', b'\n', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0,
        ],
    };

    /// `self`, with a RESP2 null turned into RESP3's `_` for a RESP3
    /// client (table fast paths build the RESP2 form).
    #[inline(always)]
    pub fn for_proto(self, is_resp3: bool) -> Self {
        if is_resp3 && self == Self::NULL {
            Self::NULL_RESP3
        } else {
            self
        }
    }

    #[inline(always)]
    pub fn null(is_resp3: bool) -> Self {
        if is_resp3 {
            Self::NULL_RESP3
        } else {
            Self::NULL
        }
    }

    pub const EMPTY_ARRAY: Self = CompactResp::Small {
        len: 4,
        data: [
            b'*', b'0', b'\r', b'\n', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0,
        ],
    };

    #[inline(always)]
    pub fn from_bulk(bytes: &Bytes) -> Self {
        Self::from_bulk_with(bytes, || bytes.clone())
    }

    /// Like [`Self::from_bulk`] for borrowed bytes (copied only if long).
    #[inline(always)]
    pub fn from_bulk_slice(bytes: &[u8]) -> Self {
        Self::from_bulk_with(bytes, || Bytes::copy_from_slice(bytes))
    }

    /// Like [`Self::from_bulk`] for a table string value: short values are
    /// encoded inline, long ones share the value's allocation.
    #[inline(always)]
    pub fn from_compact_str(s: &crate::compact::CompactStr) -> Self {
        if s.is_heap_packed() {
            return CompactResp::RawBytes(packed_reply_from_slab(s));
        }
        Self::from_bulk_with(&s.view(), || s.to_bytes())
    }

    #[inline(always)]
    fn from_bulk_with(bytes: &[u8], owned: impl FnOnce() -> Bytes) -> Self {
        let n = bytes.len();
        if n <= 20 {
            let mut data = [0u8; 30];
            data[0] = b'$';
            let mut len = 1;
            if n < 10 {
                data[len] = b'0' + n as u8;
                len += 1;
            } else if n < 100 {
                data[len] = b'0' + (n / 10) as u8;
                data[len + 1] = b'0' + (n % 10) as u8;
                len += 2;
            } else {
                let mut rev = [0u8; 10];
                let mut rev_len = 0;
                let mut val = n;
                while val > 0 {
                    rev[rev_len] = b'0' + (val % 10) as u8;
                    rev_len += 1;
                    val /= 10;
                }
                for i in (0..rev_len).rev() {
                    data[len] = rev[i];
                    len += 1;
                }
            }
            data[len] = b'\r';
            data[len + 1] = b'\n';
            len += 2;
            data[len..len + n].copy_from_slice(bytes);
            len += n;
            data[len] = b'\r';
            data[len + 1] = b'\n';
            len += 2;
            CompactResp::Small {
                len: len as u8,
                data,
            }
        } else {
            CompactResp::Bulk(owned())
        }
    }

    #[inline(always)]
    pub fn from_owned_bulk(bytes: Bytes) -> Self {
        let n = bytes.len();
        if n <= 20 {
            Self::from_bulk(&bytes)
        } else {
            CompactResp::Bulk(bytes)
        }
    }

    #[inline(always)]
    pub fn from_integer(val: i64) -> Self {
        let mut data = [0u8; 30];
        data[0] = b':';

        match val {
            0 => return Self::INT_0,
            1 => return Self::INT_1,
            2..=9 => {
                data[1] = b'0' + val as u8;
                data[2] = b'\r';
                data[3] = b'\n';
                return CompactResp::Small { len: 4, data };
            }
            10..=99 => {
                let p = (val as usize) * 2;
                data[1] = DIGIT_PAIRS[p];
                data[2] = DIGIT_PAIRS[p + 1];
                data[3] = b'\r';
                data[4] = b'\n';
                return CompactResp::Small { len: 5, data };
            }
            100..=999 => {
                let h = (val / 100) as u8;
                let p = ((val % 100) as usize) * 2;
                data[1] = b'0' + h;
                data[2] = DIGIT_PAIRS[p];
                data[3] = DIGIT_PAIRS[p + 1];
                data[4] = b'\r';
                data[5] = b'\n';
                return CompactResp::Small { len: 6, data };
            }
            1000..=9999 => {
                let p1 = ((val / 100) as usize) * 2;
                let p2 = ((val % 100) as usize) * 2;
                data[1] = DIGIT_PAIRS[p1];
                data[2] = DIGIT_PAIRS[p1 + 1];
                data[3] = DIGIT_PAIRS[p2];
                data[4] = DIGIT_PAIRS[p2 + 1];
                data[5] = b'\r';
                data[6] = b'\n';
                return CompactResp::Small { len: 7, data };
            }
            _ => {}
        }

        let mut len = 1;
        let mut n = if val < 0 {
            data[1] = b'-';
            len = 2;
            val.unsigned_abs()
        } else {
            val as u64
        };
        let mut rev = [0u8; 20];
        let mut rev_len = 0;
        while n > 0 {
            rev[rev_len] = b'0' + (n % 10) as u8;
            rev_len += 1;
            n /= 10;
        }
        for i in (0..rev_len).rev() {
            data[len] = rev[i];
            len += 1;
        }
        data[len] = b'\r';
        data[len + 1] = b'\n';
        CompactResp::Small {
            len: (len + 2) as u8,
            data,
        }
    }

    #[inline(always)]
    pub fn from_slice(bytes: &[u8]) -> Self {
        let len = bytes.len();
        if len <= 30 {
            let mut data = [0u8; 30];
            data[..len].copy_from_slice(bytes);
            CompactResp::Small {
                len: len as u8,
                data,
            }
        } else {
            CompactResp::Big(bytes.to_vec())
        }
    }

    #[inline(always)]
    pub fn from_vec(vec: Vec<u8>) -> Self {
        if vec.len() <= 30 {
            Self::from_slice(&vec)
        } else {
            CompactResp::Big(vec)
        }
    }

    #[inline(always)]
    pub fn estimated_len(&self) -> usize {
        match self {
            CompactResp::Small { len, .. } => *len as usize,
            CompactResp::Big(vec) => vec.len(),
            CompactResp::Bulk(bytes) => bytes.len() + 16,
            CompactResp::Array1Bulk(bytes) => bytes.len() + 20,
            CompactResp::RawBytes(bytes) => bytes.len(),
        }
    }

    #[inline(always)]
    pub fn write_to(&self, out: &mut Vec<u8>) {
        match self {
            CompactResp::Small { len, data } => out.extend_from_slice(&data[..*len as usize]),
            CompactResp::Big(vec) => out.extend_from_slice(vec),
            CompactResp::Bulk(bytes) => crate::connection::write_resp_bulk(out, bytes),
            CompactResp::Array1Bulk(bytes) => {
                out.extend_from_slice(b"*1\r\n");
                crate::connection::write_resp_bulk(out, bytes);
            }
            CompactResp::RawBytes(bytes) => out.extend_from_slice(bytes),
        }
    }

    /// Starts loading a shared value's bytes into cache ahead of
    /// [`Self::write_to`]. A reply assembled from many values (a pipeline of
    /// GETs or MGETs) otherwise takes each value's cache misses one after
    /// another while copying it; prefetching them all first overlaps them.
    #[inline(always)]
    pub fn prefetch(&self) {
        if let CompactResp::Bulk(b) | CompactResp::Array1Bulk(b) | CompactResp::RawBytes(b) = self {
            prefetch_bytes(b);
        }
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            CompactResp::Small { len, data } => &data[..*len as usize],
            CompactResp::Big(vec) => vec.as_slice(),
            CompactResp::Bulk(bytes)
            | CompactResp::Array1Bulk(bytes)
            | CompactResp::RawBytes(bytes) => bytes.as_ref(),
        }
    }

    #[inline(always)]
    pub fn into_vec(self) -> Vec<u8> {
        match self {
            CompactResp::Small { len, data } => data[..len as usize].to_vec(),
            CompactResp::Big(vec) => vec,
            CompactResp::Bulk(bytes) => {
                let mut v = Vec::with_capacity(bytes.len() + 16);
                crate::connection::write_resp_bulk(&mut v, &bytes);
                v
            }
            CompactResp::Array1Bulk(bytes) => {
                let mut v = Vec::with_capacity(bytes.len() + 20);
                v.extend_from_slice(b"*1\r\n");
                crate::connection::write_resp_bulk(&mut v, &bytes);
                v
            }
            CompactResp::RawBytes(bytes) => bytes.to_vec(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScanParams {
    pub slot: usize,
    pub pattern: Option<Bytes>,
    pub count: usize,
    pub key_type: Option<Bytes>,
}

/// A snapshot (RDB save, full sync) could not read a key's tiered value back
/// from disk. The snapshot must then fail as a whole: writing it without the
/// key would silently lose it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TieredReadError {
    pub key: Bytes,
}

impl std::fmt::Display for TieredReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "failed to read the tiered value of key '{}' from disk",
            String::from_utf8_lossy(&self.key)
        )
    }
}

/// Messages passed across CPU cores to access or mutate a shard's data.
/// The source half of a cross-shard move (see `ShardMessage::MoveElement`).
#[derive(Debug)]
pub struct MoveElement {
    pub db: usize,
    pub pop: crate::resp::Command,
    pub dst_shard: usize,
    pub push: MovePush,
    pub logical: bytes::Bytes,
    pub client_id: u64,
    pub is_resp3: bool,
    pub responder: flume::Sender<Vec<u8>>,
}

/// Where the source half of a cross-shard move puts what it took (see
/// `ShardMessage::MoveElement`).
#[derive(Debug, Clone)]
pub enum MovePush {
    /// LPUSH / RPUSH the popped element to `key`.
    List {
        key: bytes::Bytes,
        to: crate::table::ListDirection,
    },
    /// SADD the removed member to `key`.
    Set {
        key: bytes::Bytes,
        member: bytes::Bytes,
    },
}

pub enum ShardMessage {
    /// Transfer an accepted connection to a less loaded shard.
    ///
    /// `SO_REUSEPORT` assigns connections by kernel 4-tuple hash, which is
    /// uneven (see `crate::conn_balance`). The accepting shard hands the raw fd
    /// to the least loaded shard instead of keeping it. All shards are threads
    /// in one process sharing a single fd table, so passing the integer is
    /// sufficient -- no `SCM_RIGHTS`. The sender relinquishes ownership without
    /// closing; the receiver takes it over.
    AdoptConnection {
        fd: std::os::unix::io::RawFd,
        peer: std::net::SocketAddr,
    },
    #[cfg(unix)]
    AdoptKafkaConnection {
        fd: std::os::unix::io::RawFd,
        peer: std::net::SocketAddr,
        kafka_port: u16,
    },
    #[cfg(unix)]
    AdoptUnixConnection {
        fd: std::os::unix::io::RawFd,
    },
    Del {
        db: usize,
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    /// See [`crate::router::Router::del_if_unchanged`].
    DelIfUnchanged {
        db: usize,
        key: Bytes,
        payload: Bytes,
        responder: flume::Sender<bool>,
    },
    DelKeys {
        db: usize,
        keys: Vec<Bytes>,
        responder: flume::Sender<usize>,
    },
    KafkaProduce {
        key: Bytes,
        records: Vec<crate::kafka::protocol::KafkaRecord>,
        responder: flume::Sender<Result<crate::kafka::KafkaProduceOutcome, String>>,
    },
    KafkaProduceRaw {
        key: Bytes,
        raw_batch: Bytes,
        responder: flume::Sender<Result<crate::kafka::KafkaProduceOutcome, i16>>,
    },
    KafkaFetch {
        key: Bytes,
        fetch_offset: u64,
        max_bytes: usize,
        responder: flume::Sender<Result<crate::kafka::KafkaFetchOutcome, String>>,
    },
    KafkaFetchRaw {
        key: Bytes,
        fetch_offset: u64,
        max_bytes: usize,
        responder: flume::Sender<Result<crate::kafka::KafkaRawFetchOutcome, String>>,
    },
    KafkaListOffsets {
        key: Bytes,
        timestamp_ms: i64,
        responder: flume::Sender<Result<crate::kafka::KafkaOffsetsOutcome, String>>,
    },
    KafkaApplyReplicated {
        key: Bytes,
        base_offset: u64,
        raw_batch: Bytes,
        responder: flume::Sender<()>,
    },
    ActiveDefrag {
        responder: flume::Sender<usize>,
    },
    Exists {
        db: usize,
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    IncrBy {
        db: usize,
        key: Bytes,
        delta: i64,
        name: crate::resp::IncrName,
        responder: flume::Sender<Result<i64, String>>,
    },
    Expire {
        db: usize,
        key: Bytes,
        duration: Duration,
        opts: crate::resp::ExpireOptions,
        responder: flume::Sender<bool>,
    },
    Persist {
        db: usize,
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    Ttl {
        db: usize,
        key: Bytes,
        in_millis: bool,
        responder: flume::Sender<i64>,
    },
    CountKeysInSlot {
        slot: u16,
        responder: flume::Sender<usize>,
    },
    GetKeysInSlot {
        slot: u16,
        count: usize,
        responder: flume::Sender<Vec<Bytes>>,
    },
    ClientList {
        filter_ids: Vec<u64>,
        responder: flume::Sender<String>,
    },
    Batch {
        db: usize,
        items: Vec<(usize, u64, Command)>,
        responder: std::sync::Arc<crate::mailbox::BatchResponder>,
        is_resp3: bool,
        /// The client the commands run for (0 if none), so the owning shard
        /// records tracked reads and NOLOOP writes against it.
        client_id: u64,
        /// The requesting client's `CLIENT NO-TOUCH`.
        no_touch: bool,
        /// Defer tracking broadcasts until the requesting client's EXEC
        /// ends (it flushes them).
        defer_bcast: bool,
        /// Replicate these bytes instead of what the commands change (empty:
        /// nothing), right after running them, in this shard's stream: one
        /// half of a cross-shard command replicated as one logical command
        /// (see `Router::execute_remote_replicate_as`).
        replicate_as: Option<bytes::Bytes>,
    },
    Mget {
        db: usize,
        keys: Vec<(usize, Option<Bytes>)>,
        responder: flume::Sender<Vec<(usize, Option<Bytes>)>>,
    },
    ScatterMget {
        shard_id: usize,
        keys: Vec<(usize, Bytes)>,
        descriptor: std::sync::Arc<crate::mailbox::ScatterMgetDescriptor>,
        /// The requesting client's `CLIENT NO-TOUCH`.
        no_touch: bool,
    },
    Mset {
        db: usize,
        pairs: Vec<(Bytes, Bytes)>,
        responder: flume::Sender<Vec<(Bytes, Bytes)>>,
    },
    JsonMget {
        keys: Vec<(usize, Bytes)>,
        path: String,
        responder: flume::Sender<Vec<(usize, Option<String>)>>,
    },
    RewriteAof {
        dir: std::path::PathBuf,
        shard_id: usize,
        responder: flume::Sender<Result<usize, String>>,
    },
    /// `CONFIG SET appendonly`: turns this shard's AOF writer on (writing
    /// to an incremental file until the initial rewrite) or off.
    SetAppendonly {
        on: bool,
        dir: std::path::PathBuf,
        responder: flume::Sender<Result<(), String>>,
    },
    ScatterMset {
        shard_id: usize,
        pairs: Vec<(Bytes, Bytes)>,
        descriptor: std::sync::Arc<crate::mailbox::ScatterMsetDescriptor>,
    },
    FastGet {
        descriptor: std::sync::Arc<crate::mailbox::FastGetDescriptor>,
    },
    FastSet {
        descriptor: std::sync::Arc<crate::mailbox::FastSetDescriptor>,
    },
    NotifyList {
        db: usize,
        keys: Vec<Bytes>,
    },
    SetSlotState {
        slot: u16,
        state: SlotState,
    },
    SetSlotOwner {
        slot: u16,
        owner: usize,
    },
    /// Answered once every slot update sent earlier on the same ring has
    /// been applied (see `Router::sync_slot_tables`).
    SlotBarrier {
        responder: flume::Sender<()>,
    },
    SyncAof {
        responder: flume::Sender<()>,
    },
    /// Write this shard's pending AOF bytes to the kernel (no fsync), then
    /// reply: see `AofWriter::write_through`.
    WriteAof {
        responder: flume::Sender<()>,
    },
    FlushCommandStats {
        responder: flume::Sender<()>,
    },
    ResetCommandStats {
        responder: flume::Sender<()>,
    },
    /// Disconnect this shard's clients subscribed to a channel their user
    /// may no longer access (after ACL SETUSER / ACL LOAD).
    KillRevokedSubscribers {
        responder: flume::Sender<()>,
    },
    SaveRdbChunk {
        /// The chunk, or the failure that makes the snapshot unusable.
        responder: flume::Sender<Result<Vec<u8>, TieredReadError>>,
        /// Replica (client id) whose full sync this chunk is for; the shard
        /// arms the replica's stream cut right after serializing.
        arm_replica: Option<u64>,
    },
    /// Streamed full sync to replica `replica`: start this shard's
    /// point-in-time image and arm the replica's stream cut, in one step
    /// (see [`start_sync_image`]).
    StartSyncImage {
        replica: u64,
        responder: flume::Sender<Result<(), TieredReadError>>,
    },
    /// The next piece of that image (see [`sync_image_step`]).
    SyncImageStep {
        replica: u64,
        /// The buffer of this shard's previous piece, once sent (see
        /// [`AofImage::give_buffer`]).
        recycle: Option<Vec<u8>>,
        responder: flume::Sender<Result<SyncPiece, String>>,
    },
    /// Abandons that image: the full sync failed.
    DropSyncImage {
        replica: u64,
    },
    /// SAVE / BGSAVE: start this shard's point-in-time image (see
    /// [`start_save_image`]).
    StartSaveImage {
        responder: flume::Sender<Result<(), TieredReadError>>,
    },
    /// The next piece of that image (see [`save_image_step`]).
    SaveImageStep {
        responder: flume::Sender<Result<(Vec<u8>, bool), String>>,
    },
    /// Abandons that image: the save failed or was aborted.
    DropSaveImage,
    Publish {
        channel: Bytes,
        message: Bytes,
        responder: flume::Sender<usize>,
    },
    Spublish {
        channel: Bytes,
        message: Bytes,
        responder: flume::Sender<usize>,
    },
    Ssubscribe {
        client_id: u64,
        channel: Bytes,
        sender: crate::pubsub::SubscriberTx,
        is_resp3: bool,
        responder: flume::Sender<()>,
    },
    Sunsubscribe {
        client_id: u64,
        channel: Bytes,
        responder: flume::Sender<()>,
    },
    PubsubChannels {
        pattern: Option<Bytes>,
        responder: flume::Sender<Vec<Bytes>>,
    },
    PubsubShardchannels {
        pattern: Option<Bytes>,
        responder: flume::Sender<Vec<Bytes>>,
    },
    PubsubNumsub {
        channels: Vec<Bytes>,
        responder: flume::Sender<Vec<(Bytes, usize)>>,
    },
    PubsubShardnumsub {
        channels: Vec<Bytes>,
        responder: flume::Sender<Vec<(Bytes, usize)>>,
    },
    PubsubNumpat {
        responder: flume::Sender<Vec<Bytes>>,
    },
    /// This shard's subscribed client ids (see
    /// [`crate::pubsub::PubSubHub::subscribed_client_ids`]).
    PubsubClientIds {
        responder: flume::Sender<Vec<u64>>,
    },
    /// A script command (EVAL/EVALSHA/FCALL) whose keys this shard owns,
    /// run in a task of its own so that, past `busy-reply-threshold`, it can
    /// hand the shard's event loop a turn like a local one (see
    /// [`crate::scripting::run_script_command`]).
    RunScript {
        db: usize,
        cmd: Box<crate::resp::Command>,
        is_resp3: bool,
        client_id: u64,
        responder: flume::Sender<Vec<u8>>,
    },
    /// Executes one `redis.call` / `redis.pcall` command on this locked shard for an active
    /// atomic cross-shard Lua script and sends the raw RESP reply on `reply_tx`.
    ScriptExec {
        db: usize,
        cmd: Box<crate::resp::Command>,
        is_resp3: bool,
        auth_user: String,
        reply_tx: flume::Sender<Vec<u8>>,
    },
    /// Extracts and removes all keys belonging to `slot` on this shard for an atomic
    /// intra-node slot rebalance or hot-slot sub-sharding cutover.
    DrainSlotKeys {
        slot: u16,
        responder: flume::Sender<Vec<(usize, Bytes, Vec<u8>, u64)>>,
    },
    /// Restores entries moved from another shard during an atomic intra-node slot rebalance.
    ImportSlotKeys {
        entries: Vec<(usize, Bytes, Vec<u8>, u64)>,
        responder: flume::Sender<()>,
    },
    RemoveClientPubSub {
        client_id: u64,
    },
    /// Defines (or redefines) a search index on the shard. `aof_record` is
    /// the RESP of the FT.* command to append to the shard's AOF: every
    /// shard's AOF holds the index definitions, as each replays on its own.
    InitSearchIndex {
        schema: Box<crate::search::IndexSchema>,
        aof_record: Option<Bytes>,
        responder: flume::Sender<()>,
    },
    /// Drops a search index; `aof_record` as for `InitSearchIndex`, logged
    /// only if the shard had the index.
    DropSearchIndex {
        name: String,
        aof_record: Option<Bytes>,
        responder: flume::Sender<bool>,
    },
    SearchQuery {
        index: String,
        ast: Box<crate::search::QueryAst>,
        options: Box<crate::search::SearchOptions>,
        responder: flume::Sender<(usize, Vec<crate::search::SearchHit>)>,
    },
    SearchInfo {
        index: String,
        responder: flume::Sender<Option<crate::search::SearchIndexStats>>,
    },
    SearchAddDoc {
        index: String,
        doc_id: String,
        fields: Vec<(String, String)>,
        responder: flume::Sender<Result<(), String>>,
    },
    Keys {
        db: usize,
        pattern: Bytes,
        responder: flume::Sender<Vec<Bytes>>,
    },
    Scan {
        db: usize,
        params: Box<ScanParams>,
        responder: flume::Sender<(usize, Vec<Bytes>)>,
    },
    RandomKey {
        db: usize,
        responder: flume::Sender<Option<Bytes>>,
    },
    ExpireTime {
        db: usize,
        key: Bytes,
        in_millis: bool,
        responder: flume::Sender<i64>,
    },
    AcquireTxLock {
        tx_id: u64,
        responder: flume::Sender<()>,
    },
    /// The source half of a cross-shard LMOVE / SMOVE, run on the source's
    /// shard (see `connection::move_element_from_source`): pops, has the
    /// destination's shard push and replicate the logical command, and
    /// answers with the pop's reply.
    MoveElement(Box<MoveElement>),
    ReleaseTxLock {
        tx_id: u64,
    },
    /// Keys a client wrote on this (writable replica) server: the owner
    /// shard tracks them for expiry (see `ShardDb::replica_local_keys`).
    RememberReplicaKeys {
        db: usize,
        keys: Vec<Bytes>,
    },
    /// Replaces the shard's dataset with its part of a full-sync RDB.
    RestoreRdbChunk {
        data: Bytes,
        /// The AOF directory when AOF is on, to rewrite it after the load.
        aof_dir: Option<std::path::PathBuf>,
        /// True when the RDB's CRC64 was already verified during receive.
        crc_verified: bool,
        /// The keys loaded.
        responder: flume::Sender<Result<u64, String>>,
    },
    /// A replica's asynchronous full-sync load (see [`AsyncLoad`]).
    AsyncLoadRdb(Box<AsyncLoad>),
    /// A replica's incremental streaming RDB load (see [`StreamLoad`]).
    StreamLoadRdb(Box<StreamLoad>),
    /// Runs one shard's dedicated `DFLY FLOW` TCP connection, RDB load, and
    /// steady-state write stream directly on this shard's `io_uring` thread.
    RunDflyFlow(Box<DflyFlowJob>),
    /// Loads a migrated extended structure (see `asm::load_ext`).
    AsmLoadExt {
        records: Vec<u8>,
        command: Vec<u8>,
        responder: flume::Sender<()>,
    },
    /// Drops this shard's dataset before a full-sync load (see
    /// `Router::flush_for_full_sync`).
    FlushForFullSync {
        responder: flume::Sender<()>,
    },
    /// Runs this shard's part of a slot trim (see `asm::start_trim`).
    AsmTrim(std::sync::Arc<crate::asm::TrimJob>),
    /// Starts this shard's part of migration `task`'s snapshot (see
    /// [`start_migration_image`]).
    AsmDumpStart {
        task: u64,
        ranges: Vec<(u16, u16)>,
        responder: flume::Sender<()>,
    },
    /// More of it (see [`migration_image_step`]).
    AsmDumpStep {
        task: u64,
        one_key: bool,
        responder: flume::Sender<Result<(Vec<u8>, bool, u64), String>>,
    },
    /// Drops it (the migration ended).
    AsmDumpAbort {
        task: u64,
    },
    ExecuteReplicaCmd {
        db: usize,
        cmd: Box<Command>,
        responder: flume::Sender<()>,
    },
    /// Replicated commands for this shard, applied in order.
    ExecuteReplicaCmds {
        db: usize,
        cmds: Vec<Command>,
        responder: flume::Sender<()>,
    },
    FlushDb {
        db: usize,
        responder: flume::Sender<()>,
    },
    FlushAll {
        responder: flume::Sender<()>,
    },
    SwapDb {
        db1: usize,
        db2: usize,
        responder: flume::Sender<()>,
    },
    KeyspaceStats {
        responder: flume::Sender<Vec<(usize, usize, usize, u64)>>,
    },
    TierSpill {
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    TierLoad {
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    TierSpillAll {
        responder: flume::Sender<usize>,
    },
    TierCool {
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    TierDecommit {
        key: Option<Bytes>,
        responder: flume::Sender<usize>,
    },
    GetUsedMemory {
        responder: flume::Sender<usize>,
    },
    /// This shard's [`crate::table::MemoryBreakdown`] (for `MEMORY STATS`).
    MemoryBreakdown {
        responder: flume::Sender<crate::table::MemoryBreakdown>,
    },
    /// Run `check_auto_tier_local` (spill this shard's hot keys while the
    /// server is over `maxmemory`); replies with the shard's `used_memory`.
    TierAutoSpill {
        responder: flume::Sender<usize>,
    },
    TryEvictOneKey {
        policy: String,
        responder: flume::Sender<Option<usize>>,
    },
    /// Evict this shard's keys under `policy` while the server is over
    /// `maxmemory` and the shard holds more than `floor` bytes; replies with
    /// the shard's `used_memory` and the tracking invalidations owed to
    /// `client_id` (delivered by the requester ahead of its reply).
    EvictUntilUnder {
        policy: String,
        floor: usize,
        client_id: u64,
        responder: flume::Sender<(usize, Vec<u8>)>,
    },
    StreamColdRead {
        key: Bytes,
        responder: flume::Sender<Option<Bytes>>,
    },
    TierGc {
        responder: flume::Sender<usize>,
    },
    FlushSlots {
        ranges: Vec<(u16, u16)>,
        responder: flume::Sender<usize>,
    },
    Stick {
        keys: Vec<Bytes>,
        responder: flume::Sender<usize>,
    },
    Unstick {
        keys: Vec<Bytes>,
        responder: flume::Sender<usize>,
    },
    IsSticky {
        key: Bytes,
        responder: flume::Sender<bool>,
    },
    Delex {
        db: usize,
        key: Bytes,
        condition: Option<Box<(String, Bytes)>>,
        responder: flume::Sender<bool>,
    },
}

/// A shard's part of a replica's asynchronous full-sync load (Redis's
/// `async_loading`, see `replication::async_load_wanted`): the shard loads
/// its keys of the RDB into a fresh dataset while its clients keep being
/// served from the live one, reports the result on `loaded`, and then, once
/// every shard has loaded, swaps the new dataset in if `commit` says so or
/// drops it, reporting on `done` (see [`run_async_load`]).
pub struct AsyncLoad {
    pub data: Bytes,
    /// The AOF directory when AOF is on, to rewrite it after the swap.
    pub aof_dir: Option<std::path::PathBuf>,
    /// True when the RDB's CRC64 was already verified during receive.
    pub crc_verified: bool,
    /// The keys loaded and the RDB's function libraries (shard 0's).
    pub loaded: flume::Sender<Result<(u64, Vec<String>), String>>,
    pub commit: flume::Receiver<bool>,
    pub done: flume::Sender<Result<(), String>>,
}

/// Runs a shard's part of an asynchronous full-sync load (see [`AsyncLoad`])
/// against its live dataset `db`.
pub async fn run_async_load(
    db: &std::rc::Rc<std::cell::RefCell<ShardDb>>,
    aof: &crate::aof::AofSlot,
    shard_id: usize,
    num_shards: usize,
    job: AsyncLoad,
) {
    let AsyncLoad {
        data,
        aof_dir,
        crc_verified,
        loaded,
        commit,
        done,
    } = job;
    let mut target = db.borrow().new_load_target(shard_id);
    let res = crate::redis_rdb::load_file_async_with_crc(
        &data,
        &mut target,
        shard_id,
        num_shards,
        !crc_verified,
    )
    .await
    .map(|(n, functions)| {
        // As after a blocking load: the keys bypassed the indexing hooks.
        target.rebuild_search_indices();
        (n as u64, functions)
    })
    .map_err(|e| e.to_string());
    drop(data);
    crate::allocator::flush_thread_cache();
    let ok = res.is_ok();
    let _ = loaded.send(res);
    if !(ok && commit.recv_async().await.unwrap_or(false)) {
        drop(target);
        crate::allocator::flush_thread_cache();
        let _ = done.send(Ok(()));
        return;
    }
    // A script suspended past its time limit must keep seeing one dataset.
    if crate::scripting::script_suspended() {
        crate::scripting::wait_script_done().await;
    }
    let writer = aof.get();
    let aof = aof_dir.as_deref().zip(writer.as_ref());
    let res = db.borrow_mut().adopt_loaded_dataset(target, shard_id, aof);
    crate::allocator::flush_thread_cache();
    let _ = done.send(res);
}

/// One shard's half of an incremental streaming full-sync RDB load: receives
/// shard-owned raw RDB chunks over `chunk_rx` as TCP bytes arrive from the
/// primary, parses & inserts them into a staging `ShardDb` in parallel across
/// all shards, and atomically swaps on `commit == true`.
pub struct StreamLoad {
    pub chunk_rx: flume::Receiver<Vec<u8>>,
    pub aof_dir: Option<std::path::PathBuf>,
    pub loaded: flume::Sender<Result<u64, String>>,
    pub commit: flume::Receiver<bool>,
    pub done: flume::Sender<Result<(), String>>,
}

pub async fn run_stream_load(
    db: &std::rc::Rc<std::cell::RefCell<ShardDb>>,
    aof: &crate::aof::AofSlot,
    shard_id: usize,
    job: StreamLoad,
) {
    let StreamLoad {
        chunk_rx,
        aof_dir,
        loaded,
        commit,
        done,
    } = job;
    let mut target = db.borrow().new_load_target(shard_id);
    let mut total_keys = 0u64;
    let mut load_err: Option<String> = None;

    while let Ok(chunk) = chunk_rx.recv_async().await {
        if load_err.is_some() || chunk.is_empty() {
            continue;
        }
        match crate::redis_rdb::load_chunk(&chunk, &mut target) {
            Ok(n) => total_keys += n as u64,
            Err(e) => load_err = Some(e.to_string()),
        }
    }

    let res = match load_err {
        None => {
            target.rebuild_search_indices();
            Ok(total_keys)
        }
        Some(e) => Err(e),
    };
    crate::allocator::flush_thread_cache();
    let ok = res.is_ok();
    let _ = loaded.send(res);
    if !(ok && commit.recv_async().await.unwrap_or(false)) {
        drop(target);
        crate::allocator::flush_thread_cache();
        let _ = done.send(Ok(()));
        return;
    }
    if crate::scripting::script_suspended() {
        crate::scripting::wait_script_done().await;
    }
    let writer = aof.get();
    let aof = aof_dir.as_deref().zip(writer.as_ref());
    let swap_res = db.borrow_mut().adopt_loaded_dataset(target, shard_id, aof);
    crate::allocator::flush_thread_cache();
    let _ = done.send(swap_res);
}

/// Parameters for running a dedicated per-shard `DFLY FLOW` connection directly
/// on the owning shard's `io_uring` thread (zero shard-0 receive bottleneck).
pub struct DflyFlowJob {
    pub addr: std::net::SocketAddr,
    pub master_replid: String,
    pub sync_id: String,
    pub auth_cmd: Option<Vec<u8>>,
    pub aof_dir: Option<std::path::PathBuf>,
    pub hub: std::sync::Arc<crate::replication::ReplicationHub>,
    pub cancel_rx: flume::Receiver<()>,
    pub stop_flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub loaded: flume::Sender<Result<(usize, u64), String>>,
    pub commit: flume::Receiver<bool>,
    pub swapped: flume::Sender<Result<(), String>>,
    pub dropped: flume::Sender<()>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SlotState {
    Stable,
    Migrating(String),
    Importing(String),
    Moved(String),
}
