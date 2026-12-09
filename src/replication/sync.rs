//! Replica-side synchronization loop (`RdbSpool`, `SideReader`, dual-channel & PSYNC2 sync).

use super::*;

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
pub(super) fn take_repl_line(buf: &mut bytes::BytesMut) -> Result<Option<bytes::BytesMut>, ()> {
    match buf.windows(2).position(|w| w == b"\r\n") {
        Some(pos) if pos <= MAX_REPL_LINE => Ok(Some(buf.split_to(pos + 2))),
        Some(_) => Err(()),
        None if buf.len() > MAX_REPL_LINE => Err(()),
        None => Ok(None),
    }
}

/// How a full-sync RDB is delimited.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub(super) enum RdbLen {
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
pub(super) fn take_rdb_header(buf: &mut bytes::BytesMut) -> Result<Option<RdbLen>, ()> {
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
pub(super) fn find_rdb_eof_mark(
    buf: &[u8],
    mark: &[u8; RDB_EOF_MARK_LEN],
    from: usize,
) -> Option<usize> {
    let start = from.saturating_sub(RDB_EOF_MARK_LEN - 1);
    memchr::memmem::find(buf.get(start..)?, mark).map(|p| start + p)
}

/// Receives a full sync's RDB into a file in the data dir, then maps it
/// for loading, as Redis replicas do by default (`repl-diskless-load
/// disabled`). Holding it in memory meant a replica needed the dataset
/// twice over during a full sync (the RDB, then what it loads into).
/// Whether full-sync RDB spooling should stay entirely in memory (zero temp
/// file / zero disk I/O): active when `repl-diskless-load` is enabled and no
/// tight `maxmemory` cap is configured (otherwise the temp-file mmap keeps the
/// RDB outside allocator accounting).
fn diskless_memory_spool(port: u16) -> bool {
    REPL_DISKLESS_LOAD.load(Ordering::Relaxed) != 0 && crate::tiering::get_max_memory(port) == 0
}

enum SpoolSink {
    File {
        file: std::fs::File,
        path: std::path::PathBuf,
    },
    #[cfg(target_os = "linux")]
    Memfd(std::fs::File),
    Memory(Vec<u8>),
    Streaming {
        demux: crate::redis_rdb::StreamingRdbDemuxer,
        out_chunks: Vec<Vec<u8>>,
        status: crate::redis_rdb::StreamDemuxStatus,
    },
}

/// Receives a full sync's RDB into a temp file (default, `repl-diskless-load
/// disabled`) or directly in memory (`repl-diskless-load` enabled), computing
/// its CRC64 incrementally while streaming.
pub(super) struct RdbSpool {
    sink: SpoolSink,
    header: RdbLen,
    written: usize,
    /// For `$EOF:` transfers: the last bytes seen, held back in case they
    /// start the mark.
    carry: Vec<u8>,
    /// Incremental CRC64 over all bytes written except the trailing 8 bytes
    /// (held in `tail[..tail_len]`), computed while streaming so shards skip
    /// redundant per-shard CRC64 passes during load.
    crc: u64,
    tail: [u8; 8],
    tail_len: usize,
}

impl RdbSpool {
    /// Creates a zero-disk streaming demux spool that slices raw RDB records
    /// by owning shard on the fly as TCP chunks arrive.
    fn create_streaming(header: RdbLen, num_shards: usize) -> Self {
        let mut out_chunks = Vec::with_capacity(num_shards.max(1));
        for _ in 0..num_shards.max(1) {
            out_chunks.push(Vec::with_capacity(32 * 1024));
        }
        RdbSpool {
            sink: SpoolSink::Streaming {
                demux: crate::redis_rdb::StreamingRdbDemuxer::new(num_shards),
                out_chunks,
                status: crate::redis_rdb::StreamDemuxStatus::NeedMore,
            },
            header,
            written: 0,
            carry: Vec::with_capacity(RDB_EOF_MARK_LEN),
            crc: 0,
            tail: [0; 8],
            tail_len: 0,
        }
    }

    fn streaming_status(&self) -> Option<crate::redis_rdb::StreamDemuxStatus> {
        match &self.sink {
            SpoolSink::Streaming { status, .. } => Some(*status),
            _ => None,
        }
    }

    fn take_ready_stream_chunks(&mut self, min_bytes: usize) -> Vec<(usize, Vec<u8>)> {
        let mut ready = Vec::new();
        if let SpoolSink::Streaming { out_chunks, .. } = &mut self.sink {
            for (sid, buf) in out_chunks.iter_mut().enumerate() {
                if buf.len() >= min_bytes && !buf.is_empty() {
                    let cap = if min_bytes > 0 { 32 * 1024 } else { 0 };
                    let chunk = std::mem::replace(buf, Vec::with_capacity(cap));
                    ready.push((sid, chunk));
                }
            }
        }
        ready
    }

    fn take_streaming_functions(&mut self) -> Vec<String> {
        if let SpoolSink::Streaming { demux, .. } = &mut self.sink {
            demux.take_staged_functions()
        } else {
            Vec::new()
        }
    }

    /// Picks in-memory diskless spooling when `repl-diskless-load` is on (and
    /// `maxmemory` is unset), otherwise creates a temp file in `dir`.
    pub(super) fn create_for_sync(
        dir: &std::path::Path,
        port: u16,
        header: RdbLen,
    ) -> std::io::Result<Self> {
        if diskless_memory_spool(port) {
            Ok(Self::in_memory(header))
        } else {
            Self::create(dir, port, header)
        }
    }

    /// An in-memory spool (zero disk I/O) for `repl-diskless-load` modes.
    /// On Linux, uses an anonymous `memfd_create` RAM-backed fd so streaming
    /// writes never trigger `Vec` doubling reallocations/copies and `finish()`
    /// maps the pages in O(1) via `MappedFile::from_file`.
    pub(super) fn in_memory(header: RdbLen) -> Self {
        #[cfg(target_os = "linux")]
        let sink = {
            use std::os::unix::io::FromRawFd;
            // SAFETY: null-terminated static name with MFD_CLOEXEC; on success
            // we immediately take sole ownership of the returned fd in `File`.
            let fd = unsafe { libc::memfd_create(c"rudis-rdb-spool".as_ptr(), libc::MFD_CLOEXEC) };
            if fd >= 0 {
                // SAFETY: `memfd_create` just returned a fresh owned fd >= 0.
                let file = unsafe { std::fs::File::from_raw_fd(fd) };
                SpoolSink::Memfd(file)
            } else {
                let cap = match header {
                    RdbLen::Bytes(n) => n.min(64 << 20),
                    RdbLen::Mark(_) => 1 << 20,
                };
                SpoolSink::Memory(Vec::with_capacity(cap))
            }
        };
        #[cfg(not(target_os = "linux"))]
        let sink = {
            let cap = match header {
                RdbLen::Bytes(n) => n.min(64 << 20),
                RdbLen::Mark(_) => 1 << 20,
            };
            SpoolSink::Memory(Vec::with_capacity(cap))
        };
        RdbSpool {
            sink,
            header,
            written: 0,
            carry: Vec::new(),
            crc: 0,
            tail: [0u8; 8],
            tail_len: 0,
        }
    }

    /// A new spool file in `dir` for the server on `port`, removing any a
    /// previous attempt left behind.
    pub(super) fn create(
        dir: &std::path::Path,
        port: u16,
        header: RdbLen,
    ) -> std::io::Result<Self> {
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
            sink: SpoolSink::File { file, path },
            header,
            written: 0,
            carry: Vec::new(),
            crc: 0,
            tail: [0u8; 8],
            tail_len: 0,
        })
    }

    #[cfg(test)]
    pub(super) fn file_path(&self) -> Option<&std::path::Path> {
        match &self.sink {
            SpoolSink::File { path, .. } => Some(path.as_path()),
            #[cfg(target_os = "linux")]
            SpoolSink::Memfd(_) => None,
            SpoolSink::Memory(_) | SpoolSink::Streaming { .. } => None,
        }
    }

    fn write_rdb_bytes(&mut self, slice: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        if slice.is_empty() {
            return Ok(());
        }
        match &mut self.sink {
            SpoolSink::File { file, .. } => file.write_all(slice)?,
            #[cfg(target_os = "linux")]
            SpoolSink::Memfd(file) => file.write_all(slice)?,
            SpoolSink::Memory(buf) => buf.extend_from_slice(slice),
            SpoolSink::Streaming {
                demux,
                out_chunks,
                status,
            } => {
                if *status == crate::redis_rdb::StreamDemuxStatus::NeedMore {
                    match demux.feed(slice, out_chunks) {
                        Ok(s) => *status = s,
                        Err(e) => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                e.to_string(),
                            ));
                        }
                    }
                }
                self.written += slice.len();
                return Ok(());
            }
        }
        self.written += slice.len();
        if self.tail_len + slice.len() <= 8 {
            self.tail[self.tail_len..self.tail_len + slice.len()].copy_from_slice(slice);
            self.tail_len += slice.len();
        } else if slice.len() >= 8 {
            if self.tail_len > 0 {
                self.crc = crate::table::crc64_update(self.crc, &self.tail[..self.tail_len]);
            }
            let body = slice.len() - 8;
            if body > 0 {
                self.crc = crate::table::crc64_update(self.crc, &slice[..body]);
            }
            self.tail.copy_from_slice(&slice[body..]);
            self.tail_len = 8;
        } else {
            let flush = self.tail_len + slice.len() - 8;
            self.crc = crate::table::crc64_update(self.crc, &self.tail[..flush]);
            let rem = self.tail_len - flush;
            self.tail.copy_within(flush..self.tail_len, 0);
            self.tail[rem..8].copy_from_slice(slice);
            self.tail_len = 8;
        }
        Ok(())
    }

    /// Moves the RDB's bytes from `buf` to the file, leaving whatever follows
    /// the RDB (the replication stream) in `buf`. True once the RDB is all
    /// written.
    pub(super) fn feed(&mut self, buf: &mut bytes::BytesMut) -> std::io::Result<bool> {
        if buf.is_empty() {
            return Ok(matches!(self.header, RdbLen::Bytes(0)));
        }
        let chunk = buf.split();
        if let Some(tail) = self.feed_slice(&chunk)? {
            buf.extend_from_slice(tail);
            return Ok(true);
        }
        Ok(false)
    }

    /// Feeds a raw received slice into the spool without intermediate buffer
    /// allocation or copies. Returns `Ok(Some(tail))` with any post-RDB stream
    /// bytes once the RDB transfer completes, or `Ok(None)` if more bytes are
    /// needed.
    pub(super) fn feed_slice<'a>(&mut self, data: &'a [u8]) -> std::io::Result<Option<&'a [u8]>> {
        match self.header {
            RdbLen::Bytes(n) => {
                let take = (n - self.written).min(data.len());
                self.write_rdb_bytes(&data[..take])?;
                if self.written == n {
                    Ok(Some(&data[take..]))
                } else {
                    Ok(None)
                }
            }
            RdbLen::Mark(mark) => {
                let mark = &mark;
                let carry_len = self.carry.len();
                // 1. Check for a mark spanning the carry/data boundary using a
                // small stack buffer (at most 39 + 40 = 79 bytes).
                if carry_len > 0 {
                    let take = data.len().min(RDB_EOF_MARK_LEN);
                    let mut edge = [0u8; RDB_EOF_MARK_LEN * 2];
                    edge[..carry_len].copy_from_slice(&self.carry);
                    edge[carry_len..carry_len + take].copy_from_slice(&data[..take]);
                    let edge_len = carry_len + take;
                    if let Some(end) = find_rdb_eof_mark(&edge[..edge_len], mark, 0) {
                        self.write_rdb_bytes(&edge[..end])?;
                        self.carry.clear();
                        let consumed_from_data = end + RDB_EOF_MARK_LEN - carry_len;
                        return Ok(Some(&data[consumed_from_data..]));
                    }
                }
                // 2. Scan `data` directly in-place (zero allocation, zero copy).
                if let Some(end) = find_rdb_eof_mark(data, mark, 0) {
                    if carry_len > 0 {
                        let prev = std::mem::take(&mut self.carry);
                        self.write_rdb_bytes(&prev)?;
                    }
                    self.write_rdb_bytes(&data[..end])?;
                    return Ok(Some(&data[end + RDB_EOF_MARK_LEN..]));
                }
                // 3. No mark yet: flush everything except the last
                // `RDB_EOF_MARK_LEN - 1` bytes kept in `self.carry`.
                let total = carry_len + data.len();
                let keep = total.min(RDB_EOF_MARK_LEN - 1);
                let cut = total - keep;
                if cut <= carry_len {
                    if cut > 0 {
                        let mut head = [0u8; RDB_EOF_MARK_LEN];
                        head[..cut].copy_from_slice(&self.carry[..cut]);
                        self.carry.drain(..cut);
                        self.write_rdb_bytes(&head[..cut])?;
                    }
                    self.carry.extend_from_slice(data);
                } else {
                    if carry_len > 0 {
                        let prev = std::mem::take(&mut self.carry);
                        self.write_rdb_bytes(&prev)?;
                    }
                    let data_cut = cut - carry_len;
                    self.write_rdb_bytes(&data[..data_cut])?;
                    self.carry.extend_from_slice(&data[data_cut..]);
                }
                Ok(None)
            }
        }
    }

    /// The received RDB (mapped from disk or directly from memory), plus
    /// whether its RDB v5+ CRC64 checksum was verified incrementally during
    /// transfer. File-backed spools are unlinked right away: the mapping keeps
    /// them alive until the load is done.
    pub(super) fn finish(mut self) -> std::io::Result<(bytes::Bytes, bool)> {
        let sink = std::mem::replace(&mut self.sink, SpoolSink::Memory(Vec::new()));
        let bytes = match sink {
            SpoolSink::File { path, .. } => {
                let map = crate::aof::MappedFile::open(&path);
                let _ = std::fs::remove_file(&path);
                bytes::Bytes::from_owner(map?)
            }
            #[cfg(target_os = "linux")]
            SpoolSink::Memfd(file) => {
                let map = crate::aof::MappedFile::from_file(&file)?;
                bytes::Bytes::from_owner(map)
            }
            SpoolSink::Memory(buf) => bytes::Bytes::from(buf),
            SpoolSink::Streaming { .. } => bytes::Bytes::new(),
        };
        let mut crc_verified = false;
        if bytes.len() >= 18
            && bytes.starts_with(b"REDIS")
            && crate::redis_rdb::header_version(&bytes).is_ok_and(|v| v >= 5)
            && self.tail_len == 8
        {
            let expected = u64::from_le_bytes(self.tail);
            if expected == 0 || expected == self.crc {
                crc_verified = true;
            }
            // On mismatch, leave `crc_verified = false` so the normal load
            // path reports the exact RDB CRC error (and handles any legacy
            // fallback identically).
        }
        Ok((bytes, crc_verified))
    }
}

impl Drop for RdbSpool {
    fn drop(&mut self) {
        // A failed transfer: nothing left on disk (finish already unlinked
        // a complete one).
        if let SpoolSink::File { path, .. } = &self.sink {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// A replication id as masters send it: 40 alphanumeric characters.
pub(super) fn valid_replid(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Parses a master's PSYNC reply: `+FULLRESYNC <replid> <offset>` or
/// `+CONTINUE [<replid>]`. Returns whether it continues, the replication id
/// and the offset to resume from; offsets are Redis' signed 64-bit values.
pub(super) fn parse_psync_reply(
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
pub(super) fn parse_endoff(line: &[u8]) -> Option<(u64, String, u64)> {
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
pub(super) struct SideReader {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<(Vec<u8>, Option<std::io::Error>)>>,
}

impl Drop for SideReader {
    fn drop(&mut self) {
        if let Some(handle) = self.thread.take() {
            self.stop.store(true, Ordering::Release);
            let _ = handle.join();
        }
    }
}

impl SideReader {
    /// Reads at most about `budget` bytes (no bound if None).
    pub(super) fn start(
        fd: std::os::unix::io::RawFd,
        budget: Option<usize>,
    ) -> std::io::Result<Self> {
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
                    // SAFETY: `fd` stays open until `finish` or `Drop` joins
                    // this thread, and `chunk` is a live buffer of its length.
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
        Ok(SideReader {
            stop,
            thread: Some(thread),
        })
    }

    /// Stops reading; returns what was read and the error that ended the
    /// reading early, if any.
    pub(super) fn finish(mut self) -> (Vec<u8>, Option<std::io::Error>) {
        self.stop.store(true, Ordering::Release);
        match self.thread.take() {
            Some(handle) => handle.join().unwrap_or_else(|_| {
                (
                    Vec::new(),
                    Some(std::io::Error::other("side reader panicked")),
                )
            }),
            None => (Vec::new(), None),
        }
    }
}

/// How much of a dual-channel full sync's RDB the replica reads before it
/// lets the stream reader run (see [`dual_channel_sync`]).
const DUAL_CHANNEL_YIELD_BYTES: usize = 1 << 20;

/// A dual-channel full sync's result (see [`dual_channel_sync`]).
struct DualChannelSync<'a> {
    /// What of that stream arrived while the RDB did.
    buffered: bytes::BytesMut,
    rdb: bytes::Bytes,
    rdb_len: u64,
    rdb_crc_verified: bool,
    replid: String,
    offset: u64,
    async_loading: Option<AsyncLoadingGuard<'a>>,
    receiving: Option<LoadingGuard<'a>>,
}

/// A full sync over two connections, after our master answered our PSYNC
/// with `+DUALCHANNELSYNC` (see [`dual_channel_replication`]): an RDB
/// channel gets the snapshot (`$ENDOFF:` tells where the stream continues),
/// and a new main connection takes the stream from there at once, which we
/// buffer while the RDB arrives, so our master doesn't hold it.
async fn dual_channel_sync<'a>(
    hub: &'a ReplicationHub,
    router: &crate::router::Router,
    host: &str,
    port: u16,
    my_port: u16,
    initial_main: monoio::net::TcpStream,
) -> Result<(monoio::net::TcpStream, DualChannelSync<'a>), String> {
    if DEBUG_REPL_PAUSE_BEFORE_RDB_CHANNEL.swap(false, Ordering::Relaxed) {
        // SAFETY: `SIGSTOP` pauses this process until the test harness sends `SIGCONT`.
        unsafe {
            libc::raise(libc::SIGSTOP);
        }
    }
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
        .map_err(|e| {
            let low = e.to_ascii_lowercase();
            if low.contains("timed out") || low.contains("timeout") {
                crate::log_warning!("Timeout connecting to the MASTER...");
            }
            format!("RDB channel: {e}")
        })?;
    let (offset, replid, rdb_id) = parse_endoff(&line).ok_or_else(|| {
        format!(
            "RDB channel: unexpected reply to PSYNC: {}",
            String::from_utf8_lossy(&line).trim_end()
        )
    })?;
    hub.link_phase.store(LINK_SYNC, Ordering::Relaxed);
    let async_loading =
        async_load_wanted(&hub.replid(), &replid).then(|| AsyncLoadingGuard::new(hub));
    let receiving =
        (async_loading.is_none() && loading_while_receiving()).then(|| LoadingGuard::new(hub));
    crate::log_notice!(
        "MASTER <-> REPLICA sync: RDB channel started the snapshot at {}:{}",
        replid,
        offset
    );
    // Close the initial handshake connection before opening the stream-claiming
    // main connection so `CLIENT LIST TYPE replica` has exactly 2 connections
    // (main + RDB channel) both during `wait_bgsave` and `send_bulk_and_stream`.
    drop(initial_main);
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
        let mut spool = RdbSpool::create_for_sync(&router.db_dir, router.port, header)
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
            .map(|(b, crc_ok)| (b, written, crc_ok))
            .map_err(|e| format!("mapping the temp file: {e}"))
    };
    let (received, stream_res) = read_stream_while(
        &mut main,
        &mut buffered,
        dual_channel_buffer_limit(),
        receive,
    )
    .await;
    let (rdb_bytes, rdb_len, rdb_crc_verified) =
        received.map_err(|e| format!("RDB channel: {e}"))?;
    stream_res.map_err(|e| format!("main channel: {e}"))?;
    Ok((
        main,
        DualChannelSync {
            buffered,
            rdb: rdb_bytes,
            rdb_len,
            rdb_crc_verified,
            replid,
            offset,
            async_loading,
            receiving,
        },
    ))
}

async fn read_crlf_line_from_stream(
    stream: &mut monoio::net::TcpStream,
    buf: &mut bytes::BytesMut,
    read_buf: &mut Vec<u8>,
    cancel_rx: &flume::Receiver<()>,
) -> Option<Vec<u8>> {
    use monoio::io::AsyncReadRent;
    loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            let line = buf.split_to(pos + 2);
            return Some(line.to_vec());
        }
        if is_sync_cancelled(cancel_rx) {
            return None;
        }
        let chunk = std::mem::take(read_buf);
        let (res, chunk) = stream.read(chunk).await;
        *read_buf = chunk;
        match res {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&read_buf[..n]),
        }
    }
}

/// Reads the reply to `REPLCONF capa dragonfly`.
/// Returns `Some((master_replid, sync_id, num_shards))` when the master answers
/// Rudis's `*5` DFLY FLOW greeting, or `None` when the master answers `+OK` / `-ERR`
/// (e.g. Redis or Valkey, triggering automatic fallback to `PSYNC2`).
async fn read_dfly_capa_reply(
    stream: &mut monoio::net::TcpStream,
    buf: &mut bytes::BytesMut,
    read_buf: &mut Vec<u8>,
    cancel_rx: &flume::Receiver<()>,
) -> Option<(String, String, usize)> {
    let first = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    if !first.starts_with(b"*5\r\n") {
        return None;
    }
    // Element 1: $<len>\r\n<replid>\r\n
    let _len1 = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    let replid_line = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    let replid = String::from_utf8_lossy(&replid_line).trim_end().to_string();
    // Element 2: $<len>\r\n<sync_id>\r\n
    let _len2 = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    let sync_line = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    let sync_id = String::from_utf8_lossy(&sync_line).trim_end().to_string();
    // Element 3: :<num_shards>\r\n
    let shards_line = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    let num_shards = String::from_utf8_lossy(&shards_line)
        .trim_end()
        .strip_prefix(':')?
        .parse::<usize>()
        .ok()?;
    // Elements 4 & 5: :<ver>\r\n and :<lineage>\r\n
    let _v = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    let _l = read_crlf_line_from_stream(stream, buf, read_buf, cancel_rx).await?;
    if num_shards == 0 {
        return None;
    }
    Some((replid, sync_id, num_shards))
}

async fn read_exact_bytes_from_stream(
    stream: &mut monoio::net::TcpStream,
    buf: &mut bytes::BytesMut,
    read_buf: &mut Vec<u8>,
    n: usize,
    cancel_rx: &flume::Receiver<()>,
) -> Option<Vec<u8>> {
    use monoio::io::AsyncReadRent;
    while buf.len() < n {
        if is_sync_cancelled(cancel_rx) {
            return None;
        }
        let chunk = std::mem::take(read_buf);
        let (res, chunk) = stream.read(chunk).await;
        *read_buf = chunk;
        match res {
            Ok(0) | Err(_) => return None,
            Ok(got) => buf.extend_from_slice(&read_buf[..got]),
        }
    }
    Some(buf.split_to(n).to_vec())
}

/// Runs one shard's dedicated `DFLY FLOW` TCP connection directly on shard
/// `shard_id`'s own `io_uring` reactor: TCP connect, RDB chunk receive,
/// local staging load, atomic swap, and zero-hop local steady-state streaming.
pub async fn run_shard_dfly_flow(
    db: &std::rc::Rc<std::cell::RefCell<crate::shard::ShardDb>>,
    aof_slot: &crate::aof::AofSlot,
    shard_id: usize,
    job: crate::shard::DflyFlowJob,
) {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
    use monoio::net::TcpStream;

    let crate::shard::DflyFlowJob {
        addr,
        master_replid,
        sync_id,
        auth_cmd,
        aof_dir,
        hub,
        cancel_rx,
        stop_flag,
        loaded,
        commit,
        swapped,
        dropped,
    } = job;

    let Ok(mut s) = TcpStream::connect(&addr).await else {
        let _ = loaded.send(Err(format!("flow {shard_id}: connect failed")));
        return;
    };
    let mut buf = bytes::BytesMut::with_capacity(256 * 1024);
    let mut read_buf = vec![0u8; 256 * 1024];

    if let Some(auth) = auth_cmd {
        if s.write_all(auth).await.0.is_err() {
            let _ = loaded.send(Err(format!("flow {shard_id}: auth write failed")));
            return;
        }
        let Some(line) =
            read_crlf_line_from_stream(&mut s, &mut buf, &mut read_buf, &cancel_rx).await
        else {
            let _ = loaded.send(Err(format!("flow {shard_id}: auth read failed")));
            return;
        };
        if !line.starts_with(b"+OK") {
            let _ = loaded.send(Err(format!("flow {shard_id}: auth rejected")));
            return;
        }
    }

    let sid_s = shard_id.to_string();
    let flow_cmd = resp_array(&[
        b"DFLY",
        b"FLOW",
        master_replid.as_bytes(),
        sync_id.as_bytes(),
        sid_s.as_bytes(),
    ]);
    if s.write_all(flow_cmd).await.0.is_err() {
        let _ = loaded.send(Err(format!("flow {shard_id}: DFLY FLOW write failed")));
        return;
    }
    let Some(ok_line) =
        read_crlf_line_from_stream(&mut s, &mut buf, &mut read_buf, &cancel_rx).await
    else {
        let _ = loaded.send(Err(format!("flow {shard_id}: missing +OK FLOW")));
        return;
    };
    if !ok_line.starts_with(b"+OK FLOW") {
        let _ = loaded.send(Err(format!(
            "flow {shard_id}: unexpected reply {}",
            String::from_utf8_lossy(&ok_line).trim_end()
        )));
        return;
    }
    let Some(len_line) =
        read_crlf_line_from_stream(&mut s, &mut buf, &mut read_buf, &cancel_rx).await
    else {
        let _ = loaded.send(Err(format!("flow {shard_id}: missing bulk len")));
        return;
    };
    let Some(chunk_len) = String::from_utf8_lossy(&len_line)
        .trim_end()
        .strip_prefix('$')
        .and_then(|v| v.parse::<usize>().ok())
    else {
        let _ = loaded.send(Err(format!("flow {shard_id}: invalid bulk len")));
        return;
    };
    let Some(chunk) =
        read_exact_bytes_from_stream(&mut s, &mut buf, &mut read_buf, chunk_len, &cancel_rx).await
    else {
        let _ = loaded.send(Err(format!("flow {shard_id}: truncated RDB chunk")));
        return;
    };
    if read_exact_bytes_from_stream(&mut s, &mut buf, &mut read_buf, 2, &cancel_rx)
        .await
        .is_none()
    {
        let _ = loaded.send(Err(format!("flow {shard_id}: missing chunk CRLF")));
        return;
    }

    let mut target = db.borrow().new_load_target(shard_id);
    let load_res = if chunk.is_empty() {
        Ok(0usize)
    } else {
        crate::redis_rdb::load_chunk(&chunk, &mut target).map_err(|e| e.to_string())
    };
    let nbytes = chunk.len();
    drop(chunk);

    match load_res {
        Ok(keys) => {
            target.rebuild_search_indices();
            crate::allocator::flush_thread_cache();
            let _ = loaded.send(Ok((nbytes, keys as u64)));
        }
        Err(e) => {
            drop(target);
            let _ = loaded.send(Err(e));
            return;
        }
    }

    if !commit.recv_async().await.unwrap_or(false) {
        drop(target);
        let _ = swapped.send(Ok(()));
        return;
    }
    if crate::scripting::script_suspended() {
        crate::scripting::wait_script_done().await;
    }
    let writer = aof_slot.get();
    let aof = aof_dir.as_deref().zip(writer.as_ref());
    let swap_res = db.borrow_mut().adopt_loaded_dataset(target, shard_id, aof);
    crate::allocator::flush_thread_cache();
    let swap_ok = swap_res.is_ok();
    let _ = swapped.send(swap_res);
    if !swap_ok {
        return;
    }

    // Steady-state parallel streaming directly on this shard's own CPU core!
    let mut db_idx: usize = 0;
    let mut flow_offset: u64 = 0;
    let mut last_ack_offset: u64 = 0;
    let mut dummy_out = Vec::with_capacity(64);
    loop {
        if stop_flag.load(Ordering::Relaxed) || is_sync_cancelled(&cancel_rx) {
            break;
        }
        let mut had_cmds = false;
        while !buf.is_empty() {
            if buf[0] == b'\n' || buf[0] == b'\r' {
                let _ = buf.split_to(1);
                continue;
            }
            let before = buf.len();
            match crate::resp::parse_command_trusted(&mut buf) {
                Ok(Some(cmd)) => {
                    let consumed = before - buf.len();
                    flow_offset += consumed as u64;
                    had_cmds = true;
                    match cmd {
                        crate::resp::Command::Ping(_) | crate::resp::Command::Replconf(_) => {}
                        crate::resp::Command::Select(d) => {
                            db_idx = d as usize;
                        }
                        other => {
                            crate::connection::CURRENT_DB.set(db_idx);
                            let mut sdb = db.borrow_mut();
                            sdb.select_db(db_idx);
                            let aof_ref = aof_slot.get();
                            dummy_out.clear();
                            crate::connection::apply_replicated_command(
                                &other,
                                &mut sdb,
                                &mut dummy_out,
                                aof_ref.as_deref(),
                            );
                        }
                    }
                }
                Ok(None) => break,
                Err(_) => {
                    let _ = dropped.try_send(());
                    return;
                }
            }
        }
        if had_cmds {
            hub.last_master_io_secs
                .store(unix_secs(), Ordering::Relaxed);
            if flow_offset > last_ack_offset {
                last_ack_offset = flow_offset;
                let off_s = flow_offset.to_string();
                let ack = resp_array(&[b"REPLCONF", b"ACK", off_s.as_bytes()]);
                let _ = s.write_all(ack).await;
            }
        }

        let rbuf = std::mem::take(&mut read_buf);
        let (res, rbuf) = s.read(rbuf).await;
        read_buf = rbuf;
        match res {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                buf.extend_from_slice(&read_buf[..n]);
                hub.last_master_io_secs
                    .store(unix_secs(), Ordering::Relaxed);
            }
        }
    }
    let _ = dropped.try_send(());
}

/// Runs Rudis-to-Rudis parallel per-shard `DFLY FLOW` full sync + steady-state
/// streaming across `master_shards` concurrent TCP sockets.
/// Returns `true` if terminated due to `cancel_rx` (e.g. `REPLICAOF NO ONE`).
async fn run_parallel_dfly_flows(
    master_host: &str,
    master_port: u16,
    master_replid: String,
    sync_id: String,
    master_shards: usize,
    router: crate::router::Router,
    cancel_rx: flume::Receiver<()>,
    hub: Arc<ReplicationHub>,
) -> bool {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
    use monoio::net::TcpStream;

    crate::log_notice!(
        "DFLY FLOW parallel sync starting against {}:{} ({} parallel shard streams)",
        master_host,
        master_port,
        master_shards
    );
    hub.link_phase.store(LINK_SYNC, Ordering::Relaxed);
    if let ReplicationRole::Slave {
        ref mut sync_in_progress,
        ..
    } = *hub.role.write()
    {
        *sync_in_progress = true;
    }

    let Some(addr) = resolve_master_addr(master_host, master_port) else {
        return false;
    };
    let auth_cmd = master_auth_command(hub.port);

    // Fast path: when master and replica have the same shard count, dispatch
    // each `DFLY FLOW` directly onto its own shard's `io_uring` reactor!
    // Zero shard-0 receive bottleneck, zero cross-core copies, true N-core parallelism.
    if master_shards == router.num_shards {
        let aof_dir = router.aof().as_ref().map(|_| router.db_dir.clone());
        let stop_flag = Arc::new(AtomicBool::new(false));
        let (drop_tx, drop_rx) = flume::bounded::<()>(master_shards + 1);
        let mut jobs = Vec::with_capacity(master_shards);

        for sid in 0..master_shards {
            let (loaded_tx, loaded_rx) = flume::bounded(1);
            let (commit_tx, commit_rx) = flume::bounded(1);
            let (swapped_tx, swapped_rx) = flume::bounded(1);
            let job = crate::shard::DflyFlowJob {
                addr,
                master_replid: master_replid.clone(),
                sync_id: sync_id.clone(),
                auth_cmd: auth_cmd.clone(),
                aof_dir: aof_dir.clone(),
                hub: hub.clone(),
                cancel_rx: cancel_rx.clone(),
                stop_flag: stop_flag.clone(),
                loaded: loaded_tx,
                commit: commit_rx,
                swapped: swapped_tx,
                dropped: drop_tx.clone(),
            };
            if sid == router.shard_id {
                let db = router.local_db.clone();
                let slot = router.aof_slot.clone();
                monoio::spawn(async move {
                    run_shard_dfly_flow(&db, &slot, sid, job).await;
                });
            } else if router.senders[sid]
                .send(crate::shard::ShardMessage::RunDflyFlow(Box::new(job)))
                .is_err()
            {
                stop_flag.store(true, Ordering::Relaxed);
                return is_sync_cancelled(&cancel_rx);
            }
            jobs.push((loaded_rx, commit_tx, swapped_rx));
        }

        let mut total_bytes = 0usize;
        let mut total_keys = 0u64;
        let mut load_err: Option<String> = None;
        for (loaded_rx, _, _) in &jobs {
            match loaded_rx.recv_async().await {
                Ok(Ok((b, k))) => {
                    total_bytes += b;
                    total_keys += k;
                }
                Ok(Err(e)) => {
                    if load_err.is_none() {
                        load_err = Some(e);
                    }
                }
                Err(_) => {
                    if load_err.is_none() {
                        load_err = Some("shard flow dropped during load".to_string());
                    }
                }
            }
        }

        let ok = load_err.is_none();
        if ok {
            // Disconnect any downstream sub-replicas and clear stale backlog
            // before replacing our dataset with the new upstream full sync.
            hub.attach_to_new_master();
        }
        for (_, commit_tx, _) in &jobs {
            let _ = commit_tx.send(ok);
        }
        let mut swap_err: Option<String> = None;
        for (_, _, swapped_rx) in &jobs {
            match swapped_rx.recv_async().await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if swap_err.is_none() {
                        swap_err = Some(e);
                    }
                }
                Err(_) => {
                    if swap_err.is_none() {
                        swap_err = Some("shard flow dropped during commit".to_string());
                    }
                }
            }
        }

        if let Some(e) = load_err.or(swap_err) {
            crate::log_warning!("DFLY FLOW parallel sync failed: {}", e);
            stop_flag.store(true, Ordering::Relaxed);
            return is_sync_cancelled(&cancel_rx);
        }

        hub.finish_full_resync(&master_replid, 0);
        crate::server::set_rdb_last_load_keys_loaded(router.base_port, total_keys);
        hub.last_master_io_secs
            .store(unix_secs(), Ordering::Relaxed);
        if let ReplicationRole::Slave {
            ref mut link_status,
            ref mut sync_in_progress,
            ..
        } = *hub.role.write()
        {
            *link_status = "up".to_string();
            *sync_in_progress = false;
        }
        crate::log_notice!(
            "DFLY FLOW parallel sync complete ({} native shard streams, {} bytes, {} keys)",
            master_shards,
            total_bytes,
            total_keys
        );

        let mut was_cancelled = false;
        loop {
            if is_sync_cancelled(&cancel_rx) {
                was_cancelled = true;
                break;
            }
            if drop_rx.try_recv().is_ok() {
                break;
            }
            monoio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        stop_flag.store(true, Ordering::Relaxed);
        if !was_cancelled
            && let ReplicationRole::Slave {
                ref mut link_status,
                ..
            } = *hub.role.write()
        {
            *link_status = "down".to_string();
        }
        return was_cancelled;
    }

    let Ok(stream_session) = router.begin_stream_rdb_load() else {
        return false;
    };
    let same_shard_count = master_shards == router.num_shards;

    // Phase 1 & 2 (overlapped): Open `master_shards` parallel TCP connections.
    // When `master_shards == router.num_shards`, each flow ships its raw shard
    // RDB chunk directly to local shard `sid` with ZERO concatenation and ZERO
    // re-hashing, overlapping network transfer with parallel shard loading!
    let mut rxs = Vec::with_capacity(master_shards);
    for sid in 0..master_shards {
        let (tx, rx) = flume::bounded(1);
        rxs.push(rx);
        let replid_c = master_replid.clone();
        let sync_c = sync_id.clone();
        let auth_c = auth_cmd.clone();
        let cancel_c = cancel_rx.clone();
        let direct_tx = same_shard_count.then(|| stream_session.chunk_txs[sid].clone());
        monoio::spawn(async move {
            let Ok(mut s) = TcpStream::connect(&addr).await else {
                let _ = tx.send(Err(format!("flow {sid}: connect failed")));
                return;
            };
            let mut buf = bytes::BytesMut::with_capacity(256 * 1024);
            let mut read_buf = vec![0u8; 256 * 1024];
            if let Some(auth) = auth_c {
                if s.write_all(auth).await.0.is_err() {
                    let _ = tx.send(Err(format!("flow {sid}: auth write failed")));
                    return;
                }
                let Some(line) =
                    read_crlf_line_from_stream(&mut s, &mut buf, &mut read_buf, &cancel_c).await
                else {
                    let _ = tx.send(Err(format!("flow {sid}: auth read failed")));
                    return;
                };
                if !line.starts_with(b"+OK") {
                    let _ = tx.send(Err(format!("flow {sid}: auth rejected")));
                    return;
                }
            }
            let sid_s = sid.to_string();
            let flow_cmd = resp_array(&[
                b"DFLY",
                b"FLOW",
                replid_c.as_bytes(),
                sync_c.as_bytes(),
                sid_s.as_bytes(),
            ]);
            if s.write_all(flow_cmd).await.0.is_err() {
                let _ = tx.send(Err(format!("flow {sid}: DFLY FLOW write failed")));
                return;
            }
            let Some(ok_line) =
                read_crlf_line_from_stream(&mut s, &mut buf, &mut read_buf, &cancel_c).await
            else {
                let _ = tx.send(Err(format!("flow {sid}: missing +OK FLOW")));
                return;
            };
            if !ok_line.starts_with(b"+OK FLOW") {
                let _ = tx.send(Err(format!(
                    "flow {sid}: unexpected reply {}",
                    String::from_utf8_lossy(&ok_line).trim_end()
                )));
                return;
            }
            let Some(len_line) =
                read_crlf_line_from_stream(&mut s, &mut buf, &mut read_buf, &cancel_c).await
            else {
                let _ = tx.send(Err(format!("flow {sid}: missing bulk len")));
                return;
            };
            let Some(chunk_len) = String::from_utf8_lossy(&len_line)
                .trim_end()
                .strip_prefix('$')
                .and_then(|v| v.parse::<usize>().ok())
            else {
                let _ = tx.send(Err(format!("flow {sid}: invalid bulk len")));
                return;
            };
            let Some(chunk) =
                read_exact_bytes_from_stream(&mut s, &mut buf, &mut read_buf, chunk_len, &cancel_c)
                    .await
            else {
                let _ = tx.send(Err(format!("flow {sid}: truncated RDB chunk")));
                return;
            };
            // Consume trailing \r\n after bulk string.
            if read_exact_bytes_from_stream(&mut s, &mut buf, &mut read_buf, 2, &cancel_c)
                .await
                .is_none()
            {
                let _ = tx.send(Err(format!("flow {sid}: missing chunk CRLF")));
                return;
            }
            let nbytes = chunk.len();
            let leftover_chunk = if let Some(dtx) = direct_tx {
                if !chunk.is_empty() && dtx.send_async(chunk).await.is_err() {
                    let _ = tx.send(Err(format!("flow {sid}: local shard loader closed")));
                    return;
                }
                Vec::new()
            } else {
                chunk
            };
            let _ = tx.send(Ok((sid, nbytes, leftover_chunk, s, buf, read_buf)));
        });
    }

    let mut flows = Vec::with_capacity(master_shards);
    let mut total_chunk_bytes = 0usize;
    let mut flow_err: Option<String> = None;
    for rx in rxs {
        match rx.recv_async().await {
            Ok(Ok((sid, nbytes, leftover_chunk, s, buf, read_buf))) => {
                total_chunk_bytes += nbytes;
                if !same_shard_count && !leftover_chunk.is_empty() && flow_err.is_none() {
                    let mut demux = crate::redis_rdb::StreamingRdbDemuxer::new(router.num_shards);
                    let mut out_chunks = vec![Vec::new(); router.num_shards];
                    let _ = demux.feed(b"REDIS0011\xFE\x00", &mut out_chunks);
                    if let Err(e) = demux.feed(&leftover_chunk, &mut out_chunks) {
                        flow_err = Some(e.to_string());
                    } else {
                        for (dst_sid, c) in out_chunks.into_iter().enumerate() {
                            if !c.is_empty()
                                && let Err(e) = stream_session.send_chunk(dst_sid, c).await
                            {
                                flow_err = Some(e);
                                break;
                            }
                        }
                    }
                }
                flows.push((sid, s, buf, read_buf));
            }
            Ok(Err(e)) => {
                if flow_err.is_none() {
                    flow_err = Some(e);
                }
            }
            Err(_) => {
                if flow_err.is_none() {
                    flow_err = Some("flow task dropped".to_string());
                }
            }
        }
    }

    if let Some(e) = flow_err {
        crate::log_warning!("DFLY FLOW sync aborted: {}", e);
        let _ = router
            .finish_stream_rdb_load(stream_session, false, &[])
            .await;
        return is_sync_cancelled(&cancel_rx);
    }

    hub.attach_to_new_master();
    if let Err(e) = router
        .finish_stream_rdb_load(stream_session, true, &[])
        .await
    {
        crate::log_warning!("DFLY FLOW RDB load failed: {}", e);
        return is_sync_cancelled(&cancel_rx);
    }

    hub.finish_full_resync(&master_replid, 0);
    hub.last_master_io_secs
        .store(unix_secs(), Ordering::Relaxed);
    if let ReplicationRole::Slave {
        ref mut link_status,
        ref mut sync_in_progress,
        ..
    } = *hub.role.write()
    {
        *link_status = "up".to_string();
        *sync_in_progress = false;
    }
    crate::log_notice!(
        "DFLY FLOW parallel sync complete ({} streams, {} bytes); entering parallel steady-state streaming",
        master_shards,
        total_chunk_bytes
    );

    // Phase 3: Stream live incremental writes concurrently on all `master_shards`
    // TCP sockets until cancelled or any flow drops.
    let (drop_tx, drop_rx) = flume::bounded::<()>(master_shards + 1);
    let stop_flag = Arc::new(AtomicBool::new(false));
    for (_sid, mut stream, mut buf, mut read_buf) in flows {
        let router_c = router.clone();
        let hub_c = hub.clone();
        let stop_c = stop_flag.clone();
        let drop_tx_c = drop_tx.clone();
        monoio::spawn(async move {
            let mut batch: Vec<Vec<crate::resp::Command>> = vec![Vec::new(); router_c.num_shards];
            let mut db_idx: usize = 0;
            let mut flow_offset: u64 = 0;
            let mut last_ack_offset: u64 = 0;
            loop {
                if stop_c.load(Ordering::Relaxed) {
                    break;
                }
                // Parse and apply all complete commands currently in `buf`.
                let mut had_cmds = false;
                while !buf.is_empty() {
                    if buf[0] == b'\n' || buf[0] == b'\r' {
                        let _ = buf.split_to(1);
                        continue;
                    }
                    let before = buf.len();
                    match crate::resp::parse_command_trusted(&mut buf) {
                        Ok(Some(cmd)) => {
                            let consumed = before - buf.len();
                            flow_offset += consumed as u64;
                            had_cmds = true;
                            match &cmd {
                                crate::resp::Command::Ping(_)
                                | crate::resp::Command::Replconf(_) => {}
                                _ => {
                                    let (new_db, ()) = crate::connection::WithCurrentDb {
                                        router: &router_c,
                                        db: db_idx,
                                        fut: router_c
                                            .apply_replica_command_batched(cmd, &mut batch),
                                    }
                                    .await;
                                    db_idx = new_db;
                                }
                            }
                        }
                        Ok(None) => break,
                        Err(_) => {
                            let _ = drop_tx_c.try_send(());
                            return;
                        }
                    }
                }
                if had_cmds {
                    let (new_db, ()) = crate::connection::WithCurrentDb {
                        router: &router_c,
                        db: db_idx,
                        fut: router_c.flush_replica_batch(&mut batch),
                    }
                    .await;
                    db_idx = new_db;
                    hub_c
                        .last_master_io_secs
                        .store(unix_secs(), Ordering::Relaxed);
                    if flow_offset > last_ack_offset {
                        last_ack_offset = flow_offset;
                        let off_s = flow_offset.to_string();
                        let ack = resp_array(&[b"REPLCONF", b"ACK", off_s.as_bytes()]);
                        let _ = stream.write_all(ack).await;
                    }
                }

                let chunk = std::mem::take(&mut read_buf);
                let (res, chunk) = stream.read(chunk).await;
                read_buf = chunk;
                match res {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&read_buf[..n]);
                        hub_c
                            .last_master_io_secs
                            .store(unix_secs(), Ordering::Relaxed);
                    }
                }
            }
            let _ = drop_tx_c.try_send(());
        });
    }

    // Wait for either cancellation (`REPLICAOF NO ONE`) or a flow disconnect.
    let mut was_cancelled = false;
    loop {
        if is_sync_cancelled(&cancel_rx) {
            was_cancelled = true;
            break;
        }
        if drop_rx.try_recv().is_ok() {
            break;
        }
        monoio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    stop_flag.store(true, Ordering::Relaxed);
    if !was_cancelled
        && let ReplicationRole::Slave {
            ref mut link_status,
            ..
        } = *hub.role.write()
    {
        *link_status = "down".to_string();
    }
    was_cancelled
}

pub(super) async fn run_replica_worker(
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
    let mut disable_streaming_once = false;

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

        // 2b. Optional Rudis-to-Rudis parallel per-shard DFLY FLOW negotiation.
        // Probes `REPLCONF capa dragonfly`; if master replies `*5` (Rudis), run N
        // parallel per-shard TCP flows; if master replies `+OK`/`-ERR` (Redis/Valkey),
        // seamlessly fall back to standard single-stream PSYNC2 below.
        if repl_parallel_flows() {
            let probe = resp_array(&[b"REPLCONF", b"capa", b"dragonfly"]);
            if stream.write_all(probe).await.0.is_ok() {
                if let Some((dfly_replid, sync_id, master_shards)) =
                    read_dfly_capa_reply(&mut stream, &mut buf, &mut read_buf, &cancel_rx).await
                {
                    drop(stream);
                    let cancelled = run_parallel_dfly_flows(
                        &master_host,
                        master_port,
                        dfly_replid,
                        sync_id,
                        master_shards,
                        router.clone(),
                        cancel_rx.clone(),
                        hub.clone(),
                    )
                    .await;
                    if cancelled || is_sync_cancelled(&cancel_rx) {
                        break 'reconnect_loop;
                    }
                    monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue 'reconnect_loop;
                } else if log_attempt {
                    crate::log_notice!(
                        "Master does not advertise DFLY FLOW parallel streams; falling back to standard PSYNC2"
                    );
                }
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
        let mut stream = Some(stream);
        if !failing_over && line.starts_with(b"+DUALCHANNELSYNC") {
            crate::log_notice!(
                "Full resync from master over two connections (dual-channel replication)"
            );
            let initial_main = stream.take().unwrap();
            match dual_channel_sync(
                &hub,
                &router,
                &master_host,
                master_port,
                my_port,
                initial_main,
            )
            .await
            {
                Ok((new_main, d)) => {
                    stream = Some(new_main);
                    dual = Some(d);
                }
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
        let mut stream = stream.expect("replication stream present");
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
            let mut async_loading = if dual.is_some() {
                None
            } else {
                async_load_wanted(&hub.replid(), &new_replid).then(|| AsyncLoadingGuard::new(&hub))
            };
            // Our own history stays usable until the new dataset loads
            // (`attach_to_new_master`): a transfer that breaks off leaves
            // it to the next attempt, which may continue it with a master
            // that has it (Redis discards its cached master only before it
            // loads, too).
            // The main connection's stream from the snapshot on is read
            // while the RDB loads (dual-channel), not left to our master.
            let mut dual_stream = false;
            let receiving;
            let (rdb_bytes, rdb_len, rdb_crc_verified) = if let Some(d) = dual.take() {
                async_loading = d.async_loading;
                receiving = d.receiving;
                *hub.sync_conn.lock() = Some(std::os::unix::io::AsRawFd::as_raw_fd(&stream));
                buf = d.buffered;
                dual_stream = true;
                (d.rdb, d.rdb_len, d.rdb_crc_verified)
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

                // 6. Receive the RDB (`rdb_len` bytes, or up to the EOF mark).
                // Fast streaming path: demux raw records by owning shard and
                // load across all shards IN PARALLEL as TCP chunks arrive
                // (overlapping LZF decompression & insert with master RDB generation).
                let try_streaming = !disable_streaming_once
                    && !dual_stream
                    && !matches!(rdb_header, RdbLen::Bytes(0))
                    && crate::connection::key_load_delay_us() == 0;
                if try_streaming && let Ok(stream_session) = router.begin_stream_rdb_load() {
                    let mut spool = RdbSpool::create_streaming(rdb_header, router.num_shards);
                    let mut rdb_read_buf = vec![0u8; 256 * 1024];
                    let mut stream_err: Option<String> = None;
                    let mut fallback_needed = false;

                    let init_done = match spool.feed(&mut buf) {
                        Ok(done) => done,
                        Err(e) => {
                            stream_err = Some(e.to_string());
                            false
                        }
                    };
                    if stream_err.is_none() {
                        if spool.streaming_status()
                            == Some(crate::redis_rdb::StreamDemuxStatus::FallbackRequired)
                        {
                            fallback_needed = true;
                        } else {
                            for (sid, chunk) in spool.take_ready_stream_chunks(16 * 1024) {
                                if let Err(e) = stream_session.send_chunk(sid, chunk).await {
                                    stream_err = Some(e);
                                    break;
                                }
                            }
                        }
                    }

                    if !init_done && stream_err.is_none() && !fallback_needed {
                        loop {
                            let res = read_from_master(&mut stream, &mut rdb_read_buf).await;
                            match res {
                                Ok(0) | Err(_) => {
                                    if is_timeout(&res) {
                                        log_bulk_timeout();
                                    }
                                    stream_err = Some("connection lost".to_string());
                                    break;
                                }
                                Ok(n) => {
                                    hub.last_master_io_secs
                                        .store(unix_secs(), Ordering::Relaxed);
                                    match spool.feed_slice(&rdb_read_buf[..n]) {
                                        Ok(done_tail) => {
                                            if spool.streaming_status()
                                                == Some(
                                                    crate::redis_rdb::StreamDemuxStatus::FallbackRequired,
                                                )
                                            {
                                                fallback_needed = true;
                                                break;
                                            }
                                            let threshold =
                                                if done_tail.is_some() { 1 } else { 16 * 1024 };
                                            for (sid, chunk) in
                                                spool.take_ready_stream_chunks(threshold)
                                            {
                                                if let Err(e) =
                                                    stream_session.send_chunk(sid, chunk).await
                                                {
                                                    stream_err = Some(e);
                                                    break;
                                                }
                                            }
                                            if let Some(tail) = done_tail {
                                                if !tail.is_empty() {
                                                    buf.extend_from_slice(tail);
                                                }
                                                break;
                                            }
                                            if stream_err.is_some() {
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            stream_err = Some(e.to_string());
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    } else if init_done && stream_err.is_none() && !fallback_needed {
                        for (sid, chunk) in spool.take_ready_stream_chunks(1) {
                            if let Err(e) = stream_session.send_chunk(sid, chunk).await {
                                stream_err = Some(e);
                                break;
                            }
                        }
                    }

                    if fallback_needed {
                        let _ = router
                            .finish_stream_rdb_load(stream_session, false, &[])
                            .await;
                        disable_streaming_once = true;
                        if is_sync_cancelled(&cancel_rx) {
                            break 'reconnect_loop;
                        }
                        continue 'reconnect_loop;
                    }

                    let ok_eof = stream_err.is_none()
                        && spool.streaming_status()
                            == Some(crate::redis_rdb::StreamDemuxStatus::Done);
                    if !ok_eof && stream_err.is_none() {
                        stream_err = Some("incomplete RDB stream (missing EOF/CRC64)".to_string());
                    }

                    if let Some(e) = stream_err {
                        let _ = router
                            .finish_stream_rdb_load(stream_session, false, &[])
                            .await;
                        crate::log_warning!(
                            "Failed to stream-load RDB from MASTER {}:{}: {}",
                            master_host,
                            master_port,
                            e
                        );
                        if async_loading.is_some()
                            || REPL_DISKLESS_LOAD.load(Ordering::Relaxed)
                                == REPL_DISKLESS_LOAD_SWAPDB
                        {
                            crate::log_notice!(
                                "MASTER <-> REPLICA sync: Discarding the half-loaded data and keeping the old dataset"
                            );
                        } else {
                            // Non-swapdb failed load leaves the dataset empty (matching Redis).
                            router.flush_for_full_sync().await;
                            hub.forget_master_history();
                        }
                        drop(async_loading);
                        if is_sync_cancelled(&cancel_rx) {
                            break 'reconnect_loop;
                        }
                        monoio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue 'reconnect_loop;
                    }

                    let rdb_len = spool.written as u64;
                    let staged_functions = spool.take_streaming_functions();
                    hub.attach_to_new_master();
                    if async_loading.is_none() {
                        crate::log_notice!("MASTER <-> REPLICA sync: Flushing old data");
                    }
                    crate::log_notice!("MASTER <-> REPLICA sync: Loading DB in memory");
                    match router
                        .finish_stream_rdb_load(stream_session, true, &staged_functions)
                        .await
                    {
                        Ok(_) => {
                            crate::log_notice!(
                                "MASTER <-> REPLICA sync: received {} bytes from master (streaming)",
                                rdb_len
                            );
                            hub.finish_full_resync(&new_replid, initial_offset);
                        }
                        Err(e) => {
                            crate::log_warning!(
                                "Failed to commit streaming RDB from MASTER {}:{}: {}",
                                master_host,
                                master_port,
                                e
                            );
                            if async_loading.is_none() {
                                hub.forget_master_history();
                            }
                            drop(async_loading);
                            if is_sync_cancelled(&cancel_rx) {
                                break 'reconnect_loop;
                            }
                            monoio::time::sleep(std::time::Duration::from_millis(1000)).await;
                            continue 'reconnect_loop;
                        }
                    }
                    // Reset one-shot fallback flag on success.
                    disable_streaming_once = false;
                    // Return sentinel indicating streaming load already completed.
                    (bytes::Bytes::new(), rdb_len, true)
                } else {
                    let mut spool =
                        match RdbSpool::create_for_sync(&router.db_dir, router.port, rdb_header) {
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
                    let mut rdb_read_buf = vec![0u8; 1 << 20];
                    let received = match spool.feed(&mut buf) {
                        Ok(true) => Ok(()),
                        Err(e) => Err(format!("writing the temp file: {e}")),
                        Ok(false) => loop {
                            let res = read_from_master(&mut stream, &mut rdb_read_buf).await;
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
                                    match spool.feed_slice(&rdb_read_buf[..n]) {
                                        Ok(Some(tail)) => {
                                            if !tail.is_empty() {
                                                buf.extend_from_slice(tail);
                                            }
                                            break Ok(());
                                        }
                                        Ok(None) => {}
                                        Err(e) => break Err(format!("writing the temp file: {e}")),
                                    }
                                }
                            }
                        },
                    };
                    let rdb_len = spool.written as u64;
                    let rdb_bytes = received.and_then(|()| {
                        spool
                            .finish()
                            .map_err(|e| format!("mapping the temp file: {e}"))
                    });
                    let (rdb_bytes, rdb_crc_verified) = match rdb_bytes {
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
                    (rdb_bytes, rdb_len, rdb_crc_verified)
                }
            };
            if !rdb_bytes.is_empty() || !rdb_crc_verified {
                crate::log_notice!(
                    "MASTER <-> REPLICA sync: received {} bytes from master to disk",
                    rdb_len
                );

                // 7. Restore RDB into router. A failed load leaves the dataset
                // empty; forget the master's history too, so the next attempt
                // is a full resync rather than a partial one on top of nothing.
                hub.attach_to_new_master();
                let async_loading = async_loading
                    .take()
                    .filter(|_| crate::router::Router::can_load_async(&rdb_bytes));
                if async_loading.is_none() {
                    crate::log_notice!("MASTER <-> REPLICA sync: Flushing old data");
                }
                crate::log_notice!("MASTER <-> REPLICA sync: Loading DB in memory");
                let loaded = {
                    // (Already loading if it was while receiving.)
                    let _loading = receiving
                        .or_else(|| async_loading.is_none().then(|| LoadingGuard::new(&hub)));
                    // A broken main connection shows up in the streaming loop,
                    // which resumes from what was applied.
                    let side = dual_stream
                        .then(|| {
                            let budget =
                                dual_channel_buffer_limit().map(|l| l.saturating_sub(buf.len()));
                            SideReader::start(
                                std::os::unix::io::AsRawFd::as_raw_fd(&stream),
                                budget,
                            )
                            .ok()
                        })
                        .flatten();
                    let loaded = if async_loading.is_some() {
                        router
                            .restore_rdb_bytes_async_verified(rdb_bytes, rdb_crc_verified)
                            .await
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
                            router
                                .restore_rdb_bytes_async_verified(rdb_bytes, rdb_crc_verified)
                                .await
                        } else {
                            router
                                .restore_rdb_bytes_verified(rdb_bytes, rdb_crc_verified)
                                .await
                        }
                    };
                    if let Some(side) = side {
                        let (read, err) = side.finish();
                        buf.extend_from_slice(&read);
                        if let Some(e) = err {
                            crate::log_warning!(
                                "Reading the stream from MASTER while loading: {}",
                                e
                            );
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
            }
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
