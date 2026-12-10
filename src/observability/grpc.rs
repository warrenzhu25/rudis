//! Pure-Rust OTLP gRPC (`:4317`) server over HTTP/2 cleartext (`h2c`).
//!
//! Zero external gRPC/HTTP2 crates: speaks RFC 7540 HTTP/2 framing, RFC 7541 HPACK
//! (including Huffman decoding and dynamic table tracking), and gRPC length-prefixed
//! Protobuf (`application/grpc`) with optional gzip compression.
//!
//! Supported OTLP Collector services:
//! - `/opentelemetry.proto.collector.trace.v1.TraceService/Export`
//! - `/opentelemetry.proto.collector.logs.v1.LogsService/Export`
//! - `/opentelemetry.proto.collector.metrics.v1.MetricsService/Export`

use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Mutex, OnceLock};

const H2_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const MAX_H2_FRAME_SIZE: usize = 1024 * 1024;
const MAX_H2_CONCURRENT_STREAMS: usize = 128;
const MAX_H2_STREAM_DATA: usize = 16 * 1024 * 1024;
const MAX_H2_HEADER_BLOCK_SIZE: usize = 256 * 1024;
const HPACK_DEFAULT_MAX_TABLE_SIZE: usize = 4096;

static OTLP_GRPC_LISTENERS: OnceLock<Mutex<HashMap<u16, TcpListener>>> = OnceLock::new();

fn grpc_listeners() -> &'static Mutex<HashMap<u16, TcpListener>> {
    OTLP_GRPC_LISTENERS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn bind_otlp_grpc_listener(base_port: u16, addr: SocketAddr) -> Result<(), String> {
    let listener =
        TcpListener::bind(addr).map_err(|e| format!("bind OTLP gRPC on {}: {}", addr, e))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("set_nonblocking OTLP gRPC: {}", e))?;
    grpc_listeners().lock().unwrap().insert(base_port, listener);
    Ok(())
}

pub fn take_otlp_grpc_listener(base_port: u16) -> Option<TcpListener> {
    grpc_listeners().lock().unwrap().remove(&base_port)
}

/// Serves OTLP gRPC (`h2c`) connections on shard 0.
pub async fn serve_otlp_grpc(base_port: u16, listener: monoio::net::TcpListener) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            monoio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue;
        };
        monoio::spawn(async move {
            handle_h2_connection(base_port, stream).await;
        });
    }
}

struct H2Stream {
    path: String,
    data: Vec<u8>,
}

/// Buffers a `HEADERS` frame lacking `END_HEADERS` (`0x04`) and appends subsequent
/// `CONTINUATION` (`0x09`) frames for the same stream (RFC 7540 §6.10).
struct H2HeaderAssembler {
    pending_headers_stream: Option<(u32, bool, Vec<u8>)>,
    max_block_size: usize,
}

impl H2HeaderAssembler {
    fn new(max_block_size: usize) -> Self {
        Self {
            pending_headers_stream: None,
            max_block_size,
        }
    }

    fn is_pending(&self) -> bool {
        self.pending_headers_stream.is_some()
    }

    fn on_headers(
        &mut self,
        stream_id: u32,
        flags: u8,
        payload: &[u8],
    ) -> Result<Option<(u32, bool, Vec<u8>)>, &'static str> {
        if self.pending_headers_stream.is_some() {
            return Err("unexpected HEADERS while CONTINUATION is pending");
        }
        let mut slice = payload;
        let pad_len = if (flags & 0x08) != 0 {
            if slice.is_empty() {
                return Err("padded HEADERS frame missing pad length");
            }
            let p = slice[0] as usize;
            slice = &slice[1..];
            p
        } else {
            0
        };
        if (flags & 0x20) != 0 {
            if slice.len() < 5 {
                return Err("priority HEADERS frame truncated");
            }
            slice = &slice[5..];
        }
        if pad_len > slice.len() {
            return Err("HEADERS pad length exceeds payload");
        }
        if pad_len > 0 {
            slice = &slice[..slice.len() - pad_len];
        }
        if slice.len() > self.max_block_size {
            return Err("header block exceeds maximum size");
        }
        let end_stream = (flags & 0x01) != 0;
        let end_headers = (flags & 0x04) != 0;
        if end_headers {
            Ok(Some((stream_id, end_stream, slice.to_vec())))
        } else {
            self.pending_headers_stream = Some((stream_id, end_stream, slice.to_vec()));
            Ok(None)
        }
    }

    fn on_continuation(
        &mut self,
        stream_id: u32,
        flags: u8,
        payload: &[u8],
    ) -> Result<Option<(u32, bool, Vec<u8>)>, &'static str> {
        let Some((expected_sid, _, ref mut buf)) = self.pending_headers_stream else {
            return Err("unexpected CONTINUATION without pending HEADERS");
        };
        if stream_id != expected_sid {
            return Err("CONTINUATION stream_id mismatch");
        }
        if buf.len().saturating_add(payload.len()) > self.max_block_size {
            self.pending_headers_stream = None;
            return Err("reassembled header block exceeds maximum size");
        }
        buf.extend_from_slice(payload);
        if (flags & 0x04) != 0 {
            Ok(self.pending_headers_stream.take())
        } else {
            Ok(None)
        }
    }
}

async fn read_exact_h2(
    stream: &mut monoio::net::TcpStream,
    n: usize,
    buf: &mut Vec<u8>,
) -> Result<(), ()> {
    use monoio::buf::IoBufMut;
    use monoio::io::AsyncReadRent;
    buf.clear();
    let mut chunk = vec![0u8; n.clamp(64, 65_536)];
    while buf.len() < n {
        let need = (n - buf.len()).min(chunk.len());
        let (res, slice) = stream.read(chunk.slice_mut(0..need)).await;
        chunk = slice.into_inner();
        match res {
            Ok(0) | Err(_) => return Err(()),
            Ok(k) => buf.extend_from_slice(&chunk[..k]),
        }
    }
    Ok(())
}

fn build_h2_frame(ftype: u8, flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len();
    let mut out = Vec::with_capacity(9 + len);
    out.push(((len >> 16) & 0xff) as u8);
    out.push(((len >> 8) & 0xff) as u8);
    out.push((len & 0xff) as u8);
    out.push(ftype);
    out.push(flags);
    out.extend_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn encode_hpack_literal_no_index(name: &str, value: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + name.len() + value.len());
    out.push(0x00); // Literal Header Field without Indexing — New Name
    encode_hpack_str(&mut out, name.as_bytes());
    encode_hpack_str(&mut out, value.as_bytes());
    out
}

fn encode_hpack_str(out: &mut Vec<u8>, s: &[u8]) {
    if s.len() < 127 {
        out.push(s.len() as u8);
    } else {
        out.push(0x7f);
        let mut rem = s.len() - 127;
        while rem >= 128 {
            out.push(((rem & 0x7f) | 0x80) as u8);
            rem >>= 7;
        }
        out.push(rem as u8);
    }
    out.extend_from_slice(s);
}

async fn handle_h2_connection(base_port: u16, mut stream: monoio::net::TcpStream) {
    use monoio::io::AsyncWriteRentExt;
    let mut tmp = Vec::with_capacity(256);
    if read_exact_h2(&mut stream, H2_PREFACE.len(), &mut tmp)
        .await
        .is_err()
        || tmp.as_slice() != H2_PREFACE
    {
        return;
    }

    // Send initial server SETTINGS + large connection-level WINDOW_UPDATE (+16 MiB).
    let mut init = build_h2_frame(0x04, 0x00, 0, &[]);
    let wu = (16u32 * 1024 * 1024).to_be_bytes();
    init.extend_from_slice(&build_h2_frame(0x08, 0x00, 0, &wu));
    if stream.write_all(init).await.0.is_err() {
        return;
    }

    let mut hdr_buf = Vec::with_capacity(9);
    let mut payload = Vec::with_capacity(4096);
    let mut streams: HashMap<u32, H2Stream> = HashMap::new();
    let mut dyn_table = HpackDynTable::new();
    let mut header_assembler = H2HeaderAssembler::new(MAX_H2_HEADER_BLOCK_SIZE);

    loop {
        if read_exact_h2(&mut stream, 9, &mut hdr_buf).await.is_err() {
            break;
        }
        let len =
            ((hdr_buf[0] as usize) << 16) | ((hdr_buf[1] as usize) << 8) | (hdr_buf[2] as usize);
        let ftype = hdr_buf[3];
        let flags = hdr_buf[4];
        let stream_id =
            u32::from_be_bytes([hdr_buf[5], hdr_buf[6], hdr_buf[7], hdr_buf[8]]) & 0x7fff_ffff;
        if len > MAX_H2_FRAME_SIZE {
            break;
        }
        if len > 0 && read_exact_h2(&mut stream, len, &mut payload).await.is_err() {
            break;
        }
        if len == 0 {
            payload.clear();
        }

        // RFC 7540 §6.10: while a header block is incomplete, only CONTINUATION frames are legal.
        if header_assembler.is_pending() && ftype != 0x09 {
            let goaway = build_h2_frame(0x07, 0x00, 0, &[0, 0, 0, 0, 0, 0, 0, 0x01]);
            let _ = stream.write_all(goaway).await;
            break;
        }

        match ftype {
            // SETTINGS
            0x04 => {
                if (flags & 0x01) == 0 {
                    let ack = build_h2_frame(0x04, 0x01, 0, &[]);
                    if stream.write_all(ack).await.0.is_err() {
                        break;
                    }
                }
            }
            // PING
            0x06 => {
                if (flags & 0x01) == 0 && payload.len() == 8 {
                    let ack = build_h2_frame(0x06, 0x01, 0, &payload);
                    if stream.write_all(ack).await.0.is_err() {
                        break;
                    }
                }
            }
            // RST_STREAM
            0x03 if stream_id > 0 => {
                streams.remove(&stream_id);
            }
            // GOAWAY
            0x07 => break,
            // HEADERS (0x01) and CONTINUATION (0x09)
            0x01 | 0x09 if stream_id > 0 => {
                let assembled = if ftype == 0x01 {
                    header_assembler.on_headers(stream_id, flags, &payload)
                } else {
                    header_assembler.on_continuation(stream_id, flags, &payload)
                };
                let completed = match assembled {
                    Ok(Some(c)) => c,
                    Ok(None) => continue,
                    Err(_) => {
                        let goaway = build_h2_frame(0x07, 0x00, 0, &[0, 0, 0, 0, 0, 0, 0, 0x01]);
                        let _ = stream.write_all(goaway).await;
                        break;
                    }
                };
                let (sid, end_stream, header_block) = completed;
                let Ok(headers) = decode_hpack_headers(&header_block, &mut dyn_table) else {
                    // RFC 7540 §4.3: COMPRESSION_ERROR (0x09)
                    let goaway = build_h2_frame(0x07, 0x00, 0, &[0, 0, 0, 0, 0, 0, 0, 0x09]);
                    let _ = stream.write_all(goaway).await;
                    break;
                };
                if !streams.contains_key(&sid) && streams.len() >= MAX_H2_CONCURRENT_STREAMS {
                    let rst = build_h2_frame(0x03, 0x00, sid, &7u32.to_be_bytes());
                    if stream.write_all(rst).await.0.is_err() {
                        break;
                    }
                    continue;
                }
                let entry = streams.entry(sid).or_insert_with(|| H2Stream {
                    path: String::new(),
                    data: Vec::new(),
                });
                for (k, v) in headers {
                    if k == ":path" {
                        entry.path = v;
                    }
                }
                if end_stream && let Some(st) = streams.remove(&sid) {
                    let resp = dispatch_grpc_request(base_port, sid, &st.path, &st.data);
                    if stream.write_all(resp).await.0.is_err() {
                        break;
                    }
                }
            }
            0x09 => {
                let goaway = build_h2_frame(0x07, 0x00, 0, &[0, 0, 0, 0, 0, 0, 0, 0x01]);
                let _ = stream.write_all(goaway).await;
                break;
            }
            // DATA
            0x00 if stream_id > 0 => {
                let mut slice = payload.as_slice();
                let pad_len = if (flags & 0x08) != 0 && !slice.is_empty() {
                    let p = slice[0] as usize;
                    slice = &slice[1..];
                    p
                } else {
                    0
                };
                if pad_len > 0 && slice.len() >= pad_len {
                    slice = &slice[..slice.len() - pad_len];
                }
                if let Some(st) = streams.get_mut(&stream_id) {
                    if st.data.len().saturating_add(slice.len()) > MAX_H2_STREAM_DATA {
                        streams.remove(&stream_id);
                        let rst = build_h2_frame(0x03, 0x00, stream_id, &0x0b_u32.to_be_bytes());
                        if stream.write_all(rst).await.0.is_err() {
                            break;
                        }
                        continue;
                    }
                    st.data.extend_from_slice(slice);
                }
                if !payload.is_empty() {
                    let inc = (payload.len() as u32).to_be_bytes();
                    let mut wus = build_h2_frame(0x08, 0x00, 0, &inc);
                    if (flags & 0x01) == 0 {
                        wus.extend_from_slice(&build_h2_frame(0x08, 0x00, stream_id, &inc));
                    }
                    if stream.write_all(wus).await.0.is_err() {
                        break;
                    }
                }
                if (flags & 0x01) != 0
                    && let Some(st) = streams.remove(&stream_id)
                {
                    let resp = dispatch_grpc_request(base_port, stream_id, &st.path, &st.data);
                    if stream.write_all(resp).await.0.is_err() {
                        break;
                    }
                }
            }
            _ => {}
        }
    }
}

fn dispatch_grpc_request(base_port: u16, stream_id: u32, path: &str, data: &[u8]) -> Vec<u8> {
    let mut grpc_status = "0";
    let mut pos = 0usize;
    if data.len() < 5 {
        grpc_status = "3";
    } else {
        while pos + 5 <= data.len() {
            let compressed = data[pos];
            if compressed > 1 {
                grpc_status = "3";
                break;
            }
            let msg_len =
                u32::from_be_bytes([data[pos + 1], data[pos + 2], data[pos + 3], data[pos + 4]])
                    as usize;
            pos += 5;
            let Some(end) = pos.checked_add(msg_len).filter(|&e| e <= data.len()) else {
                grpc_status = "3";
                break;
            };
            let raw_msg = &data[pos..end];
            pos = end;

            let decompressed;
            let msg: &[u8] = if compressed == 1 {
                let mut dec = flate2::read::GzDecoder::new(raw_msg)
                    .take((super::MAX_OBS_DECOMPRESSED + 1) as u64);
                let mut out = Vec::with_capacity(
                    raw_msg
                        .len()
                        .saturating_mul(4)
                        .min(super::MAX_OBS_DECOMPRESSED),
                );
                if dec.read_to_end(&mut out).is_err() {
                    grpc_status = "3";
                    break;
                }
                if out.len() > super::MAX_OBS_DECOMPRESSED {
                    grpc_status = "8";
                    break;
                }
                decompressed = out;
                &decompressed
            } else {
                raw_msg
            };

            let res = if path.contains("TraceService/Export") {
                super::http::ingest_otlp_traces_pb(msg, base_port)
            } else if path.contains("LogsService/Export") {
                super::http::ingest_otlp_logs_pb(msg, base_port)
            } else if path.contains("MetricsService/Export") {
                super::http::ingest_otlp_metrics_pb(msg, base_port)
            } else {
                Err("unimplemented gRPC service".to_string())
            };
            if res.is_err() {
                grpc_status = if path.contains("Service/Export") {
                    "3"
                } else {
                    "12"
                };
                break;
            }
        }
        if grpc_status == "0" && pos < data.len() {
            grpc_status = "3";
        }
    }

    // 1. Response HEADERS (:status: 200, content-type: application/grpc)
    let mut hdr_block = vec![0x88]; // static index 8 = :status: 200
    hdr_block.extend_from_slice(&encode_hpack_literal_no_index(
        "content-type",
        "application/grpc",
    ));
    let mut out = build_h2_frame(0x01, 0x04, stream_id, &hdr_block);

    // 2. Empty gRPC protobuf response DATA frame (5-byte prefix: 0, len=0)
    out.extend_from_slice(&build_h2_frame(0x00, 0x00, stream_id, &[0, 0, 0, 0, 0]));

    // 3. Trailers HEADERS (END_STREAM | END_HEADERS, grpc-status)
    let trailers = encode_hpack_literal_no_index("grpc-status", grpc_status);
    out.extend_from_slice(&build_h2_frame(0x01, 0x05, stream_id, &trailers));
    out
}

// ---------------------------------------------------------------------------
// Minimal RFC 7541 HPACK decoder (static + dynamic table + Huffman decoding)
// ---------------------------------------------------------------------------

fn static_header(idx: usize) -> Option<(&'static str, &'static str)> {
    Some(match idx {
        1 => (":authority", ""),
        2 => (":method", "GET"),
        3 => (":method", "POST"),
        4 => (":path", "/"),
        5 => (":path", "/index.html"),
        6 => (":scheme", "http"),
        7 => (":scheme", "https"),
        8 => (":status", "200"),
        31 => ("content-type", ""),
        _ => return None,
    })
}

fn hpack_read_int(buf: &[u8], pos: &mut usize, prefix_bits: u8) -> Option<usize> {
    if *pos >= buf.len() {
        return None;
    }
    let mask = ((1u16 << prefix_bits) - 1) as u8;
    let mut val = (buf[*pos] & mask) as usize;
    *pos += 1;
    if val < mask as usize {
        return Some(val);
    }
    let mut shift = 0u32;
    loop {
        if *pos >= buf.len() || shift >= 28 {
            return None;
        }
        let b = buf[*pos];
        *pos += 1;
        val += ((b & 0x7f) as usize) << shift;
        if (b & 0x80) == 0 {
            return Some(val);
        }
        shift += 7;
    }
}

fn hpack_read_str(buf: &[u8], pos: &mut usize) -> Option<String> {
    if *pos >= buf.len() {
        return None;
    }
    let huffman = (buf[*pos] & 0x80) != 0;
    let len = hpack_read_int(buf, pos, 7)?;
    if *pos + len > buf.len() {
        return None;
    }
    let raw = &buf[*pos..*pos + len];
    *pos += len;
    if huffman {
        hpack_huffman_decode(raw).map(|b| String::from_utf8_lossy(&b).to_string())
    } else {
        Some(String::from_utf8_lossy(raw).to_string())
    }
}

/// RFC 7541 §4 dynamic table with strict byte-size accounting (`name.len() + value.len() + 32`).
struct HpackDynTable {
    entries: VecDeque<(String, String)>,
    dyn_table_size: usize,
    dyn_table_max_size: usize,
    protocol_max_size: usize,
}

impl HpackDynTable {
    fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            dyn_table_size: 0,
            dyn_table_max_size: HPACK_DEFAULT_MAX_TABLE_SIZE,
            protocol_max_size: HPACK_DEFAULT_MAX_TABLE_SIZE,
        }
    }

    #[inline]
    fn entry_size(name: &str, value: &str) -> usize {
        name.len().saturating_add(value.len()).saturating_add(32)
    }

    fn get(&self, dyn_idx: usize) -> Option<&(String, String)> {
        self.entries.get(dyn_idx)
    }

    fn evict_to_fit(&mut self, target_max: usize) {
        while self.dyn_table_size > target_max {
            if let Some((n, v)) = self.entries.pop_back() {
                self.dyn_table_size = self.dyn_table_size.saturating_sub(Self::entry_size(&n, &v));
            } else {
                self.dyn_table_size = 0;
                break;
            }
        }
    }

    /// Inserts a header into the dynamic table per RFC 7541 §4.4.
    fn insert(&mut self, name: String, value: String) {
        let esize = Self::entry_size(&name, &value);
        if esize > self.dyn_table_max_size {
            self.entries.clear();
            self.dyn_table_size = 0;
            return;
        }
        self.evict_to_fit(self.dyn_table_max_size - esize);
        self.entries.push_front((name, value));
        self.dyn_table_size += esize;
    }

    /// Applies an HPACK Dynamic Table Size Update (`0x20..=0x3F`) per RFC 7541 §6.3.
    fn update_max_size(&mut self, new_max: usize) -> Result<(), &'static str> {
        if new_max > self.protocol_max_size {
            return Err("HPACK dynamic table size update exceeds protocol maximum");
        }
        self.dyn_table_max_size = new_max;
        self.evict_to_fit(new_max);
        Ok(())
    }
}

fn lookup_hpack_name(idx: usize, dyn_table: &HpackDynTable) -> Option<String> {
    if let Some((n, _)) = static_header(idx) {
        return Some(n.to_string());
    }
    if idx > 61 {
        return dyn_table.get(idx - 62).map(|(n, _)| n.clone());
    }
    None
}

fn decode_hpack_headers(
    buf: &[u8],
    dyn_table: &mut HpackDynTable,
) -> Result<Vec<(String, String)>, &'static str> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        let b = buf[pos];
        if (b & 0x80) != 0 {
            // Indexed Header Field
            let Some(idx) = hpack_read_int(buf, &mut pos, 7) else {
                break;
            };
            if let Some((n, v)) = static_header(idx) {
                out.push((n.to_string(), v.to_string()));
            } else if idx > 61
                && let Some((n, v)) = dyn_table.get(idx - 62)
            {
                out.push((n.clone(), v.clone()));
            }
        } else if (b & 0x40) != 0 {
            // Literal Header Field with Incremental Indexing
            let Some(idx) = hpack_read_int(buf, &mut pos, 6) else {
                break;
            };
            let name = if idx == 0 {
                let Some(n) = hpack_read_str(buf, &mut pos) else {
                    break;
                };
                n
            } else {
                lookup_hpack_name(idx, dyn_table).unwrap_or_default()
            };
            let Some(val) = hpack_read_str(buf, &mut pos) else {
                break;
            };
            dyn_table.insert(name.clone(), val.clone());
            out.push((name, val));
        } else if (b & 0x20) != 0 {
            // Dynamic Table Size Update (0x20..=0x3F)
            let Some(new_max) = hpack_read_int(buf, &mut pos, 5) else {
                break;
            };
            dyn_table.update_max_size(new_max)?;
        } else {
            // Literal Header Field without Indexing / Never Indexed
            let Some(idx) = hpack_read_int(buf, &mut pos, 4) else {
                break;
            };
            let name = if idx == 0 {
                let Some(n) = hpack_read_str(buf, &mut pos) else {
                    break;
                };
                n
            } else {
                lookup_hpack_name(idx, dyn_table).unwrap_or_default()
            };
            let Some(val) = hpack_read_str(buf, &mut pos) else {
                break;
            };
            out.push((name, val));
        }
    }
    Ok(out)
}

/// RFC 7541 Appendix B Huffman table for printable ASCII (0x20..=0x7e) — covers
/// every HTTP/2 `:path`, header name, and gRPC metadata value.
const HPACK_HUFFMAN_ASCII: &[(u8, u32, u8)] = &[
    (b' ', 0x14, 6),
    (b'!', 0x3f8, 10),
    (b'"', 0x3f9, 10),
    (b'#', 0xffa, 12),
    (b'$', 0x1ff9, 13),
    (b'%', 0x15, 6),
    (b'&', 0xf8, 8),
    (b'\'', 0x7fa, 11),
    (b'(', 0x3fa, 10),
    (b')', 0x3fb, 10),
    (b'*', 0xf9, 8),
    (b'+', 0x7fb, 11),
    (b',', 0xfa, 8),
    (b'-', 0x16, 6),
    (b'.', 0x17, 6),
    (b'/', 0x18, 6),
    (b'0', 0x0, 5),
    (b'1', 0x1, 5),
    (b'2', 0x2, 5),
    (b'3', 0x19, 6),
    (b'4', 0x1a, 6),
    (b'5', 0x1b, 6),
    (b'6', 0x1c, 6),
    (b'7', 0x1d, 6),
    (b'8', 0x1e, 6),
    (b'9', 0x1f, 6),
    (b':', 0x5c, 7),
    (b';', 0xfb, 8),
    (b'<', 0x7ffc, 15),
    (b'=', 0x20, 6),
    (b'>', 0xffb, 12),
    (b'?', 0x3fc, 10),
    (b'@', 0x1ffa, 13),
    (b'A', 0x21, 6),
    (b'B', 0x5d, 7),
    (b'C', 0x5e, 7),
    (b'D', 0x5f, 7),
    (b'E', 0x60, 7),
    (b'F', 0x61, 7),
    (b'G', 0x62, 7),
    (b'H', 0x63, 7),
    (b'I', 0x64, 7),
    (b'J', 0x65, 7),
    (b'K', 0x66, 7),
    (b'L', 0x67, 7),
    (b'M', 0x68, 7),
    (b'N', 0x69, 7),
    (b'O', 0x6a, 7),
    (b'P', 0x6b, 7),
    (b'Q', 0x6c, 7),
    (b'R', 0x6d, 7),
    (b'S', 0x6e, 7),
    (b'T', 0x6f, 7),
    (b'U', 0x70, 7),
    (b'V', 0x71, 7),
    (b'W', 0x72, 7),
    (b'X', 0xfc, 8),
    (b'Y', 0x73, 7),
    (b'Z', 0xfd, 8),
    (b'[', 0x1ffb, 13),
    (b'\\', 0x7fff0, 19),
    (b']', 0x1ffc, 13),
    (b'^', 0x3ffc, 14),
    (b'_', 0x22, 6),
    (b'`', 0x7ffd, 15),
    (b'a', 0x3, 5),
    (b'b', 0x23, 6),
    (b'c', 0x4, 5),
    (b'd', 0x24, 6),
    (b'e', 0x5, 5),
    (b'f', 0x25, 6),
    (b'g', 0x26, 6),
    (b'h', 0x27, 6),
    (b'i', 0x6, 5),
    (b'j', 0x74, 7),
    (b'k', 0x75, 7),
    (b'l', 0x28, 6),
    (b'm', 0x29, 6),
    (b'n', 0x2a, 6),
    (b'o', 0x7, 5),
    (b'p', 0x2b, 6),
    (b'q', 0x76, 7),
    (b'r', 0x2c, 6),
    (b's', 0x8, 5),
    (b't', 0x9, 5),
    (b'u', 0x2d, 6),
    (b'v', 0x77, 7),
    (b'w', 0x78, 7),
    (b'x', 0x79, 7),
    (b'y', 0x7a, 7),
    (b'z', 0x7b, 7),
    (b'{', 0x7ffe, 15),
    (b'|', 0x7fc, 11),
    (b'}', 0x3ffd, 14),
    (b'~', 0x1ffd, 13),
];

struct HuffNode {
    sym: Option<u8>,
    children: [u16; 2],
}

fn huffman_trie() -> &'static [HuffNode] {
    static TRIE: OnceLock<Vec<HuffNode>> = OnceLock::new();
    TRIE.get_or_init(|| {
        let mut nodes = vec![HuffNode {
            sym: None,
            children: [0, 0],
        }];
        for &(sym, code, bits) in HPACK_HUFFMAN_ASCII {
            let mut cur = 0usize;
            for i in (0..bits).rev() {
                let bit = ((code >> i) & 1) as usize;
                let next = nodes[cur].children[bit] as usize;
                if next == 0 {
                    let id = nodes.len() as u16;
                    nodes.push(HuffNode {
                        sym: None,
                        children: [0, 0],
                    });
                    nodes[cur].children[bit] = id;
                    cur = id as usize;
                } else {
                    cur = next;
                }
            }
            nodes[cur].sym = Some(sym);
        }
        nodes
    })
}

fn hpack_huffman_decode(data: &[u8]) -> Option<Vec<u8>> {
    let trie = huffman_trie();
    let mut out = Vec::with_capacity(data.len() * 2);
    let mut cur = 0usize;
    for &byte in data {
        for i in (0..8).rev() {
            let bit = ((byte >> i) & 1) as usize;
            let next = trie[cur].children[bit] as usize;
            if next == 0 {
                // Remaining 1-bits are EOS padding (valid at end of string).
                return Some(out);
            }
            cur = next;
            if let Some(sym) = trie[cur].sym {
                out.push(sym);
                cur = 0;
            }
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_hpack_int(out: &mut Vec<u8>, first_byte_mask: u8, prefix_bits: u8, val: usize) {
        let max_prefix = (1usize << prefix_bits) - 1;
        if val < max_prefix {
            out.push(first_byte_mask | (val as u8));
        } else {
            out.push(first_byte_mask | (max_prefix as u8));
            let mut rem = val - max_prefix;
            while rem >= 128 {
                out.push(((rem & 0x7f) | 0x80) as u8);
                rem >>= 7;
            }
            out.push(rem as u8);
        }
    }

    fn encode_hpack_literal_incremental(name: &str, value: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(3 + name.len() + value.len());
        out.push(0x40); // Literal Header Field with Incremental Indexing — New Name
        encode_hpack_str(&mut out, name.as_bytes());
        encode_hpack_str(&mut out, value.as_bytes());
        out
    }

    #[test]
    fn test_hpack_rfc7541_byte_size_eviction_and_size_update() {
        let mut tbl = HpackDynTable::new();
        // Each entry: name "k1" (2) + val (1000) + 32 = 1034 bytes.
        // 3 entries = 3102 bytes <= 4096; 4th entry = 4136 > 4096 -> evicts oldest (k1).
        let v = "x".repeat(1000);
        let mut block = Vec::new();
        for i in 1..=4 {
            block.extend_from_slice(&encode_hpack_literal_incremental(&format!("k{}", i), &v));
        }
        let hdrs = decode_hpack_headers(&block, &mut tbl).expect("decode 4 headers");
        assert_eq!(hdrs.len(), 4);
        assert_eq!(tbl.entries.len(), 3);
        assert_eq!(tbl.dyn_table_size, 3 * (2 + 1000 + 32));
        // Most recent is at index 0 (k4), oldest retained is k2; k1 was evicted.
        assert_eq!(tbl.get(0).map(|(k, _)| k.as_str()), Some("k4"));
        assert_eq!(tbl.get(2).map(|(k, _)| k.as_str()), Some("k2"));

        // Dynamic Table Size Update to 2100 bytes: 3102 -> evict k2 -> 2068 <= 2100 (2 entries left).
        let mut shrink = Vec::new();
        encode_hpack_int(&mut shrink, 0x20, 5, 2100);
        decode_hpack_headers(&shrink, &mut tbl).expect("shrink dynamic table");
        assert_eq!(tbl.dyn_table_max_size, 2100);
        assert_eq!(tbl.entries.len(), 2);
        assert_eq!(tbl.dyn_table_size, 2 * 1034);
        assert_eq!(tbl.get(0).map(|(k, _)| k.as_str()), Some("k4"));
        assert_eq!(tbl.get(1).map(|(k, _)| k.as_str()), Some("k3"));

        // Dynamic Table Size Update > 4096 must be rejected per RFC 7541 §6.3.
        let mut too_large = Vec::new();
        encode_hpack_int(&mut too_large, 0x20, 5, 4097);
        assert!(decode_hpack_headers(&too_large, &mut tbl).is_err());
    }

    #[test]
    fn test_hpack_rfc7541_oversized_entry_clears_without_insert() {
        let mut tbl = HpackDynTable::new();
        // Seed table with a small entry first.
        let seed = encode_hpack_literal_incremental("x-seed", "ok");
        decode_hpack_headers(&seed, &mut tbl).expect("seed");
        assert_eq!(tbl.entries.len(), 1);
        assert_eq!(tbl.dyn_table_size, 6 + 2 + 32);

        // Insert an entry larger than 4096 bytes (6 + 4060 + 32 = 4098 > 4096).
        // Per RFC 7541 §4.4, the dynamic table must be cleared and the entry NOT inserted,
        // while the header is still emitted in the decoded header list.
        let big_val = "a".repeat(4060);
        let big = encode_hpack_literal_incremental("x-huge", &big_val);
        let decoded = decode_hpack_headers(&big, &mut tbl).expect("decode oversized header");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].0, "x-huge");
        assert_eq!(decoded[0].1.len(), 4060);
        assert!(tbl.entries.is_empty());
        assert_eq!(tbl.dyn_table_size, 0);
    }

    #[test]
    fn test_h2_headers_and_continuation_reassembly() {
        let mut asm = H2HeaderAssembler::new(MAX_H2_HEADER_BLOCK_SIZE);
        let mut dyn_table = HpackDynTable::new();

        // Build a valid HPACK header block and split it across HEADERS + 2 CONTINUATION frames.
        let mut full_hpack = Vec::new();
        full_hpack.extend_from_slice(&encode_hpack_literal_incremental(
            ":path",
            "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
        ));
        full_hpack.extend_from_slice(&encode_hpack_literal_incremental(
            "content-type",
            "application/grpc",
        ));

        let split1 = full_hpack.len() / 3;
        let split2 = (full_hpack.len() * 2) / 3;

        // Frame 1: HEADERS with END_STREAM (0x01) but NO END_HEADERS (0x04).
        let r1 = asm
            .on_headers(7, 0x01, &full_hpack[..split1])
            .expect("HEADERS fragment");
        assert!(r1.is_none());
        assert!(asm.is_pending());

        // Mismatched stream_id on CONTINUATION must fail.
        assert!(asm.on_continuation(9, 0x04, b"bad").is_err());

        // Frame 2: CONTINUATION without END_HEADERS.
        let r2 = asm
            .on_continuation(7, 0x00, &full_hpack[split1..split2])
            .expect("CONTINUATION 1");
        assert!(r2.is_none());
        assert!(asm.is_pending());

        // Frame 3: CONTINUATION with END_HEADERS (0x04).
        let (sid, end_stream, block) = asm
            .on_continuation(7, 0x04, &full_hpack[split2..])
            .expect("CONTINUATION 2")
            .expect("completed header block");
        assert!(!asm.is_pending());
        assert_eq!(sid, 7);
        assert!(end_stream);

        let headers = decode_hpack_headers(&block, &mut dyn_table).expect("decode reassembled");
        assert_eq!(
            headers,
            vec![
                (
                    ":path".to_string(),
                    "/opentelemetry.proto.collector.trace.v1.TraceService/Export".to_string()
                ),
                ("content-type".to_string(), "application/grpc".to_string()),
            ]
        );

        // Stray CONTINUATION without pending HEADERS must fail.
        assert!(asm.on_continuation(7, 0x04, &[]).is_err());

        // Oversized CONTINUATION exceeding max_block_size must fail.
        let mut small_asm = H2HeaderAssembler::new(16);
        assert!(
            small_asm
                .on_headers(11, 0x00, &[0u8; 10])
                .unwrap()
                .is_none()
        );
        assert!(small_asm.on_continuation(11, 0x04, &[0u8; 10]).is_err());
    }
}
