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
    let mut dyn_table: VecDeque<(String, String)> = VecDeque::new();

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
            // HEADERS
            0x01 if stream_id > 0 => {
                let mut slice = payload.as_slice();
                let pad_len = if (flags & 0x08) != 0 && !slice.is_empty() {
                    let p = slice[0] as usize;
                    slice = &slice[1..];
                    p
                } else {
                    0
                };
                if (flags & 0x20) != 0 && slice.len() >= 5 {
                    slice = &slice[5..];
                }
                if pad_len > 0 && slice.len() >= pad_len {
                    slice = &slice[..slice.len() - pad_len];
                }
                let headers = decode_hpack_headers(slice, &mut dyn_table);
                if !streams.contains_key(&stream_id) && streams.len() >= MAX_H2_CONCURRENT_STREAMS {
                    let rst = build_h2_frame(0x03, 0x00, stream_id, &7u32.to_be_bytes());
                    if stream.write_all(rst).await.0.is_err() {
                        break;
                    }
                    continue;
                }
                let entry = streams.entry(stream_id).or_insert_with(|| H2Stream {
                    path: String::new(),
                    data: Vec::new(),
                });
                for (k, v) in headers {
                    if k == ":path" {
                        entry.path = v;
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

fn lookup_hpack_name(idx: usize, dyn_table: &VecDeque<(String, String)>) -> Option<String> {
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
    dyn_table: &mut VecDeque<(String, String)>,
) -> Vec<(String, String)> {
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
            dyn_table.push_front((name.clone(), val.clone()));
            if dyn_table.len() > 256 {
                dyn_table.pop_back();
            }
            out.push((name, val));
        } else if (b & 0x20) != 0 {
            // Dynamic Table Size Update
            let Some(sz) = hpack_read_int(buf, &mut pos, 5) else {
                break;
            };
            if sz == 0 {
                dyn_table.clear();
            }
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
    out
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
