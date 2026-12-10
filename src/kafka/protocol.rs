//! Kafka binary wire protocol codec and RecordBatch v2 encoder/decoder.
//!
//! Supports the core Kafka client subset needed by `kcat`, `franz-go`,
//! `rdkafka`, `kafka-python`, `aiokafka`, and `kafka-console-*`:
//! - `ApiVersions (18)` v0..=v3
//! - `Metadata (3)` v0..=v9
//! - `Produce (0)` v0..=v9
//! - `Fetch (1)` v4..=v12
//! - `ListOffsets (2)` v1..=v7
//! - `CreateTopics (19)` v0..=v5
//! - `DeleteTopics (20)` v0..=v4

use bytes::Bytes;

// ---------------------------------------------------------------------------
// API keys & error codes
// ---------------------------------------------------------------------------

pub const API_PRODUCE: i16 = 0;
pub const API_FETCH: i16 = 1;
pub const API_LIST_OFFSETS: i16 = 2;
pub const API_METADATA: i16 = 3;
pub const API_OFFSET_COMMIT: i16 = 8;
pub const API_OFFSET_FETCH: i16 = 9;
pub const API_FIND_COORDINATOR: i16 = 10;
pub const API_JOIN_GROUP: i16 = 11;
pub const API_HEARTBEAT: i16 = 12;
pub const API_LEAVE_GROUP: i16 = 13;
pub const API_SYNC_GROUP: i16 = 14;
pub const API_API_VERSIONS: i16 = 18;
pub const API_CREATE_TOPICS: i16 = 19;
pub const API_DELETE_TOPICS: i16 = 20;
pub const API_INIT_PRODUCER_ID: i16 = 22;
pub const API_ADD_PARTITIONS_TO_TXN: i16 = 24;
pub const API_ADD_OFFSETS_TO_TXN: i16 = 25;
pub const API_END_TXN: i16 = 26;
pub const API_TXN_OFFSET_COMMIT: i16 = 28;
pub const API_CONSUMER_GROUP_HEARTBEAT: i16 = 68;

pub const ERR_NONE: i16 = 0;
pub const ERR_OFFSET_OUT_OF_RANGE: i16 = 1;
pub const ERR_CORRUPT_MESSAGE: i16 = 2;
pub const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const ERR_REQUEST_TIMED_OUT: i16 = 7;
pub const ERR_ILLEGAL_GENERATION: i16 = 22;
pub const ERR_UNKNOWN_MEMBER_ID: i16 = 25;
pub const ERR_INVALID_REQUEST: i16 = 42;
pub const ERR_UNSUPPORTED_VERSION: i16 = 35;
pub const ERR_TOPIC_ALREADY_EXISTS: i16 = 36;
pub const ERR_INVALID_PARTITIONS: i16 = 37;
pub const ERR_OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
pub const ERR_INVALID_PRODUCER_EPOCH: i16 = 47;
pub const ERR_INVALID_TXN_STATE: i16 = 48;
pub const ERR_CONCURRENT_TRANSACTIONS: i16 = 51;
pub const ERR_UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;
pub const ERR_FENCED_MEMBER_EPOCH: i16 = 110;

pub const SUPPORTED_APIS: &[(i16, i16, i16)] = &[
    (API_PRODUCE, 0, 9),
    (API_FETCH, 4, 12),
    (API_LIST_OFFSETS, 1, 7),
    (API_METADATA, 0, 9),
    (API_OFFSET_COMMIT, 0, 8),
    (API_OFFSET_FETCH, 0, 7),
    (API_FIND_COORDINATOR, 0, 3),
    (API_JOIN_GROUP, 0, 7),
    (API_HEARTBEAT, 0, 4),
    (API_LEAVE_GROUP, 0, 4),
    (API_SYNC_GROUP, 0, 5),
    (API_API_VERSIONS, 0, 3),
    (API_CREATE_TOPICS, 0, 5),
    (API_DELETE_TOPICS, 0, 4),
    (API_INIT_PRODUCER_ID, 0, 4),
    (API_ADD_PARTITIONS_TO_TXN, 0, 3),
    (API_ADD_OFFSETS_TO_TXN, 0, 3),
    (API_END_TXN, 0, 3),
    (API_TXN_OFFSET_COMMIT, 0, 3),
    (API_CONSUMER_GROUP_HEARTBEAT, 0, 1),
];

/// Returns true if `(api_key, api_version)` uses Kafka flexible encoding
/// (Request Header v2, compact strings/arrays, tagged fields).
pub fn is_flexible(api_key: i16, api_version: i16) -> bool {
    match api_key {
        API_PRODUCE => api_version >= 9,
        API_FETCH => api_version >= 12,
        API_LIST_OFFSETS => api_version >= 6,
        API_METADATA => api_version >= 9,
        API_OFFSET_COMMIT => api_version >= 8,
        API_OFFSET_FETCH => api_version >= 6,
        API_FIND_COORDINATOR => api_version >= 3,
        API_JOIN_GROUP => api_version >= 6,
        API_HEARTBEAT => api_version >= 4,
        API_LEAVE_GROUP => api_version >= 4,
        API_SYNC_GROUP => api_version >= 4,
        API_API_VERSIONS => api_version >= 3,
        API_CREATE_TOPICS => api_version >= 5,
        API_DELETE_TOPICS => api_version >= 4,
        API_INIT_PRODUCER_ID => api_version >= 2,
        API_ADD_PARTITIONS_TO_TXN => api_version >= 3,
        API_ADD_OFFSETS_TO_TXN => api_version >= 3,
        API_END_TXN => api_version >= 3,
        API_TXN_OFFSET_COMMIT => api_version >= 3,
        API_CONSUMER_GROUP_HEARTBEAT => true,
        _ => false,
    }
}

/// `ApiVersions` always uses Response Header v0 (no trailing tagged_fields in
/// the header) even when the body is flexible (v3).
pub fn response_header_is_flexible(api_key: i16, api_version: i16) -> bool {
    api_key != API_API_VERSIONS && is_flexible(api_key, api_version)
}

// ---------------------------------------------------------------------------
// CRC32C (Castagnoli, polynomial 0x82F63B78) for Kafka RecordBatch v2
// ---------------------------------------------------------------------------

const fn make_crc32c_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

static CRC32C_TABLE: [u32; 256] = make_crc32c_table();

pub fn crc32c(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: CPU feature `sse4.2` was just verified at runtime.
            return unsafe { crc32c_sse42(data) };
        }
    }
    crc32c_sw(data)
}

#[inline]
fn crc32c_sw(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc = CRC32C_TABLE[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let mut crc: u64 = !0u32 as u64;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        crc = _mm_crc32_u64(crc, word);
    }
    let mut crc32 = crc as u32;
    for &b in remainder {
        crc32 = _mm_crc32_u8(crc32, b);
    }
    !crc32
}

// ---------------------------------------------------------------------------
// Binary Reader / Writer
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct KafkaReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> KafkaReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn read_bytes_exact(&mut self, n: usize) -> Result<&'a [u8], String> {
        if n > self.remaining() {
            return Err(format!(
                "unexpected EOF: need {} bytes, have {}",
                n,
                self.remaining()
            ));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub fn read_i8(&mut self) -> Result<i8, String> {
        Ok(self.read_bytes_exact(1)?[0] as i8)
    }

    pub fn read_bool(&mut self) -> Result<bool, String> {
        Ok(self.read_bytes_exact(1)?[0] != 0)
    }

    pub fn read_i16(&mut self) -> Result<i16, String> {
        let b = self.read_bytes_exact(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    pub fn read_i32(&mut self) -> Result<i32, String> {
        let b = self.read_bytes_exact(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_u32(&mut self) -> Result<u32, String> {
        let b = self.read_bytes_exact(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn read_i64(&mut self) -> Result<i64, String> {
        let b = self.read_bytes_exact(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    /// Unsigned LEB128 varint (used by Kafka flexible versions).
    pub fn read_uvarint(&mut self) -> Result<u64, String> {
        let mut val = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_bytes_exact(1)?[0];
            val |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(val);
            }
            shift += 7;
            if shift >= 64 {
                return Err("uvarint overflow".to_string());
            }
        }
    }

    /// Signed zigzag varint (used inside Kafka RecordBatch v2).
    pub fn read_varint(&mut self) -> Result<i64, String> {
        let u = self.read_uvarint()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }

    pub fn read_string(&mut self, flexible: bool) -> Result<String, String> {
        if flexible {
            let len_plus_1 = self.read_uvarint()? as usize;
            if len_plus_1 == 0 {
                return Err("unexpected null compact string".to_string());
            }
            let bytes = self.read_bytes_exact(len_plus_1 - 1)?;
            String::from_utf8(bytes.to_vec()).map_err(|e| format!("invalid utf8: {}", e))
        } else {
            let len = self.read_i16()?;
            if len < 0 {
                return Err("unexpected null string".to_string());
            }
            let bytes = self.read_bytes_exact(len as usize)?;
            String::from_utf8(bytes.to_vec()).map_err(|e| format!("invalid utf8: {}", e))
        }
    }

    pub fn read_nullable_string(&mut self, flexible: bool) -> Result<Option<String>, String> {
        if flexible {
            let len_plus_1 = self.read_uvarint()? as usize;
            if len_plus_1 == 0 {
                return Ok(None);
            }
            let bytes = self.read_bytes_exact(len_plus_1 - 1)?;
            let s =
                String::from_utf8(bytes.to_vec()).map_err(|e| format!("invalid utf8: {}", e))?;
            Ok(Some(s))
        } else {
            let len = self.read_i16()?;
            if len < 0 {
                return Ok(None);
            }
            let bytes = self.read_bytes_exact(len as usize)?;
            let s =
                String::from_utf8(bytes.to_vec()).map_err(|e| format!("invalid utf8: {}", e))?;
            Ok(Some(s))
        }
    }

    pub fn read_nullable_bytes(&mut self, flexible: bool) -> Result<Option<&'a [u8]>, String> {
        if flexible {
            let len_plus_1 = self.read_uvarint()? as usize;
            if len_plus_1 == 0 {
                return Ok(None);
            }
            Ok(Some(self.read_bytes_exact(len_plus_1 - 1)?))
        } else {
            let len = self.read_i32()?;
            if len < 0 {
                return Ok(None);
            }
            Ok(Some(self.read_bytes_exact(len as usize)?))
        }
    }

    /// Reads an array length (`None` for null array).
    pub fn read_array_len(&mut self, flexible: bool) -> Result<Option<usize>, String> {
        if flexible {
            let n = self.read_uvarint()?;
            if n == 0 {
                Ok(None)
            } else {
                let len =
                    usize::try_from(n - 1).map_err(|_| "array length overflow".to_string())?;
                if len > self.remaining() {
                    return Err(format!(
                        "array length {} exceeds remaining {} bytes",
                        len,
                        self.remaining()
                    ));
                }
                Ok(Some(len))
            }
        } else {
            let n = self.read_i32()?;
            if n < 0 {
                Ok(None)
            } else {
                let len = n as usize;
                if len > self.remaining() {
                    return Err(format!(
                        "array length {} exceeds remaining {} bytes",
                        len,
                        self.remaining()
                    ));
                }
                Ok(Some(len))
            }
        }
    }

    pub fn skip_tagged_fields(&mut self) -> Result<(), String> {
        let count = self.read_uvarint()?;
        for _ in 0..count {
            let _tag = self.read_uvarint()?;
            let len = self.read_uvarint()? as usize;
            let _ = self.read_bytes_exact(len)?;
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct KafkaWriter {
    pub buf: Vec<u8>,
}

impl KafkaWriter {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    /// Creates a writer with a pre-reserved 4-byte length prefix at `buf[0..4]`
    /// so `finish_framed()` patches the length in-place with zero extra allocation/memcpy.
    pub fn new_framed(cap: usize) -> Self {
        let mut buf = Vec::with_capacity(4 + cap);
        buf.extend_from_slice(&[0u8; 4]);
        Self { buf }
    }

    /// Patches the 4-byte big-endian length prefix in-place and returns the framed buffer.
    pub fn finish_framed(mut self) -> Vec<u8> {
        let payload_len = (self.buf.len() - 4) as i32;
        self.buf[0..4].copy_from_slice(&payload_len.to_be_bytes());
        self.buf
    }

    pub fn write_i8(&mut self, v: i8) {
        self.buf.push(v as u8);
    }

    pub fn write_bool(&mut self, v: bool) {
        self.buf.push(if v { 1 } else { 0 });
    }

    pub fn write_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    pub fn write_uvarint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.buf.push(((v as u8) & 0x7F) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }

    pub fn write_varint(&mut self, v: i64) {
        let zigzag = ((v << 1) ^ (v >> 63)) as u64;
        self.write_uvarint(zigzag);
    }

    pub fn write_string(&mut self, s: &str, flexible: bool) {
        if flexible {
            self.write_uvarint((s.len() + 1) as u64);
        } else {
            self.write_i16(s.len() as i16);
        }
        self.buf.extend_from_slice(s.as_bytes());
    }

    pub fn write_nullable_string(&mut self, s: Option<&str>, flexible: bool) {
        match s {
            Some(s) => self.write_string(s, flexible),
            None => {
                if flexible {
                    self.write_uvarint(0);
                } else {
                    self.write_i16(-1);
                }
            }
        }
    }

    pub fn write_nullable_bytes(&mut self, b: Option<&[u8]>, flexible: bool) {
        match b {
            Some(data) => {
                if flexible {
                    self.write_uvarint((data.len() + 1) as u64);
                } else {
                    self.write_i32(data.len() as i32);
                }
                self.buf.extend_from_slice(data);
            }
            None => {
                if flexible {
                    self.write_uvarint(0);
                } else {
                    self.write_i32(-1);
                }
            }
        }
    }

    pub fn write_array_len(&mut self, len: usize, flexible: bool) {
        if flexible {
            self.write_uvarint((len + 1) as u64);
        } else {
            self.write_i32(len as i32);
        }
    }

    pub fn write_empty_tagged_fields(&mut self, flexible: bool) {
        if flexible {
            self.buf.push(0);
        }
    }

    /// Wraps the current buffer with a 4-byte big-endian length prefix.
    pub fn into_framed(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + self.buf.len());
        out.extend_from_slice(&(self.buf.len() as i32).to_be_bytes());
        out.extend_from_slice(&self.buf);
        out
    }
}

// ---------------------------------------------------------------------------
// Request Header
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RequestHeader {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

impl RequestHeader {
    pub fn decode(r: &mut KafkaReader<'_>) -> Result<Self, String> {
        let api_key = r.read_i16()?;
        let api_version = r.read_i16()?;
        let correlation_id = r.read_i32()?;
        // Even in Request Header v2, client_id uses legacy i16 nullable string!
        let client_id = r.read_nullable_string(false)?;
        if is_flexible(api_key, api_version) {
            r.skip_tagged_fields()?;
        }
        Ok(Self {
            api_key,
            api_version,
            correlation_id,
            client_id,
        })
    }
}

pub fn write_response_header(w: &mut KafkaWriter, api_key: i16, api_version: i16, corr_id: i32) {
    w.write_i32(corr_id);
    if response_header_is_flexible(api_key, api_version) {
        w.write_empty_tagged_fields(true);
    }
}

// ---------------------------------------------------------------------------
// RecordBatch v2
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaRecord {
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
}

/// Decodes one or more concatenated Kafka RecordBatch v2 blobs into records.
/// When `backing` is `Some(frame)`, keys and values are zero-copy `Bytes::slice_ref`
/// slices into `frame` (zero per-record heap allocations!).
pub fn decode_record_batches_zero_copy(
    raw: &[u8],
    backing: Option<&Bytes>,
) -> Result<Vec<KafkaRecord>, i16> {
    let mut r = KafkaReader::new(raw);
    let mut out = Vec::new();
    while r.remaining() > 0 {
        if r.remaining() < 61 {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let base_offset = r.read_i64().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let batch_length = r.read_i32().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        if batch_length < 49 || (batch_length as usize) > r.remaining() {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let batch_slice = r
            .read_bytes_exact(batch_length as usize)
            .map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let mut br = KafkaReader::new(batch_slice);
        let _leader_epoch = br.read_i32().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let magic = br.read_i8().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        if magic != 2 {
            return Err(ERR_INVALID_REQUEST);
        }
        let expected_crc = br.read_u32().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let crc_start = br.pos;
        let actual_crc = crc32c(&batch_slice[crc_start..]);
        if actual_crc != expected_crc {
            return Err(ERR_CORRUPT_MESSAGE);
        }
        let attributes = br.read_i16().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let compression = attributes & 0x07;
        let _last_offset_delta = br.read_i32().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let base_timestamp = br.read_i64().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let _max_timestamp = br.read_i64().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let _producer_id = br.read_i64().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let _producer_epoch = br.read_i16().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let _base_sequence = br.read_i32().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        let records_count = br.read_i32().map_err(|_| ERR_CORRUPT_MESSAGE)?;
        if records_count < 0 {
            return Err(ERR_CORRUPT_MESSAGE);
        }

        let decompressed_buf: Vec<u8>;
        let (records_slice, zero_copy_parent): (&[u8], Option<&Bytes>) = match compression {
            0 => (&batch_slice[br.pos..], backing),
            3 => {
                decompressed_buf = lz4_frame_decompress(&batch_slice[br.pos..])
                    .map_err(|_| ERR_CORRUPT_MESSAGE)?;
                (&decompressed_buf, None)
            }
            _ => return Err(ERR_UNSUPPORTED_COMPRESSION_TYPE),
        };
        let mut rec_stream = KafkaReader::new(records_slice);

        out.reserve((records_count as usize).min(rec_stream.remaining()));
        for _ in 0..records_count {
            let rec_len = rec_stream.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            if rec_len < 0 || (rec_len as usize) > rec_stream.remaining() {
                return Err(ERR_CORRUPT_MESSAGE);
            }
            let rec_slice = rec_stream
                .read_bytes_exact(rec_len as usize)
                .map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let mut rr = KafkaReader::new(rec_slice);
            let _rec_attr = rr.read_i8().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let ts_delta = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let off_delta = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;

            let key_len = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let key = if key_len < 0 {
                None
            } else {
                let kb = rr
                    .read_bytes_exact(key_len as usize)
                    .map_err(|_| ERR_CORRUPT_MESSAGE)?;
                Some(match zero_copy_parent {
                    Some(parent) => parent.slice_ref(kb),
                    None => Bytes::copy_from_slice(kb),
                })
            };

            let val_len = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            let value = if val_len < 0 {
                None
            } else {
                let vb = rr
                    .read_bytes_exact(val_len as usize)
                    .map_err(|_| ERR_CORRUPT_MESSAGE)?;
                Some(match zero_copy_parent {
                    Some(parent) => parent.slice_ref(vb),
                    None => Bytes::copy_from_slice(vb),
                })
            };

            let headers_count = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
            if headers_count > 0 {
                for _ in 0..headers_count {
                    let hk_len = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
                    if hk_len > 0 {
                        let _ = rr
                            .read_bytes_exact(hk_len as usize)
                            .map_err(|_| ERR_CORRUPT_MESSAGE)?;
                    }
                    let hv_len = rr.read_varint().map_err(|_| ERR_CORRUPT_MESSAGE)?;
                    if hv_len > 0 {
                        let _ = rr
                            .read_bytes_exact(hv_len as usize)
                            .map_err(|_| ERR_CORRUPT_MESSAGE)?;
                    }
                }
            }

            let offset = base_offset
                .checked_add(off_delta)
                .ok_or(ERR_CORRUPT_MESSAGE)?;
            let timestamp_ms = base_timestamp
                .checked_add(ts_delta)
                .ok_or(ERR_CORRUPT_MESSAGE)?;
            out.push(KafkaRecord {
                offset,
                timestamp_ms,
                key,
                value,
            });
        }
    }
    Ok(out)
}

/// Decodes one or more concatenated Kafka RecordBatch v2 blobs into records.
pub fn decode_record_batches(raw: &[u8]) -> Result<Vec<KafkaRecord>, i16> {
    decode_record_batches_zero_copy(raw, None)
}

/// Encodes a non-empty slice of records into a valid Kafka RecordBatch v2 blob.
pub fn encode_record_batch(records: &[KafkaRecord]) -> Vec<u8> {
    encode_record_batch_with_options(records, 0, -1, -1, -1)
}

/// Encodes a non-empty slice of records into a valid Kafka RecordBatch v2 blob
/// with explicit `attributes` (e.g. `0x0010` for transactional batches),
/// `producer_id`, `producer_epoch`, and `base_sequence`.
pub fn encode_record_batch_with_options(
    records: &[KafkaRecord],
    attributes: i16,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
) -> Vec<u8> {
    if records.is_empty() {
        return Vec::new();
    }
    let base_offset = records[0].offset;
    let last_offset_delta = (records[records.len() - 1].offset - base_offset) as i32;
    let base_timestamp = records[0].timestamp_ms;
    let max_timestamp = records
        .iter()
        .map(|r| r.timestamp_ms)
        .max()
        .unwrap_or(base_timestamp);

    // Encode CRC-covered body first (from attributes to end).
    let mut body = KafkaWriter::with_capacity(64 + records.len() * 32);
    body.write_i16(attributes);
    body.write_i32(last_offset_delta);
    body.write_i64(base_timestamp);
    body.write_i64(max_timestamp);
    body.write_i64(producer_id);
    body.write_i16(producer_epoch);
    body.write_i32(base_sequence);
    body.write_i32(records.len() as i32);

    let mut rec_buf = KafkaWriter::with_capacity(64);
    for rec in records {
        rec_buf.buf.clear();
        rec_buf.write_i8(0); // attributes
        rec_buf.write_varint(rec.timestamp_ms - base_timestamp);
        rec_buf.write_varint(rec.offset - base_offset);
        match &rec.key {
            Some(k) => {
                rec_buf.write_varint(k.len() as i64);
                rec_buf.buf.extend_from_slice(k);
            }
            None => rec_buf.write_varint(-1),
        }
        match &rec.value {
            Some(v) => {
                rec_buf.write_varint(v.len() as i64);
                rec_buf.buf.extend_from_slice(v);
            }
            None => rec_buf.write_varint(-1),
        }
        rec_buf.write_varint(0); // headers_count = 0

        body.write_varint(rec_buf.buf.len() as i64);
        body.buf.extend_from_slice(&rec_buf.buf);
    }

    let crc = crc32c(&body.buf);
    // batch_length = leader_epoch(4) + magic(1) + crc(4) + body.len()
    let batch_length = (9 + body.buf.len()) as i32;

    let mut batch = KafkaWriter::with_capacity(12 + batch_length as usize);
    batch.write_i64(base_offset);
    batch.write_i32(batch_length);
    batch.write_i32(0); // partition_leader_epoch
    batch.write_i8(2); // magic = 2
    batch.write_u32(crc);
    batch.buf.extend_from_slice(&body.buf);
    batch.buf
}

// ---------------------------------------------------------------------------
// Pure-Rust LZ4 Frame Decompressor / Encoder (Kafka compression = 3)
// ---------------------------------------------------------------------------

const LZ4F_MAGIC: u32 = 0x184D_2204;
/// Hard cap on decompressed LZ4 payload size (64 MiB) to prevent zip-bomb OOM DoS.
const MAX_LZ4_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// Decompresses an LZ4 Frame payload (Kafka RecordBatch v2 `compression = 3`).
pub fn lz4_frame_decompress(src: &[u8]) -> Result<Vec<u8>, String> {
    if src.len() < 7 {
        return Err("truncated lz4 frame".to_string());
    }
    let magic = u32::from_le_bytes(src[0..4].try_into().unwrap());
    if magic != LZ4F_MAGIC {
        return Err(format!("invalid lz4 frame magic: {:#x}", magic));
    }
    let flg = src[4];
    let _bd = src[5];
    let version = (flg >> 6) & 0x03;
    if version != 1 {
        return Err(format!("unsupported lz4 frame version: {}", version));
    }
    let has_block_checksum = (flg & 0x10) != 0;
    let has_content_size = (flg & 0x08) != 0;
    let has_content_checksum = (flg & 0x04) != 0;
    let has_dict_id = (flg & 0x01) != 0;

    let mut pos = 6usize;
    if has_content_size {
        pos += 8;
    }
    if has_dict_id {
        pos += 4;
    }
    pos += 1; // header checksum byte
    if pos > src.len() {
        return Err("truncated lz4 frame header".to_string());
    }

    let mut out = Vec::new();
    while pos + 4 <= src.len() {
        let block_hdr = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap());
        pos += 4;
        if block_hdr == 0 {
            if has_content_checksum {
                pos = pos.saturating_add(4);
            }
            let _ = pos;
            return Ok(out);
        }
        let uncompressed = (block_hdr & 0x8000_0000) != 0;
        let block_len = (block_hdr & 0x7FFF_FFFF) as usize;
        let block_end = pos
            .checked_add(block_len)
            .ok_or_else(|| "lz4 block length overflow".to_string())?;
        if block_end > src.len() {
            return Err("truncated lz4 block".to_string());
        }
        let block = &src[pos..block_end];
        pos = block_end;
        if has_block_checksum {
            pos = pos
                .checked_add(4)
                .ok_or_else(|| "truncated lz4 block checksum".to_string())?;
            if pos > src.len() {
                return Err("truncated lz4 block checksum".to_string());
            }
        }
        if uncompressed {
            if out
                .len()
                .checked_add(block.len())
                .is_none_or(|n| n > MAX_LZ4_DECOMPRESSED_BYTES)
            {
                return Err("lz4 decompressed size exceeds limit".to_string());
            }
            out.extend_from_slice(block);
        } else {
            lz4_block_decompress_into(block, &mut out)?;
        }
    }
    Ok(out)
}

fn lz4_block_decompress_into(src: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let mut i = 0usize;
    while i < src.len() {
        let token = src[i];
        i += 1;
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if i >= src.len() {
                    return Err("truncated lz4 literal length".to_string());
                }
                let b = src[i] as usize;
                i += 1;
                lit_len = lit_len
                    .checked_add(b)
                    .ok_or_else(|| "lz4 literal length overflow".to_string())?;
                if b != 255 {
                    break;
                }
            }
        }
        let lit_end = i
            .checked_add(lit_len)
            .ok_or_else(|| "lz4 literal length overflow".to_string())?;
        if lit_end > src.len() {
            return Err("truncated lz4 literals".to_string());
        }
        if out
            .len()
            .checked_add(lit_len)
            .is_none_or(|n| n > MAX_LZ4_DECOMPRESSED_BYTES)
        {
            return Err("lz4 decompressed size exceeds limit".to_string());
        }
        out.extend_from_slice(&src[i..lit_end]);
        i = lit_end;
        if i >= src.len() {
            break;
        }
        if i.checked_add(2).is_none_or(|end| end > src.len()) {
            return Err("truncated lz4 match offset".to_string());
        }
        let offset = u16::from_le_bytes([src[i], src[i + 1]]) as usize;
        i += 2;
        if offset == 0 || offset > out.len() {
            return Err("invalid lz4 match offset".to_string());
        }
        let mut match_len = ((token & 0x0F) as usize) + 4;
        if (token & 0x0F) == 15 {
            loop {
                if i >= src.len() {
                    return Err("truncated lz4 match length".to_string());
                }
                let b = src[i] as usize;
                i += 1;
                match_len = match_len
                    .checked_add(b)
                    .ok_or_else(|| "lz4 match length overflow".to_string())?;
                if b != 255 {
                    break;
                }
            }
        }
        if out
            .len()
            .checked_add(match_len)
            .is_none_or(|n| n > MAX_LZ4_DECOMPRESSED_BYTES)
        {
            return Err("lz4 decompressed size exceeds limit".to_string());
        }
        let start = out.len() - offset;
        for k in 0..match_len {
            let b = out[start + k];
            out.push(b);
        }
    }
    Ok(())
}

/// Wraps raw bytes in a valid LZ4 Frame (using an uncompressed or LZ4-encoded block).
pub fn lz4_frame_wrap_uncompressed(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 15);
    out.extend_from_slice(&LZ4F_MAGIC.to_le_bytes());
    out.push(0x60); // FLG: version=01, block_indep=1
    out.push(0x40); // BD: max block size 64 KB
    out.push(0x82); // HC: xxhash32([0x60, 0x40], 0) >> 8 & 0xFF
    let block_hdr = (data.len() as u32) | 0x8000_0000;
    out.extend_from_slice(&block_hdr.to_le_bytes());
    out.extend_from_slice(data);
    out.extend_from_slice(&0u32.to_le_bytes()); // EndMark
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crc32c_standard_vector() {
        // RFC 3720 / Castagnoli check value for "123456789" is 0xE3069283.
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn test_varint_zigzag_roundtrip() {
        for v in [
            0i64,
            1,
            -1,
            2,
            -2,
            127,
            -128,
            16384,
            -16385,
            i64::MAX / 2,
            i64::MIN / 2,
        ] {
            let mut w = KafkaWriter::default();
            w.write_varint(v);
            let mut r = KafkaReader::new(&w.buf);
            assert_eq!(r.read_varint().unwrap(), v);
            assert_eq!(r.remaining(), 0);
        }
    }

    #[test]
    fn test_record_batch_v2_roundtrip() {
        let records = vec![
            KafkaRecord {
                offset: 10,
                timestamp_ms: 1_700_000_000_000,
                key: Some(Bytes::from_static(b"k1")),
                value: Some(Bytes::from_static(b"hello")),
            },
            KafkaRecord {
                offset: 11,
                timestamp_ms: 1_700_000_000_050,
                key: None,
                value: Some(Bytes::from_static(b"world")),
            },
        ];
        let encoded = encode_record_batch(&records);
        let decoded = decode_record_batches(&encoded).unwrap();
        assert_eq!(decoded, records);
    }

    #[test]
    fn test_record_batch_v2_lz4_compressed_roundtrip() {
        // Test LZ4 block decompression with a real back-reference match ("abcdeabcde").
        // Token 0x51 => 5 literals ("abcde"), match_len = 1 + 4 = 5 at offset 5.
        let mut lz4_frame = Vec::new();
        lz4_frame.extend_from_slice(&LZ4F_MAGIC.to_le_bytes());
        lz4_frame.extend_from_slice(&[0x60, 0x40, 0x82]);
        let compressed_block = [0x51u8, b'a', b'b', b'c', b'd', b'e', 0x05, 0x00];
        lz4_frame.extend_from_slice(&(compressed_block.len() as u32).to_le_bytes());
        lz4_frame.extend_from_slice(&compressed_block);
        lz4_frame.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(lz4_frame_decompress(&lz4_frame).unwrap(), b"abcdeabcde");

        // Test full Kafka RecordBatch v2 with compression=3 (LZ4 Frame).
        let records = vec![KafkaRecord {
            offset: 7,
            timestamp_ms: 1_700_000_000_123,
            key: Some(Bytes::from_static(b"lz4-k")),
            value: Some(Bytes::from_static(b"lz4-compressed-value")),
        }];
        let uncompressed_batch = encode_record_batch(&records);
        // Extract raw records section (after 61-byte RecordBatch v2 header).
        let raw_records = &uncompressed_batch[61..];
        let wrapped = lz4_frame_wrap_uncompressed(raw_records);

        let mut body = KafkaWriter::with_capacity(64 + wrapped.len());
        body.write_i16(3); // attributes: compression = 3 (LZ4)
        body.write_i32(0); // last_offset_delta
        body.write_i64(1_700_000_000_123);
        body.write_i64(1_700_000_000_123);
        body.write_i64(-1);
        body.write_i16(-1);
        body.write_i32(-1);
        body.write_i32(1); // records_count
        body.buf.extend_from_slice(&wrapped);

        let crc = crc32c(&body.buf);
        let mut batch = KafkaWriter::with_capacity(21 + body.buf.len());
        batch.write_i64(7);
        batch.write_i32((9 + body.buf.len()) as i32);
        batch.write_i32(0);
        batch.write_i8(2);
        batch.write_u32(crc);
        batch.buf.extend_from_slice(&body.buf);

        let decoded = decode_record_batches(&batch.buf).unwrap();
        assert_eq!(decoded, records);
    }
}
