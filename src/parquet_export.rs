//! Pure-Rust, spec-compliant Apache Parquet v1 reader & writer (Uncompressed & GZIP).
//!
//! Produces standard `.parquet` files readable by DuckDB (`read_parquet(...)`),
//! ClickHouse, PyArrow, and Apache Spark:
//! - 4-byte `PAR1` header magic
//! - `UNCOMPRESSED` or `GZIP` `PLAIN` DataPage v1 (`PageHeader` + `DataPageHeader` in Thrift Compact Protocol)
//! - Thrift Compact Protocol `FileMetaData` footer (`version = 1`, `REQUIRED` leaf columns,
//!   `ColumnChunk` + `ColumnMetaData` with exact offsets/sizes, `created_by = "rudis"`)
//! - 4-byte little-endian `footer_len` + trailing `PAR1` magic.

use std::collections::BTreeMap;
use std::io::{Read, Write};

use crate::observability::{LogRecord, SpanRecord};

const PARQUET_MAGIC: &[u8; 4] = b"PAR1";

// Parquet physical `Type` enum values (parquet.thrift)
const PARQUET_TYPE_BOOLEAN: i32 = 0;
const PARQUET_TYPE_INT32: i32 = 1;
const PARQUET_TYPE_INT64: i32 = 2;
const PARQUET_TYPE_FLOAT: i32 = 4;
const PARQUET_TYPE_DOUBLE: i32 = 5;
const PARQUET_TYPE_BYTE_ARRAY: i32 = 6;

// Parquet `ConvertedType` enum values
const CONVERTED_TYPE_UTF8: i32 = 0;

// Parquet `FieldRepetitionType` enum values
const REPETITION_REQUIRED: i32 = 0;

// Parquet `Encoding` enum values
const ENCODING_PLAIN: i32 = 0;
const ENCODING_RLE: i32 = 3;

// Parquet `CompressionCodec` enum values (Apache Parquet Thrift spec)
const CODEC_UNCOMPRESSED: i32 = 0;
const CODEC_GZIP: i32 = 2;

/// Apache Parquet `CompressionCodec` enum values per `parquet.thrift`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum CompressionCodec {
    Uncompressed = CODEC_UNCOMPRESSED,
    Gzip = CODEC_GZIP,
}

// Parquet `PageType` enum values
const PAGE_TYPE_DATA_PAGE: i32 = 0;

// Thrift Compact Protocol type IDs
const CT_STOP: u8 = 0;
const CT_I32: u8 = 5;
const CT_I64: u8 = 6;
const CT_BINARY: u8 = 8;
const CT_LIST: u8 = 9;
const CT_STRUCT: u8 = 12;

/// Typed column payload for the Parquet v1 writer.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnData {
    Int64(Vec<i64>),
    Double(Vec<f64>),
    Utf8(Vec<String>),
}

impl ColumnData {
    pub fn len(&self) -> usize {
        match self {
            ColumnData::Int64(v) => v.len(),
            ColumnData::Double(v) => v.len(),
            ColumnData::Utf8(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn physical_type(&self) -> i32 {
        match self {
            ColumnData::Int64(_) => PARQUET_TYPE_INT64,
            ColumnData::Double(_) => PARQUET_TYPE_DOUBLE,
            ColumnData::Utf8(_) => PARQUET_TYPE_BYTE_ARRAY,
        }
    }

    fn converted_type(&self) -> Option<i32> {
        match self {
            ColumnData::Utf8(_) => Some(CONVERTED_TYPE_UTF8),
            ColumnData::Int64(_) | ColumnData::Double(_) => None,
        }
    }

    /// Encodes all values using Parquet `PLAIN` encoding (no def/rep levels for `REQUIRED` columns).
    fn encode_plain(&self) -> Vec<u8> {
        match self {
            ColumnData::Int64(vals) => {
                let mut buf = Vec::with_capacity(vals.len() * 8);
                for &v in vals {
                    buf.extend_from_slice(&v.to_le_bytes());
                }
                buf
            }
            ColumnData::Double(vals) => {
                let mut buf = Vec::with_capacity(vals.len() * 8);
                for &v in vals {
                    buf.extend_from_slice(&v.to_le_bytes());
                }
                buf
            }
            ColumnData::Utf8(vals) => {
                let total_bytes: usize = vals.iter().map(|s| 4 + s.len()).sum();
                let mut buf = Vec::with_capacity(total_bytes);
                for s in vals {
                    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
                buf
            }
        }
    }
}

/// Named column for [`write_parquet`].
#[derive(Debug, Clone, PartialEq)]
pub struct ParquetColumn {
    pub name: String,
    pub data: ColumnData,
}

impl ParquetColumn {
    pub fn int64(name: impl Into<String>, values: Vec<i64>) -> Self {
        Self {
            name: name.into(),
            data: ColumnData::Int64(values),
        }
    }

    pub fn double(name: impl Into<String>, values: Vec<f64>) -> Self {
        Self {
            name: name.into(),
            data: ColumnData::Double(values),
        }
    }

    pub fn utf8(name: impl Into<String>, values: Vec<String>) -> Self {
        Self {
            name: name.into(),
            data: ColumnData::Utf8(values),
        }
    }
}

// ---------------------------------------------------------------------------
// Minimal Thrift Compact Protocol Writer
// ---------------------------------------------------------------------------

struct CompactWriter {
    buf: Vec<u8>,
}

impl CompactWriter {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(256),
        }
    }

    fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    fn write_varint_u64(&mut self, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            self.buf.push(b);
            if v == 0 {
                break;
            }
        }
    }

    fn write_varint_u32(&mut self, v: u32) {
        self.write_varint_u64(v as u64);
    }

    fn write_zigzag_i32(&mut self, v: i32) {
        let zz = ((v << 1) ^ (v >> 31)) as u32;
        self.write_varint_u32(zz);
    }

    fn write_zigzag_i64(&mut self, v: i64) {
        let zz = ((v << 1) ^ (v >> 63)) as u64;
        self.write_varint_u64(zz);
    }

    fn write_field_header(&mut self, last_field_id: &mut i16, field_id: i16, compact_type: u8) {
        let delta = field_id - *last_field_id;
        if delta > 0 && delta <= 15 {
            self.buf.push(((delta as u8) << 4) | (compact_type & 0x0f));
        } else {
            self.buf.push(compact_type & 0x0f);
            self.write_zigzag_i32(field_id as i32);
        }
        *last_field_id = field_id;
    }

    fn write_stop(&mut self) {
        self.buf.push(CT_STOP);
    }

    fn write_i32_field(&mut self, last: &mut i16, field_id: i16, v: i32) {
        self.write_field_header(last, field_id, CT_I32);
        self.write_zigzag_i32(v);
    }

    fn write_i64_field(&mut self, last: &mut i16, field_id: i16, v: i64) {
        self.write_field_header(last, field_id, CT_I64);
        self.write_zigzag_i64(v);
    }

    fn write_str(&mut self, s: &str) {
        self.write_varint_u32(s.len() as u32);
        self.buf.extend_from_slice(s.as_bytes());
    }

    fn write_str_field(&mut self, last: &mut i16, field_id: i16, s: &str) {
        self.write_field_header(last, field_id, CT_BINARY);
        self.write_str(s);
    }

    fn write_list_header(&mut self, elem_type: u8, len: usize) {
        if len < 15 {
            self.buf.push(((len as u8) << 4) | (elem_type & 0x0f));
        } else {
            self.buf.push(0xf0 | (elem_type & 0x0f));
            self.write_varint_u32(len as u32);
        }
    }

    fn write_list_field_header(
        &mut self,
        last: &mut i16,
        field_id: i16,
        elem_type: u8,
        len: usize,
    ) {
        self.write_field_header(last, field_id, CT_LIST);
        self.write_list_header(elem_type, len);
    }

    fn write_struct_field<F>(&mut self, last: &mut i16, field_id: i16, f: F)
    where
        F: FnOnce(&mut CompactWriter),
    {
        self.write_field_header(last, field_id, CT_STRUCT);
        f(self);
    }
}

// ---------------------------------------------------------------------------
// Parquet Struct Encoders
// ---------------------------------------------------------------------------

struct WrittenChunk {
    col_name: String,
    physical_type: i32,
    codec: i32,
    num_values: i64,
    data_page_offset: i64,
    total_uncompressed_size: i64,
    total_compressed_size: i64,
}

fn encode_data_page_header(
    uncompressed_size: i32,
    compressed_size: i32,
    num_values: i32,
) -> Vec<u8> {
    let mut w = CompactWriter::new();
    let mut last = 0i16;
    // PageHeader
    w.write_i32_field(&mut last, 1, PAGE_TYPE_DATA_PAGE);
    w.write_i32_field(&mut last, 2, uncompressed_size);
    w.write_i32_field(&mut last, 3, compressed_size);
    w.write_struct_field(&mut last, 5, |sw| {
        // DataPageHeader
        let mut dlast = 0i16;
        sw.write_i32_field(&mut dlast, 1, num_values);
        sw.write_i32_field(&mut dlast, 2, ENCODING_PLAIN);
        sw.write_i32_field(&mut dlast, 3, ENCODING_RLE);
        sw.write_i32_field(&mut dlast, 4, ENCODING_RLE);
        sw.write_stop();
    });
    w.write_stop();
    w.into_bytes()
}

fn write_schema_root(w: &mut CompactWriter, num_children: i32) {
    let mut last = 0i16;
    w.write_str_field(&mut last, 4, "schema");
    w.write_i32_field(&mut last, 5, num_children);
    w.write_stop();
}

fn write_schema_leaf(w: &mut CompactWriter, col: &ParquetColumn) {
    let mut last = 0i16;
    w.write_i32_field(&mut last, 1, col.data.physical_type());
    w.write_i32_field(&mut last, 3, REPETITION_REQUIRED);
    w.write_str_field(&mut last, 4, &col.name);
    if let Some(ct) = col.data.converted_type() {
        w.write_i32_field(&mut last, 6, ct);
        if ct == CONVERTED_TYPE_UTF8 {
            // LogicalType { 1: StringType {} }
            w.write_struct_field(&mut last, 10, |lw| {
                let mut llast = 0i16;
                lw.write_struct_field(&mut llast, 1, |stw| {
                    stw.write_stop();
                });
                lw.write_stop();
            });
        }
    }
    w.write_stop();
}

fn write_column_chunk(w: &mut CompactWriter, chunk: &WrittenChunk) {
    let mut last = 0i16;
    // ColumnChunk.file_offset (field 2)
    w.write_i64_field(&mut last, 2, chunk.data_page_offset);
    // ColumnChunk.meta_data (field 3)
    w.write_struct_field(&mut last, 3, |mw| {
        let mut mlast = 0i16;
        // 1: type
        mw.write_i32_field(&mut mlast, 1, chunk.physical_type);
        // 2: encodings = [PLAIN]
        mw.write_list_field_header(&mut mlast, 2, CT_I32, 1);
        mw.write_zigzag_i32(ENCODING_PLAIN);
        // 3: path_in_schema = [col_name]
        mw.write_list_field_header(&mut mlast, 3, CT_BINARY, 1);
        mw.write_str(&chunk.col_name);
        // 4: codec
        mw.write_i32_field(&mut mlast, 4, chunk.codec);
        // 5: num_values
        mw.write_i64_field(&mut mlast, 5, chunk.num_values);
        // 6: total_uncompressed_size
        mw.write_i64_field(&mut mlast, 6, chunk.total_uncompressed_size);
        // 7: total_compressed_size
        mw.write_i64_field(&mut mlast, 7, chunk.total_compressed_size);
        // 9: data_page_offset
        mw.write_i64_field(&mut mlast, 9, chunk.data_page_offset);
        mw.write_stop();
    });
    w.write_stop();
}

fn encode_file_metadata(
    columns: &[ParquetColumn],
    num_rows: i64,
    chunks: &[WrittenChunk],
) -> Vec<u8> {
    let mut w = CompactWriter::new();
    let mut last = 0i16;

    // 1: version = 1
    w.write_i32_field(&mut last, 1, 1);

    // 2: schema = [root, leaf_0, leaf_1, ...]
    w.write_list_field_header(&mut last, 2, CT_STRUCT, 1 + columns.len());
    write_schema_root(&mut w, columns.len() as i32);
    for col in columns {
        write_schema_leaf(&mut w, col);
    }

    // 3: num_rows
    w.write_i64_field(&mut last, 3, num_rows);

    // 4: row_groups (empty when num_rows == 0)
    if num_rows == 0 || chunks.is_empty() {
        w.write_list_field_header(&mut last, 4, CT_STRUCT, 0);
    } else {
        w.write_list_field_header(&mut last, 4, CT_STRUCT, 1);
        let mut rglast = 0i16;
        // 1: columns
        w.write_list_field_header(&mut rglast, 1, CT_STRUCT, chunks.len());
        for c in chunks {
            write_column_chunk(&mut w, c);
        }
        // 2: total_byte_size (uncompressed)
        let total_byte_size: i64 = chunks.iter().map(|c| c.total_uncompressed_size).sum();
        w.write_i64_field(&mut rglast, 2, total_byte_size);
        // 3: num_rows
        w.write_i64_field(&mut rglast, 3, num_rows);
        // 5: file_offset
        if let Some(first) = chunks.first() {
            w.write_i64_field(&mut rglast, 5, first.data_page_offset);
        }
        // 6: total_compressed_size
        let total_compressed_size: i64 = chunks.iter().map(|c| c.total_compressed_size).sum();
        w.write_i64_field(&mut rglast, 6, total_compressed_size);
        w.write_stop();
    }

    // 6: created_by
    w.write_str_field(&mut last, 6, "rudis");

    w.write_stop();
    w.into_bytes()
}

/// Writes a columnar table into an uncompressed Apache Parquet v1 `.parquet` byte buffer.
///
/// All columns must have the same number of rows. Empty row sets produce a valid
/// Parquet file with `num_rows = 0`, full schema, and empty `row_groups`.
pub fn write_parquet(columns: &[ParquetColumn]) -> Vec<u8> {
    write_parquet_with_codec(columns, CompressionCodec::Uncompressed)
}

/// Writes a columnar table into an Apache Parquet v1 `.parquet` byte buffer using the
/// specified [`CompressionCodec`] (`Uncompressed` or `Gzip`).
pub fn write_parquet_with_codec(columns: &[ParquetColumn], codec: CompressionCodec) -> Vec<u8> {
    let num_rows = columns.first().map(|c| c.data.len()).unwrap_or(0);
    debug_assert!(
        columns.iter().all(|c| c.data.len() == num_rows),
        "all Parquet columns must have equal row count"
    );

    let mut out = Vec::with_capacity(256 + num_rows * columns.len() * 16);
    out.extend_from_slice(PARQUET_MAGIC);

    let mut chunks = Vec::new();
    if num_rows > 0 && !columns.is_empty() {
        chunks.reserve(columns.len());
        for col in columns {
            let data_page_offset = out.len() as i64;
            let raw_payload = col.data.encode_plain();
            let uncompressed_page_size = raw_payload.len();
            let page_payload = match codec {
                CompressionCodec::Uncompressed => raw_payload,
                CompressionCodec::Gzip => {
                    let mut enc = flate2::write::GzEncoder::new(
                        Vec::with_capacity(uncompressed_page_size / 2),
                        flate2::Compression::default(),
                    );
                    enc.write_all(&raw_payload)
                        .expect("gzip write to Vec cannot fail");
                    enc.finish().expect("gzip finish to Vec cannot fail")
                }
            };
            let compressed_page_size = page_payload.len();
            let page_header = encode_data_page_header(
                uncompressed_page_size as i32,
                compressed_page_size as i32,
                num_rows as i32,
            );
            let header_len = page_header.len() as i64;
            out.extend_from_slice(&page_header);
            out.extend_from_slice(&page_payload);
            let total_uncompressed_size = header_len + uncompressed_page_size as i64;
            let total_compressed_size = header_len + compressed_page_size as i64;
            chunks.push(WrittenChunk {
                col_name: col.name.clone(),
                physical_type: col.data.physical_type(),
                codec: codec as i32,
                num_values: num_rows as i64,
                data_page_offset,
                total_uncompressed_size,
                total_compressed_size,
            });
        }
    }

    let footer = encode_file_metadata(columns, num_rows as i64, &chunks);
    out.extend_from_slice(&footer);
    out.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    out.extend_from_slice(PARQUET_MAGIC);
    out
}

// ---------------------------------------------------------------------------
// High-Level Exporters for Rudis Observability & Kafka
// ---------------------------------------------------------------------------

/// Exports Rudis Observability [`SpanRecord`]s to Apache Parquet v1 bytes.
///
/// Columns: `trace_id`, `span_id`, `parent_span_id`, `service`, `operation`,
/// `start_ns`, `end_ns`, `duration_ms`, `status`, `attrs_json`.
pub fn export_spans_to_parquet(spans: &[SpanRecord]) -> Vec<u8> {
    export_spans_to_parquet_with_codec(spans, CompressionCodec::Uncompressed)
}

/// Exports Rudis Observability [`SpanRecord`]s to GZIP-compressed Apache Parquet v1 bytes.
pub fn export_spans_to_parquet_gzip(spans: &[SpanRecord]) -> Vec<u8> {
    export_spans_to_parquet_with_codec(spans, CompressionCodec::Gzip)
}

/// Exports Rudis Observability [`SpanRecord`]s to Apache Parquet v1 bytes with the given codec.
pub fn export_spans_to_parquet_with_codec(
    spans: &[SpanRecord],
    codec: CompressionCodec,
) -> Vec<u8> {
    let n = spans.len();
    let mut trace_id = Vec::with_capacity(n);
    let mut span_id = Vec::with_capacity(n);
    let mut parent_span_id = Vec::with_capacity(n);
    let mut service = Vec::with_capacity(n);
    let mut operation = Vec::with_capacity(n);
    let mut start_ns = Vec::with_capacity(n);
    let mut end_ns = Vec::with_capacity(n);
    let mut duration_ms = Vec::with_capacity(n);
    let mut status = Vec::with_capacity(n);
    let mut attrs_json = Vec::with_capacity(n);

    for s in spans {
        trace_id.push(s.trace_id.clone());
        span_id.push(s.span_id.clone());
        parent_span_id.push(s.parent_span_id.clone());
        service.push(s.service.clone());
        operation.push(s.operation.clone());
        start_ns.push(s.start_ns as i64);
        end_ns.push(s.end_ns as i64);
        duration_ms.push((s.duration_ns() as f64) / 1_000_000.0);
        status.push(s.status.clone());
        attrs_json.push(serde_json::to_string(&s.attrs).unwrap_or_else(|_| "{}".to_string()));
    }

    let cols = [
        ParquetColumn::utf8("trace_id", trace_id),
        ParquetColumn::utf8("span_id", span_id),
        ParquetColumn::utf8("parent_span_id", parent_span_id),
        ParquetColumn::utf8("service", service),
        ParquetColumn::utf8("operation", operation),
        ParquetColumn::int64("start_ns", start_ns),
        ParquetColumn::int64("end_ns", end_ns),
        ParquetColumn::double("duration_ms", duration_ms),
        ParquetColumn::utf8("status", status),
        ParquetColumn::utf8("attrs_json", attrs_json),
    ];
    write_parquet_with_codec(&cols, codec)
}

/// Exports Rudis Observability [`LogRecord`]s to uncompressed Apache Parquet v1 bytes.
///
/// Columns: `ts_ns`, `service`, `severity`, `trace_id`, `span_id`, `body`, `attrs_json`.
pub fn export_logs_to_parquet(logs: &[LogRecord]) -> Vec<u8> {
    export_logs_to_parquet_with_codec(logs, CompressionCodec::Uncompressed)
}

/// Exports Rudis Observability [`LogRecord`]s to GZIP-compressed Apache Parquet v1 bytes.
pub fn export_logs_to_parquet_gzip(logs: &[LogRecord]) -> Vec<u8> {
    export_logs_to_parquet_with_codec(logs, CompressionCodec::Gzip)
}

/// Exports Rudis Observability [`LogRecord`]s to Apache Parquet v1 bytes with the given codec.
pub fn export_logs_to_parquet_with_codec(logs: &[LogRecord], codec: CompressionCodec) -> Vec<u8> {
    let n = logs.len();
    let mut ts_ns = Vec::with_capacity(n);
    let mut service = Vec::with_capacity(n);
    let mut severity = Vec::with_capacity(n);
    let mut trace_id = Vec::with_capacity(n);
    let mut span_id = Vec::with_capacity(n);
    let mut body = Vec::with_capacity(n);
    let mut attrs_json = Vec::with_capacity(n);

    for l in logs {
        ts_ns.push(l.ts_ns as i64);
        service.push(l.service.clone());
        severity.push(l.severity.clone());
        trace_id.push(l.trace_id.clone());
        span_id.push(l.span_id.clone());
        body.push(l.body.clone());
        attrs_json.push(serde_json::to_string(&l.attrs).unwrap_or_else(|_| "{}".to_string()));
    }

    let cols = [
        ParquetColumn::int64("ts_ns", ts_ns),
        ParquetColumn::utf8("service", service),
        ParquetColumn::utf8("severity", severity),
        ParquetColumn::utf8("trace_id", trace_id),
        ParquetColumn::utf8("span_id", span_id),
        ParquetColumn::utf8("body", body),
        ParquetColumn::utf8("attrs_json", attrs_json),
    ];
    write_parquet_with_codec(&cols, codec)
}

/// Cold-tier Time-Series sample row stored in Apache Parquet v1 segments.
#[derive(Debug, Clone, PartialEq)]
pub struct TsColdSample {
    pub series_key: String,
    pub ts_ms: i64,
    pub value: f64,
}

/// Exports Time-Series [`TsColdSample`]s to GZIP-compressed Apache Parquet v1 bytes.
///
/// Columns: `series_key` (`UTF8`), `ts_ms` (`INT64`), `value` (`DOUBLE`).
pub fn write_ts_samples_to_parquet_gzip(samples: &[TsColdSample]) -> Vec<u8> {
    write_ts_samples_to_parquet_with_codec(samples, CompressionCodec::Gzip)
}

/// Exports Time-Series [`TsColdSample`]s to Apache Parquet v1 bytes with the given codec.
pub fn write_ts_samples_to_parquet_with_codec(
    samples: &[TsColdSample],
    codec: CompressionCodec,
) -> Vec<u8> {
    let n = samples.len();
    let mut series_keys = Vec::with_capacity(n);
    let mut ts_ms = Vec::with_capacity(n);
    let mut values = Vec::with_capacity(n);

    for s in samples {
        series_keys.push(s.series_key.clone());
        ts_ms.push(s.ts_ms);
        values.push(s.value);
    }

    let cols = [
        ParquetColumn::utf8("series_key", series_keys),
        ParquetColumn::int64("ts_ms", ts_ms),
        ParquetColumn::double("value", values),
    ];
    write_parquet_with_codec(&cols, codec)
}

/// Exports Kafka partition records `(offset, timestamp_ms, key, value)` to Apache Parquet v1 bytes.
///
/// Columns: `topic`, `partition`, `offset`, `timestamp_ms`, `key`, `value`.
pub fn export_kafka_records_to_parquet(
    topic: &str,
    partition: i32,
    records: &[(i64, i64, Vec<u8>, Vec<u8>)],
) -> Vec<u8> {
    export_kafka_records_to_parquet_with_codec(
        topic,
        partition,
        records,
        CompressionCodec::Uncompressed,
    )
}

/// Exports Kafka partition records to Apache Parquet v1 bytes with the given codec.
pub fn export_kafka_records_to_parquet_with_codec(
    topic: &str,
    partition: i32,
    records: &[(i64, i64, Vec<u8>, Vec<u8>)],
    codec: CompressionCodec,
) -> Vec<u8> {
    let n = records.len();
    let mut topics = Vec::with_capacity(n);
    let mut partitions = Vec::with_capacity(n);
    let mut offsets = Vec::with_capacity(n);
    let mut timestamps_ms = Vec::with_capacity(n);
    let mut keys = Vec::with_capacity(n);
    let mut values = Vec::with_capacity(n);

    for (offset, ts_ms, k, v) in records {
        topics.push(topic.to_string());
        partitions.push(partition as i64);
        offsets.push(*offset);
        timestamps_ms.push(*ts_ms);
        keys.push(String::from_utf8_lossy(k).into_owned());
        values.push(String::from_utf8_lossy(v).into_owned());
    }

    let cols = [
        ParquetColumn::utf8("topic", topics),
        ParquetColumn::int64("partition", partitions),
        ParquetColumn::int64("offset", offsets),
        ParquetColumn::int64("timestamp_ms", timestamps_ms),
        ParquetColumn::utf8("key", keys),
        ParquetColumn::utf8("value", values),
    ];
    write_parquet_with_codec(&cols, codec)
}

// ---------------------------------------------------------------------------
// Pure-Rust Thrift Compact Protocol Reader & Parquet v1 Log Reader
// ---------------------------------------------------------------------------

struct CompactReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> CompactReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8, String> {
        if self.pos >= self.buf.len() {
            return Err("unexpected EOF".to_string());
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn read_varint_u64(&mut self) -> Result<u64, String> {
        let (mut out, mut shift) = (0u64, 0u32);
        loop {
            let b = self.read_u8()?;
            out |= ((b & 0x7f) as u64) << shift;
            if (b & 0x80) == 0 {
                return Ok(out);
            }
            shift += 7;
            if shift >= 64 {
                return Err("varint overflow".to_string());
            }
        }
    }

    fn read_zigzag_i32(&mut self) -> Result<i32, String> {
        let u = self.read_varint_u64()? as u32;
        Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
    }

    fn read_zigzag_i64(&mut self) -> Result<i64, String> {
        let u = self.read_varint_u64()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }

    fn read_str(&mut self) -> Result<String, String> {
        let len = self.read_varint_u64()? as usize;
        if self.pos.saturating_add(len) > self.buf.len() {
            return Err("truncated string".to_string());
        }
        let s = std::str::from_utf8(&self.buf[self.pos..self.pos + len])
            .map_err(|e| format!("invalid utf8: {}", e))?
            .to_string();
        self.pos += len;
        Ok(s)
    }

    fn read_field_header(&mut self, last_field_id: &mut i16) -> Result<Option<(i16, u8)>, String> {
        let b = self.read_u8()?;
        if b == CT_STOP {
            return Ok(None);
        }
        let delta = (b >> 4) as i16;
        let ty = b & 0x0f;
        let fid = if delta == 0 {
            self.read_zigzag_i32()? as i16
        } else {
            *last_field_id + delta
        };
        *last_field_id = fid;
        Ok(Some((fid, ty)))
    }

    fn read_list_header(&mut self) -> Result<(u8, usize), String> {
        let b = self.read_u8()?;
        let elem_ty = b & 0x0f;
        let hi = (b >> 4) as usize;
        let len = if hi < 15 {
            hi
        } else {
            self.read_varint_u64()? as usize
        };
        Ok((elem_ty, len))
    }

    fn skip_value(&mut self, ty: u8) -> Result<(), String> {
        match ty {
            1 | 2 => Ok(()), // bool in field header
            3 => {
                let _ = self.read_u8()?;
                Ok(())
            }
            4 | 5 => {
                let _ = self.read_zigzag_i32()?;
                Ok(())
            }
            6 => {
                let _ = self.read_zigzag_i64()?;
                Ok(())
            }
            7 => {
                if self.pos + 8 > self.buf.len() {
                    return Err("truncated double".to_string());
                }
                self.pos += 8;
                Ok(())
            }
            8 => {
                let len = self.read_varint_u64()? as usize;
                if self.pos.saturating_add(len) > self.buf.len() {
                    return Err("truncated binary".to_string());
                }
                self.pos += len;
                Ok(())
            }
            9 | 10 => {
                let (et, len) = self.read_list_header()?;
                for _ in 0..len {
                    self.skip_value(et)?;
                }
                Ok(())
            }
            12 => {
                let mut last = 0i16;
                while let Some((_, fty)) = self.read_field_header(&mut last)? {
                    self.skip_value(fty)?;
                }
                Ok(())
            }
            other => Err(format!("unsupported compact type {}", other)),
        }
    }
}

#[derive(Debug)]
#[allow(dead_code)]
struct ParsedSchemaElem {
    name: String,
    physical_type: Option<i32>,
    repetition_type: Option<i32>,
    num_children: Option<i32>,
    converted_type: Option<i32>,
}

#[derive(Debug)]
#[allow(dead_code)]
struct ParsedColumnMeta {
    physical_type: i32,
    encodings: Vec<i32>,
    path_in_schema: Vec<String>,
    codec: i32,
    num_values: i64,
    total_uncompressed_size: i64,
    total_compressed_size: i64,
    data_page_offset: i64,
}

#[derive(Debug)]
#[allow(dead_code)]
struct ParsedRowGroup {
    columns: Vec<ParsedColumnMeta>,
    total_byte_size: i64,
    num_rows: i64,
}

#[derive(Debug)]
#[allow(dead_code)]
struct ParsedFileMeta {
    version: i32,
    schema: Vec<ParsedSchemaElem>,
    num_rows: i64,
    row_groups: Vec<ParsedRowGroup>,
    created_by: Option<String>,
}

#[derive(Debug)]
#[allow(dead_code)]
struct ParsedPageHeader {
    page_type: i32,
    uncompressed_page_size: i32,
    compressed_page_size: i32,
    num_values: i32,
    encoding: i32,
    def_level_encoding: i32,
    rep_level_encoding: i32,
}

fn parse_parquet_footer(data: &[u8]) -> Result<ParsedFileMeta, String> {
    if data.len() < 12 {
        return Err("parquet file too small".to_string());
    }
    if &data[0..4] != PARQUET_MAGIC {
        return Err("missing leading PAR1 magic".to_string());
    }
    if &data[data.len() - 4..] != PARQUET_MAGIC {
        return Err("missing trailing PAR1 magic".to_string());
    }
    let footer_len =
        u32::from_le_bytes(data[data.len() - 8..data.len() - 4].try_into().unwrap()) as usize;
    if footer_len.saturating_add(12) > data.len() {
        return Err("footer_len out of bounds".to_string());
    }
    let footer = &data[data.len() - 8 - footer_len..data.len() - 8];
    let mut r = CompactReader::new(footer);
    let mut last = 0i16;
    let mut version = 0i32;
    let mut schema = Vec::new();
    let mut num_rows = 0i64;
    let mut row_groups = Vec::new();
    let mut created_by = None;

    while let Some((fid, fty)) = r.read_field_header(&mut last)? {
        match (fid, fty) {
            (1, CT_I32) => version = r.read_zigzag_i32()?,
            (2, CT_LIST) => {
                let (et, len) = r.read_list_header()?;
                if et != CT_STRUCT {
                    return Err(format!("expected schema list of structs, got {}", et));
                }
                for _ in 0..len {
                    let mut slast = 0i16;
                    let mut elem = ParsedSchemaElem {
                        name: String::new(),
                        physical_type: None,
                        repetition_type: None,
                        num_children: None,
                        converted_type: None,
                    };
                    while let Some((sfid, sfty)) = r.read_field_header(&mut slast)? {
                        match (sfid, sfty) {
                            (1, CT_I32) => elem.physical_type = Some(r.read_zigzag_i32()?),
                            (3, CT_I32) => elem.repetition_type = Some(r.read_zigzag_i32()?),
                            (4, CT_BINARY) => elem.name = r.read_str()?,
                            (5, CT_I32) => elem.num_children = Some(r.read_zigzag_i32()?),
                            (6, CT_I32) => elem.converted_type = Some(r.read_zigzag_i32()?),
                            (_, t) => r.skip_value(t)?,
                        }
                    }
                    schema.push(elem);
                }
            }
            (3, CT_I64) => num_rows = r.read_zigzag_i64()?,
            (4, CT_LIST) => {
                let (et, len) = r.read_list_header()?;
                if et != CT_STRUCT {
                    return Err(format!("expected row_groups list of structs, got {}", et));
                }
                for _ in 0..len {
                    let mut rglast = 0i16;
                    let mut cols = Vec::new();
                    let mut total_byte_size = 0i64;
                    let mut rg_num_rows = 0i64;
                    while let Some((rgfid, rgfty)) = r.read_field_header(&mut rglast)? {
                        match (rgfid, rgfty) {
                            (1, CT_LIST) => {
                                let (cet, clen) = r.read_list_header()?;
                                if cet != CT_STRUCT {
                                    return Err(format!(
                                        "expected columns list of structs, got {}",
                                        cet
                                    ));
                                }
                                for _ in 0..clen {
                                    let mut cclast = 0i16;
                                    let mut meta_opt = None;
                                    while let Some((ccfid, ccfty)) =
                                        r.read_field_header(&mut cclast)?
                                    {
                                        if (ccfid, ccfty) == (3, CT_STRUCT) {
                                            let mut mlast = 0i16;
                                            let mut cm = ParsedColumnMeta {
                                                physical_type: -1,
                                                encodings: Vec::new(),
                                                path_in_schema: Vec::new(),
                                                codec: -1,
                                                num_values: 0,
                                                total_uncompressed_size: 0,
                                                total_compressed_size: 0,
                                                data_page_offset: 0,
                                            };
                                            while let Some((mfid, mfty)) =
                                                r.read_field_header(&mut mlast)?
                                            {
                                                match (mfid, mfty) {
                                                    (1, CT_I32) => {
                                                        cm.physical_type = r.read_zigzag_i32()?
                                                    }
                                                    (2, CT_LIST) => {
                                                        let (eet, elen) = r.read_list_header()?;
                                                        if eet != CT_I32 {
                                                            return Err(format!(
                                                                "expected encodings list of i32, got {}",
                                                                eet
                                                            ));
                                                        }
                                                        for _ in 0..elen {
                                                            cm.encodings.push(r.read_zigzag_i32()?);
                                                        }
                                                    }
                                                    (3, CT_LIST) => {
                                                        let (pet, plen) = r.read_list_header()?;
                                                        if pet != CT_BINARY {
                                                            return Err(format!(
                                                                "expected path_in_schema list of binary, got {}",
                                                                pet
                                                            ));
                                                        }
                                                        for _ in 0..plen {
                                                            cm.path_in_schema.push(r.read_str()?);
                                                        }
                                                    }
                                                    (4, CT_I32) => {
                                                        cm.codec = r.read_zigzag_i32()?
                                                    }
                                                    (5, CT_I64) => {
                                                        cm.num_values = r.read_zigzag_i64()?
                                                    }
                                                    (6, CT_I64) => {
                                                        cm.total_uncompressed_size =
                                                            r.read_zigzag_i64()?
                                                    }
                                                    (7, CT_I64) => {
                                                        cm.total_compressed_size =
                                                            r.read_zigzag_i64()?
                                                    }
                                                    (9, CT_I64) => {
                                                        cm.data_page_offset = r.read_zigzag_i64()?
                                                    }
                                                    (_, t) => r.skip_value(t)?,
                                                }
                                            }
                                            meta_opt = Some(cm);
                                        } else {
                                            r.skip_value(ccfty)?;
                                        }
                                    }
                                    cols.push(meta_opt.ok_or_else(|| {
                                        "ColumnChunk missing meta_data".to_string()
                                    })?);
                                }
                            }
                            (2, CT_I64) => total_byte_size = r.read_zigzag_i64()?,
                            (3, CT_I64) => rg_num_rows = r.read_zigzag_i64()?,
                            (_, t) => r.skip_value(t)?,
                        }
                    }
                    row_groups.push(ParsedRowGroup {
                        columns: cols,
                        total_byte_size,
                        num_rows: rg_num_rows,
                    });
                }
            }
            (6, CT_BINARY) => created_by = Some(r.read_str()?),
            (_, t) => r.skip_value(t)?,
        }
    }
    if r.pos != footer.len() {
        return Err("footer had trailing unparsed bytes".to_string());
    }
    Ok(ParsedFileMeta {
        version,
        schema,
        num_rows,
        row_groups,
        created_by,
    })
}

fn read_column_page_decoded(
    data: &[u8],
    col: &ParsedColumnMeta,
) -> Result<(ParsedPageHeader, Vec<u8>), String> {
    let start = usize::try_from(col.data_page_offset)
        .map_err(|_| "negative data_page_offset".to_string())?;
    let comp_total = usize::try_from(col.total_compressed_size)
        .map_err(|_| "negative total_compressed_size".to_string())?;
    let end = start
        .checked_add(comp_total)
        .filter(|&e| e <= data.len())
        .ok_or_else(|| "column chunk out of bounds".to_string())?;
    let slice = &data[start..end];
    let mut r = CompactReader::new(slice);
    let mut last = 0i16;
    let mut ph = ParsedPageHeader {
        page_type: -1,
        uncompressed_page_size: 0,
        compressed_page_size: 0,
        num_values: 0,
        encoding: -1,
        def_level_encoding: -1,
        rep_level_encoding: -1,
    };
    while let Some((fid, fty)) = r.read_field_header(&mut last)? {
        match (fid, fty) {
            (1, CT_I32) => ph.page_type = r.read_zigzag_i32()?,
            (2, CT_I32) => ph.uncompressed_page_size = r.read_zigzag_i32()?,
            (3, CT_I32) => ph.compressed_page_size = r.read_zigzag_i32()?,
            (5, CT_STRUCT) => {
                let mut dlast = 0i16;
                while let Some((dfid, dfty)) = r.read_field_header(&mut dlast)? {
                    match (dfid, dfty) {
                        (1, CT_I32) => ph.num_values = r.read_zigzag_i32()?,
                        (2, CT_I32) => ph.encoding = r.read_zigzag_i32()?,
                        (3, CT_I32) => ph.def_level_encoding = r.read_zigzag_i32()?,
                        (4, CT_I32) => ph.rep_level_encoding = r.read_zigzag_i32()?,
                        (_, t) => r.skip_value(t)?,
                    }
                }
            }
            (_, t) => r.skip_value(t)?,
        }
    }
    if ph.page_type != PAGE_TYPE_DATA_PAGE {
        return Err(format!("unsupported parquet page type {}", ph.page_type));
    }
    if ph.encoding != ENCODING_PLAIN {
        return Err(format!("unsupported parquet encoding {}", ph.encoding));
    }
    let comp_len = usize::try_from(ph.compressed_page_size)
        .map_err(|_| "negative compressed_page_size".to_string())?;
    let uncomp_len = usize::try_from(ph.uncompressed_page_size)
        .map_err(|_| "negative uncompressed_page_size".to_string())?;
    let raw_payload = slice
        .get(r.pos..r.pos.saturating_add(comp_len))
        .ok_or_else(|| "truncated parquet page payload".to_string())?;

    let decoded = match col.codec {
        CODEC_UNCOMPRESSED => {
            if raw_payload.len() != uncomp_len {
                return Err("uncompressed page size mismatch".to_string());
            }
            raw_payload.to_vec()
        }
        CODEC_GZIP => {
            let max_allowed = uncomp_len.min(crate::observability::MAX_OBS_DECOMPRESSED);
            let mut dec = flate2::read::GzDecoder::new(raw_payload)
                .take((max_allowed as u64).saturating_add(1));
            let mut buf = Vec::with_capacity(max_allowed);
            dec.read_to_end(&mut buf)
                .map_err(|e| format!("gzip parquet page decode failed: {}", e))?;
            if buf.len() != uncomp_len {
                return Err(format!(
                    "gzip decoded page size {} != header uncompressed_page_size {}",
                    buf.len(),
                    uncomp_len
                ));
            }
            buf
        }
        other => {
            return Err(format!("unsupported parquet compression codec {}", other));
        }
    };
    Ok((ph, decoded))
}

fn decode_plain_i64_checked(payload: &[u8], n: usize) -> Result<Vec<i64>, String> {
    if payload.len() != n.saturating_mul(8) {
        return Err(format!(
            "INT64 PLAIN payload size {} != {} * 8",
            payload.len(),
            n
        ));
    }
    let mut out = Vec::with_capacity(n);
    for chunk in payload.as_chunks::<8>().0 {
        out.push(i64::from_le_bytes(*chunk));
    }
    Ok(out)
}

fn decode_plain_utf8_checked(payload: &[u8], n: usize) -> Result<Vec<String>, String> {
    let mut out = Vec::with_capacity(n);
    let mut pos = 0usize;
    for _ in 0..n {
        if pos + 4 > payload.len() {
            return Err("truncated BYTE_ARRAY length prefix".to_string());
        }
        let len = u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos.saturating_add(len) > payload.len() {
            return Err("truncated BYTE_ARRAY bytes".to_string());
        }
        let s = std::str::from_utf8(&payload[pos..pos + len])
            .map_err(|e| format!("invalid utf8 in BYTE_ARRAY column: {}", e))?
            .to_string();
        pos += len;
        out.push(s);
    }
    if pos != payload.len() {
        return Err("trailing bytes in BYTE_ARRAY PLAIN payload".to_string());
    }
    Ok(out)
}

/// Pure-Rust Apache Parquet v1 reader for Rudis Observability [`LogRecord`] files.
///
/// Supports both `UNCOMPRESSED` and `GZIP`-compressed `PLAIN` `INT64`/`BYTE_ARRAY` columns.
pub fn read_logs_from_parquet(raw: &[u8]) -> Result<Vec<LogRecord>, String> {
    let meta = parse_parquet_footer(raw)?;
    if meta.num_rows <= 0 || meta.row_groups.is_empty() {
        return Ok(Vec::new());
    }
    let total_rows = usize::try_from(meta.num_rows).unwrap_or(0);
    let mut out = Vec::with_capacity(total_rows.min(65_536));

    for rg in &meta.row_groups {
        let n =
            usize::try_from(rg.num_rows).map_err(|_| "negative row_group num_rows".to_string())?;
        if n == 0 {
            continue;
        }
        let mut ts_ns_col: Option<Vec<i64>> = None;
        let mut service_col: Option<Vec<String>> = None;
        let mut severity_col: Option<Vec<String>> = None;
        let mut trace_id_col: Option<Vec<String>> = None;
        let mut span_id_col: Option<Vec<String>> = None;
        let mut body_col: Option<Vec<String>> = None;
        let mut attrs_col: Option<Vec<String>> = None;

        for col in &rg.columns {
            let Some(col_name) = col.path_in_schema.last().map(String::as_str) else {
                continue;
            };
            match col_name {
                "ts_ns" => {
                    if col.physical_type != PARQUET_TYPE_INT64 {
                        return Err("ts_ns column must be INT64".to_string());
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err("ts_ns page num_values mismatch".to_string());
                    }
                    ts_ns_col = Some(decode_plain_i64_checked(&payload, n)?);
                }
                "service" | "severity" | "trace_id" | "span_id" | "body" | "attrs_json" => {
                    if col.physical_type != PARQUET_TYPE_BYTE_ARRAY {
                        return Err(format!("{} column must be BYTE_ARRAY", col_name));
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err(format!("{} page num_values mismatch", col_name));
                    }
                    let vals = decode_plain_utf8_checked(&payload, n)?;
                    match col_name {
                        "service" => service_col = Some(vals),
                        "severity" => severity_col = Some(vals),
                        "trace_id" => trace_id_col = Some(vals),
                        "span_id" => span_id_col = Some(vals),
                        "body" => body_col = Some(vals),
                        "attrs_json" => attrs_col = Some(vals),
                        _ => {}
                    }
                }
                _ => {}
            }
        }

        let ts_ns_vals = ts_ns_col.ok_or_else(|| "missing ts_ns column".to_string())?;
        let mut service_vals = service_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut severity_vals = severity_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut trace_id_vals = trace_id_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut span_id_vals = span_id_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut body_vals = body_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut attrs_vals = attrs_col.unwrap_or_else(|| vec![String::from("{}"); n]);

        for i in 0..n {
            let attrs: BTreeMap<String, String> =
                serde_json::from_str(&attrs_vals[i]).unwrap_or_default();
            out.push(LogRecord {
                ts_ns: ts_ns_vals[i] as u64,
                service: std::mem::take(&mut service_vals[i]),
                severity: std::mem::take(&mut severity_vals[i]),
                trace_id: std::mem::take(&mut trace_id_vals[i]),
                span_id: std::mem::take(&mut span_id_vals[i]),
                body: std::mem::take(&mut body_vals[i]),
                attrs,
            });
            attrs_vals[i].clear();
        }
    }

    Ok(out)
}

/// Pure-Rust Apache Parquet v1 reader for Rudis Observability [`SpanRecord`] files.
///
/// Supports both `UNCOMPRESSED` and `GZIP`-compressed `PLAIN` columns.
pub fn read_spans_from_parquet(raw: &[u8]) -> Result<Vec<SpanRecord>, String> {
    let meta = parse_parquet_footer(raw)?;
    if meta.num_rows <= 0 || meta.row_groups.is_empty() {
        return Ok(Vec::new());
    }
    let total_rows = usize::try_from(meta.num_rows).unwrap_or(0);
    let mut out = Vec::with_capacity(total_rows.min(65_536));

    for rg in &meta.row_groups {
        let n =
            usize::try_from(rg.num_rows).map_err(|_| "negative row_group num_rows".to_string())?;
        if n == 0 {
            continue;
        }
        let mut trace_id_col: Option<Vec<String>> = None;
        let mut span_id_col: Option<Vec<String>> = None;
        let mut parent_span_id_col: Option<Vec<String>> = None;
        let mut service_col: Option<Vec<String>> = None;
        let mut operation_col: Option<Vec<String>> = None;
        let mut start_ns_col: Option<Vec<i64>> = None;
        let mut end_ns_col: Option<Vec<i64>> = None;
        let mut status_col: Option<Vec<String>> = None;
        let mut attrs_col: Option<Vec<String>> = None;

        for col in &rg.columns {
            let Some(col_name) = col.path_in_schema.last().map(String::as_str) else {
                continue;
            };
            match col_name {
                "start_ns" | "end_ns" => {
                    if col.physical_type != PARQUET_TYPE_INT64 {
                        return Err(format!("{} column must be INT64", col_name));
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err(format!("{} page num_values mismatch", col_name));
                    }
                    let vals = decode_plain_i64_checked(&payload, n)?;
                    if col_name == "start_ns" {
                        start_ns_col = Some(vals);
                    } else {
                        end_ns_col = Some(vals);
                    }
                }
                "trace_id" | "span_id" | "parent_span_id" | "service" | "operation" | "status"
                | "attrs_json" => {
                    if col.physical_type != PARQUET_TYPE_BYTE_ARRAY {
                        return Err(format!("{} column must be BYTE_ARRAY", col_name));
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err(format!("{} page num_values mismatch", col_name));
                    }
                    let vals = decode_plain_utf8_checked(&payload, n)?;
                    match col_name {
                        "trace_id" => trace_id_col = Some(vals),
                        "span_id" => span_id_col = Some(vals),
                        "parent_span_id" => parent_span_id_col = Some(vals),
                        "service" => service_col = Some(vals),
                        "operation" => operation_col = Some(vals),
                        "status" => status_col = Some(vals),
                        "attrs_json" => attrs_col = Some(vals),
                        _ => {}
                    }
                }
                _ => {}
            }
        }

        let mut trace_id_vals =
            trace_id_col.ok_or_else(|| "missing trace_id column".to_string())?;
        let mut span_id_vals = span_id_col.ok_or_else(|| "missing span_id column".to_string())?;
        let mut parent_span_id_vals = parent_span_id_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut service_vals = service_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut operation_vals = operation_col.unwrap_or_else(|| vec![String::new(); n]);
        let start_ns_vals = start_ns_col.ok_or_else(|| "missing start_ns column".to_string())?;
        let end_ns_vals = end_ns_col.ok_or_else(|| "missing end_ns column".to_string())?;
        let mut status_vals = status_col.unwrap_or_else(|| vec![String::new(); n]);
        let mut attrs_vals = attrs_col.unwrap_or_else(|| vec![String::from("{}"); n]);

        for i in 0..n {
            let attrs: BTreeMap<String, String> =
                serde_json::from_str(&attrs_vals[i]).unwrap_or_default();
            out.push(SpanRecord {
                trace_id: std::mem::take(&mut trace_id_vals[i]),
                span_id: std::mem::take(&mut span_id_vals[i]),
                parent_span_id: std::mem::take(&mut parent_span_id_vals[i]),
                service: std::mem::take(&mut service_vals[i]),
                operation: std::mem::take(&mut operation_vals[i]),
                start_ns: start_ns_vals[i] as u64,
                end_ns: end_ns_vals[i] as u64,
                status: std::mem::take(&mut status_vals[i]),
                attrs,
            });
            attrs_vals[i].clear();
        }
    }

    Ok(out)
}

/// Pure-Rust Apache Parquet v1 reader for Time-Series [`TsColdSample`] files.
///
/// Supports both `UNCOMPRESSED` and `GZIP`-compressed `PLAIN` columns.
pub fn read_ts_samples_from_parquet(raw: &[u8]) -> Result<Vec<TsColdSample>, String> {
    let meta = parse_parquet_footer(raw)?;
    if meta.num_rows <= 0 || meta.row_groups.is_empty() {
        return Ok(Vec::new());
    }
    let total_rows = usize::try_from(meta.num_rows).unwrap_or(0);
    let mut out = Vec::with_capacity(total_rows.min(65_536));

    for rg in &meta.row_groups {
        let n =
            usize::try_from(rg.num_rows).map_err(|_| "negative row_group num_rows".to_string())?;
        if n == 0 {
            continue;
        }
        let mut series_key_col: Option<Vec<String>> = None;
        let mut ts_ms_col: Option<Vec<i64>> = None;
        let mut value_col: Option<Vec<f64>> = None;

        for col in &rg.columns {
            let Some(col_name) = col.path_in_schema.last().map(String::as_str) else {
                continue;
            };
            match col_name {
                "series_key" => {
                    if col.physical_type != PARQUET_TYPE_BYTE_ARRAY {
                        return Err("series_key column must be BYTE_ARRAY".to_string());
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err("series_key page num_values mismatch".to_string());
                    }
                    series_key_col = Some(decode_plain_utf8_checked(&payload, n)?);
                }
                "ts_ms" => {
                    if col.physical_type != PARQUET_TYPE_INT64 {
                        return Err("ts_ms column must be INT64".to_string());
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err("ts_ms page num_values mismatch".to_string());
                    }
                    ts_ms_col = Some(decode_plain_i64_checked(&payload, n)?);
                }
                "value" => {
                    if col.physical_type != PARQUET_TYPE_DOUBLE {
                        return Err("value column must be DOUBLE".to_string());
                    }
                    let (ph, payload) = read_column_page_decoded(raw, col)?;
                    if ph.num_values as usize != n {
                        return Err("value page num_values mismatch".to_string());
                    }
                    value_col = Some(decode_plain_f64_checked(&payload, n)?);
                }
                _ => {}
            }
        }

        let mut series_key_vals =
            series_key_col.ok_or_else(|| "missing series_key column".to_string())?;
        let ts_ms_vals = ts_ms_col.ok_or_else(|| "missing ts_ms column".to_string())?;
        let value_vals = value_col.ok_or_else(|| "missing value column".to_string())?;

        for i in 0..n {
            out.push(TsColdSample {
                series_key: std::mem::take(&mut series_key_vals[i]),
                ts_ms: ts_ms_vals[i],
                value: value_vals[i],
            });
        }
    }

    Ok(out)
}

/// Summary of a single Parquet column chunk inside a row group (used by L2 footer cache).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetColumnChunkSummary {
    pub name: String,
    pub physical_type: i32,
    pub codec: i32,
    pub num_values: i64,
    pub compressed_size: i64,
    pub data_page_offset: i64,
}

/// Summary of a single Parquet row group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetRowGroupSummary {
    pub num_rows: i64,
    pub total_byte_size: i64,
    pub columns: Vec<ParquetColumnChunkSummary>,
}

/// Cached Parquet file footer summary (schema + row-group offsets/sizes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetFooterSummary {
    pub version: i32,
    pub num_rows: i64,
    pub schema: Vec<(String, i32)>,
    pub row_groups: Vec<ParquetRowGroupSummary>,
}

/// Columnar table decoded from a Parquet v1 file with optional column projection.
#[derive(Debug, Clone, PartialEq)]
pub struct ParquetTable {
    pub schema: Vec<String>,
    pub columns: BTreeMap<String, ColumnData>,
    pub num_rows: usize,
}

fn decode_plain_i32_as_i64_checked(payload: &[u8], n: usize) -> Result<Vec<i64>, String> {
    if payload.len() != n.saturating_mul(4) {
        return Err(format!(
            "INT32 PLAIN payload size {} != {} * 4",
            payload.len(),
            n
        ));
    }
    let mut out = Vec::with_capacity(n);
    for chunk in payload.as_chunks::<4>().0 {
        out.push(i32::from_le_bytes(*chunk) as i64);
    }
    Ok(out)
}

fn decode_plain_f32_as_f64_checked(payload: &[u8], n: usize) -> Result<Vec<f64>, String> {
    if payload.len() != n.saturating_mul(4) {
        return Err(format!(
            "FLOAT PLAIN payload size {} != {} * 4",
            payload.len(),
            n
        ));
    }
    let mut out = Vec::with_capacity(n);
    for chunk in payload.as_chunks::<4>().0 {
        out.push(f32::from_le_bytes(*chunk) as f64);
    }
    Ok(out)
}

fn decode_plain_f64_checked(payload: &[u8], n: usize) -> Result<Vec<f64>, String> {
    if payload.len() != n.saturating_mul(8) {
        return Err(format!(
            "DOUBLE PLAIN payload size {} != {} * 8",
            payload.len(),
            n
        ));
    }
    let mut out = Vec::with_capacity(n);
    for chunk in payload.as_chunks::<8>().0 {
        out.push(f64::from_le_bytes(*chunk));
    }
    Ok(out)
}

fn decode_plain_bool_as_i64_checked(payload: &[u8], n: usize) -> Result<Vec<i64>, String> {
    let expected_bytes = n.div_ceil(8);
    if payload.len() < expected_bytes {
        return Err(format!(
            "BOOLEAN PLAIN payload size {} < {}",
            payload.len(),
            expected_bytes
        ));
    }
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let bit = (payload[i / 8] >> (i % 8)) & 1;
        out.push(bit as i64);
    }
    Ok(out)
}

/// Parses and returns a lightweight footer summary of a Parquet file for L2 metadata caching.
pub fn read_parquet_footer_summary(raw: &[u8]) -> Result<ParquetFooterSummary, String> {
    let meta = parse_parquet_footer(raw)?;
    let schema = meta
        .schema
        .iter()
        .filter_map(|e| e.physical_type.map(|pt| (e.name.clone(), pt)))
        .collect();
    let row_groups = meta
        .row_groups
        .iter()
        .map(|rg| ParquetRowGroupSummary {
            num_rows: rg.num_rows,
            total_byte_size: rg.total_byte_size,
            columns: rg
                .columns
                .iter()
                .map(|c| ParquetColumnChunkSummary {
                    name: c.path_in_schema.last().cloned().unwrap_or_default(),
                    physical_type: c.physical_type,
                    codec: c.codec,
                    num_values: c.num_values,
                    compressed_size: c.total_compressed_size,
                    data_page_offset: c.data_page_offset,
                })
                .collect(),
        })
        .collect();
    Ok(ParquetFooterSummary {
        version: meta.version,
        num_rows: meta.num_rows,
        schema,
        row_groups,
    })
}

/// Decodes a Parquet v1 file into typed columns, optionally decoding only `needed_cols`
/// (true column projection: unprojected columns are never decompressed or parsed).
pub fn read_parquet_columns_projected(
    raw: &[u8],
    needed_cols: Option<&[String]>,
) -> Result<ParquetTable, String> {
    let meta = parse_parquet_footer(raw)?;
    let schema: Vec<String> = meta
        .schema
        .iter()
        .filter(|e| e.physical_type.is_some())
        .map(|e| e.name.clone())
        .collect();
    if meta.num_rows <= 0 || meta.row_groups.is_empty() {
        return Ok(ParquetTable {
            schema,
            columns: BTreeMap::new(),
            num_rows: 0,
        });
    }

    let mut columns: BTreeMap<String, ColumnData> = BTreeMap::new();
    let mut total_rows = 0usize;

    for rg in &meta.row_groups {
        let n =
            usize::try_from(rg.num_rows).map_err(|_| "negative row_group num_rows".to_string())?;
        if n == 0 {
            continue;
        }
        total_rows += n;
        for col in &rg.columns {
            let Some(col_name) = col.path_in_schema.last() else {
                continue;
            };
            if let Some(proj) = needed_cols
                && !proj.iter().any(|p| p.eq_ignore_ascii_case(col_name))
            {
                continue;
            }
            let (ph, payload) = read_column_page_decoded(raw, col)?;
            if ph.num_values as usize != n {
                return Err(format!("{} page num_values mismatch", col_name));
            }
            let decoded = match col.physical_type {
                PARQUET_TYPE_BOOLEAN => {
                    ColumnData::Int64(decode_plain_bool_as_i64_checked(&payload, n)?)
                }
                PARQUET_TYPE_INT32 => {
                    ColumnData::Int64(decode_plain_i32_as_i64_checked(&payload, n)?)
                }
                PARQUET_TYPE_INT64 => ColumnData::Int64(decode_plain_i64_checked(&payload, n)?),
                PARQUET_TYPE_FLOAT => {
                    ColumnData::Double(decode_plain_f32_as_f64_checked(&payload, n)?)
                }
                PARQUET_TYPE_DOUBLE => ColumnData::Double(decode_plain_f64_checked(&payload, n)?),
                PARQUET_TYPE_BYTE_ARRAY => {
                    ColumnData::Utf8(decode_plain_utf8_checked(&payload, n)?)
                }
                other => {
                    return Err(format!(
                        "unsupported physical type {} for column {}",
                        other, col_name
                    ));
                }
            };
            match columns.get_mut(col_name) {
                Some(existing) => match (existing, decoded) {
                    (ColumnData::Int64(a), ColumnData::Int64(mut b)) => a.append(&mut b),
                    (ColumnData::Double(a), ColumnData::Double(mut b)) => a.append(&mut b),
                    (ColumnData::Utf8(a), ColumnData::Utf8(mut b)) => a.append(&mut b),
                    _ => {
                        return Err(format!(
                            "column type mismatch across row groups: {}",
                            col_name
                        ));
                    }
                },
                None => {
                    columns.insert(col_name.clone(), decoded);
                }
            }
        }
    }

    Ok(ParquetTable {
        schema,
        columns,
        num_rows: total_rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_column_page(
        data: &[u8],
        col: &ParsedColumnMeta,
    ) -> Result<(ParsedPageHeader, Vec<u8>), String> {
        read_column_page_decoded(data, col)
    }

    fn decode_plain_i64(payload: &[u8], n: usize) -> Vec<i64> {
        decode_plain_i64_checked(payload, n).unwrap()
    }

    fn decode_plain_f64(payload: &[u8], n: usize) -> Vec<f64> {
        assert_eq!(payload.len(), n * 8);
        payload
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| f64::from_le_bytes(*c))
            .collect()
    }

    fn decode_plain_utf8(payload: &[u8], n: usize) -> Vec<String> {
        decode_plain_utf8_checked(payload, n).unwrap()
    }

    #[test]
    fn test_spans_parquet_roundtrip_and_footer_verification() {
        let mut attrs = BTreeMap::new();
        attrs.insert("http.method".to_string(), "POST".to_string());
        attrs.insert("region".to_string(), "us-east-1".to_string());
        let spans = vec![
            SpanRecord {
                trace_id: "trace-001".to_string(),
                span_id: "span-a".to_string(),
                parent_span_id: String::new(),
                service: "checkout".to_string(),
                operation: "POST /pay".to_string(),
                start_ns: 1_700_000_000_000_000_000,
                end_ns: 1_700_000_000_125_500_000,
                status: "OK".to_string(),
                attrs: attrs.clone(),
            },
            SpanRecord {
                trace_id: "trace-001".to_string(),
                span_id: "span-b".to_string(),
                parent_span_id: "span-a".to_string(),
                service: "ledger".to_string(),
                operation: "INSERT tx".to_string(),
                start_ns: 1_700_000_000_010_000_000,
                end_ns: 1_700_000_000_110_000_000,
                status: "ERROR".to_string(),
                attrs: BTreeMap::new(),
            },
        ];

        let bytes = export_spans_to_parquet(&spans);
        let meta = parse_parquet_footer(&bytes).expect("valid parquet footer");
        assert_eq!(meta.version, 1);
        assert_eq!(meta.num_rows, 2);
        assert_eq!(meta.created_by.as_deref(), Some("rudis"));
        assert_eq!(meta.schema.len(), 11);
        assert_eq!(meta.schema[0].name, "schema");
        assert_eq!(meta.schema[0].num_children, Some(10));

        let expected_cols = [
            (
                "trace_id",
                PARQUET_TYPE_BYTE_ARRAY,
                Some(CONVERTED_TYPE_UTF8),
            ),
            (
                "span_id",
                PARQUET_TYPE_BYTE_ARRAY,
                Some(CONVERTED_TYPE_UTF8),
            ),
            (
                "parent_span_id",
                PARQUET_TYPE_BYTE_ARRAY,
                Some(CONVERTED_TYPE_UTF8),
            ),
            (
                "service",
                PARQUET_TYPE_BYTE_ARRAY,
                Some(CONVERTED_TYPE_UTF8),
            ),
            (
                "operation",
                PARQUET_TYPE_BYTE_ARRAY,
                Some(CONVERTED_TYPE_UTF8),
            ),
            ("start_ns", PARQUET_TYPE_INT64, None),
            ("end_ns", PARQUET_TYPE_INT64, None),
            ("duration_ms", PARQUET_TYPE_DOUBLE, None),
            ("status", PARQUET_TYPE_BYTE_ARRAY, Some(CONVERTED_TYPE_UTF8)),
            (
                "attrs_json",
                PARQUET_TYPE_BYTE_ARRAY,
                Some(CONVERTED_TYPE_UTF8),
            ),
        ];
        for (i, (name, ptype, ctype)) in expected_cols.iter().enumerate() {
            let elem = &meta.schema[i + 1];
            assert_eq!(elem.name, *name);
            assert_eq!(elem.physical_type, Some(*ptype));
            assert_eq!(elem.repetition_type, Some(REPETITION_REQUIRED));
            assert_eq!(elem.converted_type, *ctype);
        }

        assert_eq!(meta.row_groups.len(), 1);
        let rg = &meta.row_groups[0];
        assert_eq!(rg.num_rows, 2);
        assert_eq!(rg.columns.len(), 10);
        let sum_sizes: i64 = rg.columns.iter().map(|c| c.total_uncompressed_size).sum();
        assert_eq!(rg.total_byte_size, sum_sizes);

        // Verify each column chunk metadata & bit-exact PLAIN payload round-trip.
        let (ph0, pl0) = read_column_page(&bytes, &rg.columns[0]).unwrap();
        assert_eq!(ph0.page_type, PAGE_TYPE_DATA_PAGE);
        assert_eq!(ph0.num_values, 2);
        assert_eq!(ph0.encoding, ENCODING_PLAIN);
        assert_eq!(ph0.def_level_encoding, ENCODING_RLE);
        assert_eq!(ph0.rep_level_encoding, ENCODING_RLE);
        assert_eq!(decode_plain_utf8(&pl0, 2), vec!["trace-001", "trace-001"]);

        let (_, pl_svc) = read_column_page(&bytes, &rg.columns[3]).unwrap();
        assert_eq!(decode_plain_utf8(&pl_svc, 2), vec!["checkout", "ledger"]);

        let (_, pl_start) = read_column_page(&bytes, &rg.columns[5]).unwrap();
        assert_eq!(
            decode_plain_i64(&pl_start, 2),
            vec![1_700_000_000_000_000_000i64, 1_700_000_000_010_000_000i64]
        );

        let (_, pl_dur) = read_column_page(&bytes, &rg.columns[7]).unwrap();
        assert_eq!(decode_plain_f64(&pl_dur, 2), vec![125.5f64, 100.0f64]);

        let (_, pl_attrs) = read_column_page(&bytes, &rg.columns[9]).unwrap();
        assert_eq!(
            decode_plain_utf8(&pl_attrs, 2),
            vec![
                r#"{"http.method":"POST","region":"us-east-1"}"#.to_string(),
                "{}".to_string(),
            ]
        );
    }

    #[test]
    fn test_logs_and_kafka_parquet_roundtrip() {
        let mut attrs = BTreeMap::new();
        attrs.insert("host".to_string(), "node-1".to_string());
        let logs = vec![LogRecord {
            ts_ns: 1_700_000_123_456_789_000,
            service: "auth".to_string(),
            severity: "WARN".to_string(),
            trace_id: "tid-42".to_string(),
            span_id: "sid-7".to_string(),
            body: "token expired: café 🚀".to_string(),
            attrs,
        }];
        let log_bytes = export_logs_to_parquet(&logs);
        let log_meta = parse_parquet_footer(&log_bytes).expect("valid logs parquet");
        assert_eq!(log_meta.num_rows, 1);
        assert_eq!(log_meta.schema.len(), 8);
        let rg = &log_meta.row_groups[0];
        let (_, pl_ts) = read_column_page(&log_bytes, &rg.columns[0]).unwrap();
        assert_eq!(
            decode_plain_i64(&pl_ts, 1),
            vec![1_700_000_123_456_789_000i64]
        );
        let (_, pl_body) = read_column_page(&log_bytes, &rg.columns[5]).unwrap();
        assert_eq!(
            decode_plain_utf8(&pl_body, 1),
            vec!["token expired: café 🚀"]
        );

        let records = vec![
            (0i64, 1_700_000_000_000i64, b"k0".to_vec(), b"v0".to_vec()),
            (
                1i64,
                1_700_000_001_000i64,
                Vec::new(),
                b"{\"ok\":true}".to_vec(),
            ),
        ];
        let kbytes = export_kafka_records_to_parquet("orders", 3, &records);
        let kmeta = parse_parquet_footer(&kbytes).expect("valid kafka parquet");
        assert_eq!(kmeta.num_rows, 2);
        assert_eq!(kmeta.schema.len(), 7);
        let krg = &kmeta.row_groups[0];
        let (_, pl_topic) = read_column_page(&kbytes, &krg.columns[0]).unwrap();
        assert_eq!(decode_plain_utf8(&pl_topic, 2), vec!["orders", "orders"]);
        let (_, pl_part) = read_column_page(&kbytes, &krg.columns[1]).unwrap();
        assert_eq!(decode_plain_i64(&pl_part, 2), vec![3, 3]);
        let (_, pl_off) = read_column_page(&kbytes, &krg.columns[2]).unwrap();
        assert_eq!(decode_plain_i64(&pl_off, 2), vec![0, 1]);
        let (_, pl_val) = read_column_page(&kbytes, &krg.columns[5]).unwrap();
        assert_eq!(decode_plain_utf8(&pl_val, 2), vec!["v0", "{\"ok\":true}"]);
    }

    #[test]
    fn test_empty_parquet_files() {
        for bytes in [
            export_spans_to_parquet(&[]),
            export_logs_to_parquet(&[]),
            export_logs_to_parquet_gzip(&[]),
            export_kafka_records_to_parquet("empty-topic", 0, &[]),
        ] {
            let meta = parse_parquet_footer(&bytes).expect("empty parquet should be valid");
            assert_eq!(meta.version, 1);
            assert_eq!(meta.num_rows, 0);
            assert!(meta.row_groups.is_empty());
            assert_eq!(meta.created_by.as_deref(), Some("rudis"));
            assert!(meta.schema.len() > 1);
        }
        assert!(
            read_logs_from_parquet(&export_logs_to_parquet_gzip(&[]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_wide_schema_over_15_columns_and_negative_values() {
        let mut cols = Vec::new();
        for i in 0..16 {
            cols.push(ParquetColumn::int64(
                format!("c{}", i),
                vec![-(i as i64) - 1, i as i64 * 1000],
            ));
        }
        let bytes = write_parquet(&cols);
        let meta = parse_parquet_footer(&bytes).expect("wide schema parquet");
        assert_eq!(meta.num_rows, 2);
        assert_eq!(meta.schema.len(), 17);
        assert_eq!(meta.schema[0].num_children, Some(16));
        assert_eq!(meta.row_groups[0].columns.len(), 16);
        let (_, pl15) = read_column_page(&bytes, &meta.row_groups[0].columns[15]).unwrap();
        assert_eq!(decode_plain_i64(&pl15, 2), vec![-16, 15000]);
    }

    #[test]
    fn test_logs_parquet_gzip_roundtrip_and_compression_ratio() {
        let mut logs = Vec::with_capacity(200);
        for i in 0..200u64 {
            let mut attrs = BTreeMap::new();
            attrs.insert("region".to_string(), "us-east-1".to_string());
            attrs.insert("pod".to_string(), format!("checkout-api-{}", i % 4));
            logs.push(LogRecord {
                ts_ns: 1_700_000_000_000_000_000 + i * 1_000_000,
                service: if i % 2 == 0 {
                    "checkout".to_string()
                } else {
                    "payments".to_string()
                },
                severity: if i % 10 == 0 {
                    "ERROR".to_string()
                } else {
                    "INFO".to_string()
                },
                trace_id: format!("trace-gzip-{:04}", i % 16),
                span_id: format!("span-{:04}", i),
                body: format!(
                    "processed checkout order request status=200 latency_ms=12.4 seq={} café 🚀",
                    i
                ),
                attrs,
            });
        }

        let raw_bytes = export_logs_to_parquet(&logs);
        let gzip_bytes = export_logs_to_parquet_gzip(&logs);

        assert!(
            gzip_bytes.len() * 3 <= raw_bytes.len(),
            "expected GZIP parquet to shrink repetitive logs by >= 3x (raw={}B, gzip={}B)",
            raw_bytes.len(),
            gzip_bytes.len()
        );

        let meta = parse_parquet_footer(&gzip_bytes).expect("valid gzip parquet footer");
        assert_eq!(meta.num_rows, 200);
        assert_eq!(meta.row_groups.len(), 1);
        let rg = &meta.row_groups[0];
        for col in &rg.columns {
            assert_eq!(col.codec, CompressionCodec::Gzip as i32);
            assert!(col.total_compressed_size > 0);
            assert!(col.total_uncompressed_size > 0);
        }

        let decoded_gzip = read_logs_from_parquet(&gzip_bytes).expect("decode gzip parquet logs");
        let decoded_raw = read_logs_from_parquet(&raw_bytes).expect("decode raw parquet logs");
        assert_eq!(decoded_gzip.len(), logs.len());
        assert_eq!(decoded_raw.len(), logs.len());

        for (orig, (g, r)) in logs.iter().zip(decoded_gzip.iter().zip(decoded_raw.iter())) {
            for rec in [g, r] {
                assert_eq!(rec.ts_ns, orig.ts_ns);
                assert_eq!(rec.service, orig.service);
                assert_eq!(rec.severity, orig.severity);
                assert_eq!(rec.trace_id, orig.trace_id);
                assert_eq!(rec.span_id, orig.span_id);
                assert_eq!(rec.body, orig.body);
                assert_eq!(rec.attrs, orig.attrs);
            }
        }
    }

    #[test]
    fn test_spans_parquet_gzip_roundtrip_and_compression_ratio() {
        let mut spans = Vec::with_capacity(200);
        for i in 0..200u64 {
            let mut attrs = BTreeMap::new();
            attrs.insert("http.method".to_string(), "POST".to_string());
            attrs.insert("region".to_string(), "us-west-2".to_string());
            attrs.insert("idx".to_string(), i.to_string());
            spans.push(SpanRecord {
                trace_id: format!("trace-span-gzip-{:04}", i % 16),
                span_id: format!("span-{:04}", i),
                parent_span_id: if i % 4 == 0 {
                    String::new()
                } else {
                    format!("span-{:04}", i - 1)
                },
                service: if i % 2 == 0 {
                    "checkout".to_string()
                } else {
                    "payments".to_string()
                },
                operation: "POST /v1/authorize".to_string(),
                start_ns: 1_700_000_000_000_000_000 + i * 1_000_000,
                end_ns: 1_700_000_000_000_000_000 + i * 1_000_000 + 25_000_000,
                status: if i % 15 == 0 {
                    "ERROR".to_string()
                } else {
                    "OK".to_string()
                },
                attrs,
            });
        }

        let raw_bytes = export_spans_to_parquet(&spans);
        let gzip_bytes = export_spans_to_parquet_gzip(&spans);
        assert!(
            gzip_bytes.len() * 3 <= raw_bytes.len(),
            "expected GZIP parquet to shrink repetitive spans by >= 3x (raw={}B, gzip={}B)",
            raw_bytes.len(),
            gzip_bytes.len()
        );

        let meta = parse_parquet_footer(&gzip_bytes).expect("valid gzip spans parquet footer");
        assert_eq!(meta.num_rows, 200);
        assert_eq!(meta.row_groups.len(), 1);
        for col in &meta.row_groups[0].columns {
            assert_eq!(col.codec, CompressionCodec::Gzip as i32);
        }

        let decoded_gzip = read_spans_from_parquet(&gzip_bytes).expect("decode gzip spans");
        let decoded_raw = read_spans_from_parquet(&raw_bytes).expect("decode raw spans");
        assert_eq!(decoded_gzip.len(), spans.len());
        assert_eq!(decoded_raw.len(), spans.len());

        for (orig, (g, r)) in spans
            .iter()
            .zip(decoded_gzip.iter().zip(decoded_raw.iter()))
        {
            for rec in [g, r] {
                assert_eq!(rec.trace_id, orig.trace_id);
                assert_eq!(rec.span_id, orig.span_id);
                assert_eq!(rec.parent_span_id, orig.parent_span_id);
                assert_eq!(rec.service, orig.service);
                assert_eq!(rec.operation, orig.operation);
                assert_eq!(rec.start_ns, orig.start_ns);
                assert_eq!(rec.end_ns, orig.end_ns);
                assert_eq!(rec.status, orig.status);
                assert_eq!(rec.attrs, orig.attrs);
            }
        }

        assert!(
            read_spans_from_parquet(&export_spans_to_parquet_gzip(&[]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_ts_samples_parquet_gzip_roundtrip() {
        let mut samples = Vec::with_capacity(256);
        for i in 0..256i64 {
            samples.push(TsColdSample {
                series_key: format!("cpu_usage:host-{}", i % 4),
                ts_ms: 1_700_000_000_000 + i * 1_000,
                value: 42.5 + (i as f64) * 0.25,
            });
        }

        let raw_bytes =
            write_ts_samples_to_parquet_with_codec(&samples, CompressionCodec::Uncompressed);
        let gzip_bytes = write_ts_samples_to_parquet_gzip(&samples);
        assert!(
            gzip_bytes.len() < raw_bytes.len(),
            "expected GZIP parquet to shrink TS samples (raw={}B, gzip={}B)",
            raw_bytes.len(),
            gzip_bytes.len()
        );

        let meta = parse_parquet_footer(&gzip_bytes).expect("valid gzip ts parquet footer");
        assert_eq!(meta.num_rows, 256);
        assert_eq!(meta.row_groups.len(), 1);
        for col in &meta.row_groups[0].columns {
            assert_eq!(col.codec, CompressionCodec::Gzip as i32);
        }

        let decoded_gzip = read_ts_samples_from_parquet(&gzip_bytes).expect("decode gzip ts");
        let decoded_raw = read_ts_samples_from_parquet(&raw_bytes).expect("decode raw ts");
        assert_eq!(decoded_gzip, samples);
        assert_eq!(decoded_raw, samples);

        assert!(
            read_ts_samples_from_parquet(&write_ts_samples_to_parquet_gzip(&[]))
                .unwrap()
                .is_empty()
        );
    }
}
