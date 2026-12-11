//! Stage 2 Optional Apache DataFusion SQL Backend (`--features lakehouse-sql`).
//!
//! Runs on an isolated, bounded Tokio worker pool (`worker_threads = 2`) with a
//! hard `GreedyMemoryPool` (256 MiB) so heavy OLAP queries (multi-table `JOIN`,
//! window functions, CTEs, ZSTD/Snappy/Dictionary Parquet) never block Rudis's
//! thread-per-core `monoio` RESP shards or OOM the KV store.

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use datafusion::arrow::array::{
    Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::SessionContext;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::prelude::SessionConfig;

use crate::lakehouse::{QueryResult, ScalarValue};

const DATAFUSION_WORKER_THREADS: usize = 2;
const DATAFUSION_MEMORY_LIMIT_BYTES: usize = 256 * 1024 * 1024;

fn sql_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(DATAFUSION_WORKER_THREADS)
            .thread_name("rudis-lakehouse-sql")
            .enable_all()
            .build()
            .expect("failed to build isolated Tokio runtime for lakehouse-sql")
    })
}

/// Descriptor for one attached table passed from Stage 1 metadata into DataFusion.
pub struct TableInput {
    pub name: String,
    pub file_paths: Vec<String>,
    /// Preloaded bytes (used for HTTP/REST Catalog Parquet files cached in L3).
    pub in_memory_files: Vec<Arc<Vec<u8>>>,
}

fn arrow_cell_to_scalar(col: &dyn Array, row: usize) -> ScalarValue {
    if col.is_null(row) {
        return ScalarValue::Null;
    }
    match col.data_type() {
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| ScalarValue::Int(a.value(row)))
            .unwrap_or(ScalarValue::Null),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| ScalarValue::Int(a.value(row) as i64))
            .unwrap_or(ScalarValue::Null),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| ScalarValue::Float(a.value(row)))
            .unwrap_or(ScalarValue::Null),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| ScalarValue::Float(a.value(row) as f64))
            .unwrap_or(ScalarValue::Null),
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map(|a| ScalarValue::Bool(a.value(row)))
            .unwrap_or(ScalarValue::Null),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| ScalarValue::Str(a.value(row).to_string()))
            .unwrap_or(ScalarValue::Null),
        _ => ScalarValue::Str(array_value_to_string(col, row).unwrap_or_default()),
    }
}

/// Executes a full ANSI SQL query across all registered Delta/Iceberg tables using
/// Apache DataFusion on the isolated Tokio pool.
pub fn execute_datafusion_sql(
    sql: &str,
    snapshot_id: u64,
    tables: &[TableInput],
    files_total: usize,
    files_pruned: usize,
) -> Result<QueryResult, String> {
    let sql_owned = sql.to_string();
    let rt = sql_runtime();

    rt.block_on(async move {
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(
                DATAFUSION_MEMORY_LIMIT_BYTES,
            )))
            .build_arc()
            .map_err(|e| format!("DataFusion RuntimeEnv init failed: {}", e))?;

        let config = SessionConfig::new().with_target_partitions(DATAFUSION_WORKER_THREADS);
        let ctx = SessionContext::new_with_config_rt(config, runtime_env);

        let mut files_scanned = 0usize;

        for tbl in tables {
            if !tbl.in_memory_files.is_empty() {
                // Decode L3-cached Parquet bytes (works for HTTP/REST Catalog & any codec)
                let mut schema_opt = None;
                let mut batches: Vec<RecordBatch> = Vec::new();
                for raw in &tbl.in_memory_files {
                    let bytes = Bytes::copy_from_slice(raw.as_slice());
                    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
                        .map_err(|e| format!("Parquet reader init failed: {}", e))?;
                    if schema_opt.is_none() {
                        schema_opt = Some(builder.schema().clone());
                    }
                    let reader = builder
                        .build()
                        .map_err(|e| format!("Parquet reader build failed: {}", e))?;
                    for batch in reader {
                        let b = batch.map_err(|e| format!("Parquet batch decode failed: {}", e))?;
                        batches.push(b);
                    }
                    files_scanned += 1;
                }
                if let Some(schema) = schema_opt {
                    let mem = MemTable::try_new(schema, vec![batches])
                        .map_err(|e| format!("DataFusion MemTable init failed: {}", e))?;
                    ctx.register_table(&tbl.name, Arc::new(mem)).map_err(|e| {
                        format!("DataFusion register_table '{}' failed: {}", tbl.name, e)
                    })?;
                }
            } else if !tbl.file_paths.is_empty() {
                let mut urls = Vec::with_capacity(tbl.file_paths.len());
                for p in &tbl.file_paths {
                    let u = ListingTableUrl::parse(p)
                        .map_err(|e| format!("invalid ListingTableUrl '{}': {}", p, e))?;
                    urls.push(u);
                }
                files_scanned += urls.len();
                let listing_opts = ListingOptions::new(Arc::new(ParquetFormat::default()))
                    .with_file_extension(".parquet");
                let cfg = ListingTableConfig::new_with_multi_paths(urls)
                    .with_listing_options(listing_opts)
                    .infer_schema(&ctx.state())
                    .await
                    .map_err(|e| format!("DataFusion infer_schema '{}' failed: {}", tbl.name, e))?;
                let listing_table = ListingTable::try_new(cfg)
                    .map_err(|e| format!("DataFusion ListingTable '{}' failed: {}", tbl.name, e))?;
                ctx.register_table(&tbl.name, Arc::new(listing_table))
                    .map_err(|e| {
                        format!("DataFusion register_table '{}' failed: {}", tbl.name, e)
                    })?;
            }
        }

        let df = ctx
            .sql(&sql_owned)
            .await
            .map_err(|e| format!("DataFusion SQL parse/plan error: {}", e))?;
        let schema = df.schema().clone();
        let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let batches = df
            .collect()
            .await
            .map_err(|e| format!("DataFusion execution error: {}", e))?;

        let mut rows = Vec::new();
        for batch in &batches {
            for r in 0..batch.num_rows() {
                let mut row = Vec::with_capacity(batch.num_columns());
                for c in 0..batch.num_columns() {
                    row.push(arrow_cell_to_scalar(batch.column(c).as_ref(), r));
                }
                rows.push(row);
            }
        }

        Ok(QueryResult {
            columns,
            rows,
            snapshot_id,
            from_l1_cache: false,
            files_total,
            files_pruned,
            files_scanned,
        })
    })
}
