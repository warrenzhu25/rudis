#![allow(clippy::type_complexity, clippy::too_many_arguments)]
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]

pub mod acl;
#[rustfmt::skip]
pub mod acl_categories;
pub mod agent;
pub mod allocator;
pub mod aof;
pub mod aof_manifest;
pub mod asm;
pub mod autoconfig;
pub mod autotune;
pub mod slot_stats;
pub mod timeseries;

pub mod block;
pub mod cdc;
pub mod cluster;
#[rustfmt::skip]
pub mod command_docs;
pub mod clock;
pub mod command_info;
pub mod compact;
pub mod config;
pub mod conn_balance;
pub mod connection;
pub mod crash;
pub mod crdt;
pub mod cycleclock;
pub mod debug_cmd;
pub mod digest;
pub mod doctor;
pub mod errors;
pub mod geo;
pub mod hll;
pub mod hot_cache;
pub mod hotkeys;
pub mod json;
pub mod kafka;
pub mod lakehouse;
#[cfg(feature = "lakehouse-sql")]
pub mod lakehouse_sql;
pub mod log;
pub mod mailbox;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod netsec;
pub mod observability;
pub mod packedhash;
pub mod packedlist;
pub mod packedset;
pub mod packedzset;
pub mod pagestore;
pub mod parquet_export;
pub mod probabilistic;
pub mod pubsub;
pub mod redis_rdb;
pub mod replication;
pub mod resp;
pub mod resp3;
pub mod router;
pub mod s3;
pub mod scripting;
pub mod search;
pub mod server;
pub mod server_stats;
pub mod serverless;
pub mod shard;
pub mod shardset;
pub mod shutdown;
pub mod slowlog;
pub mod smallhash;
pub mod snapshot;
pub mod syscheck;
pub mod table;
pub mod telemetry;
pub mod tiering;
pub mod tls;
pub mod transport;
pub mod vector;
pub mod version;
pub mod xdp;
pub mod zerocopy;
pub mod zindex;

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
