//! build_command's parsers for commands with long argument grammars,
//! one module per command group (as in COMMAND DOCS).

pub(super) mod agent;
pub(super) mod bitmap;
pub(super) mod cluster;
pub(super) mod connection;
pub(super) mod crdt;
pub(super) mod dragonfly;
pub(super) mod geo;
pub(super) mod hash;
pub(super) mod hyperloglog;
pub(super) mod json;
pub(super) mod keys;
pub(super) mod list;
pub(super) mod probabilistic;
pub(super) mod pubsub;
pub(super) mod scripting;
pub(super) mod search;
pub(super) mod server;
pub(super) mod set;
pub(super) mod stream;
pub(super) mod string;
pub(super) mod zset;
