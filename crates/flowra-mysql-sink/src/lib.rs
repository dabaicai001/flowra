//! Rust MySQL 8.0 idempotent batch target connector (P05).
//!
//! The target consumes committed source batch handles from the shared
//! metadata/object stores (never a source Worker's local files), writes the
//! table rows and a same-transaction ledger into the target MySQL database,
//! and rejects stale, out-of-order or schema-breaking retries. Credentials are
//! resolved by the P03 encrypted vault from a Worker-private native profile.

mod model;
mod schema;
pub mod sink;

pub use model::{
    SYNC_FENCE_ENV, SchemaPolicy, TargetFence, output, validate_batch_handle, validate_test_input,
};
pub use sink::MysqlSink;

use flowra_plugin_sdk::PluginError;

/// Native permission declared by the MySQL target plugin manifest.
pub const NATIVE_PERMISSION: &str = "rust-sink-v1";
pub const STATE_TABLE: &str = "_flowra_sink_state";
pub const BATCH_TABLE: &str = "_flowra_sink_batches";
pub const SCHEMA_TABLE: &str = "_flowra_sink_schema";
pub const FENCE_TABLE: &str = "_flowra_sink_fences";

pub(crate) fn err(code: &str) -> PluginError {
    PluginError::new(code)
}

pub(crate) fn at(code: &str, path: &str) -> PluginError {
    PluginError::at(code, path)
}

pub(crate) fn bounded_message(error: impl std::fmt::Display) -> String {
    let text = error.to_string().replace(['\r', '\n', '\t'], " ");
    text.chars().take(240).collect()
}
