//! Configurable quotas and batch boundaries.
//!
//! No row-count, snapshot-byte, binlog-byte or transaction-size limit is
//! hardcoded. Callers choose quotas per job; `0` for a quota means unlimited
//! (bounded by the shared object store and the job deadline). Chunk targets
//! are flow-control thresholds, not data-loss cutoffs: a single row or
//! transaction may exceed the target and is streamed across multiple objects.

use flowra_plugin_sdk::PluginError;
use serde_json::Value;

use crate::err;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Limits {
    /// Rows per primary-key range when planning shards.
    pub shard_rows: u64,
    /// Upper bound on the number of planned shards.
    pub max_shards: u32,
    /// Concurrent snapshot reader connections and uploads.
    pub parallelism: u32,
    /// Target encoded bytes per immutable data object.
    pub batch_bytes: usize,
    /// Snapshot row quota, 0 = unlimited.
    pub snapshot_max_rows: u64,
    /// Snapshot encoded-byte quota, 0 = unlimited.
    pub snapshot_max_bytes: u64,
    /// Target bytes of committed binlog changes per returned batch.
    pub binlog_batch_bytes: u64,
    /// Target number of changes per returned batch, 0 = unlimited.
    pub binlog_batch_changes: u64,
    /// Largest single encoded row, explicit `row_too_large` above it.
    pub max_row_bytes: usize,
    /// Largest single binlog event accepted, 0 = unlimited.
    pub max_binlog_event_bytes: usize,
    /// Minimum source binlog retention required at preflight.
    pub min_binlog_retention_seconds: u64,
    /// Maximum binlog files considered in one replay window.
    pub max_binlog_files: usize,
    /// Largest single transaction, 0 = unlimited (streamed object chunks).
    pub max_transaction_bytes: u64,
    /// Largest changes in a single transaction, 0 = unlimited.
    pub max_transaction_changes: u64,
    /// Maximum number of object references kept in one handle manifest.
    pub max_manifest_objects: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            shard_rows: 1000,
            max_shards: 4096,
            parallelism: 4,
            batch_bytes: 4 * 1024 * 1024,
            snapshot_max_rows: 0,
            snapshot_max_bytes: 0,
            binlog_batch_bytes: 32 * 1024 * 1024,
            binlog_batch_changes: 100_000,
            max_row_bytes: 16 * 1024 * 1024,
            max_binlog_event_bytes: 0,
            min_binlog_retention_seconds: 3600,
            max_binlog_files: 1024,
            max_transaction_bytes: 0,
            max_transaction_changes: 0,
            max_manifest_objects: 8192,
        }
    }
}

fn integer(
    config: &Value,
    key: &str,
    min: u64,
    max: u64,
    default: u64,
) -> Result<u64, PluginError> {
    let Some(value) = config.get(key) else {
        return Ok(default);
    };
    let Some(number) = value.as_u64() else {
        return Err(PluginError::at("invalid_limits", format!("/config/{key}")));
    };
    if number < min || number > max {
        return Err(PluginError::at("invalid_limits", format!("/config/{key}")));
    }
    Ok(number)
}

impl Limits {
    /// Parse limits from the plugin's validated job config. Missing keys use
    /// the documented defaults; out-of-range values fail closed.
    pub fn from_config(config: &Value) -> Result<Self, PluginError> {
        let default = Self::default();
        Ok(Self {
            shard_rows: integer(config, "shard_rows", 1, 10_000_000, default.shard_rows)?,
            max_shards: integer(config, "max_shards", 1, 65_535, default.max_shards as u64)? as u32,
            parallelism: integer(config, "parallelism", 1, 64, default.parallelism as u64)? as u32,
            batch_bytes: integer(
                config,
                "batch_bytes",
                1024,
                256 * 1024 * 1024,
                default.batch_bytes as u64,
            )? as usize,
            snapshot_max_rows: integer(
                config,
                "snapshot_max_rows",
                0,
                u64::MAX,
                default.snapshot_max_rows,
            )?,
            snapshot_max_bytes: integer(
                config,
                "snapshot_max_bytes",
                0,
                u64::MAX,
                default.snapshot_max_bytes,
            )?,
            binlog_batch_bytes: integer(
                config,
                "binlog_batch_bytes",
                1,
                1024 * 1024 * 1024 * 1024,
                default.binlog_batch_bytes,
            )?,
            binlog_batch_changes: integer(
                config,
                "binlog_batch_changes",
                0,
                u64::MAX,
                default.binlog_batch_changes,
            )?,
            max_row_bytes: integer(
                config,
                "max_row_bytes",
                1024,
                256 * 1024 * 1024,
                default.max_row_bytes as u64,
            )? as usize,
            max_binlog_event_bytes: integer(
                config,
                "max_binlog_event_bytes",
                0,
                u64::MAX,
                default.max_binlog_event_bytes as u64,
            )? as usize,
            min_binlog_retention_seconds: integer(
                config,
                "min_binlog_retention_seconds",
                0,
                365 * 24 * 3600,
                default.min_binlog_retention_seconds,
            )?,
            max_binlog_files: integer(
                config,
                "max_binlog_files",
                1,
                65_535,
                default.max_binlog_files as u64,
            )? as usize,
            max_transaction_bytes: integer(
                config,
                "max_transaction_bytes",
                0,
                u64::MAX,
                default.max_transaction_bytes,
            )?,
            max_transaction_changes: integer(
                config,
                "max_transaction_changes",
                0,
                u64::MAX,
                default.max_transaction_changes,
            )?,
            max_manifest_objects: integer(
                config,
                "max_manifest_objects",
                1,
                65_535,
                default.max_manifest_objects as u64,
            )? as usize,
        })
    }

    pub fn validate(&self) -> Result<(), PluginError> {
        if self.shard_rows == 0
            || self.max_shards == 0
            || self.parallelism == 0
            || self.batch_bytes == 0
            || self.max_binlog_files == 0
            || self.max_manifest_objects == 0
            || self.binlog_batch_bytes == 0
            || self.max_row_bytes == 0
        {
            return Err(err("invalid_limits"));
        }
        Ok(())
    }
}
