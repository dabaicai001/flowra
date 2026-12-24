//! Rust MySQL 8.0 source connector (P04).
//!
//! The connector keeps all authoritative data in shared services:
//!
//! * rows and transaction changes are streamed into immutable,
//!   content-addressed objects in the configured S3-compatible store;
//! * handles, snapshot plans and cursor metadata are durable runtime records
//!   in the configured PostgreSQL/MySQL metadata store;
//! * credentials are read from the P03 encrypted vault. The connector profile
//!   only carries secret names, endpoints, TLS policy and quotas.
//!
//! It never writes source rows to local SQLite or local files. The native
//! plugin process only exchanges bounded JSON control envelopes.

pub mod binlog;
pub mod limits;
pub mod profile;
pub mod schema;
pub mod source;
pub mod state;
pub mod value;

pub use binlog::build_pool as build_mysql_pool;
pub use binlog::{BinlogPosition, ChangeBatch, ChangeTransaction, RowChange};
pub use limits::Limits;
pub use profile::{ProfileSource, ResolvedProfile, load_profile};
pub use schema::{Column, TableSchema};
pub use source::{Connector, SnapshotResult};
pub use state::{HandleKind, HandleStore, ObjectRef, SnapshotHandle};

use flowra_plugin_sdk::PluginError;

pub const PROTOCOL: &str = "flowra.mysql-source.v1";
pub const HANDLE_SCOPE: &str = "mysql-source.handles";
pub const MAX_CONTROL_RESPONSE_BYTES: usize = 8 * 1024;

pub(crate) fn err(code: &str) -> PluginError {
    PluginError::new(code)
}

pub(crate) fn bounded_message(error: impl std::fmt::Display) -> String {
    let text = error.to_string().replace(['\r', '\n', '\t'], " ");
    text.chars().take(240).collect()
}
