//! Plugin catalog, package validation and the bounded WebAssembly runtime.
//!
//! F05 implements pure compute SDK v1 plugins: `source` and `transform`.
//! Manifests, forms and result envelopes are data; reading them never executes
//! plugin code. Execution happens only on a Worker, in a fresh wasmi store or
//! an explicitly authorized source process.

pub(crate) mod import;
mod manifest;
mod native;
mod package;
mod process;
pub(crate) mod responsibility;
mod runtime;
pub(crate) mod runtime_registry;
pub(crate) use process::Execution;
mod store;

pub(crate) use flowra_plugin_sdk::PluginError;
pub use manifest::PluginArtifact;
pub(crate) use manifest::{
    PluginForm, PluginKind, PluginRun, RunPayload, valid_plugin_id, valid_version,
};
pub(crate) use package::Package;
pub(crate) use store::{PluginRecord, PluginStore};

use serde_json::Value;
use std::fs;
use std::path::Path;

/// Largest JSON payload file accepted for one plugin run. The envelope adds a
/// small fixed overhead, so the serialized request stays under the SDK's
/// 32 KiB request limit.
pub(crate) const MAX_PAYLOAD_FILE_BYTES: u64 = 24 * 1024;
/// Bound on a serialized [`PluginRun`] carried in one control order.
pub(crate) const MAX_RUN_BYTES: usize = 32 * 1024;
/// Reserved capability name for bounded plugin jobs.
pub(crate) const PLUGIN_CAPABILITY: &str = "plugin";

pub(crate) fn load_payload(path: &Path) -> Result<RunPayload, PluginError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| PluginError::new("payload_not_found"))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(PluginError::new("invalid_payload"));
    }
    if metadata.len() > MAX_PAYLOAD_FILE_BYTES {
        return Err(PluginError::new("payload_too_large"));
    }
    let bytes = fs::read(path).map_err(|_| PluginError::new("payload_not_found"))?;
    if bytes.len() as u64 > MAX_PAYLOAD_FILE_BYTES {
        return Err(PluginError::new("payload_too_large"));
    }
    let payload: RunPayload =
        serde_json::from_slice(&bytes).map_err(|_| PluginError::new("invalid_payload"))?;
    if payload.config.is_null() {
        return Ok(RunPayload {
            config: Value::Object(Default::default()),
            ..payload
        });
    }
    Ok(payload)
}
