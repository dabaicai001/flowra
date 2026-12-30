//! Deterministic handles and first-attempt markers shared by the T05 test
//! source/sink pair. These binaries exist only to exercise the real managed
//! sync/checkpoint path in an isolated local cluster; they are not production
//! connectors and never touch a database.

use flowra_native_sdk::PluginError;
use std::collections::hash_map::DefaultHasher;
use std::fs::OpenOptions;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;

fn hash(seed: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    hasher.finish()
}

pub fn base_handle(snapshot_id: &str, table: &str, rows: u64) -> String {
    stage_handle(snapshot_id, table, rows, 1)
}

pub fn incremental_handle(snapshot_id: &str, table: &str, rows: u64) -> String {
    stage_handle(snapshot_id, table, rows, 2)
}

fn stage_handle(snapshot_id: &str, table: &str, rows: u64, stage: u64) -> String {
    let seed = format!("{snapshot_id}|{table}|{rows}");
    let first = hash(&seed);
    let second = hash(&format!("{seed}|{stage}"));
    format!("{:016x}{:012x}{:04x}", first, second & 0xffff_ffff_ffff, stage)
}

pub fn safe_name(value: &str) -> String {
    value
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') { ch } else { '_' })
        .collect()
}

/// Returns true only on the first call for the marker name. Uses an atomic
/// create-new marker so retries after a failed attempt observe the existing
/// file and proceed, independent of process lifetime.
pub fn first_attempt(state_dir: &str, marker: &str) -> Result<bool, PluginError> {
    if state_dir.is_empty() {
        return Err(PluginError::new("fixture_state_dir_required"));
    }
    let directory = PathBuf::from(state_dir);
    std::fs::create_dir_all(&directory).map_err(|_| PluginError::new("fixture_state_dir_failed"))?;
    let path = directory.join(format!("{}.flag", safe_name(marker)));
    match OpenOptions::new().write(true).create_new(true).open(&path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(_) => Err(PluginError::new("fixture_state_marker_failed")),
    }
}

pub fn parse_table_map(value: &str) -> Vec<(String, String)> {
    value
        .split(',')
        .filter_map(|pair| {
            let (key, table) = pair.trim().split_once('=')?;
            let key = key.trim();
            let table = table.trim();
            (!key.is_empty() && !table.is_empty()).then(|| (key.to_owned(), table.to_owned()))
        })
        .collect()
}
