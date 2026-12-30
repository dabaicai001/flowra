//! F13 persistent sync tasks: five-step wizard state, batch orchestration,
//! progress/lag, pause/resume, guarded calibration and diagnostics.
//!
//! The controller drives sync tasks in short ticks independently of API
//! workers. All data movement still happens in scheduled Worker plugin
//! jobs; this module only submits jobs, records their bounded results and
//! decides the next control step.

use super::server::ApiError;
use super::store::Store;
use crate::console::{Command, Submit};
use crate::dispatch::{PLUGIN, Placement, PlacementMode, Scheduling};
use crate::plugin::RunPayload;
use crate::runtime::{Runtime, unix_ms};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};

mod checkpoint;
mod discovery;
mod ranges;
pub(super) mod retirement;
pub(crate) use checkpoint::verify_sync_order;

pub(super) const MIN_POLL_INTERVAL_MS: u64 = 50;
pub(super) const DEFAULT_POLL_INTERVAL_MS: u64 = MIN_POLL_INTERVAL_MS;
pub(super) const MAX_POLL_INTERVAL_MS: u64 = 60_000;
const MAX_HISTORY: usize = 64;
const MAX_CALIBRATIONS: usize = 16;
const MAX_SYNC_ID_LEN: usize = 32;
const MAX_GROUP_TABLES: usize = 32;
const MAX_GROUP_SYNC_ID_LEN: usize = 27;
const DISCOVER_ALL_TABLES: &str = "*";
fn one_shard() -> u8 {
    1
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SyncStatus {
    Draft,
    Running,
    Pausing,
    Paused,
    Completed,
    Failed,
}

impl SyncStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Draft => "draft",
            Self::Running => "running",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SyncMode {
    SnapshotOnly,
    FullAndIncremental,
}

impl SyncMode {
    fn includes_incremental(self) -> bool {
        matches!(self, Self::FullAndIncremental)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct SyncPluginRef {
    id: String,
    version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Endpoint {
    plugin: SyncPluginRef,
    #[serde(default = "empty_object")]
    config: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ConnectionBinding {
    id: String,
    revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct SyncConnections {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<ConnectionBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target: Option<ConnectionBinding>,
}

fn empty_object() -> Value {
    Value::Object(serde_json::Map::new())
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct MappingState {
    #[serde(default)]
    confirmed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct Checks {
    #[serde(default)]
    generation: u64,
    #[serde(default)]
    connection_key: Option<String>,
    #[serde(default)]
    config_key: Option<String>,
    #[serde(default)]
    source: Option<CheckState>,
    #[serde(default)]
    target: Option<CheckState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tables_cache: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CheckStatus {
    Pending,
    Ok,
    Error,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct CheckError {
    code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckState {
    state: CheckStatus,
    job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wait_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checked_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<CheckError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ActiveStep {
    SourceBase,
    SourceIncremental,
    SinkBase,
    SinkRebase,
    SinkIncremental,
}

impl ActiveStep {
    fn code(self) -> &'static str {
        match self {
            Self::SourceBase => "srcbase",
            Self::SourceIncremental => "srcinc",
            Self::SinkBase => "sinkbase",
            Self::SinkRebase => "sinkreb",
            Self::SinkIncremental => "sinkinc",
        }
    }

    fn is_source(self) -> bool {
        matches!(self, Self::SourceBase | Self::SourceIncremental)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum BatchKind {
    Base,
    Incremental,
    Rebase,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingBatch {
    kind: BatchKind,
    handle: String,
    #[serde(default)]
    parent: Option<String>,
    #[serde(default)]
    changes: u64,
    #[serde(default)]
    transactions: u64,
    #[serde(default)]
    rows: u64,
    #[serde(default)]
    shards: u64,
    #[serde(default)]
    position: Option<Value>,
    source_finished_at_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct AppliedStats {
    #[serde(default)]
    seq: u64,
    #[serde(default)]
    batches: u64,
    #[serde(default)]
    rows: u64,
    #[serde(default)]
    written: u64,
    #[serde(default)]
    deleted: u64,
    #[serde(default)]
    transactions: u64,
    #[serde(default)]
    schema_version: u64,
    #[serde(default)]
    last_handle: Option<String>,
    #[serde(default)]
    last_commit_at_ms: Option<u64>,
    #[serde(default)]
    last_result_seq: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BaseProgress {
    state: String,
    #[serde(default)]
    rows_read: Option<u64>,
    #[serde(default)]
    shards: Option<u64>,
    #[serde(default)]
    transactions: Option<u64>,
    #[serde(default)]
    merged_changes: Option<u64>,
    #[serde(default)]
    completed_at_ms: Option<u64>,
}

impl Default for BaseProgress {
    fn default() -> Self {
        Self {
            state: "pending".into(),
            rows_read: None,
            shards: None,
            transactions: None,
            merged_changes: None,
            completed_at_ms: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct IncrementalStats {
    #[serde(default)]
    batches: u64,
    #[serde(default)]
    transactions: u64,
    #[serde(default)]
    changes: u64,
    #[serde(default)]
    empty_batches: u64,
    #[serde(default)]
    last_batch_changes: u64,
    #[serde(default)]
    last_batch_transactions: u64,
    #[serde(default)]
    last_batch_at_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LagStats {
    #[serde(default)]
    source_commit_ms: Option<u64>,
    #[serde(default)]
    source_to_ack_ms: Option<u64>,
    #[serde(default)]
    source_gap_bytes: Option<u64>,
    #[serde(default)]
    after_ack_gap_bytes: Option<u64>,
    #[serde(default)]
    clock_invalid: bool,
    state: String,
    #[serde(default)]
    backlog_batches: u64,
    #[serde(default)]
    backlog_changes: u64,
    #[serde(default)]
    end_to_end_lag_ms: Option<u64>,
    #[serde(default)]
    last_end_to_end_lag_ms: Option<u64>,
    #[serde(default)]
    measured_at_ms: Option<u64>,
    method: String,
}

impl Default for LagStats {
    fn default() -> Self {
        Self {
            source_commit_ms: None,
            source_to_ack_ms: None,
            source_gap_bytes: None,
            after_ack_gap_bytes: None,
            clock_invalid: false,
            state: "unknown".into(),
            backlog_batches: 0,
            backlog_changes: 0,
            end_to_end_lag_ms: None,
            last_end_to_end_lag_ms: None,
            measured_at_ms: None,
            method: "source_batch_finish_to_target_commit".into(),
        }
    }
}

impl LagStats {
    fn observe_source(&mut self, snapshot: &Value, now: u64) {
        let sample = &snapshot["sourceObservation"];
        self.source_commit_ms = sample["lastCommitUs"]
            .as_u64()
            .filter(|&t| t > 0)
            .map(|t| t / 1000);
        self.clock_invalid = self.source_commit_ms.is_some_and(|t| t > now);
        self.source_to_ack_ms = None;
        let gap = sample["windowBytes"]
            .as_u64()
            .zip(sample["remainingBytes"].as_u64())
            .filter(|(before, after)| before >= after);
        self.source_gap_bytes = gap.map(|(before, _)| before);
        self.after_ack_gap_bytes = gap.map(|(_, after)| after);
        self.measured_at_ms = Some(now);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SyncError {
    code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step: Option<String>,
    at_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CalibrationRecord {
    generation: u64,
    requested_at_ms: u64,
    confirmed_by: String,
    previous_status: String,
    previous_source_handle: Option<String>,
    previous_sink_seq: u64,
    previous_head: Option<String>,
    scope: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SyncRun {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint: Option<checkpoint::Cursor>,
    generation: u64,
    snapshot_id: String,
    attempt: u64,
    active_job_id: Option<String>,
    active_step: Option<ActiveStep>,
    pending: Option<PendingBatch>,
    source_handle: Option<String>,
    applied: AppliedStats,
    base: BaseProgress,
    incremental: IncrementalStats,
    #[serde(default)]
    lag: LagStats,
    source_position: Option<Value>,
    source_finished_at_ms: Option<u64>,
    last_error: Option<SyncError>,
    pause_requested: bool,
    next_poll_at_ms: Option<u64>,
    calibrations: Vec<CalibrationRecord>,
}

impl SyncRun {
    fn initial(sync_id: &str) -> Self {
        Self {
            checkpoint: None,
            generation: 1,
            snapshot_id: format!("{sync_id}-g1"),
            attempt: 0,
            active_job_id: None,
            active_step: None,
            pending: None,
            source_handle: None,
            applied: AppliedStats::default(),
            base: BaseProgress::default(),
            incremental: IncrementalStats::default(),
            lag: LagStats::default(),
            source_position: None,
            source_finished_at_ms: None,
            last_error: None,
            pause_requested: false,
            next_poll_at_ms: None,
            calibrations: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HistoryEntry {
    seq: u64,
    at_ms: u64,
    event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    job_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SyncRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retirement: Option<retirement::State>,
    #[serde(skip)]
    storage_revision: std::cell::Cell<Option<u64>>,
    id: String,
    name: String,
    revision: u64,
    created_at_ms: u64,
    updated_at_ms: u64,
    created_by: String,
    status: SyncStatus,
    mode: SyncMode,
    worker_id: Option<String>,
    source: Option<Endpoint>,
    target: Option<Endpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    connections: Option<SyncConnections>,
    table: Option<String>,
    mapping: MappingState,
    scheduling: Scheduling,
    poll_interval_ms: u64,
    checks: Checks,
    runtime: SyncRun,
    history: Vec<HistoryEntry>,
    #[serde(default)]
    history_seq: u64,
    /// Group parent: tables to synchronize as independent per-table children.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    group_tables: Option<Vec<String>>,
    #[serde(default)]
    auto_include_tables: bool,
    #[serde(default = "one_shard")]
    range_shards: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ranges: Option<ranges::Progress>,
    #[serde(default)]
    require_empty: bool,
    /// Child unit: parent group id. Children are hidden from `syncs.list` but
    /// remain real single-table syncs with their own checkpoints and ledgers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    group_parent: Option<String>,
    /// P07 dynamic placement: let the scheduler choose every eligible Worker
    /// from the persisted pool/labels/placement policy. Legacy and pinned
    /// syncs keep `workerId` as a Required single-Worker constraint.
    #[serde(default)]
    auto_placement: bool,
}

impl SyncRecord {
    fn new(id: &str, identity: &str, now_ms: u64) -> Self {
        let mut record = Self {
            storage_revision: Default::default(),
            retirement: None,
            id: id.to_owned(),
            name: id.to_owned(),
            revision: 0,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            created_by: identity.to_owned(),
            status: SyncStatus::Draft,
            mode: SyncMode::FullAndIncremental,
            worker_id: None,
            source: None,
            target: None,
            connections: None,
            table: None,
            mapping: MappingState::default(),
            scheduling: Scheduling::default(),
            poll_interval_ms: DEFAULT_POLL_INTERVAL_MS,
            checks: Checks::default(),
            runtime: SyncRun::initial(id),
            history: Vec::new(),
            history_seq: 0,
            group_tables: None,
            auto_include_tables: false,
            range_shards: 1,
            ranges: None,
            require_empty: false,
            group_parent: None,
            auto_placement: false,
        };
        record.history_push(now_ms, "created", None, None);
        record
    }

    fn history_push(
        &mut self,
        at_ms: u64,
        event: &str,
        message: Option<String>,
        job_id: Option<&str>,
    ) {
        self.history_seq = self.history_seq.saturating_add(1);
        self.history.push(HistoryEntry {
            seq: self.history_seq,
            at_ms,
            event: event.to_owned(),
            message,
            job_id: job_id.map(str::to_owned),
        });
        if self.history.len() > MAX_HISTORY {
            let overflow = self.history.len() - MAX_HISTORY;
            self.history.drain(0..overflow);
        }
    }
}

// ---------------------------------------------------------------------------
// Persistence
// ---------------------------------------------------------------------------

fn decode_record((value, revision): (Value, Option<u64>)) -> Result<SyncRecord, &'static str> {
    let record: SyncRecord = serde_json::from_value(value).map_err(|_| "sync_store_corrupt")?;
    record.storage_revision.set(revision);
    Ok(record)
}

fn load_record(store: &Store, id: &str) -> Result<Option<SyncRecord>, &'static str> {
    store.sync_record(id)?.map(decode_record).transpose()
}

fn load_all(store: &Store) -> Result<Vec<SyncRecord>, &'static str> {
    store
        .sync_records()?
        .into_iter()
        .map(decode_record)
        .collect()
}

fn store_record(store: &Store, record: &SyncRecord) -> Result<(), &'static str> {
    store_transition(store, record, None)
}

fn store_group(
    store: &Store,
    parent: &SyncRecord,
    children: &[SyncRecord],
) -> Result<(), &'static str> {
    let records = std::iter::once(parent)
        .chain(children)
        .map(|record| {
            serde_json::to_value(record)
                .map(|value| (value, record.storage_revision.get()))
                .map_err(|_| "sync_encode_error")
        })
        .collect::<Result<Vec<_>, _>>()?;
    parent
        .storage_revision
        .set(store.save_sync_group(&records)?);
    Ok(())
}

fn store_transition(
    store: &Store,
    record: &SyncRecord,
    checkpoint: Option<flowra_store::RecordMutation>,
) -> Result<(), &'static str> {
    let value = serde_json::to_value(record).map_err(|_| "sync_encode_error")?;
    let revision = store.save_sync_record(&value, record.storage_revision.get(), checkpoint)?;
    record.storage_revision.set(revision);
    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers and keys
// ---------------------------------------------------------------------------

fn canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            out.push_str(&value.to_string());
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (index, key) in keys.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String((*key).clone()).to_string());
                out.push(':');
                canonical_json(&map[*key], out);
            }
            out.push('}');
        }
    }
}

fn sha256_hex(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn nullable_endpoint(endpoint: &Option<Endpoint>) -> Value {
    match endpoint {
        Some(endpoint) => json!({
            "plugin": {"id": endpoint.plugin.id, "version": endpoint.plugin.version},
            "config": endpoint.config,
        }),
        None => Value::Null,
    }
}

fn connection_key(record: &SyncRecord) -> String {
    let value = json!({
        "workerId": record.worker_id,
        "mode": record.mode,
        "source": nullable_endpoint(&record.source),
        "target": nullable_endpoint(&record.target),
        "connections": record.connections,
    });
    let mut text = String::new();
    canonical_json(&value, &mut text);
    sha256_hex(&text)
}

fn scope_key(record: &SyncRecord) -> String {
    let value = json!({
        "connection": connection_key(record),
        "table": record.table,
    });
    let mut text = String::new();
    canonical_json(&value, &mut text);
    sha256_hex(&text)
}

fn valid_identifier_name(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$'))
}

fn invalid(code: &str, path: &str) -> ApiError {
    ApiError::invalid(code).path(path)
}

fn store_error() -> ApiError {
    ApiError::failed("management_store_error")
}

fn required_field(path: &str) -> ApiError {
    invalid("required_field", path).message("缺少必填字段")
}

// ---------------------------------------------------------------------------
// Mapping comparison
// ---------------------------------------------------------------------------

fn native_length(native: &str) -> Option<u32> {
    let start = native.find('(')? + 1;
    let rest = &native[start..];
    let end = rest.find([',', ')']).unwrap_or(rest.len());
    rest[..end].trim().parse().ok()
}

fn integer_rank(native: &str) -> Option<u8> {
    for (prefix, rank) in [
        ("tinyint", 1),
        ("smallint", 2),
        ("mediumint", 3),
        ("int", 4),
        ("bigint", 5),
    ] {
        if native.starts_with(prefix) {
            return Some(rank);
        }
    }
    None
}

fn type_narrowing(source: &Value, target: &Value) -> bool {
    let source_type = source["type"].as_str().unwrap_or("");
    let target_type = target["type"].as_str().unwrap_or("");
    if source_type != target_type {
        return true;
    }
    let source_native = source["native"].as_str().unwrap_or("").to_ascii_lowercase();
    let target_native = target["native"].as_str().unwrap_or("").to_ascii_lowercase();
    if source_native == target_native {
        return false;
    }
    if source_type == "integer" {
        if let (Some(source_rank), Some(target_rank)) =
            (integer_rank(&source_native), integer_rank(&target_native))
        {
            return target_rank < source_rank;
        }
        return true;
    }
    if source_type == "string" {
        if source_native.starts_with("varchar") || source_native.starts_with("char") {
            if !(target_native.starts_with("varchar") || target_native.starts_with("char")) {
                return true;
            }
            if let (Some(source_len), Some(target_len)) =
                (native_length(&source_native), native_length(&target_native))
            {
                return target_len < source_len;
            }
            return true;
        }
        if source_native.starts_with("decimal") {
            if !target_native.starts_with("decimal") {
                return true;
            }
            if let (Some(source_len), Some(target_len)) =
                (native_length(&source_native), native_length(&target_native))
            {
                return target_len < source_len;
            }
            return true;
        }
        // Date/time families: any native change is treated as incompatible.
        return true;
    }
    true
}

struct MappingAnalysis {
    value: Value,
    blockers: Vec<Value>,
}

fn source_columns(record: &SyncRecord) -> Option<Vec<Value>> {
    if record.checks.config_key.as_deref() != Some(scope_key(record).as_str()) {
        return None;
    }
    let check = record.checks.source.as_ref()?;
    if check.state != CheckStatus::Ok {
        return None;
    }
    let columns = check.result.as_ref()?.get("schema")?.as_array()?;
    if columns.is_empty()
        || columns
            .iter()
            .any(|column| !column.get("name").is_some_and(Value::is_string))
    {
        return None;
    }
    Some(columns.clone())
}

fn target_columns(record: &SyncRecord) -> Option<(bool, Vec<Value>)> {
    if record.checks.config_key.as_deref() != Some(scope_key(record).as_str()) {
        return None;
    }
    let check = record.checks.target.as_ref()?;
    if check.state != CheckStatus::Ok {
        return None;
    }
    let sink = check.result.as_ref()?.get("sink")?;
    let exists = sink.get("tableExists")?.as_bool()?;
    let columns = sink
        .get("columns")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    Some((exists, columns))
}

fn event_target(record: &SyncRecord) -> Option<&Value> {
    record
        .checks
        .target
        .as_ref()?
        .result
        .as_ref()?
        .get("sink")
        .filter(|sink| sink["mappingMode"] == "event-v1")
}

fn mapping_blocker(code: &str, path: &str, message: &str) -> Value {
    json!({"code": code, "path": path, "message": message, "step": "mapping"})
}

fn analyze_mapping(record: &SyncRecord) -> MappingAnalysis {
    let mut blockers = Vec::new();
    if record.table.is_none() {
        return MappingAnalysis {
            value: json!({
                "confirmed": record.mapping.confirmed,
                "status": "unknown",
                "columns": [],
                "extraTargetColumns": [],
                "hasExistingRows": false,
                "targetTableExists": false,
            }),
            blockers,
        };
    }
    let Some(source) = source_columns(record) else {
        blockers.push(mapping_blocker(
            "source_schema_unavailable",
            "/mapping",
            "请先完成连接测试并取得带表名的源端字段。",
        ));
        return MappingAnalysis {
            value: json!({
                "confirmed": record.mapping.confirmed,
                "status": "unknown",
                "columns": [],
                "extraTargetColumns": [],
                "hasExistingRows": false,
                "targetTableExists": false,
            }),
            blockers,
        };
    };
    let Some((target_exists, target)) = target_columns(record) else {
        blockers.push(mapping_blocker(
            "target_schema_unavailable",
            "/mapping",
            "请先完成连接测试并取得目标端表信息。",
        ));
        return MappingAnalysis {
            value: json!({
                "confirmed": record.mapping.confirmed,
                "status": "unknown",
                "columns": [],
                "extraTargetColumns": [],
                "hasExistingRows": false,
                "targetTableExists": false,
            }),
            blockers,
        };
    };
    let source_check = record
        .checks
        .source
        .as_ref()
        .and_then(|c| c.result.as_ref());
    let feed = source_check.filter(|r| r["preflight"]["kind"] == "ordered-feed-v1");
    let target = if let Some(sink) = event_target(record) {
        let compatible = match feed {
            Some(r) => {
                sink["sourceContract"] == "ordered-feed-v1"
                    && r["ownerSync"] == record.id
                    && r["feedId"].is_string()
                    && sink["feedId"] == r["feedId"]
            }
            None => {
                sink["sourceContract"] == "snapshot-log-v1"
                    && source_check.is_some_and(|r| r["stageVersion"] == 1)
            }
        };
        if !compatible
            || !target_exists
            || sink["ownerSync"] != record.id
            || sink["connected"] != true
            || record.group_tables.is_some()
            || record.group_parent.is_some()
            || record.auto_include_tables
            || record.require_empty
        {
            blockers.push(mapping_blocker(
                "event_source_mismatch",
                "/target",
                "请选择匹配的单表事件源与目标，核对两端流标识。",
            ));
        }
        // Event sinks carry the source row verbatim. They have no target table DDL.
        source.clone()
    } else {
        if feed.is_some() {
            blockers.push(mapping_blocker(
                "event_target_required",
                "/target",
                "该变更流要求匹配的事件目标。",
            ));
        }
        target
    };
    let has_existing_rows = record
        .checks
        .target
        .as_ref()
        .and_then(|check| check.result.as_ref())
        .and_then(|result| result.get("sink"))
        .and_then(|sink| sink.get("hasExistingRows"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let ledger_exists = record
        .checks
        .target
        .as_ref()
        .and_then(|check| check.result.as_ref())
        .and_then(|result| result.get("sink"))
        .and_then(|sink| sink.get("ledger"))
        .is_some_and(|ledger| !ledger.is_null());
    if ledger_exists {
        blockers.push(mapping_blocker(
            "target_ledger_exists",
            "/target/config/profile",
            "目标表已有 Flowra 同步账本；请打开原同步任务继续或校准，或先备份并显式清理 _flowra_sink_* 后再新建任务。",
        ));
    }
    if !target_exists {
        blockers.push(mapping_blocker(
            "target_table_missing",
            "/target/config/profile",
            "目标表不存在；请先在目标库创建与源表一致的表，然后重新测试。",
        ));
    }
    let source_names: BTreeSet<&str> = source
        .iter()
        .filter_map(|column| column["name"].as_str())
        .collect();
    let extra: Vec<&str> = target
        .iter()
        .filter_map(|column| column["name"].as_str())
        .filter(|name| !source_names.contains(name))
        .collect();
    if target_exists && !extra.is_empty() {
        blockers.push(mapping_blocker(
            "target_extra_columns",
            "/target/config/profile",
            &format!(
                "目标表含源端没有的列：{}。首建任务要求列一致，请先处理目标结构。",
                extra.join(", ")
            ),
        ));
    }
    let mut rows = Vec::new();
    let mut matched = 0usize;
    for source_column in &source {
        let name = source_column["name"].as_str().unwrap_or("");
        let target_column = target
            .iter()
            .find(|column| column["name"].as_str() == Some(name));
        let (status, narrowing, message) = match target_column {
            None => (
                "missing_target",
                false,
                Some(format!("目标表缺少列 {name}。")),
            ),
            Some(target_column) => {
                let narrowing = type_narrowing(source_column, target_column);
                let same_type = source_column["type"] == target_column["type"];
                let same_native = source_column["native"]
                    .as_str()
                    .map(str::to_ascii_lowercase)
                    == target_column["native"]
                        .as_str()
                        .map(str::to_ascii_lowercase);
                let same_nullable = source_column["nullable"] == target_column["nullable"];
                let same_primary = source_column["primary"] == target_column["primary"];
                if narrowing {
                    (
                        "type_narrowing",
                        true,
                        Some(format!(
                            "目标列 {name} 的类型或长度收窄：{} → {}。",
                            source_column["native"].as_str().unwrap_or("?"),
                            target_column["native"].as_str().unwrap_or("?")
                        )),
                    )
                } else if !(same_type && same_native && same_nullable && same_primary) {
                    (
                        "changed",
                        false,
                        Some(format!(
                            "目标列 {name} 与源列的可空性、主键或类型定义不一致。"
                        )),
                    )
                } else {
                    ("matched", false, None)
                }
            }
        };
        if status == "matched" {
            matched += 1;
        } else {
            let code = match status {
                "missing_target" => "target_column_missing",
                "type_narrowing" => "target_column_narrowed",
                _ => "target_column_changed",
            };
            blockers.push(mapping_blocker(
                code,
                &format!("/mapping/columns/{name}"),
                message.as_deref().unwrap_or("目标列与源列不一致。"),
            ));
        }
        rows.push(json!({
            "name": name,
            "source": source_column,
            "target": target_column,
            "status": status,
            "typeNarrowing": narrowing,
            "message": message,
        }));
    }
    let source_primary: Vec<&str> = source
        .iter()
        .filter(|column| column["primary"].as_bool() == Some(true))
        .filter_map(|column| column["name"].as_str())
        .collect();
    let target_primary: Vec<&str> = target
        .iter()
        .filter(|column| column["primary"].as_bool() == Some(true))
        .filter_map(|column| column["name"].as_str())
        .collect();
    if target_exists && !target_primary.is_empty() && source_primary != target_primary {
        blockers.push(mapping_blocker(
            "primary_key_mismatch",
            "/mapping",
            &format!(
                "主键不一致：源端 {}，目标端 {}。",
                source_primary.join(","),
                target_primary.join(",")
            ),
        ));
    }
    let mismatch = blockers
        .iter()
        .any(|blocker| blocker["code"].as_str() != Some("source_schema_unavailable"));
    let status = if !target_exists || mismatch {
        "mismatch"
    } else {
        "matched"
    };
    MappingAnalysis {
        value: json!({
            "confirmed": record.mapping.confirmed,
            "status": status,
            "matchedColumns": matched,
            "sourceColumns": source.len(),
            "columns": rows,
            "extraTargetColumns": extra,
            "hasExistingRows": has_existing_rows,
            "ledgerExists": ledger_exists,
            "targetTableExists": target_exists,
            "plannedDdl": [],
            "limitations": {
                "renameTargetTable": false,
                "masking": false,
                "createTargetTable": false
            }
        }),
        blockers,
    }
}

// ---------------------------------------------------------------------------
// Wizard view
// ---------------------------------------------------------------------------

fn check_ok(check: &Option<CheckState>) -> bool {
    check
        .as_ref()
        .is_some_and(|check| check.state == CheckStatus::Ok)
}

fn check_error_blocker(
    side: &str,
    check: &Option<CheckState>,
    step: &str,
    blockers: &mut Vec<Value>,
) {
    let Some(check) = check else {
        return;
    };
    match check.state {
        CheckStatus::Pending => blockers.push(json!({
            "code": "check_running",
            "path": format!("/{side}"),
            "message": format!("{}连接测试仍在执行。", if side == "source" { "源端" } else { "目标端" }),
            "step": step,
        })),
        CheckStatus::Error => {
            let error = check.error.clone().unwrap_or_default();
            blockers.push(json!({
                "code": error.code,
                "path": error.path.map(|path| format!("/{side}{path}")).unwrap_or_else(|| format!("/{side}")),
                "message": error.message.unwrap_or_else(|| "连接测试失败。".into()),
                "step": step,
            }));
        }
        CheckStatus::Ok => {}
    }
}

fn wizard_view(record: &SyncRecord) -> Value {
    let conn_key = connection_key(record);
    let scope_key = scope_key(record);
    let conn_ok = record.checks.connection_key.as_deref() == Some(conn_key.as_str());
    let scope_ok = conn_ok && record.checks.config_key.as_deref() == Some(scope_key.as_str());
    let mut blockers: Vec<Value> = Vec::new();
    if record.worker_id.is_none() && !record.auto_placement {
        blockers.push(json!({"code": "worker_required", "path": "/workerId", "message": "请选择承载同步的唯一 Worker。", "step": "connections"}));
    }
    if record.source.is_none() {
        blockers.push(json!({"code": "source_required", "path": "/source", "message": "请选择源插件。", "step": "connections"}));
    }
    if record.target.is_none() {
        blockers.push(json!({"code": "target_required", "path": "/target", "message": "请选择目标插件。", "step": "connections"}));
    }
    let ready_conn_fields = (record.worker_id.is_some() || record.auto_placement)
        && record.source.is_some()
        && record.target.is_some();
    let source_table_error = record.table.is_some()
        && record.checks.source.as_ref().is_some_and(|check| {
            check.state == CheckStatus::Error
                && check
                    .error
                    .as_ref()
                    .and_then(|error| error.path.as_deref())
                    .is_some_and(|path| path == "/config/table" || path.ends_with("/table"))
        });
    if ready_conn_fields && !conn_ok {
        blockers.push(json!({"code": "connection_test_required", "path": "/checks", "message": "请测试源端和目标端连接。", "step": "connections"}));
    } else if ready_conn_fields {
        if !source_table_error {
            check_error_blocker(
                "source",
                &record.checks.source,
                "connections",
                &mut blockers,
            );
        }
        check_error_blocker(
            "target",
            &record.checks.target,
            "connections",
            &mut blockers,
        );
    }
    let s1 = ready_conn_fields
        && conn_ok
        && (check_ok(&record.checks.source) || source_table_error)
        && check_ok(&record.checks.target);

    let table_ready = record.table.as_deref().is_some_and(valid_identifier_name);
    if s1 && !table_ready {
        blockers.push(json!({"code": "table_required", "path": "/table", "message": "请选择要同步的表。", "step": "tables"}));
    }
    if s1 && table_ready && !scope_ok {
        blockers.push(json!({"code": "table_check_required", "path": "/checks", "message": "表已更改，请重新测试以读取源表字段和目标表结构。", "step": "tables"}));
    }
    if s1 && table_ready && scope_ok {
        check_error_blocker("source", &record.checks.source, "tables", &mut blockers);
        check_error_blocker("target", &record.checks.target, "tables", &mut blockers);
    }
    let s2 = s1
        && table_ready
        && scope_ok
        && record
            .checks
            .source
            .as_ref()
            .and_then(|check| check.result.as_ref())
            .and_then(|result| result.get("schema"))
            .and_then(Value::as_array)
            .is_some_and(|columns| !columns.is_empty())
        && check_ok(&record.checks.source)
        && check_ok(&record.checks.target);

    let mut s3 = s2;
    let feed = record
        .checks
        .source
        .as_ref()
        .and_then(|c| c.result.as_ref())
        .and_then(|r| r.get("preflight"))
        .filter(|p| p["kind"] == "ordered-feed-v1");
    if let Some(p) = feed.filter(|_| s2) {
        if !record.mode.includes_incremental()
            || p["valid"] != true
            || p["floor"] != 0
            || p["generation"] != 1
            || p["next"].as_u64().is_none()
        {
            s3 = false;
            blockers.push(json!({"code":"feed_not_ready","path":"/mode","message":"分页快照要求全量加增量、有效的初始代次和完整起点。","step":"mode"}));
        }
    } else if s2 && record.mode.includes_incremental() {
        let preflight = record
            .checks
            .source
            .as_ref()
            .and_then(|check| check.result.as_ref())
            .and_then(|result| result.get("preflight"));
        let ready = preflight.is_some_and(|preflight| {
            preflight["rowImage"].as_str() == Some("FULL")
                && preflight["rowMetadata"].as_str() == Some("FULL")
                && preflight["checksum"].as_str() == Some("CRC32")
                && preflight["retentionSeconds"]
                    .as_u64()
                    .is_some_and(|value| value >= 3600)
        });
        if !ready {
            s3 = false;
            blockers.push(json!({"code": "incremental_not_ready", "path": "/mode", "message": "实时增量需要 MySQL ROW/FULL 行镜像、FULL 行元数据、CRC32 校验和至少 3600 秒日志保留；请修复后重新测试，或改为仅快照。", "step": "mode"}));
        }
    }
    let mapping = analyze_mapping(record);
    if s3 {
        blockers.extend(mapping.blockers.clone());
    }
    let mapping_matched = mapping.value["status"].as_str() == Some("matched");
    if s3 && mapping_matched && !record.mapping.confirmed {
        blockers.push(json!({"code": "mapping_unconfirmed", "path": "/mapping/confirmed", "message": "请检查字段映射并确认。", "step": "mapping"}));
    }
    let s4 = s3 && mapping_matched && record.mapping.confirmed && mapping.blockers.is_empty();
    let ready = s4 && blockers.is_empty();
    let current = if record.status != SyncStatus::Draft {
        5
    } else if !s1 {
        1
    } else if !s2 {
        2
    } else if !s3 {
        3
    } else if !s4 {
        4
    } else {
        5
    };
    let titles = ["连接", "选表", "方式", "映射", "确认"];
    let keys = ["connections", "tables", "mode", "mapping", "confirm"];
    let completed = [s1, s2, s3, s4, record.status != SyncStatus::Draft];
    let mut steps = Vec::new();
    for (index, title) in titles.iter().enumerate() {
        let status = if completed[index] {
            "completed"
        } else if current == index + 1 {
            "current"
        } else {
            "pending"
        };
        steps.push(json!({
            "index": index + 1,
            "key": keys[index],
            "title": title,
            "status": status,
            "blockers": blockers.iter().filter(|b| b["step"].as_str() == Some(keys[index])).cloned().collect::<Vec<_>>(),
        }));
    }
    json!({
        "currentStep": current,
        "readyToStart": ready,
        "steps": steps,
        "blockers": blockers,
        "checksCurrent": conn_ok,
        "scopeCurrent": scope_ok,
    })
}

// ---------------------------------------------------------------------------
// Progress, lag and diagnostics views
// ---------------------------------------------------------------------------

fn phase_of(record: &SyncRecord) -> &'static str {
    match record.status {
        SyncStatus::Draft => "draft",
        SyncStatus::Paused => "paused",
        SyncStatus::Completed => "completed",
        SyncStatus::Failed => "failed",
        SyncStatus::Pausing => "pausing",
        SyncStatus::Running => {
            let run = &record.runtime;
            if let Some(step) = run.active_step {
                return match step {
                    ActiveStep::SourceBase | ActiveStep::SinkBase => "snapshot",
                    ActiveStep::SinkRebase => "reconcile",
                    ActiveStep::SourceIncremental | ActiveStep::SinkIncremental => "incremental",
                };
            }
            if run.pending.is_some() {
                "apply"
            } else if run.base.state == "pending" {
                "snapshot"
            } else {
                "idle"
            }
        }
    }
}

fn progress_view(record: &SyncRecord) -> Value {
    let run = &record.runtime;
    let incremental_state = if !record.mode.includes_incremental() {
        "disabled"
    } else if run
        .pending
        .as_ref()
        .is_some_and(|pending| pending.kind == BatchKind::Incremental && pending.changes > 0)
    {
        "catching_up"
    } else if run.active_step == Some(ActiveStep::SourceIncremental) {
        "polling"
    } else {
        "idle"
    };
    let applied = &run.applied;
    json!({
        "phase": phase_of(record),
        "checkpoint": run.checkpoint,
        "activeStep": run.active_step,
        "ranges": record.ranges,
        "activeJobId": run.active_job_id,
        "pending": run.pending,
        "generation": run.generation,
        "base": {
            "state": run.base.state,
            "rowsRead": run.base.rows_read,
            "shards": run.base.shards,
            "transactions": run.base.transactions,
            "mergedChanges": run.base.merged_changes,
            "completedAtMs": run.base.completed_at_ms,
            "estimated": false,
            "progressKind": "measured-after-batch",
        },
        "incremental": {
            "state": incremental_state,
            "batches": run.incremental.batches,
            "transactions": run.incremental.transactions,
            "changes": run.incremental.changes,
            "emptyBatches": run.incremental.empty_batches,
            "lastBatchChanges": run.incremental.last_batch_changes,
            "lastBatchTransactions": run.incremental.last_batch_transactions,
            "lastBatchAtMs": run.incremental.last_batch_at_ms,
        },
        "applied": {
            "seq": applied.seq,
            "batches": applied.batches,
            "rows": applied.rows,
            "written": applied.written,
            "deleted": applied.deleted,
            "transactions": applied.transactions,
            "schemaVersion": applied.schema_version,
            "lastHandle": applied.last_handle,
            "lastCommitAtMs": applied.last_commit_at_ms,
        },
        "source": {
            "snapshotId": run.snapshot_id,
            "handle": run.source_handle,
            "position": run.source_position,
            "finishedAtMs": run.source_finished_at_ms,
            "pollIntervalMs": record.poll_interval_ms,
            "nextPollAtMs": run.next_poll_at_ms,
        },
        "lag": run.lag_state(),
        "pauseRequested": run.pause_requested,
        "lastError": run.last_error,
        "calibrationCount": run.calibrations.len(),
    })
}

impl SyncRun {
    fn lag_state(&self) -> LagStats {
        let mut lag = self.lag.clone();
        if let Some(pending) = &self.pending
            && pending.kind == BatchKind::Incremental
        {
            lag.state = "catching_up".into();
            lag.backlog_batches = 1;
            lag.backlog_changes = pending.changes;
            lag.end_to_end_lag_ms = None;
        }
        lag
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LiveJob {
    #[serde(default)]
    job_id: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    blocked: Option<Value>,
    #[serde(default)]
    waited_ms: Option<u64>,
    #[serde(default)]
    assignments: Option<Value>,
}

fn active_job_view(runtime: &Runtime, record: &SyncRecord) -> Option<LiveJob> {
    let job_id = record.runtime.active_job_id.clone()?;
    let event = runtime.execute(Command::Status(job_id.clone())).ok()?;
    if event["event"] != "job" {
        return Some(LiveJob {
            job_id: Some(job_id),
            state: Some("missing".into()),
            ..LiveJob::default()
        });
    }
    Some(LiveJob {
        job_id: Some(job_id),
        state: event["state"].as_str().map(str::to_owned),
        reason: event["reason"].as_str().map(str::to_owned),
        blocked: event.get("blocked").cloned(),
        waited_ms: event["waitedMs"].as_u64(),
        assignments: event.get("assignments").cloned(),
    })
}

fn issue(code: &str, severity: &str, message: &str, path: Option<&str>, actions: Value) -> Value {
    json!({
        "code": code,
        "severity": severity,
        "message": message,
        "path": path,
        "actions": actions,
    })
}

fn last_valid(record: &SyncRecord) -> Value {
    json!({
        "handle": record.runtime.applied.last_handle,
        "sourceHandle": record.runtime.source_handle,
        "lastAppliedSeq": record.runtime.applied.seq,
        "lastAppliedAtMs": record.runtime.applied.last_commit_at_ms,
        "sourcePosition": record.runtime.source_position,
        "schemaVersion": record.runtime.applied.schema_version,
    })
}

fn diagnostics_view(runtime: &Runtime, record: &SyncRecord) -> Value {
    let now = unix_ms();
    if let Some(state) = record.retirement {
        return json!({
            "syncId":record.id, "generatedAtMs":now,"status":state,
            "summary":"写入已停止。恢复前请在主任务上预览并确认接管，原目标和恢复点仍保留。",
            "issues":[],"live":null,"lastValid":last_valid(record)
        });
    }
    let live = active_job_view(runtime, record);
    let mut issues: Vec<Value> = Vec::new();
    let mut status = "ok";
    match record.status {
        SyncStatus::Draft => {
            status = "incomplete";
            let wizard = wizard_view(record);
            for blocker in wizard["blockers"].as_array().cloned().unwrap_or_default() {
                issues.push(issue(
                    blocker["code"].as_str().unwrap_or("wizard_incomplete"),
                    "info",
                    blocker["message"].as_str().unwrap_or("同步向导尚未完成。"),
                    blocker["path"].as_str(),
                    json!([{"id": "complete_wizard", "title": "回到同步向导补全此步骤"}]),
                ));
            }
            if issues.is_empty() {
                issues.push(issue(
                    "ready_to_start",
                    "info",
                    "向导已就绪，确认后即可启动同步。",
                    None,
                    json!([{"id": "start", "title": "启动同步"}]),
                ));
            }
        }
        SyncStatus::Running | SyncStatus::Pausing => {
            if let Some(live) = &live {
                if live.state.as_deref() == Some("Pending") {
                    status = "waiting";
                    let reason = live.reason.as_deref().unwrap_or("pending");
                    let side = record
                        .runtime
                        .active_step
                        .filter(|step| step.is_source())
                        .map_or("target", |_| "source");
                    let (code, message) = match reason {
                        "plugin_unavailable" => (
                            "plugin_unavailable",
                            "指定 Worker 尚未注册所需插件版本或摘要；请安装、启用并重载对应 Worker。",
                        ),
                        "no_available_worker" | "offline" => (
                            "worker_unavailable",
                            "指定 Worker 不在线，同步保持等待；不会自动改用其他节点。",
                        ),
                        "insufficient_resources" => (
                            "insufficient_resources",
                            "指定 Worker 当前可用资源不足以容纳该同步作业。",
                        ),
                        "outside_selection" => (
                            "outside_selection",
                            "候选 Worker 不在作业指定的节点范围内。",
                        ),
                        "queue_full" => ("queue_full", "调度队列已满，作业保持等待。"),
                        _ => ("job_pending", "同步作业正在等待调度，请查看等待原因。"),
                    };
                    issues.push(issue(
                        code,
                        "warning",
                        message,
                        Some(if side == "source" {
                            "/source/plugin"
                        } else {
                            "/target/plugin"
                        }),
                        json!([
                            {"id": "wait", "title": "等待 Worker 恢复后重新调度"},
                            {"id": "check_worker", "title": "核对 Worker 在线状态、插件注册与资源"},
                            {"id": "inspect_job", "title": "查看同步子作业详情", "jobId": live.job_id}
                        ]),
                    ));
                } else if live.state.as_deref() == Some("missing") {
                    status = "waiting";
                    issues.push(issue(
                        "job_missing",
                        "warning",
                        "同步记录引用的调度作业不存在，下一次轮询会重新提交同一批次步骤。",
                        None,
                        json!([{"id": "wait", "title": "等待自动重试"}]),
                    ));
                }
            }
            if record.status == SyncStatus::Pausing {
                status = if status == "ok" { "pausing" } else { status };
                issues.push(issue(
                    "pause_pending",
                    "info",
                    "已请求暂停，正在等待当前批次在目标端提交完成后再进入暂停状态。",
                    None,
                    json!([{"id": "wait", "title": "等待当前批次完成"}]),
                ));
            }
        }
        SyncStatus::Paused => {
            status = "paused";
            issues.push(issue(
                "paused",
                "info",
                "同步已在批次边界暂停；恢复会从最后已提交的源句柄继续，不会跳过源变更。",
                None,
                json!([
                    {"id": "resume", "title": "恢复同步"},
                    {"id": "calibrate", "title": "预览并确认重新校准（重建基线）"}
                ]),
            ));
        }
        SyncStatus::Completed => {
            status = "ok";
            issues.push(issue(
                "completed",
                "info",
                "仅快照同步已完成，目标端已经写入全量基线。",
                None,
                json!([]),
            ));
        }
        SyncStatus::Failed => {
            status = "error";
            let error = record.runtime.last_error.clone();
            let code = error
                .as_ref()
                .map(|error| error.code.as_str())
                .unwrap_or("sync_failed");
            let path = error.as_ref().and_then(|error| error.path.clone());
            let job_id = error.as_ref().and_then(|error| error.job_id.clone());
            let table = record.table.as_deref().unwrap_or("所选表");
            let position = record
                .runtime
                .source_position
                .as_ref()
                .map(|position| {
                    format!(
                        "{}:{}",
                        position["file"].as_str().unwrap_or("?"),
                        position["offset"].as_u64().unwrap_or(0)
                    )
                })
                .unwrap_or_else(|| "尚未取得".into());
            let (message, actions) = match code {
                _ if record.runtime.checkpoint.is_some() && record.runtime.pending.is_some() => (
                    format!("已持久化提交决议，目标确认未完成（{code}）。保留原批次，禁止校准。"),
                    json!([
                        {"id":"inspect_job","title":"检查目标作业和共享批次","jobId":job_id},
                        {"id":"resume","title":"修复后按原决议重试"}
                    ]),
                ),
                "staging_quota_exceeded" => (
                    format!(
                        "共享暂存配额已满。已保留 {position}，请检查回收日志、恢复点与保留窗口，释放容量或扩容后重试。"
                    ),
                    json!([{"id":"resume","title":"扩容后从原位点重试"}]),
                ),
                "snapshot_lock_timeout" => (
                    "快照等待全局读锁超过 5 秒。请检查旧读会话和长事务，等待释放后重试。".into(),
                    json!([{"id":"resume","title":"从原确认状态重试"}]),
                ),
                "stale_assignment"
                | "stale_sync_assignment"
                | "stale_generation"
                | "sink_fence_owner_mismatch"
                | "assignment_unavailable"
                | "assignment_expired"
                | "invalid_assignment" => (
                    format!(
                        "Worker 无法确认当前分配或目标栅栏已推进到更新代次（{code}）。请核对作业代次、节点会话、目标账本和共享存储，确认旧执行已停止。"
                    ),
                    json!([
                        {"id":"inspect_job","title":"检查来源作业与节点会话","jobId":job_id},
                        {"id":"resume","title":"修复后重试"}
                    ]),
                ),
                "binlog_gap" => (
                    format!(
                        "源 binlog 日志已过期或缺失，受影响表 {table}；最后有效源位置 {position}。同步没有跳到最新位点，也没有继续写入。"
                    ),
                    json!([
                        {"id": "inspect_source_logs", "title": "核对源端 binlog 保留策略、清空原因与最后有效位点"},
                        {"id": "calibrate", "title": "预览并确认重新校准：重读源表当前快照、覆盖目标键并删除目标多余行"},
                        {"id": "inspect_job", "title": "查看失败的源批次作业", "jobId": job_id}
                    ]),
                ),
                "schema_change_blocked" => (
                    format!(
                        "目标表结构变化被阻止，受影响表 {table}。{}",
                        error
                            .as_ref()
                            .and_then(|error| error.message.clone())
                            .unwrap_or_default()
                    ),
                    json!([
                        {"id": "inspect_target_schema", "title": "核对目标表结构变化分类（删列、类型变化、主键变化等）"},
                        {"id": "resolve_schema", "title": "修复目标结构或改用显式策略后再重试"},
                        {"id": "inspect_job", "title": "查看失败的目标批次作业", "jobId": job_id}
                    ]),
                ),
                "invalid_cdc_cursor"
                | "cdc_cursor_missing"
                | "cdc_cursor_corrupt"
                | "cdc_cursor_mismatch"
                | "plan_mismatch"
                | "plan_corrupt"
                | "source_stage_missing"
                | "source_batch_missing"
                | "source_batch_corrupt"
                | "source_plan_corrupt"
                | "source_schema_missing" => (
                    format!(
                        "源暂存句柄、计划或列契约不可用（{code}），受影响表 {table}；最后有效源位置 {position}。"
                    ),
                    json!([
                        {"id": "inspect_stage", "title": "核对 Worker 暂存目录、备份与原句柄"},
                        {"id": "calibrate", "title": "修复暂存后预览并确认重新校准（重建基线）"},
                        {"id": "inspect_job", "title": "查看失败的源批次作业", "jobId": job_id}
                    ]),
                ),
                "permission_denied"
                | "authentication_failed"
                | "profile_unavailable"
                | "replication_grants_required" => (
                    format!("连接权限或配置不可用（{code}），受影响表 {table}。"),
                    json!([
                        {"id": "check_connection", "title": "核对 Worker 私有连接别名、账号权限与授权文件"},
                        {"id": "inspect_job", "title": "查看失败子作业详情", "jobId": job_id},
                        {"id": "calibrate", "title": "修复后预览并确认重新校准"}
                    ]),
                ),
                "schema_mismatch"
                | "target_table_missing"
                | "target_engine_unsupported"
                | "target_schema_unsupported" => (
                    format!("目标端结构不可写（{code}），受影响表 {table}。"),
                    json!([
                        {"id": "inspect_target_schema", "title": "核对目标表是否存在、为 InnoDB 且列与源一致"},
                        {"id": "calibrate", "title": "修复目标结构后预览并确认重新校准"},
                        {"id": "inspect_job", "title": "查看失败的目标批次作业", "jobId": job_id}
                    ]),
                ),
                _ => (
                    format!(
                        "同步子作业失败（{code}），受影响表 {table}；最后有效源位置 {position}。"
                    ),
                    json!([
                        {"id": "inspect_job", "title": "查看失败子作业与错误详情", "jobId": job_id},
                        {"id": "calibrate", "title": "确认修复后可预览并重新校准（重建基线）"}
                    ]),
                ),
            };
            issues.push(issue(code, "error", &message, path.as_deref(), actions));
        }
    }
    let summary = match status {
        "ok" => "同步状态正常",
        "waiting" => "同步等待资源或插件",
        "pausing" => "正在等待安全暂停点",
        "paused" => "同步已暂停",
        "incomplete" => "同步向导尚未完成",
        "error" => "同步失败，需要处理",
        _ => "同步状态",
    };
    json!({
        "syncId": record.id,
        "generatedAtMs": now,
        "status": status,
        "summary": summary,
        "issues": issues,
        "live": live,
        "lastValid": last_valid(record),
    })
}

fn record_value(runtime: &Runtime, record: &SyncRecord) -> Value {
    let mut value = serde_json::to_value(record).unwrap_or_else(|_| json!({}));
    if let Some(object) = value.as_object_mut() {
        object.remove("runtime");
        object.insert("mapping".into(), analyze_mapping(record).value);
        object.insert("calibrations".into(), json!(record.runtime.calibrations));
        object.insert("wizard".into(), wizard_view(record));
        object.insert("progress".into(), progress_view(record));
        object.insert("diagnostics".into(), diagnostics_view(runtime, record));
        object.insert(
            "scheduling".into(),
            serde_json::to_value(effective_scheduling(record)).unwrap_or(Value::Null),
        );
    }
    value
}

fn summary_value(runtime: &Runtime, record: &SyncRecord) -> Value {
    let progress = progress_view(record);
    let diagnostics = diagnostics_view(runtime, record);
    json!({
        "id": record.id,
        "name": record.name,
        "revision": record.revision,
        "status": record.status,
        "retirement":record.retirement,
        "mode": record.mode,
        "workerId": record.worker_id,
        "table": record.table,
        "source": record.source.as_ref().map(|endpoint| json!({
            "plugin": {"id": endpoint.plugin.id, "version": endpoint.plugin.version}
        })),
        "target": record.target.as_ref().map(|endpoint| json!({
            "plugin": {"id": endpoint.plugin.id, "version": endpoint.plugin.version}
        })),
        "phase": progress["phase"],
        "checkpointId": progress["checkpoint"]["checkpointId"],
        "pendingOutput": progress["checkpoint"]["pendingOutput"].as_bool().unwrap_or(false),
        "appliedSeq": progress["applied"]["seq"],
        "appliedRows": progress["applied"]["rows"],
        "incrementalChanges": progress["incremental"]["changes"],
        "lag": {
            "state": progress["lag"]["state"],
            "backlogChanges": progress["lag"]["backlogChanges"],
            "endToEndLagMs": progress["lag"]["endToEndLagMs"],
        },
        "diagnosticStatus": diagnostics["status"],
        "createdAtMs": record.created_at_ms,
        "updatedAtMs": record.updated_at_ms,
    })
}

fn effective_scheduling(record: &SyncRecord) -> Scheduling {
    let mut scheduling = record.scheduling.clone();
    if let Some(worker) = record.worker_id.as_deref() {
        scheduling.placement = Placement {
            mode: PlacementMode::Required,
            worker_ids: vec![worker.to_owned()],
            labels: BTreeMap::new(),
        };
    }
    scheduling
}

// ---------------------------------------------------------------------------
// Public read API
// ---------------------------------------------------------------------------

pub(crate) fn list(
    runtime: &Runtime,
    store: &Store,
    filter: &BTreeMap<String, String>,
    limit: usize,
    offset: usize,
) -> Result<Value, ApiError> {
    let records = load_all(store).map_err(|_| store_error())?;
    let items: Vec<Value> = records
        .iter()
        .filter(|record| {
            if record.group_parent.is_some() {
                return false;
            }
            filter.iter().all(|(key, value)| match key.as_str() {
                "status" => record.status.as_str() == value,
                "mode" => {
                    let mode = match record.mode {
                        SyncMode::SnapshotOnly => "snapshot_only",
                        SyncMode::FullAndIncremental => "full_and_incremental",
                    };
                    mode == value
                }
                _ => false,
            })
        })
        .map(|record| {
            let mut summary = summary_value(runtime, record);
            if record.group_tables.is_some() {
                let children: Vec<&SyncRecord> = records
                    .iter()
                    .filter(|child| child.group_parent.as_deref() == Some(record.id.as_str()))
                    .collect();
                summary["group"] = group_summary_value(&children);
            }
            summary
        })
        .collect();
    let total = items.len();
    let start = offset.min(total);
    let end = (start + limit).min(total);
    let page = items[start..end].to_vec();
    let next = (end < total).then(|| (offset + limit).to_string());
    Ok(json!({"items": page, "nextCursor": next, "hasMore": next.is_some()}))
}

pub(super) fn observation(store: &Store, id: &str) -> Result<Value, ApiError> {
    let record = load_record(store, id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("resource_not_found"))?;
    if record.group_tables.is_some() {
        return Err(ApiError::invalid("sync_member_required"));
    }
    Ok(json!({"revision":record.revision, "status":record.status,
        "progress":progress_view(&record), "lifecycle":store.lifecycle(id).map_err(|_| store_error())?}))
}

/// Bounded metadata used by the job trace and job list. Never includes
/// endpoint configuration or credentials.
pub(super) fn lookup(store: &Store) -> Result<BTreeMap<String, Value>, &'static str> {
    let records = load_all(store)?;
    let parents: BTreeMap<&str, &SyncRecord> = records
        .iter()
        .filter(|record| record.group_tables.is_some())
        .map(|record| (record.id.as_str(), record))
        .collect();
    let mut map = BTreeMap::new();
    for record in &records {
        let parent = record
            .group_parent
            .as_deref()
            .and_then(|id| parents.get(id).copied());
        let progress = progress_view(record);
        map.insert(
            record.id.clone(),
            json!({
                "id": record.id.as_str(),
                "name": record.name.as_str(),
                "table": record.table.as_deref(),
                "mode": record.mode,
                "status": record.status,
                "revision": record.revision,
                "generation": record.runtime.generation,
                "attempt": record.runtime.attempt,
                "activeJobId": record.runtime.active_job_id.as_deref(),
                "activeStep": record.runtime.active_step.map(ActiveStep::code),
                "lastJobId": record.history.iter().rev().find_map(|entry| entry.job_id.as_deref()),
                "lastErrorJobId": record.runtime.last_error.as_ref().and_then(|error| error.job_id.as_ref()),
                "lastErrorCode": record.runtime.last_error.as_ref().map(|error| error.code.as_str()),
                "checkpointId": progress["checkpoint"]["checkpointId"].as_u64().filter(|id| *id > 0),
                "pendingOutput": progress["checkpoint"]["pendingOutput"].as_bool().unwrap_or(false),
                "retired": record.retirement.is_some(),
                "isGroup": record.group_tables.is_some(),
                "groupParent": record.group_parent.as_deref(),
                "groupName": parent.map(|parent| parent.name.as_str()),
                "groupTotal": parent
                    .map(|parent| parent.group_tables.as_ref().map_or(0, Vec::len))
                    .unwrap_or_else(|| record.group_tables.as_ref().map_or(0, Vec::len)),
                "updatedAtMs": record.updated_at_ms,
            }),
        );
    }
    Ok(map)
}

pub(crate) fn detail(runtime: &Runtime, store: &Store, id: &str) -> Result<Value, ApiError> {
    if !crate::config::valid_id(id) || id.len() > 64 {
        return Err(invalid("invalid_sync_id", "/syncId"));
    }
    let record = load_record(store, id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("resource_not_found"))?;
    attach_group_value(runtime, store, &record)
}

pub(crate) fn diagnose(runtime: &Runtime, store: &Store, input: &Value) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    if record.group_tables.is_some() {
        return attach_group_value(runtime, store, &record);
    }
    let mut value = diagnostics_view(runtime, &record);
    value["recentHistory"] = json!(
        record
            .history
            .iter()
            .rev()
            .take(12)
            .cloned()
            .collect::<Vec<_>>()
    );
    Ok(value)
}

// ---------------------------------------------------------------------------
// Inputs
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IdInput {
    sync_id: String,
}

fn parse<T: serde::de::DeserializeOwned>(input: &Value) -> Result<T, ApiError> {
    serde_json::from_value(input.clone()).map_err(|_| invalid("invalid_input", "/"))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PluginRefInput {
    id: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EndpointInput {
    plugin: PluginRefInput,
    config: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MappingInput {
    #[serde(default)]
    confirmed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SaveInput {
    sync_id: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    expected_revision: Option<u64>,
    #[serde(default)]
    worker_id: Option<String>,
    #[serde(default)]
    source: Option<EndpointInput>,
    #[serde(default)]
    target: Option<EndpointInput>,
    #[serde(default)]
    connections: Option<ConnectionRefsInput>,
    #[serde(default)]
    table: Option<String>,
    /// Multi-table group: independent per-table child syncs with separate
    /// checkpoints/ledgers, dynamically placed by the scheduler.
    #[serde(default)]
    tables: Option<Vec<String>>,
    #[serde(default)]
    auto_include_tables: Option<bool>,
    #[serde(default)]
    range_shards: Option<u8>,
    #[serde(default)]
    mode: Option<SyncMode>,
    #[serde(default)]
    mapping: Option<MappingInput>,
    #[serde(default)]
    scheduling: Option<Scheduling>,
    #[serde(default)]
    poll_interval_ms: Option<u64>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ConnectionRefsInput {
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    target: Option<String>,
}

fn merge_connection_config(base: &Value, overlay: &Value) -> Value {
    let mut merged = base.as_object().cloned().unwrap_or_default();
    if let Some(extra) = overlay.as_object() {
        for (key, value) in extra {
            merged.insert(key.clone(), value.clone());
        }
    }
    Value::Object(merged)
}

fn bind_connection(
    store: &Store,
    record: &mut SyncRecord,
    side: &str,
    id: &str,
) -> Result<ConnectionBinding, ApiError> {
    let path = format!("/connections/{side}");
    if !crate::config::valid_id(id) || id.len() > 32 {
        return Err(invalid("invalid_connection_id", &path));
    }
    let connection_side = if side == "source" { "source" } else { "sink" };
    let (plugin, config, revision) =
        super::connections::resolve_for_sync(store, id, connection_side).map_err(|mut error| {
            error.path = Some(path.clone());
            error
        })?;
    let plugin_id = plugin["id"]
        .as_str()
        .ok_or_else(|| invalid("connection_corrupt", &path))?;
    let plugin_version = plugin["version"]
        .as_str()
        .ok_or_else(|| invalid("connection_corrupt", &path))?;
    let has_endpoint = if side == "source" {
        record.source.is_some()
    } else {
        record.target.is_some()
    };
    if has_endpoint {
        let endpoint = if side == "source" {
            record.source.as_mut().expect("source endpoint exists")
        } else {
            record.target.as_mut().expect("target endpoint exists")
        };
        if endpoint.plugin.id != plugin_id || endpoint.plugin.version != plugin_version {
            return Err(invalid("connection_plugin_mismatch", &format!("/{side}/plugin"))
                .message(format!(
                    "显式端点插件与连接 {id} 的插件 {}@{plugin_version} 不一致；请选择匹配的插件或连接。",
                    plugin_id
                )));
        }
        endpoint.config = merge_connection_config(&config, &endpoint.config);
    } else {
        let endpoint = Endpoint {
            plugin: SyncPluginRef {
                id: plugin_id.to_owned(),
                version: plugin_version.to_owned(),
                digest: None,
            },
            config,
        };
        if side == "source" {
            record.source = Some(endpoint);
        } else {
            record.target = Some(endpoint);
        }
    }
    Ok(ConnectionBinding {
        id: id.to_owned(),
        revision,
    })
}

/// Merge optional connection references into a sync draft. When the caller
/// sends a `connections` object it replaces both bindings (missing sides are
/// cleared); when omitted, existing bindings survive only while their plugin
/// still matches the endpoint plugin. Connections pin the non-sensitive
/// configuration and revision at save time; secrets never enter this record.
fn apply_connections(
    store: &Store,
    record: &mut SyncRecord,
    requested: Option<ConnectionRefsInput>,
) -> Result<(), ApiError> {
    let Some(requested) = requested else {
        if let Some(existing) = record.connections.clone() {
            let mut kept = SyncConnections::default();
            if let Some(binding) = existing.source
                && let Some(endpoint) = &record.source
                && let Ok((plugin, _, _)) =
                    super::connections::resolve_for_sync(store, &binding.id, "source")
                && plugin["id"].as_str() == Some(endpoint.plugin.id.as_str())
                && plugin["version"].as_str() == Some(endpoint.plugin.version.as_str())
            {
                kept.source = Some(binding);
            }
            if let Some(binding) = existing.target
                && let Some(endpoint) = &record.target
                && let Ok((plugin, _, _)) =
                    super::connections::resolve_for_sync(store, &binding.id, "sink")
                && plugin["id"].as_str() == Some(endpoint.plugin.id.as_str())
                && plugin["version"].as_str() == Some(endpoint.plugin.version.as_str())
            {
                kept.target = Some(binding);
            }
            record.connections = if kept.source.is_none() && kept.target.is_none() {
                None
            } else {
                Some(kept)
            };
        }
        return Ok(());
    };
    let mut next = SyncConnections::default();
    if let Some(id) = requested.source {
        next.source = Some(bind_connection(store, record, "source", &id)?);
    }
    if let Some(id) = requested.target {
        next.target = Some(bind_connection(store, record, "target", &id)?);
    }
    record.connections = if next.source.is_none() && next.target.is_none() {
        None
    } else {
        Some(next)
    };
    Ok(())
}

fn endpoint_from_input(input: EndpointInput, path: &str) -> Result<Endpoint, ApiError> {
    if !crate::plugin::valid_plugin_id(&input.plugin.id) {
        return Err(invalid("invalid_plugin_id", &format!("{path}/plugin/id")));
    }
    if !crate::plugin::valid_version(&input.plugin.version) {
        return Err(invalid(
            "invalid_version",
            &format!("{path}/plugin/version"),
        ));
    }
    if !input.config.is_object() {
        return Err(invalid("invalid_type", &format!("{path}/config")));
    }
    if serde_json::to_vec(&input.config)
        .map(|bytes| bytes.len() > 32 * 1024)
        .unwrap_or(true)
    {
        return Err(invalid("config_too_large", &format!("{path}/config")));
    }
    Ok(Endpoint {
        plugin: SyncPluginRef {
            id: input.plugin.id,
            version: input.plugin.version,
            digest: None,
        },
        config: input.config,
    })
}

fn validate_scheduling_fields(scheduling: &Scheduling) -> Result<(), ApiError> {
    if !crate::config::valid_id(&scheduling.pool) {
        return Err(invalid("invalid_pool", "/scheduling/pool"));
    }
    if !scheduling.placement.valid() {
        return Err(invalid("invalid_placement", "/scheduling/placement"));
    }
    if !scheduling.per_unit.valid() {
        return Err(invalid("invalid_resources", "/scheduling/perUnit"));
    }
    if !scheduling.algorithm.valid() {
        return Err(invalid("unsupported_algorithm", "/scheduling/algorithm"));
    }
    if !crate::dispatch::valid_plugin_timeout(scheduling.timeout_ms) {
        return Err(invalid("invalid_timeout", "/scheduling/timeoutMs"));
    }
    Ok(())
}

fn group_child_id(parent: &str, index: usize) -> String {
    format!("{parent}.t{index}")
}

fn load_group_children(
    store: &Store,
    parent: &SyncRecord,
) -> Result<Vec<SyncRecord>, &'static str> {
    let tables = parent.group_tables.as_deref().ok_or("sync_group_corrupt")?;
    if tables.len() == 1 && tables[0] == DISCOVER_ALL_TABLES {
        return Ok(Vec::new());
    }
    let mut children = Vec::with_capacity(tables.len());
    for (index, table) in tables.iter().enumerate() {
        let id = group_child_id(&parent.id, index);
        let child = load_record(store, &id)?.ok_or("sync_group_corrupt")?;
        if child.group_parent.as_deref() != Some(parent.id.as_str())
            || child.table.as_deref() != Some(table.as_str())
        {
            return Err("sync_group_corrupt");
        }
        children.push(child);
    }
    Ok(children)
}

fn group_summary_value(children: &[&SyncRecord]) -> Value {
    let count = |wanted: SyncStatus| {
        children
            .iter()
            .filter(|child| child.status == wanted)
            .count()
    };
    let tables: Vec<Value> = children
        .iter()
        .map(|child| {
            json!({
                "id": child.id,
                "table": child.table,
                "status": child.status,
                "revision": child.revision,
                "appliedSeq": child.runtime.applied.seq,
                "pendingOutput": child
                    .runtime
                    .checkpoint
                    .as_ref()
                    .is_some_and(|checkpoint| checkpoint.pending_output),
            })
        })
        .collect();
    json!({
        "total": children.len(),
        "discovering": children.is_empty(),
        "draft": count(SyncStatus::Draft),
        "running": count(SyncStatus::Running),
        "pausing": count(SyncStatus::Pausing),
        "paused": count(SyncStatus::Paused),
        "completed": count(SyncStatus::Completed),
        "failed": count(SyncStatus::Failed),
        "tables": tables,
    })
}

fn attach_group_value(
    runtime: &Runtime,
    store: &Store,
    record: &SyncRecord,
) -> Result<Value, ApiError> {
    let mut value = record_value(runtime, record);
    value["lifecycle"] = store.lifecycle(&record.id).map_err(|_| store_error())?;
    value["scopeDigest"] = json!(retirement::digest(record, &[]));
    if record.group_tables.is_some() {
        let children = load_group_children(store, record).map_err(|_| store_error())?;
        value["scopeDigest"] = json!(retirement::digest(record, &children));
        let refs: Vec<&SyncRecord> = children.iter().collect();
        let members: Vec<Value> = children
            .iter()
            .map(|child| {
                let mut member = summary_value(runtime, child);
                member["revision"] = json!(child.revision);
                member["source"] = serde_json::to_value(&child.source).unwrap_or(Value::Null);
                member["target"] = serde_json::to_value(&child.target).unwrap_or(Value::Null);
                member["scheduling"] =
                    serde_json::to_value(effective_scheduling(child)).unwrap_or(Value::Null);
                member["mapping"] = analyze_mapping(child).value;
                member["wizard"] = wizard_view(child);
                member["progress"] = progress_view(child);
                member["lifecycle"] = store.lifecycle(&child.id).map_err(|_| store_error())?;
                member["diagnostics"] = diagnostics_view(runtime, child);
                Ok(member)
            })
            .collect::<Result<_, ApiError>>()?;
        value["group"] = group_summary_value(&refs);
        value["members"] = json!(members);
    }
    Ok(value)
}

fn save_group(
    runtime: &Runtime,
    store: &Store,
    identity: &str,
    params: SaveInput,
    existing: Option<SyncRecord>,
    now: u64,
) -> Result<Value, ApiError> {
    if params.sync_id.len() > MAX_GROUP_SYNC_ID_LEN {
        return Err(invalid("invalid_sync_id", "/syncId")
            .message("多表同步 ID 最长 27 个字符，以容纳稳定的成员 ID。"));
    }
    if let Some(worker) = &params.worker_id {
        if !crate::config::valid_id(worker) {
            return Err(invalid("invalid_worker_id", "/workerId"));
        }
        return Err(invalid("worker_pin_unsupported", "/workerId")
            .message("多表同步使用 scheduling.placement 约束合格 Worker，不能固定单个 Worker。"));
    }
    if params.table.is_some() {
        return Err(invalid("invalid_table", "/table")
            .message("多表同步请使用 tables 列表，不要同时设置 table。"));
    }
    let mapping_confirmed = params.mapping.map(|mapping| mapping.confirmed);
    let mut record = match existing {
        Some(record) => {
            if params.expected_revision != Some(record.revision) {
                return Err(ApiError::conflict("sync_revision_conflict")
                    .path("/expectedRevision")
                    .message("同步配置已被其他操作修改，请重新读取后重试。"));
            }
            if record.status != SyncStatus::Draft {
                return Err(ApiError::conflict("sync_not_editable")
                    .message("同步已启动，配置只读；如需重建基线请使用校准。"));
            }
            if record.group_tables.is_none() {
                return Err(invalid("sync_kind_mismatch", "/tables")
                    .message("已有单表同步不能转换为多表同步，请使用新的 syncId。"));
            }
            record
        }
        None => {
            if params.expected_revision.is_some_and(|value| value != 0) {
                return Err(ApiError::failed("sync_not_found"));
            }
            SyncRecord::new(&params.sync_id, identity, now)
        }
    };
    let tables = match params.tables {
        Some(tables) => {
            if tables.len() == 1 && tables[0] == DISCOVER_ALL_TABLES {
                match record.group_tables.as_deref() {
                    Some(previous) if previous != [DISCOVER_ALL_TABLES] => previous.to_vec(),
                    _ => vec![DISCOVER_ALL_TABLES.to_owned()],
                }
            } else {
                if tables.is_empty() || tables.len() > MAX_GROUP_TABLES {
                    return Err(invalid("invalid_tables", "/tables"));
                }
                let mut unique = BTreeSet::new();
                for table in &tables {
                    if !valid_identifier_name(table) || !unique.insert(table.as_str()) {
                        return Err(invalid("invalid_tables", "/tables"));
                    }
                }
                if let Some(previous) = record.group_tables.as_deref()
                    && previous != tables.as_slice()
                {
                    return Err(ApiError::conflict("sync_group_tables_immutable")
                        .path("/tables")
                        .message("多表任务保存后不能增删表；需要改变表集合请创建新的 syncId。"));
                }
                tables
            }
        }
        None => record
            .group_tables
            .clone()
            .ok_or_else(|| invalid("invalid_tables", "/tables"))?,
    };
    let old_conn = connection_key(&record);
    let old_scope = scope_key(&record);
    let existed = record.revision > 0;
    if let Some(count) = params.range_shards {
        if !(1..=16).contains(&count) {
            return Err(invalid("invalid_range_shards", "/rangeShards"));
        }
        record.range_shards = count;
    }
    if let Some(enabled) = params.auto_include_tables {
        if enabled && !record.auto_include_tables && tables != [DISCOVER_ALL_TABLES] {
            return Err(invalid("wildcard_required", "/autoIncludeTables"));
        }
        record.auto_include_tables = enabled;
    }
    if let Some(name) = params.name {
        let trimmed = name.trim();
        if trimmed.is_empty() || trimmed.chars().count() > 120 {
            return Err(invalid("invalid_sync_name", "/name"));
        }
        record.name = trimmed.to_owned();
    }
    if let Some(source) = params.source {
        record.source = Some(endpoint_from_input(source, "/source")?);
    }
    if let Some(target) = params.target {
        record.target = Some(endpoint_from_input(target, "/target")?);
    }
    apply_connections(store, &mut record, params.connections)?;
    if record.source.is_none() {
        return Err(required_field("/source"));
    }
    if record.target.is_none() {
        return Err(required_field("/target"));
    }
    if let Some(mode) = params.mode {
        record.mode = mode;
    }
    if let Some(poll) = params.poll_interval_ms {
        if !(MIN_POLL_INTERVAL_MS..=MAX_POLL_INTERVAL_MS).contains(&poll) {
            return Err(invalid("invalid_poll_interval", "/pollIntervalMs"));
        }
        record.poll_interval_ms = poll;
    }
    if let Some(scheduling) = params.scheduling {
        validate_scheduling_fields(&scheduling)?;
        record.scheduling = scheduling;
    }
    record.scheduling.placement = effective_scheduling(&record).placement;
    let new_conn = connection_key(&record);
    let new_scope = scope_key(&record);
    if new_conn != old_conn {
        record.checks = Checks {
            generation: record.checks.generation.saturating_add(1),
            ..Checks::default()
        };
        record.mapping.confirmed = false;
    } else if new_scope != old_scope {
        record.mapping.confirmed = false;
    }
    if let Some(confirmed) = mapping_confirmed {
        record.mapping.confirmed = confirmed;
    }
    record.group_tables = Some(tables.clone());
    if record.auto_include_tables && !record.mode.includes_incremental() {
        return Err(invalid("incremental_required", "/autoIncludeTables"));
    }
    record.group_parent = None;
    record.auto_placement = true;
    record.table = None;
    record.worker_id = None;

    let mut children = Vec::with_capacity(tables.len());
    let wildcard = tables.len() == 1 && tables[0] == DISCOVER_ALL_TABLES;
    if !wildcard {
        for (index, table) in tables.iter().enumerate() {
            let child_id = group_child_id(&record.id, index);
            let existing_child = load_record(store, &child_id).map_err(|_| store_error())?;
            if let Some(old) = &existing_child
                && old.group_parent.as_deref() != Some(record.id.as_str())
            {
                return Err(ApiError::conflict("sync_child_id_conflict")
                    .path("/syncId")
                    .message("成员同步 ID 与已有任务冲突，请更换 syncId。"));
            }
            if let Some(old) = &existing_child
                && old.status != SyncStatus::Draft
            {
                return Err(ApiError::conflict("sync_not_editable")
                    .message("多表成员已启动，父任务配置只读。"));
            }
            let mut child = SyncRecord::new(&child_id, identity, now);
            child.group_parent = Some(record.id.clone());
            child.range_shards = record.range_shards;
            child.auto_placement = true;
            child.worker_id = None;
            child.name = format!("{} · {table}", record.name);
            child.source = record.source.clone();
            child.target = record.target.clone();
            child.connections = record.connections.clone();
            child.table = Some(table.clone());
            child.mode = record.mode;
            child.scheduling = record.scheduling.clone();
            child.poll_interval_ms = record.poll_interval_ms;
            if let Some(old) = existing_child {
                child.revision = old.revision;
                child.created_at_ms = old.created_at_ms;
                child.created_by = old.created_by.clone();
                child.checks = old.checks.clone();
                child.mapping.confirmed = old.mapping.confirmed;
                child.history = old.history.clone();
                child.history_seq = old.history_seq;
                child.storage_revision.set(old.storage_revision.get());
                if connection_key(&old) != connection_key(&child) {
                    child.checks = Checks {
                        generation: child.checks.generation.saturating_add(1),
                        ..Checks::default()
                    };
                    child.mapping.confirmed = false;
                } else if scope_key(&old) != scope_key(&child) {
                    child.mapping.confirmed = false;
                }
            }
            if let Some(confirmed) = mapping_confirmed {
                child.mapping.confirmed = confirmed;
            }
            child.revision = if child.revision > 0 {
                child.revision.saturating_add(1)
            } else {
                1
            };
            child.updated_at_ms = now;
            child.history_push(
                now,
                if child.revision > 1 {
                    "saved"
                } else {
                    "created"
                },
                Some(format!("群组成员配置修订 {}", child.revision)),
                None,
            );
            children.push(child);
        }
    }
    record.revision = if existed {
        record.revision.saturating_add(1)
    } else {
        1
    };
    record.updated_at_ms = now;
    record.history_push(
        now,
        if existed { "saved" } else { "created" },
        Some(format!(
            "多表同步修订 {}：{} 个独立提交单元",
            record.revision,
            tables.len()
        )),
        None,
    );
    store_group(store, &record, &children).map_err(|_| store_error())?;
    if existed {
        runtime.wake_sync_ids(std::slice::from_ref(&record.id));
    } else {
        // A brand-new record has no timer yet; a non-targeted wake performs one
        // full persisted scan so it cannot be missed.
        runtime.wake_sync_controller();
    }
    attach_group_value(runtime, store, &record)
}

pub(crate) fn save(
    runtime: &Runtime,
    store: &Store,
    identity: &str,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: SaveInput = parse(input)?;
    if !crate::config::valid_id(&params.sync_id) || params.sync_id.len() > MAX_SYNC_ID_LEN {
        return Err(invalid("invalid_sync_id", "/syncId"));
    }
    let now = unix_ms();
    let existing = load_record(store, &params.sync_id).map_err(|_| store_error())?;
    if existing.as_ref().is_some_and(|r| r.retirement.is_some()) {
        return Err(ApiError::conflict("sync_retired"));
    }
    if existing
        .as_ref()
        .is_some_and(|record| record.group_parent.is_some())
    {
        return Err(ApiError::conflict("group_member_managed")
            .message("该同步是群组成员，只能通过父群组任务编辑。"));
    }
    if params.tables.is_some()
        || existing
            .as_ref()
            .is_some_and(|record| record.group_tables.is_some())
    {
        return save_group(runtime, store, identity, params, existing, now);
    }
    if params.range_shards.is_some() || params.auto_include_tables.is_some() {
        return Err(invalid("group_required", "/tables"));
    }
    let mut record = match existing {
        Some(record) => {
            if params.expected_revision != Some(record.revision) {
                return Err(ApiError::conflict("sync_revision_conflict")
                    .path("/expectedRevision")
                    .message("同步配置已被其他操作修改，请重新读取后重试。"));
            }
            if record.status != SyncStatus::Draft {
                return Err(ApiError::conflict("sync_not_editable")
                    .message("同步已启动，配置只读；如需重建基线请使用校准。"));
            }
            record
        }
        None => {
            if params.expected_revision.is_some_and(|value| value != 0) {
                return Err(ApiError::failed("sync_not_found"));
            }
            SyncRecord::new(&params.sync_id, identity, now)
        }
    };
    let old_conn = connection_key(&record);
    let old_scope = scope_key(&record);
    let existed = record.revision > 0;
    if let Some(name) = params.name {
        let trimmed = name.trim();
        if trimmed.is_empty() || trimmed.chars().count() > 120 {
            return Err(invalid("invalid_sync_name", "/name"));
        }
        record.name = trimmed.to_owned();
    }
    if let Some(worker) = params.worker_id {
        if !crate::config::valid_id(&worker) {
            return Err(invalid("invalid_worker_id", "/workerId"));
        }
        record.worker_id = Some(worker);
    }
    if let Some(source) = params.source {
        record.source = Some(endpoint_from_input(source, "/source")?);
    }
    if let Some(target) = params.target {
        record.target = Some(endpoint_from_input(target, "/target")?);
    }
    apply_connections(store, &mut record, params.connections)?;
    if let Some(table) = params.table {
        record.table = if table.is_empty() {
            None
        } else if valid_identifier_name(&table) {
            Some(table)
        } else {
            return Err(invalid("invalid_table", "/table"));
        };
    }
    if let Some(mode) = params.mode {
        record.mode = mode;
    }
    if let Some(poll) = params.poll_interval_ms {
        if !(MIN_POLL_INTERVAL_MS..=MAX_POLL_INTERVAL_MS).contains(&poll) {
            return Err(invalid("invalid_poll_interval", "/pollIntervalMs"));
        }
        record.poll_interval_ms = poll;
    }
    if let Some(scheduling) = params.scheduling {
        if !crate::config::valid_id(&scheduling.pool) {
            return Err(invalid("invalid_pool", "/scheduling/pool"));
        }
        if !scheduling.placement.valid() {
            return Err(invalid("invalid_placement", "/scheduling/placement"));
        }
        if !scheduling.per_unit.valid() {
            return Err(invalid("invalid_resources", "/scheduling/perUnit"));
        }
        if !scheduling.algorithm.valid() {
            return Err(invalid("unsupported_algorithm", "/scheduling/algorithm"));
        }
        if !crate::dispatch::valid_plugin_timeout(scheduling.timeout_ms) {
            return Err(invalid("invalid_timeout", "/scheduling/timeoutMs"));
        }
        record.scheduling = scheduling;
    }
    record.scheduling.placement = effective_scheduling(&record).placement;
    let new_conn = connection_key(&record);
    let new_scope = scope_key(&record);
    if new_conn != old_conn {
        record.checks = Checks {
            generation: record.checks.generation.saturating_add(1),
            ..Checks::default()
        };
        record.mapping.confirmed = false;
    } else if new_scope != old_scope {
        record.mapping.confirmed = false;
    }
    if let Some(mapping) = params.mapping {
        record.mapping.confirmed = mapping.confirmed;
    }
    record.revision = if existed {
        record.revision.saturating_add(1)
    } else {
        1
    };
    record.updated_at_ms = now;
    record.history_push(
        now,
        if existed { "saved" } else { "created" },
        Some(format!("配置修订 {}", record.revision)),
        None,
    );
    store_record(store, &record).map_err(|_| store_error())?;
    if existed {
        runtime.wake_sync_ids(std::slice::from_ref(&record.id));
    } else {
        // A brand-new record has no timer yet; a non-targeted wake performs one
        // full persisted scan so it cannot be missed.
        runtime.wake_sync_controller();
    }
    Ok(record_value(runtime, &record))
}

fn check_plugin(
    runtime: &Runtime,
    endpoint: &Endpoint,
    path: &str,
    source: bool,
) -> Result<crate::plugin::PluginRecord, ApiError> {
    let (_, record) = runtime
        .plugin_record(&endpoint.plugin.id, &endpoint.plugin.version)
        .map_err(|_| ApiError::failed("plugins_unavailable").path(path))?;
    let record = record.ok_or_else(|| ApiError::invalid("plugin_not_found").path(path))?;
    if !record.enabled {
        return Err(ApiError::invalid("plugin_disabled").path(path));
    }
    if endpoint
        .plugin
        .digest
        .as_ref()
        .is_some_and(|digest| digest != &record.artifact.digest)
    {
        return Err(ApiError::conflict("artifact_mismatch").path(path));
    }
    let valid = if source {
        record.manifest.process_source() || record.manifest.native_source()
    } else {
        record.manifest.process_sink() || record.manifest.native_sink()
    };
    if !valid {
        return Err(ApiError::invalid("unsupported_sync_plugin").path(path));
    }
    Ok(record)
}

fn plugin_error_at(error: crate::plugin::PluginError, side: &str) -> ApiError {
    let mut api = ApiError::from_plugin(error);
    let path = api.path.take().unwrap_or_else(|| "/".into());
    api.path = Some(format!("/{side}{path}"));
    api
}

fn source_base_config(record: &SyncRecord, native_source: bool) -> Value {
    let mut config = record
        .source
        .as_ref()
        .and_then(|endpoint| endpoint.config.as_object().cloned())
        .unwrap_or_default();
    let table = record.table.clone().unwrap_or_default();
    // Without a selected table, `syncs.test` is a read-only table discovery
    // probe. Native sources reject a CDC cursor request without a table, so
    // their probe omits cdc; legacy process sources keep cdc=start because it
    // also reports the full row-metadata preflight.
    let cdc = if table.is_empty() && native_source {
        ""
    } else {
        "start"
    };
    config.insert("cdc".into(), json!(cdc));
    config.insert("table".into(), json!(table));
    config.insert("follow_seconds".into(), json!(0));
    Value::Object(config)
}

fn source_incremental_config(record: &SyncRecord, cdc: &str) -> Value {
    let mut config = record
        .source
        .as_ref()
        .and_then(|endpoint| endpoint.config.as_object().cloned())
        .unwrap_or_default();
    config.insert(
        "table".into(),
        json!(record.table.clone().unwrap_or_default()),
    );
    config.insert("cdc".into(), json!(cdc));
    config.insert("follow_seconds".into(), json!(0));
    Value::Object(config)
}

fn target_config(record: &SyncRecord) -> Value {
    record
        .target
        .as_ref()
        .map(|endpoint| endpoint.config.clone())
        .unwrap_or_else(empty_object)
}

fn place(record: &SyncRecord) -> Placement {
    effective_scheduling(record).placement
}

fn submit_run(
    runtime: &Runtime,
    record: &SyncRecord,
    submit_id: &str,
    run: crate::plugin::PluginRun,
) -> Result<Value, String> {
    let scheduling = &record.scheduling;
    let submit = Submit {
        id: submit_id.to_owned(),
        units: 1,
        capability: PLUGIN.to_owned(),
        pool: scheduling.pool.clone(),
        placement: place(record),
        per_unit: scheduling.per_unit,
        priority: scheduling.priority,
        algorithm: scheduling.algorithm.clone(),
        timeout_ms: scheduling.timeout_ms,
        plugin: Some(run),
        // Discovery jobs have no managed checkpoint or active step.
        sync_id: record
            .runtime
            .checkpoint
            .as_ref()
            .filter(|_| ranges::slot(record, submit_id).is_some())
            .map(|_| record.id.clone()),
    };
    let response = runtime.execute(Command::Submit(submit))?;
    if response["event"] == "job" {
        Ok(response)
    } else {
        Err(response["reason"]
            .as_str()
            .unwrap_or("invalid_job")
            .to_owned())
    }
}

pub(crate) fn test_connections(
    runtime: &Runtime,
    store: &Store,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let mut record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    if record.group_tables.is_some() {
        if record.status != SyncStatus::Draft {
            return Err(
                ApiError::conflict("sync_not_editable").message("只有草稿同步可以重新测试连接。")
            );
        }
        if record.group_tables.as_deref() == Some(&[DISCOVER_ALL_TABLES.to_owned()]) {
            return test_group_discovery(runtime, store, &record, unix_ms());
        }
        for child in load_group_children(store, &record).map_err(|_| store_error())? {
            test_connections(runtime, store, &json!({"syncId": child.id})).map_err(|error| {
                let mut error = error;
                error.message = Some(format!(
                    "成员 {}：{}",
                    child.id,
                    error.message.unwrap_or_default()
                ));
                error
            })?;
        }
        let refreshed = load_record(store, &params.sync_id)
            .map_err(|_| store_error())?
            .ok_or_else(store_error)?;
        return attach_group_value(runtime, store, &refreshed);
    }
    if record.status != SyncStatus::Draft {
        return Err(
            ApiError::conflict("sync_not_editable").message("只有草稿同步可以重新测试连接。")
        );
    }
    if record.worker_id.is_none() && !record.auto_placement {
        return Err(required_field("/workerId"));
    }
    let source = record
        .source
        .clone()
        .ok_or_else(|| required_field("/source"))?;
    let target = record
        .target
        .clone()
        .ok_or_else(|| required_field("/target"))?;
    let src = check_plugin(runtime, &source, "/source/plugin", true)?;
    let dst = check_plugin(runtime, &target, "/target/plugin", false)?;
    checkpoint::native_pair(
        store,
        src.manifest.native_source(),
        dst.manifest.native_sink(),
    )?;
    let source_payload = RunPayload {
        operation: Some("discover".into()),
        config: source_base_config(&record, src.manifest.native_source()),
        input: json!({}),
    };
    let source_run = runtime
        .prepare_run(&source.plugin.id, &source.plugin.version, &source_payload)
        .map_err(|error| plugin_error_at(error, "source"))?;
    let target_run = runtime
        .prepare_run(
            &target.plugin.id,
            &target.plugin.version,
            &RunPayload {
                operation: Some("test".into()),
                config: target_config(&record),
                input: match record.table.as_deref() {
                    Some(table) if !table.is_empty() => json!({"table": table}),
                    _ => json!({}),
                },
            },
        )
        .map_err(|error| plugin_error_at(error, "target"))?;
    let now = unix_ms();
    record.checks.generation = record.checks.generation.saturating_add(1);
    let generation = record.checks.generation;
    record.checks.connection_key = Some(connection_key(&record));
    record.checks.config_key = Some(scope_key(&record));
    let source_job = format!("sc-{}-{generation}-s", record.id);
    let target_job = format!("sc-{}-{generation}-t", record.id);
    record.checks.source = Some(CheckState {
        state: CheckStatus::Pending,
        job_id: source_job.clone(),
        wait_reason: None,
        checked_at_ms: None,
        result: None,
        error: None,
    });
    record.checks.target = Some(CheckState {
        state: CheckStatus::Pending,
        job_id: target_job.clone(),
        wait_reason: None,
        checked_at_ms: None,
        result: None,
        error: None,
    });
    record.mapping.confirmed = false;
    record.updated_at_ms = now;
    record.history_push(now, "connection_test_started", None, Some(&source_job));
    // Submit both probe jobs before publishing the Pending checks. The
    // independent controller may tick concurrently and must never observe a
    // persisted check job id that has not been submitted yet.
    let source_result = submit_run(runtime, &record, &source_job, source_run);
    if let Err(reason) = &source_result
        && let Some(check) = record.checks.source.as_mut()
    {
        check.state = CheckStatus::Error;
        check.error = Some(CheckError {
            code: reason.clone(),
            path: Some("/source/plugin".into()),
            message: Some("无法提交源端连接测试作业。".into()),
        });
        check.checked_at_ms = Some(now);
    }
    let target_result = submit_run(runtime, &record, &target_job, target_run);
    if let Err(reason) = &target_result
        && let Some(check) = record.checks.target.as_mut()
    {
        check.state = CheckStatus::Error;
        check.error = Some(CheckError {
            code: reason.clone(),
            path: Some("/target/plugin".into()),
            message: Some("无法提交目标端连接测试作业。".into()),
        });
        check.checked_at_ms = Some(now);
    }
    if source_result.is_err() || target_result.is_err() {
        let source_failed = source_result.is_err();
        let target_failed = target_result.is_err();
        let (code, path) = if let Err(reason) = source_result {
            (reason, "/source/plugin")
        } else {
            (target_result.err().unwrap_or_default(), "/target/plugin")
        };
        // The independent controller may persist check results concurrently.
        // Merge only the failed side into the latest revision and retry the
        // CAS instead of failing the API request on a benign race.
        for _ in 0..4 {
            if store_record(store, &record).is_ok() {
                break;
            }
            let Ok(Some(mut latest)) = load_record(store, &params.sync_id) else {
                break;
            };
            if source_failed {
                latest.checks.source = record.checks.source.clone();
            }
            if target_failed {
                latest.checks.target = record.checks.target.clone();
            }
            record = latest;
        }
        return Err(ApiError::failed(code)
            .path(path)
            .message("无法提交连接测试作业。"));
    }
    let mut stored = false;
    for _ in 0..4 {
        if store_record(store, &record).is_ok() {
            stored = true;
            break;
        }
        let Ok(Some(mut latest)) = load_record(store, &params.sync_id) else {
            return Err(store_error());
        };
        if latest.revision != record.revision
            || latest.status != record.status
            || latest.checks.generation >= record.checks.generation
        {
            return Err(ApiError::conflict("sync_revision_conflict"));
        }
        latest.mapping.confirmed = false;
        latest.checks = record.checks.clone();
        latest.updated_at_ms = record.updated_at_ms;
        record = latest;
    }
    if !stored {
        return Err(store_error());
    }
    // The controller owns subsequent check-result writes.
    runtime.wake_sync_ids(std::slice::from_ref(&record.id));
    Ok(record_value(runtime, &record))
}

fn test_group_discovery(
    runtime: &Runtime,
    store: &Store,
    record: &SyncRecord,
    now: u64,
) -> Result<Value, ApiError> {
    let source = record
        .source
        .clone()
        .ok_or_else(|| required_field("/source"))?;
    let target = record
        .target
        .clone()
        .ok_or_else(|| required_field("/target"))?;
    let src = check_plugin(runtime, &source, "/source/plugin", true)?;
    let dst = check_plugin(runtime, &target, "/target/plugin", false)?;
    checkpoint::native_pair(
        store,
        src.manifest.native_source(),
        dst.manifest.native_sink(),
    )?;
    let run = runtime
        .prepare_run(
            &source.plugin.id,
            &source.plugin.version,
            &RunPayload {
                operation: Some("discover".into()),
                config: source_base_config(record, src.manifest.native_source()),
                input: json!({"groupDiscovery": true}),
            },
        )
        .map_err(|error| plugin_error_at(error, "source"))?;
    let mut record = record.clone();
    let generation = record.checks.generation.saturating_add(1);
    let job_id = format!("sc-{}-{generation}-s", record.id);
    record.checks.generation = generation;
    record.checks.connection_key = Some(connection_key(&record));
    record.checks.config_key = Some(scope_key(&record));
    record.checks.tables_cache = None;
    record.checks.source = Some(CheckState {
        state: CheckStatus::Pending,
        job_id: job_id.clone(),
        wait_reason: None,
        checked_at_ms: None,
        result: None,
        error: None,
    });
    record.checks.target = None;
    record.mapping.confirmed = false;
    record.updated_at_ms = now;
    record.history_push(now, "group_discovery_started", None, Some(&job_id));
    if let Err(reason) = submit_run(runtime, &record, &job_id, run) {
        if let Some(check) = record.checks.source.as_mut() {
            check.state = CheckStatus::Error;
            check.checked_at_ms = Some(now);
            check.error = Some(CheckError {
                code: reason.clone(),
                path: Some("/source/plugin".into()),
                message: Some("无法提交整库发现作业。".into()),
            });
        }
        store_record(store, &record).map_err(|_| store_error())?;
        return Err(ApiError::failed(reason)
            .path("/source/plugin")
            .message("无法提交整库发现作业。"));
    }
    for _ in 0..4 {
        if store_record(store, &record).is_ok() {
            runtime.wake_sync_ids(std::slice::from_ref(&record.id));
            return attach_group_value(runtime, store, &record);
        }
        let Ok(Some(mut latest)) = load_record(store, &record.id) else {
            break;
        };
        if latest.revision != record.revision
            || latest.status != record.status
            || latest.checks.generation >= record.checks.generation
        {
            return Err(ApiError::conflict("sync_revision_conflict"));
        }
        latest.mapping.confirmed = false;
        latest.checks = record.checks.clone();
        latest.updated_at_ms = record.updated_at_ms;
        record = latest;
    }
    Err(store_error())
}

fn resolve_group_discovery(
    store: &Store,
    record: &mut SyncRecord,
    now: u64,
) -> Result<bool, &'static str> {
    if record.group_tables.as_deref() != Some(&[DISCOVER_ALL_TABLES.to_owned()]) {
        return Ok(false);
    }
    let Some(check) = record.checks.source.as_ref() else {
        return Ok(false);
    };
    if check.state != CheckStatus::Ok {
        return Ok(false);
    }
    let discovery_job = check.job_id.clone();
    let discovered = match discovery::catalog(check, record.auto_include_tables) {
        Ok(names) => names,
        Err(code) => {
            discovery::reject(record, code, now);
            return Ok(true);
        }
    };
    let mut children = Vec::with_capacity(discovered.len());
    for (index, table) in discovered.iter().enumerate() {
        let child_id = group_child_id(&record.id, index);
        if load_record(store, &child_id)?.is_some() {
            discovery::reject(record, "sync_child_id_conflict", now);
            return Ok(true);
        }
        let mut child = SyncRecord::new(&child_id, &record.created_by, now);
        child.group_parent = Some(record.id.clone());
        child.auto_placement = true;
        child.worker_id = None;
        child.name = format!("{} · {table}", record.name);
        child.source = record.source.clone();
        child.target = record.target.clone();
        child.table = Some(table.clone());
        child.mode = record.mode;
        child.scheduling = record.scheduling.clone();
        child.poll_interval_ms = record.poll_interval_ms;
        child.range_shards = record.range_shards;
        child.revision = 1;
        child.history_push(
            now,
            "group_discovered",
            Some(format!("整库发现成员 {table}")),
            Some(discovery_job.as_str()),
        );
        children.push(child);
    }
    record.mapping.confirmed = false;
    record.revision = record.revision.saturating_add(1);
    record.group_tables = Some(discovered.clone());
    record.updated_at_ms = now;
    record.history_push(
        now,
        "group_discovered",
        Some(format!("整库发现 {} 张表", discovered.len())),
        Some(discovery_job.as_str()),
    );
    store_group(store, record, &children)?;
    Ok(true)
}

fn is_ledger_table_name(name: &str) -> bool {
    name.starts_with("_flowra_sink_")
}

// ---------------------------------------------------------------------------
// Check polling
// ---------------------------------------------------------------------------

fn parse_job_error(error: &Value) -> (String, Option<String>, Option<String>) {
    let raw_code = error["code"].as_str().unwrap_or("plugin_error");
    let message = error["message"].as_str().map(str::to_owned);
    let path = error["path"].as_str().map(str::to_owned);
    let code = if raw_code == "plugin_error" {
        message
            .as_deref()
            .and_then(|message| message.split(':').next())
            .map(str::trim)
            .filter(|code| !code.is_empty())
            .unwrap_or(raw_code)
            .to_owned()
    } else {
        raw_code.to_owned()
    };
    (code, path, message)
}

fn poll_check(runtime: &Runtime, check: &mut CheckState, now: u64) -> bool {
    if check.state != CheckStatus::Pending {
        return false;
    }
    let Ok(event) = runtime.execute(Command::Status(check.job_id.clone())) else {
        return false;
    };
    if event["event"] == "rejected" {
        check.state = CheckStatus::Error;
        check.checked_at_ms = Some(now);
        check.error = Some(CheckError {
            code: event["reason"]
                .as_str()
                .unwrap_or("job_not_found")
                .to_owned(),
            path: None,
            message: Some("连接测试作业不存在，请重新测试。".into()),
        });
        return true;
    }
    if event["event"] != "job" {
        return false;
    }
    match event["state"].as_str() {
        Some("Completed") => {
            check.state = CheckStatus::Ok;
            check.result = event.get("result").cloned();
            check.checked_at_ms = Some(now);
            check.wait_reason = None;
            true
        }
        Some("Failed") => {
            let (code, path, message) = parse_job_error(&event["error"]);
            check.state = CheckStatus::Error;
            check.error = Some(CheckError {
                code,
                path,
                message,
            });
            check.checked_at_ms = Some(now);
            check.wait_reason = None;
            true
        }
        Some("Cancelled") => {
            check.state = CheckStatus::Error;
            check.error = Some(CheckError {
                code: "cancelled".into(),
                path: None,
                message: Some("连接测试作业被取消。".into()),
            });
            check.checked_at_ms = Some(now);
            check.wait_reason = None;
            true
        }
        _ => {
            let reason = event["reason"].as_str().map(str::to_owned);
            if check.wait_reason != reason {
                check.wait_reason = reason;
                true
            } else {
                false
            }
        }
    }
}

fn tick_checks(runtime: &Runtime, record: &mut SyncRecord, now: u64) -> bool {
    let mut changed = false;
    if let Some(check) = record.checks.source.as_mut() {
        changed |= poll_check(runtime, check, now);
    }
    if let Some(check) = record.checks.target.as_mut() {
        changed |= poll_check(runtime, check, now);
    }
    if record
        .checks
        .source
        .as_ref()
        .is_some_and(|check| check.state == CheckStatus::Ok)
        && let Some(tables) = record
            .checks
            .source
            .as_ref()
            .and_then(|check| check.result.as_ref())
            .and_then(|result| result.get("tables"))
            .filter(|tables| tables.is_array())
            .cloned()
        && record.checks.tables_cache.as_ref() != Some(&tables)
    {
        record.checks.tables_cache = Some(tables);
        changed = true;
    }
    if changed {
        record.updated_at_ms = now;
    }
    changed
}

// ---------------------------------------------------------------------------
// Start, pause, resume, calibrate
// ---------------------------------------------------------------------------

struct PreparedStart {
    source_id: String,
    source_version: String,
    source_digest: String,
    target_id: String,
    target_version: String,
    target_digest: String,
    native: bool,
}

fn prepare_start(
    runtime: &Runtime,
    store: &Store,
    record: &SyncRecord,
) -> Result<PreparedStart, ApiError> {
    let wizard = wizard_view(record);
    if wizard["readyToStart"].as_bool() != Some(true) {
        let blocker = wizard["blockers"]
            .as_array()
            .and_then(|blockers| blockers.first())
            .cloned()
            .unwrap_or_else(|| {
                json!({"code": "wizard_incomplete", "path": "/wizard", "message": "同步向导尚未完成。"})
            });
        let mut error = ApiError::invalid(blocker["code"].as_str().unwrap_or("wizard_incomplete"))
            .path(blocker["path"].as_str().unwrap_or("/wizard"));
        if let Some(message) = blocker["message"].as_str() {
            error = error.message(message);
        }
        return Err(error);
    }
    let source = record
        .source
        .clone()
        .ok_or_else(|| required_field("/source"))?;
    let target = record
        .target
        .clone()
        .ok_or_else(|| required_field("/target"))?;
    let source_record = check_plugin(runtime, &source, "/source/plugin", true)?;
    let target_record = check_plugin(runtime, &target, "/target/plugin", false)?;
    let native = checkpoint::native_pair(
        store,
        source_record.manifest.native_source(),
        target_record.manifest.native_sink(),
    )?;
    if record.group_parent.is_some() && !native {
        return Err(invalid("native_group_required", "/source/plugin"));
    }
    if record
        .checks
        .source
        .as_ref()
        .and_then(|c| c.result.as_ref())
        .is_some_and(|r| r["stageVersion"] == 1)
        && !record
            .checks
            .target
            .as_ref()
            .and_then(|c| c.result.as_ref())
            .is_some_and(|r| r["sink"]["stageVersion"] == 1)
    {
        return Err(invalid("stage_version_mismatch", "/target/plugin"));
    }
    if record.range_shards > 1
        && !record
            .checks
            .source
            .as_ref()
            .and_then(|c| c.result.as_ref())
            .is_some_and(|r| r["rangeVersion"] == 1)
    {
        return Err(invalid("range_plan_unsupported", "/rangeShards"));
    }
    Ok(PreparedStart {
        source_id: source.plugin.id,
        source_version: source.plugin.version,
        source_digest: source_record.artifact.digest,
        target_id: target.plugin.id,
        target_version: target.plugin.version,
        target_digest: target_record.artifact.digest,
        native,
    })
}

fn apply_start(record: &mut SyncRecord, prepared: &PreparedStart, now: u64) {
    if let Some(source) = record.source.as_mut() {
        source.plugin.digest = Some(prepared.source_digest.clone());
    }
    if let Some(target) = record.target.as_mut() {
        target.plugin.digest = Some(prepared.target_digest.clone());
    }
    record.status = SyncStatus::Running;
    record.runtime = SyncRun::initial(&record.id);
    if prepared.native {
        record.runtime.checkpoint = Some(checkpoint::Cursor::new(record));
    }
    record.runtime.next_poll_at_ms = Some(now);
    record.updated_at_ms = now;
    record.history_push(
        now,
        "started",
        Some(format!(
            "固定源 {}@{}，目标 {}@{}",
            prepared.source_id,
            prepared.source_version,
            prepared.target_id,
            prepared.target_version
        )),
        None,
    );
}

fn start_group(
    runtime: &Runtime,
    store: &Store,
    mut parent: SyncRecord,
    now: u64,
) -> Result<Value, ApiError> {
    if parent.status == SyncStatus::Running {
        return attach_group_value(runtime, store, &parent);
    }
    if parent.status != SyncStatus::Draft {
        return Err(ApiError::conflict("sync_already_started")
            .message("该同步已经启动过；暂停后请使用恢复。"));
    }
    let mut children = load_group_children(store, &parent).map_err(|_| store_error())?;
    if children.is_empty() {
        return Err(ApiError::conflict("group_discovery_required")
            .path("/tables")
            .message("请先完成整库发现和成员预检。"));
    }
    let mut prepared = Vec::with_capacity(children.len());
    for child in &children {
        match child.status {
            SyncStatus::Draft => prepared.push(Some(prepare_start(runtime, store, child)?)),
            SyncStatus::Running | SyncStatus::Completed => prepared.push(None),
            _ => {
                return Err(ApiError::conflict("group_member_state_invalid")
                    .message("多表成员状态不允许启动该群组。"));
            }
        }
    }
    for (child, prepared) in children.iter_mut().zip(prepared) {
        if let Some(prepared) = prepared {
            apply_start(child, &prepared, now);
        }
    }
    if let Some(first) = children.first() {
        parent.source.clone_from(&first.source);
        parent.target.clone_from(&first.target);
    }
    parent.status = SyncStatus::Running;
    parent.runtime = SyncRun::initial(&parent.id);
    parent.runtime.next_poll_at_ms = Some(now);
    parent.updated_at_ms = now;
    parent.history_push(
        now,
        "started",
        Some(format!(
            "启动多表同步：{} 个独立提交单元",
            parent.group_tables.as_ref().map_or(0, Vec::len)
        )),
        None,
    );
    store_group(store, &parent, &children).map_err(|_| store_error())?;
    runtime.wake_sync_ids(std::slice::from_ref(&parent.id));
    attach_group_value(runtime, store, &parent)
}

pub(crate) fn start(
    runtime: &Runtime,
    store: &mut Store,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let mut record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    if record.group_tables.is_some() {
        return start_group(runtime, store, record, unix_ms());
    }
    if record.group_parent.is_some() {
        return Err(
            ApiError::conflict("group_member_managed").message("请通过父多表任务启动该成员。")
        );
    }
    if record.status != SyncStatus::Draft {
        return Err(ApiError::conflict("sync_already_started")
            .message("该同步已经启动过；暂停后请使用恢复。"));
    }
    let prepared = prepare_start(runtime, store, &record)?;
    let now = unix_ms();
    apply_start(&mut record, &prepared, now);
    store_record(store, &record).map_err(|_| store_error())?;
    runtime.wake_sync_ids(std::slice::from_ref(&record.id));
    attach_group_value(runtime, store, &record)
}

pub(crate) fn pause(
    runtime: &Runtime,
    store: &mut Store,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    let group = record.group_tables.is_some();
    request_pause(store, record, false)?;
    if group {
        let latest = load_record(store, &params.sync_id)
            .map_err(|_| store_error())?
            .ok_or_else(store_error)?;
        for child in load_group_children(store, &latest).map_err(|_| store_error())? {
            if child.status == SyncStatus::Running {
                request_pause(store, child, true)?;
            }
        }
    }
    runtime.wake_sync_ids(std::slice::from_ref(&params.sync_id));
    let record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(store_error)?;
    attach_group_value(runtime, store, &record)
}

// The controller can commit a batch between the API read and write. Reapply
// only the pause intent to the latest record, never a stale checkpoint cursor.
fn request_pause(store: &Store, mut record: SyncRecord, member: bool) -> Result<(), ApiError> {
    const MAX_ATTEMPTS: usize = 4;
    for attempt in 1..=MAX_ATTEMPTS {
        match record.status {
            SyncStatus::Running => {}
            SyncStatus::Pausing | SyncStatus::Paused => return Ok(()),
            SyncStatus::Completed if member => return Ok(()),
            SyncStatus::Completed => {
                return Err(ApiError::conflict("sync_completed").message("同步已完成，无需暂停。"));
            }
            SyncStatus::Failed => {
                let message = if member {
                    "多表成员已失败，请先按诊断处理。"
                } else {
                    "同步已失败，请先按诊断处理，再校准或重建任务。"
                };
                return Err(ApiError::conflict("sync_failed").message(message));
            }
            SyncStatus::Draft => {
                let message = if member {
                    "多表成员尚未启动。"
                } else {
                    "同步尚未启动。"
                };
                return Err(ApiError::invalid("sync_not_started").message(message));
            }
        }
        let now = unix_ms();
        record.status = SyncStatus::Pausing;
        record.runtime.pause_requested = true;
        record.updated_at_ms = now;
        record.history_push(now, "pause_requested", None, None);
        // A failed/pausing group may have resumed between the controller's
        // scan and the child read. Resume need not rewrite running children.
        // Fence the parent and member together on every attempt, including
        // retries after a concurrent checkpoint.
        let write = if member && let Some(id) = &record.group_parent {
            let parent = load_record(store, id)
                .map_err(|_| store_error())?
                .ok_or_else(store_error)?;
            if !matches!(parent.status, SyncStatus::Pausing | SyncStatus::Failed) {
                return Ok(());
            }
            store_group(store, &parent, std::slice::from_ref(&record))
        } else {
            store_record(store, &record)
        };
        match write {
            Ok(()) => return Ok(()),
            Err(super::store::SYNC_STALE_REVISION) if attempt < MAX_ATTEMPTS => {
                let latest = load_record(store, &record.id)
                    .map_err(|_| store_error())?
                    .ok_or_else(store_error)?;
                if latest.revision != record.revision
                    || latest.runtime.generation != record.runtime.generation
                {
                    return Err(ApiError::conflict("sync_revision_conflict")
                        .message("同步配置或代次已变化，请重新读取后再暂停。"));
                }
                record = latest;
            }
            Err(super::store::SYNC_STALE_REVISION) => break,
            Err(_) => return Err(store_error()),
        }
    }
    Err(ApiError::conflict("sync_revision_conflict")
        .retryable(true)
        .message("同步进度正在更新，请重试暂停。"))
}

fn resume_group(
    runtime: &Runtime,
    store: &Store,
    mut parent: SyncRecord,
    now: u64,
) -> Result<Value, ApiError> {
    match parent.status {
        SyncStatus::Paused | SyncStatus::Pausing | SyncStatus::Failed => {
            let mut changes = Vec::new();
            for mut child in load_group_children(store, &parent).map_err(|_| store_error())? {
                match child.status {
                    SyncStatus::Failed if child.runtime.checkpoint.is_none() => {
                        return Err(ApiError::conflict("sync_failed").message(format!(
                            "成员 {} 已失败且没有可重试的持久检查点，请先诊断并单独校准。",
                            child.id
                        )));
                    }
                    SyncStatus::Paused | SyncStatus::Pausing | SyncStatus::Failed => {
                        child.runtime.last_error = None;
                        child.status = SyncStatus::Running;
                        child.runtime.pause_requested = false;
                        child.runtime.next_poll_at_ms = Some(now);
                        child.updated_at_ms = now;
                        child.history_push(now, "resumed", None, None);
                        changes.push(child);
                    }
                    SyncStatus::Draft if child.require_empty => {
                        child.checks = Checks {
                            generation: child.checks.generation,
                            ..Checks::default()
                        };
                        changes.push(child);
                    }
                    SyncStatus::Running | SyncStatus::Completed | SyncStatus::Draft => {}
                }
            }
            parent.runtime.last_error = None;
            parent.status = SyncStatus::Running;
            parent.runtime.pause_requested = false;
            parent.runtime.next_poll_at_ms = Some(now);
            parent.updated_at_ms = now;
            parent.history_push(now, "resumed", None, None);
            store_group(store, &parent, &changes).map_err(|_| store_error())?;
            runtime.wake_sync_ids(std::slice::from_ref(&parent.id));
        }
        SyncStatus::Running => {}
        SyncStatus::Completed => {
            return Err(ApiError::conflict("sync_completed").message("同步已完成，无需恢复。"));
        }
        SyncStatus::Draft => {
            return Err(ApiError::invalid("sync_not_started").message("同步尚未启动。"));
        }
    }
    let refreshed = load_record(store, &parent.id)
        .map_err(|_| store_error())?
        .ok_or_else(store_error)?;
    attach_group_value(runtime, store, &refreshed)
}

pub(crate) fn resume(
    runtime: &Runtime,
    store: &mut Store,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let mut record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    if record.retirement.is_some() {
        return Err(ApiError::conflict("sync_retired"));
    }
    if record.group_tables.is_some() {
        return resume_group(runtime, store, record, unix_ms());
    }
    match record.status {
        SyncStatus::Failed if record.runtime.checkpoint.is_none() => {
            return Err(ApiError::conflict("sync_failed")
                .message("同步已失败；请按诊断修复后预览并确认校准。"));
        }
        SyncStatus::Paused | SyncStatus::Pausing | SyncStatus::Failed => {
            let now = unix_ms();
            record.runtime.last_error = None;
            record.status = SyncStatus::Running;
            record.runtime.pause_requested = false;
            record.runtime.next_poll_at_ms = Some(now);
            record.updated_at_ms = now;
            record.history_push(now, "resumed", None, None);
            store_record(store, &record).map_err(|_| store_error())?;
            runtime.wake_sync_ids(std::slice::from_ref(&record.id));
        }
        SyncStatus::Running => {}
        SyncStatus::Completed => {
            return Err(ApiError::conflict("sync_completed").message("同步已完成，无需恢复。"));
        }
        SyncStatus::Draft => {
            return Err(ApiError::invalid("sync_not_started").message("同步尚未启动。"));
        }
    }
    let record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(store_error)?;
    attach_group_value(runtime, store, &record)
}

fn calibratable(record: &SyncRecord) -> Result<(), ApiError> {
    if event_target(record).is_some() {
        return Err(ApiError::conflict("event_rebase_unsupported")
            .message("事件日志不能覆盖校准，请保留原进度，使用独立目标重建。"));
    }
    if record.retirement.is_some() {
        return Err(ApiError::conflict("sync_retired"));
    }
    if record.runtime.checkpoint.is_some() && record.runtime.pending.is_some() {
        return Err(
            ApiError::conflict("outputs_pending").message("必须先按原决议完成目标提交并确认。")
        );
    }
    match record.status {
        SyncStatus::Paused | SyncStatus::Failed => Ok(()),
        SyncStatus::Running => {
            Err(ApiError::conflict("sync_running").message("请先暂停并等待安全暂停点，再校准。"))
        }
        SyncStatus::Pausing => Err(ApiError::conflict("sync_pausing")
            .retryable(true)
            .message("正在等待安全暂停点，请稍后再校准。")),
        SyncStatus::Completed => Err(ApiError::conflict("sync_completed")
            .message("仅快照同步已完成；如需重新建立基线，请新建同步任务。")),
        SyncStatus::Draft => {
            Err(ApiError::invalid("sync_not_started").message("同步尚未启动，无需校准。"))
        }
    }
}

fn calibration_scope(record: &SyncRecord) -> Value {
    json!({
        "action": "rebuild_baseline",
        "summary": "重新读取源表当前一致快照作为新基线，并在目标端单事务内覆盖全部源键、删除目标端多余行。",
        "affectedTable": record.table,
        "source": {
            "workerId": record.worker_id,
            "profile": record.source.as_ref().and_then(|endpoint| endpoint.config.get("profile")),
            "readsAllRows": true,
            "newSnapshotId": format!("{}-g{}", record.id, record.runtime.generation.saturating_add(1)),
        },
        "target": {
            "workerId": record.worker_id,
            "profile": record.target.as_ref().and_then(|endpoint| endpoint.config.get("profile")),
            "overwritesMatchingKeys": true,
            "deletesExtraTargetRows": true,
            "destructive": true,
        },
        "lineage": {
            "previousGeneration": record.runtime.generation,
            "previousSourceHandle": record.runtime.source_handle,
            "previousAppliedSeq": record.runtime.applied.seq,
            "previousAppliedHead": record.runtime.applied.last_handle,
            "oldHandlesRemainStale": true,
        },
        "notAffected": ["目标表中目标列约定之外的额外目标列不会被自动删除；危险结构变化仍会被阻止"],
    })
}

pub(crate) fn calibration_preview(
    runtime: &Runtime,
    store: &Store,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    if record.group_tables.is_some() {
        return Err(ApiError::conflict("group_calibration_unsupported")
            .message("多表同步需通过成员任务独立校准；父任务不提供跨表整体校准。"));
    }
    calibratable(&record)?;
    Ok(json!({
        "syncId": record.id,
        "status": record.status,
        "mode": record.mode,
        "scope": calibration_scope(&record),
        "requiresConfirmation": true,
        "lastValid": last_valid(&record),
        "diagnostics": diagnostics_view(runtime, &record),
    }))
}

pub(crate) fn calibrate(
    runtime: &Runtime,
    store: &mut Store,
    identity: &str,
    input: &Value,
) -> Result<Value, ApiError> {
    let params: IdInput = parse(input)?;
    let mut record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(|| ApiError::failed("sync_not_found").path("/syncId"))?;
    if record.group_tables.is_some() {
        return Err(ApiError::conflict("group_calibration_unsupported")
            .message("多表同步需通过成员任务独立校准；父任务不提供跨表整体校准。"));
    }
    calibratable(&record)?;
    let now = unix_ms();
    let scope = calibration_scope(&record);
    let previous_status = record.status.as_str().to_owned();
    let previous_source_handle = record.runtime.source_handle.clone();
    let previous_sink_seq = record.runtime.applied.seq;
    let previous_head = record.runtime.applied.last_handle.clone();
    let next_generation = record
        .runtime
        .generation
        .checked_add(1)
        .ok_or_else(|| ApiError::failed("generation_exhausted"))?;
    // Keep cumulative target statistics, but start a fresh source chain.
    let applied = record.runtime.applied.clone();
    let calibrations = {
        let mut list = record.runtime.calibrations.clone();
        list.push(CalibrationRecord {
            generation: next_generation,
            requested_at_ms: now,
            confirmed_by: identity.to_owned(),
            previous_status,
            previous_source_handle,
            previous_sink_seq,
            previous_head,
            scope: scope.clone(),
        });
        if list.len() > MAX_CALIBRATIONS {
            let overflow = list.len() - MAX_CALIBRATIONS;
            list.drain(0..overflow);
        }
        list
    };
    let native = record.runtime.checkpoint.is_some();
    record.ranges = None;
    record.runtime = SyncRun {
        checkpoint: None,
        generation: next_generation,
        snapshot_id: format!("{}-g{next_generation}", record.id),
        attempt: record.runtime.attempt,
        active_job_id: None,
        active_step: None,
        pending: None,
        source_handle: None,
        applied,
        base: BaseProgress::default(),
        incremental: IncrementalStats::default(),
        source_position: None,
        source_finished_at_ms: None,
        last_error: None,
        pause_requested: false,
        next_poll_at_ms: Some(now),
        calibrations,
        lag: LagStats {
            state: "rebaselining".into(),
            ..LagStats::default()
        },
    };
    if native {
        record.runtime.checkpoint = Some(checkpoint::Cursor::new(&record));
    }
    record.status = SyncStatus::Running;
    record.updated_at_ms = now;
    record.history_push(
        now,
        "calibration_started",
        Some(format!(
            "执行代次 {next_generation}：重读源快照作为新基线，目标端对账覆盖并删除多余键"
        )),
        None,
    );
    store_record(store, &record).map_err(|_| store_error())?;
    runtime.wake_sync_ids(std::slice::from_ref(&record.id));
    let record = load_record(store, &params.sync_id)
        .map_err(|_| store_error())?
        .ok_or_else(store_error)?;
    Ok(record_value(runtime, &record))
}

// ---------------------------------------------------------------------------
// Controller: ticks and batch transitions
// ---------------------------------------------------------------------------

fn error_from_job(event: &Value, step: ActiveStep, now: u64) -> SyncError {
    let (code, path, message) = parse_job_error(&event["error"]);
    SyncError {
        code,
        path,
        message,
        job_id: event["job_id"].as_str().map(str::to_owned),
        step: Some(step.code().to_owned()),
        at_ms: now,
    }
}

fn fail_record(record: &mut SyncRecord, error: SyncError, now: u64) {
    record.status = SyncStatus::Failed;
    record.runtime.active_job_id = None;
    record.runtime.active_step = None;
    record.runtime.next_poll_at_ms = None;
    record.runtime.pause_requested = false;
    record.runtime.last_error = Some(error.clone());
    if let Some(pending) = record.runtime.pending.as_ref()
        && pending.kind != BatchKind::Incremental
    {
        record.runtime.base.state = "failed".into();
    }
    record.updated_at_ms = now;
    record.history_push(
        now,
        "sync_failed",
        Some(format!(
            "{} {}",
            error.code,
            error.message.clone().unwrap_or_default()
        )),
        error.job_id.as_deref(),
    );
}

fn job_id_for(record: &SyncRecord, attempt: u64, step: ActiveStep) -> String {
    format!(
        "s-{}-{}-{attempt}-{}",
        record.id,
        record.runtime.generation,
        step.code()
    )
}

fn build_source_submit(
    runtime: &Runtime,
    record: &SyncRecord,
    step: ActiveStep,
) -> Result<crate::plugin::PluginRun, ApiError> {
    let source = record
        .source
        .clone()
        .ok_or_else(|| required_field("/source"))?;
    let config = if step == ActiveStep::SourceBase {
        source_base_config(record, false)
    } else {
        let cdc = record.runtime.source_handle.as_deref().ok_or_else(|| {
            ApiError::failed("sync_missing_source_handle")
                .message("缺少可续读的源句柄，无法增量轮询。")
        })?;
        source_incremental_config(record, cdc)
    };
    let payload = RunPayload {
        operation: Some("snapshot".into()),
        config,
        input: ranges::input(record, step, 0),
    };
    runtime
        .prepare_run(&source.plugin.id, &source.plugin.version, &payload)
        .map_err(|error| plugin_error_at(error, "source"))
}

fn sink_input(record: &SyncRecord, pending: &PendingBatch) -> Value {
    let mut input = json!({"batch": pending.handle});
    if record.require_empty && pending.kind == BatchKind::Base {
        input["requireEmpty"] = json!(true);
    }
    input
}

fn build_sink_submit(
    runtime: &Runtime,
    record: &SyncRecord,
    pending: &PendingBatch,
) -> Result<crate::plugin::PluginRun, ApiError> {
    let target = record
        .target
        .clone()
        .ok_or_else(|| required_field("/target"))?;
    let operation = match pending.kind {
        BatchKind::Rebase => "rebase",
        _ => "apply",
    };
    let payload = RunPayload {
        operation: Some(operation.into()),
        config: target_config(record),
        input: sink_input(record, pending),
    };
    runtime
        .prepare_run(&target.plugin.id, &target.plugin.version, &payload)
        .map_err(|error| plugin_error_at(error, "target"))
}

fn schedule_next(
    runtime: &Runtime,
    store: &Store,
    record: &mut SyncRecord,
    now: u64,
) -> Result<(), ApiError> {
    if record.runtime.active_job_id.is_some() {
        return Ok(());
    }
    if let Some(pending) = record.runtime.pending.clone() {
        if record.runtime.checkpoint.is_some() {
            checkpoint::verify_pending(store, record).map_err(ApiError::failed)?;
        }
        let run = build_sink_submit(runtime, record, &pending)?;
        let step = match pending.kind {
            BatchKind::Base => ActiveStep::SinkBase,
            BatchKind::Rebase => ActiveStep::SinkRebase,
            BatchKind::Incremental => ActiveStep::SinkIncremental,
        };
        return submit_next(runtime, store, record, step, run, now);
    }
    if record.status == SyncStatus::Pausing || record.runtime.pause_requested {
        record.status = SyncStatus::Paused;
        record.runtime.pause_requested = false;
        record.runtime.next_poll_at_ms = None;
        record.updated_at_ms = now;
        record.history_push(now, "paused", Some("已在批次边界暂停".into()), None);
        store_record(store, record).map_err(|_| store_error())?;
        return Ok(());
    }
    if record.status != SyncStatus::Running {
        return Ok(());
    }
    if record.mode == SyncMode::SnapshotOnly && record.runtime.base.state == "done" {
        record.status = SyncStatus::Completed;
        record.runtime.next_poll_at_ms = None;
        record.updated_at_ms = now;
        record.history_push(now, "completed", Some("仅快照同步完成".into()), None);
        store_record(store, record).map_err(|_| store_error())?;
        return Ok(());
    }
    let step = if record.runtime.base.state == "pending" {
        ActiveStep::SourceBase
    } else if record.mode.includes_incremental() {
        if record.runtime.next_poll_at_ms.is_some_and(|at| at > now) {
            return Ok(());
        }
        ActiveStep::SourceIncremental
    } else {
        return Ok(());
    };
    let run = build_source_submit(runtime, record, step)?;
    submit_next(runtime, store, record, step, run, now)
}

fn submit_next(
    runtime: &Runtime,
    store: &Store,
    record: &mut SyncRecord,
    step: ActiveStep,
    run: crate::plugin::PluginRun,
    now: u64,
) -> Result<(), ApiError> {
    let endpoint = if step.is_source() {
        &record.source
    } else {
        &record.target
    };
    if endpoint.as_ref().and_then(|e| e.plugin.digest.as_ref()) != Some(&run.plugin.digest) {
        return Err(ApiError::conflict("artifact_mismatch"));
    }
    let endpoint = endpoint
        .as_ref()
        .ok_or_else(|| ApiError::failed("sync_endpoint_missing"))?;
    let plugin = check_plugin(
        runtime,
        endpoint,
        if step.is_source() {
            "/source/plugin"
        } else {
            "/target/plugin"
        },
        step.is_source(),
    )?;
    if plugin.manifest.native_plugin() != record.runtime.checkpoint.is_some() {
        return Err(ApiError::conflict("sync_checkpoint_mismatch"));
    }
    record.runtime.attempt = record
        .runtime
        .attempt
        .checked_add(1)
        .ok_or_else(|| ApiError::failed("attempt_exhausted"))?;
    let attempt = record.runtime.attempt;
    let job_id = job_id_for(record, attempt, step);
    record.runtime.active_job_id = Some(job_id.clone());
    record.runtime.active_step = Some(step);
    record.updated_at_ms = now;
    record.history_push(now, "job_submitted", None, Some(&job_id));
    store_record(store, record).map_err(|_| store_error())?;
    match ranges::dispatch(runtime, record, &job_id, run) {
        Ok(_) => Ok(()),
        Err(reason) => {
            let error = SyncError {
                code: reason,
                path: None,
                message: Some("同步子作业提交被拒绝。".into()),
                job_id: Some(job_id),
                step: Some(step.code().to_owned()),
                at_ms: now,
            };
            record.status = SyncStatus::Failed;
            record.runtime.active_job_id = None;
            record.runtime.active_step = None;
            record.runtime.next_poll_at_ms = None;
            record.runtime.last_error = Some(error.clone());
            record.updated_at_ms = now;
            record.history_push(
                now,
                "sync_failed",
                Some(format!(
                    "{} {}",
                    error.code,
                    error.message.clone().unwrap_or_default()
                )),
                error.job_id.as_deref(),
            );
            store_record(store, record).map_err(|_| store_error())?;
            Ok(())
        }
    }
}

fn as_u64(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(Value::as_u64)
}

fn parse_handle(value: &Value, key: &str) -> Option<String> {
    let handle = value.get(key).and_then(Value::as_str)?;
    (handle.len() == 32
        && handle
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
    .then(|| handle.to_owned())
}

fn accept_idle(record: &mut SyncRecord, result: &Value, now: u64) -> Result<(), String> {
    let s = &result["snapshot"];
    let run = &mut record.runtime;
    if run.pending.is_some()
        || run.source_handle.is_none()
        || run.source_handle != run.applied.last_handle
        || run.checkpoint.as_ref().is_none_or(|c| c.pending_output)
        || s["parent"].as_str() != run.source_handle.as_deref()
        || s["snapshotId"] != run.snapshot_id
        || s["table"].as_str() != record.table.as_deref()
        || s["idle"] != true
        || !s["position"].is_object()
        || run.source_position.as_ref() != s.get("position")
        || s.get("handle").is_some()
        || s["changes"] != 0
        || s["transactions"] != 0
        || s["ddlEvents"] != 0
    {
        return Err("invalid_idle_snapshot".into());
    }
    run.incremental.empty_batches = run.incremental.empty_batches.saturating_add(1);
    run.incremental.last_batch_changes = 0;
    run.incremental.last_batch_transactions = 0;
    run.incremental.last_batch_at_ms = Some(now);
    run.source_finished_at_ms = Some(now);
    run.next_poll_at_ms = Some(now.saturating_add(record.poll_interval_ms));
    run.lag.state = "idle".into();
    run.lag.observe_source(s, now);
    run.lag.end_to_end_lag_ms = None;
    Ok(())
}

fn process_source_result(
    record: &mut SyncRecord,
    step: ActiveStep,
    result: &Value,
    now: u64,
) -> Result<(), String> {
    let snapshot = result
        .get("snapshot")
        .ok_or_else(|| "invalid_source_result".to_owned())?;
    let handle =
        parse_handle(snapshot, "handle").ok_or_else(|| "invalid_source_handle".to_owned())?;
    let parent = snapshot.get("parent").and_then(Value::as_str);
    let base = snapshot.get("base");
    let transactions = as_u64(snapshot, "transactions").unwrap_or(0);
    let changes = as_u64(snapshot, "changes").unwrap_or(0);
    let position = snapshot.get("position").cloned();
    let rebase = record
        .runtime
        .calibrations
        .last()
        .is_some_and(|calibration| calibration.generation == record.runtime.generation);
    let run = &mut record.runtime;
    run.source_finished_at_ms = Some(now);
    if let Some(position) = &position {
        run.source_position = Some(position.clone());
    }
    match step {
        ActiveStep::SourceBase => {
            if parent.is_some() {
                return Err("unexpected_source_parent".into());
            }
            let base = base.ok_or_else(|| "invalid_source_base".to_owned())?;
            let rows = as_u64(base, "rowCount").unwrap_or(0);
            let shards = as_u64(snapshot, "shardCount").unwrap_or(0);
            let merged = base.get("merged");
            run.base.state = "done_source".into();
            run.base.rows_read = Some(rows);
            run.base.shards = Some(shards);
            run.base.transactions = merged.and_then(|merged| as_u64(merged, "transactions"));
            run.base.merged_changes = merged.and_then(|merged| as_u64(merged, "changes"));
            run.source_handle = Some(handle.clone());
            run.pending = Some(PendingBatch {
                kind: if rebase {
                    BatchKind::Rebase
                } else {
                    BatchKind::Base
                },
                handle,
                parent: None,
                changes: 0,
                transactions: 0,
                rows,
                shards,
                position,
                source_finished_at_ms: now,
            });
            record.history_push(
                now,
                "source_batch_ready",
                Some(if rebase {
                    format!("校准基线 {rows} 行 / {shards} 片，等待目标端对账覆盖")
                } else {
                    format!("全量基线 {rows} 行 / {shards} 片，等待写入目标")
                }),
                None,
            );
        }
        ActiveStep::SourceIncremental => {
            if parent != run.source_handle.as_deref() {
                return Err("source_parent_mismatch".into());
            }
            run.source_handle = Some(handle.clone());
            run.pending = Some(PendingBatch {
                kind: BatchKind::Incremental,
                handle: handle.clone(),
                parent: parent.map(str::to_owned),
                changes,
                transactions,
                rows: 0,
                shards: 0,
                position,
                source_finished_at_ms: now,
            });
            run.lag.state = "catching_up".into();
            run.lag.observe_source(snapshot, now);
            run.lag.backlog_batches = 1;
            run.lag.backlog_changes = changes;
            run.lag.end_to_end_lag_ms = None;
            record.history_push(
                now,
                "source_batch_ready",
                Some(format!(
                    "增量源批次：{transactions} 个事务、{changes} 条变更，等待写入目标"
                )),
                None,
            );
        }
        _ => return Err("unexpected_source_step".into()),
    }
    Ok(())
}

fn process_sink_result(
    record: &mut SyncRecord,
    pending: PendingBatch,
    result: &Value,
    now: u64,
) -> Result<(), String> {
    let sink = result
        .get("sink")
        .ok_or_else(|| "invalid_sink_result".to_owned())?;
    let handle = sink
        .get("handle")
        .and_then(Value::as_str)
        .ok_or_else(|| "invalid_sink_handle".to_owned())?;
    if handle != pending.handle {
        return Err("sink_handle_mismatch".into());
    }
    let applied = sink
        .get("applied")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let already = sink
        .get("alreadyApplied")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !applied && !already {
        return Err("sink_not_applied".into());
    }
    let seq = as_u64(sink, "seq").unwrap_or(0);
    let run = &mut record.runtime;
    let new_seq = run.applied.last_result_seq != Some(seq);
    if new_seq {
        run.applied.last_result_seq = Some(seq);
        run.applied.batches = run.applied.batches.saturating_add(1);
        run.applied.rows = run
            .applied
            .rows
            .saturating_add(as_u64(sink, "rows").unwrap_or(0));
        run.applied.written = run
            .applied
            .written
            .saturating_add(as_u64(sink, "written").unwrap_or(0));
        run.applied.deleted = run
            .applied
            .deleted
            .saturating_add(as_u64(sink, "deleted").unwrap_or(0));
        run.applied.transactions = run
            .applied
            .transactions
            .saturating_add(as_u64(sink, "transactions").unwrap_or(0));
        run.applied.schema_version =
            as_u64(sink, "schemaVersion").unwrap_or(run.applied.schema_version);
        run.applied.last_handle = Some(pending.handle.clone());
        run.applied.last_commit_at_ms = Some(now);
    }
    run.applied.seq = seq;
    match pending.kind {
        BatchKind::Base | BatchKind::Rebase => {
            run.base.state = "done".into();
            run.base.rows_read = Some(run.base.rows_read.unwrap_or(pending.rows));
            run.base.shards = Some(run.base.shards.unwrap_or(pending.shards));
            run.base.completed_at_ms = Some(now);
            run.lag.state = if record.mode.includes_incremental() {
                "idle".into()
            } else {
                "disabled".into()
            };
            run.lag.backlog_batches = 0;
            run.lag.backlog_changes = 0;
            run.lag.end_to_end_lag_ms = None;
            run.lag.measured_at_ms = Some(now);
            run.next_poll_at_ms = Some(now);
            record.history_push(
                now,
                "base_applied",
                Some(format!(
                    "目标第 {seq} 批：写入 {} 行、删除 {} 行{}",
                    as_u64(sink, "written").unwrap_or(0),
                    as_u64(sink, "deleted").unwrap_or(0),
                    if pending.kind == BatchKind::Rebase {
                        "（校准新基线）"
                    } else {
                        ""
                    }
                )),
                None,
            );
        }
        BatchKind::Incremental => {
            if new_seq {
                run.incremental.batches = run.incremental.batches.saturating_add(1);
                if pending.changes > 0 {
                    run.incremental.transactions = run
                        .incremental
                        .transactions
                        .saturating_add(pending.transactions);
                    run.incremental.changes =
                        run.incremental.changes.saturating_add(pending.changes);
                } else {
                    run.incremental.empty_batches = run.incremental.empty_batches.saturating_add(1);
                }
                run.incremental.last_batch_changes = pending.changes;
                run.incremental.last_batch_transactions = pending.transactions;
                run.incremental.last_batch_at_ms = Some(now);
            }
            run.lag.backlog_batches = 0;
            run.lag.backlog_changes = 0;
            run.lag.measured_at_ms = Some(now);
            run.lag.source_gap_bytes = run.lag.after_ack_gap_bytes.take();
            if pending.changes > 0 {
                run.lag.end_to_end_lag_ms = now.checked_sub(pending.source_finished_at_ms);
                run.lag.clock_invalid |= run.lag.end_to_end_lag_ms.is_none();
                if !run.lag.clock_invalid {
                    run.lag.source_to_ack_ms =
                        run.lag.source_commit_ms.and_then(|t| now.checked_sub(t));
                }
                run.lag.state = if run.lag.end_to_end_lag_ms.is_some() {
                    "healthy"
                } else {
                    "unknown"
                }
                .into();
                run.lag.last_end_to_end_lag_ms = run.lag.end_to_end_lag_ms;
            } else {
                run.lag.state = "idle".into();
                run.lag.end_to_end_lag_ms = None;
            }
            run.next_poll_at_ms = Some(now.saturating_add(record.poll_interval_ms));
            record.history_push(
                now,
                "incremental_applied",
                Some(format!(
                    "目标第 {seq} 批：{} 个事务、{} 条变更，写入 {}、删除 {}",
                    pending.transactions,
                    pending.changes,
                    as_u64(sink, "written").unwrap_or(0),
                    as_u64(sink, "deleted").unwrap_or(0)
                )),
                None,
            );
        }
    }
    record.runtime.pending = None;
    Ok(())
}

fn tick_running(
    runtime: &Runtime,
    store: &Store,
    record: &mut SyncRecord,
    now: u64,
) -> Result<(), ApiError> {
    if record.status != SyncStatus::Running && record.status != SyncStatus::Pausing {
        return Ok(());
    }
    let mut dirty = false;
    let mut checkpoint_write = None;
    if record.runtime.active_step == Some(ActiveStep::SourceBase)
        && record
            .ranges
            .as_ref()
            .is_some_and(ranges::Progress::reading)
        && let Some(base) = record.runtime.active_job_id.clone()
    {
        dirty = match ranges::poll(runtime, record, &base, now) {
            Ok(changed) => changed,
            Err(code) => {
                fail_record(
                    record,
                    SyncError {
                        code,
                        path: Some("/rangeShards".into()),
                        message: Some("分片读取失败，尚未提交目标。".into()),
                        job_id: Some(base),
                        step: Some("srcbase".into()),
                        at_ms: now,
                    },
                    now,
                );
                true
            }
        };
    } else if let Some(active_step) = record.runtime.active_step
        && let Some(job_id) = record.runtime.active_job_id.clone()
    {
        let event = runtime
            .execute(Command::Status(job_id.clone()))
            .unwrap_or(Value::Null);
        if event["event"] == "rejected" {
            if event["reason"].as_str() == Some("job_not_found") {
                // The record was saved before submitting; a crash may have left
                // no scheduler job behind. Rebuild the same control step with a
                // fresh attempt; completed job results are still idempotent.
                record.runtime.active_job_id = None;
                record.runtime.active_step = None;
                record.runtime.attempt = record.runtime.attempt.saturating_add(1);
                dirty = true;
            }
        } else if event["event"] == "job" {
            match event["state"].as_str() {
                Some("Completed") => {
                    let result = event.get("result").cloned().unwrap_or(Value::Null);
                    record.runtime.active_job_id = None;
                    record.runtime.active_step = None;
                    let outcome = if record.range_shards > 1
                        && active_step == ActiveStep::SourceBase
                        && record.ranges.is_none()
                    {
                        ranges::accept_plan(record, &result).map_err(|code| SyncError {
                            code,
                            path: Some("/rangeShards".into()),
                            message: Some("源端分片计划无效。".into()),
                            job_id: Some(job_id.clone()),
                            step: Some("srcbase".into()),
                            at_ms: now,
                        })
                    } else if active_step == ActiveStep::SourceIncremental
                        && result["snapshot"]["idle"] == true
                    {
                        accept_idle(record, &result, now).map_err(|code| SyncError {
                            code,
                            path: None,
                            message: Some("空闲响应与已确认位点不一致，已停写。".into()),
                            job_id: Some(job_id.clone()),
                            step: Some(active_step.code().into()),
                            at_ms: now,
                        })
                    } else if record.runtime.checkpoint.is_some() {
                        checkpoint::complete(store, record, active_step, &result, now)
                            .map(|commit| checkpoint_write = Some(commit.mutation))
                            .map_err(|code| SyncError {
                                code,
                                path: None,
                                message: Some("检查点验证失败，已停止推进。".into()),
                                job_id: Some(job_id.clone()),
                                step: Some(active_step.code().to_owned()),
                                at_ms: now,
                            })
                    } else if active_step.is_source() {
                        match process_source_result(record, active_step, &result, now) {
                            Ok(()) => Ok(()),
                            Err(code) => Err(SyncError {
                                code,
                                path: None,
                                message: Some("源端成功响应不符合同步协议，已停止推进。".into()),
                                job_id: Some(job_id.clone()),
                                step: Some(active_step.code().to_owned()),
                                at_ms: now,
                            }),
                        }
                    } else {
                        let pending = record.runtime.pending.clone().ok_or_else(|| SyncError {
                            code: "sync_missing_pending_batch".into(),
                            path: None,
                            message: Some("缺少待写入的目标批次记录。".into()),
                            job_id: Some(job_id.clone()),
                            step: Some(active_step.code().to_owned()),
                            at_ms: now,
                        });
                        match pending {
                            Ok(pending) => match process_sink_result(record, pending, &result, now)
                            {
                                Ok(()) => Ok(()),
                                Err(code) => Err(SyncError {
                                    code,
                                    path: None,
                                    message: Some(
                                        "目标端成功响应不符合同步协议，已停止推进。".into(),
                                    ),
                                    job_id: Some(job_id.clone()),
                                    step: Some(active_step.code().to_owned()),
                                    at_ms: now,
                                }),
                            },
                            Err(error) => Err(error),
                        }
                    };
                    if let Err(error) = outcome {
                        fail_record(record, error, now);
                    }
                    dirty = true;
                }
                Some("Failed") | Some("Cancelled") => {
                    let mut error = error_from_job(&event, active_step, now);
                    if event["state"] == "Cancelled" {
                        error.code = "cancelled".into();
                    }
                    fail_record(record, error, now);
                    dirty = true;
                }
                _ => {}
            }
        }
    }
    if dirty {
        record.updated_at_ms = now;
        store_transition(store, record, checkpoint_write).map_err(|_| store_error())?;
    }
    if record.status == SyncStatus::Failed {
        return Ok(());
    }
    if let Err(error) = schedule_next(runtime, store, record, now) {
        let sync_error = SyncError {
            code: error.code.clone(),
            path: error.path.clone(),
            message: error
                .message
                .clone()
                .or_else(|| Some("无法准备下一同步步骤。".into())),
            job_id: None,
            step: record
                .runtime
                .active_step
                .map(|step| step.code().to_owned()),
            at_ms: now,
        };
        fail_record(record, sync_error, now);
        store_record(store, record).map_err(|_| store_error())?;
    }
    Ok(())
}

fn tick_group(store: &Store, record: &mut SyncRecord, now: u64) -> bool {
    if !matches!(record.status, SyncStatus::Running | SyncStatus::Pausing) {
        return false;
    }
    let Ok(children) = load_group_children(store, record) else {
        return false;
    };
    if record.status == SyncStatus::Pausing {
        for child in children.iter().filter(|c| c.status == SyncStatus::Running) {
            let _ = request_pause(store, child.clone(), true);
        }
    }
    if let Some(failed) = children
        .iter()
        .find(|child| child.status == SyncStatus::Failed)
    {
        record.status = SyncStatus::Failed;
        record.runtime.last_error = failed.runtime.last_error.clone();
        record.runtime.next_poll_at_ms = None;
        record.updated_at_ms = now;
        record.history_push(
            now,
            "sync_failed",
            Some(format!("成员 {} 失败，多表同步已停止推进新批次", failed.id)),
            failed
                .runtime
                .last_error
                .as_ref()
                .and_then(|error| error.job_id.as_deref()),
        );
        return true;
    }
    let all_completed = children
        .iter()
        .all(|child| child.status == SyncStatus::Completed);
    if all_completed && !children.is_empty() {
        record.status = SyncStatus::Completed;
        record.runtime.next_poll_at_ms = None;
        record.updated_at_ms = now;
        record.history_push(now, "completed", Some("全部多表成员已完成".into()), None);
        return true;
    }
    let all_settled = children.iter().all(|child| {
        matches!(
            child.status,
            SyncStatus::Paused | SyncStatus::Completed | SyncStatus::Draft
        )
    });
    if all_settled
        && (record.status == SyncStatus::Pausing
            || (record.status == SyncStatus::Running
                && children
                    .iter()
                    .any(|child| child.status == SyncStatus::Paused)))
    {
        record.status = SyncStatus::Paused;
        record.runtime.pause_requested = false;
        record.runtime.next_poll_at_ms = None;
        record.updated_at_ms = now;
        record.history_push(
            now,
            "paused",
            Some("全部多表成员已在批次边界暂停".into()),
            None,
        );
        return true;
    }
    false
}

/// Persisted scheduling view for one sync record after a controller round.
///
/// `due_at_ms` is derived only from durable fields (`nextPollAtMs`,
/// `pollIntervalMs`, pause intent, pending batch and active job state); the
/// controller arms a monotonic wait from it. `fallback` is true while an
/// outstanding managed job exists whose terminal wake could be lost.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SyncSchedule {
    pub(crate) id: String,
    pub(crate) due_at_ms: Option<u64>,
    pub(crate) fallback: bool,
}

impl SyncSchedule {
    fn idle(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            due_at_ms: None,
            fallback: false,
        }
    }
}

fn checks_pending(record: &SyncRecord) -> bool {
    [record.checks.source.as_ref(), record.checks.target.as_ref()]
        .into_iter()
        .flatten()
        .any(|check| check.state == CheckStatus::Pending)
}

/// Derive the controller's next action deadline from persistent state only.
/// This is deliberately side-effect free so the timer view cannot drift from
/// what a reload of the record would decide.
fn sync_schedule(record: &SyncRecord, now: u64, tick_ms: u64) -> SyncSchedule {
    let id = record.id.clone();
    if record.retirement.is_some() {
        return SyncSchedule {
            id,
            due_at_ms: None,
            fallback: false,
        };
    }
    if record.group_tables.is_some() {
        // Group parents coordinate member records; members carry their own
        // timers and fallback hints. Draft discovery/check polling and the
        // opt-in automatic table refresh need a parent timer.
        let due_at_ms = if (record.status == SyncStatus::Draft && checks_pending(record))
            || (record.auto_include_tables && record.status == SyncStatus::Running)
        {
            Some(now.saturating_add(tick_ms))
        } else {
            None
        };
        return SyncSchedule {
            id,
            due_at_ms,
            fallback: false,
        };
    }
    match record.status {
        SyncStatus::Draft => {
            // Check jobs carry no managed sync id, so a draft with a pending
            // probe is polled on the configured controller cadence.
            let due_at_ms = checks_pending(record).then_some(now.saturating_add(tick_ms));
            SyncSchedule {
                id,
                due_at_ms,
                fallback: false,
            }
        }
        SyncStatus::Running | SyncStatus::Pausing => {
            // A managed job is in flight: wait for its terminal hint, with the
            // periodic fallback as the safety net for a lost hint. Pending
            // batches and pause boundaries are never hidden behind a poll
            // interval; they are settled by the next non-job round.
            let fallback = record.runtime.active_job_id.is_some();
            let due_at_ms = if fallback {
                None
            } else if record.runtime.pending.is_some()
                || record.status == SyncStatus::Pausing
                || record.runtime.pause_requested
            {
                // A persisted pending batch (including a checkpoint pending
                // output decision) always pre-empts the incremental poll timer:
                // schedule_next handles pending before `nextPollAtMs`.
                Some(now)
            } else {
                match record.runtime.next_poll_at_ms {
                    // Never schedule an incremental poll before the persisted
                    // deadline: `next_poll_at_ms` is computed from
                    // `pollIntervalMs` at the last completed batch.
                    Some(at) if at > now => Some(at),
                    _ => None,
                }
            };
            SyncSchedule {
                id,
                due_at_ms,
                fallback,
            }
        }
        _ => SyncSchedule {
            id,
            due_at_ms: None,
            fallback: false,
        },
    }
}

/// Apply exactly the old `tick_until` state machine to one loaded record. The
/// boolean `changed` result is persisted when the caller does not persist it
/// itself (`tick_running` persists its own transitions).
fn tick_record(
    runtime: &Runtime,
    store: &Store,
    record: &mut SyncRecord,
    now: u64,
) -> Result<(), &'static str> {
    if record.retirement.is_some() {
        return Ok(());
    }
    let changed = if record.group_tables.is_some() {
        if record.status == SyncStatus::Failed {
            // A failed group drains the remaining members at their own safe
            // boundaries. Retry on the next round after CAS conflicts.
            let mut drain_failed = false;
            for child in load_group_children(store, record)? {
                if child.status == SyncStatus::Running {
                    drain_failed |= request_pause(store, child, true).is_err();
                }
            }
            if drain_failed {
                return Err("sync_tick_conflict_or_storage_failure");
            }
            false
        } else if record.status == SyncStatus::Draft {
            let polled = tick_checks(runtime, record, now);
            match resolve_group_discovery(store, record, now) {
                Ok(true) => record
                    .checks
                    .source
                    .as_ref()
                    .is_some_and(|check| check.state == CheckStatus::Error),
                Ok(false) => polled,
                Err(_) => return Err("sync_tick_conflict_or_storage_failure"),
            }
        } else if tick_group(store, record, now) {
            true
        } else {
            if record.auto_include_tables && record.status == SyncStatus::Running {
                discovery::refresh(runtime, store, record, now)
                    .map_err(|_| "sync_tick_conflict_or_storage_failure")?;
            }
            false
        }
    } else {
        match record.status {
            SyncStatus::Draft => tick_checks(runtime, record, now),
            // tick_running persists its own transitions.
            SyncStatus::Running | SyncStatus::Pausing => {
                tick_running(runtime, store, record, now)
                    .map_err(|_| "sync_tick_conflict_or_storage_failure")?;
                false
            }
            _ => false,
        }
    };
    if changed {
        store_record(store, record).map_err(|_| "sync_tick_conflict_or_storage_failure")?;
    }
    Ok(())
}

/// Full persisted scan and fallback recovery. Reads every non-retired record,
/// processes it, and returns the timer/fallback view for the controller. Kept
/// as the full fallback for startup recovery, dirty-set overflow and
/// non-targeted wakes; ordinary terminal wakes use `tick_ids` instead.
pub(crate) fn tick_all(
    runtime: &Runtime,
    store: &mut Store,
    stop: &AtomicBool,
    metrics: &super::controller::ControllerMetrics,
    tick_ms: u64,
) -> Result<Vec<SyncSchedule>, &'static str> {
    if runtime.role != crate::Role::Coordinator || !runtime.has_dispatch() {
        return Ok(Vec::new());
    }
    let started = std::time::Instant::now();
    let records = load_all(store);
    metrics.scan(started.elapsed(), records.is_err());
    let records = records?;
    let now = unix_ms();
    let mut failed = false;
    let mut schedules: BTreeMap<String, SyncSchedule> = BTreeMap::new();
    let mut singles: Vec<SyncRecord> = Vec::new();
    let mut groups: Vec<SyncRecord> = Vec::new();
    for record in records {
        if record.group_tables.is_some() {
            groups.push(record);
        } else {
            singles.push(record);
        }
    }
    let mut draining_groups: Vec<String> = Vec::new();
    // Members and single-table syncs first: a group parent processed later in
    // the same scan sees the state its members just committed.
    for mut record in singles.into_iter().chain(groups) {
        if record.retirement.is_some() {
            continue;
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        let is_group = record.group_tables.is_some();
        if tick_record(runtime, store, &mut record, now).is_err() {
            failed = true;
        }
        if is_group && matches!(record.status, SyncStatus::Failed | SyncStatus::Pausing) {
            draining_groups.push(record.id.clone());
        }
        schedules.insert(record.id.clone(), sync_schedule(&record, now, tick_ms));
    }
    // A group that turned failed/pausing during this scan may have requested a
    // pause for members already processed above. Refresh their schedules from
    // the persisted record so a member without an active job settles on the
    // next loop round instead of waiting for its poll interval.
    for parent_id in draining_groups {
        let Ok(Some(mut parent)) = load_record(store, &parent_id) else {
            continue;
        };
        // The failed transition is now persisted. Re-enter the failed-group
        // branch so running members receive their pause fence immediately;
        // `request_pause` rejects members when the store still says Running.
        if parent.status == SyncStatus::Failed
            && tick_record(runtime, store, &mut parent, now).is_err()
        {
            failed = true;
        }
        let Ok(members) = load_group_children(store, &parent) else {
            continue;
        };
        for member in members {
            if matches!(member.status, SyncStatus::Running | SyncStatus::Pausing) {
                schedules.insert(member.id.clone(), sync_schedule(&member, now, tick_ms));
            }
        }
    }
    if failed {
        return Err("sync_tick_conflict_or_storage_failure");
    }
    Ok(schedules.into_values().collect())
}

/// Targeted persisted processing for the sync ids named by a wake hint or a
/// due timer. Each id is re-read from the store; a group member also refreshes
/// its parent aggregate, and a group parent expands to its members. Missing or
/// retired ids return an idle schedule so the controller clears any stale timer.
pub(crate) fn tick_ids(
    runtime: &Runtime,
    store: &mut Store,
    stop: &AtomicBool,
    requested: &[String],
    tick_ms: u64,
) -> Result<Vec<SyncSchedule>, &'static str> {
    // The controller only runs when dispatch is available; targeted processing
    // itself does not require a job submission (for example a pause boundary or
    // parent aggregation settles purely from persisted state).
    if runtime.role != crate::Role::Coordinator {
        return Ok(Vec::new());
    }
    let now = unix_ms();
    let mut requested_ids: Vec<String> = Vec::new();
    let mut requested_seen: BTreeSet<String> = BTreeSet::new();
    for id in requested {
        if crate::config::valid_id(id) && requested_seen.insert(id.clone()) {
            requested_ids.push(id.clone());
        }
    }
    let mut member_ids: Vec<String> = Vec::new();
    let mut member_seen: BTreeSet<String> = BTreeSet::new();
    let mut parent_ids: BTreeSet<String> = BTreeSet::new();
    for id in &requested_ids {
        let record = load_record(store, id)?;
        let Some(record) = record else {
            continue;
        };
        if record.group_tables.is_some() {
            parent_ids.insert(record.id.clone());
            for child in load_group_children(store, &record)? {
                if member_seen.insert(child.id.clone()) {
                    member_ids.push(child.id);
                }
            }
        } else if let Some(parent) = record.group_parent.clone() {
            parent_ids.insert(parent);
            if member_seen.insert(record.id.clone()) {
                member_ids.push(record.id.clone());
            }
        } else if member_seen.insert(record.id.clone()) {
            member_ids.push(record.id.clone());
        }
    }
    let parent_list: Vec<String> = parent_ids.iter().cloned().collect();
    let mut schedules: BTreeMap<String, SyncSchedule> = BTreeMap::new();
    let mut failed = false;

    for id in member_ids.into_iter().filter(|id| !parent_ids.contains(id)) {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let mut record = match load_record(store, &id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                schedules.insert(id.clone(), SyncSchedule::idle(&id));
                continue;
            }
            Err(_) => {
                failed = true;
                schedules.insert(id.clone(), SyncSchedule::idle(&id));
                continue;
            }
        };
        if record.retirement.is_some() {
            schedules.insert(id.clone(), SyncSchedule::idle(&id));
            continue;
        }
        if tick_record(runtime, store, &mut record, now).is_err() {
            failed = true;
        }
        schedules.insert(id.clone(), sync_schedule(&record, now, tick_ms));
    }

    for parent_id in &parent_list {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let mut parent = match load_record(store, parent_id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                schedules.insert(parent_id.clone(), SyncSchedule::idle(parent_id));
                continue;
            }
            Err(_) => {
                failed = true;
                schedules.insert(parent_id.clone(), SyncSchedule::idle(parent_id));
                continue;
            }
        };
        if parent.retirement.is_some() {
            schedules.insert(parent_id.clone(), SyncSchedule::idle(parent_id));
            continue;
        }
        if tick_record(runtime, store, &mut parent, now).is_err() {
            failed = true;
        }
        // Persist the failed aggregate first, then request pauses for any
        // still-running members. `request_pause` fences the member against the
        // parent's persisted Failed/Pausing state, so this second pass is
        // required for a group that failed in this very round.
        if parent.status == SyncStatus::Failed
            && tick_record(runtime, store, &mut parent, now).is_err()
        {
            failed = true;
        }
        let parent_draining = matches!(parent.status, SyncStatus::Failed | SyncStatus::Pausing);
        schedules.insert(parent.id.clone(), sync_schedule(&parent, now, tick_ms));
        if !parent_draining {
            continue;
        }
        // The parent may have just requested a pause on running members. Re-read
        // and process those members now so a member without an active job
        // settles at its boundary in this round, not after its poll interval.
        let children = match load_group_children(store, &parent) {
            Ok(children) => children,
            Err(_) => {
                failed = true;
                continue;
            }
        };
        for child in children {
            if !matches!(child.status, SyncStatus::Running | SyncStatus::Pausing) {
                continue;
            }
            if stop.load(Ordering::Acquire) {
                break;
            }
            let mut current = match load_record(store, &child.id) {
                Ok(Some(record)) => record,
                Ok(None) => {
                    schedules.insert(child.id.clone(), SyncSchedule::idle(&child.id));
                    continue;
                }
                Err(_) => {
                    failed = true;
                    continue;
                }
            };
            if current.retirement.is_some() {
                schedules.insert(current.id.clone(), SyncSchedule::idle(&current.id));
                continue;
            }
            if tick_record(runtime, store, &mut current, now).is_err() {
                failed = true;
            }
            schedules.insert(current.id.clone(), sync_schedule(&current, now, tick_ms));
        }
        // Members without an active job have now settled at their pause
        // boundary. Re-read the parent aggregate once so a group pause/failure
        // is not left dangling after its members became paused.
        let mut refreshed = match load_record(store, parent_id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                schedules.insert(parent_id.clone(), SyncSchedule::idle(parent_id));
                continue;
            }
            Err(_) => {
                failed = true;
                continue;
            }
        };
        if refreshed.retirement.is_some() {
            schedules.insert(parent_id.clone(), SyncSchedule::idle(parent_id));
            continue;
        }
        if tick_record(runtime, store, &mut refreshed, now).is_err() {
            failed = true;
        }
        schedules.insert(
            refreshed.id.clone(),
            sync_schedule(&refreshed, now, tick_ms),
        );
    }

    // Every requested id and every expanded parent gets an explicit schedule
    // (possibly idle) so stale timers or fallback hints are cleared even when
    // the record disappeared, retired or is a group parent.
    for id in requested_ids.iter().chain(parent_list.iter()) {
        schedules
            .entry(id.clone())
            .or_insert_with(|| SyncSchedule::idle(id));
    }
    if failed {
        return Err("sync_tick_conflict_or_storage_failure");
    }
    Ok(schedules.into_values().collect())
}

/// Full persisted fallback used by legacy callers and tests. The controller
/// loop calls `tick_all` directly so it can rebuild its timer view.
#[allow(dead_code)]
pub(crate) fn tick_until(
    runtime: &Runtime,
    store: &mut Store,
    stop: &AtomicBool,
    metrics: &super::controller::ControllerMetrics,
) -> Result<(), &'static str> {
    tick_all(
        runtime,
        store,
        stop,
        metrics,
        super::settings::DEFAULT_SYNC_TICK_MS,
    )
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatch::{AlgorithmRef, Priority};

    fn endpoint(profile: &str) -> Endpoint {
        Endpoint {
            plugin: SyncPluginRef {
                id: "org.example.connector".into(),
                version: "1.0.0".into(),
                digest: None,
            },
            config: json!({"profile": profile}),
        }
    }

    fn column(name: &str, kind: &str, native: &str, primary: bool) -> Value {
        json!({
            "name": name, "type": kind, "native": native,
            "nullable": !primary, "primary": primary
        })
    }

    fn draft() -> SyncRecord {
        let mut record = SyncRecord::new("orders-sync", "admin", 100);
        record.revision = 1;
        record.worker_id = Some("worker-a".into());
        record.source = Some(endpoint("reader"));
        record.target = Some(endpoint("writer"));
        record.table = Some("orders".into());
        record
    }

    fn native_record(store: &Store) -> SyncRecord {
        let mut record = draft();
        record.source.as_mut().unwrap().plugin.digest = Some("a".repeat(64));
        record.target.as_mut().unwrap().plugin.digest = Some("b".repeat(64));
        record.status = SyncStatus::Running;
        record.runtime.checkpoint = Some(checkpoint::Cursor::new(&record));
        store_record(store, &record).unwrap();
        record
    }

    fn snapshot(n: u64) -> Value {
        json!({"snapshot":{
            "handle":format!("{n:032x}"),"parent":(n>1).then(||format!("{:032x}",n-1)),
            "snapshotId":"orders-sync-g1","table":"orders","position":{"offset":n},
            "base":{"rowCount":2},"changes":1,"transactions":1,
        }})
    }

    fn receipt(n: u64) -> Value {
        json!({"sink":{"table":"orders","seq":n,"applied":false,"alreadyApplied":true,
            "handle":format!("{n:032x}"),"parent":(n>1).then(||format!("{:032x}",n-1))}})
    }

    #[test]
    fn native_sync_requires_two_native_plugins_and_shared_storage() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("local.sqlite")).unwrap();
        assert!(checkpoint::native_pair(&store, true, true).is_err());
        assert!(checkpoint::native_pair(&store, true, false).is_err());
        assert!(checkpoint::native_pair(&store, false, true).is_err());
        assert!(matches!(
            checkpoint::native_pair(&store, false, false),
            Ok(false)
        ));
    }

    #[test]
    fn table_discovery_probe_does_not_request_a_cdc_cursor() {
        let mut record = draft();
        record.table = None;
        let native_discovery = source_base_config(&record, true);
        assert_eq!(native_discovery["table"], "");
        assert_eq!(native_discovery["cdc"], "");
        assert_eq!(native_discovery["follow_seconds"], 0);
        let legacy_discovery = source_base_config(&record, false);
        assert_eq!(legacy_discovery["table"], "");
        assert_eq!(legacy_discovery["cdc"], "start");
        record.table = Some("orders".into());
        for native in [true, false] {
            let base = source_base_config(&record, native);
            assert_eq!(base["table"], "orders");
            assert_eq!(base["cdc"], "start");
        }
    }

    fn test_runtime() -> Runtime {
        let (shutdown, _) = std::sync::mpsc::sync_channel(1);
        Runtime {
            role: crate::Role::Coordinator,
            node_id: "test".into(),
            control: None,
            jobs: std::sync::Arc::new(std::sync::Mutex::new(None)),
            shutdown,
            config_summary: json!({}),
            sync_wake: std::sync::Mutex::new(None),
        }
    }

    #[test]
    fn idle_requires_an_unchanged_confirmed_cursor_and_no_side_effects() {
        let mut r = draft();
        r.runtime.checkpoint = Some(checkpoint::Cursor::new(&r));
        r.runtime.source_handle = Some("a".repeat(32));
        r.runtime.applied.last_handle = r.runtime.source_handle.clone();
        r.runtime.source_position = Some(json!({"file":"b.1","offset":12}));
        let idle = json!({"snapshot":{"idle":true,"position":r.runtime.source_position,"snapshotId":r.runtime.snapshot_id,
            "parent":r.runtime.source_handle,"table":r.table,"transactions":0,"changes":0,"ddlEvents":0}});
        for key in [
            "position",
            "parent",
            "snapshotId",
            "table",
            "transactions",
            "changes",
            "ddlEvents",
            "handle",
        ] {
            let mut bad = idle.clone();
            bad["snapshot"][key] = json!(1);
            assert!(accept_idle(&mut r, &bad, 3).is_err());
        }
        assert_eq!(r.runtime.incremental.empty_batches, 0);
        accept_idle(&mut r, &idle, 4).unwrap();
        assert_eq!(r.runtime.incremental.empty_batches, 1);
        assert!(r.runtime.pending.is_none());
        assert_eq!(r.runtime.next_poll_at_ms, Some(4 + r.poll_interval_ms));
        r.runtime.checkpoint.as_mut().unwrap().pending_output = true;
        assert!(accept_idle(&mut r, &idle, 5).is_err());
    }

    #[test]
    fn retirement_binds_revision_and_cannot_discard_a_decision() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open_shared(
            crate::storage::test_support::memory_backend(),
            Some(dir.path()),
        )
        .unwrap();
        let runtime = test_runtime();
        let mut r = native_record(&store);
        r.status = SyncStatus::Paused;
        store_record(&store, &r).unwrap();
        let scope = json!({"syncId":r.id,"scopeDigest":retirement::digest(&r,&[])});
        assert!(retirement::change(&runtime, &store, "syncs.stop", &scope, true).is_ok());
        r.runtime.checkpoint.as_mut().unwrap().pending_output = true;
        store_record(&store, &r).unwrap();
        assert!(retirement::change(&runtime, &store, "syncs.stop", &scope, false).is_err());
        let pending = json!({"syncId":r.id,"scopeDigest":retirement::digest(&r,&[])});
        assert_eq!(
            retirement::change(&runtime, &store, "syncs.stop", &pending, false)
                .unwrap_err()
                .code,
            "outputs_pending"
        );
        r.runtime.checkpoint.as_mut().unwrap().pending_output = false;
        store_record(&store, &r).unwrap();
        for op in ["syncs.stop", "syncs.delete", "syncs.takeover"] {
            let scope = json!({"syncId":r.id,"scopeDigest":detail(&runtime,&store,&r.id).unwrap()["scopeDigest"]});
            retirement::change(&runtime, &store, op, &scope, false).unwrap();
            assert!(retirement::change(&runtime, &store, op, &scope, false).is_err());
            if op != "syncs.takeover" {
                assert!(resume(&runtime, &mut store, &json!({"syncId":r.id})).is_err());
            }
        }
    }

    #[test]
    fn local_controller_snapshot_cannot_undo_pause() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pause.sqlite");
        let controller = Store::open(&path).unwrap();
        let api = Store::open(&path).unwrap();
        let mut record = SyncRecord::new("orders", "admin", 100);
        record.status = SyncStatus::Running;
        store_record(&controller, &record).unwrap();
        let stale = load_all(&controller).unwrap().pop().unwrap();
        request_pause(&api, load_record(&api, "orders").unwrap().unwrap(), false).unwrap();
        assert_eq!(
            store_record(&controller, &stale),
            Err(super::super::store::SYNC_STALE_REVISION)
        );
        let current = load_record(&controller, "orders").unwrap().unwrap();
        assert_eq!(current.status, SyncStatus::Pausing);
        assert!(current.runtime.pause_requested);
        assert_eq!(current.revision, record.revision);
    }

    #[test]
    fn pause_preserves_concurrent_checkpoint_and_stops_after_ack() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_shared(
            crate::storage::test_support::memory_backend(),
            Some(dir.path()),
        )
        .unwrap();
        let mut record = native_record(&store);
        // The API reads the running sync, then the controller commits before
        // the pause write. The decision must survive both pause requests.
        let stale = record.clone();
        let decision = checkpoint::complete(
            &store,
            &mut record,
            ActiveStep::SourceBase,
            &snapshot(1),
            101,
        )
        .unwrap();
        store_transition(&store, &record, Some(decision.mutation)).unwrap();
        request_pause(&store, stale.clone(), false).unwrap();
        request_pause(&store, stale, false).unwrap();
        let mut latest = load_record(&store, &record.id).unwrap().unwrap();
        assert_eq!(latest.status, SyncStatus::Pausing);
        assert!(latest.runtime.pause_requested);
        assert_eq!(
            latest
                .history
                .iter()
                .filter(|h| h.event == "pause_requested")
                .count(),
            1
        );
        checkpoint::verify_pending(&store, &latest).unwrap();
        let ack = checkpoint::complete(&store, &mut latest, ActiveStep::SinkBase, &receipt(1), 105)
            .unwrap();
        store_transition(&store, &latest, Some(ack.mutation)).unwrap();
        schedule_next(&test_runtime(), &store, &mut latest, 106).unwrap();
        let paused = load_record(&store, &record.id).unwrap().unwrap();
        assert_eq!(paused.status, SyncStatus::Paused);
        assert_eq!(paused.runtime.applied.seq, 1);
        assert!(paused.runtime.pending.is_none());
    }

    #[test]
    fn stale_group_drain_must_not_pause_a_resumed_member() {
        let store =
            Store::open_shared(crate::storage::test_support::memory_backend(), None).unwrap();
        let mut parent = draft();
        parent.id = "fanout".into();
        parent.group_tables = Some(vec!["orders".into()]);
        parent.status = SyncStatus::Failed;
        let mut member = draft();
        member.id = "fanout.t0".into();
        member.group_parent = Some(parent.id.clone());
        member.table = Some("orders".into());
        member.status = SyncStatus::Running;
        store_group(&store, &parent, &[member]).unwrap();
        let stale = load_record(&store, "fanout.t0").unwrap().unwrap();
        // Resume has committed since the controller observed the failed group.
        parent.status = SyncStatus::Running;
        store_group(&store, &parent, &[]).unwrap();
        request_pause(&store, stale, true).unwrap();
        let current = load_record(&store, "fanout.t0").unwrap().unwrap();
        assert_eq!(current.status, SyncStatus::Running);
        assert!(!current.runtime.pause_requested);
        parent.status = SyncStatus::Failed;
        store_record(&store, &parent).unwrap();
        request_pause(&store, current, true).unwrap();
        let paused = load_record(&store, "fanout.t0").unwrap().unwrap();
        assert_eq!(paused.status, SyncStatus::Pausing);
        assert!(paused.runtime.pause_requested);
    }

    #[test]
    fn pause_rechecks_member_status_and_rejects_a_new_generation() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_shared(
            crate::storage::test_support::memory_backend(),
            Some(dir.path()),
        )
        .unwrap();
        let mut record = native_record(&store);
        let stale = record.clone();
        record.status = SyncStatus::Completed;
        store_record(&store, &record).unwrap();
        request_pause(&store, stale.clone(), true).unwrap();
        assert_eq!(
            request_pause(&store, stale.clone(), false)
                .unwrap_err()
                .code,
            "sync_completed"
        );
        record.status = SyncStatus::Failed;
        store_record(&store, &record).unwrap();
        assert_eq!(
            request_pause(&store, stale.clone(), true).unwrap_err().code,
            "sync_failed"
        );
        record.status = SyncStatus::Running;
        record.runtime.generation += 1;
        store_record(&store, &record).unwrap();
        assert_eq!(
            request_pause(&store, stale, false).unwrap_err().code,
            "sync_revision_conflict"
        );
        let latest = load_record(&store, &record.id).unwrap().unwrap();
        assert_eq!(latest.status, SyncStatus::Running);
        assert!(!latest.runtime.pause_requested);
    }

    #[test]
    fn sync_summary_exposes_checkpoint_and_pending_output() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_shared(
            crate::storage::test_support::memory_backend(),
            Some(dir.path()),
        )
        .unwrap();
        let runtime = test_runtime();
        let mut record = native_record(&store);
        let before = summary_value(&runtime, &record);
        assert_eq!(before["checkpointId"], 0);
        assert_eq!(before["pendingOutput"], false);
        let decision = checkpoint::complete(
            &store,
            &mut record,
            ActiveStep::SourceBase,
            &snapshot(1),
            101,
        )
        .unwrap();
        store_transition(&store, &record, Some(decision.mutation)).unwrap();
        let pending = summary_value(&runtime, &record);
        assert_eq!(pending["checkpointId"], 1);
        assert_eq!(pending["pendingOutput"], true);
        assert_eq!(pending["phase"], "apply");
        let ack = checkpoint::complete(&store, &mut record, ActiveStep::SinkBase, &receipt(1), 105)
            .unwrap();
        store_transition(&store, &record, Some(ack.mutation)).unwrap();
        let applied = summary_value(&runtime, &record);
        assert_eq!(applied["checkpointId"], 1);
        assert_eq!(applied["pendingOutput"], false);
    }

    #[test]
    fn worker_rechecks_sync_attempt_generation_and_committed_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let backend = crate::storage::test_support::memory_backend();
        let store = Store::open_shared(backend.clone(), Some(dir.path())).unwrap();
        let mut record = native_record(&store);
        let decision = checkpoint::complete(
            &store,
            &mut record,
            ActiveStep::SourceBase,
            &snapshot(1),
            101,
        )
        .unwrap();
        record.runtime.attempt = 2;
        record.runtime.active_step = Some(ActiveStep::SinkBase);
        let job_id = job_id_for(&record, 2, ActiveStep::SinkBase);
        record.runtime.active_job_id = Some(job_id.clone());
        let mut run = crate::plugin::PluginRun {
            plugin: crate::plugin::PluginArtifact {
                id: "org.example.connector".into(),
                version: "1.0.0".into(),
                digest: "b".repeat(64),
            },
            operation: "apply".into(),
            config: target_config(&record),
            input: json!({"batch":format!("{:032x}",1)}),
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let form = serde_json::from_value(json!({"fields":[
            {"key":"profile","label":"Profile","component":"text","required":true}
        ]}))
        .unwrap();
        let check = |run: &crate::plugin::PluginRun| {
            rt.block_on(verify_sync_order(
                &backend,
                "orders-sync",
                &job_id,
                "worker-a",
                run,
                &form,
            ))
        };
        store_record(&store, &record).unwrap();
        assert_eq!(check(&run).unwrap_err().code, "sync_checkpoint_mismatch");
        store_transition(&store, &record, Some(decision.mutation)).unwrap();
        assert_eq!(
            check(&run).unwrap(),
            Some(crate::dispatch::SyncFence {
                sync_id: "orders-sync".into(),
                generation: record.runtime.generation,
                attempt: record.runtime.attempt,
            })
        );
        run.config["profile"] = json!("other");
        assert_eq!(check(&run).unwrap_err().code, "stale_sync_assignment");
        run.config = target_config(&record);
        run.input["batch"] = json!(format!("{:032x}", 2));
        assert_eq!(check(&run).unwrap_err().code, "stale_sync_assignment");
        run.input["batch"] = json!(format!("{:032x}", 1));
        record.runtime.attempt += 1;
        store_record(&store, &record).unwrap();
        assert_eq!(check(&run).unwrap_err().code, "stale_sync_assignment");
        record.runtime.attempt -= 1;
        record.runtime.generation += 1;
        store_record(&store, &record).unwrap();
        assert_eq!(check(&run).unwrap_err().code, "stale_sync_assignment");
        record.runtime.generation -= 1;
        record.status = SyncStatus::Pausing;
        store_record(&store, &record).unwrap();
        check(&run).unwrap();
        let ack = checkpoint::complete(&store, &mut record, ActiveStep::SinkBase, &receipt(1), 102)
            .unwrap();
        store_transition(&store, &record, Some(ack.mutation)).unwrap();
        assert_eq!(check(&run).unwrap_err().code, "stale_sync_assignment");
    }

    #[test]
    fn sync_decision_and_ack_survive_lost_replies_and_reject_stale_writes() {
        let dir = tempfile::tempdir().unwrap();
        let backend = crate::storage::test_support::memory_backend();
        let open = || Store::open_shared(backend.clone(), Some(dir.path())).unwrap();
        let mut store = open();
        let mut record = native_record(&store);
        let mut stale = record.clone();
        let run = "sync-orders-sync-g1";
        let decision = checkpoint::complete(
            &store,
            &mut record,
            ActiveStep::SourceBase,
            &snapshot(1),
            101,
        )
        .unwrap();
        assert!(checkpoint::verify_pending(&store, &record).is_err());
        assert!(store.checkpoints().unwrap().run_detail(run).is_err());
        // Simulate a competing write before the decision. Neither half may persist.
        store_record(&store, &stale).unwrap();
        assert!(store_transition(&store, &record, Some(decision.mutation)).is_err());
        assert!(store.checkpoints().unwrap().run_detail(run).is_err());
        let decision = checkpoint::complete(
            &store,
            &mut stale,
            ActiveStep::SourceBase,
            &snapshot(1),
            102,
        )
        .unwrap();
        store_transition(&store, &stale, Some(decision.mutation)).unwrap();
        store = open();
        let mut restored = load_record(&store, &record.id).unwrap().unwrap();
        checkpoint::verify_pending(&store, &restored).unwrap();
        restored.status = SyncStatus::Failed;
        assert!(calibratable(&restored).is_err());
        let cp = store.checkpoints_mut().unwrap();
        assert_eq!(
            cp.recover(run, 103).unwrap_err().code,
            "sync_checkpoint_managed"
        );
        let detail = cp.checkpoint_detail(run, 1).unwrap();
        let handle = detail["outputHandles"][0]["handleId"].as_str().unwrap();
        assert_eq!(
            cp.ack_output(run, 1, handle, "committed", 103)
                .unwrap_err()
                .code,
            "sync_checkpoint_managed"
        );
        assert_eq!(detail["decision"], "commit");
        let mut changed = restored.clone();
        changed.target.as_mut().unwrap().plugin.digest = Some("c".repeat(64));
        assert!(checkpoint::verify_pending(&store, &changed).is_err());
        let mut wrong = receipt(1);
        wrong["sink"]["handle"] = json!("wrong");
        assert!(
            checkpoint::complete(&store, &mut restored, ActiveStep::SinkBase, &wrong, 104).is_err()
        );
        assert_eq!(restored.runtime.applied.seq, 0);
        let ack = checkpoint::complete(
            &store,
            &mut restored,
            ActiveStep::SinkBase,
            &receipt(1),
            105,
        )
        .unwrap();
        let duplicate =
            checkpoint::complete(&store, &mut stale, ActiveStep::SinkBase, &receipt(1), 105)
                .unwrap();
        store_transition(&store, &restored, Some(ack.mutation)).unwrap();
        assert!(store_transition(&store, &stale, Some(duplicate.mutation)).is_err());
        let persisted = load_record(&open(), &record.id).unwrap().unwrap();
        assert_eq!(persisted.runtime.applied.batches, 1);
        assert!(persisted.runtime.pending.is_none());
        assert_eq!(
            store.checkpoints().unwrap().run_detail(run).unwrap()["pendingOutputHandles"],
            0
        );
    }

    #[test]
    fn sync_rejects_bad_positions_and_bounds_acknowledged_history() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open_shared(
            crate::storage::test_support::memory_backend(),
            Some(dir.path()),
        )
        .unwrap();
        let mut record = native_record(&store);
        for position in [Value::Null, json!({}), json!({"large":"x".repeat(2049)})] {
            let mut bad = snapshot(1);
            bad["snapshot"]["position"] = position;
            assert!(
                checkpoint::complete(&store, &mut record, ActiveStep::SourceBase, &bad, 1).is_err()
            );
            assert!(record.runtime.source_handle.is_none());
        }
        for n in 1..=24 {
            let source = if n == 1 {
                ActiveStep::SourceBase
            } else {
                ActiveStep::SourceIncremental
            };
            let sink = if n == 1 {
                ActiveStep::SinkBase
            } else {
                ActiveStep::SinkIncremental
            };
            let commit =
                checkpoint::complete(&store, &mut record, source, &snapshot(n), n * 2).unwrap();
            store_transition(&store, &record, Some(commit.mutation)).unwrap();
            checkpoint::verify_pending(&store, &record).unwrap();
            let ack =
                checkpoint::complete(&store, &mut record, sink, &receipt(n), n * 2 + 1).unwrap();
            store_transition(&store, &record, Some(ack.mutation)).unwrap();
        }
        let cp = store.checkpoints().unwrap();
        let run = "sync-orders-sync-g1";
        assert_eq!(cp.run_detail(run).unwrap()["checkpointCount"], 8);
        assert!(cp.checkpoint_detail(run, 16).is_err());
        assert_eq!(
            cp.checkpoint_detail(run, 24).unwrap()["outputHandles"][0]["state"],
            "committed"
        );
        assert!(
            checkpoint::complete(
                &store,
                &mut record,
                ActiveStep::SourceIncremental,
                &snapshot(26),
                51
            )
            .is_err()
        );
        assert_eq!(record.runtime.applied.seq, 24);
    }

    fn with_checks(record: &mut SyncRecord, source_schema: Value, target_columns: Value) {
        record.checks.connection_key = Some(connection_key(record));
        record.checks.config_key = Some(scope_key(record));
        record.checks.tables_cache = Some(json!(["orders"]));
        record.checks.source = Some(CheckState {
            state: CheckStatus::Ok,
            job_id: "sc-source".into(),
            wait_reason: None,
            checked_at_ms: Some(200),
            result: Some(json!({
                "schema": source_schema,
                "preflight": {
                    "version": "8.0.46", "format": "ROW", "rowImage": "FULL",
                    "rowMetadata": "FULL", "checksum": "CRC32",
                    "retentionSeconds": 86400, "low": {"file": "mysql-bin.000001", "offset": 4}
                }
            })),
            error: None,
        });
        record.checks.target = Some(CheckState {
            state: CheckStatus::Ok,
            job_id: "sc-target".into(),
            wait_reason: None,
            checked_at_ms: Some(200),
            result: Some(json!({"sink": {
                "connected": true, "table": "orders", "tableExists": true,
                "columns": target_columns, "hasExistingRows": true, "ledger": null
            }})),
            error: None,
        });
    }

    #[test]
    fn type_narrowing_flags_length_precision_and_key_range_reductions() {
        let source = column("amount", "string", "decimal(10,2)", false);
        assert!(!type_narrowing(&source, &source));
        assert!(type_narrowing(
            &source,
            &column("amount", "string", "decimal(6,2)", false)
        ));
        assert!(!type_narrowing(
            &source,
            &column("amount", "string", "decimal(12,2)", false)
        ));
        let text = column("note", "string", "varchar(50)", false);
        assert!(type_narrowing(
            &text,
            &column("note", "string", "varchar(20)", false)
        ));
        assert!(!type_narrowing(
            &text,
            &column("note", "string", "varchar(80)", false)
        ));
        let id = column("id", "integer", "bigint", true);
        assert!(type_narrowing(&id, &column("id", "integer", "int", true)));
        assert!(!type_narrowing(
            &id,
            &column("id", "integer", "bigint unsigned", true)
        ));
    }

    #[test]
    fn mapping_detects_matches_narrowing_missing_and_extra_target_columns() {
        let mut record = draft();
        let source = json!([
            column("id", "integer", "bigint", true),
            column("amount", "string", "decimal(10,2)", false),
            column("note", "string", "varchar(50)", false)
        ]);
        with_checks(&mut record, source.clone(), source.clone());
        let matched = analyze_mapping(&record);
        assert_eq!(matched.value["status"], "matched");
        assert_eq!(matched.value["matchedColumns"], 3);
        assert!(matched.blockers.is_empty());

        let mut narrowed = source.clone();
        narrowed[1] = column("amount", "string", "decimal(6,2)", false);
        with_checks(&mut record, source.clone(), narrowed);
        let narrowed = analyze_mapping(&record);
        assert_eq!(narrowed.value["status"], "mismatch");
        assert_eq!(narrowed.value["columns"][1]["status"], "type_narrowing");
        assert_eq!(narrowed.value["columns"][1]["typeNarrowing"], true);
        assert!(
            narrowed
                .blockers
                .iter()
                .any(|blocker| blocker["code"] == "target_column_narrowed")
        );

        let mut missing_columns = source.as_array().unwrap().clone();
        missing_columns.truncate(2);
        missing_columns.push(column("memo", "string", "varchar(20)", false));
        let missing = Value::Array(missing_columns);
        with_checks(&mut record, source.clone(), missing);
        let missing = analyze_mapping(&record);
        assert_eq!(missing.value["status"], "mismatch");
        assert_eq!(missing.value["columns"][2]["status"], "missing_target");
        assert_eq!(missing.value["extraTargetColumns"], json!(["memo"]));
        let codes: Vec<_> = missing
            .blockers
            .iter()
            .filter_map(|blocker| blocker["code"].as_str())
            .collect();
        assert!(codes.contains(&"target_column_missing"));
        assert!(codes.contains(&"target_extra_columns"));
    }

    #[test]
    fn event_output_requires_matching_feed_and_keeps_mapping_confirmation() {
        let mut r = draft();
        r.mode = SyncMode::FullAndIncremental;
        with_checks(
            &mut r,
            json!([column("id", "integer", "bigint", true)]),
            json!([]),
        );
        r.checks.target.as_mut().unwrap().result = Some(
            json!({"sink":{"mappingMode":"event-v1","connected":true,"tableExists":true,"sourceContract":"ordered-feed-v1","ownerSync":"orders-sync","feedId":"orders"}}),
        );
        assert!(!analyze_mapping(&r).blockers.is_empty());
        let src = r.checks.source.as_mut().unwrap().result.as_mut().unwrap();
        src["preflight"] =
            json!({"kind":"ordered-feed-v1","valid":true,"floor":0,"generation":1,"next":100});
        src["feedId"] = json!("orders");
        src["ownerSync"] = json!("orders-sync");
        assert_eq!(wizard_view(&r)["currentStep"], 4);
        r.mapping.confirmed = true;
        assert_eq!(wizard_view(&r)["readyToStart"], true);
        assert!(calibratable(&r).is_err());
        r.checks.source.as_mut().unwrap().result.as_mut().unwrap()["feedId"] = json!("other");
        assert!(!analyze_mapping(&r).blockers.is_empty());
        r.checks.target.as_mut().unwrap().result.as_mut().unwrap()["sink"]["sourceContract"] =
            json!("snapshot-log-v1");
        let src = r.checks.source.as_mut().unwrap().result.as_mut().unwrap();
        src["stageVersion"] = json!(1);
        src["preflight"] = json!({});
        assert!(analyze_mapping(&r).blockers.is_empty());
        assert_eq!(wizard_view(&r)["readyToStart"], false);
    }

    #[test]
    fn wizard_requires_connection_test_table_mapping_and_mode_preflight() {
        let mut record = draft();
        let wizard = wizard_view(&record);
        assert_eq!(wizard["currentStep"], 1);
        assert_eq!(wizard["readyToStart"], false);
        assert_eq!(wizard["blockers"][0]["code"], "connection_test_required");

        let source = json!([
            column("id", "integer", "bigint", true),
            column("amount", "string", "decimal(10,2)", false),
            column("note", "string", "varchar(50)", false)
        ]);
        with_checks(&mut record, source.clone(), source.clone());
        let wizard = wizard_view(&record);
        assert_eq!(wizard["currentStep"], 4);
        assert_eq!(wizard["steps"][0]["status"], "completed");
        assert_eq!(wizard["steps"][1]["status"], "completed");
        assert_eq!(wizard["steps"][2]["status"], "completed");
        assert_eq!(wizard["steps"][3]["status"], "current");
        assert!(
            wizard["blockers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|blocker| blocker["code"] == "mapping_unconfirmed")
        );
        record.mapping.confirmed = true;
        let wizard = wizard_view(&record);
        assert_eq!(wizard["readyToStart"], true);
        assert_eq!(wizard["currentStep"], 5);

        // Changing table keeps the connection proof but requires a fresh scope check.
        let old_connection = connection_key(&record);
        let old_scope = scope_key(&record);
        record.table = Some("invoices".into());
        assert_eq!(connection_key(&record), old_connection);
        assert_ne!(scope_key(&record), old_scope);
        let wizard = wizard_view(&record);
        assert_eq!(wizard["currentStep"], 2);
        assert!(
            wizard["blockers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|blocker| blocker["code"] == "table_check_required")
        );

        // Incremental mode refuses preflight without FULL metadata/CRC32.
        record.table = Some("orders".into());
        record
            .checks
            .source
            .as_mut()
            .unwrap()
            .result
            .as_mut()
            .unwrap()["preflight"]["rowMetadata"] = json!("MINIMAL");
        record.mapping.confirmed = true;
        let wizard = wizard_view(&record);
        assert_eq!(wizard["readyToStart"], false);
        assert_eq!(wizard["steps"][2]["status"], "current");
        assert!(
            wizard["blockers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|blocker| blocker["code"] == "incremental_not_ready")
        );
    }

    #[test]
    fn calibration_scope_is_explicit_about_destructive_target_changes() {
        let mut record = draft();
        record.status = SyncStatus::Failed;
        record.runtime.generation = 2;
        record.runtime.source_handle = Some("a".repeat(32));
        record.runtime.applied.seq = 7;
        record.runtime.applied.last_handle = Some("b".repeat(32));
        let scope = calibration_scope(&record);
        assert_eq!(scope["action"], "rebuild_baseline");
        assert_eq!(scope["affectedTable"], "orders");
        assert_eq!(scope["source"]["readsAllRows"], true);
        assert_eq!(scope["source"]["newSnapshotId"], "orders-sync-g3");
        assert_eq!(scope["target"]["overwritesMatchingKeys"], true);
        assert_eq!(scope["target"]["deletesExtraTargetRows"], true);
        assert_eq!(scope["target"]["destructive"], true);
        assert_eq!(scope["lineage"]["previousGeneration"], 2);
        assert_eq!(scope["lineage"]["previousAppliedSeq"], 7);
        assert_eq!(scope["lineage"]["oldHandlesRemainStale"], true);
        assert!(scope["notAffected"].to_string().contains("危险结构变化"));
        record.status = SyncStatus::Running;
        assert_eq!(calibratable(&record).unwrap_err().code, "sync_running");
        record.status = SyncStatus::Completed;
        assert_eq!(calibratable(&record).unwrap_err().code, "sync_completed");
        record.status = SyncStatus::Paused;
        assert!(calibratable(&record).is_ok());
        record.status = SyncStatus::Draft;
        assert_eq!(calibratable(&record).unwrap_err().code, "sync_not_started");
    }

    #[test]
    fn scheduling_is_always_pinned_to_the_chosen_worker_and_validated() {
        let mut record = draft();
        record.scheduling.pool = "default".into();
        record.scheduling.per_unit = crate::dispatch::UnitResources::default();
        record.scheduling.priority = Priority::High;
        record.scheduling.algorithm = AlgorithmRef::default();
        let effective = effective_scheduling(&record);
        assert_eq!(effective.placement.mode, PlacementMode::Required);
        assert_eq!(effective.placement.worker_ids, vec!["worker-a".to_owned()]);
        assert_eq!(effective.priority, Priority::High);
        assert!(effective.per_unit.valid());
    }

    #[test]
    fn source_observations_follow_confirmation_and_reject_clock_skew() {
        for (timestamp, expected, invalid) in [
            (490000, Some(20), false),
            (501000, None, true),
            (0, None, false),
        ] {
            let mut record = draft();
            let mut batch = snapshot(1);
            batch["snapshot"]["sourceObservation"] = json!({
                "lastCommitUs":timestamp,"windowBytes":1024,"remainingBytes":17
            });
            process_source_result(&mut record, ActiveStep::SourceIncremental, &batch, 500).unwrap();
            assert_eq!(record.runtime.lag.source_gap_bytes, Some(1024));
            assert_eq!(record.runtime.lag.source_to_ack_ms, None);
            let pending = record.runtime.pending.clone().unwrap();
            process_sink_result(&mut record, pending, &receipt(1), 510).unwrap();
            let lag = &mut record.runtime.lag;
            assert_eq!(lag.source_gap_bytes, Some(17));
            assert_eq!(lag.source_to_ack_ms, expected);
            assert_eq!(lag.end_to_end_lag_ms, Some(10));
            assert_eq!(lag.clock_invalid, invalid);
            lag.observe_source(
                &json!({"sourceObservation":{"windowBytes":1,"remainingBytes":2}}),
                511,
            );
            assert_eq!(lag.source_gap_bytes, None);
            lag.observe_source(&json!({}), 512);
            assert_eq!(lag.source_to_ack_ms, None);
            assert_eq!(lag.source_gap_bytes, None);
        }
    }

    #[test]
    fn reversed_batch_clock_is_unknown() {
        let mut record = draft();
        process_source_result(
            &mut record,
            ActiveStep::SourceIncremental,
            &snapshot(1),
            501,
        )
        .unwrap();
        let pending = record.runtime.pending.clone().unwrap();
        process_sink_result(&mut record, pending, &receipt(1), 500).unwrap();
        assert_eq!(record.runtime.lag.end_to_end_lag_ms, None);
        assert_eq!(record.runtime.lag.state, "unknown");
    }

    #[test]
    fn idle_lag_does_not_reuse_idle_time_as_latency() {
        let mut record = draft();
        record.runtime.lag.state = "idle".into();
        record.runtime.lag.end_to_end_lag_ms = None;
        record.runtime.lag.last_end_to_end_lag_ms = Some(321);
        let lag = record.runtime.lag_state();
        assert_eq!(lag.state, "idle");
        assert_eq!(lag.end_to_end_lag_ms, None);
        assert_eq!(lag.last_end_to_end_lag_ms, Some(321));

        record.runtime.pending = Some(PendingBatch {
            kind: BatchKind::Incremental,
            handle: "c".repeat(32),
            parent: Some("d".repeat(32)),
            changes: 4,
            transactions: 2,
            rows: 0,
            shards: 0,
            position: None,
            source_finished_at_ms: 500,
        });
        let lag = record.runtime.lag_state();
        assert_eq!(lag.state, "catching_up");
        assert_eq!(lag.backlog_batches, 1);
        assert_eq!(lag.backlog_changes, 4);
        assert_eq!(lag.end_to_end_lag_ms, None);
        assert_eq!(lag.last_end_to_end_lag_ms, Some(321));
    }

    #[test]
    fn incremental_poll_interval_defaults_bounds_and_draft_retention() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("poll.sqlite")).unwrap();
        let runtime = test_runtime();
        let write = |input: Value| save(&runtime, &store, "admin", &input);
        let mut draft = write(json!({"syncId":"poll"})).unwrap();
        assert_eq!(draft["pollIntervalMs"], 50);
        for interval in [49, 60001] {
            let error = write(json!({"syncId":"poll","expectedRevision":draft["revision"],
                                    "pollIntervalMs":interval}))
            .unwrap_err();
            assert_eq!(error.code, "invalid_poll_interval");
        }
        for interval in [60000, 500, 300, 100, 50] {
            draft = write(json!({"syncId":"poll","expectedRevision":draft["revision"],
                                 "pollIntervalMs":interval}))
            .unwrap();
            draft = write(json!({"syncId":"poll","expectedRevision":draft["revision"],
                                 "name":"retained"}))
            .unwrap();
            assert_eq!(draft["pollIntervalMs"], interval);
        }
    }

    #[test]
    fn multi_table_group_saves_hidden_children_and_preserves_dynamic_placement() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("group.sqlite")).unwrap();
        let runtime = test_runtime();
        let input = json!({
            "syncId": "fanout",
            "name": "fanout",
            "tables": ["orders", "invoices"],
            "source": {"plugin": {"id": "org.example.src", "version": "1.0.0"}, "config": {"profile": "reader"}},
            "target": {"plugin": {"id": "org.example.dst", "version": "1.0.0"}, "config": {"profile": "writer"}},
            "scheduling": {
                "pool": "analytics",
                "placement": {"mode": "preferred", "workerIds": ["worker-a", "worker-b"]},
                "priority": "high"
            },
            "mapping": {"confirmed": true},
            "pollIntervalMs": 250
        });
        let value = save(&runtime, &store, "admin", &input).unwrap();
        assert_eq!(value["group"]["total"], 2);
        let members = value["members"].as_array().unwrap();
        assert_eq!(members.len(), 2);
        assert_eq!(members[0]["id"], "fanout.t0");
        assert_eq!(members[1]["id"], "fanout.t1");
        assert_eq!(members[0]["table"], "orders");
        assert_eq!(members[1]["table"], "invoices");
        let parent = load_record(&store, "fanout").unwrap().unwrap();
        assert_eq!(
            parent.group_tables,
            Some(vec!["orders".to_owned(), "invoices".to_owned()])
        );
        assert!(parent.worker_id.is_none() && parent.auto_placement);
        let child = load_record(&store, "fanout.t0").unwrap().unwrap();
        assert_eq!(child.group_parent.as_deref(), Some("fanout"));
        assert_eq!(child.poll_interval_ms, 250);
        let mut group = input.clone();
        group["syncId"] = json!("fast");
        group["pollIntervalMs"] = json!(49);
        assert_eq!(
            save(&runtime, &store, "admin", &group).unwrap_err().code,
            "invalid_poll_interval"
        );
        assert!(child.auto_placement && child.worker_id.is_none());
        assert!(child.mapping.confirmed);
        let effective = effective_scheduling(&child);
        assert_eq!(effective.placement.mode, PlacementMode::Preferred);
        assert_eq!(
            effective.placement.worker_ids,
            vec!["worker-a".to_owned(), "worker-b".to_owned()]
        );
        assert_eq!(effective.pool, "analytics");
        assert_eq!(effective.priority, Priority::High);

        let listed = list(&runtime, &store, &BTreeMap::new(), 50, 0).unwrap();
        let items = listed["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["id"], "fanout");
        assert_eq!(items[0]["group"]["total"], 2);
        assert_eq!(items[0]["group"]["draft"], 2);

        group["pollIntervalMs"] = json!(50);
        save(&runtime, &store, "admin", &group).unwrap();
        for id in ["fast", "fast.t0", "fast.t1"] {
            assert_eq!(
                load_record(&store, id).unwrap().unwrap().poll_interval_ms,
                50
            );
        }

        let mut pinned = input.clone();
        pinned["syncId"] = json!("pinned-group");
        pinned["workerId"] = json!("worker-a");
        assert_eq!(
            save(&runtime, &store, "admin", &pinned).unwrap_err().code,
            "worker_pin_unsupported"
        );
        let mut changed = input.clone();
        changed["expectedRevision"] = json!(parent.revision);
        changed["tables"] = json!(["orders"]);
        assert_eq!(
            save(&runtime, &store, "admin", &changed).unwrap_err().code,
            "sync_group_tables_immutable"
        );
        let child_revision = child.revision;
        assert_eq!(
            save(
                &runtime,
                &store,
                "admin",
                &json!({"syncId": "fanout.t0", "expectedRevision": child_revision})
            )
            .unwrap_err()
            .code,
            "group_member_managed"
        );
    }

    #[test]
    fn multi_table_group_tick_aggregates_pause_completion_and_failure() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("group.sqlite")).unwrap();
        let runtime = test_runtime();
        save(
            &runtime,
            &store,
            "admin",
            &json!({
                "syncId": "fanout",
                "tables": ["orders", "invoices"],
                "source": {"plugin": {"id": "org.example.src", "version": "1.0.0"}, "config": {"profile": "reader"}},
                "target": {"plugin": {"id": "org.example.dst", "version": "1.0.0"}, "config": {"profile": "writer"}},
                "mapping": {"confirmed": true}
            }),
        )
        .unwrap();
        let mut parent = load_record(&store, "fanout").unwrap().unwrap();
        let set_status = |id: &str, status: SyncStatus| {
            let mut child = load_record(&store, id).unwrap().unwrap();
            child.status = status;
            store_record(&store, &child).unwrap();
        };
        parent.status = SyncStatus::Pausing;
        parent.runtime.pause_requested = true;
        set_status("fanout.t0", SyncStatus::Paused);
        set_status("fanout.t1", SyncStatus::Paused);
        assert!(tick_group(&store, &mut parent, 10));
        assert_eq!(parent.status, SyncStatus::Paused);
        assert!(!parent.runtime.pause_requested);

        parent.status = SyncStatus::Running;
        set_status("fanout.t0", SyncStatus::Completed);
        set_status("fanout.t1", SyncStatus::Completed);
        assert!(tick_group(&store, &mut parent, 11));
        assert_eq!(parent.status, SyncStatus::Completed);

        parent.status = SyncStatus::Running;
        let mut failed = load_record(&store, "fanout.t1").unwrap().unwrap();
        failed.status = SyncStatus::Failed;
        failed.runtime.last_error = Some(SyncError {
            code: "worker_lost".into(),
            path: None,
            message: Some("worker gone".into()),
            job_id: Some("job-1".into()),
            step: Some("srcinc".into()),
            at_ms: 12,
        });
        store_record(&store, &failed).unwrap();
        assert!(tick_group(&store, &mut parent, 12));
        assert_eq!(parent.status, SyncStatus::Failed);
        assert_eq!(
            parent.runtime.last_error.as_ref().unwrap().code,
            "worker_lost"
        );
    }

    #[test]
    fn group_policy_requires_explicit_opt_in_and_bounded_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("groups.sqlite")).unwrap();
        let runtime = test_runtime();
        let mut input = json!({
            "syncId":"g","tables":["orders"],"rangeShards":17,
            "source":{"plugin":{"id":"org.example.src","version":"1.0.0"},"config":{}},
            "target":{"plugin":{"id":"org.example.dst","version":"1.0.0"},"config":{}}
        });
        let perform = |v: &Value| save(&runtime, &store, "admin", v);
        assert_eq!(perform(&input).unwrap_err().code, "invalid_range_shards");
        input["rangeShards"] = json!(4);
        input["autoIncludeTables"] = json!(true);
        assert_eq!(perform(&input).unwrap_err().code, "wildcard_required");
        input["tables"] = json!(["*"]);
        input["mode"] = json!("snapshot_only");
        assert_eq!(perform(&input).unwrap_err().code, "incremental_required");
        input["mode"] = json!("full_and_incremental");
        let saved = perform(&input).unwrap();
        assert_eq!(saved["autoIncludeTables"], true);
        assert_eq!(saved["rangeShards"], 4);
        let mut parent = load_record(&store, "g").unwrap().unwrap();
        parent.checks.source = Some(CheckState {
            state: CheckStatus::Ok,
            job_id: "probe".into(),
            wait_reason: None,
            checked_at_ms: Some(1),
            result: Some(json!({"tables":["one"]})),
            error: None,
        });
        resolve_group_discovery(&store, &mut parent, 2).unwrap();
        let check = parent.checks.source.as_mut().unwrap();
        assert_eq!(
            check.error.take().unwrap().code,
            "group_discovery_unsupported"
        );
        check.state = CheckStatus::Ok;
        check.result = Some(json!({"groupVersion":1,"tables":["one","two"]}));
        resolve_group_discovery(&store, &mut parent, 3).unwrap();
        let restored = load_record(&store, "g").unwrap().unwrap();
        assert_eq!(restored.group_tables.as_ref().unwrap(), &["one", "two"]);
        assert!(
            load_group_children(&store, &restored)
                .unwrap()
                .iter()
                .all(|c| c.range_shards == 4 && !c.mapping.confirmed)
        );
    }

    #[test]
    fn wildcard_group_never_starts_without_a_complete_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("partial.sqlite")).unwrap();
        let runtime = test_runtime();
        let mut parent = SyncRecord::new("partial", "admin", 1);
        parent.group_tables = Some(vec!["*".into()]);
        store_record(&store, &parent).unwrap();
        assert!(start_group(&runtime, &store, parent.clone(), 2).is_err());
        for (result, code) in [
            (
                json!({"tables":["orders"],"next":"orders"}),
                "group_discovery_incomplete",
            ),
            (json!({"tables":[]}), "group_no_tables"),
            (json!({"tables":["orders",42]}), "group_invalid_catalog"),
            (
                json!({"tables":(0..33).map(|i|format!("t{i}")).collect::<Vec<_>>()}),
                "group_too_many_tables",
            ),
        ] {
            parent.checks.source = Some(CheckState {
                state: CheckStatus::Ok,
                job_id: "probe".into(),
                wait_reason: None,
                checked_at_ms: Some(2),
                result: Some(result),
                error: None,
            });
            assert!(resolve_group_discovery(&store, &mut parent, 3).unwrap());
            let check = parent.checks.source.as_ref().unwrap();
            assert_eq!(check.state, CheckStatus::Error);
            assert_eq!(check.error.as_ref().unwrap().code, code);
            assert!(load_group_children(&store, &parent).unwrap().is_empty());
            assert!(load_record(&store, "partial.t0").unwrap().is_none());
        }
    }

    #[test]
    fn wildcard_group_materializes_discovered_tables_as_children() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("discover.sqlite")).unwrap();
        let runtime = test_runtime();
        let saved = save(
            &runtime,
            &store,
            "admin",
            &json!({
                "syncId": "discover-all",
                "tables": ["*"],
                "source": {"plugin": {"id": "org.example.src", "version": "1.0.0"}, "config": {"profile": "reader"}},
                "target": {"plugin": {"id": "org.example.dst", "version": "1.0.0"}, "config": {"profile": "writer"}}
            }),
        )
        .unwrap();
        assert_eq!(saved["group"]["discovering"], true);
        assert_eq!(saved["group"]["total"], 0);
        assert_eq!(saved["members"].as_array().unwrap().len(), 0);

        let mut parent = load_record(&store, "discover-all").unwrap().unwrap();
        parent.checks.source = Some(CheckState {
            state: CheckStatus::Ok,
            job_id: "disc-1".into(),
            wait_reason: None,
            checked_at_ms: Some(20),
            result: Some(json!({
                "tables": ["zeta", "_flowra_sink_state", "alpha", "bad name", "orders"]
            })),
            error: None,
        });
        assert!(resolve_group_discovery(&store, &mut parent, 20).unwrap());
        store_record(&store, &parent).unwrap();
        let children = load_group_children(&store, &parent).unwrap();
        let names: Vec<_> = children
            .iter()
            .filter_map(|child| child.table.clone())
            .collect();
        assert_eq!(names, vec!["alpha", "orders", "zeta"]);
        assert_eq!(
            parent.group_tables,
            Some(vec![
                "alpha".to_owned(),
                "orders".to_owned(),
                "zeta".to_owned()
            ])
        );
        for (index, child) in children.iter().enumerate() {
            assert_eq!(child.id, format!("discover-all.t{index}"));
            assert_eq!(child.group_parent.as_deref(), Some("discover-all"));
            assert!(child.auto_placement && child.worker_id.is_none());
        }
    }

    #[test]
    fn incremental_schedule_respects_poll_interval_and_pending_priority() {
        let mut record = draft();
        record.status = SyncStatus::Running;
        record.poll_interval_ms = 250;
        record.runtime.next_poll_at_ms = Some(1_000);
        let schedule = sync_schedule(&record, 900, 120);
        assert_eq!(schedule.due_at_ms, Some(1_000));
        assert!(!schedule.fallback);

        // A persisted pending batch (including a checkpoint pending output
        // decision) always pre-empts the incremental poll interval.
        record.runtime.checkpoint = Some(checkpoint::Cursor::new(&record));
        record.runtime.pending = Some(PendingBatch {
            kind: BatchKind::Incremental,
            handle: "a".repeat(32),
            parent: None,
            changes: 1,
            transactions: 1,
            rows: 0,
            shards: 0,
            position: None,
            source_finished_at_ms: 890,
        });
        let schedule = sync_schedule(&record, 900, 120);
        assert_eq!(schedule.due_at_ms, Some(900));
        assert!(!schedule.fallback);

        // Pausing settles at the next round without waiting for the poll timer.
        record.runtime.pending = None;
        record.runtime.pause_requested = true;
        assert_eq!(sync_schedule(&record, 900, 120).due_at_ms, Some(900));
        record.runtime.pause_requested = false;

        // A job in flight waits for its terminal hint, protected by fallback.
        record.runtime.active_job_id = Some("job-1".into());
        let schedule = sync_schedule(&record, 900, 120);
        assert_eq!(schedule.due_at_ms, None);
        assert!(schedule.fallback);

        // Without an in-flight job the persisted poll deadline is the only timer.
        record.runtime.active_job_id = None;
        record.runtime.next_poll_at_ms = Some(950);
        let schedule = sync_schedule(&record, 900, 120);
        assert_eq!(schedule.due_at_ms, Some(950));
        assert!(!schedule.fallback);

        // Settled states have no timer and no fallback.
        record.status = SyncStatus::Paused;
        assert_eq!(
            sync_schedule(&record, 900, 120),
            SyncSchedule {
                id: "orders-sync".into(),
                due_at_ms: None,
                fallback: false,
            }
        );
    }

    #[test]
    fn draft_checks_and_group_discovery_poll_on_controller_cadence() {
        let mut record = draft();
        assert_eq!(sync_schedule(&record, 100, 120).due_at_ms, None);
        record.checks.source = Some(CheckState {
            state: CheckStatus::Pending,
            job_id: "sc-1".into(),
            wait_reason: None,
            checked_at_ms: None,
            result: None,
            error: None,
        });
        let schedule = sync_schedule(&record, 100, 120);
        assert_eq!(schedule.due_at_ms, Some(220));
        assert!(!schedule.fallback);

        let mut group = draft();
        group.id = "fanout".into();
        group.group_tables = Some(vec!["orders".into()]);
        assert_eq!(sync_schedule(&group, 100, 120).due_at_ms, None);
        group.checks.source = Some(CheckState {
            state: CheckStatus::Pending,
            job_id: "sc-2".into(),
            wait_reason: None,
            checked_at_ms: None,
            result: None,
            error: None,
        });
        assert_eq!(sync_schedule(&group, 100, 120).due_at_ms, Some(220));
        group.checks.source = None;
        group.status = SyncStatus::Running;
        group.auto_include_tables = true;
        assert_eq!(sync_schedule(&group, 100, 120).due_at_ms, Some(220));
        group.auto_include_tables = false;
        assert_eq!(sync_schedule(&group, 100, 120).due_at_ms, None);
        group.status = SyncStatus::Paused;
        assert_eq!(
            sync_schedule(&group, 100, 120),
            SyncSchedule {
                id: "fanout".into(),
                due_at_ms: None,
                fallback: false,
            }
        );
    }

    #[test]
    fn pause_boundary_preempts_incremental_poll_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("pause-boundary.sqlite")).unwrap();
        let runtime = test_runtime();
        let mut record = draft();
        record.status = SyncStatus::Pausing;
        record.runtime.pause_requested = true;
        record.runtime.next_poll_at_ms = Some(unix_ms() + 60_000);
        store_record(&store, &record).unwrap();
        let now = unix_ms();
        tick_record(&runtime, &store, &mut record, now).unwrap();
        assert_eq!(record.status, SyncStatus::Paused);
        assert!(!record.runtime.pause_requested);
        assert_eq!(record.runtime.next_poll_at_ms, None);
        assert_eq!(record.history.last().unwrap().event, "paused");
        let stored = load_record(&store, &record.id).unwrap().unwrap();
        assert_eq!(stored.status, SyncStatus::Paused);
        assert_eq!(
            sync_schedule(&stored, now, 120),
            SyncSchedule {
                id: "orders-sync".into(),
                due_at_ms: None,
                fallback: false,
            }
        );
    }

    #[test]
    fn pending_batch_preempts_incremental_poll_interval() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("pending-preempt.sqlite")).unwrap();
        let runtime = test_runtime();
        let mut record = draft();
        record.status = SyncStatus::Running;
        record.runtime.next_poll_at_ms = Some(unix_ms() + 60_000);
        record.runtime.pending = Some(PendingBatch {
            kind: BatchKind::Incremental,
            handle: "a".repeat(32),
            parent: None,
            changes: 1,
            transactions: 1,
            rows: 0,
            shards: 0,
            position: None,
            source_finished_at_ms: 1,
        });
        store_record(&store, &record).unwrap();
        let now = unix_ms();
        tick_record(&runtime, &store, &mut record, now).unwrap();
        // The pending target batch was attempted immediately (and fails closed
        // without a plugin catalog) instead of waiting for nextPollAtMs.
        assert_eq!(record.status, SyncStatus::Failed);
        assert!(record.runtime.last_error.is_some());
        let stored = load_record(&store, &record.id).unwrap().unwrap();
        assert_eq!(stored.status, SyncStatus::Failed);
        assert!(
            !stored
                .history
                .iter()
                .any(|entry| entry.event == "incremental_applied")
        );
    }

    #[test]
    fn targeted_group_parent_expands_members_and_settles_pause_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("targeted-group.sqlite")).unwrap();
        let runtime = test_runtime();
        let mut parent = draft();
        parent.id = "fanout".into();
        parent.group_tables = Some(vec!["orders".into(), "invoices".into()]);
        parent.status = SyncStatus::Pausing;
        parent.runtime.pause_requested = true;
        let mut orders = draft();
        orders.id = "fanout.t0".into();
        orders.group_parent = Some("fanout".into());
        orders.table = Some("orders".into());
        orders.status = SyncStatus::Running;
        orders.runtime.base.state = "done".into();
        orders.runtime.next_poll_at_ms = Some(unix_ms() + 60_000);
        let mut invoices = draft();
        invoices.id = "fanout.t1".into();
        invoices.group_parent = Some("fanout".into());
        invoices.table = Some("invoices".into());
        invoices.status = SyncStatus::Running;
        invoices.runtime.base.state = "done".into();
        invoices.runtime.next_poll_at_ms = Some(unix_ms() + 60_000);
        store_group(&store, &parent, &[orders, invoices]).unwrap();
        let stop = AtomicBool::new(false);
        let schedules = tick_ids(&runtime, &mut store, &stop, &["fanout".to_owned()], 120).unwrap();
        let by_id: BTreeMap<String, SyncSchedule> = schedules
            .into_iter()
            .map(|schedule| (schedule.id.clone(), schedule))
            .collect();
        assert!(by_id.contains_key("fanout"));
        assert!(by_id.contains_key("fanout.t0"));
        assert!(by_id.contains_key("fanout.t1"));
        for id in ["fanout.t0", "fanout.t1"] {
            let stored = load_record(&store, id).unwrap().unwrap();
            assert_eq!(stored.status, SyncStatus::Paused, "{id} did not settle");
            assert!(!stored.runtime.pause_requested);
        }
        let stored_parent = load_record(&store, "fanout").unwrap().unwrap();
        assert_eq!(stored_parent.status, SyncStatus::Paused);
        assert!(
            by_id
                .values()
                .all(|schedule| schedule.due_at_ms.is_none() && !schedule.fallback)
        );
    }

    #[test]
    fn targeted_member_hint_also_aggregates_group_parent() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(&dir.path().join("targeted-parent.sqlite")).unwrap();
        let runtime = test_runtime();
        let mut parent = draft();
        parent.id = "fanout".into();
        parent.group_tables = Some(vec!["orders".into(), "invoices".into()]);
        parent.status = SyncStatus::Running;
        let mut orders = draft();
        orders.id = "fanout.t0".into();
        orders.group_parent = Some("fanout".into());
        orders.table = Some("orders".into());
        orders.status = SyncStatus::Completed;
        let mut invoices = draft();
        invoices.id = "fanout.t1".into();
        invoices.group_parent = Some("fanout".into());
        invoices.table = Some("invoices".into());
        invoices.status = SyncStatus::Completed;
        store_group(&store, &parent, &[orders, invoices]).unwrap();
        let stop = AtomicBool::new(false);
        let schedules =
            tick_ids(&runtime, &mut store, &stop, &["fanout.t0".to_owned()], 120).unwrap();
        let by_id: BTreeMap<String, SyncSchedule> = schedules
            .into_iter()
            .map(|schedule| (schedule.id.clone(), schedule))
            .collect();
        assert!(by_id.contains_key("fanout"));
        let stored_parent = load_record(&store, "fanout").unwrap().unwrap();
        assert_eq!(stored_parent.status, SyncStatus::Completed);
    }
}
