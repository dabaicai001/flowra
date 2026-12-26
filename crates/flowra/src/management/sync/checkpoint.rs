//! Native sync transitions. Only the controller may advance a managed run.
//! Worker results are staged on a copy, then both records are saved by CAS.
use super::*;
use crate::plan::checkpoint::{CheckpointCoordinator, SyncBatch, SyncCommit};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Cursor {
    run_id: String,
    checkpoint_id: u64,
    plan_digest: String,
    manifest_digest: Option<String>,
    pub(super) pending_output: bool,
}

impl Cursor {
    pub(super) fn new(record: &SyncRecord) -> Self {
        let mut text = String::new();
        canonical_json(
            &json!({
                "format":"flowra-sync@1", "id":record.id, "revision":record.revision,
                "snapshotId":record.runtime.snapshot_id,"mode":record.mode,"table":record.table,
                "source":record.source,"target":record.target,"scheduling":effective_scheduling(record),
            }),
            &mut text,
        );
        if record.range_shards > 1 || record.require_empty {
            text.push_str(&format!(
                ":ranges-v1:{}:{}",
                record.range_shards, record.require_empty
            ));
        }
        Self {
            run_id: format!("sync-{}", record.runtime.snapshot_id),
            plan_digest: sha256_hex(&text),
            checkpoint_id: 0,
            manifest_digest: None,
            pending_output: false,
        }
    }
}

pub(super) fn native_pair(store: &Store, source: bool, target: bool) -> Result<bool, ApiError> {
    if source != target {
        return Err(ApiError::invalid("mixed_sync_runtime").path("/target/plugin"));
    }
    if source && !store.shared_sync() {
        return Err(ApiError::invalid("shared_storage_required")
            .message("Rust 同步需要共享元数据和对象存储。"));
    }
    Ok(source)
}

fn coordinator(store: &Store) -> Result<&CheckpointCoordinator, String> {
    store
        .checkpoints()
        .filter(|_| store.shared_sync())
        .ok_or_else(|| "shared_storage_required".into())
}

fn batch(record: &SyncRecord) -> Result<SyncBatch, String> {
    let run = &record.runtime;
    let cursor = run.checkpoint.as_ref().ok_or("sync_checkpoint_missing")?;
    let initial = Cursor::new(record);
    let pending = run.pending.as_ref().ok_or("sync_missing_pending_batch")?;
    if cursor.plan_digest != initial.plan_digest
        || cursor.run_id != initial.run_id
        || Some(&pending.handle) != run.source_handle.as_ref()
        || pending.position != run.source_position
        || (pending.kind == BatchKind::Incremental && pending.parent != run.applied.last_handle)
    {
        return Err("sync_checkpoint_mismatch".into());
    }
    Ok(SyncBatch {
        run_id: cursor.run_id.clone(),
        task_id: record.id.clone(),
        plan_digest: cursor.plan_digest.clone(),
        generation: run.generation,
        checkpoint_id: cursor.checkpoint_id,
        position: json!({"snapshotId":run.snapshot_id,"handle":pending.handle,"position":pending.position}),
        output: json!({"format":"flowra-sync-output@1","batch":pending.handle,"parent":pending.parent,
            "operation":if pending.kind==BatchKind::Rebase {"rebase"} else {"apply"},
            "plugin":record.target.as_ref().map(|endpoint|&endpoint.plugin)}),
    })
}

/// Validate the current attempt independently of the control connection.
/// A pausing task may still drain its previously decided output.
pub(crate) async fn verify_sync_order(
    shared: &crate::storage::SharedBackend,
    id: &str,
    job_id: &str,
    worker: &str,
    run: &crate::plugin::PluginRun,
    form: &crate::plugin::PluginForm,
) -> Result<Option<crate::dispatch::SyncFence>, crate::plugin::PluginError> {
    use crate::plugin::PluginError;
    let stale = || PluginError::new("stale_sync_assignment");
    let stored = shared
        .read_record(crate::management::store::SYNC, id)
        .await
        .map_err(|_| PluginError::new("assignment_unavailable"))?
        .ok_or_else(stale)?;
    let record = decode_record((stored.value, Some(stored.revision))).map_err(|_| stale())?;
    let state = &record.runtime;
    let slot = ranges::slot(&record, job_id).ok_or_else(stale)?;
    let step = state.active_step.ok_or_else(stale)?;
    let cursor = state.checkpoint.as_ref().ok_or_else(stale)?;
    let expected = Cursor::new(&record);
    let endpoint = if step.is_source() {
        &record.source
    } else {
        &record.target
    };
    let plugin = &endpoint.as_ref().ok_or_else(stale)?.plugin;
    if record.id != id
        || !matches!(record.status, SyncStatus::Running | SyncStatus::Pausing)
        || record
            .worker_id
            .as_deref()
            .is_some_and(|pinned| pinned != worker)
        || state.active_job_id != Some(job_id_for(&record, state.attempt, step))
        || state.snapshot_id != format!("{id}-g{}", state.generation)
        || cursor.run_id != expected.run_id
        || cursor.plan_digest != expected.plan_digest
        || plugin.id != run.plugin.id
        || plugin.version != run.plugin.version
        || plugin.digest.as_ref() != Some(&run.plugin.digest)
    {
        return Err(stale());
    }
    let config = match step {
        ActiveStep::SourceBase => source_base_config(&record, false),
        ActiveStep::SourceIncremental => {
            source_incremental_config(&record, state.source_handle.as_deref().ok_or_else(stale)?)
        }
        _ => target_config(&record),
    };
    if form.validate(&config).map_err(|_| stale())? != run.config {
        return Err(stale());
    }
    if step.is_source() {
        if state.pending.is_some()
            || cursor.pending_output
            || run.operation != "snapshot"
            || run.input != ranges::input(&record, step, slot)
        {
            return Err(stale());
        }
        return Ok(None);
    }
    let pending = state.pending.as_ref().ok_or_else(stale)?;
    let (expected_step, operation) = match pending.kind {
        BatchKind::Base => (ActiveStep::SinkBase, "apply"),
        BatchKind::Incremental => (ActiveStep::SinkIncremental, "apply"),
        BatchKind::Rebase => (ActiveStep::SinkRebase, "rebase"),
    };
    if step != expected_step
        || !cursor.pending_output
        || run.operation != operation
        || run.input != sink_input(&record, pending)
    {
        return Err(stale());
    }
    batch(&record)
        .map_err(|_| stale())?
        .verify_output(shared, cursor.manifest_digest.as_deref().ok_or_else(stale)?)
        .await
        .map_err(|e| PluginError::new(e.code))?;
    Ok(Some(crate::dispatch::SyncFence {
        sync_id: record.id,
        generation: state.generation,
        attempt: state.attempt,
    }))
}

fn pending(
    store: &Store,
    record: &SyncRecord,
    ack: Option<u64>,
) -> Result<Option<SyncCommit>, String> {
    let cursor = record
        .runtime
        .checkpoint
        .as_ref()
        .filter(|c| c.pending_output)
        .ok_or("sync_checkpoint_missing")?;
    let digest = cursor
        .manifest_digest
        .as_deref()
        .ok_or("sync_checkpoint_missing")?;
    coordinator(store)?
        .pending_sync(&batch(record)?, digest, ack)
        .map_err(|e| e.code.to_owned())
}

pub(super) fn verify_pending(store: &Store, record: &SyncRecord) -> Result<(), String> {
    pending(store, record, None).map(|_| ())
}

pub(super) fn complete(
    store: &Store,
    record: &mut SyncRecord,
    step: ActiveStep,
    result: &Value,
    now: u64,
) -> Result<SyncCommit, String> {
    let mut next = record.clone();
    let commit = if step.is_source() {
        let snapshot = &result["snapshot"];
        if step == ActiveStep::SourceBase
            && next.range_shards > 1
            && !next
                .ranges
                .as_ref()
                .is_some_and(|progress| progress.matches_merge(snapshot))
        {
            return Err("range_merge_mismatch".into());
        }
        if next.runtime.pending.is_some()
            || snapshot["snapshotId"] != next.runtime.snapshot_id
            || snapshot["table"].as_str() != next.table.as_deref()
            || snapshot["position"]
                .as_object()
                .is_none_or(|v| v.is_empty())
            || !matches!(snapshot.get("parent"), Some(Value::Null | Value::String(_)))
        {
            return Err("invalid_source_result".into());
        }
        process_source_result(&mut next, step, result, now)?;
        let cursor = next
            .runtime
            .checkpoint
            .as_mut()
            .ok_or("sync_checkpoint_missing")?;
        cursor.checkpoint_id = cursor
            .checkpoint_id
            .checked_add(1)
            .ok_or("checkpoint_exhausted")?;
        let commit = coordinator(store)?
            .decide_sync(&batch(&next)?, now)
            .map_err(|e| e.code.to_owned())?;
        let cursor = next
            .runtime
            .checkpoint
            .as_mut()
            .ok_or("sync_checkpoint_missing")?;
        cursor.manifest_digest = Some(commit.digest.clone());
        cursor.pending_output = true;
        commit
    } else {
        let output = next
            .runtime
            .pending
            .clone()
            .ok_or("sync_missing_pending_batch")?;
        let sink = &result["sink"];
        if sink["table"].as_str() != next.table.as_deref()
            || sink.get("parent") != Some(&json!(output.parent))
            || sink["applied"]
                .as_bool()
                .zip(sink["alreadyApplied"].as_bool())
                .is_none_or(|(a, b)| a == b)
            || sink["seq"]
                .as_u64()
                .is_none_or(|seq| Some(seq) != next.runtime.applied.seq.checked_add(1))
        {
            return Err("invalid_sink_result".into());
        }
        process_sink_result(&mut next, output, result, now)?;
        let commit = pending(store, record, Some(now))?.ok_or("sync_checkpoint_missing")?;
        next.runtime
            .checkpoint
            .as_mut()
            .ok_or("sync_checkpoint_missing")?
            .pending_output = false;
        commit
    };
    *record = next;
    Ok(commit)
}
