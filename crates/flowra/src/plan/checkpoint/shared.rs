//! Shared-storage checkpoint coordinator (P02b).
//!
//! Each run's control metadata is one compare-and-swap document in the
//! versioned shared metadata store. Snapshot bytes are immutable
//! content-addressed objects in the shared object store; a local cache may be
//! cleared at any time. Decisions, reports, output handles and generation
//! fencing are committed by one atomic conditional document write.

use super::*;
use crate::storage::SharedBackend;
use flowra_store::{ExpectedRevision, Record, RecordMutation, RecordOrder, RecordWrite};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) mod retention;
pub(super) mod sync;

const RUN_SCOPE: &str = "checkpoint.run";
const BLOB_SCOPE: &str = "checkpoint.blob";

#[derive(Clone, Serialize, Deserialize)]
struct UploadRow {
    generation: u64,
    digest: String,
    created_at_ms: u64,
}

#[derive(Clone, Serialize, Deserialize, Default)]
struct RunState {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sync_managed: bool,
    run: RunRow,
    checkpoints: BTreeMap<u64, CheckpointRow>,
    reports: BTreeMap<String, ReportRow>,
    uploads: BTreeMap<String, UploadRow>,
    handles: BTreeMap<String, HandleRow>,
}

impl Default for RunRow {
    fn default() -> Self {
        Self {
            run_id: String::new(),
            task_id: String::new(),
            plan_id: String::new(),
            plan_digest: String::new(),
            state_identity: String::new(),
            state_encoding: String::new(),
            sharding: ShardingSpec::default_spec(),
            participants: Vec::new(),
            current_generation: 0,
            last_committed_checkpoint: None,
            created_at_ms: 0,
            updated_at_ms: 0,
        }
    }
}

enum Prepared {
    Source(Value),
    Operator(String),
    Sink(Value),
}

pub(super) struct SharedCheckpoint {
    backend: Arc<SharedBackend>,
}

impl SharedCheckpoint {
    pub(super) fn new(backend: Arc<SharedBackend>) -> Self {
        Self { backend }
    }

    fn decode_state(record: &Record) -> Result<(RunState, i64), EngineError> {
        let state: RunState = serde_json::from_value(record.value.clone())
            .map_err(|_| storage_error("stored checkpoint run state is invalid"))?;
        Ok((state, record.revision as i64))
    }

    fn load_state(&self, run_id: &str) -> Result<Option<(RunState, i64)>, EngineError> {
        self.backend
            .get_record(RUN_SCOPE, run_id)
            .map_err(|_| storage_error("cannot read checkpoint runs"))?
            .map(|record| Self::decode_state(&record))
            .transpose()
    }

    fn save_state(
        &self,
        run_id: &str,
        revision: Option<i64>,
        state: &RunState,
    ) -> Result<(), EngineError> {
        if state.sync_managed {
            return Err(error(
                "sync_checkpoint_managed",
                "use syncs.resume to retry this output",
            ));
        }
        let value = serde_json::to_value(state).map_err(|err| {
            error(
                "storage_error",
                format!("cannot encode checkpoint run state: {err}"),
            )
        })?;
        let expected = revision
            .map(|revision| ExpectedRevision::Revision(revision as u64))
            .unwrap_or(ExpectedRevision::Missing);
        self.backend
            .mutate_records(&[RecordMutation::Write(RecordWrite {
                scope: RUN_SCOPE.into(),
                key: run_id.into(),
                expected,
                sort_key: 0,
                value,
            })])
            .map(|_| ())
            .map_err(|failure| match failure {
                flowra_store::StoreError::Conflict(_) | flowra_store::StoreError::Fenced(_) => {
                    error(
                        "storage_conflict",
                        "checkpoint run changed concurrently; retry",
                    )
                }
                _ => storage_error("cannot commit checkpoint run state"),
            })
    }

    fn all_states(&self) -> Result<Vec<RunState>, EngineError> {
        let mut states = Vec::new();
        let mut offset = 0u64;
        loop {
            let page = self
                .backend
                .list_records(RUN_SCOPE, "", RecordOrder::OrdinalAscending, 1000, offset)
                .map_err(|_| storage_error("cannot read checkpoint runs"))?;
            let count = page.len();
            for record in page {
                states.push(Self::decode_state(&record)?.0);
            }
            if count < 1000 {
                break;
            }
            offset = offset
                .checked_add(count as u64)
                .ok_or_else(|| storage_error("checkpoint run list overflow"))?;
        }
        Ok(states)
    }

    fn get_blob_meta(&self, digest: &str) -> Result<Option<BlobRow>, EngineError> {
        let Some(record) = self
            .backend
            .get_record(BLOB_SCOPE, digest)
            .map_err(|_| storage_error("cannot read snapshots"))?
        else {
            return Ok(None);
        };
        serde_json::from_value(record.value)
            .map(Some)
            .map_err(|_| storage_error("stored snapshot metadata is invalid"))
    }

    fn verify_object(&self, digest: &str, expected_size: u64) -> Result<Vec<u8>, EngineError> {
        if !is_digest(digest) {
            return Err(error("snapshot_corrupt", "snapshot digest is malformed"));
        }
        let meta = self
            .backend
            .get_record(BLOB_SCOPE, digest)
            .map_err(|_| storage_error("cannot read snapshot location"))?
            .ok_or_else(|| error("snapshot_missing", "snapshot metadata missing"))?;
        let bytes = match self
            .backend
            .read_snapshot(meta.value["token"].as_str(), digest)
        {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                return Err(error(
                    "snapshot_missing",
                    format!("snapshot {digest} is missing from shared object storage"),
                ));
            }
            Err(_) => return Err(storage_error("cannot read shared snapshot storage")),
        };
        if bytes.len() as u64 != expected_size || sha256_hex(&bytes) != digest {
            return Err(error(
                "snapshot_corrupt",
                format!("snapshot {digest} on shared storage does not match its digest"),
            ));
        }
        Ok(bytes)
    }

    fn run_state_info(&self, state: &RunState) -> (String, Option<u64>, usize) {
        let active = state
            .checkpoints
            .values()
            .filter(|checkpoint| checkpoint.state == "preparing")
            .map(|checkpoint| checkpoint.checkpoint_id)
            .max();
        let pending = state
            .handles
            .values()
            .filter(|handle| handle.state == "commit_pending")
            .count();
        let value = if let Some(checkpoint_id) = active {
            let prepared = state
                .reports
                .keys()
                .filter(|key| key.starts_with(&format!("{checkpoint_id}:")))
                .count();
            if prepared >= state.run.participants.len() {
                "Prepared"
            } else {
                "Preparing"
            }
        } else if pending > 0 {
            "Committing"
        } else {
            "Ready"
        };
        (value.to_owned(), active, pending)
    }

    fn run_summary(&self, state: &RunState) -> Value {
        let run = &state.run;
        let (phase, _, _) = self.run_state_info(state);
        json!({
            "runId": run.run_id,
            "taskId": run.task_id,
            "planId": run.plan_id,
            "planDigest": run.plan_digest,
            "stateIdentity": run.state_identity,
            "stateEncoding": run.state_encoding,
            "sharding": run.sharding,
            "currentGeneration": run.current_generation,
            "lastCommittedCheckpoint": run.last_committed_checkpoint,
            "state": phase,
            "checkpointCount": state.checkpoints.len(),
            "createdAtMs": run.created_at_ms,
            "updatedAtMs": run.updated_at_ms,
        })
    }

    fn run_detail_from(&self, state: &RunState) -> Value {
        let mut value = self.run_summary(state);
        let (_, active, pending) = self.run_state_info(state);
        value["participants"] = json!(state.run.participants);
        value["activeCheckpoint"] = json!(active);
        value["pendingOutputHandles"] = json!(pending);
        value
    }

    fn validate_preparing(
        &self,
        state: &RunState,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        expected_kind: ParticipantKind,
    ) -> Result<CheckpointRow, EngineError> {
        if !valid_id(&state.run.run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        if !valid_id(participant_id) {
            return Err(invalid_id("invalid_participant", "participantId"));
        }
        ensure_generation(&state.run, generation)?;
        let declared = participant(&state.run, participant_id)?;
        ensure_kind(declared, expected_kind)?;
        let checkpoint = state
            .checkpoints
            .get(&checkpoint_id)
            .cloned()
            .ok_or_else(|| {
                error(
                    "checkpoint_not_found",
                    format!(
                        "checkpoint '{}@{checkpoint_id}' does not exist",
                        state.run.run_id
                    ),
                )
            })?;
        if checkpoint.generation != generation {
            return Err(error(
                "stale_generation",
                format!(
                    "checkpoint {checkpoint_id} belongs to generation {}, current generation is {generation}",
                    checkpoint.generation
                ),
            ));
        }
        if checkpoint.state != "preparing" {
            return Err(error(
                "checkpoint_closed",
                format!("checkpoint {checkpoint_id} is already {}", checkpoint.state),
            ));
        }
        Ok(checkpoint)
    }

    pub(super) fn open_run(
        &self,
        spec: OpenRun,
        now_ms: u64,
    ) -> Result<(Value, bool), EngineError> {
        if !valid_id(&spec.run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        if !valid_id(&spec.task_id) {
            return Err(invalid_id("invalid_task_id", "taskId"));
        }
        if spec.plan_id.is_empty() || spec.plan_id.len() > 96 {
            return Err(error("invalid_plan_id", "planId must be 1-96 characters"));
        }
        if !is_digest(&spec.plan_digest) {
            return Err(error(
                "invalid_plan_digest",
                "planDigest must be 64 lowercase hex characters",
            ));
        }
        if !is_digest(&spec.state_identity) {
            return Err(error(
                "invalid_state_identity",
                "stateIdentity must be 64 lowercase hex characters",
            ));
        }
        if spec.state_encoding != STATE_ENCODING {
            return Err(error(
                "unsupported_state_encoding",
                format!(
                    "state encoding '{}' is not supported; expected {STATE_ENCODING}",
                    spec.state_encoding
                ),
            ));
        }
        spec.sharding
            .check()
            .map_err(|error| EngineError::new("invalid_sharding", error.message))?;
        if spec.participants.is_empty() || spec.participants.len() > MAX_CHECKPOINT_PARTICIPANTS {
            return Err(error(
                "invalid_participants",
                format!(
                    "a checkpoint run declares between 1 and {MAX_CHECKPOINT_PARTICIPANTS} participants"
                ),
            ));
        }
        let mut participants = spec.participants.clone();
        participants.sort_by(|left, right| left.id.cmp(&right.id));
        let mut seen = std::collections::BTreeSet::new();
        for participant in &participants {
            if !valid_id(&participant.id) {
                return Err(invalid_id("invalid_participant", "participant id"));
            }
            if !seen.insert(participant.id.as_str()) {
                return Err(error(
                    "invalid_participants",
                    format!(
                        "participant '{}' is declared more than once",
                        participant.id
                    ),
                ));
            }
        }
        if let Some((existing, _)) = self.load_state(&spec.run_id)? {
            let same = existing.run.task_id == spec.task_id
                && existing.run.plan_id == spec.plan_id
                && existing.run.plan_digest == spec.plan_digest
                && existing.run.state_identity == spec.state_identity
                && existing.run.state_encoding == spec.state_encoding
                && existing.run.sharding == spec.sharding
                && existing.run.participants == participants;
            if !same {
                return Err(error(
                    "run_conflict",
                    format!(
                        "checkpoint run '{}' is already pinned to a different plan or participant set",
                        spec.run_id
                    ),
                ));
            }
            return Ok((self.run_detail_from(&existing), false));
        }
        let run = RunRow {
            run_id: spec.run_id.clone(),
            task_id: spec.task_id,
            plan_id: spec.plan_id,
            plan_digest: spec.plan_digest,
            state_identity: spec.state_identity,
            state_encoding: spec.state_encoding,
            sharding: spec.sharding,
            participants,
            current_generation: 1,
            last_committed_checkpoint: None,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        };
        let state = RunState {
            run,
            ..RunState::default()
        };
        self.save_state(&spec.run_id, None, &state)?;
        Ok((self.run_detail_from(&state), true))
    }

    pub(super) fn run_detail(&self, run_id: &str) -> Result<Value, EngineError> {
        let state = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        Ok(self.run_detail_from(&state.0))
    }

    pub(super) fn list_runs(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), EngineError> {
        let mut states = self.all_states()?;
        states.sort_by(|left, right| left.run.run_id.cmp(&right.run.run_id));
        let mut items: Vec<Value> = states
            .iter()
            .skip(offset)
            .map(|state| self.run_summary(state))
            .collect();
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok((items, has_more))
    }

    pub(super) fn start_checkpoint(
        &self,
        run_id: &str,
        generation: u64,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        let (mut state, revision) = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&state.run, generation)?;
        if let Some(active) = state
            .checkpoints
            .values()
            .filter(|checkpoint| checkpoint.state == "preparing")
            .map(|checkpoint| checkpoint.checkpoint_id)
            .max()
        {
            return Err(error(
                "checkpoint_in_progress",
                format!("checkpoint {active} is still preparing; resolve or recover it first"),
            ));
        }
        if let Some(handle) = state
            .handles
            .values()
            .find(|handle| handle.state == "commit_pending")
        {
            return Err(error(
                "outputs_pending",
                format!(
                    "output handle '{}' still awaits an idempotent commit acknowledgement",
                    handle.handle_id
                ),
            ));
        }
        let checkpoint_id = state
            .checkpoints
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| error("checkpoint_exhausted", "checkpoint ID exhausted"))?;
        state.checkpoints.insert(
            checkpoint_id,
            CheckpointRow {
                run_id: run_id.to_owned(),
                checkpoint_id,
                generation,
                state: "preparing".into(),
                decision: None,
                manifest_digest: None,
                manifest: None,
                created_at_ms: now_ms,
                decided_at_ms: None,
            },
        );
        state.run.updated_at_ms = now_ms;
        self.save_compacted(&mut state, revision, now_ms)?;
        self.checkpoint_detail_from(&state, checkpoint_id)
    }

    pub(super) fn upload_snapshot(
        &self,
        upload: SnapshotUpload,
        now_ms: u64,
    ) -> Result<(Value, bool), EngineError> {
        let restored = StateStore::restore(&upload.state).map_err(|error| {
            EngineError::new(
                error.code,
                format!("operator state snapshot is invalid: {}", error.message),
            )
        })?;
        let canonical = restored.snapshot();
        let bytes = bounded_json(
            &canonical,
            MAX_SNAPSHOT_BYTES,
            "snapshot_too_large",
            "one operator state snapshot",
        )?;
        let digest = sha256_hex(&bytes);
        let size_bytes = bytes.len() as u64;
        for _ in 0..8 {
            let (mut state, revision) = self.load_state(&upload.run_id)?.ok_or_else(|| {
                error(
                    "run_not_found",
                    format!("checkpoint run '{}' does not exist", upload.run_id),
                )
            })?;
            self.validate_preparing(
                &state,
                upload.generation,
                upload.checkpoint_id,
                &upload.participant_id,
                ParticipantKind::Operator,
            )?;
            let key = format!("{}:{}", upload.checkpoint_id, upload.participant_id);
            if let Some(existing) = state.uploads.get(&key) {
                if existing.digest != digest {
                    return Err(error(
                        "snapshot_conflict",
                        format!(
                            "participant '{}' already uploaded snapshot {} for checkpoint {}",
                            upload.participant_id, existing.digest, upload.checkpoint_id
                        ),
                    ));
                }
                return Ok((
                    json!({
                        "snapshotId": digest,
                        "digest": digest,
                        "sizeBytes": size_bytes,
                        "stateEncoding": STATE_ENCODING,
                        "createdAtMs": existing.created_at_ms,
                        "created": false,
                    }),
                    false,
                ));
            }
            let mut mutations = self.reference_snapshot(&digest, &bytes, now_ms)?;
            state.uploads.insert(
                key,
                UploadRow {
                    generation: upload.generation,
                    digest: digest.clone(),
                    created_at_ms: now_ms,
                },
            );
            state.run.updated_at_ms = now_ms;
            mutations.push(RecordMutation::Write(RecordWrite {
                scope: RUN_SCOPE.into(),
                key: upload.run_id.clone(),
                expected: ExpectedRevision::Revision(revision as u64),
                sort_key: 0,
                value: serde_json::to_value(&state).map_err(|err| {
                    error(
                        "storage_error",
                        format!("cannot encode checkpoint run state: {err}"),
                    )
                })?,
            }));
            match self.backend.mutate_records(&mutations) {
                Ok(_) => {
                    return Ok((
                        json!({
                            "snapshotId": digest,
                            "digest": digest,
                            "sizeBytes": size_bytes,
                            "stateEncoding": STATE_ENCODING,
                            "createdAtMs": now_ms,
                            "created": true,
                        }),
                        true,
                    ));
                }
                Err(flowra_store::StoreError::Conflict(_))
                | Err(flowra_store::StoreError::Fenced(_)) => continue,
                Err(_) => return Err(storage_error("cannot commit snapshot upload")),
            }
        }
        Err(error(
            "storage_conflict",
            "snapshot upload contended with another writer",
        ))
    }

    fn prepare_report(
        &self,
        kind: Prepared,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        now_ms: u64,
    ) -> Result<bool, EngineError> {
        let (expected_kind, kind_text, payload) = match &kind {
            Prepared::Source(position) => (
                ParticipantKind::Source,
                "source",
                json!({"position": position}),
            ),
            Prepared::Operator(digest) => (
                ParticipantKind::Operator,
                "operator",
                json!({"snapshotDigest": digest}),
            ),
            Prepared::Sink(handle) => (
                ParticipantKind::Sink,
                "sink",
                json!({"outputHandle": handle}),
            ),
        };
        let (mut state, revision) = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        self.validate_preparing(
            &state,
            generation,
            checkpoint_id,
            participant_id,
            expected_kind,
        )?;
        let payload_text = serde_json::to_string(&payload)
            .map_err(|_| storage_error("cannot encode prepare report"))?;
        let key = format!("{checkpoint_id}:{participant_id}");
        if let Some(existing) = state.reports.get(&key) {
            if existing.kind == kind_text
                && existing.payload == payload_text
                && existing.generation == generation
            {
                return Ok(true);
            }
            return Err(error(
                "prepare_conflict",
                format!(
                    "participant '{participant_id}' already prepared different data for checkpoint {checkpoint_id}"
                ),
            ));
        }
        match &kind {
            Prepared::Source(_) => {}
            Prepared::Operator(digest) => {
                let Some(upload) = state.uploads.get(&key) else {
                    return Err(error(
                        "snapshot_not_uploaded",
                        format!(
                            "participant '{participant_id}' has not uploaded a snapshot for checkpoint {checkpoint_id}"
                        ),
                    ));
                };
                if upload.generation != generation || upload.digest != *digest {
                    return Err(error(
                        "snapshot_not_uploaded",
                        format!("participant '{participant_id}' has no matching snapshot upload"),
                    ));
                }
                if self.get_blob_meta(digest)?.is_none() {
                    return Err(error("snapshot_missing", "snapshot metadata is missing"));
                }
            }
            Prepared::Sink(handle) => {
                let handle_id = handle_id_for(run_id, checkpoint_id, participant_id);
                state.handles.insert(
                    handle_id.clone(),
                    HandleRow {
                        handle_id,
                        checkpoint_id,
                        generation,
                        participant_id: participant_id.to_owned(),
                        descriptor: serde_json::to_string(handle)
                            .map_err(|_| storage_error("cannot encode output handle"))?,
                        state: "prepared".into(),
                        updated_at_ms: now_ms,
                    },
                );
            }
        }
        state.reports.insert(
            key,
            ReportRow {
                participant_id: participant_id.to_owned(),
                generation,
                kind: kind_text.to_owned(),
                payload: payload_text,
                created_at_ms: now_ms,
            },
        );
        state.run.updated_at_ms = now_ms;
        self.save_state(run_id, Some(revision), &state)?;
        Ok(false)
    }

    pub(super) fn prepare_source(
        &self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        position: Value,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if position.is_null() {
            return Err(error("invalid_position", "position must not be null"));
        }
        bounded_json(
            &position,
            MAX_POSITION_BYTES,
            "invalid_position",
            "source position",
        )?;
        let already = self.prepare_report(
            Prepared::Source(position),
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            now_ms,
        )?;
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["alreadyPrepared"] = json!(already);
        Ok(detail)
    }

    pub(super) fn prepare_operator(
        &self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        snapshot_digest: &str,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if !is_digest(snapshot_digest) {
            return Err(error(
                "invalid_snapshot_digest",
                "snapshotDigest must be 64 lowercase hex characters",
            ));
        }
        let already = self.prepare_report(
            Prepared::Operator(snapshot_digest.to_owned()),
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            now_ms,
        )?;
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["alreadyPrepared"] = json!(already);
        Ok(detail)
    }

    pub(super) fn prepare_sink(
        &self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        participant_id: &str,
        output_handle: Value,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if !output_handle.is_object() {
            return Err(error(
                "invalid_output_handle",
                "outputHandle must be a JSON object describing the sink transaction handle",
            ));
        }
        bounded_json(
            &output_handle,
            MAX_OUTPUT_HANDLE_BYTES,
            "invalid_output_handle",
            "outputHandle",
        )?;
        let already = self.prepare_report(
            Prepared::Sink(output_handle),
            run_id,
            generation,
            checkpoint_id,
            participant_id,
            now_ms,
        )?;
        let mut detail = self.checkpoint_detail(run_id, checkpoint_id)?;
        detail["alreadyPrepared"] = json!(already);
        Ok(detail)
    }

    fn read_reports(&self, state: &RunState, checkpoint_id: u64) -> Vec<ReportRow> {
        let mut reports: Vec<ReportRow> = state
            .reports
            .iter()
            .filter(|(key, _)| key.starts_with(&format!("{checkpoint_id}:")))
            .map(|(_, report)| report.clone())
            .collect();
        reports.sort_by(|left, right| left.participant_id.cmp(&right.participant_id));
        reports
    }

    fn read_handles(&self, state: &RunState) -> Vec<HandleRow> {
        state.handles.values().cloned().collect()
    }

    fn build_manifest(
        &self,
        state: &RunState,
        checkpoint: &CheckpointRow,
    ) -> Result<(Manifest, String), EngineError> {
        let run = &state.run;
        let reports = self.read_reports(state, checkpoint.checkpoint_id);
        let by_participant: BTreeMap<&str, &ReportRow> = reports
            .iter()
            .map(|report| (report.participant_id.as_str(), report))
            .collect();
        let missing: Vec<&str> = run
            .participants
            .iter()
            .filter(|participant| !by_participant.contains_key(participant.id.as_str()))
            .map(|participant| participant.id.as_str())
            .collect();
        if !missing.is_empty() {
            return Err(error(
                "checkpoint_incomplete",
                format!(
                    "checkpoint {} is missing prepare reports from: {}",
                    checkpoint.checkpoint_id,
                    missing.join(", ")
                ),
            ));
        }
        let handles = self.read_handles(state);
        let mut positions = Vec::new();
        let mut snapshots = Vec::new();
        let mut manifest_handles = Vec::new();
        for participant in &run.participants {
            let report = by_participant[participant.id.as_str()];
            if report.generation != checkpoint.generation {
                return Err(error(
                    "stale_generation",
                    format!(
                        "report for participant '{}' belongs to another generation",
                        participant.id
                    ),
                ));
            }
            let payload: Value = serde_json::from_str(&report.payload)
                .map_err(|_| storage_error("stored prepare report is invalid"))?;
            match participant.kind {
                ParticipantKind::Source => {
                    if report.kind != "source" {
                        return Err(storage_error(
                            "stored report kind does not match participant",
                        ));
                    }
                    let position = payload
                        .get("position")
                        .cloned()
                        .ok_or_else(|| storage_error("stored source report has no position"))?;
                    if position.is_null() {
                        return Err(error(
                            "invalid_position",
                            "source position must not be null",
                        ));
                    }
                    bounded_json(
                        &position,
                        MAX_POSITION_BYTES,
                        "invalid_position",
                        "source position",
                    )?;
                    positions.push(ManifestPosition {
                        participant_id: participant.id.clone(),
                        position,
                    });
                }
                ParticipantKind::Operator => {
                    if report.kind != "operator" {
                        return Err(storage_error(
                            "stored report kind does not match participant",
                        ));
                    }
                    let digest = payload
                        .get("snapshotDigest")
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            storage_error("stored operator report has no snapshot digest")
                        })?
                        .to_owned();
                    let upload = state
                        .uploads
                        .get(&format!("{}:{}", checkpoint.checkpoint_id, participant.id))
                        .ok_or_else(|| {
                            error("snapshot_missing", "operator snapshot upload is missing")
                        })?;
                    if upload.digest != digest || upload.generation != checkpoint.generation {
                        return Err(error(
                            "snapshot_missing",
                            format!(
                                "operator snapshot for '{}' does not match its prepare report",
                                participant.id
                            ),
                        ));
                    }
                    let blob = self.get_blob_meta(&digest)?.ok_or_else(|| {
                        error(
                            "snapshot_missing",
                            format!("snapshot {digest} metadata is missing"),
                        )
                    })?;
                    let bytes = self.verify_object(&digest, blob.size_bytes)?;
                    if bytes.len() as u64 != blob.size_bytes {
                        return Err(error("snapshot_corrupt", "snapshot size mismatch"));
                    }
                    snapshots.push(ManifestSnapshot {
                        participant_id: participant.id.clone(),
                        digest,
                        size_bytes: blob.size_bytes,
                    });
                }
                ParticipantKind::Sink => {
                    if report.kind != "sink" {
                        return Err(storage_error(
                            "stored report kind does not match participant",
                        ));
                    }
                    let descriptor = payload
                        .get("outputHandle")
                        .cloned()
                        .ok_or_else(|| storage_error("stored sink report has no output handle"))?;
                    let handle_id =
                        handle_id_for(&run.run_id, checkpoint.checkpoint_id, &participant.id);
                    let handle = handles
                        .iter()
                        .find(|handle| handle.handle_id == handle_id)
                        .ok_or_else(|| storage_error("stored output handle is missing"))?;
                    if handle.checkpoint_id != checkpoint.checkpoint_id
                        || handle.participant_id != participant.id
                        || handle.state != "prepared"
                    {
                        return Err(storage_error("stored output handle is inconsistent"));
                    }
                    manifest_handles.push(ManifestHandle {
                        handle_id,
                        participant_id: participant.id.clone(),
                        descriptor,
                    });
                }
            }
        }
        let manifest = Manifest {
            format: CHECKPOINT_FORMAT.to_owned(),
            run_id: run.run_id.clone(),
            task_id: run.task_id.clone(),
            plan_id: run.plan_id.clone(),
            plan_digest: run.plan_digest.clone(),
            state_identity: run.state_identity.clone(),
            state_encoding: run.state_encoding.clone(),
            checkpoint_id: checkpoint.checkpoint_id,
            generation: checkpoint.generation,
            positions,
            snapshots,
            output_handles: manifest_handles,
        };
        let bytes = serde_json::to_vec(&manifest)
            .map_err(|_| storage_error("cannot encode checkpoint manifest"))?;
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(error(
                "manifest_too_large",
                format!("checkpoint manifest is limited to {MAX_MANIFEST_BYTES} bytes"),
            ));
        }
        let digest = sha256_hex(&bytes);
        Ok((manifest, digest))
    }

    pub(super) fn resolve_checkpoint(
        &self,
        run_id: &str,
        generation: u64,
        checkpoint_id: u64,
        now_ms: u64,
    ) -> Result<(Value, bool), EngineError> {
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        let (mut state, revision) = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&state.run, generation)?;
        let checkpoint = state
            .checkpoints
            .get(&checkpoint_id)
            .cloned()
            .ok_or_else(|| {
                error(
                    "checkpoint_not_found",
                    format!("checkpoint '{run_id}@{checkpoint_id}' does not exist"),
                )
            })?;
        if checkpoint.state == "aborted" {
            return Err(error(
                "checkpoint_aborted",
                format!("checkpoint {checkpoint_id} was aborted by recovery and cannot commit"),
            ));
        }
        if checkpoint.generation != generation {
            return Err(error(
                "stale_generation",
                "checkpoint belongs to an older generation",
            ));
        }
        match checkpoint.state.as_str() {
            "committed" => {
                let mut detail = self.checkpoint_detail_from(&state, checkpoint_id)?;
                detail["created"] = json!(false);
                return Ok((detail, false));
            }
            "preparing" => {}
            _ => return Err(storage_error("stored checkpoint state is invalid")),
        }
        self.commit_prepared(&mut state, &checkpoint, now_ms)?;
        self.save_state(run_id, Some(revision), &state)?;
        let mut detail = self.checkpoint_detail_from(&state, checkpoint_id)?;
        detail["created"] = json!(true);
        Ok((detail, true))
    }

    fn commit_prepared(
        &self,
        state: &mut RunState,
        checkpoint: &CheckpointRow,
        now_ms: u64,
    ) -> Result<(), EngineError> {
        let checkpoint_id = checkpoint.checkpoint_id;
        let (manifest, manifest_digest) = self.build_manifest(state, checkpoint)?;
        let manifest_text = serde_json::to_string(&manifest)
            .map_err(|_| storage_error("cannot encode checkpoint manifest"))?;
        let updated = state
            .checkpoints
            .get_mut(&checkpoint_id)
            .expect("validated checkpoint");
        updated.state = "committed".into();
        updated.decision = Some("commit".into());
        updated.manifest_digest = Some(manifest_digest.clone());
        updated.manifest = Some(manifest_text);
        updated.decided_at_ms = Some(now_ms);
        for handle in state.handles.values_mut() {
            if handle.checkpoint_id == checkpoint_id && handle.state == "prepared" {
                handle.state = "commit_pending".into();
                handle.updated_at_ms = now_ms;
            }
        }
        let last = state
            .run
            .last_committed_checkpoint
            .unwrap_or(0)
            .max(checkpoint_id);
        state.run.last_committed_checkpoint = Some(last);
        state.run.updated_at_ms = now_ms;
        Ok(())
    }

    pub(super) fn ack_output(
        &self,
        run_id: &str,
        generation: u64,
        handle_id: &str,
        outcome: &str,
        now_ms: u64,
    ) -> Result<Value, EngineError> {
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        if handle_id.is_empty() || handle_id.len() > 192 || handle_id.chars().any(char::is_control)
        {
            return Err(error(
                "invalid_handle_id",
                "handleId must be 1-192 non-control characters",
            ));
        }
        if outcome != "committed" {
            return Err(error(
                "invalid_outcome",
                "acknowledgement outcome must be 'committed'; uncommitted writes are aborted by recovery",
            ));
        }
        let (mut state, revision) = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        ensure_generation(&state.run, generation)?;
        let handle = state.handles.get(handle_id).cloned().ok_or_else(|| {
            error(
                "handle_not_found",
                format!("output handle '{handle_id}' does not exist"),
            )
        })?;
        let checkpoint = state
            .checkpoints
            .get(&handle.checkpoint_id)
            .ok_or_else(|| storage_error("output handle references a missing checkpoint"))?;
        if checkpoint.state != "committed" || checkpoint.decision.as_deref() != Some("commit") {
            return Err(error(
                "handle_not_committable",
                format!(
                    "output handle '{handle_id}' belongs to checkpoint {} which has no durable commit decision",
                    handle.checkpoint_id
                ),
            ));
        }
        let already = handle.state == "committed";
        let new_state = match handle.state.as_str() {
            "commit_pending" => "committed",
            "committed" => "committed",
            "aborted" => {
                return Err(error(
                    "handle_not_committable",
                    format!(
                        "output handle '{handle_id}' was aborted by recovery and cannot commit"
                    ),
                ));
            }
            _ => {
                return Err(error(
                    "handle_not_committable",
                    format!("output handle '{handle_id}' is not ready to commit"),
                ));
            }
        };
        if !already {
            let stored = state.handles.get_mut(handle_id).expect("validated handle");
            stored.state = new_state.into();
            stored.updated_at_ms = now_ms;
            self.save_state(run_id, Some(revision), &state)?;
        }
        let updated_at_ms = if already {
            handle.updated_at_ms
        } else {
            now_ms
        };
        let mut value = handle_value(&handle, new_state, updated_at_ms);
        value["alreadyAcknowledged"] = json!(already);
        value["acknowledgedByGeneration"] = json!(generation);
        Ok(value)
    }

    fn checkpoint_manifest_from_state(
        state: &RunState,
        run_id: &str,
        checkpoint_id: u64,
    ) -> Result<(Manifest, String), EngineError> {
        let checkpoint = state
            .checkpoints
            .get(&checkpoint_id)
            .ok_or_else(|| storage_error("committed checkpoint is missing"))?;
        let manifest_text = checkpoint
            .manifest
            .as_ref()
            .ok_or_else(|| storage_error("committed checkpoint has no manifest"))?;
        let manifest_digest = checkpoint
            .manifest_digest
            .as_ref()
            .ok_or_else(|| storage_error("committed checkpoint has no manifest digest"))?;
        let manifest: Manifest = serde_json::from_str(manifest_text)
            .map_err(|_| storage_error("stored checkpoint manifest is invalid"))?;
        if manifest.format != CHECKPOINT_FORMAT
            || manifest.run_id != run_id
            || manifest.checkpoint_id != checkpoint_id
        {
            return Err(storage_error(
                "stored checkpoint manifest does not match its checkpoint",
            ));
        }
        let bytes = serde_json::to_vec(&manifest)
            .map_err(|_| storage_error("cannot encode checkpoint manifest"))?;
        if sha256_hex(&bytes) != *manifest_digest {
            return Err(storage_error("stored checkpoint manifest digest mismatch"));
        }
        Ok((manifest, manifest_digest.clone()))
    }

    pub(super) fn recover(
        &self,
        run_id: &str,
        now_ms: u64,
        migration: Option<(&Migration, &str, &str)>,
    ) -> Result<Value, EngineError> {
        if !valid_id(run_id) {
            return Err(invalid_id("invalid_run_id", "runId"));
        }
        let (mut state, revision) = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        if let Some((m, from_digest, identity)) = migration {
            ensure_generation(&state.run, m.generation)?;
            let (_, preparing, pending) = self.run_state_info(&state);
            if state.sync_managed
                || preparing.is_some()
                || pending > 0
                || state.run.last_committed_checkpoint.is_none()
                || state.run.plan_id != m.from_plan_id
                || state.run.plan_digest != from_digest
                || state.run.state_identity != identity
            {
                return Err(error(
                    "migration_blocked",
                    "requires current plan and a quiescent, acknowledged generic checkpoint",
                ));
            }
        }
        let previous_generation = state.run.current_generation;
        let new_generation = previous_generation
            .checked_add(1)
            .ok_or_else(|| error("generation_exhausted", "execution generation overflow"))?;
        let preparing: Vec<u64> = state
            .checkpoints
            .values()
            .filter(|checkpoint| checkpoint.state == "preparing")
            .map(|checkpoint| checkpoint.checkpoint_id)
            .collect();
        let mut aborted_checkpoint = None;
        let mut aborted_handles = Vec::new();
        if !preparing.is_empty() {
            let handles = self.read_handles(&state);
            for checkpoint_id in &preparing {
                for handle in handles.iter().filter(|handle| {
                    handle.checkpoint_id == *checkpoint_id && handle.state == "prepared"
                }) {
                    if let Some(stored) = state.handles.get_mut(&handle.handle_id) {
                        stored.state = "aborted".into();
                        stored.updated_at_ms = now_ms;
                        aborted_handles.push(handle_value(handle, "aborted", now_ms));
                    }
                }
                if let Some(checkpoint) = state.checkpoints.get_mut(checkpoint_id) {
                    checkpoint.state = "aborted".into();
                    checkpoint.decision = Some("abort".into());
                    checkpoint.decided_at_ms = Some(now_ms);
                    aborted_checkpoint = Some(*checkpoint_id);
                }
            }
        }
        state.run.current_generation = new_generation;
        state.run.updated_at_ms = now_ms;
        let pending_outputs: Vec<Value> = state
            .handles
            .values()
            .filter(|handle| handle.state == "commit_pending")
            .map(handle_row_value)
            .collect();
        let restore_target = state.run.last_committed_checkpoint;
        // Legacy contract: ordinary recovery fences every older generation and
        // aborts preparing checkpoints even when the restore objects turn out to
        // be missing or corrupt. A migration instead validates everything
        // before committing either the new generation or the new plan pointer.
        if migration.is_none() {
            self.save_state(run_id, Some(revision), &state)?;
        }
        let restore = match restore_target {
            Some(checkpoint_id) => {
                let (manifest, manifest_digest) =
                    Self::checkpoint_manifest_from_state(&state, run_id, checkpoint_id)?;
                if let Some((m, _, _)) = migration
                    && (manifest_digest != m.manifest_digest
                        || manifest.task_id != state.run.task_id
                        || manifest.state_identity != state.run.state_identity
                        || manifest.state_encoding != state.run.state_encoding
                        || manifest.plan_id != state.run.plan_id
                        || manifest.plan_digest != state.run.plan_digest)
                {
                    return Err(error("savepoint_mismatch", "restore manifest changed"));
                }
                for snapshot in &manifest.snapshots {
                    let blob = self.get_blob_meta(&snapshot.digest)?.ok_or_else(|| {
                        error("snapshot_missing", "committed snapshot metadata is missing")
                    })?;
                    if blob.size_bytes != snapshot.size_bytes {
                        return Err(error(
                            "snapshot_corrupt",
                            "committed snapshot size does not match its manifest",
                        ));
                    }
                    self.verify_object(&snapshot.digest, snapshot.size_bytes)?;
                }
                let restored_handles: Vec<Value> = state
                    .handles
                    .values()
                    .filter(|handle| handle.checkpoint_id == checkpoint_id)
                    .map(handle_row_value)
                    .collect();
                json!({
                    "checkpointId": checkpoint_id,
                    "manifestDigest": manifest_digest,
                    "positions": manifest.positions,
                    "snapshots": manifest.snapshots,
                    "outputHandles": restored_handles,
                    "manifest": manifest,
                })
            }
            None => json!({
                "checkpointId": 0,
                "manifestDigest": null,
                "positions": [],
                "snapshots": [],
                "outputHandles": [],
                "manifest": null,
            }),
        };
        if let Some((m, _, _)) = migration {
            state.run.plan_id.clone_from(&m.to_plan_id);
            state.run.plan_digest.clone_from(&m.target_digest);
            // All immutable objects were verified above; publish the new
            // generation and plan pointer in one compare-and-swap write.
            self.save_state(run_id, Some(revision), &state)?;
        }
        let action = if !pending_outputs.is_empty() {
            "commit_pending"
        } else if aborted_checkpoint.is_some() {
            "rollback"
        } else {
            "clean"
        };
        Ok(json!({
            "runId": run_id,
            "previousGeneration": previous_generation,
            "generation": new_generation,
            "action": action,
            "abortedCheckpointId": aborted_checkpoint,
            "restore": restore,
            "pendingOutputs": pending_outputs,
            "abortedHandles": aborted_handles,
            "orphanTempFilesRemoved": 0,
        }))
    }

    fn checkpoint_summary(&self, state: &RunState, checkpoint: &CheckpointRow) -> Value {
        let reports = self.read_reports(state, checkpoint.checkpoint_id);
        let prepared_ids: Vec<&str> = reports
            .iter()
            .map(|report| report.participant_id.as_str())
            .collect();
        let prepared_count = state
            .run
            .participants
            .iter()
            .filter(|participant| prepared_ids.contains(&participant.id.as_str()))
            .count();
        let pending: Vec<&str> = state
            .run
            .participants
            .iter()
            .filter(|participant| !prepared_ids.contains(&participant.id.as_str()))
            .map(|participant| participant.id.as_str())
            .collect();
        let phase =
            if checkpoint.state == "preparing" && prepared_count == state.run.participants.len() {
                "prepared"
            } else {
                checkpoint.state.as_str()
            };
        json!({
            "runId": checkpoint.run_id,
            "checkpointId": checkpoint.checkpoint_id,
            "generation": checkpoint.generation,
            "state": phase,
            "preparedParticipants": prepared_count,
            "totalParticipants": state.run.participants.len(),
            "pendingParticipants": pending,
            "decision": checkpoint.decision,
            "manifestDigest": checkpoint.manifest_digest,
            "createdAtMs": checkpoint.created_at_ms,
            "decidedAtMs": checkpoint.decided_at_ms,
        })
    }

    fn checkpoint_detail_from(
        &self,
        state: &RunState,
        checkpoint_id: u64,
    ) -> Result<Value, EngineError> {
        let checkpoint = state.checkpoints.get(&checkpoint_id).ok_or_else(|| {
            error(
                "checkpoint_not_found",
                format!(
                    "checkpoint '{}@{checkpoint_id}' does not exist",
                    state.run.run_id
                ),
            )
        })?;
        let mut value = self.checkpoint_summary(state, checkpoint);
        let reports = self.read_reports(state, checkpoint_id);
        let mut participants = Vec::new();
        let mut report_values = Vec::new();
        for declared in &state.run.participants {
            let report = reports
                .iter()
                .find(|report| report.participant_id == declared.id);
            participants.push(json!({
                "id": declared.id,
                "kind": declared.kind.as_str(),
                "status": if report.is_some() { "prepared" } else { "pending" },
            }));
            if let Some(report) = report {
                let payload: Value = serde_json::from_str(&report.payload)
                    .map_err(|_| storage_error("stored prepare report is invalid"))?;
                let mut item = json!({
                    "participantId": report.participant_id,
                    "kind": report.kind,
                    "preparedAtMs": report.created_at_ms,
                });
                match declared.kind {
                    ParticipantKind::Source => {
                        item["position"] = payload.get("position").cloned().unwrap_or(Value::Null);
                    }
                    ParticipantKind::Operator => {
                        item["snapshotDigest"] = payload
                            .get("snapshotDigest")
                            .cloned()
                            .unwrap_or(Value::Null);
                    }
                    ParticipantKind::Sink => {
                        item["handleId"] = json!(handle_id_for(
                            &state.run.run_id,
                            checkpoint_id,
                            &declared.id
                        ));
                        item["outputHandle"] =
                            payload.get("outputHandle").cloned().unwrap_or(Value::Null);
                    }
                }
                report_values.push(item);
            }
        }
        value["participants"] = json!(participants);
        value["reports"] = json!(report_values);
        value["manifest"] = match &checkpoint.manifest {
            Some(text) => serde_json::from_str(text)
                .map_err(|_| storage_error("stored checkpoint manifest is invalid"))?,
            None => Value::Null,
        };
        value["outputHandles"] = json!(
            state
                .handles
                .values()
                .filter(|handle| handle.checkpoint_id == checkpoint_id)
                .map(handle_row_value)
                .collect::<Vec<_>>()
        );
        Ok(value)
    }

    pub(super) fn checkpoint_detail(
        &self,
        run_id: &str,
        checkpoint_id: u64,
    ) -> Result<Value, EngineError> {
        let (state, _) = self.load_state(run_id)?.ok_or_else(|| {
            error(
                "run_not_found",
                format!("checkpoint run '{run_id}' does not exist"),
            )
        })?;
        self.checkpoint_detail_from(&state, checkpoint_id)
    }

    pub(super) fn list_checkpoints(
        &self,
        run_filter: Option<&str>,
        state_filter: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), EngineError> {
        if let Some(state) = state_filter
            && !matches!(state, "preparing" | "prepared" | "committed" | "aborted")
        {
            return Err(error(
                "invalid_state_filter",
                "state filter must be preparing, prepared, committed or aborted",
            ));
        }
        let mut states = self.all_states()?;
        states.sort_by(|left, right| left.run.run_id.cmp(&right.run.run_id));
        let mut matched = Vec::new();
        let mut skipped = 0usize;
        for state in &states {
            let mut checkpoints: Vec<&CheckpointRow> = state.checkpoints.values().collect();
            checkpoints.sort_by_key(|checkpoint| std::cmp::Reverse(checkpoint.checkpoint_id));
            for checkpoint in checkpoints {
                if run_filter.is_some_and(|run_id| checkpoint.run_id != run_id) {
                    continue;
                }
                let summary = self.checkpoint_summary(state, checkpoint);
                if state_filter.is_some_and(|wanted| summary["state"] != wanted) {
                    continue;
                }
                if skipped < offset {
                    skipped += 1;
                    continue;
                }
                matched.push(summary);
                if matched.len() > limit {
                    break;
                }
            }
            if matched.len() > limit {
                break;
            }
        }
        let has_more = matched.len() > limit;
        matched.truncate(limit);
        Ok((matched, has_more))
    }

    fn blob_meta_value(&self, blob: &BlobRow, created: bool) -> Result<Value, EngineError> {
        let reference_count = match blob.references {
            Some(count) => count,
            // Only legacy digests predate the atomic reference index.
            None => self
                .all_states()?
                .iter()
                .map(|state| {
                    state
                        .uploads
                        .values()
                        .filter(|upload| upload.digest == blob.digest)
                        .count() as u64
                })
                .sum(),
        };
        Ok(json!({
            "snapshotId": blob.digest,
            "digest": blob.digest,
            "sizeBytes": blob.size_bytes,
            "stateEncoding": blob.state_encoding,
            "createdAtMs": blob.created_at_ms,
            "referenceCount": reference_count,
            "created": created,
        }))
    }

    pub(super) fn list_snapshots(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), EngineError> {
        let records = self
            .backend
            .list_records(
                BLOB_SCOPE,
                "",
                RecordOrder::SortDescending,
                (limit + 1) as u32,
                offset as u64,
            )
            .map_err(|_| storage_error("cannot read snapshots"))?;
        let has_more = records.len() > limit;
        let mut items = Vec::new();
        for record in records.into_iter().take(limit) {
            let blob: BlobRow = serde_json::from_value(record.value)
                .map_err(|_| storage_error("stored snapshot metadata is invalid"))?;
            items.push(self.blob_meta_value(&blob, false)?);
        }
        Ok((items, has_more))
    }

    pub(super) fn snapshot_detail(&self, digest: &str) -> Result<Value, EngineError> {
        if !is_digest(digest) {
            return Err(error(
                "invalid_snapshot_id",
                "snapshot id must be a 64-character hex digest",
            ));
        }
        let blob = self.get_blob_meta(digest)?.ok_or_else(|| {
            error(
                "snapshot_not_found",
                format!("snapshot '{digest}' does not exist"),
            )
        })?;
        let bytes = self.verify_object(&blob.digest, blob.size_bytes)?;
        let state: Value = serde_json::from_slice(&bytes)
            .map_err(|_| error("snapshot_corrupt", "stored snapshot is not valid JSON"))?;
        let mut value = self.blob_meta_value(&blob, false)?;
        value["capacity"] = self.snapshot_capacity()?;
        value["state"] = state;
        Ok(value)
    }
}
