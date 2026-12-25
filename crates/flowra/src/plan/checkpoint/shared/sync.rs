//! F09 for a single, immutable source batch with one idempotent output.
//! Preparing has no external side effects. Persist the reports and decision
//! in the same conditional transaction as management.sync. Only that durable
//! pair authorizes dispatch. A lost response is resolved by reloading both.
use super::*;
use crate::plan::barrier::BarrierAligner;

pub(crate) struct SyncBatch {
    pub run_id: String,
    pub task_id: String,
    pub plan_digest: String,
    pub generation: u64,
    pub checkpoint_id: u64,
    pub position: Value,
    pub output: Value,
}

pub(crate) struct SyncCommit {
    pub mutation: RecordMutation,
    pub digest: String,
}

fn mismatch() -> EngineError {
    error(
        "sync_checkpoint_mismatch",
        "sync and shared decision disagree",
    )
}

impl SyncBatch {
    fn new_state(&self, now: u64) -> Result<RunState, EngineError> {
        if self.checkpoint_id != 1
            || self.generation == 0
            || !valid_id(&self.run_id)
            || !valid_id(&self.task_id)
            || !is_digest(&self.plan_digest)
        {
            return Err(mismatch());
        }
        Ok(RunState {
            sync_managed: true,
            run: RunRow {
                run_id: self.run_id.clone(),
                task_id: self.task_id.clone(),
                plan_id: self.run_id.clone(),
                plan_digest: self.plan_digest.clone(),
                state_identity: self.plan_digest.clone(),
                state_encoding: STATE_ENCODING.into(),
                sharding: ShardingSpec::default_spec(),
                participants: vec![
                    Participant {
                        id: "sink".into(),
                        kind: ParticipantKind::Sink,
                    },
                    Participant {
                        id: "source".into(),
                        kind: ParticipantKind::Source,
                    },
                ],
                current_generation: self.generation,
                last_committed_checkpoint: None,
                created_at_ms: now,
                updated_at_ms: now,
            },
            ..RunState::default()
        })
    }

    fn load(&self, backend: &SharedCheckpoint) -> Result<Option<(RunState, i64)>, EngineError> {
        let Some((state, rev)) = backend.load_state(&self.run_id)? else {
            return Ok(None);
        };
        self.validate_run(&state)?;
        Ok(Some((state, rev)))
    }

    fn validate_run(&self, state: &RunState) -> Result<(), EngineError> {
        ensure_generation(&state.run, self.generation)?;
        if !state.sync_managed
            || state.run.plan_digest != self.plan_digest
            || state.run.task_id != self.task_id
            || state.run.run_id != self.run_id
        {
            return Err(mismatch());
        }
        Ok(())
    }

    fn mutation(&self, state: &RunState, rev: Option<i64>) -> Result<SyncCommit, EngineError> {
        let digest = state
            .checkpoints
            .get(&self.checkpoint_id)
            .and_then(|row| row.manifest_digest.clone())
            .ok_or_else(mismatch)?;
        Ok(SyncCommit {
            digest,
            mutation: RecordMutation::Write(RecordWrite {
                scope: RUN_SCOPE.into(),
                key: self.run_id.clone(),
                expected: rev.map_or(ExpectedRevision::Missing, |r| {
                    ExpectedRevision::Revision(r as u64)
                }),
                sort_key: 0,
                value: serde_json::to_value(state)
                    .map_err(|_| storage_error("cannot encode sync checkpoint"))?,
            }),
        })
    }

    fn prepare(
        &self,
        state: &mut RunState,
        now: u64,
        retain: u64,
    ) -> Result<CheckpointRow, EngineError> {
        let id = self.checkpoint_id;
        let generation = self.generation;
        if state
            .run
            .last_committed_checkpoint
            .unwrap_or(0)
            .checked_add(1)
            != Some(id)
            || state.handles.values().any(|h| h.state != "committed")
        {
            return Err(mismatch());
        }
        if !self.output.is_object() || !self.position.is_object() {
            return Err(mismatch());
        }
        bounded_json(
            &self.output,
            MAX_OUTPUT_HANDLE_BYTES,
            "invalid_output_handle",
            "outputHandle",
        )?;
        let mut barrier = BarrierAligner::new(generation, ["source"])?;
        barrier.arrive("source", id)?;
        barrier.release()?;

        // Only evict terminal, acknowledged history. Never prune the last
        // restore point before its successor is committed in the same CAS.
        let floor = id.saturating_sub(retain);
        state.checkpoints.retain(|n, _| *n > floor);
        state.handles.retain(|_, h| h.checkpoint_id > floor);
        state.reports.retain(|key, _| {
            key.split_once(':')
                .and_then(|(n, _)| n.parse::<u64>().ok())
                .is_some_and(|n| n > floor)
        });
        let checkpoint = CheckpointRow {
            run_id: self.run_id.clone(),
            checkpoint_id: id,
            generation,
            state: "preparing".into(),
            created_at_ms: now,
            ..CheckpointRow::default()
        };
        state.checkpoints.insert(id, checkpoint.clone());
        for (name, payload) in [
            ("source", json!({"position": self.position})),
            ("sink", json!({"outputHandle": self.output})),
        ] {
            state.reports.insert(
                format!("{id}:{name}"),
                ReportRow {
                    participant_id: name.into(),
                    generation,
                    kind: name.into(),
                    payload: payload.to_string(),
                    created_at_ms: now,
                },
            );
        }
        let handle_id = handle_id_for(&self.run_id, id, "sink");
        state.handles.insert(
            handle_id.clone(),
            HandleRow {
                handle_id,
                checkpoint_id: id,
                generation,
                participant_id: "sink".into(),
                descriptor: self.output.to_string(),
                state: "prepared".into(),
                updated_at_ms: now,
            },
        );
        Ok(checkpoint)
    }
}

impl CheckpointCoordinator {
    fn sync_backend(&self) -> Result<&SharedCheckpoint, EngineError> {
        self.shared.as_ref().ok_or_else(|| {
            error(
                "shared_storage_required",
                "native sync requires shared storage",
            )
        })
    }

    pub(crate) fn decide_sync(
        &self,
        batch: &SyncBatch,
        now: u64,
    ) -> Result<SyncCommit, EngineError> {
        let backend = self.sync_backend()?;
        let (mut state, rev) = match batch.load(backend)? {
            Some((state, rev)) => (state, Some(rev)),
            None => (batch.new_state(now)?, None),
        };
        if let Some(previous) = state.run.last_committed_checkpoint {
            let (manifest, _) =
                SharedCheckpoint::checkpoint_manifest_from_state(&state, &batch.run_id, previous)?;
            let previous_batch = manifest
                .output_handles
                .first()
                .ok_or_else(mismatch)?
                .descriptor["batch"]
                .as_str()
                .ok_or_else(mismatch)?;
            if batch.output["parent"] != previous_batch {
                return Err(mismatch());
            }
        } else if !batch.output["parent"].is_null() {
            return Err(mismatch());
        }
        let checkpoint = batch.prepare(&mut state, now, backend.backend.sync_checkpoint_history)?;
        backend.commit_prepared(&mut state, &checkpoint, now)?;
        batch.mutation(&state, rev)
    }

    /// Both dispatch and acknowledgement revalidate the entire committed
    /// descriptor. A stale job cannot acknowledge the next batch.
    pub(crate) fn pending_sync(
        &self,
        batch: &SyncBatch,
        digest: &str,
        ack_at: Option<u64>,
    ) -> Result<Option<SyncCommit>, EngineError> {
        let backend = self.sync_backend()?;
        let (state, rev) = batch.load(backend)?.ok_or_else(mismatch)?;
        batch.check_pending(state, rev, digest, ack_at)
    }
}

impl SyncBatch {
    /// The Worker uses the same validation without a local coordinator or an ACK.
    pub(crate) async fn verify_output(
        &self,
        shared: &SharedBackend,
        digest: &str,
    ) -> Result<(), EngineError> {
        let record = shared
            .read_record(RUN_SCOPE, &self.run_id)
            .await
            .map_err(|_| storage_error("cannot read checkpoint runs"))?
            .ok_or_else(mismatch)?;
        let (state, rev) = SharedCheckpoint::decode_state(&record)?;
        self.validate_run(&state)?;
        self.check_pending(state, rev, digest, None).map(|_| ())
    }

    fn check_pending(
        &self,
        mut state: RunState,
        rev: i64,
        digest: &str,
        ack_at: Option<u64>,
    ) -> Result<Option<SyncCommit>, EngineError> {
        let batch = self;
        let id = batch.checkpoint_id;
        let row = state.checkpoints.get(&id).ok_or_else(mismatch)?;
        let (manifest, stored_digest) =
            SharedCheckpoint::checkpoint_manifest_from_state(&state, &batch.run_id, id)?;
        let handle_id = handle_id_for(&batch.run_id, id, "sink");
        let handle = state.handles.get_mut(&handle_id).ok_or_else(mismatch)?;
        if state.run.last_committed_checkpoint != Some(id)
            || row.decision.as_deref() != Some("commit")
            || row.state != "committed"
            || row.generation != batch.generation
            || manifest.generation != batch.generation
            || stored_digest != digest
            || manifest.plan_digest != batch.plan_digest
            || manifest.positions.len() != 1
            || manifest.positions[0].position != batch.position
            || manifest.output_handles.len() != 1
            || manifest.output_handles[0].handle_id != handle_id
            || manifest.output_handles[0].descriptor != batch.output
            || handle.generation != batch.generation
            || handle.checkpoint_id != id
            || handle.state != "commit_pending"
            || serde_json::from_str::<Value>(&handle.descriptor)
                .ok()
                .as_ref()
                != Some(&batch.output)
        {
            return Err(mismatch());
        }
        let Some(now) = ack_at else { return Ok(None) };
        handle.state = "committed".into();
        handle.updated_at_ms = now;
        state.run.updated_at_ms = now;
        batch.mutation(&state, Some(rev)).map(Some)
    }
}
