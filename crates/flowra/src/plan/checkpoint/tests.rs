use super::*;
use crate::plan::key::ShardingSpec;
use serde_json::json;
use tempfile::TempDir;

struct Fixture {
    _tmp: TempDir,
    coordinator: CheckpointCoordinator,
}

impl Fixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let coordinator = CheckpointCoordinator::open(tmp.path().join("checkpoints")).unwrap();
        Self {
            _tmp: tmp,
            coordinator,
        }
    }

    fn reopen(&mut self) {
        let root = self.coordinator.root().to_path_buf();
        let fresh = CheckpointCoordinator::open(root).unwrap();
        self.coordinator = fresh;
    }
}

fn participants() -> Vec<Participant> {
    vec![
        Participant {
            id: "src".into(),
            kind: ParticipantKind::Source,
        },
        Participant {
            id: "agg".into(),
            kind: ParticipantKind::Operator,
        },
        Participant {
            id: "out".into(),
            kind: ParticipantKind::Sink,
        },
    ]
}

fn open_spec(run_id: &str) -> OpenRun {
    OpenRun {
        run_id: run_id.into(),
        task_id: "orders".into(),
        plan_id: "orders@1".into(),
        plan_digest: "a".repeat(64),
        state_identity: "b".repeat(64),
        state_encoding: STATE_ENCODING.into(),
        sharding: ShardingSpec::default_spec(),
        participants: participants(),
    }
}

fn state_snapshot(sum: i64, watermark: Option<i64>) -> Value {
    let mut store = StateStore::new();
    store
        .keyed_put("orders/agg", &json!(["east"]), "sum", json!(sum))
        .unwrap();
    if let Some(watermark) = watermark {
        store.advance_watermark(watermark).unwrap();
    }
    store.snapshot()
}

fn open_run(coordinator: &mut CheckpointCoordinator, run_id: &str) {
    let (_, created) = coordinator.open_run(open_spec(run_id), 1).unwrap();
    assert!(created);
}

fn upload(
    coordinator: &mut CheckpointCoordinator,
    run_id: &str,
    generation: u64,
    cp: u64,
    participant: &str,
    state: Value,
) -> String {
    let (value, _) = coordinator
        .upload_snapshot(
            SnapshotUpload {
                run_id: run_id.into(),
                generation,
                checkpoint_id: cp,
                participant_id: participant.into(),
                state,
            },
            10,
        )
        .unwrap();
    value["digest"].as_str().unwrap().to_owned()
}

fn prepare_all(
    coordinator: &mut CheckpointCoordinator,
    run_id: &str,
    generation: u64,
    cp: u64,
    sum: i64,
    position: &Value,
    handle: &Value,
) -> String {
    let digest = upload(
        coordinator,
        run_id,
        generation,
        cp,
        "agg",
        state_snapshot(sum, Some(sum)),
    );
    coordinator
        .prepare_source(run_id, generation, cp, "src", position.clone(), 20)
        .unwrap();
    coordinator
        .prepare_operator(run_id, generation, cp, "agg", &digest, 20)
        .unwrap();
    coordinator
        .prepare_sink(run_id, generation, cp, "out", handle.clone(), 20)
        .unwrap();
    digest
}

fn error_code<T>(result: Result<T, EngineError>) -> &'static str {
    result.err().expect("expected an error").code
}

#[test]
fn shared_snapshot_quota_rejects_before_upload_and_resumes_same_checkpoint() {
    let mut backend = crate::storage::test_support::memory_backend();
    let dir = tempfile::tempdir().unwrap();
    std::sync::Arc::get_mut(&mut backend)
        .unwrap()
        .lifecycle
        .max_bytes = 1;
    let mut c =
        CheckpointCoordinator::open_shared(backend.clone(), dir.path().join("cache")).unwrap();
    open_run(&mut c, "quota");
    c.start_checkpoint("quota", 1, 1).unwrap();
    let request = || SnapshotUpload {
        run_id: "quota".into(),
        generation: 1,
        checkpoint_id: 1,
        participant_id: "agg".into(),
        state: state_snapshot(1, Some(1)),
    };
    assert_eq!(
        error_code(c.upload_snapshot(request(), 2)),
        "snapshot_quota_exceeded"
    );
    assert!(
        backend
            .get_record("checkpoint.capacity", "total")
            .unwrap()
            .is_none()
    );
    drop(c);
    std::sync::Arc::get_mut(&mut backend)
        .unwrap()
        .lifecycle
        .max_bytes = 65536;
    let mut c =
        CheckpointCoordinator::open_shared(backend.clone(), dir.path().join("cache")).unwrap();
    c.upload_snapshot(request(), 3).unwrap();
    c.upload_snapshot(request(), 4).unwrap();
    assert_eq!(
        backend
            .get_record("checkpoint.capacity", "total")
            .unwrap()
            .unwrap()
            .value["items"],
        1
    );
}

#[test]
fn shared_compaction_preserves_cross_run_references_and_last_restore_point() {
    let backend = crate::storage::test_support::memory_backend();
    let dir = tempfile::tempdir().unwrap();
    let mut c =
        CheckpointCoordinator::open_shared(backend.clone(), dir.path().join("cache")).unwrap();
    for run in ["alpha", "beta"] {
        open_run(&mut c, run);
    }
    let mut common = String::new();
    for run in ["alpha", "beta"] {
        for n in 1..=10 {
            c.start_checkpoint(run, 1, 10 * n).unwrap();
            let d = prepare_all(
                &mut c,
                run,
                1,
                n,
                n as i64,
                &json!({"pos":n}),
                &json!({"tx":n}),
            );
            if n == 1 {
                if run == "alpha" {
                    common = d;
                } else {
                    assert_eq!(common, d);
                }
            }
            c.resolve_checkpoint(run, 1, n, 30 * n).unwrap();
            if n == 9 {
                assert_eq!(
                    error_code(c.start_checkpoint(run, 1, 1000)),
                    "outputs_pending"
                );
            }
            c.ack_output(run, 1, &format!("{run}:{n}:out"), "committed", 30 * n + 1)
                .unwrap();
            if n == 1 && run == "alpha" {
                // Pin the original digest in an independent run before pruning.
                open_run(&mut c, "pin");
                c.start_checkpoint("pin", 1, 11).unwrap();
                upload(&mut c, "pin", 1, 1, "agg", state_snapshot(1, Some(1)));
            }
        }
        assert_eq!(
            error_code(c.checkpoint_detail(run, 1)),
            "checkpoint_not_found"
        );
        assert_eq!(c.snapshot_detail(&common).unwrap()["referenceCount"], 1);
        assert_eq!(c.recover(run, 400).unwrap()["restore"]["checkpointId"], 10);
    }
    assert!(
        backend
            .list_records(
                "checkpoint.retired",
                "",
                flowra_store::RecordOrder::OrdinalAscending,
                10,
                0
            )
            .unwrap()
            .len()
            >= 2
    );
}

#[test]
fn shared_checkpoint_switches_coordinators_clears_cache_and_fences_old_generation() {
    let backend = crate::storage::test_support::memory_backend();
    let cache = tempfile::tempdir().unwrap();
    let mut first =
        CheckpointCoordinator::open_shared(backend.clone(), cache.path().join("coord-one"))
            .unwrap();
    open_run(&mut first, "orders-run");
    let mut second =
        CheckpointCoordinator::open_shared(backend.clone(), cache.path().join("coord-two"))
            .unwrap();
    assert_eq!(
        second.run_detail("orders-run").unwrap()["currentGeneration"],
        1
    );
    second.start_checkpoint("orders-run", 1, 10).unwrap();
    let digest = prepare_all(
        &mut first,
        "orders-run",
        1,
        1,
        42,
        &json!({"binlog": "file.000001", "pos": 120}),
        &json!({"transaction": "tx-1"}),
    );
    let (decision, created) = second.resolve_checkpoint("orders-run", 1, 1, 30).unwrap();
    assert!(created);
    assert_eq!(decision["state"], "committed");
    assert_eq!(decision["decision"], "commit");
    let ack = first
        .ack_output("orders-run", 1, "orders-run:1:out", "committed", 31)
        .unwrap();
    assert_eq!(ack["state"], "committed");
    assert_eq!(ack["alreadyAcknowledged"], false);

    second.start_checkpoint("orders-run", 1, 40).unwrap();
    upload(
        &mut first,
        "orders-run",
        1,
        2,
        "agg",
        state_snapshot(99, Some(99)),
    );
    let recovery = second.recover("orders-run", 50).unwrap();
    assert_eq!(recovery["action"], "rollback");
    assert_eq!(recovery["abortedCheckpointId"], 2);
    assert_eq!(recovery["generation"], 2);
    assert_eq!(recovery["restore"]["checkpointId"], 1);
    assert_eq!(recovery["restore"]["positions"][0]["position"]["pos"], 120);
    assert_eq!(
        error_code(first.prepare_source("orders-run", 1, 2, "src", json!({"pos": 1}), 51)),
        "stale_generation"
    );

    // Each coordinator's local cache is disposable. A fresh coordinator
    // reading only shared records and objects still sees the committed
    // decision, manifest and verified snapshot.
    drop(first);
    drop(second);
    fs::remove_dir_all(cache.path()).unwrap();
    fs::create_dir_all(cache.path()).unwrap();
    let fresh =
        CheckpointCoordinator::open_shared(backend, cache.path().join("coord-three")).unwrap();
    let detail = fresh.checkpoint_detail("orders-run", 1).unwrap();
    assert_eq!(detail["state"], "committed");
    assert_eq!(detail["manifestDigest"].as_str().unwrap().len(), 64);
    let snapshot = fresh.snapshot_detail(&digest).unwrap();
    assert_eq!(snapshot["digest"], digest);
    assert!(snapshot["state"].is_object());
    let run = fresh.run_detail("orders-run").unwrap();
    assert_eq!(run["currentGeneration"], 2);
    assert_eq!(run["lastCommittedCheckpoint"], 1);
}

#[test]
fn run_lifecycle_persists_positions_snapshots_handles_and_deterministic_decision() {
    let mut fx = Fixture::new();
    open_run(&mut fx.coordinator, "orders-run");
    let (run, created) = fx.coordinator.open_run(open_spec("orders-run"), 5).unwrap();
    assert!(!created);
    assert_eq!(run["runId"], "orders-run");
    assert_eq!(run["planId"], "orders@1");
    assert_eq!(run["planDigest"], "a".repeat(64));
    assert_eq!(run["stateIdentity"], "b".repeat(64));
    assert_eq!(run["currentGeneration"], 1);
    assert_eq!(run["state"], "Ready");
    assert_eq!(run["participants"].as_array().unwrap().len(), 3);
    // A different pinned plan or participant set conflicts.
    let mut other = open_spec("orders-run");
    other.plan_digest = "c".repeat(64);
    assert_eq!(
        error_code(fx.coordinator.open_run(other, 6).map(|_| ())),
        "run_conflict"
    );
    let mut other = open_spec("orders-run");
    other.participants.pop();
    assert_eq!(
        error_code(fx.coordinator.open_run(other, 6).map(|_| ())),
        "run_conflict"
    );

    let started = fx
        .coordinator
        .start_checkpoint("orders-run", 1, 10)
        .unwrap();
    assert_eq!(started["checkpointId"], 1);
    assert_eq!(started["state"], "preparing");
    assert_eq!(started["totalParticipants"], 3);
    assert_eq!(started["preparedParticipants"], 0);
    assert_eq!(
        error_code(
            fx.coordinator
                .start_checkpoint("orders-run", 1, 11)
                .map(|_| ())
        ),
        "checkpoint_in_progress"
    );
    // Resolving before every participant prepared records no decision.
    assert_eq!(
        error_code(
            fx.coordinator
                .resolve_checkpoint("orders-run", 1, 1, 12)
                .map(|_| ())
        ),
        "checkpoint_incomplete"
    );
    assert_eq!(
        fx.coordinator.checkpoint_detail("orders-run", 1).unwrap()["manifest"],
        Value::Null
    );

    let state = state_snapshot(100, Some(100));
    let digest = upload(
        &mut fx.coordinator,
        "orders-run",
        1,
        1,
        "agg",
        state.clone(),
    );
    let on_disk = fs::read(
        fx.coordinator
            .snapshot_directory()
            .join(format!("{digest}.json")),
    )
    .unwrap();
    assert_eq!(sha256_hex(&on_disk), digest);
    assert_eq!(
        fx.coordinator.snapshot_detail(&digest).unwrap()["state"],
        state
    );
    let checkpoint = &fx.coordinator.checkpoint_detail("orders-run", 1).unwrap();
    assert_eq!(checkpoint["preparedParticipants"], 0);
    assert_eq!(checkpoint["reports"].as_array().unwrap().len(), 0);
    assert_eq!(checkpoint["participants"][1]["status"], "pending");

    let prepared = fx
        .coordinator
        .prepare_source(
            "orders-run",
            1,
            1,
            "src",
            json!({"binlog": "mysql-bin.000003", "pos": 512}),
            13,
        )
        .unwrap();
    assert_eq!(prepared["preparedParticipants"], 1);
    assert_eq!(prepared["alreadyPrepared"], false);
    let again = fx
        .coordinator
        .prepare_source(
            "orders-run",
            1,
            1,
            "src",
            json!({"binlog": "mysql-bin.000003", "pos": 512}),
            14,
        )
        .unwrap();
    assert_eq!(again["alreadyPrepared"], true);
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_source(
                    "orders-run",
                    1,
                    1,
                    "src",
                    json!({"binlog": "mysql-bin.000003", "pos": 513}),
                    15
                )
                .map(|_| ())
        ),
        "prepare_conflict"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_operator("orders-run", 1, 1, "agg", &"f".repeat(64), 15)
                .map(|_| ())
        ),
        "snapshot_not_uploaded"
    );
    fx.coordinator
        .prepare_operator("orders-run", 1, 1, "agg", &digest, 15)
        .unwrap();
    let pending_handle = json!({"target": "qm-events", "transaction": "tx-0001"});
    let prepared = fx
        .coordinator
        .prepare_sink("orders-run", 1, 1, "out", pending_handle.clone(), 16)
        .unwrap();
    assert_eq!(prepared["state"], "prepared");
    assert_eq!(prepared["preparedParticipants"], 3);
    assert_eq!(prepared["pendingParticipants"], json!([]));
    let handle_id = prepared["outputHandles"][0]["handleId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(handle_id, "orders-run:1:out");
    assert_eq!(prepared["outputHandles"][0]["state"], "prepared");
    assert_eq!(prepared["outputHandles"][0]["descriptor"], pending_handle);
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, &handle_id, "committed", 17)
                .map(|_| ())
        ),
        "handle_not_committable"
    );
    let run = fx.coordinator.run_detail("orders-run").unwrap();
    assert_eq!(run["state"], "Prepared");
    assert_eq!(run["activeCheckpoint"], 1);

    let (resolved, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 1, 1, 20)
        .unwrap();
    assert!(created);
    assert_eq!(resolved["state"], "committed");
    assert_eq!(resolved["decision"], "commit");
    assert_eq!(resolved["created"], true);
    let manifest_digest = resolved["manifestDigest"].as_str().unwrap().to_owned();
    assert!(is_digest(&manifest_digest));
    assert_eq!(resolved["manifest"]["format"], CHECKPOINT_FORMAT);
    assert_eq!(resolved["manifest"]["runId"], "orders-run");
    assert_eq!(resolved["manifest"]["positions"][0]["participantId"], "src");
    assert_eq!(
        resolved["manifest"]["positions"][0]["position"],
        json!({"binlog": "mysql-bin.000003", "pos": 512})
    );
    assert_eq!(resolved["manifest"]["snapshots"][0]["digest"], digest);
    assert_eq!(
        resolved["manifest"]["outputHandles"][0]["handleId"],
        handle_id
    );
    assert_eq!(resolved["outputHandles"][0]["state"], "commit_pending");
    let (again, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 1, 1, 21)
        .unwrap();
    assert!(!created);
    assert_eq!(again["created"], false);
    assert_eq!(again["manifestDigest"], manifest_digest);
    assert_eq!(
        error_code(
            fx.coordinator
                .start_checkpoint("orders-run", 1, 22)
                .map(|_| ())
        ),
        "outputs_pending"
    );
    let run = fx.coordinator.run_detail("orders-run").unwrap();
    assert_eq!(run["state"], "Committing");
    assert_eq!(run["lastCommittedCheckpoint"], 1);
    assert_eq!(run["pendingOutputHandles"], 1);

    let acknowledged = fx
        .coordinator
        .ack_output("orders-run", 1, &handle_id, "committed", 23)
        .unwrap();
    assert_eq!(acknowledged["state"], "committed");
    assert_eq!(acknowledged["alreadyAcknowledged"], false);
    assert_eq!(acknowledged["acknowledgedByGeneration"], 1);
    let repeated = fx
        .coordinator
        .ack_output("orders-run", 1, &handle_id, "committed", 24)
        .unwrap();
    assert_eq!(repeated["alreadyAcknowledged"], true);
    assert_eq!(repeated["state"], "committed");
    let run = fx.coordinator.run_detail("orders-run").unwrap();
    assert_eq!(run["state"], "Ready");
    assert_eq!(run["lastCommittedCheckpoint"], 1);
    assert_eq!(run["pendingOutputHandles"], 0);

    // A second checkpoint reuses the content-addressed shared blob when the
    // operator state is unchanged; the blob is stored once with two references.
    let next = fx
        .coordinator
        .start_checkpoint("orders-run", 1, 30)
        .unwrap();
    assert_eq!(next["checkpointId"], 2);
    let (meta, created) = fx
        .coordinator
        .upload_snapshot(
            SnapshotUpload {
                run_id: "orders-run".into(),
                generation: 1,
                checkpoint_id: 2,
                participant_id: "agg".into(),
                state: state.clone(),
            },
            31,
        )
        .unwrap();
    assert!(created);
    assert_eq!(meta["digest"], digest);
    let (snapshots, more) = fx.coordinator.list_snapshots(10, 0).unwrap();
    assert!(!more);
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0]["referenceCount"], 2);

    // Everything survives reopening the shared store.
    fx.reopen();
    let run = fx.coordinator.run_detail("orders-run").unwrap();
    assert_eq!(run["lastCommittedCheckpoint"], 1);
    assert_eq!(run["currentGeneration"], 1);
    let checkpoints = fx
        .coordinator
        .list_checkpoints(Some("orders-run"), None, 10, 0)
        .unwrap()
        .0;
    assert_eq!(checkpoints.len(), 2);
    assert_eq!(checkpoints[0]["checkpointId"], 2);
    assert_eq!(checkpoints[0]["state"], "preparing");
    assert_eq!(checkpoints[1]["state"], "committed");
    assert_eq!(checkpoints[1]["manifestDigest"], manifest_digest);
    let detail = fx.coordinator.checkpoint_detail("orders-run", 1).unwrap();
    let reports = detail["reports"].as_array().unwrap();
    let source = reports
        .iter()
        .find(|report| report["kind"] == "source")
        .unwrap();
    assert_eq!(
        source["position"],
        json!({"binlog": "mysql-bin.000003", "pos": 512})
    );
    let operator = reports
        .iter()
        .find(|report| report["kind"] == "operator")
        .unwrap();
    assert_eq!(operator["snapshotDigest"], digest);
    assert_eq!(detail["outputHandles"][0]["state"], "committed");
}

#[test]
fn stale_generation_cannot_write_and_rollback_restores_last_committed_checkpoint() {
    let mut fx = Fixture::new();
    open_run(&mut fx.coordinator, "orders-run");
    // Checkpoint 1 commits and its output is acknowledged.
    fx.coordinator
        .start_checkpoint("orders-run", 1, 10)
        .unwrap();
    let digest1 = prepare_all(
        &mut fx.coordinator,
        "orders-run",
        1,
        1,
        100,
        &json!({"pos": 100}),
        &json!({"tx": "tx-1"}),
    );
    fx.coordinator
        .resolve_checkpoint("orders-run", 1, 1, 11)
        .unwrap();
    fx.coordinator
        .ack_output("orders-run", 1, "orders-run:1:out", "committed", 12)
        .unwrap();

    // Checkpoint 2 is started and its snapshot is uploaded, but the process is
    // interrupted (leader killed) during the snapshot/prepare phase.
    fx.coordinator
        .start_checkpoint("orders-run", 1, 20)
        .unwrap();
    let digest2 = upload(
        &mut fx.coordinator,
        "orders-run",
        1,
        2,
        "agg",
        state_snapshot(900, Some(900)),
    );
    assert_ne!(digest1, digest2);
    let detail = fx.coordinator.checkpoint_detail("orders-run", 2).unwrap();
    assert_eq!(detail["state"], "preparing");
    assert_eq!(detail["preparedParticipants"], 0);

    // Reopen the store as a restarted Coordinator would.
    fx.reopen();
    // Simulate an interrupted snapshot upload left on shared storage.
    let temp_file = fx
        .coordinator
        .snapshot_directory()
        .join(".tmp-crash-upload");
    fs::write(&temp_file, b"{\"partial\":").unwrap();
    // Leftover temporary upload is invisible to reads before recovery too.
    let (snapshots, _) = fx.coordinator.list_snapshots(10, 0).unwrap();
    assert_eq!(snapshots.len(), 2);
    assert!(
        !snapshots
            .iter()
            .any(|item| item["digest"] == digest2 && item["referenceCount"] == 0)
    );

    let recovery = fx.coordinator.recover("orders-run", 30).unwrap();
    assert_eq!(recovery["previousGeneration"], 1);
    assert_eq!(recovery["generation"], 2);
    assert_eq!(recovery["action"], "rollback");
    assert_eq!(recovery["abortedCheckpointId"], 2);
    assert_eq!(recovery["pendingOutputs"], json!([]));
    assert_eq!(recovery["restore"]["checkpointId"], 1);
    assert_eq!(
        recovery["restore"]["manifestDigest"],
        sha256_manifest_digest(&fx.coordinator, "orders-run", 1)
    );
    assert_eq!(
        recovery["restore"]["positions"],
        json!([{"participantId": "src", "position": {"pos": 100}}])
    );
    assert_eq!(recovery["restore"]["snapshots"][0]["digest"], digest1);
    assert_eq!(
        recovery["restore"]["outputHandles"][0]["state"],
        "committed"
    );
    assert_eq!(recovery["orphanTempFilesRemoved"], 1);
    assert!(!temp_file.exists());
    assert_eq!(
        fx.coordinator.snapshot_detail(&digest1).unwrap()["state"],
        state_snapshot(100, Some(100))
    );
    let aborted = fx.coordinator.checkpoint_detail("orders-run", 2).unwrap();
    assert_eq!(aborted["state"], "aborted");
    assert_eq!(aborted["decision"], "abort");
    assert_eq!(aborted["manifest"], Value::Null);
    let run = fx.coordinator.run_detail("orders-run").unwrap();
    assert_eq!(run["currentGeneration"], 2);
    assert_eq!(run["lastCommittedCheckpoint"], 1);
    assert_eq!(run["state"], "Ready");

    // Every write path fenced the old generation.
    assert_eq!(
        error_code(
            fx.coordinator
                .start_checkpoint("orders-run", 1, 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: "orders-run".into(),
                        generation: 1,
                        checkpoint_id: 2,
                        participant_id: "agg".into(),
                        state: state_snapshot(1, None),
                    },
                    31,
                )
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_source("orders-run", 1, 2, "src", json!({"pos": 101}), 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .resolve_checkpoint("orders-run", 1, 2, 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "orders-run:1:out", "committed", 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "orders-run:2:out", "committed", 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    // A future generation is not accepted either.
    assert_eq!(
        error_code(
            fx.coordinator
                .start_checkpoint("orders-run", 3, 31)
                .map(|_| ())
        ),
        "generation_mismatch"
    );
    // The stale upload did not create a visible snapshot row.
    let before = fx.coordinator.list_snapshots(10, 0).unwrap().0.len();
    assert_eq!(before, 2);
    assert_eq!(
        fx.coordinator.checkpoint_detail("orders-run", 2).unwrap()["state"],
        "aborted"
    );

    // The new generation can start checkpoint 3 from the restored checkpoint.
    let started = fx
        .coordinator
        .start_checkpoint("orders-run", 2, 40)
        .unwrap();
    assert_eq!(started["checkpointId"], 3);
    assert_eq!(started["generation"], 2);
    let digest3 = prepare_all(
        &mut fx.coordinator,
        "orders-run",
        2,
        3,
        150,
        &json!({"pos": 150}),
        &json!({"tx": "tx-3"}),
    );
    let (resolved, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 2, 3, 41)
        .unwrap();
    assert!(created);
    assert_eq!(resolved["state"], "committed");
    assert_eq!(resolved["manifest"]["generation"], 2);
    assert_eq!(resolved["manifest"]["snapshots"][0]["digest"], digest3);
}

fn sha256_manifest_digest(coordinator: &CheckpointCoordinator, run_id: &str, cp: u64) -> String {
    coordinator.checkpoint_detail(run_id, cp).unwrap()["manifestDigest"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn prepared_but_undecided_checkpoint_rolls_back_after_process_termination() {
    let mut fx = Fixture::new();
    open_run(&mut fx.coordinator, "orders-run");
    // Checkpoint 1 commits.
    fx.coordinator
        .start_checkpoint("orders-run", 1, 10)
        .unwrap();
    prepare_all(
        &mut fx.coordinator,
        "orders-run",
        1,
        1,
        100,
        &json!({"pos": 100}),
        &json!({"tx": "tx-1"}),
    );
    fx.coordinator
        .resolve_checkpoint("orders-run", 1, 1, 11)
        .unwrap();
    fx.coordinator
        .ack_output("orders-run", 1, "orders-run:1:out", "committed", 12)
        .unwrap();

    // Checkpoint 2: every participant prepared, but the process dies before
    // the durable commit decision is recorded.
    fx.coordinator
        .start_checkpoint("orders-run", 1, 20)
        .unwrap();
    let digest2 = prepare_all(
        &mut fx.coordinator,
        "orders-run",
        1,
        2,
        900,
        &json!({"pos": 900}),
        &json!({"tx": "tx-2"}),
    );
    let detail = fx.coordinator.checkpoint_detail("orders-run", 2).unwrap();
    assert_eq!(detail["state"], "prepared");
    assert_eq!(detail["decision"], Value::Null);
    assert_eq!(detail["outputHandles"][0]["state"], "prepared");
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "orders-run:2:out", "committed", 21)
                .map(|_| ())
        ),
        "handle_not_committable"
    );
    fx.reopen();
    let recovery = fx.coordinator.recover("orders-run", 30).unwrap();
    assert_eq!(recovery["action"], "rollback");
    assert_eq!(recovery["generation"], 2);
    assert_eq!(recovery["abortedCheckpointId"], 2);
    assert_eq!(
        recovery["abortedHandles"][0]["handleId"],
        "orders-run:2:out"
    );
    assert_eq!(recovery["abortedHandles"][0]["state"], "aborted");
    assert_eq!(recovery["pendingOutputs"], json!([]));
    assert_eq!(recovery["restore"]["checkpointId"], 1);
    assert_eq!(
        recovery["restore"]["positions"],
        json!([{"participantId": "src", "position": {"pos": 100}}])
    );
    assert_eq!(
        recovery["restore"]["snapshots"][0]["digest"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    assert_ne!(recovery["restore"]["snapshots"][0]["digest"], digest2);
    let aborted = fx.coordinator.checkpoint_detail("orders-run", 2).unwrap();
    assert_eq!(aborted["state"], "aborted");
    assert_eq!(aborted["outputHandles"][0]["state"], "aborted");
    // The aborted checkpoint cannot be resolved or committed later.
    assert_eq!(
        error_code(
            fx.coordinator
                .resolve_checkpoint("orders-run", 1, 2, 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .resolve_checkpoint("orders-run", 2, 2, 31)
                .map(|_| ())
        ),
        "checkpoint_aborted"
    );
}

#[test]
fn committed_decision_is_never_rolled_back_and_pending_outputs_complete_idempotently() {
    let mut fx = Fixture::new();
    open_run(&mut fx.coordinator, "orders-run");
    fx.coordinator
        .start_checkpoint("orders-run", 1, 10)
        .unwrap();
    let digest1 = prepare_all(
        &mut fx.coordinator,
        "orders-run",
        1,
        1,
        100,
        &json!({"pos": 100}),
        &json!({"tx": "tx-1"}),
    );
    fx.coordinator
        .resolve_checkpoint("orders-run", 1, 1, 11)
        .unwrap();
    fx.coordinator
        .ack_output("orders-run", 1, "orders-run:1:out", "committed", 12)
        .unwrap();

    // Checkpoint 2 has a durable commit decision, then the Coordinator dies
    // before the sink acknowledges the output handle.
    fx.coordinator
        .start_checkpoint("orders-run", 1, 20)
        .unwrap();
    let digest2 = prepare_all(
        &mut fx.coordinator,
        "orders-run",
        1,
        2,
        250,
        &json!({"pos": 250}),
        &json!({"tx": "tx-2"}),
    );
    let (resolved, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 1, 2, 21)
        .unwrap();
    assert!(created);
    let decision_digest = resolved["manifestDigest"].as_str().unwrap().to_owned();
    assert_eq!(resolved["outputHandles"][0]["state"], "commit_pending");
    // Simulate lost resolve response: a retry with the same generation returns
    // the exact same decision and does not allocate another manifest.
    let (retried, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 1, 2, 22)
        .unwrap();
    assert!(!created);
    assert_eq!(retried["manifestDigest"], decision_digest);
    fx.reopen();

    let recovery = fx.coordinator.recover("orders-run", 30).unwrap();
    assert_eq!(recovery["action"], "commit_pending");
    assert_eq!(recovery["previousGeneration"], 1);
    assert_eq!(recovery["generation"], 2);
    assert_eq!(recovery["abortedCheckpointId"], Value::Null);
    assert_eq!(recovery["restore"]["checkpointId"], 2);
    assert_eq!(recovery["restore"]["manifestDigest"], decision_digest);
    assert_eq!(
        recovery["restore"]["positions"],
        json!([{"participantId": "src", "position": {"pos": 250}}])
    );
    assert_eq!(recovery["restore"]["snapshots"][0]["digest"], digest2);
    assert_eq!(recovery["pendingOutputs"].as_array().unwrap().len(), 1);
    assert_eq!(
        recovery["pendingOutputs"][0]["handleId"],
        "orders-run:2:out"
    );
    assert_eq!(recovery["pendingOutputs"][0]["state"], "commit_pending");
    assert_eq!(
        recovery["restore"]["outputHandles"][0]["state"],
        "commit_pending"
    );
    assert_eq!(
        recovery["restore"]["snapshots"][0]["digest"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    assert_ne!(digest1, digest2);
    assert_eq!(
        fx.coordinator.snapshot_detail(&digest2).unwrap()["state"],
        state_snapshot(250, Some(250))
    );

    // The old generation cannot acknowledge the pending handle; a new
    // checkpoint also waits until recovery finishes the pending output.
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "orders-run:2:out", "committed", 31)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .start_checkpoint("orders-run", 2, 31)
                .map(|_| ())
        ),
        "outputs_pending"
    );
    let acked = fx
        .coordinator
        .ack_output("orders-run", 2, "orders-run:2:out", "committed", 32)
        .unwrap();
    assert_eq!(acked["state"], "committed");
    assert_eq!(acked["alreadyAcknowledged"], false);
    assert_eq!(acked["acknowledgedByGeneration"], 2);
    let repeated = fx
        .coordinator
        .ack_output("orders-run", 2, "orders-run:2:out", "committed", 33)
        .unwrap();
    assert_eq!(repeated["alreadyAcknowledged"], true);
    assert_eq!(repeated["state"], "committed");
    let run = fx.coordinator.run_detail("orders-run").unwrap();
    assert_eq!(run["state"], "Ready");
    assert_eq!(run["currentGeneration"], 2);
    assert_eq!(run["lastCommittedCheckpoint"], 2);
    // A second recovery after completion is clean and keeps the same restore.
    let clean = fx.coordinator.recover("orders-run", 40).unwrap();
    assert_eq!(clean["action"], "clean");
    assert_eq!(clean["generation"], 3);
    assert_eq!(clean["restore"]["checkpointId"], 2);
    assert_eq!(clean["pendingOutputs"], json!([]));
    // Generation 2 is now fenced too.
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 2, "orders-run:2:out", "committed", 41)
                .map(|_| ())
        ),
        "stale_generation"
    );
    let next = fx
        .coordinator
        .start_checkpoint("orders-run", 3, 42)
        .unwrap();
    assert_eq!(next["checkpointId"], 3);
}

#[test]
fn interrupted_snapshot_upload_corruption_and_invalid_snapshots_fail_closed() {
    let mut fx = Fixture::new();
    open_run(&mut fx.coordinator, "orders-run");
    fx.coordinator
        .start_checkpoint("orders-run", 1, 10)
        .unwrap();

    // Invalid state documents are rejected before anything is stored.
    let mut wrong_encoding = state_snapshot(1, None);
    wrong_encoding["encoding"] = json!("flowra-state@2");
    assert_eq!(
        error_code(
            fx.coordinator
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: "orders-run".into(),
                        generation: 1,
                        checkpoint_id: 1,
                        participant_id: "agg".into(),
                        state: wrong_encoding,
                    },
                    11,
                )
                .map(|_| ())
        ),
        "unsupported_state_encoding"
    );
    let mut unknown_field = state_snapshot(1, None);
    unknown_field["extra"] = json!(true);
    assert_eq!(
        error_code(
            fx.coordinator
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: "orders-run".into(),
                        generation: 1,
                        checkpoint_id: 1,
                        participant_id: "agg".into(),
                        state: unknown_field,
                    },
                    11,
                )
                .map(|_| ())
        ),
        "invalid_snapshot"
    );
    // Oversized snapshots are rejected and not visible.
    let mut big = StateStore::new();
    let mut index = 0;
    loop {
        let value = json!("x".repeat(60 * 1024));
        let result = big.keyed_put("orders/agg", &json!(["k", index]), "blob", value);
        if result.is_err() {
            break;
        }
        index += 1;
        if index >= 8 {
            break;
        }
    }
    // Six 60 KiB values exceed the 256 KiB snapshot bound while each value is
    // independently within the state value bound.
    assert!(serde_json::to_vec(&big.snapshot()).unwrap().len() > MAX_SNAPSHOT_BYTES);
    assert_eq!(
        error_code(
            fx.coordinator
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: "orders-run".into(),
                        generation: 1,
                        checkpoint_id: 1,
                        participant_id: "agg".into(),
                        state: big.snapshot(),
                    },
                    11,
                )
                .map(|_| ())
        ),
        "snapshot_too_large"
    );
    assert_eq!(fx.coordinator.list_snapshots(10, 0).unwrap().0.len(), 0);

    // Wrong participant kind, unknown participant and unknown checkpoint fail.
    let state = state_snapshot(5, None);
    for (participant_id, code) in [
        ("src", "participant_kind_mismatch"),
        ("nobody", "unknown_participant"),
    ] {
        assert_eq!(
            error_code(
                fx.coordinator
                    .upload_snapshot(
                        SnapshotUpload {
                            run_id: "orders-run".into(),
                            generation: 1,
                            checkpoint_id: 1,
                            participant_id: participant_id.into(),
                            state: state.clone(),
                        },
                        11,
                    )
                    .map(|_| ())
            ),
            code
        );
    }
    assert_eq!(
        error_code(
            fx.coordinator
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: "orders-run".into(),
                        generation: 1,
                        checkpoint_id: 99,
                        participant_id: "agg".into(),
                        state: state.clone(),
                    },
                    11,
                )
                .map(|_| ())
        ),
        "checkpoint_not_found"
    );
    let digest = upload(
        &mut fx.coordinator,
        "orders-run",
        1,
        1,
        "agg",
        state.clone(),
    );
    // Re-uploading identical bytes is idempotent; different bytes conflict.
    let (meta, created) = fx
        .coordinator
        .upload_snapshot(
            SnapshotUpload {
                run_id: "orders-run".into(),
                generation: 1,
                checkpoint_id: 1,
                participant_id: "agg".into(),
                state: state.clone(),
            },
            12,
        )
        .unwrap();
    assert!(!created);
    assert_eq!(meta["digest"], digest);
    assert_eq!(
        error_code(
            fx.coordinator
                .upload_snapshot(
                    SnapshotUpload {
                        run_id: "orders-run".into(),
                        generation: 1,
                        checkpoint_id: 1,
                        participant_id: "agg".into(),
                        state: state_snapshot(6, None),
                    },
                    12,
                )
                .map(|_| ())
        ),
        "snapshot_conflict"
    );

    // A crash during upload can leave a temporary file behind; it is neither
    // listed nor accepted as a snapshot, and recovery removes it.
    let temp_file = fx.coordinator.snapshot_directory().join(".tmp-interrupted");
    fs::write(&temp_file, b"{\"encoding\":\"flowra-state@1\"").unwrap();
    assert_eq!(fx.coordinator.list_snapshots(10, 0).unwrap().0.len(), 1);
    assert_eq!(
        error_code(
            fx.coordinator
                .snapshot_detail(".tmp-interrupted")
                .map(|_| ())
        ),
        "invalid_snapshot_id"
    );

    // Prepare reports then corrupt the shared blob on disk: resolve must fail
    // closed without recording a decision.
    fx.coordinator
        .prepare_source("orders-run", 1, 1, "src", json!({"pos": 1}), 13)
        .unwrap();
    fx.coordinator
        .prepare_operator("orders-run", 1, 1, "agg", &digest, 13)
        .unwrap();
    fx.coordinator
        .prepare_sink("orders-run", 1, 1, "out", json!({"tx": "tx"}), 13)
        .unwrap();
    let blob_path = fx
        .coordinator
        .snapshot_directory()
        .join(format!("{digest}.json"));
    let original = fs::read(&blob_path).unwrap();
    fs::write(&blob_path, b"{}").unwrap();
    assert_eq!(
        error_code(fx.coordinator.snapshot_detail(&digest).map(|_| ())),
        "snapshot_corrupt"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .resolve_checkpoint("orders-run", 1, 1, 14)
                .map(|_| ())
        ),
        "snapshot_corrupt"
    );
    assert_eq!(
        fx.coordinator.checkpoint_detail("orders-run", 1).unwrap()["decision"],
        Value::Null
    );
    fs::write(&blob_path, &original).unwrap();
    // Deleting the blob after prepare also blocks the decision.
    fs::remove_file(&blob_path).unwrap();
    assert_eq!(
        error_code(
            fx.coordinator
                .resolve_checkpoint("orders-run", 1, 1, 15)
                .map(|_| ())
        ),
        "snapshot_missing"
    );
    fs::write(&blob_path, &original).unwrap();
    let (resolved, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 1, 1, 16)
        .unwrap();
    assert!(created);
    assert_eq!(resolved["state"], "committed");
    // Recovery after successful commit should not be blocked by a stray temp.
    let recovery = fx.coordinator.recover("orders-run", 20).unwrap();
    assert_eq!(recovery["orphanTempFilesRemoved"], 1);
    assert!(!temp_file.exists());
}

#[test]
fn inputs_are_strict_bounded_and_participant_kinds_are_enforced() {
    let mut fx = Fixture::new();
    // Invalid declarations do not create runs.
    for (mutate, code) in [
        (
            Box::new(|spec: &mut OpenRun| spec.run_id = "bad id".into())
                as Box<dyn Fn(&mut OpenRun)>,
            "invalid_run_id",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.plan_digest = "xyz".into()),
            "invalid_plan_digest",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.state_identity = "short".into()),
            "invalid_state_identity",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.state_encoding = "flowra-state@9".into()),
            "unsupported_state_encoding",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.participants.clear()),
            "invalid_participants",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.participants.push(spec.participants[0].clone())),
            "invalid_participants",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.participants[0].id = "bad id".into()),
            "invalid_participant",
        ),
        (
            Box::new(|spec: &mut OpenRun| spec.sharding.units = 0),
            "invalid_sharding",
        ),
    ] {
        let mut spec = open_spec("bad-run");
        mutate(&mut spec);
        assert_eq!(
            error_code(fx.coordinator.open_run(spec, 1).map(|_| ())),
            code
        );
    }
    assert!(fx.coordinator.list_runs(10, 0).unwrap().0.is_empty());
    open_run(&mut fx.coordinator, "orders-run");
    assert_eq!(
        error_code(fx.coordinator.start_checkpoint("missing", 1, 1).map(|_| ())),
        "run_not_found"
    );
    assert_eq!(
        error_code(fx.coordinator.start_checkpoint("bad id", 1, 1).map(|_| ())),
        "invalid_run_id"
    );
    fx.coordinator
        .start_checkpoint("orders-run", 1, 10)
        .unwrap();
    let digest = upload(
        &mut fx.coordinator,
        "orders-run",
        1,
        1,
        "agg",
        state_snapshot(1, None),
    );

    // Source prep must be a bounded, non-null JSON position from a source.
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_source("orders-run", 1, 1, "src", Value::Null, 11)
                .map(|_| ())
        ),
        "invalid_position"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_source(
                    "orders-run",
                    1,
                    1,
                    "src",
                    json!("x".repeat(MAX_POSITION_BYTES)),
                    11
                )
                .map(|_| ())
        ),
        "invalid_position"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_source("orders-run", 1, 1, "agg", json!({"pos": 1}), 11)
                .map(|_| ())
        ),
        "participant_kind_mismatch"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_source("orders-run", 1, 1, "nobody", json!({"pos": 1}), 11)
                .map(|_| ())
        ),
        "unknown_participant"
    );
    // Operator report needs an uploaded digest of the right shape.
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_operator("orders-run", 1, 1, "agg", "not-a-digest", 11)
                .map(|_| ())
        ),
        "invalid_snapshot_digest"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_operator("orders-run", 1, 1, "agg", &"f".repeat(64), 11)
                .map(|_| ())
        ),
        "snapshot_not_uploaded"
    );
    fx.coordinator
        .prepare_source("orders-run", 1, 1, "src", json!({"pos": 1}), 11)
        .unwrap();
    fx.coordinator
        .prepare_operator("orders-run", 1, 1, "agg", &digest, 11)
        .unwrap();
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_sink("orders-run", 1, 1, "out", json!("not-an-object"), 11)
                .map(|_| ())
        ),
        "invalid_output_handle"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_sink(
                    "orders-run",
                    1,
                    1,
                    "out",
                    json!({"blob": "x".repeat(MAX_OUTPUT_HANDLE_BYTES)}),
                    11
                )
                .map(|_| ())
        ),
        "invalid_output_handle"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .prepare_sink("orders-run", 1, 1, "src", json!({"tx": "t"}), 11)
                .map(|_| ())
        ),
        "participant_kind_mismatch"
    );
    fx.coordinator
        .prepare_sink("orders-run", 1, 1, "out", json!({"tx": "t"}), 11)
        .unwrap();
    let (resolved, created) = fx
        .coordinator
        .resolve_checkpoint("orders-run", 1, 1, 12)
        .unwrap();
    assert!(created);
    assert_eq!(resolved["state"], "committed");
    // Unknown handle, wrong outcome, and non-committed handles are rejected.
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "missing", "committed", 13)
                .map(|_| ())
        ),
        "handle_not_found"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "orders-run:1:out", "aborted", 13)
                .map(|_| ())
        ),
        "invalid_outcome"
    );
    assert_eq!(
        error_code(
            fx.coordinator
                .ack_output("orders-run", 1, "bad\x01handle", "committed", 13)
                .map(|_| ())
        ),
        "invalid_handle_id"
    );
    // Filters, paging and read errors.
    let (items, more) = fx
        .coordinator
        .list_checkpoints(None, Some("committed"), 10, 0)
        .unwrap();
    assert_eq!(items.len(), 1);
    assert!(!more);
    assert_eq!(
        error_code(fx.coordinator.list_checkpoints(None, Some("bogus"), 10, 0)),
        "invalid_state_filter"
    );
    assert_eq!(
        error_code(fx.coordinator.run_detail("missing")),
        "run_not_found"
    );
    assert_eq!(
        error_code(fx.coordinator.checkpoint_detail("orders-run", 9)),
        "checkpoint_not_found"
    );
    assert_eq!(
        error_code(fx.coordinator.snapshot_detail(&"0".repeat(64))),
        "snapshot_not_found"
    );
    let (runs, more) = fx.coordinator.list_runs(10, 0).unwrap();
    assert_eq!(runs.len(), 1);
    assert!(!more);
    assert_eq!(runs[0]["checkpointCount"], 1);
}

#[test]
fn storage_errors_and_unsupported_store_versions_are_explicit() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("checkpoints");
    drop(CheckpointCoordinator::open(&root).unwrap());
    // Reopening a valid schema works.
    let coordinator = CheckpointCoordinator::open(&root).unwrap();
    drop(coordinator);
    // Bump the store user_version to simulate a future incompatible format.
    let db = Connection::open(root.join(CHECKPOINT_STORE_FILE)).unwrap();
    db.execute_batch("PRAGMA user_version=99;").unwrap();
    drop(db);
    assert_eq!(
        error_code(CheckpointCoordinator::open(&root).map(|_| ())),
        "storage_error"
    );
    // A non-empty unknown database is never overwritten.
    let other = tmp.path().join("other");
    fs::create_dir_all(&other).unwrap();
    let db = Connection::open(other.join(CHECKPOINT_STORE_FILE)).unwrap();
    db.execute_batch("CREATE TABLE surprise(value INTEGER);")
        .unwrap();
    drop(db);
    assert_eq!(
        error_code(CheckpointCoordinator::open(&other).map(|_| ())),
        "storage_error"
    );
}

struct MigrationPlugins;

impl crate::plan::PluginResolver for MigrationPlugins {
    fn resolve(
        &self,
        id: &str,
        version: &str,
    ) -> Result<crate::plan::ResolvedPlugin, crate::plan::PlanError> {
        let digest = match (id, version) {
            ("org.flowra.example.normalize", "0.1.0") => "a".repeat(64),
            ("org.flowra.example.normalize", "0.2.0") => "c".repeat(64),
            ("org.flowra.example.synthetic", "0.1.0") => "b".repeat(64),
            _ => {
                return Err(crate::plan::PlanError::new(
                    "plugin_not_found",
                    "/plugin",
                    "missing test plugin",
                ));
            }
        };
        let kind = if id == "org.flowra.example.synthetic" {
            crate::plugin::PluginKind::Source
        } else {
            crate::plugin::PluginKind::Transform
        };
        let schema = if kind == crate::plugin::PluginKind::Source {
            r#"{"fields":[{"key":"prefix","label":"prefix","component":"text","default":"row"}]}"#
        } else {
            r#"{"fields":[{"key":"column","label":"input","component":"column-select","required":true}]}"#
        };
        Ok(crate::plan::ResolvedPlugin {
            digest,
            kind,
            form: crate::plugin::PluginForm::parse(schema).unwrap(),
        })
    }
}

fn migration_plan(version: &str) -> crate::plan::CompiledPlan {
    let request = json!({
        "taskId": "orders-migrate",
        "name": "savepoint migration",
        "nodes": [
            {
                "id": "src",
                "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"},
                "config": {}
            },
            {
                "id": "norm",
                "plugin": {"id": "org.flowra.example.normalize", "version": version},
                "config": {"column": "name"}
            }
        ],
        "edges": [{"from": "src", "to": "norm"}]
    });
    crate::plan::compile_request(&request, &|_| Ok(None), &MigrationPlugins)
        .unwrap()
        .1
}

#[test]
fn savepoint_migration_only_allows_compatible_plans_and_updates_the_pinned_plan() {
    let from = migration_plan("0.1.0");
    let to = migration_plan("0.2.0");
    assert_ne!(from.digest, to.digest);
    assert_eq!(from.state_identity, to.state_identity);
    // The rewritten version changes the digest, not the state identity.
    assert_eq!(from.nodes.len(), to.nodes.len());
    assert_eq!(from.edges, to.edges);
    assert_eq!(from.outputs, to.outputs);

    let backend = crate::storage::test_support::memory_backend();
    let dir = tempfile::tempdir().unwrap();
    let mut coordinator =
        CheckpointCoordinator::open_shared(backend.clone(), dir.path().join("cache")).unwrap();
    let mut spec = open_spec("migrate");
    spec.task_id.clone_from(&from.task_id);
    spec.plan_id = format!("{}@1", from.task_id);
    spec.plan_digest.clone_from(&from.digest);
    spec.state_identity.clone_from(&from.state_identity);
    coordinator.open_run(spec, 1).unwrap();
    coordinator.start_checkpoint("migrate", 1, 2).unwrap();
    prepare_all(
        &mut coordinator,
        "migrate",
        1,
        1,
        42,
        &json!({"pos": 10}),
        &json!({"tx": "t"}),
    );
    let (resolved, _) = coordinator.resolve_checkpoint("migrate", 1, 1, 3).unwrap();
    let manifest_digest = resolved["manifestDigest"].as_str().unwrap().to_owned();
    let migration = |manifest_digest: &str| Migration {
        from_plan_id: format!("{}@1", from.task_id),
        to_plan_id: format!("{}@2", from.task_id),
        target_digest: to.digest.clone(),
        generation: 1,
        manifest_digest: manifest_digest.to_owned(),
    };
    let pending = migration(&manifest_digest);

    // A committed decision with an unacknowledged output blocks migration.
    assert_eq!(
        error_code(
            coordinator
                .migrate("migrate", &pending, &from, &to, 4)
                .map(|_| ())
        ),
        "migration_blocked"
    );
    assert_eq!(
        coordinator.run_detail("migrate").unwrap()["planId"]
            .as_str()
            .unwrap(),
        format!("{}@1", from.task_id)
    );
    assert_eq!(
        coordinator.run_detail("migrate").unwrap()["currentGeneration"],
        1
    );

    coordinator
        .ack_output("migrate", 1, "migrate:1:out", "committed", 4)
        .unwrap();
    // A stale manifest digest never moves the plan pointer.
    let wrong = migration(&"0".repeat(64));
    assert_eq!(
        error_code(
            coordinator
                .migrate("migrate", &wrong, &from, &to, 5)
                .map(|_| ())
        ),
        "savepoint_mismatch"
    );
    assert_eq!(
        coordinator.run_detail("migrate").unwrap()["currentGeneration"],
        1
    );
    // Incompatible state encodings are refused before touching the run.
    let mut incompatible = to.clone();
    incompatible.state_encoding = "flowra-state@2".into();
    assert_eq!(
        error_code(
            coordinator
                .migrate("migrate", &pending, &from, &incompatible, 5)
                .map(|_| ())
        ),
        "incompatible_savepoint"
    );
    assert_eq!(
        coordinator.run_detail("migrate").unwrap()["planDigest"]
            .as_str()
            .unwrap(),
        from.digest
    );

    let moved = coordinator
        .migrate("migrate", &pending, &from, &to, 6)
        .unwrap();
    assert_eq!(moved["action"], "clean");
    assert_eq!(moved["generation"], 2);
    let run = coordinator.run_detail("migrate").unwrap();
    assert_eq!(
        run["planId"].as_str().unwrap(),
        format!("{}@2", from.task_id)
    );
    assert_eq!(run["planDigest"].as_str().unwrap(), to.digest);
    assert_eq!(run["currentGeneration"], 2);
    assert_eq!(run["lastCommittedCheckpoint"], 1);
    // The old generation stays fenced after the plan pointer changes.
    assert_eq!(
        error_code(
            coordinator
                .prepare_source("migrate", 1, 2, "src", json!({"pos": 11}), 7)
                .map(|_| ())
        ),
        "stale_generation"
    );
    // Replaying the old migration against the moved run is rejected.
    assert_eq!(
        error_code(
            coordinator
                .migrate("migrate", &pending, &from, &to, 8)
                .map(|_| ())
        ),
        "stale_generation"
    );
    // Even at the new generation the run no longer pins the source plan.
    let retargeted = Migration {
        generation: 2,
        ..migration(&manifest_digest)
    };
    assert_eq!(
        error_code(
            coordinator
                .migrate("migrate", &retargeted, &from, &to, 8)
                .map(|_| ())
        ),
        "migration_blocked"
    );
    // The committed manifest still names the original plan; another migration
    // needs a fresh committed checkpoint under the current plan.
    let mut third = to.clone();
    third.digest = "d".repeat(64);
    let next = Migration {
        from_plan_id: format!("{}@2", from.task_id),
        to_plan_id: format!("{}@3", from.task_id),
        target_digest: third.digest.clone(),
        generation: 2,
        manifest_digest: manifest_digest.clone(),
    };
    assert_eq!(
        error_code(
            coordinator
                .migrate("migrate", &next, &to, &third, 9)
                .map(|_| ())
        ),
        "savepoint_mismatch"
    );
    assert_eq!(
        coordinator.run_detail("migrate").unwrap()["currentGeneration"],
        2
    );
    assert_eq!(
        coordinator.run_detail("migrate").unwrap()["planId"]
            .as_str()
            .unwrap(),
        format!("{}@2", from.task_id)
    );
    // A fresh coordinator reads the migrated plan pointer from shared storage.
    drop(coordinator);
    let fresh = CheckpointCoordinator::open_shared(backend, dir.path().join("cache-2")).unwrap();
    let run = fresh.run_detail("migrate").unwrap();
    assert_eq!(
        run["planId"].as_str().unwrap(),
        format!("{}@2", from.task_id)
    );
    assert_eq!(run["planDigest"].as_str().unwrap(), to.digest);
    assert_eq!(run["currentGeneration"], 2);
}

#[test]
fn migration_check_rejects_same_digest_and_stateful_or_rewired_nodes() {
    let from = migration_plan("0.1.0");
    let to = migration_plan("0.2.0");
    let migration = |target: &crate::plan::CompiledPlan| Migration {
        from_plan_id: format!("{}@1", from.task_id),
        to_plan_id: format!("{}@2", from.task_id),
        target_digest: target.digest.clone(),
        generation: 1,
        manifest_digest: "0".repeat(64),
    };
    assert!(migration(&to).check(&from, &to).is_ok());
    // Identical compiled content is not a migration.
    assert_eq!(
        error_code(migration(&from).check(&from, &from)),
        "incompatible_savepoint"
    );
    // targetDigest must name the target plan.
    let mut wrong = migration(&to);
    wrong.target_digest = "e".repeat(64);
    assert_eq!(
        error_code(wrong.check(&from, &to)),
        "incompatible_savepoint"
    );
    // A stateful changed node cannot be migrated.
    let mut stateful = to.clone();
    stateful
        .nodes
        .iter_mut()
        .find(|node| node.id == "norm")
        .unwrap()
        .stateful = true;
    assert_eq!(
        error_code(migration(&stateful).check(&from, &stateful)),
        "incompatible_savepoint"
    );
    // A changed plugin with a different id/state id is refused.
    let mut other = to.clone();
    other
        .nodes
        .iter_mut()
        .find(|node| node.id == "norm")
        .unwrap()
        .plugin
        .as_mut()
        .unwrap()
        .id = "org.flowra.example.other".into();
    assert_eq!(
        error_code(migration(&other).check(&from, &other)),
        "incompatible_savepoint"
    );
    let mut renamed = to.clone();
    renamed
        .nodes
        .iter_mut()
        .find(|node| node.id == "norm")
        .unwrap()
        .state_id = "orders-migrate/other".into();
    renamed.state_identity = "f".repeat(64);
    assert_eq!(
        error_code(migration(&renamed).check(&from, &renamed)),
        "incompatible_savepoint"
    );
    // Rewiring the graph is refused.
    let mut rewired = to.clone();
    rewired.edges.clear();
    assert_eq!(
        error_code(migration(&rewired).check(&from, &rewired)),
        "incompatible_savepoint"
    );
    // Changing the source node is refused even when the rest is unchanged.
    let mut source = to.clone();
    source
        .nodes
        .iter_mut()
        .find(|node| node.id == "src")
        .unwrap()
        .plugin
        .as_mut()
        .unwrap()
        .version = "0.2.0".into();
    assert_eq!(
        error_code(migration(&source).check(&from, &source)),
        "incompatible_savepoint"
    );
}

#[test]
fn ordinary_recover_still_fences_the_old_generation_when_the_restore_snapshot_is_missing() {
    let backend = crate::storage::test_support::memory_backend();
    let dir = tempfile::tempdir().unwrap();
    let mut coordinator =
        CheckpointCoordinator::open_shared(backend.clone(), dir.path().join("cache")).unwrap();
    open_run(&mut coordinator, "fence");
    coordinator.start_checkpoint("fence", 1, 1).unwrap();
    let digest = prepare_all(
        &mut coordinator,
        "fence",
        1,
        1,
        7,
        &json!({"pos": 1}),
        &json!({"tx": "t"}),
    );
    coordinator.resolve_checkpoint("fence", 1, 1, 2).unwrap();
    coordinator
        .ack_output("fence", 1, "fence:1:out", "committed", 3)
        .unwrap();
    // A preparing checkpoint must also be aborted by the failed recovery.
    coordinator.start_checkpoint("fence", 1, 4).unwrap();
    backend
        .mutate_records(&[flowra_store::RecordMutation::Delete(
            flowra_store::DeleteRecord {
                scope: "checkpoint.blob".into(),
                key: digest,
                expected: flowra_store::ExpectedRevision::Any,
            },
        )])
        .unwrap();
    assert_eq!(
        error_code(coordinator.recover("fence", 5)),
        "snapshot_missing"
    );
    let run = coordinator.run_detail("fence").unwrap();
    assert_eq!(run["currentGeneration"], 2);
    assert_eq!(run["activeCheckpoint"], Value::Null);
    // Old generation writes stay fenced even though recovery reported an error.
    assert_eq!(
        error_code(
            coordinator
                .prepare_source("fence", 1, 2, "src", json!({"pos": 2}), 6)
                .map(|_| ())
        ),
        "stale_generation"
    );
    assert_eq!(
        error_code(coordinator.start_checkpoint("fence", 1, 6).map(|_| ())),
        "stale_generation"
    );
    let checkpoint = coordinator.checkpoint_detail("fence", 2).unwrap();
    assert_eq!(checkpoint["state"], "aborted");
    assert_eq!(checkpoint["decision"], "abort");
}

#[test]
fn migration_leaves_generation_and_plan_unchanged_when_a_snapshot_is_missing() {
    let from = migration_plan("0.1.0");
    let to = migration_plan("0.2.0");
    let backend = crate::storage::test_support::memory_backend();
    let dir = tempfile::tempdir().unwrap();
    let mut coordinator =
        CheckpointCoordinator::open_shared(backend.clone(), dir.path().join("cache")).unwrap();
    let mut spec = open_spec("missing");
    spec.task_id.clone_from(&from.task_id);
    spec.plan_id = format!("{}@1", from.task_id);
    spec.plan_digest.clone_from(&from.digest);
    spec.state_identity.clone_from(&from.state_identity);
    coordinator.open_run(spec, 1).unwrap();
    coordinator.start_checkpoint("missing", 1, 2).unwrap();
    let digest = prepare_all(
        &mut coordinator,
        "missing",
        1,
        1,
        42,
        &json!({"pos": 10}),
        &json!({"tx": "t"}),
    );
    let (resolved, _) = coordinator.resolve_checkpoint("missing", 1, 1, 3).unwrap();
    let manifest_digest = resolved["manifestDigest"].as_str().unwrap().to_owned();
    coordinator
        .ack_output("missing", 1, "missing:1:out", "committed", 4)
        .unwrap();
    backend
        .mutate_records(&[flowra_store::RecordMutation::Delete(
            flowra_store::DeleteRecord {
                scope: "checkpoint.blob".into(),
                key: digest,
                expected: flowra_store::ExpectedRevision::Any,
            },
        )])
        .unwrap();
    let migration = Migration {
        from_plan_id: format!("{}@1", from.task_id),
        to_plan_id: format!("{}@2", from.task_id),
        target_digest: to.digest.clone(),
        generation: 1,
        manifest_digest,
    };
    assert_eq!(
        error_code(
            coordinator
                .migrate("missing", &migration, &from, &to, 5)
                .map(|_| ())
        ),
        "snapshot_missing"
    );
    let run = coordinator.run_detail("missing").unwrap();
    assert_eq!(run["currentGeneration"], 1);
    assert_eq!(
        run["planId"].as_str().unwrap(),
        format!("{}@1", from.task_id)
    );
    assert_eq!(run["planDigest"].as_str().unwrap(), from.digest);
    assert_eq!(run["lastCommittedCheckpoint"], 1);
}
