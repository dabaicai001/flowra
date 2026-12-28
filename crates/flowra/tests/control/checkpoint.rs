use super::{COORDINATOR, Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command as ProcessCommand, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");

fn run_cli(
    dir: &Path,
    config: &str,
    identity: Option<&str>,
    args: &[&str],
    input: Option<&Value>,
) -> (i32, Value) {
    let mut command = ProcessCommand::new(CLI);
    command.arg("--config").arg(dir.join(config));
    if let Some(identity) = identity {
        command.arg("--identity").arg(identity);
    }
    command
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    let mut child = command.spawn().unwrap();
    if let Some(input) = input {
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(&serde_json::to_vec(input).unwrap())
            .unwrap();
    }
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let value: Value = serde_json::from_str(stdout.trim()).unwrap_or_else(|error| {
        panic!(
            "CLI stdout is not JSON ({error}): {stdout:?}; stderr={:?}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code().unwrap_or(-1), value)
}

fn ok_cli(
    dir: &Path,
    config: &str,
    identity: Option<&str>,
    args: &[&str],
    input: Option<&Value>,
) -> Value {
    let (code, value) = run_cli(dir, config, identity, args, input);
    assert_eq!(code, 0, "CLI failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn invoke(
    dir: &Path,
    identity: Option<&str>,
    operation: &str,
    request_id: Option<&str>,
    input: &Value,
) -> (i32, Value) {
    let mut args = vec!["invoke", operation, "--json"];
    if let Some(request_id) = request_id {
        args.insert(2, request_id);
        args.insert(2, "--request-id");
    }
    run_cli(dir, "coordinator.json", identity, &args, Some(input))
}

fn ok_invoke(dir: &Path, operation: &str, request_id: Option<&str>, input: &Value) -> Value {
    let (code, value) = invoke(dir, None, operation, request_id, input);
    assert_eq!(code, 0, "{operation} failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn failed_invoke(
    dir: &Path,
    identity: Option<&str>,
    operation: &str,
    request_id: Option<&str>,
    input: &Value,
    expected_code: i32,
) -> Value {
    let (code, value) = invoke(dir, identity, operation, request_id, input);
    assert_eq!(code, expected_code, "unexpected exit for {value}");
    assert_eq!(value["ok"], false, "{value}");
    value
}

fn resources_list(
    dir: &Path,
    config: &str,
    identity: Option<&str>,
    kind: &str,
    extra: &[&str],
) -> Value {
    let mut args = vec!["resources", "list", kind];
    args.extend_from_slice(extra);
    args.push("--json");
    ok_cli(dir, config, identity, &args, None)
}

fn resource_get(dir: &Path, config: &str, identity: Option<&str>, kind: &str, id: &str) -> Value {
    ok_cli(
        dir,
        config,
        identity,
        &["resources", "get", kind, id, "--json"],
        None,
    )
}

fn orders_plan() -> Value {
    json!({
        "taskId": "orders-f09",
        "name": "F09 订单汇总",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "totals", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}},
            {"id": "encoded", "operator": {"id": "flowra.changelog-encode", "version": 1}, "config": {}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}}
        ],
        "edges": [
            {"from": "orders", "to": "totals"},
            {"from": "totals", "to": "encoded"},
            {"from": "encoded", "to": "out"}
        ]
    })
}

fn participants() -> Value {
    json!([
        {"id": "src", "kind": "source"},
        {"id": "agg", "kind": "operator"},
        {"id": "out", "kind": "sink"}
    ])
}

fn open_input(run_id: &str, plan_id: &str) -> Value {
    json!({"runId": run_id, "planId": plan_id, "participants": participants()})
}

fn state_snapshot(sum: i64, watermark: i64) -> Value {
    json!({
        "encoding": "flowra-state@1",
        "scope": null,
        "watermark": watermark,
        "nextTimerSeq": 0,
        "keyedValues": [
            {"stateId": "orders-f09/totals", "key": ["east"], "name": "sum", "value": sum}
        ],
        "keyedLists": [],
        "keyedMaps": [],
        "operatorLists": [],
        "timers": []
    })
}

fn publish_plan(dir: &Path) -> String {
    let published = ok_invoke(
        dir,
        "plans.publish",
        Some("f09-publish-orders"),
        &orders_plan(),
    );
    published["result"]["planId"].as_str().unwrap().to_owned()
}

fn upload_state(dir: &Path, run_id: &str, generation: u64, checkpoint: u64, sum: i64) -> String {
    let result = ok_invoke(
        dir,
        "checkpoints.snapshot",
        Some(&format!("f09-snap-{run_id}-{checkpoint}")),
        &json!({
            "runId": run_id,
            "generation": generation,
            "checkpointId": checkpoint,
            "participantId": "agg",
            "state": state_snapshot(sum, sum)
        }),
    );
    assert_eq!(result["result"]["created"], true);
    result["result"]["digest"].as_str().unwrap().to_owned()
}

fn prepare_source(dir: &Path, run_id: &str, generation: u64, checkpoint: u64, pos: i64) {
    let result = ok_invoke(
        dir,
        "checkpoints.prepare",
        Some(&format!("f09-prep-src-{run_id}-{checkpoint}")),
        &json!({
            "runId": run_id,
            "generation": generation,
            "checkpointId": checkpoint,
            "participantId": "src",
            "position": {"binlog": "mysql-bin.000010", "pos": pos}
        }),
    );
    assert_eq!(result["result"]["alreadyPrepared"], false);
}

fn prepare_operator(dir: &Path, run_id: &str, generation: u64, checkpoint: u64, digest: &str) {
    let result = ok_invoke(
        dir,
        "checkpoints.prepare",
        Some(&format!("f09-prep-agg-{run_id}-{checkpoint}")),
        &json!({
            "runId": run_id,
            "generation": generation,
            "checkpointId": checkpoint,
            "participantId": "agg",
            "snapshotDigest": digest
        }),
    );
    assert_eq!(result["result"]["alreadyPrepared"], false);
}

fn prepare_sink(dir: &Path, run_id: &str, generation: u64, checkpoint: u64, txn: &str) -> Value {
    let result = ok_invoke(
        dir,
        "checkpoints.prepare",
        Some(&format!("f09-prep-out-{run_id}-{checkpoint}")),
        &json!({
            "runId": run_id,
            "generation": generation,
            "checkpointId": checkpoint,
            "participantId": "out",
            "outputHandle": {"target": "doris-orders", "transaction": txn}
        }),
    );
    assert_eq!(result["result"]["alreadyPrepared"], false);
    assert_eq!(result["result"]["state"], "prepared");
    result["result"]["outputHandles"][0].clone()
}

fn commit_checkpoint(
    dir: &Path,
    run_id: &str,
    generation: u64,
    checkpoint: u64,
    sum: i64,
    txn: &str,
) -> (String, String) {
    let started = ok_invoke(
        dir,
        "checkpoints.start",
        Some(&format!("f09-start-{run_id}-{checkpoint}")),
        &json!({"runId": run_id, "generation": generation}),
    );
    assert_eq!(started["result"]["checkpointId"], checkpoint);
    let digest = upload_state(dir, run_id, generation, checkpoint, sum);
    prepare_source(dir, run_id, generation, checkpoint, sum);
    prepare_operator(dir, run_id, generation, checkpoint, &digest);
    let handle = prepare_sink(dir, run_id, generation, checkpoint, txn);
    let handle_id = handle["handleId"].as_str().unwrap().to_owned();
    let resolved = ok_invoke(
        dir,
        "checkpoints.resolve",
        Some(&format!("f09-resolve-{run_id}-{checkpoint}")),
        &json!({"runId": run_id, "generation": generation, "checkpointId": checkpoint}),
    );
    assert_eq!(resolved["result"]["state"], "committed");
    assert_eq!(resolved["result"]["decision"], "commit");
    assert_eq!(resolved["result"]["created"], true);
    let acked = ok_invoke(
        dir,
        "checkpoints.ackOutput",
        Some(&format!("f09-ack-{run_id}-{checkpoint}")),
        &json!({
            "runId": run_id,
            "generation": generation,
            "handleId": handle_id,
            "outcome": "committed"
        }),
    );
    assert_eq!(acked["result"]["state"], "committed");
    assert_eq!(acked["result"]["alreadyAcknowledged"], false);
    let manifest_digest = resolved["result"]["manifestDigest"]
        .as_str()
        .unwrap()
        .to_owned();
    (digest, manifest_digest)
}

fn stop(process: Process) {
    process.stop("shutdown");
}

#[test]
fn checkpoint_catalog_and_plan_pinning_are_discoverable_and_permissioned() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let server = start_cluster(&dir, false);
    let caps = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    let result = &caps["result"];
    let resources: Vec<&str> = result["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|resource| resource["type"].as_str())
        .collect();
    for kind in ["checkpointRun", "checkpoint", "snapshot"] {
        assert!(resources.contains(&kind), "missing resource {kind}");
    }
    for id in [
        "checkpoints.open",
        "checkpoints.start",
        "checkpoints.snapshot",
        "checkpoints.prepare",
        "checkpoints.resolve",
        "checkpoints.recover",
        "checkpoints.migrate",
        "checkpoints.ackOutput",
    ] {
        let op = result["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == id)
            .unwrap_or_else(|| panic!("missing operation {id}"));
        assert_eq!(op["mutating"], true, "{id}");
        assert_eq!(op["confirmationRequired"], false, "{id}");
        assert_eq!(op["available"], true, "{id}");
    }
    let defaults = &result["checkpointDefaults"];
    assert_eq!(defaults["format"], "flowra-checkpoint@1");
    assert_eq!(defaults["stateEncoding"], "flowra-state@1");
    assert_eq!(defaults["storeFile"], "checkpoints.sqlite");
    assert_eq!(defaults["snapshotDirectory"], "snapshots");
    assert_eq!(defaults["limits"]["maxParticipants"], 16);
    assert_eq!(defaults["limits"]["maxSnapshotBytes"], 262144);
    assert_eq!(defaults["limits"]["maxPositionBytes"], 2048);
    assert_eq!(defaults["limits"]["maxOutputHandleBytes"], 2048);

    // Empty resources before anything is created.
    for kind in ["checkpointRun", "checkpoint", "snapshot"] {
        let listed = resources_list(&dir, "coordinator.json", None, kind, &[]);
        assert_eq!(listed["result"]["items"], json!([]), "{kind}");
    }
    // Opening needs a published immutable plan version.
    let missing = failed_invoke(
        &dir,
        None,
        "checkpoints.open",
        Some("f09-open-missing-plan"),
        &open_input("run-1", "orders-f09@9"),
        1,
    );
    assert_eq!(missing["error"]["code"], "plan_not_found");
    let plan_id = publish_plan(&dir);
    let opened = ok_invoke(
        &dir,
        "checkpoints.open",
        Some("f09-open-run-1"),
        &open_input("run-1", &plan_id),
    );
    assert_eq!(opened["result"]["created"], true);
    assert_eq!(opened["result"]["runId"], "run-1");
    assert_eq!(opened["result"]["taskId"], "orders-f09");
    assert_eq!(opened["result"]["planId"], "orders-f09@1");
    assert_eq!(opened["result"]["planDigest"].as_str().unwrap().len(), 64);
    assert_eq!(
        opened["result"]["stateIdentity"].as_str().unwrap().len(),
        64
    );
    assert_eq!(opened["result"]["stateEncoding"], "flowra-state@1");
    assert_eq!(opened["result"]["currentGeneration"], 1);
    assert_eq!(opened["result"]["lastCommittedCheckpoint"], Value::Null);
    assert_eq!(opened["result"]["state"], "Ready");
    assert_eq!(opened["result"]["checkpointCount"], 0);
    assert_eq!(
        opened["result"]["participants"].as_array().unwrap().len(),
        3
    );
    assert_eq!(opened["result"]["activeCheckpoint"], Value::Null);
    assert_eq!(opened["result"]["pendingOutputHandles"], 0);
    // Repeating identical open is idempotent; changing the plan conflicts.
    let repeated = ok_invoke(
        &dir,
        "checkpoints.open",
        Some("f09-open-run-1-again"),
        &open_input("run-1", &plan_id),
    );
    assert_eq!(repeated["result"]["created"], false);
    let conflict = failed_invoke(
        &dir,
        None,
        "checkpoints.open",
        Some("f09-open-run-1-conflict"),
        &json!({"runId": "run-1", "planId": "orders-f09@1", "participants": [
            {"id": "src", "kind": "source"},
            {"id": "agg", "kind": "operator"}
        ]}),
        1,
    );
    assert_eq!(conflict["error"]["code"], "run_conflict");
    assert_eq!(conflict["error"]["kind"], "conflict");
    // A migration must name two distinct, published and compatible plans.
    let migration_input = |from: &str, to: &str| {
        json!({"runId": "run-1", "migration": {
            "fromPlanId": from,
            "toPlanId": to,
            "targetDigest": "a".repeat(64),
            "generation": 1,
            "manifestDigest": "b".repeat(64),
        }})
    };
    let missing_from = failed_invoke(
        &dir,
        None,
        "checkpoints.migrate",
        Some("f09-migrate-missing-plan"),
        &migration_input("orders-f09@9", "orders-f09@1"),
        1,
    );
    assert_eq!(missing_from["error"]["code"], "plan_not_found");
    assert_eq!(missing_from["error"]["path"], "/migration/fromPlanId");
    let same_plan = failed_invoke(
        &dir,
        None,
        "checkpoints.migrate",
        Some("f09-migrate-same-plan"),
        &migration_input("orders-f09@1", "orders-f09@1"),
        2,
    );
    assert_eq!(same_plan["error"]["code"], "incompatible_savepoint");
    assert!(
        same_plan["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .len()
            < 200
    );
    // Invalid participant kinds point at the offending field.
    let invalid = failed_invoke(
        &dir,
        None,
        "checkpoints.open",
        Some("f09-open-bad-participant"),
        &json!({"runId": "run-bad", "planId": "orders-f09@1", "participants": [
            {"id": "src", "kind": "consumer"}
        ]}),
        2,
    );
    assert_eq!(invalid["error"]["code"], "invalid_participant_kind");
    assert_eq!(invalid["error"]["path"], "/participants/0/kind");
    // Invalid request shape is rejected without creating anything.
    let invalid_shape = failed_invoke(
        &dir,
        None,
        "checkpoints.open",
        Some("f09-open-bad-shape"),
        &json!({"runId": "run-bad", "planId": "orders-f09@1", "participants": [], "extra": true}),
        2,
    );
    assert_eq!(invalid_shape["error"]["code"], "invalid_input");
    assert_eq!(invalid_shape["error"]["path"], "/");

    // Viewer can read resources but cannot run any mutating checkpoint action.
    let viewer_list = resources_list(
        &dir,
        "coordinator.json",
        Some("viewer"),
        "checkpointRun",
        &[],
    );
    assert_eq!(viewer_list["result"]["items"].as_array().unwrap().len(), 1);
    let viewer_run = resource_get(
        &dir,
        "coordinator.json",
        Some("viewer"),
        "checkpointRun",
        "run-1",
    );
    assert_eq!(viewer_run["result"]["resource"]["runId"], "run-1");
    let denied = failed_invoke(
        &dir,
        Some("viewer"),
        "checkpoints.start",
        Some("f09-viewer-start"),
        &json!({"runId": "run-1", "generation": 1}),
        3,
    );
    assert_eq!(denied["error"]["code"], "permission_denied");
    assert_eq!(denied["error"]["kind"], "access_denied");
    // Mutating operations require an explicit idempotency key.
    let (code, no_key) = invoke(
        &dir,
        None,
        "checkpoints.start",
        None,
        &json!({"runId": "run-1", "generation": 1}),
    );
    assert_eq!(code, 2);
    assert_eq!(no_key["error"]["code"], "request_id_required");
    // Dry-run is not supported for these actions and does not mutate.
    let (code, dry) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "checkpoints.start",
            "--dry-run",
            "--request-id",
            "f09-dry",
            "--json",
        ],
        Some(&json!({"runId": "run-1", "generation": 1})),
    );
    assert_eq!(code, 2);
    assert_eq!(dry["error"]["code"], "dry_run_not_supported");
    assert_eq!(
        resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1")["result"]["resource"]
            ["checkpointCount"],
        0
    );
    // The default shared checkpoint directory was created beside the store.
    assert!(dir.join("checkpoints").join("checkpoints.sqlite").is_file());
    assert!(dir.join("checkpoints").join("snapshots").is_dir());

    // Describing a single operation includes the same checkpoint defaults.
    let described = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["capabilities", "describe", "checkpoints.prepare", "--json"],
        None,
    );
    assert_eq!(
        described["result"]["operation"]["id"],
        "checkpoints.prepare"
    );
    assert_eq!(
        described["result"]["checkpointDefaults"]["format"],
        "flowra-checkpoint@1"
    );
    stop(server);
}

#[test]
fn checkpoint_lifecycle_commits_manifest_and_acknowledges_outputs() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let server = start_cluster(&dir, false);
    let plan_id = publish_plan(&dir);
    ok_invoke(
        &dir,
        "checkpoints.open",
        Some("f09-open"),
        &open_input("run-1", &plan_id),
    );

    let started = ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-1"),
        &json!({"runId": "run-1", "generation": 1}),
    );
    assert_eq!(started["result"]["checkpointId"], 1);
    assert_eq!(started["result"]["generation"], 1);
    assert_eq!(started["result"]["state"], "preparing");
    assert_eq!(started["result"]["decision"], Value::Null);
    assert_eq!(started["result"]["preparedParticipants"], 0);
    assert_eq!(started["result"]["totalParticipants"], 3);
    assert_eq!(
        started["result"]["pendingParticipants"],
        json!(["agg", "out", "src"])
    );
    assert_eq!(started["result"]["manifest"], Value::Null);
    assert_eq!(started["result"]["outputHandles"], json!([]));
    let in_progress = failed_invoke(
        &dir,
        None,
        "checkpoints.start",
        Some("f09-start-again"),
        &json!({"runId": "run-1", "generation": 1}),
        1,
    );
    assert_eq!(in_progress["error"]["code"], "checkpoint_in_progress");
    let stale = failed_invoke(
        &dir,
        None,
        "checkpoints.start",
        Some("f09-start-future"),
        &json!({"runId": "run-1", "generation": 2}),
        1,
    );
    assert_eq!(stale["error"]["code"], "generation_mismatch");
    let incomplete = failed_invoke(
        &dir,
        None,
        "checkpoints.resolve",
        Some("f09-resolve-early"),
        &json!({"runId": "run-1", "generation": 1, "checkpointId": 1}),
        1,
    );
    assert_eq!(incomplete["error"]["code"], "checkpoint_incomplete");
    assert_eq!(
        resource_get(&dir, "coordinator.json", None, "checkpoint", "run-1@1")["result"]["resource"]
            ["decision"],
        Value::Null
    );

    // Upload a strict state snapshot and read it back through the shared store.
    let uploaded = ok_invoke(
        &dir,
        "checkpoints.snapshot",
        Some("f09-snapshot-1"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "agg", "state": state_snapshot(100, 100)
        }),
    );
    let digest = uploaded["result"]["digest"].as_str().unwrap().to_owned();
    assert_eq!(digest.len(), 64);
    assert_eq!(uploaded["result"]["stateEncoding"], "flowra-state@1");
    assert_eq!(uploaded["result"]["created"], true);
    assert!(uploaded["result"]["sizeBytes"].as_u64().unwrap() > 0);
    // Same content retried is idempotent and does not create a second upload.
    let retried = ok_invoke(
        &dir,
        "checkpoints.snapshot",
        Some("f09-snapshot-1-retry"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "agg", "state": state_snapshot(100, 100)
        }),
    );
    assert_eq!(retried["result"]["created"], false);
    assert_eq!(retried["result"]["digest"], digest);
    let conflict = failed_invoke(
        &dir,
        None,
        "checkpoints.snapshot",
        Some("f09-snapshot-1-conflict"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "agg", "state": state_snapshot(101, 100)
        }),
        1,
    );
    assert_eq!(conflict["error"]["code"], "snapshot_conflict");
    let bad_state = failed_invoke(
        &dir,
        None,
        "checkpoints.snapshot",
        Some("f09-snapshot-bad-encoding"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "agg", "state": {"encoding": "flowra-state@2"}
        }),
        2,
    );
    assert_eq!(bad_state["error"]["code"], "unsupported_state_encoding");
    let bad_kind = failed_invoke(
        &dir,
        None,
        "checkpoints.snapshot",
        Some("f09-snapshot-wrong-kind"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "src", "state": state_snapshot(1, 1)
        }),
        2,
    );
    assert_eq!(bad_kind["error"]["code"], "participant_kind_mismatch");

    let snapshots = resources_list(&dir, "coordinator.json", None, "snapshot", &[]);
    assert_eq!(snapshots["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(snapshots["result"]["items"][0]["snapshotId"], digest);
    assert_eq!(snapshots["result"]["items"][0]["referenceCount"], 1);
    let snapshot = resource_get(
        &dir,
        "coordinator.json",
        Some("viewer"),
        "snapshot",
        &digest,
    );
    assert_eq!(
        snapshot["result"]["resource"]["state"],
        state_snapshot(100, 100)
    );
    assert_eq!(snapshot["result"]["resource"]["digest"], digest);

    // Prepare reports: source position, operator snapshot reference, sink handle.
    let prepared = ok_invoke(
        &dir,
        "checkpoints.prepare",
        Some("f09-prep-src"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "src",
            "position": {"binlog": "mysql-bin.000010", "pos": 1234}
        }),
    );
    assert_eq!(prepared["result"]["preparedParticipants"], 1);
    assert_eq!(
        prepared["result"]["pendingParticipants"],
        json!(["agg", "out"])
    );
    assert_eq!(prepared["result"]["alreadyPrepared"], false);
    let repeated = ok_invoke(
        &dir,
        "checkpoints.prepare",
        Some("f09-prep-src-retry"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "src",
            "position": {"binlog": "mysql-bin.000010", "pos": 1234}
        }),
    );
    assert_eq!(repeated["result"]["alreadyPrepared"], true);
    assert_eq!(repeated["result"]["preparedParticipants"], 1);
    let changed = failed_invoke(
        &dir,
        None,
        "checkpoints.prepare",
        Some("f09-prep-src-changed"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "src",
            "position": {"binlog": "mysql-bin.000010", "pos": 1235}
        }),
        1,
    );
    assert_eq!(changed["error"]["code"], "prepare_conflict");
    let wrong_kind = failed_invoke(
        &dir,
        None,
        "checkpoints.prepare",
        Some("f09-prep-source-wrong-kind"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "src", "snapshotDigest": digest
        }),
        2,
    );
    assert_eq!(wrong_kind["error"]["code"], "invalid_input");
    let missing_digest = failed_invoke(
        &dir,
        None,
        "checkpoints.prepare",
        Some("f09-prep-operator-missing"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "agg", "snapshotDigest": "f".repeat(64)
        }),
        1,
    );
    assert_eq!(missing_digest["error"]["code"], "snapshot_not_uploaded");

    let prepared = ok_invoke(
        &dir,
        "checkpoints.prepare",
        Some("f09-prep-agg"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "agg", "snapshotDigest": digest
        }),
    );
    assert_eq!(prepared["result"]["preparedParticipants"], 2);
    let prepared = ok_invoke(
        &dir,
        "checkpoints.prepare",
        Some("f09-prep-out"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 1,
            "participantId": "out",
            "outputHandle": {"target": "doris-orders", "transaction": "txn-01"}
        }),
    );
    assert_eq!(prepared["result"]["state"], "prepared");
    assert_eq!(prepared["result"]["preparedParticipants"], 3);
    assert_eq!(prepared["result"]["pendingParticipants"], json!([]));
    assert_eq!(
        prepared["result"]["outputHandles"][0]["handleId"],
        "run-1:1:out"
    );
    assert_eq!(prepared["result"]["outputHandles"][0]["state"], "prepared");
    assert_eq!(
        prepared["result"]["outputHandles"][0]["descriptor"],
        json!({"target": "doris-orders", "transaction": "txn-01"})
    );
    assert_eq!(
        resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1")["result"]["resource"]
            ["state"],
        "Prepared"
    );
    // A handle cannot be acknowledged before a durable commit decision exists.
    let premature = failed_invoke(
        &dir,
        None,
        "checkpoints.ackOutput",
        Some("f09-ack-premature"),
        &json!({"runId": "run-1", "generation": 1, "handleId": "run-1:1:out", "outcome": "committed"}),
        1,
    );
    assert_eq!(premature["error"]["code"], "handle_not_committable");

    // Atomic commit decision and manifest.
    let resolved = ok_invoke(
        &dir,
        "checkpoints.resolve",
        Some("f09-resolve-1"),
        &json!({"runId": "run-1", "generation": 1, "checkpointId": 1}),
    );
    assert_eq!(resolved["result"]["state"], "committed");
    assert_eq!(resolved["result"]["decision"], "commit");
    assert_eq!(resolved["result"]["created"], true);
    let manifest_digest = resolved["result"]["manifestDigest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(manifest_digest.len(), 64);
    let manifest = &resolved["result"]["manifest"];
    assert_eq!(manifest["format"], "flowra-checkpoint@1");
    assert_eq!(manifest["runId"], "run-1");
    assert_eq!(manifest["taskId"], "orders-f09");
    assert_eq!(manifest["planId"], "orders-f09@1");
    assert_eq!(manifest["checkpointId"], 1);
    assert_eq!(manifest["generation"], 1);
    assert_eq!(
        manifest["positions"],
        json!([{"participantId": "src", "position": {"binlog": "mysql-bin.000010", "pos": 1234}}])
    );
    assert_eq!(manifest["snapshots"][0]["participantId"], "agg");
    assert_eq!(manifest["snapshots"][0]["digest"], digest);
    assert_eq!(manifest["outputHandles"][0]["handleId"], "run-1:1:out");
    assert_eq!(
        resolved["result"]["outputHandles"][0]["state"],
        "commit_pending"
    );
    // Lost resolve response retry returns the same decision without a new one.
    let retried = ok_invoke(
        &dir,
        "checkpoints.resolve",
        Some("f09-resolve-1-retry"),
        &json!({"runId": "run-1", "generation": 1, "checkpointId": 1}),
    );
    assert_eq!(retried["result"]["created"], false);
    assert_eq!(retried["result"]["manifestDigest"], manifest_digest);
    assert_eq!(
        resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1")["result"]["resource"]
            ["state"],
        "Committing"
    );
    let pending = failed_invoke(
        &dir,
        None,
        "checkpoints.start",
        Some("f09-start-while-committing"),
        &json!({"runId": "run-1", "generation": 1}),
        1,
    );
    assert_eq!(pending["error"]["code"], "outputs_pending");

    // Read back checkpoint resources and filters.
    let detail = resource_get(
        &dir,
        "coordinator.json",
        Some("viewer"),
        "checkpoint",
        "run-1@1",
    );
    let resource = &detail["result"]["resource"];
    assert_eq!(resource["state"], "committed");
    assert_eq!(resource["decision"], "commit");
    assert_eq!(resource["preparedParticipants"], 3);
    assert_eq!(resource["pendingParticipants"], json!([]));
    assert_eq!(resource["manifestDigest"], manifest_digest);
    assert_eq!(resource["participants"].as_array().unwrap().len(), 3);
    assert!(
        resource["participants"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["status"] == "prepared")
    );
    let reports = resource["reports"].as_array().unwrap();
    assert_eq!(reports.len(), 3);
    let source = reports.iter().find(|r| r["kind"] == "source").unwrap();
    assert_eq!(
        source["position"],
        json!({"binlog": "mysql-bin.000010", "pos": 1234})
    );
    let operator = reports.iter().find(|r| r["kind"] == "operator").unwrap();
    assert_eq!(operator["snapshotDigest"], digest);
    let sink = reports.iter().find(|r| r["kind"] == "sink").unwrap();
    assert_eq!(sink["handleId"], "run-1:1:out");
    assert_eq!(
        sink["outputHandle"],
        json!({"target": "doris-orders", "transaction": "txn-01"})
    );
    assert_eq!(resource["manifest"], *manifest);
    assert_eq!(resource["outputHandles"][0]["state"], "commit_pending");
    let committed = resources_list(
        &dir,
        "coordinator.json",
        None,
        "checkpoint",
        &["--filter", "runId=run-1", "--filter", "state=committed"],
    );
    assert_eq!(committed["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(committed["result"]["items"][0]["decision"], "commit");
    let none = resources_list(
        &dir,
        "coordinator.json",
        None,
        "checkpoint",
        &["--filter", "state=preparing"],
    );
    assert_eq!(none["result"]["items"], json!([]));
    let (code, bad_filter) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "checkpoint",
            "--filter",
            "unknown=x",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 2);
    assert_eq!(bad_filter["error"]["code"], "unknown_filter");

    // Idempotent output acknowledgement by the current generation.
    let acked = ok_invoke(
        &dir,
        "checkpoints.ackOutput",
        Some("f09-ack-1"),
        &json!({"runId": "run-1", "generation": 1, "handleId": "run-1:1:out", "outcome": "committed"}),
    );
    assert_eq!(acked["result"]["state"], "committed");
    assert_eq!(acked["result"]["alreadyAcknowledged"], false);
    assert_eq!(acked["result"]["acknowledgedByGeneration"], 1);
    let repeated = ok_invoke(
        &dir,
        "checkpoints.ackOutput",
        Some("f09-ack-1-retry"),
        &json!({"runId": "run-1", "generation": 1, "handleId": "run-1:1:out", "outcome": "committed"}),
    );
    assert_eq!(repeated["result"]["state"], "committed");
    assert_eq!(repeated["result"]["alreadyAcknowledged"], true);
    let unknown_handle = failed_invoke(
        &dir,
        None,
        "checkpoints.ackOutput",
        Some("f09-ack-unknown"),
        &json!({"runId": "run-1", "generation": 1, "handleId": "run-1:1:nope", "outcome": "committed"}),
        1,
    );
    assert_eq!(unknown_handle["error"]["code"], "handle_not_found");
    let bad_outcome = failed_invoke(
        &dir,
        None,
        "checkpoints.ackOutput",
        Some("f09-ack-bad-outcome"),
        &json!({"runId": "run-1", "generation": 1, "handleId": "run-1:1:out", "outcome": "aborted"}),
        2,
    );
    assert_eq!(bad_outcome["error"]["code"], "invalid_outcome");
    let run = resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1");
    assert_eq!(run["result"]["resource"]["state"], "Ready");
    assert_eq!(run["result"]["resource"]["lastCommittedCheckpoint"], 1);
    assert_eq!(run["result"]["resource"]["pendingOutputHandles"], 0);
    assert_eq!(run["result"]["resource"]["checkpointCount"], 1);

    // A second checkpoint reusing the identical state shares the blob.
    let started = ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-2"),
        &json!({"runId": "run-1", "generation": 1}),
    );
    assert_eq!(started["result"]["checkpointId"], 2);
    let shared = ok_invoke(
        &dir,
        "checkpoints.snapshot",
        Some("f09-snapshot-2-shared"),
        &json!({
            "runId": "run-1", "generation": 1, "checkpointId": 2,
            "participantId": "agg", "state": state_snapshot(100, 100)
        }),
    );
    assert_eq!(shared["result"]["digest"], digest);
    let snapshots = resources_list(&dir, "coordinator.json", None, "snapshot", &[]);
    assert_eq!(snapshots["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(snapshots["result"]["items"][0]["referenceCount"], 2);
    let checkpoints = resources_list(&dir, "coordinator.json", Some("viewer"), "checkpoint", &[]);
    assert_eq!(checkpoints["result"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(checkpoints["result"]["items"][0]["checkpointId"], 2);
    assert_eq!(checkpoints["result"]["items"][0]["state"], "preparing");
    assert_eq!(checkpoints["result"]["items"][1]["checkpointId"], 1);
    assert_eq!(checkpoints["result"]["items"][1]["state"], "committed");
    assert_eq!(checkpoints["result"]["hasMore"], false);
    let (code, invalid_resource_id) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "checkpoint", "run-1", "--json"],
        None,
    );
    assert_eq!(code, 2);
    assert_eq!(invalid_resource_id["error"]["code"], "invalid_resource_id");
    stop(server);
}

fn kill_coordinator(mut server: Process) {
    server.child.kill().unwrap();
    server.child.wait().unwrap();
}

fn wait_management(server: Process) -> Process {
    // Process::start only returns after the "started" log line is emitted,
    // which happens after the management listener and discovery file exist.
    server
}

#[test]
fn killed_process_during_snapshot_and_before_decision_rolls_back_and_fences_old_generation() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let server = start_cluster(&dir, false);
    let plan_id = publish_plan(&dir);
    ok_invoke(
        &dir,
        "checkpoints.open",
        Some("f09-open"),
        &open_input("run-1", &plan_id),
    );
    let (digest1, manifest_digest1) = commit_checkpoint(&dir, "run-1", 1, 1, 100, "txn-1");

    // Checkpoint 2 uploads a new snapshot but dies before participants finish
    // preparing or any commit decision can be recorded.
    ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-2"),
        &json!({"runId": "run-1", "generation": 1}),
    );
    let digest2 = upload_state(&dir, "run-1", 1, 2, 900);
    assert_ne!(digest1, digest2);
    let before_kill = resource_get(&dir, "coordinator.json", None, "checkpoint", "run-1@2");
    assert_eq!(before_kill["result"]["resource"]["state"], "preparing");
    assert_eq!(before_kill["result"]["resource"]["preparedParticipants"], 0);
    assert_eq!(before_kill["result"]["resource"]["decision"], Value::Null);
    kill_coordinator(server);

    let restarted = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    // Simulate a partial upload left behind by the killed process.
    let temp_file = dir
        .join("checkpoints")
        .join("snapshots")
        .join(".tmp-killed-upload");
    fs::write(&temp_file, b"{\"encoding\":\"flowra-state@1\"").unwrap();
    // All state is recovered from the shared directory, not process memory.
    let run = resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1");
    assert_eq!(run["result"]["resource"]["currentGeneration"], 1);
    assert_eq!(run["result"]["resource"]["state"], "Preparing");
    assert_eq!(run["result"]["resource"]["activeCheckpoint"], 2);
    assert_eq!(run["result"]["resource"]["lastCommittedCheckpoint"], 1);
    let snapshots_before = resources_list(&dir, "coordinator.json", None, "snapshot", &[]);
    assert_eq!(
        snapshots_before["result"]["items"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(temp_file.exists());

    let recovered = ok_invoke(
        &dir,
        "checkpoints.recover",
        Some("f09-recover-1"),
        &json!({"runId": "run-1"}),
    );
    let result = &recovered["result"];
    assert_eq!(result["previousGeneration"], 1);
    assert_eq!(result["generation"], 2);
    assert_eq!(result["action"], "rollback");
    assert_eq!(result["abortedCheckpointId"], 2);
    assert_eq!(result["pendingOutputs"], json!([]));
    assert_eq!(result["abortedHandles"], json!([]));
    assert_eq!(result["orphanTempFilesRemoved"], 1);
    assert!(!temp_file.exists());
    assert_eq!(result["restore"]["checkpointId"], 1);
    assert_eq!(result["restore"]["manifestDigest"], manifest_digest1);
    assert_eq!(
        result["restore"]["positions"],
        json!([{"participantId": "src", "position": {"binlog": "mysql-bin.000010", "pos": 100}}])
    );
    assert_eq!(
        result["restore"]["snapshots"][0]["digest"], digest1,
        "rollback restores the last committed snapshot, not the uncommitted upload"
    );
    assert_ne!(result["restore"]["snapshots"][0]["digest"], digest2);
    assert_eq!(result["restore"]["outputHandles"][0]["state"], "committed");
    let restored_state = resource_get(&dir, "coordinator.json", None, "snapshot", &digest1);
    assert_eq!(
        restored_state["result"]["resource"]["state"],
        state_snapshot(100, 100)
    );
    let aborted = resource_get(&dir, "coordinator.json", None, "checkpoint", "run-1@2");
    assert_eq!(aborted["result"]["resource"]["state"], "aborted");
    assert_eq!(aborted["result"]["resource"]["decision"], "abort");
    assert_eq!(aborted["result"]["resource"]["manifest"], Value::Null);
    let run = resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1");
    assert_eq!(run["result"]["resource"]["currentGeneration"], 2);
    assert_eq!(run["result"]["resource"]["lastCommittedCheckpoint"], 1);
    assert_eq!(run["result"]["resource"]["state"], "Ready");

    // The old generation is fenced on every write path.
    for (request_id, operation, input) in [
        (
            "f09-stale-start",
            "checkpoints.start",
            json!({"runId": "run-1", "generation": 1}),
        ),
        (
            "f09-stale-snapshot",
            "checkpoints.snapshot",
            json!({"runId": "run-1", "generation": 1, "checkpointId": 2,
                   "participantId": "agg", "state": state_snapshot(999, 999)}),
        ),
        (
            "f09-stale-prepare",
            "checkpoints.prepare",
            json!({"runId": "run-1", "generation": 1, "checkpointId": 2,
                   "participantId": "src", "position": {"pos": 999}}),
        ),
        (
            "f09-stale-resolve",
            "checkpoints.resolve",
            json!({"runId": "run-1", "generation": 1, "checkpointId": 2}),
        ),
        (
            "f09-stale-ack",
            "checkpoints.ackOutput",
            json!({"runId": "run-1", "generation": 1, "handleId": "run-1:1:out",
                   "outcome": "committed"}),
        ),
    ] {
        let rejected = failed_invoke(&dir, None, operation, Some(request_id), &input, 1);
        assert_eq!(rejected["error"]["code"], "stale_generation", "{operation}");
        assert_eq!(rejected["error"]["kind"], "conflict", "{operation}");
        assert_eq!(rejected["error"]["retryable"], false, "{operation}");
    }
    // Stale upload did not become visible; the two earlier blobs remain.
    let snapshots_after = resources_list(&dir, "coordinator.json", None, "snapshot", &[]);
    assert_eq!(
        snapshots_after["result"]["items"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        resource_get(&dir, "coordinator.json", None, "checkpoint", "run-1@2")["result"]["resource"]
            ["state"],
        "aborted"
    );
    // Unknown future generation is rejected too.
    let future = failed_invoke(
        &dir,
        None,
        "checkpoints.start",
        Some("f09-future-start"),
        &json!({"runId": "run-1", "generation": 4}),
        1,
    );
    assert_eq!(future["error"]["code"], "generation_mismatch");

    // The new generation resumes from checkpoint 1 and commits checkpoint 3.
    let resumed = ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-3"),
        &json!({"runId": "run-1", "generation": 2}),
    );
    assert_eq!(resumed["result"]["checkpointId"], 3);
    assert_eq!(resumed["result"]["generation"], 2);
    let (digest3, _) = {
        let digest = upload_state(&dir, "run-1", 2, 3, 150);
        prepare_source(&dir, "run-1", 2, 3, 150);
        prepare_operator(&dir, "run-1", 2, 3, &digest);
        let handle = prepare_sink(&dir, "run-1", 2, 3, "txn-3");
        assert_eq!(handle["handleId"], "run-1:3:out");
        let resolved = ok_invoke(
            &dir,
            "checkpoints.resolve",
            Some("f09-resolve-3"),
            &json!({"runId": "run-1", "generation": 2, "checkpointId": 3}),
        );
        assert_eq!(resolved["result"]["manifest"]["generation"], 2);
        assert_eq!(
            resolved["result"]["manifest"]["snapshots"][0]["digest"],
            digest
        );
        let acked = ok_invoke(
            &dir,
            "checkpoints.ackOutput",
            Some("f09-ack-3"),
            &json!({"runId": "run-1", "generation": 2, "handleId": "run-1:3:out", "outcome": "committed"}),
        );
        assert_eq!(acked["result"]["alreadyAcknowledged"], false);
        (digest, resolved["result"]["manifestDigest"].clone())
    };
    assert_ne!(digest3, digest1);
    let run = resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1");
    assert_eq!(run["result"]["resource"]["currentGeneration"], 2);
    assert_eq!(run["result"]["resource"]["lastCommittedCheckpoint"], 3);
    assert_eq!(run["result"]["resource"]["state"], "Ready");
    stop(wait_management(restarted));
}

#[test]
fn killed_process_after_decision_completes_pending_outputs_and_rejects_stale_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let server = start_cluster(&dir, false);
    let plan_id = publish_plan(&dir);
    ok_invoke(
        &dir,
        "checkpoints.open",
        Some("f09-open"),
        &open_input("run-1", &plan_id),
    );
    let (_digest1, _manifest_digest1) = commit_checkpoint(&dir, "run-1", 1, 1, 100, "txn-1");

    // Checkpoint 2: all participants prepared, then the process is killed
    // before the commit decision is recorded.
    ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-2"),
        &json!({"runId": "run-1", "generation": 1}),
    );
    let _digest2 = upload_state(&dir, "run-1", 1, 2, 250);
    prepare_source(&dir, "run-1", 1, 2, 250);
    prepare_operator(&dir, "run-1", 1, 2, &_digest2);
    let handle2 = prepare_sink(&dir, "run-1", 1, 2, "txn-2");
    assert_eq!(handle2["state"], "prepared");
    let prepared = resource_get(&dir, "coordinator.json", None, "checkpoint", "run-1@2");
    assert_eq!(prepared["result"]["resource"]["state"], "prepared");
    assert_eq!(prepared["result"]["resource"]["decision"], Value::Null);
    assert_eq!(
        prepared["result"]["resource"]["outputHandles"][0]["state"],
        "prepared"
    );
    kill_coordinator(server);

    let mut restarted = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let recovered = ok_invoke(
        &dir,
        "checkpoints.recover",
        Some("f09-recover-prepared"),
        &json!({"runId": "run-1"}),
    );
    let result = &recovered["result"];
    assert_eq!(result["action"], "rollback");
    assert_eq!(result["generation"], 2);
    assert_eq!(result["abortedCheckpointId"], 2);
    assert_eq!(result["pendingOutputs"], json!([]));
    assert_eq!(result["abortedHandles"].as_array().unwrap().len(), 1);
    assert_eq!(result["abortedHandles"][0]["handleId"], "run-1:2:out");
    assert_eq!(result["abortedHandles"][0]["state"], "aborted");
    assert_eq!(result["restore"]["checkpointId"], 1);
    assert_eq!(
        result["restore"]["positions"],
        json!([{"participantId": "src", "position": {"binlog": "mysql-bin.000010", "pos": 100}}])
    );
    // The aborted handle's output can never be committed, even in the new generation.
    let aborted_ack = failed_invoke(
        &dir,
        None,
        "checkpoints.ackOutput",
        Some("f09-ack-aborted"),
        &json!({"runId": "run-1", "generation": 2, "handleId": "run-1:2:out", "outcome": "committed"}),
        1,
    );
    assert_eq!(aborted_ack["error"]["code"], "handle_not_committable");
    // Old generation writes are fenced.
    let stale_prepare = failed_invoke(
        &dir,
        None,
        "checkpoints.prepare",
        Some("f09-stale-prepare-2"),
        &json!({"runId": "run-1", "generation": 1, "checkpointId": 2,
               "participantId": "src", "position": {"pos": 251}}),
        1,
    );
    assert_eq!(stale_prepare["error"]["code"], "stale_generation");

    // Checkpoint 3 (generation 2) resolves and commits, then the process dies
    // before the sink acknowledges the output handle.
    ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-3"),
        &json!({"runId": "run-1", "generation": 2}),
    );
    let digest3 = upload_state(&dir, "run-1", 2, 3, 350);
    prepare_source(&dir, "run-1", 2, 3, 350);
    prepare_operator(&dir, "run-1", 2, 3, &digest3);
    let handle3 = prepare_sink(&dir, "run-1", 2, 3, "txn-3");
    assert_eq!(handle3["handleId"], "run-1:3:out");
    let resolved = ok_invoke(
        &dir,
        "checkpoints.resolve",
        Some("f09-resolve-3"),
        &json!({"runId": "run-1", "generation": 2, "checkpointId": 3}),
    );
    assert_eq!(resolved["result"]["state"], "committed");
    assert_eq!(resolved["result"]["decision"], "commit");
    let manifest_digest3 = resolved["result"]["manifestDigest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        resolved["result"]["outputHandles"][0]["state"],
        "commit_pending"
    );
    kill_coordinator(restarted);

    restarted = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let recovered = ok_invoke(
        &dir,
        "checkpoints.recover",
        Some("f09-recover-committed"),
        &json!({"runId": "run-1"}),
    );
    let result = &recovered["result"];
    assert_eq!(result["previousGeneration"], 2);
    assert_eq!(result["generation"], 3);
    assert_eq!(result["action"], "commit_pending");
    assert_eq!(result["abortedCheckpointId"], Value::Null);
    assert_eq!(result["restore"]["checkpointId"], 3);
    assert_eq!(result["restore"]["manifestDigest"], manifest_digest3);
    assert_eq!(
        result["restore"]["positions"],
        json!([{"participantId": "src", "position": {"binlog": "mysql-bin.000010", "pos": 350}}])
    );
    assert_eq!(result["restore"]["snapshots"][0]["digest"], digest3);
    let pending = result["pendingOutputs"].as_array().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["handleId"], "run-1:3:out");
    assert_eq!(pending[0]["state"], "commit_pending");
    assert_eq!(
        result["restore"]["outputHandles"][0]["state"],
        "commit_pending"
    );
    assert_eq!(result["abortedHandles"], json!([]));
    let restored_state = resource_get(&dir, "coordinator.json", None, "snapshot", &digest3);
    assert_eq!(
        restored_state["result"]["resource"]["state"],
        state_snapshot(350, 350)
    );
    let run = resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1");
    assert_eq!(run["result"]["resource"]["state"], "Committing");
    assert_eq!(run["result"]["resource"]["pendingOutputHandles"], 1);

    // The old generation cannot resolve, start, or acknowledge. A retried
    // resolve from the current generation returns the existing decision.
    for (request_id, operation, input) in [
        (
            "f09-stale-start-3",
            "checkpoints.start",
            json!({"runId": "run-1", "generation": 2}),
        ),
        (
            "f09-stale-snapshot-3",
            "checkpoints.snapshot",
            json!({"runId": "run-1", "generation": 2, "checkpointId": 3,
                   "participantId": "agg", "state": state_snapshot(351, 351)}),
        ),
        (
            "f09-stale-resolve-3",
            "checkpoints.resolve",
            json!({"runId": "run-1", "generation": 2, "checkpointId": 3}),
        ),
        (
            "f09-stale-ack-3",
            "checkpoints.ackOutput",
            json!({"runId": "run-1", "generation": 2, "handleId": "run-1:3:out",
                   "outcome": "committed"}),
        ),
    ] {
        let rejected = failed_invoke(&dir, None, operation, Some(request_id), &input, 1);
        assert_eq!(rejected["error"]["code"], "stale_generation", "{operation}");
    }
    // The committed checkpoint remains persisted across the recovery restart.
    let committed = resource_get(&dir, "coordinator.json", None, "checkpoint", "run-1@3");
    assert_eq!(committed["result"]["resource"]["state"], "committed");
    assert_eq!(
        committed["result"]["resource"]["manifestDigest"],
        manifest_digest3
    );
    assert_eq!(
        committed["result"]["resource"]["outputHandles"][0]["state"],
        "commit_pending"
    );
    let blocked = failed_invoke(
        &dir,
        None,
        "checkpoints.start",
        Some("f09-start-blocked"),
        &json!({"runId": "run-1", "generation": 3}),
        1,
    );
    assert_eq!(blocked["error"]["code"], "outputs_pending");

    // The new generation completes the pending idempotent output commit.
    let acked = ok_invoke(
        &dir,
        "checkpoints.ackOutput",
        Some("f09-ack-3-generation-3"),
        &json!({"runId": "run-1", "generation": 3, "handleId": "run-1:3:out", "outcome": "committed"}),
    );
    assert_eq!(acked["result"]["state"], "committed");
    assert_eq!(acked["result"]["alreadyAcknowledged"], false);
    assert_eq!(acked["result"]["acknowledgedByGeneration"], 3);
    let repeated = ok_invoke(
        &dir,
        "checkpoints.ackOutput",
        Some("f09-ack-3-replay"),
        &json!({"runId": "run-1", "generation": 3, "handleId": "run-1:3:out", "outcome": "committed"}),
    );
    assert_eq!(repeated["result"]["state"], "committed");
    assert_eq!(repeated["result"]["alreadyAcknowledged"], true);
    let run = resource_get(&dir, "coordinator.json", None, "checkpointRun", "run-1");
    assert_eq!(run["result"]["resource"]["state"], "Ready");
    assert_eq!(run["result"]["resource"]["currentGeneration"], 3);
    assert_eq!(run["result"]["resource"]["lastCommittedCheckpoint"], 3);
    assert_eq!(run["result"]["resource"]["pendingOutputHandles"], 0);
    // After the pending output is acknowledged a new checkpoint can start.
    let next = ok_invoke(
        &dir,
        "checkpoints.start",
        Some("f09-start-4"),
        &json!({"runId": "run-1", "generation": 3}),
    );
    assert_eq!(next["result"]["checkpointId"], 4);
    stop(restarted);
}

#[test]
fn worker_rejects_checkpoint_operations_and_resources() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let server = start_cluster(&dir, false);
    let mut worker = Process::start(WORKER, &dir.join("worker-a.json"), true);
    wait_health(&mut worker, |value| value["registered"] == true);
    let caps = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    for operation in [
        "checkpoints.open",
        "checkpoints.start",
        "checkpoints.snapshot",
        "checkpoints.prepare",
        "checkpoints.resolve",
        "checkpoints.recover",
        "checkpoints.migrate",
        "checkpoints.ackOutput",
    ] {
        let spec = caps["result"]["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == operation)
            .unwrap();
        assert_eq!(spec["available"], false, "{operation}");
        assert_eq!(spec["unavailableReason"], "coordinator_only", "{operation}");
    }
    let (code, rejected) = run_cli(
        &dir,
        "worker-a.json",
        None,
        &[
            "invoke",
            "checkpoints.open",
            "--request-id",
            "f09-worker-open",
            "--json",
        ],
        Some(&open_input("run-1", "orders-f09@1")),
    );
    assert_eq!(code, 4, "{rejected}");
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "coordinator_only");
    assert_eq!(rejected["error"]["kind"], "unavailable");
    assert_eq!(rejected["error"]["retryable"], false);
    for kind in ["checkpointRun", "checkpoint", "snapshot"] {
        let (code, listed) = run_cli(
            &dir,
            "worker-a.json",
            None,
            &["resources", "list", kind, "--json"],
            None,
        );
        assert_eq!(code, 1, "{kind}: {listed}");
        assert_eq!(listed["error"]["code"], "resource_not_found", "{kind}");
    }
    worker.stop("shutdown");
    stop(server);
}
