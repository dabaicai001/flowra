use super::{COORDINATOR, Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");

fn examples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/plugins")
}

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

fn install(dir: &Path, name: &str, request_id: &str) {
    let payload = json!({"path": examples().join(name)});
    let value = ok_invoke(dir, "plugins.install", Some(request_id), &payload);
    assert_eq!(value["result"]["created"], true, "{value}");
}

fn install_examples(dir: &Path) {
    install(dir, "normalize", "plan-install-normalize");
    install(dir, "synthetic-source", "plan-install-source");
}

fn base_plan() -> Value {
    json!({
        "taskId": "orders-pipeline",
        "name": "订单同步管道",
        "nodes": [
            {"id": "src", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"}, "config": {}, "position": {"x": 10, "y": 20}},
            {"id": "norm", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}, "position": {"x": 200, "y": 20}},
            {"id": "sum", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}, "position": {"x": 400, "y": 20}},
            {"id": "encode", "operator": {"id": "flowra.changelog-encode", "version": 1}, "config": {}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}}
        ],
        "edges": [
            {"from": "src", "to": "norm"},
            {"from": "norm", "to": "sum"},
            {"from": "sum", "to": "encode"},
            {"from": "encode", "to": "out"}
        ]
    })
}

fn plan_list(dir: &Path) -> Vec<Value> {
    let value = ok_cli(
        dir,
        "coordinator.json",
        None,
        &["resources", "list", "plan", "--limit", "200", "--json"],
        None,
    );
    value["result"]["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

#[test]
fn plan_catalog_and_builtin_contracts_are_discoverable() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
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
    for kind in ["operator", "plan"] {
        assert!(resources.contains(&kind), "missing resource {kind}");
    }
    let operations: Vec<&str> = result["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|operation| operation["id"].as_str())
        .collect();
    for id in ["plans.validate", "plans.publish", "plans.shards"] {
        assert!(operations.contains(&id), "missing operation {id}");
    }
    let operators = result["streamOperators"].as_array().unwrap();
    assert_eq!(operators.len(), 6);
    let sum = operators
        .iter()
        .find(|item| item["id"] == "flowra.keyed-sum")
        .unwrap();
    assert_eq!(sum["version"], 1);
    assert_eq!(sum["resourceId"], "flowra.keyed-sum@1");
    assert_eq!(sum["accepts"], json!(["append", "retract"]));
    assert_eq!(sum["produces"], "retract");
    assert_eq!(sum["stateful"], true);
    assert_eq!(sum["inputs"], 1);
    let window = operators
        .iter()
        .find(|item| item["id"] == "flowra.tumbling-window")
        .unwrap();
    assert_eq!(window["stateful"], true);
    assert_eq!(window["accepts"], json!(["append"]));
    assert_eq!(window["produces"], "append");
    let planner = &result["planningDefaults"];
    assert_eq!(planner["stateSchemaVersion"], 1);
    assert_eq!(planner["stateIdentityVersion"], 1);
    assert_eq!(planner["stateEncoding"], "flowra-state@1");
    assert_eq!(planner["keyEncodingVersion"], 1);
    assert_eq!(planner["sharding"]["algorithm"], "flowra-keygroup");
    assert_eq!(planner["sharding"]["version"], 1);
    assert_eq!(planner["sharding"]["keyGroups"], 128);
    assert_eq!(planner["sharding"]["units"], 1);
    assert_eq!(planner["limits"]["maxNodes"], 64);
    assert_eq!(planner["limits"]["maxEdges"], 128);
    assert_eq!(planner["limits"]["maxKeyGroups"], 1024);
    assert_eq!(planner["limits"]["maxUnits"], 8);
    assert_eq!(planner["limits"]["maxShardKeys"], 256);

    // Viewer discovers the same contracts; only publishing is denied by role.
    let viewer = ok_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(
        viewer["result"]["streamOperators"],
        result["streamOperators"]
    );
    for id in ["plans.validate", "plans.publish", "plans.shards"] {
        let operation = viewer["result"]["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == id)
            .unwrap();
        if id == "plans.publish" {
            assert_eq!(operation["mutating"], true);
            assert_eq!(operation["available"], false);
            assert_eq!(operation["unavailableReason"], "permission_denied");
        } else {
            assert_eq!(operation["mutating"], false);
            assert_eq!(operation["available"], true);
            assert_eq!(operation["confirmationRequired"], false);
        }
    }

    // Static operator catalogue supports listing, paging and direct reads.
    let listed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "operator", "--limit", "2", "--json"],
        None,
    );
    assert_eq!(listed["result"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(listed["result"]["hasMore"], true);
    assert_eq!(listed["result"]["nextCursor"], "2");
    let next = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "operator",
            "--limit",
            "10",
            "--cursor",
            listed["result"]["nextCursor"].as_str().unwrap(),
            "--json",
        ],
        None,
    );
    assert_eq!(next["result"]["items"].as_array().unwrap().len(), 4);
    assert_eq!(next["result"]["hasMore"], false);
    let detail = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "operator",
            "flowra.keyed-sum@1",
            "--json",
        ],
        None,
    );
    assert_eq!(detail["result"]["resource"]["id"], "flowra.keyed-sum");
    assert_eq!(detail["result"]["resource"]["stateful"], true);
    let (code, missing) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "operator",
            "flowra.keyed-sum@2",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 1);
    assert_eq!(missing["error"]["code"], "resource_not_found");
    let (code, invalid) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "operator", "flowra.keyed-sum", "--json"],
        None,
    );
    assert_eq!(code, 1);
    assert_eq!(invalid["error"]["code"], "resource_not_found");

    // No task version exists before a publish.
    let empty = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "plan", "--json"],
        None,
    );
    assert_eq!(empty["result"]["items"], json!([]));
    assert_eq!(empty["result"]["hasMore"], false);
    let (code, missing) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "plan", "orders-pipeline@1", "--json"],
        None,
    );
    assert_eq!(code, 1);
    assert_eq!(missing["error"]["code"], "resource_not_found");
    let (code, invalid_id) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "plan", "no-version-marker", "--json"],
        None,
    );
    assert_eq!(code, 2);
    assert_eq!(invalid_id["error"]["code"], "invalid_resource_id");

    // Read-only validation works for a viewer and does not publish.
    let small = json!({
        "taskId": "viewer-check",
        "nodes": [
            {"id": "src", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}}
        ],
        "edges": [{"from": "src", "to": "out"}]
    });
    let validated = ok_invoke(&dir, "plans.validate", None, &small);
    assert_eq!(validated["result"]["valid"], true);
    let (code, value) = invoke(&dir, Some("viewer"), "plans.validate", None, &small);
    assert_eq!(code, 0, "{value}");
    assert_eq!(value["result"]["valid"], true);
    assert_eq!(value["result"]["outputs"], json!([]));
    assert_eq!(plan_list(&dir).len(), 0);
    c.stop("shutdown");
}

#[test]
fn validate_reports_precise_pointer_paths_for_bad_graphs_and_modes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    install_examples(&dir);

    // A valid plugin pipeline validates without publishing anything.
    let valid = base_plan();
    let result = ok_invoke(&dir, "plans.validate", None, &valid);
    let plan = &result["result"];
    assert_eq!(plan["valid"], true);
    assert_eq!(plan["taskId"], "orders-pipeline");
    assert_eq!(plan["digest"].as_str().unwrap().len(), 64);
    assert_eq!(plan["stateIdentity"].as_str().unwrap().len(), 64);
    assert_eq!(plan["stateIdentityVersion"], 1);
    assert_eq!(plan["stateSchemaVersion"], 1);
    assert_eq!(plan["stateEncoding"], "flowra-state@1");
    assert_eq!(
        plan["sharding"],
        json!({"algorithm": "flowra-keygroup", "version": 1, "keyGroups": 128, "units": 1})
    );
    assert_eq!(
        plan["scheduling"]["algorithm"],
        json!({"id": "balanced", "version": "1"})
    );
    let nodes = plan["nodes"].as_array().unwrap();
    assert_eq!(
        nodes
            .iter()
            .map(|node| node["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["encode", "norm", "out", "src", "sum"]
    );
    let src = nodes.iter().find(|node| node["id"] == "src").unwrap();
    assert_eq!(src["kind"], "plugin");
    assert_eq!(src["stateId"], "orders-pipeline/src");
    assert_eq!(src["config"], json!({"count": 3, "prefix": "row"}));
    assert_eq!(src["accepts"], json!([]));
    assert_eq!(src["produces"], "append");
    assert_eq!(src["plugin"]["digest"].as_str().unwrap().len(), 64);
    let norm = nodes.iter().find(|node| node["id"] == "norm").unwrap();
    assert_eq!(
        norm["config"],
        json!({"column": "name", "output": "clean_name"})
    );
    assert_eq!(norm["accepts"], json!(["append"]));
    let sum = nodes.iter().find(|node| node["id"] == "sum").unwrap();
    assert_eq!(sum["kind"], "builtin");
    assert_eq!(
        sum["operator"],
        json!({"id": "flowra.keyed-sum", "version": 1})
    );
    assert_eq!(sum["accepts"], json!(["append", "retract"]));
    assert_eq!(sum["produces"], "retract");
    assert_eq!(sum["stateful"], true);
    assert_eq!(sum["plugin"], Value::Null);
    assert_eq!(plan["outputs"], json!([]));
    assert!(!plan.to_string().contains("position"));
    assert!(plan.get("planId").is_none());
    assert_eq!(plan_list(&dir).len(), 0, "validate must not publish");

    // Structural graph errors.
    let cycle = json!({
        "taskId": "bad",
        "nodes": [
            {"id": "a", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}},
            {"id": "b", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}}
        ],
        "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "a"}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &cycle, 2);
    assert_eq!(error["error"]["code"], "cycle_detected");
    assert_eq!(error["error"]["path"], "/edges");
    assert_eq!(error["error"]["kind"], "invalid");

    let self_loop = json!({
        "taskId": "bad",
        "nodes": [{"id": "a", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}}],
        "edges": [{"from": "a", "to": "a"}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &self_loop, 2);
    assert_eq!(error["error"]["code"], "cycle_detected");
    assert_eq!(error["error"]["path"], "/edges/0");

    let missing_config = json!({
        "taskId": "bad",
        "nodes": [
            {"id": "src", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"}, "config": {}},
            {"id": "norm", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {}}
        ],
        "edges": [{"from": "src", "to": "norm"}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &missing_config, 2);
    assert_eq!(error["error"]["code"], "required_field");
    assert_eq!(error["error"]["path"], "/nodes/1/config/column");

    let unknown_plugin = json!({
        "taskId": "bad",
        "nodes": [{"id": "src", "plugin": {"id": "org.flowra.example.absent", "version": "0.1.0"}}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &unknown_plugin, 1);
    assert_eq!(error["error"]["code"], "plugin_not_found");
    assert_eq!(error["error"]["path"], "/nodes/0/plugin");

    let bad_digest = json!({
        "taskId": "bad",
        "nodes": [{"id": "src", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0", "digest": "0000000000000000000000000000000000000000000000000000000000000000"}}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &bad_digest, 2);
    assert_eq!(error["error"]["code"], "plugin_digest_mismatch");
    assert_eq!(error["error"]["path"], "/nodes/0/plugin/digest");

    // Disabled plugin versions are rejected until re-enabled; no plan leaks out.
    let disabled = ok_invoke(
        &dir,
        "plugins.disable",
        Some("plan-disable-normalize"),
        &json!({"id": "org.flowra.example.normalize", "version": "0.1.0"}),
    );
    assert_eq!(disabled["result"]["enabled"], false);
    let error = failed_invoke(&dir, None, "plans.validate", None, &valid, 1);
    assert_eq!(error["error"]["code"], "plugin_disabled");
    assert_eq!(error["error"]["path"], "/nodes/1/plugin");
    let enabled = ok_invoke(
        &dir,
        "plugins.enable",
        Some("plan-enable-normalize"),
        &json!({"id": "org.flowra.example.normalize", "version": "0.1.0"}),
    );
    assert_eq!(enabled["result"]["enabled"], true);
    let restored = ok_invoke(&dir, "plans.validate", None, &valid);
    assert_eq!(restored["result"]["digest"], plan["digest"]);

    // Unsupported change modes are blocked at the offending edge.
    let retract_to_plugin = json!({
        "taskId": "bad-mode",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["order_id"]}},
            {"id": "norm", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}}
        ],
        "edges": [{"from": "orders", "to": "norm"}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &retract_to_plugin, 2);
    assert_eq!(error["error"]["code"], "unsupported_change_mode");
    assert_eq!(error["error"]["path"], "/edges/0");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("retract")
    );

    let retract_to_append_sink = json!({
        "taskId": "bad-mode",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["order_id"]}},
            {"id": "totals", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}}
        ],
        "edges": [{"from": "orders", "to": "totals"}, {"from": "totals", "to": "out"}]
    });
    let error = failed_invoke(
        &dir,
        None,
        "plans.validate",
        None,
        &retract_to_append_sink,
        2,
    );
    assert_eq!(error["error"]["code"], "unsupported_change_mode");
    assert_eq!(error["error"]["path"], "/edges/1");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("changelog-encode")
    );

    let upsert_to_sum = json!({
        "taskId": "bad-mode",
        "nodes": [
            {"id": "changes", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "upsert", "key": ["order_id"]}},
            {"id": "totals", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}}
        ],
        "edges": [{"from": "changes", "to": "totals"}]
    });
    let error = failed_invoke(&dir, None, "plans.validate", None, &upsert_to_sum, 2);
    assert_eq!(error["error"]["code"], "unsupported_change_mode");
    assert_eq!(error["error"]["path"], "/edges/0");

    // Explicit encoding makes the retracting aggregate publishable.
    let encoded = json!({
        "taskId": "good-mode",
        "nodes": [
            {"id": "orders", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "retract", "key": ["order_id"]}},
            {"id": "totals", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}},
            {"id": "log", "operator": {"id": "flowra.changelog-encode", "version": 1}, "config": {}},
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}}
        ],
        "edges": [
            {"from": "orders", "to": "totals"},
            {"from": "totals", "to": "log"},
            {"from": "log", "to": "out"}
        ]
    });
    let ok = ok_invoke(&dir, "plans.validate", None, &encoded);
    assert_eq!(ok["result"]["valid"], true);
    assert_eq!(
        ok["result"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == "orders")
            .unwrap()["produces"],
        "retract"
    );
    let error = failed_invoke(
        &dir,
        None,
        "plans.validate",
        None,
        &json!({
            "taskId": "bad",
            "scheduling": {"algorithm": {"id": "spread"}},
            "nodes": [{"id": "src", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}}]
        }),
        2,
    );
    assert_eq!(error["error"]["code"], "unsupported_algorithm");
    assert_eq!(error["error"]["path"], "/scheduling/algorithm");
    let error = failed_invoke(
        &dir,
        None,
        "plans.validate",
        None,
        &json!({
            "taskId": "bad",
            "sharding": {"keyGroups": 2, "units": 3},
            "nodes": [{"id": "src", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}}]
        }),
        2,
    );
    assert_eq!(error["error"]["code"], "invalid_sharding");
    assert_eq!(error["error"]["path"], "/sharding/units");
    let error = failed_invoke(
        &dir,
        None,
        "plans.shards",
        None,
        &json!({"keys": [{"order_id": 1}, {"order_id": 1.5}]}),
        2,
    );
    assert_eq!(error["error"]["code"], "invalid_key");
    assert_eq!(error["error"]["path"], "/keys/1");
    assert_eq!(
        plan_list(&dir).len(),
        0,
        "validation failures must not publish"
    );
    c.stop("shutdown");
}

#[test]
fn publish_pins_plugins_dedupes_and_ignores_layout() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    install_examples(&dir);
    let original = base_plan();

    // Dry-run validates and previews the next version without persisting it.
    let dry_payload = {
        let mut value = original.clone();
        value["taskId"] = json!("dry-task-2");
        value
    };
    let (code, dry) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "plans.publish",
            "--request-id",
            "plan-dry-run-2",
            "--dry-run",
            "--json",
        ],
        Some(&dry_payload),
    );
    assert_eq!(code, 0, "{dry}");
    assert_eq!(dry["result"]["dryRun"], true);
    assert_eq!(dry["result"]["preview"]["existing"], false);
    assert_eq!(dry["result"]["preview"]["planId"], "dry-task-2@1");
    assert_eq!(dry["result"]["preview"]["version"], 1);
    assert_eq!(
        dry["result"]["preview"]["plan"]["digest"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let listed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "plan",
            "--filter",
            "taskId=dry-task-2",
            "--json",
        ],
        None,
    );
    assert_eq!(
        listed["result"]["items"],
        json!([]),
        "dry-run must not persist"
    );

    // Real publish: version 1, pinned artifacts and normalized configuration.
    let published = ok_invoke(&dir, "plans.publish", Some("plan-pub-1"), &original);
    let first = &published["result"];
    assert_eq!(first["created"], true);
    assert_eq!(first["planId"], "orders-pipeline@1");
    assert_eq!(first["taskId"], "orders-pipeline");
    assert_eq!(first["version"], 1);
    assert_eq!(first["publishedBy"], "admin");
    assert!(first["publishedAtMs"].as_u64().is_some());
    let digest = first["digest"].as_str().unwrap().to_owned();
    let identity = first["stateIdentity"].as_str().unwrap().to_owned();
    assert_eq!(digest.len(), 64);
    assert_eq!(identity.len(), 64);
    let nodes = first["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 5);
    let state_ids: Vec<String> = nodes
        .iter()
        .map(|node| node["stateId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        state_ids,
        [
            "orders-pipeline/encode",
            "orders-pipeline/norm",
            "orders-pipeline/out",
            "orders-pipeline/src",
            "orders-pipeline/sum"
        ]
    );
    assert_eq!(
        nodes.iter().find(|node| node["id"] == "src").unwrap()["plugin"]["digest"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    assert!(!published.to_string().contains("position"));
    assert_eq!(
        plan_list(&dir).len(),
        1,
        "only the real publish is persisted"
    );

    // Replaying the same request id and content returns the original result.
    let replay = ok_invoke(&dir, "plans.publish", Some("plan-pub-1"), &original);
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["result"]["planId"], "orders-pipeline@1");
    assert_eq!(replay["result"]["version"], 1);
    // Same request id with different content conflicts and does not create a version.
    let mut conflicting = original.clone();
    conflicting["nodes"][2]["config"]["value"] = json!("total");
    let (code, conflict) = invoke(
        &dir,
        None,
        "plans.publish",
        Some("plan-pub-1"),
        &conflicting,
    );
    assert_eq!(code, 1, "{conflict}");
    assert_eq!(conflict["error"]["code"], "request_conflict");
    assert_eq!(plan_list(&dir).len(), 1);

    // Layout-only changes (positions, node order, edge order, display name)
    // and omitted vs explicit defaults are the same semantic version.
    let mut moved = original.clone();
    moved["name"] = json!("改名不应产生新版本");
    moved["nodes"].as_array_mut().unwrap().reverse();
    moved["nodes"][0]["position"] = json!({"x": 999.5, "y": -12.0});
    moved["edges"].as_array_mut().unwrap().reverse();
    for node in moved["nodes"].as_array_mut().unwrap() {
        if node["id"] == "src" {
            node["config"] = json!({"prefix": "row", "count": 3});
        }
        if node["id"] == "norm" {
            node["config"] = json!({"column": "name", "output": "clean_name"});
        }
        if node["id"] == "sum" {
            node["config"] = json!({"groupBy": "region", "value": "amount"});
        }
    }
    let moved_result = ok_invoke(&dir, "plans.publish", Some("plan-pub-2"), &moved);
    let unchanged = &moved_result["result"];
    assert_eq!(unchanged["created"], false);
    assert_eq!(unchanged["version"], 1);
    assert_eq!(unchanged["planId"], "orders-pipeline@1");
    assert_eq!(unchanged["digest"], digest);
    assert_eq!(unchanged["stateIdentity"], identity);
    assert_eq!(
        unchanged["name"], "订单同步管道",
        "stored version keeps its original display name"
    );
    assert_eq!(unchanged["publishedAtMs"], first["publishedAtMs"]);
    assert_eq!(unchanged["publishedBy"], "admin");
    assert_eq!(plan_list(&dir).len(), 1);

    // Validating the same content yields the same preview digest and does not publish.
    let validated = ok_invoke(&dir, "plans.validate", None, &moved);
    assert_eq!(validated["result"]["valid"], true);
    assert_eq!(validated["result"]["digest"], digest);
    assert_eq!(validated["result"]["stateIdentity"], identity);
    assert_eq!(plan_list(&dir).len(), 1);

    // A semantic configuration change creates version 2 with the same state
    // identity and stable state IDs.
    let mut semantic = original.clone();
    semantic["nodes"][2]["config"]["value"] = json!("total");
    let second = ok_invoke(&dir, "plans.publish", Some("plan-pub-3"), &semantic);
    let v2 = &second["result"];
    assert_eq!(v2["created"], true);
    assert_eq!(v2["version"], 2);
    assert_eq!(v2["planId"], "orders-pipeline@2");
    assert_ne!(v2["digest"], digest);
    assert_eq!(v2["stateIdentity"], identity);
    for (before, after) in nodes.iter().zip(v2["nodes"].as_array().unwrap()) {
        assert_eq!(before["stateId"], after["stateId"]);
    }
    // Version 1 stays immutable and readable.
    let old = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "plan", "orders-pipeline@1", "--json"],
        None,
    );
    let old_resource = &old["result"]["resource"];
    assert_eq!(old_resource["version"], 1);
    assert_eq!(old_resource["digest"], digest);
    assert_eq!(
        old_resource["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == "sum")
            .unwrap()["config"]["value"],
        "amount"
    );
    let new = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "plan", "orders-pipeline@2", "--json"],
        None,
    );
    assert_eq!(new["result"]["resource"]["digest"], v2["digest"]);
    assert_eq!(
        new["result"]["resource"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == "sum")
            .unwrap()["config"]["value"],
        "total"
    );
    assert!(new["result"]["resource"].get("created").is_none());

    // Scheduling is part of the task version; changing it creates version 3.
    let mut rescheduled = original.clone();
    rescheduled["scheduling"] =
        json!({"priority": "high", "algorithm": {"id": "spread", "version": "1"}});
    let third = ok_invoke(&dir, "plans.publish", Some("plan-pub-4"), &rescheduled);
    let v3 = &third["result"];
    assert_eq!(v3["created"], true);
    assert_eq!(v3["version"], 3);
    assert_eq!(v3["scheduling"]["priority"], "high");
    assert_eq!(
        v3["scheduling"]["algorithm"],
        json!({"id": "spread", "version": "1"})
    );
    assert_eq!(v3["scheduling"]["pool"], "default");
    assert_eq!(v3["sharding"]["keyGroups"], 128);
    assert_eq!(v3["stateIdentity"], identity);
    // Dry-run against an unchanged version reports existing=true without writing.
    let (code, existing_dry) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "plans.publish",
            "--request-id",
            "plan-dry-run-3",
            "--dry-run",
            "--json",
        ],
        Some(&rescheduled),
    );
    assert_eq!(code, 0, "{existing_dry}");
    assert_eq!(existing_dry["result"]["dryRun"], true);
    assert_eq!(existing_dry["result"]["preview"]["existing"], true);
    assert_eq!(
        existing_dry["result"]["preview"]["planId"],
        "orders-pipeline@3"
    );
    assert_eq!(existing_dry["result"]["preview"]["version"], 3);

    // Another task with the same graph gets its own digest and state identity.
    let mut other_task = original.clone();
    other_task["taskId"] = json!("another-task");
    let other = ok_invoke(&dir, "plans.publish", Some("plan-pub-other"), &other_task);
    assert_eq!(other["result"]["created"], true);
    assert_eq!(other["result"]["version"], 1);
    assert_ne!(other["result"]["digest"], digest);
    assert_ne!(other["result"]["stateIdentity"], identity);
    assert_eq!(
        other["result"]["nodes"][0]["stateId"],
        "another-task/encode"
    );

    // Invalid publish returns precise errors and leaves versions untouched.
    let mut broken = original.clone();
    broken["taskId"] = json!("broken-task");
    broken["nodes"][1]["config"] = json!({});
    let error = failed_invoke(&dir, None, "plans.publish", Some("plan-bad-1"), &broken, 2);
    assert_eq!(error["error"]["code"], "required_field");
    assert_eq!(error["error"]["path"], "/nodes/1/config/column");

    // Listing is newest-first per task, paginated, and filterable by taskId.
    let all = plan_list(&dir);
    let ours: Vec<&Value> = all
        .iter()
        .filter(|item| item["taskId"] == "orders-pipeline")
        .collect();
    assert_eq!(
        ours.iter()
            .map(|item| item["version"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [3, 2, 1]
    );
    for item in &ours {
        assert_eq!(item["nodeCount"], 5);
        assert!(
            item["digest"]
                .as_str()
                .is_some_and(|value| value.len() == 64)
        );
        assert!(item["nodes"].is_null(), "list items are summaries");
    }
    let page = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "plan",
            "--filter",
            "taskId=orders-pipeline",
            "--limit",
            "2",
            "--json",
        ],
        None,
    );
    let items = page["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["version"], 3);
    assert_eq!(items[1]["version"], 2);
    assert_eq!(page["result"]["hasMore"], true);
    assert_eq!(page["result"]["nextCursor"], "2");
    let cursor = page["result"]["nextCursor"].as_str().unwrap().to_owned();
    let tail = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "plan",
            "--filter",
            "taskId=orders-pipeline",
            "--limit",
            "2",
            "--cursor",
            &cursor,
            "--json",
        ],
        None,
    );
    assert_eq!(tail["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(tail["result"]["items"][0]["version"], 1);
    assert_eq!(tail["result"]["hasMore"], false);
    assert_eq!(tail["result"]["nextCursor"], Value::Null);
    // Unfiltered ordering: tasks ascending, newest version first within a task.
    let unfiltered = plan_list(&dir);
    let keys: Vec<(String, u64)> = unfiltered
        .iter()
        .map(|item| {
            (
                item["taskId"].as_str().unwrap().to_owned(),
                item["version"].as_u64().unwrap(),
            )
        })
        .collect();
    let mut expected = keys.clone();
    expected.sort_by(|left, right| left.0.cmp(&right.0).then(right.1.cmp(&left.1)));
    assert_eq!(keys, expected);
    // Viewer reads plans and versions, but cannot publish or dry-run.
    let viewer_read = ok_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["resources", "get", "plan", "orders-pipeline@2", "--json"],
        None,
    );
    assert_eq!(viewer_read["result"]["resource"]["version"], 2);
    let denied = failed_invoke(
        &dir,
        Some("viewer"),
        "plans.publish",
        Some("plan-viewer-1"),
        &original,
        3,
    );
    assert_eq!(denied["error"]["code"], "permission_denied");
    assert_eq!(plan_list(&dir).len(), all.len());
    c.stop("shutdown");
}

#[test]
fn draft_publish_versioning_permissions_and_restart_persistence() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    install_examples(&dir);

    let draft = json!({
        "id": "orders-draft",
        "name": "订单草稿",
        "scheduling": {
            "pool": "analytics",
            "placement": {"mode": "required", "workerIds": ["worker-a"], "labels": {"tier": "dev"}},
            "perUnit": {"slots": 1, "cpuMillis": 750, "memoryMiB": 512},
            "priority": "high",
            "algorithm": {"id": "spread", "version": "1"}
        },
        "nodes": [
            {"id": "source", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"}, "config": {"count": 5}, "position": {"x": 10, "y": 20}},
            {"id": "clean", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}, "position": {"x": 300, "y": 20}}
        ],
        "edges": [{"from": "source", "to": "clean"}]
    });
    let saved = ok_invoke(&dir, "drafts.save", Some("plan-draft-1"), &draft);
    assert_eq!(saved["result"]["revision"], 1);
    let published = ok_invoke(
        &dir,
        "plans.publish",
        Some("plan-from-draft-1"),
        &json!({"draftId": "orders-draft", "sharding": {"keyGroups": 32, "units": 2}}),
    );
    let first = &published["result"];
    assert_eq!(first["created"], true);
    assert_eq!(first["planId"], "orders-draft@1");
    assert_eq!(first["name"], "订单草稿");
    assert_eq!(first["scheduling"]["pool"], "analytics");
    assert_eq!(first["scheduling"]["priority"], "high");
    assert_eq!(
        first["scheduling"]["algorithm"],
        json!({"id": "spread", "version": "1"})
    );
    assert_eq!(first["scheduling"]["placement"]["mode"], "required");
    assert_eq!(first["scheduling"]["perUnit"]["cpuMillis"], 750);
    assert_eq!(
        first["sharding"],
        json!({"algorithm": "flowra-keygroup", "version": 1, "keyGroups": 32, "units": 2})
    );
    let nodes = first["nodes"].as_array().unwrap();
    assert_eq!(nodes[0]["id"], "clean");
    assert_eq!(nodes[0]["stateId"], "orders-draft/clean");
    assert_eq!(
        nodes[0]["config"],
        json!({"column": "name", "output": "clean_name"})
    );
    assert_eq!(nodes[1]["id"], "source");
    assert_eq!(nodes[1]["stateId"], "orders-draft/source");
    assert_eq!(nodes[1]["config"], json!({"count": 5, "prefix": "row"}));
    assert_eq!(
        first["outputs"],
        json!([{"node": "clean", "mode": "append"}])
    );
    let digest = first["digest"].as_str().unwrap().to_owned();
    let identity = first["stateIdentity"].as_str().unwrap().to_owned();

    // Drag the nodes: revision changes, semantic digest and state IDs do not.
    let mut moved = draft.clone();
    moved["nodes"][0]["position"] = json!({"x": 640.25, "y": -120.0});
    moved["nodes"][1]["position"] = json!({"x": 0.0, "y": 999.0});
    moved["expectedRevision"] = json!(1);
    let saved = ok_invoke(&dir, "drafts.save", Some("plan-draft-2"), &moved);
    assert_eq!(saved["result"]["revision"], 2);
    let moved_publish = ok_invoke(
        &dir,
        "plans.publish",
        Some("plan-from-draft-2"),
        &json!({"draftId": "orders-draft", "sharding": {"keyGroups": 32, "units": 2}}),
    );
    assert_eq!(moved_publish["result"]["created"], false);
    assert_eq!(moved_publish["result"]["version"], 1);
    assert_eq!(moved_publish["result"]["digest"], digest);
    assert_eq!(moved_publish["result"]["stateIdentity"], identity);
    assert_eq!(
        moved_publish["result"]["nodes"][0]["stateId"],
        "orders-draft/clean"
    );
    assert_eq!(
        moved_publish["result"]["nodes"][1]["stateId"],
        "orders-draft/source"
    );

    // A semantic draft edit creates version 2 but keeps state identity stable.
    let mut edited = draft.clone();
    edited["expectedRevision"] = json!(2);
    edited["nodes"][1]["config"] = json!({"column": "title"});
    let saved = ok_invoke(&dir, "drafts.save", Some("plan-draft-3"), &edited);
    assert_eq!(saved["result"]["revision"], 3);
    let next = ok_invoke(
        &dir,
        "plans.publish",
        Some("plan-from-draft-3"),
        &json!({"draftId": "orders-draft"}),
    );
    assert_eq!(next["result"]["created"], true);
    assert_eq!(next["result"]["version"], 2);
    assert_ne!(next["result"]["digest"], digest);
    assert_eq!(next["result"]["stateIdentity"], identity);
    assert_eq!(next["result"]["nodes"][0]["stateId"], "orders-draft/clean");
    // Default sharding applies when the publish request omits it.
    assert_eq!(next["result"]["sharding"]["keyGroups"], 128);
    assert_eq!(next["result"]["sharding"]["units"], 1);
    assert_eq!(next["result"]["scheduling"]["pool"], "analytics");

    // Missing draft and mixed draft/graph requests are rejected.
    let error = failed_invoke(
        &dir,
        None,
        "plans.publish",
        Some("plan-missing-draft"),
        &json!({"draftId": "absent"}),
        1,
    );
    assert_eq!(error["error"]["code"], "draft_not_found");
    assert_eq!(error["error"]["path"], "/draftId");
    let error = failed_invoke(
        &dir,
        None,
        "plans.validate",
        None,
        &json!({"draftId": "orders-draft", "nodes": []}),
        2,
    );
    assert_eq!(error["error"]["code"], "invalid_plan");
    assert_eq!(error["error"]["path"], "/nodes");

    // Viewer can validate a draft but cannot publish it.
    let viewer_ok = ok_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["invoke", "plans.validate", "--json"],
        Some(&json!({"draftId": "orders-draft"})),
    );
    assert_eq!(viewer_ok["result"]["valid"], true);
    assert_eq!(viewer_ok["result"]["taskId"], "orders-draft");
    let denied = failed_invoke(
        &dir,
        Some("viewer"),
        "plans.publish",
        Some("plan-viewer-draft"),
        &json!({"draftId": "orders-draft"}),
        3,
    );
    assert_eq!(denied["error"]["code"], "permission_denied");

    // Published versions survive a Coordinator restart; the store migrates
    // forward without rewriting the immutable records.
    let before = plan_list(&dir);
    assert_eq!(before.len(), 2);
    c.stop("shutdown");
    let restarted = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let after = plan_list(&dir);
    assert_eq!(after, before);
    let draft_read = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "plan", "orders-draft@1", "--json"],
        None,
    );
    assert_eq!(draft_read["result"]["resource"]["digest"], digest);
    assert_eq!(
        draft_read["result"]["resource"]["nodes"][0]["stateId"],
        "orders-draft/clean"
    );
    // After restart the latest digest is still recognized as idempotent.
    let again = ok_invoke(
        &dir,
        "plans.publish",
        Some("plan-from-draft-4"),
        &json!({"draftId": "orders-draft"}),
    );
    assert_eq!(again["result"]["created"], false);
    assert_eq!(again["result"]["version"], 2);
    restarted.stop("shutdown");
}

#[test]
fn shards_are_repeatable_and_machine_verifiable() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    let keys = json!([
        {"order_id": 1},
        {"order_id": 2},
        "order-1",
        1,
        "1",
        [1, 2],
        true,
        null
    ]);
    let request = json!({"keys": keys, "sharding": {"keyGroups": 64, "units": 4}});
    let first = ok_invoke(&dir, "plans.shards", None, &request);
    let result = &first["result"];
    assert_eq!(
        result["sharding"],
        json!({"algorithm": "flowra-keygroup", "version": 1, "keyGroups": 64, "units": 4})
    );
    let assignments = result["assignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 8);
    for (index, item) in assignments.iter().enumerate() {
        assert_eq!(item["index"], index);
        let key_group = item["keyGroup"].as_u64().unwrap();
        assert!(key_group < 64);
        assert_eq!(item["unit"], key_group / 16, "contiguous unit ranges");
    }
    // Distinct key values stay distinct: integers and strings never alias.
    assert_ne!(assignments[3]["keyGroup"], assignments[4]["keyGroup"]);

    // Repeated invocations are separate processes and return identical results.
    for _ in 0..3 {
        let again = ok_invoke(&dir, "plans.shards", None, &request);
        assert_eq!(again["result"], first["result"]);
    }
    // A viewer can compute the same preview.
    let viewer = ok_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["invoke", "plans.shards", "--json"],
        Some(&request),
    );
    assert_eq!(viewer["result"], first["result"]);

    // Parallelism changes ownership only; every key keeps its key group.
    let wider = ok_invoke(
        &dir,
        "plans.shards",
        None,
        &json!({"keys": keys, "sharding": {"keyGroups": 64, "units": 8}}),
    );
    for (narrow, wide) in assignments
        .iter()
        .zip(wider["result"]["assignments"].as_array().unwrap())
    {
        assert_eq!(narrow["keyGroup"], wide["keyGroup"]);
        let key_group = wide["keyGroup"].as_u64().unwrap();
        assert_eq!(wide["unit"], key_group / 8);
    }
    // Defaults apply when sharding is omitted: 128 key groups, one unit.
    let default = ok_invoke(&dir, "plans.shards", None, &json!({"keys": [1, "1"]}));
    assert_eq!(default["result"]["sharding"]["keyGroups"], 128);
    assert_eq!(default["result"]["sharding"]["units"], 1);
    assert_eq!(default["result"]["assignments"][0]["unit"], 0);
    assert_eq!(default["result"]["assignments"][1]["unit"], 0);

    let error = failed_invoke(&dir, None, "plans.shards", None, &json!({"keys": []}), 2);
    assert_eq!(error["error"]["code"], "invalid_input");
    assert_eq!(error["error"]["path"], "/keys");
    let error = failed_invoke(
        &dir,
        None,
        "plans.shards",
        None,
        &json!({"keys": [1, 1.5]}),
        2,
    );
    assert_eq!(error["error"]["code"], "invalid_key");
    assert_eq!(error["error"]["path"], "/keys/1");
    let error = failed_invoke(
        &dir,
        None,
        "plans.shards",
        None,
        &json!({"keys": [1], "sharding": {"keyGroups": 1, "units": 2}}),
        2,
    );
    assert_eq!(error["error"]["code"], "invalid_sharding");
    assert_eq!(error["error"]["path"], "/sharding/units");
    // Shard preview is read-only and publishes no task version.
    assert_eq!(plan_list(&dir).len(), 0);
    c.stop("shutdown");
}

#[test]
fn worker_has_no_planning_operations() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    let mut worker = Process::start(WORKER, &dir.join("worker-a.json"), true);
    wait_health(&mut worker, |value| value["registered"] == true);

    let caps = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    for id in ["plans.validate", "plans.publish", "plans.shards"] {
        let operation = caps["result"]["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == id)
            .unwrap();
        assert_eq!(operation["available"], false);
        assert_eq!(operation["unavailableReason"], "coordinator_only");
    }
    // Static operator contracts are readable on Workers; plan state is not.
    let operators = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["resources", "list", "operator", "--json"],
        None,
    );
    assert_eq!(operators["result"]["items"].as_array().unwrap().len(), 6);
    let (code, missing) = run_cli(
        &dir,
        "worker-a.json",
        None,
        &["resources", "list", "plan", "--json"],
        None,
    );
    assert_eq!(code, 1);
    assert_eq!(missing["error"]["code"], "resource_not_found");
    let (code, missing) = run_cli(
        &dir,
        "worker-a.json",
        None,
        &["resources", "get", "plan", "orders@1", "--json"],
        None,
    );
    assert_eq!(code, 1);
    assert_eq!(missing["error"]["code"], "resource_not_found");
    let (code, unavailable) = run_cli(
        &dir,
        "worker-a.json",
        None,
        &["invoke", "plans.validate", "--json"],
        Some(
            &json!({"taskId": "x", "nodes": [{"id": "src", "operator": {"id": "flowra.change-input", "version": 1}, "config": {"mode": "append"}}]}),
        ),
    );
    assert_eq!(code, 4, "{unavailable}");
    assert_eq!(unavailable["error"]["code"], "coordinator_only");
    assert_eq!(unavailable["error"]["kind"], "unavailable");
    assert_eq!(unavailable["error"]["retryable"], false);
    worker.stop("shutdown");
    c.stop("shutdown");
}
