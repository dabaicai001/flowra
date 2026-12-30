//! T07 integration coverage: complete located graph diagnostics, node-library
//! I/O metadata, optimistic draft revisions and immutable plan publishing.
//!
//! Uses the real Coordinator process and JSON management CLI (no in-process
//! shortcut); Worker previews and the Studio DOM are covered by
//! `studio-e2e/t07-canvas.mjs`.

use super::start_cluster;
use serde_json::{Value, json};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");
const SYNTHETIC: &str = "org.flowra.example.synthetic";
const NORMALIZE: &str = "org.flowra.example.normalize";

fn examples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/plugins")
}

fn run_cli(
    dir: &Path,
    identity: Option<&str>,
    args: &[&str],
    input: Option<&Value>,
) -> (i32, Value) {
    let mut command = ProcessCommand::new(CLI);
    command.arg("--config").arg(dir.join("coordinator.json"));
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

fn ok_cli(dir: &Path, args: &[&str], input: Option<&Value>) -> Value {
    let (code, value) = run_cli(dir, None, args, input);
    assert_eq!(code, 0, "CLI failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn invoke(
    dir: &Path,
    identity: Option<&str>,
    operation: &str,
    request_id: &str,
    input: &Value,
) -> (i32, Value) {
    run_cli(
        dir,
        identity,
        &["invoke", operation, "--request-id", request_id, "--json"],
        Some(input),
    )
}

fn ok_invoke(dir: &Path, operation: &str, request_id: &str, input: &Value) -> Value {
    let (code, value) = invoke(dir, None, operation, request_id, input);
    assert_eq!(code, 0, "{operation} failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn install(dir: &Path, name: &str, request_id: &str) -> Value {
    ok_invoke(
        dir,
        "plugins.install",
        request_id,
        &json!({"path": examples().join(name)}),
    )["result"]["plugin"]
        .clone()
}

fn scheduling() -> Value {
    json!({
        "pool": "analytics",
        "placement": {"mode": "required", "workerIds": ["worker-a"], "labels": {"tier": "dev"}},
        "perUnit": {"slots": 1, "cpuMillis": 750, "memoryMiB": 512},
        "priority": "high",
        "algorithm": {"id": "spread", "version": "1"}
    })
}

fn draft_payload(id: &str, name: &str, nodes: Value, edges: Value) -> Value {
    json!({
        "id": id,
        "name": name,
        "scheduling": scheduling(),
        "nodes": nodes,
        "edges": edges
    })
}

fn issue<'a>(result: &'a Value, code: &str) -> &'a Value {
    result["issues"]
        .as_array()
        .unwrap()
        .iter()
        .find(|issue| issue["code"] == code)
        .unwrap_or_else(|| panic!("missing issue {code}: {result}"))
}

#[test]
fn canvas_diagnostics_and_publish_are_authoritative() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let _coordinator = start_cluster(&dir, true);

    let normalize = install(&dir, "normalize", "t07-install-normalize");
    let normalize2 = install(&dir, "normalize-v2", "t07-install-normalize-v2");
    let synthetic = install(&dir, "synthetic-source", "t07-install-source");

    // Node-library metadata is derived from static manifests/forms only.
    let plugins = ok_cli(&dir, &["resources", "list", "plugin", "--json"], None);
    let items = plugins["result"]["items"].as_array().unwrap();
    let source_meta = items
        .iter()
        .find(|item| item["id"] == SYNTHETIC)
        .expect("synthetic source listed");
    assert_eq!(source_meta["io"]["inputs"], json!([]));
    assert_eq!(source_meta["io"]["outputs"], json!(["records"]));
    assert_eq!(source_meta["io"]["previewable"], true);
    assert_eq!(source_meta["io"]["planNode"], true);
    assert_eq!(source_meta["io"]["requiresUpstream"], false);
    assert!(
        source_meta["io"]["inputDescription"]
            .as_str()
            .unwrap()
            .contains("无")
    );
    assert!(
        source_meta["io"]["outputDescription"]
            .as_str()
            .unwrap()
            .contains("记录流")
    );
    let transform_meta = items
        .iter()
        .find(|item| item["id"] == NORMALIZE && item["version"] == "0.1.0")
        .expect("normalize listed");
    assert_eq!(transform_meta["io"]["inputs"], json!(["records"]));
    assert_eq!(transform_meta["io"]["outputs"], json!(["records"]));
    assert_eq!(transform_meta["io"]["previewable"], true);
    assert_eq!(transform_meta["io"]["planNode"], true);
    assert_eq!(transform_meta["io"]["requiresUpstream"], true);
    assert_eq!(transform_meta["io"]["acceptsChanges"], json!(["append"]));
    assert_eq!(transform_meta["io"]["producesChanges"], json!(["append"]));
    let fields = transform_meta["io"]["fields"].as_array().unwrap();
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0]["key"], "column");
    assert_eq!(fields[0]["component"], "column-select");
    assert_eq!(fields[0]["required"], true);
    assert_eq!(fields[1]["key"], "output");
    assert_eq!(fields[1]["default"], "clean_name");
    assert!(
        transform_meta["io"]["compatibility"]
            .as_str()
            .unwrap()
            .contains("1 路上游输入")
    );

    // A draft with several independent graph defects must report all of them,
    // each located to a node/edge/port/field with a concrete fix suggestion.
    let invalid = draft_payload(
        "t07-diag",
        "T07 diagnostics",
        json!([
            {"id": "src", "plugin": {"id": SYNTHETIC, "version": "0.1.0"}, "config": {"count": 3}},
            {"id": "a", "plugin": {"id": NORMALIZE, "version": "0.1.0"}, "config": {"column": "name"}},
            {"id": "b", "plugin": {"id": NORMALIZE, "version": "0.1.0"}, "config": {}},
            {"id": "orphan", "plugin": {"id": NORMALIZE, "version": "0.1.0"}, "config": {"column": "name"}},
            {"id": "ghost", "plugin": {"id": "org.flowra.test.t07-missing", "version": "0.9.9"}, "config": {"keep": true}}
        ]),
        json!([
            {"from": "src", "to": "a"},
            {"from": "a", "to": "b"},
            {"from": "b", "to": "a"},
            {"from": "a", "to": "src"}
        ]),
    );
    let saved = ok_invoke(&dir, "drafts.save", "t07-save-invalid", &invalid);
    assert_eq!(saved["result"]["revision"], 1);

    let diag = ok_invoke(
        &dir,
        "plans.diagnose",
        "t07-diagnose-invalid",
        &json!({"draftId": "t07-diag"}),
    );
    let result = &diag["result"];
    assert_eq!(result["valid"], false);
    let codes: Vec<&str> = result["issues"]
        .as_array()
        .unwrap()
        .iter()
        .map(|issue| issue["code"].as_str().unwrap())
        .collect();
    for expected in [
        "required_field",
        "plugin_not_found",
        "invalid_edge",
        "too_many_inputs",
        "missing_input",
        "cycle_detected",
    ] {
        assert!(
            codes.contains(&expected),
            "diagnose must report {expected}: {result}"
        );
    }
    let required = issue(result, "required_field");
    assert_eq!(required["nodeId"], "b");
    assert_eq!(required["path"], "/nodes/2/config/column");
    assert_eq!(required["port"], "config");
    assert_eq!(required["field"], "column");
    assert!(
        required["suggestion"]
            .as_str()
            .unwrap()
            .contains("右侧面板")
    );
    let dangling = issue(result, "missing_input");
    assert_eq!(dangling["nodeId"], "orphan");
    assert_eq!(dangling["path"], "/nodes/3");
    assert_eq!(dangling["port"], "in");
    assert!(
        dangling["suggestion"]
            .as_str()
            .unwrap()
            .contains("连一条输入")
    );
    let missing_plugin = issue(result, "plugin_not_found");
    assert_eq!(missing_plugin["nodeId"], "ghost");
    assert_eq!(missing_plugin["path"], "/nodes/4/plugin");
    assert!(
        missing_plugin["message"]
            .as_str()
            .unwrap()
            .contains("0.9.9")
    );
    assert!(
        missing_plugin["suggestion"]
            .as_str()
            .unwrap()
            .contains("安装并启用")
    );
    let direction = issue(result, "invalid_edge");
    assert_eq!(direction["nodeId"], "src");
    assert_eq!(direction["path"], "/edges/3/to");
    assert_eq!(direction["port"], "in");
    assert_eq!(direction["edge"], json!({"from": "a", "to": "src"}));
    let over = issue(result, "too_many_inputs");
    assert_eq!(over["nodeId"], "a");
    assert_eq!(over["port"], "in");
    let cycle = issue(result, "cycle_detected");
    assert!(cycle["cycle"].as_array().unwrap().len() >= 2);
    assert!(!cycle["edgeIndexes"].as_array().unwrap().is_empty());
    assert!(cycle["suggestion"].as_str().unwrap().contains("删除回路"));
    assert!(result["issues"].as_array().unwrap().iter().all(|item| {
        item["severity"] == "error"
            && item["suggestion"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
            && item["message"]
                .as_str()
                .is_some_and(|text| !text.is_empty())
    }));
    assert_eq!(result["summary"]["nodes"], 5);
    assert_eq!(result["summary"]["edges"], 4);
    assert_eq!(
        result["summary"]["errors"],
        result["issues"].as_array().unwrap().len()
    );
    assert!(
        result.get("plan").is_none(),
        "invalid graph must not return a plan"
    );

    // Diagnosing never mutates the draft, publishes a version or starts a job.
    let stored = ok_cli(
        &dir,
        &["resources", "get", "draft", "t07-diag", "--json"],
        None,
    );
    let stored = &stored["result"]["resource"];
    assert_eq!(stored["revision"], 1);
    assert_eq!(stored["nodes"].as_array().unwrap().len(), 5);
    assert_eq!(stored["edges"].as_array().unwrap().len(), 4);
    assert_eq!(stored["nodes"][2]["config"], json!({}));
    assert_eq!(
        stored["nodes"][4]["plugin"]["id"],
        "org.flowra.test.t07-missing"
    );
    assert_eq!(stored["nodes"][4]["config"], json!({"keep": true}));
    let plans = ok_cli(
        &dir,
        &[
            "resources",
            "list",
            "plan",
            "--filter",
            "taskId=t07-diag",
            "--json",
        ],
        None,
    );
    assert!(plans["result"]["items"].as_array().unwrap().is_empty());

    // Optimistic concurrency: a stale revision never overwrites newer edits.
    let valid_nodes = json!([
        {"id": "src", "plugin": {"id": SYNTHETIC, "version": "0.1.0"}, "config": {"count": 3}},
        {"id": "norm", "plugin": {"id": NORMALIZE, "version": "0.1.0"}, "config": {"column": "name", "output": "clean_v1"}, "position": {"x": 300, "y": 40}}
    ]);
    let valid_edges = json!([{"from": "src", "to": "norm"}]);
    let saved = ok_invoke(
        &dir,
        "drafts.save",
        "t07-save-valid",
        &json!({
            "id": "t07-diag",
            "name": "T07 fixed",
            "expectedRevision": 1,
            "scheduling": scheduling(),
            "nodes": valid_nodes,
            "edges": valid_edges
        }),
    );
    assert_eq!(saved["result"]["revision"], 2);
    let (code, stale) = invoke(
        &dir,
        None,
        "drafts.save",
        "t07-save-stale",
        &json!({
            "id": "t07-diag",
            "name": "stale overwrite",
            "expectedRevision": 1,
            "scheduling": scheduling(),
            "nodes": valid_nodes,
            "edges": valid_edges
        }),
    );
    assert_ne!(code, 0, "stale save must fail: {stale}");
    assert_eq!(stale["error"]["code"], "draft_conflict");
    let stored = ok_cli(
        &dir,
        &["resources", "get", "draft", "t07-diag", "--json"],
        None,
    );
    assert_eq!(stored["result"]["resource"]["revision"], 2);
    assert_eq!(stored["result"]["resource"]["name"], "T07 fixed");

    // A clean graph: diagnose returns the same canonical digest as validate.
    let diag = ok_invoke(
        &dir,
        "plans.diagnose",
        "t07-diagnose-valid",
        &json!({"draftId": "t07-diag"}),
    );
    let result = &diag["result"];
    assert_eq!(result["valid"], true, "{result}");
    assert!(result["issues"].as_array().unwrap().is_empty());
    let validated = ok_invoke(
        &dir,
        "plans.validate",
        "t07-validate-valid",
        &json!({"draftId": "t07-diag"}),
    );
    assert_eq!(validated["result"]["valid"], true);
    assert_eq!(result["plan"]["digest"], validated["result"]["digest"]);
    assert_eq!(
        result["plan"]["nodes"][0]["plugin"]["digest"],
        normalize["digest"]
    );
    let source_pin = result["plan"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["id"] == "src")
        .expect("source node in plan preview");
    assert_eq!(source_pin["plugin"]["digest"], synthetic["digest"]);
    let digest = result["plan"]["digest"].as_str().unwrap().to_owned();
    let identity = result["plan"]["stateIdentity"].as_str().unwrap().to_owned();

    // Publish v1: fixed plugin version and digest, draft revision untouched.
    let published = ok_invoke(
        &dir,
        "plans.publish",
        "t07-publish-v1",
        &json!({"draftId": "t07-diag"}),
    );
    assert_eq!(published["result"]["created"], true);
    assert_eq!(published["result"]["planId"], "t07-diag@1");
    assert_eq!(published["result"]["version"], 1);
    assert_eq!(published["result"]["digest"], digest.as_str());
    assert_eq!(published["result"]["stateIdentity"], identity.as_str());
    let stored = ok_cli(
        &dir,
        &["resources", "get", "draft", "t07-diag", "--json"],
        None,
    );
    assert_eq!(stored["result"]["resource"]["revision"], 2);
    let again = ok_invoke(
        &dir,
        "plans.publish",
        "t07-publish-v1-again",
        &json!({"draftId": "t07-diag"}),
    );
    assert_eq!(again["result"]["created"], false);
    assert_eq!(again["result"]["planId"], "t07-diag@1");
    assert_eq!(again["result"]["version"], 1);

    // Changing the draft to normalize@0.2.0 leaves v1 immutable and pins v2.
    let saved = ok_invoke(
        &dir,
        "drafts.save",
        "t07-save-v2",
        &json!({
            "id": "t07-diag",
            "name": "T07 fixed",
            "expectedRevision": 2,
            "scheduling": scheduling(),
            "nodes": [
                {"id": "src", "plugin": {"id": SYNTHETIC, "version": "0.1.0"}, "config": {"count": 3}},
                {"id": "norm", "plugin": {"id": NORMALIZE, "version": "0.2.0"}, "config": {"column": "name", "output": "clean_v2"}, "position": {"x": 300, "y": 40}}
            ],
            "edges": valid_edges
        }),
    );
    assert_eq!(saved["result"]["revision"], 3);
    let plan1 = ok_cli(
        &dir,
        &["resources", "get", "plan", "t07-diag@1", "--json"],
        None,
    );
    let plan1 = &plan1["result"]["resource"];
    assert_eq!(plan1["digest"], digest.as_str());
    let pinned = plan1["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["id"] == "norm")
        .unwrap();
    assert_eq!(pinned["plugin"]["version"], "0.1.0");
    assert_eq!(pinned["plugin"]["digest"], normalize["digest"]);

    let diag2 = ok_invoke(
        &dir,
        "plans.diagnose",
        "t07-diagnose-v2",
        &json!({"draftId": "t07-diag"}),
    );
    assert_eq!(diag2["result"]["valid"], true);
    let published2 = ok_invoke(
        &dir,
        "plans.publish",
        "t07-publish-v2",
        &json!({"draftId": "t07-diag"}),
    );
    assert_eq!(published2["result"]["created"], true);
    assert_eq!(published2["result"]["planId"], "t07-diag@2");
    assert_eq!(published2["result"]["version"], 2);
    assert_ne!(published2["result"]["digest"], digest.as_str());
    let plan2 = ok_cli(
        &dir,
        &["resources", "get", "plan", "t07-diag@2", "--json"],
        None,
    );
    let pinned2 = plan2["result"]["resource"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["id"] == "norm")
        .unwrap();
    assert_eq!(pinned2["plugin"]["version"], "0.2.0");
    assert_eq!(pinned2["plugin"]["digest"], normalize2["digest"]);
    let plan1_again = ok_cli(
        &dir,
        &["resources", "get", "plan", "t07-diag@1", "--json"],
        None,
    );
    assert_eq!(plan1_again["result"]["resource"]["digest"], digest.as_str());
    let list = ok_cli(
        &dir,
        &[
            "resources",
            "list",
            "plan",
            "--filter",
            "taskId=t07-diag",
            "--json",
        ],
        None,
    );
    assert_eq!(list["result"]["items"].as_array().unwrap().len(), 2);

    // Inline (unsaved) diagnosis shares the same compiler and never publishes.
    let empty = ok_invoke(
        &dir,
        "plans.diagnose",
        "t07-diagnose-empty",
        &json!({"taskId": "t07-empty", "name": "Empty", "nodes": [], "edges": []}),
    );
    assert_eq!(empty["result"]["valid"], false);
    let empty_codes: Vec<&str> = empty["result"]["issues"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["code"].as_str().unwrap())
        .collect();
    assert_eq!(empty_codes, vec!["empty_plan"]);
    assert!(
        empty["result"]["issues"][0]["suggestion"]
            .as_str()
            .unwrap()
            .contains("添加至少一个节点")
    );
}
