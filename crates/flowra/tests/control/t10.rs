//! T10 integration coverage for the read-only plugin responsibility catalog.
//! Uses real Coordinator + Worker processes and the JSON management CLI. The
//! test installs the example WASM plugin, submits a real preview job, browses
//! the catalog and version detail, and verifies that all read paths leave the
//! published job pin, Worker registration and job count untouched.

use super::{Process, WORKER, start_cluster};
use serde_json::{Value, json};
use std::path::Path;
use std::process::{Command as ProcessCommand, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");
const NORMALIZE: &str = "org.flowra.example.normalize";
const KEY: &str = "org.flowra.example.normalize@0.1.0";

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
        use std::io::Write;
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

fn ok_cli(dir: &Path, identity: Option<&str>, args: &[&str], input: Option<&Value>) -> Value {
    let (code, value) = run_cli(dir, identity, args, input);
    assert_eq!(code, 0, "CLI failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn node_items(dir: &Path) -> Vec<Value> {
    ok_cli(dir, None, &["resources", "list", "node", "--json"], None)["result"]["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn wait_nodes(
    dir: &Path,
    predicate: impl Fn(&[Value]) -> bool,
    label: &str,
    timeout: Duration,
) -> Vec<Value> {
    let deadline = Instant::now() + timeout;
    loop {
        let items = node_items(dir);
        if predicate(&items) {
            return items;
        }
        assert!(
            Instant::now() < deadline,
            "{label} timed out; nodes={}",
            json!(items)
        );
        thread::sleep(Duration::from_millis(100));
    }
}

fn job_count(dir: &Path) -> usize {
    ok_cli(
        dir,
        None,
        &["resources", "list", "job", "--limit", "50", "--json"],
        None,
    )["result"]["items"]
        .as_array()
        .map_or(0, Vec::len)
}

fn wait_job_completed(dir: &Path, run_id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let status = ok_cli(
            dir,
            None,
            &["runs", "status", "--run-id", run_id, "--json"],
            None,
        );
        if status["result"]["state"] == "Completed" {
            return status["result"].clone();
        }
        assert!(
            Instant::now() < deadline,
            "preview job did not complete: {status}"
        );
        thread::sleep(Duration::from_millis(80));
    }
}

#[test]
fn plugin_catalog_references_digest_invariance_and_role_gates() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let coordinator = start_cluster(&dir, true);

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let installed = ok_cli(
        &dir,
        None,
        &[
            "invoke",
            "plugins.install",
            "--request-id",
            "t10-install-v1",
            "--json",
        ],
        Some(&json!({"path": root.join("examples/plugins/normalize")})),
    );
    let digest = installed["result"]["plugin"]["digest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(digest.len(), 64);
    ok_cli(
        &dir,
        None,
        &[
            "invoke",
            "plugins.install",
            "--request-id",
            "t10-install-v2",
            "--json",
        ],
        Some(&json!({"path": root.join("examples/plugins/normalize-v2")})),
    );

    let _worker = Process::start(WORKER, &dir.join("worker-a.json"), false);
    wait_nodes(
        &dir,
        |items| {
            items.iter().any(|item| {
                item["id"] == "worker-a"
                    && item["resources"]["plugins"]
                        .as_array()
                        .is_some_and(|plugins| {
                            plugins.iter().any(|plugin| {
                                plugin["id"] == NORMALIZE && plugin["version"] == "0.1.0"
                            })
                        })
            })
        },
        "worker-a registered normalize 0.1.0",
        Duration::from_secs(15),
    );

    // Submit and complete a real preview job pinned to 0.1.0.
    let preview = ok_cli(
        &dir,
        None,
        &[
            "invoke",
            "jobs.preview",
            "--request-id",
            "t10-preview",
            "--json",
        ],
        Some(&json!({
            "plugin": {"id": NORMALIZE, "version": "0.1.0"},
            "config": {"column": "name"},
            "input": {"records": [{"id": 1, "name": "  T10  "}]}
        })),
    );
    let job_id = preview["result"]["job_id"].as_str().unwrap().to_owned();
    let run_id = preview["result"]["run_id"].as_str().unwrap().to_owned();
    let completed = wait_job_completed(&dir, &run_id);
    assert_eq!(completed["plugin"]["digest"], digest);
    assert_eq!(completed["result"]["records"][0]["clean_name"], "T10");
    let before_job = ok_cli(
        &dir,
        None,
        &["resources", "get", "job", &job_id, "--json"],
        None,
    )["result"]["resource"]
        .clone();
    let before_count = job_count(&dir);

    // Full catalog: families aggregate Kafka by read/write/mirror and MySQL
    // exposes the legacy migration without silently upgrading old tasks.
    let catalog = ok_cli(
        &dir,
        None,
        &["invoke", "plugins.catalog", "--json"],
        Some(&json!({"pageSize": 200})),
    );
    let result = &catalog["result"];
    assert_eq!(result["schema"], "flowra.plugin-catalog@1");
    assert_eq!(result["pluginsAvailable"], true);
    assert_eq!(result["registry"]["workersAvailable"], true);
    let kafka = result["families"]
        .as_array()
        .unwrap()
        .iter()
        .find(|family| family["id"] == "kafka")
        .unwrap();
    let kafka_groups: Vec<&str> = kafka["capabilityGroups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["capability"].as_str().unwrap())
        .collect();
    assert_eq!(kafka_groups, ["read", "write_events", "mirror"]);
    assert!(
        kafka["policy"]
            .as_str()
            .unwrap()
            .contains("不能用镜像表替代事件输出")
    );
    let mysql = result["families"]
        .as_array()
        .unwrap()
        .iter()
        .find(|family| family["id"] == "mysql")
        .unwrap();
    assert!(mysql["policy"].as_str().unwrap().contains("不静默升级"));
    let normalize = result["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == NORMALIZE && item["version"] == "0.1.0")
        .unwrap();
    assert_eq!(normalize["installed"], true);
    assert_eq!(normalize["enabled"], true);
    assert_eq!(normalize["registered"], true);
    assert_eq!(normalize["schedulable"], true);
    assert_eq!(normalize["runtime"]["available"], true);
    // The preview job just completed; T12 may still be inside its short
    // release grace when this catalog snapshot is taken. Both states have
    // zero current references/loaded artifacts and must never be presented
    // as loaded code.
    assert!(["idle", "releasing"].contains(&normalize["runtime"]["state"].as_str().unwrap_or("")));
    assert_eq!(normalize["runtime"]["loadedArtifactCount"], 0);
    assert_eq!(normalize["runtime"]["activeReferences"], 0);
    assert_eq!(normalize["runtime"]["owner"], "T12");
    assert_eq!(normalize["entry"]["execution"], "wasm");
    let normalize_v2 = result["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == NORMALIZE && item["version"] == "0.2.0")
        .unwrap();
    assert_eq!(normalize_v2["installed"], true);
    assert_eq!(
        normalize_v2["deprecation"]["replacement"],
        format!("{NORMALIZE}@0.1.0")
    );

    // Filters and pagination use the same machine-readable catalog.
    let mirrors = ok_cli(
        &dir,
        None,
        &["invoke", "plugins.catalog", "--json"],
        Some(&json!({"capability": "mirror"})),
    );
    assert_eq!(mirrors["result"]["total"], 1);
    assert_eq!(
        mirrors["result"]["items"][0]["id"],
        "org.flowra.kafka.mirror"
    );
    let page = ok_cli(
        &dir,
        None,
        &["invoke", "plugins.catalog", "--json"],
        Some(&json!({"page": 1, "pageSize": 5})),
    );
    assert_eq!(page["result"]["items"].as_array().unwrap().len(), 5);
    assert_eq!(page["result"]["hasMore"], true);
    assert_eq!(page["result"]["nextCursor"], "5");
    let bad = run_cli(
        &dir,
        None,
        &["invoke", "plugins.catalog", "--json"],
        Some(&json!({"capability": "not-a-capability"})),
    );
    assert_ne!(bad.0, 0);
    assert_eq!(bad.1["error"]["code"], "invalid_filter");

    // Version detail exposes static responsibilities, artifact metadata,
    // permission/install boundary and real references.
    let detail = ok_cli(
        &dir,
        None,
        &["resources", "get", "plugin", KEY, "--json"],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(detail["id"], NORMALIZE);
    assert_eq!(detail["version"], "0.1.0");
    assert_eq!(detail["digest"], digest);
    assert_eq!(detail["status"]["installed"], true);
    assert_eq!(detail["status"]["enabled"], true);
    assert_eq!(detail["status"]["registered"], true);
    assert_eq!(detail["status"]["schedulable"], true);
    assert_eq!(detail["status"]["runtime"]["available"], true);
    assert!(
        ["idle", "releasing"]
            .contains(&detail["status"]["runtime"]["state"].as_str().unwrap_or(""))
    );
    assert_eq!(detail["status"]["runtime"]["loadedArtifactCount"], 0);
    assert_eq!(detail["status"]["runtime"]["activeReferences"], 0);
    assert_eq!(detail["runtime"]["owner"], "T12");
    assert_eq!(detail["signature"]["digest"], digest);
    assert_eq!(detail["signature"]["signed"], false);
    assert_eq!(detail["signature"]["signatureAvailable"], false);
    assert_eq!(detail["installSource"]["channel"], "directory");
    assert_eq!(detail["installSource"]["recorded"], true);
    assert_eq!(detail["installSource"]["pathAvailable"], false);
    assert_eq!(detail["compatibility"]["execution"], "wasm");
    assert_eq!(detail["compatibility"]["productionEligible"], false);
    assert_eq!(detail["actions"]["disable"]["allowed"], true);
    assert_eq!(detail["actions"]["enable"]["allowed"], false);
    // T11 introduced explicit version switching; with normalize 0.1.0 enabled
    // and 0.2.0 also installed, an enabled current version may switch.
    assert_eq!(detail["actions"]["switchVersion"]["allowed"], true);
    // T11 exposes the browser offline import entry to admins; the CLI default
    // identity is admin, so the install action is allowed.
    assert_eq!(detail["actions"]["install"]["allowed"], true);
    let referenced_job = detail["references"]["jobs"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|job| job["jobId"] == job_id)
        .expect("preview job reference");
    assert_eq!(referenced_job["digest"], digest);
    assert_eq!(referenced_job["state"], "Completed");
    assert!(
        detail["references"]["workers"]["online"]
            .as_array()
            .unwrap()
            .iter()
            .any(|worker| worker["id"] == "worker-a")
    );
    assert!(detail["references"]["jobs"]["available"] == true);
    assert!(
        detail["references"]["jobs"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|job| job["digest"] != digest || job["jobId"] == job_id)
    );

    // Read-only discovery changes neither the published job pin nor job count.
    let after_job = ok_cli(
        &dir,
        None,
        &["resources", "get", "job", &job_id, "--json"],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(before_job["plugin"], after_job["plugin"]);
    assert_eq!(before_job["plugin"]["digest"], digest);
    assert_eq!(before_job["state"], after_job["state"]);
    assert_eq!(before_job["assignments"], after_job["assignments"]);
    assert_eq!(before_count, job_count(&dir));

    // Viewer can read the catalog and detail, but cannot disable a version.
    let viewer_catalog = ok_cli(
        &dir,
        Some("viewer"),
        &["invoke", "plugins.catalog", "--json"],
        None,
    );
    assert_eq!(
        viewer_catalog["result"]["schema"],
        "flowra.plugin-catalog@1"
    );
    let viewer_detail = ok_cli(
        &dir,
        Some("viewer"),
        &["resources", "get", "plugin", KEY, "--json"],
        None,
    );
    assert_eq!(
        viewer_detail["result"]["resource"]["actions"]["disable"]["allowed"],
        false
    );
    let (code, denied) = run_cli(
        &dir,
        Some("viewer"),
        &[
            "invoke",
            "plugins.disable",
            "--request-id",
            "t10-viewer-disable",
            "--json",
        ],
        Some(&json!({"id": NORMALIZE, "version": "0.1.0"})),
    );
    assert_ne!(code, 0);
    assert_eq!(denied["error"]["code"], "permission_denied");
    let unchanged = ok_cli(
        &dir,
        None,
        &["resources", "get", "plugin", KEY, "--json"],
        None,
    );
    assert_eq!(unchanged["result"]["resource"]["enabled"], true);

    // Missing versions remain explicit resource_not_found.
    let (missing_code, missing) = run_cli(
        &dir,
        None,
        &[
            "resources",
            "get",
            "plugin",
            "org.example.missing@1.0.0",
            "--json",
        ],
        None,
    );
    assert_ne!(missing_code, 0);
    assert_eq!(missing["error"]["code"], "resource_not_found");

    let _ = coordinator;
}
