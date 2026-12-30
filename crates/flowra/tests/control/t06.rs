//! T06 integration coverage: reusable connections, controlled credential
//! references, real Worker probes, optimistic revisions, in-use deletion,
//! role gates and "no plaintext secret in storage/logs/audit/API".
//!
//! Uses real Coordinator + Worker processes, the example Rust native
//! source/sink plugins, and the real AES-256-GCM management vault.

use super::{Process, WORKER, package_binary};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const COORDINATOR: &str = env!("CARGO_BIN_EXE_flowra-coordinator");
const CLI: &str = env!("CARGO_BIN_EXE_flowra");
const SECRET_OLD: &str = "t06-old-very-secret-value-9f1c";
const SECRET_NEW: &str = "t06-new-very-secret-value-7d2a";
const SECRET_FACTORY: &str = "t06-create-very-secret-value-4b8e";

fn write_json(dir: &Path, name: &str, value: &Value) {
    fs::write(dir.join(name), serde_json::to_vec(value).unwrap()).unwrap();
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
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

fn denied_cli(
    dir: &Path,
    config: &str,
    identity: Option<&str>,
    args: &[&str],
    input: Option<&Value>,
) -> Value {
    let (code, value) = run_cli(dir, config, identity, args, input);
    assert_eq!(code, 3, "expected access denial: {value}");
    assert_eq!(value["ok"], false, "{value}");
    assert_eq!(value["error"]["code"], "permission_denied", "{value}");
    value
}

fn invoke(
    dir: &Path,
    config: &str,
    identity: Option<&str>,
    operation: &str,
    request_id: &str,
    input: &Value,
) -> (i32, Value) {
    run_cli(
        dir,
        config,
        identity,
        &["invoke", operation, "--request-id", request_id, "--json"],
        Some(input),
    )
}

fn ok_invoke(
    dir: &Path,
    config: &str,
    identity: Option<&str>,
    operation: &str,
    request_id: &str,
    input: &Value,
) -> Value {
    let (code, value) = invoke(dir, config, identity, operation, request_id, input);
    assert_eq!(code, 0, "{operation} failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn native_fixture(directory: &Path, folder: &str) -> PathBuf {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
        .join("plugins")
        .join(folder);
    fs::create_dir_all(directory).unwrap();
    fs::copy(source.join("plugin.toml"), directory.join("plugin.toml")).unwrap();
    fs::copy(source.join("schema.json"), directory.join("schema.json")).unwrap();
    let binary = if folder == "native-source" {
        "flowra-native-source"
    } else {
        "flowra-native-sink"
    };
    let package = if folder == "native-source" {
        "flowra-example-native-source"
    } else {
        "flowra-example-native-sink"
    };
    let executable = package_binary(package, binary, "--bin");
    fs::copy(executable, directory.join("plugin.bin")).unwrap();
    directory.to_owned()
}

fn security(args: &[&str], input: Option<&str>) -> (i32, String) {
    let mut command = ProcessCommand::new(CLI);
    command
        .arg("security")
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
            .write_all(input.as_bytes())
            .unwrap();
    }
    let output = child.wait_with_output().unwrap();
    (
        output.status.code().unwrap_or(-1),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

fn wait_nodes(
    dir: &Path,
    predicate: impl Fn(&[Value]) -> bool,
    label: &str,
    timeout: Duration,
) -> Vec<Value> {
    let deadline = Instant::now() + timeout;
    loop {
        let items = ok_cli(
            dir,
            "coordinator.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        )["result"]["items"]
            .as_array()
            .cloned()
            .unwrap_or_default();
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

fn test_until_settled(dir: &Path, id: &str, label: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (code, value) = invoke(
            dir,
            "coordinator.json",
            None,
            "connections.test",
            &format!("t06-test-{id}-{label}"),
            &json!({"id": id}),
        );
        if code == 0 && value["ok"] == true {
            let test = value["result"]["lastTest"].clone();
            if test["state"] != "pending" {
                return value["result"].clone();
            }
        }
        let detail = ok_cli(
            dir,
            "coordinator.json",
            None,
            &["resources", "get", "connection", id, "--json"],
            None,
        )["result"]["resource"]
            .clone();
        if detail["lastTest"]["state"] != "pending" && detail["lastTest"].is_object() {
            return detail;
        }
        assert!(
            Instant::now() < deadline,
            "{label}: connection test did not settle: {detail}"
        );
        thread::sleep(Duration::from_millis(120));
    }
}

#[test]
fn connections_lifecycle_real_probe_secret_boundaries_and_permissions() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    // Start from the standard disposable cluster, then add the management
    // vault and designer/operator identities before the Coordinator opens.
    super::support::generate(&dir, 0, true).unwrap();
    fs::write(dir.join("designer.token"), "d".repeat(64)).unwrap();
    fs::write(dir.join("operator.token"), "o".repeat(64)).unwrap();
    let mut coordinator = read_json(&dir.join("coordinator.json"));
    coordinator["management"]["vault"] = json!("vault.json");
    coordinator["management"]["vaultKeyFile"] = json!("master.key");
    coordinator["management"]["identities"]["designer"] =
        json!({"role": "designer", "tokenFile": "designer.token"});
    coordinator["management"]["identities"]["operator"] =
        json!({"role": "operator", "tokenFile": "operator.token"});
    write_json(&dir, "coordinator.json", &coordinator);

    let vault = dir.join("vault.json");
    let key = dir.join("master.key");
    let (code, output) = security(&["vault-keygen", key.to_str().unwrap()], None);
    assert_eq!(code, 0, "vault-keygen failed: {output}");
    let (code, output) = security(
        &[
            "vault-init",
            vault.to_str().unwrap(),
            "--key-file",
            key.to_str().unwrap(),
        ],
        None,
    );
    assert_eq!(code, 0, "vault-init failed: {output}");

    let coordinator_process = Process::start(COORDINATOR, &dir.join("coordinator.json"), false);
    for node in ["coordinator", "worker-a", "worker-b"] {
        let file = dir.join(format!("{node}.json"));
        let mut config = read_json(&file);
        config["control"]["address"] = json!(
            coordinator_process
                .address
                .as_ref()
                .expect("coordinator control address")
        );
        write_json(&dir, &format!("{node}.json"), &config);
    }

    // Install the example Rust native source/sink and grant both Workers.
    let packages = tmp.path().join("packages");
    let source_pkg = native_fixture(&packages.join("native-source"), "native-source");
    let sink_pkg = native_fixture(&packages.join("native-sink"), "native-sink");
    let source = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "plugins.install",
        "t06-install-source",
        &json!({"path": source_pkg}),
    );
    let sink = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "plugins.install",
        "t06-install-sink",
        &json!({"path": sink_pkg}),
    );
    let source_digest = source["result"]["plugin"]["digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let sink_digest = sink["result"]["plugin"]["digest"]
        .as_str()
        .unwrap()
        .to_owned();
    let platform = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    write_json(
        &dir,
        "native-policy.json",
        &json!([
            {"artifact":{"id":"org.flowra.example.native-source","version":"0.1.0","digest":source_digest},"permission":"rust-source-v1","platform":platform},
            {"artifact":{"id":"org.flowra.example.native-sink","version":"0.1.0","digest":sink_digest},"permission":"rust-sink-v1","platform":platform}
        ]),
    );
    for worker in ["worker-a", "worker-b"] {
        let file = dir.join(format!("{worker}.json"));
        let mut config = read_json(&file);
        config["control"]["native_policy"] = json!("native-policy.json");
        write_json(&dir, &format!("{worker}.json"), &config);
    }
    let worker_a = Process::start(WORKER, &dir.join("worker-a.json"), false);
    let worker_b = Process::start(WORKER, &dir.join("worker-b.json"), false);
    wait_nodes(
        &dir,
        |items| {
            items.len() == 2
                && items.iter().all(|item| {
                    item["resources"]["plugins"]
                        .as_array()
                        .is_some_and(|plugins| plugins.len() == 2)
                })
        },
        "workers registered with both native plugins",
        Duration::from_secs(30),
    );

    // 1. Create a vault-backed source connection. The plaintext secret must
    // never enter the record, SQLite, vault ciphertext, audit or API output.
    let created = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-save-source",
        &json!({
            "id": "conn-t06-source",
            "name": "T06 订单库（只读）",
            "side": "source",
            "plugin": {"id": "org.flowra.example.native-source", "version": "0.1.0"},
            "config": {"rows": 6, "prefix": "t06rows"},
            "credential": {"mode": "vault", "secret": SECRET_FACTORY}
        }),
    );
    let source_conn = created["result"].clone();
    assert_eq!(source_conn["revision"], 1);
    assert_eq!(source_conn["category"], "示例数据");
    assert_eq!(source_conn["credential"]["mode"], "vault");
    assert_eq!(
        source_conn["credential"]["ref"],
        "connection.conn-t06-source"
    );
    assert_eq!(source_conn["credential"]["version"], 1);
    assert_eq!(source_conn["actions"]["rotate"], true);
    assert_eq!(source_conn["references"], json!([]));
    let created_text = created.to_string();
    assert!(
        !created_text.contains(SECRET_FACTORY),
        "save response leaked secret: {created_text}"
    );

    // 2. Real Worker probe: returns a real worker id and timestamp.
    let tested = test_until_settled(&dir, "conn-t06-source", "source");
    let test = tested["lastTest"].clone();
    assert_eq!(test["state"], "ok", "{test}");
    assert_eq!(test["operation"], "discover");
    let worker_id = test["workerId"]
        .as_str()
        .expect("real worker id")
        .to_owned();
    assert!(
        ["worker-a", "worker-b"].contains(&worker_id.as_str()),
        "unexpected worker: {worker_id}"
    );
    let tested_at = test["testedAtMs"].as_u64().expect("real testedAtMs");
    assert!(tested_at > 0);
    assert_eq!(test["result"]["schemaCount"], 4);
    assert_eq!(test["summary"], "连接成功：读取到 4 个字段");
    assert!(tested["eligibleWorkers"].as_array().unwrap().len() == 2);
    let related = tested["relatedWorkers"].as_array().unwrap();
    assert!(
        related
            .iter()
            .any(|item| item["id"] == worker_id.as_str() && item["lastTest"] == true)
    );
    let tested_text = tested.to_string();
    assert!(
        !tested_text.contains(SECRET_FACTORY),
        "probe response leaked secret"
    );

    // 3. Create a worker-alias sink connection; only the alias name is stored.
    let sink_conn = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-save-sink",
        &json!({
            "id": "conn-t06-sink",
            "name": "T06 订单目标（写入）",
            "side": "sink",
            "plugin": {"id": "org.flowra.example.native-sink", "version": "0.1.0"},
            "config": {"behavior": "normal"},
            "credential": {"mode": "worker-alias", "alias": "worker.t06.orders"}
        }),
    )["result"]
        .clone();
    assert_eq!(sink_conn["credential"]["mode"], "worker-alias");
    assert_eq!(sink_conn["credential"]["ref"], "worker.t06.orders");
    let sink_tested = test_until_settled(&dir, "conn-t06-sink", "sink");
    assert_eq!(sink_tested["lastTest"]["state"], "ok", "{sink_tested}");
    assert_eq!(sink_tested["lastTest"]["operation"], "test");
    assert_eq!(sink_tested["lastTest"]["result"]["sink"]["connected"], true);
    assert_eq!(
        sink_tested["lastTest"]["result"]["sink"]["tableExists"],
        true
    );

    // 4. Sensitive fields/values in config and invalid credential modes are
    // rejected with field paths, preserving the stored record.
    let (code, rejected) = invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-save-secret-config",
        &json!({
            "id": "conn-t06-source",
            "name": "T06 订单库（只读）",
            "side": "source",
            "plugin": {"id": "org.flowra.example.native-source", "version": "0.1.0"},
            "config": {"rows": 6, "password": "must-not-store"},
            "expectedRevision": 1
        }),
    );
    assert_eq!(code, 2, "{rejected}");
    assert_eq!(
        rejected["error"]["code"], "sensitive_field_rejected",
        "{rejected}"
    );
    assert_eq!(rejected["error"]["path"], "/config/password");
    let unchanged = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "connection",
            "conn-t06-source",
            "--json",
        ],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(unchanged["revision"], 1);
    assert_eq!(unchanged["lastTest"]["state"], "ok");

    // 5. Optimistic concurrency: stale editor cannot overwrite the new state.
    let updated = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-update-source",
        &json!({
            "id": "conn-t06-source",
            "name": "T06 订单库（只读）",
            "config": {"rows": 8, "prefix": "t06rows"},
            "expectedRevision": 1
        }),
    )["result"]
        .clone();
    assert_eq!(updated["revision"], 2);
    assert_eq!(
        updated["lastTest"],
        Value::Null,
        "config change must clear stale test"
    );
    let (code, stale) = invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-update-source-stale",
        &json!({
            "id": "conn-t06-source",
            "name": "T06 订单库（只读）",
            "config": {"rows": 99},
            "expectedRevision": 1
        }),
    );
    assert_eq!(code, 1, "{stale}");
    assert_eq!(stale["error"]["code"], "connection_revision_conflict");
    let after_stale = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "connection",
            "conn-t06-source",
            "--json",
        ],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(after_stale["revision"], 2);
    assert_eq!(after_stale["config"]["rows"], 8);

    // 6. Bind both connections to a real sync draft; references become
    // queryable from the connection and from the sync record.
    let sync = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "syncs.save",
        "t06-sync-save",
        &json!({
            "syncId": "t06orders",
            "name": "T06 首个同步任务",
            "workerId": "worker-a",
            "connections": {"source": "conn-t06-source", "target": "conn-t06-sink"}
        }),
    )["result"]
        .clone();
    assert_eq!(
        sync["source"]["plugin"]["id"],
        "org.flowra.example.native-source"
    );
    assert_eq!(
        sync["target"]["plugin"]["id"],
        "org.flowra.example.native-sink"
    );
    assert_eq!(sync["source"]["config"]["rows"], 8);
    assert_eq!(sync["connections"]["source"]["id"], "conn-t06-source");
    assert_eq!(sync["connections"]["source"]["revision"], 2);
    assert_eq!(sync["connections"]["target"]["id"], "conn-t06-sink");
    assert_eq!(sync["connections"]["target"]["revision"], 1);
    let sync_text = sync.to_string();
    assert!(!sync_text.contains(SECRET_FACTORY));
    assert!(
        !sync_text.contains("worker.t06.orders")
            || sync["connections"]["target"]["id"] == "conn-t06-sink"
    );

    let referenced = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "connection",
            "conn-t06-source",
            "--json",
        ],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(referenced["referenceCount"], 1);
    let reference = &referenced["references"][0];
    assert_eq!(reference["syncId"], "t06orders");
    assert_eq!(reference["role"], "source");
    assert_eq!(reference["workerId"], "worker-a");
    assert_eq!(reference["connectionRevision"], 2);
    assert_eq!(reference["stale"], false);
    assert_eq!(reference["group"], false);
    assert!(
        referenced["relatedWorkers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == "worker-a" && item["taskCount"] == 1)
    );

    // 7. Delete preview rejects an in-use connection. A confirmed delete with
    // a token obtained before the reference is also blocked at execution.
    let (code, in_use) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "connections.delete", "--dry-run", "--json"],
        Some(&json!({"id": "conn-t06-sink", "expectedRevision": 1})),
    );
    assert_eq!(code, 1, "{in_use}");
    assert_eq!(in_use["error"]["code"], "connection_in_use", "{in_use}");
    assert!(
        in_use["error"]["message"]
            .as_str()
            .unwrap()
            .contains("1 处任务")
    );

    // Fresh unused connection: get a confirmation token, then reference it
    // before executing the confirmed delete. The delete must still be blocked.
    let extra = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-save-extra",
        &json!({
            "id": "conn-t06-extra",
            "name": "T06 临时连接",
            "side": "source",
            "plugin": {"id": "org.flowra.example.native-source", "version": "0.1.0"},
            "config": {"rows": 1},
            "credential": {"mode": "none"}
        }),
    )["result"]
        .clone();
    assert_eq!(extra["revision"], 1);
    let preview = ok_invoke_preview_delete(&dir, "conn-t06-extra", 1);
    let token = preview["confirmation"]["token"]
        .as_str()
        .expect("confirmation token")
        .to_owned();
    let (code, late) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "connections.delete",
            "--request-id",
            "t06-delete-late",
            "--json",
        ],
        Some(&json!({"id": "conn-t06-extra", "expectedRevision": 1})),
    );
    assert_eq!(code, 3, "confirmation must be required: {late}");
    assert_eq!(late["error"]["code"], "confirmation_required");
    let _ = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "syncs.save",
        "t06-sync-extra",
        &json!({
            "syncId": "t06extra",
            "name": "T06 引用临时连接",
            "workerId": "worker-a",
            "connections": {"source": "conn-t06-extra"}
        }),
    );
    let (code, blocked) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "connections.delete",
            "--request-id",
            "t06-delete-blocked",
            "--json",
            "--confirm",
            &token,
        ],
        Some(&json!({"id": "conn-t06-extra", "expectedRevision": 1})),
    );
    assert_eq!(code, 1, "{blocked}");
    assert_eq!(blocked["error"]["code"], "connection_in_use", "{blocked}");
    let still_there = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "connection", "conn-t06-extra", "--json"],
        None,
    );
    assert_eq!(still_there["result"]["resource"]["revision"], 1);

    // 8. Rotate the vault secret with dry-run confirmation. A valid preview
    // token is invalidated by a concurrent save before execution: the failed
    // rotation must keep the old secret and the newer record revision.
    let (code, rotate_preview) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "connections.rotate", "--dry-run", "--json"],
        Some(&json!({"id": "conn-t06-source", "expectedRevision": 2, "secret": SECRET_NEW})),
    );
    assert_eq!(code, 0, "{rotate_preview}");
    let preview_text = rotate_preview.to_string();
    assert!(!preview_text.contains(SECRET_OLD));
    assert!(!preview_text.contains(SECRET_NEW));
    assert!(!preview_text.contains(SECRET_FACTORY));
    assert_eq!(rotate_preview["result"]["preview"]["nextRevision"], 3);
    let token = rotate_preview["result"]["confirmation"]["token"]
        .as_str()
        .expect("rotate confirmation token")
        .to_owned();
    let concurrent = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-update-source-concurrent",
        &json!({
            "id": "conn-t06-source",
            "name": "T06 订单库（只读）",
            "config": {"rows": 9, "prefix": "t06rows"},
            "expectedRevision": 2
        }),
    )["result"]
        .clone();
    assert_eq!(concurrent["revision"], 3);
    let (code, failed_rotate) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "connections.rotate",
            "--request-id",
            "t06-rotate-conflict",
            "--json",
            "--confirm",
            &token,
        ],
        Some(&json!({"id": "conn-t06-source", "expectedRevision": 2, "secret": SECRET_NEW})),
    );
    assert_eq!(code, 1, "{failed_rotate}");
    assert_eq!(
        failed_rotate["error"]["code"],
        "connection_revision_conflict"
    );
    let old_export = tmp.path().join("old-after-failed-rotate.secret");
    let (code, output) = security(
        &[
            "vault-export",
            vault.to_str().unwrap(),
            "--key-file",
            key.to_str().unwrap(),
            "--name",
            "connection.conn-t06-source",
            "--output",
            old_export.to_str().unwrap(),
        ],
        None,
    );
    assert_eq!(code, 0, "vault-export failed: {output}");
    assert_eq!(
        fs::read_to_string(&old_export)
            .unwrap()
            .trim_end_matches(['\n', '\r']),
        SECRET_FACTORY,
        "failed rotation must keep the previous secret"
    );
    let still_revision_3 = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "connection",
            "conn-t06-source",
            "--json",
        ],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(still_revision_3["revision"], 3);
    assert_eq!(still_revision_3["credential"]["version"], 1);

    // Now a fresh preview at revision 3 succeeds; no secret is echoed.
    let (code, rotate_preview) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "connections.rotate", "--dry-run", "--json"],
        Some(&json!({"id": "conn-t06-source", "expectedRevision": 3, "secret": SECRET_NEW})),
    );
    assert_eq!(code, 0, "{rotate_preview}");
    let preview_text = rotate_preview.to_string();
    assert!(!preview_text.contains(SECRET_OLD));
    assert!(!preview_text.contains(SECRET_NEW));
    assert!(!preview_text.contains(SECRET_FACTORY));
    assert_eq!(rotate_preview["result"]["preview"]["nextRevision"], 4);
    let token = rotate_preview["result"]["confirmation"]["token"]
        .as_str()
        .expect("rotate confirmation token")
        .to_owned();
    let rotated = ok_invoke_confirm(
        &dir,
        "connections.rotate",
        "t06-rotate-source",
        &token,
        &json!({"id": "conn-t06-source", "expectedRevision": 3, "secret": SECRET_NEW}),
    );
    let rotated_conn = rotated["result"].clone();
    assert_eq!(rotated_conn["revision"], 4);
    assert_eq!(rotated_conn["credential"]["version"], 2);
    assert_eq!(rotated_conn["lastTest"], Value::Null);
    assert_eq!(rotated_conn["references"][0]["stale"], true);
    assert_eq!(rotated_conn["references"][0]["connectionRevision"], 2);
    assert!(!rotated.to_string().contains(SECRET_NEW));
    assert!(!rotated.to_string().contains(SECRET_FACTORY));

    // Export the rotated vault entry to verify the new value is active and
    // the previous value is gone. Export is create_new to a fresh path.
    let exported = tmp.path().join("rotated.secret");
    let (code, output) = security(
        &[
            "vault-export",
            vault.to_str().unwrap(),
            "--key-file",
            key.to_str().unwrap(),
            "--name",
            "connection.conn-t06-source",
            "--output",
            exported.to_str().unwrap(),
        ],
        None,
    );
    assert_eq!(code, 0, "vault-export failed: {output}");
    let exported_value = fs::read_to_string(&exported).unwrap();
    assert_eq!(exported_value.trim_end_matches(['\n', '\r']), SECRET_NEW);
    assert!(!exported_value.contains(SECRET_FACTORY));

    // Rotation is only available for vault references: worker-alias is
    // managed by the Worker administrator, so the preview must reject it.
    let (code, alias_rotate) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "connections.rotate", "--dry-run", "--json"],
        Some(&json!({"id": "conn-t06-sink", "expectedRevision": 1, "secret": SECRET_OLD})),
    );
    assert_eq!(code, 2, "{alias_rotate}");
    assert_eq!(alias_rotate["error"]["code"], "credential_not_rotatable");

    // 9. Role gates and no enumeration/guessing for identities without access.
    let (code, viewer_list) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["resources", "list", "connection", "--json"],
        None,
    );
    assert_eq!(code, 3, "{viewer_list}");
    assert_eq!(viewer_list["error"]["code"], "permission_denied");
    let (code, viewer_guess) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &[
            "resources",
            "get",
            "connection",
            "conn-t06-source",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 3, "{viewer_guess}");
    assert_eq!(viewer_guess["error"]["code"], "permission_denied");
    assert!(!viewer_guess.to_string().contains("t06orders"));
    denied_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &[
            "invoke",
            "connections.save",
            "--request-id",
            "t06-viewer-save",
            "--json",
        ],
        Some(
            &json!({"name": "x", "side": "source", "plugin": {"id": "org.flowra.example.native-source", "version": "0.1.0"}}),
        ),
    );
    let designer_list = ok_cli(
        &dir,
        "coordinator.json",
        Some("designer"),
        &["resources", "list", "connection", "--json"],
        None,
    );
    assert!(designer_list["result"]["items"].as_array().unwrap().len() >= 3);
    denied_cli(
        &dir,
        "coordinator.json",
        Some("designer"),
        &[
            "invoke",
            "connections.test",
            "--request-id",
            "t06-designer-test",
            "--json",
        ],
        Some(&json!({"id": "conn-t06-sink"})),
    );
    let operator_tested = ok_invoke(
        &dir,
        "coordinator.json",
        Some("operator"),
        "connections.test",
        "t06-operator-test",
        &json!({"id": "conn-t06-sink"}),
    );
    assert_eq!(operator_tested["ok"], true);
    denied_cli(
        &dir,
        "coordinator.json",
        Some("operator"),
        &[
            "invoke",
            "connections.rotate",
            "--request-id",
            "t06-operator-rotate",
            "--json",
        ],
        Some(&json!({"id": "conn-t06-source", "expectedRevision": 3, "secret": "x"})),
    );
    denied_cli(
        &dir,
        "coordinator.json",
        Some("operator"),
        &[
            "invoke",
            "connections.delete",
            "--request-id",
            "t06-operator-delete",
            "--json",
        ],
        Some(&json!({"id": "conn-t06-source", "expectedRevision": 3})),
    );

    // 10. No eligible Worker: stopping Workers must not fabricate a node/time.
    drop(worker_a);
    drop(worker_b);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let nodes = ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        )["result"]["items"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if nodes.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "workers did not disconnect: {nodes:?}"
        );
        thread::sleep(Duration::from_millis(120));
    }
    let fresh = ok_invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.save",
        "t06-save-untested",
        &json!({
            "id": "conn-t06-untested",
            "name": "T06 无 Worker 测试",
            "side": "source",
            "plugin": {"id": "org.flowra.example.native-source", "version": "0.1.0"},
            "config": {"rows": 1},
            "credential": {"mode": "none"}
        }),
    )["result"]
        .clone();
    assert_eq!(fresh["lastTest"], Value::Null);
    let (code, no_worker) = invoke(
        &dir,
        "coordinator.json",
        None,
        "connections.test",
        "t06-test-no-worker",
        &json!({"id": "conn-t06-untested"}),
    );
    assert_eq!(code, 4, "{no_worker}");
    assert_eq!(
        no_worker["error"]["code"], "no_eligible_worker",
        "{no_worker}"
    );
    let after_no_worker = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "connection",
            "conn-t06-untested",
            "--json",
        ],
        None,
    )["result"]["resource"]
        .clone();
    assert_eq!(
        after_no_worker["lastTest"],
        Value::Null,
        "a rejected probe must not fabricate a test worker or timestamp"
    );

    // 11. Static secret boundary checks: SQLite, vault ciphertext, audit,
    // operations and API payloads contain no plaintext secret values.
    for entry in fs::read_dir(&dir).unwrap() {
        let entry = entry.unwrap();
        if !entry.file_type().unwrap().is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        let bytes = fs::read(entry.path()).unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        for secret in [SECRET_OLD, SECRET_NEW, SECRET_FACTORY] {
            assert!(
                !text.contains(secret),
                "cluster file {name} contains plaintext secret"
            );
        }
    }
    let vault_raw = fs::read_to_string(&vault).unwrap();
    for secret in [SECRET_OLD, SECRET_NEW, SECRET_FACTORY] {
        assert!(
            !vault_raw.contains(secret),
            "vault JSON contains plaintext secret"
        );
    }
    let events = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["events", "list", "--limit", "200", "--json"],
        None,
    );
    let events_text = events.to_string();
    for secret in [SECRET_OLD, SECRET_NEW, SECRET_FACTORY] {
        assert!(!events_text.contains(secret), "audit leaked secret");
    }
    let operations = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "operation", "--limit", "200", "--json"],
        None,
    );
    let operations_text = operations.to_string();
    for secret in [SECRET_OLD, SECRET_NEW, SECRET_FACTORY] {
        assert!(
            !operations_text.contains(secret),
            "operation history leaked secret"
        );
    }
    let listed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "connection", "--json"],
        None,
    );
    let listed_text = listed.to_string();
    for secret in [SECRET_OLD, SECRET_NEW, SECRET_FACTORY] {
        assert!(!listed_text.contains(secret), "list API leaked secret");
    }
    // The secret value must also never be persisted as a task parameter.
    let sync_detail = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "sync", "t06orders", "--json"],
        None,
    );
    let sync_detail_text = sync_detail.to_string();
    for secret in [SECRET_OLD, SECRET_NEW, SECRET_FACTORY] {
        assert!(
            !sync_detail_text.contains(secret),
            "sync record leaked secret"
        );
    }
    assert!(events_text.contains("connections.rotate"));
    assert!(events_text.contains("connections.delete"));
    drop(coordinator_process);
}

fn ok_invoke_preview_delete(dir: &Path, id: &str, revision: u64) -> Value {
    let (code, value) = run_cli(
        dir,
        "coordinator.json",
        None,
        &["invoke", "connections.delete", "--dry-run", "--json"],
        Some(&json!({"id": id, "expectedRevision": revision})),
    );
    assert_eq!(code, 0, "delete preview failed: {value}");
    assert_eq!(value["ok"], true);
    value["result"].clone()
}

fn ok_invoke_confirm(
    dir: &Path,
    operation: &str,
    request_id: &str,
    token: &str,
    input: &Value,
) -> Value {
    let (code, value) = run_cli(
        dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            operation,
            "--request-id",
            request_id,
            "--confirm",
            token,
            "--json",
        ],
        Some(input),
    );
    assert_eq!(code, 0, "{operation} failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}
