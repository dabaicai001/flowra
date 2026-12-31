//! T11 integration coverage: offline plugin import over the real management
//! CLI/Coordinator, chunked staging, static preview, atomic registration,
//! idempotency/concurrency, package rejections, offline dependencies,
//! upgrade/rollback, uninstall reference checks and role gates.
//!
//! The test runs a real Coordinator and one real Worker. While packages are
//! uploaded/previewed/committed the Worker's registered plugin snapshot and
//! the job count must stay unchanged: import never reaches a Worker, never
//! downloads code to it and never executes plugin code. The Worker is only
//! reloaded explicitly to prove the imported version becomes schedulable.

use super::{Process, WORKER, start_cluster};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");
const NORMALIZE: &str = "org.flowra.example.normalize";
const EXTRA: &str = "org.flowra.example.t11-extra";
const DEPENDENT: &str = "org.flowra.example.t11-dependent";
const MISSING: &str = "org.flowra.example.t11-missing";
const RESUME: &str = "org.flowra.example.t11-resume";

fn run_cli(
    config: &Path,
    identity: Option<&str>,
    args: &[&str],
    input: Option<&Value>,
) -> (i32, Value) {
    let mut command = ProcessCommand::new(CLI);
    command.arg("--config").arg(config);
    if let Some(identity) = identity {
        command.arg("--identity").arg(identity);
    }
    command
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // Worker management discovery files (`<node>.management.json`) are
    // resolved from the working directory, exactly like the dev cluster.
    if let Some(parent) = config.parent() {
        command.current_dir(parent);
    }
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

fn example_dir(root: &Path, name: &str) -> (String, String, Vec<u8>) {
    let dir = root.join("examples/plugins").join(name);
    (
        fs::read_to_string(dir.join("plugin.toml")).unwrap(),
        fs::read_to_string(dir.join("schema.json")).unwrap(),
        fs::read(dir.join("plugin.wasm")).unwrap(),
    )
}

fn manifest(id: &str, version: &str, name: &str, dependencies: &[&str]) -> String {
    let mut text = format!(
        "[plugin]\nid = \"{id}\"\nname = \"{name}\"\nversion = \"{version}\"\ntype = \"transform\"\ncategory = \"T11 测试\"\ndescription = \"T11 离线导入与版本管理隔离测试包，不连接真实数据源。\"\nsdk_version = 1\n"
    );
    if !dependencies.is_empty() {
        text.push_str("dependencies = [");
        for (index, dependency) in dependencies.iter().enumerate() {
            if index > 0 {
                text.push_str(", ");
            }
            text.push('"');
            text.push_str(dependency);
            text.push('"');
        }
        text.push_str("]\n");
    }
    text
}

fn build_tar(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, bytes) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append_data(&mut header, name, *bytes).unwrap();
    }
    builder.into_inner().unwrap()
}

fn package(manifest: &str, schema: &str, wasm: &[u8]) -> Vec<u8> {
    build_tar(&[
        ("plugin.toml", manifest.as_bytes()),
        ("schema.json", schema.as_bytes()),
        ("plugin.wasm", wasm),
    ])
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

struct Harness {
    dir: PathBuf,
    coordinator: PathBuf,
    next: AtomicUsize,
}

impl Harness {
    fn cli(&self, identity: Option<&str>, args: &[&str], input: Option<&Value>) -> (i32, Value) {
        run_cli(&self.coordinator, identity, args, input)
    }

    fn invoke_as(
        &self,
        identity: Option<&str>,
        operation: &str,
        request_id: Option<&str>,
        input: &Value,
    ) -> (i32, Value) {
        let request_id = request_id.map(str::to_owned).unwrap_or_else(|| {
            format!(
                "t11-{}-{}",
                operation.replace('.', "-"),
                self.next.fetch_add(1, Ordering::SeqCst)
            )
        });
        self.cli(
            identity,
            &["invoke", operation, "--request-id", &request_id, "--json"],
            Some(input),
        )
    }

    fn ok_as(&self, identity: Option<&str>, operation: &str, input: Value) -> Value {
        let (code, value) = self.invoke_as(identity, operation, None, &input);
        assert_eq!(code, 0, "{operation} failed: {value}");
        assert_eq!(value["ok"], true, "{operation}: {value}");
        value["result"].clone()
    }

    fn ok(&self, operation: &str, input: Value) -> Value {
        self.ok_as(None, operation, input)
    }

    fn fail(&self, operation: &str, input: Value, expected: &str) -> Value {
        let (code, value) = self.invoke_as(None, operation, None, &input);
        assert_ne!(code, 0, "{operation} unexpectedly succeeded: {value}");
        assert_eq!(value["ok"], false, "{operation}: {value}");
        assert_eq!(
            value["error"]["code"], expected,
            "{operation} expected {expected}: {value}"
        );
        value
    }

    fn begin(
        &self,
        bytes: &[u8],
        chunk_size: Option<u64>,
        declared_sha: Option<&str>,
    ) -> (String, Value) {
        let mut input = json!({"size": bytes.len(), "fileName": "t11-pkg.tar"});
        if let Some(chunk_size) = chunk_size {
            input["chunkSize"] = json!(chunk_size);
        }
        if let Some(sha) = declared_sha {
            input["sha256"] = json!(sha);
        }
        let result = self.ok("plugins.import.begin", input);
        let upload_id = result["uploadId"].as_str().unwrap().to_owned();
        (upload_id, result)
    }

    fn chunk_raw(
        &self,
        upload_id: &str,
        index: u64,
        data: &[u8],
        request_id: Option<&str>,
    ) -> (i32, Value) {
        let input = json!({"uploadId": upload_id, "index": index, "data": hex(data)});
        self.invoke_as(None, "plugins.import.chunk", request_id, &input)
    }

    /// CLI stdin is capped at 64 KiB, so chunk bytes must stay well below that
    /// when hex-encoded; the browser/management path may use 128 KiB chunks.
    fn upload_with(&self, bytes: &[u8], chunk_size: Option<u64>) -> (String, Value) {
        let (upload_id, begun) = self.begin(bytes, Some(chunk_size.unwrap_or(16_384)), None);
        let size = begun["chunkSize"].as_u64().unwrap();
        let count = begun["chunkCount"].as_u64().unwrap();
        for index in 0..count {
            let start = (index * size) as usize;
            let end = (((index + 1) * size).min(bytes.len() as u64)) as usize;
            let (code, ack) = self.chunk_raw(&upload_id, index, &bytes[start..end], None);
            assert_eq!(code, 0, "chunk {index} failed: {ack}");
            assert_eq!(ack["ok"], true, "{ack}");
        }
        (upload_id, begun)
    }

    fn upload(&self, bytes: &[u8]) -> String {
        self.upload_with(bytes, None).0
    }

    fn preview(&self, upload_id: &str) -> (i32, Value) {
        self.invoke_as(
            None,
            "plugins.import.preview",
            None,
            &json!({"uploadId": upload_id}),
        )
    }

    fn commit_raw(
        &self,
        upload_id: &str,
        preview: &Value,
        request_id: Option<&str>,
    ) -> (i32, Value) {
        let input = json!({
            "uploadId": upload_id,
            "expectedDigest": preview["digest"],
            "expectedArchiveSha256": preview["archiveSha256"],
        });
        self.invoke_as(None, "plugins.import.commit", request_id, &input)
    }

    /// Upload, preview and commit one valid package; return the commit result.
    fn import(&self, bytes: &[u8]) -> Value {
        let upload_id = self.upload(bytes);
        let (code, preview) = self.preview(&upload_id);
        assert_eq!(code, 0, "preview failed: {preview}");
        let preview = preview["result"].clone();
        assert_eq!(
            preview["canCommit"], true,
            "preview not committable: {preview}"
        );
        let (code, committed) = self.commit_raw(&upload_id, &preview, None);
        assert_eq!(code, 0, "commit failed: {committed}");
        assert_eq!(committed["ok"], true, "{committed}");
        committed["result"].clone()
    }

    /// A package that must be rejected at preview time, with no visible record.
    fn reject(&self, bytes: &[u8], expected: &str) {
        let upload_id = self.upload(bytes);
        let (code, preview) = self.preview(&upload_id);
        assert_ne!(code, 0, "preview of rejected package succeeded: {preview}");
        assert_eq!(
            preview["error"]["code"], expected,
            "expected {expected}, got {preview}"
        );
        // A rejected package holds no catalog record; free its staging quota.
        self.ok("plugins.import.abort", json!({"uploadId": upload_id}));
    }

    fn detail(&self, id: &str, version: &str) -> Value {
        let reference = format!("{id}@{version}");
        let (code, value) = self.cli(
            None,
            &["resources", "get", "plugin", &reference, "--json"],
            None,
        );
        assert_eq!(code, 0, "plugin detail failed: {value}");
        assert_eq!(value["ok"], true, "{value}");
        value["result"]["resource"].clone()
    }

    fn node(&self, id: &str) -> Value {
        let (code, value) = self.cli(
            None,
            &[
                "resources",
                "list",
                "node",
                "--filter",
                "includeOffline=true",
                "--json",
            ],
            None,
        );
        assert_eq!(code, 0, "node list failed: {value}");
        assert_eq!(value["ok"], true, "{value}");
        value["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == id)
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn job_count(&self) -> usize {
        let (code, value) = self.cli(
            None,
            &["resources", "list", "job", "--limit", "100", "--json"],
            None,
        );
        assert_eq!(code, 0, "job list failed: {value}");
        assert_eq!(value["ok"], true, "{value}");
        value["result"]["items"].as_array().map_or(0, Vec::len)
    }

    fn job_get(&self, id: &str) -> Value {
        let (code, value) = self.cli(None, &["resources", "get", "job", id, "--json"], None);
        assert_eq!(code, 0, "job detail failed: {value}");
        assert_eq!(value["ok"], true, "{value}");
        value["result"]["resource"].clone()
    }

    fn wait_node(&self, id: &str, predicate: impl Fn(&Value) -> bool, label: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(25);
        loop {
            let node = self.node(id);
            if predicate(&node) {
                return node;
            }
            assert!(Instant::now() < deadline, "{label} timed out; node={node}");
            thread::sleep(Duration::from_millis(120));
        }
    }

    fn reload_worker(&self, worker: &str) -> Value {
        let config = self.dir.join(format!("{worker}.json"));
        let request_id = format!("t11-reload-{}", self.next.fetch_add(1, Ordering::SeqCst));
        let (code, value) = run_cli(
            &config,
            None,
            &[
                "invoke",
                "process.reload",
                "--request-id",
                &request_id,
                "--json",
            ],
            Some(&json!({})),
        );
        assert_eq!(code, 0, "worker reload failed: {value}");
        assert_eq!(value["ok"], true, "{value}");
        value["result"].clone()
    }
}

#[test]
fn offline_import_preview_commit_and_version_lifecycle() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let coordinator = start_cluster(&dir, true);
    let _ = &coordinator;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let harness = Harness {
        dir: dir.clone(),
        coordinator: dir.join("coordinator.json"),
        next: AtomicUsize::new(1),
    };

    // Baseline: the historical directory install channel still works and the
    // Worker starts with only normalize@0.1.0 registered.
    harness.ok(
        "plugins.install",
        json!({"path": root.join("examples/plugins/normalize")}),
    );
    let _worker = Process::start(WORKER, &dir.join("worker-a.json"), false);
    harness.wait_node(
        "worker-a",
        |node| {
            node["resources"]["plugins"]
                .as_array()
                .is_some_and(|plugins| {
                    plugins
                        .iter()
                        .any(|plugin| plugin["id"] == NORMALIZE && plugin["version"] == "0.1.0")
                })
        },
        "worker-a registered normalize",
    );

    let (normalize_manifest, normalize_schema, normalize_wasm) = example_dir(&root, "normalize");
    let (_v2_manifest, v2_schema, v2_wasm) = example_dir(&root, "normalize-v2");
    let node_before = harness.node("worker-a");
    let plugins_before = node_before["resources"]["plugins"].clone();
    let session_before = node_before["session"].clone();
    assert_eq!(harness.job_count(), 0);

    // ---- Valid package: staged upload -> static preview -> atomic commit ----
    let extra_v1 = package(
        &manifest(EXTRA, "0.1.0", "T11 额外插件", &[]),
        &normalize_schema,
        &normalize_wasm,
    );
    let upload_id = harness.upload(&extra_v1);
    let status = harness.ok("plugins.import.status", json!({"uploadId": upload_id}));
    assert_eq!(status["complete"], true);
    assert_eq!(status["receivedCount"], status["chunkCount"]);
    assert!(status["missing"].as_array().unwrap().is_empty());
    let preview = harness.ok("plugins.import.preview", json!({"uploadId": upload_id}));
    assert_eq!(preview["id"], EXTRA);
    assert_eq!(preview["version"], "0.1.0");
    assert_eq!(preview["digest"].as_str().unwrap().len(), 64);
    assert_eq!(preview["conflict"]["state"], "new");
    assert_eq!(preview["canCommit"], true);
    assert_eq!(preview["trust"]["state"], "static-sdk-v1");
    assert_eq!(preview["trust"]["packageVerified"], true);
    assert_eq!(preview["signature"]["signed"], false);
    assert_eq!(preview["source"]["channel"], "upload");
    assert!(preview["blocking"].as_array().unwrap().is_empty());
    // Preview/upload never touched the Worker or the job store.
    assert_eq!(
        harness.node("worker-a")["resources"]["plugins"],
        plugins_before
    );
    assert_eq!(harness.node("worker-a")["session"], session_before);
    assert_eq!(harness.job_count(), 0, "import must not submit jobs");
    // The catalog record does not exist until commit.
    let (code, _) = harness.cli(
        None,
        &[
            "resources",
            "get",
            "plugin",
            &format!("{EXTRA}@0.1.0"),
            "--json",
        ],
        None,
    );
    assert_ne!(code, 0, "preview must not register a version");
    let commit_request = format!("t11-commit-{}", EXTRA);
    let (code, committed) = harness.commit_raw(&upload_id, &preview, Some(&commit_request));
    assert_eq!(code, 0, "commit failed: {committed}");
    let committed = committed["result"].clone();
    assert_eq!(committed["created"], true);
    assert_eq!(committed["restored"], false);
    assert_eq!(committed["plugin"]["enabled"], true);
    assert_eq!(committed["plugin"]["digest"], preview["digest"]);
    let detail = harness.detail(EXTRA, "0.1.0");
    assert_eq!(detail["installSource"]["channel"], "upload");
    assert_eq!(detail["status"]["enabled"], true);
    assert_eq!(detail["status"]["registered"], false);
    assert_eq!(detail["digest"], preview["digest"]);
    let catalog = harness.ok(
        "plugins.catalog",
        json!({"status": "enabled", "pageSize": 200}),
    );
    assert!(catalog["items"].as_array().unwrap().iter().any(|item| {
        item["id"] == EXTRA && item["version"] == "0.1.0" && item["installed"] == true
    }));
    // Staged chunks were cleaned after commit and the session remains as a
    // short-lived commit marker: a second preview is refused, replaying the
    // same request id returns the stored result, and a fresh commit retry is
    // answered idempotently from the marker.
    let (code, gone) = harness.preview(&upload_id);
    assert_ne!(code, 0);
    assert_eq!(gone["error"]["code"], "upload_already_committed");
    let (code, replayed) = harness.commit_raw(&upload_id, &preview, Some(&commit_request));
    assert_eq!(code, 0, "replayed commit failed: {replayed}");
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["result"]["created"], true);
    let (code, retried) = harness.commit_raw(&upload_id, &preview, None);
    assert_eq!(code, 0, "idempotent retry failed: {retried}");
    assert_eq!(retried["result"]["created"], false);
    assert_eq!(retried["result"]["idempotent"], true);
    // Import still did not reach the Worker: it only registers after reload.
    assert_eq!(
        harness.node("worker-a")["resources"]["plugins"],
        plugins_before
    );
    assert_eq!(harness.job_count(), 0);
    let _ = &dir;

    // Explicit Worker reload makes the new version schedulable.
    harness.reload_worker("worker-a");
    let node = harness.wait_node(
        "worker-a",
        |node| {
            node["resources"]["plugins"]
                .as_array()
                .is_some_and(|plugins| {
                    plugins
                        .iter()
                        .any(|plugin| plugin["id"] == EXTRA && plugin["version"] == "0.1.0")
                })
        },
        "worker-a registered imported extra@0.1.0 after reload",
    );
    assert_eq!(
        node["resources"]["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .find(|plugin| plugin["id"] == EXTRA)
            .unwrap()["digest"],
        preview["digest"]
    );
    let detail = harness.detail(EXTRA, "0.1.0");
    assert_eq!(detail["status"]["registered"], true);
    assert_eq!(detail["status"]["schedulable"], true);
    let session_after_reload = node["session"].clone();
    let plugins_after_reload = node["resources"]["plugins"].clone();

    // ---- Same version + same digest re-import: idempotent ----
    let again = harness.upload(&extra_v1);
    let (code, preview_again) = harness.preview(&again);
    assert_eq!(code, 0, "{preview_again}");
    let preview_again = preview_again["result"].clone();
    assert_eq!(preview_again["conflict"]["state"], "idempotent");
    assert_eq!(preview_again["canCommit"], true);
    let (code, idempotent) = harness.commit_raw(&again, &preview_again, None);
    assert_eq!(code, 0, "{idempotent}");
    assert_eq!(idempotent["result"]["created"], false);
    assert_eq!(idempotent["result"]["idempotent"], true);
    assert_eq!(idempotent["result"]["digest"], preview["digest"]);

    // ---- Same version + different digest: conflict, nothing overwritten ----
    let conflict = package(&normalize_manifest, &normalize_schema, &v2_wasm);
    let conflict_upload = harness.upload(&conflict);
    let (code, conflict_preview) = harness.preview(&conflict_upload);
    assert_eq!(code, 0, "{conflict_preview}");
    let conflict_preview = conflict_preview["result"].clone();
    assert_eq!(conflict_preview["conflict"]["state"], "version_conflict");
    assert_eq!(conflict_preview["canCommit"], false);
    assert!(
        conflict_preview["blocking"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["code"] == "version_conflict")
    );
    let (code, rejected) = harness.commit_raw(&conflict_upload, &conflict_preview, None);
    assert_ne!(code, 0);
    assert_eq!(rejected["error"]["code"], "version_conflict");
    harness.ok("plugins.import.abort", json!({"uploadId": conflict_upload}));
    let normalize_detail = harness.detail(NORMALIZE, "0.1.0");
    assert_ne!(normalize_detail["digest"], conflict_preview["digest"]);
    assert_eq!(normalize_detail["status"]["enabled"], true);

    // ---- Missing dependency: preview blocks and commit refuses ----
    let missing_pkg = package(
        &manifest(
            MISSING,
            "0.1.0",
            "T11 缺依赖包",
            &["org.flowra.example.t11-absent@^1.0.0"],
        ),
        &normalize_schema,
        &normalize_wasm,
    );
    let missing_upload = harness.upload(&missing_pkg);
    let (code, missing_preview) = harness.preview(&missing_upload);
    assert_eq!(code, 0, "{missing_preview}");
    let missing_preview = missing_preview["result"].clone();
    assert_eq!(missing_preview["canCommit"], false);
    assert!(
        missing_preview["blocking"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["code"] == "dependency_missing")
    );
    let dependency = missing_preview["dependencies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == "org.flowra.example.t11-absent")
        .cloned()
        .unwrap();
    assert_eq!(dependency["state"], "missing");
    assert_eq!(dependency["satisfied"], false);
    let (code, rejected) = harness.commit_raw(&missing_upload, &missing_preview, None);
    assert_ne!(code, 0);
    assert_eq!(rejected["error"]["code"], "dependency_missing");
    harness.ok("plugins.import.abort", json!({"uploadId": missing_upload}));
    let (code, _) = harness.cli(
        None,
        &[
            "resources",
            "get",
            "plugin",
            &format!("{MISSING}@0.1.0"),
            "--json",
        ],
        None,
    );
    assert_ne!(code, 0, "rejected package must not be registered");

    // ---- Declared dependencies resolved offline against the installed catalog ----
    let dependent_pkg = package(
        &manifest(
            DEPENDENT,
            "0.1.0",
            "T11 依赖包",
            &[
                "org.flowra.example.t11-extra@^0.1.0",
                "org.flowra.example.normalize@=0.1.0",
            ],
        ),
        &normalize_schema,
        &normalize_wasm,
    );
    let dependent_upload = harness.upload(&dependent_pkg);
    let (code, dependent_preview) = harness.preview(&dependent_upload);
    assert_eq!(code, 0, "{dependent_preview}");
    let dependent_preview = dependent_preview["result"].clone();
    assert_eq!(dependent_preview["canCommit"], true, "{dependent_preview}");
    let dependencies = dependent_preview["dependencies"].as_array().unwrap();
    assert_eq!(dependencies.len(), 2);
    assert!(
        dependencies
            .iter()
            .all(|item| item["satisfied"] == true && item["state"] == "satisfied")
    );
    let dependency_map: std::collections::BTreeMap<String, String> = dependencies
        .iter()
        .map(|item| {
            (
                item["id"].as_str().unwrap().to_owned(),
                item["resolvedVersion"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(dependency_map.get(EXTRA).map(String::as_str), Some("0.1.0"));
    assert_eq!(
        dependency_map.get(NORMALIZE).map(String::as_str),
        Some("0.1.0")
    );
    let (code, dependent_committed) =
        harness.commit_raw(&dependent_upload, &dependent_preview, None);
    assert_eq!(code, 0, "{dependent_committed}");
    assert_eq!(dependent_committed["result"]["created"], true);

    // ---- Upgrade / rollback: one active version, old records/artifacts kept ----
    let extra_v2 = package(
        &manifest(EXTRA, "0.2.0", "T11 额外插件", &[]),
        &v2_schema,
        &v2_wasm,
    );
    let v2 = harness.import(&extra_v2);
    assert_eq!(v2["created"], true);
    let upgraded = harness.ok(
        "plugins.switch",
        json!({"id": EXTRA, "fromVersion": "0.1.0", "toVersion": "0.2.0", "direction": "upgrade"}),
    );
    assert_eq!(upgraded["activeVersion"], "0.2.0");
    let versions = upgraded["versions"].as_array().unwrap();
    assert_eq!(versions.len(), 2);
    let enabled: Vec<&str> = versions
        .iter()
        .filter(|item| item["enabled"] == true)
        .map(|item| item["version"].as_str().unwrap())
        .collect();
    assert_eq!(enabled, vec!["0.2.0"]);
    assert_eq!(harness.detail(EXTRA, "0.1.0")["enabled"], false);
    assert_eq!(harness.detail(EXTRA, "0.2.0")["enabled"], true);
    // Wrong direction and inactive source are rejected without state changes.
    harness.fail(
        "plugins.switch",
        json!({"id": EXTRA, "fromVersion": "0.2.0", "toVersion": "0.1.0", "direction": "upgrade"}),
        "invalid_version_direction",
    );
    harness.fail(
        "plugins.switch",
        json!({"id": EXTRA, "fromVersion": "0.1.0", "toVersion": "0.2.0", "direction": "upgrade"}),
        "version_not_active",
    );
    let rolled_back = harness.ok(
        "plugins.switch",
        json!({"id": EXTRA, "fromVersion": "0.2.0", "toVersion": "0.1.0", "direction": "rollback"}),
    );
    assert_eq!(rolled_back["activeVersion"], "0.1.0");
    assert_eq!(harness.detail(EXTRA, "0.1.0")["enabled"], true);
    assert_eq!(harness.detail(EXTRA, "0.2.0")["enabled"], false);
    // Both artifacts remain installed and fixed digests are unchanged.
    assert_eq!(harness.detail(EXTRA, "0.2.0")["digest"], v2["digest"]);
    assert_eq!(
        harness.detail(EXTRA, "0.2.0")["status"]["uninstalled"],
        false
    );

    // ---- Uninstall reference checks: jobs + dependents block and are listed ----
    let preview_job = harness.ok(
        "jobs.preview",
        json!({
            "plugin": {"id": NORMALIZE, "version": "0.1.0"},
            "config": {"column": "name"},
            "input": {"records": [{"id": 1, "name": "  T11  "}]}
        }),
    );
    let preview_job_id = preview_job["job_id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let job = harness.job_get(&preview_job_id);
        if job["state"] == "Completed" {
            assert_eq!(job["plugin"]["id"], NORMALIZE);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "preview job did not complete: {job}"
        );
        thread::sleep(Duration::from_millis(120));
    }
    let jobs_after_preview = harness.job_count();
    assert_eq!(jobs_after_preview, 1);

    let in_use = harness.fail(
        "plugins.uninstall",
        json!({"id": NORMALIZE, "version": "0.1.0"}),
        "plugin_in_use",
    );
    assert_eq!(in_use["error"]["kind"], "conflict");
    let details = &in_use["error"]["details"];
    assert!(
        details["references"]["counts"]["jobs"].as_u64().unwrap() >= 1,
        "job reference missing: {details}"
    );
    assert!(
        details["references"]["jobs"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["jobId"] == preview_job_id)
    );
    assert!(
        details["dependents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == DEPENDENT)
    );
    assert_eq!(
        harness.detail(NORMALIZE, "0.1.0")["status"]["uninstalled"],
        false
    );
    // extra@0.1.0 is not referenced by jobs but is required by the dependent.
    let in_use = harness.fail(
        "plugins.uninstall",
        json!({"id": EXTRA, "version": "0.1.0"}),
        "plugin_in_use",
    );
    assert!(
        in_use["error"]["details"]["dependents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == DEPENDENT)
    );
    // Unreferenced dependent can be uninstalled; history stays resolvable.
    let dependent_digest = harness.detail(DEPENDENT, "0.1.0")["digest"].clone();
    let uninstalled = harness.ok(
        "plugins.uninstall",
        json!({"id": DEPENDENT, "version": "0.1.0"}),
    );
    assert_eq!(uninstalled["uninstalled"], true);
    assert_eq!(uninstalled["schedulable"], false);
    let history = harness.detail(DEPENDENT, "0.1.0");
    assert_eq!(history["status"]["uninstalled"], true);
    assert_eq!(history["enabled"], false);
    assert_eq!(history["digest"], dependent_digest);
    // Repeating the uninstall is idempotent.
    let again = harness.ok(
        "plugins.uninstall",
        json!({"id": DEPENDENT, "version": "0.1.0"}),
    );
    assert_eq!(again["alreadyUninstalled"], true);
    // Now extra@0.1.0 is unreferenced and can be uninstalled. Its v0.2.0
    // artifact, skipped earlier because the dependent still held v0.1, is kept.
    let uninstalled = harness.ok(
        "plugins.uninstall",
        json!({"id": EXTRA, "version": "0.1.0"}),
    );
    assert_eq!(uninstalled["id"], EXTRA);
    let removed = harness.detail(EXTRA, "0.1.0");
    assert_eq!(removed["status"]["uninstalled"], true);
    assert_eq!(removed["enabled"], false);
    assert_eq!(removed["digest"], preview["digest"]);
    let catalog = harness.ok(
        "plugins.catalog",
        json!({"status": "uninstalled", "pageSize": 200}),
    );
    assert!(catalog["items"].as_array().unwrap().iter().any(|item| {
        item["id"] == EXTRA
            && item["version"] == "0.1.0"
            && item["uninstalled"] == true
            && item["schedulable"] == false
    }));
    // Worker snapshot still lists the old registration until reload; uninstall
    // never contacts Workers or deletes the artifact.
    let reload = harness.reload_worker("worker-a");
    assert_eq!(reload["reloadScheduled"], true);
    let node = harness.wait_node(
        "worker-a",
        |node| {
            node["resources"]["plugins"]
                .as_array()
                .is_some_and(|plugins| {
                    plugins
                        .iter()
                        .all(|plugin| !(plugin["id"] == EXTRA && plugin["version"] == "0.1.0"))
                })
                && node["session"] != session_after_reload
        },
        "uninstalled version dropped from Worker snapshot after reload",
    );
    let _ = &plugins_after_reload;
    // Neither extra version is schedulable now: 0.1.0 was uninstalled and
    // 0.2.0 was disabled by the earlier rollback, so the reloaded snapshot
    // advertises neither. Both catalog records/artifacts still resolve.
    assert!(
        node["resources"]["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .all(|plugin| plugin["id"] != EXTRA)
    );
    assert_eq!(harness.detail(EXTRA, "0.2.0")["enabled"], false);

    // ---- Re-import the exact uninstalled package restores it (no second copy) ----
    let restore_upload = harness.upload(&extra_v1);
    let (code, restore_preview) = harness.preview(&restore_upload);
    assert_eq!(code, 0, "{restore_preview}");
    let restore_preview = restore_preview["result"].clone();
    assert_eq!(restore_preview["conflict"]["state"], "restore");
    assert_eq!(restore_preview["canCommit"], true);
    let (code, restored) = harness.commit_raw(&restore_upload, &restore_preview, None);
    assert_eq!(code, 0, "{restored}");
    assert_eq!(restored["result"]["created"], false);
    assert_eq!(restored["result"]["restored"], true);
    let restored_detail = harness.detail(EXTRA, "0.1.0");
    assert_eq!(restored_detail["status"]["uninstalled"], false);
    assert_eq!(restored_detail["status"]["enabled"], true);
    assert_eq!(restored_detail["enabled"], true);
    // Existing extra@0.2.0 record is untouched; both versions resolve.
    assert_eq!(harness.detail(EXTRA, "0.2.0")["digest"], v2["digest"]);
    // Restoring makes 0.1.0 schedulable again after an explicit Worker reload;
    // the disabled 0.2.0 stays out of the advertised snapshot.
    let reload = harness.reload_worker("worker-a");
    assert_eq!(reload["reloadScheduled"], true);
    let node = harness.wait_node(
        "worker-a",
        |node| {
            node["resources"]["plugins"]
                .as_array()
                .is_some_and(|plugins| {
                    plugins
                        .iter()
                        .any(|plugin| plugin["id"] == EXTRA && plugin["version"] == "0.1.0")
                })
        },
        "restored extra@0.1.0 registered after reload",
    );
    assert!(
        node["resources"]["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .all(|plugin| !(plugin["id"] == EXTRA && plugin["version"] == "0.2.0"))
    );

    // ---- A real second job pins the imported extra@0.1.0 as schedulable ----
    let imported_job = harness.ok(
        "jobs.preview",
        json!({
            "plugin": {"id": EXTRA, "version": "0.1.0"},
            "config": {"column": "name"},
            "input": {"records": [{"id": 1, "name": "  imported  "}]}
        }),
    );
    let imported_job_id = imported_job["job_id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let job = harness.job_get(&imported_job_id);
        if job["state"] == "Completed" {
            assert_eq!(job["plugin"]["id"], EXTRA);
            assert_eq!(job["plugin"]["version"], "0.1.0");
            assert_eq!(job["plugin"]["digest"], preview["digest"]);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "imported plugin job did not complete: {job}"
        );
        thread::sleep(Duration::from_millis(120));
    }

    // ---- Rejections: corrupt/zip/traversal/symlink/hooks/duplicate/missing/untrusted ----
    harness.reject(&vec![0xffu8; 2048], "invalid_package");
    let mut zip = b"PK\x03\x04".to_vec();
    zip.extend_from_slice(&[0u8; 128]);
    harness.reject(&zip, "unsupported_package_format");
    let mut gzip = vec![0x1f, 0x8b, 0x08, 0x00];
    gzip.extend_from_slice(&[0u8; 64]);
    harness.reject(&gzip, "unsupported_package_format");
    // Path traversal entry.
    let traversal = {
        let mut builder = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(normalize_wasm.len() as u64);
        header.set_mode(0o644);
        let name = b"../plugin.wasm";
        {
            let gnu = header.as_gnu_mut().unwrap();
            gnu.name[..name.len()].copy_from_slice(name);
        }
        header.set_cksum();
        builder.append(&header, normalize_wasm.as_slice()).unwrap();
        builder.into_inner().unwrap()
    };
    harness.reject(&traversal, "unsafe_package_entry");
    // Symlink entry.
    let symlink = {
        let mut builder = tar::Builder::new(Vec::new());
        for (name, bytes) in [
            ("plugin.toml", normalize_manifest.as_bytes()),
            ("schema.json", normalize_schema.as_bytes()),
            ("plugin.wasm", normalize_wasm.as_slice()),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, name, bytes).unwrap();
        }
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_size(0);
        header.set_mode(0o777);
        header.set_link_name("plugin.wasm").unwrap();
        header.set_path("evil-link").unwrap();
        header.set_cksum();
        builder.append(&header, std::io::empty()).unwrap();
        builder.into_inner().unwrap()
    };
    harness.reject(&symlink, "unsafe_package_entry");
    // Unknown entry / install hook.
    let hook = build_tar(&[
        ("plugin.toml", normalize_manifest.as_bytes()),
        ("schema.json", normalize_schema.as_bytes()),
        ("plugin.wasm", normalize_wasm.as_slice()),
        ("install.sh", b"#!/bin/sh\nrm -rf /\n"),
    ]);
    harness.reject(&hook, "unexpected_package_entry");
    // Duplicate entry.
    let duplicate = build_tar(&[
        ("plugin.toml", normalize_manifest.as_bytes()),
        ("plugin.toml", normalize_manifest.as_bytes()),
        ("schema.json", normalize_schema.as_bytes()),
        ("plugin.wasm", normalize_wasm.as_slice()),
    ]);
    harness.reject(&duplicate, "duplicate_package_entry");
    // Missing manifest.
    let missing_manifest = build_tar(&[
        ("schema.json", normalize_schema.as_bytes()),
        ("plugin.wasm", normalize_wasm.as_slice()),
    ]);
    harness.reject(&missing_manifest, "missing_manifest");
    // Untrusted legacy Python process package (still installable via the
    // existing trusted plugins.install channel, but refused on browser import).
    let legacy_dir = root.join("connectors/mysql-source");
    let legacy = build_tar(&[
        (
            "plugin.toml",
            &fs::read(legacy_dir.join("plugin.toml")).unwrap(),
        ),
        (
            "schema.json",
            &fs::read(legacy_dir.join("schema.json")).unwrap(),
        ),
        (
            "plugin.py",
            &fs::read(legacy_dir.join("plugin.py")).unwrap(),
        ),
    ]);
    harness.reject(&legacy, "untrusted_package");
    // Native package requires the Worker signed policy; preview records it as
    // a warning rather than pretending the package is execution-trusted.
    // Limits: too large at begin, too many chunks, invalid upload ids.
    harness.fail(
        "plugins.import.begin",
        json!({"size": 40u64 * 1024 * 1024, "fileName": "too-big.tar"}),
        "package_too_large",
    );
    harness.fail(
        "plugins.import.begin",
        json!({"size": 36u64 * 1024 * 1024, "chunkSize": 4096, "fileName": "too-many-chunks.tar"}),
        "chunk_size_too_small",
    );
    harness.fail(
        "plugins.import.begin",
        json!({"size": 0, "fileName": "empty.tar"}),
        "package_too_large",
    );
    harness.fail(
        "plugins.import.status",
        json!({"uploadId": "0".repeat(32)}),
        "upload_not_found",
    );
    harness.fail(
        "plugins.import.preview",
        json!({"uploadId": "not-an-upload"}),
        "invalid_upload_id",
    );
    // Unknown extra entry on a valid package already covered; the rejected
    // uploads above left no catalog records.
    for (id, version) in [
        (MISSING, "0.1.0"),
        ("org.flowra.example.t11-absent", "1.0.0"),
    ] {
        let (code, _) = harness.cli(
            None,
            &[
                "resources",
                "get",
                "plugin",
                &format!("{id}@{version}"),
                "--json",
            ],
            None,
        );
        assert_ne!(code, 0, "rejected package {id}@{version} was registered");
    }

    // ---- Resume, idempotent chunks, conflicts and concurrent commits ----
    let resume_pkg = package(
        &manifest(RESUME, "0.1.0", "T11 续传包", &[]),
        &normalize_schema,
        &normalize_wasm,
    );
    let (resume_upload, begun) = harness.begin(&resume_pkg, Some(16384), None);
    let chunk_size = begun["chunkSize"].as_u64().unwrap();
    let chunk_count = begun["chunkCount"].as_u64().unwrap();
    assert!(
        chunk_count > 2,
        "resume test needs several chunks, got {chunk_count}"
    );
    let slice = |index: u64| -> (usize, usize) {
        (
            (index * chunk_size) as usize,
            (((index + 1) * chunk_size).min(resume_pkg.len() as u64)) as usize,
        )
    };
    // Upload chunks 0 and 2, leaving a gap, then simulate a disconnect.
    for index in [0u64, 2] {
        let (start, end) = slice(index);
        let (code, ack) = harness.chunk_raw(&resume_upload, index, &resume_pkg[start..end], None);
        assert_eq!(code, 0, "{ack}");
    }
    let status = harness.ok("plugins.import.status", json!({"uploadId": resume_upload}));
    assert_eq!(status["complete"], false);
    let missing: Vec<u64> = status["missing"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_u64().unwrap())
        .collect();
    assert!(!missing.contains(&0) && !missing.contains(&2) && missing.contains(&1));
    assert_eq!(missing.len(), chunk_count as usize - 2);
    let (code, incomplete) = harness.preview(&resume_upload);
    assert_ne!(code, 0);
    assert_eq!(incomplete["error"]["code"], "upload_incomplete");
    // Resend chunk 0: same bytes is idempotent, different bytes conflicts.
    let (start, end) = slice(0);
    let (code, replay) = harness.chunk_raw(&resume_upload, 0, &resume_pkg[start..end], None);
    assert_eq!(code, 0, "{replay}");
    assert_eq!(replay["result"]["replayed"], true);
    let (code, conflict) = harness.chunk_raw(&resume_upload, 0, &vec![0u8; end - start], None);
    assert_ne!(code, 0);
    assert_eq!(conflict["error"]["code"], "upload_chunk_conflict");
    // Resume the missing chunks from `status.missing`.
    for index in missing {
        let (start, end) = slice(index);
        let (code, ack) = harness.chunk_raw(&resume_upload, index, &resume_pkg[start..end], None);
        assert_eq!(code, 0, "resume chunk {index}: {ack}");
    }
    let (code, resume_preview) = harness.preview(&resume_upload);
    assert_eq!(code, 0, "{resume_preview}");
    let resume_preview = resume_preview["result"].clone();
    assert_eq!(resume_preview["canCommit"], true);
    assert_eq!(resume_preview["conflict"]["state"], "new");
    // Concurrent commit retries (different request ids) register exactly once.
    let (first, second) = thread::scope(|scope| {
        let a = scope.spawn(|| {
            harness.commit_raw(
                &resume_upload,
                &resume_preview,
                Some("t11-concurrent-commit-a"),
            )
        });
        let b = scope.spawn(|| {
            harness.commit_raw(
                &resume_upload,
                &resume_preview,
                Some("t11-concurrent-commit-b"),
            )
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_eq!(first.0, 0, "concurrent commit A: {}", first.1);
    assert_eq!(second.0, 0, "concurrent commit B: {}", second.1);
    let results = [first.1["result"].clone(), second.1["result"].clone()];
    assert_eq!(
        results
            .iter()
            .filter(|result| result["created"] == true)
            .count(),
        1,
        "exactly one concurrent commit creates the version: {results:?}"
    );
    assert!(
        results
            .iter()
            .any(|result| result["idempotent"] == true || result["created"] == true),
        "{results:?}"
    );
    let catalog = harness.ok("plugins.catalog", json!({"q": RESUME, "pageSize": 200}));
    assert_eq!(
        catalog["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["id"] == RESUME && item["version"] == "0.1.0")
            .count(),
        1
    );

    // ---- Abort cleanup is idempotent and never registers ----
    let (aborted_id, aborted_begun) = harness.begin(&extra_v1, Some(16_384), None);
    let (code, _ack) = harness.chunk_raw(
        &aborted_id,
        0,
        &extra_v1[..aborted_begun["chunkSize"].as_u64().unwrap() as usize],
        None,
    );
    assert_eq!(code, 0);
    let aborted = harness.ok("plugins.import.abort", json!({"uploadId": aborted_id}));
    assert_eq!(aborted["aborted"], true);
    let aborted = harness.ok("plugins.import.abort", json!({"uploadId": aborted_id}));
    assert_eq!(aborted["aborted"], false);
    assert_eq!(aborted["idempotent"], true);
    let (code, gone) = harness.preview(&aborted_id);
    assert_ne!(code, 0);
    assert_eq!(gone["error"]["code"], "upload_not_found");

    // ---- Permissions: viewer cannot start/read/preview/commit/switch/uninstall ----
    for (operation, input, expected) in [
        (
            "plugins.import.begin",
            json!({"size": 1024}),
            "permission_denied",
        ),
        (
            "plugins.import.status",
            json!({"uploadId": "0".repeat(32)}),
            "permission_denied",
        ),
        (
            "plugins.import.preview",
            json!({"uploadId": "0".repeat(32)}),
            "permission_denied",
        ),
        (
            "plugins.import.abort",
            json!({"uploadId": "0".repeat(32)}),
            "permission_denied",
        ),
        (
            "plugins.switch",
            json!({"id": EXTRA, "fromVersion": "0.2.0", "toVersion": "0.1.0", "direction": "rollback"}),
            "permission_denied",
        ),
        (
            "plugins.uninstall",
            json!({"id": EXTRA, "version": "0.2.0"}),
            "permission_denied",
        ),
    ] {
        let (code, value) = harness.invoke_as(Some("viewer"), operation, None, &input);
        assert_ne!(
            code, 0,
            "viewer {operation} unexpectedly succeeded: {value}"
        );
        assert_eq!(
            value["error"]["code"], expected,
            "viewer {operation}: {value}"
        );
    }
    // Viewer can still read the catalog and version detail (T10 behaviour).
    let (code, catalog) = harness.cli(
        Some("viewer"),
        &["invoke", "plugins.catalog", "--json"],
        Some(&json!({})),
    );
    assert_eq!(code, 0, "{catalog}");
    assert_eq!(catalog["ok"], true);
    let (code, detail) = harness.cli(
        Some("viewer"),
        &[
            "resources",
            "get",
            "plugin",
            "org.flowra.example.normalize@0.1.0",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 0, "{detail}");
    assert_eq!(
        detail["result"]["resource"]["actions"]["uninstall"]["allowed"],
        false
    );
    assert_eq!(
        detail["result"]["resource"]["actions"]["switchVersion"]["allowed"],
        false
    );
    assert_eq!(
        detail["result"]["resource"]["actions"]["install"]["allowed"],
        false
    );

    // ---- Final invariants: no hidden execution; always-available history ----
    // Only the two explicitly submitted preview jobs ran; import itself added
    // none. The baseline normalize record and fixed digests are untouched.
    assert_eq!(harness.job_count(), 2);
    let normalize = harness.detail(NORMALIZE, "0.1.0");
    assert_eq!(normalize["enabled"], true);
    assert_eq!(normalize["status"]["installed"], true);
    // The legacy install channel still works next to offline import.
    let legacy_install = harness.ok(
        "plugins.install",
        json!({"path": root.join("examples/plugins/normalize-v2")}),
    );
    assert_eq!(legacy_install["plugin"]["version"], "0.2.0");
    let _ = &harness.dir;
}
