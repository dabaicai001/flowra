use super::{COORDINATOR, Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

fn examples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("examples/plugins")
}

fn worker(dir: &Path, id: &str) -> Process {
    Process::start(WORKER, &dir.join(format!("worker-{id}.json")), true)
}

fn wait_state(c: &mut Process, id: &str, target: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let job = c.send(&format!("status {id}"));
        if job["state"] == target {
            return job;
        }
        assert!(
            Instant::now() < deadline,
            "expected {target}, last job: {job}"
        );
        thread::sleep(Duration::from_millis(30));
    }
}

fn write_json(dir: &Path, name: &str, value: &Value) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
    path
}

fn submit_line(id: &str, plugin: &str, payload: &Path) -> String {
    format!(
        "submit {id} 1 plugin={plugin} \"payload={}\"",
        payload.display()
    )
}

fn install(c: &mut Process, dir: &Path) -> Value {
    c.send(&format!("plugin install \"{}\"", dir.display()))
}

fn both_workers(c: &mut Process, dir: &Path) -> (Process, Process) {
    let mut a = worker(dir, "a");
    wait_health(c, |v| v["workers"]["worker-a"].is_object());
    let mut b = worker(dir, "b");
    wait_health(c, |v| v["workers"].as_object().unwrap().len() == 2);
    wait_health(&mut a, |v| v["registered"] == true);
    wait_health(&mut b, |v| v["registered"] == true);
    (a, b)
}

#[test]
fn full_worker_catalog_and_explicit_selection_schedule_only_the_pinned_version() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let package = tmp.path().join("package");
    fs::create_dir(&package).unwrap();
    let template = examples().join("normalize");
    for name in ["schema.json", "plugin.wasm"] {
        fs::copy(template.join(name), package.join(name)).unwrap();
    }
    let manifest = fs::read_to_string(template.join("plugin.toml")).unwrap();
    // Deliberately identical artifact digest. Matching the digest alone would
    // allow the restricted Worker to run the wrong version.
    for i in 1..=256 {
        fs::write(
            package.join("plugin.toml"),
            manifest.replace("0.1.0", &format!("1.0.{i}")),
        )
        .unwrap();
        let result = install(&mut c, &package);
        assert_eq!(result["created"], true, "{result}");
    }
    let path = dir.join("worker-b.json");
    let mut settings: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    settings["control"]["plugin_versions"] = json!(["org.flowra.example.normalize@1.0.1"]);
    fs::write(path, settings.to_string()).unwrap();
    let (mut a, mut b) = both_workers(&mut c, &dir);
    let online = wait_health(&mut c, |h| {
        h["workers"]["worker-a"]["seq"]
            .as_u64()
            .is_some_and(|n| n > 0)
    });
    for (id, expected) in [("worker-a", 256), ("worker-b", 1)] {
        assert_eq!(
            online["workers"][id]["resources"]["plugins"]
                .as_array()
                .unwrap()
                .len(),
            expected
        );
    }
    assert_eq!(a.send("health")["lease"]["execution"]["pluginRuns"], 0);
    let payload = write_json(
        &dir,
        "request.json",
        &json!({
            "config":{"column":"name"},"input":{"records":[{"name":"  Ada   "}]}
        }),
    );
    c.send(&submit_line(
        "last-pin",
        "org.flowra.example.normalize@1.0.256",
        &payload,
    ));
    let job = wait_state(&mut c, "last-pin", "Completed");
    assert_eq!(job["result"]["records"][0]["clean_name"], "Ada");
    assert_eq!(job["assignments"][0]["worker"], "worker-a");
    assert_eq!(b.send("health")["lease"]["execution"]["pluginRuns"], 0);
}

#[test]
fn examples_install_discover_and_run_in_bounded_worker_jobs() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);

    let normalize = install(&mut c, &examples().join("normalize"));
    assert_eq!(normalize["ok"], true, "{normalize}");
    assert_eq!(normalize["created"], true);
    assert_eq!(normalize["plugin"]["id"], "org.flowra.example.normalize");
    assert_eq!(normalize["plugin"]["version"], "0.1.0");
    assert_eq!(normalize["plugin"]["placement"], "operators");
    assert_eq!(normalize["revision"], 1);
    let digest = normalize["plugin"]["digest"].as_str().unwrap().to_owned();
    assert_eq!(digest.len(), 64);

    let source = install(&mut c, &examples().join("synthetic-source"));
    assert_eq!(source["ok"], true, "{source}");
    assert_eq!(source["plugin"]["placement"], "connections");
    assert_eq!(source["revision"], 2);

    let repeated = install(&mut c, &examples().join("normalize"));
    assert_eq!(repeated["ok"], true);
    assert_eq!(repeated["created"], false);
    assert_eq!(repeated["revision"], 2);

    let list = c.send("plugin list");
    assert_eq!(list["ok"], true);
    assert_eq!(list["revision"], 2);
    assert_eq!(list["plugins"].as_array().unwrap().len(), 2);
    assert_eq!(list["plugins"][0]["id"], "org.flowra.example.normalize");

    let shown = c.send("plugin show org.flowra.example.normalize@0.1.0");
    assert_eq!(shown["ok"], true);
    assert_eq!(shown["placement"], "operators");
    assert_eq!(shown["form"]["fields"][0]["key"], "column");
    assert_eq!(shown["form"]["fields"][0]["component"], "column-select");
    assert_eq!(shown["form"]["fields"][1]["default"], "clean_name");
    assert_eq!(
        c.send("plugin show org.flowra.example.normalize@9.9.9")["error"]["code"],
        "plugin_not_found"
    );

    let (mut a, mut b) = both_workers(&mut c, &dir);
    let online = wait_health(&mut c, |v| {
        ["worker-a", "worker-b"].iter().all(|id| {
            v["workers"][id]["resources"]["plugins"]
                .as_array()
                .is_some_and(|plugins| plugins.len() == 2)
        })
    });
    assert_eq!(
        online["workers"]["worker-a"]["resources"]["plugins"][0]["digest"],
        json!(digest)
    );

    let payload = write_json(
        &dir,
        "normalize.json",
        &json!({
            "config": { "column": "name" },
            "input": { "records": [
                { "id": 1, "name": "  Ada  " },
                { "id": 2, "name": "\tGrace Hopper\n" }
            ] }
        }),
    );
    let started = c.send(&submit_line(
        "trim",
        "org.flowra.example.normalize@0.1.0",
        &payload,
    ));
    assert_eq!(started["event"], "job", "{started}");
    assert_eq!(started["plugin"]["digest"], json!(digest));
    assert_eq!(started["operation"], "transform");
    let done = wait_state(&mut c, "trim", "Completed");
    assert_eq!(
        done["result"]["records"],
        json!([
            { "id": 1, "name": "  Ada  ", "clean_name": "Ada" },
            { "id": 2, "name": "\tGrace Hopper\n", "clean_name": "Grace Hopper" }
        ])
    );
    assert_eq!(done["plugin"]["version"], "0.1.0");
    assert_eq!(done["plugin"]["digest"], json!(digest));
    assert!(done["error"].is_null());
    wait_health(&mut a, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    wait_health(&mut b, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    let runs_a = a.send("health")["lease"]["execution"]["pluginRuns"]
        .as_u64()
        .unwrap();
    let runs_b = b.send("health")["lease"]["execution"]["pluginRuns"]
        .as_u64()
        .unwrap();
    assert_eq!(runs_a + runs_b, 1);

    // Source discovery and a bounded page both run through the same pinned
    // job path. Default form values are materialized before dispatch.
    let discover = write_json(
        &dir,
        "discover.json",
        &json!({ "operation": "discover", "config": {} }),
    );
    c.send(&submit_line(
        "discover",
        "org.flowra.example.synthetic@0.1.0",
        &discover,
    ));
    let done = wait_state(&mut c, "discover", "Completed");
    assert_eq!(done["result"]["schema"][0]["name"], "id");
    assert_eq!(done["result"]["schema"][1]["type"], "string");

    let page = write_json(
        &dir,
        "read.json",
        &json!({
            "operation": "read",
            "config": { "count": 5, "prefix": "row" },
            "input": { "offset": 1, "limit": 2 }
        }),
    );
    c.send(&submit_line(
        "read",
        "org.flowra.example.synthetic@0.1.0",
        &page,
    ));
    let done = wait_state(&mut c, "read", "Completed");
    assert_eq!(
        done["result"]["records"],
        json!([
            { "id": 2, "name": "row-2" },
            { "id": 3, "name": "row-3" }
        ])
    );
    assert_eq!(done["result"]["next"], 3);
    assert_eq!(done["result"]["done"], false);

    // Validation happens before a job record exists and reports a stable
    // JSON pointer.
    let bad = write_json(
        &dir,
        "bad.json",
        &json!({
            "config": { "column": "name", "output": "clean" },
            "input": { "records": [{ "id": 1 }] }
        }),
    );
    let rejected = c.send(&submit_line(
        "bad-trim",
        "org.flowra.example.normalize@0.1.0",
        &bad,
    ));
    assert_eq!(rejected["event"], "rejected");
    assert_eq!(rejected["reason"], "unknown_column");
    assert_eq!(rejected["error"]["path"], "/input/records/0/name");
    assert_eq!(c.send("status bad-trim")["reason"], "job_not_found");
    let unknown_field = write_json(
        &dir,
        "unknown.json",
        &json!({
            "config": { "column": "name", "output": "clean", "extra": 1 },
            "input": { "records": [{ "name": "Ada" }] }
        }),
    );
    let rejected = c.send(&submit_line(
        "bad-field",
        "org.flowra.example.normalize@0.1.0",
        &unknown_field,
    ));
    assert_eq!(rejected["reason"], "unknown_field");
    assert_eq!(rejected["error"]["path"], "/config/extra");

    // Installing a version does not silently change what a running Worker
    // advertises. `reload` reconnects the Worker, re-reads the shared catalog
    // and lets the waiting job run without restarting the process.
    let v2 = install(&mut c, &examples().join("normalize-v2"));
    assert_eq!(v2["ok"], true, "{v2}");
    assert_eq!(v2["revision"], 3);
    c.send(&submit_line(
        "hot-upgrade",
        "org.flowra.example.normalize@0.2.0",
        &payload,
    ));
    assert_eq!(c.send("status hot-upgrade")["reason"], "plugin_unavailable");
    assert_eq!(a.send("reload")["ok"], true);
    wait_health(&mut c, |v| {
        v["workers"]["worker-a"]["resources"]["plugins"]
            .as_array()
            .is_some_and(|plugins| plugins.len() == 3)
    });
    let _ = wait_health(&mut a, |v| {
        v["lease"]["resources"]["plugins"]
            .as_array()
            .is_some_and(|plugins| plugins.len() == 3)
    });
    let upgraded = wait_state(&mut c, "hot-upgrade", "Completed");
    assert_eq!(upgraded["result"]["records"][0]["clean_name"], "Ada");
    assert_eq!(upgraded["assignments"][0]["worker"], "worker-a");
    assert_eq!(
        b.send("health")["lease"]["resources"]["plugins"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    // The worker remains healthy after four completed runs and rejects.
    assert_eq!(a.send("health")["registered"], true);
    assert_eq!(b.send("health")["registered"], true);
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn upgrade_keeps_old_pin_and_missing_artifact_fails_closed_then_recovers() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let v1 = install(&mut c, &examples().join("normalize"));
    assert_eq!(v1["ok"], true);
    let v1_digest = v1["plugin"]["digest"].as_str().unwrap().to_owned();
    let payload = write_json(
        &dir,
        "normalize.json",
        &json!({
            "config": { "column": "name", "output": "clean_name" },
            "input": { "records": [{ "id": 1, "name": "  Ada  Lovelace  " }] }
        }),
    );
    // Published while no Worker is online: the snapshot is already fixed.
    let old = c.send(&submit_line(
        "old",
        "org.flowra.example.normalize@0.1.0",
        &payload,
    ));
    assert_eq!(old["state"], "Pending");
    assert_eq!(old["plugin"]["digest"], json!(v1_digest));

    let v2 = install(&mut c, &examples().join("normalize-v2"));
    assert_eq!(v2["ok"], true, "{v2}");
    let v2_digest = v2["plugin"]["digest"].as_str().unwrap().to_owned();
    assert_ne!(v1_digest, v2_digest);
    let list = c.send("plugin list");
    assert_eq!(list["plugins"].as_array().unwrap().len(), 2);
    assert_eq!(list["plugins"][1]["version"], "0.2.0");

    let (mut a, mut b) = both_workers(&mut c, &dir);
    let old_done = wait_state(&mut c, "old", "Completed");
    assert_eq!(
        old_done["result"]["records"][0]["clean_name"],
        "Ada  Lovelace"
    );
    assert_eq!(old_done["plugin"]["digest"], json!(v1_digest));

    c.send(&submit_line(
        "new",
        "org.flowra.example.normalize@0.2.0",
        &payload,
    ));
    let new_done = wait_state(&mut c, "new", "Completed");
    assert_eq!(
        new_done["result"]["records"][0]["clean_name"],
        "Ada Lovelace"
    );
    assert_eq!(new_done["plugin"]["digest"], json!(v2_digest));
    let old_again = c.send("status old");
    assert_eq!(old_again["result"], old_done["result"]);
    assert_eq!(old_again["plugin"]["digest"], json!(v1_digest));

    // Restarting the Coordinator must restore the completed snapshot and
    // result from SQLite, then workers reconnect with both artifacts.
    c.child.kill().unwrap();
    c.child.wait().unwrap();
    let mut c = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    assert_eq!(c.send("status old")["result"], old_done["result"]);
    assert_eq!(c.send("status old")["plugin"]["digest"], json!(v1_digest));
    wait_health(&mut c, |v| v["workers"].as_object().unwrap().len() == 2);
    let before_loss = c.send("health");
    let old_sessions = [
        (
            "worker-a",
            before_loss["workers"]["worker-a"]["session"]
                .as_str()
                .unwrap()
                .to_owned(),
        ),
        (
            "worker-b",
            before_loss["workers"]["worker-b"]["session"]
                .as_str()
                .unwrap()
                .to_owned(),
        ),
    ];

    // A lost artifact fails the pinned run without crashing the Worker or
    // silently falling back to the newer version.
    let artifact = dir
        .join("plugins/artifacts")
        .join(format!("{v1_digest}.wasm"));
    let backup = fs::read(&artifact).unwrap();
    fs::remove_file(&artifact).unwrap();
    // Reconnect both Workers after the loss so neither advertises the stale
    // version. The Coordinator must still fail the pinned job explicitly.
    for worker in [&mut a, &mut b] {
        let reloaded = worker.send("reload");
        assert_eq!(reloaded["ok"], true, "{reloaded}");
    }
    wait_health(&mut c, |v| {
        let workers = v["workers"].as_object().unwrap();
        workers.len() == 2
            && old_sessions.iter().all(|(id, old_session)| {
                let worker = &v["workers"][id];
                worker["session"].as_str() != Some(old_session.as_str())
                    && worker["resources"]["plugins"]
                        .as_array()
                        .is_some_and(|plugins| {
                            plugins
                                .iter()
                                .all(|plugin| plugin["digest"] != json!(v1_digest))
                                && plugins
                                    .iter()
                                    .any(|plugin| plugin["digest"] == json!(v2_digest))
                        })
            })
    });
    c.send(&submit_line(
        "old-missing",
        "org.flowra.example.normalize@0.1.0",
        &payload,
    ));
    let failed = wait_state(&mut c, "old-missing", "Failed");
    assert_eq!(failed["error"]["code"], "missing_artifact");
    assert_eq!(failed["plugin"]["digest"], json!(v1_digest));
    assert!(failed.get("result").is_none());
    for process in [&mut a, &mut b] {
        let health = wait_health(process, |v| {
            v["registered"] == true && v["lease"]["execution"]["free"]["slots"] == 2
        });
        assert_eq!(health["lease"]["execution"]["free"]["slots"], 2);
    }
    c.send(&submit_line(
        "new-after-trap",
        "org.flowra.example.normalize@0.2.0",
        &payload,
    ));
    assert_eq!(
        wait_state(&mut c, "new-after-trap", "Completed")["result"]["records"][0]["clean_name"],
        "Ada Lovelace"
    );

    fs::write(&artifact, backup).unwrap();
    for worker in [&mut a, &mut b] {
        let reloaded = worker.send("reload");
        assert_eq!(reloaded["ok"], true, "{reloaded}");
    }
    wait_health(&mut c, |v| {
        v["workers"].as_object().unwrap().len() == 2
            && ["worker-a", "worker-b"].iter().all(|id| {
                v["workers"][id]["resources"]["plugins"]
                    .as_array()
                    .is_some_and(|plugins| {
                        plugins
                            .iter()
                            .any(|plugin| plugin["digest"] == json!(v1_digest))
                    })
            })
    });
    c.send(&submit_line(
        "old-restored",
        "org.flowra.example.normalize@0.1.0",
        &payload,
    ));
    let restored = wait_state(&mut c, "old-restored", "Completed");
    assert_eq!(
        restored["result"]["records"][0]["clean_name"],
        "Ada  Lovelace"
    );
    assert_eq!(restored["plugin"]["digest"], json!(v1_digest));

    // Disabling blocks new selections while the installed version and the
    // already published jobs stay readable.
    let disabled = c.send("plugin disable org.flowra.example.normalize@0.2.0");
    assert_eq!(disabled["ok"], true);
    assert_eq!(disabled["plugin"]["enabled"], false);
    let blocked = c.send(&submit_line(
        "blocked",
        "org.flowra.example.normalize@0.2.0",
        &payload,
    ));
    assert_eq!(blocked["event"], "rejected");
    assert_eq!(blocked["reason"], "plugin_disabled");
    assert_eq!(c.send("status blocked")["reason"], "job_not_found");
    assert_eq!(c.send("status old")["state"], "Completed");

    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

fn package_manifest(id: &str, permissions: Option<&str>) -> String {
    format!(
        r#"[plugin]
id = "{id}"
name = "测试插件"
version = "0.1.0"
type = "transform"
category = "测试"
description = "只用于测试。"
sdk_version = 1
{}"#,
        permissions.unwrap_or("")
    )
}

fn write_package(dir: &Path, manifest: &str, schema: &str, wasm: Option<&[u8]>) {
    fs::create_dir_all(dir).unwrap();
    fs::write(dir.join("plugin.toml"), manifest).unwrap();
    fs::write(dir.join("schema.json"), schema).unwrap();
    if let Some(wasm) = wasm {
        fs::write(dir.join("plugin.wasm"), wasm).unwrap();
    }
}

#[test]
fn invalid_packages_are_rejected_and_a_trapped_plugin_does_not_break_the_worker() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let bad_root = tmp.path().join("packages");
    fs::create_dir_all(&bad_root).unwrap();
    let valid_wasm = fs::read(examples().join("normalize/plugin.wasm")).unwrap();

    let permission = bad_root.join("permission");
    write_package(
        &permission,
        &package_manifest(
            "org.flowra.test.network",
            Some("permissions = [\"network\"]"),
        ),
        r#"{"fields":[]}"#,
        Some(&valid_wasm),
    );
    let rejected = install(&mut c, &permission);
    assert_eq!(rejected["ok"], false);
    assert_eq!(rejected["error"]["code"], "unsupported_permission");

    let unknown = bad_root.join("unknown");
    write_package(
        &unknown,
        &package_manifest("org.flowra.test.unknown", Some("network = true")),
        r#"{"fields":[]}"#,
        Some(&valid_wasm),
    );
    assert_eq!(
        install(&mut c, &unknown)["error"]["code"],
        "invalid_manifest"
    );

    let schema = bad_root.join("schema");
    write_package(
        &schema,
        &package_manifest("org.flowra.test.schema", None),
        r#"{"fields":[
            {"key":"x","label":"一","component":"text"},
            {"key":"x","label":"二","component":"text"}
        ]}"#,
        Some(&valid_wasm),
    );
    assert_eq!(
        install(&mut c, &schema)["error"]["code"],
        "duplicate_field_key"
    );
    let missing = bad_root.join("missing");
    write_package(
        &missing,
        &package_manifest("org.flowra.test.missing", None),
        r#"{"fields":[]}"#,
        None,
    );
    assert_eq!(
        install(&mut c, &missing)["error"]["code"],
        "missing_artifact"
    );

    let wasi = bad_root.join("wasi");
    let wasi_wasm = wat::parse_str(
        r#"(module
            (import "wasi_snapshot_preview1" "fd_write" (func (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1)
            (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
            (func (export "flowra_entry") (param i32 i32) (result i64) i64.const 0))"#,
    )
    .unwrap();
    write_package(
        &wasi,
        &package_manifest("org.flowra.test.wasi", None),
        r#"{"fields":[]}"#,
        Some(&wasi_wasm),
    );
    assert_eq!(install(&mut c, &wasi)["error"]["code"], "import_denied");
    assert_eq!(c.send("plugin list")["plugins"], json!([]));
    assert_eq!(c.send("plugin list")["revision"], 0);

    let trap = bad_root.join("trap");
    let trap_wasm = wat::parse_str(
        r#"(module
            (memory (export "memory") 1)
            (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
            (func (export "flowra_entry") (param i32 i32) (result i64) unreachable))"#,
    )
    .unwrap();
    write_package(
        &trap,
        &package_manifest("org.flowra.test.trap", None),
        r#"{"fields":[]}"#,
        Some(&trap_wasm),
    );
    let installed = install(&mut c, &trap);
    assert_eq!(installed["ok"], true, "{installed}");
    let normalize = install(&mut c, &examples().join("normalize"));
    assert_eq!(normalize["ok"], true);
    assert_eq!(c.send("plugin list")["revision"], 2);

    let (mut a, mut b) = both_workers(&mut c, &dir);
    let trap_payload = write_json(
        &dir,
        "trap.json",
        &json!({ "config": {}, "input": { "records": [] } }),
    );
    c.send(&submit_line(
        "boom",
        "org.flowra.test.trap@0.1.0",
        &trap_payload,
    ));
    let failed = wait_state(&mut c, "boom", "Failed");
    assert_eq!(failed["error"]["code"], "plugin_trap");
    for process in [&mut a, &mut b] {
        let health = process.send("health");
        assert_eq!(health["registered"], true);
        assert_eq!(health["lease"]["execution"]["free"]["slots"], 2);
    }

    let payload = write_json(
        &dir,
        "normalize.json",
        &json!({
            "config": { "column": "name" },
            "input": { "records": [{ "name": "  Ada  " }] }
        }),
    );
    c.send(&submit_line(
        "after-trap",
        "org.flowra.example.normalize@0.1.0",
        &payload,
    ));
    let done = wait_state(&mut c, "after-trap", "Completed");
    assert_eq!(done["result"]["records"][0]["clean_name"], "Ada");
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn catalog_commands_are_coordinator_only_on_workers() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    assert_eq!(a.send("plugin list")["plugins"], json!([]));
    assert_eq!(
        a.send(&format!(
            "plugin install \"{}\"",
            examples().join("normalize").display()
        ))["reason"],
        "coordinator_only"
    );
    assert_eq!(
        a.send("plugin enable org.flowra.example.normalize@0.1.0")["reason"],
        "coordinator_only"
    );
    assert_eq!(a.send("health")["registered"], true);
    a.stop("shutdown");
    c.stop("shutdown");
}

fn native_fixture(directory: &Path, folder: &str, binary_name: &str) -> PathBuf {
    let source = examples().join(folder);
    fs::create_dir_all(directory).unwrap();
    fs::copy(source.join("plugin.toml"), directory.join("plugin.toml")).unwrap();
    fs::copy(source.join("schema.json"), directory.join("schema.json")).unwrap();
    let package = if binary_name == "flowra-native-source" {
        "flowra-example-native-source"
    } else {
        "flowra-example-native-sink"
    };
    let executable = super::package_binary(package, binary_name, "--bin");
    fs::copy(executable, directory.join("plugin.bin")).unwrap();
    directory.to_owned()
}

#[test]
fn native_rust_source_and_sink_run_without_python_and_release_slots_after_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let packages = tmp.path().join("packages");
    let source_pkg = native_fixture(
        &packages.join("native-source"),
        "native-source",
        "flowra-native-source",
    );
    let sink_pkg = native_fixture(
        &packages.join("native-sink"),
        "native-sink",
        "flowra-native-sink",
    );
    let source = install(&mut c, &source_pkg);
    assert_eq!(source["ok"], true, "{source}");
    assert_eq!(source["plugin"]["placement"], "connections");
    assert_eq!(source["plugin"]["permissions"], json!(["rust-source-v1"]));
    let source_digest = source["plugin"]["digest"].as_str().unwrap().to_owned();
    let sink = install(&mut c, &sink_pkg);
    assert_eq!(sink["ok"], true, "{sink}");
    assert_eq!(sink["plugin"]["placement"], "outputs");
    assert_eq!(sink["plugin"]["permissions"], json!(["rust-sink-v1"]));
    assert_eq!(sink["plugin"]["outputLevel"], "at_least_once");
    let sink_digest = sink["plugin"]["digest"].as_str().unwrap().to_owned();
    assert_ne!(source_digest, sink_digest);

    let platform = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
    write_json(
        &dir,
        "native-policy.json",
        &json!([
            {"artifact":{"id":"org.flowra.example.native-source","version":"0.1.0","digest":source_digest},"permission":"rust-source-v1","platform":platform},
            {"artifact":{"id":"org.flowra.example.native-sink","version":"0.1.0","digest":sink_digest},"permission":"rust-sink-v1","platform":platform}
        ]),
    );
    for worker in ["worker-a.json", "worker-b.json"] {
        let mut config: Value =
            serde_json::from_slice(&fs::read(dir.join(worker)).unwrap()).unwrap();
        config["control"]["native_policy"] = json!("native-policy.json");
        write_json(&dir, worker, &config);
    }
    let (mut a, mut b) = both_workers(&mut c, &dir);
    let online = wait_health(&mut c, |v| {
        ["worker-a", "worker-b"].iter().all(|id| {
            v["workers"][id]["resources"]["plugins"]
                .as_array()
                .is_some_and(|plugins| plugins.len() == 2)
        })
    });
    for worker in ["worker-a", "worker-b"] {
        let plugins = online["workers"][worker]["resources"]["plugins"]
            .as_array()
            .unwrap();
        for (id, digest) in [
            ("org.flowra.example.native-source", &source_digest),
            ("org.flowra.example.native-sink", &sink_digest),
        ] {
            assert!(
                plugins
                    .iter()
                    .any(|p| p["id"] == id && p["digest"] == *digest && p["version"] == "0.1.0")
            );
        }
    }

    let read_payload = write_json(
        &dir,
        "native-read.json",
        &json!({
            "operation": "read",
            "config": {"rows": 4, "prefix": "rust"},
            "input": {"offset": 0, "limit": 2}
        }),
    );
    let started = c.send(&submit_line(
        "native-read",
        "org.flowra.example.native-source@0.1.0",
        &read_payload,
    ));
    assert_eq!(started["event"], "job", "{started}");
    assert_eq!(started["plugin"]["digest"], json!(source_digest));
    let done = wait_state(&mut c, "native-read", "Completed");
    assert_eq!(done["result"]["records"].as_array().unwrap().len(), 2);
    assert_eq!(done["result"]["records"][0]["name"], "rust-0");
    assert_eq!(done["result"]["records"][0]["residentCalls"], 1);
    assert_eq!(done["plugin"]["digest"], json!(source_digest));

    let spec = json!({"jobId":"native-pages","plugin":{"id":"org.flowra.example.native-source","version":"0.1.0"},
        "operation":"read","config":{"rows":6},"input":{"offset":0,"limit":6,"pageSize":2}});
    let submitted = super::api::ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "native-pages"],
        Some(&spec),
    );
    let pages = super::api::wait_run(
        &dir,
        submitted["result"]["run_id"].as_str().unwrap(),
        "Completed",
    );
    assert_eq!(pages["plugin"]["digest"], source_digest);
    let records = pages["result"]["records"].as_array().unwrap();
    assert_eq!(records.len(), 6);
    for (i, row) in records.iter().enumerate() {
        assert_eq!(row["id"], i);
        assert_eq!(row["residentCalls"], 1 + i / 2);
        assert_eq!(row["pid"], records[0]["pid"]);
        assert!(row["pid"].as_u64().unwrap() > 0);
    }
    let apply_payload = write_json(
        &dir,
        "native-apply.json",
        &json!({
            "operation": "apply",
            "config": {"schema_policy": "block"},
            "input": {"batch": "b".repeat(32)}
        }),
    );
    c.send(&format!(
        "submit native-apply 1 mode=required workers=worker-a plugin=org.flowra.example.native-sink@0.1.0 \"payload={}\"",
        apply_payload.display()
    ));
    let done = wait_state(&mut c, "native-apply", "Completed");
    assert_eq!(done["result"]["sink"]["applied"], true);
    assert_eq!(done["result"]["sink"]["output"]["level"], "at_least_once");
    assert_eq!(done["plugin"]["digest"], json!(sink_digest));

    let crash_payload = write_json(
        &dir,
        "native-crash.json",
        &json!({
            "operation": "read",
            "config": {"rows": 1, "behavior": "crash"},
            "input": {}
        }),
    );
    c.send(&submit_line(
        "native-crash",
        "org.flowra.example.native-source@0.1.0",
        &crash_payload,
    ));
    let failed = wait_state(&mut c, "native-crash", "Failed");
    assert_eq!(failed["error"]["code"], "source_process_failed");

    let oom_payload = write_json(
        &dir,
        "native-oom.json",
        &json!({
            "operation": "read",
            "config": {"rows": 1, "behavior": "oom", "bytes": 268435456_u64},
            "input": {}
        }),
    );
    c.send(&format!(
        "submit native-oom 1 plugin=org.flowra.example.native-source@0.1.0 unit=1,1000,96 \"payload={}\"",
        oom_payload.display()
    ));
    let failed = wait_state(&mut c, "native-oom", "Failed");
    assert_eq!(failed["error"]["code"], "source_process_failed");

    for process in [&mut a, &mut b] {
        let health = process.send("health");
        assert_eq!(health["registered"], true);
        assert_eq!(health["lease"]["execution"]["free"]["slots"], 2);
    }
    let hanging = write_json(
        &dir,
        "native-cancel.json",
        &json!({
            "operation":"read","config":{"rows":1,"behavior":"hang"},"input":{}
        }),
    );
    c.send(&submit_line(
        "native-cancel",
        "org.flowra.example.native-source@0.1.0",
        &hanging,
    ));
    wait_state(&mut c, "native-cancel", "Running");
    c.send("cancel native-cancel");
    wait_state(&mut c, "native-cancel", "Cancelled");
    for process in [&mut a, &mut b] {
        wait_health(process, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    }
    // A healthy job still works after crash and quota exhaustion.
    c.send(&submit_line(
        "native-after-fault",
        "org.flowra.example.native-source@0.1.0",
        &read_payload,
    ));
    let done = wait_state(&mut c, "native-after-fault", "Completed");
    assert_eq!(done["result"]["records"][0]["name"], "rust-0");

    // P06b: timeoutMs is part of the job snapshot, reaches the Worker host
    // and replaces the old hard-coded 60-second limit.
    let slow = write_json(
        &dir,
        "native-slow.json",
        &json!({
            "operation": "read",
            "config": {"rows": 1, "delay_ms": 2500},
            "input": {}
        }),
    );
    c.send(&format!(
        "submit native-timeout 1 plugin=org.flowra.example.native-source@0.1.0 timeoutMs=1000 \"payload={}\"",
        slow.display()
    ));
    let failed = wait_state(&mut c, "native-timeout", "Failed");
    // The host reports native_timeout; the native source adapter maps it to
    // the role-specific source_timeout code.
    assert_eq!(failed["error"]["code"], "source_timeout", "{failed}");
    assert_eq!(failed["timeoutMs"], 1000);
    c.send(&format!(
        "submit native-long-timeout 1 plugin=org.flowra.example.native-source@0.1.0 timeoutMs=120000 \"payload={}\"",
        slow.display()
    ));
    let done = wait_state(&mut c, "native-long-timeout", "Completed");
    assert_eq!(done["timeoutMs"], 120_000);
    assert_eq!(done["result"]["records"][0]["name"], "row-0");
    assert_eq!(
        c.send("submit native-bad-timeout 1 plugin=org.flowra.example.native-source@0.1.0 timeoutMs=999 \"payload=/nonexistent\"")["reason"],
        "invalid_timeout"
    );
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}
