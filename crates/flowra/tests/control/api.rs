use super::{COORDINATOR, Process, WORKER, start_cluster, support, wait_health};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");

fn examples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("examples/plugins")
}

fn worker(dir: &Path, id: &str) -> Process {
    Process::start(WORKER, &dir.join(format!("worker-{id}.json")), true)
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

pub(super) fn ok_cli(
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

pub(super) fn wait_run(dir: &Path, run_id: &str, state: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (code, value) = run_cli(
            dir,
            "coordinator.json",
            None,
            &["runs", "status", "--run-id", run_id],
            None,
        );
        assert_eq!(code, 0, "{value}");
        if value["result"]["state"] == state {
            return value["result"].clone();
        }
        assert!(Instant::now() < deadline, "expected {state}, last: {value}");
        thread::sleep(Duration::from_millis(30));
    }
}

fn raw_call(dir: &Path, envelope: &Value) -> Value {
    let discovery: Value =
        serde_json::from_slice(&fs::read(dir.join("coordinator.management.json")).unwrap())
            .unwrap();
    let address: SocketAddr = discovery["address"].as_str().unwrap().parse().unwrap();
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(&serde_json::to_vec(envelope).unwrap())
        .unwrap();
    stream.write_all(b"\n").unwrap();
    stream.flush().unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn admin_token(dir: &Path) -> String {
    fs::read_to_string(dir.join("admin.token"))
        .unwrap()
        .trim()
        .to_owned()
}

fn cluster_with_ttl(dir: &Path, ttl_ms: u64) -> Process {
    support::generate(dir, 0, true).unwrap();
    let path = dir.join("coordinator.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["management"]["confirmationTtlMs"] = json!(ttl_ms);
    fs::write(&path, config.to_string()).unwrap();
    let coordinator = Process::start(COORDINATOR, &path, true);
    for node in ["coordinator", "worker-a", "worker-b"] {
        let file = dir.join(format!("{node}.json"));
        let mut config: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        config["control"]["address"] = json!(coordinator.address.as_ref().unwrap());
        fs::write(file, config.to_string()).unwrap();
    }
    coordinator
}

fn wait_cli_nodes(dir: &Path, predicate: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let value = ok_cli(
            dir,
            "coordinator.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        );
        if predicate(&value) {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "node state did not converge: {value}"
        );
        thread::sleep(Duration::from_millis(30));
    }
}

#[test]
fn capabilities_resources_and_permissions_cover_the_running_process() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let admin = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    let result = &admin["result"];
    assert_eq!(result["apiVersion"], "v1");
    assert_eq!(result["server"]["role"], "coordinator");
    assert_eq!(result["caller"]["identity"], "admin");
    let operations: Vec<&str> = result["operations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|operation| operation["id"].as_str().unwrap())
        .collect();
    for id in [
        "process.health",
        "process.observe",
        "jobs.validate",
        "runs.status",
        "jobs.submit",
        "jobs.cancel",
        "plugins.install",
        "plugins.enable",
        "plugins.disable",
        "process.reload",
        "process.shutdown",
    ] {
        assert!(operations.contains(&id), "missing operation {id}");
    }
    let resources: Vec<&str> = result["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|resource| resource["type"].as_str().unwrap())
        .collect();
    for kind in [
        "process",
        "node",
        "job",
        "plugin",
        "operation",
        "event",
        "algorithm",
    ] {
        assert!(resources.contains(&kind), "missing resource {kind}");
    }
    let operation = |id: &str| {
        result["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operation| operation["id"] == id)
            .unwrap()
            .clone()
    };
    let shutdown = operation("process.shutdown");
    assert_eq!(shutdown["mutating"], true);
    assert_eq!(shutdown["confirmationRequired"], true);
    assert_eq!(shutdown["available"], true);
    assert_eq!(operation("jobs.submit")["dryRun"], true);
    assert_eq!(
        operation("jobs.submit")["inputSchema"]["properties"]["plugin"]["type"],
        "object"
    );
    assert_eq!(
        operation("process.reload")["unavailableReason"],
        "coordinator_only"
    );
    let described = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["capabilities", "describe", "jobs.submit", "--json"],
        None,
    );
    assert_eq!(described["result"]["operation"]["id"], "jobs.submit");
    assert!(described["result"]["algorithms"].as_array().unwrap().len() == 4);

    let viewer = ok_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["capabilities", "--json"],
        None,
    );
    let viewer_result = &viewer["result"];
    assert_eq!(viewer_result["caller"]["role"], "viewer");
    let viewer_submit = viewer_result["operations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|operation| operation["id"] == "jobs.submit")
        .unwrap();
    assert_eq!(viewer_submit["available"], false);
    assert_eq!(viewer_submit["unavailableReason"], "permission_denied");
    let viewer_read = viewer_result["operations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|operation| operation["id"] == "jobs.validate")
        .unwrap();
    assert_eq!(viewer_read["available"], true);
    let observed = ok_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["invoke", "process.observe"],
        Some(&json!({})),
    );
    assert_eq!(observed["result"]["live"], true);
    assert!(
        observed["result"]["prometheus"]
            .as_str()
            .unwrap()
            .contains("flowra_api_requests_total")
    );
    assert!(observed["result"]["traces"].as_array().unwrap().is_empty());
    let (code, rejected) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["invoke", "process.observe"],
        Some(&json!({"syncIds":["a","a"]})),
    );
    assert_eq!(code, 2);
    assert_eq!(rejected["error"]["code"], "invalid_sync_ids");

    let process = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "process", "--json"],
        None,
    );
    let item = &process["result"]["items"][0];
    assert_eq!(item["id"], "coordinator");
    assert_eq!(item["role"], "coordinator");
    assert_eq!(
        item["config"]["management"]["identities"][0]["identity"],
        "admin"
    );
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["resources", "get", "process", "coordinator", "--json"],
            None,
        )["result"]["resource"]["id"],
        "coordinator"
    );
    let (missing_code, missing) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "process", "nobody", "--json"],
        None,
    );
    assert_eq!(missing_code, 1);
    assert_eq!(missing["error"]["code"], "resource_not_found");
    let algorithms = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "algorithm", "--json"],
        None,
    );
    assert_eq!(algorithms["result"]["items"].as_array().unwrap().len(), 4);
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["resources", "get", "algorithm", "balanced@1", "--json"],
            None,
        )["result"]["resource"]["id"],
        "balanced"
    );

    // An unknown identity is an input error and never reaches the server.
    let (code, unknown) = run_cli(
        &dir,
        "coordinator.json",
        Some("missing"),
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(code, 2);
    assert_eq!(unknown["error"]["code"], "unknown_identity");

    // Raw envelope checks cover stale API versions and missing authentication.
    let token = admin_token(&dir);
    let stale = raw_call(
        &dir,
        &json!({"apiVersion":"v2","requestId":"raw-1","token":token,"kind":"capabilities","params":{}}),
    );
    assert_eq!(stale["ok"], false);
    assert_eq!(stale["error"]["code"], "unsupported_api_version");
    let anonymous = raw_call(
        &dir,
        &json!({"apiVersion":"v1","requestId":"raw-2","token":"not-the-token","kind":"capabilities","params":{}}),
    );
    assert_eq!(anonymous["error"]["code"], "unauthorized");
    assert_eq!(anonymous["error"]["kind"], "access_denied");
    let string = serde_json::to_string(&admin).unwrap();
    assert!(!string.contains(&token));

    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let worker_caps = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(worker_caps["result"]["server"]["role"], "worker");
    let worker_ops = worker_caps["result"]["operations"].as_array().unwrap();
    let reload = worker_ops
        .iter()
        .find(|operation| operation["id"] == "process.reload")
        .unwrap();
    assert_eq!(reload["available"], true);
    let submit = worker_ops
        .iter()
        .find(|operation| operation["id"] == "jobs.submit")
        .unwrap();
    assert_eq!(submit["unavailableReason"], "coordinator_only");
    let worker_process = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["resources", "list", "process", "--json"],
        None,
    );
    assert_eq!(worker_process["result"]["items"][0]["id"], "worker-a");
    let _ = wait_health(&mut a, |v| v["lease"]["execution"].is_object());
    let nodes = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "node", "--json"],
        None,
    );
    assert_eq!(nodes["result"]["items"][0]["id"], "worker-a");
    assert!(nodes["result"]["items"][0]["resources"]["slots"].is_u64());
    let self_node = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["resources", "list", "node", "--json"],
        None,
    );
    assert_eq!(self_node["result"]["items"][0]["id"], "worker-a");

    a.stop("shutdown");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_null());
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        )["result"]["items"],
        json!([])
    );
    let (offline_code, offline) = run_cli(
        &dir,
        "worker-a.json",
        None,
        &["resources", "list", "node", "--json"],
        None,
    );
    assert_eq!(offline_code, 4);
    assert_eq!(offline["error"]["code"], "service_unavailable");
    assert_eq!(offline["error"]["details"]["nodeId"], "worker-a");
    c.stop("shutdown");
}

#[test]
fn exchange_tasks_and_metrics_are_machine_readable_then_cancelled() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"]["worker-b"].is_object());
    let _ = wait_health(&mut a, |v| v["lease"]["execution"].is_object());
    let _ = wait_health(&mut b, |v| v["lease"]["execution"].is_object());
    let spec = json!({"jobId":"api-exchange","units":2,"capability":"exchange"});
    let submitted = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "exchange-1", "--json"],
        Some(&spec),
    );
    let run_id = submitted["result"]["run_id"].as_str().unwrap().to_owned();
    let running = wait_run(&dir, &run_id, "Running");
    assert_eq!(running["units"], 2);
    assert_eq!(running["assignments"].as_array().unwrap().len(), 2);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let node = ok_cli(
            &dir,
            "worker-a.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        );
        let tasks = node["result"]["items"][0]["execution"]["tasks"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if let Some(exchange) = tasks
            .iter()
            .find(|task| task["capability"] == "exchange")
            .and_then(|task| task.get("exchange"))
            && exchange["records"]
                .as_u64()
                .is_some_and(|records| records > 0)
        {
            assert!(exchange["frames"].as_u64().is_some_and(|frames| frames > 0));
            assert!(exchange.get("peer").is_some());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "exchange metrics did not appear: {node}"
        );
        thread::sleep(Duration::from_millis(50));
    }
    // Reader-side metrics are visible from the other Worker too.
    let other = ok_cli(
        &dir,
        "worker-b.json",
        None,
        &["resources", "list", "node", "--json"],
        None,
    );
    assert!(
        other["result"]["items"][0]["execution"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|task| task["capability"] == "exchange")
    );
    let cancelled = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "runs",
            "cancel",
            "--run-id",
            &run_id,
            "--request-id",
            "exchange-stop",
            "--json",
        ],
        None,
    );
    assert!(cancelled["result"]["state"].is_string());
    let stopped = wait_run(&dir, &run_id, "Cancelled");
    assert_eq!(stopped["assignments"], json!([]));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let node = ok_cli(
            &dir,
            "worker-a.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        );
        if node["result"]["items"][0]["execution"]["free"]["slots"] == 2 {
            break;
        }
        assert!(Instant::now() < deadline, "slots were not released: {node}");
        thread::sleep(Duration::from_millis(50));
    }
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn a_slow_or_missing_service_yields_a_bounded_unavailable_error() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::write(dir.join("admin.token"), "a".repeat(64)).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let hang = thread::spawn(move || {
        if let Ok((socket, _)) = listener.accept() {
            thread::sleep(Duration::from_millis(800));
            drop(socket);
        }
    });
    let config = dir.join("slow.json");
    fs::write(
        &config,
        json!({
            "role": "coordinator",
            "node_id": "slow-node",
            "mode": "development",
            "management": {
                "address": "127.0.0.1:0",
                "identities": {"admin": {"role":"admin","tokenFile":"admin.token"}}
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        dir.join("slow-node.management.json"),
        json!({"address": address.to_string(), "nodeId": "slow-node", "role": "coordinator"})
            .to_string(),
    )
    .unwrap();
    let mut command = ProcessCommand::new(CLI);
    command
        .arg("--config")
        .arg(&config)
        .arg("--timeout-ms")
        .arg("120")
        .args(["capabilities", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null());
    let output = command.output().unwrap();
    assert_eq!(output.status.code(), Some(4));
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["ok"], false);
    assert_eq!(value["error"]["code"], "timeout");
    assert_eq!(value["error"]["kind"], "unavailable");
    assert_eq!(value["error"]["retryable"], true);
    hang.join().unwrap();

    // Once the discovery file is gone, the same call reports the node as
    // offline with a retryable unavailable error instead of hanging.
    fs::remove_file(dir.join("slow-node.management.json")).unwrap();
    let output = ProcessCommand::new(CLI)
        .arg("--config")
        .arg(&config)
        .args(["capabilities", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(4));
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["error"]["code"], "service_unavailable");
    assert_eq!(value["error"]["details"]["nodeId"], "slow-node");
}

fn probe_spec(job_id: &str, placement: Option<Value>) -> Value {
    let mut spec = json!({
        "jobId": job_id,
        "units": 1,
        "capability": "probe",
    });
    if let Some(placement) = placement {
        spec["placement"] = placement;
    }
    spec
}

#[test]
fn validate_submit_cancel_keep_constraints_idempotency_and_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"]["worker-b"].is_object());
    let _ = wait_health(&mut b, |v| v["lease"]["execution"].is_object());

    let spec = probe_spec(
        "only-a",
        Some(json!({"mode":"required","workerIds":["worker-a"]})),
    );
    let validated = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "validate", "--json"],
        Some(&spec),
    );
    assert_eq!(validated["result"]["valid"], true);
    assert_eq!(validated["result"]["wouldStart"], false);
    assert_eq!(validated["result"]["waitReason"], "placement_unavailable");
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["resources", "list", "job", "--json"],
            None,
        )["result"]["items"],
        json!([])
    );
    let started = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "only-a-1", "--json"],
        Some(&spec),
    );
    let execution_id = started["executionId"].clone();
    let run_id = started["result"]["run_id"].as_str().unwrap().to_owned();
    assert_eq!(started["result"]["state"], "Pending");
    assert_eq!(started["result"]["reason"], "placement_unavailable");
    assert_eq!(started["result"]["assignments"], json!([]));
    assert!(execution_id.as_str().unwrap().starts_with("op_"));
    assert_eq!(b.send("health")["lease"]["execution"]["starts"], 0);

    // Validate never occupies a slot: B still has both slots free.
    let b_health = b.send("health");
    assert_eq!(b_health["lease"]["execution"]["free"]["slots"], 2);
    let duplicated = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "only-a-1", "--json"],
        Some(&spec),
    );
    assert_eq!(duplicated["replayed"], true);
    assert_eq!(duplicated["executionId"], execution_id);
    assert_eq!(duplicated["result"]["run_id"], run_id);
    let (code, conflict) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "only-a-1", "--json"],
        Some(&probe_spec("only-a", None)),
    );
    assert_eq!(code, 1);
    assert_eq!(conflict["error"]["code"], "request_conflict");

    let a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let running = wait_run(&dir, &run_id, "Running");
    assert_eq!(running["assignments"][0]["worker"], "worker-a");

    let (viewer_code, viewer_denied) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &[
            "runs",
            "cancel",
            "--run-id",
            &run_id,
            "--request-id",
            "viewer-cancel",
            "--json",
        ],
        None,
    );
    assert_eq!(viewer_code, 3);
    assert_eq!(viewer_denied["error"]["code"], "permission_denied");
    assert_eq!(wait_run(&dir, &run_id, "Running")["state"], "Running");

    let cancelled = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "runs",
            "cancel",
            "--run-id",
            &run_id,
            "--request-id",
            "cancel-1",
            "--json",
        ],
        None,
    );
    let cancel_execution = cancelled["executionId"].clone();
    assert!(cancel_execution.is_string());
    let cancel_replay = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "runs",
            "cancel",
            "--run-id",
            &run_id,
            "--request-id",
            "cancel-1",
            "--json",
        ],
        None,
    );
    assert_eq!(cancel_replay["replayed"], true);
    assert_eq!(cancel_replay["executionId"], cancel_execution);
    let stopped = wait_run(&dir, &run_id, "Cancelled");
    assert_eq!(stopped["assignments"], json!([]));
    let operation = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "operations",
            "status",
            cancel_execution.as_str().unwrap(),
            "--json",
        ],
        None,
    );
    assert_eq!(operation["result"]["status"], "completed");
    assert_eq!(operation["result"]["operation"], "jobs.cancel");
    assert_eq!(operation["result"]["result"]["job_id"], "only-a");

    // A missing field is rejected before creating a job record.
    let (code, invalid) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "bad-field", "--json"],
        Some(&json!({"units":1,"capability":"probe"})),
    );
    assert_eq!(code, 2);
    assert_eq!(invalid["error"]["code"], "required_field");
    assert_eq!(invalid["error"]["path"], "/jobId");
    let (bad_code, bad_get) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "job", "bad-field", "--json"],
        None,
    );
    assert_eq!(bad_code, 1);
    assert_eq!(bad_get["error"]["code"], "resource_not_found");

    // The management store and completed/cancelled job records survive a
    // Coordinator restart; a retry with the same key returns the old receipt.
    c.child.kill().unwrap();
    c.child.wait().unwrap();
    let mut c = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    wait_health(&mut c, |v| v["workers"].as_object().unwrap().len() == 2);
    let replayed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "only-a-1", "--json"],
        Some(&spec),
    );
    assert_eq!(replayed["replayed"], true);
    assert_eq!(replayed["executionId"], execution_id);
    assert_eq!(replayed["result"]["job_id"], "only-a");
    let actual = wait_run(&dir, &run_id, "Cancelled");
    assert_eq!(actual["generation"], 1);

    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn plugin_catalog_dry_run_reload_and_plugin_jobs_work_through_cli() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let normalize = examples().join("normalize");
    let normalize_v2 = examples().join("normalize-v2");
    let install = json!({"path": normalize});
    let (viewer_code, viewer) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &[
            "invoke",
            "plugins.install",
            "--request-id",
            "viewer-install",
        ],
        Some(&install),
    );
    assert_eq!(viewer_code, 3);
    assert_eq!(viewer["error"]["code"], "permission_denied");
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["plugins", "list", "--json"],
            None,
        )["result"]["items"],
        json!([])
    );

    let installed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.install", "--request-id", "install-1"],
        Some(&install),
    );
    assert_eq!(installed["result"]["created"], true);
    assert_eq!(installed["result"]["revision"], 1);
    let plugin = installed["result"]["plugin"].clone();
    assert_eq!(plugin["id"], "org.flowra.example.normalize");
    let digest = plugin["digest"].as_str().unwrap().to_owned();
    assert_eq!(digest.len(), 64);
    let install_execution = installed["executionId"].clone();
    let replay = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.install", "--request-id", "install-1"],
        Some(&install),
    );
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["executionId"], install_execution);
    let (conflict_code, conflict) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.install", "--request-id", "install-1"],
        Some(&json!({"path": normalize_v2})),
    );
    assert_eq!(conflict_code, 1);
    assert_eq!(conflict["error"]["code"], "request_conflict");

    let listed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["plugins", "list", "--json"],
        None,
    );
    assert_eq!(listed["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["result"]["items"][0]["digest"], json!(digest));
    let shown = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "plugins",
            "show",
            "org.flowra.example.normalize@0.1.0",
            "--json",
        ],
        None,
    );
    assert_eq!(
        shown["result"]["resource"]["form"]["fields"][0]["key"],
        "column"
    );
    assert_eq!(
        shown["result"]["resource"]["form"]["fields"][0]["component"],
        "column-select"
    );
    assert_eq!(
        shown["result"]["resource"]["form"]["fields"][1]["default"],
        "clean_name"
    );
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &[
                "operations",
                "status",
                install_execution.as_str().unwrap(),
                "--json"
            ],
            None,
        )["result"]["status"],
        "completed"
    );

    // Dry-run of a plugin mutation must return a preview and leave the
    // catalog untouched; its execution record is inspectable.
    let toggle = json!({"id":"org.flowra.example.normalize","version":"0.1.0"});
    let dry = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.disable", "--dry-run", "--json"],
        Some(&toggle),
    );
    assert_eq!(dry["result"]["dryRun"], true);
    assert_eq!(dry["result"]["preview"]["enabled"], false);
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &["plugins", "list", "--json"],
            None,
        )["result"]["items"][0]["enabled"],
        true
    );
    assert_eq!(
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &[
                "operations",
                "status",
                dry["executionId"].as_str().unwrap(),
                "--json"
            ],
            None,
        )["result"]["status"],
        "dry_run"
    );

    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let _ = wait_health(&mut a, |v| v["lease"]["execution"].is_object());
    let spec = json!({
        "jobId": "cli-trim",
        "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
        "config": {"column": "name"},
        "input": {"records": [{"id": 1, "name": "  Ada  "}]}
    });
    let checked = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "validate", "--json"],
        Some(&spec),
    );
    assert_eq!(checked["result"]["valid"], true);
    assert_eq!(checked["result"]["wouldStart"], true);
    assert_eq!(checked["result"]["assignments"][0]["worker"], "worker-a");
    assert_eq!(
        checked["result"]["normalized"]["plugin"]["digest"],
        json!(digest)
    );
    let submitted = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "trim-1"],
        Some(&spec),
    );
    let run_id = submitted["result"]["run_id"].as_str().unwrap().to_owned();
    assert_eq!(submitted["result"]["plugin"]["digest"], json!(digest));
    let completed = wait_run(&dir, &run_id, "Completed");
    assert_eq!(completed["result"]["records"][0]["clean_name"], "Ada");
    assert_eq!(completed["plugin"]["version"], "0.1.0");
    assert_eq!(completed["plugin"]["digest"], json!(digest));

    let bad = json!({
        "jobId": "bad-plugin-config",
        "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
        "config": {"column": "name", "extra": 1},
        "input": {"records": []}
    });
    let (bad_code, bad) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "validate", "--json"],
        Some(&bad),
    );
    assert_eq!(bad_code, 2);
    assert_eq!(bad["error"]["code"], "unknown_field");
    assert_eq!(bad["error"]["path"], "/config/extra");
    assert_eq!(
        run_cli(
            &dir,
            "coordinator.json",
            None,
            &["resources", "get", "job", "bad-plugin-config", "--json"],
            None,
        )
        .0,
        1
    );

    let installed_v2 = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.install", "--request-id", "install-2"],
        Some(&json!({"path": normalize_v2})),
    );
    assert_eq!(installed_v2["result"]["plugin"]["version"], "0.2.0");
    let transforms = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["plugins", "list", "--filter", "type=transform", "--json"],
        None,
    );
    assert_eq!(transforms["result"]["items"].as_array().unwrap().len(), 2);
    let (filter_code, filter) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["plugins", "list", "--filter", "unknown=x", "--json"],
        None,
    );
    assert_eq!(filter_code, 2);
    assert_eq!(filter["error"]["code"], "unknown_filter");
    // The Worker still advertises the old registration snapshot until reload.
    let reload = ok_cli(
        &dir,
        "worker-a.json",
        None,
        &["invoke", "process.reload", "--request-id", "reload-1"],
        Some(&json!({})),
    );
    assert_eq!(reload["result"]["reloadScheduled"], true);
    wait_cli_nodes(&dir, |value| {
        value["result"]["items"][0]["resources"]["plugins"]
            .as_array()
            .is_some_and(|plugins| plugins.len() == 2)
    });
    let spec_v2 = json!({
        "jobId": "cli-trim-v2",
        "plugin": {"id": "org.flowra.example.normalize", "version": "0.2.0"},
        "config": {"column": "name"},
        "input": {"records": [{"id": 1, "name": "  Ada   Lovelace  "}]}
    });
    let submitted = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "trim-v2"],
        Some(&spec_v2),
    );
    let run_id_v2 = submitted["result"]["run_id"].as_str().unwrap().to_owned();
    let completed_v2 = wait_run(&dir, &run_id_v2, "Completed");
    assert_eq!(
        completed_v2["result"]["records"][0]["clean_name"],
        "Ada Lovelace"
    );

    // Disable and re-enable through the generic invoke endpoint.
    let disabled = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.disable", "--request-id", "disable-2"],
        Some(&json!({"id":"org.flowra.example.normalize","version":"0.2.0"})),
    );
    assert_eq!(disabled["result"]["enabled"], false);
    let enabled = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.enable", "--request-id", "enable-2"],
        Some(&json!({"id":"org.flowra.example.normalize","version":"0.2.0"})),
    );
    assert_eq!(enabled["result"]["enabled"], true);
    assert_eq!(enabled["result"]["revision"], 4);

    a.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn confirmations_expire_and_events_are_cursor_paged_and_audited() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = cluster_with_ttl(&dir, 2000);
    let (viewer_code, viewer) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &["invoke", "process.shutdown", "--request-id", "viewer-stop"],
        Some(&json!({})),
    );
    assert_eq!(viewer_code, 3);
    assert_eq!(viewer["error"]["code"], "permission_denied");
    let (missing_code, missing) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "stop-no-confirm",
        ],
        Some(&json!({})),
    );
    assert_eq!(missing_code, 3);
    assert_eq!(missing["error"]["code"], "confirmation_required");

    let dry = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "process.shutdown", "--dry-run", "--json"],
        Some(&json!({})),
    );
    assert_eq!(dry["result"]["dryRun"], true);
    assert_eq!(dry["result"]["preview"]["process"]["id"], "coordinator");
    assert_eq!(dry["result"]["preview"]["reversible"], false);
    let token = dry["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let expires = dry["result"]["confirmation"]["expiresAtMs"]
        .as_u64()
        .unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert!(expires > now);
    let dry_operation = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "operations",
            "status",
            dry["executionId"].as_str().unwrap(),
            "--json",
        ],
        None,
    );
    assert_eq!(dry_operation["result"]["status"], "dry_run");
    assert!(
        dry_operation["result"]["result"]["confirmation"]
            .get("token")
            .is_none()
    );
    let (bad_code, bad) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "stop-bad-token",
            "--confirm",
            "not-a-confirmation",
        ],
        Some(&json!({})),
    );
    assert_eq!(bad_code, 3);
    assert_eq!(bad["error"]["code"], "confirmation_invalid");
    // Wrong input with a valid token must not consume it.
    let (wrong_input_code, wrong_input) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "stop-wrong-input",
            "--confirm",
            &token,
        ],
        Some(&json!({"extra": true})),
    );
    assert_eq!(wrong_input_code, 3);
    assert_eq!(wrong_input["error"]["code"], "confirmation_invalid");
    std::thread::sleep(Duration::from_millis(2300));
    let (expired_code, expired) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "stop-expired",
            "--confirm",
            &token,
        ],
        Some(&json!({})),
    );
    assert_eq!(expired_code, 3);
    assert_eq!(expired["error"]["code"], "confirmation_expired");
    assert_eq!(
        run_cli(
            &dir,
            "coordinator.json",
            None,
            &["capabilities", "--json"],
            None,
        )
        .0,
        0
    );

    // Collect pages through the documented cursor until the stream is drained.
    let mut all_events = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    loop {
        let mut args = vec!["events", "list", "--limit", "3", "--json"];
        if let Some(cursor) = &cursor {
            args.push("--cursor");
            args.push(cursor);
        }
        let page = ok_cli(&dir, "coordinator.json", None, &args, None);
        let items = page["result"]["items"].as_array().unwrap().clone();
        all_events.extend(items);
        pages += 1;
        if page["result"]["hasMore"] != true {
            break;
        }
        cursor = Some(page["result"]["nextCursor"].as_str().unwrap().to_owned());
        assert!(pages < 100, "event pagination did not terminate");
    }
    assert!(pages > 1);
    assert!(all_events.len() >= 8);
    let mut previous = 0u64;
    for event in &all_events {
        let seq = event["seq"].as_u64().unwrap();
        assert!(
            seq > previous,
            "event sequence went backwards: {seq} after {previous}"
        );
        previous = seq;
    }
    let denied = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "events",
            "list",
            "--filter",
            "outcome=denied",
            "--limit",
            "200",
            "--json",
        ],
        None,
    );
    let details: Vec<&str> = denied["result"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["detail"].as_str())
        .collect();
    assert!(details.contains(&"permission_denied"));
    assert!(details.contains(&"confirmation_required"));
    assert!(details.contains(&"confirmation_invalid"));
    assert!(details.contains(&"confirmation_expired"));
    let text = serde_json::to_string(&all_events).unwrap();
    assert!(!text.contains(&admin_token(&dir)));
    let viewer_token = fs::read_to_string(dir.join("viewer.token")).unwrap();
    assert!(!text.contains(viewer_token.trim()));

    let dry = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "process.shutdown", "--dry-run", "--json"],
        Some(&json!({})),
    );
    let token = dry["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let stopped = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "stop-ok",
            "--confirm",
            &token,
        ],
        Some(&json!({})),
    );
    assert_eq!(stopped["result"]["shutdownScheduled"], true);
    let event = c.event();
    assert_eq!(event["event"], "stopped");
    assert_eq!(event["reason"], "management");
    let status = c.child.wait().unwrap();
    assert!(status.success());
    let (code, offline) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(code, 4);
    assert_eq!(offline["error"]["code"], "service_unavailable");
}

fn without_control(dir: &Path, source: &str, target: &str) -> PathBuf {
    let mut value: Value = serde_json::from_slice(&fs::read(dir.join(source)).unwrap()).unwrap();
    value.as_object_mut().unwrap().remove("control");
    let path = dir.join(target);
    fs::write(&path, value.to_string()).unwrap();
    path
}

#[test]
fn f01_no_control_mode_and_offline_config_validation_still_work() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    support::generate(&dir, 0, false).unwrap();
    without_control(&dir, "coordinator.json", "f01-coordinator.json");
    without_control(&dir, "worker-a.json", "f01-worker-a.json");
    let mut coordinator = Process::start(COORDINATOR, &dir.join("f01-coordinator.json"), true);
    let caps = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(caps["result"]["server"]["role"], "coordinator");
    let operations = caps["result"]["operations"].as_array().unwrap();
    assert_eq!(
        operations
            .iter()
            .find(|operation| operation["id"] == "jobs.cancel")
            .unwrap()["unavailableReason"],
        "dispatch_unavailable"
    );
    let process = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["resources", "list", "process", "--json"],
        None,
    );
    assert_eq!(
        process["result"]["items"][0]["config"]["controlConfigured"],
        false
    );
    assert_eq!(process["result"]["items"][0]["health"]["pending"], 0);
    assert_eq!(
        ok_cli(
            &dir,
            "f01-coordinator.json",
            None,
            &["plugins", "list", "--json"],
            None,
        )["result"]["items"],
        json!([])
    );
    let spec = probe_spec("legacy-cli", None);
    let checked = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["jobs", "validate", "--json"],
        Some(&spec),
    );
    assert_eq!(checked["result"]["valid"], true);
    assert_eq!(checked["result"]["wouldStart"], false);
    assert_eq!(checked["result"]["waitReason"], "no_available_worker");
    let submitted = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "f01-submit", "--json"],
        Some(&spec),
    );
    assert_eq!(submitted["result"]["state"], "Pending");
    assert_eq!(submitted["result"]["reason"], "no_available_worker");
    let replay = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "f01-submit", "--json"],
        Some(&spec),
    );
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["executionId"], submitted["executionId"]);
    let jobs = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["resources", "list", "job", "--json"],
        None,
    );
    assert_eq!(jobs["result"]["items"][0]["job_id"], "legacy-cli");
    assert_eq!(jobs["result"]["items"][0]["state"], "Pending");
    let (code, two) = run_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["jobs", "submit", "--request-id", "legacy-two", "--json"],
        Some(&json!({"jobId":"legacy-two","units":2,"capability":"probe"})),
    );
    assert_eq!(code, 4);
    assert_eq!(two["error"]["code"], "dispatch_unavailable");

    let mut worker = Process::start(WORKER, &dir.join("f01-worker-a.json"), true);
    let worker_caps = ok_cli(
        &dir,
        "f01-worker-a.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(worker_caps["result"]["server"]["role"], "worker");
    let worker_process = ok_cli(
        &dir,
        "f01-worker-a.json",
        None,
        &["resources", "get", "process", "worker-a", "--json"],
        None,
    );
    assert_eq!(
        worker_process["result"]["resource"]["health"]["registered"],
        false
    );
    assert_eq!(
        ok_cli(
            &dir,
            "f01-worker-a.json",
            None,
            &["resources", "list", "node", "--json"],
            None,
        )["result"]["items"],
        json!([])
    );

    let dry = ok_cli(
        &dir,
        "f01-worker-a.json",
        None,
        &["invoke", "process.shutdown", "--dry-run", "--json"],
        Some(&json!({})),
    );
    let token = dry["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let stopped = ok_cli(
        &dir,
        "f01-worker-a.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "f01-worker-stop",
            "--confirm",
            &token,
        ],
        Some(&json!({})),
    );
    assert_eq!(stopped["result"]["shutdownScheduled"], true);
    assert_eq!(worker.event()["event"], "stopped");
    assert!(worker.child.wait().unwrap().success());

    let dry = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["invoke", "process.shutdown", "--dry-run", "--json"],
        Some(&json!({})),
    );
    let token = dry["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let stopped = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "f01-coordinator-stop",
            "--confirm",
            &token,
        ],
        Some(&json!({})),
    );
    assert_eq!(stopped["result"]["shutdownScheduled"], true);
    assert_eq!(coordinator.event()["event"], "stopped");
    assert!(coordinator.child.wait().unwrap().success());
    let (offline_code, offline) = run_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["capabilities", "--json"],
        None,
    );
    assert_eq!(offline_code, 4);
    assert_eq!(offline["error"]["code"], "service_unavailable");
    assert_eq!(offline["error"]["details"]["nodeId"], "coordinator");
    let validated = ok_cli(
        &dir,
        "f01-coordinator.json",
        None,
        &["config", "validate", "--json"],
        None,
    );
    assert_eq!(validated["result"]["config"]["role"], "coordinator");
}

#[test]
fn f06_drafts_and_preview_are_available_through_the_ai_cli() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let installed = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "plugins.install", "--request-id", "f06-install"],
        Some(&json!({"path": examples().join("normalize")})),
    );
    assert_eq!(installed["ok"], true);
    let mut worker_a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let _ = wait_health(&mut worker_a, |v| v["lease"]["execution"].is_object());

    let draft_input = json!({
        "id": "draft-cli",
        "name": "CLI 草稿",
        "nodes": [{
            "id": "node-cli",
            "plugin": {"id":"org.flowra.example.normalize","version":"0.1.0"},
            "config": {"column":"name","extra":0,"flag":false,"empty":""}
        }],
        "edges": []
    });
    let created = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "drafts.save",
            "--request-id",
            "draft-save-1",
            "--json",
        ],
        Some(&draft_input),
    );
    assert_eq!(created["result"]["id"], "draft-cli");
    assert_eq!(created["result"]["revision"], 1);
    assert_eq!(created["result"]["nodes"][0]["config"]["extra"], 0);
    assert_eq!(created["result"]["nodes"][0]["config"]["flag"], false);
    assert_eq!(created["result"]["nodes"][0]["config"]["empty"], "");
    let replay = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "drafts.save",
            "--request-id",
            "draft-save-1",
            "--json",
        ],
        Some(&draft_input),
    );
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["executionId"], created["executionId"]);
    let (conflict_code, conflict) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "drafts.save",
            "--request-id",
            "draft-save-1",
            "--json",
        ],
        Some(&json!({
            "id":"draft-cli",
            "name":"同键不同内容",
            "nodes": draft_input["nodes"],
            "edges": []
        })),
    );
    assert_eq!(conflict_code, 1);
    assert_eq!(conflict["error"]["code"], "request_conflict");
    let list = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "list", "draft", "--json"],
        None,
    );
    assert_eq!(list["result"]["items"][0]["id"], "draft-cli");
    let get = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["resources", "get", "draft", "draft-cli", "--json"],
        None,
    );
    assert_eq!(get["result"]["resource"]["revision"], 1);

    let preview = json!({
        "plugin": {"id":"org.flowra.example.normalize","version":"0.1.0"},
        "config": {"column":"name"},
        "input": {"records": [{"id":1,"name":"  Ada  "}]}
    });
    let submitted = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "jobs.preview",
            "--request-id",
            "preview-cli-1",
            "--json",
        ],
        Some(&preview),
    );
    let job_id = submitted["result"]["job_id"].as_str().unwrap().to_owned();
    assert!(job_id.starts_with("preview-"));
    let run_id = submitted["result"]["run_id"].as_str().unwrap().to_owned();
    let completed = wait_run(&dir, &run_id, "Completed");
    assert_eq!(completed["result"]["records"][0]["clean_name"], "Ada");
    assert_eq!(completed["job_id"], job_id);

    let replay = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "jobs.preview",
            "--request-id",
            "preview-cli-1",
            "--json",
        ],
        Some(&preview),
    );
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["result"]["job_id"], job_id);
    let too_many = json!({
        "plugin": {"id":"org.flowra.example.normalize","version":"0.1.0"},
        "config": {"column":"name"},
        "input": {"records": (0..101).map(|id| json!({"id":id,"name":"  x  "})).collect::<Vec<_>>()}
    });
    let (limit_code, limited) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "invoke",
            "jobs.preview",
            "--request-id",
            "preview-cli-limit",
            "--json",
        ],
        Some(&too_many),
    );
    assert_eq!(limit_code, 2);
    assert_eq!(limited["error"]["code"], "preview_limit_exceeded");
    assert_eq!(limited["error"]["path"], "/input/records");

    worker_a.stop("shutdown");
    c.stop("shutdown");
}
