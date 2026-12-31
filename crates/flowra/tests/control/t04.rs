//! T04 integration coverage for the Cluster / Worker detail query surface.
//! Uses the real Coordinator + Worker processes and the JSON management CLI.

use super::{Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::{Command as ProcessCommand, Stdio};
use std::thread;
use std::time::{Duration, Instant};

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

fn worker(dir: &Path, id: &str) -> Process {
    Process::start(WORKER, &dir.join(format!("worker-{id}.json")), true)
}

fn node_items(dir: &Path, extra: &[&str]) -> Vec<Value> {
    let mut args = vec!["resources", "list", "node", "--json"];
    args.extend_from_slice(extra);
    ok_cli(dir, "coordinator.json", None, &args, None)["result"]["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn node_detail(dir: &Path, identity: Option<&str>, id: &str) -> Value {
    ok_cli(
        dir,
        "coordinator.json",
        identity,
        &["resources", "get", "node", id, "--json"],
        None,
    )["result"]["resource"]
        .clone()
}

fn wait_nodes(
    dir: &Path,
    predicate: impl Fn(&[Value]) -> bool,
    label: &str,
    timeout: Duration,
) -> Vec<Value> {
    let deadline = Instant::now() + timeout;
    loop {
        let items = node_items(dir, &[]);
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

#[test]
fn worker_detail_reports_identity_leases_samples_and_redacted_config() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut coordinator = start_cluster(&dir, true);
    let a = worker(&dir, "a");
    let b = worker(&dir, "b");
    wait_nodes(
        &dir,
        |items| items.len() == 2,
        "two workers registered",
        Duration::from_secs(15),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    let detail = loop {
        let detail = node_detail(&dir, None, "worker-a");
        if detail["samples"]["count"].as_u64().unwrap_or(0) >= 2 {
            break detail;
        }
        assert!(
            Instant::now() < deadline,
            "host samples did not arrive: {detail}"
        );
        thread::sleep(Duration::from_millis(150));
    };
    assert_eq!(detail["id"], "worker-a");
    assert_eq!(detail["role"], "worker");
    assert_eq!(detail["online"], true);
    assert_eq!(detail["status"], "online");
    assert_eq!(detail["protocolVersion"], 10);
    assert_eq!(detail["workerVersion"], env!("CARGO_PKG_VERSION"));
    assert!(detail["firstSeenAtMs"].as_u64().is_some());
    assert!(detail["lastSeenAtMs"].as_u64().unwrap() >= detail["firstSeenAtMs"].as_u64().unwrap());
    assert!(
        detail["leaseExpiresAtMs"].as_u64().unwrap()
            > detail["lastHeartbeatAtMs"].as_u64().unwrap()
    );
    assert!(detail["leaseRemainingMs"].as_u64().is_some());
    assert_eq!(detail["capacity"]["capacity"]["slots"], 2);
    assert_eq!(detail["capacity"]["used"]["slots"], 0);
    assert_eq!(detail["capacity"]["free"]["slots"], 2);
    // Samples are real host metrics; the first CPU/network rate may be absent
    // but memory/disk totals are present and nothing is invented.
    let samples = detail["samples"]["items"].as_array().unwrap();
    assert!(samples.len() >= 2);
    assert_eq!(detail["samples"]["intervalMs"], 2000);
    assert!(samples.windows(2).all(|pair| {
        pair[1]["sampledAtMs"].as_u64().unwrap() > pair[0]["sampledAtMs"].as_u64().unwrap()
    }));
    let last = samples.last().unwrap();
    assert!(
        last["memoryTotalBytes"]
            .as_u64()
            .is_some_and(|value| value > 0)
    );
    assert!(
        last["memoryUsedBytes"].as_u64().unwrap() <= last["memoryTotalBytes"].as_u64().unwrap()
    );
    assert!(
        last["diskTotalBytes"]
            .as_u64()
            .is_some_and(|value| value > 0)
    );
    assert!(
        last["cpuPercent"].is_null()
            || (last["cpuPercent"]
                .as_f64()
                .is_some_and(|value| (0.0..=100.0).contains(&value)))
    );
    // Registry vs runtime boundary and T08 real maintenance state.
    // T12: an online Worker reports the real, bounded runtime registry. The
    // idle Worker has no loaded plugin code; registration is still separate.
    assert_eq!(detail["plugins"]["runtime"]["available"], true);
    assert_eq!(detail["plugins"]["runtime"]["state"], "idle");
    assert_eq!(detail["plugins"]["runtime"]["loadedArtifacts"], 0);
    assert_eq!(detail["plugins"]["runtime"]["activeReferences"], 0);
    assert_eq!(detail["plugins"]["runtime"]["stale"], false);
    assert!(
        detail["plugins"]["runtime"]["artifacts"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(detail["plugins"]["usage"]["available"], true);
    assert_eq!(detail["maintenance"]["readOnly"], false);
    assert_eq!(detail["maintenance"]["available"], true);
    assert_eq!(detail["maintenance"]["state"], "active");
    assert_eq!(detail["maintenance"]["draining"], false);
    assert_eq!(detail["draining"], false);
    let actions = detail["maintenance"]["actions"].as_array().unwrap();
    let drain = actions
        .iter()
        .find(|action| action["id"] == "drain")
        .unwrap();
    assert_eq!(drain["enabled"], true);
    assert_eq!(drain["requiresConfirmation"], true);
    assert_eq!(drain["dryRun"], true);
    let resume = actions
        .iter()
        .find(|action| action["id"] == "resume")
        .unwrap();
    assert_eq!(resume["enabled"], false);
    assert_eq!(resume["reasonCode"], "not_draining");
    assert_eq!(detail["config"]["redacted"], true);
    let omitted = detail["config"]["omitted"].as_array().unwrap();
    for category in ["secrets", "tokens", "connectionStrings", "privateKeys"] {
        assert!(
            omitted.iter().any(|item| item == category),
            "missing {category}"
        );
    }
    let admin_token = fs::read_to_string(dir.join("admin.token")).unwrap();
    let viewer_token = fs::read_to_string(dir.join("viewer.token")).unwrap();
    let rendered = detail.to_string();
    assert!(!rendered.contains(admin_token.trim()));
    assert!(!rendered.contains(viewer_token.trim()));
    // Lifecycle and audit events with the new filters.
    let audit = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "events",
            "list",
            "--filter",
            "resourceType=node",
            "--filter",
            "resourceId=worker-a",
            "--limit",
            "20",
            "--json",
        ],
        None,
    );
    let audit_items = audit["result"]["items"].as_array().unwrap();
    assert!(!audit_items.is_empty());
    assert!(
        audit_items
            .iter()
            .all(|event| { event["resourceType"] == "node" && event["resourceId"] == "worker-a" })
    );
    // Dev-mode viewer keeps the existing read model (reads allowed, writes
    // denied); the TLS/restricted viewer and designer audit gates are covered
    // by the existing role tests and the T04 browser run.
    let viewer = node_detail(&dir, Some("viewer"), "worker-a");
    assert_eq!(viewer["tasks"]["available"], true);
    assert_eq!(viewer["events"]["available"], true);
    let (viewer_code, viewer_write) = run_cli(
        &dir,
        "coordinator.json",
        Some("viewer"),
        &[
            "invoke",
            "plugins.install",
            "--request-id",
            "t04-viewer-install",
            "--json",
        ],
        Some(&json!({"path": "examples/plugins/normalize"})),
    );
    assert_ne!(viewer_code, 0);
    assert_eq!(viewer_write["error"]["code"], "permission_denied");
    // Disconnect: default list stays online-only, detail keeps the last state.
    a.stop("shutdown");
    wait_nodes(
        &dir,
        |items| items.len() == 1 && items[0]["id"] == "worker-b",
        "worker-a offline in default list",
        Duration::from_secs(10),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let offline = loop {
        let detail = node_detail(&dir, None, "worker-a");
        if detail["online"] == false {
            break detail;
        }
        assert!(Instant::now() < deadline, "worker-a did not turn offline");
        thread::sleep(Duration::from_millis(80));
    };
    assert_eq!(offline["status"], "offline");
    assert!(offline["lastSeenAtMs"].as_u64().is_some());
    assert!(offline["lastOfflineAtMs"].as_u64().is_some());
    assert!(offline["leaseRemainingMs"].is_null());
    assert!(offline["onlineForMs"].is_null());
    assert!(offline["samples"]["count"].as_u64().unwrap() >= 2);
    let with_offline = node_items(&dir, &["--filter", "includeOffline=true"]);
    assert_eq!(with_offline.len(), 2);
    let offline_item = with_offline
        .iter()
        .find(|item| item["id"] == "worker-a")
        .unwrap();
    assert_eq!(offline_item["online"], false);
    assert_eq!(offline_item["status"], "offline");
    assert!(offline_item["lastSeenAtMs"].as_u64().is_some());
    assert!(offline_item["lastOfflineAtMs"].as_u64().is_some());
    // Unknown worker is a recoverable not-found error.
    let (missing_code, missing) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "get",
            "node",
            "worker-does-not-exist",
            "--json",
        ],
        None,
    );
    assert_ne!(missing_code, 0);
    assert_eq!(missing["error"]["code"], "resource_not_found");
    let _ = wait_health(&mut coordinator, |value| {
        value["workers"]["worker-b"].is_object()
    });
    b.stop("shutdown");
    coordinator.stop("shutdown");
}

#[test]
fn worker_task_filters_page_current_and_history_with_bounded_scan() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let coordinator = start_cluster(&dir, true);
    let _a = worker(&dir, "a");
    wait_nodes(
        &dir,
        |items| items.len() == 1 && items[0]["id"] == "worker-a",
        "worker-a registered",
        Duration::from_secs(15),
    );
    // Each probe job occupies the Worker's single slot; run and cancel one at
    // a time so every terminal job has a real worker-a binding.
    for index in 0..6 {
        let job_id = format!("t04-job-{index}");
        let submit = ok_cli(
            &dir,
            "coordinator.json",
            None,
            &[
                "jobs",
                "submit",
                "--request-id",
                &format!("t04-submit-{index}"),
                "--json",
            ],
            Some(&json!({"jobId": job_id, "units": 1, "capability": "probe"})),
        );
        let run_id = submit["result"]["run_id"].as_str().unwrap().to_owned();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let status = ok_cli(
                &dir,
                "coordinator.json",
                None,
                &["runs", "status", "--run-id", &run_id, "--json"],
                None,
            );
            if status["result"]["state"] == "Running" {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} never started: {status}"
            );
            thread::sleep(Duration::from_millis(60));
        }
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &[
                "runs",
                "cancel",
                "--run-id",
                &run_id,
                "--request-id",
                &format!("t04-cancel-{index}"),
                "--json",
            ],
            None,
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let status = ok_cli(
                &dir,
                "coordinator.json",
                None,
                &["runs", "status", "--run-id", &run_id, "--json"],
                None,
            );
            if status["result"]["state"] == "Cancelled" {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} never cancelled: {status}"
            );
            thread::sleep(Duration::from_millis(60));
        }
    }
    // Two live jobs (the Worker has 2 slots) for current-allocation paging.
    for index in 0..2 {
        ok_cli(
            &dir,
            "coordinator.json",
            None,
            &[
                "jobs",
                "submit",
                "--request-id",
                &format!("t04-live-{index}"),
                "--json",
            ],
            Some(&json!({"jobId": format!("t04-live-{index}"), "units": 1, "capability": "probe"})),
        );
    }
    let list = |extra: &[&str]| {
        let mut args = vec![
            "resources",
            "list",
            "job",
            "--filter",
            "worker=worker-a",
            "--json",
        ];
        args.extend_from_slice(extra);
        ok_cli(&dir, "coordinator.json", None, &args, None)["result"].clone()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let current = list(&[
            "--filter",
            "scope=current",
            "--filter",
            "page=1",
            "--limit",
            "50",
        ]);
        if current["total"].as_u64() == Some(2) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "current allocations did not converge: {current}"
        );
        thread::sleep(Duration::from_millis(80));
    }
    let current_page1 = list(&[
        "--filter",
        "scope=current",
        "--filter",
        "page=1",
        "--limit",
        "1",
    ]);
    assert_eq!(current_page1["items"].as_array().unwrap().len(), 1);
    assert_eq!(current_page1["page"], 1);
    assert_eq!(current_page1["pageSize"], 1);
    assert_eq!(current_page1["hasMore"], true);
    assert_eq!(current_page1["total"], 2);
    let current_page2 = list(&[
        "--filter",
        "scope=current",
        "--filter",
        "page=2",
        "--limit",
        "1",
    ]);
    assert_eq!(current_page2["items"].as_array().unwrap().len(), 1);
    assert_eq!(current_page2["hasMore"], false);
    // Six terminal jobs are now paged as 3 + 3.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let history = list(&[
            "--filter",
            "scope=history",
            "--filter",
            "page=1",
            "--limit",
            "3",
        ]);
        if history["items"].as_array().unwrap().len() == 3
            && history["hasMore"] == true
            && history["scanLimited"] == false
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "history did not converge: {history}"
        );
        thread::sleep(Duration::from_millis(80));
    }
    let history_page1 = list(&[
        "--filter",
        "scope=history",
        "--filter",
        "page=1",
        "--limit",
        "3",
    ]);
    assert!(
        history_page1["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|job| {
                job["state"] == "Cancelled"
                    && job["assignments"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .chain(job["previous"].as_array().unwrap())
                        .any(|binding| binding["worker"] == "worker-a")
            })
    );
    let history_page2 = list(&[
        "--filter",
        "scope=history",
        "--filter",
        "page=2",
        "--limit",
        "3",
    ]);
    assert_eq!(history_page2["items"].as_array().unwrap().len(), 3);
    assert_eq!(history_page2["hasMore"], false);
    assert_eq!(history_page2["scanLimited"], false);
    // Cursor mode remains available for the same worker filter.
    let cursor_page = list(&["--filter", "scope=history", "--limit", "2"]);
    assert_eq!(cursor_page["items"].as_array().unwrap().len(), 2);
    assert_eq!(cursor_page["hasMore"], true);
    let cursor_next = cursor_page["nextCursor"].as_str().unwrap();
    let cursor_next_page = list(&[
        "--filter",
        "scope=history",
        "--limit",
        "2",
        "--cursor",
        cursor_next,
    ]);
    assert_eq!(cursor_next_page["items"].as_array().unwrap().len(), 2);
    let current_after = list(&[
        "--filter",
        "scope=current",
        "--filter",
        "page=1",
        "--limit",
        "50",
    ]);
    assert_eq!(current_after["total"], 2);
    // Invalid paging inputs are rejected explicitly.
    let (bad_code, bad) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "job",
            "--filter",
            "worker=worker-a",
            "--filter",
            "scope=bogus",
            "--json",
        ],
        None,
    );
    assert_ne!(bad_code, 0);
    assert_eq!(bad["error"]["code"], "invalid_scope");
    let (page_code, page_error) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "resources",
            "list",
            "job",
            "--filter",
            "worker=worker-a",
            "--filter",
            "page=0",
            "--json",
        ],
        None,
    );
    assert_ne!(page_code, 0);
    assert_eq!(page_error["error"]["code"], "invalid_page");
    coordinator.stop("shutdown");
}
