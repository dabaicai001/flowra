//! T08 integration coverage: real Worker drain/resume with scheduler
//! invariants, permissions, confirmation/idempotency/audit, read-only workbench,
//! derived alerts and audit search on real Coordinator + Worker processes.

use super::{Process, WORKER};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command as ProcessCommand, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const COORDINATOR: &str = env!("CARGO_BIN_EXE_flowra-coordinator");
const CLI: &str = env!("CARGO_BIN_EXE_flowra");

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

fn invoke(
    dir: &Path,
    identity: Option<&str>,
    operation: &str,
    request_id: &str,
    input: &Value,
) -> (i32, Value) {
    run_cli(
        dir,
        "coordinator.json",
        identity,
        &["invoke", operation, "--request-id", request_id, "--json"],
        Some(input),
    )
}

fn ok_invoke(
    dir: &Path,
    identity: Option<&str>,
    operation: &str,
    request_id: &str,
    input: &Value,
) -> Value {
    let (code, value) = invoke(dir, identity, operation, request_id, input);
    assert_eq!(code, 0, "{operation} failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn dry_run(dir: &Path, identity: Option<&str>, operation: &str, input: &Value) -> Value {
    let (code, value) = run_cli(
        dir,
        "coordinator.json",
        identity,
        &["invoke", operation, "--dry-run", "--json"],
        Some(input),
    );
    assert_eq!(code, 0, "{operation} dry-run failed: {value}");
    assert_eq!(value["ok"], true, "{value}");
    value
}

fn confirm(
    dir: &Path,
    identity: Option<&str>,
    operation: &str,
    request_id: &str,
    token: &str,
    input: &Value,
) -> (i32, Value) {
    run_cli(
        dir,
        "coordinator.json",
        identity,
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
    )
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

fn node_items(dir: &Path) -> Vec<Value> {
    ok_cli(
        dir,
        "coordinator.json",
        None,
        &["resources", "list", "node", "--json"],
        None,
    )["result"]["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn job(dir: &Path, id: &str) -> Value {
    ok_cli(
        dir,
        "coordinator.json",
        None,
        &["resources", "get", "job", id, "--json"],
        None,
    )["result"]["resource"]
        .clone()
}

fn wait_until<T>(label: &str, timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "{label} timed out");
        thread::sleep(Duration::from_millis(120));
    }
}

struct Cluster {
    _coordinator: Process,
    _workers: Vec<Process>,
}

fn start_t08_cluster(dir: &Path) -> Cluster {
    super::support::generate(dir, 0, true).unwrap();
    fs::write(dir.join("operator.token"), "o".repeat(64)).unwrap();
    fs::write(dir.join("designer.token"), "d".repeat(64)).unwrap();
    let mut coordinator = read_json(&dir.join("coordinator.json"));
    coordinator["management"]["identities"]["operator"] =
        json!({"role": "operator", "tokenFile": "operator.token"});
    coordinator["management"]["identities"]["designer"] =
        json!({"role": "designer", "tokenFile": "designer.token"});
    write_json(dir, "coordinator.json", &coordinator);
    let coordinator_process = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let address = coordinator_process
        .address
        .as_ref()
        .expect("coordinator control address");
    let mut workers = Vec::new();
    for name in ["worker-a", "worker-b"] {
        let file = dir.join(format!("{name}.json"));
        let mut config = read_json(&file);
        config["control"]["address"] = json!(address);
        write_json(dir, &format!("{name}.json"), &config);
        workers.push(Process::start(WORKER, &file, true));
    }
    let cluster = Cluster {
        _coordinator: coordinator_process,
        _workers: workers,
    };
    wait_until("two Workers registered", Duration::from_secs(15), || {
        let items = node_items(dir);
        (items.len() == 2).then_some(())
    });
    cluster
}

fn probe_job(id: &str, placement: Value) -> Value {
    json!({"jobId": id, "units": 1, "capability": "probe", "placement": placement})
}

#[test]
fn maintenance_drain_resume_audit_and_workbench_alerts() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let cluster = start_t08_cluster(&dir);
    let _keep = cluster;

    // Fill worker-a (2 slots) with real long-running probe allocations and keep
    // one strict pinned job waiting for a third slot on the same node.
    let old1 = ok_invoke(
        &dir,
        None,
        "jobs.submit",
        "t08-old1",
        &probe_job(
            "t08-old1",
            json!({"mode":"required","workerIds":["worker-a"]}),
        ),
    );
    let old2 = ok_invoke(
        &dir,
        None,
        "jobs.submit",
        "t08-old2",
        &probe_job(
            "t08-old2",
            json!({"mode":"required","workerIds":["worker-a"]}),
        ),
    );
    assert_eq!(old1["result"]["state"], "Reserving", "{old1}");
    assert_eq!(old2["result"]["state"], "Reserving", "{old2}");
    for id in ["t08-old1", "t08-old2"] {
        wait_until(
            &format!("{id} running on worker-a"),
            Duration::from_secs(10),
            || {
                let job = job(&dir, id);
                (job["state"] == "Running").then_some(())
            },
        );
    }
    let pin1 = ok_invoke(
        &dir,
        None,
        "jobs.submit",
        "t08-pin1",
        &probe_job(
            "t08-pin1",
            json!({"mode":"required","workerIds":["worker-a"]}),
        ),
    );
    assert_eq!(pin1["result"]["state"], "Pending", "{pin1}");
    assert_eq!(
        pin1["result"]["reason"], "insufficient_resources",
        "third pinned probe must wait for a free slot: {pin1}"
    );
    // A 3-unit job needing 2 slots per unit cannot fit on two 2-slot nodes
    // (each node can host at most one unit): a real capacity/backpressure case.
    let capacity = ok_invoke(
        &dir,
        None,
        "jobs.submit",
        "t08-capacity",
        &json!({
            "jobId":"t08-capacity","units":3,"capability":"probe",
            "perUnit":{"slots":2,"cpuMillis":1000,"memoryMiB":512}
        }),
    );
    assert_eq!(capacity["result"]["state"], "Pending", "{capacity}");
    assert_eq!(
        capacity["result"]["reason"], "insufficient_resources",
        "{capacity}"
    );
    assert!(
        capacity["result"]["blocked"]["nodes"]
            .as_array()
            .is_some_and(|nodes| nodes.len() == 2),
        "blocked nodes should list both real Workers: {capacity}"
    );

    // Workbench and alerts are derived from real scheduler/node data.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let window = json!({"from": now.saturating_sub(3_600_000), "to": now + 60_000});
    let overview = ok_invoke(&dir, None, "workbench.overview", "t08-overview-1", &window);
    let result = &overview["result"];
    assert_eq!(result["schema"], "flowra.workbench@1");
    assert_eq!(result["nodes"]["summary"]["online"], 2, "{result}");
    assert_eq!(result["nodes"]["summary"]["draining"], 0);
    assert!(
        result["tasks"]["pending"]["count"].as_u64().unwrap() >= 2,
        "{result}"
    );
    let alert_kinds: Vec<&str> = result["alerts"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["kind"].as_str())
        .collect();
    assert!(
        alert_kinds.contains(&"capacity_pressure"),
        "expected capacity alert, got {alert_kinds:?}"
    );
    assert_eq!(result["permissions"]["audit"], true);
    assert_eq!(result["permissions"]["maintenance"], true);
    let capacity_alerts = ok_invoke(
        &dir,
        None,
        "alerts.list",
        "t08-alerts-cap",
        &json!({"kind":"capacity_pressure","severity":"warning","limit":50}),
    );
    let capacity_items = capacity_alerts["result"]["items"].as_array().unwrap();
    assert!(
        capacity_items
            .iter()
            .any(|item| item["objectType"] == "job" && item["objectId"] == "t08-capacity"),
        "{capacity_alerts}"
    );
    assert!(
        capacity_items
            .iter()
            .all(|item| item["evidence"]["reason"].as_str().is_some()),
        "capacity evidence must not be fabricated"
    );

    // Operator can read the workbench but cannot read audit events; viewer and
    // designer cannot use maintenance writes.
    let (code, viewer_overview) = invoke(
        &dir,
        Some("viewer"),
        "workbench.overview",
        "t08-v-overview",
        &json!({}),
    );
    assert_eq!(code, 0, "{viewer_overview}");
    assert_eq!(
        viewer_overview["result"]["permissions"]["maintenance"],
        false
    );
    let (code, designer_overview) = invoke(
        &dir,
        Some("designer"),
        "workbench.overview",
        "t08-d-overview",
        &json!({}),
    );
    assert_eq!(code, 0, "{designer_overview}");
    assert_eq!(designer_overview["result"]["permissions"]["audit"], false);
    assert_eq!(designer_overview["result"]["permissions"]["sync"], false);
    assert_eq!(
        designer_overview["result"]["alerts"]["sources"]["syncs"]["available"],
        false
    );
    let (_, operator_overview) = invoke(
        &dir,
        Some("operator"),
        "workbench.overview",
        "t08-o-overview",
        &json!({}),
    );
    assert_eq!(operator_overview["result"]["permissions"]["audit"], false);
    assert_eq!(operator_overview["result"]["events"]["available"], false);
    for (identity, label) in [("viewer", "viewer"), ("designer", "designer")] {
        let (code, denied) = invoke(
            &dir,
            Some(identity),
            "nodes.drain",
            &format!("t08-denied-drain-{label}"),
            &json!({"nodeId":"worker-a"}),
        );
        assert_ne!(code, 0, "{label} unexpectedly drained: {denied}");
        assert_eq!(denied["error"]["code"], "permission_denied", "{denied}");
    }
    let (code, denied_events) = invoke(
        &dir,
        Some("operator"),
        "events.search",
        "t08-o-events",
        &json!({}),
    );
    assert_ne!(code, 0, "{denied_events}");
    assert_eq!(
        denied_events["error"]["code"], "permission_denied",
        "{denied_events}"
    );
    let (code, denied_designer_events) = invoke(
        &dir,
        Some("designer"),
        "events.search",
        "t08-d-events",
        &json!({}),
    );
    assert_ne!(code, 0, "{denied_designer_events}");
    assert_eq!(
        denied_designer_events["error"]["code"], "permission_denied",
        "{denied_designer_events}"
    );
    assert_eq!(node_detail(&dir, None, "worker-a")["draining"], false);

    // Dry-run drain shows real impact and strict-pinned non-migratable jobs.
    let drain_input = json!({"nodeId":"worker-a","reason":"T08 维护演练"});
    let preview = dry_run(&dir, None, "nodes.drain", &drain_input);
    let plan = &preview["result"]["preview"];
    assert_eq!(plan["action"], "drain");
    assert_eq!(plan["nodeId"], "worker-a");
    assert_eq!(plan["currentState"], "active");
    assert_eq!(plan["nextState"], "draining");
    assert_eq!(plan["effect"]["stopsNewDispatches"], true);
    assert_eq!(plan["effect"]["migratesRunningJobs"], false);
    assert_eq!(plan["impact"]["currentAssignments"], 2, "{plan}");
    let current_ids: Vec<&str> = plan["impact"]["currentJobs"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["jobId"].as_str())
        .collect();
    assert!(
        current_ids.contains(&"t08-old1") && current_ids.contains(&"t08-old2"),
        "{plan}"
    );
    assert_eq!(plan["impact"]["strictPinnedCount"], 1, "{plan}");
    assert_eq!(
        plan["impact"]["strictPinnedWaiting"][0]["jobId"], "t08-pin1",
        "{plan}"
    );
    assert!(
        plan["impact"]["affectedJobIds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item == "t08-pin1"),
        "{plan}"
    );
    assert!(
        plan["warnings"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );
    let token = preview["result"]["confirmation"]["token"]
        .as_str()
        .expect("confirmation token")
        .to_owned();
    assert!(token.len() >= 32);
    // A second dry-run token is used to prove the execute path rejects a
    // duplicate drain after the first one succeeded (not merely an invalid token).
    let second_preview = dry_run(&dir, None, "nodes.drain", &drain_input);
    let second_token = second_preview["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();

    let (code, missing_confirm) = invoke(
        &dir,
        None,
        "nodes.drain",
        "t08-drain-noconfirm",
        &drain_input,
    );
    assert_ne!(code, 0, "{missing_confirm}");
    assert_eq!(
        missing_confirm["error"]["code"], "confirmation_required",
        "{missing_confirm}"
    );
    assert_eq!(node_detail(&dir, None, "worker-a")["draining"], false);

    // Confirmed drain: records actor, request id, confirmation and final result.
    let (code, drained) = confirm(
        &dir,
        None,
        "nodes.drain",
        "t08-drain-1",
        &token,
        &drain_input,
    );
    assert_eq!(code, 0, "{drained}");
    assert_eq!(drained["ok"], true, "{drained}");
    let result = &drained["result"];
    assert_eq!(result["action"], "drain");
    assert_eq!(result["nodeId"], "worker-a");
    assert_eq!(result["state"], "draining");
    assert_eq!(result["previousState"], "active");
    assert_eq!(result["changed"], true);
    assert_eq!(result["actor"], "admin");
    assert_eq!(result["requestId"], "t08-drain-1");
    assert_eq!(result["confirmed"], true);
    assert_eq!(result["dispatchRefreshed"], true, "{result}");
    assert!(
        result["operationId"]
            .as_str()
            .is_some_and(|id| id.starts_with("op_"))
    );
    assert_eq!(result["impact"]["currentAssignments"], 2);
    assert!(result["revision"].as_u64().is_some_and(|value| value >= 1));
    assert_eq!(result["node"]["draining"], true);

    let detail = node_detail(&dir, None, "worker-a");
    assert_eq!(detail["draining"], true);
    assert_eq!(detail["maintenance"]["state"], "draining");
    assert_eq!(detail["maintenance"]["available"], true);
    assert_eq!(detail["maintenance"]["readOnly"], false);
    assert_eq!(detail["maintenance"]["actor"], "admin");
    assert_eq!(detail["maintenance"]["requestId"], "t08-drain-1");
    assert_eq!(detail["maintenance"]["confirmed"], true);
    assert_eq!(detail["maintenance"]["operationId"], result["operationId"]);
    assert_eq!(detail["maintenance"]["actions"][0]["id"], "drain");
    assert_eq!(detail["maintenance"]["actions"][0]["enabled"], false);
    assert_eq!(
        detail["maintenance"]["actions"][0]["reasonCode"],
        "already_draining"
    );
    assert_eq!(detail["maintenance"]["actions"][1]["id"], "resume");
    assert_eq!(detail["maintenance"]["actions"][1]["enabled"], true);
    assert!(
        detail["maintenance"]["history"]
            .as_array()
            .is_some_and(|items| items.len() == 1 && items[0]["requestId"] == "t08-drain-1"),
        "{detail}"
    );
    let list = node_items(&dir);
    assert_eq!(
        list.iter().find(|item| item["id"] == "worker-a").unwrap()["draining"],
        true
    );
    assert_eq!(
        list.iter().find(|item| item["id"] == "worker-b").unwrap()["draining"],
        false
    );

    // While draining: a new auto job goes to worker-b; a strict pin to
    // worker-a waits with `node_draining`; the running allocations are untouched.
    wait_until(
        "t08-pin1 waiting on drained node",
        Duration::from_secs(10),
        || {
            let job = job(&dir, "t08-pin1");
            (job["state"] == "Pending" && job["reason"] == "node_draining").then_some(())
        },
    );
    let auto = ok_invoke(
        &dir,
        None,
        "jobs.submit",
        "t08-auto1",
        &probe_job("t08-auto1", json!({"mode":"auto"})),
    );
    assert_eq!(auto["result"]["state"], "Reserving", "{auto}");
    assert_eq!(
        auto["result"]["assignments"][0]["worker"], "worker-b",
        "{auto}"
    );
    let pin2 = ok_invoke(
        &dir,
        None,
        "jobs.submit",
        "t08-pin2",
        &probe_job(
            "t08-pin2",
            json!({"mode":"required","workerIds":["worker-a"]}),
        ),
    );
    assert_eq!(pin2["result"]["state"], "Pending", "{pin2}");
    assert_eq!(pin2["result"]["reason"], "node_draining", "{pin2}");
    assert_eq!(job(&dir, "t08-old1")["state"], "Running");
    assert_eq!(job(&dir, "t08-old2")["state"], "Running");

    // Duplicate drain with a fresh confirmation is rejected explicitly; replay
    // of the same request id is idempotent; a changed body conflicts.
    let (code, duplicate) = confirm(
        &dir,
        None,
        "nodes.drain",
        "t08-drain-2",
        &second_token,
        &drain_input,
    );
    assert_ne!(code, 0, "{duplicate}");
    assert_eq!(
        duplicate["error"]["code"], "node_already_draining",
        "{duplicate}"
    );
    let replay = ok_invoke(&dir, None, "nodes.drain", "t08-drain-1", &drain_input);
    assert_eq!(replay["replayed"], true, "{replay}");
    assert_eq!(replay["result"]["state"], "draining");
    let (code, conflict) = invoke(
        &dir,
        None,
        "nodes.drain",
        "t08-drain-1",
        &json!({"nodeId":"worker-a","reason":"different"}),
    );
    assert_ne!(code, 0, "{conflict}");
    assert_eq!(conflict["error"]["code"], "request_conflict", "{conflict}");

    // Operation record + audit trail: actor, request id, confirmation result,
    // denied attempts and the replayed duplicate.
    let operation_id = result["operationId"].as_str().unwrap();
    let operation = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &["operations", "status", operation_id, "--json"],
        None,
    );
    assert_eq!(operation["result"]["operation"], "nodes.drain");
    assert_eq!(operation["result"]["status"], "completed");
    assert_eq!(operation["result"]["identity"], "admin");
    assert_eq!(operation["result"]["requestId"], "t08-drain-1");
    assert_eq!(operation["result"]["result"]["state"], "draining");
    let audit = ok_invoke(
        &dir,
        None,
        "events.search",
        "t08-audit-1",
        &json!({"operation":"nodes.drain","resourceType":"node","resourceId":"worker-a","limit":50}),
    );
    let events = audit["result"]["items"].as_array().unwrap();
    let audit_has = |outcome: &str, request_id: &str, detail: Option<&str>| {
        events.iter().any(|event| {
            event["outcome"] == outcome
                && event["requestId"] == request_id
                && detail.is_none_or(|detail| event["detail"] == detail)
        })
    };
    assert!(audit_has("ok", "t08-drain-1", None), "{audit}");
    assert!(
        audit_has("error", "t08-drain-2", Some("node_already_draining")),
        "{audit}"
    );
    assert!(audit_has("replayed", "t08-drain-1", None), "{audit}");
    assert!(
        audit_has(
            "denied",
            "t08-drain-noconfirm",
            Some("confirmation_required")
        ),
        "{audit}"
    );
    assert!(
        audit_has(
            "denied",
            "t08-denied-drain-viewer",
            Some("permission_denied")
        ),
        "{audit}"
    );
    assert!(
        audit_has(
            "denied",
            "t08-denied-drain-designer",
            Some("permission_denied")
        ),
        "{audit}"
    );
    assert!(
        events
            .iter()
            .all(|event| event["operation"] == "nodes.drain"),
        "{audit}"
    );
    let filtered = run_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "events",
            "search",
            "--filter",
            "operation=nodes.drain",
            "--filter",
            "requestId=t08-drain-1",
            "--limit",
            "1",
            "--json",
        ],
        None,
    );
    assert_eq!(filtered.0, 0, "{filtered:?}");
    assert_eq!(filtered.1["ok"], true, "{filtered:?}");
    assert_eq!(filtered.1["result"]["items"].as_array().unwrap().len(), 1);
    assert!(filtered.1["result"]["hasMore"].as_bool().unwrap());
    assert_eq!(filtered.1["result"]["items"][0]["requestId"], "t08-drain-1");
    let retention = &filtered.1["result"]["retention"];
    assert_eq!(retention["available"], true, "{retention}");
    assert!(
        retention["events"]
            .as_u64()
            .is_some_and(|events| events >= 5)
    );
    assert!(retention["newestAtMs"].as_u64().is_some());
    let page2 = ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "events",
            "search",
            "--filter",
            "operation=nodes.drain",
            "--filter",
            "requestId=t08-drain-1",
            "--limit",
            "1",
            "--page",
            "2",
            "--json",
        ],
        None,
    );
    assert_eq!(page2["result"]["page"], 2);
    assert_eq!(page2["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(page2["result"]["items"][0]["outcome"], "replayed");
    let by_outcome = ok_invoke(
        &dir,
        None,
        "events.search",
        "t08-audit-2",
        &json!({"operation":"nodes.drain","outcome":"denied","limit":20}),
    );
    assert_eq!(
        by_outcome["result"]["items"].as_array().unwrap().len(),
        3,
        "{by_outcome}"
    );
    assert!(
        by_outcome["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["outcome"] == "denied"),
        "{by_outcome}"
    );
    let future = ok_invoke(
        &dir,
        None,
        "events.search",
        "t08-audit-3",
        &json!({"operation":"nodes.drain","from": now + 3_600_000, "limit":20}),
    );
    assert_eq!(future["result"]["items"].as_array().unwrap().len(), 0);
    assert_eq!(future["result"]["total"], 0);

    // Free one slot on worker-a, then resume: the strict pin is placed on its
    // original required node by the original scheduling rule.
    let old1_run = job(&dir, "t08-old1")["run_id"].as_str().unwrap().to_owned();
    ok_cli(
        &dir,
        "coordinator.json",
        None,
        &[
            "runs",
            "cancel",
            "--run-id",
            &old1_run,
            "--request-id",
            "t08-cancel-old1",
            "--json",
        ],
        None,
    );
    wait_until("worker-a frees one slot", Duration::from_secs(15), || {
        let detail = node_detail(&dir, None, "worker-a");
        (detail["capacity"]["free"]["slots"] == 1).then_some(())
    });
    assert_eq!(
        job(&dir, "t08-pin1")["reason"],
        "node_draining",
        "drain must keep the strict pin waiting even with a free slot"
    );
    let resume_preview = dry_run(&dir, None, "nodes.resume", &json!({"nodeId":"worker-a"}));
    let resume_plan = &resume_preview["result"]["preview"];
    assert_eq!(resume_plan["action"], "resume");
    assert_eq!(resume_plan["currentState"], "draining");
    assert_eq!(resume_plan["nextState"], "active");
    assert_eq!(resume_plan["effect"]["stopsNewDispatches"], false);
    assert_eq!(resume_plan["effect"]["migratesRunningJobs"], false);
    let resume_token = resume_preview["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, resumed) = confirm(
        &dir,
        None,
        "nodes.resume",
        "t08-resume-1",
        &resume_token,
        &json!({"nodeId":"worker-a"}),
    );
    assert_eq!(code, 0, "{resumed}");
    assert_eq!(resumed["ok"], true, "{resumed}");
    let r = &resumed["result"];
    assert_eq!(r["action"], "resume");
    assert_eq!(r["state"], "active");
    assert_eq!(r["previousState"], "draining");
    assert_eq!(r["actor"], "admin");
    assert_eq!(r["requestId"], "t08-resume-1");
    assert_eq!(r["confirmed"], true);
    assert_eq!(r["dispatchRefreshed"], true, "{r}");
    wait_until(
        "strict pinned job resumes on worker-a",
        Duration::from_secs(15),
        || {
            let job = job(&dir, "t08-pin1");
            let assigned = job["assignments"]
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["worker"] == "worker-a"));
            (assigned
                && ["Reserving", "Starting", "Running"]
                    .contains(&job["state"].as_str().unwrap_or("")))
            .then_some(())
        },
    );
    assert_eq!(job(&dir, "t08-pin2")["state"], "Pending");
    let (code, resume_again) = run_cli(
        &dir,
        "coordinator.json",
        None,
        &["invoke", "nodes.resume", "--dry-run", "--json"],
        Some(&json!({"nodeId":"worker-a"})),
    );
    assert_ne!(code, 0);
    assert_eq!(
        resume_again["error"]["code"], "node_not_draining",
        "{resume_again}"
    );
    let detail = node_detail(&dir, None, "worker-a");
    assert_eq!(detail["draining"], false);
    assert_eq!(detail["maintenance"]["state"], "active");
    assert_eq!(detail["maintenance"]["actions"][0]["enabled"], true);
    assert_eq!(detail["maintenance"]["actions"][1]["enabled"], false);
    assert_eq!(detail["maintenance"]["lastOperation"]["action"], "resume");
    assert_eq!(
        detail["maintenance"]["lastOperation"]["requestId"],
        "t08-resume-1"
    );
    let after = ok_invoke(&dir, None, "workbench.overview", "t08-overview-2", &window);
    assert_eq!(after["result"]["nodes"]["summary"]["draining"], 0);
    assert_eq!(after["result"]["nodes"]["summary"]["online"], 2, "{after}");
    let waiting = ok_invoke(
        &dir,
        None,
        "alerts.list",
        "t08-alerts-wait",
        &json!({"kind":"drain_pinned_waiting"}),
    );
    assert_eq!(waiting["result"]["total"], 0, "{waiting}");
    let capacity_after = ok_invoke(
        &dir,
        None,
        "alerts.list",
        "t08-alerts-cap2",
        &json!({"kind":"capacity_pressure","limit":50}),
    );
    assert!(
        capacity_after["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["objectId"] == "t08-capacity"),
        "{capacity_after}"
    );
    assert!(
        capacity_after["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["kind"] == "capacity_pressure"),
        "{capacity_after}"
    );

    // Operator (运维) is allowed to drain and resume a node; records carry the
    // operator identity, and its audit entries are searchable.
    let op_drain_input = json!({"nodeId":"worker-b","reason":"operator 维护"});
    let op_preview = dry_run(&dir, Some("operator"), "nodes.drain", &op_drain_input);
    let op_token = op_preview["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, op_drained) = confirm(
        &dir,
        Some("operator"),
        "nodes.drain",
        "t08-op-drain",
        &op_token,
        &op_drain_input,
    );
    assert_eq!(code, 0, "{op_drained}");
    assert_eq!(op_drained["result"]["state"], "draining");
    assert_eq!(op_drained["result"]["actor"], "operator");
    let op_detail = node_detail(&dir, None, "worker-b");
    assert_eq!(op_detail["draining"], true);
    assert_eq!(op_detail["maintenance"]["actor"], "operator");
    assert_eq!(op_detail["maintenance"]["requestId"], "t08-op-drain");
    let op_resume_preview = dry_run(
        &dir,
        Some("operator"),
        "nodes.resume",
        &json!({"nodeId":"worker-b"}),
    );
    let op_resume_token = op_resume_preview["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let (code, op_resumed) = confirm(
        &dir,
        Some("operator"),
        "nodes.resume",
        "t08-op-resume",
        &op_resume_token,
        &json!({"nodeId":"worker-b"}),
    );
    assert_eq!(code, 0, "{op_resumed}");
    assert_eq!(op_resumed["result"]["state"], "active");
    assert_eq!(op_resumed["result"]["actor"], "operator");
    let operator_audit = ok_invoke(
        &dir,
        None,
        "events.search",
        "t08-audit-op",
        &json!({"identity":"operator","operation":"nodes.drain","outcome":"ok","limit":10}),
    );
    assert_eq!(
        operator_audit["result"]["items"].as_array().unwrap().len(),
        1,
        "{operator_audit}"
    );
    assert_eq!(
        operator_audit["result"]["items"][0]["requestId"],
        "t08-op-drain"
    );

    // Read-only identities can still read the workbench/alerts; a restricted
    // role's audit and sync sections are marked unavailable instead of leaking.
    let designer_alerts = ok_invoke(
        &dir,
        Some("designer"),
        "alerts.list",
        "t08-d-alerts",
        &json!({"limit":50}),
    );
    assert_eq!(
        designer_alerts["result"]["sources"]["syncs"]["available"],
        false
    );
    assert_eq!(
        designer_alerts["result"]["sources"]["audit"]["available"],
        false
    );
    assert!(
        designer_alerts["result"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["objectType"] != "sync"),
        "designer must not receive sync alerts"
    );
}
