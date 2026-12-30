use super::{
    COORDINATOR, Process, WORKER, exchange, peer, receive_frame, register, register_duplex,
    send_frame, start_cluster, wait_health,
};
mod exchange_tests;
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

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
        thread::sleep(Duration::from_millis(40));
    }
}

fn execution(w: &mut Process) -> Value {
    w.send("health")["lease"]["execution"].take()
}

fn assert_same_record(mut actual: Value, expected: &Value) {
    let mut record = expected.clone();
    for event in [&mut actual, &mut record] {
        assert!(
            event
                .as_object_mut()
                .unwrap()
                .remove("timestamp_ms")
                .unwrap()
                .is_u64()
        );
        event.as_object_mut().unwrap().remove("waitedMs");
    }
    assert_eq!(actual, record);
}

#[test]
fn plugin_control_rejects_v5_through_v7_before_dispatch() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let coordinator = start_cluster(&dir, true);
    for version in 1..=9 {
        let mut connection = peer(coordinator.address.as_ref().unwrap(), &dir, &dir);
        let mut legacy = register("worker-a", version);
        legacy["resources"] = json!({
            "slots":1, "cpuMillis":1000, "memoryMiB":1024, "capabilities":["plugin"],
            "plugins":[{"id":"org.test.source","version":"1.0.0","digest":"a".repeat(64)}]
        });
        assert_eq!(
            exchange(&mut connection, legacy),
            json!({"type":"rejected","reason":"incompatible_version"}),
            "legacy version {version} must be rejected before dispatch"
        );
    }
    coordinator.stop("shutdown");
}

#[test]
fn batches_are_idempotent_and_capacity_returns_after_cancel() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    assert_eq!(c.send("submit too-big 9")["reason"], "invalid_units");
    assert_eq!(c.send("submit first 2")["reason"], "no_available_worker");
    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let mut b = worker(&dir, "b");
    let online = wait_health(&mut c, |v| v["workers"].as_object().unwrap().len() == 2);
    let first = wait_state(&mut c, "first", "Running");
    assert!(
        first["assignments"]
            .as_array()
            .unwrap()
            .iter()
            .all(|a| a["worker"] == "worker-a")
    );
    assert_same_record(c.send("submit first 2"), &first);
    assert_eq!(c.send("submit first 1")["reason"], "job_conflict");
    assert_eq!(
        c.send("submit unavailable 1 missing")["reason"],
        "capability_unavailable"
    );
    assert_eq!(c.send("cancel unavailable")["state"], "Cancelled");
    let pending = c.send("submit needs-three 3");
    assert_eq!(pending["reason"], "insufficient_resources");
    assert_eq!(pending["assignments"], json!([]));
    c.send("submit second 2 beta");
    wait_state(&mut c, "second", "Running");
    assert_eq!(execution(&mut a)["starts"], 2);
    assert_eq!(execution(&mut b)["free"]["slots"], 0);
    assert_eq!(c.send("cancel first")["state"], "Cancelling");
    c.send("cancel first");
    let stopped = wait_state(&mut c, "first", "Cancelled");
    assert_same_record(c.send("cancel first"), &stopped);
    assert_same_record(c.send("submit first 2"), &stopped);
    assert_eq!(execution(&mut a)["free"]["slots"], 2);
    assert_eq!(c.send("status needs-three")["state"], "Pending");
    c.send("cancel second");
    let third = wait_state(&mut c, "needs-three", "Running");
    assert_eq!(third["assignments"].as_array().unwrap().len(), 3);
    let after = c.send("health");
    for id in ["worker-a", "worker-b"] {
        assert_eq!(
            online["workers"][id]["session"],
            after["workers"][id]["session"]
        );
    }
    assert_eq!(execution(&mut a)["starts"], 4);
    assert_eq!(execution(&mut b)["starts"], 3);
    let health = wait_health(&mut a, |v| {
        v["lease"]["execution"]["tasks"][0]["ticks"]
            .as_u64()
            .is_some_and(|n| n > 0)
    });
    assert_eq!(
        health["lease"]["execution"]["tasks"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    c.send("cancel needs-three");
    wait_state(&mut c, "needs-three", "Cancelled");
    assert_eq!(execution(&mut a)["free"]["slots"], 2);
    assert_eq!(execution(&mut b)["free"]["slots"], 2);
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn restart_preserves_identity_and_fences_old_assignments() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = worker(&dir, "a");
    let mut b = worker(&dir, "b");
    c.send("submit done 1 missing");
    c.send("cancel done");
    c.send("submit orders 3");
    let initial = wait_state(&mut c, "orders", "Running");
    assert_eq!(initial["generation"], 1);
    c.child.kill().unwrap();
    c.child.wait().unwrap();
    let mut c = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let recovering = c.send("status orders");
    assert_eq!(recovering["state"], "Recovering");
    assert_eq!(recovering["previous"], initial["assignments"]);
    assert_eq!(c.send("status done")["state"], "Cancelled");
    let restored = wait_state(&mut c, "orders", "Running");
    assert_eq!(restored["run_id"], initial["run_id"]);
    assert_eq!(restored["generation"], 2);
    assert_eq!(restored["previous"], initial["assignments"]);
    for binding in restored["assignments"].as_array().unwrap() {
        assert!(
            !initial["assignments"]
                .as_array()
                .unwrap()
                .iter()
                .any(|old| old["session"] == binding["session"])
        );
    }
    assert_eq!(execution(&mut a)["starts"], 2);
    assert_eq!(execution(&mut b)["starts"], 1);
    a.child.kill().unwrap();
    a.child.wait().unwrap();
    wait_state(&mut c, "orders", "Recovering");
    wait_health(&mut b, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    let restarted = worker(&dir, "a");
    let next = wait_state(&mut c, "orders", "Running");
    assert_eq!(next["generation"], 3);
    assert_eq!(next["run_id"], initial["run_id"]);
    restarted.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

fn registration() -> Value {
    json!({"type":"register","node_id":"worker-a","min_version":10,"max_version":10,
        "instance":"fixture","resources":{"slots":2,"capabilities":["probe"],"pool":"default",
        "labels":{},"cpuMillis":2000,"memoryMiB":2048}})
}

fn result_message(registered: &Value, seq: u64, instruction_id: &Value, receipts: Value) -> Value {
    json!({
        "type": "result",
        "session": registered["session"],
        "conn": registered["conn"],
        "seq": seq,
        "instruction_id": instruction_id,
        "receipts": receipts
    })
}

fn next_dispatch(stream: &mut super::Peer, registered: &Value, heartbeat: &mut u64) -> Value {
    *heartbeat += 1;
    send_frame(
        stream,
        &json!({
            "type": "heartbeat",
            "session": registered["session"],
            "conn": registered["conn"],
            "seq": *heartbeat
        }),
    );
    loop {
        let message = receive_frame(stream);
        match message["type"].as_str() {
            Some("dispatch") => return message,
            Some("heartbeat_ack") | Some("result_ack") => continue,
            _ => panic!("unexpected frame while waiting for dispatch: {message}"),
        }
    }
}

#[test]
fn legacy_versions_cannot_fall_back_to_heartbeat_or_polling() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, false);
    let mut a = peer(c.address.as_ref().unwrap(), &dir, &dir);
    assert_eq!(
        exchange(&mut a, registration())["reason"],
        "incompatible_version"
    );
    c.stop("shutdown");

    let dir = tmp.path().join("duplex");
    let mut c = start_cluster(&dir, true);
    let address = c.address.clone().unwrap();
    let mut bad = registration();
    bad["resources"]["slots"] = json!(0);
    assert_eq!(
        exchange(&mut peer(&address, &dir, &dir), bad)["reason"],
        "invalid_message"
    );
    for version in 1..=9 {
        assert_eq!(
            exchange(
                &mut peer(&address, &dir, &dir),
                register("worker-a", version)
            )["reason"],
            "incompatible_version",
            "legacy heartbeat/poll version {version}"
        );
        let mut with_resources = registration();
        with_resources["min_version"] = json!(version);
        with_resources["max_version"] = json!(version);
        assert_eq!(
            exchange(&mut peer(&address, &dir, &dir), with_resources)["reason"],
            "incompatible_version",
            "legacy resource version {version}"
        );
    }
    // v10 without resources is a valid heartbeat-only Worker, but it never
    // becomes a scheduling candidate and cannot receive orders.
    let mut silent = peer(&address, &dir, &dir);
    assert_eq!(
        exchange(&mut silent, register_duplex("worker-a"))["version"],
        10
    );
    assert_eq!(c.send("submit orders")["reason"], "no_available_worker");
    c.stop("shutdown");
}

#[test]
fn partial_rejection_replans_only_the_rejected_unit() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut a, registration());
    assert_eq!(registered["version"], 10);
    let mut heartbeat = 0;
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"]["worker-b"].is_object());
    let job = c.send("submit orders 2 probe algorithm=pack");
    let dispatch = next_dispatch(&mut a, &registered, &mut heartbeat);
    let orders = dispatch["instruction"]["orders"].clone();
    assert_eq!(orders.as_array().unwrap().len(), 2);
    let one = &orders[0]["allocation"];
    let two = &orders[1]["allocation"];
    assert_eq!(one["unit"], 0);
    assert_eq!(two["unit"], 1);
    let receipt = |id: &Value, outcome: &str| json!({"allocation":id,"outcome":outcome});
    send_frame(
        &mut a,
        &result_message(
            &registered,
            1,
            &dispatch["instruction"]["instructionId"],
            json!([receipt(one, "reserved"), receipt(two, "rejected")]),
        ),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let partial = loop {
        let event = c.send("status orders");
        if !event["rejected"].as_array().is_some_and(Vec::is_empty) {
            break event;
        }
        assert!(
            Instant::now() < deadline,
            "partial rejection not observed: {event}"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(partial["generation"], job["generation"]);
    assert_eq!(partial["rejected"], json!([[1, "worker-a"]]));
    let start = next_dispatch(&mut a, &registered, &mut heartbeat);
    assert_eq!(
        start["instruction"]["orders"],
        json!([{"action":"start","allocation":one}])
    );
    send_frame(
        &mut a,
        &result_message(
            &registered,
            2,
            &start["instruction"]["instructionId"],
            json!([receipt(one, "running")]),
        ),
    );
    let running = wait_state(&mut c, "orders", "Running");
    assert_eq!(running["run_id"], job["run_id"]);
    assert_eq!(running["assignments"][0]["worker"], "worker-a");
    assert_eq!(running["assignments"][1]["worker"], "worker-b");
    assert_eq!(execution(&mut b)["starts"], 1);
    c.send("cancel orders");
    let cancel = next_dispatch(&mut a, &registered, &mut heartbeat);
    assert_eq!(
        cancel["instruction"]["orders"],
        json!([{"action":"cancel","allocation":one}])
    );
    send_frame(
        &mut a,
        &result_message(
            &registered,
            3,
            &cancel["instruction"]["instructionId"],
            json!([receipt(one, "released")]),
        ),
    );
    wait_state(&mut c, "orders", "Cancelled");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn missing_receipt_closes_the_session_and_cancellation_survives_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut a, registration());
    let mut heartbeat = 0;
    c.send("submit interrupted 2");
    let batch = next_dispatch(&mut a, &registered, &mut heartbeat);
    assert_eq!(batch["instruction"]["orders"].as_array().unwrap().len(), 2);
    // A result that does not correspond to the pushed instruction closes the
    // session without applying anything, so no slot is released twice and no
    // stale receipt can advance the job.
    send_frame(
        &mut a,
        &result_message(&registered, 1, &json!("bogus-instruction"), json!([])),
    );
    let reject = loop {
        let message = receive_frame(&mut a);
        if message["type"] == "rejected" {
            break message;
        }
    };
    assert_eq!(
        reject,
        json!({"type":"rejected","reason":"invalid_message"})
    );
    wait_health(&mut c, |v| v["workers"] == json!({}));
    assert_eq!(c.send("cancel interrupted")["state"], "Cancelling");
    c.child.kill().unwrap();
    c.child.wait().unwrap();
    let mut c = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let mut a = worker(&dir, "a");
    wait_health(&mut a, |v| v["lease"]["execution"].is_object());
    let cancelled = wait_state(&mut c, "interrupted", "Cancelled");
    assert_eq!(cancelled["generation"], 1);
    assert_eq!(execution(&mut a)["starts"], 0);
    assert_eq!(execution(&mut a)["free"]["slots"], 2);
    a.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn storage_conflicts_and_unknown_versions_fail_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let c = start_cluster(&dir, true);
    let file = dir.join("coordinator.json");
    let mut settings: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    settings["control"]["address"] = json!("127.0.0.1:0");
    fs::write(&file, settings.to_string()).unwrap();
    let reject = || {
        let output = Command::new(COORDINATOR)
            .arg("--config")
            .arg(&file)
            .arg("--console")
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        serde_json::from_slice::<Value>(&output.stderr).unwrap()["reason"].clone()
    };
    assert_eq!(reject(), "job store busy or invalid");
    c.stop("shutdown");
    let path = dir.join("jobs.sqlite");
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch("PRAGMA user_version=99").unwrap();
    drop(db);
    assert_eq!(reject(), "unsupported job store version");
}
