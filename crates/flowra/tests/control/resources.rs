use super::{Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

fn worker(dir: &Path, id: &str) -> Process {
    Process::start(WORKER, &dir.join(format!("worker-{id}.json")), true)
}

fn adjust(dir: &Path, id: &str, change: impl FnOnce(&mut Value)) {
    let path = dir.join(format!("worker-{id}.json"));
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    change(&mut config["control"]["resources"]);
    fs::write(path, config.to_string()).unwrap();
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

#[test]
fn strict_waits_for_named_worker_and_preferred_keeps_fallback() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"]["worker-b"].is_object());
    wait_health(&mut b, |v| v["lease"]["execution"].is_object());

    let strict = c.send("submit strict 2 probe mode=required workers=worker-a");
    assert_eq!(strict["state"], "Pending");
    assert_eq!(strict["reason"], "placement_unavailable");
    assert_eq!(strict["assignments"], json!([]));
    // B stays idle while A is offline: strict placement never widens the list.
    assert_eq!(execution(&mut b)["starts"], 0);

    assert_eq!(
        c.send("submit preferred 2 probe mode=preferred workers=worker-a")["state"],
        "Reserving"
    );
    let running = wait_state(&mut c, "preferred", "Running");
    let assignments = running["assignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 2);
    for assignment in assignments {
        assert_eq!(assignment["worker"], "worker-b");
        assert_eq!(assignment["fallback"], "preferred_unavailable");
    }
    assert_eq!(execution(&mut b)["starts"], 2);

    let mut a = worker(&dir, "a");
    let strict_done = wait_state(&mut c, "strict", "Running");
    let assignments = strict_done["assignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 2);
    for assignment in assignments {
        assert_eq!(assignment["worker"], "worker-a");
        assert!(assignment.get("fallback").is_none());
    }
    assert_eq!(strict_done["generation"], 1);

    // A recovery does not silently move a healthy fallback allocation.
    let after = c.send("status preferred");
    assert_eq!(after["assignments"], running["assignments"]);
    assert_eq!(after["generation"], running["generation"]);
    assert_eq!(after["state"], "Running");

    for job in ["strict", "preferred"] {
        c.send(&format!("cancel {job}"));
        wait_state(&mut c, job, "Cancelled");
    }
    wait_health(&mut a, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    wait_health(&mut b, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn memory_and_cpu_reservations_bound_placement_and_release() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    for id in ["a", "b"] {
        adjust(&dir, id, |resources| {
            resources["memoryMiB"] = json!(1024);
        });
    }
    let mut a = worker(&dir, "a");
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"].as_object().unwrap().len() == 2);
    wait_health(&mut a, |v| v["lease"]["execution"].is_object());
    wait_health(&mut b, |v| v["lease"]["execution"].is_object());

    let big = c.send("submit big 1 probe unit=1,1000,2048");
    assert_eq!(big["state"], "Pending");
    assert_eq!(big["reason"], "insufficient_resources");
    assert_eq!(big["blocked"]["required"]["memoryMiB"], 2048);
    let nodes = big["blocked"]["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 2);
    for node in nodes {
        assert_eq!(node["free"]["memoryMiB"], 1024);
        assert_eq!(node["short"], json!(["memoryMiB"]));
    }
    assert_eq!(execution(&mut a)["starts"], 0);
    assert_eq!(execution(&mut b)["starts"], 0);
    c.send("cancel big");
    wait_state(&mut c, "big", "Cancelled");

    // Each node has 2000m CPU, so it can host one 1500m unit even though two
    // slots and enough memory for two units remain.
    c.send("submit cpu 2 probe unit=1,1500,512");
    let cpu_running = wait_state(&mut c, "cpu", "Running");
    let assignments = cpu_running["assignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 2);
    assert_ne!(assignments[0]["worker"], assignments[1]["worker"]);
    for worker in [&mut a, &mut b] {
        let health = execution(worker);
        assert_eq!(health["capacity"]["cpuMillis"], 2000);
        assert_eq!(health["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(health["tasks"][0]["resources"]["cpuMillis"], 1500);
        assert_eq!(health["reserved"]["cpuMillis"], 1500);
        assert_eq!(health["free"]["cpuMillis"], 500);
        assert_eq!(health["free"]["memoryMiB"], 512);
    }

    let extra = c.send("submit extra 1 probe unit=1,600,512");
    assert_eq!(extra["state"], "Pending");
    assert_eq!(extra["reason"], "insufficient_resources");
    for node in extra["blocked"]["nodes"].as_array().unwrap() {
        assert_eq!(node["free"]["cpuMillis"], 500);
        assert_eq!(node["short"], json!(["cpuMillis"]));
    }
    assert_eq!(execution(&mut a)["starts"], 1);
    assert_eq!(execution(&mut b)["starts"], 1);

    c.send("cancel cpu");
    wait_state(&mut c, "cpu", "Cancelled");
    let extra_running = wait_state(&mut c, "extra", "Running");
    assert_eq!(extra_running["generation"], 1);
    let starts = execution(&mut a)["starts"].as_u64().unwrap()
        + execution(&mut b)["starts"].as_u64().unwrap();
    assert_eq!(starts, 3);
    let holder = extra_running["assignments"][0]["worker"].as_str().unwrap();
    let held = if holder == "worker-a" {
        execution(&mut a)
    } else {
        execution(&mut b)
    };
    assert_eq!(held["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(held["reserved"]["cpuMillis"], 600);
    assert_eq!(held["free"]["cpuMillis"], 1400);
    let idle = if holder == "worker-a" {
        execution(&mut b)
    } else {
        execution(&mut a)
    };
    assert!(idle["tasks"].as_array().unwrap().is_empty());
    assert_eq!(idle["free"]["cpuMillis"], 2000);
    assert_eq!(
        idle["reserved"],
        json!({"slots":0,"cpuMillis":0,"memoryMiB":0})
    );

    c.send("cancel extra");
    wait_state(&mut c, "extra", "Cancelled");
    for worker in [&mut a, &mut b] {
        let health = execution(worker);
        assert!(health["tasks"].as_array().unwrap().is_empty());
        assert_eq!(health["free"]["cpuMillis"], 2000);
        assert_eq!(health["free"]["memoryMiB"], 1024);
    }
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn one_last_slot_is_granted_to_one_pending_job_at_a_time() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    adjust(&dir, "a", |resources| {
        resources["slots"] = json!(1);
    });
    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    wait_health(&mut a, |v| v["lease"]["execution"].is_object());

    c.send("submit first 1");
    wait_state(&mut c, "first", "Running");
    let second = c.send("submit second 1");
    let third = c.send("submit third 1");
    assert_eq!(second["state"], "Pending");
    assert_eq!(second["reason"], "insufficient_resources");
    assert_eq!(second["blocked"]["nodes"][0]["short"], json!(["slots"]));
    assert_eq!(third["state"], "Pending");
    let health = execution(&mut a);
    assert_eq!(health["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(
        health["reserved"],
        json!({"slots":1,"cpuMillis":1000,"memoryMiB":1024})
    );
    assert_eq!(health["free"]["slots"], 0);

    c.send("cancel first");
    wait_state(&mut c, "first", "Cancelled");
    // Jobs enqueued in the same millisecond are ordered by run_id (F03b).
    // Compute the expected next job from the recorded ordering keys instead
    // of assuming "second" won the tie.
    let second_key = (
        second["enqueuedAtMs"].as_u64().unwrap(),
        second["run_id"].as_str().unwrap(),
    );
    let third_key = (
        third["enqueuedAtMs"].as_u64().unwrap(),
        third["run_id"].as_str().unwrap(),
    );
    let (next_id, other_id) = if second_key <= third_key {
        ("second", "third")
    } else {
        ("third", "second")
    };
    let next_running = wait_state(&mut c, next_id, "Running");
    assert_eq!(next_running["generation"], 1);
    let health = execution(&mut a);
    assert_eq!(health["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(health["reserved"]["slots"], 1);
    assert_eq!(health["starts"], 2);
    let other = c.send(&format!("status {other_id}"));
    assert_eq!(other["state"], "Pending");
    assert_eq!(other["reason"], "insufficient_resources");

    c.send(&format!("cancel {next_id}"));
    wait_state(&mut c, next_id, "Cancelled");
    let other_running = wait_state(&mut c, other_id, "Running");
    assert_eq!(other_running["generation"], 1);
    let health = execution(&mut a);
    assert_eq!(health["reserved"]["slots"], 1);
    assert_eq!(health["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(health["starts"], 3);

    c.send(&format!("cancel {other_id}"));
    wait_state(&mut c, other_id, "Cancelled");
    let health = execution(&mut a);
    assert!(health["tasks"].as_array().unwrap().is_empty());
    assert_eq!(
        health["free"],
        json!({"slots":1,"cpuMillis":2000,"memoryMiB":2048})
    );
    a.stop("shutdown");
    c.stop("shutdown");
}
