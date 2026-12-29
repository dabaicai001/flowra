use super::{COORDINATOR, Process, WORKER, start_cluster, wait_health};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
    // Liveness wait only: on a loaded Windows CI runner, cancelling a running
    // task and propagating the freed slot back to the scheduler can take well
    // over 10 seconds. A real scheduling stall still fails this bound.
    let deadline = Instant::now() + Duration::from_secs(30);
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[test]
fn priority_runs_higher_first_and_never_preempts_a_running_job() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    adjust(&dir, "a", |resources| {
        resources["slots"] = json!(1);
    });
    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    wait_health(&mut a, |v| v["lease"]["execution"].is_object());

    c.send("submit blocker 1");
    wait_state(&mut c, "blocker", "Running");
    let low = c.send("submit low 1 probe priority=low");
    assert_eq!(low["priority"], "low");
    assert_eq!(low["effectivePriority"], "low");
    let normal = c.send("submit normal 1 probe priority=normal");
    let high = c.send("submit high 1 probe priority=high");
    let critical = c.send("submit critical 1 probe priority=critical");
    for (job, priority) in [
        (&low, "low"),
        (&normal, "normal"),
        (&high, "high"),
        (&critical, "critical"),
    ] {
        assert_eq!(job["state"], "Pending");
        assert_eq!(job["reason"], "insufficient_resources");
        assert_eq!(job["priority"], priority);
        assert_eq!(job["assignments"], json!([]));
    }
    assert_eq!(execution(&mut a)["starts"], 1);

    // The critical job was submitted last, yet is the next one to run.
    c.send("cancel blocker");
    wait_state(&mut c, "blocker", "Cancelled");
    wait_state(&mut c, "critical", "Running");
    for job in ["low", "normal", "high"] {
        assert_eq!(c.send(&format!("status {job}"))["state"], "Pending");
    }
    c.send("cancel critical");
    wait_state(&mut c, "critical", "Cancelled");
    wait_state(&mut c, "high", "Running");
    assert_eq!(c.send("status normal")["state"], "Pending");
    c.send("cancel high");
    wait_state(&mut c, "high", "Cancelled");
    wait_state(&mut c, "normal", "Running");
    assert_eq!(c.send("status low")["state"], "Pending");
    c.send("cancel normal");
    wait_state(&mut c, "normal", "Cancelled");
    let low_running = wait_state(&mut c, "low", "Running");
    assert_eq!(low_running["generation"], 1);

    // A newly submitted critical job waits for the running low job.
    let urgent = c.send("submit urgent 1 probe priority=critical");
    assert_eq!(urgent["state"], "Pending");
    let still_low = c.send("status low");
    assert_eq!(still_low["state"], "Running");
    assert_eq!(still_low["generation"], 1);
    assert_eq!(still_low["assignments"], low_running["assignments"]);
    let health = execution(&mut a);
    assert_eq!(health["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(health["starts"], 5);

    c.send("cancel low");
    wait_state(&mut c, "low", "Cancelled");
    wait_state(&mut c, "urgent", "Running");
    assert_eq!(execution(&mut a)["starts"], 6);
    c.send("cancel urgent");
    wait_state(&mut c, "urgent", "Cancelled");
    a.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn promotion_survives_restart_and_preserves_queue_time() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    adjust(&dir, "a", |resources| {
        resources["slots"] = json!(1);
    });
    let queued = c.send("submit aged 1 probe priority=low");
    assert_eq!(queued["state"], "Pending");
    assert_eq!(queued["reason"], "no_available_worker");
    assert_eq!(queued["priority"], "low");
    assert_eq!(queued["effectivePriority"], "low");
    let run_id = queued["run_id"].clone();

    c.child.kill().unwrap();
    c.child.wait().unwrap();
    {
        let db = rusqlite::Connection::open(dir.join("jobs.sqlite")).unwrap();
        let record: String = db
            .query_row("SELECT record FROM jobs WHERE job_id='aged'", [], |row| {
                row.get(0)
            })
            .unwrap();
        let mut job: Value = serde_json::from_str(&record).unwrap();
        job["enqueued_at_ms"] = json!(now_ms() - 3_600_000 - 5_000);
        db.execute(
            "UPDATE jobs SET record=?1 WHERE job_id='aged'",
            [job.to_string()],
        )
        .unwrap();
    }
    let mut c = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let restored = c.send("status aged");
    assert_eq!(restored["state"], "Pending");
    assert_eq!(restored["reason"], "no_available_worker");
    assert_eq!(restored["run_id"], run_id);
    assert_eq!(restored["priority"], "low");
    assert_eq!(restored["effectivePriority"], "high");
    assert!(restored["waitedMs"].as_u64().unwrap() >= 3_600_000);
    let enqueued = restored["enqueuedAtMs"].as_u64().unwrap();

    // A fresh normal job is submitted after the restart and the promotion.
    let fresh = c.send("submit fresh 1 probe priority=normal");
    assert_eq!(fresh["state"], "Pending");
    assert_eq!(fresh["priority"], "normal");
    assert_eq!(fresh["effectivePriority"], "normal");

    let a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    let promoted = wait_state(&mut c, "aged", "Running");
    assert_eq!(promoted["priority"], "low");
    assert_eq!(promoted["effectivePriority"], "high");
    assert_eq!(promoted["enqueuedAtMs"], enqueued);
    assert_eq!(promoted["run_id"], run_id);
    assert_eq!(promoted["generation"], 1);
    let fresh = c.send("status fresh");
    assert_eq!(fresh["state"], "Pending");
    assert_eq!(fresh["reason"], "insufficient_resources");
    assert_eq!(fresh["assignments"], json!([]));

    c.send("cancel aged");
    wait_state(&mut c, "aged", "Cancelled");
    wait_state(&mut c, "fresh", "Running");
    a.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn algorithms_use_stable_snapshots_and_reject_unknown_versions() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = worker(&dir, "a");
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"].as_object().unwrap().len() == 2);
    wait_health(&mut a, |v| v["lease"]["execution"].is_object());
    wait_health(&mut b, |v| v["lease"]["execution"].is_object());

    // The default algorithm balances across two equal empty Workers.
    c.send("submit balanced 2");
    let balanced = wait_state(&mut c, "balanced", "Running");
    assert_eq!(balanced["algorithm"]["id"], "balanced");
    assert_eq!(balanced["algorithm"]["version"], "1");
    assert_eq!(balanced["assignments"][0]["worker"], "worker-a");
    assert_eq!(balanced["assignments"][1]["worker"], "worker-b");
    c.send("cancel balanced");
    wait_state(&mut c, "balanced", "Cancelled");
    wait_health(&mut a, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    wait_health(&mut b, |v| v["lease"]["execution"]["free"]["slots"] == 2);

    c.send("submit spread 2 probe algorithm=spread");
    let spread = wait_state(&mut c, "spread", "Running");
    assert_eq!(spread["algorithm"]["id"], "spread");
    assert_eq!(spread["algorithm"]["version"], "1");
    assert_eq!(spread["assignments"][0]["worker"], "worker-a");
    assert_eq!(spread["assignments"][1]["worker"], "worker-b");
    c.send("cancel spread");
    wait_state(&mut c, "spread", "Cancelled");
    wait_health(&mut a, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    wait_health(&mut b, |v| v["lease"]["execution"]["free"]["slots"] == 2);

    c.send("submit pack 2 probe algorithm=pack");
    let pack = wait_state(&mut c, "pack", "Running");
    assert_eq!(pack["algorithm"]["id"], "pack");
    assert!(
        pack["assignments"]
            .as_array()
            .unwrap()
            .iter()
            .all(|assignment| assignment["worker"] == "worker-a")
    );
    c.send("cancel pack");
    wait_state(&mut c, "pack", "Cancelled");
    wait_health(&mut a, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    wait_health(&mut b, |v| v["lease"]["execution"]["free"]["slots"] == 2);

    c.send("submit rr 2 probe algorithm=round_robin");
    let rr = wait_state(&mut c, "rr", "Running");
    assert_eq!(rr["algorithm"]["id"], "round_robin");
    assert_eq!(rr["algorithm"]["version"], "1");
    assert_eq!(rr["cursor"], "worker-b");
    assert_eq!(rr["assignments"][0]["worker"], "worker-a");
    assert_eq!(rr["assignments"][1]["worker"], "worker-b");
    c.send("cancel rr");
    wait_state(&mut c, "rr", "Cancelled");

    for (id, algorithm) in [("unknown", "legacy"), ("old", "balanced@0")] {
        let rejected = c.send(&format!("submit {id} 1 probe algorithm={algorithm}"));
        assert_eq!(rejected["event"], "rejected");
        assert_eq!(rejected["reason"], "unsupported_algorithm");
        assert_eq!(c.send(&format!("status {id}"))["reason"], "job_not_found");
    }
    assert_eq!(
        c.send("submit bad-priority 1 probe priority=urgent")["reason"],
        "invalid_priority"
    );
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}
