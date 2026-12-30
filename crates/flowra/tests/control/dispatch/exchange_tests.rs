use super::*;
use crate::TIMEOUT;

fn configure(dir: &Path, id: &str, key: &str, value: Value) {
    let file = dir.join(format!("worker-{id}.json"));
    let mut cfg: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    cfg["control"]["exchange"][key] = value;
    fs::write(file, cfg.to_string()).unwrap();
}

fn channel(w: &mut Process) -> Value {
    wait_health(w, |v| {
        v["lease"]["execution"]["tasks"][0]["exchange"]["records"]
            .as_u64()
            .is_some_and(|n| n > 0)
    })["lease"]["execution"]["tasks"][0]["exchange"]
        .take()
}

#[test]
fn slow_peer_bounds_bytes_and_does_not_block_renewal_or_cancellation() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = worker(&dir, "a");
    wait_health(&mut c, |v| v["workers"]["worker-a"].is_object());
    assert_eq!(
        c.send("submit malformed 1 exchange")["reason"],
        "invalid_job"
    );
    let pending = c.send("submit slow 2 exchange algorithm=pack");
    assert_eq!(pending["reason"], "exchange_peer_unavailable");
    assert_eq!(pending["assignments"], json!([]));
    configure(&dir, "b", "consume_delay_ms", json!(100));
    let mut b = worker(&dir, "b");
    let job = wait_state(&mut c, "slow", "Running");
    assert_eq!(job["assignments"][0]["worker"], "worker-a");
    assert_eq!(job["assignments"][1]["worker"], "worker-b");
    let start = c.send("health");
    let sender = channel(&mut a);
    let sink = channel(&mut b);
    assert_eq!(sender["port"], sink["port"]);
    assert_eq!(sender["direction"], "send");
    assert_eq!(sink["direction"], "receive");
    assert_eq!(sender["peakInFlightBytes"], 32768);
    assert_eq!(sender["windowBytes"], 32768);
    assert_eq!(
        c.send("submit slow 2 exchange algorithm=pack")["run_id"],
        job["run_id"]
    );
    let online = wait_health(&mut c, |h| {
        ["worker-a", "worker-b"].iter().all(|id| {
            h["workers"][id]["seq"].as_u64().unwrap_or_default()
                >= start["workers"][id]["seq"].as_u64().unwrap() + 4
        })
    });
    for id in ["worker-a", "worker-b"] {
        assert_eq!(
            start["workers"][id]["session"],
            online["workers"][id]["session"]
        );
        // v10 heartbeats carry the Worker's health snapshot continuously;
        // there is no separate transfer-only Poll frame anymore.
        assert!(online["workers"][id]["execution"].is_object());
    }
    let later = channel(&mut a);
    assert!(later["records"].as_u64().unwrap() > sender["records"].as_u64().unwrap());
    assert!(later["creditWaitUs"].as_u64().unwrap() > 500_000);
    assert_eq!(later["peakInFlightBytes"], 32768);
    let before = Instant::now();
    c.send("cancel slow");
    wait_state(&mut c, "slow", "Cancelled");
    assert!(before.elapsed() < Duration::from_secs(2));
    for w in [&mut a, &mut b] {
        let status = execution(w);
        assert_eq!(status["starts"], 1);
        assert_eq!(status["free"], status["capacity"]);
    }
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn single_record_stream_restarts_with_fresh_generation_and_strict_placement() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    configure(&dir, "a", "batch_records", json!(1));
    let mut a = worker(&dir, "a");
    let mut b = worker(&dir, "b");
    wait_health(&mut c, |v| v["workers"].as_object().unwrap().len() == 2);
    assert_eq!(
        c.send("submit strict 2 exchange mode=required workers=worker-a")["reason"],
        "exchange_peer_unavailable"
    );
    c.send("submit stream 2 exchange");
    let job = wait_state(&mut c, "stream", "Running");
    let first = channel(&mut a);
    assert_eq!(first["frames"], first["records"]);
    assert_eq!(first["peakInFlightBytes"], 256);
    b.child.kill().unwrap();
    b.child.wait().unwrap();
    wait_state(&mut c, "stream", "Recovering");
    wait_health(&mut a, |v| v["lease"]["execution"]["free"]["slots"] == 2);
    let mut b = worker(&dir, "b");
    let next = wait_state(&mut c, "stream", "Running");
    assert_eq!(next["generation"], 2);
    assert_eq!(job["run_id"], next["run_id"]);
    assert_ne!(
        job["assignments"][1]["session"],
        next["assignments"][1]["session"]
    );
    assert_eq!(channel(&mut b)["direction"], "receive");
    assert_eq!(execution(&mut a)["starts"], 2);
    c.child.kill().unwrap();
    c.child.wait().unwrap();
    let mut c = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let recovered = wait_state(&mut c, "stream", "Running");
    assert_eq!(recovered["generation"], 3);
    assert_eq!(job["run_id"], recovered["run_id"]);
    assert_eq!(channel(&mut a)["direction"], "send");
    assert_eq!(c.send("status strict")["state"], "Pending");
    c.send("cancel stream");
    wait_state(&mut c, "stream", "Cancelled");
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}

#[test]
fn incorrect_data_pin_fences_the_pair_while_control_stays_online() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    configure(&dir, "a", "peers", json!({"worker-b":"coordinator.der"}));
    let mut a = worker(&dir, "a");
    let b = worker(&dir, "b");
    // A Submit before both peers are registered is valid (it waits), but this
    // case needs the pair to be scheduled immediately to observe the data-PIN
    // failure. Wait for both registrations instead of racing slow Worker
    // startup under a loaded CI machine.
    wait_health(&mut c, |v| {
        v["workers"]["worker-a"].is_object() && v["workers"]["worker-b"].is_object()
    });
    let submitted = c.send("submit bad 2 exchange");
    assert_eq!(submitted["event"], "job", "unexpected submit: {submitted}");
    assert!(
        matches!(
            submitted["state"].as_str(),
            Some("Pending" | "Reserving" | "Starting" | "Running")
        ),
        "unexpected submit: {submitted}"
    );
    wait_health(&mut a, |v| {
        v["lease"]["execution"]["tasks"][0]["exchange"]["error"] == "data_identity"
    });
    let start = Instant::now();
    loop {
        let event = c.send("status bad");
        assert_ne!(event["state"], "Running");
        if event["generation"].as_u64().unwrap() > 1 {
            break;
        }
        assert!(start.elapsed() < TIMEOUT);
        thread::sleep(Duration::from_millis(30));
    }
    assert_eq!(c.send("health")["workers"].as_object().unwrap().len(), 2);
    c.send("cancel bad");
    wait_state(&mut c, "bad", "Cancelled");
    a.stop("shutdown");
    b.stop("shutdown");
    c.stop("shutdown");
}
