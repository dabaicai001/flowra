use super::{
    Process, WORKER, exchange, peer, receive_frame, register_duplex, send_frame, start_cluster,
    wait_health,
};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::time::{Duration, Instant};

fn registration() -> Value {
    json!({"type":"register","node_id":"worker-a","min_version":10,"max_version":10,
        "instance":"fixture","resources":{"slots":2,"capabilities":["probe"],"pool":"default",
        "labels":{},"cpuMillis":2000,"memoryMiB":2048}})
}

fn reserved(orders: &[Value]) -> Vec<Value> {
    orders
        .iter()
        .map(|order| json!({"allocation": order["allocation"], "outcome":"reserved"}))
        .collect()
}

fn started(orders: &[Value]) -> Vec<Value> {
    orders
        .iter()
        .map(|order| json!({"allocation": order["allocation"], "outcome":"running"}))
        .collect()
}

fn next_dispatch(stream: &mut super::Peer) -> Value {
    loop {
        let message = receive_frame(stream);
        match message["type"].as_str() {
            Some("dispatch") => return message,
            Some("heartbeat_ack") | Some("result_ack") => continue,
            _ => panic!("unexpected frame while waiting for dispatch: {message}"),
        }
    }
}

fn result_frame(
    registered: &Value,
    seq: u64,
    instruction_id: &Value,
    receipts: Vec<Value>,
) -> Value {
    json!({
        "type": "result",
        "session": registered["session"],
        "conn": registered["conn"],
        "seq": seq,
        "instruction_id": instruction_id,
        "receipts": receipts
    })
}

#[test]
fn full_duplex_push_reaches_idle_worker_without_any_poll() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut a, registration());
    assert_eq!(registered["version"], 10);
    assert_eq!(registered["heartbeat_ms"], 500);
    // Heartbeats are independent from business frames and do not carry orders.
    send_frame(
        &mut a,
        &json!({"type":"heartbeat","session":registered["session"],"conn":registered["conn"],"seq":1}),
    );
    assert_eq!(receive_frame(&mut a)["type"], "heartbeat_ack");

    let submitted = c.send("submit orders 2");
    assert_eq!(submitted["event"], "job");
    // No Poll/request was sent by the Worker: the Coordinator pushes Reserve.
    let dispatch = receive_frame(&mut a);
    assert_eq!(dispatch["type"], "dispatch");
    let orders = dispatch["instruction"]["orders"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(orders.len(), 2);
    assert!(
        orders
            .iter()
            .all(|order| order["action"].get("reserve").is_some()),
        "unexpected first orders: {orders:?}"
    );
    assert_eq!(dispatch["instruction"]["seq"], 1);
    let first_id = dispatch["instruction"]["instructionId"].clone();
    send_frame(
        &mut a,
        &result_frame(&registered, 1, &first_id, reserved(&orders)),
    );
    // The next Start batch is pushed as soon as the receipts are persisted.
    let start = next_dispatch(&mut a);
    let start_orders = start["instruction"]["orders"].as_array().unwrap().clone();
    assert!(start_orders.iter().all(|order| order["action"] == "start"));
    assert_eq!(start["instruction"]["seq"], 2);
    send_frame(
        &mut a,
        &result_frame(
            &registered,
            2,
            &start["instruction"]["instructionId"],
            started(&start_orders),
        ),
    );
    let running = wait_until(&mut c, "orders", "Running");
    assert_eq!(running["generation"], 1);
    // Idle again: further heartbeats still renew the lease and return no
    // business work. The protocol has no Worker-originated poll frame at all.
    let idle_started = Instant::now();
    let mut hb = 1;
    while idle_started.elapsed() < Duration::from_millis(700) {
        hb += 1;
        send_frame(
            &mut a,
            &json!({"type":"heartbeat","session":registered["session"],"conn":registered["conn"],"seq":hb}),
        );
        loop {
            let ack = receive_frame(&mut a);
            match ack["type"].as_str() {
                Some("result_ack") => continue,
                Some("heartbeat_ack") => {
                    assert_eq!(ack["seq"], hb);
                    break;
                }
                other => panic!("unexpected frame during idle heartbeat: {other:?} {ack}"),
            }
        }
    }
    let health = c.send("health");
    assert_eq!(health["control"]["businessPolls"], 0);
    assert!(health["control"]["heartbeats"].as_u64().unwrap() >= 1);
    c.stop("shutdown");
}

fn wait_until(c: &mut Process, id: &str, target: &str) -> Value {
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
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn resumed_connection_reconciles_the_pending_instruction_and_isolates_the_old_stream() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut old = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut old, registration());
    c.send("submit orders 2");
    let dispatch = receive_frame(&mut old);
    assert_eq!(dispatch["type"], "dispatch");
    let old_id = dispatch["instruction"]["instructionId"].clone();
    let old_seq = dispatch["instruction"]["seq"].clone();
    let orders = dispatch["instruction"]["orders"]
        .as_array()
        .unwrap()
        .clone();

    // A second connection with the same certificate and instance resumes the
    // still-leased session. The old stream must be stopped and fenced out.
    let mut resumed = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let mut resume_register = registration();
    resume_register["resume"] = json!({"session": registered["session"]});
    let registered2 = exchange(&mut resumed, resume_register);
    assert_eq!(registered2["resumed"], true);
    assert_eq!(registered2["session"], registered["session"]);
    assert_eq!(registered2["server_seq"], old_seq);
    assert_eq!(registered2["pending"]["instructionId"], old_id);
    assert_eq!(registered2["pending"]["seq"], old_seq);

    let mut header = [0_u8; 4];
    old.sock
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert!(
        old.read_exact(&mut header).is_err(),
        "superseded stream must be closed without delivering more orders"
    );
    // Replaying the pending result is accepted once; state advances once.
    send_frame(
        &mut resumed,
        &result_frame(&registered2, 1, &old_id, reserved(&orders)),
    );
    let start = next_dispatch(&mut resumed);
    let start_orders = start["instruction"]["orders"].as_array().unwrap().clone();
    assert!(start_orders.iter().all(|order| order["action"] == "start"));
    assert_eq!(start["instruction"]["seq"], 2);
    send_frame(
        &mut resumed,
        &result_frame(
            &registered2,
            2,
            &start["instruction"]["instructionId"],
            started(&start_orders),
        ),
    );
    let running = wait_until(&mut c, "orders", "Running");
    assert_eq!(running["generation"], 1);
    let health = wait_health(&mut c, |v| {
        v["workers"]["worker-a"]["session"] == registered["session"]
    });
    assert_eq!(
        health["workers"]["worker-a"]["session"],
        registered["session"]
    );
    c.stop("shutdown");
}

#[test]
fn out_of_order_result_sequence_is_rejected_without_advancing_state() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut a, registration());
    c.send("submit orders 2");
    let dispatch = receive_frame(&mut a);
    let orders = dispatch["instruction"]["orders"]
        .as_array()
        .unwrap()
        .clone();
    // The first result must carry seq 1; seq 2 is out of order and closes the
    // session before any receipt is applied.
    send_frame(
        &mut a,
        &result_frame(
            &registered,
            2,
            &dispatch["instruction"]["instructionId"],
            reserved(&orders),
        ),
    );
    let rejected = loop {
        let message = receive_frame(&mut a);
        if message["type"] == "rejected" {
            break message;
        }
    };
    assert_eq!(
        rejected,
        json!({"type":"rejected","reason":"invalid_message"})
    );
    wait_health(&mut c, |v| v["workers"] == json!({}));
    let status = c.send("status orders");
    assert_ne!(status["state"], "Running");
    c.stop("shutdown");
}

#[test]
fn heartbeat_sequence_and_old_session_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut a = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut a, registration());
    send_frame(
        &mut a,
        &json!({"type":"heartbeat","session":registered["session"],"conn":registered["conn"],"seq":1}),
    );
    assert_eq!(receive_frame(&mut a)["type"], "heartbeat_ack");
    // Skipped sequence is invalid.
    send_frame(
        &mut a,
        &json!({"type":"heartbeat","session":registered["session"],"conn":registered["conn"],"seq":3}),
    );
    assert_eq!(receive_frame(&mut a)["reason"], "invalid_heartbeat");
    wait_health(&mut c, |v| v["workers"] == json!({}));
    // A v10 connection that never claims an old polling version still works.
    let mut b = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let ok = exchange(&mut b, register_duplex("worker-a"));
    assert_eq!(ok["version"], 10);
    c.stop("shutdown");
}

#[test]
fn slow_reader_is_backpressured_without_blocking_a_healthy_peer() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut c = start_cluster(&dir, true);
    let mut slow = peer(c.address.as_ref().unwrap(), &dir, &dir);
    let registered = exchange(&mut slow, registration());
    let session = registered["session"].clone();
    let conn = registered["conn"].clone();
    // A real second Worker stays healthy while the first connection stops
    // reading and floods heartbeats. The Coordinator's bounded control queue
    // must close only the slow stream instead of blocking other sessions.
    let healthy = Process::start(WORKER, &dir.join("worker-b.json"), true);
    wait_health(&mut c, |v| {
        v["workers"]["worker-a"].is_object() && v["workers"]["worker-b"].is_object()
    });
    let seq_before = c.send("health")["workers"]["worker-b"]["seq"]
        .as_u64()
        .unwrap();

    let flood = std::thread::spawn(move || {
        for seq in 1..=20_000_u64 {
            let message = json!({
                "type": "heartbeat",
                "session": session,
                "conn": conn,
                "seq": seq
            });
            let bytes = serde_json::to_vec(&message).unwrap();
            if slow.write_all(&(bytes.len() as u32).to_be_bytes()).is_err()
                || slow.write_all(&bytes).is_err()
                || slow.flush().is_err()
            {
                break;
            }
        }
    });
    let dropped = wait_health(&mut c, |v| {
        v["workers"]["worker-a"].is_null() && v["workers"]["worker-b"].is_object()
    });
    assert_eq!(dropped["last_control_error"], "backpressure");
    assert!(
        dropped["control"]["backpressure"].as_u64().unwrap() >= 1,
        "backpressure was not accounted: {}",
        dropped["control"]
    );
    flood.join().unwrap();

    let submitted = c.send("submit healthy 1 probe mode=required workers=worker-b");
    assert_eq!(submitted["event"], "job", "{submitted}");
    let running = wait_until(&mut c, "healthy", "Running");
    assert_eq!(running["assignments"][0]["worker"], "worker-b");
    c.send("cancel healthy");
    wait_until(&mut c, "healthy", "Cancelled");
    let after = wait_health(&mut c, |v| {
        v["workers"]["worker-b"]["seq"]
            .as_u64()
            .is_some_and(|n| n > seq_before)
    });
    assert!(after["workers"]["worker-b"]["seq"].as_u64().unwrap() > seq_before);
    healthy.stop("shutdown");
    c.stop("shutdown");
}
