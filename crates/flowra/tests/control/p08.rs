use super::{COORDINATOR, Process, support};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

fn management(dir: &Path) -> (SocketAddr, String) {
    let discovery: Value =
        serde_json::from_slice(&fs::read(dir.join("coordinator.management.json")).unwrap())
            .unwrap();
    let address = discovery["address"].as_str().unwrap().parse().unwrap();
    let token = fs::read_to_string(dir.join("admin.token"))
        .unwrap()
        .trim()
        .to_owned();
    (address, token)
}

fn envelope(token: &str, request_id: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "apiVersion": "v1",
        "requestId": request_id,
        "token": token,
        "kind": "capabilities",
        "params": {},
    }))
    .unwrap()
}

fn call(dir: &Path, request_id: &str) -> Value {
    let (address, token) = management(dir);
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream.write_all(&envelope(&token, request_id)).unwrap();
    stream.write_all(b"\n").unwrap();
    stream.flush().unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn slow_connection(dir: &Path) -> TcpStream {
    let (address, _) = management(dir);
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(br#"{"apiVersion":"v1","requestId":"partial""#)
        .unwrap();
    stream.flush().unwrap();
    stream
}

fn single_worker(dir: &Path, tls: bool, timeout_ms: u64) -> Process {
    support::generate(dir, 0, true).unwrap();
    let path = dir.join("coordinator.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["management"]["apiWorkers"] = json!(1);
    config["management"]["apiQueue"] = json!(1);
    config["management"]["requestTimeoutMs"] = json!(timeout_ms);
    if tls {
        config["management"]["tls"] = json!({
            "ca":"ca.der", "certificate":"coordinator.der",
            "key":"coordinator.key", "serverName":"localhost"
        });
    }
    fs::write(&path, config.to_string()).unwrap();
    Process::start(COORDINATOR, &path, true)
}

fn drip(mut stream: TcpStream, bytes: Vec<u8>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        for byte in bytes {
            if stream.write_all(&[byte]).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
    })
}

#[test]
fn rejected_slow_sender_never_blocks_the_accept_thread() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("busy");
    let coordinator = single_worker(&dir, false, 3000);
    let active = slow_connection(&dir);
    thread::sleep(Duration::from_millis(100));
    let queued = slow_connection(&dir);
    thread::sleep(Duration::from_millis(100));
    let rejected = slow_connection(&dir);
    let sender = drip(rejected.try_clone().unwrap(), vec![b' '; 160]);
    let mut line = String::new();
    BufReader::new(rejected).read_line(&mut line).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap()["error"]["code"],
        "server_busy"
    );
    let start = Instant::now();
    let next = call(&dir, "busy-next");
    let elapsed = start.elapsed();
    drop(active);
    drop(queued);
    sender.join().unwrap();
    coordinator.stop("shutdown");
    assert_eq!(next["error"]["code"], "server_busy");
    assert!(
        elapsed < Duration::from_millis(750),
        "accept blocked {elapsed:?}"
    );
}

fn trickling_request(tls: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("slow");
    let coordinator = single_worker(&dir, tls, 350);
    let (address, _) = management(&dir);
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let bytes = if tls {
        let mut hello = Vec::new();
        let cfg =
            flowra_security::transport::client_config(&dir.join("ca.der"), None, None).unwrap();
        let mut tls =
            super::ClientConnection::new(std::sync::Arc::new(cfg), "localhost".try_into().unwrap())
                .unwrap();
        tls.write_tls(&mut hello).unwrap();
        assert!(hello.len() >= 160);
        hello[..160].to_vec()
    } else {
        vec![b' '; 160]
    };
    let sender = drip(stream.try_clone().unwrap(), bytes);
    let read = stream.read(&mut [0]);
    drop(stream);
    sender.join().unwrap();
    coordinator.stop("shutdown");
    assert!(
        matches!(read, Ok(0))
            || read.as_ref().is_err_and(|e| matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            )),
        "connection exceeded its entire request budget: {read:?}"
    );
}

#[test]
fn plain_reads_share_one_deadline() {
    trickling_request(false)
}

#[test]
fn partial_tls_handshake_shares_one_deadline() {
    trickling_request(true)
}

#[test]
fn management_api_is_bounded_and_the_sync_controller_is_independent() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("p08");
    support::generate(&dir, 0, true).unwrap();
    let path = dir.join("coordinator.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["management"]["apiWorkers"] = json!(2);
    config["management"]["apiQueue"] = json!(1);
    config["management"]["requestTimeoutMs"] = json!(1500);
    config["management"]["syncTickMs"] = json!(40);
    fs::write(&path, config.to_string()).unwrap();
    let coordinator = Process::start(COORDINATOR, &path, true);

    let first = call(&dir, "p08-cap-1");
    assert_eq!(first["ok"], json!(true), "{first}");
    let api = &first["result"]["server"]["api"];
    assert_eq!(api["workers"], json!(2));
    assert_eq!(api["queueCapacity"], json!(1));
    assert_eq!(api["controller"]["running"], json!(true));
    let ticks_before = api["controller"]["ticks"].as_u64().unwrap();

    // The controller advances on its own interval even with no API traffic.
    thread::sleep(Duration::from_millis(180));
    let second = call(&dir, "p08-cap-2");
    let ticks_after = second["result"]["server"]["api"]["controller"]["ticks"]
        .as_u64()
        .unwrap();
    assert!(
        ticks_after > ticks_before,
        "controller did not advance: {ticks_before} -> {ticks_after}"
    );

    // One slow client occupies only one worker; another request still gets a
    // bounded, prompt response and is never serialized behind it. Keep the
    // slow read timeout well above the fast-response bound so scheduler jitter
    // on a loaded CI host cannot look like serialization; a serialized request
    // would wait for the 1500 ms timeout and still fail this bound.
    let slow_a = slow_connection(&dir);
    thread::sleep(Duration::from_millis(60));
    let started = Instant::now();
    let fast = call(&dir, "p08-fast-while-slow");
    assert_eq!(fast["ok"], json!(true), "{fast}");
    assert!(
        started.elapsed() < Duration::from_millis(1000),
        "fast request waited behind the slow request: {:?}",
        started.elapsed()
    );

    // Fill both workers with incomplete requests, then fill the one-slot
    // queue. The next connection receives explicit bounded backpressure.
    let slow_b = slow_connection(&dir);
    thread::sleep(Duration::from_millis(80));
    let queued = slow_connection(&dir);
    thread::sleep(Duration::from_millis(80));
    let (address, token) = management(&dir);
    let mut rejected = TcpStream::connect(address).unwrap();
    rejected
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    rejected.write_all(&envelope(&token, "p08-busy")).unwrap();
    rejected.write_all(b"\n").unwrap();
    rejected.flush().unwrap();
    let mut line = String::new();
    BufReader::new(rejected).read_line(&mut line).unwrap();
    let busy: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(busy["ok"], json!(false), "{busy}");
    assert_eq!(busy["error"]["code"], json!("server_busy"), "{busy}");

    // Slow sockets expire at their configured read timeout, the queued job
    // drains, and the service remains usable without restarting.
    thread::sleep(Duration::from_millis(1800));
    drop(slow_a);
    drop(slow_b);
    drop(queued);
    let deadline = Instant::now() + Duration::from_secs(3);
    let recovered = loop {
        let value = call(&dir, "p08-recovered");
        if value["ok"] == json!(true) {
            break value;
        }
        assert!(Instant::now() < deadline, "API did not recover: {value}");
        thread::sleep(Duration::from_millis(50));
    };
    let api = &recovered["result"]["server"]["api"];
    assert!(api["rejectedBusy"].as_u64().unwrap() >= 1, "{api}");
    assert!(api["deadlineExceeded"].as_u64().unwrap() >= 1, "{api}");
    assert!(api["maxObservedInFlight"].as_u64().unwrap() <= 2, "{api}");
    assert_eq!(api["controller"]["running"], json!(true));
    assert!(
        api["controller"]["ticks"].as_u64().unwrap() > ticks_after,
        "{api}"
    );

    // Graceful shutdown stops accepting, lets active bounded work finish and
    // joins the controller. The same durable store is usable after restart.
    coordinator.stop("shutdown");

    let restarted = Process::start(COORDINATOR, &path, true);
    let after = call(&dir, "p08-restarted");
    assert_eq!(after["ok"], json!(true), "{after}");
    assert_eq!(after["result"]["server"]["api"]["workers"], json!(2));
    assert_eq!(
        after["result"]["server"]["api"]["controller"]["running"],
        json!(true)
    );
    // The API metrics reset with the process, proving the counters come from
    // the new bounded runtime rather than stale state.
    assert_eq!(after["result"]["server"]["api"]["connections"], json!(1));
    restarted.stop("shutdown");
}
