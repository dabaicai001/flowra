use super::{COORDINATOR, Process, TIMEOUT, WORKER, support};
use serde_json::{Value, json};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tokio_rustls::rustls::{
    ClientConfig, ClientConnection, RootCertStore, StreamOwned,
    crypto::aws_lc_rs::default_provider, pki_types::PrivatePkcs8KeyDer, version::TLS13,
};

mod api;
mod checkpoint;
mod dispatch;
mod f23;
mod p03;
mod p08;
mod plan;
mod plugin;
mod resources;
mod scheduling;
mod studio;
mod t04;
mod t06;
mod t07;
mod t08;
mod t10;
mod t11;
mod t20;

fn cluster(dir: &Path) -> Process {
    start_cluster(dir, false)
}

/// Ask Cargo for the exact artifact path instead of assuming a target layout.
pub(super) fn package_binary(package: &str, name: &str, kind: &str) -> PathBuf {
    let output = std::process::Command::new("cargo")
        .args([
            "build",
            "--locked",
            "--quiet",
            "--message-format=json-render-diagnostics",
            "-p",
            package,
            kind,
            name,
        ])
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap();
    assert!(output.status.success(), "cannot build fixture {name}");
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Ok(message) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if message["reason"] == "compiler-artifact"
            && message["target"]["name"] == name
            && let Some(path) = message["executable"].as_str()
        {
            return PathBuf::from(path);
        }
    }
    panic!("cargo did not report an executable for {name}");
}

fn start_cluster(dir: &Path, dispatch: bool) -> Process {
    support::generate(dir, 0, dispatch).unwrap();
    let coordinator = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    for node in ["coordinator", "worker-a", "worker-b"] {
        let file = dir.join(format!("{node}.json"));
        let mut config: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        config["control"]["address"] = json!(coordinator.address.as_ref().unwrap());
        fs::write(file, config.to_string()).unwrap();
    }
    coordinator
}

fn wait_health(process: &mut Process, expected: impl Fn(&Value) -> bool) -> Value {
    let start = Instant::now();
    loop {
        let event = process.send("health");
        if expected(&event) {
            return event;
        }
        assert!(start.elapsed() < TIMEOUT, "unexpected health: {event}");
        thread::sleep(Duration::from_millis(30));
    }
}

#[test]
fn two_workers_renew_and_reconnect_after_coordinator_loss() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut server = cluster(&dir);
    let mut a = Process::start(WORKER, &dir.join("worker-a.json"), true);
    let mut b = Process::start(WORKER, &dir.join("worker-b.json"), true);
    let online = |h: &Value| {
        ["worker-a", "worker-b"]
            .iter()
            .all(|id| h["workers"][id]["seq"].as_u64().is_some_and(|seq| seq > 0))
    };
    let first = wait_health(&mut server, online);
    let before = wait_health(&mut a, |v| v["registered"] == true);
    assert_eq!(
        before["lease"]["session"],
        first["workers"]["worker-a"]["session"]
    );
    assert_ne!(
        before["lease"]["session"],
        first["workers"]["worker-b"]["session"]
    );
    let job = server.send("submit orders");
    assert_eq!(job["state"], "Pending");
    assert_eq!(job["reason"], "dispatch_unavailable");

    server.child.kill().unwrap();
    server.child.wait().unwrap();
    wait_health(&mut a, |v| v["registered"] == false && v["lease"].is_null());
    wait_health(&mut b, |v| v["registered"] == false);
    let mut restarted = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let second = wait_health(&mut restarted, online);
    for id in ["worker-a", "worker-b"] {
        assert_ne!(
            first["workers"][id]["session"],
            second["workers"][id]["session"]
        );
        assert_eq!(
            first["workers"][id]["instance"],
            second["workers"][id]["instance"]
        );
    }
    a.stop("shutdown");
    wait_health(&mut restarted, |v| {
        v["workers"]["worker-a"].is_null() && v["workers"]["worker-b"].is_object()
    });
    b.stop("shutdown");
    wait_health(&mut restarted, |v| v["workers"] == json!({}));
    assert_eq!(
        restarted.send("submit orders")["reason"],
        "no_available_worker"
    );
    restarted.stop("shutdown");
}

type Peer = StreamOwned<ClientConnection, TcpStream>;

// Forward encrypted bytes unchanged. Closing this relay disconnects only A.
fn relay(listener: &TcpListener, address: &str) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    let client = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(e) => panic!("relay accept: {e}"),
        }
    };
    client.set_nonblocking(false).unwrap();
    let server = TcpStream::connect_timeout(&address.parse().unwrap(), TIMEOUT).unwrap();
    for (from, to) in [(&client, &server), (&server, &client)] {
        let mut src = from.try_clone().unwrap();
        let mut dst = to.try_clone().unwrap();
        thread::spawn(move || {
            let _ = std::io::copy(&mut src, &mut dst);
            let _ = dst.shutdown(Shutdown::Both);
        });
    }
    client
}

#[test]
fn one_severed_link_gets_a_new_session_without_disturbing_its_peer() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut server = cluster(&dir);
    let address = server.address.clone().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let path = dir.join("worker-a.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["control"]["address"] = json!(listener.local_addr().unwrap());
    fs::write(&path, config.to_string()).unwrap();
    let mut a = Process::start(WORKER, &path, true);
    let b = Process::start(WORKER, &dir.join("worker-b.json"), true);
    let link = relay(&listener, &address);
    let first = wait_health(&mut server, |v| {
        v["workers"].as_object().unwrap().len() == 2
    });
    link.shutdown(Shutdown::Both).unwrap();
    wait_health(&mut server, |v| v["workers"]["worker-a"].is_null());
    wait_health(&mut a, |v| v["registered"] == false);
    let _replacement = relay(&listener, &address);
    let b_seq = first["workers"]["worker-b"]["seq"].as_u64().unwrap();
    let next = wait_health(&mut server, |v| {
        v["workers"]["worker-a"]["seq"]
            .as_u64()
            .is_some_and(|n| n > 0)
            && v["workers"]["worker-b"]["seq"]
                .as_u64()
                .is_some_and(|n| n > b_seq)
    });
    assert_ne!(
        first["workers"]["worker-a"]["session"],
        next["workers"]["worker-a"]["session"]
    );
    assert_eq!(
        first["workers"]["worker-b"]["session"],
        next["workers"]["worker-b"]["session"]
    );
    a.stop("shutdown");
    b.stop("shutdown");
    server.stop("shutdown");
}

fn peer(address: &str, trust: &Path, identity: &Path) -> Peer {
    let mut roots = RootCertStore::empty();
    roots
        .add(fs::read(trust.join("ca.der")).unwrap().into())
        .unwrap();
    let key = PrivatePkcs8KeyDer::from(fs::read(identity.join("worker-a.key")).unwrap());
    let client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![fs::read(identity.join("worker-a.der")).unwrap().into()],
            key.into(),
        )
        .unwrap();
    let connection =
        ClientConnection::new(Arc::new(client), "localhost".try_into().unwrap()).unwrap();
    let socket = TcpStream::connect_timeout(&address.parse().unwrap(), TIMEOUT).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(TIMEOUT)).unwrap();
    socket.set_nodelay(true).unwrap();
    StreamOwned::new(connection, socket)
}

pub(super) fn send_frame(stream: &mut Peer, msg: &Value) {
    let bytes = serde_json::to_vec(&msg).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
    stream.flush().unwrap();
}

pub(super) fn receive_frame(stream: &mut Peer) -> Value {
    let mut header = [0; 4];
    stream.read_exact(&mut header).unwrap();
    let size = u32::from_be_bytes(header) as usize;
    assert!(size <= 128 * 1024);
    let mut payload = vec![0; size];
    stream.read_exact(&mut payload).unwrap();
    serde_json::from_slice(&payload).unwrap()
}

pub(super) fn exchange(stream: &mut Peer, msg: Value) -> Value {
    send_frame(stream, &msg);
    receive_frame(stream)
}

fn register(id: &str, version: u16) -> Value {
    json!({"type":"register","node_id":id,"instance":"test","min_version":version,"max_version":version})
}

pub(super) fn register_duplex(id: &str) -> Value {
    register(id, 10)
}

#[test]
fn worker_rejects_unknown_server_and_invalid_local_settings() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let other = tmp.path().join("other");
    support::generate(&other, 0, false).unwrap();
    let mut server = cluster(&dir);
    let path = dir.join("worker-a.json");
    let mut config: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["control"]["ca"] = json!("../other/ca.der");
    fs::write(&path, config.to_string()).unwrap();
    let mut worker = Process::start(WORKER, &path, true);
    let health = wait_health(&mut worker, |v| v["last_control_error"] == "tls_rejected");
    assert_eq!(health["registered"], false);
    assert_eq!(server.send("health")["workers"], json!({}));
    worker.stop("shutdown");
    server.stop("shutdown");

    for (field, value) in [
        ("address", "0.0.0.0:9751"),
        ("key", "worker-b.key"),
        ("key", "absent.key"),
    ] {
        let mut broken = config.clone();
        broken["control"][field] = json!(value);
        fs::write(&path, broken.to_string()).unwrap();
        let out = std::process::Command::new(WORKER)
            .arg("--config")
            .arg(&path)
            .arg("--console")
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        let event: Value = serde_json::from_slice(&out.stderr).unwrap();
        assert_eq!(event["event"], "error");
        assert!(!event.to_string().contains(value));
    }
}

#[test]
fn rejects_wrong_identity_version_stale_and_repeated_heartbeats() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let other = tmp.path().join("other");
    support::generate(&other, 0, false).unwrap();
    let mut server = cluster(&dir);
    let address = server.address.clone().unwrap();
    let mut untrusted = peer(&address, &dir, &other);
    let _ = untrusted.write_all(&[0, 0, 0, 2, b'{', b'}']);
    assert!(untrusted.read_exact(&mut [0; 4]).is_err());
    wait_health(&mut server, |v| v["last_control_error"] == "tls_rejected");
    let connect = || peer(&address, &dir, &dir);
    for version in 1..=9 {
        assert_eq!(
            exchange(&mut connect(), register("worker-a", version)),
            json!({"type":"rejected","reason":"incompatible_version"}),
            "legacy polling version {version} must be rejected explicitly"
        );
        assert_eq!(server.send("health")["workers"], json!({}));
    }
    assert_eq!(
        exchange(&mut connect(), register("worker-b", 10)),
        json!({"type":"rejected","reason":"identity_mismatch"})
    );
    assert_eq!(server.send("health")["workers"], json!({}));
    let mut a = connect();
    let ok = exchange(&mut a, register_duplex("worker-a"));
    assert_eq!(ok["version"], 10);
    assert_eq!(ok["resumed"], false);
    assert_eq!(ok["heartbeat_ms"], 500);
    assert_eq!(ok["server_seq"], 0);
    assert_eq!(
        exchange(&mut connect(), register_duplex("worker-a"))["reason"],
        "already_online"
    );
    let heartbeat = json!({"type":"heartbeat","session":ok["session"],"conn":ok["conn"],"seq":1});
    assert_eq!(exchange(&mut a, heartbeat.clone())["type"], "heartbeat_ack");
    assert_eq!(
        exchange(&mut a, heartbeat.clone())["reason"],
        "invalid_heartbeat"
    );
    wait_health(&mut server, |v| v["workers"] == json!({}));
    let mut replacement = connect();
    let current = exchange(&mut replacement, register_duplex("worker-a"));
    assert_ne!(ok["session"], current["session"]);
    assert_eq!(
        exchange(&mut replacement, heartbeat)["reason"],
        "invalid_heartbeat"
    );
    wait_health(&mut server, |v| v["workers"] == json!({}));
    server.stop("shutdown");
}

#[test]
fn malformed_and_idle_peers_do_not_prevent_healthy_renewals() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("cluster");
    let mut server = cluster(&dir);
    let mut healthy = Process::start(WORKER, &dir.join("worker-b.json"), true);
    let address = server.address.clone().unwrap();
    wait_health(&mut server, |v| v["workers"]["worker-b"].is_object());
    for (len, body, expected) in [
        (131_073_u32, "", "invalid_length"),
        (3, "xxx", "invalid_message"),
        (10, "{}", "truncated_frame"),
    ] {
        let mut p = peer(&address, &dir, &dir);
        p.write_all(&len.to_be_bytes()).unwrap();
        p.write_all(body.as_bytes()).unwrap();
        p.flush().unwrap();
        p.sock.shutdown(Shutdown::Write).unwrap();
        wait_health(&mut server, |v| v["last_control_error"] == expected);
    }
    let mut idle = peer(&address, &dir, &dir);
    assert_eq!(
        exchange(&mut idle, register_duplex("worker-a"))["lease_ms"],
        3000
    );
    idle.write_all(&[0, 0]).unwrap();
    idle.flush().unwrap();
    let status = wait_health(&mut server, |v| {
        v["workers"]["worker-a"].is_null() && v["last_control_error"] == "timeout"
    });
    assert!(status["workers"]["worker-b"]["seq"].as_u64().unwrap() >= 2);
    assert_eq!(healthy.send("health")["registered"], true);
    healthy.stop("shutdown");
    server.stop("shutdown");
}
