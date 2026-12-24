use super::{COORDINATOR, Process, WORKER};
use flowra_security::pki::{NodeRole, PkiStore};
use serde_json::{Value, json};
use std::fs;
use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::Path;
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio_rustls::rustls::{
    ClientConfig, ClientConnection, RootCertStore, StreamOwned,
    crypto::aws_lc_rs::default_provider, pki_types::ServerName, version::TLS13,
};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");
const DEADLINE: Duration = Duration::from_secs(10);

fn local_non_loopback_ip() -> IpAddr {
    let socket = UdpSocket::bind("0.0.0.0:0").unwrap();
    // No packet is sent; this asks the OS routing table for the outbound
    // interface address. CI runners have a routable non-loopback NIC.
    let _ = socket.connect("192.0.2.1:9");
    let ip = socket.local_addr().unwrap().ip();
    assert!(
        !ip.is_loopback() && !ip.is_unspecified(),
        "P03 production test requires a non-loopback interface, got {ip}"
    );
    ip
}

fn free_port(ip: IpAddr) -> u16 {
    let listener = TcpListener::bind((ip, 0)).unwrap();
    listener.local_addr().unwrap().port()
}

fn run_flowra(dir: &Path, args: &[&str], stdin: Option<&[u8]>) -> (i32, Value, String) {
    let mut command = ProcessCommand::new(CLI);
    command.current_dir(dir).args(args);
    command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    let mut child = command.spawn().unwrap();
    if let Some(bytes) = stdin {
        child.stdin.as_mut().unwrap().write_all(bytes).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let value: Value = serde_json::from_str(stdout.trim()).unwrap_or_else(|error| {
        panic!("CLI output is not one JSON value ({error}): stdout={stdout:?}, stderr={stderr:?}")
    });
    (
        output.status.code().unwrap_or(-1),
        value,
        stderr.into_owned(),
    )
}

fn wait_health(process: &mut Process, expected: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let event = process.send("health");
        if expected(&event) {
            return event;
        }
        assert!(
            Instant::now() < deadline,
            "health did not converge, last event: {event}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn raw_management_https(dir: &Path, config: &str, token: &str, request_id: &str) -> Value {
    let coordinator: Value = serde_json::from_slice(&fs::read(dir.join(config)).unwrap()).unwrap();
    let management = &coordinator["management"];
    let address: SocketAddr = management["address"].as_str().unwrap().parse().unwrap();
    let server_name = management["tls"]["serverName"].as_str().unwrap().to_owned();
    let ca_path = dir.join(management["tls"]["ca"].as_str().unwrap());
    let mut roots = RootCertStore::empty();
    for cert in flowra_security::pki::parse_certificate_bundle(&fs::read(ca_path).unwrap()).unwrap()
    {
        roots.add(cert.into()).unwrap();
    }
    let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connection =
        ClientConnection::new(Arc::new(config), ServerName::try_from(server_name).unwrap())
            .unwrap();
    let socket = TcpStream::connect_timeout(&address, DEADLINE).unwrap();
    socket.set_read_timeout(Some(DEADLINE)).unwrap();
    socket.set_write_timeout(Some(DEADLINE)).unwrap();
    let mut stream = StreamOwned::new(connection, socket);
    let envelope = json!({
        "apiVersion": "v1",
        "requestId": request_id,
        "token": token,
        "kind": "capabilities",
        "params": {},
    });
    stream
        .write_all(serde_json::to_vec(&envelope).unwrap().as_slice())
        .unwrap();
    stream.write_all(b"\n").unwrap();
    stream.flush().unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    serde_json::from_slice(&response).unwrap()
}

fn restart_worker(server: &mut Process, worker: Process, config: &Path) -> Process {
    let previous = server.send("health")["workers"]["worker-a"]["session"]
        .as_str()
        .map(str::to_owned);
    worker.stop("shutdown");
    let replacement = Process::start(WORKER, config, true);
    wait_health(server, |event| {
        event["workers"]["worker-a"]["session"]
            .as_str()
            .is_some_and(|session| Some(session.to_owned()) != previous)
            && event["workers"]["worker-a"]["seq"]
                .as_u64()
                .is_some_and(|seq| seq > 0)
    });
    replacement
}

#[test]
fn production_security_rotation_and_revocation_work_end_to_end() {
    let ip = local_non_loopback_ip();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let pki_dir = dir.join("pki");
    let mut pki = PkiStore::init(&pki_dir, "Flowra P03 Test CA", 3600).unwrap();
    let ips = [ip];
    pki.issue_node(
        "coordinator",
        NodeRole::Coordinator,
        &["coordinator.internal".into()],
        &ips,
        3600,
    )
    .unwrap();
    let worker_dns = [
        "worker-a.internal".to_owned(),
        "exchange.flowra.invalid".into(),
    ];
    let initial = pki
        .issue_node("worker-a", NodeRole::Worker, &worker_dns, &ips, 3600)
        .unwrap();
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    pki.issue_node_with_window(
        "expired-worker",
        NodeRole::Worker,
        &worker_dns,
        &ips,
        now_ms.saturating_sub(7_200_000),
        now_ms.saturating_sub(3_600_000),
    )
    .unwrap();

    // Use the new unified CLI for offline vault administration. Secrets are
    // passed only on stdin and never appear in arguments or output.
    let (code, value, _) = run_flowra(dir, &["security", "vault-keygen", "master.key"], None);
    assert_eq!(code, 0, "{value}");
    let (code, value, _) = run_flowra(
        dir,
        &[
            "security",
            "vault-init",
            "vault.json",
            "--key-file",
            "master.key",
        ],
        None,
    );
    assert_eq!(code, 0, "{value}");
    let admin_token = "p03-admin-token-0123456789abcdef";
    let viewer_token = "p03-viewer-token-0123456789abcdef";
    for (name, token) in [
        ("management-admin-token", admin_token),
        ("management-viewer-token", viewer_token),
    ] {
        let (code, value, _) = run_flowra(
            dir,
            &[
                "security",
                "vault-set",
                "vault.json",
                "--key-file",
                "master.key",
                "--name",
                name,
            ],
            Some(format!("{token}\n").as_bytes()),
        );
        assert_eq!(code, 0, "{value}");
        assert!(!value.to_string().contains(token));
    }

    let control_port = free_port(ip);
    let management_port = free_port(ip);
    let security = json!({
        "deploymentMode": "production",
        "ca": "pki/ca-bundle.pem",
        "revocations": "pki/pki.json",
    });
    let coordinator = json!({
        "role": "coordinator",
        "node_id": "coordinator",
        "mode": "production",
        "max_pending": 16,
        "control": {
            "address": format!("{ip}:{control_port}"),
            "ca": "pki/ca-bundle.pem",
            "certificate": "pki/nodes/coordinator.der",
            "key": "pki/nodes/coordinator.key",
            "revocations": "pki/pki.json",
            "workers": {
                "worker-a": "pki/nodes/worker-a.trust.pem",
                "expired-worker": "pki/nodes/expired-worker.trust.pem"
            },
            "job_store": "jobs.sqlite"
        },
        "management": {
            "address": format!("{ip}:{management_port}"),
            "store": "management.sqlite",
            "checkpointDir": "checkpoints",
            "confirmationTtlMs": 60000,
            "tls": {
                "ca": "pki/ca-bundle.pem",
                "certificate": "pki/nodes/coordinator.der",
                "key": "pki/nodes/coordinator.key",
                "serverName": "coordinator.internal"
            },
            "vault": "vault.json",
            "vaultKeyFile": "master.key",
            "identities": {
                "admin": {"role": "admin", "tokenSecret": "management-admin-token"},
                "viewer": {"role": "viewer", "tokenSecret": "management-viewer-token"}
            }
        }
    });
    let worker = json!({
        "role": "worker",
        "node_id": "worker-a",
        "mode": "production",
        "control": {
            "address": format!("{ip}:{control_port}"),
            "ca": "pki/ca-bundle.pem",
            "certificate": "pki/nodes/worker-a.der",
            "key": "pki/nodes/worker-a.key",
            "revocations": "pki/pki.json",
            "server_name": "coordinator.internal",
            "server_id": "coordinator",
            "resources": {
                "slots": 1,
                "capabilities": ["probe"],
                "pool": "default",
                "cpuMillis": 1000,
                "memoryMiB": 512
            }
        }
    });
    // Avoid an unused local while keeping the fixture self-describing.
    let _ = security;
    fs::write(dir.join("coordinator.json"), coordinator.to_string()).unwrap();
    fs::write(dir.join("worker-a.json"), worker.to_string()).unwrap();
    let mut expired_worker = worker.clone();
    expired_worker["node_id"] = json!("expired-worker");
    expired_worker["control"]["certificate"] = json!("pki/nodes/expired-worker.der");
    expired_worker["control"]["key"] = json!("pki/nodes/expired-worker.key");
    fs::write(dir.join("expired-worker.json"), expired_worker.to_string()).unwrap();

    let mut server = Process::start(COORDINATOR, &dir.join("coordinator.json"), true);
    let worker_process = Process::start(WORKER, &dir.join("worker-a.json"), true);
    wait_health(&mut server, |event| {
        event["workers"]["worker-a"].is_object()
    });

    // A CA-signed but expired leaf fails the TLS handshake before
    // registration; it does not occupy a Worker lease.
    let mut expired = Process::start(WORKER, &dir.join("expired-worker.json"), true);
    let expired_health = wait_health(&mut expired, |event| {
        matches!(
            event["last_control_error"].as_str(),
            Some("tls_rejected" | "disconnected")
        ) && event["registered"] == false
    });
    assert_eq!(expired_health["registered"], false);
    expired.stop("shutdown");

    let (code, value, stderr) = run_flowra(
        dir,
        &[
            "--config",
            "coordinator.json",
            "resources",
            "get",
            "security",
            "coordinator",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 0, "stderr={stderr} value={value}");
    let status = &value["result"]["resource"];
    assert_eq!(status["deploymentMode"], "production");
    assert_eq!(status["loopbackAllowed"], false);
    assert_eq!(status["controlMutualTls"], true);
    assert_eq!(status["managementTls"], true);
    assert_eq!(status["vaultConfigured"], true);
    assert_eq!(status["secretBackedIdentities"], 2);
    assert!(!value.to_string().contains(admin_token));

    // A viewer can read security status; bootstrap write permission still
    // belongs to the separate admin identity.
    let (code, value, _) = run_flowra(
        dir,
        &[
            "--config",
            "coordinator.json",
            "--identity",
            "viewer",
            "invoke",
            "security.status",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 0, "{value}");
    assert_eq!(value["result"]["deploymentMode"], "production");
    let (code, value, _) = run_flowra(
        dir,
        &[
            "--config",
            "coordinator.json",
            "--identity",
            "viewer",
            "invoke",
            "process.shutdown",
            "--json",
        ],
        None,
    );
    assert_eq!(code, 3, "{value}");

    // Management token rotation is picked up on the next TLS connection.
    // The old token remains valid only during the explicit grace window.
    let new_admin_token = "p03-rotated-admin-token-0123456789";
    let (code, value, _) = run_flowra(
        dir,
        &[
            "security",
            "vault-rotate",
            "vault.json",
            "--key-file",
            "master.key",
            "--name",
            "management-admin-token",
        ],
        Some(format!("{new_admin_token}\n").as_bytes()),
    );
    assert_eq!(code, 0, "{value}");
    assert!(raw_management_https(dir, "coordinator.json", admin_token, "old-grace")["ok"] == true);
    assert!(
        raw_management_https(dir, "coordinator.json", new_admin_token, "new-current")["ok"] == true
    );
    let (code, value, _) = run_flowra(
        dir,
        &[
            "security",
            "vault-finalize",
            "vault.json",
            "--key-file",
            "master.key",
            "--name",
            "management-admin-token",
        ],
        None,
    );
    assert_eq!(code, 0, "{value}");
    let old_response = raw_management_https(dir, "coordinator.json", admin_token, "old-closed");
    assert_eq!(old_response["ok"], false);
    assert!(
        raw_management_https(dir, "coordinator.json", new_admin_token, "new-still-valid")["ok"]
            == true
    );

    // CA rotation: old and new CA roots coexist in the trust bundle while
    // the coordinator leaf is replaced under the new CA.
    let _ = pki.rotate_ca("Flowra P03 Next CA", 3600).unwrap();
    pki.rotate_node("coordinator", &["coordinator.internal".into()], &ips, 3600)
        .unwrap();
    let worker_process = restart_worker(&mut server, worker_process, &dir.join("worker-a.json"));

    // Rotate the worker leaf under the new CA. Old and new leaves overlap in
    // the coordinator trust bundle until the old serial is revoked.
    let old_serial = initial.serial.clone();
    let rotated = pki
        .rotate_node("worker-a", &worker_dns, &ips, 3600)
        .unwrap();
    assert_ne!(rotated.serial, old_serial);
    let worker_process = restart_worker(&mut server, worker_process, &dir.join("worker-a.json"));
    pki.revoke_serial("worker-a", &old_serial).unwrap();
    let worker_process = restart_worker(&mut server, worker_process, &dir.join("worker-a.json"));

    // Retire the previous CA only after both leaves moved to the new CA.
    pki.retire_previous_ca().unwrap();
    let worker_process = restart_worker(&mut server, worker_process, &dir.join("worker-a.json"));

    // Revoking the active leaf prevents a fresh handshake and removes the
    // Worker from online scheduling.
    pki.revoke_node("worker-a").unwrap();
    worker_process.stop("shutdown");
    let mut rejected = Process::start(WORKER, &dir.join("worker-a.json"), true);
    let health = wait_health(&mut rejected, |event| {
        matches!(
            event["last_control_error"].as_str(),
            Some("certificate_revoked" | "identity_mismatch" | "tls_rejected")
        )
    });
    assert_eq!(health["registered"], false);
    wait_health(&mut server, |event| event["workers"]["worker-a"].is_null());
    rejected.stop("shutdown");
    server.stop("shutdown");
}
