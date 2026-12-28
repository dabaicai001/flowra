use super::COORDINATOR;
use flowra_security::pki::{NodeRole, PkiStore};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::Path;
use std::process::{Child, Command as ProcessCommand, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;
use tokio_rustls::rustls::{
    ClientConfig, ClientConnection, RootCertStore, StreamOwned,
    crypto::aws_lc_rs::default_provider,
    pki_types::{PrivatePkcs8KeyDer, ServerName},
    version::TLS13,
};

const CLI: &str = env!("CARGO_BIN_EXE_flowra");
const STUDIO: &str = env!("CARGO_BIN_EXE_flowra-studio");
const DEADLINE: Duration = Duration::from_secs(20);

fn local_non_loopback_ip() -> IpAddr {
    let socket = UdpSocket::bind("0.0.0.0:0").unwrap();
    let _ = socket.connect("192.0.2.1:9");
    let ip = socket.local_addr().unwrap().ip();
    assert!(
        !ip.is_loopback() && !ip.is_unspecified(),
        "F23 TLS fixture requires a non-loopback interface, got {ip}"
    );
    ip
}

fn free_port(ip: IpAddr) -> u16 {
    let listener = TcpListener::bind((ip, 0)).unwrap();
    listener.local_addr().unwrap().port()
}

fn sha256_file(path: &Path) -> String {
    let mut hasher = Sha256::new();
    hasher.update(fs::read(path).unwrap());
    format!("{:x}", hasher.finalize())
}

fn run_command(
    bin: &str,
    dir: &Path,
    args: &[&str],
    stdin: Option<&[u8]>,
) -> (i32, String, String) {
    let mut command = ProcessCommand::new(bin);
    command
        .current_dir(dir)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.stdin(if stdin.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    let mut child = command
        .spawn()
        .unwrap_or_else(|error| panic!("cannot start {bin}: {error}"));
    if let Some(bytes) = stdin {
        child.stdin.as_mut().unwrap().write_all(bytes).unwrap();
        drop(child.stdin.take());
    }
    let output = child.wait_with_output().unwrap();
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

struct Captured {
    child: Child,
    stdout: Arc<Mutex<Vec<String>>>,
    stderr: Arc<Mutex<Vec<String>>>,
    stdout_thread: Option<thread::JoinHandle<()>>,
    stderr_thread: Option<thread::JoinHandle<()>>,
}

impl Captured {
    fn spawn(bin: &str, args: &[&str], dir: &Path) -> (Self, Value) {
        let mut child = ProcessCommand::new(bin)
            .args(args)
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("cannot start {bin}: {error}"));
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let out = child.stdout.take().unwrap();
        let err = child.stderr.take().unwrap();
        let (tx, rx) = mpsc::sync_channel::<String>(256);
        let out_buffer = stdout.clone();
        let stdout_thread = thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                let Ok(line) = line else { break };
                out_buffer.lock().unwrap().push(line.clone());
                let _ = tx.try_send(line);
            }
        });
        let err_buffer = stderr.clone();
        let stderr_thread = thread::spawn(move || {
            for line in BufReader::new(err).lines() {
                let Ok(line) = line else { break };
                err_buffer.lock().unwrap().push(line);
            }
        });
        let first = match rx.recv_timeout(DEADLINE) {
            Ok(line) => line,
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{bin} emitted no start event; stderr={:?}",
                    stderr.lock().unwrap()
                );
            }
        };
        let started: Value = serde_json::from_str(&first)
            .unwrap_or_else(|error| panic!("{bin} start event is not JSON ({error}): {first:?}"));
        (
            Self {
                child,
                stdout,
                stderr,
                stdout_thread: Some(stdout_thread),
                stderr_thread: Some(stderr_thread),
            },
            started,
        )
    }

    fn stdout_text(&self) -> String {
        self.stdout.lock().unwrap().join("\n")
    }

    fn stderr_text(&self) -> String {
        self.stderr.lock().unwrap().join("\n")
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(handle) = self.stdout_thread.take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for Captured {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Fixture {
    temp: tempfile::TempDir,
    ip: IpAddr,
    coordinator: Captured,
    admin_token: &'static str,
    viewer_token: &'static str,
    wrong_token: &'static str,
}

impl Fixture {
    fn dir(&self) -> &Path {
        self.temp.path()
    }
}

fn start_secure_fixture() -> Fixture {
    let ip = local_non_loopback_ip();
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let admin_token = "f23-admin-vault-secret-0123456789abcdef";
    let viewer_token = "f23-viewer-vault-secret-0123456789abcdef";
    let wrong_token = "f23-wrong-bearer-canary-0123456789abcdef";
    let mut pki = PkiStore::init(&dir.join("pki"), "Flowra F23 Test CA", 3600).unwrap();
    let ips = [ip];
    pki.issue_node(
        "coordinator",
        NodeRole::Coordinator,
        &["coordinator.internal".into()],
        &ips,
        3600,
    )
    .unwrap();
    pki.issue_node(
        "studio",
        NodeRole::Worker,
        &["studio.internal".into()],
        &ips,
        3600,
    )
    .unwrap();
    for browser in ["browser-admin", "browser-viewer", "browser-intruder"] {
        pki.issue_node(
            browser,
            NodeRole::Worker,
            &[format!("{browser}.internal")],
            &ips,
            3600,
        )
        .unwrap();
    }

    let (code, _, stderr) =
        run_command(CLI, dir, &["security", "vault-keygen", "master.key"], None);
    assert_eq!(code, 0, "vault-keygen failed: {stderr}");
    let (code, _, stderr) = run_command(
        CLI,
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
    assert_eq!(code, 0, "vault-init failed: {stderr}");
    for (name, token) in [
        ("management-admin-token", admin_token),
        ("management-viewer-token", viewer_token),
    ] {
        let input = format!("{token}\n");
        let (code, stdout, stderr) = run_command(
            CLI,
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
            Some(input.as_bytes()),
        );
        assert_eq!(code, 0, "vault-set {name} failed: {stderr}");
        assert!(!stdout.contains(token), "vault-set echoed a token");
    }

    let bindings = json!([
        {"identity": "admin", "sha256": sha256_file(&dir.join("pki/nodes/browser-admin.der"))},
        {"identity": "viewer", "sha256": sha256_file(&dir.join("pki/nodes/browser-viewer.der"))},
    ]);
    fs::write(dir.join("browser.json"), bindings.to_string()).unwrap();
    let port = free_port(ip);
    let config = json!({
        "role": "coordinator",
        "node_id": "coordinator",
        "mode": "production",
        "max_pending": 16,
        "management": {
            "address": format!("{ip}:{port}"),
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
    fs::write(dir.join("coordinator.json"), config.to_string()).unwrap();
    let (coordinator, started) =
        Captured::spawn(COORDINATOR, &["--config", "coordinator.json"], dir);
    assert_eq!(started["event"], "started", "{started}");
    assert!(started["management_address"].is_string(), "{started}");
    assert!(
        dir.join("coordinator.management.json").is_file(),
        "management discovery was not published"
    );
    Fixture {
        temp,
        ip,
        coordinator,
        admin_token,
        viewer_token,
        wrong_token,
    }
}

fn cli_at(
    dir: &Path,
    identity: Option<&str>,
    args: &[&str],
    input: Option<&Value>,
) -> (i32, Value, String, String) {
    let mut argv: Vec<String> = vec![
        "--config".into(),
        dir.join("coordinator.json").to_string_lossy().into_owned(),
    ];
    if let Some(identity) = identity {
        argv.push("--identity".into());
        argv.push(identity.into());
    }
    argv.extend(args.iter().map(|arg| (*arg).to_owned()));
    let refs: Vec<&str> = argv.iter().map(String::as_str).collect();
    let input_bytes = input.map(|value| serde_json::to_vec(value).unwrap());
    let (code, stdout, stderr) = run_command(CLI, dir, &refs, input_bytes.as_deref());
    let value: Value = serde_json::from_str(stdout.trim()).unwrap_or_else(|error| {
        panic!("CLI stdout is not JSON ({error}): {stdout:?}; stderr={stderr:?}")
    });
    (code, value, stdout, stderr)
}

fn tls_client_config(ca: &Path, identity: Option<(&Path, &Path)>) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    for cert in flowra_security::pki::parse_certificate_bundle(&fs::read(ca).unwrap()).unwrap() {
        roots.add(cert.into()).unwrap();
    }
    let builder = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_protocol_versions(&[&TLS13])
        .unwrap()
        .with_root_certificates(roots);
    match identity {
        Some((certificate, key)) => builder
            .with_client_auth_cert(
                vec![fs::read(certificate).unwrap().into()],
                PrivatePkcs8KeyDer::from(fs::read(key).unwrap()).into(),
            )
            .unwrap(),
        None => builder.with_no_client_auth(),
    }
}

fn management_call(
    dir: &Path,
    token: &str,
    kind: &str,
    params: Value,
    request_id: &str,
) -> (Value, String) {
    let config: Value =
        serde_json::from_slice(&fs::read(dir.join("coordinator.json")).unwrap()).unwrap();
    let management = &config["management"];
    let address: SocketAddr = management["address"].as_str().unwrap().parse().unwrap();
    let server_name = management["tls"]["serverName"].as_str().unwrap().to_owned();
    let ca = dir.join(management["tls"]["ca"].as_str().unwrap());
    let client = tls_client_config(&ca, None);
    let connection =
        ClientConnection::new(Arc::new(client), ServerName::try_from(server_name).unwrap())
            .unwrap();
    let socket = TcpStream::connect_timeout(&address, DEADLINE).unwrap();
    socket.set_read_timeout(Some(DEADLINE)).unwrap();
    socket.set_write_timeout(Some(DEADLINE)).unwrap();
    let mut stream = StreamOwned::new(connection, socket);
    let envelope = json!({
        "apiVersion": "v1",
        "requestId": request_id,
        "token": token,
        "kind": kind,
        "params": params,
    });
    stream
        .write_all(serde_json::to_vec(&envelope).unwrap().as_slice())
        .unwrap();
    stream.write_all(b"\n").unwrap();
    stream.flush().unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let text = String::from_utf8_lossy(&response).into_owned();
    let value: Value = serde_json::from_str(text.trim())
        .unwrap_or_else(|error| panic!("management response is not JSON ({error}): {text:?}"));
    (value, text)
}

fn start_studio(fixture: &Fixture) -> (Captured, String) {
    let dir = fixture.dir();
    let port = free_port(fixture.ip);
    let args = vec![
        "--config".to_owned(),
        dir.join("coordinator.json").to_string_lossy().into_owned(),
        "--listen".to_owned(),
        format!("{}:{port}", fixture.ip),
        "--tls-cert".to_owned(),
        dir.join("pki/nodes/studio.der")
            .to_string_lossy()
            .into_owned(),
        "--tls-key".to_owned(),
        dir.join("pki/nodes/studio.key")
            .to_string_lossy()
            .into_owned(),
        "--tls-ca".to_owned(),
        dir.join("pki/ca-bundle.pem").to_string_lossy().into_owned(),
        "--browser-identities".to_owned(),
        dir.join("browser.json").to_string_lossy().into_owned(),
    ];
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let (process, started) = Captured::spawn(STUDIO, &refs, dir);
    assert_eq!(started["event"], "studio_started", "{started}");
    let base = started["address"].as_str().unwrap().to_owned();
    assert!(base.starts_with("https://"), "{base}");
    (process, base)
}

#[allow(clippy::too_many_arguments)]
fn studio_request(
    base: &str,
    server_name: &str,
    ca: &Path,
    identity: Option<(&Path, &Path)>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&Value>,
    content_type: Option<&str>,
) -> Result<(u16, Value, String), String> {
    let address = base
        .strip_prefix("https://")
        .ok_or_else(|| "Studio base is not HTTPS".to_owned())?;
    let socket_addr: SocketAddr = address
        .parse()
        .map_err(|_| "Studio address is invalid".to_owned())?;
    let client = tls_client_config(ca, identity);
    let connection = ClientConnection::new(
        Arc::new(client),
        ServerName::try_from(server_name.to_owned()).unwrap(),
    )
    .map_err(|error| format!("client connection: {error}"))?;
    let socket = TcpStream::connect_timeout(&socket_addr, DEADLINE)
        .map_err(|error| format!("connect: {error}"))?;
    socket.set_read_timeout(Some(DEADLINE)).unwrap();
    socket.set_write_timeout(Some(DEADLINE)).unwrap();
    let mut stream = StreamOwned::new(connection, socket);
    let body_bytes = body
        .map(|value| serde_json::to_vec(value).unwrap())
        .unwrap_or_default();
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n");
    if body.is_some() {
        request.push_str(&format!(
            "Content-Type: {}\r\n",
            content_type.unwrap_or("application/json")
        ));
    }
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n", body_bytes.len()));
    stream
        .write_all(request.as_bytes())
        .map_err(|error| format!("write request: {error}"))?;
    if body.is_some() {
        stream
            .write_all(&body_bytes)
            .map_err(|error| format!("write body: {error}"))?;
    }
    stream
        .flush()
        .map_err(|error| format!("flush request: {error}"))?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .map_err(|error| format!("read response: {error}"))?;
    let text = String::from_utf8_lossy(&response).into_owned();
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response: {text:?}"))?;
    let head = String::from_utf8_lossy(&response[..split]);
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("missing HTTP status: {head:?}"))?;
    let response_body = String::from_utf8_lossy(&response[split + 4..]).into_owned();
    let value: Value = serde_json::from_str(response_body.trim())
        .map_err(|error| format!("Studio response is not JSON ({error}): {response_body:?}"))?;
    Ok((status, value, text))
}

fn has_event(
    items: &[Value],
    identity: &str,
    operation: &str,
    outcome: &str,
    detail: Option<&str>,
) -> bool {
    items.iter().any(|event| {
        event["identity"] == identity
            && event["operation"] == operation
            && event["outcome"] == outcome
            && detail.is_none_or(|detail| event["detail"] == detail)
    })
}

fn has_event_target(
    items: &[Value],
    identity: &str,
    operation: &str,
    outcome: &str,
    resource_type: &str,
    resource_id: Option<&str>,
) -> bool {
    items.iter().any(|event| {
        event["identity"] == identity
            && event["operation"] == operation
            && event["outcome"] == outcome
            && event["resourceType"] == resource_type
            && resource_id.is_none_or(|id| event["resourceId"] == id)
    })
}

fn assert_no_secret(label: &str, text: &str, secrets: &[&str]) {
    for secret in secrets {
        assert!(
            !text.contains(secret),
            "{label} contained a test secret ({} bytes)",
            secret.len()
        );
    }
}

#[test]
fn f23_tls_roles_denials_studio_and_cli_are_denied_and_audited() {
    let mut fixture = start_secure_fixture();
    let dir = fixture.dir().to_path_buf();
    let admin_token = fixture.admin_token;
    let viewer_token = fixture.viewer_token;
    let wrong_token = fixture.wrong_token;
    let request_id_canary = "f23-canary-request-id-9b7d";
    let confirmation_canary = "f23-canary-confirmation-3e5a";
    let bearer_canary = "f23-canary-authorization-header-6c2f";
    let mut cli_streams: Vec<(&'static str, String, String)> = Vec::new();
    macro_rules! cli {
        ($label:literal, $identity:expr, $args:expr, $input:expr) => {{
            let (code, value, stdout, stderr) = cli_at(&dir, $identity, $args, $input);
            cli_streams.push(($label, stdout, stderr));
            (code, value)
        }};
    }

    let (code, admin_caps) = cli!(
        "admin-capabilities",
        Some("admin"),
        &["capabilities", "--json"],
        None
    );
    assert_eq!(code, 0, "{admin_caps}");
    assert_eq!(admin_caps["result"]["caller"]["role"], "admin");
    let admin_types: Vec<&str> = admin_caps["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|resource| resource["type"].as_str())
        .collect();
    for expected in ["plugin", "draft", "sync", "job"] {
        assert!(
            admin_types.contains(&expected),
            "admin catalog misses {expected}"
        );
    }

    let (code, viewer_caps) = cli!(
        "viewer-capabilities",
        Some("viewer"),
        &["capabilities", "--json"],
        None
    );
    assert_eq!(code, 0, "{viewer_caps}");
    assert_eq!(viewer_caps["result"]["caller"]["role"], "viewer");
    let viewer_types: Vec<&str> = viewer_caps["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|resource| resource["type"].as_str())
        .collect();
    for expected in ["node", "security", "algorithm", "process"] {
        assert!(
            viewer_types.contains(&expected),
            "restricted viewer catalog misses {expected}"
        );
    }
    for forbidden in ["plugin", "draft", "sync", "job", "event", "operation"] {
        assert!(
            !viewer_types.contains(&forbidden),
            "restricted viewer catalog exposes {forbidden}"
        );
    }
    let viewer_ops = viewer_caps["result"]["operations"].as_array().unwrap();
    let operation = |id: &str| {
        viewer_ops
            .iter()
            .find(|operation| operation["id"] == id)
            .unwrap_or_else(|| panic!("catalog misses {id}"))
    };
    for allowed in ["process.health", "process.observe", "security.status"] {
        assert_eq!(
            operation(allowed)["available"],
            true,
            "viewer should be able to call {allowed}"
        );
    }
    for denied in [
        "process.shutdown",
        "syncs.diagnose",
        "jobs.validate",
        "plans.validate",
    ] {
        assert_eq!(
            operation(denied)["available"],
            false,
            "viewer should not be able to call {denied}"
        );
        assert_eq!(operation(denied)["unavailableReason"], "permission_denied");
    }

    let (code, admin_plugins) = cli!(
        "admin-resources-plugin",
        Some("admin"),
        &["resources", "list", "plugin", "--json"],
        None
    );
    assert_eq!(code, 0, "{admin_plugins}");
    let (code, viewer_plugins) = cli!(
        "viewer-resources-plugin",
        Some("viewer"),
        &["resources", "list", "plugin", "--json"],
        None
    );
    assert_eq!(code, 3, "{viewer_plugins}");
    assert_eq!(viewer_plugins["error"]["code"], "permission_denied");
    let (code, viewer_draft) = cli!(
        "viewer-resources-draft-get",
        Some("viewer"),
        &["resources", "get", "draft", "f23-draft", "--json"],
        None
    );
    assert_eq!(code, 3, "{viewer_draft}");
    assert_eq!(viewer_draft["error"]["code"], "permission_denied");
    let (code, viewer_processes) = cli!(
        "viewer-resources-process",
        Some("viewer"),
        &["resources", "list", "process", "--json"],
        None
    );
    assert_eq!(code, 0, "{viewer_processes}");

    let (code, viewer_health) = cli!(
        "viewer-process-health",
        Some("viewer"),
        &["invoke", "process.health", "--json"],
        Some(&json!({}))
    );
    assert_eq!(code, 0, "{viewer_health}");
    let (code, viewer_observe) = cli!(
        "viewer-process-observe",
        Some("viewer"),
        &["invoke", "process.observe", "--json"],
        Some(&json!({}))
    );
    assert_eq!(code, 0, "{viewer_observe}");
    assert!(
        viewer_observe["result"]["prometheus"]
            .as_str()
            .unwrap()
            .contains("flowra_sample_timestamp_seconds")
    );
    let (code, viewer_security) = cli!(
        "viewer-security-status",
        Some("viewer"),
        &["invoke", "security.status", "--json"],
        Some(&json!({}))
    );
    assert_eq!(code, 0, "{viewer_security}");
    assert_eq!(viewer_security["result"]["deploymentMode"], "production");
    assert_eq!(viewer_security["result"]["managementTls"], true);
    assert_eq!(viewer_security["result"]["vaultConfigured"], true);
    assert_eq!(viewer_security["result"]["secretBackedIdentities"], 2);

    let (code, viewer_diagnose) = cli!(
        "viewer-syncs-diagnose",
        Some("viewer"),
        &["invoke", "syncs.diagnose", "--json"],
        Some(&json!({"syncId": "f23-missing"}))
    );
    assert_eq!(code, 3, "{viewer_diagnose}");
    assert_eq!(viewer_diagnose["error"]["code"], "permission_denied");
    let (code, viewer_shutdown) = cli!(
        "viewer-process-shutdown",
        Some("viewer"),
        &["invoke", "process.shutdown", "--json"],
        Some(&json!({}))
    );
    assert_eq!(code, 3, "{viewer_shutdown}");
    assert_eq!(viewer_shutdown["error"]["code"], "permission_denied");
    let (code, viewer_events) = cli!(
        "viewer-events-list",
        Some("viewer"),
        &["events", "list", "--json"],
        None
    );
    assert_eq!(code, 3, "{viewer_events}");
    assert_eq!(viewer_events["error"]["code"], "permission_denied");

    let (code, dry_run, dry_stdout, dry_stderr) = cli_at(
        &dir,
        Some("admin"),
        &[
            "invoke",
            "process.shutdown",
            "--dry-run",
            "--request-id",
            "f23-shutdown-preview",
            "--json",
        ],
        Some(&json!({})),
    );
    assert_eq!(code, 0, "{dry_run}");
    let confirmation = dry_run["result"]["confirmation"]["token"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(confirmation.len(), 64);
    cli_streams.push(("admin-shutdown-dry-run", dry_stdout, dry_stderr));
    let (code, bad_confirmation) = cli!(
        "admin-bad-confirmation",
        Some("admin"),
        &[
            "invoke",
            "process.shutdown",
            "--request-id",
            "f23-bad-confirm",
            "--confirm",
            confirmation_canary,
            "--json",
        ],
        Some(&json!({}))
    );
    assert_eq!(code, 3, "{bad_confirmation}");
    assert_eq!(bad_confirmation["error"]["code"], "confirmation_invalid");

    let mut raw_texts = Vec::new();
    let (wrong, text) = management_call(
        &dir,
        wrong_token,
        "capabilities",
        json!({}),
        "f23-raw-wrong-token",
    );
    assert_eq!(wrong["ok"], false);
    assert_eq!(wrong["error"]["code"], "unauthorized");
    raw_texts.push(text);
    let (empty, text) = management_call(&dir, "", "capabilities", json!({}), "f23-raw-empty-token");
    assert_eq!(empty["ok"], false);
    assert_eq!(empty["error"]["code"], "unauthorized");
    raw_texts.push(text);
    let (viewer_syncs, text) = management_call(
        &dir,
        viewer_token,
        "resources.list",
        json!({"resourceType": "sync"}),
        "f23-raw-sync-list",
    );
    assert_eq!(viewer_syncs["error"]["code"], "permission_denied");
    raw_texts.push(text);
    let (viewer_draft_raw, text) = management_call(
        &dir,
        viewer_token,
        "resources.get",
        json!({"resourceType": "draft", "id": "f23-draft"}),
        "f23-raw-draft-get",
    );
    assert_eq!(viewer_draft_raw["error"]["code"], "permission_denied");
    raw_texts.push(text);
    let (viewer_events_raw, text) = management_call(
        &dir,
        viewer_token,
        "events.list",
        json!({"limit": 10}),
        "f23-raw-events-list",
    );
    assert_eq!(viewer_events_raw["error"]["code"], "permission_denied");
    raw_texts.push(text);
    let (admin_raw, text) = management_call(
        &dir,
        admin_token,
        "capabilities",
        json!({}),
        "f23-raw-admin-caps",
    );
    assert_eq!(admin_raw["ok"], true);
    assert_eq!(admin_raw["result"]["caller"]["identity"], "admin");
    raw_texts.push(text);
    let invalid_request_id = format!("f23/{request_id_canary}");
    let (invalid, text) = management_call(
        &dir,
        admin_token,
        "capabilities",
        json!({}),
        &invalid_request_id,
    );
    assert_eq!(invalid["ok"], false);
    assert_eq!(invalid["error"]["code"], "invalid_request_id");
    assert_eq!(invalid["requestId"], "invalid");
    raw_texts.push(text);

    let (mut studio, studio_base) = start_studio(&fixture);
    let ca = dir.join("pki/ca-bundle.pem");
    let admin_cert = dir.join("pki/nodes/browser-admin.der");
    let admin_key = dir.join("pki/nodes/browser-admin.key");
    let viewer_cert = dir.join("pki/nodes/browser-viewer.der");
    let viewer_key = dir.join("pki/nodes/browser-viewer.key");
    let intruder_cert = dir.join("pki/nodes/browser-intruder.der");
    let intruder_key = dir.join("pki/nodes/browser-intruder.key");
    let mut studio_texts = Vec::new();

    let anonymous = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        None,
        "GET",
        "/api/v1/nodes",
        &[],
        None,
        None,
    );
    assert!(
        anonymous.is_err(),
        "Studio accepted an anonymous browser without a client certificate"
    );
    let (status, intruder, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&intruder_cert, &intruder_key)),
        "GET",
        "/api/v1/nodes",
        &[],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 403, "{intruder}");
    assert_eq!(intruder["error"]["code"], "permission_denied");
    studio_texts.push(text);

    let (status, admin_studio, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&admin_cert, &admin_key)),
        "GET",
        "/api/v1/capabilities",
        &[],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{admin_studio}");
    assert_eq!(admin_studio["result"]["caller"]["identity"], "admin");
    assert_eq!(admin_studio["result"]["caller"]["role"], "admin");
    studio_texts.push(text);
    let (status, admin_plugins_studio, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&admin_cert, &admin_key)),
        "GET",
        "/api/v1/plugins",
        &[],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{admin_plugins_studio}");
    studio_texts.push(text);

    let (status, viewer_studio, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&viewer_cert, &viewer_key)),
        "GET",
        "/api/v1/capabilities",
        &[],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{viewer_studio}");
    assert_eq!(viewer_studio["result"]["caller"]["identity"], "viewer");
    assert_eq!(viewer_studio["result"]["caller"]["role"], "viewer");
    studio_texts.push(text);
    let authorization = format!("Bearer {bearer_canary}");
    let (status, viewer_nodes, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&viewer_cert, &viewer_key)),
        "GET",
        "/api/v1/nodes",
        &[("Authorization", authorization.as_str())],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{viewer_nodes}");
    studio_texts.push(text);
    let (status, viewer_plugins_studio, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&viewer_cert, &viewer_key)),
        "GET",
        "/api/v1/plugins",
        &[],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 403, "{viewer_plugins_studio}");
    assert_eq!(viewer_plugins_studio["error"]["code"], "permission_denied");
    studio_texts.push(text);
    let draft_body = json!({"name": "F23 viewer draft", "nodes": [], "edges": []});
    let (status, viewer_draft_studio, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&viewer_cert, &viewer_key)),
        "POST",
        "/api/v1/drafts",
        &[],
        Some(&draft_body),
        None,
    )
    .unwrap();
    assert_eq!(status, 403, "{viewer_draft_studio}");
    assert_eq!(viewer_draft_studio["error"]["code"], "permission_denied");
    studio_texts.push(text);
    let (status, cross_site, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&viewer_cert, &viewer_key)),
        "POST",
        "/api/v1/drafts",
        &[("Sec-Fetch-Site", "cross-site")],
        Some(&draft_body),
        None,
    )
    .unwrap();
    assert_eq!(status, 403, "{cross_site}");
    assert_eq!(cross_site["error"]["code"], "permission_denied");
    studio_texts.push(text);
    let (status, plain_text, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&viewer_cert, &viewer_key)),
        "POST",
        "/api/v1/drafts",
        &[],
        Some(&draft_body),
        Some("text/plain"),
    )
    .unwrap();
    assert_eq!(status, 403, "{plain_text}");
    assert_eq!(plain_text["error"]["code"], "permission_denied");
    studio_texts.push(text);
    let (status, admin_draft, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&admin_cert, &admin_key)),
        "POST",
        "/api/v1/drafts",
        &[("Sec-Fetch-Site", "same-origin")],
        Some(&json!({"name": "F23 admin draft", "nodes": [], "edges": []})),
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{admin_draft}");
    assert_eq!(admin_draft["ok"], true);
    studio_texts.push(text);

    studio.stop();
    let studio_logs = format!("{}\n{}", studio.stdout_text(), studio.stderr_text());
    assert!(
        studio_logs.matches("studio_access_denied").count() >= 3,
        "Studio did not log all browser access denials: {studio_logs}"
    );

    let (code, audit_page) = cli!(
        "admin-events-list",
        Some("admin"),
        &["events", "list", "--limit", "200", "--json"],
        None
    );
    assert_eq!(code, 0, "{audit_page}");
    let events = audit_page["result"]["items"].as_array().unwrap();
    assert!(
        has_event(
            events,
            "viewer",
            "resources.list",
            "denied",
            Some("permission_denied")
        ),
        "missing viewer resource denial audit"
    );
    assert!(
        has_event_target(events, "viewer", "resources.list", "denied", "plugin", None),
        "viewer plugin denial audit lacks its resource type"
    );
    assert!(
        has_event_target(events, "viewer", "resources.list", "denied", "sync", None),
        "viewer sync denial audit lacks its resource type"
    );
    assert!(
        has_event_target(
            events,
            "viewer",
            "resources.get",
            "denied",
            "draft",
            Some("f23-draft")
        ),
        "viewer draft get denial audit lacks resource type/id"
    );
    assert!(
        has_event(
            events,
            "viewer",
            "drafts.save",
            "denied",
            Some("permission_denied")
        ),
        "missing viewer drafts.save denial audit"
    );
    assert!(
        has_event(
            events,
            "viewer",
            "syncs.diagnose",
            "denied",
            Some("permission_denied")
        ),
        "missing viewer syncs.diagnose denial audit"
    );
    assert!(
        has_event(
            events,
            "viewer",
            "process.shutdown",
            "denied",
            Some("permission_denied")
        ),
        "missing viewer process.shutdown denial audit"
    );
    assert!(
        has_event(
            events,
            "viewer",
            "events.list",
            "denied",
            Some("permission_denied")
        ),
        "missing viewer events.list denial audit"
    );
    assert!(
        has_event(events, "viewer", "process.health", "ok", None),
        "missing allowed viewer process.health audit"
    );
    assert!(
        has_event(events, "viewer", "process.observe", "ok", None),
        "missing allowed viewer process.observe audit"
    );
    assert!(
        has_event(events, "viewer", "security.status", "ok", None),
        "missing allowed viewer security.status audit"
    );
    assert!(
        has_event(
            events,
            "anonymous",
            "capabilities",
            "denied",
            Some("unauthorized")
        ),
        "missing anonymous unauthorized audit"
    );
    assert!(
        has_event(
            events,
            "anonymous",
            "envelope",
            "error",
            Some("invalid_request_id")
        ),
        "invalid request id was not audited"
    );
    assert!(
        has_event(events, "admin", "process.shutdown", "dry_run", None),
        "missing admin dry-run audit"
    );
    assert!(
        has_event(
            events,
            "admin",
            "process.shutdown",
            "denied",
            Some("confirmation_invalid")
        ),
        "missing invalid confirmation audit"
    );
    assert!(
        has_event(events, "admin", "drafts.save", "ok", None),
        "missing admin drafts.save audit"
    );
    assert!(
        has_event(events, "admin", "capabilities", "ok", None),
        "missing admin capabilities audit"
    );
    assert!(
        events
            .iter()
            .filter(|event| event["identity"] == "viewer" && event["outcome"] == "denied")
            .all(|event| event["detail"] == "permission_denied"),
        "viewer denial audit contains an unexpected detail"
    );

    let audit_text = serde_json::to_string(&audit_page).unwrap();
    let raw_text = raw_texts.join("\n");
    let studio_text = studio_texts.join("\n");
    let mut all_cli = String::new();
    let mut cli_without_confirmation = String::new();
    for (label, stdout, stderr) in &cli_streams {
        all_cli.push_str(stdout);
        all_cli.push('\n');
        all_cli.push_str(stderr);
        all_cli.push('\n');
        if *label != "admin-shutdown-dry-run" {
            cli_without_confirmation.push_str(stdout);
            cli_without_confirmation.push('\n');
        }
        cli_without_confirmation.push_str(stderr);
        cli_without_confirmation.push('\n');
    }

    fixture.coordinator.stop();
    let coordinator_logs = format!(
        "{}\n{}",
        fixture.coordinator.stdout_text(),
        fixture.coordinator.stderr_text()
    );
    let logs_and_audit =
        format!("{audit_text}\n{raw_text}\n{studio_text}\n{studio_logs}\n{coordinator_logs}");
    assert_no_secret(
        "audit/API/Studio/coordinator logs",
        &logs_and_audit,
        &[
            admin_token,
            viewer_token,
            wrong_token,
            &confirmation,
            confirmation_canary,
            request_id_canary,
            bearer_canary,
        ],
    );
    assert_no_secret(
        "CLI output",
        &all_cli,
        &[admin_token, viewer_token, wrong_token, confirmation_canary],
    );
    assert_no_secret(
        "CLI output excluding dry-run stdout",
        &cli_without_confirmation,
        &[&confirmation],
    );
}

#[test]
fn f23_sync_secret_canaries_never_reach_audit_errors_or_logs() {
    let mut fixture = start_secure_fixture();
    let dir = fixture.dir().to_path_buf();
    let admin_token = fixture.admin_token;
    let viewer_token = fixture.viewer_token;
    let password_canary = "f23-canary-password-7d4b2e";
    let token_canary = "f23-canary-token-1c9a5f";
    let authorization_canary = "f23-canary-authorization-8e3b6d";
    let dsn_canary = "f23-canary-dsn-2a7c4e";
    let profile_canary = "f23-canary-profile-6f1d";
    let endpoint = |side: &str| {
        json!({
            "plugin": {
                "id": if side == "source" { "org.flowra.mysql.source" } else { "org.flowra.mysql.sink" },
                "version": if side == "source" { "1.3.1" } else { "1.3.0" }
            },
            "config": {
                "profile": profile_canary,
                "password": password_canary,
                "token": token_canary,
                "Authorization": format!("Bearer {authorization_canary}"),
                "dsn": format!("mysql://flowra:{dsn_canary}@db.internal:3306/orders")
            }
        })
    };
    let bad = json!({
        "syncId": "f23-secret-sync",
        "name": "F23 secret fixture",
        "workerId": "worker-a",
        "source": endpoint("source"),
        "target": endpoint("target"),
        "table": "not a valid table!"
    });
    let (code, rejected, rejected_stdout, rejected_stderr) = cli_at(
        &dir,
        Some("admin"),
        &[
            "invoke",
            "syncs.save",
            "--request-id",
            "f23-secret-bad-table",
            "--json",
        ],
        Some(&bad),
    );
    assert_eq!(code, 2, "{rejected}");
    assert_eq!(rejected["error"]["code"], "invalid_table");
    assert_no_secret(
        "rejected save output",
        &format!("{rejected_stdout}\n{rejected_stderr}"),
        &[
            password_canary,
            token_canary,
            authorization_canary,
            dsn_canary,
            profile_canary,
        ],
    );

    let mut valid = bad.clone();
    valid["table"] = json!("orders");
    let (code, saved, saved_stdout, saved_stderr) = cli_at(
        &dir,
        Some("admin"),
        &[
            "invoke",
            "syncs.save",
            "--request-id",
            "f23-secret-valid-save",
            "--json",
        ],
        Some(&valid),
    );
    assert_eq!(code, 0, "{saved}");
    assert_eq!(saved["ok"], true);
    // The success response is the caller's own submitted configuration; the
    // checks below cover the error, audit and process-log channels instead.
    assert!(saved_stdout.contains(password_canary));
    assert_no_secret(
        "valid save stderr",
        &saved_stderr,
        &[password_canary, token_canary],
    );

    let (code, tested, tested_stdout, tested_stderr) = cli_at(
        &dir,
        Some("admin"),
        &[
            "invoke",
            "syncs.test",
            "--request-id",
            "f23-secret-test",
            "--json",
        ],
        Some(&json!({"syncId": "f23-secret-sync"})),
    );
    assert_eq!(code, 4, "{tested}");
    assert_eq!(tested["error"]["code"], "dispatch_unavailable");
    let error_text = format!(
        "{rejected}\n{rejected_stdout}\n{rejected_stderr}\n{tested}\n{tested_stdout}\n{tested_stderr}"
    );
    assert_no_secret(
        "API error and CLI error streams",
        &error_text,
        &[
            password_canary,
            token_canary,
            authorization_canary,
            dsn_canary,
            profile_canary,
        ],
    );

    let (code, audit_page, _, _) = cli_at(
        &dir,
        Some("admin"),
        &["events", "list", "--limit", "200", "--json"],
        None,
    );
    assert_eq!(code, 0, "{audit_page}");
    let events = audit_page["result"]["items"].as_array().unwrap();
    assert!(
        has_event(
            events,
            "admin",
            "syncs.save",
            "error",
            Some("invalid_table")
        ),
        "missing invalid_table audit"
    );
    assert!(
        has_event(events, "admin", "syncs.save", "ok", None),
        "missing valid syncs.save audit"
    );
    assert!(
        has_event(
            events,
            "admin",
            "syncs.test",
            "error",
            Some("dispatch_unavailable")
        ),
        "missing syncs.test error audit"
    );
    let audit_text = serde_json::to_string(&audit_page).unwrap();
    let secrets = [
        admin_token,
        viewer_token,
        password_canary,
        token_canary,
        authorization_canary,
        dsn_canary,
        profile_canary,
    ];
    assert_no_secret("audit events", &audit_text, &secrets);

    fixture.coordinator.stop();
    let coordinator_logs = format!(
        "{}\n{}",
        fixture.coordinator.stdout_text(),
        fixture.coordinator.stderr_text()
    );
    assert_no_secret("coordinator stdout/stderr", &coordinator_logs, &secrets);
}
