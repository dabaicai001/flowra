use super::COORDINATOR;
use flowra_security::pki::{NodeRole, PkiStore};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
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
    designer_token: &'static str,
    operator_token: &'static str,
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
    let designer_token = "f23-designer-vault-secret-0123456789abcdef";
    let operator_token = "f23-operator-vault-secret-0123456789abcdef";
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
    for browser in [
        "browser-admin",
        "browser-viewer",
        "browser-designer",
        "browser-operator",
        "browser-intruder",
    ] {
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
        ("management-designer-token", designer_token),
        ("management-operator-token", operator_token),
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
        {"identity": "designer", "sha256": sha256_file(&dir.join("pki/nodes/browser-designer.der"))},
        {"identity": "operator", "sha256": sha256_file(&dir.join("pki/nodes/browser-operator.der"))},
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
                "viewer": {"role": "viewer", "tokenSecret": "management-viewer-token"},
                "designer": {"role": "designer", "tokenSecret": "management-designer-token"},
                "operator": {"role": "operator", "tokenSecret": "management-operator-token"}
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
        designer_token,
        operator_token,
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
    start_studio_inner(fixture, None)
}

fn start_studio_with_auth(fixture: &Fixture, auth_file: &Path) -> (Captured, String) {
    start_studio_inner(fixture, Some(auth_file))
}

fn start_studio_inner(fixture: &Fixture, auth_file: Option<&Path>) -> (Captured, String) {
    let dir = fixture.dir();
    let port = free_port(fixture.ip);
    let mut args = vec![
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
    if let Some(auth_file) = auth_file {
        args.push("--auth-file".to_owned());
        args.push(auth_file.to_string_lossy().into_owned());
    }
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

fn response_header(text: &str, name: &str) -> Option<String> {
    let head = text.split("\r\n\r\n").next().unwrap_or(text);
    head.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case(name)
            .then(|| value.trim().to_owned())
    })
}

fn session_cookie_value(text: &str) -> Option<String> {
    let raw = response_header(text, "set-cookie")?;
    if raw.contains("Max-Age=0") {
        return None;
    }
    let first = raw.split(';').next()?.trim();
    let value = first.strip_prefix("flowra_session=")?;
    (!value.is_empty()).then(|| value.to_owned())
}

fn password_hash(dir: &Path, password: &str) -> Value {
    let input = format!("{password}\n");
    let (code, stdout, stderr) =
        run_command(STUDIO, dir, &["--hash-password"], Some(input.as_bytes()));
    assert_eq!(code, 0, "--hash-password failed: {stderr}");
    assert!(
        !stdout.contains(password),
        "hash-password echoed the password"
    );
    serde_json::from_str(stdout.trim())
        .unwrap_or_else(|error| panic!("hash-password output is not JSON ({error}): {stdout:?}"))
}

#[allow(clippy::too_many_arguments)]
fn studio_session_request(
    base: &str,
    server_name: &str,
    ca: &Path,
    cert: &Path,
    key: &Path,
    session: Option<&str>,
    method: &str,
    path: &str,
    body: Option<&Value>,
    extra: &[(&str, &str)],
) -> Result<(u16, Value, String), String> {
    let cookie = session.map(|token| format!("flowra_session={token}"));
    let mut headers: Vec<(&str, &str)> = vec![("Sec-Fetch-Site", "same-origin")];
    if let Some(cookie) = &cookie {
        headers.push(("Cookie", cookie.as_str()));
    }
    if body.is_some() {
        headers.push(("Origin", base));
    }
    headers.extend_from_slice(extra);
    studio_request(
        base,
        server_name,
        ca,
        Some((cert, key)),
        method,
        path,
        &headers,
        body,
        None,
    )
}

fn login_via_studio(
    base: &str,
    server_name: &str,
    ca: &Path,
    cert: &Path,
    key: &Path,
    username: &str,
    password: &str,
) -> Result<(u16, Value, String), String> {
    studio_session_request(
        base,
        server_name,
        ca,
        cert,
        key,
        None,
        "POST",
        "/api/v1/auth/login",
        Some(&json!({"username": username, "password": password})),
        &[],
    )
}

fn string_values(value: &Value) -> BTreeSet<String> {
    value
        .as_array()
        .unwrap_or_else(|| panic!("expected an array, got {value}"))
        .iter()
        .map(|item| item.as_str().unwrap().to_owned())
        .collect()
}

fn string_field_set(value: &Value, field: &str) -> BTreeSet<String> {
    value
        .as_array()
        .unwrap_or_else(|| panic!("expected an array, got {value}"))
        .iter()
        .map(|item| item[field].as_str().unwrap().to_owned())
        .collect()
}

fn requested_set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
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
    for forbidden in [
        "plugin",
        "draft",
        "sync",
        "job",
        "event",
        "operation",
        "connection",
    ] {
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
        "plans.diagnose",
        "connections.save",
        "connections.test",
        "connections.rotate",
        "connections.delete",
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
    assert_eq!(viewer_security["result"]["secretBackedIdentities"], 4);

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

#[test]
fn f23_designer_and_operator_role_matrix_tls_and_studio_sessions() {
    let mut fixture = start_secure_fixture();
    let dir = fixture.dir().to_path_buf();
    let admin_token = fixture.admin_token;
    let designer_token = fixture.designer_token;
    let operator_token = fixture.operator_token;

    // Matrix source of truth: CallerRole::permits_write / Caller::readable /
    // unavailable_reason in management/{settings,server}.rs. Keep this list in
    // catalog order so a missing or new operation fails the count assertion.
    let all_operations: [&str; 56] = [
        "process.observe",
        "process.health",
        "jobs.queue",
        "jobs.validate",
        "runs.status",
        "jobs.submit",
        "jobs.cancel",
        "jobs.preview",
        "drafts.delete",
        "drafts.save",
        "plugins.catalog",
        "plugins.install",
        "plugins.enable",
        "plugins.disable",
        "plugins.import.begin",
        "plugins.import.chunk",
        "plugins.import.status",
        "plugins.import.preview",
        "plugins.import.commit",
        "plugins.import.abort",
        "plugins.uninstall",
        "plugins.switch",
        "process.reload",
        "process.shutdown",
        "plans.validate",
        "plans.diagnose",
        "plans.publish",
        "plans.shards",
        "checkpoints.open",
        "checkpoints.start",
        "checkpoints.snapshot",
        "checkpoints.prepare",
        "checkpoints.resolve",
        "checkpoints.recover",
        "checkpoints.migrate",
        "checkpoints.ackOutput",
        "syncs.save",
        "syncs.test",
        "syncs.start",
        "syncs.pause",
        "syncs.resume",
        "syncs.stop",
        "syncs.delete",
        "syncs.takeover",
        "syncs.calibrate",
        "syncs.diagnose",
        "security.status",
        "connections.save",
        "connections.test",
        "connections.rotate",
        "connections.delete",
        "workbench.overview",
        "alerts.list",
        "events.search",
        "nodes.drain",
        "nodes.resume",
    ];
    let designer_readable = [
        "node",
        "algorithm",
        "plugin",
        "draft",
        "operator",
        "plan",
        "job",
        "connection",
    ];
    let designer_available = [
        "alerts.list",
        "drafts.delete",
        "drafts.save",
        "jobs.validate",
        "plans.diagnose",
        "plans.shards",
        "plans.validate",
        "plugins.catalog",
        "workbench.overview",
    ];
    let designer_dispatch = ["jobs.preview", "jobs.queue", "runs.status"];
    let designer_access = [
        "alerts.list",
        "drafts.delete",
        "drafts.save",
        "jobs.preview",
        "jobs.queue",
        "jobs.validate",
        "plans.diagnose",
        "plans.shards",
        "plans.validate",
        "plugins.catalog",
        "runs.status",
        "workbench.overview",
    ];
    let operator_readable = [
        "node",
        "algorithm",
        "plugin",
        "sync",
        "job",
        "process",
        "connection",
    ];
    let operator_available = [
        "alerts.list",
        "jobs.validate",
        "process.health",
        "process.observe",
        "plugins.catalog",
        "syncs.diagnose",
        "syncs.save",
        "connections.save",
        "workbench.overview",
    ];
    let operator_dispatch = [
        "nodes.drain",
        "nodes.resume",
        "jobs.cancel",
        "jobs.queue",
        "runs.status",
        "syncs.pause",
        "syncs.resume",
        "syncs.start",
        "syncs.stop",
        "syncs.test",
        "connections.test",
    ];
    let operator_access = [
        "alerts.list",
        "jobs.cancel",
        "jobs.queue",
        "jobs.validate",
        "process.health",
        "process.observe",
        "plugins.catalog",
        "runs.status",
        "syncs.diagnose",
        "syncs.pause",
        "syncs.resume",
        "syncs.save",
        "syncs.start",
        "syncs.stop",
        "syncs.test",
        "connections.save",
        "connections.test",
        "nodes.drain",
        "nodes.resume",
        "workbench.overview",
    ];

    let cli = |identity: &str, args: &[&str], input: Option<&Value>| -> (i32, Value) {
        let (code, value, _stdout, _stderr) = cli_at(&dir, Some(identity), args, input);
        (code, value)
    };
    let denied = |label: &str, value: &Value| {
        assert_eq!(value["ok"], false, "{label}: {value}");
        assert_eq!(
            value["error"]["code"], "permission_denied",
            "{label}: {value}"
        );
    };
    let dispatch_unavailable = |label: &str, value: &Value| {
        assert_eq!(value["ok"], false, "{label}: {value}");
        assert_eq!(
            value["error"]["code"], "dispatch_unavailable",
            "{label}: {value}"
        );
    };
    let not_denied = |label: &str, value: &Value| {
        assert_eq!(value["ok"], false, "{label}: {value}");
        assert_ne!(
            value["error"]["code"], "permission_denied",
            "{label}: {value}"
        );
    };
    let verify_caps = |label: &str,
                       caps: &Value,
                       role: &str,
                       readable: &[&str],
                       available: &[&str],
                       dispatch: &[&str]| {
        assert_eq!(caps["ok"], true, "{label}: {caps}");
        assert_eq!(
            caps["result"]["caller"],
            json!({"identity": role, "role": role}),
            "{label}: {caps}"
        );
        assert_eq!(
            string_field_set(&caps["result"]["resources"], "type"),
            requested_set(readable),
            "{label} readable resources"
        );
        assert_eq!(
            caps["result"]["limits"]["maxWorkerPlugins"], 256,
            "{label} plugin catalogue limit"
        );
        let operations = caps["result"]["operations"].as_array().unwrap();
        assert_eq!(
            operations.len(),
            all_operations.len(),
            "{label} operation count"
        );
        let mut actual_available = BTreeSet::new();
        let mut actual_dispatch = BTreeSet::new();
        for id in all_operations {
            let entry = operations
                .iter()
                .find(|entry| entry["id"] == id)
                .unwrap_or_else(|| panic!("{label}: catalog misses {id}"));
            let reason = entry["unavailableReason"].as_str();
            assert_eq!(
                entry["available"],
                reason.is_none(),
                "{label} {id}: {entry}"
            );
            match reason {
                None => {
                    actual_available.insert(id.to_owned());
                }
                Some("dispatch_unavailable") => {
                    actual_dispatch.insert(id.to_owned());
                }
                Some("permission_denied") => {}
                other => panic!("{label} {id}: unexpected unavailableReason {other:?}"),
            }
        }
        assert_eq!(
            actual_available,
            requested_set(available),
            "{label} available operations"
        );
        assert_eq!(
            actual_dispatch,
            requested_set(dispatch),
            "{label} dispatch-gated operations"
        );
    };

    // ------------------------------------------------------------------
    // designer: TLS management API with vault-backed bearer token / CLI
    // ------------------------------------------------------------------
    let (designer_caps, _) = management_call(
        &dir,
        designer_token,
        "capabilities",
        json!({}),
        "f23-roles-designer-caps",
    );
    verify_caps(
        "designer",
        &designer_caps,
        "designer",
        &designer_readable,
        &designer_available,
        &designer_dispatch,
    );

    for resource in [
        "node",
        "algorithm",
        "plugin",
        "draft",
        "operator",
        "plan",
        "job",
        "connection",
    ] {
        let (value, _) = management_call(
            &dir,
            designer_token,
            "resources.list",
            json!({"resourceType": resource}),
            &format!("f23-roles-designer-list-{resource}"),
        );
        assert_eq!(
            value["ok"], true,
            "designer cannot list {resource}: {value}"
        );
    }
    for resource in ["sync", "process", "security", "event", "operation"] {
        let (value, _) = management_call(
            &dir,
            designer_token,
            "resources.list",
            json!({"resourceType": resource}),
            &format!("f23-roles-designer-denied-{resource}"),
        );
        denied(&format!("designer resources.list {resource}"), &value);
    }
    let (designer_events, _) = management_call(
        &dir,
        designer_token,
        "events.list",
        json!({"limit": 10}),
        "f23-roles-designer-events-denied",
    );
    denied("designer events.list", &designer_events);
    let (designer_ops_status, _) = management_call(
        &dir,
        designer_token,
        "operations.status",
        json!({"limit": 10}),
        "f23-roles-designer-operations-denied",
    );
    denied("designer operations.status", &designer_ops_status);

    let designer_draft = json!({
        "id": "f23-roles-designer-draft",
        "name": "Designer role draft",
        "nodes": [],
        "edges": []
    });
    let (code, designer_saved) = cli(
        "designer",
        &[
            "invoke",
            "drafts.save",
            "--request-id",
            "f23-roles-designer-save",
            "--json",
        ],
        Some(&designer_draft),
    );
    assert_eq!(code, 0, "designer drafts.save failed: {designer_saved}");
    assert_eq!(designer_saved["ok"], true, "{designer_saved}");
    assert_eq!(
        designer_saved["result"]["id"], "f23-roles-designer-draft",
        "{designer_saved}"
    );
    assert_eq!(designer_saved["result"]["revision"], 1);
    let (designer_draft_get, _) = management_call(
        &dir,
        designer_token,
        "resources.get",
        json!({"resourceType": "draft", "id": "f23-roles-designer-draft"}),
        "f23-roles-designer-get-draft",
    );
    assert_eq!(designer_draft_get["ok"], true, "{designer_draft_get}");
    assert_eq!(
        designer_draft_get["result"]["resource"]["revision"], 1,
        "{designer_draft_get}"
    );
    let (code, designer_deleted) = cli(
        "designer",
        &[
            "invoke",
            "drafts.delete",
            "--request-id",
            "f23-roles-designer-delete",
            "--json",
        ],
        Some(&json!({"id": "f23-roles-designer-draft", "expectedRevision": 1})),
    );
    assert_eq!(code, 0, "designer drafts.delete failed: {designer_deleted}");
    assert_eq!(designer_deleted["ok"], true, "{designer_deleted}");
    assert_eq!(designer_deleted["result"]["deleted"], true);
    let (designer_after_delete, _) = management_call(
        &dir,
        designer_token,
        "resources.get",
        json!({"resourceType": "draft", "id": "f23-roles-designer-draft"}),
        "f23-roles-designer-get-deleted",
    );
    assert_eq!(
        designer_after_delete["ok"], false,
        "{designer_after_delete}"
    );
    assert_eq!(
        designer_after_delete["error"]["code"], "resource_not_found",
        "{designer_after_delete}"
    );

    // Allowed operations that are only gated by missing dispatch / invalid input.
    let preview = json!({
        "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
        "config": {"column": "name"},
        "input": {"records": []}
    });
    let (code, value) = cli(
        "designer",
        &[
            "invoke",
            "jobs.preview",
            "--request-id",
            "f23-roles-designer-preview",
            "--json",
        ],
        Some(&preview),
    );
    assert_ne!(code, 0);
    dispatch_unavailable("designer jobs.preview", &value);
    for (operation, input, label) in [
        ("jobs.validate", json!({}), "jobs.validate"),
        ("plans.validate", json!({}), "plans.validate"),
        ("plans.shards", json!({}), "plans.shards"),
        ("jobs.queue", json!({}), "jobs.queue"),
        (
            "runs.status",
            json!({"runId": "f23-roles-missing-run"}),
            "runs.status",
        ),
    ] {
        let (code, value) = cli(
            "designer",
            &[
                "invoke",
                operation,
                "--request-id",
                &format!("f23-roles-designer-{}", operation.replace('.', "-")),
                "--json",
            ],
            Some(&input),
        );
        assert_ne!(code, 0, "designer {label}: {value}");
        if matches!(operation, "jobs.queue" | "runs.status") {
            dispatch_unavailable(&format!("designer {label}"), &value);
        } else {
            not_denied(&format!("designer {label}"), &value);
        }
    }

    // designer must not perform operator or admin-only writes, nor read operator data.
    let valid_sync = json!({
        "syncId": "f23-roles-designer-denied-sync",
        "name": "Designer denied sync",
        "workerId": "worker-a",
        "source": {
            "plugin": {"id": "org.flowra.mysql.source", "version": "1.3.1"},
            "config": {"profile": "source-profile"}
        },
        "target": {
            "plugin": {"id": "org.flowra.mysql.sink", "version": "1.3.0"},
            "config": {"profile": "target-profile"}
        },
        "table": "orders"
    });
    for (operation, input) in [
        ("syncs.save", valid_sync.clone()),
        (
            "syncs.test",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.start",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.pause",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.resume",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.stop",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.delete",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.takeover",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.calibrate",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        (
            "syncs.diagnose",
            json!({"syncId": "f23-roles-designer-denied-sync"}),
        ),
        ("jobs.submit", json!({})),
        ("jobs.cancel", json!({"runId": "f23-roles-missing-run"})),
        ("plugins.install", json!({"path": "/nonexistent/package"})),
        ("plugins.enable", json!({"id": "x", "version": "1.0.0"})),
        ("plugins.disable", json!({"id": "x", "version": "1.0.0"})),
        ("process.reload", json!({})),
        ("process.shutdown", json!({})),
        ("process.observe", json!({})),
        ("process.health", json!({})),
        ("security.status", json!({})),
        ("plans.publish", json!({})),
        (
            "connections.save",
            json!({"name": "x", "side": "source", "plugin": {"id": "x", "version": "0.1.0"}}),
        ),
        ("connections.test", json!({"id": "f23-missing"})),
        (
            "connections.rotate",
            json!({"id": "f23-missing", "expectedRevision": 1, "secret": "x"}),
        ),
        (
            "connections.delete",
            json!({"id": "f23-missing", "expectedRevision": 1}),
        ),
    ] {
        let (code, value) = cli(
            "designer",
            &[
                "invoke",
                operation,
                "--request-id",
                &format!("f23-roles-designer-denied-{}", operation.replace('.', "-")),
                "--json",
            ],
            Some(&input),
        );
        assert_ne!(code, 0, "designer {operation}: {value}");
        denied(&format!("designer {operation}"), &value);
    }
    let (admin_syncs, _) = management_call(
        &dir,
        admin_token,
        "resources.list",
        json!({"resourceType": "sync"}),
        "f23-roles-admin-syncs-after-designer",
    );
    assert_eq!(
        admin_syncs["result"]["items"].as_array().unwrap().len(),
        0,
        "designer's denied syncs.save changed state: {admin_syncs}"
    );
    let (admin_plugins, _) = management_call(
        &dir,
        admin_token,
        "resources.list",
        json!({"resourceType": "plugin"}),
        "f23-roles-admin-plugins-after-designer",
    );
    assert_eq!(
        admin_plugins["result"]["items"].as_array().unwrap().len(),
        0,
        "designer's denied plugin operation changed state: {admin_plugins}"
    );
    let (admin_plans, _) = management_call(
        &dir,
        admin_token,
        "resources.list",
        json!({"resourceType": "plan"}),
        "f23-roles-admin-plans-after-designer",
    );
    assert_eq!(
        admin_plans["result"]["items"].as_array().unwrap().len(),
        0,
        "designer's denied plans.publish changed state: {admin_plans}"
    );

    // admin creates a draft used to prove operator cannot delete it.
    let (code, admin_saved_draft) = cli(
        "admin",
        &[
            "invoke",
            "drafts.save",
            "--request-id",
            "f23-roles-admin-save",
            "--json",
        ],
        Some(&json!({
            "id": "f23-roles-admin-draft",
            "name": "Admin role draft",
            "nodes": [],
            "edges": []
        })),
    );
    assert_eq!(code, 0, "admin drafts.save failed: {admin_saved_draft}");
    assert_eq!(admin_saved_draft["result"]["revision"], 1);

    // ------------------------------------------------------------------
    // operator: TLS management API with vault-backed bearer token / CLI
    // ------------------------------------------------------------------
    let (operator_caps, _) = management_call(
        &dir,
        operator_token,
        "capabilities",
        json!({}),
        "f23-roles-operator-caps",
    );
    verify_caps(
        "operator",
        &operator_caps,
        "operator",
        &operator_readable,
        &operator_available,
        &operator_dispatch,
    );

    for resource in [
        "node",
        "algorithm",
        "plugin",
        "sync",
        "job",
        "process",
        "connection",
    ] {
        let (value, _) = management_call(
            &dir,
            operator_token,
            "resources.list",
            json!({"resourceType": resource}),
            &format!("f23-roles-operator-list-{resource}"),
        );
        assert_eq!(
            value["ok"], true,
            "operator cannot list {resource}: {value}"
        );
    }
    for resource in [
        "draft",
        "plan",
        "operator",
        "security",
        "event",
        "operation",
    ] {
        let (value, _) = management_call(
            &dir,
            operator_token,
            "resources.list",
            json!({"resourceType": resource}),
            &format!("f23-roles-operator-denied-{resource}"),
        );
        denied(&format!("operator resources.list {resource}"), &value);
    }
    let (operator_draft_get, _) = management_call(
        &dir,
        operator_token,
        "resources.get",
        json!({"resourceType": "draft", "id": "f23-roles-admin-draft"}),
        "f23-roles-operator-get-draft-denied",
    );
    denied("operator resources.get draft", &operator_draft_get);
    let (operator_events, _) = management_call(
        &dir,
        operator_token,
        "events.list",
        json!({"limit": 10}),
        "f23-roles-operator-events-denied",
    );
    denied("operator events.list", &operator_events);
    let (operator_status, _) = management_call(
        &dir,
        operator_token,
        "operations.status",
        json!({"limit": 10}),
        "f23-roles-operator-operations-denied",
    );
    denied("operator operations.status", &operator_status);

    let operator_sync = json!({
        "syncId": "f23-roles-operator-sync",
        "name": "Operator role sync",
        "workerId": "worker-a",
        "source": {
            "plugin": {"id": "org.flowra.mysql.source", "version": "1.3.1"},
            "config": {"profile": "source-profile"}
        },
        "target": {
            "plugin": {"id": "org.flowra.mysql.sink", "version": "1.3.0"},
            "config": {"profile": "target-profile"}
        },
        "table": "orders"
    });
    let (code, operator_saved) = cli(
        "operator",
        &[
            "invoke",
            "syncs.save",
            "--request-id",
            "f23-roles-operator-save",
            "--json",
        ],
        Some(&operator_sync),
    );
    assert_eq!(code, 0, "operator syncs.save failed: {operator_saved}");
    assert_eq!(operator_saved["ok"], true, "{operator_saved}");
    let (operator_sync_get, _) = management_call(
        &dir,
        operator_token,
        "resources.get",
        json!({"resourceType": "sync", "id": "f23-roles-operator-sync"}),
        "f23-roles-operator-get-sync",
    );
    assert_eq!(operator_sync_get["ok"], true, "{operator_sync_get}");
    let (code, operator_diagnosed) = cli(
        "operator",
        &[
            "invoke",
            "syncs.diagnose",
            "--request-id",
            "f23-roles-operator-diagnose",
            "--json",
        ],
        Some(&json!({"syncId": "f23-roles-operator-sync"})),
    );
    assert_eq!(
        code, 0,
        "operator syncs.diagnose failed: {operator_diagnosed}"
    );
    assert_eq!(operator_diagnosed["ok"], true, "{operator_diagnosed}");
    for operation in ["process.health", "process.observe"] {
        let (code, value) = cli(
            "operator",
            &[
                "invoke",
                operation,
                "--request-id",
                &format!("f23-roles-operator-{}", operation.replace('.', "-")),
                "--json",
            ],
            Some(&json!({})),
        );
        assert_eq!(code, 0, "operator {operation} failed: {value}");
        assert_eq!(value["ok"], true, "{value}");
    }
    let (code, operator_validate) = cli(
        "operator",
        &[
            "invoke",
            "jobs.validate",
            "--request-id",
            "f23-roles-operator-validate",
            "--json",
        ],
        Some(&json!({})),
    );
    assert_ne!(code, 0);
    not_denied("operator jobs.validate", &operator_validate);
    for (operation, input) in [
        ("jobs.queue", json!({})),
        ("runs.status", json!({"runId": "f23-roles-missing-run"})),
        ("syncs.test", json!({"syncId": "f23-roles-operator-sync"})),
        ("syncs.start", json!({"syncId": "f23-roles-operator-sync"})),
        ("syncs.pause", json!({"syncId": "f23-roles-operator-sync"})),
        ("syncs.resume", json!({"syncId": "f23-roles-operator-sync"})),
        ("syncs.stop", json!({"syncId": "f23-roles-operator-sync"})),
        ("jobs.cancel", json!({"runId": "f23-roles-missing-run"})),
        ("connections.test", json!({"id": "f23-missing"})),
    ] {
        let (code, value) = cli(
            "operator",
            &[
                "invoke",
                operation,
                "--request-id",
                &format!("f23-roles-operator-{}", operation.replace('.', "-")),
                "--json",
            ],
            Some(&input),
        );
        assert_ne!(code, 0, "operator {operation}: {value}");
        dispatch_unavailable(&format!("operator {operation}"), &value);
    }
    for (operation, input) in [
        (
            "drafts.save",
            json!({"id": "f23-roles-operator-denied-draft", "name": "Operator denied draft", "nodes": [], "edges": []}),
        ),
        (
            "drafts.delete",
            json!({"id": "f23-roles-admin-draft", "expectedRevision": 1}),
        ),
        ("plans.validate", json!({})),
        ("plans.publish", json!({})),
        ("jobs.preview", json!({})),
        ("jobs.submit", json!({})),
        ("syncs.delete", json!({"syncId": "f23-roles-operator-sync"})),
        (
            "syncs.takeover",
            json!({"syncId": "f23-roles-operator-sync"}),
        ),
        (
            "syncs.calibrate",
            json!({"syncId": "f23-roles-operator-sync"}),
        ),
        ("plugins.install", json!({"path": "/nonexistent/package"})),
        ("plugins.enable", json!({"id": "x", "version": "1.0.0"})),
        ("plugins.disable", json!({"id": "x", "version": "1.0.0"})),
        ("process.reload", json!({})),
        ("process.shutdown", json!({})),
        ("security.status", json!({})),
        (
            "connections.rotate",
            json!({"id": "f23-missing", "expectedRevision": 1, "secret": "x"}),
        ),
        (
            "connections.delete",
            json!({"id": "f23-missing", "expectedRevision": 1}),
        ),
    ] {
        let (code, value) = cli(
            "operator",
            &[
                "invoke",
                operation,
                "--request-id",
                &format!("f23-roles-operator-denied-{}", operation.replace('.', "-")),
                "--json",
            ],
            Some(&input),
        );
        assert_ne!(code, 0, "operator {operation}: {value}");
        denied(&format!("operator {operation}"), &value);
    }
    // Denied operator writes left state untouched; the allowed sync remains.
    let (admin_draft_after, _) = management_call(
        &dir,
        admin_token,
        "resources.get",
        json!({"resourceType": "draft", "id": "f23-roles-admin-draft"}),
        "f23-roles-admin-draft-after-operator",
    );
    assert_eq!(admin_draft_after["ok"], true, "{admin_draft_after}");
    assert_eq!(admin_draft_after["result"]["resource"]["revision"], 1);
    let (admin_operator_draft, _) = management_call(
        &dir,
        admin_token,
        "resources.get",
        json!({"resourceType": "draft", "id": "f23-roles-operator-denied-draft"}),
        "f23-roles-admin-operator-draft-check",
    );
    assert_eq!(admin_operator_draft["ok"], false, "{admin_operator_draft}");
    assert_eq!(
        admin_operator_draft["error"]["code"], "resource_not_found",
        "{admin_operator_draft}"
    );
    let (admin_syncs_after, _) = management_call(
        &dir,
        admin_token,
        "resources.list",
        json!({"resourceType": "sync"}),
        "f23-roles-admin-syncs-after-operator",
    );
    let sync_items = admin_syncs_after["result"]["items"].as_array().unwrap();
    assert_eq!(sync_items.len(), 1, "{admin_syncs_after}");
    assert_eq!(sync_items[0]["id"], "f23-roles-operator-sync");
    let (admin_plans_after, _) = management_call(
        &dir,
        admin_token,
        "resources.list",
        json!({"resourceType": "plan"}),
        "f23-roles-admin-plans-after-operator",
    );
    assert_eq!(
        admin_plans_after["result"]["items"]
            .as_array()
            .unwrap()
            .len(),
        0,
        "operator's denied plans.publish changed state: {admin_plans_after}"
    );
    let (admin_jobs_after, _) = management_call(
        &dir,
        admin_token,
        "resources.list",
        json!({"resourceType": "job"}),
        "f23-roles-admin-jobs-after-operator",
    );
    assert_eq!(
        admin_jobs_after["result"]["items"]
            .as_array()
            .unwrap()
            .len(),
        0,
        "operator's denied jobs.preview/jobs.submit changed state: {admin_jobs_after}"
    );

    // ------------------------------------------------------------------
    // Studio production HTTPS + browser mTLS + password session
    // ------------------------------------------------------------------
    let designer_password = "f23-designer-login-secret-2026";
    let operator_password = "f23-operator-login-secret-2026";
    let accounts = json!({
        "accounts": {
            "designer": {"password": password_hash(&dir, designer_password)},
            "operator": {"password": password_hash(&dir, operator_password)}
        }
    });
    let accounts_path = dir.join("accounts.json");
    fs::write(&accounts_path, accounts.to_string()).unwrap();
    let ca = dir.join("pki/ca-bundle.pem");
    let designer_cert = dir.join("pki/nodes/browser-designer.der");
    let designer_key = dir.join("pki/nodes/browser-designer.key");
    let operator_cert = dir.join("pki/nodes/browser-operator.der");
    let operator_key = dir.join("pki/nodes/browser-operator.key");
    let (mut studio, studio_base) = start_studio_with_auth(&fixture, &accounts_path);
    let mut studio_texts: Vec<String> = Vec::new();
    let mut authenticated_texts: Vec<String> = Vec::new();

    // Without a login session the Studio API is gated even with a bound cert.
    let (status, body, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        None,
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 401, "{body}");
    assert_eq!(body["error"]["code"], "login_required", "{body}");
    studio_texts.push(text);
    let (status, options, text) = studio_request(
        &studio_base,
        "studio.internal",
        &ca,
        Some((&designer_cert, &designer_key)),
        "GET",
        "/api/v1/auth/options",
        &[],
        None,
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{options}");
    assert_eq!(options, json!({"ok": true, "sso": false, "password": true}));
    studio_texts.push(text);

    // designer: one wrong password, then a real login and session.
    let (status, body, text) = login_via_studio(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        "designer",
        "wrong-designer-password",
    )
    .unwrap();
    assert_eq!(status, 401, "{body}");
    assert!(session_cookie_value(&text).is_none());
    studio_texts.push(text);
    let (status, body, login_text) = login_via_studio(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        "designer",
        designer_password,
    )
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, json!({"ok": true}));
    let designer_session =
        session_cookie_value(&login_text).expect("designer login set no session");
    let login_cookie = response_header(&login_text, "set-cookie").unwrap();
    for attribute in [
        "HttpOnly",
        "Path=/",
        "SameSite=Strict",
        "Max-Age=28800",
        "Secure",
    ] {
        assert!(
            login_cookie.contains(attribute),
            "designer login cookie misses {attribute}: {login_cookie}"
        );
    }
    assert_eq!(designer_session.len(), 64, "session token length");

    let (status, designer_boot, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{designer_boot}");
    assert_eq!(designer_boot["ok"], true);
    assert_eq!(
        designer_boot["result"]["caller"],
        json!({"identity": "designer", "role": "designer"}),
        "{designer_boot}"
    );
    assert_eq!(designer_boot["result"]["loginEnabled"], true);
    assert_eq!(designer_boot["result"]["target"]["identity"], "designer");
    assert_eq!(designer_boot["result"]["limits"]["maxWorkerPlugins"], 256);
    assert_eq!(
        string_values(&designer_boot["result"]["access"]),
        requested_set(&designer_access),
        "designer session access differs from the role matrix: {designer_boot}"
    );
    assert_eq!(
        string_values(&designer_boot["result"]["readable"]),
        requested_set(&designer_readable),
        "designer session readable resources differ from the role matrix"
    );
    authenticated_texts.push(text);

    let (status, designer_drafts, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "GET",
        "/api/v1/drafts",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{designer_drafts}");
    authenticated_texts.push(text);
    let (status, session_draft, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "POST",
        "/api/v1/drafts",
        Some(&json!({"name": "Designer session draft", "nodes": [], "edges": []})),
        &[],
    )
    .unwrap();
    assert_eq!(
        status, 200,
        "designer session could not create a draft: {session_draft}"
    );
    assert_eq!(session_draft["ok"], true);
    let session_draft_id = session_draft["result"]["id"].as_str().unwrap().to_owned();
    assert!(session_draft_id.starts_with("draft-"), "{session_draft}");
    assert_eq!(session_draft["result"]["revision"], 1);
    authenticated_texts.push(text);
    let (status, session_draft_get, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "GET",
        &format!("/api/v1/drafts/{session_draft_id}"),
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{session_draft_get}");
    authenticated_texts.push(text);
    let (status, session_draft_deleted, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "POST",
        &format!("/api/v1/drafts/{session_draft_id}/delete"),
        Some(&json!({"expectedRevision": 1, "requestId": "f23-roles-designer-session-delete"})),
        &[],
    )
    .unwrap();
    assert_eq!(
        status, 200,
        "designer session could not delete a draft: {session_draft_deleted}"
    );
    assert_eq!(session_draft_deleted["result"]["deleted"], true);
    authenticated_texts.push(text);
    let (status, session_draft_gone, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "GET",
        &format!("/api/v1/drafts/{session_draft_id}"),
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 404, "{session_draft_gone}");
    assert_eq!(session_draft_gone["error"]["code"], "resource_not_found");

    let (status, body, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "POST",
        "/api/v1/jobs/preview",
        Some(&preview),
        &[],
    )
    .unwrap();
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["error"]["code"], "dispatch_unavailable", "{body}");
    authenticated_texts.push(text);
    for (method, path, body, expected_status, label) in [
        ("GET", "/api/v1/nodes", None, 200, "designer nodes"),
        ("GET", "/api/v1/plugins", None, 200, "designer plugins"),
    ] {
        let (status, value, text) = studio_session_request(
            &studio_base,
            "studio.internal",
            &ca,
            &designer_cert,
            &designer_key,
            Some(&designer_session),
            method,
            path,
            body,
            &[],
        )
        .unwrap();
        assert_eq!(status, expected_status, "{label}: {value}");
        assert_eq!(value["ok"], true, "{label}: {value}");
        authenticated_texts.push(text);
    }
    let (status, queue, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "GET",
        "/api/v1/scheduling/queue",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 503, "{queue}");
    assert_eq!(queue["error"]["code"], "dispatch_unavailable", "{queue}");
    authenticated_texts.push(text);
    let (status, plans_validate, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "POST",
        "/api/v1/plans/validate",
        Some(&json!({})),
        &[],
    )
    .unwrap();
    assert_ne!(
        status, 403,
        "designer plans.validate was denied: {plans_validate}"
    );
    assert_ne!(plans_validate["error"]["code"], "permission_denied");
    authenticated_texts.push(text);
    for (method, path, body, label) in [
        ("GET", "/api/v1/syncs", None, "designer GET syncs"),
        (
            "POST",
            "/api/v1/syncs",
            Some(valid_sync.clone()),
            "designer POST syncs",
        ),
        (
            "POST",
            "/api/v1/plans/publish",
            Some(json!({})),
            "designer plans.publish",
        ),
        (
            "POST",
            "/api/v1/jobs/submit",
            Some(json!({})),
            "designer jobs.submit",
        ),
        (
            "POST",
            "/api/v1/runs/f23-roles-missing-run/cancel",
            Some(json!({})),
            "designer jobs.cancel",
        ),
        (
            "POST",
            "/api/v1/syncs/f23-roles-operator-sync/start",
            Some(json!({})),
            "designer syncs.start",
        ),
    ] {
        let (status, value, text) = studio_session_request(
            &studio_base,
            "studio.internal",
            &ca,
            &designer_cert,
            &designer_key,
            Some(&designer_session),
            method,
            path,
            body.as_ref(),
            &[],
        )
        .unwrap();
        assert_eq!(status, 403, "{label}: {value}");
        assert_eq!(
            value["error"]["code"], "permission_denied",
            "{label}: {value}"
        );
        authenticated_texts.push(text);
    }
    // Session is bound to the browser certificate and cannot be replayed with
    // another bound identity or a tampered token.
    let (status, body, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&designer_session),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(
        status, 401,
        "designer session worked with operator cert: {body}"
    );
    assert_eq!(body["error"]["code"], "login_required");
    let flipped = if designer_session.ends_with('0') {
        '1'
    } else {
        '0'
    };
    let tampered = format!("{}{flipped}", &designer_session[..63]);
    let (status, body, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&tampered),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 401, "tampered session token accepted: {body}");
    assert_eq!(body["error"]["code"], "login_required");
    let (status, body, logout_text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "POST",
        "/api/v1/auth/logout",
        Some(&json!({})),
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, json!({"ok": true}));
    assert!(
        response_header(&logout_text, "set-cookie")
            .unwrap()
            .contains("Max-Age=0")
    );
    studio_texts.push(logout_text);
    let (status, body, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_session),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 401, "designer session survived logout: {body}");
    assert_eq!(body["error"]["code"], "login_required");

    // operator: real login and session; role matrix through the Studio proxy.
    let (status, body, login_text) = login_via_studio(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        "operator",
        operator_password,
    )
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, json!({"ok": true}));
    assert!(
        response_header(&login_text, "set-cookie")
            .unwrap()
            .contains("Secure")
    );
    let operator_session =
        session_cookie_value(&login_text).expect("operator login set no session");
    let (status, operator_boot, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{operator_boot}");
    assert_eq!(
        operator_boot["result"]["caller"],
        json!({"identity": "operator", "role": "operator"}),
        "{operator_boot}"
    );
    assert_eq!(operator_boot["result"]["loginEnabled"], true);
    assert_eq!(operator_boot["result"]["target"]["identity"], "operator");
    assert_eq!(operator_boot["result"]["limits"]["maxWorkerPlugins"], 256);
    assert_eq!(
        string_values(&operator_boot["result"]["access"]),
        requested_set(&operator_access),
        "operator session access differs from the role matrix: {operator_boot}"
    );
    assert_eq!(
        string_values(&operator_boot["result"]["readable"]),
        requested_set(&operator_readable),
        "operator session readable resources differ from the role matrix"
    );
    authenticated_texts.push(text);

    let (status, sync_list, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "GET",
        "/api/v1/syncs",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{sync_list}");
    assert_eq!(sync_list["result"]["items"].as_array().unwrap().len(), 1);
    authenticated_texts.push(text);
    let operator_session_sync = json!({
        "syncId": "f23-roles-operator-session-sync",
        "name": "Operator session sync",
        "workerId": "worker-a",
        "source": {
            "plugin": {"id": "org.flowra.mysql.source", "version": "1.3.1"},
            "config": {"profile": "source-profile"}
        },
        "target": {
            "plugin": {"id": "org.flowra.mysql.sink", "version": "1.3.0"},
            "config": {"profile": "target-profile"}
        },
        "table": "orders"
    });
    let (status, sync_saved, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "POST",
        "/api/v1/syncs",
        Some(&operator_session_sync),
        &[],
    )
    .unwrap();
    assert_eq!(
        status, 200,
        "operator session could not save a sync: {sync_saved}"
    );
    assert_eq!(sync_saved["ok"], true, "{sync_saved}");
    assert_eq!(
        sync_saved["result"]["id"],
        "f23-roles-operator-session-sync"
    );
    authenticated_texts.push(text);
    let (status, sync_get, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "GET",
        "/api/v1/syncs/f23-roles-operator-session-sync",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{sync_get}");
    authenticated_texts.push(text);
    for (action, body) in [
        ("test", json!({})),
        ("start", json!({})),
        ("pause", json!({})),
        ("resume", json!({})),
        ("stop", json!({})),
    ] {
        let (status, value, text) = studio_session_request(
            &studio_base,
            "studio.internal",
            &ca,
            &operator_cert,
            &operator_key,
            Some(&operator_session),
            "POST",
            &format!("/api/v1/syncs/f23-roles-operator-session-sync/{action}"),
            Some(&body),
            &[],
        )
        .unwrap();
        assert_eq!(status, 503, "operator session syncs.{action}: {value}");
        assert_eq!(value["error"]["code"], "dispatch_unavailable", "{value}");
        authenticated_texts.push(text);
    }
    let (status, cancel_body, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "POST",
        "/api/v1/runs/f23-roles-missing-run/cancel",
        Some(&json!({})),
        &[],
    )
    .unwrap();
    assert_eq!(status, 503, "{cancel_body}");
    assert_eq!(
        cancel_body["error"]["code"], "dispatch_unavailable",
        "{cancel_body}"
    );
    authenticated_texts.push(text);
    let (status, validate_body, text) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "POST",
        "/api/v1/jobs/validate",
        Some(&json!({})),
        &[],
    )
    .unwrap();
    assert_ne!(
        status, 403,
        "operator jobs.validate was denied: {validate_body}"
    );
    assert_ne!(validate_body["error"]["code"], "permission_denied");
    authenticated_texts.push(text);

    let drafts_before = {
        let (value, _) = management_call(
            &dir,
            admin_token,
            "resources.list",
            json!({"resourceType": "draft"}),
            "f23-roles-admin-drafts-before-operator-session",
        );
        value["result"]["items"].as_array().unwrap().len()
    };
    for (method, path, body, expected_status, expected_code, label) in [
        (
            "GET",
            "/api/v1/drafts",
            None,
            403,
            "permission_denied",
            "operator GET drafts",
        ),
        (
            "POST",
            "/api/v1/drafts",
            Some(json!({"name": "Operator session denied draft", "nodes": [], "edges": []})),
            403,
            "permission_denied",
            "operator POST drafts",
        ),
        (
            "POST",
            "/api/v1/plans/publish",
            Some(json!({})),
            403,
            "permission_denied",
            "operator plans.publish",
        ),
        (
            "POST",
            "/api/v1/jobs/preview",
            Some(preview.clone()),
            403,
            "permission_denied",
            "operator jobs.preview",
        ),
        (
            "POST",
            "/api/v1/syncs/f23-roles-operator-session-sync/delete",
            Some(json!({})),
            403,
            "permission_denied",
            "operator syncs.delete",
        ),
    ] {
        let (status, value, text) = studio_session_request(
            &studio_base,
            "studio.internal",
            &ca,
            &operator_cert,
            &operator_key,
            Some(&operator_session),
            method,
            path,
            body.as_ref(),
            &[],
        )
        .unwrap();
        assert_eq!(status, expected_status, "{label}: {value}");
        assert_eq!(value["error"]["code"], expected_code, "{label}: {value}");
        authenticated_texts.push(text);
    }
    let drafts_after = {
        let (value, _) = management_call(
            &dir,
            admin_token,
            "resources.list",
            json!({"resourceType": "draft"}),
            "f23-roles-admin-drafts-after-operator-session",
        );
        value["result"]["items"].as_array().unwrap().len()
    };
    assert_eq!(
        drafts_before, drafts_after,
        "operator session created a draft"
    );
    let (status, body, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "POST",
        "/api/v1/auth/logout",
        Some(&json!({})),
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let (status, body, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        Some(&operator_session),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 401, "operator session survived logout: {body}");

    // R30 boundary: six failed logins exhaust the per-identity budget; the
    // seventh attempt with the correct password is rejected and sets no session.
    for attempt in 1..=6 {
        let (status, value, text) = login_via_studio(
            &studio_base,
            "studio.internal",
            &ca,
            &operator_cert,
            &operator_key,
            "operator",
            "wrong-operator-password",
        )
        .unwrap();
        assert_eq!(status, 401, "operator wrong attempt {attempt}: {value}");
        assert!(session_cookie_value(&text).is_none());
    }
    let (status, value, limited_text) = login_via_studio(
        &studio_base,
        "studio.internal",
        &ca,
        &operator_cert,
        &operator_key,
        "operator",
        operator_password,
    )
    .unwrap();
    assert_eq!(
        status, 401,
        "7th operator login was not rate-limited: {value}"
    );
    assert!(session_cookie_value(&limited_text).is_none());
    // The budget is per identity: designer can still sign in and out.
    let (status, body, login_text) = login_via_studio(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        "designer",
        designer_password,
    )
    .unwrap();
    assert_eq!(
        status, 200,
        "designer login was affected by operator lockout: {body}"
    );
    let designer_relogin =
        session_cookie_value(&login_text).expect("designer relogin set no session");
    let (status, body, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_relogin),
        "GET",
        "/api/v1/studio",
        None,
        &[],
    )
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let (status, _, _) = studio_session_request(
        &studio_base,
        "studio.internal",
        &ca,
        &designer_cert,
        &designer_key,
        Some(&designer_relogin),
        "POST",
        "/api/v1/auth/logout",
        Some(&json!({})),
        &[],
    )
    .unwrap();
    assert_eq!(status, 200);

    studio.stop();
    let studio_logs = format!("{}\n{}", studio.stdout_text(), studio.stderr_text());
    assert!(
        studio_logs.matches("\"event\":\"studio_login\"").count() >= 3,
        "Studio did not log the three successful logins: {studio_logs}"
    );
    assert!(
        studio_logs
            .matches("\"event\":\"studio_login_denied\"")
            .count()
            >= 8,
        "Studio did not log the failed login attempts: {studio_logs}"
    );
    assert!(
        studio_logs.matches("\"event\":\"studio_logout\"").count() >= 3,
        "Studio did not log logouts: {studio_logs}"
    );

    // ------------------------------------------------------------------
    // Audit trail and secret hygiene
    // ------------------------------------------------------------------
    let (code, audit_page, _, _) = cli_at(
        &dir,
        Some("admin"),
        &["events", "list", "--limit", "200", "--json"],
        None,
    );
    assert_eq!(code, 0, "{audit_page}");
    let events = audit_page["result"]["items"].as_array().unwrap();
    for (identity, operation, outcome) in [
        ("designer", "drafts.save", "ok"),
        ("designer", "drafts.delete", "ok"),
        ("designer", "syncs.save", "denied"),
        ("designer", "plugins.install", "denied"),
        ("designer", "process.shutdown", "denied"),
        ("designer", "plans.publish", "denied"),
        ("designer", "resources.list", "denied"),
        ("operator", "syncs.save", "ok"),
        ("operator", "syncs.diagnose", "ok"),
        ("operator", "syncs.test", "error"),
        ("operator", "drafts.save", "denied"),
        ("operator", "drafts.delete", "denied"),
        ("operator", "plans.publish", "denied"),
        ("operator", "syncs.delete", "denied"),
        ("operator", "resources.list", "denied"),
    ] {
        assert!(
            has_event(events, identity, operation, outcome, None),
            "missing audit event {identity}/{operation}/{outcome}"
        );
    }
    assert!(
        has_event(
            events,
            "designer",
            "resources.list",
            "denied",
            Some("permission_denied")
        ),
        "designer resource denial audit lacks detail"
    );
    assert!(
        has_event_target(events, "designer", "resources.list", "denied", "sync", None),
        "designer sync list denial audit lacks resource type"
    );
    assert!(
        has_event_target(
            events,
            "operator",
            "resources.list",
            "denied",
            "draft",
            None
        ),
        "operator draft list denial audit lacks resource type"
    );
    assert!(
        has_event_target(
            events,
            "operator",
            "resources.get",
            "denied",
            "draft",
            Some("f23-roles-admin-draft")
        ),
        "operator draft get denial audit lacks resource type/id"
    );
    assert!(
        has_event(
            events,
            "operator",
            "syncs.test",
            "error",
            Some("dispatch_unavailable")
        ),
        "operator syncs.test dispatch_unavailable audit missing"
    );
    assert!(
        has_event(
            events,
            "designer",
            "jobs.preview",
            "error",
            Some("dispatch_unavailable")
        ),
        "designer jobs.preview dispatch_unavailable audit missing"
    );
    assert!(
        events
            .iter()
            .filter(|event| {
                (event["identity"] == "designer" || event["identity"] == "operator")
                    && event["outcome"] == "denied"
            })
            .all(|event| event["detail"] == "permission_denied"),
        "designer/operator denied audit contains an unexpected detail"
    );

    fixture.coordinator.stop();
    let coordinator_logs = format!(
        "{}\n{}",
        fixture.coordinator.stdout_text(),
        fixture.coordinator.stderr_text()
    );
    let audit_text = serde_json::to_string(&audit_page).unwrap();
    let studio_response_text = studio_texts.join("\n");
    let authenticated_response_text = authenticated_texts.join("\n");
    let session_tokens = [
        designer_session.as_str(),
        operator_session.as_str(),
        designer_relogin.as_str(),
    ];
    let mut forbidden_in_logs: Vec<&str> = vec![
        admin_token,
        designer_token,
        operator_token,
        designer_password,
        operator_password,
    ];
    forbidden_in_logs.extend(session_tokens);
    assert_no_secret(
        "audit + Studio logs + Coordinator logs",
        &format!("{audit_text}\n{studio_logs}\n{coordinator_logs}"),
        &forbidden_in_logs,
    );
    assert_no_secret(
        "authenticated Studio responses",
        &authenticated_response_text,
        &[
            admin_token,
            designer_token,
            operator_token,
            designer_password,
            operator_password,
            designer_session.as_str(),
            operator_session.as_str(),
            designer_relogin.as_str(),
        ],
    );
    assert_no_secret(
        "pre-login Studio responses",
        &studio_response_text,
        &[
            admin_token,
            designer_token,
            operator_token,
            designer_password,
            operator_password,
        ],
    );
}
