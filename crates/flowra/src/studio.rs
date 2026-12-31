//! Studio web server with per-request browser mTLS identity in production.
//!
//! Serves the embedded single-page Studio and proxies narrowly scoped
//! `/api/v1/*` calls to the management API.
//! It never executes plugins itself and never exposes the management token to
//! the browser. All plugin execution is delegated to the Coordinator and its
//! scheduled Workers.

mod auth;
use crate::cli::Client;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tokio_rustls::rustls::{ServerConnection, StreamOwned};

const INDEX_HTML: &str = include_str!("../../../studio/index.html");
const APP_CSS: &str = include_str!("../../../studio/app.css");
const APP_JS: &str = include_str!("../../../studio/app.js");
const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BODY_BYTES: usize = 384 * 1024;
const DEFAULT_LISTEN: &str = "127.0.0.1:9752";
const DEFAULT_CONFIG: &str = "run/cluster/coordinator.json";
const USAGE: &str =
    "flowra-studio [--config PATH] [--identity NAME] [--listen ADDR] [--timeout-ms N]
  --auth-file FILE  Require Studio account login, and matching mTLS identity in production
  --hash-password   Read password from standard input and print a salted verifier
  --development   Explicit development mode: loopback plaintext HTTP only
  --tls-cert FILE --tls-key FILE   Serve HTTPS (required outside --development)
  --tls-ca FILE --browser-identities FILE   Required client CA and certificate bindings
  --config PATH   Coordinator config whose management section and token are used
  --identity NAME Development management identity (default admin)
  --listen ADDR   Listen address (default 127.0.0.1:9752; dev port 0 picks one)
  --timeout-ms N  Management API timeout for proxy requests (default 10000)
  --help          Show this help";

#[derive(Clone)]
struct Studio {
    config: PathBuf,
    identity: String,
    production: bool,
    auth: Option<Arc<auth::Auth>>,
    timeout_ms: u64,
}

struct Options {
    studio: Studio,
    listen: SocketAddr,
    tls: Option<StudioTls>,
}

struct StudioTls {
    certificate: PathBuf,
    key: PathBuf,
    client_ca: PathBuf,
    bindings: PathBuf,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    sha256: String,
    identity: String,
}

fn browser_identity(path: &std::path::Path, certificate: &[u8]) -> Option<String> {
    let bytes = crate::transport::load_file(path).ok()?;
    let entries: Vec<Binding> = serde_json::from_slice(&bytes).ok()?;
    let fingerprint = format!("{:x}", Sha256::digest(certificate));
    let mut seen = std::collections::BTreeSet::new();
    if entries.len() > 256
        || entries.iter().any(|e| {
            !crate::config::valid_id(&e.identity)
                || e.sha256.len() != 64
                || !e
                    .sha256
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                || !seen.insert(&e.sha256)
        })
    {
        return None;
    }
    entries
        .into_iter()
        .find(|e| e.sha256 == fingerprint)
        .map(|e| e.identity)
}

fn parse_options() -> Result<Option<Options>, String> {
    let mut config = std::env::var_os("FLOWRA_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG));
    let mut identity = std::env::var("FLOWRA_IDENTITY").unwrap_or_else(|_| "admin".to_owned());
    let mut listen: SocketAddr = DEFAULT_LISTEN
        .parse()
        .map_err(|_| "invalid default listen address".to_owned())?;
    let mut timeout_ms = 10_000u64;
    let mut development = false;
    let mut auth_file = None;
    let mut tls_certificate: Option<PathBuf> = None;
    let mut tls_key: Option<PathBuf> = None;
    let mut tls_ca: Option<PathBuf> = None;
    let mut bindings = None;
    let mut explicitly_named = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let value = |args: &mut std::iter::Skip<std::env::Args>| {
            args.next().ok_or_else(|| format!("{arg} requires a value"))
        };
        match arg.as_str() {
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(None);
            }
            "--config" => config = PathBuf::from(value(&mut args)?),
            "--hash-password" => {
                auth::hash_password()?;
                return Ok(None);
            }
            "--auth-file" => auth_file = Some(PathBuf::from(value(&mut args)?)),
            "--identity" => {
                explicitly_named = true;
                identity = value(&mut args)?;
            }
            "--browser-identities" => bindings = Some(PathBuf::from(value(&mut args)?)),
            "--development" => development = true,
            "--tls-cert" => tls_certificate = Some(PathBuf::from(value(&mut args)?)),
            "--tls-key" => tls_key = Some(PathBuf::from(value(&mut args)?)),
            "--tls-ca" => tls_ca = Some(PathBuf::from(value(&mut args)?)),
            "--listen" => {
                listen = value(&mut args)?
                    .parse()
                    .map_err(|_| "--listen expects an IP:PORT address".to_owned())?;
            }
            "--timeout-ms" => {
                timeout_ms = value(&mut args)?
                    .parse::<u64>()
                    .ok()
                    .filter(|value| (1..=600_000).contains(value))
                    .ok_or_else(|| "--timeout-ms must be 1..=600000".to_owned())?;
            }
            _ => return Err(format!("unknown option {arg}")),
        }
    }
    if identity.is_empty() || !crate::config::valid_id(&identity) {
        return Err("invalid Studio identity".into());
    }
    let tls = match (tls_certificate, tls_key, tls_ca, bindings) {
        (Some(certificate), Some(key), Some(client_ca), Some(bindings)) => Some(StudioTls {
            certificate,
            key,
            client_ca,
            bindings,
        }),
        (None, None, None, None) => None,
        _ => {
            return Err(
                "Studio requires --tls-cert --tls-key --tls-ca --browser-identities".into(),
            );
        }
    };
    if auth_file.is_some() && explicitly_named {
        return Err("choose --auth-file or --identity".into());
    }
    if development {
        if tls.is_some() {
            return Err("--development cannot be combined with TLS options".into());
        }
        flowra_security::validate_listen(listen, flowra_security::Mode::Development, None)
            .map_err(|_| "Studio --development requires a loopback --listen address".to_owned())?;
    } else {
        if explicitly_named {
            return Err("--identity requires --development".into());
        }
        identity.clear();
        if tls.is_none() {
            return Err(
                "Studio requires TLS outside --development (--tls-cert and --tls-key)".into(),
            );
        }
        flowra_security::validate_listen(listen, flowra_security::Mode::Production, None).map_err(
            |_| "Studio production --listen must be a concrete non-loopback address".to_owned(),
        )?;
    }
    Ok(Some(Options {
        studio: Studio {
            config,
            identity,
            production: !development,
            auth: auth_file
                .map(|p| auth::Auth::load(&p, !development).map(Arc::new))
                .transpose()?,
            timeout_ms,
        },
        listen,
        tls,
    }))
}

pub fn run() -> ExitCode {
    let options = match parse_options() {
        Ok(Some(options)) => options,
        Ok(None) => return ExitCode::SUCCESS,
        Err(reason) => {
            eprintln!(
                "{}",
                json!({"event":"error","role":"studio","reason":reason})
            );
            return ExitCode::FAILURE;
        }
    };
    let listener = match TcpListener::bind(options.listen) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!(
                "{}",
                json!({"event":"error","role":"studio","reason":"bind_failed","detail":error.kind().to_string()})
            );
            return ExitCode::FAILURE;
        }
    };
    let address = match listener.local_addr() {
        Ok(address) => address,
        Err(_) => return ExitCode::FAILURE,
    };
    let studio = Arc::new(options.studio);
    let tls = options.tls.map(Arc::new);
    let scheme = if tls.is_some() { "https" } else { "http" };
    println!(
        "{}",
        json!({
            "event":"studio_started",
            "address": format!("{scheme}://{address}"),
            "listen": address.to_string(),
            "tls": tls.is_some(),
            "development": tls.is_none(),
            "identity": studio.identity,
            "config": studio.config,
        })
    );
    let _ = std::io::stdout().flush();
    for incoming in listener.incoming() {
        let Ok(stream) = incoming else {
            thread::sleep(Duration::from_millis(20));
            continue;
        };
        // The accept loop owns one reference and each active handler owns one.
        // Bound concurrent TLS handshakes, password checks and IdP requests.
        if Arc::strong_count(&studio) > 64 {
            drop(stream);
            continue;
        }
        let studio = studio.clone();
        let tls = tls.clone();
        let _ = thread::Builder::new()
            .name("studio-http".into())
            .spawn(move || {
                let _ = handle_connection(stream, &studio, tls.as_deref());
            });
    }
    ExitCode::SUCCESS
}

struct Request {
    method: String,
    segments: Vec<String>,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn percent_decode(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return None;
            }
            let hex = |byte: u8| -> Option<u8> {
                match byte {
                    b'0'..=b'9' => Some(byte - b'0'),
                    b'a'..=b'f' => Some(byte - b'a' + 10),
                    b'A'..=b'F' => Some(byte - b'A' + 10),
                    _ => None,
                }
            };
            let high = hex(bytes[index + 1])?;
            let low = hex(bytes[index + 2])?;
            output.push((high << 4) | low);
            index += 3;
        } else {
            output.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(output).ok()
}

fn parse_query(query: &str) -> BTreeMap<String, String> {
    let mut parsed = BTreeMap::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if let (Some(key), Some(value)) = (percent_decode(key), percent_decode(value)) {
            parsed.entry(key).or_insert(value);
        }
    }
    parsed
}

fn read_request(stream: &mut dyn Read) -> Result<Option<Request>, u16> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    let read = reader
        .by_ref()
        .take(8193)
        .read_line(&mut request_line)
        .map_err(|_| 500u16)?;
    if read == 0 {
        return Ok(None);
    }
    if request_line.len() > 8 * 1024 {
        return Err(414);
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let target = parts.next().unwrap_or("").to_owned();
    let version = parts.next().unwrap_or("");
    if !matches!(method.as_str(), "GET" | "POST" | "PUT")
        || !target.starts_with('/')
        || !version.starts_with("HTTP/1.")
    {
        return Err(400);
    }
    let mut headers = BTreeMap::new();
    let mut total = 0usize;
    loop {
        let mut line = String::new();
        let count = reader
            .by_ref()
            .take((MAX_HEADER_BYTES - total + 1) as u64)
            .read_line(&mut line)
            .map_err(|_| 400u16)?;
        total += count;
        if total > MAX_HEADER_BYTES {
            return Err(431);
        }
        if count == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(400);
        };
        if headers
            .insert(name.trim().to_ascii_lowercase(), value.trim().to_owned())
            .is_some()
        {
            return Err(400);
        }
    }
    if headers.contains_key("transfer-encoding") {
        return Err(501);
    }
    let length = headers
        .get("content-length")
        .map(|value| value.parse::<usize>().map_err(|_| 400u16))
        .transpose()?
        .unwrap_or(0);
    if length > MAX_BODY_BYTES {
        return Err(413);
    }
    let mut body = vec![0u8; length];
    if length > 0 {
        reader.read_exact(&mut body).map_err(|_| 400u16)?;
    }
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let mut segments = Vec::new();
    for segment in path.split('/').filter(|segment| !segment.is_empty()) {
        let decoded = percent_decode(segment).ok_or(400u16)?;
        if decoded.contains('/') || decoded.contains('\0') {
            return Err(400);
        }
        segments.push(decoded);
    }
    Ok(Some(Request {
        method,
        segments,
        query: parse_query(query),
        headers,
        body,
    }))
}

fn status_text(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        414 => "URI Too Long",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "Error",
    }
}

fn respond(
    stream: &mut dyn Write,
    status: u16,
    content_type: &str,
    body: &[u8],
    cache_control: &str,
    csp: bool,
) -> std::io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: {cache_control}\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\nX-Frame-Options: DENY\r\n",
        status_text(status),
        body.len()
    );
    if csp {
        head.push_str("Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'\r\n");
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

fn json_response(stream: &mut dyn Write, status: u16, value: &Value) -> std::io::Result<()> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    respond(
        stream,
        status,
        "application/json; charset=utf-8",
        &body,
        "no-store",
        false,
    )
}

fn handle_connection(
    mut stream: TcpStream,
    studio: &Studio,
    tls: Option<&StudioTls>,
) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));
    let _ = stream.set_nodelay(true);
    if let Some(tls) = tls {
        let config =
            crate::transport::server_config(&tls.certificate, &tls.key, Some(&tls.client_ca))
                .map_err(std::io::Error::other)?;
        let connection = ServerConnection::new(Arc::new(config)).map_err(std::io::Error::other)?;
        let mut encrypted = StreamOwned::new(connection, stream);
        while encrypted.conn.is_handshaking() {
            encrypted.conn.complete_io(&mut encrypted.sock)?;
        }
        let peer = encrypted
            .conn
            .peer_certificates()
            .and_then(|chain| chain.first())
            .cloned()
            .ok_or_else(|| std::io::Error::other("client certificate required"))?;
        let result = handle_stream(&mut encrypted, studio, Some((&tls.bindings, peer.as_ref())));
        encrypted.conn.send_close_notify();
        let _ = encrypted.flush();
        result
    } else {
        handle_stream(&mut stream, studio, None)
    }
}

trait Connection: Read + Write {}
impl<T: Read + Write> Connection for T {}

fn handle_stream(
    stream: &mut dyn Connection,
    studio: &Studio,
    peer: Option<(&std::path::Path, &[u8])>,
) -> std::io::Result<()> {
    let request = match read_request(stream) {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(status) => {
            return json_response(
                stream,
                status,
                &json!({
                    "ok": false,
                    "error": {"code": "invalid_request", "kind": "invalid", "retryable": false, "status": status}
                }),
            );
        }
    };
    let mut studio = studio.clone();
    if studio.production || studio.auth.is_some() {
        let callback = studio.production
            && studio.auth.is_some()
            && request.method == "GET"
            && request.segments == ["api", "v1", "auth", "callback"];
        // An IdP redirect chain may still carry Sec-Fetch-Site: cross-site.
        // Permit the empty HTML shell only, never a cross-origin API read.
        let landing = studio.auth.is_some()
            && request.method == "GET"
            && request.segments.is_empty()
            && request
                .headers
                .get("sec-fetch-mode")
                .is_some_and(|s| s == "navigate");
        let identity = if studio.production {
            peer.and_then(|(path, der)| browser_identity(path, der))
        } else {
            Some(String::new())
        };
        let scheme = if studio.production { "https" } else { "http" };
        let same_origin = request
            .headers
            .get("sec-fetch-site")
            .is_none_or(|v| v == "same-origin" || v == "none")
            && request.headers.get("origin").is_none_or(|v| {
                request
                    .headers
                    .get("host")
                    .is_some_and(|host| v == &format!("{scheme}://{host}"))
            });
        let json_write = request.method == "GET"
            || request
                .headers
                .get("content-type")
                .and_then(|h| h.split(';').next())
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json"));
        let Some(identity) =
            identity.filter(|_| (same_origin || callback || landing) && json_write)
        else {
            eprintln!(r#"{{"event":"studio_access_denied"}}"#);
            return json_response(
                stream,
                403,
                &json!({"ok":false,"error":{"code":"permission_denied","kind":"denied"}}),
            );
        };
        studio.identity = identity;
    }
    if request.segments.first().map(String::as_str) != Some("api") {
        return serve_static(stream, &request);
    }
    if request.segments.get(1).map(String::as_str) != Some("v1") {
        return json_response(
            stream,
            404,
            &json!({"ok": false, "error": {"code": "not_found", "kind": "failed", "retryable": false}}),
        );
    }
    if let Some(auth) = studio.auth.clone() {
        return auth.route(stream, &mut studio, &request);
    }
    serve_api(stream, &studio, &request)
}

fn serve_static(stream: &mut dyn Connection, request: &Request) -> std::io::Result<()> {
    if request.method != "GET" {
        return respond(
            stream,
            405,
            "text/plain; charset=utf-8",
            b"Method Not Allowed",
            "no-store",
            false,
        );
    }
    let path = request.segments.join("/");
    match path.as_str() {
        "" | "index.html" => respond(
            stream,
            200,
            "text/html; charset=utf-8",
            INDEX_HTML.as_bytes(),
            "no-cache",
            true,
        ),
        "assets/app.css" => respond(
            stream,
            200,
            "text/css; charset=utf-8",
            APP_CSS.as_bytes(),
            "no-cache",
            false,
        ),
        "assets/app.js" => respond(
            stream,
            200,
            "text/javascript; charset=utf-8",
            APP_JS.as_bytes(),
            "no-cache",
            false,
        ),
        "favicon.ico" => respond(stream, 204, "image/x-icon", b"", "no-store", false),
        _ => respond(
            stream,
            404,
            "text/plain; charset=utf-8",
            b"Not Found",
            "no-store",
            false,
        ),
    }
}

fn ok_true(value: &Value) -> bool {
    value.get("ok").and_then(Value::as_bool) == Some(true)
}

fn status_for(value: &Value) -> u16 {
    if ok_true(value) {
        return 200;
    }
    match value["error"]["kind"].as_str() {
        Some("invalid") => 400,
        Some("access_denied") => 403,
        Some("unavailable") => 503,
        Some("conflict") => 409,
        _ => match value["error"]["code"].as_str() {
            Some(
                "resource_not_found"
                | "run_not_found"
                | "operation_not_found"
                | "draft_not_found"
                | "sync_not_found"
                | "connection_not_found",
            ) => 404,
            _ => 500,
        },
    }
}

fn random_id(prefix: &str) -> String {
    let mut bytes = [0u8; 12];
    if getrandom::fill(&mut bytes).is_err() {
        return format!("{prefix}-studio");
    }
    let mut text = String::with_capacity(24);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut text, "{byte:02x}");
    }
    format!("{prefix}-{text}")
}

fn client(studio: &Studio) -> Result<Client, Value> {
    Client::connect(&studio.config, &studio.identity, studio.timeout_ms)
        .and_then(|client| {
            if studio.production != client.is_production() {
                Err(String::new())
            } else {
                Ok(client)
            }
        })
        .map_err(|error| {
            serde_json::from_str::<Value>(&error).unwrap_or_else(|_| {
                json!({
                    "apiVersion": "v1",
                    "requestId": null,
                    "ok": false,
                    "error": {
                        "code": "service_unavailable",
                        "kind": "unavailable",
                        "retryable": true,
                        "message": "management API is unavailable",
                    }
                })
            })
        })
}

fn parse_object_body(request: &Request) -> Result<serde_json::Map<String, Value>, Value> {
    let value: Value = serde_json::from_slice(&request.body).map_err(|_| {
        json!({
            "ok": false,
            "error": {"code": "invalid_input", "kind": "invalid", "retryable": false, "message": "request body must be one JSON object"}
        })
    })?;
    value.as_object().cloned().ok_or_else(|| {
        json!({
            "ok": false,
            "error": {"code": "invalid_type", "kind": "invalid", "retryable": false, "path": "/"}
        })
    })
}

fn invoke_params(operation: &str, request_id: Option<&str>, input: Value) -> Value {
    let mut params = serde_json::Map::new();
    params.insert("operation".into(), json!(operation));
    if let Some(request_id) = request_id {
        params.insert("requestId".into(), json!(request_id));
    }
    params.insert("input".into(), input);
    Value::Object(params)
}

fn call_with(client: &Client, kind: &str, params: Value, request_id: &str) -> Value {
    client.call(kind, params, request_id)
}

fn serve_api(
    stream: &mut dyn Connection,
    studio: &Studio,
    request: &Request,
) -> std::io::Result<()> {
    let client = match client(studio) {
        Ok(client) => client,
        Err(error) => return json_response(stream, 503, &error),
    };
    let rid = random_id("req");
    let segments: Vec<&str> = request.segments.iter().map(String::as_str).collect();
    let query_string = |name: &str| request.query.get(name).cloned();
    let response = match (request.method.as_str(), segments.as_slice()) {
        ("GET", ["api", "v1", "studio"]) => {
            let mut capabilities = call_with(&client, "capabilities", json!({}), &rid);
            if ok_true(&capabilities) {
                capabilities["result"] = json!({
                    "target": client.target(),
                    "loginEnabled":studio.auth.is_some(),
                    "access":capabilities["result"]["operations"].as_array().into_iter().flatten().filter(|op|op["unavailableReason"]!="permission_denied").map(|op| &op["id"]).collect::<Vec<_>>(),
                    "readable":capabilities["result"]["resources"].as_array().into_iter().flatten().map(|r|&r["type"]).collect::<Vec<_>>(),
                    "server": capabilities["result"]["server"],
                    "caller": capabilities["result"]["caller"],
                    "limits": capabilities["result"]["limits"],
                    "algorithms": capabilities["result"]["algorithms"],
                    "priorities": capabilities["result"]["priorities"],
                    "schedulingDefaults": capabilities["result"]["schedulingDefaults"],
                });
            }
            capabilities
        }
        ("GET", ["api", "v1", "capabilities"]) => {
            call_with(&client, "capabilities", json!({}), &rid)
        }
        ("GET", ["api", "v1", "plugins"]) => {
            let filter = match query_string("filter") {
                Some(filter) => {
                    let mut map = serde_json::Map::new();
                    for pair in filter.split(',').filter(|pair| !pair.is_empty()) {
                        if let Some((key, value)) = pair.split_once('=') {
                            map.insert(key.to_owned(), json!(value));
                        }
                    }
                    Value::Object(map)
                }
                None => json!({}),
            };
            call_with(
                &client,
                "resources.list",
                json!({
                    "resourceType":"plugin",
                    "cursor": query_string("cursor"),
                    "limit": query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                    "filter": filter,
                }),
                &rid,
            )
        }
        ("GET", ["api", "v1", "plugins", "catalog"]) => {
            let mut input = serde_json::Map::new();
            for key in ["q", "type", "capability", "status", "family"] {
                if let Some(value) = query_string(key) {
                    input.insert(key.to_owned(), json!(value));
                }
            }
            for key in ["page", "pageSize"] {
                if let Some(value) = query_string(key).and_then(|v| v.parse::<u64>().ok()) {
                    input.insert(key.to_owned(), json!(value));
                }
            }
            input_response(&client, "plugins.catalog", None, Value::Object(input), &rid)
        }
        ("GET", ["api", "v1", "plugins", "import", "status"]) => {
            let Some(upload_id) = query_string("uploadId") else {
                return json_response(
                    stream,
                    400,
                    &json!({"ok":false,"error":{"code":"invalid_input","kind":"invalid","retryable":false,"path":"/uploadId"}}),
                );
            };
            input_response(
                &client,
                "plugins.import.status",
                None,
                json!({"uploadId": upload_id}),
                &rid,
            )
        }
        ("GET", ["api", "v1", "plugins", value]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"plugin","id": value}),
            &rid,
        ),
        (
            "POST",
            [
                "api",
                "v1",
                "plugins",
                value,
                action @ ("enable" | "disable"),
            ],
        ) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let Some((id, version)) = value.split_once('@') else {
                return json_response(
                    stream,
                    400,
                    &json!({"error":{"code":"invalid_resource_id","kind":"invalid","retryable":false,"path":"/id"}}),
                );
            };
            let operation = if *action == "enable" {
                "plugins.enable"
            } else {
                "plugins.disable"
            };
            input_response(
                &client,
                operation,
                request_id.as_deref(),
                json!({"id": id, "version": version}),
                &rid,
            )
        }
        (
            "POST",
            [
                "api",
                "v1",
                "plugins",
                "import",
                action @ ("begin" | "chunk" | "preview" | "commit" | "abort"),
            ],
        ) => {
            let body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let operation = format!("plugins.import.{action}");
            proxy_mutation(&client, &operation, body, &rid)
        }
        ("POST", ["api", "v1", "plugins", "version", "switch"]) => {
            let body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            proxy_mutation(&client, "plugins.switch", body, &rid)
        }
        ("POST", ["api", "v1", "plugins", value, "uninstall"]) => {
            let body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let Some((id, version)) = value.split_once('@') else {
                return json_response(
                    stream,
                    400,
                    &json!({"ok":false,"error":{"code":"invalid_resource_id","kind":"invalid","retryable":false,"path":"/id"}}),
                );
            };
            let mut body = body;
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            input_response(
                &client,
                "plugins.uninstall",
                request_id.as_deref(),
                json!({"id": id, "version": version}),
                &rid,
            )
        }
        ("GET", ["api", "v1", "nodes"]) => call_with(
            &client,
            "resources.list",
            json!({
                "resourceType":"node",
                "cursor":query_string("cursor"),
                "limit":query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                "filter": {
                    "includeOffline": if matches!(query_string("includeOffline").as_deref(), Some("1" | "true")) { "true" } else { "false" },
                },
            }),
            &rid,
        ),
        ("GET", ["api", "v1", "nodes", id]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"node","id": id}),
            &rid,
        ),
        ("GET", ["api", "v1", "nodes", id, "events"]) => call_with(
            &client,
            "events.list",
            json!({
                "cursor":query_string("cursor"),
                "limit":query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                "filter":{"resourceType":"node","resourceId": id},
            }),
            &rid,
        ),
        ("GET", ["api", "v1", "connections"]) => {
            let mut filter = serde_json::Map::new();
            for key in ["side", "q"] {
                if let Some(value) = query_string(key) {
                    filter.insert(key.into(), json!(value));
                }
            }
            call_with(
                &client,
                "resources.list",
                json!({
                    "resourceType":"connection",
                    "cursor":query_string("cursor"),
                    "limit":query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                    "filter": filter,
                }),
                &rid,
            )
        }
        ("POST", ["api", "v1", "connections"]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            input_response(
                &client,
                "connections.save",
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("GET", ["api", "v1", "connections", id]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"connection","id": id}),
            &rid,
        ),
        ("PUT", ["api", "v1", "connections", id]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            body.insert("id".into(), json!(id));
            input_response(
                &client,
                "connections.save",
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("POST", ["api", "v1", "connections", id, "test"]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let mut input = json!({"id": id});
            if let Some(worker) = body.get("workerId").and_then(Value::as_str) {
                input["workerId"] = json!(worker);
            }
            input_response(
                &client,
                "connections.test",
                request_id.as_deref(),
                input,
                &rid,
            )
        }
        (
            "POST",
            [
                "api",
                "v1",
                "connections",
                id,
                action @ ("rotate" | "delete"),
            ],
        ) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let dry_run = body
                .remove("dryRun")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let confirm = body
                .remove("confirm")
                .and_then(|value| value.as_str().map(str::to_owned));
            let idempotency = if dry_run {
                None
            } else {
                Some(request_id.unwrap_or_else(|| random_id("studio")))
            };
            let mut input = json!({"id": id, "expectedRevision": body.get("expectedRevision")});
            if *action == "rotate" {
                input["secret"] = body.get("secret").cloned().unwrap_or(Value::Null);
            }
            let mut params = invoke_params(
                &format!("connections.{action}"),
                idempotency.as_deref(),
                input,
            );
            if dry_run {
                params["dryRun"] = json!(true);
            }
            if let Some(token) = confirm {
                params["confirm"] = json!(token);
            }
            call_with(&client, "invoke", params, &rid)
        }
        ("GET", ["api", "v1", "jobs"]) => {
            let mut filter = serde_json::Map::new();
            for key in [
                "worker", "scope", "page", "status", "sync", "group", "from", "to", "q",
            ] {
                if let Some(value) = query_string(key) {
                    filter.insert(key.into(), json!(value));
                }
            }
            call_with(
                &client,
                "resources.list",
                json!({
                    "resourceType":"job",
                    "cursor":query_string("cursor"),
                    "limit":query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                    "filter": filter,
                }),
                &rid,
            )
        }
        ("GET", ["api", "v1", "scheduling", "queue"]) => call_with(
            &client,
            "invoke",
            invoke_params("jobs.queue", None, json!({"cursor":query_string("cursor")})),
            &rid,
        ),
        ("GET", ["api", "v1", "jobs", id]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"job","id": id}),
            &rid,
        ),
        ("GET", ["api", "v1", "runs", run_id]) => call_with(
            &client,
            "invoke",
            invoke_params("runs.status", None, json!({"runId": run_id})),
            &rid,
        ),
        ("POST", ["api", "v1", "runs", run_id, "cancel"]) => {
            let body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .get("requestId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            input_response(
                &client,
                "jobs.cancel",
                request_id.as_deref(),
                json!({"runId": run_id}),
                &rid,
            )
        }
        ("GET", ["api", "v1", "drafts"]) => call_with(
            &client,
            "resources.list",
            json!({
                "resourceType":"draft",
                "cursor": query_string("cursor"),
                "limit": query_string("limit").and_then(|v| v.parse::<u32>().ok()),
            }),
            &rid,
        ),
        ("POST", ["api", "v1", "drafts"]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let id = body
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| random_id("draft"));
            body.insert("id".into(), json!(id));
            input_response(
                &client,
                "drafts.save",
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("GET", ["api", "v1", "drafts", id]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"draft","id": id}),
            &rid,
        ),
        ("POST", ["api", "v1", "drafts", id, "delete"]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|v| v.as_str().map(str::to_owned));
            body.insert("id".into(), json!(id));
            input_response(
                &client,
                "drafts.delete",
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("PUT", ["api", "v1", "drafts", id]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            body.insert("id".into(), json!(id));
            input_response(
                &client,
                "drafts.save",
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("GET", ["api", "v1", "plans"]) => {
            let mut filter = serde_json::Map::new();
            if let Some(task_id) = query_string("taskId") {
                filter.insert("taskId".into(), json!(task_id));
            }
            call_with(
                &client,
                "resources.list",
                json!({
                    "resourceType":"plan",
                    "cursor":query_string("cursor"),
                    "limit":query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                    "filter": filter,
                }),
                &rid,
            )
        }
        ("GET", ["api", "v1", "plans", id]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"plan","id": id}),
            &rid,
        ),
        (
            "POST",
            [
                "api",
                "v1",
                "plans",
                action @ ("validate" | "publish" | "diagnose"),
            ],
        ) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|v| v.as_str().map(str::to_owned));
            input_response(
                &client,
                &format!("plans.{action}"),
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("POST", ["api", "v1", "jobs", "validate" | "placement-preview"]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            if !body.contains_key("jobId") {
                body.insert("jobId".into(), json!(random_id("validate")));
            }
            call_with(
                &client,
                "invoke",
                invoke_params("jobs.validate", None, Value::Object(body)),
                &rid,
            )
        }
        ("POST", ["api", "v1", "jobs", action @ ("preview" | "submit")]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let body_request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let header_request_id = request.headers.get("x-request-id").cloned();
            let request_id = header_request_id.or(body_request_id);
            input_response(
                &client,
                if *action == "submit" {
                    "jobs.submit"
                } else {
                    "jobs.preview"
                },
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("GET", ["api", "v1", "syncs"]) => {
            let filter = match query_string("filter") {
                Some(filter) => {
                    let mut map = serde_json::Map::new();
                    for pair in filter.split(',').filter(|pair| !pair.is_empty()) {
                        if let Some((key, value)) = pair.split_once('=') {
                            map.insert(key.to_owned(), json!(value));
                        }
                    }
                    Value::Object(map)
                }
                None => json!({}),
            };
            call_with(
                &client,
                "resources.list",
                json!({
                    "resourceType":"sync",
                    "cursor": query_string("cursor"),
                    "limit": query_string("limit").and_then(|v| v.parse::<u32>().ok()),
                    "filter": filter,
                }),
                &rid,
            )
        }
        ("POST", ["api", "v1", "syncs"]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            if !body.contains_key("syncId") {
                body.insert("syncId".into(), json!(random_id("sync")));
            }
            input_response(
                &client,
                "syncs.save",
                request_id.as_deref(),
                Value::Object(body),
                &rid,
            )
        }
        ("GET", ["api", "v1", "syncs", id]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"sync","id": id}),
            &rid,
        ),
        (
            "POST",
            [
                "api",
                "v1",
                "syncs",
                id,
                action @ ("test" | "start" | "pause" | "resume"),
            ],
        ) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned))
                .or_else(|| request.headers.get("x-request-id").cloned());
            let operation = format!("syncs.{action}");
            input_response(
                &client,
                &operation,
                request_id.as_deref(),
                json!({"syncId": id}),
                &rid,
            )
        }
        (
            "POST",
            [
                "api",
                "v1",
                "syncs",
                id,
                action @ ("calibrate" | "stop" | "delete" | "takeover"),
            ],
        ) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let dry_run = body
                .remove("dryRun")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let confirm = body
                .remove("confirm")
                .and_then(|value| value.as_str().map(str::to_owned));
            let idempotency = if dry_run {
                None
            } else {
                Some(request_id.unwrap_or_else(|| random_id("studio")))
            };
            let mut input = json!({"syncId":id});
            if *action != "calibrate" {
                input["scopeDigest"] = body.remove("scopeDigest").unwrap_or(Value::Null);
            }
            let mut params =
                invoke_params(&format!("syncs.{action}"), idempotency.as_deref(), input);
            if dry_run {
                params["dryRun"] = json!(true);
            }
            if let Some(token) = confirm {
                params["confirm"] = json!(token);
            }
            call_with(&client, "invoke", params, &rid)
        }
        ("POST", ["api", "v1", "syncs", id, "diagnose"]) => call_with(
            &client,
            "invoke",
            invoke_params("syncs.diagnose", None, json!({"syncId": id})),
            &rid,
        ),
        ("GET", ["api", "v1", "workbench"]) => {
            let mut input = serde_json::Map::new();
            for key in ["from", "to"] {
                if let Some(value) = query_string(key) {
                    input.insert(
                        key.into(),
                        value
                            .parse::<u64>()
                            .map_or_else(|_| json!(value), |number| json!(number)),
                    );
                }
            }
            call_with(
                &client,
                "invoke",
                invoke_params("workbench.overview", None, Value::Object(input)),
                &rid,
            )
        }
        ("GET", ["api", "v1", "alerts"]) => {
            let mut input = serde_json::Map::new();
            for key in ["kind", "severity", "objectType", "objectId"] {
                if let Some(value) = query_string(key) {
                    input.insert(key.into(), json!(value));
                }
            }
            for key in ["from", "to", "page", "limit"] {
                if let Some(value) = query_string(key) {
                    input.insert(
                        key.into(),
                        value
                            .parse::<u64>()
                            .map_or_else(|_| json!(value), |number| json!(number)),
                    );
                }
            }
            call_with(
                &client,
                "invoke",
                invoke_params("alerts.list", None, Value::Object(input)),
                &rid,
            )
        }
        ("GET", ["api", "v1", "events"]) => {
            let mut input = serde_json::Map::new();
            for key in [
                "identity",
                "operation",
                "outcome",
                "resourceType",
                "resourceId",
                "requestId",
            ] {
                if let Some(value) = query_string(key) {
                    input.insert(key.into(), json!(value));
                }
            }
            for key in ["from", "to", "page", "limit"] {
                if let Some(value) = query_string(key) {
                    input.insert(
                        key.into(),
                        value
                            .parse::<u64>()
                            .map_or_else(|_| json!(value), |number| json!(number)),
                    );
                }
            }
            call_with(
                &client,
                "invoke",
                invoke_params("events.search", None, Value::Object(input)),
                &rid,
            )
        }
        ("GET", ["api", "v1", "events", seq]) => call_with(
            &client,
            "resources.get",
            json!({"resourceType":"event","id": seq}),
            &rid,
        ),
        ("POST", ["api", "v1", "nodes", id, action @ ("drain" | "resume")]) => {
            let mut body = match parse_object_body(request) {
                Ok(body) => body,
                Err(error) => return json_response(stream, 400, &error),
            };
            let request_id = body
                .remove("requestId")
                .and_then(|value| value.as_str().map(str::to_owned));
            let dry_run = body
                .remove("dryRun")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let confirm = body
                .remove("confirm")
                .and_then(|value| value.as_str().map(str::to_owned));
            let mut input = json!({"nodeId": id});
            if let Some(reason) = body.remove("reason") {
                input["reason"] = reason;
            }
            let idempotency = if dry_run {
                None
            } else {
                Some(request_id.unwrap_or_else(|| random_id("studio")))
            };
            let mut params =
                invoke_params(&format!("nodes.{action}"), idempotency.as_deref(), input);
            if dry_run {
                params["dryRun"] = json!(true);
            }
            if let Some(token) = confirm {
                params["confirm"] = json!(token);
            }
            call_with(&client, "invoke", params, &rid)
        }
        (_, ["api", "v1", ..]) => {
            json!({"ok": false, "error": {"code": "not_found", "kind": "failed", "retryable": false}})
        }
        _ => {
            json!({"ok": false, "error": {"code": "not_found", "kind": "failed", "retryable": false}})
        }
    };
    let status = status_for(&response);
    json_response(stream, status, &response)
}

fn input_response(
    client: &Client,
    operation: &str,
    request_id: Option<&str>,
    input: Value,
    correlation: &str,
) -> Value {
    let request_id = request_id
        .map(str::to_owned)
        .unwrap_or_else(|| random_id("studio"));
    call_with(
        client,
        "invoke",
        invoke_params(operation, Some(&request_id), input),
        correlation,
    )
}

/// Forward a browser mutation body (already parsed as one JSON object) as the
/// management operation. `requestId` is lifted to the invoke idempotency key;
/// every other field is passed through and validated by the operation itself.
fn proxy_mutation(
    client: &Client,
    operation: &str,
    mut body: serde_json::Map<String, Value>,
    correlation: &str,
) -> Value {
    let request_id = body
        .remove("requestId")
        .and_then(|value| value.as_str().map(str::to_owned));
    input_response(
        client,
        operation,
        request_id.as_deref(),
        Value::Object(body),
        correlation,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_bindings_fail_closed_on_duplicate_revoked_or_invalid_entries() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("browser.json");
        let der = b"test certificate";
        let binding = json!({"identity":"viewer","sha256":format!("{:x}", Sha256::digest(der))});
        std::fs::write(&file, json!([binding]).to_string()).unwrap();
        assert_eq!(browser_identity(&file, der).as_deref(), Some("viewer"));
        assert!(browser_identity(&file, b"other").is_none());
        for invalid in [json!([binding, binding]), json!([]), json!([binding, {}])] {
            std::fs::write(&file, invalid.to_string()).unwrap();
            assert!(browser_identity(&file, der).is_none());
        }
    }

    #[test]
    fn percent_decoding_is_strict_and_query_is_stable() {
        assert_eq!(
            percent_decode("normalize%400.1.0").as_deref(),
            Some("normalize@0.1.0")
        );
        assert_eq!(percent_decode("%2F"), Some("/".to_owned()));
        assert!(percent_decode("%zz").is_none());
        let query = parse_query("cursor=50&filter=type%3Dtransform&limit=10");
        assert_eq!(query["filter"], "type=transform");
        assert_eq!(query["limit"], "10");
    }
}
