use crate::Role;
use crate::management::Settings;
use crate::runtime::unix_ms;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio_rustls::rustls::{ClientConnection, StreamOwned};

const DEFAULT_CONFIG: &str = "run/cluster/coordinator.json";
const DEFAULT_IDENTITY: &str = "admin";
const DEFAULT_TIMEOUT_MS: u64 = 10_000;
const MAX_TIMEOUT_MS: u64 = 600_000;
const MAX_STDIN_BYTES: usize = 64 * 1024;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

const HELP: &str = "flowra — structured CLI for the local Flowra management API

Usage:
  flowra [--config PATH] [--identity NAME] [--timeout-ms N] [--json] <command>

Global options:
  --config PATH    Process config; default $FLOWRA_CONFIG or run/cluster/coordinator.json
  --identity NAME  Management identity from config; default $FLOWRA_IDENTITY or admin
  --timeout-ms N   Socket timeout in milliseconds (default 10000)
  --json           Accepted for scripting; stdout is always one JSON object

Discovery and resources:
  flowra capabilities [--json]
  flowra capabilities describe OPERATION_ID [--json]
  flowra resources list RESOURCE_TYPE [--cursor C] [--limit N] [--filter key=value] [--json]
  flowra resources get RESOURCE_TYPE RESOURCE_ID [--json]
 flowra events list [--cursor SEQ] [--limit N] [--filter key=value] [--json]
 flowra events search [--filter key=value]... [--page N] [--limit N] [--json]
  flowra operations status EXECUTION_ID [--json]
  flowra plugins list [--json]
  flowra plugins show ID@VERSION [--json]
  flowra config validate [--json]

Invocation:
  flowra invoke OPERATION_ID [--dry-run] [--request-id ID] [--confirm TOKEN] [--json] < input.json
  flowra jobs validate [--json] < job.json
  flowra jobs submit --request-id ID [--json] < job.json
  flowra runs status --run-id RUN_ID [--json]
  flowra runs cancel --run-id RUN_ID --request-id ID [--json]
  flowra --version
  flowra security <command> [options]   Offline PKI and encrypted vault administration

Terminology (user-facing names; machine IDs and protocol fields are unchanged):
  sync             Ongoing source-table change sync: one table or a multi-table group.
  output pending   Commit decision is persisted but the target transaction is not yet
                   confirmed. Retry the same decision; do not calibrate, stop or delete
                   until the pending output is confirmed.
  pause            Stops reading new batches; a batch already read and in flight still
                   commits to the target before the task becomes paused.
  drain / stop     Allowed only after pausing, with no in-flight batch and no output
                   pending. It submits no new batch and keeps target data, the dedup
                   ledger, fences, checkpoints and audit records.
  shared staging   Durable cross-host staging, not a discardable cache.
  target ledger    Target-side record of applied batches and keys, used for dedup and
                   idempotency. Clean it only by retention policy, never by guessing time.
  Kafka write      Database changes -> Kafka topic (org.flowra.kafka.sink).
  Kafka read       Kafka partition -> shared change batches (org.flowra.kafka.source).
  Kafka mirror     Kafka Flowra JSON v1 -> keyed dedicated mirror table, latest value
                   only (org.flowra.kafka.mirror), not a generic table copy or audit log.
  Error responses keep the original machine code in error.code and never execute text.

Exit codes: 0 success, 2 invalid input, 3 denied/confirmation required,
4 temporarily unavailable, 1 other failure.
";

struct Globals {
    config: PathBuf,
    identity: String,
    timeout_ms: u64,
}

enum CliError {
    Local {
        code: &'static str,
        kind: &'static str,
        message: Option<String>,
        retryable: bool,
        details: Option<Value>,
    },
}

impl CliError {
    fn invalid(code: &'static str, message: impl Into<String>) -> Self {
        Self::Local {
            code,
            kind: "invalid",
            message: Some(message.into()),
            retryable: false,
            details: None,
        }
    }

    fn unavailable(code: &'static str, message: impl Into<String>, details: Option<Value>) -> Self {
        Self::Local {
            code,
            kind: "unavailable",
            message: Some(message.into()),
            retryable: true,
            details,
        }
    }

    fn response(&self, request_id: Option<&str>) -> Value {
        match self {
            Self::Local {
                code,
                kind,
                message,
                retryable,
                details,
            } => local_error(
                request_id,
                code,
                kind,
                message.as_deref(),
                *retryable,
                details.clone(),
            ),
        }
    }
}

fn local_error(
    request_id: Option<&str>,
    code: &str,
    kind: &str,
    message: Option<&str>,
    retryable: bool,
    details: Option<Value>,
) -> Value {
    let mut error = json!({"code": code, "kind": kind, "retryable": retryable});
    if let Some(message) = message {
        error["message"] = json!(message);
    }
    if let Some(details) = details {
        error["details"] = details;
    }
    json!({
        "apiVersion": "v1",
        "requestId": request_id,
        "ok": false,
        "error": error,
    })
}

fn random_id(prefix: &str) -> String {
    let mut bytes = [0u8; 12];
    if getrandom::fill(&mut bytes).is_err() {
        return format!("{prefix}-{}", unix_ms());
    }
    let mut hex = String::with_capacity(24);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    format!("{prefix}-{hex}")
}

fn valid_request_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':'))
}

fn emit(value: &Value) -> ExitCode {
    let ok = value["ok"].as_bool().unwrap_or(false);
    let mut out = io::stdout().lock();
    if writeln!(out, "{value}").and_then(|_| out.flush()).is_err() {
        return ExitCode::from(1);
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        let code = match value["error"]["kind"].as_str() {
            Some("invalid") => 2,
            Some("access_denied") => 3,
            Some("unavailable") => 4,
            _ => 1,
        };
        ExitCode::from(code)
    }
}

fn take_value<'a>(
    args: &'a [String],
    index: &mut usize,
    option: &str,
) -> Result<&'a str, CliError> {
    *index += 1;
    args.get(*index).map(String::as_str).ok_or_else(|| {
        CliError::invalid("missing_option_value", format!("{option} requires a value"))
    })
}

fn parse_globals(raw: Vec<String>) -> Result<(Globals, Vec<String>), CliError> {
    let mut config = std::env::var_os("FLOWRA_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG));
    let mut identity =
        std::env::var("FLOWRA_IDENTITY").unwrap_or_else(|_| DEFAULT_IDENTITY.to_owned());
    let mut timeout_ms = DEFAULT_TIMEOUT_MS;
    let mut rest = Vec::new();
    let mut index = 0;
    while index < raw.len() {
        let arg = raw[index].as_str();
        match arg {
            "--json" => {}
            "--config" => {
                config = PathBuf::from(take_value(&raw, &mut index, "--config")?);
            }
            "--identity" => {
                identity = take_value(&raw, &mut index, "--identity")?.to_owned();
            }
            "--timeout-ms" => {
                let text = take_value(&raw, &mut index, "--timeout-ms")?;
                timeout_ms = text
                    .parse::<u64>()
                    .ok()
                    .filter(|value| (1..=MAX_TIMEOUT_MS).contains(value))
                    .ok_or_else(|| {
                        CliError::invalid("invalid_timeout", "--timeout-ms must be 1..=600000")
                    })?;
            }
            _ if arg.starts_with("--config=") => {
                config = PathBuf::from(&arg["--config=".len()..]);
            }
            _ if arg.starts_with("--identity=") => {
                identity = arg["--identity=".len()..].to_owned();
            }
            _ if arg.starts_with("--timeout-ms=") => {
                let text = &arg["--timeout-ms=".len()..];
                timeout_ms = text
                    .parse::<u64>()
                    .ok()
                    .filter(|value| (1..=MAX_TIMEOUT_MS).contains(value))
                    .ok_or_else(|| {
                        CliError::invalid("invalid_timeout", "--timeout-ms must be 1..=600000")
                    })?;
            }
            _ => rest.push(raw[index].clone()),
        }
        index += 1;
    }
    Ok((
        Globals {
            config,
            identity,
            timeout_ms,
        },
        rest,
    ))
}

#[derive(Deserialize, Clone)]
struct ClientConfig {
    role: Role,
    node_id: String,
    #[serde(default)]
    mode: flowra_security::Mode,
    #[serde(default)]
    management: Option<Settings>,
}

#[derive(Clone)]
struct Endpoint {
    config: ClientConfig,
    token: String,
    address: SocketAddr,
    timeout_ms: u64,
    tls: Option<(PathBuf, String)>,
}

/// Reusable management client used by the Studio HTTP proxy. A client stores
/// only the resolved discovery address and configured token; it never prints
/// or returns the token.
#[derive(Clone)]
pub(crate) struct Client {
    endpoint: Endpoint,
    pub identity: String,
}

impl Client {
    pub fn is_production(&self) -> bool {
        self.endpoint.config.mode.is_production() && self.endpoint.tls.is_some()
    }

    pub fn connect(config: &Path, identity: &str, timeout_ms: u64) -> Result<Self, String> {
        let globals = Globals {
            config: config.to_owned(),
            identity: identity.to_owned(),
            timeout_ms,
        };
        let endpoint = load_endpoint(&globals).map_err(|error| error.response(None).to_string())?;
        Ok(Self {
            endpoint,
            identity: identity.to_owned(),
        })
    }

    pub fn call(&self, kind: &str, params: Value, request_id: &str) -> Value {
        send(&self.endpoint, kind, request_id, params)
    }

    pub fn target(&self) -> Value {
        json!({
            "nodeId": self.endpoint.config.node_id,
            "role": self.endpoint.config.role,
            "address": self.endpoint.address.to_string(),
            "identity": self.identity,
        })
    }
}

fn load_client_config(path: &Path) -> Result<(ClientConfig, PathBuf), CliError> {
    let bytes = fs::read(path)
        .map_err(|_| CliError::invalid("config_not_found", "cannot read config file"))?;
    if bytes.len() > 16 * 1024 {
        return Err(CliError::invalid(
            "config_too_large",
            "config exceeds 16 KiB",
        ));
    }
    let config: ClientConfig = serde_json::from_slice(&bytes).map_err(|_| {
        CliError::invalid(
            "invalid_config",
            "config is not a valid Flowra process config",
        )
    })?;
    let base = path.parent().unwrap_or_else(|| Path::new("")).to_owned();
    Ok((config, base))
}

fn load_endpoint(globals: &Globals) -> Result<Endpoint, CliError> {
    let (config, base) = load_client_config(&globals.config)?;
    let Some(settings) = config.management.clone() else {
        return Err(CliError::invalid(
            "management_not_configured",
            "config has no management section; use a config generated for F05a or add management",
        ));
    };
    settings
        .validate(config.mode)
        .map_err(|_| CliError::invalid("invalid_config", "management settings are invalid"))?;
    let tokens = settings.load_tokens(&base).map_err(|error| {
        CliError::invalid(
            "invalid_token_file",
            format!("cannot load management identity tokens: {error}"),
        )
    })?;
    let Some((_, token)) = tokens.get(&globals.identity) else {
        return Err(CliError::invalid(
            "unknown_identity",
            format!("identity '{}' is not configured", globals.identity),
        ));
    };
    let discovery = settings.discovery_path(&base, &config.node_id);
    let text = fs::read_to_string(&discovery).map_err(|_| {
        CliError::unavailable(
            "service_unavailable",
            "management discovery file is missing; the process is offline",
            Some(json!({
                "nodeId": config.node_id,
                "role": config.role,
                "discovery": discovery,
            })),
        )
    })?;
    let value: Value = serde_json::from_str(&text).map_err(|_| {
        CliError::unavailable(
            "service_unavailable",
            "management discovery file is invalid",
            Some(json!({"nodeId": config.node_id, "role": config.role})),
        )
    })?;
    if value["nodeId"].as_str() != Some(config.node_id.as_str()) {
        return Err(CliError::unavailable(
            "service_identity_mismatch",
            "management discovery belongs to a different node",
            Some(json!({"nodeId": config.node_id, "role": config.role})),
        ));
    }
    let address: SocketAddr = value["address"]
        .as_str()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| {
            CliError::unavailable(
                "service_unavailable",
                "management discovery address is invalid",
                Some(json!({"nodeId": config.node_id, "role": config.role})),
            )
        })?;
    let tls = settings.tls.as_ref().map(|tls| {
        (
            base.join(&tls.ca),
            settings.tls_server_name().unwrap_or("localhost").to_owned(),
        )
    });
    Ok(Endpoint {
        config,
        token: token.clone(),
        address,
        timeout_ms: globals.timeout_ms,
        tls,
    })
}

trait Connection: Read + Write {}
impl<T: Read + Write> Connection for T {}

fn send(endpoint: &Endpoint, kind: &str, request_id: &str, params: Value) -> Value {
    let envelope = json!({
        "apiVersion": "v1",
        "requestId": request_id,
        "token": endpoint.token,
        "kind": kind,
        "params": params,
    });
    let mut bytes = match serde_json::to_vec(&envelope) {
        Ok(bytes) => bytes,
        Err(_) => {
            return local_error(
                Some(request_id),
                "serialize_failed",
                "failed",
                None,
                false,
                None,
            );
        }
    };
    bytes.push(b'\n');
    let timeout = Duration::from_millis(endpoint.timeout_ms);
    let socket = match TcpStream::connect_timeout(&endpoint.address, timeout) {
        Ok(stream) => stream,
        Err(_) => {
            return local_error(
                Some(request_id),
                "service_unavailable",
                "unavailable",
                Some("management API is offline or unreachable"),
                true,
                Some(json!({
                    "nodeId": endpoint.config.node_id,
                    "role": endpoint.config.role,
                    "address": endpoint.address.to_string(),
                })),
            );
        }
    };
    let _ = socket.set_read_timeout(Some(timeout));
    let _ = socket.set_write_timeout(Some(timeout));
    let mut stream: Box<dyn Connection> = if let Some((ca, server_name)) = &endpoint.tls {
        let connection = match crate::transport::client_config(ca, None, None).and_then(|config| {
            let name = crate::transport::server_name(server_name)?;
            ClientConnection::new(Arc::new(config), name).map_err(|_| "invalid TLS client")
        }) {
            Ok(connection) => connection,
            Err(_) => {
                return local_error(
                    Some(request_id),
                    "tls_configuration_error",
                    "failed",
                    Some("management TLS configuration is invalid"),
                    false,
                    Some(json!({"nodeId": endpoint.config.node_id, "role": endpoint.config.role})),
                );
            }
        };
        Box::new(StreamOwned::new(connection, socket))
    } else {
        Box::new(socket)
    };
    if stream
        .write_all(&bytes)
        .and_then(|_| stream.flush())
        .is_err()
    {
        return local_error(
            Some(request_id),
            "service_unavailable",
            "unavailable",
            Some("management API connection closed while writing"),
            true,
            Some(json!({"nodeId": endpoint.config.node_id, "role": endpoint.config.role})),
        );
    }
    let mut response = Vec::new();
    let mut limited = stream.take(MAX_RESPONSE_BYTES as u64 + 1);
    match limited.read_to_end(&mut response) {
        Ok(0) => {
            return local_error(
                Some(request_id),
                "service_unavailable",
                "unavailable",
                Some("management API closed without a response"),
                true,
                Some(json!({"nodeId": endpoint.config.node_id, "role": endpoint.config.role})),
            );
        }
        Ok(_) if response.len() > MAX_RESPONSE_BYTES => {
            return local_error(
                Some(request_id),
                "response_too_large",
                "failed",
                Some("management response exceeded the client bound"),
                false,
                None,
            );
        }
        Ok(_) => {}
        Err(_) => {
            return local_error(
                Some(request_id),
                "timeout",
                "unavailable",
                Some("management API did not answer before the timeout"),
                true,
                Some(json!({"nodeId": endpoint.config.node_id, "role": endpoint.config.role})),
            );
        }
    }
    let Ok(value) = serde_json::from_slice::<Value>(&response) else {
        return local_error(
            Some(request_id),
            "invalid_response",
            "failed",
            Some("management API returned invalid JSON"),
            false,
            None,
        );
    };
    if value.get("ok").and_then(Value::as_bool).is_none() || value["apiVersion"] != "v1" {
        return local_error(
            Some(request_id),
            "invalid_response",
            "failed",
            Some("management response does not match API v1"),
            false,
            None,
        );
    }
    value
}

fn parse_options(
    args: &[String],
    allowed: &[(&str, bool)],
) -> Result<BTreeMap<String, Vec<String>>, CliError> {
    let mut options: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        let Some((name, takes_value)) = allowed.iter().find(|(name, _)| *name == arg) else {
            return Err(CliError::invalid(
                "invalid_command",
                format!("unexpected argument '{arg}'"),
            ));
        };
        if *takes_value {
            index += 1;
            let value = args.get(index).ok_or_else(|| {
                CliError::invalid("missing_option_value", format!("{arg} requires a value"))
            })?;
            options
                .entry((*name).to_owned())
                .or_default()
                .push(value.clone());
        } else {
            options
                .entry((*name).to_owned())
                .or_default()
                .push(String::new());
        }
        index += 1;
    }
    Ok(options)
}

fn one_option(
    options: &BTreeMap<String, Vec<String>>,
    name: &str,
) -> Result<Option<String>, CliError> {
    match options.get(name).map(Vec::as_slice) {
        None => Ok(None),
        Some([value]) => Ok(Some(value.clone())),
        Some(_) => Err(CliError::invalid(
            "duplicate_option",
            format!("{name} may appear only once"),
        )),
    }
}

fn parse_limit_option(options: &BTreeMap<String, Vec<String>>) -> Result<Option<u32>, CliError> {
    match one_option(options, "--limit")? {
        None => Ok(None),
        Some(text) => text
            .parse::<u32>()
            .map(Some)
            .map_err(|_| CliError::invalid("invalid_limit", "--limit must be a positive integer")),
    }
}

fn filter_option(
    options: &BTreeMap<String, Vec<String>>,
) -> Result<BTreeMap<String, String>, CliError> {
    let mut filter = BTreeMap::new();
    for pair in options.get("--filter").into_iter().flatten() {
        let Some((key, value)) = pair.split_once('=') else {
            return Err(CliError::invalid(
                "invalid_filter",
                "--filter expects key=value",
            ));
        };
        if key.is_empty() || filter.insert(key.to_owned(), value.to_owned()).is_some() {
            return Err(CliError::invalid(
                "invalid_filter",
                "--filter keys must be unique",
            ));
        }
    }
    Ok(filter)
}

fn read_stdin_json() -> Result<Value, CliError> {
    let mut bytes = Vec::new();
    io::stdin()
        .take(MAX_STDIN_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| CliError::invalid("stdin_error", "cannot read standard input"))?;
    if bytes.len() > MAX_STDIN_BYTES {
        return Err(CliError::invalid(
            "input_too_large",
            "standard input exceeds 64 KiB",
        ));
    }
    if bytes.iter().all(|byte| byte.is_ascii_whitespace()) {
        return Ok(json!({}));
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| CliError::invalid("invalid_input", "standard input must be one JSON value"))
}

fn invoke_params(
    operation: &str,
    request_id: Option<&str>,
    dry_run: bool,
    confirm: Option<&str>,
    input: Value,
) -> Value {
    let mut params = serde_json::Map::new();
    params.insert("operation".into(), json!(operation));
    if let Some(request_id) = request_id {
        params.insert("requestId".into(), json!(request_id));
    }
    if dry_run {
        params.insert("dryRun".into(), json!(true));
    }
    if let Some(confirm) = confirm {
        params.insert("confirm".into(), json!(confirm));
    }
    params.insert("input".into(), input);
    Value::Object(params)
}

fn run_inner(args: Vec<String>) -> Result<Value, Value> {
    let (globals, rest) = parse_globals(args).map_err(|error| error.response(Some("cli")))?;
    if rest.is_empty() || rest[0] == "--help" || rest[0] == "-h" || rest[0] == "help" {
        print!("{HELP}");
        return Err(Value::Null);
    }
    if rest[0] == "--version" {
        return Ok(
            json!({"apiVersion":"v1","ok":true,"result":{"name":"flowra","version":env!("CARGO_PKG_VERSION")}}),
        );
    }
    let command = rest[0].as_str();
    let tail = &rest[1..];
    let send_simple = |kind: &str, params: Value, request_id: &str| -> Value {
        match load_endpoint(&globals) {
            Ok(endpoint) => send(&endpoint, kind, request_id, params),
            Err(error) => error.response(Some(request_id)),
        }
    };
    match command {
        "capabilities" => {
            let request_id = random_id("req");
            match tail {
                [] => Ok(send_simple("capabilities", json!({}), &request_id)),
                [describe, id] if describe == "describe" => Ok(send_simple(
                    "capabilities",
                    json!({"operationId": id}),
                    &request_id,
                )),
                _ => Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra capabilities [describe OPERATION_ID]",
                )
                .response(Some(&request_id))),
            }
        }
        "resources" => {
            let request_id = random_id("req");
            match tail.first().map(String::as_str) {
                Some("list") => {
                    let Some(resource_type) = tail.get(1) else {
                        return Err(CliError::invalid(
                            "invalid_command",
                            "resources list requires RESOURCE_TYPE",
                        )
                        .response(Some(&request_id)));
                    };
                    let options = parse_options(
                        &tail[2..],
                        &[("--cursor", true), ("--limit", true), ("--filter", true)],
                    )
                    .map_err(|error| error.response(Some(&request_id)))?;
                    let params = json!({
                        "resourceType": resource_type,
                        "cursor": one_option(&options, "--cursor").map_err(|e| e.response(Some(&request_id)))?,
                        "limit": parse_limit_option(&options).map_err(|e| e.response(Some(&request_id)))?,
                        "filter": filter_option(&options).map_err(|e| e.response(Some(&request_id)))?,
                    });
                    Ok(send_simple("resources.list", params, &request_id))
                }
                Some("get") => {
                    let (Some(resource_type), Some(id)) = (tail.get(1), tail.get(2)) else {
                        return Err(CliError::invalid(
                            "invalid_command",
                            "resources get requires RESOURCE_TYPE RESOURCE_ID",
                        )
                        .response(Some(&request_id)));
                    };
                    if tail.len() != 3 {
                        return Err(CliError::invalid(
                            "invalid_command",
                            "unexpected resources get arguments",
                        )
                        .response(Some(&request_id)));
                    }
                    Ok(send_simple(
                        "resources.get",
                        json!({"resourceType": resource_type, "id": id}),
                        &request_id,
                    ))
                }
                _ => Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra resources list|get ...",
                )
                .response(Some(&request_id))),
            }
        }
        "invoke" => {
            let Some(operation) = tail.first() else {
                return Err(
                    CliError::invalid("invalid_command", "invoke requires OPERATION_ID")
                        .response(Some("cli")),
                );
            };
            let options = parse_options(
                &tail[1..],
                &[
                    ("--dry-run", false),
                    ("--request-id", true),
                    ("--confirm", true),
                ],
            )
            .map_err(|error| error.response(Some(operation)))?;
            let request_id =
                one_option(&options, "--request-id").map_err(|e| e.response(Some(operation)))?;
            if let Some(request_id) = &request_id
                && !valid_request_id(request_id)
            {
                return Err(CliError::invalid(
                    "invalid_request_id",
                    "request id must be 1-128 safe ASCII characters",
                )
                .response(Some(operation)));
            }
            let confirm =
                one_option(&options, "--confirm").map_err(|e| e.response(Some(operation)))?;
            if let Some(confirm) = &confirm
                && (confirm.is_empty() || confirm.len() > 256)
            {
                return Err(CliError::invalid(
                    "invalid_confirmation",
                    "confirmation token is invalid",
                )
                .response(Some(operation)));
            }
            let input = read_stdin_json().map_err(|error| error.response(Some(operation)))?;
            let dry_run = options.contains_key("--dry-run");
            let correlation = request_id.clone().unwrap_or_else(|| random_id("req"));
            let endpoint =
                load_endpoint(&globals).map_err(|error| error.response(Some(&correlation)))?;
            let params = invoke_params(
                operation,
                request_id.as_deref(),
                dry_run,
                confirm.as_deref(),
                input,
            );
            Ok(send(&endpoint, "invoke", &correlation, params))
        }
        "operations" => {
            let request_id = random_id("req");
            match tail {
                [status, id] if status == "status" => Ok(send_simple(
                    "operations.status",
                    json!({"executionId": id}),
                    &request_id,
                )),
                _ => Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra operations status EXECUTION_ID",
                )
                .response(Some(&request_id))),
            }
        }
        "events" => {
            let request_id = random_id("req");
            if tail.first().map(String::as_str) == Some("search") {
                let options = parse_options(
                    &tail[1..],
                    &[("--page", true), ("--limit", true), ("--filter", true)],
                )
                .map_err(|error| error.response(Some(&request_id)))?;
                let filter = filter_option(&options).map_err(|e| e.response(Some(&request_id)))?;
                let mut input = serde_json::Map::new();
                for (key, value) in &filter {
                    let numeric = matches!(key.as_str(), "from" | "to" | "page" | "limit")
                        .then(|| value.parse::<u64>().ok())
                        .flatten();
                    input.insert(
                        key.clone(),
                        numeric.map_or_else(|| json!(value), |number| json!(number)),
                    );
                }
                if let Some(page) =
                    one_option(&options, "--page").map_err(|e| e.response(Some(&request_id)))?
                {
                    let page = page.parse::<u64>().map_err(|_| {
                        CliError::invalid("invalid_page", "--page expects a positive integer")
                            .response(Some(&request_id))
                    })?;
                    input.insert("page".into(), json!(page));
                }
                if let Some(limit) =
                    parse_limit_option(&options).map_err(|e| e.response(Some(&request_id)))?
                {
                    input.insert("limit".into(), json!(limit));
                }
                let endpoint =
                    load_endpoint(&globals).map_err(|error| error.response(Some(&request_id)))?;
                return Ok(send(
                    &endpoint,
                    "invoke",
                    &request_id,
                    invoke_params("events.search", None, false, None, Value::Object(input)),
                ));
            }
            if tail.first().map(String::as_str) != Some("list") {
                return Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra events list [options] | events search [--filter key=value]... [--page N] [--limit N]",
                )
                .response(Some(&request_id)));
            }
            let options = parse_options(
                &tail[1..],
                &[("--cursor", true), ("--limit", true), ("--filter", true)],
            )
            .map_err(|error| error.response(Some(&request_id)))?;
            let params = json!({
                "cursor": one_option(&options, "--cursor").map_err(|e| e.response(Some(&request_id)))?,
                "limit": parse_limit_option(&options).map_err(|e| e.response(Some(&request_id)))?,
                "filter": filter_option(&options).map_err(|e| e.response(Some(&request_id)))?,
            });
            Ok(send_simple("events.list", params, &request_id))
        }
        "plugins" => {
            let request_id = random_id("req");
            match tail {
                [list, rest @ ..] if list == "list" => {
                    let options = parse_options(
                        rest,
                        &[("--cursor", true), ("--limit", true), ("--filter", true)],
                    )
                    .map_err(|error| error.response(Some(&request_id)))?;
                    let params = json!({
                        "resourceType":"plugin",
                        "cursor": one_option(&options, "--cursor").map_err(|e| e.response(Some(&request_id)))?,
                        "limit": parse_limit_option(&options).map_err(|e| e.response(Some(&request_id)))?,
                        "filter": filter_option(&options).map_err(|e| e.response(Some(&request_id)))?,
                    });
                    Ok(send_simple("resources.list", params, &request_id))
                }
                [show, id] if show == "show" => Ok(send_simple(
                    "resources.get",
                    json!({"resourceType":"plugin","id":id}),
                    &request_id,
                )),
                _ => Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra plugins list|show ID@VERSION",
                )
                .response(Some(&request_id))),
            }
        }
        "jobs" => {
            let request_id = random_id("req");
            match tail.first().map(String::as_str) {
                Some("validate") => {
                    if tail.len() != 1 {
                        return Err(CliError::invalid(
                            "invalid_command",
                            "usage: flowra jobs validate < job.json",
                        )
                        .response(Some(&request_id)));
                    }
                    let input =
                        read_stdin_json().map_err(|error| error.response(Some(&request_id)))?;
                    let endpoint = load_endpoint(&globals)
                        .map_err(|error| error.response(Some(&request_id)))?;
                    Ok(send(
                        &endpoint,
                        "invoke",
                        &request_id,
                        invoke_params("jobs.validate", None, false, None, input),
                    ))
                }
                Some("submit") => {
                    let options = parse_options(&tail[1..], &[("--request-id", true)])
                        .map_err(|error| error.response(Some(&request_id)))?;
                    let Some(request_id) = one_option(&options, "--request-id")
                        .map_err(|e| e.response(Some("cli")))?
                    else {
                        return Err(CliError::invalid(
                            "request_id_required",
                            "jobs submit requires --request-id",
                        )
                        .response(Some("cli")));
                    };
                    if !valid_request_id(&request_id) {
                        return Err(CliError::invalid(
                            "invalid_request_id",
                            "request id must be 1-128 safe ASCII characters",
                        )
                        .response(Some("cli")));
                    }
                    let input =
                        read_stdin_json().map_err(|error| error.response(Some(&request_id)))?;
                    let endpoint = load_endpoint(&globals)
                        .map_err(|error| error.response(Some(&request_id)))?;
                    Ok(send(
                        &endpoint,
                        "invoke",
                        &request_id,
                        invoke_params("jobs.submit", Some(&request_id), false, None, input),
                    ))
                }
                _ => Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra jobs validate|submit ...",
                )
                .response(Some(&request_id))),
            }
        }
        "runs" => {
            let request_id = random_id("req");
            let Some(action) = tail.first().map(String::as_str) else {
                return Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra runs status|cancel --run-id ID",
                )
                .response(Some(&request_id)));
            };
            let allowed: &[(&str, bool)] = match action {
                "status" => &[("--run-id", true)],
                "cancel" => &[("--run-id", true), ("--request-id", true)],
                _ => {
                    return Err(CliError::invalid(
                        "invalid_command",
                        "usage: flowra runs status|cancel --run-id ID",
                    )
                    .response(Some(&request_id)));
                }
            };
            let options = parse_options(&tail[1..], allowed)
                .map_err(|error| error.response(Some(&request_id)))?;
            let Some(run_id) =
                one_option(&options, "--run-id").map_err(|e| e.response(Some(&request_id)))?
            else {
                return Err(
                    CliError::invalid("missing_run_id", "runs command requires --run-id")
                        .response(Some(&request_id)),
                );
            };
            let explicit =
                one_option(&options, "--request-id").map_err(|e| e.response(Some(&request_id)))?;
            if action == "cancel" {
                let Some(request_id) = explicit else {
                    return Err(CliError::invalid(
                        "request_id_required",
                        "runs cancel requires --request-id",
                    )
                    .response(Some(&request_id)));
                };
                if !valid_request_id(&request_id) {
                    return Err(CliError::invalid(
                        "invalid_request_id",
                        "request id must be 1-128 safe ASCII characters",
                    )
                    .response(Some("cli")));
                }
                let endpoint =
                    load_endpoint(&globals).map_err(|error| error.response(Some(&request_id)))?;
                Ok(send(
                    &endpoint,
                    "invoke",
                    &request_id,
                    invoke_params(
                        "jobs.cancel",
                        Some(&request_id),
                        false,
                        None,
                        json!({"runId": run_id}),
                    ),
                ))
            } else {
                let correlation = explicit.unwrap_or_else(|| random_id("req"));
                let endpoint =
                    load_endpoint(&globals).map_err(|error| error.response(Some(&correlation)))?;
                Ok(send(
                    &endpoint,
                    "invoke",
                    &correlation,
                    invoke_params("runs.status", None, false, None, json!({"runId": run_id})),
                ))
            }
        }
        "config" => {
            if tail != ["validate"] {
                return Err(CliError::invalid(
                    "invalid_command",
                    "usage: flowra config validate [--json]",
                )
                .response(Some("cli")));
            }
            let (peek, base) =
                load_client_config(&globals.config).map_err(|error| error.response(Some("cli")))?;
            let mut validated = crate::config::Config::load(peek.role, Some(&globals.config))
                .map_err(|reason| {
                    CliError::invalid("invalid_config", reason).response(Some("cli"))
                })?;
            let details = json!({
                "path": globals.config,
                "role": peek.role,
                "nodeId": peek.node_id,
                "controlConfigured": validated.control.is_some(),
                "managementConfigured": validated.management.is_some(),
            });
            if let Some(settings) = validated.management.take() {
                settings.load_tokens(&base).map_err(|reason| {
                    CliError::invalid("invalid_config", reason).response(Some("cli"))
                })?;
            }
            Ok(
                json!({"apiVersion":"v1","requestId":"cli","ok":true,"result":{"valid":true,"config":details}}),
            )
        }
        other => Err(
            CliError::invalid("invalid_command", format!("unknown command '{other}'"))
                .response(Some("cli")),
        ),
    }
}

pub(crate) fn run() -> ExitCode {
    let args: Vec<String> = match std::env::args_os()
        .skip(1)
        .map(|arg| arg.into_string())
        .collect()
    {
        Ok(args) => args,
        Err(_) => {
            return emit(&local_error(
                None,
                "invalid_input",
                "invalid",
                Some("arguments must be valid UTF-8"),
                false,
                None,
            ));
        }
    };
    if args.iter().any(|arg| arg == "--help" || arg == "-h") && args.len() <= 2 {
        print!("{HELP}");
        return ExitCode::SUCCESS;
    }
    if args.first().map(String::as_str) == Some("security") {
        return flowra_security::cli::run_from_args(args.into_iter().skip(1));
    }
    match run_inner(args) {
        Ok(value) => emit(&value),
        Err(Value::Null) => ExitCode::SUCCESS,
        Err(value) => emit(&value),
    }
}
