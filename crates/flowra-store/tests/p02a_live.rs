//! Live P02a adapter verification against real external services.
//!
//! These tests are ignored by default because they require a disposable
//! PostgreSQL database and a real S3-compatible endpoint (the repository
//! script `scripts/test_p02a_storage.py` provisions both). Run explicitly:
//!
//! ```text
//! FLOWRA_P02A_PG_HOST=... FLOWRA_P02A_PG_PORT=... ... \
//!   cargo test -p flowra-store --test p02a_live -- --ignored --test-threads=1
//! ```
//!
//! Missing environment variables fail with an explicit message; the tests
//! never report success by skipping a scenario.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flowra_store::{
    AuditEvent, CacheConfig, CachedObjectStore, CommitDecisionInput, CommitDecisionKind,
    IdempotencyBegin, METADATA_LATEST_SCHEMA, NewJob, NewPlan, NewSyncTask, ObjectKind,
    ObjectRefInput, ObjectStore, PgConfig, PgMetadataStore, PgSslMode, PutStatus, RetryPolicy,
    S3Config, S3ObjectStore, StoreError, canonical_json_sha256_hex, object_key, sha256_hex,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

static NONCE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_suffix() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{}_{}",
        millis,
        NONCE_COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

fn require_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| {
        panic!(
            "{name} is required for live P02a tests; run scripts/test_p02a_storage.py or provide the FLOWRA_P02A_* environment"
        )
    })
}

fn pg_base_config() -> PgConfig {
    let host = require_env("FLOWRA_P02A_PG_HOST");
    let port: u16 = require_env("FLOWRA_P02A_PG_PORT")
        .parse()
        .expect("FLOWRA_P02A_PG_PORT must be a port number");
    let user = require_env("FLOWRA_P02A_PG_USER");
    let password = require_env("FLOWRA_P02A_PG_PASSWORD");
    let dbname = std::env::var("FLOWRA_P02A_PG_DB").unwrap_or_else(|_| "postgres".to_string());
    let mut config = PgConfig::new(host, port, user, password, dbname);
    match std::env::var("FLOWRA_P02A_PG_SSLMODE").as_deref() {
        Ok("verify-full") => {
            config.ssl_mode = PgSslMode::VerifyFull;
            config.ca_cert_pem = std::env::var("FLOWRA_P02A_PG_CA_CERT").ok();
        }
        Ok("disable") | Err(_) => config.ssl_mode = PgSslMode::Disable,
        Ok(other) => panic!("unsupported FLOWRA_P02A_PG_SSLMODE={other}"),
    }
    config
}

fn s3_signing_config(endpoint: &str) -> S3Config {
    let region = std::env::var("FLOWRA_P02A_S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let bucket = require_env("FLOWRA_P02A_S3_BUCKET");
    let access_key = require_env("FLOWRA_P02A_S3_ACCESS_KEY");
    let secret_key = require_env("FLOWRA_P02A_S3_SECRET_KEY");
    let mut config = S3Config::new(endpoint, region, bucket, access_key, secret_key);
    config.allow_insecure_http = endpoint.starts_with("http://");
    config.prefix = std::env::var("FLOWRA_P02A_S3_PREFIX")
        .ok()
        .filter(|value| !value.is_empty());
    config.max_object_bytes = 64 * 1024 * 1024;
    config.multipart_threshold = 8 * 1024 * 1024;
    config.part_size = 8 * 1024 * 1024;
    config.request_timeout_ms = 30_000;
    config.retry = RetryPolicy {
        max_attempts: 4,
        base_delay_ms: 20,
        max_delay_ms: 200,
    };
    config
}

fn s3_config() -> S3Config {
    let endpoint = require_env("FLOWRA_P02A_S3_ENDPOINT");
    s3_signing_config(&endpoint)
}

// ---------------------------------------------------------------------------
// Fault-injecting HTTP reverse proxy in front of the real S3 service.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Fault {
    Respond(u16),
    DropBeforeForward,
    DropAfterForward,
    CorruptBodyByte,
    TruncateBody,
    RewriteHeader { name: String, value: String },
}

impl Fault {
    fn label(&self) -> &'static str {
        match self {
            Fault::Respond(_) => "respond",
            Fault::DropBeforeForward => "drop-before-forward",
            Fault::DropAfterForward => "drop-after-forward",
            Fault::CorruptBodyByte => "corrupt-body-byte",
            Fault::TruncateBody => "truncate-body",
            Fault::RewriteHeader { .. } => "rewrite-header",
        }
    }
}

#[derive(Debug, Clone)]
struct Rule {
    method: Option<String>,
    path_contains: Option<String>,
    query_contains: Option<String>,
    remaining: usize,
    fault: Fault,
    fired: usize,
}

impl Rule {
    fn new(fault: Fault) -> Self {
        Self {
            method: None,
            path_contains: None,
            query_contains: None,
            remaining: 1,
            fault,
            fired: 0,
        }
    }

    fn method(mut self, method: &str) -> Self {
        self.method = Some(method.to_string());
        self
    }

    fn path_contains(mut self, needle: &str) -> Self {
        self.path_contains = Some(needle.to_string());
        self
    }

    fn query_contains(mut self, needle: &str) -> Self {
        self.query_contains = Some(needle.to_string());
        self
    }

    fn times(mut self, remaining: usize) -> Self {
        self.remaining = remaining;
        self
    }

    fn matches(&self, method: &str, path: &str, query: &str) -> bool {
        self.method
            .as_deref()
            .is_none_or(|expected| expected == method)
            && self
                .path_contains
                .as_deref()
                .is_none_or(|needle| path.contains(needle))
            && self
                .query_contains
                .as_deref()
                .is_none_or(|needle| query.contains(needle))
    }
}

#[derive(Debug, Clone)]
struct LogEntry {
    method: String,
    path: String,
    query: String,
    status: Option<u16>,
    fault: Option<&'static str>,
}

struct ProxyState {
    backend: SocketAddr,
    rules: Vec<Rule>,
    log: Vec<LogEntry>,
}

struct FaultProxy {
    addr: SocketAddr,
    state: Arc<Mutex<ProxyState>>,
    task: JoinHandle<()>,
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FaultProxy {
    async fn start() -> Self {
        let endpoint = require_env("FLOWRA_P02A_S3_ENDPOINT");
        let url = reqwest::Url::parse(&endpoint).expect("FLOWRA_P02A_S3_ENDPOINT must be a URL");
        let host = url.host_str().expect("endpoint host").to_string();
        let port = url.port_or_known_default().expect("endpoint port");
        let backend = tokio::net::lookup_host((host.as_str(), port))
            .await
            .expect("resolve backend")
            .next()
            .expect("backend address");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let addr = listener.local_addr().expect("proxy address");
        let state = Arc::new(Mutex::new(ProxyState {
            backend,
            rules: Vec::new(),
            log: Vec::new(),
        }));
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let connection_state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    let _ = handle_proxy_connection(stream, connection_state).await;
                });
            }
        });
        Self { addr, state, task }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn add_rule(&self, rule: Rule) -> usize {
        let mut state = self.state.lock().unwrap();
        state.rules.push(rule);
        state.rules.len() - 1
    }

    fn fired(&self, index: usize) -> usize {
        self.state.lock().unwrap().rules[index].fired
    }

    fn log(&self) -> Vec<LogEntry> {
        self.state.lock().unwrap().log.clone()
    }
}

fn find_header_end(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

fn header_value(head: &str, name: &str) -> Option<String> {
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

fn replace_header(head: &str, name: &str, value: &str) -> String {
    let mut replaced = false;
    let mut lines: Vec<String> = Vec::new();
    for line in head.split("\r\n") {
        if !replaced
            && let Some((key, _)) = line.split_once(':')
            && key.trim().eq_ignore_ascii_case(name)
        {
            replaced = true;
            lines.push(format!("{}: {}", key.trim(), value));
            continue;
        }
        lines.push(line.to_string());
    }
    if !replaced {
        lines.push(format!("{name}: {value}"));
    }
    lines.join("\r\n")
}

async fn handle_proxy_connection(
    mut client: TcpStream,
    state: Arc<Mutex<ProxyState>>,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(position) = find_header_end(&buffer) {
            break position + 4;
        }
        let read = client.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > 2 * 1024 * 1024 {
            return Ok(());
        }
    };
    let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
    let content_length: usize = header_value(&head, "content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let total_length = head_end + content_length;
    while buffer.len() < total_length {
        let read = client.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > 80 * 1024 * 1024 {
            return Ok(());
        }
    }
    let body = buffer[head_end..total_length].to_vec();
    let request_line = head.lines().next().unwrap_or_default();
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts.next().unwrap_or_default().to_string();
    let target = request_parts.next().unwrap_or_default();
    let (path, query) = target
        .split_once('?')
        .map(|(path, query)| (path.to_string(), query.to_string()))
        .unwrap_or_else(|| (target.to_string(), String::new()));

    let action = {
        let mut guard = state.lock().unwrap();
        let mut selected: Option<(Fault, &'static str)> = None;
        for rule in guard.rules.iter_mut() {
            if !rule.matches(&method, &path, &query) {
                continue;
            }
            if rule.remaining == 0 {
                continue;
            }
            rule.remaining -= 1;
            rule.fired += 1;
            selected = Some((rule.fault.clone(), rule.fault.label()));
            break;
        }
        let backend = guard.backend;
        drop(guard);
        (selected, backend)
    };
    let (fault, backend) = action;

    if let Some((Fault::Respond(status), label)) = &fault {
        state.lock().unwrap().log.push(LogEntry {
            method,
            path,
            query,
            status: Some(*status),
            fault: Some(label),
        });
        let reason = if *status == 503 {
            "Service Unavailable"
        } else if *status == 500 {
            "Internal Server Error"
        } else {
            "Injected Failure"
        };
        client
            .write_all(
                format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await?;
        let _ = client.shutdown().await;
        return Ok(());
    }
    if let Some((Fault::DropBeforeForward, label)) = &fault {
        state.lock().unwrap().log.push(LogEntry {
            method,
            path,
            query,
            status: None,
            fault: Some(label),
        });
        drop(client);
        return Ok(());
    }

    let mut backend_stream = match TcpStream::connect(backend).await {
        Ok(stream) => stream,
        Err(error) => {
            state.lock().unwrap().log.push(LogEntry {
                method,
                path,
                query,
                status: None,
                fault: fault.as_ref().map(|(fault, _)| fault.label()),
            });
            let _ = client
                .write_all(
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            return Err(error);
        }
    };
    let head_without_terminator = head.strip_suffix("\r\n\r\n").unwrap_or(&head);
    let forwarded_head = format!("{head_without_terminator}\r\nConnection: close\r\n\r\n");
    backend_stream.write_all(forwarded_head.as_bytes()).await?;
    backend_stream.write_all(&body).await?;
    backend_stream.flush().await?;
    let mut response = Vec::new();
    backend_stream.read_to_end(&mut response).await?;
    let response_text = String::from_utf8_lossy(&response);
    let status = response_text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok());
    let label = fault.as_ref().map(|(fault, _)| fault.label());

    if let Some((Fault::DropAfterForward, _)) = &fault {
        state.lock().unwrap().log.push(LogEntry {
            method,
            path,
            query,
            status,
            fault: label,
        });
        drop(client);
        return Ok(());
    }
    if let Some((fault, _)) = &fault
        && let Some(position) = find_header_end(&response)
    {
        let mut response_head = String::from_utf8_lossy(&response[..position]).to_string();
        let mut response_body = response[position + 4..].to_vec();
        match fault {
            Fault::CorruptBodyByte => {
                if let Some(last) = response_body.last_mut() {
                    *last ^= 0xFF;
                }
            }
            Fault::TruncateBody => {
                if response_body.pop().is_some() {
                    let new_length = response_body.len();
                    if header_value(&response_head, "content-length").is_some() {
                        response_head = replace_header(
                            &response_head,
                            "content-length",
                            &new_length.to_string(),
                        );
                    }
                }
            }
            Fault::RewriteHeader { name, value } => {
                response_head = replace_header(&response_head, name, value);
            }
            _ => {}
        }
        response = response_head.into_bytes();
        response.extend_from_slice(b"\r\n\r\n");
        response.extend_from_slice(&response_body);
    }
    state.lock().unwrap().log.push(LogEntry {
        method,
        path,
        query,
        status,
        fault: label,
    });
    client.write_all(&response).await?;
    client.flush().await?;
    let _ = client.shutdown().await;
    Ok(())
}

// ---------------------------------------------------------------------------
// Disposable PostgreSQL databases.
// ---------------------------------------------------------------------------

struct RawPg {
    client: tokio_postgres::Client,
    task: JoinHandle<()>,
}

impl Drop for RawPg {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RawPg {
    async fn open(config: &PgConfig) -> Self {
        assert_eq!(
            config.ssl_mode,
            PgSslMode::Disable,
            "the live test admin helper expects FLOWRA_P02A_PG_SSLMODE=disable"
        );
        let mut pg = tokio_postgres::Config::new();
        pg.host(&config.host)
            .port(config.port)
            .user(&config.user)
            .password(&config.password)
            .dbname(&config.dbname);
        let (client, connection) = pg
            .connect(tokio_postgres::NoTls)
            .await
            .expect("connect admin PG");
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        Self { client, task }
    }
}

struct TestDatabase {
    admin: PgConfig,
    config: PgConfig,
    name: String,
}

impl TestDatabase {
    async fn create(label: &str) -> Self {
        let admin = pg_base_config();
        let raw = RawPg::open(&admin).await;
        let mut name = format!("flowra_p02a_{label}_{}", unique_suffix());
        name.truncate(60);
        raw.client
            .batch_execute(&format!("CREATE DATABASE \"{name}\""))
            .await
            .expect("create isolated test database");
        let mut config = admin.clone();
        config.dbname = name.clone();
        Self {
            admin,
            config,
            name,
        }
    }

    async fn drop_database(self) {
        let raw = RawPg::open(&self.admin).await;
        let _ = raw
            .client
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
                self.name
            ))
            .await;
    }
}

async fn open_migrated(config: &PgConfig) -> PgMetadataStore {
    let mut store = PgMetadataStore::connect(config)
        .await
        .expect("connect metadata store");
    let version = store
        .migrate_to(METADATA_LATEST_SCHEMA)
        .await
        .expect("migrate metadata store");
    assert_eq!(version, METADATA_LATEST_SCHEMA);
    store
}

fn sample_audit(action: &str) -> AuditEvent {
    AuditEvent {
        actor: "user:test-operator".to_string(),
        action: action.to_string(),
        resource: "flowra-store:p02a".to_string(),
        outcome: "success".to_string(),
        correlation_id: Some("p02a-correlation".to_string()),
        details: json!({"test": action}),
    }
}

fn deterministic_payload(seed: &str, size: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(size);
    let mut block = 0u64;
    while bytes.len() < size {
        let digest = sha256_hex(format!("{seed}:{block}").as_bytes());
        bytes.extend_from_slice(digest.as_bytes());
        block += 1;
    }
    bytes.truncate(size);
    bytes
}

fn unique_payload(label: &str, size: usize) -> Vec<u8> {
    deterministic_payload(&format!("{label}:{}", unique_suffix()), size)
}

// ---------------------------------------------------------------------------
// S3-compatible immutable object store.
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_S3_* services"]
async fn s3_objects_are_content_addressed_idempotent_and_verified() {
    let store = S3ObjectStore::new(s3_config()).expect("construct S3 object store");
    let small = unique_payload("s3-small", 4096);
    let digest = sha256_hex(&small);
    let key = object_key(
        store.config().prefix.as_deref(),
        ObjectKind::Snapshot,
        &digest,
    )
    .unwrap();
    assert!(key.contains("/flowra/objects/v1/snapshot/"));
    assert!(key.ends_with(&digest));

    let created = store.put(ObjectKind::Snapshot, &small).await.unwrap();
    assert_eq!(created.status, PutStatus::Created);
    assert_eq!(created.info.digest, digest);
    assert_eq!(created.info.size, small.len() as u64);
    assert_eq!(created.info.kind, ObjectKind::Snapshot);
    assert_eq!(created.info.schema_version, 1);

    let duplicate = store.put(ObjectKind::Snapshot, &small).await.unwrap();
    assert_eq!(duplicate.status, PutStatus::AlreadyPresent);
    assert_eq!(duplicate.info, created.info);
    assert_eq!(
        store.get(ObjectKind::Snapshot, &digest).await.unwrap(),
        small
    );
    let head = store
        .head(ObjectKind::Snapshot, &digest)
        .await
        .unwrap()
        .expect("head after put");
    assert_eq!(head, created.info);

    // The same bytes under another logical kind live at a distinct address.
    let other_kind = store.put(ObjectKind::Checkpoint, &small).await.unwrap();
    assert_eq!(other_kind.status, PutStatus::Created);
    assert_eq!(
        store.get(ObjectKind::Checkpoint, &digest).await.unwrap(),
        small
    );
    // Wrong kind for an existing digest is reported as missing, not as data.
    assert!(matches!(
        store.get(ObjectKind::LogShard, &digest).await,
        Err(StoreError::NotFound(_))
    ));

    // Above the multipart threshold: multiple parts, duplicate verification
    // through the preflight path, and byte-exact read-back.
    let large = unique_payload("s3-large", 11 * 1024 * 1024 + 17);
    let large_digest = sha256_hex(&large);
    let large_created = store.put(ObjectKind::Snapshot, &large).await.unwrap();
    assert_eq!(large_created.status, PutStatus::Created);
    assert_eq!(large_created.info.size, large.len() as u64);
    let large_duplicate = store.put(ObjectKind::Snapshot, &large).await.unwrap();
    assert_eq!(large_duplicate.status, PutStatus::AlreadyPresent);
    assert_eq!(
        store
            .get(ObjectKind::Snapshot, &large_digest)
            .await
            .unwrap(),
        large
    );

    // Concurrent duplicate writers: the conditional create lets exactly one
    // request create the object; the loser verifies and reports duplicate.
    let race_bytes = unique_payload("s3-race", 2048);
    let race_digest = sha256_hex(&race_bytes);
    let store = Arc::new(store);
    let (left, right) = tokio::join!(
        store.put(ObjectKind::PluginPackage, &race_bytes),
        store.put(ObjectKind::PluginPackage, &race_bytes)
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert!(left.info.digest == race_digest && right.info.digest == race_digest);
    let statuses = [left.status.clone(), right.status.clone()];
    let created_count = statuses
        .iter()
        .filter(|status| **status == PutStatus::Created)
        .count();
    let duplicate_count = statuses
        .iter()
        .filter(|status| **status == PutStatus::AlreadyPresent)
        .count();
    assert_eq!(
        (created_count, duplicate_count),
        (1, 1),
        "one writer creates and one observes the verified existing object"
    );
    assert_eq!(
        store
            .get(ObjectKind::PluginPackage, &race_digest)
            .await
            .unwrap(),
        race_bytes
    );

    let missing_digest = sha256_hex(unique_payload("s3-missing", 64).as_slice());
    assert!(matches!(
        store.get(ObjectKind::LogShard, &missing_digest).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(
        store
            .head(ObjectKind::LogShard, &missing_digest)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.get(ObjectKind::LogShard, "not-a-digest").await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store.head(ObjectKind::LogShard, &"A".repeat(64)).await,
        Err(StoreError::InvalidInput(_))
    ));
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_S3_* services"]
async fn s3_multipart_partial_failure_retries_and_aborts_without_publication() {
    for kind in ObjectKind::ALL {
        assert!(!kind.as_str().is_empty());
    }

    // Scenario 1: ambiguous/transient failures during a multipart upload.
    // Part 2's response is lost after the server stored it, then part 2 is
    // rejected once before forwarding, and the CompleteMultipartUpload
    // response is lost after the object became visible. Retries must make
    // the operation converge to one verified object.
    let proxy = FaultProxy::start().await;
    let mut config = s3_signing_config(&proxy.endpoint());
    config.multipart_threshold = 5 * 1024 * 1024;
    config.part_size = 5 * 1024 * 1024;
    config.retry = RetryPolicy {
        max_attempts: 5,
        base_delay_ms: 10,
        max_delay_ms: 40,
    };
    let store = S3ObjectStore::new(config.clone()).unwrap();
    let payload = unique_payload("multipart-retry", 11 * 1024 * 1024 + 123);
    let digest = sha256_hex(&payload);
    let lost_part = proxy.add_rule(
        Rule::new(Fault::DropAfterForward)
            .method("PUT")
            .query_contains("partNumber=2")
            .times(1),
    );
    let dropped_part = proxy.add_rule(
        Rule::new(Fault::DropBeforeForward)
            .method("PUT")
            .query_contains("partNumber=1")
            .times(1),
    );
    let rejected_part = proxy.add_rule(
        Rule::new(Fault::Respond(503))
            .method("PUT")
            .query_contains("partNumber=2")
            .times(1),
    );
    let lost_complete = proxy.add_rule(
        Rule::new(Fault::DropAfterForward)
            .method("POST")
            .query_contains("uploadId=")
            .times(1),
    );
    let outcome = store.put(ObjectKind::LogShard, &payload).await.unwrap();
    assert_eq!(outcome.info.digest, digest);
    assert_eq!(outcome.info.size, payload.len() as u64);
    assert_eq!(proxy.fired(lost_part), 1);
    assert_eq!(proxy.fired(dropped_part), 1);
    assert_eq!(proxy.fired(rejected_part), 1);
    assert_eq!(proxy.fired(lost_complete), 1);
    let log = proxy.log();
    assert_eq!(
        log.iter()
            .filter(|entry| entry.method == "PUT" && entry.query.contains("partNumber=2"))
            .count(),
        3,
        "part 2 required three attempts: lost response, 503, success"
    );
    assert_eq!(
        store.get(ObjectKind::LogShard, &digest).await.unwrap(),
        payload
    );
    let duplicate = store.put(ObjectKind::LogShard, &payload).await.unwrap();
    assert_eq!(duplicate.status, PutStatus::AlreadyPresent);

    // Scenario 2: a permanent part failure with retries exhausted must abort
    // the upload and never publish a partial object. A later retry succeeds.
    let abort_proxy = FaultProxy::start().await;
    let mut abort_config = s3_signing_config(&abort_proxy.endpoint());
    abort_config.multipart_threshold = 5 * 1024 * 1024;
    abort_config.part_size = 5 * 1024 * 1024;
    abort_config.retry.max_attempts = 1;
    let failing_store = S3ObjectStore::new(abort_config).unwrap();
    let abort_payload = unique_payload("multipart-abort", 11 * 1024 * 1024 + 77);
    let abort_digest = sha256_hex(&abort_payload);
    abort_proxy.add_rule(
        Rule::new(Fault::Respond(503))
            .method("PUT")
            .query_contains("partNumber=3")
            .times(1),
    );
    let error = failing_store
        .put(ObjectKind::Snapshot, &abort_payload)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::Unavailable(_)),
        "expected retryable part failure, got {error:?}"
    );
    assert!(
        failing_store
            .head(ObjectKind::Snapshot, &abort_digest)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        failing_store.get(ObjectKind::Snapshot, &abort_digest).await,
        Err(StoreError::NotFound(_))
    ));
    let abort_log = abort_proxy.log();
    let abort_request = abort_log
        .iter()
        .find(|entry| entry.method == "DELETE" && entry.query.contains("uploadId="))
        .expect("failed multipart upload must send AbortMultipartUpload");
    assert!(
        abort_request
            .status
            .is_some_and(|status| (200..300).contains(&status)),
        "abort must be acknowledged: {abort_request:?}"
    );
    assert_eq!(
        abort_log
            .iter()
            .filter(|entry| entry.method == "PUT" && entry.query.contains("partNumber=3"))
            .count(),
        1,
        "attempts=1 must not retry the rejected part"
    );
    let rejected_attempt = abort_log
        .iter()
        .find(|entry| entry.method == "PUT" && entry.query.contains("partNumber=3"))
        .expect("rejected part request");
    assert_eq!(rejected_attempt.fault, Some("respond"));
    let retried = failing_store
        .put(ObjectKind::Snapshot, &abort_payload)
        .await
        .unwrap();
    assert_eq!(retried.status, PutStatus::Created);
    assert_eq!(
        failing_store
            .get(ObjectKind::Snapshot, &abort_digest)
            .await
            .unwrap(),
        abort_payload
    );

    // Scenario 3: if an existing object cannot be verified during a duplicate
    // multipart write, the duplicate is rejected as corrupt and the existing
    // object is not overwritten.
    let corrupt_existing = abort_proxy.add_rule(
        Rule::new(Fault::CorruptBodyByte)
            .method("GET")
            .path_contains(&abort_digest)
            .times(1),
    );
    let error = failing_store
        .put(ObjectKind::Snapshot, &abort_payload)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    assert_eq!(abort_proxy.fired(corrupt_existing), 1);
    assert_eq!(
        failing_store
            .get(ObjectKind::Snapshot, &abort_digest)
            .await
            .unwrap(),
        abort_payload
    );
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_S3_* services"]
async fn s3_corruption_rejected_version_checked_and_cache_rebuildable() {
    let proxy = FaultProxy::start().await;
    let mut config = s3_signing_config(&proxy.endpoint());
    config.retry = RetryPolicy {
        max_attempts: 3,
        base_delay_ms: 10,
        max_delay_ms: 30,
    };
    let remote = Arc::new(S3ObjectStore::new(config).unwrap());
    let payload = unique_payload("cache-payload", 64 * 1024 + 3);
    let digest = sha256_hex(&payload);
    let created = remote
        .put(ObjectKind::PluginPackage, &payload)
        .await
        .unwrap();
    assert_eq!(created.status, PutStatus::Created);

    let cache_dir = tempfile::tempdir().unwrap();
    let cached = CachedObjectStore::new(
        Arc::clone(&remote),
        CacheConfig {
            directory: cache_dir.path().to_path_buf(),
            max_bytes: 1024 * 1024,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        cached
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );
    let entry = cache_dir
        .path()
        .join(ObjectKind::PluginPackage.as_str())
        .join(&digest);
    assert!(entry.exists(), "verified read must populate local cache");
    let gets_after_first = proxy
        .log()
        .iter()
        .filter(|entry| entry.method == "GET" && entry.path.contains(&digest))
        .count();
    assert_eq!(gets_after_first, 1);
    assert_eq!(
        cached
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );
    assert_eq!(
        proxy
            .log()
            .iter()
            .filter(|entry| entry.method == "GET" && entry.path.contains(&digest))
            .count(),
        gets_after_first,
        "cache hit must not contact shared storage"
    );

    // Corrupt local cache: rejected, removed, refetched and repaired.
    tokio::fs::write(&entry, b"tampered local cache")
        .await
        .unwrap();
    assert_eq!(
        cached
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );
    assert_eq!(tokio::fs::read(&entry).await.unwrap(), payload);

    // Clearing the cache loses nothing authoritative: data is refetched.
    cached.clear().await.unwrap();
    assert_eq!(cached.cached_bytes().await, 0);
    let before_clear_fetch = proxy
        .log()
        .iter()
        .filter(|entry| entry.method == "GET" && entry.path.contains(&digest))
        .count();
    assert_eq!(
        cached
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );
    let after_clear_fetch = proxy
        .log()
        .iter()
        .filter(|entry| entry.method == "GET" && entry.path.contains(&digest))
        .count();
    assert_eq!(after_clear_fetch, before_clear_fetch + 1);

    // Corrupted bytes in shared storage are rejected as corrupt, not cached.
    cached.clear().await.unwrap();
    let corrupt = proxy.add_rule(
        Rule::new(Fault::CorruptBodyByte)
            .method("GET")
            .path_contains(&digest)
            .times(1),
    );
    let error = cached
        .get(ObjectKind::PluginPackage, &digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    assert_eq!(proxy.fired(corrupt), 1);
    assert!(!entry.exists(), "corrupt data must never enter the cache");

    // Truncated content is rejected too.
    let truncated = proxy.add_rule(
        Rule::new(Fault::TruncateBody)
            .method("GET")
            .path_contains(&digest)
            .times(1),
    );
    let error = cached
        .get(ObjectKind::PluginPackage, &digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    assert_eq!(proxy.fired(truncated), 1);
    assert!(!entry.exists());

    // A dropped response is retryable and converges to a verified read.
    let dropped = proxy.add_rule(
        Rule::new(Fault::DropAfterForward)
            .method("GET")
            .path_contains(&digest)
            .times(1),
    );
    assert_eq!(
        cached
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );
    assert_eq!(proxy.fired(dropped), 1);
    assert_eq!(
        remote
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );

    // Objects advertising a newer schema are refused without trusting bytes.
    cached.clear().await.unwrap();
    let newer_schema = proxy.add_rule(
        Rule::new(Fault::RewriteHeader {
            name: "x-amz-meta-flowra-schema".to_string(),
            value: "99".to_string(),
        })
        .method("GET")
        .path_contains(&digest)
        .times(1),
    );
    let error = cached
        .get(ObjectKind::PluginPackage, &digest)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    assert_eq!(proxy.fired(newer_schema), 1);
    assert!(!entry.exists());

    // Wrong logical kind metadata is corruption, not a silent alias.
    let wrong_kind = proxy.add_rule(
        Rule::new(Fault::RewriteHeader {
            name: "x-amz-meta-flowra-kind".to_string(),
            value: "snapshot".to_string(),
        })
        .method("GET")
        .path_contains(&digest)
        .times(1),
    );
    let error = cached
        .get(ObjectKind::PluginPackage, &digest)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Corrupt(_)), "{error:?}");
    assert_eq!(proxy.fired(wrong_kind), 1);

    // The real object remains intact and readable afterwards.
    assert_eq!(
        remote
            .get(ObjectKind::PluginPackage, &digest)
            .await
            .unwrap(),
        payload
    );
}

// ---------------------------------------------------------------------------
// PostgreSQL metadata store.
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn metadata_plans_jobs_sync_and_audit_are_durable_and_idempotent() {
    let db = TestDatabase::create("core").await;
    let mut store = open_migrated(&db.config).await;
    assert_eq!(
        store.schema_version().await.unwrap(),
        METADATA_LATEST_SCHEMA
    );

    let plan_v1 = NewPlan {
        plan_id: "plan-orders".to_string(),
        task_id: "task-orders".to_string(),
        version: 1,
        digest: sha256_hex(b"plan-orders-v1"),
        document: json!({
            "nodes": [{"id": "source", "plugin": "org.flowra.mysql.source@0.3.0"}],
            "edges": []
        }),
    };
    let (stored_plan, created) = store
        .put_plan(plan_v1.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(stored_plan.document, plan_v1.document);
    assert_eq!(stored_plan.version, 1);
    let (duplicate_plan, created) = store
        .put_plan(plan_v1.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_plan, stored_plan);

    let mut changed_plan = plan_v1.clone();
    changed_plan.document = json!({"nodes": []});
    assert!(matches!(
        store.put_plan(changed_plan, None).await,
        Err(StoreError::Conflict(_))
    ));
    let conflicting_task_version = NewPlan {
        plan_id: "plan-orders-other".to_string(),
        task_id: "task-orders".to_string(),
        version: 1,
        digest: sha256_hex(b"different-plan"),
        document: json!({"nodes": [], "other": true}),
    };
    assert!(matches!(
        store.put_plan(conflicting_task_version, None).await,
        Err(StoreError::Conflict(_))
    ));
    let plan_v2 = NewPlan {
        plan_id: "plan-orders".to_string(),
        task_id: "task-orders".to_string(),
        version: 2,
        digest: sha256_hex(b"plan-orders-v2"),
        document: json!({
            "nodes": [{"id": "source", "plugin": "org.flowra.mysql.source@0.3.0"}],
            "edges": [{"from": "source"}]
        }),
    };
    let (_, created) = store
        .put_plan(plan_v2.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(
        store
            .get_plan("plan-orders", 1)
            .await
            .unwrap()
            .unwrap()
            .document,
        plan_v1.document
    );
    assert_eq!(
        store
            .latest_plan("task-orders")
            .await
            .unwrap()
            .unwrap()
            .document,
        plan_v2.document
    );
    // Failed conflicts and idempotent duplicates must not append audit.
    let audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(
        audit.len(),
        2,
        "only the two created plan versions are audited"
    );
    assert_eq!(audit[0].action, "plan.publish");
    assert_eq!(audit[0].actor, "user:test-operator");
    assert_eq!(audit[0].details, json!({"test": "plan.publish"}));
    assert!(audit[1].seq > audit[0].seq);

    let job = NewJob {
        job_id: "job-orders-1".to_string(),
        task_id: "task-orders".to_string(),
        plan_id: "plan-orders".to_string(),
        plan_version: 2,
        plugin_digest: Some(sha256_hex(b"plugin-binary")),
        state: "pending".to_string(),
        payload: json!({"parallelism": 2, "algorithm": "least-loaded"}),
    };
    let (created_job, created) = store
        .create_job(job.clone(), Some(&sample_audit("job.create")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(created_job.generation, 1);
    let (duplicate_job, created) = store
        .create_job(job.clone(), Some(&sample_audit("job.create")))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_job, created_job);
    let mut conflicting_job = job;
    conflicting_job.state = "running".to_string();
    assert!(matches!(
        store.create_job(conflicting_job, None).await,
        Err(StoreError::Conflict(_))
    ));
    let running = store
        .transition_job(
            "job-orders-1",
            1,
            "running",
            json!({"parallelism": 2, "algorithm": "least-loaded", "worker": "worker-a"}),
            Some(&sample_audit("job.start")),
        )
        .await
        .unwrap();
    assert_eq!(running.generation, 2);
    assert_eq!(running.state, "running");
    assert!(matches!(
        store
            .transition_job("job-orders-1", 1, "finished", json!({}), None)
            .await,
        Err(StoreError::Fenced(_))
    ));
    assert!(matches!(
        store
            .transition_job("job-missing", 1, "running", json!({}), None)
            .await,
        Err(StoreError::NotFound(_))
    ));
    let after_stale = store.get_job("job-orders-1").await.unwrap().unwrap();
    assert_eq!(after_stale.state, "running");
    assert_eq!(after_stale.generation, 2);

    let sync = NewSyncTask {
        sync_id: "sync-orders".to_string(),
        state: "paused".to_string(),
        payload: json!({"source": "mysql-a", "position": 42, "mode": "snapshot+cdc"}),
    };
    let (created_sync, created) = store
        .create_sync_task(sync.clone(), Some(&sample_audit("sync.create")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(created_sync.revision, 1);
    let (duplicate_sync, created) = store
        .create_sync_task(sync.clone(), Some(&sample_audit("sync.create")))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_sync, created_sync);
    let mut conflicting_sync = sync;
    conflicting_sync.state = "running".to_string();
    assert!(matches!(
        store.create_sync_task(conflicting_sync, None).await,
        Err(StoreError::Conflict(_))
    ));
    let saved = store
        .save_sync_task(
            "sync-orders",
            1,
            "running",
            json!({"source": "mysql-a", "position": 77, "mode": "snapshot+cdc", "gw": 3}),
            Some(&sample_audit("sync.resume")),
        )
        .await
        .unwrap();
    assert_eq!(saved.revision, 2);
    assert_eq!(saved.state, "running");
    assert!(matches!(
        store
            .save_sync_task("sync-orders", 1, "paused", json!({}), None)
            .await,
        Err(StoreError::Fenced(_))
    ));
    assert!(matches!(
        store
            .save_sync_task("sync-missing", 1, "paused", json!({}), None)
            .await,
        Err(StoreError::NotFound(_))
    ));
    let before_reopen_audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(
        before_reopen_audit.len(),
        6,
        "two plans, job create, job transition, sync create, sync update"
    );
    let actions: Vec<&str> = before_reopen_audit
        .iter()
        .map(|entry| entry.action.as_str())
        .collect();
    assert_eq!(
        actions,
        [
            "plan.publish",
            "plan.publish",
            "job.create",
            "job.start",
            "sync.create",
            "sync.resume"
        ]
    );

    // A fresh connection sees every committed record (nothing is held only
    // in the adapter process).
    drop(store);
    let fresh = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        fresh.schema_version().await.unwrap(),
        METADATA_LATEST_SCHEMA
    );
    assert_eq!(
        fresh
            .get_plan("plan-orders", 2)
            .await
            .unwrap()
            .unwrap()
            .document,
        plan_v2.document
    );
    let persisted_job = fresh.get_job("job-orders-1").await.unwrap().unwrap();
    assert_eq!(persisted_job.generation, 2);
    assert_eq!(persisted_job.state, "running");
    assert_eq!(persisted_job.payload, running.payload);
    let persisted_sync = fresh.get_sync_task("sync-orders").await.unwrap().unwrap();
    assert_eq!(persisted_sync.revision, 2);
    assert_eq!(persisted_sync.state, "running");
    assert_eq!(persisted_sync.payload, saved.payload);
    assert_eq!(fresh.list_audit(0, 100).await.unwrap(), before_reopen_audit);
    assert!(matches!(
        fresh.list_audit(0, 1001).await,
        Err(StoreError::InvalidInput(_))
    ));
    drop(fresh);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn metadata_commit_decision_is_final_idempotent_fenced_and_atomic() {
    let db = TestDatabase::create("commit").await;
    let mut store = open_migrated(&db.config).await;
    let manifest = json!({
        "version": 1,
        "checkpoint": "ckpt-1",
        "outputs": [{"handle": "output-a", "position": 42, "epoch": 1}],
        "stats": {"rows": 1200, "deleted": 3}
    });
    let input = CommitDecisionInput {
        run_id: "run-a".to_string(),
        checkpoint_id: "ckpt-1".to_string(),
        fencing_epoch: 2,
        decision: CommitDecisionKind::Commit,
        manifest: manifest.clone(),
    };
    let (record, created) = store
        .record_commit_decision(input.clone(), Some(&sample_audit("checkpoint.commit")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(record.decision, CommitDecisionKind::Commit);
    assert_eq!(record.fencing_epoch, 2);
    assert_eq!(record.manifest, manifest);
    assert_eq!(
        record.manifest_digest,
        canonical_json_sha256_hex(&manifest).unwrap()
    );
    assert_eq!(
        store
            .get_commit_decision("run-a", "ckpt-1")
            .await
            .unwrap()
            .unwrap(),
        record
    );

    // Key order does not change the canonical manifest digest; replaying the
    // same decision with a newer epoch is idempotent and does not rewrite it.
    let reordered = json!({
        "stats": {"deleted": 3, "rows": 1200},
        "outputs": [{"epoch": 1, "position": 42, "handle": "output-a"}],
        "checkpoint": "ckpt-1",
        "version": 1
    });
    let (replayed, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                manifest: reordered,
                fencing_epoch: 3,
                ..input.clone()
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(replayed, record);

    // A stale epoch for the same decision is fenced.
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    fencing_epoch: 1,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Fenced(_))
    ));
    // First decision wins: abort or a different manifest conflicts.
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    decision: CommitDecisionKind::Abort,
                    fencing_epoch: 3,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    manifest: json!({"version": 1, "outputs": []}),
                    fencing_epoch: 3,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    // A different checkpoint at an epoch behind the run fence is rejected.
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    checkpoint_id: "ckpt-old".to_string(),
                    fencing_epoch: 1,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Fenced(_))
    ));
    assert!(
        store
            .get_commit_decision("run-a", "ckpt-old")
            .await
            .unwrap()
            .is_none()
    );
    // Same epoch, another checkpoint is allowed and independently final.
    let (second, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-a".to_string(),
                checkpoint_id: "ckpt-2".to_string(),
                fencing_epoch: 2,
                decision: CommitDecisionKind::Abort,
                manifest: json!({"version": 1, "reason": "barrier mismatch"}),
            },
            Some(&sample_audit("checkpoint.abort")),
        )
        .await
        .unwrap();
    assert!(created);
    assert_eq!(second.decision, CommitDecisionKind::Abort);
    // Higher epoch advances the run fence.
    let (third, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-a".to_string(),
                checkpoint_id: "ckpt-3".to_string(),
                fencing_epoch: 5,
                decision: CommitDecisionKind::Commit,
                manifest: json!({"version": 1, "outputs": []}),
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    assert!(created);
    assert_eq!(third.fencing_epoch, 5);
    // An idempotent replay of an older already-decided checkpoint still
    // returns its existing record even after the run fence advanced.
    let (second_replay, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-a".to_string(),
                checkpoint_id: "ckpt-2".to_string(),
                fencing_epoch: 2,
                decision: CommitDecisionKind::Abort,
                manifest: json!({"version": 1, "reason": "barrier mismatch"}),
            },
            None,
        )
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(second_replay, second);

    // An invalid audit event rolls back the decision insert atomically.
    let before_atomic = store.list_audit(0, 100).await.unwrap();
    let bad_audit = AuditEvent {
        actor: String::new(),
        ..sample_audit("checkpoint.commit")
    };
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    run_id: "run-atomic".to_string(),
                    checkpoint_id: "ckpt-x".to_string(),
                    fencing_epoch: 1,
                    decision: CommitDecisionKind::Commit,
                    manifest: json!({"version": 1, "outputs": [{"handle": "a"}]})
                },
                Some(&bad_audit)
            )
            .await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(
        store
            .get_commit_decision("run-atomic", "ckpt-x")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.list_audit(0, 100).await.unwrap(), before_atomic);
    // With a valid audit both rows commit together.
    let (atomic_record, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-atomic".to_string(),
                checkpoint_id: "ckpt-x".to_string(),
                fencing_epoch: 1,
                decision: CommitDecisionKind::Commit,
                manifest: json!({"version": 1, "outputs": [{"handle": "a"}]}),
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    assert!(created);
    let audit_after_atomic = store.list_audit(0, 100).await.unwrap();
    assert_eq!(audit_after_atomic.len(), before_atomic.len() + 1);
    assert_eq!(
        audit_after_atomic.last().unwrap().resource,
        "flowra-store:p02a"
    );
    assert_eq!(
        store
            .get_commit_decision("run-atomic", "ckpt-x")
            .await
            .unwrap()
            .unwrap(),
        atomic_record
    );

    drop(store);
    let mut fresh = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        fresh
            .get_commit_decision("run-a", "ckpt-1")
            .await
            .unwrap()
            .unwrap(),
        record
    );
    assert_eq!(
        fresh
            .get_commit_decision("run-a", "ckpt-2")
            .await
            .unwrap()
            .unwrap(),
        second
    );
    assert_eq!(
        fresh
            .get_commit_decision("run-a", "ckpt-3")
            .await
            .unwrap()
            .unwrap(),
        third
    );
    assert!(matches!(
        fresh
            .record_commit_decision(
                CommitDecisionInput {
                    run_id: "run-missing-audit".to_string(),
                    checkpoint_id: "ckpt-y".to_string(),
                    fencing_epoch: 1,
                    decision: CommitDecisionKind::Commit,
                    manifest: json!({"version": 1}),
                },
                Some(&AuditEvent {
                    details: json!("not-an-object"),
                    ..sample_audit("checkpoint.commit")
                })
            )
            .await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(
        fresh
            .get_commit_decision("run-missing-audit", "ckpt-y")
            .await
            .unwrap()
            .is_none()
    );
    drop(fresh);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn metadata_idempotency_begin_complete_abandon_and_recovery() {
    let db = TestDatabase::create("idem").await;
    let mut store = open_migrated(&db.config).await;
    let request = sha256_hex(b"create-sync-request");
    let other_request = sha256_hex(b"other-request");
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Pending
    );
    assert!(matches!(
        store
            .begin_idempotency("syncs", "op-1", &other_request)
            .await,
        Err(StoreError::Conflict(_))
    ));
    // Invalid audit rolls the completion back; the operation stays pending.
    assert!(matches!(
        store
            .complete_idempotency(
                "syncs",
                "op-1",
                &request,
                json!({"ok": true}),
                Some(&AuditEvent {
                    actor: String::new(),
                    ..sample_audit("idempotency.complete")
                })
            )
            .await,
        Err(StoreError::InvalidInput(_))
    ));
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Pending
    );
    let response = json!({"ok": true, "rows": 3});
    assert_eq!(
        store
            .complete_idempotency(
                "syncs",
                "op-1",
                &request,
                response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        response
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response.clone())
    );
    // Retrying completion with the same response is idempotent and adds no
    // audit; a different response or request digest conflicts.
    assert_eq!(
        store
            .complete_idempotency(
                "syncs",
                "op-1",
                &request,
                response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        response
    );
    assert!(matches!(
        store
            .complete_idempotency("syncs", "op-1", &request, json!({"ok": false}), None)
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .complete_idempotency("syncs", "op-1", &other_request, response.clone(), None)
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(
        !store
            .abandon_idempotency("syncs", "op-1", &request)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response.clone())
    );
    assert_eq!(store.list_audit(0, 100).await.unwrap().len(), 1);

    // A pending operation known to have no external side effect can be
    // abandoned and reacquired; completed records are never removed.
    let second_request = sha256_hex(b"second-request");
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert!(matches!(
        store.abandon_idempotency("syncs", "op-2", &request).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(
        store
            .abandon_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert!(
        store
            .abandon_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap()
    );
    assert!(
        !store
            .abandon_idempotency("syncs", "missing", &second_request)
            .await
            .unwrap()
    );
    assert!(matches!(
        store
            .complete_idempotency("syncs", "missing", &second_request, json!({}), None)
            .await,
        Err(StoreError::NotFound(_))
    ));

    // In-flight operation survives process restart as Pending and can be
    // completed by the recovered request with the same request digest.
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-3", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    drop(store);
    let mut recovered = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        recovered
            .begin_idempotency("syncs", "op-3", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Pending
    );
    let recovered_response = json!({"ok": true, "resumed": true});
    assert_eq!(
        recovered
            .complete_idempotency(
                "syncs",
                "op-3",
                &second_request,
                recovered_response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        recovered_response
    );
    drop(recovered);
    let mut fresh = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        fresh
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response)
    );
    assert_eq!(
        fresh
            .begin_idempotency("syncs", "op-3", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(recovered_response)
    );
    assert_eq!(fresh.list_audit(0, 100).await.unwrap().len(), 2);
    drop(fresh);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn metadata_migrations_rollback_preserves_base_and_rebinds_object_refs() {
    let db = TestDatabase::create("migrate").await;
    let mut store = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(store.schema_version().await.unwrap(), 0);
    assert_eq!(store.migrate_to(1).await.unwrap(), 1);
    assert_eq!(store.schema_version().await.unwrap(), 1);
    assert!(matches!(
        store.migrate_to(99).await,
        Err(StoreError::UnsupportedVersion(_))
    ));

    // Base v1 metadata is written by the v1 API.
    let plan = NewPlan {
        plan_id: "plan-rollback".to_string(),
        task_id: "task-rollback".to_string(),
        version: 1,
        digest: sha256_hex(b"rollback-plan"),
        document: json!({"nodes": [{"id": "n1", "plugin": "org.flowra.mysql.source@0.3.0"}]}),
    };
    let (stored_plan, created) = store
        .put_plan(plan.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(created);
    let job = NewJob {
        job_id: "job-rollback".to_string(),
        task_id: "task-rollback".to_string(),
        plan_id: "plan-rollback".to_string(),
        plan_version: 1,
        plugin_digest: None,
        state: "running".to_string(),
        payload: json!({"parallelism": 1}),
    };
    let (stored_job, _) = store
        .create_job(job, Some(&sample_audit("job.create")))
        .await
        .unwrap();
    let (stored_sync, _) = store
        .create_sync_task(
            NewSyncTask {
                sync_id: "sync-rollback".to_string(),
                state: "running".to_string(),
                payload: json!({"position": 5}),
            },
            Some(&sample_audit("sync.create")),
        )
        .await
        .unwrap();
    let (stored_decision, _) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-rollback".to_string(),
                checkpoint_id: "ckpt-rollback".to_string(),
                fencing_epoch: 4,
                decision: CommitDecisionKind::Commit,
                manifest: json!({"version": 1, "outputs": [{"handle": "out"}]}),
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    let request = sha256_hex(b"rollback-idempotent");
    let response = json!({"ok": true, "value": 7});
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-rollback", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert_eq!(
        store
            .complete_idempotency(
                "syncs",
                "op-rollback",
                &request,
                response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        response
    );
    let v1_audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(v1_audit.len(), 5);

    // Schema v2 adds content-addressed object references; v1 readers/API
    // must refuse to use it before migrating.
    let digest = sha256_hex(b"snapshot-object-bytes");
    let reference = ObjectRefInput {
        owner_kind: "checkpoint".to_string(),
        owner_id: "ckpt-rollback".to_string(),
        object_kind: ObjectKind::Snapshot,
        digest: digest.clone(),
        size_bytes: 2048,
    };
    assert!(matches!(
        store.register_object_ref(reference.clone(), None).await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert_eq!(store.schema_version().await.unwrap(), 2);
    let (stored_ref, created) = store
        .register_object_ref(reference.clone(), Some(&sample_audit("object.ref")))
        .await
        .unwrap();
    assert!(created);
    let (duplicate_ref, created) = store
        .register_object_ref(reference.clone(), None)
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_ref, stored_ref);
    let mut conflicting_ref = reference.clone();
    conflicting_ref.size_bytes = 4096;
    assert!(matches!(
        store.register_object_ref(conflicting_ref, None).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-rollback")
            .await
            .unwrap(),
        vec![stored_ref.clone()]
    );
    assert_eq!(
        store.list_object_ref_owners(&digest).await.unwrap(),
        vec![stored_ref.clone()]
    );
    let v2_audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(v2_audit.len(), 6);

    // Controlled rollback v2 -> v1 drops only the v2 table and preserves
    // every v1 metadata row (plans, jobs, sync, decisions, idempotency,
    // audit). Re-running the forward migration rebinds fresh v2 state.
    assert_eq!(store.migrate_to(1).await.unwrap(), 1);
    assert_eq!(store.schema_version().await.unwrap(), 1);
    assert!(matches!(
        store.list_object_refs("checkpoint", "ckpt-rollback").await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    assert_eq!(
        store.get_plan("plan-rollback", 1).await.unwrap().unwrap(),
        stored_plan
    );
    assert_eq!(
        store.get_job("job-rollback").await.unwrap().unwrap(),
        stored_job
    );
    assert_eq!(
        store.get_sync_task("sync-rollback").await.unwrap().unwrap(),
        stored_sync
    );
    assert_eq!(
        store
            .get_commit_decision("run-rollback", "ckpt-rollback")
            .await
            .unwrap()
            .unwrap(),
        stored_decision
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-rollback", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response.clone())
    );
    assert_eq!(store.list_audit(0, 100).await.unwrap(), v2_audit);

    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert!(
        store
            .list_object_refs("checkpoint", "ckpt-rollback")
            .await
            .unwrap()
            .is_empty()
    );
    let (_, created) = store
        .register_object_ref(reference.clone(), None)
        .await
        .unwrap();
    assert!(created);
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-rollback")
            .await
            .unwrap()
            .len(),
        1
    );

    // Full downgrade drops all Flowra tables; schema_version returns to 0.
    assert_eq!(store.migrate_to(0).await.unwrap(), 0);
    assert_eq!(store.schema_version().await.unwrap(), 0);
    let raw = RawPg::open(&db.config).await;
    let dropped: bool = raw
        .client
        .query_one(
            "SELECT to_regclass('flowra_plans') IS NULL AND to_regclass('flowra_store_meta') IS NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(dropped, "downgrade to v0 must remove Flowra tables");
    drop(raw);
    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert_eq!(store.get_plan("plan-rollback", 1).await.unwrap(), None);
    let (_, created) = store.put_plan(plan, None).await.unwrap();
    assert!(created);
    let (_, created) = store.register_object_ref(reference, None).await.unwrap();
    assert!(created);
    drop(store);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn metadata_rejects_migration_checksum_tamper_and_newer_format() {
    let db = TestDatabase::create("tamper").await;
    {
        let store = open_migrated(&db.config).await;
        assert_eq!(
            store.schema_version().await.unwrap(),
            METADATA_LATEST_SCHEMA
        );
    }
    let raw = RawPg::open(&db.config).await;
    let original: String = raw
        .client
        .query_one(
            "SELECT checksum FROM flowra_schema_migrations WHERE version = 1",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    raw.client
        .execute(
            "UPDATE flowra_schema_migrations SET checksum = $1 WHERE version = 1",
            &[&"0".repeat(64)],
        )
        .await
        .unwrap();
    let error = PgMetadataStore::connect(&db.config)
        .await
        .expect_err("tampered checksum must fail connect");
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    assert!(error.to_string().contains("checksum"), "{error}");
    raw.client
        .execute(
            "UPDATE flowra_schema_migrations SET checksum = $1 WHERE version = 1",
            &[&original],
        )
        .await
        .unwrap();
    // A connection succeeds again once the recorded checksum is restored.
    let store = PgMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        store.schema_version().await.unwrap(),
        METADATA_LATEST_SCHEMA
    );

    // A database written by a newer binary (higher schema version) must be
    // rejected by this reader rather than interpreted optimistically.
    raw.client
        .execute(
            "UPDATE flowra_store_meta SET schema_version = 99 WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
    let error = PgMetadataStore::connect(&db.config)
        .await
        .expect_err("newer schema must be rejected");
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    raw.client
        .execute(
            "UPDATE flowra_store_meta SET schema_version = $1 WHERE id = 1",
            &[&METADATA_LATEST_SCHEMA],
        )
        .await
        .unwrap();
    // An unknown metadata format is rejected even when its schema number is
    // within the supported range.
    raw.client
        .execute(
            "UPDATE flowra_store_meta SET format_version = 2 WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
    let error = PgMetadataStore::connect(&db.config)
        .await
        .expect_err("newer format must be rejected");
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    raw.client
        .execute(
            "UPDATE flowra_store_meta SET format_version = 1 WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
    // The open store still reports the schema version accurately.
    assert_eq!(
        store.schema_version().await.unwrap(),
        METADATA_LATEST_SCHEMA
    );
    drop(store);
    drop(raw);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real FLOWRA_P02A_PG_* PostgreSQL"]
async fn metadata_multiple_connections_contend_atomically() {
    let db = TestDatabase::create("contention").await;
    {
        let _ = open_migrated(&db.config).await;
    }
    let config_a = db.config.clone();
    let config_b = db.config.clone();
    let plan_document = json!({"nodes": [{"id": "shared"}], "edges": []});
    let plan_digest = sha256_hex(b"shared-plan");
    let audit_action = "plan.publish";

    let left = async move {
        let mut store = PgMetadataStore::connect(&config_a).await.unwrap();
        store
            .put_plan(
                NewPlan {
                    plan_id: "plan-shared".to_string(),
                    task_id: "task-shared".to_string(),
                    version: 1,
                    digest: plan_digest,
                    document: plan_document,
                },
                Some(&sample_audit(audit_action)),
            )
            .await
            .unwrap()
    };
    let right = async move {
        let mut store = PgMetadataStore::connect(&config_b).await.unwrap();
        store
            .put_plan(
                NewPlan {
                    plan_id: "plan-shared".to_string(),
                    task_id: "task-shared".to_string(),
                    version: 1,
                    digest: sha256_hex(b"shared-plan"),
                    document: json!({"edges": [], "nodes": [{"id": "shared"}]}),
                },
                Some(&sample_audit(audit_action)),
            )
            .await
            .unwrap()
    };
    let ((first_plan, first_created), (second_plan, second_created)) = tokio::join!(left, right);
    assert_eq!(first_plan, second_plan);
    assert_eq!(
        [first_created, second_created]
            .iter()
            .filter(|created| **created)
            .count(),
        1,
        "exactly one concurrent creator wins"
    );

    // Two connections racing on one idempotency key: only one is acquired.
    let request = sha256_hex(b"contended-operation");
    let operation = "op-contended";
    let run_operation = |config: PgConfig, request: String| async move {
        let mut store = PgMetadataStore::connect(&config).await.unwrap();
        match store
            .begin_idempotency("syncs", operation, &request)
            .await
            .unwrap()
        {
            IdempotencyBegin::Acquired => {
                tokio::time::sleep(Duration::from_millis(60)).await;
                store
                    .complete_idempotency(
                        "syncs",
                        operation,
                        &request,
                        json!({"ok": true}),
                        Some(&sample_audit("idempotency.complete")),
                    )
                    .await
                    .unwrap();
                IdempotencyBegin::Acquired
            }
            other => other,
        }
    };
    let left_config = db.config.clone();
    let right_config = db.config.clone();
    let (left_result, right_result) = tokio::join!(
        run_operation(left_config, request.clone()),
        run_operation(right_config, request.clone())
    );
    let acquired = [&left_result, &right_result]
        .iter()
        .filter(|result| matches!(result, IdempotencyBegin::Acquired))
        .count();
    assert_eq!(acquired, 1, "exactly one connection acquires the operation");
    let loser = if matches!(left_result, IdempotencyBegin::Acquired) {
        right_result
    } else {
        left_result
    };
    assert!(
        matches!(loser, IdempotencyBegin::Pending)
            || matches!(&loser, IdempotencyBegin::Completed(value) if value == &json!({"ok": true})),
        "unexpected loser outcome: {loser:?}"
    );

    // Concurrent conflicting commit decisions: first one wins, the other
    // observes Conflict after the run-scoped transaction lock.
    let commit_left = PgConfig::clone(&db.config);
    let commit_right = db.config.clone();
    let decide = |config: PgConfig, decision: CommitDecisionKind| async move {
        let mut store = PgMetadataStore::connect(&config).await.unwrap();
        store
            .record_commit_decision(
                CommitDecisionInput {
                    run_id: "run-contended".to_string(),
                    checkpoint_id: "ckpt-1".to_string(),
                    fencing_epoch: 1,
                    decision,
                    manifest: json!({"version": 1, "decision": decision.as_str()}),
                },
                None,
            )
            .await
    };
    let (commit_result, abort_result) = tokio::join!(
        decide(commit_left, CommitDecisionKind::Commit),
        decide(commit_right, CommitDecisionKind::Abort)
    );
    let successes = [&commit_result, &abort_result]
        .iter()
        .filter(|result| result.is_ok())
        .count();
    let conflicts = [&commit_result, &abort_result]
        .iter()
        .filter(|result| matches!(result, Err(StoreError::Conflict(_))))
        .count();
    assert_eq!(
        (successes, conflicts),
        (1, 1),
        "{commit_result:?} / {abort_result:?}"
    );

    let config = db.config.clone();
    let mut verify = PgMetadataStore::connect(&config).await.unwrap();
    assert_eq!(verify.list_audit(0, 100).await.unwrap().len(), 2);
    assert_eq!(
        verify
            .begin_idempotency("syncs", operation, &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(json!({"ok": true}))
    );
    let decision = verify
        .get_commit_decision("run-contended", "ckpt-1")
        .await
        .unwrap()
        .unwrap();
    let expected_decision = if commit_result.is_ok() {
        CommitDecisionKind::Commit
    } else {
        CommitDecisionKind::Abort
    };
    assert_eq!(decision.decision, expected_decision);
    assert_eq!(
        decision.manifest_digest,
        canonical_json_sha256_hex(&decision.manifest).unwrap()
    );
    drop(verify);
    db.drop_database().await;
}
