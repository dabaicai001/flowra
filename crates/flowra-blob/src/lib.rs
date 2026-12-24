//! Flowra lightweight shared, content-addressed blob store.
//!
//! This crate is Flowra's own small object storage implementation: one
//! single-binary node serves immutable, SHA-256 addressed objects from a
//! durable local directory, and [`BlobClusterStore`] replicates writes
//! across configured replica endpoints with quorum acknowledgement and
//! quorum-backed reads. It implements the same [`ObjectStore`] contract as
//! the S3 and HDFS adapters.
//!
//! Guarantees:
//! * object identity is the SHA-256 of the exact bytes; keys include the
//!   object kind and schema version;
//! * a node never overwrites or replaces an existing object, writes through
//!   a synced temporary file and publishes with a no-clobber hard link;
//! * [`BlobClusterStore`] returns `Created` only after at least the configured
//!   write quorum accepted the verified bytes, and `get`/`head` require at
//!   least the configured read quorum of verified replicas;
//! * replicas are independent durable copies; a minority corrupt, missing
//!   or unavailable replica does not hide a quorum-committed object, while
//!   fewer than quorum verified copies fail closed and are never returned.
//!
//! A maintenance loop repairs replicas only from verified majorities.
//! Collection requires an independent authorization and a durable retirement.
//! Plaintext HTTP requires explicit loopback-test acknowledgement.
mod disk;
mod maintenance;
pub use maintenance::{BlobGc, BlobRetirement, Maintenance, MaintenanceReport};

use std::collections::HashSet;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, State};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use flowra_store::{
    OBJECT_SCHEMA_VERSION, ObjectInfo, ObjectKind, ObjectStore, PutOutcome, PutStatus, RetryPolicy,
    StoreError, sha256_hex, validate_digest,
};
use futures_util::StreamExt;
use futures_util::future::join_all;
use reqwest::Url;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

const TOKEN_HEADER: &str = "x-flowra-schema";
const ID_HEADER: &str = "x-flowra-node";
const REPAIR_HEADER: &str = "x-flowra-repair";
const ERROR_HEADER: &str = "x-flowra-error";
const DEFAULT_MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_NODES: usize = 16;

// ---------------------------------------------------------------------------
// Node server.
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct BlobNodeConfig {
    pub bind: SocketAddr,
    pub allow_insecure_http: bool,
    pub quota_bytes: u64,
    pub max_objects: usize,
    pub retention_secs: u64,
    pub gc_token: Option<String>,
    pub max_concurrent_requests: usize,
    pub data_dir: PathBuf,
    pub token: String,
    pub max_object_bytes: u64,
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
}

impl BlobNodeConfig {
    pub fn new(bind: SocketAddr, data_dir: impl Into<PathBuf>, token: impl Into<String>) -> Self {
        Self {
            bind,
            allow_insecure_http: false,
            quota_bytes: 64 * 1024 * 1024 * 1024,
            max_objects: 100_000,
            retention_secs: 86400,
            gc_token: None,
            max_concurrent_requests: 8,
            data_dir: data_dir.into(),
            token: token.into(),
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
            tls_cert_path: None,
            tls_key_path: None,
        }
    }

    pub fn with_tls(mut self, cert_path: impl Into<PathBuf>, key_path: impl Into<PathBuf>) -> Self {
        self.tls_cert_path = Some(cert_path.into());
        self.tls_key_path = Some(key_path.into());
        self
    }
}

impl fmt::Debug for BlobNodeConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlobNodeConfig")
            .field("bind", &self.bind)
            .field("data_dir", &self.data_dir)
            .field("token", &"<redacted>")
            .field("max_object_bytes", &self.max_object_bytes)
            .field("tls_cert_path", &self.tls_cert_path)
            .field("tls_key_path", &self.tls_key_path)
            .finish()
    }
}

struct NodeState {
    data_dir: PathBuf,
    token: String,
    max_object_bytes: u64,
    gc_token: Option<String>,
    disk: disk::Disk,
    requests: Arc<tokio::sync::Semaphore>,
}

impl NodeState {
    fn object_path(&self, kind: ObjectKind, digest: &str) -> PathBuf {
        self.data_dir
            .join("objects")
            .join("v1")
            .join(kind.as_str())
            .join(digest)
    }
}

fn validate_node_config(config: &BlobNodeConfig) -> Result<(), StoreError> {
    if config.data_dir.as_os_str().is_empty() {
        return Err(StoreError::Config(
            "blob node data_dir must not be empty".to_string(),
        ));
    }
    if !valid_secret(&config.token)
        || config
            .gc_token
            .as_ref()
            .is_some_and(|gc| !valid_secret(gc) || *gc == config.token)
    {
        return Err(StoreError::Config(
            "blob node token must be 16..=4096 printable bytes".to_string(),
        ));
    }
    if config.max_object_bytes == 0 || config.max_object_bytes > 5 * 1024 * 1024 * 1024 {
        return Err(StoreError::Config(
            "blob node max_object_bytes must be between 1 and 5 GiB".to_string(),
        ));
    }
    if config.quota_bytes == 0
        || !(1..=10_000_000).contains(&config.max_objects)
        || config.retention_secs == 0
        || !(1..=128).contains(&config.max_concurrent_requests)
    {
        return Err(StoreError::Config(
            "invalid quota, retention or request concurrency".into(),
        ));
    }
    if config.tls_cert_path.is_none()
        && !(config.allow_insecure_http && config.bind.ip().is_loopback())
    {
        return Err(StoreError::Config(
            "blob node requires TLS except explicit loopback tests".into(),
        ));
    }
    if config.tls_cert_path.is_some() != config.tls_key_path.is_some() {
        return Err(StoreError::Config(
            "blob node TLS requires both cert and key paths".to_string(),
        ));
    }
    Ok(())
}

/// Start the blob node and serve until shutdown/error.
pub async fn serve(config: BlobNodeConfig) -> Result<(), StoreError> {
    validate_node_config(&config)?;
    let cfg = config.clone();
    let disk = tokio::task::spawn_blocking(move || disk::Disk::open(&cfg))
        .await
        .map_err(|_| StoreError::Unavailable("blob startup interrupted".into()))?
        .map_err(|e| StoreError::Unavailable(format!("cannot open blob directory: {e}")))?;
    let state = Arc::new(NodeState {
        data_dir: config.data_dir.clone(),
        token: config.token.clone(),
        max_object_bytes: config.max_object_bytes,
        disk,
        gc_token: config.gc_token.clone(),
        requests: Arc::new(tokio::sync::Semaphore::new(config.max_concurrent_requests)),
    });
    let body_limit = usize::try_from(config.max_object_bytes).unwrap_or(usize::MAX);
    let app = Router::new()
        .route("/v1/inventory", get(inventory))
        .route(
            "/v1/objects/{kind}/{digest}",
            get(get_object)
                .head(head_object)
                .put(put_object)
                .delete(collect_object),
        )
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(axum::middleware::from_fn_with_state(state.clone(), admit))
        .route("/healthz", get(health))
        .with_state(Arc::clone(&state));
    let listener = TcpListener::bind(config.bind).await.map_err(|error| {
        StoreError::Unavailable(format!("cannot bind blob node {}: {error}", config.bind))
    })?;
    match (&config.tls_cert_path, &config.tls_key_path) {
        (Some(cert_path), Some(key_path)) => {
            let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert_path, key_path)
                .await
                .map_err(|error| {
                    StoreError::Config(format!("invalid blob node TLS identity: {error}"))
                })?;
            let std_listener = listener.into_std().map_err(|error| {
                StoreError::Unavailable(format!("cannot prepare TLS blob listener: {error}"))
            })?;
            std_listener.set_nonblocking(true).map_err(|error| {
                StoreError::Unavailable(format!("cannot prepare TLS blob listener: {error}"))
            })?;
            axum_server::from_tcp_rustls(std_listener, tls)
                .map_err(|error| {
                    StoreError::Unavailable(format!("cannot start TLS blob listener: {error}"))
                })?
                .serve(app.into_make_service())
                .await
                .map_err(|error| {
                    StoreError::Unavailable(format!("blob node TLS server failed: {error}"))
                })
        }
        _ => axum::serve(listener, app)
            .await
            .map_err(|error| StoreError::Unavailable(format!("blob node server failed: {error}"))),
    }
}

fn valid_secret(token: &str) -> bool {
    (16..=4096).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic())
}
async fn admit(
    State(state): State<Arc<NodeState>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let token = if request.method() == Method::DELETE {
        state.gc_token.as_deref()
    } else {
        Some(state.token.as_str())
    };
    if !token.is_some_and(|token| authorized(request.headers(), token)) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if let Err(response) = check_schema(request.headers()) {
        return response;
    }
    let Ok(permit) = state.requests.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let mut req = request;
    let permit = Arc::new(permit);
    req.extensions_mut().insert(permit.clone());
    let Ok(mut response) = tokio::time::timeout(Duration::from_secs(120), next.run(req)).await
    else {
        return StatusCode::REQUEST_TIMEOUT.into_response();
    };
    drop(permit);
    response
        .headers_mut()
        .insert(ID_HEADER, state.disk.id.clone());
    response
        .headers_mut()
        .insert(TOKEN_HEADER, HeaderValue::from_static("1"));
    response
}
async fn inventory(State(state): State<Arc<NodeState>>, headers: HeaderMap) -> Response {
    let after = headers
        .get("x-flowra-after")
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    if after.len() > 100 {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match tokio::task::spawn_blocking(move || state.disk.page(&after)).await {
        Ok(result) => result.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
async fn collect_object(
    State(state): State<Arc<NodeState>>,
    AxumPath((kind, digest)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let (kind, digest) = match parse_object_request(&headers, &kind, &digest) {
        Ok(x) => x,
        Err(e) => return e,
    };
    let Some(rev) = headers
        .get("if-match")
        .and_then(|h| h.to_str().ok())
        .map(str::to_owned)
    else {
        return StatusCode::PRECONDITION_REQUIRED.into_response();
    };
    tokio::task::spawn_blocking(move || state.disk.collect(&state, kind, &digest, &rev))
        .await
        .unwrap_or(StatusCode::SERVICE_UNAVAILABLE)
        .into_response()
}

async fn health() -> &'static str {
    "ok"
}

fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let Some(value) = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(candidate) = value.strip_prefix("Bearer ") else {
        return false;
    };
    constant_time_eq(candidate.as_bytes(), token.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

fn check_schema(headers: &HeaderMap) -> Result<(), Response> {
    let Some(raw) = headers
        .get(TOKEN_HEADER)
        .and_then(|value| value.to_str().ok())
    else {
        return Err(text_response(
            StatusCode::BAD_REQUEST,
            "missing x-flowra-schema header",
        ));
    };
    let Ok(version) = raw.trim().parse::<u16>() else {
        return Err(text_response(
            StatusCode::BAD_REQUEST,
            "malformed x-flowra-schema header",
        ));
    };

    if version != OBJECT_SCHEMA_VERSION {
        return Err(text_response(
            StatusCode::PRECONDITION_FAILED,
            "unsupported flowra blob schema version",
        ));
    }
    Ok(())
}

fn text_response(status: StatusCode, message: &str) -> Response {
    let mut response = (status, message.to_string()).into_response();
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

fn corrupt_response() -> Response {
    let mut response = text_response(StatusCode::INTERNAL_SERVER_ERROR, "corrupt replica object");
    response
        .headers_mut()
        .insert(ERROR_HEADER, HeaderValue::from_static("corrupt"));
    response
}

fn parse_object_request(
    headers: &HeaderMap,
    kind_raw: &str,
    digest: &str,
) -> Result<(ObjectKind, String), Response> {
    let Some(kind) = ObjectKind::parse(kind_raw) else {
        return Err(text_response(
            StatusCode::BAD_REQUEST,
            "unknown object kind",
        ));
    };
    if validate_digest(digest).is_err() {
        return Err(text_response(
            StatusCode::BAD_REQUEST,
            "invalid object digest",
        ));
    }
    check_schema(headers)?;
    Ok((kind, digest.to_string()))
}

async fn put_object(
    State(state): State<Arc<NodeState>>,
    AxumPath((kind_raw, digest)): AxumPath<(String, String)>,
    headers: HeaderMap,
    axum::Extension(permit): axum::Extension<Arc<tokio::sync::OwnedSemaphorePermit>>,
    body: Bytes,
) -> Response {
    if !authorized(&headers, &state.token) {
        return text_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let (kind, digest) = match parse_object_request(&headers, &kind_raw, &digest) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    if body.len() as u64 > state.max_object_bytes {
        return text_response(StatusCode::PAYLOAD_TOO_LARGE, "object exceeds node limit");
    }
    let actual = sha256_hex(&body);
    if actual != digest {
        return text_response(
            StatusCode::BAD_REQUEST,
            "request body does not match content digest",
        );
    }
    let repair = headers.get(REPAIR_HEADER).is_some_and(|h| h == "1");
    let write = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        state.disk.store(&state, kind, &digest, &body, repair)
    })
    .await;
    match write.unwrap_or_else(|_| Err(StoreFailure::Unavailable("blob write interrupted".into())))
    {
        Err(StoreFailure::Quota) => {
            text_response(StatusCode::INSUFFICIENT_STORAGE, "blob quota exhausted")
        }
        Ok(true) => success_response("created"),
        Ok(false) => success_response("already_present"),
        Err(StoreFailure::Conflict(message)) => text_response(StatusCode::CONFLICT, &message),
        Err(StoreFailure::Unavailable(message)) => {
            text_response(StatusCode::SERVICE_UNAVAILABLE, &message)
        }
    }
}

enum StoreFailure {
    Quota,
    Conflict(String),
    Unavailable(String),
}

fn success_response(body: &'static str) -> Response {
    let mut response = (StatusCode::OK, body).into_response();
    response
        .headers_mut()
        .insert(TOKEN_HEADER, HeaderValue::from_static("1"));
    response
}

enum ReadFailure {
    NotFound,
    Corrupt,
    Unavailable(String),
}

async fn read_verified(
    state: &NodeState,
    kind: ObjectKind,
    digest: &str,
) -> Result<Vec<u8>, ReadFailure> {
    let path = state.object_path(kind, digest);
    let metadata = match tokio::fs::metadata(&path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ReadFailure::NotFound);
        }
        Err(error) => {
            return Err(ReadFailure::Unavailable(format!(
                "cannot inspect stored object: {error}"
            )));
        }
    };
    if metadata.len() > state.max_object_bytes {
        return Err(ReadFailure::Corrupt);
    }
    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|_| ReadFailure::Unavailable("cannot open object".into()))?;
    let mut bytes =
        Vec::with_capacity(usize::try_from(metadata.len()).map_err(|_| ReadFailure::Corrupt)?);
    file.take(state.max_object_bytes + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| ReadFailure::Unavailable("cannot read object".into()))?;
    if bytes.len() as u64 > state.max_object_bytes || sha256_hex(&bytes) != digest {
        return Err(ReadFailure::Corrupt);
    }
    Ok(bytes)
}

// Hold admission through the last buffer clone owned by the HTTP transport.
struct ResponseBytes {
    bytes: Vec<u8>,
    _permit: Arc<tokio::sync::OwnedSemaphorePermit>,
}
impl AsRef<[u8]> for ResponseBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
async fn get_object(
    axum::Extension(permit): axum::Extension<Arc<tokio::sync::OwnedSemaphorePermit>>,
    State(state): State<Arc<NodeState>>,
    AxumPath((kind_raw, digest)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if !authorized(&headers, &state.token) {
        return text_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let (kind, digest) = match parse_object_request(&headers, &kind_raw, &digest) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    match read_verified(&state, kind, &digest).await {
        Ok(bytes) => {
            let mut response = Bytes::from_owner(ResponseBytes {
                bytes,
                _permit: permit,
            })
            .into_response();
            response
                .headers_mut()
                .insert(TOKEN_HEADER, HeaderValue::from_static("1"));
            response
        }
        Err(ReadFailure::NotFound) => text_response(StatusCode::NOT_FOUND, "object not found"),
        Err(ReadFailure::Corrupt) => corrupt_response(),
        Err(ReadFailure::Unavailable(message)) => {
            text_response(StatusCode::SERVICE_UNAVAILABLE, &message)
        }
    }
}

async fn head_object(
    State(state): State<Arc<NodeState>>,
    AxumPath((kind_raw, digest)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if !authorized(&headers, &state.token) {
        return text_response(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let (kind, digest) = match parse_object_request(&headers, &kind_raw, &digest) {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    match read_verified(&state, kind, &digest).await {
        Ok(bytes) => {
            let mut response = StatusCode::OK.into_response();
            response
                .headers_mut()
                .insert(TOKEN_HEADER, HeaderValue::from_static("1"));
            response.headers_mut().insert(
                CONTENT_LENGTH,
                HeaderValue::from_str(&bytes.len().to_string())
                    .unwrap_or_else(|_| HeaderValue::from_static("0")),
            );
            response
        }
        Err(ReadFailure::NotFound) => text_response(StatusCode::NOT_FOUND, "object not found"),
        Err(ReadFailure::Corrupt) => corrupt_response(),
        Err(ReadFailure::Unavailable(message)) => {
            text_response(StatusCode::SERVICE_UNAVAILABLE, &message)
        }
    }
}

// ---------------------------------------------------------------------------
// Cluster client.
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct BlobClusterConfig {
    pub endpoints: Vec<String>,
    pub auth_token: String,
    pub allow_insecure_http: bool,
    pub request_timeout_ms: u64,
    pub max_object_bytes: u64,
    pub write_quorum: usize,
    pub read_quorum: usize,
    pub retry: RetryPolicy,
    pub ca_cert_pem: Option<String>,
}

impl BlobClusterConfig {
    pub fn new(endpoints: Vec<String>, auth_token: impl Into<String>) -> Self {
        let quorum = endpoints.len() / 2 + 1;
        Self {
            endpoints,
            auth_token: auth_token.into(),
            allow_insecure_http: false,
            request_timeout_ms: 30_000,
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
            write_quorum: quorum,
            read_quorum: quorum,
            retry: RetryPolicy::default(),
            ca_cert_pem: None,
        }
    }
}

impl fmt::Debug for BlobClusterConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlobClusterConfig")
            .field("replicas", &self.endpoints.len())
            .field("auth_token", &"<redacted>")
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_object_bytes", &self.max_object_bytes)
            .field("write_quorum", &self.write_quorum)
            .field("read_quorum", &self.read_quorum)
            .field("retry", &self.retry)
            .field("ca_cert_pem", &self.ca_cert_pem.as_ref().map(|_| "<set>"))
            .finish()
    }
}

pub struct BlobClusterStore {
    config: BlobClusterConfig,
    endpoints: Vec<String>,
    client: reqwest::Client,
}

impl fmt::Debug for BlobClusterStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlobClusterStore")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum NodeError {
    NotFound(String),
    Conflict(String),
    Corrupt(String),
    UnsupportedVersion(String),
    Unavailable(String),
    Backend(String),
    InvalidInput(String),
}

impl NodeError {
    fn message(&self) -> String {
        match self {
            NodeError::NotFound(_) => "not found".to_string(),
            NodeError::Conflict(message)
            | NodeError::Corrupt(message)
            | NodeError::UnsupportedVersion(message)
            | NodeError::Unavailable(message)
            | NodeError::Backend(message)
            | NodeError::InvalidInput(message) => message.clone(),
        }
    }
}

enum NodeWrite {
    Created,
    AlreadyPresent,
}

impl BlobClusterStore {
    pub fn new(config: BlobClusterConfig) -> Result<Self, StoreError> {
        validate_cluster_config(&config)?;
        let endpoints: Vec<String> = config
            .endpoints
            .iter()
            .map(|endpoint| {
                Url::parse(endpoint)
                    .expect("validated")
                    .origin()
                    .ascii_serialization()
            })
            .collect();
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .connect_timeout(Duration::from_millis(config.request_timeout_ms.min(10_000)));
        if let Some(pem) = &config.ca_cert_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes())
                .map_err(|_| StoreError::Config("invalid blob CA bundle".into()))?;
            if certs.is_empty() {
                return Err(StoreError::Config("empty blob CA bundle".into()));
            }
            builder = builder.tls_built_in_root_certs(false);
            for certificate in certs {
                builder = builder.add_root_certificate(certificate);
            }
        }
        let client = builder.build().map_err(|error| {
            StoreError::Config(format!("cannot build blob HTTP client: {error}"))
        })?;
        Ok(Self {
            config,
            endpoints,
            client,
        })
    }

    pub fn config(&self) -> &BlobClusterConfig {
        &self.config
    }

    fn request_for(
        &self,
        endpoint: &str,
        method: Method,
        kind: ObjectKind,
        digest: &str,
    ) -> reqwest::RequestBuilder {
        let url = format!("{}/v1/objects/{}/{}", endpoint, kind.as_str(), digest);
        self.client
            .request(method, url)
            .bearer_auth(&self.config.auth_token)
            .header(TOKEN_HEADER, OBJECT_SCHEMA_VERSION.to_string())
    }

    async fn send_with_retry(
        &self,
        endpoint: &str,
        method: Method,
        kind: ObjectKind,
        digest: &str,
        body: Option<Bytes>,
        repair: bool,
    ) -> Result<reqwest::Response, NodeError> {
        let attempts = self.config.retry.max_attempts.max(1);
        let mut last = String::new();
        for attempt in 1..=attempts {
            let mut request = self.request_for(endpoint, method.clone(), kind, digest);
            if repair {
                request = request.header(REPAIR_HEADER, "1");
            }
            if let Some(body) = body.clone() {
                request = request
                    .header(CONTENT_TYPE, "application/octet-stream")
                    .body(body);
            }
            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    if status == StatusCode::OK {
                        return Ok(response);
                    }
                    if status == StatusCode::INTERNAL_SERVER_ERROR
                        && response
                            .headers()
                            .get(ERROR_HEADER)
                            .and_then(|value| value.to_str().ok())
                            == Some("corrupt")
                    {
                        return Err(NodeError::Corrupt(
                            "replica reports corrupt stored object".to_string(),
                        ));
                    }
                    let retryable = status == StatusCode::REQUEST_TIMEOUT
                        || status == StatusCode::TOO_MANY_REQUESTS
                        || (status.is_server_error() && status != StatusCode::INSUFFICIENT_STORAGE);
                    let message = if status == StatusCode::INSUFFICIENT_STORAGE {
                        "blob quota exhausted".to_owned()
                    } else {
                        format!("replica status {}", status.as_u16())
                    };
                    let error = match status {
                        StatusCode::NOT_FOUND => {
                            NodeError::NotFound(replica(&self.verify_response_schema(response)?)?)
                        }
                        StatusCode::CONFLICT => NodeError::Conflict(message),
                        StatusCode::PRECONDITION_FAILED => NodeError::UnsupportedVersion(message),
                        StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE => {
                            NodeError::InvalidInput(message)
                        }
                        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                            NodeError::Backend(format!("replica authentication failed: {message}"))
                        }
                        _ => NodeError::Unavailable(format!(
                            "replica returned HTTP {}: {message}",
                            status.as_u16()
                        )),
                    };
                    if retryable && attempt < attempts {
                        last = error.message();
                        sleep_retry(&self.config.retry, attempt).await;
                        continue;
                    }
                    return Err(error);
                }
                Err(error) => {
                    last = if error.is_timeout() {
                        "replica request timed out".to_string()
                    } else if error.is_connect() {
                        "replica connection failed".to_string()
                    } else {
                        "replica request failed".to_string()
                    };
                    if attempt < attempts {
                        sleep_retry(&self.config.retry, attempt).await;
                        continue;
                    }
                    return Err(NodeError::Unavailable(last));
                }
            }
        }
        Err(NodeError::Unavailable(last))
    }

    async fn put_one(
        &self,
        endpoint: &str,
        kind: ObjectKind,
        digest: &str,
        body: Bytes,
        repair: bool,
    ) -> Result<(String, NodeWrite), NodeError> {
        let response = self
            .send_with_retry(endpoint, Method::PUT, kind, digest, Some(body), repair)
            .await?;
        let response = self.verify_response_schema(response)?;
        let id = replica(&response)?;
        let text = bounded_text(response, 32)
            .await
            .map_err(|_| NodeError::Backend("invalid put response".into()))?;
        match text.trim() {
            "created" => Ok((id, NodeWrite::Created)),
            "already_present" => Ok((id, NodeWrite::AlreadyPresent)),
            _ => Err(NodeError::Backend(
                "unexpected replica write response".into(),
            )),
        }
    }

    async fn read_response_bytes(
        &self,
        response: reqwest::Response,
        kind: ObjectKind,
        digest: &str,
    ) -> Result<(ObjectInfo, Vec<u8>), NodeError> {
        let response = self.verify_response_schema(response)?;
        let length = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok());
        if length.is_some_and(|length| length > self.config.max_object_bytes) {
            return Err(NodeError::Corrupt(
                "replica object exceeds client object limit".to_string(),
            ));
        }
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| {
                NodeError::Unavailable("replica response stream failed".to_string())
            })?;
            if bytes.len() as u64 + chunk.len() as u64 > self.config.max_object_bytes {
                return Err(NodeError::Corrupt(
                    "replica response exceeds client object limit".to_string(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if length.is_some_and(|length| length != bytes.len() as u64) {
            return Err(NodeError::Corrupt(
                "replica response length does not match metadata".to_string(),
            ));
        }
        if sha256_hex(&bytes) != digest {
            return Err(NodeError::Corrupt(
                "replica response failed SHA-256 verification".to_string(),
            ));
        }
        Ok((
            ObjectInfo {
                kind,
                digest: digest.to_string(),
                size: bytes.len() as u64,
                schema_version: OBJECT_SCHEMA_VERSION,
            },
            bytes,
        ))
    }

    fn verify_response_schema(
        &self,
        response: reqwest::Response,
    ) -> Result<reqwest::Response, NodeError> {
        let raw = response
            .headers()
            .get(TOKEN_HEADER)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| {
                NodeError::Corrupt("replica response lacks schema header".to_string())
            })?;
        let version: u16 = raw
            .trim()
            .parse()
            .map_err(|_| NodeError::Corrupt("replica schema header is malformed".to_string()))?;
        if version != OBJECT_SCHEMA_VERSION {
            return Err(NodeError::UnsupportedVersion(format!(
                "replica returned schema version {version}, client supports {OBJECT_SCHEMA_VERSION}"
            )));
        }
        Ok(response)
    }

    async fn get_one(
        &self,
        endpoint: &str,
        kind: ObjectKind,
        digest: &str,
    ) -> Result<(String, Vec<u8>), NodeError> {
        let response = self
            .send_with_retry(endpoint, Method::GET, kind, digest, None, false)
            .await?;
        let id = replica(&response)?;
        self.read_response_bytes(response, kind, digest)
            .await
            .map(|(_, bytes)| (id, bytes))
    }

    async fn head_one(
        &self,
        endpoint: &str,
        kind: ObjectKind,
        digest: &str,
    ) -> Result<(String, ObjectInfo), NodeError> {
        let response = self
            .send_with_retry(endpoint, Method::HEAD, kind, digest, None, false)
            .await?;
        let response = self.verify_response_schema(response)?;
        let size = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| {
                NodeError::Corrupt("replica HEAD response lacks Content-Length".to_string())
            })?;
        if size > self.config.max_object_bytes {
            return Err(NodeError::Corrupt(
                "replica object exceeds client object limit".to_string(),
            ));
        }
        Ok((
            replica(&response)?,
            ObjectInfo {
                kind,
                digest: digest.to_string(),
                size,
                schema_version: OBJECT_SCHEMA_VERSION,
            },
        ))
    }

    async fn verified_read(
        &self,
        kind: ObjectKind,
        digest: &str,
        repair: bool,
    ) -> Result<(Vec<u8>, u64), StoreError> {
        validate_digest(digest)?;
        let mut pending = self
            .endpoints
            .iter()
            .map(|endpoint| async move { (endpoint, self.get_one(endpoint, kind, digest).await) })
            .collect::<futures_util::stream::FuturesUnordered<_>>();
        let mut valid = HashSet::new();
        let mut missing = HashSet::new();
        let mut value = None;
        let mut errors = Vec::new();
        let mut targets = Vec::new();
        while let Some((endpoint, result)) = pending.next().await {
            match result {
                Ok((id, bytes)) => {
                    valid.insert(id);
                    if value.is_none() {
                        value = Some(bytes);
                    }
                }
                Err(NodeError::NotFound(id)) => {
                    missing.insert(id);
                    targets.push(endpoint);
                }
                Err(error) => {
                    if matches!(error, NodeError::Corrupt(_)) {
                        targets.push(endpoint);
                    }
                    errors.push(error);
                }
            }
        }
        if valid.len() >= self.config.read_quorum {
            let bytes = value.expect("quorum is positive");
            let mut repaired = 0;
            if repair && !targets.is_empty() {
                let body = Bytes::copy_from_slice(&bytes);
                for endpoint in targets {
                    let (_, write) = self
                        .put_one(endpoint, kind, digest, body.clone(), true)
                        .await
                        .map_err(|e| aggregate_errors("blob repair", vec![e]))?;
                    if matches!(write, NodeWrite::Created) {
                        repaired += 1;
                    }
                }
            }
            return Ok((bytes, repaired));
        }
        if errors.iter().any(|e| matches!(e, NodeError::Corrupt(_))) {
            return Err(aggregate_errors("blob read", errors));
        }
        if valid.is_empty() && missing.len() >= self.config.read_quorum {
            return Err(StoreError::NotFound(format!("{kind} object {digest}")));
        }
        Err(aggregate_errors(
            "insufficient distinct verified replicas",
            errors,
        ))
    }
}
fn replica(response: &reqwest::Response) -> Result<String, NodeError> {
    response
        .headers()
        .get(ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_owned)
        .ok_or_else(|| NodeError::UnsupportedVersion("missing or invalid replica identity".into()))
}
async fn bounded_text(response: reqwest::Response, limit: usize) -> Result<String, StoreError> {
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|_| StoreError::Unavailable("replica control stream failed".into()))?;
        if bytes.len() + chunk.len() > limit {
            return Err(StoreError::Corrupt(
                "oversized replica control response".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes)
        .map_err(|_| StoreError::Corrupt("invalid control response encoding".into()))
}

#[async_trait]
impl ObjectStore for BlobClusterStore {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
        if bytes.len() as u64 > self.config.max_object_bytes {
            return Err(StoreError::InvalidInput(format!(
                "object size {} exceeds configured maximum {}",
                bytes.len(),
                self.config.max_object_bytes
            )));
        }
        let digest = sha256_hex(bytes);
        let body = Bytes::copy_from_slice(bytes);
        let results = join_all(self.endpoints.iter().map(|endpoint| {
            let body = body.clone();
            let digest = digest.clone();
            async move { self.put_one(endpoint, kind, &digest, body, false).await }
        }))
        .await;
        let success_count = results
            .iter()
            .filter_map(|r| r.as_ref().ok().map(|(id, _)| id))
            .collect::<HashSet<_>>()
            .len();
        if success_count < self.config.write_quorum {
            return Err(aggregate_errors(
                "blob write",
                results.into_iter().filter_map(Result::err).collect(),
            ));
        }
        let already = results
            .iter()
            .filter_map(|r| match r {
                Ok((id, NodeWrite::AlreadyPresent)) => Some(id),
                _ => None,
            })
            .collect::<HashSet<_>>()
            .len();
        let any_created = already < self.config.write_quorum;
        Ok(PutOutcome {
            info: ObjectInfo {
                kind,
                digest,
                size: bytes.len() as u64,
                schema_version: OBJECT_SCHEMA_VERSION,
            },
            status: if any_created {
                PutStatus::Created
            } else {
                PutStatus::AlreadyPresent
            },
        })
    }

    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        self.verified_read(kind, digest, false)
            .await
            .map(|(bytes, _)| bytes)
    }

    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError> {
        validate_digest(digest)?;
        let results = join_all(
            self.endpoints
                .iter()
                .map(|endpoint| async move { self.head_one(endpoint, kind, digest).await }),
        )
        .await;
        let mut valid: Option<ObjectInfo> = None;
        let mut ids = HashSet::new();
        let mut missing = HashSet::new();
        let mut errors = Vec::new();
        for result in results {
            match result {
                Ok((id, info)) => {
                    if valid.as_ref().is_some_and(|v| v != &info) {
                        return Err(StoreError::Corrupt("replica metadata disagrees".into()));
                    }
                    ids.insert(id);
                    valid = Some(info);
                }
                Err(NodeError::NotFound(id)) => {
                    missing.insert(id);
                }
                Err(error) => errors.push(error),
            }
        }
        let valid_count = ids.len();
        let not_found = missing.len();
        if valid_count >= self.config.read_quorum {
            return Ok(valid);
        }
        if errors
            .iter()
            .any(|error| matches!(error, NodeError::Corrupt(_)))
        {
            return Err(aggregate_errors("blob head", errors));
        }
        if valid_count == 0 && not_found >= self.config.read_quorum {
            return Ok(None);
        }
        if valid_count > 0 {
            return Err(StoreError::Unavailable(format!(
                "object {kind}/{digest} present on only {valid_count} replicas (read quorum {})",
                self.config.read_quorum
            )));
        }
        Err(aggregate_errors("blob head", errors))
    }
}

async fn sleep_retry(policy: &RetryPolicy, attempt: u32) {
    let exponent = attempt.saturating_sub(1).min(16);
    let delay = policy
        .base_delay_ms
        .saturating_mul(1u64 << exponent)
        .min(policy.max_delay_ms);
    tokio::time::sleep(Duration::from_millis(delay)).await;
}

fn aggregate_errors(operation: &str, errors: Vec<NodeError>) -> StoreError {
    let has = |predicate: fn(&NodeError) -> bool| errors.iter().any(predicate);
    if has(|error| matches!(error, NodeError::Conflict(_))) {
        StoreError::Conflict(format!(
            "{operation}: {}",
            first_message(&errors, |error| matches!(error, NodeError::Conflict(_)))
        ))
    } else if has(|error| matches!(error, NodeError::Corrupt(_))) {
        StoreError::Corrupt(format!(
            "{operation}: {}",
            first_message(&errors, |error| matches!(error, NodeError::Corrupt(_)))
        ))
    } else if has(|error| matches!(error, NodeError::UnsupportedVersion(_))) {
        StoreError::UnsupportedVersion(format!(
            "{operation}: {}",
            first_message(&errors, |error| matches!(
                error,
                NodeError::UnsupportedVersion(_)
            ))
        ))
    } else if has(|error| matches!(error, NodeError::Backend(_))) {
        StoreError::Backend(format!(
            "{operation}: {}",
            first_message(&errors, |error| matches!(error, NodeError::Backend(_)))
        ))
    } else if has(|error| matches!(error, NodeError::InvalidInput(_))) {
        StoreError::InvalidInput(format!(
            "{operation}: {}",
            first_message(&errors, |error| matches!(error, NodeError::InvalidInput(_)))
        ))
    } else {
        StoreError::Unavailable(format!(
            "{operation}: {}",
            errors
                .first()
                .map(NodeError::message)
                .unwrap_or_else(|| "no replica responded".to_string())
        ))
    }
}

fn first_message(errors: &[NodeError], predicate: fn(&NodeError) -> bool) -> String {
    errors
        .iter()
        .find(|error| predicate(error))
        .map(NodeError::message)
        .unwrap_or_default()
}

fn validate_cluster_config(config: &BlobClusterConfig) -> Result<(), StoreError> {
    if config.endpoints.is_empty() || config.endpoints.len() > MAX_NODES {
        return Err(StoreError::Config(format!(
            "blob cluster endpoints must contain 1..={MAX_NODES} entries"
        )));
    }
    let mut seen = HashSet::new();
    for endpoint in &config.endpoints {
        let url = Url::parse(endpoint)
            .map_err(|_| StoreError::Config("blob endpoint is not a valid URL".to_string()))?;
        match url.scheme() {
            "https" => {}
            "http"
                if config.allow_insecure_http
                    && url.host_str().is_some_and(|h| {
                        h.trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                    }) => {}
            "http" => {
                return Err(StoreError::Config(
                    "plaintext blob endpoints require allow_insecure_http=true".to_string(),
                ));
            }
            _ => {
                return Err(StoreError::Config(
                    "blob endpoint must use https (or explicitly allowed http)".to_string(),
                ));
            }
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(StoreError::Config(
                "blob endpoint must not embed credentials".to_string(),
            ));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(StoreError::Config(
                "blob endpoint must not contain query or fragment".to_string(),
            ));
        }
        if url.path() != "/" && !url.path().is_empty() {
            return Err(StoreError::Config(
                "blob endpoint must not contain a path prefix".to_string(),
            ));
        }
        if !seen.insert(url.origin().ascii_serialization()) {
            return Err(StoreError::Config("duplicate replica origin".into()));
        }
        if url.host_str().is_none() {
            return Err(StoreError::Config(
                "blob endpoint must include a host".to_string(),
            ));
        }
    }
    if !valid_secret(&config.auth_token) {
        return Err(StoreError::Config(
            "blob cluster auth_token must be 16..=4096 printable bytes".to_string(),
        ));
    }
    if config.write_quorum == 0
        || config.write_quorum > config.endpoints.len()
        || config.read_quorum == 0
        || config.read_quorum > config.endpoints.len()
    {
        return Err(StoreError::Config(
            "blob read/write quorums must be within 1..=replica count".to_string(),
        ));
    }
    if config.write_quorum != config.read_quorum
        || config.write_quorum * 2 <= config.endpoints.len()
    {
        return Err(StoreError::Config(
            "blob reads and writes require the same strict majority threshold".to_string(),
        ));
    }
    if !(100..=600_000).contains(&config.request_timeout_ms) {
        return Err(StoreError::Config(
            "blob request_timeout_ms must be between 100 and 600000".to_string(),
        ));
    }
    if config.max_object_bytes == 0 || config.max_object_bytes > 5 * 1024 * 1024 * 1024 {
        return Err(StoreError::Config(
            "blob max_object_bytes must be between 1 and 5 GiB".to_string(),
        ));
    }
    if !(1..=10).contains(&config.retry.max_attempts)
        || config.retry.base_delay_ms == 0
        || config.retry.max_delay_ms < config.retry.base_delay_ms
        || config.retry.max_delay_ms > 60_000
    {
        return Err(StoreError::Config(
            "blob retry policy is invalid".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_and_cluster_debug_redact_tokens() {
        let token = "0123456789abcdef0123456789abcdef";
        let node = BlobNodeConfig::new("127.0.0.1:9443".parse().unwrap(), "data", token);
        assert!(!format!("{node:?}").contains(token));
        let cluster = BlobClusterConfig::new(vec!["https://blob-a:9443".to_string()], token);
        assert!(!format!("{cluster:?}").contains(token));
    }

    #[test]
    fn constant_time_compare_is_exact() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
    }

    #[test]
    fn cluster_config_rejects_bad_quorum_plaintext_and_paths() {
        let token = "0123456789abcdef";
        let mut config = BlobClusterConfig::new(
            vec![
                "https://blob-a:9443".to_string(),
                "https://blob-b:9443".to_string(),
            ],
            token,
        );
        assert!(validate_cluster_config(&config).is_ok());
        config.write_quorum = 1;
        config.read_quorum = 1;
        assert!(matches!(
            validate_cluster_config(&config),
            Err(StoreError::Config(_))
        ));
        let mut config = BlobClusterConfig::new(vec!["http://127.0.0.1:9000".to_string()], token);
        assert!(matches!(
            validate_cluster_config(&config),
            Err(StoreError::Config(_))
        ));
        config.allow_insecure_http = true;
        assert!(validate_cluster_config(&config).is_ok());
        let config = BlobClusterConfig::new(vec!["https://user:pass@blob-a".to_string()], token);
        assert!(matches!(
            validate_cluster_config(&config),
            Err(StoreError::Config(_))
        ));
        let config = BlobClusterConfig::new(vec!["https://blob-a/base".to_string()], token);
        assert!(matches!(
            validate_cluster_config(&config),
            Err(StoreError::Config(_))
        ));
        let config = BlobClusterConfig::new(vec!["https://blob-a".to_string()], "short");
        assert!(matches!(
            validate_cluster_config(&config),
            Err(StoreError::Config(_))
        ));
    }

    #[test]
    fn node_config_rejects_short_token_and_partial_tls() {
        let config = BlobNodeConfig::new("127.0.0.1:9443".parse().unwrap(), "data", "short");
        assert!(matches!(
            validate_node_config(&config),
            Err(StoreError::Config(_))
        ));
        let mut config = BlobNodeConfig::new(
            "127.0.0.1:9443".parse().unwrap(),
            "data",
            "0123456789abcdef",
        );
        config.tls_cert_path = Some(PathBuf::from("cert.pem"));
        assert!(matches!(
            validate_node_config(&config),
            Err(StoreError::Config(_))
        ));
    }
}

#[test]
fn fail_closed_for_insecure_bind_duplicate_replicas_and_asymmetric_quorums() {
    let token = "0123456789abcdef";
    let mut node = BlobNodeConfig::new("0.0.0.0:9443".parse().unwrap(), "data", token);
    assert!(validate_node_config(&node).is_err());
    node.allow_insecure_http = true;
    assert!(validate_node_config(&node).is_err());
    let mut config = BlobClusterConfig::new(
        vec![
            "https://one".into(),
            "https://ONE:443/".into(),
            "https://three".into(),
        ],
        token,
    );
    assert!(validate_cluster_config(&config).is_err());
    config.endpoints[1] = "https://two".into();
    for (r, w) in [(3, 2), (1, 3), (2, 3), (3, 1)] {
        config.read_quorum = r;
        config.write_quorum = w;
        assert!(validate_cluster_config(&config).is_err());
    }
}
