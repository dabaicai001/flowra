//! HDFS object storage adapter over WebHDFS.
//!
//! Immutable content-addressed objects are staged in an HDFS `_staging`
//! directory and published with a NameNode-side atomic `RENAME` that never
//! overwrites an existing destination. Readers always verify the SHA-256 of
//! the returned bytes against the requested digest. HDFS block checksums and
//! replication are provided by the configured cluster.
//!
//! Secure WebHDFS uses HTTPS and Kerberos SPNEGO or Hadoop delegation
//! tokens. Simple authentication is restricted to explicit loopback tests.

use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use std::time::SystemTime;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_encode};
use reqwest::{Method, StatusCode, Url};
use serde_json::Value;

use crate::error::StoreError;
use crate::object::{
    OBJECT_SCHEMA_VERSION, ObjectInfo, ObjectKind, ObjectStore, PutOutcome, PutStatus, sha256_hex,
    validate_digest,
};

const HDFS_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
const MAX_PATH_BYTES: usize = 512;
const MAX_CONTROL_BYTES: usize = 64 * 1024;

/// The deployment's GSS provider creates a fresh HTTP service ticket
/// for this NameNode on each attempt. Never persist a Negotiate header.
#[async_trait]
pub trait KerberosSpnego: Send + Sync {
    async fn negotiate(&self, hostname: &str) -> Result<String, StoreError>;
}

/// Linux Kerberos via the process's current system credential cache.
/// No secrets, negotiator subprocesses or tickets in Flowra configuration.
/// Only preemptive single-round HTTP Negotiate is supported. A further
/// challenge fails closed and must never fall back to simple authentication.
#[cfg(all(feature = "kerberos", target_os = "linux"))]
pub struct SystemKerberos;

#[cfg(all(feature = "kerberos", target_os = "linux"))]
#[async_trait]
impl KerberosSpnego for SystemKerberos {
    async fn negotiate(&self, hostname: &str) -> Result<String, StoreError> {
        use base64::Engine;
        use libgssapi::{
            context::{ClientCtx, CtxFlags},
            name::Name,
            oid::{GSS_MECH_SPNEGO, GSS_NT_HOSTBASED_SERVICE},
        };
        static PERMITS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
        let permit = PERMITS.acquire().await.map_err(|_| auth_error())?;
        let name = format!("HTTP@{hostname}");
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let service = Name::new(name.as_bytes(), Some(GSS_NT_HOSTBASED_SERVICE))
                .map_err(|_| auth_error())?;
            let mut ctx = ClientCtx::new(None, service, CtxFlags::empty(), Some(GSS_MECH_SPNEGO));
            let token = ctx
                .step(None, None)
                .map_err(|_| auth_error())?
                .ok_or_else(auth_error)?;
            Ok(base64::engine::general_purpose::STANDARD.encode(&*token))
        })
        .await
        .map_err(|_| auth_error())?
    }
}

#[derive(Clone)]
pub struct HdfsCredentials(Arc<RwLock<Option<(String, SystemTime)>>>);
impl HdfsCredentials {
    pub fn new(token: String, expires: SystemTime) -> Result<Self, StoreError> {
        let credentials = Self(Arc::new(RwLock::new(None)));
        credentials.rotate(token, expires)?;
        Ok(credentials)
    }
    pub fn rotate(&self, token: String, expires: SystemTime) -> Result<(), StoreError> {
        if !valid_token(&token) || expires <= SystemTime::now() {
            return Err(StoreError::Config(
                "invalid or expired WebHDFS delegation token".into(),
            ));
        }
        *self.0.write().map_err(|_| auth_error())? = Some((token, expires));
        Ok(())
    }
    pub fn revoke(&self) -> Result<(), StoreError> {
        *self.0.write().map_err(|_| auth_error())? = None;
        Ok(())
    }
    fn current(&self) -> Result<String, StoreError> {
        self.0
            .read()
            .map_err(|_| auth_error())?
            .as_ref()
            .filter(|(_, expiry)| *expiry > SystemTime::now())
            .map(|(token, _)| token.clone())
            .ok_or_else(auth_error)
    }
}
fn auth_error() -> StoreError {
    StoreError::Backend("WebHDFS credential unavailable or expired".into())
}
fn valid_token(t: &str) -> bool {
    !t.is_empty()
        && t.len() <= 16384
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_=+/".contains(&b))
}
fn loopback(url: &Url) -> bool {
    url.host_str().is_some_and(|h| {
        h.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    })
}
async fn control_body(response: reqwest::Response) -> Result<String, StoreError> {
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk
            .map_err(|_| StoreError::Unavailable("WebHDFS control stream interrupted".into()))?;
        if body.len() + chunk.len() > MAX_CONTROL_BYTES {
            return Err(StoreError::Corrupt(
                "oversized WebHDFS control response".into(),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body)
        .map_err(|_| StoreError::Corrupt("invalid WebHDFS response encoding".into()))
}

#[derive(Clone)]
pub struct HdfsConfig {
    pub namenode_url: String,
    /// HDFS directory prefix, e.g. `/flowra` (or `/`).
    pub base_path: String,
    pub user: String,
    pub allow_insecure_http: bool,
    pub request_timeout_ms: u64,
    pub max_object_bytes: u64,
    pub retry: crate::s3::RetryPolicy,
    pub ca_cert_pem: Option<String>,
    pub delegation: Option<HdfsCredentials>,
    pub spnego: Option<Arc<dyn KerberosSpnego>>,
    /// Exact HTTPS origins trusted to receive DataNode requests.
    pub datanode_origins: Vec<String>,
}

impl HdfsConfig {
    pub fn new(
        namenode_url: impl Into<String>,
        base_path: impl Into<String>,
        user: impl Into<String>,
    ) -> Self {
        Self {
            namenode_url: namenode_url.into(),
            base_path: base_path.into(),
            user: user.into(),
            allow_insecure_http: false,
            request_timeout_ms: 30_000,
            max_object_bytes: 512 * 1024 * 1024,
            retry: crate::s3::RetryPolicy::default(),
            ca_cert_pem: None,
            delegation: None,
            spnego: None,
            datanode_origins: Vec::new(),
        }
    }
}

impl fmt::Debug for HdfsConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HdfsConfig")
            .field("namenode_url", &"<configured>")
            .field("base_path", &self.base_path)
            .field("user", &self.user)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_object_bytes", &self.max_object_bytes)
            .field("retry", &self.retry)
            .field("ca_cert_pem", &self.ca_cert_pem.as_ref().map(|_| "<set>"))
            .finish()
    }
}

pub struct HdfsObjectStore {
    config: HdfsConfig,
    namenode: String,
    root: String,
    client: reqwest::Client,
}

impl fmt::Debug for HdfsObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HdfsObjectStore")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl HdfsObjectStore {
    pub fn new(config: HdfsConfig) -> Result<Self, StoreError> {
        validate_hdfs_config(&config)?;
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .connect_timeout(Duration::from_millis(config.request_timeout_ms.min(10_000)));
        if let Some(pem) = &config.ca_cert_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes())
                .map_err(|_| StoreError::Config("invalid WebHDFS CA bundle".into()))?;
            if certs.is_empty() {
                return Err(StoreError::Config("empty WebHDFS CA bundle".into()));
            }
            builder = builder.tls_built_in_root_certs(false);
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        let client = builder.build().map_err(|error| {
            StoreError::Config(format!("cannot build HDFS HTTP client: {error}"))
        })?;
        let namenode = config.namenode_url.trim_end_matches('/').to_string();
        let root = config.base_path.trim_end_matches('/').to_string();
        Ok(Self {
            config,
            namenode,
            root,
            client,
        })
    }

    pub fn config(&self) -> &HdfsConfig {
        &self.config
    }

    fn object_path(&self, kind: ObjectKind, digest: &str) -> String {
        format!("{}/objects/v1/{}/{}", self.root, kind.as_str(), digest)
    }

    fn staging_path(&self, digest: &str) -> Result<String, StoreError> {
        let mut buf = [0u8; 16];
        getrandom::fill(&mut buf)
            .map_err(|_| StoreError::Unavailable("cannot allocate staging ID".into()))?;
        let nonce = u128::from_be_bytes(buf);
        Ok(format!(
            "{}/objects/v1/_staging/upload-{nonce:032x}-{digest}",
            self.root
        ))
    }

    fn webhdfs_url(
        &self,
        path: &str,
        operation: &str,
        extra: &[(&str, &str)],
    ) -> Result<Url, StoreError> {
        let encoded = encode_hdfs_path(path)?;
        let base = format!("{}/webhdfs/v1{encoded}", self.namenode);
        let mut url =
            Url::parse(&base).map_err(|_| StoreError::Config("invalid WebHDFS URL".to_string()))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("op", operation);
            if self.config.allow_insecure_http {
                query.append_pair("user.name", &self.config.user);
            }
            for (name, value) in extra {
                query.append_pair(name, value);
            }
        }
        Ok(url)
    }

    fn validate_redirect(
        &self,
        location: &str,
        original: &Url,
        op: &str,
    ) -> Result<Url, StoreError> {
        let url = Url::parse(location)
            .map_err(|_| StoreError::Backend("WebHDFS redirect has an invalid URL".to_string()))?;
        validate_scheme(&url, self.config.allow_insecure_http)?;
        let allowed = if self.config.allow_insecure_http {
            loopback(&url) && url.scheme() == "http"
        } else {
            self.config
                .datanode_origins
                .iter()
                .any(|origin| Url::parse(origin).is_ok_and(|u| u.origin() == url.origin()))
        };
        let params = |key: &str| {
            url.query_pairs()
                .filter(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.into_owned())
                .collect::<Vec<_>>()
        };
        if !allowed
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.path() != original.path()
            || params("op") != [op]
            || (op == "CREATE" && params("overwrite") != ["false"])
            || (!self.config.allow_insecure_http
                && (!params("user.name").is_empty()
                    || !params("doas").is_empty()
                    || params("delegation").len() != 1
                    || !valid_token(&params("delegation")[0])))
        {
            return Err(StoreError::Backend("untrusted WebHDFS redirect".into()));
        }
        Ok(url)
    }

    async fn send_resilient(
        &self,
        method: Method,
        url: Url,
        body: Option<Bytes>,
        retryable: bool,
    ) -> Result<reqwest::Response, StoreError> {
        let attempts = if retryable {
            self.config.retry.max_attempts.max(1)
        } else {
            1
        };
        let mut last = String::new();
        for attempt in 1..=attempts {
            let mut target = url.clone();
            let mut header = None;
            if !self.config.allow_insecure_http {
                if let Some(credential) = &self.config.delegation {
                    let token = credential.current()?;
                    let fields: Vec<_> = target
                        .query_pairs()
                        .filter(|(k, _)| !k.eq_ignore_ascii_case("delegation"))
                        .map(|(k, v)| (k.into_owned(), v.into_owned()))
                        .collect();
                    target
                        .query_pairs_mut()
                        .clear()
                        .extend_pairs(fields)
                        .append_pair("delegation", &token);
                } else if !target.query_pairs().any(|(k, _)| k == "delegation") {
                    let provider = self.config.spnego.as_ref().ok_or_else(auth_error)?;
                    let token = tokio::time::timeout(
                        Duration::from_millis(self.config.request_timeout_ms),
                        provider.negotiate(target.host_str().ok_or_else(auth_error)?),
                    )
                    .await
                    .map_err(|_| auth_error())?
                    .map_err(|_| auth_error())?;
                    if !valid_token(&token) {
                        return Err(auth_error());
                    }
                    let mut auth =
                        reqwest::header::HeaderValue::from_str(&format!("Negotiate {token}"))
                            .map_err(|_| auth_error())?;
                    auth.set_sensitive(true);
                    header = Some(auth);
                }
            }
            let mut request = self.client.request(method.clone(), target);
            if let Some(auth) = header {
                request = request.header(reqwest::header::AUTHORIZATION, auth);
            }
            if let Some(body) = body.clone() {
                request = request
                    .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
                    .body(body);
            }
            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    let retryable_status = status == StatusCode::REQUEST_TIMEOUT
                        || status == StatusCode::TOO_MANY_REQUESTS
                        || status.is_server_error();
                    if retryable_status && retryable && attempt < attempts {
                        last = format!("HDFS HTTP {}", status.as_u16());
                        drop(response);
                        sleep_retry(&self.config.retry, attempt).await;
                        continue;
                    }
                    return Ok(response);
                }
                Err(error) => {
                    last = if error.is_timeout() {
                        "HDFS request timed out".to_string()
                    } else if error.is_connect() {
                        "HDFS connection failed".to_string()
                    } else {
                        "HDFS request failed".to_string()
                    };
                    if retryable && attempt < attempts {
                        sleep_retry(&self.config.retry, attempt).await;
                        continue;
                    }
                    return Err(StoreError::Unavailable(last));
                }
            }
        }
        Err(StoreError::Unavailable(last))
    }

    async fn failure(&self, operation: &str, response: reqwest::Response) -> StoreError {
        let status = response.status();
        let body = control_body(response).await.unwrap_or_default();
        let exception = parse_remote_exception(&body);
        // Hadoop exceptions can echo request URLs, including delegation credentials.
        let context = format!("{operation} (HTTP {})", status.as_u16());
        if status == StatusCode::NOT_FOUND || exception_is_missing(&exception) {
            return StoreError::NotFound(context);
        }
        if status == StatusCode::CONFLICT || exception_is_exists(&exception) {
            return StoreError::Conflict(context);
        }
        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => StoreError::Backend(context),
            StatusCode::BAD_REQUEST => StoreError::InvalidInput(context),
            status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
                StoreError::Unavailable(context)
            }
            _ => StoreError::Backend(context),
        }
    }

    async fn get_file_status(&self, path: &str) -> Result<Option<u64>, StoreError> {
        let url = self.webhdfs_url(path, "GETFILESTATUS", &[])?;
        let response = self.send_resilient(Method::GET, url, None, true).await?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let error = self.failure("get HDFS file status", response).await;
            return match error {
                StoreError::NotFound(_) => Ok(None),
                other => Err(other),
            };
        }
        let body = control_body(response).await?;
        let value: Value = serde_json::from_str(&body).map_err(|_| {
            StoreError::Backend("HDFS status response is not valid JSON".to_string())
        })?;
        let file_status = value.get("FileStatus").ok_or_else(|| {
            StoreError::Backend("HDFS status response lacks FileStatus".to_string())
        })?;
        let file_type = file_status
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| StoreError::Corrupt("missing HDFS file type".into()))?;
        if file_type != "FILE" {
            return Err(StoreError::Corrupt(format!(
                "HDFS path {path} is a {file_type}, not a file"
            )));
        }
        Ok(Some(
            file_status
                .get("length")
                .and_then(Value::as_u64)
                .ok_or_else(|| StoreError::Corrupt("missing HDFS file size".into()))?,
        ))
    }

    async fn mkdirs(&self, path: &str) -> Result<(), StoreError> {
        let url = self.webhdfs_url(path, "MKDIRS", &[])?;
        let response = self.send_resilient(Method::PUT, url, None, true).await?;
        if !response.status().is_success() {
            return Err(self.failure("create HDFS directory", response).await);
        }
        let body = control_body(response).await?;
        if serde_json::from_str::<Value>(&body)
            .ok()
            .and_then(|v| v["boolean"].as_bool())
            != Some(true)
        {
            return Err(StoreError::Backend("HDFS directory creation failed".into()));
        }
        Ok(())
    }

    async fn rename(&self, source: &str, destination: &str) -> Result<bool, StoreError> {
        let url = self.webhdfs_url(source, "RENAME", &[("destination", destination)])?;
        let response = self.send_resilient(Method::PUT, url, None, true).await?;
        if !response.status().is_success() {
            let error = self.failure("rename HDFS object", response).await;
            return match error {
                StoreError::NotFound(_) => Ok(false),
                other => Err(other),
            };
        }
        let body = control_body(response).await.unwrap_or_default();
        Ok(serde_json::from_str::<Value>(&body)
            .ok()
            .and_then(|value| value.get("boolean").and_then(Value::as_bool))
            .unwrap_or(false))
    }

    async fn delete(&self, path: &str) {
        if let Ok(url) = self.webhdfs_url(path, "DELETE", &[("recursive", "false")]) {
            let _ = self.send_resilient(Method::DELETE, url, None, true).await;
        }
    }

    async fn create_file(&self, path: &str, bytes: &[u8]) -> Result<(), StoreError> {
        let url = self.webhdfs_url(
            path,
            "CREATE",
            &[("overwrite", "false"), ("createparent", "true")],
        )?;
        let first = self
            .send_resilient(Method::PUT, url.clone(), None, true)
            .await?;
        let status = first.status();
        let response = if status == StatusCode::TEMPORARY_REDIRECT
            || status == StatusCode::PERMANENT_REDIRECT
        {
            let location = first
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| {
                    StoreError::Backend("WebHDFS CREATE redirect has no Location".to_string())
                })?
                .to_string();
            let redirect = self.validate_redirect(&location, &url, "CREATE")?;
            self.send_resilient(
                Method::PUT,
                redirect,
                Some(Bytes::copy_from_slice(bytes)),
                false,
            )
            .await?
        } else if first.status().is_success() {
            return Err(StoreError::Backend(
                "WebHDFS CREATE did not redirect to a DataNode".into(),
            ));
        } else {
            first
        };
        if response.status() == StatusCode::CREATED {
            Ok(())
        } else {
            Err(self.failure("create HDFS staging file", response).await)
        }
    }

    async fn read_verified(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        let path = self.object_path(kind, digest);
        let url = self.webhdfs_url(&path, "OPEN", &[])?;
        let first = self
            .send_resilient(Method::GET, url.clone(), None, true)
            .await?;
        let status = first.status();
        if status == StatusCode::NOT_FOUND {
            return Err(StoreError::NotFound(format!("{kind} object {digest}")));
        }
        let response = if status == StatusCode::TEMPORARY_REDIRECT
            || status == StatusCode::PERMANENT_REDIRECT
        {
            let location = first
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| {
                    StoreError::Backend("WebHDFS OPEN redirect has no Location".to_string())
                })?
                .to_string();
            let redirect = self.validate_redirect(&location, &url, "OPEN")?;
            self.send_resilient(Method::GET, redirect, None, true)
                .await?
        } else {
            first
        };
        if response.status() == StatusCode::NOT_FOUND {
            return Err(StoreError::NotFound(format!("{kind} object {digest}")));
        }
        if !response.status().is_success() {
            return Err(self.failure("open HDFS object", response).await);
        }
        let expected_size = response
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok());
        if expected_size.is_some_and(|size| size > self.config.max_object_bytes) {
            return Err(StoreError::Corrupt(
                "HDFS object exceeds configured maximum".to_string(),
            ));
        }
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk
                .map_err(|_| StoreError::Unavailable("HDFS response stream failed".to_string()))?;
            if bytes.len() as u64 + chunk.len() as u64 > self.config.max_object_bytes {
                return Err(StoreError::Corrupt(
                    "HDFS object exceeds configured maximum".to_string(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if let Some(expected_size) = expected_size
            && bytes.len() as u64 != expected_size
        {
            return Err(StoreError::Corrupt(
                "HDFS object length does not match response metadata".to_string(),
            ));
        }
        let actual = sha256_hex(&bytes);
        if actual != digest {
            return Err(StoreError::Corrupt(format!(
                "HDFS object {kind}/{digest} failed SHA-256 verification (got {actual})"
            )));
        }
        Ok(bytes)
    }
}

#[async_trait]
impl ObjectStore for HdfsObjectStore {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
        if bytes.len() as u64 > self.config.max_object_bytes {
            return Err(StoreError::InvalidInput(format!(
                "object size {} exceeds configured maximum {}",
                bytes.len(),
                self.config.max_object_bytes
            )));
        }
        let digest = sha256_hex(bytes);
        let final_path = self.object_path(kind, &digest);
        if self.get_file_status(&final_path).await?.is_some() {
            let existing = self.read_verified(kind, &digest).await?;
            if existing.len() != bytes.len() {
                return Err(StoreError::Conflict(format!(
                    "existing {kind} object {digest} has unexpected size"
                )));
            }
            return Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest,
                    size: bytes.len() as u64,
                    schema_version: OBJECT_SCHEMA_VERSION,
                },
                status: PutStatus::AlreadyPresent,
            });
        }
        let parent = final_path
            .rsplit_once('/')
            .map(|(parent, _)| parent)
            .unwrap_or(&self.root);
        let staging_dir = format!("{}/objects/v1/_staging", self.root);
        self.mkdirs(parent).await?;
        self.mkdirs(&staging_dir).await?;
        let staging = self.staging_path(&digest)?;
        if let Err(error) = self.create_file(&staging, bytes).await {
            if !matches!(error, StoreError::Conflict(_)) {
                self.delete(&staging).await;
            }
            return Err(error);
        }
        let renamed = match self.rename(&staging, &final_path).await {
            Ok(renamed) => renamed,
            Err(error) => {
                self.delete(&staging).await;
                return Err(error);
            }
        };
        if renamed {
            return Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest,
                    size: bytes.len() as u64,
                    schema_version: OBJECT_SCHEMA_VERSION,
                },
                status: PutStatus::Created,
            });
        }
        self.delete(&staging).await;
        if self.get_file_status(&final_path).await?.is_some() {
            let existing = self.read_verified(kind, &digest).await?;
            if existing.len() != bytes.len() {
                return Err(StoreError::Conflict(format!(
                    "existing {kind} object {digest} has unexpected size"
                )));
            }
            Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest,
                    size: bytes.len() as u64,
                    schema_version: OBJECT_SCHEMA_VERSION,
                },
                status: PutStatus::AlreadyPresent,
            })
        } else {
            Err(StoreError::Conflict(format!(
                "HDFS atomic rename of {kind}/{digest} did not publish an object"
            )))
        }
    }

    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        validate_digest(digest)?;
        self.read_verified(kind, digest).await
    }

    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError> {
        validate_digest(digest)?;
        let path = self.object_path(kind, digest);
        let Some(length) = self.get_file_status(&path).await? else {
            return Ok(None);
        };
        if length > self.config.max_object_bytes {
            return Err(StoreError::Corrupt(
                "HDFS object exceeds configured maximum".to_string(),
            ));
        }
        Ok(Some(ObjectInfo {
            kind,
            digest: digest.to_string(),
            size: length,
            schema_version: OBJECT_SCHEMA_VERSION,
        }))
    }
}

fn validate_hdfs_config(config: &HdfsConfig) -> Result<(), StoreError> {
    let url = Url::parse(&config.namenode_url)
        .map_err(|_| StoreError::Config("namenode_url is not a valid URL".to_string()))?;
    validate_scheme(&url, config.allow_insecure_http)?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(StoreError::Config(
            "namenode_url must not embed credentials".to_string(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(StoreError::Config(
            "namenode_url must not contain query or fragment".to_string(),
        ));
    }
    if url.path() != "/" && !url.path().is_empty() {
        return Err(StoreError::Config(
            "namenode_url must not contain a path".to_string(),
        ));
    }
    if url.host_str().is_none() {
        return Err(StoreError::Config(
            "namenode_url must include a host".to_string(),
        ));
    }
    if config.allow_insecure_http {
        if !loopback(&url)
            || url.scheme() != "http"
            || config.spnego.is_some()
            || config.delegation.is_some()
        {
            return Err(StoreError::Config(
                "simple WebHDFS is limited to explicit HTTP loopback fixtures".into(),
            ));
        }
    } else {
        if config.spnego.is_some() == config.delegation.is_some()
            || config.datanode_origins.is_empty()
        {
            return Err(StoreError::Config("HTTPS WebHDFS requires either SPNEGO or delegation credentials and trusted DataNode origins".into()));
        }
        for origin in &config.datanode_origins {
            if !Url::parse(origin).is_ok_and(|u| {
                u.scheme() == "https"
                    && u.path() == "/"
                    && u.username().is_empty()
                    && u.password().is_none()
                    && u.query().is_none()
                    && u.fragment().is_none()
            }) {
                return Err(StoreError::Config("invalid DataNode HTTPS origin".into()));
            }
        }
    }
    validate_hdfs_base_path(&config.base_path)?;
    if config.base_path.len() + "/objects/v1/_staging/upload-".len() + 32 + 1 + 64 > MAX_PATH_BYTES
    {
        return Err(StoreError::Config(
            "base_path leaves no space for a staging key".into(),
        ));
    }
    if config.user.is_empty()
        || config.user.len() > 256
        || config
            .user
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(StoreError::Config(
            "HDFS user must be 1..=256 printable non-whitespace bytes".to_string(),
        ));
    }
    if !(100..=600_000).contains(&config.request_timeout_ms) {
        return Err(StoreError::Config(
            "HDFS request_timeout_ms must be between 100 and 600000".to_string(),
        ));
    }
    if config.max_object_bytes == 0 || config.max_object_bytes > 5 * 1024 * 1024 * 1024 {
        return Err(StoreError::Config(
            "HDFS max_object_bytes must be between 1 and 5 GiB".to_string(),
        ));
    }
    if !(1..=10).contains(&config.retry.max_attempts)
        || config.retry.base_delay_ms == 0
        || config.retry.max_delay_ms < config.retry.base_delay_ms
        || config.retry.max_delay_ms > 60_000
    {
        return Err(StoreError::Config(
            "HDFS retry policy is invalid".to_string(),
        ));
    }
    Ok(())
}

fn validate_scheme(url: &Url, allow_insecure_http: bool) -> Result<(), StoreError> {
    match url.scheme() {
        "https" => Ok(()),
        "http" if allow_insecure_http => Ok(()),
        "http" => Err(StoreError::Config(
            "plaintext HDFS endpoints require allow_insecure_http=true".to_string(),
        )),
        _ => Err(StoreError::Config(
            "HDFS endpoint must use https (or explicitly allowed http)".to_string(),
        )),
    }
}

fn validate_hdfs_base_path(path: &str) -> Result<(), StoreError> {
    if path.is_empty() || path.len() > MAX_PATH_BYTES || !path.starts_with('/') {
        return Err(StoreError::Config(
            "HDFS base_path must start with '/' and be at most 512 bytes".to_string(),
        ));
    }
    if path == "/" {
        return Ok(());
    }
    for segment in path.strip_suffix('/').unwrap_or(path).split('/').skip(1) {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(StoreError::Config(
                "HDFS base_path contains an empty or relative segment".to_string(),
            ));
        }
        if !segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(StoreError::Config(
                "HDFS base_path segments may contain only [A-Za-z0-9._-]".to_string(),
            ));
        }
    }
    Ok(())
}

fn encode_hdfs_path(path: &str) -> Result<String, StoreError> {
    if !path.starts_with('/') || path.len() > MAX_PATH_BYTES {
        return Err(StoreError::InvalidInput(
            "HDFS path must start with '/' and stay within bounds".to_string(),
        ));
    }
    let mut encoded = String::new();
    for segment in path.split('/').skip(1) {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(StoreError::InvalidInput(
                "HDFS path contains an empty or relative segment".to_string(),
            ));
        }
        encoded.push('/');
        encoded.push_str(&percent_encode(segment.as_bytes(), HDFS_ENCODE_SET).to_string());
    }
    if encoded.is_empty() {
        encoded.push('/');
    }
    Ok(encoded)
}

fn parse_remote_exception(body: &str) -> Option<(String, String)> {
    let value: Value = serde_json::from_str(body).ok()?;
    let exception = value.get("RemoteException")?;
    let name = exception
        .get("exception")
        .and_then(Value::as_str)
        .unwrap_or("RemoteException")
        .to_string();
    let message = exception
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    Some((name, message))
}

fn exception_is_missing(exception: &Option<(String, String)>) -> bool {
    exception
        .as_ref()
        .is_some_and(|(name, _)| name == "FileNotFoundException" || name == "PathNotFoundException")
}

fn exception_is_exists(exception: &Option<(String, String)>) -> bool {
    exception
        .as_ref()
        .is_some_and(|(name, _)| name == "FileAlreadyExistsException")
}

async fn sleep_retry(policy: &crate::s3::RetryPolicy, attempt: u32) {
    let exponent = attempt.saturating_sub(1).min(16);
    let delay = policy
        .base_delay_ms
        .saturating_mul(1u64 << exponent)
        .min(policy.max_delay_ms);
    tokio::time::sleep(Duration::from_millis(delay)).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hdfs_config_validation_rejects_bad_values() {
        let mut config = HdfsConfig::new("http://127.0.0.1:9870", "/flowra", "flowra");
        assert!(matches!(
            validate_hdfs_config(&config),
            Err(StoreError::Config(_))
        ));
        config.allow_insecure_http = true;
        assert!(validate_hdfs_config(&config).is_ok());
        let mut config = HdfsConfig::new("https://nn.internal:9871/", "/flowra", "flowra");
        assert!(validate_hdfs_config(&config).is_err());
        config.delegation = Some(
            HdfsCredentials::new(
                "fixture".into(),
                SystemTime::now() + Duration::from_secs(60),
            )
            .unwrap(),
        );
        config
            .datanode_origins
            .push("https://dn.internal:9865".into());
        assert!(validate_hdfs_config(&config).is_ok());
        config.base_path = "/flowra/../other".to_string();
        assert!(validate_hdfs_config(&config).is_err());
        config.base_path = "relative".to_string();
        assert!(validate_hdfs_config(&config).is_err());
        let config = HdfsConfig::new("https://user:pass@nn:9871", "/flowra", "flowra");
        assert!(validate_hdfs_config(&config).is_err());
        let config = HdfsConfig::new("https://nn:9871", "/flowra", "");
        assert!(validate_hdfs_config(&config).is_err());
    }

    #[test]
    fn hdfs_path_encoding_is_segment_safe() {
        assert_eq!(encode_hdfs_path("/a/b-c_d.e").unwrap(), "/a/b-c_d.e");
        assert!(encode_hdfs_path("no-leading-slash").is_err());
        assert!(encode_hdfs_path("/a//b").is_err());
        assert!(encode_hdfs_path("/a/../b").is_err());
    }

    #[test]
    fn hdfs_remote_exception_parsing() {
        let body = r#"{"RemoteException":{"exception":"FileNotFoundException","message":"File /x does not exist."}}"#;
        let parsed = parse_remote_exception(body).unwrap();
        assert_eq!(parsed.0, "FileNotFoundException");
        assert!(exception_is_missing(&Some(parsed)));
        assert!(!exception_is_exists(&None));
    }
}

#[cfg(test)]
mod protocol_tests {
    use super::*;
    #[tokio::test]
    async fn create_must_send_the_body_before_publish() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = HdfsConfig::new(
            format!("http://{}", listener.local_addr().unwrap()),
            "/flowra",
            "alice",
        );
        cfg.allow_insecure_http = true;
        let store = HdfsObjectStore::new(cfg).unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0; 2048];
            let n = stream.read(&mut buf).await.unwrap();
            assert!(String::from_utf8_lossy(&buf[..n]).contains("op=CREATE"));
            stream
                .write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });
        assert!(store.create_file("/test", b"nonempty").await.is_err());
        task.await.unwrap();
    }
    #[test]
    fn validate_origins_and_paths() {
        let mut cfg = HdfsConfig::new("https://nn", "/flowra", "test");
        cfg.delegation = Some(
            HdfsCredentials::new(
                "fixture".into(),
                SystemTime::now() + Duration::from_secs(120),
            )
            .unwrap(),
        );
        cfg.datanode_origins.push("https://dn".into());
        let s = HdfsObjectStore::new(cfg).unwrap();
        let original = s.webhdfs_url("/test", "CREATE", &[]).unwrap();
        let dest = "https://dn/webhdfs/v1/test?op=CREATE&overwrite=false&delegation=fixture";
        assert!(s.validate_redirect(dest, &original, "CREATE").is_ok());
        for bad in [
            dest.replace("https", "http"),
            dest.replace("dn", "dn.invalid"),
            dest.replace("test", "other"),
            dest.replace("false", "true"),
            format!("{dest}&op=DELETE"),
            format!("{dest}&user.name=test"),
        ] {
            assert!(s.validate_redirect(&bad, &original, "CREATE").is_err());
        }
        assert!(validate_hdfs_base_path("/a//").is_err());
        let mut remote = HdfsConfig::new("http://nn", "/test", "alice");
        remote.allow_insecure_http = true;
        assert!(HdfsObjectStore::new(remote).is_err());
    }
}
