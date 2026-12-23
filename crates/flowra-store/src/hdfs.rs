//! HDFS object storage adapter over WebHDFS.
//!
//! Immutable content-addressed objects are staged in an HDFS `_staging`
//! directory and published with a NameNode-side atomic `RENAME` that never
//! overwrites an existing destination. Readers always verify the SHA-256 of
//! the returned bytes against the requested digest. HDFS block checksums and
//! replication are provided by the configured cluster.
//!
//! The adapter uses WebHDFS simple `user.name` authentication in this
//! phase; production Kerberos/SPNEGO, delegation-token policy and TLS
//! identity are part of P03. HTTPS endpoints are the default and plaintext
//! HTTP requires an explicit `allow_insecure_http` acknowledgement.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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
static UPLOAD_COUNTER: AtomicU64 = AtomicU64::new(1);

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
        }
    }
}

impl fmt::Debug for HdfsConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HdfsConfig")
            .field("namenode_url", &self.namenode_url)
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
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .connect_timeout(Duration::from_millis(config.request_timeout_ms.min(10_000)));
        if let Some(pem) = &config.ca_cert_pem {
            let certificate = reqwest::Certificate::from_pem(pem.as_bytes()).map_err(|_| {
                StoreError::Config("ca_cert_pem is not a valid PEM certificate".to_string())
            })?;
            builder = builder.add_root_certificate(certificate);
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

    fn staging_path(&self, digest: &str) -> String {
        let nonce = format!(
            "{}-{}-{}",
            std::process::id(),
            UPLOAD_COUNTER.fetch_add(1, Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        );
        format!("{}/objects/v1/_staging/upload-{nonce}-{digest}", self.root)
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
            query.append_pair("user.name", &self.config.user);
            for (name, value) in extra {
                query.append_pair(name, value);
            }
        }
        Ok(url)
    }

    fn validate_redirect(&self, location: &str) -> Result<Url, StoreError> {
        let url = Url::parse(location)
            .map_err(|_| StoreError::Backend("WebHDFS redirect has an invalid URL".to_string()))?;
        validate_scheme(&url, self.config.allow_insecure_http)?;
        if url.host_str().is_none() {
            return Err(StoreError::Backend(
                "WebHDFS redirect has no host".to_string(),
            ));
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
            let mut request = self.client.request(method.clone(), url.clone());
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
        let body = response.text().await.unwrap_or_default();
        let exception = parse_remote_exception(&body);
        let detail = exception
            .as_ref()
            .map(|(name, message)| format!("{name}: {message}"))
            .unwrap_or_else(|| body.chars().take(160).collect::<String>());
        let context = format!("{operation} (HTTP {}): {detail}", status.as_u16());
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
        let body = response
            .text()
            .await
            .map_err(|_| StoreError::Unavailable("cannot read HDFS status response".to_string()))?;
        let value: Value = serde_json::from_str(&body).map_err(|_| {
            StoreError::Backend("HDFS status response is not valid JSON".to_string())
        })?;
        let file_status = value.get("FileStatus").ok_or_else(|| {
            StoreError::Backend("HDFS status response lacks FileStatus".to_string())
        })?;
        let file_type = file_status
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("FILE");
        if file_type != "FILE" {
            return Err(StoreError::Corrupt(format!(
                "HDFS path {path} is a {file_type}, not a file"
            )));
        }
        Ok(Some(
            file_status
                .get("length")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        ))
    }

    async fn mkdirs(&self, path: &str) -> Result<(), StoreError> {
        let url = self.webhdfs_url(path, "MKDIRS", &[])?;
        let response = self.send_resilient(Method::PUT, url, None, true).await?;
        if !response.status().is_success() {
            return Err(self.failure("create HDFS directory", response).await);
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
        let body = response.text().await.unwrap_or_default();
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
        let first = self.send_resilient(Method::PUT, url, None, true).await?;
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
            let redirect = self.validate_redirect(&location)?;
            self.send_resilient(
                Method::PUT,
                redirect,
                Some(Bytes::copy_from_slice(bytes)),
                false,
            )
            .await?
        } else {
            first
        };
        if response.status().is_success() {
            Ok(())
        } else {
            Err(self.failure("create HDFS staging file", response).await)
        }
    }

    async fn read_verified(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        let path = self.object_path(kind, digest);
        let url = self.webhdfs_url(&path, "OPEN", &[])?;
        let first = self.send_resilient(Method::GET, url, None, true).await?;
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
            let redirect = self.validate_redirect(&location)?;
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
        let staging = self.staging_path(&digest);
        if let Err(error) = self.create_file(&staging, bytes).await {
            self.delete(&staging).await;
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
    validate_hdfs_base_path(&config.base_path)?;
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
    for segment in path.trim_end_matches('/').split('/').skip(1) {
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
