//! S3-compatible immutable, content-addressed object store adapter.
//!
//! The adapter speaks path-style or virtual-host-style S3 over HTTPS,
//! signs every request with SigV4, verifies SHA-256 on reads, and uses
//! conditional PUT / conditional multipart completion together with
//! read-back verification so duplicate requests are idempotent and partial
//! or conflicting writes are never published as complete objects.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_encode};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, StatusCode, Url};
use sha2::Sha256;
use time::OffsetDateTime;

use crate::error::StoreError;
use crate::object::{
    OBJECT_SCHEMA_VERSION, ObjectInfo, ObjectKind, ObjectStore, PutOutcome, PutStatus, object_key,
    sha256_hex, validate_digest,
};

const META_SCHEMA: &str = "x-amz-meta-flowra-schema";
const META_KIND: &str = "x-amz-meta-flowra-kind";
const META_SHA256: &str = "x-amz-meta-flowra-sha256";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
/// S3 requires every part except the last to be at least 5 MiB.
pub const MIN_MULTIPART_PART_BYTES: usize = 5 * 1024 * 1024;
const MAX_PARTS: usize = 10_000;
const AWS_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_delay_ms: 100,
            max_delay_ms: 2_000,
        }
    }
}

impl RetryPolicy {
    fn validate(&self) -> Result<(), StoreError> {
        if !(1..=10).contains(&self.max_attempts) {
            return Err(StoreError::Config(
                "retry.max_attempts must be between 1 and 10".to_string(),
            ));
        }
        if self.base_delay_ms == 0 || self.max_delay_ms < self.base_delay_ms {
            return Err(StoreError::Config(
                "retry delays must be positive and max_delay_ms >= base_delay_ms".to_string(),
            ));
        }
        if self.max_delay_ms > 60_000 {
            return Err(StoreError::Config(
                "retry.max_delay_ms must not exceed 60000".to_string(),
            ));
        }
        Ok(())
    }

    fn delay_ms(&self, attempt: u32) -> u64 {
        let exponent = attempt.saturating_sub(1).min(16);
        self.base_delay_ms
            .saturating_mul(1u64 << exponent)
            .min(self.max_delay_ms)
    }
}

/// S3 endpoint configuration. Access keys are held in memory and redacted
/// from `Debug`; production callers should load them from an external secret
/// store (P03) rather than committing them to config files.
#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub prefix: Option<String>,
    pub path_style: bool,
    /// Explicit acknowledgement required to use plaintext HTTP. HTTPS is the
    /// default and plaintext endpoints are rejected otherwise.
    pub allow_insecure_http: bool,
    pub request_timeout_ms: u64,
    pub max_object_bytes: u64,
    pub multipart_threshold: usize,
    pub part_size: usize,
    pub retry: RetryPolicy,
    /// Optional PEM certificate added to the trust roots for a private CA.
    pub extra_ca_pem: Option<String>,
}

impl S3Config {
    pub fn new(
        endpoint: impl Into<String>,
        region: impl Into<String>,
        bucket: impl Into<String>,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            region: region.into(),
            bucket: bucket.into(),
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
            prefix: None,
            path_style: true,
            allow_insecure_http: false,
            request_timeout_ms: 30_000,
            max_object_bytes: 512 * 1024 * 1024,
            multipart_threshold: 8 * 1024 * 1024,
            part_size: 8 * 1024 * 1024,
            retry: RetryPolicy::default(),
            extra_ca_pem: None,
        }
    }
}

impl fmt::Debug for S3Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("prefix", &self.prefix)
            .field("path_style", &self.path_style)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("max_object_bytes", &self.max_object_bytes)
            .field("multipart_threshold", &self.multipart_threshold)
            .field("part_size", &self.part_size)
            .field("retry", &self.retry)
            .field("extra_ca_pem", &self.extra_ca_pem.as_ref().map(|_| "<set>"))
            .finish()
    }
}

/// Validated S3 endpoint and signing identity.
#[derive(Clone)]
struct Endpoint {
    scheme: String,
    authority: String,
    host_authority: String,
    region: String,
    bucket: String,
    path_style: bool,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Endpoint")
            .field("scheme", &self.scheme)
            .field("authority", &self.authority)
            .field("host_authority", &self.host_authority)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("path_style", &self.path_style)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct S3ObjectStore {
    config: S3Config,
    stage: Option<String>,
    endpoint: Endpoint,
    client: reqwest::Client,
}

impl fmt::Debug for S3ObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3ObjectStore")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

struct PreparedRequest {
    method: Method,
    url: Url,
    headers: HeaderMap,
    body: Option<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct S3Failure {
    code: String,
    message: String,
}

impl S3ObjectStore {
    pub fn new(config: S3Config) -> Result<Self, StoreError> {
        validate_s3_config(&config)?;
        let endpoint = parse_endpoint(&config)?;
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .connect_timeout(Duration::from_millis(config.request_timeout_ms.min(10_000)));
        if let Some(pem) = &config.extra_ca_pem {
            let certificate = reqwest::Certificate::from_pem(pem.as_bytes()).map_err(|_| {
                StoreError::Config("extra_ca_pem is not a valid PEM certificate".to_string())
            })?;
            builder = builder.add_root_certificate(certificate);
        }
        let client = builder
            .build()
            .map_err(|error| StoreError::Config(format!("cannot build HTTP client: {error}")))?;
        Ok(Self {
            config,
            stage: None,
            endpoint,
            client,
        })
    }

    pub fn config(&self) -> &S3Config {
        &self.config
    }

    /// Give each managed attempt a distinct immutable key space. An old
    /// DELETE retry can never target a newer copy of the same digest.
    pub fn staged(&self, token: &str) -> Result<Self, StoreError> {
        validate_digest_sha256(token)?;
        let mut store = self.clone();
        store.stage = Some(token.to_owned());
        Ok(store)
    }

    pub async fn retire_staged(
        &self,
        token: &str,
        kind: ObjectKind,
        digest: &str,
    ) -> Result<(), StoreError> {
        if kind == ObjectKind::PluginPackage {
            return Err(StoreError::InvalidInput("cannot retire plugin".into()));
        }
        let key = self.staged(token)?.object_key(kind, digest)?;
        let response = self
            .execute(true, || {
                self.prepare(Method::DELETE, &key, &[], &[], None, EMPTY_SHA256)
            })
            .await?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(self.failure("retire staged object", response).await)
    }

    fn object_key(&self, kind: ObjectKind, digest: &str) -> Result<String, StoreError> {
        if let Some(token) = &self.stage {
            let prefix = self
                .config
                .prefix
                .as_deref()
                .map_or_else(String::new, |s| format!("{s}/"));
            return Ok(format!(
                "{prefix}p10/{token}/{}",
                object_key(None, kind, digest)?
            ));
        }
        object_key(self.config.prefix.as_deref(), kind, digest)
    }

    fn prepare(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, String)],
        body: Option<Bytes>,
        payload_sha256: &str,
    ) -> Result<PreparedRequest, StoreError> {
        let now = OffsetDateTime::now_utc();
        self.prepare_at(method, key, query, extra_headers, body, payload_sha256, now)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_at(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, String)],
        body: Option<Bytes>,
        payload_sha256: &str,
        now: OffsetDateTime,
    ) -> Result<PreparedRequest, StoreError> {
        validate_digest_sha256(payload_sha256)?;
        let encoded_key = key
            .split('/')
            .map(|segment| percent_encode(segment.as_bytes(), AWS_ENCODE_SET).to_string())
            .collect::<Vec<_>>()
            .join("/");
        let canonical_uri = if self.endpoint.path_style {
            format!("/{}/{}", self.endpoint.bucket, encoded_key)
        } else {
            format!("/{encoded_key}")
        };
        let mut encoded_query: Vec<(String, String)> = query
            .iter()
            .map(|(name, value)| {
                (
                    percent_encode(name.as_bytes(), AWS_ENCODE_SET).to_string(),
                    percent_encode(value.as_bytes(), AWS_ENCODE_SET).to_string(),
                )
            })
            .collect();
        encoded_query.sort();
        let canonical_query = encoded_query
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join("&");
        let url_string = if canonical_query.is_empty() {
            format!(
                "{}://{}{}",
                self.endpoint.scheme, self.endpoint.authority, canonical_uri
            )
        } else {
            format!(
                "{}://{}{}?{}",
                self.endpoint.scheme, self.endpoint.authority, canonical_uri, canonical_query
            )
        };
        let url = Url::parse(&url_string)
            .map_err(|error| StoreError::Config(format!("invalid S3 request URL: {error}")))?;

        let amz_date = format_date(now);
        let date = &amz_date[..8];
        let mut headers: Vec<(String, String)> = vec![
            ("host".to_string(), self.endpoint.host_authority.clone()),
            (
                "x-amz-content-sha256".to_string(),
                payload_sha256.to_string(),
            ),
            ("x-amz-date".to_string(), amz_date.clone()),
        ];
        if let Some(token) = &self.endpoint.session_token {
            headers.push(("x-amz-security-token".to_string(), token.clone()));
        }
        for (name, value) in extra_headers {
            let lower = name.to_ascii_lowercase();
            if !lower.starts_with("x-amz-meta-")
                && lower != "content-type"
                && lower != "if-none-match"
            {
                return Err(StoreError::InvalidInput(format!(
                    "header {name} cannot be added through this adapter"
                )));
            }
            if value.bytes().any(|byte| byte.is_ascii_control()) {
                return Err(StoreError::InvalidInput(format!(
                    "header {name} contains control characters"
                )));
            }
            headers.push((lower, value.trim().to_string()));
        }

        let mut signed: Vec<(String, String)> = headers
            .iter()
            .filter(|(name, _)| {
                name == "host" || name == "content-type" || name.starts_with("x-amz-")
            })
            .map(|(name, value)| {
                (
                    name.clone(),
                    value.split_whitespace().collect::<Vec<_>>().join(" "),
                )
            })
            .collect();
        signed.sort();
        let canonical_headers = signed
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect::<String>();
        let signed_headers = signed
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            canonical_uri,
            canonical_query,
            canonical_headers,
            signed_headers,
            payload_sha256
        );
        let scope = format!("{date}/{}/s3/aws4_request", self.endpoint.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date,
            scope,
            sha256_hex(canonical_request.as_bytes())
        );
        let signature = sigv4_signature(
            &self.endpoint.secret_key,
            date,
            &self.endpoint.region,
            &string_to_sign,
        )?;
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.endpoint.access_key, scope, signed_headers, signature
        );
        let mut header_map = HeaderMap::new();
        for (name, value) in &headers {
            let header_name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| StoreError::InvalidInput("invalid header name".to_string()))?;
            let header_value = HeaderValue::from_str(value)
                .map_err(|_| StoreError::InvalidInput("invalid header value".to_string()))?;
            header_map.insert(header_name, header_value);
        }
        for (name, value) in extra_headers {
            let header_name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| StoreError::InvalidInput("invalid header name".to_string()))?;
            let header_value = HeaderValue::from_str(value)
                .map_err(|_| StoreError::InvalidInput("invalid header value".to_string()))?;
            header_map.insert(header_name, header_value);
        }
        header_map.insert(
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&authorization).map_err(|_| {
                StoreError::Config("cannot encode authorization header".to_string())
            })?,
        );
        Ok(PreparedRequest {
            method,
            url,
            headers: header_map,
            body,
        })
    }

    async fn execute<F>(
        &self,
        idempotent: bool,
        mut build: F,
    ) -> Result<reqwest::Response, StoreError>
    where
        F: FnMut() -> Result<PreparedRequest, StoreError>,
    {
        let attempts = if idempotent {
            self.config.retry.max_attempts
        } else {
            1
        };
        let mut last_error: Option<String> = None;
        for attempt in 1..=attempts {
            let prepared = build()?;
            let mut builder = self
                .client
                .request(prepared.method.clone(), prepared.url.clone())
                .headers(prepared.headers.clone());
            if let Some(body) = prepared.body.clone() {
                builder = builder.body(body);
            }
            match builder.send().await {
                Ok(response) => {
                    if idempotent && attempt < attempts && is_retryable_status(response.status()) {
                        let delay = retry_after_ms(&response, &self.config.retry)
                            .unwrap_or_else(|| self.config.retry.delay_ms(attempt));
                        last_error = Some(format!("retryable HTTP {}", response.status().as_u16()));
                        drop(response);
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        continue;
                    }
                    return Ok(response);
                }
                Err(error) => {
                    let retryable = idempotent
                        && attempt < attempts
                        && !error.is_builder()
                        && !error.is_redirect();
                    last_error = Some(describe_reqwest_error(&error));
                    if retryable {
                        tokio::time::sleep(Duration::from_millis(
                            self.config.retry.delay_ms(attempt),
                        ))
                        .await;
                        continue;
                    }
                    return Err(StoreError::Unavailable(format!(
                        "S3 request failed after {attempt} attempt(s): {}",
                        describe_reqwest_error(&error)
                    )));
                }
            }
        }
        Err(StoreError::Unavailable(format!(
            "S3 request failed: {}",
            last_error.unwrap_or_else(|| "unknown error".to_string())
        )))
    }

    async fn failure(&self, operation: &str, response: reqwest::Response) -> StoreError {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        let failure = parse_s3_failure(&body);
        let detail = match (&failure.code.is_empty(), &failure.message.is_empty()) {
            (false, false) => format!("{}: {}", failure.code, failure.message),
            (false, true) => failure.code.clone(),
            (true, false) => failure.message.clone(),
            (true, true) => truncate_sanitized(&body, 160),
        };
        let context = format!("{operation} (HTTP {}): {detail}", status.as_u16());
        match status {
            StatusCode::NOT_FOUND => StoreError::NotFound(context),
            StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => StoreError::Conflict(context),
            StatusCode::BAD_REQUEST
            | StatusCode::FORBIDDEN
            | StatusCode::UNAUTHORIZED
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::NOT_IMPLEMENTED => StoreError::Backend(context),
            status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
                StoreError::Unavailable(context)
            }
            _ => StoreError::Backend(context),
        }
    }

    fn parse_info(
        &self,
        kind: ObjectKind,
        digest: &str,
        headers: &HeaderMap,
    ) -> Result<ObjectInfo, StoreError> {
        let schema_raw = header_text(headers, META_SCHEMA).ok_or_else(|| {
            StoreError::Corrupt("object is missing flowra schema metadata".to_string())
        })?;
        let schema_version: u16 = schema_raw.parse().map_err(|_| {
            StoreError::Corrupt("object flowra schema metadata is malformed".to_string())
        })?;
        if schema_version > OBJECT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedVersion(format!(
                "object uses flowra schema v{schema_version}, reader supports v{OBJECT_SCHEMA_VERSION}"
            )));
        }
        if schema_version != OBJECT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedVersion(format!(
                "object uses unsupported flowra schema v{schema_version}"
            )));
        }
        let meta_kind = header_text(headers, META_KIND).ok_or_else(|| {
            StoreError::Corrupt("object is missing flowra kind metadata".to_string())
        })?;
        if meta_kind != kind.as_str() {
            return Err(StoreError::Corrupt(format!(
                "object kind metadata {meta_kind:?} does not match requested {kind}"
            )));
        }
        let meta_digest = header_text(headers, META_SHA256).ok_or_else(|| {
            StoreError::Corrupt("object is missing flowra digest metadata".to_string())
        })?;
        if meta_digest != digest {
            return Err(StoreError::Corrupt(format!(
                "object digest metadata does not match requested digest for {kind}"
            )));
        }
        let length = headers
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| StoreError::Corrupt("object is missing Content-Length".to_string()))?;
        if length > self.config.max_object_bytes {
            return Err(StoreError::Corrupt(format!(
                "object size {length} exceeds configured maximum {}",
                self.config.max_object_bytes
            )));
        }
        Ok(ObjectInfo {
            kind,
            digest: digest.to_string(),
            size: length,
            schema_version,
        })
    }

    async fn read_verified(
        &self,
        kind: ObjectKind,
        digest: &str,
    ) -> Result<(ObjectInfo, Vec<u8>), StoreError> {
        validate_digest(digest)?;
        let key = self.object_key(kind, digest)?;
        let mut last_transport: Option<String> = None;
        let attempts = self.config.retry.max_attempts;
        for attempt in 1..=attempts {
            let response = self
                .execute(true, || {
                    self.prepare(Method::GET, &key, &[], &[], None, EMPTY_SHA256)
                })
                .await?;
            if response.status() == StatusCode::NOT_FOUND {
                return Err(StoreError::NotFound(format!("{kind} object {digest}")));
            }
            if !response.status().is_success() {
                return Err(self.failure("get object", response).await);
            }
            let info = self.parse_info(kind, digest, response.headers())?;
            let mut bytes = Vec::new();
            let mut stream = response.bytes_stream();
            let mut stream_failed = false;
            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(chunk) => {
                        if bytes.len() as u64 + chunk.len() as u64 > self.config.max_object_bytes {
                            return Err(StoreError::Corrupt(
                                "object body exceeds configured maximum".to_string(),
                            ));
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    Err(error) => {
                        let message = describe_reqwest_error(&error);
                        if attempt < attempts {
                            last_transport = Some(message);
                            stream_failed = true;
                            break;
                        }
                        return Err(StoreError::Unavailable(format!(
                            "S3 response body stream failed: {message}"
                        )));
                    }
                }
            }
            if stream_failed {
                tokio::time::sleep(Duration::from_millis(self.config.retry.delay_ms(attempt)))
                    .await;
                continue;
            }
            if bytes.len() as u64 != info.size {
                return Err(StoreError::Corrupt(format!(
                    "object {kind}/{digest} length {} does not match metadata {}",
                    bytes.len(),
                    info.size
                )));
            }
            let actual = sha256_hex(&bytes);
            if actual != digest {
                return Err(StoreError::Corrupt(format!(
                    "object {kind}/{digest} failed SHA-256 verification (got {actual})"
                )));
            }
            return Ok((info, bytes));
        }
        Err(StoreError::Unavailable(format!(
            "S3 response body failed after retries: {}",
            last_transport.unwrap_or_else(|| "unknown error".to_string())
        )))
    }

    async fn verify_existing(
        &self,
        kind: ObjectKind,
        digest: &str,
        expected_size: usize,
    ) -> Result<PutOutcome, StoreError> {
        match self.read_verified(kind, digest).await {
            Ok((info, bytes)) => {
                if bytes.len() != expected_size {
                    return Err(StoreError::Conflict(format!(
                        "existing {kind} object {digest} has a different size or the store is corrupt"
                    )));
                }
                Ok(PutOutcome {
                    info,
                    status: PutStatus::AlreadyPresent,
                })
            }
            Err(StoreError::NotFound(_)) => Err(StoreError::Conflict(format!(
                "existing {kind} object {digest} disappeared during duplicate verification"
            ))),
            Err(error) => Err(error),
        }
    }

    fn metadata_headers(kind: ObjectKind, digest: &str) -> Vec<(&'static str, String)> {
        vec![
            ("content-type", "application/octet-stream".to_string()),
            (META_SCHEMA, OBJECT_SCHEMA_VERSION.to_string()),
            (META_KIND, kind.as_str().to_string()),
            (META_SHA256, digest.to_string()),
        ]
    }

    async fn put_single(
        &self,
        kind: ObjectKind,
        digest: &str,
        bytes: &[u8],
    ) -> Result<PutOutcome, StoreError> {
        let key = self.object_key(kind, digest)?;
        let mut headers = Self::metadata_headers(kind, digest);
        headers.push(("if-none-match", "*".to_string()));
        let response = self
            .execute(true, || {
                self.prepare(
                    Method::PUT,
                    &key,
                    &[],
                    &headers,
                    Some(Bytes::copy_from_slice(bytes)),
                    digest,
                )
            })
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest: digest.to_string(),
                    size: bytes.len() as u64,
                    schema_version: OBJECT_SCHEMA_VERSION,
                },
                status: PutStatus::Created,
            });
        }
        if status == StatusCode::PRECONDITION_FAILED || status == StatusCode::CONFLICT {
            return self.verify_existing(kind, digest, bytes.len()).await;
        }
        Err(self.failure("put object", response).await)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) {
        let _ = self
            .execute(true, || {
                self.prepare(
                    Method::DELETE,
                    key,
                    &[("uploadId", upload_id)],
                    &[],
                    None,
                    EMPTY_SHA256,
                )
            })
            .await;
    }

    async fn put_multipart(
        &self,
        kind: ObjectKind,
        digest: &str,
        bytes: &[u8],
    ) -> Result<PutOutcome, StoreError> {
        let key = self.object_key(kind, digest)?;
        if let Some(existing) = self.head(kind, digest).await? {
            let _ = existing;
            return self.verify_existing(kind, digest, bytes.len()).await;
        }
        let metadata = Self::metadata_headers(kind, digest);
        let create = self
            .execute(false, || {
                self.prepare(
                    Method::POST,
                    &key,
                    &[("uploads", "")],
                    &metadata,
                    None,
                    EMPTY_SHA256,
                )
            })
            .await?;
        if !create.status().is_success() {
            return Err(self.failure("create multipart upload", create).await);
        }
        let create_body = create.text().await.map_err(|error| {
            StoreError::Unavailable(format!("cannot read create-multipart response: {error}"))
        })?;
        let upload_id = xml_tag(&create_body, "UploadId").ok_or_else(|| {
            StoreError::Backend("create multipart upload response has no UploadId".to_string())
        })?;
        if upload_id.is_empty() {
            return Err(StoreError::Backend(
                "create multipart upload returned an empty UploadId".to_string(),
            ));
        }

        let mut parts: Vec<(usize, String)> = Vec::new();
        let mut offset = 0usize;
        let mut part_number = 1usize;
        while offset < bytes.len() {
            if part_number > MAX_PARTS {
                self.abort_multipart(&key, &upload_id).await;
                return Err(StoreError::InvalidInput(format!(
                    "object requires more than {MAX_PARTS} multipart parts; increase part_size"
                )));
            }
            let end = (offset + self.config.part_size).min(bytes.len());
            let chunk = &bytes[offset..end];
            let chunk_digest = sha256_hex(chunk);
            let number = part_number.to_string();
            let chunk_bytes = Bytes::copy_from_slice(chunk);
            let uploaded = self
                .execute(true, || {
                    self.prepare(
                        Method::PUT,
                        &key,
                        &[("partNumber", &number), ("uploadId", &upload_id)],
                        &[],
                        Some(chunk_bytes.clone()),
                        &chunk_digest,
                    )
                })
                .await;
            let response = match uploaded {
                Ok(response) => response,
                Err(error) => {
                    self.abort_multipart(&key, &upload_id).await;
                    return Err(error);
                }
            };
            if !response.status().is_success() {
                let error = self.failure("upload multipart part", response).await;
                self.abort_multipart(&key, &upload_id).await;
                return Err(error);
            }
            let etag = response
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|value| value.to_str().ok())
                .map(|value| value.to_string());
            let Some(etag) = etag.filter(|value| !value.is_empty()) else {
                self.abort_multipart(&key, &upload_id).await;
                return Err(StoreError::Backend(format!(
                    "multipart part {part_number} response has no ETag"
                )));
            };
            parts.push((part_number, etag));
            offset = end;
            part_number += 1;
        }
        let mut complete_xml = String::from("<CompleteMultipartUpload>");
        for (number, etag) in &parts {
            complete_xml.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>",
                xml_escape(etag)
            ));
        }
        complete_xml.push_str("</CompleteMultipartUpload>");
        let complete_bytes = Bytes::from(complete_xml.into_bytes());
        let complete_sha = sha256_hex(&complete_bytes);
        let response = self
            .execute(true, || {
                self.prepare(
                    Method::POST,
                    &key,
                    &[("uploadId", &upload_id)],
                    &[
                        ("content-type", "application/xml".to_string()),
                        ("if-none-match", "*".to_string()),
                    ],
                    Some(complete_bytes.clone()),
                    &complete_sha,
                )
            })
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest: digest.to_string(),
                    size: bytes.len() as u64,
                    schema_version: OBJECT_SCHEMA_VERSION,
                },
                status: PutStatus::Created,
            });
        }
        if status == StatusCode::PRECONDITION_FAILED || status == StatusCode::CONFLICT {
            self.abort_multipart(&key, &upload_id).await;
            if self.head(kind, digest).await?.is_some() {
                return self.verify_existing(kind, digest, bytes.len()).await;
            }
            return Err(self.failure("complete multipart upload", response).await);
        }
        // A lost CompleteMultipartUpload response is ambiguous: verify whether
        // the object actually became visible before reporting failure.
        if self.head(kind, digest).await?.is_some() {
            return self.verify_existing(kind, digest, bytes.len()).await;
        }
        let error = self.failure("complete multipart upload", response).await;
        self.abort_multipart(&key, &upload_id).await;
        Err(error)
    }
}

#[async_trait]
impl ObjectStore for S3ObjectStore {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
        if bytes.len() as u64 > self.config.max_object_bytes {
            return Err(StoreError::InvalidInput(format!(
                "object size {} exceeds configured maximum {}",
                bytes.len(),
                self.config.max_object_bytes
            )));
        }
        let digest = sha256_hex(bytes);
        if bytes.len() > self.config.multipart_threshold {
            self.put_multipart(kind, &digest, bytes).await
        } else {
            self.put_single(kind, &digest, bytes).await
        }
    }

    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        let (_, bytes) = self.read_verified(kind, digest).await?;
        Ok(bytes)
    }

    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError> {
        validate_digest(digest)?;
        let key = self.object_key(kind, digest)?;
        let response = self
            .execute(true, || {
                self.prepare(Method::HEAD, &key, &[], &[], None, EMPTY_SHA256)
            })
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(self.failure("head object", response).await);
        }
        self.parse_info(kind, digest, response.headers()).map(Some)
    }
}

fn validate_s3_config(config: &S3Config) -> Result<(), StoreError> {
    let endpoint = Url::parse(&config.endpoint)
        .map_err(|_| StoreError::Config("endpoint is not a valid URL".to_string()))?;
    match endpoint.scheme() {
        "https" => {}
        "http" if config.allow_insecure_http => {}
        "http" => {
            return Err(StoreError::Config(
                "plaintext S3 endpoints require allow_insecure_http=true".to_string(),
            ));
        }
        _ => {
            return Err(StoreError::Config(
                "S3 endpoint must use https (or explicitly allowed http)".to_string(),
            ));
        }
    }
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err(StoreError::Config(
            "S3 endpoint must not embed credentials".to_string(),
        ));
    }
    if endpoint.query().is_some() || endpoint.fragment().is_some() {
        return Err(StoreError::Config(
            "S3 endpoint must not contain a query or fragment".to_string(),
        ));
    }
    if endpoint.path() != "/" && !endpoint.path().is_empty() {
        return Err(StoreError::Config(
            "S3 endpoint must not contain a path prefix".to_string(),
        ));
    }
    if endpoint.host_str().is_none() {
        return Err(StoreError::Config(
            "S3 endpoint must include a host".to_string(),
        ));
    }
    let bucket = &config.bucket;
    if !(3..=63).contains(&bucket.len())
        || bucket.starts_with('.')
        || bucket.ends_with('.')
        || bucket.contains("..")
        || !bucket.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
        })
    {
        return Err(StoreError::Config(
            "bucket name must be 3..=63 lowercase letters, digits, '-' or '.'".to_string(),
        ));
    }
    let region_ok = !config.region.is_empty()
        && config.region.len() <= 64
        && config
            .region
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if !region_ok {
        return Err(StoreError::Config(
            "region must contain only [A-Za-z0-9-] and be at most 64 bytes".to_string(),
        ));
    }
    if config.access_key_id.is_empty()
        || config.access_key_id.len() > 256
        || config
            .access_key_id
            .bytes()
            .any(|byte| byte.is_ascii_control())
    {
        return Err(StoreError::Config(
            "access_key_id must be 1..=256 printable bytes".to_string(),
        ));
    }
    if config.secret_access_key.is_empty()
        || config.secret_access_key.len() > 256
        || config
            .secret_access_key
            .bytes()
            .any(|byte| byte.is_ascii_control())
    {
        return Err(StoreError::Config(
            "secret_access_key must be 1..=256 printable bytes".to_string(),
        ));
    }
    if let Some(token) = &config.session_token
        && (token.is_empty()
            || token.len() > 4096
            || token.bytes().any(|byte| byte.is_ascii_control()))
    {
        return Err(StoreError::Config(
            "session_token must be 1..=4096 printable bytes".to_string(),
        ));
    }
    if let Some(prefix) = &config.prefix {
        crate::object::validate_prefix(prefix)?;
    }
    if config.request_timeout_ms < 100 || config.request_timeout_ms > 600_000 {
        return Err(StoreError::Config(
            "request_timeout_ms must be between 100 and 600000".to_string(),
        ));
    }
    if config.max_object_bytes == 0 || config.max_object_bytes > 5 * 1024 * 1024 * 1024 {
        return Err(StoreError::Config(
            "max_object_bytes must be between 1 and 5 GiB".to_string(),
        ));
    }
    if config.part_size < MIN_MULTIPART_PART_BYTES || config.part_size > 5 * 1024 * 1024 * 1024 {
        return Err(StoreError::Config(
            "part_size must be between 5 MiB and 5 GiB".to_string(),
        ));
    }
    if config.multipart_threshold == 0 || config.multipart_threshold as u64 > 5 * 1024 * 1024 * 1024
    {
        return Err(StoreError::Config(
            "multipart_threshold must be between 1 byte and 5 GiB".to_string(),
        ));
    }
    if !config.path_style {
        let endpoint = Url::parse(&config.endpoint)
            .map_err(|_| StoreError::Config("endpoint is not a valid URL".to_string()))?;
        if let Some(host) = endpoint.host_str()
            && (host.starts_with('[')
                || host.parse::<std::net::Ipv4Addr>().is_ok()
                || host.eq_ignore_ascii_case("localhost"))
        {
            return Err(StoreError::Config(
                "virtual-host style cannot be used with an IP or localhost endpoint".to_string(),
            ));
        }
    }
    config.retry.validate()?;
    Ok(())
}

fn parse_endpoint(config: &S3Config) -> Result<Endpoint, StoreError> {
    let parsed = Url::parse(&config.endpoint)
        .map_err(|_| StoreError::Config("endpoint is not a valid URL".to_string()))?;
    let scheme = parsed.scheme().to_string();
    let host = parsed
        .host_str()
        .ok_or_else(|| StoreError::Config("S3 endpoint must include a host".to_string()))?;
    let authority = match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    };
    let host_authority = if config.path_style {
        authority.clone()
    } else {
        format!("{}.{}", config.bucket, authority)
    };
    Ok(Endpoint {
        scheme,
        authority,
        host_authority,
        region: config.region.clone(),
        bucket: config.bucket.clone(),
        path_style: config.path_style,
        access_key: config.access_key_id.clone(),
        secret_key: config.secret_access_key.clone(),
        session_token: config.session_token.clone(),
    })
}

fn validate_digest_sha256(value: &str) -> Result<(), StoreError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(StoreError::InvalidInput(
            "payload SHA-256 must be lowercase hexadecimal".to_string(),
        ));
    }
    Ok(())
}

fn format_date(now: OffsetDateTime) -> String {
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    )
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<Vec<u8>, StoreError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key)
        .map_err(|_| StoreError::Config("invalid signing key length".to_string()))?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn sigv4_signature(
    secret: &str,
    date: &str,
    region: &str,
    string_to_sign: &str,
) -> Result<String, StoreError> {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes())?;
    let k_region = hmac_sha256(&k_date, region.as_bytes())?;
    let k_service = hmac_sha256(&k_region, b"s3")?;
    let k_signing = hmac_sha256(&k_service, b"aws4_request")?;
    let signature = hmac_sha256(&k_signing, string_to_sign.as_bytes())?;
    Ok(hex::encode(signature))
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

fn retry_after_ms(response: &reqwest::Response, policy: &RetryPolicy) -> Option<u64> {
    let raw = response.headers().get(reqwest::header::RETRY_AFTER)?;
    let seconds: u64 = raw.to_str().ok()?.trim().parse().ok()?;
    Some(seconds.saturating_mul(1_000).min(policy.max_delay_ms))
}

fn describe_reqwest_error(error: &reqwest::Error) -> String {
    // Do not include the URL because pre-signed query parameters may carry
    // credentials in other clients; the adapter never puts secrets in URLs.
    if error.is_timeout() {
        "request timed out".to_string()
    } else if error.is_connect() {
        "connection failed".to_string()
    } else if error.is_body() || error.is_decode() {
        "response body error".to_string()
    } else {
        "request error".to_string()
    }
}

fn truncate_sanitized(text: &str, max: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max {
        collapsed
    } else {
        collapsed.chars().take(max).collect()
    }
}

fn xml_unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn xml_tag(body: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = body.find(&open)? + open.len();
    let end = body[start..].find(&close)? + start;
    Some(xml_unescape(&body[start..end]))
}

fn parse_s3_failure(body: &str) -> S3Failure {
    S3Failure {
        code: xml_tag(body, "Code").unwrap_or_default(),
        message: xml_tag(body, "Message").unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> S3Config {
        let mut config = S3Config::new(
            "https://s3.example.test:9443",
            "us-east-1",
            "flowra-test",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        config.max_object_bytes = 64 * 1024 * 1024;
        config
    }

    #[test]
    fn debug_redacts_credentials() {
        let config = base_config();
        let text = format!("{config:?}");
        assert!(!text.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"));
        assert!(text.contains("<redacted>"));
        assert!(text.contains("AKIAIOSFODNN7EXAMPLE"));
        let store = S3ObjectStore::new(config).unwrap();
        let text = format!("{store:?}");
        assert!(!text.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"));
    }

    #[test]
    fn config_rejects_plaintext_without_explicit_acknowledgement() {
        let mut config = base_config();
        config.endpoint = "http://127.0.0.1:9000".to_string();
        assert!(matches!(
            S3ObjectStore::new(config.clone()),
            Err(StoreError::Config(_))
        ));
        config.allow_insecure_http = true;
        assert!(S3ObjectStore::new(config).is_ok());
    }

    #[test]
    fn config_rejects_bad_endpoints_and_limits() {
        for endpoint in [
            "ftp://example.test",
            "https://user:pass@example.test",
            "https://example.test/base",
            "https://example.test/?a=b",
            "not a url",
        ] {
            let mut config = base_config();
            config.endpoint = endpoint.to_string();
            assert!(
                matches!(S3ObjectStore::new(config), Err(StoreError::Config(_))),
                "endpoint {endpoint:?} must fail"
            );
        }
        let mut config = base_config();
        config.bucket = "Bad_Bucket".to_string();
        assert!(matches!(
            S3ObjectStore::new(config),
            Err(StoreError::Config(_))
        ));
        let mut config = base_config();
        config.part_size = 1024;
        assert!(matches!(
            S3ObjectStore::new(config),
            Err(StoreError::Config(_))
        ));
        let mut config = base_config();
        config.retry.max_attempts = 0;
        assert!(matches!(
            S3ObjectStore::new(config),
            Err(StoreError::Config(_))
        ));
        let mut config = base_config();
        config.path_style = false;
        config.endpoint = "https://127.0.0.1:9000".to_string();
        assert!(matches!(
            S3ObjectStore::new(config),
            Err(StoreError::Config(_))
        ));
    }

    #[test]
    fn retry_delay_is_exponential_and_capped() {
        let policy = RetryPolicy {
            max_attempts: 5,
            base_delay_ms: 100,
            max_delay_ms: 300,
        };
        assert_eq!(policy.delay_ms(1), 100);
        assert_eq!(policy.delay_ms(2), 200);
        assert_eq!(policy.delay_ms(3), 300);
        assert_eq!(policy.delay_ms(4), 300);
    }

    #[test]
    fn xml_helpers_parse_failures_and_upload_ids() {
        let body = "<Error><Code>NoSuchBucket</Code><Message>A &amp; B</Message></Error>";
        let failure = parse_s3_failure(body);
        assert_eq!(failure.code, "NoSuchBucket");
        assert_eq!(failure.message, "A & B");
        assert_eq!(
            xml_tag(
                "<InitiateMultipartUploadResult><UploadId>abc+/=</UploadId></InitiateMultipartUploadResult>",
                "UploadId"
            )
            .as_deref(),
            Some("abc+/=")
        );
        assert_eq!(xml_escape("a\"b<c>&"), "a&quot;b&lt;c&gt;&amp;");
    }

    #[test]
    fn signing_is_deterministic_for_a_fixed_clock() {
        let store = S3ObjectStore::new(base_config()).unwrap();
        let now = OffsetDateTime::from_unix_timestamp(1_369_353_600).unwrap(); // 2013-05-24T00:00:00Z
        let request = store
            .prepare_at(
                Method::GET,
                &format!("flowra/objects/v1/snapshot/{}", "a".repeat(64)),
                &[],
                &[],
                None,
                EMPTY_SHA256,
                now,
            )
            .unwrap();
        let auth = request
            .headers
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="
        ));
        let first = auth.to_string();
        let second = store
            .prepare_at(
                Method::GET,
                &format!("flowra/objects/v1/snapshot/{}", "a".repeat(64)),
                &[],
                &[],
                None,
                EMPTY_SHA256,
                now,
            )
            .unwrap();
        assert_eq!(
            first,
            second
                .headers
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap()
        );
        assert_eq!(
            request.url.as_str(),
            format!(
                "https://s3.example.test:9443/flowra-test/flowra/objects/v1/snapshot/{}",
                "a".repeat(64)
            )
        );
    }
}
