//! Shared production storage for P02b.
//!
//! All authoritative state is reached through `flowra-store` contracts:
//! versioned metadata documents in PostgreSQL/MySQL and immutable
//! content-addressed objects in S3-compatible storage. Local files are only
//! bounded, rebuildable caches.

use flowra_security::Mode;
use flowra_security::vault::{SecretVault, load_key_file};
use flowra_store::{
    CacheConfig, CachedObjectStore, METADATA_LATEST_SCHEMA, MetadataStore, MySqlConfig,
    MySqlMetadataStore, MySqlSslMode, ObjectKind, ObjectStore, PgConfig, PgMetadataStore,
    PgSslMode, Record, RecordOrder, RuntimeRecordsStore, S3Config, S3ObjectStore, StoreError,
};
use serde::Deserialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const DEFAULT_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_MULTIPART_THRESHOLD: u64 = 8 * 1024 * 1024;
const DEFAULT_PART_SIZE: u64 = 8 * 1024 * 1024;
const DEFAULT_CACHE_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SslMode {
    #[default]
    VerifyFull,
    Disable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum MetadataBackend {
    Postgres,
    Mysql,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MetadataSettings {
    pub backend: MetadataBackend,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
    pub password_secret: String,
    #[serde(default)]
    pub ssl_mode: SslMode,
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
    #[serde(default)]
    pub server_name: Option<String>,
    #[serde(default = "default_timeout")]
    pub connect_timeout_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
pub(crate) enum ObjectsSettings {
    S3 {
        endpoint: String,
        region: String,
        bucket: String,
        #[serde(default)]
        prefix: Option<String>,
        access_key_secret: String,
        secret_key_secret: String,
        #[serde(default)]
        session_token_secret: Option<String>,
        #[serde(default)]
        allow_insecure_http: bool,
        #[serde(default)]
        extra_ca_cert: Option<PathBuf>,
        #[serde(default = "default_max_object")]
        max_object_bytes: u64,
        #[serde(default = "default_multipart")]
        multipart_threshold: u64,
        #[serde(default = "default_part")]
        part_size: u64,
        #[serde(default = "default_timeout")]
        request_timeout_ms: u64,
    },
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AuditPolicy {
    pub hot_events: u64,
    pub max_events: u64,
    pub dry_run: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    pub metadata: MetadataSettings,
    pub objects: ObjectsSettings,
    pub vault: PathBuf,
    #[serde(default)]
    pub vault_key_file: Option<PathBuf>,
    #[serde(default)]
    pub cache_dir: Option<PathBuf>,
    #[serde(default = "default_cache_bytes")]
    pub cache_max_bytes: u64,
    #[serde(default = "default_sync_history")]
    pub sync_checkpoint_history: u64,
    #[serde(default)]
    pub lifecycle: flowra_store::lifecycle::Policy,
    #[serde(default)]
    pub audit: Option<AuditPolicy>,
    /// Explicitly advance an older shared metadata schema to the version
    /// compiled into this runtime. Never downgrades a newer schema.
    #[serde(default)]
    pub migrate: bool,
}

fn default_sync_history() -> u64 {
    8
}

fn default_timeout() -> u64 {
    DEFAULT_TIMEOUT_MS
}

fn default_max_object() -> u64 {
    DEFAULT_MAX_OBJECT_BYTES
}

fn default_multipart() -> u64 {
    DEFAULT_MULTIPART_THRESHOLD
}

fn default_part() -> u64 {
    DEFAULT_PART_SIZE
}

fn default_cache_bytes() -> u64 {
    DEFAULT_CACHE_BYTES
}

fn bounded_relative(path: &Path, field: &str) -> Result<(), String> {
    if path.as_os_str().is_empty()
        || path == Path::new(":memory:")
        || path.components().count() > 8
        || path.is_absolute()
    {
        return Err(format!("storage.{field} must be a bounded relative path"));
    }
    Ok(())
}

fn validate_secret_name(name: &str) -> Result<(), String> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err("storage secret name is invalid".into());
    }
    Ok(())
}

impl Settings {
    pub fn validate(&self, base: &Path, mode: Mode) -> Result<(), String> {
        bounded_relative(&self.vault, "vault")?;
        self.lifecycle.validate().map_err(store_error)?;
        if let Some(policy) = self.audit
            && (policy.hot_events < 100
                || policy.max_events > i64::MAX as u64
                || policy.max_events.saturating_sub(policy.hot_events) < 100)
        {
            return Err("invalid storage.audit event retention or capacity".into());
        }
        if !(2..=16).contains(&self.sync_checkpoint_history) {
            return Err("storage.sync_checkpoint_history must be in 2..=16".into());
        }
        if let Some(path) = &self.vault_key_file {
            bounded_relative(path, "vaultKeyFile")?;
        }
        if self.cache_max_bytes == 0 || self.cache_max_bytes > 16 * 1024 * 1024 * 1024 {
            return Err("storage.cacheMaxBytes must be in 1..=16 GiB".into());
        }
        if let Some(path) = &self.cache_dir {
            bounded_relative(path, "cacheDir")?;
        }
        let metadata = &self.metadata;
        flowra_security::validate_remote_host(&metadata.host, mode, mode == Mode::Development)?;
        if metadata.port == 0 {
            return Err("storage.metadata.port must be non-zero".into());
        }
        if !(1..=300_000).contains(&metadata.connect_timeout_ms) {
            return Err("storage.metadata.connectTimeoutMs is out of range".into());
        }
        validate_secret_name(&metadata.password_secret)?;
        if let Some(ca) = &metadata.ca_cert {
            bounded_relative(ca, "metadata.caCert")?;
        }
        if mode.is_production() && metadata.ssl_mode != SslMode::VerifyFull {
            return Err("production shared metadata requires TLS verification".into());
        }
        if metadata.backend == MetadataBackend::Mysql
            && metadata.ssl_mode == SslMode::VerifyFull
            && (metadata.ca_cert.is_none() || metadata.server_name.is_none())
        {
            return Err("MySQL TLS requires caCert and serverName".into());
        }
        if metadata.backend == MetadataBackend::Postgres
            && metadata.ca_cert.is_some()
            && metadata
                .ca_cert
                .as_ref()
                .is_some_and(|path| !base.join(path).is_file())
        {
            return Err("storage.metadata.caCert file is missing".into());
        }
        match &self.objects {
            ObjectsSettings::S3 {
                endpoint,
                region,
                bucket,
                prefix,
                access_key_secret,
                secret_key_secret,
                session_token_secret,
                allow_insecure_http,
                extra_ca_cert,
                max_object_bytes,
                multipart_threshold,
                part_size,
                request_timeout_ms,
            } => {
                if endpoint.is_empty() || endpoint.len() > 512 || endpoint.contains('@') {
                    return Err("storage.objects.endpoint is invalid".into());
                }
                if region.is_empty() || region.len() > 64 {
                    return Err("storage.objects.region is invalid".into());
                }
                if bucket.is_empty() || bucket.len() > 63 || !bucket.is_ascii() {
                    return Err("storage.objects.bucket is invalid".into());
                }
                if let Some(prefix) = prefix {
                    flowra_store::object::validate_prefix(prefix)
                        .map_err(|_| "storage.objects.prefix is invalid".to_string())?;
                }
                validate_secret_name(access_key_secret)?;
                validate_secret_name(secret_key_secret)?;
                if let Some(name) = session_token_secret {
                    validate_secret_name(name)?;
                }
                if let Some(path) = extra_ca_cert {
                    bounded_relative(path, "objects.extra_ca_cert")?;
                }
                if *allow_insecure_http && mode.is_production() {
                    return Err("production object storage requires HTTPS".into());
                }
                if !endpoint.starts_with("https://") && !*allow_insecure_http {
                    return Err("object storage endpoint requires HTTPS".into());
                }
                if *max_object_bytes == 0 || *max_object_bytes > 16 * 1024 * 1024 * 1024 {
                    return Err("storage.objects.maxObjectBytes is out of range".into());
                }
                if *multipart_threshold == 0
                    || *multipart_threshold > *max_object_bytes
                    || *part_size < 5 * 1024 * 1024
                    || *part_size > *max_object_bytes
                {
                    return Err("storage.objects multipart limits are invalid".into());
                }
                if !(1..=300_000).contains(request_timeout_ms) {
                    return Err("storage.objects.requestTimeoutMs is out of range".into());
                }
            }
        }
        Ok(())
    }
}

pub(crate) struct SharedBackend {
    pub audit: Option<AuditPolicy>,
    pub lifecycle: flowra_store::lifecycle::Policy,
    raw: Option<S3ObjectStore>,
    pub leadership: Option<crate::leadership::Leader>,
    pub sync_checkpoint_history: u64,
    runtime: tokio::runtime::Runtime,
    metadata: Arc<dyn RuntimeRecordsStore>,
    objects: Arc<dyn ObjectStore>,
}

impl std::fmt::Debug for SharedBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedBackend")
            .field("schemaVersion", &METADATA_LATEST_SCHEMA)
            .finish_non_exhaustive()
    }
}

fn store_error(error: StoreError) -> String {
    error.to_string()
}

impl SharedBackend {
    fn blocking<R: Send>(
        &self,
        operation: impl FnOnce(&tokio::runtime::Runtime) -> Result<R, StoreError> + Send,
    ) -> Result<R, StoreError> {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return operation(&self.runtime);
        };
        // Drive storage outside the caller's runtime to avoid nested block_on.
        let run = || {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| operation(&self.runtime))
                    .join()
                    .unwrap_or_else(|_| {
                        Err(StoreError::Unavailable("storage operation panicked".into()))
                    })
            })
        };
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            // A pending native assignment check can hold the metadata client
            // while its continuation is queued on this very scheduler thread.
            // Hand off the scheduler before joining the storage thread.
            tokio::task::block_in_place(run)
        } else {
            // Current-thread runtimes do not support block_in_place.
            run()
        }
    }

    pub fn open(
        settings: &Settings,
        base: &Path,
        mode: Mode,
        management: Option<&crate::management::Settings>,
        candidate: Option<crate::leadership::Candidate<'_>>,
    ) -> Result<Self, String> {
        settings.validate(base, mode)?;
        let key_path = if let Some(path) = &settings.vault_key_file {
            base.join(path)
        } else if let Some(path) =
            std::env::var_os("FLOWRA_STORAGE_VAULT_KEY_FILE").filter(|value| !value.is_empty())
        {
            PathBuf::from(path)
        } else if let Some(path) = management.and_then(|settings| settings.vault_key_file.as_ref())
        {
            base.join(path)
        } else if let Some(path) =
            std::env::var_os("FLOWRA_VAULT_KEY_FILE").filter(|value| !value.is_empty())
        {
            PathBuf::from(path)
        } else {
            return Err("shared storage requires an external vault key file".into());
        };
        let key =
            load_key_file(&key_path).map_err(|_| "cannot load storage vault key".to_owned())?;
        let vault = SecretVault::open(&base.join(&settings.vault), &key)
            .map_err(|_| "cannot open storage encrypted vault".to_owned())?;
        let secret = |name: &str| -> Result<String, String> {
            vault
                .get(name)
                .map_err(|_| format!("missing or invalid storage secret '{name}'"))?
                .as_str()
                .map(str::to_owned)
                .map_err(|_| format!("storage secret '{name}' is not valid UTF-8"))
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| "cannot start shared storage runtime".to_owned())?;
        let password = secret(&settings.metadata.password_secret)?;
        let mut leadership = None;
        let metadata: Arc<dyn RuntimeRecordsStore> = match settings.metadata.backend {
            MetadataBackend::Postgres => {
                let mut config = PgConfig::new(
                    &settings.metadata.host,
                    settings.metadata.port,
                    &settings.metadata.user,
                    password,
                    &settings.metadata.database,
                );
                config.connect_timeout_ms = settings.metadata.connect_timeout_ms;
                config.application_name = "flowra-runtime".into();
                match settings.metadata.ssl_mode {
                    SslMode::VerifyFull => {
                        config.ssl_mode = PgSslMode::VerifyFull;
                        if let Some(path) = &settings.metadata.ca_cert {
                            config.ca_cert_pem = Some(
                                fs::read_to_string(base.join(path))
                                    .map_err(|_| "cannot read storage metadata CA".to_owned())?,
                            );
                        }
                    }
                    SslMode::Disable => {
                        if mode.is_production() {
                            return Err("production metadata TLS cannot be disabled".into());
                        }
                        config.ssl_mode = PgSslMode::Disable;
                    }
                }
                let mut store = runtime
                    .block_on(PgMetadataStore::connect(&config))
                    .map_err(store_error)?;
                let schema = runtime
                    .block_on(MetadataStore::schema_version(&store))
                    .map_err(store_error)?;
                if schema > METADATA_LATEST_SCHEMA {
                    return Err("shared metadata schema is newer than this runtime".into());
                }
                if schema < METADATA_LATEST_SCHEMA && settings.migrate {
                    runtime
                        .block_on(MetadataStore::migrate_to(
                            &mut store,
                            METADATA_LATEST_SCHEMA,
                        ))
                        .map_err(store_error)?;
                }
                if schema < METADATA_LATEST_SCHEMA && !settings.migrate {
                    return Err(format!(
                        "shared metadata schema is behind v{METADATA_LATEST_SCHEMA}; run controlled migration first"
                    ));
                }
                if let Some(candidate) = candidate {
                    let leader = candidate.elect(store, &runtime)?;
                    let writer = leader.writer.clone();
                    leadership = Some(leader);
                    writer
                } else {
                    Arc::new(store)
                }
            }
            MetadataBackend::Mysql => {
                let mut config = MySqlConfig::new(
                    &settings.metadata.host,
                    settings.metadata.port,
                    &settings.metadata.user,
                    password,
                    &settings.metadata.database,
                );
                config.connect_timeout_ms = settings.metadata.connect_timeout_ms;
                match settings.metadata.ssl_mode {
                    SslMode::VerifyFull => {
                        let ca = settings
                            .metadata
                            .ca_cert
                            .as_ref()
                            .ok_or("MySQL TLS requires caCert")?;
                        let name = settings
                            .metadata
                            .server_name
                            .as_ref()
                            .ok_or("MySQL TLS requires serverName")?;
                        config.ssl_mode = MySqlSslMode::VerifyFull;
                        config.root_ca = Some(base.join(ca));
                        config.server_name = Some(name.clone());
                    }
                    SslMode::Disable => {
                        if mode.is_production() {
                            return Err("production metadata TLS cannot be disabled".into());
                        }
                        config.ssl_mode = MySqlSslMode::Disable;
                    }
                }
                let mut store = runtime
                    .block_on(MySqlMetadataStore::connect(&config))
                    .map_err(store_error)?;
                let schema = runtime
                    .block_on(MetadataStore::schema_version(&store))
                    .map_err(store_error)?;
                if schema > METADATA_LATEST_SCHEMA {
                    return Err("shared metadata schema is newer than this runtime".into());
                }
                if schema < METADATA_LATEST_SCHEMA && settings.migrate {
                    runtime
                        .block_on(MetadataStore::migrate_to(
                            &mut store,
                            METADATA_LATEST_SCHEMA,
                        ))
                        .map_err(store_error)?;
                }
                if schema < METADATA_LATEST_SCHEMA && !settings.migrate {
                    return Err(format!(
                        "shared metadata schema is behind v{METADATA_LATEST_SCHEMA}; run controlled migration first"
                    ));
                }
                Arc::new(store)
            }
        };
        let raw_store;
        let objects: Arc<dyn ObjectStore> = match &settings.objects {
            ObjectsSettings::S3 {
                endpoint,
                region,
                bucket,
                prefix,
                access_key_secret,
                secret_key_secret,
                session_token_secret,
                allow_insecure_http,
                extra_ca_cert,
                max_object_bytes,
                multipart_threshold,
                part_size,
                request_timeout_ms,
            } => {
                let access_key = secret(access_key_secret)?;
                let secret_key = secret(secret_key_secret)?;
                let session_token = session_token_secret
                    .as_ref()
                    .map(|name| secret(name))
                    .transpose()?;
                let mut config = S3Config::new(
                    endpoint.clone(),
                    region.clone(),
                    bucket.clone(),
                    access_key,
                    secret_key,
                );
                config.prefix = prefix.clone();
                config.session_token = session_token;
                config.allow_insecure_http = *allow_insecure_http;
                if let Some(path) = extra_ca_cert {
                    config.extra_ca_pem = Some(
                        fs::read_to_string(base.join(path))
                            .map_err(|_| "cannot read storage object CA".to_owned())?,
                    );
                }
                config.max_object_bytes = *max_object_bytes;
                config.multipart_threshold = *multipart_threshold as usize;
                config.part_size = *part_size as usize;
                config.request_timeout_ms = *request_timeout_ms;
                config.retry = flowra_store::RetryPolicy {
                    max_attempts: 4,
                    base_delay_ms: 100,
                    max_delay_ms: 2_000,
                };
                let raw = S3ObjectStore::new(config).map_err(store_error)?;
                raw_store = raw.clone();
                let cache_dir = settings
                    .cache_dir
                    .as_ref()
                    .map(|path| base.join(path))
                    .unwrap_or_else(|| base.join("storage-cache"));
                let cached = runtime
                    .block_on(CachedObjectStore::new(
                        raw,
                        CacheConfig {
                            directory: cache_dir,
                            max_bytes: settings.cache_max_bytes,
                        },
                    ))
                    .map_err(store_error)?;
                Arc::new(cached)
            }
        };
        Ok(Self {
            leadership,
            raw: Some(raw_store),
            audit: settings.audit,
            lifecycle: settings.lifecycle,
            sync_checkpoint_history: settings.sync_checkpoint_history,
            runtime,
            metadata,
            objects,
        })
    }

    pub fn resign(&self) -> Result<(), String> {
        if let Some(leader) = &self.leadership {
            self.runtime.block_on(leader.resign())?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn new(
        metadata: Arc<dyn RuntimeRecordsStore>,
        objects: Arc<dyn ObjectStore>,
    ) -> Result<Self, String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| "cannot start shared storage runtime".to_owned())?;
        Ok(Self {
            leadership: None,
            raw: None,
            audit: None,
            lifecycle: Default::default(),
            sync_checkpoint_history: default_sync_history(),
            runtime,
            metadata,
            objects,
        })
    }

    /// Cancellable reads for the Worker before it sends a native request.
    pub(crate) async fn read_record(
        &self,
        scope: &str,
        key: &str,
    ) -> Result<Option<Record>, StoreError> {
        self.metadata.get_record(scope, key).await
    }

    pub(crate) async fn stage_context(&self, id: &str, job: &str) -> Result<String, String> {
        let row = self
            .read_record("management.sync", id)
            .await
            .map_err(store_error)?
            .ok_or("missing sync")?;
        let active = row.value["runtime"]["activeJobId"]
            .as_str()
            .ok_or("inactive")?;
        if job != active && !job.starts_with(&format!("{active}.r")) {
            return Err("stale assignment".into());
        }
        let location =
            flowra_store::lifecycle::location(self.raw.as_ref().ok_or("missing object store")?);
        let stage =
            flowra_store::lifecycle::Stage::current(&row.value, location).map_err(store_error)?;
        serde_json::to_string(&(stage, self.lifecycle)).map_err(|_| "invalid stage".into())
    }

    pub(crate) fn collect(&self, offset: &mut u64, now: u64) -> Result<(), String> {
        let Some(raw) = &self.raw else { return Ok(()) };
        crate::plan::checkpoint::collect_snapshots(self, now).map_err(|e| e.message)?;
        let report = self
            .blocking(|rt| {
                rt.block_on(flowra_store::lifecycle::sweep(
                    self.metadata.as_ref(),
                    raw,
                    self.lifecycle,
                    offset,
                    now as i64,
                ))
            })
            .map_err(store_error)?;
        if report.removed > 0 || (self.lifecycle.dry_run && report.eligible > 0) {
            eprintln!(
                "{}",
                serde_json::json!({"event":"lifecycle_sweep","dryRun":self.lifecycle.dry_run,"report":report})
            );
        }
        Ok(())
    }

    pub(crate) fn prune_jobs(&self, offset: &mut u64) -> Result<(), String> {
        use flowra_store::{DeleteRecord, ExpectedRevision, RecordMutation};
        if self.lifecycle.dry_run {
            return Ok(());
        }
        let page = self.list_records(
            "management.sync",
            "",
            RecordOrder::OrdinalAscending,
            8,
            *offset,
        )?;
        *offset = if page.len() == 8 { *offset + 8 } else { 0 };
        for sync in page {
            let active = sync.value["runtime"]["activeJobId"].as_str();
            let receipts = self.list_records(
                "dispatch.history",
                &format!("{}:", sync.key),
                RecordOrder::SortDescending,
                32,
                self.lifecycle.job_history,
            )?;
            let mut batch = Vec::new();
            for receipt in receipts {
                let id = receipt.value["job"].as_str().ok_or("invalid job receipt")?;
                let run = receipt.value["run"].as_str().ok_or("invalid run receipt")?;
                if active.is_some_and(|a| id == a || id.starts_with(&format!("{a}.r"))) {
                    continue;
                }
                let job = self.get_record("dispatch.job", id)?.ok_or("missing job")?;
                let index = self.get_record("dispatch.run", run)?.ok_or("missing run")?;
                if job.value["sync_id"] != sync.key
                    || job.value["run_id"] != run
                    || index.value != id
                    || !matches!(
                        job.value["phase"].as_str(),
                        Some("Completed" | "Cancelled" | "Failed")
                    )
                {
                    return Err("invalid terminal job".into());
                }
                for r in [receipt, job, index] {
                    batch.push(RecordMutation::Delete(DeleteRecord {
                        scope: r.scope,
                        key: r.key,
                        expected: ExpectedRevision::Revision(r.revision),
                    }));
                }
            }
            if !batch.is_empty() {
                self.mutate_records(&batch).map_err(store_error)?;
            }
        }
        Ok(())
    }

    pub fn get_record(&self, scope: &str, key: &str) -> Result<Option<Record>, String> {
        self.blocking(|runtime| runtime.block_on(self.metadata.get_record(scope, key)))
            .map_err(store_error)
    }

    pub fn list_records(
        &self,
        scope: &str,
        prefix: &str,
        order: RecordOrder,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Record>, String> {
        self.blocking(|runtime| {
            runtime.block_on(
                self.metadata
                    .list_records(scope, prefix, order, limit, offset),
            )
        })
        .map_err(store_error)
    }

    pub fn mutate_records(
        &self,
        mutations: &[flowra_store::RecordMutation],
    ) -> Result<Vec<Option<Record>>, StoreError> {
        self.blocking(|runtime| runtime.block_on(self.metadata.mutate_records(mutations)))
    }

    pub(crate) fn stage_snapshot(&self, token: &str, bytes: &[u8]) -> Result<(), String> {
        let Some(raw) = &self.raw else {
            return self.put_object(ObjectKind::Snapshot, bytes);
        };
        self.blocking(|rt| rt.block_on(raw.staged(token)?.put(ObjectKind::Snapshot, bytes)))
            .map(|_| ())
            .map_err(store_error)
    }

    pub(crate) fn read_snapshot(
        &self,
        token: Option<&str>,
        digest: &str,
    ) -> Result<Option<Vec<u8>>, String> {
        let (Some(raw), Some(token)) = (&self.raw, token) else {
            return self.get_object(ObjectKind::Snapshot, digest);
        };
        match self.blocking(|rt| rt.block_on(raw.staged(token)?.get(ObjectKind::Snapshot, digest)))
        {
            Ok(bytes) => Ok(Some(bytes)),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(e) => Err(store_error(e)),
        }
    }

    pub(crate) fn retire_snapshot(&self, token: &str, digest: &str) -> Result<(), String> {
        let raw = self.raw.as_ref().ok_or("object storage unavailable")?;
        self.blocking(|rt| rt.block_on(raw.retire_staged(token, ObjectKind::Snapshot, digest)))
            .map_err(store_error)
    }

    pub fn put_object(&self, kind: ObjectKind, bytes: &[u8]) -> Result<(), String> {
        self.blocking(|runtime| runtime.block_on(self.objects.put(kind, bytes)))
            .map(|_| ())
            .map_err(store_error)
    }

    // An archive must be readable from authoritative storage before its
    // hot rows can be retired, even when a local read cache is available.
    pub fn audit_object(&self, digest: &str, upload: Option<&[u8]>) -> Result<Vec<u8>, String> {
        let target: &dyn ObjectStore = match &self.raw {
            Some(raw) => raw,
            None => self.objects.as_ref(),
        };
        self.blocking(|rt| {
            rt.block_on(async {
                if let Some(data) = upload {
                    target.put(ObjectKind::Checkpoint, data).await?;
                }
                target.get(ObjectKind::Checkpoint, digest).await
            })
        })
        .map_err(store_error)
    }

    pub fn get_object(&self, kind: ObjectKind, digest: &str) -> Result<Option<Vec<u8>>, String> {
        match self.blocking(|runtime| runtime.block_on(self.objects.get(kind, digest))) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(error) => Err(store_error(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_lookup_allows_pending_worker_metadata_read_to_finish() {
        let backend = test_support::memory_backend();
        let worker = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let store = backend.clone();
        let lookup = worker.spawn(async move {
            // A native assignment check holds the metadata client until its
            // continuation runs on the same scheduler as the next catalog read.
            let client = Arc::new(tokio::sync::Mutex::new(()));
            let guard = client.clone().lock_owned().await;
            let pending = tokio::spawn(async move { drop(guard) });
            let acquired = store.blocking(|rt| {
                rt.block_on(async {
                    Ok(
                        tokio::time::timeout(std::time::Duration::from_secs(2), client.lock())
                            .await
                            .is_ok(),
                    )
                })
            });
            pending.await.unwrap();
            acquired.unwrap()
        });
        assert!(worker.block_on(lookup).unwrap(), "metadata client stalled");
    }

    fn settings() -> Settings {
        Settings {
            metadata: MetadataSettings {
                backend: MetadataBackend::Postgres,
                host: "127.0.0.1".into(),
                port: 5432,
                user: "flowra".into(),
                database: "flowra".into(),
                password_secret: "pg-password".into(),
                ssl_mode: SslMode::Disable,
                ca_cert: None,
                server_name: None,
                connect_timeout_ms: DEFAULT_TIMEOUT_MS,
            },
            objects: ObjectsSettings::S3 {
                endpoint: "http://127.0.0.1:9000".into(),
                region: "us-east-1".into(),
                bucket: "flowra".into(),
                prefix: None,
                access_key_secret: "s3-access".into(),
                secret_key_secret: "s3-secret".into(),
                session_token_secret: None,
                extra_ca_cert: None,
                allow_insecure_http: true,
                max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
                multipart_threshold: DEFAULT_MULTIPART_THRESHOLD,
                part_size: DEFAULT_PART_SIZE,
                request_timeout_ms: DEFAULT_TIMEOUT_MS,
            },
            vault: "secrets.vault".into(),
            vault_key_file: None,
            cache_dir: None,
            cache_max_bytes: DEFAULT_CACHE_BYTES,
            sync_checkpoint_history: default_sync_history(),
            lifecycle: Default::default(),
            audit: None,
            migrate: false,
        }
    }

    #[test]
    fn sync_history_must_keep_a_restore_point_and_fit_a_single_record() {
        let dir = tempfile::tempdir().unwrap();
        let mut value = settings();
        for count in [0, 1, 2, 8, 16, 17] {
            value.sync_checkpoint_history = count;
            assert_eq!(
                value.validate(dir.path(), Mode::Development).is_ok(),
                (2..=16).contains(&count)
            );
        }
    }

    #[test]
    fn production_requires_tls_for_shared_metadata_and_objects() {
        let dir = tempfile::tempdir().unwrap();
        let mut value = settings();
        value.metadata.host = "10.0.0.12".into();
        value.validate(dir.path(), Mode::Production).unwrap_err();
        value.metadata.ssl_mode = SslMode::VerifyFull;
        value.objects = ObjectsSettings::S3 {
            endpoint: "https://objects.internal:9000".into(),
            region: "us-east-1".into(),
            bucket: "flowra".into(),
            prefix: None,
            access_key_secret: "s3-access".into(),
            secret_key_secret: "s3-secret".into(),
            session_token_secret: None,
            extra_ca_cert: None,
            allow_insecure_http: false,
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
            multipart_threshold: DEFAULT_MULTIPART_THRESHOLD,
            part_size: DEFAULT_PART_SIZE,
            request_timeout_ms: DEFAULT_TIMEOUT_MS,
        };
        value.validate(dir.path(), Mode::Production).unwrap();
        value.metadata.host = "127.0.0.1".into();
        value.validate(dir.path(), Mode::Production).unwrap_err();
        value.validate(dir.path(), Mode::Development).unwrap();
    }

    #[test]
    fn debug_output_never_contains_secret_values() {
        let value = format!("{:?}", settings());
        // Configuration stores only encrypted-vault entry names. There is no
        // plaintext password, access key or secret key field to leak.
        assert!(value.contains("pg-password"));
        assert!(value.contains("s3-access"));
        assert!(value.contains("s3-secret"));
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use async_trait::async_trait;
    use flowra_store::{
        DeleteRecord, ExpectedRevision, ObjectInfo, ObjectStore, PutOutcome, PutStatus, Record,
        RecordMutation, RecordOrder, RecordWrite, RuntimeRecordsStore, StoreError,
    };
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Clone)]
    struct Entry {
        revision: u64,
        ordinal: u64,
        sort_key: i64,
        value: Value,
    }

    #[derive(Default)]
    struct RecordsState {
        records: BTreeMap<(String, String), Entry>,
        next_ordinal: u64,
    }

    #[derive(Default)]
    pub(crate) struct MemoryRecords {
        state: Mutex<RecordsState>,
    }

    impl MemoryRecords {
        fn record(scope: &str, key: &str, entry: &Entry) -> Record {
            Record {
                scope: scope.to_owned(),
                key: key.to_owned(),
                revision: entry.revision,
                sort_key: entry.sort_key,
                value: entry.value.clone(),
            }
        }
    }

    #[async_trait]
    impl RuntimeRecordsStore for MemoryRecords {
        async fn get_record(&self, scope: &str, key: &str) -> Result<Option<Record>, StoreError> {
            let state = self.state.lock().unwrap();
            Ok(state
                .records
                .get(&(scope.to_owned(), key.to_owned()))
                .map(|entry| Self::record(scope, key, entry)))
        }

        async fn list_records(
            &self,
            scope: &str,
            prefix: &str,
            order: RecordOrder,
            limit: u32,
            offset: u64,
        ) -> Result<Vec<Record>, StoreError> {
            let state = self.state.lock().unwrap();
            let mut items: Vec<(String, Entry)> = state
                .records
                .iter()
                .filter(|((item_scope, key), _)| item_scope == scope && key.starts_with(prefix))
                .map(|((_, key), entry)| (key.clone(), entry.clone()))
                .collect();
            match order {
                RecordOrder::OrdinalAscending => items.sort_by_key(|(_, entry)| entry.ordinal),
                RecordOrder::SortDescending => items.sort_by(|left, right| {
                    right
                        .1
                        .sort_key
                        .cmp(&left.1.sort_key)
                        .then_with(|| left.0.cmp(&right.0))
                }),
            }
            Ok(items
                .into_iter()
                .skip(offset as usize)
                .take(limit as usize)
                .map(|(key, entry)| Self::record(scope, &key, &entry))
                .collect())
        }

        async fn mutate_records(
            &self,
            mutations: &[RecordMutation],
        ) -> Result<Vec<Option<Record>>, StoreError> {
            let mut state = self.state.lock().unwrap();
            let mut trial = RecordsState {
                records: state.records.clone(),
                next_ordinal: state.next_ordinal,
            };
            let mut output = Vec::new();
            for mutation in mutations {
                match mutation {
                    RecordMutation::Write(RecordWrite {
                        scope,
                        key,
                        expected,
                        sort_key,
                        value,
                    }) => {
                        let map_key = (scope.clone(), key.clone());
                        let existing = trial.records.get(&map_key).cloned();
                        let revision = match (expected, &existing) {
                            (ExpectedRevision::Any, Some(entry)) => entry.revision + 1,
                            (ExpectedRevision::Any, None) => 1,
                            (ExpectedRevision::Missing, Some(_)) => {
                                return Err(StoreError::Conflict(format!("{scope}/{key}")));
                            }
                            (ExpectedRevision::Missing, None) => 1,
                            (ExpectedRevision::Revision(wanted), Some(entry))
                                if entry.revision == *wanted =>
                            {
                                wanted + 1
                            }
                            (ExpectedRevision::Revision(_), _) => {
                                return Err(StoreError::Fenced(format!("{scope}/{key}")));
                            }
                        };
                        let ordinal =
                            existing
                                .as_ref()
                                .map(|entry| entry.ordinal)
                                .unwrap_or_else(|| {
                                    trial.next_ordinal += 1;
                                    trial.next_ordinal
                                });
                        let entry = Entry {
                            revision,
                            ordinal,
                            sort_key: *sort_key,
                            value: value.clone(),
                        };
                        trial.records.insert(map_key, entry.clone());
                        output.push(Some(Self::record(scope, key, &entry)));
                    }
                    RecordMutation::Delete(DeleteRecord {
                        scope,
                        key,
                        expected,
                    }) => {
                        let map_key = (scope.clone(), key.clone());
                        let existing = trial.records.get(&map_key).cloned();
                        match expected {
                            ExpectedRevision::Any => {
                                trial.records.remove(&map_key);
                                output.push(None);
                            }
                            ExpectedRevision::Revision(wanted)
                                if existing
                                    .as_ref()
                                    .is_some_and(|entry| entry.revision == *wanted) =>
                            {
                                trial.records.remove(&map_key);
                                output.push(None);
                            }
                            ExpectedRevision::Revision(_) => {
                                return Err(StoreError::Fenced(format!("{scope}/{key}")));
                            }
                            ExpectedRevision::Missing => {
                                return Err(StoreError::InvalidInput("delete missing".into()));
                            }
                        }
                    }
                }
            }
            *state = trial;
            Ok(output)
        }
    }

    #[derive(Default)]
    pub(crate) struct MemoryObjects {
        objects: Mutex<BTreeMap<(ObjectKind, String), Vec<u8>>>,
    }

    #[async_trait]
    impl ObjectStore for MemoryObjects {
        async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
            let digest = flowra_store::sha256_hex(bytes);
            let mut objects = self.objects.lock().unwrap();
            let key = (kind, digest.clone());
            let status = match objects.get(&key) {
                Some(existing) if existing == bytes => PutStatus::AlreadyPresent,
                Some(_) => return Err(StoreError::Corrupt("object mismatch".into())),
                None => {
                    objects.insert(key, bytes.to_vec());
                    PutStatus::Created
                }
            };
            Ok(PutOutcome {
                info: ObjectInfo {
                    kind,
                    digest,
                    size: bytes.len() as u64,
                    schema_version: flowra_store::OBJECT_SCHEMA_VERSION,
                },
                status,
            })
        }

        async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
            let objects = self.objects.lock().unwrap();
            let bytes = objects
                .get(&(kind, digest.to_owned()))
                .cloned()
                .ok_or_else(|| StoreError::NotFound(format!("{kind}/{digest}")))?;
            if flowra_store::sha256_hex(&bytes) != digest {
                return Err(StoreError::Corrupt("object digest mismatch".into()));
            }
            Ok(bytes)
        }

        async fn head(
            &self,
            kind: ObjectKind,
            digest: &str,
        ) -> Result<Option<ObjectInfo>, StoreError> {
            let objects = self.objects.lock().unwrap();
            Ok(objects
                .get(&(kind, digest.to_owned()))
                .map(|bytes| ObjectInfo {
                    kind,
                    digest: digest.to_owned(),
                    size: bytes.len() as u64,
                    schema_version: flowra_store::OBJECT_SCHEMA_VERSION,
                }))
        }
    }

    #[test]
    fn lifecycle_validates_limits_and_rechecks_before_reclaiming() {
        use flowra_store::lifecycle::{Policy, Stage, USAGE, location, sweep};
        use serde_json::json;
        let policy = Policy {
            max_items: 1,
            max_bytes: 10,
            grace_seconds: 2,
            ..Default::default()
        };
        for field in [
            "max_items",
            "max_bytes",
            "grace_seconds",
            "generation_history",
            "job_history",
        ] {
            let mut config = json!(policy);
            config[field] = json!(0);
            assert!(
                serde_json::from_value::<Policy>(config)
                    .unwrap()
                    .validate()
                    .is_err()
            );
        }
        assert!(serde_json::from_value::<Policy>(json!({"maxItems":10})).is_err());
        let db = MemoryRecords::default();
        let store = S3ObjectStore::new(flowra_store::S3Config::new(
            "https://objects.example.test",
            "us-east-1",
            "test-bucket",
            "fixture",
            "fixture",
        ))
        .unwrap();
        let row = |scope: &str, key: &str, value| RecordWrite {
            scope: scope.into(),
            key: key.into(),
            expected: ExpectedRevision::Any,
            value,
            sort_key: 0,
        };
        let mut sync = json!({"id":"orders","status":"running","runtime":{
            "generation":1,"attempt":1,"activeJobId":"j1",
            "checkpoint":{"runId":"sync-orders-g1","checkpointId":0,"pendingOutput":false}}});
        let stage = Stage::current(&sync, location(&store)).unwrap();
        let digest = "a".repeat(64);
        let handle = row(
            "test.handles",
            &digest,
            json!({"stage":stage.token(),"body":{"handle":digest}}),
        );
        let write_sync =
            |v: &Value| RecordMutation::Write(row("management.sync", "orders", v.clone()));
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                db.mutate_records(&[write_sync(&sync)]).await.unwrap();
                stage
                    .reserve(&db, policy, "handle", &digest, 10, Some(handle))
                    .await
                    .unwrap();
                assert!(
                    matches!(stage.reserve(&db,policy,"snapshot",&digest,1,None).await,
                Err(StoreError::Unavailable(code)) if code=="staging_quota_exceeded")
                );
                let usage = db.get_record(USAGE, "orders").await.unwrap().unwrap().value;
                assert_eq!(usage["items"], 1);
                assert_eq!(usage["bytes"], 10);
                assert_eq!(usage["denied"], true);
                let mut offset = 0;
                assert_eq!(
                    sweep(&db, &store, policy, &mut offset, 1000)
                        .await
                        .unwrap()
                        .eligible,
                    0
                );
                sync["runtime"]["attempt"] = json!(2);
                sync["ranges"] = json!({"stageAttempt":1});
                db.mutate_records(&[write_sync(&sync)]).await.unwrap();
                assert_eq!(
                    sweep(&db, &store, policy, &mut offset, 2000)
                        .await
                        .unwrap()
                        .eligible,
                    0
                );
                sync["ranges"] = Value::Null;
                db.mutate_records(&[write_sync(&sync)]).await.unwrap();
                assert!(matches!(
                    stage
                        .reserve(&db, policy, "snapshot", &digest, 1, None)
                        .await,
                    Err(StoreError::Fenced(_))
                ));
                let dry = Policy {
                    dry_run: true,
                    ..policy
                };
                assert_eq!(
                    sweep(&db, &store, dry, &mut offset, 3000)
                        .await
                        .unwrap()
                        .eligible,
                    1
                );
                assert_eq!(
                    sweep(&db, &store, policy, &mut offset, 6000)
                        .await
                        .unwrap()
                        .removed,
                    0
                );
                assert_eq!(
                    sweep(&db, &store, policy, &mut offset, 7999)
                        .await
                        .unwrap()
                        .removed,
                    0
                );
                assert_eq!(
                    sweep(&db, &store, dry, &mut offset, 8100)
                        .await
                        .unwrap()
                        .removed,
                    0
                );
                assert!(
                    db.get_record("test.handles", &digest)
                        .await
                        .unwrap()
                        .is_some()
                );
                assert_eq!(
                    sweep(&db, &store, policy, &mut offset, 8200)
                        .await
                        .unwrap()
                        .released_bytes,
                    10
                );
                assert!(
                    db.get_record("test.handles", &digest)
                        .await
                        .unwrap()
                        .is_none()
                );
                assert_eq!(
                    db.get_record(USAGE, "orders").await.unwrap().unwrap().value["items"],
                    0
                );
                assert_eq!(
                    sweep(&db, &store, policy, &mut offset, 9000)
                        .await
                        .unwrap()
                        .removed,
                    0
                );
            });
    }

    #[test]
    fn archive_waits_for_acknowledgement_and_two_separate_grace_periods() {
        use flowra_store::lifecycle::{Policy, Stage, location, sweep};
        use serde_json::json;
        let db = MemoryRecords::default();
        let store = S3ObjectStore::new(flowra_store::S3Config::new(
            "https://objects.example.test",
            "us-east-1",
            "test-bucket",
            "fixture",
            "fixture",
        ))
        .unwrap();
        let policy = Policy {
            grace_seconds: 2,
            ..Default::default()
        };
        let row = |scope: &str, key: &str, value| RecordWrite {
            scope: scope.into(),
            key: key.into(),
            expected: ExpectedRevision::Any,
            value,
            sort_key: 0,
        };
        let sync = |generation: u64, pending: bool| {
            json!({"id":"orders","runtime":{
            "generation":generation,"attempt":generation,"activeJobId":"j1",
            "checkpoint":{"runId":format!("sync-orders-g{generation}"),"checkpointId":u64::from(generation>1),"pendingOutput":pending}}})
        };
        let write_sync = |g, p| RecordMutation::Write(row("management.sync", "orders", sync(g, p)));
        let history = json!({"sync_managed":true,"run":{"task_id":"orders","run_id":"sync-orders-g1",
            "current_generation":1,"last_committed_checkpoint":1},"handles":{"sink":{"state":"committed"}},
            "checkpoints":{"1":{"state":"committed"}}});
        let stage = Stage::current(&sync(1, false), location(&store)).unwrap();
        let digest = "b".repeat(32);
        let handle = row(
            "test.handles",
            &digest,
            json!({"stage":stage.token(),"body":{"handle":digest}}),
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                db.mutate_records(&[write_sync(1, false)]).await.unwrap();
                stage
                    .reserve(&db, policy, "handle", &digest, 10, Some(handle))
                    .await
                    .unwrap();
                db.mutate_records(&[
                    write_sync(2, false),
                    RecordMutation::Write(row("checkpoint.run", "sync-orders-g1", history.clone())),
                ])
                .await
                .unwrap();
                let mut cursor = 0;
                assert_eq!(
                    sweep(&db, &store, policy, &mut cursor, 10000)
                        .await
                        .unwrap()
                        .eligible,
                    0
                );
                db.mutate_records(&[write_sync(3, true)]).await.unwrap();
                assert_eq!(
                    sweep(&db, &store, policy, &mut cursor, 13000)
                        .await
                        .unwrap()
                        .eligible,
                    0
                );
                db.mutate_records(&[write_sync(3, false)]).await.unwrap();
                assert_eq!(
                    sweep(&db, &store, policy, &mut cursor, 16000)
                        .await
                        .unwrap()
                        .eligible,
                    0
                );
                assert!(
                    db.get_record("checkpoint.run", "sync-orders-g1")
                        .await
                        .unwrap()
                        .is_some()
                );
                assert_eq!(
                    sweep(&db, &store, policy, &mut cursor, 18000)
                        .await
                        .unwrap()
                        .removed,
                    0
                );
                let archive = db
                    .get_record("lifecycle.archive", "orders")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    archive.value["digest"],
                    flowra_store::canonical_json_sha256_hex(&history).unwrap()
                );
                assert!(
                    db.get_record("checkpoint.run", "sync-orders-g1")
                        .await
                        .unwrap()
                        .is_none()
                );
                assert_eq!(
                    sweep(&db, &store, policy, &mut cursor, 20000)
                        .await
                        .unwrap()
                        .removed,
                    1
                );
            });
    }

    pub(crate) fn memory_backend() -> Arc<SharedBackend> {
        Arc::new(
            SharedBackend::new(
                Arc::new(MemoryRecords::default()),
                Arc::new(MemoryObjects::default()),
            )
            .unwrap(),
        )
    }
}
