//! Non-secret connector profiles plus P03 vault resolution.
//!
//! The Worker-private profile file never contains a password or object-store
//! key. It names vault entries, endpoints, certificate paths, TLS modes and
//! source database identity. Secret values stay in encrypted vault entries.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use flowra_plugin_sdk::PluginError;
use flowra_security::Mode;
use flowra_security::vault::{SecretVault, load_key_file};
use flowra_store::{MySqlConfig, MySqlSslMode, PgConfig, PgSslMode, S3Config};
use serde::Deserialize;

use crate::{bounded_message, err};

const MAX_PROFILE_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Deserialize)]
pub struct ProfileFile {
    pub profiles: BTreeMap<String, ProfileSource>,
    /// Other native connectors share the Worker-configured profile file and
    /// keep their own named sections there (for example Kafka exports,
    /// mirrors or PostgreSQL feeds). Unknown sections are never read here.
    #[serde(default, flatten)]
    pub other: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProfileMode {
    #[default]
    Production,
    Development,
}

impl ProfileMode {
    fn mode(self) -> Mode {
        match self {
            Self::Production => Mode::Production,
            Self::Development => Mode::Development,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TlsMode {
    #[default]
    VerifyFull,
    Disable,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileSource {
    #[serde(default)]
    pub mode: ProfileMode,
    pub mysql: MysqlSource,
    pub state: StateSource,
    pub objects: ObjectsSource,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MysqlSource {
    pub host: String,
    pub port: u16,
    pub user_secret: String,
    pub password_secret: String,
    pub database: String,
    #[serde(default)]
    pub ssl_mode: TlsMode,
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
    #[serde(default)]
    pub server_name: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub connect_timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
pub enum StateSource {
    Postgres {
        host: String,
        port: u16,
        user_secret: String,
        password_secret: String,
        database: String,
        #[serde(default)]
        ssl_mode: TlsMode,
        #[serde(default)]
        ca_cert: Option<PathBuf>,
        #[serde(default = "default_timeout_ms")]
        connect_timeout_ms: u64,
        /// Explicitly advance an older metadata schema to the version
        /// compiled into the runtime. Never downgrades.
        #[serde(default)]
        migrate: bool,
    },
    Mysql {
        host: String,
        port: u16,
        user_secret: String,
        password_secret: String,
        database: String,
        #[serde(default)]
        ssl_mode: TlsMode,
        #[serde(default)]
        ca_cert: Option<PathBuf>,
        #[serde(default)]
        server_name: Option<String>,
        #[serde(default = "default_timeout_ms")]
        connect_timeout_ms: u64,
        #[serde(default)]
        migrate: bool,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectsSource {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    #[serde(default)]
    pub prefix: Option<String>,
    pub access_key_secret: String,
    pub secret_key_secret: String,
    #[serde(default)]
    pub session_token_secret: Option<String>,
    #[serde(default)]
    pub allow_insecure_http: bool,
    #[serde(default = "default_max_object_bytes")]
    pub max_object_bytes: u64,
    #[serde(default = "default_multipart_threshold")]
    pub multipart_threshold: u64,
    #[serde(default = "default_part_size")]
    pub part_size: u64,
    #[serde(default = "default_timeout_ms")]
    pub request_timeout_ms: u64,
    #[serde(default)]
    pub extra_ca_cert: Option<PathBuf>,
}

fn default_timeout_ms() -> u64 {
    10_000
}
fn default_max_object_bytes() -> u64 {
    64 * 1024 * 1024
}
fn default_multipart_threshold() -> u64 {
    8 * 1024 * 1024
}
fn default_part_size() -> u64 {
    8 * 1024 * 1024
}

#[derive(Clone)]
pub enum ResolvedState {
    Postgres(PgConfig),
    Mysql(MySqlConfig),
}

#[derive(Clone)]
pub struct ResolvedProfile {
    pub name: String,
    pub mode: Mode,
    pub mysql: MySqlConfig,
    pub state: ResolvedState,
    pub migrate: bool,
    pub objects: S3Config,
}

impl std::fmt::Debug for ResolvedProfile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResolvedProfile")
            .field("name", &self.name)
            .field("mode", &self.mode)
            .field("mysql", &self.mysql)
            .field("migrate", &self.migrate)
            .field("objects", &self.objects)
            .finish_non_exhaustive()
    }
}

fn valid_secret_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn secret(vault: &SecretVault, name: &str) -> Result<String, PluginError> {
    if !valid_secret_name(name) {
        return Err(PluginError::at("invalid_secret_name", "/profile"));
    }
    let value = vault.get(name).map_err(|_| err("secret_unavailable"))?;
    String::from_utf8(value.as_bytes().to_vec()).map_err(|_| err("secret_unavailable"))
}

fn validated_host(host: &str, mode: Mode) -> Result<(), PluginError> {
    flowra_security::validate_remote_host(host, mode, mode == Mode::Development)
        .map_err(|_| err("invalid_mysql_host"))
}

fn read_pem(path: &Path) -> Result<String, PluginError> {
    let bytes = fs::read(path).map_err(|_| err("ca_cert_unavailable"))?;
    String::from_utf8(bytes).map_err(|_| err("ca_cert_invalid"))
}

impl ProfileSource {
    /// Validate the non-secret profile and resolve referenced vault entries.
    pub fn resolve(&self, name: &str, vault: &SecretVault) -> Result<ResolvedProfile, PluginError> {
        let mode = self.mode.mode();
        validated_host(&self.mysql.host, mode)?;
        if self.mysql.port == 0 || !(1..=300_000).contains(&self.mysql.connect_timeout_ms) {
            return Err(err("invalid_mysql_profile"));
        }
        if !(1..=64).contains(&self.mysql.database.len())
            || !self
                .mysql
                .database
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$' | b'-'))
        {
            return Err(err("invalid_mysql_database"));
        }
        let user = secret(vault, &self.mysql.user_secret)?;
        let password = secret(vault, &self.mysql.password_secret)?;
        let mut mysql = MySqlConfig::new(
            self.mysql.host.clone(),
            self.mysql.port,
            user,
            password,
            self.mysql.database.clone(),
        );
        mysql.connect_timeout_ms = self.mysql.connect_timeout_ms;
        match self.mysql.ssl_mode {
            TlsMode::Disable => {
                if mode != Mode::Development {
                    return Err(err("mysql_tls_required"));
                }
                mysql.ssl_mode = MySqlSslMode::Disable;
            }
            TlsMode::VerifyFull => {
                let ca = self
                    .mysql
                    .ca_cert
                    .clone()
                    .ok_or_else(|| err("ca_cert_required"))?;
                let server_name = self
                    .mysql
                    .server_name
                    .clone()
                    .ok_or_else(|| err("server_name_required"))?;
                if !ca.is_file() {
                    return Err(err("ca_cert_unavailable"));
                }
                mysql.ssl_mode = MySqlSslMode::VerifyFull;
                mysql.root_ca = Some(ca);
                mysql.server_name = Some(server_name);
            }
        }

        let (state, migrate, objects) = resolve_storage(&self.state, &self.objects, mode, vault)?;
        Ok(ResolvedProfile {
            name: name.to_owned(),
            mode,
            mysql,
            state,
            migrate,
            objects,
        })
    }
}

/// Consumers of immutable batches do not need source database credentials.
pub fn resolve_storage(
    state: &StateSource,
    objects: &ObjectsSource,
    mode: Mode,
    vault: &SecretVault,
) -> Result<(ResolvedState, bool, S3Config), PluginError> {
    let (state, migrate) = match state {
        StateSource::Postgres {
            host,
            port,
            user_secret,
            password_secret,
            database,
            ssl_mode,
            ca_cert,
            connect_timeout_ms,
            migrate,
        } => {
            validated_host(host, mode)?;
            if *port == 0 || !(1..=300_000).contains(connect_timeout_ms) {
                return Err(err("invalid_state_profile"));
            }
            let user = secret(vault, user_secret)?;
            let password = secret(vault, password_secret)?;
            let mut config = PgConfig::new(host.clone(), *port, user, password, database.clone());
            config.connect_timeout_ms = *connect_timeout_ms;
            config.application_name = "flowra-mysql-source".into();
            match ssl_mode {
                TlsMode::Disable => {
                    if mode != Mode::Development {
                        return Err(err("state_tls_required"));
                    }
                    config.ssl_mode = PgSslMode::Disable;
                }
                TlsMode::VerifyFull => {
                    config.ssl_mode = PgSslMode::VerifyFull;
                    if let Some(path) = ca_cert {
                        config.ca_cert_pem = Some(read_pem(path)?);
                    }
                }
            }
            (ResolvedState::Postgres(config), *migrate)
        }
        StateSource::Mysql {
            host,
            port,
            user_secret,
            password_secret,
            database,
            ssl_mode,
            ca_cert,
            server_name,
            connect_timeout_ms,
            migrate,
        } => {
            validated_host(host, mode)?;
            if *port == 0 || !(1..=300_000).contains(connect_timeout_ms) {
                return Err(err("invalid_state_profile"));
            }
            let user = secret(vault, user_secret)?;
            let password = secret(vault, password_secret)?;
            let mut config =
                MySqlConfig::new(host.clone(), *port, user, password, database.clone());
            config.connect_timeout_ms = *connect_timeout_ms;
            match ssl_mode {
                TlsMode::Disable => {
                    if mode != Mode::Development {
                        return Err(err("state_tls_required"));
                    }
                    config.ssl_mode = MySqlSslMode::Disable;
                }
                TlsMode::VerifyFull => {
                    let ca = ca_cert.clone().ok_or_else(|| err("ca_cert_required"))?;
                    let server_name = server_name
                        .clone()
                        .ok_or_else(|| err("server_name_required"))?;
                    if !ca.is_file() {
                        return Err(err("ca_cert_unavailable"));
                    }
                    config.ssl_mode = MySqlSslMode::VerifyFull;
                    config.root_ca = Some(ca);
                    config.server_name = Some(server_name);
                }
            }
            (ResolvedState::Mysql(config), *migrate)
        }
    };

    if objects.endpoint.is_empty()
        || objects.endpoint.len() > 512
        || objects.endpoint.contains('@')
        || objects.region.is_empty()
        || objects.region.len() > 64
        || objects.bucket.is_empty()
        || objects.bucket.len() > 63
        || objects.max_object_bytes == 0
        || objects.max_object_bytes > 16 * 1024 * 1024 * 1024
        || objects.multipart_threshold == 0
        || objects.multipart_threshold > objects.max_object_bytes
        || objects.part_size < 5 * 1024 * 1024
        || objects.part_size > objects.max_object_bytes
        || !(1..=300_000).contains(&objects.request_timeout_ms)
    {
        return Err(err("invalid_objects_profile"));
    }
    if mode.is_production()
        && (objects.allow_insecure_http || !objects.endpoint.starts_with("https://"))
    {
        return Err(err("objects_tls_required"));
    }
    if !objects.endpoint.starts_with("https://") && !objects.endpoint.starts_with("http://") {
        return Err(err("invalid_objects_endpoint"));
    }
    let access = secret(vault, &objects.access_key_secret)?;
    let secret_key = secret(vault, &objects.secret_key_secret)?;
    let session_token = objects
        .session_token_secret
        .as_deref()
        .map(|name| secret(vault, name))
        .transpose()?;
    let mut config = S3Config::new(
        objects.endpoint.clone(),
        objects.region.clone(),
        objects.bucket.clone(),
        access,
        secret_key,
    );
    config.prefix = objects.prefix.clone();
    config.session_token = session_token;
    config.allow_insecure_http = objects.allow_insecure_http;
    config.max_object_bytes = objects.max_object_bytes;
    config.multipart_threshold = objects.multipart_threshold as usize;
    config.part_size = objects.part_size as usize;
    config.request_timeout_ms = objects.request_timeout_ms;
    config.retry = flowra_store::RetryPolicy {
        max_attempts: 4,
        base_delay_ms: 100,
        max_delay_ms: 2_000,
    };
    if let Some(path) = &objects.extra_ca_cert {
        config.extra_ca_pem = Some(read_pem(path)?);
    }
    // Validate endpoint syntax early, without network traffic.
    flowra_store::S3ObjectStore::new(config.clone()).map_err(|error| {
        PluginError::detail("invalid_objects_profile", None, bounded_message(error))
    })?;

    Ok((state, migrate, config))
}

fn read_profile_file(path: &Path) -> Result<ProfileFile, PluginError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| err("profiles_unavailable"))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() > MAX_PROFILE_FILE_BYTES
    {
        return Err(err("profiles_invalid"));
    }
    let bytes = fs::read(path).map_err(|_| err("profiles_unavailable"))?;
    serde_json::from_slice(&bytes).map_err(|_| err("profiles_invalid"))
}

/// Load one named profile from the Worker-private profile file and the
/// encrypted vault. Paths come from `FLOWRA_NATIVE_PROFILES`, `FLOWRA_VAULT`
/// and `FLOWRA_VAULT_KEY_FILE`; no secret value is accepted from job config.
pub fn load_profile(name: &str) -> Result<ResolvedProfile, PluginError> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(PluginError::at("invalid_profile", "/config/profile"));
    }
    let profiles_path = std::env::var_os("FLOWRA_NATIVE_PROFILES")
        .map(PathBuf::from)
        .ok_or_else(|| err("profiles_unavailable"))?;
    let vault_path = std::env::var_os("FLOWRA_VAULT")
        .map(PathBuf::from)
        .ok_or_else(|| err("vault_unavailable"))?;
    let key_path = std::env::var_os("FLOWRA_VAULT_KEY_FILE")
        .map(PathBuf::from)
        .ok_or_else(|| err("vault_unavailable"))?;
    if !profiles_path.is_absolute() || !vault_path.is_absolute() || !key_path.is_absolute() {
        return Err(err("profile_paths_must_be_absolute"));
    }
    let file = read_profile_file(&profiles_path)?;
    let source = file
        .profiles
        .get(name)
        .ok_or_else(|| PluginError::at("profile_not_found", "/config/profile"))?;
    let key = load_key_file(&key_path).map_err(|_| err("vault_unavailable"))?;
    let vault = SecretVault::open(&vault_path, &key).map_err(|_| err("vault_unavailable"))?;
    source.resolve(name, &vault)
}
