use crate::config::valid_id;
use flowra_security::Mode;
use flowra_security::vault::{SecretVault, load_key_file};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

pub(crate) const DEFAULT_STORE: &str = "management.sqlite";
pub(crate) const DEFAULT_CONFIRMATION_TTL_MS: u64 = 60_000;
pub(crate) const DEFAULT_CHECKPOINT_DIR: &str = "checkpoints";
pub(crate) const DEFAULT_API_WORKERS: usize = 8;
pub(crate) const DEFAULT_API_QUEUE: usize = 64;
pub(crate) const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 5_000;
pub(crate) const DEFAULT_SYNC_TICK_MS: u64 = 120;
const MAX_TOKEN_BYTES: u64 = 4096;
const MAX_IDENTITIES: usize = 8;
const MAX_API_WORKERS: usize = 64;
const MAX_API_QUEUE: usize = 4096;
const MAX_REQUEST_TIMEOUT_MS: u64 = 60_000;
const MAX_SYNC_TICK_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CallerRole {
    Viewer,
    Designer,
    Operator,
    Admin,
}

impl CallerRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Designer => "designer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }

    pub fn permits_write(self, action: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Viewer => false,
            Self::Designer => matches!(action, "drafts.save" | "drafts.delete" | "jobs.preview"),
            Self::Operator => matches!(
                action,
                "syncs.save"
                    | "syncs.test"
                    | "syncs.start"
                    | "syncs.pause"
                    | "syncs.resume"
                    | "syncs.stop"
                    | "jobs.cancel"
                    | "connections.save"
                    | "connections.test"
                    | "nodes.drain"
                    | "nodes.resume"
            ),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct IdentitySettings {
    pub role: CallerRole,
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    #[serde(default)]
    pub token_secret: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TlsSettings {
    pub ca: PathBuf,
    pub certificate: PathBuf,
    pub key: PathBuf,
    #[serde(default)]
    pub server_name: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Settings {
    pub address: SocketAddr,
    #[serde(default)]
    pub advertise_address: Option<SocketAddr>,
    #[serde(default)]
    pub discovery: Option<PathBuf>,
    #[serde(default = "default_store")]
    pub store: PathBuf,
    #[serde(default = "default_checkpoint_dir")]
    pub checkpoint_dir: PathBuf,
    pub identities: BTreeMap<String, IdentitySettings>,
    #[serde(default = "default_ttl")]
    pub confirmation_ttl_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsSettings>,
    #[serde(default)]
    pub vault: Option<PathBuf>,
    #[serde(default)]
    pub vault_key_file: Option<PathBuf>,
    /// Fixed management request worker pool. Each worker owns its own Store
    /// connection and handles one connection at a time.
    #[serde(default = "default_api_workers")]
    pub api_workers: usize,
    /// Bounded queue of accepted connections waiting for an API worker.
    #[serde(default = "default_api_queue")]
    pub api_queue: usize,
    /// Per-connection read and write deadline.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// Delay between independent sync controller rounds.
    #[serde(default = "default_sync_tick_ms")]
    pub sync_tick_ms: u64,
}

fn default_store() -> PathBuf {
    PathBuf::from(DEFAULT_STORE)
}

fn default_checkpoint_dir() -> PathBuf {
    PathBuf::from(DEFAULT_CHECKPOINT_DIR)
}

fn default_ttl() -> u64 {
    DEFAULT_CONFIRMATION_TTL_MS
}

fn default_api_workers() -> usize {
    DEFAULT_API_WORKERS
}

fn default_api_queue() -> usize {
    DEFAULT_API_QUEUE
}

fn default_request_timeout_ms() -> u64 {
    DEFAULT_REQUEST_TIMEOUT_MS
}

fn default_sync_tick_ms() -> u64 {
    DEFAULT_SYNC_TICK_MS
}

fn valid_relative_file(path: &Path) -> bool {
    !path.as_os_str().is_empty() && path != Path::new(":memory:") && path.components().count() <= 8
}

#[derive(Clone)]
pub(crate) struct TokenMaterial {
    pub role: CallerRole,
    pub current: String,
    pub previous: Option<String>,
}

impl Settings {
    pub fn validate(&self, mode: Mode) -> Result<(), String> {
        flowra_security::validate_listen(self.address, mode, self.advertise_address)?;
        if self.store.as_os_str().is_empty() || self.store == Path::new(":memory:") {
            return Err("management.store requires a file".into());
        }
        if !valid_relative_file(&self.checkpoint_dir) {
            return Err("management.checkpointDir requires a bounded directory path".into());
        }
        if self
            .discovery
            .as_ref()
            .is_some_and(|path| !valid_relative_file(path))
        {
            return Err("management.discovery requires a relative file name".into());
        }
        if !(1..=MAX_IDENTITIES).contains(&self.identities.len()) {
            return Err("management.identities must have 1..=8 entries".into());
        }
        if !self
            .identities
            .values()
            .any(|identity| identity.role == CallerRole::Admin)
        {
            return Err("management.identities needs at least one admin".into());
        }
        if !(10..=3_600_000).contains(&self.confirmation_ttl_ms) {
            return Err("management.confirmationTtlMs must be in 10..=3600000".into());
        }
        if !(1..=MAX_API_WORKERS).contains(&self.api_workers) {
            return Err(format!(
                "management.apiWorkers must be in 1..={MAX_API_WORKERS}"
            ));
        }
        if !(1..=MAX_API_QUEUE).contains(&self.api_queue) {
            return Err(format!(
                "management.apiQueue must be in 1..={MAX_API_QUEUE}"
            ));
        }
        if !(100..=MAX_REQUEST_TIMEOUT_MS).contains(&self.request_timeout_ms) {
            return Err(format!(
                "management.requestTimeoutMs must be in 100..={MAX_REQUEST_TIMEOUT_MS}"
            ));
        }
        if !(20..=MAX_SYNC_TICK_MS).contains(&self.sync_tick_ms) {
            return Err(format!(
                "management.syncTickMs must be in 20..={MAX_SYNC_TICK_MS}"
            ));
        }
        for (name, identity) in &self.identities {
            if !valid_id(name) {
                return Err("management identity name must be a bounded identifier".into());
            }
            match (&identity.token_file, &identity.token_secret) {
                (Some(path), None) => {
                    if mode.is_production() {
                        return Err(
                            "production identities must use tokenSecret, not plaintext tokenFile"
                                .into(),
                        );
                    }
                    if !valid_relative_file(path) {
                        return Err("management identity tokenFile is invalid".into());
                    }
                }
                (None, Some(name)) => {
                    validate_secret_name(name)?;
                }
                _ => {
                    return Err(
                        "management identity requires exactly one of tokenFile or tokenSecret"
                            .into(),
                    );
                }
            }
        }
        if let Some(tls) = &self.tls {
            for path in [&tls.ca, &tls.certificate, &tls.key] {
                if !valid_relative_file(path) {
                    return Err("management TLS credential path is invalid".into());
                }
            }
            if tls
                .server_name
                .as_deref()
                .is_some_and(|name| name.is_empty() || name.len() > 253 || !name.is_ascii())
            {
                return Err("management TLS serverName is invalid".into());
            }
        }
        if self
            .vault
            .as_ref()
            .is_some_and(|path| !valid_relative_file(path))
        {
            return Err("management.vault path is invalid".into());
        }
        if self
            .vault_key_file
            .as_ref()
            .is_some_and(|path| !valid_relative_file(path))
        {
            return Err("management.vaultKeyFile path is invalid".into());
        }
        if self
            .identities
            .values()
            .any(|identity| identity.token_secret.is_some())
            && self.vault.is_none()
        {
            return Err("tokenSecret identities require management.vault".into());
        }
        if mode.is_production() {
            let tls = self
                .tls
                .as_ref()
                .ok_or("production management requires TLS")?;
            if tls.server_name.as_deref().is_none_or(str::is_empty) {
                return Err("production management TLS requires serverName".into());
            }
            if self.vault.is_none() {
                return Err("production management requires an encrypted vault".into());
            }
        }
        Ok(())
    }

    pub fn discovery_path(&self, base: &Path, node_id: &str) -> PathBuf {
        base.join(
            self.discovery
                .clone()
                .unwrap_or_else(|| PathBuf::from(format!("{node_id}.management.json"))),
        )
    }

    pub fn tls_server_name(&self) -> Option<&str> {
        self.tls
            .as_ref()
            .map(|tls| tls.server_name.as_deref().unwrap_or("localhost"))
    }

    fn vault_key_path(&self, base: &Path) -> Result<PathBuf, String> {
        if let Some(path) = &self.vault_key_file {
            return Ok(base.join(path));
        }
        std::env::var_os("FLOWRA_VAULT_KEY_FILE")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .ok_or_else(|| "vault key file is not configured".into())
    }

    pub(crate) fn open_vault(&self, base: &Path) -> Result<SecretVault, String> {
        let vault_path = self
            .vault
            .as_ref()
            .ok_or_else(|| "management.vault is not configured".to_owned())?;
        let key_path = self.vault_key_path(base)?;
        let key = load_key_file(&key_path).map_err(|error| error.to_string())?;
        SecretVault::open(&base.join(vault_path), &key).map_err(|error| error.to_string())
    }

    pub(crate) fn vault_configured(&self) -> bool {
        self.vault.is_some()
    }

    /// Load current token values (used by CLI clients). Secrets never appear
    /// in Debug output or error messages.
    pub fn load_tokens(
        &self,
        base: &Path,
    ) -> Result<BTreeMap<String, (CallerRole, String)>, String> {
        Ok(self
            .load_token_materials(base)?
            .into_iter()
            .map(|(name, material)| (name, (material.role, material.current)))
            .collect())
    }

    /// Load current and previous rotation-window tokens for server auth.
    pub fn load_token_materials(
        &self,
        base: &Path,
    ) -> Result<BTreeMap<String, TokenMaterial>, String> {
        let vault = if self
            .identities
            .values()
            .any(|identity| identity.token_secret.is_some())
        {
            Some(self.open_vault(base)?)
        } else {
            None
        };
        let mut tokens = BTreeMap::new();
        for (name, identity) in &self.identities {
            let (current, previous) = if let Some(secret_name) = &identity.token_secret {
                let (current, previous) = vault
                    .as_ref()
                    .ok_or_else(|| "vault unavailable".to_owned())?
                    .current_and_previous(secret_name)
                    .map_err(|error| format!("vault secret for identity {name}: {error}"))?;
                let current = validate_token_bytes(current.as_bytes(), name)?;
                let previous = previous
                    .map(|value| validate_token_bytes(value.as_bytes(), name))
                    .transpose()?;
                (current, previous)
            } else {
                let path = &identity
                    .token_file
                    .as_ref()
                    .ok_or_else(|| format!("token file missing for identity {name}"))?;
                let token = load_token_file(&base.join(path), name)?;
                (token, None)
            };
            tokens.insert(
                name.clone(),
                TokenMaterial {
                    role: identity.role,
                    current,
                    previous,
                },
            );
        }
        Ok(tokens)
    }
}

fn validate_secret_name(name: &str) -> Result<(), String> {
    if !(1..=64).contains(&name.len())
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err("management identity tokenSecret name is invalid".into());
    }
    Ok(())
}

fn validate_token_bytes(bytes: &[u8], name: &str) -> Result<String, String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| format!("token for identity {name} is not UTF-8"))?;
    let token = text.trim();
    if !(16..=256).contains(&token.len())
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b'"' && byte != b'\\')
    {
        return Err(format!("token for identity {name} is invalid"));
    }
    Ok(token.to_owned())
}

fn load_token_file(path: &Path, name: &str) -> Result<String, String> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|_| format!("cannot open token file for identity {name}"))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() > MAX_TOKEN_BYTES
    {
        return Err(format!("invalid token file for identity {name}"));
    }
    let bytes =
        fs::read(path).map_err(|_| format!("cannot read token file for identity {name}"))?;
    if bytes.len() as u64 > MAX_TOKEN_BYTES {
        return Err(format!("invalid token file for identity {name}"));
    }
    validate_token_bytes(&bytes, name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn settings() -> Settings {
        serde_json::from_value(json!({
            "address": "127.0.0.1:0",
            "identities": {
                "admin": {"role":"admin","tokenFile":"admin.token"},
                "viewer": {"role":"viewer","tokenFile":"viewer.token"}
            }
        }))
        .unwrap()
    }

    #[test]
    fn settings_are_development_loopback_bounded_and_need_an_admin() {
        assert!(settings().validate(Mode::Development).is_ok());
        assert!(settings().validate(Mode::Production).is_err());
        let mut remote = settings();
        remote.address = "0.0.0.0:9761".parse().unwrap();
        assert!(remote.validate(Mode::Development).is_err());
        assert!(remote.validate(Mode::Production).is_err());
        let mut no_admin = settings();
        for identity in no_admin.identities.values_mut() {
            identity.role = CallerRole::Viewer;
        }
        assert!(no_admin.validate(Mode::Development).is_err());
        let mut short = settings();
        short.confirmation_ttl_ms = 1;
        assert!(short.validate(Mode::Development).is_err());
    }

    #[test]
    fn production_requires_tls_vault_and_secret_backed_identities() {
        let mut value: Settings = serde_json::from_value(json!({
            "address": "192.0.2.10:9761",
            "vault": "secrets.json",
            "vaultKeyFile": "master.key",
            "tls": {
                "ca": "ca.der", "certificate": "coordinator.der", "key": "coordinator.key",
                "serverName": "coordinator.internal"
            },
            "identities": {
                "admin": {"role": "admin", "tokenSecret": "management-admin-token"}
            }
        }))
        .unwrap();
        assert!(value.validate(Mode::Production).is_ok());
        let mut no_tls = value.clone();
        no_tls.tls = None;
        assert!(no_tls.validate(Mode::Production).is_err());
        let mut file_identity: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap();
        file_identity["identities"]["admin"] = json!({"role": "admin", "tokenFile": "admin.token"});
        let file_identity: Settings = serde_json::from_value(file_identity).unwrap();
        assert!(file_identity.validate(Mode::Production).is_err());
        value.vault = None;
        assert!(value.validate(Mode::Production).is_err());
    }

    #[test]
    fn checkpoint_directory_defaults_and_is_bounded() {
        let value = settings();
        assert_eq!(value.checkpoint_dir, PathBuf::from("checkpoints"));
        let mut missing = value.clone();
        missing.checkpoint_dir = PathBuf::new();
        assert!(missing.validate(Mode::Development).is_err());
        let mut memory = value.clone();
        memory.checkpoint_dir = PathBuf::from(":memory:");
        assert!(memory.validate(Mode::Development).is_err());
        let mut deep = value;
        deep.checkpoint_dir = PathBuf::from("a/b/c/d/e/f/g/h/i");
        assert!(deep.validate(Mode::Development).is_err());
    }

    #[test]
    fn token_files_are_bounded_and_reject_links_and_weak_values() {
        let tmp = tempfile::tempdir().unwrap();
        let value = settings();
        fs::write(tmp.path().join("admin.token"), "a".repeat(64)).unwrap();
        fs::write(tmp.path().join("viewer.token"), "b".repeat(64)).unwrap();
        let tokens = value.load_tokens(tmp.path()).unwrap();
        assert_eq!(tokens["admin"].0, CallerRole::Admin);
        fs::write(tmp.path().join("viewer.token"), "short").unwrap();
        assert!(value.load_tokens(tmp.path()).is_err());
        fs::write(tmp.path().join("viewer.token"), "b".repeat(64)).unwrap();
        fs::remove_file(tmp.path().join("viewer.token")).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                tmp.path().join("admin.token"),
                tmp.path().join("viewer.token"),
            )
            .unwrap();
            assert!(value.load_tokens(tmp.path()).is_err());
        }
        let mut empty = value;
        empty.identities.clear();
        assert!(empty.validate(Mode::Development).is_err());
    }
}
