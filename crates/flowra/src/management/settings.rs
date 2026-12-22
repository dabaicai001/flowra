use crate::config::valid_id;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

pub(crate) const DEFAULT_STORE: &str = "management.sqlite";
pub(crate) const DEFAULT_CONFIRMATION_TTL_MS: u64 = 60_000;
pub(crate) const DEFAULT_CHECKPOINT_DIR: &str = "checkpoints";
const MAX_TOKEN_BYTES: u64 = 4096;
const MAX_IDENTITIES: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CallerRole {
    Viewer,
    Admin,
}

impl CallerRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Admin => "admin",
        }
    }

    pub fn can_write(self) -> bool {
        self == Self::Admin
    }
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct IdentitySettings {
    pub role: CallerRole,
    pub token_file: PathBuf,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Settings {
    pub address: SocketAddr,
    #[serde(default)]
    pub discovery: Option<PathBuf>,
    #[serde(default = "default_store")]
    pub store: PathBuf,
    #[serde(default = "default_checkpoint_dir")]
    pub checkpoint_dir: PathBuf,
    pub identities: BTreeMap<String, IdentitySettings>,
    #[serde(default = "default_ttl")]
    pub confirmation_ttl_ms: u64,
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

impl Settings {
    pub fn validate(&self) -> Result<(), String> {
        if !self.address.ip().is_loopback() {
            return Err("management.address must be loopback".into());
        }
        if self.store.as_os_str().is_empty() || self.store == Path::new(":memory:") {
            return Err("management.store requires a file".into());
        }
        if self.checkpoint_dir.as_os_str().is_empty()
            || self.checkpoint_dir == Path::new(":memory:")
            || self.checkpoint_dir.components().count() > 8
        {
            return Err("management.checkpointDir requires a bounded directory path".into());
        }
        if self
            .discovery
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty() || path.components().count() > 8)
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
        for (name, identity) in &self.identities {
            if !valid_id(name) {
                return Err("management identity name must be a bounded identifier".into());
            }
            if identity.token_file.as_os_str().is_empty()
                || identity.token_file.components().count() > 8
            {
                return Err("management identity tokenFile is invalid".into());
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

    /// Read configured token files. Tokens are kept out of Debug, events and
    /// error messages. Each file must contain one bounded ASCII secret.
    pub fn load_tokens(
        &self,
        base: &Path,
    ) -> Result<BTreeMap<String, (CallerRole, String)>, String> {
        let mut tokens = BTreeMap::new();
        for (name, identity) in &self.identities {
            let path = base.join(&identity.token_file);
            let metadata = fs::symlink_metadata(&path)
                .map_err(|_| format!("cannot open token file for identity {name}"))?;
            if metadata.file_type().is_symlink()
                || !metadata.is_file()
                || metadata.len() > MAX_TOKEN_BYTES
            {
                return Err(format!("invalid token file for identity {name}"));
            }
            let bytes = fs::read(&path)
                .map_err(|_| format!("cannot read token file for identity {name}"))?;
            if bytes.len() as u64 > MAX_TOKEN_BYTES {
                return Err(format!("invalid token file for identity {name}"));
            }
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| format!("token file for identity {name} is not UTF-8"))?;
            let token = text.trim();
            if !(16..=256).contains(&token.len())
                || !token
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic() && byte != b'"' && byte != b'\\')
            {
                return Err(format!("token for identity {name} is invalid"));
            }
            tokens.insert(name.clone(), (identity.role, token.to_owned()));
        }
        Ok(tokens)
    }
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
    fn settings_are_loopback_bounded_and_need_an_admin() {
        assert!(settings().validate().is_ok());
        let mut remote = settings();
        remote.address = "0.0.0.0:9761".parse().unwrap();
        assert!(remote.validate().is_err());
        let mut no_admin = settings();
        for identity in no_admin.identities.values_mut() {
            identity.role = CallerRole::Viewer;
        }
        assert!(no_admin.validate().is_err());
        let mut short = settings();
        short.confirmation_ttl_ms = 1;
        assert!(short.validate().is_err());
    }

    #[test]
    fn checkpoint_directory_defaults_and_is_bounded() {
        let value = settings();
        assert_eq!(value.checkpoint_dir, PathBuf::from("checkpoints"));
        let mut missing = value.clone();
        missing.checkpoint_dir = PathBuf::new();
        assert!(missing.validate().is_err());
        let mut memory = value.clone();
        memory.checkpoint_dir = PathBuf::from(":memory:");
        assert!(memory.validate().is_err());
        let mut deep = value;
        deep.checkpoint_dir = PathBuf::from("a/b/c/d/e/f/g/h/i");
        assert!(deep.validate().is_err());
    }

    #[test]
    fn token_files_are_bounded_and_reject_links_and_weak_values() {
        let tmp = tempfile::tempdir().unwrap();
        let mut value = settings();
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
        value.identities.clear();
        assert!(value.validate().is_err());
    }
}
