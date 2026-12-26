use crate::control::Settings;
use flowra_security::Mode;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::Read;
use std::path::Path;

const MAX_CONFIG_BYTES: u64 = 16 * 1024;
const DEFAULT_MAX_PENDING: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Coordinator,
    Worker,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    role: Role,
    pub node_id: String,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default, deserialize_with = "explicit_value")]
    pub max_pending: Option<usize>,
    #[serde(default, deserialize_with = "explicit_value")]
    pub coordinator_lease_ms: Option<u64>,
    #[serde(default, deserialize_with = "explicit_value")]
    pub control: Option<Settings>,
    #[serde(default, deserialize_with = "explicit_value")]
    pub management: Option<crate::management::Settings>,
    /// Optional shared production storage (P02b). When present, management,
    /// scheduling, plugin, checkpoint and object state are authoritative in
    /// the configured shared PostgreSQL/MySQL and S3-compatible services.
    #[serde(default, deserialize_with = "explicit_value")]
    pub storage: Option<crate::storage::Settings>,
    #[serde(skip)]
    pub base: std::path::PathBuf,
}

// Only an omitted key selects the default. An explicit null is a configuration error.
pub(crate) fn explicit_value<'de, D, T: Deserialize<'de>>(input: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    T::deserialize(input).map(Some)
}

pub(crate) fn valid_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

impl Config {
    /// Do not advertise standby readiness or contend for the lease until
    /// local credentials are usable. Repeat after waiting for a new term.
    pub(crate) fn preflight_candidate(&self) -> Result<(), String> {
        if self.role != Role::Coordinator
            || !self
                .storage
                .as_ref()
                .is_some_and(|s| s.metadata.backend == crate::storage::MetadataBackend::Postgres)
        {
            return Ok(());
        }
        if let Some(control) = &self.control {
            control.preflight(&self.base, &self.node_id, self.mode)?;
        }
        if let Some(api) = &self.management {
            api.load_token_materials(&self.base)?;
            if let Some(tls) = &api.tls {
                crate::transport::root_store(&self.base.join(&tls.ca))?;
                crate::transport::server_config(
                    &self.base.join(&tls.certificate),
                    &self.base.join(&tls.key),
                    None,
                )?;
            }
        }
        Ok(())
    }

    pub fn load(role: Role, path: Option<&Path>) -> Result<Self, String> {
        let mut config = match path {
            Some(path) => Self::read(File::open(path).map_err(|e| format!("open config: {e}"))?)?,
            None => Self {
                role,
                node_id: match role {
                    Role::Coordinator => "coordinator-1",
                    Role::Worker => "worker-1",
                }
                .into(),
                mode: Mode::default(),
                max_pending: None,
                coordinator_lease_ms: None,
                control: None,
                management: None,
                storage: None,
                base: Default::default(),
            },
        };
        if let Some(dir) = path.and_then(Path::parent) {
            config.base = dir.to_owned();
        }
        if config.role != role {
            return Err("config role does not match executable".into());
        }
        if !valid_id(&config.node_id) {
            return Err(
                "invalid node_id: expected 1-64 ASCII letters, digits, '.', '_' or '-'".into(),
            );
        }
        if let Some(management) = &config.management {
            management.validate(config.mode)?;
        }
        if let Some(ms) = config.coordinator_lease_ms
            && (role != Role::Coordinator
                || !(6000..=15000).contains(&ms)
                || !config.storage.as_ref().is_some_and(|s| {
                    s.metadata.backend == crate::storage::MetadataBackend::Postgres
                }))
        {
            return Err(
                "coordinator_lease_ms requires PostgreSQL Coordinator and 6000..=15000".into(),
            );
        }
        match role {
            Role::Coordinator => {
                let limit = config.max_pending.get_or_insert(DEFAULT_MAX_PENDING);
                if !(1..=65_536).contains(limit) {
                    return Err("max_pending must be in 1..=65536".into());
                }
            }
            Role::Worker if config.max_pending.is_some() => {
                return Err("max_pending is coordinator-only".into());
            }
            Role::Worker => {}
        }
        Ok(config)
    }

    fn read(input: impl Read) -> Result<Self, String> {
        let mut bytes = Vec::new();
        input
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| format!("read config: {e}"))?;
        if bytes.len() as u64 > MAX_CONFIG_BYTES {
            return Err("config exceeds 16 KiB".into());
        }
        // Serde's full error can include user-supplied field names and values.
        serde_json::from_slice(&bytes).map_err(|e| {
            format!(
                "invalid config at line {}, column {} (check role, node_id, max_pending and control)",
                e.line(),
                e.column()
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_limits() {
        assert!(valid_id("demo_1.a-b"));
        assert!(valid_id(&"a".repeat(64)));
        for id in ["", "x y", "x\n", "表", &"a".repeat(65)] {
            assert!(!valid_id(id));
        }
    }

    #[test]
    fn config_size_limit_includes_whitespace() {
        let mut bytes = br#"{"role":"worker","node_id":"w"}"#.to_vec();
        bytes.resize(MAX_CONFIG_BYTES as usize, b' ');
        assert!(Config::read(&bytes[..]).is_ok());
        bytes.push(b' ');
        assert!(Config::read(&bytes[..]).is_err());
    }
}
