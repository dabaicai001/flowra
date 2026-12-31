use super::manifest::{Manifest, PluginArtifact, PluginForm, PluginKind, PluginRun, RunPayload};
use super::package::{MAX_ARTIFACT_BYTES, Package, sha256_hex};
use super::process::{Execution, Policy};
use super::runtime::{self, validate_request};
use super::runtime_registry::{RuntimeLimits, RuntimeRegistry};
use crate::storage::SharedBackend;
use flowra_native_runtime::NativeLimits;
use flowra_plugin_sdk::{API_VERSION, MAX_REQUEST_BYTES, PluginError, Request};
use flowra_store::{ExpectedRevision, ObjectKind, RecordMutation, RecordOrder, RecordWrite};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const APPLICATION_ID: i64 = 1_179_406_168;
const MAX_VERSIONS: usize = 512;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PluginRecord {
    pub artifact: PluginArtifact,
    pub manifest: Manifest,
    pub form: PluginForm,
    pub enabled: bool,
    pub installed_at_ms: u64,
    /// Observed local install channel (`directory` or `archive`); the source
    /// path itself is intentionally never persisted.
    pub install_kind: Option<String>,
    /// An uninstalled version is removed from the schedulable directory but
    /// stays resolvable for history and fixed digests. Its artifact object is
    /// never deleted.
    #[serde(default)]
    pub uninstalled: bool,
    #[serde(default)]
    pub uninstalled_at_ms: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StoredPlugin {
    manifest: Manifest,
    form: PluginForm,
    digest: String,
    installed_at_ms: u64,
    #[serde(default)]
    install_kind: Option<String>,
    #[serde(default)]
    uninstalled: bool,
    #[serde(default)]
    uninstalled_at_ms: Option<u64>,
}

impl PluginRecord {
    pub fn kind(&self) -> PluginKind {
        self.manifest.kind
    }

    pub fn placement(&self) -> &'static str {
        match self.manifest.kind.placement() {
            super::manifest::Placement::Connections => "connections",
            super::manifest::Placement::Operators => "operators",
            super::manifest::Placement::Outputs => "outputs",
        }
    }
}

pub(crate) struct PluginStore {
    db: Option<Connection>,
    pub(super) root: PathBuf,
    pub(super) shared: Option<Arc<SharedBackend>>,
    production: bool,
    native_policy: Option<PathBuf>,
    selection: Option<BTreeSet<(String, String)>>,
    transfer: Option<(PathBuf, flowra_security::Mode)>,
    runtime: Arc<RuntimeRegistry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArtifactFormat {
    Wasm,
    LegacyPython,
    Native,
}

impl ArtifactFormat {
    fn of(manifest: &Manifest) -> Self {
        if manifest.native_plugin() {
            Self::Native
        } else if manifest.process_plugin() {
            Self::LegacyPython
        } else {
            Self::Wasm
        }
    }

    fn extension(self) -> &'static str {
        match self {
            Self::Wasm => "wasm",
            Self::LegacyPython => "py",
            Self::Native => "bin",
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

impl PluginStore {
    pub fn open(root: &Path) -> Result<Self, &'static str> {
        fs::create_dir_all(root).map_err(|_| "cannot create plugin store")?;
        let metadata = fs::symlink_metadata(root).map_err(|_| "cannot open plugin store")?;
        if !metadata.is_dir() {
            return Err("plugin store must be a directory");
        }
        fs::create_dir_all(root.join("artifacts")).map_err(|_| "cannot create artifact store")?;
        let db = Connection::open_with_flags(
            root.join("catalog.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )
        .map_err(|_| "cannot open plugin catalog")?;
        db.busy_timeout(Duration::from_secs(5))
            .map_err(|_| "plugin catalog timeout setup failed")?;
        // WAL lets the Coordinator write while Workers read the same local
        // development store. Every transaction is short and uses the busy
        // timeout above.
        let _: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(|_| "plugin catalog WAL setup failed")?;
        db.execute_batch("PRAGMA synchronous=FULL;")
            .map_err(|_| "plugin catalog setup failed")?;
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(|_| "invalid plugin catalog")?;
        let app: i64 = db
            .query_row("PRAGMA application_id", [], |row| row.get(0))
            .map_err(|_| "invalid plugin catalog")?;
        match (version, app) {
            (0, 0) => {
                let count: i64 = db
                    .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
                    .map_err(|_| "invalid plugin catalog")?;
                if count != 0 {
                    return Err("unexpected plugin catalog schema");
                }
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE plugins (
                        id TEXT NOT NULL,
                        version TEXT NOT NULL,
                        digest TEXT NOT NULL,
                        record TEXT NOT NULL,
                        enabled INTEGER NOT NULL,
                        installed_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (id, version)
                    );
                    CREATE INDEX plugins_digest ON plugins(digest);
                    CREATE TABLE meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                    INSERT INTO meta(key, value) VALUES ('revision', 0);
                    PRAGMA application_id=1179406168;
                    PRAGMA user_version=1;
                    COMMIT;",
                )
                .map_err(|_| "cannot initialize plugin catalog")?;
            }
            (1, APPLICATION_ID) => {}
            _ => return Err("unsupported plugin catalog version"),
        }
        Ok(Self {
            db: Some(db),
            root: root.to_owned(),
            shared: None,
            production: false,
            native_policy: None,
            selection: None,
            transfer: None,
            runtime: Arc::new(RuntimeRegistry::new(RuntimeLimits::default())),
        })
    }

    pub fn open_shared(
        shared: Arc<SharedBackend>,
        cache_root: &Path,
    ) -> Result<Self, &'static str> {
        fs::create_dir_all(cache_root).map_err(|_| "cannot create plugin cache")?;
        let metadata = fs::symlink_metadata(cache_root).map_err(|_| "cannot open plugin cache")?;
        if !metadata.is_dir() {
            return Err("plugin cache must be a directory");
        }
        Ok(Self {
            db: None,
            root: cache_root.to_owned(),
            shared: Some(shared),
            production: false,
            native_policy: None,
            selection: None,
            transfer: None,
            runtime: Arc::new(RuntimeRegistry::new(RuntimeLimits::default())),
        })
    }

    fn local_db(&self) -> Result<&Connection, PluginError> {
        self.db
            .as_ref()
            .ok_or_else(|| PluginError::new("catalog_backend_mismatch"))
    }

    /// Shared local runtime registry for this Worker's store. The catalog is
    /// not a runtime inventory; only entries with an active task reference or
    /// a release grace appear here.
    pub(crate) fn runtime_registry(&self) -> Arc<RuntimeRegistry> {
        self.runtime.clone()
    }

    /// Replace the runtime cache limits before the Worker starts serving
    /// tasks. Called only during single-threaded Worker setup.
    pub(crate) fn set_runtime_limits(&mut self, limits: RuntimeLimits) {
        self.runtime = Arc::new(RuntimeRegistry::new(limits));
    }

    fn shared_backend(&self) -> Result<&Arc<SharedBackend>, PluginError> {
        self.shared
            .as_ref()
            .ok_or_else(|| PluginError::new("catalog_backend_mismatch"))
    }

    fn shared_key(id: &str, version: &str) -> String {
        format!("{id}|{version}")
    }

    fn shared_record_to_plugin(value: Value) -> Result<PluginRecord, PluginError> {
        let manifest: Manifest = serde_json::from_value(value["manifest"].clone())
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        let form: PluginForm = serde_json::from_value(value["form"].clone())
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        let digest = value["digest"]
            .as_str()
            .ok_or_else(|| PluginError::new("catalog_corrupt"))?
            .to_owned();
        let id = value["id"]
            .as_str()
            .ok_or_else(|| PluginError::new("catalog_corrupt"))?
            .to_owned();
        let version = value["version"]
            .as_str()
            .ok_or_else(|| PluginError::new("catalog_corrupt"))?
            .to_owned();
        if manifest.id != id || manifest.version != version {
            return Err(PluginError::new("catalog_corrupt"));
        }
        Ok(PluginRecord {
            artifact: PluginArtifact {
                id,
                version,
                digest,
            },
            manifest,
            form,
            enabled: value["enabled"].as_bool().unwrap_or(false),
            installed_at_ms: value["installedAtMs"].as_u64().unwrap_or(0),
            install_kind: value["installKind"].as_str().map(str::to_owned),
            uninstalled: value["uninstalled"].as_bool().unwrap_or(false),
            uninstalled_at_ms: value["uninstalledAtMs"].as_u64(),
        })
    }

    fn shared_plugin_value(record: &PluginRecord) -> Result<Value, PluginError> {
        Ok(serde_json::json!({
            "id": record.artifact.id,
            "version": record.artifact.version,
            "digest": record.artifact.digest,
            "manifest": record.manifest,
            "form": record.form,
            "enabled": record.enabled,
            "installedAtMs": record.installed_at_ms,
            "installKind": record.install_kind,
            "uninstalled": record.uninstalled,
            "uninstalledAtMs": record.uninstalled_at_ms,
        }))
    }

    fn shared_list_all(&self) -> Result<Vec<flowra_store::Record>, PluginError> {
        let shared = self.shared_backend()?;
        const PAGE: u32 = 1000;
        let mut result = Vec::new();
        let mut offset = 0u64;
        loop {
            let page = shared
                .list_records(
                    "plugin.catalog",
                    "",
                    RecordOrder::OrdinalAscending,
                    PAGE,
                    offset,
                )
                .map_err(|_| PluginError::new("catalog_corrupt"))?;
            let count = page.len();
            result.extend(page);
            if count < PAGE as usize {
                return Ok(result);
            }
            offset = offset
                .checked_add(count as u64)
                .ok_or_else(|| PluginError::new("catalog_corrupt"))?;
        }
    }

    pub fn set_native_policy(&mut self, path: PathBuf) {
        self.native_policy = Some(path);
    }

    pub fn set_transfer(&mut self, path: PathBuf, mode: flowra_security::Mode) {
        self.transfer = Some((path, mode));
    }

    fn native_grant(&self, record: &PluginRecord) -> Result<super::native::Grant, PluginError> {
        super::native::authorize(self.native_policy.as_deref(), record, self.production)
    }

    /// Production Workers never advertise or execute the F10-F13 legacy
    /// Python process plugins. Rust WASM and resident Rust native plugins
    /// remain available. Development builds keep the legacy compatibility
    /// path until P04/P05 replace the connectors.
    pub fn set_production(&mut self, production: bool) {
        self.production = production;
    }

    #[cfg(test)]
    pub fn is_production(&self) -> bool {
        self.production
    }

    fn artifact_dir(&self) -> PathBuf {
        self.root.join("artifacts")
    }

    fn artifact_path(&self, digest: &str, format: ArtifactFormat) -> Result<PathBuf, PluginError> {
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(PluginError::new("invalid_digest"));
        }
        Ok(self
            .artifact_dir()
            .join(format!("{digest}.{}", format.extension())))
    }

    fn revision(&self) -> Result<u64, PluginError> {
        if let Some(shared) = &self.shared {
            // The first shared install creates the catalog entry and revision
            // atomically. Before that transaction an empty catalog is valid.
            let read = || {
                shared
                    .get_record("plugin.meta", "revision")
                    .map_err(|_| PluginError::new("catalog_corrupt"))
            };
            let meta = match read()? {
                Some(meta) => meta,
                None if self.shared_list_all()?.is_empty() => return Ok(0),
                // An install may have committed between the two reads.
                None => read()?.ok_or_else(|| PluginError::new("catalog_corrupt"))?,
            };
            return meta
                .value
                .as_u64()
                .filter(|&revision| revision > 0)
                .ok_or_else(|| PluginError::new("catalog_corrupt"));
        }
        let db = self.local_db()?;
        let value: i64 = db
            .query_row("SELECT value FROM meta WHERE key='revision'", [], |row| {
                row.get(0)
            })
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        Ok(value.max(0) as u64)
    }

    /// Current catalog revision. It increases on every observable mutation.
    pub fn current_revision(&self) -> Result<u64, PluginError> {
        self.revision()
    }

    fn decode(
        id: String,
        version: String,
        digest: String,
        record: String,
        enabled: bool,
        installed_at_ms: u64,
    ) -> Result<PluginRecord, PluginError> {
        let stored: StoredPlugin =
            serde_json::from_str(&record).map_err(|_| PluginError::new("catalog_corrupt"))?;
        if stored.manifest.id != id
            || stored.manifest.version != version
            || stored.digest != digest
            || stored.installed_at_ms != installed_at_ms
        {
            return Err(PluginError::new("catalog_corrupt"));
        }
        Ok(PluginRecord {
            artifact: PluginArtifact {
                id,
                version,
                digest,
            },
            manifest: stored.manifest,
            form: stored.form,
            enabled,
            installed_at_ms,
            install_kind: stored.install_kind,
            uninstalled: stored.uninstalled,
            uninstalled_at_ms: stored.uninstalled_at_ms,
        })
    }

    pub fn get(&self, id: &str, version: &str) -> Result<Option<PluginRecord>, PluginError> {
        if let Some(shared) = &self.shared {
            return shared
                .get_record("plugin.catalog", &Self::shared_key(id, version))
                .map_err(|_| PluginError::new("catalog_corrupt"))?
                .map(|record| Self::shared_record_to_plugin(record.value))
                .transpose();
        }
        let db = self.local_db()?;
        let row = db
            .query_row(
                "SELECT digest, record, enabled, installed_at_ms FROM plugins
                 WHERE id=?1 AND version=?2",
                params![id, version],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .optional()
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        row.map(|(digest, record, enabled, installed_at_ms)| {
            Self::decode(
                id.to_owned(),
                version.to_owned(),
                digest,
                record,
                enabled != 0,
                installed_at_ms.max(0) as u64,
            )
        })
        .transpose()
    }

    pub fn list(&self) -> Result<Vec<PluginRecord>, PluginError> {
        if self.shared.is_some() {
            let mut records: Vec<PluginRecord> = self
                .shared_list_all()?
                .into_iter()
                .map(|record| Self::shared_record_to_plugin(record.value))
                .collect::<Result<_, _>>()?;
            records.sort_by(|left, right| {
                left.artifact
                    .id
                    .cmp(&right.artifact.id)
                    .then_with(|| left.artifact.version.cmp(&right.artifact.version))
            });
            return Ok(records);
        }
        let db = self.local_db()?;
        let mut statement = db
            .prepare(
                "SELECT id, version, digest, record, enabled, installed_at_ms
                 FROM plugins ORDER BY id, version",
            )
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            })
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        let mut records = Vec::new();
        for row in rows {
            let (id, version, digest, record, enabled, installed_at_ms) =
                row.map_err(|_| PluginError::new("catalog_corrupt"))?;
            records.push(Self::decode(
                id,
                version,
                digest,
                record,
                enabled != 0,
                installed_at_ms.max(0) as u64,
            )?);
        }
        Ok(records)
    }

    fn read_verified_artifact(
        &self,
        digest: &str,
        format: ArtifactFormat,
    ) -> Result<Option<Vec<u8>>, PluginError> {
        if let Some(shared) = &self.shared {
            if digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            {
                return Err(PluginError::new("invalid_digest"));
            }
            let limit = if format == ArtifactFormat::Native {
                super::package::MAX_NATIVE_ARTIFACT_BYTES
            } else {
                MAX_ARTIFACT_BYTES
            };
            return match shared.get_object(ObjectKind::PluginPackage, digest) {
                Ok(Some(bytes)) if bytes.len() as u64 <= limit => Ok(Some(bytes)),
                Ok(Some(_)) => Err(PluginError::new("artifact_store_corrupt")),
                Ok(None) => Ok(None),
                Err(_) => Err(PluginError::new("artifact_store_corrupt")),
            };
        }
        let path = self.artifact_path(digest, format)?;
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(PluginError::new("artifact_store_corrupt")),
        };
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(PluginError::new("artifact_store_corrupt"));
        }
        let limit = if format == ArtifactFormat::Native {
            super::package::MAX_NATIVE_ARTIFACT_BYTES
        } else {
            MAX_ARTIFACT_BYTES
        };
        if metadata.len() > limit {
            return Err(PluginError::new("artifact_store_corrupt"));
        }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        File::open(&path)
            .and_then(|file| file.take(limit + 1).read_to_end(&mut bytes))
            .map_err(|_| PluginError::new("artifact_store_corrupt"))?;
        if bytes.len() as u64 > limit {
            return Err(PluginError::new("artifact_store_corrupt"));
        }
        if sha256_hex(&bytes) != digest {
            return Err(PluginError::new("artifact_digest_mismatch"));
        }
        Ok(Some(bytes))
    }

    fn write_artifact(
        &self,
        digest: &str,
        bytes: &[u8],
        format: ArtifactFormat,
    ) -> Result<(), PluginError> {
        if let Some(shared) = &self.shared {
            shared
                .put_object(ObjectKind::PluginPackage, bytes)
                .map_err(|_| PluginError::new("artifact_store_corrupt"))?;
            let stored = shared
                .get_object(ObjectKind::PluginPackage, digest)
                .map_err(|_| PluginError::new("artifact_store_corrupt"))?
                .ok_or_else(|| PluginError::new("artifact_store_corrupt"))?;
            return if stored == bytes {
                Ok(())
            } else {
                Err(PluginError::new("artifact_store_corrupt"))
            };
        }
        if let Some(existing) = self.read_verified_artifact(digest, format)? {
            if existing != bytes {
                return Err(PluginError::new("artifact_store_corrupt"));
            }
            return Ok(());
        }
        let directory = self.artifact_dir();
        fs::create_dir_all(&directory).map_err(|_| PluginError::new("artifact_store_corrupt"))?;
        let temporary = directory.join(format!(
            ".tmp-{}-{:016x}",
            std::process::id(),
            getrandom::u64().unwrap_or_default()
        ));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(|_| PluginError::new("artifact_store_corrupt"))?;
        if file.write_all(bytes).and_then(|_| file.flush()).is_err() {
            let _ = fs::remove_file(&temporary);
            return Err(PluginError::new("artifact_store_corrupt"));
        }
        #[cfg(unix)]
        if format == ArtifactFormat::Native {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(fs::Permissions::from_mode(0o700));
        }
        drop(file);
        let destination = self.artifact_path(digest, format)?;
        if fs::rename(&temporary, &destination).is_err() {
            let _ = fs::remove_file(&temporary);
            // Another process may have completed the same immutable artifact.
            if self.read_verified_artifact(digest, format)?.as_deref() != Some(bytes) {
                return Err(PluginError::new("artifact_store_corrupt"));
            }
        }
        Ok(())
    }

    fn install_shared(&mut self, package: Package) -> Result<(PluginRecord, bool), PluginError> {
        let Package {
            manifest,
            form,
            bytes,
            digest,
            install_kind,
        } = package;
        let shared = self.shared_backend()?.clone();
        if self.production && manifest.process_plugin() {
            return Err(PluginError::new("legacy_python_disabled"));
        }
        if let Some(existing) = self.get(&manifest.id, &manifest.version)? {
            if existing.artifact.digest == digest
                && existing.manifest == manifest
                && existing.form == form
            {
                if existing.uninstalled {
                    // Re-importing the exact same immutable package restores
                    // an uninstalled version instead of creating a second copy.
                    let mut restored = existing.clone();
                    restored.enabled = true;
                    restored.uninstalled = false;
                    restored.uninstalled_at_ms = None;
                    let value = Self::shared_plugin_value(&restored)?;
                    return self
                        .replace_shared_plugin(&restored, value)
                        .map(|record| (record, false));
                }
                return Ok((existing, false));
            }
            return Err(PluginError::new("version_conflict"));
        }
        let format = ArtifactFormat::of(&manifest);
        let max = if format == ArtifactFormat::Native {
            super::package::MAX_NATIVE_ARTIFACT_BYTES
        } else {
            MAX_ARTIFACT_BYTES
        };
        if bytes.len() as u64 > max {
            return Err(PluginError::new("artifact_too_large"));
        }
        self.write_artifact(&digest, &bytes, format)?;
        let installed_at_ms = now_ms();
        let record = PluginRecord {
            artifact: manifest.artifact(&digest),
            manifest,
            form,
            enabled: true,
            installed_at_ms,
            install_kind: install_kind.map(str::to_owned),
            uninstalled: false,
            uninstalled_at_ms: None,
        };
        let value = Self::shared_plugin_value(&record)?;
        for _ in 0..32 {
            if self
                .get(&record.artifact.id, &record.artifact.version)?
                .is_some()
            {
                // A concurrent installer won the unique (id, version) slot.
                let existing = self
                    .get(&record.artifact.id, &record.artifact.version)?
                    .ok_or_else(|| PluginError::new("catalog_busy"))?;
                if existing.artifact.digest == record.artifact.digest
                    && existing.manifest == record.manifest
                    && existing.form == record.form
                {
                    return Ok((existing, false));
                }
                return Err(PluginError::new("version_conflict"));
            }
            if self.shared_list_all()?.len() >= MAX_VERSIONS {
                return Err(PluginError::new("catalog_full"));
            }
            let meta = shared
                .get_record("plugin.meta", "revision")
                .map_err(|_| PluginError::new("catalog_busy"))?;
            let next_revision = meta
                .as_ref()
                .and_then(|record| record.value.as_u64())
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let writes = [
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.catalog".into(),
                    key: Self::shared_key(&record.artifact.id, &record.artifact.version),
                    expected: ExpectedRevision::Missing,
                    sort_key: installed_at_ms as i64,
                    value: value.clone(),
                }),
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.meta".into(),
                    key: "revision".into(),
                    expected: meta
                        .as_ref()
                        .map(|record| ExpectedRevision::Revision(record.revision))
                        .unwrap_or(ExpectedRevision::Missing),
                    sort_key: 0,
                    value: Value::from(next_revision),
                }),
            ];
            match shared.mutate_records(&writes) {
                Ok(_) => return Ok((record, true)),
                Err(flowra_store::StoreError::Conflict(_))
                | Err(flowra_store::StoreError::Fenced(_)) => continue,
                Err(_) => return Err(PluginError::new("catalog_busy")),
            }
        }
        Err(PluginError::new("catalog_busy"))
    }

    /// Compare-and-swap one existing shared plugin record plus the catalog
    /// revision. Used for the uninstalled flag and for restoring exact
    /// re-imports; the immutable manifest/form/digest never change.
    fn replace_shared_plugin(
        &self,
        record: &PluginRecord,
        value: Value,
    ) -> Result<PluginRecord, PluginError> {
        let shared = self.shared_backend()?.clone();
        for _ in 0..32 {
            let stored = shared
                .get_record(
                    "plugin.catalog",
                    &Self::shared_key(&record.artifact.id, &record.artifact.version),
                )
                .map_err(|_| PluginError::new("catalog_busy"))?
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let meta = shared
                .get_record("plugin.meta", "revision")
                .map_err(|_| PluginError::new("catalog_busy"))?;
            let next_revision = meta
                .as_ref()
                .and_then(|record| record.value.as_u64())
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let writes = [
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.catalog".into(),
                    key: Self::shared_key(&record.artifact.id, &record.artifact.version),
                    expected: ExpectedRevision::Revision(stored.revision),
                    sort_key: stored.sort_key,
                    value: value.clone(),
                }),
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.meta".into(),
                    key: "revision".into(),
                    expected: meta
                        .as_ref()
                        .map(|record| ExpectedRevision::Revision(record.revision))
                        .unwrap_or(ExpectedRevision::Missing),
                    sort_key: 0,
                    value: Value::from(next_revision),
                }),
            ];
            match shared.mutate_records(&writes) {
                Ok(_) => return Ok(record.clone()),
                Err(flowra_store::StoreError::Conflict(_))
                | Err(flowra_store::StoreError::Fenced(_)) => continue,
                Err(_) => return Err(PluginError::new("catalog_busy")),
            }
        }
        Err(PluginError::new("catalog_busy"))
    }

    fn set_enabled_shared(
        &mut self,
        id: &str,
        version: &str,
        enabled: bool,
    ) -> Result<PluginRecord, PluginError> {
        let shared = self.shared_backend()?.clone();
        for _ in 0..32 {
            let Some(current) = self.get(id, version)? else {
                return Err(PluginError::new("plugin_not_found"));
            };
            if current.uninstalled && enabled {
                return Err(PluginError::new("plugin_uninstalled"));
            }
            if enabled && !current.enabled {
                let records = self.list()?;
                super::import::require_dependencies(&records, &current.manifest, id, version)?;
            }
            if current.enabled == enabled {
                return Ok(current);
            }
            let stored = shared
                .get_record("plugin.catalog", &Self::shared_key(id, version))
                .map_err(|_| PluginError::new("catalog_busy"))?
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let meta = shared
                .get_record("plugin.meta", "revision")
                .map_err(|_| PluginError::new("catalog_busy"))?;
            let next_revision = meta
                .as_ref()
                .and_then(|record| record.value.as_u64())
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let mut updated = current.clone();
            updated.enabled = enabled;
            let value = Self::shared_plugin_value(&updated)?;
            let writes = [
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.catalog".into(),
                    key: Self::shared_key(id, version),
                    expected: ExpectedRevision::Revision(stored.revision),
                    sort_key: stored.sort_key,
                    value,
                }),
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.meta".into(),
                    key: "revision".into(),
                    expected: meta
                        .as_ref()
                        .map(|record| ExpectedRevision::Revision(record.revision))
                        .unwrap_or(ExpectedRevision::Missing),
                    sort_key: 0,
                    value: Value::from(next_revision),
                }),
            ];
            match shared.mutate_records(&writes) {
                Ok(_) => return Ok(updated),
                Err(flowra_store::StoreError::Conflict(_))
                | Err(flowra_store::StoreError::Fenced(_)) => continue,
                Err(_) => return Err(PluginError::new("catalog_busy")),
            }
        }
        Err(PluginError::new("catalog_busy"))
    }

    /// Install an immutable `(id, version)` record. Reinstalling identical
    /// bytes is idempotent; changing the artifact or form for an existing
    /// version is rejected. Old versions stay installed and enabled.
    pub fn install(&mut self, package: Package) -> Result<(PluginRecord, bool), PluginError> {
        if self.shared.is_some() {
            return self.install_shared(package);
        }
        let Package {
            manifest,
            form,
            bytes,
            digest,
            install_kind,
        } = package;
        if self.production && manifest.process_plugin() {
            return Err(PluginError::new("legacy_python_disabled"));
        }
        if let Some(existing) = self.get(&manifest.id, &manifest.version)? {
            if existing.artifact.digest == digest
                && existing.manifest == manifest
                && existing.form == form
            {
                if existing.uninstalled {
                    let mut restored = existing.clone();
                    restored.enabled = true;
                    restored.uninstalled = false;
                    restored.uninstalled_at_ms = None;
                    let db = self.local_db()?;
                    let stored = serde_json::to_string(&StoredPlugin {
                        manifest: restored.manifest.clone(),
                        form: restored.form.clone(),
                        digest: restored.artifact.digest.clone(),
                        installed_at_ms: restored.installed_at_ms,
                        install_kind: restored.install_kind.clone(),
                        uninstalled: false,
                        uninstalled_at_ms: None,
                    })
                    .map_err(|_| PluginError::new("catalog_corrupt"))?;
                    let tx = db
                        .unchecked_transaction()
                        .map_err(|_| PluginError::new("catalog_busy"))?;
                    tx.execute(
                        "UPDATE plugins SET record=?1, enabled=1 WHERE id=?2 AND version=?3",
                        params![stored, restored.artifact.id, restored.artifact.version],
                    )
                    .map_err(|_| PluginError::new("catalog_busy"))?;
                    tx.execute("UPDATE meta SET value=value+1 WHERE key='revision'", [])
                        .map_err(|_| PluginError::new("catalog_busy"))?;
                    tx.commit().map_err(|_| PluginError::new("catalog_busy"))?;
                    return Ok((restored, false));
                }
                return Ok((existing, false));
            }
            return Err(PluginError::new("version_conflict"));
        }
        let db = self.local_db()?;
        let count: i64 = db
            .query_row("SELECT count(*) FROM plugins", [], |row| row.get(0))
            .map_err(|_| PluginError::new("catalog_corrupt"))?;
        if count >= MAX_VERSIONS as i64 {
            return Err(PluginError::new("catalog_full"));
        }
        self.write_artifact(&digest, &bytes, ArtifactFormat::of(&manifest))?;
        let installed_at_ms = now_ms();
        let stored = StoredPlugin {
            manifest: manifest.clone(),
            form: form.clone(),
            digest: digest.clone(),
            installed_at_ms,
            install_kind: install_kind.map(str::to_owned),
            uninstalled: false,
            uninstalled_at_ms: None,
        };
        let record =
            serde_json::to_string(&stored).map_err(|_| PluginError::new("catalog_corrupt"))?;
        let tx = db
            .unchecked_transaction()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute(
            "INSERT INTO plugins(id, version, digest, record, enabled, installed_at_ms)
             VALUES (?1, ?2, ?3, ?4, 1, ?5)",
            params![
                manifest.id,
                manifest.version,
                digest,
                record,
                installed_at_ms as i64
            ],
        )
        .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute("UPDATE meta SET value=value+1 WHERE key='revision'", [])
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.commit().map_err(|_| PluginError::new("catalog_busy"))?;
        let installed = PluginRecord {
            artifact: manifest.artifact(&digest),
            manifest,
            form,
            enabled: true,
            installed_at_ms,
            install_kind: install_kind.map(str::to_owned),
            uninstalled: false,
            uninstalled_at_ms: None,
        };
        Ok((installed, true))
    }

    pub fn set_enabled(
        &mut self,
        id: &str,
        version: &str,
        enabled: bool,
    ) -> Result<PluginRecord, PluginError> {
        if self.shared.is_some() {
            return self.set_enabled_shared(id, version, enabled);
        }
        let mut record = self
            .get(id, version)?
            .ok_or_else(|| PluginError::new("plugin_not_found"))?;
        if record.uninstalled && enabled {
            return Err(PluginError::new("plugin_uninstalled"));
        }
        if enabled && !record.enabled {
            let records = self.list()?;
            super::import::require_dependencies(&records, &record.manifest, id, version)?;
        }
        if record.enabled == enabled {
            return Ok(record);
        }
        let db = self.local_db()?;
        let tx = db
            .unchecked_transaction()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute(
            "UPDATE plugins SET enabled=?1 WHERE id=?2 AND version=?3",
            params![i64::from(enabled), id, version],
        )
        .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute("UPDATE meta SET value=value+1 WHERE key='revision'", [])
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.commit().map_err(|_| PluginError::new("catalog_busy"))?;
        record.enabled = enabled;
        Ok(record)
    }

    /// Remove one version from the schedulable directory without deleting its
    /// record, fixed digest or artifact object. Repeating the call is
    /// idempotent. Callers must have verified there are no references.
    pub fn uninstall(
        &mut self,
        id: &str,
        version: &str,
    ) -> Result<(PluginRecord, u64), PluginError> {
        if self.shared.is_some() {
            return self.uninstall_shared(id, version);
        }
        let revision = self.current_revision()?;
        let mut record = self
            .get(id, version)?
            .ok_or_else(|| PluginError::new("plugin_not_found"))?;
        if record.uninstalled {
            return Ok((record, revision));
        }
        let uninstalled_at_ms = now_ms();
        record.enabled = false;
        record.uninstalled = true;
        record.uninstalled_at_ms = Some(uninstalled_at_ms);
        let stored = serde_json::to_string(&StoredPlugin {
            manifest: record.manifest.clone(),
            form: record.form.clone(),
            digest: record.artifact.digest.clone(),
            installed_at_ms: record.installed_at_ms,
            install_kind: record.install_kind.clone(),
            uninstalled: true,
            uninstalled_at_ms: Some(uninstalled_at_ms),
        })
        .map_err(|_| PluginError::new("catalog_corrupt"))?;
        let db = self.local_db()?;
        let tx = db
            .unchecked_transaction()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute(
            "UPDATE plugins SET record=?1, enabled=0 WHERE id=?2 AND version=?3",
            params![stored, id, version],
        )
        .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute("UPDATE meta SET value=value+1 WHERE key='revision'", [])
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.commit().map_err(|_| PluginError::new("catalog_busy"))?;
        Ok((record, revision.saturating_add(1)))
    }

    fn uninstall_shared(
        &mut self,
        id: &str,
        version: &str,
    ) -> Result<(PluginRecord, u64), PluginError> {
        let shared = self.shared_backend()?.clone();
        for _ in 0..32 {
            let Some(current) = self.get(id, version)? else {
                return Err(PluginError::new("plugin_not_found"));
            };
            if current.uninstalled {
                return Ok((current, self.current_revision()?));
            }
            let mut updated = current.clone();
            updated.enabled = false;
            updated.uninstalled = true;
            updated.uninstalled_at_ms = Some(now_ms());
            let value = Self::shared_plugin_value(&updated)?;
            let stored = shared
                .get_record("plugin.catalog", &Self::shared_key(id, version))
                .map_err(|_| PluginError::new("catalog_busy"))?
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let meta = shared
                .get_record("plugin.meta", "revision")
                .map_err(|_| PluginError::new("catalog_busy"))?;
            let next_revision = meta
                .as_ref()
                .and_then(|record| record.value.as_u64())
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            let writes = [
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.catalog".into(),
                    key: Self::shared_key(id, version),
                    expected: ExpectedRevision::Revision(stored.revision),
                    sort_key: stored.sort_key,
                    value,
                }),
                RecordMutation::Write(RecordWrite {
                    scope: "plugin.meta".into(),
                    key: "revision".into(),
                    expected: meta
                        .as_ref()
                        .map(|record| ExpectedRevision::Revision(record.revision))
                        .unwrap_or(ExpectedRevision::Missing),
                    sort_key: 0,
                    value: Value::from(next_revision),
                }),
            ];
            match shared.mutate_records(&writes) {
                Ok(_) => return Ok((updated, next_revision)),
                Err(flowra_store::StoreError::Conflict(_))
                | Err(flowra_store::StoreError::Fenced(_)) => continue,
                Err(_) => return Err(PluginError::new("catalog_busy")),
            }
        }
        Err(PluginError::new("catalog_busy"))
    }

    /// Switch the schedulable version of one plugin after verifying the
    /// direction. `upgrade` requires `to_version > from_version`; rollback
    /// requires `to_version < from_version`. The target is enabled and every
    /// other enabled version of the same id (including `from_version`) is
    /// disabled in one catalog revision. All old records/artifacts stay.
    pub fn switch_version(
        &mut self,
        id: &str,
        from_version: &str,
        to_version: &str,
        upgrade: bool,
    ) -> Result<(Vec<PluginRecord>, u64), PluginError> {
        if from_version == to_version {
            return Err(PluginError::new("invalid_version_direction"));
        }
        let parse = |value: &str| {
            semver::Version::parse(value).map_err(|_| PluginError::new("invalid_version"))
        };
        let from = parse(from_version)?;
        let to = parse(to_version)?;
        let ordered = if upgrade { to > from } else { to < from };
        if !ordered
            || !super::manifest::valid_version(from_version)
            || !super::manifest::valid_version(to_version)
        {
            return Err(PluginError::new("invalid_version_direction"));
        }
        if self.shared.is_some() {
            return self.switch_version_shared(id, from_version, to_version);
        }
        let records = self.list()?;
        Self::check_switch(&records, id, from_version, to_version)?;
        let db = self.local_db()?;
        let tx = db
            .unchecked_transaction()
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute(
            "UPDATE plugins SET enabled = CASE WHEN version=?2 THEN 1 ELSE 0 END
             WHERE id=?1 AND (version=?2 OR enabled=1)",
            params![id, to_version],
        )
        .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.execute("UPDATE meta SET value=value+1 WHERE key='revision'", [])
            .map_err(|_| PluginError::new("catalog_busy"))?;
        tx.commit().map_err(|_| PluginError::new("catalog_busy"))?;
        let revision = self.current_revision()?;
        Ok((self.versions_of(id)?, revision))
    }

    fn check_switch(
        records: &[PluginRecord],
        id: &str,
        from_version: &str,
        to_version: &str,
    ) -> Result<(), PluginError> {
        let find = |version: &str| {
            records
                .iter()
                .find(|record| record.artifact.id == id && record.artifact.version == version)
        };
        let from = find(from_version).ok_or_else(|| PluginError::new("plugin_not_found"))?;
        let to = find(to_version).ok_or_else(|| PluginError::new("plugin_not_found"))?;
        if from.uninstalled || to.uninstalled {
            return Err(PluginError::new("plugin_uninstalled"));
        }
        if !from.enabled {
            return Err(PluginError::new("version_not_active"));
        }
        super::import::require_dependencies(records, &to.manifest, id, to_version)?;
        Ok(())
    }

    fn switch_version_shared(
        &mut self,
        id: &str,
        from_version: &str,
        to_version: &str,
    ) -> Result<(Vec<PluginRecord>, u64), PluginError> {
        let shared = self.shared_backend()?.clone();
        for _ in 0..32 {
            let records = self.list()?;
            Self::check_switch(&records, id, from_version, to_version)?;
            let mut writes = Vec::new();
            for record in records.iter().filter(|record| record.artifact.id == id) {
                let enable = record.artifact.version == to_version;
                let disable = !enable && record.enabled;
                if !enable && !disable {
                    continue;
                }
                let raw = shared
                    .get_record(
                        "plugin.catalog",
                        &Self::shared_key(id, &record.artifact.version),
                    )
                    .map_err(|_| PluginError::new("catalog_busy"))?
                    .ok_or_else(|| PluginError::new("catalog_busy"))?;
                let mut updated = record.clone();
                updated.enabled = enable;
                if updated.enabled == record.enabled && !disable {
                    continue;
                }
                let value = Self::shared_plugin_value(&updated)?;
                writes.push(RecordMutation::Write(RecordWrite {
                    scope: "plugin.catalog".into(),
                    key: Self::shared_key(id, &record.artifact.version),
                    expected: ExpectedRevision::Revision(raw.revision),
                    sort_key: raw.sort_key,
                    value,
                }));
            }
            if writes.is_empty() {
                let revision = self.current_revision()?;
                let versions = records
                    .into_iter()
                    .filter(|record| record.artifact.id == id)
                    .collect();
                return Ok((versions, revision));
            }
            let meta = shared
                .get_record("plugin.meta", "revision")
                .map_err(|_| PluginError::new("catalog_busy"))?;
            let next_revision = meta
                .as_ref()
                .and_then(|record| record.value.as_u64())
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| PluginError::new("catalog_busy"))?;
            writes.push(RecordMutation::Write(RecordWrite {
                scope: "plugin.meta".into(),
                key: "revision".into(),
                expected: meta
                    .as_ref()
                    .map(|record| ExpectedRevision::Revision(record.revision))
                    .unwrap_or(ExpectedRevision::Missing),
                sort_key: 0,
                value: Value::from(next_revision),
            }));
            match shared.mutate_records(&writes) {
                Ok(_) => {
                    let versions = self
                        .list()?
                        .into_iter()
                        .filter(|record| record.artifact.id == id)
                        .collect();
                    return Ok((versions, next_revision));
                }
                Err(flowra_store::StoreError::Conflict(_))
                | Err(flowra_store::StoreError::Fenced(_)) => continue,
                Err(_) => return Err(PluginError::new("catalog_busy")),
            }
        }
        Err(PluginError::new("catalog_busy"))
    }

    /// Every installed record (including uninstalled history) for one id.
    pub fn versions_of(&self, id: &str) -> Result<Vec<PluginRecord>, PluginError> {
        Ok(self
            .list()?
            .into_iter()
            .filter(|record| record.artifact.id == id)
            .collect())
    }

    /// An explicit selection is closed: a missing pin never expands to all versions.
    pub fn select_versions(&mut self, pins: &[String]) -> Result<(), &'static str> {
        self.selection = Some(Self::parse_selection(pins)?);
        Ok(())
    }

    pub(crate) fn parse_selection(
        pins: &[String],
    ) -> Result<BTreeSet<(String, String)>, &'static str> {
        let mut selected = BTreeSet::new();
        if pins.len() > crate::dispatch::MAX_WORKER_PLUGINS {
            return Err("worker_plugin_limit_exceeded");
        }
        for pin in pins {
            let Some((id, version)) = pin.split_once('@') else {
                return Err("expected plugin id@version");
            };
            if !super::manifest::valid_plugin_id(id)
                || !super::manifest::valid_version(version)
                || !selected.insert((id.to_owned(), version.to_owned()))
            {
                return Err("invalid or duplicate plugin pin");
            }
        }
        Ok(selected)
    }

    /// Only capability metadata travels at registration. Never fetch objects,
    /// read executables or instantiate code until a pinned assignment needs it.
    pub fn advertised_artifacts(&self) -> Result<Vec<PluginArtifact>, PluginError> {
        let records = match &self.selection {
            None => self.list()?,
            Some(pins) => pins
                .iter()
                .filter_map(|(id, v)| self.get(id, v).transpose())
                .collect::<Result<Vec<_>, _>>()?,
        };
        let mut artifacts = Vec::new();
        for record in records {
            if record.uninstalled || !record.enabled {
                continue;
            }
            if self.production && record.manifest.process_plugin() {
                continue;
            }
            if record.manifest.process_plugin()
                && Policy::authorized(record.kind(), &record.artifact).is_err()
            {
                continue;
            }
            if record.manifest.native_plugin()
                && self.native_grant(&record).and_then(|g| g.probe()).is_err()
            {
                continue;
            }
            // For development stores a missing local file is cheap to detect.
            // Shared storage is authoritative and checked on demand.
            if self.shared.is_none() {
                let path = self.artifact_path(
                    &record.artifact.digest,
                    ArtifactFormat::of(&record.manifest),
                )?;
                if !fs::symlink_metadata(path).is_ok_and(|m| m.is_file()) {
                    continue;
                }
            }
            artifacts.push(record.artifact);
        }
        Ok(artifacts)
    }

    /// Report why a pinned artifact cannot be started on any Worker from this
    /// catalog. Transient or policy errors stay distinguishable from lost or
    /// tampered bytes so callers do not fail jobs on recoverable conditions.
    pub fn pinned_artifact_error(&self, artifact: &PluginArtifact) -> Result<(), PluginError> {
        let record = self
            .get(&artifact.id, &artifact.version)?
            .ok_or_else(|| PluginError::new("missing_artifact"))?;
        if record.artifact != *artifact {
            return Err(PluginError::new("artifact_mismatch"));
        }
        if !record.enabled {
            return Err(PluginError::new("plugin_disabled"));
        }
        let format = ArtifactFormat::of(&record.manifest);
        match self.read_verified_artifact(&artifact.digest, format)? {
            Some(_) => Ok(()),
            None => Err(PluginError::new("missing_artifact")),
        }
    }

    /// Resolve one request snapshot for scheduling. No plugin code is loaded.
    pub fn prepare(
        &self,
        id: &str,
        version: &str,
        payload: &RunPayload,
    ) -> Result<PluginRun, PluginError> {
        let record = self
            .get(id, version)?
            .ok_or_else(|| PluginError::new("plugin_not_found"))?;
        if !record.enabled {
            return Err(PluginError::new("plugin_disabled"));
        }
        if self.production && record.manifest.process_plugin() {
            return Err(PluginError::new("legacy_python_disabled"));
        }
        let trusted_source = record.manifest.process_source() || record.manifest.native_source();
        let (operation, config) = validate_request(
            record.kind(),
            trusted_source,
            &record.form,
            payload.operation.as_deref(),
            &payload.config,
            &payload.input,
        )?;
        if record.manifest.native_source() {
            super::native::validate_read(&operation, &payload.input)?;
        }
        let request = Request {
            api_version: API_VERSION.to_owned(),
            operation: operation.clone(),
            config: config.clone(),
            input: payload.input.clone(),
        };
        if !serde_json::to_vec(&request).is_ok_and(|bytes| bytes.len() <= MAX_REQUEST_BYTES) {
            return Err(PluginError::new("request_too_large"));
        }
        let run = PluginRun {
            plugin: record.artifact,
            operation,
            config,
            input: payload.input.clone(),
        };
        if !serde_json::to_vec(&run).is_ok_and(|bytes| bytes.len() <= super::MAX_RUN_BYTES) {
            return Err(PluginError::new("request_too_large"));
        }
        Ok(run)
    }

    /// Execute one run on the Worker. Re-check the pinned digest, enabled
    /// state, config and artifact bytes on every call.
    #[cfg(test)]
    pub fn start(&self, run: &PluginRun) -> Result<Execution, PluginError> {
        self.start_with_limits(run, NativeLimits::default())
    }

    /// Execute one run with the job's actual OS resource quotas.
    #[cfg(test)]
    pub fn start_with_limits(
        &self,
        run: &PluginRun,
        limits: NativeLimits,
    ) -> Result<Execution, PluginError> {
        self.start_assigned(run, limits, None)
    }

    pub(crate) fn start_assigned(
        &self,
        run: &PluginRun,
        limits: NativeLimits,
        assignment: Option<(crate::dispatch::PluginFence, crate::dispatch::UnitResources)>,
    ) -> Result<Execution, PluginError> {
        if self.selection.as_ref().is_some_and(|pins| {
            !pins.contains(&(run.plugin.id.clone(), run.plugin.version.clone()))
        }) {
            return Err(PluginError::new("plugin_not_selected"));
        }
        let record = self
            .get(&run.plugin.id, &run.plugin.version)?
            .ok_or_else(|| PluginError::new("plugin_not_found"))?;
        if record.artifact != run.plugin {
            return Err(PluginError::new("artifact_mismatch"));
        }
        if !record.enabled {
            return Err(PluginError::new("plugin_disabled"));
        }
        if self.production && record.manifest.process_plugin() {
            return Err(PluginError::new("legacy_python_disabled"));
        }
        let trusted_source = record.manifest.process_source() || record.manifest.native_source();
        let (operation, config) = validate_request(
            record.kind(),
            trusted_source,
            &record.form,
            Some(&run.operation),
            &run.config,
            &run.input,
        )?;
        let format = ArtifactFormat::of(&record.manifest);
        let bytes = self
            .read_verified_artifact(&run.plugin.digest, format)?
            .ok_or_else(|| PluginError::new("missing_artifact"))?;
        let request = Request {
            api_version: API_VERSION.to_owned(),
            operation,
            config,
            input: run.input.clone(),
        };
        if assignment
            .as_ref()
            .is_some_and(|(f, _)| f.sync_id.is_some())
            && format != ArtifactFormat::Native
        {
            return Err(PluginError::new("sync_checkpoint_mismatch"));
        }
        let job_id = assignment
            .as_ref()
            .map(|(fence, _)| fence.job_id.clone())
            .unwrap_or_else(|| "local".to_owned());
        let allocation = assignment
            .as_ref()
            .map(|(fence, _)| fence.allocation.clone());
        let (execution_kind, wasm) = match format {
            ArtifactFormat::Wasm => ("wasm", Some(bytes.as_slice())),
            ArtifactFormat::Native => ("native", None),
            ArtifactFormat::LegacyPython => ("python", None),
        };
        // Every real execution path acquires one task reference before code
        // starts. The guard releases it when the result, process or failure is
        // final; no catalog/registration record is ever presented as loaded.
        let mut load = self.runtime.begin(
            &run.plugin,
            execution_kind,
            &job_id,
            allocation.as_ref(),
            &request.operation,
            &record.manifest.permissions,
            wasm,
        )?;
        if format == ArtifactFormat::LegacyPython {
            if self.production {
                load.fail("legacy_python_disabled");
                return Err(PluginError::new("legacy_python_disabled"));
            }
            return Policy::authorized(record.kind(), &run.plugin)?.start(
                bytes,
                request,
                record.kind(),
                load,
            );
        }
        if format == ArtifactFormat::Native {
            super::native::validate_read(&request.operation, &request.input)?;
            let mut grant = self.native_grant(&record)?;
            grant.transfer = self.transfer.clone();
            if self.production && (assignment.is_none() || self.shared.is_none()) {
                return Err(PluginError::new("shared_storage_required"));
            }
            return super::native::start(
                bytes,
                record,
                request,
                limits,
                grant,
                assignment,
                self.shared.clone(),
                load,
            );
        }
        let module = load
            .compiled_module()
            .ok_or_else(|| PluginError::new("runtime_unavailable"))?;
        let mut instance = None;
        let result = runtime::invoke_compiled(&module, &request, &mut |ready_us| {
            instance = load.wasm_started(ready_us, super::runtime_registry::process_rss_bytes());
        });
        let result = match result {
            Ok(value) => match runtime::validate_result(record.kind(), &run.operation, &value) {
                Ok(()) => {
                    load.complete();
                    for id in instance.take().into_iter() {
                        load.finish_instance(id, None, Some(1), "exited");
                    }
                    Ok(value)
                }
                Err(error) => {
                    load.fail(&error.code);
                    for id in instance.take().into_iter() {
                        load.finish_instance(id, None, Some(1), "failed");
                    }
                    Err(error)
                }
            },
            Err(error) => {
                load.fail(&error.code);
                for id in instance.take().into_iter() {
                    load.finish_instance(id, None, Some(1), "failed");
                }
                Err(error)
            }
        };
        drop(load);
        let result = result?;
        Ok(Execution::Ready(result))
    }

    #[cfg(test)]
    fn execute(&self, run: &PluginRun) -> Result<serde_json::Value, PluginError> {
        match self.start(run)? {
            Execution::Ready(result) => Ok(result),
            Execution::Pending(..) => panic!("expected synchronous plugin"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn package() -> Package {
        let mut dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        dir.pop();
        dir.pop();
        Package::load(&dir.join("examples/plugins/normalize")).unwrap()
    }

    fn payload() -> RunPayload {
        RunPayload {
            operation: None,
            config: json!({"column": "name"}),
            input: json!({"records": [{"name": "  Ada  "}]}),
        }
    }

    #[test]
    fn registration_never_reads_code_and_only_selected_pins_can_execute() {
        let tmp = tempfile::tempdir().unwrap();
        let mut catalog = PluginStore::open(tmp.path()).unwrap();
        let (record, _) = catalog.install(package()).unwrap();
        let pin = &record.artifact;
        let run = catalog.prepare(&pin.id, &pin.version, &payload()).unwrap();
        let key = format!("{}@{}", pin.id, pin.version);
        assert!(
            catalog
                .select_versions(&[key.clone(), key.clone()])
                .is_err()
        );
        assert!(catalog.select_versions(&["*".into()]).is_err());
        catalog.select_versions(&[]).unwrap();
        assert!(catalog.advertised_artifacts().unwrap().is_empty());
        assert_eq!(
            catalog.execute(&run).unwrap_err().code,
            "plugin_not_selected"
        );
        catalog.select_versions(&[key]).unwrap();
        let path = catalog
            .artifact_path(&pin.digest, ArtifactFormat::Wasm)
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, b"bad code").unwrap();
        assert_eq!(catalog.advertised_artifacts().unwrap(), vec![pin.clone()]);
        assert_eq!(
            catalog.execute(&run).unwrap_err().code,
            "artifact_digest_mismatch"
        );
        fs::write(&path, bytes).unwrap();
        assert!(catalog.execute(&run).is_ok());
    }

    #[test]
    fn install_is_immutable_idempotent_and_disabling_blocks_new_runs() {
        let tmp = tempfile::tempdir().unwrap();
        let store = tmp.path().join("store");
        let mut catalog = PluginStore::open(&store).unwrap();
        let first = package();
        let digest = first.digest.clone();
        let (record, new) = catalog.install(first).unwrap();
        assert!(new);
        assert_eq!(record.artifact.id, "org.flowra.example.normalize");
        assert_eq!(record.artifact.digest, digest);
        assert_eq!(record.placement(), "operators");
        assert_eq!(catalog.current_revision().unwrap(), 1);

        let (_, new) = catalog.install(package()).unwrap();
        assert!(!new);
        assert_eq!(catalog.current_revision().unwrap(), 1);

        let mut changed = package();
        changed.manifest.description.push('改');
        assert_eq!(
            catalog.install(changed).unwrap_err().code,
            "version_conflict"
        );

        let run = catalog
            .prepare(&record.artifact.id, &record.artifact.version, &payload())
            .unwrap();
        assert_eq!(
            run.config,
            json!({"column": "name", "output": "clean_name"})
        );
        assert_eq!(run.plugin, record.artifact);
        let result = catalog.execute(&run).unwrap();
        assert_eq!(result["records"][0]["clean_name"], "Ada");

        let disabled = catalog
            .set_enabled(&record.artifact.id, &record.artifact.version, false)
            .unwrap();
        assert!(!disabled.enabled);
        assert_eq!(catalog.advertised_artifacts().unwrap(), vec![]);
        assert_eq!(
            catalog
                .prepare(&record.artifact.id, &record.artifact.version, &payload())
                .unwrap_err()
                .code,
            "plugin_disabled"
        );
        assert_eq!(catalog.execute(&run).unwrap_err().code, "plugin_disabled");
    }

    #[test]
    fn process_install_is_static_and_snapshot_requires_a_pinned_source() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors/mysql-source");
        let package = Package::load(&path).unwrap();
        assert!(package.manifest.process_source());
        let dir = tempfile::tempdir().unwrap();
        let mut catalog = PluginStore::open(dir.path()).unwrap();
        let (record, _) = catalog.install(package).unwrap();
        let pin = record.artifact;
        let mut spec = RunPayload {
            operation: Some("snapshot".into()),
            config: json!({"profile":"test","table":"orders"}),
            input: json!({"snapshotId":"run-1"}),
        };
        let run = catalog.prepare(&pin.id, &pin.version, &spec).unwrap();
        assert_eq!(run.plugin, pin);
        assert_eq!(run.config["shard_rows"], 1000);
        for invalid in [
            json!({}),
            json!({"snapshotId":"../file"}),
            json!({"snapshotId":"x","extra":1}),
        ] {
            spec.input = invalid;
            assert_eq!(
                catalog
                    .prepare(&pin.id, &pin.version, &spec)
                    .unwrap_err()
                    .code,
                "invalid_snapshot_id"
            );
        }
        let (wasm, _) = catalog.install(self::package()).unwrap();
        assert_eq!(
            catalog
                .prepare(&wasm.artifact.id, &wasm.artifact.version, &spec)
                .unwrap_err()
                .code,
            "unsupported_operation"
        );
        fs::write(
            catalog
                .artifact_path(&pin.digest, ArtifactFormat::LegacyPython)
                .unwrap(),
            "changed",
        )
        .unwrap();
        assert_eq!(
            catalog.execute(&run).unwrap_err().code,
            "artifact_digest_mismatch"
        );
    }

    #[test]
    fn sink_package_is_process_only_and_declares_output_level() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors/mysql-sink");
        let package = Package::load(&path).expect("sink package");
        assert_eq!(package.manifest.kind, PluginKind::Sink);
        assert!(package.manifest.process_sink() && package.manifest.process_plugin());
        assert!(!package.manifest.process_source());
        assert_eq!(package.manifest.permissions, ["python-sink-v1"]);
        assert_eq!(
            package.manifest.output_level,
            Some(crate::output::OutputLevel::EndToEndExactlyOnce)
        );
    }

    #[test]
    fn tampered_or_missing_artifact_is_rejected_at_execution() {
        let tmp = tempfile::tempdir().unwrap();
        let store_dir = tmp.path().join("store");
        let mut catalog = PluginStore::open(&store_dir).unwrap();
        let (record, _) = catalog.install(package()).unwrap();
        let run = catalog
            .prepare(&record.artifact.id, &record.artifact.version, &payload())
            .unwrap();
        let path = catalog
            .artifact_path(&record.artifact.digest, ArtifactFormat::Wasm)
            .unwrap();
        let original = fs::read(&path).unwrap();
        fs::write(&path, b"not wasm").unwrap();
        assert_eq!(
            catalog.execute(&run).unwrap_err().code,
            "artifact_digest_mismatch"
        );
        fs::remove_file(&path).unwrap();
        assert_eq!(catalog.execute(&run).unwrap_err().code, "missing_artifact");
        fs::write(&path, original).unwrap();
        assert!(catalog.execute(&run).is_ok());
    }

    #[test]
    fn legacy_or_malformed_catalog_is_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("bad");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("catalog.sqlite");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE unrelated (x INTEGER);")
            .unwrap();
        drop(db);
        assert_eq!(
            PluginStore::open(&root).err(),
            Some("unexpected plugin catalog schema")
        );
    }

    #[test]
    fn raw_manifest_kinds_are_mapped_to_placements() {
        let tmp = tempfile::tempdir().unwrap();
        let mut catalog = PluginStore::open(&tmp.path().join("store")).unwrap();
        let mut pkg = package();
        pkg.manifest.kind = PluginKind::Source;
        // The same wasm is accepted for a source manifest at the catalog
        // level; the runtime result contract is what enforces the role.
        let (record, _) = catalog.install(pkg).unwrap();
        assert_eq!(record.placement(), "connections");
        let _ = BTreeMap::<String, String>::new();
    }

    #[test]
    fn bounded_large_batches_finish_but_oversized_requests_are_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let mut catalog = PluginStore::open(&tmp.path().join("store")).unwrap();
        let (record, _) = catalog.install(package()).unwrap();
        let name = format!("  {}  ", "a".repeat(30));
        let records = (0..300)
            .map(|id| json!({"id": id, "name": name}))
            .collect::<Vec<_>>();
        let large = RunPayload {
            operation: None,
            config: json!({"column": "name"}),
            input: json!({"records": records}),
        };
        let run = catalog
            .prepare(&record.artifact.id, &record.artifact.version, &large)
            .unwrap();
        let result = catalog.execute(&run).unwrap();
        assert_eq!(result["records"].as_array().unwrap().len(), 300);
        assert_eq!(result["records"][299]["clean_name"], "a".repeat(30));
        assert_eq!(result["records"][299]["name"], name);

        let oversized = RunPayload {
            operation: None,
            config: json!({"column": "name", "output": "x".repeat(33_000)}),
            input: json!({"records": []}),
        };
        assert_eq!(
            catalog
                .prepare(&record.artifact.id, &record.artifact.version, &oversized)
                .unwrap_err()
                .code,
            "request_too_large"
        );
    }

    fn native_binary(name: &str) -> PathBuf {
        let package = if name == "flowra-native-source" {
            "flowra-example-native-source"
        } else {
            "flowra-example-native-sink"
        };
        let output = std::process::Command::new("cargo")
            .args([
                "build",
                "--locked",
                "--quiet",
                "--message-format=json-render-diagnostics",
                "-p",
                package,
                "--bin",
                name,
            ])
            .stderr(std::process::Stdio::inherit())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "cannot build native fixture {name}"
        );
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            if message["reason"] == "compiler-artifact"
                && message["target"]["name"] == name
                && let Some(path) = message["executable"].as_str()
            {
                return PathBuf::from(path);
            }
        }
        panic!("cargo did not report an executable for {name}");
    }

    fn native_package(folder: &str, binary: &str) -> Package {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/plugins");
        let source = root.join(folder);
        let tmp = tempfile::tempdir().unwrap();
        fs::copy(source.join("plugin.toml"), tmp.path().join("plugin.toml")).unwrap();
        fs::copy(source.join("schema.json"), tmp.path().join("schema.json")).unwrap();
        fs::copy(native_binary(binary), tmp.path().join("plugin.bin")).unwrap();
        Package::load(tmp.path()).unwrap()
    }

    fn run_native(
        catalog: &PluginStore,
        run: &PluginRun,
        limits: NativeLimits,
    ) -> Result<serde_json::Value, PluginError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            match catalog.start_with_limits(run, limits)? {
                Execution::Ready(result) => Ok(result),
                Execution::Pending(task, rx) => {
                    let result = rx
                        .await
                        .unwrap_or_else(|_| Err(PluginError::new("native_task_failed")));
                    let _ = task.await;
                    result
                }
            }
        })
    }

    #[test]
    fn native_source_prepare_accepts_snapshot_with_stable_id_only() {
        let tmp = tempfile::tempdir().unwrap();
        let mut catalog = PluginStore::open(&tmp.path().join("store")).unwrap();
        let source = native_package("native-source", "flowra-native-source");
        let (record, _) = catalog.install(source).unwrap();
        let payload = RunPayload {
            operation: Some("snapshot".into()),
            config: json!({"rows": 3}),
            input: json!({"snapshotId": "native-snapshot-1"}),
        };
        let run = catalog
            .prepare(&record.artifact.id, &record.artifact.version, &payload)
            .unwrap();
        assert_eq!(run.operation, "snapshot");
        assert_eq!(run.input["snapshotId"], "native-snapshot-1");
        for invalid in [
            json!({}),
            json!({"snapshotId": ""}),
            json!({"snapshotId": 7}),
        ] {
            let bad = RunPayload {
                operation: Some("snapshot".into()),
                config: json!({"rows": 3}),
                input: invalid,
            };
            assert_eq!(
                catalog
                    .prepare(&record.artifact.id, &record.artifact.version, &bad)
                    .unwrap_err()
                    .code,
                "invalid_snapshot_id"
            );
        }
    }

    #[test]
    fn native_plugins_install_execute_and_production_blocks_legacy_python() {
        let tmp = tempfile::tempdir().unwrap();
        let mut catalog = PluginStore::open(&tmp.path().join("store")).unwrap();
        let source = native_package("native-source", "flowra-native-source");
        let expected_digest = source.digest.clone();
        let (source_record, created) = catalog.install(source).unwrap();
        assert!(created);
        assert!(source_record.manifest.native_source());
        assert_eq!(source_record.artifact.digest, expected_digest);
        assert!(
            catalog
                .artifact_path(&expected_digest, ArtifactFormat::Native)
                .unwrap()
                .is_file()
        );

        let run = catalog
            .prepare(
                &source_record.artifact.id,
                &source_record.artifact.version,
                &RunPayload {
                    operation: Some("read".into()),
                    config: json!({"rows": 3, "prefix": "ok"}),
                    input: json!({"offset": 0, "limit": 2}),
                },
            )
            .unwrap();
        let limits = NativeLimits::new(1000, 256, Duration::from_secs(5)).unwrap();
        let policy = tmp.path().join("native.json");
        catalog.set_native_policy(policy.clone());
        let platform = format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH);
        let grant = json!({"artifact":source_record.artifact,"permission":"rust-source-v1","platform":platform});
        for wrong in ["permission", "platform", "artifact"] {
            let mut invalid = grant.clone();
            if wrong == "artifact" {
                invalid["artifact"]["digest"] = json!("0".repeat(64));
            } else {
                invalid[wrong] = json!("invalid");
            }
            fs::write(&policy, json!([invalid]).to_string()).unwrap();
            assert!(catalog.advertised_artifacts().unwrap().is_empty());
            assert_eq!(
                run_native(&catalog, &run, limits).unwrap_err().code,
                "native_not_authorized"
            );
        }
        fs::write(&policy, json!([grant]).to_string()).unwrap();
        let result = run_native(&catalog, &run, limits).unwrap();
        assert_eq!(result["records"].as_array().unwrap().len(), 2);
        assert_eq!(result["records"][0]["name"], "ok-0");
        assert_eq!(result["done"], false);

        let sink = native_package("native-sink", "flowra-native-sink");
        let (sink_record, _) = catalog.install(sink).unwrap();
        assert!(sink_record.manifest.native_sink());
        let sink_run = catalog
            .prepare(
                &sink_record.artifact.id,
                &sink_record.artifact.version,
                &RunPayload {
                    operation: Some("apply".into()),
                    config: json!({"schema_policy": "block"}),
                    input: json!({"batch": "a".repeat(32)}),
                },
            )
            .unwrap();
        assert_eq!(
            run_native(&catalog, &sink_run, limits).unwrap_err().code,
            "native_not_authorized"
        );
        fs::write(&policy,json!([grant,{"artifact":sink_record.artifact,"permission":"rust-sink-v1","platform":platform}]).to_string()).unwrap();
        let applied = run_native(&catalog, &sink_run, limits).unwrap();
        assert_eq!(applied["sink"]["applied"], true);
        assert_eq!(applied["sink"]["output"]["level"], "at_least_once");

        let python = Package::load(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors/mysql-source"),
        )
        .unwrap();
        assert!(python.manifest.process_source());
        let (python_record, created) = catalog.install(python).unwrap();
        assert!(created);
        catalog.set_production(true);
        assert!(catalog.is_production());
        let python_blocked = catalog
            .prepare(
                &python_record.artifact.id,
                &python_record.artifact.version,
                &RunPayload {
                    operation: Some("snapshot".into()),
                    config: json!({"profile": "reader", "table": "orders"}),
                    input: json!({"snapshotId": "run-1"}),
                },
            )
            .unwrap_err();
        assert_eq!(python_blocked.code, "legacy_python_disabled");
        assert!(catalog.advertised_artifacts().unwrap().is_empty());
        assert_eq!(
            run_native(&catalog, &run, limits).unwrap_err().code,
            "native_not_authorized"
        );
        use ring::signature::{Ed25519KeyPair, KeyPair};
        use sha2::Digest;
        let key = Ed25519KeyPair::from_seed_unchecked(&[42; 32]).unwrap();
        let signed = json!({"format":"flowra.native.v1","dependencyLockSha256":"a".repeat(64),
                           "grants":[grant]})
        .to_string();
        fs::write(&policy, &signed).unwrap();
        let signature = policy.with_added_extension("sig");
        let trust = policy.with_added_extension("trust");
        fs::write(
            &trust,
            [
                key.public_key().as_ref(),
                &sha2::Sha256::digest(signed.as_bytes()),
            ]
            .concat(),
        )
        .unwrap();
        fs::write(&signature, key.sign(b"other policy").as_ref()).unwrap();
        assert_eq!(
            run_native(&catalog, &run, limits).unwrap_err().code,
            "native_not_authorized"
        );
        fs::write(&signature, key.sign(signed.as_bytes()).as_ref()).unwrap();
        assert_eq!(
            run_native(&catalog, &run, limits).unwrap_err().code,
            "disk_quota_required"
        );
        fs::write(&policy, format!("{signed} ")).unwrap();
        assert_eq!(
            run_native(&catalog, &run, limits).unwrap_err().code,
            "native_not_authorized"
        );
        fs::write(&policy,json!([grant,{"artifact":sink_record.artifact,"permission":"rust-sink-v1","platform":platform}]).to_string()).unwrap();
        catalog.set_production(false);
        let advertised = catalog.advertised_artifacts().unwrap();
        assert!(
            advertised
                .iter()
                .any(|artifact| artifact.id == source_record.artifact.id)
        );
        assert!(
            advertised
                .iter()
                .any(|artifact| artifact.id == sink_record.artifact.id)
        );
        assert!(
            !advertised
                .iter()
                .any(|artifact| artifact.id == python_record.artifact.id)
        );

        catalog.set_production(true);
        let mut next_python = Package::load(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors/mysql-source"),
        )
        .unwrap();
        next_python.manifest.version = "9.9.9".into();
        assert_eq!(
            catalog.install(next_python).unwrap_err().code,
            "legacy_python_disabled"
        );
        catalog.set_production(false);
        // A revoked grant must deny an already-prepared job.
        fs::write(&policy, "[]").unwrap();
        assert_eq!(
            run_native(&catalog, &run, limits).unwrap_err().code,
            "native_not_authorized"
        );
        fs::write(&policy, json!([grant]).to_string()).unwrap();
        let again = run_native(&catalog, &run, limits).unwrap();
        assert_eq!(again["records"][1]["name"], "ok-1");
    }
}
