//! Durable shared handles: manifests live as CAS runtime records in the
//! configured PostgreSQL/MySQL metadata store and payload chunks live as
//! immutable content-addressed objects in the S3-compatible store.

use std::sync::Arc;

use flowra_plugin_sdk::PluginError;
use flowra_store::{
    ExpectedRevision, METADATA_LATEST_SCHEMA, MetadataStore, MySqlMetadataStore, ObjectKind,
    ObjectStore, PgMetadataStore, RecordWrite, RuntimeRecordsStore, S3ObjectStore, StoreError,
    canonical_json_sha256_hex,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::binlog::BinlogPosition;
use crate::profile::{ResolvedProfile, ResolvedState};
use crate::schema::Pk;
use crate::{HANDLE_SCOPE, PROTOCOL, bounded_message, err};

const MAX_HANDLE_RECORD_BYTES: usize = 1024 * 1024 - 2048;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectRef {
    pub digest: String,
    pub bytes: u64,
    pub rows: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShardManifest {
    pub index: u32,
    pub first_key: Option<Pk>,
    pub last_key: Option<Pk>,
    pub rows: u64,
    pub bytes: u64,
    pub chunks: Vec<ObjectRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ChangeStats {
    pub transactions: u64,
    pub changes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TransactionManifest {
    pub index: u64,
    pub xid: String,
    pub gtid: Option<String>,
    pub commit: BinlogPosition,
    pub changes: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DdlEvent {
    pub position: BinlogPosition,
    pub schema: String,
    pub query_sha256: String,
    pub schema_after_digest: Option<String>,
    pub affected_tracked_table: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandleKind {
    Snapshot,
    Cdc,
}

/// Manifest referenced by the 32-hex source handle. It is content-verified
/// before use; `rows` chunks are `ObjectKind::Snapshot`, change chunks are
/// `ObjectKind::LogShard`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotHandle {
    pub protocol: String,
    pub kind: HandleKind,
    pub handle: String,
    pub snapshot_id: String,
    pub parent: Option<String>,
    pub database: String,
    pub table: String,
    pub server_uuid: String,
    pub schema_digest: String,
    pub plan_digest: String,
    pub schema: Value,
    pub cuts: Vec<Pk>,
    pub low: BinlogPosition,
    pub position: BinlogPosition,
    pub row_count: u64,
    pub shard_count: u64,
    pub shards: Vec<ShardManifest>,
    pub change_chunks: Vec<ObjectRef>,
    pub transactions: Vec<TransactionManifest>,
    pub changes: u64,
    pub merged: Option<ChangeStats>,
    pub ddl: Vec<DdlEvent>,
}

#[derive(Clone)]
pub struct HandleStore {
    records: Arc<dyn RuntimeRecordsStore>,
    objects: Arc<dyn ObjectStore>,
}

impl std::fmt::Debug for HandleStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HandleStore")
            .finish_non_exhaustive()
    }
}

fn store_error(error: StoreError) -> PluginError {
    let code = match &error {
        StoreError::Unavailable(_) => "shared_storage_unavailable",
        StoreError::Conflict(_) | StoreError::Fenced(_) => "shared_storage_conflict",
        StoreError::Corrupt(_) | StoreError::UnsupportedVersion(_) => "shared_storage_corrupt",
        _ => "shared_storage_error",
    };
    PluginError::detail(code, None, bounded_message(error))
}

impl HandleStore {
    /// Construct from already-open authoritative adapters (used by
    /// downstream consumers and deterministic tests).
    pub fn from_parts(
        records: Arc<dyn RuntimeRecordsStore>,
        objects: Arc<dyn ObjectStore>,
    ) -> Self {
        Self { records, objects }
    }

    pub async fn open(profile: &ResolvedProfile) -> Result<Self, PluginError> {
        let records: Arc<dyn RuntimeRecordsStore> = match &profile.state {
            ResolvedState::Postgres(config) => {
                let mut store = PgMetadataStore::connect(config)
                    .await
                    .map_err(store_error)?;
                let schema = store.schema_version().await.map_err(store_error)?;
                if schema > METADATA_LATEST_SCHEMA {
                    return Err(err("shared_metadata_newer"));
                }
                if schema < METADATA_LATEST_SCHEMA {
                    if !profile.migrate {
                        return Err(err("shared_metadata_migration_required"));
                    }
                    store
                        .migrate_to(METADATA_LATEST_SCHEMA)
                        .await
                        .map_err(store_error)?;
                }
                Arc::new(store)
            }
            ResolvedState::Mysql(config) => {
                let mut store = MySqlMetadataStore::connect(config)
                    .await
                    .map_err(store_error)?;
                let schema = store.schema_version().await.map_err(store_error)?;
                if schema > METADATA_LATEST_SCHEMA {
                    return Err(err("shared_metadata_newer"));
                }
                if schema < METADATA_LATEST_SCHEMA {
                    if !profile.migrate {
                        return Err(err("shared_metadata_migration_required"));
                    }
                    store
                        .migrate_to(METADATA_LATEST_SCHEMA)
                        .await
                        .map_err(store_error)?;
                }
                Arc::new(store)
            }
        };
        let objects: Arc<dyn ObjectStore> =
            Arc::new(S3ObjectStore::new(profile.objects.clone()).map_err(store_error)?);
        Ok(Self { records, objects })
    }

    pub fn objects(&self) -> Arc<dyn ObjectStore> {
        self.objects.clone()
    }

    pub async fn put_object(
        &self,
        kind: ObjectKind,
        bytes: &[u8],
    ) -> Result<ObjectRef, PluginError> {
        let outcome = self.objects.put(kind, bytes).await.map_err(store_error)?;
        Ok(ObjectRef {
            digest: outcome.info.digest,
            bytes: outcome.info.size,
            rows: 0,
        })
    }

    pub async fn get_object(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, PluginError> {
        self.objects.get(kind, digest).await.map_err(store_error)
    }

    pub async fn put_handle(
        &self,
        mut handle: SnapshotHandle,
    ) -> Result<SnapshotHandle, PluginError> {
        for _ in 0..8 {
            let mut bytes = [0_u8; 16];
            getrandom::fill(&mut bytes).map_err(|_| err("entropy_unavailable"))?;
            handle.handle = hex::encode(bytes);
            let value = serde_json::to_value(&handle).map_err(|_| err("invalid_handle"))?;
            let digest = canonical_json_sha256_hex(&value).map_err(store_error)?;
            let wrapper = json!({
                "protocol": PROTOCOL,
                "digest": digest,
                "body": value,
            });
            let encoded = serde_json::to_vec(&wrapper).map_err(|_| err("invalid_handle"))?;
            if encoded.len() > MAX_HANDLE_RECORD_BYTES {
                return Err(err("handle_manifest_too_large"));
            }
            let write = RecordWrite {
                scope: HANDLE_SCOPE.to_owned(),
                key: handle.handle.clone(),
                expected: ExpectedRevision::Missing,
                sort_key: 0,
                value: wrapper,
            };
            match self.records.write_records(&[write]).await {
                Ok(_) => return Ok(handle),
                Err(StoreError::Conflict(_)) => continue,
                Err(error) => return Err(store_error(error)),
            }
        }
        Err(err("handle_collision"))
    }

    pub async fn get_handle(&self, handle: &str) -> Result<SnapshotHandle, PluginError> {
        if handle.len() != 32
            || !handle
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(PluginError::at("invalid_source_handle", "/config/cdc"));
        }
        let record = self
            .records
            .get_record(HANDLE_SCOPE, handle)
            .await
            .map_err(store_error)?
            .ok_or_else(|| PluginError::at("cdc_cursor_missing", "/config/cdc"))?;
        let wrapper = record
            .value
            .as_object()
            .ok_or_else(|| err("cdc_cursor_corrupt"))?;
        if wrapper.get("protocol").and_then(Value::as_str) != Some(PROTOCOL) {
            return Err(err("cdc_cursor_corrupt"));
        }
        let body = wrapper
            .get("body")
            .ok_or_else(|| err("cdc_cursor_corrupt"))?;
        let expected = wrapper
            .get("digest")
            .and_then(Value::as_str)
            .ok_or_else(|| err("cdc_cursor_corrupt"))?;
        let actual = canonical_json_sha256_hex(body).map_err(store_error)?;
        if actual != expected {
            return Err(err("cdc_cursor_corrupt"));
        }
        let handle: SnapshotHandle =
            serde_json::from_value(body.clone()).map_err(|_| err("cdc_cursor_corrupt"))?;
        if handle.handle != record.key || handle.protocol != PROTOCOL {
            return Err(err("cdc_cursor_corrupt"));
        }
        Ok(handle)
    }
}
