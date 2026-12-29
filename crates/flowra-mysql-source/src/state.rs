//! Durable shared handles: manifests live as CAS runtime records in the
//! configured PostgreSQL/MySQL metadata store and payload chunks live as
//! immutable content-addressed objects in the S3-compatible store.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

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

// Only compress reasonably sized objects. Larger single rows retain the
// original streaming path. Never size a decoder from an unbounded manifest.
pub(crate) const MAX_COMPRESSED_INPUT: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum LogCodec {
    #[serde(rename = "zstd-v1")]
    ZstdV1,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<LogCodec>,
    // SHA-256 of the stored bytes. 'bytes' counts decoded, newline-delimited bytes.
    pub digest: String,
    pub bytes: u64,
    pub rows: u64,
}

fn decode_chunk(
    kind: ObjectKind,
    reference: &ObjectRef,
    stored: Vec<u8>,
) -> Result<Vec<u8>, PluginError> {
    match reference.codec {
        None => Ok(stored),
        Some(LogCodec::ZstdV1) => {
            if kind != ObjectKind::LogShard
                || reference.bytes > MAX_COMPRESSED_INPUT as u64
                || reference.bytes <= stored.len() as u64
            {
                return Err(err("source_object_size_mismatch"));
            }
            let expected = reference.bytes as usize;
            let decoded = zstd::bulk::decompress(&stored, expected)
                .map_err(|_| err("source_object_corrupt"))?;
            if decoded.len() != expected {
                return Err(err("source_object_size_mismatch"));
            }
            Ok(decoded)
        }
    }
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
    transfer: Option<Arc<Transfer>>,
    raw: Option<Arc<S3ObjectStore>>,
    staging: Option<(
        flowra_store::lifecycle::Stage,
        flowra_store::lifecycle::Policy,
    )>,
}

struct Transfer {
    client: flowra_store::transfer::Client,
    // One verified handle's worth of hints, never a growing digest index.
    routes: Mutex<HashMap<String, String>>,
}

impl Transfer {
    fn config() -> Option<flowra_store::transfer::Config> {
        let path = std::env::var_os("FLOWRA_TRANSFER_CONFIG")?;
        let mode = match std::env::var("FLOWRA_TRANSFER_MODE").ok()?.as_str() {
            "production" => flowra_security::Mode::Production,
            "development" => flowra_security::Mode::Development,
            _ => return None,
        };
        flowra_store::transfer::Config::load(std::path::Path::new(&path), mode).ok()
    }

    fn remember(&self, handle: &SnapshotHandle, wrapper: &Value) {
        let producer = wrapper.get("producer").and_then(Value::as_str);
        let producers = wrapper.get("shardProducers").and_then(Value::as_array);
        let mut routes = HashMap::new();
        let mut add = |refs: &[ObjectRef], node: Option<&str>| {
            if let Some(node) = node.filter(|id| id.len() <= 128) {
                for item in refs {
                    routes.insert(item.digest.clone(), node.to_owned());
                }
            }
        };
        for (index, shard) in handle.shards.iter().enumerate() {
            let node = match producers {
                Some(items) => items.get(index).and_then(Value::as_str),
                None => producer,
            };
            add(&shard.chunks, node);
        }
        add(&handle.change_chunks, producer);
        if let Ok(mut current) = self.routes.lock() {
            *current = routes;
        }
    }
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
        StoreError::Unavailable(reason) if reason == "staging_quota_exceeded" => {
            "staging_quota_exceeded"
        }
        StoreError::Unavailable(_) => "shared_storage_unavailable",
        StoreError::Conflict(_) | StoreError::Fenced(_) => "shared_storage_conflict",
        StoreError::Corrupt(_) | StoreError::UnsupportedVersion(_) => "shared_storage_corrupt",
        _ => "shared_storage_error",
    };
    PluginError::detail(code, None, bounded_message(error))
}

impl HandleStore {
    pub(crate) fn managed(&self) -> bool {
        self.staging.is_some()
    }
    /// Construct from already-open authoritative adapters (used by
    /// downstream consumers and deterministic tests).
    pub fn from_parts(
        records: Arc<dyn RuntimeRecordsStore>,
        objects: Arc<dyn ObjectStore>,
    ) -> Self {
        Self {
            records,
            objects,
            raw: None,
            staging: None,
            transfer: None,
        }
    }

    pub async fn open(profile: &ResolvedProfile) -> Result<Self, PluginError> {
        Self::open_storage(&profile.state, profile.objects.clone(), profile.migrate).await
    }

    pub async fn open_storage(
        state: &ResolvedState,
        objects: flowra_store::S3Config,
        migrate: bool,
    ) -> Result<Self, PluginError> {
        let records: Arc<dyn RuntimeRecordsStore> = match state {
            ResolvedState::Postgres(config) => {
                let mut store = PgMetadataStore::connect(config)
                    .await
                    .map_err(store_error)?;
                let schema = store.schema_version().await.map_err(store_error)?;
                if schema > METADATA_LATEST_SCHEMA {
                    return Err(err("shared_metadata_newer"));
                }
                if schema < METADATA_LATEST_SCHEMA {
                    if !migrate {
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
                    if !migrate {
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
        let raw = Arc::new(S3ObjectStore::new(objects).map_err(store_error)?);
        let mut store = Self::from_parts(records, raw.clone());
        if let Some(payload) = std::env::var_os("FLOWRA_SYNC_STAGE") {
            let (stage, policy): (
                flowra_store::lifecycle::Stage,
                flowra_store::lifecycle::Policy,
            ) = serde_json::from_str(payload.to_str().ok_or_else(|| err("invalid_stage"))?)
                .map_err(|_| err("invalid_stage"))?;
            if stage.location != flowra_store::lifecycle::location(&raw) {
                return Err(err("stage_location_mismatch"));
            }
            store.objects = Arc::new(raw.staged(&stage.token()).map_err(store_error)?);
            store.staging = Some((stage, policy));
        }
        store.raw = Some(raw);
        Ok(match Transfer::config() {
            Some(config) => store.with_transfer(config),
            None => store,
        })
    }

    /// Optional transport for immutable objects, with an independently
    /// authenticated peer list. Never use endpoint data supplied by a job.
    pub fn with_transfer(mut self, config: flowra_store::transfer::Config) -> Self {
        self.transfer = Some(Arc::new(Transfer {
            client: flowra_store::transfer::Client::new(config),
            routes: Mutex::default(),
        }));
        self
    }

    pub fn objects(&self) -> Arc<dyn ObjectStore> {
        self.objects.clone()
    }

    pub async fn put_object(
        &self,
        kind: ObjectKind,
        bytes: &[u8],
    ) -> Result<ObjectRef, PluginError> {
        if let Some((stage, policy)) = &self.staging {
            stage
                .reserve(
                    self.records.as_ref(),
                    *policy,
                    kind.as_str(),
                    &flowra_store::sha256_hex(bytes),
                    bytes.len() as u64,
                    None,
                )
                .await
                .map_err(store_error)?;
        }
        let outcome = self.objects.put(kind, bytes).await.map_err(store_error)?;
        if let Some(transfer) = &self.transfer {
            transfer
                .client
                .publish(kind, &outcome.info.digest, bytes)
                .await;
        }
        Ok(ObjectRef {
            codec: None,
            stage: self.staging.as_ref().map(|(s, _)| s.token()),
            digest: outcome.info.digest,
            bytes: outcome.info.size,
            rows: 0,
        })
    }

    pub async fn get_object(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, PluginError> {
        self.read_scoped(kind, digest, None).await
    }

    pub async fn read_chunk(
        &self,
        kind: ObjectKind,
        reference: &ObjectRef,
    ) -> Result<Vec<u8>, PluginError> {
        let stored = self
            .read_scoped(kind, &reference.digest, reference.stage.as_deref())
            .await?;
        decode_chunk(kind, reference, stored)
    }

    async fn read_scoped(
        &self,
        kind: ObjectKind,
        digest: &str,
        stage: Option<&str>,
    ) -> Result<Vec<u8>, PluginError> {
        if let Some(transfer) = &self.transfer {
            let node = transfer
                .routes
                .lock()
                .ok()
                .and_then(|map| map.get(digest).cloned());
            if let Some(node) = node
                && let Some(bytes) = transfer.client.fetch(&node, kind, digest).await
            {
                return Ok(bytes);
            }
        }
        if let Some(token) = stage {
            let raw = self
                .raw
                .as_ref()
                .ok_or_else(|| err("stage_location_mismatch"))?;
            return raw
                .staged(token)
                .map_err(store_error)?
                .get(kind, digest)
                .await
                .map_err(store_error);
        }
        self.objects.get(kind, digest).await.map_err(store_error)
    }

    pub fn producer(&self) -> Option<String> {
        self.transfer.as_ref().map(|t| t.client.node().to_owned())
    }

    pub async fn put_handle(&self, handle: SnapshotHandle) -> Result<SnapshotHandle, PluginError> {
        self.put_handle_with_producers(handle, vec![]).await
    }

    pub async fn put_handle_with_producers(
        &self,
        mut handle: SnapshotHandle,
        producers: Vec<Option<String>>,
    ) -> Result<SnapshotHandle, PluginError> {
        for _ in 0..8 {
            let mut bytes = [0_u8; 16];
            getrandom::fill(&mut bytes).map_err(|_| err("entropy_unavailable"))?;
            handle.handle = hex::encode(bytes);
            let value = serde_json::to_value(&handle).map_err(|_| err("invalid_handle"))?;
            let digest = canonical_json_sha256_hex(&value).map_err(store_error)?;
            let mut wrapper = json!({
                "protocol": PROTOCOL,
                "digest": digest,
                "body": value,
            });
            let encoded = serde_json::to_vec(&wrapper).map_err(|_| err("invalid_handle"))?;
            if encoded.len() > MAX_HANDLE_RECORD_BYTES {
                return Err(err("handle_manifest_too_large"));
            }
            // Hints are outside the canonical body. Their loss, eviction, or
            // replacement cannot change a checkpoint or sink ledger digest.
            if encoded.len() + 2048 <= MAX_HANDLE_RECORD_BYTES {
                if let Some(node) = self.producer() {
                    wrapper["producer"] = json!(node);
                }
                if producers.len() == handle.shards.len()
                    && !producers.is_empty()
                    && serde_json::to_vec(&producers).is_ok_and(|data| data.len() <= 1536)
                {
                    wrapper["shardProducers"] = json!(producers);
                }
            }
            if let Some((s, _)) = &self.staging {
                wrapper["stage"] = json!(s.token());
            }
            let write = RecordWrite {
                scope: HANDLE_SCOPE.to_owned(),
                key: handle.handle.clone(),
                expected: ExpectedRevision::Missing,
                sort_key: 0,
                value: wrapper,
            };
            if let Some((stage, policy)) = &self.staging {
                let size = serde_json::to_vec(&write.value)
                    .map_err(|_| err("invalid_handle"))?
                    .len() as u64;
                stage
                    .reserve(
                        self.records.as_ref(),
                        *policy,
                        "handle",
                        &handle.handle,
                        size,
                        Some(write),
                    )
                    .await
                    .map_err(store_error)?;
                return Ok(handle);
            }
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
        if let Some(transfer) = &self.transfer {
            transfer.remember(&handle, &record.value);
        }
        Ok(handle)
    }
}

#[cfg(test)]
mod codec_tests {
    use super::*;

    #[test]
    fn legacy_log_and_bounded_zstd_decode() {
        let old = json!({"digest":"0".repeat(64),"bytes":8192,"rows":1});
        let mut reference: ObjectRef = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(&reference).unwrap(), old);
        let plain = vec![b'a'; 8192];
        let log = ObjectKind::LogShard;
        assert_eq!(decode_chunk(log, &reference, plain.clone()).unwrap(), plain);
        let compressed = zstd::bulk::compress(&plain, 1).unwrap();
        reference.codec = Some(LogCodec::ZstdV1);
        assert_eq!(
            decode_chunk(log, &reference, compressed.clone()).unwrap(),
            plain
        );
        assert!(decode_chunk(ObjectKind::Checkpoint, &reference, compressed.clone()).is_err());
        assert!(decode_chunk(log, &reference, vec![0; 32]).is_err());
        for size in [0, 8191, 8193, MAX_COMPRESSED_INPUT + 1] {
            reference.bytes = size as u64;
            assert!(decode_chunk(log, &reference, compressed.clone()).is_err());
        }
        let mut invalid = old;
        invalid["codec"] = json!("unknown");
        assert!(serde_json::from_value::<ObjectRef>(invalid).is_err());
    }
}
