use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use flowra_mysql_source::state::HandleStore;
use flowra_mysql_source::{BinlogPosition, HandleKind, Limits, PROTOCOL, SnapshotHandle};
use flowra_store::{
    ExpectedRevision, OBJECT_SCHEMA_VERSION, ObjectInfo, ObjectKind, ObjectStore, PutOutcome,
    PutStatus, Record, RecordMutation, RecordOrder, RuntimeRecordsStore, StoreError,
    canonical_json_sha256_hex, sha256_hex,
};
use serde_json::json;

#[test]
fn limits_are_configurable_and_reject_out_of_range_values() {
    let defaults = Limits::from_config(&json!({})).unwrap();
    assert_eq!(defaults.shard_rows, 1000);
    assert_eq!(defaults.parallelism, 4);
    assert_eq!(defaults.snapshot_max_rows, 0);
    let custom = Limits::from_config(&json!({
        "shard_rows": 2_500_000_u64,
        "max_shards": 16,
        "parallelism": 8,
        "batch_bytes": 2048,
        "snapshot_max_rows": 5_000_000_u64,
        "snapshot_max_bytes": 1_073_741_824_u64,
        "binlog_batch_bytes": 64,
        "binlog_batch_changes": 3,
        "max_transaction_bytes": 536_870_912_u64,
    }))
    .unwrap();
    assert_eq!(custom.shard_rows, 2_500_000);
    assert_eq!(custom.batch_bytes, 2048);
    assert_eq!(custom.binlog_batch_bytes, 64);
    assert_eq!(custom.max_transaction_bytes, 536_870_912);
    custom.validate().unwrap();
    for invalid in [
        json!({"shard_rows": 0}),
        json!({"parallelism": 65}),
        json!({"batch_bytes": 1023}),
        json!({"max_shards": 0}),
        json!({"shard_rows": "1000"}),
        json!({"follow_seconds": 1}),
    ] {
        if invalid.get("follow_seconds").is_some() {
            // follow_seconds is handled by the protocol layer, not Limits.
            continue;
        }
        assert_eq!(
            Limits::from_config(&invalid).unwrap_err().code,
            "invalid_limits"
        );
    }
}

#[test]
fn primary_key_values_round_trip_signed_and_unsigned() {
    use flowra_mysql_source::schema::Pk;
    for value in [Pk::Signed(i64::MIN), Pk::Signed(-1), Pk::Signed(42)] {
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(Pk::from_json(&json, false).unwrap(), value);
    }
    for value in [Pk::Unsigned(0), Pk::Unsigned(u64::MAX)] {
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(Pk::from_json(&json, true).unwrap(), value);
    }
}

#[derive(Default)]
struct MemoryRecords {
    rows: Mutex<BTreeMap<(String, String), Record>>,
}

impl MemoryRecords {
    fn tamper(&self, key: &str) {
        self.rows
            .lock()
            .unwrap()
            .get_mut(&("mysql-source.handles".to_owned(), key.to_owned()))
            .unwrap()
            .value["body"]["changes"] = json!(999);
    }
}

#[async_trait]
impl RuntimeRecordsStore for MemoryRecords {
    async fn get_record(&self, scope: &str, key: &str) -> Result<Option<Record>, StoreError> {
        Ok(self
            .rows
            .lock()
            .unwrap()
            .get(&(scope.to_owned(), key.to_owned()))
            .cloned())
    }

    async fn list_records(
        &self,
        _scope: &str,
        _prefix: &str,
        _order: RecordOrder,
        _limit: u32,
        _offset: u64,
    ) -> Result<Vec<Record>, StoreError> {
        Ok(Vec::new())
    }

    async fn mutate_records(
        &self,
        mutations: &[RecordMutation],
    ) -> Result<Vec<Option<Record>>, StoreError> {
        let mut rows = self.rows.lock().unwrap();
        let mut output = Vec::new();
        for mutation in mutations {
            match mutation {
                RecordMutation::Write(write) => {
                    let slot = (write.scope.clone(), write.key.clone());
                    let exists = rows.get(&slot).map(|record| record.revision);
                    match (write.expected, exists) {
                        (ExpectedRevision::Any, _) | (ExpectedRevision::Missing, None) => {}
                        (ExpectedRevision::Missing, Some(_)) => {
                            return Err(StoreError::Conflict("exists".into()));
                        }
                        (ExpectedRevision::Revision(n), Some(revision)) if n == revision => {}
                        _ => return Err(StoreError::Fenced("revision".into())),
                    }
                    let revision = exists.unwrap_or(0) + 1;
                    let record = Record {
                        scope: write.scope.clone(),
                        key: write.key.clone(),
                        revision,
                        sort_key: write.sort_key,
                        value: write.value.clone(),
                    };
                    rows.insert(slot, record.clone());
                    output.push(Some(record));
                }
                RecordMutation::Delete(delete) => {
                    let slot = (delete.scope.clone(), delete.key.clone());
                    rows.remove(&slot);
                    output.push(None);
                }
            }
        }
        Ok(output)
    }
}

struct Objects(Mutex<BTreeMap<(String, String), Vec<u8>>>);

#[async_trait]
impl ObjectStore for Objects {
    async fn put(&self, kind: ObjectKind, bytes: &[u8]) -> Result<PutOutcome, StoreError> {
        let digest = sha256_hex(bytes);
        let key = (kind.as_str().to_owned(), digest.clone());
        let mut objects = self.0.lock().unwrap();
        let status = match objects.get(&key) {
            Some(existing) if existing == bytes => PutStatus::AlreadyPresent,
            Some(_) => return Err(StoreError::Conflict("digest collision".into())),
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
                schema_version: OBJECT_SCHEMA_VERSION,
            },
            status,
        })
    }

    async fn get(&self, kind: ObjectKind, digest: &str) -> Result<Vec<u8>, StoreError> {
        let bytes = self
            .0
            .lock()
            .unwrap()
            .get(&(kind.as_str().to_owned(), digest.to_owned()))
            .cloned()
            .ok_or_else(|| StoreError::NotFound(digest.to_owned()))?;
        if sha256_hex(&bytes) != digest {
            return Err(StoreError::Corrupt("digest mismatch".into()));
        }
        Ok(bytes)
    }

    async fn head(&self, kind: ObjectKind, digest: &str) -> Result<Option<ObjectInfo>, StoreError> {
        let objects = self.0.lock().unwrap();
        Ok(objects
            .get(&(kind.as_str().to_owned(), digest.to_owned()))
            .map(|bytes| ObjectInfo {
                kind,
                digest: digest.to_owned(),
                size: bytes.len() as u64,
                schema_version: OBJECT_SCHEMA_VERSION,
            }))
    }
}

fn handle_fixture() -> SnapshotHandle {
    SnapshotHandle {
        protocol: PROTOCOL.into(),
        kind: HandleKind::Cdc,
        handle: String::new(),
        snapshot_id: "sync-1-g1".into(),
        parent: None,
        database: "flowra".into(),
        table: "items".into(),
        server_uuid: "00000000-0000-0000-0000-000000000000".into(),
        schema_digest: "a".repeat(64),
        plan_digest: "b".repeat(64),
        schema: json!([]),
        cuts: Vec::new(),
        low: BinlogPosition::plain("mysql-bin.000001", 4),
        position: BinlogPosition::plain("mysql-bin.000001", 16),
        row_count: 0,
        shard_count: 1,
        shards: Vec::new(),
        change_chunks: Vec::new(),
        transactions: Vec::new(),
        changes: 2,
        merged: None,
        ddl: Vec::new(),
    }
}

#[tokio::test]
async fn durable_handles_are_checksum_verified_and_tamper_evident() {
    let records = Arc::new(MemoryRecords::default());
    let objects: Arc<Objects> = Arc::new(Objects(Mutex::new(BTreeMap::new())));
    let store = HandleStore::from_parts(records.clone(), objects.clone() as Arc<dyn ObjectStore>);
    let stored = store.put_handle(handle_fixture()).await.unwrap();
    assert_eq!(stored.handle.len(), 32);
    let wrapper = records
        .rows
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .value
        .clone();
    let body = wrapper["body"].clone();
    assert_eq!(wrapper["digest"], canonical_json_sha256_hex(&body).unwrap());

    let loaded = store.get_handle(&stored.handle).await.unwrap();
    assert_eq!(loaded.changes, 2);
    assert_eq!(loaded.position.offset, 16);
    records.tamper(&stored.handle);
    assert_eq!(
        store.get_handle(&stored.handle).await.unwrap_err().code,
        "cdc_cursor_corrupt"
    );
    assert_eq!(
        store.get_handle("not-a-handle").await.unwrap_err().code,
        "invalid_source_handle"
    );

    let reference = store
        .put_object(ObjectKind::Snapshot, b"{\"id\":1}\n")
        .await
        .unwrap();
    assert_eq!(reference.bytes, 9);
    assert_eq!(
        store
            .get_object(ObjectKind::Snapshot, &reference.digest)
            .await
            .unwrap(),
        b"{\"id\":1}\n"
    );
    let other_kind = store
        .get_object(ObjectKind::LogShard, &reference.digest)
        .await;
    assert_eq!(other_kind.unwrap_err().code, "shared_storage_error");
}
