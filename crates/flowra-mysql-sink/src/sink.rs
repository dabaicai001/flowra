//! Target MySQL batch writer with a same-transaction idempotency ledger.

use std::collections::BTreeMap;

use flowra_mysql_source::{
    HandleStore, ObjectRef, RowChange, SnapshotHandle, build_mysql_pool, load_profile,
};
use flowra_plugin_sdk::PluginError;
use flowra_store::{ObjectKind, canonical_json_sha256_hex, sha256_hex};
use mysql_async::prelude::*;
use mysql_async::{Conn, Params, Pool, Row, Value};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value as Json, json};

use crate::model::{
    SchemaPolicy, TargetFence, is_ledger_table, output, quote_identifier, valid_identifier,
};
use crate::schema::{
    SinkColumn, check_version, classify, digest_columns, encode_contract, introspect, mysql_error,
    parse_contract, parse_source_columns, table_exists,
};
use crate::{BATCH_TABLE, FENCE_TABLE, SCHEMA_TABLE, STATE_TABLE, at, err};

pub struct MysqlSink {
    profile: flowra_mysql_source::ResolvedProfile,
    store: HandleStore,
    pool: Pool,
}

impl std::fmt::Debug for MysqlSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MysqlSink")
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

struct BatchMeta {
    handle: SnapshotHandle,
    digest: String,
    columns: Vec<SinkColumn>,
    key_index: usize,
}

impl BatchMeta {
    fn key(&self) -> &SinkColumn {
        &self.columns[self.key_index]
    }
}

#[derive(Clone, Debug)]
struct LedgerState {
    seq: u64,
    head: String,
    schema_version: u32,
    schema_digest: String,
    schema_json: String,
}

#[derive(Clone, Debug)]
struct BatchRow {
    seq: u64,
    digest: String,
    kind: String,
    rows_affected: u64,
    written: u64,
    deleted: u64,
    transactions: u64,
    schema_version: u32,
}

struct SchemaAudit {
    version: u32,
    classification: &'static str,
    decision: &'static str,
    before_digest: String,
    after_digest: String,
    detail: String,
}

struct TxFail {
    error: PluginError,
    commit: bool,
}

struct ApplyOptions {
    policy: SchemaPolicy,
    rebaseline: bool,
    require_empty: bool,
    retention: Option<u64>,
    fence: Option<TargetFence>,
}

impl TxFail {
    fn rollback(error: PluginError) -> Self {
        Self {
            error,
            commit: false,
        }
    }

    fn commit(error: PluginError) -> Self {
        Self {
            error,
            commit: true,
        }
    }
}

impl From<PluginError> for TxFail {
    fn from(error: PluginError) -> Self {
        Self::rollback(error)
    }
}

enum TxDone {
    Commit(Json),
    Rollback(Json),
}

fn batch_corrupt(detail: &str) -> PluginError {
    PluginError::detail("source_batch_corrupt", Some("/input/batch".into()), detail)
}

fn source_error(error: PluginError) -> PluginError {
    match error.code.as_str() {
        "cdc_cursor_missing" | "invalid_source_handle" => PluginError::detail(
            "source_batch_missing",
            Some("/input/batch".into()),
            "source batch handle was not found",
        ),
        "cdc_cursor_corrupt"
        | "shared_storage_corrupt"
        | "source_object_corrupt"
        | "source_object_size_mismatch"
        | "source_object_count_mismatch"
        | "source_schema_corrupt" => {
            batch_corrupt("source batch manifest or object failed verification")
        }
        "shared_storage_conflict" => at("source_batch_corrupt", "/input/batch"),
        _ => error,
    }
}

fn bytes_param(text: &str) -> Value {
    Value::Bytes(text.as_bytes().to_vec())
}

fn opt_bytes_param(text: Option<&str>) -> Value {
    text.map_or(Value::NULL, bytes_param)
}

fn json_param(value: &Json) -> Result<Value, PluginError> {
    match value {
        Json::Null => Ok(Value::NULL),
        Json::Bool(value) => Ok(Value::Int(i64::from(*value))),
        Json::Number(number) => {
            if let Some(value) = number.as_i64() {
                Ok(Value::Int(value))
            } else if let Some(value) = number.as_u64() {
                Ok(Value::UInt(value))
            } else if let Some(value) = number.as_f64() {
                if !value.is_finite() {
                    return Err(batch_corrupt("source value is not finite"));
                }
                Ok(Value::Double(value))
            } else {
                Err(batch_corrupt("source number is out of range"))
            }
        }
        Json::String(value) => Ok(bytes_param(value)),
        Json::Array(_) | Json::Object(_) => Err(batch_corrupt("source value must be scalar")),
    }
}

fn params(values: Vec<Value>) -> Params {
    Params::Positional(values)
}

fn u64_col(row: &Row, index: usize) -> Result<u64, PluginError> {
    match row.as_ref(index) {
        Some(Value::UInt(value)) => Ok(*value),
        Some(Value::Int(value)) => u64::try_from(*value).map_err(|_| err("sink_ledger_corrupt")),
        Some(Value::Bytes(bytes)) => std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| err("sink_ledger_corrupt")),
        _ => Err(err("sink_ledger_corrupt")),
    }
}

fn u32_col(row: &Row, index: usize) -> Result<u32, PluginError> {
    u32::try_from(u64_col(row, index)?).map_err(|_| err("sink_ledger_corrupt"))
}

fn text_col(row: &Row, index: usize) -> Result<String, PluginError> {
    match row.as_ref(index) {
        Some(Value::Bytes(bytes)) => {
            String::from_utf8(bytes.clone()).map_err(|_| err("sink_ledger_corrupt"))
        }
        _ => Err(err("sink_ledger_corrupt")),
    }
}

async fn query_affected(conn: &mut Conn, sql: &str) -> Result<u64, PluginError> {
    let result = conn.query_iter(sql).await.map_err(mysql_error)?;
    let affected = result.affected_rows();
    result.drop_result().await.map_err(mysql_error)?;
    Ok(affected)
}

fn validate_row(row: &Map<String, Json>, columns: &[SinkColumn]) -> Result<(), PluginError> {
    if row.len() != columns.len() || columns.iter().any(|column| !row.contains_key(&column.name)) {
        return Err(batch_corrupt("row columns do not match the source schema"));
    }
    Ok(())
}

fn validate_change(
    change: &RowChange,
    columns: &[SinkColumn],
    key_name: &str,
    transaction_count: usize,
) -> Result<(), PluginError> {
    if change.before.is_none() && change.after.is_none() {
        return Err(batch_corrupt("row change has no before or after image"));
    }
    if change.tx as usize >= transaction_count {
        return Err(batch_corrupt(
            "row change references an unknown transaction",
        ));
    }
    for image in [&change.before, &change.after].into_iter().flatten() {
        validate_row(image, columns)?;
        if !image.contains_key(key_name) {
            return Err(batch_corrupt("row change is missing the primary key"));
        }
    }
    Ok(())
}

fn key_decimal(row: &Map<String, Json>, key_name: &str) -> Result<String, PluginError> {
    let value = row
        .get(key_name)
        .ok_or_else(|| batch_corrupt("row is missing the primary key"))?;
    match value {
        Json::Number(number) => number
            .as_i64()
            .map(|value| value.to_string())
            .or_else(|| number.as_u64().map(|value| value.to_string()))
            .ok_or_else(|| batch_corrupt("primary key must be an integer")),
        _ => Err(batch_corrupt("primary key must be an integer")),
    }
}

fn source_fits_contract(source: &[SinkColumn], contract: &[SinkColumn]) -> bool {
    if source.len() > contract.len() {
        return false;
    }
    let source_keys: Vec<&str> = source
        .iter()
        .filter(|column| column.primary)
        .map(|column| column.name.as_str())
        .collect();
    let contract_keys: Vec<&str> = contract
        .iter()
        .filter(|column| column.primary)
        .map(|column| column.name.as_str())
        .collect();
    if source_keys != contract_keys {
        return false;
    }
    let mut contract_iter = contract.iter();
    source
        .iter()
        .all(|column| contract_iter.any(|candidate| candidate == column))
}

async fn insert_keys(conn: &mut Conn, keys: &[String]) -> Result<(), PluginError> {
    for chunk in keys.chunks(5000) {
        let marks = vec!["(?)"; chunk.len()].join(",");
        let sql = format!("INSERT INTO `_flowra_sink_keys` (`pk`) VALUES {marks}");
        let values = chunk.iter().map(|key| bytes_param(key)).collect();
        conn.exec_drop(&sql, params(values))
            .await
            .map_err(mysql_error)?;
    }
    Ok(())
}

fn rough_json_bytes(value: &Json) -> usize {
    match value {
        Json::Null => 4,
        Json::Bool(_) => 5,
        Json::Number(_) => 24,
        Json::String(text) => text.len() + 2,
        Json::Array(_) | Json::Object(_) => 24,
    }
}

async fn upsert_rows(
    conn: &mut Conn,
    table_sql: &str,
    columns: &[SinkColumn],
    key_name: &str,
    rows: &[Map<String, Json>],
) -> Result<(), PluginError> {
    if rows.is_empty() {
        return Ok(());
    }
    let columns_per_row = columns.len().max(1);
    let chunk_rows = 5000u64.min((60_000 / columns_per_row as u64).max(1)) as usize;
    let single_marks = format!("({})", vec!["?"; columns_per_row].join(","));
    let names = columns
        .iter()
        .map(|column| format!("`{}`", column.name))
        .collect::<Vec<_>>()
        .join(",");
    let mut updates = columns
        .iter()
        .filter(|column| column.name != key_name)
        .map(|column| format!("`{0}`=VALUES(`{0}`)", column.name))
        .collect::<Vec<_>>();
    if updates.is_empty() {
        updates.push(format!("`{key_name}`=`{key_name}`"));
    }
    let mut start = 0;
    while start < rows.len() {
        let mut end = start;
        let mut values = Vec::new();
        let mut bytes = 0usize;
        while end < rows.len() && end - start < chunk_rows {
            let row = &rows[end];
            let row_bytes = columns
                .iter()
                .map(|column| row.get(&column.name).map_or(8, rough_json_bytes))
                .sum::<usize>();
            if end > start && bytes + row_bytes > 8 * 1024 * 1024 {
                break;
            }
            for column in columns {
                values.push(json_param(
                    row.get(&column.name)
                        .ok_or_else(|| batch_corrupt("row is missing a column"))?,
                )?);
            }
            bytes += row_bytes;
            end += 1;
        }
        let marks = vec![single_marks.as_str(); end - start].join(",");
        let sql = format!(
            "INSERT INTO {table_sql} ({names}) VALUES {marks} ON DUPLICATE KEY UPDATE {}",
            updates.join(",")
        );
        conn.exec_drop(&sql, params(values))
            .await
            .map_err(mysql_error)?;
        start = end;
    }
    Ok(())
}

async fn flush_final_rows(
    conn: &mut Conn,
    table_sql: &str,
    columns: &[SinkColumn],
    key_name: &str,
    rows: &BTreeMap<String, Option<Map<String, Json>>>,
) -> Result<(), PluginError> {
    let key_sql = quote_identifier(key_name)?;
    let deleted_keys: Vec<&String> = rows
        .iter()
        .filter(|(_, after)| after.is_none())
        .map(|(key, _)| key)
        .collect();
    for chunk in deleted_keys.chunks(500) {
        let marks = vec!["?"; chunk.len()].join(",");
        let sql = format!("DELETE FROM {table_sql} WHERE {key_sql} IN ({marks})");
        let values = chunk.iter().map(|key| bytes_param(key)).collect();
        conn.exec_drop(&sql, params(values))
            .await
            .map_err(mysql_error)?;
    }
    let upserts: Vec<Map<String, Json>> = rows.values().filter_map(|after| after.clone()).collect();
    upsert_rows(conn, table_sql, columns, key_name, &upserts).await?;
    Ok(())
}

async fn ensure_ledger(conn: &mut Conn) -> Result<(), PluginError> {
    conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {STATE_TABLE} ( \
         sink_id VARCHAR(191) NOT NULL PRIMARY KEY, \
         seq BIGINT UNSIGNED NOT NULL, \
         head CHAR(32) NOT NULL, \
         schema_version INT UNSIGNED NOT NULL, \
         schema_digest CHAR(64) NOT NULL, \
         schema_json MEDIUMTEXT NOT NULL, \
         updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) \
             ON UPDATE CURRENT_TIMESTAMP(6) \
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    ))
    .await
    .map_err(mysql_error)?;
    conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {BATCH_TABLE} ( \
         sink_id VARCHAR(191) NOT NULL, \
         seq BIGINT UNSIGNED NOT NULL, \
         handle CHAR(32) NOT NULL, \
         parent_handle CHAR(32) NULL, \
         digest CHAR(64) NOT NULL, \
         kind VARCHAR(16) NOT NULL, \
         rows_affected BIGINT UNSIGNED NOT NULL, \
         written BIGINT UNSIGNED NOT NULL, \
         deleted BIGINT UNSIGNED NOT NULL, \
         transactions INT UNSIGNED NOT NULL, \
         schema_version INT UNSIGNED NOT NULL, \
         applied_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), \
         PRIMARY KEY (sink_id, seq), \
         UNIQUE KEY uq_flowra_sink_handle (sink_id, handle) \
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    ))
    .await
    .map_err(mysql_error)?;
    conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {SCHEMA_TABLE} ( \
         sink_id VARCHAR(191) NOT NULL, \
         change_id BIGINT UNSIGNED NOT NULL, \
         version INT UNSIGNED NOT NULL, \
         classification VARCHAR(32) NOT NULL, \
         decision VARCHAR(16) NOT NULL, \
         before_digest CHAR(64) NOT NULL, \
         after_digest CHAR(64) NOT NULL, \
         detail VARCHAR(500) NOT NULL, \
         detected_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), \
         PRIMARY KEY (sink_id, change_id) \
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    ))
    .await
    .map_err(mysql_error)?;
    conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {FENCE_TABLE} ( \
         sink_id VARCHAR(191) NOT NULL PRIMARY KEY, \
         sync_id VARCHAR(64) NOT NULL, \
         generation BIGINT UNSIGNED NOT NULL, \
         attempt BIGINT UNSIGNED NOT NULL, \
         updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) \
             ON UPDATE CURRENT_TIMESTAMP(6) \
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    ))
    .await
    .map_err(mysql_error)?;
    Ok(())
}

// Ledger DDL is shared by every target table in a database. Concurrent first
// applies from different Workers must not race CREATE TABLE IF NOT EXISTS on
// the same data-dictionary entries; serialize only the short DDL check, not
// the per-table apply transaction.
async fn ensure_ledger_serialized(conn: &mut Conn, database: &str) -> Result<(), PluginError> {
    let lock_name = format!(
        "flowra_sink_ledger_{}",
        &sha256_hex(database.as_bytes())[..40]
    );
    let locked: Option<i64> = conn
        .exec_first("SELECT GET_LOCK(?, 5)", (lock_name.as_str(),))
        .await
        .map_err(mysql_error)?;
    if locked != Some(1) {
        return Err(err("lock_timeout"));
    }
    let result = ensure_ledger(conn).await;
    let _ = conn
        .exec_drop("SELECT RELEASE_LOCK(?)", (lock_name.as_str(),))
        .await;
    result
}

fn verify_fence_row(row: &Row, fence: &TargetFence) -> Result<(), PluginError> {
    let owner = text_col(row, 0)?;
    if owner != fence.sync_id {
        return Err(err("sink_fence_owner_mismatch"));
    }
    let generation = u64_col(row, 1)?;
    let attempt = u64_col(row, 2)?;
    if generation != fence.generation || attempt != fence.attempt {
        return Err(err("stale_generation"));
    }
    Ok(())
}

// Advance the durable target fence before opening the batch transaction. A
// lower or foreign token never overwrites it; equality includes idempotent
// retries of the same managed submission.
async fn claim_fence(
    conn: &mut Conn,
    sink_id: &str,
    fence: &TargetFence,
) -> Result<(), PluginError> {
    conn.exec_drop(
        format!(
            "INSERT IGNORE INTO {FENCE_TABLE} \
             (sink_id, sync_id, generation, attempt) VALUES (?,?,?,?)"
        ),
        params(vec![
            bytes_param(sink_id),
            bytes_param(&fence.sync_id),
            Value::UInt(fence.generation),
            Value::UInt(fence.attempt),
        ]),
    )
    .await
    .map_err(mysql_error)?;
    conn.exec_drop(
        format!(
            "UPDATE {FENCE_TABLE} SET generation = ?, attempt = ? \
             WHERE sink_id = ? AND sync_id = ? \
             AND (generation < ? OR (generation = ? AND attempt < ?))"
        ),
        params(vec![
            Value::UInt(fence.generation),
            Value::UInt(fence.attempt),
            bytes_param(sink_id),
            bytes_param(&fence.sync_id),
            Value::UInt(fence.generation),
            Value::UInt(fence.generation),
            Value::UInt(fence.attempt),
        ]),
    )
    .await
    .map_err(mysql_error)?;
    let row = conn
        .exec_first::<Row, _, _>(
            format!("SELECT sync_id, generation, attempt FROM {FENCE_TABLE} WHERE sink_id = ?"),
            (sink_id,),
        )
        .await
        .map_err(mysql_error)?
        .ok_or_else(|| err("sink_fence_corrupt"))?;
    verify_fence_row(&row, fence)
}

async fn load_state(
    conn: &mut Conn,
    sink_id: &str,
    lock: bool,
) -> Result<Option<LedgerState>, PluginError> {
    let sql = "SELECT seq, head, schema_version, schema_digest, schema_json \
               FROM _flowra_sink_state WHERE sink_id = ?";
    let row = conn
        .exec_first::<Row, _, _>(
            if lock {
                format!("{sql} FOR UPDATE")
            } else {
                sql.to_owned()
            },
            (sink_id,),
        )
        .await
        .map_err(mysql_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let state = LedgerState {
        seq: u64_col(&row, 0)?,
        head: text_col(&row, 1)?,
        schema_version: u32_col(&row, 2)?,
        schema_digest: text_col(&row, 3)?,
        schema_json: text_col(&row, 4)?,
    };
    if state.head.len() != 32 {
        return Err(err("sink_ledger_corrupt"));
    }
    Ok(Some(state))
}

async fn load_batch_row(
    conn: &mut Conn,
    sink_id: &str,
    handle: &str,
) -> Result<Option<BatchRow>, PluginError> {
    let row = conn
        .exec_first::<Row, _, _>(
            "SELECT seq, digest, kind, rows_affected, written, deleted, transactions, \
             schema_version FROM _flowra_sink_batches WHERE sink_id = ? AND handle = ?",
            (sink_id, handle),
        )
        .await
        .map_err(mysql_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(BatchRow {
        seq: u64_col(&row, 0)?,
        digest: text_col(&row, 1)?,
        kind: text_col(&row, 2)?,
        rows_affected: u64_col(&row, 3)?,
        written: u64_col(&row, 4)?,
        deleted: u64_col(&row, 5)?,
        transactions: u64_col(&row, 6)?,
        schema_version: u32_col(&row, 7)?,
    }))
}

async fn batch_known(conn: &mut Conn, sink_id: &str, handle: &str) -> Result<bool, PluginError> {
    let found = conn
        .exec_first::<Row, _, _>(
            "SELECT 1 FROM _flowra_sink_batches WHERE sink_id = ? AND handle = ?",
            (sink_id, handle),
        )
        .await
        .map_err(mysql_error)?;
    Ok(found.is_some())
}

async fn insert_schema_row(
    conn: &mut Conn,
    sink_id: &str,
    audit: &SchemaAudit,
) -> Result<u64, PluginError> {
    let row = conn
        .exec_first::<Row, _, _>(
            "SELECT COALESCE(MAX(change_id), 0) + 1 FROM _flowra_sink_schema WHERE sink_id = ?",
            (sink_id,),
        )
        .await
        .map_err(mysql_error)?
        .ok_or_else(|| err("sink_ledger_corrupt"))?;
    let change_id = u64_col(&row, 0)?;
    let detail: String = audit.detail.chars().take(500).collect();
    conn.exec_drop(
        "INSERT INTO _flowra_sink_schema (sink_id, change_id, version, classification, \
         decision, before_digest, after_digest, detail) VALUES (?,?,?,?,?,?,?,?)",
        params(vec![
            bytes_param(sink_id),
            Value::UInt(change_id),
            Value::UInt(u64::from(audit.version)),
            bytes_param(audit.classification),
            bytes_param(audit.decision),
            bytes_param(&audit.before_digest),
            bytes_param(&audit.after_digest),
            bytes_param(&detail),
        ]),
    )
    .await
    .map_err(mysql_error)?;
    Ok(change_id)
}

struct ApplyStats<'a> {
    seq: u64,
    kind: &'a str,
    applied: bool,
    already: bool,
    rows: u64,
    written: u64,
    deleted: u64,
    transactions: u64,
    schema_version: u32,
}

fn result_value(
    handle: &str,
    parent: Option<&str>,
    table: &str,
    stats: &ApplyStats<'_>,
    schema_digest: &str,
) -> Json {
    json!({"sink": {
        "table": table,
        "handle": handle,
        "parent": parent,
        "seq": stats.seq,
        "kind": stats.kind,
        "applied": stats.applied,
        "alreadyApplied": stats.already,
        "rows": stats.rows,
        "written": stats.written,
        "deleted": stats.deleted,
        "transactions": stats.transactions,
        "schemaVersion": stats.schema_version,
        "schemaDigest": schema_digest,
        "output": output(),
    }})
}

impl MysqlSink {
    pub async fn open(profile: flowra_mysql_source::ResolvedProfile) -> Result<Self, PluginError> {
        let store = HandleStore::open(&profile).await?;
        let pool = build_mysql_pool(&profile, 4)?;
        let mut conn = pool.get_conn().await.map_err(mysql_error)?;
        conn.query_drop("SELECT 1").await.map_err(mysql_error)?;
        Ok(Self {
            profile,
            store,
            pool,
        })
    }

    pub fn profile(&self) -> &flowra_mysql_source::ResolvedProfile {
        &self.profile
    }

    pub fn store(&self) -> &HandleStore {
        &self.store
    }

    async fn read_batch_handle(&self, batch: &str) -> Result<BatchMeta, PluginError> {
        let handle = self.store.get_handle(batch).await.map_err(source_error)?;
        if handle.protocol != flowra_mysql_source::PROTOCOL
            || handle.handle != batch
            || !valid_identifier(&handle.table)
            || is_ledger_table(&handle.table)
            || handle.parent.as_deref() == Some(batch)
        {
            return Err(batch_corrupt("source batch manifest identity is invalid"));
        }
        let columns = parse_source_columns(&handle.schema)
            .map_err(|_| batch_corrupt("source batch schema contract is invalid"))?;
        let primary: Vec<usize> = columns
            .iter()
            .enumerate()
            .filter(|(_, column)| column.primary)
            .map(|(index, _)| index)
            .collect();
        let Some(&key_index) = primary.first() else {
            return Err(batch_corrupt("source batch has no primary key"));
        };
        if primary.len() != 1 || columns[key_index].kind != "integer" {
            return Err(batch_corrupt("source batch has an unsupported primary key"));
        }
        let transaction_sum = handle
            .transactions
            .iter()
            .try_fold(0u64, |total, transaction| {
                total.checked_add(transaction.changes)
            })
            .ok_or_else(|| batch_corrupt("source transaction counts overflow"))?;
        if transaction_sum != handle.changes {
            return Err(batch_corrupt(
                "source transaction manifests do not sum to the change count",
            ));
        }
        if handle.parent.is_some() && handle.row_count != 0 {
            return Err(batch_corrupt(
                "incremental source batch unexpectedly contains snapshot rows",
            ));
        }
        let value = serde_json::to_value(&handle)
            .map_err(|_| batch_corrupt("source batch manifest cannot be serialized"))?;
        let digest = canonical_json_sha256_hex(&value)
            .map_err(|_| batch_corrupt("source batch digest failed"))?;
        Ok(BatchMeta {
            handle,
            digest,
            columns,
            key_index,
        })
    }

    async fn decode_object<T: DeserializeOwned>(
        &self,
        kind: ObjectKind,
        reference: &ObjectRef,
    ) -> Result<Vec<T>, PluginError> {
        let bytes = self
            .store
            .read_chunk(kind, reference)
            .await
            .map_err(source_error)?;
        if bytes.len() as u64 != reference.bytes {
            return Err(batch_corrupt(
                "source object size does not match the manifest",
            ));
        }
        let mut output = Vec::new();
        for line in bytes.split(|byte| *byte == b'\n') {
            if line.is_empty() {
                continue;
            }
            let value: T = serde_json::from_slice(line)
                .map_err(|_| batch_corrupt("source object payload is corrupt"))?;
            output.push(value);
        }
        if output.len() as u64 != reference.rows {
            return Err(batch_corrupt(
                "source object row count does not match the manifest",
            ));
        }
        Ok(output)
    }

    pub async fn apply(&self, batch: &str, policy: SchemaPolicy) -> Result<Json, PluginError> {
        self.apply_with_retention(batch, policy, None).await
    }

    pub async fn apply_with_retention(
        &self,
        batch: &str,
        policy: SchemaPolicy,
        ledger_retention_batches: Option<u64>,
    ) -> Result<Json, PluginError> {
        self.apply_with_fence(batch, policy, ledger_retention_batches, None)
            .await
    }

    pub async fn apply_with_fence(
        &self,
        batch: &str,
        policy: SchemaPolicy,
        ledger_retention_batches: Option<u64>,
        fence: Option<&TargetFence>,
    ) -> Result<Json, PluginError> {
        self.apply_guarded(batch, policy, ledger_retention_batches, fence, false)
            .await
    }

    /// Auto-enrolled tables are never reconciled against pre-existing data.
    pub async fn apply_guarded(
        &self,
        batch: &str,
        policy: SchemaPolicy,
        ledger_retention_batches: Option<u64>,
        fence: Option<&TargetFence>,
        require_empty: bool,
    ) -> Result<Json, PluginError> {
        self.apply_inner(
            batch,
            ApplyOptions {
                policy,
                rebaseline: false,
                require_empty,
                retention: ledger_retention_batches,
                fence: fence.cloned(),
            },
        )
        .await
    }

    pub async fn rebase(&self, batch: &str, policy: SchemaPolicy) -> Result<Json, PluginError> {
        self.rebase_with_fence(batch, policy, None).await
    }

    pub async fn rebase_with_fence(
        &self,
        batch: &str,
        policy: SchemaPolicy,
        fence: Option<&TargetFence>,
    ) -> Result<Json, PluginError> {
        self.apply_inner(
            batch,
            ApplyOptions {
                policy,
                rebaseline: true,
                require_empty: false,
                retention: None,
                fence: fence.cloned(),
            },
        )
        .await
    }

    async fn apply_inner(&self, batch: &str, options: ApplyOptions) -> Result<Json, PluginError> {
        let meta = self.read_batch_handle(batch).await?;
        if options.require_empty && (meta.handle.parent.is_some() || options.fence.is_none()) {
            return Err(at("guarded_base_required", "/input/requireEmpty"));
        }
        let mut conn = self.pool.get_conn().await.map_err(mysql_error)?;
        check_version(&mut conn).await?;
        let database = self.profile.mysql.database.clone();
        let table = meta.handle.table.clone();
        if !table_exists(&mut conn, &database, &table).await? {
            return Err(at("target_table_missing", "/config/profile"));
        }
        let sink_id = format!("{database}.{table}");
        let lock_name = format!("flowra_sink_{}", &sha256_hex(sink_id.as_bytes())[..40]);
        let locked: Option<i64> = conn
            .exec_first("SELECT GET_LOCK(?, 5)", (lock_name.as_str(),))
            .await
            .map_err(mysql_error)?;
        if locked != Some(1) {
            return Err(err("lock_timeout"));
        }
        let outcome = self
            .apply_locked(&mut conn, &meta, &sink_id, &database, options)
            .await;
        let settled = match outcome {
            Ok(TxDone::Commit(value)) => conn
                .query_drop("COMMIT")
                .await
                .map_err(mysql_error)
                .map(|()| Ok(value)),
            Ok(TxDone::Rollback(value)) => conn
                .query_drop("ROLLBACK")
                .await
                .map_err(mysql_error)
                .map(|()| Ok(value)),
            Err(fail) => {
                if fail.commit {
                    conn.query_drop("COMMIT")
                        .await
                        .map_err(mysql_error)
                        .map(|()| Err(fail.error))
                } else {
                    let _ = conn.query_drop("ROLLBACK").await;
                    Ok(Err(fail.error))
                }
            }
        };
        // The named target lock must cover the transaction's COMMIT/ROLLBACK.
        let _ = conn
            .exec_drop("SELECT RELEASE_LOCK(?)", (lock_name.as_str(),))
            .await;
        settled.and_then(|outcome| outcome)
    }

    async fn apply_locked(
        &self,
        conn: &mut Conn,
        meta: &BatchMeta,
        sink_id: &str,
        database: &str,
        options: ApplyOptions,
    ) -> Result<TxDone, TxFail> {
        let ApplyOptions {
            policy,
            rebaseline,
            require_empty,
            retention: ledger_retention_batches,
            fence,
        } = options;
        let table = &meta.handle.table;
        let quoted_table = quote_identifier(table)?;
        let table_sql = format!("{}.{quoted_table}", quote_identifier(database)?);
        let initial = introspect(conn, database, table).await?;
        if initial.columns.is_empty() {
            return Err(TxFail::rollback(err("target_schema_unsupported")));
        }
        ensure_ledger_serialized(conn, database).await?;
        if !require_empty && let Some(fence) = &fence {
            claim_fence(conn, sink_id, fence).await?;
        }
        // Different target tables share the per-database ledger tables.
        // READ COMMITTED avoids REPEATABLE READ gap locks between unrelated
        // sink_ids when both transactions initialize their ledger rows; the
        // per-sink GET_LOCK still serializes one table's applies and rebases.
        // Only the guarded baseline needs InnoDB next-key locking. GET_LOCK
        // serializes this sink_id, so avoid locking missing ledger rows under
        // REPEATABLE READ (concurrent enrollments may share the same gap).
        conn.query_drop(if require_empty {
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
        } else {
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
        })
        .await
        .map_err(mysql_error)?;
        conn.query_drop("START TRANSACTION")
            .await
            .map_err(mysql_error)?;
        if let Some(fence) = &fence {
            if require_empty {
                // A rejected first enrollment must not reserve the table.
                claim_fence(conn, sink_id, fence).await?;
            }
            let row = conn
                .exec_first::<Row, _, _>(
                    format!(
                        "SELECT sync_id, generation, attempt FROM {FENCE_TABLE} \
                         WHERE sink_id = ? FOR UPDATE"
                    ),
                    (sink_id,),
                )
                .await
                .map_err(mysql_error)?
                .ok_or_else(|| err("sink_fence_corrupt"))?;
            verify_fence_row(&row, fence)?;
        }

        let state = load_state(conn, sink_id, !require_empty).await?;
        let existing = load_batch_row(conn, sink_id, &meta.handle.handle).await?;
        let handle_id = meta.handle.handle.as_str();
        let parent = meta.handle.parent.as_deref();
        if let Some(existing) = &existing {
            if existing.digest != meta.digest {
                return Err(TxFail::from(PluginError::detail(
                    "source_batch_corrupt",
                    Some("/input/batch".into()),
                    "batch digest does not match the applied ledger entry",
                )));
            }
            if let Some(state) = &state
                && state.head == handle_id
                && existing.seq == state.seq
            {
                return Ok(TxDone::Rollback(result_value(
                    handle_id,
                    parent,
                    table,
                    &ApplyStats {
                        seq: existing.seq,
                        kind: &existing.kind,
                        applied: false,
                        already: true,
                        rows: existing.rows_affected,
                        written: existing.written,
                        deleted: existing.deleted,
                        transactions: existing.transactions,
                        schema_version: existing.schema_version,
                    },
                    &state.schema_digest,
                )));
            }
            return Err(TxFail::from(PluginError::detail(
                "stale_batch",
                Some("/input/batch".into()),
                "batch was already applied before the current ledger head",
            )));
        }
        if require_empty {
            if state.is_some() {
                return Err(TxFail::rollback(at(
                    "target_ledger_exists",
                    "/input/requireEmpty",
                )));
            }
            // Empty primary index -> lock the supremum gap until COMMIT,
            // including inserts racing the read-only preflight.
            if conn
                .query_first::<Row, _>(format!(
                    "SELECT 1 FROM {table_sql} FORCE INDEX (PRIMARY) LIMIT 1 FOR UPDATE"
                ))
                .await
                .map_err(mysql_error)?
                .is_some()
            {
                return Err(TxFail::rollback(at(
                    "target_not_empty",
                    "/input/requireEmpty",
                )));
            }
        }
        let target = introspect(conn, database, table).await?;
        let (next_seq, contract, before_digest) = match &state {
            None => {
                if parent.is_some() {
                    return Err(TxFail::from(at("batch_out_of_order", "/input/batch")));
                }
                (1u64, None, None)
            }
            Some(state) => {
                if rebaseline {
                    if parent.is_some() {
                        return Err(TxFail::from(PluginError::detail(
                            "invalid_batch_handle",
                            Some("/input/batch".into()),
                            "rebase requires a base batch",
                        )));
                    }
                    (
                        state.seq + 1,
                        Some(parse_contract(&state.schema_json)?),
                        Some(state.schema_digest.clone()),
                    )
                } else if parent != Some(state.head.as_str()) {
                    let known = if let Some(parent) = parent {
                        batch_known(conn, sink_id, parent).await?
                    } else {
                        false
                    };
                    let code = if known || parent.is_none() {
                        "stale_batch"
                    } else {
                        "batch_out_of_order"
                    };
                    return Err(TxFail::from(PluginError::detail(
                        code,
                        Some("/input/batch".into()),
                        "batch parent does not equal the current ledger head",
                    )));
                } else {
                    (
                        state.seq + 1,
                        Some(parse_contract(&state.schema_json)?),
                        Some(state.schema_digest.clone()),
                    )
                }
            }
        };
        let base_kind = parent.is_none();
        if contract.is_none() && target.canonical != meta.columns {
            return Err(TxFail::from(PluginError::detail(
                "schema_mismatch",
                Some("/config/profile".into()),
                "target table columns do not match the source schema",
            )));
        }
        let mut next_version = state.as_ref().map_or(1, |state| state.schema_version);
        let mut pending_audit: Option<SchemaAudit> = None;
        let new_contract = match &contract {
            None => {
                pending_audit = Some(SchemaAudit {
                    version: 1,
                    classification: "initial",
                    decision: "applied",
                    before_digest: target.digest.clone(),
                    after_digest: target.digest.clone(),
                    detail: "initial schema contract".into(),
                });
                meta.columns.clone()
            }
            Some(contract) => match classify(contract, &target.columns) {
                None => contract.clone(),
                Some(change) if change.is_additive() && policy == SchemaPolicy::Additive => {
                    next_version += 1;
                    pending_audit = Some(SchemaAudit {
                        version: next_version,
                        classification: "columns_added",
                        decision: "applied",
                        before_digest: before_digest
                            .clone()
                            .unwrap_or_else(|| target.digest.clone()),
                        after_digest: target.digest.clone(),
                        detail: change.detail().to_owned(),
                    });
                    target.canonical.clone()
                }
                Some(change) => {
                    let before = before_digest
                        .clone()
                        .unwrap_or_else(|| target.digest.clone());
                    let previous = conn
                        .exec_first::<Row, _, _>(
                            "SELECT change_id, before_digest, after_digest \
                             FROM _flowra_sink_schema WHERE sink_id = ? \
                             AND decision = 'blocked' ORDER BY change_id DESC LIMIT 1",
                            (sink_id,),
                        )
                        .await
                        .map_err(mysql_error)?;
                    let change_id = if let Some(previous) = previous
                        && text_col(&previous, 1)? == before
                        && text_col(&previous, 2)? == target.digest
                    {
                        u64_col(&previous, 0)?
                    } else {
                        let audit = SchemaAudit {
                            version: next_version,
                            classification: change.code(),
                            decision: "blocked",
                            before_digest: before,
                            after_digest: target.digest.clone(),
                            detail: format!("{}: {}", change.code(), change.detail()),
                        };
                        insert_schema_row(conn, sink_id, &audit).await?
                    };
                    let message = format!(
                        "{}: {} (change {change_id}, policy {})",
                        change.code(),
                        change.detail(),
                        policy.as_str()
                    );
                    return Err(TxFail::commit(PluginError::detail(
                        "schema_change_blocked",
                        Some("/config/profile".into()),
                        message,
                    )));
                }
            },
        };
        let new_contract_digest = digest_columns(&new_contract)?;
        if new_contract_digest != target.digest {
            return Err(TxFail::from(PluginError::detail(
                "schema_mismatch",
                Some("/config/profile".into()),
                "recorded contract does not match the current target table",
            )));
        }
        if !source_fits_contract(&meta.columns, &new_contract) {
            return Err(TxFail::from(PluginError::detail(
                "schema_mismatch",
                Some("/config/profile".into()),
                "source batch columns do not match the current target contract",
            )));
        }
        if let Some(audit) = &pending_audit {
            insert_schema_row(conn, sink_id, audit).await?;
        }

        let key_name = &meta.key().name;
        let key_sql = format!("`{key_name}`");
        let mut written = 0u64;
        let mut deleted = 0u64;
        let mut baseline_rows = 0u64;
        let mut change_rows = 0u64;
        if parent.is_none() {
            let existing = conn
                .query_first::<Row, _>(format!("SELECT EXISTS(SELECT 1 FROM {table_sql} LIMIT 1)"))
                .await
                .map_err(mysql_error)?
                .ok_or_else(|| err("target_catalog_malformed"))?;
            let reconcile = u64_col(&existing, 0)? != 0;
            if require_empty && reconcile {
                return Err(TxFail::rollback(at(
                    "target_not_empty",
                    "/input/requireEmpty",
                )));
            }
            if reconcile {
                conn.query_drop("DROP TEMPORARY TABLE IF EXISTS `_flowra_sink_keys`")
                    .await
                    .map_err(mysql_error)?;
                conn.query_drop(
                    "CREATE TEMPORARY TABLE `_flowra_sink_keys` \
                     (`pk` DECIMAL(20,0) PRIMARY KEY) ENGINE=InnoDB",
                )
                .await
                .map_err(mysql_error)?;
            }
            for shard in &meta.handle.shards {
                for reference in &shard.chunks {
                    let rows: Vec<Map<String, Json>> =
                        self.decode_object(ObjectKind::Snapshot, reference).await?;
                    for row in &rows {
                        validate_row(row, &meta.columns)?;
                    }
                    if reconcile {
                        let keys = rows
                            .iter()
                            .map(|row| key_decimal(row, key_name))
                            .collect::<Result<Vec<_>, _>>()?;
                        insert_keys(conn, &keys).await?;
                    }
                    upsert_rows(conn, &table_sql, &meta.columns, key_name, &rows).await?;
                    baseline_rows += rows.len() as u64;
                    written += rows.len() as u64;
                }
            }
            if baseline_rows != meta.handle.row_count {
                return Err(TxFail::from(batch_corrupt(
                    "snapshot rows do not match the manifest row count",
                )));
            }
            if reconcile {
                let delete_extra = format!(
                    "DELETE t FROM {table_sql} AS t \
                     LEFT JOIN `_flowra_sink_keys` AS k ON t.{key_sql} = k.`pk` \
                     WHERE k.`pk` IS NULL"
                );
                deleted += query_affected(conn, &delete_extra).await?;
                conn.query_drop("DROP TEMPORARY TABLE IF EXISTS `_flowra_sink_keys`")
                    .await
                    .map_err(mysql_error)?;
            }
        }
        let mut pending_tx: Option<usize> = None;
        let mut pending_seen = 0_u64;
        let mut pending_rows: BTreeMap<String, Option<Map<String, Json>>> = BTreeMap::new();
        for reference in &meta.handle.change_chunks {
            let changes: Vec<RowChange> =
                self.decode_object(ObjectKind::LogShard, reference).await?;
            for change in &changes {
                validate_change(
                    change,
                    &meta.columns,
                    key_name,
                    meta.handle.transactions.len(),
                )?;
                let tx = change.tx as usize;
                match pending_tx {
                    None => {
                        pending_tx = Some(tx);
                        pending_seen = 0;
                        pending_rows.clear();
                    }
                    Some(current) if current != tx => {
                        return Err(TxFail::from(batch_corrupt(
                            "row changes are not grouped by transaction",
                        )));
                    }
                    Some(_) => {}
                }
                // Fold both sides in event order. A primary-key update moves
                // a row, and its old key may be re-used in this transaction.
                if let Some(before) = &change.before {
                    if change
                        .after
                        .as_ref()
                        .is_none_or(|after| before[key_name] != after[key_name])
                    {
                        pending_rows.insert(key_decimal(before, key_name)?, None);
                    }
                    deleted += 1;
                }
                if let Some(after) = &change.after {
                    pending_rows.insert(key_decimal(after, key_name)?, Some(after.clone()));
                    written += 1;
                }
                pending_seen += 1;
                change_rows += 1;
                let expected = meta
                    .handle
                    .transactions
                    .get(tx)
                    .map(|transaction| transaction.changes)
                    .ok_or_else(|| batch_corrupt("row change references an unknown transaction"))?;
                if pending_seen == expected {
                    flush_final_rows(conn, &table_sql, &meta.columns, key_name, &pending_rows)
                        .await?;
                    pending_rows.clear();
                    pending_seen = 0;
                    pending_tx = None;
                } else if pending_seen > expected {
                    return Err(TxFail::from(batch_corrupt(
                        "transaction contains more changes than its manifest",
                    )));
                }
            }
        }
        if pending_tx.is_some() {
            return Err(TxFail::from(batch_corrupt(
                "change batch ended in the middle of a transaction",
            )));
        }
        if change_rows != meta.handle.changes {
            return Err(TxFail::from(batch_corrupt(
                "change rows do not match the manifest change count",
            )));
        }
        let rows_affected = baseline_rows + change_rows;
        let transactions = meta.handle.transactions.len() as u64;
        let kind = if base_kind { "base" } else { "incremental" };
        conn.exec_drop(
            "INSERT INTO _flowra_sink_batches (sink_id, seq, handle, parent_handle, digest, \
             kind, rows_affected, written, deleted, transactions, schema_version) \
             VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            params(vec![
                bytes_param(sink_id),
                Value::UInt(next_seq),
                bytes_param(handle_id),
                opt_bytes_param(parent),
                bytes_param(&meta.digest),
                bytes_param(kind),
                Value::UInt(rows_affected),
                Value::UInt(written),
                Value::UInt(deleted),
                Value::UInt(transactions),
                Value::UInt(u64::from(next_version)),
            ]),
        )
        .await
        .map_err(mysql_error)?;
        let schema_json = encode_contract(&new_contract)?;
        if let Some(state) = &state {
            conn.exec_drop(
                "UPDATE _flowra_sink_state SET seq = ?, head = ?, schema_version = ?, \
                 schema_digest = ?, schema_json = ? WHERE sink_id = ?",
                params(vec![
                    Value::UInt(next_seq),
                    bytes_param(handle_id),
                    Value::UInt(u64::from(next_version)),
                    bytes_param(&new_contract_digest),
                    bytes_param(&schema_json),
                    bytes_param(sink_id),
                ]),
            )
            .await
            .map_err(mysql_error)?;
            if state.seq >= next_seq {
                return Err(TxFail::from(err("sink_ledger_corrupt")));
            }
        } else {
            conn.exec_drop(
                "INSERT INTO _flowra_sink_state (sink_id, seq, head, schema_version, \
                 schema_digest, schema_json) VALUES (?,?,?,?,?,?)",
                params(vec![
                    bytes_param(sink_id),
                    Value::UInt(next_seq),
                    bytes_param(handle_id),
                    Value::UInt(u64::from(next_version)),
                    bytes_param(&new_contract_digest),
                    bytes_param(&schema_json),
                ]),
            )
            .await
            .map_err(mysql_error)?;
        }
        if let Some(keep) = if fence.is_some() {
            Some(ledger_retention_batches.filter(|v| *v > 0).unwrap_or(128))
        } else {
            ledger_retention_batches
        } && keep > 0
            && next_seq > keep
        {
            conn.exec_drop(
                "DELETE FROM _flowra_sink_batches WHERE sink_id = ? AND seq <= ?",
                params(vec![bytes_param(sink_id), Value::UInt(next_seq - keep)]),
            )
            .await
            .map_err(mysql_error)?;
            let max_row = conn
                .exec_first::<Row, _, _>(
                    "SELECT COALESCE(MAX(change_id), 0) FROM _flowra_sink_schema \
                     WHERE sink_id = ?",
                    (sink_id,),
                )
                .await
                .map_err(mysql_error)?
                .ok_or_else(|| err("sink_ledger_corrupt"))?;
            let max_change_id = u64_col(&max_row, 0)?;
            let keep_audit = keep.saturating_mul(2).max(1);
            if max_change_id > keep_audit {
                conn.exec_drop(
                    "DELETE FROM _flowra_sink_schema WHERE sink_id = ? AND change_id <= ?",
                    params(vec![
                        bytes_param(sink_id),
                        Value::UInt(max_change_id - keep_audit),
                    ]),
                )
                .await
                .map_err(mysql_error)?;
            }
        }
        Ok(TxDone::Commit(result_value(
            handle_id,
            parent,
            table,
            &ApplyStats {
                seq: next_seq,
                kind,
                applied: true,
                already: false,
                rows: rows_affected,
                written,
                deleted,
                transactions,
                schema_version: next_version,
            },
            &new_contract_digest,
        )))
    }

    pub async fn inspect(&self, batch: &str, policy: SchemaPolicy) -> Result<Json, PluginError> {
        let meta = self.read_batch_handle(batch).await?;
        let mut conn = self.pool.get_conn().await.map_err(mysql_error)?;
        check_version(&mut conn).await?;
        let database = self.profile.mysql.database.clone();
        let table = meta.handle.table.clone();
        let target = introspect(&mut conn, &database, &table).await?;
        let sink_id = format!("{database}.{table}");
        let has_state = table_exists(&mut conn, &database, STATE_TABLE).await?;
        let has_batches = table_exists(&mut conn, &database, BATCH_TABLE).await?;
        let (state, existing) = if has_state {
            let state = load_state(&mut conn, &sink_id, false).await?;
            let existing = if has_batches {
                load_batch_row(&mut conn, &sink_id, &meta.handle.handle).await?
            } else {
                None
            };
            (state, existing)
        } else {
            (None, None)
        };
        let source_digest = digest_columns(&meta.columns)?;
        let contract_digest;
        let schema_version;
        let schema_status;
        let mut classification = Json::Null;
        let mut detail = Json::Null;
        if let Some(state) = &state {
            contract_digest = Json::String(state.schema_digest.clone());
            schema_version = state.schema_version;
            let contract = parse_contract(&state.schema_json)?;
            if contract == target.canonical {
                schema_status = "in_sync";
            } else if let Some(change) = classify(&contract, &target.columns) {
                schema_status = if change.is_additive() {
                    "additive"
                } else {
                    "blocked"
                };
                classification = Json::String(change.code().to_owned());
                detail = Json::String(change.detail().to_owned());
            } else {
                schema_status = "in_sync";
            }
        } else {
            contract_digest = Json::Null;
            schema_version = 0;
            schema_status = if target.canonical == meta.columns {
                "uninitialized"
            } else {
                "mismatch"
            };
        }
        let head = state.as_ref().map(|state| state.head.as_str());
        let batch_status = if state.is_none() {
            if meta.handle.parent.is_none() {
                "next"
            } else {
                "out_of_order"
            }
        } else if head == Some(meta.handle.handle.as_str()) {
            "already_applied"
        } else if existing.is_some() {
            "stale"
        } else if meta.handle.parent.as_deref() == head {
            "next"
        } else if meta.handle.parent.is_none() {
            "stale"
        } else if let Some(parent) = meta.handle.parent.as_deref()
            && batch_known(&mut conn, &sink_id, parent).await?
        {
            "stale"
        } else {
            "out_of_order"
        };
        let ledger = state.as_ref().map_or(
            Json::Null,
            |state| json!({"seq": state.seq, "head": state.head}),
        );
        Ok(json!({"sink": {
            "table": table,
            "batch": meta.handle.handle,
            "schemaStatus": schema_status,
            "schemaClassification": classification,
            "schemaDetail": detail,
            "schemaVersion": schema_version,
            "schemaDigest": target.digest,
            "contractDigest": contract_digest,
            "sourceSchemaDigest": source_digest,
            "schemaPolicy": policy.as_str(),
            "batchStatus": batch_status,
            "ledger": ledger,
            "output": output(),
        }}))
    }

    pub async fn test(&self, table: Option<&str>) -> Result<Json, PluginError> {
        if let Some(table) = table {
            quote_identifier(table)?;
        }
        let mut conn = self.pool.get_conn().await.map_err(mysql_error)?;
        check_version(&mut conn).await?;
        let info = conn
            .query_first::<Row, _>("SELECT VERSION(), DATABASE()")
            .await
            .map_err(mysql_error)?
            .ok_or_else(|| err("target_catalog_malformed"))?;
        let server_version = text_col(&info, 0)?;
        let database = text_col(&info, 1)?;
        let mut exists = false;
        let mut columns = Json::Array(Vec::new());
        let mut has_rows = false;
        let mut ledger = Json::Null;
        if let Some(table) = table {
            exists = table_exists(&mut conn, &database, table).await?;
            if exists {
                let target = introspect(&mut conn, &database, table).await?;
                columns = Json::Array(
                    target
                        .columns
                        .iter()
                        .map(|column| {
                            json!({
                                "name": column.base.name,
                                "type": column.base.kind,
                                "native": column.base.native,
                                "nullable": column.base.nullable,
                                "primary": column.base.primary,
                            })
                        })
                        .collect(),
                );
                let quoted = quote_identifier(table)?;
                let row = conn
                    .query_first::<Row, _>(format!("SELECT EXISTS(SELECT 1 FROM {quoted} LIMIT 1)"))
                    .await
                    .map_err(mysql_error)?
                    .ok_or_else(|| err("target_catalog_malformed"))?;
                has_rows = u64_col(&row, 0)? != 0;
                if table_exists(&mut conn, &database, STATE_TABLE).await? {
                    let state =
                        load_state(&mut conn, &format!("{database}.{table}"), false).await?;
                    if let Some(state) = state {
                        ledger = json!({
                            "seq": state.seq,
                            "head": state.head,
                            "schemaVersion": state.schema_version,
                            "schemaDigest": state.schema_digest,
                        });
                    }
                }
            }
        }
        Ok(json!({"sink": {
            "connected": true,
            "requireEmptyVersion": 1, "stageVersion":1,
            "serverVersion": server_version,
            "database": database,
            "table": table,
            "tableExists": exists,
            "columns": columns,
            "hasExistingRows": has_rows,
            "ledger": ledger,
            "output": output(),
        }}))
    }
}

/// Load a profile by name for direct-library callers and the native binary.
pub fn open_profile(name: &str) -> Result<flowra_mysql_source::ResolvedProfile, PluginError> {
    load_profile(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_parameters_keep_null_exact_decimals_and_integer_ranges() {
        assert_eq!(json_param(&Json::Null).unwrap(), Value::NULL);
        assert_eq!(
            json_param(&json!("12345678901234567890.12")).unwrap(),
            bytes_param("12345678901234567890.12")
        );
        assert_eq!(json_param(&json!(-1)).unwrap(), Value::Int(-1));
        assert_eq!(json_param(&json!(u64::MAX)).unwrap(), Value::UInt(u64::MAX));
        assert_eq!(json_param(&json!(true)).unwrap(), Value::Int(1));
        assert!(json_param(&json!([1])).is_err());
    }

    #[test]
    fn key_decimal_supports_signed_and_unsigned_integer_keys() {
        let mut row = Map::new();
        row.insert("id".into(), json!(-42));
        assert_eq!(key_decimal(&row, "id").unwrap(), "-42");
        row.insert("id".into(), json!(u64::MAX));
        assert_eq!(key_decimal(&row, "id").unwrap(), u64::MAX.to_string());
        row.insert("id".into(), json!("bad"));
        assert_eq!(
            key_decimal(&row, "id").unwrap_err().code,
            "source_batch_corrupt"
        );
    }
}
