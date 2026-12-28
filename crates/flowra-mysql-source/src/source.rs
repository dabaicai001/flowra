//! High-level connector operations: discover, bounded preview, consistent
//! sharded snapshot and incremental CDC batches.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use flowra_plugin_sdk::PluginError;
use flowra_store::{ObjectKind, canonical_json_sha256_hex};
use mysql_async::prelude::*;
use mysql_async::{Conn, IsolationLevel, Params, Pool, Row, TxOpts};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value as Json, json};

use crate::binlog::{self, BinlogPosition, RowChange, build_pool, get_position, mysql_error};
use crate::limits::Limits;
use crate::profile::ResolvedProfile;
use crate::schema::{Pk, Preflight, TableSchema, columns_sql, describe, preflight, quote_table};
use crate::state::{
    ChangeStats, HandleKind, HandleStore, ObjectRef, ShardManifest, SnapshotHandle,
};
use crate::value::{encode_snapshot_row, row_key};
use crate::{PROTOCOL, bounded_message, err};

mod ranges;

#[derive(Clone, Debug)]
pub struct SnapshotResult {
    pub handle: SnapshotHandle,
    pub result: Json,
}

pub struct Connector {
    profile: ResolvedProfile,
    store: HandleStore,
    pool: Pool,
}

impl Connector {
    pub async fn open(profile: ResolvedProfile) -> Result<Self, PluginError> {
        let store = HandleStore::open(&profile).await?;
        // Up to 64 parallel snapshot readers plus control/lock connections.
        let pool = build_pool(&profile, 80)?;
        let mut conn = pool.get_conn().await.map_err(mysql_error)?;
        conn.query_drop("SELECT 1").await.map_err(mysql_error)?;
        Ok(Self {
            profile,
            store,
            pool,
        })
    }

    pub fn profile(&self) -> &ResolvedProfile {
        &self.profile
    }

    pub fn store(&self) -> &HandleStore {
        &self.store
    }

    async fn connection(&self) -> Result<Conn, PluginError> {
        self.pool.get_conn().await.map_err(mysql_error)
    }

    /// `discover` without a table lists base tables (bounded preview pages).
    /// With a table it validates the source, returns schema/preflight and,
    /// for an incremental cursor, the durable resume position and retention
    /// check without consuming or advancing it.
    pub async fn discover(
        &self,
        table: Option<&str>,
        cdc: Option<&str>,
        limits: &Limits,
    ) -> Result<Json, PluginError> {
        self.discover_catalog(table, cdc, limits, false).await
    }

    pub async fn discover_catalog(
        &self,
        table: Option<&str>,
        cdc: Option<&str>,
        limits: &Limits,
        group: bool,
    ) -> Result<Json, PluginError> {
        limits.validate()?;
        let mut conn = self.connection().await?;
        let info = preflight(
            &mut conn,
            limits,
            cdc.is_some_and(|value| !value.is_empty()),
        )
        .await?;
        let preflight_json = preflight_json(&info);
        let Some(table) = table.filter(|table| !table.is_empty()) else {
            if cdc.is_some_and(|value| !value.is_empty()) {
                return Err(PluginError::at("table_required", "/config/table"));
            }
            // Keep the interactive preview unchanged. A wildcard group needs
            // one complete, bounded catalog read plus one overflow sentinel.
            let (query, limit) = if group {
                (
                    "SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES \
                  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' \
                  AND BINARY LEFT(TABLE_NAME,13) <> '_flowra_sink_' \
                  ORDER BY BINARY TABLE_NAME LIMIT 33",
                    32,
                )
            } else {
                (
                    "SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' \
                     ORDER BY BINARY TABLE_NAME LIMIT 21",
                    20,
                )
            };
            let mut rows = conn.query_iter(query).await.map_err(mysql_error)?;
            let mut items = Vec::new();
            while let Some(row) = rows.next().await.map_err(mysql_error)? {
                let name: String = row.get(0).ok_or_else(|| err("invalid_catalog_row"))?;
                let engine: Option<String> = row.get(1);
                items.push(json!({"table": name, "engine": engine.unwrap_or_default()}));
            }
            let next = if items.len() > limit {
                items.truncate(limit);
                items
                    .last()
                    .and_then(|item| item["table"].as_str())
                    .map(str::to_owned)
            } else {
                None
            };
            let mut result = json!({
                "schema": [
                    {"name": "table", "type": "string"},
                    {"name": "engine", "type": "string"}
                ],
                "records": if group { &items[..0] } else { &items[..] },
                "tables": items.iter().filter_map(|item| item["table"].as_str()).collect::<Vec<_>>(),
                "next": next,
                "preflight": preflight_json,
            });
            if group {
                result["groupVersion"] = json!(1);
            }
            return Ok(result);
        };
        let schema = describe(
            &mut conn,
            &self.profile.mysql.database,
            table,
            cdc.is_some_and(|value| !value.is_empty()),
        )
        .await?;
        let mut result = json!({
            "schema": schema.schema_json(),
            "schemaDigest": schema.digest,
            "rangeVersion": 1, "stageVersion":1,
            "preflight": preflight_json,
        });
        if let Some(cursor) = cdc.filter(|value| !value.is_empty() && *value != "start") {
            let handle = self.store.get_handle(cursor).await?;
            if handle.database != schema.database || handle.table != schema.table {
                return Err(err("cdc_cursor_mismatch"));
            }
            if handle.schema_digest != schema.digest {
                return Err(PluginError::detail(
                    "schema_changed",
                    None,
                    "source table schema differs from the cursor handle",
                ));
            }
            let high = {
                let mut control = self.connection().await?;
                get_position(&mut control).await?
            };
            binlog::log_ranges(&mut conn, &handle.position, &high, limits.max_binlog_files)
                .await
                .map_err(|error| {
                    if error.code == "binlog_gap" {
                        PluginError::detail(
                            "binlog_gap",
                            None,
                            "retained binlog no longer covers the cursor; do not skip to the latest position",
                        )
                    } else {
                        error
                    }
                })?;
            result["resume"] = json!(handle.position);
        }
        Ok(result)
    }

    /// Bounded read-only preview. `after`/`offset` is an exclusive primary-key
    /// cursor and `next` carries the last returned key for the host pager.
    pub async fn preview(
        &self,
        table: &str,
        limit: u64,
        after: Option<&str>,
        limits: &Limits,
    ) -> Result<Json, PluginError> {
        if !(1..=20).contains(&limit) {
            return Err(PluginError::at("invalid_preview_limit", "/input/limit"));
        }
        let mut conn = self.connection().await?;
        preflight(&mut conn, limits, false).await?;
        let schema = describe(&mut conn, &self.profile.mysql.database, table, false).await?;
        let after_value = after
            .map(|after| parse_pk_text(after, schema.key.unsigned))
            .transpose()?;
        let quoted = quote_table(&schema.database, &schema.table)?;
        let (sql, params) = match after_value {
            Some(key) => (
                format!(
                    "SELECT {} FROM {quoted} WHERE `{}` > ? ORDER BY `{}` LIMIT {}",
                    columns_sql(&schema.columns),
                    schema.key.name,
                    schema.key.name,
                    limit + 1
                ),
                vec![key.to_mysql()],
            ),
            None => (
                format!(
                    "SELECT {} FROM {quoted} ORDER BY `{}` LIMIT {}",
                    columns_sql(&schema.columns),
                    schema.key.name,
                    limit + 1
                ),
                Vec::new(),
            ),
        };
        let mut rows = conn
            .exec_iter(sql, Params::Positional(params))
            .await
            .map_err(mysql_error)?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().await.map_err(mysql_error)? {
            records.push(encode_snapshot_row(&row, &schema.columns)?);
        }
        let more = records.len() as u64 > limit;
        records.truncate(limit as usize);
        let next = if more {
            records
                .last()
                .map(|record| row_key(record, &schema.key))
                .transpose()?
                .map(pk_text)
        } else {
            None
        };
        Ok(json!({
            "records": records,
            "done": !more,
            "next": next,
        }))
    }

    /// Execute one `snapshot` operation from the trusted native protocol.
    ///
    /// * `cdc = None` — pure consistent snapshot, handle position is the
    ///   snapshot low point;
    /// * `cdc = Some("start")` — consistent snapshot at `low` plus every
    ///   committed transaction in `(low, high]`, returning a `cdc` handle;
    /// * `cdc = Some(handle)` — next incremental batch strictly continuing
    ///   from the parent handle's committed position.
    pub async fn snapshot(
        &self,
        table: &str,
        snapshot_id: &str,
        cdc: Option<&str>,
        limits: &Limits,
    ) -> Result<SnapshotResult, PluginError> {
        limits.validate()?;
        if snapshot_id.is_empty() || snapshot_id.len() > 64 {
            return Err(PluginError::at("invalid_snapshot_id", "/input/snapshotId"));
        }
        match cdc {
            None => {
                let draft = self.read_snapshot(table, limits, false).await?;
                let handle = self
                    .store
                    .put_handle(SnapshotHandle {
                        protocol: PROTOCOL.into(),
                        kind: HandleKind::Snapshot,
                        handle: String::new(),
                        snapshot_id: snapshot_id.into(),
                        parent: None,
                        database: draft.schema.database.clone(),
                        table: draft.schema.table.clone(),
                        server_uuid: draft.preflight.server_uuid.clone(),
                        schema_digest: draft.schema.digest.clone(),
                        plan_digest: draft.plan_digest.clone(),
                        schema: draft.schema.schema_json(),
                        cuts: draft.cuts.clone(),
                        low: draft.low.clone(),
                        position: draft.low.clone(),
                        row_count: draft.row_count,
                        shard_count: draft.shard_count,
                        shards: draft.shards,
                        change_chunks: Vec::new(),
                        transactions: Vec::new(),
                        changes: 0,
                        merged: None,
                        ddl: Vec::new(),
                    })
                    .await?;
                let result = snapshot_result(&handle, true);
                Ok(SnapshotResult { handle, result })
            }
            Some("start") => {
                let draft = self.read_snapshot(table, limits, true).await?;
                let high = {
                    let mut control = self.connection().await?;
                    get_position(&mut control).await?
                };
                let batch = binlog::replay(
                    &self.store,
                    &self.profile,
                    &draft.schema,
                    limits,
                    &draft.low,
                    &high,
                    &self.pool,
                )
                .await?;
                let position = batch.position.clone().unwrap_or_else(|| high.clone());
                let merged = ChangeStats {
                    transactions: batch.transactions.len() as u64,
                    changes: batch.changes,
                };
                let handle = self
                    .store
                    .put_handle(SnapshotHandle {
                        protocol: PROTOCOL.into(),
                        kind: HandleKind::Cdc,
                        handle: String::new(),
                        snapshot_id: snapshot_id.into(),
                        parent: None,
                        database: draft.schema.database.clone(),
                        table: draft.schema.table.clone(),
                        server_uuid: draft.preflight.server_uuid.clone(),
                        schema_digest: draft.schema.digest.clone(),
                        plan_digest: draft.plan_digest.clone(),
                        schema: draft.schema.schema_json(),
                        cuts: draft.cuts.clone(),
                        low: draft.low.clone(),
                        position,
                        row_count: draft.row_count,
                        shard_count: draft.shard_count,
                        shards: draft.shards,
                        change_chunks: batch.chunks,
                        transactions: batch.transactions,
                        changes: batch.changes,
                        merged: Some(merged),
                        ddl: batch.ddl,
                    })
                    .await?;
                let result = snapshot_result(&handle, true);
                Ok(SnapshotResult { handle, result })
            }
            Some(parent_handle) => {
                let parent = self.store.get_handle(parent_handle).await?;
                let database = &self.profile.mysql.database;
                if parent.database != *database || parent.table != table {
                    return Err(err("cdc_cursor_mismatch"));
                }
                if parent.snapshot_id != snapshot_id {
                    return Err(PluginError::at("cdc_cursor_mismatch", "/config/cdc"));
                }
                let mut conn = self.connection().await?;
                let pre = preflight(&mut conn, limits, true).await?;
                if pre.server_uuid != parent.server_uuid {
                    return Err(PluginError::detail(
                        "source_identity_mismatch",
                        None,
                        "binlog resume handle belongs to a different source server",
                    ));
                }
                let schema = describe(&mut conn, database, table, true).await?;
                if schema.digest != parent.schema_digest {
                    return Err(PluginError::detail(
                        "schema_changed",
                        None,
                        "source table schema differs from the cursor handle",
                    ));
                }
                let high = get_position(&mut conn).await?;
                let batch = binlog::replay(
                    &self.store,
                    &self.profile,
                    &schema,
                    limits,
                    &parent.position,
                    &high,
                    &self.pool,
                )
                .await?;
                let position = batch.position.clone().unwrap_or_else(|| high.clone());
                if self.store.managed()
                    && position == parent.position
                    && batch.changes == 0
                    && batch.transactions.is_empty()
                    && batch.chunks.is_empty()
                    && batch.ddl.is_empty()
                {
                    let result = json!({"snapshot":{"idle":true,"parent":parent.handle,"snapshotId":snapshot_id,"position":position,"table":table,"changes":0,"transactions":0,"ddlEvents":0,
                        "sourceObservation":{"windowBytes":batch.window_bytes,"remainingBytes":batch.remaining_bytes}}});
                    return Ok(SnapshotResult {
                        handle: parent,
                        result,
                    });
                }
                let handle = self
                    .store
                    .put_handle(SnapshotHandle {
                        protocol: PROTOCOL.into(),
                        kind: HandleKind::Cdc,
                        handle: String::new(),
                        snapshot_id: snapshot_id.into(),
                        parent: Some(parent.handle.clone()),
                        database: schema.database.clone(),
                        table: schema.table.clone(),
                        server_uuid: pre.server_uuid,
                        schema_digest: schema.digest.clone(),
                        plan_digest: parent.plan_digest.clone(),
                        schema: schema.schema_json(),
                        cuts: parent.cuts.clone(),
                        low: parent.low.clone(),
                        position,
                        row_count: 0,
                        shard_count: parent.shard_count,
                        shards: Vec::new(),
                        change_chunks: batch.chunks,
                        transactions: batch.transactions,
                        changes: batch.changes,
                        merged: None,
                        ddl: batch.ddl,
                    })
                    .await?;
                let mut result = snapshot_result(&handle, false);
                result["snapshot"]["sourceObservation"] = json!({
                    "lastCommitUs":batch.source_commit_us,
                    "windowBytes":batch.window_bytes,
                    "remainingBytes":batch.remaining_bytes,
                });
                Ok(SnapshotResult { handle, result })
            }
        }
    }

    async fn read_snapshot(
        &self,
        table: &str,
        limits: &Limits,
        need_binlog: bool,
    ) -> Result<Draft, PluginError> {
        let database = self.profile.mysql.database.clone();
        let mut lock_conn = self.connection().await?;
        let preflight = preflight(&mut lock_conn, limits, need_binlog).await?;
        let schema = describe(&mut lock_conn, &database, table, need_binlog).await?;
        let quoted = quote_table(&database, table)?;
        let cuts = plan_cuts(&mut lock_conn, &quoted, &schema, limits).await?;
        let shard_count = cuts.len() as u64 + 1;

        // Establish one common MVCC snapshot across all reader connections:
        // FLUSH TABLES WITH READ LOCK prevents commits only while each reader
        // opens its consistent snapshot transaction, then writes resume.
        snapshot_lock(&mut lock_conn).await?;
        let low_result = get_position(&mut lock_conn).await;
        let low = match low_result {
            Ok(low) => low,
            Err(error) => {
                let _ = lock_conn.query_drop("UNLOCK TABLES").await;
                return Err(error);
            }
        };
        let reader_count = (limits.parallelism as usize)
            .min(shard_count as usize)
            .max(1);
        let mut readers = Vec::with_capacity(reader_count);
        let mut open_error = None;
        for _ in 0..reader_count {
            match self.connection().await {
                Ok(mut reader) => {
                    let started = async {
                        reader
                            .query_drop("SET SESSION time_zone = '+00:00'")
                            .await
                            .map_err(mysql_error)?;
                        reader
                            .query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                            .await
                            .map_err(mysql_error)?;
                        reader
                            .query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
                            .await
                            .map_err(mysql_error)?;
                        Ok::<_, PluginError>(reader)
                    }
                    .await;
                    match started {
                        Ok(reader) => readers.push(reader),
                        Err(error) => {
                            open_error = Some(error);
                            break;
                        }
                    }
                }
                Err(error) => {
                    open_error = Some(error);
                    break;
                }
            }
        }
        let unlock = lock_conn.query_drop("UNLOCK TABLES").await;
        if let Err(error) = unlock {
            return Err(mysql_error(error));
        }
        if let Some(error) = open_error {
            return Err(error);
        }
        drop(lock_conn);

        let next_shard = Arc::new(AtomicUsize::new(0));
        let total_rows = Arc::new(AtomicU64::new(0));
        let total_bytes = Arc::new(AtomicU64::new(0));
        let mut tasks = tokio::task::JoinSet::new();
        for mut reader in readers {
            let schema = schema.clone();
            let quoted = quoted.clone();
            let cuts = cuts.clone();
            let next_shard = next_shard.clone();
            let total_rows = total_rows.clone();
            let total_bytes = total_bytes.clone();
            let limits = limits.clone();
            let store = self.store.clone();
            tasks.spawn(async move {
                let mut produced = Vec::new();
                loop {
                    let index = next_shard.fetch_add(1, Ordering::SeqCst);
                    if index as u64 >= shard_count {
                        break;
                    }
                    let manifest = read_shard(
                        &mut reader,
                        &store,
                        &quoted,
                        &schema,
                        &cuts,
                        index as u32,
                        &limits,
                        &total_rows,
                        &total_bytes,
                    )
                    .await?;
                    produced.push(manifest);
                }
                let _ = reader.query_drop("ROLLBACK").await;
                Ok::<_, PluginError>(produced)
            });
        }
        let mut shards = Vec::with_capacity(shard_count as usize);
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(mut produced)) => shards.append(&mut produced),
                Ok(Err(error)) => {
                    tasks.abort_all();
                    return Err(error);
                }
                Err(_) => {
                    tasks.abort_all();
                    return Err(err("snapshot_worker_failed"));
                }
            }
        }
        shards.sort_by_key(|shard| shard.index);
        if shards.len() as u64 != shard_count {
            return Err(err("snapshot_incomplete"));
        }
        let chunks: usize = shards.iter().map(|shard| shard.chunks.len()).sum();
        if chunks > limits.max_manifest_objects {
            return Err(err("manifest_object_limit_exceeded"));
        }
        let row_count: u64 = shards.iter().map(|shard| shard.rows).sum();
        let plan_json = json!({
            "version": 1,
            "database": schema.database,
            "table": schema.table,
            "key": schema.key.name,
            "schemaDigest": schema.digest,
            "shardRows": limits.shard_rows,
            "cuts": cuts,
        });
        let plan_digest = canonical_json_sha256_hex(&plan_json).map_err(|error| {
            PluginError::detail("plan_digest_failed", None, bounded_message(error))
        })?;
        Ok(Draft {
            schema,
            preflight,
            cuts,
            plan_digest,
            shards,
            row_count,
            shard_count,
            low,
        })
    }

    /// Read back all baseline row chunks referenced by a handle. Used by
    /// tests/verification and downstream consumers; every object is verified
    /// by the object store on `get`.
    pub async fn snapshot_rows(
        &self,
        handle: &SnapshotHandle,
    ) -> Result<Vec<Map<String, Json>>, PluginError> {
        let mut rows = Vec::new();
        for shard in &handle.shards {
            rows.extend(
                decode_lines::<Map<String, Json>>(&self.store, ObjectKind::Snapshot, &shard.chunks)
                    .await?,
            );
        }
        Ok(rows)
    }

    pub async fn change_rows(
        &self,
        handle: &SnapshotHandle,
    ) -> Result<Vec<RowChange>, PluginError> {
        decode_lines::<RowChange>(&self.store, ObjectKind::LogShard, &handle.change_chunks).await
    }
}

struct Draft {
    schema: TableSchema,
    preflight: Preflight,
    cuts: Vec<Pk>,
    plan_digest: String,
    shards: Vec<ShardManifest>,
    row_count: u64,
    shard_count: u64,
    low: BinlogPosition,
}

fn parse_pk_text(value: &str, unsigned: bool) -> Result<Pk, PluginError> {
    if unsigned {
        value
            .parse::<u64>()
            .map(Pk::Unsigned)
            .map_err(|_| PluginError::at("invalid_cursor", "/input/after"))
    } else {
        value
            .parse::<i64>()
            .map(Pk::Signed)
            .map_err(|_| PluginError::at("invalid_cursor", "/input/after"))
    }
}

fn pk_text(key: Pk) -> String {
    match key {
        Pk::Signed(value) => value.to_string(),
        Pk::Unsigned(value) => value.to_string(),
    }
}

fn preflight_json(info: &Preflight) -> Json {
    json!({
        "server": info.server_uuid,
        "version": info.version,
        "rowImage": info.row_image,
        "rowMetadata": info.row_metadata,
        "checksum": info.checksum,
        "lowerCaseTableNames": info.lower_case_table_names,
        "retentionSeconds": info.retention_seconds,
        "gtidMode": info.gtid_mode,
    })
}

pub(crate) fn snapshot_result(handle: &SnapshotHandle, include_base: bool) -> Json {
    let mut snapshot = json!({
        "snapshotId": handle.snapshot_id,
        "handle": handle.handle,
        "parent": handle.parent,
        "planDigest": handle.plan_digest,
        "schemaDigest": handle.schema_digest,
        "table": handle.table,
        "shardCount": handle.shard_count,
        "rowCount": handle.row_count,
        "position": handle.position,
        "transactions": handle.transactions.len(),
        "changes": handle.changes,
        "low": handle.low,
        "high": handle.position,
        "ddlEvents": handle.ddl.len(),
    });
    if include_base {
        let merged = handle.merged.clone().unwrap_or_default();
        snapshot["base"] = json!({
            "rowCount": handle.row_count,
            "low": handle.low,
            "high": handle.position,
            "merged": {
                "transactions": merged.transactions,
                "changes": merged.changes,
                "position": handle.position,
            },
        });
    }
    json!({"snapshot": snapshot})
}

async fn snapshot_lock(conn: &mut Conn) -> Result<(), PluginError> {
    conn.query_drop("FLUSH TABLES WITH READ LOCK").await.map_err(|error|match error{
        mysql_async::Error::Server(ref s) if s.code==1205=> PluginError::detail("snapshot_lock_timeout",None,"MySQL 1205: inspect previous readers and long transactions before retrying the original snapshot"),
        e=>mysql_error(e)
    })
}

/// Probe at most one boundary per reader, then stream the remaining keys
/// in one query. Both phases share a repeatable-read planning view.
async fn plan_cuts(
    conn: &mut Conn,
    quoted_table: &str,
    schema: &TableSchema,
    limits: &Limits,
) -> Result<Vec<Pk>, PluginError> {
    let key = format!("`{}`", schema.key.name);
    let select = format!("SELECT {key} FROM {quoted_table}");
    let order = format!("ORDER BY {key} LIMIT ?, 1");
    let next = format!("{select} WHERE {key} >= ? {order}");
    let mut options = TxOpts::default();
    options
        .with_isolation_level(IsolationLevel::RepeatableRead)
        .with_readonly(true);
    let mut tx = conn.start_transaction(options).await.map_err(mysql_error)?;
    let mut boundary = tx
        .exec_first::<Row, _, _>(format!("{select} {order}"), (limits.shard_rows,))
        .await
        .map_err(mysql_error)?;
    let mut cuts = Vec::new();
    let mut push_cut = |row: Row| -> Result<Pk, PluginError> {
        if cuts.len() + 1 >= limits.max_shards as usize {
            return Err(PluginError::detail(
                "too_many_shards",
                Some("/config/max_shards".into()),
                "primary-key plan exceeds max_shards * shard_rows; raise the configured bounds or shard_rows",
            ));
        }
        let value = row.as_ref(0).ok_or_else(|| err("invalid_primary_key"))?;
        let cut = Pk::from_mysql(value, schema.key.unsigned)?;
        if cuts.last().is_some_and(|previous| *previous >= cut) {
            return Err(err("snapshot_order_violation"));
        }
        cuts.push(cut);
        Ok(cut)
    };
    for probe in 1..=limits.parallelism {
        let Some(row) = boundary else { break };
        let cut = push_cut(row)?;
        if probe == limits.parallelism {
            // Exclude the last cut: it already accounts for the first row
            // of this shard. Every Nth subsequent key starts the next shard.
            let mut rows = tx
                .exec_iter(
                    format!("{select} WHERE {key} > ? ORDER BY {key}"),
                    (cut.to_mysql(),),
                )
                .await
                .map_err(mysql_error)?;
            let mut remaining = limits.shard_rows;
            while let Some(row) = rows.next().await.map_err(mysql_error)? {
                remaining -= 1;
                if remaining == 0 {
                    push_cut(row)?;
                    remaining = limits.shard_rows;
                }
            }
            break;
        }
        boundary = tx
            .exec_first::<Row, _, _>(next.as_str(), (cut.to_mysql(), limits.shard_rows))
            .await
            .map_err(mysql_error)?;
    }
    tx.rollback().await.map_err(mysql_error)?;
    Ok(cuts)
}

async fn flush_row_chunk(
    store: &HandleStore,
    buffer: &mut Vec<u8>,
    chunk_rows: &mut u64,
    chunks: &mut Vec<ObjectRef>,
    limits: &Limits,
    force: bool,
) -> Result<(), PluginError> {
    if buffer.is_empty() || (!force && buffer.len() < limits.batch_bytes) {
        return Ok(());
    }
    if chunks.len() >= limits.max_manifest_objects {
        return Err(err("manifest_object_limit_exceeded"));
    }
    let mut reference = store.put_object(ObjectKind::Snapshot, buffer).await?;
    reference.rows = *chunk_rows;
    chunks.push(reference);
    buffer.clear();
    *chunk_rows = 0;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn read_shard(
    conn: &mut impl Queryable,
    store: &HandleStore,
    quoted_table: &str,
    schema: &TableSchema,
    cuts: &[Pk],
    index: u32,
    limits: &Limits,
    total_rows: &AtomicU64,
    total_bytes: &AtomicU64,
) -> Result<ShardManifest, PluginError> {
    let start = if index == 0 {
        None
    } else {
        cuts.get(index as usize - 1).copied()
    };
    let end = cuts.get(index as usize).copied();
    let key_sql = format!("`{}`", schema.key.name);
    let select = format!(
        "SELECT {} FROM {quoted_table}",
        columns_sql(&schema.columns)
    );
    // Keep the MVCC transaction, but bound each server result. A killed client
    // no longer leaves MySQL streaming the rest of a multi-GiB shard.
    let mut page_rows = if schema.columns.iter().any(|c| c.native.ends_with("text")) {
        32u64
    } else {
        1024
    };
    let mut chunks = Vec::new();
    let mut buffer = Vec::new();
    let mut line = Vec::new();
    let mut chunk_rows = 0_u64;
    let mut rows_in_shard = 0_u64;
    let mut bytes_in_shard = 0_u64;
    let mut first_key = None;
    let mut last_key: Option<Pk> = None;
    loop {
        let mut clauses = Vec::new();
        let mut params = Vec::new();
        if let Some(lower) = last_key.or(start) {
            let op = if last_key.is_some() { ">" } else { ">=" };
            clauses.push(format!("{key_sql} {op} ?"));
            params.push(lower.to_mysql());
        }
        if let Some(end) = end {
            clauses.push(format!("{key_sql} < ?"));
            params.push(end.to_mysql());
        }
        let filter = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        let sql = format!("{select}{filter} ORDER BY {key_sql} LIMIT ?");
        params.push(page_rows.into());
        let mut rows = conn
            .exec_iter(sql, Params::Positional(params))
            .await
            .map_err(mysql_error)?;
        let before = rows_in_shard;
        let page_start = bytes_in_shard;
        while let Some(row) = rows.next().await.map_err(mysql_error)? {
            let record = encode_snapshot_row(&row, &schema.columns)?;
            let key = row_key(&record, &schema.key)?;
            if start.is_some_and(|start| key < start) || end.is_some_and(|end| key >= end) {
                return Err(err("snapshot_range_violation"));
            }
            if let Some(previous) = last_key
                && key <= previous
            {
                return Err(err("snapshot_order_violation"));
            }
            if limits.snapshot_max_rows > 0
                && total_rows.fetch_add(1, Ordering::Relaxed) >= limits.snapshot_max_rows
            {
                return Err(err("snapshot_quota_exceeded"));
            }
            line.clear();
            serde_json::to_writer(&mut line, &record).map_err(|_| err("invalid_source_data"))?;
            if line.len() > limits.max_row_bytes {
                return Err(err("row_too_large"));
            }
            line.push(b'\n');
            if limits.snapshot_max_bytes > 0
                && total_bytes
                    .fetch_add(line.len() as u64, Ordering::Relaxed)
                    .saturating_add(line.len() as u64)
                    > limits.snapshot_max_bytes
            {
                return Err(err("snapshot_quota_exceeded"));
            }
            if chunk_rows > 0 && buffer.len().saturating_add(line.len()) > limits.batch_bytes {
                flush_row_chunk(
                    store,
                    &mut buffer,
                    &mut chunk_rows,
                    &mut chunks,
                    limits,
                    true,
                )
                .await?;
            }
            buffer.extend_from_slice(&line);
            chunk_rows += 1;
            rows_in_shard += 1;
            bytes_in_shard = bytes_in_shard.saturating_add(line.len() as u64);
            first_key.get_or_insert(key);
            last_key = Some(key);
        }
        if rows_in_shard - before < page_rows {
            break;
        }
        let average = (bytes_in_shard - page_start).div_ceil(page_rows);
        page_rows = (limits.batch_bytes as u64 / average).clamp(1, 4096);
    }
    flush_row_chunk(
        store,
        &mut buffer,
        &mut chunk_rows,
        &mut chunks,
        limits,
        true,
    )
    .await?;
    Ok(ShardManifest {
        index,
        first_key,
        last_key,
        rows: rows_in_shard,
        bytes: bytes_in_shard,
        chunks,
    })
}

async fn decode_lines<T: DeserializeOwned>(
    store: &HandleStore,
    kind: ObjectKind,
    refs: &[ObjectRef],
) -> Result<Vec<T>, PluginError> {
    let mut output = Vec::new();
    for reference in refs {
        let bytes = store.read_chunk(kind, reference).await?;
        if bytes.len() as u64 != reference.bytes {
            return Err(err("source_object_size_mismatch"));
        }
        let mut count = 0_u64;
        for line in bytes.split(|byte| *byte == b'\n') {
            if line.is_empty() {
                continue;
            }
            let value: T =
                serde_json::from_slice(line).map_err(|_| err("source_object_corrupt"))?;
            output.push(value);
            count += 1;
        }
        if count != reference.rows {
            return Err(err("source_object_count_mismatch"));
        }
    }
    Ok(output)
}
