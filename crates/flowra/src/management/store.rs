use crate::plan::CompiledPlan;
use crate::plan::checkpoint::CheckpointCoordinator;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;
use std::path::Path;
use std::time::Duration;

const APPLICATION_ID: i64 = 1_179_406_170;

pub(crate) struct Store {
    pub(crate) db: Connection,
    checkpoints: Option<CheckpointCoordinator>,
}

#[derive(Debug)]
pub(crate) struct StoredRequest {
    pub fingerprint: String,
    pub response: Value,
}

#[derive(Debug)]
pub(crate) struct OperationRecord {
    pub id: String,
    pub operation: String,
    pub identity: String,
    pub request_id: Option<String>,
    pub status: String,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    pub result: Option<Value>,
    pub error: Option<Value>,
}

#[derive(Debug)]
pub(crate) struct EventRecord {
    pub timestamp_ms: u64,
    pub identity: String,
    pub operation: String,
    pub request_id: Option<String>,
    pub resource_type: Option<String>,
    pub resource_id: Option<String>,
    pub outcome: String,
    pub detail: Option<String>,
    pub dry_run: bool,
}

#[derive(Debug)]
pub(crate) struct Confirmation {
    pub identity: String,
    pub operation: String,
    pub fingerprint: String,
    pub expires_at_ms: u64,
    pub consumed: bool,
}

#[derive(Debug)]
pub(crate) struct RequestIndex {
    pub identity: String,
    pub operation: String,
    pub request_id: String,
    pub fingerprint: String,
    pub execution_id: String,
    pub response: Value,
    pub created_at_ms: u64,
}

pub(crate) struct NewConfirmation<'a> {
    pub token: &'a str,
    pub identity: &'a str,
    pub operation: &'a str,
    pub fingerprint: &'a str,
    pub summary: &'a Value,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
}

impl Store {
    #[cfg(test)]
    pub fn open(path: &Path) -> Result<Self, &'static str> {
        Self::open_with_checkpoints(path, None)
    }

    /// Open the management store. The Coordinator also opens the shared
    /// checkpoint directory; Workers pass `None` and reject checkpoint
    /// operations as `coordinator_only`.
    pub fn open_with_checkpoints(
        path: &Path,
        checkpoint_dir: Option<&Path>,
    ) -> Result<Self, &'static str> {
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )
        .map_err(|_| "cannot open management store")?;
        db.busy_timeout(Duration::from_secs(5))
            .map_err(|_| "management store timeout setup failed")?;
        let _: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(|_| "management store WAL setup failed")?;
        db.execute_batch("PRAGMA synchronous=FULL;")
            .map_err(|_| "management store setup failed")?;
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(|_| "invalid management store")?;
        let app: i64 = db
            .query_row("PRAGMA application_id", [], |row| row.get(0))
            .map_err(|_| "invalid management store")?;
        match (version, app) {
            (0, 0) => {
                let count: i64 = db
                    .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
                    .map_err(|_| "invalid management store")?;
                if count != 0 {
                    return Err("unexpected management store schema");
                }
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE requests (
                        identity TEXT NOT NULL,
                        operation TEXT NOT NULL,
                        request_id TEXT NOT NULL,
                        fingerprint TEXT NOT NULL,
                        execution_id TEXT NOT NULL,
                        response TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (identity, operation, request_id)
                    );
                    CREATE TABLE operations (
                        id TEXT PRIMARY KEY,
                        operation TEXT NOT NULL,
                        identity TEXT NOT NULL,
                        request_id TEXT,
                        status TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        finished_at_ms INTEGER,
                        result TEXT,
                        error TEXT
                    );
                    CREATE INDEX operations_status ON operations(status);
                    CREATE INDEX operations_identity ON operations(identity);
                    CREATE TABLE events (
                        seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        timestamp_ms INTEGER NOT NULL,
                        identity TEXT NOT NULL,
                        operation TEXT NOT NULL,
                        request_id TEXT,
                        resource_type TEXT,
                        resource_id TEXT,
                        outcome TEXT NOT NULL,
                        detail TEXT,
                        dry_run INTEGER NOT NULL
                    );
                    CREATE TABLE confirmations (
                        token TEXT PRIMARY KEY,
                        identity TEXT NOT NULL,
                        operation TEXT NOT NULL,
                        fingerprint TEXT NOT NULL,
                        summary TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        expires_at_ms INTEGER NOT NULL,
                        consumed INTEGER NOT NULL
                    );
                    CREATE TABLE drafts (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX drafts_updated ON drafts(updated_at_ms DESC, id);
                    CREATE TABLE plans (
                        task_id TEXT NOT NULL,
                        version INTEGER NOT NULL,
                        plan_id TEXT NOT NULL UNIQUE,
                        digest TEXT NOT NULL,
                        published_at_ms INTEGER NOT NULL,
                        published_by TEXT NOT NULL,
                        record TEXT NOT NULL,
                        PRIMARY KEY (task_id, version)
                    );
                    CREATE TABLE sync_tasks (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX sync_tasks_updated ON sync_tasks(updated_at_ms DESC, id);
                    PRAGMA application_id=1179406170;
                    PRAGMA user_version=4;
                    COMMIT;",
                )
                .map_err(|_| "cannot initialize management store")?;
            }
            (1, APPLICATION_ID) => {
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE drafts (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX drafts_updated ON drafts(updated_at_ms DESC, id);
                    CREATE TABLE plans (
                        task_id TEXT NOT NULL,
                        version INTEGER NOT NULL,
                        plan_id TEXT NOT NULL UNIQUE,
                        digest TEXT NOT NULL,
                        published_at_ms INTEGER NOT NULL,
                        published_by TEXT NOT NULL,
                        record TEXT NOT NULL,
                        PRIMARY KEY (task_id, version)
                    );
                    CREATE TABLE IF NOT EXISTS sync_tasks (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS sync_tasks_updated ON sync_tasks(updated_at_ms DESC, id);
                    PRAGMA user_version=4;
                    COMMIT;",
                )
                .map_err(|_| "cannot migrate management store")?;
            }
            (2, APPLICATION_ID) => {
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE plans (
                        task_id TEXT NOT NULL,
                        version INTEGER NOT NULL,
                        plan_id TEXT NOT NULL UNIQUE,
                        digest TEXT NOT NULL,
                        published_at_ms INTEGER NOT NULL,
                        published_by TEXT NOT NULL,
                        record TEXT NOT NULL,
                        PRIMARY KEY (task_id, version)
                    );
                    CREATE TABLE IF NOT EXISTS sync_tasks (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS sync_tasks_updated ON sync_tasks(updated_at_ms DESC, id);
                    PRAGMA user_version=4;
                    COMMIT;",
                )
                .map_err(|_| "cannot migrate management store")?;
            }
            (3, APPLICATION_ID) => {
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE IF NOT EXISTS sync_tasks (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS sync_tasks_updated ON sync_tasks(updated_at_ms DESC, id);
                    PRAGMA user_version=4;
                    COMMIT;",
                )
                .map_err(|_| "cannot migrate management store")?;
            }
            (4, APPLICATION_ID) => {}
            _ => return Err("unsupported management store version"),
        }
        let checkpoints = match checkpoint_dir {
            Some(directory) => Some(
                CheckpointCoordinator::open(directory)
                    .map_err(|_| "cannot open checkpoint store")?,
            ),
            None => None,
        };
        Ok(Self { db, checkpoints })
    }

    pub fn checkpoints(&self) -> Option<&CheckpointCoordinator> {
        self.checkpoints.as_ref()
    }

    pub fn checkpoints_mut(&mut self) -> Option<&mut CheckpointCoordinator> {
        self.checkpoints.as_mut()
    }

    pub fn find_request(
        &self,
        identity: &str,
        operation: &str,
        request_id: &str,
    ) -> Result<Option<StoredRequest>, &'static str> {
        let row = self
            .db
            .query_row(
                "SELECT fingerprint, response FROM requests
                 WHERE identity=?1 AND operation=?2 AND request_id=?3",
                params![identity, operation, request_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(|_| "cannot read request index")?;
        row.map(|(fingerprint, response)| {
            let response: Value =
                serde_json::from_str(&response).map_err(|_| "invalid request record")?;
            Ok(StoredRequest {
                fingerprint,
                response,
            })
        })
        .transpose()
    }

    /// Persist a finished operation and its idempotency index atomically.
    pub fn finish_operation(
        &mut self,
        operation: &OperationRecord,
        request: Option<&RequestIndex>,
    ) -> Result<(), &'static str> {
        let tx = self
            .db
            .transaction()
            .map_err(|_| "cannot begin management write")?;
        let result = operation
            .result
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| "cannot encode operation result")?;
        let error = operation
            .error
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| "cannot encode operation error")?;
        tx.execute(
            "INSERT INTO operations(id, operation, identity, request_id, status,
                 created_at_ms, finished_at_ms, result, error)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                operation.id,
                operation.operation,
                operation.identity,
                operation.request_id,
                operation.status,
                operation.created_at_ms as i64,
                operation.finished_at_ms.map(|v| v as i64),
                result,
                error,
            ],
        )
        .map_err(|_| "cannot store operation")?;
        if let Some(index) = request {
            let response = serde_json::to_string(&index.response)
                .map_err(|_| "cannot encode request response")?;
            tx.execute(
                "INSERT INTO requests(identity, operation, request_id, fingerprint,
                     execution_id, response, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    index.identity,
                    index.operation,
                    index.request_id,
                    index.fingerprint,
                    index.execution_id,
                    response,
                    index.created_at_ms as i64,
                ],
            )
            .map_err(|_| "cannot store request index")?;
        }
        tx.commit().map_err(|_| "cannot commit management write")
    }

    pub fn operation(&self, id: &str) -> Result<Option<Value>, &'static str> {
        let row = self
            .db
            .query_row(
                "SELECT id, operation, identity, request_id, status,
                        created_at_ms, finished_at_ms, result, error
                 FROM operations WHERE id=?1",
                [id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, Option<i64>>(6)?,
                        row.get::<_, Option<String>>(7)?,
                        row.get::<_, Option<String>>(8)?,
                    ))
                },
            )
            .optional()
            .map_err(|_| "cannot read operation")?;
        row.map(operation_value).transpose()
    }

    pub fn list_operations(
        &self,
        operation: Option<&str>,
        identity: Option<&str>,
        status: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        let mut statement = self
            .db
            .prepare(
                "SELECT id, operation, identity, request_id, status,
                        created_at_ms, finished_at_ms
                 FROM operations
                 WHERE (?1 IS NULL OR operation=?1)
                   AND (?2 IS NULL OR identity=?2)
                   AND (?3 IS NULL OR status=?3)
                 ORDER BY rowid DESC LIMIT ?4 OFFSET ?5",
            )
            .map_err(|_| "cannot read operations")?;
        let rows = statement
            .query_map(
                params![
                    operation,
                    identity,
                    status,
                    (limit + 1) as i64,
                    offset as i64
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, Option<i64>>(6)?,
                    ))
                },
            )
            .map_err(|_| "cannot read operations")?;
        let mut items = Vec::new();
        for row in rows {
            let (id, operation, identity, request_id, status, created, finished) =
                row.map_err(|_| "cannot read operations")?;
            items.push(serde_json::json!({
                "id": id,
                "operation": operation,
                "identity": identity,
                "requestId": request_id,
                "status": status,
                "createdAtMs": created.max(0) as u64,
                "finishedAtMs": finished.map(|v| v.max(0) as u64),
            }));
        }
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok((items, has_more))
    }

    pub fn record_event(&mut self, event: &EventRecord) -> Result<u64, &'static str> {
        self.db
            .execute(
                "INSERT INTO events(timestamp_ms, identity, operation, request_id,
                     resource_type, resource_id, outcome, detail, dry_run)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    event.timestamp_ms as i64,
                    event.identity,
                    event.operation,
                    event.request_id,
                    event.resource_type,
                    event.resource_id,
                    event.outcome,
                    event.detail,
                    i64::from(event.dry_run),
                ],
            )
            .map_err(|_| "cannot record event")?;
        Ok(self.db.last_insert_rowid().max(0) as u64)
    }

    pub fn get_event(&self, seq: u64) -> Result<Option<Value>, &'static str> {
        let mut statement = self
            .db
            .prepare(
                "SELECT seq, timestamp_ms, identity, operation, request_id,
                        resource_type, resource_id, outcome, detail, dry_run
                 FROM events WHERE seq=?1",
            )
            .map_err(|_| "cannot read events")?;
        let rows = statement
            .query_map([seq as i64], event_row)
            .map_err(|_| "cannot read events")?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row.map_err(|_| "cannot read events")??);
        }
        Ok(items.into_iter().next())
    }

    pub fn list_events(
        &self,
        after_seq: u64,
        identity: Option<&str>,
        operation: Option<&str>,
        outcome: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        let mut statement = self
            .db
            .prepare(
                "SELECT seq, timestamp_ms, identity, operation, request_id,
                        resource_type, resource_id, outcome, detail, dry_run
                 FROM events
                 WHERE seq > ?1
                   AND (?2 IS NULL OR identity=?2)
                   AND (?3 IS NULL OR operation=?3)
                   AND (?4 IS NULL OR outcome=?4)
                 ORDER BY seq ASC LIMIT ?5",
            )
            .map_err(|_| "cannot read events")?;
        let rows = statement
            .query_map(
                params![
                    after_seq as i64,
                    identity,
                    operation,
                    outcome,
                    (limit + 1) as i64
                ],
                event_row,
            )
            .map_err(|_| "cannot read events")?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row.map_err(|_| "cannot read events")??);
        }
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok((items, has_more))
    }

    pub fn create_confirmation(
        &mut self,
        confirmation: &NewConfirmation<'_>,
    ) -> Result<(), &'static str> {
        let summary = serde_json::to_string(confirmation.summary)
            .map_err(|_| "cannot encode confirmation")?;
        self.db
            .execute(
                "INSERT INTO confirmations(token, identity, operation, fingerprint,
                     summary, created_at_ms, expires_at_ms, consumed)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
                params![
                    confirmation.token,
                    confirmation.identity,
                    confirmation.operation,
                    confirmation.fingerprint,
                    summary,
                    confirmation.created_at_ms as i64,
                    confirmation.expires_at_ms as i64
                ],
            )
            .map_err(|_| "cannot store confirmation")?;
        Ok(())
    }

    pub fn confirmation(&self, token: &str) -> Result<Option<Confirmation>, &'static str> {
        self.db
            .query_row(
                "SELECT identity, operation, fingerprint, expires_at_ms, consumed
                 FROM confirmations WHERE token=?1",
                [token],
                |row| {
                    Ok(Confirmation {
                        identity: row.get(0)?,
                        operation: row.get(1)?,
                        fingerprint: row.get(2)?,
                        expires_at_ms: row.get::<_, i64>(3)?.max(0) as u64,
                        consumed: row.get::<_, i64>(4)? != 0,
                    })
                },
            )
            .optional()
            .map_err(|_| "cannot read confirmation")
    }

    pub fn consume_confirmation(&mut self, token: &str) -> Result<bool, &'static str> {
        let changed = self
            .db
            .execute(
                "UPDATE confirmations SET consumed=1 WHERE token=?1 AND consumed=0",
                [token],
            )
            .map_err(|_| "cannot consume confirmation")?;
        Ok(changed == 1)
    }

    pub fn draft(&self, id: &str) -> Result<Option<Value>, &'static str> {
        let record: Option<String> = self
            .db
            .query_row("SELECT record FROM drafts WHERE id=?1", [id], |row| {
                row.get(0)
            })
            .optional()
            .map_err(|_| "cannot read draft")?;
        record
            .map(|record| serde_json::from_str(&record).map_err(|_| "invalid draft record"))
            .transpose()
    }

    /// Return full records; the management layer projects list summaries so
    /// large drafts do not inflate list responses.
    pub fn list_drafts(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        let mut statement = self
            .db
            .prepare(
                "SELECT record FROM drafts
                 ORDER BY updated_at_ms DESC, id ASC LIMIT ?1 OFFSET ?2",
            )
            .map_err(|_| "cannot read drafts")?;
        let rows = statement
            .query_map(params![(limit + 1) as i64, offset as i64], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|_| "cannot read drafts")?;
        let mut items = Vec::new();
        for row in rows {
            let record = row.map_err(|_| "cannot read drafts")?;
            items.push(serde_json::from_str(&record).map_err(|_| "invalid draft record")?);
        }
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok((items, has_more))
    }

    /// Save one draft with optimistic concurrency. A missing draft may be
    /// created with no expected revision or revision 0.
    pub fn save_draft(
        &mut self,
        id: &str,
        record: Value,
        expected_revision: Option<u64>,
        now_ms: u64,
    ) -> Result<Value, &'static str> {
        let tx = self
            .db
            .transaction()
            .map_err(|_| "cannot begin draft write")?;
        let existing: Option<(i64, String)> = tx
            .query_row(
                "SELECT revision, record FROM drafts WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| "cannot read draft")?;
        let (revision, created_at_ms) = match existing {
            Some((revision, record)) => {
                let revision = revision.max(0) as u64;
                if expected_revision != Some(revision) {
                    return Err("draft_conflict");
                }
                let old: Value =
                    serde_json::from_str(&record).map_err(|_| "invalid draft record")?;
                (
                    revision.checked_add(1).ok_or("draft revision exhausted")?,
                    old["createdAtMs"].as_u64().unwrap_or(now_ms),
                )
            }
            None => {
                if expected_revision.is_some_and(|value| value != 0) {
                    return Err("draft_not_found");
                }
                (1, now_ms)
            }
        };
        let mut value = record;
        let Some(object) = value.as_object_mut() else {
            return Err("invalid draft");
        };
        object.insert("id".into(), Value::String(id.to_owned()));
        object.insert("revision".into(), Value::from(revision));
        object.insert("createdAtMs".into(), Value::from(created_at_ms));
        object.insert("updatedAtMs".into(), Value::from(now_ms));
        let text = serde_json::to_string(&value).map_err(|_| "cannot encode draft")?;
        tx.execute(
            "INSERT INTO drafts(id, revision, created_at_ms, updated_at_ms, record)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(id) DO UPDATE SET
                revision=excluded.revision,
                updated_at_ms=excluded.updated_at_ms,
                record=excluded.record",
            params![
                id,
                revision as i64,
                created_at_ms as i64,
                now_ms as i64,
                text
            ],
        )
        .map_err(|_| "cannot store draft")?;
        tx.commit().map_err(|_| "cannot commit draft")?;
        Ok(value)
    }

    /// One immutable task version by `taskId@version`.
    pub fn plan(&self, plan_id: &str) -> Result<Option<Value>, &'static str> {
        let record: Option<String> = self
            .db
            .query_row(
                "SELECT record FROM plans WHERE plan_id=?1",
                [plan_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| "cannot read plan")?;
        record
            .map(|record| serde_json::from_str(&record).map_err(|_| "invalid plan record"))
            .transpose()
    }

    /// Latest version of a task with its digest and stored record.
    pub fn latest_plan(&self, task_id: &str) -> Result<Option<(u64, String, Value)>, &'static str> {
        let row: Option<(i64, String, String)> = self
            .db
            .query_row(
                "SELECT version, digest, record FROM plans
                 WHERE task_id=?1 ORDER BY version DESC LIMIT 1",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|_| "cannot read plan")?;
        row.map(|(version, digest, record)| {
            let value: Value = serde_json::from_str(&record).map_err(|_| "invalid plan record")?;
            Ok((version.max(0) as u64, digest, value))
        })
        .transpose()
    }

    /// Publish an immutable task version. Publishing a plan whose semantic
    /// digest equals the latest version is idempotent: the stored record is
    /// returned with `created=false` and no new version is allocated. Any
    /// semantic change (configuration, plugin artifact, graph, scheduling,
    /// sharding or state schema) allocates the next version in the same
    /// transaction. Layout data never reaches this layer.
    pub fn publish_plan(
        &mut self,
        task_id: &str,
        plan: &CompiledPlan,
        identity: &str,
        now_ms: u64,
    ) -> Result<(Value, bool), &'static str> {
        let tx = self
            .db
            .transaction()
            .map_err(|_| "cannot begin plan write")?;
        let latest: Option<(i64, String, String)> = tx
            .query_row(
                "SELECT version, digest, record FROM plans
                 WHERE task_id=?1 ORDER BY version DESC LIMIT 1",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|_| "cannot read plan")?;
        if let Some((_, digest, record)) = &latest
            && digest == &plan.digest
        {
            let existing: Value =
                serde_json::from_str(record).map_err(|_| "invalid plan record")?;
            return Ok((existing, false));
        }
        let version = match &latest {
            Some((version, _, _)) => (*version).max(0) as u64 + 1,
            None => 1,
        };
        let plan_id = format!("{task_id}@{version}");
        let mut value = serde_json::to_value(plan).map_err(|_| "cannot encode plan")?;
        let Some(object) = value.as_object_mut() else {
            return Err("invalid plan record");
        };
        object.insert("planId".into(), Value::String(plan_id.clone()));
        object.insert("version".into(), Value::from(version));
        object.insert("publishedAtMs".into(), Value::from(now_ms));
        object.insert("publishedBy".into(), Value::String(identity.to_owned()));
        let text = serde_json::to_string(&value).map_err(|_| "cannot encode plan")?;
        tx.execute(
            "INSERT INTO plans(task_id, version, plan_id, digest, published_at_ms, published_by, record)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                task_id,
                version as i64,
                plan_id,
                plan.digest,
                now_ms as i64,
                identity,
                text
            ],
        )
        .map_err(|_| "cannot store plan")?;
        tx.commit().map_err(|_| "cannot commit plan")?;
        Ok((value, true))
    }

    /// List published task versions newest first per task, optionally
    /// filtered by task ID.
    pub fn list_plans(
        &self,
        task_id: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        let mut items = Vec::new();
        match task_id {
            Some(task_id) => {
                let mut statement = self
                    .db
                    .prepare(
                        "SELECT record FROM plans WHERE task_id=?1
                         ORDER BY task_id ASC, version DESC LIMIT ?2 OFFSET ?3",
                    )
                    .map_err(|_| "cannot read plans")?;
                let rows = statement
                    .query_map(params![task_id, (limit + 1) as i64, offset as i64], |row| {
                        row.get::<_, String>(0)
                    })
                    .map_err(|_| "cannot read plans")?;
                for row in rows {
                    let record = row.map_err(|_| "cannot read plans")?;
                    items.push(serde_json::from_str(&record).map_err(|_| "invalid plan record")?);
                }
            }
            None => {
                let mut statement = self
                    .db
                    .prepare(
                        "SELECT record FROM plans
                         ORDER BY task_id ASC, version DESC LIMIT ?1 OFFSET ?2",
                    )
                    .map_err(|_| "cannot read plans")?;
                let rows = statement
                    .query_map(params![(limit + 1) as i64, offset as i64], |row| {
                        row.get::<_, String>(0)
                    })
                    .map_err(|_| "cannot read plans")?;
                for row in rows {
                    let record = row.map_err(|_| "cannot read plans")?;
                    items.push(serde_json::from_str(&record).map_err(|_| "invalid plan record")?);
                }
            }
        }
        let has_more = items.len() > limit;
        items.truncate(limit);
        Ok((items, has_more))
    }
}

fn event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Result<Value, &'static str>> {
    let seq: i64 = row.get(0)?;
    let timestamp_ms: i64 = row.get(1)?;
    let identity: String = row.get(2)?;
    let operation: String = row.get(3)?;
    let request_id: Option<String> = row.get(4)?;
    let resource_type: Option<String> = row.get(5)?;
    let resource_id: Option<String> = row.get(6)?;
    let outcome: String = row.get(7)?;
    let detail: Option<String> = row.get(8)?;
    let dry_run: i64 = row.get(9)?;
    Ok(Ok(serde_json::json!({
        "seq": seq.max(0) as u64,
        "timestampMs": timestamp_ms.max(0) as u64,
        "identity": identity,
        "operation": operation,
        "requestId": request_id,
        "resourceType": resource_type,
        "resourceId": resource_id,
        "outcome": outcome,
        "detail": detail,
        "dryRun": dry_run != 0,
    })))
}

type OperationRow = (
    String,
    String,
    String,
    Option<String>,
    String,
    i64,
    Option<i64>,
    Option<String>,
    Option<String>,
);

fn operation_value(row: OperationRow) -> Result<Value, &'static str> {
    let (id, operation, identity, request_id, status, created, finished, result, error) = row;
    let result: Option<Value> = result
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|_| "invalid operation result")?;
    let error: Option<Value> = error
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|_| "invalid operation error")?;
    Ok(serde_json::json!({
        "id": id,
        "operation": operation,
        "identity": identity,
        "requestId": request_id,
        "status": status,
        "createdAtMs": created.max(0) as u64,
        "finishedAtMs": finished.map(|v| v.max(0) as u64),
        "result": result,
        "error": error,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn store() -> Store {
        let tmp = tempfile::tempdir().unwrap();
        // Persist the directory for the duration of the process test.
        let path = tmp.keep().join("management.sqlite");
        Store::open(&path).unwrap()
    }

    #[test]
    fn requests_operations_and_confirmations_are_persistent() {
        let mut db = store();
        let operation = OperationRecord {
            id: "op_1".into(),
            operation: "jobs.submit".into(),
            identity: "admin".into(),
            request_id: Some("req-1".into()),
            status: "completed".into(),
            created_at_ms: 1,
            finished_at_ms: Some(2),
            result: Some(json!({"jobId": "demo"})),
            error: None,
        };
        let index = RequestIndex {
            identity: "admin".into(),
            operation: "jobs.submit".into(),
            request_id: "req-1".into(),
            fingerprint: "fp".into(),
            execution_id: "op_1".into(),
            response: json!({"ok": true}),
            created_at_ms: 1,
        };
        db.finish_operation(&operation, Some(&index)).unwrap();
        let stored = db
            .find_request("admin", "jobs.submit", "req-1")
            .unwrap()
            .unwrap();
        assert_eq!(stored.response["ok"], true);
        assert_eq!(
            db.operation("op_1").unwrap().unwrap()["result"]["jobId"],
            "demo"
        );
        let (items, more) = db
            .list_operations(Some("jobs.submit"), None, Some("completed"), 10, 0)
            .unwrap();
        assert_eq!(items.len(), 1);
        assert!(!more);
        assert_eq!(
            db.list_operations(None, Some("viewer"), None, 10, 0)
                .unwrap()
                .0
                .len(),
            0
        );

        db.create_confirmation(&NewConfirmation {
            token: "tok",
            identity: "admin",
            operation: "process.shutdown",
            fingerprint: "fp",
            summary: &json!({}),
            created_at_ms: 10,
            expires_at_ms: 20,
        })
        .unwrap();
        let confirmation = db.confirmation("tok").unwrap().unwrap();
        assert_eq!(confirmation.expires_at_ms, 20);
        assert!(!confirmation.consumed);
        assert!(db.consume_confirmation("tok").unwrap());
        assert!(!db.consume_confirmation("tok").unwrap());
        assert!(db.confirmation("tok").unwrap().unwrap().consumed);
    }

    #[test]
    fn events_are_ordered_and_filterable() {
        let mut db = store();
        for (i, outcome) in ["ok", "denied", "ok"].into_iter().enumerate() {
            db.record_event(&EventRecord {
                timestamp_ms: i as u64,
                identity: "admin".into(),
                operation: "resources.list".into(),
                request_id: None,
                resource_type: Some("job".into()),
                resource_id: None,
                outcome: outcome.into(),
                detail: None,
                dry_run: false,
            })
            .unwrap();
        }
        let (first, more) = db.list_events(0, None, None, None, 2).unwrap();
        assert_eq!(first.len(), 2);
        assert!(more);
        let last = first.last().unwrap()["seq"].as_u64().unwrap();
        let (rest, more) = db.list_events(last, None, None, Some("ok"), 2).unwrap();
        assert_eq!(rest.len(), 1);
        assert!(!more);
        assert_eq!(db.get_event(1).unwrap().unwrap()["outcome"], "ok");
        assert_eq!(db.get_event(99).unwrap(), None);
    }

    #[test]
    fn drafts_use_optimistic_concurrency_and_persist_raw_configuration() {
        let mut db = store();
        let record = json!({
            "name": "规范字段草稿",
            "nodes": [{
                "id": "node-1",
                "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
                "config": {"output": "", "extra": 0, "flag": false, "nested": {"keep": true}}
            }],
            "edges": []
        });
        let first = db.save_draft("draft-1", record.clone(), None, 100).unwrap();
        assert_eq!(first["revision"], 1);
        assert_eq!(first["createdAtMs"], 100);
        assert_eq!(first["updatedAtMs"], 100);
        assert_eq!(first["nodes"][0]["config"]["extra"], 0);
        assert_eq!(first["nodes"][0]["config"]["flag"], false);
        assert_eq!(first["nodes"][0]["config"]["output"], "");
        assert_eq!(
            db.save_draft("draft-1", record.clone(), None, 200)
                .unwrap_err(),
            "draft_conflict"
        );
        let second = db
            .save_draft("draft-1", record.clone(), Some(1), 200)
            .unwrap();
        assert_eq!(second["revision"], 2);
        assert_eq!(second["createdAtMs"], 100);
        assert_eq!(second["updatedAtMs"], 200);
        assert_eq!(
            db.save_draft("draft-missing", record.clone(), Some(1), 300)
                .unwrap_err(),
            "draft_not_found"
        );
        let created = db
            .save_draft("draft-missing", record.clone(), Some(0), 300)
            .unwrap();
        assert_eq!(created["revision"], 1);
        let (items, more) = db.list_drafts(1, 0).unwrap();
        assert_eq!(items.len(), 1);
        assert!(more);
        assert_eq!(items[0]["id"], "draft-missing");
        assert_eq!(
            db.draft("draft-1").unwrap().unwrap()["nodes"][0]["config"]["nested"]["keep"],
            true
        );
    }

    #[test]
    fn version_one_store_gains_the_drafts_and_plans_tables_on_open() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("v1.sqlite");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "PRAGMA application_id=1179406170;
             PRAGMA user_version=1;
             CREATE TABLE legacy_marker (value INTEGER);
             INSERT INTO legacy_marker VALUES (7);",
        )
        .unwrap();
        drop(db);
        let mut store = Store::open(&path).unwrap();
        let record = json!({"name": "迁移草稿", "nodes": [], "edges": []});
        let saved = store.save_draft("draft-migrated", record, None, 1).unwrap();
        assert_eq!(saved["revision"], 1);
        // The migrated store accepts published plans and reads them back.
        let plan = crate::plan::CompiledPlan {
            task_id: "t".into(),
            name: "t".into(),
            digest: "d".repeat(64),
            state_identity: "i".repeat(64),
            state_identity_version: 1,
            state_schema_version: 1,
            state_encoding: "flowra-state@1".into(),
            sharding: crate::plan::key::ShardingSpec::default_spec(),
            scheduling: crate::plan::Scheduling::default(),
            nodes: vec![],
            edges: vec![],
            outputs: vec![],
        };
        let (published, created) = store.publish_plan("t", &plan, "admin", 5).unwrap();
        assert!(created);
        assert_eq!(published["planId"], "t@1");
        assert_eq!(store.plan("t@1").unwrap().unwrap()["version"], 1);
        let db = Connection::open(&path).unwrap();
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 4);
        let marker: i64 = db
            .query_row("SELECT value FROM legacy_marker", [], |row| row.get(0))
            .unwrap();
        assert_eq!(marker, 7);
    }

    #[test]
    fn version_two_store_gains_plans_without_touching_drafts_or_events() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("v2.sqlite");
        // Build a genuine v2 store by opening a fresh store and reverting the
        // version marker after dropping the plans table.
        drop(Store::open(&path).unwrap());
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "DROP TABLE plans;
             PRAGMA user_version=2;
             CREATE TABLE legacy_marker (value INTEGER);
             INSERT INTO legacy_marker VALUES (9);",
        )
        .unwrap();
        drop(db);
        let store = Store::open(&path).unwrap();
        assert!(store.list_plans(None, 10, 0).unwrap().0.is_empty());
        assert!(store.plan("absent@1").unwrap().is_none());
        assert!(store.latest_plan("absent").unwrap().is_none());
        let db = Connection::open(&path).unwrap();
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 4);
        let marker: i64 = db
            .query_row("SELECT value FROM legacy_marker", [], |row| row.get(0))
            .unwrap();
        assert_eq!(marker, 9);
    }
}
