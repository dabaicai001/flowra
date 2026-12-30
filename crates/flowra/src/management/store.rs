use crate::plan::CompiledPlan;
use crate::plan::checkpoint::CheckpointCoordinator;
use crate::storage::SharedBackend;
use flowra_store::{ExpectedRevision, Record, RecordMutation, RecordOrder, RecordWrite};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const APPLICATION_ID: i64 = 1_179_406_170;
mod audit;
pub(super) use audit::archive_events;

pub(crate) struct Store {
    backend: Backend,
    reserved_event: Option<u64>,
    checkpoints: Option<CheckpointCoordinator>,
}

enum Backend {
    Local(Connection),
    Shared(Arc<SharedBackend>),
}

const DRAFT: &str = "management.draft";
const PLAN: &str = "management.plan";
pub(super) const SYNC: &str = "management.sync";
pub(super) const SYNC_STALE_REVISION: &str = "sync_stale_revision";
const CONNECTION: &str = "management.connection";
pub(super) const CONNECTION_STALE_REVISION: &str = "connection_stale_revision";
const REQUEST: &str = "management.request";
const OPERATION: &str = "management.operation";
const EVENT: &str = "management.event";
const META: &str = "management.meta";
const CONFIRMATION: &str = "management.confirmation";
const MAINTENANCE: &str = "management.maintenance";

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

/// Bounded audit search parameters. `total` may be `None` on shared storage
/// when the scan cap is reached; `scanned` always reports the examined rows.
pub(crate) struct EventQuery<'a> {
    pub identity: Option<&'a str>,
    pub operation: Option<&'a str>,
    pub outcome: Option<&'a str>,
    pub resource_type: Option<&'a str>,
    pub resource_id: Option<&'a str>,
    pub request_id: Option<&'a str>,
    pub from_ms: Option<u64>,
    pub to_ms: Option<u64>,
    pub page: usize,
    pub limit: usize,
}

pub(crate) struct EventPage {
    pub items: Vec<Value>,
    pub total: Option<u64>,
    pub scanned: u64,
    pub scan_limited: bool,
    pub has_more: bool,
}

const MAX_EVENT_SCAN: u64 = 20_000;

fn event_matches(value: &Value, query: &EventQuery<'_>) -> bool {
    query.identity.is_none_or(|v| value["identity"] == v)
        && query.operation.is_none_or(|v| value["operation"] == v)
        && query.outcome.is_none_or(|v| value["outcome"] == v)
        && query
            .resource_type
            .is_none_or(|v| value["resourceType"] == v)
        && query.resource_id.is_none_or(|v| value["resourceId"] == v)
        && query.request_id.is_none_or(|v| value["requestId"] == v)
        && query.from_ms.is_none_or(|from| {
            value["timestampMs"]
                .as_u64()
                .is_some_and(|stamp| stamp >= from)
        })
        && query.to_ms.is_none_or(|to| {
            value["timestampMs"]
                .as_u64()
                .is_some_and(|stamp| stamp <= to)
        })
}

impl Store {
    fn local(&self) -> Result<&Connection, &'static str> {
        match &self.backend {
            Backend::Local(db) => Ok(db),
            Backend::Shared(_) => Err("management_backend_mismatch"),
        }
    }

    fn local_mut(&mut self) -> Result<&mut Connection, &'static str> {
        match &mut self.backend {
            Backend::Local(db) => Ok(db),
            Backend::Shared(_) => Err("management_backend_mismatch"),
        }
    }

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
        Self::open_with_backend(path, checkpoint_dir, None)
    }

    pub fn open_shared(
        shared: Arc<SharedBackend>,
        cache_dir: Option<&Path>,
    ) -> Result<Self, &'static str> {
        let checkpoints = match cache_dir {
            Some(directory) => Some(
                CheckpointCoordinator::open_shared(shared.clone(), directory.to_path_buf())
                    .map_err(|_| "cannot open checkpoint store")?,
            ),
            None => None,
        };
        Ok(Self {
            backend: Backend::Shared(shared),
            reserved_event: None,
            checkpoints,
        })
    }

    fn open_with_backend(
        path: &Path,
        checkpoint_dir: Option<&Path>,
        shared: Option<Arc<SharedBackend>>,
    ) -> Result<Self, &'static str> {
        if let Some(shared) = shared {
            let _ = path;
            return Self::open_shared(shared, checkpoint_dir);
        }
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
                    CREATE TABLE connections (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        name TEXT NOT NULL,
                        side TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX connections_updated ON connections(updated_at_ms DESC, id);
                    CREATE TABLE node_maintenance (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    PRAGMA application_id=1179406170;
                    PRAGMA user_version=6;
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
                    CREATE TABLE IF NOT EXISTS connections (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        name TEXT NOT NULL,
                        side TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS connections_updated ON connections(updated_at_ms DESC, id);
                    CREATE TABLE IF NOT EXISTS node_maintenance (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    PRAGMA user_version=6;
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
                    CREATE TABLE IF NOT EXISTS connections (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        name TEXT NOT NULL,
                        side TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS connections_updated ON connections(updated_at_ms DESC, id);
                    CREATE TABLE IF NOT EXISTS node_maintenance (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    PRAGMA user_version=6;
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
                    CREATE TABLE IF NOT EXISTS connections (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        name TEXT NOT NULL,
                        side TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS connections_updated ON connections(updated_at_ms DESC, id);
                    CREATE TABLE IF NOT EXISTS node_maintenance (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    PRAGMA user_version=6;
                    COMMIT;",
                )
                .map_err(|_| "cannot migrate management store")?;
            }
            (4, APPLICATION_ID) => {
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE connections (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        name TEXT NOT NULL,
                        side TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    CREATE INDEX connections_updated ON connections(updated_at_ms DESC, id);
                    CREATE TABLE node_maintenance (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    PRAGMA user_version=6;
                    COMMIT;",
                )
                .map_err(|_| "cannot migrate management store")?;
            }
            (5, APPLICATION_ID) => {
                db.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE node_maintenance (
                        id TEXT PRIMARY KEY,
                        revision INTEGER NOT NULL,
                        state TEXT NOT NULL,
                        updated_at_ms INTEGER NOT NULL,
                        record TEXT NOT NULL
                    );
                    PRAGMA user_version=6;
                    COMMIT;",
                )
                .map_err(|_| "cannot migrate management store")?;
            }
            (6, APPLICATION_ID) => {}
            _ => return Err("unsupported management store version"),
        }
        let checkpoints = match checkpoint_dir {
            Some(directory) => Some(
                CheckpointCoordinator::open(directory)
                    .map_err(|_| "cannot open checkpoint store")?,
            ),
            None => None,
        };
        Ok(Self {
            backend: Backend::Local(db),
            reserved_event: None,
            checkpoints,
        })
    }

    pub fn checkpoints(&self) -> Option<&CheckpointCoordinator> {
        self.checkpoints.as_ref()
    }

    pub fn checkpoints_mut(&mut self) -> Option<&mut CheckpointCoordinator> {
        self.checkpoints.as_mut()
    }

    fn request_key(identity: &str, operation: &str, request_id: &str) -> String {
        flowra_store::sha256_hex(format!("{identity}\0{operation}\0{request_id}").as_bytes())
    }

    fn record_write(
        scope: &str,
        key: impl Into<String>,
        value: Value,
        sort_key: i64,
    ) -> RecordWrite {
        RecordWrite {
            scope: scope.into(),
            key: key.into(),
            expected: ExpectedRevision::Any,
            sort_key,
            value,
        }
    }

    pub fn find_request(
        &self,
        identity: &str,
        operation: &str,
        request_id: &str,
    ) -> Result<Option<StoredRequest>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let document = shared
                .get_record(REQUEST, &Self::request_key(identity, operation, request_id))
                .map_err(|_| "cannot read request index")?;
            let Some(document) = document else {
                return Ok(None);
            };
            let fingerprint = document
                .value
                .get("fingerprint")
                .and_then(Value::as_str)
                .ok_or("invalid request record")?
                .to_owned();
            let response = document
                .value
                .get("response")
                .cloned()
                .ok_or("invalid request record")?;
            return Ok(Some(StoredRequest {
                fingerprint,
                response,
            }));
        }
        let db = self.local()?;
        let row = db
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
        if let Backend::Shared(shared) = &self.backend {
            let mut mutations = Vec::with_capacity(2);
            let value = serde_json::json!({
                "id": operation.id,
                "operation": operation.operation,
                "identity": operation.identity,
                "requestId": operation.request_id,
                "status": operation.status,
                "createdAtMs": operation.created_at_ms,
                "finishedAtMs": operation.finished_at_ms,
                "result": operation.result,
                "error": operation.error,
            });
            mutations.push(RecordMutation::Write(Self::record_write(
                OPERATION,
                operation.id.clone(),
                value,
                operation.created_at_ms as i64,
            )));
            if let Some(index) = request {
                mutations.push(RecordMutation::Write(Self::record_write(
                    REQUEST,
                    Self::request_key(&index.identity, &index.operation, &index.request_id),
                    serde_json::json!({
                        "fingerprint": index.fingerprint,
                        "executionId": index.execution_id,
                        "response": index.response,
                        "createdAtMs": index.created_at_ms,
                    }),
                    index.created_at_ms as i64,
                )));
            }
            shared
                .mutate_records(&mutations)
                .map_err(|_| "cannot store operation")?;
            return Ok(());
        }
        let db = self.local_mut()?;
        let tx = db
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
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .get_record(OPERATION, id)
                .map(|record| record.map(|record| normalize_operation(record.value)))
                .map_err(|_| "cannot read operation");
        }
        let db = self.local()?;
        let row = db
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
        if let Backend::Shared(shared) = &self.backend {
            let records = list_all(shared, OPERATION, "")?;
            let mut items: Vec<Value> = records
                .into_iter()
                .rev()
                .map(|record| record.value)
                .filter(|value| {
                    operation.is_none_or(|v| value["operation"] == v)
                        && identity.is_none_or(|v| value["identity"] == v)
                        && status.is_none_or(|v| value["status"] == v)
                })
                .skip(offset)
                .take(limit + 1)
                .collect();
            let has_more = items.len() > limit;
            items.truncate(limit);
            return Ok((items, has_more));
        }
        let db = self.local()?;
        let mut statement = db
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
        if let Backend::Shared(shared) = &self.backend {
            if let Some(seq) = self.reserved_event.take() {
                let mut write = Self::record_write(
                    EVENT,
                    format!("{seq:020}"),
                    audit::value(seq, event),
                    seq as i64,
                );
                write.expected = ExpectedRevision::Revision(1);
                shared
                    .mutate_records(&[RecordMutation::Write(write)])
                    .map_err(|_| "audit_result_unconfirmed")?;
                return Ok(seq);
            }
            for _ in 0..32 {
                let counter = shared
                    .get_record(META, "event_seq")
                    .map_err(|_| "cannot read event sequence")?;
                let current = audit::sequence(counter.as_ref())?;
                if shared.audit.is_some_and(|p| current >= p.max_events) {
                    return Err("audit_capacity_exhausted");
                }
                let next = current
                    .checked_add(1)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or("event sequence exhausted")?;
                let value = audit::value(next, event);
                let writes = vec![
                    RecordMutation::Write(RecordWrite {
                        scope: META.into(),
                        key: "event_seq".into(),
                        expected: counter
                            .as_ref()
                            .map(|record| ExpectedRevision::Revision(record.revision))
                            .unwrap_or(ExpectedRevision::Missing),
                        sort_key: 0,
                        value: Value::from(next),
                    }),
                    RecordMutation::Write(RecordWrite {
                        scope: EVENT.into(),
                        key: format!("{next:020}"),
                        expected: ExpectedRevision::Missing,
                        sort_key: next as i64,
                        value,
                    }),
                ];
                match shared.mutate_records(&writes) {
                    Ok(_) => return Ok(next),
                    Err(flowra_store::StoreError::Fenced(_))
                    | Err(flowra_store::StoreError::Conflict(_)) => continue,
                    Err(_) => return Err("cannot record event"),
                }
            }
            return Err("event sequence contention");
        }
        let db = self.local()?;
        db.execute(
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
        Ok(db.last_insert_rowid().max(0) as u64)
    }

    pub fn get_event(&self, seq: u64) -> Result<Option<Value>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            return audit::event(shared, seq);
        }
        let db = self.local()?;
        let mut statement = db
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

    #[allow(clippy::too_many_arguments)]
    #[allow(dead_code)]
    pub fn list_events(
        &self,
        after_seq: u64,
        identity: Option<&str>,
        operation: Option<&str>,
        outcome: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        self.list_events_filtered(after_seq, identity, operation, outcome, None, None, limit)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_events_filtered(
        &self,
        after_seq: u64,
        identity: Option<&str>,
        operation: Option<&str>,
        outcome: Option<&str>,
        resource_type: Option<&str>,
        resource_id: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let mut items = Vec::new();
            let high = self
                .reserved_event
                .map(|seq| seq - 1)
                .map_or_else(|| audit::head(shared), Ok)?;
            let mut cursor = after_seq;
            while cursor < high {
                let page = audit::page(shared, cursor + 1)?;
                for value in page {
                    let seq = value["seq"].as_u64().ok_or("audit_gap")?;
                    if seq <= cursor || seq > high {
                        continue;
                    }
                    if seq != cursor + 1 {
                        return Err("audit_gap");
                    }
                    cursor = seq;
                    if identity.is_none_or(|v| value["identity"] == v)
                        && operation.is_none_or(|v| value["operation"] == v)
                        && outcome.is_none_or(|v| value["outcome"] == v)
                        && resource_type.is_none_or(|v| value["resourceType"] == v)
                        && resource_id.is_none_or(|v| value["resourceId"] == v)
                    {
                        if items.len() == limit {
                            return Ok((items, true));
                        }
                        items.push(value);
                    }
                }
                if cursor < high && cursor % 100 != 99 {
                    return Err("audit_gap");
                }
            }
            return Ok((items, false));
        }
        let db = self.local()?;
        let mut statement = db
            .prepare(
                "SELECT seq, timestamp_ms, identity, operation, request_id,
                        resource_type, resource_id, outcome, detail, dry_run
                 FROM events
                 WHERE seq > ?1
                   AND (?2 IS NULL OR identity=?2)
                   AND (?3 IS NULL OR operation=?3)
                   AND (?4 IS NULL OR outcome=?4)
                   AND (?5 IS NULL OR resource_type=?5)
                   AND (?6 IS NULL OR resource_id=?6)
                 ORDER BY seq ASC LIMIT ?7",
            )
            .map_err(|_| "cannot read events")?;
        let rows = statement
            .query_map(
                params![
                    after_seq as i64,
                    identity,
                    operation,
                    outcome,
                    resource_type,
                    resource_id,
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
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .mutate_records(&[RecordMutation::Write(RecordWrite {
                    scope: CONFIRMATION.into(),
                    key: confirmation.token.into(),
                    expected: ExpectedRevision::Missing,
                    sort_key: confirmation.created_at_ms as i64,
                    value: serde_json::json!({
                        "identity": confirmation.identity,
                        "operation": confirmation.operation,
                        "fingerprint": confirmation.fingerprint,
                        "summary": confirmation.summary,
                        "createdAtMs": confirmation.created_at_ms,
                        "expiresAtMs": confirmation.expires_at_ms,
                        "consumed": false,
                    }),
                })])
                .map(|_| ())
                .map_err(|_| "cannot store confirmation");
        }
        let db = self.local()?;
        let summary = serde_json::to_string(confirmation.summary)
            .map_err(|_| "cannot encode confirmation")?;
        db.execute(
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
        if let Backend::Shared(shared) = &self.backend {
            let Some(record) = shared
                .get_record(CONFIRMATION, token)
                .map_err(|_| "cannot read confirmation")?
            else {
                return Ok(None);
            };
            let value = record.value;
            return Ok(Some(Confirmation {
                identity: value["identity"]
                    .as_str()
                    .ok_or("cannot read confirmation")?
                    .to_owned(),
                operation: value["operation"]
                    .as_str()
                    .ok_or("cannot read confirmation")?
                    .to_owned(),
                fingerprint: value["fingerprint"]
                    .as_str()
                    .ok_or("cannot read confirmation")?
                    .to_owned(),
                expires_at_ms: value["expiresAtMs"]
                    .as_u64()
                    .ok_or("cannot read confirmation")?,
                consumed: value["consumed"].as_bool().unwrap_or(false),
            }));
        }
        let db = self.local()?;
        db.query_row(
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
        if let Backend::Shared(shared) = &self.backend {
            for _ in 0..8 {
                let Some(record) = shared
                    .get_record(CONFIRMATION, token)
                    .map_err(|_| "cannot consume confirmation")?
                else {
                    return Ok(false);
                };
                if record.value["consumed"].as_bool().unwrap_or(false) {
                    return Ok(false);
                }
                let mut value = record.value.clone();
                value["consumed"] = Value::Bool(true);
                match shared.mutate_records(&[RecordMutation::Write(RecordWrite {
                    scope: CONFIRMATION.into(),
                    key: token.into(),
                    expected: ExpectedRevision::Revision(record.revision),
                    sort_key: 0,
                    value,
                })]) {
                    Ok(_) => return Ok(true),
                    Err(flowra_store::StoreError::Fenced(_))
                    | Err(flowra_store::StoreError::Conflict(_)) => continue,
                    Err(_) => return Err("cannot consume confirmation"),
                }
            }
            return Ok(false);
        }
        let db = self.local()?;
        let changed = db
            .execute(
                "UPDATE confirmations SET consumed=1 WHERE token=?1 AND consumed=0",
                [token],
            )
            .map_err(|_| "cannot consume confirmation")?;
        Ok(changed == 1)
    }

    pub fn delete_draft(&mut self, id: &str, revision: u64) -> Result<(), &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .mutate_records(&[RecordMutation::Delete(flowra_store::DeleteRecord {
                    scope: DRAFT.into(),
                    key: id.into(),
                    expected: ExpectedRevision::Revision(revision),
                })])
                .map(|_| ())
                .map_err(|e| match e {
                    flowra_store::StoreError::Conflict(_)
                    | flowra_store::StoreError::NotFound(_) => "draft_conflict",
                    _ => "management_store_error",
                });
        }
        match self.local_mut()?.execute(
            "DELETE FROM drafts WHERE id=?1 AND revision=?2",
            params![id, revision],
        ) {
            Ok(1) => Ok(()),
            Ok(_) => Err("draft_conflict"),
            Err(_) => Err("management_store_error"),
        }
    }

    pub fn draft(&self, id: &str) -> Result<Option<Value>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .get_record(DRAFT, id)
                .map(|record| record.map(|record| record.value))
                .map_err(|_| "cannot read draft");
        }
        let db = self.local()?;
        let record: Option<String> = db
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
        if let Backend::Shared(shared) = &self.backend {
            let records = shared
                .list_records(
                    DRAFT,
                    "",
                    RecordOrder::SortDescending,
                    (limit + 1) as u32,
                    offset as u64,
                )
                .map_err(|_| "cannot read drafts")?;
            let mut items: Vec<Value> = records.into_iter().map(|record| record.value).collect();
            let has_more = items.len() > limit;
            items.truncate(limit);
            return Ok((items, has_more));
        }
        let db = self.local()?;
        let mut statement = db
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
        if let Backend::Shared(shared) = &self.backend {
            let existing = shared
                .get_record(DRAFT, id)
                .map_err(|_| "cannot read draft")?;
            let (revision, created_at_ms, expected) = match &existing {
                Some(current) => {
                    let revision = current.revision;
                    if expected_revision != Some(revision) {
                        return Err("draft_conflict");
                    }
                    let created = current.value["createdAtMs"].as_u64().unwrap_or(now_ms);
                    (
                        revision.checked_add(1).ok_or("draft revision exhausted")?,
                        created,
                        ExpectedRevision::Revision(current.revision),
                    )
                }
                None => {
                    if expected_revision.is_some_and(|value| value != 0) {
                        return Err("draft_not_found");
                    }
                    (1, now_ms, ExpectedRevision::Missing)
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
            shared
                .mutate_records(&[RecordMutation::Write(RecordWrite {
                    scope: DRAFT.into(),
                    key: id.into(),
                    expected,
                    sort_key: now_ms as i64,
                    value: value.clone(),
                })])
                .map_err(|_| "draft_conflict")?;
            return Ok(value);
        }
        let db = self.local_mut()?;
        let tx = db.transaction().map_err(|_| "cannot begin draft write")?;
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
        if let Backend::Shared(shared) = &self.backend {
            let (task_id, version) = plan_id
                .rsplit_once('@')
                .and_then(|(task, version)| version.parse::<u64>().ok().map(|v| (task, v)))
                .ok_or("invalid plan id")?;
            // Shared storage addresses records by parsed (task, version); the
            // local backend matches plan_id textually. Reject aliases here so
            // both backends resolve only the canonical `task@version` form.
            if plan_id != format!("{task_id}@{version}") {
                return Ok(None);
            }
            let key = format!("{task_id}|{version:020}");
            let Some(record) = shared
                .get_record(PLAN, &key)
                .map_err(|_| "cannot read plan")?
            else {
                return Ok(None);
            };
            let value = record
                .value
                .get("record")
                .cloned()
                .ok_or("invalid plan record")?;
            return Ok(Some(value));
        }
        let db = self.local()?;
        let record: Option<String> = db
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
        if let Backend::Shared(shared) = &self.backend {
            let records = shared
                .list_records(
                    PLAN,
                    &format!("{task_id}|"),
                    RecordOrder::SortDescending,
                    1,
                    0,
                )
                .map_err(|_| "cannot read plan")?;
            let Some(record) = records.into_iter().next() else {
                return Ok(None);
            };
            let version = record.value["version"]
                .as_u64()
                .ok_or("invalid plan record")?;
            let digest = record.value["digest"]
                .as_str()
                .ok_or("invalid plan record")?
                .to_owned();
            let value = record
                .value
                .get("record")
                .cloned()
                .ok_or("invalid plan record")?;
            return Ok(Some((version, digest, value)));
        }
        let db = self.local()?;
        let row: Option<(i64, String, String)> = db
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
        if let Backend::Shared(shared) = &self.backend {
            for _ in 0..16 {
                let latest = shared
                    .list_records(
                        PLAN,
                        &format!("{task_id}|"),
                        RecordOrder::SortDescending,
                        1,
                        0,
                    )
                    .map_err(|_| "cannot read plan")?;
                if let Some(latest) = latest.first() {
                    let latest_version = latest.value["version"]
                        .as_u64()
                        .ok_or("invalid plan record")?;
                    let latest_digest = latest.value["digest"]
                        .as_str()
                        .ok_or("invalid plan record")?;
                    if latest_digest == plan.digest {
                        let existing = latest
                            .value
                            .get("record")
                            .cloned()
                            .ok_or("invalid plan record")?;
                        let _ = latest_version;
                        return Ok((existing, false));
                    }
                    let version = latest_version
                        .checked_add(1)
                        .ok_or("plan version exhausted")?;
                    return match shared
                        .mutate_records(&[RecordMutation::Write(RecordWrite {
                            scope: PLAN.into(),
                            key: format!("{task_id}|{version:020}"),
                            expected: ExpectedRevision::Missing,
                            sort_key: version as i64,
                            value: plan_storage_value(plan, task_id, version, identity, now_ms),
                        })])
                        .map(|_| {
                            let record =
                                plan_runtime_value(plan, task_id, version, identity, now_ms);
                            (record, true)
                        }) {
                        Ok(result) => Ok(result),
                        Err(flowra_store::StoreError::Conflict(_))
                        | Err(flowra_store::StoreError::Fenced(_)) => continue,
                        Err(_) => Err("cannot store plan"),
                    };
                }
                let version = 1;
                let value = plan_storage_value(plan, task_id, version, identity, now_ms);
                return match shared.mutate_records(&[RecordMutation::Write(RecordWrite {
                    scope: PLAN.into(),
                    key: format!("{task_id}|{version:020}"),
                    expected: ExpectedRevision::Missing,
                    sort_key: version as i64,
                    value,
                })]) {
                    Ok(_) => Ok((
                        plan_runtime_value(plan, task_id, version, identity, now_ms),
                        true,
                    )),
                    Err(flowra_store::StoreError::Conflict(_))
                    | Err(flowra_store::StoreError::Fenced(_)) => continue,
                    Err(_) => Err("cannot store plan"),
                };
            }
            return Err("plan publish contention");
        }
        let db = self.local_mut()?;
        let tx = db.transaction().map_err(|_| "cannot begin plan write")?;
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
        if let Backend::Shared(shared) = &self.backend {
            let prefix = task_id.map(|task| format!("{task}|")).unwrap_or_default();
            let mut items: Vec<Value> = list_all(shared, PLAN, &prefix)?
                .into_iter()
                .filter_map(|record| record.value.get("record").cloned())
                .collect();
            items.sort_by(|left, right| {
                left["taskId"]
                    .as_str()
                    .cmp(&right["taskId"].as_str())
                    .then_with(|| right["version"].as_u64().cmp(&left["version"].as_u64()))
            });
            let total = items.len();
            let items: Vec<Value> = items.into_iter().skip(offset).take(limit).collect();
            let has_more = offset.saturating_add(items.len()) < total;
            return Ok((items, has_more));
        }
        let db = self.local()?;
        let mut items = Vec::new();
        match task_id {
            Some(task_id) => {
                let mut statement = db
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
                let mut statement = db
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

    pub fn shared_sync(&self) -> bool {
        matches!(self.backend, Backend::Shared(_)) && self.checkpoints.is_some()
    }

    pub fn lifecycle(&self, id: &str) -> Result<Value, &'static str> {
        let Backend::Shared(shared) = &self.backend else {
            return Ok(Value::Null);
        };
        let usage = shared
            .get_record(flowra_store::lifecycle::USAGE, id)
            .map_err(|_| "storage_unavailable")?
            .map(|r| r.value)
            .unwrap_or_else(|| serde_json::json!({"bytes":0,"items":0}));
        let p = shared.lifecycle;
        let bytes = usage["maxBytes"].as_u64().unwrap_or(p.max_bytes);
        let items = usage["maxItems"].as_u64().unwrap_or(p.max_items);
        let warning = usage["denied"] == true
            || usage["bytes"]
                .as_u64()
                .unwrap_or(u64::MAX)
                .saturating_mul(5)
                >= bytes.saturating_mul(4)
            || usage["items"]
                .as_u64()
                .unwrap_or(u64::MAX)
                .saturating_mul(5)
                >= items.saturating_mul(4);
        Ok(
            serde_json::json!({"usage":usage,"policy":p,"checkpointHistory":shared.sync_checkpoint_history,
            "warning":warning}),
        )
    }

    pub fn sync_record(&self, id: &str) -> Result<Option<(Value, Option<u64>)>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .get_record(SYNC, id)
                .map(|record| record.map(|record| (record.value, Some(record.revision))))
                .map_err(|_| "sync_store_error");
        }
        let db = self.local()?;
        let row: Option<(String, u64)> = db
            .query_row(
                "SELECT record, revision FROM sync_tasks WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| "sync_store_error")?;
        row.map(|(text, revision)| {
            serde_json::from_str(&text)
                .map(|v| (v, Some(revision)))
                .map_err(|_| "sync_store_corrupt")
        })
        .transpose()
    }

    pub fn sync_records(&self) -> Result<Vec<(Value, Option<u64>)>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let mut values: Vec<_> = list_all(shared, SYNC, "")
                .map_err(|_| "sync_store_error")?
                .into_iter()
                .map(|record| (record.value, Some(record.revision)))
                .collect();
            values.sort_by(|(left, _), (right, _)| {
                right["updatedAtMs"]
                    .as_i64()
                    .unwrap_or(0)
                    .cmp(&left["updatedAtMs"].as_i64().unwrap_or(0))
                    .then_with(|| {
                        left["id"]
                            .as_str()
                            .unwrap_or("")
                            .cmp(right["id"].as_str().unwrap_or(""))
                    })
            });
            return Ok(values);
        }
        let db = self.local()?;
        let mut statement = db
            .prepare("SELECT record, revision FROM sync_tasks ORDER BY updated_at_ms DESC, id")
            .map_err(|_| "sync_store_error")?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
            })
            .map_err(|_| "sync_store_error")?;
        let mut records = Vec::new();
        for row in rows {
            let (text, revision) = row.map_err(|_| "sync_store_error")?;
            records.push((
                serde_json::from_str(&text).map_err(|_| "sync_store_corrupt")?,
                Some(revision),
            ));
        }
        Ok(records)
    }

    /// Publish a parent and its changed children under one CAS boundary.
    /// An interrupted or stale discovery must never leave orphan members.
    pub fn save_sync_group(
        &self,
        records: &[(Value, Option<u64>)],
    ) -> Result<Option<u64>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let mut mutations = Vec::with_capacity(records.len());
            for (record, revision) in records {
                let id = record["id"].as_str().ok_or("sync_encode_error")?;
                let mut write = Self::record_write(
                    SYNC,
                    id,
                    record.clone(),
                    record["updatedAtMs"].as_i64().unwrap_or(0),
                );
                write.expected =
                    revision.map_or(ExpectedRevision::Missing, ExpectedRevision::Revision);
                mutations.push(RecordMutation::Write(write));
            }
            return shared
                .mutate_records(&mutations)
                .map_err(|error| match error {
                    flowra_store::StoreError::Fenced(_) => SYNC_STALE_REVISION,
                    _ => "sync_store_error",
                })?
                .into_iter()
                .next()
                .flatten()
                .map(|record| Some(record.revision))
                .ok_or("sync_store_error");
        }
        let transaction = self
            .local()?
            .unchecked_transaction()
            .map_err(|_| "sync_store_error")?;
        let mut parent = None;
        for (index, (record, revision)) in records.iter().enumerate() {
            let saved = self.save_sync_record(record, *revision, None)?;
            if index == 0 {
                parent = saved;
            }
        }
        transaction.commit().map_err(|_| "sync_store_error")?;
        Ok(parent)
    }

    pub fn save_sync_record(
        &self,
        record: &Value,
        revision: Option<u64>,
        checkpoint: Option<RecordMutation>,
    ) -> Result<Option<u64>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let id = record["id"].as_str().ok_or("sync_encode_error")?;
            let sort_key = record["updatedAtMs"].as_i64().unwrap_or(0);
            let mut write = Self::record_write(SYNC, id, record.clone(), sort_key);
            write.expected = revision.map_or(ExpectedRevision::Missing, ExpectedRevision::Revision);
            let sync_only = checkpoint.is_none();
            let mut mutations = vec![RecordMutation::Write(write)];
            mutations.extend(checkpoint);
            return shared
                .mutate_records(&mutations)
                .map_err(|error| match error {
                    flowra_store::StoreError::Fenced(_) if sync_only && revision.is_some() => {
                        SYNC_STALE_REVISION
                    }
                    _ => "sync_store_error",
                })?
                .into_iter()
                .next()
                .flatten()
                .map(|record| Some(record.revision))
                .ok_or("sync_store_error");
        }
        if checkpoint.is_some() {
            return Err("shared_storage_required");
        }
        let db = self.local()?;
        let text = serde_json::to_string(record).map_err(|_| "sync_encode_error")?;
        // The JSON revision tracks configuration edits only. Use the existing
        // SQL column as a write counter, seeded by the value on older rows.
        let id = record["id"].as_str().ok_or("sync_encode_error")?;
        let status = record["status"].as_str().unwrap_or("draft");
        let updated = record["updatedAtMs"].as_i64().unwrap_or(0);
        let next = revision
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("sync_store_error")?;
        let changed = match revision {
            Some(expected) => db.execute(
                "UPDATE sync_tasks SET revision=?2, status=?3, updated_at_ms=?4, record=?5
                 WHERE id=?1 AND revision=?6",
                params![id, next, status, updated, text, expected],
            ),
            None => db.execute(
                "INSERT INTO sync_tasks(id, revision, status, updated_at_ms, record)
                 VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(id) DO NOTHING",
                params![id, next, status, updated, text],
            ),
        }
        .map_err(|_| "sync_store_error")?;
        if changed == 0 {
            return Err(SYNC_STALE_REVISION);
        }
        Ok(Some(next))
    }

    pub fn connection_record(
        &self,
        id: &str,
    ) -> Result<Option<(Value, Option<u64>)>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .get_record(CONNECTION, id)
                .map(|record| record.map(|record| (record.value, Some(record.revision))))
                .map_err(|_| "connection_store_error");
        }
        let db = self.local()?;
        let row: Option<(String, u64)> = db
            .query_row(
                "SELECT record, revision FROM connections WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| "connection_store_error")?;
        row.map(|(text, revision)| {
            serde_json::from_str(&text)
                .map(|value| (value, Some(revision)))
                .map_err(|_| "connection_store_corrupt")
        })
        .transpose()
    }

    pub fn connection_records(&self) -> Result<Vec<(Value, Option<u64>)>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let mut values: Vec<_> = list_all(shared, CONNECTION, "")
                .map_err(|_| "connection_store_error")?
                .into_iter()
                .map(|record| (record.value, Some(record.revision)))
                .collect();
            values.sort_by(|(left, _), (right, _)| {
                right["updatedAtMs"]
                    .as_i64()
                    .unwrap_or(0)
                    .cmp(&left["updatedAtMs"].as_i64().unwrap_or(0))
                    .then_with(|| {
                        left["id"]
                            .as_str()
                            .unwrap_or("")
                            .cmp(right["id"].as_str().unwrap_or(""))
                    })
            });
            return Ok(values);
        }
        let db = self.local()?;
        let mut statement = db
            .prepare("SELECT record, revision FROM connections ORDER BY updated_at_ms DESC, id")
            .map_err(|_| "connection_store_error")?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
            })
            .map_err(|_| "connection_store_error")?;
        let mut records = Vec::new();
        for row in rows {
            let (text, revision) = row.map_err(|_| "connection_store_error")?;
            records.push((
                serde_json::from_str(&text).map_err(|_| "connection_store_corrupt")?,
                Some(revision),
            ));
        }
        Ok(records)
    }

    pub fn save_connection_record(
        &self,
        record: &Value,
        revision: Option<u64>,
    ) -> Result<Option<u64>, &'static str> {
        let id = record["id"].as_str().ok_or("connection_encode_error")?;
        let updated = record["updatedAtMs"].as_i64().unwrap_or(0);
        if let Backend::Shared(shared) = &self.backend {
            let mut write = Self::record_write(CONNECTION, id, record.clone(), updated);
            write.expected = revision.map_or(ExpectedRevision::Missing, ExpectedRevision::Revision);
            return shared
                .mutate_records(&[RecordMutation::Write(write)])
                .map_err(|error| match error {
                    flowra_store::StoreError::Fenced(_) => CONNECTION_STALE_REVISION,
                    _ => "connection_store_error",
                })?
                .into_iter()
                .next()
                .flatten()
                .map(|record| Some(record.revision))
                .ok_or("connection_store_error");
        }
        let db = self.local()?;
        let text = serde_json::to_string(record).map_err(|_| "connection_encode_error")?;
        let name = record["name"].as_str().unwrap_or("");
        let side = record["side"].as_str().unwrap_or("");
        let next = revision
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("connection_store_error")?;
        let changed = match revision {
            Some(expected) => db.execute(
                "UPDATE connections SET revision=?2, name=?3, side=?4, updated_at_ms=?5, record=?6
                 WHERE id=?1 AND revision=?7",
                params![id, next, name, side, updated, text, expected],
            ),
            None => db.execute(
                "INSERT INTO connections(id, revision, name, side, updated_at_ms, record)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(id) DO NOTHING",
                params![id, next, name, side, updated, text],
            ),
        }
        .map_err(|_| "connection_store_error")?;
        if changed == 0 {
            return Err(CONNECTION_STALE_REVISION);
        }
        Ok(Some(next))
    }

    pub fn delete_connection_record(
        &self,
        id: &str,
        revision: Option<u64>,
    ) -> Result<(), &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let expected = revision.map_or(ExpectedRevision::Any, ExpectedRevision::Revision);
            return shared
                .mutate_records(&[RecordMutation::Delete(flowra_store::DeleteRecord {
                    scope: CONNECTION.into(),
                    key: id.into(),
                    expected,
                })])
                .map_err(|error| match error {
                    flowra_store::StoreError::Fenced(_) => CONNECTION_STALE_REVISION,
                    _ => "connection_store_error",
                })
                .map(|_| ());
        }
        let db = self.local()?;
        let changed = match revision {
            Some(expected) => db.execute(
                "DELETE FROM connections WHERE id=?1 AND revision=?2",
                params![id, expected],
            ),
            None => db.execute("DELETE FROM connections WHERE id=?1", [id]),
        }
        .map_err(|_| "connection_store_error")?;
        if changed == 0 {
            return Err(CONNECTION_STALE_REVISION);
        }
        Ok(())
    }

    /// Latest maintenance record for one node (durable across restarts).
    pub fn maintenance_record(
        &self,
        id: &str,
    ) -> Result<Option<(Value, Option<u64>)>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            return shared
                .get_record(MAINTENANCE, id)
                .map(|record| record.map(|record| (record.value, Some(record.revision))))
                .map_err(|_| "maintenance_store_error");
        }
        let db = self.local()?;
        let row: Option<(String, u64)> = db
            .query_row(
                "SELECT record, revision FROM node_maintenance WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|_| "maintenance_store_error")?;
        row.map(|(text, revision)| {
            serde_json::from_str(&text)
                .map(|value| (value, Some(revision)))
                .map_err(|_| "maintenance_store_corrupt")
        })
        .transpose()
    }

    pub fn maintenance_records(&self) -> Result<Vec<(Value, Option<u64>)>, &'static str> {
        if let Backend::Shared(shared) = &self.backend {
            let mut values: Vec<_> = list_all(shared, MAINTENANCE, "")
                .map_err(|_| "maintenance_store_error")?
                .into_iter()
                .map(|record| (record.value, Some(record.revision)))
                .collect();
            values.sort_by(|(left, _), (right, _)| {
                left["id"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(right["id"].as_str().unwrap_or(""))
            });
            return Ok(values);
        }
        let db = self.local()?;
        let mut statement = db
            .prepare("SELECT record, revision FROM node_maintenance ORDER BY id")
            .map_err(|_| "maintenance_store_error")?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
            })
            .map_err(|_| "maintenance_store_error")?;
        let mut records = Vec::new();
        for row in rows {
            let (text, revision) = row.map_err(|_| "maintenance_store_error")?;
            records.push((
                serde_json::from_str(&text).map_err(|_| "maintenance_store_corrupt")?,
                Some(revision),
            ));
        }
        Ok(records)
    }

    /// Persist one node's maintenance state with an optimistic revision. The
    /// caller serializes read/check/write through the management API, so a
    /// concurrent operator update becomes `maintenance_stale_revision`.
    pub fn save_maintenance_record(
        &self,
        record: &Value,
        revision: Option<u64>,
    ) -> Result<Option<u64>, &'static str> {
        let id = record["id"].as_str().ok_or("maintenance_encode_error")?;
        let state = record["state"].as_str().unwrap_or("active");
        let updated = record["updatedAtMs"].as_i64().unwrap_or(0);
        if let Backend::Shared(shared) = &self.backend {
            let mut write = Self::record_write(MAINTENANCE, id, record.clone(), updated);
            write.expected = revision.map_or(ExpectedRevision::Missing, ExpectedRevision::Revision);
            return shared
                .mutate_records(&[RecordMutation::Write(write)])
                .map_err(|error| match error {
                    flowra_store::StoreError::Fenced(_) => "maintenance_stale_revision",
                    _ => "maintenance_store_error",
                })?
                .into_iter()
                .next()
                .flatten()
                .map(|record| Some(record.revision))
                .ok_or("maintenance_store_error");
        }
        let db = self.local()?;
        let text = serde_json::to_string(record).map_err(|_| "maintenance_encode_error")?;
        let next = revision
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("maintenance_store_error")?;
        let changed = match revision {
            Some(expected) => db.execute(
                "UPDATE node_maintenance SET revision=?2, state=?3, updated_at_ms=?4, record=?5
                 WHERE id=?1 AND revision=?6",
                params![id, next, state, updated, text, expected],
            ),
            None => db.execute(
                "INSERT INTO node_maintenance(id, revision, state, updated_at_ms, record)
                 VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(id) DO NOTHING",
                params![id, next, state, updated, text],
            ),
        }
        .map_err(|_| "maintenance_store_error")?;
        if changed == 0 {
            return Err("maintenance_stale_revision");
        }
        Ok(Some(next))
    }

    /// Audit search newest-first with server-side filtering and pagination.
    /// Local SQL scans matching rows; shared storage walks durable audit
    /// blocks backwards so archived events stay searchable.
    pub fn search_events(&self, query: &EventQuery<'_>) -> Result<EventPage, &'static str> {
        let offset = query.page.saturating_sub(1).saturating_mul(query.limit);
        if let Backend::Shared(shared) = &self.backend {
            let high = audit::head(shared)?;
            let mut matches: Vec<Value> = Vec::new();
            let mut scanned = 0u64;
            let mut limited = false;
            let mut cursor = high;
            while cursor > 0 {
                let block = audit::page(shared, cursor)?;
                let first = (cursor / 100 * 100).max(1);
                for value in block.iter().rev() {
                    let Some(seq) = value["seq"].as_u64() else {
                        return Err("audit_gap");
                    };
                    if seq > cursor {
                        continue;
                    }
                    if scanned >= MAX_EVENT_SCAN {
                        limited = true;
                        break;
                    }
                    scanned += 1;
                    if event_matches(value, query) {
                        matches.push(value.clone());
                    }
                }
                if limited || first <= 1 {
                    break;
                }
                cursor = first - 1;
            }
            let matched = matches.len();
            let start = offset.min(matched);
            let end = offset.saturating_add(query.limit).min(matched);
            let items = matches[start..end].to_vec();
            let total = (!limited).then_some(matched as u64);
            let has_more = limited || end < matched;
            return Ok(EventPage {
                items,
                total,
                scanned,
                scan_limited: limited,
                has_more,
            });
        }
        let db = self.local()?;
        let mut statement = db
            .prepare(
                "SELECT seq, timestamp_ms, identity, operation, request_id,
                        resource_type, resource_id, outcome, detail, dry_run
                 FROM events
                 WHERE (?1 IS NULL OR identity=?1)
                   AND (?2 IS NULL OR operation=?2)
                   AND (?3 IS NULL OR outcome=?3)
                   AND (?4 IS NULL OR resource_type=?4)
                   AND (?5 IS NULL OR resource_id=?5)
                   AND (?6 IS NULL OR request_id=?6)
                   AND (?7 IS NULL OR timestamp_ms>=?7)
                   AND (?8 IS NULL OR timestamp_ms<=?8)
                 ORDER BY seq DESC LIMIT ?9 OFFSET ?10",
            )
            .map_err(|_| "cannot read events")?;
        let rows = statement
            .query_map(
                params![
                    query.identity,
                    query.operation,
                    query.outcome,
                    query.resource_type,
                    query.resource_id,
                    query.request_id,
                    query.from_ms.map(|v| v as i64),
                    query.to_ms.map(|v| v as i64),
                    (query.limit + 1) as i64,
                    offset as i64
                ],
                event_row,
            )
            .map_err(|_| "cannot read events")?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row.map_err(|_| "cannot read events")??);
        }
        let has_more = items.len() > query.limit;
        items.truncate(query.limit);
        let mut count_statement = db
            .prepare(
                "SELECT count(*) FROM events
                 WHERE (?1 IS NULL OR identity=?1)
                   AND (?2 IS NULL OR operation=?2)
                   AND (?3 IS NULL OR outcome=?3)
                   AND (?4 IS NULL OR resource_type=?4)
                   AND (?5 IS NULL OR resource_id=?5)
                   AND (?6 IS NULL OR request_id=?6)
                   AND (?7 IS NULL OR timestamp_ms>=?7)
                   AND (?8 IS NULL OR timestamp_ms<=?8)",
            )
            .map_err(|_| "cannot read events")?;
        let total: i64 = count_statement
            .query_row(
                params![
                    query.identity,
                    query.operation,
                    query.outcome,
                    query.resource_type,
                    query.resource_id,
                    query.request_id,
                    query.from_ms.map(|v| v as i64),
                    query.to_ms.map(|v| v as i64),
                ],
                |row| row.get(0),
            )
            .map_err(|_| "cannot read events")?;
        let total = u64::try_from(total).unwrap_or(0);
        Ok(EventPage {
            items,
            total: Some(total),
            scanned: total,
            scan_limited: false,
            has_more,
        })
    }

    /// Retention metadata for the event search page. Shared audit archives
    /// stay searchable after hot rows are removed; local SQLite keeps all rows
    /// until the future T17/T38 retention governance runs.
    pub fn event_retention(&self) -> Result<Value, &'static str> {
        let (events, oldest, newest) = if let Backend::Shared(shared) = &self.backend {
            let head = audit::head(shared)?;
            let oldest = if head == 0 {
                None
            } else {
                audit::event(shared, 1)?.and_then(|value| value["timestampMs"].as_u64())
            };
            let newest = if head == 0 {
                None
            } else {
                audit::event(shared, head)?.and_then(|value| value["timestampMs"].as_u64())
            };
            (head, oldest, newest)
        } else {
            let db = self.local()?;
            db.query_row(
                "SELECT count(*), min(timestamp_ms), max(timestamp_ms) FROM events",
                [],
                |row| {
                    Ok((
                        row.get::<_, u64>(0)?,
                        row.get::<_, Option<u64>>(1)?,
                        row.get::<_, Option<u64>>(2)?,
                    ))
                },
            )
            .map_err(|_| "cannot read events")?
        };
        let stats = self.audit_stats()?;
        let archived = stats
            .as_ref()
            .and_then(|value| value["archived"].as_u64())
            .unwrap_or(0);
        let hot = stats
            .as_ref()
            .and_then(|value| value["hot"].as_u64())
            .unwrap_or(events.saturating_sub(archived));
        Ok(serde_json::json!({
            "available": events > 0,
            "events": events,
            "archived": archived,
            "hot": hot,
            "capacity": stats.as_ref().and_then(|value| value["capacity"].as_u64()),
            "warning": stats.as_ref().and_then(|value| value["warning"].as_u64()).unwrap_or(0) == 1,
            "oldestAtMs": oldest,
            "newestAtMs": newest,
            "basis": "createdAtMs",
            "source": if matches!(&self.backend, Backend::Shared(_)) { "shared_audit" } else { "local_audit" },
            "note": "保留范围按当前可检索审计记录计算；共享存储归档后的块仍可检索，本地存储保留全部事件。容量与清理策略由 T17/T38 统一治理。",
        }))
    }
}

fn list_all(
    shared: &Arc<SharedBackend>,
    scope: &str,
    prefix: &str,
) -> Result<Vec<Record>, &'static str> {
    const PAGE: u32 = 1000;
    let mut result = Vec::new();
    let mut offset = 0u64;
    loop {
        let page = shared
            .list_records(scope, prefix, RecordOrder::OrdinalAscending, PAGE, offset)
            .map_err(|_| "cannot read management store")?;
        let count = page.len();
        result.extend(page);
        if count < PAGE as usize {
            return Ok(result);
        }
        offset = offset
            .checked_add(count as u64)
            .ok_or("store page overflow")?;
    }
}

fn normalize_operation(value: Value) -> Value {
    value
}

fn plan_runtime_value(
    plan: &CompiledPlan,
    task_id: &str,
    version: u64,
    identity: &str,
    now_ms: u64,
) -> Value {
    let plan_id = format!("{task_id}@{version}");
    let mut value = serde_json::to_value(plan).expect("compiled plans are serializable");
    if let Some(object) = value.as_object_mut() {
        object.insert("planId".into(), Value::String(plan_id));
        object.insert("version".into(), Value::from(version));
        object.insert("publishedAtMs".into(), Value::from(now_ms));
        object.insert("publishedBy".into(), Value::String(identity.to_owned()));
    }
    value
}

fn plan_storage_value(
    plan: &CompiledPlan,
    task_id: &str,
    version: u64,
    identity: &str,
    now_ms: u64,
) -> Value {
    serde_json::json!({
        "version": version,
        "digest": plan.digest,
        "record": plan_runtime_value(plan, task_id, version, identity, now_ms),
    })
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
    fn local_sync_upgrade_uses_legacy_revision_without_changing_the_draft() {
        let db = store();
        let value = json!({"id":"orders","revision":7,"pollIntervalMs":500});
        db.local()
            .unwrap()
            .execute(
                "INSERT INTO sync_tasks VALUES ('orders', 7, 'draft', 11, ?1)",
                [value.to_string()],
            )
            .unwrap();
        let (draft, version) = db.sync_record("orders").unwrap().unwrap();
        assert_eq!(version, Some(7));
        assert_eq!(db.save_sync_record(&draft, version, None), Ok(Some(8)));
        assert_eq!(
            db.save_sync_record(&draft, None, None),
            Err(SYNC_STALE_REVISION)
        );
        assert_eq!(
            db.save_sync_record(&draft, version, None),
            Err(SYNC_STALE_REVISION)
        );
        assert_eq!(db.sync_records().unwrap(), vec![(value, Some(8))]);
    }

    #[test]
    fn interrupted_group_write_rolls_back_the_whole_catalog() {
        let db = store();
        let parent = json!({"id":"g","groupTables":["*"]});
        let revision = db.save_sync_record(&parent, None, None).unwrap();
        let writes = [
            (json!({"id":"g","groupTables":["a","b"]}), revision),
            (json!({"id":"g.t0","table":"a"}), None),
            (json!({"table":"b"}), None),
        ];
        assert_eq!(
            db.save_sync_group(&writes).unwrap_err(),
            "sync_encode_error"
        );
        assert_eq!(db.sync_record("g").unwrap().unwrap().0, parent);
        assert!(db.sync_record("g.t0").unwrap().is_none());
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
        assert_eq!(db.delete_draft("draft-1", 1), Err("draft_conflict"));
        assert!(db.draft("draft-1").unwrap().is_some());
        db.delete_draft("draft-1", 2).unwrap();
        assert!(db.draft("draft-1").unwrap().is_none());
        assert_eq!(db.delete_draft("draft-1", 2), Err("draft_conflict"));
        assert_eq!(db.list_drafts(5, 0).unwrap().0.len(), 1);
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
        assert_eq!(version, 6);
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
        assert_eq!(version, 6);
        let marker: i64 = db
            .query_row("SELECT value FROM legacy_marker", [], |row| row.get(0))
            .unwrap();
        assert_eq!(marker, 9);
    }

    #[test]
    fn failed_schema_upgrade_rolls_back_and_preserves_existing_data() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("v3-upgrade-fails.sqlite");
        let event = EventRecord {
            timestamp_ms: 1,
            identity: "admin".into(),
            operation: "f23.upgrade".into(),
            request_id: Some("upgrade-1".into()),
            resource_type: None,
            resource_id: None,
            outcome: "ok".into(),
            detail: None,
            dry_run: false,
        };
        {
            let mut store = Store::open(&path).unwrap();
            store.record_event(&event).unwrap();
            store
                .save_draft(
                    "draft-keep",
                    json!({"name": "keep", "nodes": [], "edges": []}),
                    None,
                    1,
                )
                .unwrap();
        }
        // A v3 store whose next migration cannot create its index because a
        // pre-existing object already owns that name.
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "DROP TABLE sync_tasks;
             PRAGMA user_version=3;
             CREATE VIEW sync_tasks_updated AS SELECT 1;",
        )
        .unwrap();
        drop(db);
        for _ in 0..2 {
            assert_eq!(
                Store::open(&path).err().unwrap(),
                "cannot migrate management store"
            );
        }
        let db = Connection::open(&path).unwrap();
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 3, "a failed upgrade must not advance user_version");
        let new_table: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema
                 WHERE type='table' AND name='sync_tasks'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            new_table, 0,
            "a failed upgrade must roll back its partial DDL"
        );
        let conflicting: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema
                 WHERE type='view' AND name='sync_tasks_updated'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(conflicting, 1);
        let events: i64 = db
            .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(events, 1);
        let draft: String = db
            .query_row(
                "SELECT record FROM drafts WHERE id='draft-keep'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(draft.contains("keep"));
        drop(db);

        // Removing the offending object lets the same upgrade complete, and
        // the old rows are still readable.
        let db = Connection::open(&path).unwrap();
        db.execute_batch("DROP VIEW sync_tasks_updated;").unwrap();
        drop(db);
        let store = Store::open(&path).unwrap();
        let events = store.list_events(0, None, None, None, 10).unwrap().0;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["operation"], "f23.upgrade");
        assert_eq!(store.draft("draft-keep").unwrap().unwrap()["name"], "keep");
        let db = Connection::open(&path).unwrap();
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 6);
        let index: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema
                 WHERE type='index' AND name='sync_tasks_updated'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(index, 1);
    }

    #[test]
    fn newer_or_foreign_store_versions_are_rejected_without_touching_data() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("future.sqlite");
        let event = EventRecord {
            timestamp_ms: 1,
            identity: "admin".into(),
            operation: "f23.future".into(),
            request_id: None,
            resource_type: None,
            resource_id: None,
            outcome: "ok".into(),
            detail: None,
            dry_run: false,
        };
        {
            let mut store = Store::open(&path).unwrap();
            store.record_event(&event).unwrap();
        }
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE future_marker (value INTEGER);
             INSERT INTO future_marker VALUES (7);
             PRAGMA user_version=7;",
        )
        .unwrap();
        drop(db);
        for _ in 0..2 {
            assert_eq!(
                Store::open(&path).err().unwrap(),
                "unsupported management store version"
            );
        }
        let db = Connection::open(&path).unwrap();
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 7, "a rejected newer store must stay untouched");
        let marker: i64 = db
            .query_row("SELECT value FROM future_marker", [], |row| row.get(0))
            .unwrap();
        assert_eq!(marker, 7);
        let events: i64 = db
            .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(events, 1);
        // The rejection itself did not damage the existing rows: a compatible
        // schema marker can read them without a re-migration.
        db.execute_batch("PRAGMA user_version=6;").unwrap();
        drop(db);
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.list_events(0, None, None, None, 10).unwrap().0.len(),
            1
        );

        // A foreign application id is not a management store even when the
        // user_version looks current; opening it must not migrate or modify it.
        let foreign = tmp.path().join("foreign.sqlite");
        drop(Store::open(&foreign).unwrap());
        let db = Connection::open(&foreign).unwrap();
        db.execute_batch("PRAGMA application_id=12345;").unwrap();
        drop(db);
        assert_eq!(
            Store::open(&foreign).err().unwrap(),
            "unsupported management store version"
        );
        let db = Connection::open(&foreign).unwrap();
        let app: i64 = db
            .query_row("PRAGMA application_id", [], |row| row.get(0))
            .unwrap();
        assert_eq!(app, 12345);
        let version: i64 = db
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 6);
    }

    #[test]
    fn maintenance_records_survive_reopen_and_reject_stale_revision() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("t08.sqlite");
        let record = |state: &str, revision: u64| {
            json!({
                "id": "worker-a",
                "state": state,
                "sinceMs": 100,
                "updatedAtMs": 100 + revision,
                "reason": "演练",
                "actor": "admin",
                "requestId": format!("req-{revision}"),
                "operationId": format!("op-{revision}"),
                "confirmed": true,
                "history": [{"action":"drain","state":state,"requestId":format!("req-{revision}")}],
            })
        };
        {
            let store = Store::open(&path).unwrap();
            assert!(store.maintenance_records().unwrap().is_empty());
            let saved = store
                .save_maintenance_record(&record("draining", 1), None)
                .unwrap();
            assert_eq!(saved, Some(1));
        }
        let store = Store::open(&path).unwrap();
        let (value, revision) = store.maintenance_record("worker-a").unwrap().unwrap();
        assert_eq!(value["state"], "draining");
        assert_eq!(value["actor"], "admin");
        assert_eq!(revision, Some(1));
        // Stale revision is fenced; a fresh save moves to active and keeps the
        // bounded history in the same durable record.
        assert_eq!(
            store.save_maintenance_record(&record("active", 2), Some(0)),
            Err("maintenance_stale_revision")
        );
        assert_eq!(
            store.save_maintenance_record(&record("active", 2), Some(1)),
            Ok(Some(2))
        );
        let records = store.maintenance_records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0["state"], "active");
    }

    #[test]
    fn event_search_filters_time_outcome_request_and_keeps_newest_first() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = Store::open(&tmp.path().join("events.sqlite")).unwrap();
        let event = |operation: &str,
                     outcome: &str,
                     request_id: &str,
                     stamp: u64,
                     resource: Option<&str>| {
            EventRecord {
                timestamp_ms: stamp,
                identity: "admin".into(),
                operation: operation.into(),
                request_id: Some(request_id.into()),
                resource_type: resource.map(|_| "node".into()),
                resource_id: resource.map(str::to_owned),
                outcome: outcome.into(),
                detail: None,
                dry_run: false,
            }
        };
        for record in [
            event("nodes.drain", "ok", "req-1", 1000, Some("worker-a")),
            event("nodes.drain", "denied", "req-2", 2000, Some("worker-a")),
            event("nodes.drain", "ok", "req-3", 3000, Some("worker-b")),
            event("nodes.resume", "ok", "req-1", 4000, Some("worker-a")),
        ] {
            store.record_event(&record).unwrap();
        }
        #[allow(clippy::too_many_arguments)]
        fn query<'a>(
            operation: Option<&'a str>,
            outcome: Option<&'a str>,
            request_id: Option<&'a str>,
            resource_id: Option<&'a str>,
            from_ms: Option<u64>,
            to_ms: Option<u64>,
            page: usize,
            limit: usize,
        ) -> EventQuery<'a> {
            EventQuery {
                identity: None,
                operation,
                outcome,
                resource_type: None,
                resource_id,
                request_id,
                from_ms,
                to_ms,
                page,
                limit,
            }
        }
        let all = store
            .search_events(&query(
                Some("nodes.drain"),
                None,
                None,
                None,
                None,
                None,
                1,
                10,
            ))
            .unwrap();
        assert_eq!(all.total, Some(3));
        assert_eq!(
            all.items
                .iter()
                .map(|item| item["seq"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            vec![3, 2, 1],
            "newest matching event must be first"
        );
        let page = store
            .search_events(&query(
                Some("nodes.drain"),
                None,
                None,
                None,
                None,
                None,
                2,
                2,
            ))
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0]["seq"], 1);
        assert!(!page.has_more);
        let by_outcome = store
            .search_events(&query(None, Some("denied"), None, None, None, None, 1, 10))
            .unwrap();
        assert_eq!(by_outcome.items.len(), 1);
        assert_eq!(by_outcome.items[0]["requestId"], "req-2");
        let by_request = store
            .search_events(&query(None, None, Some("req-1"), None, None, None, 1, 10))
            .unwrap();
        assert_eq!(by_request.items.len(), 2);
        assert_eq!(by_request.items[0]["operation"], "nodes.resume");
        let by_time = store
            .search_events(&query(
                None,
                None,
                None,
                Some("worker-a"),
                Some(1500),
                Some(3500),
                1,
                10,
            ))
            .unwrap();
        assert_eq!(by_time.items.len(), 1);
        assert_eq!(by_time.items[0]["seq"], 2);
        let retention = store.event_retention().unwrap();
        assert_eq!(retention["available"], true);
        assert_eq!(retention["events"], 4);
        assert_eq!(retention["oldestAtMs"], 1000);
        assert_eq!(retention["newestAtMs"], 4000);
    }
}
