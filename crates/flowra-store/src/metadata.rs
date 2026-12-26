//! Versioned production metadata stored in PostgreSQL.
//!
//! P02a defines the adapter and schema contract for the metadata classes that
//! must be shared across Coordinator/Worker hosts: plans, jobs, sync tasks,
//! commit decisions, idempotency records, audit events, (schema v2)
//! content-addressed object references and (schema v3) versioned runtime
//! records.
//!
//! Migrations are explicit and transactional through
//! [`PgMetadataStore::migrate_to`], record a checksum for every applied
//! migration, and provide rollback SQL for controlled downgrade. Readers
//! reject a database that advertises an unknown newer format/schema version.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_postgres::{Client, GenericClient, NoTls, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

mod leadership;
use leadership::CoordinatorLease;

use crate::error::StoreError;
use crate::object::{ObjectKind, canonical_json_sha256_hex, sha256_hex, validate_digest};
use crate::records::{
    ExpectedRevision, Record, RecordMutation, RecordOrder, RuntimeRecordsStore,
    expected_revision_i64, record_list_window, record_order_clause, validate_record_key,
    validate_record_mutations, validate_record_scope, validate_stored_record,
};

/// On-disk metadata format. A database advertising another format version is
/// rejected by this reader.
pub const METADATA_FORMAT_VERSION: i32 = 1;
/// Latest schema version implemented by this crate.
pub const METADATA_LATEST_SCHEMA: i64 = 3;
const MIGRATION_LOCK_KEY: i64 = 0x666c_6f77_7261_6d31;
pub(crate) const MAX_JSON_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_AUDIT_DETAILS_BYTES: usize = 64 * 1024;
pub(crate) const MAX_AUDIT_PAGE: u32 = 1000;

struct Migration {
    version: i64,
    name: &'static str,
    up: &'static str,
    down: &'static str,
}

impl Migration {
    fn checksum(&self) -> String {
        migration_checksum(self.version, self.name, self.up, self.down)
    }
}

fn migration_checksum(version: i64, name: &str, up: &str, down: &str) -> String {
    sha256_hex(format!("{version}\n{name}\n{up}\n----\n{down}").as_bytes())
}

const BOOTSTRAP_SQL: &str = r#"
CREATE TABLE flowra_store_meta (
    id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    format_version integer NOT NULL,
    schema_version bigint NOT NULL CHECK (schema_version >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE flowra_schema_migrations (
    version bigint PRIMARY KEY,
    name text NOT NULL,
    checksum text NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
    applied_at timestamptz NOT NULL DEFAULT now()
);
"#;

const V1_UP: &str = r#"
CREATE TABLE flowra_plans (
    plan_id text NOT NULL,
    task_id text NOT NULL,
    version bigint NOT NULL CHECK (version >= 1),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (plan_id, version),
    UNIQUE (task_id, version)
);
CREATE INDEX flowra_plans_task_latest_idx ON flowra_plans (task_id, version DESC);

CREATE TABLE flowra_jobs (
    job_id text PRIMARY KEY,
    task_id text NOT NULL,
    plan_id text NOT NULL,
    plan_version bigint NOT NULL CHECK (plan_version >= 1),
    generation bigint NOT NULL CHECK (generation >= 1),
    state text NOT NULL,
    plugin_digest text CHECK (plugin_digest IS NULL OR plugin_digest ~ '^[0-9a-f]{64}$'),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE flowra_sync_tasks (
    sync_id text PRIMARY KEY,
    revision bigint NOT NULL CHECK (revision >= 1),
    state text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE flowra_commit_decisions (
    run_id text NOT NULL,
    checkpoint_id text NOT NULL,
    fencing_epoch bigint NOT NULL CHECK (fencing_epoch >= 1),
    decision text NOT NULL CHECK (decision IN ('commit', 'abort')),
    manifest jsonb NOT NULL,
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    decided_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, checkpoint_id)
);
CREATE INDEX flowra_commit_decisions_run_idx ON flowra_commit_decisions (run_id, fencing_epoch);

CREATE TABLE flowra_idempotency (
    scope text NOT NULL,
    key text NOT NULL,
    request_digest text NOT NULL CHECK (request_digest ~ '^[0-9a-f]{64}$'),
    state text NOT NULL CHECK (state IN ('pending', 'completed')),
    response jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    PRIMARY KEY (scope, key),
    CHECK (
        (state = 'pending' AND response IS NULL AND completed_at IS NULL)
        OR (state = 'completed' AND response IS NOT NULL AND completed_at IS NOT NULL)
    )
);

CREATE TABLE flowra_audit (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    actor text NOT NULL,
    action text NOT NULL,
    resource text NOT NULL,
    outcome text NOT NULL,
    correlation_id text,
    details jsonb NOT NULL
);
"#;

const V1_DOWN: &str = r#"
DROP TABLE IF EXISTS flowra_audit;
DROP TABLE IF EXISTS flowra_idempotency;
DROP TABLE IF EXISTS flowra_commit_decisions;
DROP TABLE IF EXISTS flowra_sync_tasks;
DROP TABLE IF EXISTS flowra_jobs;
DROP TABLE IF EXISTS flowra_plans;
DROP TABLE IF EXISTS flowra_schema_migrations;
DROP TABLE IF EXISTS flowra_store_meta;
"#;

const V2_UP: &str = r#"
CREATE TABLE flowra_object_refs (
    owner_kind text NOT NULL,
    owner_id text NOT NULL,
    object_kind text NOT NULL CHECK (object_kind IN ('plugin-package', 'snapshot', 'log-shard', 'checkpoint')),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (owner_kind, owner_id, object_kind, digest)
);
CREATE INDEX flowra_object_refs_digest_idx ON flowra_object_refs (digest);
"#;

const V2_DOWN: &str = r#"
DROP TABLE IF EXISTS flowra_object_refs;
"#;

const V3_UP: &str = r#"
CREATE TABLE flowra_runtime_records (
    scope text COLLATE "C" NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 128),
    key text COLLATE "C" NOT NULL CHECK (octet_length(key) BETWEEN 1 AND 512),
    ordinal bigint GENERATED ALWAYS AS IDENTITY,
    revision bigint NOT NULL CHECK (revision >= 1),
    sort_key bigint NOT NULL,
    value jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key),
    UNIQUE (ordinal)
);
CREATE INDEX flowra_runtime_records_scope_ordinal_idx
    ON flowra_runtime_records (scope, ordinal);
CREATE INDEX flowra_runtime_records_scope_sort_idx
    ON flowra_runtime_records (scope, sort_key DESC, key ASC);
"#;

const V3_DOWN: &str = r#"
DROP TABLE IF EXISTS flowra_runtime_records;
"#;

static MIGRATIONS: [Migration; 3] = [
    Migration {
        version: 1,
        name: "base_metadata",
        up: V1_UP,
        down: V1_DOWN,
    },
    Migration {
        version: 2,
        name: "content_addressed_object_refs",
        up: V2_UP,
        down: V2_DOWN,
    },
    Migration {
        version: 3,
        name: "runtime_records",
        up: V3_UP,
        down: V3_DOWN,
    },
];

const PLAN_COLUMNS: &str = "plan_id, task_id, version, digest, document, \
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS created_at";

const JOB_COLUMNS: &str = "job_id, task_id, plan_id, plan_version, generation, state, plugin_digest, payload, \
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS created_at, \
    to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS updated_at";

const SYNC_COLUMNS: &str = "sync_id, revision, state, payload, \
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS created_at, \
    to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS updated_at";

const DECISION_COLUMNS: &str = "run_id, checkpoint_id, fencing_epoch, decision, manifest, manifest_digest, \
    to_char(decided_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS decided_at";

const AUDIT_COLUMNS: &str = "seq, actor, action, resource, outcome, correlation_id, details, \
    to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS occurred_at";

const OBJECT_REF_COLUMNS: &str = "owner_kind, owner_id, object_kind, digest, size_bytes, \
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS created_at";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgSslMode {
    /// Plaintext. Only for explicitly isolated local test fixtures; P03 adds
    /// the production identity/TLS policy for cross-host control traffic.
    Disable,
    /// TLS with certificate and hostname verification against the trust roots
    /// plus any configured CA certificate.
    VerifyFull,
}

/// PostgreSQL connection settings. `Debug` redacts the password.
#[derive(Clone)]
pub struct PgConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub dbname: String,
    pub ssl_mode: PgSslMode,
    pub ca_cert_pem: Option<String>,
    pub connect_timeout_ms: u64,
    pub application_name: String,
}

impl PgConfig {
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        password: impl Into<String>,
        dbname: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password: password.into(),
            dbname: dbname.into(),
            ssl_mode: PgSslMode::VerifyFull,
            ca_cert_pem: None,
            connect_timeout_ms: 10_000,
            application_name: "flowra-store".to_string(),
        }
    }
}

impl fmt::Debug for PgConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PgConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("dbname", &self.dbname)
            .field("ssl_mode", &self.ssl_mode)
            .field("ca_cert_pem", &self.ca_cert_pem.as_ref().map(|_| "<set>"))
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("application_name", &self.application_name)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanRecord {
    pub plan_id: String,
    pub task_id: String,
    pub version: i64,
    pub digest: String,
    pub document: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPlan {
    pub plan_id: String,
    pub task_id: String,
    pub version: i64,
    pub digest: String,
    pub document: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewJob {
    pub job_id: String,
    pub task_id: String,
    pub plan_id: String,
    pub plan_version: i64,
    pub plugin_digest: Option<String>,
    pub state: String,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRecord {
    pub job_id: String,
    pub task_id: String,
    pub plan_id: String,
    pub plan_version: i64,
    pub generation: i64,
    pub state: String,
    pub plugin_digest: Option<String>,
    pub payload: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSyncTask {
    pub sync_id: String,
    pub state: String,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncTaskRecord {
    pub sync_id: String,
    pub revision: i64,
    pub state: String,
    pub payload: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitDecisionKind {
    Commit,
    Abort,
}

impl CommitDecisionKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            CommitDecisionKind::Commit => "commit",
            CommitDecisionKind::Abort => "abort",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitDecisionInput {
    pub run_id: String,
    pub checkpoint_id: String,
    pub fencing_epoch: i64,
    pub decision: CommitDecisionKind,
    pub manifest: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitDecisionRecord {
    pub run_id: String,
    pub checkpoint_id: String,
    pub fencing_epoch: i64,
    pub decision: CommitDecisionKind,
    pub manifest: Value,
    pub manifest_digest: String,
    pub decided_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdempotencyBegin {
    Acquired,
    Pending,
    Completed(Value),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub actor: String,
    pub action: String,
    pub resource: String,
    pub outcome: String,
    pub correlation_id: Option<String>,
    pub details: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRecord {
    pub seq: i64,
    pub occurred_at: String,
    pub actor: String,
    pub action: String,
    pub resource: String,
    pub outcome: String,
    pub correlation_id: Option<String>,
    pub details: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRefInput {
    pub owner_kind: String,
    pub owner_id: String,
    pub object_kind: ObjectKind,
    pub digest: String,
    pub size_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRefRecord {
    pub owner_kind: String,
    pub owner_id: String,
    pub object_kind: ObjectKind,
    pub digest: String,
    pub size_bytes: i64,
    pub created_at: String,
}

struct SchemaState {
    schema_version: i64,
}

/// Shared metadata contract implemented by every production metadata
/// backend (currently PostgreSQL and MySQL).
///
/// Versioning, checksum, idempotency, fencing, audit atomicity and object
/// reference semantics are part of this contract; backend-specific SQL and
/// locking are implementation details.
#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn schema_version(&self) -> Result<i64, StoreError>;
    async fn migrate_to(&mut self, target: i64) -> Result<i64, StoreError>;
    async fn put_plan(
        &mut self,
        plan: NewPlan,
        audit: Option<&AuditEvent>,
    ) -> Result<(PlanRecord, bool), StoreError>;
    async fn get_plan(&self, plan_id: &str, version: i64)
    -> Result<Option<PlanRecord>, StoreError>;
    async fn latest_plan(&self, task_id: &str) -> Result<Option<PlanRecord>, StoreError>;
    async fn create_job(
        &mut self,
        job: NewJob,
        audit: Option<&AuditEvent>,
    ) -> Result<(JobRecord, bool), StoreError>;
    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StoreError>;
    async fn transition_job(
        &mut self,
        job_id: &str,
        expected_generation: i64,
        new_state: &str,
        new_payload: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<JobRecord, StoreError>;
    async fn create_sync_task(
        &mut self,
        sync: NewSyncTask,
        audit: Option<&AuditEvent>,
    ) -> Result<(SyncTaskRecord, bool), StoreError>;
    async fn get_sync_task(&self, sync_id: &str) -> Result<Option<SyncTaskRecord>, StoreError>;
    async fn save_sync_task(
        &mut self,
        sync_id: &str,
        expected_revision: i64,
        state: &str,
        payload: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<SyncTaskRecord, StoreError>;
    async fn record_commit_decision(
        &mut self,
        input: CommitDecisionInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(CommitDecisionRecord, bool), StoreError>;
    async fn get_commit_decision(
        &self,
        run_id: &str,
        checkpoint_id: &str,
    ) -> Result<Option<CommitDecisionRecord>, StoreError>;
    async fn begin_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<IdempotencyBegin, StoreError>;
    async fn complete_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
        response: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<Value, StoreError>;
    async fn abandon_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<bool, StoreError>;
    async fn append_audit(&mut self, event: &AuditEvent) -> Result<i64, StoreError>;
    async fn list_audit(&self, after_seq: i64, limit: u32) -> Result<Vec<AuditRecord>, StoreError>;
    async fn register_object_ref(
        &mut self,
        input: ObjectRefInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(ObjectRefRecord, bool), StoreError>;
    async fn list_object_refs(
        &self,
        owner_kind: &str,
        owner_id: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError>;
    async fn list_object_ref_owners(
        &self,
        digest: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError>;
}

/// PostgreSQL metadata store.
///
/// A single connection drive task is owned by the store. Mutating methods use
/// a database transaction and take `&mut self` for explicit per-connection
/// ordering. Correctness does not depend on in-process locking: uniqueness,
/// row locks and advisory locks live in PostgreSQL, so multiple processes
/// and hosts can share one database.
pub struct PgMetadataStore {
    /// The store owns one connection. An async mutex gives `&self` runtime
    /// record operations exclusive access to that connection for the whole
    /// transaction (and is held across the database await points), so their
    /// `Transaction` guards are cancellation-safe.
    client: tokio::sync::Mutex<Client>,
    connection: tokio::task::JoinHandle<()>,
    coordinator: Option<CoordinatorLease>,
}

impl fmt::Debug for PgMetadataStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PgMetadataStore")
            .field("connection_active", &(!self.connection.is_finished()))
            .finish_non_exhaustive()
    }
}

impl Drop for PgMetadataStore {
    fn drop(&mut self) {
        self.connection.abort();
    }
}

impl PgMetadataStore {
    pub async fn connect(config: &PgConfig) -> Result<Self, StoreError> {
        validate_pg_config(config)?;
        let mut pg = tokio_postgres::Config::new();
        pg.host(&config.host)
            .port(config.port)
            .user(&config.user)
            .password(&config.password)
            .dbname(&config.dbname)
            .application_name(&config.application_name)
            .connect_timeout(Duration::from_millis(config.connect_timeout_ms));
        let (client, connection) = match config.ssl_mode {
            PgSslMode::Disable => {
                pg.ssl_mode(tokio_postgres::config::SslMode::Disable);
                let (client, connection) = pg.connect(NoTls).await.map_err(connect_error)?;
                let handle = tokio::spawn(async move {
                    let _ = connection.await;
                });
                (client, handle)
            }
            PgSslMode::VerifyFull => {
                pg.ssl_mode(tokio_postgres::config::SslMode::Require);
                let connector = rustls_connector(config.ca_cert_pem.as_deref())?;
                let (client, connection) = pg.connect(connector).await.map_err(connect_error)?;
                let handle = tokio::spawn(async move {
                    let _ = connection.await;
                });
                (client, handle)
            }
        };
        let store = Self {
            client: tokio::sync::Mutex::new(client),
            connection,
            coordinator: None,
        };
        // Validate format and applied migration checksums on connect.
        store.schema_state().await?;
        Ok(store)
    }

    pub fn is_connected(&self) -> bool {
        !self.connection.is_finished()
    }

    async fn schema_state(&self) -> Result<SchemaState, StoreError> {
        let client = self.client.lock().await;
        read_schema_state(&*client).await
    }

    /// Current schema version (0 when the database has not been initialized).
    pub async fn schema_version(&self) -> Result<i64, StoreError> {
        Ok(self.schema_state().await?.schema_version)
    }

    async fn require_schema(&self, minimum: i64) -> Result<(), StoreError> {
        let version = self.schema_version().await?;
        if version < minimum {
            return Err(StoreError::UnsupportedVersion(format!(
                "metadata schema v{version} is older than required v{minimum}; run migrate_to"
            )));
        }
        Ok(())
    }

    /// Apply migrations up or down to `target` (0..=[`METADATA_LATEST_SCHEMA`]).
    ///
    /// This is the single controlled migration entry point: the operation
    /// takes an advisory lock, verifies applied migration checksums, applies
    /// one migration per step and records each step atomically. Downgrading
    /// to v0 drops Flowra's tables; downgrading from v3 to v2 drops only the
    /// v3 runtime-record table, and downgrading from v2 to v1 drops only the
    /// v2 object-reference table; both preserve the remaining metadata.
    pub async fn migrate_to(&mut self, target: i64) -> Result<i64, StoreError> {
        if !(0..=METADATA_LATEST_SCHEMA).contains(&target) {
            return Err(StoreError::UnsupportedVersion(format!(
                "requested metadata schema v{target} is outside supported 0..={METADATA_LATEST_SCHEMA}"
            )));
        }
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&MIGRATION_LOCK_KEY])
            .await
            .map_err(db_error)?;
        if !ensure_bootstrap(&tx).await? {
            tx.batch_execute(BOOTSTRAP_SQL).await.map_err(db_error)?;
            tx.execute(
                "INSERT INTO flowra_store_meta (id, format_version, schema_version) VALUES (1, $1, 0)",
                &[&METADATA_FORMAT_VERSION],
            )
            .await
            .map_err(db_error)?;
        }
        let state = read_schema_state(&tx).await?;
        let current = state.schema_version;
        if current < target {
            let steps: Vec<&Migration> = MIGRATIONS
                .iter()
                .filter(|migration| migration.version > current && migration.version <= target)
                .collect();
            for migration in steps {
                tx.batch_execute(migration.up).await.map_err(db_error)?;
                tx.execute(
                    "INSERT INTO flowra_schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
                    &[&migration.version, &migration.name, &migration.checksum()],
                )
                .await
                .map_err(db_error)?;
            }
        } else if current > target {
            let steps: Vec<&Migration> = MIGRATIONS
                .iter()
                .rev()
                .filter(|migration| migration.version <= current && migration.version > target)
                .collect();
            for migration in steps {
                tx.batch_execute(migration.down).await.map_err(db_error)?;
                if migration.version > 1 {
                    tx.execute(
                        "DELETE FROM flowra_schema_migrations WHERE version = $1",
                        &[&migration.version],
                    )
                    .await
                    .map_err(db_error)?;
                }
            }
        }
        if target > 0 {
            tx.execute(
                "UPDATE flowra_store_meta SET schema_version = $1, updated_at = now() WHERE id = 1",
                &[&target],
            )
            .await
            .map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(target)
    }

    /// Insert an immutable plan version. Duplicate identical writes are
    /// idempotent and return `(existing, false)` without adding audit; any
    /// differing content for the same plan/version or task/version conflicts.
    pub async fn put_plan(
        &mut self,
        plan: NewPlan,
        audit: Option<&AuditEvent>,
    ) -> Result<(PlanRecord, bool), StoreError> {
        validate_id("plan_id", &plan.plan_id)?;
        validate_id("task_id", &plan.task_id)?;
        if plan.version < 1 {
            return Err(StoreError::InvalidInput(
                "plan version must be >= 1".to_string(),
            ));
        }
        validate_digest(&plan.digest)?;
        validate_json("plan document", &plan.document, MAX_DOCUMENT_BYTES)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let inserted = tx
            .query_opt(
                &format!(
                    "INSERT INTO flowra_plans (plan_id, task_id, version, digest, document) \
                     VALUES ($1, $2, $3, $4, $5::jsonb) ON CONFLICT DO NOTHING RETURNING {PLAN_COLUMNS}"
                ),
                &[
                    &plan.plan_id,
                    &plan.task_id,
                    &plan.version,
                    &plan.digest,
                    &plan.document,
                ],
            )
            .await
            .map_err(db_error)?;
        if let Some(row) = inserted {
            if let Some(event) = audit {
                insert_audit(&tx, event).await?;
            }
            tx.commit().await.map_err(db_error)?;
            return Ok((plan_from_row(&row), true));
        }
        let row = tx
            .query_opt(
                &format!(
                    "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE plan_id = $1 AND version = $2 FOR UPDATE"
                ),
                &[&plan.plan_id, &plan.version],
            )
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            return Err(StoreError::Conflict(format!(
                "plan {} v{} conflicts with another task version",
                plan.plan_id, plan.version
            )));
        };
        let existing = plan_from_row(&row);
        if existing.task_id == plan.task_id
            && existing.digest == plan.digest
            && existing.document == plan.document
        {
            tx.commit().await.map_err(db_error)?;
            Ok((existing, false))
        } else {
            Err(StoreError::Conflict(format!(
                "plan {} v{} is immutable and already recorded with different content",
                plan.plan_id, plan.version
            )))
        }
    }

    pub async fn get_plan(
        &self,
        plan_id: &str,
        version: i64,
    ) -> Result<Option<PlanRecord>, StoreError> {
        validate_id("plan_id", plan_id)?;
        if version < 1 {
            return Err(StoreError::InvalidInput(
                "plan version must be >= 1".to_string(),
            ));
        }
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                &format!(
                    "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE plan_id = $1 AND version = $2"
                ),
                &[&plan_id, &version],
            )
            .await
            .map_err(db_error)?;
        Ok(row.as_ref().map(plan_from_row))
    }

    pub async fn latest_plan(&self, task_id: &str) -> Result<Option<PlanRecord>, StoreError> {
        validate_id("task_id", task_id)?;
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                &format!(
                    "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE task_id = $1 ORDER BY version DESC LIMIT 1"
                ),
                &[&task_id],
            )
            .await
            .map_err(db_error)?;
        Ok(row.as_ref().map(plan_from_row))
    }

    /// Create a job at generation 1. Identical duplicate creation returns
    /// `(existing, false)`; a differing job under the same ID conflicts.
    pub async fn create_job(
        &mut self,
        job: NewJob,
        audit: Option<&AuditEvent>,
    ) -> Result<(JobRecord, bool), StoreError> {
        validate_id("job_id", &job.job_id)?;
        validate_id("task_id", &job.task_id)?;
        validate_id("plan_id", &job.plan_id)?;
        if job.plan_version < 1 {
            return Err(StoreError::InvalidInput(
                "job plan_version must be >= 1".to_string(),
            ));
        }
        if let Some(digest) = &job.plugin_digest {
            validate_digest(digest)?;
        }
        validate_text("job state", &job.state, 128)?;
        validate_json("job payload", &job.payload, MAX_JSON_BYTES)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let inserted = tx
            .query_opt(
                &format!(
                    "INSERT INTO flowra_jobs \
                     (job_id, task_id, plan_id, plan_version, generation, state, plugin_digest, payload) \
                     VALUES ($1, $2, $3, $4, 1, $5, $6, $7::jsonb) \
                     ON CONFLICT (job_id) DO NOTHING RETURNING {JOB_COLUMNS}"
                ),
                &[
                    &job.job_id,
                    &job.task_id,
                    &job.plan_id,
                    &job.plan_version,
                    &job.state,
                    &job.plugin_digest,
                    &job.payload,
                ],
            )
            .await
            .map_err(db_error)?;
        if let Some(row) = inserted {
            if let Some(event) = audit {
                insert_audit(&tx, event).await?;
            }
            tx.commit().await.map_err(db_error)?;
            return Ok((job_from_row(&row), true));
        }
        let row = tx
            .query_opt(
                &format!("SELECT {JOB_COLUMNS} FROM flowra_jobs WHERE job_id = $1 FOR UPDATE"),
                &[&job.job_id],
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::Conflict("job creation conflict".to_string()))?;
        let existing = job_from_row(&row);
        if existing.task_id == job.task_id
            && existing.plan_id == job.plan_id
            && existing.plan_version == job.plan_version
            && existing.plugin_digest == job.plugin_digest
            && existing.state == job.state
            && existing.payload == job.payload
        {
            tx.commit().await.map_err(db_error)?;
            Ok((existing, false))
        } else {
            Err(StoreError::Conflict(format!(
                "job {} is immutable at creation and already exists with different content",
                job.job_id
            )))
        }
    }

    pub async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StoreError> {
        validate_id("job_id", job_id)?;
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                &format!("SELECT {JOB_COLUMNS} FROM flowra_jobs WHERE job_id = $1"),
                &[&job_id],
            )
            .await
            .map_err(db_error)?;
        Ok(row.as_ref().map(job_from_row))
    }

    /// Compare-and-swap a job transition on `generation`. A stale generation
    /// is fenced; a missing job is not found. Audit is committed atomically
    /// with the successful transition.
    pub async fn transition_job(
        &mut self,
        job_id: &str,
        expected_generation: i64,
        new_state: &str,
        new_payload: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<JobRecord, StoreError> {
        validate_id("job_id", job_id)?;
        if expected_generation < 1 {
            return Err(StoreError::InvalidInput(
                "expected_generation must be >= 1".to_string(),
            ));
        }
        validate_text("job state", new_state, 128)?;
        validate_json("job payload", &new_payload, MAX_JSON_BYTES)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let row = tx
            .query_opt(
                &format!(
                    "UPDATE flowra_jobs SET generation = generation + 1, state = $3, \
                     payload = $4::jsonb, updated_at = now() \
                     WHERE job_id = $1 AND generation = $2 RETURNING {JOB_COLUMNS}"
                ),
                &[&job_id, &expected_generation, &new_state, &new_payload],
            )
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            let exists: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM flowra_jobs WHERE job_id = $1)",
                    &[&job_id],
                )
                .await
                .map_err(db_error)?
                .get(0);
            return if exists {
                Err(StoreError::Fenced(format!(
                    "job {job_id} generation {expected_generation} is stale"
                )))
            } else {
                Err(StoreError::NotFound(format!("job {job_id}")))
            };
        };
        if let Some(event) = audit {
            insert_audit(&tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(job_from_row(&row))
    }

    pub async fn create_sync_task(
        &mut self,
        sync: NewSyncTask,
        audit: Option<&AuditEvent>,
    ) -> Result<(SyncTaskRecord, bool), StoreError> {
        validate_id("sync_id", &sync.sync_id)?;
        validate_text("sync state", &sync.state, 128)?;
        validate_json("sync payload", &sync.payload, MAX_JSON_BYTES)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let inserted = tx
            .query_opt(
                &format!(
                    "INSERT INTO flowra_sync_tasks (sync_id, revision, state, payload) \
                     VALUES ($1, 1, $2, $3::jsonb) ON CONFLICT (sync_id) DO NOTHING RETURNING {SYNC_COLUMNS}"
                ),
                &[&sync.sync_id, &sync.state, &sync.payload],
            )
            .await
            .map_err(db_error)?;
        if let Some(row) = inserted {
            if let Some(event) = audit {
                insert_audit(&tx, event).await?;
            }
            tx.commit().await.map_err(db_error)?;
            return Ok((sync_from_row(&row), true));
        }
        let row = tx
            .query_opt(
                &format!(
                    "SELECT {SYNC_COLUMNS} FROM flowra_sync_tasks WHERE sync_id = $1 FOR UPDATE"
                ),
                &[&sync.sync_id],
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::Conflict("sync task creation conflict".to_string()))?;
        let existing = sync_from_row(&row);
        if existing.state == sync.state && existing.payload == sync.payload {
            tx.commit().await.map_err(db_error)?;
            Ok((existing, false))
        } else {
            Err(StoreError::Conflict(format!(
                "sync task {} already exists with different content",
                sync.sync_id
            )))
        }
    }

    pub async fn get_sync_task(&self, sync_id: &str) -> Result<Option<SyncTaskRecord>, StoreError> {
        validate_id("sync_id", sync_id)?;
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                &format!("SELECT {SYNC_COLUMNS} FROM flowra_sync_tasks WHERE sync_id = $1"),
                &[&sync_id],
            )
            .await
            .map_err(db_error)?;
        Ok(row.as_ref().map(sync_from_row))
    }

    /// Compare-and-swap a sync task update on `revision`, incrementing it.
    pub async fn save_sync_task(
        &mut self,
        sync_id: &str,
        expected_revision: i64,
        state: &str,
        payload: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<SyncTaskRecord, StoreError> {
        validate_id("sync_id", sync_id)?;
        if expected_revision < 1 {
            return Err(StoreError::InvalidInput(
                "expected_revision must be >= 1".to_string(),
            ));
        }
        validate_text("sync state", state, 128)?;
        validate_json("sync payload", &payload, MAX_JSON_BYTES)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let row = tx
            .query_opt(
                &format!(
                    "UPDATE flowra_sync_tasks SET revision = revision + 1, state = $3, \
                     payload = $4::jsonb, updated_at = now() \
                     WHERE sync_id = $1 AND revision = $2 RETURNING {SYNC_COLUMNS}"
                ),
                &[&sync_id, &expected_revision, &state, &payload],
            )
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            let exists: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM flowra_sync_tasks WHERE sync_id = $1)",
                    &[&sync_id],
                )
                .await
                .map_err(db_error)?
                .get(0);
            return if exists {
                Err(StoreError::Fenced(format!(
                    "sync task {sync_id} revision {expected_revision} is stale"
                )))
            } else {
                Err(StoreError::NotFound(format!("sync task {sync_id}")))
            };
        };
        if let Some(event) = audit {
            insert_audit(&tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(sync_from_row(&row))
    }

    /// Record an immutable commit/abort decision for `(run_id, checkpoint_id)`
    /// with a canonical manifest digest and monotonic fencing epoch.
    ///
    /// The first decision wins. Retrying the same decision and manifest with
    /// an equal-or-newer epoch is idempotent and returns `(existing, false)`;
    /// a different decision/manifest conflicts; a lower epoch or an epoch
    /// below one already used for the run is fenced.
    pub async fn record_commit_decision(
        &mut self,
        input: CommitDecisionInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(CommitDecisionRecord, bool), StoreError> {
        validate_id("run_id", &input.run_id)?;
        validate_id("checkpoint_id", &input.checkpoint_id)?;
        if input.fencing_epoch < 1 {
            return Err(StoreError::InvalidInput(
                "fencing_epoch must be >= 1".to_string(),
            ));
        }
        if !input.manifest.is_object() {
            return Err(StoreError::InvalidInput(
                "commit manifest must be a JSON object".to_string(),
            ));
        }
        validate_json("commit manifest", &input.manifest, MAX_JSON_BYTES)?;
        let manifest_digest = canonical_json_sha256_hex(&input.manifest)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let lock_key = advisory_key("flowra-commit", &input.run_id);
        tx.execute("SELECT pg_advisory_xact_lock($1)", &[&lock_key])
            .await
            .map_err(db_error)?;
        let existing_row = tx
            .query_opt(
                &format!(
                    "SELECT {DECISION_COLUMNS} FROM flowra_commit_decisions \
                     WHERE run_id = $1 AND checkpoint_id = $2 FOR UPDATE"
                ),
                &[&input.run_id, &input.checkpoint_id],
            )
            .await
            .map_err(db_error)?;
        if let Some(row) = existing_row {
            let existing = decision_from_row(&row)?;
            if existing.decision == input.decision && existing.manifest_digest == manifest_digest {
                if input.fencing_epoch < existing.fencing_epoch {
                    return Err(StoreError::Fenced(format!(
                        "commit decision for run {} checkpoint {} is fenced at epoch {}",
                        input.run_id, input.checkpoint_id, existing.fencing_epoch
                    )));
                }
                tx.commit().await.map_err(db_error)?;
                return Ok((existing, false));
            }
            return Err(StoreError::Conflict(format!(
                "commit decision for run {} checkpoint {} is already recorded with a different outcome",
                input.run_id, input.checkpoint_id
            )));
        }
        let max_epoch: Option<i64> = tx
            .query_one(
                "SELECT max(fencing_epoch) FROM flowra_commit_decisions WHERE run_id = $1",
                &[&input.run_id],
            )
            .await
            .map_err(db_error)?
            .get(0);
        if let Some(max_epoch) = max_epoch
            && input.fencing_epoch < max_epoch
        {
            return Err(StoreError::Fenced(format!(
                "epoch {} is behind run {} fencing epoch {max_epoch}",
                input.fencing_epoch, input.run_id
            )));
        }
        let row = tx
            .query_one(
                &format!(
                    "INSERT INTO flowra_commit_decisions \
                     (run_id, checkpoint_id, fencing_epoch, decision, manifest, manifest_digest) \
                     VALUES ($1, $2, $3, $4, $5::jsonb, $6) RETURNING {DECISION_COLUMNS}"
                ),
                &[
                    &input.run_id,
                    &input.checkpoint_id,
                    &input.fencing_epoch,
                    &input.decision.as_str(),
                    &input.manifest,
                    &manifest_digest,
                ],
            )
            .await
            .map_err(db_error)?;
        if let Some(event) = audit {
            insert_audit(&tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok((decision_from_row(&row)?, true))
    }

    pub async fn get_commit_decision(
        &self,
        run_id: &str,
        checkpoint_id: &str,
    ) -> Result<Option<CommitDecisionRecord>, StoreError> {
        validate_id("run_id", run_id)?;
        validate_id("checkpoint_id", checkpoint_id)?;
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                &format!(
                    "SELECT {DECISION_COLUMNS} FROM flowra_commit_decisions \
                     WHERE run_id = $1 AND checkpoint_id = $2"
                ),
                &[&run_id, &checkpoint_id],
            )
            .await
            .map_err(db_error)?;
        match row {
            Some(row) => Ok(Some(decision_from_row(&row)?)),
            None => Ok(None),
        }
    }

    /// Begin an idempotent operation keyed by `(scope, key)`.
    ///
    /// Returns `Acquired` only to the first caller, `Completed(response)` to
    /// duplicates after completion, and `Pending` while another caller holds
    /// the operation. Reusing a key with a different request digest conflicts.
    pub async fn begin_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<IdempotencyBegin, StoreError> {
        validate_id("idempotency scope", scope)?;
        validate_text("idempotency key", key, 512)?;
        validate_digest(request_digest)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let inserted = tx
            .query_opt(
                "INSERT INTO flowra_idempotency (scope, key, request_digest, state) \
                 VALUES ($1, $2, $3, 'pending') ON CONFLICT (scope, key) DO NOTHING RETURNING state",
                &[&scope, &key, &request_digest],
            )
            .await
            .map_err(db_error)?;
        if inserted.is_some() {
            tx.commit().await.map_err(db_error)?;
            return Ok(IdempotencyBegin::Acquired);
        }
        let row = tx
            .query_one(
                "SELECT request_digest, state, response FROM flowra_idempotency \
                 WHERE scope = $1 AND key = $2",
                &[&scope, &key],
            )
            .await
            .map_err(db_error)?;
        let stored_digest: String = row.get(0);
        let state: String = row.get(1);
        let response: Option<Value> = row.get(2);
        if stored_digest != request_digest {
            return Err(StoreError::Conflict(format!(
                "idempotency key {scope}/{key} was already used for a different request"
            )));
        }
        let result = match state.as_str() {
            "pending" => IdempotencyBegin::Pending,
            "completed" => IdempotencyBegin::Completed(response.ok_or_else(|| {
                StoreError::Database("completed idempotency record has no response".to_string())
            })?),
            _ => {
                return Err(StoreError::Database(
                    "idempotency record has an unknown state".to_string(),
                ));
            }
        };
        tx.commit().await.map_err(db_error)?;
        Ok(result)
    }

    /// Complete a pending idempotent operation. Completing again with the
    /// same request digest and response is idempotent; a different response
    /// for an already completed key conflicts.
    pub async fn complete_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
        response: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<Value, StoreError> {
        validate_id("idempotency scope", scope)?;
        validate_text("idempotency key", key, 512)?;
        validate_digest(request_digest)?;
        validate_json("idempotency response", &response, MAX_JSON_BYTES)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let row = tx
            .query_opt(
                "SELECT request_digest, state, response FROM flowra_idempotency \
                 WHERE scope = $1 AND key = $2 FOR UPDATE",
                &[&scope, &key],
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::NotFound(format!("idempotency key {scope}/{key}")))?;
        let stored_digest: String = row.get(0);
        let state: String = row.get(1);
        let stored_response: Option<Value> = row.get(2);
        if stored_digest != request_digest {
            return Err(StoreError::Conflict(format!(
                "idempotency key {scope}/{key} has a different request digest"
            )));
        }
        if state == "completed" {
            if stored_response.as_ref() == Some(&response) {
                tx.commit().await.map_err(db_error)?;
                return Ok(response);
            }
            return Err(StoreError::Conflict(format!(
                "idempotency key {scope}/{key} is already completed with a different response"
            )));
        }
        if state != "pending" {
            return Err(StoreError::Database(
                "idempotency record has an unknown state".to_string(),
            ));
        }
        tx.execute(
            "UPDATE flowra_idempotency SET state = 'completed', response = $3::jsonb, \
             updated_at = now(), completed_at = now() WHERE scope = $1 AND key = $2",
            &[&scope, &key, &response],
        )
        .await
        .map_err(db_error)?;
        if let Some(event) = audit {
            insert_audit(&tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(response)
    }

    /// Release a pending idempotency key after a failed attempt that is known
    /// not to have produced an externally visible side effect. Completed
    /// records are never removed by this method and return `Ok(false)`.
    pub async fn abandon_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<bool, StoreError> {
        validate_id("idempotency scope", scope)?;
        validate_text("idempotency key", key, 512)?;
        validate_digest(request_digest)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let row = tx
            .query_opt(
                "SELECT request_digest, state FROM flowra_idempotency \
                 WHERE scope = $1 AND key = $2 FOR UPDATE",
                &[&scope, &key],
            )
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            tx.commit().await.map_err(db_error)?;
            return Ok(false);
        };
        let stored_digest: String = row.get(0);
        let state: String = row.get(1);
        if stored_digest != request_digest {
            return Err(StoreError::Conflict(format!(
                "idempotency key {scope}/{key} has a different request digest"
            )));
        }
        if state != "pending" {
            tx.commit().await.map_err(db_error)?;
            return Ok(false);
        }
        tx.execute(
            "DELETE FROM flowra_idempotency WHERE scope = $1 AND key = $2",
            &[&scope, &key],
        )
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    /// Append one immutable audit record, returning its monotonic sequence.
    pub async fn append_audit(&mut self, event: &AuditEvent) -> Result<i64, StoreError> {
        validate_audit(event)?;
        let client = self.client.lock().await;
        let row = client
            .query_one(
                "INSERT INTO flowra_audit (actor, action, resource, outcome, correlation_id, details) \
                 VALUES ($1, $2, $3, $4, $5, $6::jsonb) RETURNING seq",
                &[
                    &event.actor,
                    &event.action,
                    &event.resource,
                    &event.outcome,
                    &event.correlation_id,
                    &event.details,
                ],
            )
            .await
            .map_err(db_error)?;
        Ok(row.get(0))
    }

    /// Read audit records strictly after `after_seq`, ascending, bounded.
    pub async fn list_audit(
        &self,
        after_seq: i64,
        limit: u32,
    ) -> Result<Vec<AuditRecord>, StoreError> {
        if after_seq < 0 {
            return Err(StoreError::InvalidInput(
                "after_seq must be >= 0".to_string(),
            ));
        }
        if limit == 0 || limit > MAX_AUDIT_PAGE {
            return Err(StoreError::InvalidInput(format!(
                "audit page limit must be 1..={MAX_AUDIT_PAGE}"
            )));
        }
        let client = self.client.lock().await;
        let rows = client
            .query(
                &format!(
                    "SELECT {AUDIT_COLUMNS} FROM flowra_audit WHERE seq > $1 ORDER BY seq ASC LIMIT $2"
                ),
                &[&after_seq, &(limit as i64)],
            )
            .await
            .map_err(db_error)?;
        Ok(rows.iter().map(audit_from_row).collect())
    }

    /// Record an owner -> content-addressed object reference (schema v2).
    /// Re-registering the same digest/kind/size is idempotent.
    pub async fn register_object_ref(
        &mut self,
        input: ObjectRefInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(ObjectRefRecord, bool), StoreError> {
        self.require_schema(2).await?;
        validate_id("owner_kind", &input.owner_kind)?;
        validate_id("owner_id", &input.owner_id)?;
        validate_digest(&input.digest)?;
        if input.size_bytes < 0 {
            return Err(StoreError::InvalidInput(
                "object reference size_bytes must be >= 0".to_string(),
            ));
        }
        let kind = input.object_kind.as_str();
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        let inserted = tx
            .query_opt(
                &format!(
                    "INSERT INTO flowra_object_refs \
                     (owner_kind, owner_id, object_kind, digest, size_bytes) \
                     VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING RETURNING {OBJECT_REF_COLUMNS}"
                ),
                &[
                    &input.owner_kind,
                    &input.owner_id,
                    &kind,
                    &input.digest,
                    &input.size_bytes,
                ],
            )
            .await
            .map_err(db_error)?;
        if let Some(row) = inserted {
            if let Some(event) = audit {
                insert_audit(&tx, event).await?;
            }
            tx.commit().await.map_err(db_error)?;
            return Ok((object_ref_from_row(&row)?, true));
        }
        let row = tx
            .query_opt(
                &format!(
                    "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                     WHERE owner_kind = $1 AND owner_id = $2 AND object_kind = $3 AND digest = $4"
                ),
                &[&input.owner_kind, &input.owner_id, &kind, &input.digest],
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::Conflict("object reference conflict".to_string()))?;
        let existing = object_ref_from_row(&row)?;
        if existing.size_bytes == input.size_bytes {
            tx.commit().await.map_err(db_error)?;
            Ok((existing, false))
        } else {
            Err(StoreError::Conflict(format!(
                "object reference {} for {}/{} has a different recorded size",
                input.digest, input.owner_kind, input.owner_id
            )))
        }
    }

    pub async fn list_object_refs(
        &self,
        owner_kind: &str,
        owner_id: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError> {
        self.require_schema(2).await?;
        validate_id("owner_kind", owner_kind)?;
        validate_id("owner_id", owner_id)?;
        let client = self.client.lock().await;
        let rows = client
            .query(
                &format!(
                    "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                     WHERE owner_kind = $1 AND owner_id = $2 ORDER BY object_kind, digest"
                ),
                &[&owner_kind, &owner_id],
            )
            .await
            .map_err(db_error)?;
        rows.iter().map(object_ref_from_row).collect()
    }

    /// All owners referencing a digest, for reference-safe lifecycle GC (P10).
    pub async fn list_object_ref_owners(
        &self,
        digest: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError> {
        self.require_schema(2).await?;
        validate_digest(digest)?;
        let client = self.client.lock().await;
        let rows = client
            .query(
                &format!(
                    "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                     WHERE digest = $1 ORDER BY owner_kind, owner_id, object_kind"
                ),
                &[&digest],
            )
            .await
            .map_err(db_error)?;
        rows.iter().map(object_ref_from_row).collect()
    }
}

#[async_trait]
impl MetadataStore for PgMetadataStore {
    async fn schema_version(&self) -> Result<i64, StoreError> {
        PgMetadataStore::schema_version(self).await
    }

    async fn migrate_to(&mut self, target: i64) -> Result<i64, StoreError> {
        PgMetadataStore::migrate_to(self, target).await
    }

    async fn put_plan(
        &mut self,
        plan: NewPlan,
        audit: Option<&AuditEvent>,
    ) -> Result<(PlanRecord, bool), StoreError> {
        PgMetadataStore::put_plan(self, plan, audit).await
    }

    async fn get_plan(
        &self,
        plan_id: &str,
        version: i64,
    ) -> Result<Option<PlanRecord>, StoreError> {
        PgMetadataStore::get_plan(self, plan_id, version).await
    }

    async fn latest_plan(&self, task_id: &str) -> Result<Option<PlanRecord>, StoreError> {
        PgMetadataStore::latest_plan(self, task_id).await
    }

    async fn create_job(
        &mut self,
        job: NewJob,
        audit: Option<&AuditEvent>,
    ) -> Result<(JobRecord, bool), StoreError> {
        PgMetadataStore::create_job(self, job, audit).await
    }

    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StoreError> {
        PgMetadataStore::get_job(self, job_id).await
    }

    async fn transition_job(
        &mut self,
        job_id: &str,
        expected_generation: i64,
        new_state: &str,
        new_payload: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<JobRecord, StoreError> {
        PgMetadataStore::transition_job(
            self,
            job_id,
            expected_generation,
            new_state,
            new_payload,
            audit,
        )
        .await
    }

    async fn create_sync_task(
        &mut self,
        sync: NewSyncTask,
        audit: Option<&AuditEvent>,
    ) -> Result<(SyncTaskRecord, bool), StoreError> {
        PgMetadataStore::create_sync_task(self, sync, audit).await
    }

    async fn get_sync_task(&self, sync_id: &str) -> Result<Option<SyncTaskRecord>, StoreError> {
        PgMetadataStore::get_sync_task(self, sync_id).await
    }

    async fn save_sync_task(
        &mut self,
        sync_id: &str,
        expected_revision: i64,
        state: &str,
        payload: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<SyncTaskRecord, StoreError> {
        PgMetadataStore::save_sync_task(self, sync_id, expected_revision, state, payload, audit)
            .await
    }

    async fn record_commit_decision(
        &mut self,
        input: CommitDecisionInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(CommitDecisionRecord, bool), StoreError> {
        PgMetadataStore::record_commit_decision(self, input, audit).await
    }

    async fn get_commit_decision(
        &self,
        run_id: &str,
        checkpoint_id: &str,
    ) -> Result<Option<CommitDecisionRecord>, StoreError> {
        PgMetadataStore::get_commit_decision(self, run_id, checkpoint_id).await
    }

    async fn begin_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<IdempotencyBegin, StoreError> {
        PgMetadataStore::begin_idempotency(self, scope, key, request_digest).await
    }

    async fn complete_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
        response: Value,
        audit: Option<&AuditEvent>,
    ) -> Result<Value, StoreError> {
        PgMetadataStore::complete_idempotency(self, scope, key, request_digest, response, audit)
            .await
    }

    async fn abandon_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<bool, StoreError> {
        PgMetadataStore::abandon_idempotency(self, scope, key, request_digest).await
    }

    async fn append_audit(&mut self, event: &AuditEvent) -> Result<i64, StoreError> {
        PgMetadataStore::append_audit(self, event).await
    }

    async fn list_audit(&self, after_seq: i64, limit: u32) -> Result<Vec<AuditRecord>, StoreError> {
        PgMetadataStore::list_audit(self, after_seq, limit).await
    }

    async fn register_object_ref(
        &mut self,
        input: ObjectRefInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(ObjectRefRecord, bool), StoreError> {
        PgMetadataStore::register_object_ref(self, input, audit).await
    }

    async fn list_object_refs(
        &self,
        owner_kind: &str,
        owner_id: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError> {
        PgMetadataStore::list_object_refs(self, owner_kind, owner_id).await
    }

    async fn list_object_ref_owners(
        &self,
        digest: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError> {
        PgMetadataStore::list_object_ref_owners(self, digest).await
    }
}

const RUNTIME_RECORD_UPSERT_SQL: &str = "INSERT INTO flowra_runtime_records \
    (scope, key, revision, sort_key, value) VALUES ($1, $2, 1, $3, $4::jsonb) \
    ON CONFLICT (scope, key) DO UPDATE SET \
        revision = flowra_runtime_records.revision + 1, \
        sort_key = EXCLUDED.sort_key, \
        value = EXCLUDED.value, \
        updated_at = now() \
    RETURNING scope, key, revision, sort_key, value::text";

const RUNTIME_RECORD_INSERT_MISSING_SQL: &str = "INSERT INTO flowra_runtime_records \
    (scope, key, revision, sort_key, value) VALUES ($1, $2, 1, $3, $4::jsonb) \
    ON CONFLICT (scope, key) DO NOTHING \
    RETURNING scope, key, revision, sort_key, value::text";

const RUNTIME_RECORD_UPDATE_REVISION_SQL: &str = "UPDATE flowra_runtime_records SET \
        revision = revision + 1, sort_key = $4, value = $5::jsonb, updated_at = now() \
    WHERE scope = $1 AND key = $2 AND revision = $3 \
    RETURNING scope, key, revision, sort_key, value::text";

/// Runtime document records stored in PostgreSQL (schema v3).
///
/// Every mutation runs in one database transaction. Optimistic concurrency
/// is enforced by the primary-key upsert, the conditional `UPDATE` predicate
/// and the conditional `DELETE` predicate; row locks live in PostgreSQL, so
/// multiple connections and hosts can safely share the table.
#[async_trait]
impl RuntimeRecordsStore for PgMetadataStore {
    async fn get_record(&self, scope: &str, key: &str) -> Result<Option<Record>, StoreError> {
        self.require_schema(3).await?;
        validate_record_scope(scope)?;
        validate_record_key(key)?;
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                "SELECT scope, key, revision, sort_key, value::text \
                 FROM flowra_runtime_records WHERE scope = $1 AND key = $2",
                &[&scope, &key],
            )
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let record = runtime_record_from_row(&row)?;
        validate_stored_record(&record, scope, Some(key), None)?;
        Ok(Some(record))
    }

    async fn list_records(
        &self,
        scope: &str,
        prefix: &str,
        order: RecordOrder,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Record>, StoreError> {
        self.require_schema(3).await?;
        let Some((limit, offset)) = record_list_window(scope, prefix, limit, offset)? else {
            return Ok(Vec::new());
        };
        let sql = format!(
            "SELECT scope, key, revision, sort_key, value::text \
             FROM flowra_runtime_records \
             WHERE scope = $1 AND starts_with(key, $2) \
            ORDER BY {} LIMIT $3 OFFSET $4",
            record_order_clause(order, "key")
        );
        let client = self.client.lock().await;
        let rows = client
            .query(&sql, &[&scope, &prefix, &limit, &offset])
            .await
            .map_err(db_error)?;
        let mut records = Vec::with_capacity(rows.len());
        for row in &rows {
            let record = runtime_record_from_row(row)?;
            validate_stored_record(&record, scope, None, Some(prefix))?;
            records.push(record);
        }
        Ok(records)
    }

    async fn mutate_records(
        &self,
        mutations: &[RecordMutation],
    ) -> Result<Vec<Option<Record>>, StoreError> {
        self.require_schema(3).await?;
        validate_record_mutations(mutations)?;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(db_error)?;
        // Serialize against takeover, including deletes and unconditional
        // scheduler upserts. Recheck expiry after any waits on data rows.
        if let Some(lease) = &self.coordinator {
            lease.guard(&tx).await?;
        } else if mutations.iter().any(leadership::requires_leader) {
            return Err(StoreError::Fenced("coordinator lease required".into()));
        }
        let results = apply_runtime_record_mutations(&tx, mutations).await?;
        if let Some(lease) = &self.coordinator {
            lease.guard(&tx).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(results)
    }
}

/// Apply runtime-record mutations through an already-open PostgreSQL
/// transaction. An `Err` return is rolled back when the caller's
/// `Transaction` guard is dropped.
async fn apply_runtime_record_mutations<C: GenericClient>(
    client: &C,
    mutations: &[RecordMutation],
) -> Result<Vec<Option<Record>>, StoreError> {
    let mut results = Vec::with_capacity(mutations.len());
    for mutation in mutations {
        match mutation {
            RecordMutation::Write(write) => {
                let row = match write.expected {
                    ExpectedRevision::Any => client
                        .query_one(
                            RUNTIME_RECORD_UPSERT_SQL,
                            &[&write.scope, &write.key, &write.sort_key, &write.value],
                        )
                        .await
                        .map_err(db_error)?,
                    ExpectedRevision::Missing => client
                        .query_opt(
                            RUNTIME_RECORD_INSERT_MISSING_SQL,
                            &[&write.scope, &write.key, &write.sort_key, &write.value],
                        )
                        .await
                        .map_err(db_error)?
                        .ok_or_else(|| {
                            StoreError::Conflict(format!(
                                "runtime record {}/{} already exists",
                                write.scope, write.key
                            ))
                        })?,
                    ExpectedRevision::Revision(expected) => {
                        let Some(expected) = expected_revision_i64(expected) else {
                            return Err(StoreError::Fenced(format!(
                                "runtime record {}/{} cannot match expected revision {expected}",
                                write.scope, write.key
                            )));
                        };
                        client
                            .query_opt(
                                RUNTIME_RECORD_UPDATE_REVISION_SQL,
                                &[
                                    &write.scope,
                                    &write.key,
                                    &expected,
                                    &write.sort_key,
                                    &write.value,
                                ],
                            )
                            .await
                            .map_err(db_error)?
                            .ok_or_else(|| {
                                StoreError::Fenced(format!(
                                    "runtime record {}/{} does not match expected revision {expected}",
                                    write.scope, write.key
                                ))
                            })?
                    }
                };
                let record = runtime_record_from_row(&row)?;
                validate_stored_record(&record, &write.scope, Some(&write.key), None)?;
                results.push(Some(record));
            }
            RecordMutation::Delete(delete) => {
                match delete.expected {
                    ExpectedRevision::Any => {
                        client
                            .execute(
                                "DELETE FROM flowra_runtime_records WHERE scope = $1 AND key = $2",
                                &[&delete.scope, &delete.key],
                            )
                            .await
                            .map_err(db_error)?;
                    }
                    ExpectedRevision::Revision(expected) => {
                        let Some(expected) = expected_revision_i64(expected) else {
                            return Err(StoreError::Fenced(format!(
                                "runtime record {}/{} cannot match expected revision {expected}",
                                delete.scope, delete.key
                            )));
                        };
                        let deleted = client
                            .execute(
                                "DELETE FROM flowra_runtime_records \
                                 WHERE scope = $1 AND key = $2 AND revision = $3",
                                &[&delete.scope, &delete.key, &expected],
                            )
                            .await
                            .map_err(db_error)?;
                        if deleted == 0 {
                            return Err(StoreError::Fenced(format!(
                                "runtime record {}/{} does not match expected revision {expected} \
                                 for delete",
                                delete.scope, delete.key
                            )));
                        }
                    }
                    ExpectedRevision::Missing => {
                        return Err(StoreError::InvalidInput(
                            "runtime record delete requires ExpectedRevision::Any or Revision, \
                             not Missing"
                                .to_string(),
                        ));
                    }
                }
                results.push(None);
            }
        }
    }
    Ok(results)
}

fn runtime_record_from_row(row: &Row) -> Result<Record, StoreError> {
    let scope: String = row
        .try_get(0)
        .map_err(|_| StoreError::Corrupt("malformed runtime record scope".to_string()))?;
    let key: String = row
        .try_get(1)
        .map_err(|_| StoreError::Corrupt("malformed runtime record key".to_string()))?;
    let revision_raw: i64 = row
        .try_get(2)
        .map_err(|_| StoreError::Corrupt("malformed runtime record revision".to_string()))?;
    let revision = u64::try_from(revision_raw).map_err(|_| {
        StoreError::Corrupt(format!(
            "runtime record {scope}/{key} has a negative revision"
        ))
    })?;
    if revision == 0 {
        return Err(StoreError::Corrupt(format!(
            "runtime record {scope}/{key} has revision 0"
        )));
    }
    let sort_key: i64 = row
        .try_get(3)
        .map_err(|_| StoreError::Corrupt("malformed runtime record sort_key".to_string()))?;
    let value_text: String = row
        .try_get(4)
        .map_err(|_| StoreError::Corrupt("malformed runtime record value".to_string()))?;
    let value: Value = serde_json::from_str(&value_text).map_err(|_| {
        StoreError::Corrupt(format!(
            "runtime record {scope}/{key} value is not valid JSON"
        ))
    })?;
    Ok(Record {
        scope,
        key,
        revision,
        sort_key,
        value,
    })
}

fn validate_pg_config(config: &PgConfig) -> Result<(), StoreError> {
    validate_host(&config.host)?;
    if config.port == 0 {
        return Err(StoreError::Config(
            "PostgreSQL port must be non-zero".to_string(),
        ));
    }
    validate_non_secret("user", &config.user, 256)?;
    if config.password.is_empty() || config.password.len() > 256 {
        return Err(StoreError::Config(
            "PostgreSQL password must be 1..=256 bytes".to_string(),
        ));
    }
    if config.dbname.is_empty()
        || config.dbname.len() > 63
        || config.dbname.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(StoreError::Config(
            "PostgreSQL dbname must be 1..=63 printable bytes".to_string(),
        ));
    }
    if !(100..=600_000).contains(&config.connect_timeout_ms) {
        return Err(StoreError::Config(
            "PostgreSQL connect_timeout_ms must be between 100 and 600000".to_string(),
        ));
    }
    if config.application_name.is_empty() || config.application_name.len() > 63 {
        return Err(StoreError::Config(
            "PostgreSQL application_name must be 1..=63 bytes".to_string(),
        ));
    }
    Ok(())
}

fn validate_host(host: &str) -> Result<(), StoreError> {
    if host.is_empty()
        || host.len() > 255
        || host
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(StoreError::Config(
            "PostgreSQL host must be a non-empty printable value".to_string(),
        ));
    }
    Ok(())
}

fn validate_non_secret(label: &str, value: &str, max: usize) -> Result<(), StoreError> {
    if value.is_empty() || value.len() > max || value.bytes().any(|byte| byte.is_ascii_control()) {
        return Err(StoreError::Config(format!(
            "{label} must be 1..={max} printable bytes"
        )));
    }
    Ok(())
}

fn connect_error(error: tokio_postgres::Error) -> StoreError {
    StoreError::Unavailable(format!("cannot connect to PostgreSQL: {error}"))
}

fn db_error(error: tokio_postgres::Error) -> StoreError {
    if let Some(db) = error.as_db_error() {
        let code = db.code().code();
        match code {
            "23505" => return StoreError::Conflict(format!("unique constraint: {}", db.message())),
            "23503" => return StoreError::Conflict(format!("foreign key: {}", db.message())),
            "23514" => {
                return StoreError::InvalidInput(format!("check constraint: {}", db.message()));
            }
            "22001" | "22003" | "22P02" => {
                return StoreError::InvalidInput(format!("invalid value: {}", db.message()));
            }
            "40001" | "40P01" => {
                return StoreError::Unavailable(format!(
                    "serialization conflict: {}",
                    db.message()
                ));
            }
            _ => return StoreError::Database(format!("{code}: {}", db.message())),
        }
    }
    if error.is_closed() {
        StoreError::Unavailable("PostgreSQL connection closed".to_string())
    } else {
        StoreError::Database(error.to_string())
    }
}

fn rustls_connector(ca_cert_pem: Option<&str>) -> Result<MakeRustlsConnect, StoreError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(pem) = ca_cert_pem {
        let mut reader = std::io::BufReader::new(pem.as_bytes());
        let certificates: Vec<_> = rustls_pemfile::certs(&mut reader)
            .collect::<Result<_, _>>()
            .map_err(|_| StoreError::Config("ca_cert_pem is not valid PEM".to_string()))?;
        if certificates.is_empty() {
            return Err(StoreError::Config(
                "ca_cert_pem contains no certificates".to_string(),
            ));
        }
        for certificate in certificates {
            roots
                .add(certificate)
                .map_err(|_| StoreError::Config("ca_cert_pem certificate rejected".to_string()))?;
        }
    }
    let tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| StoreError::Config("invalid TLS protocol versions".to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(tls))
}

async fn read_schema_state<C: GenericClient>(client: &C) -> Result<SchemaState, StoreError> {
    let row = client
        .query_one(
            "SELECT to_regclass('flowra_store_meta') IS NOT NULL, \
                    to_regclass('flowra_schema_migrations') IS NOT NULL",
            &[],
        )
        .await
        .map_err(db_error)?;
    let has_meta: bool = row.get(0);
    let has_migrations: bool = row.get(1);
    if !has_meta {
        if has_migrations {
            return Err(StoreError::Database(
                "metadata bootstrap is partial: migrations table exists without store metadata"
                    .to_string(),
            ));
        }
        return Ok(SchemaState { schema_version: 0 });
    }
    if !has_migrations {
        return Err(StoreError::Database(
            "metadata bootstrap is partial: store metadata exists without migrations table"
                .to_string(),
        ));
    }
    let meta = client
        .query_opt(
            "SELECT format_version, schema_version FROM flowra_store_meta WHERE id = 1",
            &[],
        )
        .await
        .map_err(db_error)?
        .ok_or_else(|| {
            StoreError::Database("flowra_store_meta is missing its singleton row".to_string())
        })?;
    let format_version: i32 = meta.get(0);
    let schema_version: i64 = meta.get(1);
    if format_version != METADATA_FORMAT_VERSION {
        return Err(StoreError::UnsupportedVersion(format!(
            "metadata format v{format_version} is not supported by this reader (expected v{METADATA_FORMAT_VERSION})"
        )));
    }
    if !(0..=METADATA_LATEST_SCHEMA).contains(&schema_version) {
        return Err(StoreError::UnsupportedVersion(format!(
            "metadata schema v{schema_version} is newer than supported v{METADATA_LATEST_SCHEMA}"
        )));
    }
    let rows = client
        .query(
            "SELECT version, name, checksum FROM flowra_schema_migrations ORDER BY version",
            &[],
        )
        .await
        .map_err(db_error)?;
    let mut max_version = 0i64;
    for row in rows {
        let version: i64 = row.get(0);
        let name: String = row.get(1);
        let checksum: String = row.get(2);
        let migration = MIGRATIONS
            .iter()
            .find(|migration| migration.version == version)
            .ok_or_else(|| {
                StoreError::UnsupportedVersion(format!(
                    "metadata has unknown applied migration v{version} ({name})"
                ))
            })?;
        if migration.name != name {
            return Err(StoreError::UnsupportedVersion(format!(
                "metadata migration v{version} has unexpected name {name:?}"
            )));
        }
        if migration.checksum() != checksum {
            return Err(StoreError::UnsupportedVersion(format!(
                "metadata migration v{version} checksum does not match this binary"
            )));
        }
        max_version = max_version.max(version);
    }
    if max_version != schema_version {
        return Err(StoreError::UnsupportedVersion(format!(
            "metadata schema version v{schema_version} disagrees with applied migrations up to v{max_version}"
        )));
    }
    Ok(SchemaState { schema_version })
}

async fn ensure_bootstrap<C: GenericClient>(client: &C) -> Result<bool, StoreError> {
    let row = client
        .query_one(
            "SELECT to_regclass('flowra_store_meta') IS NOT NULL, \
                    to_regclass('flowra_schema_migrations') IS NOT NULL",
            &[],
        )
        .await
        .map_err(db_error)?;
    let has_meta: bool = row.get(0);
    let has_migrations: bool = row.get(1);
    match (has_meta, has_migrations) {
        (true, true) => Ok(true),
        (false, false) => Ok(false),
        _ => Err(StoreError::Database(
            "metadata bootstrap is partial; refusing to guess schema state".to_string(),
        )),
    }
}

fn advisory_key(namespace: &str, id: &str) -> i64 {
    let digest = sha256_hex(format!("{namespace}\0{id}").as_bytes());
    let bytes = hex::decode(&digest[..16]).expect("hex digest");
    let mut raw = [0u8; 8];
    raw.copy_from_slice(&bytes);
    i64::from_be_bytes(raw)
}

fn plan_from_row(row: &Row) -> PlanRecord {
    PlanRecord {
        plan_id: row.get(0),
        task_id: row.get(1),
        version: row.get(2),
        digest: row.get(3),
        document: row.get(4),
        created_at: row.get(5),
    }
}

fn job_from_row(row: &Row) -> JobRecord {
    JobRecord {
        job_id: row.get(0),
        task_id: row.get(1),
        plan_id: row.get(2),
        plan_version: row.get(3),
        generation: row.get(4),
        state: row.get(5),
        plugin_digest: row.get(6),
        payload: row.get(7),
        created_at: row.get(8),
        updated_at: row.get(9),
    }
}

fn sync_from_row(row: &Row) -> SyncTaskRecord {
    SyncTaskRecord {
        sync_id: row.get(0),
        revision: row.get(1),
        state: row.get(2),
        payload: row.get(3),
        created_at: row.get(4),
        updated_at: row.get(5),
    }
}

fn decision_from_row(row: &Row) -> Result<CommitDecisionRecord, StoreError> {
    let run_id: String = row.get(0);
    let checkpoint_id: String = row.get(1);
    let fencing_epoch: i64 = row.get(2);
    let decision_raw: String = row.get(3);
    let decision = match decision_raw.as_str() {
        "commit" => CommitDecisionKind::Commit,
        "abort" => CommitDecisionKind::Abort,
        other => {
            return Err(StoreError::Corrupt(format!(
                "commit decision for {run_id}/{checkpoint_id} has unknown value {other:?}"
            )));
        }
    };
    let manifest: Value = row.get(4);
    let manifest_digest: String = row.get(5);
    let actual = canonical_json_sha256_hex(&manifest)?;
    if actual != manifest_digest {
        return Err(StoreError::Corrupt(format!(
            "commit decision manifest for {run_id}/{checkpoint_id} does not match its digest"
        )));
    }
    Ok(CommitDecisionRecord {
        run_id,
        checkpoint_id,
        fencing_epoch,
        decision,
        manifest,
        manifest_digest,
        decided_at: row.get(6),
    })
}

fn audit_from_row(row: &Row) -> AuditRecord {
    AuditRecord {
        seq: row.get(0),
        actor: row.get(1),
        action: row.get(2),
        resource: row.get(3),
        outcome: row.get(4),
        correlation_id: row.get(5),
        details: row.get(6),
        occurred_at: row.get(7),
    }
}

fn object_ref_from_row(row: &Row) -> Result<ObjectRefRecord, StoreError> {
    let object_kind_raw: String = row.get(2);
    let object_kind = ObjectKind::parse(&object_kind_raw).ok_or_else(|| {
        StoreError::Corrupt(format!(
            "unknown object kind {object_kind_raw:?} in reference"
        ))
    })?;
    Ok(ObjectRefRecord {
        owner_kind: row.get(0),
        owner_id: row.get(1),
        object_kind,
        digest: row.get(3),
        size_bytes: row.get(4),
        created_at: row.get(5),
    })
}

async fn insert_audit<C: GenericClient>(client: &C, event: &AuditEvent) -> Result<i64, StoreError> {
    validate_audit(event)?;
    let row = client
        .query_one(
            "INSERT INTO flowra_audit (actor, action, resource, outcome, correlation_id, details) \
             VALUES ($1, $2, $3, $4, $5, $6::jsonb) RETURNING seq",
            &[
                &event.actor,
                &event.action,
                &event.resource,
                &event.outcome,
                &event.correlation_id,
                &event.details,
            ],
        )
        .await
        .map_err(db_error)?;
    Ok(row.get(0))
}

pub(crate) fn validate_audit(event: &AuditEvent) -> Result<(), StoreError> {
    validate_text("audit actor", &event.actor, 512)?;
    validate_text("audit action", &event.action, 512)?;
    validate_text("audit resource", &event.resource, 512)?;
    validate_text("audit outcome", &event.outcome, 128)?;
    if let Some(correlation_id) = &event.correlation_id {
        validate_text("audit correlation_id", correlation_id, 512)?;
    }
    if !event.details.is_object() {
        return Err(StoreError::InvalidInput(
            "audit details must be a JSON object".to_string(),
        ));
    }
    validate_json("audit details", &event.details, MAX_AUDIT_DETAILS_BYTES)
}

pub(crate) fn validate_id(label: &str, value: &str) -> Result<(), StoreError> {
    validate_text(label, value, 256)
}

pub(crate) fn validate_text(label: &str, value: &str, max_bytes: usize) -> Result<(), StoreError> {
    if value.is_empty()
        || value.len() > max_bytes
        || value.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(StoreError::InvalidInput(format!(
            "{label} must be 1..={max_bytes} printable bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_json(
    label: &str,
    value: &Value,
    max_bytes: usize,
) -> Result<(), StoreError> {
    let encoded = serde_json::to_vec(value)
        .map_err(|_| StoreError::InvalidInput(format!("{label} is not serializable JSON")))?;
    if encoded.len() > max_bytes {
        return Err(StoreError::InvalidInput(format!(
            "{label} is {} bytes, exceeding limit {max_bytes}",
            encoded.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn config_debug_redacts_password() {
        let config = PgConfig::new(
            "db.internal",
            5432,
            "flowra",
            "super-secret-password",
            "flowra",
        );
        let text = format!("{config:?}");
        assert!(!text.contains("super-secret-password"));
        assert!(text.contains("<redacted>"));
        assert!(text.contains("VerifyFull"));
    }

    #[test]
    fn config_validation_rejects_bad_values() {
        let mut config = PgConfig::new("db.internal", 5432, "flowra", "pw", "flowra");
        assert!(validate_pg_config(&config).is_ok());
        config.port = 0;
        assert!(matches!(
            validate_pg_config(&config),
            Err(StoreError::Config(_))
        ));
        let config = PgConfig::new("", 5432, "flowra", "pw", "flowra");
        assert!(matches!(
            validate_pg_config(&config),
            Err(StoreError::Config(_))
        ));
        let mut config = PgConfig::new("db.internal", 5432, "flowra", "pw", "flowra");
        config.password = String::new();
        assert!(matches!(
            validate_pg_config(&config),
            Err(StoreError::Config(_))
        ));
    }

    #[test]
    fn migration_checksums_change_with_sql() {
        let checksum = migration_checksum(1, "base", "UP", "DOWN");
        assert_eq!(checksum.len(), 64);
        assert_ne!(checksum, migration_checksum(1, "base", "UP2", "DOWN"));
        assert_ne!(checksum, migration_checksum(1, "base", "UP", "DOWN2"));
        let all: Vec<String> = MIGRATIONS.iter().map(Migration::checksum).collect();
        assert_eq!(all.len(), 3);
        assert_ne!(all[0], all[1]);
        assert_ne!(all[1], all[2]);
        assert_ne!(all[0], all[2]);
    }

    #[test]
    fn advisory_keys_are_stable_and_distinct() {
        let first = advisory_key("flowra-commit", "run-1");
        assert_eq!(first, advisory_key("flowra-commit", "run-1"));
        assert_ne!(first, advisory_key("flowra-commit", "run-2"));
        assert_ne!(first, advisory_key("flowra-sync", "run-1"));
    }

    #[test]
    fn input_validation_rejects_oversized_and_control_values() {
        assert!(validate_id("id", "run-1").is_ok());
        assert!(matches!(
            validate_id("id", ""),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_id("id", "line\nbreak"),
            Err(StoreError::InvalidInput(_))
        ));
        assert!(matches!(
            validate_json(
                "payload",
                &json!({"a": "x".repeat(MAX_JSON_BYTES)}),
                MAX_JSON_BYTES
            ),
            Err(StoreError::InvalidInput(_))
        ));
    }
}
