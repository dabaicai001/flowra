//! MySQL 8 production metadata adapter implementing the same
//! [`MetadataStore`] contract as PostgreSQL.
//!
//! MySQL-specific notes:
//! * Identifier, state and digest columns use binary/ascii collations so
//!   case-sensitive Flowra identities keep the same semantics as PostgreSQL.
//! * MySQL DDL commits implicitly, so migrations use idempotent
//!   `CREATE TABLE IF NOT EXISTS` / `DROP TABLE IF EXISTS` statements and an
//!   applied migration is recorded only after all of its statements succeed.
//!   A failure can leave a partially created but invisible schema that a
//!   retry completes; `schema_version` advances only after the full step.
//! * Run-fenced commit decisions lock a `flowra_run_fences` row inside the
//!   transaction instead of relying on process-local locks.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use mysql_async::prelude::*;
use mysql_async::{Conn, Params, Pool, Row, TxOpts, Value as MyValue};
use serde_json::Value;

use crate::error::StoreError;
use crate::metadata::{
    AuditEvent, AuditRecord, CommitDecisionInput, CommitDecisionKind, CommitDecisionRecord,
    IdempotencyBegin, JobRecord, MAX_AUDIT_PAGE, MAX_DOCUMENT_BYTES, MAX_JSON_BYTES,
    METADATA_FORMAT_VERSION, METADATA_LATEST_SCHEMA, MetadataStore, NewJob, NewPlan, NewSyncTask,
    ObjectRefInput, ObjectRefRecord, PlanRecord, SyncTaskRecord, validate_audit, validate_id,
    validate_json, validate_text,
};
use crate::object::{ObjectKind, canonical_json_sha256_hex, sha256_hex, validate_digest};
use crate::records::{
    ExpectedRevision, Record, RecordMutation, RecordOrder, RuntimeRecordsStore,
    expected_revision_i64, record_list_window, record_order_clause, validate_record_key,
    validate_record_mutations, validate_record_scope, validate_stored_record,
};

macro_rules! pos {
    ($($value:expr),* $(,)?) => {
        Params::Positional(vec![$(MyValue::from($value)),*])
    };
}
const MIGRATION_LOCK: &str = "flowra_store_migrate";

struct Migration {
    version: i64,
    name: &'static str,
    up: &'static [&'static str],
    down: &'static [&'static str],
}

impl Migration {
    fn checksum(&self) -> String {
        let up = self.up.join("\n;\n");
        let down = self.down.join("\n;\n");
        sha256_hex(format!("{}\n{}\n{}\n----\n{}", self.version, self.name, up, down).as_bytes())
    }
}

const BOOTSTRAP: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS flowra_store_meta (\
        id TINYINT PRIMARY KEY, \
        format_version INT NOT NULL, \
        schema_version BIGINT NOT NULL, \
        updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_schema_migrations (\
        version BIGINT PRIMARY KEY, \
        name VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        checksum CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        applied_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)\
     ) ENGINE=InnoDB",
];

const V1_UP: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS flowra_plans (\
        plan_id VARBINARY(256) NOT NULL, \
        task_id VARBINARY(256) NOT NULL, \
        version BIGINT NOT NULL, \
        digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        document JSON NOT NULL, \
        created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        PRIMARY KEY (plan_id, version), \
        UNIQUE KEY flowra_plans_task_version_uq (task_id, version), \
        KEY flowra_plans_task_latest_idx (task_id, version DESC)\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_jobs (\
        job_id VARBINARY(256) PRIMARY KEY, \
        task_id VARBINARY(256) NOT NULL, \
        plan_id VARBINARY(256) NOT NULL, \
        plan_version BIGINT NOT NULL, \
        generation BIGINT NOT NULL, \
        state VARBINARY(128) NOT NULL, \
        plugin_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL, \
        payload JSON NOT NULL, \
        created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_sync_tasks (\
        sync_id VARBINARY(256) PRIMARY KEY, \
        revision BIGINT NOT NULL, \
        state VARBINARY(128) NOT NULL, \
        payload JSON NOT NULL, \
        created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_commit_decisions (\
        run_id VARBINARY(256) NOT NULL, \
        checkpoint_id VARBINARY(256) NOT NULL, \
        fencing_epoch BIGINT NOT NULL, \
        decision VARCHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        manifest JSON NOT NULL, \
        manifest_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        decided_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        PRIMARY KEY (run_id, checkpoint_id), \
        KEY flowra_commit_decisions_run_idx (run_id, fencing_epoch)\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_run_fences (\
        run_id VARBINARY(256) PRIMARY KEY, \
        max_epoch BIGINT NOT NULL\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_idempotency (\
        scope VARBINARY(256) NOT NULL, \
        `key` VARBINARY(512) NOT NULL, \
        request_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, \
        response JSON NULL, \
        created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        completed_at DATETIME(3) NULL, \
        PRIMARY KEY (scope, `key`), \
        CONSTRAINT flowra_idempotency_state_chk CHECK (state IN ('pending', 'completed')), \
        CONSTRAINT flowra_idempotency_shape_chk CHECK (\
            (state = 'pending' AND response IS NULL AND completed_at IS NULL) OR \
            (state = 'completed' AND response IS NOT NULL AND completed_at IS NOT NULL)\
        )\
     ) ENGINE=InnoDB",
    "CREATE TABLE IF NOT EXISTS flowra_audit (\
        seq BIGINT NOT NULL AUTO_INCREMENT, \
        occurred_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3), \
        actor VARBINARY(512) NOT NULL, \
        action VARBINARY(512) NOT NULL, \
        resource VARBINARY(512) NOT NULL, \
        outcome VARBINARY(128) NOT NULL, \
        correlation_id VARBINARY(512) NULL, \
        details JSON NOT NULL, \
        PRIMARY KEY (seq)\
     ) ENGINE=InnoDB",
];

const V1_DOWN: &[&str] = &[
    "DROP TABLE IF EXISTS flowra_audit",
    "DROP TABLE IF EXISTS flowra_idempotency",
    "DROP TABLE IF EXISTS flowra_commit_decisions",
    "DROP TABLE IF EXISTS flowra_run_fences",
    "DROP TABLE IF EXISTS flowra_sync_tasks",
    "DROP TABLE IF EXISTS flowra_jobs",
    "DROP TABLE IF EXISTS flowra_plans",
    "DROP TABLE IF EXISTS flowra_schema_migrations",
    "DROP TABLE IF EXISTS flowra_store_meta",
];

const V2_UP: &[&str] = &[concat!(
    "CREATE TABLE IF NOT EXISTS flowra_object_refs (",
    " owner_kind VARBINARY(256) NOT NULL,",
    " owner_id VARBINARY(256) NOT NULL,",
    " object_kind VARBINARY(32) NOT NULL,",
    " digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,",
    " size_bytes BIGINT NOT NULL,",
    " created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),",
    " PRIMARY KEY (owner_kind, owner_id, object_kind, digest),",
    " KEY flowra_object_refs_digest_idx (digest)",
    ") ENGINE=InnoDB"
)];

const V2_DOWN: &[&str] = &["DROP TABLE IF EXISTS flowra_object_refs"];

const V3_UP: &[&str] = &[concat!(
    "CREATE TABLE IF NOT EXISTS flowra_runtime_records (",
    " scope VARBINARY(128) NOT NULL,",
    " `key` VARBINARY(512) NOT NULL,",
    " ordinal BIGINT NOT NULL AUTO_INCREMENT,",
    " revision BIGINT NOT NULL,",
    " sort_key BIGINT NOT NULL,",
    " `value` JSON NOT NULL,",
    " updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),",
    " PRIMARY KEY (scope, `key`),",
    " UNIQUE KEY flowra_runtime_records_ordinal_uq (ordinal),",
    " KEY flowra_runtime_records_scope_ordinal_idx (scope, ordinal),",
    " KEY flowra_runtime_records_scope_sort_idx (scope, sort_key DESC, `key` ASC),",
    " CONSTRAINT flowra_runtime_records_revision_chk CHECK (revision >= 1)",
    ") ENGINE=InnoDB"
)];

const V3_DOWN: &[&str] = &["DROP TABLE IF EXISTS flowra_runtime_records"];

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
    DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%fZ')";

const JOB_COLUMNS: &str = "job_id, task_id, plan_id, plan_version, generation, state, plugin_digest, payload, \
    DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%fZ'), DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%fZ')";

const SYNC_COLUMNS: &str = "sync_id, revision, state, payload, \
    DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%fZ'), DATE_FORMAT(updated_at, '%Y-%m-%dT%H:%i:%s.%fZ')";

const DECISION_COLUMNS: &str = "run_id, checkpoint_id, fencing_epoch, decision, manifest, manifest_digest, \
    DATE_FORMAT(decided_at, '%Y-%m-%dT%H:%i:%s.%fZ')";

const AUDIT_COLUMNS: &str = "seq, actor, action, resource, outcome, correlation_id, details, \
    DATE_FORMAT(occurred_at, '%Y-%m-%dT%H:%i:%s.%fZ')";

const OBJECT_REF_COLUMNS: &str = "owner_kind, owner_id, object_kind, digest, size_bytes, \
    DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%s.%fZ')";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MySqlSslMode {
    /// Plaintext for explicitly isolated local test fixtures only.
    Disable,
    /// TLS with certificate/hostname verification using rustls roots.
    VerifyFull,
}

/// MySQL connection settings. `Debug` redacts the password.
#[derive(Clone)]
pub struct MySqlConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub ssl_mode: MySqlSslMode,
    /// Optional custom CA bundle (PEM/DER). When set, built-in roots are
    /// disabled and `server_name` must be supplied explicitly.
    pub root_ca: Option<PathBuf>,
    /// Expected MySQL server certificate DNS name or IP literal.
    pub server_name: Option<String>,
    pub connect_timeout_ms: u64,
}

impl MySqlConfig {
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        password: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password: password.into(),
            database: database.into(),
            ssl_mode: MySqlSslMode::VerifyFull,
            root_ca: None,
            server_name: None,
            connect_timeout_ms: 10_000,
        }
    }

    pub fn with_tls_ca(
        mut self,
        root_ca: impl Into<PathBuf>,
        server_name: impl Into<String>,
    ) -> Self {
        self.root_ca = Some(root_ca.into());
        self.server_name = Some(server_name.into());
        self
    }
}

impl fmt::Debug for MySqlConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MySqlConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("database", &self.database)
            .field("ssl_mode", &self.ssl_mode)
            .field("root_ca", &self.root_ca)
            .field("server_name", &self.server_name)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .finish()
    }
}

/// MySQL 8 metadata store implementing [`MetadataStore`].
pub struct MySqlMetadataStore {
    pool: Pool,
    timeout: Duration,
}

impl fmt::Debug for MySqlMetadataStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MySqlMetadataStore")
            .finish_non_exhaustive()
    }
}

impl MySqlMetadataStore {
    pub async fn connect(config: &MySqlConfig) -> Result<Self, StoreError> {
        Ok(Self {
            pool: build_pool(config).await?,
            timeout: Duration::from_millis(config.connect_timeout_ms),
        })
    }

    /// Rebuild the connection pool for rotated database credentials or TLS
    /// material without changing stored metadata. The new pool is validated
    /// before the old pool is dropped; a failed rebuild leaves the existing
    /// store untouched.
    pub async fn reconnect(&mut self, config: &MySqlConfig) -> Result<(), StoreError> {
        let pool = build_pool(config).await?;
        self.pool = pool;
        self.timeout = Duration::from_millis(config.connect_timeout_ms);
        Ok(())
    }

    async fn conn(&self) -> Result<Conn, StoreError> {
        tokio::time::timeout(self.timeout, self.pool.get_conn())
            .await
            .map_err(|_| StoreError::Unavailable("MySQL pool timeout".into()))?
            .map_err(db_error)
    }

    async fn transaction(&self) -> Result<mysql_async::Transaction<'static>, StoreError> {
        tokio::time::timeout(self.timeout, self.pool.start_transaction(TxOpts::default()))
            .await
            .map_err(|_| StoreError::Unavailable("MySQL transaction start timeout".into()))?
            .map_err(db_error)
    }
}

async fn build_pool(config: &MySqlConfig) -> Result<Pool, StoreError> {
    // mysql_async/rustls has no process-global provider installed by
    // default when both ring and aws-lc-rs features are unified in a
    // workspace. Select Flowra's audited provider explicitly.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    validate_mysql_config(config)?;
    let mut builder = mysql_async::OptsBuilder::default()
        .ip_or_hostname(config.host.as_str())
        .tcp_port(config.port)
        .user(Some(config.user.as_str()))
        .pass(Some(config.password.as_str()))
        .db_name(Some(config.database.as_str()))
        .prefer_socket(false)
        .tcp_nodelay(true)
        .setup(vec!["SET SESSION time_zone = '+00:00'"]);
    builder = match config.ssl_mode {
        MySqlSslMode::Disable => builder.ssl_opts(None),
        MySqlSslMode::VerifyFull => {
            let ssl = match (&config.root_ca, &config.server_name) {
                (Some(ca), Some(server_name)) => mysql_async::SslOpts::default()
                    .with_root_certs(vec![ca.clone().into()])
                    .with_disable_built_in_roots(true)
                    .with_danger_tls_hostname_override(Some(server_name.clone())),
                (None, None) => mysql_async::SslOpts::default(),
                _ => {
                    return Err(StoreError::Config(
                        "MySQL custom TLS requires both root_ca and server_name".into(),
                    ));
                }
            };
            builder.ssl_opts(Some(ssl))
        }
    };
    let pool = Pool::new(builder);
    let mut conn = tokio::time::timeout(
        Duration::from_millis(config.connect_timeout_ms),
        pool.get_conn(),
    )
    .await
    .map_err(|_| StoreError::Unavailable("MySQL connect timed out".to_string()))?
    .map_err(connect_error)?;
    read_state(&mut conn).await?;
    drop(conn);
    Ok(pool)
}

#[async_trait]
impl MetadataStore for MySqlMetadataStore {
    async fn schema_version(&self) -> Result<i64, StoreError> {
        let mut conn = self.conn().await?;
        Ok(read_state(&mut conn).await?.1)
    }

    async fn migrate_to(&mut self, target: i64) -> Result<i64, StoreError> {
        if !(0..=METADATA_LATEST_SCHEMA).contains(&target) {
            return Err(StoreError::UnsupportedVersion(format!(
                "requested metadata schema v{target} is outside supported 0..={METADATA_LATEST_SCHEMA}"
            )));
        }
        let mut conn = self.conn().await?;
        let acquired: Option<i64> = conn
            .exec_first("SELECT GET_LOCK(?, 30)", pos!(MIGRATION_LOCK))
            .await
            .map_err(db_error)?;
        if acquired != Some(1) {
            return Err(StoreError::Unavailable(
                "cannot acquire MySQL metadata migration lock".to_string(),
            ));
        }
        let result = migrate_locked(&mut conn, target).await;
        let _ = conn
            .query_drop("SELECT RELEASE_LOCK('flowra_store_migrate')")
            .await;
        result
    }

    async fn put_plan(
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
        let mut tx = self.transaction().await?;
        let inserted = tx
            .exec_drop(
                "INSERT INTO flowra_plans (plan_id, task_id, version, digest, document) VALUES (?, ?, ?, ?, ?)",
                pos!(
                    plan.plan_id.as_str(),
                    plan.task_id.as_str(),
                    plan.version,
                    plan.digest.as_str(),
                    json_param(&plan.document)
                ),
            )
            .await;
        match inserted {
            Ok(()) => {
                if let Some(event) = audit {
                    insert_audit(&mut tx, event).await?;
                }
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!(
                            "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE plan_id = ? AND version = ?"
                        ),
                        pos!(plan.plan_id.as_str(), plan.version),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| StoreError::Database("inserted plan not found".to_string()))?;
                let record = plan_from_row(&row)?;
                tx.commit().await.map_err(db_error)?;
                Ok((record, true))
            }
            Err(error) if is_duplicate(&error) => {
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!(
                            "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE plan_id = ? AND version = ? FOR UPDATE"
                        ),
                        pos!(plan.plan_id.as_str(), plan.version),
                    )
                    .await
                    .map_err(db_error)?;
                let Some(row) = row else {
                    return Err(StoreError::Conflict(format!(
                        "plan {} v{} conflicts with another task version",
                        plan.plan_id, plan.version
                    )));
                };
                let existing = plan_from_row(&row)?;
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
            Err(error) => Err(db_error(error)),
        }
    }

    async fn get_plan(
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
        let mut conn = self.conn().await?;
        let row = conn
            .exec_first::<Row, _, _>(
                &format!(
                    "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE plan_id = ? AND version = ?"
                ),
                pos!(plan_id, version),
            )
            .await
            .map_err(db_error)?;
        row.as_ref().map(plan_from_row).transpose()
    }

    async fn latest_plan(&self, task_id: &str) -> Result<Option<PlanRecord>, StoreError> {
        validate_id("task_id", task_id)?;
        let mut conn = self.conn().await?;
        let row = conn
            .exec_first::<Row, _, _>(
                &format!(
                    "SELECT {PLAN_COLUMNS} FROM flowra_plans WHERE task_id = ? ORDER BY version DESC LIMIT 1"
                ),
                pos!(task_id),
            )
            .await
            .map_err(db_error)?;
        row.as_ref().map(plan_from_row).transpose()
    }

    async fn create_job(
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
        let mut tx = self.transaction().await?;
        let inserted = tx
            .exec_drop(
                "INSERT INTO flowra_jobs \
                 (job_id, task_id, plan_id, plan_version, generation, state, plugin_digest, payload) \
                 VALUES (?, ?, ?, ?, 1, ?, ?, ?)",
                pos!(
                    job.job_id.as_str(),
                    job.task_id.as_str(),
                    plan_id_param(&job.plan_id),
                    job.plan_version,
                    job.state.as_str(),
                    job.plugin_digest.as_deref(),
                    json_param(&job.payload)
                ),
            )
            .await;
        match inserted {
            Ok(()) => {
                if let Some(event) = audit {
                    insert_audit(&mut tx, event).await?;
                }
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!("SELECT {JOB_COLUMNS} FROM flowra_jobs WHERE job_id = ?"),
                        pos!(job.job_id.as_str()),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| StoreError::Database("inserted job not found".to_string()))?;
                let record = job_from_row(&row)?;
                tx.commit().await.map_err(db_error)?;
                Ok((record, true))
            }
            Err(error) if is_duplicate(&error) => {
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!(
                            "SELECT {JOB_COLUMNS} FROM flowra_jobs WHERE job_id = ? FOR UPDATE"
                        ),
                        pos!(job.job_id.as_str()),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| StoreError::Conflict("job creation conflict".to_string()))?;
                let existing = job_from_row(&row)?;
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
            Err(error) => Err(db_error(error)),
        }
    }

    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StoreError> {
        validate_id("job_id", job_id)?;
        let mut conn = self.conn().await?;
        let row = conn
            .exec_first::<Row, _, _>(
                &format!("SELECT {JOB_COLUMNS} FROM flowra_jobs WHERE job_id = ?"),
                pos!(job_id),
            )
            .await
            .map_err(db_error)?;
        row.as_ref().map(job_from_row).transpose()
    }

    async fn transition_job(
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
        let mut tx = self.transaction().await?;
        let affected = affected_rows(
            tx.exec_iter(
                "UPDATE flowra_jobs SET generation = generation + 1, state = ?, \
                 payload = ?, updated_at = CURRENT_TIMESTAMP(3) \
                 WHERE job_id = ? AND generation = ?",
                pos!(
                    new_state,
                    json_param(&new_payload),
                    job_id,
                    expected_generation
                ),
            )
            .await
            .map_err(db_error)?,
        )
        .await?;
        if affected != 1 {
            let exists: Option<i64> = tx
                .exec_first("SELECT 1 FROM flowra_jobs WHERE job_id = ?", pos!(job_id))
                .await
                .map_err(db_error)?;
            return if exists.is_some() {
                Err(StoreError::Fenced(format!(
                    "job {job_id} generation {expected_generation} is stale"
                )))
            } else {
                Err(StoreError::NotFound(format!("job {job_id}")))
            };
        }
        let row = tx
            .exec_first::<Row, _, _>(
                &format!("SELECT {JOB_COLUMNS} FROM flowra_jobs WHERE job_id = ?"),
                pos!(job_id),
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::NotFound(format!("job {job_id}")))?;
        let record = job_from_row(&row)?;
        if let Some(event) = audit {
            insert_audit(&mut tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(record)
    }

    async fn create_sync_task(
        &mut self,
        sync: NewSyncTask,
        audit: Option<&AuditEvent>,
    ) -> Result<(SyncTaskRecord, bool), StoreError> {
        validate_id("sync_id", &sync.sync_id)?;
        validate_text("sync state", &sync.state, 128)?;
        validate_json("sync payload", &sync.payload, MAX_JSON_BYTES)?;
        let mut tx = self.transaction().await?;
        let inserted = tx
            .exec_drop(
                "INSERT INTO flowra_sync_tasks (sync_id, revision, state, payload) VALUES (?, 1, ?, ?)",
                pos!(
                    sync.sync_id.as_str(),
                    sync.state.as_str(),
                    json_param(&sync.payload)
                ),
            )
            .await;
        match inserted {
            Ok(()) => {
                if let Some(event) = audit {
                    insert_audit(&mut tx, event).await?;
                }
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!("SELECT {SYNC_COLUMNS} FROM flowra_sync_tasks WHERE sync_id = ?"),
                        pos!(sync.sync_id.as_str()),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| {
                        StoreError::Database("inserted sync task not found".to_string())
                    })?;
                let record = sync_from_row(&row)?;
                tx.commit().await.map_err(db_error)?;
                Ok((record, true))
            }
            Err(error) if is_duplicate(&error) => {
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!(
                            "SELECT {SYNC_COLUMNS} FROM flowra_sync_tasks WHERE sync_id = ? FOR UPDATE"
                        ),
                        pos!(sync.sync_id.as_str()),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| StoreError::Conflict("sync task creation conflict".to_string()))?;
                let existing = sync_from_row(&row)?;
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
            Err(error) => Err(db_error(error)),
        }
    }

    async fn get_sync_task(&self, sync_id: &str) -> Result<Option<SyncTaskRecord>, StoreError> {
        validate_id("sync_id", sync_id)?;
        let mut conn = self.conn().await?;
        let row = conn
            .exec_first::<Row, _, _>(
                &format!("SELECT {SYNC_COLUMNS} FROM flowra_sync_tasks WHERE sync_id = ?"),
                pos!(sync_id),
            )
            .await
            .map_err(db_error)?;
        row.as_ref().map(sync_from_row).transpose()
    }

    async fn save_sync_task(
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
        let mut tx = self.transaction().await?;
        let affected = affected_rows(
            tx.exec_iter(
                "UPDATE flowra_sync_tasks SET revision = revision + 1, state = ?, \
                 payload = ?, updated_at = CURRENT_TIMESTAMP(3) \
                 WHERE sync_id = ? AND revision = ?",
                pos!(state, json_param(&payload), sync_id, expected_revision),
            )
            .await
            .map_err(db_error)?,
        )
        .await?;
        if affected != 1 {
            let exists: Option<i64> = tx
                .exec_first(
                    "SELECT 1 FROM flowra_sync_tasks WHERE sync_id = ?",
                    pos!(sync_id),
                )
                .await
                .map_err(db_error)?;
            return if exists.is_some() {
                Err(StoreError::Fenced(format!(
                    "sync task {sync_id} revision {expected_revision} is stale"
                )))
            } else {
                Err(StoreError::NotFound(format!("sync task {sync_id}")))
            };
        }
        let row = tx
            .exec_first::<Row, _, _>(
                &format!("SELECT {SYNC_COLUMNS} FROM flowra_sync_tasks WHERE sync_id = ?"),
                pos!(sync_id),
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::NotFound(format!("sync task {sync_id}")))?;
        let record = sync_from_row(&row)?;
        if let Some(event) = audit {
            insert_audit(&mut tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(record)
    }

    async fn record_commit_decision(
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
        let mut tx = self.transaction().await?;
        // Lock the run-fence row for this run inside the transaction.
        tx.exec_drop(
            "INSERT INTO flowra_run_fences (run_id, max_epoch) VALUES (?, 0) \
             ON DUPLICATE KEY UPDATE run_id = flowra_run_fences.run_id",
            pos!(input.run_id.as_str()),
        )
        .await
        .map_err(db_error)?;
        let max_epoch: i64 = tx
            .exec_first(
                "SELECT max_epoch FROM flowra_run_fences WHERE run_id = ? FOR UPDATE",
                pos!(input.run_id.as_str()),
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::Database("run fence row missing".to_string()))?;
        let existing_row = tx
            .exec_first::<Row, _, _>(
                &format!(
                    "SELECT {DECISION_COLUMNS} FROM flowra_commit_decisions \
                     WHERE run_id = ? AND checkpoint_id = ? FOR UPDATE"
                ),
                pos!(input.run_id.as_str(), input.checkpoint_id.as_str()),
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
        if input.fencing_epoch < max_epoch {
            return Err(StoreError::Fenced(format!(
                "epoch {} is behind run {} fencing epoch {max_epoch}",
                input.fencing_epoch, input.run_id
            )));
        }
        tx.exec_drop(
            "INSERT INTO flowra_commit_decisions \
             (run_id, checkpoint_id, fencing_epoch, decision, manifest, manifest_digest) \
             VALUES (?, ?, ?, ?, ?, ?)",
            pos!(
                input.run_id.as_str(),
                input.checkpoint_id.as_str(),
                input.fencing_epoch,
                input.decision.as_str(),
                json_param(&input.manifest),
                manifest_digest.as_str()
            ),
        )
        .await
        .map_err(db_error)?;
        if input.fencing_epoch > max_epoch {
            tx.exec_drop(
                "UPDATE flowra_run_fences SET max_epoch = ? WHERE run_id = ?",
                pos!(input.fencing_epoch, input.run_id.as_str()),
            )
            .await
            .map_err(db_error)?;
        }
        let row = tx
            .exec_first::<Row, _, _>(
                &format!(
                    "SELECT {DECISION_COLUMNS} FROM flowra_commit_decisions \
                     WHERE run_id = ? AND checkpoint_id = ?"
                ),
                pos!(input.run_id.as_str(), input.checkpoint_id.as_str()),
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::Database("inserted decision not found".to_string()))?;
        let record = decision_from_row(&row)?;
        if let Some(event) = audit {
            insert_audit(&mut tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok((record, true))
    }

    async fn get_commit_decision(
        &self,
        run_id: &str,
        checkpoint_id: &str,
    ) -> Result<Option<CommitDecisionRecord>, StoreError> {
        validate_id("run_id", run_id)?;
        validate_id("checkpoint_id", checkpoint_id)?;
        let mut conn = self.conn().await?;
        let row = conn
            .exec_first::<Row, _, _>(
                &format!(
                    "SELECT {DECISION_COLUMNS} FROM flowra_commit_decisions \
                     WHERE run_id = ? AND checkpoint_id = ?"
                ),
                pos!(run_id, checkpoint_id),
            )
            .await
            .map_err(db_error)?;
        row.as_ref().map(decision_from_row).transpose()
    }

    async fn begin_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<IdempotencyBegin, StoreError> {
        validate_id("idempotency scope", scope)?;
        validate_text("idempotency key", key, 512)?;
        validate_digest(request_digest)?;
        let mut tx = self.transaction().await?;
        let inserted = tx
            .exec_drop(
                "INSERT INTO flowra_idempotency (scope, `key`, request_digest, state) \
                 VALUES (?, ?, ?, 'pending')",
                pos!(scope, key, request_digest),
            )
            .await;
        match inserted {
            Ok(()) => {
                tx.commit().await.map_err(db_error)?;
                Ok(IdempotencyBegin::Acquired)
            }
            Err(error) if is_duplicate(&error) => {
                let row = tx
                    .exec_first::<Row, _, _>(
                        "SELECT request_digest, state, response FROM flowra_idempotency \
                         WHERE scope = ? AND `key` = ? FOR UPDATE",
                        pos!(scope, key),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| StoreError::Database("idempotency row missing".to_string()))?;
                let stored_digest: String = text_col(&row, 0, "request_digest")?;
                let state: String = text_col(&row, 1, "state")?;
                if stored_digest != request_digest {
                    return Err(StoreError::Conflict(format!(
                        "idempotency key {scope}/{key} was already used for a different request"
                    )));
                }
                let result = match state.as_str() {
                    "pending" => IdempotencyBegin::Pending,
                    "completed" => IdempotencyBegin::Completed(json_col(&row, 2, "response")?),
                    _ => {
                        return Err(StoreError::Database(
                            "idempotency record has an unknown state".to_string(),
                        ));
                    }
                };
                tx.commit().await.map_err(db_error)?;
                Ok(result)
            }
            Err(error) => Err(db_error(error)),
        }
    }

    async fn complete_idempotency(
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
        let mut tx = self.transaction().await?;
        let row = tx
            .exec_first::<Row, _, _>(
                "SELECT request_digest, state, response FROM flowra_idempotency \
                 WHERE scope = ? AND `key` = ? FOR UPDATE",
                pos!(scope, key),
            )
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::NotFound(format!("idempotency key {scope}/{key}")))?;
        let stored_digest: String = text_col(&row, 0, "request_digest")?;
        let state: String = text_col(&row, 1, "state")?;
        if stored_digest != request_digest {
            return Err(StoreError::Conflict(format!(
                "idempotency key {scope}/{key} has a different request digest"
            )));
        }
        if state == "completed" {
            let stored_response = json_col(&row, 2, "response")?;
            if stored_response == response {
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
        tx.exec_drop(
            "UPDATE flowra_idempotency SET state = 'completed', response = ?, \
             updated_at = CURRENT_TIMESTAMP(3), completed_at = CURRENT_TIMESTAMP(3) \
             WHERE scope = ? AND `key` = ?",
            pos!(json_param(&response), scope, key),
        )
        .await
        .map_err(db_error)?;
        if let Some(event) = audit {
            insert_audit(&mut tx, event).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(response)
    }

    async fn abandon_idempotency(
        &mut self,
        scope: &str,
        key: &str,
        request_digest: &str,
    ) -> Result<bool, StoreError> {
        validate_id("idempotency scope", scope)?;
        validate_text("idempotency key", key, 512)?;
        validate_digest(request_digest)?;
        let mut tx = self.transaction().await?;
        let row = tx
            .exec_first::<Row, _, _>(
                "SELECT request_digest, state FROM flowra_idempotency \
                 WHERE scope = ? AND `key` = ? FOR UPDATE",
                pos!(scope, key),
            )
            .await
            .map_err(db_error)?;
        let Some(row) = row else {
            tx.commit().await.map_err(db_error)?;
            return Ok(false);
        };
        let stored_digest: String = text_col(&row, 0, "request_digest")?;
        let state: String = text_col(&row, 1, "state")?;
        if stored_digest != request_digest {
            return Err(StoreError::Conflict(format!(
                "idempotency key {scope}/{key} has a different request digest"
            )));
        }
        if state != "pending" {
            tx.commit().await.map_err(db_error)?;
            return Ok(false);
        }
        tx.exec_drop(
            "DELETE FROM flowra_idempotency WHERE scope = ? AND `key` = ?",
            pos!(scope, key),
        )
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn append_audit(&mut self, event: &AuditEvent) -> Result<i64, StoreError> {
        validate_audit(event)?;
        let mut tx = self.transaction().await?;
        let seq = insert_audit(&mut tx, event).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(seq)
    }

    async fn list_audit(&self, after_seq: i64, limit: u32) -> Result<Vec<AuditRecord>, StoreError> {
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
        let mut conn = self.conn().await?;
        let rows = conn
            .exec::<Row, _, _>(
                &format!(
                    "SELECT {AUDIT_COLUMNS} FROM flowra_audit WHERE seq > ? ORDER BY seq ASC LIMIT ? FOR SHARE"
                ),
                pos!(after_seq, limit as i64),
            )
            .await
            .map_err(db_error)?;
        rows.iter().map(audit_from_row).collect()
    }

    async fn register_object_ref(
        &mut self,
        input: ObjectRefInput,
        audit: Option<&AuditEvent>,
    ) -> Result<(ObjectRefRecord, bool), StoreError> {
        if self.schema_version().await? < 2 {
            return Err(StoreError::UnsupportedVersion(
                "metadata schema is older than required v2; run migrate_to(2)".to_string(),
            ));
        }
        validate_id("owner_kind", &input.owner_kind)?;
        validate_id("owner_id", &input.owner_id)?;
        validate_digest(&input.digest)?;
        if input.size_bytes < 0 {
            return Err(StoreError::InvalidInput(
                "object reference size_bytes must be >= 0".to_string(),
            ));
        }
        let kind = input.object_kind.as_str();
        let mut tx = self.transaction().await?;
        let inserted = tx
            .exec_drop(
                "INSERT INTO flowra_object_refs \
                 (owner_kind, owner_id, object_kind, digest, size_bytes) VALUES (?, ?, ?, ?, ?)",
                pos!(
                    input.owner_kind.as_str(),
                    input.owner_id.as_str(),
                    kind,
                    input.digest.as_str(),
                    input.size_bytes
                ),
            )
            .await;
        match inserted {
            Ok(()) => {
                if let Some(event) = audit {
                    insert_audit(&mut tx, event).await?;
                }
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!(
                            "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                             WHERE owner_kind = ? AND owner_id = ? AND object_kind = ? AND digest = ?"
                        ),
                        pos!(
                            input.owner_kind.as_str(),
                            input.owner_id.as_str(),
                            kind,
                            input.digest.as_str()
                        ),
                    )
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| StoreError::Database("inserted object ref not found".to_string()))?;
                let record = object_ref_from_row(&row)?;
                tx.commit().await.map_err(db_error)?;
                Ok((record, true))
            }
            Err(error) if is_duplicate(&error) => {
                let row = tx
                    .exec_first::<Row, _, _>(
                        &format!(
                            "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                             WHERE owner_kind = ? AND owner_id = ? AND object_kind = ? AND digest = ? \
                             FOR UPDATE"
                        ),
                        pos!(
                            input.owner_kind.as_str(),
                            input.owner_id.as_str(),
                            kind,
                            input.digest.as_str()
                        ),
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
            Err(error) => Err(db_error(error)),
        }
    }

    async fn list_object_refs(
        &self,
        owner_kind: &str,
        owner_id: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError> {
        if self.schema_version().await? < 2 {
            return Err(StoreError::UnsupportedVersion(
                "metadata schema is older than required v2".to_string(),
            ));
        }
        validate_id("owner_kind", owner_kind)?;
        validate_id("owner_id", owner_id)?;
        let mut conn = self.conn().await?;
        let rows = conn
            .exec::<Row, _, _>(
                &format!(
                    "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                     WHERE owner_kind = ? AND owner_id = ? ORDER BY object_kind, digest"
                ),
                pos!(owner_kind, owner_id),
            )
            .await
            .map_err(db_error)?;
        rows.iter().map(object_ref_from_row).collect()
    }

    async fn list_object_ref_owners(
        &self,
        digest: &str,
    ) -> Result<Vec<ObjectRefRecord>, StoreError> {
        if self.schema_version().await? < 2 {
            return Err(StoreError::UnsupportedVersion(
                "metadata schema is older than required v2".to_string(),
            ));
        }
        validate_digest(digest)?;
        let mut conn = self.conn().await?;
        let rows = conn
            .exec::<Row, _, _>(
                &format!(
                    "SELECT {OBJECT_REF_COLUMNS} FROM flowra_object_refs \
                     WHERE digest = ? ORDER BY owner_kind, owner_id, object_kind"
                ),
                pos!(digest),
            )
            .await
            .map_err(db_error)?;
        rows.iter().map(object_ref_from_row).collect()
    }
}

const RUNTIME_RECORD_COLUMNS: &str = "scope, `key`, revision, sort_key, `value`";

/// Runtime document records stored in MySQL 8 (schema v3).
///
/// Each mutation batch is one InnoDB transaction. `scope` and `key` use
/// `VARBINARY`, so lookups and ordering are byte-wise and case-sensitive.
/// Optimistic concurrency comes from the primary key (see the atomic
/// `ON DUPLICATE KEY UPDATE` for `Any`), conditional `UPDATE`/`DELETE`
/// predicates and row locks; no process-local lock is involved.
#[async_trait]
impl RuntimeRecordsStore for MySqlMetadataStore {
    async fn get_record(&self, scope: &str, key: &str) -> Result<Option<Record>, StoreError> {
        if self.schema_version().await? < 3 {
            return Err(StoreError::UnsupportedVersion(
                "metadata schema is older than required v3; run migrate_to(3)".to_string(),
            ));
        }
        validate_record_scope(scope)?;
        validate_record_key(key)?;
        let mut conn = self.conn().await?;
        let row = conn
            .exec_first::<Row, _, _>(
                &format!(
                    "SELECT {RUNTIME_RECORD_COLUMNS} FROM flowra_runtime_records \
                     WHERE scope = ? AND `key` = ?"
                ),
                pos!(scope, key),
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
        if self.schema_version().await? < 3 {
            return Err(StoreError::UnsupportedVersion(
                "metadata schema is older than required v3; run migrate_to(3)".to_string(),
            ));
        }
        let Some((limit, offset)) = record_list_window(scope, prefix, limit, offset)? else {
            return Ok(Vec::new());
        };
        let mut conn = self.conn().await?;
        let sql = format!(
            "SELECT {RUNTIME_RECORD_COLUMNS} FROM flowra_runtime_records \
             WHERE scope = ? AND LEFT(`key`, ?) = CAST(? AS BINARY) \
             ORDER BY {} LIMIT ? OFFSET ?",
            record_order_clause(order, "`key`")
        );
        let rows = conn
            .exec::<Row, _, _>(
                &sql,
                pos!(scope, prefix.len() as i64, prefix, limit, offset),
            )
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
        if self.schema_version().await? < 3 {
            return Err(StoreError::UnsupportedVersion(
                "metadata schema is older than required v3; run migrate_to(3)".to_string(),
            ));
        }
        validate_record_mutations(mutations)?;
        let mut tx = self.transaction().await?;
        let mut results = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            match mutation {
                RecordMutation::Write(write) => {
                    let record = match write.expected {
                        ExpectedRevision::Any => {
                            tx.exec_drop(
                                "INSERT INTO flowra_runtime_records \
                                 (scope, `key`, revision, sort_key, `value`) \
                                 VALUES (?, ?, 1, ?, ?) \
                                 ON DUPLICATE KEY UPDATE \
                                    revision = revision + 1, \
                                    sort_key = VALUES(sort_key), \
                                    `value` = VALUES(`value`), \
                                    updated_at = CURRENT_TIMESTAMP(3)",
                                pos!(
                                    write.scope.as_str(),
                                    write.key.as_str(),
                                    write.sort_key,
                                    json_param(&write.value)
                                ),
                            )
                            .await
                            .map_err(db_error)?;
                            select_runtime_record_mysql(&mut tx, &write.scope, &write.key).await?
                        }
                        ExpectedRevision::Missing => {
                            let inserted = tx
                                .exec_drop(
                                    "INSERT INTO flowra_runtime_records \
                                     (scope, `key`, revision, sort_key, `value`) \
                                     VALUES (?, ?, 1, ?, ?)",
                                    pos!(
                                        write.scope.as_str(),
                                        write.key.as_str(),
                                        write.sort_key,
                                        json_param(&write.value)
                                    ),
                                )
                                .await;
                            if let Err(error) = inserted {
                                if is_duplicate(&error) {
                                    let _ = tx.rollback().await;
                                    return Err(StoreError::Conflict(format!(
                                        "runtime record {}/{} already exists",
                                        write.scope, write.key
                                    )));
                                }
                                return Err(db_error(error));
                            }
                            select_runtime_record_mysql(&mut tx, &write.scope, &write.key).await?
                        }
                        ExpectedRevision::Revision(expected) => {
                            let Some(expected) = expected_revision_i64(expected) else {
                                let _ = tx.rollback().await;
                                return Err(StoreError::Fenced(format!(
                                    "runtime record {}/{} cannot match expected revision {expected}",
                                    write.scope, write.key
                                )));
                            };
                            let result = tx
                                .exec_iter(
                                    "UPDATE flowra_runtime_records SET \
                                        revision = revision + 1, sort_key = ?, `value` = ?, \
                                        updated_at = CURRENT_TIMESTAMP(3) \
                                     WHERE scope = ? AND `key` = ? AND revision = ?",
                                    pos!(
                                        write.sort_key,
                                        json_param(&write.value),
                                        write.scope.as_str(),
                                        write.key.as_str(),
                                        expected
                                    ),
                                )
                                .await
                                .map_err(db_error)?;
                            if affected_rows(result).await? != 1 {
                                let _ = tx.rollback().await;
                                return Err(StoreError::Fenced(format!(
                                    "runtime record {}/{} does not match expected revision {expected}",
                                    write.scope, write.key
                                )));
                            }
                            select_runtime_record_mysql(&mut tx, &write.scope, &write.key).await?
                        }
                    };
                    validate_stored_record(&record, &write.scope, Some(&write.key), None)?;
                    results.push(Some(record));
                }
                RecordMutation::Delete(delete) => {
                    match delete.expected {
                        ExpectedRevision::Any => {
                            tx.exec_drop(
                                "DELETE FROM flowra_runtime_records \
                                 WHERE scope = ? AND `key` = ?",
                                pos!(delete.scope.as_str(), delete.key.as_str()),
                            )
                            .await
                            .map_err(db_error)?;
                        }
                        ExpectedRevision::Revision(expected) => {
                            let Some(expected) = expected_revision_i64(expected) else {
                                let _ = tx.rollback().await;
                                return Err(StoreError::Fenced(format!(
                                    "runtime record {}/{} cannot match expected revision {expected}",
                                    delete.scope, delete.key
                                )));
                            };
                            let result = tx
                                .exec_iter(
                                    "DELETE FROM flowra_runtime_records \
                                     WHERE scope = ? AND `key` = ? AND revision = ?",
                                    pos!(delete.scope.as_str(), delete.key.as_str(), expected),
                                )
                                .await
                                .map_err(db_error)?;
                            if affected_rows(result).await? != 1 {
                                let _ = tx.rollback().await;
                                return Err(StoreError::Fenced(format!(
                                    "runtime record {}/{} does not match expected revision \
                                     {expected} for delete",
                                    delete.scope, delete.key
                                )));
                            }
                        }
                        ExpectedRevision::Missing => {
                            let _ = tx.rollback().await;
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
        tx.commit().await.map_err(db_error)?;
        Ok(results)
    }
}

async fn select_runtime_record_mysql(
    tx: &mut mysql_async::Transaction<'_>,
    scope: &str,
    key: &str,
) -> Result<Record, StoreError> {
    let row = tx
        .exec_first::<Row, _, _>(
            &format!(
                "SELECT {RUNTIME_RECORD_COLUMNS} FROM flowra_runtime_records \
                 WHERE scope = ? AND `key` = ?"
            ),
            pos!(scope, key),
        )
        .await
        .map_err(db_error)?
        .ok_or_else(|| StoreError::Database("written runtime record not found".to_string()))?;
    runtime_record_from_row(&row)
}

fn runtime_record_from_row(row: &Row) -> Result<Record, StoreError> {
    let scope = text_col(row, 0, "scope")?;
    let key = text_col(row, 1, "key")?;
    let revision_raw = i64_col(row, 2, "revision")?;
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
    let sort_key = i64_col(row, 3, "sort_key")?;
    let value = json_col(row, 4, "value")?;
    Ok(Record {
        scope,
        key,
        revision,
        sort_key,
        value,
    })
}

fn validate_mysql_config(config: &MySqlConfig) -> Result<(), StoreError> {
    if config.host.is_empty()
        || config.host.len() > 255
        || config
            .host
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(StoreError::Config(
            "MySQL host must be a non-empty printable value".to_string(),
        ));
    }
    if config.port == 0 {
        return Err(StoreError::Config(
            "MySQL port must be non-zero".to_string(),
        ));
    }
    if config.ssl_mode == MySqlSslMode::Disable {
        let loopback = config.host.eq_ignore_ascii_case("localhost")
            || config
                .host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if !loopback {
            return Err(StoreError::Config(
                "MySQL TLS Disable is limited to loopback test fixtures".into(),
            ));
        }
    }
    if config.root_ca.is_some() != config.server_name.is_some() {
        return Err(StoreError::Config(
            "MySQL custom TLS requires both root_ca and server_name".into(),
        ));
    }
    if let Some(server_name) = &config.server_name
        && (server_name.is_empty()
            || server_name.len() > 253
            || !server_name.is_ascii()
            || server_name.bytes().any(|b| b.is_ascii_whitespace()))
    {
        return Err(StoreError::Config(
            "MySQL TLS server_name is invalid".into(),
        ));
    }
    for (label, value) in [
        ("user", &config.user),
        ("password", &config.password),
        ("database", &config.database),
    ] {
        if value.is_empty() || value.len() > 256 {
            return Err(StoreError::Config(format!(
                "MySQL {label} must be 1..=256 bytes"
            )));
        }
    }
    if config.database.bytes().any(|byte| byte.is_ascii_control())
        || config.user.bytes().any(|byte| byte.is_ascii_control())
        || config.password.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(StoreError::Config(
            "MySQL identity fields contain control characters".to_string(),
        ));
    }
    if !(100..=600_000).contains(&config.connect_timeout_ms) {
        return Err(StoreError::Config(
            "MySQL connect_timeout_ms must be between 100 and 600000".to_string(),
        ));
    }
    Ok(())
}

fn connect_error(error: mysql_async::Error) -> StoreError {
    StoreError::Unavailable(format!(
        "cannot connect to MySQL: {}",
        describe_mysql_error(&error)
    ))
}

fn describe_mysql_error(error: &mysql_async::Error) -> String {
    match error {
        mysql_async::Error::Server(server) => {
            format!("MySQL error {}: {}", server.code, server.message)
        }
        mysql_async::Error::Io(_) => "MySQL I/O error".to_string(),
        _ => "MySQL client error".to_string(),
    }
}

fn db_error(error: mysql_async::Error) -> StoreError {
    match &error {
        mysql_async::Error::Server(server) => match server.code {
            1062 => StoreError::Conflict(format!("duplicate key: {}", server.message)),
            1452 => StoreError::Conflict(format!("foreign key: {}", server.message)),
            3819 | 4025 => {
                StoreError::InvalidInput(format!("check constraint: {}", server.message))
            }
            1048 | 1264 | 1265 | 1292 | 1366 | 1406 => {
                StoreError::InvalidInput(format!("invalid value: {}", server.message))
            }
            1205 | 1213 => StoreError::Unavailable(format!("MySQL contention: {}", server.message)),
            _ => StoreError::Database(format!("MySQL error {}: {}", server.code, server.message)),
        },
        mysql_async::Error::Io(_) => StoreError::Unavailable("MySQL connection error".to_string()),
        _ => StoreError::Database("MySQL client error".to_string()),
    }
}

fn is_duplicate(error: &mysql_async::Error) -> bool {
    matches!(error, mysql_async::Error::Server(server) if server.code == 1062)
}

fn json_param(value: &Value) -> MyValue {
    MyValue::Bytes(serde_json::to_vec(value).unwrap_or_else(|_| b"null".to_vec()))
}

fn plan_id_param(value: &str) -> &str {
    value
}

async fn affected_rows(
    result: mysql_async::QueryResult<'_, '_, mysql_async::BinaryProtocol>,
) -> Result<u64, StoreError> {
    let affected = result.affected_rows();
    result.drop_result().await.map_err(db_error)?;
    Ok(affected)
}

fn text_col(row: &Row, index: usize, field: &str) -> Result<String, StoreError> {
    row.get_opt::<String, _>(index)
        .transpose()
        .map_err(|_| StoreError::Corrupt(format!("malformed MySQL column {field}")))?
        .ok_or_else(|| StoreError::Database(format!("missing or malformed MySQL column {field}")))
}

fn opt_text_col(row: &Row, index: usize, field: &str) -> Result<Option<String>, StoreError> {
    match row
        .get_opt::<Option<String>, _>(index)
        .transpose()
        .map_err(|_| StoreError::Corrupt(format!("malformed MySQL column {field}")))?
    {
        Some(value) => Ok(value),
        None => Err(StoreError::Database(format!(
            "missing or malformed nullable MySQL column {field}"
        ))),
    }
}

fn json_col(row: &Row, index: usize, field: &str) -> Result<Value, StoreError> {
    let raw = text_col(row, index, field)?;
    serde_json::from_str(&raw)
        .map_err(|_| StoreError::Corrupt(format!("MySQL column {field} is not valid JSON")))
}

fn i64_col(row: &Row, index: usize, field: &str) -> Result<i64, StoreError> {
    row.get_opt::<i64, _>(index)
        .transpose()
        .map_err(|_| StoreError::Corrupt(format!("malformed MySQL column {field}")))?
        .ok_or_else(|| StoreError::Database(format!("missing or malformed MySQL column {field}")))
}

fn plan_from_row(row: &Row) -> Result<PlanRecord, StoreError> {
    Ok(PlanRecord {
        plan_id: text_col(row, 0, "plan_id")?,
        task_id: text_col(row, 1, "task_id")?,
        version: i64_col(row, 2, "version")?,
        digest: text_col(row, 3, "digest")?,
        document: json_col(row, 4, "document")?,
        created_at: text_col(row, 5, "created_at")?,
    })
}

fn job_from_row(row: &Row) -> Result<JobRecord, StoreError> {
    Ok(JobRecord {
        job_id: text_col(row, 0, "job_id")?,
        task_id: text_col(row, 1, "task_id")?,
        plan_id: text_col(row, 2, "plan_id")?,
        plan_version: i64_col(row, 3, "plan_version")?,
        generation: i64_col(row, 4, "generation")?,
        state: text_col(row, 5, "state")?,
        plugin_digest: opt_text_col(row, 6, "plugin_digest")?,
        payload: json_col(row, 7, "payload")?,
        created_at: text_col(row, 8, "created_at")?,
        updated_at: text_col(row, 9, "updated_at")?,
    })
}

fn sync_from_row(row: &Row) -> Result<SyncTaskRecord, StoreError> {
    Ok(SyncTaskRecord {
        sync_id: text_col(row, 0, "sync_id")?,
        revision: i64_col(row, 1, "revision")?,
        state: text_col(row, 2, "state")?,
        payload: json_col(row, 3, "payload")?,
        created_at: text_col(row, 4, "created_at")?,
        updated_at: text_col(row, 5, "updated_at")?,
    })
}

fn decision_from_row(row: &Row) -> Result<CommitDecisionRecord, StoreError> {
    let run_id = text_col(row, 0, "run_id")?;
    let checkpoint_id = text_col(row, 1, "checkpoint_id")?;
    let fencing_epoch = i64_col(row, 2, "fencing_epoch")?;
    let decision_raw = text_col(row, 3, "decision")?;
    let decision = match decision_raw.as_str() {
        "commit" => CommitDecisionKind::Commit,
        "abort" => CommitDecisionKind::Abort,
        other => {
            return Err(StoreError::Corrupt(format!(
                "commit decision for {run_id}/{checkpoint_id} has unknown value {other:?}"
            )));
        }
    };
    let manifest = json_col(row, 4, "manifest")?;
    let manifest_digest = text_col(row, 5, "manifest_digest")?;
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
        decided_at: text_col(row, 6, "decided_at")?,
    })
}

fn audit_from_row(row: &Row) -> Result<AuditRecord, StoreError> {
    Ok(AuditRecord {
        seq: i64_col(row, 0, "seq")?,
        actor: text_col(row, 1, "actor")?,
        action: text_col(row, 2, "action")?,
        resource: text_col(row, 3, "resource")?,
        outcome: text_col(row, 4, "outcome")?,
        correlation_id: opt_text_col(row, 5, "correlation_id")?,
        details: json_col(row, 6, "details")?,
        occurred_at: text_col(row, 7, "occurred_at")?,
    })
}

fn object_ref_from_row(row: &Row) -> Result<ObjectRefRecord, StoreError> {
    let object_kind_raw = text_col(row, 2, "object_kind")?;
    let object_kind = ObjectKind::parse(&object_kind_raw).ok_or_else(|| {
        StoreError::Corrupt(format!(
            "unknown object kind {object_kind_raw:?} in reference"
        ))
    })?;
    Ok(ObjectRefRecord {
        owner_kind: text_col(row, 0, "owner_kind")?,
        owner_id: text_col(row, 1, "owner_id")?,
        object_kind,
        digest: text_col(row, 3, "digest")?,
        size_bytes: i64_col(row, 4, "size_bytes")?,
        created_at: text_col(row, 5, "created_at")?,
    })
}

async fn insert_audit(
    tx: &mut mysql_async::Transaction<'_>,
    event: &AuditEvent,
) -> Result<i64, StoreError> {
    validate_audit(event)?;
    // Serialize allocation through commit. AUTO_INCREMENT alone orders
    // reservations, not visibility to after_seq readers.
    tx.query_first::<i64, _>("SELECT schema_version FROM flowra_store_meta WHERE id=1 FOR UPDATE")
        .await
        .map_err(db_error)?
        .ok_or_else(|| StoreError::Corrupt("missing store metadata".into()))?;
    tx.exec_drop(
        "INSERT INTO flowra_audit (actor, action, resource, outcome, correlation_id, details) \
         VALUES (?, ?, ?, ?, ?, ?)",
        pos!(
            event.actor.as_str(),
            event.action.as_str(),
            event.resource.as_str(),
            event.outcome.as_str(),
            event.correlation_id.as_deref(),
            json_param(&event.details)
        ),
    )
    .await
    .map_err(db_error)?;
    let seq: u64 = tx
        .exec_first("SELECT LAST_INSERT_ID()", ())
        .await
        .map_err(db_error)?
        .ok_or_else(|| StoreError::Database("LAST_INSERT_ID returned no row".to_string()))?;
    Ok(seq as i64)
}

async fn table_exists(conn: &mut Conn, name: &str) -> Result<bool, StoreError> {
    let count: i64 = conn
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_schema = DATABASE() AND table_name = ?",
            pos!(name),
        )
        .await
        .map_err(db_error)?
        .unwrap_or(0);
    Ok(count > 0)
}

async fn read_state(conn: &mut Conn) -> Result<(bool, i64), StoreError> {
    let has_meta = table_exists(conn, "flowra_store_meta").await?;
    let has_migrations = table_exists(conn, "flowra_schema_migrations").await?;
    if !has_meta {
        if has_migrations {
            return Err(StoreError::Database(
                "metadata bootstrap is partial: migrations table exists without store metadata"
                    .to_string(),
            ));
        }
        return empty_bootstrap(conn).await;
    }
    if !has_migrations {
        return empty_bootstrap(conn).await;
    }
    let meta = conn
        .exec_first::<Row, _, _>(
            "SELECT format_version, schema_version FROM flowra_store_meta WHERE id = 1",
            (),
        )
        .await
        .map_err(db_error)?;
    let Some(meta) = meta else {
        return empty_bootstrap(conn).await;
    };
    let format_version = meta
        .get_opt::<i32, _>(0)
        .transpose()
        .map_err(|_| StoreError::Corrupt("invalid format_version".into()))?
        .ok_or_else(|| StoreError::Corrupt("missing format_version".into()))?;
    let schema_version = i64_col(&meta, 1, "schema_version")?;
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
    let rows = conn
        .exec::<Row, _, _>(
            "SELECT version, name, checksum FROM flowra_schema_migrations ORDER BY version",
            (),
        )
        .await
        .map_err(db_error)?;
    let mut max_version = 0i64;
    for row in rows {
        let version = i64_col(&row, 0, "version")?;
        if version != max_version + 1 {
            return Err(StoreError::UnsupportedVersion(
                "non-contiguous MySQL migration history".into(),
            ));
        }
        let name: String = text_col(&row, 1, "name")?;
        let checksum: String = text_col(&row, 2, "checksum")?;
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
    Ok((true, schema_version))
}

// An interrupted bootstrap is resumable only if no application data or
// migration history exists. Never initialize over a damaged live store.
async fn empty_bootstrap(conn: &mut Conn) -> Result<(bool, i64), StoreError> {
    let tables:i64=conn.query_first("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND LEFT(table_name,7)='flowra_' AND table_name NOT IN ('flowra_store_meta','flowra_schema_migrations')").await.map_err(db_error)?.unwrap_or(0);
    if tables != 0 {
        return Err(StoreError::Corrupt(
            "incomplete metadata bootstrap with existing tables".into(),
        ));
    }
    for table in ["flowra_store_meta", "flowra_schema_migrations"] {
        if table_exists(conn, table).await?
            && conn
                .query_first::<i64, _>(format!("SELECT 1 FROM {table} LIMIT 1"))
                .await
                .map_err(db_error)?
                .is_some()
        {
            return Err(StoreError::Corrupt(
                "incomplete bootstrap with existing records".into(),
            ));
        }
    }
    Ok((false, 0))
}

async fn migrate_locked(conn: &mut Conn, target: i64) -> Result<i64, StoreError> {
    let (initialized, mut current) = read_state(conn).await?;
    if target == 0 {
        // One atomic InnoDB DDL statement. Preserve the published v1/v2
        // checksums, including their original ordered down statements.
        let names = MIGRATIONS
            .iter()
            .rev()
            .flat_map(|m| m.down)
            .map(|sql| {
                sql.strip_prefix("DROP TABLE IF EXISTS ")
                    .expect("drop migration")
            })
            .collect::<Vec<_>>();
        conn.query_drop(format!("DROP TABLE IF EXISTS {}", names.join(", ")))
            .await
            .map_err(db_error)?;
        return Ok(0);
    }
    if !initialized {
        for statement in BOOTSTRAP {
            conn.query_drop(*statement).await.map_err(db_error)?;
        }
        conn.exec_drop(
            "INSERT INTO flowra_store_meta (id, format_version, schema_version) VALUES (1, ?, 0)",
            pos!(METADATA_FORMAT_VERSION),
        )
        .await
        .map_err(db_error)?;
    }
    while current != target {
        let next = current + (target - current).signum();
        let migration = &MIGRATIONS[(current.max(next) - 1) as usize];
        let up = next > current;
        if up {
            for statement in migration.up {
                conn.query_drop(*statement).await.map_err(db_error)?;
            }
        } else if migration.version > 2 {
            // v3 -> v2 drops only the runtime-record table. MySQL DDL commits
            // implicitly, so run it before the metadata transaction; the DROP
            // is idempotent and a retry after an interruption completes the
            // remaining metadata step.
            for statement in migration.down {
                conn.query_drop(*statement).await.map_err(db_error)?;
            }
        }
        // DDL commits implicitly. The history and the singleton must always
        // move together, including on 0 -> 2 interrupted between steps.
        let mut tx = conn
            .start_transaction(TxOpts::default())
            .await
            .map_err(db_error)?;
        if up {
            tx.exec_drop(
                "INSERT INTO flowra_schema_migrations (version, name, checksum) VALUES (?, ?, ?)",
                pos!(migration.version, migration.name, migration.checksum()),
            )
            .await
            .map_err(db_error)?;
        } else {
            if migration.version == 2 {
                // v2 -> v1. Clear references in the same transaction, so a
                // crash before DROP cannot resurrect them during re-upgrade.
                tx.query_drop("DELETE FROM flowra_object_refs")
                    .await
                    .map_err(db_error)?;
            }
            tx.exec_drop(
                "DELETE FROM flowra_schema_migrations WHERE version = ?",
                pos!(migration.version),
            )
            .await
            .map_err(db_error)?;
        }
        tx.exec_drop("UPDATE flowra_store_meta SET schema_version = ?, updated_at = CURRENT_TIMESTAMP(3) WHERE id = 1",pos!(next)).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        current = next;
    }
    if current == 1 && table_exists(conn, "flowra_object_refs").await? {
        if conn
            .query_first::<i64, _>("SELECT 1 FROM flowra_object_refs LIMIT 1")
            .await
            .map_err(db_error)?
            .is_some()
        {
            return Err(StoreError::Corrupt(
                "unexpected references in schema v1".into(),
            ));
        }
        conn.query_drop(V2_DOWN[0]).await.map_err(db_error)?;
    }
    Ok(current)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_config_debug_redacts_password() {
        let config = MySqlConfig::new("mysql.internal", 3306, "flowra", "super-secret", "flowra");
        let text = format!("{config:?}");
        assert!(!text.contains("super-secret"));
        assert!(text.contains("<redacted>"));
        assert_eq!(config.ssl_mode, MySqlSslMode::VerifyFull);
    }

    #[test]
    fn mysql_migration_checksums_are_stable_and_change_with_sql() {
        let first = MIGRATIONS[0].checksum();
        assert_eq!(first.len(), 64);
        assert_eq!(first, MIGRATIONS[0].checksum());
        assert_ne!(first, MIGRATIONS[1].checksum());
        assert_ne!(first, MIGRATIONS[2].checksum());
        assert_ne!(MIGRATIONS[1].checksum(), MIGRATIONS[2].checksum());
        assert!(
            MIGRATIONS[0]
                .up
                .iter()
                .any(|sql| sql.contains("flowra_run_fences"))
        );
        assert!(
            MIGRATIONS[2]
                .up
                .iter()
                .any(|sql| sql.contains("flowra_runtime_records"))
        );
    }

    #[test]
    fn mysql_config_rejects_bad_values() {
        let mut config = MySqlConfig::new("mysql.internal", 3306, "flowra", "pw", "flowra");
        assert!(validate_mysql_config(&config).is_ok());
        config.port = 0;
        assert!(matches!(
            validate_mysql_config(&config),
            Err(StoreError::Config(_))
        ));
        let config = MySqlConfig::new("", 3306, "flowra", "pw", "flowra");
        assert!(matches!(
            validate_mysql_config(&config),
            Err(StoreError::Config(_))
        ));
        let config = MySqlConfig::new("mysql.internal", 3306, "flowra", "", "flowra");
        assert!(matches!(
            validate_mysql_config(&config),
            Err(StoreError::Config(_))
        ));
    }

    #[test]
    fn mysql_tls_config_enforces_custom_ca_server_name_and_remote_tls() {
        let config = MySqlConfig::new("mysql.internal", 3306, "flowra", "pw", "flowra")
            .with_tls_ca("/etc/ssl/mysql-ca.pem", "mysql.internal");
        assert!(validate_mysql_config(&config).is_ok());
        let text = format!("{config:?}");
        assert!(!text.contains("pw"));
        assert!(text.contains("mysql.internal"));

        let mut missing_name = config.clone();
        missing_name.server_name = None;
        assert!(matches!(
            validate_mysql_config(&missing_name),
            Err(StoreError::Config(_))
        ));

        let mut bad_name = config.clone();
        bad_name.server_name = Some("bad name".into());
        assert!(matches!(
            validate_mysql_config(&bad_name),
            Err(StoreError::Config(_))
        ));

        let mut remote_plaintext =
            MySqlConfig::new("mysql.internal", 3306, "flowra", "pw", "flowra");
        remote_plaintext.ssl_mode = MySqlSslMode::Disable;
        assert!(matches!(
            validate_mysql_config(&remote_plaintext),
            Err(StoreError::Config(_))
        ));

        let mut local_fixture = MySqlConfig::new("127.0.0.1", 3306, "flowra", "pw", "flowra");
        local_fixture.ssl_mode = MySqlSslMode::Disable;
        assert!(validate_mysql_config(&local_fixture).is_ok());
    }
}
