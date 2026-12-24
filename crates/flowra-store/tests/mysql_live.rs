//! Live verification for the MySQL 8 metadata adapter.
//!
//! Requires a MySQL 8 server at FLOWRA_P02A_MYSQL_HOST/PORT with a user
//! allowed to create/drop disposable databases. Run explicitly:
//! `cargo test -p flowra-store --test mysql_live -- --ignored --test-threads=1`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flowra_security::vault::{SecretVault, load_key_file};
use flowra_store::{
    AuditEvent, CommitDecisionInput, CommitDecisionKind, IdempotencyBegin, METADATA_LATEST_SCHEMA,
    MetadataStore, MySqlConfig, MySqlMetadataStore, NewJob, NewPlan, NewSyncTask, ObjectKind,
    ObjectRefInput, StoreError, canonical_json_sha256_hex, sha256_hex,
};
use mysql_async::prelude::*;
use mysql_async::{OptsBuilder, Pool};
use serde_json::json;

static COUNTER: AtomicU64 = AtomicU64::new(1);

fn require_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required for MySQL live tests"))
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{nanos:x}{:x}", COUNTER.fetch_add(1, Ordering::Relaxed))
}

fn base_configs() -> (MySqlConfig, MySqlConfig) {
    let host = require_env("FLOWRA_P02A_MYSQL_HOST");
    let port: u16 = require_env("FLOWRA_P02A_MYSQL_PORT")
        .parse()
        .expect("FLOWRA_P02A_MYSQL_PORT must be a port");
    let user = require_env("FLOWRA_P02A_MYSQL_USER");
    let password = require_env("FLOWRA_P02A_MYSQL_PASSWORD");
    let admin = MySqlConfig::new(host.clone(), port, user.clone(), password.clone(), "mysql");
    let mut template = admin.clone();
    template.ssl_mode = flowra_store::MySqlSslMode::Disable;
    (admin, template)
}

fn admin_pool(admin: &MySqlConfig) -> Pool {
    let opts = OptsBuilder::default()
        .ip_or_hostname(admin.host.as_str())
        .tcp_port(admin.port)
        .user(Some(admin.user.as_str()))
        .pass(Some(admin.password.as_str()))
        .prefer_socket(false)
        .ssl_opts(None);
    Pool::new(opts)
}

struct TestDatabase {
    admin: Pool,
    config: MySqlConfig,
    name: String,
}

impl TestDatabase {
    async fn create(label: &str) -> Self {
        let (admin_cfg, mut template) = base_configs();
        template.ssl_mode = flowra_store::MySqlSslMode::Disable;
        let admin = admin_pool(&admin_cfg);
        let mut name = format!("flowra_p02a_{label}_{}", unique_suffix());
        name.truncate(60);
        let mut conn = admin.get_conn().await.expect("connect admin MySQL");
        conn.query_drop(format!("CREATE DATABASE `{name}`"))
            .await
            .expect("create disposable MySQL database");
        drop(conn);
        template.database = name.clone();
        Self {
            admin,
            config: template,
            name,
        }
    }

    async fn raw(&self) -> mysql_async::Conn {
        let opts = OptsBuilder::default()
            .ip_or_hostname(self.config.host.as_str())
            .tcp_port(self.config.port)
            .user(Some(self.config.user.as_str()))
            .pass(Some(self.config.password.as_str()))
            .db_name(Some(self.name.as_str()))
            .prefer_socket(false)
            .ssl_opts(None);
        Pool::new(opts)
            .get_conn()
            .await
            .expect("connect raw MySQL test database")
    }

    async fn drop_database(self) {
        let mut conn = self.admin.get_conn().await.expect("connect admin MySQL");
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{}`", self.name))
            .await;
    }
}

async fn open_migrated(config: &MySqlConfig) -> MySqlMetadataStore {
    let mut store = MySqlMetadataStore::connect(config)
        .await
        .expect("connect MySQL metadata store");
    assert_eq!(
        store
            .migrate_to(METADATA_LATEST_SCHEMA)
            .await
            .expect("migrate MySQL metadata"),
        METADATA_LATEST_SCHEMA
    );
    store
}

#[tokio::test]
#[ignore = "requires real MySQL 8 TLS plus FLOWRA_P03_MYSQL_*"]
async fn mysql_tls_custom_ca_and_credential_rotation_rebuild_pool() {
    let port: u16 = require_env("FLOWRA_P03_MYSQL_PORT")
        .parse()
        .expect("FLOWRA_P03_MYSQL_PORT");
    let ca = require_env("FLOWRA_P03_MYSQL_CA");
    let wrong_ca = require_env("FLOWRA_P03_MYSQL_WRONG_CA");
    let server_name = require_env("FLOWRA_P03_MYSQL_SERVER_NAME");
    let new_password = require_env("FLOWRA_P03_MYSQL_NEW_PASSWORD");
    let root_password = require_env("FLOWRA_P03_MYSQL_ROOT_PASSWORD");
    let vault_path = require_env("FLOWRA_P03_MYSQL_VAULT");
    let vault_key_path = require_env("FLOWRA_P03_MYSQL_VAULT_KEY");
    let vault_key = load_key_file(std::path::Path::new(&vault_key_path)).unwrap();
    let mut vault = SecretVault::open(std::path::Path::new(&vault_path), &vault_key).unwrap();
    let user = vault
        .get("mysql-user")
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned();
    let password = vault
        .get("mysql-password")
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned();

    // Custom CA + explicit server name succeeds; the wrong CA/server name
    // fail closed before any schema operation.
    let base = MySqlConfig::new(
        "127.0.0.1",
        port,
        user.clone(),
        password.clone(),
        "flowra_p03",
    )
    .with_tls_ca(&ca, &server_name);
    let wrong_ca_config = MySqlConfig::new(
        "127.0.0.1",
        port,
        user.clone(),
        password.clone(),
        "flowra_p03",
    )
    .with_tls_ca(&wrong_ca, &server_name);
    assert!(MySqlMetadataStore::connect(&wrong_ca_config).await.is_err());
    let mut wrong_name = base.clone();
    wrong_name.server_name = Some("wrong-mysql.internal".into());
    assert!(MySqlMetadataStore::connect(&wrong_name).await.is_err());

    let mut store = open_migrated(&base).await;
    let plan = NewPlan {
        plan_id: "p03-rotation-plan".into(),
        task_id: "p03-rotation-task".into(),
        version: 1,
        digest: sha256_hex(b"p03-rotation-plan"),
        document: json!({"nodes": [], "edges": []}),
    };
    store.put_plan(plan.clone(), None).await.unwrap();

    // Rotate the MySQL credential out of band (disposable container).
    let ssl = mysql_async::SslOpts::default()
        .with_root_certs(vec![std::path::PathBuf::from(&ca).into()])
        .with_disable_built_in_roots(true)
        .with_danger_tls_hostname_override(Some(server_name.clone()));
    let admin_pool = Pool::new(
        OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(root_password))
            .prefer_socket(false)
            .ssl_opts(Some(ssl)),
    );
    let mut admin = admin_pool.get_conn().await.unwrap();
    admin
        .query_drop(format!(
            "ALTER USER '{}'@'%' IDENTIFIED BY '{}'",
            user.replace('\'', "''"),
            new_password.replace('\'', "''")
        ))
        .await
        .unwrap();
    drop(admin);

    // Store the new credential in the encrypted vault and close the overlap.
    vault
        .rotate("mysql-password", new_password.as_bytes())
        .unwrap();
    let (current, previous) = vault.current_and_previous("mysql-password").unwrap();
    assert_eq!(current.as_str().unwrap(), new_password);
    assert_eq!(previous.unwrap().as_str().unwrap(), password);
    vault.finalize("mysql-password").unwrap();

    let rotated = MySqlConfig::new(
        "127.0.0.1",
        port,
        user.clone(),
        new_password.clone(),
        "flowra_p03",
    )
    .with_tls_ca(&ca, &server_name);
    // A failed rebuild leaves the existing store usable.
    assert!(store.reconnect(&wrong_name).await.is_err());
    assert_eq!(
        store
            .get_plan("p03-rotation-plan", 1)
            .await
            .unwrap()
            .unwrap()
            .digest,
        plan.digest
    );
    // Successful rebuild replaces the pool and preserves stored metadata.
    store.reconnect(&rotated).await.unwrap();
    assert_eq!(
        store
            .get_plan("p03-rotation-plan", 1)
            .await
            .unwrap()
            .unwrap()
            .digest,
        plan.digest
    );
    // Old credentials no longer establish a new connection.
    assert!(MySqlMetadataStore::connect(&base).await.is_err());
    drop(admin_pool);
}

fn sample_audit(action: &str) -> AuditEvent {
    AuditEvent {
        actor: "user:test-operator".to_string(),
        action: action.to_string(),
        resource: "flowra-store:mysql".to_string(),
        outcome: "success".to_string(),
        correlation_id: Some("mysql-correlation".to_string()),
        details: json!({"test": action}),
    }
}

#[tokio::test]
#[ignore = "requires real MySQL 8 via FLOWRA_P02A_MYSQL_*"]
async fn mysql_plans_jobs_sync_and_audit_are_durable_and_idempotent() {
    let db = TestDatabase::create("core").await;
    let mut store = open_migrated(&db.config).await;
    assert_eq!(
        store.schema_version().await.unwrap(),
        METADATA_LATEST_SCHEMA
    );

    let plan_v1 = NewPlan {
        plan_id: "plan-orders".to_string(),
        task_id: "task-orders".to_string(),
        version: 1,
        digest: sha256_hex(b"mysql-plan-v1"),
        document: json!({"nodes": [{"id": "source", "plugin": "org.flowra.mysql.source@0.3.0"}], "edges": []}),
    };
    let (stored_plan, created) = store
        .put_plan(plan_v1.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(stored_plan.document, plan_v1.document);
    let (duplicate, created) = store
        .put_plan(plan_v1.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate, stored_plan);
    let mut changed = plan_v1.clone();
    changed.document = json!({"nodes": []});
    assert!(matches!(
        store.put_plan(changed, None).await,
        Err(StoreError::Conflict(_))
    ));
    let other_plan = NewPlan {
        plan_id: "plan-other".to_string(),
        task_id: "task-orders".to_string(),
        version: 1,
        digest: sha256_hex(b"other-plan"),
        document: json!({"nodes": []}),
    };
    assert!(matches!(
        store.put_plan(other_plan, None).await,
        Err(StoreError::Conflict(_))
    ));
    let plan_v2 = NewPlan {
        plan_id: "plan-orders".to_string(),
        task_id: "task-orders".to_string(),
        version: 2,
        digest: sha256_hex(b"mysql-plan-v2"),
        document: json!({"nodes": [{"id": "source"}], "edges": [{"from": "source"}]}),
    };
    let (_, created) = store
        .put_plan(plan_v2.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(
        store
            .latest_plan("task-orders")
            .await
            .unwrap()
            .unwrap()
            .document,
        plan_v2.document
    );
    let audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(
        audit.len(),
        2,
        "idempotent/conflicting plan writes must not audit"
    );
    assert_eq!(audit[0].action, "plan.publish");
    assert_eq!(audit[0].details, json!({"test": "plan.publish"}));
    assert!(audit[1].seq > audit[0].seq);

    let job = NewJob {
        job_id: "job-orders-1".to_string(),
        task_id: "task-orders".to_string(),
        plan_id: "plan-orders".to_string(),
        plan_version: 2,
        plugin_digest: Some(sha256_hex(b"plugin-binary")),
        state: "pending".to_string(),
        payload: json!({"parallelism": 2, "algorithm": "least-loaded"}),
    };
    let (created_job, created) = store
        .create_job(job.clone(), Some(&sample_audit("job.create")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(created_job.generation, 1);
    let (duplicate_job, created) = store
        .create_job(job.clone(), Some(&sample_audit("job.create")))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_job, created_job);
    let mut conflicting_job = job.clone();
    conflicting_job.state = "running".to_string();
    assert!(matches!(
        store.create_job(conflicting_job, None).await,
        Err(StoreError::Conflict(_))
    ));
    let running = store
        .transition_job(
            "job-orders-1",
            1,
            "running",
            json!({"parallelism": 2, "algorithm": "least-loaded", "worker": "worker-a"}),
            Some(&sample_audit("job.start")),
        )
        .await
        .unwrap();
    assert_eq!(running.generation, 2);
    assert_eq!(running.state, "running");
    assert!(matches!(
        store
            .transition_job("job-orders-1", 1, "finished", json!({}), None)
            .await,
        Err(StoreError::Fenced(_))
    ));
    assert!(matches!(
        store
            .transition_job("job-missing", 1, "running", json!({}), None)
            .await,
        Err(StoreError::NotFound(_))
    ));
    let unchanged = store.get_job("job-orders-1").await.unwrap().unwrap();
    assert_eq!(unchanged.generation, 2);
    assert_eq!(unchanged.state, "running");

    let sync = NewSyncTask {
        sync_id: "sync-orders".to_string(),
        state: "paused".to_string(),
        payload: json!({"source": "mysql-a", "position": 42, "mode": "snapshot+cdc"}),
    };
    let (created_sync, created) = store
        .create_sync_task(sync.clone(), Some(&sample_audit("sync.create")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(created_sync.revision, 1);
    let (duplicate_sync, created) = store
        .create_sync_task(sync.clone(), Some(&sample_audit("sync.create")))
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_sync, created_sync);
    let saved = store
        .save_sync_task(
            "sync-orders",
            1,
            "running",
            json!({"source": "mysql-a", "position": 77, "mode": "snapshot+cdc", "gw": 3}),
            Some(&sample_audit("sync.resume")),
        )
        .await
        .unwrap();
    assert_eq!(saved.revision, 2);
    assert_eq!(saved.state, "running");
    assert!(matches!(
        store
            .save_sync_task("sync-orders", 1, "paused", json!({}), None)
            .await,
        Err(StoreError::Fenced(_))
    ));
    assert!(matches!(
        store
            .save_sync_task("sync-missing", 1, "paused", json!({}), None)
            .await,
        Err(StoreError::NotFound(_))
    ));
    let before_reopen = store.list_audit(0, 100).await.unwrap();
    assert_eq!(before_reopen.len(), 6);
    let actions: Vec<&str> = before_reopen
        .iter()
        .map(|entry| entry.action.as_str())
        .collect();
    assert_eq!(
        actions,
        [
            "plan.publish",
            "plan.publish",
            "job.create",
            "job.start",
            "sync.create",
            "sync.resume"
        ]
    );
    drop(store);
    let fresh = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        fresh.schema_version().await.unwrap(),
        METADATA_LATEST_SCHEMA
    );
    assert_eq!(
        fresh
            .get_plan("plan-orders", 2)
            .await
            .unwrap()
            .unwrap()
            .document,
        plan_v2.document
    );
    let persisted_job = fresh.get_job("job-orders-1").await.unwrap().unwrap();
    assert_eq!(persisted_job.generation, 2);
    assert_eq!(persisted_job.state, "running");
    assert_eq!(persisted_job.payload, running.payload);
    let persisted_sync = fresh.get_sync_task("sync-orders").await.unwrap().unwrap();
    assert_eq!(persisted_sync.revision, 2);
    assert_eq!(persisted_sync.payload, saved.payload);
    assert_eq!(fresh.list_audit(0, 100).await.unwrap(), before_reopen);
    assert!(matches!(
        fresh.list_audit(0, 1001).await,
        Err(StoreError::InvalidInput(_))
    ));
    drop(fresh);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real MySQL 8 via FLOWRA_P02A_MYSQL_*"]
async fn mysql_commit_decisions_are_final_idempotent_fenced_and_atomic() {
    let db = TestDatabase::create("commit").await;
    let mut store = open_migrated(&db.config).await;
    let manifest = json!({
        "version": 1,
        "checkpoint": "ckpt-1",
        "outputs": [{"handle": "output-a", "position": 42, "epoch": 1}],
        "stats": {"rows": 1200, "deleted": 3}
    });
    let input = CommitDecisionInput {
        run_id: "run-a".to_string(),
        checkpoint_id: "ckpt-1".to_string(),
        fencing_epoch: 2,
        decision: CommitDecisionKind::Commit,
        manifest: manifest.clone(),
    };
    let (record, created) = store
        .record_commit_decision(input.clone(), Some(&sample_audit("checkpoint.commit")))
        .await
        .unwrap();
    assert!(created);
    assert_eq!(record.decision, CommitDecisionKind::Commit);
    assert_eq!(
        record.manifest_digest,
        canonical_json_sha256_hex(&manifest).unwrap()
    );
    assert_eq!(
        store
            .get_commit_decision("run-a", "ckpt-1")
            .await
            .unwrap()
            .unwrap(),
        record
    );
    let reordered = json!({
        "stats": {"deleted": 3, "rows": 1200},
        "outputs": [{"epoch": 1, "position": 42, "handle": "output-a"}],
        "checkpoint": "ckpt-1",
        "version": 1
    });
    let (replayed, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                manifest: reordered,
                fencing_epoch: 3,
                ..input.clone()
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(replayed, record);
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    fencing_epoch: 1,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Fenced(_))
    ));
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    decision: CommitDecisionKind::Abort,
                    fencing_epoch: 3,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    manifest: json!({"version": 1, "outputs": []}),
                    fencing_epoch: 3,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    checkpoint_id: "ckpt-old".to_string(),
                    fencing_epoch: 1,
                    ..input.clone()
                },
                None
            )
            .await,
        Err(StoreError::Fenced(_))
    ));
    let (second, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-a".to_string(),
                checkpoint_id: "ckpt-2".to_string(),
                fencing_epoch: 2,
                decision: CommitDecisionKind::Abort,
                manifest: json!({"version": 1, "reason": "barrier mismatch"}),
            },
            Some(&sample_audit("checkpoint.abort")),
        )
        .await
        .unwrap();
    assert!(created);
    let (third, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-a".to_string(),
                checkpoint_id: "ckpt-3".to_string(),
                fencing_epoch: 5,
                decision: CommitDecisionKind::Commit,
                manifest: json!({"version": 1, "outputs": []}),
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    assert!(created);
    assert_eq!(third.fencing_epoch, 5);
    let (second_replay, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-a".to_string(),
                checkpoint_id: "ckpt-2".to_string(),
                fencing_epoch: 2,
                decision: CommitDecisionKind::Abort,
                manifest: json!({"version": 1, "reason": "barrier mismatch"}),
            },
            None,
        )
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(second_replay, second);

    let before_atomic = store.list_audit(0, 100).await.unwrap();
    let bad_audit = AuditEvent {
        actor: String::new(),
        ..sample_audit("checkpoint.commit")
    };
    assert!(matches!(
        store
            .record_commit_decision(
                CommitDecisionInput {
                    run_id: "run-atomic".to_string(),
                    checkpoint_id: "ckpt-x".to_string(),
                    fencing_epoch: 1,
                    decision: CommitDecisionKind::Commit,
                    manifest: json!({"version": 1, "outputs": [{"handle": "a"}]})
                },
                Some(&bad_audit)
            )
            .await,
        Err(StoreError::InvalidInput(_))
    ));
    assert!(
        store
            .get_commit_decision("run-atomic", "ckpt-x")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.list_audit(0, 100).await.unwrap(), before_atomic);
    let (atomic_record, created) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-atomic".to_string(),
                checkpoint_id: "ckpt-x".to_string(),
                fencing_epoch: 1,
                decision: CommitDecisionKind::Commit,
                manifest: json!({"version": 1, "outputs": [{"handle": "a"}]}),
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    assert!(created);
    assert_eq!(
        store.list_audit(0, 100).await.unwrap().len(),
        before_atomic.len() + 1
    );
    drop(store);
    let fresh = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        fresh
            .get_commit_decision("run-a", "ckpt-1")
            .await
            .unwrap()
            .unwrap(),
        record
    );
    assert_eq!(
        fresh
            .get_commit_decision("run-atomic", "ckpt-x")
            .await
            .unwrap()
            .unwrap(),
        atomic_record
    );
    drop(fresh);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real MySQL 8 via FLOWRA_P02A_MYSQL_*"]
async fn mysql_idempotency_begin_complete_abandon_and_recovery() {
    let db = TestDatabase::create("idem").await;
    let mut store = open_migrated(&db.config).await;
    let request = sha256_hex(b"create-sync-request");
    let other_request = sha256_hex(b"other-request");
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Pending
    );
    assert!(matches!(
        store
            .begin_idempotency("syncs", "op-1", &other_request)
            .await,
        Err(StoreError::Conflict(_))
    ));
    let bad_audit = AuditEvent {
        actor: String::new(),
        ..sample_audit("idempotency.complete")
    };
    assert!(matches!(
        store
            .complete_idempotency(
                "syncs",
                "op-1",
                &request,
                json!({"ok": true}),
                Some(&bad_audit)
            )
            .await,
        Err(StoreError::InvalidInput(_))
    ));
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Pending
    );
    let response = json!({"ok": true, "rows": 3});
    assert_eq!(
        store
            .complete_idempotency(
                "syncs",
                "op-1",
                &request,
                response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        response
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response.clone())
    );
    assert_eq!(
        store
            .complete_idempotency("syncs", "op-1", &request, response.clone(), None)
            .await
            .unwrap(),
        response
    );
    assert!(matches!(
        store
            .complete_idempotency("syncs", "op-1", &request, json!({"ok": false}), None)
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .complete_idempotency("syncs", "op-1", &other_request, response.clone(), None)
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(
        !store
            .abandon_idempotency("syncs", "op-1", &request)
            .await
            .unwrap()
    );
    assert_eq!(store.list_audit(0, 100).await.unwrap().len(), 1);

    let second_request = sha256_hex(b"second-request");
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert!(
        store
            .abandon_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert!(
        store
            .abandon_idempotency("syncs", "op-2", &second_request)
            .await
            .unwrap()
    );
    assert!(
        !store
            .abandon_idempotency("syncs", "missing", &second_request)
            .await
            .unwrap()
    );
    assert!(matches!(
        store
            .complete_idempotency("syncs", "missing", &second_request, json!({}), None)
            .await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-3", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    drop(store);
    let mut recovered = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        recovered
            .begin_idempotency("syncs", "op-3", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Pending
    );
    let recovered_response = json!({"ok": true, "resumed": true});
    assert_eq!(
        recovered
            .complete_idempotency(
                "syncs",
                "op-3",
                &second_request,
                recovered_response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        recovered_response
    );
    drop(recovered);
    let mut fresh = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(
        fresh
            .begin_idempotency("syncs", "op-1", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response)
    );
    assert_eq!(
        fresh
            .begin_idempotency("syncs", "op-3", &second_request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(recovered_response)
    );
    assert_eq!(fresh.list_audit(0, 100).await.unwrap().len(), 2);
    drop(fresh);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real MySQL 8 via FLOWRA_P02A_MYSQL_*"]
async fn mysql_migrations_rollback_version_checks_and_tamper_rejection() {
    let db = TestDatabase::create("migrate").await;
    let mut store = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(store.schema_version().await.unwrap(), 0);
    assert_eq!(store.migrate_to(1).await.unwrap(), 1);
    assert_eq!(store.schema_version().await.unwrap(), 1);
    assert!(matches!(
        store.migrate_to(99).await,
        Err(StoreError::UnsupportedVersion(_))
    ));

    let plan = NewPlan {
        plan_id: "plan-rollback".to_string(),
        task_id: "task-rollback".to_string(),
        version: 1,
        digest: sha256_hex(b"rollback-plan"),
        document: json!({"nodes": [{"id": "n1"}], "edges": []}),
    };
    let (stored_plan, created) = store
        .put_plan(plan.clone(), Some(&sample_audit("plan.publish")))
        .await
        .unwrap();
    assert!(created);
    let (stored_job, _) = store
        .create_job(
            NewJob {
                job_id: "job-rollback".to_string(),
                task_id: "task-rollback".to_string(),
                plan_id: "plan-rollback".to_string(),
                plan_version: 1,
                plugin_digest: None,
                state: "running".to_string(),
                payload: json!({"parallelism": 1}),
            },
            Some(&sample_audit("job.create")),
        )
        .await
        .unwrap();
    let (stored_sync, _) = store
        .create_sync_task(
            NewSyncTask {
                sync_id: "sync-rollback".to_string(),
                state: "running".to_string(),
                payload: json!({"position": 5}),
            },
            Some(&sample_audit("sync.create")),
        )
        .await
        .unwrap();
    let (stored_decision, _) = store
        .record_commit_decision(
            CommitDecisionInput {
                run_id: "run-rollback".to_string(),
                checkpoint_id: "ckpt-rollback".to_string(),
                fencing_epoch: 4,
                decision: CommitDecisionKind::Commit,
                manifest: json!({"version": 1, "outputs": [{"handle": "out"}]}),
            },
            Some(&sample_audit("checkpoint.commit")),
        )
        .await
        .unwrap();
    let request = sha256_hex(b"rollback-idempotent");
    let response = json!({"ok": true, "value": 7});
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-rollback", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Acquired
    );
    assert_eq!(
        store
            .complete_idempotency(
                "syncs",
                "op-rollback",
                &request,
                response.clone(),
                Some(&sample_audit("idempotency.complete"))
            )
            .await
            .unwrap(),
        response
    );
    let base_audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(base_audit.len(), 5);

    let digest = sha256_hex(b"snapshot-object-bytes");
    let reference = ObjectRefInput {
        owner_kind: "checkpoint".to_string(),
        owner_id: "ckpt-rollback".to_string(),
        object_kind: ObjectKind::Snapshot,
        digest: digest.clone(),
        size_bytes: 2048,
    };
    assert!(matches!(
        store.register_object_ref(reference.clone(), None).await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    let (stored_ref, created) = store
        .register_object_ref(reference.clone(), Some(&sample_audit("object.ref")))
        .await
        .unwrap();
    assert!(created);
    let (duplicate_ref, created) = store
        .register_object_ref(reference.clone(), None)
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(duplicate_ref, stored_ref);
    let mut conflicting = reference.clone();
    conflicting.size_bytes = 4096;
    assert!(matches!(
        store.register_object_ref(conflicting, None).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .list_object_refs("checkpoint", "ckpt-rollback")
            .await
            .unwrap(),
        vec![stored_ref.clone()]
    );
    assert_eq!(
        store.list_object_ref_owners(&digest).await.unwrap(),
        vec![stored_ref.clone()]
    );
    let v2_audit = store.list_audit(0, 100).await.unwrap();
    assert_eq!(v2_audit.len(), 6);

    // Roll back v2: only object references are dropped; base metadata and
    // audit stay intact, and the v2 API refuses use on schema v1.
    assert_eq!(store.migrate_to(1).await.unwrap(), 1);
    assert_eq!(store.schema_version().await.unwrap(), 1);
    assert!(matches!(
        store.list_object_refs("checkpoint", "ckpt-rollback").await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    assert_eq!(
        store.get_plan("plan-rollback", 1).await.unwrap().unwrap(),
        stored_plan
    );
    assert_eq!(
        store.get_job("job-rollback").await.unwrap().unwrap(),
        stored_job
    );
    assert_eq!(
        store.get_sync_task("sync-rollback").await.unwrap().unwrap(),
        stored_sync
    );
    assert_eq!(
        store
            .get_commit_decision("run-rollback", "ckpt-rollback")
            .await
            .unwrap()
            .unwrap(),
        stored_decision
    );
    assert_eq!(
        store
            .begin_idempotency("syncs", "op-rollback", &request)
            .await
            .unwrap(),
        IdempotencyBegin::Completed(response)
    );
    assert_eq!(store.list_audit(0, 100).await.unwrap(), v2_audit);
    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert!(
        store
            .list_object_refs("checkpoint", "ckpt-rollback")
            .await
            .unwrap()
            .is_empty()
    );
    let (_, created) = store
        .register_object_ref(reference.clone(), None)
        .await
        .unwrap();
    assert!(created);

    // Full downgrade drops Flowra tables and allows a fresh migration.
    assert_eq!(store.migrate_to(0).await.unwrap(), 0);
    assert_eq!(store.schema_version().await.unwrap(), 0);
    let mut raw = db.raw().await;
    let remaining: i64 = raw
        .exec_first(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name LIKE 'flowra_%'",
            (db.name.as_str(),),
        )
        .await
        .unwrap()
        .unwrap_or(-1);
    assert_eq!(remaining, 0, "downgrade to v0 must remove Flowra tables");
    assert_eq!(store.migrate_to(2).await.unwrap(), 2);
    assert_eq!(store.get_plan("plan-rollback", 1).await.unwrap(), None);
    let (_, created) = store.put_plan(plan, None).await.unwrap();
    assert!(created);
    let (_, created) = store.register_object_ref(reference, None).await.unwrap();
    assert!(created);

    // Tampered migration checksum and newer format/schema are rejected.
    let original: String = raw
        .exec_first(
            "SELECT checksum FROM flowra_schema_migrations WHERE version = 1",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    let zeroes = "0".repeat(64);
    raw.exec_drop(
        "UPDATE flowra_schema_migrations SET checksum = ? WHERE version = 1",
        (zeroes.as_str(),),
    )
    .await
    .unwrap();
    let error = MySqlMetadataStore::connect(&db.config)
        .await
        .expect_err("tamper must fail");
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    raw.exec_drop(
        "UPDATE flowra_schema_migrations SET checksum = ? WHERE version = 1",
        (original.as_str(),),
    )
    .await
    .unwrap();
    let store = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(store.schema_version().await.unwrap(), 2);
    raw.exec_drop(
        "UPDATE flowra_store_meta SET schema_version = 99 WHERE id = 1",
        (),
    )
    .await
    .unwrap();
    let error = MySqlMetadataStore::connect(&db.config)
        .await
        .expect_err("newer schema must fail");
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    raw.exec_drop(
        "UPDATE flowra_store_meta SET schema_version = 2 WHERE id = 1",
        (),
    )
    .await
    .unwrap();
    raw.exec_drop(
        "UPDATE flowra_store_meta SET format_version = 2 WHERE id = 1",
        (),
    )
    .await
    .unwrap();
    let error = MySqlMetadataStore::connect(&db.config)
        .await
        .expect_err("newer format must fail");
    assert!(
        matches!(error, StoreError::UnsupportedVersion(_)),
        "{error:?}"
    );
    raw.exec_drop(
        "UPDATE flowra_store_meta SET format_version = 1 WHERE id = 1",
        (),
    )
    .await
    .unwrap();
    drop(store);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires real MySQL 8 via FLOWRA_P02A_MYSQL_*"]
async fn mysql_multiple_connections_contend_atomically() {
    let db = TestDatabase::create("contention").await;
    {
        let _ = open_migrated(&db.config).await;
    }
    let config_a = db.config.clone();
    let config_b = db.config.clone();
    let plan_document = json!({"nodes": [{"id": "shared"}], "edges": []});
    let left = async move {
        let mut store = MySqlMetadataStore::connect(&config_a).await.unwrap();
        store
            .put_plan(
                NewPlan {
                    plan_id: "plan-shared".to_string(),
                    task_id: "task-shared".to_string(),
                    version: 1,
                    digest: sha256_hex(b"shared-plan"),
                    document: plan_document,
                },
                Some(&sample_audit("plan.publish")),
            )
            .await
            .unwrap()
    };
    let right = async move {
        let mut store = MySqlMetadataStore::connect(&config_b).await.unwrap();
        store
            .put_plan(
                NewPlan {
                    plan_id: "plan-shared".to_string(),
                    task_id: "task-shared".to_string(),
                    version: 1,
                    digest: sha256_hex(b"shared-plan"),
                    document: json!({"edges": [], "nodes": [{"id": "shared"}]}),
                },
                Some(&sample_audit("plan.publish")),
            )
            .await
            .unwrap()
    };
    let ((first_plan, first_created), (second_plan, second_created)) = tokio::join!(left, right);
    assert_eq!(first_plan, second_plan);
    assert_eq!(
        [first_created, second_created]
            .iter()
            .filter(|created| **created)
            .count(),
        1
    );

    let request = sha256_hex(b"contended-operation");
    let operation = "op-contended";
    let run_operation = |config: MySqlConfig, request: String| async move {
        let mut store = MySqlMetadataStore::connect(&config).await.unwrap();
        match store
            .begin_idempotency("syncs", operation, &request)
            .await
            .unwrap()
        {
            IdempotencyBegin::Acquired => {
                tokio::time::sleep(Duration::from_millis(80)).await;
                store
                    .complete_idempotency(
                        "syncs",
                        operation,
                        &request,
                        json!({"ok": true}),
                        Some(&sample_audit("idempotency.complete")),
                    )
                    .await
                    .unwrap();
                IdempotencyBegin::Acquired
            }
            other => other,
        }
    };
    let left_config = db.config.clone();
    let right_config = db.config.clone();
    let (left_result, right_result) = tokio::join!(
        run_operation(left_config, request.clone()),
        run_operation(right_config, request.clone())
    );
    let acquired = [&left_result, &right_result]
        .iter()
        .filter(|result| matches!(result, IdempotencyBegin::Acquired))
        .count();
    assert_eq!(acquired, 1);
    let loser = if matches!(left_result, IdempotencyBegin::Acquired) {
        right_result
    } else {
        left_result
    };
    assert!(
        matches!(loser, IdempotencyBegin::Pending)
            || matches!(&loser, IdempotencyBegin::Completed(value) if value == &json!({"ok": true})),
        "unexpected loser: {loser:?}"
    );

    let commit_left = db.config.clone();
    let commit_right = db.config.clone();
    let decide = |config: MySqlConfig, decision: CommitDecisionKind| async move {
        let mut store = MySqlMetadataStore::connect(&config).await.unwrap();
        store
            .record_commit_decision(
                CommitDecisionInput {
                    run_id: "run-contended".to_string(),
                    checkpoint_id: "ckpt-1".to_string(),
                    fencing_epoch: 1,
                    decision,
                    manifest: json!({"version": 1, "decision": decision.as_str()}),
                },
                None,
            )
            .await
    };
    let (commit_result, abort_result) = tokio::join!(
        decide(commit_left, CommitDecisionKind::Commit),
        decide(commit_right, CommitDecisionKind::Abort)
    );
    let successes = [&commit_result, &abort_result]
        .iter()
        .filter(|result| result.is_ok())
        .count();
    let conflicts = [&commit_result, &abort_result]
        .iter()
        .filter(|result| matches!(result, Err(StoreError::Conflict(_))))
        .count();
    assert_eq!(
        (successes, conflicts),
        (1, 1),
        "{commit_result:?} / {abort_result:?}"
    );
    let verify = MySqlMetadataStore::connect(&db.config).await.unwrap();
    let decision = verify
        .get_commit_decision("run-contended", "ckpt-1")
        .await
        .unwrap()
        .unwrap();
    let expected_decision = if commit_result.is_ok() {
        CommitDecisionKind::Commit
    } else {
        CommitDecisionKind::Abort
    };
    assert_eq!(decision.decision, expected_decision);
    assert_eq!(
        decision.manifest_digest,
        canonical_json_sha256_hex(&decision.manifest).unwrap()
    );
    let audit_actions: Vec<String> = verify
        .list_audit(0, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.action)
        .collect();
    assert_eq!(
        audit_actions
            .iter()
            .filter(|a| *a == "plan.publish")
            .count(),
        1
    );
    assert_eq!(
        audit_actions
            .iter()
            .filter(|a| *a == "idempotency.complete")
            .count(),
        1
    );
    drop(verify);
    db.drop_database().await;
}

#[tokio::test]
#[ignore = "requires disposable MySQL 8"]
async fn mysql_migration_resumes_and_audit_cursor_waits_for_commit() {
    let db = TestDatabase::create("resume").await;
    let mut raw = db.raw().await;
    let mut store = MySqlMetadataStore::connect(&db.config).await.unwrap();
    store.migrate_to(1).await.unwrap();
    raw.query_drop("CREATE TRIGGER interrupt_upgrade BEFORE UPDATE ON flowra_store_meta FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected interruption'").await.unwrap();
    assert!(store.migrate_to(2).await.is_err());
    raw.query_drop("DROP TRIGGER interrupt_upgrade")
        .await
        .unwrap();
    drop(store);
    let mut store = MySqlMetadataStore::connect(&db.config).await.unwrap();
    assert_eq!(store.schema_version().await.unwrap(), 1);
    store.migrate_to(2).await.unwrap();
    raw.query_drop("START TRANSACTION").await.unwrap();
    raw.query_drop("INSERT INTO flowra_audit (actor,action,resource,outcome,details) VALUES ('a','b','c','d','{}')").await.unwrap();
    let seq = store.append_audit(&sample_audit("second")).await.unwrap();
    let mut page = Box::pin(store.list_audit(0, 10));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut page)
            .await
            .is_err()
    );
    raw.query_drop("COMMIT").await.unwrap();
    let rows = page.await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].seq, seq);
    raw.query_drop("UPDATE flowra_audit SET actor=X'FF' WHERE seq=1")
        .await
        .unwrap();
    assert!(matches!(
        store.list_audit(0, 10).await,
        Err(StoreError::Corrupt(_))
    ));
    raw.query_drop("DELETE FROM flowra_schema_migrations WHERE version=1")
        .await
        .unwrap();
    assert!(matches!(
        MySqlMetadataStore::connect(&db.config).await,
        Err(StoreError::UnsupportedVersion(_))
    ));
    db.drop_database().await;
}
